"""Everything that touches Reticulum. The rest of the bridge knows only the names below.

Reticulum runs in this process, unchanged, on its own threads. Calls that can wait for the
network run on worker threads, and what Reticulum reports is handed to the event loop.
"""

import asyncio
import logging
import math
import os
import socket
import threading
import time
from collections import deque
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from ipaddress import IPv6Address
from pathlib import Path

import RNS
from RNS.Interfaces import AutoInterface, LocalInterface, TCPInterface
from RNS.vendor.configobj import ConfigObj

from . import stamper

log = logging.getLogger("hop.reticulum")

APP_NAME = "logos"
STREAM_ASPECT = "stream"

DEFAULT_STAMP_BITS = 25
MAX_STAMP_BITS = 32
STRICT_STAMP_BITS = 24
"""From this on, announces of others need what Reticulum demands by default."""

MAX_LINKS = 512
"""Links that peers opened, or are opening."""
WORKERS = 32
RECONNECT_WAIT = 2
EXIT_TIMEOUT = 3

_MANAGERS = (AutoInterface.AutoInterface, TCPInterface.TCPServerInterface)

PACKET, RESOURCE, CLOSED = "packet", "resource", "closed"


TCP_BITRATE = 200_000_000
"""Of every TCP connection. Reticulum derives the packet size from it, here 64 KiB, and its own
guess gives 16 KiB. A packet takes about as long in either size."""


class LinkFailed(OSError):
    """There was no answer to a link request, or no way to send it."""


@dataclass
class Config:
    state_dir: Path
    """Holds the identity keys. Losing them changes this bridge's destination."""
    service: str
    """Names the destination `logos.<service>.stream`."""
    accept_links: bool = False
    tcp_connect: list[tuple[str, int]] = field(default_factory=list)
    tcp_listen: list[tuple[str, int]] = field(default_factory=list)
    auto: bool = False
    """Find neighbours on the local network without addresses."""
    shared_instance: int | None = None
    """Loopback port of a running shared instance, or 0 for the usual one of this system."""
    transport: bool = False
    """Relay traffic for other nodes."""
    stamp_bits: int = DEFAULT_STAMP_BITS
    """Proof of work on announces, in bits. None at 0."""


class _Instance(RNS.Reticulum):
    """A shared instance answers questions only for programs that have its key, which this one
    does not. So it does not ask, and uses what it knows itself."""

    def get_first_hop_timeout(self, destination):
        return RNS.Transport.first_hop_timeout(destination)

    def get_packet_rssi(self, packet_hash):
        return None

    get_packet_snr = get_packet_q = get_packet_rssi

    def _used_destination_data(self, destination_hash):
        return RNS.Identity._used_destination_data(destination_hash)

    def unwants_all_destination_types(self, requester=None, signature=None):
        return True


class _Destination(RNS.Destination):
    def __init__(self, *args):
        self._announcing = threading.Lock()
        super().__init__(*args)

    def _announce(self, *args, path_response=False, **options):
        """Builds every announce, those that Reticulum makes by itself as well. A path follows
        the latest announce, and those have whole seconds, so each needs a second of its own.
        A path response only repeats what was announced."""
        if RNS.Transport.STAMP_DESTINATIONS:
            self._await_stamp()
        while True:
            with self._announcing:
                if path_response or int(time.time()) > self.announce_timebase:
                    return super()._announce(*args, path_response=path_response, **options)
            time.sleep(0.05)

    def _await_stamp(self):
        """Called by Reticulum before an announce, on a thread that can wait."""
        with self.stamp_generation_lock:
            bits = math.ceil(self.target_value)
            if self.stamp is None or self.stamp_value < bits:
                log.info("preparing the announce stamp, bits=%d", bits)
                material = self.stamp_material()
                stamp = stamper.generate(material, bits, RNS.Identity.STAMPLENGTH)
                self.stamp, self.stamp_value = stamp, RNS.Stamps.stamp_value(material, stamp)
                RNS.Stamps.store_destination_stamp(self.hash, stamp, self.stamp_value)
        return super()._await_stamp()

    def incoming_link_request(self, data, packet):
        """Bounds the links that others can open, because each takes memory and a thread. When
        there is no room, the oldest one that is not complete yet has to go."""
        if len(self.links) >= MAX_LINKS:
            for link in self.links.copy():
                if link.status == RNS.Link.HANDSHAKE:
                    link.teardown()
                    break
            else:
                log.warning("too many links; refusing a new one")
                return
        super().incoming_link_request(data, packet)


class _Frames:
    """The socket of a TCP interface, which takes over reading. Reticulum reads 4 KiB at a time
    and then searches everything since the last packet again, so large packets are slow. This
    hands it each packet, and lets it go on when the connection has ended."""

    READ = 256 * 1024
    FLAG, ESCAPE = bytes([TCPInterface.HDLC.FLAG]), bytes([TCPInterface.HDLC.ESC])
    MASK = TCPInterface.HDLC.ESC_MASK

    def __init__(self, interface: TCPInterface.TCPClientInterface):
        self._interface, self._connection = interface, interface.socket

    def __getattr__(self, name: str):
        return getattr(self._connection, name)

    def recv(self, _: int) -> bytes:
        begun, size = [], 0
        while data := self._connection.recv(self.READ):
            first, *others = data.split(self.FLAG)
            if size <= 2 * self._interface.HW_MTU:
                begun.append(first)
                size += len(first)
            for part in others:
                self._receive(b"".join(begun))
                begun, size = [part], len(part)
        return b""

    def _receive(self, frame: bytes):
        first, *others = frame.split(self.ESCAPE)
        if others:
            parts = [first]
            for part in others:
                parts += (bytes([part[0] ^ self.MASK]), part[1:]) if part else ()
            frame = b"".join(parts)
        if not frame:
            return
        if self._interface.check_frame_len(len(frame)):
            self._interface.process_incoming(frame)
        else:
            self._interface.invalid_frame(len(frame))


_read_loop = TCPInterface.TCPClientInterface.read_loop


def _read_frames(self):
    self.socket = _Frames(self)
    _read_loop(self)


TCPInterface.TCPClientInterface.read_loop = _read_frames


class _Direct(TCPInterface.TCPClientInterface):
    """A TCP connection to a neighbour, which can also be reached over `near`."""

    GRAVITY = 1
    """Above that of the automatic interface, which is 0: of two ways that the same announce took,
    Reticulum prefers this one."""

    INHERITED = ("mode", "announce_rate_target", "announce_rate_grace", "announce_rate_penalty",
                 "ifac_size", "ifac_netname", "ifac_netkey", "_destination_cost", "_pr_cost")

    def __init__(self, connection: socket.socket, near: AutoInterface.AutoInterfacePeer, port: int):
        super().__init__(RNS.Transport, {"name": "neighbour"}, connected_socket=connection)
        self.target_ip, self.target_port = near.addr, str(port)
        self.IN = self.OUT = True
        self.gravity, self.bitrate = self.GRAVITY, TCP_BITRATE
        for name in self.INHERITED:
            setattr(self, name, getattr(near, name))
        self.optimise_mtu()


class Link:
    """An open link. Its events are `(PACKET, bytes)`, `(RESOURCE, bytes)` and `(CLOSED, None)`,
    and go to `on_event`, on the event loop. They wait until that is set."""

    def __init__(self, node: "Node", link: RNS.Link, max_resource: int):
        self._node, self._link, self._max_resource = node, link, max_resource
        self._waiting = deque()
        self._on_event = None
        link.set_packet_callback(lambda data, _: self._report(PACKET, data))
        link.set_link_closed_callback(lambda _: self._report(CLOSED, None))
        link.set_resource_strategy(RNS.Link.ACCEPT_APP)
        link.set_resource_callback(self._accepts)
        link.set_resource_concluded_callback(self._concluded)
        if link.status == RNS.Link.CLOSED:
            self._report(CLOSED, None)

    @property
    def round_trip(self) -> float:
        return self._link.rtt or 0.0

    @property
    def max_packet(self) -> int:
        """Bytes that fit in one packet, with the interfaces on the way."""
        return max(self._link.mdu, RNS.Link.MDU)

    def _report(self, kind: str, data: bytes | None):
        self._node.call(self._deliver, kind, data)

    def _deliver(self, kind: str, data: bytes | None):
        if self._on_event:
            self._on_event(kind, data)
        else:
            self._waiting.append((kind, data))

    def listen(self, on_event: Callable[[str, bytes | None], None]):
        self._on_event = on_event
        while self._waiting:
            on_event(*self._waiting.popleft())

    def _accepts(self, offer: RNS.ResourceAdvertisement) -> bool:
        # The transfer is encrypted and has some framing.
        small = 0 < offer.d <= self._max_resource and 0 < offer.t <= self._max_resource + 256
        plain = offer.l == 1 and not offer.c and not offer.x
        return small and plain and len(self._link.incoming_resources) < 2

    def _concluded(self, resource: RNS.Resource):
        if resource.status == RNS.Resource.COMPLETE:
            self._report(RESOURCE, resource.data.read())

    # The following can wait for the network.

    def send(self, packets: list[bytes]) -> bool:
        return all(
            RNS.Packet(self._link, packet, create_receipt=False).send() is not False
            for packet in packets
        )

    def send_resource(self, data: bytes) -> bool:
        """Returns whether the peer has received the data."""
        concluded = threading.Event()
        # Payloads are ciphertext, which does not compress.
        resource = RNS.Resource(
            data, self._link, callback=lambda _: concluded.set(), auto_compress=False
        )
        while not concluded.wait(1):
            if self._link.status == RNS.Link.CLOSED:
                break
        return resource.status == RNS.Resource.COMPLETE

    def close(self):
        self._link.teardown()


class Node:
    def __init__(self, config: Config, on_link: Callable[[Link], None],
                 on_peer: Callable[[bytes], None], max_resource: int):
        """Blocks until Reticulum runs. Has to be called on the main thread, in the event loop."""
        self._loop = asyncio.get_running_loop()
        self._workers = ThreadPoolExecutor(WORKERS, "network")
        # Each of these waits for a whole transfer.
        self._transfers = ThreadPoolExecutor(2 * MAX_LINKS, "transfer")
        self._service, self._max_resource = config.service, max_resource
        self._on_link, self._on_peer = on_link, on_peer
        self.aspect_filter = f"{APP_NAME}.{config.service}.{STREAM_ASPECT}"

        # Keys and addresses of peers are nobody else's business on this host.
        config.state_dir.mkdir(parents=True, exist_ok=True)
        directory = config.state_dir / "reticulum"
        directory.mkdir(mode=0o700, exist_ok=True)
        names = _write_config(config, directory / "config")

        TCPInterface.TCPClientInterface.SYNCHRONOUS_START = False
        LocalInterface.LocalClientInterface.RECONNECT_WAIT = RECONNECT_WAIT
        # Without its own proof of work, a bridge does not demand it from others either.
        RNS.Transport.STAMP_DESTINATIONS = RNS.Transport.STAMPS_ENABLED = config.stamp_bits > 0
        joins = config.shared_instance is not None
        try:
            _Instance(str(directory), loglevel=_log_level(), logdest=_log,
                      require_shared_instance=joins)
        except SystemError as error:
            raise OSError(f"no shared instance: {error}") from error
        missing = set(names) - {interface.name for interface in RNS.Transport.interfaces}
        if missing and not joins:
            raise OSError(f"cannot set up {', '.join(sorted(missing))}")

        identity = _load_or_create_identity(config.state_dir / "destination.identity")
        self._destination = _Destination(identity, RNS.Destination.IN, RNS.Destination.SINGLE,
                                         APP_NAME, config.service, STREAM_ASPECT)
        self._destination.accept_link_requests = config.accept_links
        # The bound on links has the same effect, and old bridges do not know of the cost.
        self._destination.set_link_cost(0)
        self._destination.set_link_established_callback(self._opened)
        RNS.Transport.register_announce_handler(self)

    @property
    def destination(self) -> bytes:
        return self._destination.hash

    def call(self, function: Callable, *args):
        try:
            self._loop.call_soon_threadsafe(function, *args)
        except RuntimeError:
            pass  # The loop has ended.

    async def work(self, function: Callable, *args):
        return await self._loop.run_in_executor(self._workers, function, *args)

    async def transfer(self, function: Callable, *args):
        return await self._loop.run_in_executor(self._transfers, function, *args)

    # Announces

    def announce(self, targets: list | None):
        """Announces on some interfaces, or on all. This waits for the proof of work the first
        time, and up to a second later on."""
        packet = self._destination.announce(send=False)
        if targets is None:
            packet.send()
            return
        for interface in targets:
            RNS.Packet(self._destination, packet.data, RNS.Packet.ANNOUNCE,
                       attached_interface=interface).send()

    def received_announce(self, destination_hash, announced_identity, app_data,
                          announce_packet_hash, is_path_response):
        """Called by Reticulum, which has checked the name, the signature and the stamp. A path
        response repeats an old announce, so its peer may be gone, and does not come here."""
        if destination_hash != self.destination:
            self.call(self._on_peer, destination_hash)

    # Interfaces and paths

    def interfaces(self) -> list:
        """Those that can carry packets now. Some only manage others."""
        return [
            interface for interface in RNS.Transport.interfaces.copy()
            if interface.online and interface.OUT and not isinstance(interface, _MANAGERS)
        ]

    @staticmethod
    def is_near(interface) -> bool:
        """Whether it leads to one neighbour on the local network."""
        return isinstance(interface, (AutoInterface.AutoInterfacePeer, _Direct))

    @staticmethod
    def is_direct(interface) -> bool:
        return isinstance(interface, _Direct)

    def neighbour(self, peer: bytes):
        """The interface of a peer that is reached straight over the automatic interface."""
        interface = RNS.Transport.next_hop_interface(peer)
        near = isinstance(interface, AutoInterface.AutoInterfacePeer)
        return interface if near and RNS.Transport.hops_to(peer) == 1 else None

    @staticmethod
    def place(near: AutoInterface.AutoInterfacePeer) -> tuple[IPv6Address, int]:
        """The address of a neighbour with its scope."""
        return _place(near.addr, near.ifname)

    def neighbours(self) -> dict[tuple[IPv6Address, int], AutoInterface.AutoInterfacePeer]:
        return {self.place(at): at for at in RNS.Transport.interfaces.copy()
                if isinstance(at, AutoInterface.AutoInterfacePeer) and at.online}

    def places(self) -> list[tuple[IPv6Address, int]]:
        """This host's own addresses, where it looks for neighbours."""
        return [_place(ip, name) for at in RNS.Transport.interfaces.copy()
                if isinstance(at, AutoInterface.AutoInterface)
                for name, ip in at.adopted_interfaces.copy().items()]

    def attach(self, connection: socket.socket, place: tuple[IPv6Address, int], port: int):
        """Gives Reticulum a TCP connection to a neighbour, until it ends."""
        connection.setblocking(True)
        interface = _Direct(connection, self.neighbours()[place], port)
        interface.online = True
        RNS.Transport.add_interface(interface)
        threading.Thread(target=interface.read_loop, daemon=True).start()
        return interface

    def path(self, target: bytes):
        """Something that changes with the path to the target, or `None` without a usable one."""
        entry = RNS.Transport.path_table.get(target)
        interface = RNS.Transport.next_hop_interface(target)
        if entry is None or interface is None or RNS.Identity.recall(target) is None:
            return None
        usable = interface.online and interface in RNS.Transport.interfaces
        return (entry[0], entry[1]) if usable else None

    def request_path(self, target: bytes):
        if self.path(target) is None:
            RNS.Transport.expire_path(target)
        else:
            # Only then can the announce that made this path bring it back, which is the case
            # when others on the way have forgotten it.
            RNS.Transport.mark_path_unresponsive(target)
        RNS.Transport.request_path(target)

    # Links

    def _opened(self, link: RNS.Link):
        # The first packets can follow at once, so this must not wait for the event loop.
        self.call(self._on_link, Link(self, link, self._max_resource))

    async def open_link(self, target: bytes) -> Link:
        """Requests a link once. Closes it if the caller does not wait for it."""
        answer = self._loop.create_future()
        abandoned = threading.Event()

        def settle(error: str | None, link: Link | None):
            if not answer.done():
                answer.set_exception(LinkFailed(error)) if error else answer.set_result(link)
            elif link:
                self._loop.run_in_executor(self._workers, link.close)

        def request():
            identity = RNS.Identity.recall(target)
            if identity is None:
                raise LinkFailed("the target is not known")
            peer = RNS.Destination(identity, RNS.Destination.OUT, RNS.Destination.SINGLE,
                                   APP_NAME, self._service, STREAM_ASPECT)
            if peer.hash != target:
                raise LinkFailed("the target belongs to another service")
            link = RNS.Link(
                peer,
                lambda link: self.call(settle, None, Link(self, link, self._max_resource)),
                lambda _: self.call(settle, "no answer to the link request", None),
            )
            if abandoned.is_set():
                link.teardown()
            return link

        requested = None
        try:
            requested = await self.work(request)
            return await answer
        except asyncio.CancelledError:
            abandoned.set()
            if requested:
                self._loop.run_in_executor(self._workers, requested.teardown)
            answer.cancel()
            raise

    def stop(self):
        """Blocks shortly. Afterwards the process has to end."""
        _stopping.set()
        # Threads that wait on a socket fail when it closes.
        threading.excepthook = lambda _: None
        self._destination.accept_link_requests = False
        ending = threading.Thread(target=RNS.Reticulum.exit_handler, daemon=True)
        ending.start()
        ending.join(EXIT_TIMEOUT)


def _place(ip: str, name: str) -> tuple[IPv6Address, int]:
    address = IPv6Address(ip.split("%")[0])
    return address, socket.if_nametoindex(name) if address.is_link_local else 0


def _write_config(config: Config, path: Path) -> list[str]:
    """Returns the names of the interfaces."""
    out = ConfigObj(encoding="utf-8")
    out.filename = str(path)
    out.initial_comment = ["Written by Hop at every start."]
    joins = config.shared_instance is not None
    out["reticulum"] = {
        "enable_transport": config.transport,
        "share_instance": joins,
        "respond_to_probes": False,
        "enable_interface_management": False,
    }
    if config.shared_instance:
        out["reticulum"]["shared_instance_type"] = "tcp"
        out["reticulum"]["shared_instance_port"] = config.shared_instance
    if config.stamp_bits > 0:
        out["stamps"] = {"destination_value": config.stamp_bits}
    if config.stamp_bits < STRICT_STAMP_BITS:
        out.setdefault("stamps", {})["destination_cost"] = max(config.stamp_bits, 1)
    interfaces = {}
    if not joins:
        for host, port in config.tcp_connect:
            interfaces[f"connection to {host} port {port}"] = {
                "type": "TCPClientInterface", "target_host": host, "target_port": port,
                "bitrate": TCP_BITRATE}
        for host, port in config.tcp_listen:
            interfaces[f"listener on {host} port {port}"] = {
                "type": "TCPServerInterface", "listen_ip": host, "listen_port": port,
                "bitrate": TCP_BITRATE}
        if config.auto:
            interfaces["local network"] = {"type": "AutoInterface"}
    out["interfaces"] = {name: {"enabled": True, **what} for name, what in interfaces.items()}
    out.write()
    return list(interfaces)


def _load_or_create_identity(path: Path) -> RNS.Identity:
    try:
        # Never overwrites a key, and nobody else can read a new one.
        with open(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as file:
            file.write(RNS.Identity().get_private_key())
    except FileExistsError:
        pass
    identity = RNS.Identity.from_file(str(path))
    if identity is None:
        raise OSError(f"{path} is not an identity")
    return identity


_LEVELS = {RNS.LOG_CRITICAL: logging.CRITICAL, RNS.LOG_ERROR: logging.ERROR,
           RNS.LOG_WARNING: logging.WARNING}


_stopping = threading.Event()


def _log_level() -> int:
    return RNS.LOG_DEBUG if log.isEnabledFor(logging.DEBUG) else RNS.LOG_WARNING


def _log(message: str):
    # Reticulum formats the line itself, with the level in brackets.
    text = message.split("] ", 1)[-1].strip()
    if text.startswith("["):
        text = text.split("] ", 1)[-1].strip()
    level = next((_LEVELS[at] for at in _LEVELS if RNS.loglevelname(at) in message[:48]),
                 logging.DEBUG)
    # Sockets that close while everything stops are no news.
    log.log(logging.DEBUG if _stopping.is_set() else level, "%s", text)
