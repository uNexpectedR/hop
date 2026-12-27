"""Connects local sockets with links."""

import asyncio
import logging
import time
from collections.abc import Awaitable
from dataclasses import dataclass, field

from . import socks
from .peers import Peers
from .direct import Direct
from .reticulum import Config, Link, LinkFailed, Node
from .stream import MAX_RESOURCE, Channel, Stream, reset

log = logging.getLogger("hop.bridge")

MAX_LOCAL = 512
"""Connections of local applications. More have to wait."""
READ_BUFFER = 256 * 1024
DIAL_TIMEOUT = 60
SOCKS_TIMEOUT = 10
FORWARD_TIMEOUT = 10
GREETING_TIMEOUT = 3
"""Besides ten round trips."""
LINK_REPEAT = 2
"""A neighbour on the local network answers a link request sooner than this, or never got it."""
LINK_REQUESTS = 4
PATH_TIMEOUT = 5
PATH_POLL = 0.020
PATH_REPEAT = 2
PATH_REPEAT_MAX = 10
"""Doubles with every repetition, up to this. A shared instance passes on only the first of the
requests within 45 seconds, so one after that has to fit into a dial."""
FAREWELL = 0.5
"""For the packets that close the links to leave this host."""
INTERFACE_POLL = 0.2
ANNOUNCE_GAP = 5
"""Between two announces on an interface that keeps going down and up."""
ANSWER_TIME = 0.9
"""An announce that comes this soon after our own is the answer to it. Shorter than the first of
the `REPEATS`, which would go unanswered otherwise."""
REPEATS = (1.0, 3.0)
"""A neighbour on the local network may not listen yet at the first announce to it."""
MAX_ANSWERS = 10
"""Answers on one interface: so many in a row, and then one in each period."""
ANSWER_PERIOD = 60


class _Answers:
    """Limits the answers on one interface, so that nobody can make this bridge announce
    endlessly."""

    def __init__(self, now: float):
        self._given, self._since = 0, now

    def allow(self, now: float) -> bool:
        periods = int((now - self._since) // ANSWER_PERIOD)
        self._given = max(self._given - periods, 0)
        self._since += periods * ANSWER_PERIOD
        allow = self._given < MAX_ANSWERS
        self._given += allow
        return allow


@dataclass
class _Announced:
    """What was announced on an interface that is up."""
    first: float
    last: float
    answers: _Answers
    repeats: list[float] = field(default_factory=list)


class Bridge:
    def __init__(self, config: Config, forward: tuple[str, int] | None,
                 announce_interval: float):
        self._forward, self._announce_interval = forward, announce_interval
        config.accept_links = forward is not None
        self._peers = Peers()
        # Neighbours that may not know this bridge yet.
        self._asked = asyncio.Queue(64)
        self._tasks: set[asyncio.Task] = set()
        self._local = asyncio.Semaphore(MAX_LOCAL)
        self._server = None
        self._node = Node(config, self._on_link, self._on_peer, MAX_RESOURCE + 8)
        self._node.channels = set()
        self._direct = Direct(self._node) if config.auto else None

    @property
    def host(self) -> str:
        return socks.format_host(self._node.destination)

    async def listen(self, address: tuple[str, int]) -> tuple[str, int]:
        """Opens the port for local applications and returns its address."""
        self._server = await asyncio.start_server(
            self._on_local, *address, limit=READ_BUFFER, backlog=MAX_LOCAL)
        return self._server.sockets[0].getsockname()[:2]

    async def run_until(self, stop: Awaitable):
        """Serves until `stop`, and then closes the links, so that no peer waits for this
        bridge."""
        announcing = asyncio.create_task(self._announce())
        stopping = asyncio.ensure_future(stop)
        try:
            await asyncio.wait({announcing, stopping}, return_when=asyncio.FIRST_COMPLETED)
            if announcing.done():
                announcing.result()
        finally:
            announcing.cancel()
            self._server.close()
            channels = self._node.channels.copy()
            for channel in channels:
                channel.close()
            if channels:
                ended = [asyncio.create_task(channel.ended()) for channel in channels]
                await asyncio.wait(ended, timeout=FAREWELL)
                await asyncio.sleep(FAREWELL)
            self._node.stop()

    def _spawn(self, work, what: str):
        async def guarded():
            try:
                await work
            except (OSError, EOFError) as error:
                log.debug("%s ended: %s", what, error or type(error).__name__)
            except Exception:
                log.exception("%s failed", what)

        task = asyncio.create_task(guarded())
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    # Announces

    def _on_peer(self, peer: bytes):
        if self._peers.heard(peer, time.monotonic()):
            log.debug("heard a new peer, peer=%s", socks.format_host(peer))
        # It may have just started, and would not know this bridge before the next announce.
        # Other interfaces come up anew then, on both sides.
        neighbour = self._node.neighbour(peer)
        if neighbour and not self._asked.full():
            self._asked.put_nowait(neighbour)

    async def _announce(self):
        """Announces periodically, and when an interface comes up."""
        node = self._node
        announced: dict = {}
        last = asked = None
        while True:
            up = node.interfaces()
            announced = {at: state for at, state in announced.items() if at in up}
            now = time.monotonic()
            everywhere = bool(up) and (last is None or now - last >= self._announce_interval)
            targets = []
            for interface in up:
                state = announced.get(interface)
                if state is None:
                    if node.is_near(interface):
                        targets.append(interface)
                    else:
                        # The network behind it may lead to neighbours as well. They keep the
                        # short way only if the same announce reaches them there.
                        everywhere |= last is None or now - last >= ANNOUNCE_GAP
                elif state.repeats and now - state.first >= state.repeats[0]:
                    state.repeats.pop(0)
                    targets.append(interface)
                elif interface is asked and now - state.last >= ANSWER_TIME:
                    if state.answers.allow(now):
                        targets.append(interface)
            if everywhere:
                last, targets = now, up
            elif targets:
                # A path follows the latest announce, and has to stay on a direct connection.
                targets += [at for at in up if node.is_direct(at) and at not in targets]
            if targets:
                await node.work(node.announce, None if everywhere else targets)
                log.debug("announced on %s", "all interfaces" if everywhere else ", ".join(map(str, targets)))
            for interface in targets:
                state = announced.get(interface)
                if state is None:
                    lossy = node.is_near(interface) and not node.is_direct(interface)
                    repeats = list(REPEATS) if lossy else []
                    state = announced[interface] = _Announced(now, now, _Answers(now), repeats)
                state.last = time.monotonic()
            try:
                async with asyncio.timeout(INTERFACE_POLL):
                    asked = await self._asked.get()
            except TimeoutError:
                asked = None

    # Streams from peers

    def _on_link(self, link: Link):
        self._spawn(self._serve_link(link), "inbound stream")

    def _on_offer(self, addresses: list):
        present = self._direct and self._direct.accept(addresses)
        if present and not self._asked.full():
            # The peer does not use the connection, and an announce shows it the way.
            self._asked.put_nowait(present)

    async def _serve_link(self, link: Link):
        channel = Channel(self._node, link, initiator=False)
        try:
            limit = await channel.expect_hello(self._on_offer)
            async with asyncio.timeout(FORWARD_TIMEOUT):
                reader, writer = await asyncio.open_connection(*self._forward, limit=READ_BUFFER)
            try:
                await channel.greet()
            except BaseException:
                reset(writer)
                raise
            await Stream(channel, reader, writer, limit).run()
        finally:
            channel.close()

    # Streams from local applications

    async def _on_local(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        self._spawn(self._serve_local(reader, writer), "outbound stream")

    async def _serve_local(self, reader, writer):
        async with self._local:
            try:
                async with asyncio.timeout(SOCKS_TIMEOUT):
                    kind, target = await socks.read_request(reader, writer)
                if kind == socks.RESOLVE_SELF:
                    await socks.reply(writer, socks.OK, self.host)
                elif kind == socks.RESOLVE_PEER:
                    peer = self._peers.next(target, time.monotonic())
                    if peer:
                        await socks.reply(writer, socks.OK, socks.format_host(peer))
                    else:
                        await socks.reply(writer, socks.HOST_UNREACHABLE)
                else:
                    await self._connect(target, reader, writer)
            finally:
                writer.close()

    async def _connect(self, target: bytes, reader, writer):
        dialing = asyncio.create_task(self._dial(target))
        leaving = asyncio.create_task(reader.read(1))
        try:
            await asyncio.wait({dialing, leaving}, return_when=asyncio.FIRST_COMPLETED)
            if leaving.done():
                early = leaving.result()
                raise ConnectionAbortedError("data before the reply" if early else "client left")
        except BaseException:
            dialing.cancel()
            dialing.add_done_callback(_close_unused)
            raise
        finally:
            leaving.cancel()
        # The reader takes no other call before this one has ended.
        await asyncio.wait({leaving})
        try:
            channel, limit = dialing.result()
        except OSError:
            await socks.reply(writer, socks.HOST_UNREACHABLE)
            raise
        try:
            await socks.reply(writer, socks.OK)
            log.debug("outbound stream open, target=%s", socks.format_host(target))
            await Stream(channel, reader, writer, limit).run()
        finally:
            channel.close()

    async def _dial(self, target: bytes) -> tuple[Channel, int]:
        async with asyncio.timeout(DIAL_TIMEOUT):
            while True:
                channel = Channel(self._node, await self._open(target), initiator=True)
                try:
                    if self._direct and await self._direct.offer(target, channel):
                        channel.close()
                        continue
                    # The acceptor speaks only after this.
                    async with asyncio.timeout(GREETING_TIMEOUT + 10 * channel.round_trip):
                        await channel.greet()
                        return channel, await channel.expect_hello()
                except TimeoutError:
                    # The peer does not know the link if the last packet of its setup was lost.
                    channel.close()
                    log.debug("no greeting, opening another link")
                except BaseException:
                    channel.close()
                    raise

    async def _open(self, target: bytes) -> Link:
        node = self._node
        while True:
            path = node.path(target)
            if path is None:
                await self._find_path(target, None)
            try:
                return await self._request_link(target)
            except LinkFailed as error:
                # An unanswered link request can mean the known path went stale.
                log.debug("%s, requesting a path", error)
                try:
                    async with asyncio.timeout(PATH_TIMEOUT):
                        await self._find_path(target, node.path(target))
                except TimeoutError:
                    pass

    async def _find_path(self, target: bytes, old):
        """Requests a path until there is another one than the old one."""
        node, gap = self._node, PATH_REPEAT
        while True:
            # Requests are single packets, so one can get lost, or leave before an interface is
            # up.
            while not node.interfaces():
                await asyncio.sleep(INTERFACE_POLL)
            await node.work(node.request_path, target)
            until = time.monotonic() + gap
            while time.monotonic() < until:
                if node.path(target) not in (None, old):
                    return
                await asyncio.sleep(PATH_POLL)
            gap = min(gap * 2, PATH_REPEAT_MAX)

    async def _request_link(self, target: bytes) -> Link:
        """Requests a link, and from a neighbour again while no answer comes: Reticulum itself
        gives up on a lost request only after some 12 seconds. The first link that opens is
        used."""
        left = LINK_REQUESTS - 1 if self._node.neighbour(target) else 0
        requests = {asyncio.create_task(self._node.open_link(target))}
        used = None
        try:
            while True:
                done, _ = await asyncio.wait(requests, timeout=LINK_REPEAT if left else None,
                                             return_when=asyncio.FIRST_COMPLETED)
                for request in done:
                    if not request.exception():
                        used = request
                        return request.result()
                if done and done == requests:
                    raise done.pop().exception()
                requests -= done
                if not done:
                    left -= 1
                    log.debug("no answer yet, requesting another link")
                    requests.add(asyncio.create_task(self._node.open_link(target)))
        finally:
            for request in requests:
                if request is not used:
                    request.cancel()
                    request.add_done_callback(self._close_spare)

    def _close_spare(self, request: asyncio.Task):
        if not request.cancelled() and not request.exception():
            Channel(self._node, request.result(), initiator=True).close()


def _close_unused(dialing: asyncio.Task):
    if not dialing.cancelled() and not dialing.exception():
        dialing.result()[0].close()
