"""Runs bridges as programs, because there can be only one Reticulum in each."""

import asyncio
import os
import random
import shutil
import socket
import struct
import sys
import tempfile
from pathlib import Path

HOP = [sys.executable, "-m", "hop"]


def free_port() -> int:
    with socket.create_server(("127.0.0.1", 0)) as server:
        return server.getsockname()[1]


def pattern(size: int, seed: int) -> bytes:
    return random.Random(seed).randbytes(size)


class Hop:
    """A running bridge."""

    program = HOP

    def __init__(self, directory: Path, name: str, *options, service="test", bits=8):
        self.directory, self.name = directory, name
        self.port = free_port()
        self.arguments = ["--state-dir", str(directory / name), "--service", service,
                          "--stamp-bits", str(bits), "--socks", f"127.0.0.1:{self.port}", *options]
        self.process = None
        self.host = None

    async def start(self) -> "Hop":
        with open(self.directory / f"{self.name}.log", "ab") as log:
            self.process = await asyncio.create_subprocess_exec(
                *self.program, *self.arguments, stdout=asyncio.subprocess.PIPE, stderr=log,
                env={**os.environ, "HOP_LOG": "debug"})
        self.log = self.directory / f"{self.name}.log"
        self.host = (await self.process.stdout.readline()).decode().strip()
        assert self.host.endswith(".rns"), f"{self.name} did not start"
        return self

    async def stop(self) -> int:
        if self.process and self.process.returncode is None:
            self.process.terminate()
        return await self.process.wait() if self.process else 0

    async def request(self, command: int, name: str):
        """Returns the connection, the status and the name in the reply."""
        reader, writer = await asyncio.open_connection("127.0.0.1", self.port)
        writer.write(bytes([5, 1, 0, 5, command, 0, 3, len(name)]) + name.encode() + b"\0\0")
        head = await reader.readexactly(6)
        assert head[:3] == b"\5\0\5", head
        size = (await reader.readexactly(1))[0] if head[5] == 3 else 4
        address = (await reader.readexactly(size + 2))[:size]
        return (reader, writer), head[3], address.decode() if head[5] == 3 else ""

    async def peers(self) -> list[str]:
        found, query = [], "peers.rns"
        while True:
            (_, writer), status, peer = await self.request(0xF0, query)
            writer.close()
            if status:
                return found
            found.append(peer)
            query = peer.replace(".rns", ".peers.rns")


class Daemon:
    """The usual Reticulum program, as a shared instance."""

    def __init__(self, directory: Path, name: str, interface: dict):
        self.port, self.log = free_port(), directory / f"{name}.log"
        self.directory = directory / name
        self.directory.mkdir()
        lines = ["[logging]", "loglevel = 6", "[reticulum]", "enable_transport = Yes",
                 "share_instance = Yes", "shared_instance_type = tcp",
                 f"shared_instance_port = {self.port}", f"instance_control_port = {free_port()}",
                 "[stamps]", "destination_cost = 8", "[interfaces]", "[[Test]]", "enabled = Yes",
                 *(f"{key} = {value}" for key, value in interface.items())]
        (self.directory / "config").write_text("\n".join(lines))
        self.process = None

    async def start(self) -> "Daemon":
        with open(self.log, "ab") as log:
            self.process = await asyncio.create_subprocess_exec(
                sys.executable, "-m", "RNS.Utilities.rnsd", "--config", str(self.directory),
                stdout=log, stderr=log)
        while True:
            try:
                _, writer = await asyncio.open_connection("127.0.0.1", self.port)
                writer.close()
                return self
            except ConnectionError:
                await asyncio.sleep(0.05)

    async def stop(self):
        if self.process.returncode is None:
            self.process.terminate()
        await self.process.wait()


class Module:
    """Stands for the application behind a bridge."""

    async def start(self) -> "Module":
        self.connections = asyncio.Queue()
        self.server = await asyncio.start_server(
            lambda *connection: self.connections.put_nowait(connection), "127.0.0.1", 0)
        self.port = self.server.sockets[0].getsockname()[1]
        return self

    async def accept(self):
        return await self.connections.get()


def frames(buffer: bytearray) -> list[bytes]:
    """Takes the complete frames out, which TCP interfaces delimit with a flag on each side."""
    found = []
    while (end := buffer.find(0x7E, 1)) > 0:
        found.append(bytes(buffer[:end + 1]))
        del buffer[:end + 1]
    return found


class SlowPath:
    """Forwards TCP with a fixed one-way delay, without limiting throughput. Of every `lose`
    frames in a direction, one is lost."""

    def __init__(self, to: int, delay: float, lose: int | None = None):
        self.to, self.delay, self.lose = to, delay, lose
        self.tasks = []

    async def start(self) -> "SlowPath":
        self.server = await asyncio.start_server(self._forward, "127.0.0.1", 0)
        self.port = self.server.sockets[0].getsockname()[1]
        return self

    async def _forward(self, near_reader, near_writer):
        far_reader, far_writer = await asyncio.open_connection("127.0.0.1", self.to)
        for reader, writer in ((near_reader, far_writer), (far_reader, near_writer)):
            queue = asyncio.Queue()
            self.tasks += [asyncio.create_task(self._take(reader, queue)),
                           asyncio.create_task(self._give(queue, writer))]

    async def _take(self, reader, queue):
        partial, count, loop = bytearray(), 0, asyncio.get_running_loop()
        while data := await reader.read(65536):
            due = loop.time() + self.delay
            if not self.lose:
                queue.put_nowait((due, data))
                continue
            partial += data
            for one in frames(partial):
                count += 1
                if count % self.lose:
                    queue.put_nowait((due, one))

    async def _give(self, queue, writer):
        while True:
            due, data = await queue.get()
            await asyncio.sleep(due - asyncio.get_running_loop().time())
            writer.write(data)
            await writer.drain()


class Network:
    """Starts bridges in a temporary directory, and stops them. Keeps their logs in the folder
    that HOP_TEST_LOGS names."""

    def __init__(self):
        self._directory = tempfile.TemporaryDirectory()
        self.directory = Path(self._directory.name)
        self.hops: list[Hop] = []
        self.daemons: list[Daemon] = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        await asyncio.gather(*(hop.stop() for hop in self.hops))
        await asyncio.gather(*(daemon.stop() for daemon in self.daemons))
        if keep := os.environ.get("HOP_TEST_LOGS"):
            for log in self.directory.glob("*.log"):
                shutil.copy(log, keep)
        self._directory.cleanup()

    async def hop(self, name: str, *options, **more) -> Hop:
        hop = Hop(self.directory, name, *options, **more)
        self.hops.append(hop)
        return await hop.start()

    async def daemon(self, name: str, interface: dict) -> Daemon:
        daemon = Daemon(self.directory, name, interface)
        self.daemons.append(daemon)
        return await daemon.start()

    async def pair(self, delay: float | None = None, lose: int | None = None):
        """A dialer and an acceptor that each connect to a relay, optionally through a slow
        path."""
        port = free_port()
        await self.hop("relay", "--transport", "--tcp-listen", f"127.0.0.1:{port}")
        if delay:
            port = (await SlowPath(port, delay, lose).start()).port
        module = await Module().start()
        connect = ("--tcp-connect", f"127.0.0.1:{port}")
        dialer = await self.hop("dialer", *connect)
        acceptor = await self.hop("acceptor", *connect, "--forward", f"127.0.0.1:{module.port}")
        return Pair(dialer, acceptor, module)


class Pair:
    def __init__(self, dialer: Hop, acceptor: Hop, module: Module):
        self.dialer, self.acceptor, self.module = dialer, acceptor, module

    async def connect(self):
        client, status, _ = await self.dialer.request(1, self.acceptor.host)
        assert status == 0, status
        return client, await self.module.accept()

    async def connect_with_loss(self):
        """Dials again as the modules do, and leaves out connections of dials that were given
        up."""
        for _ in range(3):
            client, status, _ = await self.dialer.request(1, self.acceptor.host)
            if status == 0:
                server = await self.module.accept()
                await asyncio.sleep(0.05)
                while not self.module.connections.empty():
                    server = self.module.connections.get_nowait()
                return client, server
        raise AssertionError("three dials failed")


async def exchange(streams, size: int):
    """Sends data in both directions at once, and checks it."""
    (client_reader, client_writer), (server_reader, server_writer) = streams
    up, down = pattern(size, 1), pattern(size // 2 + 7, 2)

    async def send(writer, data):
        writer.write(data)
        await writer.drain()
        writer.write_eof()

    _, _, got_up, got_down = await asyncio.gather(
        send(client_writer, up), send(server_writer, down),
        server_reader.read(-1), client_reader.read(-1))
    assert got_up == up and got_down == down, "bytes differ"
    client_writer.close()
    server_writer.close()


def reset(writer):
    connection = writer.get_extra_info("socket")
    connection.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    writer.transport.abort()
