"""Two bridges on one local network."""

import asyncio
import random
import socket
import sys
import time
import unittest
from ipaddress import IPv6Address
from pathlib import Path
from types import SimpleNamespace

from RNS.Interfaces.TCPInterface import HDLC

from hop import frame
from hop.direct import Direct
from hop.reticulum import _Frames

from .support import Hop, Module, Network, pattern


def free_udp_ports() -> tuple[int, int]:
    sockets = [socket.socket(socket.AF_INET6, socket.SOCK_DGRAM) for _ in range(2)]
    for each in sockets:
        each.bind(("::1", 0))
    ports = [each.getsockname()[1] for each in sockets]
    for each in sockets:
        each.close()
    return tuple(ports)


class Neighbours(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.network = await self.enterAsyncContext(Network())
        self.module = await Module().start()

    def pair(self, delay=0.0, lose=0) -> tuple[Hop, Hop]:
        one, two = free_udp_ports()
        hops = []
        for name, own, peer in (("a", one, two), ("b", two, one)):
            hop = Hop(self.network.directory, name, "--auto", "--forward",
                      f"127.0.0.1:{self.module.port}")
            hop.program = [sys.executable, str(Path(__file__).with_name("neighbours.py")),
                           str(own), str(peer), str(delay), str(lose)]
            self.network.hops.append(hop)
            hops.append(hop)
        return tuple(hops)

    async def meet(self, hop: Hop, peer: Hop) -> float:
        started = time.monotonic()
        while await hop.peers() != [peer.host]:
            await asyncio.sleep(0.02)
        return time.monotonic() - started

    async def transfer(self, hop: Hop, peer: Hop, size: int) -> float:
        (_, writer), status, _ = await hop.request(1, peer.host)
        self.assertEqual(status, 0)
        reader, other = await self.module.accept()
        data, started = pattern(size, size), time.monotonic()
        writer.write(data)
        writer.write_eof()
        self.assertEqual(await reader.read(-1), data)
        other.close()
        writer.close()
        return time.monotonic() - started

    def last_packet(self, hop: Hop) -> int:
        """The size of the packets on the last link."""
        lines = [line for line in hop.log.read_text().splitlines() if "link open" in line]
        return int(lines[-1].split("packets of ")[1].split()[0])

    async def test_neighbours_move_to_tcp(self):
        async with asyncio.timeout(60):
            a, b = self.pair()
            await a.start()
            await b.start()
            await self.meet(a, b)
            await self.transfer(a, b, 3_000_000)
            self.assertGreater(self.last_packet(a), 60_000)
            await self.transfer(b, a, 3_000_000)
            self.assertGreater(self.last_packet(b), 60_000)

            # Later announces to the neighbour do not move the path back.
            await asyncio.sleep(5)
            await self.transfer(a, b, 1000)
            await self.transfer(b, a, 1000)
            self.assertEqual(a.log.read_text().count("offered a direct"), 1)
            self.assertGreater(self.last_packet(a), 60_000)
            self.assertGreater(self.last_packet(b), 60_000)

            # One side starts again, which ends the connection.
            await b.stop()
            await b.start()
            await self.meet(b, a)
            await self.transfer(a, b, 100_000)
            self.assertGreater(self.last_packet(a), 60_000)

    async def test_a_neighbour_that_starts_again_is_answered_soon(self):
        async with asyncio.timeout(60):
            a, b = self.pair()
            await a.start()
            # It comes up late, starts again soon, at once, and after a while.
            for pause in (0.6, 1.2, 0.7, 0, 3):
                await asyncio.sleep(pause)
                await b.start()
                self.assertLess(await self.meet(b, a), 3, pause)
                await b.stop()

    async def test_a_lost_link_request_is_repeated_soon(self):
        async with asyncio.timeout(60):
            a, b = self.pair()
            a.directory = b.directory
            silent = Path("silent")
            await a.start()
            await b.start()
            await self.meet(a, b)
            await self.meet(b, a)
            silent.touch()
            try:
                started = time.monotonic()
                dialing = asyncio.create_task(a.request(1, b.host))
                await asyncio.sleep(0.5)
            finally:
                silent.unlink()
            _, status, _ = await dialing
            self.assertEqual(status, 0)
            self.assertLess(time.monotonic() - started, 8)

    async def test_streams_survive_a_lossy_neighbour(self):
        async with asyncio.timeout(60):
            a, b = self.pair(0.005, 50)
            await a.start()
            await b.start()
            await self.meet(a, b)
            await self.transfer(a, b, 1_000_000)


class Frames(unittest.TestCase):
    """Packets as they come out of a TCP connection."""

    def receive(self, *parts: bytes, limit=1000) -> list[bytes]:
        received, refused = [], []
        connection = SimpleNamespace(recv=lambda _, left=iter((*parts, b"")): next(left))
        interface = SimpleNamespace(
            socket=connection, HW_MTU=limit, process_incoming=received.append,
            check_frame_len=lambda size: size <= limit, invalid_frame=refused.append)
        self.assertEqual(_Frames(interface).recv(4096), b"")
        self.refused = refused
        return received

    def test_packets_in_any_pieces(self):
        packets = [random.randbytes(size) for size in (1, 30, 500, 999)]
        packets += [b"\x7d", b"\x7e", b"\x7d\x5e\x7e\x7d", bytes(1000)]
        data = b"".join(b"\x7e" + HDLC.escape(packet) + b"\x7e" for packet in packets)
        for size in (1, 2, 3, 100, 5000):
            pieces = [data[at:at + size] for at in range(0, len(data), size)]
            self.assertEqual(self.receive(*pieces), packets)

    def test_what_is_no_packet(self):
        good = b"\x7egood\x7e"
        self.assertEqual(self.receive(good, b"x" * 9000, b"x" * 9000, good), [b"good"] * 2)
        self.assertEqual(len(self.refused), 1)
        self.assertEqual(self.receive(b"\x7e\x7e\x7ecut\x7d\x7e" + good), [b"cut", b"good"])
        self.assertEqual(self.receive(b"\x7enot complete"), [])


class Offers(unittest.IsolatedAsyncioTestCase):
    """What the peer tells is not trusted."""

    HERE = IPv6Address("fe80::5")

    class Node:
        def neighbours(self):
            return {(Offers.HERE, 7): None}

    async def test_offers_of_other_addresses_are_ignored(self):
        direct = Direct(self.Node())
        opened = []

        async def connect(key, port):
            opened.append((key, port))

        direct._connect = connect
        for elsewhere in ([(IPv6Address("fe80::1"), 8080)], [(self.HERE, 80)], []):
            direct.accept(elsewhere)
        await asyncio.sleep(0)
        self.assertEqual(opened, [])
        for port in (8080, 8081):
            direct.accept([(IPv6Address("fe80::1"), 1), (self.HERE, port)])
        await asyncio.sleep(0)
        self.assertEqual(opened, [(((self.HERE, 7), True), 8080)])

    def test_the_message(self):
        offer = [(self.HERE, 8080), (IPv6Address("::1"), 65535)]
        self.assertEqual(frame.parse_offer(frame.offer(offer)), offer)
        self.assertEqual(frame.parse_offer(b""), [])
        for size in (1, 17, 19, 9 * 18):
            with self.assertRaises(frame.ProtocolError):
                frame.parse_offer(bytes(size))
