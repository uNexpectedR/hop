"""Bridges that share only a relay exchange streams by destination hash."""

import asyncio
import time
import unittest

from .support import Module, Network, exchange, free_port, pattern, reset


class Case(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.network = await self.enterAsyncContext(Network())


class Streams(Case):
    async def test_streams_cross_a_relay(self):
        async with asyncio.timeout(60):
            pair = await self.network.pair()
            for size in (0, 1, 5000, 100_000, 8 << 20):
                await exchange(await pair.connect(), size)

    async def test_streams_survive_latency(self):
        async with asyncio.timeout(100):
            # Two delayed hops each way: 100 ms round trip.
            pair = await self.network.pair(0.025)
            await exchange(await pair.connect(), 4 << 20)

    async def test_slow_links_carry_small_and_bulk_data(self):
        async with asyncio.timeout(100):
            # A 240 ms round trip: messages wait for each other.
            pair = await self.network.pair(0.060)
            for size in (0, 1, 900, 300_000):
                await exchange(await pair.connect(), size)

    async def test_small_messages_are_not_held_back(self):
        async with asyncio.timeout(60):
            pair = await self.network.pair()
            client, server = await pair.connect()
            started = time.monotonic()
            for at in range(200):
                for (_, writer), (reader, _) in ((client, server), (server, client)):
                    writer.write(at.to_bytes(4, "big"))
                    self.assertEqual(await reader.readexactly(4), at.to_bytes(4, "big"))
            self.assertLess((time.monotonic() - started) / 200, 0.050)

    async def test_concurrent_streams_stay_separate(self):
        async with asyncio.timeout(60):
            pair = await self.network.pair()
            streams = [await pair.connect() for _ in range(8)]

            async def one(at, client, server):
                client[1].write(pattern(300_000, at))
                client[1].write_eof()
                self.assertEqual(await server[0].read(-1), pattern(300_000, at))

            await asyncio.gather(*(one(at, *ends) for at, ends in enumerate(streams)))

    async def test_a_slow_reader_pauses_the_sender_without_losing_data(self):
        async with asyncio.timeout(60):
            pair = await self.network.pair()
            client, server = await pair.connect()
            data = pattern(12 << 20, 9)
            server[1].transport.pause_reading()

            async def send():
                client[1].write(data)
                await client[1].drain()
                client[1].write_eof()

            sending = asyncio.create_task(send())
            await asyncio.sleep(4)
            self.assertFalse(sending.done(), "the sender was not paused")
            server[1].transport.resume_reading()
            self.assertEqual(await server[0].read(-1), data)
            await sending


class Endings(Case):
    async def test_a_cut_stream_does_not_look_complete(self):
        async with asyncio.timeout(30):
            pair = await self.network.pair()
            client, server = await pair.connect()
            server[1].write(b"half")
            self.assertEqual(await client[0].readexactly(4), b"half")
            reset(server[1])
            with self.assertRaises(ConnectionResetError):
                await client[0].read(1)

    async def test_closing_one_end_closes_the_other(self):
        async with asyncio.timeout(60):
            pair = await self.network.pair()
            client, server = await pair.connect()
            client[1].close()
            self.assertEqual(await server[0].read(8), b"")
            client, server = await pair.connect()
            server[1].close()
            self.assertEqual(await client[0].read(8), b"")

    async def test_a_bridge_that_stops_tells_its_peers(self):
        async with asyncio.timeout(40):
            port, module = free_port(), await Module().start()
            dialer = await self.network.hop("a", "--tcp-listen", f"127.0.0.1:{port}")
            acceptor = await self.network.hop("b", "--tcp-connect", f"127.0.0.1:{port}",
                                              "--forward", f"127.0.0.1:{module.port}")
            client, status, _ = await dialer.request(1, acceptor.host)
            self.assertEqual(status, 0)
            _, writer = await module.accept()

            async def send():
                try:
                    while True:
                        writer.write(bytes(1 << 16))
                        await writer.drain()
                except ConnectionError:
                    pass

            # Stops in the middle of a transfer.
            sending = asyncio.create_task(send())
            await client[0].readexactly(5 << 20)
            stopping = asyncio.create_task(acceptor.stop())
            async with asyncio.timeout(3):
                with self.assertRaises(ConnectionResetError):
                    while await client[0].read(1 << 16):
                        pass
                    self.fail("the stream looks complete")
            self.assertEqual(await stopping, 0)
            await sending

    async def test_an_absent_application_fails_the_dial(self):
        async with asyncio.timeout(60):
            pair = await self.network.pair()
            pair.module.server.close()
            _, status, _ = await pair.dialer.request(1, pair.acceptor.host)
            self.assertEqual(status, 4)

    async def test_a_client_that_leaves_ends_its_dial(self):
        async with asyncio.timeout(40):
            hop = await self.network.hop("a")
            _, writer = await asyncio.open_connection("127.0.0.1", hop.port)
            name = b"00" * 16 + b".rns"
            writer.write(b"\5\1\0\5\1\0\3" + bytes([len(name)]) + name + b"\0\0")
            await asyncio.sleep(1)
            writer.close()
            while b"client left" not in (self.network.directory / "a.log").read_bytes():
                await asyncio.sleep(0.05)


class Loss(Case):
    async def test_slow_links_survive_lost_packets(self):
        async with asyncio.timeout(280):
            pair = await self.network.pair(0.060, lose=9)
            client, server = await pair.connect_with_loss()
            for at in range(25):
                for (_, writer), (reader, _) in ((client, server), (server, client)):
                    writer.write(at.to_bytes(4, "big"))
                    self.assertEqual(await reader.readexactly(4), at.to_bytes(4, "big"))
            client[1].close()
            server[1].close()
            await exchange(await pair.connect_with_loss(), 3000)


class Finding(Case):
    async def test_a_dial_survives_a_network_that_comes_up_late(self):
        async with asyncio.timeout(60):
            port, module = free_port(), await Module().start()
            connect = ("--tcp-connect", f"127.0.0.1:{port}")
            dialer = await self.network.hop("a", *connect)
            acceptor = await self.network.hop("b", *connect, "--forward",
                                              f"127.0.0.1:{module.port}")

            async def relay():
                await asyncio.sleep(1)
                await self.network.hop("relay", "--transport", "--tcp-listen", f"127.0.0.1:{port}")

            (_, status, _), _ = await asyncio.gather(dialer.request(1, acceptor.host), relay())
            self.assertEqual(status, 0)

    async def test_the_destination_survives_a_restart(self):
        async with asyncio.timeout(30):
            hop = await self.network.hop("a")
            _, status, host = await hop.request(0xF0, "self.rns")
            self.assertEqual((status, host), (0, hop.host))
            await hop.stop()
            self.assertEqual((await hop.start()).host, host)
            secret = self.network.directory / "a" / "destination.identity"
            self.assertEqual(secret.stat().st_mode & 0o777, 0o600)
            self.assertEqual((secret.parent / "reticulum").stat().st_mode & 0o777, 0o700)

    async def test_bridges_of_a_service_find_each_other(self):
        async with asyncio.timeout(60):
            port = free_port()
            await self.network.hop("relay", "--transport", "--tcp-listen", f"127.0.0.1:{port}",
                                   service="relay")
            hops = [await self.network.hop(name, "--tcp-connect", f"127.0.0.1:{port}",
                                           service=service)
                    for name, service in (("a", "test"), ("b", "test"), ("c", "test"),
                                          ("x", "other"))]
            expected = {hop.host for hop in hops[:3]}
            met = set()
            # Whoever came first hears the later ones, so each pair meets at one end.
            while len(met) < 3:
                for hop in hops[:3]:
                    for peer in await hop.peers():
                        self.assertIn(peer, expected - {hop.host})
                        met.add(frozenset((hop.host, peer)))
                await asyncio.sleep(0.2)
            self.assertEqual(await hops[3].peers(), [])

    async def test_a_peer_needs_its_proof_of_work(self):
        async with asyncio.timeout(60):
            port = free_port()
            strict = await self.network.hop("strict", "--tcp-listen", f"127.0.0.1:{port}", bits=14)
            weak, strong = [
                await self.network.hop(f"b{bits}", "--tcp-connect", f"127.0.0.1:{port}", bits=bits)
                for bits in (1, 14)]
            while strong.host not in (peers := await strict.peers()):
                await asyncio.sleep(0.1)
            await asyncio.sleep(1)
            # A weak stamp has fourteen bits by chance once in 8192 times.
            self.assertEqual(await strict.peers(), [strong.host], (peers, weak.host))

    async def test_the_proof_of_work_does_not_hold_up_the_start(self):
        async with asyncio.timeout(20):
            # This one takes minutes, so it is still running at the end.
            hop = await self.network.hop("a", bits=32)
            _, status, host = await hop.request(0xF0, "self.rns")
            self.assertEqual((status, host), (0, hop.host))
            await asyncio.sleep(1)
            started = time.monotonic()
            self.assertEqual(await hop.stop(), 0)
            self.assertLess(time.monotonic() - started, 5)

    async def test_the_proof_of_work_is_kept(self):
        async with asyncio.timeout(60):
            log = self.network.directory / "a.log"
            hop = await self.network.hop("a", "--tcp-listen", f"127.0.0.1:{free_port()}", bits=10)
            await self.network.hop("b", "--tcp-connect", hop.arguments[-1])
            while log.read_text().count("announced on") < 1:
                await asyncio.sleep(0.05)
            await hop.stop()
            await hop.start()
            while log.read_text().count("announced on") < 2:
                await asyncio.sleep(0.05)
            self.assertEqual(log.read_text().count("preparing the announce stamp"), 1)

    async def test_bridges_behind_shared_instances_reach_each_other(self):
        async with asyncio.timeout(100):
            port, module = free_port(), await Module().start()
            near = await self.network.daemon("near", {
                "type": "TCPServerInterface", "listen_ip": "127.0.0.1", "listen_port": port})
            far = await self.network.daemon("far", {
                "type": "TCPClientInterface", "target_host": "127.0.0.1", "target_port": port})
            # This proof of work ends after Reticulum's own first announce is due.
            acceptor = await self.network.hop("b", f"--shared-instance={far.port}", "--forward",
                                              f"127.0.0.1:{module.port}", bits=22)
            dialer = await self.network.hop("a", f"--shared-instance={near.port}")
            for restarted in (None, far, near):
                if restarted:
                    await restarted.stop()
                    await restarted.start()
                    await asyncio.sleep(3)
                client, status, _ = await dialer.request(1, acceptor.host)
                self.assertEqual(status, 0, restarted and restarted.log.name)
                await exchange((client, await module.accept()), 100_000)

    async def test_a_restarted_daemon_is_joined_again(self):
        async with asyncio.timeout(60):
            joined = asyncio.Queue()
            daemon = await asyncio.start_server(
                lambda *connection: joined.put_nowait(connection), "127.0.0.1", 0)
            port = daemon.sockets[0].getsockname()[1]
            await self.network.hop("a", f"--shared-instance={port}")
            for _ in range(3):
                reader, writer = await joined.get()
                # The bridge announces itself on every new connection.
                self.assertEqual(await reader.readexactly(1), b"\x7e")
                writer.close()

    async def test_a_missing_daemon_is_an_error(self):
        async with asyncio.timeout(30):
            with self.assertRaises(AssertionError):
                await self.network.hop("a", f"--shared-instance={free_port()}")
            self.assertEqual(await self.network.hops[0].process.wait(), 1)
