"""The parts of the bridge that need no network."""

import asyncio
import hashlib
import itertools
import random
import unittest

from hop import arq, frame, peers, socks, stamper
from hop.__main__ import parse
from hop.frame import ProtocolError
from hop.reassembly import Reassembly

ROUND_TRIP = 0.8


class Frames(unittest.TestCase):
    def test_round_trip(self):
        self.assertEqual(frame.parse_hello(frame.hello(7)), (frame.VERSION, 7))
        self.assertEqual(frame.parse_number(frame.number(1 << 40)), 1 << 40)
        offset, data = frame.parse_data(frame.number(9) + b"abc")
        self.assertEqual((offset, bytes(data)), (9, b"abc"))

    def test_later_versions_may_append_fields(self):
        self.assertEqual(frame.parse_hello(b"\x09" + bytes(7) + b"\x05more"), (9, 5))

    def test_malformed(self):
        for parse_body, body in ((frame.parse_hello, b""), (frame.parse_hello, b"\1\2"),
                                 (frame.parse_hello, bytes(9)), (frame.parse_number, bytes(7)),
                                 (frame.parse_data, bytes(8))):
            with self.assertRaises(ProtocolError):
                parse_body(body)


class Arq(unittest.TestCase):
    def test_an_answer_carries_the_acknowledgement(self):
        a, b = arq.Arq(ROUND_TRIP), arq.Arq(ROUND_TRIP)
        a.push(7, b"question")
        self.assertEqual(b.receive(a.poll(0, 0), 0), ((7, b"question"), 0))
        b.push(8, b"answer")
        packet = b.poll(0, 0)
        self.assertIsNone(b.poll(arq.ACK_DELAY, 0))
        self.assertEqual(a.receive(packet, 0.8), ((8, b"answer"), 1))
        # With no answer to give, the acknowledgement travels alone.
        self.assertIsNone(a.poll(0.8, 0))
        self.assertEqual(b.receive(a.poll(0.8 + arq.ACK_DELAY, 0), 1), (None, 1))
        self.assertIsNone(b.deadline())

    def test_a_silent_peer_is_given_up(self):
        a, now, sent = arq.Arq(0.001), 0.0, 0
        a.push(1, b"x")
        with self.assertRaises(arq.GiveUp):
            while True:
                while a.poll(now, 0):
                    sent += 1
                now = a.deadline()
        self.assertEqual(sent, arq.MAX_TRIES)
        self.assertGreater(now, 10)

    def test_a_busy_start_does_not_make_a_link_slow_for_good(self):
        a, b = arq.Arq(ROUND_TRIP), arq.Arq(0.001)
        a.push(1, b"x")
        b.receive(a.poll(0, 0), 0)
        self.assertTrue(a.slow)
        a.receive(b.poll(0, 0), 0.001)
        self.assertFalse(a.slow)

    def test_malformed(self):
        for size in (0, 1, 3, 5):
            with self.assertRaises(ProtocolError):
                arq.Arq(0.001).receive(bytes(size), 0)

    def test_messages_arrive_once_and_in_order_over_a_bad_link(self):
        for seed, round_trip in itertools.product(range(30), (0.01, 0.5)):
            chance = random.Random(seed)
            ends = [arq.Arq(round_trip), arq.Arq(round_trip)]
            wanted = [[bytes([side, at]) for at in range(40)] for side in (0, 1)]
            got, arrived, air, now = [[], []], [0, 0], [], 0.0
            for side in (0, 1):
                for body in wanted[side]:
                    ends[side].push(5, body)
            while len(got[0]) + len(got[1]) < 80 or sum(arrived) < 80:
                for side in (0, 1):
                    while packet := ends[side].poll(now, chance.random()):
                        if chance.random() > 0.2:
                            # Some overtake others, and some come twice.
                            for _ in range(1 + (chance.random() < 0.1)):
                                late = now + round_trip / 2 * (1 + chance.random())
                                air.append((late, 1 - side, packet))
                air.sort()
                times = [at for at, *_ in air[:1]]
                times += [at for end in ends if (at := end.deadline()) is not None]
                now = max(now, min(times))
                while air and air[0][0] <= now:
                    _, side, packet = air.pop(0)
                    message, count = ends[side].receive(packet, now)
                    arrived[side] += count
                    if message:
                        got[side].append(message[1])
            self.assertEqual(got, [wanted[1], wanted[0]])

    def test_a_wide_window_survives_a_loss(self):
        a, b = arq.Arq(0.010), arq.Arq(0.010)
        a.widen(16)
        for number in range(40):
            a.push(frame.DATA, bytes([number]) * 1000)
        now, count, received = 0.0, 0, []
        while len(received) < 40:
            sent = list(iter(lambda: a.poll(now, 0), None))
            for packet in sent:
                count += 1
                if count == 5:
                    continue
                message, _ = b.receive(packet, now)
                if message:
                    received.append(message[1][0])
            now += 0.010
            answer = b.poll(now, 0)
            if answer:
                a.receive(answer, now)
            elif not sent:
                now = a.deadline()
        self.assertEqual(received, list(range(40)))
        self.assertLess(count, 40 + 16 + 1)
        self.assertLess(now, 2)

    def test_sequence_numbers_wrap(self):
        a, b = arq.Arq(0.001), arq.Arq(0.001)
        for at in range(70_000):
            a.push(1, at.to_bytes(4, "big"))
            message, _ = b.receive(a.poll(at, 0), at)
            self.assertEqual(message, (1, at.to_bytes(4, "big")))
            self.assertEqual(a.receive(b.poll(at, 0), at), (None, 1))


class Reordering(unittest.TestCase):
    def drain(self, received: Reassembly) -> bytes:
        out = b""
        while (data := received.take()) is not None:
            out += data
            received.consumed(len(data))
        return out

    def test_reorders_and_ignores_repeats(self):
        received = Reassembly(100, 100)
        received.insert(3, b"def")
        self.assertIsNone(received.take())
        for offset, data in ((3, b"def"), (0, b"abc"), (0, b"abc"), (4, b"efgh")):
            received.insert(offset, data)
        received.finish(8)
        self.assertTrue(received.received_all and not received.finished)
        self.assertEqual(self.drain(received), b"abcdefgh")
        self.assertTrue(received.finished)

    def test_an_empty_stream_finishes(self):
        received = Reassembly(10, 10)
        received.finish(0)
        self.assertTrue(received.finished)

    def test_the_window_moves_and_grows_with_consumption(self):
        received = Reassembly(8, 16)
        with self.assertRaises(ProtocolError):
            received.insert(4, bytes(5))
        received.insert(0, bytes(8))
        self.assertIsNone(received.consumed(1))
        self.assertEqual(received.consumed(1), 10)
        self.assertEqual(received.consumed(6), 24)
        received.insert(8, bytes(16))
        with self.assertRaises(ProtocolError):
            received.insert(24, b"x")

    def test_tiny_early_ranges_are_bounded(self):
        received = Reassembly(1000, 1000)
        with self.assertRaises(ProtocolError):
            for offset in range(1, 999, 2):
                received.insert(offset, b"x")

    def test_the_end_is_final(self):
        received = Reassembly(100, 100)
        received.insert(5, b"abc")
        with self.assertRaises(ProtocolError):
            received.finish(7)
        received.finish(8)
        for wrong in (lambda: received.finish(9), lambda: received.insert(7, b"xy")):
            with self.assertRaises(ProtocolError):
                wrong()

    def test_any_order(self):
        chance, data = random.Random(1), random.Random(2).randbytes(5000)
        for _ in range(50):
            cuts = sorted({0, 5000, *chance.sample(range(5000), 20)})
            parts = [(at, data[at:end]) for at, end in zip(cuts, cuts[1:])] * 2
            chance.shuffle(parts)
            received = Reassembly(10_000, 10_000)
            for offset, part in parts:
                received.insert(offset, part)
            received.finish(5000)
            self.assertEqual(self.drain(received), data)


class Peers(unittest.TestCase):
    def walk(self, table: peers.Peers, now: float) -> list[bytes]:
        found = [None]
        while (peer := table.next(found[-1], now)) is not None:
            found.append(peer)
        return found[1:]

    def test_lists_each_peer_once(self):
        table = peers.Peers()
        self.assertEqual(self.walk(table, 0), [])
        self.assertTrue(table.heard(b"b", 0))
        self.assertTrue(table.heard(b"a", 0))
        self.assertFalse(table.heard(b"b", 0))
        self.assertEqual(self.walk(table, 0), [b"a", b"b"])

    def test_forgets_silent_peers(self):
        table = peers.Peers()
        table.heard(b"a", 0)
        table.heard(b"b", peers.LIFETIME - 1)
        self.assertEqual(self.walk(table, peers.LIFETIME), [b"b"])
        self.assertTrue(table.heard(b"a", peers.LIFETIME))

    def test_is_bounded(self):
        table = peers.Peers()
        for at in range(peers.CAPACITY + 1):
            table.heard(at.to_bytes(2, "big"), at / 1000)
        found = self.walk(table, 2)
        self.assertEqual(len(found), peers.CAPACITY)
        self.assertNotIn(b"\0\0", found)


class Socks(unittest.TestCase):
    NAME = "00112233445566778899aabbccddeeff"

    def serve(self, data: bytes):
        async def run():
            reader = asyncio.StreamReader()
            reader.feed_data(data)
            reader.feed_eof()

            class Writer:
                sent = b""

                def write(self, data):
                    self.sent += data

                async def drain(self):
                    pass

            writer = Writer()
            try:
                return await socks.read_request(reader, writer), writer.sent
            except (OSError, EOFError) as error:
                return type(error), writer.sent
        return asyncio.run(run())

    def request(self, command: int, name: str) -> bytes:
        return bytes([5, 1, 0, 5, command, 0, 3, len(name)]) + name.encode() + b"\0\0"

    def test_requests(self):
        target = bytes.fromhex(self.NAME)
        for command, name, wanted in (
            (1, self.NAME + ".rns", ("connect", target)),
            (1, self.NAME.upper() + ".RNS", ("connect", target)),
            (0xF0, "self.rns", ("self", None)),
            (0xF0, "peers.rns", ("peer", None)),
            (0xF0, self.NAME + ".peers.rns", ("peer", target)),
        ):
            self.assertEqual(self.serve(self.request(command, name)), (wanted, b"\5\0"))

    def test_refusals(self):
        for data, answer in (
            (b"\4\1\0", b""),
            (b"\5\1\2", b"\5\xff"),
            (self.request(1, "example.com"), b"\5\0\5\x08\0\1" + bytes(6)),
            (self.request(1, "self.rns"), b"\5\0\5\x08\0\1" + bytes(6)),
            (self.request(1, self.NAME + "\n.rns"), b"\5\0\5\x08\0\1" + bytes(6)),
            (self.request(0xF0, self.NAME + ".rns"), b"\5\0\5\x08\0\1" + bytes(6)),
            (self.request(2, self.NAME + ".rns"), b"\5\0\5\x07\0\1" + bytes(6)),
            (b"\5\1\0\5\1\0\1\x7f\0\0\1\0\x50", b"\5\0\5\x08\0\1" + bytes(6)),
        ):
            self.assertEqual(self.serve(data), (socks.InvalidRequest, answer))

    def test_a_request_may_be_cut(self):
        whole = self.request(1, self.NAME + ".rns")
        for size in range(len(whole)):
            self.assertIs(self.serve(whole[:size])[0], asyncio.IncompleteReadError)


class Stamps(unittest.TestCase):
    def test_a_stamp_has_the_bits(self):
        for bits in (8, 18):
            stamp = stamper.generate(b"material", bits, 14)
            digest = hashlib.sha256(b"material" + stamp).digest()
            self.assertEqual(len(stamp), 14)
            self.assertEqual(int.from_bytes(digest, "big") >> (256 - bits), 0)


class CommandLine(unittest.TestCase):
    BASE = ["--state-dir", "x", "--service", "storage"]

    def test_accepts(self):
        args = parse(self.BASE + ["--tcp-connect", "[fe80::1%en0]:4242", "--tcp-connect",
                                  "example.org:1", "--auto", "--", "node", "{socks}", "--", "{port}"])
        self.assertEqual(args.tcp_connect, [("fe80::1%en0", 4242), ("example.org", 1)])
        self.assertEqual(args.command, ["node", "{socks}", "--", "{port}"])
        self.assertIsNone(args.shared_instance)
        self.assertEqual(parse(self.BASE + ["--shared-instance"]).shared_instance, 0)
        self.assertEqual(parse(self.BASE + ["--shared-instance=37428"]).shared_instance, 37428)

    def test_refuses(self):
        import contextlib
        import io
        for extra in (["--socks", "0.0.0.0:1"], ["--forward", "192.168.1.2:80"],
                      ["--socks", "localhost:1"], ["--stamp-bits", "33"],
                      ["--announce-interval", "59"], ["--tcp-listen", "1234"],
                      ["--tcp-connect", "a\nb:1"], ["--shared-instance", "--auto"],
                      ["--", "node"], ["--", "node", "{socks}"], ["--", "node", "{port}"]):
            with self.subTest(extra), contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit) as raised:
                    parse(self.BASE + extra)
                self.assertEqual(raised.exception.code, 2)
