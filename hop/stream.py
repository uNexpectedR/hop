"""Moves one local socket's bytes over one link."""

import asyncio
import logging
import random
import socket
import struct
from asyncio import StreamReader, StreamWriter
from collections import deque
from collections.abc import Callable

from . import arq, frame
from .frame import ProtocolError
from .reassembly import Reassembly
from .reticulum import CLOSED, PACKET, Link, Node

log = logging.getLogger("hop.stream")

FIRST_WINDOW = 256 * 1024
"""Bytes a peer may send ahead of what the local application has read, at first and at most."""
MAX_WINDOW = 2 * 1024 * 1024
SEND_BUFFER = 1024 * 1024

OLD_MESSAGE = 431 - arq.HEADER_LEN
"""What the first version of the protocol can receive."""
MAX_MESSAGE = 8 * 1024
WIDE_PACKET = 12 * 1024
"""Links with packets from this size on lead only over TCP, which loses nothing. Bulk data then
fills packets, many of them in flight, because a resource waits for several round trips."""
WIDE_WINDOW = 1024 * 1024
"""Bytes in flight there."""
GATHER = 0.010
"""On a slow link small writes are gathered for this long, and while a message is in flight."""

FIRST_RESOURCE = 64 * 1024
MIN_RESOURCE = 4 * 1024
MAX_RESOURCE = 512 * 1024
RESOURCE_FAST = 0.5
RESOURCE_SLOW = 4.0
RESOURCE_ATTEMPTS = 5

HELLO_TIMEOUT = 30
HALF_CLOSED_TIMEOUT = 300
"""Long enough for a repeated transfer on a slow link. The link itself notices a lost peer."""
CLOSE_GRACE = 10


class LinkClosed(ConnectionResetError):
    def __init__(self):
        super().__init__("link closed")


class Channel:
    """Exchanges the messages of a link, until either end closes it."""

    def __init__(self, node: Node, link: Link, initiator: bool):
        self.node, self.initiator = node, initiator
        self.round_trip = link.round_trip
        self.max_message = OLD_MESSAGE
        self.wide = False
        self.events: asyncio.Queue[tuple[int, bytes] | None] = asyncio.Queue()
        """The type and body of each message, with `DATA` for a resource. Ends with `None`."""
        self._link = link
        self._loop = asyncio.get_running_loop()
        self._arq = arq.Arq(self.round_trip)
        self._arrivals: deque[asyncio.Future] = deque()
        self._timer = None
        self._packets: list[bytes] = []
        self._sending = False
        self._closed = False
        self._ended = asyncio.Event()
        log.debug("link open, round trip %.1f ms, packets of %d bytes",
                  self.round_trip * 1000, link.max_packet)
        node.channels.add(self)
        link.listen(self._on_event)

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def slow(self) -> bool:
        return self._arq.slow

    @property
    def window(self) -> int:
        return self._arq.window

    def _on_event(self, kind: str, data: bytes | None):
        if self._closed:
            return
        if kind == CLOSED:
            self._end()
        elif kind == PACKET:
            try:
                message, arrived = self._arq.receive(data, self._loop.time())
            except ProtocolError as error:
                log.debug("closing the link: %s", error)
                self.close()
                return
            for _ in range(arrived):
                arrival = self._arrivals.popleft()
                if not arrival.done():
                    arrival.set_result(None)
            if message:
                self.events.put_nowait(message)
            self._poll()
        else:
            self.events.put_nowait((frame.DATA, data))

    def send(self, kind: int, body: bytes) -> asyncio.Future:
        """The result is there when the message has arrived."""
        arrival = self._loop.create_future()
        # An owner that has ended does not look at it any more.
        arrival.add_done_callback(lambda done: done.cancelled() or done.exception())
        if self._closed:
            arrival.set_exception(LinkClosed())
        else:
            self._arrivals.append(arrival)
            self._arq.push(kind, body)
            self._poll()
        return arrival

    def _poll(self):
        if self._timer:
            self._timer.cancel()
            self._timer = None
        try:
            while packet := self._arq.poll(self._loop.time(), random.random()):
                self._packets.append(packet)
        except arq.GiveUp as error:
            log.debug("%s", error)
            self.close()
            return
        deadline = self._arq.deadline()
        if deadline is not None:
            self._timer = self._loop.call_at(deadline, self._poll)
        self._flush()

    def _flush(self):
        """Sends in order, on another thread because a connection can stall."""
        if self._sending or not (self._packets or self._closed):
            return
        self._sending = True
        packets, self._packets = self._packets, []
        closing = self._closed

        def work():
            self._link.send(packets)
            if closing:
                self._link.close()

        def done(result: asyncio.Future):
            if not result.cancelled() and result.exception():
                log.debug("cannot send: %s", result.exception())
            if closing:
                self._ended.set()
                self.node.channels.discard(self)
            else:
                self._sending = False
                self._flush()

        asyncio.ensure_future(self.node.work(work)).add_done_callback(done)

    async def send_resource(self, body: bytes):
        for attempt in range(1, RESOURCE_ATTEMPTS + 1):
            if self._closed:
                break
            if await self.node.transfer(self._link.send_resource, body):
                return
            # The receiver discards ranges it already has, so repeating one is safe.
            log.debug("a resource failed, attempt %d", attempt)
            await asyncio.sleep(0.1 * 2 ** attempt)
        raise LinkClosed()

    def _end(self):
        if self._timer:
            self._timer.cancel()
        self._closed = True
        self.events.put_nowait(None)
        for arrival in self._arrivals:
            if not arrival.done():
                arrival.set_exception(LinkClosed())
        self._arrivals.clear()
        self._flush()

    def close(self):
        if not self._closed:
            if ack := self._arq.last_ack():
                self._packets.append(ack)
            self._end()

    async def ended(self):
        await self._ended.wait()

    async def greet(self):
        await self.send(frame.HELLO, frame.hello(FIRST_WINDOW))

    async def offer(self, addresses: list[frame.Address]):
        """Tells the peer where it can connect to this host directly."""
        await self.send(frame.OFFER, frame.offer(addresses))

    async def expect_hello(self, on_offer: Callable | None = None) -> int:
        """Waits for the peer's hello and returns the window it grants."""
        offered = False
        while True:
            async with asyncio.timeout(HELLO_TIMEOUT):
                event = await self.events.get()
            if event is None:
                raise LinkClosed()
            kind, body = event
            if kind == frame.OFFER and not offered:
                offered = True
                addresses = frame.parse_offer(body)
                if on_offer:
                    on_offer(addresses)
                continue
            if kind != frame.HELLO:
                raise ProtocolError("no hello")
            version, window = frame.parse_hello(body)
            if version >= 2:
                fits = self._link.max_packet - arq.HEADER_LEN
                self.wide = self._link.max_packet >= WIDE_PACKET
                self.max_message = fits if self.wide else min(fits, MAX_MESSAGE)
                if self.wide:
                    self._arq.widen(max(WIDE_WINDOW // fits, arq.WINDOW))
            return window


class Stream:
    """Copies both directions until both have ended. `limit` is the window from the peer's
    hello."""

    def __init__(self, channel: Channel, reader: StreamReader, writer: StreamWriter, limit: int):
        self._channel, self._reader, self._writer = channel, reader, writer
        self._loop = asyncio.get_running_loop()
        self._result = self._loop.create_future()
        # Sending
        self._buffer = bytearray()
        self._offset = 0
        self._limit = limit
        self._eof = self._fin_sent = False
        self._in_flight = self._small_in_flight = 0
        self._bulk = None
        self._bulk_size = MIN_RESOURCE if channel.slow else FIRST_RESOURCE
        self._wake, self._room = asyncio.Event(), asyncio.Event()
        # Receiving
        self._received = Reassembly(FIRST_WINDOW, MAX_WINDOW)
        self._readable = asyncio.Event()
        self._write_ended = self._peer_gone = False
        self._active_at = self._loop.time()

    async def run(self):
        """After an error the local connection is reset, so that the data does not look
        complete."""
        parts = (self._read(), self._pump(), self._receive(), self._write(), self._watch())
        tasks = [asyncio.create_task(self._guard(part)) for part in parts]
        try:
            await self._result
            # The initiator closes, so its close cannot overtake the acceptor's last receipt.
            if not self._channel.initiator and not self._peer_gone:
                try:
                    async with asyncio.timeout(CLOSE_GRACE):
                        while not self._peer_gone:
                            self._wake.clear()
                            await self._wake.wait()
                except TimeoutError:
                    pass
        except BaseException:
            reset(self._writer)
            raise
        finally:
            for task in tasks:
                task.cancel()
            if self._bulk:
                self._bulk.cancel()
            self._channel.close()
            self._writer.close()

    async def _guard(self, part):
        try:
            await part
        except Exception as error:
            if not self._result.done():
                self._result.set_exception(error)

    def _check(self):
        """Ends the stream when everything is done."""
        sent = self._peer_gone or (self._fin_sent and not self._in_flight)
        if self._write_ended and sent and not self._result.done():
            self._result.set_result(None)

    async def _watch(self):
        while True:
            await asyncio.sleep(HALF_CLOSED_TIMEOUT / 10)
            idle = self._loop.time() - self._active_at
            if (self._write_ended or self._fin_sent) and idle > HALF_CLOSED_TIMEOUT:
                raise TimeoutError("half-closed stream is idle")

    async def _read(self):
        while not self._eof:
            while len(self._buffer) >= SEND_BUFFER:
                self._room.clear()
                await self._room.wait()
            data = await self._reader.read(SEND_BUFFER)
            self._active_at = self._loop.time()
            self._eof = not data
            self._buffer += data
            self._wake.set()

    async def _pump(self):
        while True:
            await self._wake.wait()
            self._wake.clear()
            if self._channel.slow and self._buffer and not self._small_in_flight:
                await asyncio.sleep(GATHER)
            self._send_all()
            self._check()

    def _take(self, size: int) -> bytes:
        body = frame.number(self._offset) + self._buffer[:size]
        del self._buffer[:size]
        self._offset += size
        self._room.set()
        return body

    def _send_all(self):
        channel = self._channel
        payload = channel.max_message - frame.OFFSET_LEN
        # Below this, messages finish sooner than a resource's extra round trips.
        bulk_min = arq.WINDOW * payload
        while available := min(len(self._buffer), max(self._limit - self._offset, 0)):
            if len(self._buffer) >= bulk_min and not channel.wide:
                if self._bulk:
                    break
                size = min(available, self._bulk_size)
                self._bulk = asyncio.create_task(self._send_bulk(size, self._take(size)))
                self._track(self._bulk)
            else:
                if self._small_in_flight >= channel.window:
                    break
                self._small_in_flight += 1
                sent = channel.send(frame.DATA, self._take(min(available, payload)))
                sent.add_done_callback(self._small_arrived)
                self._track(sent)
        if self._eof and not self._buffer and not self._fin_sent:
            self._fin_sent = True
            self._track(channel.send(frame.FIN, frame.number(self._offset)))

    def _small_arrived(self, _):
        self._small_in_flight -= 1

    async def _send_bulk(self, size: int, body: bytes):
        started = self._loop.time()
        await self._channel.send_resource(body)
        took = self._loop.time() - started
        if took > RESOURCE_SLOW:
            self._bulk_size = max(self._bulk_size // 2, MIN_RESOURCE)
        elif took < RESOURCE_FAST and size == self._bulk_size:
            self._bulk_size = min(self._bulk_size * 2, MAX_RESOURCE)

    def _track(self, sending: asyncio.Future):
        self._in_flight += 1
        sending.add_done_callback(self._settled)

    def _settled(self, sent: asyncio.Future):
        self._in_flight -= 1
        self._active_at = self._loop.time()
        if sent is self._bulk:
            self._bulk = None
        if not sent.cancelled() and sent.exception():
            self._lost(sent.exception())
        self._wake.set()

    def _lost(self, error: BaseException):
        """The link is gone. That is fine if only the local write remains."""
        if self._received.received_all and self._fin_sent:
            self._peer_gone = True
            self._wake.set()
            self._check()
        elif not self._result.done():
            self._result.set_exception(error)

    async def _receive(self):
        while event := await self._channel.events.get():
            self._active_at = self._loop.time()
            kind, body = event
            if kind == frame.DATA:
                self._received.insert(*frame.parse_data(body))
                self._readable.set()
            elif kind == frame.WINDOW:
                self._limit = max(self._limit, frame.parse_number(body))
                self._wake.set()
            elif kind == frame.FIN:
                self._received.finish(frame.parse_number(body))
                self._readable.set()
            elif kind in (frame.HELLO, frame.OFFER):
                raise ProtocolError("repeated greeting")
        self._lost(LinkClosed())

    async def _write(self):
        while not self._received.finished:
            data = self._received.take()
            if data is None:
                self._readable.clear()
                await self._readable.wait()
                continue
            self._writer.write(data)
            await self._writer.drain()
            self._active_at = self._loop.time()
            limit = self._received.consumed(len(data))
            if limit is not None and not self._peer_gone:
                self._track(self._channel.send(frame.WINDOW, frame.number(limit)))
        self._writer.write_eof()
        self._write_ended = True
        self._check()


def reset(writer: StreamWriter):
    connection = writer.get_extra_info("socket")
    if connection is not None:
        try:
            connection.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        except OSError:
            pass
    writer.transport.abort()
