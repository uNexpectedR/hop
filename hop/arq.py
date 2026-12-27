"""Delivers messages in order over single link packets.

Reticulum's channels are not used, for two reasons. They acknowledge each message with a
115-byte proof, and a lost proof cannot be replaced: its repeat is byte for byte the same
packet, which relays drop as a duplicate. And they derive their deadlines from the round trip
alone, so on a fast link a pause of some milliseconds uses up every try. Both close the link.

Here an acknowledgement is two bytes in the next packet of the other direction, every repeat
is encrypted anew, and deadlines have a lower bound. Bulk data travels as resources instead.
"""

from collections import deque

from .frame import ProtocolError

HEADER_LEN = 6
"""An acknowledgement, and for a message its sequence number and type, of two bytes each."""

SLOW_ROUND_TRIP = 0.150
"""Links with a round trip from this on count as slow: a packet costs more than waiting. One
message is in flight, and an acknowledgement waits for a message to travel with."""
WINDOW = 4
"""Messages in flight on other links."""
ACK_DELAY = 0.050
MEASURED_BYTES = 200
"""Bytes on the air for the two packets that Reticulum measures a link's round trip with."""
EXCHANGE_BYTES = 700
"""Added to the message's length: its own packet framing, a full packet of the peer that was
already on the way, and the acknowledgement."""
MAX_TRIES = 8
MIN_REPEAT_AFTER = 0.300
"""Leaves room for a busy machine."""
MAX_REPEAT_AFTER = 60.0


class GiveUp(OSError):
    """The peer did not acknowledge any repeat."""


class _Pending:
    __slots__ = ("kind", "body", "sent_at")

    def __init__(self, kind: int, body: bytes):
        self.kind, self.body, self.sent_at = kind, body, None


class Arq:
    """The state of one end. It holds no socket or timer; the caller supplies the time."""

    def __init__(self, round_trip: float):
        self._set_slow(round_trip >= SLOW_ROUND_TRIP)
        # Time on the air per byte, from the measured round trips.
        self._per_byte = round_trip / MEASURED_BYTES
        self._fastest_per_byte = self._per_byte / 2
        # Messages the peer has not acknowledged, oldest first. The first `window` may be sent.
        self._pending: deque[_Pending] = deque()
        # The sequence number of the oldest pending message.
        self._oldest = 0
        # How often the oldest message was sent, and when that is due again.
        self._tries = 0
        self._repeat_at = None
        # The sequence number of the peer's next message.
        self._expected = 0
        self._ack_at = None

    def widen(self, window: int):
        """For a path that loses nothing and carries large packets. Many are then in flight, and
        only the acknowledgements show how long one takes."""
        self._set_slow(False)
        self.window = window
        self._fastest_per_byte = 0.0

    def _set_slow(self, slow: bool):
        self.slow = slow
        self.window = 1 if slow else WINDOW
        self._ack_delay = ACK_DELAY if slow else 0.0

    def push(self, kind: int, body: bytes):
        self._pending.append(_Pending(kind, body))

    def receive(self, packet: bytes, now: float):
        """Returns the message in the packet, if it is the next one, and how many of our oldest
        messages have arrived."""
        if len(packet) != 2 and len(packet) < HEADER_LEN:
            raise ProtocolError("malformed packet")
        arrived = self._acknowledge(int.from_bytes(packet[:2], "big"), now)
        if len(packet) == 2:
            return None, arrived
        if int.from_bytes(packet[2:4], "big") != self._expected:
            # A repeat, because the acknowledgement was lost or is late, or a message after a
            # lost one, which the peer repeats as well.
            self._ack_at = now
            return None, arrived
        self._expected = (self._expected + 1) & 0xFFFF
        if self._ack_at is None:
            self._ack_at = now + self._ack_delay
        return (int.from_bytes(packet[4:6], "big"), packet[HEADER_LEN:]), arrived

    def _acknowledge(self, ack: int, now: float) -> int:
        arrived = (ack - self._oldest) & 0xFFFF
        in_flight = sum(pending.sent_at is not None for pending in self._first())
        # Zero, or an acknowledgement from the past, which wraps to a large number.
        if arrived == 0 or arrived > in_flight:
            return 0
        for _ in range(arrived):
            newest = self._pending.popleft()
        # After a repeat it is unknown which of the packets was acknowledged.
        if self._tries == 1 and newest.sent_at is not None:
            took = now - newest.sent_at
            if self.slow and took < SLOW_ROUND_TRIP / 2:
                # A busy host can make the first round trip long.
                self._set_slow(False)
            sample = took / (len(newest.body) + MEASURED_BYTES)
            self._per_byte = max((self._per_byte * 7 + sample) / 8, self._fastest_per_byte)
        self._oldest = ack
        self._tries = 1
        self._repeat_at = now + self._repeat_after(0.0) if in_flight > arrived else None
        return arrived

    def _first(self):
        return [self._pending[at] for at in range(min(self.window, len(self._pending)))]

    def _repeat_after(self, jitter: float) -> float:
        size = sum(len(pending.body) for pending in self._first()) + EXCHANGE_BYTES
        base = max(self._per_byte * size, MIN_REPEAT_AFTER)
        return min(base * 1.5 ** (max(self._tries, 1) - 1), MAX_REPEAT_AFTER) * (1 + jitter / 4)

    def deadline(self) -> float | None:
        """When `poll` has something to do next, after it returned `None`."""
        times = [at for at in (self._repeat_at, self._ack_at) if at is not None]
        return min(times, default=None)

    def poll(self, now: float, jitter: float) -> bytes | None:
        """The next packet to send. Call until it returns `None`. `jitter` in 0..1 spreads
        repeats, so that two ends that collided do not do so again."""
        first = self._first()
        if self._repeat_at is not None and self._repeat_at <= now:
            if self._tries >= MAX_TRIES:
                raise GiveUp("the peer stopped answering")
            self._tries += 1
            self._repeat_at = None
            for pending in first:
                pending.sent_at = None
        for index, pending in enumerate(first):
            if pending.sent_at is None:
                if self._repeat_at is None:
                    self._tries = max(self._tries, 1)
                    self._repeat_at = now + self._repeat_after(jitter)
                pending.sent_at = now
                self._ack_at = None
                sequence = (self._oldest + index) & 0xFFFF
                head = (self._expected, sequence, pending.kind)
                return b"".join(field.to_bytes(2, "big") for field in head) + pending.body
        if self._ack_at is not None and self._ack_at <= now:
            return self.last_ack()
        return None

    def last_ack(self) -> bytes | None:
        """The acknowledgement the peer is still waiting for, to send before closing."""
        if self._ack_at is None:
            return None
        self._ack_at = None
        return self._expected.to_bytes(2, "big")
