"""Puts received ranges back in order and enforces the receive window."""

from collections import deque

from .frame import ProtocolError

RANGE_COST = 32
"""What keeping a range costs besides its bytes, so that many tiny ones count as well."""


class Reassembly:
    """Bytes held never exceed twice the window: contiguous data is bounded by the granted limit
    and early ranges are capped separately. The window starts small, and doubles each time the
    local application has read a whole window, so a peer whose data nobody wants cannot take
    much memory."""

    def __init__(self, window: int, max_window: int):
        self._window, self._max_window = window, max_window
        self._limit = window
        self._next = 0
        self._consumed = 0
        # What `_consumed` has to reach for the window to double.
        self._grow_at = window
        self._end = None
        self._early: dict[int, memoryview] = {}
        self._early_bytes = 0
        self._ready: deque[memoryview] = deque()

    def insert(self, offset: int, data: memoryview):
        end = offset + len(data)
        if end > self._limit:
            raise ProtocolError("data beyond the window")
        if self._end is not None and end > self._end:
            raise ProtocolError("data beyond the end")
        # A sender repeats a range when the delivery receipt was lost.
        if end <= self._next or offset in self._early:
            return
        if offset > self._next:
            self._early_bytes += len(data) + RANGE_COST
            if self._early_bytes > self._window:
                raise ProtocolError("too much data out of order")
            self._early[offset] = data
            return
        self._append(offset, data)
        while self._early:
            offset = min(self._early)
            if offset > self._next:
                break
            data = self._early.pop(offset)
            self._early_bytes -= len(data) + RANGE_COST
            self._append(offset, data)

    def _append(self, offset: int, data: memoryview):
        data = data[self._next - offset:]
        if data:
            self._next += len(data)
            self._ready.append(data)

    def finish(self, end: int):
        if self._end not in (None, end):
            raise ProtocolError("conflicting ends")
        highest = max((at + len(data) for at, data in self._early.items()), default=self._next)
        if max(highest, self._next) > end:
            raise ProtocolError("data beyond the end")
        self._end = end

    def take(self) -> memoryview | None:
        """The next bytes for the application. Call `consumed` when it has them."""
        return self._ready.popleft() if self._ready else None

    def consumed(self, count: int) -> int | None:
        """Returns the new limit to announce, once enough was consumed to be worth a message."""
        self._consumed += count
        if self._end is not None or self._consumed + self._window - self._limit < self._window // 4:
            return None
        if self._consumed >= self._grow_at:
            self._window = min(self._window * 2, self._max_window)
            self._grow_at = self._consumed + self._window
        self._limit = self._consumed + self._window
        return self._limit

    @property
    def received_all(self) -> bool:
        return self._end == self._next

    @property
    def finished(self) -> bool:
        return self._end == self._consumed
