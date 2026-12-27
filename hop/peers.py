"""Bridges of the same service, known from their announces."""

LIFETIME = 3 * 1800
"""Three times the default announce interval."""
CAPACITY = 1024
"""Anyone can announce, so the table is bounded."""


class Peers:
    def __init__(self):
        # Destinations with the time of their last announce, the oldest first.
        self._heard: dict[bytes, float] = {}

    def heard(self, peer: bytes, now: float) -> bool:
        """Returns whether the peer was unknown."""
        known = self._heard.pop(peer, None)
        self._heard[peer] = now
        while len(self._heard) > CAPACITY or now - next(iter(self._heard.values())) >= LIFETIME:
            del self._heard[next(iter(self._heard))]
        return known is None or now - known >= LIFETIME

    def next(self, previous: bytes | None, now: float) -> bytes | None:
        """The first peer after `previous`, in the order of their hashes. A caller that walks
        the table this way sees every peer that stays in it, whatever changes in between."""
        return min(
            (peer for peer, at in self._heard.items()
             if now - at < LIFETIME and (previous is None or peer > previous)),
            default=None,
        )
