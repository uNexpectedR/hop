"""Messages exchanged on a link.

Stream bytes carry their absolute offset, so the two carriers (messages for small writes,
resources for bulk) may complete in any order.
"""

import struct
from ipaddress import IPv6Address

VERSION = 2
"""Since version 2, messages may fill the packets of the link. Before, 500-byte packets."""

HELLO = 0x4C00
"""First message in each direction: the version, and the first offset the peer may not send."""
DATA = 0x4C01
"""An offset, and the bytes from there on. A resource has the same content."""
WINDOW = 0x4C02
"""Raises the first offset the peer may not send."""
FIN = 0x4C03
"""No bytes follow this offset."""
OFFER = 0x4C04
"""Before the hello: where the sender accepts TCP from its neighbours, see `direct`."""

OFFSET_LEN = 8
ADDRESS_LEN = 18
MAX_ADDRESSES = 8

Address = tuple[IPv6Address, int]


class ProtocolError(OSError):
    """The peer broke the rules of the protocol."""


def hello(window: int) -> bytes:
    return struct.pack(">BQ", VERSION, window)


def parse_hello(body: bytes) -> tuple[int, int]:
    # Later versions may append fields.
    if len(body) < 9 or body[0] < 1:
        raise ProtocolError("malformed hello")
    return struct.unpack_from(">BQ", body)


def offer(addresses: list[Address]) -> bytes:
    return b"".join(ip.packed + port.to_bytes(2, "big") for ip, port in addresses)


def parse_offer(body: bytes) -> list[Address]:
    if len(body) % ADDRESS_LEN or len(body) > MAX_ADDRESSES * ADDRESS_LEN:
        raise ProtocolError("malformed offer")
    parts = [body[at:at + ADDRESS_LEN] for at in range(0, len(body), ADDRESS_LEN)]
    return [(IPv6Address(part[:16]), int.from_bytes(part[16:], "big")) for part in parts]


def number(value: int) -> bytes:
    return value.to_bytes(OFFSET_LEN, "big")


def parse_number(body: bytes) -> int:
    if len(body) != OFFSET_LEN:
        raise ProtocolError("malformed number")
    return int.from_bytes(body, "big")


def parse_data(body: bytes) -> tuple[int, memoryview]:
    if len(body) <= OFFSET_LEN:
        raise ProtocolError("malformed data")
    return int.from_bytes(body[:OFFSET_LEN], "big"), memoryview(body)[OFFSET_LEN:]
