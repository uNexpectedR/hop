"""The SOCKS5 subset local applications use to reach the bridge.

`CONNECT <32 hex digits>.rns` opens a stream. `RESOLVE self.rns` (command 0xF0, as in Tor's
SOCKS extensions) returns this bridge's own destination as a domain name. `RESOLVE peers.rns`
returns the first bridge of the same service that announced itself, and
`RESOLVE <32 hex digits>.peers.rns` the one after it. Past the last one, the status is 4.
"""

import re
from asyncio import StreamReader, StreamWriter

OK, HOST_UNREACHABLE, COMMAND_UNSUPPORTED, ADDRESS_UNSUPPORTED = 0, 4, 7, 8

CONNECT, RESOLVE_SELF, RESOLVE_PEER = "connect", "self", "peer"

_HOST = re.compile(r"([0-9a-f]{32})\.rns")
_NEXT_PEER = re.compile(r"([0-9a-f]{32})\.peers\.rns")


class InvalidRequest(OSError):
    pass


def format_host(destination: bytes) -> str:
    return destination.hex() + ".rns"


def parse_host(name: str) -> bytes | None:
    match = _HOST.fullmatch(name)
    return bytes.fromhex(match[1]) if match else None


def _parse(command: int, name: str) -> tuple[str, bytes | None] | None:
    if command == 0x01:
        target = parse_host(name)
        return (CONNECT, target) if target else None
    if name == "self.rns":
        return RESOLVE_SELF, None
    if name == "peers.rns":
        return RESOLVE_PEER, None
    match = _NEXT_PEER.fullmatch(name)
    return (RESOLVE_PEER, bytes.fromhex(match[1])) if match else None


async def read_request(reader: StreamReader, writer: StreamWriter) -> tuple[str, bytes | None]:
    """Reads one request. Requests this bridge cannot serve are answered before the error."""
    version, count = await reader.readexactly(2)
    if version != 5:
        raise InvalidRequest("not SOCKS5")
    if 0 not in await reader.readexactly(count):
        writer.write(b"\x05\xff")
        await writer.drain()
        raise InvalidRequest("client requires authentication")
    writer.write(b"\x05\x00")

    version, command, _, kind = await reader.readexactly(4)
    if version != 5:
        raise InvalidRequest("not SOCKS5")
    if kind != 3:
        await reply(writer, ADDRESS_UNSUPPORTED)
        raise InvalidRequest("only .rns names are supported")
    name = await reader.readexactly((await reader.readexactly(1))[0])
    await reader.readexactly(2)  # The port has no meaning here.
    if command not in (0x01, 0xF0):
        await reply(writer, COMMAND_UNSUPPORTED)
        raise InvalidRequest("unsupported command")
    request = _parse(command, name.decode("ascii", "replace").lower())
    if request is None:
        await reply(writer, ADDRESS_UNSUPPORTED)
        raise InvalidRequest("unsupported name")
    return request


async def reply(writer: StreamWriter, status: int, host: str | None = None):
    address = b"\x01\0\0\0\0" if host is None else bytes([3, len(host)]) + host.encode()
    writer.write(bytes([5, status, 0]) + address + b"\0\0")
    await writer.drain()
