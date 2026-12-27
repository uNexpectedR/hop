"""Direct TCP connections between neighbours on the local network.

Reticulum's automatic interface carries packets of at most 1196 bytes over UDP, of which Wi-Fi
loses some, and each loss holds up a transfer. A bridge that reaches its peer straight over that
interface therefore listens for TCP on its link-local address, and tells the address to the peer,
over the encrypted link. The peer connects back if it sees a neighbour with that address, and
Reticulum then prefers the new way. Without a connection, the streams stay on UDP.
"""

import asyncio
import logging
import socket
from ipaddress import IPv6Address

from .frame import MAX_ADDRESSES, Address
from .reticulum import Node

log = logging.getLogger("hop.direct")

CONNECT_TIMEOUT = 2
SETUP_TIMEOUT = 3
SETUP_POLL = 0.020
RETRY = 600
"""Before the next offer to a neighbour that did not connect."""
FIRST_PORT = 1024
"""Services of the system have lower ports, and listeners as here never do."""

Place = tuple[IPv6Address, int]
"""An address with its scope, which says on which of this host's networks it is."""


class Direct:
    def __init__(self, node: Node):
        self._node = node
        self._loop = asyncio.get_running_loop()
        self._listeners: dict[Place, tuple[socket.socket, asyncio.Task]] = {}
        # Neighbours that did not take the last offer, or have not yet, with its time.
        self._offered: dict[Place, float] = {}
        # At most one in each direction for a neighbour, so nobody can open many. It is `None`
        # while it is being set up.
        self._connections: dict[tuple[Place, bool], object | None] = {}
        self._tasks: set[asyncio.Task] = set()

    async def offer(self, target: bytes, channel) -> bool:
        """Tries to get a direct connection to the peer at the other end of the channel, which
        is not used for anything else yet. Returns whether there is one now, for a new link."""
        over = self._node.neighbour(target)
        if over is None:
            return False
        place, now = self._node.place(over), self._loop.time()
        self._offered = {at: when for at, when in self._offered.items() if now - when < RETRY}
        if place in self._offered:
            return False
        self._offered[place] = now
        addresses = self._listen()
        if not addresses:
            return False
        connected = False
        try:
            async with asyncio.timeout(SETUP_TIMEOUT):
                await channel.offer(addresses)
                # The peer announces itself on the new connection, which moves the path there.
                while self._node.neighbour(target) is over:
                    if channel.closed:
                        # The first bridges close a link when they do not know an offer.
                        return True
                    await asyncio.sleep(SETUP_POLL)
                connected = True
        except (TimeoutError, OSError):
            pass
        log.debug("offered a direct connection, connected=%s", connected)
        if connected:
            self._offered.pop(place, None)
        return connected or channel.closed

    def _listen(self) -> list[Address]:
        """Listens on every current address, and no longer on those that are gone."""
        current = self._node.places()[:MAX_ADDRESSES]
        for place, (listener, task) in list(self._listeners.items()):
            if place not in current or task.done():
                task.cancel()
                listener.close()
                del self._listeners[place]
        for place in current:
            if place in self._listeners:
                continue
            listener = socket.socket(socket.AF_INET6, socket.SOCK_STREAM)
            try:
                listener.setblocking(False)
                listener.bind((str(place[0]), 0, 0, place[1]))
                listener.listen()
            except OSError as error:
                log.debug("cannot listen for neighbours on %s: %s", place[0], error)
                listener.close()
                continue
            self._listeners[place] = listener, self._spawn(self._admit(listener))
        return [(place[0], listener.getsockname()[1])
                for place, (listener, _) in self._listeners.items()]

    async def _admit(self, listener: socket.socket):
        """Takes connections from present neighbours. A new one replaces the last one of the
        same neighbour, which may have started again."""
        while True:
            connection, (ip, port, _, scope) = await self._loop.sock_accept(listener)
            place = (IPv6Address(ip.split("%")[0]), scope)
            if place in self._node.neighbours():
                await self._attach((place, False), connection, port)
            else:
                log.debug("refusing a connection from elsewhere: %s", ip)
                connection.close()

    def accept(self, addresses: list[Address]):
        """Connects to a neighbour that offered the addresses. Anything else than an address of
        a present neighbour is ignored, so that a peer cannot send this bridge elsewhere.
        Returns the interface if there is a connection already."""
        neighbours = self._node.neighbours()
        found = next(((place, port) for ip, port in addresses for place in neighbours
                      if place[0] == ip and port >= FIRST_PORT), None)
        if found is None:
            log.debug("ignoring an offer from elsewhere")
            return None
        place, port = found
        key = (place, True)
        if key in self._connections:
            present = self._connections[key]
            if present is None or present.online:
                return present
        self._connections[key] = None
        self._spawn(self._connect(key, port))
        return None

    async def _connect(self, key: tuple[Place, bool], port: int):
        ip, scope = key[0]
        connection = socket.socket(socket.AF_INET6, socket.SOCK_STREAM)
        connection.setblocking(False)
        try:
            async with asyncio.timeout(CONNECT_TIMEOUT):
                await self._loop.sock_connect(connection, (str(ip), port, 0, scope))
        except (TimeoutError, OSError) as error:
            log.debug("cannot connect to a neighbour: %s", error or "no answer")
            connection.close()
            del self._connections[key]
            return
        await self._attach(key, connection, port)

    async def _attach(self, key: tuple[Place, bool], connection: socket.socket, port: int):
        last = self._connections.get(key)
        if last is not None:
            await self._node.work(last.detach)
        interface = self._node.attach(connection, key[0], port)
        self._connections[key] = interface
        log.debug("a direct connection to %s", key[0][0])

    def _spawn(self, work) -> asyncio.Task:
        task = asyncio.create_task(work)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task
