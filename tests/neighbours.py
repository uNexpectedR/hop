"""The bridge with a stand-in for the automatic interface: two of those never meet on one host.
It has one neighbour, on a UDP port of this host:

    neighbours.py <own port> <its port> <delay> <lose> <options of the bridge>

What it sends takes `delay` seconds, and one of `lose` packets is lost (none at 0). While the
file `silent` is in the working directory, all are lost."""

import os
import socket
import sys
import threading
import time
from collections import deque
from queue import SimpleQueue

from RNS.Interfaces import AutoInterface
from RNS.Interfaces.Interface import Interface

from hop import __main__

OWN, PEER = int(sys.argv[1]), int(sys.argv[2])
DELAY, LOSE = float(sys.argv[3]), int(sys.argv[4])


class Neighbour(AutoInterface.AutoInterfacePeer):
    def process_outgoing(self, data):
        self.owner.sent += 1
        if not (LOSE and self.owner.sent % LOSE == 0) and not os.path.exists("silent"):
            self.owner.air.put((time.monotonic() + DELAY, data))


class Loopback(AutoInterface.AutoInterface):
    def __init__(self, owner, configuration):
        Interface.__init__(self)
        self.name, self.owner = configuration["name"], owner
        self.HW_MTU, self.FIXED_MTU = AutoInterface.AutoInterface.HW_MTU, True
        self.IN = self.online = True
        self.OUT = False
        self.mif_deque, self.mif_deque_times = deque(maxlen=48), deque(maxlen=48)
        self.adopted_interfaces, self.peers = {"lo0": "::1"}, {}
        self.spawned_interfaces, self.link_local_addresses = {}, []
        self.announce_rate_target = None
        self.bitrate = 10_000_000
        self.interface_servers, self.discovery_sockets = {}, []
        self.sent, self.air = 0, SimpleQueue()
        self.udp = socket.socket(socket.AF_INET6, socket.SOCK_DGRAM)
        self.udp.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1 << 20)
        self.udp.bind(("::1", OWN))

    def final_init(self):
        self.OUT = True
        self.add_peer("::1", "lo0")
        for work in (self.receive, self.deliver):
            threading.Thread(target=work, daemon=True).start()

    def receive(self):
        while True:
            self.process_incoming(self.udp.recv(2048), "::1")

    def deliver(self):
        while True:
            due, data = self.air.get()
            time.sleep(max(due - time.monotonic(), 0))
            self.udp.sendto(data, ("::1", PEER))


AutoInterface.AutoInterface, AutoInterface.AutoInterfacePeer = Loopback, Neighbour
del sys.argv[1:5]
__main__.main()
