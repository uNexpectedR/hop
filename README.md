# Hop on Reticulum

Carries the libp2p connections of a Logos module over [Reticulum](https://reticulum.network/).
It is an optional add-on, and uses the reference implementation of Reticulum by Mark Qvist, the
Python package `rns`, as a separate dependency. None of its code is in this repository, and it has
[a license of its own](#license-of-reticulum).

The bridge is a Reticulum node that runs next to the module, on the same host. The module
dials peers through the bridge's SOCKS5 port, and the bridge connects inbound streams to the
module's loopback listener:

```
module ── SOCKS5 ──> bridge ── Reticulum link ──> bridge ── loopback TCP ──> module
```

Peers are named by their Reticulum destination, `/rns/<32 hex digits>`, and not by an IP
address. The destination is derived from the keys in `--state-dir`, so it stays the same when
the node moves. Reticulum encrypts every link; libp2p's Noise handshake runs inside it and
authenticates the peer id.

## Install

It needs Python 3.11 or later. This installs the program `hop`, and with it `rns` 1.6.2 and
`cryptography`, in this directory:

```bash
python3 -m venv .venv && .venv/bin/pip install .
```

The modules need a patch to use the bridge. Each applies to one commit:

| Patch | Repository | Commit |
|---|---|---|
| `patches/logos-storage-nim.patch` | [logos-storage-nim](https://github.com/logos-storage/logos-storage-nim) | `be2cebb` |
| `patches/logos-delivery.patch` | [logos-delivery](https://github.com/logos-messaging/logos-delivery) | `bf27daa` |
| `patches/logos-blockchain.patch` | [logos-blockchain](https://github.com/logos-blockchain/logos-blockchain) | `f54c0c2` |

Check out the commit, run `git apply <path to the patch>`, and build the module as its own
documentation says. Without the options for the bridge, a patched module behaves as before.

`package-macos.sh` packs it with Python and Reticulum into a folder that runs on a Mac without
either. The folder also holds their licenses, which have to stay with it.

## Run

One command starts a module and its bridge. Everything after `--` is the module's command:

```bash
hop --state-dir ./bridge --service storage --tcp-connect <relay host>:4242 \
  -- storage --rns-proxy={socks} --listen-port={port} --data-dir=./data
```

```bash
hop --state-dir ./bridge --service delivery --tcp-connect <relay host>:4242 \
  -- logosdeliverynode --rns-proxy={socks} --tcp-port={port}
```

The bridge picks two free loopback ports and puts them in place of `{socks}` and `{port}`. It
starts the module when it is ready itself, passes Ctrl-C and `SIGTERM` on to it, and exits with
the module's status. A service manager therefore needs only this one command. If the bridge is
killed with `SIGKILL`, the module keeps running without it and has to be stopped separately.

A bridge that is stopped closes its links first, so its peers' connections end with an error at
once. After a crash or a lost network, peers notice only when their packets go unanswered.

`--socks` and `--forward` set the ports instead. Without a command, the bridge runs alone, and
the module is started separately:

```bash
hop --state-dir ./bridge --service storage \
  --socks 127.0.0.1:4250 --forward 127.0.0.1:8070 --tcp-connect <relay host>:4242
```

```bash
storage --rns-proxy=127.0.0.1:4250 --listen-port=8070
```

Each module instance needs a bridge of its own, with its own `--state-dir`. A blockchain node
needs two, one for the main network and one for Blend. It takes the ports from its config file
and not from options, so they are fixed, and one bridge starts the other:

```bash
hop --state-dir ./hop-network --service blockchain --tcp-connect <relay host>:4242 \
  --socks 127.0.0.1:4250 --forward 127.0.0.1:3000 \
  -- hop --state-dir ./hop-blend --service blend --tcp-connect <relay host>:4242 \
  --socks 127.0.0.1:4251 --forward 127.0.0.1:3400 \
  -- logos-blockchain-node user_config.yaml
```

```yaml
rns:
  network: {socks_proxy: 127.0.0.1:4250, forward_port: 3000}
  blend: {socks_proxy: 127.0.0.1:4251, forward_port: 3400}
```

`--service` is part of the destination name (`logos.<service>.stream`). It has to be the same
for all nodes of a module's network, and different for different modules.

At least one of these connects the bridge to a Reticulum network:

| Option | Interface |
|---|---|
| `--tcp-connect`, `--tcp-listen` | Reticulum's TCP interface |
| `--auto` | Neighbours on the local network |
| `--shared-instance[=PORT]` | A Reticulum daemon (`rnsd`) on this host, with every interface it has |

Several bridges can use the shared instance of the same daemon, also for nodes of the same
module, and connect to each other through it.

`--auto` uses packets of about 1200 bytes over UDP. Wi-Fi loses some of them, and each loss holds
up a transfer. When a bridge first dials a neighbour that it found this way, the two therefore
open a TCP connection between them, and use it for all streams from then on. If that fails, for
example because of a firewall, the streams stay on the packets.

Only one Reticulum program on a host takes part in the local network with `--auto`. For several
modules on a host, use a daemon and `--shared-instance`. When the daemon restarts, the bridge
joins it again. After a restart of a daemon, the next connection can take about a minute, because
RNS 1.6.2 passes on repeated path requests of its clients only every 45 seconds.

`HOP_LOG=debug` shows what the bridge and Reticulum do.

With `--rns-proxy` (`rns` in the config of a blockchain node), the module announces, stores and
dials only Reticulum addresses. It uses no NAT traversal, relay servers, mix or IP discovery,
and it cannot reach peers that are only on IP. The blockchain node still asks its NTP server
for the time over IP. Peers can be named by address:

| Module | Address of a peer |
|---|---|
| Delivery | `/rns/<destination>/p2p/<peer id>` |
| Storage | A signed peer record with only `/rns` addresses |
| Blockchain | `/dns/<destination>.rns/p2p/<peer id>` |

The blockchain uses `/dns` because Blend nodes declare their addresses in blocks, and existing
nodes reject a block with a kind of address they do not know.

Blend sends its messages with short deadlines, so it needs a fast network. In tests on one host,
it worked without added delay. With 0.1 s of added delay on the link of each bridge, many
blocks missed the deadlines and were broadcast directly, which reveals their sender. With 0.5 s,
the nodes did not stay connected.

## Finding peers

Each bridge remembers the bridges with the same `--service` whose announces it hears, for 90
minutes after the last one. A module reads them through the SOCKS5 port, with the `RESOLVE`
command (0xF0):

| Name | Reply |
|---|---|
| `self.rns` | This bridge's destination |
| `peers.rns` | The first known peer |
| `<destination>.peers.rns` | The known peer after that one; status 4 after the last |

All three modules connect to these peers by themselves, so no peer has to be named.
`--rns-discovery=false` turns that off in Delivery and Storage, and `discovery: false` under
`rns` in the blockchain's config. An announce carries no libp2p peer id. The module learns it
from the connection, which Reticulum has authenticated for the destination. An announce does
not show that a node is honest, so a blockchain node does its initial block download only from
the peers in its config.

Anyone can announce any number of destinations. The bridge therefore only remembers those that
carry the proof of work that Reticulum asks for (23.5 bits), or `--stamp-bits` if that is lower, and at most 1024. A
bridge with a lower `--stamp-bits` than that is not found by others. The modules try
destinations that did not answer last, and give peers that connected by themselves at most half
of the places that discovery fills.

A bridge announces itself when it starts and then every `--announce-interval` seconds, so a
node that joins late is found by the others at once, and hears of them within that interval.
Neighbours found with `--auto` announce themselves back, so there it takes a few seconds.
Everybody on the Reticulum network sees the announces, also with discovery turned off.

The proof of work is found once and kept in `--state-dir`. It takes all processor cores for some
seconds, and half a minute with bad luck. The bridge serves its module in the meantime, but
others find it only afterwards.

## Security

- Reticulum encrypts each link and proves that the peer holds the key of its destination.
  libp2p encrypts again inside it and proves the peer id.
- `--socks` and `--forward` only take loopback addresses, and do not authenticate. Another
  program on the same host can dial through the bridge, list the known peers, and connect to
  the module as if it were a peer. On a host with users who are not trusted, run the bridge and
  the module in a container or network namespace of their own.
- `--state-dir` holds the private keys, readable only by the user who runs the bridge. Whoever
  copies them can take over the destination.
- The peer that accepts a connection is not told who opened it. The module therefore cannot
  limit connections per source. The bridge accepts at most 512 links.
- With `--auto`, a bridge accepts TCP connections on its link-local addresses after it has first
  dialed a neighbour. It tells the address only to that neighbour, over the encrypted link, and
  takes connections only from neighbours that are present. Another host on the same local network
  can still disturb connections, but not read them.
- Relays see the destination of a link, and how much data it carries, but not who opened it.

## LoRa

The radio belongs to a Reticulum daemon, which the bridge joins with `--shared-instance`.
Each host has its own daemon and radio, for example an
[RNode](https://reticulum.network/manual/interfaces.html#rnode-lora-interface):

```
[[LoRa]]
  type = RNodeInterface
  enabled = yes
  port = /dev/ttyUSB0
  frequency = 867200000
  bandwidth = 125000
  txpower = 7
  spreadingfactor = 8
  codingrate = 5
```

Start Delivery with `--rns-low-bandwidth`, and without the discovery methods that send traffic
of their own. The nodes still find each other by their announces, so `--entry-node` is optional:

```bash
logosdeliverynode --rns-proxy=127.0.0.1:4250 --tcp-port=8070 --rns-low-bandwidth \
  --entry-node=/rns/<destination>/p2p/<peer id> \
  --enable-kad-discovery=false --rendezvous=false --peer-exchange=false
```

Two Delivery nodes on a simulated 125 kHz channel, with real frame lengths, airtime and
half-duplex radios. This has not been measured with real radios. "Named" means that one node was
given the address of the other; otherwise they found each other:

| Spreading factor | Frames lost | Named | Time to connect | One short message |
|---|---|---|---|---|
| 8 | 0% | yes | 26 s | 0.7 to 0.9 s |
| 8 | 0% | no | 31 to 57 s | 0.7 to 0.9 s |
| 8 | 10% | no | 34 s | 0.7 to 0.9 s |
| 10 | 0% | no | 83 to 99 s | 2.1 to 2.9 s, 3.8 to 12.9 s soon after connecting |

These are single runs.

Spreading factors 7 to 9 are the ones to use. Many regions limit the airtime of a transmitter,
often to 1% or 10%, so check the limit for the frequency before going on air. Storage and the
blockchain are not meant for LoRa.

## Speed

On one Mac with an M5 processor:

| | |
|---|---|
| Bulk data, over TCP | 111 to 135 MB/s |
| Round trip of a small message | 1.1 to 1.3 ms |
| Memory | 47 to 55 MB |
| Start | 0.3 to 0.5 s, about 9 s the first time after installing |

Storage lets little more than 128 KiB through in each round trip, which limits its downloads more than
the bridge does. Between two Macs on Wi-Fi, 20 MB took 3 to 9 s.

The installed package `rns` stays unchanged. While it runs, the bridge replaces how its TCP interfaces split
what they receive into packets, because the original searches all of a large packet again after every
4 KiB. It also states a speed of 200 Mbit/s for TCP connections, from which Reticulum derives packets
of 64 KiB.

## Code

| File | Content |
|---|---|
| `hop/reticulum.py` | Everything that touches Reticulum. Another implementation would replace only this |
| `hop/bridge.py` | Announces, dials and accepts |
| `hop/direct.py` | TCP connections between neighbours |
| `hop/stream.py`, `hop/reassembly.py` | One stream over one link: bulk data in many large packets over TCP and in resources elsewhere, flow control |
| `hop/arq.py` | Small writes in single packets, with acknowledgements of its own |
| `hop/frame.py` | The messages on a link |
| `hop/socks.py`, `hop/peers.py` | The port for the module, and the peers it can ask for |
| `hop/stamper.py` | The proof of work, on all processor cores |
| `hop/command.py`, `hop/__main__.py` | The options, and the module as a child process |

## Test

```bash
.venv/bin/python -m unittest
```

It has run on macOS only, with Storage and Delivery between two Macs, and the blockchain on one. Not
tested yet: Linux, real LoRa radios, more than two hosts, and runs of many hours.

## License

Hop is under the [MIT License](LICENSE). The patches contain lines of the Logos modules that they
change, which are available under the MIT License as well.

## License of Reticulum

Reticulum is Copyright (c) 2016-2026 Mark Qvist, under the
[Reticulum License](https://github.com/markqvist/Reticulum/blob/master/LICENSE). It allows free
use, but not in systems that are made to harm people, and not to build training data for
artificial intelligence. Whoever passes Reticulum on has to include its notice. That also holds for
the folder that `package-macos.sh` makes, which contains Reticulum.
