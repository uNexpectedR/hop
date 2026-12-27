"""The command line of Hop."""

import argparse
import asyncio
import ipaddress
import logging
import os
import re
import sys
from pathlib import Path

from . import __version__, command

DEFAULT_SOCKS = ("127.0.0.1", 4250)

DESCRIPTION = """Carries a Logos module's connections over Reticulum.

With a command after `--`, also runs the module: starts it when the bridge is ready, stops it
with the bridge, and exits with its status."""


def address(text: str) -> tuple[str, int]:
    host, colon, port = text.rpartition(":")
    host = host.removeprefix("[").removesuffix("]")
    if not (colon and host and port.isascii() and port.isdigit() and int(port) < 65536):
        raise argparse.ArgumentTypeError(f"{text!r} is not host:port")
    if not re.fullmatch(r"[\w.:%-]+", host):
        raise argparse.ArgumentTypeError(f"{host!r} is not a host")
    return host, int(port)


def local_address(text: str) -> tuple[str, int]:
    host, port = address(text)
    try:
        loopback = ipaddress.ip_address(host).is_loopback
    except ValueError:
        loopback = False
    if not loopback:
        raise argparse.ArgumentTypeError(
            f"{text} must be a loopback address: the local side is unauthenticated")
    return host, port


def number(low: int, high: int):
    def parse(text: str) -> int:
        if not (text.isascii() and text.isdigit() and low <= int(text) <= high):
            raise argparse.ArgumentTypeError(f"{text!r} is not in {low}..{high}")
        return int(text)
    return parse


def service(text: str) -> str:
    # Dots separate the parts of a destination's name.
    if not text or "." in text:
        raise argparse.ArgumentTypeError("needs a name without dots")
    return text


def parse(argv: list[str]) -> argparse.Namespace:
    module = []
    if "--" in argv:
        at = argv.index("--")
        argv, module = argv[:at], argv[at + 1:]
    parser = argparse.ArgumentParser(
        "hop", usage="hop [options] --state-dir DIR --service NAME [-- COMMAND ...]",
        description=DESCRIPTION, allow_abbrev=False,
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="In the command, {socks} stands for the SOCKS5 address, and {port} for the port on\n"
               "which the module has to listen on 127.0.0.1.")
    add = parser.add_argument
    add("--version", action="version", version=f"hop {__version__}")
    add("--state-dir", type=Path, required=True, metavar="DIR",
        help="directory for the identity keys that determine this node's destination")
    add("--service", type=service, required=True, metavar="NAME",
        help="Logos module this bridge serves; part of the destination name")
    add("--socks", type=local_address, metavar="ADDRESS",
        help="local SOCKS5 address the module dials through [default: 127.0.0.1:4250, or a free "
             "port with a command]")
    add("--forward", type=local_address, metavar="ADDRESS",
        help="local address of the module that receives inbound streams; a free port with a "
             "command")
    add("--tcp-connect", type=address, action="append", default=[], metavar="HOST:PORT",
        help="Reticulum TCP interface to connect to; repeatable")
    add("--tcp-listen", type=address, action="append", default=[], metavar="HOST:PORT",
        help="address to accept Reticulum TCP interfaces on; repeatable")
    add("--auto", action="store_true", help="find Reticulum neighbours on the local network")
    add("--shared-instance", type=number(1, 65535), nargs="?", const=0, metavar="PORT",
        help="join the running Reticulum shared instance, on this loopback port or the usual one")
    add("--transport", action="store_true", help="relay Reticulum traffic for other nodes")
    add("--announce-interval", type=number(60, 10 ** 9), default=1800, metavar="SECONDS",
        help="time between announces [default: 1800]")
    add("--stamp-bits", type=number(0, 32), default=25, metavar="BITS",
        help="proof of work on announces, in bits. Relays require 24 unless configured otherwise. "
             "Found once per identity, in seconds; 0 turns it off [default: 25]")
    args = parser.parse_args(argv)
    args.command = module
    if args.shared_instance is not None and (args.tcp_connect or args.tcp_listen or args.auto
                                             or args.transport):
        parser.error("--shared-instance uses the interfaces of that instance, and no others")
    if module:
        for name, given, place in (("--socks", args.socks, command.SOCKS),
                                   ("--forward", args.forward, command.PORT)):
            if given is None and not any(place in part for part in module):
                parser.error(f"the command has no {place}, and {name} is not set")
    return args


async def serve(args: argparse.Namespace) -> int:
    from .bridge import Bridge
    from .reticulum import Config

    forward = args.forward
    if args.command and forward is None:
        forward = ("127.0.0.1", command.free_port())
    bridge = Bridge(
        Config(state_dir=args.state_dir, service=args.service, tcp_connect=args.tcp_connect,
               tcp_listen=args.tcp_listen, auto=args.auto, shared_instance=args.shared_instance,
               transport=args.transport, stamp_bits=args.stamp_bits),
        forward, args.announce_interval)
    # After Reticulum has started, because it takes the same signals.
    signals = command.Signals()
    socks = args.socks or (("127.0.0.1", 0) if args.command else DEFAULT_SOCKS)
    socks = await bridge.listen(socks)
    if args.command:
        logging.getLogger("hop").info("starting the module, destination=%s", bridge.host)
        return await command.run(
            command.fill(args.command, socks, forward[1]), signals, bridge.run_until)
    print(bridge.host, flush=True)
    await bridge.run_until(signals.next())
    return 0


def raise_file_limit():
    """Each stream takes a socket, and macOS allows 256 files by default."""
    try:
        import resource
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        wanted = 4096 if hard == resource.RLIM_INFINITY else min(hard, 4096)
        if soft != resource.RLIM_INFINITY and soft < wanted:
            resource.setrlimit(resource.RLIMIT_NOFILE, (wanted, hard))
    except (ImportError, ValueError, OSError):
        pass


def main():
    args = parse(sys.argv[1:])
    level = os.environ.get("HOP_LOG", "info").upper()
    logging.basicConfig(stream=sys.stderr, format="%(asctime)s %(levelname)s %(name)s: %(message)s",
                        level=getattr(logging, level, logging.INFO))
    logging.getLogger("asyncio").setLevel(logging.WARNING)
    raise_file_limit()
    try:
        status = asyncio.run(serve(args))
    except KeyboardInterrupt:
        status = 130
    except OSError as error:
        print(f"hop: {error}", file=sys.stderr)
        status = 1
    sys.stdout.flush()
    sys.stderr.flush()
    # Reticulum's threads need not end first.
    os._exit(status)


if __name__ == "__main__":
    main()
