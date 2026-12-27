"""Runs the module for which the bridge is there, so that one command starts both."""

import asyncio
import os
import signal
import socket
from collections.abc import Awaitable, Callable

SOCKS = "{socks}"
"""Stands for the address of the SOCKS5 port in a command."""
PORT = "{port}"
"""Stands for the port that receives inbound streams."""

STOP_TIMEOUT = 30


class Signals:
    """The signals to stop that this program gets."""

    def __init__(self):
        self._queue = asyncio.Queue()
        loop = asyncio.get_running_loop()
        for number in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(number, self._queue.put_nowait, number)

    async def next(self) -> signal.Signals:
        return await self._queue.get()


def free_port() -> int:
    """A port for the module to listen on. Nothing holds it until the module does."""
    with socket.create_server(("127.0.0.1", 0)) as server:
        return server.getsockname()[1]


def format_address(address: tuple[str, int]) -> str:
    host, port = address
    return f"[{host}]:{port}" if ":" in host else f"{host}:{port}"


def fill(command: list[str], socks: tuple[str, int], port: int) -> list[str]:
    socks = format_address(socks)
    return [part.replace(SOCKS, socks).replace(PORT, str(port)) for part in command]


async def run(command: list[str], signals: Signals,
              bridge: Callable[[Awaitable], Awaitable]) -> int:
    """Runs `command` next to `bridge` until either ends, and returns the command's status.
    Passes signals to stop on to the command, and keeps the bridge until the command has ended.
    `bridge` gets what it has to wait for before it ends."""
    try:
        # In its own group. Otherwise a terminal would send the command each Ctrl-C a second
        # time.
        child = await asyncio.create_subprocess_exec(
            *command, stdin=asyncio.subprocess.DEVNULL, process_group=0)
    except OSError as error:
        raise OSError(f"cannot run {command[0]}: {error.strerror}") from error

    def pass_on(number: signal.Signals):
        if child.returncode is None:
            try:
                os.kill(child.pid, number)
            except ProcessLookupError:
                pass

    async def pass_all_on():
        while True:
            pass_on(await signals.next())

    stop = asyncio.Event()
    passing = asyncio.create_task(pass_all_on())
    bridging = asyncio.create_task(bridge(stop.wait()))
    ending = asyncio.create_task(child.wait())
    try:
        await asyncio.wait({bridging, ending}, return_when=asyncio.FIRST_COMPLETED)
        if ending.done():
            stop.set()
            await asyncio.wait({bridging})
            status = ending.result()
            return 128 - status if status < 0 else status
        pass_on(signal.SIGTERM)
        try:
            async with asyncio.timeout(STOP_TIMEOUT):
                await asyncio.shield(ending)
        except TimeoutError:
            child.kill()
            await ending
        bridging.result()
        raise OSError("the bridge stopped")
    finally:
        passing.cancel()
        if child.returncode is None:
            child.kill()
