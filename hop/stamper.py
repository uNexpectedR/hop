"""Finds the proof of work for announces, on all processor cores.

Reticulum can do this itself, but on macOS and Windows only on one core. It accepts the result
and keeps it, so this runs once per identity. Each core runs this file as a program.
"""

import os
import subprocess
import sys
from hashlib import sha256

COUNTS = [count.to_bytes(2, "big") for count in range(1 << 16)]


def search(material: bytes, bits: int, size: int) -> bytes | None:
    """Returns a stamp, or `None` when the program that started this one is gone."""
    limit = (1 << (256 - bits)).to_bytes(33, "big")[1:] if bits else b"\xff" * 33
    parent = os.getppid()
    while os.getppid() == parent:
        prefix = os.urandom(size - 2)
        copy = sha256(material + prefix).copy
        for count in COUNTS:
            attempt = copy()
            attempt.update(count)
            if attempt.digest() < limit:
                return prefix + count
    return None


def generate(material: bytes, bits: int, size: int) -> bytes:
    if bits <= 16:
        return search(material, bits, size)
    command = [sys.executable, "-I", __file__, material.hex(), str(bits), str(size)]
    output, into = os.pipe()
    workers = []
    try:
        for _ in range(os.cpu_count() or 1):
            workers.append(subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=into))
        os.close(into)
        into = None
        # Whole lines arrive at once, as they are far shorter than a pipe's buffer.
        first = os.read(output, 2 * size)
        if len(first) != 2 * size:
            raise OSError("cannot generate the announce stamp")
        return bytes.fromhex(first.decode())
    finally:
        for worker in workers:
            worker.kill()
        for worker in workers:
            worker.wait()
        os.close(output)
        if into is not None:
            os.close(into)


if __name__ == "__main__":
    if hasattr(os, "nice"):
        os.nice(10)
    found = search(bytes.fromhex(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3]))
    if found:
        os.write(1, found.hex().encode())
