"""The bridge starts and stops the module it serves."""

import signal
import subprocess
import tempfile
import time
import unittest
from pathlib import Path

from .support import HOP


class Module(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.state = Path(directory.name)

    def hop(self, *options) -> subprocess.Popen:
        return subprocess.Popen(
            [*HOP, "--service", "test", "--stamp-bits", "8", "--state-dir", self.state, *options],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)

    def test_the_module_gets_its_ports_and_its_status_is_returned(self):
        script = """
            echo "$1 $2"
            exec 3<>"/dev/tcp/${1%:*}/${1#*:}" && echo connected
            exit 7
        """
        running = self.hop("--", "bash", "-c", script, "module", "{socks}", "--port={port}")
        printed, _ = running.communicate(timeout=20)
        self.assertEqual(running.returncode, 7)
        first, second = printed.splitlines()
        socks, port = first.split(" --port=")
        self.assertRegex(socks, r"^127\.0\.0\.1:\d+$")
        self.assertNotIn(port, ("0", socks.split(":")[1]))
        self.assertEqual(second, "connected")

    def test_stopping_the_bridge_stops_the_module_first(self):
        script = """
            trap 'echo stopped >> "$1"; exit 0' TERM INT
            echo started >> "$1"
            while true; do sleep 0.1; done
        """
        for number in (signal.SIGTERM, signal.SIGINT):
            marks = self.state / f"marks-{number}"
            running = self.hop("--", "bash", "-c", script, "module", marks, "{socks}", "{port}")
            deadline = time.monotonic() + 20
            while not marks.exists() or marks.read_text() != "started\n":
                self.assertLess(time.monotonic(), deadline, "the module did not start")
                time.sleep(0.05)
            running.send_signal(number)
            running.communicate(timeout=20)
            self.assertEqual(running.returncode, 0)
            self.assertEqual(marks.read_text(), "started\nstopped\n")

    def test_a_bridge_without_a_module_stops_on_either_signal(self):
        for number in (signal.SIGTERM, signal.SIGINT):
            running = self.hop("--socks", "127.0.0.1:0")
            self.assertTrue(running.stdout.readline().endswith(".rns\n"))
            running.send_signal(number)
            running.communicate(timeout=20)
            self.assertEqual(running.returncode, 0)

    def test_a_killed_module_has_the_status_a_shell_gives(self):
        running = self.hop("--", "bash", "-c", "kill -9 $$", "module", "{socks}", "{port}")
        running.communicate(timeout=20)
        self.assertEqual(running.returncode, 137)

    def test_a_missing_module_is_an_error(self):
        running = self.hop("--", "/nowhere/module", "{socks}", "{port}")
        _, errors = running.communicate(timeout=20)
        self.assertEqual(running.returncode, 1)
        self.assertIn("cannot run /nowhere/module", errors)
