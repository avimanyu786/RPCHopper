"""Process-level acceptance checks for the documented Python entry point."""

import http.client
import json
from pathlib import Path
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest


def get(port, path):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=1)
    try:
        conn.request("GET", path)
        with conn.getresponse() as reply:
            return reply.status, reply.read()
    finally:
        conn.close()


class RuntimeTests(unittest.TestCase):
    def test_process_boots_without_connectivity_and_drains_on_sigterm(self):
        with tempfile.TemporaryDirectory() as folder:
            database = Path(folder) / "state.sqlite3"
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
                port = sock.getsockname()[1]
            # The Compose test service has no external network. The reserved
            # .invalid name also keeps the local process test independent of any RPC.
            cmd = [sys.executable, "-m", "hopper", "--port", str(port),
                   "--database", str(database), "--no-discovery",
                   "--seed", "fixture=https://upstream.invalid/"]
            proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            try:
                deadline = time.monotonic() + 8
                while time.monotonic() < deadline:
                    if proc.poll() is not None:
                        self.fail(f"gateway exited before listening with status {proc.returncode}")
                    try:
                        status, body = get(port, "/healthz")
                    except OSError:
                        time.sleep(.02)
                        continue
                    self.assertEqual((status, json.loads(body)), (200, {"alive": True}))
                    break
                else:
                    self.fail("gateway did not become live")
                status, body = get(port, "/readyz")
                self.assertEqual((status, json.loads(body)), (503, {"ready": False}))
                status, body = get(port, "/metrics")
                self.assertEqual(status, 200)
                self.assertIn(b"rpchopper_ready_endpoints 0\n", body)
                proc.send_signal(signal.SIGTERM)
                _, stderr = proc.communicate(timeout=8)
                self.assertEqual(proc.returncode, 0, stderr)
                self.assertNotIn(b"upstream.invalid", stderr)
            finally:
                if proc.poll() is None:
                    proc.kill()
                proc.communicate(timeout=3)
            self.assertTrue(database.is_file())
            db = sqlite3.connect(database)
            try:
                self.assertEqual(db.execute("PRAGMA integrity_check").fetchone(), ("ok",))
            finally:
                db.close()

    def test_invalid_startup_configuration_fails_before_serving(self):
        cases = [
            ["--chain-id", "0"],
            ["--chain-id", "2", "--no-discovery"],
            ["--quorum", "1"],
            ["--genesis-hash", "0x1234"],
            ["--port", "65536"],
            ["--index-start", "-1"],
            ["--rate", "nan"],
            ["--seed", "bad=http://invalid.example/privatepath"],
            ["--provider-rate", "unknown=2"],
        ]
        for args in cases:
            with self.subTest(args=args), tempfile.TemporaryDirectory() as folder:
                proc = subprocess.run([sys.executable, "-m", "hopper", "--database",
                                       str(Path(folder) / "state.db"), *args],
                                      capture_output=True, timeout=4)
                self.assertNotEqual(proc.returncode, 0)
                self.assertFalse(proc.stdout)
                self.assertNotIn(b"Traceback", proc.stderr)
                self.assertNotIn(b"privatepath", proc.stderr)
                self.assertNotIn(b"gateway_listening", proc.stderr)


if __name__ == "__main__":
    unittest.main()
