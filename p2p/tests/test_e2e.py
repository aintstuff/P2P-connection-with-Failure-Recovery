"""End-to-end: tracker + seeder + 2 leechers as real processes on localhost.
A leecher is hard-killed mid-transfer; the survivor must still complete with a
correct file hash, and log the failure. Takes ~10 s. Skip with P2P_SKIP_E2E=1."""

import glob
import hashlib
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def events(log_dir):
    out = {}
    for f in glob.glob(os.path.join(log_dir, "*.jsonl")):
        with open(f, encoding="utf-8") as fh:
            evs = [json.loads(line) for line in fh if line.strip()]
        if evs:
            out[evs[0]["node"]] = evs
    return out


@unittest.skipIf(os.environ.get("P2P_SKIP_E2E"), "P2P_SKIP_E2E set")
class TestEndToEnd(unittest.TestCase):
    def setUp(self):
        self.d = tempfile.mkdtemp()
        self.procs = []

    def tearDown(self):
        for p in self.procs:
            p.kill()
            p.wait()
        shutil.rmtree(self.d, ignore_errors=True)

    def spawn(self, *args):
        p = subprocess.Popen([sys.executable, *args], cwd=ROOT,
                             stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.procs.append(p)
        return p

    def test_leecher_crash_survivor_completes(self):
        src = os.path.join(self.d, "f.bin")
        with open(src, "wb") as f:
            f.write(os.urandom(4 * 524288 + 1234))
        tport = free_port()
        subprocess.check_call([sys.executable, "chunker.py", "create", src, "--tracker",
                               f"127.0.0.1:{tport}"], cwd=ROOT, stdout=subprocess.DEVNULL)
        logs = os.path.join(self.d, "logs")
        meta = src + ".meta"
        lim = "500000"
        self.spawn("tracker.py", "--host", "127.0.0.1", "--port", str(tport))
        time.sleep(0.5)
        self.spawn("peer.py", "seed", "--meta", meta, "--file", src, "--upload-limit", lim,
                   "--log-dir", logs)
        time.sleep(0.5)
        victim = self.spawn("peer.py", "leech", "--meta", meta, "--out", os.path.join(self.d, "a"),
                            "--upload-limit", lim, "--log-dir", logs)
        self.spawn("peer.py", "leech", "--meta", meta, "--out", os.path.join(self.d, "b"),
                   "--upload-limit", lim, "--log-dir", logs)
        time.sleep(2.0)
        victim.kill()

        deadline = time.time() + 40
        done = None
        while time.time() < deadline and done is None:
            time.sleep(0.25)
            for node, evs in events(logs).items():
                if any(e["event"] == "complete" for e in evs):
                    done = node
        self.assertIsNotNone(done, "survivor did not complete")

        evs = events(logs)[done]
        complete = next(e for e in evs if e["event"] == "complete")
        self.assertTrue(complete["file_hash_ok"])
        self.assertTrue(any(e["event"] == "peer_dead" for e in evs), "crash was not detected")
        with open(src, "rb") as f1, open(os.path.join(self.d, "b", "f.bin"), "rb") as f2:
            self.assertEqual(hashlib.sha256(f1.read()).digest(), hashlib.sha256(f2.read()).digest())


if __name__ == "__main__":
    unittest.main()
