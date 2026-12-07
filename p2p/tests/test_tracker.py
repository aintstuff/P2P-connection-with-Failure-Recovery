"""Tracker protocol tests (SPEC section 3) against a live server on localhost."""

import os
import socket
import sys
import threading
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from tracker import TrackerServer, TrackerState, tracker_request

IH = "ab" * 20


def pid(n):
    return f"{n:040x}"


def announce(addr, peer, port, have=0, total=10, event="started", ih=IH):
    return tracker_request(addr, {"type": "announce", "info_hash": ih, "peer_id": peer,
                                  "port": port, "event": event,
                                  "pieces_have": have, "pieces_total": total})


class TestTracker(unittest.TestCase):
    def setUp(self):
        self.clock_now = [0.0]
        self.state = TrackerState(expiry=15, clock=lambda: self.clock_now[0])
        self.srv = TrackerServer(("127.0.0.1", 0), self.state)
        self.addr = self.srv.server_address
        threading.Thread(target=self.srv.serve_forever, kwargs={"poll_interval": 0.05},
                         daemon=True).start()

    def tearDown(self):
        self.srv.shutdown()
        self.srv.server_close()

    def test_announce_excludes_self_and_marks_seeder(self):
        r = announce(self.addr, pid(1), 7001, have=10)
        self.assertEqual(r, {"ok": True, "interval": 5, "peers": []})
        r = announce(self.addr, pid(2), 7002)
        self.assertTrue(r["ok"])
        self.assertEqual(r["peers"], [{"peer_id": pid(1), "ip": "127.0.0.1", "port": 7001, "seeder": True}])

    def test_scrape_and_stopped(self):
        announce(self.addr, pid(1), 7001, have=10)
        announce(self.addr, pid(2), 7002, have=3)
        announce(self.addr, pid(3), 7003)
        r = tracker_request(self.addr, {"type": "scrape", "info_hash": IH})
        self.assertEqual(r, {"ok": True, "seeders": 1, "leechers": 2, "total_peers": 3})
        announce(self.addr, pid(3), 7003, event="stopped")
        r = tracker_request(self.addr, {"type": "scrape", "info_hash": IH})
        self.assertEqual(r["total_peers"], 2)

    def test_swarms_are_separate(self):
        announce(self.addr, pid(1), 7001)
        r = announce(self.addr, pid(2), 7002, ih="cd" * 20)
        self.assertEqual(r["peers"], [])

    def test_expiry(self):
        announce(self.addr, pid(1), 7001)
        self.clock_now[0] = 10
        announce(self.addr, pid(2), 7002)
        self.clock_now[0] = 16
        self.assertEqual(self.state.expire(), 1)
        r = announce(self.addr, pid(3), 7003)
        self.assertEqual([p["peer_id"] for p in r["peers"]], [pid(2)])

    def test_max_50_peers(self):
        for i in range(60):
            self.state.announce({"type": "announce", "info_hash": IH, "peer_id": pid(i), "port": 7000,
                                 "event": "started", "pieces_have": 0, "pieces_total": 1}, "10.0.0.1")
        r = announce(self.addr, pid(999), 7001)
        self.assertEqual(len(r["peers"]), 50)

    def test_errors_do_not_crash(self):
        bad = [{"type": "nope"}, {"type": "announce"}, ["list"],
               {"type": "announce", "info_hash": IH, "peer_id": pid(1), "port": 0,
                "pieces_have": 0, "pieces_total": 1},
               {"type": "announce", "info_hash": IH, "peer_id": pid(1), "port": 1,
                "pieces_have": 5, "pieces_total": 1}]
        for req in bad:
            r = tracker_request(self.addr, req)
            self.assertFalse(r["ok"], req)
            self.assertIn("error", r)
        with socket.create_connection(self.addr) as s:
            s.sendall(b"{not json\n")
            self.assertIn(b'"ok": false', s.recv(4096))
        # still alive
        self.assertTrue(announce(self.addr, pid(1), 7001)["ok"])


if __name__ == "__main__":
    unittest.main()
