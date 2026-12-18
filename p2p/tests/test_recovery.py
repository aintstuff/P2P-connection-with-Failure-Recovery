"""Recovery tests: a mock peer goes silent or crashes; its blocks are reassigned."""

import os
import random
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from peer_core.scheduler import Scheduler
from recovery import Recovery

B, P = 4, 16


class Clock:
    def __init__(self):
        self.t = 100.0

    def __call__(self):
        return self.t


def setup(n=4):
    clock = Clock()
    s = Scheduler([P] * n, block_size=B, rng=random.Random(0), clock=clock)
    r = Recovery(s, peer_timeout=1.5, request_timeout=3.0, keepalive_interval=0.5, clock=clock)
    for p in ("A", "B"):
        s.add_peer(p, [True] * n)
        r.register_peer(p)
    return clock, s, r


class TestRecovery(unittest.TestCase):
    def test_silent_peer_detected_after_timeout(self):
        clock, s, r = setup()
        clock.t += 1.0
        r.on_frame_received("B")
        self.assertEqual(r.check_timeouts(), [])
        clock.t += 0.6                      # A silent 1.6 s, B 0.6 s
        self.assertEqual(r.check_timeouts(), ["A"])
        self.assertEqual(r.check_timeouts(), [])   # reported once

    def test_any_frame_keeps_peer_alive(self):
        clock, s, r = setup()
        for _ in range(10):
            clock.t += 1.0
            r.on_frame_received("A")
            r.on_frame_received("B")
            self.assertEqual(r.check_timeouts(), [])

    def test_dead_peer_blocks_reassigned(self):
        clock, s, r = setup()
        a = s.next_requests("A", 8)
        b = s.next_requests("B", 8)
        self.assertEqual(len(a), 8)
        # A delivers one block, then dies silently
        s.block_received("A", a[0].piece, a[0].offset, a[0].length)
        clock.t += 1.6
        r.on_frame_received("B")
        dead = r.check_timeouts()
        self.assertEqual(dead, ["A"])
        released = r.release_peer("A")
        self.assertEqual(set(released), {(x.piece, x.offset) for x in a[1:]})
        self.assertEqual(s.availability, [1] * 4)
        # B finishes its own blocks, then picks up A's
        for x in b:
            s.block_received("B", x.piece, x.offset, x.length)
        nxt = s.next_requests("B", 16)
        got = {(x.piece, x.offset) for x in nxt}
        self.assertTrue(set(released) <= got)
        self.assertTrue(all(x.reassigned_from == "A" for x in nxt if (x.piece, x.offset) in set(released)))

    def test_crash_then_complete_from_survivor(self):
        clock, s, r = setup(n=3)
        s.next_requests("A", 8)
        r.release_peer("A")             # crash: EOF seen immediately, no timeout needed
        while not s.is_complete():
            reqs = s.next_requests("B", 8)
            self.assertTrue(reqs)
            for x in reqs:
                if s.block_received("B", x.piece, x.offset, x.length).piece_complete:
                    s.piece_verified(x.piece)
        self.assertTrue(s.is_complete())

    def test_request_timeout_releases_block(self):
        clock, s, r = setup()
        a = s.next_requests("A", 2)
        clock.t += 3.1
        exp = r.check_request_timeouts()
        self.assertEqual({(p, o) for p, o, _ in exp}, {(x.piece, x.offset) for x in a})
        self.assertTrue(all(peer == "A" for _, _, peer in exp))
        self.assertEqual(s.outstanding("A"), 0)

    def test_timed_out_block_goes_to_another_peer(self):
        clock, s, r = setup(n=1)
        a = s.next_requests("A", 2)
        clock.t += 3.1
        r.check_request_timeouts()
        again = s.next_requests("A", 8)
        self.assertFalse({(x.piece, x.offset) for x in a} & {(x.piece, x.offset) for x in again})
        b = s.next_requests("B", 8)
        self.assertEqual({(x.piece, x.offset) for x in b}, {(x.piece, x.offset) for x in a})
        self.assertTrue(all(x.reassigned_from == "A" for x in b))

    def test_timed_out_block_retried_on_same_peer_if_only_source(self):
        clock, s, r = setup(n=1)
        s.remove_peer("B")
        a = s.next_requests("A", 2)
        clock.t += 3.1
        r.check_request_timeouts()
        again = s.next_requests("A", 8)
        self.assertTrue({(x.piece, x.offset) for x in a} <= {(x.piece, x.offset) for x in again})

    def test_hash_fail_ban(self):
        _, _, r = setup()
        self.assertFalse(r.record_hash_fail("A"))
        self.assertFalse(r.record_hash_fail("A"))
        self.assertTrue(r.record_hash_fail("A"))
        self.assertTrue(r.is_banned("A"))
        self.assertFalse(r.is_banned("B"))

    def test_keepalive_due(self):
        clock, _, r = setup()
        last = clock.t
        clock.t += 0.4
        self.assertFalse(r.keepalive_due(last))
        clock.t += 0.1
        self.assertTrue(r.keepalive_due(last))


if __name__ == "__main__":
    unittest.main()
