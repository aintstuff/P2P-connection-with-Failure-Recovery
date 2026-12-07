"""Scheduler tests: rarest-first, sequential, reservations, release, hash-fail avoidance.
Also a storage round-trip test (verify worker, resume)."""

import hashlib
import os
import random
import shutil
import sys
import tempfile
import threading
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from common import manifest as mf
from peer_core.scheduler import Scheduler
from peer_core.storage import Storage, StorageError

B = 4           # tiny block size for tests
P = 4 * B       # 4 blocks per piece


def sched(n=5, policy="rarest", last=None, **kw):
    sizes = [P] * n
    if last is not None:
        sizes[-1] = last
    return Scheduler(sizes, policy=policy, block_size=B, rng=random.Random(1), **kw)


def has(n, pieces):
    return [i in pieces for i in range(n)]


class TestSelection(unittest.TestCase):
    def test_rarest_first(self):
        s = sched(4)
        s.add_peer("A", has(4, {0, 1, 2, 3}))
        s.add_peer("B", has(4, {0, 1, 3}))
        s.add_peer("C", has(4, {0, 3}))
        # availability: p0=3 p1=2 p2=1 p3=3 -> A should get piece 2 first, then 1
        reqs = s.next_requests("A", 8)
        self.assertEqual([r.piece for r in reqs], [2] * 4 + [1] * 4)
        self.assertEqual([r.offset for r in reqs[:4]], [0, 4, 8, 12])

    def test_sequential(self):
        s = sched(4, policy="sequential")
        s.add_peer("A", has(4, {0, 1, 2, 3}))
        s.add_peer("B", has(4, {2, 3}))
        reqs = s.next_requests("A", 6)
        self.assertEqual([r.piece for r in reqs], [0, 0, 0, 0, 1, 1])

    def test_only_pieces_peer_has_and_we_lack(self):
        s = sched(3, have=[True, False, False])
        s.add_peer("A", has(3, {0, 1}))
        reqs = s.next_requests("A", 100)
        self.assertEqual({r.piece for r in reqs}, {1})
        self.assertFalse(s.interested("B"))
        self.assertTrue(s.interested("A"))

    def test_short_last_piece(self):
        s = sched(2, last=B + 1)
        s.add_peer("A", has(2, {1}))
        reqs = s.next_requests("A", 10)
        self.assertEqual([(r.offset, r.length) for r in reqs], [(0, B), (B, 1)])

    def test_no_double_reservation(self):
        s = sched(1)
        s.add_peer("A", has(1, {0}))
        s.add_peer("B", has(1, {0}))
        a = s.next_requests("A", 3)
        b = s.next_requests("B", 3)
        self.assertEqual(len(a), 3)
        self.assertEqual(len(b), 1)            # only one block left
        self.assertFalse({(r.piece, r.offset) for r in a} & {(r.piece, r.offset) for r in b})
        self.assertEqual(s.next_requests("B", 3), [])

    def test_own_piece_continued_first(self):
        s = sched(3)
        s.add_peer("A", has(3, {0, 1, 2}))
        first = s.next_requests("A", 2)
        p = first[0].piece
        again = s.next_requests("A", 2)
        self.assertEqual({r.piece for r in again}, {p})

    def test_availability_tracking(self):
        s = sched(3)
        s.add_peer("A", has(3, {0}))
        s.add_peer("B", has(3, {0, 1}))
        s.peer_has_piece("A", 2)
        s.peer_has_piece("A", 2)      # duplicate HAVE counted once
        self.assertEqual(s.availability, [2, 1, 1])
        s.set_bitfield("B", has(3, {2}))
        self.assertEqual(s.availability, [1, 0, 2])
        s.remove_peer("A")
        self.assertEqual(s.availability, [0, 0, 1])


class TestReservations(unittest.TestCase):
    def test_receive_and_complete(self):
        s = sched(1)
        s.add_peer("A", has(1, {0}))
        reqs = s.next_requests("A", 8)
        for i, r in enumerate(reqs):
            res = s.block_received("A", r.piece, r.offset, r.length)
            self.assertTrue(res.accepted)
            self.assertEqual(res.piece_complete, i == len(reqs) - 1)
        self.assertEqual(s.outstanding("A"), 0)
        self.assertEqual(s.next_requests("A", 8), [])     # pending verification
        s.piece_verified(0)
        self.assertTrue(s.is_complete())

    def test_duplicate_and_bad_geometry_rejected(self):
        s = sched(1)
        s.add_peer("A", has(1, {0}))
        r = s.next_requests("A", 1)[0]
        self.assertTrue(s.block_received("A", 0, r.offset, B).accepted)
        self.assertFalse(s.block_received("A", 0, r.offset, B).accepted)
        self.assertFalse(s.block_received("A", 0, 1, B).accepted)       # unaligned
        self.assertFalse(s.block_received("A", 0, 0, B - 1).accepted)   # wrong length
        self.assertFalse(s.block_received("A", 9, 0, B).accepted)       # bad piece

    def test_release_all_and_reassign(self):
        s = sched(2)
        s.add_peer("A", has(2, {0, 1}))
        s.add_peer("B", has(2, {0, 1}))
        a = s.next_requests("A", 4)
        s.block_received("A", a[0].piece, a[0].offset, a[0].length)
        released = s.remove_peer("A")
        self.assertEqual(len(released), 3)
        b = s.next_requests("B", 3)
        self.assertEqual({(r.piece, r.offset) for r in b}, set(released))
        self.assertTrue(all(r.reassigned_from == "A" for r in b))
        self.assertIn(a[0].piece, s.reassigned_pieces)

    def test_orphaned_piece_preferred_over_new(self):
        s = sched(3, policy="sequential")
        s.add_peer("A", has(3, {2}))
        s.add_peer("B", has(3, {0, 1, 2}))
        s.next_requests("A", 2)          # A takes 2 blocks of piece 2
        s.remove_peer("A")
        b = s.next_requests("B", 2)
        self.assertEqual({r.piece for r in b}, {2})   # finish orphan before new piece 0

    def test_late_block_from_old_holder_cancels_new(self):
        s = sched(1)
        s.add_peer("A", has(1, {0}))
        s.add_peer("B", has(1, {0}))
        r = s.next_requests("A", 1)[0]
        s.release(r.piece, r.offset)
        r2 = s.next_requests("B", 1)[0]
        self.assertEqual((r2.piece, r2.offset), (r.piece, r.offset))
        res = s.block_received("A", r.piece, r.offset, r.length)
        self.assertTrue(res.accepted)
        self.assertEqual(res.cancel_peer, "B")
        self.assertEqual(s.outstanding("B"), 0)

    def test_expired(self):
        now = [0.0]
        s = sched(1, clock=lambda: now[0])
        s.add_peer("A", has(1, {0}))
        s.next_requests("A", 2)
        now[0] = 2.0
        s.next_requests("A", 1)
        now[0] = 3.5
        exp = s.expired(3.0)
        self.assertEqual(len(exp), 2)
        self.assertEqual(s.outstanding("A"), 1)

    def test_hash_fail_avoids_bad_peer(self):
        s = sched(1)
        s.add_peer("BAD", has(1, {0}))
        s.add_peer("GOOD", has(1, {0}))
        for r in s.next_requests("BAD", 4):
            s.block_received("BAD", r.piece, r.offset, r.length)
        s.piece_failed(0, {"BAD"})
        self.assertEqual(s.next_requests("BAD", 4), [])
        self.assertEqual(len(s.next_requests("GOOD", 4)), 4)

    def test_hash_fail_falls_back_if_only_source(self):
        s = sched(1)
        s.add_peer("BAD", has(1, {0}))
        s.piece_failed(0, {"BAD"})
        self.assertEqual(len(s.next_requests("BAD", 4)), 4)

    def test_thread_safety(self):
        s = sched(50)
        peers = [f"P{i}" for i in range(8)]
        for p in peers:
            s.add_peer(p, [True] * 50)
        got = {p: [] for p in peers}

        def worker(p):
            while True:
                reqs = s.next_requests(p, 3)
                if not reqs:
                    return
                got[p].extend((r.piece, r.offset) for r in reqs)
                for r in reqs:
                    res = s.block_received(p, r.piece, r.offset, r.length)
                    if res.piece_complete:
                        s.piece_verified(r.piece)

        ts = [threading.Thread(target=worker, args=(p,)) for p in peers]
        [t.start() for t in ts]
        [t.join() for t in ts]
        allblocks = [b for v in got.values() for b in v]
        self.assertEqual(len(allblocks), len(set(allblocks)))
        self.assertEqual(len(allblocks), 50 * 4)
        self.assertTrue(s.is_complete())


class TestStorage(unittest.TestCase):
    def setUp(self):
        self.d = tempfile.mkdtemp()
        self.src = os.path.join(self.d, "src.bin")
        self.data = os.urandom(3 * 524288 + 1000)
        with open(self.src, "wb") as f:
            f.write(self.data)
        self.m = mf.create(self.src, "127.0.0.1:9000")

    def tearDown(self):
        shutil.rmtree(self.d, ignore_errors=True)

    def test_seed_and_leech(self):
        seed = Storage(self.m, self.src, seed=True)
        self.assertTrue(seed.is_complete())
        results = []
        done = threading.Event()

        def cb(piece, ok, contrib):
            results.append((piece, ok, contrib))
            if len(results) == self.m.num_pieces + 1:
                done.set()

        out = os.path.join(self.d, "dl", "out.bin")
        leech = Storage(self.m, out, seed=False, on_verified=cb)
        leech.start()
        self.assertEqual(leech.num_have(), 0)
        # corrupt piece 0 once, then deliver everything correctly
        bad = bytearray(seed.read_block(0, 0, 16384)); bad[0] ^= 1
        leech.add_block(0, 0, bytes(bad), "X")
        for o in range(16384, 524288, 16384):
            leech.add_block(0, o, seed.read_block(0, o, 16384), "X")
        leech.submit(0)
        for p in range(self.m.num_pieces):
            for o in self.m.block_offsets(p):
                n = self.m.block_size(p, o)
                leech.add_block(p, o, seed.read_block(p, o, n), "Y")
            leech.submit(p)
        self.assertTrue(done.wait(5))
        self.assertEqual(results[0][:2], (0, False))
        self.assertEqual(results[0][2], {"X": 32})
        self.assertTrue(all(ok for _, ok, _ in results[1:]))
        self.assertTrue(leech.verify_file())
        with self.assertRaises(StorageError):
            seed.read_block(0, 524280, 16384)
        leech.close()
        seed.close()
        with open(out, "rb") as f:
            self.assertEqual(hashlib.sha256(f.read()).digest(), hashlib.sha256(self.data).digest())
        # resume: a leecher re-opening a complete file has every piece
        again = Storage(self.m, out, seed=False)
        self.assertTrue(again.is_complete())
        again.close()

    def test_seed_rejects_wrong_file(self):
        with open(self.src, "r+b") as f:
            f.seek(600000); f.write(b"zz")
        with self.assertRaises(StorageError):
            Storage(self.m, self.src, seed=True)


if __name__ == "__main__":
    unittest.main()
