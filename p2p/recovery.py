"""Failure recovery (SPEC section 5): heartbeat liveness, dead-peer detection,
request timeouts, hash-fail bans, and reservation release.

Interface agreed with the engine/scheduler (SPEC section 8):
    on_frame_received(peer_id)
    check_timeouts() -> list[peer_id]               # dead peers (silent failure)
    release_peer(peer_id) -> list[(piece, offset)]  # free everything it held
plus:
    register_peer / forget_peer
    keepalive_due(last_sent) -> bool                # sender side of the heartbeat
    check_request_timeouts() -> list[(piece, offset, peer_id)]
    record_hash_fail(peer_id) -> bool               # True when the peer is now banned
    is_banned(peer_id)

The clock is injectable so tests can simulate time.
"""

import threading
import time

from common.constants import (KEEPALIVE_INTERVAL, MAX_HASH_FAILS_PER_PEER, PEER_TIMEOUT,
                              REQUEST_TIMEOUT)


class Recovery:
    def __init__(self, scheduler, peer_timeout=PEER_TIMEOUT, request_timeout=REQUEST_TIMEOUT,
                 keepalive_interval=KEEPALIVE_INTERVAL, max_hash_fails=MAX_HASH_FAILS_PER_PEER,
                 clock=time.monotonic):
        self.scheduler = scheduler
        self.peer_timeout = peer_timeout
        self.request_timeout = request_timeout
        self.keepalive_interval = keepalive_interval
        self.max_hash_fails = max_hash_fails
        self.clock = clock
        self._lock = threading.Lock()
        self._last_recv = {}        # peer_id -> monotonic time of last frame
        self._hash_fails = {}       # peer_id -> count (kept across reconnects)
        self._banned = set()

    # ------------------------------------------------------------- liveness

    def register_peer(self, peer_id):
        with self._lock:
            self._last_recv[peer_id] = self.clock()

    def forget_peer(self, peer_id):
        with self._lock:
            self._last_recv.pop(peer_id, None)

    def on_frame_received(self, peer_id):
        """Call on ANY frame from the peer, not just KEEP-ALIVE."""
        with self._lock:
            if peer_id in self._last_recv:
                self._last_recv[peer_id] = self.clock()

    def silence(self, peer_id) -> float:
        with self._lock:
            t = self._last_recv.get(peer_id)
            return 0.0 if t is None else self.clock() - t

    def check_timeouts(self):
        """Peers silent for longer than peer_timeout. Each is reported once
        (it is forgotten here; the caller must close it and release_peer it)."""
        now = self.clock()
        with self._lock:
            dead = [p for p, t in self._last_recv.items() if now - t > self.peer_timeout]
            for p in dead:
                del self._last_recv[p]
        return dead

    def keepalive_due(self, last_sent: float) -> bool:
        return self.clock() - last_sent >= self.keepalive_interval

    # ---------------------------------------------------------- reassignment

    def release_peer(self, peer_id):
        """Peer declared dead: release every reservation it held and remove its
        bitfield from availability. Returns the released (piece, offset) blocks;
        the scheduler hands them to other peers on their next next_requests()."""
        self.forget_peer(peer_id)
        return self.scheduler.remove_peer(peer_id)

    def check_request_timeouts(self):
        return self.scheduler.expired(self.request_timeout)

    # ------------------------------------------------------------- integrity

    def record_hash_fail(self, peer_id) -> bool:
        with self._lock:
            n = self._hash_fails.get(peer_id, 0) + 1
            self._hash_fails[peer_id] = n
            if n >= self.max_hash_fails:
                self._banned.add(peer_id)
                return True
            return False

    def hash_fails(self, peer_id) -> int:
        with self._lock:
            return self._hash_fails.get(peer_id, 0)

    def is_banned(self, peer_id) -> bool:
        with self._lock:
            return peer_id in self._banned
