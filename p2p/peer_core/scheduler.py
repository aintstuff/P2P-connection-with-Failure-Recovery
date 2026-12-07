"""Piece selection and the global block reservation table (SPEC 4.4).

Thread-safe. The scheduler is the single source of truth for which blocks are
received, reserved (outstanding) or free, and for per-piece availability.

Selection order for next_requests(peer):
  1. pieces this peer is already downloading (keeps a piece on one peer, so a
     hash failure can be blamed on the right sender);
  2. orphaned pieces: partly received but nobody is fetching them any more
     (blocks released after a peer died or a request timed out);
  3. new pieces, by policy: rarest-first (lowest availability, random tie-break)
     or sequential (lowest index);
  4. pieces other peers are still downloading (end of transfer: help finish).
A block is never reserved for two peers at once.
"""

import random
import threading
import time
from typing import NamedTuple, Optional

from common.constants import BLOCK_SIZE, POLICIES


class BlockRequest(NamedTuple):
    piece: int
    offset: int
    length: int
    reassigned_from: Optional[object]   # previous holder if this block was released


class BlockResult(NamedTuple):
    accepted: bool          # data is new and should be stored
    piece_complete: bool    # all blocks of the piece are now in: verify it
    cancel_peer: Optional[object]   # another peer still holds this block's reservation


class Scheduler:
    def __init__(self, piece_sizes, policy="rarest", block_size=BLOCK_SIZE,
                 have=None, rng=None, clock=time.monotonic):
        if policy not in POLICIES:
            raise ValueError(f"unknown policy {policy}")
        self.policy = policy
        self.block_size = block_size
        self.piece_sizes = list(piece_sizes)
        self.n = len(self.piece_sizes)
        self.rng = rng or random.Random()
        self.clock = clock
        self.lock = threading.RLock()

        self.have = list(have) if have is not None else [False] * self.n
        self.received = [set() for _ in range(self.n)]   # offsets received, unverified
        self.pending = [False] * self.n                  # all blocks in, being verified
        self.availability = [0] * self.n
        self.reserved = {}                               # (piece, offset) -> (peer, time_sent)
        self.reserved_count = [0] * self.n
        self.by_peer = {}                                # peer -> set((piece, offset))
        self.peer_has = {}                               # peer -> list[bool]
        self.released_from = {}                          # (piece, offset) -> previous peer
        self.avoid = {}                                  # piece -> {peers that sent bad data}
        self.reassigned_pieces = set()                   # pieces with a block that was re-requested

    # ----------------------------------------------------------------- blocks

    def _offsets(self, p):
        return range(0, self.piece_sizes[p], self.block_size)

    def _nblocks(self, p):
        return (self.piece_sizes[p] + self.block_size - 1) // self.block_size

    def _blen(self, p, o):
        return min(self.block_size, self.piece_sizes[p] - o)

    # ------------------------------------------------------------------ peers

    def add_peer(self, peer, have=None):
        """Register a connected peer. Only registered peers get availability/requests."""
        with self.lock:
            if peer not in self.peer_has:
                self.peer_has[peer] = [False] * self.n
                self.by_peer[peer] = set()
            if have is not None:
                self.set_bitfield(peer, have)

    def set_bitfield(self, peer, have):
        with self.lock:
            if len(have) != self.n:
                raise ValueError("bitfield length mismatch")
            old = self.peer_has.get(peer)
            if old is None:
                return          # unknown or already removed peer: ignore late frames
            for i in range(self.n):
                if old[i] != bool(have[i]):
                    self.availability[i] += 1 if have[i] else -1
            self.peer_has[peer] = [bool(h) for h in have]

    def peer_has_piece(self, peer, piece):
        """HAVE received."""
        with self.lock:
            if peer not in self.peer_has:
                return          # unknown or already removed peer: ignore late frames
            if not 0 <= piece < self.n:
                raise ValueError(f"bad piece {piece}")
            if not self.peer_has[peer][piece]:
                self.peer_has[peer][piece] = True
                self.availability[piece] += 1

    def remove_peer(self, peer):
        """Peer disconnected/dead: release its blocks and drop its availability.
        Returns the released (piece, offset) list."""
        with self.lock:
            released = self.release_all(peer)
            has = self.peer_has.pop(peer, None)
            if has:
                for i, h in enumerate(has):
                    if h:
                        self.availability[i] -= 1
            self.by_peer.pop(peer, None)
            return released

    def peers(self):
        with self.lock:
            return list(self.peer_has)

    def interested(self, peer) -> bool:
        with self.lock:
            has = self.peer_has.get(peer)
            return bool(has) and any(h and not self.have[i] for i, h in enumerate(has))

    # ----------------------------------------------------------- reservations

    def reserve(self, peer, piece, offset):
        with self.lock:
            key = (piece, offset)
            if key in self.reserved:
                raise ValueError(f"block {key} already reserved")
            self.reserved[key] = (peer, self.clock())
            self.reserved_count[piece] += 1
            self.by_peer.setdefault(peer, set()).add(key)

    def release(self, piece, offset):
        """Release one reservation. Returns the peer that held it (or None)."""
        with self.lock:
            key = (piece, offset)
            held = self.reserved.pop(key, None)
            if held is None:
                return None
            peer = held[0]
            self.reserved_count[piece] -= 1
            self.by_peer.get(peer, set()).discard(key)
            if offset not in self.received[piece] and not self.have[piece]:
                self.released_from[key] = peer
            return peer

    def release_all(self, peer):
        with self.lock:
            keys = sorted(self.by_peer.get(peer, ()))
            for p, o in keys:
                self.release(p, o)
            return keys

    def outstanding(self, peer) -> int:
        with self.lock:
            return len(self.by_peer.get(peer, ()))

    def expired(self, timeout):
        """Release reservations older than timeout. Returns [(piece, offset, peer)]."""
        with self.lock:
            now = self.clock()
            old = [(k, v[0]) for k, v in self.reserved.items() if now - v[1] > timeout]
            for (p, o), peer in old:
                self.release(p, o)
            return [(p, o, peer) for (p, o), peer in old]

    # -------------------------------------------------------------- selection

    def _candidate(self, peer, p, has) -> bool:
        if self.have[p] or self.pending[p] or not has[p]:
            return False
        bad = self.avoid.get(p)
        if bad and peer in bad:
            # only fall back to a peer that sent bad data if no one else has it
            return not any(h[p] for q, h in self.peer_has.items() if q not in bad)
        return True

    def _free_blocks(self, p):
        rec = self.received[p]
        return [o for o in self._offsets(p) if o not in rec and (p, o) not in self.reserved]

    def _order(self, pieces):
        if self.policy == "sequential":
            return sorted(pieces)
        return sorted(pieces, key=lambda p: (self.availability[p], self.rng.random()))

    def next_requests(self, peer, n):
        """Choose and reserve up to n blocks to request from `peer`."""
        out = []
        with self.lock:
            has = self.peer_has.get(peer)
            if not has or n <= 0:
                return out
            mine = {p for p, _ in self.by_peer.get(peer, ())}
            own, orphan, new, shared = [], [], [], []
            for p in range(self.n):
                if not self._candidate(peer, p, has):
                    continue
                if p in mine:
                    own.append(p)
                elif self.reserved_count[p] == 0:
                    (orphan if self.received[p] or self._was_released(p) else new).append(p)
                else:
                    shared.append(p)
            for group in (sorted(own), self._order(orphan), self._order(new), self._order(shared)):
                for p in group:
                    for o in self._free_blocks(p):
                        prev = self.released_from.get((p, o))
                        if prev == peer and self._others_have(peer, p):
                            continue    # timed out on this peer: re-request elsewhere (SPEC 5)
                        self.released_from.pop((p, o), None)
                        if prev is not None and prev != peer:
                            self.reassigned_pieces.add(p)
                        self.reserve(peer, p, o)
                        out.append(BlockRequest(p, o, self._blen(p, o),
                                                prev if prev != peer else None))
                        if len(out) >= n:
                            return out
        return out

    def _others_have(self, peer, p):
        return any(h[p] for q, h in self.peer_has.items() if q != peer)

    def _was_released(self, p):
        return any(k[0] == p for k in self.released_from)

    # --------------------------------------------------------------- arrivals

    def block_received(self, peer, piece, offset, length) -> BlockResult:
        """PIECE arrived. Validates the block geometry; duplicates are rejected."""
        with self.lock:
            if not 0 <= piece < self.n or offset % self.block_size or \
                    offset >= self.piece_sizes[piece] or length != self._blen(piece, offset):
                return BlockResult(False, False, None)
            key = (piece, offset)
            cancel = None
            held = self.reserved.get(key)
            if held is not None:
                self.reserved.pop(key)
                self.reserved_count[piece] -= 1
                self.by_peer.get(held[0], set()).discard(key)
                if held[0] != peer:
                    cancel = held[0]
            if self.have[piece] or self.pending[piece] or offset in self.received[piece]:
                return BlockResult(False, False, cancel)
            self.released_from.pop(key, None)
            self.received[piece].add(offset)
            complete = len(self.received[piece]) == self._nblocks(piece)
            if complete:
                self.pending[piece] = True
            return BlockResult(True, complete, cancel)

    def piece_verified(self, piece) -> bool:
        """Mark a piece verified. Returns True if any of its blocks had been
        reassigned from another peer (used for the recovery-time metric)."""
        with self.lock:
            reassigned = piece in self.reassigned_pieces
            self.reassigned_pieces.discard(piece)
            self.have[piece] = True
            self.pending[piece] = False
            self.received[piece].clear()
            self.avoid.pop(piece, None)
            return reassigned

    def piece_failed(self, piece, bad_peers=()):
        """Hash mismatch: forget the received blocks so the piece is fetched again,
        preferably from peers that did not send the bad data."""
        with self.lock:
            self.pending[piece] = False
            self.received[piece].clear()
            if bad_peers:
                self.avoid.setdefault(piece, set()).update(bad_peers)

    # ----------------------------------------------------------------- status

    def num_have(self) -> int:
        with self.lock:
            return sum(self.have)

    def is_complete(self) -> bool:
        with self.lock:
            return all(self.have)

    def min_availability(self) -> int:
        """Lowest availability over pieces we lack (or over all pieces if complete)."""
        with self.lock:
            lack = [self.availability[i] for i in range(self.n) if not self.have[i]]
            return min(lack) if lack else min(self.availability, default=0)
