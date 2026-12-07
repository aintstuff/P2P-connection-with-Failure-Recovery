"""Piece storage: block buffering, SHA-256 verification worker, file I/O (SPEC 4.3 step 5)."""

import hashlib
import os
import queue
import threading

from common.framing import bitfield_from_list


class StorageError(Exception):
    pass


class Storage:
    """Owns the data file.

    seed mode : the file must exist and match the manifest; every piece is verified on open.
    leech mode: the file is preallocated; pieces already on disk that verify are kept (resume).

    Blocks are buffered in memory per piece. When the scheduler says a piece has all its
    blocks, the engine calls submit(); the worker thread verifies SHA-256, writes the piece
    to disk on success, and calls on_verified(piece, ok, contributors).
    """

    def __init__(self, manifest, path: str, seed: bool, on_verified=None):
        self.m = manifest
        self.path = path
        self.on_verified = on_verified
        self._lock = threading.Lock()          # guards file handle, buffers, have
        self._buffers = {}                     # piece -> bytearray
        self._contrib = {}                     # piece -> {peer_id: blocks}
        self._q = queue.Queue()
        self._thread = None
        self.have = [False] * manifest.num_pieces

        if seed:
            if not os.path.isfile(path):
                raise StorageError(f"seed file not found: {path}")
            if os.path.getsize(path) != manifest.length:
                raise StorageError(f"seed file size {os.path.getsize(path)} != {manifest.length}")
            self._f = open(path, "rb")
            self._scan_existing()
            bad = [i for i, h in enumerate(self.have) if not h]
            if bad:
                self._f.close()
                raise StorageError(f"seed file does not match manifest ({len(bad)} bad pieces, first {bad[0]})")
        else:
            d = os.path.dirname(os.path.abspath(path))
            os.makedirs(d, exist_ok=True)
            if os.path.isfile(path) and os.path.getsize(path) == manifest.length:
                self._f = open(path, "r+b")
                self._scan_existing()
            else:
                self._f = open(path, "w+b")
                self._f.truncate(manifest.length)

    # ------------------------------------------------------------ properties

    def num_have(self) -> int:
        return sum(self.have)

    def is_complete(self) -> bool:
        return all(self.have)

    def bitfield(self) -> bytes:
        with self._lock:
            return bitfield_from_list(self.have)

    # ------------------------------------------------------------- lifecycle

    def start(self):
        self._thread = threading.Thread(target=self._worker, name="sha256-worker", daemon=True)
        self._thread.start()

    def close(self):
        self._q.put(None)
        if self._thread:
            self._thread.join(timeout=2)
        with self._lock:
            if not self._f.closed:
                self._f.flush()
                self._f.close()

    # --------------------------------------------------------------- reading

    def read_block(self, piece: int, offset: int, length: int) -> bytes:
        """Read a block of a verified piece. Raises StorageError if unavailable."""
        if not 0 <= piece < self.m.num_pieces:
            raise StorageError(f"no piece {piece}")
        size = self.m.piece_size(piece)
        if offset < 0 or length <= 0 or offset + length > size:
            raise StorageError(f"block out of range: {piece}/{offset}/{length}")
        with self._lock:
            if not self.have[piece]:
                raise StorageError(f"piece {piece} not available")
            self._f.seek(piece * self.m.piece_length + offset)
            data = self._f.read(length)
        if len(data) != length:
            raise StorageError("short read")
        return data

    # --------------------------------------------------------------- writing

    def add_block(self, piece: int, offset: int, data: bytes, peer_id) -> None:
        with self._lock:
            if self.have[piece]:
                return
            buf = self._buffers.get(piece)
            if buf is None:
                buf = self._buffers[piece] = bytearray(self.m.piece_size(piece))
            buf[offset:offset + len(data)] = data
            c = self._contrib.setdefault(piece, {})
            c[peer_id] = c.get(peer_id, 0) + 1

    def submit(self, piece: int) -> None:
        """All blocks of `piece` are in: verify it on the worker thread."""
        with self._lock:
            buf = self._buffers.pop(piece, None)
            contrib = self._contrib.pop(piece, {})
        if buf is not None:
            self._q.put((piece, buf, contrib))

    def discard(self, piece: int) -> None:
        with self._lock:
            self._buffers.pop(piece, None)
            self._contrib.pop(piece, None)

    def _worker(self):
        while True:
            item = self._q.get()
            if item is None:
                return
            piece, buf, contrib = item
            ok = hashlib.sha256(buf).digest() == self.m.piece_hash(piece)
            if ok:
                with self._lock:
                    self._f.seek(piece * self.m.piece_length)
                    self._f.write(buf)
                    self._f.flush()
                    self.have[piece] = True
            if self.on_verified:
                self.on_verified(piece, ok, contrib)

    # ---------------------------------------------------------- verification

    def _scan_existing(self):
        self._f.seek(0)
        for i in range(self.m.num_pieces):
            data = self._f.read(self.m.piece_size(i))
            self.have[i] = hashlib.sha256(data).digest() == self.m.piece_hash(i)

    def verify_file(self) -> bool:
        """Whole-file SHA-256 against the manifest (OBJ-2)."""
        h = hashlib.sha256()
        with self._lock:
            self._f.flush()
            self._f.seek(0)
            while True:
                chunk = self._f.read(1 << 20)
                if not chunk:
                    break
                h.update(chunk)
        return h.hexdigest() == self.m.file_sha256
