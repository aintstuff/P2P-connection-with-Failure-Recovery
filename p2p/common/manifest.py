"""Manifest (.meta) creation, loading and validation (SPEC sections 1 and 2)."""

import hashlib
import json
import math
import os
from dataclasses import dataclass

from common.constants import BLOCK_SIZE, MANIFEST_VERSION, PIECE_SIZE


class ManifestError(Exception):
    pass


def compute_info_hash(piece_hashes_hex) -> str:
    """First 20 bytes of SHA-256(concatenated raw 32-byte piece hashes), as hex."""
    h = hashlib.sha256()
    for ph in piece_hashes_hex:
        h.update(bytes.fromhex(ph))
    return h.digest()[:20].hex()


@dataclass(frozen=True)
class Manifest:
    name: str
    length: int
    piece_length: int
    pieces: tuple            # 64-hex SHA-256 per piece
    file_sha256: str
    info_hash: str           # 40-hex
    tracker: str             # "host:port"

    @property
    def num_pieces(self) -> int:
        return len(self.pieces)

    @property
    def info_hash_bytes(self) -> bytes:
        return bytes.fromhex(self.info_hash)

    @property
    def tracker_addr(self):
        host, _, port = self.tracker.rpartition(":")
        return host, int(port)

    def piece_size(self, i: int) -> int:
        if not 0 <= i < self.num_pieces:
            raise IndexError(i)
        if i == self.num_pieces - 1:
            return self.length - self.piece_length * (self.num_pieces - 1)
        return self.piece_length

    def block_offsets(self, i: int):
        return range(0, self.piece_size(i), BLOCK_SIZE)

    def block_size(self, i: int, offset: int) -> int:
        return min(BLOCK_SIZE, self.piece_size(i) - offset)

    def piece_hash(self, i: int) -> bytes:
        return bytes.fromhex(self.pieces[i])

    def to_dict(self) -> dict:
        return {
            "version": MANIFEST_VERSION,
            "name": self.name,
            "length": self.length,
            "piece_length": self.piece_length,
            "num_pieces": self.num_pieces,
            "pieces": list(self.pieces),
            "file_sha256": self.file_sha256,
            "info_hash": self.info_hash,
            "tracker": self.tracker,
        }

    def save(self, path: str) -> None:
        with open(path, "w", encoding="utf-8") as f:
            json.dump(self.to_dict(), f, indent=2)
            f.write("\n")


def _is_hex(s, n) -> bool:
    if not isinstance(s, str) or len(s) != n:
        return False
    try:
        bytes.fromhex(s)
    except ValueError:
        return False
    return s == s.lower()


def from_dict(d: dict) -> Manifest:
    """Validate a parsed manifest. Raises ManifestError."""
    try:
        if d.get("version") != MANIFEST_VERSION:
            raise ManifestError(f"unsupported version {d.get('version')}")
        name, length, plen = d["name"], d["length"], d["piece_length"]
        pieces, num = d["pieces"], d["num_pieces"]
        if not isinstance(name, str) or not name or os.path.basename(name) != name or name in (".", ".."):
            raise ManifestError(f"bad name {name!r}")
        if not isinstance(length, int) or length <= 0:
            raise ManifestError("bad length")
        if not isinstance(plen, int) or plen <= 0 or plen % BLOCK_SIZE:
            raise ManifestError("bad piece_length")
        if num != math.ceil(length / plen) or len(pieces) != num:
            raise ManifestError("num_pieces does not match length/pieces")
        if not all(_is_hex(p, 64) for p in pieces):
            raise ManifestError("bad piece hash")
        if not _is_hex(d["file_sha256"], 64) or not _is_hex(d["info_hash"], 40):
            raise ManifestError("bad file_sha256 or info_hash")
        if compute_info_hash(pieces) != d["info_hash"]:
            raise ManifestError("info_hash does not match pieces")
        tracker = d["tracker"]
        host, sep, port = str(tracker).rpartition(":")
        if not sep or not host or not port.isdigit():
            raise ManifestError(f"bad tracker {tracker!r}")
    except KeyError as e:
        raise ManifestError(f"missing field {e}") from None
    return Manifest(name, length, plen, tuple(pieces), d["file_sha256"], d["info_hash"], tracker)


def load(path: str) -> Manifest:
    try:
        with open(path, "r", encoding="utf-8") as f:
            d = json.load(f)
    except (OSError, json.JSONDecodeError) as e:
        raise ManifestError(f"cannot read manifest {path}: {e}") from None
    if not isinstance(d, dict):
        raise ManifestError("manifest is not a JSON object")
    return from_dict(d)


def create(file_path: str, tracker: str, piece_length: int = PIECE_SIZE) -> Manifest:
    """Hash a file and build its manifest (streamed, one piece in memory)."""
    length = os.path.getsize(file_path)
    if length == 0:
        raise ManifestError("cannot share an empty file")
    pieces = []
    whole = hashlib.sha256()
    with open(file_path, "rb") as f:
        while True:
            chunk = f.read(piece_length)
            if not chunk:
                break
            whole.update(chunk)
            pieces.append(hashlib.sha256(chunk).hexdigest())
    m = Manifest(os.path.basename(file_path), length, piece_length, tuple(pieces),
                 whole.hexdigest(), compute_info_hash(pieces), tracker)
    return from_dict(m.to_dict())  # self-check
