"""Peer wire protocol framing (SPEC section 4.1 / 4.2).

Frame: [Length u32 BE][Msg ID u8][payload], where Length = 1 + len(payload).
"""

import struct
from typing import NamedTuple

from common.constants import BLOCK_SIZE, ID_LEN, MAX_FRAME_LEN

HEADER = struct.Struct(">IB")
HANDSHAKE_FMT = struct.Struct(">20s20s")
REQUEST_FMT = struct.Struct(">III")
PIECE_HDR_FMT = struct.Struct(">II")
CANCEL_FMT = struct.Struct(">II")
HAVE_FMT = struct.Struct(">I")

HANDSHAKE = 0x00
BITFIELD = 0x01
REQUEST = 0x02
PIECE = 0x03
KEEPALIVE = 0x04
CANCEL = 0x05
HAVE = 0x06

MSG_NAMES = {
    HANDSHAKE: "HANDSHAKE", BITFIELD: "BITFIELD", REQUEST: "REQUEST",
    PIECE: "PIECE", KEEPALIVE: "KEEP-ALIVE", CANCEL: "CANCEL", HAVE: "HAVE",
}


class FrameError(Exception):
    """Malformed frame or payload. The connection must be closed."""


# ---------------------------------------------------------------- I/O helpers

def recv_exact(sock, n: int) -> bytes:
    """Read exactly n bytes. Raises ConnectionError on EOF."""
    buf = bytearray(n)
    view = memoryview(buf)
    got = 0
    while got < n:
        r = sock.recv_into(view[got:], n - got)
        if r == 0:
            raise ConnectionError("connection closed by peer")
        got += r
    return bytes(buf)


def read_frame(sock):
    """Read one frame. Returns (msg_id, payload, wire_bytes)."""
    length, msg_id = HEADER.unpack(recv_exact(sock, HEADER.size))
    if length == 0 or length > MAX_FRAME_LEN:
        raise FrameError(f"bad frame length {length}")
    payload = recv_exact(sock, length - 1) if length > 1 else b""
    return msg_id, payload, 4 + length


# -------------------------------------------------------------------- packing

def pack_frame(msg_id: int, payload: bytes = b"") -> bytes:
    length = 1 + len(payload)
    if length > MAX_FRAME_LEN:
        raise FrameError(f"frame too large: {length}")
    return HEADER.pack(length, msg_id) + payload


def pack_handshake(info_hash: bytes, peer_id: bytes) -> bytes:
    if len(info_hash) != ID_LEN or len(peer_id) != ID_LEN:
        raise ValueError("info_hash and peer_id must be 20 bytes")
    return pack_frame(HANDSHAKE, HANDSHAKE_FMT.pack(info_hash, peer_id))


def pack_bitfield(bitfield: bytes) -> bytes:
    return pack_frame(BITFIELD, bytes(bitfield))


def pack_request(piece: int, offset: int, length: int) -> bytes:
    return pack_frame(REQUEST, REQUEST_FMT.pack(piece, offset, length))


def pack_piece(piece: int, offset: int, data: bytes) -> bytes:
    return pack_frame(PIECE, PIECE_HDR_FMT.pack(piece, offset) + bytes(data))


def pack_keepalive() -> bytes:
    return pack_frame(KEEPALIVE)


def pack_cancel(piece: int, offset: int) -> bytes:
    return pack_frame(CANCEL, CANCEL_FMT.pack(piece, offset))


def pack_have(piece: int) -> bytes:
    return pack_frame(HAVE, HAVE_FMT.pack(piece))


# ------------------------------------------------------------------ unpacking

class Handshake(NamedTuple):
    info_hash: bytes
    peer_id: bytes


class Request(NamedTuple):
    piece: int
    offset: int
    length: int


class Piece(NamedTuple):
    piece: int
    offset: int
    data: bytes


class Cancel(NamedTuple):
    piece: int
    offset: int


class Have(NamedTuple):
    piece: int


def _fixed(fmt: struct.Struct, payload: bytes, name: str):
    if len(payload) != fmt.size:
        raise FrameError(f"{name}: payload {len(payload)} bytes, expected {fmt.size}")
    return fmt.unpack(payload)


def parse_message(msg_id: int, payload: bytes):
    """Decode a payload into a typed message. BITFIELD returns raw bytes,
    KEEP-ALIVE returns None. Unknown IDs raise FrameError."""
    if msg_id == HANDSHAKE:
        return Handshake(*_fixed(HANDSHAKE_FMT, payload, "HANDSHAKE"))
    if msg_id == BITFIELD:
        return bytes(payload)
    if msg_id == REQUEST:
        req = Request(*_fixed(REQUEST_FMT, payload, "REQUEST"))
        if req.length == 0 or req.length > BLOCK_SIZE or req.offset % BLOCK_SIZE:
            raise FrameError(f"REQUEST: bad offset/length {req}")
        return req
    if msg_id == PIECE:
        if len(payload) <= PIECE_HDR_FMT.size:
            raise FrameError("PIECE: no data")
        piece, offset = PIECE_HDR_FMT.unpack_from(payload)
        return Piece(piece, offset, payload[PIECE_HDR_FMT.size:])
    if msg_id == KEEPALIVE:
        if payload:
            raise FrameError("KEEP-ALIVE with payload")
        return None
    if msg_id == CANCEL:
        return Cancel(*_fixed(CANCEL_FMT, payload, "CANCEL"))
    if msg_id == HAVE:
        return Have(*_fixed(HAVE_FMT, payload, "HAVE"))
    raise FrameError(f"unknown message id {msg_id}")


# ------------------------------------------------------------------ bitfields

def bitfield_len(num_pieces: int) -> int:
    return (num_pieces + 7) // 8


def bitfield_from_list(have) -> bytes:
    """List of bools -> bitfield bytes (MSB first: piece i is bit 7-(i%8) of byte i//8)."""
    out = bytearray(bitfield_len(len(have)))
    for i, h in enumerate(have):
        if h:
            out[i // 8] |= 0x80 >> (i % 8)
    return bytes(out)


def bitfield_to_list(bitfield: bytes, num_pieces: int) -> list:
    """Bitfield bytes -> list of bools. Raises FrameError on wrong length or
    on spare bits set past num_pieces."""
    if len(bitfield) != bitfield_len(num_pieces):
        raise FrameError(f"BITFIELD: {len(bitfield)} bytes, expected {bitfield_len(num_pieces)}")
    have = [bool(bitfield[i // 8] & (0x80 >> (i % 8))) for i in range(num_pieces)]
    for i in range(num_pieces, len(bitfield) * 8):
        if bitfield[i // 8] & (0x80 >> (i % 8)):
            raise FrameError("BITFIELD: spare bits set")
    return have
