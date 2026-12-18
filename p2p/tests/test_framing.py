"""Round-trip every message type (SPEC 4.2), plus framing edge cases."""

import os
import socket
import struct
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from common import framing as fr
from common.constants import BLOCK_SIZE, MAX_FRAME_LEN


class FakeSock:
    """Returns data in small, uneven slices to exercise recv_exact's loop."""

    def __init__(self, data: bytes, slice_size: int = 3):
        self.data = data
        self.pos = 0
        self.slice = slice_size

    def recv_into(self, view, n):
        k = min(n, self.slice, len(self.data) - self.pos)
        view[:k] = self.data[self.pos:self.pos + k]
        self.pos += k
        return k


def roundtrip(frame: bytes):
    msg_id, payload, wire = fr.read_frame(FakeSock(frame))
    assert wire == len(frame)
    return msg_id, fr.parse_message(msg_id, payload)


class TestRoundTrip(unittest.TestCase):
    def test_handshake(self):
        ih, pid = os.urandom(20), os.urandom(20)
        mid, msg = roundtrip(fr.pack_handshake(ih, pid))
        self.assertEqual(mid, fr.HANDSHAKE)
        self.assertEqual(msg, fr.Handshake(ih, pid))

    def test_bitfield(self):
        have = [True, False, True, True, False, False, False, True, True, False]
        frame = fr.pack_bitfield(fr.bitfield_from_list(have))
        mid, msg = roundtrip(frame)
        self.assertEqual(mid, fr.BITFIELD)
        self.assertEqual(fr.bitfield_to_list(msg, len(have)), have)

    def test_request(self):
        mid, msg = roundtrip(fr.pack_request(7, 3 * BLOCK_SIZE, BLOCK_SIZE))
        self.assertEqual((mid, msg), (fr.REQUEST, fr.Request(7, 3 * BLOCK_SIZE, BLOCK_SIZE)))

    def test_piece(self):
        data = os.urandom(BLOCK_SIZE)
        mid, msg = roundtrip(fr.pack_piece(5, BLOCK_SIZE, data))
        self.assertEqual((mid, msg), (fr.PIECE, fr.Piece(5, BLOCK_SIZE, data)))

    def test_keepalive(self):
        frame = fr.pack_keepalive()
        self.assertEqual(frame, struct.pack(">IB", 1, 4))
        self.assertEqual(roundtrip(frame), (fr.KEEPALIVE, None))

    def test_cancel(self):
        self.assertEqual(roundtrip(fr.pack_cancel(9, 0)), (fr.CANCEL, fr.Cancel(9, 0)))

    def test_have(self):
        self.assertEqual(roundtrip(fr.pack_have(123456)), (fr.HAVE, fr.Have(123456)))


class TestErrors(unittest.TestCase):
    def test_zero_length_rejected(self):
        with self.assertRaises(fr.FrameError):
            fr.read_frame(FakeSock(struct.pack(">IB", 0, 4)))

    def test_oversize_rejected(self):
        with self.assertRaises(fr.FrameError):
            fr.read_frame(FakeSock(struct.pack(">IB", MAX_FRAME_LEN + 1, 3)))

    def test_eof_mid_frame(self):
        frame = fr.pack_have(1)[:-2]
        with self.assertRaises(ConnectionError):
            fr.read_frame(FakeSock(frame))

    def test_wrong_payload_size(self):
        with self.assertRaises(fr.FrameError):
            fr.parse_message(fr.HAVE, b"\x00\x00\x01")
        with self.assertRaises(fr.FrameError):
            fr.parse_message(fr.KEEPALIVE, b"x")

    def test_bad_request(self):
        with self.assertRaises(fr.FrameError):
            fr.parse_message(fr.REQUEST, struct.pack(">III", 0, 1, 10))          # unaligned
        with self.assertRaises(fr.FrameError):
            fr.parse_message(fr.REQUEST, struct.pack(">III", 0, 0, BLOCK_SIZE + 1))

    def test_unknown_id(self):
        with self.assertRaises(fr.FrameError):
            fr.parse_message(0x42, b"")

    def test_bitfield_validation(self):
        bf = fr.bitfield_from_list([True] * 10)
        self.assertEqual(bf, b"\xff\xc0")
        with self.assertRaises(fr.FrameError):
            fr.bitfield_to_list(b"\xff\xff", 10)    # spare bits set
        with self.assertRaises(fr.FrameError):
            fr.bitfield_to_list(b"\xff", 10)        # too short

    def test_real_socket_pair(self):
        a, b = socket.socketpair()
        try:
            frames = fr.pack_have(1) + fr.pack_keepalive() + fr.pack_piece(2, 0, b"abc")
            a.sendall(frames)
            self.assertEqual(fr.parse_message(*fr.read_frame(b)[:2]), fr.Have(1))
            self.assertEqual(fr.read_frame(b)[0], fr.KEEPALIVE)
            self.assertEqual(fr.parse_message(*fr.read_frame(b)[:2]), fr.Piece(2, 0, b"abc"))
        finally:
            a.close()
            b.close()


if __name__ == "__main__":
    unittest.main()
