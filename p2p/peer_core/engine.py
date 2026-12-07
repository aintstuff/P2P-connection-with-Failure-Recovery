"""Peer engine: connections, handshake, request pipeline, uploads, heartbeat,
failure handling and tracker announces (SPEC sections 4 and 5).

Threads per process:
  accept        - accepts incoming peer connections
  tracker       - announces (started/update/completed/stopped) and connects to new peers
  maintenance   - every 0.1 s: dead-peer timeouts, request timeouts, refill pipelines, metrics
  sha256-worker - piece verification (Storage)
  per peer      - one reader (blocking recv) and one writer (send queue + keep-alives)
"""

import logging
import os
import queue
import random
import socket
import sys
import threading
import time

from common import framing as fr
from common.constants import (ANNOUNCE_INTERVAL, ANNOUNCE_RETRY_INTERVAL, BLOCK_SIZE,
                              CONNECT_TIMEOUT, KEEPALIVE_INTERVAL, PEER_TIMEOUT,
                              PIPELINE_DEPTH)
from common.eventlog import EventLog
from peer_core.scheduler import Scheduler
from peer_core.storage import Storage, StorageError
from recovery import Recovery
from tracker import tracker_request

log = logging.getLogger("peer")

TICK = 0.1                       # maintenance period
HANDSHAKE_TIMEOUT = 2 * PEER_TIMEOUT
METRICS_INTERVAL = 1.0
MIN_ANNOUNCE_GAP = 1.0           # s: rate limit for immediate (failure-triggered) announces
REDIAL_BACKOFF_MIN = 1.0         # s: wait before redialling a peer that failed/dropped us
REDIAL_BACKOFF_MAX = 30.0


class TokenBucket:
    """Upload limiter shared by all connections of this peer process."""

    def __init__(self, rate: float):
        self.rate = float(rate)
        self.capacity = max(2.0 * (BLOCK_SIZE + 64), self.rate / 10)
        self.tokens = self.capacity
        self.t = time.monotonic()
        self.lock = threading.Lock()

    def take(self, n: int) -> float:
        """Take n tokens if available and return 0; otherwise return seconds to wait."""
        with self.lock:
            now = time.monotonic()
            self.tokens = min(self.capacity, self.tokens + (now - self.t) * self.rate)
            self.t = now
            if self.tokens >= n:
                self.tokens -= n
                return 0.0
            return (n - self.tokens) / self.rate


class Conn:
    """One TCP connection to a remote peer (after a successful handshake)."""

    def __init__(self, engine, sock, peer_id: bytes, outgoing: bool, addr):
        self.engine = engine
        self.sock = sock
        self.peer_id = peer_id
        self.hex = peer_id.hex()
        self.short = self.hex[:8]
        self.outgoing = outgoing
        self.addr = addr
        self.q = queue.Queue()
        self.cancelled = set()
        self.cancel_lock = threading.Lock()
        self.fill_lock = threading.Lock()
        self.last_sent = time.monotonic()
        self.dead = False
        self._closed = threading.Event()

    # ---------------------------------------------------------------- sending

    def enqueue(self, frame: bytes, key=None, payload_len: int = 0):
        if not self.dead:
            self.q.put((frame, key, payload_len))

    def _send(self, frame: bytes, payload_len: int = 0):
        self.sock.sendall(frame)
        self.last_sent = time.monotonic()
        self.engine.count_sent(len(frame), payload_len)

    def writer(self):
        eng = self.engine
        try:
            while not self._closed.is_set():
                wait = KEEPALIVE_INTERVAL - (time.monotonic() - self.last_sent)
                try:
                    item = self.q.get(timeout=max(0.0, wait))
                except queue.Empty:
                    self._send(fr.pack_keepalive())
                    continue
                if item is None:
                    return
                frame, key, plen = item
                if key is not None:
                    with self.cancel_lock:
                        if key in self.cancelled:
                            self.cancelled.discard(key)
                            continue
                if plen and eng.bucket:
                    while not self._closed.is_set():
                        delay = eng.bucket.take(len(frame))
                        if delay <= 0:
                            break
                        if time.monotonic() - self.last_sent >= KEEPALIVE_INTERVAL:
                            self._send(fr.pack_keepalive())
                        time.sleep(min(delay, 0.05))
                if self._closed.is_set():
                    return
                self._send(frame, plen)
        except OSError:
            eng.peer_failed(self, "reset")

    def close(self):
        if self._closed.is_set():
            return
        self._closed.set()
        self.q.put(None)
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass


class Engine:
    def __init__(self, manifest, file_path: str, seed: bool, port: int = 0,
                 host: str = "0.0.0.0", policy: str = "rarest", upload_limit: int = 0,
                 corrupt_rate: float = 0.0, log_dir: str = "logs", linger: float = None):
        self.m = manifest
        self.peer_id = os.urandom(20)
        self.hex = self.peer_id.hex()
        self.short = self.hex[:8]
        self.info_hash = manifest.info_hash_bytes
        self.host = host
        self.port = port
        self.corrupt_rate = corrupt_rate
        self.linger = linger
        self.rng = random.Random()

        self.events = EventLog(self.short, log_dir)
        self.storage = Storage(manifest, file_path, seed, on_verified=self._on_verified)
        self.scheduler = Scheduler([manifest.piece_size(i) for i in range(manifest.num_pieces)],
                                   policy=policy, have=self.storage.have)
        self.recovery = Recovery(self.scheduler)
        self.bucket = TokenBucket(upload_limit) if upload_limit and upload_limit > 0 else None
        self.role = "seeder" if self.storage.is_complete() else "leecher"

        self.lock = threading.RLock()
        self.conns = {}                  # peer_id bytes -> Conn
        self.connecting = set()          # peer_id hex being dialled
        self.backoff = {}                # peer_id hex -> (next_dial_time, current_delay)
        self._counters = [0, 0, 0, 0]    # sent_payload, sent_total, recv_payload, recv_total
        self._count_lock = threading.Lock()

        self.stop_event = threading.Event()
        self.complete_event = threading.Event()
        self._announce_now = threading.Event()
        self._pending_event = None       # "completed" to send on next announce
        self._listener = None
        self._t_start = time.monotonic()
        if self.role == "seeder":
            self.complete_event.set()

    # ============================================================ lifecycle

    def start(self):
        ls = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        if sys.platform != "win32":
            ls.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        ls.bind((self.host, self.port))
        ls.listen(64)
        self.port = ls.getsockname()[1]
        self._listener = ls
        self.storage.start()
        self.events.event("start", role=self.role, num_pieces=self.m.num_pieces,
                          port=self.port, peer_id=self.hex, policy=self.scheduler.policy,
                          upload_limit=self.bucket.rate if self.bucket else 0,
                          corrupt_rate=self.corrupt_rate, have=self.storage.num_have())
        log.info("%s %s listening on port %d (%d/%d pieces)", self.role, self.short, self.port,
                 self.storage.num_have(), self.m.num_pieces)
        for name, target in (("accept", self._accept_loop), ("tracker", self._tracker_loop),
                             ("maintenance", self._maintenance_loop)):
            threading.Thread(target=target, name=name, daemon=True).start()

    def stop(self):
        if self.stop_event.is_set():
            return
        self.stop_event.set()
        self._announce_now.set()
        try:
            self._announce("stopped", timeout=1.0)
        except (OSError, ValueError):
            pass
        try:
            self._listener.close()
        except (OSError, AttributeError):
            pass
        with self.lock:
            conns = list(self.conns.values())
            self.conns.clear()
        for c in conns:
            c.dead = True
            c.close()
        self._log_bytes()
        self.storage.close()
        self.events.event("stop")
        self.events.close()

    def run_forever(self):
        """Block until stopped (Ctrl+C) or until linger expires after completion."""
        try:
            while not self.stop_event.is_set():
                if self.linger is not None and self.complete_event.is_set():
                    self.stop_event.wait(self.linger)
                    break
                self.stop_event.wait(0.5)
        except KeyboardInterrupt:
            log.info("interrupted")
        finally:
            self.stop()

    # ============================================================ counters

    def count_sent(self, total, payload=0):
        with self._count_lock:
            self._counters[0] += payload
            self._counters[1] += total

    def count_recv(self, total, payload=0):
        with self._count_lock:
            self._counters[2] += payload
            self._counters[3] += total

    def _log_bytes(self):
        with self._count_lock:
            sp, st, rp, rt = self._counters
        self.events.event("bytes", sent_payload=sp, sent_total=st, recv_payload=rp, recv_total=rt)

    # ============================================================ connections

    def _accept_loop(self):
        while not self.stop_event.is_set():
            try:
                sock, addr = self._listener.accept()
            except OSError:
                if self.stop_event.is_set():
                    return
                time.sleep(0.05)
                continue
            threading.Thread(target=self._run_conn, args=(sock, False, addr, None),
                             name=f"in-{addr[0]}:{addr[1]}", daemon=True).start()

    def _dial(self, ip, port, pid_hex):
        try:
            sock = socket.create_connection((ip, port), timeout=CONNECT_TIMEOUT)
        except OSError as e:
            log.debug("connect %s:%d failed: %s", ip, port, e)
            with self.lock:
                self.connecting.discard(pid_hex)
                self._bump_backoff(pid_hex)
            return
        self._run_conn(sock, True, (ip, port), pid_hex)

    def _run_conn(self, sock, outgoing, addr, dial_hex):
        conn = None
        try:
            conn = self._handshake(sock, outgoing, addr, dial_hex)
        finally:
            if dial_hex:
                with self.lock:
                    self.connecting.discard(dial_hex)
        if conn is None:
            if dial_hex:
                with self.lock:
                    self._bump_backoff(dial_hex)
            try:
                sock.close()
            except OSError:
                pass
            return
        threading.Thread(target=conn.writer, name=f"w-{conn.short}", daemon=True).start()
        self._reader(conn)

    def _handshake(self, sock, outgoing, addr, dial_hex):
        try:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            sock.settimeout(HANDSHAKE_TIMEOUT)
            hs = fr.pack_handshake(self.info_hash, self.peer_id)
            if outgoing:
                sock.sendall(hs)
                self.count_sent(len(hs))
            msg_id, payload, wire = fr.read_frame(sock)
            self.count_recv(wire)
            if msg_id != fr.HANDSHAKE:
                raise fr.FrameError("expected HANDSHAKE")
            h = fr.parse_message(msg_id, payload)
            pid = h.peer_id
            if h.info_hash != self.info_hash:
                log.info("handshake from %s: wrong info_hash", addr)
                return None
            if pid == self.peer_id or self.recovery.is_banned(pid.hex()) or self.stop_event.is_set():
                return None
            if not outgoing:       # incoming: reply only after the remote side checks out
                sock.sendall(hs)
                self.count_sent(len(hs))
            sock.settimeout(None)
        except (OSError, fr.FrameError) as e:
            log.debug("handshake with %s failed: %s", addr, e)
            return None

        conn = Conn(self, sock, pid, outgoing, addr)
        with self.lock:
            existing = self.conns.get(pid)
            if existing is not None:
                # Both sides apply the same rule: keep the connection opened by the lower peer_id.
                keep_new = outgoing == (self.peer_id < pid)
                if not keep_new:
                    return None
                self._remove(existing, "duplicate")
            self.conns[pid] = conn
            self.backoff.pop(conn.hex, None)
            self.scheduler.add_peer(conn.hex)
            self.recovery.register_peer(conn.hex)
            conn.enqueue(fr.pack_bitfield(self.storage.bitfield()))
        self.events.event("peer_connected", peer=conn.short, ip=addr[0], port=addr[1],
                          direction="out" if outgoing else "in")
        log.info("connected %s (%s %s:%d)", conn.short, "out" if outgoing else "in", addr[0], addr[1])
        return conn

    def _reader(self, conn):
        reason = "reset"
        try:
            while not conn.dead:
                msg_id, payload, wire = fr.read_frame(conn.sock)
                self.recovery.on_frame_received(conn.hex)
                self._dispatch(conn, msg_id, payload, wire)
        except fr.FrameError as e:
            reason = "protocol"
            log.info("protocol error from %s: %s", conn.short, e)
        except (OSError, ValueError, StorageError):
            reason = "reset"
        self.peer_failed(conn, reason)

    def _bump_backoff(self, pid_hex):
        """Engine lock held. Exponential backoff before redialling this peer."""
        _, delay = self.backoff.get(pid_hex, (0.0, REDIAL_BACKOFF_MIN / 2))
        delay = min(REDIAL_BACKOFF_MAX, delay * 2)
        self.backoff[pid_hex] = (time.monotonic() + delay, delay)

    def _remove(self, conn, reason):
        """Unregister a connection (engine lock held). Returns released blocks or None."""
        conn.dead = True
        conn.close()
        if self.conns.get(conn.peer_id) is conn:
            del self.conns[conn.peer_id]
            if reason != "duplicate":
                self._bump_backoff(conn.hex)
            return self.recovery.release_peer(conn.hex)
        return None

    def peer_failed(self, conn, reason):
        """Any failure: EOF/reset, heartbeat timeout, protocol error, or ban."""
        with self.lock:
            if conn.dead:
                return
            released = self._remove(conn, reason)
        if released is None:
            return
        self.events.event("peer_dead", peer=conn.short, reason=reason, released=len(released))
        log.warning("peer %s dead (%s), released %d blocks", conn.short, reason, len(released))
        if not self.stop_event.is_set():
            self._announce_now.set()      # rediscovery: immediate 'update' announce
            self._fill_all()

    # ============================================================ messages

    def _dispatch(self, conn, msg_id, payload, wire):
        msg = fr.parse_message(msg_id, payload)
        if msg_id == fr.PIECE:
            self.count_recv(wire, len(msg.data))
            self._on_piece(conn, msg)
            return
        self.count_recv(wire)
        if msg_id == fr.KEEPALIVE:
            return
        if msg_id == fr.REQUEST:
            self._on_request(conn, msg)
        elif msg_id == fr.BITFIELD:
            self.scheduler.set_bitfield(conn.hex, fr.bitfield_to_list(msg, self.m.num_pieces))
            self._fill(conn)
        elif msg_id == fr.HAVE:
            if msg.piece >= self.m.num_pieces:
                raise fr.FrameError(f"HAVE for bad piece {msg.piece}")
            self.scheduler.peer_has_piece(conn.hex, msg.piece)
            self._fill(conn)
        elif msg_id == fr.CANCEL:
            with conn.cancel_lock:
                conn.cancelled.add((msg.piece, msg.offset))
        elif msg_id == fr.HANDSHAKE:
            raise fr.FrameError("unexpected HANDSHAKE")

    def _on_request(self, conn, req):
        if not (0 <= req.piece < self.m.num_pieces) or not self.storage.have[req.piece]:
            return                      # we never advertised it; ignore
        try:
            data = self.storage.read_block(req.piece, req.offset, req.length)
        except StorageError as e:
            log.debug("bad request from %s: %s", conn.short, e)
            return
        if self.corrupt_rate and self.rng.random() < self.corrupt_rate:
            b = bytearray(data)
            i = self.rng.randrange(len(b))
            b[i] ^= 0xFF
            data = bytes(b)
        key = (req.piece, req.offset)
        with conn.cancel_lock:
            conn.cancelled.discard(key)
        conn.enqueue(fr.pack_piece(req.piece, req.offset, data), key=key, payload_len=len(data))

    def _on_piece(self, conn, msg):
        res = self.scheduler.block_received(conn.hex, msg.piece, msg.offset, len(msg.data))
        if res.cancel_peer is not None:
            other = self._conn_by_hex(res.cancel_peer)
            if other is not None:
                other.enqueue(fr.pack_cancel(msg.piece, msg.offset))
        if res.accepted:
            self.storage.add_block(msg.piece, msg.offset, msg.data, conn.hex)
            if res.piece_complete:
                self.storage.submit(msg.piece)
        self._fill(conn)

    def _conn_by_hex(self, pid_hex):
        with self.lock:
            return self.conns.get(bytes.fromhex(pid_hex))

    # ============================================================ requesting

    def _fill(self, conn):
        if conn.dead or self.complete_event.is_set():
            return
        with conn.fill_lock:
            n = PIPELINE_DEPTH - self.scheduler.outstanding(conn.hex)
            if n <= 0:
                return
            for r in self.scheduler.next_requests(conn.hex, n):
                if r.reassigned_from is not None:
                    self.events.event("request_reassigned", piece=r.piece, offset=r.offset,
                                      **{"from": r.reassigned_from[:8], "to": conn.short})
                conn.enqueue(fr.pack_request(r.piece, r.offset, r.length))

    def _fill_all(self):
        with self.lock:
            conns = list(self.conns.values())
        for c in conns:
            self._fill(c)

    # ============================================================ verification

    def _on_verified(self, piece, ok, contrib):
        """Called on the SHA-256 worker thread. contrib = {peer_hex: blocks}."""
        main = max(contrib, key=contrib.get)[:8] if contrib else None
        if ok:
            reassigned = piece in self.scheduler.reassigned_pieces
            self.scheduler.reassigned_pieces.discard(piece)
            self.scheduler.piece_verified(piece)
            self.events.event("piece_verified", piece=piece, peer=main,
                              peers=sorted(p[:8] for p in contrib), reassigned=reassigned)
            frame = fr.pack_have(piece)
            with self.lock:
                conns = list(self.conns.values())
            for c in conns:
                c.enqueue(frame)
            if self.storage.is_complete() and not self.complete_event.is_set():
                self._on_complete()
            return

        self.scheduler.piece_failed(piece, set(contrib))
        self.events.event("piece_hash_fail", piece=piece, peer=main,
                          peers=sorted(p[:8] for p in contrib))
        log.warning("piece %d failed SHA-256 (from %s)", piece, main)
        for pid_hex in contrib:
            if self.recovery.record_hash_fail(pid_hex):
                log.warning("banning %s after %d hash failures", pid_hex[:8],
                            self.recovery.hash_fails(pid_hex))
                self.events.event("peer_banned", peer=pid_hex[:8],
                                  hash_fails=self.recovery.hash_fails(pid_hex))
                c = self._conn_by_hex(pid_hex)
                if c is not None:
                    self.peer_failed(c, "hash_fail")
        self._fill_all()

    def _on_complete(self):
        ok = self.storage.verify_file()
        elapsed = time.monotonic() - self._t_start
        self.complete_event.set()
        self.events.event("complete", elapsed=round(elapsed, 4), file_hash_ok=ok)
        if ok:
            log.info("download complete in %.2f s, file SHA-256 OK; now seeding", elapsed)
        else:
            log.error("download complete in %.2f s but FILE HASH MISMATCH", elapsed)
        self.role = "seeder"
        self._pending_event = "completed"
        self._announce_now.set()

    # ============================================================ tracker

    def _announce(self, event, timeout=2.0):
        return tracker_request(self.m.tracker_addr, {
            "type": "announce", "info_hash": self.m.info_hash, "peer_id": self.hex,
            "port": self.port, "event": event, "pieces_have": self.storage.num_have(),
            "pieces_total": self.m.num_pieces}, timeout=timeout)

    def _tracker_loop(self):
        event = "started"
        last = 0.0
        while not self.stop_event.is_set():
            gap = MIN_ANNOUNCE_GAP - (time.monotonic() - last)
            if gap > 0 and self.stop_event.wait(gap):
                return
            last = time.monotonic()
            if self._pending_event:
                event, self._pending_event = self._pending_event, None
            interval = ANNOUNCE_RETRY_INTERVAL
            try:
                resp = self._announce(event)
                if resp.get("ok"):
                    event = "update"
                    if not self.complete_event.is_set():
                        self._connect_to(resp.get("peers", []))
                    interval = resp.get("interval", ANNOUNCE_INTERVAL)
                else:
                    log.warning("tracker error: %s", resp.get("error"))
            except (OSError, ValueError) as e:
                log.warning("tracker unreachable: %s", e)
            with self.lock:
                alone = not self.conns
            if alone and not self.complete_event.is_set():
                interval = ANNOUNCE_RETRY_INTERVAL    # all peers lost: keep looking every 1 s
            self._announce_now.wait(interval)
            self._announce_now.clear()

    def _connect_to(self, peers):
        for p in peers:
            try:
                pid_hex, ip, port = p["peer_id"], p["ip"], int(p["port"])
                pid = bytes.fromhex(pid_hex)
            except (KeyError, TypeError, ValueError):
                continue
            with self.lock:
                if pid == self.peer_id or pid in self.conns or pid_hex in self.connecting \
                        or self.recovery.is_banned(pid_hex) \
                        or self.backoff.get(pid_hex, (0.0, 0.0))[0] > time.monotonic():
                    continue
                self.connecting.add(pid_hex)
            threading.Thread(target=self._dial, args=(ip, port, pid_hex),
                             name=f"dial-{pid_hex[:8]}", daemon=True).start()

    # ============================================================ maintenance

    def _maintenance_loop(self):
        next_metrics = time.monotonic() + METRICS_INTERVAL
        while not self.stop_event.wait(TICK):
            for pid_hex in self.recovery.check_timeouts():
                c = self._conn_by_hex(pid_hex)
                if c is not None:
                    self.peer_failed(c, "timeout")
            for piece, offset, holder in self.recovery.check_request_timeouts():
                c = self._conn_by_hex(holder)
                if c is not None:
                    c.enqueue(fr.pack_cancel(piece, offset))
                self.events.event("request_timeout", piece=piece, offset=offset, peer=holder[:8])
            self._fill_all()
            now = time.monotonic()
            if now >= next_metrics:
                next_metrics = now + METRICS_INTERVAL
                self._log_bytes()
                with self.lock:
                    npeers = len(self.conns)
                self.events.event("progress", have=self.storage.num_have(),
                                  num_pieces=self.m.num_pieces, peers=npeers,
                                  min_avail=self.scheduler.min_availability())
