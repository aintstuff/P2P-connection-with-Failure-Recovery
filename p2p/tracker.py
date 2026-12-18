"""Tracker (SPEC section 3): JSON over TCP, one request per connection.

    python tracker.py --port 9000
    python tracker.py --scrape video.bin.meta --every 1    # swarm counts (seeders/leechers)
"""

import argparse
import json
import logging
import random
import socket
import socketserver
import threading
import time

from common.constants import (ANNOUNCE_INTERVAL, TRACKER_MAX_LINE, TRACKER_MAX_PEERS,
                              TRACKER_PEER_EXPIRY, TRACKER_PORT)

log = logging.getLogger("tracker")

EVENTS = ("started", "update", "completed", "stopped")
REQUEST_READ_TIMEOUT = 5.0


class TrackerError(Exception):
    pass


def _hex40(v, field):
    if not isinstance(v, str) or len(v) != 40:
        raise TrackerError(f"bad {field}")
    try:
        bytes.fromhex(v)
    except ValueError:
        raise TrackerError(f"bad {field}") from None
    return v.lower()


def _int(v, field, lo=0, hi=None):
    if not isinstance(v, int) or isinstance(v, bool) or v < lo or (hi is not None and v > hi):
        raise TrackerError(f"bad {field}")
    return v


class TrackerState:
    """swarms[info_hash][peer_id] = {ip, port, pieces_have, pieces_total, last_seen}"""

    def __init__(self, expiry=TRACKER_PEER_EXPIRY, clock=time.monotonic):
        self.swarms = {}
        self.lock = threading.Lock()
        self.expiry = expiry
        self.clock = clock

    def handle(self, req, ip: str) -> dict:
        if not isinstance(req, dict):
            raise TrackerError("request must be a JSON object")
        t = req.get("type")
        if t == "announce":
            return self.announce(req, ip)
        if t == "scrape":
            return self.scrape(req)
        raise TrackerError(f"unknown type {t!r}")

    def announce(self, req, ip) -> dict:
        info_hash = _hex40(req.get("info_hash"), "info_hash")
        peer_id = _hex40(req.get("peer_id"), "peer_id")
        port = _int(req.get("port"), "port", 1, 65535)
        event = req.get("event", "update")
        if event not in EVENTS:
            raise TrackerError(f"bad event {event!r}")
        total = _int(req.get("pieces_total"), "pieces_total", 1)
        have = _int(req.get("pieces_have"), "pieces_have", 0, total)

        with self.lock:
            swarm = self.swarms.setdefault(info_hash, {})
            if event == "stopped":
                swarm.pop(peer_id, None)
                if not swarm:
                    del self.swarms[info_hash]
                return {"ok": True, "interval": ANNOUNCE_INTERVAL, "peers": []}
            swarm[peer_id] = {"ip": ip, "port": port, "pieces_have": have,
                              "pieces_total": total, "last_seen": self.clock()}
            others = [{"peer_id": pid, "ip": p["ip"], "port": p["port"],
                       "seeder": p["pieces_have"] == p["pieces_total"]}
                      for pid, p in swarm.items() if pid != peer_id]
        random.shuffle(others)
        return {"ok": True, "interval": ANNOUNCE_INTERVAL, "peers": others[:TRACKER_MAX_PEERS]}

    def scrape(self, req) -> dict:
        info_hash = _hex40(req.get("info_hash"), "info_hash")
        with self.lock:
            swarm = self.swarms.get(info_hash, {})
            seeders = sum(1 for p in swarm.values() if p["pieces_have"] == p["pieces_total"])
            total = len(swarm)
        return {"ok": True, "seeders": seeders, "leechers": total - seeders, "total_peers": total}

    def expire(self) -> int:
        now = self.clock()
        removed = 0
        with self.lock:
            for ih in list(self.swarms):
                swarm = self.swarms[ih]
                for pid in [pid for pid, p in swarm.items() if now - p["last_seen"] > self.expiry]:
                    del swarm[pid]
                    removed += 1
                    log.info("expired peer %s from %s", pid[:8], ih[:8])
                if not swarm:
                    del self.swarms[ih]
        return removed


def read_line(sock, limit=TRACKER_MAX_LINE) -> bytes:
    buf = bytearray()
    while True:
        chunk = sock.recv(4096)
        if not chunk:
            break
        buf += chunk
        if b"\n" in chunk:
            break
        if len(buf) > limit:
            raise TrackerError("request too large")
    line, _, _ = bytes(buf).partition(b"\n")
    if len(line) > limit:
        raise TrackerError("request too large")
    return line


class Handler(socketserver.BaseRequestHandler):
    def handle(self):
        sock = self.request
        sock.settimeout(REQUEST_READ_TIMEOUT)
        ip = self.client_address[0]
        try:
            try:
                line = read_line(sock)
                req = json.loads(line.decode("utf-8"))
                resp = self.server.state.handle(req, ip)
                if isinstance(req, dict) and req.get("type") == "announce":
                    log.debug("%s announce %s from %s:%s", req.get("event"),
                              str(req.get("peer_id"))[:8], ip, req.get("port"))
            except (TrackerError, ValueError, UnicodeDecodeError) as e:
                resp = {"ok": False, "error": str(e) or "malformed request"}
            sock.sendall(json.dumps(resp).encode() + b"\n")
        except OSError as e:
            log.debug("client %s: %s", ip, e)
        except Exception:  # never crash on one bad client
            log.exception("unexpected error handling %s", ip)


class TrackerServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, addr, state=None):
        self.state = state or TrackerState()
        super().__init__(addr, Handler)
        self._stop = threading.Event()
        self._reaper = threading.Thread(target=self._reap, name="tracker-expiry", daemon=True)
        self._reaper.start()

    def _reap(self):
        while not self._stop.wait(1.0):
            self.state.expire()

    def server_close(self):
        self._stop.set()
        super().server_close()


# --------------------------------------------------------------- client helper

def tracker_request(addr, req: dict, timeout: float = 2.0) -> dict:
    """Send one request to the tracker and return its decoded reply.
    Raises OSError / ValueError on failure."""
    with socket.create_connection(addr, timeout=timeout) as s:
        s.sendall(json.dumps(req).encode() + b"\n")
        s.shutdown(socket.SHUT_WR)
        line = read_line(s)
    resp = json.loads(line.decode("utf-8"))
    if not isinstance(resp, dict):
        raise ValueError("bad tracker response")
    return resp


def scrape_loop(meta_path, every=None):
    """Client side of `scrape` (SPEC 3.2): print the swarm's seeders and leechers,
    once or every `every` seconds until Ctrl+C."""
    from common import manifest
    m = manifest.load(meta_path)
    req = {"type": "scrape", "info_hash": m.info_hash}
    try:
        while True:
            try:
                r = tracker_request(m.tracker_addr, req)
                if r.get("ok"):
                    print(f"{time.strftime('%H:%M:%S')}  seeders {r['seeders']}  "
                          f"leechers {r['leechers']}  total {r['total_peers']}", flush=True)
                else:
                    print(f"tracker error: {r.get('error')}", flush=True)
            except (OSError, ValueError) as e:
                print(f"tracker unreachable: {e}", flush=True)
            if not every:
                return 0
            time.sleep(every)
    except KeyboardInterrupt:
        return 0


def main(argv=None):
    ap = argparse.ArgumentParser(description="P2P tracker (or, with --scrape, a scrape client)")
    ap.add_argument("--host", default="0.0.0.0")
    ap.add_argument("--port", type=int, default=TRACKER_PORT)
    ap.add_argument("-v", "--verbose", action="store_true")
    ap.add_argument("--scrape", metavar="META",
                    help="do not serve: ask the tracker named in this manifest for swarm counts")
    ap.add_argument("--every", type=float, metavar="SECONDS",
                    help="with --scrape: repeat every SECONDS until Ctrl+C")
    args = ap.parse_args(argv)
    if args.scrape:
        return scrape_loop(args.scrape, args.every)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s tracker %(levelname)s %(message)s")
    with TrackerServer((args.host, args.port)) as srv:
        log.info("listening on %s:%d", args.host, args.port)
        try:
            srv.serve_forever(poll_interval=0.5)
        except KeyboardInterrupt:
            log.info("shutting down")


if __name__ == "__main__":
    main()
