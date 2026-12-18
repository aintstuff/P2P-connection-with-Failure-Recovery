"""HTTP client-server baseline for comparison with the swarm (SPEC 7, experiment E0).

    python http_baseline.py serve <file> --port 8000 --upload-limit <bytes/s>
    python http_baseline.py fetch http://127.0.0.1:8000/<file> --out ./downloads [--meta <file>.meta]

The upload limit is shared by all clients (one server = one bottleneck, like a single seeder).
fetch writes a JSONL log with the same `start`/`complete` events as peers.
"""

import argparse
import hashlib
import http.server
import os
import shutil
import sys
import threading
import time
import urllib.parse
import urllib.request

from common import manifest as mf
from common.eventlog import EventLog
from peer_core.engine import TokenBucket

CHUNK = 16384


def make_handler(path, bucket):
    name = os.path.basename(path)
    size = os.path.getsize(path)

    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_GET(self):
            if urllib.parse.unquote(self.path.lstrip("/")) != name:
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Length", str(size))
            self.end_headers()
            with open(path, "rb") as f:
                while True:
                    chunk = f.read(CHUNK)
                    if not chunk:
                        break
                    if bucket:
                        while (d := bucket.take(len(chunk))) > 0:
                            time.sleep(min(d, 0.05))
                    try:
                        self.wfile.write(chunk)
                    except OSError:
                        return

        def log_message(self, fmt, *args):
            sys.stderr.write("%s %s\n" % (self.address_string(), fmt % args))

    return Handler


def serve(args):
    if not os.path.isfile(args.file):
        print(f"error: no such file {args.file}", file=sys.stderr)
        return 1
    bucket = TokenBucket(args.upload_limit) if args.upload_limit > 0 else None
    srv = http.server.ThreadingHTTPServer((args.host, args.port), make_handler(args.file, bucket))
    srv.daemon_threads = True
    print(f"serving {os.path.basename(args.file)} on http://{args.host}:{srv.server_address[1]}/ "
          f"(limit {args.upload_limit or 'none'} B/s)", flush=True)
    try:
        srv.serve_forever(poll_interval=0.5)
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()
    return 0


def fetch(args):
    name = os.path.basename(urllib.parse.unquote(urllib.parse.urlparse(args.url).path)) or "download"
    os.makedirs(args.out, exist_ok=True)
    dest = os.path.join(args.out, name)
    node = "http-" + os.urandom(3).hex()
    ev = EventLog(node, args.log_dir)
    ev.event("start", role="http_client", url=args.url)
    t0 = time.monotonic()
    h = hashlib.sha256()
    n = 0
    try:
        with urllib.request.urlopen(args.url, timeout=30) as r, open(dest, "wb") as f:
            while True:
                chunk = r.read(1 << 16)
                if not chunk:
                    break
                f.write(chunk)
                h.update(chunk)
                n += len(chunk)
    except OSError as e:
        ev.event("error", error=str(e))
        print(f"error: {e}", file=sys.stderr)
        return 1
    elapsed = time.monotonic() - t0
    ok = None
    if args.meta:
        ok = h.hexdigest() == mf.load(args.meta).file_sha256
    ev.event("bytes", sent_payload=0, sent_total=0, recv_payload=n, recv_total=n)
    ev.event("complete", elapsed=round(elapsed, 4), file_hash_ok=ok, bytes=n)
    ev.close()
    print(f"{dest}: {n} bytes in {elapsed:.2f} s ({n / elapsed / 1e6:.2f} MB/s), sha256 {h.hexdigest()}"
          + ("" if ok is None else f", hash {'OK' if ok else 'MISMATCH'}"))
    return 0 if ok is not False else 2


def main(argv=None):
    ap = argparse.ArgumentParser(description="HTTP baseline")
    sub = ap.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("serve")
    s.add_argument("file")
    s.add_argument("--host", default="0.0.0.0")
    s.add_argument("--port", type=int, default=8000)
    s.add_argument("--upload-limit", type=int, default=0, help="bytes/s, shared by all clients")
    f = sub.add_parser("fetch")
    f.add_argument("url")
    f.add_argument("--out", default="./downloads")
    f.add_argument("--meta", help="manifest to check the file hash against")
    f.add_argument("--log-dir", default="./logs")
    args = ap.parse_args(argv)
    return serve(args) if args.cmd == "serve" else fetch(args)


if __name__ == "__main__":
    sys.exit(main())
