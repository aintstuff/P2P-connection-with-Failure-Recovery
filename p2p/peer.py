"""Peer CLI (SPEC section 7).

    python peer.py seed  --meta <file>.meta --file <file> --port 7001
    python peer.py leech --meta <file>.meta --out ./downloads --port 7002
optional: --upload-limit <bytes/s>  --policy rarest|sequential  --corrupt-rate <0..1>
          --log-dir ./logs  --linger <s> (exit this long after completing; default: seed forever)
"""

import argparse
import logging
import os
import sys

from common import manifest as mf
from common.constants import (DEFAULT_CORRUPT_RATE, DEFAULT_POLICY, DEFAULT_UPLOAD_LIMIT,
                              POLICIES)
from peer_core.engine import Engine
from peer_core.storage import StorageError


def rate(v):
    f = float(v)
    if not 0.0 <= f <= 1.0:
        raise argparse.ArgumentTypeError("must be between 0 and 1")
    return f


def main(argv=None):
    ap = argparse.ArgumentParser(description="P2P file transfer peer")
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("seed", "leech"):
        p = sub.add_parser(name)
        p.add_argument("--meta", required=True)
        if name == "seed":
            p.add_argument("--file", required=True, help="the complete file to share")
        else:
            p.add_argument("--out", default="./downloads", help="download directory")
        p.add_argument("--port", type=int, default=0, help="listen port (0 = any)")
        p.add_argument("--host", default="0.0.0.0", help="listen address")
        p.add_argument("--upload-limit", type=int, default=DEFAULT_UPLOAD_LIMIT,
                       help="bytes/s for this peer, 0 = unlimited")
        p.add_argument("--policy", choices=POLICIES, default=DEFAULT_POLICY)
        p.add_argument("--corrupt-rate", type=rate, default=DEFAULT_CORRUPT_RATE,
                       help="test hook: fraction of sent blocks to corrupt")
        p.add_argument("--log-dir", default="./logs")
        p.add_argument("--linger", type=float, default=None,
                       help="exit this many seconds after the download completes")
        p.add_argument("-v", "--verbose", action="store_true")
    args = ap.parse_args(argv)

    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(name)s %(levelname)s %(message)s")
    try:
        m = mf.load(args.meta)
        path = args.file if args.cmd == "seed" else os.path.join(args.out, m.name)
        eng = Engine(m, path, seed=(args.cmd == "seed"), port=args.port, host=args.host,
                     policy=args.policy, upload_limit=args.upload_limit,
                     corrupt_rate=args.corrupt_rate, log_dir=args.log_dir, linger=args.linger)
        eng.start()
    except (mf.ManifestError, StorageError, OSError) as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    eng.run_forever()
    return 0


if __name__ == "__main__":
    sys.exit(main())
