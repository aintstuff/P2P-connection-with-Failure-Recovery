"""Create a .meta manifest for a file (SPEC section 2).

    python chunker.py create <file> --tracker 127.0.0.1:9000 [--out <file>.meta]
    python chunker.py info <file>.meta
"""

import argparse
import sys

from common import manifest as mf
from common.constants import PIECE_SIZE


def main(argv=None):
    ap = argparse.ArgumentParser(description="P2P manifest tool")
    sub = ap.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("create", help="hash a file and write its manifest")
    c.add_argument("file")
    c.add_argument("--tracker", required=True, help="host:port")
    c.add_argument("--out", help="output path (default <file>.meta)")
    c.add_argument("--piece-length", type=int, default=PIECE_SIZE, help=argparse.SUPPRESS)
    i = sub.add_parser("info", help="validate and summarise a manifest")
    i.add_argument("meta")
    args = ap.parse_args(argv)

    try:
        if args.cmd == "create":
            m = mf.create(args.file, args.tracker, args.piece_length)
            out = args.out or args.file + ".meta"
            m.save(out)
            print(f"wrote {out}: {m.name}, {m.length} bytes, {m.num_pieces} pieces, info_hash {m.info_hash}")
        else:
            m = mf.load(args.meta)
            print(f"{m.name}: {m.length} bytes, {m.num_pieces} pieces of {m.piece_length}, "
                  f"info_hash {m.info_hash}, tracker {m.tracker}, file_sha256 {m.file_sha256}")
    except (OSError, mf.ManifestError) as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
