"""Live progress of every peer in the demo, read from their JSONL logs.

    python3 demo/progress.py /tmp/demo_logs        (Ctrl+C to stop)
"""

import glob
import json
import os
import sys
import time


def last_event(path, names):
    last = None
    with open(path, encoding="utf-8") as f:
        for line in f:
            try:
                ev = json.loads(line)
            except ValueError:
                continue
            if ev.get("event") in names:
                last = ev
    return last


def main():
    root = sys.argv[1] if len(sys.argv) > 1 else "/tmp/demo_logs"
    while True:
        rows = []
        for host in sorted(os.listdir(root)) if os.path.isdir(root) else []:
            for path in glob.glob(os.path.join(root, host, "*.jsonl")):
                p = last_event(path, ("progress",))
                done = last_event(path, ("complete",))
                have = p["have"] if p else 0
                total = p["num_pieces"] if p else 0
                bar = "#" * (have * 40 // total) if total else ""
                state = "done, hash OK" if done and done.get("file_hash_ok") else (
                    "DONE, HASH BAD" if done else f"{p['peers'] if p else 0} peers")
                rows.append(f"{host:4} {have:4}/{total:<4} {bar:40} {state}")
        print("\033[2J\033[H" + time.strftime("%H:%M:%S") + "\n" + "\n".join(rows), flush=True)
        time.sleep(1)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
