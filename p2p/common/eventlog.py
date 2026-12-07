"""JSON-lines event log (SPEC section 6).

Each line: {"t": <monotonic s since start>, "wall": <time.time()>, "node": <id8>, "event": ..., ...}
"""

import json
import os
import threading
import time


class EventLog:
    def __init__(self, node: str, log_dir: str = None, echo=None):
        self.node = node
        self.t0 = time.monotonic()
        self._lock = threading.Lock()
        self._echo = echo            # optional callable(str) for console output
        self._f = None
        if log_dir:
            os.makedirs(log_dir, exist_ok=True)
            self.path = os.path.join(log_dir, f"{node}.jsonl")
            self._f = open(self.path, "a", encoding="utf-8")
        else:
            self.path = None

    def elapsed(self) -> float:
        return time.monotonic() - self.t0

    def event(self, event: str, **fields) -> dict:
        rec = {"t": round(self.elapsed(), 4), "wall": round(time.time(), 4),
               "node": self.node, "event": event}
        rec.update(fields)
        line = json.dumps(rec, separators=(",", ":"))
        with self._lock:
            if self._f:
                self._f.write(line + "\n")
                self._f.flush()
        if self._echo:
            self._echo(line)
        return rec

    def close(self):
        with self._lock:
            if self._f:
                self._f.close()
                self._f = None
