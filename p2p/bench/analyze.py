"""Turn the experiment logs into tables and graphs (SPEC sections 6 and 9).

    python3 bench/analyze.py                       # reads results/, writes results/summary.md,
                                                   # results/runs.csv and results/figs/*.png
    python3 bench/analyze.py --results path/to/results

Metrics, per run (mean and standard deviation over the runs of each variant):
    t_last        s from run_start until the last downloader completes (E0, E2, ...)
    t_mean        mean completion time over the downloaders
    finished      downloaders that completed;  hash_ok = 1 if every one has file_hash_ok
    throughput    file MB / t_last (E1)
    share_<host>  fraction of the leecher's pieces that came mostly from <host> (E1)
    detect        peer_dead.wall - kill.wall, mean over the peers that saw the victim die (E3)
    detect_min    the fastest of those
    recover       on each peer: peer_dead.t -> first piece_verified with reassigned=true (E3)
    reassigned    request_reassigned events whose `from` is the victim (E3)
    retrans       TCP retransmissions of all hosts (Mininet only, E4)
    hash_fails, bans, refetched (E5)
    union_at_kill fraction of pieces the leechers held together when the seeder left (E3c, E6):
                  the part of the file that survives the seeder
    overhead      (total - payload) / total over all bytes sent by every peer (OBJ-4)
Graphs need matplotlib (pip install matplotlib); tables do not.
"""

import argparse
import csv
import glob
import json
import os
import statistics
import sys

BENCH = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(BENCH)

PEER_TIMEOUT = 1.5
# Categorical slots 1-3 (blue, orange, aqua), validated for colour-vision deficiency.
C1, C2, C3 = "#257de0", "#f47230", "#00b894"
INK, INK2, GRID = "#191919", "#666666", "#e5e5e5"

EXP_TITLES = {
    "E0": "E0 HTTP baseline (1 server, N clients)",
    "E1": "E1 One vs several complete peers (1 leecher)",
    "E2": "E2 Swarm scaling (1 seeder + N leechers)",
    "E3a": "E3a Crash (kill -9) of a serving leecher at 50 %",
    "E3b": "E3b Silent failure of a leecher at 50 %",
    "E3c": "E3c Seeder crash once every piece exists among the leechers",
    "E4": "E4 Loss and latency (netem on every peer link)",
    "E5": "E5 Integrity: one seeder corrupts 10 % of its blocks",
    "E6": "E6 Piece-selection policy, seeder leaves after uploading one copy of the file",
    "WS": "Wireshark capture",
}

TABLE_COLS = {
    "E0": ["t_last", "t_mean", "finished", "hash_ok"],
    "E1": ["t_last", "throughput", "share_h1", "share_h2", "share_h3", "share_h4", "hash_ok"],
    "E2": ["t_last", "t_mean", "finished", "hash_ok", "overhead"],
    "E3a": ["t_last", "detect", "detect_min", "recover", "reassigned", "finished", "hash_ok"],
    "E3b": ["t_last", "detect", "detect_min", "recover", "reassigned", "finished", "hash_ok"],
    "E3c": ["t_last", "detect", "union_at_kill", "finished", "hash_ok"],
    "E4": ["t_last", "t_mean", "retrans", "finished", "hash_ok"],
    "E5": ["t_last", "hash_fails", "refetched", "bans", "finished", "hash_ok"],
    "E6": ["finished", "union_at_kill", "t_last", "hash_ok"],
    "WS": ["t_last", "finished", "hash_ok"],
}


# ====================================================================== loading

def read_jsonl(path):
    out = []
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                try:
                    out.append(json.loads(line))
                except ValueError:
                    pass                       # a line cut off by a kill
    return out


class Run:
    def __init__(self, run_dir):
        self.dir = run_dir
        with open(os.path.join(run_dir, "run.json"), encoding="utf-8") as f:
            self.info = json.load(f)
        self.roles = self.info["roles"]
        rpath = os.path.join(run_dir, "runner.jsonl")
        self.runner = read_jsonl(rpath) if os.path.isfile(rpath) else []
        self.events = {}                       # host -> events (all its log files, in order)
        for h in self.roles:
            evs = []
            for p in sorted(glob.glob(os.path.join(run_dir, "logs", h, "*.jsonl"))):
                evs += read_jsonl(p)
            self.events[h] = evs
        self.node_host = {}
        for h, evs in self.events.items():
            for e in evs:
                if e.get("event") == "start":
                    self.node_host[e["node"]] = h

    def first(self, event, source=None):
        evs = self.runner if source is None else self.events.get(source, [])
        return next((e for e in evs if e.get("event") == event), None)

    def of(self, host, event):
        return [e for e in self.events.get(host, []) if e.get("event") == event]

    @property
    def downloaders(self):
        return [h for h, r in self.roles.items() if r in ("leecher", "http_client")]


# ====================================================================== metrics

def mean(xs):
    xs = [x for x in xs if x is not None]
    return sum(xs) / len(xs) if xs else None


def metrics(run: Run) -> dict:
    m = {}
    start = run.first("run_start")
    if not start:
        return m
    t0 = start["wall"]
    kill = run.first("kill")
    # a leecher that was killed or frozen never completes: leave it out of completion metrics
    downloaders = [h for h in run.downloaders if not (kill and h == kill["target"])]
    times, oks = [], []
    for h in downloaders:
        c = run.of(h, "complete")
        if c:
            times.append(c[0]["wall"] - t0)
            oks.append(c[0].get("file_hash_ok") is True)
    n = len(downloaders)
    m["finished"] = len(times)
    m["hash_ok"] = 1.0 if times and all(oks) else 0.0
    if times and len(times) == n:
        m["t_last"] = max(times)
    m["t_mean"] = mean(times)
    mb = run.info.get("file_len", 0) / 1e6
    if m.get("t_last"):
        m["throughput"] = mb / m["t_last"]

    # E1: where the pieces of the (single) leecher came from
    if run.info["exp"] == "E1" and n == 1:
        pv = run.of(downloaders[0], "piece_verified")
        for e in pv:
            src = run.node_host.get(e.get("peer"), "?")
            m[f"share_{src}"] = m.get(f"share_{src}", 0) + 1 / len(pv)

    # E3 / E6: failure detection and recovery
    if kill:
        victim = kill.get("victim_node")
        dets, recs = [], []
        reassigned = 0
        for h in run.roles:
            if h == kill["target"]:
                continue
            evs = run.events[h]
            dead = next((e for e in evs if e.get("event") == "peer_dead" and e.get("peer") == victim
                         and e["wall"] >= kill["wall"] - 0.01), None)
            if dead:
                dets.append(dead["wall"] - kill["wall"])
                rec = next((e for e in evs if e.get("event") == "piece_verified" and e.get("reassigned")
                            and e["t"] >= dead["t"]), None)
                if rec:
                    recs.append(rec["t"] - dead["t"])
            reassigned += sum(1 for e in evs if e.get("event") == "request_reassigned"
                              and e.get("from") == victim)
        m["detect"] = mean(dets)
        m["detect_min"] = min(dets) if dets else None
        m["recover"] = mean(recs)
        m["reassigned"] = reassigned
        if kill.get("union") is not None and kill["target"] not in run.downloaders:
            m["union_at_kill"] = kill["union"]

    # E4: TCP retransmissions
    if run.info.get("retransmissions") is not None:
        m["retrans"] = run.info["retransmissions"]

    # E5: integrity
    fails = sum(len(run.of(h, "piece_hash_fail")) for h in run.roles)
    m["hash_fails"] = fails
    m["refetched"] = fails                    # every failed piece is fetched again
    m["bans"] = sum(len(run.of(h, "peer_banned")) for h in run.roles)

    # OBJ-4: protocol overhead over all peers' sent bytes (last `bytes` event of each node)
    tot = pay = 0
    for h, r in run.roles.items():
        if r in ("http_server", "http_client"):
            continue
        b = run.of(h, "bytes")
        if b:
            tot += b[-1].get("sent_total", 0)
            pay += b[-1].get("sent_payload", 0)
    if tot:
        m["overhead"] = (tot - pay) / tot
    return m


def load_all(results):
    runs = []
    for p in sorted(glob.glob(os.path.join(results, "*", "*", "run*", "run.json"))):
        try:
            r = Run(os.path.dirname(p))
        except (OSError, ValueError, KeyError) as e:
            print(f"skip {p}: {e}", file=sys.stderr)
            continue
        r.m = metrics(r)
        runs.append(r)
    return runs


def aggregate(runs):
    """(exp, variant) -> {metric: (mean, sd, n)}, plus status counts."""
    groups = {}
    for r in runs:
        groups.setdefault((r.info["exp"], r.info["variant"]), []).append(r)
    agg = {}
    for key, rs in groups.items():
        keys = sorted({k for r in rs for k in r.m})
        a = {}
        for k in keys:
            xs = [r.m[k] for r in rs if r.m.get(k) is not None]
            if xs:
                a[k] = (statistics.mean(xs), statistics.stdev(xs) if len(xs) > 1 else 0.0, len(xs))
        status = {}
        for r in rs:
            status[r.info.get("status")] = status.get(r.info.get("status"), 0) + 1
        agg[key] = {"metrics": a, "runs": len(rs), "status": status}
    return agg


# ====================================================================== output

def fmt(v, k):
    if v is None:
        return "-"
    mu, sd, _ = v
    if k in ("hash_ok",) or k.startswith("share_") or k in ("overhead", "union_at_kill"):
        return f"{mu * 100:.1f} %" + (f" ± {sd * 100:.1f}" if sd else "")
    if k in ("finished", "reassigned", "hash_fails", "refetched", "bans", "retrans"):
        return f"{mu:.1f}" + (f" ± {sd:.1f}" if sd else "")
    return f"{mu:.2f}" + (f" ± {sd:.2f}" if sd else "")


UNITS = {"t_last": "s", "t_mean": "s", "detect": "s", "detect_min": "s", "recover": "s",
         "throughput": "MB/s"}


def variant_key(v):
    digits = "".join(ch if ch.isdigit() else " " for ch in v).split()
    return (v.rstrip("0123456789"), [int(d) for d in digits])


def write_summary(agg, results):
    lines = ["# Experiment results", "",
             "Mean ± standard deviation over the runs of each variant. "
             "Times are in seconds from the moment the downloaders were started.", ""]
    exps = sorted({e for e, _ in agg}, key=lambda e: (e == "WS", e))
    for exp in exps:
        variants = sorted((v for e, v in agg if e == exp), key=variant_key)
        cols = [c for c in TABLE_COLS.get(exp, ["t_last", "finished", "hash_ok"])
                if any(c in agg[(exp, v)]["metrics"] for v in variants)]
        lines += [f"## {EXP_TITLES.get(exp, exp)}", ""]
        head = ["variant", "runs"] + [c + (f" ({UNITS[c]})" if c in UNITS else "") for c in cols]
        lines.append("| " + " | ".join(head) + " |")
        lines.append("|" + "---|" * len(head))
        for v in variants:
            g = agg[(exp, v)]
            st = ", ".join(f"{k} {n}" for k, n in g["status"].items() if k != "complete")
            row = [v, f"{g['runs']}" + (f" ({st})" if st else "")]
            row += [fmt(g["metrics"].get(c), c) for c in cols]
            lines.append("| " + " | ".join(row) + " |")
        lines.append("")
    path = os.path.join(results, "summary.md")
    with open(path, "w", encoding="utf-8") as f:
        f.write("\n".join(lines))
    return path


def write_csv(runs, results):
    path = os.path.join(results, "runs.csv")
    keys = sorted({k for r in runs for k in r.m})
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["exp", "variant", "run", "status"] + keys)
        for r in runs:
            w.writerow([r.info["exp"], r.info["variant"], r.info["run"], r.info.get("status")]
                       + ["" if r.m.get(k) is None else round(r.m[k], 4) for k in keys])
    return path


# ====================================================================== graphs

def _style(ax, xlabel, ylabel, title):
    ax.set_title(title, loc="left", fontsize=11, color=INK)
    ax.set_xlabel(xlabel, color=INK2)
    ax.set_ylabel(ylabel, color=INK2)
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    for s in ("left", "bottom"):
        ax.spines[s].set_color("#bdbdbd")
    ax.tick_params(colors=INK2)
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)


def _series(agg, exp, prefix, metric):
    pts = []
    for (e, v), g in agg.items():
        if e == exp and v.startswith(prefix) and v[len(prefix):].isdigit() and metric in g["metrics"]:
            mu, sd, _ = g["metrics"][metric]
            pts.append((int(v[len(prefix):]), mu, sd))
    return sorted(pts)


def _line(ax, pts, color, label):
    xs, ys, sds = zip(*pts)
    ax.errorbar(xs, ys, yerr=sds, color=color, linewidth=2, marker="o", markersize=6,
                capsize=3, markeredgecolor="white", markeredgewidth=1.5, label=label)
    ax.annotate(label, (xs[-1], ys[-1]), xytext=(6, 0), textcoords="offset points",
                va="center", color=INK, fontsize=9)


def _bars(ax, labels, vals, sds, color=C1):
    xs = range(len(labels))
    ax.bar(xs, vals, yerr=sds, color=color, width=0.6, capsize=3, edgecolor="white",
           linewidth=2, error_kw={"ecolor": INK2, "elinewidth": 1})
    ax.set_xticks(list(xs))
    ax.set_xticklabels(labels)
    for x, v in zip(xs, vals):
        ax.annotate(f"{v:.2f}" if v >= 0.01 else f"{v * 1000:.1f} ms", (x, v), xytext=(0, 4), textcoords="offset points",
                    ha="center", fontsize=8, color=INK)


def plots(agg, runs, results):
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("matplotlib not installed: no graphs (pip install matplotlib)")
        return []
    figs = os.path.join(results, "figs")
    os.makedirs(figs, exist_ok=True)
    made = []

    def save(fig, name):
        p = os.path.join(figs, name)
        fig.tight_layout()
        fig.savefig(p, dpi=150)
        plt.close(fig)
        made.append(p)

    # OBJ-1: HTTP baseline vs swarm
    http, swarm = _series(agg, "E0", "n", "t_last"), _series(agg, "E2", "n", "t_last")
    if http or swarm:
        fig, ax = plt.subplots(figsize=(6.4, 4))
        if http:
            _line(ax, http, C2, "HTTP (E0)")
        if swarm:
            _line(ax, swarm, C1, "P2P swarm (E2)")
        _style(ax, "number of downloaders", "time until the last one completes (s)",
               "Completion time vs number of downloaders")
        ax.set_ylim(bottom=0)
        ax.legend(frameon=False, loc="upper left")
        ax.margins(x=0.15)
        save(fig, "scaling_E0_E2.png")

    # E1: one vs several sources
    e1 = _series(agg, "E1", "src", "t_last")
    if e1:
        fig, ax = plt.subplots(figsize=(5, 3.6))
        _bars(ax, [str(x) for x, _, _ in e1], [y for _, y, _ in e1], [s for _, _, s in e1])
        _style(ax, "complete peers serving the leecher", "completion time (s)",
               "E1: download time vs number of sources")
        save(fig, "E1_sources.png")

    # E3: detection time per failure type, and completion vs no failure
    cases = [("E3a", "crash", "crash\n(kill -9)"), ("E3b", "stop", "frozen\n(SIGSTOP)"),
             ("E3b", "link", "link\ncut"), ("E3c", "seeder_crash", "seeder\ncrash")]
    det = [(lab, agg[(e, v)]["metrics"]["detect"]) for e, v, lab in cases
           if (e, v) in agg and "detect" in agg[(e, v)]["metrics"]]
    if det:
        fig, ax = plt.subplots(figsize=(5.6, 3.8))
        _bars(ax, [d[0] for d in det], [d[1][0] for d in det], [d[1][1] for d in det])
        ax.axhline(PEER_TIMEOUT, color=INK2, linewidth=1, linestyle="--")
        ax.annotate(f"PEER_TIMEOUT {PEER_TIMEOUT} s", (-0.4, PEER_TIMEOUT),
                    xytext=(0, 4), textcoords="offset points", ha="left", fontsize=8, color=INK2)
        ax.set_ylim(0, max(PEER_TIMEOUT, max(d[1][0] + d[1][1] for d in det)) * 1.2)
        _style(ax, "", "detection time (s)", "E3: time to detect a failed peer")
        save(fig, "E3_detection.png")
    comp = [("E3a", "nofail", "no\nfailure")] + cases
    comp = [(lab, agg[(e, v)]["metrics"]["t_last"]) for e, v, lab in comp
            if (e, v) in agg and "t_last" in agg[(e, v)]["metrics"]]
    if comp:
        fig, ax = plt.subplots(figsize=(6, 3.8))
        _bars(ax, [c[0] for c in comp], [c[1][0] for c in comp], [c[1][1] for c in comp])
        _style(ax, "", "time until the last leecher completes (s)",
               "E3: completion time with and without a failure")
        save(fig, "E3_completion.png")

    # E4: completion vs delay, one line per loss rate
    e4 = {}
    for (e, v), g in agg.items():
        if e == "E4" and "t_last" in g["metrics"]:
            loss, delay = v.replace("loss", "").split("_delay")
            e4.setdefault(int(loss), []).append((int(delay), *g["metrics"]["t_last"][:2]))
    if e4:
        fig, ax = plt.subplots(figsize=(6.4, 4))
        for (loss, pts), c in zip(sorted(e4.items()), (C1, C2, C3)):
            _line(ax, sorted(pts), c, f"loss {loss} %")
        _style(ax, "netem delay per link direction (ms)", "time until the last leecher completes (s)",
               "E4: completion time under loss and delay")
        ax.set_ylim(bottom=0)
        ax.legend(frameon=False, loc="upper left")
        ax.margins(x=0.15)
        save(fig, "E4_loss_delay.png")

    # E6: share of the file the leechers hold together, over time (first run of each policy)
    e6 = {}
    for r in runs:
        if r.info["exp"] == "E6" and r.info["variant"] not in e6:
            e6[r.info["variant"]] = r
    if e6:
        fig, ax = plt.subplots(figsize=(6.4, 4))
        for (pol, r), c in zip(sorted(e6.items()), (C1, C2)):
            t0 = r.first("run_start")["wall"]
            n = r.info["num_pieces"]
            ver = sorted((e["wall"] - t0, e["piece"]) for h in r.downloaders
                         for e in r.of(h, "piece_verified"))
            held, xs, ys = set(), [0.0], [0.0]
            for t, piece in ver:
                if piece not in held:
                    held.add(piece)
                    xs.append(t)
                    ys.append(100 * len(held) / n)
            end = max((e["wall"] - t0 for e in r.runner if e.get("event") == "run_end"), default=xs[-1])
            xs.append(end)
            ys.append(ys[-1])
            ax.step(xs, ys, where="post", color=c, linewidth=2, label=pol)
            ax.annotate(f"{pol} {ys[-1]:.0f} %", (xs[-1], ys[-1]), xytext=(-4, 6),
                        textcoords="offset points", ha="right", fontsize=9, color=INK)
            kill = r.first("kill")
            if kill:
                ax.axvline(kill["wall"] - t0, color=c, linewidth=1, linestyle=":")
        _style(ax, "time since start (s)", "% of the file held by the leechers together",
               "E6: rarest-first vs sequential (dotted: seeder leaves)")
        ax.set_ylim(0, 105)
        save(fig, "E6_policy.png")
    return made


def main(argv=None):
    ap = argparse.ArgumentParser(description="Summarise experiment results")
    ap.add_argument("--results", default=os.path.join(ROOT, "results"))
    ap.add_argument("--no-plots", action="store_true")
    args = ap.parse_args(argv)
    runs = load_all(args.results)
    if not runs:
        print(f"no runs found under {args.results}", file=sys.stderr)
        return 1
    agg = aggregate(runs)
    print("wrote", write_summary(agg, args.results))
    print("wrote", write_csv(runs, args.results))
    if not args.no_plots:
        for p in plots(agg, runs, args.results):
            print("wrote", p)
    return 0


if __name__ == "__main__":
    sys.exit(main())
