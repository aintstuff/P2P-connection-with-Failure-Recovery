"""Run the evaluation scenarios of SPEC section 9 and collect their logs.

On the Ubuntu VM, from the p2p/ directory (Mininet needs root):

    sudo python3 bench/run_experiments.py --list
    sudo python3 bench/run_experiments.py --exp E0 E1 E2          # 5 runs each, 50 MB file
    sudo python3 bench/run_experiments.py --exp E3 --runs 5        # E3a, E3b and E3c
    sudo python3 bench/run_experiments.py --exp E4 --variant loss5 # only the loss 5% variants
    sudo python3 bench/run_experiments.py --exp WS                 # Wireshark capture (3 peers)
    python3 bench/analyze.py                                       # tables and graphs

Quick check on localhost without Mininet or root (no link shaping, no link cuts):

    python3 bench/run_experiments.py --backend local --exp E2 E3 --runs 1 --size-mb 10

Each run goes to results/<exp>/<variant>/run<k>/:
    run.json         scenario, host roles, outcome, TCP retransmissions
    runner.jsonl     run_start and kill events (SPEC section 6)
    logs/<host>/     the JSONL log and stdout of the process on that host
    capture_*.pcap   only for the WS scenario
A run whose run.json exists is skipped, so an interrupted batch can be restarted
with the same command. Use --force to redo it.

Host layout: the tracker runs on `trk`; peers on h1..hN in this order: seeders,
corrupt seeders, leechers. For E0, h1 is the HTTP server and the rest are clients.
"""

import argparse
import glob
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import time
from dataclasses import asdict, dataclass, field
from typing import Optional

BENCH = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(BENCH)
sys.path.insert(0, ROOT)
sys.path.insert(0, BENCH)

from common.eventlog import EventLog  # noqa: E402

import netem  # noqa: E402
import topo   # noqa: E402

PY = sys.executable
TRACKER_PORT = 9000
PEER_PORT = 7001
HTTP_PORT = 8000
POLL = 0.2


# ====================================================================== scenarios

@dataclass
class Failure:
    target: str     # "leecher" (the first leecher) or "seeder" (h1)
    method: str     # "kill9" (crash), "stop" (SIGSTOP, silent) or "link" (link down, silent)
    when: str       # "progress": victim holds `at` of the pieces
                    # "union":    the leechers together hold `at` of the pieces
                    # "leechers_avg": the leechers hold `at` of the pieces on average
                    # "seeder_sent": the seeder has uploaded `at` x file size
    at: float

    @property
    def mode(self) -> str:
        return "crash" if self.method == "kill9" else "silent"


@dataclass
class Scenario:
    exp: str
    variant: str
    seeders: int = 1
    corrupt_seeders: int = 0
    leechers: int = 0
    http_clients: int = 0
    policy: str = "rarest"
    corrupt_rate: float = 0.1
    link: dict = field(default_factory=dict)
    failure: Optional[Failure] = None
    allow_incomplete: bool = False   # end the run when progress stalls (E6)
    mininet_only: bool = False
    pcap: bool = False
    size_mb: Optional[float] = None  # overrides --size-mb
    runs: Optional[int] = None       # overrides --runs

    @property
    def is_http(self) -> bool:
        return self.http_clients > 0

    @property
    def n_hosts(self) -> int:
        if self.is_http:
            return 1 + self.http_clients
        return self.seeders + self.corrupt_seeders + self.leechers

    def roles(self) -> dict:
        """host name -> role"""
        r = {}
        if self.is_http:
            r[topo.host_name(1)] = "http_server"
            for i in range(self.http_clients):
                r[topo.host_name(2 + i)] = "http_client"
            return r
        i = 1
        for role, n in (("seeder", self.seeders), ("corrupt_seeder", self.corrupt_seeders),
                        ("leecher", self.leechers)):
            for _ in range(n):
                r[topo.host_name(i)] = role
                i += 1
        return r

    def victim(self) -> Optional[str]:
        if not self.failure:
            return None
        want = "leecher" if self.failure.target == "leecher" else "seeder"
        return next(h for h, role in self.roles().items() if role == want)


def scenarios() -> list:
    s = []
    # E0 baseline: one HTTP server, N clients at once
    for n in (1, 3, 5):
        s.append(Scenario("E0", f"n{n}", http_clients=n))
    # E1 one vs several sources: 1 leecher, K complete peers
    for k in (1, 2, 4):
        s.append(Scenario("E1", f"src{k}", seeders=k, leechers=1))
    # E2 swarm scaling: 1 seeder + N leechers
    for n in (2, 4, 6, 8):
        s.append(Scenario("E2", f"n{n}", leechers=n))
    # E3a crash of a serving leecher at 50 %, plus a no-failure control
    s.append(Scenario("E3a", "nofail", leechers=4))
    s.append(Scenario("E3a", "crash", leechers=4,
                      failure=Failure("leecher", "kill9", "progress", 0.5)))
    # E3b silent failure: frozen process, and cut link
    s.append(Scenario("E3b", "stop", leechers=4,
                      failure=Failure("leecher", "stop", "progress", 0.5)))
    s.append(Scenario("E3b", "link", leechers=4, mininet_only=True,
                      failure=Failure("leecher", "link", "progress", 0.5)))
    # E3c the seeder dies once every piece exists among the leechers
    s.append(Scenario("E3c", "seeder_crash", leechers=4,
                      failure=Failure("seeder", "kill9", "union", 1.0)))
    # E4 loss and latency on every peer link
    for loss in (0, 1, 5):
        for delay in (0, 50, 100):
            s.append(Scenario("E4", f"loss{loss}_delay{delay}", leechers=4, mininet_only=True,
                              link={"loss": loss, "delay": f"{delay}ms"}))
    # E5 integrity: one of two seeders corrupts 10 % of the blocks it sends
    s.append(Scenario("E5", "corrupt10", seeders=1, corrupt_seeders=1, leechers=3, corrupt_rate=0.1))
    # E6 policy: the seeder leaves after uploading one file's worth of data. Rarest-first
    # spreads that upload over different pieces; sequential sends the same first pieces to
    # every leecher, so much more of the file is lost with the seeder. (Leaving at 60 %
    # upload caps both policies at 60 % coverage, so it cannot show a difference.)
    for pol in ("rarest", "sequential"):
        s.append(Scenario("E6", pol, leechers=4, policy=pol, allow_incomplete=True,
                          failure=Failure("seeder", "kill9", "seeder_sent", 1.0)))
    # Wireshark capture of a 3-peer transfer (protocol evidence), small file
    s.append(Scenario("WS", "capture", leechers=2, mininet_only=True, pcap=True, size_mb=4, runs=1))
    return s


def select(all_sc, exps, variant):
    out = []
    for sc in all_sc:
        if exps and not any(sc.exp == e or (len(e) == 2 and sc.exp.startswith(e)) for e in exps):
            continue
        if variant and variant not in sc.variant:
            continue
        out.append(sc)
    return out


# ====================================================================== backends

class Unsupported(Exception):
    pass


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class LocalBackend:
    """Every 'host' is a process on 127.0.0.1 with its own port. For dry runs only."""
    name = "local"

    def __init__(self):
        self.tracker_port = free_port()
        self.tracker_ip = "127.0.0.1"
        self.ports = {}

    def start(self, sc: Scenario):
        if sc.link and any(sc.link.values()):
            raise Unsupported("link shaping needs Mininet")
        self.ports = {h: free_port() for h in sc.roles()}

    def ip(self, host):
        return "127.0.0.1"

    def port(self, host):
        return self.ports[host]

    def popen(self, host, cmd, out):
        return subprocess.Popen(cmd, cwd=ROOT, stdout=out, stderr=subprocess.STDOUT,
                                start_new_session=True)

    def wait_listen(self, host, port, timeout=10.0):
        end = time.time() + timeout
        while time.time() < end:
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                    return True
            except OSError:
                time.sleep(0.1)
        return False

    def link_down(self, host):
        raise Unsupported("link cuts need Mininet")

    def retransmissions(self, hosts):
        return None

    def pcap_start(self, host, path):
        raise Unsupported("captures need Mininet (or run Wireshark on lo yourself)")

    def stop(self):
        pass


class MininetBackend:
    name = "mininet"

    def __init__(self, bw, switch="ovs"):
        if os.geteuid() != 0:
            raise SystemExit("Mininet needs root: run with sudo (or use --backend local)")
        try:
            from mininet.log import setLogLevel
        except ImportError:
            raise SystemExit("Mininet is not installed: sudo apt install mininet")
        setLogLevel("warning")
        self.bw = bw
        self.switch = switch
        self.tracker_ip = topo.TRACKER_IP
        self.tracker_port = TRACKER_PORT
        self.net = None

    def start(self, sc: Scenario):
        link = {"bw": self.bw}
        link.update(sc.link or {})
        self.net = topo.build_net(sc.n_hosts, link, switch=self.switch)
        if self.net.ping(self.net.hosts[:2], timeout=1) > 0:
            self.stop()
            raise RuntimeError("hosts cannot ping each other; try --switch lxbr "
                               "(and sudo mn -c to clean up)")
        if any(sc.link.get(k) not in (None, 0, "0ms") for k in ("delay", "loss")):
            qd = self.net.get(topo.host_name(1)).cmd(f"tc qdisc show dev {topo.host_name(1)}-eth0")
            if "netem" not in qd:
                self.stop()
                raise RuntimeError("netem is not active on the links (try: sudo modprobe sch_netem)")

    def ip(self, host):
        return self.tracker_ip if host == topo.TRACKER_HOST else topo.host_ip(int(host[1:]))

    def port(self, host):
        return PEER_PORT

    def popen(self, host, cmd, out):
        return self.net.get(host).popen(cmd, cwd=ROOT, stdout=out, stderr=subprocess.STDOUT)

    def wait_listen(self, host, port, timeout=10.0):
        h = self.net.get(host)
        end = time.time() + timeout
        while time.time() < end:
            if f":{port} " in h.cmd("ss -ltnH"):
                return True
            time.sleep(0.2)
        return False

    def link_down(self, host):
        netem.link_down(self.net, host)

    def retransmissions(self, hosts):
        return sum(netem.tcp_retransmissions(self.net.get(h)) for h in hosts)

    def pcap_start(self, host, path):
        return self.net.get(host).popen(["tcpdump", "-i", f"{host}-eth0", "-U", "-w", path, "tcp"],
                                        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    def stop(self):
        if self.net is not None:
            self.net.stop()
            self.net = None


# ====================================================================== log watching

class HostState:
    def __init__(self):
        self.node = None
        self.num_pieces = None
        self.have = set()
        self.have_count = 0
        self.sent_payload = 0
        self.complete = None
        self.started = False


class Watch:
    """Tails every logs/<host>/*.jsonl and keeps a small state per host."""

    def __init__(self, log_root, hosts):
        self.log_root = log_root
        self.st = {h: HostState() for h in hosts}
        self._pos = {}
        self._rest = {}
        self.last_piece_wall = time.time()

    def poll(self):
        for h, s in self.st.items():
            for path in glob.glob(os.path.join(self.log_root, h, "*.jsonl")):
                with open(path, encoding="utf-8") as f:
                    f.seek(self._pos.get(path, 0))
                    data = self._rest.get(path, "") + f.read()
                    self._pos[path] = f.tell()
                lines = data.split("\n")
                self._rest[path] = lines.pop()       # partial last line, if any
                for line in lines:
                    if line.strip():
                        try:
                            self._handle(s, json.loads(line))
                        except ValueError:
                            pass

    def _handle(self, s, ev):
        e = ev.get("event")
        if e == "start":
            s.started = True
            s.node = ev.get("node")
            s.num_pieces = ev.get("num_pieces")
            s.have_count = max(s.have_count, ev.get("have", 0) or 0)
        elif e == "piece_verified":
            s.have.add(ev["piece"])
            s.have_count = max(s.have_count, len(s.have))
            self.last_piece_wall = time.time()
        elif e == "progress":
            s.have_count = max(s.have_count, ev.get("have", 0))
        elif e == "bytes":
            s.sent_payload = ev.get("sent_payload", 0)
        elif e == "complete":
            s.complete = ev

    def union(self, hosts, num_pieces):
        u = set()
        for h in hosts:
            u |= self.st[h].have
        return len(u) / num_pieces


# ====================================================================== one run

class Runner:
    def __init__(self, args, backend):
        self.args = args
        self.be = backend
        self.data_dir = os.path.join(args.out, "data")

    # ------------------------------------------------------------ data file + manifest

    def data_file(self, size_mb):
        os.makedirs(self.data_dir, exist_ok=True)
        tag = f"{size_mb:g}MB"
        path = os.path.join(self.data_dir, f"file_{tag}.bin")
        size = int(size_mb * 1024 * 1024)
        if not os.path.isfile(path) or os.path.getsize(path) != size:
            print(f"  creating {path} ({size} bytes of random data)")
            with open(path + ".tmp", "wb") as f:
                left = size
                while left:
                    n = min(left, 1 << 20)
                    f.write(os.urandom(n))
                    left -= n
            os.replace(path + ".tmp", path)
        tracker = f"{self.be.tracker_ip}:{self.be.tracker_port}"
        meta = os.path.join(self.data_dir, f"file_{tag}.{tracker.replace(':', '_')}.meta")
        if not os.path.isfile(meta) or os.path.getmtime(meta) < os.path.getmtime(path):
            subprocess.check_call([PY, "chunker.py", "create", os.path.abspath(path), "--tracker",
                                   tracker, "--out", os.path.abspath(meta)],
                                  cwd=ROOT, stdout=subprocess.DEVNULL)
        with open(meta, encoding="utf-8") as f:
            m = json.load(f)
        return os.path.abspath(path), os.path.abspath(meta), m

    # ------------------------------------------------------------ processes

    def spawn(self, host, role, cmd, log_dir):
        os.makedirs(log_dir, exist_ok=True)
        out = open(os.path.join(log_dir, "stdout.txt"), "ab")
        p = self.be.popen(host, cmd, out)
        out.close()
        p.host, p.role, p.stopped = host, role, False
        self.procs.append(p)
        return p

    def peer_cmd(self, sc, host, role, meta, file_path, logs, dl):
        a = self.args
        cmd = [PY, "peer.py", "seed" if role.endswith("seeder") else "leech", "--meta", meta,
               "--port", str(self.be.port(host)), "--upload-limit", str(a.upload_limit),
               "--policy", sc.policy, "--log-dir", os.path.join(logs, host)]
        if role.endswith("seeder"):
            cmd += ["--file", file_path]
        else:
            cmd += ["--out", os.path.join(dl, host)]
        if role == "corrupt_seeder":
            cmd += ["--corrupt-rate", str(sc.corrupt_rate)]
        return cmd

    def stop_all(self):
        for p in self.procs:
            if p.poll() is None:
                try:
                    if p.stopped:
                        os.kill(p.pid, signal.SIGCONT)
                    os.kill(p.pid, signal.SIGINT)
                except OSError:
                    pass
        end = time.time() + 4.0
        for p in self.procs:
            try:
                p.wait(timeout=max(0.1, end - time.time()))
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()
        self.procs = []

    # ------------------------------------------------------------ run

    def run(self, sc: Scenario, k: int, run_dir: str) -> dict:
        a = self.args
        size_mb = sc.size_mb or a.size_mb
        if os.path.isdir(run_dir):
            shutil.rmtree(run_dir)
        os.makedirs(run_dir)
        logs = os.path.join(run_dir, "logs")
        dl = os.path.join(run_dir, "dl")
        roles = sc.roles()
        self.procs = []
        info = {"exp": sc.exp, "variant": sc.variant, "run": k, "backend": self.be.name,
                "scenario": asdict(sc), "roles": roles, "victim": sc.victim(),
                "size_mb": size_mb, "upload_limit": a.upload_limit, "link_bw": a.bw,
                "status": "error", "retransmissions": None}

        self.be.start(sc)
        runner = None
        try:
            file_path, meta, m = self.data_file(size_mb)
            info.update(file_len=m["length"], num_pieces=m["num_pieces"],
                        piece_length=m["piece_length"],
                        ips={h: self.be.ip(h) for h in roles})
            runner = EventLog("runner", run_dir)
            if sc.is_http:
                self._run_http(sc, roles, file_path, meta, logs, dl, runner, info)
            else:
                self._run_swarm(sc, roles, file_path, meta, m, logs, dl, runner, info)
        finally:
            self.stop_all()
            if runner:
                runner.event("run_end", status=info["status"])
                runner.close()
            self.be.stop()
            if not a.keep_files:
                shutil.rmtree(dl, ignore_errors=True)
            with open(os.path.join(run_dir, "run.json"), "w", encoding="utf-8") as f:
                json.dump(info, f, indent=1)
        return info

    def _run_http(self, sc, roles, file_path, meta, logs, dl, runner, info):
        a = self.args
        server = topo.host_name(1)
        port = HTTP_PORT if self.be.name == "mininet" else self.be.port(server)
        self.spawn(server, "http_server", [PY, "http_baseline.py", "serve", file_path, "--port",
                                            str(port), "--upload-limit", str(a.upload_limit)],
                   os.path.join(logs, server))
        if not self.be.wait_listen(server, port):
            raise RuntimeError("HTTP server did not start")
        url = f"http://{self.be.ip(server)}:{port}/{os.path.basename(file_path)}"
        clients = [h for h, r in roles.items() if r == "http_client"]
        hosts = list(roles)
        r0 = self.be.retransmissions(hosts)
        runner.event("run_start", hosts=roles)
        procs = [self.spawn(h, "http_client", [PY, "http_baseline.py", "fetch", url, "--out",
                                               os.path.join(dl, h), "--meta", meta, "--log-dir",
                                               os.path.join(logs, h)], os.path.join(logs, h))
                 for h in clients]
        t0 = time.time()
        while time.time() - t0 < a.timeout and any(p.poll() is None for p in procs):
            time.sleep(POLL)
        info["status"] = "complete" if all(p.poll() == 0 for p in procs) else (
            "timeout" if any(p.poll() is None for p in procs) else "failed")
        info["duration"] = round(time.time() - t0, 3)
        r1 = self.be.retransmissions(hosts)
        info["retransmissions"] = None if r0 is None else r1 - r0

    def _run_swarm(self, sc, roles, file_path, meta, m, logs, dl, runner, info):
        a = self.args
        n = m["num_pieces"]
        seeders = [h for h, r in roles.items() if r.endswith("seeder")]
        leechers = [h for h, r in roles.items() if r == "leecher"]
        watch = Watch(logs, list(roles))

        trk = topo.TRACKER_HOST
        self.spawn(trk, "tracker", [PY, "tracker.py", "--host", self.be.tracker_ip if
                                    self.be.name == "local" else "0.0.0.0",
                                    "--port", str(self.be.tracker_port)], os.path.join(logs, trk))
        if not self.be.wait_listen(trk, self.be.tracker_port):
            raise RuntimeError("tracker did not start")
        for h in seeders:
            self.spawn(h, roles[h], self.peer_cmd(sc, h, roles[h], meta, file_path, logs, dl),
                       os.path.join(logs, h))
        end = time.time() + 30
        while time.time() < end and not all(watch.st[h].started for h in seeders):
            time.sleep(POLL)
            watch.poll()
        if not all(watch.st[h].started for h in seeders):
            raise RuntimeError("seeders did not start (see logs/<host>/stdout.txt)")

        captures = []
        if sc.pcap:
            for h in leechers[:1]:     # a leecher talks to the seeder, the other peer and the tracker
                cap =os.path.join(os.path.dirname(os.path.abspath(logs)), f"capture_{h}.pcap")
                captures.append(self.be.pcap_start(h, cap))
            time.sleep(1.0)

        hosts = [trk] + list(roles)
        r0 = self.be.retransmissions(hosts)
        runner.event("run_start", hosts=roles)
        for h in leechers:
            self.spawn(h, "leecher", self.peer_cmd(sc, h, "leecher", meta, file_path, logs, dl),
                       os.path.join(logs, h))

        f = sc.failure
        victim = sc.victim()
        must_finish = [h for h in leechers if h != victim]   # a failed leecher never completes
        failed_at = None
        t0 = time.time()
        status = "timeout"
        while time.time() - t0 < a.timeout:
            time.sleep(POLL)
            watch.poll()
            if f and failed_at is None and self._triggered(f, watch, victim, leechers, n, m["length"]):
                failed_at = self._fail(f, victim, watch, runner, leechers, n)
            if all(watch.st[h].complete for h in must_finish):
                status = "complete"
                break
            if sc.allow_incomplete and failed_at is not None \
                    and time.time() - max(watch.last_piece_wall, failed_at) > a.stall:
                status = "stalled"
                break
        info["status"] = status
        info["duration"] = round(time.time() - t0, 3)
        info["completed"] = sorted(h for h in leechers if watch.st[h].complete)
        r1 = self.be.retransmissions(hosts)
        info["retransmissions"] = None if r0 is None else r1 - r0
        for c in captures:
            c.send_signal(signal.SIGINT)
            try:
                c.wait(timeout=3)
            except subprocess.TimeoutExpired:
                c.kill()

    @staticmethod
    def _triggered(f, watch, victim, leechers, n, length):
        if f.when == "progress":
            return watch.st[victim].have_count >= f.at * n
        if f.when == "union":
            return watch.union(leechers, n) >= f.at
        if f.when == "leechers_avg":
            return sum(watch.st[h].have_count for h in leechers) >= f.at * n * len(leechers)
        if f.when == "seeder_sent":
            return watch.st[victim].sent_payload >= f.at * length
        raise ValueError(f.when)

    def _fail(self, f, victim, watch, runner, leechers, n):
        p = next(p for p in self.procs if p.host == victim)
        runner.event("kill", target=victim, victim_node=watch.st[victim].node, mode=f.mode, method=f.method,
                     victim_have=watch.st[victim].have_count, num_pieces=n,
                     union=round(watch.union([h for h in leechers if h != victim], n), 4))
        if f.method == "kill9":
            os.kill(p.pid, signal.SIGKILL)
        elif f.method == "stop":
            os.kill(p.pid, signal.SIGSTOP)
            p.stopped = True
        elif f.method == "link":
            self.be.link_down(victim)
        print(f"    {f.method} {victim} ({watch.st[victim].node})")
        return time.time()


# ====================================================================== main

def main(argv=None):
    ap = argparse.ArgumentParser(description="Run the SPEC section 9 experiments",
                                 formatter_class=argparse.RawDescriptionHelpFormatter,
                                 epilog=__doc__.split("\n\n", 1)[1])
    ap.add_argument("--exp", nargs="*", default=[],
                    help="experiments, e.g. E0 E3a E4 (E3 = E3a+E3b+E3c); default: all but WS")
    ap.add_argument("--variant", help="only variants whose name contains this text")
    ap.add_argument("--runs", type=int, default=5)
    ap.add_argument("--size-mb", type=float, default=50)
    ap.add_argument("--upload-limit", type=int, default=1250000, help="bytes/s for every peer and the HTTP server")
    ap.add_argument("--bw", type=float, default=100, help="Mininet link bandwidth, Mbit/s")
    ap.add_argument("--backend", choices=("mininet", "local"), default="mininet")
    ap.add_argument("--switch", choices=("ovs", "lxbr"), default="ovs",
                    help="Mininet switch; lxbr if Open vSwitch does not forward")
    ap.add_argument("--out", default=os.path.join(ROOT, "results"))
    ap.add_argument("--timeout", type=float, default=600, help="seconds per run")
    ap.add_argument("--stall", type=float, default=20,
                    help="E6: end the run after this many seconds without a new piece")
    ap.add_argument("--keep-files", action="store_true", help="keep downloaded files")
    ap.add_argument("--force", action="store_true", help="redo runs that already have results")
    ap.add_argument("--list", action="store_true", help="list the scenarios and exit")
    args = ap.parse_args(argv)

    exps = args.exp or [e for e in ("E0", "E1", "E2", "E3", "E4", "E5", "E6")]
    todo = select(scenarios(), exps, args.variant)
    if args.list:
        for sc in todo:
            fl = f" fail={sc.failure.target}/{sc.failure.method}@{sc.failure.when}{sc.failure.at:g}" \
                if sc.failure else ""
            print(f"{sc.exp:4} {sc.variant:18} hosts={sc.n_hosts}{fl}"
                  f"{' link=' + json.dumps(sc.link) if sc.link else ''}"
                  f"{' (mininet only)' if sc.mininet_only else ''}")
        return 0
    if not todo:
        print("no scenario matches", file=sys.stderr)
        return 1

    args.out = os.path.abspath(args.out)
    backend = MininetBackend(args.bw, args.switch) if args.backend == "mininet" else LocalBackend()
    runner = Runner(args, backend)
    summary = []
    try:
        for sc in todo:
            if sc.mininet_only and backend.name != "mininet":
                print(f"skip {sc.exp}/{sc.variant}: needs Mininet")
                continue
            for k in range(1, (sc.runs or args.runs) + 1):
                run_dir = os.path.join(args.out, sc.exp, sc.variant, f"run{k}")
                done = os.path.join(run_dir, "run.json")
                if os.path.isfile(done) and not args.force:
                    with open(done, encoding="utf-8") as fh:
                        if json.load(fh).get("status") != "error":
                            print(f"{sc.exp}/{sc.variant} run {k}: already done")
                            continue
                print(f"{sc.exp}/{sc.variant} run {k}: {sc.n_hosts} hosts ...", flush=True)
                try:
                    info = runner.run(sc, k, run_dir)
                except Unsupported as e:
                    print(f"  skipped: {e}")
                    shutil.rmtree(run_dir, ignore_errors=True)
                    break
                except RuntimeError as e:
                    print(f"  ERROR: {e}")
                    continue
                print(f"  {info['status']} in {info.get('duration', 0):.1f} s"
                      + (f", retransmissions {info['retransmissions']}"
                         if info.get("retransmissions") is not None else ""))
                summary.append((sc.exp, sc.variant, k, info["status"]))
    except KeyboardInterrupt:
        print("\ninterrupted; stopping processes")
        if hasattr(runner, "procs"):
            runner.stop_all()
        backend.stop()
        return 130
    bad = [s for s in summary if s[3] not in ("complete", "stalled")]
    print(f"\n{len(summary)} runs, {len(bad)} not complete" + (": " + ", ".join(
        f"{e}/{v}#{k}={st}" for e, v, k, st in bad) if bad else ""))
    print(f"results in {args.out}; next: python3 bench/analyze.py --results {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
