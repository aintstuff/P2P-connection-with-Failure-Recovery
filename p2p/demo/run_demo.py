"""Self-running demo for the video: runs DEMO_SCRIPT.md scenes 2-6 in one terminal.

    cd ~/cnp/p2p
    sudo python3 demo/run_demo.py            (Enter = next scene, Ctrl+C = stop and clean up)

In a second terminal, show every peer's progress:

    python3 demo/progress.py /tmp/demo_logs

The upload limit is lowered (default 3.2 Mbit/s per peer) so the download lasts a few
minutes and the crash and freeze scenes always happen mid-download.
"""

import argparse
import glob
import json
import os
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
P2P = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(P2P, "bench"))

FILE, META = "/tmp/demo.bin", "/tmp/demo.meta"
LOGS, DL = "/tmp/demo_logs", "/tmp/dl"
LEECHERS = ("h2", "h3", "h4", "h5")
PEER_PAT = "peer.py (seed|leech) --meta /tmp/demo.meta"

B, DIM, CYAN, GREEN, YEL, RED, RST = ("\033[1m", "\033[2m", "\033[36m", "\033[32m",
                                      "\033[33m", "\033[31m", "\033[0m")


# ---------------------------------------------------------------- screen helpers
def banner(num, title, caption=""):
    line = "=" * 72
    print(f"\n{CYAN}{line}\n{B}  {num}. {title}{RST}{CYAN}\n{line}{RST}")
    if caption:
        print(f"{DIM}  {caption}{RST}")
    print()


def pause(what):
    try:
        input(f"\n{DIM}  [Enter] {what} ...{RST}")
    except EOFError:
        pass


def say(text, color=""):
    print(f"{color}{text}{RST}", flush=True)


def show(prompt, cmd):
    say(f"{B}{GREEN}{prompt}{RST} {cmd}")
    time.sleep(0.4)


def sh(cmd):
    """Show a shell command, run it, print its output."""
    show("$", cmd)
    out = subprocess.run(["bash", "-c", cmd], capture_output=True, text=True).stdout
    if out.strip():
        print(out.rstrip())
    return out


# ---------------------------------------------------------------- log helpers
def node_of(host):
    files = glob.glob(os.path.join(LOGS, host, "*.jsonl"))
    return os.path.basename(files[0])[:-6] if files else None


def events(host, name):
    out = []
    for path in glob.glob(os.path.join(LOGS, host, "*.jsonl")):
        with open(path, encoding="utf-8") as f:
            for line in f:
                try:
                    ev = json.loads(line)
                except ValueError:
                    continue
                if ev.get("event") == name:
                    out.append(ev)
    return out


def have(host):
    p = events(host, "progress")
    return (p[-1]["have"], p[-1]["num_pieces"]) if p else (0, 0)


def hosts_by_node():
    return {node_of(h): h for h in ("h1",) + LEECHERS if node_of(h)}


def wait_until(cond, label, timeout=900):
    t0 = time.time()
    while time.time() - t0 < timeout:
        status = cond()
        if status is True:
            print()
            return True
        print(f"\r{DIM}  {label}: {status}{RST}\033[K", end="", flush=True)
        time.sleep(0.5)
    print()
    return False


# ---------------------------------------------------------------- scenes
def prepare():
    say(f"{DIM}preparing (old Mininet state, old logs, test file) ...{RST}")
    subprocess.run(["pkill", "-9", "-f", PEER_PAT], capture_output=True)
    subprocess.run(["pkill", "-9", "-f", "tracker.py --port 9000"], capture_output=True)
    subprocess.run(["mn", "-c"], capture_output=True)
    # root may not overwrite another user's file in /tmp (fs.protected_regular): unlink first
    if os.path.exists(META):
        os.remove(META)
    if not os.path.exists(FILE) or os.path.getsize(FILE) != 50 * 1024 * 1024:
        if os.path.exists(FILE):
            os.remove(FILE)
        with open(FILE, "wb") as f:
            f.write(os.urandom(50 * 1024 * 1024))
    subprocess.run([sys.executable, "chunker.py", "create", FILE, "--tracker", "10.0.0.100:9000",
                    "--out", META], check=True, capture_output=True)
    subprocess.run(["rm", "-rf", DL, LOGS])
    os.makedirs(LOGS)
    os.chmod(LOGS, 0o755)


def scene_network(build_net, rate):
    from mininet.log import setLogLevel
    banner(2, "Start the network",
           "Mininet: one switch, a tracker host (trk) and five peer hosts h1..h5")
    show("$", "sudo python3 bench/topo.py --hosts 5 --bw 100")
    setLogLevel("critical")           # hide tc's harmless 'quantum is big' warnings
    net = build_net(5, dict(bw=100))
    say("tracker trk = 10.0.0.100, peers h1..h5 = 10.0.0.1..5\n")
    setLogLevel("output")
    show("mininet>", "pingall")
    net.pingAll()
    setLogLevel("critical")
    print()
    cmd = "python3 tracker.py --port 9000 > /tmp/trk.log 2>&1 &"
    show("mininet>", "trk " + cmd)
    net["trk"].cmd(cmd)
    time.sleep(1)
    cmd = (f"python3 peer.py seed --meta {META} --file {FILE} --upload-limit {rate} "
           f"--log-dir {LOGS}/h1 > /dev/null 2>&1 &")
    show("mininet>", "h1 " + cmd)
    net["h1"].cmd(cmd)
    time.sleep(1)
    say(f"\n{YEL}h1 is the only seed. Every peer uploads at most "
        f"{rate * 8 / 1e6:g} Mbit/s.{RST}")
    return net


def scene_swarm(net, rate):
    banner(3, "Swarm download", "four leechers start at once and trade pieces with each other")
    for h in LEECHERS:
        cmd = (f"python3 peer.py leech --meta {META} --out {DL}/{h} --upload-limit {rate} "
               f"--log-dir {LOGS}/{h} > /dev/null 2>&1 &")
        show("mininet>", f"{h} " + cmd)
        net[h].cmd(cmd)
    say(f"\n{YEL}Progress of every peer: see the progress window.{RST}")


def scene_crash():
    banner(4, "Crash a peer (kill -9)", "the socket closes, so the others see a reset at once")

    def h2_ready():
        n, tot = have("h2")
        return True if tot and n >= tot * 0.3 else f"h2 has {n}/{tot or '?'} pieces, waiting for 30%"
    wait_until(h2_ready, "h2")
    n, tot = have("h2")
    say(f"h2 has {n}/{tot} pieces. Crashing it now.\n")
    h2 = node_of("h2")
    t_kill = time.time()
    sh('sudo pkill -9 -f "out /tmp/dl/[h]2"')
    time.sleep(1.5)
    sh("grep -h peer_dead /tmp/demo_logs/h3/*.jsonl | tail -2")
    print()
    for h in ("h3", "h4", "h5"):
        for ev in events(h, "peer_dead"):
            if ev.get("peer") == h2 and ev["wall"] >= t_kill - 0.5:
                say(f"  {B}{h}{RST}: peer h2 ({h2}) dead, reason={RED}{ev['reason']}{RST}, "
                    f"{ev['released']} pending requests released")
                break
    print()
    sh("grep -h request_reassigned /tmp/demo_logs/h3/*.jsonl | tail -3")


def scene_freeze():
    banner(5, "Silent failure (freeze with SIGSTOP)",
           "a frozen process keeps its socket open: only the heartbeat can detect it")
    h3 = node_of("h3")
    n, tot = have("h3")
    say(f"h3 has {n}/{tot} pieces. Freezing it now.\n")
    out = sh('sudo pkill -STOP -f "out /tmp/dl/[h]3"; date +%s.%N')
    t0 = float(out.split()[-1])
    show("$", "sleep 3")
    time.sleep(3)
    sh("grep -h '\"peer_dead\"' /tmp/demo_logs/h4/*.jsonl | tail -1")
    print()
    for h in ("h4", "h5"):
        for ev in events(h, "peer_dead"):
            if ev.get("peer") == h3 and ev["wall"] >= t0:
                say(f"  {B}{h}{RST}: peer h3 ({h3}) dead, reason={RED}{ev['reason']}{RST}, "
                    f"detected {B}{ev['wall'] - t0:.2f} s{RST} after the freeze")
                break
    say(f"\n{YEL}Keep-alive every 0.5 s, a peer silent for 1.5 s is declared dead.{RST}")


def scene_unfreeze():
    print()
    sh('sudo pkill -CONT -f "out /tmp/dl/[h]3"')
    say(f"{YEL}h3 runs again, reconnects and resumes its download.{RST}")


def scene_complete():
    banner(6, "Completion and integrity", "every surviving peer finishes; hashes must match")

    def all_done():
        left = [h for h in ("h3", "h4", "h5") if not events(h, "complete")]
        if not left:
            return True
        return "  ".join(f"{h} {have(h)[0]}/{have(h)[1]}" for h in left) + "  waiting to finish"
    wait_until(all_done, "download")
    sh(f"sha256sum {FILE} {DL}/h3/demo.bin {DL}/h4/demo.bin {DL}/h5/demo.bin")
    print()
    sh("grep -h '\"complete\"' /tmp/demo_logs/h*/*.jsonl")
    print()
    for h in ("h3", "h4", "h5"):
        for ev in events(h, "complete"):
            ok = f"{GREEN}hash OK{RST}" if ev.get("file_hash_ok") else f"{RED}HASH BAD{RST}"
            say(f"  {B}{h}{RST}: complete after {ev['elapsed']:.1f} s, {ok}")


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--rate", type=int, default=400000,
                    help="upload limit per peer in bytes/s (default 400000 = 3.2 Mbit/s)")
    args = ap.parse_args()
    if os.geteuid() != 0:
        print("run with sudo: sudo python3 demo/run_demo.py", file=sys.stderr)
        return 1
    os.chdir(P2P)
    from topo import build_net

    net = None
    try:
        prepare()
        print("\033[2J\033[H", end="")
        banner(1, "P2P file sharing with failure recovery",
               "tracker introduces peers; data moves peer to peer, 16 KiB blocks, "
               "SHA-256 per piece")
        pause("start the network")
        net = scene_network(build_net, args.rate)
        pause("start the four leechers")
        scene_swarm(net, args.rate)
        pause("crash h2")
        scene_crash()
        pause("freeze h3")
        scene_freeze()
        pause("unfreeze h3")
        scene_unfreeze()
        pause("wait for completion and check hashes")
        scene_complete()
        banner(7, "Results and Wireshark", "switch to the slides")
        pause("stop the network and clean up")
    except KeyboardInterrupt:
        print("\nstopping ...")
    finally:
        subprocess.run(["pkill", "-CONT", "-f", PEER_PAT], capture_output=True)
        subprocess.run(["pkill", "-9", "-f", PEER_PAT], capture_output=True)
        subprocess.run(["pkill", "-9", "-f", "tracker.py --port 9000"], capture_output=True)
        if net is not None:
            net.stop()
        subprocess.run(["mn", "-c"], capture_output=True)
        say(f"\n{DIM}network stopped, cleaned up{RST}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
