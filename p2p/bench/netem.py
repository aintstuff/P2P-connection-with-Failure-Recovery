"""Network conditions for the experiments: bandwidth, delay, loss and link cuts.

Two ways to use it:

1. From Python with a Mininet network (used by run_experiments.py and topo.py):
       link_params(bw=100, delay="50ms", loss=1)  -> kwargs for TCLink
       set_link(net, "h2", delay="100ms", loss=5)  -> change a running link
       link_down(net, "h2") / link_up(net, "h2")   -> cut or restore a host's link
       tcp_retransmissions(host)                   -> TCP RetransSegs counter of a host

2. From the shell with plain tc netem on any interface (no Mininet needed, e.g. two VMs):
       sudo python3 bench/netem.py set eth0 --delay 50ms --loss 1 --rate 10mbit
       sudo python3 bench/netem.py cut eth0        # loss 100%: a silent failure
       sudo python3 bench/netem.py show eth0
       sudo python3 bench/netem.py clear eth0

Do not put netem on `lo` for the experiments: every peer shares it, so it slows
all peers equally (SPEC section 10). Use Mininet links instead.
"""

import argparse
import subprocess
import sys

SWITCH = "s1"


# ------------------------------------------------------------------ Mininet helpers

def link_params(bw=None, delay=None, loss=None, jitter=None, max_queue_size=None) -> dict:
    """Keyword arguments for mininet.link.TCLink. None or 0 values are left out."""
    p = {}
    if bw:
        p["bw"] = float(bw)               # Mbit/s
    if delay and str(delay) not in ("0", "0ms"):
        p["delay"] = str(delay) if not isinstance(delay, (int, float)) else f"{delay}ms"
    if jitter:
        p["jitter"] = str(jitter)
    if loss:
        p["loss"] = float(loss)           # percent
    if max_queue_size:
        p["max_queue_size"] = int(max_queue_size)
    return p


def _link(net, host_name):
    host, sw = net.get(host_name), net.get(SWITCH)
    links = net.linksBetween(host, sw)
    if not links:
        raise ValueError(f"no link between {host_name} and {SWITCH}")
    return links[0]


def set_link(net, host_name, **params):
    """Change bandwidth/delay/loss on a running host link (both ends)."""
    link = _link(net, host_name)
    p = link_params(**params)
    for intf in (link.intf1, link.intf2):
        intf.config(**p)


def link_down(net, host_name):
    """Cut a host's link (silent failure: no FIN or RST reaches the other peers)."""
    net.configLinkStatus(host_name, SWITCH, "down")


def link_up(net, host_name):
    net.configLinkStatus(host_name, SWITCH, "up")


def tcp_retransmissions(host) -> int:
    """TcpRetransSegs of a Mininet host's network namespace (from /proc/net/snmp)."""
    return parse_retrans(host.cmd("cat /proc/net/snmp"))


def parse_retrans(snmp_text: str) -> int:
    lines = [ln.split() for ln in snmp_text.splitlines() if ln.startswith("Tcp:")]
    if len(lines) < 2:
        return 0
    header, values = lines[0], lines[1]
    try:
        return int(values[header.index("RetransSegs")])
    except (ValueError, IndexError):
        return 0


# ------------------------------------------------------------------ plain tc (shell)

def _tc(*args, check=True):
    cmd = ["tc", *args]
    print("+", " ".join(cmd))
    return subprocess.run(cmd, check=check, text=True, capture_output=not check)


def netem_args(delay=None, jitter=None, loss=None, rate=None):
    a = []
    if delay:
        a += ["delay", delay] + ([jitter] if jitter else [])
    if loss is not None:
        a += ["loss", f"{loss}%"]
    if rate:
        a += ["rate", rate]
    return a


def main(argv=None):
    ap = argparse.ArgumentParser(description="tc netem wrapper")
    sub = ap.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("set", help="replace the root qdisc with netem")
    s.add_argument("dev")
    s.add_argument("--delay", help="e.g. 50ms")
    s.add_argument("--jitter", help="e.g. 5ms (needs --delay)")
    s.add_argument("--loss", type=float, help="percent")
    s.add_argument("--rate", help="e.g. 10mbit")
    for name, text in (("cut", "drop every packet (loss 100%%)"), ("clear", "remove netem"),
                       ("show", "show the qdisc")):
        sub.add_parser(name, help=text).add_argument("dev")
    args = ap.parse_args(argv)

    try:
        if args.cmd == "set":
            extra = netem_args(args.delay, args.jitter, args.loss, args.rate)
            if not extra:
                ap.error("give at least one of --delay, --loss, --rate")
            _tc("qdisc", "replace", "dev", args.dev, "root", "netem", *extra)
        elif args.cmd == "cut":
            _tc("qdisc", "replace", "dev", args.dev, "root", "netem", "loss", "100%")
        elif args.cmd == "clear":
            r = _tc("qdisc", "del", "dev", args.dev, "root", check=False)
            if r.returncode != 0 and "No such file" not in (r.stderr or "") \
                    and "Cannot delete qdisc with handle of zero" not in (r.stderr or ""):
                print(r.stderr, file=sys.stderr)
                return r.returncode
        _tc("qdisc", "show", "dev", args.dev)
    except FileNotFoundError:
        print("error: tc not found (install iproute2)", file=sys.stderr)
        return 1
    except subprocess.CalledProcessError as e:
        print(f"error: tc failed ({e.returncode}); run with sudo?", file=sys.stderr)
        return e.returncode
    return 0


if __name__ == "__main__":
    sys.exit(main())
