"""Mininet topology for the experiments (SPEC sections 9 and 10).

One switch, one tracker host and N peer hosts in a star:

    trk (10.0.0.100) --+
    h1  (10.0.0.1)   --+-- s1
    ...                |
    hN  (10.0.0.N)   --+

Every peer link can have its own bandwidth, delay and loss (TCLink, which uses
tc htb + netem). The tracker link is never shaped.

Note on delay and loss: they are set on both ends of a host's link, so they apply
once in each direction on that link. A packet from h1 to h2 crosses two links, so
with delay D on every link the one-way delay is 2*D and the RTT is 4*D.

Open a Mininet CLI with this topology (for manual tests or the demo):

    sudo python3 bench/topo.py --hosts 5
    sudo python3 bench/topo.py --hosts 5 --bw 100 --delay 50ms --loss 1

Then, for example:  trk python3 tracker.py &   h1 python3 peer.py seed ... &
Run it from the p2p/ directory so the relative paths work.
"""

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from netem import link_params  # noqa: E402

TRACKER_HOST = "trk"
TRACKER_IP = "10.0.0.100"
SWITCH = "s1"


def host_name(i: int) -> str:
    return f"h{i}"


def host_ip(i: int) -> str:
    return f"10.0.0.{i}"


def build_net(n_hosts: int, link: dict = None, per_host: dict = None, start: bool = True,
              switch: str = "ovs"):
    """Create (and start) the star network.

    link:     defaults for every peer link, e.g. {"bw": 100, "delay": "50ms", "loss": 1}
    per_host: overrides by host name, e.g. {"h3": {"loss": 5}}
    switch:   "ovs" (Open vSwitch bridge, the Mininet default) or "lxbr" (Linux bridge,
              for machines without the openvswitch kernel module)
    """
    from mininet.link import TCLink
    from mininet.net import Mininet
    from mininet.node import OVSBridge
    from mininet.nodelib import LinuxBridge

    if not 1 <= n_hosts <= 99:
        raise ValueError("n_hosts must be 1..99")
    if switch not in ("ovs", "lxbr"):
        raise ValueError("switch must be ovs or lxbr")
    net = Mininet(switch=OVSBridge if switch == "ovs" else LinuxBridge, link=TCLink,
                  controller=None, autoSetMacs=True, autoStaticArp=True, waitConnected=False)
    s1 = net.addSwitch(SWITCH)
    trk = net.addHost(TRACKER_HOST, ip=TRACKER_IP + "/24")
    net.addLink(trk, s1)
    for i in range(1, n_hosts + 1):
        name = host_name(i)
        h = net.addHost(name, ip=host_ip(i) + "/24")
        opts = dict(link or {})
        opts.update((per_host or {}).get(name, {}))
        net.addLink(h, s1, **link_params(**opts))
    if start:
        net.start()
    return net


def main(argv=None):
    ap = argparse.ArgumentParser(description="Start the experiment topology and open the Mininet CLI")
    ap.add_argument("--hosts", type=int, default=5, help="number of peer hosts h1..hN")
    ap.add_argument("--bw", type=float, default=None, help="link bandwidth in Mbit/s (default: unlimited)")
    ap.add_argument("--delay", default=None, help="netem delay per link direction, e.g. 50ms")
    ap.add_argument("--loss", type=float, default=None, help="netem loss %% per link direction")
    ap.add_argument("--switch", choices=("ovs", "lxbr"), default="ovs",
                    help="lxbr if Open vSwitch does not work (pingall fails)")
    args = ap.parse_args(argv)
    if os.geteuid() != 0:
        print("Mininet needs root: run with sudo", file=sys.stderr)
        return 1

    from mininet.cli import CLI
    from mininet.log import setLogLevel

    setLogLevel("info")
    net = build_net(args.hosts, dict(bw=args.bw, delay=args.delay, loss=args.loss),
                    switch=args.switch)
    print(f"\ntracker host {TRACKER_HOST} = {TRACKER_IP}, peers h1..h{args.hosts} = 10.0.0.1..{args.hosts}")
    print("try: pingall | h1 ping -c3 h2 | trk python3 tracker.py &")
    try:
        CLI(net)
    finally:
        net.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
