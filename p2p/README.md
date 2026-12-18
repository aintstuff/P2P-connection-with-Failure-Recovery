# P2P File Transfer with Failure Recovery

BitTorrent-style swarm in pure Python 3.11+ (standard library only). Protocol and design: see [SPEC.md](SPEC.md), the single source of truth.

## Prerequisites and installation

| For | Needs |
|---|---|
| Running peers and tracker | Python 3.11 or newer, any OS. Standard library only: nothing to install. |
| Figures (`bench/analyze.py`) | `pip install -r requirements.txt` (matplotlib) or `sudo apt install python3-matplotlib` |
| Experiments and the demo | Linux (we used Ubuntu 26.04 in VirtualBox, 4 vCPU, 4 GB RAM) with Mininet and netem: `sudo apt install mininet openvswitch-switch tcpdump` then `sudo modprobe sch_netem` |
| Reading the capture | Wireshark or `tshark` |

```bash
git clone <this repo> && cd P2P-connection-with-Failure-Recovery/p2p
python3 -m unittest discover -s tests -t .      # 50 tests, about 15 s
```

Configuration is by command-line flags only (below); protocol constants are in `common/constants.py`.

## Quick start (localhost)

Run every command from this `p2p/` directory.

```bash
python -c "import os; open('video.bin','wb').write(os.urandom(50*1024*1024))"   # 50 MB test file
python chunker.py create video.bin --tracker 127.0.0.1:9000 --out video.bin.meta

python tracker.py --port 9000
python peer.py seed  --meta video.bin.meta --file video.bin --port 7001
python peer.py leech --meta video.bin.meta --out ./downloads/a --port 7002
python peer.py leech --meta video.bin.meta --out ./downloads/b --port 7003
```

Optional on `seed` and `leech`:

| Flag | Default | Meaning |
|---|---|---|
| `--upload-limit` | 0 | bytes/s for the whole peer process (token bucket); experiments use 1250000 |
| `--policy` | rarest | `rarest` or `sequential` |
| `--corrupt-rate` | 0 | test hook: fraction of sent blocks with a flipped byte |
| `--log-dir` | ./logs | JSONL event log `<peer_id[:8]>.jsonl` (SPEC 6) |
| `--linger` | none | exit this many seconds after completing (default: seed until Ctrl+C) |

Swarm counts from the tracker (`scrape`, SPEC 3.2): `python tracker.py --scrape video.bin.meta --every 1`.

A leecher that finishes keeps seeding. Restarting a leecher with the same `--out` resumes: pieces already on disk are verified and kept.

HTTP baseline (E0):

```bash
python http_baseline.py serve video.bin --port 8000 --upload-limit 1250000
python http_baseline.py fetch http://127.0.0.1:8000/video.bin --out ./downloads/h --meta video.bin.meta
```

## Tests

```bash
python -m unittest discover -s tests -t . -v
```

`test_e2e.py` starts real processes and hard-kills a leecher (about 10 s). Set `P2P_SKIP_E2E=1` to skip it.

## Experiments (SPEC section 9)

Run on the Ubuntu VM with Mininet (`sudo apt install mininet`), from this `p2p/` directory:

```bash
sudo python3 bench/run_experiments.py --list                 # all scenarios
sudo python3 bench/run_experiments.py --exp E0 E1 E2 E3 E5 E6 # 5 runs each, 50 MB file
sudo python3 bench/run_experiments.py --exp E4                # loss x delay grid (slowest)
sudo python3 bench/run_experiments.py --exp WS                # capture for Wireshark
python3 bench/analyze.py                                      # results/summary.md + results/figs/*.png
```

Useful flags: `--runs 1 --size-mb 10` for a quick pass, `--variant crash` to pick variants, `--force` to redo finished runs (finished runs are skipped otherwise, so an interrupted batch can be restarted), `--switch lxbr` if `pingall` fails with Open vSwitch. If a run is interrupted, clean up with `sudo mn -c`.
`--backend local` runs the same scenarios on localhost without root, but without link shaping or link cuts (E3b link, E4 and WS are skipped).

Manual demo network: `sudo python3 bench/topo.py --hosts 5` opens the Mininet CLI. `sudo python3 bench/netem.py set <dev> --delay 50ms --loss 1` shapes any interface.

## Demo

[demo/DEMO_SCRIPT.md](demo/DEMO_SCRIPT.md) is the step-by-step live demo (and backup video script): five peers in Mininet, a `kill -9` crash, a `kill -STOP` freeze, and a hash check of every download. `python3 demo/progress.py /tmp/demo_logs` shows each peer's progress live.

## Results and evidence

[results/](results/) holds the measurements behind the report (136 runs, Mininet, 5 runs per scenario):

- `summary.md` and `runs.csv`: every table, mean and standard deviation, one row per run
- `figs/`: the graphs (`python3 bench/analyze.py` redraws them)
- `<exp>/<variant>/run<k>/`: `run.json`, the runner's events and each peer's JSONL log
- `WS/capture/run1/capture_h2.pcap`: Wireshark capture of a 3-peer transfer (filter `tcp.port == 7001` or `tcp.port == 9000`)

The 50 MB test files are not committed; the runner regenerates them.

## Failure handling, in short

| Failure | Detected by | Time |
|---|---|---|
| Crash (`kill -9`) | EOF / connection reset | immediate |
| Silent (`kill -STOP`, link down) | no frame for `PEER_TIMEOUT` (keep-alive every 0.5 s) | about 1.5 s |
| Slow block | `REQUEST_TIMEOUT` 3 s | 3 s |
| Corrupt data | SHA-256 per piece; ban after 3 failures | per piece |

When a peer dies, every block it held is released and re-requested from other peers, its bitfield is removed from availability, and the tracker is asked for fresh peers at once.

## Notes and limitations

- `--upload-limit` caps the peer **process** in total, not each connection.
- Redialling a peer that dropped us backs off from 1 s up to 30 s. Immediate re-announces are limited to one per second.
- An incoming connection gets our handshake only after its own handshake checks out, so banned peers are dropped silently.
- No choking and no end-game mode (both optional in the spec).
- One central tracker; fixed timeouts (not RTT-adaptive); no encryption or NAT traversal.
- Experiments share one VM's CPUs. If the host pauses the VM (laptop power saving), every process stalls at once and that run is slower; keep the host awake and plugged in.

## External components

All protocol, tracker, peer, recovery and benchmark code was written by the group. External: the Python standard library, matplotlib (figures only), and Mininet, Open vSwitch, `tc netem` and tcpdump for the test environment. Design ideas follow the BitTorrent specification (BEP 3); see the report's references.
