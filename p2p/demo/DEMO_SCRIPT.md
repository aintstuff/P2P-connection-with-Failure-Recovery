# Demo script (live demo and backup video)

Length: about 8 minutes. Everything runs on the Ubuntu VM from the `p2p/` directory.
Speaker labels are suggestions; swap them to match who presents which part.

## Recording the video: automatic runner

`sudo python3 demo/run_demo.py` (from `p2p/`) does step 0 and runs scenes 2 to 6 by
itself, with a banner per scene and Enter to move on. It waits until h2 has 30% before
the crash, so the kill and freeze always land mid-download. For the video the upload limit
is 3.2 Mbit/s per peer (`--rate 400000`) so the download lasts about 2.5 minutes; say
"3.2 Mbit/s" instead of "10 Mbit/s" when using it. Run `python3 demo/progress.py
/tmp/demo_logs` in a second terminal once the first banner shows.

## 0. Before recording (not shown)

```bash
cd ~/cnp/p2p
sudo mn -c
python3 -c "import os; open('/tmp/demo.bin','wb').write(os.urandom(50*1024*1024))"
python3 chunker.py create /tmp/demo.bin --tracker 10.0.0.100:9000 --out /tmp/demo.meta
rm -rf /tmp/dl /tmp/demo_logs
```

Open three terminals side by side: (A) the Mininet CLI, (B) a log watcher, (C) a spare shell.
Set the terminal font large enough to read in the recording.

## 1. Intro (Ali, 45 s)

Say: "This is a BitTorrent-style file sharing system in pure Python. A tracker only
introduces peers; all file data moves peer to peer in 16 KiB blocks, and every 512 KiB
piece is checked with SHA-256. The point of the project is that downloads survive peers
crashing, freezing or sending bad data."

Show the architecture slide, then `SPEC.md` section 5 (the failure table) for a few seconds.

## 2. Start the network (Abubakar, 45 s)

Terminal A:

```bash
sudo python3 bench/topo.py --hosts 5 --bw 100
```

In the Mininet CLI:

```
mininet> pingall
mininet> trk python3 tracker.py --port 9000 > /tmp/trk.log 2>&1 &
mininet> h1 python3 peer.py seed --meta /tmp/demo.meta --file /tmp/demo.bin --upload-limit 1250000 --log-dir /tmp/demo_logs/h1 > /dev/null 2>&1 &
```

Say: "Mininet gives us one switch, a tracker host and five peer hosts with real network
interfaces. Every peer uploads at most 10 Mbit/s, so a single source is the bottleneck."

## 3. Swarm download (Moiz, 1 min 30 s)

Start four leechers at once:

```
mininet> h2 python3 peer.py leech --meta /tmp/demo.meta --out /tmp/dl/h2 --upload-limit 1250000 --log-dir /tmp/demo_logs/h2 > /dev/null 2>&1 &
mininet> h3 python3 peer.py leech --meta /tmp/demo.meta --out /tmp/dl/h3 --upload-limit 1250000 --log-dir /tmp/demo_logs/h3 > /dev/null 2>&1 &
mininet> h4 python3 peer.py leech --meta /tmp/demo.meta --out /tmp/dl/h4 --upload-limit 1250000 --log-dir /tmp/demo_logs/h4 > /dev/null 2>&1 &
mininet> h5 python3 peer.py leech --meta /tmp/demo.meta --out /tmp/dl/h5 --upload-limit 1250000 --log-dir /tmp/demo_logs/h5 > /dev/null 2>&1 &
```

Terminal B (progress of every peer, refreshed each second):

```bash
python3 demo/progress.py /tmp/demo_logs
```

Say: "Each leecher asks for the rarest pieces first, so the four leechers quickly hold
different pieces and start serving each other. With HTTP the server's 10 Mbit/s would be
split four ways."

## 4. Crash a peer (Ali, 1 min)

When h2 shows around 50 pieces, in terminal C:

```bash
sudo pkill -9 -f "out /tmp/dl/[h]2"
grep -h peer_dead /tmp/demo_logs/h3/*.jsonl | tail -2
```

Say: "`kill -9` closes the socket, so the other peers see a connection reset immediately.
The blocks h2 was serving go back into the pool and are fetched from others."

Show `request_reassigned` events: `grep -h request_reassigned /tmp/demo_logs/h3/*.jsonl | head -3`.

## 5. Silent failure (Abubakar, 1 min 15 s)

Freeze h3 instead of killing it:

```bash
sudo pkill -STOP -f "out /tmp/dl/[h]3"; date +%s.%N
sleep 3; grep -h '"peer_dead"' /tmp/demo_logs/h4/*.jsonl | tail -1
```

Say: "A frozen process keeps its socket open, so no EOF arrives. Only the heartbeat can
catch this: keep-alives every 0.5 s, and a peer silent for 1.5 s is declared dead. Compare
the `wall` time of the peer_dead event with the time we printed: about 1.5 seconds,
reason `timeout`."

Then unfreeze it so it can finish (it reconnects and resumes):

```bash
sudo pkill -CONT -f "out /tmp/dl/[h]3"
```

## 6. Completion and integrity (Moiz, 45 s)

```bash
sha256sum /tmp/demo.bin /tmp/dl/h4/demo.bin /tmp/dl/h5/demo.bin
grep -h '"complete"' /tmp/demo_logs/h*/*.jsonl
```

Say: "All surviving peers finish and every file hash matches the original. The `complete`
event records `file_hash_ok: true`."

## 7. Results (Ali, 1 min 30 s)

Switch to the slides: scaling vs HTTP (E0/E2), detection times (E3), loss and delay (E4),
corruption and ban (E5), rarest-first vs sequential (E6). One sentence per figure.

## 8. Wireshark (Abubakar, 30 s)

Open `results/WS/capture/run1/capture_h2.pcap` in Wireshark with the filter
`tcp.port == 7001`. Point at a HANDSHAKE frame (45 bytes, id 0x00), a BITFIELD, a run of
REQUEST (id 0x02) frames and the PIECE replies (id 0x03, about 16 KiB each).

## Clean up

```
mininet> exit
```

```bash
sudo mn -c
```

## If something goes wrong during the live demo

- `pingall` fails: exit, `sudo mn -c`, restart with `--switch lxbr`.
- A peer will not start: check its stdout by removing `> /dev/null` from the command.
- Fall back to the recorded video; it follows exactly these steps.
