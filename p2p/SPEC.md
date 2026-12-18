# Peer-to-Peer File Transfer with Failure Recovery: SPEC v1.1

**Changes in v1.1 (Dec 7):** importable package layout (`peer_core/`), test hooks `--upload-limit`, `--policy` and `--corrupt-rate`, sequential policy for comparison, silent-failure handling, experiments E0 to E6 matching the instructor's requirements, open decisions closed. Demo: **22 Dec 2026**.

**This file is the single source of truth.** Paste it into every AI prompt. If code and spec disagree, fix the spec first (tell the group), then the code.

Python 3.11, standard library only (`socket, threading, struct, hashlib, json, argparse, queue, time, logging`).

---

## 0. Constants (put these in `common/constants.py`, import everywhere)

| Name | Value | Notes |
|---|---|---|
| `PIECE_SIZE` | 524288 (512 KiB) | Last piece may be smaller |
| `BLOCK_SIZE` | 16384 (16 KiB) | Unit of REQUEST/PIECE. A piece = up to 32 blocks |
| `MAX_FRAME_LEN` | 1048576 (1 MiB) | Reject and disconnect on anything bigger |
| `KEEPALIVE_INTERVAL` | 0.5 s | Send KEEP-ALIVE if nothing was sent for this long |
| `PEER_TIMEOUT` | 1.5 s | No frame received for this long means peer is dead (3 missed keep-alives, satisfies OBJ-3 under 2.0 s) |
| `CONNECT_TIMEOUT` | 1.0 s | |
| `REQUEST_TIMEOUT` | 3.0 s | Block not delivered in this time: release and re-request elsewhere |
| `PIPELINE_DEPTH` | 8 | Max outstanding block requests per peer |
| `ANNOUNCE_INTERVAL` | 5 s | Periodic tracker announce |
| `TRACKER_PEER_EXPIRY` | 15 s | Tracker drops peers silent for this long (3 x interval) |
| `MAX_HASH_FAILS_PER_PEER` | 3 | Then disconnect and ignore that peer |
| `DEFAULT_UPLOAD_LIMIT` | 0 (unlimited) | Bytes/s per peer, token bucket. Experiments use 1250000 (10 Mbit/s) so a single source is the bottleneck |
| `DEFAULT_POLICY` | `rarest` | `rarest` or `sequential` |
| `DEFAULT_CORRUPT_RATE` | 0.0 | Test hook only: fraction of PIECE blocks this peer sends with flipped bytes |

> Note: the original proposal said keep-alive every 1.0 s with 3 missed. That gives 3 s detection and contradicts OBJ-3 (< 2.0 s). Fixed here: 0.5 s x 3 = 1.5 s.

---

## 1. Identifiers

- **peer_id**: 20 random bytes, generated at startup. In JSON it is a 40-char lowercase hex string.
- **info_hash**: 20 bytes = first 20 bytes of `SHA-256(concatenation of all raw 32-byte piece hashes)`. In JSON it is a 40-char hex string. It identifies the swarm.
- **Piece hash**: full SHA-256 (32 bytes), hex (64 chars) in the manifest.

---

## 2. Manifest file (`<name>.meta`, UTF-8 JSON)

Created by `python chunker.py create <file> --tracker host:port`.

```json
{
  "version": 1,
  "name": "video.bin",
  "length": 52428800,
  "piece_length": 524288,
  "num_pieces": 100,
  "pieces": ["<64-hex sha256 of piece 0>", "...", "<piece 99>"],
  "file_sha256": "<64-hex sha256 of whole file>",
  "info_hash": "<40-hex>",
  "tracker": "127.0.0.1:9000"
}
```

Rules:
- `num_pieces = ceil(length / piece_length)`; `len(pieces) == num_pieces`.
- Last piece length = `length - piece_length * (num_pieces - 1)`.
- A peer must recompute `info_hash` from `pieces` on load and reject the manifest on mismatch.
- Final check after download: whole-file SHA-256 must equal `file_sha256` (OBJ-2).

---

## 3. Tracker protocol (JSON over TCP)

- Default port **9000**.
- **One request per connection**: client connects, sends one JSON object followed by `\n`, tracker replies with one JSON object followed by `\n`, then closes. Max line size 64 KiB.
- All responses contain `"ok": true|false`. On failure: `{"ok": false, "error": "<message>"}`.
- The tracker takes the peer's IP from the socket's remote address. Clients only send their listening `port`.

### 3.1 `announce`

Request:
```json
{
  "type": "announce",
  "info_hash": "<40-hex>",
  "peer_id": "<40-hex>",
  "port": 7001,
  "event": "started",
  "pieces_have": 0,
  "pieces_total": 100
}
```
`event` is one of:
- `started`: first announce
- `update`: periodic, and also immediately after a peer failure (this is peer rediscovery)
- `completed`: peer now has all pieces (becomes a seeder)
- `stopped`: clean shutdown, tracker removes the peer

Response:
```json
{
  "ok": true,
  "interval": 5,
  "peers": [
    {"peer_id": "<40-hex>", "ip": "10.0.0.2", "port": 7002, "seeder": true}
  ]
}
```
- `peers` excludes the requester. Return at most 50, in random order.
- `seeder` is `true` when `pieces_have == pieces_total`.

### 3.2 `scrape`

Request: `{"type": "scrape", "info_hash": "<40-hex>"}`

Response: `{"ok": true, "seeders": 1, "leechers": 4, "total_peers": 5}`

### 3.3 Tracker behaviour

- State: `swarms[info_hash][peer_id] = {ip, port, pieces_have, pieces_total, last_seen}` guarded by a lock.
- Background thread every 1 s deletes peers with `now - last_seen > TRACKER_PEER_EXPIRY`.
- Unknown `type` or malformed JSON returns an error response, and the tracker never crashes.
- The tracker never touches file data.

---

## 4. Peer wire protocol (TCP)

### 4.1 Frame format

```
+----------------+-------------+-------------------+
| Length (4B)    | Msg ID (1B) | Payload (Length-1)|
| big-endian u32 |             |                   |
+----------------+-------------+-------------------+
```
- `Length` = 1 + payload size (it counts the ID byte but not itself). A KEEP-ALIVE has `Length = 1`.
- `struct` formats: header `">IB"`. Always **read exactly N bytes in a loop** (`recv` may return fewer; this is the #1 bug source). Provide a `recv_exact(sock, n)` helper.
- If `Length == 0` or `Length > MAX_FRAME_LEN`: close the connection.

### 4.2 Messages

| ID | Name | Payload | struct fmt | Meaning |
|---|---|---|---|---|
| `0x00` | HANDSHAKE | `[20B info_hash][20B peer_id]` | `">20s20s"` | Sent first by both sides. Info_hash mismatch: close. |
| `0x01` | BITFIELD | `[ceil(num_pieces/8) bytes]` | raw bytes | Which pieces the sender has. Bit for piece *i* is bit `7-(i%8)` of byte `i//8` (MSB first). Sent once right after handshake. |
| `0x02` | REQUEST | `[4B piece][4B offset][4B length]` | `">III"` | Ask for a block. `offset` is a multiple of `BLOCK_SIZE`; `length <= BLOCK_SIZE`. |
| `0x03` | PIECE | `[4B piece][4B offset][data]` | `">II"` + raw | Delivers one block. Data length = Length - 9. |
| `0x04` | KEEP-ALIVE | empty | none | Heartbeat. |
| `0x05` | CANCEL | `[4B piece][4B offset]` | `">II"` | Withdraw a request (block already arrived from another peer). |
| `0x06` | HAVE | `[4B piece]` | `">I"` | Sender just verified a new piece. **Added**: the proposal mentions HAVE but the table lacked it. |

### 4.3 Connection lifecycle

1. Leecher gets peers from tracker, opens TCP to each (timeout `CONNECT_TIMEOUT`).
2. Both sides send HANDSHAKE, then BITFIELD. Seeders send an all-ones bitfield.
3. Dedupe: if a connection to that `peer_id` already exists, close the new one.
4. Downloader sends REQUESTs (up to `PIPELINE_DEPTH` per peer), the other side replies with PIECE.
5. When a piece is complete, verify SHA-256. If it matches, write it to disk, mark it in the bitfield, and broadcast HAVE to all connected peers. If it fails, discard the piece, count a hash failure against the sender, and release the piece for re-request (prefer a different peer).
6. On completion: verify whole-file hash, announce `completed`, keep serving as a seeder.

No choking in the compulsory scope: every peer serves every request. (Choke/unchoke is an optional extension and would use IDs `0x07` and `0x08`.)

### 4.4 Piece selection (Rarest-First)

- Maintain `availability[i]` = number of connected peers whose bitfield has piece *i*. Update it on BITFIELD, HAVE, and disconnect.
- Among pieces we lack, are not fully reserved, and are held by at least one connected peer, choose the one with the lowest `availability` (break ties randomly).
- **Sequential policy** (`--policy sequential`, for comparison only): choose the lowest-index piece we lack that a connected peer has. Everything else (reservations, recovery) is identical, so only the selection rule differs.
- **Global reservation table**: `reserved[(piece, offset)] = (peer_id, time_sent)`. A block is never requested from two peers at once, except in optional end-game mode.

---

## 5. Failure recovery rules (the core feature)

| Trigger | Action |
|---|---|
| No frame received from a peer for `PEER_TIMEOUT` (1.5 s) | Mark peer dead. Close the socket. |
| `recv` or `send` raises (reset, broken pipe, EOF) | Same as above. |
| Block outstanding longer than `REQUEST_TIMEOUT` | Release that reservation. Re-request from another peer. |
| Peer declared dead | (1) Release **every** reservation held by that peer. (2) Subtract its bitfield from `availability`. (3) Send an immediate `update` announce to get fresh peers. (4) Reschedule the released blocks. |
| Piece fails SHA-256 | Discard the piece, add 1 hash fail for that peer, re-request. At `MAX_HASH_FAILS_PER_PEER`: disconnect and ban for this run. |
| All peers lost | Keep announcing every 1 s until peers are found. Never exit with a partial file unless the user quits. |

Two kinds of failure must both be handled and demonstrated:
- **Crash** (`kill -9`): the OS closes the socket, so the other side sees EOF or a reset at once. Detection is near-instant and does not depend on the heartbeat.
- **Silent failure** (process frozen with `kill -STOP`, or its link cut with netem `loss 100%` / Mininet `link down`): no EOF arrives. Only the `PEER_TIMEOUT` heartbeat rule detects it, in about 1.5 s.

Heartbeat: a sender thread (or timer) sends KEEP-ALIVE whenever nothing has been sent for `KEEPALIVE_INTERVAL`. The receiver updates `last_recv` on **any** frame, not just KEEP-ALIVE.

Success criterion: after a seeder is killed at 50%, the leechers complete the file from each other's pieces, and the hash matches.

---

## 6. Logging and metrics (so benchmarking is easy)

Each node writes JSON lines to `logs/<peer_id[:8]>.jsonl`, one event per line:

```json
{"t": 12.345, "node": "a1b2c3d4", "event": "piece_verified", "piece": 17}
```
`t` is seconds since process start, from `time.monotonic()`. Required events:

| event | extra fields |
|---|---|
| `start` | role (`seeder`/`leecher`), `num_pieces` |
| `peer_connected` / `peer_dead` | `peer`, `reason` (`timeout`/`reset`/`hash_fail`) |
| `request_reassigned` | `piece`, `offset`, `from`, `to` |
| `piece_verified` / `piece_hash_fail` | `piece`, `peer` |
| `bytes` | `sent_payload`, `sent_total`, `recv_payload`, `recv_total` (logged every 1 s; used for the protocol-overhead OBJ-4: `(total - payload) / total`) |
| `complete` | `elapsed`, `file_hash_ok` |
| `kill` | written by the experiment runner (not a peer) at the moment it kills or freezes a peer: `target`, `mode` (`crash`/`silent`) |

Every event (peers and runner) also carries `wall` = `time.time()`. `t` values come from different processes and cannot be subtracted across them, so detection time = `peer_dead.wall` minus `kill.wall` (all processes share one host clock: localhost or one Mininet VM).

Failure-recovery time = `peer_dead.t` to the first `piece_verified` that came from a reassigned request.

---

## 7. CLI

```
python tracker.py --port 9000
python chunker.py create <file> --tracker 127.0.0.1:9000 --out <file>.meta
python peer.py seed  --meta <file>.meta --file <file> --port 7001
python peer.py leech --meta <file>.meta --out ./downloads --port 7002
# optional on both seed and leech:
#   --upload-limit <bytes/s>   (default 0 = unlimited)
#   --policy rarest|sequential (default rarest)
#   --corrupt-rate <0..1>      (test hook, default 0)
#   --log-dir ./logs
python http_baseline.py serve <file> --port 8000 --upload-limit <bytes/s>   # baseline comparison
python http_baseline.py fetch http://127.0.0.1:8000/<file> --out ./downloads
```

---

## 8. Repo layout and ownership

```
p2p/
  SPEC.md
  README.md             # setup, usage, experiments, limitations   [A]
  requirements.txt      # matplotlib (analysis only); runtime is stdlib  [A]
  common/
    constants.py        # section 0                              [A]
    framing.py          # recv_exact, pack/unpack messages        [A]
    manifest.py         # load/verify .meta, info_hash            [A]
  tracker.py            # section 3                               [A]
  chunker.py            # create .meta                            [A]
  peer.py               # CLI entry                               [B]
  peer_core/            # NOT peer/ (clashes with peer.py) and NOT peer-core/ (hyphen is not importable)
    __init__.py
    engine.py           # connections, state machine              [B]
    scheduler.py        # rarest-first, reservations              [B]
    storage.py          # piece file I/O, SHA-256 worker thread   [B]
  recovery.py           # section 5: heartbeat + reassignment     [C]
  http_baseline.py      # baseline server/client (no leading space in the filename!)  [A]
  bench/
    netem.py            # wraps tc netem / Mininet link settings    [C]
    topo.py             # Mininet topology: 1 switch, N hosts, per-link bw/delay/loss  [C]
    run_experiments.py  # runs scenarios, collects logs           [C]
    analyze.py          # graphs and tables                       [C]
  tests/
    test_framing.py     # round-trip every message type           [A]
    test_scheduler.py   # rarest-first, reservations              [B]
    test_recovery.py    # kill a mock peer, check reassignment    [C]
```
**One owner per file.** If you need a change in someone else's file, ask them (or open a short note in the group chat).

Interfaces B and C must agree on (small, fix on Day 1):
- `recovery.py` exposes: `on_frame_received(peer_id)`, `check_timeouts() -> list[peer_id]` (dead peers), and `release_peer(peer_id) -> list[(piece, offset)]`.
- The scheduler exposes: `reserve(peer_id, piece, offset)`, `release(piece, offset)`, `release_all(peer_id)`, `next_requests(peer_id, n)`.

---

## 9. Evaluation scenarios (instructor requirements + proposal)

Default file: 50 MB random data. Every peer and the baseline server run with `--upload-limit 1250000` (10 Mbit/s) unless stated. Run each scenario **5 times**; report mean and standard deviation. Every run checks `file_hash_ok` for every leecher.

| ID | Required by | Setup | Metrics |
|---|---|---|---|
| E0 Baseline | Proposal | HTTP server, N = 1, 3, 5 clients | completion time per client |
| E1 One vs several peers | **Instructor** | 1 leecher downloads from 1, then 2, then 4 complete peers | completion time, throughput, bytes from each source |
| E2 Swarm scaling | Proposal (OBJ-1) | 1 seeder + N = 2, 4, 6, 8 leechers | time until last peer completes; compare with E0 |
| E3a Peer crash | **Instructor** (OBJ-3) | 1 seeder + 4 leechers; `kill -9` a serving leecher at 50% | detection time, recovery time, completion time vs no-failure run, reassigned blocks |
| E3b Silent failure | OBJ-3 | as E3a, but `kill -STOP` or cut the link | same as E3a; detection should be about 1.5 s |
| E3c Seeder failure | Proposal | kill the seeder once scrape/availability shows every piece exists among leechers | all leechers still complete |
| E4 Loss and latency | Proposal (OBJ-2) | netem loss 0/1/5 %, delay 0/50/100 ms | completion time, TCP retransmissions (from capture), hash ok |
| E5 Integrity | OBJ-2 | one peer with `--corrupt-rate 0.1` | `piece_hash_fail` count, re-fetches, final hash ok, ban after 3 fails |
| E6 Policy | Instructor (extension) | `--policy sequential` vs `rarest`, seeder leaves after uploading one copy of the file (see 11.9) | share of the file the leechers hold when the seeder leaves, peers finished |
| OBJ-4 Overhead | Proposal | from E2 `bytes` events | `(total - payload) / total` |

Plus one Wireshark capture of a 3-peer transfer as protocol evidence.

## 10. Decisions (closed Dec 7)

- Development and unit tests: multi-process on localhost. Experiments with network conditions: **Mininet on the Ubuntu VM** (per-link bandwidth, delay and loss; netem on `lo` would slow every peer equally).
- Experiment file size: 50 MB.
- Demo: 22 Dec 2026. Feature freeze 16 Dec. Final package ready 21 Dec.
- Each member still writes their AI-use statement for the report.

---

## 11. Implementation notes (v1.2 draft, Dec 8, for group review)

Where the code needed a decision the text above did not make, or had to differ from it:

1. **Duplicate connections (4.3 step 3).** "Close the new one" fails when two peers dial each other at the same moment: each side may close a different connection and both are lost. Both sides instead keep the connection opened by the peer with the **lower peer_id**, and close the other.
2. **Handshake order.** The dialling side sends HANDSHAKE first. The accepting side replies only after checking the remote handshake (info_hash, not itself, not banned), so a banned peer gets nothing. BITFIELD follows as specified.
3. **Piece selection order (4.4).** Rarest-first or sequential decides which **new** piece to start. Before that, a peer first continues pieces it is already downloading, then pieces left half-finished by a dead or timed-out peer. After that, near the end, it helps with pieces other peers are still downloading. This keeps most pieces on one sender, so a hash failure is blamed correctly, and it finishes recovered pieces first. A released block is not re-requested from the peer that held it while another connected peer has the piece.
4. **Hash-fail blame (5).** Every peer that sent blocks of a failed piece gets one fail, and the piece is then avoided for those peers while another source has it.
5. **Upload limit.** `--upload-limit` caps the whole peer process (one token bucket shared by all connections). Keep-alives are still sent while a connection waits for tokens.
6. **Rate limits.** Failure-triggered `update` announces are sent at most once per second. Redialling a peer that failed or dropped us backs off from 1 s up to 30 s.
7. **Extra log events and fields (6).** `progress` (have, num_pieces, peers, min_avail; every 1 s, for E6), `request_timeout`, `peer_banned`, `stop`. `peer_dead.reason` can also be `protocol`; duplicate-connection closes are not logged as `peer_dead`. `piece_verified` carries `peers` and `reassigned` (true if a block of the piece was re-requested after a failure; use it for recovery time).
8. **Extra files.** `common/eventlog.py` (JSONL logger shared by peers, the HTTP client and the runner), `tests/__init__.py`, `tests/test_tracker.py`, `tests/test_e2e.py`.
9. **E6 trigger.** "Seeder leaves at 60%" cannot separate the policies: if the seeder has uploaded only 60% of the file, at most 60% exists in the swarm under either policy. The runner instead removes the seeder once it has uploaded one file's worth of data. Rarest-first spreads that upload over different pieces; sequential sends the same first pieces to every leecher. The metric is the share of the file the leechers still hold together (dry run, 10 MB, 4 leechers: about 85% rarest vs 33% sequential).
10. **Experiment runner (bench/).** Tracker on host `trk` (10.0.0.100), peers on h1..hN (10.0.0.i), one switch. Each run is started fresh (new Mininet network, new processes) and logs to `results/<exp>/<variant>/run<k>/`. Detection time uses the runner's `kill` event (`victim_node` = the killed peer's node id). TCP retransmissions for E4 come from each host's `/proc/net/snmp` counter rather than a capture. netem delay and loss are set per link direction, so with delay D the host-to-host RTT is 4*D.
