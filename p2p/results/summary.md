# Experiment results

Mean ± standard deviation over the runs of each variant. Times are in seconds from the moment the downloaders were started.

## E0 HTTP baseline (1 server, N clients)

| variant | runs | t_last (s) | t_mean (s) | finished | hash_ok |
|---|---|---|---|---|---|
| n1 | 5 | 43.90 ± 1.05 | 43.90 ± 1.05 | 1.0 | 100.0 % |
| n3 | 5 | 128.29 ± 0.74 | 127.25 ± 0.74 | 3.0 | 100.0 % |
| n5 | 5 | 212.66 ± 1.90 | 210.50 ± 1.75 | 5.0 | 100.0 % |

## E1 One vs several complete peers (1 leecher)

| variant | runs | t_last (s) | throughput (MB/s) | share_h1 | share_h2 | share_h3 | share_h4 | hash_ok |
|---|---|---|---|---|---|---|---|---|
| src1 | 5 | 42.08 ± 0.02 | 1.25 ± 0.00 | 100.0 % | - | - | - | 100.0 % |
| src2 | 5 | 21.09 ± 0.01 | 2.49 ± 0.00 | 50.0 % | 50.0 % | - | - | 100.0 % |
| src4 | 5 | 10.61 ± 0.01 | 4.94 ± 0.00 | 25.0 % | 25.0 % | 25.0 % | 25.0 % | 100.0 % |

## E2 Swarm scaling (1 seeder + N leechers)

| variant | runs | t_last (s) | t_mean (s) | finished | hash_ok | overhead |
|---|---|---|---|---|---|---|
| n2 | 5 | 43.98 ± 0.54 | 43.94 ± 0.54 | 2.0 | 100.0 % | 0.2 % ± 0.0 |
| n4 | 5 | 47.69 ± 0.97 | 47.60 ± 0.98 | 4.0 | 100.0 % | 0.2 % ± 0.0 |
| n6 | 5 | 49.77 ± 1.97 | 49.63 ± 1.95 | 6.0 | 100.0 % | 0.2 % ± 0.0 |
| n8 | 5 | 53.56 ± 0.77 | 53.34 ± 0.78 | 8.0 | 100.0 % | 0.2 % ± 0.0 |

## E3a Crash (kill -9) of a serving leecher at 50 %

| variant | runs | t_last (s) | detect (s) | detect_min (s) | recover (s) | reassigned | finished | hash_ok |
|---|---|---|---|---|---|---|---|---|
| crash | 5 | 46.45 ± 0.76 | 0.01 ± 0.00 | 0.00 ± 0.00 | 0.72 ± 0.63 | 17.0 ± 6.8 | 3.0 | 100.0 % |
| nofail | 5 | 47.22 ± 1.43 | - | - | - | - | 4.0 | 100.0 % |

## E3b Silent failure of a leecher at 50 %

| variant | runs | t_last (s) | detect (s) | detect_min (s) | recover (s) | reassigned | finished | hash_ok |
|---|---|---|---|---|---|---|---|---|
| link | 5 | 47.19 ± 0.95 | 1.51 ± 0.02 | 1.45 ± 0.06 | 1.30 ± 0.96 | 18.8 ± 9.1 | 3.0 | 100.0 % |
| stop | 5 | 46.83 ± 1.24 | 1.52 ± 0.03 | 1.49 ± 0.05 | 1.49 ± 0.25 | 18.6 ± 10.5 | 3.0 | 100.0 % |

## E3c Seeder crash once every piece exists among the leechers

| variant | runs | t_last (s) | detect (s) | union_at_kill | finished | hash_ok |
|---|---|---|---|---|---|---|
| seeder_crash | 5 | 47.68 ± 0.51 | 0.01 ± 0.00 | 100.0 % | 4.0 | 100.0 % |

## E4 Loss and latency (netem on every peer link)

| variant | runs | t_last (s) | t_mean (s) | retrans | finished | hash_ok |
|---|---|---|---|---|---|---|
| loss0_delay0 | 5 | 12.23 ± 1.44 | 12.11 ± 1.47 | 5.4 ± 1.1 | 4.0 | 100.0 % |
| loss0_delay50 | 5 | 13.74 ± 1.04 | 13.45 ± 1.03 | 3.2 ± 2.3 | 4.0 | 100.0 % |
| loss0_delay100 | 5 | 16.35 ± 0.81 | 16.16 ± 0.84 | 4.6 ± 2.4 | 4.0 | 100.0 % |
| loss1_delay0 | 5 | 12.13 ± 0.52 | 12.00 ± 0.48 | 708.6 ± 104.9 | 4.0 | 100.0 % |
| loss1_delay50 | 5 | 43.69 ± 2.66 | 42.01 ± 2.79 | 692.2 ± 37.9 | 4.0 | 100.0 % |
| loss1_delay100 | 5 | 75.55 ± 7.73 | 71.66 ± 7.30 | 849.2 ± 40.5 | 4.0 | 100.0 % |
| loss5_delay0 | 5 | 16.99 ± 0.83 | 16.24 ± 1.10 | 3644.6 ± 99.6 | 4.0 | 100.0 % |
| loss5_delay50 | 5 | 257.59 ± 21.65 | 252.89 ± 17.68 | 5855.8 ± 145.4 | 4.0 | 100.0 % |
| loss5_delay100 | 5 | 293.33 ± 5.98 | 288.77 ± 5.73 | 5410.8 ± 115.0 | 4.0 | 100.0 % |

## E5 Integrity: one seeder corrupts 10 % of its blocks

| variant | runs | t_last (s) | hash_fails | refetched | bans | finished | hash_ok |
|---|---|---|---|---|---|---|---|
| corrupt10 | 5 | 45.84 ± 0.72 | 9.0 | 9.0 | 3.0 | 3.0 | 100.0 % |

## E6 Piece-selection policy, seeder leaves after uploading one copy of the file

| variant | runs | finished | union_at_kill | hash_ok |
|---|---|---|---|---|
| rarest | 5 (stalled 5) | 0.0 | 93.0 % ± 2.0 | 0.0 % |
| sequential | 5 (stalled 5) | 0.0 | 30.0 % ± 1.2 | 0.0 % |

## Wireshark capture

| variant | runs | t_last (s) | finished | hash_ok |
|---|---|---|---|---|
| capture | 1 | 4.54 | 2.0 | 100.0 % |
