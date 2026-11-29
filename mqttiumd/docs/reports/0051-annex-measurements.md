# Annex to report 0051: the long tables

Draft of 29 November 2026, with report
[0051](0051-lot12-cpu-below-saturation.md). Every table below names its
host, binaries, generator and number of passes. "Old generator" is the
pairs driver of `tools/arm64_bench/` as it stands on
`perf/lot12-cpu-profile`; "generator v2" is the one of
`tools/bench-gen-v2` (section 9 of the report). CPU is broker CPU per
delivery, all threads. The raw outputs stay outside the repository.

## A0. Audit and review findings

Section 2 of the report. A failing test was committed first, then the fix;
a test that passed without a fix meant "does not reproduce". The L series
is the review of the first Lot 12 commits; its commit subjects carry no
identifier.

| Id | Finding | Reproduced | Test / fix |
| - | - | - | - |
| A1 | A v2 footer straddling the zeroed sector let recovery truncate committed frames | yes | `67047acc` / `abb8117e` |
| A2 | A damaged nonzero length bypassed the v2 footer check | yes | `7f34fa81` / `b96b6c03` |
| A3 | Reversed consume results reversed QoS 0 delivery order | yes | `8e5929c6` / `b8ec49b8` |
| A4 | A shard could join with its last coordinator message unread | yes | `180f2022` / `35752aec` (model `MShardStop` made non-atomic) |
| A5 | An expired-session replacement could overtake an admission on the old routes | yes | `7bd1b13a` / `16372401` |
| A6 | The documented v1 upgrade (compacted or stale-base `.mlog`) refused to start | yes | `8102201a` / `9d165780` |
| A7 | `batch_session_changes` was not bounded by the flight window | yes | `5d7fda1a` / `d659b250` |
| A8 | `MSessionOpenBatch` excluded a mixed batch the code admits at capacity | model gap, no code defect | `6505b26a` (model and core witness) |
| A9 | A payload can forge a footer and make a genuine torn tail fail recovery | not fixed by decision | open, section 11 |
| A10 | Sharded writes omitted the `frame_written` audit event | yes | `4f102d95` / `afc19124` |
| A11 | A stale reactor wake could address a replacement after generation rollover | yes | `cbd6e00c` / `939fd66a` (saturate, not wrap) |
| R1 | A held `Qos0Ready` delivery vanished without `Qos0Dropped` on close or retire | yes | `739c7d35` / `532d0a89` |
| R2 | The A7 fix could report a legitimate out-of-order change as stale | yes | `520d10a9` / `70f8af39` |
| R3 | The A2 fix ignored the frame's own footer when its header contradicted it | yes | `2474d259` / `958cda36` |
| R4 | The A1 limit (bytes of the footer inside the zeroed sector) was implicit | test only | `407d1ceb` (documented limit) |
| R5 | The A4 fix turned an unsheddable QoS 0 item at shard stop into a deadline | yes | `15ab1e36` / `14e4a991` |
| R6 | Shard write reports for another connection were accepted | yes | `51698cea` / `eabe6bf5` |
| R7 | The A8 witness did not run the real log group; the model lost a case | witness | `876b6eca`, `fe1a6205`; `f3295055` later reverted by `e7ba5dd9` |
| L1 | A cancelled shard exited with parked QoS 0 beyond its 1,024 drain budget | yes | `acf76465` / `748a991a` |
| L2 | A drop counted while the shards stop never reached the journal at `ops` | yes | `07e46659` / `09d48ece` |
| L3 | Shard write reports were used before key and route were checked | yes | `01ecaec8` / `a0aa6ba2` |
| L4 | A TLS `Interrupted` after a short read was treated as `WouldBlock` | yes | `ecebe4ac` / `476c3669` |
| L5 | Inline-claim shutdown coverage | no defect | `2677e059`, `f983dfa4` (witness) |
| B1 | A store result refused for an effect slot was overtaken by a later one (order reversed) | yes | `2af85052` / `dbe27e8d` |
| B2 | An immediate shard dispatch overtook a waiting retained replay | yes | `c5b4d237` / `9d4190b5` |
| B3 | A shard detach with a full effect box lost a `Qos0Dropped` | yes | `dfef9f69` / `3b1d34fc`; residuals `a2ae5779` / `d0c3aaeb`, `b60a2996` |
| B4 | A stop seen first by the acceptor skipped durable session shutdown | yes | `8798e699` / `47699054` |
| B5 | A lost journal record could end in a clean `stopped` | yes | `a59c3721` / `ce797e94`; scope witness `49d056c8` |
| B6 | In-place removal could delete the wrong receipt on 32-bit targets | by construction (64-bit host) | `8bb3f904` |
| B7 | A parked ACK dropped with its ending transport | not a defect | — (the delivery stays and is resent on the replacement) |
| B8 | A refused step cleared the untaken batch of the last applied step | yes | `8a129c69` / `67ce4eaf` |
| B9 | A reactor pool that failed to start left workers running | yes | `2284a096` / `f49bc909` |
| B10 | `SeqMap` default insertion never grows its ring | documented | `f7ec79ec` (behaviour unchanged) |
| B11 | A shard past its shutdown deadline still journalled `stopped` | yes | `469cb133` / `3e8c6fb4`; residuals `db3408b6` / `e28990c3`, `186515b8` / `bd1db4d1` |

## A1. Raspberry Pi 5, matched rates, old generator

Six alternated passes per configuration, 9 s runs, a 5 s `perf stat -p`
window 2.5 s after the broker appears, broker on CPUs 0–2 unless said,
generator and perf on CPU 3. Per delivery = counter / (deliveries/s × 5 s).
A run is void if fewer than 99 % of the scheduled publications were
submitted or if any page was swapped during it (30 of 315 runs voided, all
for pages swapped in by other processes). Mosquitto 2.1.2, `persistence
false`. Configurations: (a) Mosquitto; (b) `e28990c3`, 2 I/O threads;
(c) `b549dc03` (empty reads removed), 2 I/O threads; (d) the same, 1 I/O
thread; (e) single-owner prototype `fe2a051e`, `--io-threads 0`, CPU 0
only.

| Per delivery | (a) | (b) | (c) | (d) | (e) |
| - | -: | -: | -: | -: | -: |
| **4:1 at 5,000/s** task-clock µs | 18.2 | 58.8 | 58.2 | 54.0 | 41.4 |
| cycles user / kernel | 8,956 / 29,822 | 52,770 / 66,846 | 53,047 / 65,502 | 47,692 / 61,329 | 51,702 / 43,172 |
| instructions user | 10,516 | 49,921 | 49,361 | 49,252 | 56,541 |
| syscalls / futex / context switches | 10 / 0 / 1.38 | 20 / 5.98 / 5.99 | 16 / 5.98 / 5.98 | 16 / 5.98 / 5.99 | 16.9 / 0 / 1.00 |
| recvfrom (EAGAIN) / epoll_pwait / epoll_ctl | read 2 / 2 / 4 | 8 (6) / 3 / 0 | 4 (2) / 3 / 0 | 4 (2) / 3 / 0 | 4 (2) / 10.9 / 0 |
| p99 ms (from submission) | 0.03 | 0.07 | 0.07 | 0.06 | 0.05 |
| **4:1 at 10,000/s** task-clock µs | 18.0 | 56.2 | 55.2 | 53.3 | 40.6 |
| **32:1 at 20,000/s** task-clock µs | 18.0 | 56.2 | 54.9 | 53.7 | 41.9 |
| **32:1 at 40,000/s** task-clock µs | 17.7 | 47.3 | 45.1 | 39.1 | 25.0 |
| **fan-out 1×4 at 10,000/s** task-clock µs | 5.4 | 12.7 | 12.2 | 10.4 | 10.9 |

Ratios to (a), task-clock: (b) 3.23, 3.12, 3.11, 2.67, 2.35; (d) 2.96,
2.96, 2.98, 2.21, 1.93; (e) 2.27, 2.25, 2.32, 1.41, 2.02 (shapes in the
order of the table). Mosquitto pinned to CPU 0 alone gives 0.99–1.01 of
(a).

The threaded build pinned to one core (round 5, `d4aca229`, six passes,
same method with `strace` for the syscall group): 3.85x and 3.89x at 4
pairs (5,000 and 10,000/s), 2.72x at 32:1 at 20,000/s and 1.43x at
40,000/s, where one core is close to its limit; at 4 pairs it makes 8.8
context switches per delivery against 5.9 on three cores.

Saturation on the same host (old generator, 5 s, four alternated passes):

| Case | `b549dc03`, 2 I/O threads | single-owner | Mosquitto |
| - | - | - | - |
| 4:1:300000 | 113,138/s, 15.04 µs, p99 1.47 ms | 105,817/s, 9.43 µs, 0.46 ms | 178,013/s, 5.61 µs, 1.80 ms |
| 32:1:200000 | 99,830/s, 17.79 µs, 4.61 ms | 80,333/s, 12.42 µs, 5.41 ms | 158,913/s, 6.32 µs, 15.64 ms |
| 128:1:150000 | 71,327/s, 25.26 µs, 18.87 ms | 56,629/s, 17.76 µs, 20.52 ms | 132,401/s, 7.61 µs, 63.83 ms |
| fan-out 1×16 q1 at 240,000 | 189,934/s, 6.73 µs, 3.21 ms | 171,042/s, 5.80 µs, 2.41 ms | 390,125/s, 2.56 µs, 0.86 ms |

After G1 and G3 (`0087dd93`), same matched protocol (six U passes):
4:1 at 5,000/s 57.8 µs (3.17x Mosquitto with 2 I/O threads, 2.97x with
one), 4:1 at 10,000/s 54.6 µs (3.01x / 2.93x), 32:1 at 20,000/s 54.9 µs
(3.08x / 3.01x), 32:1 at 40,000/s 46.4 µs (2.62x / 2.14x), fan-out 1×4
12.6 µs (2.32x / 2.08x). Head `4e35bd24`, one pass only: 2.95x (2 I/O
threads) and 2.88x (one) at 4:1 at 5,000/s; 2.89x and 2.88x at 32:1 at
20,000/s.

## A2. Raspberry Pi 5, where the coordinator's instructions go

`perf record -e instructions:u -c P -e cycles:u -c P -g -t <coordinator>`,
5 s window, old generator. Each sample is classed by the first frame from
the leaf up: C (core, codec, planning), B (store, writer, sink, outbox,
effects), T (queues and hand-off to the I/O threads); a stack that reaches
the served loop without a match is A, the work every pass pays. User
instructions per delivery (cycles in brackets), threaded build `d4aca229`:

| Case | Total | A per pass | C per message | B store/effects | T hand-off |
| - | -: | -: | -: | -: | -: |
| 4:1 at 5,000/s, 2 I/O threads | 42,064 (42,656) | 17,568 (15,480) | 14,072 (16,160) | 9,192 (9,224) | 1,232 (1,792) |
| 32:1 at 20,000/s, 2 I/O threads | 43,040 (40,392) | 17,712 (15,072) | 13,952 (14,464) | 10,232 (8,872) | 1,144 (1,984) |
| 4:1:300000, saturated | 30,594 (18,671) | 4,809 (3,038) | 16,480 (9,111) | 8,312 (5,573) | 994 (949) |
| 32:1:200000, saturated | 30,036 (24,042) | 4,865 (3,853) | 15,968 (11,491) | 8,380 (7,800) | 824 (897) |

A at 4:1 at 5,000/s by first frame: `drain_inputs` own code 5,928
(saturated 3,567), `connections_at` and its closure 3,160 (503),
`Wake::wait` 1,624 (0), clock reads about 2,300 (13), served loop 1,216
(13), `hold_wakes` atomic swap 1,096 (3). With the measurement-only
counters of a scratch build (never committed): 5.98 coordinator passes per
delivery at 4:1 at 5,000/s, 2.99 of them without progress; 0.07 at
saturation. An empty pass of an idle broker costs about 3,000 user
instructions.

Same classification on `431b1abd` (after G3, before C3/C2): total 36,772,
A 11,784, C 14,521, B 9,362, T 1,105.

Single-owner loop (`fe2a051e`, `--io-threads 0`, CPU 0; S is the socket
pass `inline_drive`):

| Case | Total | S socket pass | A per pass | C | B |
| - | -: | -: | -: | -: | -: |
| 4:1 at 5,000/s | 55,152 (54,928) | 12,112 (12,160) | 17,792 (14,792) | 14,864 (16,880) | 10,384 (11,096) |
| 32:1 at 20,000/s | 59,536 (54,224) | 10,256 (11,488) | 21,696 (15,968) | 16,936 (16,368) | 10,648 (10,400) |
| 4:1:300000, saturated | 32,545 (18,608) | 2,802 (1,989) | 4,699 (2,961) | 16,699 (8,999) | 8,345 (4,659) |

Stage counts per delivery at 4:1 at 5,000/s (hardware execution
breakpoints, one per run, because this kernel has no uprobes): 7.09
coordinator passes, 2.96 idle waits, 8.00 socket turns of which 4 make
progress, 10.20 `epoll_pwait` of which 9.20 with a zero timeout and 8.20
returning nothing, 4.00 `recvfrom` (2.00 EAGAIN), 1 `sendto`, 1 `writev`,
16.2 syscalls, no futex, 1.00 context switch, 47.9 `clock_gettime` calls
(about 5,700 user instructions), 5.41 `malloc`.

## A3. Atom C2750

Generator v2 `4d17d5be` with `--window 8` for every broker (equal
effective windows), four alternated passes, only valid runs, latency from
the scheduled time. Mosquitto 2.1.4. Threaded = `perf/lot12-fair`
`2a7129a0`; single-owner = `07251172`; PGO = the PGO build of `138095d4`.

| Shape @ rate | Mosquitto | threaded, 2 I/O | 1 I/O | single-owner | PGO threaded |
| - | - | - | - | - | - |
| 4:1 @ 3,750/s | 109.6 µs, p99 0.25 ms | 243.9 (2.23x), 0.43 | 224.8, 0.36 | 183.9 (1.68x), 0.33 | 215.1, 0.38 |
| 4:1 @ 7,500/s | 85.2, 0.17 | 213.9 (2.51x), 0.38 | 197.9, 0.28 | 133.3 (1.56x), 0.53 | 194.0, 0.31 |
| 16:1 @ 5,000/s | 103.3, 0.24 | 233.1 (2.26x), 0.39 | 216.8, 0.34 | 175.0 (1.69x), 0.33 | 209.7, 0.40 |
| 32:1 @ 5,250/s | 103.3, 0.24 | 236.8 (2.29x), 0.43 | 221.9, 0.35 | 175.4 (1.70x), 0.35 | 209.5, 0.40 |
| fan-out 1×4 @ 1,850/s | 55.8, 0.36 | 136.9 (2.45x), 0.52 | 113.2, 0.51 | 98.7 (1.77x), 0.46 | 118.3, 0.48 |

Generator v2 `5e108bfd` (two generator threads), `perf/lot12-integration`
`026c04f9`, window 8, three alternated passes, all runs valid:

| Shape @ rate | Mosquitto | integration, 2 I/O | 1 I/O | PGO, 1 I/O |
| - | - | - | - | - |
| 4:1 @ 5,000/s | 92.2 µs, p99 0.197 ms | 235.5 (2.55x), 0.399 | 214.5 (2.33x), 0.294 | 186.1 (2.02x), 0.285 |
| 4:1 @ 12,000/s | 72.4, 0.163 | 183.7 (2.54x), 0.590 | 150.0 (2.07x), 0.438 | 133.9 (1.85x), 0.330 |
| 32:1 @ 6,000/s | 100.0, 0.210 | 225.5 (2.26x), 0.373 | 206.4 (2.06x), 0.326 | 183.7 (1.84x), 0.314 |
| 32:1 @ 14,000/s | 70.1, 0.239 | 171.0 (2.44x), 3.385 | 136.3 (1.95x), 4.612 | 114.7 (1.64x), 1.312 |

Saturation, same campaign (40,000/s offered, two passes): 4 pairs
Mosquitto 25.2k/s at 39.7 µs, 2 I/O threads 16.9k/s at 84.4 µs, 1 I/O
thread 17.7k/s at 77.6 µs, PGO 40.0k/s (the whole offered rate) at
48.6 µs; 32 pairs 28.4k/s at 35.3, 26.7k/s at 64.2, 24.7k/s at 59.2, PGO
40.0k/s at 49.3.

Threaded build at the matched rate, per delivery (perf counters, `lot12-s1`
normal and PGO builds, old generator, 3 passes; the rates are above that
generator's valid range on this host, so read the shape, not the level):
syscalls 12.4 against Mosquitto's 8.95, of which 7.43 `recvfrom` (5.79
EAGAIN), 0.59 eventfd writes, 0.58 futex; voluntary sleeps 1.12 per
delivery (coordinator 0.12, each I/O thread about 0.5). In a cycles profile
of the PGO build at 4:1 at 15,000/s each I/O thread spends 87 % of its
samples in the kernel.

## A4. Xeon VM

Four vCPU KVM guest, Xeon at 2.10 GHz, shared host, no PMU. Old generator,
QoS 1, 256 B, generator on CPU 3, six alternated passes, CPU from
`/proc` (user + system, all threads). Mosquitto 2.1.4 from the pinned
archive.

Lot 11 `51177ef2`, 28 November:

| Configuration | 4p @ 20k | 32p @ 20k | 4p @ 40k | 32p @ 40k |
| - | -: | -: | -: | -: |
| Mosquitto, CPUs 0–2 | 15.5 | 16.0 | 12.9 | 12.8 |
| 2 I/O threads, CPUs 0–2 | 59.3 (3.82x) | 61.0 (3.80x) | 41.2 (3.20x) | 41.3 (3.22x) |
| 1 I/O thread, CPUs 0–2 | 53.3 (3.44x) | 54.5 (3.40x) | 35.8 (2.78x) | 34.8 (2.72x) |
| 2 I/O threads, CPU 0 | 42.2 (2.72x) | 43.9 (2.74x) | one core saturated | one core saturated |

Rate curve, 4 pairs, 2 I/O threads: 62.6 µs at 20k, 42.6 at 40k, 32.9 at
60k, 26.6 at 80k, 18.7 at 120k, 16.0 at 160k (saturated); Mosquitto 16.4,
14.0, 11.5, 8.7, 7.6, 6.8. At 4 pairs and 20,000/s, per thread: the
coordinator 24.6 µs (15.3 user, 10.7 system, 1.43 sleeps), each I/O thread
17 µs (about 3.5 user, 13.5 system, 1.40 sleeps); Mosquitto 15.0 µs in all
(5.0 user, 10.2 system, 1.65 sleeps).

Lot 12, 29 November (A = `perf/lot12-fair` `2a7129a0`, B = single-owner
`07251172`, C = `8620d8d6`):

| Configuration | 4p@10k | 4p@20k | 4p@40k | 32p@10k | 32p@20k | 32p@40k |
| - | - | - | - | - | - | - |
| Mosquitto | 21.0 | 19.0 | 14.5 | 22.6 | 19.4 | 14.6 |
| A, 2 I/O | 86.5 (4.12x) | 66.7 (3.51x) | 43.2 (2.98x) | 88.6 (3.92x) | 66.2 (3.42x) | 43.4 (2.96x) |
| A, 1 I/O | 81.9 (3.90x) | 56.7 (2.99x) | 36.3 (2.50x) | 82.4 (3.64x) | 57.9 (2.99x) | 36.3 (2.49x) |
| C, 2 I/O | 88.9 (4.23x) | 65.7 (3.46x) | 44.4 (3.06x) | 89.2 (3.95x) | 65.7 (3.39x) | 44.3 (3.03x) |
| B, 1 CPU | 37.8 (1.80x) | 29.6 (1.56x) | 21.1 (1.45x) | 40.1 (1.77x) | 31.3 (1.62x) | 22.2 (1.52x) |
| B, 3 CPUs | 39.4 (1.88x) | 30.3 (1.59x) | 21.8 (1.50x) | 40.9 (1.81x) | 32.0 (1.65x) | 22.1 (1.51x) |

At 4p@20k, user / system µs, sleeps per delivery, p50/p99 ms (from
submission): Mosquitto 5.0 / 14.1, 1.76, 0.03/0.60; A with 1 I/O thread
23.1 / 35.0, 2.17, 0.07/0.53; B on one CPU 20.1 / 10.0, 1.37, 0.03/0.32.
Saturation (deliveries/s and µs, 4 then 32 pairs): Mosquitto 151k (5.8) /
153k (6.0); A 2 I/O 141k (14.3) / 148k (15.5); A 1 I/O 141k (12.8) / 146k
(12.2); B 122–124k (8.0) / 117–124k (8.0–8.5).

## A5. PGO on the Atom, held-out shapes

`tools/build_pgo_dist.sh` at `138095d4` (clean tree, rebuild check: identical
bytes), against the normal build of `304a15f2`, six alternated passes, each
broker at its own saturation unless marked.

| Shape | Normal µs | PGO µs | PGO/normal (per-pass range) |
| - | -: | -: | - |
| trained 4:1:300000 | 62.34 | 41.93 | 0.673 (0.618–0.692) |
| trained 32:1:200000 | 64.48 | 43.66 | 0.677 (0.650–0.695) |
| H1 pairs 16 | 65.79 | 41.87 | 0.636 |
| H2 pairs 128 | 135.86 | 123.38 | 0.908 |
| H3 pairs 8, 1 KiB | 69.84 | 44.29 | 0.634 |
| H4 QoS 0 pairs 16 (offered rate met) | 12.61 | 11.79 | 0.935 |
| H5 fan-out 1×4 q1 | 37.08 | 24.69 | 0.666 |
| H6 slow-sub-q1 | 49.62 | 37.17 | 0.749 |
| H6 churn-q1 | 76.82 | 64.77 | 0.843 |
| H6 mixed-256b-64k, at saturation | 59.35 | 78.38 | 1.321, retracted (section 3e of the report) |
| H6 mixed-256b-64k, both at 20,000/s | 127.36 | 116.94 | 0.918 |
| H7 durable pairs 16 | 818.13 | 781.68 | 0.955 |
| H8 log pairs 16 | 70.56 | 56.58 | 0.802 |
| H8 log fan-out 1×4 | 46.90 | 36.11 | 0.770 |
| H9 mTLS pairs 16 | 79.88 | 47.84 | 0.599 |
| H10 perf gate, qos1 pairs x1 / x8 | 133.82 / 159.82 | 112.52 / 142.30 | 0.834 / 0.891 |
| H11 QoS 2 inbound, 32 deep | 194 | 163 | 0.84 |

## A6. Instruction counts along the main line (Pi)

`tools/count_broker_instructions.sh --shape qos1-pairs --clients 1 <bin> 3
20000` (median of three plays) and `--clients 8 <bin> 2|4 4000` (mean).
Reference builds were rebuilt in separate worktrees and are not
byte-identical to earlier ones (paths in panic strings), so read steps of
less than 0.3 % as noise.

| Build | c1 (Ir) | c8 (Ir) |
| - | -: | -: |
| `f4275423` (Lot 11 with the audit fixes) | 705,955,076 | 1,103,209,703 |
| `0d2b78bf` (C0) | 696,552,672 | 1,102,155,792 |
| `0d2513f3` (C1) | 689,105,814 | 1,091,524,199 |
| `7d334bd8` (unit-variant comparison) | 676,532,863 | 1,071,428,176 |
| `a9c64e13` (removed operation dropped in place) | 672,413,101 | 1,064,505,955 |
| `08148dff` (`#[inline]`/`#[cold]` on `SeqMap`) | 665,603,676 | 1,049,162,452 |
| `44c204b2` (`Recipe::check`) | 661,549,481 | 1,039,134,684 |
| `e28990c3` (end of round 4, rebuilt) | 656,979,360 | 1,030,338,467 |
| `81c6e759` (recipe moved once) | 654,798,605 | 1,026,203,461 |
| `4abea1ef` (settled wait, G3) | 645,580,727 | 1,019,091,247 |
| `ab68f460` (clock reads) | 640.6 M | 1,014.8 M |
| `fe01b298` (Keep Alive sweep) | 639.8 M | 1,016.8 M |

From the audited Lot 11 to the head: −9.4 % (c1) and −7.8 % (c8).

## A8. Saturation-path steps on the Pi

Judged on callgrind Ir of the gate shapes and on `perf stat` at 4:1:300000
and 32:1:200000 (three alternated passes per event group), each against
the previous kept step. Kill line: 0.3 % of instructions, or no time gain
beyond the noise floor.

| Change | Where | At saturation | At matched rate | Verdict |
| - | - | - | - | - |
| C0 no second `recv` after a short read | `0d2b78bf` | syscalls −17 %, task-clock −1.6 % (Pi); about nil on the Atom | — | kept |
| C1 discard slab rows in place | `0d2513f3` | Ir −1.0 %, task-clock −1.1..−1.6 % | — | kept |
| C2 receipt scan early stop | `a1086f79`, reverted `02bc3d6d` | Ir +0.16 / −0.20 %, noise | — | killed |
| `SeqMap` default insertion grows its ring | `c0fa91bd`, reverted | task-clock +2.8 % at 32 pairs | — | killed |
| C3 outline the cold arms of `drain_inputs`, `try_submit`, `connections_at` (R9) | `adca864e` … `f1490c2b` | iTLB −17 / −25 %, CPU unchanged | — | kept (no regression) |
| C4 box the cold fields of a delivery row | `0dca20c1`, reverted | inside the 3–6 % floor | — | killed |
| LLVM inline threshold 400 / 750 | experiment | Ir −0.6..−3.6 %, time −1..−2 %, text +22 % at 750 | — | not adopted |
| Unit-variant comparison of a delivery phase | `7d334bd8` | Ir −1.46 % | — | kept |
| `SmallIndexSet` spill arms, recovery cost in its own function | reverted `8ab8b439`, `c930d25f` | Ir +0.15 / +0.28 % | — | killed |
| Fewer by-value copies (`drain_inputs` input, removed operation) | `f96001b2`, `a9c64e13` | Ir −0.31 %, −0.68 % | — | kept |
| Overflow checks off | experiment | Ir −0.7..−1.7 %, no time effect | — | not adopted |
| `#[inline]`/`#[cold]` on `SeqMap`, `FlatMap`, `Recipe::check` | `08148dff`, `dac71884`, `44c204b2` | Ir −1.28, −0.28, −0.33 % | — | kept |
| The same on `SmallIndexSet`/`BoundedSlab` and `Owner::cost` | reverted `96d2cd4d`, `770ce900` | Ir −0.01 %, −0.19 %, inside the spread | — | killed |
| `OriginOpTable` appends inline, the rest cold | `63525cba` | Ir −0.78 % / −0.34 % | — | kept |
| Outline the `FrameBytes` spill, the locked output pop, the counted lane room | `bb0d16e0` | Ir −0.02 % / −0.50 %, `memcpy` 21.0 → 19.2 per message | — | kept |
| Inline `Draft::emit`, `FrozenRecipe::freeze`; outline the codec's non-ASCII check | reverted `9a420236`, `2a5d9aff` | Ir −0.21 %, −0.15 %, inside the spread | — | killed |
| Immediate reply of a synchronous store result | `5327001f`, reverted `f1327919` | Ir +0.42 %, cycles +1.5 % | — | killed (correct, a loss) |
| A recipe moved once into its `Arc` | `81c6e759` | Ir −0.33 %, `memcpy` 19.3 → 17.4 per message | — | kept |

## A7. Verification of the heads

As reported by the runs:

- `4e35bd24` (Pi): fmt and clippy clean in both configurations; workspace
  tests 87 suites, 1,554 passed, 0 failed, 1 ignored; `--features test-hooks`
  17 suites, 418 passed, 1 ignored; `models/check_models.py` clean; perf gate
  against the audited build passes (qos1 pairs 1.003 / 0.973).
- `perf/lot12-integration` (Atom, verified at `de47b5e8`, later heads change
  tools only): fmt, clippy, workspace tests, models, `validate`,
  `test_perf_gate.py` 12 and `test_perf_gate_v2.py` 50 pass; the six files of
  `proofs/credits/BODY.sha256` are unchanged. `--features test-hooks` fails
  `fanin_16x1_qos1_zero_refusals_and_fast_drain_in_{volatile,log}_mode`
  (10.8 s and 8.04 s against an 8 s bound, all messages delivered), as on
  plain `8620d8d6` on that host. `at_capacity_fresh_open_and_detached_resume_share_one_log_group`
  failed once in a full run on the Atom and passed alone.
- `perf/lot12-s1b`: only the store crate's suites were run.
