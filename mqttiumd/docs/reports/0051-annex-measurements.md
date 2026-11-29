# Annex to report 0051: the long tables

Draft of 29 November 2026, amended the same evening with the single-owner
results (A9–A11), with report [0051](0051-lot12-cpu-below-saturation.md). Every table below names its
host, binaries, generator and number of passes. "Old generator" is the
pairs driver of `tools/arm64_bench/` as it stands on
`perf/lot12-cpu-profile`; "generator v2" is the one of
`tools/bench-gen-v2` (section 9 of the report). CPU is broker CPU per
delivery, all threads. The raw outputs stay outside the repository.

## A0. Audit and review findings

Section 2 of the report; the behaviour changes and the open points follow
the table. A failing test was committed first, then the fix;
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

**Behaviour changes introduced by these fixes.** A journal that lost a
record now fails the run: both ends of `run` return `events_unavailable`
and no clean `stopped` is journalled (B5). This also applies to records
that were previously ignored on purpose (`log_checkpoint_saved`,
`volatile_snapshot_saved`, `session_clock_checkpoint`) and to rotation I/O
at the maximum log size. A shard past its deadline is an incomplete
shutdown with code `shard_deadline`, and a joined shard's fault is still
journalled (B11). A closed acceptor lane under a stop is the stop (B4). A
QoS 0 item that cannot be taken at shard stop is shed with its
`qos0_dropped` entry (R5). A header-only or stale-base v1 `.mlog` now
opens, as record 0068's compatibility paragraph says (A6). A nonzero header
that contradicts its own v2 footer is refused instead of truncated (R3).
The packed reactor generation saturates instead of wrapping (A11).

**Open.** A9 (a forged footer in a payload; widened by the A2 fix, which
now refuses where it truncated), a question for record 0068. Record 0068's
line 18 ("legacy v1 files are refused") is broader than the code after A6.
B7 was argued, not tested. B3 is guarded, but `MShardDetach` does not model
the effect box. `RetainedOutput` (B2) is covered by no model.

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
breakpoints, one per run, because this kernel has no uprobes; the one-pass
loop is compared in A11): 7.09
coordinator passes, 2.96 idle waits, 8.00 socket turns of which 4 make
progress, 10.20 `epoll_pwait` of which 9.20 with a zero timeout and 8.20
returning nothing, 4.00 `recvfrom` (2.00 EAGAIN), 1 `sendto`, 1 `writev`,
16.2 syscalls, no futex, 1.00 context switch, 47.9 `clock_gettime` calls
(about 5,700 user instructions), 5.41 `malloc`.

A ranked estimate of the removable per-pass costs of this loop (clock reads
5.3k, peer sweep 4.2k, served-loop bookkeeping 3.8k, confirming turns
2.5k, harvest poll 2.4k: about 18.2k of the 22.6k excess) was an estimate,
not a measurement. The one-pass loop removed the clock, bookkeeping and
harvest items (A11); the "peer sweep" item did not hold on that code
(`connections_at` visits only ready and pending peers; its cost is per
visit, about 5.3k inclusive per delivery of which 2.0k is useful packet
work).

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
samples in the kernel; against saturation, user instructions per delivery
rise 21 %, user IPC falls from 0.58 to 0.36, kernel cycles grow 3.6x and
syscalls go from 2.6 to 11.6 per delivery.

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
- `perf/lot12-integration` at `731ac830` (the merge of the main line up to
  `4e35bd24`): not verified by itself; the final verification of the lot
  is in progress on `lot12-final`.
- `exp/lot12-one-pass-owner` (Atom, release build, after each of
  `bdb24df9`, `a72b666f`, `34703d7b`): `--test single_owner` 7/7; with
  `MQTTIUMD_TEST_BROKER_ARGS="--io-threads 0"`, `volatile_mode` 1/1,
  `qos2_pubrel_order` 7/7, `session_wire` 2/2; `cargo fmt --check` clean;
  clippy, full suites and models not run. The debug build fails the two
  flood tests for the threaded and single-owner modes alike on the Atom
  (p99 101–115 ms against a 50 ms bound). Pi, `3a2e495a` with E3b and E3c
  on: `single_owner` 6 passed, 1 failed (the quiet peer beside a flood,
  PINGREQ p99 120 ms), bisected to E3b; with E3c only that test passes in 3
  of 3 runs;
  `qos2_pubrel_order` and `session_wire` with `--io-threads 0` pass. The
  file was not re-run as a whole after `b6532fd2`.

## A9. The single-owner mode at matched rates and at saturation

Section 5 of the report. Old generator unless said; CPU is broker CPU per
delivery, all threads; ratio to Mosquitto of the same session.

**Xeon VM, evening of 29 November**, six alternated passes, CPU from
`/proc`. A = `perf/lot12-fair` `2a7129a0` (threaded), B = the prototype
`07251172`, D = the one-pass loop `34703d7b`; the morning campaign of the
same day is A4.

| Configuration | 4p@10k | 4p@20k | 4p@40k | 32p@10k | 32p@20k | 32p@40k |
| - | - | - | - | - | - | - |
| Mosquitto | 20.0 | 19.6 | 14.8 | 22.0 | 19.4 | 15.0 |
| A, 1 I/O | 81.5 (4.07x) | 57.7 (2.95x) | 37.0 (2.50x) | 81.7 (3.71x) | 57.5 (2.97x) | 36.7 (2.44x) |
| B, 1 CPU | 36.2 (1.81x) | 30.5 (1.56x) | 21.5 (1.46x) | 40.3 (1.83x) | 32.0 (1.65x) | 22.7 (1.51x) |
| D, 1 CPU | 33.2 (1.66x) | 28.3 (1.44x) | 20.7 (1.40x) | 33.9 (1.54x) | 29.0 (1.50x) | 21.5 (1.43x) |
| D, 3 CPUs | 36.4 (1.82x) | 27.8 (1.42x) | 20.5 (1.38x) | 34.6 (1.57x) | 29.4 (1.52x) | 21.5 (1.43x) |
| D, 1 I/O (control) | 81.7 | 57.3 | 36.1 | 81.5 | 57.1 | 36.1 |

D against B: −4 % to −16 %; the 10k cells are noisy (29.6–37.5 µs). p50 /
p99 at 4p@20k (from submission): Mosquitto 0.03 / 0.42 ms, A 0.07 / 0.66,
D 0.03 / 0.36. Linear fit of CPU per delivery against sleeps per delivery:
B 9.8 µs per wake + 20.1 per delivery, D 7.3 + 19.1, Mosquitto 5.0 + 11.8;
sleeps per delivery D 1.4–1.9, Mosquitto 1.7–1.8. Above Mosquitto at 10k:
about 4.3 µs from the wakes, 7.3 µs from per-delivery work. The `/proc`
user/system split is attributed at the scheduler tick; the fit uses total
CPU. Ceilings (deliveries/s, µs per delivery, 4 then 32 pairs): D on one
CPU 133k (7.4) / 126k (7.9); A with 1 I/O thread on three CPUs 137k (12.8)
/ 149k (12.1); Mosquitto 148k (6.3) / 149k (6.4). In the morning
campaign: B 122–124k (8.0) / 117–124k (8.0–8.5) against A 141k / 146–148k.

**Raspberry Pi 5**, one pass per cell (a U run for CPU and an S run for
syscalls; p99 from the U run, the S run's in brackets), Mosquitto and the
threaded build on CPUs 0–2, single owner on CPU 0. Threaded = `4e35bd24`
with one I/O thread; prototype = `fe2a051e`; one-pass = `34703d7b`
(round 9); E3 = `3a2e495a` with E3b and E3c on, and its hand-made PGO
build (round 10). Task-clock µs per delivery:

| Case | Mosquitto | Threaded, 1 I/O | Prototype | One-pass | E3 | E3, PGO |
| - | -: | -: | -: | -: | -: | -: |
| 4:1 @ 5k, round 9 | 19.2 | 57.0 (2.96x) | 44.4 (2.31x) | 40.1 (2.08x) | — | — |
| 4:1 @ 10k, round 9 | 18.6 | 53.0 (2.86x) | 41.1 (2.21x) | 38.9 (2.10x) | — | — |
| 32:1 @ 20k, round 9 | 19.3 | 54.1 (2.81x) | 41.7 (2.16x) | 40.0 (2.07x) | — | — |
| 32:1 @ 40k, round 9 | 17.9 | 38.3 (2.15x) | 25.0 (1.40x) | 25.0 (1.40x) | — | — |
| 4:1 @ 5k, round 10 | 18.5 | 57.3 (3.10x) | — | 40.3 (2.18x) | 40.1 (2.17x) | 28.8 (1.55x) |
| 4:1 @ 10k, round 10 | 18.9 | 54.7 (2.89x) | — | 39.9 (2.11x) | 38.9 (2.06x) | 27.9 (1.47x) |
| 32:1 @ 20k, round 10 | 18.3 | 55.3 (3.03x) | — | 39.9 (2.18x) | 39.3 (2.15x) | 29.0 (1.59x) |
| 32:1 @ 40k, round 10 | 18.2 | 37.8 (2.07x) | — | 25.0 (1.37x) | 25.0 (1.37x) | 23.0 (1.26x) |

At 4:1 @ 5k, round 10: user / kernel instructions per delivery Mosquitto
10,521 / 31,055, threaded 43,613 / 72,629, one-pass 41,756 / 37,221, E3
38,662 / 37,793, E3 PGO 33,235 / 37,945; syscalls 10, 20, 6, 6, 6;
context switches 1.52, 5.93, 1.85, 1.98, 1.99; p99 0.03, 0.18 [0.07], 0.07
[0.05], 0.06 [0.05], 0.04 [0.04] ms. With E3c only (the default after
`b6532fd2`), add about 0.3 µs and 1.5k user instructions at 4:1 @ 5k; the
PGO build with E3c only measured 29.1 µs (1.57x). Single-run p99 values
are noisy (a threaded U run of 1.42 ms against 0.07 in its S run). A few
runs saw 1–5 pages swapped in, none out; they were kept.

Saturation, one 5 s run each (deliveries/s, µs per delivery, p99 ms):

| Case | Mosquitto | Threaded, 1 I/O | Prototype | One-pass | E3 | E3, PGO |
| - | - | - | - | - | - | - |
| 4:1:300000 | 181,245, 5.52, 1.56 | 146,897, 12.29, 0.33 | 104,937, 9.51, 0.50 | 108,304, 9.21, 0.48 | 108,932, 9.16, 0.47 | 132,406, 7.54, 0.39 |
| 32:1:200000 | 161,946, 6.19, 13.96 | 114,259, 14.69, 2.82 | 83,919, 11.92, 3.88 | 91,696, 10.91, 3.21 | 92,946, 10.76, 3.20 | 100,279, 9.97, 3.06 |

**Atom C2750, evening**, generator v2 `5e108bfd` (two threads on CPUs
4–5, window 8, per-message writes), one pass per cell, all runs valid,
latency from the scheduled time. Integration = `026c04f9` with one I/O
thread on CPUs 0–2; prototype = `07251172`; op1 = the one-pass loop
(`bdb24df9`); op2 = with the short-read rule (`a72b666f`); single owner on
CPU 0. CPU µs per delivery, p50 / p99 ms:

| Shape @ rate | Mosquitto | Integration, 1 I/O | Prototype | op1 | op2 | op2, PGO |
| - | - | - | - | - | - | - |
| 4:1 @ 5k | 93.4, .123/.418 | 212.5 (2.28x), .220/.821 | 173.8 (1.86x), .189/.290 | 169.5 (1.82x), .190/.290 | 162.8 (1.74x), .185/.286 | 129.0 (1.38x), .139/.209 |
| 4:1 @ 12k | 73.1, .124/.166 | 149.9 (2.05x), .230/.459 | saturated | saturated | saturated, .727/1.250 | saturated, .406/.718 |
| 32:1 @ 6k | 100.7, .120/.215 | 206.3 (2.05x), .213/.313 | 161.5 (1.60x), .218/.417 | 160.2 (1.59x), .218/.545 | 158.7 (1.58x), .218/.423 | 133.1 (1.32x), .140/.240 |
| 32:1 @ 14k | 70.0, .167/.265 | 136.4 (1.95x), 2.925/4.690 | saturated | saturated | saturated, 8.39/12.7 | saturated, 4.08/6.54 |

"Saturated": CPU per delivery is exactly one core per rate (83.3 µs at
12k, 71.4 µs at 14k) and the queue grows; the generator still marks those
runs valid. The one-pass loop on CPUs 0–2 changes nothing (one thread). A
second pass of the PGO build: 1.36x at 4:1 @ 5k, 1.30x at 32:1 @ 6k (op2
1.69x and 1.56x). The PGO build of op2 used `tools/build_pgo_dist.sh` with
the manifest switched to `--io-threads 0` for its nine non-TLS shapes
(mTLS shapes kept at 2 I/O threads), `--allow-dirty`; the manifest change
is not committed and no held-out gate was run. Saturation (offered 40k/s,
one pass): integration 17,388/s at 78.4 µs and 28,032/s at 55.8 µs; op2
10,740/s at 93.0 µs and 13,520/s at 74.0 µs (−38 % / −52 %). The 2–6 %
differences between the single-owner variants are within this host's
run-to-run noise (about 3–5 %).

## A10. Callgrind of the one-pass coordinator (Xeon VM)

`34703d7b`, `--io-threads 0`, coordinator instructions per delivery: 33.1k
saturated and 45.6k at 1,000/s with wakes; Mosquitto 9.7k and 9.8k. The
run's figure of about 14.6k instructions per wake is consistent with these:
it is the instructions added per delivery between the two rates (+12.5k)
divided by the 0.84 wakes per delivery of the 1,000/s run, which gives
about 14.9k from the rounded figures above, within 2 %. Inclusive entries at saturation:

| Entry | Instructions per delivery |
| - | -: |
| `turn_at` | 30.6k |
| `drain_inputs` (core inlined: 23.5k) | 27.4k |
| `Outbox::dispatch_immediate` | 8.6k |
| `Sink::try_submit` | 7.6k |
| `plan_change` | 6.7k |
| `apply_draft` | 6.5k |
| `apply_change` | 4.7k |
| `memcpy` (113 calls of about 30 instructions: callers `drain_inputs` 15, `dispatch_immediate` 12, `SmallIndexSet` 10, `freeze` 4) | 3.4k |
| `connections_at` | 3.2k |
| volatile store apply | 3.2k |
| `plan_packet` | 2.7k |
| `plan_admission` | 2.5k |
| `plan_result` | 2.5k |
| `inline_drive` | 2.4k |
| `Task::turn` | 2.3k |
| store control path (1.2k from `snapshot.rs` on the per-delivery path) | 1.7k |

Growth from 20,000/s to 1,000/s (+12.2k): `inline_drive` +4.8k
(`Task::turn` +3.6k through `plan_read`, `ScratchSource::read`,
`flush_reports`); `turn_at` outside `drain_inputs` +4.7k (`connections_at`
+2.7k, `writer_results` +1.2k); effects path +1.2k; store control +0.8k;
`Instant` arithmetic +0.6k (about 20 instructions per wake). On the Pi
(round 10), the per-message core work of the same loop is `drain_inputs`
23.7k inclusive, of which `dispatch_immediate` 7.3k, `apply_draft` 3.5k,
`step_in_place` 3.4k, `plan_admission` 1.9k, `plan_change` 1.6k: about
70 % of the user instructions.

## A11. Inside the single-owner loops

**Pi, 4:1 at 5,000/s**, coordinator thread, `instructions:u` per
delivery, classes of A2 (S the socket pass, A per-pass fixed, C useful, B
store, outbox and effects):

| Build | Total | S | A | C | B |
| - | -: | -: | -: | -: | -: |
| Prototype `fe2a051e` | 55,152 | 12,112 | 17,792 | 14,864 | 10,384 |
| One-pass `34703d7b` | 41,776 | 7,826 | 10,754 | 14,443 | 8,754 |
| Prototype, saturated | 32,545 | 2,802 | 4,699 | 16,699 | 8,345 |
| One-pass, saturated | 31,763 | 3,299 | 4,934 | 15,697 | 7,833 |

Stage counts per delivery (hardware breakpoints): passes 7.09 → 1.99
(saturated 0.039); coordinator steps 7.09 → 2.99; `inline_drive` calls
7.09 → 4.99; socket turns 8.00 → 7.99 (a second, unproductive turn still
follows a productive one; it now ends without a read); `clock_gettime`
47.9 → 5.98; `epoll_pwait` 10.6 (8.63 empty) → 2.0 (none empty);
`recvfrom` 4 (2 `EAGAIN`) → 2 (0); syscalls 16.6 → 6.0; context switches
0.98 → 1.92. Of the round-8 estimate's five items, the clock reads, the
loop bookkeeping (about 1.6k left) and the harvest poll are gone; the
confirming turns lost their syscall, not their cost (+3.0k over
saturation); `connections_at` costs +2.5k over saturation per visit.

E3 steps on the one-pass loop, one probe each at 4:1 @ 5k (`MQTTIUMD_E3`
bits of the experimental branch):

| Variant | Task-clock µs | User instr. | Kernel instr. | Context switches | Syscalls | `epoll` (empty) |
| - | -: | -: | -: | -: | -: | -: |
| One-pass binary of round 9 | 39.5 | 41,805 | 36,567 | 1.92 | 6 | 2 (0) |
| E3 all off | 40.6 | 41,980 | 37,215 | 1.92 | 6 | 2 (0) |
| E3b | 40.2 | 40,490 | 37,422 | 1.95 | 6 | 2 (0) |
| E3c alone | 39.8 | 40,181 | 37,403 | 1.99 | — | — |
| E3b + E3c | 40.0 | 38,723 | 38,007 | 1.99 | 6 | 2 (0) |
| E3b + E3c + E3d | 40.0 | 39,065 | 38,393 | 1.99 | 6.99 | 2.99 (0.99) |

E3a has no code: its premise (an all-peer sweep per step) did not hold.
E3c's step count (3 → 2 per delivery) and turn count were inferred from
instructions, not counted.

**Atom**, per delivery, `perf stat` 5 s inside a 9 s run, all broker
threads (perf's task-clock runs 8–20 % above the runner's CPU figure for
the threaded build); clock reads by uprobe in a separate pass, lower
bounds:

| Cell | Build | Task-clock µs | User instr. | Syscalls | `epoll_wait` (empty) | Clock reads |
| - | - | -: | -: | -: | -: | -: |
| 4:1 @ 5k | Mosquitto | 112.6 | 9,491 | 9.94 | 1.92 (0) | 3.0 |
| 4:1 @ 5k | Integration, 1 I/O | 244.3 | 48,840 | 13.80 | 2.77 | — |
| 4:1 @ 5k | Prototype | 185.0 | 55,814 | 11.52 | 5.51 (3.10) | 18.6 |
| 4:1 @ 5k | op2 | 176.6 | 50,704 | 5.80 | 1.80 (0) | 7.9 |
| 4:1 @ 5k | op2, PGO | 150.1 | 38,800 | 5.99 | 1.99 (0) | 9.0 |
| 32:1 @ 6k | Prototype | 165.2 | 51,128 | 8.68 | 2.67 (0.51) | 11.4 |
| 32:1 @ 6k | op2 | 163.5 | 50,983 | 5.40 | 1.39 (0) | 5.8 |
| 4:1 @ 12k, saturated | op2 | 83.5 | 39,798 | 2.28 | 0.14 | — |

With the main line's Keep Alive sweep and pass clock (`34703d7b`) the
clock reads fall to 5.7 and 4.9; CPU is unchanged (163.3 / 158.1 µs).

## A12. Commands

From `mqttiumd/`; `$A`, `$B` are dist builds,
`cargo build -p mqttiumd --profile dist --locked`:

```bash
python3 tools/arm64_bench/run_ab_campaign.py --driver pairs --mode volatile --work-dir /tmp \
  --passes 6 --io-threads 2 --target a=$A --target b=$B --target mosquitto=$MQ \
  --cases 4:1:5000,4:1:10000,32:1:20000,32:1:40000 --duration-ms 9000 --out matched.jsonl
taskset -c 3 perf stat -x, -p <broker pid> -e task-clock,context-switches,cycles:u,cycles:k,instructions:u,instructions:k -- sleep 5
python3 tools/run_perf_gate.py $A $B --passes 6 --broker-cpus 0,1,2 --client-cpus 3
tools/count_broker_instructions.sh --shape qos1-pairs --clients 1 $B 3 20000
tools/build_pgo_dist.sh OUT --broker-cpus 0,1,2 --gen-cpus 4,5 --rebuild-check   # on perf/lot12-pgo or tools/bench-gen-v2
```

The runner that opened the `perf stat` window, the attribution of samples,
the counting builds and the tables were helper scripts outside the
repository. The Atom and VM add `--broker-cpus 0,1,2 --gen-cpus 4,5` (Atom)
or generator CPU 3 (VM); generator v2 adds `--window 8` and, after
`5e108bfd`, `--threads 2`. Single-owner runs add `--io-threads 0` and pin
the broker to CPU 0.

## A13. Generator v2

`tools/bench-gen-v2`, `5e108bfd`, tests first in `06f4cf9e`: latency from
the scheduled time; every slot accounted
(`scheduled = submitted + dropped_by_window + dropped_failed`) and drops
classified; broker CPU from a nanosecond clock over the measurement window
only; schema version 2, mixed or unversioned rows refused; invalid runs
excluded from summaries. A run is invalid for schedule lag,
under-submission, incomplete delivery (QoS 0 included), a saturated
generator, disconnects, host load, CPUs shared with the broker (refused
unless overridden), a clamped window, or a stale generator binary (it is
rebuilt from the current source and must report that source's digest).
Equal windows (default 8, the least of all targets), timer slack 1 ns,
`--threads N` over one schedule, per-message or coalesced writes recorded
per row. Perf gate v2 (`run_perf_gate_v2.py`) and its 50 unit tests exist;
the gate itself was not run as a gate.

Validated limits (one or two generator threads): Atom about 15,000
messages/s at 4 pairs, 17,000 at 32 pairs and 30,000 deliveries/s fan-out
1×4 (two threads on CPUs 4–5; about 8,000/s before `fa0d6ace`). Pi: the
version `4d17d5be` saturates at 108–141k deliveries/s at 4 pairs, below
Mosquitto's peak, so that peak cannot be measured with one generator core;
`5e108bfd` was not run on the Pi. Xeon VM: only the old generator was
used.

Remaining defects: per-message writes cost about 45 µs of generator CPU
per message on the Atom; `mlockall` fails under the default memlock limit;
about 42 µs of idle wake-up lateness at low rates is counted in every
broker's latency; v2 from-submission latency is about 15 % above v1's,
which busy-polled.
