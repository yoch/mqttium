# Lot 12 — CPU below saturation (draft, lot in progress)

**Draft of 29 November 2026; the lot is not finished** and this report
will be amended when it closes. Each section says what is established and
what is in progress. Long tables are in the
[annex](0051-annex-measurements.md); raw outputs and helper scripts stay
outside the repository.

## 1. Scope and state

Lot 12 started from the Lot 11 hand-off `51177ef2` (report
[0050](0050-lot11-production-grade-and-cpu.md), head `fe85e2ab`). Its
question was where mqttiumd's CPU per delivery goes and how far it can
come down against Mosquitto. Nothing of the lot is on `main`.

| Branch (on `origin`) | Head | What it holds | State |
| - | - | - | - |
| `perf/lot12-cpu-profile` | `4e35bd24` | The audit and review fixes of Lot 11, the Pi's CPU steps (saturation path, coordinator loop G1–G3, clock reads, Keep Alive sweep) and the sleep-rule fix with its model | Main line of the lot |
| `perf/lot12-fair` | `2a7129a0` | From `e28990c3`: no `recv` without a read owed (`90af1418`, `b549dc03`); the I/O-thread fairness fix (`2af193e8`, `201f55a5`, `2a7129a0`) | Kept, merged into the integration branch |
| `perf/lot12-s1b` | `2d96a3e9` | From `7d334bd8`: the co-located inline row of the volatile store (S1, `190c0aa7`) and its scope after a reopen (S1b) | Kept, merged into the integration branch |
| `perf/lot12-pgo` | `138095d4` | The opt-in PGO build script and training manifest | Superseded by the copies on `tools/bench-gen-v2` |
| `tools/bench-gen-v2` | `5e108bfd` | From `d4aca229`: the rewritten load generator, its runners, perf gate v2, PGO tooling | Kept, merged into the integration branch |
| `perf/lot12-integration` | `026c04f9` | `8620d8d6` + fair + S1b + generator v2 (`-wip` points at the same commit) | Verified (section 10); **lacks the nine commits after `8620d8d6` on the main line**, among them the sleep-rule fix `1c3d8475` of G3, which it carries |
| `perf/lot12-single-owner-prototype` | `07251172` | Fair + the opt-in single-owner mode `--io-threads 0` | Experimental, not merged |
| `exp/lot12-lazy-written` | `c27af9b5` | On `887d34f3`: a PUBACK write receipt that does not wake the coordinator | Experimental, unproven (no model), not merged |

In progress at the time of writing: a one-pass loop for the single-owner
mode (section 6), and the decisions of section 11.

## 2. Independent audit of Lot 11 and its fixes

Two read-only audit passes were made: the first on the Lot 11 range
`6915fbf3..51177ef2` (findings A1–A11), the second on `perf/lot12-cpu-profile` at
`6bafd53a` (B1–B11). Two reviews of the fixes followed (R1–R7) and a review
of the first Lot 12 commits (L1–L5 below; their commit subjects carry no
identifier). Each finding was handled test first: a failing test commit,
then the fix; a test that passed without a fix meant "does not reproduce".

The full table (id, finding, reproduced or not, test and fix commits) is
annex A0. In summary:

| Series | Findings | Reproduced and fixed | Other outcomes |
| - | -: | -: | - |
| A (audit of Lot 11) | 11 | 9 | A8 model gap, model and witness only; A9 not fixed by decision |
| R (review of the A fixes) | 7 | 5 | R4 documented limit (test); R7 witness and model case restored |
| L (review of the first Lot 12 commits) | 5 | 4 | L5 no defect, witness kept |
| B (audit of `6bafd53a`) | 11 | 8 (B3 and B11 with residuals) | B6 by construction on a 64-bit host; B7 not a defect; B10 documented |

Two further fixes of the Lot 11 range precede the lot's first measurement
(`3d0c7a5b` / `ecace3be`, `1007c206` / `f4275423`); `f4275423` is the
"audited" baseline of every comparison below.

**Behaviour changes introduced by these fixes.** A journal that lost a
record now fails the run: both ends of `run` return `events_unavailable`
and no clean `stopped` is journalled (B5). This also applies to records
that were previously ignored on purpose (`log_checkpoint_saved`,
`volatile_snapshot_saved`, `session_clock_checkpoint`) and to rotation
I/O at the maximum log size. A shard past its deadline is an incomplete
shutdown with code `shard_deadline`, and a joined shard's fault is still
journalled (B11). A closed acceptor lane under a stop is the stop (B4). A
QoS 0 item that cannot be taken at shard stop is shed with its
`qos0_dropped` entry (R5). A header-only or stale-base v1 `.mlog` now
opens, as record 0068's compatibility paragraph says (A6). A nonzero header that contradicts its own
v2 footer is refused instead of truncated (R3). The packed reactor
generation saturates instead of wrapping (A11).

**Open.** A9 (a forged footer in a payload; widened by the A2 fix, which
now refuses where it truncated), a question for record 0068. Record 0068's
line 18 ("legacy v1 files are refused") is broader than the code after A6. B7 was argued, not
tested. B3 is guarded, but `MShardDetach` does not model the effect box.
`RetainedOutput` (B2) is covered by no model.

## 3. Corrections to earlier reports

Reports 0049 and 0050 are not edited; this section records what in them
no longer holds.

**(a) Report 0050's verification summary.** It lists the `test-hooks` run
as two test binaries (`sharded_lease`, `disconnect_durability`). The suite
was not run in full: `burst_of_distinct_session_opens_batches_into_fewer_log_commits`
and `retained_qos0_replay_batches_consume_commits_in_log_mode` already
failed under `--features test-hooks` at `51177ef2` (fixed by `e7ba5dd9`,
whose message records it). `cargo fmt --check` and clippy were clean at
`51177ef2`. The lot's notes also report one failing workspace test at
that head; this draft could not identify it from the repository history
and leaves the statement unconfirmed.

**(b) The load generator.** The pairs driver of `tools/arm64_bench/` as
used by reports 0049 and 0050 has four defects, confirmed by reading and by
measurement:

- A scheduled publication whose publisher window is full is skipped, and
  the skip is not reported; only `scheduled − submitted` shows it. At
  4:1:300000 on the Pi, 43 % of the schedule was submitted. The pairs
  cases of both reports are closed-loop saturation runs, not a fixed
  offered load.
- Latency is measured from submission, not from the scheduled time, so a
  broker whose slow acknowledgements fill the window has the generator
  wait for it without the wait being counted.
- Loss is computed against submissions (report 0050's 48 volatile and 24
  log pairs runs), and above about 1,000 sends/s the generator busy-spins
  between arrivals (zero poll timeout within 1 ms of a deadline).

Affected: report 0049's pairs percentiles and every "lower latency"
statement, report 0050 sections 2 and 3 (p50 and p99) and its
"3.4×–58× lower latency than Mosquitto". With equal windows and latency
from the scheduled time (generator v2, section 9), at every valid matched
rate on the Atom Mosquitto had the lower p99: 0.17–0.36 ms against
0.28–0.53 ms for the best mqttiumd variant (annex A3). The old
from-submission figures give the same order (Mosquitto 0.11–0.26 ms). The
earlier tables that showed mqttiumd ahead were at saturation, where
Mosquitto's latency is the depth of its own queue, or at rates where the
old generator was itself saturated. Achieved throughput in those reports
stays meaningful. Matrix rows carry a separate bias (send attempts
timestamped, backlog reset beyond 50 ms, expected deliveries counted from
submissions) and were not re-measured.

**(c) The send window.** mqttiumd advertises Receive Maximum 8
(`receiving::MAXIMUM`, records 0046 and 0051); the driver lowers each
publisher's window to the CONNACK value. mqttiumd therefore ran with a
window of 8, and Mosquitto with the driver's 64 (256 in the first version
of generator v2). CPU per delivery is affected by at most about 3 %, but a
ceiling at 4 pairs measures Receive Maximum × PUBACK latency as much as
CPU. Generator v2 now uses the least window of all targets and marks a
clamped run invalid.

**(d) Saturation.** Every CPU ratio to Mosquitto in reports 0049 ("2.4 to
3.5 times") and 0050 ("2.4×–3.6×") comes from saturated pairs runs, where
mqttiumd's I/O threads batch about four packets per read and the
coordinator never sleeps. Below saturation the ratio is larger (section 4).
The matrix rows of 0050 that met their offered rate (fan-in at 60,000/s)
have no Mosquitto comparison.

**(e) Figures retracted within Lot 12.**

- "With PGO, mqttiumd costs 0.78x Mosquitto at 4 pairs" (Atom): Mosquitto's
  4-pair figure (53 µs at 18.9k/s) is an artefact of the closed-loop driver
  at 300,000/s offered. Offered 40,000/s open loop, Mosquitto delivers
  34.3k/s at 29.3 µs, and PGO costs 2.16x that; that rate is itself above
  the generator's valid range on that host (below), so the 2.16x is not
  established either.
- "PGO is 32 % slower on `mixed-256b-64k`" (Atom): the normal build
  saturated at 25k/s and batched; PGO kept up with the 30k/s offered and
  ran unsaturated. At 20,000/s for both, PGO costs 0.918x.
- The Atom "matched rates" of 15,000, 20,000 and 21,000/s and fan-out
  7,400 publications/s, and with them "single-owner at 1.02x Mosquitto",
  "one core halves the cost (1.06x)" and the single-owner PGO figures of
  1.22–1.37x: the generator used then was valid only up to about 8,000
  messages/s on that host. Those figures measure a saturated generator.
- The Pi comparison of the old and new generators at saturation: mqttiumd
  cost 24–31 % less per delivery under generator v2 because v2 coalesced
  its writes. Saturation figures of the two generators are not comparable.

## 4. Main finding

At a matched offered rate below saturation, sustained by both brokers,
mqttiumd (threaded, 2 I/O threads, volatile, QoS 1, 256 B) costs about
three times Mosquitto's broker CPU per delivery on three machines. Its own
cost per delivery is 2.8–3.9x its saturated cost at the rates below on the
Pi and the Atom, and up to 6x at 10,000/s on the VM; Mosquitto's rises too
(2.3–3.6x), but less.

Raspberry Pi 5, `b549dc03`, old generator (open loop: runs below 99 %
submitted voided), task-clock µs per delivery, six alternated passes:

| | 4:1 @ 5k | 4:1 @ 10k | 32:1 @ 20k | 32:1 @ 40k |
| - | -: | -: | -: | -: |
| Mosquitto 2.1.2 | 18.2 | 18.0 | 18.0 | 17.7 |
| mqttiumd, 2 I/O threads | 58.2 (3.20x) | 55.2 (3.07x) | 54.9 (3.04x) | 45.1 (2.55x) |
| mqttiumd, 1 I/O thread | 54.0 (2.96x) | 53.3 (2.96x) | 53.7 (2.98x) | 39.1 (2.21x) |

At saturation on the same host: 15.04 µs against 5.61 (2.68x) at 4 pairs,
17.79 against 6.32 (2.81x) at 32. Head `4e35bd24`, one pass: 2.95x and
2.89x at 4:1 @ 5k and 32:1 @ 20k.

Atom C2750, `perf/lot12-integration` `026c04f9`, generator v2 `5e108bfd`
(window 8 for both, latency from the scheduled time), three passes:

| | 4:1 @ 5k | 4:1 @ 12k | 32:1 @ 6k | 32:1 @ 14k |
| - | -: | -: | -: | -: |
| Mosquitto 2.1.4 | 92.2 | 72.4 | 100.0 | 70.1 |
| mqttiumd, 2 I/O threads | 235.5 (2.55x) | 183.7 (2.54x) | 225.5 (2.26x) | 171.0 (2.44x) |
| mqttiumd, 1 I/O thread | 214.5 (2.33x) | 150.0 (2.07x) | 206.4 (2.06x) | 136.3 (1.95x) |

Xeon VM (no PMU), `perf/lot12-fair` `2a7129a0`, old generator, CPU from
`/proc`, six passes:

| | 4:1 @ 10k | 4:1 @ 20k | 4:1 @ 40k | 32:1 @ 20k | 32:1 @ 40k |
| - | -: | -: | -: | -: | -: |
| Mosquitto 2.1.4 | 21.0 | 19.0 | 14.5 | 19.4 | 14.6 |
| mqttiumd, 2 I/O threads | 86.5 (4.12x) | 66.7 (3.51x) | 43.2 (2.98x) | 66.2 (3.42x) | 43.4 (2.96x) |
| mqttiumd, 1 I/O thread | 81.9 (3.90x) | 56.7 (2.99x) | 36.3 (2.50x) | 57.9 (2.99x) | 36.3 (2.49x) |

At saturation on the VM: 141k/s at 14.3 µs against 151k/s at 5.8 µs
(2.5x). So: 2.6–3.2x on the Pi, 2.3–2.6x on the Atom, 3.0–4.1x on the VM
with the default 2 I/O threads.

**Mechanism, as measured on the Pi at 4:1 @ 5k** (annex A1, A2). One
QoS 1 exchange at one message per wake costs mqttiumd 20 syscalls against
Mosquitto's 10, 5.98 futex calls against none, and 5.99 context switches
against 1.38. The coordinator wakes three times per delivery: for the
PUBLISH, for the "PUBACK written" completion, and for the subscriber's
PUBACK. Each wake was a productive pass followed by an empty confirming
pass (5.98 passes, 2.99 without progress, counted by a scratch build). The
six futex calls are three coordinator waits and three wake calls from the
I/O threads; only 294 of 74,859 wake calls found the coordinator awake.
The six context switches are three coordinator sleeps and three I/O-thread
sleeps.

The coordinator's user instructions per delivery, classified by the first
frame of each sample (annex A2):

| Coordinator, user instructions | Total | Per-pass fixed | Useful per message | Store / outbox / effects | Hand-off |
| - | -: | -: | -: | -: | -: |
| 4:1 @ 5k | 42,064 | 17,568 | 14,072 | 9,192 | 1,232 |
| 4:1:300000, saturated | 30,594 | 4,809 | 16,480 | 8,312 | 994 |

All of the 11.5k extra instructions below saturation are per-pass work
(+12.8k): the useful work is 2.4k lower. In cycles the useful and store
classes also pay about 7k and 3.7k more, for caches gone cold while the
thread slept. On the I/O threads the kernel takes 79 % of the cycles at
4:1 @ 10k (73–74 % at saturation); on the Xeon VM the I/O threads are
about 80 % system time. On the Atom (PGO build at 4:1 @ 15k with the old
generator, above its valid range there, so the direction only), user
instructions per delivery rise 21 % from saturation, user IPC falls from
0.58 to 0.36, kernel cycles grow 3.6x and syscalls go from 2.6 to 11.6 per
delivery, and each I/O thread spends 87 % of its samples in the kernel:
batching is lost, not work added.

The discriminating experiments point at the hand-off between threads on
different cores: on the Xeon VM all threads on one core cost 2.72x
Mosquitto instead of 3.82x, and one I/O thread is cheaper than two on all
three hosts. On the Pi one core is worse at low load (3.85x, 8.8 context
switches per delivery), so the cost of a cross-core wake differs by host.

## 5. What was tried, with its measured effect

"Saturation" is the 6-pass campaign or the perf gate against the previous
step; "matched" is the Pi protocol of section 4 unless said. Instruction
deltas are callgrind on the gate shapes (annex A6).

| Change | Where | At saturation | At matched rate | Verdict |
| - | - | - | - | - |
| Saturation-path steps on the Pi: C0–C4, inline threshold, hot small functions, by-value copies, overflow checks, `#[inline]`/`#[cold]` in the pure crates, immediate store reply, recipe moved once (annex A8) | `0d2b78bf` … `81c6e759` | 12 kept, 12 killed or not adopted; cumulative Ir −9.4 % / −7.8 % (annex A6) | not measured step by step | — |
| No `recv` without a read owed | `90af1418` (fair, integration) | −0.2..−2.3 % | syscalls 20 → 16 (Pi); CPU −1..−5 % (Pi), −2..−3 % (Atom); p99 at 32:1 halved (Atom) | kept |
| One clock reading per pass | `7a48055a` | — | user instructions −1.0 % | kept |
| A pass without a pending Will connect skips its scan | `2da34377`, reverted `0087dd93` | — | within spread | killed |
| G3 a settled pass ends in the wait (no confirming pass) | `4abea1ef`, fix `1c3d8475`, model `431b1abd` | Ir −1.1 / −0.5 % | user instructions −10 %, task-clock only −1..−2 %; kernel cycles, futex and context switches unchanged | kept |
| The wait and interval checks use the pass's clock | `ab68f460` | Ir −0.7 % | coordinator instructions −1.9 %, task-clock noise | kept |
| Keep Alive sweep visits only due connections | `fe01b298` | Ir within the plays | with 2,000 idle connections: instructions −9.4 %, task-clock −4.2 %, p99 −40 %; neutral without | kept |
| Housekeeping due-time gate | not committed | Ir nil | instructions −1.6 %, time noise | dropped |
| S1 co-located inline row (volatile store) | `190c0aa7` (s1b, integration) | Atom: CPU −3.3 / −5.2 %, Ir −2.7 / −3.2 % | not measured alone | kept |
| S1b the row after a reopen or an epoch opening | `2d96a3e9` | compact share 0 % → 99.7–100 % after a restart; CPU −1.3..−2.4 % | — | kept |
| `--io-threads 1` (configuration only) | — | Atom, old generator: faster on every shape (+2..+20 %), 7–33 % cheaper; generator v2: +5 % at 4 pairs, −7 % at 32; VM: same ceiling | Pi −1..−15 %, VM −10..−16 %, Atom −10..−25 % | open decision |
| All threads on one core (`taskset`) | — | — | Pi +20..+28 % at 4 pairs; VM −29 %; Atom about −50 % but generator-bound (3e) | not a product change |
| Lazy "PUBACK written" receipt (E1) | `c27af9b5` | not measured | one pass: task-clock −8 %, futex 6 → 4 | experimental |
| Single-owner mode | prototype branch | peak −6.5 % to −28 % | section 6 | experimental |
| PGO | tooling only | section 7 | section 7 | open decision |

**Estimates that measurement refuted.**

- "The empty reads drive the unsaturated cost": 55–66 % of them removed,
  syscalls −16..−37 %, CPU −2..−3 % (Atom). The I/O threads then sleep and
  wake more, which eats the saving.
- "Single-thread I/O will increase throughput": the single-owner mode
  lowers the peak by 7–21 % on the Pi and adds 13 % user instructions below
  saturation (more passes per delivery).
- "Single-owner halves the cost, 1.06x Mosquitto" (Atom, from one-core
  pinning): 2.27x on the Pi, 1.45–1.88x on the VM, 1.56–1.77x on the Atom
  at valid rates.
- "Skip the futex wake when the coordinator is awake": upper bound 0.012
  futex per delivery at 5k/s; at one message per wake the coordinator is
  always asleep when signalled.
- The S1 specification expected −4..−7 % Ir; measured −2.7 / −3.2 %.
- A binary diff of the PGO build estimated −8..−10 % instructions and
  −10..−14 % user cycles reachable by hand. The lot's hand changes reached
  −9.4 % / −7.8 % Ir cumulatively (annex A6) but only about −2..−5 % CPU
  per delivery at saturation (perf gate of `4e35bd24` against the audited
  build: qos1 pairs 1.003 / 0.973, qos0 bursts 0.978 / 0.961).
- The removal of the confirming pass (G3) cut 10 % of user instructions
  and 1–2 % of task-clock: the kernel side of each wake is what costs.

The stop rule set on 29 November (at most 1.5x Mosquitto at matched
throughput, PGO build, p99 within 110 % of the threaded build, at least
95 % of peak throughput) is met by no threaded variant on any host.

## 6. The single-owner prototype

`--io-threads 0` (`9fe8d2a6`, `ff7366bc`, `07251172`): no reactor thread;
the coordinator owns every connection's epoll registration and runs one
bounded transport pass (500 µs or 256 KiB) after each of its own passes.
Opt-in, experimental, not a default; plain TCP and `--delivery-shards 0`
only (TLS or shards are refused at startup, `single_owner_unsupported`).
Its wait protocol (SeqCst `sleeping` / `pending` handshake) is tested by a
randomised 2,000-round test, not modelled. The compatibility matrix gives
identical results with and without the flag (137 scenarios).

| Host | CPU vs Mosquitto at matched rate | Threaded at the same points | p99 | Peak throughput vs threaded |
| - | - | - | - | - |
| Xeon VM (old generator) | 1.45–1.88x | 2.48–4.23x | 0.32 ms vs 0.53 (1 I/O) and 0.60 (Mosquitto) at 4p@20k | −12 to −21 % (117–124k vs 141–148k) |
| Pi 5 (old generator) | 2.25–2.32x below 20k/s, 1.41x at 32:1 @ 40k | 2.55–3.20x | 0.49–0.94x threaded | −6.5 % (4 pairs), −19.5 % (32), −20.6 % (128), −9.9 % (fan-out) |
| Atom (generator v2, valid rates) | 1.56–1.77x | 2.23–2.51x | 0.33–0.53 ms vs Mosquitto 0.17–0.36 | 19.8k vs 25.6k/s (4 pairs), 19.0k vs 26.5k/s (32 pairs), old generator; −34 % in log mode on a real disk |

It removes the hand-off signature (Pi: futex 6 → 0, eventfd writes 1 → 0,
context switches 6 → 1; VM: system time and sleeps at or below
Mosquitto's). What remains is user work. Profile of its loop on the Pi at
4:1 @ 5k (annex A2): 7.09 coordinator passes per delivery, about 3.5 per
wake; 10.2 `epoll_pwait` per delivery, 8.2 of which return nothing; 8
socket turns of which 4 make progress; 47.9 clock reads (about 5.7k user
instructions); 55.2k coordinator user instructions against 32.5k at
saturation, the whole excess in the socket pass and the per-pass work.
On the Atom, from half rate up the loop never idles: the one core is at
100 % and the tail is queueing on it.

In progress: a loop in which one wake reads, processes and writes in about
one pass. A ranked estimate of the removable per-pass costs (clock reads
5.3k, peer sweep 4.2k, served-loop bookkeeping 3.8k, confirming turns
2.5k, harvest poll 2.4k: about 18.2k of the 22.6k excess) is an estimate,
not a measurement; even then the remainder is about 3.5x Mosquitto's user
instructions on the Pi. Not measured: TLS, sharding, a two-core variant, an
adaptive hand-off.

## 7. PGO

The tooling (`tools/build_pgo_dist.sh` and `tools/pgo/manifest.json`,
`138095d4`, copied with sub-saturation shapes and family checks onto
`tools/bench-gen-v2`) is opt-in: `Cargo.toml` profiles and the ordinary
`dist` build are unchanged. It refuses a dirty tree (or records it), fails
on any training error or empty profile, weights nine training shapes,
keeps eleven held-out shapes disjoint from them, records provenance
(toolchain, flags, profile and binary digests) and with `--rebuild-check`
requires identical bytes from a second stage-2 build (obtained).

At saturation: Pi −13.8 % / −7.9 % task-clock (4 / 32 pairs; trained and
measured on the same shapes); Atom −33 % on the trained shapes and −29..−40 %
on held-out pair counts, payload sizes, fan-out and mTLS, −20..−23 % in log
mode, −16..−25 % with backpressure and churn, −9 % at 128 pairs, −4.5 % on
SQLite. Below saturation, at valid rates, the gain falls to 9–16 % (Atom,
generator v2: 0.86–0.91 of the normal threaded build, the PGO build being of
`138095d4` and the normal one of `2a7129a0`; integration branch with one I/O
thread: 0.84–0.89), because PGO acts on user cycles and the unsaturated cost
is mostly kernel-side. The earlier "2–13 %" included rates above the
generator's valid range.

Rule learnt from the retraction in 3e: two builds are compared at an
offered rate both sustain, with no loss or refusal; a saturation throughput
ratio is a separate, one-sided check. The closed-loop forms of
`run_perf_gate.py` cannot catch this effect. Not established: the 2.3x
PGO capacity gap seen at 40,000/s on the integration branch, which is far
larger than the matched-rate gain and was not checked; any big-core figure.

## 8. Product defects found on the way

- **Fairness with large payloads (threaded).** A busy task's burst was
  bounded only by 64 turns; with 64 KiB frames one turn wrote up to 4 MiB,
  so a quiet peer on the same I/O thread waited 300 ms (p50, 2 I/O threads)
  to 1.4 s. Fixed on `perf/lot12-fair` and the integration branch, not yet
  on the main line: tests `2af193e8`, a 500 µs pass budget `201f55a5`, a
  256 KiB output cap per turn `2a7129a0`. PINGREQ p99 320 ms → 6.7–10.8 ms;
  no cost at saturation.
- **Keep Alive lateness.** Behind such bursts the close of a silent client
  came up to 2.27 s after its CONNECT was sent (bound 1.5 s + the 100 ms
  sweep); never early (an earlier "0.90 s" was measured from the CONNACK).
  After the fix: 1.59–1.60 s. A bounds test among 300 idle connections is
  `bab96cb8` (`887d34f3`).
- **The coordinator's sleep rule (G3).** Review found that a pass could end
  in the wait while a message-expiry page answer was pending: reproduced
  (`48ec37c4`), fixed (`1c3d8475`: an accepted control request counts as
  progress; scan-left flags), and stated in `MWake` with mutant and liveness
  configurations (`431b1abd`; `tools/formal/run_tlc.py` on
  `models/reactor-wake`, 53 configurations as declared). The session-expiry
  case did not reproduce with this core. The integration branch has G3
  without this fix.
- **Idle-connection sweep cost.** With 2,000 idle Keep Alive connections
  the 100 ms deadline sweep visited and sorted every peer: +22 % coordinator
  instructions per delivery at 5k/s. Fixed by `fe01b298`.
- **Single-owner.** A stale self-signal (`07251172`). A quiet peer beside a
  64 KiB flood misses its 50 ms bound in a debug build (`fe2a051e`, committed
  failing).

## 9. Measurement tooling

Generator v2 (`tools/bench-gen-v2`, `5e108bfd`, tests first in
`06f4cf9e`): latency from the scheduled time; every slot accounted
(`scheduled = submitted + dropped_by_window + dropped_failed`) and drops
classified; broker CPU from a nanosecond clock over the measurement window
only; schema version 2, mixed or unversioned rows refused; invalid runs
excluded from summaries. A run is invalid for schedule lag, under-submission,
incomplete delivery (QoS 0 included), a saturated generator, disconnects,
host load, CPUs shared with the broker (refused unless overridden), a
clamped window, or a stale generator binary (it is rebuilt from the current
source and must report that source's digest). Equal windows (default 8,
the least of all targets), timer slack 1 ns, `--threads N` over one
schedule, per-message or coalesced writes recorded per row. Perf gate v2
(`run_perf_gate_v2.py`) and its 50 unit tests exist; the gate itself was not
run as a gate.

Validated limits (one or two generator threads): Atom about 15,000
messages/s at 4 pairs, 17,000 at 32 pairs and 30,000 deliveries/s fan-out
1×4 (two threads on CPUs 4–5; about 8,000/s before `fa0d6ace`). Pi:
the version `4d17d5be` saturates at 108–141k deliveries/s at 4 pairs,
below Mosquitto's peak, so that peak cannot be measured with one generator
core; `5e108bfd` was not run on the Pi. Xeon VM: only the old generator was
used.

Remaining defects: per-message writes cost about 45 µs of generator CPU
per message on the Atom; `mlockall` fails under the default memlock limit;
about 42 µs of idle wake-up lateness at low rates is counted in every
broker's latency; v2 from-submission latency is about 15 % above v1's,
which busy-polled.

## 10. Method and hosts

| Host | Limits | Noise floor |
| - | - | - |
| Raspberry Pi 5, 4 × Cortex-A76 at 2.4 GHz, kernel 6.18.60, governor performance; broker CPUs 0–2, generator and perf CPU 3; Mosquitto 2.1.2 (system) | 4 cores: one generator core; swap held old pages, so runs with any page swapped out were voided | A/A: medians within 0.4 %; single passes ±1 % (4 pairs) to ±6 % (32 pairs) |
| Intel Atom C2750, 8 small cores at 2.4 GHz, no L3, no turbo, `pti=off`, C-states on; broker CPUs 0–2, generator 4–5; Mosquitto 2.1.4 (owner's CMake build, not the pinned reference) | Generator-bound above about 15,000 messages/s (v2) or 8,000 (earlier); 4-pair cases bimodal; slow-host timing tests fail (below) | 6-pass medians ±1 %; single passes 0.95–1.07 |
| Xeon VM, 4 vCPU Firecracker at 2.10 GHz, shared host, no PMU; broker CPUs 0–2, generator CPU 3; Mosquitto 2.1.4 (pinned archive) | No perf counters or profiles; old generator only; the Mosquitto reference drifted +23–26 % between 28 and 29 November with the same binary, so only ratios within one campaign are compared | Saturated A/A: ±15 % deliveries/s, ±12 % CPU; unsaturated A/A at 4p@20k: 0.2 % |

Commands (from `mqttiumd/`; `$A`, `$B` are dist builds,
`cargo build -p mqttiumd --profile dist --locked`):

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
`5e108bfd`, `--threads 2`.

The verification of the heads (tests, models, gate) is in annex A7.

## 11. Not run, not established, and open decisions

Not run or not established: any bare-metal big-core x86 server (the
primary target); a perf counter or profile on the Xeon VM; the stop rule
with PGO under generator v2 on any host but the Atom; perf gate v2 as a
gate; QoS 2, TLS and durable modes below saturation (except PGO's held-out
shapes); 16-pair and fan-out matched tables on the integration branch;
generator v2 `5e108bfd` on the Pi; the single-owner mode with TLS or shards;
a model for the lazy receipt (`MLaneOwed`, `MWake`) and for the
single-owner wait; Kani (no pinned file was touched); cross-host and
slow-disk runs. The matched figures of the Pi and the VM use the old
generator, valid there in CPU per delivery (open loop checked, window
effect at most about 3 %) but not in latency.

Open decisions for the owner:

1. The default number of I/O threads: one is cheaper below saturation on
   all three hosts and as fast at saturation on the VM; on the Atom it was
   faster with the old generator and 7 % slower at 32 pairs with
   generator v2; two keep about twice the bandwidth for bulk large payloads
   (64 KiB flood: 669–713 against 251–343 MiB/s).
2. The single-owner mode: an opt-in mode with its own guarantees to prove,
   or an adaptive hand-off inside the threaded mode at low load; or neither.
3. PGO in the release path (a proposed record: profile regenerated in the
   release job, profile, manifest and toolchain digests archived beside the
   artefact; `[profile.release]` stays non-PGO).
4. Restating the stop rule at a matched offered rate, with the validity
   rules of generator v2 and per-host generator limits.
5. The acknowledgement order of a PUBLISH received again on the same
   connection while its first copy is unanswered: today the answer takes
   the place of the copy (`[8, 7]`, witnessed by `845fc3b7`); record 0050
   does not say which reception places it.
6. The journal-loss policy: since `ce797e94` a lost record of any kind fails
   the run, including records that were ignored on purpose before.
7. A9 and the wording of record 0068 (a per-file salt in `footer_crc` was
   proposed).
