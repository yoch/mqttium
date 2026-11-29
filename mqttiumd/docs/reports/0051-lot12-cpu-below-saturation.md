# Lot 12 — CPU below saturation

**Report of 29 November 2026.** The lot is closed pending the owner's review:
its branch `perf/lot12-final` (`bf23635e`) passed one full verification on the
x86-64 test machine (below). The single-owner mode is experimental; what is
not proven about it is listed in section 5. Work that continues after the lot
(removal of needless work on the per-message path, section 12) is not part of
this report. Long tables are in the
[annex](0051-annex-measurements.md); raw outputs and helper scripts stay
outside the repository.

## 1. Scope and state

Lot 12 started from the Lot 11 hand-off `51177ef2` (report
[0050](0050-lot11-production-grade-and-cpu.md), head `fe85e2ab`). Its
question was where mqttiumd's CPU per delivery goes and how far it can come
down against Mosquitto. Nothing of the lot is on `main`.

| Branch (on `origin`) | Head | What it holds | State |
| - | - | - | - |
| `perf/lot12-cpu-profile` | `4e35bd24` | The audit and review fixes of Lot 11, the Pi's CPU steps (saturation path, coordinator loop G1–G3, clock reads, Keep Alive sweep) and the sleep-rule fix with its model | Main line of the lot; verified at `4e35bd24` (annex A7) |
| `perf/lot12-fair` | `2a7129a0` | From `e28990c3`: no `recv` without a read owed (`90af1418`, `b549dc03`); the I/O-thread fairness fix (`2af193e8`, `201f55a5`, `2a7129a0`) | Kept, merged into the integration branch |
| `perf/lot12-s1b` | `2d96a3e9` | From `7d334bd8`: the co-located inline row of the volatile store (S1, `190c0aa7`) and its scope after a reopen (S1b) | Kept, merged into the integration branch |
| `perf/lot12-pgo` | `138095d4` | The opt-in PGO build script and training manifest | Superseded by the copies on `tools/bench-gen-v2` |
| `tools/bench-gen-v2` | `5e108bfd` | From `d4aca229`: the rewritten load generator, its runners, perf gate v2, PGO tooling | Kept, merged into the integration branch |
| `perf/lot12-integration` | `731ac830` | `8620d8d6` + fair + S1b + generator v2 (`026c04f9`), then the main line up to `4e35bd24` (`731ac830`), so it now carries the sleep-rule fix `1c3d8475` | Verified at `de47b5e8` (annex A7); `731ac830` not yet verified |
| `perf/lot12-single-owner-prototype` | `07251172` | Fair + the opt-in single-owner mode `--io-threads 0` (the prototype loop) | Experimental, not merged |
| `exp/lot12-one-pass-owner` | `b6532fd2` | The integration branch (`026c04f9`) + the prototype, reworked into one pass per wake; the main line's Keep Alive sweep and pass clock (`34703d7b`); E3b and E3c (`3a2e495a`), E3b off by default (`b6532fd2`) | Experimental, not merged; targeted tests only (section 5) |
| `exp/lot12-lazy-written` | `c27af9b5` | On `887d34f3`: a PUBACK write receipt that does not wake the coordinator (E1) | Experimental, unproven (no model), not merged |
| `perf/lot12-final` | `bf23635e` | The lot's final branch: the integration branch, the one-pass single-owner mode as an experimental option, experiment switches removed | Verified once, see "Final verification" |

## 2. Independent audit of Lot 11 and its fixes

Two read-only audit passes were made: the first on the Lot 11 range
`6915fbf3..51177ef2` (findings A1–A11), the second on
`perf/lot12-cpu-profile` at `6bafd53a` (B1–B11). Two reviews of the fixes
followed (R1–R7) and a review of the first Lot 12 commits (L1–L5 below;
their commit subjects carry no identifier). Each finding was handled test
first: a failing test commit, then the fix; a test that passed without a
fix meant "does not reproduce".

The full table (id, finding, reproduced or not, test and fix commits) is
annex A0. Of 34 findings, 26 were reproduced and fixed (B3 and B11 with
residuals); A8 was a model gap, A9 is not fixed by decision, R4 is a
documented limit, R7 a witness and model case, L5 and B7 no defect, B6
holds by construction on a 64-bit host and B10 is documented.

Two further fixes of the Lot 11 range precede the lot's first measurement
(`3d0c7a5b` / `ecace3be`, `1007c206` / `f4275423`); `f4275423` is the
"audited" baseline of every comparison below.

The behaviour changes these fixes introduce (among them: a journal that
lost a record of any kind now fails the run, B5) and what remains open of
the audits (A9, the wording of record 0068, B7 argued and not tested, no
model for the effect box of `MShardDetach` or for `RetainedOutput`) are
listed under annex A0.

## 3. Corrections to earlier reports

Reports 0049 and 0050 are not edited; this section records what in them no
longer holds.

**(a) Report 0050's verification summary.** It lists the `test-hooks` run
as two test binaries. The suite was not run in full:
`burst_of_distinct_session_opens_batches_into_fewer_log_commits` and
`retained_qos0_replay_batches_consume_commits_in_log_mode` already failed
under `--features test-hooks` at `51177ef2` (fixed by `e7ba5dd9`). The
lot's notes also report one failing workspace test at that head; it could
not be identified from the repository history and stays unconfirmed.

**(b) The load generator.** The pairs driver of `tools/arm64_bench/` as
used by reports 0049 and 0050 has four defects, confirmed by reading and by
measurement. A scheduled publication whose publisher window is full is
skipped without being reported (at 4:1:300000 on the Pi, 43 % of the
schedule was submitted), so the pairs cases of both reports are closed-loop
saturation runs, not a fixed offered load. Latency is measured from
submission, not from the scheduled time, so a broker whose slow
acknowledgements fill the window has the generator wait for it uncounted.
Loss is computed against submissions (report 0050's 48 volatile and 24 log
pairs runs). Above about 1,000 sends/s the generator busy-spins between
arrivals.

Affected: report 0049's pairs percentiles and every "lower latency"
statement, report 0050 sections 2 and 3 (p50 and p99) and its "3.4×–58×
lower latency than Mosquitto". With equal windows and latency from the
scheduled time (generator v2, section 9), at every valid matched rate of
the first Atom campaign Mosquitto had the lower p99: 0.17–0.36 ms against
0.28–0.53 ms for the best mqttiumd variant (annex A3). The old
from-submission figures give the same order (Mosquitto 0.11–0.26 ms). The
one-pass single-owner loop measured later has the lower p99 in one of its
two sustained cells in a single pass (section 5), so this order is not
general. The earlier tables that showed mqttiumd ahead were at saturation,
where Mosquitto's latency is the depth of its own queue, or at rates where
the old generator was itself saturated. Achieved throughput in those
reports stays meaningful. Matrix rows carry a separate bias (send attempts
timestamped, backlog reset beyond 50 ms, expected deliveries counted from
submissions) and were not re-measured.

**(c) The send window.** mqttiumd advertises Receive Maximum 8
(`receiving::MAXIMUM`, records 0046 and 0051); the old driver lowers each
publisher's window to the CONNACK value. mqttiumd therefore ran with a
window of 8, and Mosquitto with the driver's 64 (256 in the first version
of generator v2). CPU per delivery is affected by at most about 3 %, but a
ceiling at 4 pairs measures Receive Maximum × PUBACK latency as much as
CPU, and at 4 pairs and 20,000/s or more the old driver is not strictly
open loop against mqttiumd (it skips with the window full). Generator v2
now uses the least window of all targets and marks a clamped run invalid.

**(d) Saturation.** Every CPU ratio to Mosquitto in reports 0049 ("2.4 to
3.5 times") and 0050 ("2.4×–3.6×") comes from saturated pairs runs, where
mqttiumd's I/O threads batch about four packets per read and the
coordinator never sleeps. Below saturation the ratio is larger (section 4).
The matrix rows of 0050 that met their offered rate (fan-in at 60,000/s)
have no Mosquitto comparison.

**(e) Figures retracted within Lot 12.**

- "With PGO, mqttiumd costs 0.78x Mosquitto at 4 pairs" (Atom): an artefact
  of the closed-loop driver at 300,000/s offered; open loop at 40,000/s,
  PGO costs 2.16x Mosquitto, at a rate itself above the generator's valid
  range, so not established either.
- "PGO is 32 % slower on `mixed-256b-64k`" (Atom): the normal build
  saturated and batched while PGO kept up; at 20,000/s for both, PGO costs
  0.918x.
- The Atom "matched rates" of 15,000, 20,000 and 21,000/s and fan-out 7,400
  publications/s, and with them "single-owner at 1.02x Mosquitto", "one
  core halves the cost (1.06x)" and the single-owner PGO figures of
  1.22–1.37x: the generator used then was valid only up to about 8,000
  messages/s on that host; those figures measure a saturated generator.
- The Pi comparison of the old and new generators at saturation: mqttiumd
  cost 24–31 % less per delivery under generator v2 because v2 coalesced
  its writes. Saturation figures of the two generators are not comparable.
- Within this lot's own notes: the Pi profile of the prototype loop ranked
  "the per-pass sweep of every peer in `connections_at`" as a 4.2k
  instruction lever. On the one-pass code `connections_at` already visits
  only ready and pending peers (plus, every 100 ms, the due Keep Alives);
  what it costs is per visit (annex A2).

## 4. Main finding

At a matched offered rate below saturation, sustained by both brokers,
mqttiumd in its default threaded mode (2 I/O threads, volatile, QoS 1, 256
B) costs about three times Mosquitto's broker CPU per delivery on three
machines. Its own cost per delivery is 2.8–3.9x its saturated cost at the
rates below on the Pi and the Atom, and up to 6x at 10,000/s on the VM;
Mosquitto's rises too (2.3–3.6x), but less.

Raspberry Pi 5, `b549dc03`, old generator (open loop: runs below 99 %
submitted voided), six alternated passes (annex A1): Mosquitto 2.1.2
17.7–18.2 µs per delivery at 4:1 @ 5k, 4:1 @ 10k, 32:1 @ 20k and
32:1 @ 40k; mqttiumd 3.20x, 3.07x, 3.04x, 2.55x with 2 I/O threads and
2.96x, 2.96x, 2.98x, 2.21x with one. At saturation on the same host: 15.04
µs against 5.61 (2.68x) at 4 pairs, 17.79 against 6.32 (2.81x) at 32 pairs.
Head `4e35bd24`, one pass: 2.95x and 2.89x at 4:1 @ 5k and 32:1 @ 20k.

Atom C2750, `perf/lot12-integration` `026c04f9`, generator v2 `5e108bfd`
(window 8 for both, latency from the scheduled time), three passes (annex
A3): at 4:1 @ 5k, 4:1 @ 12k, 32:1 @ 6k and 32:1 @ 14k, 2.55x, 2.54x, 2.26x,
2.44x with 2 I/O threads and 2.33x, 2.07x, 2.06x, 1.95x with one.

Xeon VM (no PMU), `perf/lot12-fair` `2a7129a0`, old generator, CPU from
`/proc`, six passes (annex A4): 2.96–4.12x with 2 I/O threads and
2.49–3.90x with one, from 40,000/s down to 10,000/s. At saturation on the
VM: 141k/s at 14.3 µs against 151k/s at 5.8 µs (2.5x). So: 2.6–3.2x on the
Pi, 2.3–2.6x on the Atom, 3.0–4.1x on the VM with the default 2 I/O
threads.

**Mechanism in the threaded mode, as measured on the Pi at 4:1 @ 5k**
(annex A1, A2). One QoS 1 exchange at one message per wake costs mqttiumd
20 syscalls against Mosquitto's 10, 5.98 futex calls against none, and 5.99
context switches against 1.38. The coordinator wakes three times per
delivery: for the PUBLISH, for the "PUBACK written" completion, and for the
subscriber's PUBACK. Each wake was a productive pass followed by an empty
confirming pass (5.98 passes, 2.99 without progress, counted by a scratch
build). The futex calls and context switches are three coordinator sleeps
and three I/O-thread wakes or sleeps; only 294 of 74,859 wake calls found
the coordinator awake.

The coordinator's user instructions per delivery, classified by the first
frame of each sample (annex A2), are 42.1k at 4:1 @ 5k against 30.6k
saturated. All of the 11.5k extra are per-pass work (17.6k against 4.8k);
the useful work per message is 2.4k lower (14.1k against 16.5k). In cycles
the useful and store classes also pay about 7k and 3.7k more, for caches
gone cold while the thread slept. On the I/O threads the kernel takes 79 %
of the cycles at 4:1 @ 10k (73–74 % at saturation); on the Xeon VM the I/O
threads are about 80 % system time. On the Atom, in the direction only
(annex A3), syscalls go from 2.6 to 11.6 per delivery and each I/O thread
spends 87 % of its samples in the kernel: batching is lost, not work added.

The discriminating experiments point at the hand-off between threads on
different cores: on the Xeon VM all threads on one core cost 2.72x
Mosquitto instead of 3.82x, and one I/O thread is cheaper than two on all
three hosts. On the Pi one core is worse at low load (3.85x, 8.8 context
switches per delivery), so the cost of a cross-core wake differs by host.

This mechanism explains the excess of the threaded mode over its own
saturated cost; it does not explain the whole gap to Mosquitto. Even
saturated, mqttiumd executes three to four times Mosquitto's user
instructions per delivery, and once the hand-off is removed (section 5)
that per-delivery work is the larger part of what remains.

## 5. The single-owner mode

**What it is, and its status.** `--io-threads 0` runs without reactor
threads: the coordinator owns every connection's epoll registration and
does the socket I/O itself. It is opt-in and experimental; the default (2
I/O threads) is unchanged. It runs plain TCP with `--delivery-shards 0`
only: TLS or shards are refused at startup (`single_owner_unsupported`).
Two loops were measured.

- *The prototype* (`9fe8d2a6`, `ff7366bc`, `07251172`): one bounded
  transport pass (500 µs or 256 KiB) after each coordinator pass. Its wait
  protocol (SeqCst `sleeping` / `pending` handshake) is tested by a
  randomised 2,000-round test, not modelled. The compatibility matrix gives
  identical results with and without the flag (137 scenarios).
- *The one-pass loop* (`exp/lot12-one-pass-owner`): one `epoll_wait` per
  wake, blocking unless the previous pass left work; one clock reading per
  pass, used by the tick, the budget, every coordinator step and the next
  wait; the reported sockets are read, a coordinator step runs, the writes
  it produced are flushed at once, and a write completion raised by that
  flush is taken by the next step of the same pass; no zero-timeout harvest
  poll and no self-wake through the eventfd; one 500 µs / 256 KiB budget
  per pass (`bdb24df9`). In this mode a short read clears the read owed, so
  the `EAGAIN` read that proves the socket drained is not made
  (`a72b666f`). `34703d7b` merges the main line's Keep Alive sweep and pass
  clock; `3a2e495a` and `b6532fd2` add the E3 steps (section 6).

**Not proven.** No TLS and no shards in this mode. No model and no
adversarial review of the one-pass loop: the "no lost signal" argument is
the prototype's; the in-pass completion rule (`!ran && !signalled &&
(!turned || settled())`) and the short-read rule (which relies on Linux
edge-triggered semantics, untested with read-side backpressure) are argued,
not checked. E3c's completion deferred by up to 1 ms is untested against
Keep Alive, closing and takeover, and `MWake` does not describe it. The
single-owner PGO builds have no held-out gate. Only targeted tests were run
on the one-pass branch (annex A7); log and durable modes, takeover,
shutdown under load, 2,000 idle connections and fan-out were not. The Atom
and Pi figures of the one-pass loop are one pass per cell.

**CPU at matched rate.** Ratio of broker CPU per delivery to Mosquitto's in
the same session, range over the measured pair shapes; per-cell values in
annex A9. "Morning" is the campaign of the first draft, "evening" the one
after the one-pass loop.

| Host, campaign (generator, passes) | Threaded, 1 I/O thread | Old prototype | One-pass loop | One-pass, PGO |
| - | - | - | - | - |
| Xeon VM, morning (old, 6) | 2.49–3.90x | 1.45–1.88x | — | — |
| Xeon VM, evening (old, 6) | 2.44–4.07x | 1.46–1.83x | 1.40–1.66x (1 CPU), 1.38–1.82x (3 CPUs) | not measured |
| Pi 5, morning (old, 6) | 2.21–2.98x | 1.41–2.32x | — | — |
| Pi 5, round 9 (old, 1) | 2.15–2.96x | 1.40–2.31x | 1.40–2.10x | — |
| Pi 5, round 10 (old, 1) | 2.07–3.10x | — | 1.37–2.18x | 1.26–1.59x |
| Atom, morning (v2 `4d17d5be`, 4) | 2.05–2.32x | 1.56–1.70x (1.77x fan-out) | — | — |
| Atom, evening (v2 `5e108bfd`, 1) | 1.95–2.28x | 1.60–1.86x | 1.58–1.74x | 1.30–1.38x |

The lower end on the Pi is 32:1 @ 40k, where every build already batches;
below 20,000/s the one-pass loop is 2.07–2.18x there. In the Atom evening
campaign the single-owner columns cover 4:1 @ 5k and 32:1 @ 6k only: at
12,000 and 14,000/s its one core is saturated and those cells are not
costs. The Pi PGO build was made by hand, trained on the measured shapes
with E3b on: an upper bound. The Atom PGO build used a manifest switched to
`--io-threads 0`, not committed, and was checked by a second pass (1.36x,
1.30x). The VM has no PMU and its Mosquitto reference drifts between days
(section 10); at 4 pairs and 20,000/s or more the old driver is not
strictly open loop against Receive Maximum 8 (section 3c).

**Latency** (p99). Xeon VM at 4p@20k, from submission: one-pass 0.36 ms,
Mosquitto 0.42, threaded with 1 I/O thread 0.66 (morning: prototype 0.32,
Mosquitto 0.60, threaded 0.53). Pi, from submission, single runs and noisy
(one run reached 1.42 ms for the threaded build, one 0.67 ms for the
one-pass loop): one-pass 0.05–0.12 ms in most runs below 40,000/s against
0.06–0.24 for the threaded build, but 0.31–1.78 at 32:1 @ 40k against
0.18–0.24 (Mosquitto 0.02–0.03). Atom, from the scheduled time, one pass:
0.286 ms at 4:1 @ 5k against 0.821 for the threaded build and 0.418 for
Mosquitto, but 0.423 at 32:1 @ 6k against 0.313 (135 %) and 0.215; with PGO
0.19–0.24 ms, below every threaded build; at 12k and 14k, where its core
saturates, 1.25 and 12.7 ms (PGO 0.72 and 6.5).

**The saturation price.** The single owner is one core; its peak is lower
than the threaded build's on every host (deliveries/s; annex A9):

| Host | Single owner | Threaded reference | Price |
| - | - | - | - |
| Xeon VM, prototype | 122–124k (4 pairs), 117–124k (32) | 141k / 148k (2 I/O), 141k / 146k (1 I/O) | −12 to −21 % |
| Xeon VM, one-pass | 133k, 126k | 1 I/O: 137k, 149k | −3 % / −15 % |
| Pi 5, prototype | 105.8k, 80.3k, 56.6k (4, 32, 128 pairs), 171k fan-out | 2 I/O `b549dc03` | −6.5, −19.5, −20.6, −9.9 % |
| Pi 5, one-pass | 108.3k, 91.7k | 1 I/O `4e35bd24`: 146.9k, 114.3k | −26 % / −20 % |
| Atom, prototype (old generator) | 19.8k, 19.0k | 25.6k, 26.5k | −23 % / −28 % |
| Atom, one-pass (one pass) | 10.7k, 13.5k | 1 I/O: 17.4k, 28.0k | −38 % / −52 % |

Mosquitto's peaks in the same campaigns: Xeon 148–153k, Pi 162–181k, Atom
25.2k and 28.4k. At saturation the one-pass loop costs 25–42 % less CPU per
delivery than the threaded build on the Pi and the VM, but more on the
Atom, where its one core (about 11–14k deliveries/s) is the limit (93.0
against 78.4 µs at 4 pairs). On the Pi, PGO lifts its peak to 132.4k and
100.3k (+22 % / +8 %); the Atom PGO build's peak was not measured.

**Where the cost went** (annex A11). On the Pi at 4:1 @ 5k the prototype
made 7.09 coordinator passes per delivery (about 3.5 per wake), 10.2
`epoll_pwait` of which 8.2 returned nothing, and 47.9 clock reads. The
one-pass loop makes 1.99 passes, 6.0 clock reads and 6.0 syscalls per
delivery (Mosquitto 10), with no empty poll and no `EAGAIN` read; user
instructions fall 55.2k → 41.8k (−24 %) and their excess over saturation
22.6k → 10.0k, but context switches double (0.98 → 1.92: every wake now
blocks in `epoll_wait`), kernel instructions fall only 8 % and task-clock
6–10 %. On the Atom the loop meets the same poll target (syscalls 11.5 →
5.8 per delivery, none empty), but CPU falls only 2–6 %, within that host's
noise, and user instructions 9 % at 4 pairs and not at 32: the remaining
excess there is per-message work (50.5k per delivery against 39.8k
saturated, Mosquitto 9.5k).

**Cost per wake and per delivery.** A linear fit of CPU per delivery
against sleeps per delivery on the Xeon VM gives the old prototype 9.8 µs
per wake + 20.1 µs per delivery, the one-pass loop 7.3 + 19.1, and
Mosquitto 5.0 + 11.8. The VM's user/system split from `/proc` is attributed
at the scheduler tick, so the fit uses total CPU only. Sleeps per delivery
did not fall (one-pass 1.4–1.9, Mosquitto 1.7–1.8): the loop made each wake
cheaper and removed none. On the Pi the E3d probe (section 6) shows why:
each delivery really is two arrivals, and Mosquitto sleeps twice too. Above
Mosquitto at 10,000/s on the VM about 4.3 µs come from the wakes and about
7.3 µs from per-delivery work: the per-delivery work is now the larger
lever. Callgrind on the VM (annex A10) gives the coordinator 33.1k
instructions per delivery saturated and 45.6k at 1,000/s with its wakes,
against Mosquitto's 9.7k and 9.8k: without wakes mqttiumd executes 3.4x
Mosquitto's instructions. The largest inclusive entries at saturation are
`drain_inputs` (27.4k, of which the inlined core 23.5k),
`dispatch_immediate` 8.6k, `Sink::try_submit` 7.6k, `plan_change` 6.7k and
`apply_draft` 6.5k. On the Pi after PGO the kernel side (37–38k
instructions per delivery, Mosquitto 31k, two sleep/wake cycles) is larger
than the user side (33k).

## 6. What was tried, with its measured effect

"Saturation" is the 6-pass campaign or the perf gate against the previous
step; "matched" is the Pi protocol of section 4 unless said. Instruction
deltas are callgrind on the gate shapes (annex A6). "One pass" marks
figures from a single pass per cell.

| Change | Where | At saturation | At matched rate | Verdict |
| - | - | - | - | - |
| Saturation-path steps on the Pi: C0–C4, inline threshold, hot small functions, by-value copies, overflow checks, `#[inline]`/`#[cold]` in the pure crates, recipe moved once (annex A8) | `0d2b78bf` … `81c6e759` | 12 kept, 12 killed or not adopted; cumulative Ir −9.4 % / −7.8 % (annex A6) | not measured step by step | — |
| Immediate reply of a synchronous store result | `5327001f`, reverted `f1327919` | Ir +0.42 % / +0.58 %, cycles +1.5 %, deliveries/s −1.2..−1.8 % | — | killed: correct (11 differential scenarios pass, a mutant is caught by 6), but a loss |
| No `recv` without a read owed | `90af1418` (fair, integration) | −0.2..−2.3 % | syscalls 20 → 16 (Pi); CPU −1..−5 % (Pi), −2..−3 % (Atom); p99 at 32:1 halved (Atom) | kept |
| Per-pass gate: one clock reading per pass | `7a48055a` | — | user instructions −1.0 % | kept |
| Per-pass gate: a pass without a pending Will connect skips its scan (G2) | `2da34377`, reverted `0087dd93` | Ir −0.1 / −0.2 % | within spread | dropped |
| Per-pass gate: a settled pass ends in the wait, no confirming pass (G3) | `4abea1ef`; made safe by `1c3d8475`, model `431b1abd` | Ir −1.1 / −0.5 % | user instructions −10 %, task-clock only −1..−2 %; kernel cycles, futex and context switches unchanged | kept |
| Per-pass gate: the wait and interval checks use the pass's clock | `ab68f460` | Ir −0.7 % | coordinator instructions −1.9 %, task-clock noise | kept |
| Per-pass gate: housekeeping due-time gate | not committed | Ir nil | instructions −1.6 %, time noise | dropped |
| Keep Alive sweep visits only due connections | `fe01b298` | Ir within the plays | with 2,000 idle connections: instructions −9.4 %, task-clock −4.2 %, p99 −40 %; neutral without | kept |
| S1 co-located inline row (volatile store) | `190c0aa7` (s1b, integration) | Atom: CPU −3.3 / −5.2 %, Ir −2.7 / −3.2 % | not measured alone | kept |
| S1b the row after a reopen or an epoch opening | `2d96a3e9` | compact share 0 % → 99.7–100 % after a restart; CPU −1.3..−2.4 % | — | kept |
| `--io-threads 1` (configuration only) | — | Atom, old generator: faster on every shape (+2..+20 %), 7–33 % cheaper; generator v2: +5 % at 4 pairs, −7 % at 32; VM: same ceiling | Pi −1..−15 %, VM −10..−16 %, Atom −10..−25 % | open decision |
| All threads on one core (`taskset`) | — | — | Pi +20..+28 % at 4 pairs; VM −29 %; Atom about −50 % but generator-bound (3e) | not a product change |
| E1 lazy "PUBACK written" receipt | `c27af9b5` | not measured | one pass: task-clock −8 % (2.62–2.96x Mosquitto against 2.98–3.22x), futex 6 → 4, context switches 6 → 5, syscalls 20 → 18; p99 mixed | experimental, unproven: no model, flag ordering argued, no unit test of the lazy path |
| Single-owner prototype | `07251172` | peak −6.5 % to −28 % | section 5 | experimental |
| One-pass single-owner loop | `bdb24df9`, `34703d7b` | Pi +3 % / +9 % over the prototype | Pi: passes 7.1 → 2.0, clock reads 47.9 → 6.0, user instructions −24 %, task-clock −6..−10 %; Xeon −4..−16 % against the prototype; Atom −2..−6 % (one pass, within noise) | experimental |
| Short read clears the read owed (single-owner only) | `a72b666f` | — | Atom, one pass: `recvfrom` 4 → 2, syscalls 7.7 → 5.8 and 7.3 → 5.4, CPU −1..−4 % | experimental; rule argued, not checked |
| E3a visit only marked peers per step | not changed | — | premise did not hold: `connections_at` already visits only ready and pending peers; the cost is per visit | not done |
| E3b a task's burst ends after a productive turn with nothing more owed | `3a2e495a`, off by default `b6532fd2` | — | one pass: user instructions −1.5k | dropped: fails the quiet-peer-beside-a-flood fairness test in about half the runs (4 of 7, PINGREQ p99 76–120 ms against 50 ms); cause not found |
| E3c write completions of a settled pass deferred to the next pass | `3a2e495a` | +0.6 % / +1.4 % deliveries/s (noise) | one pass: user instructions −1.8k, steps 3 → 2 per delivery (inferred), task-clock within noise | kept on the experimental branch; up to 1 ms late completion untested against Keep Alive, close and takeover |
| E3d one non-blocking peek after a writing pass | `3a2e495a`, off | — | empty 99 % of the time, +1 syscall, context switches unchanged | rejected: each delivery is two arrivals |
| PGO | tooling only | section 7 | section 7 | open decision |

Net E3 on the Pi without PGO: user instructions −7.5 %, task-clock
unchanged (kernel cycles +1k, context switches 1.92 → 1.99).

**Estimates that measurement refuted.**

- "The empty reads drive the unsaturated cost": 55–66 % of them removed,
  syscalls −16..−37 %, CPU −2..−3 % (Atom); the I/O threads then sleep and
  wake more.
- "Removing the syscalls removes the cost": the one-pass loop halves the
  syscalls per delivery on the Atom and CPU falls 2–6 %; on the Pi the
  removed syscalls were cheap zero-event polls (kernel instructions −8 %).
  Likewise the removal of the confirming pass (G3) cut 10 % of user
  instructions and 1–2 % of task-clock.
- "Single-thread I/O will increase throughput": the single-owner mode
  lowers the peak on every host (section 5). "Single-owner halves the cost,
  1.06x Mosquitto" (Atom, from one-core pinning): at valid rates the
  prototype costs 2.27x on the Pi, 1.45–1.88x on the VM and 1.56–1.77x on
  the Atom; the one-pass loop 2.07–2.18x, 1.40–1.66x and 1.58–1.74x.
- "Skip the futex wake when the coordinator is awake": upper bound 0.012
  futex per delivery at 5k/s; at one message per wake the coordinator is
  always asleep when signalled.
- The S1 specification expected −4..−7 % Ir; measured −2.7 / −3.2 %. A
  binary diff of the PGO build estimated −8..−10 % instructions reachable
  by hand; the lot's hand changes reached −9.4 % / −7.8 % Ir (annex A6) but
  only about −2..−5 % CPU per delivery at saturation (perf gate of
  `4e35bd24` against the audited build: qos1 pairs 1.003 / 0.973, qos0
  bursts 0.978 / 0.961).

The stop rule set on 29 November (at most 1.5x Mosquitto at matched
throughput, PGO build, p99 within 110 % of the threaded build, at least
95 % of peak throughput) is met in full by no configuration on any host. No
threaded variant meets its CPU term. The one-pass loop meets it on the VM
without PGO in four of six cells (1.40–1.50x) but keeps 97 % of the
threaded peak at 4 pairs only (85 % at 32); with PGO it meets it on the
Atom in the two cells it sustains, which keep 48–62 % of the peak (non-PGO;
the PGO peak was not measured), and on the Pi in one cell of four (1.47x at
4:1 @ 10k).

## 7. PGO

The tooling (`tools/build_pgo_dist.sh` and `tools/pgo/manifest.json`,
`138095d4`, copied onto `tools/bench-gen-v2`) is opt-in: `Cargo.toml`
profiles and the ordinary `dist` build are unchanged. It refuses a dirty
tree (or records it), keeps eleven held-out shapes disjoint from its nine
training shapes, records provenance and with `--rebuild-check` requires
identical bytes from a second stage-2 build (obtained). At saturation
(annex A5): Pi −13.8 % / −7.9 % task-clock (trained and measured on the
same shapes); Atom −33 % on the trained shapes and −4.5..−40 % on held-out
shapes. Below saturation, at valid rates, the gain of the threaded build
falls to 9–16 % (Atom, generator v2), because PGO acts on user cycles and
the unsaturated cost of the threaded mode is mostly kernel-side.

On the single-owner loop the gain below saturation is larger, because its
cost is mostly user work: 19–21 % on the Atom (one-pass, second pass
checked; threaded 10–12 %) and 26–28 % on the Pi at the three lower rates
(8 % at 32:1 @ 40k). The standard manifest trains `--io-threads 2` and does
not profile this loop; neither single-owner build has a held-out gate, the
Pi build has no rebuild check, and both are upper bounds (Pi: trained on
the measured shapes; Atom: an uncommitted manifest).

Rule learnt from the retraction in 3e: two builds are compared at an
offered rate both sustain, with no loss or refusal; a saturation throughput
ratio is a separate, one-sided check. The closed-loop forms of
`run_perf_gate.py` cannot catch this effect. Not established: the 2.3x PGO
capacity gap seen at 40,000/s on the integration branch, which is far
larger than the matched-rate gain and was not checked; any big-core figure.

## 8. Product defects found on the way

- **Fairness with large payloads (threaded).** A busy task's burst was
  bounded only by 64 turns; with 64 KiB frames one turn wrote up to 4 MiB,
  so a quiet peer on the same I/O thread waited 300 ms (p50, 2 I/O threads)
  to 1.4 s. Fixed on `perf/lot12-fair` and the integration branch, not on
  `perf/lot12-cpu-profile`: tests `2af193e8`, a 500 µs pass budget
  `201f55a5`, a 256 KiB output cap per turn `2a7129a0`. PINGREQ p99 320 ms
  → 6.7–10.8 ms; no cost at saturation.
- **Keep Alive lateness.** Behind such bursts the close of a silent client
  came up to 2.27 s after its CONNECT (bound 1.5 s + the 100 ms sweep);
  never early. After the fix: 1.59–1.60 s; bounds test `bab96cb8`
  (`887d34f3`).
- **The coordinator's sleep rule (G3).** Review found two cases in which a
  pass could end in the wait with work left. The message-expiry case
  reproduced (`48ec37c4`) and was fixed (`1c3d8475`: an accepted control
  request counts as progress; scan-left flags), and is stated in `MWake`
  with mutant and liveness configurations (`431b1abd`, 53 TLC
  configurations as declared). The session-expiry case did not reproduce
  (one expiry is applied per pass, and `settled()` sees the rest). The
  integration branch carries the fix since `731ac830`.
- **Idle-connection sweep cost.** With 2,000 idle Keep Alive connections
  the 100 ms deadline sweep visited and sorted every peer: +22 %
  coordinator instructions per delivery at 5k/s. Fixed by `fe01b298`.
- **Single-owner.** A stale self-signal (`07251172`). A quiet peer beside a
  64 KiB flood misses its 50 ms bound in a debug build (`fe2a051e`,
  committed failing); on the Atom the debug-build flood tests fail for the
  threaded and single-owner modes alike (p99 101–115 ms), and pass in
  release. E3b made the same test fail in release in about half the runs on
  the Pi; it is off by default (`b6532fd2`).

## 9. Measurement tooling

Generator v2 (`tools/bench-gen-v2`, `5e108bfd`, tests first in `06f4cf9e`)
measures latency from the scheduled time, accounts for every scheduled
slot, uses equal windows (default 8, the least of all targets) and marks a
run invalid for lag, under-submission, incomplete delivery, a saturated
generator, host load, shared CPUs, a clamped window or a stale binary
(annex A13). It is valid on the Atom up to about 15,000 messages/s at 4
pairs, 17,000 at 32 and 30,000 deliveries/s fan-out 1×4; `5e108bfd` was not
run on the Pi, and the Xeon VM used only the old generator. A saturated
single-owner core is not detected: those runs stay valid, and CPU per
delivery equal to one core per rate is the sign. Perf gate v2 exists and
was not run as a gate.

## 10. Method and hosts

| Host | Limits | Noise floor |
| - | - | - |
| Raspberry Pi 5, 4 × Cortex-A76 at 2.4 GHz, kernel 6.18.60, governor performance; broker CPUs 0–2 (single owner: CPU 0), generator and perf CPU 3; Mosquitto 2.1.2 (system) | 4 cores: one generator core; swap held old pages, so runs with any page swapped out were voided; no uprobes (call counts by hardware breakpoints) | A/A: medians within 0.4 %; single passes ±1 % (4 pairs) to ±6 % (32 pairs) |
| Intel Atom C2750, 8 small cores at 2.4 GHz, no L3, no turbo, `pti=off`, C-states on; broker CPUs 0–2 (single owner: CPU 0), generator 4–5; Mosquitto 2.1.4 (owner's CMake build, not the pinned reference) | Generator-bound above about 15,000 messages/s (v2) or 8,000 (earlier); 4-pair cases bimodal; slow-host timing tests fail (annex A7); clock-read counts by uprobe are lower bounds | 6-pass medians ±1 %; single passes 0.95–1.07, run to run about 3–5 % |
| Xeon VM, 4 vCPU Firecracker at 2.10 GHz, shared host, no PMU; broker CPUs 0–2 (single owner: CPU 0 or 0–2), generator CPU 3; Mosquitto 2.1.4 (pinned archive) | No perf counters or profiles (callgrind only); old generator only; the Mosquitto reference drifted +23–26 % between 28 and 29 November with the same binary, so only ratios within one campaign are compared | Saturated A/A: ±15 % deliveries/s, ±12 % CPU; unsaturated A/A at 4p@20k: 0.2 %; one-pass 10k cells noisy (29.6–37.5 µs) |

The commands and the helper scripts are listed in annex A12. The
verification of the heads (tests, models, gate) is in annex A7.

## 11. Not run, not established, and open decisions

Not run or not established: any bare-metal big-core x86 server (the primary
target); a perf counter or profile on the Xeon VM; the stop rule with PGO
under generator v2 on any host but the Atom; perf gate v2 as a gate; QoS 2,
TLS and durable modes below saturation (except PGO's held-out shapes);
16-pair and fan-out matched tables on the integration branch; generator v2
`5e108bfd` on the Pi; what section 5 lists as not proven for the
single-owner mode; a model for the lazy receipt (`MLaneOwed`, `MWake`); a
two-core single-owner variant and an adaptive hand-off; Kani (no pinned
file was touched); cross-host and slow-disk runs. The matched figures of
the Pi and the VM use the old generator, valid there in CPU per delivery
(open loop checked, window effect at most about 3 %) but not in latency.

### Decided on 29 November 2026

The owner took these decisions after an external review of this report and
of the plan for lots 13 to 18.

1. **The stop rule is restated as two profiles**, since no single
   configuration meets all three guards today (section 6):
   - *efficiency profile*, single-owner mode: CPU per delivery at most 1.5x
     Mosquitto's at a matched offered rate below saturation, with a p99
     guard;
   - *peak-throughput profile*, threaded mode: sustained peak throughput.

   The stop rule of 29 November in the missions index is superseded on
   this point; how each profile's guard is set (the p99 reference, the
   peak reference, generator v2's validity rules per host) is still to be
   written down with the rule.
2. **No adaptive hand-off of the reactor at run time in the next lot.**
   Two static modes: threaded, the default, and single-owner, opt-in, to
   be completed properly: TLS, a model of its wait and short-read rules,
   and E3c's deferred write completion either proved or removed. This is
   the coordinator's decision under the owner's delegation, following the
   external review and the team reviewer's earlier position. Shipping the
   single-owner mode as a supported option needs a decision record; none
   is written here.
3. **All work is pushed to the repository's remote.** Only a merge into a
   production branch needs the owner's consent.

### Decided on 29 November 2026 by the coordinator under the owner's delegation, after an independent review

1. **Record 0068 (`.mlog` v2 backward footer, still proposed, format not
   released): the forged-footer case is closed by authenticating the
   footer with a per-file secret**, not by a salted CRC. The case (A9): a
   client payload carrying a valid-looking footer makes recovery refuse a
   genuine torn tail. The reviewer showed that a salt in the 16-bit flags
   field gives only 65,536 values, and that CRC32C is linear with a 32-bit
   tag. Decision:
   - a random 128-bit per-file key, generated when the file is created
     and stored in the header;
   - a keyed MAC over the frame offset and length, with a tag of at least
     96 bits, in place of `footer_crc`;
   - the header's integrity is verified before recovery may truncate, so
     that a damaged key cannot make every genuine footer fail and be read
     as a torn tail;
   - the format version stays 2, since nothing was released;
   - the physically ambiguous straddling cases remain a documented limit.

   This needs a revision of record 0068's text (the owner accepts
   records) and an implementation, both assigned to the next lot. Open
   implementation point: the MAC primitive must respect the store crate's
   dependency rules.
2. **Record 0050 (acknowledgements keep the order of reception on a
   connection): the answer of a duplicate PUBLISH received while the first
   reception of that identifier is still unanswered keeps the first
   reception's place.** This is the opposite of today's behaviour, which
   places it at the copy and lets the acknowledgement of a later
   publication leave first (`[8, 7]` for 7, 8, then 7 again). The
   reviewer's reasons: record 0050 exists to protect clients that match
   acknowledgements against their oldest outstanding publication, and such
   a client can reject PUBACK 8, or complete 7 while its admission is
   still unknown; MQTT 3.1.1 orders retransmissions relative to one
   another, so retrying 7 after sending 8 is no violation. The original
   ordering position is kept separately from the latest receipt serial;
   refreshing that serial consumes no extra Receive Maximum slot. Today's
   order is therefore a defect, to be fixed test first in the core at the
   start of the next lot: the witness committed in Lot 12 (`845fc3b7`)
   documents the current order and will be inverted. Record 0050 needs a
   clarifying amendment (the owner accepts records).
3. **A lost journal record fails the run by default** (`events_unavailable`,
   no clean `stopped`), as since `ce797e94` (B5), including records that
   were ignored on purpose before. Kept as is; an explicitly selected
   tolerant mode is left to the policy lot.

### Still open

The owner marked items 1 and 3 "to confirm, relevant"; item 2 was raised by
a second external review.

1. **`--io-threads 1` as the default of the unsharded mode.** One I/O
   thread is cheaper below saturation on all three hosts and as fast at
   saturation on the VM; on the Atom it was faster with the old generator
   and 7 % slower at 32 pairs with generator v2. The exception is bulk
   64 KiB traffic, where two I/O threads keep about twice the bandwidth
   (669–713 against 251–343 MiB/s).
2. **What the I/O threads are for.** In the threaded mode MQTT decoding
   and encoding run on the coordinator (record 0044 gives them to the I/O
   threads; the code has overtaken the text, see the open conditions). An
   external review compares Redis 8, where everything runs on the main
   thread by default and the opt-in I/O threads also parse. For mqttiumd
   that argues for the single-owner loop as the eventual default once it
   is hardened, and for I/O threads that carry real work when enabled.
   Owner decision, next to the I/O-thread default.
3. **Whether the sharded mode (`--delivery-shards K`, record 0066) leaves
   "experimental".** Missions L14 and L15 size their barrier matrices and
   models on K = 2, so this decision gates L14 slice 3 and L15 slice 15.0.

PGO in the release path (a proposed record: profile regenerated in the
release job, profile, manifest and toolchain digests archived beside the
artefact; `[profile.release]` stays non-PGO) also stays open. Its gain
below saturation is 9–16 % threaded and 19–28 % single-owner; a release
profile for the single-owner loop needs its own training shapes and a
held-out gate.

## 12. Next lever and what was set aside

**The next lever is the per-message work of the core.** Without wakes the
coordinator executes 3.4x Mosquitto's instructions per delivery on the
Xeon VM (33.1k against 9.7k, annex A10). The chain
`Outbox::dispatch_immediate` (8.6k) + `Sink::try_submit` (7.6k) and the
plan and apply steps (`plan_change` 6.7k, `apply_draft` 6.5k,
`apply_change` 4.7k, inclusive and overlapping) carry most of it.

- **Candidate: a steady-state QoS 1 fast path**, proven equivalent to the
  general path by differential tests. The lot's differential harness for
  the "immediate reply" experiment (section 6: 11 scenarios, a mutant
  caught by 6) exists and can be its basis. It is a structuring change of
  the core and is to be argued before it is built: an earlier fusion
  proposal was rejected as "two state machines to prove".
- **Compacting `Input` and `Effect`** to remove value moves (the 113
  `memcpy` calls per delivery, annex A10) has a ceiling of about 10 % of
  the coordinator's instructions. It needs a contract decision with a
  borrowed-submission design; a design that hands the adapter a mutable
  slot was challenged, because an adapter could lose a refused effect.

- **Allocations on the hot path; candidate, not measured.** The sites are
  confirmed in the code. `INLINE_FRAME_CAP` is 30 bytes (`net.rs`), so
  every frame above 30 bytes takes `FrameBytes::try_zeroed`: a heap `Vec`
  zero-filled before the socket read. `codec.rs` then copies the payload
  out of that frame into a new `Arc<[u8]>` (`SharedBytes::copy_from`) and
  the frame is freed; `FrozenRecipe::freeze` allocates an `Arc<Recipe>`
  per command. Measured in round 8 (Pi, 4 pairs at 5,000/s): 5.41
  `malloc` per delivery cost about 1,260 instructions per delivery in
  total (about 115 per `malloc`/`free` pair), about 3 % of the user
  instructions. At 256 bytes this is not a major lever, contrary to the
  second external review's wording. For large payloads it is one
  zero-fill and one copy of the whole payload per PUBLISH on top of the
  socket read: two extra passes over 64 KiB. Candidates: read the frame
  directly into the shared buffer the payload will reference (no
  zero-fill, no second copy), a contract-visible change of `SharedBytes`
  still to be designed; and a one-off control run with another global
  allocator to bound what allocation costs (a measurement, not a
  dependency decision).
- **Decoding and encoding on the I/O threads; candidate, not measured,
  for the peak-throughput profile only.** In the threaded mode the
  coordinator decodes and encodes MQTT; moving that work (TLS stays there)
  onto the I/O threads would let the hand-off buy coordinator time. It
  removes no wake, so it does nothing for the cost below saturation. The
  question of what the I/O threads are for is listed under "Still open"
  (section 11).

The second external review's projected gains (−12k to −15k instructions
per delivery, a core at 11–14k with PGO) are estimates it does not
support with a measurement, and are not taken up here.

**Blind spots of the lot.**

- *Receive Maximum is fixed at 8* (`receiving::MAXIMUM`). On a real
  network one QoS 1 publisher is bounded by 8 / round-trip time: 400
  messages/s at 20 ms, 160 at 50 ms. No loopback benchmark shows it.
  Making it configurable is planned in L15 slice 15.4.
- *Lot 12 measured the volatile mode only*, on a Pi, an Atom and a VM
  without PMU. There is no bare-metal x86 server (the primary target) and
  no durable mode (`.mlog`, SQLite, group commit); the bare-metal campaign
  must include durable shapes.

Two claims of the first external review are doubtful:

- adding `#[inline]` to the volatile store's handle wrapper
  (`snapshot.rs`) is unlikely to help: the `dist` profile uses fat LTO
  with one codegen unit, and the profile already attributes that code as
  inlined;
- "minor contract change" understates the effect-submission change, which
  changes how every adapter receives and may refuse an effect.

**Set aside:** an adaptive hand-off (decision 2 above); io_uring (the
single-owner loop already makes 6 syscalls per delivery, and the
remaining cost is in user space); further isolated inlining (section 6:
−9.4 % Ir for −2..−5 % CPU at saturation); E3b (fails the fairness test)
and E3d (empty 99 % of the time).

## Final verification

Run once on the x86-64 test machine (Atom C2750) on `perf/lot12-final` at
`bf23635e`.

| Check | Result |
| - | - |
| `cargo fmt --all --check` | clean |
| `cargo clippy --workspace --all-targets --locked -- -D warnings` | no warning |
| `cargo clippy -p mqttiumd --features test-hooks --all-targets -- -D warnings` | no warning |
| `cargo test --workspace --locked` | 90 test binaries pass; two flood fairness tests fail in the debug build (below) |
| `cargo test -p mqttiumd --features test-hooks --locked` | passes except the tests named below |
| `python3 models/check_models.py` | 20 models consistent |
| lab `validate` | accepted, 17 documents |
| the six files pinned by `proofs/credits/BODY.sha256` | unchanged since `51177ef2` |
| `tools/test_perf_gate.py`, `tools/test_perf_gate_v2.py` | 12 and 50 pass |
| `cargo test --release -p mqttiumd --test fairness --test single_owner` | 2 of 2 and 7 of 7 pass |

Failures that remain, each rerun alone once:

- `threaded_serves_a_quiet_peer_and_its_timers_beside_a_large_payload_flood`
  and `single_owner_serves_a_quiet_peer_and_its_timers_beside_a_large_payload_flood`
  (and, under `test-hooks`, the single-owner flood test) miss their p99 bound
  in the debug build on this machine and pass in the release build. They are
  new in this lot.
- `concurrent_churn_refusals::fanin_16x1_qos1_zero_refusals_and_fast_drain_in_volatile_mode`
  under `test-hooks` overruns its drain bound (10.9 s); it fails the same way
  on the integration branch before the single-owner mode was merged.

The verification found and fixed one regression of the default mode: the
merge of the one-pass loop had made every reactor thread skip the burst-time
check after its first advancing turn; the skip is now limited to the
single-owner mode (`06db9a64`).

What was tidied for the final branch: the environment switch of the
experiments is removed (the early end of a burst and the non-blocking peek
are gone, the deferred write completion is the behaviour); `--io-threads 0`
with TLS or with delivery shards is refused by the command line, the
configuration file and the library entry, with a test for the latter; the
readiness line and the help text name the mode experimental.

Two control measurements, one pass per cell: the default path is unchanged
(4 pairs at 5,000/s, one I/O thread: 213.7 µs of CPU per delivery against
210.6 for the integration build, +1.5 %, within noise); the single-owner mode
reproduces the earlier measurement (1.55x Mosquitto at 4 pairs and 5,000/s,
1.51x at 32 pairs and 6,000/s).
