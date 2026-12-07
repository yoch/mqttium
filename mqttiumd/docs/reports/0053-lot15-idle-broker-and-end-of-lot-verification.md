# Lot 15 — an idle broker without a periodic pass

**Report of 8 December 2026.** Lot 15 ran from 5 to 7 December 2026 on
the integration branch `dev/lot15`, from the lot's base `d990dd00` (the
head of `dev/lot14`, 5 December) to `195529b8` (367 commits). It closes on
`7e9bbc9c`: the candidate `dev/lot15-cand` (`0b9bd364`: six more commits,
three of CPU work and three on the Keep Alive witness) and the register
record `audit:L15-DRIFT5` on top of it, to which `dev/lot15` was then moved
forward. Nothing of it is on `main`. Its
objective: an idle broker makes no periodic wake-up (the 20 ms tick of the
coordinator is removed), CPU work on the per-message path, a batched
re-certification of the conformance register, and an end-of-lot
verification with a performance comparison against the lot's base. The
first and the third are delivered; the verification passed after three
repairs (section 4); the comparison found a CPU regression that the lot
reduced but did not remove: what remains over the base is stated per cell
in section 3.4, and the next lot's first performance work in section 6.
Raw outputs and helper scripts stay outside the repository; every number
below is copied from the output that holds it.

Mission L15 of [`../missions/`](../missions/README.md) (one policy plane)
was not the subject of this lot and is not started.

## 1. Scope and state

| Branch (on `origin`) | Head | What it holds | State |
| - | - | - | - |
| `dev/lot15` | `195529b8` during the verification, `7e9bbc9c` at the close | The lot: idle broker, deadline machinery, refusals released by their producers, CPU work, log-store durability, re-certification, end-of-lot repairs | Integration branch; gates of section 4 green at `195529b8`; moved forward to the candidate and its register record at the close |
| `dev/lot15-cand` | `0b9bd364` | `dev/lot15` + the Keep Alive witness's further repairs (`12064248`, `5e7e3407`, `0b9bd364`) + the three CPU commits of section 3.4 as cherry-picks (`4e5f2215`, `c8770fa2`, `025262be`; originals `eeaff647`, `9ae1d2a2`, `1d1181c7`) | What the lot closes on, with the register record `audit:L15-DRIFT5` on top; gates of section 4 |
| `dev/lot15-6w` | `faed30b4` | Capacity line, core and contract half (section 6) | Left out of the lot |
| `dev/lot15-6x` | `55e2bc4c` | Capacity line, runtime half (section 6) | Left out of the lot |
| `dev/lot15-9c` | `8687ebc3` | The log checkpoint rotation (section 6) | Parked, left out of the lot |

Not in scope: the delivery shards (`--delivery-shards K`, K > 0), whose
coordinator keeps its tick; TLS in the single-owner mode, which stays
refused; the default number of I/O threads.

## 2. What the lot delivered

### 2.1 An idle broker without a periodic pass

At the base, without delivery shards (K = 0, both serving modes), every
wait of the coordinator was capped at 20 ms (`IDLE_TICK`): an idle broker
woke fifty times a second whether anything was owed or not, and the cap
also served as the wake of last resort for any obligation whose producer
did not signal. Removing it meant giving every obligation its own wait,
and every refusal its own release.

**Deadlines at their instants.** Each kind of deadline has a structure, a
wait of its own and a test-build oracle that recomputes it at every wait:

- connection deadlines (CONNECT, Keep Alive at 1.5 times the client's
  value, idle shrink, and four others) in a lazily pruned heap,
  `runtime/peer_deadlines.rs`, settled at the end of each turn
  (`61af9407`; the 100 ms sweep, `keep_alive_due` and `shrink_due` are
  removed). A due wire deadline now closes the connection even behind a
  full lane, at its exact instant. Later, the wait after a pass ends at the
  exact instant of the earliest entry (`08e35940`);
- session expiry and the clock checkpoint in a logical-time heap,
  `runtime/session_deadlines.rs`, served by a `timerfd(CLOCK_BOOTTIME)`
  task of the reactor, so that expiry is suspend-aware (`e5baa4e9`); a
  failed or missing arm keeps a bounded 20 ms re-check
  (`TIMER_FALLBACK_RECHECK`, `f7b447f2`) with an Ops journal record
  `session_timer_fallback`, and the stop fails while the timer is held
  (`21dd2e3a`);
- scalar obligations (maintenance, Will discovery, Will barrier, direct
  snapshot, message expiry) at exact instants,
  `runtime/scalar_deadlines.rs` (`8b71df1a`);
- the counters summary, owed only while a count is unwritten (`4bae5b9d`,
  with Loom harnesses; the clear is a `swap`, `bc021e96`);
- the I/O reactor sleeps until the earliest deadline of its tasks instead
  of every 5 ms (`4a776e2e`), and waits for an event only when no task
  holds one (`fecd9445`); the writer waits for a request, for room in a
  full reply lane, or for its snapshot deadline (`9a2334a5`);
- the SQLite store is swept for message expiry only when something can
  expire (`e642d39c`, a count of expiring publications staged with the
  transaction, exact or owing one contiguous pass: `0224297c`).

**The product change** is `f46d7ad9` (7 December): without delivery
shards the cap is removed in product builds. The coordinator of the
delivery shards keeps the tick, and file-polled test controls keep their
1 ms bound. The test switch is inverted: tests run without the tick by
default and `MQTTIUMD_CAPPED_IDLE=1` puts it back; a CI step runs the seven
replay transcripts recorded with the tick in that mode (`c8bd8237`).
Record 0044 is amended to describe the code and `docs/product-tcp.md`
says what the product does.

**Two wake-ups per ping removed.** With idle connections, each PINGREQ
armed a 200 ms idle shrink of three per-connection queues that the ping
had allocated; in the threaded mode the earliest heap entry was also a
stale lower bound. `08e35940` settles the earliest entry to its exact
instant; `374b7d6d` keeps one element of backing array per idle queue
(`IDLE_QUEUE_CAPACITY`) and arms the shrink only when a producer grew a
queue above it. A shrink left undone by a held queue lock is retried one
idle period later (`df678e46`).

**Refusals released by their producers.** A refusal that used to be
retried by the next 20 ms pass must now be released by a named event.
The lot made each refusal of the coordinator's input path wait in place
and gave each resource a release signal:

- a refused acknowledgement or ordinary input is parked at the head of its
  ordered queue until the event its wake names; selection is fair across
  passes (`12e3f7fd`, `6fb9a335`); a Work-grant refusal inside a product
  step is an invariant failure, not a park; the work counts of each input
  class are pinned at their bounds (`owner/grant_pins.rs`);
- control answers are admitted by permits reserved before their requests
  (`7d375e91`, `writer/permits.rs`), replacing the cap `CONTROL_ANSWERS`,
  which the lot showed reachable with real answers (16 refused session
  opens and their resolutions retain 32 answers, in both writer modes);
- a resolution, a lifecycle or Will Persist, and a read of stored work are
  emitted only with room for their answer (`1e79d721`, `99632a8f`,
  `4943947c` with `6cd2cca2`);
- a credit-returning step grants the deferred packets a walk even under
  receipt pressure, and a retirement that removes the deferred head retries
  the packets behind it (`2a39ebc7`, `61f41f05`);
- a place freed in a full output queue signals the coordinator it refused
  (`06bdc085`); the last sender of a signalled lane signals its consumer
  when it goes (`db3a8a4f`); a stop signals the waiting coordinator
  (`7f623a29`).

Two livelocks of `Runtime::drain_inputs` found by the uncapped campaigns
were fixed on the way (`5d0f89ab`, `8f90d21d`: a control deadline picked
again within a round; a message-expiry sweep larger than the work grant).

The evidence that the pass is no longer needed for K = 0: every runtime
library test runs uncapped by default (sections 4 and 5); release tests
(`runtime_tests/external_release.rs` and siblings) start from an actual
uncapped wait, release only the named producer, and require the
coordinator's wait to end signalled, crediting only a wake set that
announces the producer's own answer; a frozen-clock witness for a quiet
Will barrier; and two models, `models/ready-deadline/` (MReadyWork,
MDeadlineWait, 27 configurations) and `models/reactor-wake/MWakeHold`.
An independent reading of the branch found no K = 0 protocol work for
which the removed pass was the only wake.

### 2.2 CPU work on the per-message path

| Change | Commits | Effect shown by its witness |
| - | - | - |
| SQLite QoS 1/2 hot path: cached frontiers and revisions, fewer statements per exchange | `1e892f3a`, review fixes `f94197cd`..`c1852c1d` | No schema change; statement counts in the opt-in `stmt-trace` profile |
| Bounded retained inventory cached in the SQLite store | `6ff8893e`, review fixes `771f547b`..`94118b10` | No retained hot-path scan; twin harness, cached against reopened |
| Journal records written without a JSON tree | `3a97bfee`, `070df84e`, `00cf2f6c` | One connection's life: 367 allocations (34 989 bytes) to none; bytes unchanged (`tests/journal_lines.rs`) |
| A close examines only the exchanges it ends | `892a9fce` | A stranger's close among 30 002 live slots examines none (`owner/close_work.rs`; before, every live slot) |
| Retiring a session leaves the route table alone or compacts once | `137a8c79` | A publisher's retirement beside 16 000 routes of other sessions reads none (`owner/route_work.rs`) |
| Held QoS 0 deliveries indexed by generation | `9371dc6a` | A stranger's close beside 10 002 deliveries examines none (`owner/ready_work.rs`; before, the slab was read twice) |
| A subscription change removes its routes in one compaction | `b37f53be` | Eight filters among 16 000 routes: 128 028 moves to 16 000 |
| Threaded plain TCP rests on short reads; reactor-to-coordinator pushes and wakes coalesced per pass | `46d3a6b0`, `679afd6d`, robustness `90b062be`, `24606f91`, `d233cf64` | TCP urgent data, adopted streams and TLS keep confirming reads |
| Per-pass overheads: pending connections as a dense list; dead heap entries pruned | `5c9b650b`, `d63f75b8` | After a burst of 201 accepts, a pass walks only the connections left pending (`runtime_tests/per_pass.rs`) |

A third per-pass change (`780a59f5`, a core deadline counted from the
pass's clock reading) backdated deadlines that record 0001 starts at the
adapter's acceptance; it was reverted (`e120107c`).

Two of these changes were measured against their parents on the Pi 5,
volatile or durable as stated, broker CPU per delivery or per
acknowledged publish, median [range] over the valid passes:

| Change | Case | Before | After | Valid passes |
| - | - | -: | -: | - |
| Close and retire indexes (base `bc021e96`) | QoS 1, 16 pairs, 10 000/s, `--io-threads 0` | 39.87 [39.24..41.6] µs | 38.415 [37.25..40.49] µs | 4/4, 4/4 |
| | same, 25 000/s, `--io-threads 0` | 35.175 [34.99..35.48] µs | 34.47 [34.33..34.49] µs | 4/4, 4/4 |
| | QoS 1, 10 000/s, `--io-threads 2` | 50.635 [49.36..51.91] µs | 48.825 [48.64..49.01] µs | 2/4, 2/4 |
| | same, 25 000/s, `--io-threads 2` | 43.97 [43.76..44.18] µs | 43.75 [43.6..43.9] µs | 2/4, 2/4 |
| Retained cache (base `e120107c`, candidate `7d16696f`) | retained churn, tmpfs, per ack | 732.97–766.82 µs | 447.20–489.41 µs | 3/4, 3/4 |
| | retained read mix, tmpfs, per ack | 948.07–1 134.64 µs | 706.47–751.37 µs | 4/4, 4/4 |
| | retained churn, disk, per ack | 707.75–740.67 µs | 425.53–457.77 µs | 4/4, 4/4 |
| | plain QoS 1 durable, 16 pairs, 4 000/s | 195.54 µs | 192.32 µs | 4/4, 4/4 (ranges overlap) |

The disk row of the retained cache is subject to section 5.1.

### 2.3 Log-store durability

A review of the parked checkpoint rotation (section 6) found defects that
exist without it. Three were witnessed on the integration branch and fixed
there, each with a witness seen failing first
(`crates/mqttiumd-store-volatile/tests/log_faults.rs`, run in CI with its
feature since `f1c17477`):

- **a delayed creator** could overwrite another process's acknowledged
  store: create-or-open is decided again under the writer lease
  (`22d40c98`);
- **a checkpoint whose directory sync failed after its rename** let the
  next frames go to the old log; a restart then treated that log as stale
  and replaced it, losing every frame acknowledged since, after one failed
  sync and a restart, without a power loss: frames are now held until the
  directory is synced (`903aec2b`), and an open syncs the checkpoint's
  directory before it replaces a stale log (`cd2c483a`);
- **a reopened log whose fresh name was never synced** was accepted for
  writes: every open of a kept log syncs its directory before it returns
  (`a3998b91`, `03020a6d`, `03730376`), and an open that replays frames
  syncs them before exposing the recovered state (`dbb12219`).

Further: a rename whose effect cannot be told stalls the store, reported
once (`ab5b7ede`, `39eebcd3`; Ops event `log_store_stalled`); removing a
SQLite store's sidecars requires its writer lease, bound to its directory
by handle and identity (`b89d22de`, `8b2cb4c3`), and needs no read
permission on the directory (`2409e95e`, which repairs a regression of the
line); a log group splits before a member that reuses a fresh operation
identifier with another recipe, which recovery had rejected as corrupt
(`591fdf46`). Record 0055 states what each open syncs. Cost on a healthy
medium: one `fdatasync` of the log per open of an existing store, and one
directory sync before a stale log is replaced. No real power loss was
tested (section 5).

### 2.4 Conformance re-certification

The lot's changes to the store and the core made five store mutants stop
applying and three claims stale; edits to whole hashed test files made
others stale. They were batched into one re-certification:

- the five store mutants re-expressed as the same deviations at the same
  decisions (`MQTT-3.3.1-5`, `-10`, `-11`, `-7-empty-stored`,
  `MQTT-3.8.4-3`), and the two core mutants that patched the rotation loop
  rewritten on the compaction (`MQTT-3.10.4-2`, `MQTT-3.8.4-3-v5-options`);
- six claims completed as sibling claims, each with its own assertion and
  deviation patch, no earlier evidence dropped: 0x80 is reached through the
  real binary (1 024 sessions holding a Will fill the Will table), and the
  DISCONNECT that cannot be emitted has a native witness that observes the
  passive close on the client socket
  (`runtime_tests/unemitted_refusal.rs`);
- four independent readings recorded in `claims.json`: `audit:L15-CLAIMS`
  at `c0cc5918` (29 sound, 6 needing completion; `4d974263`),
  `audit:L15-CLAIMS2` at `adff9f53` (11 sound; `0e4d7c5d`),
  `audit:L15-CLAIMS3` at `23a3c93b` (1 sound; `d99f001b`), and
  `audit:L15-DRIFT4` at `bd3609bb` (46 claims bound to the helpers of
  `connect_wire.rs`, after the Keep Alive witness fix of section 4;
  `195529b8`), then `audit:L15-DRIFT5` for the witness's further repair
  (section 4).

| | Base `d990dd00` | `195529b8` |
| - | -: | -: |
| Claims (MQTT 5.0 + 3.1.1) | 303 (193 + 110) | 309 (198 + 111) |
| Certified claims | 300 (190 + 110) | 309 (198 + 111) |
| Needs-B | 3 | 0 |
| Direct rows certified (5.0 / 3.1.1) | 175 / 101 | 178 / 101 |
| Direct rows killed-unreviewed | 3 / 0 | 0 / 0 |

`conformance/SUMMARY.md` holds the current counts. The full gate
`run.py --all --verify-mutants` passed on `611fc3ff` (section 4).

### 2.5 Contracts, decision records and the digest ledger

- P1: a fenced QoS 2 release is issued again after its delay instead of
  stopping the broker (`72ff5d73`; records 0013 and 0071 amended).
- A retained Will retry guard (`e9974376`) was withdrawn (`7355467f`) after
  review found the commit order conformant; record 0071 states the rule.
- Record 0044 amended for the coordinator without a periodic pass;
  record 0055 for the log-store opens; record 0072 extended with the
  unbounded-wait Loom harnesses of `wake::loom_tests`.
- `tools/build_corpus.py --check` had been failing since records 0013,
  0055 and 0071 were amended and 0072 accepted: the register was
  regenerated (`a2349216`) and `contracts/README.md` gained a **digest
  ledger**, outside the digest, because a decision record cannot state the
  digest it produces. Rows of the lot:

| Date | Change | Previous | New |
| - | - | - | - |
| 5 December | P1 fenced release (records 0013, 0071) | `ff1f1ab1…f747` | `77cfd7ac…7345` |
| 7 December | Register regenerated: 0013, 0055, 0071 as amended, 0072 added | `77cfd7ac…7345` | `39dd25b8…fb25` |
| 7 December | Register regenerated: record 0044 as amended | `39dd25b8…fb25` | `42f17253…ea96` |

`mqttiumd-lab validate` accepts 17 documents at `42f17253…ea96`.

### 2.6 Repairs of gates that were failing unnoticed

Gates that the lot's integration runs did not execute at first were found
failing, each by a later check, and repaired:

| Gate | Failing since | Repaired by |
| - | - | - |
| `mqttiumd-lab --test boundary` (pure core) | `f5141248` (`alloc::format!` in the core) | `2a58285e` |
| `models/check_models.py` (three stale references) | `4a776e2e` and a renamed wait function | `2b6f7c65` |
| `tools/build_corpus.py --check` | the record amendments above | `a2349216` |
| Clippy without `test-hooks` (three invocations of the workflow) | test helpers used only by feature-gated tests | `127afeec` (section 4) |
| Four patches under `tests/mutants/` | before the lot (section 4) | `3e9b89cf`, `a6d34910`, `132240fe`, `0f6d53a7` |

## 3. Measurements

Raspberry Pi 5 (4 × Cortex-A76), broker CPUs 0–2 (single owner: CPU 0),
load generator on CPU 3, measurements run alone on the machine. Load runs
use the pairs driver of `tools/arm64_bench/`; idle runs
`idle_thread_bench.py` and `idle_rss_bench.py`. "io0" is `--io-threads 0`
(single owner, experimental), "io2" is `--io-threads 2`.

### 3.1 Idle wake-ups and CPU

Log store, Keep Alive 60 s (each client sends PINGREQ every 30 s, so 100
clients send 3.33 per second), one 60 s window per cell after a 5 s
settle. Before: the integration branch just before the idle line (code of
`354df630`). After: the idle line's head `c302d0d6`, whose product code
`611fc3ff` integrated with test-only commits. Voluntary context switches
per second ("wake-ups") and CPU in ms per second.

| Mode | Idle connections | Coordinator wake-ups/s | Coordinator CPU | Whole process wake-ups/s | Whole process CPU |
| - | -: | - | - | - | - |
| io0 | 0 | 49.78 → 0.00 | 0.936 → 0.000 | 49.78 → 0.00 | 0.936 → 0.000 |
| io0 | 100 | 50.08 → 3.33 | 0.860 → 0.330 | 50.08 → 3.33 | 0.860 → 0.330 |
| io2 | 0 | 49.86 → 0.00 | 0.377 → 0.000 | 49.86 → 0.00 | 0.377 → 0.000 |
| io2 | 100 | 55.75 → 6.68 | 0.650 → 0.226 | 62.41 → 13.33 | 0.843 → 0.422 |

With no connection every thread of the broker (coordinator, I/O threads,
writer, acceptor) records 0.00 wake-ups/s. With 100 idle connections the
single owner wakes once per ping; the threaded coordinator wakes twice per
ping (the read and the write completion), and each I/O thread 3.33 times
per second. A second measurement on `127afeec`, after the integration,
gives the same: io0 3.33/s and 0.325 ms/s, io2 coordinator 6.63/s and
0.217 ms/s, whole process 13.30/s. Each cell is one window; no range is
available.

With the three CPU commits of section 3.4 (binary `1d1181c7`, product
code of the candidate; one 60 s window per cell, same conditions): with no
connection every thread records 0.00 wake-ups/s in both modes; with 100
idle connections io0 3.33/s and 0.3209 ms/s, io2 coordinator 6.67/s and
0.2204 ms/s, whole process 13.33/s and 0.4349 ms/s. The idle counts did
not rise.

### 3.2 Memory per idle connection

Volatile store, 1 000 connections after three pings each, resident memory
per connection; base `89d15600` (idle line before `374b7d6d`), head with
it, two runs per cell:

| Mode | Before | After |
| - | - | - |
| io0 | 3 850 / 3 834 bytes | 2 949 / 2 916 bytes |
| io2 | 3 768 / 3 752 bytes | 3 015 / 2 966 bytes |

A third measurement on the integrated line (one run per cell, base as in
3.1): io0 3 850 → 2 916 bytes, io2 3 834 → 2 916 bytes. The gain (−20 to
−23 %) exceeds the three four-element arrays no longer allocated per
connection; that the freed arrays had stayed as allocator fragmentation is
a probable cause, not shown.

### 3.3 End-of-lot load comparison against the lot's base

The comparison that closes a lot compares the integration head with the
lot's base. Three dist binaries, alternated passes, 16 pairs, 256-byte
payloads, broker CPU per delivery, median [range] over the valid passes,
volatile store on tmpfs, 7 December, the disk scheduler already changed
(section 5.1, which does not affect tmpfs). Base `d990dd00`, mid
`c0cc5918` (the integration branch before the idle and durability lines,
274 commits after the base), head `127afeec` (361 commits after the base).

| Cell | Base | Mid | Head | Head vs base | Valid passes (base, mid, head) |
| - | -: | -: | -: | -: | - |
| io0 QoS 0 50 000/s | 14.415 [14.12..15.13] | 15.27 [15.06..16.81] | 15.64 [15.45..15.89] | **+8.5 %** (disjoint) | 8/8, 8/8, 8/8 |
| io0 QoS 1 25 000/s | 33.92 [33.79..35.18] | 35.065 [34.91..35.33] | 35.59 [35.45..35.74] | **+4.9 %** (disjoint) | 7/8, 8/8, 8/8 |
| io2 QoS 0 50 000/s | 23.11 [23.01..24.8] | 22.235 [22.04..22.32] | 22.65 [22.27..23.75] | −2.0 % (overlap) | 7/8, 8/8, 7/8 |
| io2 QoS 1 25 000/s | 43.435 [43.03..43.72] | 43.585 [43.22..43.9] | 44.085 [43.43..44.59] | +1.5 % (overlap) | 8/8, 8/8, 8/8 |
| TLS io2 QoS 1 10 000/s | 50.99 [50.67..51.81] | 52.875 [51.69..54.09] | 53.95 [52.68..55.25] | **+5.8 %** (disjoint) | 8/8, 8/8, 7/8 |

Values in µs. The comparison shows a **regression of the single-owner
mode (+4.9 to +8.5 %) and of TLS in the threaded mode (+5.8 %)**; the
threaded plain-TCP cells are within their ranges. About two thirds of each
regression lie between the base and the mid binary (io0 QoS 0: 0.855 of
1.225 µs; io0 QoS 1: 1.145 of 1.67 µs; TLS: 1.885 of 2.96 µs), the rest in
the idle and durability lines. A first run with six passes on base and
head gave the same direction (io0 QoS 0 14.99 → 15.745, io0 QoS 1 33.815 →
35.765, TLS 50.545 → 52.52, io2 QoS 0 22.98 → 22.495, io2 QoS 1 43.44 →
44.315).

Latency at these rates is unchanged in shape (p50 within 0.003 ms of the
base in every cell); the p99 of these short passes is dominated by
occasional host stalls and is not compared.

### 3.4 Locating the regression, what was removed, what remains

**Profile comparison** (io0, QoS 0 at 50 000/s, three runs per binary of
300 000 deliveries each; hardware counters, mean of the three): instructions
10 697 M → 11 107 M (+3.8 %), cycles 11 050 M → 11 646 M (+5.4 %), L1
instruction-cache misses 988 M → 1 082 M (+9.4 %). For QoS 1 at
25 000/s: instructions +0.4 %, cycles +2.6 %. In the sampled QoS 0 profile
(30 678 samples at the base, 31 304 at the head), the symbols of the
deadline machinery that do not exist at the base account for 1 329
samples: the heap of connection deadlines (`BinaryHeap::pop`, 362),
`Runtime::wait_until` (289), `settle_peer_deadlines` (206), `scalar_due`
(163), `after_pass` (136), `settled_core` (89), `maintenance_due` (84),
about 4.2 % of the head's samples, partly offset by less time in
`connections_at` (−190) and `Task::turn` (−170).

**Shape of the history** (io0, two intermediate binaries, 5 passes, 4 or
5 valid): QoS 0 14.615 (base) → 15.12 (`61e72dda`, commit 137) → 15.115
(`1510e275`, commit 206) → 15.71 µs (`127afeec`, commit 361). Two steps of
about 0.5 µs: one among commits 1 to 137 (the connection-deadline index
`61af9407`, the single-owner loop deciding after each step `846854d0`,
scalar obligations at their instants `8b71df1a`), one among 206 to 361
(no periodic pass `f46d7ad9`, exact earliest deadline after each pass
`08e35940`). No bisection was run.

**Mechanism.** Under load the single-owner loop blocks on almost every
pass; each block computed the wait bound from all its sources and settled
the deadline heap, whose stale head was popped and pushed again about once
per delivery. The periodic pass had hidden nothing here: the cost is the
price of exact deadlines computed eagerly.

**Removed** (first on `dev/lot15-12c`, on the candidate as `4e5f2215` and
`c8770fa2`): `eeaff647` (a
single-owner step decides on the next step without computing the wait's
bound, `Runtime::pass_runnable`) and `9ae1d2a2` (the deadline index is
settled only before a wait, re-keyed in place, and a head that moved later
within the same 100 ms cell, `SETTLE_GRID`, is kept as a lower bound; the
close stays at its exact instant). Same campaign, one window per mode, 5
passes (io0) or 4 (io2, TLS):

| Cell | Base `d990dd00` | Head `127afeec` | With the fix | Fix vs base |
| - | -: | -: | -: | -: |
| io0 QoS 0 50 000/s | 14.42 [14.31..14.87] (5/5) | 15.70 [15.61..15.98] (4/5) | 15.06 [15.04..15.66] (5/5) | **+4.4 %** |
| io0 QoS 1 25 000/s | 33.885 [33.84..34.11] (4/5) | 35.66 [35.5..36.96] (5/5) | 35.16 [35.15..35.81] (5/5) | **+3.8 %** |
| io2 QoS 0 50 000/s | 23.03 [22.92..23.36] (4/4) | 22.86 [22.46..23.27] (4/4) | 22.585 [22.44..22.7] (4/4) | −1.9 % |
| io2 QoS 1 25 000/s | 43.5 [43.15..44.11] (3/4) | 44.13 [43.87..44.5] (4/4) | 44.395 [44.17..44.54] (4/4) | **+2.1 %** |
| TLS io2 QoS 1 10 000/s | 50.86 [50.68..53.84] (4/4) | 53.045 [52.63..53.99] (4/4) | 53.34 [52.71..55.2] (4/4) | **+4.9 %** |

The fix removes half of the io0 QoS 0 regression (0.64 of 1.28 µs) and
less than a third of the io0 QoS 1 one (0.50 of 1.775 µs); it does not
change the threaded cells beyond their ranges. Idle wake-ups are unchanged
by it (100 idle connections: io0 3.33/s, io2 coordinator 6.65/s). The full
runtime library suite passed on it in the default state (699 passed,
8 ignored); the capped state was not run in full.

**What remained** after these two, in that window: about +4.4 % (QoS 0)
and +3.8 % (QoS 1) in io0, and TLS +4.9 % in the threaded mode, which the
two commits did not touch.

**The stored scalar bound** (`1d1181c7`, on the candidate `025262be`).
Every wait computed the instant of each scalar obligation again, about once
per delivery in the single-owner mode. The obligations whose inputs only
the coordinator's own fields hold (the message-expiry sweep, and receipt
maintenance and the Will barriers while none is owed) now keep their
earliest instant (`Runtime::scalar_bound`), discarded at every write of an
input of the sweep; the others are read at each wait as before. Test builds
compute the bound again from every obligation at every wait and require the
same instant (`Runtime::check_scalar_bound`); a test shows that this oracle
refuses a stored instant an input moved without discarding it.

**Final comparison.** Four binaries alternated, 6 passes per cell, every
pass valid (6/6 for every binary and cell), one exclusive window per cell
on 7 December between 22:50 and 23:07, load average 0.44 to 1.46 at the
window boundaries. `1d1181c7` carries the product code of the candidate.

| Cell | Base `d990dd00` | Head `127afeec` | `9ae1d2a2` | `1d1181c7` (candidate) | Candidate vs base |
| - | -: | -: | -: | -: | -: |
| io0 QoS 0 50 000/s | 14.55 [14.41..16.56] | 15.32 [15.22..16] | 15.095 [15..15.36] | 14.885 [14.76..15.33] | +2.3 % (ranges overlap) |
| io0 QoS 1 25 000/s | 33.66 [33.59..34.14] | 35.475 [35.35..36.39] | 35.405 [35.15..36.2] | 35.29 [35.17..35.53] | **+4.8 %** (disjoint) |
| io2 QoS 0 50 000/s | 23.235 [22.96..24.37] | 22.405 [22.28..23.66] | 22.55 [22.34..23.74] | 23.02 [22.32..24.08] | −0.9 % (overlap) |
| io2 QoS 1 25 000/s | 43.525 [43.02..43.87] | 44.125 [43.79..44.7] | 44.55 [44.15..44.8] | 44.115 [44.04..44.3] | **+1.4 %** (disjoint) |
| TLS io2 QoS 1 10 000/s | 50.985 [50.59..51.63] | 53.15 [52.88..54.34] | 54.305 [53.82..54.61] | 53.675 [52.7..54.68] | **+5.3 %** (disjoint) |

Values in µs per delivery. **What remains over the base at the close of
the lot:** io0 QoS 0 +2.3 %, within the base's range; io0 QoS 1 +4.8 %;
io2 QoS 1 +1.4 %; TLS +5.3 %; io2 QoS 0 none. The io0 QoS 0 cell followed
the fixes (15.32 → 15.095 → 14.885). **The io0 QoS 1 cell did not move with
them** (35.475 → 35.405 → 35.29, ranges overlapping): its excess has
another mechanism, not located. Its counters (two runs per binary,
`9ae1d2a2` against the base) show instructions 11 560 M → 11 356 M
(−1.8 %), cycles 12 866 M → 13 175 M (+2.4 %), branch misses 104 M → 113 M
(+8.7 %; 124 M at `127afeec`, +19 %): less work executed, more time and
more mispredicted branches. The TLS cell is not changed by the fixes
(53.15 → 53.675, ranges overlapping); see below.

**Caution on every delta of a few per cent in this report.** The first
commit of the next lot's work (`6bafee1a`: the connection-deadline head
settled once per grid cell, the earliest core timer kept) removed work: in
its io0 QoS 0 profile `PeerDeadlines::settle` (98 samples) is gone, and
instructions stayed in the same range (10 871 and 11 399 M in its two runs,
10 932 and 10 952 M for the candidate). It nevertheless measured 15.395
[14.93..16.64] µs against 14.84 [14.69..15.67] µs for the candidate (6/6
valid passes each), with cycles 11 365 and 11 423 M → 11 872 and 12 316 M
(+4.5 to +7.8 %) and branch misses 79 and 78 M → 93 and 90 M (+15 to
+19 %), the growth in code it did not touch (`connections_at`,
`drain_inputs`, `push_incoming_batch`). Code layout under link-time
optimisation moves these cells by several per cent. The io0 QoS 1 residual
has the same signature (instructions flat or lower, cycles and branch
misses up) and may be partly layout: **not established**.

**TLS profile** (threaded, QoS 1 at 10 000/s, three runs per binary,
`d990dd00` against `9ae1d2a2`): instructions 7 985 M → 8 191 M on average
(+2.6 %), cycles 9 023 M → 9 246 M (+2.5 %); sampled profile 73 539 → 74 173
samples. The TLS task's turn (`net::tls::Task::turn`) grows by 700 samples
(1 864 → 2 564), `Loop::run_ready` by 207, `read_ciphertext` by 149; the
deadline machinery absent at the base adds 1 080 (`wait_until` 245,
`scalar_due` 194, `PeerDeadlines::settle` 177, `maintenance_due` 133,
`revalidate` 114, `settled_core` 111, `pass_runnable` 106); clock reads
(`arch_counter_get_cntpct`) fall by 402. Mechanisms named from it, in the
TLS turn: a short read costs a second full turn; each healthy write builds
a boxed record and reads the clock twice. Part of this is judged
removable; how much it would recover is an estimate, not a measurement.

**Review of the three commits.** An independent reading found no
interleaving in which the loop sleeps past a due deadline and no spin. One
note is not repaired in this lot: with the 100 ms grid a final burst can
cost two wake-ups for one idle shrink, and two comments still state the
old behaviour; both are carried to the next lot as its first commit.

### 3.5 Disk-bound cells

Durable store (SQLite) on the machine's disk, QoS 1, 16 pairs, base
`d990dd00` against head `127afeec`. At 6 000/s, before the scheduler
change, no pass was valid for either binary in either mode (0/6 each:
under-submitted, dropped by window, delivery incomplete). At 1 500/s, six
alternated passes of 10 s, after the scheduler change, **15 of the 24
passes met storage stalls**: their delivery p99 lies between 0.19 s and
1.50 s, against 15–22 ms in the passes without one (base io0 4 of 6
passes, head io0 4 of 6, base io2 2 of 6, head io2 5 of 6). The tool
excludes a pass when the generator's schedule lags, which happened more
often for the base (whose publisher acknowledgements stalled with its
deliveries) than for the head. Broker CPU per delivery on the passes kept
valid:

| Cell | Base | Head | Valid passes |
| - | -: | -: | - |
| durable io0 1 500/s | 164.135 [162.66..165.61] µs | 138.16 [134.28..140.81] µs | 2/6, 4/6 |
| durable io2 1 500/s | 188 [180.01..195.68] µs | 153.63 [146.3..157.76] µs | 4/6, 4/6 |

These numbers are **indicative only** (section 5.1). One observation is
kept for later: in the stalled passes of the head in io2 the publisher's
acknowledgement p99 stayed at 65–104 ms while delivery p99 reached
518–898 ms; in the base's two stalled io2 passes acknowledgement p99 was
153–562 ms for delivery p99 of 1 068–1 505 ms.

The log store in io2 at 6 000/s (first run, six passes, partly during
the scheduler change): 55.28 → 53.55 µs per delivery (4/6 and 5/6 valid);
not used.

## 4. End-of-lot verification

Run on `origin/dev/lot15` at `611fc3ff` in a detached worktree, changing
nothing, every gate of the CI workflow and the on-demand ones, the
long-running ones alone on the machine.

| Gate | Result |
| - | - |
| `cargo fmt --check` | clean |
| Clippy, four feature sets of the workflow, `-D warnings` | **failed** without `test-hooks` (workspace, `mqttiumd-lab/kill-points`, `mutants`); clean with `test-hooks`. Repaired, all four clean on `127afeec` |
| Every test binary, five feature states (default, kill-points, test-hooks, test-hooks capped, volatile store with log write points) | 7 494 passed, **2 failed** (one test in two states), 40 ignored. Runtime library 650/0 (×3 states), 699/0 (test-hooks), 699/0 (test-hooks, capped), 8 ignored each |
| The seven replays kept with the tick, capped | 7/7 |
| Campaigns (9 families × simulated and SQLite store), qualifying ×2, recompute, killed, transactional (reception and negative), k2a sweep, WAL prefix, read-failure reception | all pass |
| Lab tests and `validate` | 336 passed; 17 documents at `42f17253…ea96` |
| `boundary` | 19/19 |
| Oracle, kept traces, real-thread traces, `check_trace.py --record`, schemas, event details, `build_corpus --check` | all pass |
| `models/check_models.py` and its test | pass |
| TLC, every model | 392 configurations with their declared outcome; `MReceiptClosure-two-origins` timed out at load 8.56 and passed alone (2 380 849 distinct states) |
| Loom | 18/18 harnesses and the non-test guard |
| Loop mutants (simulated and SQLite store) | **failed**: `m3-positive-ack-too-early` not rejected (does not apply). Repaired |
| Applicability of every patch | 59/59 conformance mutants apply; **4 of 23** under `tests/mutants/` did not. Repaired |
| Compatibility bench against Mosquitto 2.1.4 (pinned prebuilt reference) | 137 scenarios: 105 same, 15 profile-refused, 7 reference-nonconformant, 0 defect, 10 unspecified; 35 expectations: 34 pass, 1 not applicable |
| Conformance: `run.py --all --verify-mutants`, `check.py --check`, `--receipts`, unit tests | 309 claims in 3 313.6 s: every baseline passes, every mutant fails at its claim's assertion; 309 certified (198 + 111), receipts current |
| Long campaigns, K = 0, no periodic pass, seeds 0..200, 9 families × faults off/on | 18/18, no failing seed, no watchdog abort; 31–68 s each at a load of 1.40–2.40 |
| Pilot proof | preflight self-test passes (3 130 s under emulation); the proof itself **not run** |

**The three failures and their repairs.**

1. *Lints without `test-hooks`.* Four test helpers used only by tests
   gated on `test-hooks` (`open_resolution.rs` `UnboundedResolutions`;
   `page_admission.rs` `charged_reads`,
   `six_subscribers_wait_for_page_permits`) were dead code without the
   feature. Gated on it: `127afeec`.
2. *Four mutant patches that no longer applied:*
   `expiry/stale-timer-rebound` (since `9bb3fbba`),
   `loop/g1-group-answered-without-commit` (since `803a5503`),
   `loop/m3-positive-ack-too-early` (since `81c6e759`),
   `will-core/unknown-new-operation` (since `54f874e7`); all four commits
   predate the lot. Re-expressed as the same deviations, `tests/mutants/`
   only (`3e9b89cf`, `a6d34910`, `132240fe`, `0f6d53a7`); the loop,
   expiry and Will mutant runners pass on both stores.
3. *The Keep Alive witness* `connect_wire::the_client_keep_alive_is_the_one_enforced`
   (MQTT 5.0 3.2.2-22) failed 5 times of 6 alone: it observed closes
   1.49965–1.50402 s after its reference at Keep Alive 1 s (and
   2.99889–3.00003 s at 2 s) and asserted at least 1.5 s. The broker
   closes at exactly 1.5 times Keep Alive from its own reception of the
   last packet; the witness started its clock after reading the PINGRESP,
   later than that reception, so its lower bound was unsound. The clock now
   starts before the PINGREQ is written (`bd3609bb`). The register binds
   46 claims to the helpers of that file: an independent reading found the
   change sound and nothing lost, recorded as `audit:L15-DRIFT4`
   (`195529b8`).

   Three further readings each found a way a pause of the client could let
   a broker with one fixed timeout pass both acceptance windows (Keep Alive
   1 s and 2 s, 500 ms apart): a pause between the start of the clock and
   the broker's reception of the last packet, and one between the arrival
   of the close and the look that sees it. The witness now bounds what the
   client's own pauses can add on both sides of the measured time: a sample
   counts only if the PINGRESP was read less than 200 ms after the clock
   started and the close was seen less than 200 ms after the last look that
   found the socket empty (looks of 50 ms, the instant taken before each
   look), so the measured time exceeds the broker's by less than 400 ms and
   is never less; only the end of stream or a reset counts as the close; a
   sample it cannot trust is refused and taken again, five times at most
   (`12064248`, `5e7e3407`, `0b9bd364`). The claim's `excludes` sentence is
   scoped to wire-visible silence: a wire witness cannot show the deadline
   a broker armed. The record is `audit:L15-DRIFT5`. The witness certified
   before the lot had the same weakness: the standard applied to it was
   raised in this lot, not a defect of the lot's broker found.

**Not run:** the pilot proof (`proofs/credits/run.sh`, Kani under
emulation: the self-test alone took 52 minutes), the lease-lightening and
credits mutants of that proof; the frozen-receptions workflow (on demand);
the rebuild of the compatibility reference (no network: the pinned
prebuilt Mosquitto was used). The checks were run on `611fc3ff`; the
repairs were checked by their own gates on `127afeec`, `0f6d53a7` and
`195529b8`, not by a second full run.

**Gates on the candidate.** At `025262be` (the candidate before its last
two witness commits): `cargo fmt --check` clean; the four clippy
invocations of the workflow clean; runtime library 700 passed, 0 failed,
8 ignored with `test-hooks` in both states (default and
`MQTTIUMD_CAPPED_IDLE=1`), 651/0/8 without features; `connect_wire` 43/0;
`boundary` 19/19; `models/check_models.py` consistent;
`tools/build_corpus.py --check` 637 derived files, 0 not up to date. At
`0b9bd364`, all 82 mutant patches (`tests/mutants/` and
`conformance/mutants/`) apply. The Keep Alive witness passed three series
of eight runs alone, 8/8 each; which series ran which version of the
witness is not recorded with them. The full end-of-lot gate set was not
run again on the candidate.

## 5. What is not established

### 5.1 Every disk-bound number

The machine's only disk is an old USB SATA SSD. During the durable passes
of section 3.5 both binaries stalled for 0.19 to 1.50 s at the delivery
p99 in 15 of 24 passes. On 7 December at 16:41 the disk's I/O scheduler
changed from mq-deadline to bfq while the first end-of-lot comparison was
in its durable io0 cell; disk-bound numbers measured before and after that
moment are not comparable. The kernel log showed no I/O error. Every
disk-bound number of this report (durable and log cells, fsync-bounded
latencies, the retained cache's disk row, the checkpoint timings of
section 6, failures of tests on storage time-outs) holds for this disk in
this state only. Comparisons rest on broker CPU per delivery; tmpfs
numbers are not affected.

### 5.2 Unexplained items

- The single-owner QoS 1 residual (+4.8 % at the close, section 3.4):
  instructions flat or lower, cycles and branch misses up; mechanism not
  located, possibly in part code layout. The TLS residual (+5.3 %) is no
  longer unexplained: it has a profile and named mechanisms (section 3.4),
  but the share they account for is an estimate, not a measurement.
- `boot_timer_stop::a_boot_timer_whose_last_drop_is_paused_before_the_close_is_not_released`
  hung once in the capped state under shared load; it passes alone in both
  states; cause not found.
- One 30 s stall after the release in the in-flight release witness
  (17 of 20 runs passed, two failures were storage stalls in set-up, one
  this stall; 40/40 afterwards); cause not established.
- Seven faulted families of the long campaigns first aborted on the
  replay's 60 s real-time watchdog under a load of 7–9 on 4 cores and
  passed when rerun at low load; the base `c302d0d6` aborts too under the same load (2 aborts
  against 0 for the head on seeds 0..79 of the faulted Will family). Host
  stalls and a rare hang present in both are not told apart.
- One stderr line `error: an action while one is outstanding: Stop` in the
  SQLite run of the loop mutants, origin not found, exit 0.
- The memory gain of 3.2 is larger than the arrays removed.

### 5.3 Tests sensitive to load

These pass alone and failed at least once under the shared load of the
lot (debug builds, a load average up to 11 on 4 cores):

- `session_debt::a_session_clock_stopped_before_a_parked_rows_expiry_makes_no_short_waits`
  ("2 of 197 waits shorter than 1 ms"; seen in three separate runs);
- `fenced_end::a_fenced_detach_retry_leaves_its_turn_to_the_result_it_waits_for`
  (a set-up CONNACK lost to the real-time 3 s CONNECT deadline when the
  store answered late; 30/30 alone in each state);
- `single_owner_serves_a_quiet_peer_and_its_timers_beside_a_flood` and
  its threaded and large-payload siblings (`tests/single_owner.rs`, PINGREQ
  p99 below 50 ms; 30–43 ms observed in debug builds);
- `the_single_owner_wait_owes_the_counters_summary_only_while_a_count_is_unwritten`;
- `open_resolution::a_same_client_id_reconnect_during_will_open_reconciliation_keeps_replacement_will_intact`;
- `net::tests::a_reader_parked_for_credit_has_no_timed_wake_up_and_resumes_on_its_return`;
- the replay `a8-fill` of `replay/log_group.rs` (4 095 synchronous
  session creations, 17.5 s on a quiet machine) against the 60 s watchdog,
  whose message the test runner captures;
- the hand-driven runtime tests in general: their set-ups depend on the
  real-time CONNECT deadline. Freezing the clock in the shared set-up, as
  was done for the quiet Will-barrier witness, is owed.

### 5.4 Per-change comparisons did not see the cumulative regression

Each change of the lot that was measured was compared with its own parent
(section 2.2): the steps were below the noise of a single comparison, or
measured on QoS 1 only, or in the threaded mode only. A mid-lot comparison
took `c0cc5918` as its base, which already carried about two thirds of the
io0 regression (its io0 QoS 0 median there, 15.02 µs [15..15.92], 4/4 valid
passes, is the "mid" of section 3.3). The regression appeared only when the
head was compared with the lot's base. **Lesson:** the comparison against
the lot's base is the gate of a lot, and it is to be run at mid-lot too, in
the single-owner mode and under TLS as well as in the threaded mode.

### 5.5 Other limits

- No real power loss and no real process kill were used for the log-store
  fixes (hook errors and in-process reopens); the fallback without
  `/proc` and the direct writer's stall report are not exercised.
- The delivery shards (K > 0) keep their tick; their waits were not
  audited without it; three sharded tests need the tick.
- The load tool cannot measure QoS 2 (the driver has no PUBREC handling).
- Known defects on the integration branch, fixed or addressed only on the
  capacity line (section 6): a session ended by a DISCONNECT with Session
  Expiry Interval 0 can be resumed by a successor with Session Present 1
  and the old subscription when its end waits behind an unrelated held
  open (witnessed on `a2349216` with a test-only hold hook); a refused
  UNSUBSCRIBE is dropped at close, and a request of more than 8 filters
  can be left partly applied (by reading the code); a PUBREL handed back
  for effect capacity can wait behind another client's PUBLISH that needs
  the slot it would free (reasoned to predate the lot; its witness ran on
  the capacity line's base only).
- A take-over over an incumbent whose output is held leaves the store
  about one second of the successor's 3 s CONNECT deadline (recorded in
  `docs/reception/open-conditions.md`).

## 6. Started in the lot and left out of it

**The next lot's performance work**, in this order:

1. One maintained wait bound, read in a few instructions per wait, with
   invalidation at the write sites that can move a deadline earlier and a
   test oracle that recomputes the whole bound. A kernel timer armed on
   every change was considered and set aside: it adds system calls and does
   nothing for the threaded mode. A bounded busy-poll was rejected: it
   costs more CPU than the wait it avoids.
2. A fast path for a TLS turn: a short read currently costs a second full
   turn, and a healthy write builds a boxed record and reads the clock
   twice.
3. Locating the branch misses of the single-owner QoS 1 cell; the input
   drain and the closing index maintained on healthy exchanges are the
   first suspects. Layout effects (section 3.4) are to be separated from
   executed work before any change is credited.


**The capacity line** (reservation before emission, release continuation,
closing record). Core and contract half on `dev/lot15-6w` (`faed30b4`):
the P1 row `inbound_qos2.await_pubrel.pubrel.defer` becomes `.request`
(a valid PUBREL on a known exchange under effect, reply or receipt pressure
becomes one volatile `ReleaseRequested` obligation on its slot), a state
class, the event class `ReleaseWake`, the machine `release_continuation`,
guard dimensions (`publish_gate`, `selection`, `history`, `correlation`,
`terminal_answer`, `answer_order`), and an accepted decision record on that
branch (`0074-requested-release-amendment.md`) with its ledger rows.
Runtime half on `dev/lot15-6x` (`55e2bc4c`): a closing record per
generation (seal at the cut-off, immutable incumbency until retirement,
one settlement predicate, exactly-once retirement), contenders ordered by
CONNECT sequence, a successor gated behind a close intent that ends its
session or changes its expiry, and a definitive store refusal of a current
Close or Will end that stops the broker. Its last full runs: runtime
library 762/0 (test-hooks) and 715/0 (no features). **Two blocking
findings are open on it**: the narrowed successor gate lets an unchanged
finite expiry through although a finite interval gets a new absolute
deadline at detach (a successor could resume an expired session); and
after a definitive refusal the runtime dispatches before returning the
fatal result, so a nested close can submit the successor's open. Still to
do: merge the two halves, the UNSUBSCRIBE settlement stage, the release
wake and fairness stage, then a port onto the integration branch with a
comparison against its base.

**The log checkpoint rotation** (`dev/lot15-9c`, `8687ebc3`): rotate
before the checkpoint into a transient `.mlog.next`, a background worker
writes the image, promotion by rename, a one-byte in-place seal as the
format fence against older readers. One measurement, small state (16
sessions, no retained message), log mode, 8 MiB threshold, QoS 1 at
6 000/s, 20 s passes: the writer's time per checkpoint fell from a median
of 15.0 ms (9 checkpoints, at most 26.4 ms) to 6.9 ms (7 checkpoints, at
most 16.5 ms); PUBACK p99.9 32.49 → 31.71 ms and broker CPU per delivery
55.385 → 54.695 µs, ranges overlapping, 2/6 and 4/6 valid passes. Its
real case, a large state, was not measured. Three review rounds each found
a blocker; the line was moved to the hardening lot. Its proposed record
also carries the number 0074 on its branch: one of the two must be
renumbered when they land. What it leaves for that lot: safe cleanup of
interrupted temporary files, an orphan `.mlog` at creation, checkpoint
retry without further log growth, directory-relative operations, and
real power-loss verification.

**A registry audit and its mechanical checker.** The amendment's reviews
found registry rows whose selected effects differ from the code in cells
next to the changed ones (Absent, AdmissionPending, AwaitPubrel,
ReleasePending); the guard points are structurally complete (each matches
exactly one row), but a uniquely selected row can still predict the wrong
effect.
Planned: a checker that steps the core's `Owner` from reachable pre-states and
compares the outcome with the selected row, then an audit of the whole
inbound machine with its own ledger entry.

## 7. Method

Host: Raspberry Pi 5, 4 × Cortex-A76, kernel 6.18.60, one USB SATA SSD;
dist builds (`--profile dist`) for every load comparison; release builds
for the idle and memory measurements of 3.1 and 3.2, and a dist build for
the idle check of 3.4. Every measurement ran alone
on the machine, with its load average recorded before and after;
comparisons alternate their binaries pass by pass. A pass is excluded by
the tool for generator schedule lag, host load before the run,
incomplete delivery or submission shortfall; valid counts are given with
every number. Builds of different source trees never share a target
directory: one stale binary from a shared target was found and its
campaign discarded.
