# Missions

What each lot set out to deliver, kept as history. The organisation of the
first lots (branches, file ownership, reception) ended with them: nothing
in these files is a rule for present work. `../../AGENTS.md` and the
decision records are.

## Tools

`tools/install-tools.sh` installs the proof, model and fuzzing tools at
pinned versions: Kani, Verus, the TLC jar, cargo-fuzz and cargo-deny. The
presence check accepts a tool only when the command that `PATH` selects
succeeds and prints exactly the pinned version line;
`tools/test-install-tools.sh` holds the cases, and the workflow runs it.
No tool needed a change of network settings.

## After the validation of lot 10

- [Lot 11, optimisation](L11-optimisation.md) is the hand-over from the
  validation of lot 10 (reports 0043 to 0049).
- [Lot 11 hand-off & Lot 12 start (Herdr team)](L12-herdr-handoff.md) is the
  hand-over after Lot 11 (`perf/lot11-production-grade-and-cpu`, report
  [`0050`](../reports/0050-lot11-production-grade-and-cpu.md)) for the
  three-agent Herdr workflow (Architect, Implementation, Reviewer).

## After Lot 12: lots 13 to 18

The order below was drafted on 29 November 2026 from the positions of the
designer and the reviewer, who agreed that conformance comes first, that
deterministic schedules and trace checks against the TLA+ models come
before standalone Loom work, and that listeners, authentication, ACL,
limits and reload form one policy plane rather than five changes. The
owner has not accepted it yet.

The rule set for the CPU work on the same day: it stops when the distributed build (with
profile-guided optimisation) spends at most 1.5 times Mosquitto's CPU per
delivery on x86-64 at matched throughput, with a p99 latency guard, or
earlier if two structural experiments in a row each save less than 5 %;
the CPU gates stay on afterwards. If that build misses 1.5 times, the next
experiment is a single-owner and a threaded epoll loop on the same binary;
no lot is planned for io_uring unless a profile shows system calls
dominating.

| Lot | Subject | Mission |
| - | - | - |
| 13 | Conformance evidence: certify register rows with witnesses that a statement-scoped mutant fails | [L13](L13-conformance-evidence.md), annex [L13-annex-regrade](L13-annex-regrade.md); report [0052](../reports/0052-lot13-conformance-evidence.md) |
| 14 | Concurrency guarantees of the modes shipped (K = 0 and K >= 1): shutdown outcomes, schedules, trace checks, targeted Loom | [L14](L14-concurrency-guarantees.md) |
| 15 | One policy plane: listeners, authentication, ACL, limits and a fenced reload | [L15](L15-policy-plane.md) |
| 16 | Will parity: QoS 0 and 2, Will properties, delayed publication with its cancellation | No mission document yet |
| 17 | MQTT 5.0 routing parity: shared subscriptions, subscription identifiers, topic aliases | No mission document yet |
| 18 | WebSocket listeners, `$SYS` topics, migration from Mosquitto | No mission document yet |

The three missions were challenged by an independent reviewer on
29 November 2026 and none is started. Each names the decision records it
needs; they are the owner's to accept.

## Sequencing revised on 29 November 2026

After an external review of report
[0051](../reports/0051-lot12-cpu-below-saturation.md) and of the plan
above, the owner and the coordinator (under the owner's delegation) revised
the sequencing. The decisions themselves are in report 0051, section 11.
The missions' content is otherwise unchanged.

**First items of the next lot**, decided by the coordinator after an
independent review:

1. *Duplicate PUBLISH acknowledgement order (record 0050).* The answer of a
   duplicate PUBLISH received while the first reception of that identifier
   is unanswered keeps the first reception's place; today it takes the
   copy's (`[8, 7]` for 7, 8, then 7 again). A defect, fixed test first in
   the core: the Lot 12 witness `845fc3b7` is inverted. Record 0050 needs
   a clarifying amendment, which the owner accepts.
2. *Keyed footer of `.mlog` v2 (record 0068).* A random 128-bit per-file
   key in the header and a keyed MAC (tag of at least 96 bits) over the
   frame offset and length in place of `footer_crc`; the header verified
   before recovery may truncate; version 2 kept. Needs a revision of
   record 0068's text (the owner's) and the implementation; the MAC
   primitive must respect the store crate's dependency rules.

**Lot 13** is not run as one block. Slices 1 and 2 first: prove the gate,
and fix the wrong packet-budget citations. Slices 3 to 5 run in the
background or in waves alongside Lot 15. To evaluate in slice 1
(candidate only): mutants selectable at run time inside one test-only
build instead of one build per mutant, to remove the compile-time cost
that drives the 31–55 day estimate. The rule that a mutant must fail on
the exact assertion is unchanged.

**Lot 14.** Slices 1 and 2 now: the shard shutdown deadline (partly done
by the Lot 12 audit fix of B11) and the indeterminate SQLite opens. Slices
3 to 6 wait until the I/O ownership question and the status of the sharded
mode are settled.

**Lot 15.** The first delivery refuses a reload that would revoke an
in-flight obligation or an armed Will (R1-B and R3-B, no contract change).
The retained-message author key (R2-A, the check of the publisher's write
right) goes into schema 16 from the start, to avoid a second schema break.
A configurable Receive Maximum (slice 15.4) is a candidate to pull
forward: fixed at 8, it bounds one QoS 1 publisher to 8 / round-trip time
on a real network (400 messages/s at 20 ms), which no loopback benchmark
shows; the open issue on representative-network validation (issue 679)
covers the measurement.

**Gates on these lots.** Whether the sharded mode (`--delivery-shards K`,
record 0066) leaves "experimental" is still open; L14 and L15 size their
barrier matrices and models on K = 2, so this decision gates L14 slice 3
and L15 slice 15.0. The reactor's I/O ownership is decided in principle
(two static modes, no adaptive hand-off); the default number of I/O
threads is still open, and so is what the I/O threads are for (decoding
and encoding run on the coordinator today; report 0051, section 11).

**Measurement.** The bare-metal x86 campaign, the primary target that Lot
12 did not measure, includes durable shapes (`.mlog`, SQLite, group
commit) as well as the volatile mode.

**Open item, no lot assigned: a schema migration path.** L15 introduces
schema 16 while no migration from earlier schemas exists: a store of
another version is refused at open.

**Lots 16 to 18.** Their order (Will parity, MQTT 5.0 routing parity,
WebSocket, `$SYS` and migration) is to be re-examined by the owner after
Lot 15; WebSocket listeners are a candidate to move earlier, for adoption.

**The stop rule above** is restated as two profiles (report 0051, section
11): an efficiency profile (single-owner mode, at most 1.5x Mosquitto's CPU
per delivery at a matched rate below saturation, with a p99 guard) and a
peak-throughput profile (threaded mode, sustained peak).

## Lot 15 as run, 5 to 7 December 2026

Lot 15 was run with a different subject from mission L15, which is not
started: an idle broker without a periodic pass, CPU work on the
per-message path, a batched re-certification of the conformance register,
and an end-of-lot verification with a comparison against the lot's base.
Report [0053](../reports/0053-lot15-idle-broker-and-end-of-lot-verification.md).
The capacity line and the log checkpoint rotation it started are
left to the next lot (report 0053, section 6).

## Lot 16 as run, 8 to 19 December 2026

Lot 16 was run with a different subject from row 16 of the table above
(Will parity): hardening of what ends a connection, the broker at its
production limits, the capacity line and the log checkpoint rotation left
by Lot 15, the selection of lifecycle operations, the single-owner serving
mode as the default for a plain TCP listener, the deadlines charged to a
peer when the broker reads late, and a measurement instrument for changes
of one or two per cent.
Report [0054](../reports/0054-lot16-hardening-and-end-of-lot-verification.md).
What it leaves open is in report 0054, section 8.

## Lot 17

Mission [L17](L17-usable.md): an ordinary `mosquitto.conf` starts
unmodified and Mosquitto's own clients work against it. Records 0079 to
0084 are reserved for it; the mission says which slice holds which.
