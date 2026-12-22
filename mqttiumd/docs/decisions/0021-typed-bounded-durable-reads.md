# 0021 — Typed, bounded durable reads through the surviving supervisor

Status: **Accepted** (21 November 2026, by the repository owner). Written as a
working choice of S0; its acceptance is no permission to merge the
integration branch into main.

Amended 22 December 2026, by the project owner (the bounds of a read of the
whole state, the recovery inventory, the time an opening may take).

## Problem

SQLite physical consistency does not establish semantic validity. A route
with QoS 99 can pass quick_check while snapshot panics and recovery reports
AllocationFailed. A 65,536-byte ClientID is copied before its protocol limit
is checked. Text-only startup and protocol failures lose their usable cause.

## Shared reader contract

`mqttiumd-store-api` owns driver-independent, value-free `ReadError` codes:
`InvalidData`, `LimitExceeded`, `Unavailable`, `Io`, `AllocationFailed`.
Only an actual fallible allocation failure uses AllocationFailed. Arithmetic
overflow and configured size refusals use LimitExceeded. Decode failures
use InvalidData; driver failures are classified by structured driver codes,
never by parsing their display text. Offending values are not diagnostics.

Ledger, snapshot, established-outcome lookup and epoch opening return Result.
An error cannot become a cached ledger, an empty state, absence, a certain
rejection or permission to resubmit. Opening may already have committed
before its final read fails; a typed error does not roll back that fact.
Write paths retain their conservative PendingOrUnknown outcomes when they
cannot establish a terminal result; this increment does not redesign them.

Recovery retains distinct normal refusals FrontierMoved and EmptyPage and
adds Read(ReadError). No later page substitutes for a failed page. A refused
frontier cannot cause an unlimited retry or silently reuse partial inventory.

ReadBudget bounds rows, aggregate logical bytes and each copied field.
A read of the whole state (a start, a checkpoint, a snapshot) takes its bounds
from the limits the data set was created with: every state that admission
accepted fits in them and is read again. A page and an inspection of a file
have fixed budgets of their own. Field-specific durable/protocol limits
apply in addition, including MAX_CLIENT_ID_BYTES=65,535. Explicit
snapshot_with_budget/recover_with_budget allow smaller bounded calls. Sizes
and checked arithmetic are verified against borrowed SQLite values before
application-owned copies, within the same read transaction. Row count and
logical bytes do not claim a bound on SQLite's internal page cache.

The recovery inventory has no ceiling of its own: each kind of row is bounded
by the limit that admits it, and the kinds charged to one limit are counted
together. A store that holds more rows of a kind is refused before any of them
is loaded; prior facts are not constructed or copied while skipping a prefix.
The limits of the data set are compared with those of the run before anything
they bound is read.
Snapshot accounting charges one 256-byte metadata row, then 128 bytes per
durable row plus encoded cell bytes; page accounting charges 128 bytes per
fact plus dynamic field bytes. All counters use checked arithmetic. Opening
does not prevalidate later inventory facts, so a valid first page can be
observed before an error on the next page.

The opening of a store is bounded by the time it spends without completing a
step, not by its duration: an opening that advances is not refused. A stop
asked for meanwhile ends it at the next step, and no epoch is opened after it.

## Observation and lifecycle contract

The shared read phases are Open, Ledger, Opening, Lookup, Snapshot, Inspect
and Recovery. The fixture wrapper also preserves ReadError when it cannot
inspect the partially installed data set; earlier legitimate fixture commits
are not silently rolled back or recreated. A failure preserves its stable code, phase, relevant process
incarnation and, where established, page number. It must survive an error
before Started. Human-readable bounded text may accompany these fields;
neither the supervisor nor the oracle extracts machine meaning from it.

The trace formats add DurableReadFailed and ProcessControlFailed, specified
by the coordinated catalogue/schema increment. The supervisor records the
read or collection failure. A real signal-9 wait remains observed even if
post-kill evidence drainage subsequently fails. EOF at a frame boundary is
distinct from a truncated frame. One action has one coherent termination;
duplicates, contradictions and activity without progress consume finite
control/deadline budgets.

EndOfAction and Parked identify their non-acknowledgement action with a
monotonic action sequence. Parent and child advance that sequence once per
command; evidence acknowledgements do not advance it. A valid empty end
cannot be replayed as the end of a subsequent command. The bounded report
counter includes terminal reports, and an action has an absolute deadline
which incoming activity cannot extend.

The independent oracle selects the first relevant lifecycle recovery before
requiring its complete corroborated inventory; a later incarnation cannot
supply missing proof for it. A business campaign missing durable evidence is
INCONCLUSIVE, while an already established safety violation remains FAIL.
Successful reception of that failure is not a qualifying PASS of the exchange.
Result formats preserve the structured failure as well as human explanations.

Normal judge output and produced results may retain at most 64 structured
failure observations, paired with a decimal total failure_count. Each has
kind, stable code, phase, process incarnation and record sequence, plus a
bounded optional page/message. Recompute compares these observations with
the trace; dropping or altering their cause is not allowed to stand. Healthy
results omit these optional members. The every-run durable_reads_complete
assertion requires no read/control failure; missing durable proof is
inconclusive while an established safety failure is retained.

## Reception and limits

Tests first reproduce invalid QoS, oversized ClientID, first/later page
failures, missing first recovery, inconsistent action termination and broken
post-kill frames. Receive typed failures through both stores, external
inspection, the actual child/supervisor path and the normal oracle CLI, with
cleanup and no unjustified positive acknowledgement. Compare legitimate
epoch-opening effects explicitly; never restore or reset the tested store.
Fresh K1/K2b/K3 qualification uses the new source/oracle identity. Existing
K2a/WAL CI gates stay separate and bounded. The concrete core stays pure;
its readiness cannot be inferred from an incomplete recovery.
