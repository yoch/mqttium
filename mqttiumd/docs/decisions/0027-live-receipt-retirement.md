# 0027 — Live bounded receipt retirement

Status: **Accepted** (21 November 2026, by the repository owner). This implements the bounded producer-prefix direction of
ARC-019 within ARC-021, without hot epoch rotation or a global broker proof.

Amended 22 December 2026, by the project owner (the budget of the
compatibility reading, the sweep at start).

Amended 26 December 2026, by the project owner (when the receipts are
collected; the present size of the receipt window, the part of each kind of
new work, and the bytes of the receipts).

Amended by 0029 and 0030 (record 0047) for the business threshold of the
receipt window, whose present values are below.

The pure owner issues contiguous checked OperationSeq values per
(StoreIncarnation, RunEpoch, LogicalOwnerId). A bounded issuance window records
terminal-result consumption and the publication/payload issuance boundaries at
each operation. Only application of a correlated, validated terminal result,
with its consequences retained in owner state/Outbox, consumes that result.
Receiving a writer reply, losing a socket, a timeout, object deletion, an MQTT
ACK or eviction from a history ring does not confirm consumption. A hole keeps
later consumed entries within the finite window. Live obligations, claims and
inbound QoS 2 state independently retain what their business continuation needs.

A ReceiptClosure closes OperationSeq, PublicationSeq and PayloadSeq prefixes
of one origin. Identity boundaries are captured after the operation's recipe
identities are issued; no eligible unknown admission can lie below them.
The opt-in live protocol reserves sequence zero for its empty prefix. An
unregistered legacy origin keeps its existing zero-sequence semantics; initial
registration refuses an existing zero operation/fence or admission identity
instead of silently retiring it. Product origins register before business input.
Store admission still enforces one origin for operation/publication/payload.
Above the identity boundary, retained exact receipts and live rows guard reuse;
below it, new operations cannot reuse publication/payload identities even after
all business objects disappear. No per-operation tombstone replaces receipts.
An alias refusal for a new operation is itself durably recorded/fenced: an
identity guard alone cannot prove every recipe under that new operation closed.

CollectReceipts is a control, not a Recipe. A transaction validates the bounded
new prefix (at most 512 new sequences, each with a terminal receipt/fence),
advances all three
monotone guards, deletes at most 512 physical receipt/fence rows and subtracts
exactly the rows removed. Closure and deletion become visible atomically.
Logical lookup at/below the guard returns RetiredOutcomeUnavailable even when
a bounded sweep leaves physical rows. This forbids execution but does not prove
rejection. Retained nonretired receipts still compare exact canonical bytes.
Repeated or reordered maintenance reports absolute frontiers; its removed-row
count is never a reusable credit grant. An uncertain commit is reconciled by
reading/repeating the same closure. Maintenance creates no receipt recursively.

The product enables collection explicitly; existing fixture campaigns do not
silently acquire this new semantic scope. The origin window is 4,096 issued
operations beyond the last durably acknowledged prefix; new business is
limited to a span of 3,584, leaving 512 sequence positions for continuation
commands. Of the 3,584, each kind of new work has a part that nothing else
takes: 64 for session opens, 512 for publications and subscriptions. What a
kind has not taken of its part is left free by the other kind and by the
continuations, so a client connects, publishes and subscribes while deliveries
that never stop, or other clients, fill the rest. A command that takes a
receipt of its part may pass the span of 3,584; it takes nothing from the
continuations, which had not that receipt. The price is that the stored
messages of clients that come back together are delivered somewhat later,
since other clients no longer wait for the end of these deliveries.
There are at most 128 inbound and 128 outgoing responsibilities. Resolution
uses the existing operation identity. The receipt budget of the store, 65,536,
reserves
512 rows from new business for terminations/fences, exceeding these 256 live
continuations plus bounded writer/unknown requests. Maintenance itself needs no
receipt slot. At most 64 compact origin rows exist; live work is separate.
Collection normally triggers after 512 consumed operations, as many as one
collection takes, and continues bounded sweeps when physical rows remain. It
triggers sooner when one kind of operation has no room left. A collection has a
transaction of its own, whose flush the commands behind it wait for, and no
client waits for it. Empty or hole-blocked producers do not spin.

The receipts not yet collected are counted in bytes as well, each kind apart,
by an upper bound of what each holds, read from the lengths of its command. A
session open waits for the next collection once the receipts of the opens hold
8 MiB; a publication or a subscription change, once those of the new work of
its kind do; the publication of a Will, once those of the continuations hold 4
MiB. A command is admitted on what the others hold, so one may pass its bound
by its own length. The other continuations take at most 512 bytes each and
wait for no bytes: what ends a message never waits for new work. The sum of
these bounds, with the longest command of each kind and a full window of short
ones, stays under the 24 MiB one page of collection may read, which the
compiler checks: whatever the commands, a collection is possible.

A page reads the receipts of one run. Those that earlier runs left are swept
at a start, before the first command, when they come from 32 origins, or are
4,096, or hold more than what the stores keep beside the opens of a run (some
7.8 MiB). A start that finds less sweeps nothing.

Maintenance has a reserved writer request/reply lane. Its explicit Outbox
controls may bypass blocked network effects, without reordering business store
commands or network frames. Ordinary plans leave the required control slots.
Obsolete operation timers can be removed only from the pure owner's explicit
liveness query after application; uncertain operations retain their deadlines.

Startup opens its single new epoch through the existing authority protocol.
Bounded closed-epoch sweeping can then collapse old origin guards behind the
existing collected_through ledger, without deleting live business records or
inventing current-origin consumption. It does not reset an incomplete recovery.
The product retains a bounded diagnostic history on short healthy restarts;
at 32 retained origins or 4096 physical receipts it sweeps closed scopes before
readiness, leaving headroom under the bounds of 64 origins and 65,536
receipts. The
sweep goes on until no closed receipt is left, whatever their number. A pass
that removes nothing and leaves more is a fault; one whose outcome is unknown
is asked again, and only a removal extends the time allowed.
SQLite schema 4 refuses older formats before write-affecting pragmas; no implicit
migration/reset. Readers preserve typed failures and bounded rows/bytes.
One-time opt-in compatibility may inspect retained legacy-origin admission
receipts under the budget of a read of the whole state (record 0021) to reject
historical zero identities. Normal product origins register fresh and empty;
ordinary collection validation and sweeps retain the smaller per-pass bounds.

The receipt budget ceases to be a cumulative live-process traffic ceiling.
Outgoing QoS 1 Packet Identifiers, finite session/epoch identities, storage
availability and other profile limits remain. The new reception is system-test
evidence; K1/K2b/K3 retain their own qualification. A focused finite model covers
closure/gaps/identity guards and their assumptions, not full MQTT liveness.

Collection proof reads have a separate 2 MiB aggregate/1 MiB field budget.
128 valid eight-filter/1024-byte subscription recipes exceed the ordinary
1 MiB page budget; a test-first correction handles that legal profile without
widening work/recovery pages, increasing receipt quota or removing row bounds.
