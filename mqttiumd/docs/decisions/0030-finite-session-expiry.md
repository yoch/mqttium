# 0030 — Finite session expiry with a durable temporal anchor

Status: **Accepted** (21 November 2026, by the repository owner). This extends
0029. Amended on 8 December 2026 by the repository owner (decision 0069,
section 3): lifecycle operations are serialised per session and client
identifier, not by a singleton owner flight; expired sessions are discarded in
bounded batches. Amended on 19 December 2026 by the project owner: three
sentences aligned with the lifecycle choice of decision 0069, section 3.
Amended 23 December 2026, by the project owner (where the evidence of the
clock's origin is read). Amended 26 December 2026, by the project owner
(the broker's one time, across a restart of the machine too; the receipts that
new work may take).
Amended 26 December 2026, by the project owner (the numbers of decision
0069, section 4: thirty-two operations at once, twenty-four of them ends).
Amended 29 December 2026, by the project owner (the due time of a Will is in the
same time, from the same closure observation as the end of its session; record
0034).
Message Expiry, finite-session eviction and general migration are separate.

## Profile and authority

All MQTT 5 Session Expiry Interval values are supported: absent/0, finite
1..0xfffffffe and infinity. CONNECT sets retention after transport closure;
it does not expire an active connection. DISCONNECT may override retention,
except that original CONNECT0 cannot become nonzero (Protocol Error0x82).
Malformed and duplicate properties keep their existing errors. See MQTT 5
3.1.2.11.2, 3.14.2.2.2 and 4.1. Clean Start and Session Present keep 0029's
incarnation semantics.

ClientID is reusable; SessionId, OperationId and attachment identities are not.
OpenAt, Detach and Expire use the existing canonical lifecycle recipe, an owner
flight serialised per session and client identifier (decision 0069, section 3:
operations of disjoint sessions share the live flights and a store group),
durable receipt, unknown-result resolution and reserved
writer lane. Legacy Open/Close action tags0/1 retain their bytes; new tags2/3/4
carry explicit logical nanoseconds. Finite policy is forbidden in legacy Open,
which has no temporal authority. A repeated command keeps its exact recipe and
operation; a collected receipt never authorizes its execution again.

A valid transport close is observed once. Its effective policy and logical
observation are retained even while Open is unknown, while its authentic result
is queued internally, or after the Peer is removed. Known Open installs this
intent on the original generation/attachment. It cannot consult a later ClientID
binding. Zero uses existing Close. Finite or an explicit nonzero override uses
Detach; an unchanged infinite transport still needs no detach write.

Detach atomically records the effective policy, original attachment, detachment
operation and fixed deadline `observed + seconds * 1_000_000_000`; infinity has
no deadline. Delayed commit, Resolve or copied results cannot recompute it.
The deadline is independent of physical receipt retention. Known Detached
updates owner/cache state; unknown results retain the original operation.

## Reconnect versus expiry

The owner lifecycle transitions of one session and one client identifier are
serialised, and that order is the decision order. Immediately
before an unaccepted OpenAt is planned, the adapter reads admissible logical
time; a capacity retry refreshes that time before any operation exists. Once
submitted, recipe/time never change. The store applies this decision atomically:
an offline deadline at or before that time retires the old incarnation before
new Open/SP0, even when no timer has run. A winning non-expired resume installs
a new attachment and removes the old detachment/deadline.

A timer only submits Expire. Store and owner compare SessionId, original
attachment, exact detachment token/deadline, offline state and admissible time.
A stale timer after resume, re-detach, takeover, replacement or ClientID reuse
cannot close the current occurrence. Expire uses the same target-only atomic
cleanup as explicit Close: cancellations are not successful deliveries, and
payloads/obligations owed to other destinations survive producer or target loss.

Logical non-resumption is exact: an OpenAt at or after the deadline retires the
expired incarnation in the store, whether or not its Expire has run. The
physical discard is asynchronous and bounded: the runtime queues at most 32 due
expiries per pass, which the lifecycle choice of record 0069, section 3,
admits, and at most 24 ends share the 32 live flights
(the others are kept for opens), so `N` sessions expiring together are
discarded in about `ceil(N / 24)` group commits, beside the opens and route
admissions that arrive meanwhile. A fresh CONNECT on a store full with nothing
due is admitted only onto an empty lifecycle: on an idle lifecycle it is
refused at once with 0x97; while operations of other clients are live, the
lifecycle choice admits nothing beside them once it is the oldest eligible
operation of the class that leads, so the lifecycle drains and it is admitted
onto the empty lifecycle, the first of the next set (operations behind it that
need no empty lifecycle may join that set), and refused with 0x97 if the store
is still full.

## Time outside the pure core

The product's small safe provider uses Linux CLOCK_BOOTTIME through nix. There
is no serialized Instant. As long as the broker runs, its time is this clock
alone: a civil clock that is set, forwards or backwards, moves no deadline.
Logical ticks are checked
u64 nanoseconds. Negative/backward readings, mismatched domains, arithmetic
overflow and invalid durable metadata refuse safely; they never become an
immediate expiration or an empty inventory.

One durable clock row stores `(domain, boot_tick, civil, logical_progress)`:
the monotonic clock and its identity, the civil clock read with it, and the
broker's time at that instant. A civil time of zero says that it was not
known. A
recognized domain encodes boot UUID and effective BOOTTIME namespace offset.
Linux exposes `timens_offsets` for a process only, not for a thread, and it
holds the offsets of the namespace that the process's first thread gives its
children. The provider therefore requires three time namespaces to be the
same, before and after the bounded offset read: that of the calling thread,
the one it gives its children, and the one the first thread gives its
children. Equal boot/origin establishes continuity; boot UUID alone does not.
Missing/unverifiable evidence uses a random process domain and reports why.

Within one domain, logical time is committed progress plus checked boot-tick
difference. Startup commits its new anchor before temporal cleanup/readiness.
Across a changed or unproven domain, logical time advances by what the civil
clock did since the row was written, if it was known then and is known now,
and never goes backwards; existing logical deadlines stay fixed. With a civil
clock that is right, and known to be, at both ends, every deadline falls at
its second whatever restarted; one that passes during the stop is applied at
the start. Otherwise the stop is not counted, and deadlines are late by its
length; after a crash they are also late by the time since the row was last
written, about 30 s while something can expire, more if the store defers the
write. They are never early: the error of a clock is never taken for a stop.
An already detached session retains its deadline across
all restarts. A finite session attached at crash is detached atomically at the
first reliable startup observation, since the exact lost-connection time is
unknown. Repeating the same OpenEpoch does not repeat this transition.

The civil clock is known when it is not before 2026 and one of these holds:
systemd-timesyncd says that it synchronized it since the machine started (no
other time service is asked); it changed by half a second or more against the
monotonic clock while the broker started or ran; the row was written on the
same monotonic clock and knew it; at the start, a hardware clock agrees with
it and it is not behind the row, if the row knew its own or the store is new;
the administrator declares it right (`mqttiumd_clock_trusted`). Once known it
stays so until the machine restarts, or until the broker does where the
monotonic clock is not recognized across that. No sign is required: one that
is absent, unreadable or absurd is no sign.

A start across a changed or unproven domain waits until the civil clock is
known, if the row knew its own, and no longer than until the machine has been
up for a time that is a setting, sixty seconds by default
(`mqttiumd_clock_timeout`). The wait counts as progress of the start and hears
a stop. A start that cannot count the stop says so, with the reason.

A clean stop writes the row once more, after the last session has ended, if
the civil clock no longer says what the row says. If the store refuses it, the
stop goes on.

A clock that is known and yet wrong can still end deadlines early, by the
error of each such start, added up.

Temporal lifecycle commits coalesce their observed progress into the clock row.
With a finite offline session or a stored message that can expire,
otherwise-idle maintenance requests a checkpoint every30s, with at most one
request/reply outstanding. It uses expected-anchor
CAS, absolute results and no operation receipt/history. A stale CAS response
updates knowledge; it does not reset the checkpoint age unless the returned
anchor covers the requested observation. No row accumulates per tick or session.

The ordinary target is30s plus actual scheduling/commit delay. At an observed
age over31s without covered confirmation, the product emits checkpoint_late;
storage unavailability suspends any fixed-delay claim. The provider's domain
recognition and storage availability remain assumptions, not a universal clock
or power-failure proof. Until 22 December 2026 the provider read the offsets
at a path that Linux does not have, so that no run on any machine recognized
its origin and every start reanchored; the injected provider tests could not
show it. The executable is now stopped and started again on the clock of the
machine, in each storage mode, and must find the origin wherever the kernel
has time namespaces.

## Bounds, format and reception

Quotas remain128 sessions and8192 receipts. A keyed timer index holds at most
one live finite deadline per session, replaced on Detach and removed on Open
or retirement. Due expiries wait in the background class of the one lifecycle
queue (record 0069, section 3), at most as many as the store's sessions and at
most 32 queued per pass; they are admitted by the lifecycle choice, not
attempted per turn, and an expiry the owner refuses goes back to its place in
the queue. Socket, closure, writer
result and ordinary-input budgets remain independent; an empty/blocked timer
does not accumulate historical heap entries.

The receipt window and what new work may take of it are those of record 0027:
4,096 positions, of which 512 are kept for the inbound, outgoing and
detach/expiry continuations.
The physical512 control reserve remains unchanged. Resolution and checkpoint
allocate no receipt; collection keeps its existing bounded maintenance lane.
Known certain Detach/Expire failure stops observably instead of silently losing
the continuation; it does not claim that the requested transition committed.
At most `MAX_CONCURRENT_SESSION_OPENS` lifecycle flights and at most one
checkpoint leave control-lane capacity for receipt maintenance. No timer directly releases owner credits.

SQLite schema6 adds detachment columns and one clock table. Versions1..5 and
future formats are refused before write-affecting pragmas, with no implicit
migration/reset. Readers validate domain/identity/tick/policy/deadline shape and
row/byte budgets before allocation or selection. JSON preserves legacy expiry
strings and represents finite policy as `{"After":seconds}` with optional
bounded detachment/clock facts. Generic adapter submission events explicitly
name SessionLifecycle; writer results retain the specific Open/Close/Detach/Expire
kind. The stream reader validates actual retained events, not only examples.
The pure crates retain no_std + alloc and no I/O.

Reception comprises the actual-writer DISCONNECT0 RED/GREEN, injected boundary
and restart tests, differential stores, actual mqttium/Paho offline/active paths,
full128 capacity, shared payloads, genuine held results, separate same-file
SIGKILL runs, exact compiled mutations and a finite temporal model. These are
system/implementation/model evidence with separate scopes. Existing K1/K2b/K3
qualification does not qualify the new session semantics.
