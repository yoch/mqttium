# 0074 — A PUBREL short of capacity is consumed into a requested release (amendment of revision 1)

Status: **Accepted** (7 December 2026, by the project owner). Amends revision 1 of the
contracts in place, by one named amendment of the transition registry P1
([ADR 0004](0004-contract-revision-status.md)). Applies to `contracts/v1`
(`p1.catalog.json`, `p1.transitions.json`), `mqttiumd-core`, `mqttiumd-lab`
and `mqttiumd`.

Amended 26 December 2026, by the project owner (an identifier in use
closes nothing; see the amendment of that date below).
Amended 26 December 2026, by the project owner (only a transition
that changes the routes holds a PUBLISH; see the last amendment below).

## Context

The row `inbound_qos2.await_pubrel.pubrel.defer` handed back a PUBREL of a
known exchange at AwaitPubrel whenever its release could not be submitted
for lack of capacity (`DEFER`, next state AwaitPubrel, no effect). The
runtime then deferred the packet in its connection's order, behind every
packet already waiting.

That deadlocks with two clients. A holds the last exchange slot at
AwaitPubrel. B's QoS 2 PUBLISH waits for that slot at the head of the
deferred packets. A's PUBREL arrives while the release lacks effect slots,
the room for the answer of its `Persist`, or receipts: it is handed back and
deferred behind B's PUBLISH. When the capacity returns, the walk of the
deferred packets stops at B, which still waits for the slot that only A's
PUBREL frees, until B's capacity wait closes a healthy publisher. An input
that releases a held resource must not wait behind one that acquires it.
Among the thirteen DEFER rows of P1, only the PUBREL of a known exchange
shares the intake path of the packets that acquire what it releases.

The reply-room case had already been made to record the request
(`SlotState::ReleaseRequested`); effect and receipt pressure still followed
the row as written, so the cycle stayed open under them.

## Decision

The row is replaced by `inbound_qos2.await_pubrel.pubrel.request`.

| | Before | After |
| - | - | - |
| Row | `inbound_qos2.await_pubrel.pubrel.defer` | `inbound_qos2.await_pubrel.pubrel.request` |
| Cell, guard point | AwaitPubrel × Pubrel, `effect_capacity: insufficient` | the same |
| Disposition | `DEFER` | `TRANSITION` |
| Next state | AwaitPubrel | ReleaseRequested (new) |
| Required effects | none | none |
| Forbidden effects | `Persist`, `EmitPubcomp` | `Persist`, `ArmDeadline`, `EmitPubcomp`, `EmitPubcompNotFound`, `CloseConnection` |
| Witnesses, mutations | P1-19, MU-25 | P1-19, MU-25 |

The rule. For a known exchange at AwaitPubrel, a PUBREL whose release
cannot be submitted because of a temporary shortage (effect capacity,
reply room or receipts, alone or together) is consumed into one volatile
state, ReleaseRequested: no operation, receipt, `Persist`, deadline or
PUBCOMP is issued. A repeated PUBREL adds nothing. The release is submitted
once, by the ordinary path, when its wake finds the capacity back.
Immediate submission stays one step when it fits
(`inbound_qos2.await_pubrel.pubrel.release` is unchanged). A refused work
grant still hands the input back intact, before anything is planned. A
PUBREL for an unknown identifier stays an ordinary response, handed back
under effect pressure (`inbound_qos2.absent.pubrel.defer`).
`command.prepared.submit.defer` is kept: it governs the actual submission
of a command, which recording a request is not.

The catalogue gains the state class ReleaseRequested and the event class
ReleaseWake (the capacity-return wake of a requested release), and the
registry the rules of their cells, so that every guard point of every cell
still has exactly one rule (status `complete`):

| Cell | Rule | Disposition |
| - | - | - |
| ReleaseRequested × Pubrel | `release_requested.pubrel.repeat` | `TRANSITION` to itself, no effect |
| ReleaseRequested × PublishQos2 | `release_requested.publish.close`, `.publish.defer` | `CLOSE` / `DEFER`, as at ReleasePending |
| ReleaseRequested × AdmissionResult | `.admission_result.repeat`, `.rejected_stale`, `.contradiction` | as at ReleasePending |
| ReleaseRequested × ReleaseResult | `.release_result.stale`, `.release_result.current` | `IGNORE_STALE` / `UNREACHABLE`: no release was submitted |
| ReleaseRequested × ReleaseWake | `release_requested.wake.submit` (capacity sufficient) | `TRANSITION` to ReleasePending, `Persist` required, no PUBCOMP |
| | `release_requested.wake.defer` (capacity insufficient) | `DEFER`: handed back, nothing drawn, the request stands |
| Absent × ReleaseWake | `absent.wake.stale` | `IGNORE_STALE`: the requested exchange is gone |
| AdmissionPending, AwaitPubrel, ReleasePending × ReleaseWake | `*.wake.unreachable` | `UNREACHABLE`: a wake serves only a requested release |

The core decides it in one place, `Owner::records_release`: every
`CapacityNeed` but `Resource::Work`. The runtime asks for the wake when any
of the three resources comes back.

## Why

- The two-client sequence above is a cycle in which no capacity returning
  can break the wait; consuming the PUBREL removes the edge from the
  releasing input to the acquiring one.
- DEM-006 still holds: the input is applied, not lost. The obligation it
  creates is held on the exchange and discharged by the wake; nothing is
  partially applied and no resource is taken (P1-19).
- The state is volatile on purpose: nothing durable was issued, so after a
  crash the exchange is recovered at AwaitPubrel and the client, which has
  received no PUBCOMP, sends its PUBREL again. No wire or durable format
  changes.
- The alternatives were rejected: reserving capacity ahead does not cover
  reply room or receipts, nor several PUBRELs at once, and changes the row
  anyway; repairing the runtime alone is the split queue that did not
  converge; recording the limit closes a healthy publisher.

## The contract digest

Revision 1 is identified by the digest of its files (ADR 0004). This
amendment changes that digest. The previous digest is the one of the
contracts as they stood after the in-place change of the fenced-release
rule (`inbound_qos2.release_pending.rejected.prepare_again`, commit
`72ff5d73`), which had itself moved the digest without recording either
value. The values, before and after each change, are kept in the digest
ledger of `contracts/README.md`, outside the files the digest covers: a
record of an accepted decision is part of the requirement register, so it
cannot hold a digest that its own bytes change.

- Earlier receptions and results stay bound to the digest they name; they
  are evaluated only against those contracts.
- Qualifying evidence for the amended registry must be produced afresh
  under the new digest.
- Each later regeneration of the requirement register (`tools/build_corpus.py`)
  moves the digest too, and is recorded in the ledger by the same procedure.

The general freeze gate of ADR 0004 (changes by decision record until the
S0 reception, a new version after it) is not changed by this record; it is
a separate decision.

## Consequences

- The rule tests of the core cover each case: one effect slot short, reply
  room alone, receipts alone, several together, a repeated PUBREL, a refused
  work grant, and the wake that waits and then submits
  (`crates/mqttiumd-core/src/owner/release_requested.rs`). Two mutants
  (`tests/mutants/release-requested/`) break the recording and the wake.
- The runtime witness of the two-client sequence with effect capacity
  withheld runs on both writers
  (`crates/mqttiumd/src/runtime_tests/release_path.rs`).
- The runtime's close structure around a requested release, resource-typed
  wake bits and fairness among wakes are not part of this decision.

## Amendment of 7 December 2026: corrections of the amended registry

A reading of the amendment as implemented found four rows or definitions
that did not state what the core does, and one plan the core could not
complete. They are corrected in place, in the same revision; each moved the
contract digest, recorded in the ledger of `contracts/README.md`.

- **A plan the box can never hold.** With receipts collected, a box of four
  places holds a release, its deadline and the two places receipt
  maintenance keeps. A PUBREL that served a held repeated PUBREC while
  another held answer became eligible planned that answer beside the
  release: five places, recorded as a request whose wake was refused even
  with the box empty. A held answer now leaves with a change only when the
  box, less the maintenance places, can ever hold the plan with it
  (`Owner::plan_held_release`); a later result of the session releases it.
- **The wake is the owner's, not an exchange's.** The wake is one
  continuation the owner draws for every deferred release, the known fenced
  ones awaiting their fresh preparation included; it selects what it serves
  when it is stepped, a fenced retry first, then the requested release after
  the last one served. The catalogue gains the machine
  `release_continuation` (WakeIdle, WakeOutstanding), its events
  ReleaseWakeAsked and ReleaseContinuation and the guard dimension
  `selection`. ReleaseWake is now the attempt for the exchange the
  continuation selected; an exchange that is not requested is never
  selected, so `absent.wake.stale` is replaced by `absent.wake.unreachable`.
  A requested exchange that ends before the step is not served, and the
  step serves another one.
- **Capacity as the core checks it.** `effect_capacity: sufficient` now
  names everything the core checks before it submits: the places receipt
  maintenance keeps, a reservation of the box, the room for the answers of
  the commands, a receipt for each, and for a PUBLISH no pending control
  result or lifecycle transition. A permanent refusal is not a lack. The
  rows of a PUBLISH at ReleaseRequested apply after the guard every PUBLISH
  meets: within it the PUBLISH is handed back intact.
- **History before identity.** AdmissionResult gains the guard dimension
  `history`. At ReleaseRequested a result that contradicts the terminal
  history the owner retains for the operation it names is a fault whatever
  its identity: a late commit of an admission refused for good whose
  identifier was reused, or a repeated commit with other facts
  (`.admission_result.contradiction`); consistent answers are absorbed
  (`.repeat`, `.stale`), and a consistent refusal of the committed admission
  is unreachable (`.rejected_current`). The neighbouring cells AwaitPubrel
  and ReleasePending have the same gap in the registry, while the core
  judges the same way in all three states; they are not changed by this
  amendment.
- **An empty effect set.** The request and the repeated PUBREL forbid every
  effect of the catalogue.

The core witnesses are in `crates/mqttiumd-core/src/owner/release_wake.rs`,
the contract tests in `crates/mqttiumd-lab/tests/contracts.rs`, and six more
mutants in `tests/mutants/release-requested/`. The runtime witness of the
effect-capacity case isolates the request as the only waiter for effect
slots and returns one effect without a frame report.

## Amendment of 7 December 2026 (second): guards the registry left implicit

A second reading of the amended registry found two guards it did not
state, although the core applies them. The core is unchanged. Both are
corrected in place, in the same revision, each with one row in the digest
ledger of `contracts/README.md`.

- **The guard every PUBLISH meets is a guard of its own.** While a control
  result is pending or a lifecycle transition is under way, the owner hands
  every PUBLISH back intact before it examines the slot of its identifier.
  The previous amendment folded that guard into `effect_capacity`, but the
  AdmissionPending rows matched both capacity values and absorbed the
  repeat it hands back. PublishQos2 gains the guard dimension
  `publish_gate` (open, held), and `effect_capacity` no longer names it.
  Each inbound state has a row `.publish.held` (DEFER, an empty effect
  set) that precedes its other PUBLISH rows, which are scoped to an open
  gate. Only AdmissionPending changed meaning; the other four states
  already agreed.
- **Effect correlation before terminal contradiction.** The value
  `history: consistent` covered both a result that agrees with the
  retained history and one that answers no retained effect, so two verdicts
  could not be stated. A refusal of the committed admission of the exchange
  that answers a resolution the owner no longer retains is absorbed, but
  was called unreachable. A refusal of the committed release of an earlier
  exchange of the identifier, whose history is still retained, faults on
  its own effect, but every stale release result was ignored.
  AdmissionResult and ReleaseResult gain the guard dimension `correlation`
  (answered, unanswered), and `history`, which ReleaseResult gains too,
  only says whether the result contradicts what the owner retains of the
  operation. At ReleaseRequested and in its neighbours AwaitPubrel and
  ReleasePending, an unanswered result is absorbed (`.unanswered`); an
  answered contradiction is a fault whatever its identity
  (`.contradiction`, now also for release results); and a refusal of the
  committed admission on a retained effect is unreachable
  (`.rejected_current`). The neighbours had the same gap and are corrected
  in the same ledger entry. Absent and AdmissionPending keep their rows.

The core witnesses are in `crates/mqttiumd-core/src/owner/registry_guards.rs`,
the contract tests in `crates/mqttiumd-lab/tests/contracts.rs`, and four
more mutants in `tests/mutants/release-requested/`.

## Amendment of 7 December 2026 (third): one guard point, two owner behaviours

A third reading found three points of the amended rows where one guard
point covered two behaviours of the owner, so the row it selected could
predict the wrong effect. The core is unchanged; the registry is corrected
in place, each change with one row in the digest ledger of
`contracts/README.md`.

- **An identifier collision precedes the guard every PUBLISH meets.** A
  PUBLISH that carries the Packet Identifier of a SUBSCRIBE or UNSUBSCRIBE
  waiting for its result on the same connection closes the connection
  before that guard is examined; the registry put it under `held`, whose
  row defers and forbids the close. `publish_gate` gains the value
  `collision`, which precedes `held`. Each inbound state has a row
  `.publish.collision`: CLOSE at Absent, unreachable elsewhere, since a
  SUBSCRIBE or UNSUBSCRIBE reusing the identifier of an exchange closes the
  connection and, while one is pending, no PUBLISH of its identifier
  creates an exchange.
- **A release that retains its fenced refusal is not one awaiting its
  first answer.** The first fenced refusal arms the deadline of the
  reissue; a second one is the same point of the previous guards, but the
  owner judges it as a late answer of a finished operation, absorbs it and
  keeps the original deadline. ReleaseResult gains the guard dimension
  `terminal_answer` (awaited, retained). The ReleasePending rows of a
  current, answered, consistent result apply to `awaited`; with `retained`
  a repeated refusal, whatever its reason, or a late unknown answer is
  absorbed with an empty effect set (`.release_result.retained`), and a
  consistent commit is unreachable (`.committed.retained`).
- **Whose effects a row describes.** A rule describes the effects the step
  emits for the exchange its event addresses. An answer held for the
  reception order of its connection (record 0050) is not an effect of the
  step that holds it; the held answer of another exchange that a step
  releases beside its own effects belongs to that exchange, but the box
  must hold it, so `effect_capacity: sufficient` includes its room.
  PublishQos2 gains the guard dimension `answer_order` (first, preceded).
  At AwaitPubrel a repeat preceded by an unanswered publication holds its
  PUBREC, whatever the capacity (`.publish.replay_held`). At
  AdmissionPending a repeat that would release another exchange's held
  answer without room for it is handed back (`.publish.defer`).

These three corrections close the rows the amendments changed and their
direct neighbours. Mismatches known between the registry and the code
beyond them, in the cells Absent and AdmissionPending and in the machine
`release_continuation` among others, are left to a separate audit of the
registry against the code. The core witnesses are in
`crates/mqttiumd-core/src/owner/registry_fidelity.rs`, the contract tests in
`crates/mqttiumd-lab/tests/contracts.rs`, and five more mutants in
`tests/mutants/release-requested/`.

## Amendment of 8 December 2026: a step short of room for what its guard point allows

A review of the corrected rows found two points where the row a guard
point selects predicts an applied step that the owner hands back for want
of a place in the box, and one row whose unreachability holds only in a
profile. The core is unchanged; the registry is corrected in place, each
change with one row in the digest ledger of `contracts/README.md`.

- **A collision closes only with room for the close.** With a SUBSCRIBE or
  UNSUBSCRIBE pending, a PUBLISH of its identifier plans the close of the
  connection, which takes a place of the box: with no usable place (the
  places receipt maintenance keeps excluded) the owner hands the PUBLISH
  back intact, and its retry closes once a place is returned. The row
  `inbound_qos2.absent.publish.collision` is scoped to
  `effect_capacity: sufficient`; a row `.absent.publish.collision_defer`
  (DEFER, an empty effect set) covers `insufficient`.
- **A held repeat may need room for another exchange's answer.** A repeat
  at AwaitPubrel behind an unanswered publication holds its own PUBREC, but
  its step releases the held answer of another exchange that nothing
  precedes any more, beside it. Without room for that answer the repeat is
  handed back intact; both answers stay held and the exchange still awaits
  its PUBREL. The row `.await_pubrel.publish.replay_held` is scoped to
  `sufficient`; a row `.await_pubrel.publish.replay_held_defer` (DEFER, an
  empty effect set) covers `insufficient`. With no answer to release, the
  repeat consumes nothing and its capacity is sufficient.
- **A retired outcome of a retained refusal is unreachable under S0 only.**
  The row `.release_pending.retired.unreachable` holds for the profile S0,
  which collects no receipts. In a product that collects them, the first
  fenced refusal marks the operation consumed, and a late
  RetiredOutcomeUnavailable after a collection, for a release that retains
  that refusal, is absorbed like a repeated refusal; the original deadline
  stands. The row says so and is no product evidence for that point.

The core witnesses are in
`crates/mqttiumd-core/src/owner/registry_fidelity.rs`, the contract tests in
`crates/mqttiumd-lab/tests/contracts.rs`.

## Note of 9 December 2026: the port onto the integration branch, after record 0078

This record and its amendments were written on a line that forked before
record 0078 was accepted. Record 0078 amended the same machine
`inbound_qos2` of the registry P1 on the integration branch, reused the
guards of this record that both registries share word for word
(`correlation`, `history`, `terminal_answer`, `answer_order`, the clause of
`effect_capacity` on the held answer of another exchange), left out the
constructs of this record that were not there yet (`publish_gate`,
ReleaseRequested, ReleaseWake, the machine `release_continuation`), and made
`complete` mean checked fidelity: the registry checker of `mqttiumd-lab`
steps the owner and must find no disagreement, with no list of known ones.

This record lands after record 0078, by a port of the owner of this line
onto that branch. The text above is unchanged. The two amendments now
describe one registry, and where they disagreed the ported owner decided,
as the checker shows:

- **The state classes are record 0078's.** An answer held for reception
  order is one of AnswerHeldAccept, AnswerHeldRefusal and AnswerHeldResent,
  where this record counted a held repeat at AwaitPubrel. The rows this
  record wrote for that case on 8 December 2026
  (`.await_pubrel.publish.replay_held` scoped to `sufficient` and
  `.await_pubrel.publish.replay_held_defer`) are those of record 0078
  instead: `.await_pubrel.publish.replay_held` goes to AnswerHeldResent
  with no capacity split, and the shortage of room for another exchange's
  held answer is `.answer_held_resent.publish.defer`. The owner holds a
  first repeat without releasing anything; the second repeat, at
  AnswerHeldResent, releases the held answer.
- **A PUBREL served at AnswerHeldResent short of capacity is a requested
  release.** Record 0078 handed it back
  (`.answer_held_resent.pubrel.defer`), the owner of its branch having no
  requested release. The ported owner consumes it into ReleaseRequested
  whatever it lacks, the room of the held answer of another exchange it
  would release beside it included, as at AwaitPubrel: the row is
  `.answer_held_resent.pubrel.request`, as this record intends. The held
  repeat of the PUBREC is dropped, the client having sent its PUBREL; the
  wake submits the release and releases the held answer it may then
  release.
- **ReleaseRequested meets every guard of record 0078.** Its result rows
  cover the values of `session_connection`, `deadline` and `answer_order`
  without partitioning them, and its PUBLISH rows those of
  `admission_limits` and `answer_order`. `publish_gate` precedes every
  PUBLISH row of the seven states of record 0078 as of the five of this
  record: a row `.publish.held` and an unreachable row `.publish.collision`
  in each, and every other PUBLISH row scoped to `open`. ReleaseWake is
  unreachable in every state but ReleaseRequested.
- **A wake asked without a place for its continuation is handed back.**
  The draw of the continuation publishes it and needs a place of the box;
  the owner hands the request back without one. ReleaseWakeAsked gains the
  guard `effect_capacity`, `release_continuation.idle.asked.draw` is scoped
  to `sufficient`, and a row `.idle.asked.draw_defer` (DEFER, an empty
  effect set) covers `insufficient`.

The checker covers what this record adds: ReleaseRequested and ReleaseWake
in `inbound_qos2`, and the machine `release_continuation` checked beside it
(`registry_check::continuation`). Its perimeter is the one record 0078
states otherwise: the wake is asked only while one is owed, as the adapter
asks; a fenced retry, the control work of outbound deliveries and a
requested exchange that ends with its session are not reached by the stage
1 world; the room for the answers of the store's business lane is not
bounded in its profiles. The digests are in the ledger of
`contracts/README.md`.

## Note of 12 December 2026: where the excess of business requests waits

With the runtime half of the port, the runtime states the reply room
before each step (`Owner::set_reply_room`, from `Runtime::reply_room`).
Without delivery shards, a business request beyond the room is never
emitted, and the input that would emit it waits before the core, deferred
in its order, until the disposition of an answer returns a place; the
writer's budget at the sink (`Sink::writer_reply_room`) is the second bound
behind that reservation, and a box holding a business request beyond the
room is the undercharge the runtime's reservation check catches. With
delivery shards, a read of stored work (`LoadWork`) is charged only once
the sink admits it (`work_reads`), not while it waits in the box: the room
told to the core can then exceed what the sink admits, a business request
emitted behind such reads may be refused by the sink and wait at the head
of the box, and the sink's budget is the bound that holds; the reservation
check does not cover that case.

## Note of 13 December 2026: the successor of an unchanged detach under lifecycle batching

(Amended 19 December 2026, by the project owner: under the lifecycle choice
of record 0069, section 3, one order remains.)

The runtime's gate for a successor (a CONNECT of the Client Identifier of a
generation whose close intent is queued) holds it behind an end and behind
every detach but one from Never to Never (`Runtime::intent_gates_successor`):
such a detach changes nothing a successor resumes. That exception is kept
under the lifecycle choice of record 0069, section 3: no runtime gate
holds the successor's CONNECT. Its open waits in the lifecycle queue behind
the detach of its session, which goes first even when a place kept for
opens is free; once the group holding the detach is applied, the open is
admitted and resumes the session with Session Present 1, and nothing is
lost. The wait is a dependency on that group, not a bound: the open then
competes for the lifecycle's places like any other. The successor's open
never goes ahead of the detach (the order in which the detach was refused
as stale no longer occurs).

A commit that stalls past the successor's CONNECT deadline closes it there,
as any CONNECT not yet answered. Witnesses: `ended_session::the_successor_of_an_unchanged_detach_waits_for_the_detachs_group_and_no_longer`
and `ended_session::a_successor_waits_behind_an_unchanged_detach_of_its_session_and_keeps_it`.

## Amendment of 26 December 2026: an identifier in use closes nothing

The amendments of 7 and 8 December 2026 described what the owner did with
a Packet Identifier shared by a message and a SUBSCRIBE or UNSUBSCRIBE: it
closed the connection. MQTT binds only the client there (MQTT-2.2.1-3, and
MQTT-2.3.1-2 in 3.1.1), and the two kinds of requests have answers of
different types, each correlated to its own request. A client that
restarts in the middle of an exchange at QoS 2 and counts from 1 again was
closed for it, where nothing was ambiguous.

- A SUBSCRIBE or UNSUBSCRIBE is served whatever exchange holds its
  identifier. The exchange continues beside it.
- While a SUBSCRIBE or UNSUBSCRIBE waits for its result, another one, and
  any PUBLISH that this guard holds back, waits for it, the identifiers
  being equal or not.
- A PUBREL addresses the exchange of its identifier and nothing else.

`publish_gate` loses the value `collision`; the nine rows that carry it
are removed. The rows `.publish.held` cover their points: at the state
Absent the PUBLISH waits instead of closing. The seven rows that were
unreachable become ordinary points of `.publish.held`. The transition
checker of `mqttiumd-lab` reaches them, its SUBSCRIBE taking the
identifier of its PUBLISH.

## Amendment of 26 December 2026: only what changes the routes holds a PUBLISH

Until this amendment every lifecycle transition under way held every
PUBLISH back. Section 4 of record 0069 keeps that for the transitions that
change the routes: the end of a session that has subscriptions, by a close,
an expiry, a revocation or the CONNECT that replaces it. Beside any other
transition a PUBLISH is examined at once.

`publish_gate` says so in its three values, and the eight rows
`.publish.held` in their justification. No row is added or removed, and none
changes its disposition. Where the two amendments of December 2026 say "a
lifecycle transition is under way", read "one that changes the routes".
