# Lifecycle operations of disjoint entities in one store group

`MLifecycleBatch` extends `../session-open-batch/MSessionOpenBatch.tla` from
concurrent opens to every session lifecycle operation: opens (fresh,
non-destructive resume, expiry on disconnect without a Will), detachments,
closes, Will ends and expiries. It is the model of stage 1 of the lifecycle
head-of-line design, which amends decision records 0069 (concurrent flights
extended from batch-safe opens to operations of disjoint entities) and 0030
(per-session serialisation in place of a singleton flight).

`MParkedOpen` (section "Parked opens" below) is the progress question of
an open parked behind an operation of its own session.

`MSessionOpenBatch` stays as it is: its trace check (`check_trace.py`,
replay R1) refines the open-only model, and its exclusive transitions are
the `released` design here.

## The two designs

`Design = "released"` is the owner's global exclusion at the base of this
model (`Owner::plan_session_open`, `Owner::plan_session_detach`,
`Owner::plan_session_expire`, `Owner::plan_session_end`,
`Owner::plan_session_will_end`): a batch-safe open joins batch-safe opens
only; every other operation waits until no flight is live and blocks every
newcomer while it is.

`Design = "batched"` admits an operation beside the live flights when:

- no flight is exclusive and the newcomer is not (a live takeover, a
  destructive clean start, an expired replacement: `XOpen`, alone);
- fewer than `MaxConcurrent` flights are live;
- no live flight and no fenced end belongs to its client (the client
  identifies the session and the connection in the model);
- a fresh open: the owner's sessions plus the fresh opens in flight are
  below `Capacity`, an uncommitted expiry or close counting as nothing
  freed; alone (no flight live), a fresh open at capacity is admitted and
  the store refuses it, as released;
- an operation that may leave a fenced end (an end, or an open with expiry
  on disconnect whose close follow-up joins without admission): the fenced
  ends plus the live operations that may leave one are below `MaxFenced`;
- no subscription change is pending (route quiescence).

and, the rule chosen for progress (below):

- while a route admission (a PUBLISH, a SUBSCRIBE or UNSUBSCRIBE) waits
  for the lifecycle (`BarrierOnRoute`), or a CONNECT waits for its own
  pending Will (`BarrierOnWillConnect`), nothing joins a live lifecycle:
  it drains (the drain barrier);
- while a CONNECT waits for its own pending Will, the read of the Will
  inventory starts as soon as an answer empties the lifecycle, before
  any operation joins it again (`PromptWillRead`);
- operations other than opens take at most `MaxConcurrent - OpenReserve`
  places (`OpenReserve`, the places reserved for opens).

The barrier is not raised for every owed read of the Will inventory: one
is owed from start-up until the first read, and the barrier would then hold
every open alone (tried, and dropped: it also changed the schedules of the
deterministic replays). An owed read that no CONNECT waits for is asked by
the poll only and may wait for the end of a lifecycle wave; that delays
the Will's publication, not a client.

### Rule constants and the code that implements them

| Constant | Code | Shipped |
| - | - | - |
| `BarrierOnRoute` | `Runtime::route_admission_deferred`, passed to `Owner::set_lifecycle_barrier` before each lifecycle step | yes |
| `BarrierOnWillConnect` | `Runtime::will_connect_waits` (a CONNECT in `will_connects` whose Will check answered pending), passed to `Owner::set_lifecycle_barrier` with the above | yes |
| `PromptWillRead` | `Owner::set_will_read_first` (set with the barrier): no operation joins the idle lifecycle while the owed read could start; `Runtime::ask_will_read_for_connect` asks for it after the answer that emptied the lifecycle | yes |
| `OpenReserve` | `LIFECYCLE_OPEN_RESERVE` (4 of 16) in `Owner::lifecycle_joins` | yes |
| `ExpiryPerPass` | `SESSION_EXPIRY_PER_TURN` (16) | yes |
| `BarrierOnOpen` | none: a waiting open raising the barrier, explored and not kept | no |

The owner applies the answers it has in any order, merges the route
revision of an answer with its own by the maximum, and checks an answer's
revision against the revision it held when the operation was submitted.

## The store and faults

The writer takes the submitted operations in lane order, a prefix at a
time (`GroupCommit`); the store decides each member in order inside one
transaction, each member seeing the earlier ones. With `Faults`, any set of
members fails alone (rolled back to its savepoint, answered undecided), all
of them fail (the group's transaction rolls back), and any set of the
committed members' answers is lost. A flight whose answer did not come is
resolved after its operation in the lane: from its receipt, or fenced and
refused. A fenced end is kept and issued again under a fresh operation when
still owed (`Reissue`). An open with expiry on disconnect whose transport
closed in flight is replaced, once its commit is applied, by its close
follow-up, which joins the live flights without a new admission.

## Invariants

| Invariant | Meaning |
| - | - |
| `CapacityRespected` | the store's and the owner's sessions never exceed `Capacity` (an owner over capacity is `CoreFault::ContradictoryOutcome` in the code) |
| `AtMostOneFlightPerClient` | entity disjointness |
| `ExclusiveAlone` | an exclusive open is the only flight |
| `NoFlightBesideItsFencedEnd` | a session whose end is fenced admits nothing else |
| `OwnerStoreConsistentWhenIdle` | no flight live: owner and store hold the same sessions, expiry kinds and route revision |
| `KnowledgeMatchesDecision` | what the owner knows never contradicts the store's receipt |
| `NoUnexpectedBatchRefusal` | a fresh open admitted with room is never refused for capacity |
| `RouteRevisionMonotonic` | the owner's route revision never decreases and never passes the store's |
| `NoContradictoryOutcome` | the owner's check of an answer's revision never refuses a true answer |
| `FencedEndsBounded` | the fenced ends never exceed `MaxFenced` |
| `RouteQuiescence` | no lifecycle flight beside a pending subscription change |
| `OpenServedWithin` | (SpecProgress) the unrelated open commits within `Bound` group commits |
| `PublicationServedWithin` | (SpecProgress) the held PUBLISH is admitted within `PubBound` group commits |
| `WillDiscoveredWithin` | (SpecProgress) a CONNECT waiting for its own pending Will during an expiry wave sees the read of the Will inventory start within `PubBound` group commits (the group commits are counted only while it waits) |

## Configurations

Safety: 3 clients, capacity 2, 2 concurrent flights, fenced bound 1, 4
submitted operations (follow-ups and reissues add up to 6 more).
Progress: 4 detached sessions due and queued, 1 fresh client, capacity 5,
2 concurrent flights, fenced bound 2, no faults, `Bound = 1`,
`PubBound = 2` (= `MaxConcurrent`: the operations live when the PUBLISH is
held may take one group each). The PUBLISH is tried when it arrives and
again right after each answer the owner applies, as the runtime retries
its deferred packets first after a store result; it is admitted only with
no flight live.

| Configuration | Design, mutation | Expected | Counterexample in one line | Test that replays it |
| - | - | - | - | - |
| `safety-released` | released, `Faults` | pass (also `NeverMixedLifecycleGroup`: no end ever shares a group) | | |
| `safety-batched` | batched, `Faults` | pass | | |
| `reach-mixed-group` | batched | `NeverMixedLifecycleGroup` violated | an expiry, a detachment and an open of distinct sessions in one group | `expiries_detaches_and_opens_of_distinct_sessions_share_one_store_group` (runtime) |
| `reach-followup-grouped` | batched | `NeverFollowupGrouped` violated | the close follow-up of an open closed in flight commits beside another operation | `an_open_closed_in_flight_has_its_close_follow_up_batched_beside_other_operations` (core) |
| `reach-revisions-out-of-order` | batched | `NeverRevisionsOutOfOrder` violated | answers applied against their revision order | see the two revision mutants |
| `mut-no-disjointness` | `NoDisjointness` | `AtMostOneFlightPerClient` violated | two opens of one client admitted together | `lifecycle_batch_admits_one_flight_per_client` |
| `mut-expiry-counts-free` | `ExpiryCountsFree` | `CapacityRespected` violated | owner full, a close in flight, a fresh open admitted behind it; the store commits both, the owner applies the open first and holds 3 sessions | `lifecycle_batch_fresh_open_does_not_count_an_uncommitted_close_as_free` |
| `mut-overwrite-revision` | `OverwriteRevision` | `RouteRevisionMonotonic` violated | a fresh open (revision 0) and a close (revision 1) in one group; close applied, then the open: the owner's revision goes back to 0 | `lifecycle_batch_out_of_order_answers_keep_the_highest_route_revision` |
| `mut-current-revision-check` | `CurrentRevisionCheck` | `NoContradictoryOutcome` violated | the same group: the open's answer (0) checked against the owner's current revision (1) is refused as contradictory | `lifecycle_batch_an_earlier_revision_answered_after_a_later_one_is_no_contradiction` |
| `mut-no-fenced-bound` | `NoFencedBound`, `Faults` | `FencedEndsBounded` violated | two detachments in one group, the group rolls back, both resolved fenced: two fenced ends, bound 1 | `lifecycle_batch_fenced_ends_stay_within_their_bound` |
| `progress-released` | released, open | `OpenServedWithin` violated | each pass admits a due expiry first, which excludes the open: the open waits for every expiry | `an_unrelated_open_joins_the_groups_of_queued_expiries` (runtime; fails on the released code) |
| `progress-released-publication` | released, PUBLISH | pass: the baseline | the lifecycle empties after each operation and the PUBLISH is retried first | |
| `progress-batched` | batched, 1 expiry per pass, open | pass | | |
| `progress-batched-full-budget` | batched, 2 expiries per pass (= the bound), open | `OpenServedWithin` violated | expiries offered first fill every place on each pass | `lifecycle_batch_leaves_places_to_opens` |
| `progress-batched-publication-starved` | batched, no rule, PUBLISH | `PublicationServedWithin` violated | the lifecycle is refilled after each answer before it empties: the PUBLISH waits for the whole expiry | `a_publication_held_during_a_mass_expiry_is_admitted_once_the_lifecycle_drains` (runtime) |
| `progress-batched-barrier-without-reserve` | barrier only, both | `OpenServedWithin` violated | as `full-budget`: the barrier does not stop expiries taking every place | `lifecycle_batch_leaves_places_to_opens` |
| `progress-batched-reserve-without-barrier` | reserve only, both | `PublicationServedWithin` violated | the reserve leaves the lifecycle refilled: the PUBLISH starves | `lifecycle_batch_drain_barrier_admits_nothing_beside_a_live_lifecycle` |
| `progress-batched-will-starved` | batched, no rule, a reconnect waiting for its pending Will | `WillDiscoveredWithin` violated | as the PUBLISH: the lifecycle never empties, the read and the reconnect wait for the whole expiry | `a_reconnect_waiting_for_its_will_during_a_mass_expiry_is_answered_before_the_wave_ends` (runtime) |
| `progress-batched-rule-without-will-connect` | the rule as first shipped: route barrier and reserve only | `WillDiscoveredWithin` violated | the same: no deferred packet, no barrier | the same runtime test (fails on that code) |
| `progress-batched-will-barrier-without-prompt` | the barrier for the waiting CONNECT, the read asked by the poll only | `WillDiscoveredWithin` violated | the lifecycle empties after an answer and the next pass refills it (an idle lifecycle admits anything) before the poll comes | the same runtime test (fails without `Owner::set_will_read_first` and the ask) |
| `progress-batched-will-prompt-without-barrier` | the prompt read without the barrier | `WillDiscoveredWithin` violated | the lifecycle never empties | the same runtime test (fails without `Runtime::will_connect_waits` in the barrier) |
| `progress-batched-rule` | the shipped rule (`BarrierOnRoute`, `BarrierOnWillConnect`, `PromptWillRead`, reserve 1), open, PUBLISH, an owed Will read and no reconnect, `Bound = 1` | pass, with every safety invariant | | the tests above |
| `progress-batched-rule-will-connect` | the shipped rule, open, PUBLISH, owed Will read and a reconnect waiting for it, `Bound = 2` | pass, with every safety invariant | | the tests above |

With a reconnect waiting for its Will before the first pass, the barrier
holds the unrelated open for one drain: it is served within 2 group
commits, not 1 (`progress-batched-rule` with the reconnect fails
`OpenServedWithin` at `Bound = 1`). That is the cost of the rule; the open
is not starved.

Explored and not kept: a barrier raised by a waiting open instead of the
reserve admits the open only after a drain and one more group (3 group
commits, over `Bound` even at 2); a budget of one expiry per pass serves
the open but not the PUBLISH.

### The rule and its cost

Barrier and reserve only add conditions to an admission, so every safety
configuration covers them. In the product: `OPEN_RESERVE = 4` of the 16
places; expiries, detachments, closes and Will ends take at most 12 per
group, so 4 095 simultaneous expiries need 342 group commits instead of
256 (one per expiry in the released design). The barrier costs one drain
per wave of held route admissions: while one waits the lifecycle forms no
group beside a live one, which is the released behaviour, never worse.

The sidecar lists the same tests under `counterexample_tests` and `replays`;
the core tests are in `crates/mqttiumd-core/src/owner/sessions/lifecycle_batch.rs`,
the runtime tests in `crates/mqttiumd/src/runtime_tests/lifecycle_batch.rs`.

## What the reduction does not cover

- Sessions and connections are identified by their client: two sessions
  of one client, a connection reused by another client, and the
  transportless expiry's placeholder connection are not modelled. The code
  must compare connections of transport-bearing flights only.
- The poll that asks for an owed Will read (at most every 100 ms) is
  modelled as possible at any time on an empty lifecycle (`WillPoll`); the
  model gives no released baseline for the Will read.
- Will publication, the retried Will check of the waiting CONNECT and its
  open are not modelled: the reconnect counts as answered once the read
  starts. The runtime test checks the reconnect's CONNACK end to end.
- One held PUBLISH
  (progress) and one subscription change (safety) stand for the route
  admissions that wait while a lifecycle flight is live; the PUBLISH is
  assumed to wait for the lifecycle only.
- The resolution room, the prompt resolutions of opens (ADR 0071) and the
  persist room are not modelled; a resolution is always admitted.
- A route-mutating operation always advances the revision (the store does
  so only when routes are removed): the most demanding case for the merge.
- Bounds: 3 clients, 2 concurrent flights, fenced bound 1 for safety; the
  product runs 4096 sessions, 16 flights and 16 fenced ends.
- Progress has no faults and one unrelated open; the runtime pass is
  abstracted to "expiries first, up to a budget, then the open".

## Parked opens (`MParkedOpen`)

`MParkedOpen.tla` asks how long an open waits once it is parked behind an
operation of its own session. Typical case: a client loses its transport,
reconnects, and its open collides with its own detachment, so the open is
handed back and parked aside. The question is how many admission rounds
pass before the open is admitted, under the present runtime and under the
rule approved on 13 December 2026 for record 0069 section 3 (implemented
in the runtime since: the record states its guarantees under "Opens set
aside", and how it is done; the model's comments marked "amended rule,
not implemented" date from before). It has its own sidecar, `MParkedOpen.json`,
with status `specification`. `MLifecycleBatch` and its configurations are
unchanged.

### What is modelled

- The admission predicate of `Owner::lifecycle_joins`, as in
  `MLifecycleBatch`:
  - an idle lifecycle admits anything, except while the read of the Will
    inventory for a waiting CONNECT could start
    (`Owner::set_will_read_first`);
  - a live lifecycle admits no exclusive operation and nothing beside one;
  - it admits nothing past `MaxConcurrent` places and nothing while a
    barrier is raised;
  - operations other than opens take at most
    `MaxConcurrent - OpenReserve` places.

  The barriers are the external ones (`Runtime::route_admission_deferred`,
  `Runtime::will_connect_waits`) and, under the amended rule, the drain
  barrier for a waiter that needs an empty lifecycle.
- A drain (`Runtime::drain_inputs`) is three actions. `ApplyAnswers`
  applies the store answers, which wait in the control lane and are taken
  first. `ObserveRelease` covers the release check (`Ordered::release_aside`)
  and the retry of the deferred PUBLISH. `Select` offers the inputs in lane
  order (`Runtime::pop_selected_input`). The three steps run in the
  runtime's order:
  - present: release at the top of the drain, before the answers, so a
    parked open sees the answer it waited for only at the next drain; the
    deferred packets are retried before the answers; then the closing
    lane, the expiry lane, and the ordinary inputs, where a released open
    sits behind the opens queued meanwhile and is parked again when
    refused;
  - amended rule: answers, then the release re-check and the deferred
    retry, then parked opens before ends.
- The subject `s` is an open parked behind its own detachment, which is
  either in flight or still queued among the closes. It may need an empty
  lifecycle (`SNeedsEmpty`): an exclusive open, or a fresh open at session
  capacity, which the model treats as exclusive. An optional second
  waiter `w` is older or younger and has its own prerequisite.
- Competitors:
  - anonymous: due expiries, closes queued before the detachment, younger
    closes (replenished up to a cap), fresh opens (with a budget, or
    without end), younger exclusive parked opens (replenished), a steady
    publisher;
  - another client's CONNECT waiting for its pending Will. The start of
    the Will read and that CONNECT's answer (`WillConnectClears`) are two
    actions;
  - one tracked due expiry `x`.
- The store (`GroupCommit`) commits any set of the live flights. That is a
  superset of the lane prefixes the writer takes. Weak fairness is stated
  for `CommitAll`, an instance of `GroupCommit` that takes every live
  flight.
- `DisconnectWaiter` closes the second waiter's transport.
- Counters, each capped at its bound plus one:
  - `rounds`: cohorts admitted without the subject after the answer of its
    prerequisite was applied (one round = one group of the deterministic
    test). A drain that only waits for live flights to empty is not a
    round;
  - `ends_waited`: parked-open admissions while an eligible end waits;
  - `pre_waits`: end cohorts admitted while the subject's queued
    prerequisite waits.

The rule's toggles, one sentence of the text each: `ReleaseInDrain`,
`ArrivalOrder`, `ParkedFirst`, `DrainForEmpty`, `EndsTurn`,
`SharedEndOrder`, `BorrowStamp`, `RemoveClosedWaiter`. The module header
gives the meaning of each. The present runtime is every toggle `FALSE`.

### Assumptions and limits

- 3 places, 1 reserved for opens: ends take 2, against 12 of 16 in the
  product. Expiry waves of 4 or 5 are enough to exceed one round.
- No faults: no member fails alone, no group rolls back, no answer is lost.
  Record 0069 states no bound under failing store outcomes.
- A subscription change and a pending Will of the subject's own session
  are not modelled. Record 0069 states no bound under them either.
- Present lanes are simplified. Offers in a lane stop at the first refusal,
  and the closing lane does not rotate refused closes to its back
  (`Lane::refuse_back`). The ordinary inputs are modelled for the subject
  only, and refused fresh opens keep their place. A second waiter and the
  younger exclusive opens are used under the amended rule only.
- One rule detail is left open. An ends turn owed when no eligible end
  remains would keep the drain barrier down until an end is admitted. The
  model cannot reach that state, because ends leave a queue only by being
  admitted. In the runtime an expiry can be cancelled.
- Not modelled: "no younger same-client operation starts a conflicting
  flight", and the four open places during an ends turn when a compatible
  waiter is younger than an exclusive one. The offers stop at the first
  waiter that needs an empty lifecycle.
- The present-behaviour configurations are not replays of the runtime. Their
  traces were compared by hand with the measured sequences of the
  deterministic test of parked-open fairness
  (`runtime_tests/parked_open_fairness.rs`, before the runtime's successor
  gate and the rule). See the table. On the runtime with that gate, a
  successor of its own finite detachment or end never parks behind that
  flight (it waits as a pending CONNECT); the tests now measure an
  exclusive open during a wave, a resume under a deferred PUBLISH or a
  pending Will, arrivals and a detachment from Never to Never, before and
  after the rule.

### Configurations

Bounded configurations check `TypeOK` and the invariants named below;
liveness configurations use `SpecFair` (weak fairness of `ApplyAnswers`,
`ObserveRelease`, `Select` and `CommitAll`; none for arrivals, a candidate
or a disconnection). Distinct states are from `run_tlc.py`; times are the
wall-clock time of one TLC run, one worker, on the shared development
machine. For the liveness runs this includes time suspended behind
exclusive runs, so it is an upper bound.

| Configuration | Setting | Expected and observed | Distinct states | Time |
| - | - | - | - | - |
| `present-exclusive-behind-expiries` | present; exclusive subject behind its in-flight detachment, 1 expiry beside it, 5 queued | violation `ParkedOpenRoundsWithin` (bound 1) | 68 | 3 s |
| `present-resume-steady-publications` | present; resume, 1 beside, 4 queued, steady publisher | violation `ParkedOpenRoundsWithin` (1) | 205 | 3 s |
| `present-resume-pending-will` | present; resume, 1 beside, 4 queued, another client's CONNECT waiting for its Will | violation `ParkedOpenRoundsWithin` (1) | 52 | 2 s |
| `present-resume-arrivals` | present; resume behind its detachment alone, 3 fresh opens per arrival, 9 in all | violation `ParkedOpenRoundsWithin` (1) | 207 | 3 s |
| `mut-one-sided-priority` | amended rule without `EndsTurn`; younger exclusive opens replenished, 2 expiries queued | violation `EndsServedWithin` (1) | 119 | 3 s |
| `rule-exclusive-behind-expiries` | amended rule; the first sequence | pass, `ParkedOpenRoundsWithin` at bound 0, `EndsServedWithin` (1) | 275 | 3 s |
| `rule-resume-steady-publications` | amended rule; the second | pass, bound 0 | 661 | 3 s |
| `rule-resume-pending-will` | amended rule; the pending Will | pass, bound 0 | 236 | 2 s |
| `rule-resume-arrivals` | amended rule; fresh opens without end | pass, bound 0 | 744 | 2 s |
| `mut-no-drain-barrier` | amended rule without `DrainForEmpty`; the first sequence | violation `ParkedOpenRoundsWithin` (0) | 23 | 3 s |
| `mut-no-release-in-drain` | amended rule without `ReleaseInDrain`; fresh opens without end | violation `ParkedOpenRoundsWithin` (0) | 24 | 4 s |
| `rule-two-waiters-older` | amended rule; an older eligible exclusive waiter that may disconnect, the exclusive subject behind its detachment, 3 expiries | pass, `ParkedOpenRoundsWithin` at bound 2 (bound 1 is violated: 2 is tight), `EndsServedWithin` (1) | 206 | 2 s |
| `rule-two-waiters-younger` | the same, the second waiter younger | pass, bound 2, `EndsServedWithin` (1) | 208 | 2 s |
| `rule-prerequisite-borrowed-stamp` | amended rule; the exclusive subject behind its queued detachment, the tracked expiry and 2 older closes queued | pass, `PrerequisiteServedWithin` (0): the detachment is in the first end cohort | 292 | 3 s |
| `mut-prerequisite-own-stamp` | the same without `BorrowStamp` | violation `PrerequisiteServedWithin` (0) | 6 | 2 s |
| `rule-liveness` | amended rule; an older exclusive parked reconnect behind its queued detachment, the tracked due expiry, 1 older close, younger exclusive opens (up to 1 queued) and younger closes (up to 2) replenished without end | pass, `EventualService` under `SpecFair` | 710 | 466 s |
| `rule-liveness-own-stamp` | the same without `BorrowStamp` | pass, `EventualService` | 812 | 568 s |
| `mut-liveness-no-ends-turn` | the same without `EndsTurn` | liveness counterexample: younger exclusive opens take every empty lifecycle in turn; the detachment and the expiry are never admitted | 670 | 578 s |
| `mut-liveness-lane-order` | the same with the closing lane before the expiry lane | liveness counterexample: replenished closes fill every ends turn; the expiry is never admitted | 960 | 482 s |

The four sequences against the measured test:

| Configuration | Model trace | Measured sequence | Same sequence |
| - | - | - | - |
| `present-exclusive-behind-expiries` | the drain that applies the detachment's answer admits expiries beside the remaining one; the next drain releases the open, expiries refill the lifecycle again, and the open, which joins only an empty lifecycle, is parked again | each group refills with expiries (11 beside the detachment, then 12) before the open is tried: `ceil((K - 11) / 12)` groups, `[0, 0, 1, 5]` for K in `[1, 4, 16, 64]` | yes |
| `present-resume-steady-publications` | a PUBLISH meets the live lifecycle and is deferred; at the next drain the lifecycle empties, the empty lifecycle admits one expiry first under the barrier, and the open is refused and parked | each deferred PUBLISH raises the drain barrier and the empty lifecycle admits only the first operation offered, an expiry: `[0, 0, 2, 7]` | yes |
| `present-resume-pending-will` | the Will read starts on the empty lifecycle, then one expiry joins under the barrier the waiting CONNECT keeps raised until its answer, and the open is refused | not measured: no test | no test to compare |
| `present-resume-arrivals` | the drain that applies the answer admits the arrivals queued before it, and the open is not yet released; at the next drain the open goes behind the newly arrived opens, they fill the lifecycle, and the open is parked again | the open is released to the back of the ordinary inputs at the next drain, behind the opens that arrived meanwhile: `ceil(K / 16)` groups, `[1, 1, 1, 4]` | yes |

### Each sentence of the amended text

| Sentence of record 0069 section 3 as amended | Configurations |
| - | - |
| An open refused for capacity parks by its `CONNECT`'s global stamp | `Order` (CONNECT order of the waiters): `rule-two-waiters-older`, `rule-two-waiters-younger`; `ArrivalOrder` is on in every passing configuration but is not removed alone (under `ParkedFirst` the position among fresh opens no longer matters) |
| releases re-check in the same drain after lifecycle answers | `rule-resume-arrivals` passes, `mut-no-release-in-drain` violates |
| a closed transport's waiter is removed at once | `RemoveClosedWaiter` with `DisconnectWaiter` in both two-waiter configurations (pass); the variant without removal is modelled and not checked |
| a waiter is eligible with no live flight, fenced end, or queued close/detachment of its session ahead of it; ineligible waiters hold no place, block no younger waiter, and raise no barrier | `rule-liveness` (the reconnect waiting for its queued detachment lets younger exclusive opens pass and raises no barrier); fenced ends not modelled |
| no younger same-client op starts a conflicting flight | not modelled |
| after lifecycle answers, deferred route retries, and any startable Will read for a waiting `CONNECT`, eligible parked opens run in `CONNECT` order before ends and fresh opens, admitting compatible ones up to the first needing an empty lifecycle | `rule-resume-steady-publications`, `rule-resume-pending-will`, `rule-resume-arrivals`, the two-waiter configurations; `present-*` without it |
| while the oldest eligible waiter needs an empty lifecycle and no ends turn is owed, the drain barrier holds until empty (dropping on close) | `rule-exclusive-behind-expiries` passes, `mut-no-drain-barrier` violates; dropping on close: `rule-two-waiters-older` (the older exclusive waiter may disconnect while it holds the barrier) |
| an actual parked-open admission before eligible ends owes ends the next cohort, cleared on actual end admission | `EndsServedWithin` at 1 in every passing bounded configuration; `mut-one-sided-priority`, `mut-liveness-no-ends-turn` |
| up to 12, or 1 under an external barrier | as places (2, or 1 under the barrier) in the same configurations |
| the 4 open places apply only with no external barrier and no older empty-lifecycle waiter bypassed | partly: after an ends turn, compatible waiters are offered only up to the first one needing an empty lifecycle; not checked separately |
| closes and expiries share one arrival-stamp order | `rule-liveness` passes, `mut-liveness-lane-order` violates |
| a queued prerequisite borrowing its oldest waiting `CONNECT`'s stamp (causal order preserved; dropped on cancellation) | `rule-prerequisite-borrowed-stamp` passes, `mut-prerequisite-own-stamp` violates; for eventual progress it is not needed: `rule-liveness-own-stamp` passes (every replenished close is younger than the detachment, so only finitely many ends overtake it); cancellation not modelled |
| a round is a finite cohort drained with no replenishment ahead of its waiter | the counter `rounds` |
| an oldest eligible waiter takes 0 rounds if its predecessor's round empties the lifecycle, plus at most 1 residual drain and 1 owed ends round | the four `rule-*` sequences at bound 0 (a residual drain admits nothing and is not counted); an ends round owed when the subject becomes eligible: the two-waiter configurations only |
| older empty-lifecycle waiters add both | `rule-two-waiters-older`: 2 rounds (the older waiter's cohort and its owed ends round), bound 1 violated |
| compatible runs batch | not checked separately |
| no round or wall-clock bound holds under unresolved/failing store outcomes, unavailable prerequisites or capacity, or an active `SUBSCRIBE`, `UNSUBSCRIBE`, or pending Will | outside the model: no faults, no subscription change, no Will of the subject's own session |

## Running

From `mqttiumd/`:

```bash
python models/check_models.py
python ../tools/formal/run_tlc.py --models-dir models/lifecycle-batch
```

## Correspondence

| Model action | Code | Replay |
| - | - | - |
| `Submit` | `Owner::plan_session_open`, `Owner::plan_session_detach`, `Owner::plan_session_end`, `Owner::plan_session_will_end`, `Owner::plan_session_expire` | see the sidecar's `replays` |
| `BecomeDue` | a detached session's expiry deadline passes (`Runtime::expire_sessions`) | see the sidecar's `replays` |
| `TransportClose` | `Owner::plan_session_transport_closed` on an open in flight | see the sidecar's `replays` |
| `GroupCommit` | the writer's group of consecutive lifecycle `Persist`s, `SqliteStore::apply_group` with a savepoint per member | see the sidecar's `replays` |
| `TimeoutAndResolve` | `Owner::plan_session_deadline` emitting `ResolveAndFence` | see the sidecar's `replays` |
| `Resolve` | the store's `resolve_and_fence`, applied by `Owner::plan_session_result` | see the sidecar's `replays` |
| `ApplyResult` | `Owner::plan_session_result`, `Owner::apply_session` (route revision, close follow-up, fenced end) | see the sidecar's `replays` |
| `Reissue` | `Owner::plan_session_deadline` of a fenced end | see the sidecar's `replays` |
| `SubscribeStart` | a SUBSCRIBE admitted with no lifecycle flight live | see the sidecar's `replays` |
| `SubscribeEnd` | its route change committed | see the sidecar's `replays` |
| `Done` | quiescence | see the sidecar's `replays` |
| `Pass` | `Runtime::pop_selected_input`: expiries before session opens | see the sidecar's `replays` |
| `PublicationArrives` | a PUBLISH tried with the lifecycle live: held, deferred (`Runtime::retain_deferred`) | see the sidecar's `replays` |
| `WillOwed` | an end stores a pending Will: `Owner::will_discovery_owed` | see the sidecar's `replays` |
| `ReconnectArrives` | a CONNECT whose Will check answers pending waits in the runtime's `will_connects` (`Runtime::will_connect_waits`) | see the sidecar's `replays` |
| `WillPoll` | `Runtime::discover_work_at` queues the read when `Owner::will_discovery_startable` | see the sidecar's `replays` |
| `ProgressApply` | `Owner::apply_session`, then the deferred packets retried first, and, when a CONNECT waits for its Will, the read started before any operation joins the emptied lifecycle (`Owner::set_will_read_first`, `Runtime::ask_will_read_for_connect`) | see the sidecar's `replays` |
| `ProgressDone` | quiescence | see the sidecar's `replays` |
| `ApplyAnswers` (MParkedOpen) | the store answers of the control lane applied first in `Runtime::drain_inputs` (`Runtime::retain_answer`, `Owner::apply_session`) | not replayed: specification |
| `ObserveRelease` (MParkedOpen) | `Ordered::release_aside` with `park_released` at the top of a drain (present), the release re-check after the answers (amended rule), and the deferred PUBLISH retried (`Runtime::retain_deferred`) | not replayed: specification |
| `Select` (MParkedOpen) | `Runtime::pop_selected_input`: the closing lane, the expiry lane, the ordinary inputs (present); parked opens in CONNECT order, the ends turn, ends in one arrival order, fresh opens (amended rule); each offer judged by `Owner::lifecycle_joins` | not replayed: specification |
| `GroupCommit`, `CommitAll` (MParkedOpen) | the writer's group (`SqliteStore::apply_group`), any set of the live flights; `CommitAll` is the instance weak fairness is stated for | not replayed: specification |
| `OpensArrive` (MParkedOpen) | CONNECTs of other clients read, their opens queued among the ordinary inputs (`Runtime::connect`) | not replayed: specification |
| `CloseArrives` (MParkedOpen) | a close queued in `Runtime::closing_inputs` | not replayed: specification |
| `ExclusiveArrives` (MParkedOpen) | a younger exclusive open parked, eligible | not replayed: specification |
| `PublicationArrives` (MParkedOpen) | a PUBLISH meeting a live lifecycle, deferred (`Runtime::route_admission_deferred`) | not replayed: specification |
| `WillConnectClears` (MParkedOpen) | the waiting CONNECT's Will published and its check answered: `Runtime::will_connect_waits` false again | not replayed: specification |
| `DisconnectWaiter` (MParkedOpen) | `Runtime::close` of a waiter's transport: its open discarded when offered (present), removed at once (amended rule) | not replayed: specification |
