# Lifecycle operations of disjoint entities in one store group

`MLifecycleBatch` extends `../session-open-batch/MSessionOpenBatch.tla` from
concurrent opens to every session lifecycle operation: opens (fresh,
non-destructive resume, expiry on disconnect without a Will), detachments,
closes, Will ends and expiries. It is the model of stage 1 of the lifecycle
head-of-line design, which amends decision records 0069 (concurrent flights
extended from batch-safe opens to operations of disjoint entities) and 0030
(per-session serialisation in place of a singleton flight).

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
- while an owed read of the Will inventory is overdue (only a live
  lifecycle has held it since the discovery's 100 ms throttle passed), the
  drain barrier is raised and the read is asked for as soon as an answer
  empties the lifecycle, with no CONNECT waiting for the Will
  (`BarrierOnWillOverdue`);
- operations other than opens take at most `MaxConcurrent - OpenReserve`
  places (`OpenReserve`, the places reserved for opens).

The barrier is not raised for every owed read of the Will inventory: one
is owed from start-up until the first read, and the barrier would then hold
every open alone (tried, and dropped: it also changed the schedules of the
deterministic replays). It is raised for an owed read only once overdue: a
live lifecycle has held it since the discovery's throttle (100 ms after
the last read was asked) passed. Before that the poll asks for it on an
idle lifecycle, as at start-up; overdue, the lifecycle drains, the read is
asked at the answer that empties it, and no operation joins the idle
lifecycle until the read starts (`Owner::will_read_waits_first`); its page,
which the business lane brings, is never waited for. The
overdue read asked restarts the throttle: at most one drain per 100 ms
while a read is owed, none once no read is owed. Without it a Will that no
reconnecting CONNECT waits for could wait for as long as overlapping
operations of unrelated clients keep the lifecycle live.

### Rule constants and the code that implements them

| Constant | Code | Shipped |
| - | - | - |
| `BarrierOnRoute` | `Runtime::route_admission_deferred`, passed to `Owner::set_lifecycle_barrier` before each lifecycle step | yes |
| `BarrierOnWillConnect` | `Runtime::will_connect_waits` (a CONNECT in `will_connects` whose Will check answered pending), passed to `Owner::set_lifecycle_barrier` with the above | yes |
| `PromptWillRead` | `Owner::set_will_read_first` (set with the barrier): no operation joins the idle lifecycle while the owed read could start (`Owner::will_read_waits_first`); `Runtime::ask_will_read_for_connect` asks for it after the answer that emptied the lifecycle | yes |
| `BarrierOnWillOverdue` | `Runtime::will_discovery_overdue` (`Owner::will_discovery_ready_ignoring_lifecycle` and the throttle passed since `last_will_scan`), in `Runtime::will_waits_empty` with `Runtime::will_connect_waits`: the barrier, the read first, and the ask after the answer that emptied the lifecycle, which restarts the throttle; `Runtime::will_discovery_due` wakes the coordinator when the read becomes overdue | yes |
| `OpenReserve` | `LIFECYCLE_OPEN_RESERVE` (4 of 16) in `Owner::lifecycle_joins`, and in the set the runtime's lifecycle choice forms (`LifecycleQueue::decide`) | yes |
| `ExpiryPerPass` | none since the lifecycle choice: no budget of expiries is offered per pass. `SESSION_EXPIRY_PER_TURN` (16) now bounds only how many due expiries `Runtime::expire_sessions` queues per pass; they are admitted by the choice (below) | no |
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
| `WillDiscoveredWithin` | (SpecProgress) a CONNECT waiting for its own pending Will during an expiry wave sees the read of the Will inventory start within `PubBound` group commits (the group commits are counted only while it waits), and so does an owed read once overdue, with no CONNECT waiting (counted from `WillOverdue`) |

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
| `progress-batched-will-overdue-starved` | the rule before the overdue read (`BarrierOnRoute`, `BarrierOnWillConnect`, `PromptWillRead`, reserve 1), an owed Will read and no reconnect, no open, no PUBLISH | `WillDiscoveredWithin` violated | the read becomes overdue; the lifecycle is refilled after each answer before it empties, and the read waits for the whole wave | `an_overdue_will_read_drains_a_lifecycle_kept_live_by_unrelated_opens` (runtime; its plant `an_owed_will_read_never_overdue_waits_for_the_stream_of_opens` keeps the starvation), `an_owed_will_read_starts_while_unrelated_opens_overlap` (core) |
| `progress-batched-will-overdue` | the same with `BarrierOnWillOverdue` | pass, with every safety invariant | | the same tests |
| `progress-batched-rule` | the shipped rule (`BarrierOnRoute`, `BarrierOnWillConnect`, `PromptWillRead`, `BarrierOnWillOverdue`, reserve 1), open, PUBLISH, an owed Will read and no reconnect, `Bound = 2` | pass, with every safety invariant | | the tests above |
| `progress-batched-rule-will-connect` | the shipped rule, open, PUBLISH, owed Will read and a reconnect waiting for it, `Bound = 2` | pass, with every safety invariant | | the tests above |

With a reconnect waiting for its Will before the first pass, the barrier
holds the unrelated open for one drain: it is served within 2 group
commits, not 1 (`progress-batched-rule` with the reconnect fails
`OpenServedWithin` at `Bound = 1`). So does an owed read once overdue,
with no reconnect: `progress-batched-rule` holds at `Bound = 2` and fails
at `Bound = 1` since `BarrierOnWillOverdue` (it held at 1 before). That is
the cost of the rule; the open is not starved.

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
The overdue Will read costs at most one drain and one read of the Will
inventory per 100 ms while a read is owed and a live lifecycle holds it,
and nothing while none is owed.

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
- The read is atomic: the model's `WillDiscoveredWithin` bounds the start
  of the read, not its page. A page that arrives while a route-changing
  operation (a close, an expiry or a destructive open of a session that
  holds routes: `Owner::lifecycle_removes_routes`) or a subscription
  change is uncommitted is read again rather than submitted
  (`Owner::plan_will_page`; core test
  `a_will_page_behind_an_uncommitted_route_change_is_read_again`). Under a
  stream of route-changing operations that join each read while it runs,
  the page is read again at every read, without bound
  (`a_will_page_is_asked_again_while_a_route_change_joins_every_read`):
  the Will's publication is bounded only while no route change joins the
  read's round trip. The throttle is not timed: an owed read may become
  overdue at any moment (`WillOverdue`).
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
  abstracted to "expiries first, up to a budget, then the open", which is
  no longer how the runtime selects (next section).

## What the model covers since the lifecycle choice

The runtime no longer offers queued expiries ahead of session opens. Every
waiting lifecycle operation (session opens; close, Will-end and detach
intents; due expiries) waits in one queue
(`crates/mqttiumd/src/runtime/lifecycle_queue/waiting.rs`), and one
planning function forms each admitted set
(`crates/mqttiumd/src/runtime/lifecycle_queue.rs`, `plan`): a set is formed
when the lifecycle is empty, led alternately by the interactive class
(opens and intents, by arrival) and the background class (expiries, by due
order) while both wait, and nothing joins a live set while the other class
has an eligible operation.

Still covered by this model, unchanged: the owner's admission of an
operation beside the live flights (disjointness, exclusivity, capacity,
the fenced-end bound, route quiescence), the drain barrier, the prompt
Will read and the places reserved for opens, with every safety invariant
and each safety mutant's counterexample; the store's group commit, faults,
resolution and reissue; the route revision merge. The plan only adds
conditions to an admission the owner makes, so the safety configurations
cover it.

No longer described: the `Pass` action and the `ExpiryPerPass` constant.
The progress configurations hold or fail under an adversarial pass
("expiries first, up to a budget, then the open"); they still show what
the barrier, the reserve and the prompt Will read each prevent under that
pass, but say nothing about the plan's own order or its bound on waiting.

Where the selection is now verified:

- the exhaustive small-scope exploration of the pure function in the
  module's tests (`crates/mqttiumd/src/runtime/lifecycle_queue/tests.rs`
  and `lifecycle_queue/detail.rs`): 3 places with 1 kept for opens, 3
  clients, 1 to 2 waiting operations per class, every choice of every
  state, every sequence of events to a bounded depth, and a search for a
  reachable cycle in which an eligible operation waits for ever; `detail.rs`
  adds unsettled closes, parking behind a waiting close, connection
  identity and a room of a few operations;
- the checks of every test build of the runtime: each decision recomputed
  by the pure function from the real queue, the owner's live flights and
  the same external conditions (`LifecycleQueue::check_decision`), the two
  kept bits checked at every step (`Runtime::check_lifecycle_bits`) and
  the queue at the end of every drain (`Runtime::check_lifecycle_idle`);
- the runtime tests `runtime_tests/lifecycle_plan.rs`,
  `runtime_tests/lifecycle_tables.rs` (how long the oldest eligible
  operation waits, as a function of its competitors, checked against the
  plan's claims) and `runtime_tests/lifecycle_wiring.rs`.

The runtime tests that replay the progress counterexamples (the sidecar's
`counterexample_tests`) were kept, with their assertions, when the
selection changed: they now exercise the barrier, the reserve and the
prompt Will read through the plan.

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
| `Pass` | none since the lifecycle choice (see "What the model covers since the lifecycle choice"); the runtime's selection is `Runtime::lifecycle_plan` over `LifecycleQueue::decide`, its set taken first by `Runtime::pop_selected_input` | see the sidecar's `replays` |
| `PublicationArrives` | a PUBLISH tried with the lifecycle live: held, deferred (`Runtime::retain_deferred`) | see the sidecar's `replays` |
| `WillOwed` | an end stores a pending Will: `Owner::will_discovery_owed` | see the sidecar's `replays` |
| `ReconnectArrives` | a CONNECT whose Will check answers pending waits in the runtime's `will_connects` (`Runtime::will_connect_waits`) | see the sidecar's `replays` |
| `WillPoll` | `Runtime::discover_work_at` queues the read when `Owner::will_discovery_startable` | see the sidecar's `replays` |
| `WillOverdue` | the throttle passes while a live lifecycle holds the owed read: `Runtime::will_discovery_overdue` becomes true, at the instant `Runtime::will_discovery_due` wakes the coordinator for | see the sidecar's `replays` |
| `ProgressApply` | `Owner::apply_session`, then the deferred packets retried first, and, when a CONNECT waits for its Will or the read is overdue, the read started before any operation joins the emptied lifecycle (`Owner::set_will_read_first`, `Runtime::ask_will_read_for_connect`) | see the sidecar's `replays` |
| `ProgressDone` | quiescence | see the sidecar's `replays` |
