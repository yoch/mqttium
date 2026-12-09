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
  for the lifecycle, or a read of the Will inventory is owed (the code
  raises it for the deferred packets only, record 0069), nothing joins a live lifecycle: it
  drains (`BarrierOnRoute`, the drain barrier);
- operations other than opens take at most `MaxConcurrent - OpenReserve`
  places (`OpenReserve`, the places reserved for opens).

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
| `WillDiscoveredWithin` | (SpecProgress) the owed read of the Will inventory starts within `PubBound` group commits |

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
| `progress-batched-will-starved` | batched, no rule, Will read owed | `WillDiscoveredWithin` violated | as the PUBLISH: the lifecycle never empties, the read waits for the whole expiry | `lifecycle_batch_drain_barrier_admits_nothing_beside_a_live_lifecycle` (the barrier; no runtime test owes a Will read during a mass expiry) |
| `progress-batched-rule` | barrier and reserve 1, open, PUBLISH and Will read | pass, with every safety invariant | | the tests above |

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
- An owed read of the Will inventory is modelled as asked again right
  after each answer that empties the lifecycle: the released runtime asks
  for it from a poll at most every 100 ms instead, so the model gives no
  released baseline for it, and the batched code asks for it at once.
- Will publication is not modelled. One held PUBLISH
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
| `WillOwed` | `Owner::will_discovery_startable` asked when the inventory owes a read | see the sidecar's `replays` |
| `ProgressApply` | `Owner::apply_session`, then the deferred packets retried first | see the sidecar's `replays` |
| `ProgressDone` | quiescence | see the sidecar's `replays` |
