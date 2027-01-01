# One order for the deliveries of a session

Every delivery of a session has one order, `(order_rev, publication, idx)`:
`order_rev` is the revision at which the store committed the operation, or,
for a copy of a retained value, the cutoff of its replay stream. The order is
the one a restart reads the rows in, so the first sendings must follow it:
messages sent again after a lost connection or process go in the order of
their first sending (MQTT-4.6.0-1).

One kind of row is in the owner's memory before the store committed it: a
publication admitted together with its claim (an inline claim). The owner has
to order it before it can know its revision. `MDeliveryOrder` looks for a way
to break the order from there. It is a specification model.

## The rule

- **Place.** An inline claim takes its place when it is planned: the greatest
  `order_rev` the session holds in memory, with its own publication. It keeps
  that place while it is in memory. Its exact revision is needed only by a
  restart, which reads it from the store.
- **Any known commit is sent from memory**, whether the answer of the commit
  or a receipt says so. The receipt carries no revision, and none is needed.
- **While its outcome is unknown the claim holds the rows after it**, and no
  other inline claim is planned for the session.

The place is right because of what surrounds the claim, and only because of
it:

1. a claim is planned only when the owner holds every committed row of the
   session and nothing planned earlier can still commit one: no publication
   stored for the session, no Will, no SUBSCRIBE or replay page, no copy still
   to send. A connection that its client leaves is not told of what is stored
   since, which is for the next one: it claims nothing;
2. nothing planned later commits before it: publications, Wills, SUBSCRIBEs
   and replay pages have one lane, first in, first out.

So every row in memory when the claim is planned has a smaller revision, and
every row loaded later a greater one. `OneOrder` checks it for each pair.

The place can be lower than the key the store reads the row by, and a page may
end on the exact key of another claim. So nothing is concluded from the place of
a row that ends while a page is read: the owner notes it
(`Connections::ended`), and the page leaves it out. `MWorkCursorFrontier`, in
[`../scan-frontier`](../scan-frontier/README.md), checks it
(`repaired-inline-claims`), and fails if the page leaves nothing out
(`mut-the-page-leaves-nothing-out`).

## Rows without their bytes

A row can stay in memory without its topic and payload, which the store still
has: every row a restart recovers, and, while a session has no connection,
some of its rows, whose bytes made room for the page of another session
(`Evict`). The page that brings the bytes back gives the row its bytes and
nothing else: the row keeps the key it has. The page does carry the exact
revision, and taking it would break the order: of two claims with one place,
the first, its bytes evicted, would take its revision and go behind the second,
which kept its bytes and its place (`mut-page-rewrites-key`,
`reach-evicted-claim`). Only a row new in memory takes its key from the page. A
row without its bytes still holds the rows after it.

## Why a resolved claim is not read again

The other rule compares the claim by publication until its answer, takes the
revision that the answer carries, and, when a receipt answered, gives up the
row's bytes, puts it before every other row and reads it again. The order
holds (`comparison-*`), but a delivery can wait for ever:

- the row keeps its place of the connection's window, as do the claims that
  wait for it. A read starts only while the window has room, so a full
  pipeline of claims, at any Receive Maximum, waits for a read that never
  starts (`mut-claim-read-again`);
- with that place given back, and the row compared by publication until it is
  read, the page that carries it is refused whole when it does not fit the
  payload cache, whose bytes belong to the rows that wait for it
  (`mut-claim-read-again-by-publication`).

## Configurations

| Configuration | Workload | Expected |
| - | - | - |
| `repaired-claims` | Three publications, claimed or stored, groups of up to three, lost answers, one disconnect | every invariant and no deadlock |
| `repaired-narrow` | Four publications, a window of one, a cache of two rows, lost answers | the same |
| `repaired-will-and-crash` | Two publications and a Will, lost answers, one disconnect, one crash | the same |
| `repaired-replay` | Two publications around a SUBSCRIBE and its replay page, lost answers, one disconnect | the same |
| `repaired-replay-and-crash` | The same with a crash | the same |
| `repaired-two-replays` | A publication anywhere around two SUBSCRIBEs and the replay page of each, one disconnect and one crash | the same |
| `repaired-evicted` | Three publications, lost answers, one disconnect, the bytes of any row evicted while the session is absent | the same |
| `comparison-read-again-with-room`, `comparison-read-again-with-room-and-will` | The other rule, with a window and a cache that never fill | the same |
| `mut-claim-read-again` | The other rule, window of one | deadlock |
| `mut-claim-read-again-by-publication` | The other rule with the place of the window given back, cache of two rows | deadlock |
| `mut-sends-past-unknown-claim` | A claim whose outcome is unknown holds nothing | `ResentInOriginalOrder` violated |
| `mut-will-overtakes-claim` | A Will has a lane of its own, which overtakes the ordinary one | `ResentInOriginalOrder` violated |
| `mut-claim-under-pending-will` | A claim is planned while a Will is pending | `ResentInOriginalOrder` violated |
| `mut-claim-behind-open-publication` | A claim is planned while a publication stored for the session is not answered | `ResentInOriginalOrder` violated |
| `mut-claim-during-replay` | A claim is planned while a replay stream is active | `WireFollowsCommits` violated |
| `mut-claim-on-a-connection-that-leaves` | A claim is planned on a connection that its client leaves, which is not told of the message stored before it | `WireFollowsCommits` violated |
| `mut-page-rewrites-key` | A page gives its key to a row that is in memory without its bytes | `ResentInOriginalOrder` violated |
| `mut-order-by-publication` | The rows go by publication alone: the copy of a retained value, whose publication is the greater, follows a message committed after its SUBSCRIBE | `WireFollowsCommits` violated |
| `mut-frontier-of-the-last-replay` | With two replays the store shows the rows up to the cutoff of the last one: a message committed between the two goes before a copy of the first | `WireFollowsCommits` violated |
| `reach-late-resolution` | An unknown claim, committed, while a later row is loaded and waits for it | reached |
| `reach-unknown-will` | A Will and the claim before it, of one commit, whose answers are both lost | reached |
| `reach-recovered-claim` | An inline claim recovered after a crash is sent again | reached |
| `reach-evicted-claim` | Two claims sent, the bytes of the first evicted, those of the second kept, when the page that carries the first arrives | reached |

A state from which nothing more can happen, other than everything delivered,
is a deadlock: the model needs no fairness to find a delivery that waits for
ever.

## Bounds

At most six identities: publications, Will, SUBSCRIBE and replay page. One
session, one retained value, one or two streams of one page each, one disconnect
and one crash. The deliveries belong to the owner itself. Expiry, QoS 2 second halves and the scan
cursors are outside.

The payload cache of `repaired-evicted` holds every row. With room for two
rows of three it deadlocks: the first row lost its bytes, a later one kept them
and waits for it, and the page that carries the first, refused whole with the
row beside it, never fits. No rule here prevents it; a page of one row always
fits, and the wait ends.

## Running

From `mqttiumd/`:

```bash
python models/check_models.py
python ../tools/formal/run_tlc.py --models-dir models/delivery-order
```

## Correspondence

The tests of the core are in `mqttiumd-core/src/owner/pubsub/tests/order.rs`
unless said. The rule that reads a resolved claim again has none: it is not
the rule of the product.

| Model action | Code | Replay |
| - | - | - |
| `PlanClaim` | `Owner::plan_inline_claim_target` (the conditions), `Owner::apply_inline_claim_insert` (the row, its place, its place of the window) | `a_claim_goes_after_every_row_held` |
| `PlanLive` | An admission stored for the session (`Owner::plan_admission`, `non_inline_by_session`) | `no_claim_behind_a_stored_publication` |
| `PlanWill` | `Owner::plan_will_page`, for the receivers that the Will has no claim for: no inline claim for them while its admission is pending (`Owner::non_inline_by_session`). For the others it is `PlanClaim` | `a_pending_will_refuses_claims_of_its_receivers_only` |
| `PlanSubscribe` | A SUBSCRIBE whose retained values spill to a replay stream; one change of the subscriptions of a client at a time | `the_replays_follow_the_subscriptions` (`pubsub/tests/replays.rs`) |
| `PlanPage` | The replay page of the active stream of the lowest cutoff, one in flight | `no_claim_before_the_last_copy_is_sent`, `a_replay_is_served_after_the_ones_before_it` (`pubsub/tests/replays.rs`) |
| `CommitGroup` | The writer commits consecutive commands of the ordinary lane in one transaction, one revision each | `varied_groups_equal_their_sequential_application` (the log store, against the reference store, `tests/engine/group.rs`) |
| `CommitWill` | Only the defect `will-overtakes-claim` has it: a Will takes its place in the box and in the ordinary lane (`Owner::dispatch`, `Sink::try_submit`), and `CommitGroup` commits it | `a_will_keeps_its_place_in_the_box`; in the runtime, `a_will_goes_behind_the_publications_before_it` |
| `Answer` | `Owner::plan_inline_claim_result`, `Deliveries::commit_inline_emitted`; a lost answer makes the outcome unknown (`CommandPhase::Indeterminate`) | `inline_claim_commits_emits_rejects_and_handles_toolarge_and_retire` (`pubsub/tests.rs`): the second commit is known before the first, and waits |
| `Resolve` | `Effect::ResolveAndFence` answered from the receipt, or fenced | `a_claim_of_unknown_outcome_holds_the_claim_after_it` |
| `AnswerWill` | Only the same defect has it: `Answer` takes the answer of a Will (`Owner::stored_targets_committed`) | `a_committed_will_marks_only_its_targets` (`will.rs`) |
| `BeginRead` | `Owner::plan_work`: a scan is owed and the window has room | `a_claim_without_answer_holds_the_rows_after_it` |
| `ServeRead` | The store answers `Effect::LoadWork` in commit order, up to the frontier: the lowest cutoff of the active streams | `a_session_is_served_in_the_order_of_the_commits` and, for the frontier, `a_large_replay_comes_in_pages` (the contract of every store) |
| `ApplyPage` | `Owner::plan_work_page`: a page that does not fit the payload cache waits whole; a row in memory keeps its key | `a_page_in_commit_order_with_falling_ids_is_accepted`, `a_page_that_brings_bytes_back_keeps_the_key` |
| `Send` | `Owner::plan_delivery_emit`, `Deliveries::next_send` | `rows_are_resent_in_commit_order` |
| `Acknowledge` | The PUBACK of a sent row, its place of the window and its bytes released | `inline_preclaim_burst_respects_receive_maximum_and_emits_fifo` (`pubsub/tests.rs`) |
| `Leave` | `Owner::connection_leaves`; the scan of what is stored from then on is owed to the next connection (`Owner::settled_connection`) | `a_connection_that_its_client_leaves_claims_no_later_message` |
| `Disconnect` | `Deliveries::close_generation`; a claim without its answer stays | `product_pubsub_late_claim_result_does_not_overtake_earlier_replay_after_takeover` (`owner/tests.rs`) |
| `Reconnect` | The new connection starts with a scan | `the_discovery_owed_to_a_connected_session_survives_its_disconnection` |
| `Evict` | `Deliveries::evict_session`: the bytes of a stored row of a session without connection, while no command of the row is in flight | `a_page_that_brings_bytes_back_keeps_the_key` |
| `Crash` | Recovery adds every stored row with its `order_rev`, without its bytes (`Owner::add_outbound_fact`) | `rows_are_resent_in_commit_order` |
| `Done` | Everything delivered | every configuration |
