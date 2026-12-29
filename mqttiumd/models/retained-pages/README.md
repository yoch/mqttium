# Retained messages served in pages (`retained-pages`)

`MRetainedPages` models serving the retained messages of a subscription page by
page without copying them during SUBSCRIBE. Each replay carries its cutoff
revision, its position in the SUBSCRIBE packet, its filter, its granted QoS and
options frozen at SUBSCRIBE, and the last topic served. A value replaced or
cleared while an open cutoff lies in `[birth, end)` is kept once and handed to
the greatest open cutoff in its interval; an expired value swept by expiry is
not kept. Between groups of commands (never inside a command and never during
log replay), reclamation hands values of a closed cutoff to a lower open cutoff
or drops them, and the cap drops the oldest values without moving any cutoff.
Each page frame in the log names both the messages it served and the topic where
it stopped, so recovery copies them directly without walking the topic tree and
matches the live store even when the restarted store holds a superset of old
values.

## Not modelled

- Topic byte sizes, payload content eviction (`contents-on-file`), and access
  policy changes (the frame names only the messages policy allowed).
- More than two topics, more than two open replays on one session, and the
  4-pages-per-group writer cap (the model exercises one page of limit 1 per
  group after another session's publication).
- Live delivery queues and QoS 0 lanes (`retained-order`, `qos0-hold`).

## Correspondence

`MRetainedPages`:

| Model action | In the broker | Replay |
| --- | --- | --- |
| `Set` | A retained publication replaces or sets a topic (`VolatileStore::apply`). | `volatile_replays_in_pages`, `a_replay_and_the_value_it_was_promised_survive_a_reopening` |
| `Clear` | A zero-byte retained publication clears a topic (`VolatileStore::apply`). | `volatile_replays_in_pages`, `a_page_in_a_group_comes_back_as_it_was_served` |
| `Expire` | Expiry sweep removes an expired retained message without keeping it (`VolatileStore::expire_messages`). | `volatile_replays_in_pages` |
| `Subscribe` | SUBSCRIBE opens one replay when its filter matches (`VolatileStore::exec_route_updates`). | `volatile_replays_in_pages` |
| `SubscribeTwo` | One SUBSCRIBE packet with two filters opens two replays sharing a cutoff (`VolatileStore::exec_route_updates`). | `volatile_replays_in_pages` |
| `Unsubscribe` | UNSUBSCRIBE ends every replay of its filter and queues closed cutoffs (`VolatileStore::end_replays`). | `a_page_in_a_group_comes_back_as_it_was_served` |
| `SessionEnd` | Session end drops every route and replay of the session (`VolatileStore::end_replays`). | `volatile_replays_in_pages` |
| `Page` | One page of the first replay (`VolatileStore::page_of`, `RetainedTrie::walk`), framed with served IDs and stop topic. | `the_record_of_a_page_says_what_it_served` |
| `GroupPubThenPage` | One group holding another session's retained publication before a page (`LogStore::apply_group`). | `a_page_in_a_group_comes_back_as_it_was_served` |
| `GroupFailSub` | A failed group commit containing a SUBSCRIBE leaves state and log unchanged (`LogStore::apply_group`). | `a_group_on_a_failing_medium_leaves_nothing_and_says_nothing_certain` |
| `GroupUnsubThenPage` | Mutant-only: UNSUBSCRIBE and page of the same session in one uncut group (`LogStore::apply_group`). | `a_page_in_a_group_comes_back_as_it_was_served` |
| `ReclaimStep` | Between-group hand-over or drop of old values owned by one closed cutoff (`VolatileStore::trim_kept`, `KeptValues::unowed`). | `a_large_replay_comes_in_pages` |
| `CapStep` | Between-group cap eviction of the oldest old value without moving any cutoff (`VolatileStore::trim_kept`, `KeptValues::oldest`). | `volatile_replays_in_pages` |
| `Checkpoint` | Checkpoint writes live durable state as the new file baseline. | `a_large_replay_comes_in_pages` |
| `Restart` | Recovery replays the log from the last checkpoint without reclaim or cap, yielding a superset of old values. | `a_store_replays_as_the_reference_does` |
| `Done` | Bound on revisions once pending cleanup and cap eviction finish. | none |

## Configurations

- `MRetainedPages-safety.cfg`: passes all safety invariants including restart
  equivalence with old-value superset.
- `MRetainedPages-liveness.cfg`: passes `ClosedAlwaysDrains` under weak
  fairness on `ReclaimStep`.
- `MRetainedPages-mut-r1-live-qos.cfg`: reading current route QoS instead of
  the frozen grant violates `DeliveredExact`.
- `MRetainedPages-mut-r2-keep-expired.cfg`: keeping an expired value on sweep
  violates `ExpireKeepsNone`.
- `MRetainedPages-mut-r3-min-cutoff-only.cfg`: dropping only `end <= min`
  open cutoff traps dead values behind an older open replay, violating
  `CleanLeavesNoDead`.
- `MRetainedPages-mut-r4-move-cutoff.cfg`: moving an overtaken replay's cutoff
  serves messages newer than the SUBSCRIBE, violating `NoNewerThanCutoff`.
- `MRetainedPages-mut-r5-no-after.cfg`: omitting `after_topic` from the log
  frame diverges on recovery when an earlier publish in the group shifts the
  walk, violating `RestartExact`.
- `MRetainedPages-mut-r6-no-same-split.cfg`: omitting the same-session group
  split corrupts log recovery after UNSUBSCRIBE + page, violating `RestartExact`.
- `MRetainedPages-reach-*.cfg`: witnesses for old-value delivery, cap eviction,
  cross-session publish + page group, failed SUBSCRIBE group, mid-replay
  restart with old-value superset, and hand-over reclamation.
