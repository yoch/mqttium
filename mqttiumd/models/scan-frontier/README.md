# Scan-frontier pagination and DirtyDuringLoad invalidation

`MScanFrontier` models the outgoing work-page cursor (`after`, `known_through`,
`rescan_needed`, `DirtyDuringLoad`) of one subscriber session when non-inline
publications, retained replays, and delivery finishes overlap with bounded
`LoadWork` scans (reserve R1 of `docs/missions/L11-optimisation.md`, commit
`76af3a54`).

It is runtime-tier evidence: a TLA+ model of `Connections` and `Owner` page
completion with configurations for Lot 9's lost wake-up, `76af3a54`'s
unconditional fan-in rewind, the repaired `DirtyDuringLoad` frontier, and three
mutants removing each safety guard.

## Questions

- Does `known_through` ever advance past a committed, notified, unloaded
  obligation or a pending lower publication? (`KnownThroughSound`)
- Once all admissions and scans settle, can any committed obligation remain
  invisible? (`NoInvisibleObligation`)
- Under strictly monotonic live fan-in admissions with no invalidation or
  arbitrary-low replay, does a live commit during an in-flight `LoadWork`
  ever discard a non-empty `next` cursor and force a full rescan?
  (`MonotoneFanInProgress`)

## Configurations

| Configuration | Mode | Expected |
| - | - | - |
| `safety` | `dirty_floor`, N = 3, Page = 1, out-of-order commits, low replay, invalidation | `TypeOK`, `KnownThroughSound`, `NoInvisibleObligation` hold |
| `monotone-no-rewind` | `dirty_floor`, N = 4, Page = 2, monotonic fan-in | `TypeOK`, `KnownThroughSound`, `NoInvisibleObligation`, `MonotoneFanInProgress` hold |
| `76af3a5-rewind` | `76af3a5` unconditional rewind under monotonic fan-in | `MonotoneFanInProgress` violated |
| `lot9-lost-wakeup` | `lot9` overwriting `rescan_needed` with `discard` | `NoInvisibleObligation` violated |
| `mut-no-floor-check` | `dirty_floor` without checking missed dirty pubs `<= bound` | `NoInvisibleObligation` violated |
| `mut-no-rescan-on-empty` | `dirty_floor` clearing `rescan_needed` on terminal page (`next = None`) | `NoInvisibleObligation` violated |
| `mut-advance-under-pending` | `dirty_floor` ignoring `pending_non_inline_pubs` | `KnownThroughSound` violated |
| `recovered` | `recovered`: obligation 0 recovered with metadata only, the new connection starting with a rescan; N = 2, out-of-order commits, invalidation | `TypeOK`, `KnownThroughSound`, `NoInvisibleObligation` hold |
| `recovered-alone` | `recovered`, N = 0: no publication, no notification after the reopen | `TypeOK`, `KnownThroughSound`, `NoInvisibleObligation` hold |
| `mut-no-rescan-on-bind` | `mut_no_rescan_on_bind`, N = 0: the new connection starts with no rescan (8848d6f6) | `NoInvisibleObligation` violated |
| `session-debt` | `session_debt`: disconnects and resumes at any point, commits and a Will while offline; N = 2, Page = 1, out-of-order commits, low replay, invalidation | `TypeOK`, `KnownThroughSound`, `NoInvisibleObligation` hold |
| `session-debt-rewind` | `session_debt`: N = 3, Page = 1, out-of-order commits; publication 1 pending, 2 and 3 committed, the page ending at 2 completes, then 1 commits and clears the cursor (`Connections::mark_dirty_from`) | `TypeOK`, `KnownThroughSound`, `NoInvisibleObligation` hold |
| `mut-debt-dropped` | `mut_debt_dropped`, N = 1: the generation's unfinished discovery dropped at its end (0e863416) | `NoInvisibleObligation` violated |

## MWorkCursorFrontier: the order by commit revision

The page of a scan and its cursors in the order `(order_rev, publication,
idx)`, with a Will whose lane overtakes the ordinary one, the replay stream of
a SUBSCRIBE, inline claims and a disconnect. It is a specification model: the
order by commit revision is not built yet.

A Will is one more publication stored for the session. From its submission to
its answer it counts among the publications that no `known_through` passes
(`mut-will-not-pending`: `KnownThroughSound` violated), and its commit marks
the session from its publication, as that of an ordinary publish does. This is
safe although the comparison is by publication and the order by revision: the
Will takes the next revision at its commit, so it lies above every row read
before it. If its publication is the greater one, the cursors stand and a scan
from them finds it (`reach-will-above-cursor`); if it is the lower one, because
a later publish overtook it, they are cleared, for a scan more than needed
(`reach-crossed-will`). A commit that marks nothing leaves the Will unread
(`mut-will-commit-marks-nothing`: `NoInvisibleObligation` violated).

## Running

From `mqttiumd/`:

```bash
python models/check_models.py
python ../tools/formal/run_tlc.py --models-dir models/scan-frontier
```

## Correspondence

| Model action | Code | Replay |
| - | - | - |
| `Admit` | `Owner::plan_admission`, `Owner::apply_change` (`pending_non_inline_pubs`) | `lower_publication_commit_during_load_rewinds_page_cursor` |
| `StoreCommit` | store worker committing `AdmitPublication` | `higher_publication_commit_during_load_preserves_page_cursor_and_known_through` |
| `ApplyCommit` | `Owner::apply_draft`, `Connections::mark_dirty_from` (`DirtyDuringLoad::Pubs`) | `higher_publication_commit_during_load_preserves_page_cursor_and_known_through` |
| `LowReplayCommit` | `Owner::apply_pubsub` (`ControlEnd` / `RetainedDone`), `Owner::shard_notify_dirty`, `Connections::mark_dirty` (`DirtyDuringLoad::Any`) | `a_read_started_before_an_older_obligation_revisits_the_lower_range` |
| `BeginScan` | `Owner::plan_work`, `Connections::begin_scan`; the runtime offers the session again only while `Owner::ready_work_generation` holds, which, when no frame can leave, holds only under the guard of the action (a rescan asked for or a cursor) | `higher_publication_commit_during_load_preserves_page_cursor_and_known_through`, `a_qos2_session_waiting_for_a_pubrel_ready_answer_rests` |
| `StoreSnapshot` | store worker answering `Effect::LoadWork` with bounded `WorkPage` | `higher_publication_commit_during_terminal_page_still_rescans_above_known_through` |
| `CompletePage` | `Owner::apply_pubsub` (`Change::Page`), `Connections::complete_page`, `Connections::advance_known_through` | `higher_publication_commit_during_terminal_page_still_rescans_above_known_through` |
| `FinishDelivery` | `Owner::apply_pubsub` (`Change::Finished`), `Connections::invalidate_reads_for` | `a_read_started_before_an_older_obligation_revisits_the_lower_range` |
| `Disconnect` | `Owner::apply_draft` (`draft.closed`), `Owner::set_session_connection`, `Owner::keep_discovery_of`, `Connections::discovery_unfinished` | `the_discovery_owed_to_a_connected_session_survives_its_disconnection` |
| `Rebind` | `Owner::hand_discovery_owed`, `Connections::mark_dirty` | `the_discovery_owed_to_a_session_survives_a_second_resume` |
| `Done` | quiescent state (no pending work) | `higher_publication_commit_during_terminal_page_still_rescans_above_known_through` |
| `AdmitWill` | A Will sent on the control lane ahead of or alongside ordinary publications, counted with the publications stored for the session (`pending_non_inline_pubs`) (`MWorkCursorFrontier`). | `a_pending_will_refuses_claims_of_its_receivers_only`, to be written with the work-cursor pagination |
| `AdmitLive` | Ordinary-lane non-inline live admission recorded in pending publications (`MWorkCursorFrontier`). | to be written with the work-cursor pagination |
| `AdmitInline` | A caught-up session claims a publication inline (`Owner::plan_inline_claim_target`, `Owner::apply_inline_claim_insert`): its row is in memory before its commit, at the greatest `order_rev` held or read (`MWorkCursorFrontier`). | to be written with the work-cursor pagination |
| `AnswerClaim` | The commit of an inline claim is known and nothing is owed; its finish then invalidates an in-flight read unless its key and its identity both put it before the cursor (`MWorkCursorFrontier`). | `a_finish_spares_a_read_only_when_key_and_id_are_before_it`, to be written with the work-cursor pagination |
| `ApplyLiveCommit` | Live commit applies `mark_dirty_from` by publication id and records `DirtyDuringLoad` publication bounds (`MWorkCursorFrontier`). | to be written with the work-cursor pagination |
| `ApplyWillCommit` | The commit of a Will marks each receiver from its publication (`Owner::stored_targets_committed`, `Connections::mark_dirty_from`): `after` and `known_through` are cleared only when they are not below it (`MWorkCursorFrontier`). | `a_page_in_commit_order_with_falling_ids_is_accepted`, to be written with the work-cursor pagination |
| `SubscribePaged` | Paged SUBSCRIBE commits a replay stream frontier and clears scan cursors (`MWorkCursorFrontier`). | `a_page_under_a_frontier_moves_no_cursor`, to be written with the work-cursor pagination |
| `CommitReplayPage` | Paged replay commits an obligation at `cutoff_rev` with unconditional dirty invalidation (`MWorkCursorFrontier`). | to be written with the work-cursor pagination |
| `StreamExhaust` | Stream exhaustion clears the store frontier and forces rescan so frontier-held rows become visible (`MWorkCursorFrontier`). | `the_end_of_a_stream_reads_from_the_start`, to be written with the work-cursor pagination |
