# The files of a store in `log` mode (`log-boundary`)

`MLogBoundary` follows the three files of a store in `log` mode, and their
names, across a rotation: the state file, the log and its successor. It shows
that the state file only ever moves from the base of one log to the base of the
next, whether a checkpoint commits what changed in it or replaces it by an
image, and that this is enough: after any number of power cuts and kills, one in
the start that follows another among them, a start serves everything that was
answered, once, and never refuses the store.

A name is visible as soon as it changes, and survives a power cut once the
directory is synced. A cut leaves either name, and either end of a log whose
last frame was not synced. A kill leaves what was visible, not yet durable: a
start syncs it before it relies on it.

## Not modelled

- What a commit writes: a frame is one operation. That the changes written give
  the state is the subject of `proofs/changes` and of
  `a_shared_state_stays_that_of_its_instant_under_every_command`.
- A commit that a stop leaves in the middle: SQLite undoes it with its journal,
  or does not read it in its write-ahead log. The tests
  `a_commit_undone_by_a_power_cut_is_made_again` and
  `a_start_makes_the_commit_it_finds_durable_first` cut the one and the other at
  several places.
- Where the contents of the messages are kept: `contents-on-file` has it.
- Files changed by another program.
- The size of a log: a rotation may start after any frame.
- Room and memory: that a start "never refuses the store" is said of the files it
  finds. What it does without room is in
  `a_start_completes_a_rotation_only_where_its_first_frames_need_it` and
  `a_reopen_while_no_image_can_be_written_is_refused_only_at_the_cap`.

## Correspondence

`MLogBoundary`:

| Model action | In the broker | Replay |
| --- | --- | --- |
| `WriteFrame`, `SyncFrame` | A group is appended, synced, applied in memory and answered (`LogStore::apply_group`), once no sync of the directory is owed (`LogStore::settle_directory`). | `a_process_killed_at_any_step_and_twice_in_the_starts_that_follow_loses_nothing` |
| `FrameFails`, `CutFrame` | A frame whose sync failed is not committed: it is cut before the next frame or the seal (`Segment::reserve`, `Segment::clean`). | `a_frame_whose_sync_and_cut_failed_is_cut_before_the_seal`, `a_shorter_group_replaces_the_whole_of_one_that_could_not_be_cut` |
| `SyncDirectory` | `LogStore::settle_directory` | `a_failed_directory_sync_after_each_rename_holds_acknowledgements_until_it_succeeds` |
| `Seal`, `NameNext`, `NextNotNamed` | `LogStore::start_rotation` and `LogStore::create_next_segment` | `a_rotation_that_does_not_start_keeps_the_changes` |
| `CommitChanges` | The worker commits what changed (`StateAt::take_changes`), then syncs the directory, and the write-ahead log if it has one (`StateFile::settle`). An attempt that follows one reported failed reads which state the file holds. | `a_checkpoint_whose_changes_fail_at_any_step_writes_an_image` |
| `ReplaceFile` | An image of the state takes the name of the file (`LogStore::install_prepared`). | `a_reader_that_stays_in_the_file_delays_no_checkpoint` |
| `Promote` | `LogStore::promote`, and the repair due where `.mlog` cannot be told to name the file appended to | `a_failed_directory_sync_after_each_rename_holds_acknowledgements_until_it_succeeds`, `a_promotion_reported_done_is_verified_by_the_identity_of_the_file` |
| `Save`, `ReplaceLog` | A checkpoint that is asked for, at a stop, saves the state (`LogStore::save`), then an empty log takes the place of the one that led to it (`LogStore::repair_steps`). One that failed is made again before the next frame. | `a_store_stopped_without_room_for_its_checkpoint_starts_without_one` |
| `PowerCut` | Everything not synced may be lost, or not. | `a_commit_undone_by_a_power_cut_is_made_again` |
| `Kill` | The process ends at any step. | `a_process_killed_at_any_step_and_twice_in_the_starts_that_follow_loses_nothing` |
| `Read` | A start reads the file and the logs, and syncs the end of a log, that of the write-ahead log of the file and the directory. | `a_reopen_syncs_the_directory_of_a_kept_log_before_exposing_its_frames`, `a_start_makes_the_commit_it_finds_durable_first` |
| `FreshLog` | The file is past the base of the log: a new log takes its place. | `a_reopen_keeps_the_old_log_until_the_checkpoint_directory_is_synced` |
| `StartSyncsNames`, `Serve` | The names are durable before the store serves. A rotation that a stop left is taken up where it stands (`recovery::take_up`): the writer completes it as one it began. | `a_process_killed_at_any_step_and_twice_in_the_starts_that_follow_loses_nothing`, `a_rotation_taken_up_that_cannot_write_the_changes_writes_the_state` |
| `Done` | none: the bound on operations | none |

## Configurations

- `MLogBoundary-repaired-cuts.cfg` and `MLogBoundary-repaired-kills-and-cuts.cfg`
  pass.
- `MLogBoundary-mut-answer-before-name.cfg`: a frame answered in the new log
  before its name is durable is lost with that name.
- `MLogBoundary-mut-seal-before-cut.cfg`: a log sealed with a frame that its
  writer gave up no longer ends where the next one begins, and the start refuses
  the pair.
- `MLogBoundary-mut-retry-trusts-commit.cfg` and
  `MLogBoundary-mut-start-trusts-commit.cfg`: a commit reported failed, or left
  by a killed process, is in the file and not yet durable. A retry, or a start,
  that takes it for done gives the new log the name of the old one; a power cut
  then undoes the commit, and the file is before the only log left.
- `MLogBoundary-mut-write-after-failed-save.cfg`: a save reported failed is in the
  file, and its log goes on. The next start finds the file past the base of that
  log and replaces it: what the log took since is lost.
- `MLogBoundary-mut-save-before-names.cfg`: a promotion took effect and its
  writer cannot tell. It saves the state without a sync of the directory; a power
  cut brings the old names back beside a file that is past both logs.
