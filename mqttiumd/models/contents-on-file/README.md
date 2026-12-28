# The contents of the messages on file (`contents-on-file`)

`MContentsOnFile` follows the contents of the stored messages of a store that
keeps them in its file: a content is in memory until a checkpoint has brought it
to the file for good, and is read from the file after that. The topic and the
properties of a message, which never change either, follow the same rule: read
"content" as all that is needed to send a message and not to end it. It shows that a
content that a message names can be read at every moment, while a checkpoint
writes the file, after one that was reported failed, and after a power cut or a
kill; and that what a finished checkpoint brought to the file leaves the memory.

## Not modelled

- The logs: `log-boundary` shows that a start gets back every change that was
  answered, and that the file and the logs fit. Here a start is one step.
- The time that the contents of a checkpoint take to leave the memory: some go
  after each commit. A content that stays longer is read from the memory.
- A read that fails: it is refused as unavailable, and nothing changes. The end
  of a delivery reads nothing (`nothing_is_read_to_end_a_delivery`).
- The identity of a content: a read gives its number, its identifier and its
  length, and one that differs is refused as damage. A topic is read by the
  identifier of its message.
- The topic of a retained value: the tree of those values has it in memory as
  long as it has its place. A replay reads the rest of it before its command is
  written (`a_replay_that_cannot_be_read_is_not_in_the_log`).

## Correspondence

`MContentsOnFile`:

| Model action | In the broker | Replay |
| --- | --- | --- |
| `Store`, `Hold`, `Leave` | A message is stored with its content in memory (`Message::rest`), gains or loses a holder. | `log_with_contents_on_file_passes_the_store_suite`, `log_with_contents_on_file_passes_the_retained_suite` |
| `Share` | A rotation shares the state for its worker (`VolatileStore::share_for_file`). | `a_content_stored_during_a_checkpoint_stays_in_memory` |
| `Commit` | The worker commits the changes in the write-ahead log of the file and syncs it (`StateAt::take_changes`). The writer reads the file meanwhile (`StoredContents::read`, `StoredContents::publication`), each time as the last commit left it. | `a_content_is_read_at_every_step_of_a_checkpoint` |
| `SyncFound` | An attempt finds in the file the commit of one reported failed: it syncs it, and writes nothing. | `a_commit_reported_failed_lets_its_contents_go_once_it_is_found` |
| `TakeEnd` | The writer takes what the worker brought to the file (`VolatileStore::file_holds`), and lets it go (`VolatileStore::let_some_go`). | `a_content_stored_during_a_checkpoint_stays_in_memory` |
| `Stop` | A start reads the rows and the lengths of the contents, syncs the commit it found, and replays the logs. | `a_start_makes_the_commit_it_finds_durable_first` |
| `Done` | none: the bound on operations | none |

## Configurations

- `MContentsOnFile-repaired.cfg` passes.
- `MContentsOnFile-mut-let-go-at-share.cfg`: contents that leave the memory as
  the checkpoint begins cannot be read until its commit.
- `MContentsOnFile-mut-let-go-all.cfg`: the end of a checkpoint that lets go
  every content loses those stored since it began.
- `MContentsOnFile-mut-reader-stays.cfg`: a read that leaves its transaction open
  goes on seeing the file as it was, without what the next checkpoint brings.
- `MContentsOnFile-mut-found-keeps-memory.cfg`: a retry that finds the commit
  made, and lets go only what it wrote itself, leaves contents in memory for ever.
