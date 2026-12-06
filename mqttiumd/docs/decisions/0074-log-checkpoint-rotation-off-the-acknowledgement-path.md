# 0074 — The `log` store checkpoints off the acknowledgement path: a sealed segment, `.mlog.next`, promotion by rename

Status: **Proposed** (6 December 2026). Applies to `mqttiumd-store-volatile`
(`log.rs`), `mqttiumd-store-sqlite` (`snapshot.rs`: the image is prepared
apart from its installation) and `mqttiumd` (the events path may not take
`<path>.mlog.next`).

## Context

In `--storage-mode log` the store appends each committed group to
`<path>.mlog` and, once that file reaches the checkpoint threshold
(128 MiB), saved the whole state to the SQLite checkpoint `<path>` inline
on the writer thread (`LogStore::maybe_compact` → `compact` →
`save_state_atomic` → `write_fresh_wal_atomic`). Nothing was acknowledged
during that save, 13 to 19 ms on the reference machine: it is the PUBACK p99
of the mode.

Frames cannot simply keep going to the same `.mlog` while the checkpoint is
written: once `<path>` holds revision `R1` and `.mlog` is based at `R0 < R1`,
recovery treats `.mlog` as stale and replaces it.

The store holds acknowledged data. The design below was reviewed before it
was coded; the review kept its two segments and amended its failure
protocol: an error of a helper that renames is no proof that the rename did
not happen (`save_state_atomic` can fail in the directory sync that follows
its rename; `write_fresh_wal_atomic` can fail after publishing its name).

## Decision

### Files

- `<path>`: the SQLite checkpoint, revision `C`. Unchanged format.
- `<path>.mlog`: the log, v2 format unchanged, plus one header flag,
  `SEALED = 0x0002` (beside `KEYED_FOOTERS = 0x0001`), with the header check
  recomputed.
- `<path>.mlog.next`: present only during a rotation. An ordinary unsealed
  v2 segment based at `R1`.

### Rotation, on the writer

At the threshold, when the revision has moved past the base of the log
(`R1 > R0`, kept as an explicit guard; a cut is never inferred from a file
length):

1. Under the lease, check that `.mlog` still names the file appended to
   (device and inode) and that `.mlog.next` does not exist. Otherwise: the
   repair below, or a stall.
2. Take the state at `R1` (in memory; payloads are shared).
3. Seal `.mlog`: set `SEALED` in its header in place and `fdatasync`. The
   header lies in the first sector; a failed seal leaves either header,
   both valid, and the store keeps appending to `.mlog`.
4. Create `.mlog.next` based at `R1`: header written and `fsync`ed under a
   temporary name, renamed, directory synced. The file is kept open, never
   reopened by name. A rename error is reconciled by identity: the new name
   holds the written file (it happened), or nothing while the temporary
   name still holds it (it did not: back to `.mlog`), or anything else (an
   unexplained state: the store writes nothing more until reopened).
5. Every later frame goes to `.mlog.next`. A failed directory sync of its
   name leaves a sync due: no frame is written, so none acknowledged, until
   a sync succeeds. No frame is appended to `.mlog` again: recovery needs it
   to end exactly at `R1`.

### Checkpoint and promotion

6. The image of the state at `R1` is written and `fsync`ed under a
   temporary name (`prepare_state_image`), off the writer thread (stage 2).
7. On the writer: the image is renamed over `<path>` after the `-wal`/`-shm`
   sidecars are removed, then the directory is synced. A rename error is
   reconciled by identity as in 4; a failed directory sync leaves a sync
   due.
8. Promotion: once every due directory sync succeeded (so the checkpoint at
   `R1` is durable before `.mlog` disappears), `.mlog.next` is renamed over
   `.mlog`, reconciled by identity, and the directory synced. The open file
   stays the one appended to.

A failed checkpoint keeps the state at `R1` and is attempted again after as
much log again (bytes) — see Backpressure. A previously synced frame is never
undone by a failed checkpoint.

### The worker and its lifetime

- One worker thread per attempt writes the image of the state at `R1`
  (`prepare_state_image`). It holds an `Arc` of the writer lease until it
  exits and renames nothing: installation, promotion and every directory
  sync stay on the writer.
- The writer never blocks on the worker after a write: it looks at
  `JoinHandle::is_finished` and joins only a finished worker. The worker
  never waits on the writer, so a join always ends. A worker that panics is
  a failed attempt; the state at `R1` (shared, `Arc<DurableState>`) is kept
  for the next one.
- `compact` (the explicit checkpoint, at shutdown) joins the worker,
  installs, promotes and reports any error.
- `Drop` joins the worker, removes its image and installs nothing: it
  leaves the pair a crash would leave, which recovery completes. The
  worker's share of the lease ends before the store's.

### Backpressure and failure policy

- `.mlog.next` may hold at most `2 × checkpoint_bytes`, checked before a
  frame is appended (a frame that starts below the cap may cross it). At
  the cap the writer completes the rotation first: it waits for a running
  worker (the backpressure of a checkpoint slower than the log; that wait
  can be as long as the former pause and is counted apart), or attempts a
  failed checkpoint at once. While the cap holds and the last attempt
  failed less than `CHECKPOINT_RETRY_AFTER` (1 s) ago, the frame is refused
  as a failed write (`Commit` unknown for a command): nothing is
  acknowledged that the store could not hold.
- A failed checkpoint is attempted again once the log grew by the
  threshold or one second passed, whichever comes first, at the next write.
- Disk use during a rotation stays below the sealed segment (the threshold
  and one frame), the cap and one frame, one preallocation chunk (4 MiB)
  and one checkpoint image.
- `LogStore::checkpoint_stats` counts and times, on the writer, rotations,
  harvests (install and promotion), failures, waits and refusals at the cap;
  the runtime's `bench-stats` build reports them in `BENCH_WRITER_STATS`
  under `log_checkpoint`.

### Recovery (`open_or_create`, under the lease)

The whole file set is validated before a missing log is created or a stale
one replaced. With `.mlog.next` present, `.mlog` must be a regular, sealed,
v2 segment and `.mlog.next` a regular, unsealed v2 segment of the same
incarnation as the checkpoint, with `R1 > R0`:

| `C` | Action |
| - | - |
| `R0` | Replay `.mlog`; it must reach `R1` exactly (a torn tail is cut only if the complete prefix gets there). Replay `.mlog.next`. Save the checkpoint at `R1`. Promote; sync. |
| `R1` | The body of `.mlog` is superseded (header still checked). Replay `.mlog.next`. Sync the directory (reading `R1` does not prove its rename durable). Promote; sync. |
| other | `Corrupt`; nothing touched. |

`.mlog.next` is replayed before any name changes, so interior damage in
either segment is refused with both files kept. `.mlog.next` without a
checkpoint, without `.mlog`, beside an unsealed `.mlog`, sealed itself, of
another incarnation, not following `.mlog`, or not a regular file is refused
as `Corrupt` and nothing is touched. A crash at any step of recovery leaves a
set recovery accepts again. A sealed `.mlog` alone (a rotation that stopped
before its successor was named) is an ordinary log.

The crash matrix of the review and the tests covering each row:
`crates/mqttiumd-store-volatile/tests/log_rotation.rs`.

### Repair

When `.mlog` no longer names the file appended to (removed or replaced
from outside), the store stops writing, checkpoints the whole state at the
current revision durably (directory synced), then replaces `.mlog` with a
fresh log rooted there (`write_fresh_wal_atomic`, retried whole: the
revision does not move meanwhile). This is the former inline compaction,
kept only for that case.

### Format fence and downgrade

An older binary ignores `.mlog.next`: on a directory in rotation it would
either replay `.mlog` to `R1` and append there (`C = R0`), or replace
`.mlog` as stale (`C = R1`), and in both cases silently omit the
acknowledged frames of `.mlog.next`.

The fence is the `SEALED` flag, set and synced on `.mlog` before
`.mlog.next` gets its name. In the binaries before this record,
`LogStore::open_or_create` reads the 24-byte prefix of `.mlog` and calls
`decode_wal_header` before it compares the base revision with the
checkpoint; for version 2, any flags other than exactly `0x0001` return
`OpenError::UnsupportedLogFormat` (read at `log.rs:487`, before the
comparison at `log.rs:506`, in `824f53a9`); the runtime's
`database_open_error` reports it as a read failure of the open phase and
the broker does not start. A binary older than the v2 log refuses any
non-zero flags as `Corrupt`. So an older binary refuses to open a
directory in rotation, and writes nothing to it.

Downgrade statement: after a clean stop (`compact` at shutdown completes the
rotation) or once a rotation is promoted, `.mlog` is unsealed and an older
binary opens the directory. While a rotation is in progress, or after a
crash during one, start the new binary once (recovery completes the rotation),
stop it cleanly, then downgrade. A sealed `.mlog` alone also refuses an older
binary until the next rotation.

The fence relies on the medium writing the first sector whole, which the
log's torn-tail rules already assume (`SECTOR_BYTES`).

## Consequences

- The writer pauses for the rotation only (a header write and sync, a new
  file with one sync and one directory sync), then for a rename and a
  directory sync at installation and at promotion. The image is written
  off the writer.
- The bytes of log not superseded by a checkpoint are those of both
  segments; `LogStore::wal_len` reports their sum.
- `compact` (shutdown, tests) completes a rotation in progress, then rotates
  again if anything was committed since the base: same result as before,
  an empty `.mlog` rooted at the checkpoint.
- Directory sync failures and ambiguous renames hold acknowledgements, never
  lose one; an unexplained set stops writes until a reopen validates it.

## Deliberately not done

- Preallocation (`ensure_preallocated`, zero-fill and `sync_all` up to
  4 MiB at a time) is unchanged; whether a residual tail remains after the
  checkpoint pause is gone is for the measurement to say.
- No change to the frame or header format beyond the flag, nor to the
  SQLite schema.
- No offline tool to unseal a directory for an older binary.
- With no traffic at all, a failed checkpoint waits for the next write: the
  store has no timer of its own and the runtime writer does not poll it.
  Nothing acknowledged is at risk meanwhile; `.mlog.next` is durable.
