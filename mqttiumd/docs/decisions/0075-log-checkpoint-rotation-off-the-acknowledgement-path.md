# 0075 — The `log` store checkpoints off the acknowledgement path: a sealed segment, `.mlog.next`, promotion by rename

Status: **Accepted** (13 December 2026, by the project owner; proposed 6 December 2026). Applies to `mqttiumd-store-volatile`
(`log.rs`), `mqttiumd-store-sqlite` (`snapshot.rs`: the image is prepared
apart from its installation) and `mqttiumd` (the events path may not take
`<path>.mlog.next`).

Amended 22 December 2026, by the project owner (maintenance refused for want
of room, in the `log` and `durable` modes; a rotation that fails to start is
reported).

Amended 23 December 2026, by the project owner (the stop's wait for the image
is bounded by its progress).

Amended 24 December 2026, by the project owner (a start in another storage
mode serves what the log holds).

Amended 26 December 2026, by the project owner (the state of an image
is shared with the writer, not copied by it).

Amended 28 December 2026, by the project owner (a checkpoint writes what
changed since the last one).

Amended 31 December 2026, by the project owner (a start takes up the rotation
it finds, where it stands, and the writer that runs completes it; one state of
the log says what is reported of its checkpoints).

Amended by 0088 (accepted): what is said here of the mode `log` holds for the
mode `durable`, whose checkpoint is due after 16 MiB of log by default.

## Context

In `--storage-mode log` the store appends each committed group to
`<path>.mlog` and, once that file reaches the checkpoint threshold
(128 MiB by default; settable from 16 MiB to 1 GiB by
`mqttiumd_log_checkpoint_bytes`), saved the whole state to the SQLite checkpoint `<path>` inline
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
A second review of the implementation found that the first form of the
seal (flags and check rewritten together) made the whole sealed segment
depend on one sector write; this record describes the corrected form.

## Decision

### Files

- `<path>`: the SQLite checkpoint, revision `C`. Unchanged format.
- `<path>.mlog`: the log, its format unchanged, plus one header flag,
  `SEALED = 0x0006` (beside `KEYED_FOOTERS = 0x0001`), two bits so that the
  sealed flags `0x0007` are two bits away from the unsealed `0x0001`. The
  seal writes one byte, the low byte of the flags (`0x01` → `0x07`); the
  header check is left as computed with the flags before the seal. A
  reader accepts a header whose check matches the header as written or
  the header with the other of the two legal flags values, and takes the
  seal from the flags byte.
- `<path>.mlog.next`: present only during a rotation. An ordinary unsealed
  segment based at `R1`.
- `<path>.mqttiumd-tmp/`: the temporary directory of the store, mode
  `0o700` (the umask only removes bits: never more open than that), marked
  by the file `owner`, whose content is exactly
  `mqttiumd log store temporary directory\n`. It holds only temporary
  files, never needed across a restart: `snapshot.<pid>.<seq>.tmp` (a
  checkpoint image; SQLite may leave its `-journal` beside it) and
  `mlog.rotate.<pid>.<seq>.tmp` (a segment before its rename).
- It is published whole, under the lease, when it is missing: a new
  directory is built under a fresh name beside it,
  `<path>.mqttiumd-tmp.<pid>.<seq>.new`; `owner` is created there as a new
  file (never an existing one: a name there could be a link to someone's
  file), written and synced; the built directory is synced, renamed to
  `<path>.mqttiumd-tmp` only if that name does not exist
  (`renameat2(RENAME_NOREPLACE)` on Linux with the GNU C library, where
  the guarantee is the kernel's; elsewhere, musl included, since the `nix`
  crate exposes `renameat2` with the GNU C library only, the absence is
  checked just before a plain rename, which would replace an empty
  directory created in between: excluded by the stable-directory
  assumption, not prevented), and the parent directory synced. A file
  system without the no-replace rename (`EINVAL`) makes the first open
  fail with an error that names the built directory and the cause. So the name holds a whole
  marked directory or nothing. A failure before the rename removes what
  was built. An interrupted first open (a crash or a power loss before the
  rename) leaves only `<path>.mqttiumd-tmp.<pid>.<seq>.new`, which no open
  adopts or removes and the next open does not need: it builds another
  under the next free name. A restarted process can have the same process
  id and counter (process 1 of a container), so a name already taken is
  skipped, up to 64 of them; past that, or on any other failure, the open
  fails with an error that names the path. The operator removes the
  leftovers at leisure. A power loss after the rename and
  before the parent's sync leaves the name or the built directory, both
  handled. A name created meanwhile by anyone refuses the open and is not
  touched.
- An open adopts an existing directory only when it is owned by the
  effective user of the process, writable neither by its group nor by
  others (`mode & 0o022 == 0`), and holds `owner` as a regular file whose
  content is exactly the record (at most its length and one byte are
  read), read only once the parent directory and the directory itself are
  synced: a directory seen after an interrupted open may not be durable
  yet, and a later power loss could undo its rename. A failed sync stops
  the open before it creates any file. Anything else is refused and left as it is (no `chmod`, nothing
  written or removed there): a file, a link, a directory another user made
  or may write to (`log_temporary_directory_not_owned`), or a private
  directory without the whole record (`log_temporary_directory_unmarked`:
  written by an earlier form of this change, interrupted, or someone
  else's). The operator then checks that directory and removes it; the
  next open publishes a new one. The store writes into no file of a
  directory it has not adopted. In an adopted directory it removes only
  regular files with a temporary name. In a directory
  private to the effective user no other user can create, rename or
  remove a name, which is what lets the store hand its files over by name
  below. The events journal may not lie inside it, nor reach it through a
  symbolic link (checked at start, every existing ancestor of the path
  resolved). A file beside the database is never removed by the store
  (see "On-disk format and compatibility" for the images an earlier
  binary left there: counted and reported, never removed).
- Every file the store hands over by rename is pinned by the descriptor it
  was written and synced through: the image of a checkpoint is installed
  only when its temporary name names that descriptor's file (device and
  inode) just before the rename and `<path>` names it just after, and
  `.mlog.next` is appended to only when it names the file of the
  descriptor kept, whatever the rename reported. Otherwise the step is an
  unexplained state: nothing more is installed or promoted, writes stop,
  and both segments are kept for the next open. The identity of a
  descriptor is read with `fstat`: a failed read is an error, never taken
  for a platform without identities (where it is absent by construction).
  An image whose identity cannot be read is not installed: a failed
  attempt, the image removed, both segments kept, the attempt made again
  later; a new segment whose identity cannot be read is not named.
- The same holds for the two hand-overs outside a rotation: a fresh log
  (at creation, replacing a stale, missing or v1 log, and in a repair) is
  the descriptor its header was synced through, never reopened by name;
  its temporary name must name that file before the rename and `.mlog`
  after it, or the call fails (`log_segment_replaced`: the open is
  refused, a repair stays due and writes are refused until it succeeds).
  A start appends to the `.mlog.next` descriptor it replayed and synced:
  `.mlog.next` must still name that file once the directory is synced, or
  the open is refused and the next one reads what the names hold. Linux renames names, not
  descriptors; `linkat` from the descriptor (through `/proc/self/fd`)
  cannot replace an existing name, so it cannot install a checkpoint in
  one step: the check is made around the rename, and in the private
  directory only the effective user itself could change the name between
  the check and the rename.

### Rotation, on the writer

At the threshold, when the revision has moved past the base of the log
(`R1 > R0`, kept as an explicit guard; a cut is never inferred from a file
length):

1. Under the lease, check that `.mlog` still names the file appended to
   (device and inode) and that `.mlog.next` does not exist. Otherwise: the
   repair below (the identity differs or cannot be read), or a stall
   (`.mlog.next` exists).
2. If the cut of an uncommitted frame failed earlier (its sync was reported
   failed, its bytes may be in the file, and the cut back failed too), cut
   `.mlog` to the end of the log and `sync_all` it now; if that fails, the
   rotation is refused and attempted again after as much log again. The
   sealed segment must end at `R1` exactly for recovery. (A frame written
   since then zero-fills those bytes first and clears the condition.)
3. Seal `.mlog`: write the low byte of its flags and `fdatasync`. A
   one-byte write cannot be torn: after a power loss the header is the one
   before or the sealed one, and both are read. A failed seal leaves either,
   and the store keeps appending to `.mlog` (a sealed `.mlog` alone is an
   ordinary log).
4. Create `.mlog.next` based at `R1`: header written and `fsync`ed under a
   temporary name, renamed without replacement (the temporary name checked
   to name the written file first; a file someone else put at `.mlog.next`
   is kept and stalls the store), directory synced. The file is kept open,
   never reopened by name. A rename error is reconciled by identity: the new name
   holds the written file (it happened), or nothing while the temporary
   name still holds it (it did not: back to `.mlog`), or anything else (an
   unexplained state: the store writes nothing more until reopened).
5. Share the tables at `R1`. No message, session or receipt is copied and
   nothing can fail, so this is the last step (see "The state of the
   image").
6. Every later frame goes to `.mlog.next`. A failed directory sync of its
   name leaves a sync due: no frame is written, so none acknowledged, until
   a sync succeeds. No frame is appended to `.mlog` again: recovery needs it
   to end exactly at `R1`.

### Checkpoint and promotion

7. The image of the state at `R1` is written and `fsync`ed under a
   temporary name (`prepare_state_image`), off the writer thread.
8. On the writer: the image is renamed over `<path>` after the `-wal`/`-shm`
   sidecars are removed, then the directory is synced. A rename error is
   reconciled by identity as in 4; a failed directory sync leaves a sync
   due.
9. Promotion: once every due directory sync succeeded (so the checkpoint at
   `R1` is durable before `.mlog` disappears), and only if `.mlog.next`
   names the file appended to (otherwise a stall: someone else's file is
   neither moved nor overwritten), `.mlog.next` is renamed over `.mlog`
   and the result is reconciled by identity whatever the rename reported:
   `.mlog` names the file appended to and `.mlog.next` nothing (done);
   `.mlog.next` still names it (not done, attempted again later); the
   rename reported success, `.mlog.next` names nothing and `.mlog` another
   file, or no identity can be read (the repair below, before any other
   frame is written: the frames since `R1` may lie in a file no name leads
   to); anything else, a file left at `.mlog.next` after a rename reported
   done included (a stall, not a repair that would leave a pair the next
   open refuses). Then
   the directory is synced; a failed sync leaves it due, and no frame is
   written, so none acknowledged, until a sync succeeds: every frame from
   then on relies on the durable name `.mlog`.

A failed checkpoint keeps the state at `R1` and is attempted again after as
much log again (bytes) or a time — see Backpressure. A previously synced
frame is never undone by a failed checkpoint.

### The state of the image

The writer copies no message, session or receipt at `R1` (only the receipt
frontiers, 64 at most): with 400,000 stored messages on a small 64-bit ARM
computer, the start of a rotation takes it 1.9 ms of processor, and 18 ms
with its two syncs.

- The tables are in small parts: about 256 rows found by their hash
  (`flat_map::shared`), 64 consecutive places, or at most 128 rows in
  order (`ordered_map.rs`). `VolatileStore::share_state` gives the worker
  a share of each part (`StateView`).
- The writer copies a part when it first changes it while the image holds
  it, and never again for that image. A part whose image is gone is taken
  back without a copy. A read copies nothing.
- Before it writes, the worker holds the state against the rules of the
  store's own reading (`read::check_state`): a state that they refuse is
  not written, so that it never replaces the checkpoint before it. A test
  damages one relation at a time, from a list, and requires the same
  answer from the check and from the opening of the image. Each row
  checked is a step of the image, for a stop that waits for it.
- A failed check is the sign of a defect of the broker. The view does not
  change, so every later attempt of that rotation fails in the same way.
  It is reported as any failed attempt; the store goes on until
  `.mlog.next` is at its cap, then refuses writes. An opening that finds
  the same state at `R1` goes on as that run did: its checkpoint is
  refused, and the older checkpoint and both segments hold every
  acknowledged command.
- The writer keeps its share until the image is installed: a failed
  attempt is made again from the same view. Then a short thread frees it,
  joined as the workers are; if it does not start, the writer frees it.
  The writer also frees the view when the store closes during a rotation,
  and the one of a repair. While the thread runs, the writer may still
  copy a part: if the thread lets the part go during the copy, the writer
  frees that one part.
- What the parts copied for an image take is not counted in
  `mqttiumd_stored_messages_limit`. It is at most what the state took when
  the image began.
- The image creates its secondary indexes after its rows. SQLite sorts
  them one after another, in files without a name in the directory of the
  store; if that directory cannot be named to SQLite, a warning is given
  and they go to one of the system.
- `log/handover.rs` starts both threads. The Loom harness of the crate
  `mqttiumd` compiles that file and the part (`part.rs`): in every
  interleaving of its bounds the worker reads the rows of `R1`, the writer
  loses none, a second attempt finds the view whole, and the writer, whose
  image is installed, does not free the state: at most the part it has
  just copied.

### What a checkpoint writes

Where this record says that the worker writes an image and that the writer
installs it, the worker first tries to write into `<path>` what changed since
the last checkpoint. Everything else stands.

- `<path>` moves from the base of `.mlog` to that of `.mlog.next` in one SQLite
  transaction. It is never between the two, so recovery reads the same two
  cases (`C = R0`, `C = R1`), however many crashes came before.
- The rows of `<path>` that changed or went since the last checkpoint are
  deleted, then those of the state at `R1` that it lacks are inserted. A
  message that came and went in between is never written.
- The pages replaced are kept in `<path>-journal` until the commit, which
  removes it. A crash before that is undone by the next opening. The directory
  is synced before the changes are written, since the name of `.mlog.next` must
  be durable first, and after the commit, since a journal that came back would
  undo it. Only then is `.mlog.next` renamed over `.mlog`.
- The image is written, and installed by its rename, where another file has the
  name `<path>`, where the changes are at least as many rows as the state has,
  where another program reads `<path>`, and at once after an attempt that
  failed. An open does the same.
- An image replaces `<path>` only once no journal is beside it.
- No format changes. An older binary opens `<path>` as before.

The proof `changes`, the model `log-boundary` and `tests/log_changes.rs` cover
this section.

### The worker and its lifetime

- One worker thread per attempt writes the image of the state at `R1`
  (`prepare_state_image`). It holds an `Arc` of the writer lease until its
  image is written and renames nothing: installation, promotion and every
  directory sync stay on the writer.
- The worker publishes its result (the synced image, or the error) on a
  channel before its thread ends; a panic disconnects the channel with no
  result. The writer reads that channel, never the thread: after a write
  without waiting, at the cap waiting at most `CAP_WORKER_WAIT` (zero)
  (see Backpressure), in `compact` as long as it takes. The thread is
  joined off the request path: a finished one is forgotten after a
  commit, `Drop` joins the others. So a thread still tearing down after
  its result was sent holds no request. The worker never waits on the
  writer, so a read of its result ends when the image write does; a
  result sent after the store is gone has its image removed. A worker that
  panics is a failed attempt; the state at `R1` is kept for the next one, and
  the
  temporary files of the store are removed after the join (the image the
  worker may have left among them).
- `compact` (the explicit checkpoint, at shutdown) joins the worker,
  installs, promotes and reports any error.
- `Drop` joins a running worker, removes the image it returns and installs
  nothing: it leaves the pair a crash would leave, which the next start takes
  up.
  The worker's share of the lease ends before the store's. A panic of the
  writer thread inside a rotation step puts the rotation back before it
  unwinds, so `Drop` still joins the worker. An image left by a crash, by a
  panicked worker, or by a writer panic between the join and the
  installation is removed at the next open, under the lease.
- A worker whose image write hangs (a medium that does not answer) holds
  `compact` and `Drop` for as long as it hangs, and with them the stop of
  the broker's writer; never a request. The broker's stop waits for its writer
  (`finish_threaded`) as long as the image advances, and gives it up once it
  completed no step for `mqttiumd_stop_timeout`, 60 seconds by default and
  settable from 5 to 600 seconds: it is reported incomplete
  (`shutdown_incomplete`, `writer_deadline`, outcome unknown), the worker
  still holding the lease until it ends or the process exits; the next open
  takes the pair up (`C = R0`).

### Backpressure and failure policy

- `.mlog.next` may hold at most `2 × checkpoint_bytes`, checked before a
  frame is appended (a frame that starts below the cap may cross it). At
  the cap the writer takes the remaining steps of the rotation first, and
  never waits for the worker longer than `CAP_WORKER_WAIT`, which is zero:
  a worker that has ended is joined and its image installed, `.mlog.next`
  promoted, then the frame written; a failed checkpoint is attempted again
  at once (its worker started, not waited for); a worker still writing
  leaves the frame refused at once, nothing written and nothing applied,
  the segment pair and the lease kept. That episode is reported once
  (`LogStore::take_report`; the broker's event
  `log_checkpoint_stalled` `{"cause": "image_write_pending", "recovery":
  "automatic"}`, at the `ops` level) and ends when the worker is joined,
  which the first write after the image is written does; nothing is for
  the operator to do. What there is to report waits in one list, in the
  order it happened, whether it is over or not when it is read. While the cap holds and the last attempt failed
  less than `CHECKPOINT_RETRY_AFTER` (1 s) ago, the frame is refused too.
  In every case the refusal is a failed write (`Commit` unknown for a
  command): nothing is acknowledged that the store could not hold.
  Three cases, one rule: a refusal at the cap that a later write can overcome
  without anything else done is temporary; anything else fails at once, except
  a maintenance write that found no room (below).
  - An ordinary stall: the image is still being written, no attempt has
    failed. Temporary. Reported once per episode as `log_checkpoint_stalled`
    (`recovery: automatic`); the coordinator's maintenance refused there is
    deferred (the answer `Unavailable`).
  - A run of failed images: an attempt failed (the image, its installation
    or its worker: no space, an error of the medium), and the image is
    retried once a second. Still temporary while the rotation stays
    recoverable: the broker keeps serving, client writes at the cap keep
    their unknown answer and its later resolution, and the coordinator's
    maintenance refused there is deferred, as in a stall. Reported as
    `log_checkpoint_failed` (`forced: false`): once for each cause of the
    run, when it is met (no `refusing_since_ms`); then, with the cause of the
    first failure, at the entry into refusal at the cap
    (`refusing_since_ms: 0`), and every 30 s while the refusal lasts, with the
    time since that entry. The refusal is a fact of the state that waits to be
    saved, and is told no more once `<path>` has it. The 30 s
    deadline is the writer thread's (`LogStore::report_due`, read by the
    writer's wait as a volatile store's snapshot instant is), not one of
    the coordinator's: the writer wakes for it only while such a refusal
    is in progress, and fires it when the broker is otherwise idle.
    `log_checkpoint_stalled` is not written while a failure is the cause.
    The run ends with the next completed rotation, or a completed repair, once
    its names are durable: reported once as `log_checkpoint_saved`
    (`forced: false`). Nothing else ends it but a stall, which has its own
    report.
  - Immediate failures: what is neither a recoverable refusal at the cap nor a
    maintenance write that found no room fails as before. A promotion that
    failed or whose outcome is uncertain, a
    repair due, a directory sync owed (reported as `log_checkpoint_failed`,
    each cause once per run), a stall (`log_store_stalled`),
    a failure of the event journal itself: a client write is answered
    unknown, and maintenance takes the failure path (the coordinator stops
    with that error).
  Why maintenance is deferred during a run of failed images rather than
  failed: a stop would turn a full disk into repeated start failures once
  `.mlog.next` is at its cap, since the open must then write and install the
  image before it serves (observed: a store at the cap with its checkpoint not
  installed, the temporary directory unwritable, refuses to open with an error
  that names that directory, both segments kept, and opens once an image can be
  written; below the cap, or with the checkpoint at `R1` already installed, the
  open needs no image and starts); and a stop triggered by maintenance would make
  availability depend on unrelated traffic and on when a checkpoint or a
  sweep happens to meet the cap. What it costs while it lasts: no durable
  admission, delayed reclamation (expiry sweeps, receipt collection),
  capacity that fills, and after a restart up to the deferral's length of
  elapsed-time knowledge lost (the session clock's last checkpoint). No
  acknowledgement or expiry guarantee is weakened: delivery expiry is
  checked independently at the first byte. No stop bound and no option
  exist for it in this version.
  A constant above zero would let the frame wait that long for a worker that
  is about to end; the value is zero by decision (below). The frame was provably not
  written, but the store contract has no answer for that: the only cause
  that says "nothing was written", `FailingMedium`, means a medium declared
  failing, and every unknown cause is handled alike by the runtime (the
  operation stays undecided until resolved). The refusal keeps `Commit`.
- What a write refused at the cap means for a client: the store's answer
  is unknown, the operation stays undecided and is resolved by the
  runtime with `ResolveAndFence` (record 0071), whose own frame is refused
  as well while the episode lasts and is attempted again every
  `resolution_delay` (10 s). Once the image is written, the resolution
  fences the operation (`RejectedCertain(Fenced)`: certainly not
  executed). Per operation: a QoS 1 or 2 PUBLISH admission, a SUBSCRIBE or
  an UNSUBSCRIBE gets no acknowledgement while undecided and is refused to
  its client once fenced (the connection stays open; the client may send
  it again); a session open at CONNECT gets no CONNACK while undecided and
  is closed silently at the CONNECT deadline (3 s by default; settable from
  1 to 60 s by `mqttiumd_connect_timeout`), or answered `0x88` /
  `0x03` if the fence lands first; the broker's own commands (session
  ends, delivery finish, PUBREL readiness, claims, retained QoS 0
  mutations, inbound QoS 2 releases) and a Will publication are issued
  again under a fresh operation one `resolution_delay` later; a receipt
  collection collects nothing in that pass and is attempted again. None
  of these client-side answers stops the broker. The coordinator's maintenance
  writes are the pages of a policy purge, the message-expiry pages and the
  session-clock checkpoint. One that the store refuses for a cause that can
  pass by itself, nothing of it being durable, is sent again until the store
  accepts it, never counted as a failed attempt, and the broker keeps serving.
  Those causes are a recoverable refusal at the cap; a file system without
  room, once what was written of the frame is cut off the log again; and, in
  the `durable` mode, a file system without room or a database another program
  holds when the transaction begins. A clock checkpoint deferred long enough
  is reported late (`session_clock_degraded`) as any late one. For any other
  cause, a commit whose outcome is not known included, the coordinator stops
  with that error.
- When it happens: at a threshold T (`mqttiumd_log_checkpoint_bytes`,
  128 MiB by default, settable from 16 MiB to 1 GiB) the cap is reached
  only when 2 x T of frames (256 MiB at the default), each synced, were
  acknowledged into
  `.mlog.next` during the write of one image of the state (one SQLite
  file, a few syncs): an overloaded or hung medium, or a state as large as
  the log, not a slow disk's ordinary load. A small configured threshold
  makes it more frequent (at the minimum of `mqttiumd_log_checkpoint_bytes`,
  16 MiB, the cap is 32 MiB; below it, a value only tests can set, the cap
  is a few frames), and every image write longer than those frames refuses
  writes; the operator sees
  `log_checkpoint_stalled` and delayed or refused operations as above.
- The wait at the cap is zero by decision: a refusal there degrades
  cleanly (operations undecided, resolved, fenced, issued again; no stop),
  where a wait for a hung worker blocks every request of the single
  writer. Its value is the named constant `CAP_WORKER_WAIT`; the
  mechanism and its tests hold for a positive value too.
- A failed checkpoint is attempted again once the log grew by the
  threshold or one second passed, whichever comes first, at the next write.
- A repair whose checkpoint failed is attempted again at the next write
  once one second passed since it failed, not at every write: each attempt
  writes the whole state. Frames are refused meanwhile. Once its checkpoint
  is made, a failed replacement of the log alone (one small file) is
  attempted again at the next write. The explicit checkpoint attempts
  either at once.
- Disk use during a rotation stays below the sealed segment, the cap and
  one frame, one preallocation chunk (4 MiB), one checkpoint image and the
  sort of one of its indexes, in files without a name, plus temporary files a
  crash or a panic left until the next open removes
  them. The sealed segment is the threshold and one frame when the image
  before it was installed in time. After a rotation that reached its cap it
  has that length: twice the threshold, and two frames at most. The two
  segments together therefore take up to four times the threshold, and a few
  frames. The zeros written ahead of the frames are given up where they find
  no room: a frame is refused only for want of its own. A rotation that fails
  to start (no seal, or
  `.mlog.next` not created) waits for as much log again, and `.mlog` grows
  meanwhile as it did before this record, by the threshold per failed start.
  The first failed start of a run is reported as `log_checkpoint_failed`.
- `LogStore::checkpoint_stats` counts and times, on the writer, rotations,
  harvests (install and promotion), failures (of checkpoints and repairs),
  the steps taken at the cap (`cap_waits`, now never a wait for the
  worker), refusals at the cap, and among them those made while the
  worker was writing (`cap_stalls`); the runtime's `bench-stats` build reports
  them in `BENCH_WRITER_STATS` under `log_checkpoint`.

### Recovery (`open_or_create`, under the lease)

Whether the store is created or opened is decided under the lease: the
open looks for the checkpoint before it takes the lease, and looks again
once it holds it. A store is created only where neither `.mlog` nor
`.mlog.next` exists: either one without a checkpoint is refused as
`Corrupt` and kept (an orphan log may hold acknowledged frames). A store another process created, wrote to and released
in between is opened as any existing store (its rotation, if it left one,
taken up), never replaced by a fresh one.

First, under the lease and before anything creates one, the temporary
files of the store are removed: regular files whose name is exactly one of
the temporary names above with decimal `pid` and `seq`. No name the store
keeps across a restart (`<path>`, its `-wal`, `-shm` and `-journal`,
`.mlog`, `.mlog.next`, `.writer-lock`) has that form, and a temporary file
is needed only by the process that wrote it. A directory that cannot be
listed does not stop the open.

The whole file set is validated before a missing log is created or a stale
one replaced. With `.mlog.next` present, `.mlog` must be a regular, sealed
segment and `.mlog.next` a regular, unsealed segment of the same
incarnation as the checkpoint, with `R1 > R0`:

| `C` | Action |
| - | - |
| `R0` | Replay `.mlog`; it must reach `R1` exactly (a torn tail is cut only if the complete prefix gets there). The state at `R1` is kept for its checkpoint. Replay `.mlog.next`, sync it, sync the directory. The rotation goes on from its checkpoint, as in a run. |
| `R1` | The body of `.mlog` is superseded: only its header is checked, its frames are not read. Replay `.mlog.next`, sync it, sync the directory (reading `R1` does not prove its rename durable). The rotation goes on from its promotion. |
| other | `Corrupt`; neither segment is touched. |

One code completes a rotation, whether the run began it or a start took it up.
A start completes it before it serves where only the promotion is left (it
takes no room and frees that of `.mlog`), where the limits changed, and where
`.mlog.next` already holds as much as asks for a checkpoint. A failure of the
first or the last does not refuse the start unless `.mlog.next` is at its cap.
The frame that opens the epoch passes the cap, which bounds what a run writes.
Other limits than those of the last run ask for a checkpoint under the new
ones, which makes the log before it a stale one: it is a repair, made before
the start serves.

`.mlog.next` is replayed before any name changes, so interior damage in
either segment is refused with both files kept. `.mlog.next` without a
checkpoint, without `.mlog`, beside an unsealed `.mlog`, sealed itself, of
another incarnation, not following `.mlog`, or not a regular file is refused
as `Corrupt` and neither segment is touched (the SQLite open of the
checkpoint writes to it, as on any open, and temporary files are removed).
A crash or a failed directory sync at any step of a start, or of the rotation
that it took up, leaves a set that the next start accepts. A sealed `.mlog` alone (a rotation that stopped
before its successor was named) is an ordinary log.

The check does not detect a flipped seal bit, since both values are legal.
It need not: a sealed `.mlog` alone is read as any log, and an unsealed
`.mlog` beside `.mlog.next` or a sealed `.mlog.next` is refused, so the
worst outcome is a refusal, never a frame omitted.

The crash matrix of the review and the tests covering each row:
`crates/mqttiumd-store-volatile/tests/log_rotation.rs`.

### With the open's syncs and the stall of record 0055

The rotation keeps every guarantee record 0055 gives the in-place
checkpoint it replaces:

- An open syncs a log it keeps (`sync_data`, or `sync_all` after a cut)
  before any recovered outcome is exposed, then the directory; a start
  does the same for `.mlog.next`: it is cut to its valid end and synced
  before any name changes.
- An open that replaces a log a checkpoint made stale syncs the directory
  first; where a start finds the checkpoint at `R1`, the directory sync before
  `.mlog.next` replaces the sealed `.mlog` is that sync.
- A failed directory sync leaves it owed: no frame is written and no step
  that relies on a rename is taken until it succeeds.
- A rename whose effect cannot be told (the image, `.mlog.next`, or a
  promotion reported failed with neither name where the store left it)
  stalls the store: every command is answered unknown with the cause
  `Stalled`, an administrative write refused, until a reopen. The stall is
  reported once (`LogStore::take_report`), whether it happened in an
  explicit checkpoint or in one the store started by itself.
- The SQLite sidecars are removed through the lease, as for any image.

The instrumented points of the store are one set (`StorePoint`). A test
that failed the directory sync after the in-place rename now fails the
checkpoint's directory sync (`CheckpointDirSync`) and the sync owed before
the promotion (`DirectorySync`); `CheckpointRenamed` now stands for a
rename reported failed although it took effect.

### Repair

When `.mlog` no longer names the file appended to (removed or replaced
from outside, or its identity cannot be read when a rotation starts or
after a promotion reported done), the store stops writing, checkpoints the
whole state at the current revision durably (directory synced), then
replaces `.mlog` with a fresh log rooted there (`write_fresh_wal_atomic`,
retried whole: the revision does not move meanwhile). This is the former
inline compaction, kept only for that case, and paced as above when it
fails. Frames acknowledged into the unnamed file between the change of the
name and the repair are not reachable by name until the repair completes:
a crash in that window loses them, as it did before this record.

### Systems without file identities

`file_id` (device and inode) exists only on Unix. Elsewhere the identity of
the log is never known, so every rotation finds it unproven and takes the
repair: the whole state is checkpointed inline on the writer, the pause this
record removes on Unix. Promotion is then never reached. The broker is
built and tested on Linux only.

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
comparison at `log.rs:506`, in `824f53a9`), whatever the check; the
runtime's `database_open_error` reports it as a read failure of the open
phase and the broker does not start. A binary older than the v2 log refuses
any non-zero flags as `Corrupt`. So an older binary refuses to open a
directory in rotation, and touches neither segment. Its open of the SQLite
checkpoint, made before it reads `.mlog`, writes to the checkpoint as any
SQLite open does; the checkpoint is not replaced.

What an older binary does with each header the seal can leave: the header
before the seal, it reads (that header is never beside `.mlog.next`: the
seal is synced before `.mlog.next` is created); the sealed header, it
refuses (`UnsupportedLogFormat`). A header sealed whole by the first form of
this change and torn by a power loss: flags `0x0003` with any check, refused
(`UnsupportedLogFormat`); flags `0x0001` with any check but the one before
the seal, refused (`Corrupt`). The unit test
`every_torn_mix_of_the_seal_reads_as_a_header_or_is_refused` runs the older
rule, copied as a reference, on every mix, and
`an_older_binary_refuses_every_directory_in_rotation` runs it on the `.mlog`
of every directory a crash at a rotation or recovery point leaves.

Downgrade statement: after a clean stop (`compact` at shutdown completes the
rotation and reports an error unless every rename it made is durable) or
once a rotation is promoted, `.mlog` is unsealed and an older binary opens
the directory in `log` mode. While a rotation is in progress, or after a
crash during one, start the new binary once, stop it cleanly (its stop
completes the rotation), then downgrade. A sealed `.mlog` alone also refuses an older
binary until the next rotation. The fence covers only readers of `.mlog`.

**Changing the storage mode.** A start in `durable` mode, or in
`volatile` mode with snapshots, serves everything that the last run in
`log` mode acknowledged, whether that run was stopped or killed. If the
log holds something and `log` mode would refuse it (damaged, of another
store, of an unknown format), these modes refuse it with the same report
and change no file. A crash at any moment of such a start loses nothing:
the next start, in any mode, finds the same state. After a kill, such a
start in `volatile` mode costs one checkpoint image, or two if a rotation was
in progress, and the memory that `log` mode takes for this store; one in
`durable` mode goes on with the log, as in `log` mode. The offline policy
maintenance refuses a directory whose log holds more than its
checkpoint, and changes nothing; one start and one clean stop of the
broker bring the checkpoint up to date. An older binary does not have
these guarantees: its other modes and its policy maintenance still
require a clean stop first.

A reader of v1 logs only cannot open a v2 log at all.

The fence no longer relies on the medium writing a sector whole: the seal
is one byte. The log's torn-tail rules still assume `SECTOR_BYTES` for
frames.

### On-disk format and compatibility

Everything this record changes in what is written, in one place:

| What | Written by this record | Never released |
|---|---|---|
| `.mlog` header flags | `0x0001` unsealed, `0x0007` sealed (one byte written in place) | `0x0003` (the one-bit seal of the rotation line before its review): refused as `UnsupportedLogFormat` when written whole with its check, as `Corrupt` when the check is that of a legal value (below) |
| `<path>.mlog.next` | an ordinary unsealed segment | |
| `<path>.mqttiumd-tmp/` and its `owner` record | published whole at the first open of a `log` store (built as `<path>.mqttiumd-tmp.<pid>.<seq>.new`, renamed without replacement), mode `0o700`, kept | temporaries beside the database: `<path>.mlog.rotate.*.tmp` no longer created or removed; `<path>.snapshot.<pid>.<seq>.tmp` no longer created by the `log` store, never removed by it, and counted and reported at its open under the rule below |
| checkpoint `<path>` | unchanged SQLite format | |

- A store written by the integration branch before this record (an
  unsealed `.mlog`, no `.mlog.next`, no temporary directory) opens with
  this binary as before: the temporary directory is created at the open,
  under the lease, and nothing else is rewritten. No released store
  becomes unreadable.
- An older binary on a store this binary wrote: with `.mlog` unsealed
  (after a clean stop, or once a rotation is promoted) it opens the store
  and ignores `<path>.mqttiumd-tmp/`; with a sealed `.mlog` (a rotation in
  progress, or a crash during one) it refuses the open
  (`UnsupportedLogFormat`) and touches neither segment (its SQLite open
  of the checkpoint writes to the checkpoint, as on any open). No single
  flipped bit of a sealed header gives the one flags value it accepts.
- This binary on a directory left by the unreleased one-bit seal
  (`0x0003`): refused, files kept. Such a directory exists only on a test
  machine of the rotation line.
- This binary on a directory with something else at `<path>.mqttiumd-tmp`
  (a file, a directory not marked by the record, or one not private to the
  effective user): refused, nothing touched.
- Images the binary before this record left beside the database: the
  `log` store removes none. An operator's standalone SQLite backup named
  `<name>.snapshot.<pid>.<seq>.tmp` is a regular file of the same user,
  has the SQLite header and normally has no name of a store derived from
  it: no predicate on the file tells it from a leftover image, and a
  `-journal` beside it can be the operator's too. At its open, under the
  lease, the store lists the files `<name>.snapshot.<pid>.<seq>.tmp`
  (`<name>` the file name of the database, `pid` and `seq` decimal) that
  are a regular file (not followed if a link) of the effective user, whose
  first 16 bytes are the SQLite header `SQLite format 3\0`, and from which
  no name of a store is derived (`.writer-lock`, `.mlog`, `.mlog.next`,
  `-wal`, `-shm`, `.mqttiumd-tmp`), and keeps them
  (`Report::LeftBeside`). The broker reports their count once,
  at the open: the event `log_store_leftovers`
  `{"images": <count>, "cleanup": "operator"}` (the paths are in no event:
  events name no file of the store). Removing them is the operator's
  decision. An earlier form of this change removed such a file and the
  `-journal` beside it, which deleted the operator's backup. The
  `volatile` mode's periodic snapshot still writes such a temporary beside
  the database; under the lease the two modes never run at once.
- A header whose flags are neither legal value: `Corrupt` when its
  check matches the header with one of the two legal values (the header
  was written in this format and its flags damaged since: the two values
  are two bits apart, so a flipped bit is one bit away from exactly one of
  them), `UnsupportedLogFormat` otherwise (flags written whole with their
  own check, as a newer format would; it matches a substituted value only
  by a collision of the check, 2^-32). Both refuse the open and change no
  file.

## Consequences

- The writer pauses for the rotation only (a one-byte header write and
  sync, a new file with one sync and one directory sync), then for a rename
  and a directory sync at installation and at promotion. The image is
  written off the writer.
- Not measured yet: the PUBACK p99 and the writer's checkpoint statistics
  of the mode, before and after, are to be measured with the campaign
  script of the change (`log` mode, a small checkpoint threshold) once the
  change is integrated. This record makes no latency claim until then.
- The bytes of log not superseded by a checkpoint are those of both
  segments; `LogStore::wal_len` reports their sum.
- `compact` (shutdown, tests) completes a rotation in progress (and a
  repair due), then saves what was committed since the base, and only then
  puts an empty `.mlog` rooted at that checkpoint in place of its own.
  Without room for the save, `.mlog` is as it was, and the next open needs
  no checkpoint.
- Directory sync failures and ambiguous renames hold acknowledgements, never
  lose one; an unexplained set stops writes until a reopen validates it. A
  frame whose append completes the rotation at the cap settles the
  directory sync of the promotion before it is written; the explicit
  checkpoint fails while that sync is due.
- One host: the exclusion of writers is the `flock` lease on
  `<path>.writer-lock`, which excludes the processes of one host on a
  local file system. Two hosts sharing the directory (a network file
  system, a disk mounted twice) are not excluded from each other and are
  not supported: each could hold its own lease and write the same files.
- The names of the store must stay in one stable directory, changed by no
  one else while the store is opened as well as while it is open (the
  open reads `.mlog`, `.mlog.next`, the temporary directory and its record
  by name before it holds any descriptor of them), and, when the path of
  the store is relative, in the same working directory of the process:
  the store keeps its paths as given. Identities (device, inode) detect a
  name replaced at every hand-over by rename (the log at a rotation's
  start, `.mlog.next` after its rename, the image before and after its
  installation, the promotion), and the temporary directory is private to
  the effective user. A process of the same user, or root, that renames
  in the window between a check and its rename is not detected; the image
  is pinned from the moment its write is complete and synced, not while
  SQLite writes it by name.

## Alternatives weighed

- Keep the inline checkpoint: no new file state, but the pause is the p99
  of the mode.
- Keep appending to `.mlog` while the checkpoint is written: recovery
  discards a log based behind the checkpoint; telling the frames past `R1`
  apart would need a cut inferred from a file length, which this record
  refuses.
- Two segments without a fence (the first design: no format change): an
  older binary would silently omit the frames of `.mlog.next`.
- A fence elsewhere: a separate marker file is ignored by an older binary;
  a marker in the checkpoint would change the SQLite schema, shared with
  the `sqlite` mode. The header flag is what an older binary checks before
  it compares revisions.
- The seal written whole (flags and check): one torn sector write hides
  the whole segment. Accepting the check of either flags value alone still
  leaves mixes with a partial check unreadable; the one-byte seal leaves
  none, and the reader keeps accepting a header sealed whole.

## Deliberately not done

- Preallocation (`Segment::reserve`, zero-fill and `sync_all` up to
  4 MiB at a time) is unchanged; whether a residual tail remains after the
  checkpoint pause is gone is for the measurement to say.
- No change to the frame or header format beyond the flag, nor to the
  SQLite schema.
- No offline tool to unseal a directory for an older binary.
- With no traffic at all, a failed checkpoint or repair waits for the next
  write: the store has no timer of its own and the runtime writer does not
  poll it. Nothing acknowledged is at risk meanwhile; `.mlog.next` is
  durable.
- No time limit on joining a worker whose image write hangs in `compact`
  (the broker's stop, bounded by its writer budget instead) and `Drop`.

## Not yet done (from the second review of the implementation)

- A hard link from `.mlog` to `.mlog.next` makes the promotion's rename
  succeed without removing the source name: the store then finds
  `.mlog.next` still naming its file and attempts the promotion again; it
  does not lose a frame.
- No "next attempt due" instant for the runtime writer to wait on, so an
  idle store neither retries a failed checkpoint nor harvests a finished
  image until the next write or explicit checkpoint. (The unbounded join
  at the cap of the earlier form is replaced by the refusal above.)

## Analysed and left as they are (third review)

- A panic inside the installation of the image: the product does not survive it
  (the runtime has no `catch_unwind` around the writer), and the store dropped
  leaves the pair a crash leaves. A caller that caught it and kept the store has
  the state saved by the next attempt: a rotation holds that state until its
  checkpoint is installed.
- The seal rewrites the first sector (or page) of `.mlog`, which also holds
  its first acknowledged frames. A medium that tore a sector write into
  garbage, rather than old-or-new, would damage them; recovery's check
  that `.mlog` ends exactly at `R1` then refuses the open (no silent loss).
  Every append makes the same assumption on its partly filled last sector:
  the seal adds no new one.

## Tests and their limits

`tests/log_rotation.rs` and the unit tests of `log.rs` cover: a crash at
every rotation boundary and again at every step of the start and of the
rotation that it takes up; a rename undone by a power loss;
damage in each segment; unexplained file sets; a failed directory sync after
each rename, and in recovery; renames reported failed; every torn mix of the
seal, alone and beside `.mlog.next`, and the older binary's rule on each; a
frame whose sync and cut failed, before a rotation and before a shorter frame at
the same place; temporary files left by a
crash; a promotion whose name was replaced; the repair (log removed,
replaced, identity unreadable) and its pacing; a second process during the
held checkpoint and during recovery; a creator delayed before the lease
while another process creates the store; a persistently failing directory
sync after the promotion, at the explicit checkpoint and at the cap; a worker panic; a writer panic with a
running worker, and one during an installation; the cap.

A crash in these tests is a panic at an instrumented point followed by the
drop of the store, in the same process; a failed step is an error the hook
returns in place of the call (the call itself is not made, or its result is
reported failed). The states a power loss leaves are built by editing the
files (a lost rename, a torn header, a torn tail). No test kills a process
or cuts the power of a real medium, so what a medium does with an
interrupted write is assumed (any subset of the bytes written, a byte
written whole), not observed.
