# 0088 — One storage engine for the modes `durable` and `log`

Status: **Accepted** (28 December 2026, by the project owner). Applies to `mqttiumd-store-volatile` (`log.rs`,
`content.rs`), `mqttiumd-store-sqlite` (`changes.rs`) and `mqttiumd`
(`writer.rs`, `stored_memory.rs`). It completes record 0075. For the mode
`durable` it replaces the engine of records 0045 and 0052, and the row `durable`
of the tables of records 0055 and 0059.

Amended 28 December 2026, by the project owner (points 2 to 4: what leaves the
memory in `durable`, and the parts of the memory for the messages and the Wills).

## Decision

1. **The two modes have the same engine and the same files.** A commit is one
   record of the log `<db>.mlog`, answered after its `fdatasync`. A checkpoint
   writes what changed into the database `<db>`, away from the thread that
   answers (record 0075). What is promised after a kill or a power cut is the
   same in both: everything that was answered, in one state.

2. **They differ in where the messages are.** In `log` they stay in memory. In
   `durable` what never changes of a message, its topic, its properties and its
   content, leaves the memory once the database holds it for good, and is read
   there when it is sent. What stays in memory: who has which message to
   receive, the topic of each retained message, and the Wills.

3. **What is read there is never in neither place.** It leaves the memory only
   after the checkpoint that wrote it is durable, and only if its message is still
   stored. The database is then written in WAL, so that it is read while a
   checkpoint is written.

4. **In `durable` the memory limits the number of the stored messages, and what
   the Wills take.** The messages have 14 % of it, at 300 bytes a message, that is
   about 500,000 on a machine of 1 GiB. A higher `mqttiumd_max_stored_messages` is
   lowered to it, with a warning at the start. The Wills have 5 % of it, 53 MB on
   that machine. A store that holds more, since the memory was reduced, starts, and
   refuses what adds to it until enough is released. What the messages take of the
   disk stays limited by `mqttiumd_stored_messages_limit`, 25 % of the file system.

5. **The log of `durable` is 16 MiB before a checkpoint,** 128 MiB in `log`: the
   contents wait in memory until then. `mqttiumd_log_checkpoint_bytes` changes it.

## What changes for who runs a broker

- Up to two log files are beside the database, 48 MiB in all by default. The
  database alone is complete after a clean stop, not while the broker runs or
  after a kill: another program that reads it sees the last checkpoint. A copy of
  a store has the log files too.
- A start needs room on the disk for one checkpoint, when one was due.
- `ready` says `per_commit_fdatasync_append_log` in both modes.

## Evidence

The models `log-boundary` and `contents-on-file` with their planted faults; the
suites of the stores in both ways of keeping the contents, with a kill at every
point of a write; the conformance claims, seven of which have their defect planted
in this engine.
