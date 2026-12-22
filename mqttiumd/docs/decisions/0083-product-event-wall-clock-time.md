# 0083 — The v1 product-event schema admits the wall-clock `time` of a record

Status: **Accepted** (21 December 2026, by the project owner; proposed
20 December 2026). Amends the v1 product-event schema
([`contracts/schema/v1/product-event.schema.json`](../../contracts/schema/v1/product-event.schema.json))
and the journal of `crates/mqttiumd` (`src/events.rs`,
`src/events/wall_time.rs`).

Amended 22 December 2026, by the project owner (a record over its line's limit
is written shortened).

Amended 22 December 2026, by the project owner (at `ops` a run goes on without
a journal file that refuses its lines).

## Context

Mosquitto writes a timestamp on each log line when `log_timestamp` is on,
which is its default, formatted by `log_timestamp_format`. The broker
accepted both directives and wrote records without wall-clock time: a
record's only order was its sequence number `seq`. An operator who reads a
journal after an incident cannot place its records in time.

The product-event schema is closed and versioned (DEM-014): a member it
does not name is refused. Record
[0077](0077-ready-single-owner-and-resolve-command-kind.md) amended it to
admit more without a new `schema_version`, since streams written before
the amendment keep satisfying it.

## Decision

1. A record carries a top-level member `time` when `log_timestamp` is on,
   which is its default, as in Mosquitto. It is written as RFC 3339 in UTC
   with six digits of fraction at a fixed width
   (`2026-12-19T21:57:45.161840Z`). `log_timestamp false` writes no `time`:
   for identical fields, `pid` and `seq`, the line keeps its earlier
   encoding.
2. Within a run `seq` orders the records. `time` is what the wall clock
   read. Without a backward step of the clock `time` never decreases from
   one `seq` to the next. Two records can carry the same `time`. With time
   enabled the journal samples the clock once under the sequence lock for
   each record that is not a rotation marker, the drop and stop records
   included. A rotation marker shares the sample of the record that caused
   it. A clock before 1970 is written as the epoch and one past the year
   9999 as its last microsecond, so the shape of a record never depends on
   the clock.
3. `log_timestamp_format` is accepted and not applied: the time is always
   RFC 3339 UTC, the one format a reader of every destination can rely on.
4. The schema names `time`, optional, a string of 27 characters matching
   that form and naming a day of the calendar (month lengths, and
   29 February in leap years alone). The rule is in the schema's pattern.
   `schema_version` stays 1.

## Consequences

- Every record valid under the preceding schema remains valid under this
  amendment. A reader that holds an earlier copy of the schema refuses
  records that carry `time`: validating readers are upgraded first.
  Turning time off removes only this incompatibility. The product guide
  and the migration guide say so.
- At `audit`, a journal file whose write, sync or segment change failed is
  written no more: no sequence number is ever written twice to it. A failed
  segment change can omit the record that caused it. The journal still offers
  later ordinary lines to the other destinations. A mandatory journal failure
  fails the run. Journal loss alone returns `events_unavailable`. An existing
  run error survives the writer's shutdown and the journal's settlement.
- At `audit`, a run journals `stopped` only when its journal lost no mandatory
  record. Before `stopped` the broker takes each destination's outstanding
  drop count once and attempts one announcement per count that is not zero.
  Later drops, the loss of that announcement included, are counted and may go
  unannounced. A `stopped` the file refused is offered to no destination. The
  broker attempts a refusal instead, on the destinations still accepting
  lines.
- At `ops`, a journal file whose write, sync or segment change failed is
  suspended and the run goes on. Each record takes its sequence number and is
  offered to the other destinations, which are warned once per suspension
  (standard error without any). The journal's own thread tries the file again
  once a second; no other thread waits for a try. No number is written twice
  and no partial line is left before the next one. The first record the file
  takes again, after the marker of a new segment, says how many lines it
  lacks, from which number and since when; their counts by kind follow. The
  numbers it lacks are exactly those it announces. The file is tried once more
  at the stop. The run ends cleanly, and `stopped` gives the total in
  `events_lost`; it goes to the other destinations if the file is still
  suspended.
- The journal offers each line it wrote successfully to every queued
  destination. Each can lose its own copy of a record (a full queue of
  4,096 lines, a failed write). A failed rotation can consume a sequence
  number. A gap in `seq` alone does not identify a loss on one destination.
  Without a file, two destinations can receive two records in different
  arrival orders; `seq` orders them once collected.
- With `log_timestamp false` and no file, the sequence number is taken
  without a lock, as before this record.
- A change of `log_timestamp` at a reload is named in `restart_required`
  and takes effect at the next start: one run's records keep one form.
- The contract digest moves, as for any change of a file of `schema/v1/`;
  the ledger of `contracts/README.md` records the previous and the new
  digest.
- The example `contracts/examples/v1/valid/product-event-time.json`
  carries `time`; three invalid examples refuse a local offset, a time
  without microseconds and a day the calendar lacks (31 February).
- The member adds 37 bytes (`,"time":"…"`). The 2,048-byte limit of a line
  includes the newline and excludes those 37 bytes. For identical fields,
  `pid` and `seq`, the same lines fit. Rotation counts all bytes and can
  change `seq`. A record whose line would pass that limit is written
  shortened, never refused: each of its texts longer than 256 characters is
  cut to its first 256, and `details.shortened` names the members that were
  cut. Should the line still pass the limit, only the record's own members are
  left and `details.shortened` is `*`. Formatting needs no separate string:
  the time is written into the line buffer the record already uses.
