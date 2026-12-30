# 0051 — Core scaling, indexed routing, aligned exchange credits, and transport batching

Status: **Accepted** (27 November 2026, by the repository owner after the validation of `9dfd568`, report 0043; proposed on 22 November 2026). Applied to contract, core, SQLite store, and runtime.

Amended by 0061 (accepted): `OwnerConfig.max_exchanges` is the sessions times the window (81,920
with 4,096 sessions) whatever the connection limit, and `OwnerConfig.session_qos2_exchanges` bounds the
QoS 2 exchanges of a session.

Amended 19 December 2026, by the project owner (the default serving mode, which point 5
stated as the threaded mode in every case; the sentence made exact 21 December 2026, by the
project owner: the mode is chosen once for a run; no longer called experimental 30 December 2026,
by the project owner): Since 14 December 2026 the executable chooses its
serving mode as follows when neither the command line (`--io-threads N`) nor the configuration
file (`mqttiumd_io_threads N`) sets the I/O threads: a run whose listeners are all plain TCP, without delivery shards, is served in the single-owner
mode (the coordinator thread does the network I/O, no reactor thread); a run with any TLS
listener, its plain listeners included, or with delivery shards (`--delivery-shards K >= 1`), in
the threaded mode with the default number of reactor threads (the CPUs available, within 2 to
4).
A setting always wins; `--io-threads 0` with TLS or delivery shards is refused at start-up as
before. The readiness line names the mode and the reason (`io=single-owner (default for plain TCP)`, `io=threaded (default with TLS)`, `io=threaded (default with delivery
shards)`, `io=<mode> (set)`); the `ready` event keeps recording the mode in `single_owner`
(record 0077), and its value is now `true` for a default plain TCP start.

Amended 26 December 2026, by the project owner (the bounds of point 1 are settings). They
are read from the configuration file, and the numbers of point 1 are no longer constants of the
code: sessions (`global_max_clients`, by default as amended below, 1 to 1,000,000); subscriptions
(`mqttiumd_max_subscriptions`, five for each client by default and 20,480 at least, 1 to
10,000,000); Wills (`mqttiumd_max_wills`, one for each client by default and 4,096 at least, 1
to 1,000,000); retained messages (`mqttiumd_max_retained_messages`, 100,000 by default, 1 to 1,000,000;
4,096 and no more until 29 December 2026), the default of these two being lower where `mqttiumd_max_stored_messages` is written lower;
receivers of one message (`mqttiumd_max_receivers`, as many as subscriptions by default, since a client
counts once more for each group that chose it, 1 to
1,000,000; how those of more than 1,024 are served is in the last section). The bytes of the
stored
messages, retained ones and Wills included, have one limit (`mqttiumd_stored_messages_limit`),
in place of `MAX_RETAINED_BYTES` and `MAX_WILL_BYTES`. A collection takes 512 rows at most. The
index of point 4 on the obligations is `(target, order_rev, publication, idx)`: the store reads
the messages of a session in the order in which they were stored.

Amended 30 December 2026, by the project owner (the defaults, after a
campaign with 100,000 clients). Where `global_max_clients` is not written, the sessions are
25,000 for each GiB of the memory of the machine, or of its container's when that is lower,
from 4,096 to 100,000. Five subscriptions, ten stored messages and one Will for each of them
give the other defaults: 500,000, 1,000,000 and 100,000 with 100,000 sessions. A client has at
most 10,000 subscriptions by default. These numbers are calculated, so they never refuse a
store: where the last run on it had more, this run has as many, and says so.

## Context

The initial bounded product profile capped the pure core at 128 sessions and
subscriptions, 16 fanout targets per publication, 32 retained topics, and 32 KiB
payloads, with linear scans across routing, leases, receipts, deliveries, and
SQLite witness checks. In addition, the broker advertised `Receive Maximum = 8`
per connection while sizing the global exchange pool at 128 slots, causing late
capacity refusals under multi-client overload (report 0028).

## Decision

1. **Raised core and store bounds** while keeping the core strictly `no_std +
   alloc`, `#![forbid(unsafe_code)]`, plan-then-apply, and leaving the Kani
   credits proof boundary (`credits.rs`, `capacity.rs`, `ids.rs`) untouched:
   - `MAX_SUBSCRIPTIONS = 16_384`, `MAX_TARGETS = 1_024`,
     `MAX_RETAINED_TOPICS = 4_096`, `MAX_RETAINED_BYTES = 64 MiB`,
     `MAX_WILL_INTENTS = 1_024`, `MAX_WILL_BYTES = 32 MiB`,
     `RECEIPT_WINDOW = 4_096` (`RECEIPT_DATA_WINDOW = 3_584`,
     `RECEIPT_CONTROL_RESERVE = 512`, `MAX_COLLECTION_ROWS = 256`),
     `SESSIONS = 4_096`, `MAX_PAYLOAD = 1 MiB` (`ANNOUNCED_PACKET_BYTES = 1 MiB + 8`).
   - Canonical `RetainMask` preserves legacy recipe kinds `10`/`11`/`17`/`18`
     for `<= 16` targets and uses wide kinds `20`/`21`/`22` for `> 16` targets.
2. **Indexed pure core and recalculated work model**:
   - Exact + wildcard trie `RouteIndex` with `$`-topic isolation, No Local
     before max-QoS aggregation, RAP OR, and canonical `SessionId` ordering.
   - `O(log N)` / `O(1)` indices across `leases`, `receipts`, `sessions`,
     `owner`, and `pubsub` (`VolatileQueue` backed by `VecDeque` + `BTreeMap`).
3. **Aligned exchange credits**:
   - `OwnerConfig.max_exchanges = (limits.connections * receiving::MAXIMUM).max(128)`
     so every admitted connection's full advertised `Receive Maximum` window is
     backed 1:1 by exchange capacity.
4. **SQLite schema 14 / secure schema 15 and sound caches**:
   - Adds `obligations_by_target_order (target, publication, idx)` and cached
     row-value seek queries for `pubsub::work`.
   - Adds connection-local `OriginWitness`, open-will receipt totals, and
     per-session work integrity cache strictly invalidated by `PRAGMA data_version`
     (evaluated fresh per sync, never via `prepare_cached`) and on receipt
     collection or transaction rollback.
5. **Runtime and transport scaling**:
   - Configurable multi-core I/O reactors (`--io-threads N`, default
     `available_parallelism().clamp(2, 4)`), removal of the 4 KiB `SO_SNDBUF`
     clamp, opportunistic non-expiring write coalescing on plain TCP and TLS 1.3
     (up to 16 KiB / 32 frames per write or single TLS 1.3 AEAD record),
     non-shattering `LoadWork` deferral in the writer loop, lock-free atomic
     fast tallies + lazy `emit_with`, cached session bindings, and guarded
     per-turn maintenance.

## Consequences

- `Limits::BOUNDED` preserves the 16-connection test profile while
  `Limits::DEFAULT` scales up to 4,096 connections with aligned exchange slots.
- Legacy schema versions (`<= 13`) are refused cleanly before any mutation.
- Frozen v1 contracts (`contracts/v1/product-profile.json`) and Kani proof
  sources remain unmodified.

## Amended: messages to more than 1,024 receivers

A message may have as many receivers as there are sessions. For more than 1,024 of them the
recipes have kinds of their own: 26 (a PUBLISH), 27 (a retained message at QoS 0) and 28 (a
Will). They name the receivers in a packed form; the others keep their kinds.

Such a message is one long commit, alone in its group. The store is given one at a time, and the
rule for those who wait is this:

- **It holds nobody else.** The next ones wait aside with the later packets of their own client,
  whose order does not change. A client that connects, subscribes or publishes to fewer
  receivers waits for one of these commits at most, however many such messages come.
- **They take turns.** Once one is answered, the CONNECTs that waited then go first, then the
  client that has waited the longest. A client whose message was served goes behind the others.
- **The Wills count among them,** all together as one client. At their turn the one that has
  waited the longest goes. If the store refuses it, it waits as any refused Will does (record
  0071), then goes behind the other Wills. The Wills give their turn back while they wait for a
  receipt.
- **The others come first.** After each of these commits they are served first, for as long as
  it took at most. This counts in the mode `volatile` without delivery shards, where the thread
  that serves the clients makes the commit.

Three waits may be longer. A SUBSCRIBE or an UNSUBSCRIBE of more than 8 filters goes to the
store in several requests, and each may wait for one of these commits. A client that connects
again while its former connection has such messages waiting, or a Will to that many receivers,
waits until they are stored; after `mqttiumd_connect_timeout` it has to connect again. In that
same mode, if what the others sent takes longer to serve than the commit took, some of them wait
for several of these commits: the two then share the time of the broker, about half each.

The model `MWideTurns` has the order of the clients, and `MWidePasses` the time that the others
have after a commit. In both the Wills are one more client. That a refused Will goes behind the
others, and that Wills give their turn back while they wait for a receipt, is held by tests of
the core and by no model.
