# ADR 0048 — Capacities of the runtime and their derivation

Status: **Accepted** (21 November 2026, decided under the repository
owner's delegation on the advice of the independent audit of `8e4303d`).

Note (23 November 2026): the code has since moved past the numbers of this
record, under records that are still proposed. Record 0051 raised the
limits this record calls independent of the connection limit (4,096
sessions, 1,024 targets per publication, 1,024 writer requests, commands
in flight scaled up to 512) and the range of the connection limit (1 to
4,096). Record 0061 sized the exchange table for the sessions, and record
0063 the output queue of a connection: 256 places, so 265 frame
registrations per connection. The derivation rule of this record is unchanged;
`docs/product-tcp.md` has the current values beside those of the frozen
profile.

Amended 26 December 2026, by the project owner (the numbers are
settings). What a broker holds at most, sessions, connections, subscriptions,
stored and retained messages, Wills and receivers, is set in the configuration
file. The number of connections may be 1 to 1,000,000. By default it is that
of the sessions, 4,096, or less if the open files that the system allows, or
an eighth of the memory, hold fewer: `Limits::new` no longer brings a value to
a bound of 128 or 4,096. More connections than sessions are never served. The
window of a connection is a setting too (`max_inflight_messages`, twenty by
default, record 0060): the ordinary inputs of the table below count as many
places per connection as the window, not eight. The outgoing identifier
bindings are now as many as the stored messages. What derives from the
connection limit still does, by the rule below;
`docs/product-tcp.md` has each setting, its default and its range.

Amended by 0087 (accepted): the outgoing identifier bindings are those of the
stored messages. A connection gives the others their identifiers itself, within
its window.

## Context

Eight records (0022, 0025, 0026, 0029, 0033, 0034, 0035 and 0043) state
budgets of the product runtime as numbers for sixteen connections. Since
record 0046 the connection limit is an option and `runtime::Limits`
derives the queues that grow with it. The numbers of those records were
read as rules; they are the values of one profile.

## Decision

**The sixteen-connection numbers describe the bounded qualification
profile.** The effective capacities of the runtime and their derivation
are published for each supported connection limit. Changing that limit
leaves durable quotas, writer admission limits and the scope of historical
evidence under their own decisions.

**Derived from physical facts**, per connection limit `c`:

| Capacity | Derivation | At 16 | At 128 |
| - | - | -: | -: |
| Closing inputs | two facts per transport | 32 | 256 |
| Frame registrations | per transport: 4 output places, 1 active frame, 8 terminal receipts | 208 | 1,664 |
| Terminal inputs | two facts per registered frame, plus the effect box | 544 | 4,352 |

**Multiplied for every further sixteen connections**, with `s` the number
of sixteens that hold `c`:

| Capacity | Derivation | At 16 | At 128 |
| - | - | -: | -: |
| Ordinary inputs | 92 per sixteen, and eight per connection for the publications its announced window lets wait at once (record 0046); the 32 places of the writer and the 4 of the deadlines are apart | 220 | 1,760 |
| Effect box | 128 per sixteen | 128 | 1,024 |
| Outgoing identifier bindings | 128 per sixteen, eight per connection | 128 | 1,024 |
| Timers | 512 per sixteen | 512 | 4,096 |

**Independent of the connection limit**: 128 durable sessions, 16 targets
per publication, 32 writer requests, 16 commands in flight, one lifecycle
operation in flight, eight simultaneous TLS handshakes (now 64 per TLS
listener by default; settable from 8 to 1,024 by
`mqttiumd_tls_max_handshakes`). A connection limit
above 128 is refused: more transports than sessions could never all be
established.

`Limits::new` brings a value outside 1 to 128 to its nearest bound. The
readiness record of the executable publishes the effective values.

## Consequences

- A record that states one of these numbers states the bounded profile.
  The eight records above carry that note.
- The paliers of the second table are not derived from a physical fact.
  At 17 connections they give 256 bindings where eight per connection
  need 136. They are safe upper bounds, not justified ones.

## Left open

- The capacities of the second table are to be measured at 1, 16, 17, 127
  and 128 connections and replaced by derivations where one exists.
- A ceiling in a configuration proves neither that it can be reached
  together with every other ceiling nor that the cost of serving it
  stays acceptable: the load at 64 connections collapses under overload
  (report 0027, open conditions).
- The durable quotas (sessions, subscriptions, retained topics, targets)
  and the cost model of the core are decided elsewhere.
