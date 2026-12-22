# 0081 — Access rules: `acl_file`, the read check at receiver selection, the refused PUBLISH

Status: **Accepted** (19 December 2026, by the project owner; proposed 15 December 2026). Gives the access policy of record
[0079](0079-lot17-contract-additions.md) its semantics (mission
[L17](../missions/L17-usable.md), slice B). Applies to
`mqttiumd/src/auth/acl.rs`, `mqttiumd-core/src/owner/routing.rs`, the
acknowledgement reasons of `mqttiumd-contract` and
`contracts/schema/v1/trace-record.schema.json`.

Point 6 amended 22 December 2026, by the project owner (the policy is asked
once per session and message).

## Context

An ordinary `mosquitto.conf` names an `acl_file`. Mosquitto 2.1.4 was run on
every case below, and its outcomes are the reference
(`tests/system/l17_acl.py` replays them against both brokers). A difference
from it needs a requirement: conformity, or a named higher standard.

## Decision

1. **Rule.** What a client may read or write is decided against its current
   rights at the moment of use: when the receivers of a publication are
   chosen, when a PUBLISH arrives, when a retained message is replayed, when
   a Will fires.
2. **The file.** Read as Mosquitto reads it: `topic`, `user`, `pattern`, a
   comment in column one, words split on spaces only, the topic or user name
   running to the end of the line, a repeated `user` continuing its
   section, lines before the first `user` forming the anonymous section.
   The first line Mosquitto refuses is refused with its number. A NUL byte
   refuses the file (higher standard: Mosquitto silently truncates that
   line, which would change a rule without notice).
3. **Two tiers.** The client's section (its user's, or the anonymous one)
   decides first: a matching `deny` refuses, then a matching grant allows.
   Only when it decided nothing do the patterns decide, in the same way.
   Nothing granted is refused. Neither tier depends on the order of lines.
   A section grant therefore prevails over a pattern `deny`, as in
   Mosquitto.
4. **Matching.** A rule matches a topic that starts with `$` only when its
   own text starts with `$`, judged before any substitution (parity): a
   `+` or `#` first level never reaches a `$` topic, nor does a `%u` or
   `%c` first level, whatever the user name or ClientID. A pattern
   substitutes `%u` and `%c` only as a whole level; elsewhere `%` is
   literal (parity). A substituted value that is empty or contains `/`
   matches no level (parity). A user name or ClientID containing `+` or
   `#` gets nothing from any pattern (parity). A pattern that contains
   `%u` anywhere, even as literal text inside a level, never applies to an
   anonymous client, as a grant or as a refusal (parity). Observed on
   Mosquitto 2.1.4 (`tests/system/l17_acl.py`, rows R13 and R14), with
   `pattern readwrite %c/#`, `pattern readwrite %u/#`,
   `pattern read d/x-%u-y/#`, `pattern read e/#`,
   `pattern deny e/x-%u-y/#`:

   | Client | Action | Outcome |
   |---|---|---|
   | ClientID `$c` | PUBLISH `$c/x` QoS 1 | PUBACK 0x87 |
   | ClientID `$c`, subscribed `$c/#` | `$c/y` published | not received |
   | user `$u` | PUBLISH `$u/x` QoS 1 | PUBACK 0x87 |
   | user `$u`, subscribed `$u/#` | `$u/y` published | not received |
   | anonymous, subscribed `d/#`, `e/#` | `d/x-%u-y/z`, `e/x-%u-y/z`, `e/x-dave-y/z`, `e/q` | only the last three |
   | user `dave`, subscribed `d/#`, `e/#` | `d/x-%u-y/z`, `d/x-dave-y/z`, `e/x-%u-y/z`, `e/x-dave-y/z`, `e/q` | `d/x-%u-y/z`, `e/x-dave-y/z`, `e/q` |
5. **SUBSCRIBE.** Every filter is granted as Mosquitto grants it, even one
   wider than the rights or exactly under a `deny`: the read right is
   checked per message.
6. **Read check.** One place: the receiver selection of the coordinator
   (`RouteIndex::select_client_into`), through which the QoS 0, QoS 1/2,
   delegated QoS 0 and Will selections all pass. Each route carries
   `fully_covered`, computed by the policy's conservative `covers` when the
   route is created, at the end of recovery and at each swap; a covered route
   pays one predicted branch. For the other routes the policy is asked once
   per session and message, since the right to read a topic does not depend on
   the filter that matched; the answer, refusals included, is kept for the
   rest of the selection. Delivery shards hold no policy. The work bound of a
   selection, the same for a PUBLISH and for a Will, charges one check per
   session the broker holds, at most one per route that is not covered.
7. **Refused PUBLISH.** A PUBLISH without the write right, or on a topic
   reserved for the broker (`$SYS…` except
   `$SYS/broker/connection/+/state`, and `$share…`, with or without access
   rules), is refused before any admission: nothing is stored or routed,
   the connection stays. QoS 0 is answered by nothing; QoS 1 by a PUBACK,
   QoS 2 by a PUBREC carrying `NotAuthorized` (0x87), which ends the
   exchange. On MQTT 3.1.1 the answer is the plain acknowledgement and the
   PUBREL that follows is answered by the plain PUBCOMP. The answer leaves
   after the answers of the publications the connection sent before it
   (record 0050): until then the PUBLISH waits unconsumed. A copy of an
   exchange already open follows its exchange.
8. **Contract.** `PubackReason::NotAuthorized` and `AckReason::NotAuthorized`
   (0x87) are added; the trace-record schema admits `NotAuthorized` among
   the PUBREC reasons.

9. **Start-up.** The policy of a configuration is built once
   (`auth::acl::policy_of`: one policy when every listener's scope names the
   same `acl_file`, none when no scope names one; scopes that differ are
   refused at start, naming both listeners) and installed on the
   coordinator and its owner before recovery and on the writer's store
   before its first command; a reload builds it the same way.

## Evidence

The wire witnesses `crates/mqttiumd/tests/acl_boot_wire.rs` (a broker started
from a `mosquitto.conf` with an `acl_file`) and
`crates/mqttiumd/tests/refused_publish_wire.rs` (a PUBLISH on a topic
reserved for the broker, MQTT 5 and 3.1.1); the parity matrix
`tests/system/l17_acl.py`, run against Mosquitto 2.1.4 and mqttiumd. No
protocol statement covers a PUBLISH refused by access rules: MQTT-3.1.4-2
concerns the checks of a CONNECT, whose failure closes the connection, and
access rules never act at CONNECT nor close it.

## Consequences

Without an `acl_file` the policy allows everything: every route is covered
and only the topics reserved for the broker are refused, which a client
could publish before. The contract digest moves once (ledger of
`contracts/README.md`).
