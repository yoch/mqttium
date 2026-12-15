# 0081 — Access rules: `acl_file`, the read check at receiver selection, the refused PUBLISH

Status: **Proposed** (15 December 2026). Gives the access policy of record
[0079](0079-lot17-contract-additions.md) its semantics (mission
[L17](../missions/L17-usable.md), slice B). Applies to
`mqttiumd/src/auth/acl.rs`, `mqttiumd-core/src/owner/routing.rs`, the
acknowledgement reasons of `mqttiumd-contract` and
`contracts/schema/v1/trace-record.schema.json`.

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
4. **Matching.** A topic whose first level starts with `$` is never matched
   by a `+` or `#` first level. A pattern substitutes `%u` and `%c` only as
   a whole level; elsewhere `%` is literal. A substituted value that
   contains `/` matches no level (parity). An empty value matches nothing
   (higher standard: a substituted value must name the identity's own
   level). A user name or ClientID containing `+` or `#` gets nothing from
   any pattern (parity). A `%u` pattern never applies to an anonymous
   client (parity).
5. **SUBSCRIBE.** Every filter is granted as Mosquitto grants it, even one
   wider than the rights or exactly under a `deny`: the read right is
   checked per message.
6. **Read check.** One place: the receiver selection of the coordinator
   (`RouteIndex::select_client_into`), through which the QoS 0, QoS 1/2,
   delegated QoS 0 and Will selections all pass. Each route carries
   `fully_covered`, computed by the policy's conservative `covers` when the
   route is created, at the end of recovery and at each swap; a covered
   route pays one predicted branch, another route one allocation-free check
   per matched route. Delivery shards hold no policy. The routing work
   bound charges one check per route that is not covered.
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
