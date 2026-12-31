# Contracts, revision 1

Revision 1 is strict and provisional: unknown members, formats and versions
are errors today, and the formats may still change by decision record until
the S0 reception (ADR 0004).

A provisional revision has no stable name, so it is identified by exact
content. The contract digest is the SHA-256 of one `<sha256>  <path>` line
per JSON file of `v1/` and `schema/v1/`, in path order. `mqttiumd-lab
validate` prints it, a manifest records it, and a qualifying result names
it. The examples illustrate the contract and are not part of the digest.

## Digest ledger

The digest moves whenever a JSON file of `v1/` or `schema/v1/` changes. That
includes `v1/requirements.json`, which records the SHA-256 of every accepted
decision record: amending an accepted record, or accepting a new one, moves
the digest once the register is regenerated (`tools/build_corpus.py`). A
decision record therefore cannot state the digest that results from it; this
ledger does, and it is outside the digest. Each row is one change. A result
or a reception stays bound to the digest it names.

| Date | Change | Previous digest | New digest |
| - | - | - | - |
| 5 December 2026 | P1: a fenced inbound release is issued again after its delay (records 0013 and 0071); the catalogue and the transition registry changed, the requirement register was not regenerated | `ff1f1ab100766dd5b0352b53834e7de5c899a8912afd1cd904b333281717f747` | `77cfd7acbd28aa2c50833855d50b4f82e41c2fedd14f4824e813170cfd727345` |
| 7 December 2026 | The requirement register regenerated: records 0013, 0055 and 0071 as amended since, record 0072 added | `77cfd7acbd28aa2c50833855d50b4f82e41c2fedd14f4824e813170cfd727345` | `39dd25b8ab33794491c16ac5277f5dec754bbb46f12d52bf04b5ec503c2afb25` |
| 7 December 2026 | The requirement register regenerated: record 0044 as amended (the coordinator without delivery shards makes no periodic pass) | `39dd25b8ab33794491c16ac5277f5dec754bbb46f12d52bf04b5ec503c2afb25` | `42f1725367d157bfc157c42ea95a16245fececdfe7dd6cf28f9ed9787163ea96` |
| 8 December 2026 | Record 0077: the product-event schema admits `single_owner` in `ready` and the command kind `Resolve`, and the closed readiness record carries no second cap; the requirement register regenerated with record 0077 | `42f1725367d157bfc157c42ea95a16245fececdfe7dd6cf28f9ed9787163ea96` | `a3f397978a4d1312ea2ff7c9f4c2ae99a1b772281bb46272b2c189b89f5ef7a7` |
| 9 December 2026 | Record 0071 amended (a Will refused for a capacity is read again as soon as the owner observes that capacity released); the requirement register regenerated | `a3f397978a4d1312ea2ff7c9f4c2ae99a1b772281bb46272b2c189b89f5ef7a7` | `49f7f01f79f058a70b384bb8475616e39d7aba4ef001e868ade45ddd5061b9f3` |
| 9 December 2026 | Record 0078: one named amendment of P1 for `inbound_qos2` (guards `correlation`, `history`, `terminal_answer`, `session_connection`, `deadline`, `admission_limits`, `answer_order`, the bystander clause of `effect_capacity`, three held state classes; the catalogue schema admits twelve guard dimensions per event class), applied by a series of commits integrated as a whole, and the requirement register regenerated with record 0078; one row for the series | `49f7f01f79f058a70b384bb8475616e39d7aba4ef001e868ade45ddd5061b9f3` | `94b81409b653d284ec16606e37d3ebebfd3b8b99a4891ee36aa18ba4fd0b5e60` |
| 9 December 2026 | Record 0069 accepted with its section 3 (lifecycle operations of disjoint sessions share the live flights, with the drain barrier and the places kept for opens) and record 0030 amended (per-session serialisation, bounded batches of expiries); the requirement register regenerated | `94b81409b653d284ec16606e37d3ebebfd3b8b99a4891ee36aa18ba4fd0b5e60` | `c4f0cfce932d227c0e00a459be7c8791cdbf399b4c06c7ea2494f5c6547686e7` |
| 9 December 2026 | Record 0069 amended (the drain barrier also raised while a CONNECT waits for its own pending Will, the Will read going first; the Will page's guarantee between two answers stated as the store's per-target check; the cost figures stated for a wave without route admissions) and record 0030 amended (a fresh CONNECT on a full store is refused at once only on an idle lifecycle); the requirement register regenerated | `c4f0cfce932d227c0e00a459be7c8791cdbf399b4c06c7ea2494f5c6547686e7` | `6cce22272812edc5be619c36ab5c4e3ba3e5a193534a36fa3982c1aa4e452e97` |
| 13 December 2026 | Record 0076 accepted (a transport whose peer ended its input stays open for output until the core closes it; amends the first rule of record 0058 on close_notify); the requirement register regenerated | `6cce22272812edc5be619c36ab5c4e3ba3e5a193534a36fa3982c1aa4e452e97` | `0403d4dfcfeabff962e7e6669cdeecef686f40ddc9a15034d787651b0ba9c92b` |
| 9 December 2026, chained 13 December 2026 | Record 0074 (a PUBREL short of capacity consumed into a requested release, with its amendments of 7 and 8 December 2026) ported after record 0078, the two amendments one registry: guard dimensions `publish_gate` (PublishQos2, before every other) and `selection`; state class ReleaseRequested and event class ReleaseWake of `inbound_qos2`, with a `.publish.held` and an unreachable `.publish.collision` row in each state and a `.wake.unreachable` row in each state but ReleaseRequested; machine `release_continuation` (event classes ReleaseWakeAsked, now with `effect_capacity` and a row `.idle.asked.draw_defer`, and ReleaseContinuation); `.await_pubrel.pubrel.defer` and `.answer_held_resent.pubrel.defer` replaced by `.pubrel.request`; the meaning of `effect_capacity: sufficient` as record 0074 words it; the requirement register regenerated with record 0074 | `0403d4dfcfeabff962e7e6669cdeecef686f40ddc9a15034d787651b0ba9c92b` | `0bb4a09027c0b4892a2fd133330a66c5aa02d59cb2497c7203006a9c9f54101c` |
| 12 December 2026, chained 13 December 2026 | Record 0074 gains a note: a business request beyond the reply room waits before the core, and the writer's budget at the sink is the second bound behind that reservation; the requirement register regenerated | `0bb4a09027c0b4892a2fd133330a66c5aa02d59cb2497c7203006a9c9f54101c` | `bd9b812d23056d90c8c48a65c43f96bae2c16d75fb429d92a66d16080f92c420` |
| 13 December 2026 | Record 0074: its note of 12 December scoped to the coordinator without delivery shards (with them a read of stored work is charged only once the sink admits it, and the sink's budget is the bound), and a note on the successor of an unchanged detach under lifecycle batching (no runtime gate; the core orders the two operations of one session, in either order); the requirement register regenerated | `bd9b812d23056d90c8c48a65c43f96bae2c16d75fb429d92a66d16080f92c420` | `1db7fc027b2294802814f5b209ccea75f49fe837ddda59365aec9c9b73127882` |
| 13 December 2026 | Record 0075 accepted (the `log` store checkpoints off the acknowledgement path: a sealed segment, `.mlog.next`, promotion by reconciled renames, the temporary directory published whole, refusals at the cap without a wait); the requirement register regenerated | `1db7fc027b2294802814f5b209ccea75f49fe837ddda59365aec9c9b73127882` | `c36be17ad2bceafafad3bb89f3a69508765bcd0e5a73138e1a9081d2bf46ca42` |
| 13 December 2026, chained 13 December 2026 | Record 0076 amended at point 5 (a failure of the transport or the end of the peer's input does not overtake the packets the transport decoded before it: the first protocol error or valid DISCONNECT among them decides the close); the requirement register regenerated | `c36be17ad2bceafafad3bb89f3a69508765bcd0e5a73138e1a9081d2bf46ca42` | `cb8d9a3e9a3f662b08da1605ddd795b970f67e7e2e7fa1c0416cb3fd74354628` |
| 13 December 2026, chained 13 December 2026 | Record 0076, point 5: one sentence stating the limit of the closing scan (it admits no pending publication, SUBSCRIBE or UNSUBSCRIBE; a client reconciles its subscriptions on resume); the requirement register regenerated | `cb8d9a3e9a3f662b08da1605ddd795b970f67e7e2e7fa1c0416cb3fd74354628` | `14b9ff4479f45893571137c3766e9f96a381911a2050d31663109bf45a068fea` |
| 14 December 2026 | Record 0079 (proposed): the rejection reason `OwnerMismatch` enters the reasons of the primitives and store-snapshot schemas; the other contract additions of Lot 17 are Rust types and the canonical action8 of kind8, outside the digest | `14b9ff4479f45893571137c3766e9f96a381911a2050d31663109bf45a068fea` | `007a69b3ff38be9093d1b8eadf5f35c47a444b428b94687e80986100f416fc12` |
| 14 December 2026 | Record 0081 (proposed): the acknowledgement reason `NotAuthorized` (0x87) enters the PUBREC reasons of the trace-record schema; a PUBLISH whose client may not write on its topic is answered with it (MQTT 5) and routed nowhere; the Rust variants of `AckReason` and `PubackReason` are outside the digest | `007a69b3ff38be9093d1b8eadf5f35c47a444b428b94687e80986100f416fc12` | `396e0373622f2111f0901939413c2668c8ce743bba450055a64f2b47f9aa80c6` |
| 15 December 2026 | The per-session queue bound: the `SubscriptionsChanged` facts of the store-snapshot schema carry `replayed`, the QoS 1/2 copies the retained replay of the change queued for the session (0 without a replay); the replay stays complete. The QoS of an `ExpiredDelivery` is a Rust field, outside the digest | `396e0373622f2111f0901939413c2668c8ce743bba450055a64f2b47f9aa80c6` | `65b870e58b754482790d857d4a994e65c6c27563a7f9b8b4af6ada1f7e77c741` |
| 19 December 2026, chained 20 December 2026 | The texts signed by the project owner at the end of Lots 16 and 17: record 0076 amended at point 5 (what decides a close: the broker's own reasons included) and aligned on the write budget and two settable bounds; record 0069, section 3 (the choice of the lifecycle operations to admit: what is guaranteed, what is not promised, how it is done) with records 0030 and 0074 aligned on it; record 0051 amended (the default serving mode); record 0022 amended (the CONNECT deadline in two parts, the bounded deferral of the judgment, the write budget judged after an attempt, the settable defaults) and record 0071 aligned (when each clock of a session open starts, the distinct outcomes at the budget); the write budget and the native settings' defaults stated in records 0035, 0038, 0046, 0048, 0055, 0057, 0060, 0061, 0063 and 0075; records 0079, 0080 and 0081 accepted; record 0082 accepted (a TLS connection past the handshake budget waits in its listener's backlog); the requirement register regenerated | `65b870e58b754482790d857d4a994e65c6c27563a7f9b8b4af6ada1f7e77c741` | `9a6904c7ceda89c6b77c8e5efafbb619bbe9072385db6ec60bf0d1486be41a2e` |
| 20 December 2026 | The product-event schema admits `time`, optional, the wall clock of a record in RFC 3339 UTC with microseconds at a fixed width, a day of the calendar (`log_timestamp`); `schema_version` stays 1, as for record 0077; its decision record is to be written | `9a6904c7ceda89c6b77c8e5efafbb619bbe9072385db6ec60bf0d1486be41a2e` | `b83e413520c16dc1040e3cd4c93edcd4f9a950d5a010b30626656c8e66a1a56b` |
| 20 December 2026 | The product-event schema admits every value the native TLS settings accept in `tls_profile` (`max_handshakes` 8 to 1,024, `handshake_ms` 1,000 to 30,000 in whole seconds, `certificate_bytes` 8,192 to 16,384, `chain_certificates` 4 to 10; the archived buffer of 98,304 bytes with 8 handshakes, the buffer of 2,097,152 bytes with any of them), and `max_handshakes` / `handshake_ms` in `ready`, optional, in the same ranges, as records 0067 and 0082 state; `schema_version` stays 1 | `b83e413520c16dc1040e3cd4c93edcd4f9a950d5a010b30626656c8e66a1a56b` | `8891f5a556be085cfbef0555b5703751e8d81cf075162297b259a267b90b4333` |
| 21 December 2026 | The texts signed by the project owner on 21 December 2026: record 0083 accepted (the product-event schema admits `time`; the schema itself moved the digest on 20 December); record 0022 amended (the broker's part of the CONNECT deadline: one budget for everything the broker does for a taken CONNECT, the outcome at the budget by what the CONNECT reached) with record 0071 aligned on it; record 0082 amended at points 1, 2, 3 and 5; record 0076 amended at point 5 (nothing after the first valid DISCONNECT is judged); record 0051 (the serving mode is chosen once for a run); record 0069, section 3 (three precisions of how it is done, the delay of an owed Will read stated without bound); record 0055 (a dated note on its formats). Only the register moves | `8891f5a556be085cfbef0555b5703751e8d81cf075162297b259a267b90b4333` | `d6f6a578012edd4a1e6c5cb50087b3fc7d4525b2d933b799ac58fd854461ae6c` |
| 22 December 2026 | The product-event schema admits `auth_per_source` in `ready`, optional, 1 to 64: the password checks one source address has queued or running at once (`mqttiumd_auth_per_source`); `schema_version` stays 1 | `d6f6a578012edd4a1e6c5cb50087b3fc7d4525b2d933b799ac58fd854461ae6c` | `789c053e709e8be35ec0f32ada40400d86ac3b9eb7e94bd1a60d167855fd907d` |
| 22 December 2026 | The texts signed by the project owner on 22 December 2026: records 0021, 0027, 0055, 0061, 0075 and 0083 amended, records 0080 and 0081 amended at point 6, record 0084 accepted. Only the register moves | `789c053e709e8be35ec0f32ada40400d86ac3b9eb7e94bd1a60d167855fd907d` | `f19d7615c530edf849e28a378ffac9a94576ea6326039b066d4b654b10e4b0ed` |
| 22 December 2026 | Records 0007 (the rules on the tokens of the sources removed) and 0056 (the hash of the exact routes has a secret) amended by the project owner. Only the register moves | `f19d7615c530edf849e28a378ffac9a94576ea6326039b066d4b654b10e4b0ed` | `ebf1cdbb4e66e01cbb7ccef980759c637734187f45dd8a458def1878de5561a1` |
| 22 December 2026 | Record 0083 (at `ops` a run goes on without a journal file that refuses its lines) amended by the project owner. Only the register moves | `ebf1cdbb4e66e01cbb7ccef980759c637734187f45dd8a458def1878de5561a1` | `eff90809a55250a223cf11c182d62a650b6e6df6742089dc47e7286cd6a764fd` |
| 23 December 2026 | Schemas 18 and 19 of the store: the store-snapshot schema carries the retained replays under way (`replay_streams`), the place of a delivery in the order of the commits (`order_rev`), that of a retained message (`stored_rev`), the facts `ReplayPageServed`, and in the `SubscriptionsChanged` facts `replayed_qos0`, the copies of messages published at QoS 0, and `cutoff_rev`, optional, for a replay in pages; the trace-record schema carries the recovery fact `ReplayStream` | `eff90809a55250a223cf11c182d62a650b6e6df6742089dc47e7286cd6a764fd` | `c6b4d3e131c837fadeffc7c0bf01af223e51dd44fc5fcd3cba9ac96fe765a80c` |
| 23 December 2026 | Records 0029 (the stop lasts as long as it advances), 0030 (where the origin of the clock is read), 0034 (the message of a Will takes the place its Will had) and 0075 (the wait of the stop for the image of the log) amended. Only the register moves | `c6b4d3e131c837fadeffc7c0bf01af223e51dd44fc5fcd3cba9ac96fe765a80c` | `296c670f567fa633506600c12f92dcafa8d6fffd7cf59f8a563aefc4787950c7` |
| 23 December 2026 | The store-snapshot schema admits the facts `RetainedQos0Short`: the store had no room for the whole of a retained message at QoS 0, none of whose copies is stored; `value_kept` says whether its value is, or whether the topic has none | `296c670f567fa633506600c12f92dcafa8d6fffd7cf59f8a563aefc4787950c7` | `88c07528a2cc753de38bff0d0033c56edd7c9d95e3a31a3befe2a8f88f4ad58a` |
| 23 December 2026 | The limits of the broker are settings: the counts of sessions, connections, Wills, receivers and cancelled deliveries in the product-event schema have the bound of its other counts, `will_installed` admits a topic and a payload of 65,535 bytes, and the store-snapshot schema admits a ClientID, a topic and a Will payload of that length; `schema_version` stays 1 | `88c07528a2cc753de38bff0d0033c56edd7c9d95e3a31a3befe2a8f88f4ad58a` | `7c28ba8c91ceab09b8b2e54ed340ff0fd64f5f31af853a2724b92faacb275586` |
| 23 December 2026 | The product-event schema admits what `shutdown_incomplete` says of a stop given up: `control_barrier_pending` and `peers`, optional, and its counts have the bound of the others; `schema_version` stays 1 | `7c28ba8c91ceab09b8b2e54ed340ff0fd64f5f31af853a2724b92faacb275586` | `9575eb940a287c22325365d9f45cb7e95ab76487cf63040685f755b36e987ea9` |
| 24 December 2026 | The product-event schema admits `max_connections_bound` in `ready`, optional: what set the bound on the connections; `schema_version` stays 1 | `9575eb940a287c22325365d9f45cb7e95ab76487cf63040685f755b36e987ea9` | `c53a5a8fdf18cf1af81ecb46bf95e05aca538b83b589198ed3c71b6f3ae0763c` |
| 24 December 2026 | Records 0028 and 0075 amended: they say what the code does. Only the register moves | `c53a5a8fdf18cf1af81ecb46bf95e05aca538b83b589198ed3c71b6f3ae0763c` | `9d56169c48189e74dc703bc6e115dd1ccc79ca3ba9ac4280716b9070e23c1fb8` |
| 25 December 2026 | The P1 catalogue and the transition registry: an answer goes only to the connection that carried the packet it answers | `9d56169c48189e74dc703bc6e115dd1ccc79ca3ba9ac4280716b9070e23c1fb8` | `81a7faac1dfeaf8b3865c24c72dc0e55565ce69730334c23386d3dabecf3b310` |
| 26 December 2026 | The decision records say what the code does with the order across QoS; the requirement register regenerated | `81a7faac1dfeaf8b3865c24c72dc0e55565ce69730334c23386d3dabecf3b310` | `6e76d7636d76d1015867301c25274a0d6bc014a259f35e0d1600ce7d171a8c09` |
| 26 December 2026 | The decision records, the P1 catalogue and the transition registry say what the broker does with many subscribers and twenty messages under way; record 0085 added; the requirement register regenerated | `6e76d7636d76d1015867301c25274a0d6bc014a259f35e0d1600ce7d171a8c09` | `6d55a86c35f5943f4ae599c4d81addd0e6c5983183639d7a40d31becb08cc0aa` |
| 26 December 2026 | The decision records say what the broker does with connections and departures beside the messages, with certificates at SIGHUP, with its journal and with a client that it does not read; record 0086 added (`$SYS`); a release whose session is ending is kept in the P1 catalogue and the transition registry; the requirement register regenerated | `6d55a86c35f5943f4ae599c4d81addd0e6c5983183639d7a40d31becb08cc0aa` | `9acc7697c75b3b7ab80666853d19e812a9ca87d34da05bd3a50e0ac6b5b19f58` |
| 26 December 2026 | Record 0044 amended (the receptions of the first preview leave the tree); the requirement register regenerated | `9acc7697c75b3b7ab80666853d19e812a9ca87d34da05bd3a50e0ac6b5b19f58` | `b3e7e5556c22b0bf6528adadf9cb3d19a7ba7769253bbf412c7fabe9d4f79d91` |
| 27 December 2026 | Record 0087 added: the messages of a session that ends with its connection stay in memory, and a PUBLISH that leaves nothing to store has no commit to wait for; `no_positive_ack_before_confirmed_commit` says so; ten earlier records name it; the requirement register regenerated | `b3e7e5556c22b0bf6528adadf9cb3d19a7ba7769253bbf412c7fabe9d4f79d91` | `3b2e83d79e7febb10f1faeb8daa0757a4b708bd4aaafc5fc3db3fe9de2a793bf` |
| 28 December 2026 | Record 0075 amended (one storage engine, for `log` first); the requirement register regenerated | `3b2e83d79e7febb10f1faeb8daa0757a4b708bd4aaafc5fc3db3fe9de2a793bf` | `589ee869e7005622b69043081be2f469cde8c7a4ade4b504433cef71e1804eca` |
| 28 December 2026 | Record 0088 added: one storage engine for the modes `durable` and `log`; the requirement register regenerated | `589ee869e7005622b69043081be2f469cde8c7a4ade4b504433cef71e1804eca` | `0fb638c92514e930a8588cc1a24b3c42f0b5abb2c39931486b0e0a3735cee64b` |
| 28 December 2026 | Records 0088 and 0014 say what stays in memory in `durable`, and its two limits; the requirement register regenerated | `0fb638c92514e930a8588cc1a24b3c42f0b5abb2c39931486b0e0a3735cee64b` | `b0bfc1cc044f13f1ae9cb9b42a7f66b09f63dee715c8e70f503ddea5ef4e8bb4` |
| 29 December 2026 | Records 0032, 0051 and 0085, and the registry of the retained messages: a SUBSCRIBE opens a replay that its client reads in pages (`retained.replay.page`), 100,000 retained messages by default; `max_replay_candidates` leaves the product-event schema; the requirement register regenerated | `b0bfc1cc044f13f1ae9cb9b42a7f66b09f63dee715c8e70f503ddea5ef4e8bb4` | `4b9e65609a35d2c581175d90db5f0f27631e9980c2a7278a669b208f3d7fe950` |
| 29 December 2026 | Records 0030, 0031, 0032, 0034, 0037, 0049, 0051, 0053, 0058, 0076 and 0085, and the registry of the Wills: shared subscriptions, Subscription Identifiers and Topic Aliases are served, a Will may have a delay and properties and is taken back by a client that returns in time (`will.taken_back`), and an altered content is given to nobody; the requirement register regenerated | `4b9e65609a35d2c581175d90db5f0f27631e9980c2a7278a669b208f3d7fe950` | `c3efd76c0e97f8b5b6fe10c26092e32e29c13c880d345e31ebdff97f220be25d` |
| 29 December 2026 | Records 0055 and 0072 amended: the checksums of the store are computed by the processor's instruction where it has one, on one line of `unsafe` in `mqttiumd-checksum`; the requirement register regenerated | `c3efd76c0e97f8b5b6fe10c26092e32e29c13c880d345e31ebdff97f220be25d` | `be8d290f246030f5986d3b51164c55b6621ac09309b8bf2143ffb267ba98439c` |
| 30 December 2026 | Records 0046, 0048, 0051, 0060, 0061, 0072 and 0076 amended: sessions, subscriptions, stored messages and Wills by the memory of the machine, a wait of 60 seconds for a credit (5 at most where others wait for the room), and the Loom runner that finds its harnesses; the requirement register regenerated | `be8d290f246030f5986d3b51164c55b6621ac09309b8bf2143ffb267ba98439c` | `e935d44f3d036642b839409cabd231a675cd074b36c6684df91165f43d1bd6c5` |
| 30 December 2026 | Records 0035 and 0082 amended (ten seconds for a TLS handshake and 512 at once by default, a CONNECT timeout that starts when the handshake is over), 0051 (the default serving mode is no longer called experimental), 0063 and 0064 (one dead link each); the requirement register regenerated | `e935d44f3d036642b839409cabd231a675cd074b36c6684df91165f43d1bd6c5` | `7cf884dfdff56bdc0447568e6ade491f0d0bf339caa3d34f4bcc2fedc194d17c` |
| 30 December 2026 | Record 0075 amended: a stop saves the state before it replaces the log. Only the register moves | `7cf884dfdff56bdc0447568e6ade491f0d0bf339caa3d34f4bcc2fedc194d17c` | `6d3fc526f60e6920110c1628f50f6d3a3f0a88cb0c665898e4e535a6c230936b` |
| 30 December 2026 | The product-event schema admits the TLS buffer of 98,304 bytes with any handshake capacity in `tls_profile`, and record 0067 amended: a frame is encrypted by records of 16 KiB, no longer whole; `schema_version` stays 1 | `6d3fc526f60e6920110c1628f50f6d3a3f0a88cb0c665898e4e535a6c230936b` | `916569b3e126db95d94bc0a31b9deaa80bd3cb0afac0cc9f5b601381b5816ea3` |
| 31 December 2026 | Record 0054: a start adds the journal it finds at the end of the previous one, instead of putting it in its place | `916569b3e126db95d94bc0a31b9deaa80bd3cb0afac0cc9f5b601381b5816ea3` | `1e72c17f3d315a9186427926ca663bbd980324dd2f74472902ccc98caaf4d294` |
| 31 December 2026 | Record 0075 amended: a start takes up the rotation it finds where it stands, and one state of the log says what is reported of its checkpoints. Only the register moves | `1e72c17f3d315a9186427926ca663bbd980324dd2f74472902ccc98caaf4d294` | `d3ccc370687ea0595f699fccb5ddaa0d59d327ae13d54a7906c758c30ffe6e6d` |

Earlier digests are named by the reports and journals of the receptions that
used them (`docs/reports/`, `docs/reception/`).

## Layout

| Path | Content |
| - | - |
| `schema/v1/*.schema.json` | JSON Schema 2020-12. No `$id`; references are file-relative and never fetched |
| `schema/v1/store-snapshot.schema.json` | The durable state of a store at one checkpoint, as `InspectDurableState` writes it |
| `v1/fault-points.json` | Contractual injection points, what each carries (a command or a result) and the actions it offers |
| `v1/profiles.json` | Profiles and their perimeter |
| `v1/product-profile.json` | Fixed bounds and MQTT feature restrictions of the experimental TCP broker |
| `v1/sessions.transitions.json` | Partial lifecycle transitions under Proposed0029, with product-system-test scope |
| `v1/expiry.transitions.json` | Partial finite expiry/time transitions under Proposed0030, with product-system-test scope |
| `schema/v1/product-event.schema.json` | Bounded product observations; separate from fixture-based qualifying campaign traces |
| `v1/assertions.json` | Assertion names, their meaning and the requirements they serve |
| `v1/requirements.json` | Every identifier the specification defines, each with its source: a chapter or an accepted decision record |
| `v1/p1.catalog.json` | Vocabulary of the transition registry: machines, state classes, event classes, guard dimensions, effects |
| `v1/p1.transitions.json` | Transition registry of P1. Status `complete`: every guard point of every cell has exactly one rule, and for the machine `inbound_qos2` the rules are checked against the owner (record 0078; see Registry coverage) |
| `examples/v1/index.json` | Every example, and for each invalid one the code and pointer it must be refused with |

## Rules every v1 document follows

- It declares `format` and `schema_version`. Objects are closed; tagged
  unions carry a constant discriminator.
- A 64-bit quantity is a canonical decimal string: no sign, no leading zero,
  no whitespace, no line break, at most `18446744073709551615`.
- A number literal is a small integer. `7.0`, `7e0`, `-0` and integers
  beyond 64 bits are refused while parsing; zero is written `0`.
- A Packet Identifier is an integer from 1 to 65535.
- Duplicate keys are refused while parsing.
- Paths are relative to the `mqttiumd/` root and stay below it. Symbolic
  links are followed; the resolved file must be a regular file below the
  resolved root. A document is at most 16 MiB. Evidence cited by digest,
  such as a trace, has no size bound: it is hashed as a stream.
- A document refers to another only as the table of references allows
  (scenario to fixture, registry to catalogue, qualifying result to scenario
  and manifest). The format of the referenced document is checked before it
  is followed; the table is acyclic.
- Payloads are lower-case hexadecimal bytes. Nothing is Unicode-normalised.

## Validation

Validation runs in a fixed order and stops at the first stage that refuses:
strict parsing, known format and version, JSON Schema, semantic pass. The
semantic pass checks numeric range, references to catalogues and files,
binding definitions, the causal order of steps, verdicts, cited evidence,
and the coverage of a transition registry. A report keeps at most 64
diagnostics and 64 notes and counts the others exactly; a truncated report
still refuses.

### Held commands, held results and deadlines

Three steps let a scenario order a race without a crash (ADR 0001):

| Step | What the bench does |
| - | - |
| `FireDeadline` | Drives the broker, within `max_steps`, until no effect waits in an effect box; then lets the timer adapter deliver the armed deadline that is due first, and drives until the core has consumed it. Two deadlines due at the same logical time fire in the order they were armed. If no deadline is armed the step fails and the run is inconclusive: it is never a no-op. Logical time advances in no other way: a deadline never fires by itself between two steps |
| `ReleaseHeldCommand` | Lets the command that the named fault holds enter the writer |
| `DeliverHeldResult` | Hands the result that the named fault delays to the core, and drives, within `max_steps`, until the core has consumed it |
| `LeaveBarrier` | Lets the adapter that the named `barrier` fault stopped leave its point. Until then it stays there, whatever the following steps are: an inspection taken before `LeaveBarrier` sees the state at the barrier |

**What a fault holds.** The action `hold_command` holds a command,
`delay_result` holds a result, and `barrier` holds the adapter at its
point. Such a fault holds one item in the life of a
scenario:

- it holds it once a `DriveUntil` step has waited for its hit, and a
  scenario waits for it once, so its `expected_hits` is at most 1;
- what is held is handed over at most once, by the step of its kind;
- a crash of the broker destroys it, and the fault holds nothing again. A
  fault that no step waited for before a crash may still be reached, and
  waited for, after the restart;
- a held command or result that no step hands over stays held to the end
  of the run (QABS-C keeps its command held).

A scenario does not wait for a fault whose `expected_hits` is 0.

**A permanent delay** (record 0018, proposed). A fault names one
`occurrence`, or every occurrence `from_occurrence` on: a repeated fault.
How often a repeated fault is reached depends on the product, so it
states `expected_hits_at_least` (at least 1) instead of `expected_hits`,
and it binds no operation. A repeated `delay_result` has a `lag`, from 1
to 64, and only it has one: each delayed answer is delivered to the core
once `lag` newer answers of the same selection are held. It holds no one
item, so no step hands one over (`held-item-mismatch`). Two faults of one
selection overlap when the occurrences they select meet: a repeated one
from n meets every occurrence from n on (`fault-match-invalid`).
`DriveUntil` may set `fire_deadlines`: while the awaited event has not
happened and nothing else is eligible, the bench fires the armed
deadline due first, within the step's `max_steps`. A run result reports
each fault with the expectation of its scenario, `expected_hits` or
`expected_hits_at_least`; a fault expected at least so often is reached
when its hits are at least that.

QABS-A inspects at the barrier of the applied commit and then leaves
it: `after_commit` sees the commit and no result, and the result becomes
ready only after `LeaveBarrier`. A barrier no step leaves holds the
adapter to the end of the run (QABS-B and QABS-C end at theirs).

**What a point carries.** Each injection point `carries` a command or a
result, and offers only actions that act on it: `hold_command` on a
command; `drop_result`, `delay_result` and `duplicate_result` on a result;
`refuse_fence` on the fence of a resolution, which is a command of the
writer; `barrier` on either. On a point that carries a result, `match.result_of`
selects the result of a `Persist` or of a `ResolveAndFence` about a
matching operation; without it, every result about a matching operation
counts, in the order they become ready.

**Inside a commit** (record 0020, proposed). Two points of the store carry
the command and offer only a barrier: `store.commit.prepared`, before its
record is written in the log, and `store.commit.logged`, after the sync of
that record, before the outcome is available to the adapter. These in-flight
command barriers require the broker to run as a child process. Neither locates
a kill inside the write or the sync.

**Typed read and collection failures** (record 0021, proposed).
`DurableReadFailed` preserves a stable code, read phase, process incarnation
and optional page. `ProcessControlFailed` preserves the corresponding
control code and phase, including a truncated frame after an observed kill.
Both originate at the surviving bench supervisor. Optional messages are
bounded and carry no offending durable value. Run results retain the first
64 structured contexts and the total `failure_count`; the oracle recomputes
them from the trace. `durable_reads_complete` is required for every run.
Missing durable evidence makes the affected business exchange INCONCLUSIVE;
an already established safety violation remains FAIL. A test that receives
this refusal successfully is not a qualifying PASS of that exchange.

**Where a fence waits.** A resolution enters the writer and reads what is
established for its operation. A receipt, a fence or a retired identity
answers it. An absence brings it to the point `store.fence.transit`, the
`occurrence` being counted over the resolutions of the operation that read
an absence. There:

- `hold_command` sets the fence aside until `ReleaseHeldCommand`. The
  read of the absence is not a decision: the fence is written only if the
  operation is still absent when the held fence enters the writer. If the
  command committed meanwhile (QABS-A) the resolution answers `Committed`
  and writes no fence; otherwise it fences (QABS-B), and the command
  released afterwards is refused without effect;
- `refuse_fence` makes the write of this one fence impossible: the
  resolution answers `PendingOrUnknown` (QABS-C), nothing else changes and
  the store stays available. The trace records it as `StoreFenceRefused`,
  so that a refused fence is never inferred from a missing
  `StoreFenceStable`.

A held command does not by itself prevent a fence: a store fences whenever
it can write the fence.

**What selects a resolution.** A store that reads an absence does not
know the command of the operation: neither its kind nor its publication.
At `store.fence.transit`, `match.command_kind` and
`match.publication_binding` name the resolved operation by its command as
the bench knows it, from the fault that selected that command earlier in
the scenario (`store.command.transit` in QABS-A, B and C). The runner of
the bench maps the selection to the operation; the store is handed only
the identity. Both readers refuse a fence fault whose command kind and
publication no fault at `store.command.transit` selects
(`fault-match-invalid`).

**One fault per item.** Two faults of a scenario never select the same
command or result. Two selections on one point, for one command kind, with
compatible publication bindings and compatible `result_of`, are refused
when they name the same occurrence, and also when only one of them names
`result_of` or only one of them names `publication_binding`: they would
count occurrences over different sets, and which fault acts would depend
on the store.

These steps give the broker nothing it could not know (ADR 0003): a fired
deadline carries the token the core armed, a released command is the one
the adapter accepted, a delivered result answers an effect still in flight.

### Perimeter

A trace header declares the `perimeter` of its run: `full`, or
`core-without-bytes` when the core is driven with validated packets and no
transport or peer observes anything. A scenario may require a perimeter;
absent, it requires `full`.

A run is judged only against a scenario of its own perimeter: for any
other, every assertion is out of scope, and a qualifying result that holds
an out-of-scope assertion is refused. A run without bytes therefore never
passes a full scenario. It has its own scenario, which declares
`core-without-bytes` and lists the assertions that perimeter can decide;
an assertion that needs what the peers observed stays out of scope there.

### Trace records and the provenance of broker inputs

Every kind of record is stated by one origin only. The audit of ADR 0003
reads the trace as chains, from what happened outside the core to what the
core consumed:

| Input of the core | Record of the core | What must precede it |
| - | - | - |
| Packet | `PacketDelivered` | `ClientBytesReceived` of the transport whose bytes are exactly that packet, itself caused by the `PeerPacketSent` of the peer with the same bytes |
| Store result | `StoreResultDelivered` | `StoreResultHandedOver` of the store adapter with the same content, itself after the `StoreResultReady` the store produced with the same content; and `CommandSubmitted` or `ResolveSubmitted` with the same effect and operation, not answered before |
| Opening reply | `OpeningReplyDelivered` | `OpeningSubmitted` of the store adapter with the same command; a committed reply names an epoch `StoreEpochOpened` records for that attempt |
| Deadline | `DeadlineDelivered` | `DeadlineArmed` of the timer with the same token, not delivered before |
| Recovery page | `RecoveryPageDelivered` | `RecoveryPageRead` of the store adapter with the same content |

A recovery page lists its facts. Besides the epoch, the sessions, the
inbound exchanges and the operations, an inventory holds what the core
needs to prepare an admission (record 0014): `Limits`, `RouteTable` and
one `Route` per target of a topic. Every quantity is a decimal string;
the two 32-bit bounds of an admission (`max_targets_per_admission`,
`max_topic_bytes`) refer to the `u32` primitive, in a trace, a snapshot
and a fixture alike, and the semantic pass refuses a value above
4294967295 (`u32-out-of-range`). The `replayed` and `replayed_qos0` counts of
a `SubscriptionsChanged` fact are also `u32`; no SUBSCRIBE writes a copy any
more, and both are 0. The facts of a page follow the order
of an inventory, which is the rule of `RecoveryOrder::admit`: `Epoch`,
`Limits`, `RouteTable`, `Route`, `Session`, `ReplayStream`,
`InboundExchange`, `OutboundDelivery`, `ReceiptFrontier`, `Operation`, ranks never decreasing; the first three at most once
(`duplicate-name`); routes sorted by the bytes of their topic, equal
topics accepted (`rows-out-of-order` for a rank or a topic out of place).
A reader of documents sees one page. That the pages of one recovery form
one inventory, and that a route has its table before it, is checked by
the oracle on the whole trace.

`FrameEligible` carries the reason of an acknowledgement. A certain
rejection in `StoreResultReady` and `StoreResultDelivered` names its
`reject_reason`, and no other outcome has one. The reason a refusing
PUBREC carries is a function of it, stated once by the transition
catalogue as the `refusal_reasons` of the effect `EmitPubrecRefusal`:
`QuotaExceeded` for `CapacityExceeded`, `ImplementationSpecificError`
(0x83) for `Fenced`, `PreconditionFailed` and `EpochClosed` (record 0013,
line 10). A test holds that table to `AckReason::refusing` of the
contract crate, and the assertion
`refusal_carries_the_reason_of_its_rejection` holds a run to it: the
rejection a refusing frame answers is the latest certain rejection among
its causes, delivered to the same incarnation of the core.

A store may answer with no outcome at all: a contract violation
(`StoreReply::Violation`), today only `RecipeMismatch`, for an
`OperationId` presented again with a different recipe. The three result
records then carry the outcome `Violation` and name it in `violation`,
which no other outcome has. A violation is not a commit: an
acknowledgement that follows from it fails
`no_positive_ack_before_confirmed_commit`, and it is no terminal
knowledge. The store adapter hands it over unchanged, as any result.

A `CommandSubmitted` or `ResolveSubmitted` has as a parent the record of
the core, in the same incarnation, that consumed the input the effect
comes from (`PacketDelivered` for an admission or a release,
`DeadlineDelivered` for a resolution). The other links have their
parents already: commit, fence and ready result their cause in the
store, the handover its ready result, the consumed result its handover.

The result chain is closed on content (finding K1 of the audit): what the
core consumed is what the adapter handed over, and that is what the store
produced, effect, operation, outcome and reason of a rejection alike. A
hold or a delay changes nothing of it; a result is handed over twice only
under a declared `duplicate_result`; a dropped result is produced and
never handed over.

Start-up opens an epoch (records 0009 and 0011): `OpeningSubmitted` is
the whole `OpenEpoch` the adapter submits; `StoreEpochOpened` the hidden
truth of the ledger, at most once per epoch; `OpeningReplyDelivered` the
reply the core takes, which names the command it answers, the epoch when
committed and the reason when rejected; `OpeningAbandoned` that start-up
stopped waiting, which is not terminal; `EpochGrantHandedOver` the one
creation authority. `one_grant_per_opened_epoch`, owed by every run,
holds when each epoch is granted at most once, after a committed reply
the ledger confirms.

A run the bench stops before the last step of its scenario ends with
`StepBlocked {step, step_kind, cause, armed_deadlines, holding_faults}`
of the bench supervisor, before the footer: `quiescent` when no action
was eligible and the awaited event had not happened, `budget` when the
steps ran out. The assertion `scenario_reaches_its_end`, owed by every
run, fails on `quiescent` and is inconclusive on `budget`. The FAIL says
what one finished run establishes: a `DriveUntil` step asserts that the
awaited event comes with no stimulus beyond what the scenario has already
injected, and nothing eligible with the wait unmet refutes that for this
run (no missing record undoes it). It does not say the product is stuck
for ever. For diagnosis only, the record counts the deadlines armed and
not fired and names the faults that still hold an item, so that a reader
can tell a stopped product from a scenario that did not fire a deadline
it armed or release what it holds; the verdict depends on `cause` alone.

A real kill (record 0019, proposed): when the broker runs as a child
process, the trace header and the manifest say `broker: child-process`
(absent means in-process), and the supervisor writes `BrokerKilled
{signal_sent: SIGKILL, wait_status: {signal}}` once `wait()` has returned
the child's status, before `BrokerCrashed`. No pid enters the trace.

`InputRefused` is what the dispatcher records when it refuses a result
that answers no effect in flight. `StoreCommitStable`, `StoreFenceStable`,
`StoreFenceRefused` and `StoreResultReady` are hidden truth of the store: they judge a run and
are never an input. `FaultHit` names the operation and effect it stopped,
when there is one, and `HeldItemReleased` the fault whose command or
result a step handed over.

A record says what its emitter claims. Checking a trace as a whole, and
the assertion `broker_inputs_have_provenance`, is the oracle's work.

### The oracle and the generators of a campaign

A run manifest may name, apart from the lab binary, the `oracle` that
judges the campaign and the `generators` that wrote its inputs (V3-002).
Each is `{sha256, files}`: the files with their digest and size, in path
order and once each, and the digest of one `<sha256>  <path>` line per
file, as the contract digest is. Both readers refuse a digest that is
not that of the files listed, and files out of order (`evidence-mismatch`).

### Store snapshots

`InspectDurableState` writes one document of the format
`mqttiumd.store-snapshot` per checkpoint, and records it in the trace as
`DurableStateInspected`, cited by path, digest and size. A snapshot is
read from the store independently of the broker; it is evidence for the
oracle and never an input of the broker.

| Table | Rows, in the order of their key |
| - | - |
| `meta` | Store incarnation; the last opened epoch (every earlier one is closed) and the attempt that opened it; the revision frontier; the next session |
| `sessions` | Retained SessionId, ClientID bytes, revision, state, expiry policy and opening attachment OperationId. Current termination physically removes its row; `next_session` preserves non-reuse |
| `route_table` | Its revision, and each exact topic with its target sessions and their QoS |
| `receipt_frontiers` | At most 64 committed producer-origin guards, ordered by incarnation, epoch, owner; explicit operation/publication/payload boundaries, distinct from rejection receipts |
| `operations` | Receipts: OperationId, the exact canonical bytes of the recipe, the terminal decision with its content (commit facts, or the reason of a certain rejection) |
| `fences` | Identities fenced without a recipe: definitively not executable |
| `payloads` | PayloadId, length, digest, count of live obligations that refer to it |
| `publications` | PublicationId, the admission that created it, source session, topic, QoS, retain, PayloadId |
| `obligations` | DeliveryId (`publication_id`, `index`), target session and its revision, cause, effective QoS, phase |
| `inbound_exchanges` | ExchangeId, Packet Identifier, publication, phase; a released exchange has no row |
| `account` | Usage and limits of the one account of S0 |

Every table is present, even empty: an absent table is not an empty one.
What is volatile (a command in transit, a transaction in preparation, a
result not yet delivered, the control state of an opening) is not in a
snapshot; the trace shows it.

ADR 0027 adds compact receipt frontiers. A frontier is committed durable
non-execution knowledge, even while a bounded sweep leaves physical receipt
rows below it. It does not say that an old operation had no effect. Historical
recipes can be unavailable after collection; retained canonical bytes are still
compared. Positive live frontiers remain outside the existing fixture-based
qualifier. Empty frontiers and zero registration do not extend that scope.

Product events for Proposed ADR 0028 carry an explicit `puback` observation:
the full connection key, nonzero u16 Packet Identifier, PUBACK reason and
either null or the complete delivery/claim/frame target. The authoritative
boundary is runtime reader-channel dequeue and codec validation before the
owner-input queue. Reader-channel and socket bytes are upstream. Delayed
internal copies retain this association; a null target cannot acquire one
later. A historical target is readable descriptive evidence, not a format
error or permission to finish a current delivery. The optional
`source_observation_sequence` names an original observation within that
process; it does not establish wire causality or an ordering against event
`seq`. An optional envelope connection generation must agree with the nested
connection. These product system tests do not extend fixture qualification.

The revision of the route table is what the store writes; the oracle
never computes it. The store advances it at each `AddRoute`, so the
fixture of P1, whose one route has two targets, is at revision 2 in the
examples, the recipes and the traces of the corpus.

Rows are in the order of their key, numbers numerically, identities
component by component and bytes as bytes, so that two stores in the same
state write the same bytes. What a key member is comes from the schema,
never from its value: a topic whose bytes are all decimal digits is bytes,
and an empty topic is a key like another. A snapshot shows what the store holds, sound or not. The
reader checks its form only: 64-bit ranges, no row listed twice under its
key (`duplicate-name`) and rows in order (`rows-out-of-order`). An
obligation without its publication, or two admissions for one exchange, is
a finding the oracle asserts on, not a malformed document.

### Registry coverage

For each machine, state class and event class, the guard domain is the
product of the guard dimensions that the catalogue attaches to the event
class. Every point of that domain must be covered by exactly one rule. Two
rules on one point are an overlap: there is no implicit priority. No rule on
a point is a hole: an error in a `complete` registry, a listed note in a
`seed` one. A seed registry cannot support a PASS.

A rule describes the effects the step emits for the exchange its event
addresses. An answer held for the reception order of its connection
(record 0050) is not an effect of the step that holds it; the held answer
of another exchange that a step releases beside its own effects belongs to
that exchange, though the step needs room for it (guard dimensions
`answer_order` and `effect_capacity` of the catalogue). Coverage is
structural: that one rule covers a point does not establish that the owner
behaves as the rule says from every pre-state that maps to that point.

Coverage is a product of dimensions, so it is sized before it is
enumerated. A cell may have at most 4 096 guard points and a registry
262 144 over all its cells; the sizes are computed with checked arithmetic
and a wider registry is refused (`coverage-budget-exceeded`) before any
point exists. The catalogue schema bounds its lists as well.

For the machine `inbound_qos2`, `complete` also means checked fidelity
(record 0078). The registry checker of `mqttiumd-lab`
(`src/registry_check/`, gated by `tests/registry_check.rs`) steps the real
owner from its recovered state through the histories of one producer
session over two Packet Identifiers and successive connections, to five
actions (six on demand, `MQTTIUMD_REGISTRY_DEPTH=6`), in three profiles of
stage 1, and compares each step with the rule its guard point selects:
disposition, next state, required and forbidden effects. The guard point is
derived from a shadow model of what the checker supplied and what the owner
emitted, never from the owner's decision. The machine is `complete` only
while all of these hold:

- the list of known disagreements (`registry_check::gaps::KNOWN_GAPS`, keyed
  by rule, kind and cause) is empty;
- the shadow and the owner's stored data never diverge;
- no reachable pre-state selects an UNREACHABLE rule, and each UNREACHABLE
  rule is backed by a check the checker executes (a guard contradiction on
  every derived point, a state invariant on every reached state, or a
  profile exclusion that names its profile);
- every effect of a step belongs to the exchange its event addresses, or is
  the held answer of the one other exchange the shadow predicts the step
  releases (record 0050);
- the demand on the effect box is derived from the other guards, the profile
  and that predicted held answer only, and each probe runs one place short
  of it and with exactly enough.

The perimeter is stage 1: the events PublishQos2, Pubrel, ExchangeReplaced,
AdmissionResult, ReleaseResult and ReleaseWake in the eight states of the machine, and the
machine `release_continuation` of record 0074 beside it (the wake asked
while one is owed, and the steps of the continuation), checked by the same
rule. The deadlines of an operation and the reissue of a fenced release as
events of the registry, SUBSCRIBE and UNSUBSCRIBE and what they hold back
(the guard `publish_gate` is derived, but only its value `open` is
reached), a wake asked while none is owed, a fenced retry or control work
selected by the continuation, the end of a session, a store that collects
receipts, retires identities or bounds the room for its answers, and the
machine `command` are not checked yet.

### Results

A result is `provisional` or `qualifying`.

- A **provisional** result is a development document. It never carries
  PASS: a run whose checks all pass without the evidence below is
  INCONCLUSIVE.
- A **qualifying** result is offered as evidence. It names its scenario,
  manifest and trace by path, digest and size, and the contract digest. The
  files must exist with those digests, the contracts must be the ones in
  use, its faults must be exactly those of the scenario, its assertions
  exactly those of the scenario and those every run owes, and none of them
  may be out of scope.

Each entry of the assertion catalogue says whether `every_run` owes it.
`trace_complete` and `broker_inputs_have_provenance` are owed by every
run: a scenario cannot opt out of them by not listing them, and P1-02,
which is the text of the specification and lists only the first, owes
both (ADR 0003).

For both, the verdict must equal the one the assertions and injections
determine: FAIL if any assertion failed; otherwise INCONCLUSIVE if any is
inconclusive, an injection was not reached as announced, or nothing was
evaluated; otherwise PASS if all passed; otherwise OUT_OF_SCOPE.

This checks that a result is complete and consistent with what it cites,
not that its assertions are true. Recomputing them is the oracle's work:
see `../docs/reception/open-conditions.md`.

### Manifests

A manifest keeps apart `artifact`, what is certain about the binary that
ran (its digest and the build parameters captured when it was compiled),
from `checkout` and `tools_at_execution`, what was observed around it when
it ran. It does not claim that the binary was built from that checkout.

`modifications_sha256` is the digest of one `<content>  <path>` line per
path that differs from the revision or is untracked, in path order, where
the content is the SHA-256 of a regular file, `link:<target>` for a
symbolic link and `deleted` for a missing path. The list is defined by
paths: rename detection, external diff drivers and text conversions are
off, so a renamed file is one path gone and one path new, and the
user-level exclude file is ignored. What git itself considers modified
still applies: the `.gitignore` files of the tree, the exclude file of the
clone, and the file-mode and line-ending settings of the repository. The
contract files are listed once each, in path order, which is the order
their digest is defined by.

`artifact.built_from` is present only when the bench rebuilt the binary
from a source it keeps in the campaign (`run --rebuild`, record 0017):
`source` names that archive as a file of the campaign, by relative path,
digest and size, and `build` is the command that built it. It is the
bench's declaration that the binary which ran is the one this source
builds; `tools/check_campaign_binary.sh` checks it by building the source
again and comparing digests, outside the oracle. That a build on another
machine gives the same binary is not established.

## Example corpus

The examples and their index are derived: `../tools/build_corpus.py` writes
them, each invalid example being one edit of a valid document, and
`requirements.json` with them. Edit the tool, not the files; CI fails when
they are not up to date. Schemas, catalogues, the registry, the fixture and
scenario P1-02 are sources and are edited directly.

An invalid example must be refused **for its declared reason**: every
diagnostic carries the declared code and one sits at the declared pointer.
An example refused for another reason fails the suite, and so does a code
that no example exercises. Any other reader of these formats, starting with
the independent oracle, is expected to agree with `index.json`.

### Second schema reader

`../tools/check_schemas.py` reads the same schema files with the Python
`jsonschema` package, at the versions pinned in `../tools/requirements.txt`,
and must agree with `index.json` on everything a schema reader can decide,
including the pointer of each schema violation and the strict-parsing
codes. CI runs it.

It is not the independent oracle of lot L3: it reads no trace and no store
and repeats no semantic rule. A second reader of the semantic rules is an
open condition. Its strict parsing matches the Rust reader on the cases the
corpus holds, including `NaN`, a lone surrogate escape, an integer beyond
64 bits and the lexeme `-0`.

### Explicit bounded session lifecycle (Proposed0029)

ClientID is a reusable name; SessionId, opening OperationId and transport
generation retain separate identities. JSON snapshot/recovery fields `expiry`
and `opened_by` are optional only for historical fixture compatibility: omitted
means `Never` and null respectively. New emitters always carry both. SQLite
schema6 always persists and validates both; formats1--5 are refused before
write-affecting pragmas. `Terminal` session rows remain readable historical
format evidence, but current atomic cleanup removes them and never resets the
monotone `next_session` counter. A publication's historical producer SessionId
may outlive its row while obligations toward other destinations remain due.

Canonical format1 adds kind8 `SessionLifecycle`, leaving kind1--7 bytes
unchanged. Its OperationId precedes action0(Open) or1(Close). Open holds a strict
boolean Clean Start, policy0(OnDisconnect)/1(Never), an optional expected guard,
and a u16-length UTF-8 ClientID of1--65535 bytes without NUL. An optional
expected guard starts with a presence bit. Its contents are SessionId followed
by a strict opening-token presence bit and optional opening OperationId.
Close holds that exact guard and reason0(Disconnect),1(TransportLost),2(Replaced),
3(Startup) or4(PolicyRevoked, record 0079). No result loss authorizes a new request identity. Close is a
control; Open consumes the business window. The window remains1024; its
business threshold512 reserves512 positions for bounded continuation needs,
including detach and expiry controls for128 sessions.
Physical receipt quota8192/control reserve512 are unchanged.

Committed facts are `{kind: "SessionLifecycle", change: ...}`. Opened identifies
the durable session/revision, Session Present, policy, optional retired identity,
route revision and bounded cancelled inbound/delivery/route counts. Closed
identifies the cancelled session, route revision and cancellation counts.
Cancellations are not successful deliveries. Product `session_changed` carries
the original OperationId and the applied facts; an Open's attachment is this
OperationId. `session_refused` carries a negative CONNACK reason and no invented
SessionId. `session_cardinality` records bounded live/cleanup inventories without
historical ClientIDs. Only `command_submitted.details.expected_session` and
`session_changed.details.retired_session` admit null optional identities. Their
nonnull forms remain checked u64 strings; arbitrary null or object-valued
diagnostics are refused by the independent product reader. Current snapshot
examples emit explicit Never/null defaults, while a separate historical example
preserves omitted-field compatibility.

Absent CONNECT expiry means0. Clean Start0 may resume a persistent incarnation
and set policy0, retaining its business state until later closure. Clean Start1
creates a new incarnation. DISCONNECT may retain policy, set0, or request the
supported infinity value; CONNECT0 to nonzero DISCONNECT is Protocol Error0x82.
Finite intermediate intervals are represented by the Proposed0030 extension below. Ephemeral sessions
from a previous process are atomically terminated on actual epoch opening before
readiness. Duplicate opening replay does not repeat startup expiry.

The partial lifecycle registry describes product-system tests only. The fixture
qualifier refuses lifecycle receipts, new policies or attachments; decoding their
format is not independent qualification of session lifecycle behavior. Legacy
Never/null fixture inventories preserve their previous qualification scope.
Lifecycle transitions requiring takeover/control chaining reserve three effects;
the historical two-slot constructor minimum remains valid for old inputs only.

### Final lifecycle transport bounds and test controls

The product profile declares 32 `closing_input_slots`, 208
`frame_registration_slots` and 336 `terminal_input_slots`. Each of the 16
transports can retain four queued writes, one active write and eight terminal
write receipts: 16 x (4 + 1 + 8) = 208. The terminal-input lane also reserves
128 positions for an Outbox-sized set of synchronously refused effects:
208 + 128 = 336. These finite control/terminal lanes do not borrow the ordinary
128 input positions. They are bounds on retained work, not historical counters.
The reactor's pre-CONNACK staging retains at most one bounded packet per
transport (`pre_connack_packet_slots`); this gate lets the lifecycle input
progress while preventing later application packets from consuming the ordinary
owner queue. This is separate from the bounded reader channel and socket bytes
that the reactor has not yet collected.

Orderly shutdown waits for accepted work and for the ends it commits before
writer release, as long as they advance: it gives them up after
`mqttiumd_stop_timeout` (60 s by default) without a step, and says where it is
in `shutdown_progress` records. A zero-policy session with no Will to publish
is not ended by the stop: the next epoch opening erases it. The
`session_shutdown_completed` inventory reports the persistent sessions, those
that outlive the stop, and zero owner bindings. `shutdown_incomplete` with `code=pending_or_unknown`
retains phase Shutdown, the lifecycle-pending flag, bounded retired/in-flight/
closing counts and the original operation when a lifecycle is pending. It does
not claim certain rejection or complete cleanup. The older writer-deadline
shape (`code=writer_deadline`, `accepted_outcome=unknown`) remains readable.
These observations remain product-system facts, outside fixture qualification.

The following control-file catalogue is product-system instrumentation behind
`mqttiumd/test-hooks`, absent from the normal build. It does not add selectors
to the fixture-based fault catalogue or widen that qualifier. Capture controls
are consumed once, and each retains at most one copied fact. Replay controls
submit that exact existing observation to its real guard, not a new lookup by
ClientID. No captured fact creates an independent permission to emit.

| Control file | Retained or injected fact | Product observation |
| - | - | - |
| `capture-next-session-change` | The next applied lifecycle result, with its original OperationId, SessionId and optional transport generation | `session_change_copied` |
| `replay-session-change` | A retained copy of that same result enters the actual lifecycle result adapter; old results are refused as `stale_lifecycle_result` | `session_change_replayed`, followed by the applicable result or `session_change_ignored` |
| `capture-next-session-close` | An original transport close, retaining its confirmed SessionId, generation and optional opening token | `session_close_copied` |
| `replay-session-close` | That original generation's close enters the real closing-input lane | `session_close_replayed` |
| `hold-session-open-result`, `hold-session-close-result` | A genuinely committed result remains unknown to the owner, including same-operation resolutions, until the file is removed | `store_result_held` |
| `drop-next-session-open-result`, `drop-next-session-close-result` | One genuinely committed response is replaced with unknown knowledge; resolution retains its OperationId | `store_result_dropped` |
| `hold-work-pages` | At most 16 correlated successful reads are retained until release; typed read errors are not hidden by a retired destination | `work_page_held`, then its normal application or `work_page_ignored` |

Copied change observations require the original `operation`, `details.action`
(Opened/Closed) and `details.session`; a connection generation is optional.
Copied close observations require the original `connection` and
`details.session`; `operation`, when present, is the original opening token.
An absent legacy Admin attachment is represented by omission, never a fabricated
operation. These compact copied/replayed details are closed scalar shapes and
never contain a ClientID. All their durable/transport identity components retain
the checked u64 domain. Their format records which fact was injected; system
assertions separately decide whether the actual stale-event guard held.


### Finite session expiry (Proposed0030)

The product accepts every u32 Session Expiry Interval. Zero and infinity retain
JSON strings `OnDisconnect` and `Never`; finite values use `{"After": seconds}`
with seconds in1..4294967294. Legacy omitted policy/attachment/detachment remain
Never/null/null. A detached fact is `{operation: OperationId, deadline: u64|null}`;
the deadline is logical nanoseconds. Snapshot `meta.session_clock`, when present,
is `{reading: {domain: 64lowerhex, tick: u64}, logical: u64}`. Only one anchor is
stored. These are descriptive facts, not an extension of fixture qualification. Snapshot
readers deliberately accept well-formed but unsound combinations so that evidence
can describe corruption. Storage and core separately reject incoherent policy/
deadline combinations before cleanup.

Canonical kind8 preserves actions0/1 byte-for-byte and adds2(OpenAt),3(Detach),
and4(Expire). OpenAt replaces legacy policy encoding with0/1/2, where2 is followed
by finite u32 seconds, and appends logical `now`. Detach holds the exact opening
guard, that policy encoding and the original logical close observation. Expire
holds the guard, detached OperationId, a strict deadline-present bit and optional
u64 deadline, then logical `now`. All identity/presence booleans remain strict;
truncations, trailing bytes, finite aliases0/MAX and deadline overflow are refused.
The independent Python recipe reader decodes these bytes without product help.

Known `SessionLifecycle` facts add `Detached` with session, policy and immutable
detachment. Product `session_changed` uses actionDetached, session, policy,
`detached_by` and nullable deadline. An old attachment or timer cannot be retargeted
through ClientID. Same-operation reconciliation retains the original recipe/time.
OpenAt and conditional expiry share the writer order: a due Open cannot resume
expired state merely because timer processing is delayed. Attached sessions never
expire from their offline retention policy.

The Linux provider uses safe CLOCK_BOOTTIME, identified by boot UUID and verified
effective time-namespace offset. Unknown continuity creates a conservative new
domain anchored at committed progress; UTC never authorizes deletion. Same-domain
process downtime counts. Changed-domain unknown downtime does not. Previously
durable deadlines remain unchanged; startup detaches a previously attached finite
session from its first reliable new observation. Schema6 is explicit and old
formats are refused without reset or implicit migration.

One keyed timer per finite offline session, four due requests per reactor turn,
and at most one checkpoint in flight bound maintenance. A single anchor is
checkpointed every30s while such sessions exist. Commitment/scheduling delay is
additional; `session_clock_degraded` with code`checkpoint_late` and actual decimal
`age_ms` reports crossing31s. `session_timer_fallback` with `state` `entered`
and a `cause` reports that a session expiry owed on
`CLOCK_BOOTTIME` has no boot-time timer armed at it, and `state` `left` its end. `expiry_inventory` records finite_timers<=128,
checkpoint_inflight, queued<=128 and period_ms30000. `session_clock_checkpoint`
records logical/tick; the writer additionally records same_domain and
source`maintenance_commit`. Neither checkpoint allocates an operation receipt.

| Test point/control | Authority exercised | Observation |
| - | - | - |
| `session.detach.prepared`, `session.expire.prepared` | Actual SQLite writes before COMMIT | `barrier_hit` with exact OperationId and SessionDetach/SessionExpire |
| `session.detach.committed`, `session.expire.committed` | Actual COMMIT before result delivery | `barrier_hit` retaining that same operation |
| `hold-session-detach-result`, `hold-session-expire-result` | Hold authentic committed result and same-operation resolutions | `store_result_held` |
| `drop-next-session-detach-result`, `drop-next-session-expire-result` | Lose one authentic committed response, preserve uncertainty | `store_result_dropped` |

These product hooks remain feature-gated and outside the fixture fault catalogue.
A compiled mutation or process witness belongs to its own identified run. The
partial expiry registry, finite model and system tests do not qualify arbitrary
session time behavior through the fixture oracle.


### Hierarchical routes and options (Proposed0031)

`UpdateSubscriptions` keeps kind7 byte for byte for default options. Kind9 uses
that same operation type, with one options byte after each granted-QoS byte and
before the filter length. At least one entry must be nondefault; unsubscribe
entries must use default options. Legacy kind3 retains its exact-topic format.
The shared option domain is `{0,4,8,12,16,20,24,28,32,36,40,44}`: No Local,
Retain As Published and Retain Handling0/1/2, excluding QoS and reserved bits.
RAP/RH are retained facts in this non-retained profile, not a retained-store claim.

Snapshot route targets and recovered `Route` facts may carry integer `options`.
Omission means the historical default0. Writers omit0 so existing exact/default
traces keep their bytes; nondefault values are always explicit. The administrative
fixture remains default-only and refuses extra option fields. Literal filter
bytes remain the route key; removing a filter does not remove a different match.
SQLite schema7 is explicit; older formats are refused without mutation.

The independent Python reader decodes kind9 and validates filter/options grammar.
This is descriptive format support. Wildcard routes, nondefault options and all
subscription mutations remain outside the fixture-based qualifier; its historical
exact/default QoS2 campaigns keep their scope. New system routing receptions do
not become qualifying through this reader extension.

The product profile `tcp-hierarchical-pubsub-v1` advertises wildcard subscriptions
and No Local, with shared subscriptions and Subscription Identifiers unavailable.
The broker of today serves both (record 0031).
Six bounded startup capability fields fit within the event details limit40;
unknown fields remain subject to the existing bounded primitive representation.

### Durable zero-delay Will (Proposed0034)

The product profile `tcp-will-pubsub-v1` supports non-retained QoS1 Will,
with Will Delay absent or zero. The broker of today serves the delay and the
other Will properties (record 0034). SQLite schema10 is a new explicit format;
old formats remain refused without modification or implicit migration.
The separate reserve is 256 installed/pending intentions and 8 MiB of Will
bytes; topic and payload are of at most 65,535 bytes each.

Canonical format1/kind8 retains action subtags0–4 byte for byte. Action5
`OpenWillAt` carries clean-start, the existing expiry encoding, optional
expected session guard, u16-length ClientID, u64 logical observation and
one Will-presence boolean. A present Will has u16-length topic followed by
u32-length payload. Action6 `EndWill` carries the exact session guard,
expiry, original u64 closure observation and publication boolean.

New kind17 `WillPublication` carries OperationId, installing Open OperationId
(Will occurrence), the u64 instant of the publication, PublicationId, route revision, u16-length topic, PayloadId,
u64 payload length, the four u64 costs, then one u8 target count. Each target
contains SessionId, revision, u32 delivery index, effective QoS and cause.
There are at most16 targets, strictly increasing by SessionId with consecutive
indices; only live cause1 and effective QoS0/1 are valid. There is no inbound
MQTT Packet Identifier or fabricated inbound exchange. Retry and resolution
preserve all original bytes, including the fixed complete target set.

An optional snapshot `wills` array describes only Armed/Pending intentions,
in installing OperationId order. Absence means no intention rows. Each row
preserves its source SessionId, producer ClientID, topic and payload even
after the source session is removed. Published/cancelled intentions leave no
terminal Will row. `WillPublished` commit facts retain both `will_id` and
`publication_id`. Product events carry the immutable `will` identity and
bounded metadata; their installed/decided/admitted shapes forbid logging
Will topic or payload bytes. Snapshots remain descriptive evidence and can
show semantically invalid state; successful decoding is not a business verdict.

The independent reader understands actions5/6, kind17, the optional inventory
and commit facts. The fixture-based qualifier explicitly excludes Will
intentions/publications; this format support does not qualify Will semantics.
Historical K1/K2b/K3 retain their exact profile, reconstruction requirements
and source/oracle identities.

### Retained Will (Proposed0037)

Kind8 action7 has the body of action5 and requires the descriptor. It
declares `WillSpec.retain`. Kind18 has the body of kind17 followed by a u16
live RETAIN mask in big-endian order. Bit i is the frozen RAP decision for
canonical target i. Unused bits are invalid. Kind17 and kind8 actions0–6
keep their exact bytes. Retained Will admission and consumption of its intent
share the transaction that adds the live obligations and retained reference.

Snapshot `wills` entries can carry the boolean `retain`. Historical omission
means false. `will_admitted` can report the boolean `retained` without topic
or payload bytes. The separate loopback/mTLS SQLite profile versions are
12/13. The independent reader decodes both new tags. Neither the new layout
nor the system reception expands fixture-based qualification.

### Session owner and Will QoS of a Will-aware Open (Proposed0079)

Kind8 action8 is the only form of an Open that names the user owning the
session or carries a Will at QoS0 or2. It has the body of action5 up to the
u64 logical observation, then an owner-presence boolean and, when present, a
u16-length UTF-8 user name of at most1024 bytes without NUL (it may be
empty), then the Will-presence boolean; a present Will starts with its
retain boolean and its QoS byte (0, 1 or2), followed by the topic and
payload of action5. An Open without owner whose Will is absent or at QoS1
is encoded as action5 or7 and never as action8: an action8 with neither an
owner nor a Will at another QoS is refused (`noncanonical_open_will`), so
actions5 and7 keep their bytes. No owner means the one principal shared by
anonymous clients. The rejection reason `OwnerMismatch` (SQLite code6)
refuses an Open of a ClientID whose session belongs to another user before
any change; it answers CONNACK 0x87 (MQTT 3.1.1 return code5).
