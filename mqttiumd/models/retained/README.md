# Retained ownership and frozen replay

`MRetainedOwnership` is a small finite specification model for Proposed
[ADR 0032](../../docs/decisions/0032-durable-retained.md). It checks the distinction
between a current retained reference and already admitted recipient references,
frozen replay versions, producer disappearance and replay-command retirement.
Existing models and configurations are unchanged. This is not a Rust/SQLite
refinement, a real crash experiment or an independent-oracle qualification.

```bash
# Repository root, with the pinned tools:
python tools/formal/run_tlc.py --models-dir mqttiumd/models/retained --list
python tools/formal/run_tlc.py --models-dir mqttiumd/models/retained
cd mqttiumd
python models/check_models.py
python -m unittest discover -s models -p 'test_*.py'
```

## Finite workload and ownership

There is one exact topic and two immutable value/payload versions, V1 and V2.
The version numbers are labels, not concrete PublicationSeq values. Initially,
the topic retains V1 and an independently persistent recipient B is still owed
a live V1 delivery. V1 therefore has two references: one retained reference and
one recipient reference. The producing session still exists, but owns neither
of those references merely by being their source.

`Replace` admits V2 and changes the topic's one retained reference atomically.
It adds V2's reference and removes only the old retained reference. If V1 is
still owed to B or a replay recipient, its payload remains alive and charged.
`Clear` removes only the current retained reference and leaves the topic empty.
It does not create a retained zero-byte value. Distribution of the clearing
publication's empty live payload is a separate product/store test obligation,
not another retained version in this model. Ordinary RETAIN0 publications also
remain outside the modeled mutation actions: they cannot change this slot.

`references` is an explicit account updated by the individual ownership deltas.
`ReferencesExact` independently recomputes its required value from the retained
slot, B's outstanding live delivery and each outstanding replay. `payloads` is
the physically retained payload inventory; `PayloadLifetimeExact` requires
exactly the versions that still have a responsibility. Replacing the slot or
ending the producer cannot free bytes still owed elsewhere. `FinishOther` and
`FinishReplay` each return their own reference once; their guards prevent a
second completion from returning it again.

The fixed arrays name a finite workload. Absent cells have no modeled object
cost and are not proposed historical arrays in the product. There are at most
two payload objects and six simultaneous references, including an intentionally
broken duplicate replay. The production byte/topic/reference quotas and checked
preflight allocation remain concrete implementation obligations.

## Replay selection, uncertainty and collection

One subscription operation has two ordered, eligible RH0 filter occurrences
matching this topic for recipient A. Its reserved publication-identity range is
abstracted by four positions: the selected occurrences use positions 1/2 and
positions 3/4 are an unused tail. The real contract reserves at most 256; this
finite workload exercises the distinction between materialized and unused
identities, not the numeric range arithmetic or global sequence allocator.
The two replay occurrences remain separate even though they share destination,
source retained version and immutable payload.

`SubmitReplay` does not freeze the retained value. `CommitReplay` selects the
current slot in the actual atomic durable order. Thus a replacement that wins
before this commit may legitimately select V2, while a later replacement must
leave an admitted V1 replay untouched. An empty slot selects no replay and still
commits an operation whose identity range cannot become executable again.
Every selected replay stores its own source version. `FrozenReplay` compares
that stored version to its selection-time history until its own terminal action.
It also detects recreation of a terminal/unused occurrence.

The successful store commit initially leaves the result `unknown`. Nothing
about delayed/lost delivery reruns selection. `ResolveSameOperation` supplies
terminal knowledge of that original operation, and `ConsumeResult` applies it.
`CollectReceipt` is possible only after consumption. It removes the detailed
receipt and establishes the compact retired guard; it does not remove current
retained or recipient responsibilities. `RepeatRetiredReplay` must then remain
a no-op even if the slot changed or earlier deliveries finished. The mutation
materializes the formerly unused tail and increments the command's execution
count, reproducing the danger of treating a collected receipt as permission.

`ProducerDeath` represents explicit destruction of the producing session. It
changes no retained pointer or recipient reference. `lastWrite` records which
retained mutation last committed, and `RetainedIndependentOfProducer` requires
the current slot to follow that mutation rather than producer liveness.

No Local eligibility, RAP, RH1/RH2, wildcard matching and per-filter result order
are not reimplemented here. Both replay occurrences are already eligible.
Concrete tests must additionally check original publisher ClientID preservation
after source deletion, ordered repeated RH steps, replay RETAIN1 irrespective
of RAP, and live overlap's agreed eligible-contribution aggregation. The existing
routing model checks the matching/No Local reduction boundary. This model makes
no stronger claim about identity lookup after source-session reuse.

## Crash and proof boundary

The recovery configuration permits one `Crash`/`Recover` pair. A process cut
loses availability, not committed retained values, reference accounts, replay
records or receipt authority. Recovery reconstructs that same business state.
Atomic persistence and the concrete epoch/recovery protocol are assumptions,
not proved by making durable variables unchanged in these actions. Genuine
same-file process cuts and typed recovery failures remain separate tests.

One live responsibility is initialized, and each retained mutation occurs at
most once. There is one replay operation, one repeated old command and at most
one process loss. No fairness, timeout bound or universal liveness is assumed;
`Idle` permits no progress. Verifier-only `frozen`/`finished` histories record
selection and legitimate termination; normal mutation/selection guards do not
consult them. `lastWrite` and `executions` likewise check authority rather than
providing a product history table.

## Expected outcomes

| Configuration | Expected result |
| - | - |
| `safety` | All seven invariants pass over replacement, clear, replay selection/finishes, unknown results, receipt collection and producer destruction. |
| `recovery` | The same invariants pass with one abstract process loss and recovery. |
| `mut-free-old-payload` | `ReferencesExact` fails when replacement frees the old payload despite another recipient still owning it. |
| `mut-retarget-replay` | `FrozenReplay` fails when replacement rewrites admitted replay records to the new retained version. |
| `mut-reexecute-retired` | `NoReexecution` fails when replay of a collected operation materializes its previously unused reserved identities. |
| `mut-producer-ownership` | `RetainedIndependentOfProducer` fails when destroying the producer clears the retained reference. |
| `reach-ownership` | `NoOwnershipWitness` is intentionally violated after receipt collection, replacement and producer destruction while B and both admitted V1 replays still own V1, and the topic independently retains V2. |
| `repaired-inline-clears-stream` | Starting with a stale paged `replay_streams` row and one crash, inline `RH=0` replay clears the stale stream atomically while keeping `CountersMatchTables` (`used_retained`, `used_retained_bytes`, `used_publication_bytes`) exact. |
| `mut-stale-paged-on-inline-restart` | `NoStaleStreamDuplicate` fails when inline `RH=0` replay leaves an existing `replay_streams` row behind, allowing duplicate replay. |

Each negative configuration must fail its exact declared invariant. Parsing,
compilation, timeouts, other invariants and incomplete exploration are not
successful detections. These are specification mutations, separate from
compiled product mutations and system-client reception.

## Paged replay: configurations

`MPagedRetainedReplay` models the paged replay. Its deliveries have one order,
`(order_rev, publication, idx)`; nothing in the owner says when it applies.

The owner decides by the copies it holds in memory, and the store has those of
a page first. Until the scan that follows a page has ended (`EndScan`) the
owner cannot tell that none is left, so it does two things only after it: ask
for the next page, when fewer sendable copies than the limit remain, and let
live QoS 0 go. The rule for live QoS 0 is that of
[`../qos0-hold`](../qos0-hold/README.md): the commit of the SUBSCRIBE raises the
key of the session to the cutoff of its stream, and the lane is closed until the
reads have passed the key and no sendable copy in memory is unsent. The reads
have passed it once no stream is active, no page is in flight, and the scan that
follows the last page has ended.

| Configuration | Expected result |
| - | - |
| `repaired-inline-disconnect` | An inline claim made before the SUBSCRIBE, its answer known at any later point or resolved from a receipt, with a disconnect and a crash: every invariant passes. |
| `comparison-inline-read-again` | The same, the claim resolved from a receipt being read again from the store: the order holds, and [`../delivery-order`](../delivery-order/README.md) shows that the claim can wait for ever. |
| `repaired-safety-overlap`, `repaired-safety-restart` | Two overlapping filters, a restarted replay and UNSUBSCRIBE: every invariant passes. |
| `repaired-full-reboot`, `repaired-excess-ops`, `repaired-liveness-full`, `repaired-liveness-quarantine`, `repaired-liveness-hidden` | The held live message is delivered on a full store, after a reboot, and past a hidden topic. |
| `repaired-qos0-quarantine` | A parked live QoS 0 message leaves although a copy stays quarantined. |
| `repaired-qos0-hold` | A live QoS 0 message at any point of two replays and an UNSUBSCRIBE: it leaves after the copies, and it leaves. |
| `mut-hold-ends-before-the-scan` | `Qos0Order` fails: the last page is committed, its copy is not in memory, and nothing holds the live QoS 0 message. |
| `mut-page-before-the-scan` | `PageAskedWithRoom` fails: the copies of the page before are not counted. |
| `mut-inline-claim-without-revision` | `GhostMonotoneOrder` fails: a claim without a place in the order is sent again before the message sent ahead of it. |
| `mut-resend-by-publication` | `GhostMonotoneOrder` fails: a replay copy, of a greater publication, follows a newer live message. |
| `mut-hold-counts-quarantined` | `LiveQos0Delivered` fails: the replay hold counts a quarantined copy, which never leaves. |
| `mut-refused-page-on-full-store`, `mut-gate-counts-quarantined`, `mut-compare-uncharged-accounts` | `HeldLiveDelivered` fails. |
| `reach-inline-resent` | A claim made before the SUBSCRIBE and sent before the disconnect is sent again, and a retained value of the replay follows it. |
| `reach-late-receipt` | A replay copy is loaded while the claim made before the SUBSCRIBE has no answer. |
| `reach-hold-for-scan` | The scan alone holds a live QoS 0 message: no stream, no page in flight, no copy in memory. |
| other `reach-*` | The situations of the liveness properties occur. |

## Correspondence

The sidecar stays `specification` and `tests: []`; no exact TLC-to-Rust trace
refinement is registered. The following replay column identifies implementation
obligations rather than claiming this model-only lot executed them.

| Model action | Implementation predicate | Replay |
| - | - | - |
| `SubmitReplay` | Freeze one canonical subscription request and reserved causal range before persistence; uncertainty keeps that request identity. | Canonical replay recipe and operation-correlation tests. |
| `CommitReplay` | In one store cut, evaluate ordered eligible filter occurrences against the retained inventory, delete any stale `replay_streams` row for the filter, and create distinct immutable replay publications/deliveries. | Both-store ordered RH/overlap/frozen-version tests and commit barriers; stream-clear test to be written with paged retained replay. |
| `ServeStaleStreamPage` | A pre-existing paged `replay_streams` row may complete before an inline restart, but must not survive after inline `CommitReplay` to emit a duplicate copy. | to be written with paged retained replay |
| `ResolveSameOperation` | Return the original committed replay result without reading the latest slot as a new selection. | Authentic held/lost subscription-result reception. |
| `ConsumeResult` | Known correlated result is applied before confirmation/retirement. | Owner projection/SUBACK and receipt-hole tests. |
| `CollectReceipt` | Detailed receipt collection preserves independent retained/delivery state and closes the entire reserved identity range. | Both-store collection/range non-reexecution tests; detailed frontier mechanics remain in the receipt model. |
| `RepeatRetiredReplay` | A retired old operation cannot materialize an unused identity or repeat its former work. | Repeated operation/range tests after physical receipt removal; `mut-reexecute-retired`. |
| `Replace` | Replace the topic's one reference while preserving old payloads still referenced by live or replay recipients. | Atomic net-capacity and old-value-drain tests; free-old/retarget mutations. |
| `Clear` | Remove the exact topic's retained reference; previously admitted obligations remain independent. | Retained clear plus pending-other-recipient tests; live empty-message forwarding is separate. |
| `ProducerDeath` | Session destruction does not own retained state or responsibilities toward other sessions. | Loaded producer/session termination with retained and queued work; producer-ownership mutation. |
| `FinishOther` | Return only B's committed delivery reference. | Existing guarded Finish/consume accounting and last-reference tests. |
| `FinishReplay` | Each distinct replay's own durable terminal action returns its reference exactly once. | Replay QoS0 consumption and QoS1 Finish tests; network-emission permission remains outside this model. |
| `Crash` | Committed retained/replay/receipt facts survive a real process loss. | Separate product/store SIGKILL witnesses; the model assumes atomic storage. |
| `Recover` | Reconstruct the same current value, frozen work and ownership accounts. | Typed recovery/inventory and same-file restart tests. |
| `Idle` | No assumed fairness, bounded scheduling or permanent availability. | Every configuration; finite system evidence retains its own scope. |
| `SubscribeF1` | Paged SUBSCRIBE spills filter 1 to `replay_streams` with `cutoff_rev`; the rows of before it, an inline claim without its answer included, keep their place in the one order `(order_rev, publication, idx)`. | to be written with the paged replay |
| `AdmitPreInline` | A caught-up session claims a live message inline: the owner holds its row, bytes included, before the answer of its commit, placed after every row it holds (the greatest `order_rev` in memory, its own publication), without advancing `known_through`. | to be written with the paged replay |
| `AnswerInline` | The answer of the commit reaches the owner, possibly after the SUBSCRIBE and its pages: the claim is sent from memory, in its place. | to be written with the paged replay |
| `ResolveInline` | The answer was lost and a receipt, which carries no revision, resolves the outcome: the claim is sent from memory, in its place. | to be written with the paged replay |
| `AdmitPreFallback` | Non-inline live fallback committed after an inline claim and before SUBSCRIBE, awaiting `read_work`. | to be written with the paged replay |
| `LoadWorkPage` | Store `read_work` scans `obligations_by_target_order` up to the active frontier, loading visible obligations with their durable `order_rev`; a row that is in memory keeps the one it has. | `a_page_that_brings_bytes_back_keeps_the_key`, to be written with the paged replay |
| `EndScan` | A scan begun after a page has ended: every copy of the page is in memory (`Connections::complete_page`). | `the_end_of_a_stream_reads_from_the_start`, to be written with the paged replay |
| `SubscribeF2` | Overlapping filter 2 creates a second durable stream in frontier order. | to be written with the paged replay |
| `SecondSubscribeF1` | Repeated RH=0 SUBSCRIBE restarts `(session, filter)` at the new `cutoff_rev` from the first topic. | to be written with the paged replay |
| `UnsubscribeF1` | UNSUBSCRIBE deletes `replay_streams(session, filter)` atomically with `routes` (MQTT-3.10.4-2). | to be written with the paged replay |
| `ReplaceRetained` | Retained replacement writes `stored_rev = R_commit` and deduplicated live delivery. | to be written with the paged replay |
| `AdmitLive` | Live admission writes `order_rev = R_commit`, waiting behind active stream frontiers. | to be written with the paged replay |
| `PlanReplayPage` | Owner plans at most one page per session, once the copies of the page before are in memory, gated on the sendable ones, retrying a single-copy page after capacity refusal. | `quarantined_copies_do_not_close_the_gate`, `a_refused_page_is_asked_again_with_one_copy`, to be written with the paged replay |
| `CommitReplayPage` | Store checks `expected_cutoff_rev` and route, walks bounded trie nodes, allows a single-copy page on a full store when no sendable replay copy is held, and advances `after_topic`. | to be written with the paged replay |
| `SendNext` | Owner claims (without comparing an uncharged references account) and sends sendable obligations in the order `(order_rev, pub)`, always; a claim without its answer holds the rows after it. | to be written with the paged replay |
| `WriteReceiptUnderExcess` | Store writes a receipt (0 references, +1 receipt slot) while over budget without comparing the uncharged references account. | to be written with the paged replay |
| `WriteFenceUnderExcess` | Store writes a fence (0 references, +1 receipt slot) while over budget without comparing the uncharged references account. | to be written with the paged replay |
| `AdmitLiveQos0` | Live non-retained QoS 0 parks in the session queue from the commit of the SUBSCRIBE until a scan begun after the last page has ended and no sendable copy in memory is unsent, else sends directly (record 0063). | `live_qos0_waits_for_the_copies`, to be written with the paged replay |
| `DrainParkedQos0` | Clearing the QoS 0 hold condition marks the outbound lane ready and drains parked live QoS 0 messages even with a copy quarantined by a reboot. | `a_quarantined_copy_does_not_hold_qos0`, to be written with the paged replay |
| `AckDelivery` | Finished delivery frees its reference. | to be written with the paged replay |
| `Disconnect` | Transport loss returns unacknowledged sent copies to queued for resend on reconnect. | to be written with the paged replay |
| `Reconnect` | Session resumes on a fresh connection without losing durable streams or replay order. | to be written with the paged replay |
| `Reboot` | Restart in a new monotonic clock domain quarantines expiring copies from the prior boot (record 0033). | to be written with the paged replay |
