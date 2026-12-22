# Wide fan-out admission and shard dirty barriers

`MWideFanout` models wide fan-out publications exceeding 1,024 post-filter
targets up to the runtime target cap (records 0065, 0066, and 0079): bounded
in-flight planning (at most two wide plans concurrently), whole refusal above
the runtime target cap before mutation, predecessor flush before standalone
wide commit, compact target-digest receipt duplicate checking, shard dirty
barriers and lease/cursor invalidation ordering on commit vs refusal vs unknown
outcome, and single queue-count release on expiry or policy purge.

It is specification-tier evidence for the proposed wide fan-out design; replay
tests will be added when wide fan-out is implemented.

## Questions

- Are at most two wide plans ever in flight concurrently? (`MaxTwoWideInFlight`)
- Is every wide admission flushed after ordinary predecessors and committed as
  a standalone transaction? (`StandaloneWideCommit`)
- When a wide outcome is unknown, do queue reservations and shard dirty
  barriers stay held until resolution settles? (`NoUnwindWhileUnknown`)
- On wide commit, are target inline-claim leases and scan cursors invalidated
  before the shard's dirty barrier is released? (`NoStaleLeaseAfterCommit`)
- Does a duplicate operation submission with mutated targets fail with a recipe
  mismatch while an identical retry returns the cached commit?
  (`DigestMismatchDetected`)
- Does `queued_messages` stay exact across reservations, refusals, completions,
  and expiry or policy purge without double-releasing? (`QueueCountExact`)
- Once all plans settle, are all committed obligations delivered or expired and
  all barriers and queue counts back to zero? (`TerminalDelivered`)

## Configurations

| Configuration | Scenario | Expected |
| - | - | - |
| `MWideFanout-repaired-two-in-flight.cfg` | 3 wide plans (cap 2 in flight), ordinary predecessor flush, over-cap refusal, full receiver skipping | all invariants hold |
| `MWideFanout-repaired-unknown-and-expiry.cfg` | 2 wide plans, unknown outcome and resolution, refusal unwind, identical and mutated duplicate checks, expiry single release | all invariants hold |
| `MWideFanout-mut-release-barrier-before-invalidation.cfg` | releases shard dirty barrier before invalidating target leases and scan cursors | `NoStaleLeaseAfterCommit` violated |
| `MWideFanout-mut-group-wide-with-ord.cfg` | submits wide admission without flushing ordinary predecessor | `StandaloneWideCommit` violated |
| `MWideFanout-mut-unwind-barrier-on-unknown.cfg` | unwinds reservations and barriers before resolution settles an unknown wide outcome | `NoUnwindWhileUnknown` violated |
| `MWideFanout-mut-skip-target-digest-check.cfg` | skips canonical target digest comparison on duplicate operation submission | `DigestMismatchDetected` violated |
| `MWideFanout-mut-double-release-queue.cfg` | decrements `queued_messages` both in expiry sweep and on expired-batch delivery | `QueueCountExact` violated |

## Running

From `mqttiumd/`:

```bash
python models/check_models.py
python ../tools/formal/run_tlc.py --models-dir models/wide-fanout
```

## Correspondence

| Model action | Code | Replay |
| - | - | - |
| `QueueOrd` | Coordinator queues an ordinary publication targeting a sharded session and reserves queue count (`Owner::plan_admission`). | to be written with wide fan-out |
| `StoreCommitOrd` | Store writer flushes and commits the ordinary predecessor batch ahead of any wide transaction. | to be written with wide fan-out |
| `ApplyOrdReply` | Coordinator steps ordinary commit facts and notifies the delivery shard (`ShardPool::notify_dirty`). | to be written with wide fan-out |
| `AttemptOverCap` | Wide candidate exceeding the runtime target cap is refused whole before any reservation or store write. | to be written with wide fan-out |
| `PlanWide` | Coordinator plans at most two concurrent wide admissions, reserves non-full target queue counts, and installs generation-tagged shard dirty barriers before commit. | to be written with wide fan-out |
| `SubmitWide` | Coordinator submits the wide admission alone after flushing ordinary predecessors. | to be written with wide fan-out |
| `StoreCommitWide` | Store executes the standalone wide transaction and writes the compact target-digest receipt. | to be written with wide fan-out |
| `ApplyWideReply` | Coordinator settles commit (invalidating leases and scan cursors before releasing dirty barriers), refusal (unwinding once), or unknown (retaining reservations and barriers). | to be written with wide fan-out |
| `ResolveWide` | `Effect::ResolveAndFence` settles an unknown wide outcome using durable receipt facts. | to be written with wide fan-out |
| `SubmitDupSame` | Duplicate operation submission with identical canonical targets matches the stored digest receipt and returns cached facts. | to be written with wide fan-out |
| `SubmitDupMutated` | Duplicate operation submission with mutated targets fails digest comparison with recipe mismatch. | to be written with wide fan-out |
| `ExpireObligation` | Message expiry or policy purge removes an unclaimed wide obligation and queues an expired-delivery notice without releasing queue count early. | to be written with wide fan-out |
| `DeliverMessagesExpired` | Coordinator applies `Input::MessagesExpired` and releases `queued_messages` once per removed obligation (`reload.rs`). | to be written with wide fan-out |
| `ShardScan` | Delivery shard rescans from the store after its dirty barrier is released and loads committed wide obligations. | to be written with wide fan-out |
| `ShardFinish` | Delivery shard finishes a delivered obligation and releases its queue count once. | to be written with wide fan-out |
| `ShardPublishLease` | Delivery shard republishes `InlineClaimLease` eligible once unbarriered and caught up (`DeliveryShardWorker::try_publish_lease`). | to be written with wide fan-out |
| `Done` | Quiescent state once all admissions, resolutions, scans, expiries, and deliveries complete. | none |
