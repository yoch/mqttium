# 0074 — A PUBREL short of capacity is consumed into a requested release (amendment of revision 1)

Status: **Accepted** (7 December 2026, by the project owner). Amends revision 1 of the
contracts in place, by one named amendment of the transition registry P1
([ADR 0004](0004-contract-revision-status.md)). Applies to `contracts/v1`
(`p1.catalog.json`, `p1.transitions.json`), `mqttiumd-core`, `mqttiumd-lab`
and `mqttiumd`.

## Context

The row `inbound_qos2.await_pubrel.pubrel.defer` handed back a PUBREL of a
known exchange at AwaitPubrel whenever its release could not be submitted
for lack of capacity (`DEFER`, next state AwaitPubrel, no effect). The
runtime then deferred the packet in its connection's order, behind every
packet already waiting.

That deadlocks with two clients. A holds the last exchange slot at
AwaitPubrel. B's QoS 2 PUBLISH waits for that slot at the head of the
deferred packets. A's PUBREL arrives while the release lacks effect slots,
the room for the answer of its `Persist`, or receipts: it is handed back and
deferred behind B's PUBLISH. When the capacity returns, the walk of the
deferred packets stops at B, which still waits for the slot that only A's
PUBREL frees, until B's capacity wait closes a healthy publisher. An input
that releases a held resource must not wait behind one that acquires it.
Among the thirteen DEFER rows of P1, only the PUBREL of a known exchange
shares the intake path of the packets that acquire what it releases.

The reply-room case had already been made to record the request
(`SlotState::ReleaseRequested`); effect and receipt pressure still followed
the row as written, so the cycle stayed open under them.

## Decision

The row is replaced by `inbound_qos2.await_pubrel.pubrel.request`.

| | Before | After |
| - | - | - |
| Row | `inbound_qos2.await_pubrel.pubrel.defer` | `inbound_qos2.await_pubrel.pubrel.request` |
| Cell, guard point | AwaitPubrel × Pubrel, `effect_capacity: insufficient` | the same |
| Disposition | `DEFER` | `TRANSITION` |
| Next state | AwaitPubrel | ReleaseRequested (new) |
| Required effects | none | none |
| Forbidden effects | `Persist`, `EmitPubcomp` | `Persist`, `ArmDeadline`, `EmitPubcomp`, `EmitPubcompNotFound`, `CloseConnection` |
| Witnesses, mutations | P1-19, MU-25 | P1-19, MU-25 |

The rule. For a known exchange at AwaitPubrel, a PUBREL whose release
cannot be submitted because of a temporary shortage (effect capacity,
reply room or receipts, alone or together) is consumed into one volatile
state, ReleaseRequested: no operation, receipt, `Persist`, deadline or
PUBCOMP is issued. A repeated PUBREL adds nothing. The release is submitted
once, by the ordinary path, when its wake finds the capacity back.
Immediate submission stays one step when it fits
(`inbound_qos2.await_pubrel.pubrel.release` is unchanged). A refused work
grant still hands the input back intact, before anything is planned. A
PUBREL for an unknown identifier stays an ordinary response, handed back
under effect pressure (`inbound_qos2.absent.pubrel.defer`).
`command.prepared.submit.defer` is kept: it governs the actual submission
of a command, which recording a request is not.

The catalogue gains the state class ReleaseRequested and the event class
ReleaseWake (the capacity-return wake of a requested release), and the
registry the rules of their cells, so that every guard point of every cell
still has exactly one rule (status `complete`):

| Cell | Rule | Disposition |
| - | - | - |
| ReleaseRequested × Pubrel | `release_requested.pubrel.repeat` | `TRANSITION` to itself, no effect |
| ReleaseRequested × PublishQos2 | `release_requested.publish.close`, `.publish.defer` | `CLOSE` / `DEFER`, as at ReleasePending |
| ReleaseRequested × AdmissionResult | `.admission_result.repeat`, `.rejected_stale`, `.contradiction` | as at ReleasePending |
| ReleaseRequested × ReleaseResult | `.release_result.stale`, `.release_result.current` | `IGNORE_STALE` / `UNREACHABLE`: no release was submitted |
| ReleaseRequested × ReleaseWake | `release_requested.wake.submit` (capacity sufficient) | `TRANSITION` to ReleasePending, `Persist` required, no PUBCOMP |
| | `release_requested.wake.defer` (capacity insufficient) | `DEFER`: handed back, nothing drawn, the request stands |
| Absent × ReleaseWake | `absent.wake.stale` | `IGNORE_STALE`: the requested exchange is gone |
| AdmissionPending, AwaitPubrel, ReleasePending × ReleaseWake | `*.wake.unreachable` | `UNREACHABLE`: a wake serves only a requested release |

The core decides it in one place, `Owner::records_release`: every
`CapacityNeed` but `Resource::Work`. The runtime asks for the wake when any
of the three resources comes back.

## Why

- The two-client sequence above is a cycle in which no capacity returning
  can break the wait; consuming the PUBREL removes the edge from the
  releasing input to the acquiring one.
- DEM-006 still holds: the input is applied, not lost. The obligation it
  creates is held on the exchange and discharged by the wake; nothing is
  partially applied and no resource is taken (P1-19).
- The state is volatile on purpose: nothing durable was issued, so after a
  crash the exchange is recovered at AwaitPubrel and the client, which has
  received no PUBCOMP, sends its PUBREL again. No wire or durable format
  changes.
- The alternatives were rejected: reserving capacity ahead does not cover
  reply room or receipts, nor several PUBRELs at once, and changes the row
  anyway; repairing the runtime alone is the split queue that did not
  converge; recording the limit closes a healthy publisher.

## The contract digest

Revision 1 is identified by the digest of its files (ADR 0004). This
amendment changes that digest. The previous digest is the one of the
contracts as they stood after the in-place change of the fenced-release
rule (`inbound_qos2.release_pending.rejected.prepare_again`, commit
`72ff5d73`), which had itself moved the digest without recording either
value. The values, before and after each change, are kept in the digest
ledger of `contracts/README.md`, outside the files the digest covers: a
record of an accepted decision is part of the requirement register, so it
cannot hold a digest that its own bytes change.

- Earlier receptions and results stay bound to the digest they name; they
  are evaluated only against those contracts.
- Qualifying evidence for the amended registry must be produced afresh
  under the new digest.
- Each later regeneration of the requirement register (`tools/build_corpus.py`)
  moves the digest too, and is recorded in the ledger by the same procedure.

The general freeze gate of ADR 0004 (changes by decision record until the
S0 reception, a new version after it) is not changed by this record; it is
a separate decision.

## Consequences

- The rule tests of the core cover each case: one effect slot short, reply
  room alone, receipts alone, several together, a repeated PUBREL, a refused
  work grant, and the wake that waits and then submits
  (`crates/mqttiumd-core/src/owner/release_requested.rs`). Two mutants
  (`tests/mutants/release-requested/`) break the recording and the wake.
- The runtime witness of the two-client sequence with effect capacity
  withheld runs on both writers
  (`crates/mqttiumd/src/runtime_tests/release_path.rs`).
- The runtime's close structure around a requested release, resource-typed
  wake bits and fairness among wakes are not part of this decision.
