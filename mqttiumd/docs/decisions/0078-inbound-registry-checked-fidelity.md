# 0078 — The inbound QoS 2 registry states what the owner does, and `complete` means checked (amendment of revision 1)

Status: **Accepted** (8 December 2026, by the project owner). Amends revision 1
of the contracts in place, by one named amendment of the transition registry
P1 ([ADR 0004](0004-contract-revision-status.md)), for the machine
`inbound_qos2` only. Applies to `contracts/v1` (`p1.catalog.json`,
`p1.transitions.json`), the catalogue schema
(`contracts/schema/v1/catalogs.schema.json`), `contracts/README.md` and the
registry checker of `mqttiumd-lab`. The owner of the core
(`mqttiumd-core`) is unchanged: one data-only field is added to a hidden
probe the checker reads.

Amended 26 December 2026, by the project owner (the line Detached: a
connection that has not carried the packet gets no answer).

## Context

The registry P1 was `complete` in one sense only: every guard point of every
cell selects exactly one rule (`mqttiumd-lab validate`). Whether the rule it
selects describes what the owner does was never executed. A mechanical
checker (`crates/mqttiumd-lab/src/registry_check/`, gated by
`tests/registry_check.rs`) now does: from the recovered owner it explores the
histories of one producer session over two Packet Identifiers and successive
connections, derives the guard point of every probe from a shadow model of
what it supplied and what the owner emitted (never from the owner's
decision), steps the real owner and compares its disposition, next state and
effects with the row. It found 44 disagreements, row by kind, in nine causes.
An adjudication of each cause against the accepted records found the owner
right in all nine: the registry lagged decisions already taken (records
0001, 0013, 0050, 0061, 0071, the direct-accept deadline of commit
`55bb8366` and its model `M1aAccept`). No core defect was found.

The capacity line's record 0074 (as amended on 7 and 8 December 2026)
repairs the same gaps for the cells it touches, in a registry that has not
landed on the integration branch yet. Its guard names and wording are reused
here verbatim for the constructs both registries share, so that its port
merges without the same rows being written twice differently.

## Decision

**One named amendment.** For the nine causes the registry is amended to the
owner's behaviour; no owner behaviour changes.

| Cause | What the owner does | Amendment |
| - | - | - |
| Stale contradiction | A late result of an operation it retains as ended that contradicts how it ended stops it, whatever the slot of its identifier holds now (DEM-010, V3-003) | `history` (`consistent`, `contradictory`), verbatim from record 0074; `.contradiction` (FAULT) at Absent and AdmissionPending, the rows of record 0074 at AwaitPubrel and ReleasePending |
| Correlation | A result that names an effect the operation never answered is absorbed; a commit whose facts are not the recipe's is a fault (ADR 0001, DEM-010) | `correlation` (`answered`, `unanswered`), verbatim from record 0074; `.unanswered` (IGNORE_STALE) before every other rule of a result |
| Held answer | The answer of an admission behind an earlier unanswered PUBLISH of the connection is held, with nothing emitted (record 0050) | `answer_order` (`first`, `preceded`), verbatim from record 0074, on AdmissionResult too; the state classes AnswerHeldAccept and AnswerHeldRefusal; `.committed.hold`, `.rejected.hold` and their DEFER rows |
| Held resend | The PUBREC sent again at AwaitPubrel behind such a PUBLISH is held; the exchange keeps its right to PUBREL (record 0050) | the state class AnswerHeldResent; `.await_pubrel.publish.replay_held` goes there and needs no place of the box |
| Detached | With no current connection, or a current one that has not carried the packet to answer, a finished admission or release is reconciled with no frame and no place of the box (ADR 0001) | `session_connection` (`attached`, `detached`); `.committed.detached`, `.rejected.detached` at AdmissionPending, `.committed.detached` at ReleasePending |
| Admission limits | A fresh PUBLISH is closed for a limit it can never meet and handed back for one that comes back, whatever the box (record 0061, DEM-006, V3-007) | `admission_limits` (`ok`, `temporary`, `permanent`); `.absent.publish.limit_defer`, `.limit_close`, `.limit_close_defer` |
| Bystander room | A step that releases the held answer of another exchange needs a place for it too, or is handed back whole (record 0050, DEM-006) | the clause of record 0074 in `effect_capacity: sufficient`, verbatim; `.admission_pending.publish.defer`, verbatim |
| Kept fenced release | A further result of a release refused as fenced is judged as a late answer of a finished operation (record 0013, line 4; record 0071) | `terminal_answer` (`awaited`, `retained`) and its rows, verbatim from record 0074 |
| Unknown arms the deadline | Under a store adapter that answers every `Persist` when it accepts it, the first unknown answer arms the first resolution deadline, which needs a place of the box (commit `55bb8366`; `M1aAccept`) | `deadline` (`armed`, `unarmed`); `.unknown.keep` forbids `ArmDeadline`, `.unknown.arm` requires it, `.unknown.arm_defer` |

Where the wording of record 0074 names constructs of the capacity line that
are not on the integration branch (the guard `publish_gate`, the state
ReleaseRequested, receipt maintenance), they are left out; the rest of each
reused definition and row is word for word. Two rows of record 0074 are
refined, as its own consequences allow: on the integration branch a held
repeat at AwaitPubrel releases no held answer of another exchange, so
`.await_pubrel.publish.replay_held` goes to AnswerHeldResent with no capacity
split, and the bystander shortage of a repeat is a row of AnswerHeldResent
(`.answer_held_resent.publish.defer`), where the owner releases held answers.
A PUBREL on a held acceptance or refusal is the protocol error it is at
AdmissionPending, but the close it plans ends the connection that carried
the held answer: the acceptance is then taken as sent (AwaitPubrel), the
refusal ends the exchange (Absent), as at any close of that connection
(record 0050).

ReleaseResult now has nine guard dimensions, one more than the catalogue
schema allowed an event class (`contracts/schema/v1/catalogs.schema.json`).
The bound becomes twelve: twelve two-valued dimensions are the 4 096 points
a cell may have, and the coverage budget, computed before any point exists,
still refuses a wider cell.

The machine `inbound_qos2` has seven state classes (Absent, AdmissionPending,
AnswerHeldAccept, AnswerHeldRefusal, AnswerHeldResent, AwaitPubrel,
ReleasePending) and 124 rules over 10 934 guard points; 15 rules (3 472 points) are
UNREACHABLE, each backed by something the checker executes.

**`complete` means checked, for `inbound_qos2`.** For this machine the status
`complete` of the registry states both:

1. *Structural completeness*: every guard point of every cell selects exactly
   one rule (`mqttiumd-lab validate`), as before.
2. *Checked fidelity*: `tests/registry_check.rs`, which CI runs, passes with
   - an empty list of known disagreements (`registry_check::gaps::KNOWN_GAPS`
     is `&[]`); an intentional change of the owner's behaviour amends the
     registry in the same change;
   - no divergence between the shadow model and the owner's stored data, in
     every profile of stage 1 (an S0 store, the same with one QoS 2 exchange
     per session, and a store that answers on acceptance);
   - no reachable pre-state selecting an UNREACHABLE rule, and every
     UNREACHABLE rule backed by an executable check: a guard contradiction
     checked on every derived point, a state invariant checked on every
     reached state, or a profile exclusion that states its profile;
   - no unattributed effect: every effect of a step belongs to the exchange
     its event addresses or is the held answer of the one other exchange the
     shadow predicts the step releases (record 0050);
   - a demand on the effect box derived from the other guards, the profile
     and the predicted held answer alone, never from what the owner did, and
     each probe stepped on both sides of it (one place short, and exactly
     enough).

The list of known disagreements is keyed by rule, kind and cause, the cause
assigned by the checker to each disagreement it finds: a new cause cannot
hide under a listed rule and kind.

**Perimeter.** Stage 1 covers the events PublishQos2, Pubrel,
AdmissionResult and ReleaseResult in the seven states, for one producer
session over two Packet Identifiers, its connection closed and resumed, to a
bound of five actions after the recovered start (six on demand). It does not
cover yet: the deadlines of an operation (`ResultTimeout`) and the reissue of
a fenced release by its deadline as events of the registry (the checker
steps them only to reach states); SUBSCRIBE and UNSUBSCRIBE and what they
hold back; the release continuation and the requested release of record
0074, which land with its port; the end of a session (`slot.retired`); a
store that collects receipts or retires identities; and the machine
`command`. Each later stage extends checked fidelity under the same rule:
`complete` with an empty list.

## The contract digest

The amendment changes the digest of revision 1, and the requirement
register regenerated with this record changes it again. The series of
commits that applies the amendment is integrated as a whole: the digest
ledger of `contracts/README.md` has one row for it, from the digest before
the first commit to the digest after the regeneration of the register.

- Earlier receptions and results stay bound to the digest they name.
- Qualifying evidence for the amended registry must be produced afresh
  under the new digest.

## Consequences

- `tests/registry_gaps.rs` keeps one reproducer per cause, each now a
  positive test: the owner's step and the row the registry selects for it
  agree.
- The checker's probe `RawExchangeState::AnswerHeld` carries `refusal`
  (data only, `#[doc(hidden)]`).
- When the capacity line is ported, its rows of ReleaseRequested,
  `publish_gate` and the release continuation join this registry and its
  checker; a bystander shortage after a PUBREL served at AnswerHeldResent is
  handed back there (`.answer_held_resent.pubrel.defer`), not recorded as a
  requested release, unless the port changes the owner and this row with it.
