//! The disagreements between the registry and the owner that are known and
//! classified. Each entry names the row, the kind of disagreement and the
//! cause its occurrences come from, which the checker assigns to every
//! disagreement it finds ([`cause`]): a disagreement of a listed row and
//! kind but of another cause is not listed. The checker fails on any
//! disagreement not listed here and on any entry that no longer disagrees:
//! the list only shrinks, and each repair of a row or of the owner removes
//! its entries. A machine whose list is empty agrees with the owner
//! wherever the checker explores it.

use super::check::{Class, Derived, Kind};
use super::world::{Action, OutcomeChoice};

/// Why the owner and a row disagree.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum Cause {
    /// A result of an operation the owner retains as ended, which
    /// contradicts how it ended, stops the owner (`Owner::judge_late_result`)
    /// whatever the slot of its Packet Identifier holds now; the rows of
    /// stale or repeated results say it is ignored.
    StaleContradiction,
    /// A result of the awaited operation that names an effect the
    /// operation never answered is absorbed, and a commit whose facts are
    /// not those of the recipe stops the owner (`Owner::plan_result_change`,
    /// `Owner::judge_late_result`). No guard of the catalogue tells these
    /// apart from a result that answers the operation's own effect.
    Correlation,
    /// The answer of an admission (PUBREC, or its refusal) waits behind an
    /// earlier unanswered PUBLISH of the same connection (record 0050):
    /// the step emits nothing, needs no box slot, and leaves the exchange
    /// in `AnswerHeld`, which has no state class.
    HeldAnswer,
    /// The PUBREC sent again for a PUBLISH on AwaitPubrel waits likewise
    /// behind an earlier unanswered PUBLISH: nothing is emitted, no slot is
    /// needed, and the exchange is `AnswerHeld { resent: true }`.
    HeldResend,
    /// With no current connection the answer of a finished admission or
    /// release is not emitted (`Owner::plan_answer_frame`); the commit is
    /// applied all the same (ADR 0001).
    Detached,
    /// A fresh admission defers for the session's QoS 2 exchange bound or
    /// closes the connection for a permanent limit (payload larger than
    /// the store admits, every exchange owed by the client), whatever room
    /// the box has (`Owner::plan_admission`). `effect_capacity` names only
    /// the box.
    AdmissionLimits,
    /// The step also releases the held answer of another exchange of the
    /// session (`Owner::plan_held_release`), which needs one more box slot:
    /// with exactly the room of the row's own effects the step defers.
    BystanderRoom,
    /// A release refused as fenced is kept, with its operation, until its
    /// deadline prepares it again (ADR 0071): a later result of that
    /// operation is judged as an ended one, absorbed or a fault, not as the
    /// result the slot waits for.
    KeptFencedRelease,
    /// Under a store that answers every `Persist` when it accepts it, no
    /// deadline is armed with the command; an unknown answer arms the first
    /// one and needs a box slot. The unknown rows do not partition on
    /// `effect_capacity` and say the step is applied.
    UnknownArmsDeadline,
    /// The owner stores an exchange in `AnswerHeld`, which has no state
    /// class: no row describes an event on it.
    UnmodelledHeld,
    /// None of the above: a disagreement no known cause explains, which
    /// no entry may list.
    Unclassified,
}

/// The cause of a disagreement found at `derived` for `probe`, from the
/// guard values the checker derived, whether or not the catalogue has
/// their dimensions. The first that applies, in the order of the
/// variants' precedence below.
pub fn cause(derived: &Derived, probe: &Action) -> Cause {
    let facts = &derived.facts;
    let is = |dimension: &str, value: &str| facts.get(dimension) == Some(value);
    if let Class::Unmodelled(name) = &derived.class
        && name.starts_with("AnswerHeld")
    {
        return Cause::UnmodelledHeld;
    }
    match *probe {
        Action::Result { outcome, .. } => {
            if is("terminal_answer", "retained") {
                Cause::KeptFencedRelease
            } else if is("correlation", "unanswered") {
                Cause::Correlation
            } else if is("history", "contradictory") {
                if outcome == OutcomeChoice::CommittedOtherFacts {
                    Cause::Correlation
                } else {
                    Cause::StaleContradiction
                }
            } else if facts.pending && is("outcome", "unknown") && is("deadline", "unarmed") {
                Cause::UnknownArmsDeadline
            } else if facts.pending && is("session_connection", "detached") {
                Cause::Detached
            } else if facts.pending && is("answer_order", "preceded") {
                Cause::HeldAnswer
            } else if derived.bystander.is_some() {
                Cause::BystanderRoom
            } else {
                Cause::Unclassified
            }
        }
        Action::Publish { .. } => {
            if derived.class == Class::Modelled("Absent") && !is("admission_limits", "ok") {
                Cause::AdmissionLimits
            } else if derived.class == Class::Modelled("AwaitPubrel")
                && is("answer_order", "preceded")
            {
                Cause::HeldResend
            } else if derived.bystander.is_some() {
                Cause::BystanderRoom
            } else {
                Cause::Unclassified
            }
        }
        _ if derived.bystander.is_some() => Cause::BystanderRoom,
        _ => Cause::Unclassified,
    }
}


/// One known disagreement.
#[derive(Clone, Copy, Debug)]
pub struct KnownGap {
    pub rule: &'static str,
    pub kind: Kind,
    pub cause: Cause,
    /// The fewest actions before the probe that show it: an exploration
    /// shallower than this cannot see it.
    pub depth: usize,
}

impl KnownGap {
    /// Whether an exploration to `depth` actions must find it.
    #[must_use]
    pub const fn expected_at(&self, depth: usize) -> bool {
        self.depth <= depth
    }
}

/// The known disagreements on the integration branch.
pub const KNOWN_GAPS: &[KnownGap] = &[
    KnownGap {
        rule: "inbound_qos2.AnswerHeldAccept x AdmissionResult",
        kind: Kind::UnmodelledState,
        cause: Cause::UnmodelledHeld,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.AnswerHeldAccept x PublishQos2",
        kind: Kind::UnmodelledState,
        cause: Cause::UnmodelledHeld,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.AnswerHeldAccept x Pubrel",
        kind: Kind::UnmodelledState,
        cause: Cause::UnmodelledHeld,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.AnswerHeldRefusal x AdmissionResult",
        kind: Kind::UnmodelledState,
        cause: Cause::UnmodelledHeld,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.AnswerHeldRefusal x PublishQos2",
        kind: Kind::UnmodelledState,
        cause: Cause::UnmodelledHeld,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.AnswerHeldRefusal x Pubrel",
        kind: Kind::UnmodelledState,
        cause: Cause::UnmodelledHeld,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.AnswerHeldResent x AdmissionResult",
        kind: Kind::UnmodelledState,
        cause: Cause::UnmodelledHeld,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.AnswerHeldResent x PublishQos2",
        kind: Kind::UnmodelledState,
        cause: Cause::UnmodelledHeld,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.AnswerHeldResent x Pubrel",
        kind: Kind::UnmodelledState,
        cause: Cause::UnmodelledHeld,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.absent.admission_result.stale",
        kind: Kind::Disposition,
        cause: Cause::Correlation,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.absent.admission_result.stale",
        kind: Kind::Disposition,
        cause: Cause::StaleContradiction,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.absent.publish.admit",
        kind: Kind::Disposition,
        cause: Cause::AdmissionLimits,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.absent.publish.admit",
        kind: Kind::NextState,
        cause: Cause::AdmissionLimits,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.absent.publish.admit",
        kind: Kind::RequiredEffectMissing,
        cause: Cause::AdmissionLimits,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.absent.publish.defer",
        kind: Kind::Disposition,
        cause: Cause::AdmissionLimits,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.absent.release_result.stale",
        kind: Kind::Disposition,
        cause: Cause::Correlation,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.absent.release_result.stale",
        kind: Kind::Disposition,
        cause: Cause::StaleContradiction,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.admission_pending.admission_result.stale",
        kind: Kind::Disposition,
        cause: Cause::Correlation,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.admission_pending.admission_result.stale",
        kind: Kind::Disposition,
        cause: Cause::StaleContradiction,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.admission_pending.committed.authorize",
        kind: Kind::Disposition,
        cause: Cause::BystanderRoom,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.admission_pending.committed.authorize",
        kind: Kind::Disposition,
        cause: Cause::Correlation,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.admission_pending.committed.authorize",
        kind: Kind::NextState,
        cause: Cause::BystanderRoom,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.admission_pending.committed.authorize",
        kind: Kind::NextState,
        cause: Cause::Correlation,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.admission_pending.committed.authorize",
        kind: Kind::NextState,
        cause: Cause::HeldAnswer,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.admission_pending.committed.authorize",
        kind: Kind::RequiredEffectMissing,
        cause: Cause::BystanderRoom,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.admission_pending.committed.authorize",
        kind: Kind::RequiredEffectMissing,
        cause: Cause::Correlation,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.admission_pending.committed.authorize",
        kind: Kind::RequiredEffectMissing,
        cause: Cause::Detached,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.admission_pending.committed.authorize",
        kind: Kind::RequiredEffectMissing,
        cause: Cause::HeldAnswer,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.admission_pending.committed.defer",
        kind: Kind::Disposition,
        cause: Cause::Correlation,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.admission_pending.committed.defer",
        kind: Kind::Disposition,
        cause: Cause::HeldAnswer,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.admission_pending.committed.defer",
        kind: Kind::NextState,
        cause: Cause::HeldAnswer,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.admission_pending.rejected.defer",
        kind: Kind::Disposition,
        cause: Cause::HeldAnswer,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.admission_pending.rejected.defer",
        kind: Kind::NextState,
        cause: Cause::HeldAnswer,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.admission_pending.rejected.refuse",
        kind: Kind::Disposition,
        cause: Cause::BystanderRoom,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.admission_pending.rejected.refuse",
        kind: Kind::NextState,
        cause: Cause::BystanderRoom,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.admission_pending.rejected.refuse",
        kind: Kind::NextState,
        cause: Cause::Correlation,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.admission_pending.rejected.refuse",
        kind: Kind::NextState,
        cause: Cause::HeldAnswer,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.admission_pending.rejected.refuse",
        kind: Kind::RequiredEffectMissing,
        cause: Cause::BystanderRoom,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.admission_pending.rejected.refuse",
        kind: Kind::RequiredEffectMissing,
        cause: Cause::Correlation,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.admission_pending.rejected.refuse",
        kind: Kind::RequiredEffectMissing,
        cause: Cause::Detached,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.admission_pending.rejected.refuse",
        kind: Kind::RequiredEffectMissing,
        cause: Cause::HeldAnswer,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.admission_pending.release_result.stale",
        kind: Kind::Disposition,
        cause: Cause::Correlation,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.admission_pending.release_result.stale",
        kind: Kind::Disposition,
        cause: Cause::StaleContradiction,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.admission_pending.unknown.keep",
        kind: Kind::Disposition,
        cause: Cause::UnknownArmsDeadline,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.await_pubrel.admission_result.contradiction",
        kind: Kind::Disposition,
        cause: Cause::Correlation,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.await_pubrel.admission_result.rejected_stale",
        kind: Kind::Disposition,
        cause: Cause::StaleContradiction,
        depth: 6,
    },
    KnownGap {
        rule: "inbound_qos2.await_pubrel.admission_result.repeat",
        kind: Kind::Disposition,
        cause: Cause::Correlation,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.await_pubrel.admission_result.repeat",
        kind: Kind::Disposition,
        cause: Cause::StaleContradiction,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.await_pubrel.publish.defer",
        kind: Kind::Disposition,
        cause: Cause::HeldResend,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.await_pubrel.publish.defer",
        kind: Kind::NextState,
        cause: Cause::HeldResend,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.await_pubrel.publish.replay",
        kind: Kind::NextState,
        cause: Cause::HeldResend,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.await_pubrel.publish.replay",
        kind: Kind::RequiredEffectMissing,
        cause: Cause::HeldResend,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.await_pubrel.release_result.stale",
        kind: Kind::Disposition,
        cause: Cause::Correlation,
        depth: 6,
    },
    KnownGap {
        rule: "inbound_qos2.await_pubrel.release_result.stale",
        kind: Kind::Disposition,
        cause: Cause::StaleContradiction,
        depth: 6,
    },
    KnownGap {
        rule: "inbound_qos2.release_pending.admission_result.contradiction",
        kind: Kind::Disposition,
        cause: Cause::Correlation,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.release_pending.admission_result.repeat",
        kind: Kind::Disposition,
        cause: Cause::Correlation,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.release_pending.admission_result.repeat",
        kind: Kind::Disposition,
        cause: Cause::StaleContradiction,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.release_pending.committed.complete",
        kind: Kind::Disposition,
        cause: Cause::Correlation,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.release_pending.committed.complete",
        kind: Kind::Disposition,
        cause: Cause::KeptFencedRelease,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.release_pending.committed.complete",
        kind: Kind::NextState,
        cause: Cause::Correlation,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.release_pending.committed.complete",
        kind: Kind::NextState,
        cause: Cause::KeptFencedRelease,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.release_pending.committed.complete",
        kind: Kind::RequiredEffectMissing,
        cause: Cause::Correlation,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.release_pending.committed.complete",
        kind: Kind::RequiredEffectMissing,
        cause: Cause::Detached,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.release_pending.committed.complete",
        kind: Kind::RequiredEffectMissing,
        cause: Cause::KeptFencedRelease,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.release_pending.committed.defer",
        kind: Kind::Disposition,
        cause: Cause::Correlation,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.release_pending.committed.defer",
        kind: Kind::Disposition,
        cause: Cause::KeptFencedRelease,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.release_pending.rejected.defer",
        kind: Kind::Disposition,
        cause: Cause::KeptFencedRelease,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.release_pending.rejected.definitive.stop",
        kind: Kind::Disposition,
        cause: Cause::Correlation,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.release_pending.rejected.definitive.stop",
        kind: Kind::Disposition,
        cause: Cause::KeptFencedRelease,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.release_pending.rejected.prepare_again",
        kind: Kind::RequiredEffectMissing,
        cause: Cause::Correlation,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.release_pending.rejected.prepare_again",
        kind: Kind::RequiredEffectMissing,
        cause: Cause::KeptFencedRelease,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.release_pending.release_result.stale",
        kind: Kind::Disposition,
        cause: Cause::Correlation,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.release_pending.release_result.stale",
        kind: Kind::Disposition,
        cause: Cause::StaleContradiction,
        depth: 0,
    },
    KnownGap {
        rule: "inbound_qos2.release_pending.unknown.keep",
        kind: Kind::Disposition,
        cause: Cause::UnknownArmsDeadline,
        depth: 0,
    },
];
