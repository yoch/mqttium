//! The disagreements between the registry and the owner that are known and
//! classified. Each entry names the row, the kind of disagreement and the
//! causes its occurrences come from; `tests/registry_gaps.rs` reproduces
//! each cause with plain owner steps. The checker fails on any
//! disagreement not listed here and on any entry that no longer disagrees:
//! the list only shrinks, and each repair of a row or of the owner removes
//! its entries.

use super::check::Kind;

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
}

/// One known disagreement.
#[derive(Clone, Copy, Debug)]
pub struct KnownGap {
    pub rule: &'static str,
    pub kind: Kind,
    /// The causes its occurrences come from.
    pub causes: &'static [Cause],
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

const fn gap(rule: &'static str, kind: Kind, causes: &'static [Cause]) -> KnownGap {
    KnownGap {
        rule,
        kind,
        causes,
        depth: 0,
    }
}

/// A gap only an exploration to `depth` actions or more shows.
const fn deep_gap(
    rule: &'static str,
    kind: Kind,
    causes: &'static [Cause],
    depth: usize,
) -> KnownGap {
    KnownGap {
        rule,
        kind,
        causes,
        depth,
    }
}

use Cause::{
    AdmissionLimits, BystanderRoom, Correlation, Detached, HeldAnswer, HeldResend,
    KeptFencedRelease, StaleContradiction, UnknownArmsDeadline, UnmodelledHeld,
};
use Kind::{Disposition, NextState, RequiredEffectMissing, UnmodelledState};

/// The known disagreements on the integration branch.
pub const KNOWN_GAPS: &[KnownGap] = &[
    gap(
        "inbound_qos2.AnswerHeld { resent: false } x AdmissionResult",
        UnmodelledState,
        &[UnmodelledHeld],
    ),
    gap(
        "inbound_qos2.AnswerHeld { resent: false } x PublishQos2",
        UnmodelledState,
        &[UnmodelledHeld],
    ),
    gap(
        "inbound_qos2.AnswerHeld { resent: false } x Pubrel",
        UnmodelledState,
        &[UnmodelledHeld],
    ),
    gap(
        "inbound_qos2.AnswerHeld { resent: true } x AdmissionResult",
        UnmodelledState,
        &[UnmodelledHeld],
    ),
    gap(
        "inbound_qos2.AnswerHeld { resent: true } x PublishQos2",
        UnmodelledState,
        &[UnmodelledHeld],
    ),
    gap(
        "inbound_qos2.AnswerHeld { resent: true } x Pubrel",
        UnmodelledState,
        &[UnmodelledHeld],
    ),
    gap(
        "inbound_qos2.absent.admission_result.stale",
        Disposition,
        &[StaleContradiction],
    ),
    gap(
        "inbound_qos2.absent.publish.admit",
        Disposition,
        &[AdmissionLimits],
    ),
    gap(
        "inbound_qos2.absent.publish.admit",
        NextState,
        &[AdmissionLimits],
    ),
    gap(
        "inbound_qos2.absent.publish.admit",
        RequiredEffectMissing,
        &[AdmissionLimits],
    ),
    gap(
        "inbound_qos2.absent.publish.defer",
        Disposition,
        &[AdmissionLimits],
    ),
    gap(
        "inbound_qos2.absent.release_result.stale",
        Disposition,
        &[StaleContradiction],
    ),
    gap(
        "inbound_qos2.admission_pending.admission_result.stale",
        Disposition,
        &[StaleContradiction],
    ),
    gap(
        "inbound_qos2.admission_pending.committed.authorize",
        Disposition,
        &[Correlation, BystanderRoom],
    ),
    gap(
        "inbound_qos2.admission_pending.committed.authorize",
        NextState,
        &[Correlation, HeldAnswer, BystanderRoom],
    ),
    gap(
        "inbound_qos2.admission_pending.committed.authorize",
        RequiredEffectMissing,
        &[Correlation, HeldAnswer, Detached, BystanderRoom],
    ),
    gap(
        "inbound_qos2.admission_pending.committed.defer",
        Disposition,
        &[HeldAnswer],
    ),
    gap(
        "inbound_qos2.admission_pending.committed.defer",
        NextState,
        &[HeldAnswer],
    ),
    gap(
        "inbound_qos2.admission_pending.rejected.defer",
        Disposition,
        &[HeldAnswer],
    ),
    gap(
        "inbound_qos2.admission_pending.rejected.defer",
        NextState,
        &[HeldAnswer],
    ),
    gap(
        "inbound_qos2.admission_pending.rejected.refuse",
        Disposition,
        &[BystanderRoom],
    ),
    gap(
        "inbound_qos2.admission_pending.rejected.refuse",
        NextState,
        &[Correlation, HeldAnswer, BystanderRoom],
    ),
    gap(
        "inbound_qos2.admission_pending.rejected.refuse",
        RequiredEffectMissing,
        &[Correlation, HeldAnswer, Detached, BystanderRoom],
    ),
    gap(
        "inbound_qos2.admission_pending.release_result.stale",
        Disposition,
        &[StaleContradiction],
    ),
    gap(
        "inbound_qos2.admission_pending.unknown.keep",
        Disposition,
        &[UnknownArmsDeadline],
    ),
    gap(
        "inbound_qos2.await_pubrel.admission_result.contradiction",
        Disposition,
        &[Correlation],
    ),
    gap(
        "inbound_qos2.await_pubrel.admission_result.repeat",
        Disposition,
        &[StaleContradiction, Correlation],
    ),
    // A committed release, a new exchange on the same Packet Identifier,
    // its commit, then a contradicting result of an ended operation.
    deep_gap(
        "inbound_qos2.await_pubrel.admission_result.rejected_stale",
        Disposition,
        &[StaleContradiction],
        6,
    ),
    deep_gap(
        "inbound_qos2.await_pubrel.release_result.stale",
        Disposition,
        &[StaleContradiction],
        6,
    ),
    gap(
        "inbound_qos2.await_pubrel.publish.defer",
        Disposition,
        &[HeldResend],
    ),
    gap(
        "inbound_qos2.await_pubrel.publish.defer",
        NextState,
        &[HeldResend],
    ),
    gap(
        "inbound_qos2.await_pubrel.publish.replay",
        NextState,
        &[HeldResend],
    ),
    gap(
        "inbound_qos2.await_pubrel.publish.replay",
        RequiredEffectMissing,
        &[HeldResend],
    ),
    gap(
        "inbound_qos2.release_pending.admission_result.contradiction",
        Disposition,
        &[Correlation],
    ),
    gap(
        "inbound_qos2.release_pending.admission_result.repeat",
        Disposition,
        &[StaleContradiction, Correlation],
    ),
    gap(
        "inbound_qos2.release_pending.committed.complete",
        Disposition,
        &[Correlation, KeptFencedRelease],
    ),
    gap(
        "inbound_qos2.release_pending.committed.complete",
        NextState,
        &[Correlation],
    ),
    gap(
        "inbound_qos2.release_pending.committed.complete",
        RequiredEffectMissing,
        &[Correlation, Detached, KeptFencedRelease],
    ),
    gap(
        "inbound_qos2.release_pending.committed.defer",
        Disposition,
        &[KeptFencedRelease],
    ),
    gap(
        "inbound_qos2.release_pending.rejected.defer",
        Disposition,
        &[KeptFencedRelease],
    ),
    gap(
        "inbound_qos2.release_pending.rejected.definitive.stop",
        Disposition,
        &[Correlation, KeptFencedRelease],
    ),
    gap(
        "inbound_qos2.release_pending.rejected.prepare_again",
        RequiredEffectMissing,
        &[Correlation, KeptFencedRelease],
    ),
    gap(
        "inbound_qos2.release_pending.release_result.stale",
        Disposition,
        &[StaleContradiction],
    ),
    gap(
        "inbound_qos2.release_pending.unknown.keep",
        Disposition,
        &[UnknownArmsDeadline],
    ),
];
