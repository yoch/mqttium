//! Pure decision rules for durable inbound acknowledgements (`PUBACK`,
//! `PUBREC`, `PUBCOMP`).
//!
//! In durable mode, an inbound QoS 1 or QoS 2 message is acknowledged as
//! written (`PUBACK` 0x00/0x10, `PUBREC` 0x00) only after the store has
//! confirmed `CommitFacts::PublicationAdmitted` for that exact publication
//! and exchange, and a QoS 2 release is answered with `PUBCOMP` 0x00 only
//! after the store has confirmed `CommitFacts::InboundReleased` for that
//! exact exchange. Submission, result timeout, `StoreOutcome::PendingOrUnknown`,
//! and `PUBREL` on a live exchange return types that cannot hold a frame;
//! duplicate `PUBLISH` re-emits `PUBREC(Success)` only after admission
//! committed (`AwaitPubrel`).
//!
//! `Owner` calls these functions directly in `plan_admission`,
//! `plan_release`, `plan_result_change`, `plan_deadline`, and inbound
//! duplicate/`PUBREL` handling (`proofs/durable-ack`).

use crate::command::{CommandEvent, CommandPhase, OutcomeClass, Verdict};
use crate::contract::ids::{ExchangeId, InboundPacketId, PublicationId};
use crate::contract::outcome::{
    CommitFacts, RejectReason, StoreOutcome, StoreReply, StoreViolation,
};
use crate::contract::packet::{AckReason, OutboundFrame, PubackReason, Qos};

/// Quality of service of a durable inbound exchange (QoS 1 or QoS 2).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum InboundQos {
    AtLeastOnce,
    ExactlyOnce,
}

impl InboundQos {
    /// Converts a packet QoS to a durable inbound QoS; QoS 0 has no exchange.
    #[must_use]
    pub const fn from_qos(qos: Qos) -> Option<Self> {
        match qos {
            Qos::AtMostOnce => None,
            Qos::AtLeastOnce => Some(Self::AtLeastOnce),
            Qos::ExactlyOnce => Some(Self::ExactlyOnce),
        }
    }
}

/// Which durable command an inbound exchange is running.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ExchangeKind {
    /// Admitting an inbound QoS 1 or QoS 2 `PUBLISH`.
    Admit {
        qos: InboundQos,
        unmatched: bool,
        publication: PublicationId,
    },
    /// Terminating an inbound QoS 2 exchange after `PUBREL`.
    Release,
}

/// Identity and state of an inbound exchange awaiting a store answer.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Exchange {
    pub kind: ExchangeKind,
    pub packet_id: InboundPacketId,
    pub exchange: ExchangeId,
    /// The session ended or moved on: the command is still reconciled, but
    /// no acknowledgement frame may leave for it.
    pub retired: bool,
    /// The end of this exchange's session is currently in flight with the
    /// store: a `PreconditionFailed` release refusal was overtaken by it and
    /// is kept rather than treated as a fatal fault.
    pub session_ending: bool,
}

impl Exchange {
    /// The durable commit facts required to confirm this command.
    #[must_use]
    pub const fn expected_facts(self) -> CommitFacts {
        match self.kind {
            ExchangeKind::Admit { publication, .. } => CommitFacts::PublicationAdmitted {
                publication,
                exchange: self.exchange,
            },
            ExchangeKind::Release => CommitFacts::InboundReleased {
                exchange: self.exchange,
            },
        }
    }
}

/// The positive acknowledgement frame allowed once the store confirms `kind`.
#[must_use]
pub const fn accept_frame(kind: ExchangeKind, packet_id: InboundPacketId) -> OutboundFrame {
    match kind {
        ExchangeKind::Admit {
            qos: InboundQos::AtLeastOnce,
            unmatched,
            ..
        } => OutboundFrame::Puback {
            packet_id,
            reason: if unmatched {
                PubackReason::NoMatchingSubscribers
            } else {
                PubackReason::Success
            },
        },
        ExchangeKind::Admit {
            qos: InboundQos::ExactlyOnce,
            ..
        } => OutboundFrame::Pubrec {
            packet_id,
            reason: AckReason::Success,
        },
        ExchangeKind::Release => OutboundFrame::Pubcomp {
            packet_id,
            reason: AckReason::Success,
        },
    }
}

/// The refusal acknowledgement frame allowed when the store certainly rejects
/// an inbound admission.
#[must_use]
pub const fn refuse_frame(
    qos: InboundQos,
    packet_id: InboundPacketId,
    rejection: RejectReason,
) -> OutboundFrame {
    match qos {
        InboundQos::AtLeastOnce => OutboundFrame::Puback {
            packet_id,
            reason: PubackReason::refusing(rejection),
        },
        InboundQos::ExactlyOnce => OutboundFrame::Pubrec {
            packet_id,
            reason: AckReason::refusing(rejection),
        },
    }
}

/// Decision made when submitting an inbound admission or release to the store.
/// Holds no frame by construction.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct SubmitDecision {
    pub phase: CommandPhase,
}

/// Submits a prepared inbound command (`Admit` or `Release`) to the store.
///
/// Only a `Prepared` command may be submitted; it moves to `Submitted`.
#[must_use]
pub fn on_submit(phase: CommandPhase) -> Option<SubmitDecision> {
    let Verdict::Transition(next) = phase.on(CommandEvent::Submit) else {
        return None;
    };
    Some(SubmitDecision { phase: next })
}

/// Decision made when a result deadline fires for an open inbound command.
/// Holds no frame by construction.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct TimeoutDecision {
    pub phase: CommandPhase,
}

/// Advances an open inbound command on a result deadline.
///
/// Only `Submitted` and `Indeterminate` time out into `Indeterminate`.
#[must_use]
pub fn on_timeout(phase: CommandPhase) -> Option<TimeoutDecision> {
    let Verdict::Transition(next) = phase.on(CommandEvent::ResultTimeout) else {
        return None;
    };
    Some(TimeoutDecision { phase: next })
}

/// Fatal core faults signalled when judging a store reply for an open
/// inbound command.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ResultFault {
    RecipeMismatch,
    ContradictoryOutcome,
    ReleaseRefused(RejectReason),
    Impossible,
}

/// Decision made when a store reply arrives for an open inbound command.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ResultDecision {
    /// The store confirmed the durable write with matching commit facts.
    Committed {
        facts: CommitFacts,
        frame: Option<OutboundFrame>,
        await_pubrel: bool,
    },
    /// The store certainly rejected the command.
    Rejected {
        frame: Option<OutboundFrame>,
        keep_release: bool,
    },
    /// The outcome is still unknown (`PendingOrUnknown`); holds no frame by
    /// construction.
    Await { phase: CommandPhase },
    /// Store violation, contradictory facts, non-kept release refusal, or
    /// impossible phase/outcome pair; holds no frame by construction.
    Fault(ResultFault),
}

impl ResultDecision {
    /// The outbound frame authorised by this decision, if any.
    #[must_use]
    pub const fn frame(self) -> Option<OutboundFrame> {
        match self {
            Self::Committed { frame, .. } | Self::Rejected { frame, .. } => frame,
            Self::Await { .. } | Self::Fault(_) => None,
        }
    }
}

/// Decides what frame, if any, may leave for an open inbound exchange when
/// the store delivers `reply`.
#[must_use]
pub fn on_store_result(
    exchange: Exchange,
    phase: CommandPhase,
    reply: StoreReply,
) -> ResultDecision {
    let outcome = match reply {
        StoreReply::Violation(StoreViolation::RecipeMismatch) => {
            return ResultDecision::Fault(ResultFault::RecipeMismatch);
        }
        StoreReply::Outcome(outcome) => outcome,
    };
    let verdict = phase.on(CommandEvent::StoreResult(OutcomeClass::of(&outcome)));
    match (verdict, outcome) {
        (Verdict::Transition(CommandPhase::Committed), StoreOutcome::Committed(facts)) => {
            if facts != exchange.expected_facts() {
                return ResultDecision::Fault(ResultFault::ContradictoryOutcome);
            }
            let frame =
                (!exchange.retired).then(|| accept_frame(exchange.kind, exchange.packet_id));
            let await_pubrel = !exchange.retired
                && matches!(
                    exchange.kind,
                    ExchangeKind::Admit {
                        qos: InboundQos::ExactlyOnce,
                        ..
                    }
                );
            ResultDecision::Committed {
                facts,
                frame,
                await_pubrel,
            }
        }
        (
            Verdict::Transition(CommandPhase::RejectedCertain),
            StoreOutcome::RejectedCertain(rejection),
        ) => {
            if exchange.retired {
                return ResultDecision::Rejected {
                    frame: None,
                    keep_release: false,
                };
            }
            match exchange.kind {
                ExchangeKind::Admit { qos, .. } => ResultDecision::Rejected {
                    frame: Some(refuse_frame(qos, exchange.packet_id, rejection)),
                    keep_release: false,
                },
                ExchangeKind::Release => {
                    let overtaken =
                        rejection == RejectReason::PreconditionFailed && exchange.session_ending;
                    if rejection == RejectReason::Fenced || overtaken {
                        ResultDecision::Rejected {
                            frame: None,
                            keep_release: true,
                        }
                    } else {
                        ResultDecision::Fault(ResultFault::ReleaseRefused(rejection))
                    }
                }
            }
        }
        (Verdict::Transition(CommandPhase::Indeterminate), _) => ResultDecision::Await {
            phase: CommandPhase::Indeterminate,
        },
        _ => ResultDecision::Fault(ResultFault::Impossible),
    }
}

/// Lifecycle stage of an open inbound exchange slot.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum InboundStage {
    /// Admission command is in flight: the store has not confirmed the write.
    AdmissionPending,
    /// Admission result is known and its answer waits behind an earlier one.
    /// `resent` is true only when repeating a `PUBREC` from `AwaitPubrel`.
    AnswerHeld { resent: bool },
    /// QoS 2 admission committed; awaiting the client's `PUBREL`.
    AwaitPubrel,
    /// Client's `PUBREL` arrived; durable release has not committed yet.
    ReleaseInProgress,
    /// QoS 1 `PUBACK` write receipt is still outstanding.
    AckPending,
}

/// Decision for a duplicate inbound `PUBLISH` on an existing exchange.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum DuplicatePublishDecision {
    /// Absorb the duplicate without creating a command or emitting a frame.
    Absorb,
    /// Re-emit the `PUBREC` of an already-committed QoS 2 admission.
    Resend(OutboundFrame),
    /// Protocol error: duplicate `PUBLISH` after `PUBREL`.
    ProtocolError,
    /// Unreachable state for a live exchange slot lookup.
    Impossible,
}

/// Decides whether a duplicate `PUBLISH` on an existing exchange may emit a
/// frame.
///
/// Only `AwaitPubrel` (whose admission already committed in the store) may
/// re-emit `PUBREC(Success)`.
#[must_use]
pub const fn on_duplicate_publish(
    stage: InboundStage,
    packet_id: InboundPacketId,
) -> DuplicatePublishDecision {
    match stage {
        InboundStage::AdmissionPending | InboundStage::AnswerHeld { .. } => {
            DuplicatePublishDecision::Absorb
        }
        InboundStage::AwaitPubrel => DuplicatePublishDecision::Resend(OutboundFrame::Pubrec {
            packet_id,
            reason: AckReason::Success,
        }),
        InboundStage::ReleaseInProgress => DuplicatePublishDecision::ProtocolError,
        InboundStage::AckPending => DuplicatePublishDecision::Impossible,
    }
}

/// Decision for an inbound `PUBREL` on an open QoS 2 exchange. Holds no
/// `PUBCOMP` frame by construction.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum PubrelDecision {
    /// Protocol error: no `PUBREC` was ever eligible for this exchange.
    ProtocolError,
    /// Submit (or record) the durable `ReleaseInbound`.
    Release { clear_held: bool },
    /// Release is already in progress; no second release.
    AlreadyReleasing,
    /// Unreachable state for an open QoS 2 exchange.
    Impossible,
}

/// Decides what an inbound `PUBREL` on a known open QoS 2 exchange does.
///
/// `PUBCOMP` never leaves before `ReleaseInbound` commits in the store.
#[must_use]
pub const fn on_pubrel(stage: InboundStage) -> PubrelDecision {
    match stage {
        InboundStage::AdmissionPending | InboundStage::AnswerHeld { resent: false } => {
            PubrelDecision::ProtocolError
        }
        InboundStage::AnswerHeld { resent: true } => PubrelDecision::Release { clear_held: true },
        InboundStage::AwaitPubrel => PubrelDecision::Release { clear_held: false },
        InboundStage::ReleaseInProgress => PubrelDecision::AlreadyReleasing,
        InboundStage::AckPending => PubrelDecision::Impossible,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contract::ids::{
        ExchangeGeneration, LogicalOwnerId, PublicationSeq, RunEpoch, SessionId, StoreIncarnation,
    };

    fn sample_pub(seq: u64) -> PublicationId {
        PublicationId::new(
            StoreIncarnation::new(1),
            RunEpoch::new(1),
            LogicalOwnerId::new(0),
            PublicationSeq::new(seq),
        )
    }

    fn sample_exchange(generation: u64) -> ExchangeId {
        ExchangeId {
            session: SessionId::new(1),
            generation: ExchangeGeneration::new(generation),
        }
    }

    fn pid(raw: u16) -> InboundPacketId {
        InboundPacketId::new(raw).unwrap()
    }

    #[test]
    fn submission_and_unknown_stay_without_ack() {
        let submitted = on_submit(CommandPhase::Prepared).unwrap();
        assert_eq!(submitted.phase, CommandPhase::Submitted);

        let ex = Exchange {
            kind: ExchangeKind::Admit {
                qos: InboundQos::AtLeastOnce,
                unmatched: false,
                publication: sample_pub(1),
            },
            packet_id: pid(7),
            exchange: sample_exchange(1),
            retired: false,
            session_ending: false,
        };
        let unknown = on_store_result(
            ex,
            submitted.phase,
            StoreReply::Outcome(StoreOutcome::PendingOrUnknown),
        );
        assert_eq!(
            unknown,
            ResultDecision::Await {
                phase: CommandPhase::Indeterminate,
            }
        );

        let timed_out = on_timeout(CommandPhase::Submitted).unwrap();
        assert_eq!(timed_out.phase, CommandPhase::Indeterminate);
    }

    #[test]
    fn release_overtaken_by_session_end_is_kept_without_pubcomp() {
        let ending = Exchange {
            kind: ExchangeKind::Release,
            packet_id: pid(9),
            exchange: sample_exchange(4),
            retired: false,
            session_ending: true,
        };
        assert_eq!(
            on_store_result(
                ending,
                CommandPhase::Submitted,
                StoreReply::Outcome(StoreOutcome::RejectedCertain(
                    RejectReason::PreconditionFailed
                )),
            ),
            ResultDecision::Rejected {
                frame: None,
                keep_release: true,
            }
        );

        let steady = Exchange {
            session_ending: false,
            ..ending
        };
        assert_eq!(
            on_store_result(
                steady,
                CommandPhase::Submitted,
                StoreReply::Outcome(StoreOutcome::RejectedCertain(
                    RejectReason::PreconditionFailed
                )),
            ),
            ResultDecision::Fault(ResultFault::ReleaseRefused(
                RejectReason::PreconditionFailed
            ))
        );
    }
}
