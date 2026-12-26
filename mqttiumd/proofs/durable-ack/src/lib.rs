//! Kani proof of `mqttiumd_core::durable_ack`: in durable mode, no `PUBACK`,
//! `PUBREC` or `PUBCOMP` leaves for a message before the store has confirmed
//! that it is written (or, for a refusal `PUBACK`/`PUBREC`, certainly
//! rejected it).
//!
//! Every harness calls the production functions of `mqttiumd-core` over
//! symbolic inputs covering all seven `CommandPhase` values, both durable
//! inbound QoS levels and `Release`, all `RejectReason` and `Resource`
//! variants, `StoreOutcome::PendingOrUnknown`, `RetiredOutcomeUnavailable`,
//! `StoreViolation::RecipeMismatch`, matching and mismatched `CommitFacts`
//! (with full 64-bit identity fields), retired and live exchanges,
//! `session_ending` (overtaken release), and all six `InboundStage` values.
//! Expected frames and reason codes are written independently inside this
//! harness rather than calling `accept_frame` or `refuse_frame`.
//!
//! There is no loop, no heap allocation, no stub and no unwinding bound.

#[cfg(kani)]
mod harnesses {
    use mqttiumd_core::command::CommandPhase;
    use mqttiumd_core::contract::capacity::Resource;
    use mqttiumd_core::contract::ids::{
        DeliveryId, ExchangeGeneration, ExchangeId, InboundPacketId, LogicalOwnerId, PublicationId,
        PublicationSeq, RunEpoch, SessionId, StoreIncarnation,
    };
    use mqttiumd_core::contract::outcome::{
        CommitFacts, RejectReason, StoreOutcome, StoreReply, StoreViolation,
    };
    use mqttiumd_core::contract::packet::{AckReason, OutboundFrame, PubackReason};
    use mqttiumd_core::durable_ack::{
        DuplicatePublishDecision, Exchange, ExchangeKind, InboundQos, InboundStage, PubrelDecision,
        ResultDecision, ResultFault, on_duplicate_publish, on_pubrel, on_store_result, on_submit,
        on_timeout,
    };

    const PHASES: [CommandPhase; 7] = [
        CommandPhase::Prepared,
        CommandPhase::Submitted,
        CommandPhase::Indeterminate,
        CommandPhase::Committed,
        CommandPhase::RejectedCertain,
        CommandPhase::Consumed,
        CommandPhase::ReceiptClosed,
    ];

    const RESOURCES: [Resource; 9] = [
        Resource::PayloadBytes,
        Resource::References,
        Resource::ExchangeSlots,
        Resource::EffectSlots,
        Resource::ResultSlots,
        Resource::ReceiptSlots,
        Resource::Continuations,
        Resource::Reservations,
        Resource::Work,
    ];

    const STAGES: [InboundStage; 6] = [
        InboundStage::AdmissionPending,
        InboundStage::AnswerHeld { resent: false },
        InboundStage::AnswerHeld { resent: true },
        InboundStage::AwaitPubrel,
        InboundStage::ReleaseInProgress,
        InboundStage::AckPending,
    ];

    fn any_phase() -> CommandPhase {
        let i: usize = kani::any();
        kani::assume(i < PHASES.len());
        PHASES[i]
    }

    fn any_packet_id() -> InboundPacketId {
        let raw: u16 = kani::any();
        kani::assume(raw != 0);
        InboundPacketId::new(raw).unwrap()
    }

    fn any_publication_id() -> PublicationId {
        PublicationId::new(
            StoreIncarnation::new(kani::any()),
            RunEpoch::new(kani::any()),
            LogicalOwnerId::new(kani::any()),
            PublicationSeq::new(kani::any()),
        )
    }

    fn any_exchange_id() -> ExchangeId {
        ExchangeId {
            session: SessionId::new(kani::any()),
            generation: ExchangeGeneration::new(kani::any()),
        }
    }

    fn any_kind() -> ExchangeKind {
        match kani::any::<u8>() {
            0 => ExchangeKind::Admit {
                qos: InboundQos::AtLeastOnce,
                unmatched: kani::any(),
                publication: any_publication_id(),
            },
            1 => ExchangeKind::Admit {
                qos: InboundQos::ExactlyOnce,
                unmatched: kani::any(),
                publication: any_publication_id(),
            },
            _ => ExchangeKind::Release,
        }
    }

    fn any_reject_reason() -> RejectReason {
        match kani::any::<u8>() {
            0 => RejectReason::SessionCapacityExceeded,
            1 => RejectReason::PreconditionFailed,
            2 => {
                let r: usize = kani::any();
                kani::assume(r < RESOURCES.len());
                RejectReason::CapacityExceeded(RESOURCES[r])
            }
            3 => RejectReason::Fenced,
            4 => RejectReason::EpochClosed,
            _ => RejectReason::OwnerMismatch,
        }
    }

    fn any_commit_facts() -> CommitFacts {
        match kani::any::<u8>() {
            0 => CommitFacts::PublicationAdmitted {
                publication: any_publication_id(),
                exchange: any_exchange_id(),
            },
            1 => CommitFacts::InboundReleased {
                exchange: any_exchange_id(),
            },
            2 => CommitFacts::RetainedQos0Stored {
                publication: any_publication_id(),
            },
            _ => CommitFacts::DeliveryConsumed {
                delivery: DeliveryId {
                    publication: any_publication_id(),
                    index: kani::any(),
                },
                target: SessionId::new(kani::any()),
            },
        }
    }

    fn any_store_reply() -> StoreReply {
        match kani::any::<u8>() {
            0 => StoreReply::Outcome(StoreOutcome::Committed(any_commit_facts())),
            1 => StoreReply::Outcome(StoreOutcome::RejectedCertain(any_reject_reason())),
            2 => StoreReply::Outcome(StoreOutcome::PendingOrUnknown),
            3 => StoreReply::Outcome(StoreOutcome::RetiredOutcomeUnavailable),
            _ => StoreReply::Violation(StoreViolation::RecipeMismatch),
        }
    }

    /// Independent oracle for the positive frame allowed on a confirmed commit:
    /// QoS 1 -> PUBACK 0x00 or 0x10; QoS 2 -> PUBREC 0x00; Release -> PUBCOMP 0x00.
    fn expected_accept_frame(kind: ExchangeKind, packet_id: InboundPacketId) -> OutboundFrame {
        match kind {
            ExchangeKind::Admit {
                qos: InboundQos::AtLeastOnce,
                unmatched: false,
                ..
            } => OutboundFrame::Puback {
                packet_id,
                reason: PubackReason::Success,
            },
            ExchangeKind::Admit {
                qos: InboundQos::AtLeastOnce,
                unmatched: true,
                ..
            } => OutboundFrame::Puback {
                packet_id,
                reason: PubackReason::NoMatchingSubscribers,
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

    /// Independent oracle for the refusal frame allowed on a certain admission
    /// rejection: QuotaExceeded for capacity limits, ImplementationSpecificError
    /// for all other rejections, carrying the exchange's packet identifier.
    fn expected_refuse_frame(
        qos: InboundQos,
        packet_id: InboundPacketId,
        reason: RejectReason,
    ) -> OutboundFrame {
        match qos {
            InboundQos::AtLeastOnce => OutboundFrame::Puback {
                packet_id,
                reason: match reason {
                    RejectReason::CapacityExceeded(_) | RejectReason::SessionCapacityExceeded => {
                        PubackReason::QuotaExceeded
                    }
                    RejectReason::Fenced
                    | RejectReason::PreconditionFailed
                    | RejectReason::EpochClosed
                    | RejectReason::OwnerMismatch => PubackReason::ImplementationSpecificError,
                },
            },
            InboundQos::ExactlyOnce => OutboundFrame::Pubrec {
                packet_id,
                reason: match reason {
                    RejectReason::CapacityExceeded(_) | RejectReason::SessionCapacityExceeded => {
                        AckReason::QuotaExceeded
                    }
                    RejectReason::Fenced
                    | RejectReason::PreconditionFailed
                    | RejectReason::EpochClosed
                    | RejectReason::OwnerMismatch => AckReason::ImplementationSpecificError,
                },
            },
        }
    }

    fn is_ack_frame(frame: OutboundFrame) -> bool {
        matches!(
            frame,
            OutboundFrame::Puback { .. }
                | OutboundFrame::Pubrec { .. }
                | OutboundFrame::Pubcomp { .. }
        )
    }

    fn is_positive_ack(frame: OutboundFrame) -> bool {
        match frame {
            OutboundFrame::Puback { reason, .. } => {
                matches!(
                    reason,
                    PubackReason::Success | PubackReason::NoMatchingSubscribers
                )
            }
            OutboundFrame::Pubrec { reason, .. } => reason == AckReason::Success,
            OutboundFrame::Pubcomp { reason, .. } => reason == AckReason::Success,
            _ => false,
        }
    }

    fn is_refusal_ack(frame: OutboundFrame) -> bool {
        is_ack_frame(frame) && !is_positive_ack(frame)
    }

    #[kani::proof]
    fn submission_moves_only_from_prepared_to_submitted() {
        let phase = any_phase();
        let decision = on_submit(phase);

        assert!(
            decision.is_some() == (phase == CommandPhase::Prepared),
            "D1: only a prepared command is submitted"
        );
        if let Some(decision) = decision {
            assert!(
                decision.phase == CommandPhase::Submitted,
                "D2: submission moves to submitted"
            );
            kani::cover!(true, "S1: prepared command submitted");
        } else {
            kani::cover!(true, "S2: non-prepared command is not submitted");
        }
    }

    #[kani::proof]
    fn store_result_acknowledges_only_what_the_store_decided() {
        let phase = any_phase();
        let exchange = Exchange {
            kind: any_kind(),
            packet_id: any_packet_id(),
            exchange: any_exchange_id(),
            retired: kani::any(),
            session_ending: kani::any(),
        };
        let reply = any_store_reply();
        let decision = on_store_result(exchange, phase, reply);

        let open = matches!(phase, CommandPhase::Submitted | CommandPhase::Indeterminate);
        let expected_facts = match exchange.kind {
            ExchangeKind::Admit { publication, .. } => CommitFacts::PublicationAdmitted {
                publication,
                exchange: exchange.exchange,
            },
            ExchangeKind::Release => CommitFacts::InboundReleased {
                exchange: exchange.exchange,
            },
        };
        let committed_match = reply == StoreReply::Outcome(StoreOutcome::Committed(expected_facts));

        if let Some(frame) = decision.frame() {
            assert!(
                is_ack_frame(frame),
                "D4a: only PUBACK, PUBREC or PUBCOMP is ever produced"
            );
            assert!(!exchange.retired, "D7: a retired exchange emits no frame");
            if is_positive_ack(frame) {
                assert!(
                    open && committed_match
                        && frame == expected_accept_frame(exchange.kind, exchange.packet_id),
                    "D4: a positive PUBACK, PUBREC or PUBCOMP leaves only after a matching store commit"
                );
            } else {
                assert!(
                    is_refusal_ack(frame),
                    "D6a: any non-positive acknowledgement is a refusal"
                );
                assert!(
                    open,
                    "D6: a refusal PUBACK or PUBREC leaves only on a certain rejection of an open admission"
                );
                match (exchange.kind, reply) {
                    (
                        ExchangeKind::Admit { qos, .. },
                        StoreReply::Outcome(StoreOutcome::RejectedCertain(reason)),
                    ) => {
                        assert!(
                            frame == expected_refuse_frame(qos, exchange.packet_id, reason),
                            "D6: a refusal PUBACK or PUBREC leaves only on a certain rejection of an open admission"
                        );
                    }
                    _ => assert!(
                        false,
                        "D6: a refusal PUBACK or PUBREC leaves only on a certain rejection of an open admission"
                    ),
                }
            }
        }

        // Exact completeness over every outcome class, including PendingOrUnknown
        // and overtaken releases.
        match reply {
            StoreReply::Violation(StoreViolation::RecipeMismatch) => {
                assert!(
                    decision == ResultDecision::Fault(ResultFault::RecipeMismatch),
                    "D9: a commit with wrong facts or a recipe mismatch is a fault and emits no frame"
                );
                kani::cover!(true, "R1: recipe mismatch fault");
            }
            StoreReply::Outcome(StoreOutcome::PendingOrUnknown) if open => {
                assert!(
                    decision
                        == ResultDecision::Await {
                            phase: CommandPhase::Indeterminate,
                        },
                    "D5: an unknown outcome emits no frame and stays indeterminate"
                );
                kani::cover!(
                    !exchange.retired && matches!(exchange.kind, ExchangeKind::Admit { .. }),
                    "R2: unknown outcome on open admission"
                );
                kani::cover!(
                    !exchange.retired && matches!(exchange.kind, ExchangeKind::Release),
                    "R3: unknown outcome on open release"
                );
            }
            StoreReply::Outcome(StoreOutcome::Committed(facts)) if open => {
                if facts != expected_facts {
                    assert!(
                        decision == ResultDecision::Fault(ResultFault::ContradictoryOutcome),
                        "D9: a commit with wrong facts or a recipe mismatch is a fault and emits no frame"
                    );
                    kani::cover!(
                        matches!(exchange.kind, ExchangeKind::Admit { .. }),
                        "R4: mismatched commit facts on admission"
                    );
                    kani::cover!(
                        matches!(exchange.kind, ExchangeKind::Release),
                        "R5: mismatched commit facts on release"
                    );
                } else {
                    let expected_frame = (!exchange.retired)
                        .then(|| expected_accept_frame(exchange.kind, exchange.packet_id));
                    let expected_await_pubrel = !exchange.retired
                        && matches!(
                            exchange.kind,
                            ExchangeKind::Admit {
                                qos: InboundQos::ExactlyOnce,
                                ..
                            }
                        );
                    assert!(
                        decision
                            == ResultDecision::Committed {
                                facts,
                                frame: expected_frame,
                                await_pubrel: expected_await_pubrel,
                            },
                        "D11: an open matching commit emits the expected positive frame"
                    );
                    kani::cover!(
                        !exchange.retired
                            && matches!(
                                exchange.kind,
                                ExchangeKind::Admit {
                                    qos: InboundQos::AtLeastOnce,
                                    unmatched: false,
                                    ..
                                }
                            ),
                        "R6: QoS 1 commit emits PUBACK Success"
                    );
                    kani::cover!(
                        !exchange.retired
                            && matches!(
                                exchange.kind,
                                ExchangeKind::Admit {
                                    qos: InboundQos::AtLeastOnce,
                                    unmatched: true,
                                    ..
                                }
                            ),
                        "R7: QoS 1 unmatched commit emits PUBACK NoMatchingSubscribers"
                    );
                    kani::cover!(
                        !exchange.retired
                            && matches!(
                                exchange.kind,
                                ExchangeKind::Admit {
                                    qos: InboundQos::ExactlyOnce,
                                    ..
                                }
                            ),
                        "R8: QoS 2 commit emits PUBREC Success"
                    );
                    kani::cover!(
                        !exchange.retired && matches!(exchange.kind, ExchangeKind::Release),
                        "R9: Release commit emits PUBCOMP Success"
                    );
                    kani::cover!(exchange.retired, "R10: retired commit emits no frame");
                }
            }
            StoreReply::Outcome(StoreOutcome::RejectedCertain(reason)) if open => {
                if exchange.retired {
                    assert!(
                        decision
                            == ResultDecision::Rejected {
                                frame: None,
                                keep_release: false,
                            },
                        "D7: a retired exchange emits no frame"
                    );
                    kani::cover!(true, "R11: retired rejection emits no frame");
                } else {
                    match exchange.kind {
                        ExchangeKind::Admit { qos, .. } => {
                            let expected = expected_refuse_frame(qos, exchange.packet_id, reason);
                            assert!(
                                !is_positive_ack(expected),
                                "D6: a refusal PUBACK or PUBREC leaves only on a certain rejection of an open admission"
                            );
                            assert!(
                                decision
                                    == ResultDecision::Rejected {
                                        frame: Some(expected),
                                        keep_release: false,
                                    },
                                "D6: a refusal PUBACK or PUBREC leaves only on a certain rejection of an open admission"
                            );
                            kani::cover!(
                                qos == InboundQos::AtLeastOnce,
                                "R12: QoS 1 rejection emits refusal PUBACK"
                            );
                            kani::cover!(
                                qos == InboundQos::ExactlyOnce,
                                "R13: QoS 2 rejection emits refusal PUBREC"
                            );
                        }
                        ExchangeKind::Release => {
                            let overtaken = reason == RejectReason::PreconditionFailed
                                && exchange.session_ending;
                            if reason == RejectReason::Fenced || overtaken {
                                assert!(
                                    decision
                                        == ResultDecision::Rejected {
                                            frame: None,
                                            keep_release: true,
                                        },
                                    "D8: a release never emits PUBCOMP on rejection and keeps only fenced or overtaken releases"
                                );
                                kani::cover!(
                                    reason == RejectReason::Fenced,
                                    "R14a: fenced release kept without PUBCOMP"
                                );
                                kani::cover!(
                                    overtaken,
                                    "R14b: overtaken release kept without PUBCOMP"
                                );
                            } else {
                                assert!(
                                    decision
                                        == ResultDecision::Fault(ResultFault::ReleaseRefused(
                                            reason
                                        )),
                                    "D8: a release never emits PUBCOMP on rejection and keeps only fenced or overtaken releases"
                                );
                                kani::cover!(
                                    reason == RejectReason::PreconditionFailed
                                        && !exchange.session_ending,
                                    "R15a: PreconditionFailed release faults when session is not ending"
                                );
                                kani::cover!(
                                    reason != RejectReason::PreconditionFailed
                                        && exchange.session_ending,
                                    "R15b: other release refusal faults even while session is ending"
                                );
                            }
                        }
                    }
                }
            }
            _ => {
                assert!(
                    decision == ResultDecision::Fault(ResultFault::Impossible),
                    "D10: a non-open phase or retired outcome never emits a frame"
                );
                kani::cover!(
                    open && reply == StoreReply::Outcome(StoreOutcome::RetiredOutcomeUnavailable),
                    "R16: retired outcome on open command faults"
                );
                kani::cover!(!open, "R17: non-open phase faults");
            }
        }
    }

    #[kani::proof]
    fn timeout_moves_only_open_commands_to_indeterminate() {
        let phase = any_phase();
        let decision = on_timeout(phase);
        let open = matches!(phase, CommandPhase::Submitted | CommandPhase::Indeterminate);

        assert!(
            decision.is_some() == open,
            "D12: only an open command times out into indeterminate"
        );
        if let Some(decision) = decision {
            assert!(
                decision.phase == CommandPhase::Indeterminate,
                "D12: only an open command times out into indeterminate"
            );
            kani::cover!(phase == CommandPhase::Submitted, "T1: submitted timeout");
            kani::cover!(
                phase == CommandPhase::Indeterminate,
                "T2: indeterminate timeout"
            );
        } else {
            kani::cover!(true, "T3: non-open phase does not time out");
        }
    }

    #[kani::proof]
    fn duplicate_and_pubrel_never_anticipate_the_store() {
        let s: usize = kani::any();
        kani::assume(s < STAGES.len());
        let stage = STAGES[s];
        let packet_id = any_packet_id();

        let dup = on_duplicate_publish(stage, packet_id);
        match dup {
            DuplicatePublishDecision::Resend(frame) => {
                assert!(
                    stage == InboundStage::AwaitPubrel,
                    "D14: a duplicate PUBLISH re-emits PUBREC only after admission committed"
                );
                assert!(
                    frame
                        == OutboundFrame::Pubrec {
                            packet_id,
                            reason: AckReason::Success,
                        },
                    "D14: a duplicate PUBLISH re-emits PUBREC only after admission committed"
                );
                kani::cover!(true, "U1: duplicate PUBLISH in AwaitPubrel resends PUBREC");
            }
            DuplicatePublishDecision::Absorb => {
                assert!(
                    matches!(
                        stage,
                        InboundStage::AdmissionPending | InboundStage::AnswerHeld { .. }
                    ),
                    "D14: a duplicate PUBLISH re-emits PUBREC only after admission committed"
                );
                kani::cover!(
                    stage == InboundStage::AdmissionPending,
                    "U2: duplicate PUBLISH absorbed while AdmissionPending"
                );
                kani::cover!(
                    matches!(stage, InboundStage::AnswerHeld { .. }),
                    "U3: duplicate PUBLISH absorbed while AnswerHeld"
                );
            }
            DuplicatePublishDecision::ProtocolError => {
                assert!(
                    stage == InboundStage::ReleaseInProgress,
                    "D14: a duplicate PUBLISH re-emits PUBREC only after admission committed"
                );
                kani::cover!(
                    true,
                    "U4: duplicate PUBLISH during release is protocol error"
                );
            }
            DuplicatePublishDecision::Impossible => {
                assert!(stage == InboundStage::AckPending);
                kani::cover!(true, "U5: AckPending duplicate is impossible");
            }
        }

        let pubrel = on_pubrel(stage);
        match stage {
            InboundStage::AdmissionPending | InboundStage::AnswerHeld { resent: false } => {
                assert!(
                    pubrel == PubrelDecision::ProtocolError,
                    "D16: PUBREL before PUBREC was eligible is a protocol error"
                );
                kani::cover!(
                    stage == InboundStage::AdmissionPending,
                    "U6: PUBREL while AdmissionPending is protocol error"
                );
                kani::cover!(
                    stage == InboundStage::AnswerHeld { resent: false },
                    "U7: PUBREL while first answer is held is protocol error"
                );
            }
            InboundStage::AnswerHeld { resent: true } => {
                assert!(
                    pubrel == PubrelDecision::Release { clear_held: true },
                    "D15: PUBREL submits release without emitting PUBCOMP"
                );
                kani::cover!(
                    true,
                    "U8: PUBREL while resent PUBREC is held submits release"
                );
            }
            InboundStage::AwaitPubrel => {
                assert!(
                    pubrel == PubrelDecision::Release { clear_held: false },
                    "D15: PUBREL submits release without emitting PUBCOMP"
                );
                kani::cover!(true, "U9: PUBREL in AwaitPubrel submits release");
            }
            InboundStage::ReleaseInProgress => {
                assert!(
                    pubrel == PubrelDecision::AlreadyReleasing,
                    "D15: PUBREL submits release without emitting PUBCOMP"
                );
                kani::cover!(true, "U10: repeated PUBREL stays releasing");
            }
            InboundStage::AckPending => {
                assert!(pubrel == PubrelDecision::Impossible);
                kani::cover!(true, "U11: PUBREL in AckPending is impossible");
            }
        }
    }
}
