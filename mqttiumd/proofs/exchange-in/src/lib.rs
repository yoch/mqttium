//! Kani proof of the row of an inbound exchange (`owner/exchange.rs`): each
//! event in each state, then each input of the exchange with the decisions of
//! the product. README.md says what is shown and what is not.

#[cfg(kani)]
mod harnesses {
    use mqttiumd_core::command::CommandPhase;
    use mqttiumd_core::contract::capacity::Resource;
    use mqttiumd_core::contract::ids::*;
    use mqttiumd_core::contract::message_digest::MessageDigest;
    use mqttiumd_core::contract::outcome::{CommitFacts, RejectReason, StoreOutcome, StoreReply};
    use mqttiumd_core::contract::packet::{
        AckReason, OutboundFrame, PubackReason, Qos, SharedBytes,
    };
    use mqttiumd_core::durable_ack::{ResultDecision, on_store_result, on_timeout};
    use mqttiumd_core::owner::proof::exchange::*;

    type Origin = (ConnectionGeneration, u64);

    fn epoch() -> RunEpoch {
        RunEpoch::new(1)
    }

    fn operation() -> OperationId {
        let sequence = OperationSeq::new(kani::any());
        OperationId::new(
            StoreIncarnation::new(1),
            epoch(),
            LogicalOwnerId::new(0),
            sequence,
        )
    }

    fn exchange() -> ExchangeId {
        ExchangeId {
            session: SessionId::new(kani::any()),
            generation: ExchangeGeneration::new(kani::any()),
        }
    }

    fn publication() -> PublicationId {
        let sequence = PublicationSeq::new(kani::any());
        PublicationId::new(
            StoreIncarnation::new(1),
            epoch(),
            LogicalOwnerId::new(0),
            sequence,
        )
    }

    fn effect() -> EffectId {
        EffectId {
            epoch: epoch(),
            owner: LogicalOwnerId::new(0),
            sequence: EffectSeq::new(kani::any()),
        }
    }

    fn origin() -> Origin {
        (ConnectionGeneration::new(kani::any()), kani::any())
    }

    fn some<T>(make: impl FnOnce() -> T) -> Option<T> {
        if kani::any() { Some(make()) } else { None }
    }

    fn connection() -> ConnectionKey {
        ConnectionKey {
            session: SessionId::new(kani::any()),
            generation: ConnectionGeneration::new(kani::any()),
        }
    }

    fn command(phase: CommandPhase) -> Command {
        Command {
            operation: operation(),
            phase,
            deadline: DeadlineToken::new(kani::any()),
            persist: effect(),
            resolutions: some(kani::any),
            store_answered: kani::any(),
        }
    }

    /// A command that has just been submitted.
    fn submitted() -> Command {
        Command {
            resolutions: None,
            store_answered: false,
            ..command(CommandPhase::Submitted)
        }
    }

    fn digest() -> MessageDigest {
        MessageDigest::from_be_bytes(kani::any::<u64>().to_be_bytes())
    }

    fn topic() -> SharedBytes {
        SharedBytes::copy_from(&[], 0).unwrap()
    }

    /// The answer to a message at `qos`, accepted or not.
    fn answer(qos: Qos) -> Reply {
        if qos == Qos::AtLeastOnce {
            Reply::Puback(match kani::any::<u8>() {
                0 => PubackReason::Success,
                1 => PubackReason::NoMatchingSubscribers,
                2 => PubackReason::QuotaExceeded,
                _ => PubackReason::ImplementationSpecificError,
            })
        } else {
            Reply::Pubrec(match kani::any::<u8>() {
                0 => AckReason::Success,
                1 => AckReason::QuotaExceeded,
                _ => AckReason::ImplementationSpecificError,
            })
        }
    }

    fn accepts(reply: Reply) -> bool {
        match reply {
            Reply::Puback(reason) => reason.is_success(),
            Reply::Pubrec(reason) => reason == AckReason::Success,
        }
    }

    /// The states of the design: `R` a release with the store, `K` one that the
    /// store refused and that is kept.
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum In {
        P,
        H,
        W,
        Q,
        R,
        K,
        T,
        A,
    }

    fn is_in(row: Row) -> In {
        match row.state {
            State::Admission(_) => In::P,
            State::Held(..) => In::H,
            State::AwaitPubrel => In::W,
            State::Requested => In::Q,
            State::Release(held) if held.phase == CommandPhase::RejectedCertain => In::K,
            State::Release(_) => In::R,
            State::Retry(_) => In::T,
            State::Ack(..) => In::A,
        }
    }

    fn open(phase: CommandPhase) -> bool {
        matches!(phase, CommandPhase::Submitted | CommandPhase::Indeterminate)
    }

    fn resent(row: Row) -> bool {
        matches!(row.state, State::Held(_, true))
    }

    /// What a row says of itself, whatever happened to it.
    fn valid(row: Row) -> bool {
        let twice = row.qos == Qos::ExactlyOnce;
        let at = is_in(row);
        let command = match row.state {
            State::Admission(held) => open(held.phase),
            State::Release(held) => open(held.phase) || held.phase == CommandPhase::RejectedCertain,
            _ => true,
        };
        let qos = match row.state {
            State::Admission(_) => twice || row.qos == Qos::AtLeastOnce,
            State::Ack(..) => row.qos == Qos::AtLeastOnce,
            State::Held(None, _) => false,
            State::Held(Some(reply), resent) => match reply {
                Reply::Puback(_) => row.qos == Qos::AtLeastOnce && !resent,
                Reply::Pubrec(_) => twice && (!resent || accepts(reply)),
            },
            _ => twice,
        };
        let first = at == In::P || (at == In::H && !resent(row));
        let one_connection = match (row.publish_origin, row.place_origin) {
            (Some((published, _)), Some((placed, _))) => published == placed,
            _ => false,
        };
        let known = row.admission.is_some();
        // A message in memory has no command, and its answer accepts it.
        let memory = !row.in_memory
            || (!known
                && match row.state {
                    State::Held(reply, _) => reply.is_some_and(accepts),
                    _ => matches!(at, In::W | In::Q | In::A),
                });
        // Only a row read from the store has neither.
        let result = match at {
            In::P => !known,
            In::A => known || row.in_memory,
            In::H if !resent(row) => known || row.in_memory,
            _ => true,
        };
        command
            && qos
            && (!first || one_connection)
            && memory
            && result
            && (!row.replaced || !twice)
            && (!row.retired || matches!(at, In::P | In::R | In::K))
    }

    /// Any row in the state `at`, that of a release kept with that of a release.
    fn any_row(at: In) -> Row {
        let raw: u16 = kani::any();
        kani::assume(raw != 0);
        let packet_id = InboundPacketId::new(raw).unwrap();
        let qos = if kani::any() {
            Qos::AtLeastOnce
        } else {
            Qos::ExactlyOnce
        };
        let phase = match kani::any::<u8>() {
            0 => CommandPhase::Submitted,
            1 => CommandPhase::Indeterminate,
            _ => CommandPhase::RejectedCertain,
        };
        let state = match at {
            In::P => State::Admission(command(phase)),
            In::W => State::AwaitPubrel,
            In::Q => State::Requested,
            In::R | In::K => State::Release(command(phase)),
            In::T => State::Retry(operation()),
            In::A => State::Ack(effect(), connection()),
            In::H => State::Held(Some(answer(qos)), kani::any()),
        };
        let row = Row {
            packet_id,
            exchange: exchange(),
            publication: publication(),
            qos,
            publish_origin: some(origin),
            place_origin: some(origin),
            unmatched: kani::any(),
            retain: kani::any(),
            admission: some(operation),
            state,
            retired: kani::any(),
            digest: some(digest),
            replaced: kani::any(),
            in_memory: kani::any(),
        };
        kani::assume(valid(row));
        row
    }

    const REPLACED: u8 = 0;
    const PUBLISH_AGAIN: u8 = 1;
    const REPEAT_HELD: u8 = 2;
    const COMMITTED: u8 = 3;
    const ACK_READY: u8 = 4;
    const ANSWER_HELD: u8 = 5;
    const ANSWER_LEAVES: u8 = 6;
    const STILL_UNKNOWN: u8 = 7;
    const RELEASE_REQUESTED: u8 = 8;
    const RELEASE_SUBMITTED: u8 = 9;
    const PUBREL_AGAIN: u8 = 10;
    const RELEASE_KEPT: u8 = 11;
    const RELEASE_DEFERRED: u8 = 12;
    const ENDED: u8 = 13;
    const ENDED_IN_MEMORY: u8 = 14;
    const CONNECTION_LOST: u8 = 15;
    const RELEASE_SUBMITTED_FOR: u8 = 16;
    const SESSION_ENDED: u8 = 17;

    /// Any event of this kind.
    fn any_event(row: Row, kind: u8) -> Happens {
        match kind {
            REPLACED => Happens::Replaced,
            PUBLISH_AGAIN => Happens::PublishAgain(origin()),
            REPEAT_HELD => Happens::RepeatHeld(Reply::Pubrec(AckReason::Success), origin()),
            COMMITTED => Happens::Committed(operation()),
            ACK_READY => Happens::AckReady(operation(), effect(), connection()),
            ANSWER_HELD => Happens::AnswerHeld(operation(), answer(row.qos)),
            ANSWER_LEAVES => Happens::AnswerLeaves(match kani::any::<u8>() {
                0 => Becomes::Ack(effect(), connection()),
                1 => Becomes::AwaitPubrel,
                _ => Becomes::End,
            }),
            STILL_UNKNOWN => {
                let asked = some(|| (DeadlineToken::new(kani::any()), effect()));
                let armed = some(|| DeadlineToken::new(kani::any()));
                Happens::StillUnknown(CommandPhase::Indeterminate, asked, armed)
            }
            RELEASE_REQUESTED => Happens::ReleaseRequested(some(origin)),
            RELEASE_SUBMITTED => Happens::ReleaseSubmitted(submitted(), None),
            RELEASE_SUBMITTED_FOR => Happens::ReleaseSubmitted(submitted(), Some(origin())),
            PUBREL_AGAIN => Happens::PubrelAgain(origin()),
            RELEASE_KEPT => Happens::ReleaseKept(DeadlineToken::new(kani::any())),
            RELEASE_DEFERRED => Happens::ReleaseDeferred(operation()),
            ENDED => Happens::Ended,
            ENDED_IN_MEMORY => Happens::EndedInMemory,
            CONNECTION_LOST => Happens::ConnectionLost,
            _ => Happens::SessionEnded,
        }
    }

    /// The design, written again: what each event leaves of a row, and in which
    /// state. `None`: it has no meaning there.
    fn table(row: Row, event: Happens) -> Option<(Leaves, In)> {
        use In::*;
        use Leaves::*;
        let at = is_in(row);
        let twice = row.qos == Qos::ExactlyOnce;
        let owed = at == W || resent(row);
        let held = match row.state {
            State::Held(reply, _) => reply.map(accepts),
            _ => None,
        };
        let ends = Some((Ends, at));
        match event {
            Happens::Replaced => (at == P && !twice).then_some((Stays, P)),
            Happens::PublishAgain(_) => matches!(at, P | H | W).then_some((Stays, at)),
            Happens::RepeatHeld(..) => (at == W).then_some((Stays, H)),
            Happens::Committed(_) => (at == P && twice && !row.retired).then_some((Lighter, W)),
            Happens::AckReady(..) => (at == P && !twice && !row.retired).then_some((Lighter, A)),
            Happens::AnswerHeld(..) => (at == P && !row.retired).then_some((Lighter, H)),
            Happens::AnswerLeaves(next) => match (held?, next) {
                (_, Becomes::Ack(..)) if !twice => Some((Stays, A)),
                (true, Becomes::AwaitPubrel) if twice => Some((Stays, W)),
                (false, Becomes::End) if twice => ends,
                _ => None,
            },
            Happens::StillUnknown(..) => matches!(at, P | R).then_some((Stays, at)),
            Happens::ReleaseRequested(_) => owed.then_some((Stays, Q)),
            Happens::ReleaseSubmitted(..) => {
                (!row.in_memory && (owed || matches!(at, Q | K | T))).then_some((Stays, R))
            }
            Happens::PubrelAgain(_) => matches!(at, Q | R | K | T).then_some((Stays, at)),
            Happens::ReleaseKept(_) => (at == R).then_some((Stays, K)),
            Happens::ReleaseDeferred(_) => (at == K && !row.retired).then_some((Stays, T)),
            Happens::Ended => match at {
                P | R => ends,
                A if !row.in_memory => ends,
                K if row.retired => ends,
                _ => None,
            },
            Happens::EndedInMemory => {
                (row.in_memory && (owed || matches!(at, Q | A))).then_some((Ends, at))
            }
            Happens::ConnectionLost => match (at, held) {
                (H, Some(true)) if twice => Some((Stays, W)),
                (H | A, _) => ends,
                _ => None,
            },
            Happens::SessionEnded if matches!(at, P | R | K) => Some((Stays, at)),
            Happens::SessionEnded => ends,
        }
    }

    /// An event of this kind on any row in this state. Returns what it left.
    fn happens(at: In, kind: u8) -> Option<Leaves> {
        let before = any_row(at);
        let event = any_event(before, kind);
        let mut probe = Probe::new(before, topic());
        let left = probe.on(event);
        let after = probe.row();
        let expected = table(before, event);
        assert!(
            left == expected.map(|(leaves, _)| leaves),
            "E1: the event is refused, or leaves what the table says"
        );
        if left.is_none() {
            assert!(after == before, "E2: a refused event changes nothing");
        } else if left == Some(Leaves::Ends) {
            assert!(after == before, "E3: a row that is over is left as it was");
        } else {
            assert!(valid(after), "E4: the row stays valid");
            assert!(
                expected.is_some_and(|(_, at)| at == is_in(after)),
                "E5: it goes to the state of the table"
            );
            assert!(
                (left == Some(Leaves::Lighter))
                    == (is_in(before) == In::P && is_in(after) != In::P),
                "E6: the message is given back when its result is known"
            );
            assert!(
                after.retired == (before.retired || event == Happens::SessionEnded),
                "E7: a command outlives its session, and says so"
            );
            let same = Row {
                publish_origin: before.publish_origin,
                place_origin: before.place_origin,
                admission: before.admission,
                state: before.state,
                retired: before.retired,
                replaced: before.replaced,
                ..after
            };
            assert!(
                same == before,
                "E8: what names the exchange and its message stays"
            );
            assert!(
                before.admission.is_none() || after.admission == before.admission,
                "E9: the admission is remembered"
            );
        }
        core::mem::forget(probe);
        left
    }

    /// Each of these kinds of events, on any row.
    fn each(kinds: [u8; 2]) {
        let left = [
            happens(any_state(), kinds[0]),
            happens(any_state(), kinds[1]),
        ];
        kani::cover!(left[0].is_none(), "the first is refused");
        kani::cover!(left[1].is_none(), "the second is refused");
        kani::cover!(left[0].is_some(), "the first is accepted");
        kani::cover!(left[1].is_some(), "the second is accepted");
    }

    fn any_state() -> In {
        match kani::any::<u8>() {
            0 => In::P,
            1 => In::H,
            2 => In::W,
            3 => In::Q,
            4 => In::R,
            5 => In::T,
            _ => In::A,
        }
    }

    #[kani::proof]
    fn a_publish_comes_again() {
        each([PUBLISH_AGAIN, REPEAT_HELD]);
    }

    #[kani::proof]
    fn a_message_is_replaced_or_its_command_goes_on() {
        each([REPLACED, STILL_UNKNOWN]);
    }

    #[kani::proof]
    fn a_result_is_known() {
        each([COMMITTED, ANSWER_HELD]);
    }

    /// Alone: it takes most of the memory.
    #[kani::proof]
    fn a_puback_leaves_with_the_result() {
        let left = happens(any_state(), ACK_READY);
        kani::cover!(left.is_none(), "refused");
        kani::cover!(left == Some(Leaves::Lighter), "accepted");
    }

    #[kani::proof]
    fn a_held_answer_leaves_or_is_lost() {
        each([ANSWER_LEAVES, CONNECTION_LOST]);
    }

    #[kani::proof]
    fn a_pubrel_asks_for_the_release() {
        each([RELEASE_REQUESTED, PUBREL_AGAIN]);
    }

    #[kani::proof]
    fn a_release_is_submitted() {
        each([RELEASE_SUBMITTED, RELEASE_SUBMITTED_FOR]);
    }

    #[kani::proof]
    fn a_release_is_refused() {
        each([RELEASE_KEPT, RELEASE_DEFERRED]);
    }

    #[kani::proof]
    fn an_exchange_ends() {
        each([ENDED, ENDED_IN_MEMORY]);
    }

    #[kani::proof]
    fn a_session_ends() {
        let left = happens(any_state(), SESSION_ENDED);
        kani::cover!(left == Some(Leaves::Stays), "its command goes on");
        kani::cover!(left == Some(Leaves::Ends), "it ends too");
    }

    // The second part: one input of the exchange, with the decisions of the
    // product, and the events that the owner plans for each of them.

    /// Whether the store has the message, or was asked for nothing. An answer
    /// that is on its way at QoS 1 says no more which one it is.
    fn stored(row: Row) -> Option<bool> {
        match row.state {
            State::Admission(_) => Some(false),
            State::Held(reply, _) => reply.map(accepts),
            State::Ack(..) => None,
            _ => Some(true),
        }
    }

    /// `event` is planned: the row has it. Returns whether the exchange is over.
    fn planned(probe: &mut Probe, event: Happens) -> bool {
        let left = probe.on(event);
        assert!(left.is_some(), "T1: no planned event is refused");
        left == Some(Leaves::Ends)
    }

    /// The step is over: `known` is what the store has.
    fn settled(probe: Probe, over: bool, known: Option<bool>) {
        if !over {
            let after = probe.row();
            assert!(valid(after), "T2: the row stays valid");
            assert!(
                stored(after).is_none_or(|now| Some(now) == known),
                "T3: the row says what the store has"
            );
        }
        core::mem::forget(probe);
    }

    fn sent() -> Option<(EffectId, ConnectionKey)> {
        some(|| (effect(), connection()))
    }

    fn leaves(reply: Reply, known: Option<bool>) {
        assert!(
            !accepts(reply) || known == Some(true),
            "T4: no answer accepts a message that the store does not have"
        );
    }

    /// The held answer, if there is one, has its turn.
    fn turn(probe: &mut Probe, known: Option<bool>) -> bool {
        let row = probe.row();
        let State::Held(Some(reply), _) = row.state else {
            return false;
        };
        leaves(reply, known);
        let to = (effect(), connection());
        let next = Probe::after(&reply.frame(row.packet_id), Some(to));
        planned(probe, Happens::AnswerLeaves(next))
    }

    /// Any row that a packet of its client finds.
    fn found() -> Row {
        let row = any_row(any_state());
        kani::assume(!row.retired && !row.replaced && is_in(row) != In::A);
        row
    }

    #[kani::proof]
    fn a_copy_opens_nothing_and_is_answered_once_stored() {
        let before = found();
        let mut probe = Probe::new(before, topic());
        let known = stored(before);
        let at = is_in(before);
        let from = origin();
        let carried = before.place_origin.is_some_and(|(peer, _)| peer == from.0);
        let says = before.digest.unwrap_or_else(digest);
        let ending = matches!(at, In::Q | In::R | In::K | In::T);
        let mut over = false;
        let decided = probe.on_publish(from, before.qos, says);
        match decided {
            Published::Beside => assert!(
                before.qos == Qos::AtLeastOnce && !carried,
                "T5: at QoS 2 a copy opens no exchange"
            ),
            Published::Blocked => assert!(
                ending && !carried,
                "T6: a copy waits only for an exchange that ends"
            ),
            Published::ProtocolError => assert!(
                ending && carried,
                "T7: only a copy after its PUBREL is an error"
            ),
            Published::Copy(_) => {
                over = planned(&mut probe, Happens::PublishAgain(from));
                if kani::any() {
                    over = turn(&mut probe, known);
                }
            }
            Published::Again(reply) => {
                assert!(
                    reply == Some(Reply::Pubrec(AckReason::Success)),
                    "T8: the PUBREC is sent again"
                );
                if kani::any() {
                    over = planned(
                        &mut probe,
                        Happens::RepeatHeld(Reply::Pubrec(AckReason::Success), from),
                    );
                } else {
                    leaves(Reply::Pubrec(AckReason::Success), known);
                    over = planned(&mut probe, Happens::PublishAgain(from));
                }
            }
            Published::Impossible => assert!(false, "T9: the identifier leads to no such row"),
        }
        kani::cover!(
            matches!(decided, Published::Copy(_)) && over,
            "a held refusal leaves"
        );
        kani::cover!(
            matches!(decided, Published::Again(_)) && !carried,
            "sent again elsewhere"
        );
        kani::cover!(decided == Published::Beside, "beside, at QoS 1");
        kani::cover!(decided == Published::Blocked, "waits");
        settled(probe, over, known);
    }

    #[kani::proof]
    fn a_pubrel_is_answered_after_the_release() {
        let before = found();
        let mut probe = Probe::new(before, topic());
        let known = stored(before);
        let from = origin();
        let mut over = false;
        let decided = probe.on_pubrel(from.0);
        match decided {
            Released::Unknown | Released::Absorbed => {}
            Released::ProtocolError => {
                assert!(
                    before.qos == Qos::AtLeastOnce
                        || is_in(before) == In::P
                        || is_in(before) == In::H,
                    "T10: no PUBREC left"
                );
            }
            Released::Release { clear_held } => {
                assert!(
                    known == Some(true) && clear_held == resent(before),
                    "T11: only a message that is stored is released"
                );
                if kani::any() {
                    over = planned(&mut probe, Happens::ReleaseRequested(Some(from)));
                } else if before.in_memory {
                    // Its PUBCOMP leaves: the store has nothing to release.
                    over = planned(&mut probe, Happens::EndedInMemory);
                } else {
                    over = planned(
                        &mut probe,
                        Happens::ReleaseSubmitted(submitted(), Some(from)),
                    );
                }
                assert!(
                    !over || before.in_memory,
                    "T12: no PUBCOMP before the release is committed"
                );
            }
            Released::Again => over = planned(&mut probe, Happens::PubrelAgain(from)),
            Released::Impossible => assert!(false, "T9: the identifier leads to no such row"),
        }
        kani::cover!(over, "in memory");
        kani::cover!(decided == Released::Again, "from another connection");
        kani::cover!(
            matches!(decided, Released::Release { clear_held: true }),
            "a PUBREC is held"
        );
        settled(probe, over, known);
    }

    /// The store answers the command of a row, any command, any answer.
    fn answered(reply: StoreReply) -> (Row, Probe, ResultDecision) {
        let at = if kani::any() { In::P } else { In::R };
        let before = any_row(at);
        // The owner judges the answer to a refused release apart.
        kani::assume(is_in(before) != In::K);
        let probe = Probe::new(before, topic());
        let (State::Admission(command) | State::Release(command)) = before.state else {
            unreachable!()
        };
        let exchange = probe.durable_exchange(kani::any()).expect("a command");
        let decision = on_store_result(exchange, command.phase, reply);
        (before, probe, decision)
    }

    /// The first answer: now, to nobody, or in its turn.
    fn first_answer(probe: &mut Probe, frame: OutboundFrame, known: Option<bool>) -> bool {
        let row = probe.row();
        let Some(reply) = Reply::of(&frame, row.packet_id) else {
            panic!("T13: an admission is answered by a PUBACK or a PUBREC");
        };
        if kani::any() {
            return planned(probe, Happens::AnswerHeld(operation(), reply));
        }
        let sent = sent();
        if sent.is_some() {
            leaves(reply, known);
        }
        match Probe::after(&frame, sent) {
            Becomes::Ack(effect, to) => planned(probe, Happens::AckReady(operation(), effect, to)),
            Becomes::AwaitPubrel => planned(probe, Happens::Committed(operation())),
            Becomes::End => planned(probe, Happens::Ended),
        }
    }

    #[kani::proof]
    fn a_commit_is_answered_once() {
        let facts = if kani::any() {
            CommitFacts::PublicationAdmitted {
                publication: publication(),
                exchange: exchange(),
            }
        } else {
            CommitFacts::InboundReleased {
                exchange: exchange(),
            }
        };
        let (before, mut probe, decision) =
            answered(StoreReply::Outcome(StoreOutcome::Committed(facts)));
        let admits = is_in(before) == In::P;
        let own = match facts {
            CommitFacts::PublicationAdmitted {
                publication,
                exchange,
            } => admits && publication == before.publication && exchange == before.exchange,
            CommitFacts::InboundReleased { exchange } => !admits && exchange == before.exchange,
            _ => false,
        };
        let ResultDecision::Committed { frame, .. } = decision else {
            assert!(!own, "T14: its commit is taken");
            core::mem::forget(probe);
            return;
        };
        assert!(own, "T15: and no other");
        assert!(
            frame.is_none() == before.retired,
            "T16: a session that ended gets no answer"
        );
        let over = match frame {
            Some(frame) if admits => {
                assert!(
                    stored(before) == Some(false),
                    "T17: a message is given to its receivers once"
                );
                first_answer(&mut probe, frame, Some(true))
            }
            Some(frame) => {
                assert!(
                    matches!(
                        frame,
                        OutboundFrame::Pubcomp {
                            reason: AckReason::Success,
                            ..
                        }
                    ),
                    "T18: the release is answered by its PUBCOMP"
                );
                planned(&mut probe, Happens::Ended)
            }
            None => planned(&mut probe, Happens::Ended),
        };
        kani::cover!(admits && !over, "admitted");
        kani::cover!(!admits && over && frame.is_some(), "PUBCOMP");
        kani::cover!(before.retired, "of a session that ended");
        settled(probe, over, Some(true));
    }

    #[kani::proof]
    fn a_refusal_accepts_nothing() {
        let reason = match kani::any::<u8>() {
            0 => RejectReason::PreconditionFailed,
            1 => RejectReason::Fenced,
            2 => RejectReason::EpochClosed,
            3 => RejectReason::CapacityExceeded(Resource::PayloadBytes),
            _ => RejectReason::OwnerMismatch,
        };
        let (before, mut probe, decision) =
            answered(StoreReply::Outcome(StoreOutcome::RejectedCertain(reason)));
        let ResultDecision::Rejected {
            frame,
            keep_release,
        } = decision
        else {
            // The broker stops.
            assert!(is_in(before) == In::R, "T19: a message may be refused");
            core::mem::forget(probe);
            return;
        };
        let over = match frame {
            _ if keep_release => planned(
                &mut probe,
                Happens::ReleaseKept(DeadlineToken::new(kani::any())),
            ),
            Some(frame) => first_answer(&mut probe, frame, Some(false)),
            None => planned(&mut probe, Happens::Ended),
        };
        kani::cover!(keep_release, "a release is kept");
        kani::cover!(over && frame.is_some(), "a PUBREC refuses");
        kani::cover!(!over && !keep_release, "a refusal is held, or is a PUBACK");
        settled(probe, over, stored(before));
    }

    /// The store does not know, a deadline passes, or a wake comes.
    #[kani::proof]
    fn an_unknown_result_answers_nothing() {
        let before = any_row(any_state());
        let mut probe = Probe::new(before, topic());
        let mut over = false;
        match before.state {
            State::Release(command) if command.phase == CommandPhase::RejectedCertain => {
                if before.retired {
                    over = planned(&mut probe, Happens::Ended);
                } else if kani::any() {
                    planned(&mut probe, Happens::ReleaseSubmitted(submitted(), None));
                } else {
                    planned(&mut probe, Happens::ReleaseDeferred(operation()));
                }
            }
            State::Admission(command) | State::Release(command) => {
                let (phase, asked, armed) = if kani::any() {
                    let phase = on_timeout(command.phase).expect("an open command").phase;
                    let asked = (DeadlineToken::new(kani::any()), effect());
                    (phase, Some(asked), None)
                } else {
                    let exchange = probe.durable_exchange(kani::any()).expect("a command");
                    let reply = StoreReply::Outcome(StoreOutcome::PendingOrUnknown);
                    let ResultDecision::Await { phase } =
                        on_store_result(exchange, command.phase, reply)
                    else {
                        panic!("T20: it is waited for");
                    };
                    (phase, None, some(|| DeadlineToken::new(kani::any())))
                };
                over = planned(&mut probe, Happens::StillUnknown(phase, asked, armed));
            }
            State::Requested if before.in_memory => {
                over = planned(&mut probe, Happens::EndedInMemory);
            }
            State::Requested | State::Retry(_) => {
                planned(&mut probe, Happens::ReleaseSubmitted(submitted(), None));
            }
            _ => {}
        }
        kani::cover!(
            over && before.retired,
            "nothing is owed to a session that ended"
        );
        kani::cover!(over && before.in_memory, "PUBCOMP, in memory");
        settled(probe, over, stored(before));
    }

    /// A held answer has its turn, a PUBACK is written, the connection is lost.
    #[kani::proof]
    fn an_answer_that_leaves_was_owed() {
        let before = any_row(if kani::any() { In::H } else { In::A });
        let mut probe = Probe::new(before, topic());
        let known = stored(before);
        let lost = kani::any();
        let over = if lost {
            planned(&mut probe, Happens::ConnectionLost)
        } else if is_in(before) == In::H {
            turn(&mut probe, known)
        } else if before.in_memory {
            planned(&mut probe, Happens::EndedInMemory)
        } else {
            planned(&mut probe, Happens::Ended)
        };
        kani::cover!(lost && !over, "a PUBREC that is held counts as sent");
        kani::cover!(
            !lost && !over && before.qos == Qos::ExactlyOnce,
            "a PUBREC leaves"
        );
        settled(probe, over, known);
    }

    /// What an exchange is when it opens.
    #[kani::proof]
    fn an_exchange_opens_valid() {
        let mut row = any_row(any_state());
        row.publish_origin = Some(origin());
        kani::assume(match row.state {
            State::Admission(command) => command.phase == CommandPhase::Submitted,
            State::Held(Some(reply), false) => accepts(reply),
            State::AwaitPubrel | State::Ack(..) => true,
            _ => false,
        });
        if kani::any() {
            let Some(probe) = Probe::opens(row, topic()) else {
                unreachable!()
            };
            let known = if is_in(row) == In::P {
                Some(false)
            } else {
                Some(true)
            };
            settled(probe, false, known);
        } else {
            settled(Probe::recovered(row, digest()), false, Some(true));
        }
    }
}
