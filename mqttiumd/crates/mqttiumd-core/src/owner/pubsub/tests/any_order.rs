//! The store, the client and the publisher of a session, each in its own time.
//! The store does its commands in order, and a read after those asked before it;
//! the answer of a later command can come before the page of the read.
use super::order::{PUBLISHER, claimable_at, is_claimed, item, stored};
use super::*;
use crate::contract::outcome::RejectReason;
use alloc::collections::{BTreeSet, VecDeque};

/// A read of the stored work, asked for and not done yet, behind so many
/// commands of all.
struct Read {
    behind: usize,
    effect: EffectId,
    after: Option<WorkCursor>,
    limit: u32,
    bytes: u64,
}

/// An owner, its publisher, and TARGET with its client: what the store and the
/// client do is a step of its own, for the test to place.
struct World {
    owner: Owner,
    connection: ConnectionGeneration,
    qos: Qos,
    receive_maximum: u16,
    /// Whether TARGET has a turn as soon as it has work.
    turns: bool,
    /// Whether the indexes are checked after each step.
    checked: bool,
    /// What was done to it.
    log: Vec<(&'static str, usize)>,
    /// What the store holds, in the order of its commits.
    rows: Vec<WorkItem>,
    revision: u64,
    /// The messages of the publisher, from the number 1 on: their publication,
    /// and whether they were claimed with their admission.
    published: Vec<(PublicationId, bool)>,
    /// The numbers of those that the store refuses.
    refused: BTreeSet<u16>,
    commands: VecDeque<(EffectId, Command)>,
    answers: VecDeque<Input>,
    reads: VecDeque<Read>,
    /// Each with the number of commands done before it.
    pages: VecDeque<(Input, usize)>,
    /// How many commands the store has done.
    done: usize,
    frames: VecDeque<(EffectId, ConnectionKey)>,
    /// The deliveries given to the connection, in order, those that wait for the
    /// answer of the client, and those that have it.
    sent: Vec<DeliveryId>,
    unanswered: VecDeque<(OutboundPacketId, DeliveryId)>,
    /// The PUBRELs that wait for their PUBCOMP, and those of the publisher.
    released: VecDeque<OutboundPacketId>,
    releases: VecDeque<InboundPacketId>,
    answered: BTreeSet<DeliveryId>,
    /// The numbers of the messages that arrived.
    arrived: Vec<u16>,
    orders: u64,
    /// The rows that the pages held.
    shown: usize,
    /// The bytes of each payload.
    length: usize,
}

impl World {
    /// Its messages are published, and sent, at `qos`.
    fn new(qos: Qos, receive_maximum: u16) -> Self {
        let mut owner = claimable_at(world_with_exchanges(64), qos);
        owner.pubsub.connections.as_mut_slice()[0].receive_maximum = receive_maximum;
        Self {
            owner,
            connection: CONNECTION,
            qos,
            receive_maximum,
            turns: true,
            checked: true,
            log: Vec::new(),
            rows: Vec::new(),
            revision: 0,
            published: Vec::new(),
            refused: BTreeSet::new(),
            commands: VecDeque::new(),
            answers: VecDeque::new(),
            reads: VecDeque::new(),
            pages: VecDeque::new(),
            done: 0,
            frames: VecDeque::new(),
            sent: Vec::new(),
            unanswered: VecDeque::new(),
            released: VecDeque::new(),
            releases: VecDeque::new(),
            answered: BTreeSet::new(),
            arrived: Vec::new(),
            orders: 100,
            shown: 0,
            length: 16,
        }
    }

    /// Applies `input`, then the turns that TARGET has work for.
    fn step(&mut self, input: Input) {
        assert!(self.apply(input), "no room");
        if self.turns {
            self.work();
        }
    }

    fn work(&mut self) {
        for _ in 0..64 {
            if !self.owner.has_ready_work(TARGET)
                || !self.apply(Input::WorkAvailable { session: TARGET })
            {
                return;
            }
        }
        panic!("the session never went idle");
    }

    /// Returns whether there was room for it: a read waits for its own.
    fn apply(&mut self, mut input: Input) -> bool {
        for _ in 0..3 {
            match self.owner.step(input, TURN) {
                StepOutcome::Applied { .. } => {
                    if self.checked {
                        self.owner.pubsub.assert_indices_kept();
                    }
                    self.take();
                    return true;
                }
                // As the runtime does: what cannot be sent gives its room, or the
                // receipts are collected, and the input comes again.
                StepOutcome::NeedCapacity {
                    input: again, need, ..
                } => {
                    input = again;
                    if need.resource == Resource::PayloadBytes {
                        if self.owner.evict_unsendable_payloads(need.amount) == 0 {
                            return false;
                        }
                    } else {
                        let _ = self.owner.step_checked(Input::MaintainReceipts, TURN);
                        self.take();
                    }
                }
                other => panic!("{other:?}"),
            }
        }
        panic!("there is no room for {input:?}");
    }

    /// Hands what the owner asks for to the store and to the client.
    fn take(&mut self) {
        for (effect, asked) in drain(&mut self.owner) {
            match asked {
                Effect::Persist { command } => self.commands.push_back((effect, command)),
                Effect::LoadWork {
                    after,
                    limit,
                    bytes,
                    ..
                } => self.reads.push_back(Read {
                    behind: self.done + self.commands.len(),
                    effect,
                    after,
                    limit,
                    bytes,
                }),
                Effect::EmitPublish {
                    connection,
                    delivery,
                    payload,
                    packet_id,
                    ..
                } => {
                    assert_eq!(connection.generation, self.connection);
                    self.frames.push_back((effect, connection));
                    self.unanswered.push_back((packet_id, delivery));
                    let place = self.rows.iter().position(|row| row.delivery == delivery);
                    let before = &self.rows[..place.expect("a message that is stored")];
                    let went = |id| self.sent.contains(id) || self.answered.contains(id);
                    assert!(
                        before.iter().all(|row| went(&row.delivery)),
                        "MQTT-4.6.0-6: {delivery:?} passes one of {before:?}"
                    );
                    assert!(!went(&delivery), "{delivery:?} is sent again");
                    self.sent.push(delivery);
                    let payload = payload.as_slice();
                    assert_eq!(payload.len(), self.length);
                    self.arrived
                        .push(u16::from_be_bytes([payload[0], payload[1]]));
                }
                Effect::EmitFrame {
                    connection, frame, ..
                } => {
                    self.frames.push_back((effect, connection));
                    match frame {
                        OutboundFrame::Pubrel { packet_id } => self.released.push_back(packet_id),
                        OutboundFrame::Pubrec { packet_id, .. } => {
                            self.releases.push_back(packet_id);
                        }
                        _ => {}
                    }
                }
                Effect::CollectReceipts { collection } => {
                    let reply = crate::contract::receipts::ReceiptCollectionReply::Applied {
                        closure: collection.closure,
                        removed: 0,
                        retained: 0,
                        more: false,
                    };
                    let collected = Input::ReceiptsCollected {
                        effect,
                        collection,
                        reply,
                    };
                    let outcome = self.owner.step_checked(collected, TURN);
                    assert!(
                        matches!(outcome, StepOutcome::Applied { .. }),
                        "{outcome:?}"
                    );
                }
                Effect::CloseConnection { connection, reason } => assert_ne!(
                    connection, self.connection,
                    "the client is closed: {reason:?}"
                ),
                _ => {}
            }
        }
    }

    fn payload(&self, number: u16) -> SharedBytes {
        let mut payload = vec![0; self.length];
        payload[..2].copy_from_slice(&number.to_be_bytes());
        SharedBytes::copy_from(&payload, self.length).unwrap()
    }

    /// The publisher sends its next message. Returns whether it is claimed with
    /// its admission.
    fn publish(&mut self) -> bool {
        let number = u16::try_from(self.published.len() + 1).unwrap();
        self.log.push(("publish", number.into()));
        self.orders += 1;
        let before = self.commands.len();
        self.step(Input::Packet {
            connection: PUBLISHER,
            ingress_order: self.orders,
            packet: InboundPacket::Publish {
                topic: bytes(b"t/order"),
                qos: self.qos,
                retain: false,
                dup: false,
                packet_id: Some(InboundPacketId::new(number).unwrap()),
                expiry: None,
                properties: None,
                payload: self.payload(number),
            },
        });
        let (_, command) = &self.commands[before];
        let claimed = is_claimed(command);
        let publication = match command.recipe.get() {
            Recipe::AdmitPublication(admission) => admission.publication,
            Recipe::ClaimedPublication(claimed) => claimed.admission.publication,
            other => panic!("an admission: {other:?}"),
        };
        self.published.push((publication, claimed));
        claimed
    }

    /// `publish`, of a message that is stored without its claim, whatever the
    /// state of the session.
    fn publish_unclaimed(&mut self) {
        self.owner.inline_claim_enabled = false;
        assert!(!self.publish());
        self.owner.inline_claim_enabled = true;
    }

    /// The store does the first of the commands it was given.
    fn store(&mut self) {
        let Some((effect, command)) = self.commands.pop_front() else {
            return;
        };
        self.done += 1;
        self.log.push(("store", self.rows.len()));
        let operation = command.recipe.operation();
        let outcome = match command.recipe.get() {
            Recipe::AdmitPublication(admission) => self.admit(admission, None),
            Recipe::ClaimedPublication(claimed) => {
                self.nothing_waits_before(self.rows.len());
                let claim = DeliveryClaim {
                    operation,
                    packet_id: claimed.claim.packet_id,
                    await_pubcomp: false,
                };
                self.admit(&claimed.admission, Some(claim))
            }
            Recipe::ClaimDelivery(c) => {
                match self.rows.iter().position(|row| row.delivery == c.delivery) {
                    None => StoreOutcome::RejectedCertain(RejectReason::PreconditionFailed),
                    Some(row) => {
                        self.nothing_waits_before(row);
                        // A store refuses both, and the owner takes that for
                        // a message that is gone.
                        assert!(
                            self.rows[row].claim.is_none(),
                            "{:?} is claimed twice",
                            c.delivery
                        );
                        assert!(
                            (self.rows.iter())
                                .filter_map(|held| held.claim)
                                .all(|held| held.packet_id != c.packet_id),
                            "{:?} takes the identifier of another",
                            c.delivery
                        );
                        self.rows[row].claim = Some(DeliveryClaim {
                            operation,
                            packet_id: c.packet_id,
                            await_pubcomp: false,
                        });
                        StoreOutcome::Committed(CommitFacts::DeliveryClaimed {
                            delivery: c.delivery,
                            target: c.target,
                            packet_id: c.packet_id,
                            claim: operation,
                        })
                    }
                }
            }
            Recipe::FinishDelivery(c) => {
                let held = self.rows.len();
                self.rows.retain(|row| row.delivery != c.delivery);
                assert!(self.rows.len() < held, "{:?} ends twice", c.delivery);
                StoreOutcome::Committed(CommitFacts::DeliveryFinished {
                    delivery: c.delivery,
                    target: c.target,
                    packet_id: c.packet_id,
                    claim: c.claim,
                })
            }
            Recipe::PreparePubrel(c) => {
                let row = self.rows.iter_mut().find(|row| row.delivery == c.delivery);
                let claim = row.and_then(|row| row.claim.as_mut());
                claim.expect("a message that is claimed").await_pubcomp = true;
                StoreOutcome::Committed(CommitFacts::DeliveryPubrelReady {
                    delivery: c.delivery,
                    target: c.target,
                    packet_id: c.packet_id,
                    claim: c.claim,
                })
            }
            Recipe::ReleaseInbound(c) => StoreOutcome::Committed(CommitFacts::InboundReleased {
                exchange: c.exchange,
            }),
            other => panic!("{other:?}"),
        };
        self.answers.push_back(Input::StoreResult {
            effect,
            operation,
            reply: StoreReply::Outcome(outcome),
        });
    }

    fn admit(
        &mut self,
        admission: &crate::contract::command::AdmitPublication,
        claim: Option<DeliveryClaim>,
    ) -> StoreOutcome {
        let publication = admission.publication;
        let number = self.published.iter().position(|(id, _)| *id == publication);
        let number = u16::try_from(number.unwrap() + 1).unwrap();
        if self.refused.contains(&number) {
            return StoreOutcome::RejectedCertain(RejectReason::CapacityExceeded(
                Resource::PayloadBytes,
            ));
        }
        self.revision += 1;
        self.rows.push(WorkItem {
            order_rev: Revision::new(self.revision),
            delivery: DeliveryId {
                publication,
                index: 0,
            },
            target: TARGET,
            target_revision: Revision::new(1),
            qos: self.qos,
            cause: DeliveryCause::LiveExact,
            retain: false,
            expiry: None,
            properties: None,
            topic: bytes(b"t/order"),
            payload: self.payload(number),
            claim,
        });
        StoreOutcome::Committed(CommitFacts::PublicationAdmitted {
            publication,
            exchange: admission.source.exchange,
        })
    }

    /// No message is claimed in the store before one that comes first: after a
    /// restart they would be sent in the wrong order.
    fn nothing_waits_before(&self, row: usize) {
        let before = &self.rows[..row];
        assert!(
            before.iter().all(|row| row.claim.is_some()),
            "a claim passes one of {before:?}"
        );
    }

    /// The first answer of the store reaches the owner.
    fn answer(&mut self) {
        if let Some(answer) = self.answers.pop_front() {
            self.log.push(("answer", self.answers.len()));
            self.step(answer);
        }
    }

    /// The first read is done, on what the store holds.
    fn read(&mut self) {
        let Some(read) = self.reads.pop_front() else {
            return;
        };
        while self.done < read.behind {
            self.store();
        }
        let rest = (self.rows.iter()).filter(|row| read.after.is_none_or(|at| row.cursor() > at));
        let mut room = read.bytes;
        let (mut items, mut next, mut left_out) = (Vec::new(), None, 0);
        for row in rest {
            let bytes = carried_bytes(&row.topic, &row.payload, None);
            if items.len() == read.limit as usize || bytes > room {
                left_out = if bytes > room { bytes } else { 0 };
                next = items.last().map(WorkItem::cursor);
                break;
            }
            room -= bytes;
            items.push(row.clone());
        }
        self.log.push(("read", items.len()));
        self.shown += items.len();
        let page = Input::WorkPage {
            effect: read.effect,
            session: TARGET,
            items: BoundedVec::from_slice(&items, items.len()).unwrap(),
            next,
            left_out,
            frontier: None,
            read_rev: Revision::new(self.revision),
        };
        self.pages.push_back((page, self.done));
    }

    fn page(&mut self) {
        if let Some((page, done)) = self.pages.pop_front() {
            while self.done - self.answers.len() < done {
                self.answer();
            }
            // As the runtime does, for the read of a connection that ended.
            let Input::WorkPage { effect, .. } = &page else {
                unreachable!();
            };
            self.owner.page_gone(*effect);
            self.log.push(("page", self.pages.len()));
            self.step(page);
        }
    }

    /// What the exchanges of the publisher wait for.
    fn under_way(&self) -> usize {
        self.commands.len() + self.answers.len() + self.frames.len() + self.releases.len()
    }

    /// The first frame is written.
    fn write(&mut self) {
        if let Some((effect, connection)) = self.frames.pop_front() {
            self.step(Input::FrameResult {
                effect,
                connection,
                progress: FrameProgress::Written {
                    confirmed: 20,
                    total: 20,
                },
            });
        }
    }

    /// All the frames are written, and the client answers `count` messages.
    fn serve(&mut self, count: usize) {
        while !self.frames.is_empty() {
            self.write();
        }
        for _ in 0..count {
            self.acknowledge();
            self.complete();
        }
        self.release();
    }

    /// The client answers the first message that waits for it: at QoS 2, with its
    /// PUBREC.
    fn acknowledge(&mut self) {
        let Some((packet_id, delivery)) = self.unanswered.pop_front() else {
            return;
        };
        self.log.push(("acknowledge", packet_id.get().into()));
        self.answered.insert(delivery);
        self.received(if self.qos == Qos::ExactlyOnce {
            InboundPacket::Qos2Ack {
                kind: Qos2Ack::Pubrec,
                packet_id,
                reason: 0,
            }
        } else {
            InboundPacket::Puback {
                packet_id,
                reason: 0,
            }
        });
    }

    /// The client answers the first PUBREL that waits for it.
    fn complete(&mut self) {
        if let Some(packet_id) = self.released.pop_front() {
            self.log.push(("complete", packet_id.get().into()));
            self.received(InboundPacket::Qos2Ack {
                kind: Qos2Ack::Pubcomp,
                packet_id,
                reason: 0,
            });
        }
    }

    fn received(&mut self, packet: InboundPacket) {
        self.orders += 1;
        self.step(Input::Packet {
            connection: self.connection,
            ingress_order: self.orders,
            packet,
        });
    }

    /// The publisher answers the first PUBREC that waits for it.
    fn release(&mut self) {
        if let Some(packet_id) = self.releases.pop_front() {
            self.orders += 1;
            self.step(Input::Packet {
                connection: PUBLISHER,
                ingress_order: self.orders,
                packet: InboundPacket::Pubrel { packet_id },
            });
        }
    }

    /// The first message that waits for the client is answered, to its end, and
    /// the owner knows it. No read is done.
    fn end_first(&mut self) {
        self.acknowledge();
        self.commit();
        self.complete();
        self.commit();
    }

    /// The store does all that it is asked, but the reads, and the owner knows
    /// it.
    fn commit(&mut self) {
        while !self.commands.is_empty() || !self.answers.is_empty() {
            self.store();
            self.answer();
        }
    }

    /// The store does what it is asked but the last `left` commands, and the
    /// owner knows it.
    fn stored(&mut self, left: usize) {
        while self.commands.len() > left
            || !self.answers.is_empty()
            || !self.reads.is_empty()
            || !self.pages.is_empty()
        {
            if self.commands.len() > left {
                self.store();
            }
            self.answer();
            self.read();
            self.page();
        }
    }

    /// All goes on until nothing is left to do.
    fn settle(&mut self) {
        self.turns = true;
        self.work();
        loop {
            self.stored(0);
            if self.frames.is_empty()
                && self.unanswered.is_empty()
                && self.released.is_empty()
                && self.releases.is_empty()
            {
                break;
            }
            self.serve(1);
        }
    }

    /// The client comes back on another connection: what it did not answer is
    /// sent again.
    fn come_back(&mut self) {
        self.log.push(("come back", self.sent.len()));
        self.connection = ConnectionGeneration::new(self.connection.get() + 20);
        self.sent.clear();
        self.unanswered.clear();
        self.released.clear();
        self.frames.clear();
        for input in [
            Input::Packet {
                connection: self.connection,
                ingress_order: 0,
                packet: InboundPacket::ConnectResume {
                    client_id: bytes(b"subscriber"),
                },
            },
            Input::ConnectionSettings {
                connection: self.connection,
                receive_maximum: self.receive_maximum,
                maximum_packet_size: 65536,
            },
        ] {
            self.step(input);
        }
    }

    /// Another client needs `bytes`, and there is no room left. Returns what was
    /// given back.
    fn need(&mut self, bytes: u64) -> u64 {
        let taken = self.owner.pubsub.taken_bytes();
        let limit = core::mem::replace(&mut self.owner.pubsub.outgoing_limit, taken);
        let freed = self.owner.evict_unsendable_payloads(bytes);
        self.owner.pubsub.outgoing_limit = limit;
        self.log.push(("give back", freed as usize));
        freed
    }

    /// Nothing of what happened stays: the messages go the direct way. The
    /// first one of a connection that has read nothing is stored, and read.
    fn is_direct_again(&mut self) {
        if !self.publish() {
            self.settle();
            assert!(self.publish(), "the direct way again");
        }
    }

    /// All that was published has arrived, in order, and nothing is left of it.
    fn all_arrived(&self) {
        let all: Vec<u16> = (1..=self.published.len() as u16)
            .filter(|number| !self.refused.contains(number))
            .collect();
        assert_eq!(self.arrived, all);
        assert!(self.rows.is_empty(), "{:?}", self.rows);
        assert_eq!(self.owner.pubsub.deliveries.len(), 0);
        assert_eq!(self.owner.pubsub.loaded_bytes(), 0);
    }
}

/// What a test did before it failed.
impl Drop for World {
    fn drop(&mut self) {
        if std::thread::panicking() {
            std::eprintln!("{:?}\n{:?}", self.log, self.rows);
        }
    }
}

/// A client whose window of `window` is full of messages claimed with their
/// admission, and `window - 1` behind it that gave their content back. It was
/// read to its end before: the next read begins at the place of the last message
/// of the window as memory knows it, below that of the store.
fn behind_a_full_window(qos: Qos, window: u16) -> World {
    let mut world = World::new(qos, window);
    for _ in 0..=window {
        assert!(world.publish());
    }
    world.stored(0);
    assert!(world.need(1) > 0);
    world.end_first();
    world.stored(0);
    assert_eq!(world.sent.len(), usize::from(window) + 1);
    for _ in 1..window {
        assert!(world.publish());
    }
    world.stored(0);
    assert!(world.need(1) > 0);
    world.shown = 0;
    world
}

/// The end of the first message opens the read of those that gave their content
/// back, and the second one ends while its page, which shows it, is under way:
/// it is not sent again. Its packet identifier is given to no other message
/// before the page is there.
fn ends_during_the_read_after_it(qos: Qos) {
    let mut world = behind_a_full_window(qos, 3);
    world.end_first();
    world.read();
    assert_eq!((world.pages.len(), world.shown), (1, 4));
    world.end_first();
    assert_eq!(world.rows.len(), 3);
    assert!(!world.publish(), "claimed before the page");
    world.page();
    assert_eq!(world.owner.pubsub.deliveries.len(), 3, "it is there again");
    world.settle();
    world.all_arrived();
}

#[test]
fn a_qos1_message_that_ends_during_the_read_after_it_is_not_sent_again() {
    ends_during_the_read_after_it(Qos::AtLeastOnce);
}

#[test]
fn a_qos2_message_that_ends_during_the_read_after_it_is_not_sent_again() {
    ends_during_the_read_after_it(Qos::ExactlyOnce);
}

/// The retained messages of one SUBSCRIBE have one revision. The content of the
/// last ones was given back: the read begins with that revision, not after it,
/// and none is left out.
#[test]
fn a_read_of_messages_of_one_revision_leaves_none_out() {
    let mut world = World::new(Qos::AtLeastOnce, 2);
    world.revision = 7;
    for number in 1..=4 {
        let place = WorkCursor {
            order_rev: Revision::new(7),
            delivery: stored(number),
        };
        world.published.push((place.delivery.publication, false));
        world.rows.push(WorkItem {
            cause: DeliveryCause::RetainedReplay,
            retain: true,
            payload: world.payload(number as u16),
            ..item(place)
        });
    }
    world.owner.mark_session_dirty(TARGET, true);
    world.work();
    world.stored(0);
    assert_eq!((world.shown, world.sent.len()), (4, 2));
    assert!(world.need(1) > 0);
    world.settle();
    world.all_arrived();
}

/// A client that ends a message during each read: its page is void as long as
/// one that was sent before the read can still end, and no longer. All that a
/// window holds has ended then, and the next page counts.
#[test]
fn a_client_that_never_pauses_gets_what_is_read_for_it() {
    const WINDOW: u16 = 16;
    let mut world = behind_a_full_window(Qos::AtLeastOnce, WINDOW);
    let sent = world.sent.len();
    world.end_first();
    let mut reads = 0;
    while world.sent.len() == sent {
        assert_eq!(world.reads.len(), 1);
        world.read();
        world.end_first();
        world.page();
        reads += 1;
    }
    assert!(reads <= WINDOW, "{reads} reads");
    world.settle();
    world.all_arrived();
}

/// All that can happen, in any order: `nothing_waits_before` looks at the order
/// in the store, `take` at that of the client. Returns how many times messages
/// gave their content back, and how many pages came after an end.
fn whatever_happens(seeds: core::ops::RangeInclusive<u64>) -> [usize; 2] {
    let mut seen = [0; 2];
    for seed in seeds {
        let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let mut random = move |below: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % below
        };
        let qos = [Qos::AtLeastOnce, Qos::ExactlyOnce][random(2) as usize];
        let mut world = World::new(qos, [1, 2, 4, 16][random(4) as usize]);
        world.log.push(("seed", seed as usize));
        let comes_back = random(3) == 0;
        for _ in 0..300 {
            world.turns = random(8) > 0;
            world.checked = random(8) == 0;
            match random(100) {
                0..20 if world.under_way() < 32 => {
                    if random(16) == 0 {
                        world.refused.insert(world.published.len() as u16 + 1);
                    }
                    if random(12) == 0 {
                        world.publish_unclaimed();
                    } else {
                        world.publish();
                    }
                }
                20..42 => world.store(),
                42..62 => world.answer(),
                62..70 => world.read(),
                70..78 => {
                    let ended = world.owner.pubsub.connections.as_slice().iter();
                    seen[1] += ended
                        .filter_map(|c| world.owner.pubsub.connections.loading_of(c.generation))
                        .filter(|read| read.invalidated && !world.pages.is_empty())
                        .count();
                    world.page();
                }
                78..84 => {
                    for _ in 0..=random(4) {
                        world.write();
                    }
                }
                84..86 => world.release(),
                86..93 => world.acknowledge(),
                93..96 => world.complete(),
                96..99 => seen[0] += usize::from(world.need(1 + random(200)) > 0),
                99 if comes_back => world.come_back(),
                _ => {}
            }
        }
        world.settle();
        if comes_back {
            // Some arrived twice.
            world.arrived.sort_unstable();
            world.arrived.dedup();
        }
        world.all_arrived();
        world.is_direct_again();
        world.settle();
    }
    seen
}

#[test]
fn the_messages_of_a_client_keep_their_order_whatever_happens() {
    let seen = whatever_happens(1..=60);
    assert!(seen.iter().all(|&times| times > 20), "{seen:?}");
}

#[test]
#[ignore = "a long campaign"]
fn the_messages_of_a_client_keep_their_order_in_a_long_campaign() {
    whatever_happens(61..=3_000);
}
