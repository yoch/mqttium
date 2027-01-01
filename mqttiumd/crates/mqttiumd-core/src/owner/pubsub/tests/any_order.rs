//! The store, the client and the publisher of a session, each in its own time.
//! The store does its commands in order, and a read after those asked before it;
//! the answer of a later command can come before the page of the read.
use super::order::{PUBLISHER, claimable_at, is_claimed, item, stored};
use super::*;
use crate::contract::ids::OperationSeq;
use crate::contract::outcome::RejectReason;
use crate::contract::will::{WillIntent, WillSpec, WillState};
use alloc::collections::{BTreeSet, VecDeque};

/// A read of the stored work, asked for and not done yet, behind so many
/// commands of all.
pub(super) struct Read {
    pub(super) behind: usize,
    pub(super) effect: EffectId,
    pub(super) after: Option<WorkCursor>,
    pub(super) until: Option<DeliveryId>,
    pub(super) limit: u32,
    pub(super) bytes: u64,
}

/// An owner, its publisher, and TARGET with its client: what the store and the
/// client do is a step of its own, for the test to place.
pub(super) struct World {
    pub(super) owner: Owner,
    pub(super) connection: ConnectionGeneration,
    pub(super) qos: Qos,
    pub(super) receive_maximum: u16,
    /// Whether TARGET has a turn as soon as it has work.
    pub(super) turns: bool,
    /// Whether the indexes are checked after each step.
    pub(super) checked: bool,
    /// What was done to it.
    pub(super) log: Vec<(&'static str, usize)>,
    /// What the store holds, in the order of its commits.
    pub(super) rows: Vec<WorkItem>,
    pub(super) revision: u64,
    /// The messages of the publisher, from the number 1 on: their publication,
    /// and whether they were claimed with their admission.
    pub(super) published: Vec<(PublicationId, bool)>,
    /// The numbers of those that the store refuses.
    pub(super) refused: BTreeSet<u16>,
    pub(super) commands: VecDeque<(EffectId, Command)>,
    pub(super) answers: VecDeque<Input>,
    pub(super) reads: VecDeque<Read>,
    /// Each with the number of commands done before it.
    pub(super) pages: VecDeque<(Input, usize)>,
    /// How many commands the store has done.
    pub(super) done: usize,
    /// The read of the Wills whose page is owed.
    pub(super) wills: Option<EffectId>,
    pub(super) frames: VecDeque<(EffectId, ConnectionKey)>,
    /// The deliveries given to the connection, in order, those that wait for the
    /// answer of the client, and those that have it.
    pub(super) sent: Vec<DeliveryId>,
    pub(super) unanswered: VecDeque<(OutboundPacketId, DeliveryId)>,
    /// The PUBRELs that wait for their PUBCOMP, and those of the publisher.
    pub(super) released: VecDeque<OutboundPacketId>,
    pub(super) releases: VecDeque<InboundPacketId>,
    pub(super) answered: BTreeSet<DeliveryId>,
    /// The numbers of the messages that arrived.
    pub(super) arrived: Vec<u16>,
    pub(super) orders: u64,
    /// The rows that the pages held.
    pub(super) shown: usize,
    /// The bytes of each payload.
    pub(super) length: usize,
    /// The time, and that of the messages published: in seconds.
    pub(super) now: u64,
    pub(super) interval: Option<u32>,
    /// How many times the store has told of messages whose time was over.
    pub(super) swept: usize,
    /// Whether the client leaves its connection.
    pub(super) left: bool,
}

impl World {
    /// Its messages are published, and sent, at `qos`.
    pub(super) fn new(qos: Qos, receive_maximum: u16) -> Self {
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
            wills: None,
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
            now: 0,
            interval: None,
            swept: 0,
            left: false,
        }
    }

    /// Applies `input`, then the turns that TARGET has work for.
    pub(super) fn step(&mut self, input: Input) {
        assert!(self.apply(input), "no room");
        if self.turns {
            self.work();
        }
    }

    pub(super) fn work(&mut self) {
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
    pub(super) fn apply(&mut self, mut input: Input) -> bool {
        for _ in 0..3 {
            match self.owner.step(input, TURN) {
                StepOutcome::Applied { .. } => {
                    if self.checked {
                        self.owner.pubsub.assert_indices_kept();
                    }
                    self.owner.assert_exchange_indexes();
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
    pub(super) fn take(&mut self) {
        for (effect, asked) in drain(&mut self.owner) {
            match asked {
                Effect::Persist { command } => self.commands.push_back((effect, command)),
                Effect::LoadWork {
                    after,
                    until,
                    limit,
                    bytes,
                    ..
                } => self.reads.push_back(Read {
                    behind: self.done + self.commands.len(),
                    effect,
                    after,
                    until,
                    limit,
                    bytes,
                }),
                Effect::LoadWills { .. } => self.wills = Some(effect),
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
                        (before.iter()).all(|row| went(&row.delivery) || self.is_over(row)),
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

    pub(super) fn payload(&self, number: u16) -> SharedBytes {
        let mut payload = vec![0; self.length];
        payload[..2].copy_from_slice(&number.to_be_bytes());
        SharedBytes::copy_from(&payload, self.length).unwrap()
    }

    /// The publisher sends its next message. Returns whether it is claimed with
    /// its admission.
    pub(super) fn publish(&mut self) -> bool {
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
                expiry: self.interval.map(|interval| MessageExpiry {
                    observed: message_time(self.now),
                    interval,
                }),
                properties: None,
                payload: self.payload(number),
            },
        });
        let (_, command) = &self.commands[before];
        let claimed = is_claimed(command);
        let admission = command.recipe.get().admission().expect("an admission");
        self.published.push((admission.publication, claimed));
        claimed
    }

    /// The Will of a client that is gone goes to the topic of the messages.
    /// Returns whether it is claimed with its commit, or none if the owner reads
    /// no Will now: it awaits the first answer to one.
    pub(super) fn will(&mut self) -> Option<bool> {
        self.owner.wills.rescan = true;
        if !self.owner.will_discovery_startable() {
            return None;
        }
        let number = u16::try_from(self.published.len() + 1).unwrap();
        self.log.push(("will", number.into()));
        let before = self.commands.len();
        assert!(self.apply(Input::DiscoverWills), "no room");
        let will = WillIntent {
            id: OperationId::new(
                StoreIncarnation::new(1),
                RunEpoch::new(1),
                LogicalOwnerId::new(4),
                OperationSeq::new(number.into()),
            ),
            session: SessionId::new(1_000 + u64::from(number)),
            client_id: bytes(format!("gone {number}").as_bytes()),
            owner: None,
            spec: WillSpec {
                retain: false,
                qos: self.qos,
                topic: bytes(b"t/order"),
                payload: self.payload(number),
                properties: Default::default(),
            },
            state: WillState::Due(0),
        };
        let effect = self.wills.take().expect("a read of the Wills");
        self.step(Input::WillPage {
            effect,
            items: BoundedVec::from_slice(core::slice::from_ref(&will), 1).unwrap(),
            next: None,
            next_due: None,
        });
        let (_, command) = &self.commands[before];
        let recipe = command.recipe.get();
        let Recipe::WillPublication(publication) = recipe.inner_publication() else {
            panic!("a Will: {recipe:?}");
        };
        let claimed = !recipe.claims().is_empty();
        self.published.push((publication.publication, claimed));
        Some(claimed)
    }

    /// `seconds` go by, and the owner is told.
    pub(super) fn wait(&mut self, seconds: u64) {
        self.now += seconds;
        self.log.push(("wait", self.now as usize));
        self.step(Input::MessageClock {
            now: message_time(self.now),
        });
    }

    /// Whether the time of a message is over.
    fn is_over(&self, row: &WorkItem) -> bool {
        (row.expiry)
            .is_some_and(|expiry| expiry.state(message_time(self.now)) == ExpiryState::Expired)
    }

    /// The store removes the messages whose time is over and that are not
    /// claimed, and tells the owner.
    pub(super) fn sweep(&mut self) {
        let (over, rows): (Vec<_>, Vec<_>) = (core::mem::take(&mut self.rows).into_iter())
            .partition(|row| row.claim.is_none() && self.is_over(row));
        self.rows = rows;
        self.log.push(("sweep", over.len()));
        if over.is_empty() {
            return;
        }
        let expired: Vec<_> = (over.iter())
            .map(|row| crate::contract::message_expiry::ExpiredDelivery {
                payload_len: row.payload.len() as u64,
                qos: row.qos,
                delivery: row.delivery,
                target: TARGET,
            })
            .collect();
        for row in &over {
            self.never_arrives(row.delivery);
        }
        self.swept += 1;
        self.answers.push_back(Input::MessagesExpired {
            deliveries: BoundedVec::from_slice(&expired, expired.len()).unwrap(),
        });
    }

    fn number(&self, publication: PublicationId) -> u16 {
        let place = self.published.iter().position(|(id, _)| *id == publication);
        u16::try_from(place.unwrap() + 1).unwrap()
    }

    fn never_arrives(&mut self, delivery: DeliveryId) {
        let number = self.number(delivery.publication);
        self.refused.insert(number);
    }

    /// `publish`, of a message that is stored without its claim, whatever the
    /// state of the session.
    pub(super) fn publish_unclaimed(&mut self) {
        self.owner.inline_claim_enabled = false;
        assert!(!self.publish());
        self.owner.inline_claim_enabled = true;
    }

    /// The store does the first of the commands it was given.
    pub(super) fn store(&mut self) {
        let Some((effect, command)) = self.commands.pop_front() else {
            return;
        };
        self.done += 1;
        self.log.push(("store", self.rows.len()));
        let operation = command.recipe.operation();
        let recipe = command.recipe.get();
        let expiry = match recipe.inner_publication() {
            Recipe::ExpiringPublication(publication) => Some(publication.expiry),
            _ => None,
        };
        let outcome = match recipe {
            recipe
                if recipe.admission().is_some()
                    || matches!(recipe.inner_publication(), Recipe::WillPublication(_)) =>
            {
                let claim = recipe.claims().first().map(|claim| DeliveryClaim {
                    operation,
                    packet_id: claim.packet_id,
                    await_pubcomp: false,
                });
                if claim.is_some() {
                    self.nothing_waits_before(self.rows.len());
                }
                let (publication, facts) = match recipe.inner_publication() {
                    Recipe::WillPublication(will) => (
                        will.publication,
                        CommitFacts::WillPublished {
                            will: will.will,
                            publication: will.publication,
                        },
                    ),
                    _ => {
                        let admission = recipe.admission().expect("an admission");
                        (
                            admission.publication,
                            CommitFacts::PublicationAdmitted {
                                publication: admission.publication,
                                exchange: admission.source.exchange,
                            },
                        )
                    }
                };
                self.admit(publication, expiry, claim, facts)
            }
            Recipe::ExpireDelivery(c) => {
                let c = &c.finish;
                self.rows.retain(|row| row.delivery != c.delivery);
                self.never_arrives(c.delivery);
                StoreOutcome::Committed(CommitFacts::DeliveryExpired {
                    delivery: c.delivery,
                    target: c.target,
                    packet_id: c.packet_id,
                    claim: c.claim,
                })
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
            Recipe::UpdateSubscriptions(change) => {
                StoreOutcome::Committed(CommitFacts::SubscriptionsChanged {
                    session: change.session,
                    route_revision: change.route_revision.checked_next().unwrap(),
                    replays: None,
                })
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

    pub(super) fn admit(
        &mut self,
        publication: PublicationId,
        expiry: Option<MessageExpiry>,
        claim: Option<DeliveryClaim>,
        facts: CommitFacts,
    ) -> StoreOutcome {
        let number = self.number(publication);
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
            expiry,
            properties: None,
            topic: bytes(b"t/order"),
            payload: self.payload(number),
            claim,
        });
        StoreOutcome::Committed(facts)
    }

    /// No message is claimed in the store before one that comes first: after a
    /// restart they would be sent in the wrong order.
    pub(super) fn nothing_waits_before(&self, row: usize) {
        let before = &self.rows[..row];
        assert!(
            (before.iter()).all(|row| row.claim.is_some() || self.is_over(row)),
            "a claim passes one of {before:?}"
        );
    }

    /// The first answer of the store reaches the owner.
    pub(super) fn answer(&mut self) {
        if let Some(answer) = self.answers.pop_front() {
            self.log.push(("answer", self.answers.len()));
            self.step(answer);
        }
    }

    /// The store cannot tell yet what became of the first command to answer:
    /// it does so after those that it has done since.
    pub(super) fn doubt(&mut self) {
        let Some(&Input::StoreResult {
            effect, operation, ..
        }) = self.answers.front()
        else {
            return;
        };
        let answer = self.answers.pop_front().unwrap();
        self.log.push(("doubt", self.answers.len()));
        self.answers.push_back(answer);
        self.step(Input::StoreResult {
            effect,
            operation,
            reply: StoreReply::Outcome(StoreOutcome::PendingOrUnknown),
        });
    }

    /// The store cannot tell what becomes of the first command that it was given,
    /// and does it later: the reads asked for meanwhile show nothing of it.
    pub(super) fn read_before_the_first_command(&mut self) {
        let (effect, command) = self.commands.front().expect("a command");
        let unknown = Input::StoreResult {
            effect: *effect,
            operation: command.recipe.operation(),
            reply: StoreReply::Outcome(StoreOutcome::PendingOrUnknown),
        };
        self.step(unknown);
        while let Some(read) = self.reads.front_mut() {
            read.behind = self.done;
            self.read();
            self.page();
        }
    }

    /// The first read is done, on what the store holds.
    pub(super) fn read(&mut self) {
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
            if read.until == Some(row.delivery) {
                next = Some(row.cursor());
                break;
            }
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
        self.pages.push_back((page, self.done + self.swept));
    }

    pub(super) fn page(&mut self) {
        if let Some((_, done)) = self.pages.front() {
            let done = *done;
            while self.done + self.swept - self.answers.len() < done {
                self.answer();
            }
            self.early_page();
        }
    }

    /// `page`, whatever answers are still to come.
    pub(super) fn early_page(&mut self) {
        if let Some((page, _)) = self.pages.pop_front() {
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
    pub(super) fn under_way(&self) -> usize {
        self.commands.len() + self.answers.len() + self.frames.len() + self.releases.len()
    }

    /// The first frame is written.
    pub(super) fn write(&mut self) {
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
    pub(super) fn serve(&mut self, count: usize) {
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
    pub(super) fn acknowledge(&mut self) {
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
    pub(super) fn complete(&mut self) {
        if let Some(packet_id) = self.released.pop_front() {
            self.log.push(("complete", packet_id.get().into()));
            self.received(InboundPacket::Qos2Ack {
                kind: Qos2Ack::Pubcomp,
                packet_id,
                reason: 0,
            });
        }
    }

    pub(super) fn received(&mut self, packet: InboundPacket) {
        self.orders += 1;
        self.step(Input::Packet {
            connection: self.connection,
            ingress_order: self.orders,
            packet,
        });
    }

    /// The publisher answers the first PUBREC that waits for it.
    pub(super) fn release(&mut self) {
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
    pub(super) fn end_first(&mut self) {
        self.acknowledge();
        self.commit();
        self.complete();
        self.commit();
    }

    /// The store does all that it is asked, but the reads, and the owner knows
    /// it.
    pub(super) fn commit(&mut self) {
        while !self.commands.is_empty() || !self.answers.is_empty() {
            self.store();
            self.answer();
        }
    }

    /// The store does what it is asked but the last `left` commands, and the
    /// owner knows it.
    pub(super) fn stored(&mut self, left: usize) {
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
    pub(super) fn settle(&mut self) {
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

    /// The client reads no more. Its connection ends later (`Self::come_back`).
    pub(super) fn leave(&mut self) {
        self.log.push(("leave", self.sent.len()));
        self.left = true;
        self.owner.connection_leaves(self.connection);
        self.work();
    }

    /// The client comes back on another connection: what it did not answer is
    /// sent again.
    pub(super) fn come_back(&mut self) {
        self.log.push(("come back", self.sent.len()));
        self.left = false;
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
    pub(super) fn need(&mut self, bytes: u64) -> u64 {
        let taken = self.owner.pubsub.taken_bytes();
        let limit = core::mem::replace(&mut self.owner.pubsub.outgoing_limit, taken);
        let freed = self.owner.evict_unsendable_payloads(bytes);
        self.owner.pubsub.outgoing_limit = limit;
        self.log.push(("give back", freed as usize));
        freed
    }

    /// Nothing of what happened stays: the messages go the direct way. The
    /// first one of a connection that has read nothing is stored, and read.
    pub(super) fn is_direct_again(&mut self) {
        if !self.publish() {
            self.settle();
            assert!(self.publish(), "the direct way again");
        }
    }

    /// How many messages are claimed and still go to the client: those whose
    /// end, or whose PUBREL, is with the store have been.
    fn claimed(&self) -> usize {
        let rows = self.owner.pubsub.deliveries.to_vec();
        (rows.iter())
            .filter(|row| row.claim.is_some() && !deliveries::Deliveries::is_busy_delivery(row))
            .count()
    }

    /// How many messages memory keeps behind a gap.
    pub(super) fn behind(&self) -> usize {
        let deliveries = &self.owner.pubsub.deliveries;
        (0..deliveries.capacity())
            .filter_map(|slot| deliveries.get(slot))
            .filter(|row| row.is_behind())
            .count()
    }

    /// All that was published has arrived, in order, and nothing is left of it.
    pub(super) fn all_arrived(&self) {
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
    let ended = world.rows[0].delivery;
    world.end_first();
    assert_eq!(world.rows.len(), 3);
    assert!(!world.publish(), "claimed before the page");
    world.page();
    let deliveries = &world.owner.pubsub.deliveries;
    assert_eq!(deliveries.slot_of(ended), None, "it is there again");
    assert_eq!(deliveries.len(), 4, "the new one is kept, not stored yet");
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

/// The store ends a message whose time is over while the page that shows it is
/// under way, and memory does not have it yet: the page leaves it out.
#[test]
fn a_message_that_expires_during_its_read_is_not_brought_back() {
    let mut world = World::new(Qos::AtLeastOnce, 8);
    world.publish_unclaimed();
    world.publish_unclaimed();
    world.commit();
    world.read();
    assert_eq!(world.shown, 2);
    let expired = crate::contract::message_expiry::ExpiredDelivery {
        payload_len: 0,
        qos: world.qos,
        delivery: world.rows.remove(0).delivery,
        target: TARGET,
    };
    world.refused.insert(1);
    world.step(Input::MessagesExpired {
        deliveries: BoundedVec::from_slice(&[expired], 1).unwrap(),
    });
    world.page();
    assert_eq!(world.owner.pubsub.deliveries.len(), 1, "it is there again");
    world.settle();
    world.all_arrived();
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

/// A client that ends a message during each read: the page counts all the same,
/// without that message. The first two pages hold what the client was sent: the
/// read begins at a place below that of the store.
#[test]
fn a_client_that_never_pauses_gets_what_is_read_for_it() {
    const WINDOW: u16 = 16;
    let mut world = behind_a_full_window(Qos::AtLeastOnce, WINDOW);
    let sent = world.sent.len();
    world.end_first();
    assert_eq!(world.reads.len(), 1);
    for _ in 0..3 {
        world.read();
        world.end_first();
        world.page();
    }
    assert!(world.sent.len() > sent, "the pages bring what comes next");
    world.settle();
    world.all_arrived();
}

/// The client comes back before the answers to its claims, and more are made
/// behind them, up to what a client may have claimed. The window goes to the
/// messages in their order.
fn former_claims_go_first(qos: Qos) {
    const WINDOW: u16 = 4;
    let claimed = |world: &mut World| {
        while let Some(read) = world.reads.front() {
            // The page passes the answers, which are all still to come.
            assert!(read.behind >= world.done);
            world.read();
            world.early_page();
        }
        while !world.commands.is_empty() {
            world.store();
        }
        world.rows.iter().filter(|row| row.claim.is_some()).count()
    };
    for all_claimed in [false, true] {
        let mut world = World::new(qos, WINDOW);
        world.turns = false;
        for _ in 0..40 {
            world.publish_unclaimed();
        }
        world.stored(0);
        world.turns = true;
        world.work();
        if all_claimed {
            assert_eq!(claimed(&mut world), 8, "a page: the window is full");
        } else {
            world.read();
            world.page();
            assert_eq!(world.commands.len(), 8, "those of a page");
        }
        world.come_back();
        assert_eq!(claimed(&mut world), 12, "the window, and 8 beside it");
        assert!(world.sent.is_empty());
        world.settle();
        world.all_arrived();
    }
}

#[test]
fn the_qos1_claims_of_the_former_connection_go_first() {
    former_claims_go_first(Qos::AtLeastOnce);
}

#[test]
fn the_qos2_claims_of_the_former_connection_go_first() {
    former_claims_go_first(Qos::ExactlyOnce);
}

/// All that can happen, in any order: `nothing_waits_before` looks at the order
/// in the store, `take` at that of the client. Returns how many times messages
/// gave their content back, how many pages came after an end, and how many steps
/// saw messages kept behind a gap. At each step no more are claimed than the
/// window of the client and as many again, 8 at least; at QoS 2, one window more,
/// those that wait for its PUBCOMP on a new connection. Some messages expire; the
/// fourth count is that of the times when one did with others behind a gap. Some
/// are Wills; the last count is that of those kept behind a gap.
fn whatever_happens(seeds: core::ops::RangeInclusive<u64>) -> [usize; 5] {
    let mut seen = [0; 5];
    for seed in seeds {
        let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let mut random = move |below: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % below
        };
        let qos = [Qos::AtLeastOnce, Qos::ExactlyOnce][random(2) as usize];
        let window = [1, 2, 4, 16][random(4) as usize];
        let mut world = World::new(qos, window);
        world.log.push(("seed", seed as usize));
        let window = usize::from(window);
        let most = match qos {
            Qos::ExactlyOnce => 2 * window + window.max(8),
            _ => window + window.max(8),
        };
        // What was sent is sent again whatever its age: in runs of their own.
        let [comes_back, expires] = [0, 1].map(|case| seed % 3 == case);
        if expires {
            world.wait(10);
        }
        for _ in 0..300 {
            world.turns = random(8) > 0;
            world.checked = random(8) == 0;
            match random(100) {
                0..20 if world.under_way() < 32 => {
                    world.interval = (expires && random(2) == 0).then(|| 1 + random(3) as u32);
                    if random(16) == 0 {
                        world.refused.insert(world.published.len() as u16 + 1);
                    }
                    let behind = world.behind();
                    if random(8) == 0 && world.will().is_some() {
                        seen[4] += usize::from(world.behind() > behind);
                    } else if random(12) == 0 {
                        world.publish_unclaimed();
                    } else {
                        world.publish();
                    }
                }
                40..42 | 99 if expires => {
                    let behind = world.behind();
                    world.wait(random(3));
                    seen[3] += usize::from(world.behind() < behind);
                    if random(2) == 0 {
                        world.sweep();
                    }
                }
                20..42 => world.store(),
                42..62 => world.answer(),
                62..70 => world.read(),
                70..78 => {
                    let ended = world.owner.pubsub.connections.as_slice().iter();
                    seen[1] += ended
                        .filter_map(|c| world.owner.pubsub.connections.loading_of(c.generation))
                        .filter(|read| !read.ended.is_empty() && !world.pages.is_empty())
                        .count();
                    world.page();
                }
                78..84 => {
                    for _ in 0..=random(4) {
                        world.write();
                    }
                }
                84 if comes_back => {
                    // Often one that has all that was sent to it.
                    if random(2) == 0 && !world.left {
                        world.settle();
                    }
                    world.leave();
                }
                84..86 => world.release(),
                86..93 => world.acknowledge(),
                93..96 => world.complete(),
                96..98 => seen[0] += usize::from(world.need(1 + random(200)) > 0),
                98 => world.doubt(),
                99 if comes_back => world.come_back(),
                _ => {}
            }
            seen[2] += usize::from(world.behind() > 0);
            assert!(world.claimed() <= most, "{} claimed", world.claimed());
        }
        world.interval = None;
        if comes_back {
            world.come_back();
        }
        world.settle();
        world.sweep();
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
    assert!(
        seen[..3].iter().all(|&times| times > 20) && seen[3] > 5 && seen[4] > 20,
        "{seen:?}"
    );
}

#[test]
#[ignore = "a long campaign"]
fn the_messages_of_a_client_keep_their_order_in_a_long_campaign() {
    whatever_happens(61..=3_000);
}
