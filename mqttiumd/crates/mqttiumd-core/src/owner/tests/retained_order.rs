//! The retained messages published at QoS 0 as one ordered list
//! (`RetainedList`), in front of a store that executes the commands in the
//! order they were submitted. The rules and the faults are those of the
//! model `models/retained-order`.
use super::*;
use crate::contract::command::{
    ClaimDelivery, ConsumeDelivery, DeliveryCause, UpdateSubscriptions,
};
use crate::contract::message_expiry::{MessageExpiry, MessageTime, NANOS_PER_SECOND};
use crate::contract::pubsub::{Qos0DropReason, WorkCursor, WorkItem};
use crate::contract::replay_page::ReplayPage;
use crate::contract::session::{SessionCancellations, SessionChange, SessionEndReason};
use crate::contract::wide::MIN_WIDE_TARGETS;
use crate::contract::will::{WillIntent, WillSpec, WillState};
use crate::owner::shard::InlineClaimOracle;
use std::collections::VecDeque;

const TOPIC: &[u8] = b"p1/example";

/// A SUBSCRIBE whose retained messages come in pages.
struct Replay {
    session: SessionId,
    filter: SharedBytes,
    /// The commit of the SUBSCRIBE.
    cutoff: u64,
    /// The last topic served.
    after: Vec<u8>,
}

/// The delivery shards of sessions 2 and 3, and the connections that each was
/// told of. They grant a claim to whoever they know.
#[derive(Default)]
struct Shards {
    known: Vec<ConnectionKey>,
    /// The messages at QoS 0 given for a connection that its shard does not
    /// know, and the receivers that had none.
    lost: usize,
    absent: usize,
    /// The sessions whose lease was taken back, although a claim is still
    /// granted to them here.
    taken_back: Vec<SessionId>,
}

impl InlineClaimOracle for Shards {
    fn try_reserve(
        &mut self,
        session: SessionId,
        _: Qos,
        _: u64,
        _: bool,
    ) -> Option<(ConnectionGeneration, OutboundPacketId)> {
        let to = self.known.iter().find(|known| known.session == session)?;
        Some((to.generation, OutboundPacketId::new(1)?))
    }
    fn mark_ineligible(&mut self, session: SessionId) {
        self.taken_back.push(session);
    }
    fn rollback(&mut self, _: SessionId, _: OutboundPacketId) {}
    fn hold_qos0(&mut self, _: SessionId, _: bool, _: bool) {}
}

/// An owner, and the store its commands go to.
struct Flow {
    world: World,
    shards: Shards,
    /// The commands submitted and not executed, the oldest first.
    lane: VecDeque<(EffectId, Command)>,
    /// The answer to each command executed.
    executed: BTreeMap<OperationId, StoreOutcome>,
    /// The deadline that each command, or its owner, waits for.
    deadlines: BTreeMap<OperationId, DeadlineToken>,
    resolving: Option<(EffectId, OperationId)>,
    fenced: Vec<OperationId>,
    /// The deadlines that wait for an answer of the store, by operation: the
    /// runtime tries them again after each step.
    aside: Vec<OperationId>,
    /// The route revision of the store.
    routes: Revision,
    /// The commits of the store.
    commits: u64,
    /// The retained values of the store, and the commit of each.
    stored: BTreeMap<Vec<u8>, Vec<u8>>,
    stored_at: BTreeMap<Vec<u8>, u64>,
    /// The rows of the store that no connection has claimed, in the order in
    /// which a session reads them.
    rows: Vec<WorkItem>,
    /// Whether the store serves the retained messages of a SUBSCRIBE in
    /// pages, and the replays under way.
    in_pages: bool,
    replays: Vec<Replay>,
    /// The messages sent: connection, value and RETAIN.
    frames: Vec<(u64, Vec<u8>, bool)>,
    /// Where those of each SUBSCRIBE begin and end in `frames`, and whether
    /// the lane of its client was closed.
    asked: Vec<(usize, usize, bool)>,
    /// The records of a loss without a target, and the receivers they count.
    dropped: usize,
    missed: u32,
    /// The target and the reason of each record.
    lost: Vec<(Option<SessionId>, Qos0DropReason)>,
    /// The transport writes nothing, and what is sent holds its place until
    /// `writes_again`. A delivery shard loses what it is given.
    stuck: bool,
    unwritten: Vec<(EffectId, ConnectionKey)>,
    /// The reading of the Wills that was asked for.
    wills: Option<EffectId>,
    /// The connection that publishes.
    from: u64,
    /// The lifetime of what is published.
    expiry: Option<MessageExpiry>,
    order: u64,
    packets: u16,
}

impl Flow {
    /// The producer on `CONN`; sessions 2 and 3, subscribed to `TOPIC`, on
    /// 11 and 12.
    fn new() -> Self {
        Self::of(burst_world())
    }

    fn of(mut world: World) -> Self {
        world.owner.lifecycle_enabled = true;
        Self {
            routes: world.owner.route_revision.expect("a revision"),
            aside: Vec::new(),
            world,
            shards: Shards::default(),
            lane: VecDeque::new(),
            executed: BTreeMap::new(),
            deadlines: BTreeMap::new(),
            resolving: None,
            fenced: Vec::new(),
            commits: 0,
            stored: BTreeMap::new(),
            stored_at: BTreeMap::new(),
            rows: Vec::new(),
            in_pages: false,
            replays: Vec::new(),
            frames: Vec::new(),
            asked: Vec::new(),
            dropped: 0,
            missed: 0,
            lost: Vec::new(),
            stuck: false,
            unwritten: Vec::new(),
            wills: None,
            from: CONN,
            expiry: None,
            order: 0,
            packets: 0,
        }
    }

    fn in_pages() -> Self {
        let mut flow = Self::new();
        flow.in_pages = true;
        flow.applied(Input::MessageClock {
            now: MessageTime { logical: 1 },
        });
        flow
    }

    /// The deliveries are those of shards.
    fn with_shards() -> Self {
        Self::with_shards_of(burst_world())
    }

    fn with_shards_of(world: World) -> Self {
        let mut flow = Self::of(world);
        flow.world.owner.enable_delegated_deliveries();
        for (session, connection) in [(2, 11), (3, 12)] {
            flow.attach(session, connection);
        }
        flow
    }

    /// The shard of `session` is told of `connection`.
    fn attach(&mut self, session: u64, connection: u64) {
        let connection = ConnectionKey {
            session: SessionId::new(session),
            generation: ConnectionGeneration::new(connection),
        };
        self.world.owner.shard_attached(connection);
        self.shards.known.push(connection);
    }

    /// Its shard is told that `connection` has ended, before the owner is.
    fn detach(&mut self, connection: u64) {
        let ended = ConnectionGeneration::new(connection);
        self.shards.known.retain(|known| known.generation != ended);
    }

    fn step(&mut self, input: Input) -> StepOutcome {
        let grant = TurnGrant {
            work_limit: WorkUnits::new(1 << 16),
        };
        let owner = &mut self.world.owner;
        let outcome = if owner.delegated_deliveries {
            owner.step_with_oracle(input, grant, &mut self.shards)
        } else {
            owner.step_checked(input, grant)
        };
        if let Some(batch) = self.world.owner.take_last_delegated_qos0()
            && !self.stuck
        {
            let value = batch.message.payload.as_slice();
            for to in batch.targets {
                match to.connection {
                    None => self.shards.absent += 1,
                    Some(key) if self.shards.known.contains(&key) => {
                        let connection = key.generation.get();
                        self.frames.push((connection, value.to_vec(), to.retain));
                    }
                    Some(_) => self.shards.lost += 1,
                }
            }
        }
        outcome
    }

    fn applied(&mut self, input: Input) {
        let Some(input) = self.world.ends(input) else {
            return;
        };
        let outcome = self.step(input);
        assert!(
            matches!(outcome, StepOutcome::Applied { .. }),
            "{outcome:?}"
        );
    }

    /// Steps `input`, which concerns the command `about`, and takes what it
    /// sent. `false`: it waits.
    fn offer(&mut self, input: Input, about: Option<OperationId>) -> bool {
        match self.step(input) {
            StepOutcome::Applied { .. } => {}
            StepOutcome::NeedCapacity { need, .. } => {
                assert_ne!(need.resource, Resource::Work);
                return false;
            }
            other => panic!("{other:?}"),
        }
        self.take(about);
        true
    }

    /// Takes what the core sent, and what follows from it.
    fn take(&mut self, mut about: Option<OperationId>) {
        loop {
            let effects = self.world.drain();
            if effects.is_empty() {
                return;
            }
            for (id, effect) in effects {
                match effect {
                    Effect::Persist { command } => {
                        about = Some(command.recipe.operation());
                        self.lane.push_back((id, command));
                    }
                    Effect::ArmDeadline { token, .. } => {
                        self.deadlines.insert(about.expect("a command"), token);
                    }
                    Effect::ResolveAndFence { operation } => {
                        self.resolving = Some((id, operation));
                    }
                    Effect::LoadWills { .. } => self.wills = Some(id),
                    Effect::Continue { continuation } => self.applied(Input::Continue {
                        continuation,
                        budget: WorkUnits::new(65536),
                    }),
                    Effect::LoadWork {
                        session,
                        limit,
                        after,
                        ..
                    } => {
                        let page = self.work_page(id, session, limit as usize, after);
                        self.applied(page);
                    }
                    Effect::EmitPublish {
                        connection,
                        payload,
                        retain,
                        ..
                    }
                    | Effect::EmitQos0 {
                        connection,
                        payload,
                        retain,
                        ..
                    } => {
                        let to = connection.generation.get();
                        self.frames.push((to, payload.as_slice().to_vec(), retain));
                        if self.stuck {
                            self.unwritten.push((id, connection));
                        } else {
                            self.applied(frame_written(id, connection));
                        }
                    }
                    Effect::EmitFrame { connection, .. } => {
                        self.applied(frame_written(id, connection));
                    }
                    Effect::Qos0Dropped {
                        target,
                        receivers,
                        reason,
                        ..
                    } => {
                        self.lost.push((target, reason));
                        if target.is_none() {
                            self.dropped += 1;
                            self.missed += receivers;
                        }
                    }
                    _ => {}
                }
            }
        }
    }

    /// The rows of `session` behind `after`: while a replay lasts, no row
    /// stored after its SUBSCRIBE is shown.
    fn work_page(
        &self,
        effect: EffectId,
        session: SessionId,
        limit: usize,
        after: Option<WorkCursor>,
    ) -> Input {
        let replays = self.replays.iter().filter(|r| r.session == session);
        let frontier = replays.map(|r| Revision::new(r.cutoff)).min();
        let mut rows = self.rows.iter().filter(|row| {
            row.target == session
                && Some(row.cursor()) > after
                && frontier.is_none_or(|frontier| row.order_rev <= frontier)
        });
        let page: Vec<_> = rows.by_ref().take(limit).cloned().collect();
        let more = rows.next().is_some();
        Input::WorkPage {
            effect,
            session,
            next: page.last().filter(|_| more).map(WorkItem::cursor),
            items: BoundedVec::from_slice(&page, limit).unwrap(),
            left_out: 0,
            frontier,
            read_rev: Revision::new(self.commits),
        }
    }

    /// A retained PUBLISH of `value` on `topic`; empty, a clear.
    fn publish(&mut self, qos: Qos, topic: &[u8], value: &[u8]) -> bool {
        self.send(qos, true, topic, value)
    }

    fn send(&mut self, qos: Qos, retained: bool, topic: &[u8], value: &[u8]) -> bool {
        self.order += 1;
        self.packets += 1;
        let mut packet = qos0_packet(self.from, self.order, topic);
        let Input::Packet {
            packet:
                InboundPacket::Publish {
                    qos: at,
                    retain,
                    packet_id: id,
                    payload,
                    expiry,
                    ..
                },
            ..
        } = &mut packet
        else {
            unreachable!()
        };
        *expiry = self.expiry;
        *at = qos;
        *retain = retained;
        *id = (qos != Qos::AtMostOnce).then(|| packet_id(self.packets));
        *payload = bytes(value);
        self.offer(packet, None)
    }

    /// The Will of the producer, at QoS 0 without RETAIN: its command.
    fn will(&mut self, topic: &[u8], value: &[u8]) {
        self.will_with(Qos::AtMostOnce, false, topic, value);
    }

    fn will_with(&mut self, qos: Qos, retain: bool, topic: &[u8], value: &[u8]) {
        assert!(self.offer(Input::DiscoverWills, None));
        let effect = self.wills.take().expect("a reading");
        let will = WillIntent {
            id: OperationId::new(
                StoreIncarnation::new(1),
                RunEpoch::new(1),
                LogicalOwnerId::new(4),
                OperationSeq::new(1),
            ),
            session: SessionId::new(1),
            client_id: bytes(b"p1-producer"),
            owner: None,
            spec: WillSpec {
                retain,
                qos,
                topic: bytes(topic),
                payload: bytes(value),
            },
            state: WillState::Pending,
        };
        let page = Input::WillPage {
            effect,
            items: BoundedVec::from_slice(&[will], 1).unwrap(),
            next: None,
        };
        assert!(self.offer(page, None));
    }

    fn zero(&mut self, value: &[u8]) -> OperationId {
        assert!(self.publish(Qos::AtMostOnce, TOPIC, value), "it waits");
        self.newest()
    }

    fn one(&mut self, value: &[u8]) -> OperationId {
        assert!(self.publish(Qos::AtLeastOnce, TOPIC, value), "it waits");
        self.newest()
    }

    /// The operation of the last command submitted.
    fn newest(&self) -> OperationId {
        self.lane.back().expect("a command").1.recipe.operation()
    }

    /// The store executes the oldest command.
    fn execute(&mut self) -> (EffectId, OperationId) {
        let (effect, command) = self.lane.pop_front().expect("a command");
        let named = match command.recipe.get() {
            Recipe::RetainedQos0(c) => Some(c.route_revision),
            Recipe::UpdateSubscriptions(c) => Some(c.route_revision),
            other => (other.replay_subscriptions())
                .map(|c| c.update.route_revision)
                .or_else(|| other.admission().map(|c| c.route_revision)),
        };
        assert!(
            named.is_none_or(|named| named == self.routes),
            "the store refuses a command of {named:?} at {:?}",
            self.routes
        );
        if let Recipe::ReplayPage(asked) = command.recipe.get()
            && !self.is_under_way(asked)
        {
            let operation = asked.operation;
            let refused = StoreOutcome::RejectedCertain(RejectReason::PreconditionFailed);
            self.executed.insert(operation, refused);
            return (effect, operation);
        }
        self.commits += 1;
        self.write_rows(&command);
        let value = |payload: &Option<SharedBytes>| {
            payload.as_ref().expect("a payload").as_slice().to_vec()
        };
        let (written, facts) = match command.recipe.get().inner_publication() {
            Recipe::RetainedQos0(c) => (
                Some((c.topic.as_slice().to_vec(), value(&command.payload))),
                CommitFacts::RetainedQos0Stored {
                    publication: c.publication,
                },
            ),
            Recipe::RetainedPublication(c) => (
                Some((
                    c.admission.topic.as_slice().to_vec(),
                    value(&command.payload),
                )),
                CommitFacts::PublicationAdmitted {
                    publication: c.admission.publication,
                    exchange: c.admission.source.exchange,
                },
            ),
            Recipe::UpdateSubscriptions(c) => {
                let gone = |r: &Replay| {
                    let mut changes = c.changes.as_slice().iter();
                    r.session == c.session
                        && changes
                            .any(|change| change.granted.is_none() && change.topic == r.filter)
                };
                self.replays.retain(|replay| !gone(replay));
                (None, subscribed(c, None))
            }
            Recipe::ReplayPage(c) => (None, self.serve(c)),
            Recipe::SessionLifecycle(c) => {
                let crate::contract::session::SessionAction::Close { guard, .. } = c.action else {
                    panic!("{c:?}")
                };
                let change = SessionChange::Closed {
                    session: guard.session,
                    route_revision: self.routes.checked_next().expect("a revision"),
                    cancelled: SessionCancellations {
                        inbound: 0,
                        deliveries: 0,
                        routes: 1,
                    },
                };
                (None, CommitFacts::SessionLifecycle(change))
            }
            Recipe::ClaimDelivery(c) => (
                None,
                CommitFacts::DeliveryClaimed {
                    delivery: c.delivery,
                    target: c.target,
                    packet_id: c.packet_id,
                    claim: c.operation,
                },
            ),
            Recipe::ConsumeDelivery(c) => (
                None,
                CommitFacts::DeliveryConsumed {
                    delivery: c.delivery,
                    target: c.target,
                },
            ),
            Recipe::WillPublication(c) => (
                (c.live_retain.is_some())
                    .then(|| (c.topic.as_slice().to_vec(), value(&command.payload))),
                CommitFacts::WillPublished {
                    will: c.will,
                    publication: c.publication,
                },
            ),
            other => match (other.admission(), other.replay_subscriptions()) {
                (Some(c), _) => (
                    None,
                    CommitFacts::PublicationAdmitted {
                        publication: c.publication,
                        exchange: c.source.exchange,
                    },
                ),
                (_, Some(c)) => (None, self.subscribe(&c.update)),
                _ => panic!("{other:?}"),
            },
        };
        if let Some((topic, value)) = written {
            self.stored_at.insert(topic.clone(), self.commits);
            if value.is_empty() {
                self.stored.remove(&topic);
            } else {
                self.stored.insert(topic, value);
            }
        }
        if let CommitFacts::SubscriptionsChanged { route_revision, .. }
        | CommitFacts::SessionLifecycle(SessionChange::Closed { route_revision, .. }) = facts
        {
            self.routes = route_revision;
        }
        let operation = command.recipe.operation();
        self.executed
            .insert(operation, StoreOutcome::Committed(facts));
        (effect, operation)
    }

    /// The commit of a SUBSCRIBE: its retained messages leave at once or,
    /// `in_pages`, a replay of its filter starts.
    fn subscribe(&mut self, update: &UpdateSubscriptions) -> CommitFacts {
        let mut cutoff = None;
        for change in update.changes.as_slice() {
            if change.options.retain_handling() != 0 {
                continue;
            }
            let (session, filter) = (update.session, &change.topic);
            self.replays
                .retain(|r| (r.session, &r.filter) != (session, filter));
            let found = (self.stored.iter())
                .filter(|(topic, _)| crate::contract::topic::matches(filter.as_slice(), topic))
                .map(|(_, value)| value.clone());
            if !self.in_pages {
                let to = self.world.owner.connection_of(session);
                let to = to.expect("connected").get();
                let closed = self.world.owner.pubsub.qos0_holds.contains_key(&session);
                let begin = self.frames.len();
                self.frames.extend(found.map(|value| (to, value, true)));
                self.asked.push((begin, self.frames.len(), closed));
            } else if found.count() > 0 {
                cutoff = Some(Revision::new(self.commits));
                self.replays.push(Replay {
                    session,
                    filter: filter.clone(),
                    cutoff: self.commits,
                    after: Vec::new(),
                });
            }
        }
        subscribed(update, cutoff)
    }

    /// Whether the replay that `asked` goes on with is the first of its
    /// session: a SUBSCRIBE executed before the page may have replaced it.
    fn is_under_way(&self, asked: &ReplayPage) -> bool {
        let first = self.replays.iter().find(|r| r.session == asked.session);
        let asked = (&asked.filter, asked.expected_cutoff_rev.get());
        first.is_some_and(|replay| (&replay.filter, replay.cutoff) == asked)
    }

    /// The commit of a page: a copy, at the place of the SUBSCRIBE, of the
    /// next values that were stored before it.
    fn serve(&mut self, asked: &ReplayPage) -> CommitFacts {
        let mut replays = self.replays.iter();
        let first = replays.position(|r| r.session == asked.session);
        let first = first.expect("a replay under way");
        let replay = &mut self.replays[first];
        let found = self.stored.iter().filter(|(topic, _)| {
            **topic > replay.after
                && self.stored_at[*topic] <= replay.cutoff
                && crate::contract::topic::matches(replay.filter.as_slice(), topic)
        });
        let found: Vec<_> = found.take(usize::from(asked.limit)).collect();
        let reserved = asked.first_publication;
        for (index, (topic, value)) in (0..).zip(&found) {
            let sequence = PublicationSeq::new(reserved.sequence().get() + index);
            let publication = PublicationId::new(
                reserved.incarnation(),
                reserved.epoch(),
                reserved.owner(),
                sequence,
            );
            self.rows.push(WorkItem {
                order_rev: Revision::new(replay.cutoff),
                delivery: DeliveryId {
                    publication,
                    index: 0,
                },
                target: asked.session,
                target_revision: asked.session_revision,
                qos: Qos::AtMostOnce,
                cause: DeliveryCause::RetainedReplay,
                retain: true,
                expiry: None,
                properties: None,
                topic: bytes(topic),
                payload: bytes(value),
                claim: None,
            });
        }
        self.rows.sort_by_key(WorkItem::cursor);
        let served = u32::try_from(found.len()).expect("a page");
        let exhausted = served < u32::from(asked.limit);
        if let Some((topic, _)) = found.last() {
            replay.after.clone_from(topic);
        }
        if exhausted {
            self.replays.remove(first);
        }
        CommitFacts::ReplayPageServed {
            session: asked.session,
            served,
            replayed: 0,
            exhausted,
        }
    }

    /// The rows that `command` stores for its targets, but those it claims,
    /// and the one that it claims or consumes.
    fn write_rows(&mut self, command: &Command) {
        let recipe = command.recipe.get();
        let (topic, targets) = match recipe.inner_publication() {
            Recipe::ClaimDelivery(ClaimDelivery { delivery, .. })
            | Recipe::ConsumeDelivery(ConsumeDelivery { delivery, .. }) => {
                self.rows.retain(|row| row.delivery != *delivery);
                return;
            }
            Recipe::RetainedQos0(c) => (&c.topic, c.targets.as_slice()),
            Recipe::WillPublication(c) => (&c.topic, c.targets.as_slice()),
            Recipe::UpdateSubscriptions(_)
            | Recipe::ReplaySubscriptions(_)
            | Recipe::TimedReplaySubscriptions(_)
            | Recipe::ReplayPage(_)
            | Recipe::SessionLifecycle(_) => return,
            other => {
                let c = other.admission().unwrap_or_else(|| panic!("{other:?}"));
                (&c.topic, c.targets.as_slice())
            }
        };
        let claimed = claimed(recipe);
        for (index, target) in targets.iter().enumerate() {
            if claimed.contains(&target.session) {
                continue;
            }
            let retain =
                matches!(recipe, Recipe::RetainedQos0(c) if c.retain_targets.is_set(index));
            self.rows.push(WorkItem {
                order_rev: Revision::new(self.commits),
                delivery: target.delivery,
                target: target.session,
                target_revision: target.session_revision,
                qos: target.effective_qos,
                cause: target.cause,
                retain,
                expiry: None,
                properties: None,
                topic: topic.clone(),
                payload: command.payload.clone().expect("a payload"),
                claim: None,
            });
        }
    }

    /// Sessions 2 and 3 read their rows, as long as there are some.
    fn read(&mut self) {
        for session in [2, 3].map(SessionId::new) {
            for _ in 0..8 {
                if self.world.owner.has_ready_work(session) {
                    self.offer(Input::WorkAvailable { session }, None);
                }
            }
        }
    }

    fn writes_again(&mut self) {
        self.stuck = false;
        for (id, connection) in std::mem::take(&mut self.unwritten) {
            if let Some(written) = self.world.ends(frame_written(id, connection)) {
                self.offer(written, None);
            }
        }
        self.take(None);
    }

    /// How many messages were lost for want of room, that `session` may miss.
    fn short_of(&self, session: u64) -> usize {
        let to_it = |(target, reason): &&(Option<SessionId>, Qos0DropReason)| {
            target.is_none_or(|target| target.get() == session)
                && matches!(
                    reason,
                    Qos0DropReason::CapacityExceeded | Qos0DropReason::OutputSaturated
                )
        };
        self.lost.iter().filter(to_it).count()
    }

    /// The sessions read, and the store commits, until nothing is left.
    fn run(&mut self) {
        for _ in 0..64 {
            self.read();
            if !self.lane.is_empty() {
                self.commit();
            }
        }
        assert!(self.lane.is_empty());
    }

    /// The store refuses the oldest command for good.
    fn refuse(&mut self) {
        let (effect, command) = self.lane.pop_front().expect("a command");
        let refused = StoreOutcome::RejectedCertain(RejectReason::PreconditionFailed);
        self.answer((effect, command.recipe.operation()), refused);
    }

    fn answer(&mut self, (effect, operation): (EffectId, OperationId), outcome: StoreOutcome) {
        let input = Input::StoreResult {
            effect,
            operation,
            reply: StoreReply::Outcome(outcome),
        };
        assert!(self.offer(input, Some(operation)));
        for operation in core::mem::take(&mut self.aside) {
            self.deadline_of(operation);
        }
    }

    /// The oldest command, a retained message on `TOPIC`, is committed by a
    /// store without room for its copies nor, unless `kept`, for its value.
    fn commit_short(&mut self, kept: bool) {
        let rows = self.rows.len();
        let (effect, operation) = self.execute();
        self.rows.truncate(rows);
        if !kept {
            self.stored.remove(TOPIC);
        }
        let StoreOutcome::Committed(CommitFacts::RetainedQos0Stored { publication }) =
            self.executed[&operation]
        else {
            panic!("a retained QoS 0 command")
        };
        let short = StoreOutcome::Committed(CommitFacts::RetainedQos0Short {
            publication,
            value: kept,
        });
        self.executed.insert(operation, short);
        self.answer((effect, operation), short);
    }

    /// The oldest command is executed and answered.
    fn commit(&mut self) -> OperationId {
        let done = self.execute();
        self.answer(done, self.executed[&done.1]);
        done.1
    }

    /// The deadline that `operation` waits for ends.
    fn deadline_of(&mut self, operation: OperationId) {
        let token = self.deadlines[&operation];
        assert!(self.world.owner.deadline_is_live(token));
        if !self.offer(deadline(token), Some(operation)) {
            self.aside.push(operation);
        }
    }

    /// The deadline that `operation` waits for ends. If it was for an
    /// answer, the store says whether it executed the command: if not, it
    /// never will.
    fn fire(&mut self, operation: OperationId) {
        self.deadline_of(operation);
        let Some((effect, asked)) = self.resolving.take() else {
            return;
        };
        assert_eq!(asked, operation);
        self.lane
            .retain(|(_, command)| command.recipe.operation() != operation);
        let outcome = match self.executed.get(&operation) {
            Some(outcome) => *outcome,
            None => {
                self.fenced.push(operation);
                StoreOutcome::RejectedCertain(RejectReason::Fenced)
            }
        };
        self.answer((effect, operation), outcome);
    }

    /// The operations whose deadline has not ended.
    fn waiting(&self) -> Vec<OperationId> {
        let live = |token| self.world.owner.deadline_is_live(token);
        (self.deadlines.iter())
            .filter(|(operation, _)| !self.aside.contains(operation))
            .filter_map(|(operation, token)| live(*token).then_some(*operation))
            .collect()
    }

    /// No more messages nor faults: what is in flight ends.
    fn settle(&mut self) {
        for _ in 0..100 {
            while !self.lane.is_empty() {
                self.commit();
            }
            for operation in self.waiting() {
                if self.waiting().contains(&operation) {
                    self.fire(operation);
                }
            }
            if self.in_pages {
                self.read();
            }
        }
    }

    fn value(&self) -> Option<&[u8]> {
        self.stored.get(TOPIC).map(Vec::as_slice)
    }

    fn in_flight(&self) -> usize {
        self.world.owner.pubsub.retained.flights().count()
    }
}

/// The sessions that `recipe` gives its message without a reading.
fn claimed(recipe: &Recipe) -> Vec<SessionId> {
    let targets = match recipe.inner_publication() {
        Recipe::WillPublication(c) => c.targets.as_slice(),
        other => other.admission().map_or(&[][..], |c| c.targets.as_slice()),
    };
    (recipe.claims().iter())
        .map(|claim| targets[usize::from(claim.target_index)].session)
        .collect()
}

fn subscribed(update: &UpdateSubscriptions, cutoff_rev: Option<Revision>) -> CommitFacts {
    CommitFacts::SubscriptionsChanged {
        session: update.session,
        route_revision: update.route_revision.checked_next().expect("a revision"),
        replayed: 0,
        replayed_qos0: 0,
        cutoff_rev,
    }
}

/// A retained message waits for no other: 256 of them are submitted
/// without one answer. The next waits for a place, and an answer gives one.
#[test]
fn retained_messages_enter_without_waiting_for_each_other() {
    let mut flow = Flow::new();
    for value in 0..=255u8 {
        flow.zero(&[value]);
    }
    assert_eq!((flow.lane.len(), flow.in_flight()), (256, 256));
    assert!(!flow.publish(Qos::AtMostOnce, TOPIC, b"more"));
    flow.commit();
    flow.zero(b"more");
    while !flow.lane.is_empty() {
        flow.commit();
    }
    assert_eq!(flow.value(), Some(&b"more"[..]));
    assert_eq!(flow.in_flight(), 0);
    // Each connected subscriber had them all, in order, once.
    for to in [11, 12] {
        let had = flow.frames.iter().filter(|frame| frame.0 == to);
        let had: Vec<_> = had.map(|(_, value, _)| value.clone()).collect();
        let mut sent: Vec<_> = (0..=255u8).map(|value| vec![value]).collect();
        sent.push(b"more".to_vec());
        assert_eq!(had, sent);
    }
}

/// Fewer are with the store where the adapter submits fewer. A fenced one is
/// not with it, and takes no place there.
#[test]
fn the_retained_messages_with_the_store_have_their_own_bound() {
    let mut flow = Flow::new();
    flow.world.owner.set_retained_in_flight(2, 1 << 20);
    let first = flow.zero(b"1");
    flow.zero(b"2");
    assert!(!flow.publish(Qos::AtMostOnce, TOPIC, b"3"));
    let (effect, _) = flow.lane.pop_front().expect("a command");
    flow.answer((effect, first), StoreOutcome::PendingOrUnknown);
    flow.fire(first);
    flow.zero(b"3");
    assert!(!flow.publish(Qos::AtMostOnce, TOPIC, b"4"));
}

/// Of the messages, at every QoS, only so many are with the store: the next one
/// waits for the answer to one of them. What ends work goes meanwhile, and gives
/// no place to a message.
#[test]
fn the_messages_leave_room_at_the_store_for_what_ends_work() {
    let mut flow = Flow::new();
    flow.world.owner.set_messages_in_flight(2);
    assert!(flow.send(Qos::ExactlyOnce, false, TOPIC, b"1"));
    flow.run();
    let waits = |flow: &mut Flow| {
        for (qos, retained) in [
            (Qos::AtMostOnce, true),
            (Qos::AtLeastOnce, false),
            (Qos::ExactlyOnce, true),
        ] {
            assert!(!flow.send(qos, retained, TOPIC, b"more"), "{qos:?}");
        }
    };
    assert!(flow.send(Qos::AtLeastOnce, false, TOPIC, b"2"));
    flow.zero(b"3");
    waits(&mut flow);
    assert!(flow.send(Qos::AtMostOnce, false, TOPIC, b"no store"));
    let puback = |connection| Input::Packet {
        connection: ConnectionGeneration::new(connection),
        ingress_order: 1,
        packet: InboundPacket::Puback {
            packet_id: OutboundPacketId::new(1).unwrap(),
            reason: 0,
        },
    };
    for end in [pubrel(1), puback(11), puback(12)] {
        let before = flow.lane.len();
        assert!(flow.offer(end, None));
        assert_eq!(flow.lane.len(), before + 1);
    }
    waits(&mut flow);
    for (qos, retained) in [(Qos::AtMostOnce, true), (Qos::AtLeastOnce, false)] {
        flow.commit();
        assert!(flow.send(qos, retained, TOPIC, b"more"), "{qos:?}");
        waits(&mut flow);
    }
    // One that waits for its second issue keeps its place.
    let mut flow = Flow::new();
    flow.world.owner.set_messages_in_flight(1);
    let first = flow.zero(b"1");
    let (effect, _) = flow.lane.pop_front().expect("a command");
    flow.answer((effect, first), StoreOutcome::PendingOrUnknown);
    waits(&mut flow);
    flow.fire(first);
    assert_eq!(flow.fenced, [first]);
    waits(&mut flow);
    flow.fire(first);
    waits(&mut flow);
    flow.commit();
    flow.zero(b"2");
}

/// What they carry, their topic of 10 bytes included, is within a limit of its
/// own: it holds no other publication back. A message longer than the limit
/// enters beside half of it.
#[test]
fn what_the_retained_messages_in_flight_carry_is_bounded() {
    let mut flow = Flow::new();
    flow.world.owner.set_retained_in_flight(256, 40);
    let offered =
        |flow: &mut Flow, length| flow.publish(Qos::AtMostOnce, TOPIC, &[b'x'; 64][..length]);
    assert!(offered(&mut flow, 11));
    assert!(!offered(&mut flow, 10));
    assert!(offered(&mut flow, 9));
    assert!(!offered(&mut flow, 0));
    assert!(flow.send(Qos::AtLeastOnce, false, TOPIC, b"another"));
    flow.commit();
    assert!(offered(&mut flow, 64));
    flow.commit();
    assert!(!offered(&mut flow, 0));
    flow.commit();
    flow.commit();
    assert!(offered(&mut flow, 0));
}

/// A command whose outcome is unknown, or that is fenced and waits for its
/// second issue, holds nobody: a retained message on another topic or on its
/// own, at any QoS, and a SUBSCRIBE go on to their commit. A newer value of its
/// topic ends it.
#[test]
fn a_command_without_a_certain_answer_holds_nobody() {
    for fenced in [false, true] {
        let mut flow = Flow::new();
        let first = flow.zero(b"1");
        let (effect, _) = flow.lane.pop_front().expect("a command");
        flow.answer((effect, first), StoreOutcome::PendingOrUnknown);
        if fenced {
            flow.fire(first);
        }
        let entered = [
            flow.publish(Qos::AtMostOnce, b"p1/a", b"v"),
            flow.publish(Qos::AtLeastOnce, b"p1/b", b"v"),
            flow.publish(Qos::AtMostOnce, TOPIC, b"2"),
            flow.offer(subscribe(12, 9, b"p1/c"), None),
        ];
        assert_eq!(entered, [true; 4], "fenced {fenced}");
        while !flow.lane.is_empty() {
            flow.commit();
        }
        assert_eq!(flow.in_flight(), 1, "fenced {fenced}");
        flow.fire(first);
        assert!(flow.lane.is_empty(), "issued again, fenced {fenced}");
        assert_eq!((flow.in_flight(), flow.dropped), (0, 1), "fenced {fenced}");
        assert_eq!(flow.value(), Some(&b"2"[..]), "fenced {fenced}");
    }
}

/// A command that is fenced behind a newer value of its topic is not issued
/// again: the value does not come back, over another or over a clear,
/// whatever the QoS of the newer one and the order of the answers.
#[test]
fn a_fenced_value_never_comes_back_over_a_newer_one() {
    for qos in [Qos::AtMostOnce, Qos::AtLeastOnce] {
        for newer in [&b"new"[..], b""] {
            for known_first in [false, true] {
                let mut flow = Flow::new();
                flow.zero(b"first");
                flow.commit();
                let old = flow.zero(b"old");
                assert!(flow.publish(qos, TOPIC, newer));
                // The store never executes the old one.
                let effect = flow.lane.pop_front().expect("a command").0;
                flow.answer((effect, old), StoreOutcome::PendingOrUnknown);
                if known_first {
                    flow.commit();
                    flow.fire(old);
                } else {
                    flow.fire(old);
                    flow.commit();
                    flow.fire(old);
                }
                let case = (qos, newer, known_first);
                assert!(flow.lane.is_empty(), "issued again: {case:?}");
                assert_eq!((flow.in_flight(), flow.dropped), (0, 1), "{case:?}");
                let kept = (!newer.is_empty()).then_some(newer);
                assert_eq!(flow.value(), kept, "{case:?}");
                flow.zero(b"next");
            }
        }
    }
}

/// The store has no room for one of the messages of a topic: it keeps the
/// value alone, or none any more. That is a commit like another: an older
/// message that a fence kept does not come back over it, the next one goes
/// on, and a SUBSCRIBE behind them reads what the store holds.
#[test]
fn a_message_without_room_is_committed_in_its_place() {
    for case in 0..8u8 {
        let [kept, fenced, followed] = [1, 2, 4].map(|bit| case & bit != 0);
        let case = format!("value {kept}, older fenced {fenced}, followed {followed}");
        let mut flow = Flow::new();
        close_wide(&mut flow.world, 11);
        let _ = flow.world.drain();
        flow.zero(b"former");
        flow.commit();
        let old = flow.zero(b"old");
        flow.zero(b"short");
        if followed {
            flow.zero(b"last");
        }
        assert!(flow.offer(subscribe(12, 9, TOPIC), None), "{case}");
        if fenced {
            let _ = flow.lane.pop_front();
            flow.fire(old);
        } else {
            flow.commit();
        }
        flow.commit_short(kept);
        while !flow.lane.is_empty() {
            flow.commit();
        }
        if fenced {
            flow.fire(old);
        }
        assert!(flow.lane.is_empty(), "issued again: {case}");
        let dropped = 1 + usize::from(fenced);
        assert_eq!((flow.in_flight(), flow.dropped), (0, dropped), "{case}");
        let value = match (followed, kept) {
            (true, _) => Some(&b"last"[..]),
            (false, true) => Some(&b"short"[..]),
            (false, false) => None,
        };
        assert_eq!(flow.value(), value, "{case}");
        let asked: Vec<_> = (flow.frames.iter())
            .filter(|frame| frame.0 == 12 && frame.2)
            .map(|frame| frame.1.as_slice())
            .collect();
        assert_eq!(asked, Vec::from_iter(value), "{case}");

        // The absent session gets the copies that were stored, and its lane
        // is open again.
        assert!(flow.offer(connect(13, b"p1-b"), None));
        assert!(flow.offer(product_settings(13, 8), None));
        while !flow.rows.is_empty() || !flow.lane.is_empty() {
            flow.read();
            flow.commit();
        }
        flow.read();
        flow.zero(b"next");
        let copies = [
            Some(&b"former"[..]),
            (!fenced).then_some(&b"old"[..]),
            followed.then_some(&b"last"[..]),
            Some(&b"next"[..]),
        ];
        let copies: Vec<_> = copies.into_iter().flatten().collect();
        let had = flow.frames.iter().filter(|frame| frame.0 == 13);
        let had: Vec<_> = had.map(|frame| frame.1.as_slice()).collect();
        assert_eq!(had, copies, "{case}");
    }
}

/// The second issue waits until every command submitted behind on its topic
/// has its answer: one of them may be the newer value, at QoS 0 or above.
/// Fenced too, those at QoS 0 go again in the order they came.
#[test]
fn a_second_issue_waits_for_the_other_answers_and_keeps_the_order() {
    let mut flow = Flow::new();
    let old = flow.zero(b"old");
    let new = flow.zero(b"new");
    flow.lane.clear();
    flow.fire(old);
    flow.fire(old);
    assert!(flow.lane.is_empty(), "issued again too early");
    // The newer one is fenced as well. Its delay ends first: it waits.
    flow.fire(new);
    flow.fire(new);
    assert!(flow.lane.is_empty(), "the second passed the first");
    flow.fire(old);
    flow.fire(new);
    let again: Vec<_> = flow.lane.iter().map(|(_, c)| c.payload.clone()).collect();
    assert_eq!(again, [Some(bytes(b"old")), Some(bytes(b"new"))]);
    flow.commit();
    flow.commit();
    assert_eq!(flow.value(), Some(&b"new"[..]));
    assert_eq!(flow.in_flight(), 0);

    let old = flow.zero(b"old");
    let (effect, _) = flow.lane.pop_front().expect("a command");
    let new = flow.one(b"new");
    flow.answer((effect, old), StoreOutcome::PendingOrUnknown);
    flow.fire(old);
    flow.fire(old);
    assert_eq!(flow.lane.len(), 1, "issued again too early");
    assert_eq!(flow.commit(), new);
    flow.fire(old);
    assert_eq!(flow.value(), Some(&b"new"[..]));
    assert_eq!(flow.in_flight(), 0);
}

/// What is in flight or fenced on another topic does not put a second issue
/// off: a constant flow would do it for ever.
#[test]
fn a_second_issue_does_not_wait_for_another_topic() {
    let mut flow = Flow::new();
    assert!(flow.publish(Qos::AtMostOnce, b"p1/other", b"other"));
    let other = flow.newest();
    let kept = flow.zero(b"kept");
    flow.lane.clear();
    flow.fire(other);
    flow.fire(kept);
    for turn in 0..3u8 {
        assert!(flow.publish(Qos::AtMostOnce, b"p1/flow", &[turn]));
        assert!(flow.publish(Qos::AtLeastOnce, b"p1/flow", &[turn]));
    }
    flow.fire(kept);
    assert_eq!(flow.lane.len(), 7, "it waits for another topic");
    while !flow.lane.is_empty() {
        flow.commit();
    }
    assert_eq!(flow.value(), Some(&b"kept"[..]));
    flow.fire(other);
    flow.commit();
    assert_eq!(flow.stored[&b"p1/other"[..]], b"other");
    assert_eq!((flow.in_flight(), flow.dropped), (0, 0));
}

/// A newer value of its topic is stored: a fenced message owes no copy any
/// more, and does not keep the lane of a client that comes back closed until
/// its delay ends.
#[test]
fn a_superseded_message_closes_no_lane() {
    let session = SessionId::new(2);
    let mut flow = Flow::new();
    close_wide(&mut flow.world, 11);
    let _ = flow.world.drain();
    let old = flow.zero(b"old");
    flow.lane.clear();
    flow.fire(old);
    flow.zero(b"new");
    assert!(flow.offer(connect(13, b"p1-b"), None));
    assert!(flow.offer(product_settings(13, 8), None));
    assert!(flow.world.owner.stored_qos0_open(session));
    flow.commit();
    assert!(!flow.world.owner.stored_qos0_open(session));
    flow.zero(b"last");
    flow.run();
    let had = flow.frames.iter().filter(|frame| frame.0 == 13);
    let had: Vec<_> = had.map(|frame| frame.1.as_slice()).collect();
    assert_eq!(had, [&b"new"[..], b"last"]);
    flow.fire(old);
    assert_eq!((flow.in_flight(), flow.dropped, flow.missed), (0, 1, 1));
}

/// A session comes back while two commands may still store it a copy. Its
/// lane opens once both are decided: a fence decides nothing, and a second
/// issue stores what the first one owed.
#[test]
fn a_lane_opens_once_every_command_that_owes_a_copy_is_decided() {
    let session = SessionId::new(2);
    let mut flow = Flow::new();
    close_wide(&mut flow.world, 11);
    let _ = flow.world.drain();
    let first = flow.zero(b"1");
    flow.zero(b"2");
    assert!(flow.offer(connect(13, b"p1-b"), None));
    assert!(flow.offer(product_settings(13, 8), None));
    flow.zero(b"3");
    let (effect, _) = flow.lane.pop_front().expect("a command");
    flow.answer((effect, first), StoreOutcome::PendingOrUnknown);
    flow.commit();
    flow.commit();
    flow.fire(first);
    assert_eq!(flow.in_flight(), 0, "outdated");
    assert!(!flow.world.owner.stored_qos0_open(session));

    // Alone on its topic, it is issued again.
    close_wide(&mut flow.world, 13);
    let _ = flow.world.drain();
    let only = flow.zero(b"4");
    flow.lane.clear();
    assert!(flow.offer(connect(14, b"p1-b"), None));
    assert!(flow.offer(product_settings(14, 8), None));
    flow.fire(only);
    assert!(flow.world.owner.stored_qos0_open(session), "a fence");
    flow.fire(only);
    assert!(flow.world.owner.stored_qos0_open(session), "a second issue");
    let Recipe::RetainedQos0(again) = flow.lane[0].1.recipe.get() else {
        panic!("a retained QoS 0 command")
    };
    assert_eq!(again.targets.as_slice()[0].session, session);
    flow.commit();
    assert!(!flow.world.owner.stored_qos0_open(session));
    // The live message of the first return ended with its connection.
    let had = |to| flow.frames.iter().any(|frame| frame.0 == to);
    assert!(
        !had(13) && !had(14),
        "a live message passed the stored ones"
    );
}

/// A message at QoS 1 goes to a session without a reading of the store only
/// if no command in flight may still store it a copy: it would pass the
/// copy. The session beside it, which is owed none, does not wait.
#[test]
fn a_claim_without_a_reading_is_refused_to_who_may_still_get_a_copy() {
    const FIRST: &[u8] = b"first";
    const KEPT: &[u8] = b"kept";
    const LIVE: &[u8] = b"live";
    let returns = |flow: &mut Flow| {
        assert!(flow.offer(connect(13, b"p1-b"), None));
        assert!(flow.offer(product_settings(13, 8), None));
        flow.read();
    };
    let live = |flow: &mut Flow| {
        assert!(flow.send(Qos::AtLeastOnce, false, TOPIC, LIVE));
        claimed(flow.lane.back().expect("a command").1.recipe.get())
    };
    let had = |flow: &Flow, to| -> Vec<Vec<u8>> {
        let had = flow.frames.iter().filter(|frame| frame.0 == to);
        had.map(|frame| frame.1.clone()).collect()
    };
    for fenced in [false, true] {
        let mut flow = Flow::new();
        flow.world.owner.enable_inline_claims();
        // Session 2 is away when the retained message comes. It is back, and
        // has read all that the store holds for it, before the commit.
        close_wide(&mut flow.world, 11);
        let _ = flow.world.drain();
        assert!(flow.send(Qos::AtLeastOnce, false, TOPIC, FIRST));
        flow.commit();
        flow.read();
        while !flow.lane.is_empty() {
            flow.commit();
        }
        let sent = flow.zero(KEPT);
        returns(&mut flow);
        if fenced {
            let _ = flow.lane.pop_front();
            flow.fire(sent);
        }
        assert_eq!(live(&mut flow), [SessionId::new(3)], "{fenced}");
        if fenced {
            flow.fire(sent);
        }
        while !flow.lane.is_empty() {
            flow.commit();
            flow.read();
        }
        assert_eq!(had(&flow, 12), [FIRST, KEPT, LIVE], "{fenced}");
        // The second issue of the fenced one is the newer message.
        let expected = if fenced {
            [FIRST, LIVE, KEPT]
        } else {
            [FIRST, KEPT, LIVE]
        };
        assert_eq!(had(&flow, 13), expected, "{fenced}");
        assert!(flow.rows.is_empty());
    }

    // Session 2 is there when it comes, and has it by its lane. It leaves
    // and is back before the answer: no copy is owed, and none comes.
    let mut flow = Flow::new();
    flow.world.owner.enable_inline_claims();
    let sent = flow.zero(KEPT);
    close_wide(&mut flow.world, 11);
    let _ = flow.world.drain();
    assert!(flow.send(Qos::AtLeastOnce, false, TOPIC, FIRST));
    let unsure = flow.execute();
    flow.answer(unsure, StoreOutcome::PendingOrUnknown);
    returns(&mut flow);
    while !flow.lane.is_empty() {
        flow.commit();
        flow.read();
    }
    assert_eq!(live(&mut flow), [2, 3].map(SessionId::new));
    flow.fire(sent);
    while !flow.lane.is_empty() {
        flow.commit();
        flow.read();
    }
    assert_eq!(had(&flow, 11), [KEPT]);
    assert_eq!(had(&flow, 12), [KEPT, FIRST, LIVE]);
    assert_eq!(had(&flow, 13), [FIRST, LIVE]);
}

/// With delivery shards, a message published while a session is away or comes
/// back is stored for it, or goes to its shard behind the attach of its
/// connection: once in either case, and never to a shard that does not know
/// the connection yet. The attach finds the copy of one at QoS 0 announced.
/// Without RETAIN such a message is stored for nobody, and its receiver is
/// absent. Beside the end of a connection, one at QoS 0 is lost with it, and
/// one at QoS 1 is stored.
#[test]
fn a_message_beside_a_return_is_stored_or_sent_and_never_both() {
    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    enum Message {
        Retained,
        SecondIssue,
        Will,
        Plain,
        AtQos1,
    }
    #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
    enum When {
        Ending,
        Away,
        Opened,
        Attached,
    }
    let session = SessionId::new(3);
    for message in [
        Message::Retained,
        Message::SecondIssue,
        Message::Will,
        Message::Plain,
        Message::AtQos1,
    ] {
        for when in [When::Ending, When::Away, When::Opened, When::Attached] {
            let mut flow = Flow::with_shards();
            flow.world.owner.enable_inline_claims();
            let fenced = (message == Message::SecondIssue).then(|| {
                assert!(flow.publish(Qos::AtMostOnce, ASKED, b"m"));
                flow.newest()
            });
            asks(&mut flow, 0);
            if let Some(sent) = fenced {
                let _ = flow.lane.pop_front();
                flow.commit();
                flow.fire(sent);
            } else {
                flow.commit();
            }
            flow.detach(12);
            if when > When::Ending {
                close_wide(&mut flow.world, 12);
                let _ = flow.world.drain();
            }
            if when > When::Away {
                assert!(flow.offer(connect(13, b"p1-c"), None));
                assert!(flow.offer(product_settings(13, 8), None));
            }
            if when == When::Attached {
                flow.attach(3, 13);
            }
            match message {
                Message::Retained => assert!(flow.publish(Qos::AtMostOnce, ASKED, b"m")),
                Message::SecondIssue => flow.fire(fenced.expect("a command")),
                Message::Will => flow.will(ASKED, b"m"),
                Message::Plain => assert!(flow.send(Qos::AtMostOnce, false, ASKED, b"m")),
                Message::AtQos1 => assert!(flow.send(Qos::AtLeastOnce, false, ASKED, b"m")),
            }
            let live = when == When::Attached;
            let away = matches!(when, When::Away | When::Opened);
            let copied = away && !matches!(message, Message::Plain | Message::AtQos1);
            let open = flow.world.owner.stored_qos0_open(session);
            assert_eq!(open, copied, "{message:?} {when:?}");
            let mut sent = 0;
            while let Some((_, command)) = flow.lane.front() {
                sent += claimed(command.recipe.get()).len();
                flow.commit();
            }
            sent += flow.frames.len();
            let stored = flow.rows.iter().filter(|row| row.target == session);
            let had = (stored.count(), sent, flow.shards.absent, flow.shards.lost);
            let expected = match message {
                _ if live => (0, 1, 0, 0),
                Message::AtQos1 => (1, 0, 0, 0),
                _ if when == When::Ending => (0, 0, 0, 1),
                Message::Plain => (0, 0, 1, 0),
                _ => (1, 0, 0, 0),
            };
            assert_eq!(had, expected, "{message:?} {when:?}");
        }
    }
}

/// With delivery shards, which do not know the list, the coordinator asks them
/// for no claim for a session that may still get a copy. The commit of the copy
/// takes the lease of the session back in its own step: a packet that waits
/// already may come before the shard is woken, and its claim would pass the copy.
#[test]
fn a_shard_is_asked_for_no_claim_for_who_may_still_get_a_copy() {
    let mut flow = Flow::with_shards();
    flow.world.owner.enable_inline_claims();
    flow.detach(11);
    close_wide(&mut flow.world, 11);
    let _ = flow.world.drain();
    flow.zero(b"kept");
    assert!(flow.offer(connect(13, b"p1-b"), None));
    assert!(flow.offer(product_settings(13, 8), None));
    flow.attach(2, 13);
    let live = |flow: &mut Flow| {
        assert!(flow.send(Qos::AtLeastOnce, false, TOPIC, b"live"));
        claimed(flow.lane.back().expect("a command").1.recipe.get())
    };
    assert_eq!(live(&mut flow), [SessionId::new(3)]);
    // A publication took it back too: this is about the commit alone.
    flow.shards.taken_back.clear();
    flow.commit();
    assert_eq!(flow.shards.taken_back, [SessionId::new(2)]);
    flow.commit();
    assert_eq!(live(&mut flow), [2, 3].map(SessionId::new));
}

/// The same at the end of a replay, whose last copies are read after it.
#[test]
fn the_end_of_a_replay_takes_the_lease_of_its_session_back() {
    let mut flow = Flow::with_shards();
    flow.in_pages = true;
    flow.applied(Input::MessageClock {
        now: MessageTime { logical: 1 },
    });
    assert!(flow.publish(Qos::AtMostOnce, ASKED, b"kept"));
    flow.commit();
    asks(&mut flow, 0);
    flow.commit();
    let session = SessionId::new(3);
    assert!(flow.world.owner.replaying(session));
    assert!(flow.world.owner.take_replay_room_request(session).is_some());
    flow.world.owner.replay_room_given(session);
    flow.read();
    assert_eq!(flow.lane.len(), 1, "the page");
    flow.shards.taken_back.clear();
    flow.commit();
    assert!(!flow.world.owner.replaying(session));
    assert!(flow.shards.taken_back.contains(&session));
}

/// A topic without a subscriber yet, and the SUBSCRIBE of session 3 to it.
const ASKED: &[u8] = b"p1/asked";

fn asks(flow: &mut Flow, retain_handling: u8) -> OperationId {
    asks_with(flow, 12, retain_handling << 4)
}

fn asks_with(flow: &mut Flow, connection: u64, options: u8) -> OperationId {
    asks_at(flow, connection, Qos::AtLeastOnce, options)
}

fn asks_at(flow: &mut Flow, connection: u64, qos: Qos, options: u8) -> OperationId {
    let input = asking(connection, 9, qos, options);
    assert!(flow.offer(input, None), "it waits");
    flow.newest()
}

/// A SUBSCRIBE of `connection` to `ASKED`.
fn asking(connection: u64, packet: u16, qos: Qos, options: u8) -> Input {
    let mut input = subscribe(connection, packet, ASKED);
    if let Input::Packet {
        packet: InboundPacket::Subscribe { filters, .. },
        ..
    } = &mut input
    {
        let mut filter = filters.as_slice()[0].clone();
        filter.qos = qos;
        filter.options =
            crate::contract::pubsub::SubscriptionOptions::from_bits(options).expect("options");
        *filters = crate::contract::pubsub::FilterList::copy_from(&[filter]).expect("short");
    }
    input
}

/// A SUBSCRIBE goes behind the commands in flight, whatever flow there is:
/// it waits for none of them.
#[test]
fn a_subscribe_waits_for_no_retained_command_in_flight() {
    let mut flow = Flow::new();
    for value in 1..=3u8 {
        assert!(flow.publish(Qos::AtMostOnce, ASKED, &[value]));
    }
    let asked = asks(&mut flow, 0);
    for _ in 0..3 {
        flow.commit();
    }
    assert_eq!(flow.commit(), asked);
    assert_eq!(flow.frames, [(12, vec![3], true)]);
}

/// A second issue waits for a SUBSCRIBE in flight: its commit changes the
/// route revision that a command names. The deadline of the SUBSCRIBE is
/// not held back meanwhile.
#[test]
fn a_second_issue_waits_for_a_subscribe_in_flight() {
    let mut flow = Flow::new();
    assert!(flow.publish(Qos::AtMostOnce, ASKED, b"value"));
    let sent = flow.newest();
    let asked = asks(&mut flow, 0);
    let _ = flow.lane.pop_front();
    flow.fire(sent);
    flow.fire(sent);
    assert_eq!(flow.lane.len(), 1, "issued again too early");
    let _ = flow.execute();
    flow.fire(asked);
    assert_eq!(flow.lane.len(), 1, "it leaves at once");
    flow.commit();
    assert_eq!(flow.stored[ASKED], b"value");
    assert_eq!(flow.frames, [(12, b"value".to_vec(), true)]);
}

/// Two commands are fenced, and what changes the routes is in flight when
/// the delay of the first ends: an UNSUBSCRIBE sent before the failure or
/// after it, or the end of a session. The store refuses a command that names an older
/// revision (`Flow::execute`), so both wait for that answer, and then go at
/// once in their order.
#[test]
fn a_second_issue_waits_for_a_change_of_the_routes() {
    for (ends, before) in [(false, true), (false, false), (true, false)] {
        let mut flow = Flow::new();
        flow.zero(b"before");
        flow.commit();
        let first = flow.zero(b"first");
        let last = flow.zero(b"last");
        if before {
            assert!(flow.offer(unsubscribe(12, 9, TOPIC), None));
        }
        let _ = flow.lane.drain(..2);
        flow.fire(first);
        flow.fire(last);
        if ends {
            let end = Input::EndSession {
                connection: ConnectionKey {
                    session: SessionId::new(3),
                    generation: ConnectionGeneration::new(12),
                },
                opened_by: None,
                reason: SessionEndReason::Disconnect,
            };
            assert!(flow.offer(end, None), "an end waits for no message");
        } else if !before {
            assert!(flow.offer(unsubscribe(12, 9, TOPIC), None));
        }
        flow.fire(first);
        flow.fire(last);
        assert_eq!(
            flow.lane.len(),
            1,
            "issued again too early, {ends} {before}"
        );
        flow.commit();
        assert_eq!(flow.lane.len(), 2, "one waits again, {ends} {before}");
        flow.commit();
        assert_eq!(flow.value(), Some(&b"first"[..]), "{ends} {before}");
        flow.commit();
        assert_eq!(flow.value(), Some(&b"last"[..]), "{ends} {before}");
        assert_eq!((flow.in_flight(), flow.dropped), (0, 0), "{ends} {before}");
    }
}

/// A SUBSCRIBE stored between the two issues of a command got the previous
/// value: the second issue goes to its client too, by its lane or as a copy
/// if it is away. So it does to one that had the new value by its lane and
/// subscribed again: it read the previous one after it. Not if it asked for
/// no retained message, or has no subscription any more. No SUBSCRIBE is
/// answered with a clear, which comes as any other message, RETAIN not set.
#[test]
fn a_second_issue_reaches_the_client_that_subscribed_meanwhile() {
    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    enum Client {
        Stays,
        AsksAgain,
        Leaves,
        AsksForNone,
        Unsubscribes,
    }
    for value in [&b"new"[..], b""] {
        for client in [
            Client::Stays,
            Client::AsksAgain,
            Client::Leaves,
            Client::AsksForNone,
            Client::Unsubscribes,
        ] {
            let retain = !value.is_empty();
            let mut flow = Flow::new();
            assert!(flow.publish(Qos::AtMostOnce, ASKED, b"old"));
            flow.commit();
            if client == Client::AsksAgain {
                assert!(flow.offer(subscribe(12, 8, ASKED), None));
                flow.commit();
            }
            flow.frames.clear();
            assert!(flow.publish(Qos::AtMostOnce, ASKED, value));
            let had = usize::from(client == Client::AsksAgain);
            assert_eq!(flow.frames.len(), had, "{client:?}");
            let sent = flow.newest();
            asks(&mut flow, if client == Client::AsksForNone { 2 } else { 0 });
            let _ = flow.lane.pop_front();
            flow.commit();
            match client {
                Client::Leaves => {
                    close_wide(&mut flow.world, 12);
                    let _ = flow.world.drain();
                }
                Client::Unsubscribes => {
                    assert!(flow.offer(unsubscribe(12, 10, ASKED), None));
                    flow.commit();
                }
                Client::Stays | Client::AsksAgain | Client::AsksForNone => {}
            }
            flow.fire(sent);
            flow.frames.clear();
            flow.fire(sent);
            let expected = match client {
                Client::Stays | Client::AsksAgain => vec![(12, value.to_vec(), retain)],
                _ => vec![],
            };
            assert_eq!(flow.frames, expected, "{client:?}");
            let Recipe::RetainedQos0(again) = flow.lane[0].1.recipe.get() else {
                panic!("a retained QoS 0 command")
            };
            let copies: Vec<_> = again.targets.as_slice().iter().map(|t| t.session).collect();
            let absent = [SessionId::new(3)];
            let expected = if client == Client::Leaves {
                &absent[..]
            } else {
                &[]
            };
            assert_eq!(copies, expected, "{client:?}");
            if client == Client::Leaves {
                assert_eq!(again.retain_targets.is_set(0), retain);
                assert!(flow.world.owner.stored_qos0_open(absent[0]));
            }
            flow.commit();
            assert!(!flow.world.owner.stored_qos0_open(absent[0]));
        }
    }
}

/// A client subscribes between the two issues of a message, and gets a later
/// one of its topic before the second: retained, and fenced in its turn, or not
/// retained, from the same publisher and at any QoS. The second issue does not
/// reach it: it would get the older message last, even if the store then
/// refuses the later one. Away when the later one came, it is owed both, in
/// their order. If the later one has another publisher, with which the older
/// has no order, the store decides: the second issue does not reach the client
/// if the later one is retained and still to be stored. It does if it is not
/// retained, or never stored, for that publisher ended its session, and if it
/// is on another topic.
#[test]
fn a_second_issue_never_passes_a_later_message_of_its_topic() {
    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    enum Later {
        Retained,
        RetainedWhileAway,
        RetainedOfAnother,
        RetainedOfWhoEnds,
        RetainedRefused,
        Plain,
        PlainAtQos1,
        PlainOfAnother,
        OnAnotherTopic,
    }
    for later in [
        Later::Retained,
        Later::RetainedWhileAway,
        Later::RetainedOfAnother,
        Later::RetainedOfWhoEnds,
        Later::RetainedRefused,
        Later::Plain,
        Later::PlainAtQos1,
        Later::PlainOfAnother,
        Later::OnAnotherTopic,
    ] {
        let mut flow = Flow::new();
        assert!(flow.publish(Qos::AtMostOnce, ASKED, b"old"));
        let old = flow.newest();
        asks(&mut flow, 0);
        let _ = flow.lane.pop_front();
        flow.commit();
        flow.fire(old);
        assert!(flow.frames.is_empty());
        let mut fenced = None;
        match later {
            Later::Retained | Later::RetainedWhileAway => {
                if later == Later::RetainedWhileAway {
                    close_wide(&mut flow.world, 12);
                    let _ = flow.world.drain();
                }
                assert!(flow.publish(Qos::AtMostOnce, ASKED, b"new"));
                let new = flow.newest();
                fenced = Some(new);
                flow.lane.clear();
                flow.fire(new);
            }
            Later::RetainedOfAnother | Later::RetainedOfWhoEnds => {
                flow.from = 11;
                assert!(flow.publish(Qos::AtMostOnce, ASKED, b"new"));
                let new = flow.newest();
                fenced = Some(new);
                flow.lane.clear();
                flow.fire(new);
                if later == Later::RetainedOfWhoEnds {
                    let owner = &mut flow.world.owner;
                    owner.retire_session(SessionId::new(2)).expect("held");
                }
            }
            Later::RetainedRefused => {
                assert!(flow.publish(Qos::AtMostOnce, ASKED, b"new"));
                let new = flow.newest();
                let (effect, _) = flow.lane.pop_front().expect("a command");
                let refused = StoreOutcome::RejectedCertain(RejectReason::PreconditionFailed);
                flow.answer((effect, new), refused);
            }
            Later::Plain => assert!(flow.send(Qos::AtMostOnce, false, ASKED, b"new")),
            Later::PlainAtQos1 => {
                assert!(flow.send(Qos::AtLeastOnce, false, ASKED, b"new"));
                flow.commit();
            }
            Later::PlainOfAnother => {
                flow.from = 11;
                assert!(flow.send(Qos::AtMostOnce, false, ASKED, b"new"));
            }
            Later::OnAnotherTopic => {
                assert!(flow.send(Qos::AtMostOnce, false, TOPIC, b"new"));
            }
        }
        if later == Later::RetainedWhileAway {
            assert!(flow.offer(connect(13, b"p1-c"), None));
            assert!(flow.offer(product_settings(13, 8), None));
        }
        flow.fire(old);
        flow.commit();
        if let Some(new) = fenced {
            assert_eq!(flow.stored[ASKED], b"old");
            flow.fire(new);
        }
        flow.run();
        let had = flow.frames.iter().filter(|frame| frame.0 >= 12);
        let had: Vec<_> = had
            .map(|(_, value, retain)| (&value[..], *retain))
            .collect();
        let expected: &[(&[u8], bool)] = match later {
            Later::Retained
            | Later::RetainedOfAnother
            | Later::RetainedRefused
            | Later::Plain
            | Later::PlainAtQos1 => &[(b"new", false)],
            Later::RetainedWhileAway => &[(b"old", true), (b"new", false)],
            Later::PlainOfAnother | Later::RetainedOfWhoEnds | Later::OnAnotherTopic => {
                &[(b"new", false), (b"old", true)]
            }
        };
        assert_eq!(had, expected, "{later:?}");
        let ended = later == Later::RetainedOfWhoEnds;
        let dropped = usize::from(ended || later == Later::RetainedRefused);
        assert_eq!((flow.in_flight(), flow.dropped), (0, dropped), "{later:?}");
        let stored = fenced.is_some() && !ended;
        let last: &[u8] = if stored { b"new" } else { b"old" };
        assert_eq!(flow.stored[ASKED], last, "{later:?}");
    }
}

/// A client subscribes between the two issues of a message. A later one of the
/// same publisher, at QoS 1 or its Will, is for this client once it is stored:
/// the older one does not come after it. Refused, it reaches nobody, and the
/// client gets the older one, which the store holds (`Notes`, in the model
/// `MRetainedValue`).
#[test]
fn a_refused_message_does_not_end_a_second_issue() {
    for will in [false, true] {
        for stored in [true, false] {
            let mut flow = Flow::new();
            assert!(flow.publish(Qos::AtMostOnce, ASKED, b"old"));
            let old = flow.newest();
            asks(&mut flow, 0);
            let _ = flow.lane.pop_front();
            flow.commit();
            flow.fire(old);
            assert!(flow.frames.is_empty());
            if will {
                flow.will(ASKED, b"new");
            } else {
                assert!(flow.send(Qos::AtLeastOnce, false, ASKED, b"new"));
            }
            assert_eq!(flow.lane.len(), 1);
            if stored {
                flow.commit();
            } else {
                flow.refuse();
            }
            flow.fire(old);
            flow.run();
            let had = flow.frames.iter().filter(|frame| frame.0 == 12);
            let had: Vec<_> = had.map(|(_, value, _)| &value[..]).collect();
            let expected: &[u8] = if stored { b"new" } else { b"old" };
            assert_eq!(had, [expected], "will {will}");
            assert_eq!(flow.stored[ASKED], b"old");
        }
    }
}

/// A later message ends the second issue of an older one only for the clients
/// that it is for. One that subscribes behind both has neither: it gets the
/// older one, which was retained, though the later one is stored meanwhile
/// (`Notes`, in the model `MRetainedValue`).
#[test]
fn a_later_message_ends_the_second_issue_for_its_receivers_only() {
    let mut flow = Flow::new();
    assert!(flow.publish(Qos::AtMostOnce, ASKED, b"old"));
    let old = flow.newest();
    assert!(flow.send(Qos::AtLeastOnce, false, ASKED, b"new"));
    let new = flow.newest();
    asks(&mut flow, 0);
    let _ = flow.lane.pop_front();
    let done = flow.execute();
    flow.answer(done, StoreOutcome::PendingOrUnknown);
    flow.commit();
    for operation in [old, new, old] {
        flow.fire(operation);
    }
    flow.run();
    assert_eq!(flow.frames, [(12, b"old".to_vec(), true)]);
    assert_eq!(flow.stored[ASKED], b"old");
}

/// The receivers have the first message, or the retained Will, at QoS 1: it has
/// no copy in memory. It counts in the order of its topic all the same, and the
/// message at QoS 0 of another client waits for its answer (`Open`, in the model
/// `MRetainedValue`).
#[test]
fn a_retained_message_waits_for_a_command_without_copies() {
    for will in [false, true] {
        for stored in [true, false] {
            let mut flow = Flow::new();
            if will {
                flow.will_with(Qos::AtLeastOnce, true, TOPIC, b"on");
            } else {
                flow.one(b"on");
            }
            flow.from = 11;
            flow.zero(b"off");
            assert_eq!(flow.frames, [], "will {will}");
            if stored {
                flow.commit();
            } else {
                flow.refuse();
            }
            let had: Vec<_> = (flow.frames.iter())
                .filter_map(|(to, value, _)| (value == b"off").then_some(*to))
                .collect();
            assert_eq!(had, [11, 12], "will {will}, stored {stored}");
        }
    }
}

/// A known limit. A receiver at QoS 1 has the messages at QoS 1 from the store
/// and those at QoS 0 from memory, and neither waits for the other. The answer
/// to a retained Will at QoS 0 is lost, and another client publishes at QoS 1
/// meanwhile: the receiver has this message first and ends on the Will, which is
/// not the stored value (`NothingPassesFromASession`, in the model
/// `MRetainedValue`).
#[test]
fn a_message_at_qos1_passes_a_will_that_waits() {
    let mut flow = Flow::new();
    flow.will_with(Qos::AtMostOnce, true, TOPIC, b"will");
    let will = flow.newest();
    let done = flow.execute();
    flow.answer(done, StoreOutcome::PendingOrUnknown);
    flow.from = 11;
    flow.one(b"on");
    flow.run();
    flow.fire(will);
    flow.run();
    let had = flow.frames.iter().filter(|frame| frame.0 == 12);
    let had: Vec<_> = had.map(|(_, value, _)| &value[..]).collect();
    assert_eq!(had, [&b"on"[..], b"will"]);
    assert_eq!(flow.value(), Some(&b"on"[..]));
}

/// The same limit the other way. A stored message at QoS 1 waits in the store
/// behind an older one whose answer is lost, and a later one at QoS 0 leaves
/// from memory (`NeverBack`, in the model `MRetainedValue`, for a receiver at
/// QoS 1).
#[test]
fn a_message_at_qos0_passes_those_at_qos1_that_wait() {
    let mut flow = Flow::new();
    assert!(flow.send(Qos::AtLeastOnce, false, TOPIC, b"first"));
    let first = flow.newest();
    let done = flow.execute();
    flow.answer(done, StoreOutcome::PendingOrUnknown);
    flow.from = 11;
    flow.one(b"on");
    flow.commit();
    flow.read();
    flow.zero(b"off");
    flow.run();
    flow.fire(first);
    flow.run();
    let had = flow.frames.iter().filter(|frame| frame.0 == 12);
    let had: Vec<_> = had.map(|(_, value, _)| &value[..]).collect();
    assert_eq!(had, [&b"off"[..], b"first", b"on"]);
    assert_eq!(flow.value(), Some(&b"off"[..]));
}

/// Without any fault, the readers at QoS 1 have a message at QoS 1, with RETAIN or
/// not, before the one at QoS 0 that follows it, before its commit or after: also
/// those that the step of the commit has no room to send it to. The one that
/// follows is of the same client or, if it follows the commit or has RETAIN, of
/// another. It is the same at QoS 2.
#[test]
fn a_reader_at_qos1_has_a_message_before_the_next_one_at_qos0() {
    for case in 0..32 {
        let [another, retained, after, one, twice] = [1, 2, 4, 8, 16].map(|bit| case & bit > 0);
        let qos = [Qos::AtLeastOnce, Qos::ExactlyOnce][usize::from(twice)];
        if another && !retained && !after {
            continue;
        }
        let mut flow = Flow::new();
        flow.world.owner.enable_inline_claims();
        let readers: &[u64] = if one { &[12] } else { &[11, 12] };
        for &reader in readers {
            asks_at(&mut flow, reader, qos, 0);
            flow.commit();
        }
        flow.run();
        assert!(flow.send(qos, retained, ASKED, b"on"));
        if after {
            flow.commit();
        }
        if another {
            flow.from = 11;
        }
        assert!(flow.send(Qos::AtMostOnce, retained, ASKED, b"off"));
        flow.run();
        for to in readers {
            let had = flow.frames.iter().filter(|frame| frame.0 == *to);
            let had: Vec<_> = had.map(|(_, value, _)| &value[..]).collect();
            assert_eq!(
                had,
                [&b"on"[..], b"off"],
                "to {to}, {qos:?}, another {another}, retained {retained}, after {after}"
            );
        }
        let last = retained.then_some(&b"off"[..]);
        assert_eq!(flow.stored.get(ASKED).map(Vec::as_slice), last);
    }
}

/// The same with outputs that are full: the message at QoS 0 waits for room there,
/// and the outputs have room again before the message at QoS 1, which the step of
/// its commit had no room to send to the second reader, has left.
#[test]
fn a_message_that_waits_for_an_output_leaves_after_the_stored_one() {
    let mut flow = Flow::new();
    flow.world.owner.enable_inline_claims();
    for reader in [11, 12] {
        asks_at(&mut flow, reader, Qos::AtLeastOnce, 0);
        flow.commit();
    }
    flow.run();
    flow.stuck = true;
    for _ in 0..pubsub::QOS0_WINDOW {
        assert!(flow.send(Qos::AtMostOnce, false, TOPIC, b"before"));
    }
    assert!(flow.send(Qos::AtLeastOnce, false, ASKED, b"on"));
    assert!(flow.send(Qos::AtMostOnce, false, ASKED, b"off"));
    flow.commit();
    let had = |flow: &Flow, to| -> Vec<_> {
        let had = flow.frames.iter().filter(|frame| frame.0 == to);
        had.map(|(_, value, _)| value.clone())
            .filter(|value| value != b"before")
            .collect()
    };
    let on = b"on".to_vec();
    assert_eq!([11, 12].map(|to| had(&flow, to)), [vec![on], vec![]]);
    flow.writes_again();
    flow.run();
    for to in [11, 12] {
        assert_eq!(had(&flow, to), [&b"on"[..], b"off"], "to {to}");
    }
}

/// A reader is up to date once its session is read to the end, also when another
/// client subscribes meanwhile: its first message is in order.
#[test]
fn a_reader_is_up_to_date_while_another_client_subscribes() {
    let mut flow = Flow::new();
    flow.world.owner.enable_inline_claims();
    asks_at(&mut flow, 11, Qos::AtLeastOnce, 0);
    flow.commit();
    asks_at(&mut flow, 12, Qos::AtLeastOnce, 0);
    flow.read();
    flow.commit();
    flow.run();
    assert!(flow.send(Qos::AtLeastOnce, false, ASKED, b"on"));
    assert_eq!(claimed(flow.lane[0].1.recipe.get()).len(), 2);
    assert!(flow.send(Qos::AtMostOnce, false, ASKED, b"off"));
    flow.run();
    for to in [11, 12] {
        let had = flow.frames.iter().filter(|frame| frame.0 == to);
        let had: Vec<_> = had.map(|(_, value, _)| &value[..]).collect();
        assert_eq!(had, [&b"on"[..], b"off"], "to {to}");
    }
}

/// A copy claimed with the commit is the one that its session would read: it has
/// the RETAIN bit that its subscription asks for and the lifetime of the message,
/// and is not sent once that is over. The next message does not wait for it then.
#[test]
fn a_copy_claimed_with_the_commit_has_its_retain_bit_and_its_lifetime() {
    let at = |seconds| MessageTime {
        logical: seconds * NANOS_PER_SECOND,
    };
    for over in [false, true] {
        let mut flow = Flow::new();
        flow.world.owner.enable_inline_claims();
        flow.applied(Input::MessageClock { now: at(10) });
        // Retain As Published.
        for (reader, options) in [(11, 0), (12, 8)] {
            asks_at(&mut flow, reader, Qos::AtLeastOnce, options);
            flow.commit();
        }
        flow.run();
        flow.expiry = Some(MessageExpiry {
            observed: at(10),
            interval: 2,
        });
        assert!(flow.publish(Qos::AtLeastOnce, ASKED, b"on"));
        assert_eq!(claimed(flow.lane[0].1.recipe.get()).len(), 2);
        let copies = flow.world.owner.pubsub.deliveries.iter();
        let mut copies: Vec<_> = copies.map(|(_, d)| (d.retain, d.expiry())).collect();
        copies.sort_unstable_by_key(|copy| copy.0);
        assert_eq!(copies, [(false, flow.expiry), (true, flow.expiry)]);
        flow.applied(Input::MessageClock {
            now: at(if over { 12 } else { 11 }),
        });
        flow.commit();
        flow.expiry = None;
        assert!(flow.publish(Qos::AtMostOnce, ASKED, b"off"));
        for (to, retain) in [(11, false), (12, true)] {
            let had = flow.frames.iter().filter(|frame| frame.0 == to);
            let had: Vec<_> = had.map(|(_, value, bit)| (&value[..], *bit)).collect();
            let both = [(&b"on"[..], retain), (b"off", retain)];
            assert_eq!(had, both[usize::from(over)..], "to {to}, over {over}");
        }
    }
}

/// A message that expires is claimed with its commit only for the readers whose
/// window has a place for it. A restart takes a claimed message for one that was
/// sent, and sends it whatever its age. Unclaimed, it ends at its time. One gap
/// stays: a broker that stops between the commit of a claim and the write sends that
/// message too, though it had its place and was never sent.
#[test]
fn a_message_that_expires_is_claimed_with_its_commit_only_with_its_place() {
    let now = MessageTime {
        logical: 10 * NANOS_PER_SECOND,
    };
    for expires in [false, true] {
        // One reader fills its window, and the other gets a copy too.
        let mut flow = Flow::of(burst_world_for(16, 1 << 22, 1 << 22, Qos::AtLeastOnce));
        flow.world.owner.enable_inline_claims();
        flow.applied(Input::MessageClock { now });
        asks_at(&mut flow, 12, Qos::AtLeastOnce, 0);
        flow.commit();
        flow.run();
        for _ in 0..8 {
            assert!(flow.publish(Qos::AtLeastOnce, ASKED, b"before"));
            flow.commit();
        }
        assert_eq!(flow.frames.len(), 8, "its window is full");
        asks_at(&mut flow, 11, Qos::AtLeastOnce, 0);
        flow.commit();
        flow.run();
        flow.expiry = expires.then_some(MessageExpiry {
            observed: now,
            interval: 2,
        });
        assert!(flow.publish(Qos::AtLeastOnce, ASKED, b"last"));
        let mut to = claimed(flow.lane[0].1.recipe.get());
        to.sort_unstable();
        let both = [SessionId::new(2), SessionId::new(3)];
        assert_eq!(to, both[..2 - usize::from(expires)], "expires: {expires}");
    }
}

/// Without any fault, the readers at QoS 1 get what one client publishes on a
/// topic in its order, at QoS 0 and 1, and what two publish with RETAIN.
#[test]
fn a_reader_at_qos1_gets_the_messages_of_one_order_in_it() {
    for seed in 1..=400u64 {
        let mut random = Random(seed);
        let retained = seed % 2 == 0;
        let mut flow = Flow::new();
        flow.world.owner.enable_inline_claims();
        for reader in [11, 12] {
            asks_at(&mut flow, reader, Qos::AtLeastOnce, 0);
            flow.commit();
        }
        flow.run();
        let mut sent = Vec::new();
        // Two copies of each: the most deliveries there are.
        for value in 1..=4u8 {
            flow.from = [CONN, 11][random.below(1 + usize::from(retained))];
            let qos = [Qos::AtMostOnce, Qos::AtLeastOnce][random.below(2)];
            assert!(flow.send(qos, retained, ASKED, &[value]));
            sent.push(vec![value]);
            for _ in 0..random.below(3) {
                if !flow.lane.is_empty() {
                    flow.commit();
                }
            }
        }
        flow.run();
        for to in [11, 12] {
            let had = flow.frames.iter().filter(|frame| frame.0 == to);
            let had: Vec<_> = had.map(|(_, value, _)| value.clone()).collect();
            assert_eq!(had, sent, "seed {seed}, to {to}");
        }
    }
}

/// The known limits of that order. A reader at QoS 1 whose window is full, and one
/// that the broker still reads for, have a message at QoS 0 before the one that
/// they cannot get yet (`AlwaysInOrder`, in the model `MStoredFirst`).
#[test]
fn a_message_at_qos0_passes_what_a_reader_at_qos1_cannot_get_yet() {
    for full in [true, false] {
        let mut flow = Flow::new();
        flow.world.owner.enable_inline_claims();
        asks_at(&mut flow, 12, Qos::AtLeastOnce, 0);
        flow.commit();
        if full {
            flow.run();
            for _ in 0..8 {
                assert!(flow.publish(Qos::AtLeastOnce, ASKED, b"before"));
                flow.commit();
            }
            assert_eq!(flow.frames.len(), 8);
            flow.frames.clear();
        }
        assert!(flow.publish(Qos::AtLeastOnce, ASKED, b"on"));
        flow.commit();
        assert!(flow.publish(Qos::AtMostOnce, ASKED, b"off"));
        flow.run();
        let had: Vec<_> = flow.frames.iter().map(|(_, value, _)| &value[..]).collect();
        let expected: &[&[u8]] = if full { &[b"off"] } else { &[b"off", b"on"] };
        assert_eq!(had, expected);
        assert_eq!(flow.stored[ASKED], b"off");
    }
}

/// A retained message waits in memory behind one whose answer is late, and gives
/// its room to another; its command is fenced. A client subscribes again
/// meanwhile, and reads the value before it. The second issue comes to it behind
/// the older message, not before.
#[test]
fn a_second_issue_waits_behind_an_older_message_without_an_answer() {
    for gives_way in [true, false] {
        let accepting = if gives_way {
            3 * pubsub::RECEIVER_BYTES
        } else {
            1 << 22
        };
        let mut flow = Flow::of(burst_world_with(1 << 22, accepting, Qos::AtMostOnce));
        for connection in [11, 12] {
            asks_at(&mut flow, connection, Qos::AtMostOnce, 0);
            flow.commit();
        }
        assert!(flow.publish(Qos::AtLeastOnce, ASKED, b"on"));
        let on = flow.newest();
        let done = flow.execute();
        flow.answer(done, StoreOutcome::PendingOrUnknown);
        flow.from = 11;
        assert!(flow.publish(Qos::AtMostOnce, ASKED, b"off"));
        let off = flow.newest();
        let _ = flow.lane.pop_back();
        flow.fire(off);
        flow.from = CONN;
        assert!(flow.send(Qos::AtMostOnce, false, ASKED, b"more"));
        assert_eq!(flow.missed, if gives_way { 2 } else { 0 });
        asks_at(&mut flow, 12, Qos::AtMostOnce, 0);
        flow.commit();
        assert_eq!(flow.frames, [(12, b"on".to_vec(), true)]);
        flow.frames.clear();
        flow.fire(off);
        flow.commit();
        assert_eq!(flow.stored[ASKED], b"off");
        assert_eq!(flow.frames, [], "gives way: {gives_way}");
        flow.fire(on);
        flow.run();
        let had = flow.frames.iter().filter(|frame| frame.0 == 12);
        let mut had: Vec<_> = had.map(|(_, value, _)| &value[..]).collect();
        assert_eq!(had.remove(0), b"on");
        // No order binds it to `off`, which is of another client.
        had.retain(|value| *value != b"more");
        assert_eq!(had, [b"off"].repeat(if gives_way { 1 } else { 2 }));
        assert!(flow.world.owner.qos0_queues.is_settled());
    }
}

/// The copies of a message are for the readers that were there when it was
/// received. One that subscribes while they wait gets the value of the store,
/// and no older one after it.
#[test]
fn a_reader_that_subscribes_meanwhile_gets_no_older_copy() {
    let mut flow = Flow::new();
    asks_at(&mut flow, 11, Qos::AtMostOnce, 0);
    flow.commit();
    assert!(flow.publish(Qos::AtLeastOnce, ASKED, b"on"));
    let on = flow.newest();
    flow.from = 11;
    assert!(flow.publish(Qos::AtMostOnce, ASKED, b"off"));
    asks_at(&mut flow, 12, Qos::AtMostOnce, 0);
    let done = flow.execute();
    flow.answer(done, StoreOutcome::PendingOrUnknown);
    flow.commit();
    flow.commit();
    let mut had = vec![(12, b"off".to_vec(), true)];
    assert_eq!(flow.frames, had);
    flow.fire(on);
    flow.run();
    had.extend([(11, b"on".to_vec(), false), (11, b"off".to_vec(), false)]);
    assert_eq!(flow.frames, had);
}

/// A client subscribes behind two messages of its topic, from two publishers,
/// and both are fenced. It had neither: it gets each at its second issue, in
/// their order. If the second publisher ends its session meanwhile, the store
/// keeps the first one, and the client has it.
#[test]
fn a_client_that_subscribed_behind_two_messages_gets_the_one_the_store_keeps() {
    for (ends, away) in [(false, false), (true, false), (false, true), (true, true)] {
        let mut flow = Flow::new();
        assert!(flow.publish(Qos::AtMostOnce, ASKED, b"1"));
        let first = flow.newest();
        flow.from = 11;
        assert!(flow.publish(Qos::AtMostOnce, ASKED, b"2"));
        let second = flow.newest();
        asks(&mut flow, 0);
        let _ = flow.lane.drain(..2);
        flow.commit();
        flow.fire(first);
        flow.fire(second);
        if away {
            close_wide(&mut flow.world, 12);
            let _ = flow.world.drain();
        }
        flow.fire(first);
        flow.commit();
        if ends {
            let owner = &mut flow.world.owner;
            owner.retire_session(SessionId::new(2)).expect("held");
        }
        flow.fire(second);
        if away {
            assert!(flow.offer(connect(13, b"p1-c"), None));
            assert!(flow.offer(product_settings(13, 8), None));
        }
        flow.run();
        let had = flow.frames.iter().filter(|frame| frame.0 >= 12);
        let had: Vec<_> = had.map(|(_, value, retain)| (value[0], *retain)).collect();
        let both = [(b'1', true), (b'2', true)];
        let expected = if ends { &both[..1] } else { &both };
        assert_eq!(had, expected, "ends {ends}, away {away}");
        assert_eq!(flow.stored[ASKED], [expected[expected.len() - 1].0]);
    }
}

/// A client subscribes behind two messages of its topic. The first is still
/// unknown when the second one goes again and reaches the client; then the
/// store fences both. The second issue of the first one does not reach the
/// client, which had the later message. It does if they have two publishers and
/// the second one ends its session: the store keeps the first one then.
#[test]
fn a_second_issue_passes_the_older_messages_that_are_still_unknown() {
    for (another, ends) in [(false, false), (true, false), (true, true)] {
        let mut flow = Flow::new();
        assert!(flow.publish(Qos::AtMostOnce, ASKED, b"1"));
        let first = flow.newest();
        if another {
            flow.from = 11;
        }
        assert!(flow.publish(Qos::AtMostOnce, ASKED, b"2"));
        let second = flow.newest();
        asks(&mut flow, 0);
        let _ = flow.lane.drain(..2);
        flow.commit();
        flow.deadline_of(first);
        let asked = flow.resolving.take().expect("the first one is asked for");
        flow.fire(second);
        flow.fire(second);
        assert_eq!(flow.frames, [(12, b"2".to_vec(), true)]);
        let second = flow.newest();
        flow.lane.clear();
        flow.fire(second);
        flow.fenced.push(first);
        flow.answer(asked, StoreOutcome::RejectedCertain(RejectReason::Fenced));
        if ends {
            let owner = &mut flow.world.owner;
            owner.retire_session(SessionId::new(2)).expect("held");
        }
        flow.fire(first);
        flow.commit();
        flow.fire(second);
        flow.run();
        let had: Vec<_> = flow.frames.iter().map(|(_, value, _)| value[0]).collect();
        let expected: &[u8] = if ends { b"21" } else { b"2" };
        assert_eq!(had, expected, "another {another}, ends {ends}");
        let last = expected.last().copied();
        assert_eq!(flow.stored[ASKED].first().copied(), last);
        assert_eq!(flow.in_flight(), 0);
    }
}

/// A client subscribes behind a message, then has two later ones at once, all
/// retained, from three publishers, and all are fenced. One of the later
/// publishers ends its session: the store ends on the message of the other. The
/// client had it, and does not get the first message after it.
#[test]
fn a_client_does_not_end_on_an_older_message_than_the_store() {
    for (second, third, kept) in [(12, 11, b'2'), (11, 12, b'3')] {
        let mut flow = Flow::new();
        assert!(flow.publish(Qos::AtMostOnce, ASKED, b"1"));
        let mut sent = vec![flow.newest()];
        asks(&mut flow, 0);
        let _ = flow.lane.pop_front();
        flow.commit();
        for (from, value) in [(second, b"2"), (third, b"3")] {
            flow.from = from;
            assert!(flow.publish(Qos::AtMostOnce, ASKED, value));
            sent.push(flow.newest());
        }
        flow.lane.clear();
        for &operation in &sent {
            flow.fire(operation);
        }
        let owner = &mut flow.world.owner;
        owner.retire_session(SessionId::new(2)).expect("held");
        for operation in sent {
            flow.fire(operation);
        }
        flow.run();
        let had = [b"2", b"3"].map(|value| (12, value.to_vec(), false));
        assert_eq!(flow.frames, had, "the store keeps {}", char::from(kept));
        assert_eq!(flow.stored[ASKED], [kept]);
    }
}

/// The commit of a newer value visits the clients that older fenced messages
/// owed a copy to: the turn pays for them.
#[test]
fn a_commit_is_charged_for_the_copies_it_ends() {
    let charged = |older: usize, qos| {
        let mut flow = Flow::new();
        close_wide(&mut flow.world, 11);
        let _ = flow.world.drain();
        let kept: Vec<_> = (0..older).map(|_| flow.zero(b"old")).collect();
        flow.lane.clear();
        for operation in kept {
            flow.fire(operation);
        }
        assert!(flow.publish(qos, TOPIC, b"new"));
        let (effect, operation) = flow.execute();
        flow.world.owner.cost(&Input::StoreResult {
            effect,
            operation,
            reply: StoreReply::Outcome(flow.executed[&operation]),
        })
    };
    for qos in [Qos::AtMostOnce, Qos::AtLeastOnce] {
        let more = charged(3, qos).checked_sub(charged(0, qos));
        let expected = crate::owner::pubsub::stored_targets_work(3);
        assert_eq!(more, Some(WorkUnits::new(expected)), "{qos:?}");
    }
}

/// The retained messages of a SUBSCRIBE come in pages, and the last value of
/// one of its topics is fenced. The client reads the value before it, unless
/// its page is served after the second issue, then that last value: its lane
/// waits for the end of the replay.
#[test]
fn a_second_issue_comes_after_the_pages_of_a_subscribe() {
    for page_first in [true, false] {
        for value in [&b"new"[..], b""] {
            let mut flow = Flow::in_pages();
            assert!(flow.publish(Qos::AtMostOnce, ASKED, b"old"));
            flow.commit();
            assert!(flow.publish(Qos::AtMostOnce, ASKED, value));
            let sent = flow.newest();
            asks(&mut flow, 0);
            let _ = flow.lane.pop_front();
            flow.fire(sent);
            flow.commit();
            assert_eq!(flow.replays.len(), 1);
            if page_first {
                flow.read();
                flow.commit();
                assert_eq!((flow.replays.len(), flow.rows.len()), (0, 1));
            }
            flow.fire(sent);
            assert!(flow.frames.is_empty(), "passed the replay: {page_first}");
            flow.run();
            let mut had = vec![(12, value.to_vec(), !value.is_empty())];
            if page_first {
                had.insert(0, (12, b"old".to_vec(), true));
            }
            assert_eq!(flow.frames, had, "{page_first} {value:?}");
            assert_eq!(flow.replays.len(), 0);
        }
    }
}

/// A SUBSCRIBE with No Local asks for no message of its own client: a second
/// issue brings it none either.
#[test]
fn a_second_issue_does_not_reach_its_publisher_with_no_local() {
    for (options, expected) in [(0, 1), (4, 0)] {
        let mut flow = Flow::new();
        assert!(flow.publish(Qos::AtMostOnce, ASKED, b"value"));
        let sent = flow.newest();
        asks_with(&mut flow, CONN, options);
        let _ = flow.lane.pop_front();
        flow.commit();
        flow.fire(sent);
        flow.fire(sent);
        let had = vec![(CONN, b"value".to_vec(), true); expected];
        assert_eq!(flow.frames, had, "options {options}");
    }
}

/// The message is lost for the clients of its first issue, of its second one,
/// or of both, whose queue has no room, and the store refuses its value in the
/// end: each issue has a record, with the receivers that lost it, and the
/// refusal adds none.
#[test]
fn a_message_lost_in_each_of_its_issues_is_counted_in_each() {
    for (topic, first, missed) in [(TOPIC, 1, 3), (ASKED, 0, 1)] {
        // The first message takes the queue whatever it counts, and stays.
        let mut flow = Flow::of(burst_world_of(1));
        flow.stuck = true;
        assert!(flow.send(Qos::AtMostOnce, false, TOPIC, b"x"));
        flow.frames.clear();
        (flow.dropped, flow.missed) = (0, 0);
        assert!(flow.publish(Qos::AtMostOnce, topic, b"value"));
        assert_eq!(flow.dropped, first);
        let sent = flow.newest();
        assert!(flow.offer(subscribe(12, 9, topic), None));
        let _ = flow.lane.pop_front();
        flow.commit();
        flow.fire(sent);
        flow.fire(sent);
        let (after, counted) = (first + 1, (0, first + 1, missed));
        assert_eq!((flow.lane.len(), flow.dropped), (1, after));
        assert!(flow.frames.is_empty(), "{:?}", flow.frames);
        let again = flow.newest();
        flow.lane.clear();
        flow.fire(again);
        flow.fire(again);
        let (effect, last) = {
            let (effect, command) = flow.lane.pop_front().expect("a third issue");
            (effect, command.recipe.operation())
        };
        let refused = StoreOutcome::RejectedCertain(RejectReason::PreconditionFailed);
        flow.answer((effect, last), refused);
        assert_eq!((flow.in_flight(), flow.dropped, flow.missed), counted);
    }
}

/// A client subscribes behind a retained message that the store did not
/// execute. A later message of its publisher is for it too, and is lost on its
/// way, in a queue without room or by a delivery shard, which does not say so:
/// a PUBLISH, with RETAIN or not, a second issue, a Will. The older one does not
/// come after it, whatever the store then keeps.
#[test]
fn a_later_message_ends_the_older_ones_for_a_client_that_lost_it() {
    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    enum Later {
        Retained,
        Plain,
        SecondIssue,
        Will,
    }
    for shards in [false, true] {
        for later in [
            Later::Retained,
            Later::Plain,
            Later::SecondIssue,
            Later::Will,
        ] {
            let mut flow = if shards {
                Flow::with_shards()
            } else {
                Flow::of(burst_world_of(1))
            };
            assert!(flow.publish(Qos::AtMostOnce, ASKED, b"older"));
            let mut sent = vec![flow.newest()];
            if later == Later::SecondIssue {
                assert!(flow.publish(Qos::AtMostOnce, ASKED, b"later"));
                sent.push(flow.newest());
            }
            asks(&mut flow, 0);
            flow.lane.drain(..sent.len());
            flow.commit();
            // The queue takes one message whatever it counts.
            flow.stuck = true;
            assert!(flow.send(Qos::AtMostOnce, false, TOPIC, b"x"));
            flow.frames.clear();
            match later {
                Later::Retained => {
                    assert!(flow.publish(Qos::AtMostOnce, ASKED, b"later"));
                    flow.refuse();
                }
                Later::Plain => assert!(flow.send(Qos::AtMostOnce, false, ASKED, b"later")),
                // The older one is still unknown.
                Later::SecondIssue => {
                    flow.deadline_of(sent[0]);
                    let asked = flow.resolving.take().expect("it is asked for");
                    flow.fire(sent[1]);
                    flow.fire(sent[1]);
                    flow.refuse();
                    flow.answer(asked, StoreOutcome::RejectedCertain(RejectReason::Fenced));
                }
                Later::Will => {
                    flow.will(ASKED, b"later");
                    flow.commit();
                }
            }
            flow.writes_again();
            if later != Later::SecondIssue {
                flow.fire(sent[0]);
            }
            flow.fire(sent[0]);
            flow.run();
            let about = std::format!("{later:?}, shards {shards}");
            assert!(flow.frames.is_empty(), "{about}: {:?}", flow.frames);
            assert_eq!(flow.stored[ASKED], b"older", "{about}");
            assert_eq!(flow.in_flight(), 0, "{about}");
        }
    }
}

/// A second issue is for more clients than an admission takes, and the store
/// refuses it: each loss has its record, with its own receivers, the two that
/// are left out, then the absent one that is owed a copy.
#[test]
fn a_second_issue_counts_all_the_clients_it_leaves_out() {
    let mut flow = Flow::new();
    let limits = flow.world.owner.limits.as_mut();
    limits.expect("recovered").max_targets = 1;
    asks_with(&mut flow, 11, 0);
    flow.commit();
    close_wide(&mut flow.world, 11);
    let _ = flow.world.drain();
    assert!(flow.publish(Qos::AtMostOnce, ASKED, b"value"));
    let sent = flow.newest();
    let _ = flow.lane.pop_front();
    for connection in [CONN, 12] {
        asks_with(&mut flow, connection, 0);
        flow.commit();
    }
    flow.fire(sent);
    flow.fire(sent);
    assert_eq!((flow.dropped, flow.missed), (1, 2));
    flow.refuse();
    assert_eq!((flow.dropped, flow.missed), (2, 3));
    assert_eq!((flow.in_flight(), flow.frames.len()), (0, 0));
}

/// The producer and session 3 are connected. The sessions from 4 on, `absent`
/// of them, are subscribed to `ASKED` and away.
fn beside_absent(absent: u64) -> Flow {
    let more = u32::try_from(absent).expect("few");
    let mut large = config();
    large.max_sessions = bound(3 + more);
    large.max_routes = bound(3 + more);
    large.payload_bytes = PayloadBytes::new(1 << 22);
    let mut world = World::with(large, EPOCH, CAPACITY);
    let mut facts = fixture(EPOCH);
    facts[1] = RecoveredFact::Limits {
        max_targets_per_admission: 3 + more,
        max_topic_bytes: 16,
        max_payload_bytes: PayloadBytes::new(8),
    };
    let away = 4..4 + absent;
    facts.splice(3..3, away.clone().map(|session| route_fact(ASKED, session)));
    facts.extend(away.map(|n| session_fact(n, std::format!("p1-{n}").as_bytes())));
    let grant = TurnGrant {
        work_limit: WorkUnits::new(1 << 24),
    };
    let outcome = world.owner.step_checked(page(&facts, true), grant);
    assert!(
        matches!(outcome, StepOutcome::Applied { .. }),
        "{outcome:?}"
    );
    let mut flow = Flow::of(world);
    for (connection, client) in [(CONN, &b"p1-producer"[..]), (12, b"p1-c")] {
        assert!(flow.offer(connect(connection, client), None));
        assert!(flow.offer(product_settings(connection, 8), None));
    }
    flow
}

/// The second issue of a message for as many receivers as a wide command has at
/// least. A client that subscribed meanwhile and left is one more, and its
/// session is older than theirs: the command names it first, in the order of the
/// sessions that this form requires.
#[test]
fn a_second_issue_to_many_receivers_names_them_in_the_order_of_their_sessions() {
    let absent = MIN_WIDE_TARGETS as u64;
    let mut flow = beside_absent(absent);
    assert!(flow.publish(Qos::AtMostOnce, ASKED, b"value"));
    let sent = flow.newest();
    asks(&mut flow, 0);
    let _ = flow.lane.pop_front();
    flow.commit();
    close_wide(&mut flow.world, 12);
    let _ = flow.world.drain();
    flow.fire(sent);
    flow.fire(sent);
    let Recipe::WideRetainedQos0(again) = flow.lane[0].1.recipe.get() else {
        panic!("a wide command")
    };
    let sessions = again.message.targets.iter().map(|to| to.session.get());
    assert!(sessions.eq(3..4 + absent));
}

/// A client comes back, and its lane is closed until it has read what was
/// stored for it. Two retained messages wait there when it sends a SUBSCRIBE
/// again. A known limit: the value that the SUBSCRIBE brings passes the
/// messages that wait. If the store refuses both without executing them, their
/// second issues, which this SUBSCRIBE asked for, come after them: the client
/// gets them twice. The coordinator cannot spare it that: what waits in a lane
/// is known to the shard of its session only. The client ends on the stored
/// value.
#[test]
fn a_subscribe_sent_again_passes_the_messages_that_wait_in_a_closed_lane() {
    for executed in [true, false] {
        let mut flow = Flow::new();
        asks(&mut flow, 0);
        flow.commit();
        close_wide(&mut flow.world, 12);
        let _ = flow.world.drain();
        assert!(flow.publish(Qos::AtMostOnce, ASKED, b"1"));
        assert!(flow.offer(connect(13, b"p1-c"), None));
        assert!(flow.offer(product_settings(13, 8), None));
        let [two, three] = [b"2", b"3"].map(|value| {
            assert!(flow.publish(Qos::AtMostOnce, ASKED, value));
            flow.newest()
        });
        asks_with(&mut flow, 13, 0);
        flow.commit();
        if executed {
            flow.commit();
            flow.commit();
        } else {
            flow.lane.drain(..2);
        }
        flow.commit();
        assert_eq!(flow.asked, [(0, 0, false), (0, 1, true)], "{executed}");
        if !executed {
            for operation in [two, three, two, three] {
                flow.fire(operation);
            }
        }
        flow.run();
        let had: Vec<_> = (flow.frames.iter())
            .map(|(_, value, retain)| (value.as_slice(), *retain))
            .collect();
        let waited = [&b"1"[..], b"2", b"3"].map(|value| (value, false));
        let expected = if executed {
            [&[(&b"3"[..], true)][..], &waited].concat()
        } else {
            let again = [&b"2"[..], b"3"].map(|value| (value, true));
            [&[(&b"1"[..], true)][..], &waited, &again].concat()
        };
        assert_eq!(had, expected, "{executed}");
        assert_eq!(flow.stored.get(ASKED), Some(&b"3".to_vec()), "{executed}");
    }
}

/// Two retained messages are fenced, each owed to the same absent client. What
/// happens to it before their second issue counts for each: it gets no copy of
/// a topic it left or may no longer read, and none waits for that copy, on the
/// connection it has then. The value is stored all the same.
#[test]
fn a_second_issue_leaves_out_who_may_not_get_it_any_more() {
    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    enum Between {
        Nothing,
        Unsubscribes,
        LosesTheRight,
        ComesBackTwice,
        Ends,
    }
    struct AllButTopic;
    impl crate::contract::access::AccessCheck for AllButTopic {
        fn can_read(&self, _: Option<&[u8]>, client: &[u8], topic: &[u8]) -> bool {
            client != b"p1-c" || topic != TOPIC
        }
        fn can_write(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
            true
        }
        fn covers(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
            false
        }
    }
    let session = SessionId::new(3);
    let back = |flow: &mut Flow, connection| {
        assert!(flow.offer(connect(connection, b"p1-c"), None));
        assert!(flow.offer(product_settings(connection, 8), None));
    };
    for between in [
        Between::Nothing,
        Between::Unsubscribes,
        Between::LosesTheRight,
        Between::ComesBackTwice,
        Between::Ends,
    ] {
        let mut flow = Flow::new();
        asks(&mut flow, 0);
        flow.commit();
        close_wide(&mut flow.world, 12);
        let _ = flow.world.drain();
        let left = flow.zero(b"left");
        assert!(flow.publish(Qos::AtMostOnce, ASKED, b"kept"));
        let kept = flow.newest();
        flow.lane.clear();
        flow.fire(left);
        flow.fire(kept);
        match between {
            Between::Nothing => back(&mut flow, 13),
            Between::Unsubscribes | Between::ComesBackTwice => {
                back(&mut flow, 13);
                assert!(flow.offer(unsubscribe(13, 9, TOPIC), None));
                flow.commit();
            }
            Between::LosesTheRight => {
                back(&mut flow, 13);
                (flow.world.owner).set_access(alloc::sync::Arc::new(AllButTopic));
            }
            Between::Ends => {
                flow.world.owner.retire_session(session).expect("held");
            }
        }
        let to = if between == Between::ComesBackTwice {
            close_wide(&mut flow.world, 13);
            let _ = flow.world.drain();
            back(&mut flow, 14);
            14
        } else {
            13
        };
        flow.frames.clear();
        flow.fire(left);
        flow.fire(kept);
        let copies: Vec<_> = (flow.lane.iter())
            .map(|(_, command)| match command.recipe.get() {
                Recipe::RetainedQos0(c) => c.targets.as_slice().iter().map(|t| t.session).collect(),
                other => panic!("{other:?}"),
            })
            .collect::<Vec<Vec<_>>>();
        let expected = match between {
            Between::Nothing => [vec![session], vec![session]],
            Between::Ends => [vec![], vec![]],
            _ => [vec![], vec![session]],
        };
        assert_eq!(copies, expected, "{between:?}");
        flow.commit();
        if between != Between::Nothing {
            // Nothing holds it but the second.
            assert_eq!(
                flow.world.owner.stored_qos0_open(session),
                between != Between::Ends
            );
        }
        flow.commit();
        assert!(!flow.world.owner.stored_qos0_open(session), "{between:?}");
        assert!(flow.publish(Qos::AtMostOnce, ASKED, b"live"));
        flow.run();
        let had = flow.frames.iter().filter(|frame| frame.0 == to);
        let had: Vec<_> = had.map(|frame| frame.1.as_slice()).collect();
        let expected: &[&[u8]] = match between {
            Between::Nothing => &[b"left", b"kept", b"live"],
            Between::Ends => &[],
            _ => &[b"kept", b"live"],
        };
        assert_eq!(had, expected, "{between:?}");
        assert_eq!(flow.value(), Some(&b"left"[..]), "{between:?}");
        assert_eq!((flow.in_flight(), flow.dropped), (0, 0), "{between:?}");
    }
}

/// The lane of a client that a second issue leaves out opens as it is issued:
/// nothing owes it a copy any more, and the message may wait long for its
/// answer.
#[test]
fn a_second_issue_opens_the_lane_of_who_it_leaves_out() {
    let mut flow = Flow::new();
    asks(&mut flow, 0);
    flow.commit();
    close_wide(&mut flow.world, 12);
    let _ = flow.world.drain();
    let left = flow.zero(b"left");
    flow.lane.clear();
    flow.fire(left);
    assert!(flow.offer(connect(13, b"p1-c"), None));
    assert!(flow.offer(product_settings(13, 8), None));
    assert!(flow.offer(unsubscribe(13, 9, TOPIC), None));
    flow.commit();
    assert!(flow.send(Qos::AtMostOnce, false, ASKED, b"live"));
    flow.read();
    let had = |flow: &Flow| flow.frames.iter().filter(|frame| frame.0 == 13).count();
    assert_eq!(had(&flow), 0, "behind the copy it may get");
    flow.fire(left);
    assert_eq!(flow.lane.len(), 1);
    flow.read();
    assert_eq!(had(&flow), 1);
}

/// A client that subscribes in the flow of two publishers, goes and comes back,
/// whatever the faults: between two of its SUBSCRIBE, it never gets a message
/// after a later one, and once the commands are decided, the last value it had is the stored
/// one. If its lane was closed at the SUBSCRIBE, the messages that waited there
/// come after what this brings, and those the store did not execute once more
/// behind them: each of the two parts is in order
/// (`a_subscribe_sent_again_passes_the_messages_that_wait_in_a_closed_lane`).
/// It goes when no message is on its way to it, which it would lose.
#[test]
fn whatever_the_faults_a_subscriber_ends_with_the_stored_value() {
    let (mut noted, mut closed_lanes) = (0, 0);
    for seed in 1..=300u64 {
        let mut random = Random(seed);
        let mut flow = if seed % 2 == 0 {
            Flow::in_pages()
        } else {
            Flow::new()
        };
        let mut subscribed = false;
        let mut to = 12;
        for turn in 0..60u8 {
            match random.below(9) {
                8 if flow.world.owner.pubsub.deliveries.is_empty()
                    && flow.world.owner.pubsub.qos0_holds.is_empty() =>
                {
                    close_wide(&mut flow.world, to);
                    let _ = flow.world.drain();
                    to += 1;
                    for _ in 0..random.below(3) {
                        flow.publish(Qos::AtMostOnce, ASKED, &[turn]);
                    }
                    assert!(flow.offer(connect(to, b"p1-c"), None));
                    assert!(flow.offer(product_settings(to, 8), None));
                }
                0..3 => {
                    let value = if random.below(4) == 0 {
                        vec![]
                    } else {
                        vec![turn]
                    };
                    flow.from = [CONN, 11][random.below(2)];
                    flow.publish(Qos::AtMostOnce, ASKED, &value);
                }
                3 => {
                    flow.offer(subscribe(to, u16::from(turn) + 1, ASKED), None);
                }
                4 | 5 if !flow.lane.is_empty() => {
                    flow.commit();
                }
                6 if !flow.lane.is_empty() => {
                    let done = flow.execute();
                    flow.answer(done, StoreOutcome::PendingOrUnknown);
                }
                _ => {
                    let waiting = flow.waiting();
                    if !waiting.is_empty() {
                        flow.fire(waiting[random.below(waiting.len())]);
                    }
                }
            }
            if flow.in_pages && random.below(3) == 0 {
                flow.read();
            }
            subscribed |= flow.world.owner.routes.len() > 2;
        }
        let live = flow.frames.iter().filter(|frame| !frame.2).count();
        flow.settle();
        flow.run();
        assert_eq!(flow.waiting(), [], "seed {seed}: one is not decided");
        if subscribed || flow.world.owner.routes.len() > 2 {
            let last = flow.frames.iter().rfind(|frame| frame.0 >= 12);
            let last = last.map(|frame| &frame.1).filter(|v| !v.is_empty());
            assert_eq!(flow.stored.get(ASKED), last, "seed {seed}");
        }
        if !flow.in_pages {
            let (mut from, mut waited) = (0, false);
            let end = flow.frames.len();
            for &(begin, after, closed) in flow.asked.iter().chain([&(end, end, false)]) {
                for again in [false, true] {
                    let had = flow.frames[from..begin].iter();
                    let had = had.filter(|(to, value, retain)| {
                        *to >= 12 && !value.is_empty() && (!waited || *retain == again)
                    });
                    assert!(had.is_sorted_by_key(|frame| frame.1[0]), "seed {seed}");
                }
                (from, waited) = (after, closed);
                closed_lanes += usize::from(closed);
            }
        }
        noted += flow.fenced.len().min(live);
    }
    assert!(noted > 100, "{noted}");
    assert!(closed_lanes > 20, "{closed_lanes}");
}

/// Two clients publish on one topic, at QoS 0 and 1, with RETAIN and without,
/// and the store refuses, or its answers are lost. The receivers, at QoS 0 from
/// the start, get the retained messages in the order of reception, whoever
/// published them, and those of each client as well. They end with the stored
/// value, if they had room for all that waits. Without it, what is left leaves
/// in the same order, and nothing stays (`EveryReaderEndsOnTheValue`,
/// `NeverBack`, `OneClientInOrder` and `NobodyWaitsForNothing`, in the model
/// `MRetainedValue`).
#[test]
fn whoever_publishes_a_receiver_ends_with_the_stored_value() {
    let (mut unknown, mut waited, mut short) = (0, 0, 0);
    for seed in 1..=400u64 {
        let mut random = Random(seed);
        let narrow = seed % 4 > 1;
        let accepting = if narrow {
            5 * pubsub::RECEIVER_BYTES
        } else {
            1 << 22
        };
        let world = burst_world_with(1 << 22, accepting, Qos::AtMostOnce);
        let mut flow = if seed % 2 == 0 {
            Flow::with_shards_of(world)
        } else {
            Flow::of(world)
        };
        // By value: its publisher, and whether it is retained.
        let mut published = BTreeMap::new();
        for turn in 1..=60u8 {
            match random.below(8) {
                0..4 => {
                    flow.from = [CONN, 11][random.below(2)];
                    let qos = [Qos::AtMostOnce, Qos::AtLeastOnce][random.below(2)];
                    let retained = random.below(3) > 0;
                    let before = flow.frames.len();
                    if flow.send(qos, retained, TOPIC, &[turn]) {
                        published.insert(vec![turn], (flow.from, retained));
                        let waits = qos == Qos::AtMostOnce && flow.frames.len() == before;
                        waited += usize::from(waits);
                    }
                }
                4 | 5 if !flow.lane.is_empty() => {
                    flow.commit();
                }
                6 if !flow.lane.is_empty() => {
                    let at_qos1 = flow.lane[0].1.recipe.get().admission().is_some();
                    if at_qos1 && random.below(3) == 0 {
                        flow.refuse();
                    } else {
                        let done = flow.execute();
                        flow.answer(done, StoreOutcome::PendingOrUnknown);
                        unknown += 1;
                    }
                }
                _ => {
                    let waiting = flow.waiting();
                    if !waiting.is_empty() {
                        flow.fire(waiting[random.below(waiting.len())]);
                    }
                }
            }
        }
        flow.settle();
        flow.run();
        assert_eq!(flow.waiting(), [], "seed {seed}: one is not decided");
        assert!(flow.world.owner.qos0_queues.is_settled(), "seed {seed}");
        assert!(narrow || flow.missed == 0, "seed {seed}");
        short += flow.missed;
        for to in [11, 12] {
            let had: Vec<_> = (flow.frames.iter())
                .filter(|(connection, _, _)| *connection == to)
                .map(|(_, value, _)| (value, published[value]))
                .collect();
            let states = had.iter().filter(|(_, (_, retained))| *retained);
            let states: Vec<_> = states.map(|(value, _)| *value).collect();
            assert!(states.is_sorted(), "seed {seed}, {to}: {states:?}");
            if flow.missed == 0 {
                let stored = flow.stored.get(TOPIC);
                assert_eq!(states.last().copied(), stored, "seed {seed}, {to}");
            }
            for client in [CONN, 11] {
                let its = had.iter().filter(|(_, (from, _))| *from == client);
                assert!(
                    its.is_sorted_by_key(|(value, _)| *value),
                    "seed {seed}, {client} to {to}"
                );
            }
        }
    }
    assert!(
        unknown > 1000 && waited > 1000 && short > 200,
        "{unknown} {waited} {short}"
    );
}

/// Two clients publish on one topic, at QoS 0 and 1, with RETAIN and without, the
/// store refuses or its answers are lost, and there may be little room. A client
/// at QoS 0 subscribes again at any moment, goes and comes back. Whatever it loses for
/// want of room, the messages come in the order they were published, and once the
/// commands are decided it ends with the stored value if that came as one of them.
/// If it lost nothing on its connection, it ends with it once it has subscribed.
#[test]
fn whoever_subscribes_again_ends_with_the_stored_value() {
    let (mut ended, mut again, mut short) = (0, 0, 0);
    for seed in 1..=300u64 {
        let mut random = Random(seed);
        let accepting = if seed % 2 == 0 {
            4 * pubsub::RECEIVER_BYTES
        } else {
            1 << 22
        };
        let mut flow = Flow::of(burst_world_with(1 << 22, accepting, Qos::AtMostOnce));
        for connection in [11, 12] {
            asks_at(&mut flow, connection, Qos::AtMostOnce, 0);
            flow.commit();
        }
        let mut to = 12;
        let mut retained = Vec::new();
        // What it had lost at its connection, and which SUBSCRIBE was the last.
        let mut connected = 0;
        let mut asked = Some(flow.asked.len());
        for turn in 1..=60u8 {
            match random.below(10) {
                0..4 => {
                    flow.from = [CONN, 11][random.below(2)];
                    let qos = [Qos::AtMostOnce, Qos::AtLeastOnce][random.below(2)];
                    let retain = random.below(4) > 0;
                    if flow.send(qos, retain, ASKED, &[turn]) && retain {
                        retained.push(vec![turn]);
                    }
                }
                4 | 5 if !flow.lane.is_empty() => {
                    flow.commit();
                }
                6 if !flow.lane.is_empty() => {
                    let done = flow.execute();
                    flow.answer(done, StoreOutcome::PendingOrUnknown);
                }
                7 => {
                    let before = flow.asked.len();
                    let packet = u16::from(turn) + 1;
                    if flow.offer(asking(to, packet, Qos::AtMostOnce, 0), None) {
                        asked = Some(before + 1);
                    }
                }
                8 if random.below(3) == 0
                    && flow.world.owner.pubsub.deliveries.is_empty()
                    && flow.world.owner.pubsub.qos0_holds.is_empty() =>
                {
                    close_wide(&mut flow.world, to);
                    let _ = flow.world.drain();
                    to += 1;
                    (connected, asked) = (flow.short_of(3), None);
                    for _ in 0..random.below(3) {
                        if flow.publish(Qos::AtMostOnce, ASKED, &[turn]) {
                            retained.push(vec![turn]);
                        }
                    }
                    assert!(flow.offer(connect(to, b"p1-c"), None));
                    assert!(flow.offer(product_settings(to, 8), None));
                }
                _ => {
                    let waiting = flow.waiting();
                    if !waiting.is_empty() {
                        flow.fire(waiting[random.below(waiting.len())]);
                    }
                }
            }
        }
        flow.settle();
        flow.run();
        assert_eq!(flow.waiting(), [], "seed {seed}: one is not decided");
        assert!(flow.world.owner.qos0_queues.is_settled(), "seed {seed}");
        again += flow.asked.len();
        let had = (flow.frames.iter())
            .filter(|(connection, value, _)| *connection == to && retained.contains(value));
        let had: Vec<_> = had.map(|(_, value, retain)| (value, retain)).collect();
        // RETAIN is set in what a SUBSCRIBE brings.
        let live = had.iter().filter(|(_, retain)| !**retain);
        let live: Vec<_> = live.map(|(value, _)| *value).collect();
        assert!(live.is_sorted(), "seed {seed}");
        let stored = flow.stored.get(ASKED);
        let whole = connected == flow.short_of(3);
        let subscribed = asked.is_some_and(|at| at <= flow.asked.len());
        if stored.is_some_and(|value| live.contains(&value)) || whole && subscribed {
            assert_eq!(had.last().map(|(value, _)| *value), stored, "seed {seed}");
            ended += 1;
            short += usize::from(!whole);
        }
    }
    assert!(
        ended > 200 && again > 1000 && short > 50,
        "{ended} {again} {short}"
    );
}

/// Messages, clears, faults and answers in any order: once the commands are
/// decided, the store holds the last value admitted on each topic.
#[test]
fn whatever_the_faults_the_last_retained_value_is_stored() {
    let topics = [TOPIC, b"p1/other"];
    let (mut second, mut outdated) = (0, 0);
    for seed in 1..=300u64 {
        let mut random = Random(seed);
        let mut flow = Flow::new();
        let mut admitted = Vec::new();
        for turn in 0..80u8 {
            match random.below(9) {
                8 => {
                    let packet = u16::from(turn) + 1;
                    let change = if random.below(2) == 0 {
                        subscribe(12, packet, ASKED)
                    } else {
                        unsubscribe(12, packet, ASKED)
                    };
                    flow.offer(change, None);
                }
                0..4 => {
                    let topic = random.below(2);
                    let qos = match random.below(3) {
                        0 => Qos::AtLeastOnce,
                        _ => Qos::AtMostOnce,
                    };
                    let value = if random.below(4) == 0 {
                        vec![]
                    } else {
                        vec![turn]
                    };
                    if flow.publish(qos, topics[topic], &value) {
                        admitted.push((flow.newest(), topic, qos, value));
                    }
                }
                4 | 5 if !flow.lane.is_empty() => {
                    flow.commit();
                }
                6 if !flow.lane.is_empty() => {
                    let done = flow.execute();
                    flow.answer(done, StoreOutcome::PendingOrUnknown);
                }
                _ => {
                    let waiting = flow.waiting();
                    if !waiting.is_empty() {
                        flow.fire(waiting[random.below(waiting.len())]);
                    }
                }
            }
        }
        flow.settle();
        assert_eq!(flow.waiting(), [], "seed {seed}: one is not decided");
        assert_eq!(flow.in_flight(), 0, "seed {seed}");
        // A fenced message at QoS 1 was refused to its publisher.
        admitted.retain(|(sent, _, qos, _)| *qos == Qos::AtMostOnce || !flow.fenced.contains(sent));
        for (topic, name) in topics.iter().enumerate() {
            let last = admitted.iter().rfind(|sent| sent.1 == topic);
            let last = last.map(|sent| &sent.3).filter(|value| !value.is_empty());
            assert_eq!(flow.stored.get(*name), last, "seed {seed}, topic {topic}");
        }
        second += flow.fenced.len();
        outdated += flow.dropped;
    }
    assert!(second > 100 && outdated > 10, "{second} {outdated}");
}

/// A small generator, so that a failure names its seed.
struct Random(u64);

impl Random {
    fn below(&mut self, bound: usize) -> usize {
        self.0 = self.0.wrapping_mul(0x5851_f42d_4c95_7f2d).wrapping_add(1);
        ((self.0 >> 33) as usize) % bound
    }
}
