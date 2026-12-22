//! The memory of the stored messages against a model that adds up every
//! message from scratch, on random histories, the same for every store.
//!
//! After each command the account of the store is what its messages, their
//! topics and properties, its retained values and its Wills take, counted one
//! by one (`accounts_match_what_is_held`), within the budget and its two
//! parts. A
//! message is refused for want of room exactly when what the state before it
//! holds, without what the command itself releases, leaves none.
use super::conformance::{
    INCARNATION, TOPIC, World, accounts_match_what_is_held, admission_in, altered, fixture_limits,
    open, operation_id, publication_id,
};
use super::durable::*;
use super::ownership_conformance::{DenyTopic, claim_of, open_command, purge_all};
use super::retained_conformance::{admitted, expiry};
use mqttiumd_contract::capacity::{
    BoundedVec, ExchangeSlots, PayloadBytes, ReceiptSlots, References, Resource,
};
use mqttiumd_contract::command::{
    AnnotatedPublication, ClaimedPublication, Command, ConsumeDelivery, Costs, DeliveryCause,
    FinishDelivery, FrozenRecipe, InlineClaim, PayloadRef, Recipe, Target,
};
use mqttiumd_contract::ids::{
    DeliveryId, LogicalOwnerId, OperationId, OutboundPacketId, PayloadId, PayloadSeq,
    PublicationId, RunEpoch, SessionId, StoreIncarnation,
};
use mqttiumd_contract::message_expiry::MessageExpiry;
use mqttiumd_contract::outcome::{RejectReason, StoreOutcome, StoreReply};
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::properties::PublishProperties;
use mqttiumd_contract::session::{
    SessionAction, SessionEndReason, SessionExpiry, SessionGuard, SessionLifecycle,
};
use mqttiumd_contract::will::{WillPublication, WillSpec, WillState};

/// Room for some forty small messages: every history fills it.
#[must_use]
pub fn limits() -> Limits {
    let mut limits = fixture_limits();
    limits.stored_bytes = 20 * 1024;
    limits.references = References::new(4_096);
    limits.exchange_slots = ExchangeSlots::new(4_096);
    limits.receipt_slots = ReceiptSlots::new(65_536);
    limits.max_targets_per_admission = 16;
    limits.max_sessions = 16;
    limits
}

/// Who holds a message, its publication without its payload, or the Will of a
/// session.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Holder<'a> {
    Recipient(SessionId),
    Exchange(SessionId),
    Retained(&'a [u8]),
    Will(OperationId),
}

/// What a state holds, counted message by message, but for the holders
/// `gone` names: in all, in retained messages, in Wills.
#[must_use]
pub fn taken(state: &DurableState, gone: &dyn Fn(Holder<'_>) -> bool) -> (u64, u64, u64) {
    let mut holders = std::collections::BTreeMap::<PayloadId, u64>::new();
    let mut publications = std::collections::BTreeSet::new();
    let length = |id: &PayloadId| state.payloads[id].bytes.len() as u64;
    let described = |id: &PublicationId| {
        let publication = &state.publications[id];
        publication.topic.len() as u64 + encoded(publication.properties.as_deref())
    };
    for (delivery, record) in &state.obligations {
        if !gone(Holder::Recipient(record.target)) {
            *holders
                .entry(state.publications[&delivery.publication].payload)
                .or_default() += 1;
            publications.insert(delivery.publication);
        }
    }
    for ((session, _), record) in &state.inbound {
        if !gone(Holder::Exchange(*session)) {
            publications.insert(record.publication);
        }
    }
    let mut retained = 0;
    for (topic, record) in &state.retained {
        if !gone(Holder::Retained(topic)) {
            let payload = state.publications[&record.publication].payload;
            *holders.entry(payload).or_default() += 1;
            publications.insert(record.publication);
            retained += length(&payload) + described(&record.publication) + 1_024;
        }
    }
    let wills: u64 = state
        .wills
        .iter()
        .filter(|(id, _)| !gone(Holder::Will(**id)))
        .map(|(_, will)| (will.spec.payload.len() + will.spec.topic.len()) as u64 + 1_024)
        .sum();
    let messages: u64 = holders
        .iter()
        .map(|(id, count)| length(id) + 1_024 + 256 * (count - 1))
        .sum();
    let described: u64 = publications.iter().map(described).sum();
    (messages + described + wills, retained, wills)
}

/// The length of properties as a store writes them.
fn encoded(properties: Option<&PublishProperties>) -> u64 {
    let mut bytes = Vec::new();
    if let Some(properties) = properties {
        properties
            .encode_canonical(&mut bytes)
            .expect("well formed");
    }
    bytes.len() as u64
}

/// What a command would add, for the room it needs.
#[derive(Default)]
struct Adds {
    all: u64,
    retained: u64,
    wills: u64,
}

struct Random(u64);

impl Random {
    /// SplitMix64.
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    fn below(&mut self, bound: usize) -> usize {
        (self.next() % bound as u64) as usize
    }
    fn one_of<T: Copy>(&mut self, items: &[T]) -> Option<T> {
        (!items.is_empty()).then(|| items[self.below(items.len())])
    }
}

/// How often a history met each thing it is there to meet.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct Met {
    pub committed: u32,
    pub refused_for_the_budget: u32,
    pub refused_for_the_retained: u32,
    pub refused_for_the_wills: u32,
    pub restarts: u32,
}

struct Run<'a, S> {
    w: World<S>,
    random: Random,
    sequence: u64,
    /// The publications of a replay take a range of identities each.
    replays: u64,
    seconds: u64,
    limits: Limits,
    reopen: &'a dyn Fn(S) -> S,
    met: Met,
    answers: Vec<(FrozenRecipe, Applied)>,
}

/// What a message of `length` bytes takes with its topic and its properties,
/// of `described` bytes, for `holders`. Without any, one that is not in an
/// exchange leaves nothing, and one that is, its topic and properties.
fn message(length: usize, described: u64, holders: u64, exchange: bool) -> u64 {
    match holders {
        0 if exchange => described,
        0 => 0,
        _ => length as u64 + described + 1_024 + 256 * (holders - 1),
    }
}

/// The topic of a retained message: each has its own length.
fn retained_topic(number: usize) -> String {
    format!("r/{number}{}", "/level".repeat(number % 7))
}

fn frozen(recipe: Recipe) -> Command {
    Command {
        recipe: FrozenRecipe::freeze(recipe).expect("well formed"),
        payload: None,
    }
}

/// More retained topics than fit half of the budget, and more clients with a
/// Will than fit an eighth.
const RETAINED: usize = 32;
const CLIENTS: usize = 6;
const NOBODY: &dyn Fn(Holder<'_>) -> bool = &|_| false;

impl<S: DurableStore> Run<'_, S> {
    fn state(&self) -> DurableState {
        self.w.store.snapshot().expect("snapshot")
    }

    fn payload(&mut self) -> Vec<u8> {
        let longest = [40, 40, 1_000][self.random.below(3)];
        vec![7; self.random.below(longest)]
    }

    /// `command` with properties, one time in three, and their length.
    fn annotated(&mut self, command: Command) -> (Command, u64) {
        if self.random.below(3) > 0 {
            return (command, 0);
        }
        let mut text = |longest| {
            let bytes = vec![b'p'; self.random.below(longest)];
            SharedBytes::copy_from(&bytes, longest).expect("fits")
        };
        let pairs: Vec<_> = (0..3).map(|_| (text(8), text(300))).collect();
        let kept = self.random.below(4);
        let properties = PublishProperties {
            payload_format_indicator: Some(1),
            correlation_data: (kept == 0).then(|| pairs[0].1.clone()),
            user_properties: std::sync::Arc::from(&pairs[..kept]),
            ..PublishProperties::default()
        };
        let mut canonical = Vec::new();
        command
            .recipe
            .get()
            .encode_canonical(&mut canonical)
            .expect("well formed");
        let bytes = encoded(Some(&properties));
        let inner = Recipe::decode_canonical(&canonical, 16, 1024).expect("well formed");
        let recipe = Recipe::AnnotatedPublication(AnnotatedPublication {
            inner: Box::new(inner),
            properties: std::sync::Arc::new(properties),
        });
        let command = Command {
            payload: command.payload,
            ..frozen(recipe)
        };
        (command, bytes)
    }

    /// Applies `command` and compares its answer with the room it had:
    /// `adds` over what `before` holds without the holders it ends.
    fn apply(
        &mut self,
        before: &DurableState,
        command: &Command,
        gone: &dyn Fn(Holder<'_>) -> bool,
        adds: &Adds,
    ) -> bool {
        let applied = self.w.store.apply(command);
        let (all, retained, wills) = taken(before, gone);
        let over = |held: u64, more: u64, most: u64| more > 0 && held + more > most;
        let short = [
            over(all, adds.all, self.limits.stored_bytes),
            over(retained, adds.retained, self.limits.stored_bytes / 2),
            over(wills, adds.wills, self.limits.stored_bytes / 8),
        ];
        let full =
            StoreOutcome::RejectedCertain(RejectReason::CapacityExceeded(Resource::PayloadBytes));
        let refused = applied.reply() == StoreReply::Outcome(full);
        assert_eq!(
            refused,
            short.contains(&true),
            "{applied:?}: {short:?} beside {:?}, {:?}",
            before.accounts,
            command.recipe.get()
        );
        self.answers.push((command.recipe.clone(), applied));
        self.met.committed += u32::from(applied.committed_now());
        self.met.refused_for_the_budget += u32::from(short[0]);
        self.met.refused_for_the_retained += u32::from(short[1]);
        self.met.refused_for_the_wills += u32::from(short[2]);
        applied.committed_now()
    }

    /// A command that adds nothing: never refused for want of room.
    fn ends(&mut self, before: &DurableState, command: &Command) -> bool {
        self.apply(before, command, NOBODY, &Adds::default())
    }

    fn recipients(&mut self, state: &DurableState) -> Vec<SessionId> {
        let mut sessions: Vec<SessionId> = state
            .sessions
            .iter()
            .filter(|(_, record)| record.state == SessionState::Active)
            .map(|(id, _)| *id)
            .collect();
        sessions.retain(|_| self.random.below(3) == 0);
        sessions
    }

    /// A message to some of the sessions, at QoS 1 or 2.
    fn admission(&mut self, state: &DurableState, targets: &[SessionId]) -> Command {
        let payload = self.payload();
        let qos = [Qos::AtLeastOnce, Qos::ExactlyOnce][self.random.below(2)];
        let packet = self.sequence as u16;
        let base = self.w.admission(self.sequence, packet, &payload, targets);
        let topic = vec![b't'; 1 + self.random.below(200)];
        let another = self.random.below(2) == 0;
        altered(&base, |admit| {
            if another {
                admit.topic = SharedBytes::copy_from(&topic, 256).expect("fits");
            }
            admit.qos = qos;
            admit.costs.exchange_slots = ExchangeSlots::new(u64::from(qos == Qos::ExactlyOnce));
            admit.route_revision = state.route_revision;
            for target in admit.targets.as_mut_slice() {
                target.session_revision = state.sessions[&target.session].revision;
            }
        })
    }

    fn publish(&mut self, before: &DurableState) {
        let targets = self.recipients(before);
        let command = self.admission(before, &targets);
        self.admit(before, command, targets.len() as u64);
    }

    /// Applies an admission for `holders`, with properties or none.
    fn admit(&mut self, before: &DurableState, command: Command, holders: u64) {
        let admission = command.recipe.get().admission().expect("an admission");
        let topic = admission.topic.len() as u64;
        let exchange = admission.qos == Qos::ExactlyOnce;
        let (command, properties) = self.annotated(command);
        let length = command.payload.as_ref().expect("a message").len();
        let adds = Adds {
            all: message(length, topic + properties, holders, exchange),
            ..Adds::default()
        };
        self.apply(before, &command, NOBODY, &adds);
    }

    /// One recipient at QoS 1, its delivery claimed with its admission.
    fn publish_claimed(&mut self, before: &DurableState) {
        let target = [self.w.b, self.w.c][self.random.below(2)];
        let packet = self.sequence as u16;
        let base = altered(&self.admission(before, &[target]), |admit| {
            admit.qos = Qos::AtLeastOnce;
            admit.costs.exchange_slots = ExchangeSlots::ZERO;
        });
        let mut canonical = Vec::new();
        base.recipe
            .get()
            .encode_canonical(&mut canonical)
            .expect("well formed");
        let Ok(Recipe::AdmitPublication(admission)) =
            Recipe::decode_canonical(&canonical, 16, 1024)
        else {
            panic!("not an admission");
        };
        let command = Command {
            payload: base.payload,
            ..frozen(Recipe::ClaimedPublication(ClaimedPublication {
                admission,
                claim: InlineClaim {
                    target_index: 0,
                    packet_id: OutboundPacketId::new(packet).expect("non-zero"),
                },
            }))
        };
        self.admit(before, command, 1);
    }

    /// A retained message, or an empty one that clears its topic, with a
    /// Message Expiry Interval or none.
    fn retain(&mut self, before: &DurableState) {
        let topic = retained_topic(self.random.below(RETAINED));
        let topic = topic.as_bytes();
        let payload = if self.random.below(5) == 0 {
            Vec::new()
        } else {
            self.payload()
        };
        let targets = &[self.w.b, self.w.c][..self.random.below(3)];
        let qos = [Qos::AtMostOnce, Qos::AtLeastOnce, Qos::ExactlyOnce][self.random.below(3)];
        let mut command = admitted(&self.w, self.sequence, topic, &payload, qos, targets);
        if self.random.below(3) == 0 {
            command = expiry::expiring(
                command,
                MessageExpiry {
                    observed: expiry::at(self.seconds),
                    interval: 1 + self.random.below(20) as u32,
                },
            );
        }
        let (command, properties) = self.annotated(command);
        let described = topic.len() as u64 + properties;
        let kept = u64::from(!payload.is_empty());
        let holders = kept + targets.len() as u64;
        let adds = Adds {
            all: message(payload.len(), described, holders, qos == Qos::ExactlyOnce),
            retained: message(payload.len(), described, kept, false),
            ..Adds::default()
        };
        self.apply(
            before,
            &command,
            &|holder| holder == Holder::Retained(topic),
            &adds,
        );
    }

    /// A subscription that has every retained message sent again.
    fn replay(&mut self, before: &DurableState) {
        let session = [self.w.b, self.w.c][self.random.below(2)];
        let first = self.replays;
        self.replays += mqttiumd_contract::retained::MAX_REPLAYS as u64;
        let now = expiry::at(self.seconds);
        let command = expiry::timed(
            super::retained_conformance::subscribe(
                &self.w,
                self.sequence,
                session,
                first,
                &[(b"r/#", Qos::AtLeastOnce, 0)],
            ),
            now,
        );
        // Each on the payload it shares, with a topic and properties of its
        // own.
        let served = before
            .retained
            .values()
            .map(|value| &before.publications[&value.publication])
            .filter(|publication| {
                publication
                    .expiry
                    .is_none_or(|expiry| expiry.deadline().expect("a deadline") > now.tick)
            })
            .map(|publication| {
                256 + publication.topic.len() as u64 + encoded(publication.properties.as_deref())
            });
        let adds = Adds {
            all: served.sum(),
            ..Adds::default()
        };
        self.apply(before, &command, NOBODY, &adds);
    }

    /// A delivery goes one step on: claimed, finished, or consumed.
    fn deliver(&mut self, before: &DurableState) {
        let held: Vec<DeliveryId> = before.obligations.keys().copied().collect();
        let Some(delivery) = self.random.one_of(&held) else {
            return;
        };
        let record = &before.obligations[&delivery];
        let command = if let Some(claimed) = before.outbound.get(&delivery) {
            frozen(Recipe::FinishDelivery(FinishDelivery {
                operation: operation_id(self.w.epoch, self.sequence),
                delivery,
                target: claimed.target,
                target_revision: claimed.target_revision,
                packet_id: claimed.packet_id,
                claim: claimed.claim,
            }))
        } else if record.qos == Qos::AtMostOnce {
            frozen(Recipe::ConsumeDelivery(ConsumeDelivery {
                operation: operation_id(self.w.epoch, self.sequence),
                delivery,
                target: record.target,
                target_revision: record.target_revision,
            }))
        } else {
            let packet = self.sequence as u16;
            claim_of(&self.w, self.sequence, delivery, record.target, packet)
        };
        self.ends(before, &command);
    }

    fn session(state: &DurableState, client: &[u8]) -> Option<(SessionId, SessionGuard, bool)> {
        state
            .sessions
            .iter()
            .find(|(_, record)| record.state == SessionState::Active && record.client_id == client)
            .map(|(id, record)| {
                (
                    *id,
                    SessionGuard {
                        session: *id,
                        opened_by: record.opened_by,
                    },
                    record.detached.is_none(),
                )
            })
    }

    /// A client connects, with a Will or not, on its session or a new one.
    fn connect(&mut self, before: &DurableState) {
        let client = format!("will-{}", self.random.below(CLIENTS));
        let client = client.as_bytes();
        // One Will of a client at a time: the broker waits for the last one.
        if before
            .wills
            .values()
            .any(|will| will.client_id.as_slice() == client)
        {
            return;
        }
        let found = Self::session(before, client);
        let clean = self.random.below(2) == 0;
        let will = (self.random.below(4) > 0).then(|| WillSpec {
            retain: self.random.below(2) == 0,
            qos: Qos::AtLeastOnce,
            topic: {
                let topic = retained_topic(self.random.below(RETAINED));
                SharedBytes::copy_from(topic.as_bytes(), 256).expect("fits")
            },
            payload: SharedBytes::copy_from(&self.payload(), 1_024).expect("fits"),
        });
        let taken = will.as_ref().map_or(0, |will| {
            message(will.payload.len(), will.topic.len() as u64, 1, false)
        });
        let command = open_command(
            self.w.epoch,
            self.sequence,
            client,
            Some(b"alice"),
            found.map(|(_, guard, _)| guard),
            clean,
            will,
        );
        let ended = found.filter(|_| clean).map(|(session, ..)| session);
        let adds = Adds {
            all: taken,
            wills: taken,
            ..Adds::default()
        };
        self.apply(
            before,
            &command,
            &|holder| {
                ended.is_some_and(|session| {
                    [Holder::Recipient(session), Holder::Exchange(session)].contains(&holder)
                })
            },
            &adds,
        );
    }

    /// A client leaves: its Will is to be published, or dropped; its
    /// session stays, or ends; or its user loses every right.
    fn disconnect(&mut self, before: &DurableState) {
        let client = format!("will-{}", self.random.below(CLIENTS));
        let client = client.as_bytes();
        let Some((session, guard, attached)) = Self::session(before, client) else {
            return;
        };
        // Its Will waits already, from the run before: it is published first.
        if before
            .wills
            .values()
            .any(|will| will.session == session && will.state == WillState::Pending)
        {
            return;
        }
        let action = match self.random.below(6) {
            0 => SessionAction::Close {
                guard,
                reason: SessionEndReason::PolicyRevoked,
            },
            1 => {
                self.w
                    .store
                    .admin(AdminCommand::DeleteSession { session })
                    .expect("an active session");
                return;
            }
            pick if attached => SessionAction::EndWill {
                guard,
                expiry: if pick == 2 {
                    SessionExpiry::OnDisconnect
                } else {
                    SessionExpiry::Never
                },
                observed_at: 0,
                publish: pick != 3,
            },
            _ => return,
        };
        let command = frozen(Recipe::SessionLifecycle(SessionLifecycle {
            operation: operation_id(self.w.epoch, self.sequence),
            action,
        }));
        self.ends(before, &command);
    }

    /// A Will that waits becomes a message.
    fn publish_will(&mut self, before: &DurableState) {
        let waiting: Vec<OperationId> = before
            .wills
            .iter()
            .filter(|(_, will)| will.state == WillState::Pending)
            .map(|(id, _)| *id)
            .collect();
        let Some(id) = self.random.one_of(&waiting) else {
            return;
        };
        let spec = &before.wills[&id].spec;
        let targets = self.recipients(before);
        let publication = publication_id(self.w.epoch, self.sequence);
        let kept = u64::from(spec.retain && !spec.payload.is_empty());
        let holders = kept + targets.len() as u64;
        let payload = PayloadRef {
            id: PayloadId::new(
                INCARNATION,
                self.w.epoch,
                LogicalOwnerId::new(0),
                PayloadSeq::new(self.sequence),
            ),
            length: PayloadBytes::new(spec.payload.len() as u64),
        };
        let recipients: Vec<Target> = targets
            .iter()
            .zip(0u32..)
            .map(|(session, index)| Target {
                session: *session,
                session_revision: before.sessions[session].revision,
                delivery: DeliveryId { publication, index },
                effective_qos: Qos::AtLeastOnce,
                cause: DeliveryCause::LiveExact,
            })
            .collect();
        let command = Command {
            payload: Some(spec.payload.clone()),
            ..frozen(Recipe::WillPublication(WillPublication {
                operation: operation_id(self.w.epoch, self.sequence),
                will: id,
                publication,
                route_revision: before.route_revision,
                topic: spec.topic.clone(),
                payload,
                costs: Costs {
                    payload_bytes: payload.length,
                    references: References::new(holders),
                    exchange_slots: ExchangeSlots::ZERO,
                    receipt_slots: ReceiptSlots::new(1),
                },
                targets: BoundedVec::from_slice(&recipients, 16).expect("fits"),
                live_retain: spec
                    .retain
                    .then_some(mqttiumd_contract::retained::RetainMask::EMPTY),
            }))
        };
        let topic = spec.retain.then_some(spec.topic.as_slice());
        let described = spec.topic.len() as u64;
        let adds = Adds {
            all: message(spec.payload.len(), described, holders, false),
            retained: message(spec.payload.len(), described, kept, false),
            ..Adds::default()
        };
        self.apply(
            before,
            &command,
            &|holder| {
                holder == Holder::Will(id)
                    || topic.is_some_and(|topic| holder == Holder::Retained(topic))
            },
            &adds,
        );
    }

    /// Time passes, and what expired is removed.
    fn expire(&mut self) {
        self.seconds += self.random.below(8) as u64;
        self.clock();
        let mut after = None;
        loop {
            let page = self
                .w
                .store
                .expire_messages(expiry::at(self.seconds), after, 4)
                .expect("an expiry page");
            if !page.more {
                return;
            }
            after = page.next;
        }
    }

    fn clock(&mut self) {
        let now = expiry::at(self.seconds);
        let expected = self.state().session_clock;
        self.w
            .store
            .checkpoint_session_clock(
                expected,
                SessionClockReading {
                    domain: now.domain,
                    tick: now.tick,
                },
            )
            .expect("a clock checkpoint");
    }

    fn step(mut self) -> Self {
        self.sequence += 1;
        let before = self.state();
        // Every other hundred steps publishes nothing new: the queues empty,
        // and the retained values and the Wills reach their own share.
        let published = 35 * usize::from(self.sequence / 100 % 2 == 1);
        match published + self.random.below(100 - published) {
            0..=24 => self.publish(&before),
            25..=34 => self.publish_claimed(&before),
            35..=49 => self.retain(&before),
            50..=53 => self.replay(&before),
            54..=73 => self.deliver(&before),
            74..=81 => self.connect(&before),
            82..=88 => self.disconnect(&before),
            89..=94 => self.publish_will(&before),
            95..=96 => self.expire(),
            97 => {
                purge_all(&mut self.w.store, &DenyTopic(TOPIC), &PurgeScope::All, 2);
            }
            _ => {
                // A stop and a start. What the next one does with the Wills
                // still armed is the broker's: here they wait.
                let store = (self.reopen)(self.w.store);
                self.w.store = store;
                let after = self.state();
                assert_eq!(
                    after.accounts, before.accounts,
                    "a restart moved the account"
                );
                assert_eq!(after.payloads, before.payloads);
                self.w.epoch = open(&mut self.w.store);
                self.clock();
                self.met.restarts += 1;
            }
        }
        let after = self.state();
        assert_eq!(accounts_match_what_is_held(&after), Ok(()));
        let (all, retained, wills) = taken(&after, NOBODY);
        assert_eq!(after.accounts.stored_bytes(), all);
        assert!(all <= self.limits.stored_bytes);
        assert!(retained <= self.limits.stored_bytes / 2);
        assert!(wills <= self.limits.stored_bytes / 8);
        self
    }
}

/// One random history of `steps` commands from `seed`, with restarts through
/// `reopen`. Returns the state it ends in, the answers and what it met: the
/// same for every store.
pub fn a_history<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
    reopen: &dyn Fn(S) -> S,
    seed: u64,
    steps: usize,
) -> (DurableState, Vec<(FrozenRecipe, Applied)>, Met) {
    let limits = limits();
    let mut run = Run {
        w: World::with_limits(make, limits),
        random: Random(seed),
        sequence: 0,
        replays: 1 << 32,
        seconds: 0,
        limits,
        reopen,
        met: Met::default(),
        answers: Vec::new(),
    };
    run.clock();
    for _ in 0..steps {
        run = run.step();
    }
    (run.state(), run.answers, run.met)
}

/// Histories long enough to meet every refusal, each compared with the one
/// the deterministic store makes of the same commands.
pub fn all<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
    reopen: &dyn Fn(S) -> S,
    steps: usize,
) {
    for seed in 1..=2 {
        let (state, answers, met) = a_history(make, reopen, seed, steps);
        let (expected, others, _) = a_history(&MemoryStore::create, &|store| store, seed, steps);
        for (number, (answer, other)) in answers.iter().zip(&others).enumerate() {
            assert_eq!(answer, other, "seed {seed}, command {number}");
        }
        assert_eq!(state, expected, "seed {seed}");
        for (what, times) in [
            ("commits", met.committed),
            ("refusals for the budget", met.refused_for_the_budget),
            ("refusals for the retained", met.refused_for_the_retained),
            ("refusals for the Wills", met.refused_for_the_wills),
            ("restarts", met.restarts),
        ] {
            assert!(times > 0, "seed {seed} met no {what}: {met:?}");
        }
    }
}

/// Opens again a store that was closed, given if it is still open, under the
/// limits of another run.
pub type Reopen<'a, S> = &'a dyn Fn(Option<S>, RunLimits) -> Result<S, OverLimit>;

/// A store made under one budget opens under another when what it holds fits
/// it, and keeps what it answered; otherwise it does not open, the refusal
/// says by how much, and it opens again under the first.
pub fn another_budget<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
    reopen: Reopen<'_, S>,
) {
    const PAYLOAD: [u8; 100] = [7; 100];
    let each = message_bytes(1, (PAYLOAD.len() + TOPIC.len()) as u64);
    let budget = |messages: u64| Limits {
        stored_bytes: messages * each,
        ..limits()
    };
    let full = StoreReply::Outcome(StoreOutcome::RejectedCertain(
        RejectReason::CapacityExceeded(Resource::PayloadBytes),
    ));
    let mut w = World::with_limits(make, budget(3));
    let (first, producer, b, c) = (w.epoch, w.producer, w.b, w.c);
    let admit = |store: &mut S, epoch: RunEpoch, n: u16, to: SessionId| {
        let routes = store.snapshot().unwrap().route_revision;
        store.apply(&admission_in(
            epoch,
            routes,
            producer,
            n.into(),
            n,
            &PAYLOAD,
            &[to],
        ))
    };
    for n in 1..=3 {
        assert!(admit(&mut w.store, first, n, b).committed_now(), "{n}");
    }
    assert_eq!(admit(&mut w.store, first, 4, b).reply(), full);
    let before = w.store.snapshot().unwrap();

    // More room: what was refused stays so, what is new is admitted.
    let mut store = reopen(Some(w.store), budget(4).into()).expect("it holds less");
    let second = open(&mut store);
    let state = store.snapshot().unwrap();
    assert_eq!(state.limits, budget(4));
    assert_eq!(state.accounts, before.accounts);
    assert_eq!(state.payloads, before.payloads);
    assert_eq!(state.obligations, before.obligations);
    assert_eq!(state.operations, before.operations);
    assert_eq!(admit(&mut store, first, 4, b).reply(), full);
    assert!(admit(&mut store, second, 5, b).committed_now());
    assert_eq!(admit(&mut store, second, 6, b).reply(), full);
    let before = store.snapshot().unwrap();

    // One byte less than what it holds.
    let less = Limits {
        stored_bytes: 4 * each - 1,
        ..limits()
    };
    let refused = reopen(Some(store), less.into()).err();
    assert_eq!(
        refused,
        Some(OverLimit {
            limit: "stored_bytes",
            held: 4 * each,
            allowed: 4 * each - 1,
        })
    );
    let mut store = reopen(None, budget(4).into()).expect("under the limits it had");
    assert_eq!(store.snapshot().unwrap(), before);

    // Under the least that leaves room for one, once those left with the
    // session that held them: their exchanges keep their topics.
    store
        .admin(AdminCommand::DeleteSession { session: b })
        .unwrap();
    let least = Limits {
        stored_bytes: each + 4 * TOPIC.len() as u64,
        ..limits()
    };
    let mut store = reopen(Some(store), least.into()).expect("it holds no message");
    let third = open(&mut store);
    assert!(admit(&mut store, third, 7, c).committed_now());
    assert_eq!(admit(&mut store, third, 8, c).reply(), full);
    let store = reopen(Some(store), least.into()).expect("it holds one message");
    let state = store.snapshot().unwrap();
    assert_eq!(state.accounts.stored_bytes(), least.stored_bytes);
    assert_eq!(accounts_match_what_is_held(&state), Ok(()));
}
