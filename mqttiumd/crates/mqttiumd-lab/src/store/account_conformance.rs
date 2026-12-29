//! The memory of the stored messages against a model that adds up every
//! message from scratch, on random histories, the same for every store.
//!
//! After each command the account of the store is what its messages, their
//! topics and properties, its retained values and its Wills take, counted one
//! by one (`accounts_match_what_is_held`), within the limit they share. A
//! message is refused for want of room exactly when what the state before it
//! holds, without what the command itself releases, leaves none. A retained
//! one at QoS 0 is not refused then: it loses its copies, or its value too.
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

use super::conformance::{
    INCARNATION, TOPIC, World, accounts_match_what_is_held, admission_in, altered, budget_for,
    fixture_limits, message_bytes, on_every_processor, open, operation_id, publication_id,
};
use super::durable::*;
use super::identifiers_conformance::{asking, held, identified, length_of};
use super::ownership_conformance::{DenyTopic, claim_of, open_command, opened, purge_all};
use super::replay_conformance::assert_same_after_a_restart;
use super::retained_conformance::{admitted, expiry, subscribe};
use mqttiumd_contract::capacity::{
    BoundedVec, ExchangeSlots, PayloadBytes, ReceiptSlots, References, Resource,
};
use mqttiumd_contract::command::{
    AnnotatedPublication, ClaimedPublication, Command, ConsumeDelivery, Costs, DeliveryCause,
    FinishDelivery, FrozenRecipe, InlineClaim, LAST_KIND, PayloadRef, Recipe, Target,
};
use mqttiumd_contract::ids::{
    DeliveryId, LogicalOwnerId, OperationId, OutboundPacketId, PayloadId, PayloadSeq,
    PublicationId, RunEpoch, SessionId, StoreIncarnation,
};
use mqttiumd_contract::message_expiry::{MessageExpiry, MessageTime};
use mqttiumd_contract::outcome::{CommitFacts, RejectReason, StoreOutcome, StoreReply};
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::properties::{PublishProperties, UserProperties};
use mqttiumd_contract::replay_page::{PAGE_SIZE, ReplayPage};
use mqttiumd_contract::session::{
    SessionAction, SessionEndReason, SessionExpiry, SessionGuard, SessionLifecycle,
};
use mqttiumd_contract::subscription_id::MAX_SUBSCRIPTION_ID;
use mqttiumd_contract::will::{WillIntent, WillProperties, WillPublication, WillSpec, WillState};

/// Room for some twenty small messages, and as many recipients: every history
/// fills both.
#[must_use]
pub fn limits() -> Limits {
    let mut limits = fixture_limits();
    limits.budget = Budget::of(26 * MESSAGE_BYTES);
    limits.references = Shares::of(RECIPIENTS);
    limits.exchange_slots = ExchangeSlots::new(4_096);
    limits.receipt_slots = ReceiptLimit::of(65_536);
    limits.max_targets_per_admission = 16;
    limits.max_sessions = 16;
    limits
}

const RECIPIENTS: u64 = 24;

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
/// `gone` names.
#[must_use]
pub fn taken(state: &DurableState, gone: &dyn Fn(Holder<'_>) -> bool) -> Taken {
    let mut holders = BTreeMap::<PayloadId, u64>::new();
    let mut publications = BTreeSet::new();
    let length = |id: &PayloadId| state.payloads[id].bytes.len() as u64;
    let described = |id: &PublicationId| {
        let publication = &state.publications[id];
        publication.topic.len() as u64 + encoded(publication.properties.as_deref())
    };
    let mut identifiers = 0;
    for (delivery, record) in &state.obligations {
        if !gone(Holder::Recipient(record.target)) {
            *holders
                .entry(state.publications[&delivery.publication].payload)
                .or_default() += 1;
            publications.insert(delivery.publication);
            let ids = state.identifiers.get(delivery);
            identifiers += held(ids.map_or(0, |ids| ids.as_block().len() as u64));
        }
    }
    for ((session, _), record) in &state.inbound {
        if !gone(Holder::Exchange(*session)) {
            publications.insert(record.publication);
        }
    }
    let mut retained = 0;
    let mut producers = 0;
    for (topic, record) in &state.retained {
        if !gone(Holder::Retained(topic)) {
            let payload = state.publications[&record.publication].payload;
            *holders.entry(payload).or_default() += 1;
            publications.insert(record.publication);
            let producer = named(&record.producer_client_id, record.producer_owner.as_deref());
            retained +=
                length(&payload) + described(&record.publication) + producer + MESSAGE_BYTES;
            producers += producer;
        }
    }
    let wills = state
        .wills
        .iter()
        .filter(|(id, _)| !gone(Holder::Will(**id)))
        .map(|(_, will)| {
            let owner = will.owner.as_ref().map(SharedBytes::as_slice);
            let properties = will.spec.properties.message_len();
            (will.spec.payload.len() + will.spec.topic.len() + properties) as u64
                + named(will.client_id.as_slice(), owner)
                + MESSAGE_BYTES
        });
    let messages: u64 = holders
        .iter()
        .map(|(id, count)| length(id) + MESSAGE_BYTES + RECIPIENT_BYTES * (count - 1))
        .sum();
    let described: u64 = publications.iter().map(described).sum();
    Taken {
        messages: messages + described + producers + identifiers,
        recipients: holders.values().sum(),
        retained,
        wills: wills.clone().count() as u64,
        will_bytes: wills.sum(),
    }
}

/// The length of a ClientID and of a user: a Will keeps those of its client,
/// a retained message those of the client that sent it.
fn named(client: &[u8], user: Option<&[u8]>) -> u64 {
    (client.len() + user.map_or(0, <[u8]>::len)) as u64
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

/// What a state holds, and what a command would add to it: the bytes of its
/// messages, of the retained ones and of its Wills, those who hold a message,
/// and the Wills.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct Taken {
    pub messages: u64,
    pub recipients: u64,
    pub retained: u64,
    pub wills: u64,
    pub will_bytes: u64,
}

impl Taken {
    fn and(self, more: Self) -> Self {
        Self {
            messages: self.messages + more.messages,
            recipients: self.recipients + more.recipients,
            retained: self.retained + more.retained,
            wills: self.wills + more.wills,
            will_bytes: self.will_bytes + more.will_bytes,
        }
    }
}

pub(super) struct Random(pub(super) u64);

impl Random {
    /// SplitMix64.
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    pub(super) fn below(&mut self, bound: usize) -> usize {
        (self.next() % bound as u64) as usize
    }
    pub(super) fn one_of<T: Copy>(&mut self, items: &[T]) -> Option<T> {
        (!items.is_empty()).then(|| items[self.below(items.len())])
    }
}

/// How often a history met each thing it is there to meet.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct Met {
    pub committed: u32,
    pub refused_for_the_messages: u32,
    pub refused_for_the_retained: u32,
    pub refused_for_the_wills: u32,
    pub refused_for_the_recipients: u32,
    /// Messages that Wills became, in the place of those Wills: there was no
    /// room for them among the others.
    pub in_the_place_of_a_will: u32,
    /// Retained messages at QoS 0 kept without their copies, and those of
    /// which nothing was kept.
    pub without_its_copies: u32,
    pub discarded: u32,
    /// Pages served while the store kept values that their topics had.
    pub pages_with_values_kept: u32,
    /// Copies that had Subscription Identifiers, and left.
    pub identifiers_given_back: u32,
    pub restarts: u32,
    /// Those that found several copies of a message for one session: a PUBLISH,
    /// a retained message and a Will.
    pub restarts_with_several_copies: u32,
}

struct Run<'a, S> {
    w: World<S>,
    random: Random,
    sequence: u64,
    /// The publications of a page take a range of identities each.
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
        _ => length as u64 + described + MESSAGE_BYTES + RECIPIENT_BYTES * (holders - 1),
    }
}

/// A client that may have a Will, and its user: each has its own length.
fn client(number: usize) -> (Vec<u8>, Option<Vec<u8>>) {
    let name = format!("will-{number}{}", "/device".repeat(9 * number));
    let user = (!number.is_multiple_of(3)).then(|| b"alice".repeat(8 * number));
    (name.into_bytes(), user)
}

/// The sessions that may receive a message.
fn active(state: &DurableState) -> Vec<SessionId> {
    let sessions = state.sessions.iter();
    sessions
        .filter(|(_, record)| record.state == SessionState::Active)
        .map(|(id, _)| *id)
        .collect()
}

/// What a retained message takes with its copies for `targets` sessions, and
/// the names of its `producer` (`named`).
fn kept(length: usize, described: u64, producer: u64, targets: usize, qos: Qos) -> Taken {
    let value = u64::from(length > 0);
    let producer = value * producer;
    let holders = value + targets as u64;
    Taken {
        messages: message(length, described, holders, qos == Qos::ExactlyOnce) + producer,
        recipients: holders,
        retained: message(length, described, value, false) + producer,
        ..Taken::default()
    }
}

/// What the message of `will` takes for `targets` sessions, without
/// identifiers.
fn published(will: &WillIntent, targets: usize) -> Taken {
    let spec = &will.spec;
    let value = u64::from(spec.retain && !spec.payload.is_empty());
    let holders = value + targets as u64;
    let owner = will.owner.as_ref().map(SharedBytes::as_slice);
    let producer = value * named(will.client_id.as_slice(), owner);
    let described = (spec.topic.len() + spec.properties.message_len()) as u64;
    Taken {
        messages: message(spec.payload.len(), described, holders, false) + producer,
        recipients: holders,
        retained: message(spec.payload.len(), described, value, false) + producer,
        ..Taken::default()
    }
}

/// Whether a session has several copies of a PUBLISH, of a retained message and
/// of a Will in `state`: `producer` sends all the messages but the Wills.
fn has_several_copies(state: &DurableState, producer: SessionId) -> bool {
    let mut copies = std::collections::BTreeMap::<_, u32>::new();
    for (delivery, record) in &state.obligations {
        *copies
            .entry((record.target, delivery.publication))
            .or_default() += 1;
    }
    let several = |will: bool, retained: Option<bool>| {
        copies.iter().any(|((_, id), count)| {
            let message = &state.publications[id];
            *count > 1
                && (message.source != producer) == will
                && retained.is_none_or(|retained| message.retain == retained)
        })
    };
    several(false, Some(false)) && several(false, Some(true)) && several(true, None)
}

/// The topic of a retained message: each has its own length.
fn retained_topic(number: usize) -> String {
    format!("r/{number}{}", "/level".repeat(number % 7))
}

fn frozen(recipe: Recipe) -> Command {
    Command {
        recipe: FrozenRecipe::freeze(recipe).expect("well formed"),
        payload: None,
        digest: None,
    }
}

/// The end of a delivery `claimed` for its receiver.
pub(super) fn finish_of(
    operation: OperationId,
    delivery: DeliveryId,
    claimed: &OutboundRecord,
) -> Command {
    frozen(Recipe::FinishDelivery(FinishDelivery {
        operation,
        delivery,
        target: claimed.target,
        target_revision: claimed.target_revision,
        packet_id: claimed.packet_id,
        claim: claimed.claim,
    }))
}

/// The end of a connection, whose Will is to be published or dropped.
#[must_use]
pub fn end_will(
    operation: OperationId,
    guard: SessionGuard,
    expiry: SessionExpiry,
    publish: bool,
) -> Command {
    frozen(Recipe::SessionLifecycle(SessionLifecycle {
        operation,
        action: SessionAction::EndWill {
            guard,
            expiry,
            observed_at: 0,
            publish,
        },
    }))
}

/// The message of the Will `id` that waits in `state`, for `targets`.
#[must_use]
pub fn will_message(
    state: &DurableState,
    epoch: RunEpoch,
    sequence: u64,
    id: OperationId,
    targets: &[SessionId],
) -> Command {
    let spec = &state.wills[&id].spec;
    // At the instant it is due.
    let due = match state.wills[&id].state {
        WillState::Due(at) => at,
        WillState::Armed => 0,
    };
    let publication = publication_id(epoch, sequence);
    let kept = u64::from(spec.retain && !spec.payload.is_empty());
    let payload = PayloadRef {
        id: PayloadId::new(
            INCARNATION,
            epoch,
            LogicalOwnerId::new(0),
            PayloadSeq::new(sequence),
        ),
        length: PayloadBytes::new(spec.payload.len() as u64),
    };
    let recipients: Vec<Target> = targets
        .iter()
        .zip(0u32..)
        .map(|(session, index)| Target {
            session: *session,
            session_revision: state.sessions[session].revision,
            delivery: DeliveryId { publication, index },
            effective_qos: Qos::AtLeastOnce,
            cause: DeliveryCause::LiveExact,
        })
        .collect();
    Command {
        payload: Some(spec.payload.clone()),
        ..frozen(Recipe::WillPublication(WillPublication {
            operation: operation_id(epoch, sequence),
            will: id,
            publication,
            route_revision: state.route_revision,
            topic: spec.topic.clone(),
            payload,
            costs: Costs {
                payload_bytes: payload.length,
                references: References::new(kept + targets.len() as u64),
                exchange_slots: ExchangeSlots::ZERO,
                receipt_slots: ReceiptSlots::new(1),
            },
            targets: BoundedVec::from_slice(&recipients, 64).expect("fits"),
            live_retain: spec
                .retain
                .then_some(mqttiumd_contract::retained::RetainMask::EMPTY),
            now: MessageTime { logical: due },
        }))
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

    /// Some properties, one time in three.
    fn properties(&mut self) -> Option<PublishProperties> {
        if self.random.below(3) > 0 {
            return None;
        }
        let mut text = |longest| {
            let bytes = vec![b'p'; self.random.below(longest)];
            SharedBytes::copy_from(&bytes, longest).expect("fits")
        };
        let pairs: Vec<_> = (0..3).map(|_| (text(8), text(300))).collect();
        let kept = self.random.below(4);
        Some(PublishProperties {
            payload_format_indicator: Some(1),
            correlation_data: (kept == 0).then(|| pairs[0].1.clone()),
            user_properties: UserProperties::from_pairs(pairs[..kept].iter().cloned())
                .expect("short"),
            ..PublishProperties::default()
        })
    }

    /// `command` with properties, one time in three, and their length.
    fn annotated(&mut self, command: Command) -> (Command, u64) {
        let Some(properties) = self.properties() else {
            return (command, 0);
        };
        let mut canonical = Vec::new();
        command
            .recipe
            .get()
            .encode_canonical(&mut canonical)
            .expect("well formed");
        let bytes = encoded(Some(&properties));
        let inner = Recipe::decode_up_to(LAST_KIND, &canonical, 16, 1024).expect("well formed");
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

    /// `command`, the admission of a message for `targets` receivers, with
    /// identifiers for some of them one time in two, and what those take.
    fn identified(&mut self, command: Command, targets: usize) -> (Command, u64) {
        let mut ids = Vec::new();
        let mut bytes = 0;
        for place in 0..targets * self.random.below(2) {
            let numbers: Vec<_> = (0..self.random.below(4))
                .map(|_| [1, 128, 65_536, MAX_SUBSCRIPTION_ID][self.random.below(4)])
                .collect();
            bytes += held(length_of(&numbers));
            ids.extend(numbers.into_iter().map(|number| (place as u32, number)));
        }
        (identified(command, &ids), bytes)
    }

    /// Applies `command` and compares its answer with the room it had:
    /// `adds` over what `before` holds without the holders it ends. `will`:
    /// it is the message of a Will.
    fn apply(
        &mut self,
        before: &DurableState,
        command: &Command,
        gone: &dyn Fn(Holder<'_>) -> bool,
        adds: &Taken,
        will: bool,
    ) -> bool {
        let applied = self.w.store.apply(command);
        let held = taken(before, NOBODY);
        let left = taken(before, gone);
        let over = |before: u64, after: u64, most: u64| after > before && after > most;
        // Seven eighths of a limit are for the messages, one is for the
        // Wills, and the whole is for the messages of the Wills.
        let shared = |limit: u64, before: (u64, u64), after: (u64, u64)| {
            let messages = over(before.0, after.0, limit - limit / 8);
            [
                messages && !will || over(before.0 + before.1, after.0 + after.1, limit),
                over(before.1, after.1, limit / 8),
                messages,
            ]
        };
        // What there is no room for, and what a Will makes room for.
        let limits = self.limits;
        let judged = |adds: &Taken| {
            let after = left.and(*adds);
            let [messages, wills, first] = shared(
                limits.budget.stored,
                (held.messages, held.will_bytes),
                (after.messages, after.will_bytes),
            );
            let [recipients, count, second] = shared(
                limits.references.whole,
                (held.recipients, held.wills),
                (after.recipients, after.wills),
            );
            let retained = over(held.retained, after.retained, limits.budget.stored / 2);
            let short = if messages || wills || retained {
                Some(Resource::PayloadBytes)
            } else {
                (recipients || count).then_some(Resource::References)
            };
            (short, [messages, wills, retained, first || second])
        };
        let (short, [messages, wills, retained, in_the_place_of_a_will]) = judged(adds);
        let refusal = |resource| {
            StoreReply::Outcome(StoreOutcome::RejectedCertain(
                RejectReason::CapacityExceeded(resource),
            ))
        };
        if let (Some(_), Some(message)) = (short, command.recipe.get().retained_qos0()) {
            let alone = Taken {
                messages: adds.retained,
                retained: adds.retained,
                recipients: 1,
                ..Taken::default()
            };
            let value = message.payload.length.get() > 0 && judged(&alone).0.is_none();
            let facts = CommitFacts::RetainedQos0Short {
                publication: message.publication,
                value,
            };
            assert_eq!(applied, Applied::committed(facts), "{held:?}, {adds:?}");
            self.met.without_its_copies += u32::from(value);
            self.met.discarded += u32::from(!value);
        } else {
            let refused = [Resource::PayloadBytes, Resource::References]
                .into_iter()
                .find(|resource| applied.reply() == refusal(*resource));
            assert_eq!(
                refused,
                short,
                "{applied:?}: {held:?}, {left:?}, then {adds:?}, {:?}",
                command.recipe.get()
            );
        }
        let committed = applied.committed_now();
        if let (true, None) = (committed, command.recipe.get().identifiers()) {
            let left = (before.identifiers.len()).saturating_sub(self.state().identifiers.len());
            self.met.identifiers_given_back += left as u32;
        }
        self.answers.push((command.recipe.clone(), applied));
        self.met.committed += u32::from(committed);
        self.met.refused_for_the_messages += u32::from(messages);
        self.met.refused_for_the_retained += u32::from(retained);
        self.met.refused_for_the_wills += u32::from(wills);
        self.met.refused_for_the_recipients += u32::from(short == Some(Resource::References));
        self.met.in_the_place_of_a_will += u32::from(committed && in_the_place_of_a_will);
        committed
    }

    /// A command that adds nothing: never refused for want of room.
    fn ends(&mut self, before: &DurableState, command: &Command) -> bool {
        self.apply(before, command, NOBODY, &Taken::default(), false)
    }

    /// Some of the sessions, twice for two copies.
    fn recipients(&mut self, state: &DurableState) -> Vec<SessionId> {
        let mut to = Vec::new();
        for session in active(state) {
            let copies = [0, 0, 0, 0, 1, 2][self.random.below(6)];
            to.extend(std::iter::repeat_n(session, copies));
        }
        to.truncate(self.limits.max_targets_per_admission);
        to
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
        let (command, identifiers) = self.identified(command, holders as usize);
        let length = command.payload.as_ref().expect("a message").len();
        let adds = Taken {
            messages: message(length, topic + properties, holders, exchange) + identifiers,
            recipients: holders,
            ..Taken::default()
        };
        self.apply(before, &command, NOBODY, &adds, false);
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
        let (b, c) = (self.w.b, self.w.c);
        let (few, twice) = ([b, c], [b, b, c]);
        let targets = [&few[..0], &few[..1], &few, &twice][self.random.below(4)];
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
        if qos != Qos::AtMostOnce && !targets.is_empty() && self.random.below(2) == 0 {
            command = expiry::claiming(command, &[(0, self.sequence as u16)]);
        }
        let (command, properties) = self.annotated(command);
        let (command, identifiers) = self.identified(command, targets.len());
        let described = topic.len() as u64 + properties;
        let producer = self.producer(before);
        let mut adds = kept(payload.len(), described, producer, targets.len(), qos);
        adds.messages += identifiers;
        self.replace(before, topic, &command, &adds);
    }

    /// The names that a retained message of the producer keeps.
    fn producer(&self, before: &DurableState) -> u64 {
        let session = &before.sessions[&self.w.producer];
        named(&session.client_id, session.owner.as_deref())
    }

    /// Applies a retained message, which takes the place of the one before it
    /// on `topic`.
    fn replace(
        &mut self,
        before: &DurableState,
        topic: &[u8],
        command: &Command,
        adds: &Taken,
    ) -> bool {
        self.apply(
            before,
            command,
            &|holder| holder == Holder::Retained(topic),
            adds,
            false,
        )
    }

    /// The page of a subscription that has every retained message sent again:
    /// one refused before, or that is made now.
    fn replay(&mut self, before: &DurableState) {
        let session = [self.w.b, self.w.c][self.random.below(2)];
        let replay = |state: &DurableState| {
            let mut replays = state.replay_streams.keys();
            replays.find(|(of, ..)| *of == session).copied()
        };
        let subscribed;
        let before = if replay(before).is_some() {
            before
        } else {
            let filter: (&[u8], _, _) = (b"r/#", Qos::AtLeastOnce, 0);
            let command = subscribe(&self.w, self.sequence, session, &[filter]);
            let id = [0, 1, 128, MAX_SUBSCRIPTION_ID][self.random.below(4)];
            let command = asking(&command, &[id]);
            self.ends(before, &command);
            subscribed = self.next();
            &subscribed
        };
        let Some((_, cutoff, change)) = replay(before) else {
            return;
        };
        // The store lets the oldest of them go first: another step tells.
        if before.accounts.too_many_kept(&before.limits) {
            return;
        }
        let id = before.replay_streams[&(session, cutoff, change)].identifier;
        let identifier = id.map_or(0, |id| held(length_of(&[id.get()])));
        let now = expiry::at(self.seconds);
        let first = self.replays;
        self.replays += u64::from(PAGE_SIZE);
        let command = frozen(Recipe::ReplayPage(ReplayPage {
            operation: operation_id(self.w.epoch, self.sequence),
            session,
            session_revision: before.sessions[&session].revision,
            cutoff,
            change,
            first_publication: publication_id(self.w.epoch, first),
            limit: PAGE_SIZE,
            observed: now,
        }));
        // Each on the payload it shares, with a topic and properties of its
        // own; on one more if nothing but this replay has it.
        let present = before.retained.values();
        let present = present.filter(|value| value.stored_rev <= cutoff);
        let past = (before.kept.iter())
            .filter(|(end, row)| row.value.stored_rev <= cutoff && cutoff < **end)
            .map(|(_, row)| &row.value);
        let copied: BTreeSet<_> = (before.obligations.keys())
            .map(|copy| before.publications[&copy.publication].payload)
            .collect();
        let shared = present.map(|value| (value, true));
        let served = shared.chain(past.map(|value| (value, false)));
        let served = served
            .map(|(value, held)| (&before.publications[&value.publication], held))
            .filter(|(publication, _)| {
                (publication.expiry).is_none_or(|expiry| expiry.deadline() > now.logical)
            })
            .map(|(publication, held)| {
                let own = if held || copied.contains(&publication.payload) {
                    RECIPIENT_BYTES
                } else {
                    MESSAGE_BYTES + before.payloads[&publication.payload].bytes.len() as u64
                };
                own + identifier
                    + publication.topic.len() as u64
                    + encoded(publication.properties.as_deref())
            });
        let adds = Taken {
            messages: served.clone().sum(),
            recipients: served.count() as u64,
            ..Taken::default()
        };
        let kept = u32::from(!before.kept.is_empty());
        let served = self.apply(before, &command, NOBODY, &adds, false);
        self.met.pages_with_values_kept += u32::from(served) * kept;
    }

    /// A delivery goes one step on: claimed, finished, or consumed.
    fn deliver(&mut self, before: &DurableState) {
        let held: Vec<DeliveryId> = before.obligations.keys().copied().collect();
        let Some(delivery) = self.random.one_of(&held) else {
            return;
        };
        let record = &before.obligations[&delivery];
        let command = if let Some(claimed) = before.outbound.get(&delivery) {
            finish_of(operation_id(self.w.epoch, self.sequence), delivery, claimed)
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
        let client = self.random.below(CLIENTS);
        let clean = self.random.below(2) == 0;
        let will = (self.random.below(4) > 0).then(|| WillSpec {
            retain: self.random.below(2) == 0,
            qos: Qos::AtLeastOnce,
            topic: {
                let topic = retained_topic(self.random.below(RETAINED));
                SharedBytes::copy_from(topic.as_bytes(), 256).expect("fits")
            },
            payload: SharedBytes::copy_from(&self.payload(), 1_024).expect("fits"),
            properties: WillProperties {
                message: self.properties().map(std::sync::Arc::new),
                ..WillProperties::default()
            },
        });
        self.connect_as(before, client, clean, will);
    }

    /// The client `number` connects.
    fn connect_as(
        &mut self,
        before: &DurableState,
        number: usize,
        clean: bool,
        will: Option<WillSpec>,
    ) {
        let (client, user) = client(number);
        let (client, user) = (client.as_slice(), user.as_deref());
        // One Will of a client at a time: the broker waits for the last one.
        if before
            .wills
            .values()
            .any(|will| will.client_id.as_slice() == client)
        {
            return;
        }
        let found = Self::session(before, client);
        let adds = will.as_ref().map_or(Taken::default(), |will| Taken {
            wills: 1,
            will_bytes: {
                let described = will.topic.len() + will.properties.message_len();
                message(will.payload.len(), described as u64, 1, false) + named(client, user)
            },
            ..Taken::default()
        });
        let command = open_command(
            self.w.epoch,
            self.sequence,
            client,
            user,
            found.map(|(_, guard, _)| guard),
            clean,
            will,
        );
        let ended = found.filter(|_| clean).map(|(session, ..)| session);
        self.apply(
            before,
            &command,
            &|holder| {
                ended.is_some_and(|session| {
                    [Holder::Recipient(session), Holder::Exchange(session)].contains(&holder)
                })
            },
            &adds,
            false,
        );
    }

    /// A client leaves: its Will is to be published, or dropped; its
    /// session stays, or ends; or its user loses every right.
    fn disconnect(&mut self, before: &DurableState) {
        let (client, _) = client(self.random.below(CLIENTS));
        let client = client.as_slice();
        let Some((session, guard, attached)) = Self::session(before, client) else {
            return;
        };
        // Its Will waits already, from the run before: it is published first.
        if before
            .wills
            .values()
            .any(|will| will.session == session && will.state != WillState::Armed)
        {
            return;
        }
        let operation = operation_id(self.w.epoch, self.sequence);
        let command = match self.random.below(6) {
            0 => frozen(Recipe::SessionLifecycle(SessionLifecycle {
                operation,
                action: SessionAction::Close {
                    guard,
                    reason: SessionEndReason::PolicyRevoked,
                },
            })),
            1 => {
                self.w
                    .store
                    .admin(AdminCommand::DeleteSession { session })
                    .expect("an active session");
                return;
            }
            pick if attached => {
                let expiry = if pick == 2 {
                    SessionExpiry::OnDisconnect
                } else {
                    SessionExpiry::Never
                };
                end_will(operation, guard, expiry, pick != 3)
            }
            _ => return,
        };
        self.ends(before, &command);
    }

    /// A Will that waits becomes a message.
    fn publish_will(&mut self, before: &DurableState) {
        let waiting: Vec<OperationId> = before
            .wills
            .iter()
            .filter(|(_, will)| will.state != WillState::Armed)
            .map(|(id, _)| *id)
            .collect();
        let Some(id) = self.random.one_of(&waiting) else {
            return;
        };
        let targets = self.recipients(before);
        self.publish_will_to(before, id, &targets);
    }

    /// The Will `id`, which waits, becomes a message for `targets`.
    fn publish_will_to(
        &mut self,
        before: &DurableState,
        id: OperationId,
        targets: &[SessionId],
    ) -> bool {
        let will = &before.wills[&id];
        let command = will_message(before, self.w.epoch, self.sequence, id, targets);
        let (command, identifiers) = self.identified(command, targets.len());
        let topic = will.spec.retain.then_some(will.spec.topic.as_slice());
        let mut adds = published(will, targets.len());
        adds.messages += identifiers;
        self.apply(
            before,
            &command,
            &|holder| {
                holder == Holder::Will(id)
                    || topic.is_some_and(|topic| holder == Holder::Retained(topic))
            },
            &adds,
            true,
        )
    }

    /// Every client has a Will. Two fit once the messages keep to their share;
    /// the clients after those are refused.
    fn hold_wills(&mut self) {
        self.make_room(1, 1);
        for client in 0..CLIENTS {
            let before = self.next();
            let will = WillSpec {
                retain: false,
                qos: Qos::AtLeastOnce,
                topic: SharedBytes::copy_from(TOPIC, 256).expect("fits"),
                payload: SharedBytes::copy_from(&[], 1_024).expect("fits"),
                properties: Default::default(),
            };
            self.connect_as(&before, client, false, Some(will));
        }
    }

    /// A Will that waits: the first, whose client leaves now if it is there.
    fn waiting_will(&mut self) -> OperationId {
        let before = self.next();
        let (id, will) = before.wills.iter().next().expect("a Will is held");
        if will.state == WillState::Armed {
            let guard = SessionGuard {
                session: will.session,
                opened_by: before.sessions[&will.session].opened_by,
            };
            let operation = operation_id(self.w.epoch, self.sequence);
            let command = end_will(operation, guard, SessionExpiry::Never, true);
            self.ends(&before, &command);
        }
        *id
    }

    /// A session has two copies of a PUBLISH, of a retained message and of a
    /// Will when the store starts again.
    fn several_copies(mut self) -> Self {
        const TOPIC: &[u8] = b"r/twice";
        let (twice, qos) = ([self.w.b; 2], Qos::AtLeastOnce);
        let will = self.waiting_will();
        let before = self.state();
        let of_will = published(&before.wills[&will], twice.len());
        let producer = self.producer(&before);
        let value = kept(1, TOPIC.len() as u64, producer, twice.len(), qos);
        // The retained values leave room for both in their half.
        let half = self.limits.budget.stored / 2;
        loop {
            let before = self.next();
            if taken(&before, NOBODY).retained + value.retained + of_will.retained <= half {
                break;
            }
            let topic = before.retained.keys().next().expect("some are retained");
            self.value(&before, topic, 0, Qos::AtMostOnce, &[]);
        }
        // Three identifiers at most for each copy of the Will.
        let identifiers = twice.len() as u64 * held(length_of(&[MAX_SUBSCRIPTION_ID; 3]));
        let bytes = message(0, 1, 2, false) + value.messages + of_will.messages + identifiers;
        self.make_room(bytes, 8);
        let before = self.next();
        assert!(self.publish_empty(&before, &twice), "it had room");
        let before = self.next();
        let retained = self.value(&before, TOPIC, 1, qos, &twice);
        assert!(retained, "it had room");
        let before = self.next();
        assert!(self.publish_will_to(&before, will, &twice), "it had room");
        let before = self.next();
        self = self.restart(&before);
        self.check();
        self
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
            .checkpoint_session_clock(expected, expiry::reading(now))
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
            _ => self = self.restart(&before),
        }
        self.check();
        self
    }

    /// A stop and a start. What the next one does with the Wills still armed
    /// is the broker's: here they wait.
    fn restart(mut self, before: &DurableState) -> Self {
        let store = (self.reopen)(self.w.store);
        self.w.store = store;
        let after = self.state();
        assert_same_after_a_restart(before, &after);
        self.w.epoch = open(&mut self.w.store);
        self.clock();
        self.met.restarts += 1;
        let several = has_several_copies(before, self.w.producer);
        self.met.restarts_with_several_copies += u32::from(several);
        self
    }

    /// The account of the store is what it holds, within the limits.
    fn check(&self) {
        let after = self.state();
        assert_eq!(accounts_match_what_is_held(&after), Ok(()));
        let held = taken(&after, NOBODY);
        assert_eq!(
            after.accounts.message_share(&after.limits.budget),
            held.messages
        );
        assert_eq!(
            after.accounts.will_share(&after.limits.budget),
            held.will_bytes
        );
        assert_eq!(after.accounts.references.get(), held.recipients);
        assert_eq!(after.accounts.wills, held.wills);
        assert!(held.messages + held.will_bytes <= self.limits.budget.stored);
        assert!(held.recipients + held.wills <= self.limits.references.whole);
        assert!(held.retained <= self.limits.budget.stored / 2);
    }

    /// The state before the next command, those before it checked.
    fn next(&mut self) -> DurableState {
        self.check();
        self.sequence += 1;
        self.state()
    }

    /// What a store meets when it is all but full, made on purpose, since
    /// random steps meet it or not: every refusal, a retained value at QoS 0
    /// without its copies, a Will that becomes a message in its own place, a
    /// retained message at QoS 0 of which nothing is kept, and a restart.
    fn fill(mut self) -> Self {
        const KEPT: &[u8] = b"r/kept";
        const LONGEST: usize = 700;
        let share = self.limits.budget.stored;
        let producer = self.producer(&self.state());
        let value = |length| kept(length, KEPT.len() as u64, producer, 0, Qos::AtMostOnce).messages;
        self.hold_wills();
        self = self.several_copies();
        self.hold_wills();
        // Retained values until they have their half, and one is refused.
        let retained = taken(&self.state(), NOBODY).retained;
        self.make_room(share / 2 + 2 * MESSAGE_BYTES - retained, 8);
        for number in 0.. {
            let before = self.next();
            let topic = format!("r/half/{number}");
            if !self.value(&before, topic.as_bytes(), 1_000, Qos::AtLeastOnce, &[]) {
                break;
            }
        }
        // Messages to every session take all the recipients, with bytes left:
        // the value of the last time goes, and as many of the others as it
        // takes.
        let sessions = active(&self.state());
        let all = sessions.len() as u64;
        let bytes = (RECIPIENTS * 7 / 8 / all + 1) * message(0, 1, all, false);
        let before = self.next();
        self.value(&before, KEPT, 0, Qos::AtMostOnce, &[]);
        loop {
            let before = self.next();
            if taken(&before, NOBODY).retained + bytes <= share - share / 8 {
                break;
            }
            let topic = before.retained.keys().next().expect("some are retained");
            self.value(&before, topic, 0, Qos::AtMostOnce, &[]);
        }
        self.make_room(bytes, 1);
        loop {
            let before = self.next();
            if !self.publish_empty(&before, &sessions) {
                break;
            }
        }
        // Room for a value, and not for its two copies.
        self.make_room(value(1), 1);
        let targets = [self.w.b, self.w.c];
        loop {
            let before = self.next();
            let (messages, recipients) = self.room(&before);
            if messages < value(LONGEST) + 2 * RECIPIENT_BYTES || recipients < 3 {
                let length = LONGEST.min((messages - value(1)) as usize + 1);
                self.value(&before, KEPT, length, Qos::AtMostOnce, &targets);
                break;
            }
            assert!(self.publish_empty(&before, &targets[..1]), "it had room");
        }
        // Room for nothing.
        loop {
            let before = self.next();
            if !self.publish_empty(&before, &targets[..1]) {
                break;
            }
        }
        let id = self.waiting_will();
        let before = self.next();
        let spec = &before.wills[&id].spec;
        let retained = spec.retain && !spec.payload.is_empty();
        self.publish_will_to(&before, id, &targets[..usize::from(!retained)]);
        let before = self.next();
        self.value(&before, b"r/lost", LONGEST, Qos::AtMostOnce, &targets);
        let before = self.next();
        self = self.restart(&before);
        self.check();
        self
    }

    /// A retained message of `length` bytes, without properties.
    fn value(
        &mut self,
        before: &DurableState,
        topic: &[u8],
        length: usize,
        qos: Qos,
        targets: &[SessionId],
    ) -> bool {
        let payload = vec![7; length];
        let command = admitted(&self.w, self.sequence, topic, &payload, qos, targets);
        let producer = self.producer(before);
        let adds = kept(length, topic.len() as u64, producer, targets.len(), qos);
        self.replace(before, topic, &command, &adds)
    }

    /// The bytes and the recipients that messages may still take.
    fn room(&self, before: &DurableState) -> (u64, u64) {
        let held = taken(before, NOBODY);
        let bytes = self.limits.budget.stored;
        (
            (bytes - bytes / 8).saturating_sub(held.messages),
            (RECIPIENTS - RECIPIENTS / 8).saturating_sub(held.recipients),
        )
    }

    /// An empty message at QoS 1 for `targets`: to one, it takes the least a
    /// message takes.
    fn publish_empty(&mut self, before: &DurableState, targets: &[SessionId]) -> bool {
        let packet = self.sequence as u16;
        let base = self.w.admission(self.sequence, packet, &[], targets);
        let command = altered(&base, |admit| {
            admit.topic = SharedBytes::copy_from(b"t", 256).expect("fits");
            admit.qos = Qos::AtLeastOnce;
            admit.costs.exchange_slots = ExchangeSlots::ZERO;
            admit.route_revision = before.route_revision;
            for target in admit.targets.as_mut_slice() {
                target.session_revision = before.sessions[&target.session].revision;
            }
        });
        let holders = targets.len() as u64;
        let adds = Taken {
            messages: message(0, 1, holders, false),
            recipients: holders,
            ..Taken::default()
        };
        self.apply(before, &command, NOBODY, &adds, false)
    }

    /// Deliveries go on, then exchanges end, until messages may take as many
    /// `bytes` more and as many `recipients`.
    fn make_room(&mut self, bytes: u64, recipients: u64) {
        loop {
            let before = self.next();
            let left = self.room(&before);
            if left.0 >= bytes && left.1 >= recipients {
                return;
            }
            if !before.obligations.is_empty() {
                self.deliver(&before);
                continue;
            }
            let mut exchanges = before.inbound.iter();
            let ((_, packet), record) = exchanges.next().expect("the rest is retained");
            let admitted_as = record.exchange.generation.get();
            let command = self.w.release(self.sequence, packet.get(), admitted_as);
            self.ends(&before, &command);
        }
    }
}

/// One random history of `steps` steps from `seed`, with restarts through
/// `reopen`; every two hundredth fills the store on purpose. Returns the state
/// it ends in, the answers and what it met: the same for every store.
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
    for step in 1..=steps {
        run = if step % 200 == 0 {
            run.fill()
        } else {
            run.step()
        };
    }
    (run.state(), run.answers, run.met)
}

/// A creation of a store, and what closes one and opens it again.
type MakeAndReopen<'a, S> = &'a dyn Fn(&dyn Fn(StoreIncarnation, Limits) -> S, &dyn Fn(S) -> S);

/// Histories long enough to meet every refusal, each compared with the one
/// the deterministic store makes of the same commands. They share nothing:
/// `with_a_store` gives each its store.
pub fn all<S: DurableStore>(with_a_store: impl Fn(MakeAndReopen<'_, S>) + Sync, steps: usize) {
    on_every_processor(2, |number| {
        with_a_store(&|make, reopen| one(make, reopen, number as u64 + 1, steps));
    });
}

fn one<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
    reopen: &dyn Fn(S) -> S,
    seed: u64,
    steps: usize,
) {
    // After a restart a store may have more of the values kept for the
    // replays: the other one goes on from the same state.
    let restarts = RefCell::new(VecDeque::new());
    let reopened = |store| {
        let store = reopen(store);
        restarts.borrow_mut().push_back(store.snapshot().unwrap());
        store
    };
    let (state, answers, met) = a_history(make, &reopened, seed, steps);
    let same = |_| {
        let state = restarts.borrow_mut().pop_front();
        MemoryStore::reopen(state.expect("the same restarts"))
    };
    let (expected, others, _) = a_history(&MemoryStore::create, &same, seed, steps);
    for (number, (answer, other)) in answers.iter().zip(&others).enumerate() {
        assert_eq!(answer, other, "seed {seed}, command {number}");
    }
    assert_eq!(settled(&state), settled(&expected), "seed {seed}");
    for (what, times) in [
        ("commits", met.committed),
        ("refusals for the messages", met.refused_for_the_messages),
        ("refusals for the retained", met.refused_for_the_retained),
        ("refusals for the Wills", met.refused_for_the_wills),
        (
            "refusals for the recipients",
            met.refused_for_the_recipients,
        ),
        (
            "messages in the place of a Will",
            met.in_the_place_of_a_will,
        ),
        ("messages without their copies", met.without_its_copies),
        ("messages of which nothing is kept", met.discarded),
        (
            "ends of copies with identifiers",
            met.identifiers_given_back,
        ),
        ("restarts", met.restarts),
        (
            "restarts with several copies for a session",
            met.restarts_with_several_copies,
        ),
    ] {
        assert!(times > 0, "seed {seed} met no {what}: {met:?}");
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
        budget: Budget::of(budget_for(messages * each)),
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
        budget: Budget::of(4 * each - 1),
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
        budget: Budget::of(budget_for(each + 4 * TOPIC.len() as u64)),
        ..limits()
    };
    let mut store = reopen(Some(store), least.into()).expect("it holds no message");
    let third = open(&mut store);
    assert!(admit(&mut store, third, 7, c).committed_now());
    assert_eq!(admit(&mut store, third, 8, c).reply(), full);
    let store = reopen(Some(store), least.into()).expect("it holds one message");
    let state = store.snapshot().unwrap();
    assert_eq!(
        state.accounts.message_share(&least.budget),
        least.budget.messages()
    );
    assert_eq!(accounts_match_what_is_held(&state), Ok(()));
}

/// Whether a store has no room for a command.
fn is_full(applied: &Applied) -> bool {
    matches!(
        applied.reply(),
        StoreReply::Outcome(StoreOutcome::RejectedCertain(
            RejectReason::CapacityExceeded(_),
        ))
    )
}

/// The limits of a store that its bytes fill first.
fn few_bytes() -> Limits {
    Limits {
        references: Shares::of(4_096),
        ..limits()
    }
}

/// The limits of a store that its recipients fill first.
fn few_recipients() -> Limits {
    Limits {
        budget: Budget::of(1 << 20),
        ..limits()
    }
}

/// A store that takes no more messages, all of them queued for `target`, and
/// the next sequence free.
fn fill<S: DurableStore>(w: &mut World<S>, target: SessionId, first: u64) -> u64 {
    for sequence in first.. {
        let message = altered(
            &w.admission(sequence, sequence as u16, &[7; 100], &[target]),
            |admit| {
                admit.qos = Qos::AtLeastOnce;
                admit.costs.exchange_slots = ExchangeSlots::ZERO;
            },
        );
        let applied = w.store.apply(&message);
        if is_full(&applied) {
            return sequence + 1;
        }
        assert!(applied.committed_now(), "{applied:?}");
    }
    unreachable!()
}

/// A client is sent the queue of its session `target` and acknowledges it, by
/// commands from the sequence `first` on; the sequence after the last.
fn empty<S: DurableStore>(w: &mut World<S>, target: SessionId, first: u64) -> u64 {
    let state = w.store.snapshot().unwrap();
    let queue: Vec<DeliveryId> = state
        .obligations
        .iter()
        .filter(|(_, record)| record.target == target)
        .map(|(delivery, _)| *delivery)
        .collect();
    assert!(queue.len() > 2);
    let mut sequence = first;
    for (delivery, packet) in queue.into_iter().zip(1..) {
        let claim = claim_of(w, sequence, delivery, target, packet);
        assert!(w.store.apply(&claim).committed_now());
        let claimed = w.store.snapshot().unwrap().outbound[&delivery];
        let finish = finish_of(operation_id(w.epoch, sequence + 1), delivery, &claimed);
        assert!(w.store.apply(&finish).committed_now());
        sequence += 2;
    }
    sequence
}

/// What a message of `fill` is, as a Will.
#[must_use]
pub fn a_will() -> WillSpec {
    WillSpec {
        retain: false,
        qos: Qos::AtLeastOnce,
        topic: SharedBytes::copy_from(TOPIC, 256).expect("fits"),
        payload: SharedBytes::copy_from(&[7; 100], 256).expect("fits"),
        properties: Default::default(),
    }
}

/// The queue of a client fills the store, and the client is cut. Its Will is
/// published at once, and the client, who comes back with another one, is
/// taken: it empties its queue, and there is room again.
pub fn a_full_store_takes_the_client_that_empties_it<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
) {
    for limits in [few_bytes(), few_recipients()] {
        let mut w = World::with_limits(make, limits);
        let connect = |w: &World<S>, sequence, expected| {
            let will = Some(a_will());
            open_command(w.epoch, sequence, b"reader", None, expected, false, will)
        };
        let first = w.store.apply(&connect(&w, 1, None));
        let guard = opened(first.reply(), w.epoch, 1);
        let next = fill(&mut w, guard.session, 2);
        let cut = end_will(
            operation_id(w.epoch, next),
            guard,
            SessionExpiry::Never,
            true,
        );
        assert!(w.store.apply(&cut).committed_now());
        let state = w.store.snapshot().unwrap();
        let will = *state.wills.keys().next().expect("the Will waits");
        let message = will_message(&state, w.epoch, next + 1, will, &[w.b]);
        let published = w.store.apply(&message);
        assert!(published.committed_now(), "{published:?}");

        let mut sequence = next + 2;
        let back = w.store.apply(&connect(&w, sequence, Some(guard)));
        assert!(back.committed_now(), "{back:?}");
        let guard = opened(back.reply(), w.epoch, sequence);
        sequence = empty(&mut w, guard.session, sequence + 1);
        assert!(fill(&mut w, guard.session, sequence) > sequence + 2);
    }
}

/// Clients of a full store connect with a Will and vanish, one after the
/// other. Each Will becomes a message in the place it had. When the messages
/// have taken the places of the Wills too, no client connects with one: the
/// store never passes its limits. The next run opens it under the same ones.
/// The client whose queue fills the store is taken without a Will, and empties
/// it: there is room again, for Wills and for messages.
fn wills_never_pass<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
    reopen: Reopen<'_, S>,
    limits: Limits,
) {
    let mut w = World::with_limits(make, limits);
    let target = w.b;
    let mut sequence = fill(&mut w, target, 1);
    let connect = |epoch, sequence: u64| {
        let client = format!("vanishes-{sequence}");
        let will = Some(a_will());
        open_command(epoch, sequence, client.as_bytes(), None, None, true, will)
    };
    let mut published = 0;
    loop {
        let applied = w.store.apply(&connect(w.epoch, sequence));
        if is_full(&applied) {
            break;
        }
        let guard = opened(applied.reply(), w.epoch, sequence);
        let operation = operation_id(w.epoch, sequence + 1);
        let end = end_will(operation, guard, SessionExpiry::OnDisconnect, true);
        assert!(w.store.apply(&end).committed_now());
        let state = w.store.snapshot().unwrap();
        let held = state.accounts;
        assert!(held.stored_bytes(&limits.budget) <= limits.budget.stored);
        assert!(held.references.get() + held.wills <= limits.references.whole);
        let will = *state.wills.keys().next().expect("the Will waits");
        let message = will_message(&state, w.epoch, sequence + 2, will, &[w.c]);
        assert!(w.store.apply(&message).committed_now());
        sequence += 3;
        published += 1;
        assert_eq!(fill(&mut w, target, sequence), sequence + 1);
        sequence += 1;
    }
    assert!(published > 1);
    let before = w.store.snapshot().unwrap();
    let held = before.accounts;
    let recipients = held.references.get();
    assert!(
        held.message_share(&limits.budget) > limits.budget.messages()
            || recipients > limits.references.whole * 7 / 8
    );

    w.store = reopen(Some(w.store), limits.into()).expect("its own limits");
    let after = w.store.snapshot().unwrap();
    assert_eq!((after.accounts, after.limits), (held, limits));
    assert_eq!(after.payloads, before.payloads);
    w.epoch = open(&mut w.store);
    assert!(is_full(&w.store.apply(&connect(w.epoch, sequence + 1))));
    let client = after.sessions[&target].client_id.as_slice();
    let absent = SessionGuard {
        session: target,
        opened_by: None,
    };
    let back = open_command(
        w.epoch,
        sequence + 2,
        client,
        None,
        Some(absent),
        false,
        None,
    );
    let back = w.store.apply(&back);
    assert!(back.committed_now(), "{back:?}");
    sequence = empty(&mut w, target, sequence + 3);
    let connected = w.store.apply(&connect(w.epoch, sequence));
    assert!(connected.committed_now(), "{connected:?}");
    assert!(fill(&mut w, target, sequence + 1) > sequence + 2);
    let state = w.store.snapshot().unwrap();
    assert_eq!(accounts_match_what_is_held(&state), Ok(()));
}

/// [`wills_never_pass`] the budget.
pub fn wills_never_pass_the_budget<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
    reopen: Reopen<'_, S>,
) {
    wills_never_pass(make, reopen, few_bytes());
}

/// [`wills_never_pass`] the recipients.
pub fn wills_never_pass_the_recipients<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
    reopen: Reopen<'_, S>,
) {
    wills_never_pass(make, reopen, few_recipients());
}

/// The ClientID and the user of a client count with what keeps them: its Will,
/// and the retained messages it sent. One byte more of either finds no room,
/// and whatever ends the message, the account is what it was before.
pub fn the_client_of_a_will_and_of_a_retained_message_counts<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
    reopen: Reopen<'_, S>,
) {
    const PAYLOAD: [u8; 100] = [7; 100];
    const CLIENT: [u8; 1_001] = [b'c'; 1_001];
    const USER: [u8; 901] = [b'u'; 901];
    let (client, user) = (&CLIENT[1..], &USER[1..]);
    let described = (PAYLOAD.len() + TOPIC.len()) as u64;
    let each = message_bytes(1, described + named(client, Some(user)));
    // An eighth for one Will, and a half for four retained messages.
    let budget = Budget::of(8 * each);
    let limits = Limits { budget, ..limits() };
    let full = StoreReply::Outcome(StoreOutcome::RejectedCertain(
        RejectReason::CapacityExceeded(Resource::PayloadBytes),
    ));
    let held = |w: &World<S>| {
        let state = w.store.snapshot().unwrap();
        assert_eq!(accounts_match_what_is_held(&state), Ok(()));
        Accounts {
            receipt_slots: ReceiptSlots::ZERO,
            ..state.accounts
        }
    };
    let again = |w: World<S>| {
        let before = held(&w);
        let store = reopen(Some(w.store), limits.into()).expect("its own limits");
        let mut w = World { store, ..w };
        assert_eq!(held(&w), before);
        w.epoch = open(&mut w.store);
        w
    };
    let mut w = World::with_limits(make, limits);
    let empty = held(&w);
    let will = Some(WillSpec {
        retain: true,
        ..a_will()
    });

    // The Will.
    let connect = |w: &World<S>, n, client: &[u8], user: &[u8], back, will| {
        open_command(w.epoch, n, client, Some(user), back, false, will)
    };
    for (n, client, user) in [(1, &CLIENT[..], user), (2, client, &USER[..])] {
        let more = connect(&w, n, client, user, None, will.clone());
        assert_eq!(w.store.apply(&more).reply(), full);
    }
    let open = connect(&w, 3, client, user, None, will.clone());
    let guard = opened(w.store.apply(&open).reply(), w.epoch, 3);
    assert_eq!(held(&w).will_share(&budget), each);
    let never = SessionExpiry::Never;
    let dropped = end_will(operation_id(w.epoch, 4), guard, never, false);
    assert!(w.store.apply(&dropped).committed_now());
    assert_eq!(held(&w), empty);

    // Its message, retained for nobody else yet, takes what it took.
    let open = connect(&w, 5, client, user, Some(guard), will);
    let guard = opened(w.store.apply(&open).reply(), w.epoch, 5);
    let ended = end_will(operation_id(w.epoch, 6), guard, never, true);
    assert!(w.store.apply(&ended).committed_now());
    let mut w = again(w);
    let armed = held(&w);
    let state = w.store.snapshot().unwrap();
    let id = *state.wills.keys().next().expect("the Will waits");
    let message = will_message(&state, w.epoch, 1, id, &[]);
    assert!(w.store.apply(&message).committed_now());
    let retained = held(&w);
    assert_eq!((armed.wills, retained.wills), (1, 0));
    assert_eq!(retained.retained_share(&budget), each);
    assert_eq!(retained.stored_bytes(&budget), armed.stored_bytes(&budget));
    let mut w = again(w);
    let cleared = admitted(&w, 1, TOPIC, b"", Qos::AtLeastOnce, &[]);
    assert!(w.store.apply(&cleared).committed_now());
    assert_eq!(held(&w), empty);

    // The retained messages: four of this client, none of one a byte longer.
    let (short, by) = (w.producer, guard.session);
    let mut longer = Vec::new();
    // A session belongs to one user: the longer one has another ClientID.
    let other = [&b"d"[..], &client[1..]].concat();
    for (n, client, user) in [(2, &CLIENT[..], user), (3, &other[..], &USER[..])] {
        let open = connect(&w, n, client, user, None, None);
        longer.push(opened(w.store.apply(&open).reply(), w.epoch, n).session);
    }
    let topic = |n: u8| [&TOPIC[1..], &[b'0' + n][..]].concat();
    let retain = |w: &mut World<S>, n, from, topic: &[u8], payload: &[u8], to: &[SessionId]| {
        w.producer = from;
        let command = admitted(w, n, topic, payload, Qos::AtLeastOnce, to);
        w.store.apply(&command)
    };
    for n in 0..3 {
        let sent = retain(&mut w, 4 + u64::from(n), by, &topic(n), &PAYLOAD, &[]);
        assert!(sent.committed_now(), "{sent:?}");
    }
    let three = held(&w);
    for (n, from) in (7..).zip(&longer) {
        let more = retain(&mut w, n, *from, &topic(3), &PAYLOAD, &[]);
        assert_eq!(more.reply(), full);
        assert_eq!(held(&w), three);
    }
    assert!(retain(&mut w, 9, by, &topic(3), &PAYLOAD, &[]).committed_now());
    let four = held(&w);
    assert_eq!(four.retained_share(&budget), 4 * each);

    // Replaced, by the same client, a longer one, and a shorter one.
    assert!(retain(&mut w, 10, by, &topic(3), &PAYLOAD, &[]).committed_now());
    assert_eq!(held(&w), four);
    for (n, from) in (11..).zip(&longer) {
        let more = retain(&mut w, n, *from, &topic(3), &PAYLOAD, &[]);
        assert_eq!(more.reply(), full);
        assert_eq!(held(&w), four);
    }
    assert!(retain(&mut w, 13, short, &topic(3), &PAYLOAD, &[]).committed_now());
    let less = named(client, Some(user)) - named(&state.sessions[&short].client_id, None);
    assert_eq!(held(&w).retained_share(&budget), 4 * each - less);
    assert_eq!(held(&w).message_share(&budget), 4 * each - less);

    // One that a receiver still waits for keeps its topic, not its client.
    let b = w.b;
    assert!(retain(&mut w, 14, by, &topic(3), &PAYLOAD, &[b]).committed_now());
    assert_eq!(held(&w).message_share(&budget), 4 * each + RECIPIENT_BYTES);
    assert!(retain(&mut w, 15, by, &topic(3), b"", &[]).committed_now());
    assert_eq!(held(&w).retained_share(&budget), 3 * each);
    let left = 3 * each + message_bytes(1, described);
    assert_eq!(held(&w).message_share(&budget), left);
    let delivery = DeliveryId {
        publication: publication_id(w.epoch, 14),
        index: 0,
    };
    let claim = claim_of(&w, 16, delivery, b, 1);
    assert!(w.store.apply(&claim).committed_now());
    let claimed = w.store.snapshot().unwrap().outbound[&delivery];
    let finish = finish_of(operation_id(w.epoch, 17), delivery, &claimed);
    assert!(w.store.apply(&finish).committed_now());
    assert_eq!(held(&w), three);

    // Expired, then cleared.
    let mut w = again(w);
    w.producer = by;
    expiry::clock(&mut w.store, expiry::at(0));
    let expiring = expiry::retained_value(&w, 1, &topic(3), 1);
    assert!(w.store.apply(&expiring).committed_now());
    assert!(held(&w).retained_bytes > three.retained_bytes);
    expiry::clock(&mut w.store, expiry::at(2));
    let swept = w.store.expire_messages(expiry::at(2), None, 4).unwrap();
    assert_eq!(swept.retained_removed, 1);
    assert_eq!(held(&w), three);
    for n in 0..3 {
        let cleared = retain(&mut w, 2 + u64::from(n), short, &topic(n), b"", &[]);
        assert!(cleared.committed_now(), "{cleared:?}");
    }
    assert_eq!(held(&w), empty);
}
