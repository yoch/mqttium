//! The journal of a store that refuses messages because one of its limits has
//! no room for them (`stored_messages_refused`): a record when a limit begins
//! to refuse, and one when it has room again. What it refused in between is
//! counted, and never written message by message. And that of the former values
//! that left while a new subscriber was still to read them (`replay_overtaken`).

use super::StoreBackend;
use crate::events::Events;
use mqttiumd_contract::capacity::Resource;
use mqttiumd_contract::command::Recipe;
use mqttiumd_contract::message_expiry::ExpiringAdmission;
use mqttiumd_contract::outcome::{CommitFacts, RejectReason, StoreOutcome, StoreReply};
use mqttiumd_contract::session::SessionAction;
use mqttiumd_store_api::{Accounts, Applied, Limits};
use serde_json::json;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// How long a limit refuses nothing before the store is looked at, and the
/// time between two looks. A store that stays at its limit, or goes to and
/// fro around it, is one episode.
pub(super) const QUIET: Duration = Duration::from_secs(30);

/// What a command adds to the stored messages.
#[derive(Clone, Copy)]
pub(super) enum Adds {
    Will,
    Message { retained: bool },
}

impl Adds {
    /// None for a command that adds nothing, or only what a client asks of
    /// the retained messages: a refused SUBSCRIBE is said by its SUBACK.
    #[inline]
    pub(super) fn of(recipe: &Recipe) -> Option<Self> {
        let retained = match recipe.inner_publication() {
            Recipe::SessionLifecycle(change) => {
                let will = matches!(change.action, SessionAction::OpenWillAt { .. });
                return will.then_some(Self::Will);
            }
            Recipe::AdmitPublication(_)
            | Recipe::ClaimedPublication(_)
            | Recipe::MultiClaimedPublication(_) => false,
            Recipe::RetainedPublication(_)
            | Recipe::RetainedQos0(_)
            | Recipe::WideRetainedQos0(_) => true,
            Recipe::WideAdmit(value) => value.retain,
            Recipe::ExpiringPublication(value) => match &value.admission {
                ExpiringAdmission::Qos12(value) => value.admission.retain,
                ExpiringAdmission::WideQos12(value) => value.retain,
                ExpiringAdmission::Qos0(_) | ExpiringAdmission::WideQos0(_) => true,
            },
            Recipe::WillPublication(value) => value.live_retain.is_some(),
            Recipe::WideWill(value) => value.retain,
            _ => return None,
        };
        Some(Self::Message { retained })
    }
}

/// A limit of the stored messages, by the name a refusal gives it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Limit {
    MessageBytes,
    RetainedBytes,
    WillBytes,
    Wills,
    References,
    RetainedTopics,
}

impl Limit {
    const ALL: [Self; 6] = [
        Self::MessageBytes,
        Self::RetainedBytes,
        Self::WillBytes,
        Self::Wills,
        Self::References,
        Self::RetainedTopics,
    ];

    const fn name(self) -> &'static str {
        match self {
            Self::MessageBytes => "message_bytes",
            Self::RetainedBytes => "retained_bytes",
            Self::WillBytes => "will_bytes",
            Self::Wills => "max_wills",
            Self::References => "references",
            Self::RetainedTopics => "max_retained_topics",
        }
    }

    /// Whether it can refuse a command that adds `adds`, for want of `short`
    /// if the store said it.
    fn refuses(self, adds: Adds, short: Option<Resource>) -> bool {
        let resource = match self {
            Self::References | Self::RetainedTopics => Resource::References,
            _ => Resource::PayloadBytes,
        };
        let concerned = match self {
            Self::MessageBytes | Self::References => true,
            Self::WillBytes | Self::Wills => matches!(adds, Adds::Will),
            Self::RetainedBytes | Self::RetainedTopics => {
                matches!(adds, Adds::Message { retained: true })
            }
        };
        concerned && short.is_none_or(|short| short == resource)
    }

    /// What the store holds of it, and the most it may. Of what the messages
    /// share with the Wills, the part of the messages.
    fn held(self, held: &Accounts, limits: &Limits) -> (u64, u64) {
        let budget = &limits.budget;
        match self {
            Self::MessageBytes => (held.message_share(budget), budget.messages()),
            Self::RetainedBytes => (held.retained_share(budget), budget.retained),
            Self::WillBytes => (held.will_share(budget), budget.wills),
            Self::Wills => (held.wills, limits.max_wills as u64),
            Self::References => (held.references.get(), limits.references.messages()),
            Self::RetainedTopics => (held.retained, limits.max_retained_topics as u64),
        }
    }
}

/// The limit with the least room among those that can refuse a command that
/// adds `adds`, for want of `short` if the store said it.
fn fullest(adds: Adds, short: Option<Resource>, held: &Accounts, limits: &Limits) -> Option<Limit> {
    Limit::ALL
        .into_iter()
        .filter(|limit| limit.refuses(adds, short))
        .max_by_key(|limit| {
            // A limit of 0 is full.
            let (held, allowed) = limit.held(held, limits);
            ((u128::from(held) + 1) << 63) / (u128::from(allowed) + 1)
        })
}

/// Whether a tenth of a limit is free. One of 0 never has room.
const fn has_room(held: u64, allowed: u64) -> bool {
    held < allowed && held <= allowed - allowed / 10
}

/// A limit that refuses.
#[derive(Debug)]
struct Refusing {
    limit: Limit,
    since: Instant,
    refused: u64,
    look_at: Instant,
}

/// The limits of the store that refuse messages.
#[derive(Debug, Default)]
pub(super) struct Refusals(Vec<Refusing>, Overtaken);

/// What the journal says of the values given up
/// (`VolatileStore::values_given_up`): the first ones at once, then those of
/// each half minute together.
#[derive(Debug, Default)]
struct Overtaken {
    /// How many it has told.
    told: u64,
    /// When it may tell the next ones, once it has told some.
    next: Option<Instant>,
}

impl Overtaken {
    /// Of these `total` values, those to tell `now`.
    fn to_tell(&mut self, total: u64, now: Instant) -> Option<u64> {
        if total == self.told || self.next.is_some_and(|next| now < next) {
            return None;
        }
        let values = total - self.told;
        (self.told, self.next) = (total, Some(now + QUIET));
        Some(values)
    }

    fn look(&mut self, store: &StoreBackend, events: &Events, cancel: &AtomicBool, now: Instant) {
        let total = store.values_given_up();
        if let Some(values) = self.to_tell(total, now) {
            let details = json!({"values": values.to_string(), "total": total.to_string()});
            emit("replay_overtaken", details, events, cancel);
        }
    }

    /// When it tells those that it has not, of these `total` values.
    fn due(&self, total: u64) -> Option<Instant> {
        (total != self.told).then(|| self.next.unwrap_or_else(crate::mono::now))
    }
}

impl Refusals {
    /// Counts what `applied` refused for want of room of what the command
    /// `adds`. The answer to a command presented again is not a new refusal.
    #[inline]
    pub(super) fn count(
        &mut self,
        adds: impl FnOnce() -> Option<Adds>,
        applied: &Applied,
        store: &StoreBackend,
        events: &Events,
        cancel: &AtomicBool,
    ) {
        let short = match applied.reply() {
            StoreReply::Outcome(StoreOutcome::RejectedCertain(RejectReason::CapacityExceeded(
                short @ (Resource::PayloadBytes | Resource::References),
            ))) => Some(short),
            StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::RetainedQos0Short {
                ..
            })) => None,
            _ => return,
        };
        if applied.wrote()
            && let Some(adds) = adds()
        {
            self.refused(adds, short, store, events, cancel, crate::mono::now());
        }
    }

    /// One more refusal, at `now`. A store that cannot be read says so to
    /// every command: nothing is counted here.
    #[cold]
    pub(super) fn refused(
        &mut self,
        adds: Adds,
        short: Option<Resource>,
        store: &StoreBackend,
        events: &Events,
        cancel: &AtomicBool,
        now: Instant,
    ) {
        let Ok((held, limits)) = store.usage() else {
            return;
        };
        let Some(limit) = fullest(adds, short, &held, &limits) else {
            return;
        };
        let look_at = now + QUIET;
        if let Some(refusing) = self.0.iter_mut().find(|refusing| refusing.limit == limit) {
            refusing.refused = refusing.refused.saturating_add(1);
            refusing.look_at = look_at;
            return;
        }
        self.0.push(Refusing {
            limit,
            since: now,
            refused: 1,
            look_at,
        });
        let (held, allowed) = limit.held(&held, &limits);
        let details = json!({
            "state": "refusing",
            "limit": limit.name(),
            "setting": crate::capacities::directive(limit.name()),
            "held": held.to_string(),
            "allowed": allowed.to_string(),
        });
        record(details, events, cancel);
    }

    /// When a limit is to be looked at, or values given up are to be told.
    pub(super) fn due(&self, store: &StoreBackend) -> Option<Instant> {
        let overtaken = self.1.due(store.values_given_up());
        self.limits_due().into_iter().chain(overtaken).min()
    }

    fn limits_due(&self) -> Option<Instant> {
        self.0.iter().map(|refusing| refusing.look_at).min()
    }

    /// Looks at `now` at each limit that refused nothing for `QUIET`, whether
    /// it has room again.
    #[inline]
    pub(super) fn look(
        &mut self,
        store: &StoreBackend,
        events: &Events,
        cancel: &AtomicBool,
        now: Instant,
    ) {
        self.1.look(store, events, cancel, now);
        if self.limits_due().is_some_and(|due| due <= now) {
            self.look_at_each(store, events, cancel, now);
        }
    }

    #[cold]
    fn look_at_each(
        &mut self,
        store: &StoreBackend,
        events: &Events,
        cancel: &AtomicBool,
        now: Instant,
    ) {
        let usage = store.usage();
        self.0.retain_mut(|refusing| {
            if refusing.look_at > now {
                return true;
            }
            refusing.look_at = now + QUIET;
            let Ok((held, limits)) = &usage else {
                return true;
            };
            let (held, allowed) = refusing.limit.held(held, limits);
            if !has_room(held, allowed) {
                return true;
            }
            let since = now.saturating_duration_since(refusing.since).as_millis();
            let details = json!({
                "state": "resumed",
                "limit": refusing.limit.name(),
                "setting": crate::capacities::directive(refusing.limit.name()),
                "held": held.to_string(),
                "allowed": allowed.to_string(),
                "refused": refusing.refused.to_string(),
                "since_ms": u64::try_from(since).unwrap_or(u64::MAX),
            });
            record(details, events, cancel);
            false
        });
    }
}

fn record(details: serde_json::Value, events: &Events, cancel: &AtomicBool) {
    emit("stored_messages_refused", details, events, cancel);
}

fn emit(kind: &str, details: serde_json::Value, events: &Events, cancel: &AtomicBool) {
    if events.emit(kind, json!({ "details": details })).is_err() {
        cancel.store(true, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mono::Frozen;
    use crate::writer::{DirectWriter, Hooks, StorageMode};
    use mqttiumd_contract::capacity::{
        BoundedVec, ExchangeSlots, PayloadBytes, ReceiptSlots, References,
    };
    use mqttiumd_contract::command::{Command, Costs, FrozenRecipe, PayloadRef, WithClaims};
    use mqttiumd_contract::ids::{
        LogicalOwnerId, OperationId, OperationSeq, PayloadId, PayloadSeq, PublicationId,
        PublicationSeq, Revision, RunEpoch, StoreIncarnation,
    };
    use mqttiumd_contract::outcome::EpochGrant;
    use mqttiumd_contract::packet::{Qos, SharedBytes};
    use mqttiumd_contract::session::{
        SessionChange, SessionExpiry, SessionGuard, SessionLifecycle,
    };
    use mqttiumd_contract::will::{WillPublication, WillSpec};
    use mqttiumd_store_api::progress::Progress;
    use std::path::{Path, PathBuf};
    use std::slice::from_ref;
    use std::sync::Arc;

    /// The Wills that fill their part, each of 1,293 bytes: 1,280, a topic of
    /// 6, a payload of 4 and a ClientID of 3.
    const WILLS: u64 = 20;

    /// A broker's store whose Wills have room for `WILLS` of them.
    struct Store {
        direct: DirectWriter,
        grant: EpochGrant,
        operations: u64,
        events: Events,
        journal: PathBuf,
    }

    impl Store {
        fn open(dir: &Path, mode: StorageMode) -> Self {
            crate::child_spawns::settle();
            let journal = dir.join("events.jsonl");
            let events = Events::open_at(&journal, crate::events::Level::Ops).unwrap();
            let (direct, boot) = DirectWriter::open(
                &Progress::default(),
                dir.join("store.sqlite"),
                events.clone(),
                Hooks::default(),
                Arc::new(AtomicBool::new(false)),
                None,
                false,
                mode,
                crate::writer::limits(8 * (WILLS * 1_293 + 100)).into(),
                crate::session_time::ClockStart::DEFAULT,
            )
            .unwrap();
            Self {
                direct,
                grant: boot.grant,
                operations: 0,
                events,
                journal,
            }
        }

        fn apply(&mut self, action: SessionAction) -> (OperationId, StoreReply) {
            self.operations += 1;
            let operation = OperationId::new(
                self.grant.incarnation(),
                self.grant.epoch(),
                LogicalOwnerId::new(0),
                OperationSeq::new(self.operations),
            );
            let recipe = Recipe::SessionLifecycle(SessionLifecycle { operation, action });
            let command = Command {
                recipe: FrozenRecipe::freeze(recipe).unwrap(),
                payload: None,
                digest: None,
            };
            let reply = self
                .direct
                .apply_persist_inline(command, operation, &mut Vec::new());
            (operation, reply)
        }

        /// The session of a new client with a Will, or None when the store
        /// has no room for the Will.
        fn connect(&mut self) -> Option<SessionGuard> {
            let client = format!("c{:02}", self.operations % 100);
            let bytes = |text: &[u8]| SharedBytes::copy_from(text, 100).unwrap();
            let (operation, reply) = self.apply(SessionAction::OpenWillAt {
                owner: None,
                client_id: bytes(client.as_bytes()),
                expected: None,
                clean_start: true,
                expiry: SessionExpiry::Never,
                now: 0,
                will: Some(WillSpec {
                    retain: false,
                    qos: Qos::AtLeastOnce,
                    topic: bytes(b"status"),
                    payload: bytes(b"last"),
                    properties: Default::default(),
                }),
            });
            match reply {
                StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                    SessionChange::Opened { session, .. },
                ))) => Some(SessionGuard {
                    session,
                    opened_by: Some(operation),
                }),
                StoreReply::Outcome(StoreOutcome::RejectedCertain(
                    RejectReason::CapacityExceeded(Resource::PayloadBytes),
                )) => None,
                other => panic!("{other:?}"),
            }
        }

        fn disconnect(&mut self, guard: SessionGuard) {
            let (_, reply) = self.apply(SessionAction::EndWill {
                guard,
                expiry: SessionExpiry::Never,
                observed_at: 0,
                publish: false,
            });
            assert!(matches!(
                reply,
                StoreReply::Outcome(StoreOutcome::Committed(_))
            ));
        }

        /// The details of the records of the refusals.
        fn told(&self) -> Vec<serde_json::Value> {
            self.events
                .filed_for_test(&self.journal)
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .filter(|row| row["kind"] == "stored_messages_refused")
                .map(|row| row["details"].clone())
                .collect()
        }
    }

    /// In each mode: one record at the first refusal and none for the others,
    /// none either while the store goes to and fro around its limit; one when
    /// a tenth is free, after half a minute without a refusal; then the next
    /// refusal is said again.
    #[test]
    fn a_full_store_says_once_that_it_refuses_and_once_that_it_has_room_again() {
        let snapshot_interval = None;
        for (name, mode) in [
            ("durable", StorageMode::Durable),
            ("log", StorageMode::Log),
            ("volatile", StorageMode::Volatile { snapshot_interval }),
        ] {
            let dir = std::env::temp_dir()
                .join(format!("mqttiumd-refusals-{name}-{}", std::process::id()));
            std::fs::create_dir(&dir).unwrap();
            let clock = Frozen::at(Instant::now());
            let mut store = Store::open(&dir, mode);
            let mut wills: Vec<_> = (0..WILLS)
                .map(|_| store.connect().expect("there is room"))
                .collect();
            assert_eq!(store.told(), [json!(null); 0], "{name}: full, none refused");
            assert_eq!(store.direct.timer_due(), None, "{name}");

            assert_eq!(store.connect(), None);
            let (held, allowed) = (WILLS * 1_293, WILLS * 1_293 + 100);
            let refusing = json!({
                "state": "refusing",
                "limit": "will_bytes",
                "setting": "mqttiumd_stored_messages_limit",
                "held": held.to_string(),
                "allowed": allowed.to_string(),
            });
            assert_eq!(store.told(), from_ref(&refusing), "{name}");
            // To and fro around the limit, for a minute and a half.
            for _ in 0..9 {
                clock.advance(Duration::from_secs(10));
                store.direct.on_timer(clock.now());
                store.disconnect(wills.pop().unwrap());
                wills.push(store.connect().expect("the place of the last"));
                assert_eq!(store.connect(), None, "{name}");
            }
            assert_eq!(store.told(), from_ref(&refusing), "{name}");

            // One place of twenty is not room enough.
            store.disconnect(wills.pop().unwrap());
            clock.advance(QUIET);
            assert_eq!(store.direct.timer_due(), Some(clock.now()), "{name}");
            store.direct.on_timer(clock.now());
            assert_eq!(store.told(), from_ref(&refusing), "{name}");
            // Two are, at the next look and not before.
            store.disconnect(wills.pop().unwrap());
            clock.advance(QUIET - Duration::from_millis(1));
            store.direct.on_timer(clock.now());
            assert_eq!(store.told(), from_ref(&refusing), "{name}");
            clock.advance(Duration::from_millis(1));
            store.direct.on_timer(clock.now());
            let resumed = json!({
                "state": "resumed",
                "limit": "will_bytes",
                "setting": "mqttiumd_stored_messages_limit",
                "held": ((WILLS - 2) * 1_293).to_string(),
                "allowed": allowed.to_string(),
                "refused": "10",
                "since_ms": 150_000,
            });
            assert_eq!(store.told(), [refusing.clone(), resumed.clone()], "{name}");
            assert_eq!(store.direct.timer_due(), None, "{name}");

            for _ in 0..2 {
                assert!(store.connect().is_some(), "{name}");
            }
            assert_eq!(store.connect(), None);
            assert_eq!(
                store.told(),
                [refusing.clone(), resumed, refusing],
                "{name}"
            );
            drop(store);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// The first values given up are told at once, and no more than one record
    /// each half minute tells the others, the last of them included.
    #[test]
    fn the_values_given_up_are_told_together() {
        let start = Instant::now();
        let at = |seconds| start + Duration::from_secs(seconds);
        let mut overtaken = Overtaken::default();
        assert_eq!(
            (overtaken.due(0), overtaken.to_tell(0, start)),
            (None, None)
        );
        assert!(overtaken.due(3).is_some_and(|due| due >= start), "at once");
        assert_eq!(overtaken.to_tell(3, start), Some(3));
        assert_eq!(overtaken.due(3), None, "nothing more to tell");
        assert_eq!(overtaken.to_tell(3, at(10)), None);
        for (total, seconds) in [(4, 11), (9, 29)] {
            assert_eq!(overtaken.due(total), Some(at(30)));
            assert_eq!(overtaken.to_tell(total, at(seconds)), None);
        }
        assert_eq!(
            (overtaken.to_tell(9, at(30)), overtaken.due(9)),
            (Some(6), None)
        );
        assert_eq!(overtaken.to_tell(10, at(90)), Some(1), "at once again");
    }

    /// The message of a Will is one, with claims in its commit or without.
    #[test]
    fn a_message_counts_with_its_claims_too() {
        let (incarnation, epoch) = (StoreIncarnation::new(1), RunEpoch::new(1));
        let owner = LogicalOwnerId::new(0);
        let operation = OperationId::new(incarnation, epoch, owner, OperationSeq::new(1));
        let will = |live_retain| {
            Recipe::WillPublication(WillPublication {
                live_retain,
                operation,
                will: operation,
                publication: PublicationId::new(incarnation, epoch, owner, PublicationSeq::new(1)),
                route_revision: Revision::new(1),
                topic: SharedBytes::copy_from(b"status", 100).unwrap(),
                payload: PayloadRef {
                    id: PayloadId::new(incarnation, epoch, owner, PayloadSeq::new(1)),
                    length: PayloadBytes::new(4),
                },
                costs: Costs {
                    payload_bytes: PayloadBytes::new(4),
                    references: References::new(0),
                    exchange_slots: ExchangeSlots::new(0),
                    receipt_slots: ReceiptSlots::new(1),
                },
                targets: BoundedVec::with_capacity(0).unwrap(),
                now: Default::default(),
            })
        };
        let claimed = Recipe::WithClaims(WithClaims {
            inner: Box::new(will(None)),
            claims: BoundedVec::with_capacity(0).unwrap(),
        });
        for recipe in [will(None), claimed] {
            let adds = Adds::of(&recipe);
            assert!(matches!(adds, Some(Adds::Message { retained: false })));
        }
    }

    /// Each limit is said by its own name, whatever else is full, and one of
    /// 0 never has room.
    #[test]
    fn a_refusal_names_the_limit_that_has_no_room() {
        let mut limits = crate::writer::limits(80_000);
        let of = |held: Accounts, limits: &Limits, adds, short| {
            fullest(adds, short, &held, limits).map(Limit::name)
        };
        let message = |retained| Adds::Message { retained };
        let (bytes, places) = (Some(Resource::PayloadBytes), Some(Resource::References));
        // The retained messages take all they may, and the messages one less.
        let full_bytes = Accounts {
            retained_bytes: limits.budget.retained,
            payload_bytes: PayloadBytes::new(limits.budget.messages() - 1),
            ..Accounts::NONE
        };
        let full_places = Accounts {
            retained: limits.max_retained_topics as u64,
            references: References::new(limits.references.messages() - 1),
            ..Accounts::NONE
        };
        for (held, short, all, retained) in [
            (full_bytes, bytes, "message_bytes", "retained_bytes"),
            (full_places, places, "references", "max_retained_topics"),
        ] {
            assert_eq!(of(held, &limits, message(false), short), Some(all));
            assert_eq!(of(held, &limits, message(true), short), Some(retained));
        }
        limits.max_wills = 0;
        let none = Accounts::NONE;
        assert_eq!(of(none, &limits, Adds::Will, bytes), Some("max_wills"));
        assert!(!has_room(0, 0) && !has_room(1, 1) && has_room(0, 1));
        assert!(!has_room(91, 100) && has_room(90, 100) && has_room(1, 2));
    }
}
