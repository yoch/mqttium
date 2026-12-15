//! Session ownership, the Will QoS, `PolicyRevoked` and the policy purge,
//! written against `DurableStore` and run identically against every store
//! (the oracle, SQLite, the in-memory store and its log store).
//!
//! Access decisions these tests pin:
//! - ownership is the store's authority: another user's Open of a ClientID
//!   is refused (`OwnerMismatch`) before anything changes, Clean Start
//!   included, whatever guard it presents;
//! - the anonymous clients share one principal (`None`), distinct from
//!   every user name, the empty one included;
//! - `PolicyRevoked` ends a live or detached session whatever its expiry
//!   and publishes no Will of its user: the armed one and the user's
//!   Pending ones are deleted, never promoted;
//! - the purge ends only unclaimed copies the policy no longer lets their
//!   target read; a claimed copy finishes; a second run changes nothing.
use super::conformance::{World, accounts_match_what_is_held, fixture_limits, operation_id};
use super::durable::*;
use mqttiumd_contract::access::{AccessCheck, AllowAll};
use mqttiumd_contract::command::{ClaimDelivery, Command, FrozenRecipe, Recipe};
use mqttiumd_contract::ids::{
    DeliveryId, OperationId, OutboundPacketId, Revision, RunEpoch, SessionId, StoreIncarnation,
};
use mqttiumd_contract::outcome::{CommitFacts, RejectReason, StoreOutcome, StoreReply};
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::session::{
    SessionAction, SessionChange, SessionEndReason, SessionExpiry, SessionGuard, SessionLifecycle,
};
use mqttiumd_contract::will::{WillSpec, WillState};
use mqttiumd_store_api::{POLICY_PURGE_PAGE_ROWS, PurgeScope};

/// The fixture's limits with room for the receipts of these tests.
#[must_use]
pub fn limits() -> Limits {
    let mut limits = fixture_limits();
    limits.receipt_slots = mqttiumd_contract::capacity::ReceiptSlots::new(256);
    limits.exchange_slots = mqttiumd_contract::capacity::ExchangeSlots::new(16);
    limits.references = mqttiumd_contract::capacity::References::new(64);
    limits.max_sessions = 16;
    limits
}

fn bytes(value: &[u8]) -> SharedBytes {
    SharedBytes::copy_from(value, 32_768).expect("fits")
}

fn lifecycle(operation: OperationId, action: SessionAction) -> Command {
    Command {
        recipe: FrozenRecipe::freeze(Recipe::SessionLifecycle(SessionLifecycle {
            operation,
            action,
        }))
        .expect("well formed"),
        payload: None,
    }
}

/// A Will at `qos` on `topic`.
#[must_use]
pub fn will(topic: &[u8], qos: Qos, retain: bool) -> WillSpec {
    WillSpec {
        retain,
        qos,
        topic: bytes(topic),
        payload: bytes(b"gone"),
    }
}

/// One Will-aware Open of `client` by `owner` (None: anonymous).
#[allow(clippy::too_many_arguments)]
pub fn open_as(
    store: &mut impl DurableStore,
    epoch: RunEpoch,
    sequence: u64,
    client: &[u8],
    owner: Option<&[u8]>,
    expected: Option<SessionGuard>,
    clean_start: bool,
    will: Option<WillSpec>,
) -> StoreReply {
    store
        .apply(&lifecycle(
            operation_id(epoch, sequence),
            SessionAction::OpenWillAt {
                client_id: bytes(client),
                expected,
                clean_start,
                expiry: SessionExpiry::Never,
                now: 0,
                will,
                owner: owner.map(bytes),
            },
        ))
        .reply()
}

/// The guard of a committed Open.
#[must_use]
pub fn opened(reply: StoreReply, epoch: RunEpoch, sequence: u64) -> SessionGuard {
    let StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
        SessionChange::Opened { session, .. },
    ))) = reply
    else {
        panic!("the open did not commit: {reply:?}");
    };
    SessionGuard {
        session,
        opened_by: Some(operation_id(epoch, sequence)),
    }
}

fn refused(reason: RejectReason) -> StoreReply {
    StoreReply::Outcome(StoreOutcome::RejectedCertain(reason))
}

/// Everything an Open may change, but the receipts and the counters.
fn owned_state(state: &DurableState) -> impl PartialEq + core::fmt::Debug {
    (
        state.sessions.clone(),
        state.routes.clone(),
        state.obligations.clone(),
        state.outbound.clone(),
        state.inbound.clone(),
        state.wills.clone(),
        state.publications.clone(),
        state.payloads.clone(),
        state.retained.clone(),
        state.route_revision,
        state.next_session,
    )
}

/// The Will rows as (QoS, owner), in key order: what a reopened store must
/// give back.
#[must_use]
pub fn will_rows(store: &impl DurableStore) -> Vec<(Qos, Option<Vec<u8>>)> {
    store
        .snapshot()
        .expect("snapshot")
        .wills
        .values()
        .map(|intent| {
            (
                intent.spec.qos,
                intent.owner.as_ref().map(|o| o.as_slice().to_vec()),
            )
        })
        .collect()
}

/// Opens three sessions of alice with a Will at QoS 0, 1 and 2.
pub fn wills_at_every_qos<S: DurableStore>(world: &mut World<S>) {
    for (n, qos) in [Qos::AtMostOnce, Qos::AtLeastOnce, Qos::ExactlyOnce]
        .into_iter()
        .enumerate()
    {
        let sequence = 100 + n as u64;
        let client = format!("w{n}");
        let reply = open_as(
            &mut world.store,
            world.epoch,
            sequence,
            client.as_bytes(),
            Some(b"alice"),
            None,
            false,
            Some(will(b"will/a", qos, n == 2)),
        );
        let _ = opened(reply, world.epoch, sequence);
    }
    let alice = Some(b"alice".to_vec());
    assert_eq!(
        will_rows(&world.store),
        [
            (Qos::AtMostOnce, alice.clone()),
            (Qos::AtLeastOnce, alice.clone()),
            (Qos::ExactlyOnce, alice),
        ]
    );
}

/// Bob's Open of alice's ClientID, Clean Start 0 and 1, with or without
/// her guard, is refused and changes nothing: her session, routes,
/// obligations and Will stay as they were. Alice herself resumes.
pub fn open_by_other_user_refused_before_any_change<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
) {
    let mut w = World::with_limits(make, limits());
    let alice = opened(
        open_as(
            &mut w.store,
            w.epoch,
            100,
            b"shared",
            Some(b"alice"),
            None,
            false,
            Some(will(b"will/a", Qos::ExactlyOnce, false)),
        ),
        w.epoch,
        100,
    );
    assert!(matches!(
        w.store.admin(AdminCommand::AddRoute {
            topic: super::conformance::TOPIC.to_vec(),
            session: alice.session,
            qos: Qos::AtLeastOnce,
        }),
        Ok(AdminDone::RouteAdded { .. })
    ));
    w.route_revision = w.store.snapshot().expect("snapshot").route_revision;
    let admission = w.admission(101, 1, b"queued", &[alice.session]);
    assert!(w.store.apply(&admission).committed_now());
    let before = w.store.snapshot().expect("snapshot");
    let mut sequence = 110;
    for clean_start in [false, true] {
        for expected in [Some(alice), None] {
            let reply = open_as(
                &mut w.store,
                w.epoch,
                sequence,
                b"shared",
                Some(b"bob"),
                expected,
                clean_start,
                Some(will(b"will/b", Qos::AtLeastOnce, false)),
            );
            assert_eq!(
                reply,
                refused(RejectReason::OwnerMismatch),
                "clean_start={clean_start} expected={expected:?}"
            );
            sequence += 1;
            assert_eq!(
                owned_state(&w.store.snapshot().expect("snapshot")),
                owned_state(&before),
                "an Open of another user changed the session"
            );
        }
    }
    // The legacy Open forms are anonymous: refused as well.
    let legacy = w.store.apply(&lifecycle(
        operation_id(w.epoch, sequence),
        SessionAction::OpenAt {
            client_id: bytes(b"shared"),
            expected: Some(alice),
            clean_start: true,
            expiry: SessionExpiry::Never,
            now: 0,
        },
    ));
    assert_eq!(legacy.reply(), refused(RejectReason::OwnerMismatch));
    assert_eq!(
        owned_state(&w.store.snapshot().expect("snapshot")),
        owned_state(&before)
    );
    let after = w.store.snapshot().expect("snapshot");
    assert_eq!(accounts_match_what_is_held(&after), Ok(()));
    // The owner herself still takes it over, as today. Her armed Will
    // stops her own Open (the core ends it first): end it, then resume.
    assert!(
        w.store
            .apply(&lifecycle(
                operation_id(w.epoch, sequence + 1),
                SessionAction::EndWill {
                    guard: alice,
                    expiry: SessionExpiry::Never,
                    observed_at: 0,
                    publish: false,
                },
            ))
            .committed_now()
    );
    let resumed = open_as(
        &mut w.store,
        w.epoch,
        sequence + 2,
        b"shared",
        Some(b"alice"),
        Some(alice),
        false,
        None,
    );
    let StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
        SessionChange::Opened {
            session,
            session_present,
            ..
        },
    ))) = resumed
    else {
        panic!("the owner could not resume: {resumed:?}");
    };
    assert_eq!((session, session_present), (alice.session, true));
}

/// Anonymous clients share one principal: one resumes another's session.
/// A named user may not resume an anonymous session, nor the reverse; the
/// empty user name is a user, not the anonymous principal.
pub fn anonymous_is_one_principal<S: DurableStore>(make: &dyn Fn(StoreIncarnation, Limits) -> S) {
    let mut w = World::with_limits(make, limits());
    let anon = opened(
        open_as(&mut w.store, w.epoch, 100, b"anon", None, None, false, None),
        w.epoch,
        100,
    );
    for (sequence, owner) in [(101, Some(&b"carol"[..])), (102, Some(&b""[..]))] {
        assert_eq!(
            open_as(
                &mut w.store,
                w.epoch,
                sequence,
                b"anon",
                owner,
                Some(anon),
                false,
                None
            ),
            refused(RejectReason::OwnerMismatch)
        );
    }
    let again = open_as(
        &mut w.store,
        w.epoch,
        103,
        b"anon",
        None,
        Some(anon),
        false,
        None,
    );
    assert_eq!(opened(again, w.epoch, 103).session, anon.session);
    let carol = opened(
        open_as(
            &mut w.store,
            w.epoch,
            104,
            b"named",
            Some(b"carol"),
            None,
            false,
            None,
        ),
        w.epoch,
        104,
    );
    assert_eq!(
        open_as(
            &mut w.store,
            w.epoch,
            105,
            b"named",
            None,
            Some(carol),
            false,
            None
        ),
        refused(RejectReason::OwnerMismatch)
    );
    let state = w.store.snapshot().expect("snapshot");
    assert_eq!(state.sessions[&anon.session].owner, None);
    assert_eq!(
        state.sessions[&carol.session].owner.as_deref(),
        Some(&b"carol"[..])
    );
}

/// `PolicyRevoked` ends a live session and a detached one, whatever their
/// expiry, and deletes alice's armed and Pending Wills, never promoting
/// them; bob's Pending Will stays. The accounts stay consistent.
pub fn policy_revoked_erases_detached_without_will<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
) {
    let mut w = World::with_limits(make, limits());
    let open = |w: &mut World<S>, sequence, client: &[u8], owner: &[u8]| {
        opened(
            open_as(
                &mut w.store,
                w.epoch,
                sequence,
                client,
                Some(owner),
                None,
                false,
                Some(will(b"will/x", Qos::ExactlyOnce, false)),
            ),
            w.epoch,
            sequence,
        )
    };
    let end = |w: &mut World<S>, sequence, guard| {
        assert!(
            w.store
                .apply(&lifecycle(
                    operation_id(w.epoch, sequence),
                    SessionAction::EndWill {
                        guard,
                        expiry: SessionExpiry::Never,
                        observed_at: 0,
                        publish: true,
                    },
                ))
                .committed_now()
        );
    };
    // alice's first session is detached with its Will Pending; her second
    // is live with its Will armed; bob's is detached with a Pending Will.
    let detached = open(&mut w, 100, b"a1", b"alice");
    end(&mut w, 101, detached);
    let live = open(&mut w, 102, b"a2", b"alice");
    let bob = open(&mut w, 103, b"b1", b"bob");
    end(&mut w, 104, bob);
    assert!(matches!(
        w.store.admin(AdminCommand::AddRoute {
            topic: super::conformance::TOPIC.to_vec(),
            session: live.session,
            qos: Qos::AtLeastOnce,
        }),
        Ok(AdminDone::RouteAdded { .. })
    ));
    w.route_revision = w.store.snapshot().expect("snapshot").route_revision;
    let admission = w.admission(105, 1, b"queued", &[live.session]);
    assert!(w.store.apply(&admission).committed_now());
    for (sequence, guard) in [(106, live), (107, detached)] {
        let closed = w.store.apply(&lifecycle(
            operation_id(w.epoch, sequence),
            SessionAction::Close {
                guard,
                reason: SessionEndReason::PolicyRevoked,
            },
        ));
        assert!(closed.committed_now(), "{closed:?}");
        let state = w.store.snapshot().expect("snapshot");
        assert!(!state.sessions.contains_key(&guard.session));
        assert!(
            state
                .wills
                .values()
                .all(|intent| intent.owner.as_ref().map(SharedBytes::as_slice)
                    != Some(&b"alice"[..])),
            "a Will of the revoked user was kept: {:?}",
            state.wills
        );
        assert_eq!(accounts_match_what_is_held(&state), Ok(()));
    }
    let state = w.store.snapshot().expect("snapshot");
    assert_eq!(state.wills.len(), 1, "bob's Pending Will is not alice's");
    let kept = state.wills.values().next().expect("one");
    assert_eq!((kept.session, kept.state), (bob.session, WillState::Pending));
    assert!(state.obligations.is_empty());
    assert!(
        w.store
            .read_wills(None, 8, ReadBudget::PAGE)
            .expect("page")
            .items
            .as_slice()
            .iter()
            .all(|intent| intent.session == bob.session)
    );
}

/// A policy that lets nobody read `topic`, and everything else.
pub struct DenyTopic(pub &'static [u8]);

impl AccessCheck for DenyTopic {
    fn can_read(&self, _principal: Option<&[u8]>, _client: &[u8], topic: &[u8]) -> bool {
        topic != self.0
    }
    fn can_write(&self, _principal: Option<&[u8]>, _client: &[u8], _topic: &[u8]) -> bool {
        true
    }
    fn covers(&self, _principal: Option<&[u8]>, _client: &[u8], _filter: &[u8]) -> bool {
        false
    }
}

/// Every page of a purge from the start, collected.
pub fn purge_all(
    store: &mut impl DurableStore,
    policy: &dyn AccessCheck,
    scope: &PurgeScope,
    limit: usize,
) -> Vec<mqttiumd_contract::message_expiry::ExpiredDelivery> {
    let mut removed = Vec::new();
    let mut after = None;
    loop {
        let page = store
            .purge_unreadable(policy, scope, after, limit)
            .expect("purge page");
        removed.extend_from_slice(page.removed.as_slice());
        if !page.more {
            assert_eq!(page.next, None);
            return removed;
        }
        after = Some(page.next.expect("a page with more names where it stops"));
    }
}

/// Six queued copies, one claimed: the purge ends the five others and
/// reports them with their payload length; a second run changes nothing; a
/// scope or a policy that spares them ends nothing; the recovery counts
/// follow.
pub fn reconcile_purge_skips_started_and_is_idempotent<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
) {
    let mut w = World::with_limits(make, limits());
    for (n, payload) in [&b"one"[..], b"three", b"seven"].into_iter().enumerate() {
        let sequence = 100 + n as u64;
        let admission = w.admission(sequence, sequence as u16, payload, &[w.b, w.c]);
        assert!(w.store.apply(&admission).committed_now());
    }
    let claimed = DeliveryId {
        publication: super::conformance::publication_id(w.epoch, 101),
        index: 0,
    };
    let claim = Command {
        recipe: FrozenRecipe::freeze(Recipe::ClaimDelivery(ClaimDelivery {
            operation: operation_id(w.epoch, 110),
            delivery: claimed,
            target: w.b,
            target_revision: Revision::new(1),
            packet_id: OutboundPacketId::new(7).expect("non-zero"),
        }))
        .expect("well formed"),
        payload: None,
    };
    assert!(w.store.apply(&claim).committed_now());
    let counts = w.store.queued_counts().expect("counts");
    assert_eq!(
        counts
            .iter()
            .map(|c| (c.target, c.messages, c.payload_bytes))
            .collect::<Vec<_>>(),
        [(w.b, 3, 13), (w.c, 3, 13)]
    );
    let before = w.store.snapshot().expect("snapshot");
    // Nothing to do: allowed, or out of scope.
    let spare = DenyTopic(super::conformance::TOPIC);
    for (policy, scope) in [
        (&AllowAll as &dyn AccessCheck, PurgeScope::All),
        (
            &spare as &dyn AccessCheck,
            PurgeScope::Principals(vec![Some(bytes(b"alice"))]),
        ),
    ] {
        assert!(purge_all(&mut w.store, policy, &scope, POLICY_PURGE_PAGE_ROWS).is_empty());
        assert_eq!(w.store.snapshot().expect("snapshot"), before);
    }
    // Pages of two deliveries visited each, anonymous scope.
    let removed = purge_all(&mut w.store, &spare, &PurgeScope::Principals(vec![None]), 2);
    let mut expected: Vec<(DeliveryId, SessionId, u64)> = before
        .obligations
        .iter()
        .filter(|(delivery, _)| **delivery != claimed)
        .map(|(delivery, record)| {
            let length = before.payloads[&before.publications[&delivery.publication].payload]
                .bytes
                .len() as u64;
            (*delivery, record.target, length)
        })
        .collect();
    expected.sort();
    assert_eq!(
        removed
            .iter()
            .map(|r| (r.delivery, r.target, r.payload_len))
            .collect::<Vec<_>>(),
        expected
    );
    let after = w.store.snapshot().expect("snapshot");
    assert_eq!(
        after.obligations.keys().copied().collect::<Vec<_>>(),
        [claimed],
        "the claimed copy finishes"
    );
    assert_eq!(accounts_match_what_is_held(&after), Ok(()));
    assert_eq!(
        w.store
            .queued_counts()
            .expect("counts")
            .iter()
            .map(|c| (c.target, c.messages, c.payload_bytes))
            .collect::<Vec<_>>(),
        [(w.b, 1, 5)]
    );
    // Idempotent: the same pass again ends nothing and writes nothing.
    assert!(purge_all(&mut w.store, &spare, &PurgeScope::All, 2).is_empty());
    assert_eq!(w.store.snapshot().expect("snapshot"), after);
}

/// Every test of this module against one store.
pub fn all<S: DurableStore>(make: &dyn Fn(StoreIncarnation, Limits) -> S) {
    let mut world = World::with_limits(make, limits());
    wills_at_every_qos(&mut world);
    open_by_other_user_refused_before_any_change(make);
    anonymous_is_one_principal(make);
    policy_revoked_erases_detached_without_will(make);
    reconcile_purge_skips_started_and_is_idempotent(make);
    super::retained_conformance::retained_records_producer_owner(make);
}
