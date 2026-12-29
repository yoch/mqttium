//! Session ownership, the Will QoS, `PolicyRevoked` and the policy purge,
//! written against `DurableStore` and run identically against every store
//! (the oracle, the in-memory store and its log store).
//!
//! Access decisions these tests pin:
//! - ownership is the store's authority: another user's Open of a ClientID
//!   is refused (`OwnerMismatch`) before anything changes, Clean Start
//!   included, whatever guard it presents; an expired session the sweep
//!   has not ended yet keeps its owner;
//! - the anonymous clients share one principal (`None`), distinct from
//!   every user name, the empty one included;
//! - `PolicyRevoked` ends a live or detached session whatever its expiry
//!   and publishes no Will of its user: the armed one and the user's
//!   Pending ones are deleted, never promoted;
//! - the purge ends only unclaimed copies the policy no longer lets their
//!   target read; a claimed copy finishes; a second run changes nothing;
//! - from the purge's begin until a page answers that none follow, a claim
//!   of a copy its target may no longer read is refused as fenced, while no
//!   page has run (a deferred first page) and between two pages; so is the
//!   consumption of a QoS 0 copy.
use super::conformance::{
    World, accounts_match_what_is_held, altered, fixture_limits, operation_id,
};
use super::durable::*;
use mqttiumd_contract::access::{AccessCheck, AllowAll};
use mqttiumd_contract::command::{
    ClaimDelivery, Command, ConsumeDelivery, FrozenRecipe, Recipe, Target, TargetVec,
};
use mqttiumd_contract::ids::{
    DeliveryId, OperationId, OutboundPacketId, Revision, RunEpoch, SessionId, StoreIncarnation,
};
use mqttiumd_contract::outcome::{CommitFacts, RejectReason, StoreOutcome, StoreReply};
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::session::{
    SessionAction, SessionChange, SessionEndReason, SessionExpiry, SessionGuard, SessionLifecycle,
};
use mqttiumd_contract::will::{WillSpec, WillState};
use mqttiumd_store_api::{POLICY_PURGE_PAGE_ROWS, PurgeScope, ReadError};

/// The fixture's limits with room for the receipts of these tests.
#[must_use]
pub fn limits() -> Limits {
    let mut limits = fixture_limits();
    limits.receipt_slots = ReceiptLimit::of(256);
    limits.exchange_slots = mqttiumd_contract::capacity::ExchangeSlots::new(16);
    limits.references = Shares::of(64);
    limits.max_sessions = 16;
    limits
}

fn bytes(value: &[u8]) -> SharedBytes {
    SharedBytes::copy_from(value, 32_768).expect("fits")
}

pub(super) fn lifecycle(operation: OperationId, action: SessionAction) -> Command {
    Command {
        recipe: FrozenRecipe::freeze(Recipe::SessionLifecycle(SessionLifecycle {
            operation,
            action,
        }))
        .expect("well formed"),
        payload: None,
        digest: None,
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
        properties: Default::default(),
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
    let open = open_command(epoch, sequence, client, owner, expected, clean_start, will);
    store.apply(&open).reply()
}

/// The command of [`open_as`].
#[must_use]
pub fn open_command(
    epoch: RunEpoch,
    sequence: u64,
    client: &[u8],
    owner: Option<&[u8]>,
    expected: Option<SessionGuard>,
    clean_start: bool,
    will: Option<WillSpec>,
) -> Command {
    lifecycle(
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
    )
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

/// An expired session the sweep has not ended yet keeps its owner: Bob's
/// Open of its ClientID, at an observation past its deadline, Clean Start
/// 0 and 1, with or without its guard, is refused and changes nothing.
pub fn expired_unswept_session_keeps_its_owner<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
) {
    let mut w = World::with_limits(make, limits());
    w.store
        .checkpoint_session_clock(
            None,
            super::retained_conformance::expiry::reading(super::retained_conformance::expiry::at(
                0,
            )),
        )
        .expect("the first clock checkpoint");
    let open_at = |w: &mut World<S>,
                   sequence: u64,
                   owner: &[u8],
                   expected: Option<SessionGuard>,
                   clean_start: bool,
                   now: u64| {
        w.store
            .apply(&lifecycle(
                operation_id(w.epoch, sequence),
                SessionAction::OpenWillAt {
                    client_id: bytes(b"shared"),
                    expected,
                    clean_start,
                    expiry: SessionExpiry::After(1),
                    now,
                    will: None,
                    owner: Some(bytes(owner)),
                },
            ))
            .reply()
    };
    let alice = opened(open_at(&mut w, 100, b"alice", None, false, 0), w.epoch, 100);
    let detached = w.store.apply(&lifecycle(
        operation_id(w.epoch, 101),
        SessionAction::Detach {
            guard: alice,
            expiry: SessionExpiry::After(1),
            observed_at: 0,
        },
    ));
    let StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
        SessionChange::Detached { detached, .. },
    ))) = detached.reply()
    else {
        panic!("the detach did not commit: {:?}", detached.reply());
    };
    let deadline = detached.deadline.expect("a finite deadline");
    let before = w.store.snapshot().expect("snapshot");
    let mut sequence = 110;
    for clean_start in [false, true] {
        for expected in [Some(alice), None] {
            let reply = open_at(
                &mut w,
                sequence,
                b"bob",
                expected,
                clean_start,
                deadline + 1,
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
                "an Open of another user changed the expired session"
            );
        }
    }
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
    // The Will of one client is the one the store holds for it, or none.
    let held = w.store.snapshot().expect("snapshot").wills;
    for (client, state) in [
        (&b"a1"[..], WillState::Due(0)),
        (b"a2", WillState::Armed),
        (b"b1", WillState::Due(0)),
    ] {
        let read = w.store.read_will_of(client).expect("read").expect("a Will");
        assert_eq!((read.client_id.as_slice(), read.state), (client, state));
        assert_eq!(held.get(&read.id), Some(&read));
    }
    assert_eq!(w.store.read_will_of(b"a"), Ok(None));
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
    assert_eq!(w.store.read_will_of(b"a1"), Ok(None));
    let kept = state.wills.values().next().expect("one");
    assert_eq!((kept.session, kept.state), (bob.session, WillState::Due(0)));
    assert!(state.obligations.is_empty());
    assert!(
        w.store
            .read_wills(None, 0, 8, ReadBudget::PAGE)
            .expect("page")
            .items
            .as_slice()
            .iter()
            .all(|intent| intent.session == bob.session)
    );
}

/// A page of the Wills that are due ends at the count asked for, or before the
/// Will that would pass the bytes of the budget: the next one begins there.
pub fn a_page_of_wills_ends_at_its_limits<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
) {
    let mut w = World::with_limits(make, limits());
    let mut wills = Vec::new();
    for (sequence, client) in [(100, b"c1"), (102, b"c2"), (104, b"c3")] {
        let guard = opened(
            open_as(
                &mut w.store,
                w.epoch,
                sequence,
                client,
                None,
                None,
                false,
                Some(will(b"will/x", Qos::AtLeastOnce, false)),
            ),
            w.epoch,
            sequence,
        );
        let end = SessionAction::EndWill {
            guard,
            expiry: SessionExpiry::Never,
            observed_at: 0,
            publish: true,
        };
        let end = lifecycle(operation_id(w.epoch, sequence + 1), end);
        assert!(w.store.apply(&end).committed_now());
        wills.push(operation_id(w.epoch, sequence));
    }
    type Read = Result<(Vec<OperationId>, Option<OperationId>), ReadError>;
    let item = w.store.read_will_of(b"c1").expect("read").expect("a Will");
    let mut read = |after, limit, max_bytes| -> Read {
        let budget = ReadBudget {
            max_bytes,
            ..ReadBudget::WILLS
        };
        let page = w.store.read_wills(after, 0, limit, budget)?;
        let ids: Vec<_> = page.items.as_slice().iter().map(|will| will.id).collect();
        Ok((ids, page.next))
    };
    let of = |ids: &[OperationId], more: bool| -> Read {
        Ok((ids.to_vec(), ids.last().copied().filter(|_| more)))
    };
    let one = 128 + item.client_id.len() + item.spec.topic.len() + item.spec.payload.len();
    let most = ReadBudget::WILLS.max_bytes;
    assert_eq!(read(None, 3, most), of(&wills, false));
    assert_eq!(read(None, 2, most), of(&wills[..2], true));
    assert_eq!(read(None, 3, 3 * one), of(&wills, false));
    assert_eq!(read(None, 3, 3 * one - 1), of(&wills[..2], true));
    assert_eq!(read(Some(wills[1]), 3, 3 * one - 1), of(&wills[2..], false));
    assert_eq!(read(None, 3, one), of(&wills[..1], true));
    assert_eq!(read(None, 3, one - 1), Err(ReadError::LimitExceeded));
}

/// The claim of `delivery` for `target` (revision 1) as `sequence`.
#[must_use]
pub fn claim_of(
    w: &World<impl DurableStore>,
    sequence: u64,
    delivery: DeliveryId,
    target: SessionId,
    packet: u16,
) -> Command {
    Command {
        recipe: FrozenRecipe::freeze(Recipe::ClaimDelivery(ClaimDelivery {
            operation: operation_id(w.epoch, sequence),
            delivery,
            target,
            target_revision: Revision::new(1),
            packet_id: OutboundPacketId::new(packet).expect("non-zero"),
        }))
        .expect("well formed"),
        payload: None,
        digest: None,
    }
}

/// The life of the purge's claim fence. Three copies queued for `b`, the
/// policy narrowed so `b` may no longer read them, a purge of one copy a
/// page. Begun, before any page runs (as when the store defers the first
/// page and the begin is repeated with it), a claim is refused as fenced;
/// after a page that answers more follow, still; after the last page the
/// fence is down: a copy queued afterwards is claimed, the narrowing
/// policy still installed.
pub fn purge_fences_claims_until_its_last_page<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
) {
    let mut w = World::with_limits(make, limits());
    for sequence in 100..103 {
        let admission = w.admission(sequence, sequence as u16, b"x", &[w.b]);
        assert!(w.store.apply(&admission).committed_now());
    }
    let copy = |sequence| DeliveryId {
        publication: super::conformance::publication_id(w.epoch, sequence),
        index: 0,
    };
    let narrowed: mqttiumd_contract::access::SharedAccess =
        std::sync::Arc::new(DenyTopic(super::conformance::TOPIC));
    w.store.set_access_policy(narrowed.clone());
    w.store.begin_policy_purge();
    let fenced = refused(RejectReason::Fenced);
    assert_eq!(
        w.store.apply(&claim_of(&w, 110, copy(100), w.b, 1)).reply(),
        fenced,
        "claimed after the begin, no page run"
    );
    w.store.begin_policy_purge();
    assert_eq!(
        w.store.apply(&claim_of(&w, 111, copy(102), w.b, 1)).reply(),
        fenced,
        "claimed while the first page is deferred"
    );
    let first = w
        .store
        .purge_unreadable(narrowed.as_ref(), &PurgeScope::All, None, 1)
        .expect("first page");
    assert!(first.more);
    assert_eq!(
        w.store.apply(&claim_of(&w, 112, copy(102), w.b, 1)).reply(),
        fenced,
        "claimed between two pages"
    );
    let mut after = first.next;
    loop {
        let page = w
            .store
            .purge_unreadable(narrowed.as_ref(), &PurgeScope::All, after, 1)
            .expect("page");
        if !page.more {
            break;
        }
        after = page.next;
    }
    let late = w.admission(120, 120, b"x", &[w.b]);
    assert!(w.store.apply(&late).committed_now());
    assert!(
        w.store
            .apply(&claim_of(&w, 121, copy(120), w.b, 1))
            .committed_now(),
        "the fence stayed up after the last page"
    );
}

/// The copy the admission `sequence` queued.
#[must_use]
pub fn copy_of(w: &World<impl DurableStore>, sequence: u64) -> DeliveryId {
    DeliveryId {
        publication: super::conformance::publication_id(w.epoch, sequence),
        index: 0,
    }
}

/// The admission of a QoS 0 copy for `b` on `topic`, as `sequence`.
#[must_use]
pub fn qos0_copy(w: &World<impl DurableStore>, sequence: u64, topic: &[u8]) -> Command {
    altered(
        &w.admission(sequence, sequence as u16, b"x", &[w.b]),
        |admit| {
            let targets = [Target {
                effective_qos: Qos::AtMostOnce,
                ..admit.targets.as_slice()[0]
            }];
            admit.targets = TargetVec::from_slice(&targets, 1).expect("fits");
            admit.topic = bytes(topic);
        },
    )
}

/// The consumption by `b` of the copy the admission `of` queued, as
/// `sequence`.
#[must_use]
pub fn consumption(w: &World<impl DurableStore>, sequence: u64, of: u64) -> Command {
    Command {
        recipe: FrozenRecipe::freeze(Recipe::ConsumeDelivery(ConsumeDelivery {
            operation: operation_id(w.epoch, sequence),
            delivery: copy_of(w, of),
            target: w.b,
            target_revision: Revision::new(1),
        }))
        .expect("well formed"),
        payload: None,
        digest: None,
    }
}

/// The topic `purge_page_refused_with_copies_fenced` leaves readable.
pub const ALLOWED: &[u8] = b"still/allowed";

/// A purge whose page the store refuses, by `medium`, and what it fences
/// while it waits: of the QoS 0 copies `b` holds, the consumption of the
/// one it may no longer read is refused as fenced and leaves the copy, the
/// one it may still read is consumed; a claim of a QoS 1 copy it may no
/// longer read is refused as well. The purge is left waiting, for the
/// policy returned, with the copies 200, 202 and 203 held.
pub fn purge_page_refused_with_copies_fenced<S: DurableStore>(
    w: &mut World<S>,
    medium: &dyn Fn(&mut S, Durability),
) -> mqttiumd_contract::access::SharedAccess {
    for (sequence, topic) in [
        (200, super::conformance::TOPIC),
        (201, ALLOWED),
        (202, super::conformance::TOPIC),
    ] {
        let copy = qos0_copy(w, sequence, topic);
        assert!(w.store.apply(&copy).committed_now());
    }
    let claimable = w.admission(203, 203, b"x", &[w.b]);
    assert!(w.store.apply(&claimable).committed_now());
    let narrowed: mqttiumd_contract::access::SharedAccess =
        std::sync::Arc::new(DenyTopic(super::conformance::TOPIC));
    w.store.set_access_policy(narrowed.clone());
    w.store.begin_policy_purge();
    medium(&mut w.store, Durability::Failing);
    assert_eq!(
        w.store
            .purge_unreadable(narrowed.as_ref(), &PurgeScope::All, None, 8)
            .err(),
        Some(ReadError::Unavailable)
    );
    medium(&mut w.store, Durability::Available);
    let answers = [
        consumption(w, 210, 200),
        consumption(w, 211, 201),
        claim_of(w, 212, copy_of(w, 203), w.b, 1),
    ]
    .map(|command| w.store.apply(&command).reply());
    let fenced = refused(RejectReason::Fenced);
    let consumed = StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::DeliveryConsumed {
        delivery: copy_of(w, 201),
        target: w.b,
    }));
    assert_eq!(answers, [fenced, consumed, fenced]);
    let state = w.store.snapshot().expect("snapshot");
    let held: Vec<DeliveryId> = state.obligations.keys().copied().collect();
    assert_eq!(held, [200, 202, 203].map(|sequence| copy_of(w, sequence)));
    assert!(state.outbound.is_empty());
    assert_eq!(accounts_match_what_is_held(&state), Ok(()));
    narrowed
}

/// The same purge once its page is accepted: it ends the fenced copies,
/// which are not found any more, and a copy queued afterwards is consumed.
pub fn purge_fences_consumptions_until_its_last_page<S: DurableStore>(
    w: &mut World<S>,
    medium: &dyn Fn(&mut S, Durability),
) {
    let narrowed = purge_page_refused_with_copies_fenced(w, medium);
    let ended = purge_all(&mut w.store, narrowed.as_ref(), &PurgeScope::All, 2);
    assert_eq!(ended.len(), 3);
    let gone = consumption(w, 220, 200);
    assert_eq!(
        w.store.apply(&gone).reply(),
        refused(RejectReason::PreconditionFailed)
    );
    let late = qos0_copy(w, 221, super::conformance::TOPIC);
    assert!(w.store.apply(&late).committed_now());
    let late = consumption(w, 222, 221);
    assert!(
        w.store.apply(&late).committed_now(),
        "the fence stayed up after the last page"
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
        digest: None,
    };
    assert!(w.store.apply(&claim).committed_now());
    let counts = w.store.queued_counts().expect("counts");
    assert_eq!(
        counts
            .iter()
            .map(|c| (c.target, c.messages))
            .collect::<Vec<_>>(),
        [(w.b, 3), (w.c, 3)]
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
            .map(|c| (c.target, c.messages))
            .collect::<Vec<_>>(),
        [(w.b, 1)]
    );
    // Idempotent: the same pass again ends nothing and writes nothing.
    assert!(purge_all(&mut w.store, &spare, &PurgeScope::All, 2).is_empty());
    assert_eq!(w.store.snapshot().expect("snapshot"), after);
}

/// A Will publication of `will` to `target` (or nobody), with
/// `live_retain` as given.
pub(super) fn will_message(
    epoch: RunEpoch,
    route_revision: Revision,
    sequence: u64,
    will: OperationId,
    topic: &[u8],
    live_retain: Option<u16>,
    target: Option<SessionId>,
) -> Command {
    use mqttiumd_contract::capacity::{
        BoundedVec, ExchangeSlots, PayloadBytes, ReceiptSlots, References,
    };
    use mqttiumd_contract::command::{Costs, DeliveryCause, PayloadRef, Target};
    use mqttiumd_contract::ids::{LogicalOwnerId, PayloadId, PayloadSeq};
    let payload = PayloadRef {
        id: PayloadId::new(
            super::conformance::INCARNATION,
            epoch,
            LogicalOwnerId::new(0),
            PayloadSeq::new(sequence),
        ),
        length: PayloadBytes::new(4),
    };
    Command {
        recipe: FrozenRecipe::freeze(Recipe::WillPublication(
            mqttiumd_contract::will::WillPublication {
                operation: operation_id(epoch, sequence),
                will,
                publication: super::conformance::publication_id(epoch, sequence),
                route_revision,
                topic: bytes(topic),
                payload,
                costs: Costs {
                    payload_bytes: payload.length,
                    references: References::new(
                        u64::from(live_retain.is_some()) + u64::from(target.is_some()),
                    ),
                    exchange_slots: ExchangeSlots::ZERO,
                    receipt_slots: ReceiptSlots::new(1),
                },
                targets: BoundedVec::from_slice(
                    &target
                        .map(|session| Target {
                            session,
                            session_revision: Revision::new(1),
                            delivery: DeliveryId {
                                publication: super::conformance::publication_id(epoch, sequence),
                                index: 0,
                            },
                            effective_qos: Qos::AtLeastOnce,
                            cause: DeliveryCause::LiveExact,
                        })
                        .into_iter()
                        .collect::<Vec<_>>(),
                    1,
                )
                .expect("at most one"),
                live_retain: live_retain.map(mqttiumd_contract::retained::RetainMask::from_u16),
                now: Default::default(),
            },
        ))
        .expect("well formed"),
        payload: Some(bytes(b"gone")),
        digest: None,
    }
}

/// The Pending retained Will of a session of `owner` on `topic`.
fn pending_retained_will<S: DurableStore>(
    w: &mut World<S>,
    sequence: u64,
    client: &[u8],
    owner: &[u8],
    topic: &[u8],
) -> OperationId {
    let guard = opened(
        open_as(
            &mut w.store,
            w.epoch,
            sequence,
            client,
            Some(owner),
            None,
            false,
            Some(will(topic, Qos::AtLeastOnce, true)),
        ),
        w.epoch,
        sequence,
    );
    assert!(
        w.store
            .apply(&lifecycle(
                operation_id(w.epoch, sequence + 1),
                SessionAction::EndWill {
                    guard,
                    expiry: SessionExpiry::OnDisconnect,
                    observed_at: 0,
                    publish: true,
                },
            ))
            .committed_now()
    );
    guard.opened_by.expect("an Open")
}

/// A retained Will refused when it fires (its owner may no longer write its
/// topic) is consumed with no retained write and no receiver: the retained
/// value of its topic and every other row stay as they were. A mask on a
/// non-retained Will, and receivers without a mask on a retained one, stay
/// refused.
pub fn retained_will_refused_at_fire<S: DurableStore>(w: &mut World<S>) {
    // bob's retained Will sets the retained value of the topic.
    let bob = pending_retained_will(w, 300, b"bob-c", b"bob", b"r/w");
    let route_revision = w.store.snapshot().expect("snapshot").route_revision;
    let fired = will_message(w.epoch, route_revision, 302, bob, b"r/w", Some(0), None);
    assert!(w.store.apply(&fired).committed_now());
    let alice = pending_retained_will(w, 303, b"alice-c", b"alice", b"r/w");
    let before = w.store.snapshot().expect("snapshot");
    // Receivers without a mask on a retained Will: refused, nothing changes.
    let with_target = will_message(w.epoch, route_revision, 305, alice, b"r/w", None, Some(w.b));
    assert!(!w.store.apply(&with_target).committed_now());
    assert_eq!(
        owned_state(&w.store.snapshot().expect("snapshot")),
        owned_state(&before)
    );
    // Refused at fire: consumed, nothing else changes.
    let refused_fire = will_message(w.epoch, route_revision, 306, alice, b"r/w", None, None);
    let applied = w.store.apply(&refused_fire);
    assert!(applied.committed_now(), "{applied:?}");
    let after = w.store.snapshot().expect("snapshot");
    assert!(!after.wills.contains_key(&alice), "the Will is consumed");
    assert_eq!(
        after.retained, before.retained,
        "the retained value is untouched"
    );
    assert_eq!(after.sessions, before.sessions);
    assert_eq!(after.obligations, before.obligations);
    assert_eq!(after.payloads, before.payloads);
    assert_eq!(after.accounts.references, before.accounts.references);
    assert_eq!(after.accounts.payload_bytes, before.accounts.payload_bytes);
    assert_eq!(accounts_match_what_is_held(&after), Ok(()));
    // A mask on a non-retained Will stays refused.
    let carol = opened(
        open_as(
            &mut w.store,
            w.epoch,
            307,
            b"carol-c",
            Some(b"carol"),
            None,
            false,
            Some(will(b"r/w", Qos::AtLeastOnce, false)),
        ),
        w.epoch,
        307,
    );
    assert!(
        w.store
            .apply(&lifecycle(
                operation_id(w.epoch, 308),
                SessionAction::EndWill {
                    guard: carol,
                    expiry: SessionExpiry::OnDisconnect,
                    observed_at: 0,
                    publish: true,
                },
            ))
            .committed_now()
    );
    let masked = will_message(
        w.epoch,
        route_revision,
        309,
        carol.opened_by.expect("an Open"),
        b"r/w",
        Some(0),
        None,
    );
    assert!(!w.store.apply(&masked).committed_now());
}

/// Every test of this module against one store.
pub fn all<S: DurableStore>(make: &dyn Fn(StoreIncarnation, Limits) -> S) {
    let mut world = World::with_limits(make, limits());
    wills_at_every_qos(&mut world);
    open_by_other_user_refused_before_any_change(make);
    expired_unswept_session_keeps_its_owner(make);
    anonymous_is_one_principal(make);
    policy_revoked_erases_detached_without_will(make);
    a_page_of_wills_ends_at_its_limits(make);
    reconcile_purge_skips_started_and_is_idempotent(make);
    purge_fences_claims_until_its_last_page(make);
    super::retained_conformance::retained_records_producer_owner(make);
    super::retained_conformance::a_will_comes_with_its_claims(make);
    retained_will_refused_at_fire(&mut World::with_limits(make, limits()));
    super::retained_conformance::retained_replay_follows_current_rights(make);
}
