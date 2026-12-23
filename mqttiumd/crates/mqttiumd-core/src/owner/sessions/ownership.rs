//! A session belongs to the user who opened it. The core compares the
//! owner it holds (filled at the Open's commit and at recovery) before any
//! takeover effect: another user's CONNECT is refused (0x87) and the
//! incumbent is never closed. The store compares again and stays the
//! authority.

use super::super::*;
use crate::contract::effects::{OwnerAuthority, SubmitResult};
use crate::contract::opening::{
    EpochOpened, EpochOpening, OpeningOutcome, OpeningReply, StartupNonce,
};
use crate::contract::session::{SessionAction, SessionCancellations, SessionChange, SessionExpiry};
use alloc::vec::Vec;

const TURN: TurnGrant = TurnGrant {
    work_limit: WorkUnits::new(u64::MAX),
};

struct Taking(Vec<OwnedEffect>);
impl EffectSink for Taking {
    fn offer<'o>(
        &mut self,
        offer: crate::contract::effects::EffectOffer<'o>,
    ) -> crate::contract::effects::SubmitDecision<'o> {
        offer.submit_with(|effect: OwnedEffect| -> SubmitResult {
            self.0.push(effect);
            SubmitResult::Accepted
        })
    }
}

fn bound(n: u32) -> NonZeroU32 {
    NonZeroU32::new(n).unwrap()
}
fn bytes(value: &[u8]) -> SharedBytes {
    SharedBytes::copy_from(value, 128).unwrap()
}
fn apply(owner: &mut Owner, input: Input) -> Vec<(EffectId, Effect)> {
    let result = owner.step_checked(input, TURN);
    assert!(
        matches!(result, StepOutcome::Applied { .. }),
        "ownership_step_not_applied: {result:?}"
    );
    let mut sink = Taking(Vec::new());
    owner.dispatch(&mut sink);
    sink.0.into_iter().map(OwnedEffect::into_parts).collect()
}

/// A recovered persistent session: its id, ClientID and owner.
type Recovered<'a> = (u64, &'a [u8], Option<&'a [u8]>);

/// A recovered owner with the recovered persistent `sessions`.
fn world(sessions: &[Recovered<'_>]) -> Owner {
    let incarnation = StoreIncarnation::new(1);
    let epoch = RunEpoch::new(2);
    let mut opening = EpochOpening::new(incarnation, StartupNonce::new([7; 16]));
    let command = opening.submit(RunEpoch::new(1)).unwrap();
    let _ = opening
        .observe(OpeningReply {
            command,
            outcome: OpeningOutcome::Committed(EpochOpened { incarnation, epoch }),
        })
        .unwrap();
    let mut authority = OwnerAuthority::from_grant(opening.hand_over().unwrap(), bound(1)).unwrap();
    let outbox = authority
        .create_outbox(
            LogicalOwnerId::new(4),
            NonZeroUsize::new(256).unwrap(),
            bound(64),
        )
        .unwrap();
    let mut owner = Owner::new(
        OwnerConfig {
            max_sessions: bound(8),
            max_routes: bound(4),
            max_exchanges: bound(8),
            max_deliveries: bound(8),
            session_qos2_exchanges: NonZeroU32::MAX,
            account: AccountId::new(1),
            outgoing_bytes: 1 << 26,
            payload_bytes: PayloadBytes::new(1024),
            resolution_delay: LogicalDuration::new(10_000),
            retained_operations: bound(64),
            remembered_connections: bound(32),
            filter_key: FilterKey::new([7; 16]),
        },
        outbox,
    )
    .unwrap();
    let mut facts = Vec::from([
        RecoveredFact::Epoch {
            incarnation: owner.incarnation,
            epoch: owner.epoch,
        },
        RecoveredFact::Limits {
            max_targets_per_admission: 2,
            max_topic_bytes: 128,
            max_payload_bytes: PayloadBytes::new(128),
        },
        RecoveredFact::RouteTable {
            revision: Revision::new(0),
        },
    ]);
    for &(id, client, user) in sessions {
        facts.push(RecoveredFact::Session {
            session: SessionId::new(id),
            client_id: bytes(client),
            revision: Revision::new(1),
            expiry: SessionExpiry::Never,
            opened_by: None,
            detached: None,
            owner: user.map(bytes),
        });
    }
    let _ = apply(
        &mut owner,
        Input::Recovery {
            facts: BoundedVec::from_slice(&facts, facts.len()).unwrap(),
            last: true,
        },
    );
    owner
}

fn connect(
    owner: &mut Owner,
    connection: u64,
    client: &[u8],
    user: Option<&[u8]>,
) -> Vec<(EffectId, Effect)> {
    apply(
        owner,
        Input::OpenSessionWillAt {
            connection: ConnectionGeneration::new(connection),
            client_id: bytes(client),
            clean_start: false,
            expiry: SessionExpiry::Never,
            now: 1,
            will: None,
            owner: user.map(bytes),
        },
    )
}

fn persisted_owner(effects: &[(EffectId, Effect)]) -> Option<Option<SharedBytes>> {
    effects.iter().find_map(|(_, effect)| match effect {
        Effect::Persist { command } => match command.recipe.get() {
            crate::contract::command::Recipe::SessionLifecycle(lifecycle) => {
                match &lifecycle.action {
                    SessionAction::OpenWillAt { owner, .. } => Some(owner.clone()),
                    _ => None,
                }
            }
            _ => None,
        },
        _ => None,
    })
}

fn refused_not_authorized(effects: &[(EffectId, Effect)], connection: u64) -> bool {
    effects.iter().any(|(_, effect)| {
        matches!(effect, Effect::SessionRefused { connection: c, reason: 0x87 }
            if *c == ConnectionGeneration::new(connection))
    })
}

fn closes(effects: &[(EffectId, Effect)]) -> bool {
    effects
        .iter()
        .any(|(_, effect)| matches!(effect, Effect::CloseConnection { .. }))
}

/// Commits the Open among `effects` as a resume of `session`.
fn commit_open(
    owner: &mut Owner,
    effects: &[(EffectId, Effect)],
    session: u64,
    present: bool,
) -> Vec<(EffectId, Effect)> {
    let (effect, operation) = effects
        .iter()
        .find_map(|(effect, item)| match item {
            Effect::Persist { command } => Some((*effect, command.recipe.operation())),
            _ => None,
        })
        .expect("an Open");
    apply(
        owner,
        Input::StoreResult {
            effect,
            operation,
            reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                SessionChange::Opened {
                    session: SessionId::new(session),
                    revision: Revision::new(1),
                    session_present: present,
                    expiry: SessionExpiry::Never,
                    retired: None,
                    route_revision: Revision::new(0),
                    cancelled: SessionCancellations::default(),
                },
            ))),
        },
    )
}

#[test]
fn takeover_by_other_user_leaves_incumbent_connected() {
    let mut owner = world(&[(1, b"shared", Some(b"alice"))]);
    // alice resumes her recovered session on connection 1.
    let first = connect(&mut owner, 1, b"shared", Some(b"alice"));
    assert_eq!(persisted_owner(&first), Some(Some(bytes(b"alice"))));
    let _ = commit_open(&mut owner, &first, 1, true);
    assert_eq!(owner.session_of(ConnectionGeneration::new(1)), Some(0));
    // bob presents her ClientID: refused, nothing submitted, alice kept.
    let bob = connect(&mut owner, 2, b"shared", Some(b"bob"));
    assert!(refused_not_authorized(&bob, 2), "{bob:?}");
    assert!(!closes(&bob), "the incumbent was closed: {bob:?}");
    assert_eq!(persisted_owner(&bob), None);
    assert!(owner.lifecycle.is_empty());
    assert_eq!(owner.session_of(ConnectionGeneration::new(1)), Some(0));
    // alice herself takes over as today: her old connection is closed.
    let again = connect(&mut owner, 3, b"shared", Some(b"alice"));
    assert!(closes(&again));
    assert_eq!(persisted_owner(&again), Some(Some(bytes(b"alice"))));
}

#[test]
fn anonymous_is_one_principal() {
    let mut owner = world(&[(1, b"anon", None), (2, b"named", Some(b"carol"))]);
    // Two anonymous clients resume each other's session.
    let first = connect(&mut owner, 1, b"anon", None);
    assert_eq!(persisted_owner(&first), Some(None));
    let _ = commit_open(&mut owner, &first, 1, true);
    let second = connect(&mut owner, 2, b"anon", None);
    assert!(!refused_not_authorized(&second, 2));
    assert_eq!(persisted_owner(&second), Some(None));
    // A named user may not resume an anonymous session, the empty name
    // included, nor an anonymous client a named one.
    let mut owner = world(&[(1, b"anon", None), (2, b"named", Some(b"carol"))]);
    for (connection, client, user) in [
        (3, &b"anon"[..], Some(&b"carol"[..])),
        (4, b"anon", Some(b"")),
        (5, b"named", None),
    ] {
        let effects = connect(&mut owner, connection, client, user);
        assert!(refused_not_authorized(&effects, connection), "{effects:?}");
        assert_eq!(persisted_owner(&effects), None);
    }
    // The owner of a session committed in this run is the Open's.
    let opened = connect(&mut owner, 6, b"named", Some(b"carol"));
    let _ = commit_open(&mut owner, &opened, 2, true);
    let index = owner.session_of(ConnectionGeneration::new(6)).unwrap();
    assert_eq!(
        owner.sessions.as_slice()[index].owner,
        Some(bytes(b"carol"))
    );
}
