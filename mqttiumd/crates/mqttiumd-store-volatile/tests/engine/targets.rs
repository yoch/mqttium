//! A message to so many sessions that they are packed.
use mqttiumd_contract::command::Costs;
use mqttiumd_contract::wide::{MIN_WIDE_TARGETS, WideAdmit, WideMessage, WideTarget, WideTargets};
use mqttiumd_lab::store::ownership_conformance::open_command;

use super::*;

const RECEIVERS: u64 = MIN_WIDE_TARGETS as u64 + 1;

/// The message `sequence` to `receivers`; it names `stale` at a revision that
/// the session does not have.
fn wide<S>(
    world: &World<S>,
    sequence: u64,
    receivers: impl Iterator<Item = u64> + Clone,
    stale: Option<u64>,
) -> Command {
    let plain = world.admission(sequence, sequence as u16, b"wide", &[]);
    let Recipe::AdmitPublication(admit) = plain.recipe.get() else {
        unreachable!("an admission")
    };
    let targets = WideTargets::pack(receivers.map(|session| WideTarget {
        session: SessionId::new(session),
        session_revision: Revision::new(if stale == Some(session) { 2 } else { 1 }),
        effective_qos: Qos::AtLeastOnce,
        retain: false,
    }))
    .expect("in order");
    Command {
        payload: plain.payload.clone(),
        ..command(Recipe::WideAdmit(WideAdmit {
            operation: admit.operation,
            request: admit.request,
            publication: admit.publication,
            source: admit.source,
            route_revision: admit.route_revision,
            qos: admit.qos,
            retain: false,
            message: WideMessage {
                topic: admit.topic.clone(),
                payload: admit.payload,
                costs: Costs {
                    references: References::new(targets.len() as u64),
                    ..admit.costs
                },
                targets,
            },
        }))
    }
}

/// One session that may not receive the message stops it, wherever it is; a
/// session that ended stops only the messages that name it, and one that opens
/// in the same group stops none.
#[test]
fn one_wrong_receiver_stops_the_message_wherever_it_is() {
    each_case(|case| {
        let limits = Limits {
            budget: Budget::of(1 << 30),
            max_sessions: RECEIVERS as usize + 1,
            max_targets_per_admission: RECEIVERS as usize,
            ..roomy()
        };
        let mut twin = Twin::new(case, limits);
        for number in twin.state().sessions.len() as u64 + 1..=RECEIVERS {
            let client_id = number.to_be_bytes().to_vec();
            let create = AdminCommand::CreateSession { client_id };
            for store in [&mut twin.grouped.store, &mut twin.sequential.store] {
                store.admin(create.clone()).expect("a session");
            }
            twin.model.store.admin(create).expect("a session");
        }
        let everyone = 1..=RECEIVERS;
        let refused = |twin: &mut Twin, message: &Command| {
            let reply = twin.apply(message).reply();
            assert_eq!(reply, rejected(RejectReason::PreconditionFailed));
            assert!(twin.state().obligations.is_empty());
        };
        for (sequence, stale) in (1..).zip([1, 300, 512, RECEIVERS]) {
            let message = wide(&twin.model, sequence, everyone.clone(), Some(stale));
            refused(&mut twin, &message);
        }
        let session = SessionId::new(300);
        let ended = twin.each(|store| store.admin(AdminCommand::DeleteSession { session }));
        ended.expect("ended");
        let message = wide(&twin.model, 5, everyone.clone(), None);
        refused(&mut twin, &message);

        let mut twin = twin.reopen();
        let others = everyone.filter(|&number| number != 300);
        let message = wide(&twin.model, 6, others, None);
        let open = open_command(twin.model.epoch, 7, b"another", None, None, true, None);
        assert_eq!(committed_now(&twin.compare(&[open, message])), [true; 2]);
        let state = twin.reopen().state();
        assert_eq!(state.obligations.len() as u64, RECEIVERS - 1);
    });
}
