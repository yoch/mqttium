//! The retained values: what a replay gives, and what a refusal, an overwrite
//! or the end of a copy leaves of them.
use mqttiumd_contract::capacity::Resource;
use mqttiumd_contract::ids::{PayloadId, PayloadSeq};
use mqttiumd_contract::replay_page::InlineBounds;
use mqttiumd_lab::store::conformance::admission_in;
use mqttiumd_lab::store::replay_conformance;
use std::cell::RefCell;

use super::*;

const QOS1: Qos = Qos::AtLeastOnce;

fn many() -> Limits {
    Limits {
        exchange_slots: ExchangeSlots::new(256),
        ..roomy()
    }
}

/// The message `sequence` on `topic`, at `qos` for `targets`, to retain.
fn value(
    twin: &Twin,
    routes: Revision,
    sequence: u64,
    topic: &[u8],
    payload: &[u8],
    qos: Qos,
    targets: &[SessionId],
) -> Command {
    let (world, packet) = (&twin.model, sequence as u16 + 1);
    let (epoch, producer) = (world.epoch, world.producer);
    let message = admission_in(epoch, routes, producer, sequence, packet, payload, targets);
    kept_as(&message, None, |admit| {
        admit.topic = SharedBytes::copy_from(topic, 256).expect("fits");
        admit.qos = qos;
        admit.costs.exchange_slots = ExchangeSlots::new(u64::from(qos == Qos::ExactlyOnce));
    })
}

pub(super) fn payload_id(epoch: RunEpoch, sequence: u64) -> PayloadId {
    let owner = operation_id(epoch, sequence).owner();
    PayloadId::new(INCARNATION, epoch, owner, PayloadSeq::new(sequence))
}

/// The topics and the contents that wait for `session`.
pub(super) fn waiting(twin: &mut Twin, session: SessionId) -> Vec<(Vec<u8>, Vec<u8>)> {
    let page = twin.each(|store| store.read_work(session, None, 8));
    let page = page.expect("healthy");
    assert!(page.next.is_none(), "one page");
    let items = page.items.as_slice().iter();
    items
        .map(|item| {
            (
                item.topic.as_slice().to_vec(),
                item.payload.as_slice().to_vec(),
            )
        })
        .collect()
}

/// Eight filters select each topic up to eight times: the replay needs more
/// references than there are, or gives one copy for each filter that matches.
#[test]
fn a_replay_without_room_for_its_references_is_refused_whole() {
    each_case(|case| {
        for (references, fits) in [(16, false), (1024, true)] {
            let limits = Limits {
                references: Shares::of(references),
                ..many()
            };
            let mut twin = Twin::new(case, limits);
            let (epoch, c) = (twin.model.epoch, twin.model.c);
            let routes = twin.model.route_revision;
            let long = "x".repeat(200);
            let topics: Vec<_> = (0..4).map(|n| format!("a/{long}{n}")).collect();
            for (sequence, topic) in (1..).zip(&topics) {
                let value = value(&twin, routes, sequence, topic.as_bytes(), b"v", QOS1, &[]);
                assert!(twin.apply(&value).committed_now());
            }
            let first = topics[0].as_bytes();
            let filters: [&[u8]; 8] = [
                b"#", b"a/#", b"a/+", b"+/+", b"+/#", b"a/+/#", b"+/+/#", first,
            ];
            let reply = twin.apply(&replay(epoch, 10, c, routes, 100_000, QOS1, &filters));
            let copies = twin.state().obligations.len();
            if fits {
                assert!(reply.committed_now());
                assert_eq!(copies, 7 * 4 + 1);
            } else {
                let refused = RejectReason::CapacityExceeded(Resource::References);
                assert_eq!((reply.reply(), copies), (rejected(refused), 0));
            }
            twin.reopen();
        }
    });
}

/// A replay serves what the members of its group before it retained, replaced
/// and cleared, but nothing of those that were refused.
#[test]
fn a_replay_serves_what_its_group_has_retained_so_far() {
    each_case(|case| {
        let mut twin = Twin::new(case, many());
        let (epoch, b, c) = (twin.model.epoch, twin.model.b, twin.model.c);
        let routes = twin.model.route_revision;
        let next = Revision::new(routes.get() + 1);
        let of = |routes, sequence, topic: &[u8], payload: &[u8], targets: &[SessionId]| {
            value(&twin, routes, sequence, topic, payload, QOS1, targets)
        };
        let old: [&[u8]; 3] = [b"g/cleared", b"g/kept", b"g/replaced"];
        let seeds: Vec<_> = (1..)
            .zip(old)
            .map(|(n, topic)| of(routes, n, topic, b"old", &[]))
            .collect();
        // Refused once the value that it replaces was found: its receiver is
        // of another revision.
        let refused = twin.model.admission(7, 8, b"refused", &[b]);
        let refused = kept_as(&refused, None, |admit| {
            admit.topic = SharedBytes::copy_from(old[1], 256).expect("fits");
            admit.targets.as_mut_slice()[0].session_revision = Revision::new(99);
        });
        let group = [
            of(routes, 4, b"g/replaced", b"new", &[]),
            of(routes, 5, b"g/cleared", b"", &[]),
            of(routes, 6, b"g/new/below", b"new", &[]),
            refused,
            replay(epoch, 8, b, next, 100_000, QOS1, &[b"g/#"]),
            replay(epoch, 9, c, routes, 200_000, QOS1, &[b"g/#"]),
            of(next, 10, b"g/kept", b"", &[]),
            replay(epoch, 11, b, next, 300_000, QOS1, &[b"g/#"]),
        ];
        assert_eq!(committed_now(&twin.compare(&seeds)), [true; 3]);
        assert_eq!(
            committed_now(&twin.compare(&group)),
            [true, true, true, false, false, true, true, true]
        );
        let mut twin = twin.reopen();
        let row = |topic: &[u8], payload: &[u8]| (topic.to_vec(), payload.to_vec());
        let kept = row(b"g/kept", b"old");
        let rest = [row(b"g/new/below", b"new"), row(b"g/replaced", b"new")];
        assert_eq!(waiting(&mut twin, b), rest);
        assert_eq!(
            waiting(&mut twin, c),
            [kept, rest[0].clone(), rest[1].clone()]
        );
    });
}

/// A retained message at QoS 2 shares its content with one copy. The end of
/// the copy, the PUBREL and an overwrite come in every order that they may.
#[test]
fn the_end_of_a_copy_and_the_release_leave_the_retained_value() {
    each_case(|case| {
        for order in [
            [0, 1, 2],
            [1, 0, 2],
            [2, 0, 1],
            [2, 1, 0],
            [0, 2, 1],
            [1, 2, 0],
        ] {
            let mut twin = Twin::new(case, many());
            let (epoch, b, c) = (twin.model.epoch, twin.model.b, twin.model.c);
            let routes = twin.model.route_revision;
            let two = Qos::ExactlyOnce;
            let shared = value(&twin, routes, 1, b"s/1", b"shared", two, &[b]);
            let copy = delivery(epoch, 1, 0);
            for command in [&shared, &claim(epoch, 2, copy, b, 7)] {
                assert!(twin.apply(command).committed_now());
            }
            let steps = [
                finish(epoch, 3, copy, b, 7, 2),
                twin.model.release(4, 2, 1),
                value(&twin, routes, 5, b"s/1", b"next", QOS1, &[]),
            ];
            let mut left = vec![0, 1, 2];
            for step in order {
                assert!(twin.apply(&steps[step]).committed_now());
                left.retain(|other| *other != step);
                let state = twin.state();
                let overwritten = !left.contains(&2);
                let held = u64::from(left.contains(&0)) + u64::from(!overwritten);
                let content = state.payloads.get(&payload_id(epoch, 1));
                assert_eq!(content.map_or(0, |content| content.references), held);
                let kept = &state.retained[b"s/1".as_slice()];
                let of = if overwritten { 5 } else { 1 };
                assert_eq!(kept.publication, publication_id(epoch, of));
            }
            let mut twin = twin.reopen();
            let replay = replay(epoch, 6, c, routes, 100_000, QOS1, &[b"s/#"]);
            assert!(twin.apply(&replay).committed_now());
            assert_eq!(waiting(&mut twin, c), [(b"s/1".to_vec(), b"next".to_vec())]);
        }
    });
}

/// What a replay froze is given as it was, also once the store was closed.
#[test]
fn a_retained_value_and_its_replay_survive_a_reopening() {
    each_case(|case| {
        let mut twin = Twin::new(case, many());
        let (epoch, b, routes) = (twin.model.epoch, twin.model.b, twin.model.route_revision);
        let frozen = value(&twin, routes, 1, TOPIC, b"frozen", QOS1, &[]);
        let replay = replay(epoch, 2, b, routes, 1000, Qos::AtMostOnce, &[TOPIC]);
        assert_eq!(committed_now(&twin.compare(&[frozen, replay])), [true; 2]);
        let mut twin = twin.reopen();
        let page = twin.each(|store| store.read_work(b, None, 8));
        let page = page.expect("healthy");
        let [copy] = page.items.as_slice() else {
            panic!("one copy: {page:?}");
        };
        assert!(copy.retain);
        assert_eq!(copy.payload.as_slice(), b"frozen");
    });
}

/// Nothing keeps the publication of a message at QoS 1 for nobody.
#[test]
fn a_message_for_nobody_leaves_no_publication() {
    each_case(|case| {
        let mut twin = Twin::new(case, many());
        let message = qos1(&twin.model.admission(1, 1, b"x", &[]));
        assert!(twin.apply(&message).committed_now());
        assert!(twin.reopen().state().publications.is_empty());
    });
}

/// Runs a check of the replays given by pages, which closes the store and
/// opens it again.
fn by_pages(
    case: Case,
    check: impl Fn(&dyn Fn(StoreIncarnation, Limits) -> LogStore, &dyn Fn(LogStore) -> LogStore),
) {
    let paged = |mut store: LogStore| {
        store.set_inline_replays(InlineBounds::FORMAT);
        store
    };
    let last = RefCell::new(None);
    let make = |incarnation, limits| {
        let files = Files::new(case);
        let store = files.create(incarnation, limits);
        *last.borrow_mut() = Some(files);
        paged(store)
    };
    check(&make, &|store| {
        let mut last = last.borrow_mut();
        let files: &mut Files = last.as_mut().expect("a store");
        let store = files.reopen(store);
        // From the log and from a checkpoint in turn.
        files.case.checkpointed = !files.case.checkpointed;
        paged(store)
    });
}

#[test]
fn a_large_replay_comes_in_pages() {
    each_case(|case| {
        by_pages(case, replay_conformance::a_large_replay_comes_in_pages);
        by_pages(case, |make, _| {
            replay_conformance::the_identities_of_a_page_are_closed_with_its_receipt(make);
        });
    });
}

/// Long histories, with the contents in the file: a test beside the store
/// plays them with the contents in memory.
#[test]
fn a_store_replays_as_the_reference_does() {
    let case = Case {
        contents: Contents::OnFile,
        checkpointed: true,
    };
    by_pages(
        case,
        replay_conformance::a_store_replays_as_the_reference_does,
    );
}
