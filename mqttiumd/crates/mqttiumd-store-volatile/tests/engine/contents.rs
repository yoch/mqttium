//! The contents of the messages: how long each is held, by whom, and that one
//! never takes the place or the identity of another.
use mqttiumd_contract::ids::{OperationSeq, PayloadId, PayloadSeq, PublicationSeq};
use mqttiumd_contract::receipts::ReceiptOrigin;

use super::retained::{payload_id, waiting};
use super::*;

fn many() -> Limits {
    Limits {
        exchange_slots: ExchangeSlots::new(256),
        ..roomy()
    }
}

/// What waits for `session`, by content.
fn contents(twin: &mut Twin, session: SessionId) -> Vec<Vec<u8>> {
    let waiting = waiting(twin, session);
    waiting.into_iter().map(|(_, content)| content).collect()
}

/// At QoS 2 a message outlives its content until its PUBREL. A content that
/// comes after it is not taken for its own, nor ended with it.
#[test]
fn a_message_without_its_content_never_takes_another() {
    each_case(|case| {
        let mut twin = Twin::new(case, many());
        let (epoch, b) = (twin.model.epoch, twin.model.b);
        let copy = delivery(epoch, 1, 0);
        let first = twin.model.admission(1, 2, b"first", &[b]);
        let second = twin.model.admission(2, 3, b"other", &[b]);
        for command in [
            &first,
            &claim(epoch, 10, copy, b, 1),
            &finish(epoch, 11, copy, b, 1, 10),
            &second,
        ] {
            assert!(twin.apply(command).committed_now());
        }
        let mut twin = twin.reopen();
        assert_eq!(twin.state().publications.len(), 2);
        assert!(!twin.apply(&first).committed_now());
        let release = twin.model.release(12, 2, 1);
        assert!(twin.apply(&release).committed_now());
        let mut twin = twin.reopen();
        assert_eq!(twin.state().publications.len(), 1);
        assert_eq!(contents(&mut twin, b), [b"other"]);
    });
}

/// A copy under way holds its content, whatever comes and leaves after it.
#[test]
fn a_content_that_a_claim_needs_stays() {
    each_case(|case| {
        let mut twin = Twin::new(case, many());
        let (epoch, b) = (twin.model.epoch, twin.model.b);
        let copy = |publication| delivery(epoch, publication, 0);
        for command in [
            twin.model.admission(1, 2, b"first", &[b]),
            claim(epoch, 10, copy(1), b, 1),
            twin.model.admission(2, 3, b"second", &[b]),
            claim(epoch, 11, copy(2), b, 2),
            finish(epoch, 12, copy(2), b, 2, 11),
            twin.model.admission(3, 4, b"third", &[b]),
        ] {
            assert!(twin.apply(&command).committed_now());
        }
        let mut twin = twin.reopen();
        let both = [b"first".to_vec(), b"third".to_vec()];
        assert_eq!(contents(&mut twin, b), both);
        let end = finish(epoch, 13, copy(1), b, 1, 10);
        assert!(twin.apply(&end).committed_now());
        let mut twin = twin.reopen();
        assert_eq!(twin.state().payloads.len(), 1);
        assert_eq!(contents(&mut twin, b), both[1..]);
    });
}

/// The replay of a topic, the PUBREL of the value that was replaced and the
/// end of the one that replaced it find each its own content.
#[test]
fn a_retained_value_is_not_taken_for_the_one_before_it() {
    each_case(|case| {
        let mut twin = Twin::new(case, many());
        let (epoch, b, c) = (twin.model.epoch, twin.model.b, twin.model.c);
        let routes = twin.model.route_revision;
        let value = |twin: &Twin, sequence, payload: &[u8]| {
            let packet = sequence as u16 + 1;
            kept(&twin.model.admission(sequence, packet, payload, &[]), None)
        };
        let qos = Qos::AtLeastOnce;
        for command in [
            value(&twin, 1, b"old"),
            value(&twin, 2, b"new"),
            replay(epoch, 10, c, routes, qos, &[TOPIC]),
            twin.model.release(11, 2, 1),
        ] {
            assert!(twin.apply(&command).committed_now());
        }
        twin.serve(c, 14, 100_000);
        let mut twin = twin.reopen();
        assert_eq!(contents(&mut twin, c), [b"new"]);
        assert_eq!(twin.state().payloads.len(), 1);

        // The value leaves and its copy stays.
        twin.model.route_revision = twin.state().route_revision;
        let live = twin.model.admission(4, 5, b"live", &[b]);
        for command in [value(&twin, 3, b""), live] {
            assert!(twin.apply(&command).committed_now());
        }
        let mut twin = twin.reopen();
        assert_eq!(contents(&mut twin, c), [b"new"]);
        let copy = delivery(epoch, 100_000, 0);
        for command in [
            claim(epoch, 12, copy, c, 1),
            finish(epoch, 13, copy, c, 1, 12),
        ] {
            assert!(twin.apply(&command).committed_now());
        }
        let mut twin = twin.reopen();
        assert_eq!(twin.state().payloads.len(), 1);
        assert_eq!(contents(&mut twin, b), [b"live"]);
    });
}

/// `message` under the identities of others.
fn named(message: &Command, publication: u64, payload: u64) -> Command {
    altered(message, |admit| {
        let epoch = admit.operation.epoch();
        admit.publication = publication_id(epoch, publication);
        admit.payload.id = payload_id(epoch, payload);
        for target in admit.targets.as_mut_slice() {
            target.delivery.publication = admit.publication;
        }
    })
}

/// The identity of a content is refused to a second message, though nothing
/// is left of the first but its receipt, then not even that.
#[test]
fn the_identity_of_a_content_is_used_once() {
    an_identity_is_used_once(|sequence, old| (sequence, old));
}

/// So is the identity of a publication, whose content is new.
#[test]
fn the_identity_of_a_publication_is_used_once() {
    an_identity_is_used_once(|sequence, old| (old, sequence));
}

/// `identities` are the publication and the content of a message, of its own
/// number and of the one it takes from another.
fn an_identity_is_used_once(identities: fn(u64, u64) -> (u64, u64)) {
    each_case(|case| {
        let mut twin = Twin::new(case, many());
        let epoch = twin.model.epoch;
        let of = |sequence, old| {
            let packet = sequence as u16 + 1;
            let message = twin.model.admission(sequence, packet, b"alone", &[]);
            let (publication, payload) = identities(sequence, old);
            named(&message, publication, payload)
        };
        let [first, group, receipt, restart, own] =
            [(1, 1), (2, 1), (3, 1), (4, 1), (5, 5)].map(|(sequence, old)| of(sequence, old));
        let [collected, again, last] =
            [(6, 1), (7, 1), (8, 8)].map(|(sequence, old)| of(sequence, old));
        let refused = rejected(RejectReason::PreconditionFailed);
        let both = twin.compare(&[first, group]);
        assert_eq!(committed_now(&both), [true, false]);
        assert_eq!(both[1].reply(), refused, "in its group");
        assert_eq!(twin.state().payloads.len(), 0);
        assert_eq!(twin.apply(&receipt).reply(), refused, "with its receipt");
        let mut twin = twin.reopen();
        assert_eq!(twin.apply(&restart).reply(), refused, "after a restart");
        assert!(twin.apply(&own).committed_now());

        let mut closure = ReceiptClosure::empty(ReceiptOrigin::of(operation_id(epoch, 1)));
        twin.collect(closure);
        closure.through = OperationSeq::new(5);
        closure.publication_through = PublicationSeq::new(5);
        closure.payload_through = PayloadSeq::new(5);
        twin.collect(closure);
        let state = twin.state();
        assert_eq!((state.operations.len(), state.publications.len()), (0, 2));
        assert_eq!(twin.apply(&collected).reply(), refused, "once collected");
        let mut twin = twin.reopen();
        assert_eq!(twin.apply(&again).reply(), refused, "and restarted");
        assert!(twin.apply(&last).committed_now());
    });
}

/// Neither the publication nor the content of a message that is held is given
/// to another: not to a second message, not to the value that replaces it.
#[test]
fn what_a_held_message_is_named_by_is_refused_to_another() {
    each_case(|case| {
        let mut twin = Twin::new(case, many());
        let (epoch, b) = (twin.model.epoch, twin.model.b);
        let of = |sequence: u64, targets: &[SessionId]| {
            let packet = sequence as u16;
            qos1(&(twin.model).admission(sequence, packet, b"value", targets))
        };
        let live = of(1, &[b]);
        let retained = kept(&of(2, &[]), None);
        let others = [
            named(&of(3, &[b]), 1, 3),
            named(&of(4, &[b]), 4, 1),
            kept(&named(&of(5, &[]), 2, 5), None),
            kept(&named(&of(6, &[]), 6, 2), None),
        ];
        assert_eq!(committed_now(&twin.compare(&[live, retained])), [true; 2]);
        let mut twin = twin.reopen();
        for other in &others {
            let reply = twin.apply(other);
            assert_eq!(reply.reply(), rejected(RejectReason::PreconditionFailed));
            assert!(reply.wrote(), "the refusal is remembered");
        }
        let state = twin.reopen().state();
        assert_eq!(state.obligations.len(), 1);
        let kept = &state.retained[TOPIC];
        assert_eq!(kept.publication, publication_id(epoch, 2));
        let held: Vec<PayloadId> = state.payloads.keys().copied().collect();
        assert_eq!(held, [payload_id(epoch, 1), payload_id(epoch, 2)]);
    });
}

/// Seven messages to two receivers, whose copies end in one group, and two of
/// them replaced meanwhile.
#[test]
fn copies_that_end_in_one_group_leave_what_they_leave_one_by_one() {
    each_case(|case| {
        let mut twin = Twin::new(case, many());
        let (epoch, b, c) = (twin.model.epoch, twin.model.b, twin.model.c);
        let message = |twin: &Twin, sequence, topic: u64, qos| {
            let packet = sequence as u16 + 1;
            let message = twin.model.admission(sequence, packet, b"payload", &[b, c]);
            let message = altered(&message, |admit| {
                let topic = format!("t/{topic}");
                admit.topic = SharedBytes::copy_from(topic.as_bytes(), 256).expect("fits");
                admit.qos = qos;
                admit.costs.exchange_slots = ExchangeSlots::new(u64::from(qos == Qos::ExactlyOnce));
            });
            kept(&message, None)
        };
        let qos = Qos::AtLeastOnce;
        let messages: Vec<_> = (1..8).map(|n| message(&twin, n, n, qos)).collect();
        let copies: Vec<_> = [(0, b), (1, c)]
            .into_iter()
            .flat_map(|(index, target)| (1..8).map(move |n| (n, index, target)))
            .collect();
        let (claims, mut ends): (Vec<_>, Vec<_>) = (100..)
            .zip(&copies)
            .map(|(sequence, &(n, index, target))| {
                let (copy, packet) = (delivery(epoch, n, index), n as u16);
                (
                    claim(epoch, sequence, copy, target, packet),
                    finish(epoch, sequence + 100, copy, target, packet, sequence),
                )
            })
            .unzip();
        ends.insert(9, message(&twin, 50, 2, Qos::ExactlyOnce));
        ends.insert(5, message(&twin, 51, 7, qos));
        for group in [messages, claims, ends] {
            let replies = twin.compare(&group);
            assert!(replies.iter().all(Applied::committed_now), "{replies:?}");
        }
        let state = twin.reopen().state();
        assert_eq!((state.payloads.len(), state.obligations.len()), (7, 4));
    });
}

/// Each replay has its own publication; they share the content of the value.
#[test]
fn the_copies_of_several_replays_share_one_content() {
    each_case(|case| {
        let mut twin = Twin::new(case, many());
        let world = &twin.model;
        let (epoch, qos) = (world.epoch, Qos::AtLeastOnce);
        let sessions = [world.b, world.c, world.producer];
        let first = kept(&qos1(&world.admission(1, 2, b"value", &[])), None);
        assert!(twin.apply(&first).committed_now());
        let copy = |n: usize| delivery(epoch, 100_000 * (n as u64 + 1), 0);
        // The page of the replay `n`, which is open.
        let served = |twin: &Twin, n: usize| {
            let numbers = (15 + n as u64, copy(n).publication.sequence().get());
            let mut pages = pages(&twin.state(), epoch, sessions[n], numbers, at(0));
            assert_eq!(pages.len(), 1);
            pages.remove(0)
        };
        for (n, session) in sessions.into_iter().enumerate() {
            let routes = twin.state().route_revision;
            let subscribed = replay(epoch, 10 + n as u64, session, routes, qos, &[b"#"]);
            assert!(twin.apply(&subscribed).committed_now());
        }
        let claimed = |n: usize| claim(epoch, 20 + n as u64, copy(n), sessions[n], 1);
        let ended = |n: usize| {
            let claimed_as = 20 + n as u64;
            finish(epoch, 30 + n as u64, copy(n), sessions[n], 1, claimed_as)
        };
        for n in 0..2 {
            let page = served(&twin, n);
            let group = [page, claimed(n)];
            assert_eq!(committed_now(&twin.compare(&group)), [true; 2]);
        }
        // Between two ends, one more replay takes the content.
        let group = [ended(0), served(&twin, 2), ended(1)];
        assert_eq!(committed_now(&twin.compare(&group)), [true; 3]);
        let mut twin = twin.reopen();
        let content = &twin.state().payloads[&payload_id(epoch, 1)];
        assert_eq!(content.references, 2);
        twin.model.route_revision = twin.state().route_revision;
        let newer = kept(&qos1(&twin.model.admission(40, 3, b"newer", &[])), None);
        let group = [claimed(2), newer, ended(2)];
        assert_eq!(committed_now(&twin.compare(&group)), [true; 3]);
        let held: Vec<_> = twin.reopen().state().payloads.into_keys().collect();
        assert_eq!(held, [payload_id(epoch, 40)]);
    });
}

/// The ends of copies in one group, of which the last find no slot for their
/// receipt: those keep their copy, the others leave.
#[test]
fn an_end_without_a_receipt_slot_leaves_only_its_own_copy() {
    each_case(|case| {
        for (messages, free) in [(1, 0), (1, 1), (1, 2), (6, 4), (6, 5)] {
            // One message to two, or six of which one copy each ends.
            let ending = if messages == 1 { 2 } else { messages };
            let limits = Limits {
                receipt_slots: ReceiptLimit {
                    slots: messages + ending + free,
                    control: 0,
                },
                ..many()
            };
            let mut twin = Twin::new(case, limits);
            let (epoch, b, c) = (twin.model.epoch, twin.model.b, twin.model.c);
            let sent: Vec<_> = (1..=messages)
                .map(|n| qos1(&(twin.model).admission(n, n as u16, b"live", &[b, c])))
                .collect();
            let (claims, ends): (Vec<_>, Vec<_>) = (0..ending)
                .map(|n| {
                    let (copy, target) = match messages {
                        1 => (delivery(epoch, 1, n as u32), [b, c][n as usize]),
                        _ => (delivery(epoch, n + 1, 0), b),
                    };
                    let packet = n as u16 + 1;
                    (
                        claim(epoch, 10 + n, copy, target, packet),
                        finish(epoch, 20 + n, copy, target, packet, 10 + n),
                    )
                })
                .unzip();
            assert!(twin.compare(&sent).iter().all(Applied::committed_now));
            assert!(twin.compare(&claims).iter().all(Applied::committed_now));
            let committed: Vec<bool> = (0..ending).map(|n| n < free).collect();
            assert_eq!(committed_now(&twin.compare(&ends)), committed);
            let state = twin.reopen().state();
            assert_eq!(state.obligations.len() as u64, 2 * messages - free);
        }
    });
}
