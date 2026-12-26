//! The shared subscriptions (MQTT 5.0, 4.8.2): the member that each group
//! chooses, and the copies that a session gets for itself and for its groups.

use super::copied_identifiers::{
    answers, commit, connect_with, copies, named, packet, publish, run, will,
};
use super::groups::Published;
use super::routing::{Refusal, Selection};
use super::wide_commands::{CONN, applied, bytes, command, world_with};
use super::*;
use crate::contract::access::AccessCheck;
use crate::contract::pubsub::{FilterList, SubscriptionFilter, SubscriptionOptions};
use crate::contract::session::SessionExpiry;
use crate::contract::wide::MIN_WIDE_TARGETS;
use alloc::sync::Arc;
use alloc::vec;
use alloc::vec::Vec;

fn connect(owner: &mut Owner, session: u64) {
    connect_with(owner, session, 8, 65_536);
}

/// `session`, connected, is what an Open would have made of it if it ended with
/// its connection, which this returns: its messages are in memory.
fn in_memory(owner: &mut Owner, session: u64) -> ConnectionGeneration {
    let (id, connection) = (
        SessionId::new(session),
        ConnectionGeneration::new(CONN + session),
    );
    let &row = owner.session_by_id.get(&id).expect("held");
    owner.sessions.as_mut_slice()[row].in_memory = true;
    owner.begin_line(id, connection);
    connection
}

fn disconnect(owner: &mut Owner, session: u64) {
    let connection = ConnectionGeneration::new(CONN + session);
    run(owner, Input::ConnectionClosed { connection });
}

/// `session` subscribes to `filter`, with the identifier `id`.
fn subscribe(owner: &mut Owner, session: u64, filter: &str, qos: Qos, id: Option<u32>) -> u8 {
    let filter = SubscriptionFilter {
        filter: bytes(filter.as_bytes()),
        qos,
        options: SubscriptionOptions::DEFAULT,
        identifier: id.map(|id| SubscriptionId::new(id).expect("an identifier")),
    };
    let of = InboundPacket::Subscribe {
        denied: 0,
        packet_id: InboundPacketId::new(1).unwrap(),
        filters: FilterList::copy_from(&[filter]).unwrap(),
    };
    answers(owner, session, of)[0]
}

fn unsubscribe(owner: &mut Owner, session: u64, filter: &str) -> u8 {
    let of = InboundPacket::Unsubscribe {
        packet_id: InboundPacketId::new(1).unwrap(),
        filters: FilterList::copy_from(&[bytes(filter.as_bytes())]).unwrap(),
    };
    answers(owner, session, of)[0]
}

const ZERO: (Qos, bool) = (Qos::AtMostOnce, false);
const ONE: (Qos, bool) = (Qos::AtLeastOnce, false);

/// Who gets the copies in `effects`, with their identifiers.
fn sent(effects: &[(EffectId, Effect)]) -> Vec<(u64, Vec<u32>)> {
    let mut sent: Vec<_> = (copies(effects).into_iter())
        .map(|(to, ids, _)| (to, ids))
        .collect();
    sent.sort_unstable();
    sent
}

/// A group gets one copy of a message, and its members get them in turn. A
/// group ends with its last member. One that lacks its name, or its filter, is
/// refused.
#[test]
fn the_members_of_a_group_get_its_messages_in_turn() {
    let mut owner = world_with(4, 16);
    for session in 2..=4 {
        connect(&mut owner, session);
        let qos = Qos::AtLeastOnce;
        assert_eq!(subscribe(&mut owner, session, "$share/g/c/+", qos, None), 1);
        assert_eq!(subscribe(&mut owner, session, "$share/g", qos, None), 0x8f);
    }
    let mut order = 0;
    let mut turns = |owner: &mut Owner, of: [u64; 4]| {
        for to in of {
            order += 1;
            let effects = applied(owner, publish(order, ZERO, b"c/x", None));
            assert_eq!(sent(&effects), [(to, vec![])], "message {order}");
        }
    };
    turns(&mut owner, [2, 3, 4, 2]);
    // The last member takes the place of the one that leaves.
    assert_eq!(unsubscribe(&mut owner, 2, "$share/g/c/+"), 0);
    turns(&mut owner, [3, 4, 3, 4]);
    for session in [3, 4] {
        assert!(!owner.route_index.groups.is_empty());
        assert_eq!(unsubscribe(&mut owner, session, "$share/g/c/+"), 0);
    }
    assert!(owner.route_index.groups.is_empty());
    assert_eq!(owner.route_index.listed().1[1], 0);
    order += 1;
    let effects = applied(&mut owner, publish(order, ZERO, b"c/x", None));
    assert!(sent(&effects).is_empty());
}

/// A member of the test of the rule.
#[derive(Clone, Copy, Debug)]
struct Member {
    /// Its Receive Maximum, if it is connected.
    window: Option<u16>,
    /// Its session ends with its connection.
    ends: bool,
    /// So its messages are in memory, unless an older session goes on.
    in_memory: bool,
    held: u32,
    may_read: bool,
    qos: Qos,
}

#[derive(PartialEq, Debug)]
enum Expected {
    Never,
    Full,
    /// 1, 2 or 3: the rank of what the member can do.
    Takes(u8),
}

impl Member {
    fn expected(self, qos: Qos, limit: u32) -> Expected {
        let at_qos0 = self.qos.min(qos) == Qos::AtMostOnce;
        let is_away = self.window.is_none();
        if !self.may_read || is_away && (self.ends || at_qos0) {
            return Expected::Never;
        }
        let window = u32::from(self.window.unwrap_or(0));
        let held = self.held;
        let is_counted = !at_qos0 && limit > 0;
        if is_counted && held >= limit + 2 * window {
            Expected::Full
        } else if is_away {
            Expected::Takes(3)
        } else if is_counted && held >= window {
            Expected::Takes(2)
        } else {
            Expected::Takes(1)
        }
    }
}

/// The clients that may read nothing.
struct Denied(Vec<Vec<u8>>);

impl AccessCheck for Denied {
    fn can_read(&self, _: Option<&[u8]>, client: &[u8], _: &[u8]) -> bool {
        !self.0.iter().any(|denied| denied == client)
    }
    fn can_write(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
        true
    }
    fn covers(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
        false
    }
}

/// The member that gets a message is the first of the pass that does best: a
/// connected one with room in its window, else in its queue, else one that is
/// away with room in its queue. Nobody else gets it, and only a full queue
/// counts it as lost.
#[test]
fn a_group_chooses_the_first_member_that_does_best() {
    const MEMBERS: usize = 4;
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut draw = |below: u32| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state % u64::from(below)) as u32
    };
    let levels = [Qos::AtMostOnce, Qos::AtLeastOnce, Qos::ExactlyOnce];
    let mut seen = [0; 5];
    for round in 0..400 {
        let mut owner = world_with(MEMBERS, 16);
        let limit = [0, 1, 3][draw(3) as usize];
        owner.set_queue_limit(limit);
        let members: [Member; MEMBERS] = core::array::from_fn(|_| {
            let window = (draw(5) < 2).then(|| 1 + draw(2) as u16);
            let ends = draw(3) == 0;
            Member {
                window,
                ends,
                in_memory: ends && window.is_some() && draw(2) == 0,
                held: draw(9),
                may_read: draw(4) > 0,
                qos: levels[draw(3) as usize],
            }
        });
        for (session, member) in (2..).zip(members) {
            connect_with(&mut owner, session, member.window.unwrap_or(1), 65_536);
            assert!(subscribe(&mut owner, session, "$share/g/c", member.qos, None) < 3);
            if member.window.is_none() {
                disconnect(&mut owner, session);
            }
            let row = owner.session_by_id.get(&SessionId::new(session));
            let row = *row.expect("held");
            let row = &mut owner.sessions.as_mut_slice()[row];
            if member.ends {
                row.expiry = SessionExpiry::OnDisconnect;
            }
            if member.in_memory {
                let generation = in_memory(&mut owner, session);
                owner.fill_line(generation, member.held);
            } else {
                row.queued_messages = member.held;
            }
        }
        let denied = (2_u64..)
            .zip(members)
            .filter(|(_, member)| !member.may_read);
        let denied = denied.map(|(session, _)| session.to_be_bytes().to_vec());
        owner.set_access(Arc::new(Denied(denied.collect())));

        let turn = draw(MEMBERS as u32) as usize;
        owner.route_index.groups.pass_turn(0, turn);
        let qos = levels[draw(3) as usize];
        let message = Published {
            source: Some(b"another"),
            topic: b"c",
            qos,
            maximum: 1,
        };
        let expected = members.map(|member| member.expected(qos, limit));
        let pass = || (turn..MEMBERS).chain(0..turn);
        let best = (1..=3).find_map(|rank| {
            let mut pass = pass();
            pass.find(|&at| expected[at] == Expected::Takes(rank))
        });
        let full = pass().find(|&at| expected[at] == Expected::Full);
        let about = std::format!("round {round}: limit {limit}, turn {turn}, {qos:?}, {members:?}");

        // Nothing moves until the change is applied: the choice is the same.
        for _ in 0..2 {
            let (mut selected, mut draft) = (Selection::empty(), owner.new_draft());
            let choice = owner.choose_receivers(message, &mut selected, &mut draft);
            let choice = choice.expect("one receiver at most");
            let session = |at: usize| SessionId::new(at as u64 + 2);
            let chosen: Vec<_> = selected.iter().map(|to| (to.session, to.qos)).collect();
            let queue = &choice.queue;
            match best {
                Some(at) => {
                    let level = members[at].qos.min(qos);
                    let counts = level != Qos::AtMostOnce && limit > 0 && !members[at].in_memory;
                    assert_eq!(chosen, [(session(at), level)], "{about}");
                    assert_eq!(draft.turns, [(0, at + 1)], "{about}");
                    assert_eq!(
                        queue.counted,
                        vec![session(at); usize::from(counts)],
                        "{about}"
                    );
                    assert!(queue.skipped.is_empty() && draft.lines.is_none(), "{about}");
                }
                None => {
                    assert!(chosen.is_empty() && draft.turns.is_empty(), "{about}");
                    let is_stored = |&at: &usize| !members[at].in_memory;
                    let skipped = full.filter(is_stored).map(session);
                    assert!(queue.skipped.iter().eq(&skipped), "{about}");
                    let is_lost = full.is_some() && skipped.is_none();
                    assert_eq!(draft.lines.is_some(), is_lost, "{about}");
                    assert!(queue.counted.is_empty(), "{about}");
                }
            }
            assert_eq!(
                choice.matched,
                usize::from(best.or(full).is_some()),
                "{about}"
            );
        }
        seen[match (best.map(|at| &expected[at]), full) {
            (Some(Expected::Takes(rank)), _) => usize::from(*rank),
            (_, Some(_)) => 4,
            _ => 0,
        }] += 1;

        // One receiver more than the message may have, and no turn passes.
        if best.is_some() {
            let (mut selected, mut draft) = (Selection::empty(), owner.new_draft());
            let message = Published {
                maximum: 0,
                ..message
            };
            let choice = owner.choose_receivers(message, &mut selected, &mut draft);
            assert_eq!(choice.err(), Some(Refusal::Capacity), "{about}");
            assert!(draft.turns.is_empty(), "{about}");
        }
    }
    assert!(seen.iter().all(|&rounds| rounds > 10), "{seen:?}");
}

/// Session 2 subscribes to `+` for itself, with the identifier 7, and is the
/// only member of two groups that match the topic `c`, one with the identifier
/// 300. Session 3 is the only member of another one, without an identifier.
/// Each matches once.
fn three_copies_for_one_session() -> (Owner, Vec<(u64, Vec<u32>)>) {
    let mut owner = world_with(3, 16);
    let one = Qos::AtLeastOnce;
    for session in [2, 3] {
        connect(&mut owner, session);
    }
    assert_eq!(subscribe(&mut owner, 2, "+", one, Some(7)), 1);
    assert_eq!(subscribe(&mut owner, 2, "$share/g/c", one, Some(300)), 1);
    assert_eq!(subscribe(&mut owner, 2, "$share/h/#", one, None), 1);
    assert_eq!(subscribe(&mut owner, 3, "$share/g/+", one, None), 1);
    let copies = vec![(2, vec![]), (2, vec![7]), (2, vec![300]), (3, vec![])];
    (owner, copies)
}

fn sorted(mut copies: Vec<(u64, Vec<u32>)>) -> Vec<(u64, Vec<u32>)> {
    copies.sort_unstable();
    copies
}

/// On each way that a message takes, a session gets a copy for its own
/// subscriptions and one for each group that chose it, each with the
/// identifiers of its subscriptions and no other ([MQTT-3.3.4-5]). `$share/g/c`
/// and `$share/g/+` are two groups.
#[test]
fn a_session_gets_a_copy_for_itself_and_for_each_group() {
    let (mut owner, expected) = three_copies_for_one_session();
    let effects = run(&mut owner, publish(1, ZERO, b"c", None));
    assert_eq!(sent(&effects), expected);

    // Retained, at QoS 0: they are all connected, and the store has no copy.
    let effects = run(&mut owner, publish(2, (Qos::AtMostOnce, true), b"c", None));
    assert_eq!(sent(&effects), expected);
    assert!(named(&effects).is_empty());
    commit(&mut owner, &effects);

    for (order, retain) in [(3, false), (4, true)] {
        let one = (Qos::AtLeastOnce, retain);
        let effects = run(&mut owner, publish(order, one, b"c", None));
        assert_eq!(sorted(named(&effects)), expected, "retain {retain}");
        let (_, command) = command(&effects);
        // Session 2 reads its copies from the store.
        assert_eq!(command.recipe.get().claims().len(), 1, "retain {retain}");
        let effects = commit(&mut owner, &effects);
        assert_eq!(sent(&effects), [(3, vec![])], "retain {retain}");
    }

    let effects = will(&mut owner, b"c");
    assert_eq!(sorted(named(&effects)), expected);
    let effects = commit(&mut owner, &effects);
    assert_eq!(sent(&effects), [(3, vec![])]);

    // One receiver, that a group chose: the message goes on at once.
    assert_eq!(
        subscribe(&mut owner, 3, "$share/i/d/e", Qos::AtLeastOnce, Some(9)),
        1
    );
    assert_eq!(unsubscribe(&mut owner, 2, "$share/h/#"), 0);
    let effects = applied(&mut owner, publish(5, ZERO, b"d/e", None));
    assert_eq!(sent(&effects), [(3, vec![9])]);
    let effects = run(&mut owner, publish(6, ONE, b"d/e", None));
    assert_eq!(command(&effects).1.recipe.get().claims().len(), 1);
    let effects = commit(&mut owner, &effects);
    assert_eq!(sent(&effects), [(3, vec![9])]);
}

/// A session gets one copy at once, at QoS 0, and one from the store: each has
/// its own identifiers, whichever of them is for the group.
#[test]
fn a_copy_sent_at_once_and_a_stored_one_have_their_own_identifiers() {
    let (zero, one) = (Qos::AtMostOnce, Qos::AtLeastOnce);
    for (own, of_group, stored) in [(zero, one, None), (one, zero, Some(7))] {
        let mut owner = world_with(2, 16);
        connect(&mut owner, 2);
        subscribe(&mut owner, 2, "c", own, Some(7));
        subscribe(&mut owner, 2, "$share/g/c", of_group, None);
        let effects = run(&mut owner, publish(1, ONE, b"c", None));
        let stored = [(2, stored.into_iter().collect())];
        assert_eq!(named(&effects), stored, "{own:?}");
        let mut copies = sent(&effects);
        copies.extend(sent(&commit(&mut owner, &effects)));
        assert_eq!(sorted(copies), [(2, vec![]), (2, vec![7])], "{own:?}");
    }
}

/// A message that may not have so many receivers passes the turn of no group,
/// even of one that had chosen its member.
#[test]
fn a_refused_message_passes_no_turn() {
    let (mut owner, copies) = three_copies_for_one_session();
    for maximum in 1..=4 {
        let (mut selected, mut draft) = (Selection::empty(), owner.new_draft());
        let message = Published {
            source: Some(b"another"),
            topic: b"c",
            qos: Qos::AtLeastOnce,
            maximum,
        };
        let choice = owner.choose_receivers(message, &mut selected, &mut draft);
        let is_refused = maximum < copies.len() as u32;
        let refusal = is_refused.then_some(Refusal::Capacity);
        assert_eq!(choice.err(), refusal, "{maximum}");
        let turns = if is_refused { 0 } else { copies.len() - 1 };
        assert_eq!(draft.turns.len(), turns, "{maximum}");
    }
}

/// A copy for a group and one for the session itself are two in a wide command
/// too.
#[test]
fn a_wide_command_names_a_session_for_its_group_too() {
    let mut owner = world_with(MIN_WIDE_TARGETS, MIN_WIDE_TARGETS as u32 + 8);
    connect(&mut owner, 3);
    assert_eq!(
        subscribe(&mut owner, 3, "$share/g/a", Qos::AtLeastOnce, Some(5)),
        1
    );
    let effects = applied(&mut owner, publish(1, ONE, b"a", None));
    let recipe = command(&effects).1.recipe.get();
    let wide = recipe.wide().expect("wide");
    let sessions = wide.message().targets.iter().map(|to| to.session.get());
    let sessions: Vec<_> = sessions.collect();
    assert_eq!(sessions.len(), MIN_WIDE_TARGETS + 1);
    assert_eq!(sessions[..4], [2, 3, 3, 4]);
    let ids = recipe.identifiers().expect("one");
    let places = (0..sessions.len() as u32).filter(|&place| ids.of(place).is_some());
    assert_eq!(places.collect::<Vec<_>>(), [2]);
}

/// The copies of one session for one message count one by one: when its own
/// takes the last place, a group turns to another member.
#[test]
fn the_copies_of_a_message_count_together_in_a_queue() {
    let mut owner = world_with(3, 16);
    // Three messages at most: one, and twice the window.
    owner.set_queue_limit(1);
    for session in [2, 3] {
        connect_with(&mut owner, session, 1, 65_536);
        let filter = "$share/g/c";
        assert_eq!(
            subscribe(&mut owner, session, filter, Qos::AtLeastOnce, None),
            1
        );
    }
    assert_eq!(subscribe(&mut owner, 2, "c", Qos::AtLeastOnce, None), 1);
    let mut dropped = Vec::new();
    // The own copy of session 2 fills its window. Then both wait, and it is its
    // turn. Then its queue is full.
    for (order, receivers, counts, full) in [
        (1, &[2, 3][..], [1, 1], false),
        (2, &[2, 2][..], [3, 1], false),
        (3, &[3][..], [3, 2], true),
        (4, &[3][..], [3, 3], true),
        (5, &[][..], [3, 3], true),
    ] {
        let effects = run(&mut owner, publish(order, ONE, b"c", None));
        let named = named(&effects).into_iter().map(|(to, _)| to);
        assert_eq!(named.collect::<Vec<_>>(), receivers, "message {order}");
        let held = [2, 3].map(|of| owner.queued_count(SessionId::new(of)).expect("held"));
        assert_eq!(held, counts, "message {order}");
        dropped.clear();
        owner.take_queue_dropped(&mut dropped);
        assert_eq!(!dropped.is_empty(), full, "message {order}: {dropped:?}");
        commit(&mut owner, &effects);
    }
    // For itself, and for the group that nobody can take it for.
    dropped.sort_unstable();
    assert_eq!(dropped, [(SessionId::new(2), 2)]);
}

/// So do they for a session whose messages are in memory.
#[test]
fn the_copies_of_a_message_count_together_in_memory() {
    let mut owner = world_with(3, 16);
    owner.set_queue_limit(1);
    owner.set_memory_lines(1 << 20);
    let lines = [2, 3].map(|session| {
        connect_with(&mut owner, session, 1, 65_536);
        let one = Qos::AtLeastOnce;
        assert_eq!(subscribe(&mut owner, session, "$share/g/c", one, None), 1);
        in_memory(&mut owner, session)
    });
    assert_eq!(subscribe(&mut owner, 2, "c", Qos::AtLeastOnce, None), 1);
    for (order, counts, lost) in [
        (1, [1, 1], 0),
        (2, [3, 1], 0),
        (3, [3, 2], 1),
        (4, [3, 3], 1),
        // For itself, and for the group that nobody can take it for.
        (5, [3, 3], 2),
    ] {
        run(&mut owner, publish(order, ONE, b"c", None));
        let held = lines.map(|line| owner.line_fill(line).expect("a line"));
        assert_eq!(held, counts.map(|held| (held, Some(3))), "message {order}");
        let mut dropped = Vec::new();
        owner.take_queue_dropped(&mut dropped);
        let expected = (lost > 0).then_some((SessionId::new(2), lost));
        assert!(dropped.iter().eq(&expected), "message {order}: {dropped:?}");
    }
}

/// A session whose messages are in memory gets the same copies as another, each
/// with its own identifiers, beside a session whose copy is stored.
#[test]
fn a_session_in_memory_gets_a_copy_for_itself_and_for_each_group() {
    let (mut owner, expected) = three_copies_for_one_session();
    owner.set_memory_lines(1 << 20);
    let connection = in_memory(&mut owner, 2);
    for (order, retain) in [(1, false), (2, true)] {
        let effects = run(
            &mut owner,
            publish(order, (Qos::AtLeastOnce, retain), b"c", None),
        );
        assert_eq!(named(&effects), [(3, vec![])], "retain {retain}");
        let effects = commit(&mut owner, &effects);
        assert_eq!(sent(&effects), [(3, vec![])], "retain {retain}");
        let places = effects.iter().flat_map(|(_, effect)| match effect {
            Effect::GiveLive { places } => &places[..],
            _ => &[],
        });
        let given = places.map(|place| {
            assert_eq!(place.connection.generation, connection);
            let session = place.connection.session;
            let properties = &place.content.message().properties;
            let own = properties.of_copy(session, place.group);
            let ids = own.as_deref().and_then(|own| own.subscription_ids.as_ref());
            let ids = ids.into_iter().flat_map(|ids| ids.iter());
            (session.get(), ids.map(SubscriptionId::get).collect())
        });
        assert_eq!(sorted(given.collect()), expected[..3], "retain {retain}");
    }
}

/// A topic of the broker goes to a member of each group that reads it, in turn.
#[test]
fn a_topic_of_the_broker_goes_to_a_member_of_each_group() {
    let mut owner = world_with(3, 16);
    let zero = Qos::AtMostOnce;
    for session in [2, 3] {
        connect(&mut owner, session);
        assert_eq!(
            subscribe(&mut owner, session, "$share/g/$SYS/#", zero, Some(5)),
            0
        );
    }
    assert_eq!(subscribe(&mut owner, 3, "$SYS/+", zero, Some(9)), 0);
    // `#` does not match it (4.7.2).
    assert_eq!(subscribe(&mut owner, 2, "$share/h/#", zero, None), 0);
    assert_eq!(owner.broker_subscriptions(), 3);
    for chosen in [2, 3, 2] {
        let batch = owner.broker_message(&bytes(b"$SYS/x"), &bytes(b"v"));
        let batch = batch.expect("few").expect("readers");
        let given = batch.targets.iter().map(|to| {
            let own = batch.message.properties.of_copy(to.target, to.group);
            let ids = own.as_deref().and_then(|own| own.subscription_ids.as_ref());
            let ids = ids.into_iter().flat_map(|ids| ids.iter());
            (to.target.get(), ids.map(SubscriptionId::get).collect())
        });
        let expected = sorted(vec![(chosen, vec![5]), (3, vec![9])]);
        assert_eq!(sorted(given.collect()), expected);
    }
}

/// A PUBLISH of a member goes to its own group too: a shared subscription has no
/// No Local.
#[test]
fn a_member_may_get_what_it_publishes() {
    let mut owner = world_with(2, 16);
    connect(&mut owner, 2);
    assert_eq!(
        subscribe(&mut owner, 2, "$share/g/c", Qos::AtLeastOnce, None),
        1
    );
    let Input::Packet { packet: of, .. } = publish(1, ZERO, b"c", None) else {
        panic!("a PUBLISH");
    };
    let effects = run(&mut owner, packet(2, 2, of));
    assert_eq!(sent(&effects), [(2, vec![])]);
}
