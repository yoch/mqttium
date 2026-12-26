//! The Subscription Identifiers of the copies: those of the subscriptions that
//! asked for each when its message was admitted, for as long as it is held.
use super::conformance::{World, accounts_match_what_is_held, publication_id};
use super::durable::*;
use super::ownership_conformance::{DenyTopic, purge_all};
use super::retained_conformance::expiry::{at, claim, clock, expiring, lifetime};
use super::retained_conformance::{
    admitted, commit, consume, frozen, limits, pages, subscribe, will_due, will_publication,
};
use mqttiumd_contract::command::{Command, LAST_KIND, Recipe, WithIdentifiers};
use mqttiumd_contract::ids::{DeliveryId, SessionId, StoreIncarnation};
use mqttiumd_contract::outcome::{StoreOutcome, StoreReply};
use mqttiumd_contract::packet::Qos;
use mqttiumd_contract::pubsub::{WORK_PAGE_LIMIT, WorkItem};
use mqttiumd_contract::subscription_id::{MAX_SUBSCRIPTION_ID, ReceiverIds, SubscriptionId};

type Make<'a, S> = &'a dyn Fn(StoreIncarnation, Limits) -> S;

/// Room for the decoding of every command of the suites.
const TARGETS: usize = 2_048;
const TOPIC_BYTES: usize = 65_535;

/// What the identifiers of a copy take beside their bytes.
const HELD: u64 = 64;

pub(super) fn id(number: u32) -> SubscriptionId {
    SubscriptionId::new(number).expect("an identifier")
}

fn decoded(command: &Command) -> Recipe {
    let bytes = command.recipe.to_canonical_bytes();
    Recipe::decode_up_to(LAST_KIND, &bytes, TARGETS, TOPIC_BYTES).expect("well formed")
}

/// `command`, the admission of a message or of a Will, with `ids`: the place of
/// a receiver, and one of its identifiers.
pub fn identified(command: Command, ids: &[(u32, u32)]) -> Command {
    let ids = ids.iter().map(|&(place, number)| (place, id(number)));
    let Some(identifiers) = ReceiverIds::new(ids.collect()).expect("few of them") else {
        return command;
    };
    let recipe = Recipe::WithIdentifiers(WithIdentifiers {
        inner: Box::new(decoded(&command)),
        identifiers,
    });
    Command {
        payload: command.payload,
        ..frozen(recipe, None)
    }
}

/// `command`, a SUBSCRIBE, whose filters have the identifiers `ids` in their
/// order: 0 for none.
pub(super) fn asking(command: &Command, ids: &[u32]) -> Command {
    let Recipe::UpdateSubscriptions(mut update) = decoded(command) else {
        panic!("not a SUBSCRIBE: {command:?}");
    };
    for (change, number) in update.changes.as_mut_slice().iter_mut().zip(ids) {
        change.identifier = SubscriptionId::new(*number);
    }
    frozen(Recipe::UpdateSubscriptions(update), None)
}

/// The bytes of `ids` in a PUBLISH: a property byte and a number each.
pub(super) fn length_of(ids: &[u32]) -> u64 {
    let length = |number: &u32| match number {
        0..=127 => 2,
        128..=16_383 => 3,
        16_384..=2_097_151 => 4,
        _ => 5,
    };
    ids.iter().map(length).sum()
}

/// What the identifiers of one copy take, from the bytes of them in a PUBLISH.
pub(super) const fn held(length: u64) -> u64 {
    if length == 0 { 0 } else { HELD + length }
}

/// The identifiers of each copy that `session` has to send, in order.
pub(super) fn read<S: DurableStore>(store: &S, session: SessionId) -> Vec<Vec<u32>> {
    let numbers = |item: &WorkItem| {
        let properties = item.properties.as_ref();
        let ids = properties.and_then(|some| some.subscription_ids.as_ref());
        ids.map_or(Vec::new(), |ids| {
            ids.iter().map(SubscriptionId::get).collect()
        })
    };
    let (mut read, mut after) = (Vec::new(), None);
    loop {
        let page = store.read_work(session, after, WORK_PAGE_LIMIT as usize);
        let page = page.expect("work");
        read.extend(page.items.as_slice().iter().map(numbers));
        after = page.next;
        if after.is_none() {
            return read;
        }
    }
}

/// The identifiers of a copy are those of its admission: a subscription that is
/// replaced or removed later changes nothing to them, nor a claim, nor a store
/// that is closed. Two equal ones are both kept.
pub fn a_copy_keeps_the_identifiers_it_was_admitted_with<S: DurableStore>(
    make: Make<'_, S>,
    reopen: &dyn Fn(S) -> S,
) {
    // The first store, as `reopen` opens the last one.
    let plain = {
        let mut other = World::with_limits(make, limits());
        let copies = [other.b, other.c];
        let message = admitted(&other, 1, b"m", b"payload", Qos::AtLeastOnce, &copies);
        commit(&mut other.store, &message);
        other.store.snapshot().expect("a snapshot").accounts
    };
    let mut w = World::with_limits(make, limits());
    let (b, c) = (w.b, w.c);
    let before = w.store.snapshot().expect("a snapshot").accounts;
    let message = admitted(&w, 1, b"m", b"payload", Qos::AtLeastOnce, &[b, c]);
    let ids = [(0, 7), (0, MAX_SUBSCRIPTION_ID), (0, 7)];
    let message = identified(message, &ids);
    let facts = commit(&mut w.store, &message);
    let kept = [7, 7, MAX_SUBSCRIPTION_ID];
    let after = w.store.snapshot().expect("a snapshot").accounts;
    assert_eq!(
        after.publication_bytes - before.publication_bytes,
        plain.publication_bytes - before.publication_bytes + held(length_of(&kept))
    );

    let ask = subscribe(&w, 2, b, &[(b"m", Qos::AtLeastOnce, 2 << 4)]);
    commit(&mut w.store, &asking(&ask, &[9]));
    let mut store = w.store;
    for _ in 0..2 {
        assert_eq!(read(&store, b), [kept]);
        assert_eq!(read(&store, c), [[0; 0]]);
        let state = store.snapshot().expect("a snapshot");
        assert_eq!(state.routes[b"m".as_slice()][0].identifier, Some(id(9)));
        assert_eq!(accounts_match_what_is_held(&state), Ok(()));
        store = reopen(store);
    }
    // The same command says the same: with other identifiers it is another.
    let again = store.apply(&message);
    assert!(!again.wrote());
    assert_eq!(
        again.reply(),
        StoreReply::Outcome(StoreOutcome::Committed(facts))
    );
    w.store = store;
    let delivery = DeliveryId {
        publication: publication_id(w.epoch, 1),
        index: 0,
    };
    claim(&mut w, 3, delivery, b, 5);
    assert_eq!(read(&reopen(w.store), b), [kept]);
}

/// Each way for a copy to end gives back what its identifiers held.
pub fn every_end_of_a_copy_gives_back_its_identifiers<S: DurableStore>(make: Make<'_, S>) {
    type End<S> = fn(&mut World<S>, DeliveryId);
    let ends: [(Qos, End<S>); 5] = [
        (Qos::AtMostOnce, |w, copy| {
            let b = w.b;
            consume(w, 3, copy, b);
        }),
        (Qos::AtLeastOnce, |w, copy| {
            let b = w.b;
            let finish = claim(w, 3, copy, b, 5);
            commit(&mut w.store, &frozen(Recipe::FinishDelivery(finish), None));
        }),
        (Qos::AtLeastOnce, |w, _| {
            let end = AdminCommand::DeleteSession { session: w.b };
            w.store.admin(end).expect("an active session");
        }),
        (Qos::AtLeastOnce, |w, _| {
            let page = w.store.expire_messages(at(2), None, 4).expect("a page");
            assert_eq!(page.removed.len(), 2);
        }),
        (Qos::AtLeastOnce, |w, _| {
            purge_all(&mut w.store, &DenyTopic(b"m"), &PurgeScope::All, 2);
        }),
    ];
    for (number, (qos, end)) in ends.into_iter().enumerate() {
        let mut w = World::with_limits(make, limits());
        clock(&mut w.store, at(0));
        let copies = [w.b, w.c];
        let message = admitted(&w, 1, b"m", b"payload", qos, &copies);
        let message = expiring(message, lifetime(2));
        let ids = [(0, 1), (0, 200), (1, 20_000)];
        commit(&mut w.store, &identified(message, &ids));
        let state = w.store.snapshot().expect("a snapshot");
        assert_eq!(state.identifiers.len(), 2);
        let copy = DeliveryId {
            publication: publication_id(w.epoch, 1),
            index: 0,
        };
        end(&mut w, copy);
        let state = w.store.snapshot().expect("a snapshot");
        // The others leave with the message, or stay with their copy.
        let left = usize::from(state.obligations.len() == 1);
        assert_eq!(state.identifiers.len(), left, "end {number}");
        assert_eq!(accounts_match_what_is_held(&state), Ok(()), "end {number}");
    }
}

/// A retained message that a SUBSCRIBE asks for comes with the identifier of the
/// subscription, and with none without.
pub fn a_retained_message_has_the_identifier_of_its_subscription<S: DurableStore>(
    make: Make<'_, S>,
) {
    let mut w = World::with_limits(make, limits());
    let (b, c) = (w.b, w.c);
    for (sequence, topic) in [(1, &b"r/1"[..]), (2, b"r/2")] {
        let value = admitted(&w, sequence, topic, b"value", Qos::AtLeastOnce, &[]);
        commit(&mut w.store, &value);
    }
    let one = Qos::AtLeastOnce;
    let asked = [(&b"r/1"[..], one, 0), (b"r/#", one, 0), (b"r/2", one, 0)];
    let ask = |w: &mut World<S>, seq, session, asked: &[(&[u8], _, _)], ids: &[u32]| {
        let command = asking(&subscribe(w, seq, session, asked), ids);
        let facts = commit(&mut w.store, &command);
        for page in pages(w, seq + 1, session, seq * 1_000, facts, at(0)) {
            commit(&mut w.store, &page);
        }
    };
    ask(&mut w, 3, b, &asked, &[200, 0, 3]);
    ask(&mut w, 10, c, &[(b"r/#", one, 0)], &[MAX_SUBSCRIPTION_ID]);
    // Each filter has its own copies: the topics of the second one between.
    let of_b: [&[u32]; 4] = [&[200], &[], &[], &[3]];
    assert_eq!(read(&w.store, b), of_b);
    assert_eq!(
        read(&w.store, c),
        [[MAX_SUBSCRIPTION_ID], [MAX_SUBSCRIPTION_ID]]
    );
    // Subscribing again without an identifier takes the one before away, for
    // the copies that come from then on.
    ask(&mut w, 20, c, &[(b"r/#", one, 0)], &[0]);
    let max = MAX_SUBSCRIPTION_ID;
    let of_c: [&[u32]; 4] = [&[max], &[max], &[], &[]];
    assert_eq!(read(&w.store, c), of_c);
    let state = w.store.snapshot().expect("a snapshot");
    let route = |filter: &[u8], session| {
        let mut routes = state.routes[filter].iter();
        let route = routes.find(|route| route.session == session);
        route.expect("a subscription").identifier
    };
    assert_eq!(route(b"r/1", b), Some(id(200)));
    assert_eq!(route(b"r/#", b), None);
    assert_eq!(route(b"r/#", c), None);
    assert_eq!(accounts_match_what_is_held(&state), Ok(()));
}

/// A session may have several copies of one message, each with identifiers of
/// its own, and each ends alone. A shared subscription asks for no retained
/// message.
pub fn a_session_may_have_several_copies_of_a_message<S: DurableStore>(
    make: Make<'_, S>,
    reopen: &dyn Fn(S) -> S,
) {
    let mut w = World::with_limits(make, limits());
    let (b, c) = (w.b, w.c);
    let one = Qos::AtLeastOnce;
    let value = admitted(&w, 1, b"m", b"value", one, &[]);
    commit(&mut w.store, &value);
    let ask = subscribe(&w, 2, b, &[(b"$share/g/m", one, 0)]);
    commit(&mut w.store, &asking(&ask, &[300]));
    let message = admitted(&w, 3, b"m", b"payload", one, &[b, b, b, c]);
    commit(&mut w.store, &identified(message, &[(1, 7), (2, 300)]));
    let copies: [&[u32]; 3] = [&[], &[7], &[300]];
    for _ in 0..2 {
        assert_eq!(read(&w.store, b), copies);
        assert_eq!(read(&w.store, c), [[0; 0]]);
        let state = w.store.snapshot().expect("a snapshot");
        assert_eq!(
            state.routes[b"$share/g/m".as_slice()][0].identifier,
            Some(id(300))
        );
        assert_eq!(accounts_match_what_is_held(&state), Ok(()));
        w.store = reopen(w.store);
    }
    let copy = DeliveryId {
        publication: publication_id(w.epoch, 3),
        index: 1,
    };
    let finish = claim(&mut w, 4, copy, b, 5);
    commit(&mut w.store, &frozen(Recipe::FinishDelivery(finish), None));
    assert_eq!(read(&w.store, b), [copies[0], copies[2]]);
    let state = w.store.snapshot().expect("a snapshot");
    assert_eq!(accounts_match_what_is_held(&state), Ok(()));

    // A Will too.
    for kind in [(one, false), (one, true)] {
        let (mut w, will) = will_due(make, limits(), kind);
        let (b, c) = (w.b, w.c);
        let message = will_publication(&w, 4, will, kind, &[b, b, b, c]);
        commit(&mut w.store, &identified(message, &[(1, 7), (2, 300)]));
        w.store = reopen(w.store);
        assert_eq!(read(&w.store, b), copies);
        // It had an older message of the topic.
        assert_eq!(read(&w.store, c), [[0; 0]; 2]);
        let state = w.store.snapshot().expect("a snapshot");
        assert_eq!(accounts_match_what_is_held(&state), Ok(()));
    }
}

pub fn all<S: DurableStore>(make: Make<'_, S>, reopen: &dyn Fn(S) -> S) {
    a_session_may_have_several_copies_of_a_message(make, reopen);
    a_copy_keeps_the_identifiers_it_was_admitted_with(make, reopen);
    every_end_of_a_copy_gives_back_its_identifiers(make);
    a_retained_message_has_the_identifier_of_its_subscription(make);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_reference_keeps_the_identifiers_of_each_copy() {
        all(&MemoryStore::create, &|store| store);
    }
}
