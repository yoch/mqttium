//! The commit of a Will claims its copies at QoS 1 and 2, as that of a PUBLISH
//! does (`models/wills-together`): they leave with its answer, before what its
//! client says next.
use super::order::*;
use super::*;
use crate::contract::ids::LogicalTime;

/// A Will with the store.
struct Will {
    effect: EffectId,
    command: Command,
    /// When its receipt is asked for.
    deadline: DeadlineToken,
}

/// The owner reads the pending Will of `t/order`, and gives it to the store.
fn given(owner: &mut Owner) -> Will {
    let read = apply(owner, Input::DiscoverWills);
    let [(read, Effect::LoadWills { .. })] = read.as_slice() else {
        panic!("the pending Wills are read: {read:?}");
    };
    let effects = apply(owner, will_page(*read, b"t/order"));
    let deadline = armed(&effects);
    let (effect, command) = persisted(effects);
    Will {
        effect,
        command,
        deadline,
    }
}

fn armed(effects: &[(EffectId, Effect)]) -> DeadlineToken {
    let token = effects.iter().find_map(|(_, effect)| match effect {
        Effect::ArmDeadline { token, .. } => Some(*token),
        _ => None,
    });
    token.expect("a deadline")
}

impl Will {
    fn delivery(&self) -> DeliveryId {
        let Recipe::WillPublication(value) = self.command.recipe.get().inner_publication() else {
            panic!("a Will: {:?}", self.command);
        };
        value.targets.as_slice()[0].delivery
    }

    fn claims(&self) -> usize {
        self.command.recipe.get().claims().len()
    }

    fn committed(&self) -> StoreOutcome {
        let Recipe::WillPublication(value) = self.command.recipe.get().inner_publication() else {
            panic!("a Will: {:?}", self.command);
        };
        StoreOutcome::Committed(CommitFacts::WillPublished {
            will: value.will,
            publication: value.publication,
        })
    }

    /// The store says `outcome`, by the effect `by`.
    fn answered(
        &self,
        owner: &mut Owner,
        by: EffectId,
        outcome: StoreOutcome,
    ) -> Vec<(EffectId, Effect)> {
        apply(
            owner,
            Input::StoreResult {
                effect: by,
                operation: self.command.recipe.operation(),
                reply: StoreReply::Outcome(outcome),
            },
        )
    }
}

/// The copy leaves in the step of the answer, and what is published next is
/// claimed behind it.
#[test]
fn the_copy_of_a_will_leaves_with_its_answer() {
    let mut owner = claimable(world());
    let will = given(&mut owner);
    assert_eq!(will.claims(), 1);
    let (later_effect, later) = publish(&mut owner, 2);
    assert!(is_claimed(&later), "the Will has a claim");
    let mut order = sent(&will.answered(&mut owner, will.effect, will.committed()));
    assert_eq!(order, [will.delivery()], "in the step of the answer");
    order.extend(sent(&admitted(&mut owner, later_effect, &later)));
    order.extend(sent_of_all_work(&mut owner));
    assert_eq!(order, [will.delivery(), delivery_of(&later)]);
}

/// Its message has the properties that its client gave, and lives from the
/// moment the broker takes it: in the command, and in the copy that leaves.
#[test]
fn the_copy_of_a_will_has_its_properties_and_its_lifetime() {
    let mut owner = claimable(world());
    let now = MessageTime {
        logical: owner.time() + 30,
    };
    let _ = apply(&mut owner, Input::MessageClock { now });
    let read = apply(&mut owner, Input::DiscoverWills)[0].0;
    let mut page = will_page(read, b"t/order");
    let Input::WillPage { items, .. } = &mut page else {
        unreachable!("a page of Wills");
    };
    let mut left = items.as_slice()[0].clone();
    let properties = alloc::sync::Arc::new(PublishProperties {
        payload_format_indicator: Some(1),
        ..PublishProperties::default()
    });
    left.state = crate::contract::will::WillState::Due(now.logical);
    left.spec.properties = crate::contract::will::WillProperties {
        delay: 9,
        expiry: Some(60),
        message: Some(properties.clone()),
    };
    *items = BoundedVec::from_slice(&[left], 1).expect("one");
    let (effect, command) = persisted(apply(&mut owner, page));
    let Recipe::WillPublication(recipe) = command.recipe.get().inner_publication() else {
        panic!("a Will: {command:?}");
    };
    assert_eq!(recipe.now, now);
    let will = Will {
        effect,
        command,
        deadline: DeadlineToken::new(1),
    };
    let effects = will.answered(&mut owner, effect, will.committed());
    let copy = effects.iter().find_map(|(_, effect)| match effect {
        Effect::EmitPublish {
            expiry, properties, ..
        } => Some((expiry.as_deref().copied(), properties.clone())),
        _ => None,
    });
    let lifetime = MessageExpiry {
        observed: now,
        interval: 60,
    };
    assert_eq!(copy, Some((Some(lifetime), Some(properties))));
}

/// A Will that the store refuses leaves nothing with its reader: its packet
/// identifier is free again. It goes once more, later.
#[test]
fn a_will_that_is_not_stored_gives_its_identifiers_back() {
    let mut owner = claimable(world());
    let will = given(&mut owner);
    let claim = will.command.recipe.get().claims()[0];
    let refusal = StoreOutcome::RejectedCertain(RejectReason::Fenced);
    let effects = will.answered(&mut owner, will.effect, refusal);
    assert_eq!(sent(&effects), []);
    assert_eq!(owner.pubsub.deliveries.len(), 0, "a copy stays");
    let now = LogicalTime::new(10_000);
    let token = armed(&effects);
    let _ = apply(&mut owner, Input::Deadline { token, now });
    let again = given(&mut owner);
    assert_eq!(again.command.recipe.get().claims(), [claim]);
    let effects = again.answered(&mut owner, again.effect, again.committed());
    assert_eq!(sent(&effects), [again.delivery()]);
}

/// While the outcome of a Will is unknown, its reader gets no later message at
/// QoS 1: it may have been stored, and then comes first. It goes on once the
/// receipt says what happened, also with a window of one.
#[test]
fn a_reader_waits_for_the_outcome_of_the_will_that_it_was_claimed_for() {
    for window in [1, 8] {
        for stored in [true, false] {
            let mut owner = claimable(world());
            let index = owner.pubsub.connection(CONNECTION).unwrap();
            owner.pubsub.connections.as_mut_slice()[index].receive_maximum = window;
            let will = given(&mut owner);
            assert_eq!(will.claims(), 1);
            let mut order =
                sent(&will.answered(&mut owner, will.effect, StoreOutcome::PendingOrUnknown));
            let (effect, later) = publish(&mut owner, 2);
            assert!(!is_claimed(&later), "the Will may have been stored");
            order.extend(sent(&admitted(&mut owner, effect, &later)));
            order.extend(sent_of_all_work(&mut owner));
            assert_eq!(order, [], "the outcome of the Will is unknown");

            let now = LogicalTime::new(10_000);
            let token = will.deadline;
            let question = apply(&mut owner, Input::Deadline { token, now });
            let [(question, Effect::ResolveAndFence { .. }), ..] = question.as_slice() else {
                panic!("no question: {question:?}");
            };
            let outcome = if stored {
                will.committed()
            } else {
                StoreOutcome::RejectedCertain(RejectReason::Fenced)
            };
            let answer = will.answered(&mut owner, *question, outcome);
            let expected: &[DeliveryId] = if stored { &[will.delivery()] } else { &[] };
            assert_eq!(sent(&answer), expected, "window {window}");
            let held = owner.pubsub.deliveries.len();
            assert_eq!(held, usize::from(stored), "window {window}");
            // The later message is in the store. It is read once the window has room.
            let mut effects = answer;
            effects.extend(apply(&mut owner, Input::WorkAvailable { session: TARGET }));
            let read = effects.iter().find_map(|(read, effect)| {
                matches!(effect, Effect::LoadWork { .. }).then_some(*read)
            });
            let full = window == 1 && stored;
            assert_eq!(read.is_none(), full, "window {window}, stored {stored}");
            if let Some(read) = read {
                let place = at(9, delivery_of(&later));
                let _ = page(&mut owner, read, &[item(place)], None);
                assert_eq!(sent_of_all_work(&mut owner), [place.delivery]);
            }
        }
    }
}
