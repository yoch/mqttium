//! The same retained ownership, replay and retirement checks on both writers.
use super::conformance::{
    INCARNATION, TOPIC, World, accounts_match_what_is_held, fixture_limits, message_bytes,
    operation_id, publication_id,
};
use super::durable::*;
use mqttiumd_contract::capacity::{
    BoundedVec, ExchangeSlots, PayloadBytes, ReceiptSlots, References,
};
use mqttiumd_contract::command::{
    AdmitPublication, Command, Costs, DeliveryCause, FrozenRecipe, PayloadRef, Recipe, Source,
    Target, UpdateSubscriptions,
};
use mqttiumd_contract::ids::{
    ConnectionGeneration, DeliveryId, ExchangeGeneration, ExchangeId, InboundPacketId,
    LogicalOwnerId, OperationId, PayloadId, PayloadSeq, RequestId, RequestSeq, Revision, SessionId,
    StoreIncarnation,
};
use mqttiumd_contract::message_expiry::MessageTime;
use mqttiumd_contract::outcome::{CommitFacts, RejectReason, StoreOutcome, StoreReply};
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::pubsub::{GrantedSubscriptionChange, SubscriptionOptions};
use mqttiumd_contract::receipts::{
    ReceiptClosure, ReceiptCollection, ReceiptCollectionReply, ReceiptOrigin,
};
use mqttiumd_contract::replay_page::{PAGE_SIZE, ReplayPage};
use mqttiumd_contract::retained::{RetainedPublication, RetainedQos0};

/// The fixture's limits with room for the values of these tests.
#[must_use]
pub fn limits() -> Limits {
    let mut l = fixture_limits();
    l.budget = Budget::of(16 * 1024 * 1024);
    l.references = Shares::of(128);
    l.exchange_slots = ExchangeSlots::new(128);
    l.receipt_slots = ReceiptLimit::of(8192);
    l.max_payload_bytes = 32768;
    l.max_sessions = 128;
    l
}
pub(super) fn bytes(value: &[u8]) -> SharedBytes {
    SharedBytes::copy_from(value, 65535).unwrap()
}
pub(super) fn frozen(recipe: Recipe, payload: Option<&[u8]>) -> Command {
    Command {
        recipe: FrozenRecipe::freeze(recipe).unwrap(),
        payload: payload.map(bytes),
        digest: None,
    }
}
pub(super) fn admitted<S: DurableStore>(
    world: &World<S>,
    seq: u64,
    topic: &[u8],
    payload: &[u8],
    qos: Qos,
    targets: &[SessionId],
) -> Command {
    let routes = world.store.snapshot().unwrap().route_revision;
    admitted_under(routes, world, seq, topic, payload, qos, targets)
}
/// The same, for who knows the revision of the routes.
pub(super) fn admitted_under<S: DurableStore>(
    routes: Revision,
    world: &World<S>,
    seq: u64,
    topic: &[u8],
    payload: &[u8],
    qos: Qos,
    targets: &[SessionId],
) -> Command {
    let operation = operation_id(world.epoch, seq);
    let publication = publication_id(world.epoch, seq);
    let payload_ref = PayloadRef {
        id: PayloadId::new(
            INCARNATION,
            world.epoch,
            LogicalOwnerId::new(0),
            PayloadSeq::new(seq),
        ),
        length: PayloadBytes::new(payload.len() as u64),
    };
    let request = RequestId::new(
        INCARNATION,
        world.epoch,
        LogicalOwnerId::new(0),
        RequestSeq::new(seq),
    );
    let costs = Costs {
        payload_bytes: payload_ref.length,
        references: References::new(targets.len() as u64 + u64::from(!payload.is_empty())),
        exchange_slots: ExchangeSlots::new(u64::from(qos == Qos::ExactlyOnce)),
        receipt_slots: ReceiptSlots::new(1),
    };
    let targets = BoundedVec::from_slice(
        &targets
            .iter()
            .enumerate()
            .map(|(index, target)| Target {
                session: *target,
                session_revision: Revision::new(1),
                delivery: DeliveryId {
                    publication,
                    index: index as u32,
                },
                effective_qos: qos.min(Qos::AtLeastOnce),
                cause: DeliveryCause::LiveExact,
            })
            .collect::<Vec<_>>(),
        16,
    )
    .unwrap();
    let recipe = if qos == Qos::AtMostOnce {
        Recipe::RetainedQos0(RetainedQos0 {
            operation,
            request,
            publication,
            session: world.producer,
            session_revision: Revision::new(1),
            connection: ConnectionGeneration::new(1),
            ingress_order: seq,
            route_revision: routes,
            topic: bytes(topic),
            payload: payload_ref,
            costs,
            targets,
            retain_targets: mqttiumd_contract::retained::RetainMask::EMPTY,
        })
    } else {
        Recipe::RetainedPublication(RetainedPublication {
            admission: AdmitPublication {
                operation,
                request,
                publication,
                source: Source {
                    session: world.producer,
                    session_revision: Revision::new(1),
                    packet_id: InboundPacketId::new(seq as u16).unwrap(),
                    exchange: ExchangeId {
                        session: world.producer,
                        generation: ExchangeGeneration::new(seq),
                    },
                },
                route_revision: routes,
                qos,
                retain: true,
                topic: bytes(topic),
                payload: payload_ref,
                costs,
                targets: targets.into(),
            },
            retain_targets: mqttiumd_contract::retained::RetainMask::EMPTY,
        })
    };
    frozen(recipe, Some(payload))
}
pub(super) fn subscribe<S: DurableStore>(
    world: &World<S>,
    seq: u64,
    session: SessionId,
    changes: &[(&[u8], Qos, u8)],
) -> Command {
    let state = world.store.snapshot().unwrap();
    let changes: Vec<_> = changes
        .iter()
        .map(|(topic, qos, options)| GrantedSubscriptionChange {
            topic: bytes(topic),
            granted: Some(*qos),
            options: SubscriptionOptions::from_bits(*options).unwrap(),
            identifier: None,
        })
        .collect();
    let update = UpdateSubscriptions {
        operation: operation_id(world.epoch, seq),
        session,
        session_revision: state.sessions[&session].revision,
        route_revision: state.route_revision,
        changes: BoundedVec::from_slice(&changes, 8).unwrap(),
    };
    frozen(Recipe::UpdateSubscriptions(update), None)
}
/// A page at `now` for each replay that a SUBSCRIBE of `session` has opened, as
/// its `facts` say: the commands from `seq`, whose copies are numbered from
/// `first`.
pub(super) fn pages<S: DurableStore>(
    world: &World<S>,
    seq: u64,
    session: SessionId,
    first: u64,
    facts: CommitFacts,
    now: MessageTime,
) -> Vec<Command> {
    let CommitFacts::SubscriptionsChanged { replays, .. } = facts else {
        panic!("not a subscription change: {facts:?}");
    };
    let opened = replays.into_iter().flat_map(|replays| {
        let places = (0..8).filter(move |at| replays.changes & 1 << at != 0);
        places.map(move |at| (replays.cutoff, at))
    });
    let revision = world.store.snapshot().unwrap().sessions[&session].revision;
    let page = |(place, (cutoff, change)): (u64, _)| ReplayPage {
        operation: operation_id(world.epoch, seq + place),
        session,
        session_revision: revision,
        cutoff,
        change,
        first_publication: publication_id(world.epoch, first + place * u64::from(PAGE_SIZE)),
        limit: PAGE_SIZE,
        observed: now,
    };
    let recipes = (0..).zip(opened).map(page).map(Recipe::ReplayPage);
    recipes.map(|recipe| frozen(recipe, None)).collect()
}
/// Commits the SUBSCRIBE `seq` of `session`, then at `now` the page of each
/// replay that it opens, from `seq + 1`. Returns the pages, with their answers.
pub(super) fn subscribed<S: DurableStore>(
    session: SessionId,
    world: &mut World<S>,
    seq: u64,
    first: u64,
    changes: &[(&[u8], Qos, u8)],
    now: MessageTime,
) -> Vec<(Command, CommitFacts)> {
    let command = subscribe(world, seq, session, changes);
    let facts = commit(&mut world.store, &command);
    let pages = pages(world, seq + 1, session, first, facts, now);
    let served = pages.into_iter().map(|page| {
        let facts = commit(&mut world.store, &page);
        assert!(
            matches!(
                facts,
                CommitFacts::ReplayPageServed {
                    exhausted: true,
                    ..
                }
            ),
            "{facts:?}"
        );
        (page, facts)
    });
    served.collect()
}
/// The copies above QoS 0 and those at QoS 0 that `pages` have made.
fn copies(pages: &[(Command, CommitFacts)]) -> (u32, u32) {
    pages.iter().fold((0, 0), |(above, zero), (_, facts)| {
        let &CommitFacts::ReplayPageServed {
            served, replayed, ..
        } = facts
        else {
            panic!("not a page: {facts:?}");
        };
        (above + replayed, zero + served - replayed)
    })
}
pub(super) fn commit<S: DurableStore>(store: &mut S, command: &Command) -> CommitFacts {
    let reply = store.apply(command);
    assert!(
        reply.committed_now(),
        "{reply:?} recipe={:?}",
        command.recipe.get()
    );
    match reply.reply() {
        StoreReply::Outcome(StoreOutcome::Committed(facts)) => facts,
        other => panic!("not committed: {other:?}"),
    }
}
pub(super) fn consume<S: DurableStore>(
    world: &mut World<S>,
    seq: u64,
    delivery: DeliveryId,
    target: SessionId,
) {
    commit(
        &mut world.store,
        &frozen(
            Recipe::ConsumeDelivery(mqttiumd_contract::command::ConsumeDelivery {
                operation: operation_id(world.epoch, seq),
                delivery,
                target,
                target_revision: Revision::new(1),
            }),
            None,
        ),
    );
}

pub fn retained_survives_without_targets_and_producer<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
) {
    for qos in [Qos::AtMostOnce, Qos::AtLeastOnce, Qos::ExactlyOnce] {
        let mut w = World::with_limits(make, limits());
        let command = admitted(&w, 1, b"atelier/a/temperature", b"21", qos, &[]);
        commit(&mut w.store, &command);
        w.store
            .admin(AdminCommand::DeleteSession {
                session: w.producer,
            })
            .unwrap();
        let state = w.store.snapshot().unwrap();
        assert_eq!(state.retained.len(), 1, "retained_depends_on_subscriber");
        assert_eq!(state.payloads.len(), 1);
        assert_eq!(state.accounts.references.get(), 1);
        assert_eq!(state.accounts.payload_bytes.get(), 2);
        assert!(state.inbound.is_empty());
        let filter: (&[u8], _, _) = (b"atelier/+/temperature", Qos::AtLeastOnce, 0);
        let pages = subscribed(w.b, &mut w, 2, 1000, &[filter], expiry::at(0));
        let page = w.store.read_work(w.b, None, 8).unwrap();
        assert_eq!(page.items.len(), 1);
        let item = &page.items.as_slice()[0];
        assert_eq!(item.payload.as_slice(), b"21");
        assert!(item.retain);
        assert_eq!(item.qos, qos.min(Qos::AtLeastOnce));
        // The copy at QoS 0 is told apart, now and at the next start.
        let at_qos0 = qos == Qos::AtMostOnce;
        assert_eq!(copies(&pages), (u32::from(!at_qos0), u32::from(at_qos0)));
        let counts = w.store.queued_counts().unwrap();
        let count = &counts[0];
        assert_eq!((counts.len(), count.target), (1, w.b));
        assert_eq!(count.messages, u64::from(!at_qos0));
        assert_eq!(count.qos0, at_qos0);
        // The page says at which revision it was read.
        assert!(item.order_rev <= page.read_rev);
        let stored = w.store.snapshot().unwrap().revision;
        assert_eq!(page.read_rev, Revision::new(stored));
    }
}

pub fn retained_replacement_clear_and_replay_freeze<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
) {
    let mut w = World::with_limits(make, limits());
    let a = admitted(&w, 1, b"atelier/x", b"old", Qos::ExactlyOnce, &[]);
    let original = commit(&mut w.store, &a);
    let sub = subscribe(&w, 2, w.b, &[(b"atelier/#", Qos::AtMostOnce, 0)]);
    let facts = commit(&mut w.store, &sub);
    let pages = pages(&w, 7, w.b, 1000, facts, expiry::at(0));
    let b = admitted(&w, 3, b"atelier/x", b"new", Qos::AtLeastOnce, &[]);
    commit(&mut w.store, &b);
    let stored_rev = Revision::new(w.store.snapshot().unwrap().revision);
    // An old known operation and its resolver return knowledge, never another mutation.
    assert_eq!(
        w.store.apply(&a).reply(),
        StoreReply::Outcome(StoreOutcome::Committed(original))
    );
    assert_eq!(
        w.store.resolve_and_fence(a.recipe.operation()).outcome,
        StoreOutcome::Committed(original)
    );
    let release = w.release(4, 1, 1);
    commit(&mut w.store, &release);
    let state = w.store.snapshot().unwrap();
    assert_eq!(
        state.retained[b"atelier/x".as_slice()].publication,
        publication_id(w.epoch, 3),
        "old_retained_operation_remutated"
    );
    assert_eq!(
        state.retained[b"atelier/x".as_slice()].stored_rev,
        stored_rev,
        "the revision of the commit that stored it"
    );
    // The replay is owed the value it found, which is out of the accounts.
    let owed: Vec<_> = state.kept.values().map(|row| &row.value).collect();
    assert_eq!(owed.len(), 1);
    assert_eq!(owed[0].publication, publication_id(w.epoch, 1));
    assert_eq!(state.payloads.len(), 2);
    assert_eq!(state.accounts.payloads, 1);
    assert_eq!(state.accounts.references.get(), 1);
    commit(&mut w.store, &pages[0]);
    let page = w.store.read_work(w.b, None, 8).unwrap();
    assert_eq!(
        page.items.as_slice()[0].payload.as_slice(),
        b"old",
        "replay_reread_current_retained"
    );
    let clear = admitted(&w, 5, b"atelier/x", b"", Qos::AtLeastOnce, &[]);
    commit(&mut w.store, &clear);
    let state = w.store.snapshot().unwrap();
    assert!(state.retained.is_empty());
    assert!(state.kept.is_empty(), "no replay is owed anything any more");
    assert_eq!(state.payloads.len(), 1, "clear_released_owed_payload");
    assert_eq!(state.accounts.references.get(), 1);
    assert_eq!(state.accounts.payload_bytes.get(), 3);
    let item = &page.items.as_slice()[0];
    let b = w.b;
    consume(&mut w, 6, item.delivery, b);
    let state = w.store.snapshot().unwrap();
    assert!(state.publications.is_empty());
    assert!(state.payloads.is_empty());
    assert_eq!(state.accounts.references.get(), 0);
    assert_eq!(state.accounts.payload_bytes.get(), 0);
}

pub fn thirty_two_topics_and_ordered_options<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
) {
    let mut w = World::with_limits(make, limits());
    for n in 1..=32 {
        let command = admitted(
            &w,
            n,
            format!("atelier/{n:02}").as_bytes(),
            &[n as u8],
            Qos::AtLeastOnce,
            &[],
        );
        commit(&mut w.store, &command);
    }
    let filter: (&[u8], _, _) = (b"atelier/#", Qos::AtMostOnce, 0);
    let pages = subscribed(w.b, &mut w, 33, 1000, &[filter], expiry::at(0));
    let [(page, _)] = &pages[..] else {
        panic!("one replay")
    };
    let state = w.store.snapshot().unwrap();
    assert_eq!(state.retained.len(), 32);
    assert_eq!(
        state.obligations.len(),
        32,
        "replay_was_truncated_to_fanout_limit"
    );
    assert_eq!(state.accounts.references.get(), 64);
    let mut after = None;
    let mut seen = 0;
    let mut deliveries = Vec::new();
    loop {
        let page = w.store.read_work(w.b, after, 8).unwrap();
        for item in page.items.as_slice() {
            assert!(item.retain);
            assert_eq!(item.qos, Qos::AtMostOnce);
            assert_eq!(
                state.publications[&item.delivery.publication].retained_version,
                Some(publication_id(
                    w.epoch,
                    u64::from(item.payload.as_slice()[0])
                ))
            );
            deliveries.push(item.delivery);
            seen += 1;
        }
        after = page.next;
        if after.is_none() {
            break;
        }
    }
    assert_eq!(seen, 32);
    let b = w.b;
    for (index, delivery) in deliveries.iter().enumerate() {
        consume(&mut w, 35 + index as u64, *delivery, b);
    }
    // The identities the page did not use remain protected before GC.
    let mut collision = admitted(&w, 67, b"unused", b"bad", Qos::AtLeastOnce, &[]);
    let mut raw = Vec::new();
    collision.recipe.get().encode_canonical(&mut raw).unwrap();
    let Recipe::RetainedPublication(mut value) = Recipe::decode_canonical(&raw, 16, 256).unwrap()
    else {
        panic!()
    };
    let range_end = 1000 + u64::from(PAGE_SIZE) - 1;
    value.admission.publication = publication_id(w.epoch, range_end);
    collision.recipe = FrozenRecipe::freeze(Recipe::RetainedPublication(value)).unwrap();
    assert_eq!(
        w.store.apply(&collision).reply(),
        StoreReply::Outcome(StoreOutcome::RejectedCertain(
            RejectReason::PreconditionFailed
        )),
        "unused_replay_identity_reused"
    );
    let collection = ReceiptCollection {
        closure: ReceiptClosure {
            origin: ReceiptOrigin::of(operation_id(w.epoch, 1)),
            through: operation_id(w.epoch, 67).sequence(),
            publication_through: publication_id(w.epoch, range_end - 1).sequence(),
            payload_through: PayloadSeq::new(67),
        },
        limit: 128,
    };
    assert!(
        matches!(
            w.store.collect_receipts(collection).unwrap(),
            ReceiptCollectionReply::Refused(_)
        ),
        "replay_range_not_closed_before_receipt_deletion"
    );
    let closure = ReceiptClosure {
        publication_through: publication_id(w.epoch, range_end).sequence(),
        ..collection.closure
    };
    assert!(matches!(
        w.store
            .collect_receipts(ReceiptCollection {
                closure,
                ..collection
            })
            .unwrap(),
        ReceiptCollectionReply::Applied { .. }
    ));
    assert_eq!(
        w.store.apply(page).reply(),
        StoreReply::Outcome(StoreOutcome::RetiredOutcomeUnavailable)
    );
    let other = admitted(&w, 68, b"fresh", b"fresh", Qos::AtLeastOnce, &[]);
    assert_eq!(
        w.store.apply(&other).reply(),
        StoreReply::Outcome(StoreOutcome::RejectedCertain(
            RejectReason::PreconditionFailed
        )),
        "old_publication_id_reexecuted_after_collection"
    );
    // A new valid range may be issued above the retired publication frontier.
    let filters: [(&[u8], _, _); 3] = [0x20, 0x10, 0].map(|options| {
        let filter: &[u8] = b"atelier/#";
        (filter, Qos::AtMostOnce, options)
    });
    let pages = subscribed(w.c, &mut w, 69, range_end + 1, &filters, expiry::at(0));
    assert_eq!(pages.len(), 1);
    let state = w.store.snapshot().unwrap();
    assert_eq!(
        state.obligations.len(),
        32,
        "ordered_RH_steps_not_preserved"
    );
    assert_eq!(state.accounts.references.get(), 64);
}

/// A connection can take over only an unclaimed copy that need not survive it.
pub fn consume_above_qos0<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
    reopen: &dyn Fn(S) -> S,
) {
    use mqttiumd_contract::command::ConsumeDelivery;
    use mqttiumd_contract::session::{
        SessionAction, SessionChange, SessionExpiry, SessionLifecycle,
    };
    for qos in [Qos::AtLeastOnce, Qos::ExactlyOnce] {
        for (policy, claimed) in [
            (SessionExpiry::Never, false),
            (SessionExpiry::OnDisconnect, true),
            (SessionExpiry::OnDisconnect, false),
        ] {
            let mut w = World::with_limits(make, limits());
            let open = frozen(
                Recipe::SessionLifecycle(SessionLifecycle {
                    operation: operation_id(w.epoch, 1),
                    action: SessionAction::Open {
                        client_id: bytes(b"replay"),
                        expected: None,
                        clean_start: true,
                        expiry: policy,
                    },
                }),
                None,
            );
            let CommitFacts::SessionLifecycle(SessionChange::Opened {
                session: target,
                revision,
                expiry,
                ..
            }) = commit(&mut w.store, &open)
            else {
                panic!("expected a new session")
            };
            assert_eq!(expiry, policy);
            let retain = admitted(&w, 2, b"r/1", b"value", qos, &[]);
            commit(&mut w.store, &retain);
            let retained = w.store.snapshot().unwrap();
            subscribed(target, &mut w, 10, 1000, &[(b"r/#", qos, 0)], expiry::at(0));
            let page = w.store.read_work(target, None, 8).unwrap();
            let [item] = page.items.as_slice() else {
                panic!("one replay")
            };
            assert_eq!((item.cause, item.qos), (DeliveryCause::RetainedReplay, qos));
            let delivery = item.delivery;
            if claimed {
                expiry::claim(&mut w, 4, delivery, target, 7);
            }
            let before = w.store.snapshot().unwrap();
            let command = frozen(
                Recipe::ConsumeDelivery(ConsumeDelivery {
                    operation: operation_id(w.epoch, 5),
                    delivery,
                    target,
                    target_revision: revision,
                }),
                None,
            );
            let takes = policy == SessionExpiry::OnDisconnect && !claimed;
            let want = if takes {
                StoreOutcome::Committed(CommitFacts::DeliveryConsumed { delivery, target })
            } else {
                StoreOutcome::RejectedCertain(RejectReason::PreconditionFailed)
            };
            let first = w.store.apply(&command);
            assert_eq!(
                first.reply(),
                StoreReply::Outcome(want),
                "{qos:?} {policy:?} claimed={claimed}"
            );
            assert_eq!(first.committed_now(), takes);
            let after = w.store.snapshot().unwrap();
            assert_eq!(accounts_match_what_is_held(&after), Ok(()));
            assert_eq!(after.outbound, before.outbound);
            assert_eq!(
                after.accounts.exchange_slots,
                before.accounts.exchange_slots
            );
            if takes {
                assert!(after.obligations.is_empty());
                assert_eq!(after.accounts.references, retained.accounts.references);
                assert_eq!(
                    after.accounts.payload_bytes,
                    retained.accounts.payload_bytes
                );
                assert_eq!(after.retained, retained.retained);
            } else {
                assert_eq!(after.obligations, before.obligations);
                assert_eq!(after.accounts.references, before.accounts.references);
            }
            for pass in 0..2 {
                if pass == 1 {
                    w.store = reopen(w.store);
                }
                let again = w.store.apply(&command);
                assert!(!again.committed_now());
                assert_eq!(again.reply(), first.reply());
                assert_eq!(w.store.snapshot().unwrap(), after);
                if takes {
                    assert!(
                        !w.store
                            .queued_counts()
                            .unwrap()
                            .iter()
                            .any(|row| row.target == target)
                    );
                }
                assert_eq!(
                    w.store
                        .read_work(target, None, 8)
                        .unwrap()
                        .items
                        .as_slice()
                        .is_empty(),
                    takes
                );
            }
        }
    }
}

/// The answer to a page counts its copies at QoS 1 or 2 and those at QoS 0,
/// whatever the QoS their message was published at, and its receipt gives the
/// same counts.
pub fn a_page_counts_its_copies_by_qos<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
) {
    let mut w = World::with_limits(make, limits());
    let levels = [Qos::AtMostOnce, Qos::AtLeastOnce, Qos::ExactlyOnce];
    for (seq, qos) in (1..).zip(levels) {
        let topic = format!("a/{seq}");
        let command = admitted(&w, seq, topic.as_bytes(), b"1", qos, &[]);
        commit(&mut w.store, &command);
    }
    type Filters<'a> = &'a [(&'a [u8], Qos, u8)];
    let cases: [(Filters<'_>, _); 5] = [
        (&[(b"a/#", Qos::AtLeastOnce, 0)], (2, 1)),
        (
            &[(b"a/#", Qos::ExactlyOnce, 0), (b"a/2", Qos::AtMostOnce, 0)],
            (2, 2),
        ),
        (&[(b"a/#", Qos::AtMostOnce, 0)], (0, 3)),
        (&[(b"b", Qos::AtMostOnce, 0)], (0, 0)),
        (&[(b"a/#", Qos::AtMostOnce, 2 << 4)], (0, 0)),
    ];
    for (seq, (filters, expected)) in (4..).zip(cases) {
        let first = seq * 1_000_000;
        let pages = subscribed(w.b, &mut w, 10 * seq, first, filters, expiry::at(0));
        assert_eq!(copies(&pages), expected, "{filters:?}");
        for (command, facts) in pages {
            let committed = StoreOutcome::Committed(facts);
            let again = w.store.apply(&command);
            assert!(!again.committed_now());
            assert_eq!(again.reply(), StoreReply::Outcome(committed));
            // A resolution and a late answer agree in the core.
            let resolved = w.store.resolve_and_fence(command.recipe.operation());
            assert_eq!(resolved.outcome, committed);
        }
    }
}

pub fn quota_full_replacement_and_no_local_client_identity<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
) {
    let mut l = limits();
    // The retained values, their topics and their client may take half of it.
    let client = b"p1-producer".len() as u64;
    l.budget = Budget::of(2 * message_bytes(32, 32 * (3 + 4 + client)));
    let mut w = World::with_limits(make, l);
    for n in 1..=32 {
        let c = admitted(
            &w,
            n,
            format!("v/{n}").as_bytes(),
            b"old",
            Qos::AtLeastOnce,
            &[],
        );
        commit(&mut w.store, &c);
    }
    let denied = admitted(&w, 33, b"v/33", b"extra", Qos::AtLeastOnce, &[]);
    assert!(matches!(
        w.store.apply(&denied).reply(),
        StoreReply::Outcome(StoreOutcome::RejectedCertain(
            RejectReason::CapacityExceeded(_)
        ))
    ));
    let replacement = admitted(&w, 34, b"v/1", b"new", Qos::AtLeastOnce, &[]);
    commit(&mut w.store, &replacement);
    let clear = admitted(&w, 35, b"v/2", b"", Qos::AtLeastOnce, &[]);
    commit(&mut w.store, &clear);
    let fresh = admitted(&w, 36, b"v/33", b"new", Qos::AtLeastOnce, &[]);
    commit(&mut w.store, &fresh);
    w.store
        .admin(AdminCommand::DeleteSession {
            session: w.producer,
        })
        .unwrap();
    let AdminDone::SessionCreated {
        session: new_producer,
        ..
    } = w
        .store
        .admin(AdminCommand::CreateSession {
            client_id: b"p1-producer".to_vec(),
        })
        .unwrap()
    else {
        panic!()
    };
    assert_ne!(new_producer, w.producer);
    let local: (&[u8], _, _) = (b"v/#", Qos::AtMostOnce, 4);
    subscribed(new_producer, &mut w, 37, 1000, &[local], expiry::at(0));
    assert!(
        w.store
            .read_work(new_producer, None, 8)
            .unwrap()
            .items
            .is_empty(),
        "no_local_forgot_producer_client_id"
    );
    let twice: [(&[u8], _, _); 2] = [(b"v/#", Qos::AtMostOnce, 0x10); 2];
    subscribed(w.b, &mut w, 47, 2000, &twice, expiry::at(0));
    assert_eq!(
        w.store.snapshot().unwrap().obligations.len(),
        32,
        "repeated_RH1_replayed_existing_filter"
    );
}

pub fn retained_topic_names_are_not_subscription_filters<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
) {
    for qos in [Qos::AtMostOnce, Qos::AtLeastOnce, Qos::ExactlyOnce] {
        let mut w = World::with_limits(make, limits());
        let command = admitted(&w, 1, b"$share/literal", b"state", qos, &[]);
        commit(&mut w.store, &command);
        let snapshot = w.store.snapshot();
        assert!(
            snapshot.is_ok(),
            "retained_topic_name_confused_with_shared_filter: {snapshot:?}"
        );
        assert_eq!(snapshot.unwrap().retained.len(), 1);
    }
}

fn with_ids(
    command: &Command,
    publication: Option<mqttiumd_contract::ids::PublicationId>,
    payload: Option<PayloadId>,
    different: bool,
) -> Command {
    let mut bytes = Vec::new();
    command.recipe.get().encode_canonical(&mut bytes).unwrap();
    let mut recipe = Recipe::decode_canonical(&bytes, 16, 65535).unwrap();
    match &mut recipe {
        Recipe::RetainedPublication(v) => {
            if let Some(id) = publication {
                v.admission.publication = id;
            }
            if let Some(id) = payload {
                v.admission.payload.id = id;
            }
            if different {
                v.admission.topic = super::retained_conformance::bytes(b"different");
            }
        }
        Recipe::RetainedQos0(v) => {
            if let Some(id) = publication {
                v.publication = id;
            }
            if let Some(id) = payload {
                v.payload.id = id;
            }
            if different {
                v.topic = super::retained_conformance::bytes(b"different");
            }
        }
        _ => panic!(),
    }
    Command {
        recipe: FrozenRecipe::freeze(recipe).unwrap(),
        payload: command.payload.clone(),
        digest: None,
    }
}

pub fn collected_retained_identities_never_execute_again<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
) {
    for qos in [Qos::AtMostOnce, Qos::AtLeastOnce] {
        let mut w = World::with_limits(make, limits());
        let a = admitted(&w, 1, b"retired", b"old", qos, &[]);
        let original = commit(&mut w.store, &a);
        let clear = admitted(&w, 2, b"retired", b"", qos, &[]);
        commit(&mut w.store, &clear);
        assert_eq!(
            w.store.apply(&a).reply(),
            StoreReply::Outcome(StoreOutcome::Committed(original))
        );
        let state = w.store.snapshot().unwrap();
        assert!(state.retained.is_empty());
        assert!(state.publications.is_empty());
        assert!(state.payloads.is_empty());
        let same_pub = with_ids(
            &admitted(&w, 3, b"bad-pub", b"new", qos, &[]),
            Some(publication_id(w.epoch, 1)),
            None,
            false,
        );
        let old_payload = PayloadId::new(
            INCARNATION,
            w.epoch,
            LogicalOwnerId::new(0),
            PayloadSeq::new(1),
        );
        let same_payload = with_ids(
            &admitted(&w, 4, b"bad-payload", b"new", qos, &[]),
            None,
            Some(old_payload),
            false,
        );
        for command in [&same_pub, &same_payload] {
            assert_eq!(
                w.store.apply(command).reply(),
                StoreReply::Outcome(StoreOutcome::RejectedCertain(
                    RejectReason::PreconditionFailed
                )),
                "retained_identity_reused_before_collection"
            );
        }
        let closure = ReceiptClosure {
            origin: ReceiptOrigin::of(operation_id(w.epoch, 1)),
            through: operation_id(w.epoch, 4).sequence(),
            publication_through: publication_id(w.epoch, 4).sequence(),
            payload_through: PayloadSeq::new(4),
        };
        assert!(matches!(
            w.store
                .collect_receipts(ReceiptCollection {
                    closure,
                    limit: 128
                })
                .unwrap(),
            ReceiptCollectionReply::Applied { .. }
        ));
        for old in [&a, &with_ids(&a, None, None, true)] {
            assert_eq!(
                w.store.apply(old).reply(),
                StoreReply::Outcome(StoreOutcome::RetiredOutcomeUnavailable),
                "retired_retained_operation_reexecuted"
            );
        }
        let same_pub = with_ids(
            &admitted(&w, 5, b"bad-pub", b"new", qos, &[]),
            Some(publication_id(w.epoch, 1)),
            None,
            false,
        );
        let same_payload = with_ids(
            &admitted(&w, 6, b"bad-payload", b"new", qos, &[]),
            Some(publication_id(w.epoch, 100)),
            Some(old_payload),
            false,
        );
        for command in [&same_pub, &same_payload] {
            assert_eq!(
                w.store.apply(command).reply(),
                StoreReply::Outcome(StoreOutcome::RejectedCertain(
                    RejectReason::PreconditionFailed
                )),
                "retained_identity_reused_after_collection"
            );
        }
        let fresh = with_ids(
            &admitted(&w, 7, b"fresh", b"new", qos, &[]),
            Some(publication_id(w.epoch, 101)),
            None,
            false,
        );
        commit(&mut w.store, &fresh);
        let state = w.store.snapshot().unwrap();
        assert_eq!(state.retained.len(), 1);
        assert_eq!(state.accounts.references.get(), 1);
        assert_eq!(state.accounts.payload_bytes.get(), 3);
    }
}

pub fn rejected_replay_ranges_remain_reserved<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
) {
    let mut limit = limits();
    limit.references = Shares::of(1);
    let mut w = World::with_limits(make, limit);
    let a = admitted(&w, 1, b"range/x", b"old", Qos::AtLeastOnce, &[]);
    commit(&mut w.store, &a);
    let sub = subscribe(&w, 2, w.b, &[(b"range/#", Qos::AtMostOnce, 0)]);
    let facts = commit(&mut w.store, &sub);
    let page = pages(&w, 3, w.b, 1000, facts, expiry::at(0)).remove(0);
    assert!(matches!(
        w.store.apply(&page).reply(),
        StoreReply::Outcome(StoreOutcome::RejectedCertain(
            RejectReason::CapacityExceeded(_)
        ))
    ));
    let range_end = 1000 + u64::from(PAGE_SIZE) - 1;
    let collision = with_ids(
        &admitted(&w, 4, b"range/x", b"new", Qos::AtLeastOnce, &[]),
        Some(publication_id(w.epoch, range_end)),
        None,
        false,
    );
    assert_eq!(
        w.store.apply(&collision).reply(),
        StoreReply::Outcome(StoreOutcome::RejectedCertain(
            RejectReason::PreconditionFailed
        )),
        "rejected_replay_range_was_reused"
    );
    let closure = ReceiptClosure {
        origin: ReceiptOrigin::of(operation_id(w.epoch, 1)),
        through: operation_id(w.epoch, 4).sequence(),
        publication_through: publication_id(w.epoch, range_end - 1).sequence(),
        payload_through: PayloadSeq::new(4),
    };
    assert!(
        matches!(
            w.store
                .collect_receipts(ReceiptCollection {
                    closure,
                    limit: 128
                })
                .unwrap(),
            ReceiptCollectionReply::Refused(_)
        ),
        "rejected_replay_range_not_closed"
    );
    let closure = ReceiptClosure {
        publication_through: publication_id(w.epoch, range_end).sequence(),
        ..closure
    };
    assert!(matches!(
        w.store
            .collect_receipts(ReceiptCollection {
                closure,
                limit: 128
            })
            .unwrap(),
        ReceiptCollectionReply::Applied { .. }
    ));
    assert_eq!(
        w.store.apply(&page).reply(),
        StoreReply::Outcome(StoreOutcome::RetiredOutcomeUnavailable)
    );
    let state = w.store.snapshot().unwrap();
    assert_eq!(
        state.retained[b"range/x".as_slice()].publication,
        publication_id(w.epoch, 1)
    );
    assert_eq!(state.accounts.references.get(), 1);
}

// --- L17 slice A ---

/// Each retained message remembers the user who produced it: copied from
/// the producing session's owner at the retained write (None for an
/// anonymous producer), and from the Will's owner for a retained Will. A
/// replacement by another producer replaces it.
pub fn retained_records_producer_owner<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
) {
    use super::ownership_conformance::{open_as, opened, will as asked};
    let mut w = World::with_limits(make, limits());
    let anonymous = w.producer;
    let alice = opened(
        open_as(
            &mut w.store,
            w.epoch,
            100,
            b"alice-c",
            Some(b"alice"),
            None,
            false,
            None,
        ),
        w.epoch,
        100,
    );
    w.producer = alice.session;
    let command = admitted(&w, 101, b"r/a", b"21", Qos::AtLeastOnce, &[]);
    commit(&mut w.store, &command);
    let command = admitted(&w, 102, b"r/q0", b"22", Qos::AtMostOnce, &[]);
    commit(&mut w.store, &command);
    w.producer = anonymous;
    let command = admitted(&w, 103, b"r/anon", b"23", Qos::ExactlyOnce, &[]);
    commit(&mut w.store, &command);
    let owner = |state: &DurableState, topic: &[u8]| state.retained[topic].producer_owner.clone();
    let state = w.store.snapshot().unwrap();
    assert_eq!(owner(&state, b"r/a"), Some(b"alice".to_vec()));
    assert_eq!(owner(&state, b"r/q0"), Some(b"alice".to_vec()));
    assert_eq!(owner(&state, b"r/anon"), None);
    // The anonymous producer replaces alice's value: the owner follows.
    let command = admitted(&w, 104, b"r/a", b"24", Qos::AtLeastOnce, &[]);
    commit(&mut w.store, &command);
    assert_eq!(owner(&w.store.snapshot().unwrap(), b"r/a"), None);
    // A retained Will records its own owner, after its session is gone.
    let bob = opened(
        open_as(
            &mut w.store,
            w.epoch,
            105,
            b"bob-c",
            Some(b"bob"),
            None,
            false,
            Some(asked(b"r/will", Qos::ExactlyOnce, true)),
        ),
        w.epoch,
        105,
    );
    commit(
        &mut w.store,
        &frozen(
            Recipe::SessionLifecycle(mqttiumd_contract::session::SessionLifecycle {
                operation: operation_id(w.epoch, 106),
                action: mqttiumd_contract::session::SessionAction::EndWill {
                    guard: bob,
                    expiry: mqttiumd_contract::session::SessionExpiry::OnDisconnect,
                    observed_at: 0,
                    publish: true,
                },
            }),
            None,
        ),
    );
    let publication = publication_id(w.epoch, 107);
    let will = bob.opened_by.unwrap();
    let command = will_publication(&w, 107, will, (Qos::ExactlyOnce, true), &[]);
    commit(&mut w.store, &command);
    let state = w.store.snapshot().unwrap();
    assert!(!state.sessions.contains_key(&bob.session));
    assert_eq!(owner(&state, b"r/will"), Some(b"bob".to_vec()));
    assert_eq!(
        state.retained[b"r/will".as_slice()].producer_client_id,
        b"bob-c"
    );
    assert_eq!(
        state.publications[&publication].qos,
        Qos::ExactlyOnce,
        "a retained Will keeps the QoS its client asked for"
    );
}

/// The publication of `will`, a Will of `r/will` with the payload `gone`, to
/// `targets`. `qos` and `retain` are those of the Will.
pub(super) fn will_publication<S: DurableStore>(
    w: &World<S>,
    seq: u64,
    will: OperationId,
    (qos, retain): (Qos, bool),
    targets: &[SessionId],
) -> Command {
    let publication = publication_id(w.epoch, seq);
    let payload = PayloadRef {
        id: PayloadId::new(
            INCARNATION,
            w.epoch,
            LogicalOwnerId::new(0),
            PayloadSeq::new(seq),
        ),
        length: PayloadBytes::new(4),
    };
    let targets: Vec<Target> = (0u32..)
        .zip(targets)
        .map(|(index, session)| Target {
            session: *session,
            session_revision: Revision::new(1),
            delivery: DeliveryId { publication, index },
            effective_qos: qos,
            cause: DeliveryCause::LiveExact,
        })
        .collect();
    let recipe = Recipe::WillPublication(mqttiumd_contract::will::WillPublication {
        operation: operation_id(w.epoch, seq),
        will,
        publication,
        route_revision: w.store.snapshot().unwrap().route_revision,
        topic: bytes(b"r/will"),
        payload,
        costs: Costs {
            payload_bytes: payload.length,
            references: References::new(targets.len() as u64 + u64::from(retain)),
            exchange_slots: ExchangeSlots::ZERO,
            receipt_slots: ReceiptSlots::new(1),
        },
        targets: BoundedVec::from_slice(&targets, targets.len()).unwrap(),
        live_retain: retain.then_some(mqttiumd_contract::retained::RetainMask::EMPTY),
        now: Default::default(),
    });
    frozen(recipe, Some(b"gone"))
}

/// A store with a Will to be published, of QoS and RETAIN `kind`, and the Will.
/// An older message of its topic is retained, and `c` has it under the packet
/// identifier 4.
pub fn will_due<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
    limits: Limits,
    kind: (Qos, bool),
) -> (World<S>, OperationId) {
    use super::ownership_conformance::{open_as, opened, will as asked};
    use mqttiumd_contract::session::{SessionAction, SessionExpiry, SessionLifecycle};
    let mut w = World::with_limits(make, limits);
    let old = admitted(&w, 1, b"r/will", b"old", Qos::AtLeastOnce, &[w.c]);
    commit(&mut w.store, &expiry::claiming(old, &[(0, 4)]));
    let spec = asked(b"r/will", kind.0, kind.1);
    let store = &mut w.store;
    let open = open_as(store, w.epoch, 2, b"gone-c", None, None, false, Some(spec));
    let guard = opened(open, w.epoch, 2);
    let end = Recipe::SessionLifecycle(SessionLifecycle {
        operation: operation_id(w.epoch, 3),
        action: SessionAction::EndWill {
            guard,
            expiry: SessionExpiry::OnDisconnect,
            observed_at: 0,
            publish: true,
        },
    });
    commit(&mut w.store, &frozen(end, None));
    (w, guard.opened_by.unwrap())
}

/// The publication of `will`, one of `will_due`, to three readers. The first and
/// the last have it under the packet identifiers of `claims`, if there are any.
pub fn will_to_three<S: DurableStore>(
    w: &World<S>,
    seq: u64,
    will: OperationId,
    kind: (Qos, bool),
    claims: Option<(u16, u16)>,
) -> Command {
    let command = will_publication(w, seq, will, kind, &[w.producer, w.b, w.c]);
    match claims {
        Some((first, last)) => expiry::claiming(command, &[(0, first), (2, last)]),
        None => command,
    }
}

/// The commit of a Will claims its copies, as the commands after it would: the
/// same rows and the same sums. If it cannot claim them all, it does nothing, and
/// the Will is still there.
pub fn a_will_comes_with_its_claims<S: DurableStore>(make: &dyn Fn(StoreIncarnation, Limits) -> S) {
    for kind in [
        (Qos::AtLeastOnce, false),
        (Qos::AtLeastOnce, true),
        (Qos::ExactlyOnce, false),
        (Qos::ExactlyOnce, true),
    ] {
        let (mut w, will) = will_due(make, limits(), kind);
        let command = will_to_three(&w, 4, will, kind, Some((5, 5)));
        let facts = commit(&mut w.store, &command);
        let at_once = w.store.snapshot().unwrap();
        assert!(at_once.wills.is_empty());
        assert_eq!(accounts_match_what_is_held(&at_once), Ok(()));
        let again = w.store.apply(&command).reply();
        assert_eq!(again, StoreReply::Outcome(StoreOutcome::Committed(facts)));
        assert_eq!(
            w.store.snapshot().unwrap(),
            at_once,
            "the same command twice"
        );

        let (mut w, will) = will_due(make, limits(), kind);
        let plain = will_to_three(&w, 4, will, kind, None);
        commit(&mut w.store, &plain);
        let publication = publication_id(w.epoch, 4);
        for (seq, index, target) in [(5, 0, w.producer), (6, 2, w.c)] {
            let delivery = DeliveryId { publication, index };
            let _ = expiry::claim(&mut w, seq, delivery, target, 5);
        }
        let mut after = w.store.snapshot().unwrap();
        for (delivery, row) in &mut after.outbound {
            if delivery.publication == publication {
                row.claim = operation_id(w.epoch, 4);
            }
        }
        after.accounts.receipt_slots = at_once.accounts.receipt_slots;
        assert_eq!(at_once.accounts, after.accounts);
        assert_eq!(at_once.outbound, after.outbound);
        assert_eq!(at_once.obligations, after.obligations);
        assert_eq!(at_once.publications, after.publications);
        assert_eq!(at_once.retained, after.retained);
        assert_eq!(at_once.payloads, after.payloads);

        // The second claim is refused: its identifier is taken, or no place is left.
        for (exchange_slots, last) in [(128, 4), (2, 5)] {
            let limits = Limits {
                exchange_slots: ExchangeSlots::new(exchange_slots),
                ..limits()
            };
            let (mut w, will) = will_due(make, limits, kind);
            let before = w.store.snapshot().unwrap();
            let refused = will_to_three(&w, 4, will, kind, Some((5, last)));
            let reply = w.store.apply(&refused).reply();
            let certain = matches!(reply, StoreReply::Outcome(StoreOutcome::RejectedCertain(_)));
            assert!(certain, "{reply:?}");
            let state = w.store.snapshot().unwrap();
            assert_eq!(state.wills, before.wills);
            assert_eq!(state.outbound, before.outbound);
            assert_eq!(state.obligations, before.obligations);
            assert_eq!(state.publications, before.publications);
            assert_eq!(state.retained, before.retained);
            assert_eq!(state.payloads, before.payloads);
            let plain = will_to_three(&w, 5, will, kind, None);
            commit(&mut w.store, &plain);
        }
    }
}

// --- L17 slice B ---

/// A policy for the replay: `reader` may read everything but `secret/...`;
/// `writer` may write while `writer_may` holds; `source_checked` false is
/// `check_retain_source false`, which the writer's policy answers by allowing
/// every producer.
struct ReplayRules {
    writer_may: std::sync::atomic::AtomicBool,
    source_checked: bool,
}

impl mqttiumd_contract::access::AccessCheck for ReplayRules {
    fn can_read(&self, principal: Option<&[u8]>, _client: &[u8], topic: &[u8]) -> bool {
        principal == Some(b"reader") && !topic.starts_with(b"secret/")
    }
    fn can_write(&self, principal: Option<&[u8]>, _client: &[u8], _topic: &[u8]) -> bool {
        !self.source_checked
            || (principal == Some(b"writer")
                && self.writer_may.load(std::sync::atomic::Ordering::Relaxed))
    }
    fn covers(&self, _principal: Option<&[u8]>, _client: &[u8], _filter: &[u8]) -> bool {
        false
    }
}

/// Record 0081: a retained message is served to a new subscriber only if
/// it may read it and, with `check_retain_source`, its producer may still
/// write it, under the rights in force at the replay. Nothing is deleted:
/// a right given back serves the message again.
pub fn retained_replay_follows_current_rights<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
) {
    use super::ownership_conformance::{open_as, opened};
    use std::sync::atomic::Ordering::Relaxed;
    for source_checked in [true, false] {
        let mut w = World::with_limits(make, limits());
        let writer = opened(
            open_as(
                &mut w.store,
                w.epoch,
                100,
                b"writer-c",
                Some(b"writer"),
                None,
                false,
                None,
            ),
            w.epoch,
            100,
        );
        w.producer = writer.session;
        let kept = admitted(&w, 101, b"r/a", b"kept", Qos::AtLeastOnce, &[]);
        commit(&mut w.store, &kept);
        let hidden = admitted(&w, 102, b"secret/a", b"hidden", Qos::AtLeastOnce, &[]);
        commit(&mut w.store, &hidden);
        let rules = std::sync::Arc::new(ReplayRules {
            writer_may: std::sync::atomic::AtomicBool::new(true),
            source_checked,
        });
        w.store.set_access_policy(rules.clone());
        let mut seq = 200;
        // Each step is a new subscriber of `#`, so that each replays alone.
        let mut served = |w: &mut World<S>, owner: &[u8]| -> Vec<Vec<u8>> {
            seq += 10;
            let client = format!("sub-{seq}");
            let reply = open_as(
                &mut w.store,
                w.epoch,
                seq,
                client.as_bytes(),
                Some(owner),
                None,
                false,
                None,
            );
            let StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                mqttiumd_contract::session::SessionChange::Opened { session, .. },
            ))) = reply
            else {
                panic!("the open did not commit: {reply:?}");
            };
            let all: (&[u8], _, _) = (b"#", Qos::AtLeastOnce, 0);
            let first = seq * 100_000;
            let pages = subscribed(session, w, seq + 1, first, &[all], expiry::at(0));
            let page = w.store.read_work(session, None, 8).unwrap();
            // A copy the rights filter out is neither queued nor counted.
            assert_eq!(copies(&pages), (page.items.len() as u32, 0));
            let mut topics: Vec<Vec<u8>> = page
                .items
                .as_slice()
                .iter()
                .map(|item| item.topic.as_slice().to_vec())
                .collect();
            topics.sort();
            topics
        };
        assert_eq!(
            served(&mut w, b"reader"),
            [b"r/a".to_vec()],
            "readable only"
        );
        assert!(
            served(&mut w, b"other").is_empty(),
            "a subscriber without the read right"
        );
        rules.writer_may.store(false, Relaxed);
        let after_revoke = served(&mut w, b"reader");
        if source_checked {
            assert!(after_revoke.is_empty(), "the producer lost its write right");
        } else {
            assert_eq!(after_revoke, [b"r/a".to_vec()], "check_retain_source false");
        }
        rules.writer_may.store(true, Relaxed);
        assert_eq!(
            served(&mut w, b"reader"),
            [b"r/a".to_vec()],
            "the right given back"
        );
        assert_eq!(
            w.store.snapshot().unwrap().retained.len(),
            2,
            "nothing deleted"
        );
    }
}

/// Retained replays under a policy that hides one value, `a/hidden`, the
/// first in order: filters that overlap, whose pages come once the hidden value
/// and another are replaced, a second replay, a filter that replays only when it
/// is new, then a claim, a consumption and a finish of the copies served, and
/// a publication that names the route revision they left; last, a replay to
/// a session that replaced another just before. Each commits in `w`; the
/// commands are returned.
pub fn narrowed_replays<S: DurableStore>(w: &mut World<S>) -> Vec<Command> {
    use mqttiumd_contract::command::{ClaimDelivery, ConsumeDelivery, FinishDelivery};
    use mqttiumd_contract::ids::OutboundPacketId;
    use mqttiumd_contract::session::{
        SessionAction, SessionChange, SessionExpiry, SessionGuard, SessionLifecycle,
    };
    w.store.set_access_policy(hiding_policy());
    let mut commands = Vec::new();
    let mut run = |w: &mut World<S>, command: Command| {
        let facts = commit(&mut w.store, &command);
        commands.push(command);
        facts
    };
    let copy = |w: &World<S>, first: u64| DeliveryId {
        publication: publication_id(w.epoch, first),
        index: 0,
    };
    let (b, c, once) = (w.b, w.c, Qos::AtLeastOnce);
    for (seq, topic) in [(2, &b"a/hidden"[..]), (3, b"r/1"), (4, b"r/2")] {
        let value = admitted(w, seq, topic, b"first", once, &[]);
        run(w, value);
    }
    let sub = subscribe(w, 5, b, &[(b"#", once, 0), (b"r/+", once, 0)]);
    let facts = run(w, sub);
    for (seq, topic) in [(6, &b"a/hidden"[..]), (7, b"r/1")] {
        let value = admitted(w, seq, topic, b"second", once, &[]);
        run(w, value);
    }
    for page in pages(w, 505, b, 100_000, facts, expiry::at(0)) {
        run(w, page);
    }
    const ONLY_NEW: u8 = 0x10;
    let more: [(_, _, _, &[(&[u8], _, _)]); 2] = [
        (8, c, 200_000, &[(b"#", Qos::AtMostOnce, 0)]),
        (
            9,
            b,
            300_000,
            &[(b"#", once, ONLY_NEW), (b"+/+", once, ONLY_NEW)],
        ),
    ];
    for (seq, session, first, filters) in more {
        let sub = subscribe(w, seq, session, filters);
        let facts = run(w, sub);
        for page in pages(w, 500 + seq, session, first, facts, expiry::at(0)) {
            run(w, page);
        }
    }
    let finish = FinishDelivery {
        operation: operation_id(w.epoch, 12),
        delivery: copy(w, 100_000),
        target: b,
        target_revision: Revision::new(1),
        packet_id: OutboundPacketId::new(1).unwrap(),
        claim: operation_id(w.epoch, 10),
    };
    let claim = Recipe::ClaimDelivery(ClaimDelivery {
        operation: finish.claim,
        delivery: finish.delivery,
        target: b,
        target_revision: finish.target_revision,
        packet_id: finish.packet_id,
    });
    run(w, frozen(claim, None));
    let consume = Recipe::ConsumeDelivery(ConsumeDelivery {
        operation: operation_id(w.epoch, 11),
        delivery: copy(w, 200_000),
        target: c,
        target_revision: Revision::new(1),
    });
    run(w, frozen(consume, None));
    run(w, frozen(Recipe::FinishDelivery(finish), None));
    let queued = admitted(w, 13, b"r/3", b"queued", once, &[b]);
    run(w, queued);
    let mut expected = None;
    for (seq, clean_start) in [(14, false), (15, true)] {
        let operation = operation_id(w.epoch, seq);
        let open = Recipe::SessionLifecycle(SessionLifecycle {
            operation,
            action: SessionAction::OpenWillAt {
                client_id: bytes(b"late"),
                expected,
                clean_start,
                expiry: SessionExpiry::Never,
                now: 0,
                will: None,
                owner: None,
            },
        });
        let CommitFacts::SessionLifecycle(SessionChange::Opened { session, .. }) =
            run(w, frozen(open, None))
        else {
            panic!("not an open");
        };
        expected = Some(SessionGuard {
            session,
            opened_by: Some(operation),
        });
    }
    let late = expected.unwrap().session;
    let sub = subscribe(w, 16, late, &[(b"#", once, 0)]);
    let facts = run(w, sub);
    for page in pages(w, 516, late, 400_000, facts, expiry::at(0)) {
        run(w, page);
    }
    commands
}

/// The policy of `narrowed_replays`.
#[must_use]
pub fn hiding_policy() -> mqttiumd_contract::access::SharedAccess {
    std::sync::Arc::new(super::ownership_conformance::DenyTopic(b"a/hidden"))
}

/// A retained message at QoS 0 that the store has no room for loses its
/// copies, then its value, and the value before it is never left, one command
/// at a time or in a `group`. The answers stay the same, after a restart too
/// (`reopen`).
pub fn a_qos0_message_loses_its_copies_then_its_value<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
    reopen: &dyn Fn(S) -> S,
    group: &dyn Fn(&mut S, &[&Command]) -> Vec<Applied>,
) {
    // A message takes `MESSAGE_BYTES` besides its topic and its payload, and
    // `RECIPIENT_BYTES` for each receiver after the first; a retained one, the
    // 11 bytes of its producer's ClientID too.
    let limits = Limits {
        budget: Budget::of(16 * MESSAGE_BYTES),
        ..limits()
    };
    let mut model = World::with_limits(&MemoryStore::create, limits);
    let (b, c, producer) = (model.b, model.c, model.producer);
    let owed = DeliveryId {
        publication: publication_id(model.epoch, 1),
        index: 0,
    };
    let zero = |seq, payload: &[u8], targets: &[SessionId]| {
        admitted(&model, seq, b"t", payload, Qos::AtMostOnce, targets)
    };
    // What the messages may take, but the first one, retained and with a copy.
    let first = MESSAGE_BYTES + RECIPIENT_BYTES + 1 + 1 + 11;
    let rest = limits.budget.messages() - first - MESSAGE_BYTES - TOPIC.len() as u64;
    let commands = [
        zero(1, b"a", &[b]),
        // No room is left.
        model.admission(2, 2, &vec![b'x'; rest as usize], &[b]),
        // As long as the value before it, which `b` is still owed.
        zero(3, b"b", &[]),
        frozen(
            Recipe::ConsumeDelivery(mqttiumd_contract::command::ConsumeDelivery {
                operation: operation_id(model.epoch, 4),
                delivery: owed,
                target: b,
                target_revision: Revision::new(1),
            }),
            None,
        ),
        zero(5, b"c", &[]),
        zero(6, b"d", &[b, c]),
        // A byte more than the first left with its copy.
        zero(7, &[b'e'; RECIPIENT_BYTES as usize + 2], &[]),
        zero(8, b"f", &[]),
        // A clear, with a copy for each of three.
        zero(9, b"", &[b, c, producer]),
        zero(10, b"g", &[b]),
    ];
    let whole = |publication| CommitFacts::RetainedQos0Stored { publication };
    let short = |publication, value| CommitFacts::RetainedQos0Short { publication, value };
    let expected: [(Option<CommitFacts>, &[u8]); 10] = [
        (Some(whole(publication_id(model.epoch, 1))), b"a"),
        (None, b"a"),
        (Some(short(publication_id(model.epoch, 3), false)), b""),
        (None, b""),
        (Some(whole(publication_id(model.epoch, 5))), b"c"),
        (Some(short(publication_id(model.epoch, 6), true)), b"d"),
        (Some(short(publication_id(model.epoch, 7), false)), b""),
        (Some(whole(publication_id(model.epoch, 8))), b"f"),
        (Some(short(publication_id(model.epoch, 9), false)), b""),
        (Some(whole(publication_id(model.epoch, 10))), b"g"),
    ];
    let mut w = World::with_limits(make, limits);
    let mut answers = Vec::new();
    for (number, (command, (facts, value))) in (1..).zip(commands.iter().zip(expected)) {
        let answer = w.store.apply(command);
        assert!(answer.committed_now(), "command {number}: {answer:?}");
        if let Some(facts) = facts {
            assert_eq!(answer, Applied::committed(facts), "command {number}");
        }
        assert_eq!(model.store.apply(command), answer, "command {number}");
        answers.push(answer);
        let state = w.store.snapshot().unwrap();
        assert_eq!(state, model.store.snapshot().unwrap(), "command {number}");
        assert_eq!(accounts_match_what_is_held(&state), Ok(()));
        let kept = state.retained.get(&b"t"[..]).map_or(&b""[..], |record| {
            let payload = state.publications[&record.publication].payload;
            state.payloads[&payload].bytes.as_slice()
        });
        assert_eq!(kept, value, "command {number}");
        let copies = |sequence| {
            let publication = publication_id(model.epoch, sequence);
            let of = |id: &&DeliveryId| id.publication == publication;
            state.obligations.keys().filter(of).count()
        };
        assert_eq!((copies(1), copies(6)), (usize::from(number < 4), 0));
    }
    let state = w.store.snapshot().unwrap();
    let mut together = World::with_limits(make, limits);
    let all: Vec<&Command> = commands.iter().collect();
    assert_eq!(group(&mut together.store, &all), answers);
    assert_eq!(together.store.snapshot().unwrap(), state);
    // Asked again, nothing changes.
    let mut store = reopen(together.store);
    for (command, answer) in commands.iter().zip(&answers) {
        let again = store.apply(command);
        assert!(!again.committed_now());
        assert_eq!(again.reply(), answer.reply());
    }
    assert_eq!(store.snapshot().unwrap(), state);
}

pub fn all<S: DurableStore>(make: &dyn Fn(StoreIncarnation, Limits) -> S) {
    rejected_replay_ranges_remain_reserved(make);
    collected_retained_identities_never_execute_again(make);
    retained_topic_names_are_not_subscription_filters(make);
    retained_survives_without_targets_and_producer(make);
    retained_replacement_clear_and_replay_freeze(make);
    thirty_two_topics_and_ordered_options(make);
    a_page_counts_its_copies_by_qos(make);
    quota_full_replacement_and_no_local_client_identity(make);
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn consume_above_qos0_memory() {
        consume_above_qos0(&MemoryStore::create, &|store| {
            MemoryStore::reopen(store.snapshot().unwrap())
        });
    }
    #[test]
    fn deterministic_retained_contract() {
        all(&MemoryStore::create);
    }
    #[test]
    fn a_qos0_message_loses_its_copies_then_its_value() {
        super::a_qos0_message_loses_its_copies_then_its_value(
            &MemoryStore::create,
            &|store| store,
            &|store, commands| commands.iter().map(|one| store.apply(one)).collect(),
        );
    }
}

/// The temporal suite is shared verbatim by the deterministic and SQL writers.
pub mod expiry {
    use super::*;
    use mqttiumd_contract::command::{ClaimDelivery, FinishDelivery, InlineClaim, WithClaims};
    use mqttiumd_contract::ids::OutboundPacketId;
    use mqttiumd_contract::message_expiry::{
        ExpireDelivery, ExpiringAdmission, ExpiringPublication, MessageExpiry, MessageTime,
        NANOS_PER_SECOND,
    };

    pub fn at(seconds: u64) -> MessageTime {
        MessageTime {
            logical: seconds * NANOS_PER_SECOND,
        }
    }
    /// The clocks at `now` of a machine that started when the store was made.
    pub fn reading(now: MessageTime) -> SessionClockReading {
        SessionClockReading {
            domain: [7; 32],
            tick: now.logical,
            civil: now.logical,
        }
    }
    pub(crate) fn clock<S: DurableStore>(store: &mut S, now: MessageTime) {
        anchored(store, reading(now));
    }
    fn anchored<S: DurableStore>(store: &mut S, reading: SessionClockReading) -> MessageTime {
        let expected = store.snapshot().unwrap().session_clock;
        let anchor = store.checkpoint_session_clock(expected, reading).unwrap();
        MessageTime {
            logical: anchor.logical,
        }
    }
    pub fn expiring(command: Command, expiry: MessageExpiry) -> Command {
        let mut canonical = Vec::new();
        command
            .recipe
            .get()
            .encode_canonical(&mut canonical)
            .unwrap();
        let admission = match Recipe::decode_canonical(&canonical, 16, 65535).unwrap() {
            Recipe::RetainedPublication(value) => ExpiringAdmission::Qos12(value),
            Recipe::RetainedQos0(value) => ExpiringAdmission::Qos0(value),
            _ => panic!("expected retained admission"),
        };
        Command {
            recipe: FrozenRecipe::freeze(Recipe::ExpiringPublication(ExpiringPublication {
                admission,
                expiry,
            }))
            .unwrap(),
            payload: command.payload,
            digest: None,
        }
    }
    /// The admission of a retained value on `topic`, with no target, that
    /// expires `seconds` after `at(0)`.
    pub fn retained_value<S: DurableStore>(
        w: &World<S>,
        seq: u64,
        topic: &[u8],
        seconds: u32,
    ) -> Command {
        expiring(
            admitted(w, seq, topic, b"value", Qos::AtLeastOnce, &[]),
            lifetime(seconds),
        )
    }
    pub(crate) fn lifetime(seconds: u32) -> MessageExpiry {
        MessageExpiry {
            observed: at(0),
            interval: seconds,
        }
    }
    /// `command`, the admission of a message with RETAIN or of a Will, with
    /// `claims`: a target, and the packet identifier it gets.
    pub(crate) fn claiming(command: Command, claims: &[(u16, u16)]) -> Command {
        let mut canonical = Vec::new();
        let recipe = command.recipe.get();
        recipe.encode_canonical(&mut canonical).unwrap();
        let claims: Vec<_> = (claims.iter())
            .map(|&(target_index, packet)| InlineClaim {
                target_index,
                packet_id: OutboundPacketId::new(packet).unwrap(),
            })
            .collect();
        let recipe = Recipe::WithClaims(WithClaims {
            inner: Box::new(Recipe::decode_canonical(&canonical, 16, 65535).unwrap()),
            claims: BoundedVec::from_slice(&claims, claims.len()).unwrap(),
        });
        Command {
            payload: command.payload,
            ..frozen(recipe, None)
        }
    }
    pub(crate) fn claim<S: DurableStore>(
        w: &mut World<S>,
        seq: u64,
        delivery: DeliveryId,
        target: SessionId,
        packet: u16,
    ) -> FinishDelivery {
        let packet_id = OutboundPacketId::new(packet).unwrap();
        let operation = operation_id(w.epoch, seq);
        commit(
            &mut w.store,
            &frozen(
                Recipe::ClaimDelivery(ClaimDelivery {
                    operation,
                    delivery,
                    target,
                    target_revision: Revision::new(1),
                    packet_id,
                }),
                None,
            ),
        );
        FinishDelivery {
            operation: operation_id(w.epoch, seq + 1),
            delivery,
            target,
            target_revision: Revision::new(1),
            packet_id,
            claim: operation,
        }
    }

    pub fn shared_refs_replay_and_source_end<S: DurableStore>(
        make: &dyn Fn(StoreIncarnation, Limits) -> S,
    ) {
        let mut w = World::with_limits(make, limits());
        clock(&mut w.store, at(0));
        let expiry = lifetime(2);
        let admitted = expiring(
            admitted(
                &w,
                1,
                b"expiry/value",
                b"original",
                Qos::ExactlyOnce,
                &[w.b],
            ),
            expiry,
        );
        let original = commit(&mut w.store, &admitted);
        let filter: (&[u8], _, _) = (b"expiry/#", Qos::AtLeastOnce, 0);
        subscribed(w.c, &mut w, 2, 1000, &[filter], at(1));
        w.store
            .admin(AdminCommand::DeleteSession {
                session: w.producer,
            })
            .unwrap();
        let state = w.store.snapshot().unwrap();
        assert_eq!(state.accounts.references.get(), 3);
        assert_eq!(state.accounts.payload_bytes.get(), 8);
        assert_eq!(state.publications.len(), 2);
        for target in [w.b, w.c] {
            assert_eq!(
                w.store.read_work(target, None, 8).unwrap().items.as_slice()[0].expiry,
                Some(expiry),
                "replay_refreshed_expiry_origin"
            );
        }
        let sweep = w.store.expire_messages(at(2), None, 4).unwrap();
        assert_eq!(
            sweep.removed.len(),
            2,
            "expiry_did_not_end_every_unclaimed_copy"
        );
        assert_eq!(sweep.retained_removed, 1);
        let state = w.store.snapshot().unwrap();
        assert_eq!(state.accounts.references.get(), 0);
        assert_eq!(state.accounts.payload_bytes.get(), 0);
        assert!(state.payloads.is_empty());
        assert!(state.publications.is_empty());
        assert_eq!(
            w.store.apply(&admitted).reply(),
            StoreReply::Outcome(StoreOutcome::Committed(original))
        );
        assert!(
            w.store.snapshot().unwrap().retained.is_empty(),
            "receipt_replay_renewed_lifetime"
        );
        let retry = w.store.expire_messages(at(2), None, 4).unwrap();
        assert!(retry.removed.is_empty());
        assert_eq!(retry.retained_removed, 0);
    }

    pub fn claimed_copies_stay_and_end_by_their_exact_claim<S: DurableStore>(
        make: &dyn Fn(StoreIncarnation, Limits) -> S,
    ) {
        let mut w = World::with_limits(make, limits());
        clock(&mut w.store, at(0));
        let expiry = lifetime(1);
        let command = expiring(
            admitted(
                &w,
                1,
                b"expiry/claimed",
                b"payload",
                Qos::AtLeastOnce,
                &[w.b, w.c],
            ),
            expiry,
        );
        commit(&mut w.store, &command);
        let b = w.b;
        let c = w.c;
        let b_id = DeliveryId {
            publication: publication_id(w.epoch, 1),
            index: 0,
        };
        let c_id = DeliveryId {
            publication: publication_id(w.epoch, 1),
            index: 1,
        };
        let b_finish = claim(&mut w, 2, b_id, b, 1);
        let mut c_finish = claim(&mut w, 4, c_id, c, 1);
        let sweep = w.store.expire_messages(at(1), None, 4).unwrap();
        assert!(sweep.removed.is_empty(), "claimed_payload_released");
        assert_eq!(sweep.retained_removed, 1);
        let state = w.store.snapshot().unwrap();
        assert_eq!(state.accounts.references.get(), 2);
        assert_eq!(
            state.outbound.keys().copied().collect::<Vec<_>>(),
            [b_id, c_id]
        );
        let mut wrong = b_finish;
        wrong.operation = operation_id(w.epoch, 7);
        wrong.claim = c_finish.claim;
        assert!(matches!(
            w.store
                .apply(&frozen(
                    Recipe::ExpireDelivery(ExpireDelivery {
                        finish: wrong,
                        expiry,
                        observed: at(1)
                    }),
                    None
                ))
                .reply(),
            StoreReply::Outcome(StoreOutcome::RejectedCertain(
                RejectReason::PreconditionFailed
            ))
        ));
        commit(
            &mut w.store,
            &frozen(
                Recipe::ExpireDelivery(ExpireDelivery {
                    finish: b_finish,
                    expiry,
                    observed: at(1),
                }),
                None,
            ),
        );
        c_finish.operation = operation_id(w.epoch, 9);
        commit(
            &mut w.store,
            &frozen(Recipe::FinishDelivery(c_finish), None),
        );
        assert_eq!(w.store.snapshot().unwrap().accounts.references.get(), 0);
        assert!(w.store.snapshot().unwrap().outbound.is_empty());
    }

    /// The commit of a retained message claims a copy, as the command after it
    /// would. It keeps this copy even if the message has expired meanwhile: who
    /// made the claim ends it.
    pub fn a_retained_message_comes_with_its_claim<S: DurableStore>(
        make: &dyn Fn(StoreIncarnation, Limits) -> S,
    ) {
        for (expiry, now) in [(None, 0), (Some(lifetime(2)), 1), (Some(lifetime(2)), 3)] {
            let mut w = World::with_limits(make, limits());
            clock(&mut w.store, at(now));
            let of = |w: &World<S>| {
                let targets = [w.b, w.c];
                let plain = admitted(w, 1, b"claimed", b"on", Qos::AtLeastOnce, &targets);
                match expiry {
                    Some(expiry) => expiring(plain, expiry),
                    None => plain,
                }
            };
            let delivery = DeliveryId {
                publication: publication_id(w.epoch, 1),
                index: 0,
            };
            let command = claiming(of(&w), &[(0, 5)]);
            commit(&mut w.store, &command);
            let state = w.store.snapshot().unwrap();
            let row = &state.outbound[&delivery];
            assert_eq!(
                (row.target, row.packet_id.get(), row.claim),
                (w.b, 5, operation_id(w.epoch, 1))
            );
            assert_eq!(accounts_match_what_is_held(&state), Ok(()));
            if now < 2 {
                let mut other = World::with_limits(make, limits());
                clock(&mut other.store, at(now));
                let command = of(&other);
                commit(&mut other.store, &command);
                let target = other.b;
                let _ = claim(&mut other, 2, delivery, target, 5);
                let after = other.store.snapshot().unwrap();
                assert_eq!(state.obligations, after.obligations);
                assert_eq!(state.publications, after.publications);
                assert_eq!(state.retained, after.retained);
                assert_eq!(state.payloads, after.payloads);
            }
            let Some(expiry) = expiry else {
                continue;
            };
            let sweep = w.store.expire_messages(at(3), None, 4).unwrap();
            assert_eq!((sweep.removed.len(), sweep.retained_removed), (1, 1));
            let finish = FinishDelivery {
                operation: operation_id(w.epoch, 2),
                delivery,
                target: w.b,
                target_revision: Revision::new(1),
                packet_id: OutboundPacketId::new(5).unwrap(),
                claim: operation_id(w.epoch, 1),
            };
            let ends = Recipe::ExpireDelivery(ExpireDelivery {
                finish,
                expiry,
                observed: at(3),
            });
            commit(&mut w.store, &frozen(ends, None));
            let state = w.store.snapshot().unwrap();
            assert_eq!(state.accounts.references.get(), 0);
            assert!(state.publications.is_empty() && state.outbound.is_empty());
        }
    }

    pub fn zero_replacement_at_capacity_and_qos2_continuation<S: DurableStore>(
        make: &dyn Fn(StoreIncarnation, Limits) -> S,
    ) {
        let mut l = limits();
        l.references = Shares::of(1);
        let client = b"p1-producer".len() as u64;
        l.budget = Budget::of(2 * message_bytes(1, 3 + 12 + client));
        let mut w = World::with_limits(make, l);
        clock(&mut w.store, at(0));
        let old = admitted(&w, 1, b"expiry/value", b"old", Qos::AtLeastOnce, &[]);
        commit(&mut w.store, &old);
        let zero = expiring(
            admitted(
                &w,
                2,
                b"expiry/value",
                b"larger replacement",
                Qos::ExactlyOnce,
                &[w.b],
            ),
            lifetime(0),
        );
        commit(&mut w.store, &zero);
        let state = w.store.snapshot().unwrap();
        assert!(state.retained.is_empty());
        assert!(state.obligations.is_empty());
        assert!(state.payloads.is_empty());
        assert_eq!(state.accounts.references.get(), 0);
        assert_eq!(state.accounts.payload_bytes.get(), 0);
        assert_eq!(state.inbound.len(), 1, "expiry_ended_qos2_handshake");
        let release = w.release(3, 2, 2);
        commit(&mut w.store, &release);
        assert!(w.store.snapshot().unwrap().publications.is_empty());
    }

    /// A stop counts in the age of a stored message, by the civil clock and
    /// never backwards; a message whose lifetime passed in it goes with its
    /// room.
    pub fn a_stop_counts_in_the_age_of_a_message<S: DurableStore>(
        make: &dyn Fn(StoreIncarnation, Limits) -> S,
    ) {
        let mut w = World::with_limits(make, limits());
        clock(&mut w.store, at(0));
        let expiry = MessageExpiry {
            observed: at(3),
            interval: 10,
        };
        let command = expiring(
            admitted(&w, 1, b"expiry/value", b"held", Qos::AtLeastOnce, &[w.b]),
            expiry,
        );
        commit(&mut w.store, &command);
        clock(&mut w.store, at(4));
        // Another machine, or another start of it: only `civil` compares.
        let started = |domain: u8, civil: u64| SessionClockReading {
            domain: [domain; 32],
            tick: 0,
            civil: at(civil).logical,
        };
        // Zero says that its clock is not known: nothing is counted on either
        // side of that run.
        assert_eq!(anchored(&mut w.store, started(5, 0)), at(4));
        assert_eq!(anchored(&mut w.store, started(6, 100)), at(4));
        // Its clock was set back, then eight seconds pass.
        assert_eq!(anchored(&mut w.store, started(8, 1)), at(4));
        assert_eq!(anchored(&mut w.store, started(9, 9)), at(12));
        let before = w.store.snapshot().unwrap();
        let sweep = w.store.expire_messages(at(12), None, 4).unwrap();
        assert!(sweep.removed.is_empty() && sweep.retained_removed == 0);
        assert_eq!(w.store.snapshot().unwrap(), before);
        let filter: (&[u8], _, _) = (b"expiry/#", Qos::AtMostOnce, 0);
        subscribed(w.c, &mut w, 3, 1000, &[filter], at(12));
        let work = w.store.read_work(w.c, None, 8).unwrap();
        assert_eq!(work.items.as_slice()[0].expiry, Some(expiry));

        let now = anchored(&mut w.store, started(10, 10));
        assert_eq!(now, at(13));
        let sweep = w.store.expire_messages(now, None, 4).unwrap();
        assert_eq!(sweep.removed.len(), 2, "a_stop_lengthened_a_lifetime");
        assert_eq!(sweep.retained_removed, 1);
        assert_eq!(w.store.snapshot().unwrap().accounts.references.get(), 0);
    }

    pub fn thirty_two_timed_replays_keep_original_ttl<S: DurableStore>(
        make: &dyn Fn(StoreIncarnation, Limits) -> S,
    ) {
        let mut w = World::with_limits(make, limits());
        clock(&mut w.store, at(0));
        let expiry = lifetime(10);
        for n in 1..=32 {
            let c = expiring(
                admitted(
                    &w,
                    n,
                    format!("expiry/{n:02}").as_bytes(),
                    &[n as u8],
                    Qos::AtLeastOnce,
                    &[],
                ),
                expiry,
            );
            commit(&mut w.store, &c);
        }
        let filters: [(&[u8], _, _); 3] = [0x20, 0x10, 0].map(|options| {
            let filter: &[u8] = b"expiry/#";
            (filter, Qos::AtMostOnce, options)
        });
        subscribed(w.b, &mut w, 33, 1000, &filters, at(9));
        let state = w.store.snapshot().unwrap();
        assert_eq!(
            state.obligations.len(),
            32,
            "timed_replay_truncated_or_RH_order_lost"
        );
        assert_eq!(state.accounts.references.get(), 64);
        for row in state.publications.values() {
            assert_eq!(row.expiry, Some(expiry), "replay_refreshed_expiry_origin");
        }
        let mut cursor = None;
        let mut removed = 0;
        let mut retained = 0;
        loop {
            let page = w.store.expire_messages(at(10), cursor, 4).unwrap();
            removed += page.removed.len();
            retained += page.retained_removed;
            cursor = page.next;
            if !page.more {
                break;
            }
            assert!(cursor.is_some());
        }
        assert_eq!(removed, 32);
        assert_eq!(retained, 32);
        assert_eq!(w.store.snapshot().unwrap().accounts.references.get(), 0);
        subscribed(w.c, &mut w, 36, 2000, &filters, at(10));
        assert!(w.store.read_work(w.c, None, 8).unwrap().items.is_empty());
    }

    pub fn expired_retained_values_are_skipped_without_maintenance<S: DurableStore>(
        make: &dyn Fn(StoreIncarnation, Limits) -> S,
    ) {
        let mut w = World::with_limits(make, limits());
        clock(&mut w.store, at(0));
        let c = expiring(
            admitted(&w, 1, b"expiry/value", b"old", Qos::AtLeastOnce, &[]),
            lifetime(1),
        );
        commit(&mut w.store, &c);
        let filter: (&[u8], _, _) = (b"expiry/#", Qos::AtMostOnce, 0);
        subscribed(w.b, &mut w, 2, 1000, &[filter], at(1));
        assert!(
            w.store.read_work(w.b, None, 8).unwrap().items.is_empty(),
            "expired_retained_replayed"
        );
        assert_eq!(
            w.store.snapshot().unwrap().retained.len(),
            1,
            "selection performed unrequested maintenance"
        );
    }

    pub fn offline_expiry_removes_pending_copies<S: DurableStore>(
        make: &dyn Fn(StoreIncarnation, Limits) -> S,
    ) {
        use mqttiumd_contract::session::{
            SessionAction, SessionExpiry, SessionGuard, SessionLifecycle,
        };
        let mut w = World::with_limits(make, limits());
        clock(&mut w.store, at(0));
        let b = w.b;
        let client = w.store.snapshot().unwrap().sessions[&b].client_id.clone();
        let opened = operation_id(w.epoch, 1);
        commit(
            &mut w.store,
            &frozen(
                Recipe::SessionLifecycle(SessionLifecycle {
                    operation: opened,
                    action: SessionAction::Open {
                        client_id: bytes(&client),
                        expected: Some(SessionGuard {
                            session: b,
                            opened_by: None,
                        }),
                        clean_start: false,
                        expiry: SessionExpiry::Never,
                    },
                }),
                None,
            ),
        );
        let c = expiring(
            admitted(&w, 2, b"expiry/offline", b"pending", Qos::AtLeastOnce, &[b]),
            lifetime(2),
        );
        commit(&mut w.store, &c);
        commit(
            &mut w.store,
            &frozen(
                Recipe::SessionLifecycle(SessionLifecycle {
                    operation: operation_id(w.epoch, 3),
                    action: SessionAction::Detach {
                        guard: SessionGuard {
                            session: b,
                            opened_by: Some(opened),
                        },
                        expiry: SessionExpiry::Never,
                        observed_at: 0,
                    },
                }),
                None,
            ),
        );
        assert!(w.store.snapshot().unwrap().sessions[&b].detached.is_some());
        let result = w.store.expire_messages(at(2), None, 4).unwrap();
        assert_eq!(result.removed.len(), 1, "offline_expiry_ignored");
        assert!(
            w.store.read_work(b, None, 8).unwrap().items.is_empty(),
            "offline_expiry_ignored"
        );
        assert!(
            w.store.snapshot().unwrap().sessions[&b].detached.is_some(),
            "message expiry ended persistent session"
        );
    }

    pub fn frozen_observations_may_precede_latest_checkpoint<S: DurableStore>(
        make: &dyn Fn(StoreIncarnation, Limits) -> S,
    ) {
        let mut w = World::with_limits(make, limits());
        clock(&mut w.store, at(5));
        let expiry = lifetime(10);
        let c = expiring(
            admitted(&w, 1, b"expiry/frozen", b"held", Qos::AtLeastOnce, &[]),
            expiry,
        );
        commit(&mut w.store, &c);
        let filter: (&[u8], _, _) = (b"expiry/#", Qos::AtMostOnce, 0);
        subscribed(w.b, &mut w, 10, 1000, &[filter], at(4));
        assert_eq!(
            w.store.read_work(w.b, None, 8).unwrap().items.as_slice()[0].expiry,
            Some(expiry),
            "checkpoint_renewed_or_refused_frozen_lifetime"
        );
        let future = MessageExpiry {
            observed: at(20),
            interval: 1,
        };
        let c = expiring(
            admitted(&w, 3, b"expiry/future", b"future", Qos::AtLeastOnce, &[]),
            future,
        );
        commit(&mut w.store, &c);
        let before = w.store.snapshot().unwrap();
        let result = w.store.expire_messages(at(19), None, 4).unwrap();
        assert_eq!(result.retained_removed, 1);
        assert_eq!(result.removed.len(), 1);
        let after = w.store.snapshot().unwrap();
        assert_eq!(
            after.publications.get(&publication_id(w.epoch, 3)),
            before.publications.get(&publication_id(w.epoch, 3)),
            "maintenance_aged_a_later_admission"
        );
        assert_eq!(after.accounts.references.get(), 1);
    }

    pub fn maintenance_retry_skips_admissions_after_the_frozen_observation<S: DurableStore>(
        make: &dyn Fn(StoreIncarnation, Limits) -> S,
    ) {
        let mut w = World::with_limits(make, limits());
        clock(&mut w.store, at(0));
        let old = expiring(
            admitted(&w, 1, b"expiry/old", b"old", Qos::AtLeastOnce, &[w.b]),
            lifetime(1),
        );
        commit(&mut w.store, &old);
        let frozen = at(1);
        let lost = w.store.expire_messages(frozen, None, 4).unwrap();
        assert_eq!(lost.removed.len(), 1);
        assert_eq!(lost.retained_removed, 1);
        clock(&mut w.store, at(2));
        let later_expiry = MessageExpiry {
            observed: at(2),
            interval: 1,
        };
        let new = expiring(
            admitted(&w, 2, b"expiry/later", b"new", Qos::AtLeastOnce, &[w.b]),
            later_expiry,
        );
        commit(&mut w.store, &new);
        let before = w.store.snapshot().unwrap();
        let retry = w
            .store
            .expire_messages(frozen, None, 4)
            .expect("maintenance_retry_mistook_newer_admission_for_clock_regression");
        assert!(retry.removed.is_empty());
        assert_eq!(retry.retained_removed, 0);
        assert_eq!(
            w.store.snapshot().unwrap(),
            before,
            "maintenance_retry_changed_later_admission"
        );
        assert_eq!(
            w.store.read_work(w.b, None, 8).unwrap().items.as_slice()[0].expiry,
            Some(later_expiry)
        );
        let current = w.store.expire_messages(at(3), None, 4).unwrap();
        assert_eq!(current.removed.len(), 1);
        assert_eq!(current.retained_removed, 1);
        assert_eq!(w.store.snapshot().unwrap().accounts.references.get(), 0);
    }

    pub fn an_instant_is_kept_only_beside_its_anchor<S: DurableStore>(
        make: &dyn Fn(StoreIncarnation, Limits) -> S,
    ) {
        let mut w = World::with_limits(make, limits());
        let command = |w: &World<S>, seq: u64| {
            let value = admitted(w, seq, b"expiry/value", b"v", Qos::AtLeastOnce, &[]);
            expiring(value, lifetime(10))
        };
        let early = command(&w, 1);
        assert_eq!(
            w.store.apply(&early).reply(),
            StoreReply::Outcome(StoreOutcome::RejectedCertain(
                RejectReason::PreconditionFailed
            )),
            "an_instant_was_stored_without_an_anchor"
        );
        clock(&mut w.store, at(0));
        let kept = command(&w, 2);
        commit(&mut w.store, &kept);
    }

    /// Its age is zero: the broker's time can be behind its messages after a
    /// stop whose length nothing tells.
    pub fn a_message_later_than_the_observation_is_fresh<S: DurableStore>(
        make: &dyn Fn(StoreIncarnation, Limits) -> S,
    ) {
        let mut w = World::with_limits(make, limits());
        clock(&mut w.store, at(0));
        let expiry = MessageExpiry {
            observed: at(20),
            interval: 1,
        };
        let c = expiring(
            admitted(&w, 1, b"expiry/future", b"future", Qos::AtLeastOnce, &[]),
            expiry,
        );
        commit(&mut w.store, &c);
        let filter: (&[u8], _, _) = (b"expiry/#", Qos::AtMostOnce, 0);
        subscribed(w.b, &mut w, 2, 1000, &[filter], at(19));
        let work = w.store.read_work(w.b, None, 8).unwrap();
        assert_eq!(work.items.as_slice()[0].expiry, Some(expiry));
    }

    pub fn timed_replay_rejection_reserves_the_full_identity_range<S: DurableStore>(
        make: &dyn Fn(StoreIncarnation, Limits) -> S,
    ) {
        let mut l = limits();
        l.references = Shares::of(1);
        let mut w = World::with_limits(make, l);
        clock(&mut w.store, at(0));
        let old = expiring(
            admitted(&w, 1, b"expiry/value", b"old", Qos::AtLeastOnce, &[]),
            lifetime(100),
        );
        let facts = commit(&mut w.store, &old);
        let sub = subscribe(&w, 2, w.b, &[(b"expiry/#", Qos::AtMostOnce, 0)]);
        let opened = commit(&mut w.store, &sub);
        let replay = pages(&w, 3, w.b, 1000, opened, at(1)).remove(0);
        let before = w.store.snapshot().unwrap();
        assert!(matches!(
            w.store.apply(&replay).reply(),
            StoreReply::Outcome(StoreOutcome::RejectedCertain(
                RejectReason::CapacityExceeded(_)
            ))
        ));
        let after = w.store.snapshot().unwrap();
        assert_eq!(before.routes, after.routes);
        assert_eq!(before.retained, after.retained);
        assert_eq!(before.accounts.references, after.accounts.references);
        let mut collision = expiring(
            admitted(&w, 4, b"expiry/collision", b"new", Qos::AtLeastOnce, &[]),
            lifetime(100),
        );
        let mut raw = Vec::new();
        collision.recipe.get().encode_canonical(&mut raw).unwrap();
        let Recipe::ExpiringPublication(mut value) =
            Recipe::decode_canonical(&raw, 16, 65535).unwrap()
        else {
            panic!()
        };
        let ExpiringAdmission::Qos12(a) = &mut value.admission else {
            panic!()
        };
        let range_end = 1000 + u64::from(PAGE_SIZE) - 1;
        a.admission.publication = publication_id(w.epoch, range_end);
        collision.recipe = FrozenRecipe::freeze(Recipe::ExpiringPublication(value)).unwrap();
        assert_eq!(
            w.store.apply(&collision).reply(),
            StoreReply::Outcome(StoreOutcome::RejectedCertain(
                RejectReason::PreconditionFailed
            )),
            "rejected_timed_replay_range_reused"
        );
        let closure = ReceiptClosure {
            origin: ReceiptOrigin::of(operation_id(w.epoch, 1)),
            through: operation_id(w.epoch, 4).sequence(),
            publication_through: publication_id(w.epoch, range_end - 1).sequence(),
            payload_through: PayloadSeq::new(4),
        };
        assert!(
            matches!(
                w.store
                    .collect_receipts(ReceiptCollection {
                        closure,
                        limit: 128
                    })
                    .unwrap(),
                ReceiptCollectionReply::Refused(_)
            ),
            "timed_replay_full_range_not_guarded_before_receipt_gc"
        );
        assert_eq!(
            w.store.apply(&old).reply(),
            StoreReply::Outcome(StoreOutcome::Committed(facts))
        );
        let closure = ReceiptClosure {
            publication_through: publication_id(w.epoch, range_end).sequence(),
            ..closure
        };
        assert!(matches!(
            w.store
                .collect_receipts(ReceiptCollection {
                    closure,
                    limit: 128
                })
                .unwrap(),
            ReceiptCollectionReply::Applied { .. }
        ));
        assert_eq!(
            w.store.apply(&replay).reply(),
            StoreReply::Outcome(StoreOutcome::RetiredOutcomeUnavailable)
        );
        assert_eq!(
            w.store.apply(&old).reply(),
            StoreReply::Outcome(StoreOutcome::RetiredOutcomeUnavailable)
        );
        assert_eq!(
            w.store.snapshot().unwrap().retained,
            before.retained,
            "retired_timed_receipt_remutated"
        );
    }

    pub fn empty_retained_clear_still_creates_its_live_publication<S: DurableStore>(
        make: &dyn Fn(StoreIncarnation, Limits) -> S,
    ) {
        let mut w = World::with_limits(make, limits());
        clock(&mut w.store, at(0));
        let old = admitted(&w, 1, b"expiry/value", b"old", Qos::AtLeastOnce, &[]);
        commit(&mut w.store, &old);
        let clear = expiring(
            admitted(&w, 2, b"expiry/value", b"", Qos::AtLeastOnce, &[w.b]),
            lifetime(10),
        );
        commit(&mut w.store, &clear);
        let state = w.store.snapshot().unwrap();
        assert!(state.retained.is_empty());
        assert_eq!(state.accounts.references.get(), 1);
        let page = w.store.read_work(w.b, None, 8).unwrap();
        assert_eq!(
            page.items.len(),
            1,
            "empty_retained_clear_lost_live_delivery"
        );
        assert!(page.items.as_slice()[0].payload.is_empty());
        assert_eq!(page.items.as_slice()[0].expiry, Some(lifetime(10)));
        let result = w.store.expire_messages(at(10), None, 4).unwrap();
        assert_eq!(result.removed.len(), 1);
        assert_eq!(w.store.snapshot().unwrap().accounts.references.get(), 0);
    }

    #[cfg(test)]
    pub fn deterministic_maintenance_respects_the_publication_budget() {
        let mut w = World::with_limits(&MemoryStore::create, limits());
        clock(&mut w.store, at(0));
        for n in 1..=5 {
            let c = expiring(
                admitted(
                    &w,
                    n,
                    format!("expiry/{n}").as_bytes(),
                    b"old",
                    Qos::AtLeastOnce,
                    &[w.b],
                ),
                lifetime(1),
            );
            commit(&mut w.store, &c);
        }
        let result = w.store.expire_messages(at(1), None, 4).unwrap();
        assert_eq!(result.removed.len(), 4);
        assert_eq!(result.retained_removed, 4);
        assert!(result.more);
        let last = ExpiryCursor::AfterPublication(publication_id(w.epoch, 4));
        assert_eq!(result.next, Some(last));
        let result = w.store.expire_messages(at(1), result.next, 4).unwrap();
        assert_eq!((result.removed.len(), result.retained_removed), (1, 1));
        assert!(!result.more);
    }

    pub fn all<S: DurableStore>(make: &dyn Fn(StoreIncarnation, Limits) -> S) {
        maintenance_retry_skips_admissions_after_the_frozen_observation(make);
        a_message_later_than_the_observation_is_fresh(make);
        an_instant_is_kept_only_beside_its_anchor(make);
        timed_replay_rejection_reserves_the_full_identity_range(make);
        empty_retained_clear_still_creates_its_live_publication(make);
        expired_retained_values_are_skipped_without_maintenance(make);
        offline_expiry_removes_pending_copies(make);
        frozen_observations_may_precede_latest_checkpoint(make);
        shared_refs_replay_and_source_end(make);
        claimed_copies_stay_and_end_by_their_exact_claim(make);
        a_retained_message_comes_with_its_claim(make);
        zero_replacement_at_capacity_and_qos2_continuation(make);
        a_stop_counts_in_the_age_of_a_message(make);
        thirty_two_timed_replays_keep_original_ttl(make);
    }
}

#[cfg(test)]
mod expiry_tests {
    #[test]
    fn deterministic_message_expiry_contract() {
        super::expiry::all(&super::MemoryStore::create);
    }
    #[test]
    fn deterministic_maintenance_respects_the_publication_budget() {
        super::expiry::deterministic_maintenance_respects_the_publication_budget();
    }
}
