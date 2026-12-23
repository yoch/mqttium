//! A message that more sessions wait for than a page of the expiry sweep
//! visits. A broker does not take one yet, by its limits of sessions and of
//! receivers: the store of this test is given more. The runtime is the real
//! one, on the direct (volatile) store.
use super::settled_wait::START;
use super::*;
use crate::writer::{TEST_CLOCK, TEST_CLOCK_READING};
use mqttiumd_contract::capacity::{ExchangeSlots, ReceiptSlots, References};
use mqttiumd_contract::command::{Command, Costs, FrozenRecipe, PayloadRef, Source};
use mqttiumd_contract::ids::{
    ExchangeGeneration, ExchangeId, PayloadId, PayloadSeq, PublicationId, PublicationSeq,
    RequestId, RequestSeq,
};
use mqttiumd_contract::message_expiry::{ExpiringAdmission, ExpiringPublication};
use mqttiumd_contract::wide::{WideAdmit, WideMessage, WideTarget, WideTargets};
use mqttiumd_store_api::{AdminCommand, AdminDone, MESSAGE_EXPIRY_SWEEP_DELIVERIES};

const RECEIVERS: usize = MESSAGE_EXPIRY_SWEEP_DELIVERIES + 1;

/// Stores a message that waits for `RECEIVERS` sessions, all new, and expires
/// a second later.
fn admit(direct: &mut DirectWriter, boot: &crate::writer::Boot) -> PublicationId {
    let receivers: Vec<WideTarget> = (0..RECEIVERS)
        .map(|n| {
            let client_id = format!("receiver-{n}").into_bytes();
            let created = direct.admin_for_test(AdminCommand::CreateSession { client_id });
            let Ok(AdminDone::SessionCreated { session, revision }) = created else {
                panic!("a session: {created:?}");
            };
            WideTarget {
                session,
                session_revision: revision,
                effective_qos: Qos::AtLeastOnce,
                retain: false,
            }
        })
        .collect();
    let (incarnation, epoch) = (boot.grant.incarnation(), boot.grant.epoch());
    let owner = LogicalOwnerId::new(0);
    let operation = OperationId::new(incarnation, epoch, owner, OperationSeq::new(1));
    let publication = PublicationId::new(incarnation, epoch, owner, PublicationSeq::new(1));
    let producer = receivers[0];
    let payload = SharedBytes::copy_from(b"wide", 4).unwrap();
    let length = PayloadBytes::new(payload.len() as u64);
    let recipe = Recipe::ExpiringPublication(ExpiringPublication {
        admission: ExpiringAdmission::WideQos12(WideAdmit {
            operation,
            request: RequestId::new(incarnation, epoch, owner, RequestSeq::new(1)),
            publication,
            source: Source {
                session: producer.session,
                session_revision: producer.session_revision,
                packet_id: InboundPacketId::new(1).unwrap(),
                exchange: ExchangeId {
                    session: producer.session,
                    generation: ExchangeGeneration::new(1),
                },
            },
            route_revision: Revision::new(0),
            qos: Qos::AtLeastOnce,
            retain: false,
            message: WideMessage {
                topic: SharedBytes::copy_from(b"wide", 4).unwrap(),
                payload: PayloadRef {
                    id: PayloadId::new(incarnation, epoch, owner, PayloadSeq::new(1)),
                    length,
                },
                costs: Costs {
                    payload_bytes: length,
                    references: References::new(RECEIVERS as u64),
                    exchange_slots: ExchangeSlots::new(0),
                    receipt_slots: ReceiptSlots::new(1),
                },
                targets: WideTargets::pack(receivers).unwrap(),
            },
        }),
        expiry: MessageExpiry {
            observed: boot.clock.now().unwrap(),
            interval: 1,
        },
    });
    let command = Command {
        recipe: FrozenRecipe::freeze(recipe).unwrap(),
        payload: Some(payload),
    };
    let admitted = direct.apply_persist_inline(command, operation, &mut Vec::new());
    assert!(
        matches!(admitted, StoreReply::Outcome(StoreOutcome::Committed(_))),
        "{admitted:?}"
    );
    publication
}

/// It expires in two pages, the second for the last copy, and the broker goes
/// on: a page that the store refused would end its run.
#[test]
fn a_message_to_more_sessions_than_a_page_visits_expires_in_two_pages() {
    let directory = Directory::new();
    let events = Events::open(&directory.0.join("events.jsonl")).unwrap();
    let limits = mqttiumd_store_api::Limits {
        max_sessions: RECEIVERS,
        max_targets_per_admission: RECEIVERS,
        ..crate::writer::limits(crate::writer::STORED_BYTES)
    };
    let open = || {
        TEST_CLOCK_READING.with(|c| c.set(Some(START)));
        let opened = DirectWriter::open(
            &mqttiumd_store_api::progress::Progress::default(),
            directory.0.join("store.sqlite"),
            events.clone(),
            Hooks::default(),
            Arc::new(AtomicBool::new(false)),
            None,
            false,
            crate::writer::StorageMode::Volatile {
                snapshot_interval: Some(Duration::from_secs(3_600)),
            },
            limits.into(),
            crate::session_time::ClockStart::DEFAULT,
        );
        TEST_CLOCK_READING.with(|c| c.set(None));
        opened.unwrap()
    };
    // The core takes back what an earlier run stored, and nothing of its own.
    let (mut direct, boot) = open();
    let publication = admit(&mut direct, &boot);
    drop(boot);
    direct
        .finish(&mqttiumd_store_api::progress::Progress::default())
        .unwrap();

    let (mut direct, boot) = open();
    let clock = TEST_CLOCK
        .with(|c| c.borrow_mut().take())
        .expect("fixed clock");
    let receivers = RECEIVERS as u32;
    DIRECT_SESSIONS.with(|sessions| sessions.set(receivers));
    let mut runtime = direct_runtime(&mut direct, boot, events, 128, receivers, Limits::BOUNDED);
    DIRECT_SESSIONS.with(|sessions| sessions.set(128));
    clock.set(SessionClockReading {
        tick: START.tick + 2_000_000_000,
        ..START
    });
    let mut stops = Vec::new();
    let deadline = Instant::now() + PATIENCE;
    while !runtime.writer.skip_empty_message_expiry_sweep()
        || runtime.message_expiry_after.is_some()
    {
        assert!(Instant::now() < deadline, "still there after {stops:?}");
        runtime.turn_at(Instant::now()).unwrap();
        if let Some(after) = runtime.message_expiry_after
            && stops.last() != Some(&after)
        {
            stops.push(after);
        }
    }
    let last_of_the_first_page = DeliveryId {
        publication,
        index: MESSAGE_EXPIRY_SWEEP_DELIVERIES as u32 - 1,
    };
    assert_eq!(
        stops,
        [ExpiryCursor::WithinPublication(last_of_the_first_page)]
    );
}
