use super::*;
use mqttiumd_contract::command::{Recipe, StartupNonce};
use mqttiumd_contract::effects::{OwnedEffect, OwnerAuthority};
use mqttiumd_contract::ids::{
    DeliveryId, OperationSeq, PublicationId, PublicationSeq, RunEpoch, StoreIncarnation,
};
use mqttiumd_contract::outcome::{EpochOpened, EpochOpening, OpeningOutcome, OpeningReply};
use mqttiumd_contract::packet::Qos;
use std::net::{TcpListener, TcpStream};
use std::num::NonZeroUsize;
use std::thread;
use std::time::Instant;

/// Room for all the messages that a test sends.
pub(super) const OUTGOING_BYTES: u64 = 1 << 26;

/// A delivery shard worker built by hand, driven by the test: nothing runs
/// its loop. The ends of its lanes are kept so that none reads as closed.
pub(super) struct Harness {
    pub(super) incarnation: StoreIncarnation,
    pub(super) epoch: RunEpoch,
    pub(super) worker: DeliveryShardWorker,
    pub(super) commands: Signalled<CoordToShard>,
    pub(super) events: std::path::PathBuf,
    pub(super) _lanes: (
        crate::wake::LaneReceiver<Request>,
        crate::wake::LaneSender<Response>,
        crate::wake::LaneReceiver<ControlRequest>,
        crate::wake::LaneSender<ControlResponse>,
    ),
}

/// Whose sessions the tests attach: the access policy lets them read all.
pub(super) fn reader() -> Reader {
    Reader {
        owner: None,
        client_id: SharedBytes::copy_from(b"reader", 6).unwrap(),
    }
}

pub(super) fn harness(name: &str) -> Harness {
    harness_with(name, OUTGOING_BYTES)
}

/// `harness` with `room` bytes for the messages on their way out.
fn harness_with(name: &str, room: u64) -> Harness {
    harness_sized(name, room, 2, Limits::BOUNDED)
}

/// `harness_with` for `max_sessions` sessions, under `limits`.
pub(super) fn harness_sized(name: &str, room: u64, max_sessions: u32, limits: Limits) -> Harness {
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
    let nz = |n| NonZeroU32::new(n).unwrap();
    let mut authority = OwnerAuthority::from_grant(opening.hand_over().unwrap(), nz(2)).unwrap();
    let outbox = authority
        .create_outbox(
            LogicalOwnerId::new(1),
            NonZeroUsize::new(64).unwrap(),
            nz(8),
        )
        .unwrap();
    let owner = Owner::new_delivery_shard(
        OwnerConfig {
            max_sessions: nz(max_sessions),
            max_routes: nz(2),
            max_exchanges: nz(4.max(2 * max_sessions)),
            max_deliveries: nz(4.max(2 * max_sessions)),
            session_qos2_exchanges: nz(2),
            account: AccountId::new(1),
            payload_bytes: PayloadBytes::new(4096),
            outgoing_bytes: room,
            resolution_delay: LogicalDuration::new(10),
            retained_operations: nz(16),
            remembered_connections: nz(2),
            filter_key: FilterKey::new([7; 16]),
        },
        outbox,
        ShardLimits {
            max_targets: 2,
            max_topic_bytes: 32,
            max_payload_bytes: PayloadBytes::new(1024),
        },
        (Arc::new(mqttiumd_contract::access::AllowAll), 0),
        Default::default(),
    )
    .unwrap();

    let wake = Wake::new();
    let (store_tx, requests) = crate::wake::signalled(8, &wake);
    let (reply, receiver) = crate::wake::bounded(8);
    let (control_sender, control) = crate::wake::signalled(8, &wake);
    let (control_reply, control_receiver) = crate::wake::bounded(8);
    let store = ShardStoreHandle {
        sender: store_tx,
        receiver,
        control_sender,
        control_receiver,
        wake: wake.clone(),
        has_expiring: Arc::default(),
    };
    let (commands, coord_rx) = crate::wake::signalled(8, &wake);
    let path = std::env::temp_dir().join(format!(
        "mqttiumd-shard-{name}-{}.jsonl",
        std::process::id()
    ));
    let events = Events::open(&path).unwrap();
    let worker = DeliveryShardWorker::new(
        owner,
        store,
        coord_rx,
        ShardInbox::new(wake.clone(), 8, 8),
        Arc::new(Notices::new(wake)),
        SyncArc::new(CurrentAccess::new(
            Arc::new(mqttiumd_contract::access::AllowAll),
            0,
        )),
        events,
        crate::session_time::testing::system(),
        limits,
        Arc::default(),
        SyncArc::new(SyncAtomicBool::new(false)),
    );
    Harness {
        incarnation,
        epoch,
        worker,
        commands,
        events: path,
        _lanes: (requests, reply, control, control_reply),
    }
}

#[test]
fn submitted_ack_precedes_detach_even_when_the_writer_withholds_credit() {
    let Harness {
        incarnation,
        epoch,
        mut worker,
        commands,
        events,
        _lanes: (requests, _reply, _control, _control_reply),
    } = harness("ack-fence");
    std::fs::remove_file(&events).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let socket = net::spawn(listener.accept().unwrap().0).unwrap();

    let session = SessionId::new(1);
    let generation = ConnectionGeneration::new(10);
    let key = ConnectionKey {
        session,
        generation,
    };
    let attach = |session, generation| CoordToShard::Attach {
        session,
        reader: reader(),
        revision: Revision::new(1),
        generation,
        receive_maximum: 2,
        maximum_packet_size: 1024,
        version: Version::V5,
        bridge: false,
        outgoing: socket.outgoing_handle(),
        lease: InlineClaimLease::new(),
        dirty_seq: 1,
        awaits_qos0: false,
    };
    commands.send(attach(session, generation)).unwrap();
    worker.drain_coord_messages().unwrap();
    let source = LogicalOwnerId::new(0);
    let pi = OutboundPacketId::new(1).unwrap();
    let claim = DelegatedClaim {
        delivery: DeliveryId {
            publication: PublicationId::new(incarnation, epoch, source, PublicationSeq::new(1)),
            index: 0,
        },
        target: session,
        target_revision: Revision::new(1),
        qos: Qos::AtLeastOnce,
        retain: false,
        claim_operation: OperationId::new(incarnation, epoch, source, OperationSeq::new(1)),
        packet_id: pi,
        generation,
    };
    let bytes = |s| SharedBytes::copy_from(s, 1024).unwrap();
    worker.waiting.push(Waits::Claim(PendingInlineItem {
        claim,
        topic: bytes(b"t"),
        payload: bytes(b"p"),
        expiry: None,
        properties: None,
    }));
    worker.drain_waiting().unwrap();
    let target = worker
        .owner
        .puback_target(key, pi)
        .expect("the exact delivery was emitted");
    let turn = TurnGrant {
        work_limit: WorkUnits::new(1024),
    };
    assert!(matches!(
        worker.owner.step(
            Input::ObservedPuback {
                connection: key,
                packet_id: pi,
                reason: 0,
                target: Some(target)
            },
            turn
        ),
        StepOutcome::Applied { .. }
    ));
    // The worker forgets the binding with the acknowledgement it steps.
    worker.outgoing_bindings.remove(&(key, pi));
    let is_finish = |effect: &OwnedEffect| matches!(effect.effect(), Effect::Persist {command} if matches!(command.recipe.get(), Recipe::FinishDelivery(f) if f.delivery == claim.delivery));
    assert!(worker.owner.outbox().pending().any(is_finish));

    worker.limits.in_flight = 0;
    let completed = Arc::<AtomicBool>::default();
    commands
        .send(CoordToShard::Detach {
            connection: key,
            dirty_seq: 2,
            completed: Arc::clone(&completed),
        })
        .unwrap();
    let other = SessionId::new(2);
    let other_generation = ConnectionGeneration::new(11);
    commands.send(attach(other, other_generation)).unwrap();
    worker.drain_coord_messages().unwrap();
    assert_eq!(worker.owner.connection_of(other), Some(other_generation));
    assert_eq!(
        worker.owner.connection_of(session),
        Some(generation),
        "detached while FinishDelivery was still blocked at the writer"
    );
    assert!(!completed.load(Ordering::Acquire));
    worker.limits.in_flight = 8;
    worker.dispatch().unwrap();
    let Ok(Request::Effect(effect)) = requests.try_recv() else {
        panic!("FinishDelivery was not submitted");
    };
    assert!(is_finish(&effect));
    worker.drain_coord_messages().unwrap();
    assert!(worker.owner.connection_of(session).is_some());
    assert!(!completed.load(Ordering::Acquire));
    let Effect::Persist { command } = effect.effect() else {
        unreachable!()
    };
    let operation = command.recipe.operation();
    assert!(matches!(
        worker.owner.step(
            Input::StoreResult {
                effect: effect.id(),
                operation,
                reply: StoreReply::Outcome(StoreOutcome::Committed(
                    CommitFacts::DeliveryFinished {
                        delivery: claim.delivery,
                        target: session,
                        packet_id: pi,
                        claim: claim.claim_operation,
                    }
                )),
            },
            turn
        ),
        StepOutcome::Applied { .. }
    ));
    // The worker notes the session of each answer it steps.
    worker.note_detach_of(Some(session));
    worker.drain_coord_messages().unwrap();
    assert_eq!(worker.owner.connection_of(session), None);
    assert!(completed.load(Ordering::Acquire));
    socket.close();
}

/// The core counts `RECEIVER_BYTES` for a receiver of a QoS 0 message. Its
/// own records take half of them at most (tested there): the record in the
/// queue of the connection fits in the other half.
#[test]
fn a_write_fits_in_what_a_receiver_counts() {
    let write = size_of::<crate::net::Write>() as u64;
    assert!(
        write <= mqttiumd_core::owner::RECEIVER_BYTES / 2,
        "{write} bytes"
    );
}

/// What the coordinator delegates to a shard whose core cannot take it yet
/// waits in its line. That line and the queue of the core have one
/// bound in bytes: beyond it the oldest of the line are shed, and the drops are
/// journaled.
#[test]
fn delegated_qos0_waiting_for_the_core_is_bounded() {
    const LENGTH: usize = 1 << 20;
    const SENT: u64 = 80;
    const QUEUED: usize = 30;
    let Harness {
        mut worker,
        commands,
        events,
        _lanes,
        ..
    } = harness_sized("qos0-intake", OUTGOING_BYTES, 32, Limits::BOUNDED);
    let source = ConnectionKey {
        session: SessionId::new(9),
        generation: ConnectionGeneration::new(90),
    };
    let payload = SharedBytes::copy_from(&vec![b'p'; LENGTH], LENGTH).unwrap();
    for ingress_order in 1..=SENT {
        commands
            .send(CoordToShard::Qos0Deliver(DelegatedQos0Batch {
                message: mqttiumd_core::owner::LiveMessage {
                    access_revision: 0,
                    origin: LiveOrigin::Volatile {
                        publication: mqttiumd_contract::pubsub::VolatilePublicationId {
                            source,
                            ingress_order,
                        },
                    },
                    topic: SharedBytes::copy_from(b"t", 8).unwrap(),
                    payload: payload.clone(),
                    expiry: None,
                    properties: None,
                },
                targets: vec![DelegatedQos0Target {
                    target: SessionId::new(100),
                    connection: None,
                    retain: false,
                }],
            }))
            .unwrap();
        worker.drain_coord_messages().unwrap();
        if ingress_order == QUEUED as u64 {
            worker.drain_waiting().unwrap();
            assert!(worker.waiting.is_empty());
        }
    }
    let waiting = QUEUED + worker.waiting.messages;
    assert!(
        waiting * LENGTH <= 64 << 20 && waiting >= 60,
        "{waiting} messages of {LENGTH} bytes wait"
    );
    let journal = std::fs::read_to_string(&events).unwrap();
    let drops = journal
        .lines()
        .filter(|line| line.contains("\"qos0_dropped\"") && line.contains("capacity_exceeded"))
        .count();
    assert_eq!(drops as u64, SENT - waiting as u64);
    let newest = worker.waiting.line.back().map(|waits| match waits {
        Waits::Message(batch) => batch.message.origin,
        Waits::Claim(_) => panic!("a claim"),
    });
    assert!(
        matches!(newest, Some(LiveOrigin::Volatile { publication }) if publication.ingress_order == SENT),
        "{newest:?}"
    );
    std::fs::remove_file(&events).unwrap();
}

/// The claims and the messages at QoS 0 wait in one line. A pass that stops in it,
/// at the end of its budget or for want of room, leaves what follows for the next.
#[test]
fn what_waits_in_a_shard_leaves_in_the_order_it_came() {
    for zero_first in [true, false] {
        let Harness {
            incarnation,
            epoch,
            mut worker,
            commands,
            events,
            _lanes,
        } = harness_sized(
            if zero_first { "line-0-1" } else { "line-1-0" },
            OUTGOING_BYTES,
            4096,
            Limits::BOUNDED,
        );
        std::fs::remove_file(&events).unwrap();
        let session = SessionId::new(1);
        let (mut client, socket) = connected(&worker, session);
        let generation = ConnectionGeneration::new(11);
        let connection = ConnectionKey {
            session,
            generation,
        };
        commands
            .send(CoordToShard::Attach {
                session,
                reader: reader(),
                revision: Revision::new(1),
                generation,
                receive_maximum: 2,
                maximum_packet_size: 1024,
                version: Version::V5,
                bridge: false,
                outgoing: socket.outgoing_handle(),
                lease: InlineClaimLease::new(),
                dirty_seq: 1,
                awaits_qos0: false,
            })
            .unwrap();
        worker.pass().unwrap();

        let bytes = |s| SharedBytes::copy_from(s, 1024).unwrap();
        let zero = |ingress_order, payload, targets| {
            let source = ConnectionKey {
                session: SessionId::new(9),
                generation: ConnectionGeneration::new(90),
            };
            CoordToShard::Qos0Deliver(DelegatedQos0Batch {
                message: mqttiumd_core::owner::LiveMessage {
                    access_revision: 0,
                    origin: LiveOrigin::Volatile {
                        publication: mqttiumd_contract::pubsub::VolatilePublicationId {
                            source,
                            ingress_order,
                        },
                    },
                    topic: bytes(b"t"),
                    payload: bytes(payload),
                    expiry: None,
                    properties: None,
                },
                targets,
            })
        };
        let to = |target, connection| DelegatedQos0Target {
            target,
            connection,
            retain: false,
        };
        let source = LogicalOwnerId::new(0);
        let one = |payload| CoordToShard::InlineCommitted {
            topic: bytes(b"t"),
            payload: bytes(payload),
            expiry: None,
            properties: None,
            claims: vec![DelegatedClaim {
                delivery: DeliveryId {
                    publication: PublicationId::new(
                        incarnation,
                        epoch,
                        source,
                        PublicationSeq::new(1),
                    ),
                    index: 0,
                },
                target: session,
                target_revision: Revision::new(1),
                qos: Qos::AtLeastOnce,
                retain: false,
                claim_operation: OperationId::new(incarnation, epoch, source, OperationSeq::new(1)),
                packet_id: OutboundPacketId::new(1).unwrap(),
                generation,
            }],
        };
        if zero_first {
            // More than one pass takes, and more than it sends.
            let absent = vec![to(SessionId::new(100), None); 4096];
            commands.send(zero(1, b"0", absent)).unwrap();
            commands
                .send(zero(2, b"1", vec![to(session, Some(connection))]))
                .unwrap();
            commands.send(one(b"2")).unwrap();
        } else {
            worker.force_inline_need_capacity = true;
            commands.send(one(b"1")).unwrap();
            commands
                .send(zero(1, b"2", vec![to(session, Some(connection))]))
                .unwrap();
            // Another client does not wait for the room of this one.
            commands
                .send(zero(2, b"0", vec![to(SessionId::new(100), None)]))
                .unwrap();
            for _ in 0..3 {
                worker.pass().unwrap();
            }
            assert_eq!(worker.waiting.line.len(), 2);
            worker.force_inline_need_capacity = false;
        }
        for _ in 0..64 {
            worker.pass().unwrap();
        }
        let had = frames_read(&mut client, Duration::from_millis(500));
        let had: Vec<_> = (had.iter())
            .map(|(kind, body)| (*kind, *body.last().unwrap()))
            .collect();
        let expected = if zero_first {
            [(0x30, b'1'), (0x32, b'2')]
        } else {
            [(0x32, b'1'), (0x30, b'2')]
        };
        assert_eq!(had, expected, "QoS 0 first: {zero_first}");
        socket.close();
    }
}

/// The count of claims in flight on a lease never wraps: releasing an
/// identifier the lease does not count, above its bitmap or already
/// released, leaves it as it is.
#[test]
fn a_lease_never_counts_fewer_than_no_claim_in_flight() {
    let lease = InlineClaimLease::new();
    lease.release_pi(OutboundPacketId::new(600).unwrap());
    lease.release_pi(OutboundPacketId::new(3).unwrap());
    assert_eq!(lease.in_flight.load(SyncOrdering::Acquire), 0);
}

/// A lease grants as many claims as the window has places, and as many again for
/// what may wait claimed.
#[test]
fn a_lease_grants_half_of_its_claims_to_what_leaves_at_once() {
    let lease = InlineClaimLease::new();
    let seq = lease.mark_dirty();
    lease.publish_eligible(
        ConnectionGeneration::new(10),
        4,
        1,
        [1, 0, 0, 0, 0, 0, 0, 0],
        seq,
    );
    let granted = [true, true, false, false, false].map(|at_once| lease.try_reserve(at_once));
    let granted = granted.map(|place| place.map(|(_, id)| id.get()));
    assert_eq!(granted, [Some(2), None, Some(3), Some(4), None]);
}

/// Releasing a counted identifier above the 512-bit bitmap (`id > 512`) lowers
/// `in_flight` by one without disturbing any live in-bitmap claim bit, letting
/// the freed slot be reused only for a distinct unused identifier.
#[test]
fn release_above_bitmap_preserves_other_live_claim_when_counted() {
    let lease = InlineClaimLease::new();
    let seq = lease.mark_dirty();
    let generation = ConnectionGeneration::new(10);
    let mut used = [0u64; 8];
    used[0] = 1u64; // PI 1 live inside the bitmap; PI 600 live above it.
    lease.publish_eligible(generation, 2, 2, used, seq);
    assert_eq!(lease.try_reserve(false), None, "at preclaim_cap=2");

    lease.release_pi(OutboundPacketId::new(600).unwrap());
    assert_eq!(lease.in_flight.load(SyncOrdering::Acquire), 1);
    assert_eq!(
        lease.used_pi[0].load(SyncOrdering::Acquire),
        1u64,
        "live PI 1 bit must stay reserved"
    );

    let reserved = lease
        .try_reserve(false)
        .expect("releasing counted PI 600 frees one cap slot");
    assert_eq!(
        reserved,
        (generation, OutboundPacketId::new(2).unwrap()),
        "next claim must take PI 2, never colliding with live PI 1"
    );
    assert_eq!(lease.in_flight.load(SyncOrdering::Acquire), 2);
    assert_eq!(lease.used_pi[0].load(SyncOrdering::Acquire), 0b11);
}

/// An inline claim the coordinator committed reaches the shard before the
/// barrier that lets the shard publish the session's lease again. While it
/// waits in the line it is not a row of the core yet: the lease the
/// shard publishes must still count its identifier, or the coordinator can
/// reserve that identifier a second time.
#[test]
fn a_published_lease_keeps_the_identifier_of_a_waiting_committed_claim() {
    let Harness {
        incarnation,
        epoch,
        mut worker,
        commands,
        events,
        _lanes: (requests, reply, _control, _control_reply),
    } = harness("lease-publication");
    std::fs::remove_file(&events).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let socket = net::spawn(listener.accept().unwrap().0).unwrap();
    let session = SessionId::new(1);
    let generation = ConnectionGeneration::new(10);
    // As `ShardPool::attach_session` does: the lease is dirty until the
    // shard has scanned past this mark.
    let lease = InlineClaimLease::new();
    let dirty_seq = lease.mark_dirty();
    commands
        .send(CoordToShard::Attach {
            session,
            reader: reader(),
            revision: Revision::new(1),
            generation,
            receive_maximum: 8,
            maximum_packet_size: 1024,
            version: Version::V5,
            bridge: false,
            outgoing: socket.outgoing_handle(),
            lease: SyncArc::clone(&lease),
            dirty_seq,
            awaits_qos0: false,
        })
        .unwrap();
    worker.drain_coord_messages().unwrap();
    worker.drain_inputs().unwrap();
    worker.dispatch().unwrap();
    let Ok(Request::Effect(load)) = requests.try_recv() else {
        panic!("the attach read no work");
    };
    assert!(matches!(load.effect(), Effect::LoadWork { .. }));

    // The coordinator's committed inline claim, with identifier 1, is
    // waiting for the shard's core.
    let source = LogicalOwnerId::new(0);
    let pi = OutboundPacketId::new(1).unwrap();
    let bytes = |s| SharedBytes::copy_from(s, 1024).unwrap();
    worker.waiting.push(Waits::Claim(PendingInlineItem {
        claim: DelegatedClaim {
            delivery: DeliveryId {
                publication: PublicationId::new(incarnation, epoch, source, PublicationSeq::new(1)),
                index: 0,
            },
            target: session,
            target_revision: Revision::new(1),
            qos: Qos::AtLeastOnce,
            retain: false,
            claim_operation: OperationId::new(incarnation, epoch, source, OperationSeq::new(1)),
            packet_id: pi,
            generation,
        },
        topic: bytes(b"t"),
        payload: bytes(b"p"),
        expiry: None,
        properties: None,
    }));

    // The scan ends: the session is caught up and its lease may be published.
    reply
        .send(Response::Work {
            effect: load.id(),
            session,
            result: Ok(mqttiumd_store_api::WorkPage {
                items: BoundedVec::with_capacity(0).unwrap(),
                next: None,
                left_out: 0,
                frontier: None,
                read_rev: Revision::new(99),
            }),
        })
        .unwrap();
    worker.drain_store_replies().unwrap();
    worker.drain_inputs().unwrap();
    let reserved = lease.try_reserve(false).map(|(_, id)| id);
    assert_ne!(
        reserved,
        Some(pi),
        "the lease gave away the identifier of a committed claim"
    );
    if let Some(id) = reserved {
        lease.release_pi(id);
    }

    // Once the claim is a row, the lease is published with its identifier.
    worker.drain_waiting().unwrap();
    let reserved = lease.try_reserve(false).map(|(_, id)| id);
    assert!(reserved.is_some(), "the lease was not published");
    assert_ne!(reserved, Some(pi));
    socket.close();
}

/// While the coordinator holds an identifier it reserved in the lease for an
/// inline claim whose admission is pending, a dirty event (`dirty_seq` 0:
/// the barrier waits for the pending claim) does not make the shard read
/// the session: what it claimed then could take that identifier and
/// collide, in the shard, with the coordinator's claim once it commits. The
/// shard reads at the barrier, after the committed claim, and what it
/// claims then takes another identifier.
#[test]
fn a_shard_claim_takes_no_identifier_the_coordinator_reserved() {
    let Harness {
        incarnation,
        epoch,
        mut worker,
        commands,
        events,
        _lanes: (requests, reply, _control, _control_reply),
    } = harness("shard-claim-identifier");
    std::fs::remove_file(&events).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let socket = net::spawn(listener.accept().unwrap().0).unwrap();
    let session = SessionId::new(1);
    let generation = ConnectionGeneration::new(10);
    let lease = InlineClaimLease::new();
    let dirty_seq = lease.mark_dirty();
    commands
        .send(CoordToShard::Attach {
            session,
            reader: reader(),
            revision: Revision::new(1),
            generation,
            receive_maximum: 8,
            maximum_packet_size: 1024,
            version: Version::V5,
            bridge: false,
            outgoing: socket.outgoing_handle(),
            lease: SyncArc::clone(&lease),
            dirty_seq,
            awaits_qos0: false,
        })
        .unwrap();
    // A pass of the shard's loop over its lane, up to the read it makes.
    let pass = |worker: &mut DeliveryShardWorker| {
        worker.drain_coord_messages().unwrap();
        worker.drain_waiting().unwrap();
        worker.drain_inputs().unwrap();
        worker.dispatch().unwrap();
    };
    let answer = |worker: &mut DeliveryShardWorker,
                  items: Vec<mqttiumd_contract::pubsub::WorkItem>| {
        pass(worker);
        let Some(load) = requests.try_iter().find_map(|request| match request {
            Request::Effect(effect) if matches!(effect.effect(), Effect::LoadWork { .. }) => {
                Some(effect)
            }
            _ => None,
        }) else {
            panic!("no work was read");
        };
        assert!(matches!(load.effect(), Effect::LoadWork { .. }));
        let count = items.len();
        let mut page = BoundedVec::with_capacity(count.max(1)).unwrap();
        for item in items {
            assert!(page.try_push(item).is_ok());
        }
        reply
            .send(Response::Work {
                effect: load.id(),
                session,
                result: Ok(mqttiumd_store_api::WorkPage {
                    items: page,
                    next: None,
                    left_out: 0,
                    frontier: None,
                    read_rev: Revision::new(99),
                }),
            })
            .unwrap();
        worker.drain_store_replies().unwrap();
        worker.drain_inputs().unwrap();
        worker.dispatch().unwrap();
        requests.try_iter().find_map(|request| match request {
            Request::Effect(effect) => match effect.effect() {
                Effect::Persist { command } => match command.recipe.get() {
                    Recipe::ClaimDelivery(claim) => Some(claim.packet_id),
                    _ => None,
                },
                _ => None,
            },
            _ => None,
        })
    };
    assert_eq!(answer(&mut worker, Vec::new()), None);

    // The coordinator reserves an identifier for an inline claim; its
    // admission is pending when a dirty event marks the lease. The shard
    // does not read the session.
    let (claim_generation, reserved) = lease.try_reserve(false).expect("the lease was published");
    let barrier = lease.mark_dirty();
    commands
        .send(CoordToShard::NotifyDirty {
            session,
            dirty_seq: 0,
            clear_known_through: false,
        })
        .unwrap();
    pass(&mut worker);
    assert!(
        !requests
            .try_iter()
            .any(|request| matches!(request, Request::Effect(effect) if matches!(effect.effect(), Effect::LoadWork { .. }))),
        "the shard read a session the coordinator may still owe a claim"
    );

    // The claim commits: the coordinator sends it, then the barrier.
    let bytes = |s| SharedBytes::copy_from(s, 1024).unwrap();
    let source = LogicalOwnerId::new(0);
    commands
        .send(CoordToShard::InlineCommitted {
            topic: bytes(b"t"),
            payload: bytes(b"c"),
            expiry: None,
            properties: None,
            claims: vec![DelegatedClaim {
                delivery: DeliveryId {
                    publication: PublicationId::new(
                        incarnation,
                        epoch,
                        source,
                        PublicationSeq::new(4),
                    ),
                    index: 0,
                },
                target: session,
                target_revision: Revision::new(1),
                qos: Qos::AtLeastOnce,
                retain: false,
                claim_operation: OperationId::new(incarnation, epoch, source, OperationSeq::new(4)),
                packet_id: reserved,
                generation: claim_generation,
            }],
        })
        .unwrap();
    commands
        .send(CoordToShard::DirtyBarrier {
            session,
            dirty_seq: barrier,
        })
        .unwrap();
    let unclaimed = mqttiumd_contract::pubsub::WorkItem {
        delivery: DeliveryId {
            publication: PublicationId::new(
                incarnation,
                epoch,
                LogicalOwnerId::new(0),
                PublicationSeq::new(5),
            ),
            index: 0,
        },
        target: session,
        target_revision: Revision::new(1),
        qos: Qos::AtLeastOnce,
        cause: DeliveryCause::LiveExact,
        retain: false,
        expiry: None,
        properties: None,
        topic: bytes(b"t"),
        payload: bytes(b"p"),
        claim: None,
        order_rev: mqttiumd_contract::pubsub::NO_ORDER_REV,
    };
    let claimed = answer(&mut worker, vec![unclaimed]).expect("the shard claimed nothing");
    assert_ne!(
        claimed, reserved,
        "the shard took an identifier the coordinator reserved"
    );
    socket.close();
}

/// A barrier comes after every claim the coordinator committed for the
/// session, and the claims that wait in the line when the shard
/// reads the barrier are applied before the session is read. Read earlier,
/// the session's store would hold a claim's committed row the shard does
/// not hold yet: it would deliver that row, and the claim again once
/// applied.
#[test]
fn a_session_is_read_only_after_the_claims_that_came_before_its_barrier() {
    let Harness {
        incarnation,
        epoch,
        mut worker,
        commands,
        events,
        _lanes: (requests, reply, _control, _control_reply),
    } = harness("read-after-claims");
    std::fs::remove_file(&events).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let socket = net::spawn(listener.accept().unwrap().0).unwrap();
    let session = SessionId::new(1);
    let generation = ConnectionGeneration::new(10);
    let lease = InlineClaimLease::new();
    let dirty_seq = lease.mark_dirty();
    commands
        .send(CoordToShard::Attach {
            session,
            reader: reader(),
            revision: Revision::new(1),
            generation,
            receive_maximum: 8,
            maximum_packet_size: 1024,
            version: Version::V5,
            bridge: false,
            outgoing: socket.outgoing_handle(),
            lease: SyncArc::clone(&lease),
            dirty_seq,
            awaits_qos0: false,
        })
        .unwrap();
    let reads = |requests: &crate::wake::LaneReceiver<Request>| {
        requests
            .try_iter()
            .filter_map(|request| match request {
                Request::Effect(effect) if matches!(effect.effect(), Effect::LoadWork { .. }) => {
                    Some(effect.id())
                }
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    worker.drain_coord_messages().unwrap();
    worker.drain_inputs().unwrap();
    worker.dispatch().unwrap();
    let [load] = reads(&requests)[..] else {
        panic!("the attach read no work");
    };
    reply
        .send(Response::Work {
            effect: load,
            session,
            result: Ok(mqttiumd_store_api::WorkPage {
                items: BoundedVec::with_capacity(0).unwrap(),
                next: None,
                left_out: 0,
                frontier: None,
                read_rev: Revision::new(99),
            }),
        })
        .unwrap();
    worker.drain_store_replies().unwrap();
    worker.drain_inputs().unwrap();
    let (claim_generation, reserved) = lease.try_reserve(false).expect("the lease was published");

    // The claim commits and the coordinator sends it, then the barrier of a
    // mark made while it was pending. The shard reads both and has not
    // applied the claim yet.
    let barrier = lease.mark_dirty();
    let bytes = |s| SharedBytes::copy_from(s, 1024).unwrap();
    let source = LogicalOwnerId::new(0);
    commands
        .send(CoordToShard::InlineCommitted {
            topic: bytes(b"t"),
            payload: bytes(b"c"),
            expiry: None,
            properties: None,
            claims: vec![DelegatedClaim {
                delivery: DeliveryId {
                    publication: PublicationId::new(
                        incarnation,
                        epoch,
                        source,
                        PublicationSeq::new(4),
                    ),
                    index: 0,
                },
                target: session,
                target_revision: Revision::new(1),
                qos: Qos::AtLeastOnce,
                retain: false,
                claim_operation: OperationId::new(incarnation, epoch, source, OperationSeq::new(4)),
                packet_id: reserved,
                generation: claim_generation,
            }],
        })
        .unwrap();
    commands
        .send(CoordToShard::DirtyBarrier {
            session,
            dirty_seq: barrier,
        })
        .unwrap();
    worker.drain_coord_messages().unwrap();
    worker.drain_inputs().unwrap();
    worker.dispatch().unwrap();
    assert!(
        reads(&requests).is_empty(),
        "the session was read before a claim that came before its barrier"
    );

    // Once the claim is applied, the session is read.
    worker.drain_waiting().unwrap();
    worker.drain_inputs().unwrap();
    worker.dispatch().unwrap();
    assert_eq!(
        reads(&requests).len(),
        1,
        "the session was not read after its claims"
    );
    socket.close();
}

/// A session the shard does not read now does not keep the shard busy: the
/// read it waits for is not taken for ready work, so no pass of the shard
/// queues its work again only to find nothing to do.
#[test]
fn a_fenced_session_does_not_keep_its_shard_busy() {
    let Harness {
        incarnation: _,
        epoch: _,
        mut worker,
        commands,
        events,
        _lanes: (requests, reply, _control, _control_reply),
    } = harness("fenced-idle");
    std::fs::remove_file(&events).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let socket = net::spawn(listener.accept().unwrap().0).unwrap();
    let session = SessionId::new(1);
    let generation = ConnectionGeneration::new(10);
    let lease = InlineClaimLease::new();
    let dirty_seq = lease.mark_dirty();
    commands
        .send(CoordToShard::Attach {
            session,
            reader: reader(),
            revision: Revision::new(1),
            generation,
            receive_maximum: 8,
            maximum_packet_size: 1024,
            version: Version::V5,
            bridge: false,
            outgoing: socket.outgoing_handle(),
            lease: SyncArc::clone(&lease),
            dirty_seq,
            awaits_qos0: false,
        })
        .unwrap();
    worker.drain_coord_messages().unwrap();
    worker.drain_inputs().unwrap();
    worker.dispatch().unwrap();
    let Some(load) = requests.try_iter().find_map(|request| match request {
        Request::Effect(effect) if matches!(effect.effect(), Effect::LoadWork { .. }) => {
            Some(effect.id())
        }
        _ => None,
    }) else {
        panic!("the attach read no work");
    };
    reply
        .send(Response::Work {
            effect: load,
            session,
            result: Ok(mqttiumd_store_api::WorkPage {
                items: BoundedVec::with_capacity(0).unwrap(),
                next: None,
                left_out: 0,
                frontier: None,
                read_rev: Revision::new(99),
            }),
        })
        .unwrap();
    worker.drain_store_replies().unwrap();
    worker.drain_inputs().unwrap();
    assert!(
        lease.try_reserve(false).is_some(),
        "the lease was not published"
    );

    // A dirty message while the claim is pending: the session waits for its
    // barrier, and nothing of it is ready work meanwhile.
    let _ = lease.mark_dirty();
    commands
        .send(CoordToShard::NotifyDirty {
            session,
            dirty_seq: 0,
            clear_known_through: true,
        })
        .unwrap();
    worker.drain_coord_messages().unwrap();
    worker.drain_waiting().unwrap();
    worker.drain_inputs().unwrap();
    worker.dispatch().unwrap();
    assert!(
        !worker.owner.has_ready_work(session),
        "a fenced session was taken for ready work"
    );
    assert!(
        !worker
            .inputs
            .iter()
            .any(|input| matches!(input, Input::WorkAvailable { session: s } if *s == session)),
        "the shard queued the work of a fenced session again"
    );
    socket.close();
}

/// The shard's sink binds a PUBREL's identifier as the coordinator's does:
/// an identifier already bound is a fault, not a binding silently
/// replaced, and the table of bindings is bounded.
#[test]
fn a_pubrel_binding_is_checked_and_bounded_as_the_coordinator_does() {
    let Harness {
        incarnation,
        epoch,
        mut worker,
        commands,
        events,
        _lanes: (_requests, _reply, _control, _control_reply),
    } = harness("pubrel-binding");
    std::fs::remove_file(&events).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let socket = net::spawn(listener.accept().unwrap().0).unwrap();
    let session = SessionId::new(1);
    let generation = ConnectionGeneration::new(10);
    let lease = InlineClaimLease::new();
    let dirty_seq = lease.mark_dirty();
    commands
        .send(CoordToShard::Attach {
            session,
            reader: reader(),
            revision: Revision::new(1),
            generation,
            receive_maximum: 8,
            maximum_packet_size: 1024,
            version: Version::V5,
            bridge: false,
            outgoing: socket.outgoing_handle(),
            lease,
            dirty_seq,
            awaits_qos0: false,
        })
        .unwrap();
    worker.drain_coord_messages().unwrap();
    let connection = ConnectionKey {
        session,
        generation,
    };
    let source = LogicalOwnerId::new(1);
    let delivery = DeliveryId {
        publication: PublicationId::new(incarnation, epoch, source, PublicationSeq::new(1)),
        index: 0,
    };
    let claim = OperationId::new(incarnation, epoch, source, OperationSeq::new(1));
    let bound = OutboundPacketId::new(3).unwrap();
    worker.outgoing_bindings.insert(
        (connection, bound),
        PubackTarget {
            delivery,
            claim,
            frame: EffectId {
                epoch,
                owner: source,
                sequence: mqttiumd_contract::ids::EffectSeq::new(1),
            },
        },
    );
    let pubrel = |sequence, packet_id| {
        OwnedEffect::new(
            EffectId {
                epoch,
                owner: source,
                sequence: mqttiumd_contract::ids::EffectSeq::new(sequence),
            },
            Effect::EmitFrame {
                connection,
                frame: OutboundFrame::Pubrel { packet_id },
                publish_order: None,
                pubrel: Some((delivery, claim)),
            },
        )
    };
    let submit = |worker: &mut DeliveryShardWorker, effect| {
        let mut close_notices = Vec::new();
        let mut sink = ShardSink {
            store: &mut worker.store,
            sessions: &mut worker.sessions,
            outgoing_bindings: &mut worker.outgoing_bindings,
            frames: &mut worker.frames,
            live_freed: &mut worker.live_freed,
            inflight: &mut worker.inflight,
            work_reads: &mut worker.work_reads,
            planned_reads: &mut worker.planned_reads,
            timers: &mut worker.timers,
            inputs: &mut worker.inputs,
            terminal_inputs: &mut worker.terminal_inputs,
            terminal_by_conn: &mut worker.terminal_by_conn,
            events: &worker.events,
            limits: &worker.limits,
            close_notices: &mut close_notices,
            error: None,
        };
        let result = sink.try_submit(effect);
        (result, sink.error.map(|failure| failure.code))
    };

    // The table is full: a PUBREL of another identifier waits.
    worker.limits.outgoing_bindings = 1;
    let (result, error) = submit(&mut worker, pubrel(2, OutboundPacketId::new(4).unwrap()));
    assert!(
        matches!(
            result,
            SubmitResult::NotSubmitted {
                reason: SubmitBlock::InFlightLimit,
                ..
            }
        ),
        "a PUBREL was bound beyond the table's bound"
    );
    assert_eq!(error, None);

    // An identifier already bound is a fault.
    worker.limits.outgoing_bindings = 8;
    let (result, error) = submit(&mut worker, pubrel(3, bound));
    assert!(
        matches!(result, SubmitResult::NotSubmitted { .. }),
        "a bound identifier was rebound"
    );
    assert_eq!(error, Some("shard_pubrel_binding_conflict"));
    socket.close();
}

/// A PUBREL of a generation that is no longer usable fails as a frame of
/// that generation, before the binding gate, as the coordinator's sink
/// does: a deliberately full table of the shard does not hand it back to
/// wait for a binding it will never take.
#[test]
fn a_stale_pubrel_fails_before_the_shards_full_binding_table() {
    let Harness {
        incarnation,
        epoch,
        mut worker,
        commands,
        events,
        _lanes: (_requests, _reply, _control, _control_reply),
    } = harness("stale-pubrel-binding");
    std::fs::remove_file(&events).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let socket = net::spawn(listener.accept().unwrap().0).unwrap();
    let session = SessionId::new(1);
    let generation = ConnectionGeneration::new(10);
    let lease = InlineClaimLease::new();
    let dirty_seq = lease.mark_dirty();
    commands
        .send(CoordToShard::Attach {
            session,
            reader: reader(),
            revision: Revision::new(1),
            generation,
            receive_maximum: 8,
            maximum_packet_size: 1024,
            version: Version::V5,
            bridge: false,
            outgoing: socket.outgoing_handle(),
            lease,
            dirty_seq,
            awaits_qos0: false,
        })
        .unwrap();
    worker.drain_coord_messages().unwrap();
    let live = ConnectionKey {
        session,
        generation,
    };
    let source = LogicalOwnerId::new(1);
    let delivery = DeliveryId {
        publication: PublicationId::new(incarnation, epoch, source, PublicationSeq::new(1)),
        index: 0,
    };
    let claim = OperationId::new(incarnation, epoch, source, OperationSeq::new(1));
    let effect_id = |sequence| EffectId {
        epoch,
        owner: source,
        sequence: mqttiumd_contract::ids::EffectSeq::new(sequence),
    };
    // The table is full, with the live generation's binding.
    worker.outgoing_bindings.insert(
        (live, OutboundPacketId::new(3).unwrap()),
        PubackTarget {
            delivery,
            claim,
            frame: effect_id(1),
        },
    );
    worker.limits.outgoing_bindings = 1;
    // A PUBREL of an earlier generation of the session.
    let stale = ConnectionKey {
        session,
        generation: ConnectionGeneration::new(9),
    };
    let effect = OwnedEffect::new(
        effect_id(2),
        Effect::EmitFrame {
            connection: stale,
            frame: OutboundFrame::Pubrel {
                packet_id: OutboundPacketId::new(4).unwrap(),
            },
            publish_order: None,
            pubrel: Some((delivery, claim)),
        },
    );
    let mut close_notices = Vec::new();
    let mut sink = ShardSink {
        store: &mut worker.store,
        sessions: &mut worker.sessions,
        outgoing_bindings: &mut worker.outgoing_bindings,
        frames: &mut worker.frames,
        live_freed: &mut worker.live_freed,
        inflight: &mut worker.inflight,
        work_reads: &mut worker.work_reads,
        planned_reads: &mut worker.planned_reads,
        timers: &mut worker.timers,
        inputs: &mut worker.inputs,
        terminal_inputs: &mut worker.terminal_inputs,
        terminal_by_conn: &mut worker.terminal_by_conn,
        events: &worker.events,
        limits: &worker.limits,
        close_notices: &mut close_notices,
        error: None,
    };
    let result = sink.try_submit(effect);
    let error = sink.error.map(|failure| failure.code);
    assert!(
        matches!(result, SubmitResult::Accepted),
        "a stale PUBREL waits for a binding: {result:?}"
    );
    assert_eq!(error, None);
    assert!(
        worker.terminal_inputs.iter().any(|input| matches!(
            input,
            Input::FrameResult {
                effect,
                connection,
                progress: FrameProgress::Failed,
            } if *effect == effect_id(2) && *connection == stale
        )),
        "the stale PUBREL's frame did not fail"
    );
    assert_eq!(worker.outgoing_bindings.len(), 1);
    socket.close();
}

/// The coordinator may send a committed inline claim for a generation and,
/// right after, the detach of that generation. The shard reads both in one
/// pass and completes the detach before it applies the claim. The claim is
/// durable: it must not be written to the closed generation, and nothing of
/// it may be left behind in the shard.
#[test]
fn a_claim_committed_just_before_its_detach_is_not_written_to_the_closed_generation() {
    let Harness {
        incarnation,
        epoch,
        mut worker,
        commands,
        events,
        _lanes: (_requests, _reply, _control, _control_reply),
    } = harness("claim-before-detach");
    std::fs::remove_file(&events).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let socket = net::spawn(listener.accept().unwrap().0).unwrap();
    let session = SessionId::new(1);
    let generation = ConnectionGeneration::new(10);
    let lease = InlineClaimLease::new();
    let dirty_seq = lease.mark_dirty();
    commands
        .send(CoordToShard::Attach {
            session,
            reader: reader(),
            revision: Revision::new(1),
            generation,
            receive_maximum: 8,
            maximum_packet_size: 1024,
            version: Version::V5,
            bridge: false,
            outgoing: socket.outgoing_handle(),
            lease: SyncArc::clone(&lease),
            dirty_seq,
            awaits_qos0: false,
        })
        .unwrap();
    worker.drain_coord_messages().unwrap();
    let source = LogicalOwnerId::new(0);
    let bytes = |s| SharedBytes::copy_from(s, 1024).unwrap();
    commands
        .send(CoordToShard::InlineCommitted {
            topic: bytes(b"t"),
            payload: bytes(b"p"),
            expiry: None,
            properties: None,
            claims: vec![DelegatedClaim {
                delivery: DeliveryId {
                    publication: PublicationId::new(
                        incarnation,
                        epoch,
                        source,
                        PublicationSeq::new(1),
                    ),
                    index: 0,
                },
                target: session,
                target_revision: Revision::new(1),
                qos: Qos::AtLeastOnce,
                retain: false,
                claim_operation: OperationId::new(incarnation, epoch, source, OperationSeq::new(1)),
                packet_id: OutboundPacketId::new(1).unwrap(),
                generation,
            }],
        })
        .unwrap();
    let completed = Arc::<AtomicBool>::default();
    commands
        .send(CoordToShard::Detach {
            connection: ConnectionKey {
                session,
                generation,
            },
            dirty_seq: lease.mark_dirty(),
            completed: Arc::clone(&completed),
        })
        .unwrap();
    worker.drain_coord_messages().unwrap();
    worker.drain_waiting().unwrap();
    worker.drain_inputs().unwrap();
    worker.dispatch().unwrap();
    worker.drain_coord_messages().unwrap();
    assert!(
        completed.load(Ordering::Acquire),
        "the detach did not complete"
    );
    assert_eq!(
        socket.queued_first_bytes(),
        Vec::<u8>::new(),
        "a frame was queued for the closed generation"
    );
    assert!(worker.waiting.is_empty(), "the claim was left behind");
    socket.close();
}

/// Defect D7: a delivery shard's effect sink must journal `frame_queued`,
/// `effect_retained` (once per retained effect), and `frame_failed`, match the
/// coordinator on oversize PUBLISH refusal, and emit a close notice when a
/// transport outgoing lane is disconnected.
#[test]
fn shard_sink_journals_frame_lifecycle_and_notifies_close_on_disconnected_or_oversize() {
    let Harness {
        incarnation,
        epoch,
        mut worker,
        commands,
        events,
        _lanes,
    } = harness("d7-sink-parity");
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let socket = net::spawn(listener.accept().unwrap().0).unwrap();
    socket.hold_output(true);

    let session = SessionId::new(1);
    let generation = ConnectionGeneration::new(10);
    let key = ConnectionKey {
        session,
        generation,
    };
    let lease = InlineClaimLease::new();
    commands
        .send(CoordToShard::Attach {
            session,
            reader: reader(),
            revision: Revision::new(1),
            generation,
            receive_maximum: 8,
            maximum_packet_size: 24,
            version: Version::V5,
            bridge: false,
            outgoing: socket.outgoing_handle(),
            lease,
            dirty_seq: 1,
            awaits_qos0: false,
        })
        .unwrap();
    worker.drain_coord_messages().unwrap();

    let source = LogicalOwnerId::new(0);
    let bytes = |s: &[u8]| SharedBytes::copy_from(s, 1024).unwrap();
    let make_claim = |seq: u64, pi: u16| DelegatedClaim {
        delivery: DeliveryId {
            publication: PublicationId::new(incarnation, epoch, source, PublicationSeq::new(seq)),
            index: 0,
        },
        target: session,
        target_revision: Revision::new(1),
        qos: Qos::AtLeastOnce,
        retain: false,
        claim_operation: OperationId::new(incarnation, epoch, source, OperationSeq::new(seq)),
        packet_id: OutboundPacketId::new(pi).unwrap(),
        generation,
    };

    // 1. First small PUBLISH queues and must journal `frame_queued`.
    worker.waiting.push(Waits::Claim(PendingInlineItem {
        claim: make_claim(1, 1),
        topic: bytes(b"t"),
        payload: bytes(b"a"),
        expiry: None,
        properties: None,
    }));
    worker.drain_waiting().unwrap();
    worker.dispatch().unwrap();

    // 2. Fill the remaining outgoing slots, then submit a second PUBLISH:
    //    it must be retained and journal `effect_retained` once across retries.
    for _ in 1..net::OUTPUT_SLOTS {
        socket
            .try_send_outgoing(Write {
                expiry: None,
                correlation: None,
                bytes: net::FrameBytes::from_slice(&[0xd0, 0]),
                payload: None,
                report: WriteReport::None,
                live: None,
            })
            .unwrap();
    }
    worker.waiting.push(Waits::Claim(PendingInlineItem {
        claim: make_claim(2, 2),
        topic: bytes(b"t"),
        payload: bytes(b"b"),
        expiry: None,
        properties: None,
    }));
    worker.drain_waiting().unwrap();
    worker.dispatch().unwrap();
    worker.dispatch().unwrap();

    // 3. Cancel the socket and retry: the retained PUBLISH must journal `frame_failed`.
    socket.close();
    worker.dispatch().unwrap();

    // 4. On a fresh connection, seal `accepting_frames` by queuing DISCONNECT (0xe0)
    //    without cancelling yet; shard's EmitPublish must emit a CloseConnection notice.
    let listener2 = TcpListener::bind("127.0.0.1:0").unwrap();
    let _client2 = TcpStream::connect(listener2.local_addr().unwrap()).unwrap();
    let socket2 = net::spawn(listener2.accept().unwrap().0).unwrap();
    socket2.hold_output(true);
    let session2 = SessionId::new(2);
    let gen2 = ConnectionGeneration::new(20);
    worker.notices.attach(gen2);
    commands
        .send(CoordToShard::Attach {
            session: session2,
            reader: reader(),
            revision: Revision::new(1),
            generation: gen2,
            receive_maximum: 8,
            maximum_packet_size: 1024,
            version: Version::V5,
            bridge: false,
            outgoing: socket2.outgoing_handle(),
            lease: InlineClaimLease::new(),
            dirty_seq: 1,
            awaits_qos0: false,
        })
        .unwrap();
    worker.drain_coord_messages().unwrap();
    socket2
        .try_send_outgoing(Write {
            expiry: None,
            correlation: None,
            bytes: net::FrameBytes::from_slice(&[0xe0, 0]),
            payload: None,
            report: WriteReport::None,
            live: None,
        })
        .unwrap();
    worker.waiting.push(Waits::Claim(PendingInlineItem {
        claim: DelegatedClaim {
            delivery: DeliveryId {
                publication: PublicationId::new(incarnation, epoch, source, PublicationSeq::new(3)),
                index: 0,
            },
            target: session2,
            target_revision: Revision::new(1),
            qos: Qos::AtLeastOnce,
            retain: false,
            claim_operation: OperationId::new(incarnation, epoch, source, OperationSeq::new(3)),
            packet_id: OutboundPacketId::new(1).unwrap(),
            generation: gen2,
        },
        topic: bytes(b"t"),
        payload: bytes(b"c"),
        expiry: None,
        properties: None,
    }));
    worker.drain_waiting().unwrap();
    worker.dispatch().unwrap();

    let mut notices = Vec::new();
    let _ = worker.notices.drain_into(&mut notices);
    let journal = std::fs::read_to_string(&events).unwrap();
    let _ = std::fs::remove_file(&events);
    socket2.close();

    assert!(
        journal
            .lines()
            .any(|l| l.contains("\"frame_queued\"") && l.contains("\"PUBLISH\"")),
        "shard sink never journaled frame_queued (D7)"
    );
    let retained_count = journal
        .lines()
        .filter(|l| l.contains("\"effect_retained\"") && l.contains("\"output_queue_full\""))
        .count();
    assert_eq!(
        retained_count, 1,
        "shard sink must journal effect_retained once per retained effect (D7), got {retained_count}"
    );
    assert!(
        journal
            .lines()
            .any(|l| l.contains("\"frame_failed\"") && l.contains("\"unusable_generation\"")),
        "shard sink never journaled frame_failed (D7)"
    );
    assert!(
        notices.iter().any(|n| matches!(
            n,
            ShardToCoord::CloseConnection {
                generation: g,
                code: "outgoing_queue_full",
                ..
            } if *g == gen2
        )),
        "shard sink sent no CloseConnection notice for disconnected outgoing lane (D7)"
    );
    let _ = key;
}

/// Defect D7 (closing-connection fence & oversize PUBLISH parity):
/// once the coordinator marks a connection closing, a shard refuses every write
/// onto that socket; and an oversize PUBLISH returns `SubmitBlock::Closed` and
/// marks the connection closing so no later frame slips onto the wire.
#[test]
fn shard_sink_refuses_writes_to_closing_connection_and_oversize_publish() {
    let Harness {
        incarnation,
        epoch,
        mut worker,
        commands,
        events,
        _lanes,
    } = harness("d7-closing-oversize");
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let socket = net::spawn(listener.accept().unwrap().0).unwrap();
    socket.hold_output(true);

    let session = SessionId::new(1);
    let generation = ConnectionGeneration::new(10);
    worker.notices.attach(generation);
    commands
        .send(CoordToShard::Attach {
            session,
            reader: reader(),
            revision: Revision::new(1),
            generation,
            receive_maximum: 8,
            maximum_packet_size: 16,
            version: Version::V5,
            bridge: false,
            outgoing: socket.outgoing_handle(),
            lease: InlineClaimLease::new(),
            dirty_seq: 1,
            awaits_qos0: false,
        })
        .unwrap();
    worker.drain_coord_messages().unwrap();

    // 1. Coordinator marks connection closing (e.g., while flushing DISCONNECT).
    //    Shard must not write any PUBLISH to the socket.
    socket.mark_closing();
    let source = LogicalOwnerId::new(0);
    let bytes = |s: &[u8]| SharedBytes::copy_from(s, 1024).unwrap();
    worker.waiting.push(Waits::Claim(PendingInlineItem {
        claim: DelegatedClaim {
            delivery: DeliveryId {
                publication: PublicationId::new(incarnation, epoch, source, PublicationSeq::new(1)),
                index: 0,
            },
            target: session,
            target_revision: Revision::new(1),
            qos: Qos::AtLeastOnce,
            retain: false,
            claim_operation: OperationId::new(incarnation, epoch, source, OperationSeq::new(1)),
            packet_id: OutboundPacketId::new(1).unwrap(),
            generation,
        },
        topic: bytes(b"t"),
        payload: bytes(b"a"),
        expiry: None,
        properties: None,
    }));
    worker.drain_waiting().unwrap();
    worker.dispatch().unwrap();
    assert_eq!(
        socket.queued_first_bytes(),
        Vec::<u8>::new(),
        "shard wrote to a connection the coordinator marked closing (D7)"
    );

    // 2. Fresh connection with small max_packet: oversize PUBLISH must emit
    //    CloseConnection("outgoing_packet_limit"), mark closing, and refuse
    //    (SubmitBlock::Closed) so no second frame slips ahead of close.
    let listener2 = TcpListener::bind("127.0.0.1:0").unwrap();
    let _client2 = TcpStream::connect(listener2.local_addr().unwrap()).unwrap();
    let socket2 = net::spawn(listener2.accept().unwrap().0).unwrap();
    socket2.hold_output(true);
    let session2 = SessionId::new(2);
    let gen2 = ConnectionGeneration::new(20);
    worker.notices.attach(gen2);
    commands
        .send(CoordToShard::Attach {
            session: session2,
            reader: reader(),
            revision: Revision::new(1),
            generation: gen2,
            receive_maximum: 8,
            maximum_packet_size: 1024,
            version: Version::V5,
            bridge: false,
            outgoing: socket2.outgoing_handle(),
            lease: InlineClaimLease::new(),
            dirty_seq: 1,
            awaits_qos0: false,
        })
        .unwrap();
    worker.drain_coord_messages().unwrap();
    // Shrink shard-side max_packet below the encoded PUBLISH size to hit the
    // sink's defensive oversize check (matching runtime/sink.rs:1198).
    worker.sessions.get_mut(&session2).unwrap().max_packet = 8;
    worker.waiting.push(Waits::Claim(PendingInlineItem {
        claim: DelegatedClaim {
            delivery: DeliveryId {
                publication: PublicationId::new(incarnation, epoch, source, PublicationSeq::new(2)),
                index: 0,
            },
            target: session2,
            target_revision: Revision::new(1),
            qos: Qos::AtLeastOnce,
            retain: false,
            claim_operation: OperationId::new(incarnation, epoch, source, OperationSeq::new(2)),
            packet_id: OutboundPacketId::new(1).unwrap(),
            generation: gen2,
        },
        topic: bytes(b"topic"),
        payload: bytes(b"oversized-payload"),
        expiry: None,
        properties: None,
    }));
    worker.drain_waiting().unwrap();
    assert!(
        socket2.outgoing_handle().is_closing(),
        "oversize PUBLISH did not mark outgoing closing"
    );
    assert!(
        !worker.owner.outbox_is_empty(),
        "oversize PUBLISH must stay retained until retry observes closing (matching runtime/sink.rs)"
    );
    worker.dispatch().unwrap();
    assert!(worker.owner.outbox_is_empty());

    let mut notices = Vec::new();
    let _ = worker.notices.drain_into(&mut notices);
    assert!(
        notices.iter().any(|n| matches!(
            n,
            ShardToCoord::CloseConnection {
                generation: g,
                code: "outgoing_packet_limit",
                ..
            } if *g == gen2
        )),
        "oversize PUBLISH did not send CloseConnection notice"
    );
    let _ = std::fs::remove_file(&events);
    socket.close();
    socket2.close();
}

/// Defect D9 / `MShardDetach` replay: `finish_detaches` tracks queued terminal
/// inputs per connection in O(1) (`terminal_by_conn`): an independent session
/// detaches immediately while a session with a queued terminal input waits until
/// its terminal input is stepped.
#[test]
fn finish_detaches_tracks_terminal_inputs_per_connection_and_finishes_in_order() {
    let Harness {
        epoch,
        mut worker,
        commands,
        events,
        _lanes,
        ..
    } = harness("d9-terminal-index");
    let _ = std::fs::remove_file(&events);
    let listener1 = TcpListener::bind("127.0.0.1:0").unwrap();
    let _c1 = TcpStream::connect(listener1.local_addr().unwrap()).unwrap();
    let sock1 = net::spawn(listener1.accept().unwrap().0).unwrap();
    let listener2 = TcpListener::bind("127.0.0.1:0").unwrap();
    let _c2 = TcpStream::connect(listener2.local_addr().unwrap()).unwrap();
    let sock2 = net::spawn(listener2.accept().unwrap().0).unwrap();

    let s1 = SessionId::new(1);
    let g1 = ConnectionGeneration::new(10);
    let k1 = ConnectionKey {
        session: s1,
        generation: g1,
    };
    let s2 = SessionId::new(2);
    let g2 = ConnectionGeneration::new(20);
    let k2 = ConnectionKey {
        session: s2,
        generation: g2,
    };
    for (s, g, sock) in [(s1, g1, &sock1), (s2, g2, &sock2)] {
        commands
            .send(CoordToShard::Attach {
                session: s,
                reader: reader(),
                revision: Revision::new(1),
                generation: g,
                receive_maximum: 8,
                maximum_packet_size: 1024,
                version: Version::V5,
                bridge: false,
                outgoing: sock.outgoing_handle(),
                lease: InlineClaimLease::new(),
                dirty_seq: 1,
                awaits_qos0: false,
            })
            .unwrap();
    }
    worker.drain_coord_messages().unwrap();

    // Queue a pending terminal input belonging solely to k1.
    worker.push_terminal_back(Input::FrameResult {
        effect: EffectId {
            epoch,
            owner: LogicalOwnerId::new(1),
            sequence: mqttiumd_contract::ids::EffectSeq::new(999),
        },
        connection: k1,
        progress: FrameProgress::Failed,
    });
    assert_eq!(worker.terminal_by_conn.get(&k1), Some(&1));
    assert_eq!(worker.terminal_by_conn.get(&k2), None);

    let done1 = Arc::new(AtomicBool::new(false));
    let done2 = Arc::new(AtomicBool::new(false));
    commands
        .send(CoordToShard::Detach {
            connection: k1,
            dirty_seq: 2,
            completed: Arc::clone(&done1),
        })
        .unwrap();
    commands
        .send(CoordToShard::Detach {
            connection: k2,
            dirty_seq: 2,
            completed: Arc::clone(&done2),
        })
        .unwrap();
    worker.drain_coord_messages().unwrap();

    assert!(
        done2.load(Ordering::Acquire),
        "independent k2 must detach immediately"
    );
    assert!(
        !done1.load(Ordering::Acquire),
        "k1 must wait while its terminal input is still queued"
    );

    // Draining k1's terminal input clears `terminal_by_conn[k1]` and unblocks detach.
    worker.drain_inputs().unwrap();
    assert!(worker.terminal_by_conn.is_empty());
    worker.finish_detaches().unwrap();
    assert!(
        done1.load(Ordering::Acquire),
        "k1 must detach once its terminal input drains"
    );
    assert_eq!(worker.owner.connection_of(s1), None);
    assert_eq!(worker.owner.connection_of(s2), None);
    sock1.close();
    sock2.close();
}

/// Review R6: a write report whose connection differs from the one its frame
/// was queued for is a fault, as on the coordinator
/// (`frame_connection_mismatch`), for both a completed and a not-started
/// write; the shard must not turn it into a terminal input of either
/// connection.
#[test]
fn shard_write_report_for_another_connection_is_frame_connection_mismatch() {
    for complete in [true, false] {
        let Harness {
            epoch, mut worker, ..
        } = harness(if complete {
            "r6-mismatch-complete"
        } else {
            "r6-mismatch-not-started"
        });
        let queued = ConnectionKey {
            session: SessionId::new(1),
            generation: ConnectionGeneration::new(10),
        };
        let reported = ConnectionKey {
            session: SessionId::new(1),
            generation: ConnectionGeneration::new(11),
        };
        let effect = EffectId {
            epoch,
            owner: LogicalOwnerId::new(1),
            sequence: mqttiumd_contract::ids::EffectSeq::new(7),
        };
        worker.frames.insert(
            effect,
            ShardPendingFrame {
                connection: queued,
                kind: FrameKind::Pubrel,
                packet_kind: "PUBREL",
                packet_id: 3,
                was_retained: false,
                before: FrameLink::NONE,
                live: None,
            },
        );
        let written = if complete {
            Written::Complete {
                correlation: Some((effect, reported)),
                bytes: 4,
            }
        } else {
            Written::NotStarted {
                correlation: Some((effect, reported)),
            }
        };
        let result = worker.handle_written(reported.generation, written);
        assert_eq!(
            result.err().map(|failure| failure.code),
            Some("frame_connection_mismatch"),
            "complete={complete}: a mismatched write report must be a fault"
        );
        assert!(
            worker.terminal_inputs.is_empty(),
            "complete={complete}: a mismatched write report reached the core"
        );
    }
}

/// Review finding P2 (follow-up of R6): every write report is checked
/// before it changes anything. The frame's key, the key the report names
/// and the generation of the route it came by must agree; otherwise the
/// report is `frame_connection_mismatch`, the frame stays pending, and no
/// terminal input or journal entry is made. Covered: a failed write of a
/// retained frame for another connection, completed and not-started writes
/// for another connection, and a correct correlation that arrives by another
/// connection's route.
#[test]
fn shard_write_report_is_checked_before_it_changes_anything() {
    let queued = ConnectionKey {
        session: SessionId::new(1),
        generation: ConnectionGeneration::new(10),
    };
    let other = ConnectionKey {
        session: SessionId::new(1),
        generation: ConnectionGeneration::new(11),
    };
    type Case = (
        &'static str,
        ConnectionGeneration,
        fn(EffectId, ConnectionKey) -> Written,
        ConnectionKey,
    );
    let cases: [Case; 5] = [
        (
            "failed-retained-other-key",
            other.generation,
            |e, k| Written::Failed {
                correlation: Some((e, k)),
                code: "write_io",
            },
            other,
        ),
        (
            "complete-other-key",
            other.generation,
            |e, k| Written::Complete {
                correlation: Some((e, k)),
                bytes: 4,
            },
            other,
        ),
        (
            "not-started-other-key",
            other.generation,
            |e, k| Written::NotStarted {
                correlation: Some((e, k)),
            },
            other,
        ),
        (
            "complete-other-route",
            other.generation,
            |e, k| Written::Complete {
                correlation: Some((e, k)),
                bytes: 4,
            },
            queued,
        ),
        (
            "failed-other-route",
            other.generation,
            |e, k| Written::Failed {
                correlation: Some((e, k)),
                code: "write_io",
            },
            queued,
        ),
    ];
    for (name, route, written, reported) in cases {
        let Harness {
            epoch,
            mut worker,
            events,
            ..
        } = harness(name);
        let effect = EffectId {
            epoch,
            owner: LogicalOwnerId::new(1),
            sequence: mqttiumd_contract::ids::EffectSeq::new(7),
        };
        worker.frames.insert(
            effect,
            ShardPendingFrame {
                connection: queued,
                kind: FrameKind::Pubrel,
                packet_kind: "PUBREL",
                packet_id: 3,
                was_retained: true,
                before: FrameLink::NONE,
                live: None,
            },
        );
        let before = std::fs::read_to_string(&events).unwrap();
        let result = worker.handle_written(route, written(effect, reported));
        assert_eq!(
            result.err().map(|failure| failure.code),
            Some("frame_connection_mismatch"),
            "{name}: a write report that does not match its frame must be a fault"
        );
        assert!(
            worker.terminal_inputs.is_empty(),
            "{name}: a mismatched write report reached the core"
        );
        assert!(
            worker.frames.contains_key(&effect),
            "{name}: a mismatched write report removed its frame"
        );
        assert_eq!(
            std::fs::read_to_string(&events).unwrap(),
            before,
            "{name}: a mismatched write report was journalled"
        );
    }
}

/// Review follow-up: a frame the shard retained on a full output queue
/// (`effect_retained`) and whose socket write then fails ends with a
/// `frame_failed` entry carrying the write's code, as the coordinator's
/// `retained_write_failed` journals it at K=0, so every retained effect has
/// a terminal entry.
#[test]
fn shard_journals_frame_failed_for_a_retained_frame_whose_write_fails() {
    let Harness {
        incarnation,
        epoch,
        mut worker,
        commands,
        events,
        _lanes,
    } = harness("retained-write-failed");
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let socket = net::spawn(listener.accept().unwrap().0).unwrap();
    socket.hold_output(true);
    let session = SessionId::new(1);
    let generation = ConnectionGeneration::new(10);
    let key = ConnectionKey {
        session,
        generation,
    };
    commands
        .send(CoordToShard::Attach {
            session,
            reader: reader(),
            revision: Revision::new(1),
            generation,
            receive_maximum: 8,
            maximum_packet_size: 1024,
            version: Version::V5,
            bridge: false,
            outgoing: socket.outgoing_handle(),
            lease: InlineClaimLease::new(),
            dirty_seq: 1,
            awaits_qos0: false,
        })
        .unwrap();
    worker.drain_coord_messages().unwrap();
    let source = LogicalOwnerId::new(0);
    let bytes = |s: &[u8]| SharedBytes::copy_from(s, 1024).unwrap();
    let claim = |seq: u64, pi: u16| DelegatedClaim {
        delivery: DeliveryId {
            publication: PublicationId::new(incarnation, epoch, source, PublicationSeq::new(seq)),
            index: 0,
        },
        target: session,
        target_revision: Revision::new(1),
        qos: Qos::AtLeastOnce,
        retain: false,
        claim_operation: OperationId::new(incarnation, epoch, source, OperationSeq::new(seq)),
        packet_id: OutboundPacketId::new(pi).unwrap(),
        generation,
    };

    // Fill the output queue, then submit a PUBLISH: it is retained.
    for _ in 0..net::OUTPUT_SLOTS {
        socket
            .try_send_outgoing(Write {
                expiry: None,
                correlation: None,
                bytes: net::FrameBytes::from_slice(&[0xd0, 0]),
                payload: None,
                report: WriteReport::None,
                live: None,
            })
            .unwrap();
    }
    worker.waiting.push(Waits::Claim(PendingInlineItem {
        claim: claim(1, 1),
        topic: bytes(b"t"),
        payload: bytes(b"a"),
        expiry: None,
        properties: None,
    }));
    worker.drain_waiting().unwrap();
    worker.dispatch().unwrap();
    let journal = std::fs::read_to_string(&events).unwrap();
    assert!(
        journal.lines().any(|l| l.contains("\"effect_retained\"")),
        "the PUBLISH was not retained"
    );

    // Free the queue and accept the retained PUBLISH, its write held.
    let deadline = Instant::now() + Duration::from_secs(2);
    let retained = loop {
        socket.hold_output(false);
        thread::sleep(Duration::from_millis(20));
        socket.hold_output(true);
        worker.drain_io_events().unwrap();
        worker.dispatch().unwrap();
        if let Some((id, _)) = worker
            .frames
            .iter()
            .find(|(_, frame)| frame.packet_id == 1 && frame.connection == key)
        {
            break id;
        }
        assert!(
            Instant::now() < deadline,
            "the retained PUBLISH was never accepted"
        );
    };

    // Its write fails.
    worker
        .handle_written(
            generation,
            Written::Failed {
                correlation: Some((retained, key)),
                code: "write_io",
            },
        )
        .unwrap();
    let journal = std::fs::read_to_string(&events).unwrap();
    let _ = std::fs::remove_file(&events);
    socket.close();
    let effect = shard_effect_text(retained);
    let failed: Vec<serde_json::Value> = journal
        .lines()
        .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
        .filter(|e| e["kind"] == "frame_failed" && e["details"]["effect"] == effect.as_str())
        .collect();
    assert_eq!(
        failed.len(),
        1,
        "a retained frame whose write failed needs one frame_failed: {failed:?}"
    );
    assert_eq!(failed[0]["details"]["code"], "write_io");
    assert_eq!(failed[0]["details"]["packet_kind"], "PUBLISH");
    assert_eq!(failed[0]["connection"], generation.get().to_string());
}

/// Audit B2: a retained replay the socket refused waits in the shard's
/// replay output for its generation. A step that dispatches its effects at
/// once must not hand a later frame of that generation to the socket
/// before it: the next place on the socket is the replay's.
#[test]
fn an_immediate_dispatch_does_not_overtake_a_retained_replay_of_its_connection() {
    struct Backpressure;
    impl EffectSink for Backpressure {
        fn offer<'o>(
            &mut self,
            offer: mqttiumd_contract::effects::EffectOffer<'o>,
        ) -> mqttiumd_contract::effects::SubmitDecision<'o> {
            offer.submit_with(|effect: mqttiumd_contract::effects::OwnedEffect| -> mqttiumd_contract::effects::SubmitResult {
            SubmitResult::NotSubmitted {
                effect,
                reason: SubmitBlock::TransportBackpressure,
            }
        })
        }
    }
    let Harness {
        incarnation,
        epoch,
        mut worker,
        commands,
        events,
        _lanes,
    } = harness("b2-replay-order");
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let socket = net::spawn(listener.accept().unwrap().0).unwrap();
    socket.hold_output(true);
    let session = SessionId::new(1);
    let generation = ConnectionGeneration::new(10);
    let connection = ConnectionKey {
        session,
        generation,
    };
    worker.notices.attach(generation);
    commands
        .send(CoordToShard::Attach {
            session,
            reader: reader(),
            revision: Revision::new(1),
            generation,
            receive_maximum: 8,
            maximum_packet_size: 1024,
            version: Version::V5,
            bridge: false,
            outgoing: socket.outgoing_handle(),
            lease: InlineClaimLease::new(),
            dirty_seq: 1,
            awaits_qos0: false,
        })
        .unwrap();
    worker.drain_coord_messages().unwrap();
    // One free place for a correlated write on this connection.
    assert!(socket.install_shard_route(ShardIoRoute::new(
        LogicalOwnerId::new(1),
        connection,
        ShardInbox::new(Wake::new(), 8, 1),
    )));
    let source = LogicalOwnerId::new(0);
    let bytes = |s: &[u8]| SharedBytes::copy_from(s, 1024).unwrap();
    // A: a retained replay the full socket refused, held for its generation.
    let replay = OwnedEffect::new(
        EffectId {
            epoch,
            owner: LogicalOwnerId::new(1),
            sequence: mqttiumd_contract::ids::EffectSeq::new(900),
        },
        Effect::EmitQos0 {
            connection,
            frame: Qos0Frame::Stored {
                delivery: DeliveryId {
                    publication: PublicationId::new(
                        incarnation,
                        epoch,
                        source,
                        PublicationSeq::new(1),
                    ),
                    index: 0,
                },
                operation: OperationId::new(incarnation, epoch, source, OperationSeq::new(1)),
            },
            cause: DeliveryCause::RetainedReplay,
            retain: true,
            expiry: None,
            properties: None,
            topic: bytes(b"t"),
            payload: bytes(b"A"),
        },
    );
    assert_eq!(
        worker
            .retained_output
            .sink(&mut Backpressure)
            .try_submit(replay),
        SubmitResult::Accepted
    );
    assert_eq!(worker.retained_output.pending(generation), 1);
    // B: a later frame of the same generation, dispatched by its step.
    worker.waiting.push(Waits::Claim(PendingInlineItem {
        claim: DelegatedClaim {
            delivery: DeliveryId {
                publication: PublicationId::new(incarnation, epoch, source, PublicationSeq::new(2)),
                index: 0,
            },
            target: session,
            target_revision: Revision::new(1),
            qos: Qos::AtLeastOnce,
            retain: false,
            claim_operation: OperationId::new(incarnation, epoch, source, OperationSeq::new(2)),
            packet_id: OutboundPacketId::new(1).unwrap(),
            generation,
        },
        topic: bytes(b"t"),
        payload: bytes(b"B"),
        expiry: None,
        properties: None,
    }));
    assert!(socket.outgoing_handle().has_write_receipt_credit());
    worker.drain_waiting().unwrap();
    worker.dispatch().unwrap();
    let queued = socket.queued_payloads();
    assert_eq!(
        queued.first(),
        Some(&b"A".to_vec()),
        "the frame dispatched by its step took the replay's place: {queued:?}"
    );
    assert!(
        queued == [b"A".to_vec(), b"B".to_vec()] || !worker.owner.outbox_is_empty(),
        "the later frame was lost: {queued:?}"
    );
    let _ = std::fs::remove_file(&events);
    socket.close();
}

/// Attaches `sessions` (generation `10 + id`) to `worker` on `socket` and
/// returns the work read each attach submitted.
fn attach_all(
    worker: &mut DeliveryShardWorker,
    commands: &Signalled<CoordToShard>,
    requests: &crate::wake::LaneReceiver<Request>,
    socket: &net::Connection,
    sessions: &[SessionId],
) -> std::collections::BTreeMap<SessionId, EffectId> {
    let mut loads = std::collections::BTreeMap::new();
    for chunk in sessions.chunks(4) {
        for &session in chunk {
            commands
                .send(CoordToShard::Attach {
                    session,
                    reader: reader(),
                    revision: Revision::new(1),
                    generation: ConnectionGeneration::new(10 + session.get()),
                    receive_maximum: 4,
                    maximum_packet_size: 1024,
                    version: Version::V5,
                    bridge: false,
                    outgoing: socket.outgoing_handle(),
                    lease: InlineClaimLease::new(),
                    dirty_seq: 1,
                    awaits_qos0: false,
                })
                .unwrap();
        }
        worker.drain_coord_messages().unwrap();
        worker.drain_inputs().unwrap();
        worker.dispatch().unwrap();
        for request in requests.try_iter() {
            if let Request::Effect(effect) = request
                && let Effect::LoadWork { session, .. } = effect.effect()
            {
                loads.insert(*session, effect.id());
            }
        }
    }
    loads
}

/// A work item of `session` for publication `seq` of owner 0.
fn work_item(
    incarnation: StoreIncarnation,
    epoch: RunEpoch,
    session: SessionId,
    seq: u64,
    payload: &[u8],
) -> mqttiumd_contract::pubsub::WorkItem {
    mqttiumd_contract::pubsub::WorkItem {
        delivery: DeliveryId {
            publication: PublicationId::new(
                incarnation,
                epoch,
                LogicalOwnerId::new(0),
                PublicationSeq::new(seq),
            ),
            index: 0,
        },
        target: session,
        target_revision: Revision::new(1),
        qos: Qos::AtLeastOnce,
        cause: DeliveryCause::LiveExact,
        retain: false,
        expiry: None,
        properties: None,
        topic: SharedBytes::copy_from(b"t", 1024).unwrap(),
        payload: SharedBytes::copy_from(payload, 1024).unwrap(),
        claim: None,
        order_rev: mqttiumd_contract::pubsub::NO_ORDER_REV,
    }
}

/// A page of the one `item`, the last of its session.
fn one_page(
    item: &mqttiumd_contract::pubsub::WorkItem,
) -> Result<mqttiumd_store_api::WorkPage, mqttiumd_store_api::ReadError> {
    Ok(mqttiumd_store_api::WorkPage {
        items: BoundedVec::from_slice(std::slice::from_ref(item), 1).unwrap(),
        next: None,
        left_out: 0,
        frontier: None,
        read_rev: Revision::new(99),
    })
}

/// A read of stored work that finds no room for its page is not asked for:
/// its session waits, first in the line, until a write gives room back.
#[test]
fn a_read_without_room_waits_for_the_write_that_gives_it_back() {
    let Harness {
        incarnation,
        epoch,
        mut worker,
        commands,
        events,
        _lanes: (requests, reply, _control, _control_reply),
    } = harness_with("read-without-room", 8);
    std::fs::remove_file(&events).unwrap();
    let [a, b] = [1, 2].map(SessionId::new);
    let (_client, socket) = connected(&worker, a);
    attach_idle(&mut worker, &commands, &(&requests, &reply), &socket, a);

    // A's message, claimed and not written, holds seven bytes of the eight.
    socket.hold_output(true);
    worker
        .waiting
        .push(Waits::Claim(claimed(incarnation, epoch, a, b"aaaaaa")));
    worker.drain_waiting().unwrap();
    let reads = attach_all(&mut worker, &commands, &requests, &socket, &[b]);
    assert!(reads.is_empty(), "a read without room for its page");
    for _ in 0..50 {
        let _ = worker.pass().unwrap();
        thread::sleep(Duration::from_millis(1));
    }
    assert!(worker.read_line.is_first(b) && worker.inputs.is_empty());
    assert!(requests.try_iter().next().is_none());

    socket.hold_output(false);
    assert!(
        read_of(&mut worker, &requests, b).is_some(),
        "the write gave its room back, and B's work was not read"
    );
    socket.close();
}

/// With room for one page at a time, a page that comes gives back what its
/// read took beyond its messages: the next session reads, though nothing was
/// written.
#[test]
fn a_page_that_comes_lets_the_next_session_read() {
    let Harness {
        incarnation,
        epoch,
        mut worker,
        commands,
        events,
        _lanes: (requests, reply, _control, _control_reply),
    } = harness_with("page-then-read", 64 << 10);
    std::fs::remove_file(&events).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let socket = net::spawn(listener.accept().unwrap().0).unwrap();
    socket.hold_output(true);
    let [a, b] = [1, 2].map(SessionId::new);
    let reads = attach_all(&mut worker, &commands, &requests, &socket, &[a, b]);
    assert!(reads.contains_key(&a) && !reads.contains_key(&b));
    assert!(worker.read_line.is_first(b));

    reply
        .send(Response::Work {
            effect: reads[&a],
            session: a,
            result: one_page(&work_item(incarnation, epoch, a, 1, b"a")),
        })
        .unwrap();
    assert!(
        read_of(&mut worker, &requests, b).is_some(),
        "A's page gave its room back, and B's work was not read"
    );
    socket.close();
}

/// What a connection was not sent leaves with it: the session that waits for
/// that room reads.
#[test]
fn a_connection_that_ends_lets_the_next_session_read() {
    let Harness {
        incarnation,
        epoch,
        mut worker,
        commands,
        events,
        _lanes: (requests, reply, _control, _control_reply),
    } = harness_with("end-then-read", 8);
    std::fs::remove_file(&events).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let socket = net::spawn(listener.accept().unwrap().0).unwrap();
    let [a, b] = [1, 2].map(SessionId::new);
    attach_idle(&mut worker, &commands, &(&requests, &reply), &socket, a);

    // A's message, claimed and not written, holds seven bytes of the eight.
    socket.hold_output(true);
    worker
        .waiting
        .push(Waits::Claim(claimed(incarnation, epoch, a, b"aaaaaa")));
    worker.drain_waiting().unwrap();
    let reads = attach_all(&mut worker, &commands, &requests, &socket, &[b]);
    assert!(reads.is_empty() && worker.read_line.is_first(b));

    commands
        .send(CoordToShard::Detach {
            connection: ConnectionKey {
                session: a,
                generation: ConnectionGeneration::new(11),
            },
            dirty_seq: 2,
            completed: Arc::default(),
        })
        .unwrap();
    assert!(
        read_of(&mut worker, &requests, b).is_some(),
        "A's connection gave its room back, and B's work was not read"
    );
    assert!(worker.owner.connection_of(a).is_none());
    socket.close();
}

/// A claimed message that reaches the shard without room leaves its content
/// to the store: its session reads it in its turn, and it is sent then.
#[test]
fn a_claim_without_room_is_read_in_its_turn() {
    let Harness {
        incarnation,
        epoch,
        mut worker,
        commands,
        events,
        _lanes: (requests, reply, _control, _control_reply),
    } = harness_with("claim-without-room", 8);
    std::fs::remove_file(&events).unwrap();
    let [a, b] = [1, 2].map(SessionId::new);
    let mut clients = [a, b].map(|session| connected(&worker, session));
    for (session, (_, socket)) in [a, b].into_iter().zip(&clients) {
        attach_idle(
            &mut worker,
            &commands,
            &(&requests, &reply),
            socket,
            session,
        );
    }

    clients[0].1.hold_output(true);
    for (session, payload) in [(a, b"aaaaaa"), (b, b"bbbbbb")] {
        worker
            .waiting
            .push(Waits::Claim(claimed(incarnation, epoch, session, payload)));
    }
    worker.drain_waiting().unwrap();
    assert!(worker.waiting.is_empty(), "B's claim waits apart");

    clients[0].1.hold_output(false);
    let read = read_of(&mut worker, &requests, b).expect("B's work is read once A's is written");
    let mut item = work_item(incarnation, epoch, b, 2, b"bbbbbb");
    let claim = claimed(incarnation, epoch, b, b"bbbbbb").claim;
    item.claim = Some(mqttiumd_contract::pubsub::DeliveryClaim {
        operation: claim.claim_operation,
        packet_id: claim.packet_id,
        await_pubcomp: false,
    });
    reply
        .send(Response::Work {
            effect: read,
            session: b,
            result: one_page(&item),
        })
        .unwrap();
    for _ in 0..50 {
        let _ = worker.pass().unwrap();
        thread::sleep(Duration::from_millis(1));
    }
    for ((client, socket), payload) in clients.iter_mut().zip([b"aaaaaa", b"bbbbbb"]) {
        let sent = frames_read(client, Duration::from_millis(300));
        let alone = matches!(&sent[..], [(_, body)] if body.ends_with(payload));
        assert!(alone, "{sent:x?}");
        socket.close();
    }
}

/// A connection of `session`, whose shard learns what it has written.
fn connected(worker: &DeliveryShardWorker, session: SessionId) -> (TcpStream, net::Connection) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let socket = net::spawn(listener.accept().unwrap().0).unwrap();
    let connection = ConnectionKey {
        session,
        generation: ConnectionGeneration::new(10 + session.get()),
    };
    let route = ShardIoRoute::new(worker.owner.id(), connection, worker.io_inbox.clone());
    assert!(socket.install_shard_route(route));
    (client, socket)
}

/// Attaches `session`, which has no stored work.
fn attach_idle(
    worker: &mut DeliveryShardWorker,
    commands: &Signalled<CoordToShard>,
    (requests, reply): &(
        &crate::wake::LaneReceiver<Request>,
        &crate::wake::LaneSender<Response>,
    ),
    socket: &net::Connection,
    session: SessionId,
) {
    let loads = attach_all(worker, commands, requests, socket, &[session]);
    reply
        .send(Response::Work {
            effect: loads[&session],
            session,
            result: Ok(mqttiumd_store_api::WorkPage {
                items: BoundedVec::with_capacity(0).unwrap(),
                next: None,
                left_out: 0,
                frontier: None,
                read_rev: Revision::new(99),
            }),
        })
        .unwrap();
    worker.drain_store_replies().unwrap();
    worker.drain_inputs().unwrap();
}

/// The first message of `session`, publication `session`, claimed under
/// packet identifier 1.
fn claimed(
    incarnation: StoreIncarnation,
    epoch: RunEpoch,
    session: SessionId,
    payload: &[u8],
) -> PendingInlineItem {
    let source = LogicalOwnerId::new(0);
    PendingInlineItem {
        claim: DelegatedClaim {
            delivery: work_item(incarnation, epoch, session, session.get(), payload).delivery,
            target: session,
            target_revision: Revision::new(1),
            qos: Qos::AtLeastOnce,
            retain: false,
            claim_operation: OperationId::new(
                incarnation,
                epoch,
                source,
                OperationSeq::new(session.get()),
            ),
            packet_id: OutboundPacketId::new(1).unwrap(),
            generation: ConnectionGeneration::new(10 + session.get()),
        },
        topic: SharedBytes::copy_from(b"t", 1024).unwrap(),
        payload: SharedBytes::copy_from(payload, 1024).unwrap(),
        expiry: None,
        properties: None,
    }
}

/// The read of the work of `session` that the shard asks for, within two
/// seconds.
fn read_of(
    worker: &mut DeliveryShardWorker,
    requests: &crate::wake::LaneReceiver<Request>,
    session: SessionId,
) -> Option<EffectId> {
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        let _ = worker.pass().unwrap();
        for request in requests.try_iter() {
            if let Request::Effect(effect) = request
                && matches!(effect.effect(), Effect::LoadWork { session: s, .. } if *s == session)
            {
                return Some(effect.id());
            }
        }
        thread::sleep(Duration::from_millis(1));
    }
    None
}

/// The pages a shard holds, read or received and not applied, stay within its
/// read credits: more sessions than credits each have a page of one message.
#[test]
fn the_pages_received_keep_their_read_credit() {
    let mut limits = Limits::BOUNDED;
    limits.in_flight = 2;
    let Harness {
        incarnation,
        epoch,
        mut worker,
        commands,
        events,
        _lanes: (requests, reply, _control, _control_reply),
    } = harness_sized("page-credits", OUTGOING_BYTES, 6, limits);
    std::fs::remove_file(&events).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let socket = net::spawn(listener.accept().unwrap().0).unwrap();
    let sessions: Vec<SessionId> = (1..=6).map(SessionId::new).collect();
    let mut loads = attach_all(&mut worker, &commands, &requests, &socket, &sessions);
    let held = |worker: &DeliveryShardWorker| {
        worker.work_reads.len()
            + worker
                .store_inputs
                .iter()
                .filter(|input| matches!(input, Input::WorkPage { .. }))
                .count()
    };
    let mut high_water = held(&worker);
    let mut seq = 10;
    for _ in 0..16 {
        for (session, effect) in std::mem::take(&mut loads) {
            seq += 1;
            reply
                .send(Response::Work {
                    effect,
                    session,
                    result: one_page(&work_item(incarnation, epoch, session, seq, b"x")),
                })
                .unwrap();
        }
        worker.drain_store_replies().unwrap();
        high_water = high_water.max(held(&worker));
        worker.drain_inputs().unwrap();
        worker.dispatch().unwrap();
        high_water = high_water.max(held(&worker));
        for request in requests.try_iter() {
            if let Request::Effect(effect) = request
                && let Effect::LoadWork { session, .. } = effect.effect()
            {
                loads.insert(*session, effect.id());
            }
        }
    }
    assert!(
        high_water <= limits.in_flight,
        "{high_water} pages read or held for {} read credits",
        limits.in_flight
    );
    socket.close();
}

/// A turn gives no read to a session whose lease is published: the
/// coordinator commits claims from then on, and the read would deliver one
/// whose message is still on its way, which would deliver it again once
/// acknowledged.
#[test]
fn a_turn_reads_no_session_whose_lease_is_published() {
    let Harness {
        mut worker,
        commands,
        events,
        _lanes: (requests, reply, _control, _control_reply),
        ..
    } = harness("leased-turn");
    std::fs::remove_file(&events).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let socket = net::spawn(listener.accept().unwrap().0).unwrap();
    let session = SessionId::new(1);
    let reads = attach_all(&mut worker, &commands, &requests, &socket, &[session]);
    reply
        .send(Response::Work {
            effect: reads[&session],
            session,
            result: Ok(mqttiumd_store_api::WorkPage {
                items: BoundedVec::with_capacity(0).unwrap(),
                next: None,
                left_out: 0,
                frontier: None,
                read_rev: Revision::new(99),
            }),
        })
        .unwrap();
    worker.drain_store_replies().unwrap();
    for turn in 0..3 {
        if turn > 0 {
            worker.queue_work(session);
        }
        worker.drain_inputs().unwrap();
        worker.dispatch().unwrap();
        assert!(worker.sessions.get(&session).unwrap().lease_published);
        assert!(requests.try_iter().next().is_none(), "a read, turn {turn}");
    }
    socket.close();
}

/// The shard keeps making progress when its read credits are all held: with
/// two reads the store has not answered, and other sessions waiting, A's
/// acknowledgement still reaches the store. A read the credits refuse must
/// not stand in front of the finish.
#[test]
fn a_finish_is_not_held_behind_a_read_the_credits_refuse() {
    let mut limits = Limits::BOUNDED;
    limits.in_flight = 2;
    let Harness {
        incarnation,
        epoch,
        mut worker,
        commands,
        events,
        _lanes: (requests, reply, _control, _control_reply),
    } = harness_sized("refused-read-finish", OUTGOING_BYTES, 6, limits);
    std::fs::remove_file(&events).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let socket = net::spawn(listener.accept().unwrap().0).unwrap();
    let a = SessionId::new(1);
    let loads = attach_all(&mut worker, &commands, &requests, &socket, &[a]);
    reply
        .send(Response::Work {
            effect: loads[&a],
            session: a,
            result: Ok(mqttiumd_store_api::WorkPage {
                items: BoundedVec::with_capacity(0).unwrap(),
                next: None,
                left_out: 0,
                frontier: None,
                read_rev: Revision::new(99),
            }),
        })
        .unwrap();
    worker.drain_store_replies().unwrap();
    worker.drain_inputs().unwrap();

    // A's delivery, claimed inline.
    let source = LogicalOwnerId::new(0);
    let claim = DelegatedClaim {
        delivery: DeliveryId {
            publication: PublicationId::new(incarnation, epoch, source, PublicationSeq::new(1)),
            index: 0,
        },
        target: a,
        target_revision: Revision::new(1),
        qos: Qos::AtLeastOnce,
        retain: false,
        claim_operation: OperationId::new(incarnation, epoch, source, OperationSeq::new(1)),
        packet_id: OutboundPacketId::new(1).unwrap(),
        generation: ConnectionGeneration::new(11),
    };
    worker.waiting.push(Waits::Claim(PendingInlineItem {
        claim,
        topic: SharedBytes::copy_from(b"t", 1024).unwrap(),
        payload: SharedBytes::copy_from(b"aaaaaaaa", 1024).unwrap(),
        expiry: None,
        properties: None,
    }));
    worker.drain_waiting().unwrap();

    // Five sessions more, each with a page of one byte: the store does not
    // answer the first two reads.
    let others: Vec<SessionId> = (2..=6).map(SessionId::new).collect();
    let unanswered = attach_all(&mut worker, &commands, &requests, &socket, &others);
    assert_eq!(unanswered.len(), limits.in_flight, "set-up: the credits");
    let mut loads = std::collections::BTreeMap::new();
    let mut seq = 10;
    let mut finish = None;
    let mut claims = Vec::new();
    let mut serve = |worker: &mut DeliveryShardWorker,
                     loads: &mut std::collections::BTreeMap<SessionId, EffectId>,
                     finish: &mut Option<(EffectId, OperationId)>,
                     claims: &mut Vec<SessionId>| {
        for (session, effect) in std::mem::take(loads) {
            seq += 1;
            reply
                .send(Response::Work {
                    effect,
                    session,
                    result: one_page(&work_item(incarnation, epoch, session, seq, b"x")),
                })
                .unwrap();
        }
        worker.drain_store_replies().unwrap();
        worker.drain_inputs().unwrap();
        worker.dispatch().unwrap();
        for request in requests.try_iter() {
            let Request::Effect(effect) = request else {
                continue;
            };
            match effect.effect() {
                Effect::LoadWork { session, .. } => {
                    loads.insert(*session, effect.id());
                }
                Effect::Persist { command } => match command.recipe.get() {
                    Recipe::FinishDelivery(f) if f.delivery == claim.delivery => {
                        *finish = Some((effect.id(), command.recipe.operation()));
                    }
                    Recipe::ClaimDelivery(c) => claims.push(c.target),
                    _ => {}
                },
                _ => {}
            }
        }
    };
    // A acknowledges its delivery.
    let key = ConnectionKey {
        session: a,
        generation: ConnectionGeneration::new(11),
    };
    let target = worker
        .owner
        .puback_target(key, claim.packet_id)
        .expect("A's delivery was emitted");
    assert!(matches!(
        worker.owner.step(
            Input::ObservedPuback {
                connection: key,
                packet_id: claim.packet_id,
                reason: 0,
                target: Some(target)
            },
            TurnGrant {
                work_limit: WorkUnits::new(1024)
            }
        ),
        StepOutcome::Applied { .. }
    ));
    for _ in 0..16 {
        serve(&mut worker, &mut loads, &mut finish, &mut claims);
    }
    assert!(
        finish.is_some(),
        "A's finish never reached the store: {} reads hold {} credits",
        worker.work_reads.len(),
        limits.in_flight
    );

    // The finish commits, and the store answers: the deliveries are claimed.
    let (finish, operation) = finish.unwrap();
    reply
        .send(Response::Store {
            effect: finish,
            operation,
            reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::DeliveryFinished {
                delivery: claim.delivery,
                target: a,
                packet_id: claim.packet_id,
                claim: claim.claim_operation,
            })),
            targets: Vec::new(),
        })
        .unwrap();
    let mut finish = None;
    loads = unanswered;
    for _ in 0..16 {
        serve(&mut worker, &mut loads, &mut finish, &mut claims);
    }
    assert!(
        !claims.is_empty(),
        "no page was applied once the store had answered"
    );
    socket.close();
}

/// The sessions waiting for a read credit stay bounded by the sessions of
/// the shard: with every credit held by an unanswered read, sessions attach,
/// wait for a credit, detach and retire, one after the other; each leaves
/// the waiters as it retires. A live waiter is offered its work again once
/// credits return.
#[test]
fn a_retired_session_leaves_the_read_waiters() {
    let mut limits = Limits::BOUNDED;
    limits.in_flight = 2;
    let Harness {
        incarnation,
        epoch,
        mut worker,
        commands,
        events,
        _lanes: (requests, reply, _control, _control_reply),
    } = harness_sized("retired-read-waiter", OUTGOING_BYTES, 16, limits);
    std::fs::remove_file(&events).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let socket = net::spawn(listener.accept().unwrap().0).unwrap();
    let a = SessionId::new(1);
    let loads = attach_all(&mut worker, &commands, &requests, &socket, &[a]);
    reply
        .send(Response::Work {
            effect: loads[&a],
            session: a,
            result: Ok(mqttiumd_store_api::WorkPage {
                items: BoundedVec::with_capacity(0).unwrap(),
                next: None,
                left_out: 0,
                frontier: None,
                read_rev: Revision::new(99),
            }),
        })
        .unwrap();
    worker.drain_store_replies().unwrap();
    worker.drain_inputs().unwrap();

    // A's delivery, claimed inline.
    let source = LogicalOwnerId::new(0);
    let claim = DelegatedClaim {
        delivery: DeliveryId {
            publication: PublicationId::new(incarnation, epoch, source, PublicationSeq::new(1)),
            index: 0,
        },
        target: a,
        target_revision: Revision::new(1),
        qos: Qos::AtLeastOnce,
        retain: false,
        claim_operation: OperationId::new(incarnation, epoch, source, OperationSeq::new(1)),
        packet_id: OutboundPacketId::new(1).unwrap(),
        generation: ConnectionGeneration::new(11),
    };
    worker.waiting.push(Waits::Claim(PendingInlineItem {
        claim,
        topic: SharedBytes::copy_from(b"t", 1024).unwrap(),
        payload: SharedBytes::copy_from(b"aaaaaaaa", 1024).unwrap(),
        expiry: None,
        properties: None,
    }));
    worker.drain_waiting().unwrap();

    // Five sessions more, each with a page of one byte: the store does not
    // answer the first two reads.
    let others: Vec<SessionId> = (2..=6).map(SessionId::new).collect();
    let unanswered = attach_all(&mut worker, &commands, &requests, &socket, &others);
    assert_eq!(unanswered.len(), limits.in_flight, "set-up: the credits");
    let mut loads = std::collections::BTreeMap::new();
    let mut seq = 10;
    let mut finish = None;
    let mut claims = Vec::new();
    let mut serve = |worker: &mut DeliveryShardWorker,
                     loads: &mut std::collections::BTreeMap<SessionId, EffectId>,
                     finish: &mut Option<(EffectId, OperationId)>,
                     claims: &mut Vec<SessionId>| {
        for (session, effect) in std::mem::take(loads) {
            seq += 1;
            reply
                .send(Response::Work {
                    effect,
                    session,
                    result: one_page(&work_item(incarnation, epoch, session, seq, b"x")),
                })
                .unwrap();
        }
        worker.drain_store_replies().unwrap();
        worker.drain_inputs().unwrap();
        worker.dispatch().unwrap();
        for request in requests.try_iter() {
            let Request::Effect(effect) = request else {
                continue;
            };
            match effect.effect() {
                Effect::LoadWork { session, .. } => {
                    loads.insert(*session, effect.id());
                }
                Effect::Persist { command } => match command.recipe.get() {
                    Recipe::FinishDelivery(f) if f.delivery == claim.delivery => {
                        *finish = Some((effect.id(), command.recipe.operation()));
                    }
                    Recipe::ClaimDelivery(c) => claims.push(c.target),
                    _ => {}
                },
                _ => {}
            }
        }
    };
    // Sessions come and go while no credit is free.
    for n in 7..=14 {
        let session = SessionId::new(n);
        let generation = ConnectionGeneration::new(10 + n);
        let reads = attach_all(&mut worker, &commands, &requests, &socket, &[session]);
        assert!(reads.is_empty(), "set-up: a read with no credit free");
        assert!(
            worker.read_line.contains(&session),
            "set-up: the session does not wait for a credit"
        );
        let completed = Arc::<AtomicBool>::default();
        commands
            .send(CoordToShard::Detach {
                connection: ConnectionKey {
                    session,
                    generation,
                },
                dirty_seq: 2,
                completed: Arc::clone(&completed),
            })
            .unwrap();
        worker.drain_coord_messages().unwrap();
        worker.drain_inputs().unwrap();
        worker.dispatch().unwrap();
        worker.drain_coord_messages().unwrap();
        commands.send(CoordToShard::Retire { session }).unwrap();
        worker.drain_coord_messages().unwrap();
        assert!(
            !worker.read_line.contains(&session),
            "the retired session {n} still waits for a credit: {:?}",
            worker.read_line
        );
    }
    // A live session waits.
    let live = SessionId::new(15);
    let reads = attach_all(&mut worker, &commands, &requests, &socket, &[live]);
    assert!(reads.is_empty(), "set-up: a read with no credit free");
    assert!(worker.read_line.contains(&live));

    // A acknowledges its delivery.
    let key = ConnectionKey {
        session: a,
        generation: ConnectionGeneration::new(11),
    };
    let target = worker
        .owner
        .puback_target(key, claim.packet_id)
        .expect("A's delivery was emitted");
    assert!(matches!(
        worker.owner.step(
            Input::ObservedPuback {
                connection: key,
                packet_id: claim.packet_id,
                reason: 0,
                target: Some(target)
            },
            TurnGrant {
                work_limit: WorkUnits::new(1024)
            }
        ),
        StepOutcome::Applied { .. }
    ));
    for _ in 0..16 {
        serve(&mut worker, &mut loads, &mut finish, &mut claims);
    }
    assert!(
        finish.is_some(),
        "A's finish never reached the store: {} reads hold {} credits",
        worker.work_reads.len(),
        limits.in_flight
    );

    // The finish commits, and the store answers: the deliveries are claimed.
    let (finish, operation) = finish.unwrap();
    reply
        .send(Response::Store {
            effect: finish,
            operation,
            reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::DeliveryFinished {
                delivery: claim.delivery,
                target: a,
                packet_id: claim.packet_id,
                claim: claim.claim_operation,
            })),
            targets: Vec::new(),
        })
        .unwrap();
    let mut finish = None;
    loads = unanswered;
    for _ in 0..48 {
        serve(&mut worker, &mut loads, &mut finish, &mut claims);
    }
    assert!(
        !worker.read_line.contains(&live),
        "the live waiter was not offered its work once credits returned: {:?}",
        worker.read_line
    );
    socket.close();
}

/// The MQTT frames `client` reads within `within`: first byte and body.
fn frames_read(client: &mut TcpStream, within: Duration) -> Vec<(u8, Vec<u8>)> {
    use std::io::Read;
    client
        .set_read_timeout(Some(Duration::from_millis(50)))
        .unwrap();
    let deadline = Instant::now() + within;
    let mut bytes = Vec::new();
    let mut chunk = [0u8; 512];
    while Instant::now() < deadline {
        match client.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => bytes.extend_from_slice(&chunk[..n]),
            Err(_) => {}
        }
    }
    let mut frames = Vec::new();
    let mut at = 0;
    while at < bytes.len() {
        let first = bytes[at];
        let (mut length, mut shift, mut i) = (0usize, 0, at + 1);
        loop {
            let byte = bytes[i];
            length |= usize::from(byte & 0x7f) << shift;
            shift += 7;
            i += 1;
            if byte & 0x80 == 0 {
                break;
            }
        }
        frames.push((first, bytes[i..i + length].to_vec()));
        at = i + length;
    }
    frames
}

/// A session offline does not hold the room of the others: A, detached with a
/// QoS 1 delivery its connection never wrote, seven bytes of the eight, stays
/// offline; B's work is read, A's payload evicted (the store holds it). A
/// resumes, its read hands the row back, and A receives its delivery with its
/// packet identifier, DUP and payload.
#[test]
fn a_detached_session_does_not_hold_the_room_of_the_others() {
    let Harness {
        incarnation,
        epoch,
        mut worker,
        commands,
        events,
        _lanes: (requests, reply, _control, _control_reply),
    } = harness_with("detached-payload", 8);
    std::fs::remove_file(&events).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let socket = net::spawn(listener.accept().unwrap().0).unwrap();
    let a = SessionId::new(1);
    let b = SessionId::new(2);
    attach_idle(&mut worker, &commands, &(&requests, &reply), &socket, a);

    // A's delivery, claimed inline and not written, holds seven bytes.
    let a_generation = ConnectionGeneration::new(11);
    let pi = OutboundPacketId::new(1).unwrap();
    let pending = claimed(incarnation, epoch, a, b"aaaaaa");
    let claim = pending.claim;
    socket.hold_output(true);
    worker.waiting.push(Waits::Claim(pending));
    worker.drain_waiting().unwrap();

    // A goes offline, its delivery not written.
    let completed = Arc::<AtomicBool>::default();
    commands
        .send(CoordToShard::Detach {
            connection: ConnectionKey {
                session: a,
                generation: a_generation,
            },
            dirty_seq: 2,
            completed: Arc::clone(&completed),
        })
        .unwrap();
    let pass_until = |worker: &mut DeliveryShardWorker,
                      done: &dyn Fn(&DeliveryShardWorker) -> bool| {
        let deadline = Instant::now() + Duration::from_secs(2);
        while !done(worker) && Instant::now() < deadline {
            let _ = worker.pass().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        done(worker)
    };
    assert!(
        pass_until(&mut worker, &|w| w.owner.connection_of(a).is_none()),
        "A was never detached"
    );

    // B's work is read while A stays offline.
    let mut reads = attach_all(&mut worker, &commands, &requests, &socket, &[b]);
    let b_load = reads
        .remove(&b)
        .or_else(|| read_of(&mut worker, &requests, b))
        .expect("B's work waits for bytes that offline A holds");
    let b_item = work_item(incarnation, epoch, b, 2, b"bbbbbb");
    reply
        .send(Response::Work {
            effect: b_load,
            session: b,
            result: one_page(&b_item),
        })
        .unwrap();
    let mut seen = Vec::new();
    let claimed_b = |seen: &mut Vec<OwnedEffect>, requests: &crate::wake::LaneReceiver<Request>| {
        for request in requests.try_iter() {
            if let Request::Effect(effect) = request {
                seen.push(effect);
            }
        }
        seen.iter().any(|effect| matches!(effect.effect(), Effect::Persist { command }
            if matches!(command.recipe.get(), Recipe::ClaimDelivery(c) if c.delivery == b_item.delivery)))
    };
    let deadline = Instant::now() + Duration::from_secs(2);
    while !claimed_b(&mut seen, &requests) && Instant::now() < deadline {
        let _ = worker.pass().unwrap();
        thread::sleep(Duration::from_millis(1));
    }
    assert!(claimed_b(&mut seen, &requests), "B's page was not applied");

    // B's delivery is claimed, sent, acknowledged and finished: its bytes
    // leave the cache.
    let (claim_effect, b_claim, b_pi) = seen
        .iter()
        .find_map(|effect| match effect.effect() {
            Effect::Persist { command } => match command.recipe.get() {
                Recipe::ClaimDelivery(c) if c.delivery == b_item.delivery => {
                    Some((effect.id(), c.operation, c.packet_id))
                }
                _ => None,
            },
            _ => None,
        })
        .unwrap();
    reply
        .send(Response::Store {
            effect: claim_effect,
            operation: b_claim,
            reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::DeliveryClaimed {
                delivery: b_item.delivery,
                target: b,
                packet_id: b_pi,
                claim: b_claim,
            })),
            targets: Vec::new(),
        })
        .unwrap();
    let b_key = ConnectionKey {
        session: b,
        generation: ConnectionGeneration::new(12),
    };
    assert!(
        pass_until(&mut worker, &|w| w
            .owner
            .puback_target(b_key, b_pi)
            .is_some()),
        "B's delivery was not sent"
    );
    let b_target = worker.owner.puback_target(b_key, b_pi).unwrap();
    assert!(matches!(
        worker.owner.step(
            Input::ObservedPuback {
                connection: b_key,
                packet_id: b_pi,
                reason: 0,
                target: Some(b_target)
            },
            TurnGrant {
                work_limit: WorkUnits::new(1024)
            }
        ),
        StepOutcome::Applied { .. }
    ));
    worker.dispatch().unwrap();
    let b_finish = requests
        .try_iter()
        .find_map(|request| match request {
            Request::Effect(effect) => match effect.effect() {
                Effect::Persist { command }
                    if matches!(command.recipe.get(), Recipe::FinishDelivery(f) if f.delivery == b_item.delivery) =>
                {
                    Some((effect.id(), command.recipe.operation()))
                }
                _ => None,
            },
            _ => None,
        })
        .expect("B's finish was submitted");
    reply
        .send(Response::Store {
            effect: b_finish.0,
            operation: b_finish.1,
            reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::DeliveryFinished {
                delivery: b_item.delivery,
                target: b,
                packet_id: b_pi,
                claim: b_claim,
            })),
            targets: Vec::new(),
        })
        .unwrap();
    assert!(
        pass_until(&mut worker, &|w| w
            .owner
            .puback_target(b_key, b_pi)
            .is_none()
            && w.store_inputs.is_empty()),
        "B's finish was not applied"
    );

    // A resumes: its read hands its row back, and A receives it.
    socket.hold_output(false);
    commands
        .send(CoordToShard::Attach {
            session: a,
            reader: reader(),
            revision: Revision::new(1),
            generation: ConnectionGeneration::new(21),
            receive_maximum: 4,
            maximum_packet_size: 1024,
            version: Version::V5,
            bridge: false,
            outgoing: socket.outgoing_handle(),
            lease: InlineClaimLease::new(),
            dirty_seq: 3,
            awaits_qos0: false,
        })
        .unwrap();
    let a_read = read_of(&mut worker, &requests, a).expect("A's resumption was never read");
    let mut a_item = work_item(incarnation, epoch, a, 1, b"aaaaaa");
    a_item.claim = Some(mqttiumd_contract::pubsub::DeliveryClaim {
        operation: claim.claim_operation,
        packet_id: pi,
        await_pubcomp: false,
    });
    reply
        .send(Response::Work {
            effect: a_read,
            session: a,
            result: one_page(&a_item),
        })
        .unwrap();
    for _ in 0..50 {
        let _ = worker.pass().unwrap();
        thread::sleep(Duration::from_millis(1));
    }
    let again = frames_read(&mut client, Duration::from_millis(300));
    assert!(
        again.iter().any(|(kind, body)| *kind == 0x3a
            && body.starts_with(&[0, 1, b't', 0, 1])
            && body.ends_with(b"aaaaaa")),
        "A did not receive its delivery, DUP, packet identifier 1: {again:x?}"
    );
    socket.close();
}

/// The command that `worker` asks of the store next, for a delivery.
fn next_command(
    worker: &mut DeliveryShardWorker,
    requests: &crate::wake::LaneReceiver<Request>,
) -> (EffectId, mqttiumd_contract::command::Command) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        let _ = worker.pass().unwrap();
        for request in requests.try_iter() {
            if let Request::Effect(effect) = request
                && let (id, Effect::Persist { command }) = effect.into_parts()
            {
                return (id, command);
            }
        }
        thread::sleep(Duration::from_millis(1));
    }
    panic!("no command");
}

/// A shard learns that a session has ended once the store has ended it: until
/// then it may ask for the removal of a message that went with the session.
/// The store refuses it, and the broker goes on.
#[test]
fn a_shard_whose_session_has_ended_in_the_store_goes_on() {
    use mqttiumd_contract::message_expiry::{MessageExpiry, MessageTime};
    use mqttiumd_contract::outcome::{CommitFacts, RejectReason, StoreOutcome, StoreReply};
    use mqttiumd_contract::receipts::ReceiptCollectionReply;
    const SECOND: u64 = 1_000_000_000;
    let at = |tick| mqttiumd_store_api::SessionClockReading {
        domain: [1; 32],
        tick,
        civil: tick,
    };
    let Harness {
        incarnation,
        epoch,
        mut worker,
        commands,
        events,
        _lanes: (requests, reply, control, control_reply),
    } = harness("session-ended");
    std::fs::remove_file(&events).unwrap();
    let clock = Arc::new(crate::session_time::testing::FakeClock::new(at(SECOND)));
    worker.clock = crate::session_time::testing::ticks_of(clock.clone());
    worker.begin_registration();
    worker.drain_inputs().unwrap();
    worker.dispatch().unwrap();
    let Ok(ControlRequest::Collect {
        effect, collection, ..
    }) = control.try_recv()
    else {
        panic!("no registration");
    };
    control_reply
        .send(ControlResponse::Collected {
            effect,
            collection,
            result: Ok(ReceiptCollectionReply::Applied {
                closure: collection.closure,
                removed: 0,
                retained: 0,
                more: false,
            }),
            permit: crate::writer::ReplyPermit::none(),
        })
        .unwrap();
    worker.drain_store_replies().unwrap();
    worker.drain_inputs().unwrap();
    assert!(worker.owner.collection_ready());

    // A message is claimed, its client goes before the answer, and it
    // expires.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let socket = net::spawn(listener.accept().unwrap().0).unwrap();
    let session = SessionId::new(1);
    let loads = attach_all(&mut worker, &commands, &requests, &socket, &[session]);
    let mut item = work_item(incarnation, epoch, session, 1, b"late");
    item.expiry = Some(MessageExpiry {
        observed: MessageTime { logical: SECOND },
        interval: 1,
    });
    let answer = |effect, operation, outcome| {
        let answer = Response::Store {
            effect,
            operation,
            reply: StoreReply::Outcome(outcome),
            targets: Vec::new(),
        };
        reply.send(answer).unwrap();
    };
    let page = Response::Work {
        effect: loads[&session],
        session,
        result: one_page(&item),
    };
    reply.send(page).unwrap();
    let (effect, claim) = next_command(&mut worker, &requests);
    let Recipe::ClaimDelivery(claim) = claim.recipe.get() else {
        panic!("another command: {claim:?}");
    };
    commands
        .send(CoordToShard::Detach {
            connection: ConnectionKey {
                session,
                generation: ConnectionGeneration::new(11),
            },
            dirty_seq: 2,
            completed: Arc::default(),
        })
        .unwrap();
    let _ = worker.pass().unwrap();
    assert!(worker.owner.connection_of(session).is_none());
    let done = CommitFacts::DeliveryClaimed {
        delivery: claim.delivery,
        target: session,
        packet_id: claim.packet_id,
        claim: claim.operation,
    };
    answer(effect, claim.operation, StoreOutcome::Committed(done));
    let _ = worker.pass().unwrap();
    clock.set(at(3 * SECOND));

    let (effect, removal) = next_command(&mut worker, &requests);
    let Recipe::ExpireDelivery(removal) = removal.recipe.get() else {
        panic!("another command: {removal:?}");
    };
    let gone = StoreOutcome::RejectedCertain(RejectReason::PreconditionFailed);
    answer(effect, removal.finish.operation, gone);
    let pass = worker.pass();
    assert!(pass.is_ok(), "the shard stops: {pass:?}");
    assert!(!worker.owner.has_expiring_messages());
    assert!(requests.try_recv().is_err(), "asked again");
    commands.send(CoordToShard::Retire { session }).unwrap();
    let _ = worker.pass().unwrap();
    socket.close();
}
