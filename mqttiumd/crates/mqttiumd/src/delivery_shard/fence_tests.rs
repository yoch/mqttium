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
    harness_with(name, PayloadBytes::new(4096))
}

/// `harness` with a payload cache of `payload_bytes`.
fn harness_with(name: &str, payload_bytes: PayloadBytes) -> Harness {
    harness_sized(name, payload_bytes, 2, Limits::BOUNDED)
}

/// `harness_with` for `max_sessions` sessions, under `limits`.
pub(super) fn harness_sized(
    name: &str,
    payload_bytes: PayloadBytes,
    max_sessions: u32,
    limits: Limits,
) -> Harness {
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
            payload_bytes,
            outgoing_bytes: OUTGOING_BYTES,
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
        events,
        Arc::new(crate::session_time::SystemClock::new().unwrap()),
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
        claim_operation: OperationId::new(incarnation, epoch, source, OperationSeq::new(1)),
        packet_id: pi,
        generation,
    };
    let bytes = |s| SharedBytes::copy_from(s, 1024).unwrap();
    worker.pending_inline.push_back(PendingInlineItem {
        claim,
        topic: bytes(b"t"),
        payload: bytes(b"p"),
        properties: None,
    });
    worker.drain_pending_inline().unwrap();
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
/// waits in `pending_qos0`. That line and the queue of the core have one
/// bound in bytes: beyond it a QoS 0 message is shed, as the core sheds one
/// its queue cannot hold, and the drop is journaled.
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
    } = harness_sized("qos0-intake", PayloadBytes::new(4096), 32, Limits::BOUNDED);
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
                    origin: Qos0Origin::Volatile {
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
            worker.drain_pending_qos0().unwrap();
            assert!(worker.pending_qos0.is_empty());
        }
    }
    let waiting = QUEUED + worker.pending_qos0.len();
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
    std::fs::remove_file(&events).unwrap();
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
    assert_eq!(lease.try_reserve(), None, "at preclaim_cap=2");

    lease.release_pi(OutboundPacketId::new(600).unwrap());
    assert_eq!(lease.in_flight.load(SyncOrdering::Acquire), 1);
    assert_eq!(
        lease.used_pi[0].load(SyncOrdering::Acquire),
        1u64,
        "live PI 1 bit must stay reserved"
    );

    let reserved = lease
        .try_reserve()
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
/// waits in `pending_inline` it is not a row of the core yet: the lease the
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
    worker.pending_inline.push_back(PendingInlineItem {
        claim: DelegatedClaim {
            delivery: DeliveryId {
                publication: PublicationId::new(incarnation, epoch, source, PublicationSeq::new(1)),
                index: 0,
            },
            target: session,
            target_revision: Revision::new(1),
            qos: Qos::AtLeastOnce,
            claim_operation: OperationId::new(incarnation, epoch, source, OperationSeq::new(1)),
            packet_id: pi,
            generation,
        },
        topic: bytes(b"t"),
        payload: bytes(b"p"),
        properties: None,
    });

    // The scan ends: the session is caught up and its lease may be published.
    reply
        .send(Response::Work {
            effect: load.id(),
            session,
            result: Ok(mqttiumd_store_api::WorkPage {
                items: BoundedVec::with_capacity(0).unwrap(),
                next: None,
                frontier: None,
                read_rev: Revision::new(99),
            }),
        })
        .unwrap();
    worker.drain_store_replies().unwrap();
    worker.drain_inputs().unwrap();
    let reserved = lease.try_reserve().map(|(_, id)| id);
    assert_ne!(
        reserved,
        Some(pi),
        "the lease gave away the identifier of a committed claim"
    );
    if let Some(id) = reserved {
        lease.release_pi(id);
    }

    // Once the claim is a row, the lease is published with its identifier.
    worker.drain_pending_inline().unwrap();
    let reserved = lease.try_reserve().map(|(_, id)| id);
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
            outgoing: socket.outgoing_handle(),
            lease: SyncArc::clone(&lease),
            dirty_seq,
            awaits_qos0: false,
        })
        .unwrap();
    // A pass of the shard's loop over its lane, up to the read it makes.
    let pass = |worker: &mut DeliveryShardWorker| {
        worker.drain_coord_messages().unwrap();
        worker.drain_pending_inline().unwrap();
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
    let (claim_generation, reserved) = lease.try_reserve().expect("the lease was published");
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
/// session, and the claims that wait in `pending_inline` when the shard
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
                frontier: None,
                read_rev: Revision::new(99),
            }),
        })
        .unwrap();
    worker.drain_store_replies().unwrap();
    worker.drain_inputs().unwrap();
    let (claim_generation, reserved) = lease.try_reserve().expect("the lease was published");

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
    worker.drain_pending_inline().unwrap();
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
                frontier: None,
                read_rev: Revision::new(99),
            }),
        })
        .unwrap();
    worker.drain_store_replies().unwrap();
    worker.drain_inputs().unwrap();
    assert!(lease.try_reserve().is_some(), "the lease was not published");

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
    worker.drain_pending_inline().unwrap();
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
            inflight: &mut worker.inflight,
            work_reads: &mut worker.work_reads,
            planned_reads: &mut worker.planned_reads,
            timers: &mut worker.timers,
            inputs: &mut worker.inputs,
            terminal_inputs: &mut worker.terminal_inputs,
            terminal_by_conn: &mut worker.terminal_by_conn,
            events: &worker.events,
            unreported: u64::MAX,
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
        inflight: &mut worker.inflight,
        work_reads: &mut worker.work_reads,
        planned_reads: &mut worker.planned_reads,
        timers: &mut worker.timers,
        inputs: &mut worker.inputs,
        terminal_inputs: &mut worker.terminal_inputs,
        terminal_by_conn: &mut worker.terminal_by_conn,
        events: &worker.events,
        unreported: u64::MAX,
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
    worker.drain_pending_inline().unwrap();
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
    assert!(
        worker.pending_inline.is_empty(),
        "the claim was left behind"
    );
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
        claim_operation: OperationId::new(incarnation, epoch, source, OperationSeq::new(seq)),
        packet_id: OutboundPacketId::new(pi).unwrap(),
        generation,
    };

    // 1. First small PUBLISH queues and must journal `frame_queued`.
    worker.pending_inline.push_back(PendingInlineItem {
        claim: make_claim(1, 1),
        topic: bytes(b"t"),
        payload: bytes(b"a"),
        properties: None,
    });
    worker.drain_pending_inline().unwrap();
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
            })
            .unwrap();
    }
    worker.pending_inline.push_back(PendingInlineItem {
        claim: make_claim(2, 2),
        topic: bytes(b"t"),
        payload: bytes(b"b"),
        properties: None,
    });
    worker.drain_pending_inline().unwrap();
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
        })
        .unwrap();
    worker.pending_inline.push_back(PendingInlineItem {
        claim: DelegatedClaim {
            delivery: DeliveryId {
                publication: PublicationId::new(incarnation, epoch, source, PublicationSeq::new(3)),
                index: 0,
            },
            target: session2,
            target_revision: Revision::new(1),
            qos: Qos::AtLeastOnce,
            claim_operation: OperationId::new(incarnation, epoch, source, OperationSeq::new(3)),
            packet_id: OutboundPacketId::new(1).unwrap(),
            generation: gen2,
        },
        topic: bytes(b"t"),
        payload: bytes(b"c"),
        properties: None,
    });
    worker.drain_pending_inline().unwrap();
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
    worker.pending_inline.push_back(PendingInlineItem {
        claim: DelegatedClaim {
            delivery: DeliveryId {
                publication: PublicationId::new(incarnation, epoch, source, PublicationSeq::new(1)),
                index: 0,
            },
            target: session,
            target_revision: Revision::new(1),
            qos: Qos::AtLeastOnce,
            claim_operation: OperationId::new(incarnation, epoch, source, OperationSeq::new(1)),
            packet_id: OutboundPacketId::new(1).unwrap(),
            generation,
        },
        topic: bytes(b"t"),
        payload: bytes(b"a"),
        properties: None,
    });
    worker.drain_pending_inline().unwrap();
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
    worker.pending_inline.push_back(PendingInlineItem {
        claim: DelegatedClaim {
            delivery: DeliveryId {
                publication: PublicationId::new(incarnation, epoch, source, PublicationSeq::new(2)),
                index: 0,
            },
            target: session2,
            target_revision: Revision::new(1),
            qos: Qos::AtLeastOnce,
            claim_operation: OperationId::new(incarnation, epoch, source, OperationSeq::new(2)),
            packet_id: OutboundPacketId::new(1).unwrap(),
            generation: gen2,
        },
        topic: bytes(b"topic"),
        payload: bytes(b"oversized-payload"),
        properties: None,
    });
    worker.drain_pending_inline().unwrap();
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
                reason: mqttiumd_contract::message_expiry::MessageExpiryBlock::Expired,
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
/// terminal input or journal entry is made. Covered: a started write for
/// another connection, a failed write of a retained frame for another
/// connection, completed and not-started writes for another connection,
/// and a correct correlation that arrives by another connection's route.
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
    let cases: [Case; 6] = [
        (
            "started-other-key",
            other.generation,
            |e, k| Written::Started {
                correlation: Some((e, k)),
            },
            other,
        ),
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
                reason: mqttiumd_contract::message_expiry::MessageExpiryBlock::Expired,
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
            })
            .unwrap();
    }
    worker.pending_inline.push_back(PendingInlineItem {
        claim: claim(1, 1),
        topic: bytes(b"t"),
        payload: bytes(b"a"),
        properties: None,
    });
    worker.drain_pending_inline().unwrap();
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
            origin: Qos0Origin::Consumed {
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
    worker.pending_inline.push_back(PendingInlineItem {
        claim: DelegatedClaim {
            delivery: DeliveryId {
                publication: PublicationId::new(incarnation, epoch, source, PublicationSeq::new(2)),
                index: 0,
            },
            target: session,
            target_revision: Revision::new(1),
            qos: Qos::AtLeastOnce,
            claim_operation: OperationId::new(incarnation, epoch, source, OperationSeq::new(2)),
            packet_id: OutboundPacketId::new(1).unwrap(),
            generation,
        },
        topic: bytes(b"t"),
        payload: bytes(b"B"),
        properties: None,
    });
    assert!(socket.outgoing_handle().has_write_receipt_credit());
    worker.drain_pending_inline().unwrap();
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

/// A page that does not fit the payload cache waits apart from the store
/// results behind it: here the finish of A's delivery, the only result
/// that releases the bytes the page needs. Both apply, B's delivery is
/// claimed, no session is ended and no session is read again.
#[test]
fn a_page_that_does_not_fit_lets_the_finish_that_releases_its_bytes_through() {
    let Harness {
        incarnation,
        epoch,
        mut worker,
        commands,
        events,
        _lanes: (requests, reply, _control, _control_reply),
    } = harness_with("page-behind-finish", PayloadBytes::new(8));
    std::fs::remove_file(&events).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let socket = net::spawn(listener.accept().unwrap().0).unwrap();
    let bytes = |s| SharedBytes::copy_from(s, 1024).unwrap();
    let a = SessionId::new(1);
    let b = SessionId::new(2);
    let a_generation = ConnectionGeneration::new(10);
    for (session, generation) in [(a, a_generation), (b, ConnectionGeneration::new(11))] {
        commands
            .send(CoordToShard::Attach {
                session,
                reader: reader(),
                revision: Revision::new(1),
                generation,
                receive_maximum: 4,
                maximum_packet_size: 1024,
                version: Version::V5,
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
    let mut loads = std::collections::BTreeMap::new();
    for request in requests.try_iter() {
        if let Request::Effect(effect) = request
            && let Effect::LoadWork { session, .. } = effect.effect()
        {
            loads.insert(*session, effect.id());
        }
    }
    let (Some(&a_load), Some(&b_load)) = (loads.get(&a), loads.get(&b)) else {
        panic!("the attaches read {loads:?}");
    };
    let empty = || {
        Ok(mqttiumd_store_api::WorkPage {
            items: BoundedVec::with_capacity(0).unwrap(),
            next: None,
            frontier: None,
            read_rev: Revision::new(99),
        })
    };
    reply
        .send(Response::Work {
            effect: a_load,
            session: a,
            result: empty(),
        })
        .unwrap();
    worker.drain_store_replies().unwrap();
    worker.drain_inputs().unwrap();

    // A's delivery, claimed inline, holds six bytes of the eight.
    let source = LogicalOwnerId::new(0);
    let pi = OutboundPacketId::new(1).unwrap();
    let claim = DelegatedClaim {
        delivery: DeliveryId {
            publication: PublicationId::new(incarnation, epoch, source, PublicationSeq::new(1)),
            index: 0,
        },
        target: a,
        target_revision: Revision::new(1),
        qos: Qos::AtLeastOnce,
        claim_operation: OperationId::new(incarnation, epoch, source, OperationSeq::new(1)),
        packet_id: pi,
        generation: a_generation,
    };
    worker.pending_inline.push_back(PendingInlineItem {
        claim,
        topic: bytes(b"t"),
        payload: bytes(b"aaaaaa"),
        properties: None,
    });
    worker.drain_pending_inline().unwrap();
    let key = ConnectionKey {
        session: a,
        generation: a_generation,
    };
    let target = worker
        .owner
        .puback_target(key, pi)
        .expect("A's delivery was emitted");
    assert!(matches!(
        worker.owner.step(
            Input::ObservedPuback {
                connection: key,
                packet_id: pi,
                reason: 0,
                target: Some(target)
            },
            TurnGrant {
                work_limit: WorkUnits::new(1024)
            }
        ),
        StepOutcome::Applied { .. }
    ));
    worker.dispatch().unwrap();
    let finish = requests
        .try_iter()
        .find_map(|request| match request {
            Request::Effect(effect) => match effect.effect() {
                Effect::Persist { command }
                    if matches!(command.recipe.get(), Recipe::FinishDelivery(f) if f.delivery == claim.delivery) =>
                {
                    Some((effect.id(), command.recipe.operation()))
                }
                _ => None,
            },
            _ => None,
        })
        .expect("A's finish was submitted");

    // B's page, six bytes more, arrives first; A's finish after it.
    let b_item = mqttiumd_contract::pubsub::WorkItem {
        delivery: DeliveryId {
            publication: PublicationId::new(incarnation, epoch, source, PublicationSeq::new(2)),
            index: 0,
        },
        target: b,
        target_revision: Revision::new(1),
        qos: Qos::AtLeastOnce,
        cause: DeliveryCause::LiveExact,
        retain: false,
        expiry: None,
        properties: None,
        topic: bytes(b"t"),
        payload: bytes(b"bbbbbb"),
        claim: None,
        order_rev: mqttiumd_contract::pubsub::NO_ORDER_REV,
    };
    reply
        .send(Response::Work {
            effect: b_load,
            session: b,
            result: Ok(mqttiumd_store_api::WorkPage {
                items: BoundedVec::from_slice(std::slice::from_ref(&b_item), 1).unwrap(),
                next: None,
                frontier: None,
                read_rev: Revision::new(99),
            }),
        })
        .unwrap();
    reply
        .send(Response::Store {
            effect: finish.0,
            operation: finish.1,
            reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::DeliveryFinished {
                delivery: claim.delivery,
                target: a,
                packet_id: pi,
                claim: claim.claim_operation,
            })),
            targets: Vec::new(),
        })
        .unwrap();
    worker.drain_store_replies().unwrap();
    for _ in 0..4 {
        worker.drain_inputs().unwrap();
        worker.dispatch().unwrap();
    }
    assert!(
        !worker
            .store_inputs
            .iter()
            .any(|input| matches!(input, Input::StoreResult { .. })),
        "A's finish never applied: the page ahead of it holds the store lane"
    );
    let mut reads = 0;
    let mut claimed_b = false;
    for request in requests.try_iter() {
        if let Request::Effect(effect) = request {
            match effect.effect() {
                Effect::LoadWork { .. } => reads += 1,
                Effect::Persist { command } if matches!(command.recipe.get(), Recipe::ClaimDelivery(c) if c.delivery == b_item.delivery) =>
                {
                    claimed_b = true;
                }
                _ => {}
            }
        }
    }
    assert!(claimed_b, "B's delivery was never claimed");
    assert_eq!(reads, 0, "a session was read again");
    assert!(
        worker.owner.connection_of(a).is_some() && worker.owner.connection_of(b).is_some(),
        "a session was ended"
    );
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
        frontier: None,
        read_rev: Revision::new(99),
    })
}

/// Two pages set aside in one drain, with the release the first one needs
/// between them: B's page of two bytes, the finish of A's delivery of
/// three, C's page of four. The finish makes room for B's page, not for
/// C's: B's page applies on the next drain, with no other input to start
/// it, although C's page was set aside after the release.
#[test]
fn a_second_page_set_aside_does_not_hide_the_release_the_first_one_waits_for() {
    let Harness {
        incarnation,
        epoch,
        mut worker,
        commands,
        events,
        _lanes: (requests, reply, _control, _control_reply),
    } = harness_sized("two-parked-pages", PayloadBytes::new(8), 3, Limits::BOUNDED);
    std::fs::remove_file(&events).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let socket = net::spawn(listener.accept().unwrap().0).unwrap();
    let bytes = |s| SharedBytes::copy_from(s, 1024).unwrap();
    let a = SessionId::new(1);
    let b = SessionId::new(2);
    let c = SessionId::new(3);
    let loads = attach_all(&mut worker, &commands, &requests, &socket, &[a, b, c]);
    let (Some(&a_load), Some(&b_load), Some(&c_load)) =
        (loads.get(&a), loads.get(&b), loads.get(&c))
    else {
        panic!("the attaches read {loads:?}");
    };
    reply
        .send(Response::Work {
            effect: a_load,
            session: a,
            result: Ok(mqttiumd_store_api::WorkPage {
                items: BoundedVec::with_capacity(0).unwrap(),
                next: None,
                frontier: None,
                read_rev: Revision::new(99),
            }),
        })
        .unwrap();
    worker.drain_store_replies().unwrap();
    worker.drain_inputs().unwrap();

    // A's two deliveries, claimed inline, hold three and five bytes: the
    // cache is full.
    let source = LogicalOwnerId::new(0);
    let a_generation = ConnectionGeneration::new(11);
    let claims: Vec<DelegatedClaim> = [(1, b"aaa".as_slice()), (2, b"aaaaa".as_slice())]
        .into_iter()
        .map(|(n, payload)| {
            let claim = DelegatedClaim {
                delivery: DeliveryId {
                    publication: PublicationId::new(
                        incarnation,
                        epoch,
                        source,
                        PublicationSeq::new(n),
                    ),
                    index: 0,
                },
                target: a,
                target_revision: Revision::new(1),
                qos: Qos::AtLeastOnce,
                claim_operation: OperationId::new(incarnation, epoch, source, OperationSeq::new(n)),
                packet_id: OutboundPacketId::new(u16::try_from(n).unwrap()).unwrap(),
                generation: a_generation,
            };
            worker.pending_inline.push_back(PendingInlineItem {
                claim,
                topic: bytes(b"t"),
                payload: bytes(payload),
                properties: None,
            });
            claim
        })
        .collect();
    worker.drain_pending_inline().unwrap();
    let claim = claims[0];
    let key = ConnectionKey {
        session: a,
        generation: a_generation,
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
    worker.dispatch().unwrap();
    let finish = requests
        .try_iter()
        .find_map(|request| match request {
            Request::Effect(effect) => match effect.effect() {
                Effect::Persist { command }
                    if matches!(command.recipe.get(), Recipe::FinishDelivery(f) if f.delivery == claim.delivery) =>
                {
                    Some((effect.id(), command.recipe.operation()))
                }
                _ => None,
            },
            _ => None,
        })
        .expect("A's finish was submitted");

    // In one drain: B's page, A's finish, C's page.
    let b_item = work_item(incarnation, epoch, b, 3, b"bb");
    let c_item = work_item(incarnation, epoch, c, 4, b"cccc");
    reply
        .send(Response::Work {
            effect: b_load,
            session: b,
            result: one_page(&b_item),
        })
        .unwrap();
    reply
        .send(Response::Store {
            effect: finish.0,
            operation: finish.1,
            reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::DeliveryFinished {
                delivery: claim.delivery,
                target: a,
                packet_id: claim.packet_id,
                claim: claim.claim_operation,
            })),
            targets: Vec::new(),
        })
        .unwrap();
    reply
        .send(Response::Work {
            effect: c_load,
            session: c,
            result: one_page(&c_item),
        })
        .unwrap();
    worker.drain_store_replies().unwrap();
    worker.drain_inputs().unwrap();
    worker.dispatch().unwrap();
    assert!(
        worker.store_inputs.is_empty() && worker.inputs.is_empty(),
        "the drain left inputs behind"
    );

    // No input arrives: the next drain applies B's page.
    worker.drain_inputs().unwrap();
    worker.dispatch().unwrap();
    let claimed_b = requests.try_iter().any(|request| {
        matches!(request, Request::Effect(effect) if matches!(effect.effect(),
            Effect::Persist { command } if matches!(command.recipe.get(),
                Recipe::ClaimDelivery(c) if c.delivery == b_item.delivery)))
    });
    assert!(
        claimed_b,
        "B's page waits for a release that came before C's page was set aside"
    );
    socket.close();
}

/// The pages a shard holds, read or set aside, stay within its read
/// credits: with the payload cache full, more sessions than credits each
/// receive a page that does not fit. The reads outstanding, the pages
/// received and not applied and the pages set aside never exceed the
/// credits together.
#[test]
fn pages_set_aside_keep_their_read_credit() {
    let mut limits = Limits::BOUNDED;
    limits.in_flight = 2;
    let Harness {
        incarnation,
        epoch,
        mut worker,
        commands,
        events,
        _lanes: (requests, reply, _control, _control_reply),
    } = harness_sized("parked-page-credits", PayloadBytes::new(8), 6, limits);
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
                frontier: None,
                read_rev: Revision::new(99),
            }),
        })
        .unwrap();
    worker.drain_store_replies().unwrap();
    worker.drain_inputs().unwrap();

    // A's delivery, claimed inline, fills the cache.
    let source = LogicalOwnerId::new(0);
    worker.pending_inline.push_back(PendingInlineItem {
        claim: DelegatedClaim {
            delivery: DeliveryId {
                publication: PublicationId::new(incarnation, epoch, source, PublicationSeq::new(1)),
                index: 0,
            },
            target: a,
            target_revision: Revision::new(1),
            qos: Qos::AtLeastOnce,
            claim_operation: OperationId::new(incarnation, epoch, source, OperationSeq::new(1)),
            packet_id: OutboundPacketId::new(1).unwrap(),
            generation: ConnectionGeneration::new(11),
        },
        topic: SharedBytes::copy_from(b"t", 1024).unwrap(),
        payload: SharedBytes::copy_from(b"aaaaaaaa", 1024).unwrap(),
        properties: None,
    });
    worker.drain_pending_inline().unwrap();

    // Five sessions more, each with a page of one byte.
    let others: Vec<SessionId> = (2..=6).map(SessionId::new).collect();
    let mut loads = attach_all(&mut worker, &commands, &requests, &socket, &others);
    let held = |worker: &DeliveryShardWorker| {
        worker.work_reads.len()
            + worker.parked_pages.len()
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

/// A session keeps its place among those that wait for a read credit when a
/// dirty message has it read meanwhile. That place gives it no read once its
/// lease is published: the coordinator commits claims from then on, and the
/// read would deliver one whose message is still on its way, which would
/// deliver it again once acknowledged.
#[test]
fn a_kept_place_reads_no_session_whose_lease_is_published() {
    let mut limits = Limits::BOUNDED;
    limits.in_flight = 1;
    let Harness {
        mut worker,
        commands,
        events,
        _lanes: (requests, reply, _control, _control_reply),
        ..
    } = harness_sized("kept-place", PayloadBytes::new(4096), 3, limits);
    std::fs::remove_file(&events).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let socket = net::spawn(listener.accept().unwrap().0).unwrap();
    let [a, b, c] = [1, 2, 3].map(SessionId::new);
    // One credit: A is read, C then B wait for theirs.
    let mut reads = attach_all(&mut worker, &commands, &requests, &socket, &[a, c, b]);
    assert_eq!(reads.keys().collect::<Vec<_>>(), [&a]);
    assert_eq!(worker.page_waiters, [c, b]);

    // A turn for B comes with A's page, which gives the credit back: B takes
    // it before C, and keeps its place.
    let mut turn_of = Some(b);
    let mut read = |worker: &mut DeliveryShardWorker, session: SessionId| {
        reply
            .send(Response::Work {
                effect: reads.remove(&session).expect("a read in flight"),
                session,
                result: Ok(mqttiumd_store_api::WorkPage {
                    items: BoundedVec::with_capacity(0).unwrap(),
                    next: None,
                    frontier: None,
                    read_rev: Revision::new(99),
                }),
            })
            .unwrap();
        worker.drain_store_replies().unwrap();
        if let Some(session) = turn_of.take() {
            commands
                .send(CoordToShard::NotifyDirty {
                    session,
                    dirty_seq: 2,
                    clear_known_through: false,
                })
                .unwrap();
            worker.drain_coord_messages().unwrap();
        }
        for _ in 0..4 {
            worker.drain_inputs().unwrap();
            worker.dispatch().unwrap();
        }
        for request in requests.try_iter() {
            if let Request::Effect(effect) = request
                && let Effect::LoadWork { session, .. } = effect.effect()
            {
                reads.insert(*session, effect.id());
            }
        }
        reads.keys().copied().collect::<Vec<_>>()
    };
    assert_eq!(read(&mut worker, a), [b]);
    assert!(worker.page_waiters.contains(&b), "B left its place");

    // B's page is its last: its lease is published, and its place comes.
    let asked = read(&mut worker, b);
    assert!(worker.sessions.get(&b).unwrap().lease_published);
    assert_eq!(asked, [c], "a session is read under a published lease");
    socket.close();
}

/// The shard keeps making progress when its read credits are all held by
/// pages set aside: with the payload cache full of A's delivery and the
/// credits held by pages that do not fit, A's acknowledgement still
/// reaches the store, and its finish frees the room the pages wait for.
/// A read the credits refuse must not stand in front of the finish.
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
    } = harness_sized("refused-read-finish", PayloadBytes::new(8), 6, limits);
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
                frontier: None,
                read_rev: Revision::new(99),
            }),
        })
        .unwrap();
    worker.drain_store_replies().unwrap();
    worker.drain_inputs().unwrap();

    // A's delivery, claimed inline, fills the cache.
    let source = LogicalOwnerId::new(0);
    let claim = DelegatedClaim {
        delivery: DeliveryId {
            publication: PublicationId::new(incarnation, epoch, source, PublicationSeq::new(1)),
            index: 0,
        },
        target: a,
        target_revision: Revision::new(1),
        qos: Qos::AtLeastOnce,
        claim_operation: OperationId::new(incarnation, epoch, source, OperationSeq::new(1)),
        packet_id: OutboundPacketId::new(1).unwrap(),
        generation: ConnectionGeneration::new(11),
    };
    worker.pending_inline.push_back(PendingInlineItem {
        claim,
        topic: SharedBytes::copy_from(b"t", 1024).unwrap(),
        payload: SharedBytes::copy_from(b"aaaaaaaa", 1024).unwrap(),
        properties: None,
    });
    worker.drain_pending_inline().unwrap();

    // Five sessions more, each with a page of one byte: the store answers
    // every read the shard submits.
    let others: Vec<SessionId> = (2..=6).map(SessionId::new).collect();
    let mut loads = attach_all(&mut worker, &commands, &requests, &socket, &others);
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
    for _ in 0..16 {
        serve(&mut worker, &mut loads, &mut finish, &mut claims);
    }
    assert!(
        worker.pages_held > 0,
        "set-up: no page was set aside for want of payload room"
    );
    assert!(
        claims.is_empty(),
        "set-up: a page applied with the cache full"
    );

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
        "A's finish never reached the store: {} reads and {} pages set aside hold {} credits",
        worker.work_reads.len(),
        worker.pages_held,
        limits.in_flight
    );

    // The finish commits: its room goes to the pages set aside, whose
    // deliveries are claimed.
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
    for _ in 0..16 {
        serve(&mut worker, &mut loads, &mut finish, &mut claims);
    }
    assert!(
        !claims.is_empty(),
        "no page set aside was applied once the finish freed the payload cache"
    );
    socket.close();
}

/// The sessions waiting for a read credit stay bounded by the sessions of
/// the shard: with every credit held by pages set aside, sessions attach,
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
    } = harness_sized("retired-read-waiter", PayloadBytes::new(8), 16, limits);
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
                frontier: None,
                read_rev: Revision::new(99),
            }),
        })
        .unwrap();
    worker.drain_store_replies().unwrap();
    worker.drain_inputs().unwrap();

    // A's delivery, claimed inline, fills the cache.
    let source = LogicalOwnerId::new(0);
    let claim = DelegatedClaim {
        delivery: DeliveryId {
            publication: PublicationId::new(incarnation, epoch, source, PublicationSeq::new(1)),
            index: 0,
        },
        target: a,
        target_revision: Revision::new(1),
        qos: Qos::AtLeastOnce,
        claim_operation: OperationId::new(incarnation, epoch, source, OperationSeq::new(1)),
        packet_id: OutboundPacketId::new(1).unwrap(),
        generation: ConnectionGeneration::new(11),
    };
    worker.pending_inline.push_back(PendingInlineItem {
        claim,
        topic: SharedBytes::copy_from(b"t", 1024).unwrap(),
        payload: SharedBytes::copy_from(b"aaaaaaaa", 1024).unwrap(),
        properties: None,
    });
    worker.drain_pending_inline().unwrap();

    // Five sessions more, each with a page of one byte: the store answers
    // every read the shard submits.
    let others: Vec<SessionId> = (2..=6).map(SessionId::new).collect();
    let mut loads = attach_all(&mut worker, &commands, &requests, &socket, &others);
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
    for _ in 0..16 {
        serve(&mut worker, &mut loads, &mut finish, &mut claims);
    }
    assert!(
        worker.pages_held > 0,
        "set-up: no page was set aside for want of payload room"
    );
    assert!(
        claims.is_empty(),
        "set-up: a page applied with the cache full"
    );

    // Sessions come and go while no credit is free.
    for n in 7..=14 {
        let session = SessionId::new(n);
        let generation = ConnectionGeneration::new(10 + n);
        let reads = attach_all(&mut worker, &commands, &requests, &socket, &[session]);
        assert!(reads.is_empty(), "set-up: a read with no credit free");
        assert!(
            worker.page_waiters.contains(&session),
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
            !worker.page_waiters.contains(&session),
            "the retired session {n} still waits for a credit: {:?}",
            worker.page_waiters
        );
    }
    // A live session waits.
    let live = SessionId::new(15);
    let reads = attach_all(&mut worker, &commands, &requests, &socket, &[live]);
    assert!(reads.is_empty(), "set-up: a read with no credit free");
    assert!(worker.page_waiters.contains(&live));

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
        "A's finish never reached the store: {} reads and {} pages set aside hold {} credits",
        worker.work_reads.len(),
        worker.pages_held,
        limits.in_flight
    );

    // The finish commits: its room goes to the pages set aside, whose
    // deliveries are claimed.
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
    for _ in 0..16 {
        serve(&mut worker, &mut loads, &mut finish, &mut claims);
    }
    for _ in 0..32 {
        serve(&mut worker, &mut loads, &mut finish, &mut claims);
    }
    assert!(
        !worker.page_waiters.contains(&live),
        "the live waiter was not offered its work once credits returned: {:?}",
        worker.page_waiters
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

/// A quiet persistent session does not pin the payload cache: A, detached
/// with a QoS 1 delivery of six bytes not acknowledged, its payload in a
/// cache of eight, stays offline; B's page of six bytes applies, A's
/// payload evicted (the store holds it). A resumes, its read hands the
/// row back, and A receives its delivery again with its packet
/// identifier, DUP and payload.
#[test]
fn a_detached_session_does_not_pin_the_payload_cache() {
    let Harness {
        incarnation,
        epoch,
        mut worker,
        commands,
        events,
        _lanes: (requests, reply, _control, _control_reply),
    } = harness_with("detached-payload", PayloadBytes::new(8));
    std::fs::remove_file(&events).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let socket = net::spawn(listener.accept().unwrap().0).unwrap();
    let a = SessionId::new(1);
    let b = SessionId::new(2);
    let loads = attach_all(&mut worker, &commands, &requests, &socket, &[a, b]);
    let (Some(&a_load), Some(&b_load)) = (loads.get(&a), loads.get(&b)) else {
        panic!("the attaches read {loads:?}");
    };
    reply
        .send(Response::Work {
            effect: a_load,
            session: a,
            result: Ok(mqttiumd_store_api::WorkPage {
                items: BoundedVec::with_capacity(0).unwrap(),
                next: None,
                frontier: None,
                read_rev: Revision::new(99),
            }),
        })
        .unwrap();
    worker.drain_store_replies().unwrap();
    worker.drain_inputs().unwrap();

    // A's delivery, claimed inline and sent, holds six bytes of the eight.
    let source = LogicalOwnerId::new(0);
    let a_generation = ConnectionGeneration::new(11);
    let pi = OutboundPacketId::new(1).unwrap();
    let claim = DelegatedClaim {
        delivery: DeliveryId {
            publication: PublicationId::new(incarnation, epoch, source, PublicationSeq::new(1)),
            index: 0,
        },
        target: a,
        target_revision: Revision::new(1),
        qos: Qos::AtLeastOnce,
        claim_operation: OperationId::new(incarnation, epoch, source, OperationSeq::new(1)),
        packet_id: pi,
        generation: a_generation,
    };
    worker.pending_inline.push_back(PendingInlineItem {
        claim,
        topic: SharedBytes::copy_from(b"t", 1024).unwrap(),
        payload: SharedBytes::copy_from(b"aaaaaa", 1024).unwrap(),
        properties: None,
    });
    worker.drain_pending_inline().unwrap();
    let first = frames_read(&mut client, Duration::from_millis(200));
    assert!(
        first
            .iter()
            .any(|(kind, body)| kind & 0xf8 == 0x30 && body.ends_with(b"aaaaaa")),
        "A's delivery was not sent: {first:x?}"
    );

    // A goes offline, its delivery not acknowledged.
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

    // B's page, six bytes, arrives while A stays offline.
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
    assert!(
        claimed_b(&mut seen, &requests),
        "B's page waits for bytes that offline A holds"
    );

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

    // A resumes: its read hands its row back, and A receives it again.
    commands
        .send(CoordToShard::Attach {
            session: a,
            reader: reader(),
            revision: Revision::new(1),
            generation: ConnectionGeneration::new(21),
            receive_maximum: 4,
            maximum_packet_size: 1024,
            version: Version::V5,
            outgoing: socket.outgoing_handle(),
            lease: InlineClaimLease::new(),
            dirty_seq: 3,
            awaits_qos0: false,
        })
        .unwrap();
    let mut a_read = None;
    let deadline = Instant::now() + Duration::from_secs(2);
    while a_read.is_none() && Instant::now() < deadline {
        let _ = worker.pass().unwrap();
        for request in requests.try_iter() {
            if let Request::Effect(effect) = request
                && let Effect::LoadWork { session, .. } = effect.effect()
                && *session == a
            {
                a_read = Some(effect.id());
            }
        }
        thread::sleep(Duration::from_millis(1));
    }
    let a_read = a_read.expect("A's resumption was never read");
    let mut a_item = work_item(incarnation, epoch, a, 1, b"aaaaaa");
    a_item.claim = Some(mqttiumd_contract::pubsub::DeliveryClaim {
        operation: claim.claim_operation,
        packet_id: pi,
        started: false,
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
        "A did not receive its delivery again, DUP, packet identifier 1: {again:x?}"
    );
    socket.close();
}
