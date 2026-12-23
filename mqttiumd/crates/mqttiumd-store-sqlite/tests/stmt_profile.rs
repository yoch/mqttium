//! Statement-level SQLite profiler for steady-state 1:1 QoS 1 exchanges
//! (`ClaimedPublication` + `FinishDelivery`) under `apply` (group=1) and
//! `apply_group` (group=16, group=64). Run with:
//! `cargo test -p mqttiumd-store-sqlite --features stmt-trace --test stmt_profile -- --nocapture`

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use mqttiumd_contract::capacity::{ExchangeSlots, PayloadBytes, ReceiptSlots, References};
use mqttiumd_contract::command::{
    AdmitPublication, ClaimedPublication, Command, Costs, DeliveryCause, FinishDelivery,
    FrozenRecipe, InlineClaim, PayloadRef, Recipe, Source, Target, TargetVec,
};
use mqttiumd_contract::ids::{
    DeliveryId, ExchangeGeneration, ExchangeId, InboundPacketId, LogicalOwnerId, OperationId,
    OutboundPacketId, PayloadId, PayloadSeq, PublicationId, RequestId, RequestSeq, Revision,
    RunEpoch, SessionId,
};
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_lab::store::conformance::{
    INCARNATION, TOPIC, World, admission_in, fixture_limits, operation_id, publication_id,
};
use mqttiumd_store_api::{AdminCommand, Budget, DurableStore, Limits, ReceiptLimit, Shares};
use mqttiumd_store_sqlite::{SqliteStore, StmtProfileStat};

const OWNER: LogicalOwnerId = LogicalOwnerId::new(0);
static NEXT: AtomicU64 = AtomicU64::new(0);

fn fresh_path(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-stmt-profile-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).expect("temp dir");
    dir.join(format!("{name}.sqlite"))
}

fn command(recipe: Recipe, payload: Option<SharedBytes>) -> Command {
    Command {
        recipe: FrozenRecipe::freeze(recipe).expect("valid recipe"),
        payload,
    }
}

fn claimed_qos1_publish(
    epoch: RunEpoch,
    route_revision: Revision,
    producer: SessionId,
    subscriber: SessionId,
    seq: u64,
    packet_id: u16,
    payload: &[u8],
) -> (Command, OperationId, PublicationId) {
    let op = operation_id(epoch, seq);
    let publication = publication_id(epoch, seq);
    let length = PayloadBytes::new(payload.len() as u64);
    let target = Target {
        session: subscriber,
        session_revision: Revision::new(1),
        delivery: DeliveryId {
            publication,
            index: 0,
        },
        effective_qos: Qos::AtLeastOnce,
        cause: DeliveryCause::LiveExact,
    };
    let admission = AdmitPublication {
        operation: op,
        request: RequestId::new(INCARNATION, epoch, OWNER, RequestSeq::new(seq)),
        publication,
        source: Source {
            session: producer,
            session_revision: Revision::new(1),
            packet_id: InboundPacketId::new(packet_id).expect("non-zero"),
            exchange: ExchangeId {
                session: producer,
                generation: ExchangeGeneration::new(seq),
            },
        },
        route_revision,
        qos: Qos::AtLeastOnce,
        retain: false,
        topic: SharedBytes::copy_from(TOPIC, 256).expect("fits"),
        payload: PayloadRef {
            id: PayloadId::new(INCARNATION, epoch, OWNER, PayloadSeq::new(seq)),
            length,
        },
        costs: Costs {
            payload_bytes: length,
            references: References::new(1),
            exchange_slots: ExchangeSlots::new(0),
            receipt_slots: ReceiptSlots::new(1),
        },
        targets: TargetVec::from_slice(&[target], 1).expect("fits"),
    };
    let recipe = Recipe::ClaimedPublication(ClaimedPublication {
        admission,
        claim: InlineClaim {
            target_index: 0,
            packet_id: OutboundPacketId::new(packet_id).expect("non-zero"),
        },
    });
    (
        command(
            recipe,
            Some(SharedBytes::copy_from(payload, 1024).expect("fits")),
        ),
        op,
        publication,
    )
}

fn finish_qos1_delivery(
    epoch: RunEpoch,
    subscriber: SessionId,
    seq: u64,
    publication: PublicationId,
    claim_op: OperationId,
    packet_id: u16,
) -> Command {
    command(
        Recipe::FinishDelivery(FinishDelivery {
            operation: operation_id(epoch, seq),
            delivery: DeliveryId {
                publication,
                index: 0,
            },
            target: subscriber,
            target_revision: Revision::new(1),
            packet_id: OutboundPacketId::new(packet_id).expect("non-zero"),
            claim: claim_op,
        }),
        None,
    )
}

fn measure_case(label: &str, group_exchanges: usize, total_exchanges: usize) {
    assert_eq!(total_exchanges % group_exchanges, 0);
    let path = fresh_path(label);
    let limits = Limits {
        budget: Budget::of(1 << 20),
        references: Shares::of(100_000),
        exchange_slots: ExchangeSlots::new(1_024),
        receipt_slots: ReceiptLimit::of(100_000),
        ..fixture_limits()
    };
    let mut world = World::with_limits(
        &|incarnation, lim| SqliteStore::create(&path, incarnation, lim).expect("create"),
        limits,
    );
    let (epoch, route_rev, producer, subscriber) =
        (world.epoch, world.route_revision, world.producer, world.b);
    let mut seq = 1_000u64;
    let payload = [b'x'; 64];

    // Warm up caches and prepared statements (10 exchanges).
    for w in 0..10u16 {
        let pid = (w % 16) + 1;
        let (pub_cmd, claim_op, pub_id) =
            claimed_qos1_publish(epoch, route_rev, producer, subscriber, seq, pid, &payload);
        seq += 1;
        let fin_cmd = finish_qos1_delivery(epoch, subscriber, seq, pub_id, claim_op, pid);
        seq += 1;
        let res = world
            .store
            .apply_group(&[&pub_cmd, &fin_cmd])
            .expect("warmup");
        assert!(res.iter().all(|r| r.committed_now()));
    }

    let sink: Arc<Mutex<BTreeMap<String, StmtProfileStat>>> = Arc::new(Mutex::new(BTreeMap::new()));
    world
        .store
        .install_stmt_profile(Arc::clone(&sink))
        .expect("install trace");

    let start = Instant::now();
    let batches = total_exchanges / group_exchanges;
    for _ in 0..batches {
        if group_exchanges == 1 {
            let (pub_cmd, claim_op, pub_id) =
                claimed_qos1_publish(epoch, route_rev, producer, subscriber, seq, 1, &payload);
            seq += 1;
            let fin_cmd = finish_qos1_delivery(epoch, subscriber, seq, pub_id, claim_op, 1);
            seq += 1;
            assert!(world.store.apply(&pub_cmd).committed_now());
            assert!(world.store.apply(&fin_cmd).committed_now());
        } else {
            let mut cmds = Vec::with_capacity(group_exchanges * 2);
            let mut pending = Vec::with_capacity(group_exchanges);
            for i in 0..group_exchanges {
                let pid = (i as u16) + 1;
                let (pub_cmd, claim_op, pub_id) = claimed_qos1_publish(
                    epoch, route_rev, producer, subscriber, seq, pid, &payload,
                );
                seq += 1;
                cmds.push(pub_cmd);
                pending.push((pub_id, claim_op, pid));
            }
            for (pub_id, claim_op, pid) in pending {
                let fin_cmd = finish_qos1_delivery(epoch, subscriber, seq, pub_id, claim_op, pid);
                seq += 1;
                cmds.push(fin_cmd);
            }
            let refs: Vec<&Command> = cmds.iter().collect();
            let replies = world.store.apply_group(&refs).expect("apply_group");
            assert_eq!(replies.len(), cmds.len());
            assert!(
                replies.iter().all(|r| r.committed_now()),
                "unexpected non-commit reply in batch: {replies:?}"
            );
        }
    }
    let elapsed = start.elapsed();
    world.store.clear_stmt_profile().expect("clear trace");

    let map = sink.lock().unwrap();
    // The non-retained path never reads a session's owner: it is copied at
    // the retained write only.
    assert!(
        !map.keys()
            .any(|sql| sql.contains("owner FROM sessions") || sql.contains("producer_owner")),
        "a non-retained admission read an owner: {:?}",
        map.keys().collect::<Vec<_>>()
    );
    let mut rows: Vec<(&String, &StmtProfileStat)> = map.iter().collect();
    rows.sort_by_key(|b| std::cmp::Reverse(b.1.total_ns));

    let total_calls: u64 = rows.iter().map(|(_, s)| s.calls).sum();
    let total_uncached: u64 = rows.iter().map(|(_, s)| s.uncached_parses).sum();
    let total_reprep: u64 = rows.iter().map(|(_, s)| s.reprepares).sum();
    let total_vm: u64 = rows.iter().map(|(_, s)| s.vm_steps).sum();
    let total_stmt_ns: u64 = rows.iter().map(|(_, s)| s.total_ns).sum();
    let ex = total_exchanges as f64;
    println!(
        "\n=== {label} (exchanges={total_exchanges}, cmds/group={}, wall={:.1} us/exch, stmt_time={:.1} us/exch, stmts/exch={:.2}, uncached/exch={:.2}, reprepare/exch={:.2}, vm_steps/exch={:.1}) ===",
        if group_exchanges == 1 {
            1
        } else {
            group_exchanges * 2
        },
        elapsed.as_secs_f64() * 1e6 / ex,
        total_stmt_ns as f64 / 1e3 / ex,
        total_calls as f64 / ex,
        total_uncached as f64 / ex,
        total_reprep as f64 / ex,
        total_vm as f64 / ex,
    );
    println!(
        "{:>8} {:>8} {:>8} {:>9} {:>9} {:>6}  SQL",
        "calls/ex", "uncch/ex", "reprep", "us/ex", "vm/ex", "fscan"
    );
    for (sql, st) in &rows {
        println!(
            "{:>8.2} {:>8.2} {:>8.2} {:>9.2} {:>9.1} {:>6}  {}",
            st.calls as f64 / ex,
            st.uncached_parses as f64 / ex,
            st.reprepares as f64 / ex,
            st.total_ns as f64 / 1e3 / ex,
            st.vm_steps as f64 / ex,
            st.fullscans,
            sql
        );
    }
}

#[test]
fn profile_qos1_exchange_statements() {
    measure_case("group_1_apply", 1, 64);
    measure_case("group_16_apply_group", 8, 96);
    measure_case("group_64_apply_group", 32, 96);
}

fn retained_qos1_cmd(
    epoch: RunEpoch,
    route_revision: Revision,
    producer: SessionId,
    seq: u64,
    packet_id: u16,
    topic: &[u8],
    payload: &[u8],
) -> Command {
    use mqttiumd_contract::retained::{RetainMask, RetainedPublication};
    let op = operation_id(epoch, seq);
    let publication = publication_id(epoch, seq);
    let length = PayloadBytes::new(payload.len() as u64);
    let refs = if payload.is_empty() { 0 } else { 1 };
    let admission = AdmitPublication {
        operation: op,
        request: RequestId::new(INCARNATION, epoch, OWNER, RequestSeq::new(seq)),
        publication,
        source: Source {
            session: producer,
            session_revision: Revision::new(1),
            packet_id: InboundPacketId::new(packet_id).expect("non-zero"),
            exchange: ExchangeId {
                session: producer,
                generation: ExchangeGeneration::new(seq),
            },
        },
        route_revision,
        qos: Qos::AtLeastOnce,
        retain: true,
        topic: SharedBytes::copy_from(topic, 256).expect("fits"),
        payload: PayloadRef {
            id: PayloadId::new(INCARNATION, epoch, OWNER, PayloadSeq::new(seq)),
            length,
        },
        costs: Costs {
            payload_bytes: length,
            references: References::new(refs),
            exchange_slots: ExchangeSlots::new(0),
            receipt_slots: ReceiptSlots::new(1),
        },
        targets: TargetVec::from_slice(&[], 0).expect("fits"),
    };
    command(
        Recipe::RetainedPublication(RetainedPublication {
            admission,
            retain_targets: RetainMask::EMPTY,
        }),
        Some(SharedBytes::copy_from(payload, 1024).expect("fits")),
    )
}

fn retained_qos0_cmd(
    epoch: RunEpoch,
    route_revision: Revision,
    producer: SessionId,
    seq: u64,
    topic: &[u8],
    payload: &[u8],
) -> Command {
    use mqttiumd_contract::ids::{ConnectionGeneration, RequestId, RequestSeq};
    use mqttiumd_contract::retained::{RetainMask, RetainedQos0};
    let op = operation_id(epoch, seq);
    let publication = publication_id(epoch, seq);
    let length = PayloadBytes::new(payload.len() as u64);
    let refs = if payload.is_empty() { 0 } else { 1 };
    command(
        Recipe::RetainedQos0(RetainedQos0 {
            operation: op,
            request: RequestId::new(INCARNATION, epoch, OWNER, RequestSeq::new(seq)),
            publication,
            session: producer,
            session_revision: Revision::new(1),
            connection: ConnectionGeneration::new(1),
            ingress_order: seq,
            route_revision,
            topic: SharedBytes::copy_from(topic, 256).expect("fits"),
            payload: PayloadRef {
                id: PayloadId::new(INCARNATION, epoch, OWNER, PayloadSeq::new(seq)),
                length,
            },
            costs: Costs {
                payload_bytes: length,
                references: References::new(refs),
                exchange_slots: ExchangeSlots::new(0),
                receipt_slots: ReceiptSlots::new(1),
            },
            targets: mqttiumd_contract::capacity::BoundedVec::with_capacity(0).expect("fits"),
            retain_targets: RetainMask::EMPTY,
        }),
        Some(SharedBytes::copy_from(payload, 1024).expect("fits")),
    )
}

fn print_profile(
    label: &str,
    ops: usize,
    group_size: usize,
    elapsed: std::time::Duration,
    sink: &Arc<Mutex<BTreeMap<String, StmtProfileStat>>>,
) {
    let map = sink.lock().unwrap();
    let mut rows: Vec<(&String, &StmtProfileStat)> = map.iter().collect();
    rows.sort_by_key(|b| std::cmp::Reverse(b.1.total_ns));

    let total_calls: u64 = rows.iter().map(|(_, s)| s.calls).sum();
    let total_uncached: u64 = rows.iter().map(|(_, s)| s.uncached_parses).sum();
    let total_reprep: u64 = rows.iter().map(|(_, s)| s.reprepares).sum();
    let total_vm: u64 = rows.iter().map(|(_, s)| s.vm_steps).sum();
    let total_stmt_ns: u64 = rows.iter().map(|(_, s)| s.total_ns).sum();
    let n = ops as f64;
    println!(
        "\n=== {label} (ops={ops}, group={group_size}, wall={:.1} us/op, stmt_time={:.1} us/op, stmts/op={:.2}, uncached/op={:.2}, reprepare/op={:.2}, vm_steps/op={:.1}) ===",
        elapsed.as_secs_f64() * 1e6 / n,
        total_stmt_ns as f64 / 1e3 / n,
        total_calls as f64 / n,
        total_uncached as f64 / n,
        total_reprep as f64 / n,
        total_vm as f64 / n,
    );
    println!(
        "{:>8} {:>8} {:>8} {:>9} {:>9} {:>6}  SQL",
        "calls/op", "uncch/op", "reprep", "us/op", "vm/op", "fscan"
    );
    for (sql, st) in &rows {
        println!(
            "{:>8.2} {:>8.2} {:>8.2} {:>9.2} {:>9.1} {:>6}  {}",
            st.calls as f64 / n,
            st.uncached_parses as f64 / n,
            st.reprepares as f64 / n,
            st.total_ns as f64 / 1e3 / n,
            st.vm_steps as f64 / n,
            st.fullscans,
            sql
        );
    }
}

fn setup_retained_world(
    label: &str,
    topics_count: usize,
) -> (World<SqliteStore>, Vec<Vec<u8>>, u64) {
    let path = fresh_path(label);
    let limits = Limits {
        budget: Budget::of(16 << 20),
        references: Shares::of(100_000),
        exchange_slots: ExchangeSlots::new(1_024),
        receipt_slots: ReceiptLimit::of(100_000),
        ..fixture_limits()
    };
    let mut world = World::with_limits(
        &|incarnation, lim| SqliteStore::create(&path, incarnation, lim).expect("create"),
        limits,
    );
    let topics: Vec<Vec<u8>> = (0..topics_count)
        .map(|i| format!("sensors/zone/{i:04}/telemetry").into_bytes())
        .collect();
    let payload = [b'r'; 64];
    let mut seq = 1_000u64;
    for chunk in topics.chunks(32) {
        let mut cmds = Vec::with_capacity(chunk.len());
        for (idx, t) in chunk.iter().enumerate() {
            cmds.push(retained_qos1_cmd(
                world.epoch,
                world.route_revision,
                world.producer,
                seq,
                (idx as u16) + 1,
                t,
                &payload,
            ));
            seq += 1;
        }
        let refs: Vec<&Command> = cmds.iter().collect();
        let res = world.store.apply_group(&refs).expect("seed retained");
        assert!(res.iter().all(|r| r.committed_now()));
    }
    (world, topics, seq)
}

#[test]
fn profile_retained_statements() {
    let payload = [b'v'; 64];

    // 1. Retained QoS 1 overwrite (128 topics), group=1 and group=16
    for (label, group_size, ops) in [
        ("retained_qos1_overwrite_128_g1", 1usize, 64usize),
        ("retained_qos1_overwrite_128_g16", 16usize, 64usize),
    ] {
        let (mut world, topics, mut seq) = setup_retained_world(label, 128);
        // Warmup 8 overwrites
        for i in 0..8usize {
            let cmd = retained_qos1_cmd(
                world.epoch,
                world.route_revision,
                world.producer,
                seq,
                (i as u16) + 1,
                &topics[i % topics.len()],
                &payload,
            );
            seq += 1;
            assert!(world.store.apply(&cmd).committed_now());
        }
        let sink: Arc<Mutex<BTreeMap<String, StmtProfileStat>>> =
            Arc::new(Mutex::new(BTreeMap::new()));
        world
            .store
            .install_stmt_profile(Arc::clone(&sink))
            .expect("install");
        let start = Instant::now();
        for batch in 0..(ops / group_size) {
            if group_size == 1 {
                let cmd = retained_qos1_cmd(
                    world.epoch,
                    world.route_revision,
                    world.producer,
                    seq,
                    1,
                    &topics[batch % topics.len()],
                    &payload,
                );
                seq += 1;
                assert!(world.store.apply(&cmd).committed_now());
            } else {
                let mut cmds = Vec::with_capacity(group_size);
                for j in 0..group_size {
                    let idx = (batch * group_size + j) % topics.len();
                    cmds.push(retained_qos1_cmd(
                        world.epoch,
                        world.route_revision,
                        world.producer,
                        seq,
                        (j as u16) + 1,
                        &topics[idx],
                        &payload,
                    ));
                    seq += 1;
                }
                let refs: Vec<&Command> = cmds.iter().collect();
                let res = world.store.apply_group(&refs).expect("apply_group");
                assert!(res.iter().all(|r| r.committed_now()));
            }
        }
        let elapsed = start.elapsed();
        world.store.clear_stmt_profile().expect("clear");
        print_profile(label, ops, group_size, elapsed, &sink);
    }

    // 2. Retained QoS 1 clear of existing retained topic (128 topics), group=1 and group=16
    for (label, group_size, ops) in [
        ("retained_qos1_clear_existing_128_g1", 1usize, 64usize),
        ("retained_qos1_clear_existing_128_g16", 16usize, 64usize),
    ] {
        let (mut world, topics, mut seq) = setup_retained_world(label, 128);
        // Warmup 2 clears + re-inserts on topic 127
        for _ in 0..2 {
            let clr = retained_qos1_cmd(
                world.epoch,
                world.route_revision,
                world.producer,
                seq,
                1,
                &topics[127],
                b"",
            );
            seq += 1;
            assert!(world.store.apply(&clr).committed_now());
            let set = retained_qos1_cmd(
                world.epoch,
                world.route_revision,
                world.producer,
                seq,
                2,
                &topics[127],
                &payload,
            );
            seq += 1;
            assert!(world.store.apply(&set).committed_now());
        }
        let sink: Arc<Mutex<BTreeMap<String, StmtProfileStat>>> =
            Arc::new(Mutex::new(BTreeMap::new()));
        world
            .store
            .install_stmt_profile(Arc::clone(&sink))
            .expect("install");
        let start = Instant::now();
        for batch in 0..(ops / group_size) {
            if group_size == 1 {
                let cmd = retained_qos1_cmd(
                    world.epoch,
                    world.route_revision,
                    world.producer,
                    seq,
                    1,
                    &topics[batch],
                    b"",
                );
                seq += 1;
                assert!(world.store.apply(&cmd).committed_now());
            } else {
                let mut cmds = Vec::with_capacity(group_size);
                for j in 0..group_size {
                    let idx = batch * group_size + j;
                    cmds.push(retained_qos1_cmd(
                        world.epoch,
                        world.route_revision,
                        world.producer,
                        seq,
                        (j as u16) + 1,
                        &topics[idx],
                        b"",
                    ));
                    seq += 1;
                }
                let refs: Vec<&Command> = cmds.iter().collect();
                let res = world.store.apply_group(&refs).expect("apply_group");
                assert!(res.iter().all(|r| r.committed_now()));
            }
        }
        let elapsed = start.elapsed();
        world.store.clear_stmt_profile().expect("clear");
        print_profile(label, ops, group_size, elapsed, &sink);
    }

    // 3. Retained QoS 1 clear of absent topic (128 topics), group=1
    {
        let label = "retained_qos1_clear_absent_128_g1";
        let (mut world, _topics, mut seq) = setup_retained_world(label, 128);
        let absent = b"sensors/zone/9999/absent";
        for _ in 0..2 {
            let clr = retained_qos1_cmd(
                world.epoch,
                world.route_revision,
                world.producer,
                seq,
                1,
                absent,
                b"",
            );
            seq += 1;
            assert!(world.store.apply(&clr).committed_now());
        }
        let sink: Arc<Mutex<BTreeMap<String, StmtProfileStat>>> =
            Arc::new(Mutex::new(BTreeMap::new()));
        world
            .store
            .install_stmt_profile(Arc::clone(&sink))
            .expect("install");
        let ops = 64usize;
        let start = Instant::now();
        for _ in 0..ops {
            let cmd = retained_qos1_cmd(
                world.epoch,
                world.route_revision,
                world.producer,
                seq,
                1,
                absent,
                b"",
            );
            seq += 1;
            assert!(world.store.apply(&cmd).committed_now());
        }
        let elapsed = start.elapsed();
        world.store.clear_stmt_profile().expect("clear");
        print_profile(label, ops, 1, elapsed, &sink);
    }

    // 4. Retained QoS 0 overwrite (128 topics), group=1
    {
        let label = "retained_qos0_overwrite_128_g1";
        let (mut world, topics, mut seq) = setup_retained_world(label, 128);
        for topic in topics.iter().take(4) {
            let cmd = retained_qos0_cmd(
                world.epoch,
                world.route_revision,
                world.producer,
                seq,
                topic,
                &payload,
            );
            seq += 1;
            assert!(world.store.apply(&cmd).committed_now());
        }
        let sink: Arc<Mutex<BTreeMap<String, StmtProfileStat>>> =
            Arc::new(Mutex::new(BTreeMap::new()));
        world
            .store
            .install_stmt_profile(Arc::clone(&sink))
            .expect("install");
        let ops = 64usize;
        let start = Instant::now();
        for i in 0..ops {
            let cmd = retained_qos0_cmd(
                world.epoch,
                world.route_revision,
                world.producer,
                seq,
                &topics[i % topics.len()],
                &payload,
            );
            seq += 1;
            assert!(world.store.apply(&cmd).committed_now());
        }
        let elapsed = start.elapsed();
        world.store.clear_stmt_profile().expect("clear");
        print_profile(label, ops, 1, elapsed, &sink);
    }

    // 5. Subscribe replay matching 1 of 128 retained topics (ret-readmix pattern)
    {
        use mqttiumd_contract::capacity::BoundedVec;
        use mqttiumd_contract::command::UpdateSubscriptions;
        use mqttiumd_contract::pubsub::{GrantedSubscriptionChange, SubscriptionOptions};
        use mqttiumd_contract::retained::ReplaySubscriptions;

        let label = "retained_subscribe_replay_1of128_g1";
        let (mut world, topics, mut seq) = setup_retained_world(label, 128);
        let mut replay_pub_seq = 500_000u64;
        let make_sub = |epoch, route_rev, subscriber, s, pub_s, topic: &[u8]| {
            command(
                Recipe::ReplaySubscriptions(ReplaySubscriptions {
                    update: UpdateSubscriptions {
                        operation: operation_id(epoch, s),
                        session: subscriber,
                        session_revision: Revision::new(1),
                        route_revision: route_rev,
                        changes: BoundedVec::from_slice(
                            &[GrantedSubscriptionChange {
                                topic: SharedBytes::copy_from(topic, 256).expect("fits"),
                                granted: Some(Qos::AtLeastOnce),
                                options: SubscriptionOptions::DEFAULT,
                            }],
                            8,
                        )
                        .expect("fits"),
                    },
                    first_publication: publication_id(epoch, pub_s),
                }),
                None,
            )
        };
        let mut route_rev = world.route_revision;
        // Warmup 2 subscribes
        for topic in topics.iter().take(2) {
            let cmd = make_sub(world.epoch, route_rev, world.b, seq, replay_pub_seq, topic);
            seq += 1;
            replay_pub_seq += 40_000;
            let res = world.store.apply(&cmd);
            assert!(res.committed_now());
            route_rev = Revision::new(route_rev.get() + 1);
        }
        let sink: Arc<Mutex<BTreeMap<String, StmtProfileStat>>> =
            Arc::new(Mutex::new(BTreeMap::new()));
        world
            .store
            .install_stmt_profile(Arc::clone(&sink))
            .expect("install");
        let ops = 32usize;
        let start = Instant::now();
        for i in 0..ops {
            let cmd = make_sub(
                world.epoch,
                route_rev,
                world.b,
                seq,
                replay_pub_seq,
                &topics[(i + 2) % topics.len()],
            );
            seq += 1;
            replay_pub_seq += 40_000;
            let res = world.store.apply(&cmd);
            assert!(res.committed_now(), "replay sub {i} failed: {res:?}");
            route_rev = Revision::new(route_rev.get() + 1);
        }
        let elapsed = start.elapsed();
        world.store.clear_stmt_profile().expect("clear");
        print_profile(label, ops, 1, elapsed, &sink);
    }
}

/// Witness: warm retained overwrite, 0-target clear, subscribe replay, and
/// finishing a delivery of an active retained publication must not scan the
/// `retained` table or issue redundant session/publication/payload reads.
#[test]
fn retained_hot_paths_avoid_full_retained_scans_and_redundant_reads() {
    let payload = vec![b'r'; 64];

    // 1. Warm retained QoS 1 overwrite (128 topics, group=16)
    {
        let (mut world, topics, mut seq) = setup_retained_world("witness_overwrite", 128);
        let warm = retained_qos1_cmd(
            world.epoch,
            world.route_revision,
            world.producer,
            seq,
            1,
            &topics[0],
            &payload,
        );
        seq += 1;
        assert!(world.store.apply(&warm).committed_now());

        let sink: Arc<Mutex<BTreeMap<String, StmtProfileStat>>> =
            Arc::new(Mutex::new(BTreeMap::new()));
        world
            .store
            .install_stmt_profile(Arc::clone(&sink))
            .expect("install");
        let mut cmds = Vec::with_capacity(16);
        for (j, topic) in topics.iter().enumerate().take(16) {
            cmds.push(retained_qos1_cmd(
                world.epoch,
                world.route_revision,
                world.producer,
                seq,
                (j as u16) + 1,
                topic,
                &payload,
            ));
            seq += 1;
        }
        let refs: Vec<&Command> = cmds.iter().collect();
        let res = world.store.apply_group(&refs).expect("apply_group");
        assert!(res.iter().all(|r| r.committed_now()));
        world.store.clear_stmt_profile().expect("clear");

        let map = sink.lock().unwrap();
        let total_fscan: u64 = map.values().map(|s| s.fullscans).sum();
        assert_eq!(
            total_fscan, 0,
            "warm retained overwrite must do zero full-table scans: {map:#?}"
        );
        assert!(
            !map.keys()
                .any(|sql| sql.contains("FROM retained r LEFT JOIN")),
            "warm retained overwrite must not run full retained snapshot JOIN"
        );
        assert!(
            !map.keys()
                .any(|sql| sql.contains("FROM retained WHERE publication")),
            "warm retained overwrite must not scan retained in discard_completed_publication"
        );
        assert!(
            !map.keys()
                .any(|sql| sql.contains("SELECT client_id,owner FROM sessions")),
            "warm retained overwrite must not reread producer client_id and owner from sessions"
        );
        assert!(
            !map.keys()
                .any(|sql| sql.contains("FROM publications p JOIN payloads y")),
            "warm retained overwrite must use single-statement payload release fast path"
        );
        assert!(
            !map.keys()
                .any(|sql| sql == "SELECT 1 FROM publications WHERE id = ?1"),
            "warm retained overwrite must rely on INSERT PK check instead of SELECT 1 FROM publications"
        );
        assert!(
            !map.keys()
                .any(|sql| sql == "SELECT 1 FROM payloads WHERE id = ?1"),
            "warm retained overwrite must rely on INSERT PK check instead of SELECT 1 FROM payloads"
        );
    }

    // 2. Warm 0-target retained clear (existing and absent, 128 topics)
    {
        let (mut world, topics, mut seq) = setup_retained_world("witness_clear", 128);
        let warm = retained_qos1_cmd(
            world.epoch,
            world.route_revision,
            world.producer,
            seq,
            1,
            &topics[127],
            &payload,
        );
        seq += 1;
        assert!(world.store.apply(&warm).committed_now());

        let sink: Arc<Mutex<BTreeMap<String, StmtProfileStat>>> =
            Arc::new(Mutex::new(BTreeMap::new()));
        world
            .store
            .install_stmt_profile(Arc::clone(&sink))
            .expect("install");
        let clear_existing = retained_qos1_cmd(
            world.epoch,
            world.route_revision,
            world.producer,
            seq,
            1,
            &topics[0],
            b"",
        );
        seq += 1;
        let clear_absent = retained_qos1_cmd(
            world.epoch,
            world.route_revision,
            world.producer,
            seq,
            2,
            b"sensors/zone/9999/absent",
            b"",
        );
        assert!(world.store.apply(&clear_existing).committed_now());
        assert!(world.store.apply(&clear_absent).committed_now());
        world.store.clear_stmt_profile().expect("clear");

        let map = sink.lock().unwrap();
        let total_fscan: u64 = map.values().map(|s| s.fullscans).sum();
        assert_eq!(
            total_fscan, 0,
            "warm retained clear must do zero full-table scans: {map:#?}"
        );
        assert!(
            !map.keys()
                .any(|sql| sql.starts_with("INSERT INTO publications")),
            "0-target retained clear must not insert a transient publications row"
        );
        let pub_deletes: u64 = map
            .iter()
            .filter(|(sql, _)| sql.starts_with("DELETE FROM publications"))
            .map(|(_, st)| st.calls)
            .sum();
        assert_eq!(
            pub_deletes, 1,
            "only the cleared existing retained publication (not the transient clear rows) should delete from publications"
        );
    }

    // 3. Warm subscribe replay over 128 retained topics + finishing subscriber delivery
    {
        use mqttiumd_contract::capacity::BoundedVec;
        use mqttiumd_contract::command::{ClaimDelivery, UpdateSubscriptions};
        use mqttiumd_contract::pubsub::{GrantedSubscriptionChange, SubscriptionOptions};
        use mqttiumd_contract::retained::{ReplaySubscriptions, RetainMask, RetainedPublication};

        let (mut world, topics, mut seq) = setup_retained_world("witness_sub_finish", 128);
        let warm = retained_qos1_cmd(
            world.epoch,
            world.route_revision,
            world.producer,
            seq,
            1,
            &topics[0],
            &payload,
        );
        seq += 1;
        assert!(world.store.apply(&warm).committed_now());
        // Warm subscriber session in active_sessions cache too via a prior subscribe.
        let make_sub = |epoch, route_rev, session, op_s, pub_s, topic: &[u8]| {
            command(
                Recipe::ReplaySubscriptions(ReplaySubscriptions {
                    update: UpdateSubscriptions {
                        operation: operation_id(epoch, op_s),
                        session,
                        session_revision: Revision::new(1),
                        route_revision: route_rev,
                        changes: BoundedVec::from_slice(
                            &[GrantedSubscriptionChange {
                                topic: SharedBytes::copy_from(topic, 256).expect("fits"),
                                granted: Some(Qos::AtLeastOnce),
                                options: SubscriptionOptions::DEFAULT,
                            }],
                            8,
                        )
                        .expect("fits"),
                    },
                    first_publication: publication_id(epoch, pub_s),
                }),
                None,
            )
        };
        let mut route_rev = world.route_revision;
        let warm_sub = make_sub(world.epoch, route_rev, world.b, seq, 500_000, &topics[0]);
        seq += 1;
        assert!(world.store.apply(&warm_sub).committed_now());
        route_rev = Revision::new(route_rev.get() + 1);

        let sink: Arc<Mutex<BTreeMap<String, StmtProfileStat>>> =
            Arc::new(Mutex::new(BTreeMap::new()));
        world
            .store
            .install_stmt_profile(Arc::clone(&sink))
            .expect("install");
        let sub = make_sub(world.epoch, route_rev, world.b, seq, 600_000, &topics[1]);
        seq += 1;
        assert!(world.store.apply(&sub).committed_now());
        world.store.clear_stmt_profile().expect("clear");

        let map = sink.lock().unwrap();
        assert!(
            !map.keys()
                .any(|sql| sql.contains("FROM retained r LEFT JOIN")),
            "warm subscribe replay must not run full retained snapshot JOIN"
        );
        assert!(
            !map.keys()
                .any(|sql| sql.contains("SELECT client_id FROM sessions")),
            "warm subscribe replay must not reread subscriber client_id"
        );
        assert!(
            !map.keys().any(|sql| {
                sql.contains("SELECT expiry_domain,expiry_tick,expiry_interval FROM publications")
            }),
            "warm subscribe replay must read retained expiry from cache"
        );
        assert!(
            !map.keys()
                .any(|sql| sql.contains("SELECT source,qos,payload,topic,expiry_interval")),
            "warm subscribe replay must read retained publication metadata from cache"
        );

        // Publish a retained message with 1 subscriber target (world.b) and finish delivery
        // while the retained row is still active: FinishDelivery must not scan `retained`.
        let pub_seq = seq;
        seq += 1;
        let target_delivery = DeliveryId {
            publication: publication_id(world.epoch, pub_seq),
            index: 0,
        };
        let ret_with_target = command(
            Recipe::RetainedPublication(RetainedPublication {
                admission: AdmitPublication {
                    operation: operation_id(world.epoch, pub_seq),
                    request: RequestId::new(
                        INCARNATION,
                        world.epoch,
                        OWNER,
                        RequestSeq::new(pub_seq),
                    ),
                    publication: publication_id(world.epoch, pub_seq),
                    source: Source {
                        session: world.producer,
                        session_revision: Revision::new(1),
                        packet_id: InboundPacketId::new(10).unwrap(),
                        exchange: ExchangeId {
                            session: world.producer,
                            generation: ExchangeGeneration::new(pub_seq),
                        },
                    },
                    route_revision: Revision::new(route_rev.get() + 1),
                    qos: Qos::AtLeastOnce,
                    retain: true,
                    topic: SharedBytes::copy_from(&topics[1], 256).expect("fits"),
                    payload: PayloadRef {
                        id: PayloadId::new(
                            INCARNATION,
                            world.epoch,
                            OWNER,
                            PayloadSeq::new(pub_seq),
                        ),
                        length: PayloadBytes::new(payload.len() as u64),
                    },
                    costs: Costs {
                        payload_bytes: PayloadBytes::new(payload.len() as u64),
                        references: References::new(2),
                        exchange_slots: ExchangeSlots::new(0),
                        receipt_slots: ReceiptSlots::new(1),
                    },
                    targets: TargetVec::from_slice(
                        &[Target {
                            delivery: target_delivery,
                            session: world.b,
                            session_revision: Revision::new(1),
                            effective_qos: Qos::AtLeastOnce,
                            cause: DeliveryCause::LiveExact,
                        }],
                        8,
                    )
                    .expect("fits"),
                },
                retain_targets: RetainMask::EMPTY,
            }),
            Some(SharedBytes::copy_from(&payload, 1024).expect("fits")),
        );
        assert!(world.store.apply(&ret_with_target).committed_now());

        let claim_op = operation_id(world.epoch, seq);
        seq += 1;
        let claim = command(
            Recipe::ClaimDelivery(ClaimDelivery {
                operation: claim_op,
                delivery: target_delivery,
                target: world.b,
                target_revision: Revision::new(1),
                packet_id: OutboundPacketId::new(10).unwrap(),
            }),
            None,
        );
        assert!(world.store.apply(&claim).committed_now());

        let finish_sink: Arc<Mutex<BTreeMap<String, StmtProfileStat>>> =
            Arc::new(Mutex::new(BTreeMap::new()));
        world
            .store
            .install_stmt_profile(Arc::clone(&finish_sink))
            .expect("install");
        let finish = command(
            Recipe::FinishDelivery(FinishDelivery {
                operation: operation_id(world.epoch, seq),
                delivery: target_delivery,
                target: world.b,
                target_revision: Revision::new(1),
                packet_id: OutboundPacketId::new(10).unwrap(),
                claim: claim_op,
            }),
            None,
        );
        assert!(world.store.apply(&finish).committed_now());
        world.store.clear_stmt_profile().expect("clear");

        let fmap = finish_sink.lock().unwrap();
        let total_fscan: u64 = fmap.values().map(|s| s.fullscans).sum();
        assert_eq!(
            total_fscan, 0,
            "FinishDelivery of active retained publication must do zero full-table scans: {fmap:#?}"
        );
        let state = world.store.snapshot().expect("snapshot");
        assert!(
            state
                .publications
                .contains_key(&publication_id(world.epoch, pub_seq)),
            "the retained message keeps its publication"
        );
    }
}

/// How often each statement ran, and the steps its program took, while
/// exchanges end, retained messages leave their topics and a session is
/// deleted, in a store with that many retained messages and exchanges of
/// another client.
fn steps_beside(others: u16) -> BTreeMap<String, (u64, u64)> {
    let (mut world, topics, mut seq) = setup_retained_world("beside", usize::from(others));
    let mut next = || {
        seq += 1;
        seq
    };
    let (epoch, routes) = (world.epoch, world.route_revision);
    for packet in 1..=others {
        let held = admission_in(epoch, routes, world.c, next(), packet, b"held", &[]);
        assert!(world.store.apply(&held).committed_now());
    }
    let producer = world.producer;
    let admission = |seq, packet| admission_in(epoch, routes, producer, seq, packet, b"x", &[]);
    let (ended, left) = (next(), next());
    assert!(world.store.apply(&admission(ended, 1)).committed_now());
    assert!(world.store.apply(&admission(left, 2)).committed_now());

    let sink = Arc::new(Mutex::new(BTreeMap::new()));
    let profile = Arc::clone(&sink);
    world.store.install_stmt_profile(profile).expect("install");
    let release = world.release(next(), 1, ended);
    assert!(world.store.apply(&release).committed_now());
    let clear = retained_qos1_cmd(epoch, routes, producer, next(), 3, &topics[0], b"");
    assert!(world.store.apply(&clear).committed_now());
    let delete = AdminCommand::DeleteSession { session: producer };
    assert!(world.store.admin(delete).is_ok());
    world.store.clear_stmt_profile().expect("clear");

    let state = world.store.snapshot().expect("snapshot");
    let kept = 2 * usize::from(others) - 1;
    assert_eq!(state.publications.len(), kept, "nothing else ended");
    let sink = sink.lock().expect("no panic");
    let steps = |stat: &StmtProfileStat| (stat.calls, stat.vm_steps);
    sink.iter()
        .map(|(sql, stat)| (sql.clone(), steps(stat)))
        .collect()
}

/// A publication that may have ended looks for its exchange and its retained
/// message by their keys.
#[test]
fn what_ends_a_publication_does_not_read_the_others() {
    let few = steps_beside(4);
    assert!(
        few.keys()
            .any(|sql| sql.starts_with("DELETE FROM publications"))
    );
    assert_eq!(few, steps_beside(400));
}
