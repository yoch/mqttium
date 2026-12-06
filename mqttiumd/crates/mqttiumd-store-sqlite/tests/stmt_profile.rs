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
    INCARNATION, TOPIC, World, fixture_limits, operation_id, publication_id,
};
use mqttiumd_store_api::{DurableStore, Limits};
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
        payload_bytes: PayloadBytes::new(1 << 20),
        references: References::new(100_000),
        exchange_slots: ExchangeSlots::new(1_024),
        receipt_slots: ReceiptSlots::new(100_000),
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
