//! The detach of a generation from its delivery shard, recorded on real
//! threads for the trace check of MShardDetach
//! (`models/shard-detach/README.md`, "Trace check"): the test thread is
//! the coordinator, the subscriber's first connection runs on its reactor
//! thread and the delivery shard on its own; each product thread records
//! for itself and hands its records over.
use super::*;
use crate::delivery_shard::ShardTest;
use crate::model_trace::{begin_thread, finish_thread, handed};
use std::sync::mpsc;

const CLIENT: &[u8] = b"detach-sub";

/// Serves the runtime until `condition` holds, waiting between passes on
/// the coordinator's wake-up, which the transports and the shards signal.
#[track_caller]
fn served_until(runtime: &mut Runtime<'_>, condition: impl Fn(&Runtime<'_>) -> bool) {
    let deadline = Instant::now() + PATIENCE;
    loop {
        pump(runtime);
        if condition(runtime) {
            return;
        }
        assert!(Instant::now() < deadline, "the runtime never got there");
        runtime.wake.wait(Duration::from_millis(20));
    }
}

/// Every message sent to the shard before this one was handled: the
/// shard answers on its lane, which is FIFO.
fn shard_barrier(runtime: &mut Runtime<'_>) {
    let (reply, replied) = mpsc::sync_channel(1);
    runtime
        .shards
        .as_mut()
        .unwrap()
        .send_for_test(0, ShardTest::PendingInline(reply));
    replied.recv_timeout(PATIENCE).unwrap();
}

fn header(planted: &str, scope: &serde_json::Value) -> String {
    let mut scope = scope.clone();
    scope["planted"] = planted.into();
    serde_json::json!({
        "schema": crate::model_trace::SCHEMA,
        "family": "shard-detach",
        "scope": scope,
    })
    .to_string()
}

fn is_attached(line: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(line).unwrap()["action"] == "Attached"
}

/// One run: the subscriber's QoS 1 delivery is written and read; the
/// shard is held on its lane while the subscriber acknowledges it and
/// disconnects, the coordinator closes the connection, its task ends and
/// the coordinator sends the detach; the shard, released, takes the
/// detach before the acknowledgement, completes it once the finish of
/// the delivery committed, and the client's next connection is attached.
///
/// `planted`: `none`, or the defect the run carries:
/// `ignore-finish-inflight` (the shard completes the detach while the
/// finish is in flight), `detach-before-finished` (the coordinator reads
/// the task finished once it is closing, and the task sets `finished`
/// right after the detach is enqueued), `removed-before-detached` (the
/// coordinator reads the detach complete at once and removes the peer).
fn recorded(run: u64, planted: &str, name: &str) -> Vec<String> {
    let mut lines = Vec::new();
    with_runtime_layout(
        128,
        TestWriter::Sharded(NonZeroUsize::new(1).unwrap()),
        Hooks::default(),
        |runtime, directory| {
            let (first, mut subscribed) = connected(runtime, CLIENT);
            let (publisher, mut publishing) = connected(runtime, b"detach-pub");
            runtime
                .packet(first, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
                .unwrap();
            assert_eq!(
                served_frame(runtime, &mut subscribed),
                (0x90, vec![0, 1, 0, 1])
            );
            let session = runtime.peers[&first].session.unwrap();
            // The shard applied the first connection's attach.
            shard_barrier(runtime);
            if planted == "ignore-finish-inflight" {
                runtime
                    .shards
                    .as_mut()
                    .unwrap()
                    .send_for_test(0, ShardTest::IgnoreFinishInFlight);
            }
            begin_thread("coord", &["detach"]);
            let traced = runtime.peers[&first].io.outgoing_handle();
            traced.record_family(run, "detach", "io");
            traced.trace_store(directory.join("store.sqlite"));
            runtime
                .packet(publisher, 0x32, vec![0, 1, b't', 0, 1, 0, 7])
                .unwrap();
            assert_eq!(served_frame(runtime, &mut publishing), (0x40, vec![0, 1]));
            let (kind, body) = served_frame(runtime, &mut subscribed);
            assert_eq!(kind & 0xf6, 0x32, "not a QoS 1 PUBLISH: {kind:#x}");
            let packet_id = [body[3], body[4]];
            let (reached, at_hold) = mpsc::sync_channel(1);
            let (release, held) = mpsc::channel();
            runtime.shards.as_mut().unwrap().send_for_test(
                0,
                ShardTest::Hold {
                    reached,
                    release: held,
                },
            );
            at_hold.recv_timeout(PATIENCE).unwrap();
            match planted {
                "detach-before-finished" => {
                    let task = runtime.peers[&first].io.outgoing_handle();
                    let (reached, release_task) = task.plant_finished_early();
                    let wake = runtime.wake.clone();
                    runtime
                        .shards
                        .as_mut()
                        .unwrap()
                        .after_detach_enqueued(Box::new(move || {
                            // The task sets `finished` right after the
                            // enqueue of the detach.
                            reached.recv_timeout(PATIENCE).unwrap();
                            release_task.send(()).unwrap();
                            let deadline = Instant::now() + PATIENCE;
                            while !task.link_finished() {
                                assert!(Instant::now() < deadline, "the task never finished");
                                wake.wait(Duration::from_millis(20));
                            }
                        }));
                }
                "removed-before-detached" => {
                    runtime.shards.as_mut().unwrap().plant_detach_completed();
                }
                _ => {}
            }
            // The PUBACK reaches the shard's inbox before the DISCONNECT
            // reaches the coordinator: the task reads them in this order.
            subscribed
                .write_all(&[0x40, 2, packet_id[0], packet_id[1], 0xe0, 0])
                .unwrap();
            served_until(runtime, |r| {
                r.peers.get(&first).is_none_or(|peer| {
                    peer.cold
                        .as_ref()
                        .is_some_and(|cold| cold.shard_detached.is_some())
                })
            });
            release.send(()).unwrap();
            served_until(runtime, |r| !r.peers.contains_key(&first));
            // The shard completed the detach before the next connection.
            served_until(runtime, |r| {
                r.shards
                    .as_ref()
                    .unwrap()
                    .detach_completed_for_test(session)
            });
            let (second, mut resumed) = peer(runtime);
            let handle = runtime.peers[&second].io.outgoing_handle();
            handle.record_family(run, "detach", "io");
            runtime.connect(second, connect_packet(CLIENT)).unwrap();
            served_until(runtime, |r| r.session_requests.is_empty());
            let (kind, body) = served_frame(runtime, &mut resumed);
            assert_eq!((kind, &body[..2]), (0x20, &[1, 0][..]), "not resumed");
            let mut threads = Vec::new();
            let deadline = Instant::now() + PATIENCE;
            while !threads
                .iter()
                .any(|buffer: &Vec<String>| buffer.iter().any(|line| is_attached(line)))
            {
                assert!(Instant::now() < deadline, "the shard never attached");
                pump(runtime);
                shard_barrier(runtime);
                threads.extend(handed(run));
            }
            handle.record_family(0, "detach", "io");
            let owner = runtime.shards.as_ref().unwrap().owner_for_test(0).get();
            let scope = serde_json::json!({
                "shards": 1,
                "owner": owner,
                "client": String::from_utf8_lossy(CLIENT),
                "session": session.get().to_string(),
                "generations": [first.get(), second.get()],
                "packet_id": u16::from_be_bytes(packet_id),
                "transport": "tcp",
                "preserve": true,
                "run": "detach-held-shard",
                "from": "the first connection attached to its shard, before the publication",
                "to": "the shard applied the attach of the client's next connection",
                "order": "real threads: per-thread order and synchronisation edges",
            });
            lines.push(header(planted, &scope));
            lines.extend(finish_thread());
            for buffer in threads {
                lines.extend(buffer);
            }
        },
    );
    if let Some(out) = std::env::var_os("MQTTIUMD_MODEL_TRACE_DIR") {
        let path = std::path::Path::new(&out).join(name);
        std::fs::write(&path, lines.join("\n") + "\n").unwrap();
        eprintln!("trace written to {}", path.display());
    }
    lines
}

fn actions(lines: &[String], thread: &str) -> Vec<String> {
    lines[1..]
        .iter()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .filter(|row| row["thread"] == thread)
        .map(|row| row["action"].as_str().unwrap().to_owned())
        .collect()
}

/// The shard's steps of the detach and the attach, in its order; the
/// write report may be taken before or after the detach.
fn detach_steps(lines: &[String]) -> Vec<String> {
    actions(lines, "shard1")
        .into_iter()
        .filter(|action| {
            [
                "DetachTaken",
                "AckStep",
                "FinishCommit",
                "Detached",
                "Attached",
            ]
            .contains(&action.as_str())
        })
        .collect()
}

#[test]
fn detach_records_a_trace_of_the_shard_detach_family() {
    let lines = recorded(0x5d01, "none", "detach.ndjson");
    assert_eq!(
        actions(&lines, "coord"),
        [
            "IncomingTaken",
            "MarkClosing",
            "SendDetach",
            "PeerRemoved",
            "AttachRequest"
        ]
    );
    assert_eq!(
        actions(&lines, "shard1").first().map(String::as_str),
        Some("Write")
    );
    assert_eq!(
        detach_steps(&lines),
        [
            "DetachTaken",
            "AckStep",
            "FinishCommit",
            "Detached",
            "Attached"
        ]
    );
    assert_eq!(
        actions(&lines, "io").last().map(String::as_str),
        Some("IoFinish")
    );
}

#[test]
fn detach_records_the_planted_detach_before_the_finish_commits() {
    let lines = recorded(
        0x5d02,
        "ignore-finish-inflight",
        "detach-ignore-finish-inflight.ndjson",
    );
    assert_eq!(
        detach_steps(&lines),
        [
            "DetachTaken",
            "AckStep",
            "Detached",
            "FinishCommit",
            "Attached"
        ]
    );
}

#[test]
fn detach_records_the_planted_detach_before_the_task_finished() {
    let lines = recorded(
        0x5d03,
        "detach-before-finished",
        "detach-before-finished.ndjson",
    );
    assert!(observed(&lines, "SendDetach", "finished") == serde_json::json!(false));
}

#[test]
fn detach_records_the_planted_removal_before_the_detach_completed() {
    let lines = recorded(
        0x5d04,
        "removed-before-detached",
        "detach-removed-before-detached.ndjson",
    );
    assert!(observed(&lines, "PeerRemoved", "detached") == serde_json::json!(false));
}

/// The observation `key` of the record `action`.
fn observed(lines: &[String], action: &str, key: &str) -> serde_json::Value {
    lines[1..]
        .iter()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .find(|row| row["action"] == action)
        .unwrap()["obs"][key]
        .clone()
}
