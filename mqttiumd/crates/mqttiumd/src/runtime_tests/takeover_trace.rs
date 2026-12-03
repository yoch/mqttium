//! A takeover with a frame of each generation in flight, recorded on real
//! threads for the trace check of MTakeoverInFlight
//! (`models/takeover/README.md`, "Trace check"): the test thread is the
//! core (the single owner's runtime), each connection's task runs on its
//! reactor thread, which records for itself and hands its records over at
//! `retire`.
use super::*;
use crate::model_trace::{Actor, Cause, Record, begin_thread, emit_in, finish_thread, handed};

const CLIENT: &[u8] = b"take-sub";

/// Serves the runtime until `condition` holds, waiting between passes on
/// the core's wake-up, which the transports and the writer signal.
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

/// The frame of `generation` in the core's table, as a record names it.
fn frame_of(runtime: &Runtime<'_>, generation: ConnectionGeneration) -> Option<String> {
    runtime
        .frames
        .iter()
        .find(|(_, frame)| frame.connection.generation == generation)
        .map(|(effect, frame)| {
            format!(
                "{}@{}:{}",
                crate::model_trace::effect(effect),
                frame.connection.session.get(),
                generation.get()
            )
        })
}

/// The frames of `generation` in the core's table: the new connection's
/// CONNACK and the delivery queued again.
fn frames_of(runtime: &Runtime<'_>, generation: ConnectionGeneration) -> usize {
    runtime
        .frames
        .iter()
        .filter(|(_, frame)| frame.connection.generation == generation)
        .count()
}

/// The inputs naming `generation` that wait for the owner.
fn queued_for(runtime: &Runtime<'_>, generation: ConnectionGeneration) -> usize {
    runtime
        .inputs
        .iter()
        .chain(runtime.closing_inputs.iter())
        .chain(runtime.terminal_inputs.iter())
        .filter(|input| input_connection(input) == Some(generation))
        .count()
}

/// One run: the old connection's output held, the core queues a PUBLISH
/// on it; the client connects again (MQTT 3.1.1), the takeover closes the
/// old connection, whose task ends, seals the frame and fails it; the
/// core collects the failure, finishes the close and opens the new
/// connection, whose output is held too; the owner binds it and the core
/// queues the delivery again on it; the client disconnects, the core
/// closes the new connection, its task fails that frame, and the core
/// reads both tasks' end and the settled state.
fn recorded(run: u64, planted: bool, name: &str) -> Vec<String> {
    let mut lines = Vec::new();
    with_runtime(128, |runtime, _| {
        let (old, mut subscribed) = connected_version(runtime, CLIENT, codec::Version::V311);
        let (publisher, mut publishing) = connected(runtime, b"take-pub");
        runtime
            .packet(old, 0x82, vec![0, 1, 0, 1, b't', 1])
            .unwrap();
        assert_eq!(
            served_frame(runtime, &mut subscribed),
            (0x90, vec![0, 1, 1])
        );
        let session = runtime.peers[&old].session.unwrap();
        // The SUBACK's receipt collected: the core has no frame of the old
        // connection when the run starts.
        served_until(runtime, |r| frame_of(r, old).is_none());
        begin_thread("core", &["takeover-core"]);
        let old_handle = runtime.peers[&old].io.outgoing_handle();
        old_handle.record_family(run, "takeover", "old");
        if planted {
            old_handle.plant_record_first();
        }
        runtime.peers[&old].io.hold_output(true);
        runtime
            .packet(publisher, 0x32, vec![0, 1, b't', 0, 1, 0, 7])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut publishing), (0x40, vec![0, 1]));
        served_until(runtime, |r| frame_of(r, old).is_some());
        let (new, mut taking) = peer(runtime);
        let new_handle = runtime.peers[&new].io.outgoing_handle();
        new_handle.record_family(run, "takeover", "new");
        runtime.peers[&new].io.hold_output(true);
        runtime.takeover_trace = Some(TakeoverTrace {
            session,
            old,
            new,
            bound: Some(old),
            close_failed: 0,
        });
        runtime
            .connect(
                new,
                codec::Connect {
                    version: codec::Version::V311,
                    ..connect_packet(CLIENT)
                },
            )
            .unwrap();
        served_until(runtime, |r| {
            !r.peers.contains_key(&old)
                && r.owner.connection_of(session) == Some(new)
                && frames_of(r, new) == 2
        });
        taking.write_all(&[0xe0, 0]).unwrap();
        served_until(runtime, |r| {
            !r.peers.contains_key(&new)
                && old_handle.link_finished()
                && new_handle.link_finished()
                && queued_for(r, old) == 0
                && queued_for(r, new) == 0
        });
        // `retire` hands each task's records over before it signals.
        let mut tasks: Vec<Vec<String>> = Vec::new();
        let deadline = Instant::now() + PATIENCE;
        while tasks.len() < 2 {
            assert!(
                Instant::now() < deadline,
                "a task never handed its records over"
            );
            tasks.extend(handed(run));
            if tasks.len() < 2 {
                runtime.wake.wait(Duration::from_millis(20));
            }
        }
        for (role, handle) in [("old", &old_handle), ("new", &new_handle)] {
            let finished = handle.link_finished();
            emit_in("takeover-core", || {
                Record::new(
                    Actor::Thread,
                    "Finished",
                    serde_json::json!({ "conn": role, "finished": finished }),
                )
                .recv(Cause::Named(format!("finished:{role}")))
            });
        }
        let peers = [old, new]
            .iter()
            .filter(|g| runtime.peers.contains_key(g))
            .count();
        let inputs = queued_for(runtime, old) + queued_for(runtime, new);
        let bound = match runtime.owner.connection_of(session) {
            Some(g) if g == old => "old",
            Some(g) if g == new => "new",
            Some(_) => "other",
            None => "none",
        };
        emit_in("takeover-core", || {
            Record::new(
                Actor::Thread,
                "Settled",
                serde_json::json!({ "peers": peers, "inputs": inputs, "bound": bound }),
            )
        });
        runtime.takeover_trace = None;
        let scope = serde_json::json!({
            "client": String::from_utf8_lossy(CLIENT),
            "session": session.get().to_string(),
            "owner": 0,
            "generations": [old.get(), new.get()],
            "num_old": 1,
            "num_new": 2,
            "out_slots": net::OUTPUT_SLOTS,
            "written_cap": net::WRITTEN_SLOTS,
            "preserve": true,
            "deferred": false,
            "version": "3.1.1",
            "transport": "tcp",
            "run": "takeover-held-output",
            "planted": if planted { "record-before-shutdown" } else { "none" },
            "from": "the old connection subscribed, its output held, before the publication",
            "to": "the core read both tasks' end and the settled state",
            "order": "real threads: per-thread order and synchronisation edges",
        });
        lines.push(
            serde_json::json!({
                "schema": crate::model_trace::SCHEMA,
                "family": "takeover",
                "scope": scope,
            })
            .to_string(),
        );
        lines.extend(finish_thread());
        for buffer in tasks {
            lines.extend(buffer);
        }
    });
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

#[test]
fn takeover_records_a_trace_of_the_takeover_family() {
    let lines = recorded(0x7a01, false, "takeover.ndjson");
    for task in ["old", "new"] {
        assert_eq!(actions(&lines, task), ["End", "Seal", "Publish", "Flag"]);
    }
    let core = actions(&lines, "core");
    assert_eq!(core.first().map(String::as_str), Some("Submit"));
    assert_eq!(core.last().map(String::as_str), Some("Settled"));
}

#[test]
fn takeover_records_the_planted_record_before_the_shutdown() {
    let lines = recorded(0x7a02, true, "takeover-record-before-shutdown.ndjson");
    let core = actions(&lines, "core");
    let stop = core
        .iter()
        .position(|action| action == "StopRecord")
        .unwrap();
    assert_eq!(
        core[stop..stop + 3],
        ["StopRecord", "StopCancel", "StopShut"]
    );
}
