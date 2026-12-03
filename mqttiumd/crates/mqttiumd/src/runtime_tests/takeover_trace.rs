//! A takeover with frames of each generation in flight, recorded on real
//! threads for the trace check of MTakeoverInFlight
//! (`models/takeover/README.md`, "Trace check"): the test thread is the
//! core (the single owner's runtime), each connection's task runs on its
//! reactor thread, which records for itself and hands its records over at
//! `retire`.
use super::*;
use crate::model_trace::{Actor, Record, begin_thread, emit_in, finish_thread, handed};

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

/// Serves the runtime until the client holds at least `bytes` bytes it
/// has not read, which it leaves unread.
#[track_caller]
fn served_until_held(runtime: &mut Runtime<'_>, client: &TcpStream, bytes: usize) {
    let deadline = Instant::now() + PATIENCE;
    let mut buffer = vec![0u8; bytes];
    client
        .set_read_timeout(Some(Duration::from_millis(2)))
        .unwrap();
    loop {
        match client.peek(&mut buffer) {
            Ok(held) if held >= bytes => break,
            Ok(0) => panic!("the peer closed"),
            Ok(_) => {}
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            Err(err) => panic!("peek failed: {err:?}"),
        }
        assert!(Instant::now() < deadline, "the bytes never arrived");
        pump(runtime);
    }
    client.set_read_timeout(Some(PATIENCE)).unwrap();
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
/// CONNACK and the deliveries queued again.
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

/// A connection whose socket's send buffer and whose client's receive
/// buffer are at their minimum: a frame of some ten kilobytes is written
/// in part while the client does not read.
fn small_peer(runtime: &mut Runtime<'_>) -> (ConnectionGeneration, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let client = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None).unwrap();
    client.set_recv_buffer_size(1).unwrap();
    client
        .connect(&listener.local_addr().unwrap().into())
        .unwrap();
    let client: TcpStream = client.into();
    client.set_read_timeout(Some(PATIENCE)).unwrap();
    let (socket, _) = listener.accept().unwrap();
    socket2::SockRef::from(&socket)
        .set_send_buffer_size(1)
        .unwrap();
    peer_on(runtime, client, socket)
}

/// The two runs of the family.
#[derive(Clone, Copy, PartialEq)]
enum Run {
    /// Every frame held in its queue (`hold_output`) until the close.
    HeldOutput,
    /// The old connection's task wrote one frame and is writing the next
    /// when the takeover closes it.
    WriteInProgress,
}

/// One run. `HeldOutput`: the old connection's output held, the core
/// queues a PUBLISH on it. `WriteInProgress`: the old connection's client
/// reads nothing; the core queues a PUBLISH, which the task writes whole
/// and reports, the core collects its Complete, then a PUBLISH larger
/// than what both sockets buffer, which the task takes, checks and writes
/// in part. Then the client connects again (MQTT 3.1.1), the takeover
/// closes the old connection, whose task ends, seals and fails what it
/// holds; the core collects the failure, finishes the close and opens the
/// new connection, whose output is held; the owner binds it and the core
/// queues the CONNACK and the deliveries again on it; the client
/// disconnects, the core closes the new connection, its task fails those
/// frames, and the core reads both tasks' end and the settled state.
fn recorded(run: u64, kind: Run, planted: bool, name: &str) -> Vec<String> {
    let mut lines = Vec::new();
    with_runtime(128, |runtime, _| {
        let (old, mut subscribed) = if kind == Run::HeldOutput {
            connected_version(runtime, CLIENT, codec::Version::V311)
        } else {
            let (old, mut client) = small_peer(runtime);
            runtime
                .connect(
                    old,
                    codec::Connect {
                        version: codec::Version::V311,
                        ..connect_packet(CLIENT)
                    },
                )
                .unwrap();
            served_until(runtime, |r| r.session_requests.is_empty());
            assert_eq!(read_frame(&mut client).0, 0x20);
            (old, client)
        };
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
        // The connection that takes the session over, its output held: its
        // CONNACK comes later.
        let (new, mut taking) = peer(runtime);
        let new_handle = runtime.peers[&new].io.outgoing_handle();
        new_handle.record_family(run, "takeover", "new");
        runtime.peers[&new].io.hold_output(true);
        runtime.takeover_trace = Some(TakeoverTrace::new(
            session,
            old,
            new,
            [old_handle.clone(), new_handle.clone()],
        ));
        let num_old = match kind {
            Run::HeldOutput => {
                runtime.peers[&old].io.hold_output(true);
                runtime
                    .packet(publisher, 0x32, vec![0, 1, b't', 0, 1, 0, 7])
                    .unwrap();
                assert_eq!(served_frame(runtime, &mut publishing), (0x40, vec![0, 1]));
                served_until(runtime, |r| frame_of(r, old).is_some());
                1
            }
            Run::WriteInProgress => {
                // PUBLISH 1, eight bytes: written whole, its Complete
                // collected while the client reads nothing.
                runtime
                    .packet(publisher, 0x32, vec![0, 1, b't', 0, 1, 0, 7])
                    .unwrap();
                assert_eq!(served_frame(runtime, &mut publishing), (0x40, vec![0, 1]));
                served_until_held(runtime, &subscribed, 8);
                served_until(runtime, |r| frame_of(r, old).is_none());
                // PUBLISH 2: its first bytes reach the client, the rest
                // waits for room that never comes.
                let mut body = vec![0, 1, b't', 0, 2, 0];
                body.extend(std::iter::repeat_n(0x5a, 60_000));
                runtime.packet(publisher, 0x32, body).unwrap();
                assert_eq!(served_frame(runtime, &mut publishing), (0x40, vec![0, 2]));
                served_until_held(runtime, &subscribed, 9);
                assert!(frame_of(runtime, old).is_some(), "PUBLISH 2 written whole");
                2
            }
        };
        runtime
            .connect(
                new,
                codec::Connect {
                    version: codec::Version::V311,
                    ..connect_packet(CLIENT)
                },
            )
            .unwrap();
        let num_new = 1 + num_old;
        served_until(runtime, |r| {
            !r.peers.contains_key(&old)
                && r.owner.connection_of(session) == Some(new)
                && frames_of(r, new) == num_new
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
        let (run_name, from) = match kind {
            Run::HeldOutput => (
                "takeover-held-output",
                "the old connection subscribed, its output held, before the publication",
            ),
            Run::WriteInProgress => (
                "takeover-write-in-progress",
                "the old connection subscribed on minimal socket buffers, its client reading nothing, before the publications",
            ),
        };
        let scope = serde_json::json!({
            "client": String::from_utf8_lossy(CLIENT),
            "session": session.get().to_string(),
            "owner": 0,
            "generations": [old.get(), new.get()],
            "num_old": num_old,
            "num_new": num_new,
            "out_slots": net::OUTPUT_SLOTS,
            "written_cap": net::WRITTEN_SLOTS,
            "preserve": true,
            "deferred": false,
            "version": "3.1.1",
            "transport": "tcp",
            "run": run_name,
            "planted": if planted { "record-before-shutdown" } else { "none" },
            "from": from,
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
    let lines = recorded(0x7a01, Run::HeldOutput, false, "takeover.ndjson");
    for task in ["old", "new"] {
        assert_eq!(actions(&lines, task), ["End", "Seal", "Publish", "Flag"]);
    }
    let core = actions(&lines, "core");
    assert_eq!(core.first().map(String::as_str), Some("Submit"));
    assert_eq!(core.last().map(String::as_str), Some("Settled"));
}

#[test]
fn takeover_records_the_planted_record_before_the_shutdown() {
    let lines = recorded(
        0x7a02,
        Run::HeldOutput,
        true,
        "takeover-record-before-shutdown.ndjson",
    );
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

#[test]
fn takeover_records_a_trace_of_a_write_in_progress() {
    let lines = recorded(
        0x7a03,
        Run::WriteInProgress,
        false,
        "takeover-write-in-progress.ndjson",
    );
    assert_eq!(
        actions(&lines, "old"),
        [
            "Take", "Check", "Write", "Report", "Take", "Check", "End", "Seal", "Publish", "Flag"
        ]
    );
    assert_eq!(actions(&lines, "new"), ["End", "Seal", "Publish", "Flag"]);
}

/// A ConnectionClosed the core queues for a connection of the run whose
/// peer `finish_close` did not remove (a late open answer, for one) is
/// not the close of the model and records nothing.
#[test]
fn takeover_records_no_close_without_the_removal_of_its_peer() {
    with_runtime(128, |runtime, _| {
        let (old, _client) = connected_version(runtime, CLIENT, codec::Version::V311);
        let session = runtime.peers[&old].session.unwrap();
        let (new, _taking) = peer(runtime);
        let handles = [
            runtime.peers[&old].io.outgoing_handle(),
            runtime.peers[&new].io.outgoing_handle(),
        ];
        handles[0].record_family(0x7a04, "takeover", "old");
        handles[1].record_family(0x7a04, "takeover", "new");
        runtime.takeover_trace = Some(TakeoverTrace::new(session, old, new, handles));
        begin_thread("core", &["takeover-core"]);
        runtime
            .queue(Input::ConnectionClosed { connection: new })
            .unwrap();
        let lines = finish_thread();
        runtime.takeover_trace = None;
        assert!(
            !lines.iter().any(|line| line.contains("FinishClose")),
            "{lines:?}"
        );
    });
}
