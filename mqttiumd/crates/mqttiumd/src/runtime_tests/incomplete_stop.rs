//! A clean stop whose session stop bound expires, and what the next start
//! finds on the same store.
//!
//! The writer of the durable store takes no turn (`TurnGate`) while the
//! detaches of forty sessions fill the lifecycle window and the sessions
//! of the cases end behind them. The stop's session bound then expires with
//! their ends not submitted: the runtime reports `shutdown_incomplete` and
//! gives them up. The writer drains what it was given, as the executable's
//! writer does once the runtime gives up, and the store is opened again.
use super::*;

const EXPIRY: SessionExpiry = SessionExpiry::After(600);

/// A connection that sends `connect`, its CONNACK read, and its session.
fn open(
    runtime: &mut Runtime<'_>,
    connect: codec::Connect,
) -> (ConnectionGeneration, TcpStream, SessionId) {
    let client = connect.client_id.clone();
    let (generation, mut stream) = peer(runtime);
    runtime.connect(generation, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut stream).0, 0x20);
    let id = runtime.sessions[client.as_slice()].id;
    (generation, stream, id)
}

fn with_expiry(client: &[u8], expiry: SessionExpiry) -> codec::Connect {
    let mut connect = connect_packet(client);
    connect.expiry = expiry;
    connect
}

/// The client ends its connection with a DISCONNECT of `body`, and the
/// broker closes it.
fn disconnect(runtime: &mut Runtime<'_>, generation: ConnectionGeneration, body: Vec<u8>) {
    runtime.packet(generation, 0xe0, body).unwrap();
    until(runtime, |r| !r.peers.contains_key(&generation));
}

fn state(directory: &Path) -> mqttiumd_store_api::DurableState {
    mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap()
}

/// The Will publications the store committed.
fn published_wills(directory: &Path) -> usize {
    state(directory)
        .operations
        .values()
        .filter(|row| {
            matches!(
                row.decision,
                mqttiumd_store_api::Decision::Committed(CommitFacts::WillPublished { .. })
            )
        })
        .count()
}

/// The sessions of the cases.
struct Cases {
    /// Holds two QoS 1 messages; it acknowledges the first while the writer
    /// is held, and is closed by the stop.
    queued: SessionId,
    /// Expiry 600 s, a DISCONNECT without property.
    detached: SessionId,
    /// Expiry 600 s, a DISCONNECT that lowers it to 0.
    lowered: SessionId,
    /// A session that ends at disconnect.
    ending: SessionId,
    /// Expiry 600 s and a Will, a normal DISCONNECT (0x00).
    willed: SessionId,
    /// The fillers whose detach was in flight when the writer was held.
    submitted: Vec<SessionId>,
    /// The fillers whose detach waited behind them.
    waiting: Vec<SessionId>,
}

#[test]
fn an_incomplete_clean_stop_leaves_the_ends_it_did_not_submit_to_the_next_start() {
    let directory = Directory::new();
    let gate = Arc::new(TurnGate::default());
    let mut cases = None;
    with_runtime_at(
        &directory.0,
        128,
        128,
        TestWriter::DurableGated(Arc::clone(&gate)),
        Hooks::default(),
        |runtime, directory| {
            let (publisher, mut publisher_stream, _) = open(runtime, connect_packet(b"publisher"));
            let (subscriber, mut queued_stream, queued) =
                open(runtime, with_expiry(b"queued", EXPIRY));
            runtime
                .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
                .unwrap();
            assert_eq!(served_frame(runtime, &mut queued_stream).0, 0x90);
            for id in 1..=2u8 {
                runtime
                    .packet(publisher, 0x32, vec![0, 1, b't', 0, id, 0, b'm', id])
                    .unwrap();
                assert_eq!(served_frame(runtime, &mut publisher_stream).0, 0x40);
            }
            let first = served_frame(runtime, &mut queued_stream);
            let second = served_frame(runtime, &mut queued_stream);
            assert_eq!((first.0, second.0), (0x32, 0x32), "{first:?} {second:?}");
            runtime.limits.closing_inputs *= 4;
            let fillers: Vec<_> = (0..40)
                .map(|n| {
                    open(
                        runtime,
                        with_expiry(format!("filler-{n:02}").as_bytes(), EXPIRY),
                    )
                })
                .collect();
            let (detaching, _detached_stream, detached) =
                open(runtime, with_expiry(b"detached", EXPIRY));
            let (lowering, _lowered_stream, lowered) =
                open(runtime, with_expiry(b"lowered", EXPIRY));
            let (end, _ending_stream, ending) =
                open(runtime, with_expiry(b"ending", SessionExpiry::OnDisconnect));
            let (willing, _willed_stream, willed) = open(runtime, will_connect(b"willed", EXPIRY));
            until(runtime, |r| {
                r.owner.outbox_is_empty() && r.inflight.is_empty()
            });

            gate.close();
            for (generation, _, _) in &fillers {
                disconnect(runtime, *generation, Vec::new());
            }
            for _ in 0..50 {
                pump(runtime);
            }
            let in_flight = runtime.lifecycle_inflight.len();
            assert!(
                (1..fillers.len()).contains(&in_flight),
                "the window holds some detaches: {in_flight}"
            );
            // The subscriber acknowledges the first message: a business
            // write the writer is given and holds.
            runtime
                .packet(subscriber, 0x40, first.1[3..5].to_vec())
                .unwrap();
            disconnect(runtime, detaching, Vec::new());
            disconnect(runtime, lowering, vec![0, 5, 0x11, 0, 0, 0, 0]);
            disconnect(runtime, end, Vec::new());
            disconnect(runtime, willing, Vec::new());
            for _ in 0..50 {
                pump(runtime);
            }
            assert_eq!(runtime.lifecycle_inflight.len(), in_flight);

            let stopped = runtime.shutdown_within(Duration::from_millis(500));
            gate.free();
            assert!(
                stopped
                    .as_ref()
                    .is_err_and(|failure| failure.code == "shutdown_incomplete"),
                "{stopped:?}"
            );
            let journal: Vec<serde_json::Value> =
                super::journal_file_text(directory.join("events.jsonl"))
                    .lines()
                    .filter_map(|line| serde_json::from_str(line).ok())
                    .collect();
            let incomplete: Vec<_> = journal
                .iter()
                .filter(|e| e["kind"] == "shutdown_incomplete")
                .collect();
            // Given up: the waiting fillers, three of the four cases and the
            // close of the subscriber. The end of the zero-expiry session is
            // not one of them: a stop does not ask for it, since the next
            // start erases that session by itself. In flight: the window and
            // the acknowledgement.
            let waiting = fillers.len() - in_flight;
            assert_eq!(incomplete.len(), 1, "{incomplete:?}");
            let details = &incomplete[0]["details"];
            assert_eq!(details["code"], "pending_or_unknown");
            assert_eq!(details["closing_inputs"], waiting + 4, "{details}");
            assert_eq!(details["in_flight"], in_flight + 1, "{details}");
            // The event schema names each of these details, and no other.
            let schema = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../contracts/schema/v1/product-event.schema.json");
            let schema: serde_json::Value =
                serde_json::from_slice(&std::fs::read(schema).unwrap()).unwrap();
            let rules = schema["allOf"].as_array().unwrap();
            let named = rules
                .iter()
                .find(|r| r["if"]["properties"]["kind"]["const"] == "shutdown_incomplete")
                .map(|r| &r["then"]["properties"]["details"]["properties"])
                .unwrap();
            let names = |v: &serde_json::Value| -> Vec<String> {
                v.as_object().unwrap().keys().cloned().collect()
            };
            assert_eq!(names(details), names(named));
            cases = Some(Cases {
                queued,
                detached,
                lowered,
                ending,
                willed,
                submitted: fillers[..in_flight].iter().map(|f| f.2).collect(),
                waiting: fillers[in_flight..].iter().map(|f| f.2).collect(),
            });
        },
    );
    let cases = cases.unwrap();

    // On disk after the stop: what the writer was given is committed, the
    // acknowledgement and the detaches in flight; nothing given up is.
    let stopped = state(&directory.0);
    let detached_at = |state: &mqttiumd_store_api::DurableState, id: &SessionId| {
        state.sessions[id].detached.and_then(|d| d.deadline)
    };
    for id in &cases.submitted {
        assert!(detached_at(&stopped, id).is_some(), "{id:?}");
    }
    let committed_deadline = cases
        .submitted
        .iter()
        .filter_map(|id| detached_at(&stopped, id))
        .max()
        .unwrap();
    let given_up = [
        cases.queued,
        cases.detached,
        cases.lowered,
        cases.ending,
        cases.willed,
    ];
    for id in cases.waiting.iter().chain(&given_up) {
        let session = &stopped.sessions[id];
        assert!(
            session.opened_by.is_some() && session.detached.is_none(),
            "{id:?}: {session:?}"
        );
    }
    assert_eq!(stopped.sessions[&cases.lowered].expiry, EXPIRY);
    assert_eq!(
        stopped.sessions[&cases.ending].expiry,
        SessionExpiry::OnDisconnect
    );
    // Only the second message is still owed: the acknowledgement of the
    // first was given to the writer before the stop and was committed.
    let owed: Vec<_> = stopped
        .obligations
        .iter()
        .filter(|(_, o)| o.target == cases.queued)
        .map(|(delivery, _)| *delivery)
        .collect();
    assert_eq!(owed.len(), 1, "{:?}", stopped.obligations);
    assert!(
        stopped.outbound.contains_key(&owed[0]),
        "claimed, sent once"
    );
    let wills: Vec<_> = stopped
        .wills
        .values()
        .map(|w| (w.session, w.state))
        .collect();
    assert_eq!(
        wills,
        [(cases.willed, mqttiumd_contract::will::WillState::Armed)]
    );
    assert_eq!(published_wills(&directory.0), 0);

    with_runtime_at(
        &directory.0,
        128,
        128,
        TestWriter::Single(Arc::new(crate::session_time::SystemClock::new().unwrap())),
        Hooks::default(),
        |runtime, directory| {
            // The opening detaches every attached session at one instant of
            // the restarted session clock, which continues from the durable
            // one: a session given up is detached from there, not from the
            // instant its client disconnected.
            let reopened = state(directory);
            assert!(!reopened.sessions.contains_key(&cases.ending), "erased");
            let restarted = detached_at(&reopened, &cases.detached).expect("detached");
            assert!(restarted >= committed_deadline);
            for id in cases
                .waiting
                .iter()
                .chain(&given_up)
                .filter(|id| **id != cases.ending)
            {
                assert_eq!(detached_at(&reopened, id), Some(restarted), "{id:?}");
            }
            for id in &cases.submitted {
                assert_eq!(detached_at(&reopened, id), detached_at(&stopped, id));
            }
            // The DISCONNECT that lowered the expiry to 0 was lost with it.
            assert_eq!(reopened.sessions[&cases.lowered].expiry, EXPIRY);

            // The Will a normal DISCONNECT cancelled is published, once.
            // This is the documented durability boundary of the end of a
            // session (its end and the cancellation are one transaction, an
            // Armed Will that survives becomes Pending at the next opening),
            // reached here by a clean stop that reports itself incomplete.
            // A stop made to commit the ends before it gives up would change
            // `Runtime::shutdown_sessions`, its deadline branch, alone.
            let deadline = Instant::now() + PATIENCE;
            while published_wills(directory) == 0 && Instant::now() < deadline {
                pump(runtime);
                thread::sleep(Duration::from_millis(1));
            }
            for _ in 0..100 {
                pump(runtime);
            }
            assert_eq!(published_wills(directory), 1);
            assert!(state(directory).wills.is_empty());

            // The message still owed is sent again, marked as a redelivery;
            // the acknowledged one is not.
            let (_, mut stream, _) = open(runtime, with_expiry(b"queued", EXPIRY));
            assert_eq!(
                served_frame(runtime, &mut stream),
                (0x3a, vec![0, 1, b't', 0, 2, 0, b'm', 2])
            );
            // The client is still connected and nothing came between: the
            // answer to a PINGREQ is the very next frame.
            stream.write_all(&[0xc0, 0]).unwrap();
            assert_eq!(served_frame(runtime, &mut stream), (0xd0, Vec::new()));
            // The delivery is the one owed before the stop: its obligation
            // and its claim, under the same packet identifier.
            let resent = state(directory);
            assert!(resent.obligations.contains_key(&owed[0]), "still owed");
            assert_eq!(
                resent.outbound.get(&owed[0]).map(|claim| claim.packet_id),
                stopped.outbound.get(&owed[0]).map(|claim| claim.packet_id),
            );
        },
    );
}
