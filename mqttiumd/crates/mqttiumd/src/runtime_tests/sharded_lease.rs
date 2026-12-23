//! The inline-claim lease of a sharded session, against the runtime: what
//! the subscriber receives, and whether the coordinator may claim inline
//! again. Model: `models/inline-lease`.
use super::*;

fn sharded(hooks: Hooks, test: impl FnOnce(&mut Runtime<'_>, &Path)) {
    with_runtime_layout(
        128,
        TestWriter::Sharded(NonZeroUsize::new(2).unwrap()),
        hooks,
        test,
    );
}

/// Serves the runtime until the lease of `session` lets the coordinator
/// reserve, or `within` has passed; tells which.
fn eligible_within(runtime: &mut Runtime<'_>, session: SessionId, within: Duration) -> bool {
    let deadline = Instant::now() + within;
    loop {
        if runtime.shards.as_ref().unwrap().lease_is_eligible(session) {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        pump(runtime);
        thread::sleep(Duration::from_millis(1));
    }
}

/// A connected client without a Keep Alive. A publication whose answer is
/// unknown waits for its resolution, ten seconds of real time
/// (`resolution_delay`), which leaves the two clients silent for longer
/// than a loaded machine keeps within the 15 s of a Keep Alive of 10 s.
fn quiet(runtime: &mut Runtime<'_>, client_id: &[u8]) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut client) = peer(runtime);
    runtime
        .connect(
            generation,
            codec::Connect {
                keep_alive: 0,
                ..connect_packet(client_id)
            },
        )
        .unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut client).0, 0x20);
    (generation, client)
}

/// A subscriber of `t` at QoS 1, whose lease the coordinator may reserve
/// from, and a publisher.
fn subscribed_pair(
    runtime: &mut Runtime<'_>,
) -> (SessionId, TcpStream, ConnectionGeneration, TcpStream) {
    let (subscriber, mut subscribed) = quiet(runtime, b"lease-subscriber");
    let (publisher, publishing) = quiet(runtime, b"lease-publisher");
    runtime
        .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
        .unwrap();
    assert_eq!(
        served_frame(runtime, &mut subscribed),
        (0x90, vec![0, 1, 0, 1])
    );
    let session = runtime.peers[&subscriber].session.unwrap();
    assert!(
        eligible_within(runtime, session, PATIENCE),
        "the shard never published the lease of the subscriber"
    );
    (session, subscribed, publisher, publishing)
}

/// A PUBLISH of `t` at QoS 1 with one byte of payload.
fn publication(packet_id: u8, payload: u8) -> Vec<u8> {
    vec![0, 1, b't', 0, packet_id, 0, payload]
}

/// What the subscriber reads, as (first byte, payload byte), each PUBLISH
/// acknowledged, while `serve` turns the runtime; until `done` holds of
/// the frames read, the connection ends, or `within` has passed.
fn read_acknowledging(
    runtime: &mut Runtime<'_>,
    subscribed: &mut TcpStream,
    within: Duration,
    serve: fn(&mut Runtime<'_>),
    done: impl Fn(&[(u8, u8)]) -> bool,
) -> Vec<(u8, u8)> {
    let deadline = Instant::now() + within;
    let mut read = Vec::new();
    let mut first = [0u8; 1];
    while !done(&read) && Instant::now() < deadline {
        serve(runtime);
        subscribed
            .set_read_timeout(Some(Duration::from_millis(2)))
            .unwrap();
        match subscribed.peek(&mut first) {
            Ok(0) => break,
            Ok(_) => {
                subscribed.set_read_timeout(Some(PATIENCE)).unwrap();
                let (kind, body) = read_frame(subscribed);
                read.push((kind, *body.last().unwrap_or(&0)));
                if kind & 0xf0 == 0x30 {
                    subscribed.write_all(&[0x40, 2, body[3], body[4]]).unwrap();
                }
            }
            Err(_) => {}
        }
    }
    read
}

#[cfg(feature = "test-hooks")]
fn turn(runtime: &mut Runtime<'_>) {
    runtime.turn_at(Instant::now()).unwrap();
}

/// Whether the writer withheld an answer (`hold-admission-result`): the
/// hold is read when the store answers, not when the command is sent.
#[cfg(feature = "test-hooks")]
fn withheld(directory: &Path) -> bool {
    super::journal_file_text(directory.join("events.jsonl"))
        .lines()
        .any(|line| line.contains("\"store_result_held\""))
}

#[cfg(feature = "test-hooks")]
fn resolved(directory: &Path) -> bool {
    super::journal_file_text(directory.join("events.jsonl"))
        .lines()
        .any(|line| line.contains("\"store_resolved\""))
}

/// The last store results and frames of the journal, newest last.
#[cfg(feature = "test-hooks")]
fn last_results_and_frames(directory: &Path) -> Vec<String> {
    let journal = super::journal_file_text(directory.join("events.jsonl"));
    let mut lines: Vec<String> = journal
        .lines()
        .filter(|line| {
            [
                "\"store_result\"",
                "\"store_resolved\"",
                "\"frame_queued\"",
                "\"delivery_discarded\"",
            ]
            .iter()
            .any(|event| line.contains(event))
        })
        .map(str::to_owned)
        .collect();
    let keep = lines.len().saturating_sub(8);
    lines.drain(..keep);
    lines
}

/// The payloads of the PUBLISH packets read.
fn payloads(read: &[(u8, u8)]) -> Vec<u8> {
    read.iter()
        .filter(|(kind, _)| kind & 0xf0 == 0x30)
        .map(|&(_, payload)| payload)
        .collect()
}

/// A publication admitted without an inline claim leaves the lease
/// eligible again once its delivery is done: the step of its commit marks
/// the lease dirty after the notification sent when the store answered,
/// and that mark must reach the shard. Here Receive Maximum 8 gives the
/// lease room for 16 claims, and the 17th publication is stored.
#[test]
fn a_lease_is_eligible_again_after_a_publication_admitted_without_claim() {
    sharded(Hooks::default(), |runtime, _| {
        let (session, mut subscribed, publisher, mut publishing) = subscribed_pair(runtime);
        for id in 1..=17u8 {
            runtime
                .packet(publisher, 0x32, publication(id, id))
                .unwrap();
            assert_eq!(served_frame(runtime, &mut publishing), (0x40, vec![0, id]));
        }
        let read = read_acknowledging(runtime, &mut subscribed, PATIENCE, pump, |read| {
            read.len() == 17
        });
        assert_eq!(payloads(&read), (1..=17).collect::<Vec<_>>());
        assert!(
            eligible_within(runtime, session, PATIENCE),
            "the lease stays ineligible once a publication was admitted without a claim"
        );
    });
}

/// A publication stored for the subscriber, whose admission answer is
/// unknown, is delivered once the resolution commits it. The resolution
/// names no target: the coordinator notifies the shard after the step.
#[cfg(feature = "test-hooks")]
#[test]
fn a_stored_publication_committed_by_a_resolution_is_delivered() {
    let controls = Directory::new();
    let hold = controls.0.join("hold-admission-result");
    let hooks = Hooks {
        directory: Some(controls.0.clone()),
        pause: vec![],
    };
    sharded(hooks, |runtime, directory| {
        let (_, mut subscribed, publisher, _publishing) = subscribed_pair(runtime);
        std::fs::write(&hold, []).unwrap();
        // A retained publication is always stored for its subscribers.
        runtime
            .packet(publisher, 0x33, publication(7, b'R'))
            .unwrap();
        let read = read_acknowledging(
            runtime,
            &mut subscribed,
            Duration::from_millis(400),
            pump,
            |read| !read.is_empty(),
        );
        assert!(
            read.is_empty(),
            "delivered before its admission was known: {read:?}"
        );
        std::fs::remove_file(&hold).unwrap();
        let read = read_acknowledging(runtime, &mut subscribed, PATIENCE, turn, |read| {
            !read.is_empty()
        });
        assert!(resolved(directory), "the admission was never resolved");
        assert_eq!(
            payloads(&read),
            b"R",
            "the publication committed by the resolution was not delivered"
        );
    });
}

/// The subscriber receives the publications of one publisher in the order
/// of their admission, also when the answer to the first is unknown while
/// the second, claimed inline, commits.
#[cfg(feature = "test-hooks")]
#[test]
fn an_inline_claim_does_not_overtake_one_whose_outcome_is_unknown() {
    let controls = Directory::new();
    let hold = controls.0.join("hold-admission-result");
    let hooks = Hooks {
        directory: Some(controls.0.clone()),
        pause: vec![],
    };
    sharded(hooks, |runtime, directory| {
        let (_, mut subscribed, publisher, _publishing) = subscribed_pair(runtime);
        std::fs::write(&hold, []).unwrap();
        runtime
            .packet(publisher, 0x32, publication(7, b'A'))
            .unwrap();
        runtime
            .packet(publisher, 0x32, publication(8, b'B'))
            .unwrap();
        // The hold is lifted only once the store's answer to A was
        // withheld: a commit slower than the window would otherwise find
        // the hold gone and answer A, and nothing would be unknown.
        let deadline = Instant::now() + PATIENCE;
        let mut read = Vec::new();
        while !withheld(directory) && Instant::now() < deadline {
            read.extend(read_acknowledging(
                runtime,
                &mut subscribed,
                Duration::from_millis(10),
                pump,
                |later| read.len() + later.len() == 2,
            ));
        }
        assert!(withheld(directory), "the answer to A was never withheld");
        read.extend(read_acknowledging(
            runtime,
            &mut subscribed,
            Duration::from_millis(400),
            pump,
            |later| read.len() + later.len() == 2,
        ));
        std::fs::remove_file(&hold).unwrap();
        read.extend(read_acknowledging(
            runtime,
            &mut subscribed,
            PATIENCE,
            turn,
            |later| read.len() + later.len() == 2,
        ));
        assert!(
            resolved(directory),
            "the admission was never resolved: {read:x?}; peers {:?}; last results and frames: {:?}",
            runtime.peers.keys().collect::<Vec<_>>(),
            last_results_and_frames(directory)
        );
        assert_eq!(payloads(&read), b"AB", "the order of admission");
    });
}

/// A publication is sent once on a connection. While the answer to an
/// inline claim is unknown, a stored publication to the same subscriber
/// asks the shard to read the session: the read must not take the claim's
/// committed row, which the subscriber would acknowledge before the claim
/// arrives at the resolution and is inserted again.
#[cfg(feature = "test-hooks")]
#[test]
fn a_read_of_the_store_does_not_deliver_a_claim_the_coordinator_still_owes() {
    let controls = Directory::new();
    let hold = controls.0.join("hold-admission-result");
    let hooks = Hooks {
        directory: Some(controls.0.clone()),
        pause: vec![],
    };
    sharded(hooks, |runtime, directory| {
        let (session, mut subscribed, publisher, _publishing) = subscribed_pair(runtime);
        std::fs::write(&hold, []).unwrap();
        runtime
            .packet(publisher, 0x32, publication(7, b'A'))
            .unwrap();
        runtime
            .packet(publisher, 0x33, publication(8, b'B'))
            .unwrap();
        let mut read = read_acknowledging(
            runtime,
            &mut subscribed,
            Duration::from_millis(400),
            pump,
            |_| false,
        );
        std::fs::remove_file(&hold).unwrap();
        // A wait: A then B, both within PATIENCE of the release.
        let deadline = Instant::now() + PATIENCE;
        while !(resolved(directory) && payloads(&read).len() >= 2) && Instant::now() < deadline {
            read.extend(read_acknowledging(
                runtime,
                &mut subscribed,
                Duration::from_millis(100),
                turn,
                |later| payloads(&read).len() + payloads(later).len() >= 2,
            ));
        }
        assert!(resolved(directory), "the admission was never resolved");
        assert!(
            payloads(&read).len() >= 2,
            "A then B never reached the subscriber: {read:x?}; B's session: {}; last results \
             and frames: {:?}",
            runtime.shards.as_ref().unwrap().barrier_for_test(session),
            last_results_and_frames(directory),
        );
        // A whole window, not a wait: a second copy of a publication must show here.
        read.extend(read_acknowledging(
            runtime,
            &mut subscribed,
            Duration::from_secs(1),
            turn,
            |_| false,
        ));
        assert_eq!(
            payloads(&read),
            b"AB",
            "each publication once, in order: {read:x?}"
        );
        assert!(
            read.iter().all(|(kind, _)| kind & 0xf0 == 0x30),
            "the subscriber was sent something else: {read:x?}"
        );
        assert!(
            read.iter().all(|(kind, _)| kind & 0x08 == 0),
            "a first delivery marked as a repeat: {read:x?}"
        );
    });
}

/// Audit B1: two publications of one publisher, both committed and
/// claimed inline. When the result of the first needs an effect slot the
/// core refuses it; the result of the second must not be applied first:
/// the subscriber receives A then B, and the publisher's acknowledgements
/// leave in the order of its PUBLISH packets.
#[test]
fn a_result_refused_for_an_effect_slot_is_not_overtaken_by_a_later_one() {
    sharded(Hooks::default(), |runtime, _| {
        let (_, mut subscribed, publisher, mut publishing) = subscribed_pair(runtime);
        runtime
            .packet(publisher, 0x32, publication(7, b'A'))
            .unwrap();
        runtime
            .packet(publisher, 0x32, publication(8, b'B'))
            .unwrap();
        runtime.drain_inputs().unwrap();
        runtime.dispatch().unwrap();
        let results = |r: &Runtime<'_>| {
            r.inputs
                .iter()
                .filter_map(|input| match input {
                    Input::StoreResult { operation, .. } => Some(*operation),
                    _ => None,
                })
                .collect::<Vec<_>>()
        };
        let deadline = Instant::now() + PATIENCE;
        while results(runtime).len() < 2 {
            assert!(
                Instant::now() < deadline,
                "both admissions were not answered together"
            );
            runtime.writer_results().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        let first = results(runtime)[0];
        runtime.force_result_capacity = Some(first);
        let deadline = Instant::now() + PATIENCE;
        while runtime.force_result_capacity.is_some() {
            assert!(
                Instant::now() < deadline,
                "the result of A was never refused"
            );
            pump(runtime);
        }
        let parked = runtime
            .inputs
            .parked()
            .map(|(at, park)| (&runtime.inputs[*at], park.need.resource));
        assert!(
            matches!(
                parked,
                Some((Input::StoreResult { operation, .. }, Resource::EffectSlots)) if *operation == first
            ),
            "A is not the parked head: {}",
            runtime.parked_report()
        );
        // Held: B never passes A. A dispatch that hands an effect on
        // (the shards' own effects, with two shards) is a release A's wake
        // names, and takes A up, then B: the order is what is held.
        let held = read_acknowledging(
            runtime,
            &mut subscribed,
            Duration::from_millis(300),
            pump,
            |_| false,
        );
        assert!(
            b"AB".starts_with(&payloads(&held)),
            "a result passed the parked one: {held:x?}"
        );
        if held.is_empty() {
            publishing
                .set_read_timeout(Some(Duration::from_millis(50)))
                .unwrap();
            let mut early = [0u8; 1];
            assert!(
                publishing.peek(&mut early).is_err(),
                "the publisher was answered while A was held"
            );
        }
        // One release, then the inputs are served without a tick.
        runtime.release_for_test(Resource::EffectSlots);
        let rest = read_acknowledging(runtime, &mut subscribed, PATIENCE, pump, |read| {
            payloads(&held).len() + payloads(read).len() == 2
        });
        let read = [held, rest].concat();
        assert_eq!(
            payloads(&read),
            b"AB",
            "the order of admission: {read:x?}; {}",
            runtime.parked_report()
        );
        publishing.set_read_timeout(Some(PATIENCE)).unwrap();
        assert_eq!(read_frame(&mut publishing), (0x40, vec![0, 7]));
        assert_eq!(read_frame(&mut publishing), (0x40, vec![0, 8]));
    });
}

/// What a subscriber reads when a message is published to its topic, which
/// has a retained one, while its SUBACK waits for a place in its output:
/// the PUBLISH packets, as `read_acknowledging` tells them.
fn values_around_a_waiting_suback(runtime: &mut Runtime<'_>, directory: &Path) -> Vec<(u8, u8)> {
    let (subscriber, mut subscribed) = quiet(runtime, b"retained-subscriber");
    let (publisher, mut publishing) = quiet(runtime, b"retained-publisher");
    runtime
        .packet(publisher, 0x33, publication(1, b'a'))
        .unwrap();
    assert_eq!(served_frame(runtime, &mut publishing).0, 0x40);
    let session = runtime.peers[&subscriber].session.unwrap();
    if runtime.shards.is_some() {
        assert!(
            eligible_within(runtime, session, PATIENCE),
            "the shard never published the lease of the subscriber"
        );
    }

    // The output of the subscriber is full when its subscription commits.
    runtime.peers[&subscriber].io.hold_output(true);
    for _ in 0..net::OUTPUT_SLOTS {
        runtime.packet(subscriber, 0xc0, Vec::new()).unwrap();
        runtime.drain_inputs().unwrap();
    }
    runtime
        .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
        .unwrap();
    until(runtime, |r| {
        r.inflight.is_empty()
            && r.inputs.is_empty()
            && super::journal_file_text(directory.join("events.jsonl"))
                .lines()
                .any(|line| line.contains("\"store_result\"") && line.contains("\"Subscriptions\""))
    });
    assert!(
        !runtime.peers[&subscriber]
            .io
            .queued_first_bytes()
            .contains(&0x90),
        "the SUBACK found a place"
    );

    // The publisher of the retained message sends a later one meanwhile.
    // Without RETAIN: a retained message is never claimed inline.
    runtime
        .packet(publisher, 0x32, publication(2, b'b'))
        .unwrap();
    assert_eq!(served_frame(runtime, &mut publishing).0, 0x40);
    runtime.peers[&subscriber].io.hold_output(false);
    let publishes = |read: &[(u8, u8)]| -> Vec<(u8, u8)> {
        let of = |frame: &&(u8, u8)| frame.0 & 0xf0 == 0x30;
        read.iter().filter(of).copied().collect()
    };
    let read = read_acknowledging(runtime, &mut subscribed, PATIENCE, pump, |read| {
        publishes(read).len() == 2
    });
    publishes(&read)
}

/// The retained message a subscription brings goes before the messages
/// published after the subscription committed, even when the SUBACK waits
/// for a place in the output of the subscriber: the shard learns of the
/// subscription behind its SUBACK, so nothing of the session may be claimed
/// inline before it has. The older value read last would be taken for the
/// current one.
#[test]
fn a_live_message_does_not_pass_the_retained_one_of_a_waiting_suback() {
    sharded(Hooks::default(), |runtime, directory| {
        assert_eq!(
            values_around_a_waiting_suback(runtime, directory),
            [(0x33, b'a'), (0x32, b'b')],
        );
    });
}

/// The same without delivery shards.
#[test]
fn a_live_message_does_not_pass_the_retained_one_without_shards() {
    with_runtime(128, |runtime, directory| {
        assert_eq!(
            values_around_a_waiting_suback(runtime, directory),
            [(0x33, b'a'), (0x32, b'b')],
        );
    });
}

/// The runs of the trace family `inline-lease` (`models/inline-lease`,
/// "Trace check"): a subscriber with Receive Maximum 1, whose lease has
/// room for two claims, on its delivery shard's thread; a publisher whose
/// publications the coordinator, on the test thread, admits in one pass,
/// each claimed inline. Recorded from the published lease with no row to
/// the subscriber's acknowledgement of every publication, the lease
/// holding no identifier. The driver never sleeps: it turns the runtime
/// and polls the subscriber's socket.
#[cfg(feature = "model-trace")]
mod lease_trace {
    use super::*;
    use crate::delivery_shard::lease_trace::{coord_trace, identifiers, puback};
    use crate::delivery_shard::{SKIP_CAP_CHECK, ShardTest};
    use crate::model_trace::{Actor, Record, begin_thread, emit_in, finish_thread, handed};

    /// Turns the runtime until `done` holds, without sleeping.
    fn serve_until(runtime: &mut Runtime<'_>, done: impl Fn(&Runtime<'_>) -> bool) {
        let deadline = Instant::now() + PATIENCE;
        while !done(runtime) {
            assert!(Instant::now() < deadline, "the runtime never got there");
            pump(runtime);
        }
    }

    fn lease(runtime: &Runtime<'_>, session: SessionId) -> (u64, u64, u64, u32, [u64; 8]) {
        runtime
            .shards
            .as_ref()
            .unwrap()
            .lease_snapshot(session)
            .unwrap()
    }

    fn header(publications: u8, planted: &str) -> String {
        serde_json::json!({
            "schema": crate::model_trace::SCHEMA,
            "family": "inline-lease",
            "scope": {
                "receive_maximum": 1,
                "cap": 2,
                "shards": [1, 2],
                "run": "lease-inline-claims",
                "publications": publications,
                "planted": planted,
                "from": "the subscriber's lease published with no row, its shard's lane drained",
                "to": "every publication read and acknowledged, the lease holding no identifier",
                "order": "real threads: per-thread order and synchronisation edges",
            },
        })
        .to_string()
    }

    /// Reads a PUBLISH the subscriber was sent, if any; never waits for a
    /// first byte. Records it: its packet identifier and payload.
    fn poll_read(subscribed: &mut TcpStream) -> Option<(u8, u8)> {
        let mut first = [0u8; 1];
        subscribed.set_nonblocking(true).unwrap();
        let ready = matches!(subscribed.peek(&mut first), Ok(n) if n > 0);
        subscribed.set_nonblocking(false).unwrap();
        if !ready {
            return None;
        }
        let (kind, body) = read_frame(subscribed);
        assert_eq!(kind & 0xf0, 0x30, "the subscriber was sent something else");
        let packet_id = u16::from_be_bytes([body[3], body[4]]);
        let payload = *body.last().unwrap();
        emit_in("lease", || {
            Record::new(
                Actor::Coord,
                "Read",
                serde_json::json!({ "pid": packet_id, "payload": payload }),
            )
        });
        Some((body[3], body[4]))
    }

    /// The subscriber's PUBACK of `id`, recorded once written.
    fn acknowledge(subscribed: &mut TcpStream, id: (u8, u8)) {
        subscribed.write_all(&[0x40, 2, id.0, id.1]).unwrap();
        let packet_id = u16::from_be_bytes([id.0, id.1]);
        emit_in("lease", || {
            Record::new(
                Actor::Coord,
                "Puback",
                serde_json::json!({ "pid": packet_id }),
            )
            .send(puback(packet_id))
        });
    }

    fn recorded(run: u64, publications: u8, planted: bool, name: &str) -> (Vec<u8>, Vec<String>) {
        let mut lines = vec![header(
            publications,
            if planted { "skip-cap-check" } else { "none" },
        )];
        sharded(Hooks::default(), |runtime, directory| {
            let (subscriber, mut subscribed) = peer(runtime);
            runtime
                .connect(
                    subscriber,
                    codec::Connect {
                        receive_maximum: 1,
                        ..connect_packet(b"lease-subscriber")
                    },
                )
                .unwrap();
            serve_until(runtime, |r| r.session_requests.is_empty());
            assert_eq!(read_frame(&mut subscribed).0, 0x20);
            let (publisher, mut publishing) = peer(runtime);
            runtime
                .connect(publisher, connect_packet(b"lease-publisher"))
                .unwrap();
            serve_until(runtime, |r| r.session_requests.is_empty());
            assert_eq!(read_frame(&mut publishing).0, 0x20);
            runtime
                .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
                .unwrap();
            assert_eq!(
                served_frame(runtime, &mut subscribed),
                (0x90, vec![0, 1, 0, 1])
            );
            let session = runtime.peers[&subscriber].session.unwrap();
            serve_until(runtime, |r| {
                r.shards.as_ref().unwrap().lease_is_eligible(session)
            });
            // Every message sent to the shard so far is handled once it
            // answers this one: the lanes' counts start together.
            let pool = runtime.shards.as_mut().unwrap();
            let shard = pool.shard_index(session);
            let (reply, waiting) = std::sync::mpsc::sync_channel(1);
            pool.send_for_test(shard, ShardTest::PendingInline(reply));
            assert!(waiting.recv_timeout(PATIENCE).unwrap().is_empty());
            let owner = pool.shard_owner(shard);
            let trace = &pool.lease_trace;
            let _ = trace.store.set(directory.join("store.sqlite"));
            trace.session.store(session.get(), Ordering::Release);
            trace.owner.store(owner, Ordering::Release);
            trace.run.store(run, Ordering::Release);
            begin_thread("coord", &["lease"]);
            coord_trace(session.get());
            let (dirty, acked, generation, in_flight, used) = lease(runtime, session);
            emit_in("lease", || {
                Record::new(
                    Actor::Coord,
                    "Start",
                    serde_json::json!({
                        "session": session.get().to_string(),
                        "shard": owner,
                        "dirty": dirty,
                        "acked": acked,
                        "eligible": generation != 0,
                        "inflight": in_flight,
                        "used": identifiers(&used),
                    }),
                )
            });
            SKIP_CAP_CHECK.with(|skip| skip.set(planted));
            for id in 1..=publications {
                runtime
                    .packet(publisher, 0x32, publication(id, id))
                    .unwrap();
            }
            runtime.drain_inputs().unwrap();
            runtime.dispatch().unwrap();
            SKIP_CAP_CHECK.with(|skip| skip.set(false));
            // The first PUBLISH is read, and its PUBACK withheld until the
            // shard holds every claim: the shard must not send the next
            // while the first is outstanding (Receive Maximum 1).
            let deadline = Instant::now() + PATIENCE;
            let first = loop {
                pump(runtime);
                if let Some(id) = poll_read(&mut subscribed) {
                    break id;
                }
                assert!(Instant::now() < deadline, "nothing was delivered");
            };
            serve_until(runtime, |r| {
                r.owner.pending_delegated_inline_count(session) == 0
            });
            loop {
                let (reply, waiting) = std::sync::mpsc::sync_channel(1);
                runtime
                    .shards
                    .as_mut()
                    .unwrap()
                    .send_for_test(shard, ShardTest::PendingInline(reply));
                if waiting.recv_timeout(PATIENCE).unwrap().is_empty() {
                    break;
                }
                assert!(Instant::now() < deadline, "the shard never took its claims");
            }
            pump(runtime);
            assert!(
                poll_read(&mut subscribed).is_none(),
                "a second PUBLISH while the first is outstanding"
            );
            acknowledge(&mut subscribed, first);
            let mut read = 1;
            loop {
                pump(runtime);
                if let Some(id) = poll_read(&mut subscribed) {
                    read += 1;
                    acknowledge(&mut subscribed, id);
                }
                if read == publications && lease(runtime, session).3 == 0 {
                    break;
                }
                assert!(Instant::now() < deadline, "read {read}");
            }
            let (dirty, acked, generation, in_flight, used) = lease(runtime, session);
            emit_in("lease", || {
                Record::new(
                    Actor::Coord,
                    "End",
                    serde_json::json!({
                        "dirty": dirty,
                        "acked": acked,
                        "eligible": generation != 0,
                        "inflight": in_flight,
                        "used": identifiers(&used),
                    }),
                )
            });
            runtime
                .shards
                .as_ref()
                .unwrap()
                .lease_trace
                .run
                .store(0, Ordering::Release);
            coord_trace(0);
            lines.extend(finish_thread());
        });
        // The shards were joined: each handed its buffer over at its exit.
        for buffer in handed(run) {
            lines.extend(buffer);
        }
        if let Some(out) = std::env::var_os("MQTTIUMD_MODEL_TRACE_DIR") {
            let path = Path::new(&out).join(name);
            std::fs::write(&path, lines.join("\n") + "\n").unwrap();
            eprintln!("trace written to {}", path.display());
        }
        let received = lines
            .iter()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .filter(|row| row["action"] == "Read")
            .map(|row| u8::try_from(row["obs"]["payload"].as_u64().unwrap()).unwrap())
            .collect();
        (received, lines)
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
    fn lease_records_a_trace_of_the_inline_lease_family() {
        let (received, lines) = recorded(11, 2, false, "lease.ndjson");
        assert_eq!(received, [1, 2]);
        let coord = actions(&lines, "coord");
        assert_eq!(coord[..3], ["Start", "Admit", "Admit"]);
        assert_eq!(coord.last().unwrap(), "End");
    }

    #[test]
    fn lease_records_the_planted_claim_beyond_the_room() {
        let (received, lines) = recorded(12, 3, true, "lease-skip-cap-check.ndjson");
        assert_eq!(received, [1, 2, 3]);
        assert_eq!(
            actions(&lines, "coord")[..4],
            ["Start", "Admit", "Admit", "Admit"]
        );
    }
}
