//! Several clients are lost together, and their Wills are due at once: a page
//! of them goes to the store together, before what came after it. On the real
//! writer.
use super::*;
use mqttiumd_contract::will::MAX_WILLS_READ;

const TOPIC: &[u8] = b"atelier/sensor/status";

/// `test` once `count` clients are lost, each with its Will, on a durable
/// store whose writer answers at the turns of the gate. No Will is read yet.
fn lost(count: usize, test: impl FnOnce(&mut Runtime<'_>, &TurnGate, &Path)) {
    let gate = Arc::new(TurnGate::default());
    let writer = TestWriter::DurableGated(Arc::clone(&gate));
    // More messages under way than a commit takes.
    let most = 2 * crate::writer::GROUP;
    let exchanges = u32::try_from(most).unwrap();
    with_runtime_sessions(
        exchanges,
        128,
        writer,
        Hooks::default(),
        |runtime, directory| {
            runtime.set_limits(Limits::new(most));
            let sensors: Vec<_> = (0..count)
                .map(|n| {
                    let (generation, mut client) = peer(runtime);
                    let name = format!("sensor-{n:02}");
                    let mut connect = will_connect(name.as_bytes(), SessionExpiry::After(600));
                    connect.keep_alive = 0;
                    let will = connect.will.as_mut().unwrap();
                    will.payload = SharedBytes::copy_from(name.as_bytes(), 64).unwrap();
                    runtime.connect(generation, connect).unwrap();
                    assert_eq!(served_frame(runtime, &mut client).0, 0x20);
                    (generation, client)
                })
                .collect();
            runtime.owner.set_will_gated(true);
            for (generation, _) in &sensors {
                runtime.close(*generation, "test_close").unwrap();
            }
            until(runtime, |r| {
                r.closing_facts() == 0
                    && r.lifecycle_inflight.is_empty()
                    && r.owner.will_discovery_owed()
            });
            // The last pass over the Wills is long over.
            runtime.last_will_scan -= Duration::from_secs(1);
            test(runtime, &gate, directory);
            gate.free();
        },
    );
}

/// The first page is read, and the writer takes nothing more: what goes
/// before the page comes first, then the page.
fn read(runtime: &mut Runtime<'_>, gate: &TurnGate, before: impl FnOnce(&mut Runtime<'_>)) {
    runtime.test_controls.hold_will_page = true;
    runtime.owner.set_will_gated(false);
    until(runtime, |r| !r.test_controls.held_results.is_empty());
    gate.close();
    before(runtime);
    let page = runtime
        .test_controls
        .held_results
        .pop()
        .expect("a page held");
    runtime.inputs.push_back(page);
    pump(runtime);
}

/// The commands with the store, from the oldest: whether each is a Will.
fn commands(runtime: &Runtime<'_>) -> Vec<bool> {
    let mut sent: Vec<_> = runtime.inflight.values().copied().collect();
    sent.sort_unstable();
    (sent.iter())
        .map(|id| runtime.owner.will_operation_is_live(*id))
        .collect()
}

fn answered(runtime: &Runtime<'_>) -> bool {
    let status = runtime.owner.will_status();
    !status.admission_pending && !status.reading && !runtime.owner.will_discovery_owed()
}

/// A client that receives the Wills at QoS 0.
fn watcher(runtime: &mut Runtime<'_>) -> TcpStream {
    let (watcher, mut watching) = qos0_order::client(runtime, b"watcher", 8);
    let mut subscribe = vec![0, 1, 0, 0, TOPIC.len() as u8];
    subscribe.extend_from_slice(TOPIC);
    subscribe.push(0);
    runtime.packet(watcher, 0x82, subscribe).unwrap();
    assert_eq!(served_frame(runtime, &mut watching).0, 0x90);
    watching
}

/// One pass gives the Wills of a page to the writer, though the broker has
/// nothing else to do. One commit takes them, and a receiver gets them in the
/// order that the store has them.
#[test]
fn the_wills_of_a_page_share_a_commit() {
    lost(5, |runtime, gate, _| {
        let mut watching = watcher(runtime);
        read(runtime, gate, |_| {});
        assert_eq!(commands(runtime), [true; 5]);
        let commits = gate.commits.load(Ordering::Acquire);
        gate.grant();
        until(runtime, |r| r.inflight.is_empty());
        assert_eq!(gate.commits.load(Ordering::Acquire), commits + 1);
        gate.free();
        for n in 0..5 {
            let (_, body) = served_frame(runtime, &mut watching);
            assert!(body.ends_with(format!("sensor-{n:02}").as_bytes()));
        }
    });
}

/// More Wills are due than a page holds, and a message waits: it goes behind
/// one page. The next page is read once this one is answered.
#[test]
fn a_publication_waits_for_one_page_of_wills() {
    const PAGE: usize = MAX_WILLS_READ as usize;
    lost(PAGE + 3, |runtime, gate, _| {
        let (sender, mut sending) = connected(runtime, b"sender");
        read(runtime, gate, |runtime| {
            FORCE_REPLY_ROOM.with(|room| room.set(Some(0)));
            runtime.packet(sender, 0x33, publish_body(1)).unwrap();
            pump(runtime);
        });
        assert_eq!(runtime.deferred_inputs.len(), 2);
        FORCE_REPLY_ROOM.with(|room| room.set(None));
        runtime.reply_room_returned().unwrap();
        until(runtime, |r| r.inflight.len() == PAGE + 1);
        for _ in 0..3 {
            pump(runtime);
        }
        let mut order = vec![true; PAGE];
        order.push(false);
        assert_eq!(commands(runtime), order);
        assert!(!runtime.owner.will_status().reading, "a page more is read");
        gate.free();
        assert_eq!(served_frame(runtime, &mut sending).0, 0x40);
        until(runtime, answered);
    });
}

/// The writer has room for the answers of two Wills: the rest of the page
/// waits for places, ahead of the line, and no Will goes twice.
#[test]
fn a_page_goes_on_as_the_places_come_back() {
    lost(5, |runtime, gate, directory| {
        read(runtime, gate, |runtime| {
            // One more place is that of the page.
            let reads = page_quota(runtime.limits.in_flight);
            REPLY_STORAGE_TAKEN.with(|taken| taken.set(WRITER_INPUTS - reads - 3));
        });
        until(runtime, |r| r.inflight.len() == 2);
        for _ in 0..3 {
            pump(runtime);
        }
        assert_eq!(commands(runtime), [true; 2]);
        assert!(runtime.deferred_inputs.holds_will_page());
        gate.free();
        until(runtime, answered);
        REPLY_STORAGE_TAKEN.with(|taken| taken.set(0));
        let journal = journal_file_text(directory.join("events.jsonl"));
        assert!(!journal.contains("will_deferred"), "{journal}");
    });
}

/// A session with a subscription ends while a page is with the store, and more
/// Wills are due: its command goes before the next page is asked for, which
/// would hold it again.
#[test]
fn session_commands_go_before_the_next_read() {
    lost(MAX_WILLS_READ as usize + 1, |runtime, gate, _| {
        let ends = SessionExpiry::OnDisconnect;
        let (leaving, mut left) = external_release::connected(runtime, b"leaving", ends);
        let subscribe = will_behind_subscription::subscribe_to(b"atelier/lamp", 1);
        runtime.packet(leaving, 0x82, subscribe).unwrap();
        assert_eq!(served_frame(runtime, &mut left).0, 0x90);
        read(runtime, gate, |_| {});
        until(runtime, |r| {
            r.inflight.len() == MAX_WILLS_READ as usize && !r.deferred_inputs.holds_will_page()
        });
        runtime.close(leaving, "test_close").unwrap();
        until(runtime, |r| {
            !r.lifecycle.is_empty() || r.owner.lifecycle_count() != 0
        });
        assert!(runtime.lifecycle_inflight.is_empty(), "it passed the Wills");
        gate.grant();
        until(runtime, |r| {
            r.owner.will_status().reading || r.will_read_asked()
        });
        assert_eq!(
            runtime.lifecycle_inflight.len(),
            1,
            "the next page is asked for before the end of a session goes"
        );
        gate.free();
        until(runtime, answered);
    });
}

/// Messages are ahead of a page, and a commit has room for a part of it: the
/// messages go first, then the Wills in their order, by two commits.
#[test]
fn a_page_cut_by_two_commits_keeps_its_order() {
    const PAGE: usize = 8;
    /// What a client may have unanswered, at least.
    const EACH: usize = 8;
    lost(PAGE, |runtime, gate, _| {
        let messages = crate::writer::GROUP - PAGE / 2;
        let mut watching = watcher(runtime);
        let senders: Vec<_> = (0..messages.div_ceil(EACH))
            .map(|n| connected(runtime, format!("sender-{n}").as_bytes()))
            .collect();
        read(runtime, gate, |runtime| {
            for n in 0..messages {
                let (sender, _) = senders[n % senders.len()];
                let packet_id = u16::try_from(n / senders.len() + 1).unwrap();
                runtime
                    .packet(sender, 0x33, publish_body(packet_id))
                    .unwrap();
            }
            until(runtime, |r| r.inflight.len() == messages);
        });
        until(runtime, |r| r.inflight.len() == messages + PAGE);
        let commits = gate.commits.load(Ordering::Acquire);
        gate.grant();
        until(runtime, |r| r.inflight.is_empty());
        assert_eq!(gate.commits.load(Ordering::Acquire), commits + 2);
        gate.free();
        for n in 0..PAGE {
            let (_, body) = served_frame(runtime, &mut watching);
            assert!(body.ends_with(format!("sensor-{n:02}").as_bytes()));
        }
    });
}
