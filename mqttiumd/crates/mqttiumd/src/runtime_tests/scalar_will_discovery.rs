//! A Will discovery owed by the coordinator ends its wait at the instant
//! its throttle allows it, without the tick.
use super::scalar_waits::*;
use super::*;

/// Whether a Will discovery is queued.
fn queued(runtime: &Runtime<'_>) -> bool {
    runtime
        .control_inputs
        .iter()
        .chain(runtime.inputs.iter())
        .any(|input| matches!(input, Input::DiscoverWills))
}

/// A Will is put off, sent to too many. A subscriber that ends its session,
/// without a Will, leaves a read of the Will inventory owed, for that Will
/// may go now; the last read was 40 ms ago, so the wait ends 100 ms after it,
/// not at the tick, and the read is queued at that instant, not a nanosecond
/// before. Once read, nothing is owed and the coordinator rests.
#[test]
fn an_owed_will_discovery_ends_the_wait_at_its_throttle() {
    ADMISSION_TARGETS.with(|targets| targets.set(Some(will_fanout_reconnect::LIMIT)));
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let subscribers = will_fanout_reconnect::deferred_will(runtime);
        let clock = crate::mono::Frozen::at(Instant::now());
        runtime.last_will_scan = clock.now() - Duration::from_millis(40);
        let expiry_0 = vec![0, 5, 0x11, 0, 0, 0, 0];
        runtime.packet(subscribers[0].0, 0xe0, expiry_0).unwrap();
        owe_will_discovery(runtime, &clock);
        assert!(!queued(runtime), "queued before its throttle");
        let now = clock.now();
        let due = runtime.last_will_scan + Duration::from_millis(100);
        assert!(
            !ticked(runtime, now, "will_discovery"),
            "the Will discovery still needs the tick: {:?}",
            runtime.tick_obligations(now)
        );
        let until = wait_after(runtime, now);
        assert!(
            matches!(until, Some(Some(until)) if until > now && until <= due),
            "the wait ends at {until:?}, not at the discovery's throttle"
        );
        clock.advance(due - Duration::from_nanos(1) - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        assert!(!queued(runtime), "queued a nanosecond before its throttle");
        clock.advance(Duration::from_nanos(1));
        runtime.discover_work_at(clock.now());
        assert!(queued(runtime), "not queued at its throttle");
        rest(runtime, &clock);
        assert!(!runtime.owner.will_discovery_owed());
    });
    ADMISSION_TARGETS.with(|targets| targets.set(None));
}

/// The writer's business lane, replaced by one the test reads between
/// passes: every request goes on to the writer, except the Will inventory
/// reads while they are held.
struct WillReads {
    writer: crate::wake::Signalled<Request>,
    rx: crate::wake::LaneReceiver<Request>,
    held: Vec<Request>,
    sent: usize,
}

impl WillReads {
    fn on(runtime: &mut Runtime<'_>) -> Self {
        let (tx, rx) = crate::wake::signalled_with_space(
            crate::writer::QUEUE,
            &crate::wake::Wake::new(),
            &runtime.wake,
        );
        let writer = std::mem::replace(&mut runtime.writer.threaded_mut().sender, tx);
        Self {
            writer,
            rx,
            held: Vec::new(),
            sent: 0,
        }
    }

    /// Forwards what the coordinator submitted; holds the Will reads while
    /// `hold`, and lets the held ones go otherwise.
    fn forward(&mut self, hold: bool) {
        while let Ok(request) = self.rx.try_recv() {
            if matches!(&request, Request::Effect(effect)
                if matches!(effect.effect(), Effect::LoadWills { .. }))
            {
                self.sent += 1;
                if hold {
                    self.held.push(request);
                    continue;
                }
            }
            assert!(self.writer.try_send(request).is_ok(), "writer lane full");
        }
        if !hold {
            for request in self.held.drain(..) {
                assert!(self.writer.try_send(request).is_ok(), "writer lane full");
            }
        }
    }

    fn release(self, runtime: &mut Runtime<'_>) {
        runtime.writer.threaded_mut().sender = self.writer;
    }
}

/// A client connected with a Will, its CONNACK read.
fn with_a_will(runtime: &mut Runtime<'_>, client_id: &[u8]) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut client) = peer(runtime);
    let connect = codec::Connect {
        keep_alive: 0,
        will: Some(mqttiumd_contract::will::WillSpec {
            retain: false,
            qos: mqttiumd_contract::packet::Qos::AtLeastOnce,
            topic: SharedBytes::copy_from(b"will", 1024).unwrap(),
            payload: SharedBytes::copy_from(b"gone", 1024).unwrap(),
            properties: Default::default(),
        }),
        ..connect_packet(client_id)
    };
    runtime.connect(generation, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut client).0, 0x20);
    (generation, client)
}

/// Clients without a Will leave one after the other, by a DISCONNECT or a
/// loss, their sessions kept or not: none of their ends asks for a read of
/// the Will inventory. The end of a client with a Will does.
#[test]
fn clients_that_leave_without_a_will_ask_for_no_read() {
    with_runtime(1024, |runtime, _| {
        let leaving: Vec<_> = (0..20)
            .map(|n| {
                let (generation, mut client) = peer(runtime);
                let connect = codec::Connect {
                    keep_alive: 0,
                    expiry: if n % 4 < 2 {
                        SessionExpiry::OnDisconnect
                    } else {
                        SessionExpiry::After(600)
                    },
                    ..connect_packet(format!("no-will-{n}").as_bytes())
                };
                runtime.connect(generation, connect).unwrap();
                until(runtime, |r| r.session_requests.is_empty());
                assert_eq!(read_frame(&mut client).0, 0x20);
                (generation, client)
            })
            .collect();
        let (last, _client) = with_a_will(runtime, b"with-a-will");
        // The read owed since the start.
        until(runtime, |r| {
            !r.owner.will_discovery_owed() && !r.owner.will_status().reading
        });
        let mut reads = WillReads::on(runtime);
        let ended = |runtime: &mut Runtime<'_>, reads: &mut WillReads| {
            let deadline = Instant::now() + PATIENCE;
            loop {
                runtime.turn_at(crate::mono::now()).unwrap();
                reads.forward(false);
                let status = runtime.owner.will_status();
                if runtime.closing_facts() == 0
                    && runtime.lifecycle_inflight.is_empty()
                    && runtime.owner.lifecycle_count() == 0
                    && !runtime.owner.will_discovery_owed()
                    && !status.reading
                    && !status.admission_pending
                {
                    break;
                }
                assert!(Instant::now() < deadline, "{}", runtime.rest_report());
                thread::sleep(Duration::from_millis(1));
            }
        };
        for (n, (generation, _)) in leaving.iter().enumerate() {
            if n % 2 == 0 {
                runtime.packet(*generation, 0xe0, vec![0, 0]).unwrap();
            } else {
                runtime.close(*generation, "test_lost").unwrap();
            }
            ended(runtime, &mut reads);
        }
        assert!(runtime.peers.len() <= 1, "a client is still there");
        assert_eq!(reads.sent, 0, "reads of the Wills for clients without one");
        runtime.close(last, "test_lost").unwrap();
        ended(runtime, &mut reads);
        assert_ne!(reads.sent, 0, "the Will that is left is never read");
        reads.release(runtime);
    });
}

/// While a read of the Will inventory is in flight, the owner would
/// discard another: a second session that ends meanwhile leaves a read
/// owed, but none is due before the answer, and the coordinator rests
/// with no 100 ms throttle bounding its wait, however long the answer
/// takes. The answer then asks for the read still owed itself, the clock
/// standing still: it is not left to a throttle.
#[test]
fn a_will_read_in_flight_owes_no_discovery_and_its_answer_asks_for_the_next() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        let (first, _first_client) = with_a_will(runtime, b"discovery-first");
        let (second, _second_client) = with_a_will(runtime, b"discovery-second");
        rest(runtime, &clock);
        let mut reads = WillReads::on(runtime);
        runtime.close(first, "test_close").unwrap();
        // Passes 250 ms apart until the first read is in flight and held.
        let deadline = Instant::now() + PATIENCE;
        while reads.held.is_empty() {
            assert!(Instant::now() < deadline, "no Will read submitted");
            clock.advance(Duration::from_millis(250));
            runtime.turn_at(clock.now()).unwrap();
            reads.forward(true);
            thread::sleep(Duration::from_millis(1));
        }
        // The second session ends while the read is in flight.
        runtime.close(second, "test_close").unwrap();
        while !runtime.owner.will_discovery_owed() {
            assert!(Instant::now() < deadline, "the second end owes no read");
            clock.advance(Duration::from_millis(250));
            runtime.turn_at(clock.now()).unwrap();
            reads.forward(true);
            thread::sleep(Duration::from_millis(1));
        }
        assert!(runtime.owner.will_status().reading);
        // Two seconds of passes, the read still held: no discovery is
        // queued, and once the sessions' other work is done every wait
        // is one only a signal ends.
        let mut rested = 0;
        for _ in 0..8 {
            clock.advance(Duration::from_millis(250));
            let before = runtime.progress;
            runtime.turn_at(clock.now()).unwrap();
            reads.forward(true);
            assert!(
                !queued(runtime),
                "a discovery queued while a read is in flight"
            );
            let end = runtime.after_pass(runtime.progress == before, true, clock.now());
            if end.wait_until() == Some(None) {
                rested += 1;
            }
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            rested >= 4,
            "the coordinator did not rest: {rested} of 8 waits"
        );
        assert_eq!(reads.sent, 1);
        assert!(runtime.owner.will_discovery_owed());
        // The answer, the clock standing still.
        let deadline = Instant::now() + PATIENCE;
        loop {
            reads.forward(false);
            runtime.turn_at(clock.now()).unwrap();
            let status = runtime.owner.will_status();
            if !runtime.owner.will_discovery_owed() && !status.reading && !status.admission_pending
            {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "the Wills were not read to the end: {status:?}, {} reads",
                reads.sent
            );
            thread::sleep(Duration::from_millis(1));
        }
        assert!(reads.sent >= 2, "the answer asked for no further read");
        reads.forward(false);
        reads.release(runtime);
        rest(runtime, &clock);
    });
}
