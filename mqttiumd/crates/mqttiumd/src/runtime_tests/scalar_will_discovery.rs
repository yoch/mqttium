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

/// A session that closes leaves a Will inventory read owed; the last read
/// was 40 ms ago, so the wait ends 100 ms after it, not at the tick, and
/// the read is queued at that instant, not a nanosecond before. Once read,
/// nothing is owed and the coordinator rests.
#[test]
fn an_owed_will_discovery_ends_the_wait_at_its_throttle() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, mut client) = peer(runtime);
        let connect = codec::Connect {
            keep_alive: 0,
            will: Some(mqttiumd_contract::will::WillSpec {
                retain: false,
                qos: mqttiumd_contract::packet::Qos::AtLeastOnce,
                topic: SharedBytes::copy_from(b"will", 1024).unwrap(),
                payload: SharedBytes::copy_from(b"gone", 1024).unwrap(),
            }),
            ..connect_packet(b"discovery-owed")
        };
        runtime.connect(generation, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        rest(runtime, &clock);
        assert!(!runtime.owner.will_discovery_owed());
        runtime.last_will_scan = clock.now() - Duration::from_millis(40);
        runtime.close(generation, "test_close").unwrap();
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
        }),
        ..connect_packet(client_id)
    };
    runtime.connect(generation, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut client).0, 0x20);
    (generation, client)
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
