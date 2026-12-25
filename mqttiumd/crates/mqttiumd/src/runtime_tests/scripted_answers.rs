//! What the clients of a connection read when the store answers at once, late,
//! with a refusal, or not at all.
//!
//! The store of these tests answers a command during the dispatch of the step
//! that emitted it, and a script may change its answer. What the runtime writes
//! goes to a lane that the test reads, and the test gives the reports back.
use super::*;
use crate::writer::{ScriptedReply, TEST_CLOCK_READING};
use std::sync::mpsc::Receiver;

impl Runtime<'_> {
    pub(crate) fn trace_selection(&mut self, input: String, outcome: String) {
        if let Some(trace) = self.selection_trace.as_mut() {
            trace.push(format!("select {input} -> {outcome}"));
        }
    }
}

/// The output lane of one connection: what the runtime wrote, in order, and
/// the writes that the test has not reported yet.
struct Wire {
    rx: Receiver<net::Write>,
    _original: net::Outbound,
    written: Vec<Vec<u8>>,
    unreported: VecDeque<net::Write>,
}

struct World<'a> {
    rt: Runtime<'a>,
    wires: BTreeMap<ConnectionGeneration, Wire>,
    sockets: Vec<TcpStream>,
}

impl World<'_> {
    fn pull_wires(&mut self) {
        for wire in self.wires.values_mut() {
            while let Ok(write) = wire.rx.try_recv() {
                wire.written.push(write.bytes.as_slice().to_vec());
                wire.unreported.push_back(write);
            }
        }
    }

    /// One reactor pass without its clock-driven scans: writer results,
    /// the drain, the dispatch.
    fn pass(&mut self) -> Result<(), String> {
        self.rt.selection_trace = Some(Vec::new());
        self.rt.writer_results().map_err(|f| f.code.to_string())?;
        let drained = self.rt.drain_inputs().map_err(|f| f.code.to_string());
        let trace = self.rt.selection_trace.take().unwrap_or_default();
        let selections = trace.iter().filter(|e| e.starts_with("select ")).count();
        assert!(
            selections <= self.rt.limits.drain_steps,
            "a drain took more than drain_steps selections"
        );
        drained?;
        self.rt.dispatch().map_err(|f| f.code.to_string())?;
        self.pull_wires();
        Ok(())
    }

    /// Passes until `done` holds, at most `limit` of them.
    #[track_caller]
    fn settle(&mut self, what: &str, limit: usize, done: impl Fn(&Runtime<'_>) -> bool) {
        for _ in 0..limit {
            if done(&self.rt) {
                return;
            }
            self.pass().unwrap();
        }
        assert!(done(&self.rt), "{what}: not settled");
    }

    /// The transport reports what it wrote of this connection.
    fn report(&mut self, generation: ConnectionGeneration, count: usize) {
        self.pull_wires();
        let wire = self.wires.get_mut(&generation).expect("scripted wire");
        let n = count.min(wire.unreported.len());
        let writes: Vec<_> = wire.unreported.drain(..n).collect();
        for write in writes {
            let Some((effect, connection)) = write.correlation else {
                continue;
            };
            if matches!(write.report, net::WriteReport::None) {
                continue;
            }
            let bytes =
                write.bytes.as_slice().len() + write.payload.as_ref().map_or(0, |p| p.len());
            self.rt.written_complete(effect, connection, bytes).unwrap();
        }
    }

    /// Every armed deadline is due, at one scripted logical time.
    fn fire_deadlines(&mut self) {
        let tokens: Vec<_> = self.rt.timers.keys().collect();
        for token in tokens {
            self.rt
                .queue(Input::Deadline {
                    token,
                    now: LogicalTime::new(1_000_000),
                })
                .unwrap();
            self.rt.timers.remove_token(token);
        }
    }

    /// The packet identifiers of the frames of this kind (first byte) on
    /// the wire of `generation`, in order.
    fn ids(&self, generation: ConnectionGeneration, first: u8) -> Vec<u16> {
        self.wires[&generation]
            .written
            .iter()
            .filter(|b| b.first() == Some(&first) && b.len() >= 4)
            .map(|b| u16::from_be_bytes([b[2], b[3]]))
            .collect()
    }

    /// The subscriber acknowledges the QoS 1 deliveries on its wire after
    /// the first `acked`; returns how many it has acknowledged.
    #[track_caller]
    fn ack_deliveries(&mut self, generation: ConnectionGeneration, acked: usize) -> usize {
        let delivered: Vec<u16> = self.wires[&generation]
            .written
            .iter()
            .filter(|b| b.first().is_some_and(|f| f & 0xf6 == 0x32))
            .filter_map(|b| {
                let topic = usize::from(u16::from_be_bytes([*b.get(2)?, *b.get(3)?]));
                let at = 4 + topic;
                Some(u16::from_be_bytes([*b.get(at)?, *b.get(at + 1)?]))
            })
            .collect();
        for id in &delivered[acked.min(delivered.len())..] {
            self.packet(generation, 0x40, &id.to_be_bytes());
        }
        delivered.len()
    }

    /// A connected session `client`, with an output lane of `slots` places.
    #[track_caller]
    fn open(
        &mut self,
        client: &[u8],
        version: codec::Version,
        slots: usize,
    ) -> ConnectionGeneration {
        let (generation, socket) = peer(&mut self.rt);
        let (tx, rx) = std::sync::mpsc::sync_channel(slots);
        let io = &mut self.rt.peers.get_mut(&generation).unwrap().io;
        let original = std::mem::replace(&mut io.outgoing, tx.into());
        self.wires.insert(
            generation,
            Wire {
                rx,
                _original: original,
                written: Vec::new(),
                unreported: VecDeque::new(),
            },
        );
        self.sockets.push(socket);
        let connect = codec::Connect {
            version,
            expiry: SessionExpiry::Never,
            ..connect_packet(client)
        };
        self.rt.connect(generation, connect).unwrap();
        self.settle("open", 16, |rt| {
            rt.session_requests.is_empty() && rt.peers[&generation].connected
        });
        self.report(generation, 1);
        generation
    }

    #[track_caller]
    fn packet(&mut self, generation: ConnectionGeneration, first: u8, body: &[u8]) {
        self.rt.packet(generation, first, body.to_vec()).unwrap();
    }

    /// Subscribes `generation` to `t` at `qos` and settles the SUBACK.
    #[track_caller]
    fn subscribe(&mut self, generation: ConnectionGeneration, version: codec::Version, qos: u8) {
        let properties: &[u8] = if version == codec::Version::V5 {
            &[0]
        } else {
            &[]
        };
        let body = [&[0, 1][..], properties, &[0, 1, b't', qos]].concat();
        self.packet(generation, 0x82, &body);
        self.settle("suback", 16, |rt| {
            rt.inputs.is_empty() && rt.inflight.is_empty()
        });
        self.report(generation, 8);
        self.settle("suback written", 8, |rt| rt.terminal_inputs.is_empty());
    }

    fn script(&mut self, script: impl FnMut(&Recipe) -> ScriptedReply + 'static) {
        self.rt.writer.direct_mut().script = Some(Box::new(script));
    }

    /// The identifiers of the publications of `generation` that hold a place
    /// of its Receive Maximum.
    fn receiving(&self, generation: ConnectionGeneration) -> Vec<u16> {
        let peer = &self.rt.peers[&generation];
        (1..=16u16)
            .filter(|id| peer.receiving_serial(*id).is_some())
            .collect()
    }
}

#[derive(Clone, Copy)]
struct Config {
    effect_box: usize,
    max_exchanges: u32,
    limits: Limits,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            effect_box: 128,
            max_exchanges: 128,
            limits: Limits::BOUNDED,
        }
    }
}

fn with_world(config: Config, test: impl FnOnce(&mut World<'_>)) {
    let directory = Directory::new();
    let events = Events::open(&directory.0.join("events.jsonl")).unwrap();
    // A clock that stands: every deadline is far from its time until
    // `World::fire_deadlines`.
    TEST_CLOCK_READING.with(|c| {
        c.set(Some(SessionClockReading {
            domain: [0x5a; 32],
            tick: 1_000_000_000,
            civil: 0,
        }));
    });
    let (mut direct, boot) = DirectWriter::open(
        &mqttiumd_store_api::progress::Progress::default(),
        directory.0.join("store.sqlite"),
        events.clone(),
        Hooks::default(),
        Arc::new(AtomicBool::new(false)),
        None,
        false,
        crate::writer::StorageMode::Volatile {
            snapshot_interval: None,
        },
        crate::writer::limits(crate::writer::STORED_BYTES).into(),
        crate::session_time::ClockStart::DEFAULT,
    )
    .unwrap();
    TEST_CLOCK_READING.with(|c| c.set(None));
    let rt = direct_runtime(
        &mut direct,
        boot,
        events,
        config.effect_box,
        config.max_exchanges,
        config.limits,
    );
    let mut world = World {
        rt,
        wires: BTreeMap::new(),
        sockets: Vec::new(),
    };
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| test(&mut world)));
    for (_, peer) in std::mem::take(&mut world.rt.peers) {
        peer.io.close();
        world.rt.retiring.push(peer.io);
    }
    let deadline = Instant::now() + Duration::from_secs(3);
    for mut connection in std::mem::take(&mut world.rt.retiring) {
        while !connection.is_finished() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(1));
        }
        let _ = connection.join_finished();
    }
    drop(world);
    if let Err(payload) = outcome {
        std::panic::resume_unwind(payload);
    }
}

/// The packet identifier of a publication's admission, through its
/// annotations.
fn source_packet_id(recipe: &Recipe) -> Option<u16> {
    let admission = match recipe.inner_publication() {
        Recipe::AdmitPublication(a) => a,
        Recipe::ClaimedPublication(c) => &c.admission,
        Recipe::MultiClaimedPublication(c) => &c.admission,
        _ => return None,
    };
    Some(admission.source.packet_id.get())
}

/// A script: the first answer for packet identifier `id` is lost (the
/// command commits), every other command executes.
fn lose_first_answer_of(id: u16) -> impl FnMut(&Recipe) -> ScriptedReply {
    let mut lost = false;
    move |recipe| {
        if source_packet_id(recipe) == Some(id) && !lost {
            lost = true;
            ScriptedReply::LoseAnswer
        } else {
            ScriptedReply::Execute
        }
    }
}

fn publication(version: codec::Version, id: u16, payload: u8) -> Vec<u8> {
    let properties: &[u8] = if version == codec::Version::V5 {
        &[0]
    } else {
        &[]
    };
    let [high, low] = id.to_be_bytes();
    [&[0, 1, b't', high, low][..], properties, &[payload]].concat()
}

// ---------------------------------------------------------------------
// A late result: the acknowledgements keep the order of reception (ADR 0050).

/// Publications 7 then 8 arrive together; the answer of 7's admission is
/// lost (committed, but unknown to the core) while 8 commits. Neither
/// acknowledgement leaves while 7 is unknown; after the resolution they
/// leave 7 then 8. A second connection publishing its own 7 meanwhile is
/// acknowledged without waiting. A duplicate of 7 received while 7 is
/// unknown keeps the place of its first reception: 7 still leaves first.
fn late_seven_then_eight(version: codec::Version, qos: u8, duplicate: bool) {
    with_world(Config::default(), |world| {
        let case = format!("{version:?} QoS {qos} duplicate {duplicate}");
        let subscriber = world.open(b"sub", version, 64);
        world.subscribe(subscriber, version, qos);
        let publisher = world.open(b"pub", version, 64);
        let other = world.open(b"other", version, 64);
        world.script(lose_first_answer_of(7));
        let header = 0x30 | (qos << 1);
        let ack = if qos == 1 { 0x40 } else { 0x50 };
        world.packet(publisher, header, &publication(version, 7, b'A'));
        world.packet(publisher, header, &publication(version, 8, b'B'));
        for _ in 0..4 {
            world.pass().unwrap();
            world.report(publisher, 8);
            world.report(subscriber, 8);
        }
        assert_eq!(
            world.ids(publisher, ack),
            Vec::<u16>::new(),
            "{case}: an ack left while 7 was unknown"
        );
        world.packet(other, header, &publication(version, 7, b'C'));
        if duplicate {
            world.packet(publisher, header | 0x08, &publication(version, 7, b'A'));
        }
        for _ in 0..3 {
            world.pass().unwrap();
            world.report(other, 8);
            world.report(publisher, 8);
        }
        assert_eq!(
            world.ids(other, ack),
            [7],
            "{case}: the independent connection progresses"
        );
        // A duplicate of 7 keeps the place of the first reception of 7:
        // the held answer of 8 still waits for it.
        assert_eq!(
            world.ids(publisher, ack),
            Vec::<u16>::new(),
            "{case}: an ack left while 7 was unknown"
        );
        world.fire_deadlines();
        for _ in 0..6 {
            world.pass().unwrap();
            world.report(publisher, 8);
            world.report(subscriber, 8);
        }
        assert_eq!(
            world.ids(publisher, ack),
            [7, 8],
            "{case}: the order of first reception"
        );
        if qos == 2 {
            world.packet(publisher, 0x62, &[0, 7]);
            world.packet(publisher, 0x62, &[0, 8]);
            for _ in 0..4 {
                world.pass().unwrap();
                world.report(publisher, 8);
            }
            assert_eq!(world.ids(publisher, 0x70), [7, 8], "{case}: PUBCOMP order");
        }
    });
}

#[test]
fn acknowledgements_keep_reception_order_when_an_earlier_result_is_unknown() {
    use codec::Version::{V5, V311};
    for (version, qos, duplicate) in [
        (V5, 1, false),
        (V5, 2, false),
        (V311, 1, false),
        (V311, 2, false),
        (V5, 1, true),
        (V5, 2, true),
        (V311, 1, true),
        (V311, 2, true),
    ] {
        late_seven_then_eight(version, qos, duplicate);
    }
}

/// Publications 7, 8 and 9 arrive; the answer of 8's admission is lost
/// while 7 and 9 commit. 7 is answered at once; 9 is held behind 8. A
/// duplicate of 8 (DUP) then arrives: it keeps the place of the first
/// reception of 8, so 9 stays held, and after the resolution the wire
/// shows 7, 8, 9. The answer of 8 carries the serial of its latest
/// reception: 8 holds one Receive Maximum slot, not two, and the window
/// of the publisher ends empty.
fn late_middle_of_three_duplicated(version: codec::Version, qos: u8) {
    with_world(Config::default(), |world| {
        let case = format!("{version:?} QoS {qos}");
        let subscriber = world.open(b"sub", version, 64);
        world.subscribe(subscriber, version, qos);
        let publisher = world.open(b"pub", version, 64);
        world.script(lose_first_answer_of(8));
        let header = 0x30 | (qos << 1);
        let ack = if qos == 1 { 0x40 } else { 0x50 };
        for (id, payload) in [(7, b'A'), (8, b'B'), (9, b'C')] {
            world.packet(publisher, header, &publication(version, id, payload));
        }
        for _ in 0..4 {
            world.pass().unwrap();
            world.report(publisher, 8);
            world.report(subscriber, 8);
        }
        assert_eq!(world.ids(publisher, ack), [7], "{case}: 9 waits for 8");
        let first_serial = world.rt.peers[&publisher].receiving_serial(8);
        assert!(first_serial.is_some(), "{case}: 8 holds a receive slot");
        world.packet(publisher, header | 0x08, &publication(version, 8, b'B'));
        for _ in 0..3 {
            world.pass().unwrap();
            world.report(publisher, 8);
        }
        assert_eq!(
            world.ids(publisher, ack),
            [7],
            "{case}: the duplicate of 8 keeps its first place, before 9"
        );
        let serial = world.rt.peers[&publisher].receiving_serial(8);
        assert_ne!(serial, first_serial, "{case}: the serial is refreshed");
        // 7 keeps its slot until its PUBCOMP at QoS 2.
        let held: &[u16] = if qos == 1 { &[8, 9] } else { &[7, 8, 9] };
        assert_eq!(world.receiving(publisher), held, "{case}");
        world.fire_deadlines();
        for _ in 0..6 {
            world.pass().unwrap();
            world.report(publisher, 8);
            world.report(subscriber, 8);
        }
        assert_eq!(
            world.ids(publisher, ack),
            [7, 8, 9],
            "{case}: the order of first reception"
        );
        if qos == 2 {
            for id in [7u16, 8, 9] {
                world.packet(publisher, 0x62, &id.to_be_bytes());
            }
            for _ in 0..4 {
                world.pass().unwrap();
                world.report(publisher, 8);
            }
            assert_eq!(
                world.ids(publisher, 0x70),
                [7, 8, 9],
                "{case}: PUBCOMP order"
            );
        }
        assert!(
            world.receiving(publisher).is_empty(),
            "{case}: every receive slot is freed"
        );
    });
}

#[test]
fn a_duplicate_of_the_middle_of_three_keeps_its_first_place() {
    use codec::Version::{V5, V311};
    for (version, qos) in [(V5, 1), (V5, 2), (V311, 1), (V311, 2)] {
        late_middle_of_three_duplicated(version, qos);
    }
}

// ---------------------------------------------------------------------
// The order of the acknowledgements when publications wait.

/// One exchange slot: the second publication waits deferred until the
/// first one's PUBACK is written, then is retried ahead of the ordinary
/// lane; one of another client is queued behind it. All are acknowledged, in
/// the order of their connection.
#[test]
fn publications_that_wait_for_an_exchange_are_acknowledged_in_order() {
    let config = Config {
        max_exchanges: 1,
        ..Config::default()
    };
    with_world(config, |world| {
        let v5 = codec::Version::V5;
        let subscriber = world.open(b"sub", v5, 64);
        world.subscribe(subscriber, v5, 1);
        let publisher = world.open(b"pub", v5, 64);
        let second = world.open(b"second", v5, 64);
        world.packet(publisher, 0x32, &publication(v5, 1, b'A'));
        world.packet(publisher, 0x32, &publication(v5, 2, b'B'));
        world.packet(second, 0x32, &publication(v5, 3, b'C'));
        let mut acked = 0;
        for _ in 0..12 {
            world.pass().unwrap();
            world.report(publisher, 8);
            world.report(second, 8);
            world.report(subscriber, 8);
            acked = world.ack_deliveries(subscriber, acked);
        }
        assert_eq!(world.ids(publisher, 0x40), [1, 2]);
        assert_eq!(world.ids(second, 0x40), [3]);
    });
}

/// A pass of one step or of two: the answer to the last one waits for the
/// next pass (`World::pass` checks the number), and nothing is lost.
#[test]
fn a_pass_takes_no_more_than_its_steps() {
    for drain_steps in [1, 2] {
        let mut limits = Limits::BOUNDED;
        limits.drain_steps = drain_steps;
        with_world(
            Config {
                limits,
                ..Config::default()
            },
            |world| {
                let v5 = codec::Version::V5;
                let subscriber = world.open(b"sub", v5, 64);
                world.subscribe(subscriber, v5, 1);
                let publisher = world.open(b"pub", v5, 64);
                world.packet(publisher, 0x32, &publication(v5, 1, b'A'));
                world.packet(publisher, 0x32, &publication(v5, 2, b'B'));
                for _ in 0..24 {
                    world.pass().unwrap();
                    world.report(subscriber, 8);
                    world.report(publisher, 8);
                }
                assert_eq!(
                    world.ids(publisher, 0x40),
                    [1, 2],
                    "drain_steps {drain_steps}"
                );
            },
        );
    }
}

/// Write reports (terminal lane) and receipt maintenance (control lane)
/// are queued beside a PUBLISH, with one terminal fact per pass: the
/// publications are acknowledged in their order all the same.
#[test]
fn publications_are_acknowledged_in_order_with_one_fact_a_pass() {
    let mut limits = Limits::BOUNDED;
    limits.pass_facts = 1;
    with_world(
        Config {
            limits,
            ..Config::default()
        },
        |world| {
            let v5 = codec::Version::V5;
            let subscriber = world.open(b"sub", v5, 64);
            world.subscribe(subscriber, v5, 1);
            let publisher = world.open(b"pub", v5, 64);
            for id in 1..=3u16 {
                let [h, l] = id.to_be_bytes();
                world.packet(publisher, 0x32, &publication(v5, id, b'A' + h + l));
            }
            world.pass().unwrap();
            world.report(subscriber, 8);
            world.report(publisher, 8);
            world.packet(subscriber, 0x40, &[0, 1]);
            world.packet(publisher, 0x32, &publication(v5, 4, b'D'));
            for _ in 0..8 {
                world.pass().unwrap();
                world.report(subscriber, 8);
                world.report(publisher, 8);
            }
            assert_eq!(world.ids(publisher, 0x40), [1, 2, 3, 4]);
        },
    );
}

/// 7's answer is unknown, 8 commits behind it, then after the resolution
/// the same connection reuses packet identifier 7 while 8's exchange is
/// still open (the identifier of a finished exchange is free again): the
/// third publication has its own acknowledgement.
#[test]
fn a_packet_identifier_is_free_again_after_a_late_answer() {
    with_world(Config::default(), |world| {
        let v5 = codec::Version::V5;
        let subscriber = world.open(b"sub", v5, 64);
        world.subscribe(subscriber, v5, 1);
        let publisher = world.open(b"pub", v5, 64);
        world.script(lose_first_answer_of(7));
        world.packet(publisher, 0x32, &publication(v5, 7, b'A'));
        world.packet(publisher, 0x32, &publication(v5, 8, b'B'));
        world.pass().unwrap();
        world.report(subscriber, 8);
        world.fire_deadlines();
        let mut acked = 0;
        for _ in 0..4 {
            world.pass().unwrap();
            world.report(subscriber, 8);
            world.report(publisher, 8);
            acked = world.ack_deliveries(subscriber, acked);
        }
        world.packet(publisher, 0x32, &publication(v5, 7, b'C'));
        for _ in 0..4 {
            world.pass().unwrap();
            world.report(subscriber, 8);
            world.report(publisher, 8);
            acked = world.ack_deliveries(subscriber, acked);
        }
        assert_eq!(world.ids(publisher, 0x40), [7, 8, 7]);
    });
}

/// A script: the first answer of a SUBSCRIBE or UNSUBSCRIBE is lost (the
/// command commits), every other command executes.
fn lose_first_answer_of_a_request() -> impl FnMut(&Recipe) -> ScriptedReply {
    let mut lost = false;
    move |recipe| {
        let request = matches!(
            recipe,
            Recipe::ChangeSubscriptions(_)
                | Recipe::UpdateSubscriptions(_)
                | Recipe::ReplaySubscriptions(_)
                | Recipe::TimedReplaySubscriptions(_)
        );
        if request && !lost {
            lost = true;
            ScriptedReply::LoseAnswer
        } else {
            ScriptedReply::Execute
        }
    }
}

/// A client that gives each of its packets the identifier 1 and does not
/// wait for the answers, with a store that answers the first request late.
/// What comes behind that request waits for it, whichever identifier it
/// carries; then each packet has its own answer, once, in the order of the
/// packets.
#[test]
fn packets_with_one_identifier_behind_a_slow_request_are_answered_in_turn() {
    const FIRST: &[u8] = b"\0\x01\0\0\x01a\0";
    const SECOND: &[u8] = b"\0\x01\0\0\x01b\0";
    const AWAY: &[u8] = b"\0\x01\0\0\x01a";
    let message = publication(codec::Version::V5, 1, b'm');
    let cases: [(u8, &[u8], u8); 4] = [
        (0x82, SECOND, 0x90),
        (0xa2, AWAY, 0xb0),
        (0x32, &message, 0x40),
        (0x34, &message, 0x50),
    ];
    for (first, body, answer) in cases {
        with_world(Config::default(), |world| {
            let client = world.open(b"one", codec::Version::V5, 64);
            world.script(lose_first_answer_of_a_request());
            world.packet(client, 0x82, FIRST);
            world.packet(client, first, body);
            world.pass().unwrap();
            assert!(answers(world, client).is_empty(), "{first:02x}");
            world.fire_deadlines();
            for _ in 0..8 {
                world.pass().unwrap();
                world.report(client, 8);
            }
            assert_eq!(
                answers(world, client),
                [(0x90, 1), (answer, 1)],
                "{first:02x}"
            );
        });
    }
}

/// The exchange at QoS 2 of identifier 1 is open when a SUBSCRIBE of that
/// identifier waits for a slow store: the PUBREL behind it ends the exchange,
/// and both have their own answer, once.
#[test]
fn a_pubrel_behind_a_slow_request_of_its_identifier_ends_its_exchange() {
    with_world(Config::default(), |world| {
        let v5 = codec::Version::V5;
        let client = world.open(b"one", v5, 64);
        world.packet(client, 0x34, &publication(v5, 1, b'm'));
        for _ in 0..4 {
            world.pass().unwrap();
            world.report(client, 8);
        }
        world.script(lose_first_answer_of_a_request());
        world.packet(client, 0x82, b"\0\x01\0\0\x01a\0");
        world.packet(client, 0x62, &[0, 1]);
        world.pass().unwrap();
        world.fire_deadlines();
        for _ in 0..8 {
            world.pass().unwrap();
            world.report(client, 8);
        }
        let mut seen = answers(world, client);
        assert_eq!(seen.remove(0), (0x50, 1));
        seen.sort_unstable();
        assert_eq!(seen, [(0x70, 1), (0x90, 1)]);
    });
}

/// The kind and the identifier of each answer on the wire of `client` after
/// its CONNACK, in order.
fn answers(world: &World<'_>, client: ConnectionGeneration) -> Vec<(u8, u16)> {
    let written = &world.wires[&client].written;
    let answered = written.iter().filter(|b| b[0] & 0xf0 != 0x20);
    answered
        .map(|b| (b[0], u16::from_be_bytes([b[2], b[3]])))
        .collect()
}

// ---------------------------------------------------------------------
// Capacity: a full box, then one place released.

/// The subscriber's output lane has one place, held by a write never
/// reported, and the core's box has four places: deliveries stay in the
/// box until it is full, and then an admission's result needs effect
/// places it does not have. The script makes one admission's answer
/// committed, one rejected, one unknown and one contradictory. The store runs
/// each command once, and the acknowledgements keep their order.
#[test]
fn a_command_whose_answer_waits_for_places_runs_once() {
    for kind in ["committed", "rejected", "unknown", "contradictory"] {
        let config = Config {
            effect_box: 8,
            ..Config::default()
        };
        with_world(config, |world| {
            let v5 = codec::Version::V5;
            let subscriber = world.open(b"sub", v5, 64);
            world.subscribe(subscriber, v5, 1);
            let publisher = world.open(b"pub", v5, 64);
            // The subscriber's lane: one place, full.
            let (tx, rx) = std::sync::mpsc::sync_channel(1);
            tx.try_send(net::Write {
                expiry: None,
                correlation: None,
                bytes: net::FrameBytes::from_slice(&[0xd0, 0]),
                payload: None,
                report: net::WriteReport::None,
                live: None,
            })
            .unwrap();
            let io = &mut world.rt.peers.get_mut(&subscriber).unwrap().io;
            let old = std::mem::replace(&mut io.outgoing, tx.into());
            let wire = world.wires.get_mut(&subscriber).unwrap();
            wire.rx = rx;
            wire._original = old;
            let special = 9u16;
            world.script(move |recipe| match kind {
                _ if source_packet_id(recipe) != Some(special) => ScriptedReply::Execute,
                "rejected" => {
                    ScriptedReply::Answer(StoreReply::Outcome(StoreOutcome::RejectedCertain(
                        mqttiumd_contract::outcome::RejectReason::PreconditionFailed,
                    )))
                }
                "unknown" => ScriptedReply::LoseAnswer,
                "contradictory" => ScriptedReply::Answer(StoreReply::Outcome(
                    StoreOutcome::Committed(CommitFacts::InboundReleased {
                        exchange: mqttiumd_contract::ids::ExchangeId {
                            session: SessionId::new(999),
                            generation: mqttiumd_contract::ids::ExchangeGeneration::new(1),
                        },
                    }),
                )),
                _ => ScriptedReply::Execute,
            });
            let mut outcome = Ok(());
            for id in 1..=12u16 {
                world.packet(publisher, 0x32, &publication(v5, id, b'a'));
                outcome = world.pass();
                if outcome.is_err() {
                    break;
                }
                world.report(publisher, 8);
            }
            if kind == "contradictory" {
                assert!(
                    outcome.is_err(),
                    "a contradictory answer is a fault: {outcome:?}"
                );
                return;
            }
            // Places come back one by one as the subscriber's lane drains.
            for _ in 0..40 {
                let _ = world.wires[&subscriber].rx.try_recv();
                world.pass().unwrap();
                world.report(subscriber, 1);
                world.report(publisher, 8);
                if kind == "unknown" {
                    world.fire_deadlines();
                }
            }
            let acknowledged = world.ids(publisher, 0x40);
            assert!(acknowledged.is_sorted(), "{kind}: {acknowledged:?}");
            let executions = &world.rt.writer.direct_mut().executions;
            let mut unique: Vec<_> = executions.iter().map(|(op, _)| *op).collect();
            unique.sort();
            unique.dedup();
            assert_eq!(
                unique.len(),
                executions.len(),
                "one store execution per operation: {executions:?}"
            );
        });
    }
}
