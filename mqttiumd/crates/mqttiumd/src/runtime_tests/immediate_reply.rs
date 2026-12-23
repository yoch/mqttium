//! Differential harness of the immediate store result (lot 12 round 5).
//!
//! In unsharded volatile mode the store answers a `Persist` on the
//! coordinator thread, during the dispatch of the step that emitted it.
//! The runtime may step that answer at the next selection without the
//! round trip through the back of its lane, but only when the scheduler
//! would select it then anyway. Two runtimes on two identical direct
//! stores play the same script: one with the shortcut disabled (the
//! queued path, `immediate_reply_off`), one with it. After every
//! selection the harness compares the selected input and its outcome and
//! the whole observable state; after every action it also compares the
//! wire bytes of every connection, the journals, the stores and every
//! store execution. Inputs, store answers, the clock, write reports and
//! grants are scripted, identically for both.
use super::*;
use crate::writer::{ScriptedReply, TEST_CLOCK_READING, TEST_INCARNATION};
use std::fmt::Write as _;
use std::sync::mpsc::Receiver;

impl Runtime<'_> {
    pub(crate) fn trace_selection(&mut self, input: String, outcome: String) {
        if let Some(trace) = self.selection_trace.as_mut() {
            trace.push(format!("select {input} -> {outcome}"));
        }
    }

    /// The state after a selection, kept as a hash: the whole text of the
    /// owner after every selection would not fit in memory.
    pub(crate) fn trace_state_after_selection(&mut self) {
        if self.selection_trace.is_some() {
            use std::hash::{Hash, Hasher};
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            let state = self.differential_state();
            state.hash(&mut hasher);
            let digest = hasher.finish();
            // IMMEDIATE_REPLY_FULL_TRACE=1 keeps the text, to read a difference.
            let full = std::env::var_os("IMMEDIATE_REPLY_FULL_TRACE").is_some();
            if let Some(trace) = self.selection_trace.as_mut() {
                trace.push(if full {
                    state
                } else {
                    format!("state {digest:016x}")
                });
            }
        }
    }

    /// The ordinary lane as the scheduler sees it.
    fn logical_ordinary(&self) -> Vec<String> {
        self.inputs
            .iter()
            .map(|input| format!("{input:?}"))
            .collect()
    }

    /// Everything the scheduler, the core and the adapters hold, without
    /// clock instants.
    fn differential_state(&self) -> String {
        let mut out = String::new();
        let _ = writeln!(out, "owner {:?}", self.owner);
        let _ = writeln!(out, "ordinary {:?}", self.logical_ordinary());
        let _ = writeln!(out, "acks {:?}", self.ack_inputs);
        let _ = writeln!(out, "control {:?}", self.control_inputs);
        let _ = writeln!(out, "closing {:?}", self.closing_inputs);
        let _ = writeln!(out, "terminal {:?}", self.terminal_inputs);
        let _ = writeln!(
            out,
            "lifecycle {:?}",
            self.lifecycle.all().map(|w| &w.input).collect::<Vec<_>>()
        );
        let _ = writeln!(out, "message_expiry {:?}", self.message_expiry_input);
        let _ = writeln!(
            out,
            "deferred {:?} retries {} by_conn {:?}",
            self.deferred_inputs, self.deferred_retries, self.deferred_by_conn
        );
        let _ = writeln!(out, "timers {:?}", self.timers.keys().collect::<Vec<_>>());
        let _ = writeln!(out, "bindings {:?}", self.cached_bindings);
        let _ = writeln!(out, "outgoing_bindings {:?}", self.outgoing_bindings);
        let _ = writeln!(out, "inflight {:?}", self.inflight);
        let _ = writeln!(out, "terminal_effects {:?}", self.terminal_effects);
        let _ = writeln!(out, "queued_work {:?}", self.queued_work_sessions);
        let _ = writeln!(out, "pending_work {:?}", self.pending_work);
        let _ = writeln!(out, "pending_peers {:?}", self.pending_peers);
        let _ = writeln!(out, "lifecycle {:?}", self.lifecycle_inflight);
        let _ = writeln!(out, "requests {}", self.session_requests.len());
        for (effect, frame) in self.frames.iter() {
            let _ = writeln!(
                out,
                "frame {effect:?} {:?} {} {:?} {:?} {:?} {} {}",
                frame.connection,
                frame.kind.as_str(),
                frame.packet_id,
                frame.receive_serial,
                frame.terminal.map(|t| t as u8),
                frame.wire_released,
                frame.was_retained,
            );
        }
        for (generation, peer) in self.peers.iter() {
            let credits: Vec<_> = (1..=16u16).map(|id| peer.receiving_serial(id)).collect();
            let _ = writeln!(
                out,
                "peer {generation:?} session {:?} ingress {} connected {} pending {} closing {:?} wait {} deferred {} behind {} credits {credits:?}",
                peer.session,
                peer.ingress,
                peer.connected,
                peer.pending,
                peer.closing().map(|c| c.0),
                peer.cold
                    .as_ref()
                    .is_some_and(|c| c.capacity_wait.is_some()),
                peer.cold
                    .as_ref()
                    .is_some_and(|c| c.deferred_publish.is_some()),
                peer.cold.as_ref().map_or(0, |c| c.behind.len()),
            );
        }
        let _ = writeln!(
            out,
            "progress {} pressure {} maintenance {} bindings_dirty {} timers_dirty {} cardinality {} waiters {} awaited {}",
            self.progress,
            self.receipt_pressure_blocked,
            self.maintenance_needed,
            self.bindings_dirty,
            self.timers_dirty,
            self.session_cardinality_dirty,
            self.capacity_waiters,
            self.effects_awaited,
        );
        out
    }
}

/// The scripted output lane of one connection: what the runtime wrote, in
/// order, and the reports the test has not yet given back.
struct Wire {
    rx: Receiver<net::Write>,
    _original: net::Outbound,
    log: Vec<String>,
    raw: Vec<Vec<u8>>,
    unreported: VecDeque<net::Write>,
}

struct Twin<'a> {
    rt: Runtime<'a>,
    journal: PathBuf,
    wires: BTreeMap<ConnectionGeneration, Wire>,
    _sockets: Vec<TcpStream>,
    /// Selections compared so far.
    selected: usize,
}

impl Twin<'_> {
    fn pull_wires(&mut self) {
        for wire in self.wires.values_mut() {
            while let Ok(write) = wire.rx.try_recv() {
                let payload = write.payload.as_ref().map(|p| p.as_slice().to_vec());
                wire.log.push(format!(
                    "{:02x?} {:02x?} {:?}",
                    write.bytes.as_slice(),
                    payload,
                    write.correlation
                ));
                wire.raw.push(write.bytes.as_slice().to_vec());
                wire.unreported.push_back(write);
            }
        }
    }

    /// One reactor pass without its clock-driven scans: writer results,
    /// the drain, the dispatch.
    fn pass(&mut self) -> Result<usize, String> {
        let before = self.selections();
        self.rt.writer_results().map_err(|f| f.code.to_string())?;
        let drained = self.rt.drain_inputs().map_err(|f| f.code.to_string());
        let selected = self.selections() - before;
        assert!(
            selected <= self.rt.limits.drain_steps,
            "a drain took more than drain_steps selections"
        );
        drained?;
        self.rt.dispatch().map_err(|f| f.code.to_string())?;
        self.pull_wires();
        Ok(selected)
    }

    fn selections(&self) -> usize {
        self.rt
            .selection_trace
            .as_ref()
            .map_or(0, |t| t.iter().filter(|e| e.starts_with("select ")).count())
    }

    /// The transport reports what it wrote of this connection, as its
    /// thread would: the first byte of a PUBLISH, then the whole frame.
    fn report_writes(&mut self, generation: ConnectionGeneration, count: usize) {
        self.pull_wires();
        let writes: Vec<_> = {
            let wire = self.wires.get_mut(&generation).expect("scripted wire");
            let n = count.min(wire.unreported.len());
            wire.unreported.drain(..n).collect()
        };
        for write in writes {
            let Some((effect, connection)) = write.correlation else {
                continue;
            };
            if matches!(write.report, net::WriteReport::None) {
                continue;
            }
            let publish = self.rt.frames.get(&effect).is_some_and(|f| {
                f.connection == connection
                    && matches!(f.kind, FrameKind::Publish | FrameKind::Publish0)
            });
            if publish && matches!(write.report, net::WriteReport::CompleteAndWireProgress) {
                self.rt
                    .queue(Input::FrameResult {
                        effect,
                        connection,
                        progress: FrameProgress::Started,
                    })
                    .unwrap();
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

    fn journal(&self) -> Vec<String> {
        fn strip(value: &mut serde_json::Value) {
            match value {
                serde_json::Value::Object(map) => {
                    // The process and the clocks differ between the twins:
                    // `time` is the wall clock of a record.
                    map.retain(|k, _| {
                        k != "pid"
                            && k != "time"
                            && !k.ends_with("_ns")
                            && !k.ends_with("_ms")
                            && k != "ms"
                    });
                    for v in map.values_mut() {
                        strip(v);
                    }
                }
                serde_json::Value::Array(items) => items.iter_mut().for_each(strip),
                _ => {}
            }
        }
        super::journal_file_text(&self.journal)
            .lines()
            .map(|line| {
                let mut value: serde_json::Value = serde_json::from_str(line).unwrap();
                strip(&mut value);
                value.to_string()
            })
            .collect()
    }
}

/// The two runtimes: `[queued, immediate]`.
struct Pair<'a> {
    t: [Twin<'a>; 2],
    actions: usize,
}

/// The random startup nonce of an epoch opening is the one value the two
/// stores do not share.
fn without_nonce(text: String) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text.as_str();
    while let Some(at) = rest.find("StartupNonce([") {
        out.push_str(&rest[..at]);
        out.push_str("StartupNonce(..)");
        rest = rest[at..]
            .find("])")
            .map_or("", |end| &rest[at + end + 2..]);
    }
    out.push_str(rest);
    out
}

fn first_difference(a: &[String], b: &[String]) -> String {
    let index = a
        .iter()
        .zip(b)
        .position(|(x, y)| x != y)
        .unwrap_or(a.len().min(b.len()));
    let line = |s: Option<&String>| {
        s.map_or_else(String::new, |s| {
            s.lines()
                .zip(
                    b.get(index)
                        .map_or("", String::as_str)
                        .lines()
                        .chain(std::iter::repeat("")),
                )
                .find(|(x, y)| x != y)
                .map_or_else(
                    || s.chars().take(600).collect(),
                    |(x, _)| x.chars().take(600).collect(),
                )
        })
    };
    let other = |s: Option<&String>, t: Option<&String>| match (s, t) {
        (Some(s), Some(t)) => s
            .lines()
            .zip(t.lines().chain(std::iter::repeat("")))
            .find(|(x, y)| x != y)
            .map_or_else(String::new, |(_, y)| y.chars().take(600).collect()),
        (_, t) => t.map_or_else(String::new, |t| t.chars().take(600).collect()),
    };
    format!(
        "entry {index} of {} / {}:\n queued:    {}\n immediate: {}",
        a.len(),
        b.len(),
        line(a.get(index)),
        other(a.get(index), b.get(index))
    )
}

impl<'a> Pair<'a> {
    /// Applies `action` to both runtimes, then compares them.
    #[track_caller]
    fn both<R: PartialEq + std::fmt::Debug>(
        &mut self,
        what: &str,
        mut action: impl FnMut(&mut Twin<'a>) -> R,
    ) -> R {
        let queued = action(&mut self.t[0]);
        let immediate = action(&mut self.t[1]);
        assert_eq!(queued, immediate, "{what}: the action's own result");
        self.compare(what);
        queued
    }

    #[track_caller]
    fn compare(&mut self, what: &str) {
        self.actions += 1;
        for twin in &mut self.t {
            twin.pull_wires();
        }
        let [q, i] = &mut self.t;
        // Compared, then dropped: each comparison covers the selections
        // since the previous one.
        let traces = [
            q.rt.selection_trace.replace(Vec::new()).unwrap_or_default(),
            i.rt.selection_trace.replace(Vec::new()).unwrap_or_default(),
        ];
        q.selected += traces[0]
            .iter()
            .filter(|e| e.starts_with("select "))
            .count();
        i.selected += traces[1]
            .iter()
            .filter(|e| e.starts_with("select "))
            .count();
        assert!(
            traces[0] == traces[1],
            "{what} (action {}): selections differ at {}",
            self.actions,
            first_difference(&traces[0], &traces[1])
        );
        let states = [
            vec![q.rt.differential_state()],
            vec![i.rt.differential_state()],
        ];
        assert!(
            states[0] == states[1],
            "{what}: state differs: {}",
            first_difference(&states[0], &states[1])
        );
        let wires = |t: &Twin<'_>| -> Vec<String> {
            t.wires
                .iter()
                .flat_map(|(g, w)| w.log.iter().map(move |l| format!("{g:?} {l}")))
                .collect()
        };
        let (wq, wi) = (wires(q), wires(i));
        assert!(
            wq == wi,
            "{what}: wire differs: {}",
            first_difference(&wq, &wi)
        );
        let (jq, ji) = (q.journal(), i.journal());
        assert!(
            jq == ji,
            "{what}: journal differs: {}",
            first_difference(&jq, &ji)
        );
        let stores = [
            vec![without_nonce(q.rt.writer.direct_mut().store_debug())],
            vec![without_nonce(i.rt.writer.direct_mut().store_debug())],
        ];
        assert!(
            stores[0] == stores[1],
            "{what}: store differs: {}",
            first_difference(&stores[0], &stores[1])
        );
        let executions = |t: &mut Twin<'_>| format!("{:?}", t.rt.writer.direct_mut().executions);
        assert_eq!(executions(q), executions(i), "{what}: store executions");
        assert_eq!(
            q.rt.immediate_replies, 0,
            "the queued variant took a shortcut"
        );
    }

    /// Passes until `done` holds for both, or `limit` passes.
    #[track_caller]
    fn settle(&mut self, what: &str, limit: usize, done: impl Fn(&Twin<'_>) -> bool) -> usize {
        for n in 0..limit {
            if done(&self.t[0]) && done(&self.t[1]) {
                return n;
            }
            self.both(what, |t| t.pass()).unwrap();
        }
        assert!(done(&self.t[0]) && done(&self.t[1]), "{what}: not settled");
        limit
    }

    fn immediate(&self) -> u64 {
        self.t[1].rt.immediate_replies
    }

    /// The packet identifiers of the frames of this kind (first byte) on
    /// the wire of `generation`, in order.
    fn ids(&self, generation: ConnectionGeneration, first: u8) -> Vec<u16> {
        self.t[0].wires[&generation]
            .raw
            .iter()
            .filter(|b| b.first() == Some(&first) && b.len() >= 4)
            .map(|b| u16::from_be_bytes([b[2], b[3]]))
            .collect()
    }

    /// The subscriber acknowledges the QoS 1 deliveries on its wire after
    /// the first `acked`; returns how many it has acknowledged.
    #[track_caller]
    fn ack_deliveries(&mut self, generation: ConnectionGeneration, acked: usize) -> usize {
        let delivered: Vec<u16> = self.t[0].wires[&generation]
            .raw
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

    /// The frames of this kind on the wire of `generation`.
    fn count(&self, generation: ConnectionGeneration, kind: u8) -> usize {
        self.t[0].wires[&generation]
            .raw
            .iter()
            .filter(|b| b.first().is_some_and(|f| f & 0xf0 == kind))
            .count()
    }

    /// A connected session `client` on both runtimes, with a scripted
    /// output lane of `slots` places.
    #[track_caller]
    fn open(
        &mut self,
        client: &[u8],
        version: codec::Version,
        slots: usize,
    ) -> ConnectionGeneration {
        let generation = self.connect_only(client, version, slots);
        self.settle("open", 16, |t| {
            t.rt.session_requests.is_empty() && t.rt.peers[&generation].connected
        });
        self.both("connack written", |t| t.report_writes(generation, 1));
        generation
    }

    /// A new connection's CONNECT, without waiting for its session.
    #[track_caller]
    fn connect_only(
        &mut self,
        client: &[u8],
        version: codec::Version,
        slots: usize,
    ) -> ConnectionGeneration {
        let generation = self.both("peer", |t| {
            let (generation, socket) = peer(&mut t.rt);
            let (tx, rx) = std::sync::mpsc::sync_channel(slots);
            let original = std::mem::replace(
                &mut t.rt.peers.get_mut(&generation).unwrap().io.outgoing,
                tx.into(),
            );
            t.wires.insert(
                generation,
                Wire {
                    rx,
                    _original: original,
                    log: Vec::new(),
                    raw: Vec::new(),
                    unreported: VecDeque::new(),
                },
            );
            t._sockets.push(socket);
            generation
        });
        self.both("connect", |t| {
            let connect = codec::Connect {
                version,
                expiry: SessionExpiry::Never,
                ..connect_packet(client)
            };
            t.rt.connect(generation, connect).map_err(|f| f.code)
        })
        .unwrap();
        generation
    }

    #[track_caller]
    fn packet(&mut self, generation: ConnectionGeneration, first: u8, body: &[u8]) {
        self.both("packet", |t| {
            t.rt.packet(generation, first, body.to_vec())
                .map_err(|f| f.code)
        })
        .unwrap();
    }

    #[track_caller]
    fn pass(&mut self) -> Result<usize, String> {
        self.both("pass", |t| t.pass())
    }

    #[track_caller]
    fn report(&mut self, generation: ConnectionGeneration, count: usize) {
        self.both("report", |t| t.report_writes(generation, count));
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
        self.settle("suback", 16, |t| {
            t.rt.inputs.is_empty() && t.rt.inflight.is_empty()
        });
        self.report(generation, 8);
        self.settle("suback written", 8, |t| t.rt.terminal_inputs.is_empty());
    }

    /// Scripts both stores, each with its own script from `make`.
    fn script<F: FnMut(&Recipe) -> ScriptedReply + 'static>(&mut self, make: impl Fn() -> F) {
        for twin in &mut self.t {
            twin.rt.writer.direct_mut().script = Some(Box::new(make()));
        }
    }
}

#[derive(Clone, Copy)]
struct TwinConfig {
    effect_box: usize,
    max_exchanges: u32,
    limits: Limits,
}

impl Default for TwinConfig {
    fn default() -> Self {
        Self {
            effect_box: 128,
            max_exchanges: 128,
            limits: Limits::BOUNDED,
        }
    }
}

fn with_twins(config: TwinConfig, test: impl FnOnce(&mut Pair<'_>)) {
    let directories = [Directory::new(), Directory::new()];
    let reading = SessionClockReading {
        domain: [0x5a; 32],
        tick: 1_000_000_000,
        civil: 0,
    };
    let cancel = Arc::new(AtomicBool::new(false));
    let mut opened = Vec::new();
    for directory in &directories {
        TEST_INCARNATION.with(|c| c.set(Some(0x0123_4567_89ab_cdef)));
        TEST_CLOCK_READING.with(|c| c.set(Some(reading)));
        let events = Events::open(&directory.0.join("events.jsonl")).unwrap();
        let (direct, boot) = DirectWriter::open(
            &mqttiumd_store_api::progress::Progress::default(),
            directory.0.join("store.sqlite"),
            events.clone(),
            Hooks::default(),
            cancel.clone(),
            None,
            false,
            crate::writer::StorageMode::Volatile {
                snapshot_interval: None,
            },
            crate::writer::limits(crate::writer::STORED_BYTES).into(),
            std::time::Duration::ZERO,
        )
        .unwrap();
        TEST_INCARNATION.with(|c| c.set(None));
        TEST_CLOCK_READING.with(|c| c.set(None));
        opened.push((direct, boot, events));
    }
    let [(mut d0, b0, e0), (mut d1, b1, e1)]: [_; 2] = opened.try_into().ok().unwrap();
    let mut twins = Vec::new();
    for (index, (direct, boot, events)) in [(&mut d0, b0, e0), (&mut d1, b1, e1)]
        .into_iter()
        .enumerate()
    {
        let mut rt = direct_runtime(
            direct,
            boot,
            events,
            config.effect_box,
            config.max_exchanges,
            config.limits,
        );
        rt.immediate_reply_off = index == 0;
        rt.selection_trace = Some(Vec::new());
        twins.push(Twin {
            rt,
            journal: directories[index].0.join("events.jsonl"),
            wires: BTreeMap::new(),
            _sockets: Vec::new(),
            selected: 0,
        });
    }
    let [q, i]: [_; 2] = twins.try_into().ok().unwrap();
    let mut pair = Pair {
        t: [q, i],
        actions: 0,
    };
    pair.compare("recovered");
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| test(&mut pair)));
    for twin in &mut pair.t {
        for (_, peer) in std::mem::take(&mut twin.rt.peers) {
            peer.io.close();
            twin.rt.retiring.push(peer.io);
        }
        let deadline = Instant::now() + Duration::from_secs(3);
        for mut connection in std::mem::take(&mut twin.rt.retiring) {
            while !connection.is_finished() && Instant::now() < deadline {
                thread::sleep(Duration::from_millis(1));
            }
            let _ = connection.join_finished();
        }
    }
    drop(pair);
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

/// A script: the first answer for packet identifier 7 is lost (the
/// command commits), every other command executes.
fn lose_first_answer_of_7() -> impl FnMut(&Recipe) -> ScriptedReply {
    let mut lost = false;
    move |recipe| {
        if source_packet_id(recipe) == Some(7) && !lost {
            lost = true;
            ScriptedReply::LoseAnswer
        } else {
            ScriptedReply::Execute
        }
    }
}

/// A script: the first answer for packet identifier `id` is lost (the
/// command commits), every other command executes.
fn lose_first_answer_of(id: u16) -> impl Fn() -> Box<dyn FnMut(&Recipe) -> ScriptedReply> {
    move || {
        let mut lost = false;
        Box::new(move |recipe| {
            if source_packet_id(recipe) == Some(id) && !lost {
                lost = true;
                ScriptedReply::LoseAnswer
            } else {
                ScriptedReply::Execute
            }
        })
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
// The shortcut fires where nothing competes.

/// One QoS 1 publication to one QoS 1 subscriber, nothing else queued:
/// the admission's result and the finish's result are each selected right
/// after the step that produced them, and the immediate variant takes the
/// shortcut for both.
#[test]
#[ignore = "the immediate store result was reverted (round 5): this test asserts that it fires"]
fn an_uncontended_admission_and_finish_take_the_shortcut() {
    with_twins(TwinConfig::default(), |pair| {
        let v5 = codec::Version::V5;
        let subscriber = pair.open(b"sub", v5, 64);
        pair.subscribe(subscriber, v5, 1);
        let publisher = pair.open(b"pub", v5, 64);
        let before = pair.immediate();
        pair.packet(publisher, 0x32, &publication(v5, 7, b'A'));
        pair.pass().unwrap();
        assert_eq!(pair.immediate(), before + 1, "uncontended admission");
        pair.report(subscriber, 8);
        pair.pass().unwrap();
        pair.packet(subscriber, 0x40, &[0, 1]);
        pair.pass().unwrap();
        assert_eq!(pair.immediate(), before + 2, "uncontended finish");
        assert_eq!(pair.ids(publisher, 0x40), [7]);
        pair.report(publisher, 8);
        pair.settle("idle", 8, |t| {
            t.rt.inputs.is_empty() && t.rt.terminal_inputs.is_empty()
        });
    });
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
    with_twins(TwinConfig::default(), |pair| {
        let case = format!("{version:?} QoS {qos} duplicate {duplicate}");
        let subscriber = pair.open(b"sub", version, 64);
        pair.subscribe(subscriber, version, qos);
        let publisher = pair.open(b"pub", version, 64);
        let other = pair.open(b"other", version, 64);
        pair.script(lose_first_answer_of_7);
        let header = 0x30 | (qos << 1);
        let ack = if qos == 1 { 0x40 } else { 0x50 };
        pair.packet(publisher, header, &publication(version, 7, b'A'));
        pair.packet(publisher, header, &publication(version, 8, b'B'));
        for _ in 0..4 {
            pair.pass().unwrap();
            pair.report(publisher, 8);
            pair.report(subscriber, 8);
        }
        assert_eq!(
            pair.ids(publisher, ack),
            Vec::<u16>::new(),
            "{case}: an ack left while 7 was unknown"
        );
        pair.packet(other, header, &publication(version, 7, b'C'));
        if duplicate {
            pair.packet(publisher, header | 0x08, &publication(version, 7, b'A'));
        }
        for _ in 0..3 {
            pair.pass().unwrap();
            pair.report(other, 8);
            pair.report(publisher, 8);
        }
        assert_eq!(
            pair.ids(other, ack),
            [7],
            "{case}: the independent connection progresses"
        );
        // A duplicate of 7 keeps the place of the first reception of 7:
        // the held answer of 8 still waits for it.
        assert_eq!(
            pair.ids(publisher, ack),
            Vec::<u16>::new(),
            "{case}: an ack left while 7 was unknown"
        );
        pair.both("deadlines", |t| t.fire_deadlines());
        for _ in 0..6 {
            pair.pass().unwrap();
            pair.report(publisher, 8);
            pair.report(subscriber, 8);
        }
        assert_eq!(
            pair.ids(publisher, ack),
            [7, 8],
            "{case}: the order of first reception"
        );
        if qos == 2 {
            pair.packet(publisher, 0x62, &[0, 7]);
            pair.packet(publisher, 0x62, &[0, 8]);
            for _ in 0..4 {
                pair.pass().unwrap();
                pair.report(publisher, 8);
            }
            assert_eq!(pair.ids(publisher, 0x70), [7, 8], "{case}: PUBCOMP order");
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
    with_twins(TwinConfig::default(), |pair| {
        let case = format!("{version:?} QoS {qos}");
        let subscriber = pair.open(b"sub", version, 64);
        pair.subscribe(subscriber, version, qos);
        let publisher = pair.open(b"pub", version, 64);
        pair.script(lose_first_answer_of(8));
        let header = 0x30 | (qos << 1);
        let ack = if qos == 1 { 0x40 } else { 0x50 };
        for (id, payload) in [(7, b'A'), (8, b'B'), (9, b'C')] {
            pair.packet(publisher, header, &publication(version, id, payload));
        }
        for _ in 0..4 {
            pair.pass().unwrap();
            pair.report(publisher, 8);
            pair.report(subscriber, 8);
        }
        assert_eq!(pair.ids(publisher, ack), [7], "{case}: 9 waits for 8");
        let first_serial = pair.both("serial of 8", |t| {
            t.rt.peers[&publisher].receiving_serial(8)
        });
        assert!(first_serial.is_some(), "{case}: 8 holds a receive slot");
        pair.packet(publisher, header | 0x08, &publication(version, 8, b'B'));
        for _ in 0..3 {
            pair.pass().unwrap();
            pair.report(publisher, 8);
        }
        assert_eq!(
            pair.ids(publisher, ack),
            [7],
            "{case}: the duplicate of 8 keeps its first place, before 9"
        );
        let refreshed = pair.both("credits after the duplicate", |t| {
            let peer = &t.rt.peers[&publisher];
            (
                peer.receiving_serial(8),
                (1..=16u16)
                    .filter(|id| peer.receiving_serial(*id).is_some())
                    .count(),
            )
        });
        assert_ne!(refreshed.0, first_serial, "{case}: the serial is refreshed");
        // 7 keeps its slot until its PUBCOMP at QoS 2.
        let held = if qos == 1 { 2 } else { 3 };
        assert_eq!(refreshed.1, held, "{case}: 8 holds one slot, not two");
        pair.both("deadlines", |t| t.fire_deadlines());
        for _ in 0..6 {
            pair.pass().unwrap();
            pair.report(publisher, 8);
            pair.report(subscriber, 8);
        }
        assert_eq!(
            pair.ids(publisher, ack),
            [7, 8, 9],
            "{case}: the order of first reception"
        );
        if qos == 2 {
            for id in [7u16, 8, 9] {
                pair.packet(publisher, 0x62, &id.to_be_bytes());
            }
            for _ in 0..4 {
                pair.pass().unwrap();
                pair.report(publisher, 8);
            }
            assert_eq!(
                pair.ids(publisher, 0x70),
                [7, 8, 9],
                "{case}: PUBCOMP order"
            );
        }
        let left = pair.both("credits at the end", |t| {
            let peer = &t.rt.peers[&publisher];
            (1..=16u16)
                .filter(|id| peer.receiving_serial(*id).is_some())
                .count()
        });
        assert_eq!(left, 0, "{case}: every receive slot is freed");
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
// A result in competition with other eligible inputs.

/// Two publishers' PUBLISH packets are read in one batch: the first
/// admission's result is produced while the second packet is older in
/// the ordinary lane, and must be selected after it.
#[test]
fn a_result_does_not_overtake_an_older_ordinary_input() {
    with_twins(TwinConfig::default(), |pair| {
        let v5 = codec::Version::V5;
        let subscriber = pair.open(b"sub", v5, 64);
        pair.subscribe(subscriber, v5, 1);
        let a = pair.open(b"a", v5, 64);
        let b = pair.open(b"b", v5, 64);
        pair.packet(a, 0x32, &publication(v5, 1, b'A'));
        pair.packet(b, 0x32, &publication(v5, 1, b'B'));
        pair.pass().unwrap();
        pair.report(subscriber, 8);
        pair.pass().unwrap();
        assert_eq!((pair.ids(a, 0x40), pair.ids(b, 0x40)), (vec![1], vec![1]));
    });
}

/// The subscriber's PUBACK for an earlier delivery (acknowledgement lane)
/// and a new PUBLISH arrive together: the finish's result is produced
/// while the PUBLISH is still queued.
#[test]
fn a_finish_result_does_not_overtake_a_queued_publication() {
    with_twins(TwinConfig::default(), |pair| {
        let v5 = codec::Version::V5;
        let subscriber = pair.open(b"sub", v5, 64);
        pair.subscribe(subscriber, v5, 1);
        let publisher = pair.open(b"pub", v5, 64);
        pair.packet(publisher, 0x32, &publication(v5, 1, b'A'));
        pair.pass().unwrap();
        pair.report(subscriber, 8);
        pair.report(publisher, 8);
        pair.pass().unwrap();
        pair.packet(subscriber, 0x40, &[0, 1]);
        pair.packet(publisher, 0x32, &publication(v5, 2, b'B'));
        pair.pass().unwrap();
        pair.report(subscriber, 8);
        pair.pass().unwrap();
        pair.packet(subscriber, 0x40, &[0, 2]);
        pair.pass().unwrap();
        assert_eq!(pair.ids(publisher, 0x40), [1, 2]);
        assert_eq!(pair.count(subscriber, 0x30), 2);
    });
}

/// One exchange slot: the second publication waits deferred until the
/// first one's PUBACK is written, then is retried ahead of the ordinary
/// lane; a third publication is queued behind it. The retried admission's
/// result competes with the remaining retries and the queued packet.
#[test]
fn a_result_keeps_its_place_behind_deferred_retries() {
    let config = TwinConfig {
        max_exchanges: 1,
        ..TwinConfig::default()
    };
    with_twins(config, |pair| {
        let v5 = codec::Version::V5;
        let subscriber = pair.open(b"sub", v5, 64);
        pair.subscribe(subscriber, v5, 1);
        let publisher = pair.open(b"pub", v5, 64);
        let second = pair.open(b"second", v5, 64);
        pair.packet(publisher, 0x32, &publication(v5, 1, b'A'));
        pair.packet(publisher, 0x32, &publication(v5, 2, b'B'));
        pair.packet(second, 0x32, &publication(v5, 3, b'C'));
        let mut acked = 0;
        for _ in 0..12 {
            pair.pass().unwrap();
            pair.report(publisher, 8);
            pair.report(second, 8);
            pair.report(subscriber, 8);
            acked = pair.ack_deliveries(subscriber, acked);
        }
        assert_eq!(pair.ids(publisher, 0x40), [1, 2]);
        assert_eq!(pair.ids(second, 0x40), [3]);
    });
}

/// A pass of one step: the admission is the last step, its result waits
/// for the next drain. With two steps the second publication is the last.
#[test]
fn a_result_produced_at_the_last_step_of_a_pass_waits_for_the_next() {
    for drain_steps in [1, 2] {
        let mut limits = Limits::BOUNDED;
        limits.drain_steps = drain_steps;
        with_twins(
            TwinConfig {
                limits,
                ..TwinConfig::default()
            },
            |pair| {
                let v5 = codec::Version::V5;
                let subscriber = pair.open(b"sub", v5, 64);
                pair.subscribe(subscriber, v5, 1);
                let publisher = pair.open(b"pub", v5, 64);
                pair.packet(publisher, 0x32, &publication(v5, 1, b'A'));
                pair.packet(publisher, 0x32, &publication(v5, 2, b'B'));
                for _ in 0..24 {
                    pair.pass().unwrap();
                    pair.report(subscriber, 8);
                    pair.report(publisher, 8);
                }
                assert_eq!(
                    pair.ids(publisher, 0x40),
                    [1, 2],
                    "drain_steps {drain_steps}"
                );
            },
        );
    }
}

/// Write reports (terminal lane) and receipt maintenance (control lane)
/// are queued beside a PUBLISH, with one terminal fact per pass: the
/// result is produced while those lanes still hold facts.
#[test]
fn a_result_keeps_its_place_behind_terminal_facts_and_control() {
    let mut limits = Limits::BOUNDED;
    limits.pass_facts = 1;
    with_twins(
        TwinConfig {
            limits,
            ..TwinConfig::default()
        },
        |pair| {
            let v5 = codec::Version::V5;
            let subscriber = pair.open(b"sub", v5, 64);
            pair.subscribe(subscriber, v5, 1);
            let publisher = pair.open(b"pub", v5, 64);
            for id in 1..=3u16 {
                let [h, l] = id.to_be_bytes();
                pair.packet(publisher, 0x32, &publication(v5, id, b'A' + h + l));
            }
            pair.pass().unwrap();
            pair.report(subscriber, 8);
            pair.report(publisher, 8);
            pair.packet(subscriber, 0x40, &[0, 1]);
            pair.packet(publisher, 0x32, &publication(v5, 4, b'D'));
            for _ in 0..8 {
                pair.pass().unwrap();
                pair.report(subscriber, 8);
                pair.report(publisher, 8);
            }
            assert_eq!(pair.ids(publisher, 0x40), [1, 2, 3, 4]);
        },
    );
}

/// 7's answer is unknown, 8 commits behind it, then after the resolution
/// the same connection reuses packet identifier 7 while 8's exchange is
/// still open (the identifier of a finished exchange is free again).
/// A takeover is not played here: the end of a real transport thread is
/// not scripted, and its timing reaches the closing lane.
#[test]
fn a_result_with_a_reused_packet_identifier() {
    with_twins(TwinConfig::default(), |pair| {
        let v5 = codec::Version::V5;
        let subscriber = pair.open(b"sub", v5, 64);
        pair.subscribe(subscriber, v5, 1);
        let publisher = pair.open(b"pub", v5, 64);
        pair.script(lose_first_answer_of_7);
        pair.packet(publisher, 0x32, &publication(v5, 7, b'A'));
        pair.packet(publisher, 0x32, &publication(v5, 8, b'B'));
        pair.pass().unwrap();
        pair.report(subscriber, 8);
        pair.both("deadlines", |t| t.fire_deadlines());
        let mut acked = 0;
        for _ in 0..4 {
            pair.pass().unwrap();
            pair.report(subscriber, 8);
            pair.report(publisher, 8);
            acked = pair.ack_deliveries(subscriber, acked);
        }
        pair.packet(publisher, 0x32, &publication(v5, 7, b'C'));
        for _ in 0..4 {
            pair.pass().unwrap();
            pair.report(subscriber, 8);
            pair.report(publisher, 8);
            acked = pair.ack_deliveries(subscriber, acked);
        }
        assert_eq!(pair.ids(publisher, 0x40), [7, 8, 7]);
    });
}

// ---------------------------------------------------------------------
// Capacity: a full box, then one place released.

/// The subscriber's output lane has one place, held by a write never
/// reported, and the core's box has four places: deliveries stay in the
/// box until it is full, and then an admission's result needs effect
/// places it does not have. The script makes one admission's answer
/// committed, one rejected, one unknown and one contradictory.
#[test]
fn results_waiting_for_effect_places_keep_their_place_and_run_once() {
    for kind in ["committed", "rejected", "unknown", "contradictory"] {
        let config = TwinConfig {
            effect_box: 8,
            ..TwinConfig::default()
        };
        with_twins(config, |pair| {
            let v5 = codec::Version::V5;
            let subscriber = pair.open(b"sub", v5, 64);
            pair.subscribe(subscriber, v5, 1);
            let publisher = pair.open(b"pub", v5, 64);
            // The subscriber's lane: one place, full.
            pair.both("full output", |t| {
                let (tx, rx) = std::sync::mpsc::sync_channel(1);
                tx.try_send(net::Write {
                    expiry: None,
                    correlation: None,
                    bytes: net::FrameBytes::from_slice(&[0xd0, 0]),
                    payload: None,
                    report: net::WriteReport::None,
                })
                .unwrap();
                let old = std::mem::replace(
                    &mut t.rt.peers.get_mut(&subscriber).unwrap().io.outgoing,
                    tx.into(),
                );
                let wire = t.wires.get_mut(&subscriber).unwrap();
                wire.rx = rx;
                wire._original = old;
            });
            let special = 9u16;
            let kind_owned = kind.to_owned();
            pair.script(|| {
                let kind_owned = kind_owned.clone();
                move |recipe: &Recipe| match (source_packet_id(recipe), kind_owned.as_str()) {
                    (Some(id), "rejected") if id == special => {
                        ScriptedReply::Answer(StoreReply::Outcome(StoreOutcome::RejectedCertain(
                            mqttiumd_contract::outcome::RejectReason::PreconditionFailed,
                        )))
                    }
                    (Some(id), "unknown") if id == special => ScriptedReply::LoseAnswer,
                    (Some(id), "contradictory") if id == special => {
                        ScriptedReply::Answer(StoreReply::Outcome(StoreOutcome::Committed(
                            CommitFacts::InboundReleased {
                                exchange: mqttiumd_contract::ids::ExchangeId {
                                    session: SessionId::new(999),
                                    generation: mqttiumd_contract::ids::ExchangeGeneration::new(1),
                                },
                            },
                        )))
                    }
                    _ => ScriptedReply::Execute,
                }
            });
            let mut outcome = Ok(0);
            for id in 1..=12u16 {
                pair.packet(publisher, 0x32, &publication(v5, id, b'a'));
                outcome = pair.pass();
                if outcome.is_err() {
                    break;
                }
                pair.report(publisher, 8);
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
                pair.both("drain one", |t| {
                    let wire = t.wires.get_mut(&subscriber).unwrap();
                    let _ = wire.rx.try_recv();
                });
                pair.pass().unwrap();
                pair.report(subscriber, 1);
                pair.report(publisher, 8);
                if kind == "unknown" {
                    pair.both("deadlines", |t| t.fire_deadlines());
                }
            }
            let executed = format!("{:?}", pair.t[0].rt.writer.direct_mut().executions);
            let ops: Vec<_> = pair.t[0]
                .rt
                .writer
                .direct_mut()
                .executions
                .iter()
                .map(|(op, _)| *op)
                .collect();
            let mut unique = ops.clone();
            unique.sort();
            unique.dedup();
            assert_eq!(
                unique.len(),
                ops.len(),
                "one store execution per operation: {executed}"
            );
        });
    }
}

/// Enough exchanges to fill the receipt window: the core waits for a
/// collection, the collection's reply comes back, and admissions go on.
#[test]
fn results_across_a_receipt_collection_keep_the_frontier() {
    with_twins(TwinConfig::default(), |pair| {
        let v5 = codec::Version::V5;
        let subscriber = pair.open(b"sub", v5, 256);
        pair.subscribe(subscriber, v5, 1);
        let publisher = pair.open(b"pub", v5, 256);
        let mut acked = 0;
        for round in 0..80u16 {
            let id = round % 60 + 1;
            pair.packet(publisher, 0x32, &publication(v5, id, b'x'));
            pair.pass().unwrap();
            pair.report(subscriber, 8);
            pair.report(publisher, 8);
            pair.pass().unwrap();
            acked = pair.ack_deliveries(subscriber, acked);
            pair.pass().unwrap();
        }
        assert_eq!(pair.ids(publisher, 0x40).len(), 80);
        // With the immediate store result (reverted in round 5) a shortcut
        // was taken here: `assert!(pair.immediate() > 0)`.
    });
}

// ---------------------------------------------------------------------
// Where the shortcut is forbidden.

/// With delivery shards the store is never direct: no selection takes the
/// shortcut.
#[test]
fn no_shortcut_with_delivery_shards() {
    with_runtime_layout(
        128,
        TestWriter::Sharded(NonZeroUsize::new(1).unwrap()),
        Hooks::default(),
        |runtime, _| {
            let (subscriber, mut sub) = connected(runtime, b"shard-sub");
            runtime
                .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
                .unwrap();
            assert_eq!(served_frame(runtime, &mut sub).0, 0x90);
            let (publisher, mut client) = connected(runtime, b"shard-pub");
            runtime.packet(publisher, 0x32, publish_body(1)).unwrap();
            assert_eq!(served_frame(runtime, &mut client).0, 0x40);
            assert_eq!(runtime.immediate_replies, 0);
        },
    );
}
