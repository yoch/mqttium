//! The four scenarios. Each reads its options, plays in the lanes and says
//! what the broker did not do.

use crate::lane::{Event, Lane, Plan};
use crate::measure::{Count, Histogram, SECOND, ms, now, total};
use crate::mqtt::{self, Publish, Stamp};
use crate::{Args, Outcome, Stage, Tool, measure, seconds};
use serde_json::{Map, Value, json};
use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering::Relaxed};
use std::time::{SystemTime, UNIX_EPOCH};

type Played = Result<Outcome, String>;

/// Which client receives which message: what connect, fill and drain agree
/// on. Clients go by groups of `recipients`, each with a topic of its own;
/// message `m` goes to group `m % groups`. Without recipients the messages
/// go to `topics` topics that no client subscribes to.
#[derive(Clone)]
struct Layout {
    prefix: String,
    clients: u32,
    recipients: u32,
    topics: u32,
}

impl Layout {
    fn check(&self) -> Result<(), String> {
        if self.recipients == 0 && self.topics == 0 {
            return Err("--topics is needed when --recipients is 0".to_owned());
        }
        if self.recipients > 0 && !self.clients.is_multiple_of(self.recipients) {
            return Err("--recipients must divide --clients".to_owned());
        }
        Ok(())
    }

    /// How many topics the messages go round.
    fn topics(&self) -> u64 {
        let groups = self.clients.checked_div(self.recipients);
        groups.unwrap_or(self.topics).into()
    }

    /// The topic number `n` of the messages.
    fn topic(&self, n: u64) -> String {
        if self.recipients > 0 {
            format!("{}/g/{n}", self.prefix)
        } else {
            format!("{}/r/{}/{}", self.prefix, n / 1000, n % 1000)
        }
    }

    /// The topic a client receives, by number.
    fn topic_of(&self, client: u32) -> u64 {
        (client / self.recipients).into()
    }
}

fn client_id(prefix: &str) -> Box<dyn Fn(u32) -> String + Send + Sync> {
    let prefix = prefix.to_owned();
    Box::new(move |i| format!("{prefix}-{i}"))
}

fn sum(lanes: &[Lane], count: Count) -> u64 {
    let counters: Vec<_> = lanes.iter().map(|l| &*l.counters).collect();
    total(&counters, count)
}

fn outcome(tool: Tool, lanes: Vec<Lane>) -> Outcome {
    let mut outcome = Outcome {
        tool,
        lanes,
        faults: Vec::new(),
        fields: Map::new(),
    };
    for (count, what) in [
        (Count::Refused, "clients refused"),
        (Count::Failed, "connections failed"),
        (Count::Lost, "connections lost"),
        (Count::SubscriptionsRefused, "subscriptions refused"),
        (Count::PingsUnanswered, "PINGREQ without an answer in time"),
        (Count::Foreign, "messages for somebody else"),
    ] {
        outcome.fault(sum(&outcome.lanes, count), what);
    }
    outcome
}

/// Runs turns until the clients of the lane are ready or gone.
fn settle(lane: &mut Lane) {
    while !lane.is_settled() && !lane.stop.load(Relaxed) {
        lane.turn(u64::MAX);
        lane.events.clear();
    }
}

/// Tells the messages of a run from those of another.
fn run_number() -> u64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    since.map_or(1, |t| t.as_nanos() as u64)
}

pub fn connect(mut stage: Stage, mut args: Args) -> Played {
    let layout = Layout {
        prefix: stage.prefix.clone(),
        clients: args.need("clients")?,
        recipients: args.get("recipients", 1)?,
        topics: 0,
    };
    let each: u32 = args.get("subs", 0)?;
    let on_one: u32 = args.get("subs-on-one", 0)?;
    let rate = args.get("rate", 1000.0)?;
    let hold = seconds(args.get("hold", 10.0)?);
    let leave_rate = args.get("leave-rate", rate)?;
    let expiry = args.get("session-expiry", u32::MAX)?;
    let persistent = args.get("persistent", false)?;
    let politely = match args.get("leave", "disconnect".to_owned())?.as_str() {
        "disconnect" => true,
        "close" => false,
        other => return Err(format!("--leave is disconnect or close, not {other}")),
    };
    if rate <= 0.0 || leave_rate < 0.0 {
        return Err("--rate is above 0, --leave-rate 0 or more".to_owned());
    }
    if each > 0 && on_one > 0 {
        return Err("--subs and --subs-on-one exclude each other".to_owned());
    }
    layout.check()?;
    stage.plan = Plan {
        clients: layout.clients,
        rate,
        expiry: persistent.then_some(expiry),
        qos: args.get("qos", 2)?,
        client_id: client_id(&stage.prefix),
        filters: Box::new(move |i| if i == 0 { each.max(on_one) } else { each }),
        ..stage.plan
    };
    let clients = layout.clients;
    let prefix = stage.prefix.clone();
    stage.plan.filter = Box::new(move |i, n| {
        if n == 0 {
            layout.topic(layout.topic_of(i))
        } else {
            format!("{prefix}/c/{i}/{n}")
        }
    });
    args.end()?;
    let until_eof = stage.until_eof;
    let (lanes, tool) = stage.play(|lane| {
        settle(lane);
        let end = if until_eof { u64::MAX } else { now() + hold };
        while now() < end && !lane.stop.load(Relaxed) {
            lane.turn(end);
            lane.events.clear();
        }
        lane.leave(politely, leave_rate);
    })?;
    let mut outcome = outcome(tool, lanes.into_iter().map(|(lane, ())| lane).collect());
    let gone = [Count::Refused, Count::Failed, Count::Lost, Count::Left];
    let gone: u64 = gone.iter().map(|&c| sum(&outcome.lanes, c)).sum();
    outcome.fault(
        u64::from(clients) - gone,
        "clients whose connection the broker left open, or never opened",
    );
    Ok(outcome)
}

/// What a fill knows of a message, one byte of the ledger each.
const UNSENT: u8 = b'-';
const SENT: u8 = b'?';
const ACKNOWLEDGED: u8 = b'+';
const REFUSED: u8 = b'x';

/// A publisher of a fill.
struct Publisher {
    /// Its next message; the publishers take turns.
    next: u64,
    /// The message and the time of each packet identifier in flight, from 1.
    flight: Vec<Option<(u64, u64)>>,
    free: Vec<u16>,
}

pub fn fill(mut stage: Stage, mut args: Args) -> Played {
    let layout = Layout {
        prefix: stage.prefix.clone(),
        clients: args.get("clients", 1)?,
        recipients: args.get("recipients", 1)?,
        topics: args.get("topics", 0)?,
    };
    let messages: u64 = args.need("messages")?;
    let publishers: u32 = args.get("publishers", 4)?;
    let size: usize = args.get("size", 100)?;
    let qos: u8 = args.get("qos", 1)?;
    let retain = args.get("retain", false)?;
    let expiry: Option<u32> = args.maybe("message-expiry")?;
    let window: u16 = args.get("window", 32)?;
    let rate: f64 = args.get("rate", 0.0)?;
    let stop_on_refusal = args.get("stop-on-refusal", false)?;
    let stall = seconds(args.get("stall", 30.0)?);
    let path: PathBuf = args.need("ledger")?;
    args.end()?;
    layout.check()?;
    if !(1..=2).contains(&qos) || size < Stamp::BYTES || window == 0 || publishers == 0 {
        return Err(format!(
            "--qos is 1 or 2, --size {} at least, --window and --publishers 1 at least",
            Stamp::BYTES
        ));
    }
    if expiry.is_some() && !stage.plan.v5 {
        return Err("--message-expiry needs MQTT 5".to_owned());
    }
    // Only then has a topic one publisher, and its messages an order.
    if retain && !layout.topics().is_multiple_of(publishers.into()) {
        return Err("--publishers must divide the number of retained topics".to_owned());
    }
    stage.plan.clients = publishers;
    stage.plan.client_id = client_id(&format!("{}-fill", stage.prefix));
    let run = run_number();
    let ledger: Vec<AtomicU8> = (0..messages).map(|_| AtomicU8::new(UNSENT)).collect();
    let accepted = AtomicU64::new(0);
    let before_refusal = AtomicU64::new(u64::MAX);
    let v5 = stage.plan.v5;

    let (lanes, tool) = stage.play(|lane| {
        settle(lane);
        let window = usize::from(window.min(lane.receive_maximum));
        let mut mine: Vec<Publisher> = (0..lane.len())
            .map(|p| Publisher {
                next: lane.id(p).into(),
                flight: vec![None; window],
                free: (1..=window as u16).rev().collect(),
            })
            .collect();
        let mut answered = Histogram::new();
        let begun = now();
        let mut progress = begun;
        let (mut out, mut events) = (Vec::new(), Vec::new());
        loop {
            let halted = lane.stop.load(Relaxed);
            let mut due = u64::MAX;
            let mut open = false;
            for (p, publisher) in mine.iter_mut().enumerate() {
                let p = p as u32;
                if !lane.is_ready(p) {
                    continue;
                }
                open |= publisher.free.len() < window;
                if halted || publisher.next >= messages {
                    continue;
                }
                open = true;
                out.clear();
                while publisher.next < messages && out.len() < 65536 && lane.is_drained(p) {
                    let seq = publisher.next;
                    let at = if rate > 0.0 {
                        begun + seconds(seq as f64 / rate)
                    } else {
                        now()
                    };
                    if at > now() {
                        due = due.min(at);
                        break;
                    }
                    let Some(pid) = publisher.free.pop() else {
                        break;
                    };
                    publisher.next += u64::from(publishers);
                    publisher.flight[usize::from(pid) - 1] = Some((seq, at));
                    progress = now();
                    ledger[seq as usize].store(SENT, Relaxed);
                    lane.count(Count::Sent);
                    let message = Publish {
                        topic: &layout.topic(seq % layout.topics()),
                        qos,
                        retain,
                        pid,
                        expiry,
                        stamp: Stamp { run, seq, due: at },
                        size,
                    };
                    mqtt::publish(&mut out, v5, &message);
                }
                lane.send(p, &out);
            }
            if !open {
                break;
            }
            if now() > progress + stall {
                break;
            }
            lane.turn(due);
            std::mem::swap(&mut events, &mut lane.events);
            for event in events.drain(..) {
                let Event::Answer {
                    client,
                    pid,
                    code,
                    at,
                } = event
                else {
                    continue;
                };
                let publisher = &mut mine[client as usize];
                let slot = publisher.flight.get_mut(usize::from(pid).wrapping_sub(1));
                let Some((seq, sent)) = slot.and_then(Option::take) else {
                    lane.count(Count::Foreign);
                    continue;
                };
                publisher.free.push(pid);
                progress = at;
                answered.record(at.saturating_sub(sent));
                lane.latency(at.saturating_sub(sent));
                let word = if code < 0x80 { ACKNOWLEDGED } else { REFUSED };
                ledger[seq as usize].store(word, Relaxed);
                if code < 0x80 {
                    accepted.fetch_add(1, Relaxed);
                    lane.count(Count::Acknowledged);
                } else {
                    before_refusal.fetch_min(accepted.load(Relaxed), Relaxed);
                    lane.count(Count::RefusedMessages);
                    if stop_on_refusal {
                        lane.stop.store(true, Relaxed);
                    }
                }
            }
        }
        let took = now() - begun;
        lane.leave(true, 0.0);
        (answered, took)
    })?;

    let head = json!({
        "run": run, "prefix": layout.prefix, "clients": layout.clients,
        "recipients": layout.recipients, "topics": layout.topics, "messages": messages,
        "publishers": publishers, "retain": retain,
    });
    let mut file = format!("{head}\n").into_bytes();
    file.extend(ledger.iter().map(|state| state.load(Relaxed)));
    std::fs::write(&path, file).map_err(|e| format!("{}: {e}", path.display()))?;

    let mut answered = Histogram::new();
    let mut took = 0;
    let mut kept = Vec::new();
    for (lane, (histogram, time)) in lanes {
        answered.merge(&histogram);
        took = took.max(time);
        kept.push(lane);
    }
    let mut outcome = outcome(tool, kept);
    let acknowledged = sum(&outcome.lanes, Count::Acknowledged);
    let refused = sum(&outcome.lanes, Count::RefusedMessages);
    let sent = sum(&outcome.lanes, Count::Sent);
    if !stop_on_refusal {
        outcome.fault(refused, "messages refused");
        outcome.fault(messages - sent, "messages not sent");
    }
    if layout.recipients > 0 {
        let unmatched = sum(&outcome.lanes, Count::Unmatched);
        outcome.fault(unmatched, "messages nobody subscribes to");
    }
    let unanswered = sent - acknowledged - refused;
    outcome.fault(unanswered, "messages without an answer");
    let fields = &mut outcome.fields;
    fields.insert("unanswered".into(), json!(unanswered));
    fields.insert("answer".into(), answered.json());
    fields.insert("fill_s".into(), json!(measure::s(took)));
    let rate = acknowledged * SECOND / took.max(1);
    fields.insert("acknowledged_per_s".into(), json!(rate));
    if refused > 0 {
        let before = before_refusal.load(Relaxed);
        fields.insert("acknowledged_before_refusal".into(), json!(before));
    }
    Ok(outcome)
}

/// A fill's account of its messages.
struct Ledger {
    run: u64,
    layout: Layout,
    publishers: u64,
    retain: bool,
    /// One state a message.
    messages: Vec<u8>,
}

impl Ledger {
    fn read(path: &PathBuf) -> Result<Self, String> {
        let bytes = std::fs::read(path).map_err(|e| format!("{}: {e}", path.display()))?;
        let bad = || format!("{} is not the ledger of a fill", path.display());
        let line = bytes.iter().position(|b| *b == b'\n').ok_or_else(bad)?;
        let head: Value = serde_json::from_slice(&bytes[..line]).map_err(|_| bad())?;
        let number = |name: &str| head[name].as_u64().ok_or_else(bad);
        let ledger = Self {
            run: number("run")?,
            layout: Layout {
                prefix: head["prefix"].as_str().ok_or_else(bad)?.to_owned(),
                clients: number("clients")? as u32,
                recipients: number("recipients")? as u32,
                topics: number("topics")? as u32,
            },
            publishers: number("publishers")?,
            retain: head["retain"].as_bool().ok_or_else(bad)?,
            messages: bytes[line + 1..].to_vec(),
        };
        if ledger.messages.len() as u64 != number("messages")? {
            return Err(bad());
        }
        Ok(ledger)
    }

    /// Counts what the ledger thinks of a message that arrived.
    fn judge(&self, lane: &Lane, seq: u64) -> bool {
        let state = self.messages[seq as usize];
        match state {
            ACKNOWLEDGED => {}
            REFUSED => lane.count(Count::RefusedDelivered),
            _ => lane.count(Count::InDoubt),
        }
        state == ACKNOWLEDGED
    }
}

pub fn drain(stage: Stage, mut args: Args) -> Played {
    let path: PathBuf = args.need("ledger")?;
    let ledger = Ledger::read(&path)?;
    if ledger.layout.recipients == 0 {
        read_retained(stage, args, ledger)
    } else {
        drain_sessions(stage, args, ledger)
    }
}

fn drain_sessions(mut stage: Stage, mut args: Args, ledger: Ledger) -> Played {
    let stall = seconds(args.get("stall", 10.0)?);
    stage.plan.rate = args.get("rate", 1000.0)?;
    stage.plan.clients = ledger.layout.clients;
    stage.plan.expiry = Some(args.get("session-expiry", u32::MAX)?);
    stage.plan.client_id = client_id(&ledger.layout.prefix);
    args.end()?;
    let topics = ledger.layout.topics();
    // The messages acknowledged for each topic, and the most one can have.
    let mut expected = vec![0u32; topics as usize];
    for (seq, _) in (0u64..)
        .zip(&ledger.messages)
        .filter(|(_, state)| **state == ACKNOWLEDGED)
    {
        expected[(seq % topics) as usize] += 1;
    }
    let most = (ledger.messages.len() as u64).div_ceil(topics);
    // With one publisher a topic, its messages have an order.
    let ordered = topics.is_multiple_of(ledger.publishers);

    let (lanes, tool) = stage.play(|lane| {
        // One bit a message of each client, and the last one it received.
        let mut seen = vec![0u64; (u64::from(lane.len()) * most).div_ceil(64) as usize];
        let mut last = vec![0u32; lane.len() as usize];
        let wanted =
            |lane: &Lane, client| expected[ledger.layout.topic_of(lane.id(client)) as usize];
        let mut missing: Vec<u32> = (0..lane.len()).map(|c| wanted(lane, c)).collect();
        let mut waiting = missing.iter().filter(|m| **m > 0).count();
        let begun = now();
        let (mut progress, mut done) = (begun, begun);
        let mut events = Vec::new();
        loop {
            let settled = lane.is_settled();
            // Then a second more, for what should not come.
            let quiet = if settled && waiting == 0 {
                SECOND
            } else {
                stall
            };
            if (settled && now() > progress + quiet) || lane.stop.load(Relaxed) {
                break;
            }
            lane.turn(u64::MAX);
            std::mem::swap(&mut events, &mut lane.events);
            for event in events.drain(..) {
                let (client, stamp, at) = match event {
                    Event::Message { client, stamp, at } => (client, stamp, at),
                    Event::Ready { .. } => {
                        progress = now();
                        continue;
                    }
                    _ => continue,
                };
                let topic = ledger.layout.topic_of(lane.id(client));
                let known = stamp.run == ledger.run && stamp.seq < ledger.messages.len() as u64;
                if !known || stamp.seq % topics != topic {
                    lane.count(Count::Foreign);
                    continue;
                }
                progress = at;
                let n = stamp.seq / topics;
                let bit = u64::from(client) * most + n;
                let word = &mut seen[(bit / 64) as usize];
                if *word >> (bit % 64) & 1 == 1 {
                    lane.count(Count::Duplicates);
                    continue;
                }
                *word |= 1 << (bit % 64);
                lane.count(Count::Delivered);
                let last = &mut last[client as usize];
                if ordered && (n as u32) < *last {
                    lane.count(Count::OutOfOrder);
                }
                *last = (*last).max(n as u32);
                if ledger.judge(lane, stamp.seq) {
                    let missing = &mut missing[client as usize];
                    *missing -= 1;
                    if *missing == 0 {
                        waiting -= 1;
                        done = at;
                    }
                }
            }
        }
        lane.leave(true, 0.0);
        let lost: u64 = missing.iter().map(|m| u64::from(*m)).sum();
        (lost, waiting as u64, done - begun)
    })?;

    let clients = u64::from(ledger.layout.clients);
    let (mut lost, mut short, mut took, mut kept) = (0, 0, 0, Vec::new());
    for (lane, (missing, sessions, time)) in lanes {
        lost += missing;
        short += sessions;
        took = took.max(time);
        kept.push(lane);
    }
    let mut outcome = outcome(tool, kept);
    let connected = sum(&outcome.lanes, Count::Connected);
    let present = sum(&outcome.lanes, Count::Resumed);
    outcome.fault(clients - connected, "sessions not connected");
    outcome.fault(connected - present, "sessions the broker had forgotten");
    outcome.fault(lost, "acknowledged messages missing");
    receptions(&mut outcome);
    let expected: u64 = expected.iter().map(|n| u64::from(*n)).sum();
    let owed = expected * u64::from(ledger.layout.recipients);
    let fields = &mut outcome.fields;
    fields.insert("expected".into(), json!(owed));
    fields.insert("missing".into(), json!(lost));
    fields.insert("sessions_short".into(), json!(short));
    fields.insert("drain_s".into(), json!(measure::s(took)));
    Ok(outcome)
}

fn receptions(outcome: &mut Outcome) {
    for (count, what) in [
        (Count::Duplicates, "messages received again"),
        (Count::OutOfOrder, "messages out of order"),
        (Count::RefusedDelivered, "messages delivered though refused"),
        (Count::Stale, "retained messages out of date"),
    ] {
        outcome.fault(sum(&outcome.lanes, count), what);
    }
}

/// One new client subscribes to the retained messages of a fill.
fn read_retained(mut stage: Stage, mut args: Args, ledger: Ledger) -> Played {
    let stall = seconds(args.get("stall", 10.0)?);
    let filter: String = args.get("filter", format!("{}/r/#", ledger.layout.prefix))?;
    args.end()?;
    if !ledger.retain {
        return Err("nobody received the messages of this fill, and none was retained".to_owned());
    }
    stage.one_lane();
    stage.plan.clients = 1;
    stage.plan.client_id = client_id(&format!("{}-reader", ledger.layout.prefix));
    stage.plan.filters = Box::new(|_| 1);
    let subscribed = filter.clone();
    stage.plan.filter = Box::new(move |_, _| subscribed.clone());
    // The last message acknowledged for each topic the filter selects.
    let topics = ledger.layout.topics();
    let selected: Vec<bool> = (0..topics)
        .map(|n| mqtt::matches(&filter, &ledger.layout.topic(n)))
        .collect();
    let mut newest: Vec<Option<u64>> = vec![None; topics as usize];
    for (seq, state) in (0u64..).zip(&ledger.messages) {
        let topic = (seq % topics) as usize;
        if *state == ACKNOWLEDGED && selected[topic] {
            newest[topic] = Some(seq);
        }
    }
    let expected = newest.iter().flatten().count();

    let (mut lanes, tool) = stage.play(|lane| {
        let mut seen = vec![false; topics as usize];
        let mut missing = expected;
        let (mut first, mut last) = (None, 0);
        let mut progress = now();
        let mut events = Vec::new();
        while !lane.stop.load(Relaxed) {
            let quiet = if missing == 0 { SECOND } else { stall };
            if now() > progress + quiet {
                break;
            }
            lane.turn(u64::MAX);
            std::mem::swap(&mut events, &mut lane.events);
            for event in events.drain(..) {
                let Event::Message { stamp, at, .. } = event else {
                    continue;
                };
                let topic = (stamp.seq % topics) as usize;
                let known = stamp.run == ledger.run && stamp.seq < ledger.messages.len() as u64;
                if !known || !selected[topic] {
                    lane.count(Count::Foreign);
                    continue;
                }
                progress = at;
                first.get_or_insert(at);
                last = at;
                if std::mem::replace(&mut seen[topic], true) {
                    lane.count(Count::Duplicates);
                    continue;
                }
                lane.count(Count::Delivered);
                ledger.judge(lane, stamp.seq);
                if let Some(newest) = newest[topic] {
                    missing -= 1;
                    if stamp.seq < newest {
                        lane.count(Count::Stale);
                    }
                }
            }
        }
        let since = |at: u64| at.saturating_sub(lane.greeted_at);
        let times = (first.map_or(0, since), since(last));
        lane.leave(true, 0.0);
        (missing, times)
    })?;

    let (lane, (missing, (first, last))) = lanes.remove(0);
    let mut outcome = outcome(tool, vec![lane]);
    outcome.fault(missing as u64, "retained messages missing");
    receptions(&mut outcome);
    let fields = &mut outcome.fields;
    fields.insert("filter".into(), json!(filter));
    fields.insert("expected".into(), json!(expected));
    fields.insert("missing".into(), json!(missing));
    fields.insert("first_after_ms".into(), json!(ms(first)));
    fields.insert("last_after_ms".into(), json!(ms(last)));
    Ok(outcome)
}

/// What a probe knows of a message; 0: due, and still to send.
const PUBLISHED: u8 = 1;
const ANSWERED: u8 = 2;
const RECEIVED: u8 = 4;

/// The messages of one QoS of a probe.
struct Flow {
    latency: Histogram,
    duplicates: u64,
    /// The longest a subscriber went without a message.
    silence: u64,
}

struct Pair {
    pid: u16,
    in_flight: u16,
    /// Messages due while the broker allows no more in flight.
    held: VecDeque<u64>,
    /// When the subscriber last received a message of each QoS.
    last: [u64; 2],
}

/// Message `n` goes to pair `n / 2 % pairs`, at QoS `n % 2`: the pairs and
/// the QoS alternate, evenly spaced. Client `2 * pair` publishes, the next
/// one subscribes.
struct Probe {
    prefix: String,
    v5: bool,
    size: usize,
    run: u64,
    begun: u64,
    period: f64,
    /// The state of every message due so far.
    states: Vec<u8>,
    flight: HashMap<(u32, u16), u64>,
    pairs: Vec<Pair>,
    flows: [Flow; 2],
    late: Histogram,
    answered: Histogram,
    out: Vec<u8>,
}

fn probe_topic(prefix: &str, pair: u32, qos: u32) -> String {
    format!("{prefix}/p/{pair}/{qos}")
}

impl Probe {
    fn due(&self, n: u64) -> u64 {
        self.begun + (n as f64 * self.period) as u64
    }

    fn place(&self, n: u64) -> (u32, usize) {
        ((n / 2 % self.pairs.len() as u64) as u32, (n % 2) as usize)
    }

    /// Sends a message that is due, or holds it.
    fn send(&mut self, lane: &mut Lane, n: u64) {
        let (number, qos) = self.place(n);
        let due = self.due(n);
        let pair = &mut self.pairs[number as usize];
        if qos == 1 {
            if pair.in_flight >= lane.receive_maximum {
                return pair.held.push_back(n);
            }
            pair.in_flight += 1;
            pair.pid = pair.pid % u16::MAX + 1;
            self.flight.insert((number, pair.pid), n);
        }
        let message = Publish {
            topic: &probe_topic(&self.prefix, number, qos as u32),
            qos: qos as u8,
            retain: false,
            pid: pair.pid,
            expiry: None,
            stamp: Stamp {
                run: self.run,
                seq: n,
                due,
            },
            size: self.size,
        };
        self.out.clear();
        mqtt::publish(&mut self.out, self.v5, &message);
        lane.send(2 * number, &self.out);
        lane.count(Count::Sent);
        self.states[n as usize] = PUBLISHED;
        self.late.record(now().saturating_sub(due));
    }

    fn answer(&mut self, lane: &mut Lane, client: u32, pid: u16, code: u8, at: u64) {
        let Some(n) = self.flight.remove(&(client / 2, pid)) else {
            return lane.count(Count::Foreign);
        };
        self.answered.record(at.saturating_sub(self.due(n)));
        if code < 0x80 {
            self.states[n as usize] |= ANSWERED;
            lane.count(Count::Acknowledged);
        } else {
            lane.count(Count::RefusedMessages);
        }
        let pair = &mut self.pairs[(client / 2) as usize];
        pair.in_flight -= 1;
        if let Some(held) = pair.held.pop_front() {
            self.send(lane, held);
        }
    }

    fn receive(&mut self, lane: &Lane, client: u32, stamp: Stamp, at: u64) {
        let (number, qos) = self.place(stamp.seq);
        let known = stamp.run == self.run && stamp.seq < self.states.len() as u64;
        if !known || client != 2 * number + 1 {
            return lane.count(Count::Foreign);
        }
        let flow = &mut self.flows[qos];
        let last = &mut self.pairs[number as usize].last[qos];
        flow.silence = flow.silence.max(at.saturating_sub(*last));
        *last = at;
        let state = &mut self.states[stamp.seq as usize];
        if *state & RECEIVED > 0 {
            flow.duplicates += 1;
            return lane.count(Count::Duplicates);
        }
        *state |= RECEIVED;
        lane.count(Count::Delivered);
        let latency = at.saturating_sub(stamp.due);
        flow.latency.record(latency);
        lane.latency(latency);
    }

    /// Plays until `end`, then waits for the last messages `grace` at most.
    /// A lost connection ends it: what was on its way is lost.
    fn play(&mut self, lane: &mut Lane, end: u64, grace: u64) {
        let mut events = Vec::new();
        let mut stopped = None;
        loop {
            let broken = (0..lane.len()).any(|client| !lane.is_ready(client));
            let mut next = self.due(self.states.len() as u64);
            while !broken && stopped.is_none() && next <= now() && next < end {
                self.states.push(0);
                self.send(lane, self.states.len() as u64 - 1);
                next = self.due(self.states.len() as u64);
            }
            if next >= end || lane.stop.load(Relaxed) {
                stopped.get_or_insert_with(now);
            }
            if let Some(stopped) = stopped {
                let all = self.states.iter().all(|state| state & RECEIVED > 0);
                if all || now() > stopped + grace {
                    break;
                }
                next = u64::MAX;
            }
            if broken {
                break;
            }
            lane.turn(next);
            std::mem::swap(&mut events, &mut lane.events);
            for event in events.drain(..) {
                match event {
                    Event::Ready { .. } | Event::Gone { .. } => {}
                    Event::Answer {
                        client,
                        pid,
                        code,
                        at,
                    } => self.answer(lane, client, pid, code, at),
                    Event::Message { client, stamp, at } => self.receive(lane, client, stamp, at),
                }
            }
        }
        // A message that never came: the silence lasts to the end.
        let over = now();
        for n in 0..self.states.len() as u64 {
            if self.states[n as usize] & RECEIVED == 0 {
                let (number, qos) = self.place(n);
                let last = self.pairs[number as usize].last[qos];
                self.flows[qos].silence = self.flows[qos].silence.max(over - last);
            }
        }
    }

    /// What became of the messages of one QoS.
    fn flow(&self, qos: usize) -> Value {
        let states = self.states.iter().skip(qos).step_by(2);
        let count = |of: fn(u8) -> bool| states.clone().filter(|state| of(**state)).count();
        let flow = &self.flows[qos];
        json!({
            "due": count(|_| true),
            "sent": count(|s| s & PUBLISHED > 0),
            "received": count(|s| s & RECEIVED > 0),
            "lost": count(|s| s & PUBLISHED > 0 && s & RECEIVED == 0),
            "lost_though_acknowledged": count(|s| s & ANSWERED > 0 && s & RECEIVED == 0),
            "duplicates": flow.duplicates,
            "latency": flow.latency.json(),
            "longest_silence_ms": ms(flow.silence),
        })
    }
}

pub fn probe(mut stage: Stage, mut args: Args) -> Played {
    let rate: f64 = args.get("rate", 100.0)?;
    let pairs: u32 = args.get("pairs", 1)?;
    let size: usize = args.get("size", 64)?;
    let time = seconds(args.get("seconds", 10.0)?);
    let grace = seconds(args.get("grace", 5.0)?);
    args.end()?;
    if rate <= 0.0 || pairs == 0 || size < Stamp::BYTES {
        return Err(format!(
            "--rate and --pairs are above 0, --size {} at least",
            Stamp::BYTES
        ));
    }
    stage.one_lane();
    stage.plan.clients = 2 * pairs;
    stage.plan.client_id = client_id(&format!("{}-probe", stage.prefix));
    stage.plan.filters = Box::new(|i| if i % 2 == 1 { 2 } else { 0 });
    let prefix = stage.prefix.clone();
    stage.plan.filter = Box::new(move |i, n| probe_topic(&prefix, i / 2, n));
    stage.plan.qos = 1;
    let (prefix, v5, until_eof) = (stage.prefix.clone(), stage.plan.v5, stage.until_eof);

    let (mut lanes, tool) = stage.play(|lane| {
        settle(lane);
        let begun = now() + SECOND / 10;
        let flow = || Flow {
            latency: Histogram::new(),
            duplicates: 0,
            silence: 0,
        };
        let pair = |_| Pair {
            pid: 0,
            in_flight: 0,
            held: VecDeque::new(),
            last: [begun; 2],
        };
        let mut probe = Probe {
            prefix: prefix.clone(),
            v5,
            size,
            run: run_number(),
            begun,
            period: SECOND as f64 / (rate * f64::from(2 * pairs)),
            states: Vec::new(),
            flight: HashMap::new(),
            pairs: (0..pairs).map(pair).collect(),
            flows: [flow(), flow()],
            late: Histogram::new(),
            answered: Histogram::new(),
            out: Vec::new(),
        };
        let end = if until_eof { u64::MAX } else { begun + time };
        probe.play(lane, end, grace);
        lane.leave(true, 0.0);
        probe
    })?;
    let (lane, probe) = lanes.remove(0);
    let mut outcome = outcome(tool, vec![lane]);
    let lost = |s: &&u8| **s & (PUBLISHED | RECEIVED) == PUBLISHED;
    let lost = probe.states.iter().filter(lost).count();
    outcome.fault(lost as u64, "messages lost");
    let held = probe.states.iter().filter(|s| **s == 0).count();
    outcome.fault(held as u64, "messages due and never sent");
    outcome.fault(
        sum(&outcome.lanes, Count::RefusedMessages),
        "messages refused",
    );
    receptions(&mut outcome);
    let fields = &mut outcome.fields;
    fields.insert("qos0".into(), probe.flow(0));
    fields.insert("qos1".into(), probe.flow(1));
    fields.insert("answer".into(), probe.answered.json());
    fields.insert("sent_late".into(), probe.late.json());
    Ok(outcome)
}
