//! The topics that the broker publishes about itself, `$SYS/broker/...`, under
//! the names and in the forms of Mosquitto's (`sys_interval`).
//!
//! A value is read from a count that the broker keeps anyway, or that the
//! thread that makes it keeps for itself. It is a live message at QoS 0
//! (`Owner::broker_message`): nothing is stored. Every `sys_interval` the
//! values are read, and those that changed go to the clients that subscribe to
//! them; a new subscription is given the values as they were last read, with
//! RETAIN 1. While nobody subscribes, the broker does not wake for them: they
//! are read by the first pass after their time.
//!
//! The records of the journal are published in the same way, each once, for the
//! clients that subscribe to them as it is written (`log_dest topic`).
use super::wait_bound::{DeadlineSource, OwedInstant};
use super::{Failure, Runtime, event_failure};
use crate::codec::Packet;
use crate::events::sink::{self, ForTopics, QUEUE_LINES};
use crate::events::{Events, LocalTallies};
use crate::net::Traffic;
use crate::wake::Wake;
use crate::writer::StoredMessages;
use mqttiumd_contract::ids::SessionId;
use mqttiumd_contract::packet::{InboundPacket, SharedBytes};
use mqttiumd_contract::pubsub::{LiveOrigin, Qos0DropReason, Qos0Origin};
use mqttiumd_core::owner::{LiveQos0Batch, Population, TopicOutcome};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::{Duration, Instant};

const PREFIX: &str = "$SYS/broker/";
const VERSION: &str = concat!("mqttiumd version ", env!("CARGO_PKG_VERSION"));

/// The averages of `load/...`, with their time in seconds.
const WINDOWS: [(&str, f64); 3] = [("1min", 60.0), ("5min", 300.0), ("15min", 900.0)];
const COUNTS: usize = 22;
const FLOWS: usize = 9;

/// What the coordinator counts for these topics alone, since the start.
#[derive(Clone, Copy, Default)]
pub(super) struct Counts {
    /// The transports accepted, refused at a limit or not.
    pub(super) sockets: u64,
    connects: u64,
    publishes: u64,
    payload_bytes: u64,
    /// The sessions that their Session Expiry Interval ended.
    pub(super) expired: u64,
}

impl Counts {
    /// A connection has given `packet`.
    #[inline]
    pub(super) fn received(&mut self, packet: &Packet) {
        match packet {
            Packet::Core(InboundPacket::Publish { payload, .. }) => {
                self.publishes += 1;
                self.payload_bytes += payload.len() as u64;
            }
            Packet::Connect(_) => self.connects += 1,
            _ => {}
        }
    }
}

/// What the values are made of, read at once.
#[derive(Clone, Copy, Default)]
struct Figures {
    owner: Population,
    stored: StoredMessages,
    carried: Traffic,
    counts: Counts,
    /// The copies that had no room.
    dropped: u64,
}

impl Figures {
    fn counts(&self, maximum: u64) -> [(&'static str, u64); COUNTS] {
        let Self {
            owner,
            stored,
            carried,
            counts,
            dropped,
        } = self;
        let [sessions, connected, subscriptions] =
            [owner.sessions, owner.connected, owner.subscriptions].map(|count| count as u64);
        let disconnected = sessions.saturating_sub(connected);
        [
            ("clients/total", sessions),
            ("clients/maximum", maximum),
            ("clients/connected", connected),
            ("clients/active", connected),
            ("clients/disconnected", disconnected),
            ("clients/inactive", disconnected),
            ("clients/expired", counts.expired),
            ("subscriptions/count", subscriptions),
            ("retained messages/count", stored.retained),
            ("messages/stored", stored.count),
            ("store/messages/count", stored.count),
            ("store/messages/bytes", stored.payload_bytes),
            ("messages/received", carried.packets_received),
            ("messages/sent", carried.packets_sent),
            ("bytes/received", carried.bytes_received),
            ("bytes/sent", carried.bytes_sent),
            ("publish/messages/received", counts.publishes),
            ("publish/messages/sent", carried.publishes_sent),
            ("publish/messages/dropped", *dropped),
            ("publish/bytes/received", counts.payload_bytes),
            ("publish/bytes/sent", carried.payload_sent),
            ("connections/socket/count", counts.sockets),
        ]
    }

    /// The counts whose loads are published.
    fn flows(&self) -> [(&'static str, u64); FLOWS] {
        let Self {
            carried,
            counts,
            dropped,
            ..
        } = self;
        [
            ("messages/received", carried.packets_received),
            ("messages/sent", carried.packets_sent),
            ("publish/received", counts.publishes),
            ("publish/sent", carried.publishes_sent),
            ("publish/dropped", *dropped),
            ("bytes/received", carried.bytes_received),
            ("bytes/sent", carried.bytes_sent),
            ("sockets", counts.sockets),
            ("connections", counts.connects),
        ]
    }
}

/// A count, and the averages of what it grows by in a minute.
#[derive(Clone, Copy, Default)]
struct Load {
    counted: u64,
    averages: [f64; WINDOWS.len()],
}

impl Load {
    /// The count is `now`, `elapsed` seconds after the last reading: each
    /// average moves towards the rate since then as Mosquitto's does.
    fn read(&mut self, now: u64, elapsed: f64) {
        let grown = now.wrapping_sub(self.counted);
        self.counted = now;
        let rate = grown as f64 * 60.0 / elapsed;
        for (average, (_, window)) in self.averages.iter_mut().zip(WINDOWS) {
            *average = rate + (-elapsed / window).exp() * (*average - rate);
        }
    }
}

/// `message`, unless its receivers are too many: nobody is given it then, and
/// the journal counts them.
fn allowed(
    message: Result<Option<LiveQos0Batch>, u32>,
    events: &Events,
    tallies: &LocalTallies,
) -> Result<Option<LiveQos0Batch>, Failure> {
    message.or_else(|receivers| {
        let origin = Qos0Origin::Live(LiveOrigin::Broker { present: false });
        let events = events.counted(tallies);
        let counted =
            events.qos0_dropped(origin, None, receivers, Qos0DropReason::CapacityExceeded);
        counted.map(|()| None).map_err(event_failure)
    })
}

/// A topic, with its value as it was last read.
struct Topic {
    name: SharedBytes,
    text: SharedBytes,
    /// Whether that value has still to go to the subscribers.
    changed: bool,
}

fn shared(text: &str) -> SharedBytes {
    SharedBytes::copy_from(text.as_bytes(), text.len()).expect("no more than its own length")
}

/// A subscription that is owed the present values.
pub(super) struct Reader {
    session: SessionId,
    filter: SharedBytes,
    /// How many of the topics it has had its turn for.
    past: usize,
}

/// The topics of the broker, and when they are read again.
pub(crate) struct SysTree {
    /// `sys_interval`; `None`: 0, there are none.
    interval: Option<Duration>,
    started: Instant,
    /// When the values were last read, and when they are read again.
    read_at: Instant,
    due: OwedInstant<{ DeadlineSource::SysTopics as u8 }>,
    pub(super) counts: Counts,
    /// What the connections of the process had carried at the start: a program
    /// may run one broker after another.
    before: Traffic,
    /// The highest `clients/total` of a reading.
    maximum: u64,
    loads: [Load; FLOWS],
    /// Under the end of their name.
    topics: BTreeMap<String, Topic>,
    /// The messages of a reading that go to the clients, in order.
    leaving: VecDeque<LiveQos0Batch>,
    /// The subscriptions that are owed the present values, in turn. A message
    /// is made when it leaves, so that what waits is bounded by the
    /// subscriptions and has the last value.
    pub(super) readers: VecDeque<Reader>,
    /// The records of `log_dest topic`.
    log: Option<ForTopics>,
}

/// How many records of the journal are published in one pass.
const RECORDS: usize = 64;

/// Mosquitto's topic for a record of this severity.
fn topic_of(severity: u8) -> &'static str {
    match severity {
        sink::SEVERITY_ERROR => "$SYS/broker/log/E",
        sink::SEVERITY_WARNING => "$SYS/broker/log/W",
        sink::SEVERITY_NOTICE => "$SYS/broker/log/N",
        _ => "$SYS/broker/log/I",
    }
}

impl SysTree {
    /// The topics of a broker that starts at `now`: their first reading is due.
    pub(crate) fn new(interval: u16, now: Instant) -> Self {
        let interval = (interval != 0).then(|| Duration::from_secs(interval.into()));
        let mut due = OwedInstant::NONE;
        due.set(interval.map(|_| now));
        Self {
            interval,
            started: now,
            read_at: now,
            due,
            counts: Counts::default(),
            before: crate::net::carried(),
            maximum: 0,
            loads: [Load::default(); FLOWS],
            topics: BTreeMap::new(),
            leaving: VecDeque::new(),
            readers: VecDeque::new(),
            log: None,
        }
    }

    /// The same, with the records of `log_dest topic` if there is one. `wake`
    /// is that of the coordinator.
    pub(crate) fn with_log(mut self, log: Option<ForTopics>, wake: &Wake) -> Self {
        if let Some(log) = &log {
            log.some.install(wake);
        }
        self.log = log;
        self
    }

    /// Tests: `time` has passed since the last reading.
    #[cfg(test)]
    pub(super) fn passes(&mut self, time: Duration) {
        self.started -= time;
        self.read_at -= time;
        self.due.set(self.due.get().map(|due| due - time));
    }

    fn say(&mut self, topic: &str, text: &str) {
        match self.topics.get_mut(topic) {
            Some(held) if held.text.as_slice() == text.as_bytes() => {}
            Some(held) => {
                held.text = shared(text);
                held.changed = true;
            }
            None => {
                let held = Topic {
                    name: shared(&format!("{PREFIX}{topic}")),
                    text: shared(text),
                    changed: true,
                };
                self.topics.insert(topic.to_owned(), held);
            }
        }
    }

    /// Every value at `now`.
    fn read(&mut self, now: Instant, figures: &Figures) {
        let elapsed = now.saturating_duration_since(self.read_at).as_secs_f64();
        self.maximum = self.maximum.max(figures.owner.sessions as u64);
        self.say("version", VERSION);
        let uptime = now.saturating_duration_since(self.started).as_secs();
        self.say("uptime", &format!("{uptime} seconds"));
        for (topic, count) in figures.counts(self.maximum) {
            self.say(topic, &count.to_string());
        }
        for (at, (flow, count)) in figures.flows().into_iter().enumerate() {
            if elapsed > 0.0 {
                self.loads[at].read(count, elapsed);
            }
            for ((window, _), average) in WINDOWS.iter().zip(self.loads[at].averages) {
                self.say(&format!("load/{flow}/{window}"), &format!("{average:.2}"));
            }
        }
        self.read_at = now;
    }
}

impl Runtime<'_> {
    /// Gives the new subscribers of the topics the present values, then reads
    /// the topics when their time has come and gives those that changed.
    #[inline]
    pub(super) fn sys_topics_at(&mut self, now: Instant) -> Result<(), Failure> {
        let new = self.owner.take_new_broker_readers();
        if !new.is_empty() {
            self.owe_present_values(new);
        }
        if !self.sys.leaving.is_empty() {
            self.give_sys_messages()?;
        }
        if !self.sys.readers.is_empty() {
            self.give_present_values()?;
        }
        if self.sys.due.get().is_some_and(|due| due <= now) {
            self.read_sys_topics(now)?;
            self.give_sys_messages()?;
        }
        if self.sys.leaving.is_empty() && self.sys.log.as_ref().is_some_and(|log| log.some.take()) {
            self.publish_records()?;
        }
        Ok(())
    }

    /// The subscriptions `new` are owed the present values, from the first.
    #[cold]
    pub(super) fn owe_present_values(&mut self, new: Vec<(SessionId, SharedBytes)>) {
        let readers = &mut self.sys.readers;
        readers.extend(new.into_iter().map(|(session, filter)| Reader {
            session,
            filter,
            past: 0,
        }));
        // A client may ask again and again before its turn comes: the last
        // time it asked is the one that counts.
        if readers.len() > 2 * self.owner.broker_subscriptions() {
            let mut kept = BTreeSet::new();
            for reader in std::mem::take(readers).into_iter().rev() {
                if self.owner.subscribes(reader.session, &reader.filter)
                    && kept.insert((reader.session, reader.filter.clone()))
                {
                    readers.push_front(reader);
                }
            }
        }
    }

    /// Gives the present values to the subscriptions that are owed them, each
    /// in its turn. One whose message finds no place goes on at the next pass,
    /// after the others.
    #[cold]
    fn give_present_values(&mut self) -> Result<(), Failure> {
        while let Some(mut reader) = self.sys.readers.pop_front() {
            if !self.owner.subscribes(reader.session, &reader.filter) {
                continue;
            }
            while let Some(topic) = self.sys.topics.values().nth(reader.past) {
                let (filter, name) = (reader.filter.as_slice(), topic.name.as_slice());
                let present = mqttiumd_contract::topic::matches(filter, name)
                    .then(|| {
                        let reader = (reader.session, &reader.filter);
                        (self.owner).broker_message_to(reader, &topic.name, &topic.text)
                    })
                    .flatten();
                if let Some(message) = present
                    && self.give_sys_message(message)?.is_some()
                {
                    self.sys.readers.push_back(reader);
                    return Ok(());
                }
                reader.past += 1;
            }
        }
        Ok(())
    }

    /// The records written since the last pass go to the clients that read
    /// their topics; without one, they are for nobody.
    #[cold]
    fn publish_records(&mut self) -> Result<(), Failure> {
        let Some(log) = &self.sys.log else {
            return Ok(());
        };
        let read = self.owner.broker_subscriptions() != 0;
        let most = if read { RECORDS } else { QUEUE_LINES };
        let mut published = 0;
        for record in log.lines.try_iter().take(most) {
            published += 1;
            if read {
                let line = record.line.strip_suffix(b"\n").unwrap_or(&record.line);
                let line = SharedBytes::copy_from(line, line.len()).expect("its own length");
                let message =
                    (self.owner).broker_message(&shared(topic_of(record.severity)), &line);
                let message = allowed(message, &self.events, &self.local_tallies)?;
                self.sys.leaving.extend(message);
            }
        }
        if published == most {
            log.some.raise();
        }
        self.give_sys_messages()
    }

    /// When the wait has to end for `sys_topics_at`: only while somebody
    /// subscribes to the topics.
    #[inline]
    pub(super) fn sys_topics_due(&self) -> Option<Instant> {
        (self.sys.due.get()).filter(|_| self.owner.broker_subscriptions() != 0)
    }

    #[cold]
    fn read_sys_topics(&mut self, now: Instant) -> Result<(), Failure> {
        let Some(interval) = self.sys.interval else {
            return Ok(());
        };
        self.sys.due.defer(now, now + interval);
        if !self.sys.leaving.is_empty() {
            // The clients have still to be given the last ones: the values are
            // read a time later.
            return Ok(());
        }
        // Those that wait in memory for the clients are messages held too.
        let mut stored = self.writer.stored();
        let waiting = self.owner.memory_lines_taken();
        stored.count += waiting.messages;
        stored.payload_bytes += waiting.payload;
        let figures = Figures {
            owner: self.owner.population(),
            stored,
            carried: crate::net::carried().since(self.sys.before),
            counts: self.sys.counts,
            dropped: self.events.copies_dropped(),
        };
        self.sys.read(now, &figures);
        for topic in self.sys.topics.values_mut() {
            if !std::mem::take(&mut topic.changed) {
                continue;
            }
            let message = self.owner.broker_message(&topic.name, &topic.text);
            let message = allowed(message, &self.events, &self.local_tallies)?;
            self.sys.leaving.extend(message);
        }
        Ok(())
    }

    /// Gives the messages of the last reading. One that finds no place waits,
    /// with those that follow it, for the next pass; nobody waits for them once
    /// the last subscription has ended.
    #[cold]
    fn give_sys_messages(&mut self) -> Result<(), Failure> {
        if self.owner.broker_subscriptions() == 0 {
            self.sys.leaving.clear();
        }
        while let Some(message) = self.sys.leaving.pop_front() {
            if let Some(message) = self.give_sys_message(message)? {
                self.sys.leaving.push_front(message);
                break;
            }
        }
        Ok(())
    }

    /// `message` goes to the owner's queue of live messages. It comes back if
    /// there is no place for its effect.
    fn give_sys_message(
        &mut self,
        message: LiveQos0Batch,
    ) -> Result<Option<LiveQos0Batch>, Failure> {
        match self.owner.step_topic(&message) {
            TopicOutcome::Applied => {
                self.progress = self.progress.wrapping_add(1);
                Ok(None)
            }
            TopicOutcome::NeedCapacity(_) => Ok(Some(message)),
            TopicOutcome::Exhausted(_) => Err(Failure::plain("core_exhausted")),
            TopicOutcome::Fatal(_) => Err(Failure::plain("core_fault")),
        }
    }
}

#[cfg(test)]
#[path = "sys_tree/tests.rs"]
mod tests;
