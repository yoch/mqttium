//! One thread of the tool: its share of the clients, on one epoll.
//!
//! A lane opens its clients at the rate asked, subscribes them, keeps them
//! alive and answers what they receive. What a scenario needs to know comes
//! out of [`Lane::turn`] as events.

use crate::measure::{Count, Counters, Histogram, MILLISECOND, SECOND, now};
use crate::mqtt::{self, Packet, Stamp};
use nix::errno::Errno;
use nix::sys::epoll::{Epoll, EpollCreateFlags, EpollEvent, EpollFlags, EpollTimeout};
use nix::sys::time::TimeSpec;
use nix::sys::timerfd::{ClockId, Expiration, TimerFd, TimerFlags, TimerSetTimeFlags};
use socket2::{Domain, Protocol, SockAddr, Socket, Type};
use std::collections::{BTreeMap, VecDeque};
use std::io::{self, ErrorKind, Read, Write};
use std::net::{Ipv4Addr, Shutdown, SocketAddr, SocketAddrV4, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::Duration;

/// Filters in one SUBSCRIBE: brokers bound them.
const FILTERS: u32 = 8;
/// Clients opened, pinged or sent away in one turn: a turn stays short.
const BATCH: usize = 16;
/// The longest a lane sleeps, so that it sees the end of a run.
const NAP: u64 = 50 * MILLISECOND;
const TIMER: u64 = u64::MAX;

/// What the clients of a scenario are.
pub struct Plan {
    pub broker: SocketAddr,
    pub v5: bool,
    pub clients: u32,
    /// Clients opened a second, all lanes together.
    pub rate: f64,
    /// Clients between their connect() and their last SUBACK, in one lane.
    pub in_progress: usize,
    /// Loopback addresses the clients come from, one after the other.
    pub addresses: u32,
    /// Nanoseconds a client has to become ready.
    pub patience: u64,
    pub keep_alive: u16,
    /// The seconds a session is kept; `None`: clean sessions.
    pub expiry: Option<u32>,
    pub qos: u8,
    pub client_id: Box<dyn Fn(u32) -> String + Send + Sync>,
    /// How many filters a client subscribes to, and which.
    pub filters: Box<dyn Fn(u32) -> u32 + Send + Sync>,
    pub filter: Box<dyn Fn(u32, u32) -> String + Send + Sync>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    Waiting,
    Connecting,
    Greeting,
    Subscribing,
    Ready,
    Leaving,
    Gone,
}

/// One client. A hundred thousand of them are kept: nothing else is per
/// client but its entry in the queue of pings.
struct Client {
    socket: Option<TcpStream>,
    state: State,
    /// Filters answered.
    subscribed: u32,
    /// When the PINGREQ in flight was sent, in microseconds modulo 2^32;
    /// 0: none is.
    pinged: u32,
    /// The beginning of a packet whose end has not come; empty otherwise.
    input: Vec<u8>,
    /// What the socket did not take; empty otherwise.
    output: Vec<u8>,
}

pub const CLIENT_BYTES: usize = size_of::<Client>() + size_of::<(u32, u32)>();
const _: () = assert!(CLIENT_BYTES <= 128);

/// `client` is an index in the lane; [`Lane::id`] gives its number in the run.
#[derive(Clone, Copy, Debug)]
pub enum Event {
    Ready {
        client: u32,
    },
    /// The connection failed, was refused or was lost.
    Gone {
        client: u32,
    },
    Message {
        client: u32,
        stamp: Stamp,
        at: u64,
    },
    /// The broker's last word on a message this client sent.
    Answer {
        client: u32,
        pid: u16,
        code: u8,
        at: u64,
    },
}

pub struct Lane {
    pub plan: Arc<Plan>,
    pub counters: Arc<Counters>,
    /// Set when the run must end before its time.
    pub stop: Arc<AtomicBool>,
    /// Taken or cleared by the scenario after each turn.
    pub events: Vec<Event>,
    /// Reason codes and system errors, by kind.
    pub reasons: BTreeMap<(&'static str, u32), u64>,
    /// From the time a client was due to its CONNACK, and to its last SUBACK.
    pub connected: Histogram,
    pub ready: Histogram,
    pub pings: Histogram,
    /// What the broker's last CONNACK allows a publisher.
    pub receive_maximum: u16,
    /// When the last CONNACK came.
    pub greeted_at: u64,
    lane: u32,
    lanes: u32,
    start: u64,
    clients: Vec<Client>,
    next: u32,
    in_progress: usize,
    leaving: u32,
    /// Milliseconds between two PINGREQ; 0: none.
    ping_every: u32,
    ping_due: VecDeque<(u32, u32)>,
    patience: VecDeque<(u64, u32)>,
    epoll: Epoll,
    timer: TimerFd,
    polled: Vec<EpollEvent>,
    scratch: Vec<u8>,
    out: Vec<u8>,
    turn_began: u64,
}

fn millis(ns: u64) -> u32 {
    (ns / MILLISECOND) as u32
}

fn micros(ns: u64) -> u32 {
    (ns / 1000) as u32
}

impl Lane {
    pub fn new(
        plan: Arc<Plan>,
        counters: Arc<Counters>,
        stop: Arc<AtomicBool>,
        lane: u32,
        lanes: u32,
        start: u64,
    ) -> io::Result<Self> {
        // The kernel may wake a thread 50 microseconds late to spare a wake-up.
        nix::sys::prctl::set_timerslack(1)?;
        let epoll = Epoll::new(EpollCreateFlags::EPOLL_CLOEXEC)?;
        let timer = TimerFd::new(
            ClockId::CLOCK_MONOTONIC,
            TimerFlags::TFD_CLOEXEC | TimerFlags::TFD_NONBLOCK,
        )?;
        epoll.add(&timer, EpollEvent::new(EpollFlags::EPOLLIN, TIMER))?;
        let mine = (plan.clients + lanes - 1 - lane) / lanes;
        let mut clients = Vec::new();
        clients.resize_with(mine as usize, || Client {
            socket: None,
            state: State::Waiting,
            subscribed: 0,
            pinged: 0,
            input: Vec::new(),
            output: Vec::new(),
        });
        Ok(Self {
            ping_every: u32::from(plan.keep_alive) * 1000,
            plan,
            counters,
            stop,
            events: Vec::new(),
            reasons: BTreeMap::new(),
            connected: Histogram::new(),
            ready: Histogram::new(),
            pings: Histogram::new(),
            receive_maximum: u16::MAX,
            greeted_at: 0,
            lane,
            lanes,
            start,
            clients,
            next: 0,
            in_progress: 0,
            leaving: 0,
            ping_due: VecDeque::new(),
            patience: VecDeque::new(),
            epoll,
            timer,
            polled: vec![EpollEvent::empty(); 256],
            scratch: vec![0; 65536],
            out: Vec::new(),
            turn_began: now(),
        })
    }

    pub fn len(&self) -> u32 {
        self.clients.len() as u32
    }

    /// The number of a client of this lane among all the clients.
    pub fn id(&self, client: u32) -> u32 {
        self.lane + client * self.lanes
    }

    pub fn is_ready(&self, client: u32) -> bool {
        self.clients[client as usize].state == State::Ready
    }

    /// Whether the socket took everything written to it so far.
    pub fn is_drained(&self, client: u32) -> bool {
        self.clients[client as usize].output.is_empty()
    }

    /// Whether every client of the lane is ready or gone.
    pub fn is_settled(&self) -> bool {
        self.next == self.len() && self.in_progress == 0
    }

    pub fn count(&self, count: Count) {
        self.counters.add(count, 1);
    }

    fn reason(&mut self, kind: &'static str, code: u32) {
        *self.reasons.entry((kind, code)).or_default() += 1;
    }

    /// When a client is due to connect.
    fn due(&self, client: u32) -> u64 {
        self.start + (f64::from(self.id(client)) / self.plan.rate * SECOND as f64) as u64
    }

    /// Waits for the network until `due` at most, serves it and what is due
    /// in the lane, and leaves the events in `self.events`.
    pub fn turn(&mut self, due: u64) {
        let called = now();
        let mut late = called - self.turn_began;
        let mut wake = due.min(called + NAP);
        if self.next < self.len() && self.in_progress < self.plan.in_progress {
            wake = wake.min(self.due(self.next));
        }
        if let Some((ping, _)) = self.ping_due.front() {
            wake = wake.min(u64::from(*ping) * MILLISECOND);
        }
        let mut polled = std::mem::take(&mut self.polled);
        let timeout = if wake <= called {
            EpollTimeout::ZERO
        } else {
            let after = TimeSpec::from_duration(Duration::from_nanos(wake - called));
            self.timer
                .set(Expiration::OneShot(after), TimerSetTimeFlags::empty())
                .expect("the timer takes any delay");
            EpollTimeout::NONE
        };
        let n = match self.epoll.wait(&mut polled, timeout) {
            Ok(n) => n,
            Err(Errno::EINTR) => 0,
            Err(e) => panic!("epoll_wait: {e}"),
        };
        self.turn_began = now();
        late = late.max(self.turn_began.saturating_sub(wake.max(called)));
        self.counters.late_max.fetch_max(late / 1000, Relaxed);
        for event in &polled[..n] {
            if event.data() == TIMER {
                continue;
            }
            let client = event.data() as u32;
            if event.events().contains(EpollFlags::EPOLLOUT) {
                self.writable(client);
            }
            if event.events() != EpollFlags::EPOLLOUT {
                self.readable(client);
            }
        }
        self.polled = polled;
        self.open_due();
        self.ping_due();
        self.end_patience();
    }

    fn open_due(&mut self) {
        for _ in 0..BATCH {
            if self.next == self.len()
                || self.in_progress >= self.plan.in_progress
                || self.due(self.next) > now()
                || self.stop.load(Relaxed)
            {
                return;
            }
            let client = self.next;
            self.next += 1;
            self.in_progress += 1;
            self.patience
                .push_back((now() + self.plan.patience, client));
            self.clients[client as usize].state = State::Connecting;
            match self.open(client) {
                Ok(socket) => self.clients[client as usize].socket = Some(socket),
                Err(e) => self.ended(client, Some(e)),
            }
        }
    }

    fn open(&self, client: u32) -> io::Result<TcpStream> {
        let broker = self.plan.broker;
        let socket = Socket::new(
            Domain::for_address(broker),
            Type::STREAM,
            Some(Protocol::TCP),
        )?;
        socket.set_nonblocking(true)?;
        socket.set_tcp_nodelay(true)?;
        // One address has 28,000 ports to give by default.
        if broker.is_ipv4() && broker.ip().is_loopback() {
            let from = Ipv4Addr::new(127, 0, 0, 2 + (self.id(client) % self.plan.addresses) as u8);
            socket.bind(&SockAddr::from(SocketAddrV4::new(from, 0)))?;
        }
        match socket.connect(&SockAddr::from(broker)) {
            Err(e) if e.raw_os_error() != Some(Errno::EINPROGRESS as i32) => return Err(e),
            _ => {}
        }
        self.epoll.add(
            &socket,
            EpollEvent::new(EpollFlags::EPOLLOUT, u64::from(client)),
        )?;
        Ok(socket.into())
    }

    fn watch(&self, client: u32, flags: EpollFlags) {
        if let Some(socket) = &self.clients[client as usize].socket {
            self.epoll
                .modify(socket, &mut EpollEvent::new(flags, u64::from(client)))
                .expect("the socket is watched");
        }
    }

    fn writable(&mut self, client: u32) {
        let this = &mut self.clients[client as usize];
        let Some(socket) = &mut this.socket else {
            return;
        };
        if this.state == State::Connecting {
            if let Some(e) = socket.take_error().unwrap_or_else(Some) {
                return self.ended(client, Some(e));
            }
            this.state = State::Greeting;
            self.watch(client, EpollFlags::EPOLLIN);
            let mut out = Vec::new();
            let id = (self.plan.client_id)(self.id(client));
            let plan = &self.plan;
            mqtt::connect(&mut out, plan.v5, &id, plan.keep_alive, plan.expiry);
            self.send(client, &out);
            return;
        }
        match socket.write(&this.output) {
            Ok(n) if n == this.output.len() => {
                this.output = Vec::new();
                self.watch(client, EpollFlags::EPOLLIN);
            }
            Ok(n) => drop(this.output.drain(..n)),
            Err(e) if e.kind() == ErrorKind::WouldBlock => {}
            Err(e) => self.ended(client, Some(e)),
        }
    }

    /// Writes whole packets, or keeps what the socket does not take.
    pub fn send(&mut self, client: u32, bytes: &[u8]) {
        let this = &mut self.clients[client as usize];
        let Some(socket) = &mut this.socket else {
            return;
        };
        if bytes.is_empty() {
            return;
        }
        if !this.output.is_empty() {
            this.output.extend_from_slice(bytes);
            return;
        }
        let taken = match socket.write(bytes) {
            Ok(n) => n,
            Err(e) if e.kind() == ErrorKind::WouldBlock => 0,
            Err(e) => return self.ended(client, Some(e)),
        };
        if taken < bytes.len() {
            this.output.extend_from_slice(&bytes[taken..]);
            self.watch(client, EpollFlags::EPOLLIN | EpollFlags::EPOLLOUT);
        }
    }

    fn readable(&mut self, client: u32) {
        let this = &mut self.clients[client as usize];
        let Some(socket) = &mut this.socket else {
            return;
        };
        let n = match socket.read(&mut self.scratch) {
            Ok(0) => return self.ended(client, None),
            Ok(n) => n,
            Err(e) if e.kind() == ErrorKind::WouldBlock => return,
            Err(e) => return self.ended(client, Some(e)),
        };
        let at = now();
        let scratch = std::mem::take(&mut self.scratch);
        let mut input = std::mem::take(&mut this.input);
        let bytes = if input.is_empty() {
            &scratch[..n]
        } else {
            input.extend_from_slice(&scratch[..n]);
            &input[..]
        };
        let mut out = std::mem::take(&mut self.out);
        let mut used = 0;
        while self.clients[client as usize].socket.is_some() {
            let read = match mqtt::split(&bytes[used..]) {
                Ok(None) => break,
                Ok(Some((first, body, length))) => {
                    used += length;
                    mqtt::parse(first, body, self.plan.v5)
                }
                Err(e) => Err(e),
            };
            match read {
                Ok(packet) => self.packet(client, packet, at, &mut out),
                Err(mqtt::Malformed) => {
                    self.reason("malformed packet", 0);
                    self.ended(client, None);
                }
            }
        }
        self.send(client, &out);
        out.clear();
        self.out = out;
        self.clients[client as usize].input = bytes[used..].to_vec();
        self.scratch = scratch;
    }

    fn packet(&mut self, client: u32, packet: Packet, at: u64, out: &mut Vec<u8>) {
        match packet {
            Packet::Connack {
                present,
                code,
                keep_alive,
                receive_maximum,
            } => {
                if code != 0 {
                    self.reason("connack", code.into());
                    self.count(Count::Refused);
                    return self.close(client);
                }
                self.count(Count::Connected);
                if present {
                    self.count(Count::Resumed);
                }
                if let Some(seconds) = keep_alive {
                    self.ping_every = u32::from(seconds) * 1000;
                }
                self.receive_maximum = receive_maximum.unwrap_or(u16::MAX);
                self.greeted_at = at;
                let after = at.saturating_sub(self.due(client));
                self.connected.record(after);
                self.latency(after);
                self.clients[client as usize].state = State::Subscribing;
                self.subscribe(client, out);
            }
            Packet::Suback { codes } => {
                for &code in codes {
                    if code < 0x80 {
                        self.count(Count::Subscriptions);
                    } else {
                        self.count(Count::SubscriptionsRefused);
                        self.reason("suback", code.into());
                    }
                }
                self.clients[client as usize].subscribed += codes.len() as u32;
                self.subscribe(client, out);
            }
            Packet::Publish { qos, pid, stamp } => {
                self.count(Count::Received);
                if qos > 0 {
                    let first = if qos == 1 { mqtt::PUBACK } else { mqtt::PUBREC };
                    mqtt::answer(out, first, pid);
                }
                self.events.push(Event::Message { client, stamp, at });
            }
            Packet::Answer { first, pid, code } => {
                if code == mqtt::NO_SUBSCRIBERS {
                    self.count(Count::Unmatched);
                }
                match first & 0xf0 {
                    mqtt::PUBREC if code < 0x80 => mqtt::answer(out, mqtt::PUBREL, pid),
                    0x60 => mqtt::answer(out, mqtt::PUBCOMP, pid),
                    _ => {
                        let kind = match first {
                            mqtt::PUBACK => "puback",
                            mqtt::PUBREC => "pubrec",
                            _ => "pubcomp",
                        };
                        self.reason(kind, code.into());
                        self.events.push(Event::Answer {
                            client,
                            pid,
                            code,
                            at,
                        });
                    }
                }
            }
            Packet::Pingresp => {
                let sent = std::mem::take(&mut self.clients[client as usize].pinged);
                if sent > 0 {
                    self.count(Count::Pongs);
                    let after = u64::from(micros(at).wrapping_sub(sent)) * 1000;
                    self.pings.record(after);
                    self.latency(after);
                }
            }
            Packet::Disconnect { code } => {
                self.reason("disconnect", code.into());
                self.ended(client, None);
            }
        }
    }

    /// Sends the next SUBSCRIBE of a client, or finds it ready.
    fn subscribe(&mut self, client: u32, out: &mut Vec<u8>) {
        let id = self.id(client);
        let from = self.clients[client as usize].subscribed;
        let filters = (self.plan.filters)(id);
        if from < filters {
            let some = from..filters.min(from + FILTERS);
            let filters = some.map(|n| (self.plan.filter)(id, n));
            mqtt::subscribe(out, self.plan.v5, filters, self.plan.qos);
            return;
        }
        self.clients[client as usize].state = State::Ready;
        self.in_progress -= 1;
        self.count(Count::Ready);
        self.ready.record(now().saturating_sub(self.due(client)));
        if self.ping_every > 0 {
            self.ping_due
                .push_back((millis(now()) + self.ping_every, client));
        }
        self.events.push(Event::Ready { client });
    }

    fn ping_due(&mut self) {
        let time = millis(now());
        for _ in 0..BATCH {
            let Some(&(due, client)) = self.ping_due.front() else {
                return;
            };
            if due > time {
                return;
            }
            self.ping_due.pop_front();
            let this = &mut self.clients[client as usize];
            if this.state != State::Ready {
                continue;
            }
            if std::mem::replace(&mut this.pinged, micros(now()).max(1)) > 0 {
                self.count(Count::PingsUnanswered);
            }
            self.count(Count::Pings);
            self.ping_due.push_back((due + self.ping_every, client));
            self.send(client, &mqtt::PINGREQ);
        }
    }

    /// Ends the clients that did not become ready in time.
    fn end_patience(&mut self) {
        while let Some(&(due, client)) = self.patience.front() {
            let waiting = matches!(
                self.clients[client as usize].state,
                State::Connecting | State::Greeting | State::Subscribing
            );
            if waiting && due > now() {
                return;
            }
            self.patience.pop_front();
            if waiting {
                self.reason("not ready in time", 0);
                self.ended(client, None);
            }
        }
    }

    /// The connection ended without the client being told to leave, or as it
    /// left.
    fn ended(&mut self, client: u32, error: Option<io::Error>) {
        if let Some(errno) = error.and_then(|e| e.raw_os_error()) {
            self.reason("system error", errno as u32);
        }
        match self.clients[client as usize].state {
            State::Leaving => {
                self.leaving -= 1;
                return self.gone(client);
            }
            State::Ready => self.count(Count::Lost),
            _ => self.count(Count::Failed),
        }
        self.close(client);
    }

    fn close(&mut self, client: u32) {
        let this = &mut self.clients[client as usize];
        if this.state != State::Ready {
            self.in_progress -= 1;
        }
        this.state = State::Gone;
        this.socket = None;
        this.output = Vec::new();
        self.events.push(Event::Gone { client });
    }

    fn gone(&mut self, client: u32) {
        let this = &mut self.clients[client as usize];
        this.state = State::Gone;
        this.socket = None;
        self.count(Count::Left);
    }

    /// Records a latency in the report of the second in progress.
    pub fn latency(&self, ns: u64) {
        self.counters.latency_max.fetch_max(ns / 1000, Relaxed);
    }

    /// Sends every ready client away at `rate` clients a second in all lanes
    /// (0: at once), and waits for the broker to close what it was told was
    /// over. `politely`: with DISCONNECT; otherwise the connection just ends.
    pub fn leave(&mut self, politely: bool, rate: f64) {
        let start = now();
        let mut next = 0;
        let mut last = start;
        while next < self.len() || now() < last + 10 * SECOND {
            let mut due = u64::MAX;
            for _ in 0..BATCH {
                if next == self.len() {
                    break;
                }
                if rate > 0.0 {
                    due = start + (f64::from(self.id(next)) / rate * SECOND as f64) as u64;
                    if due > now() {
                        break;
                    }
                }
                due = 0;
                let client = next;
                next += 1;
                last = now();
                if !self.is_ready(client) {
                    continue;
                }
                if politely {
                    self.clients[client as usize].state = State::Leaving;
                    self.leaving += 1;
                    self.send(client, &mqtt::DISCONNECT);
                    // The broker reads the end after the packet, and closes.
                    if let Some(socket) = &self.clients[client as usize].socket {
                        let _ = socket.shutdown(Shutdown::Write);
                    }
                } else {
                    self.gone(client);
                }
            }
            if next == self.len() && self.leaving == 0 {
                return;
            }
            self.turn(due);
            self.events.clear();
        }
    }
}
