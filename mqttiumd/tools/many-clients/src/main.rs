//! Plays many MQTT clients from one machine, to measure a broker.
//!
//! One run plays one scenario; see [`USAGE`]. It prints one JSON line a
//! second, then one with the results. Memory is about a hundred bytes a
//! client in the tool; the sockets are the kernel's. TCP only, no TLS.
//!
//! What may be wrong with a run is said twice over. `ok` is about the
//! broker: every client was served, every acknowledged message came once.
//! `valid` is about the tool: it was never late, never short of processor.
//! The counts of a run that is not valid are exact; its times are not the
//! broker's.

mod lane;
mod measure;
mod mqtt;
mod scenarios;

use lane::{CLIENT_BYTES, Lane, Plan};
use measure::{Counters, Histogram, Usage, now};
use nix::fcntl::{FcntlArg, fcntl};
use nix::sys::resource::{Resource, UsageWho, getrlimit, getrusage, setrlimit};
use nix::sys::time::TimeValLike;
use nix::unistd::close;
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::ToSocketAddrs;
use std::process::ExitCode;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Barrier, mpsc};
use std::time::Duration;

const USAGE: &str = "\
usage: many-clients connect|fill|probe|drain --broker HOST:PORT [--option value]...

Every scenario
  --mqtt 5|3              protocol version, 3 for 3.1.1 (5)
  --threads N             1 to 4 (2; a probe has one)
  --prefix NAME           begins every client identifier and topic (mc)
  --rate N                clients opened a second (1000; fill and probe: see below)
  --in-progress N         clients between connect and last SUBACK, 256 at most (256)
  --patience SECONDS      for a client to become ready (30)
  --addresses N           loopback addresses the clients come from (16)
  --keep-alive SECONDS    0: none (60)
  --max-late-ms N         the tool later than this makes the run invalid (10)

connect: clients that connect, subscribe, stay and leave
  --clients N
  --subs N                subscriptions of each client (0)
  --subs-on-one N         subscriptions of the first client, none for the others
  --recipients R          the first subscription is shared by R clients (1)
  --qos Q                 of the subscriptions (2)
  --persistent            the sessions stay after the clients
  --session-expiry S      for so long, MQTT 5 (for ever)
  --hold SECONDS          stay so long once connected (10), or
  --until-eof             until the end of standard input
  --leave disconnect|close (disconnect)
  --leave-rate N          clients that leave a second, 0: at once (as --rate)

fill: messages for the absent sessions of a persistent connect
  --messages M
  --clients N --recipients R   as given to connect: each message is for R of them
  --recipients 0 --topics T    or T topics of their own, for retained messages
  --ledger FILE           what became of each message, for drain
  --publishers P          (4)
  --size BYTES            of payload, 24 at least (100)
  --qos 1|2               (1)
  --retain
  --message-expiry S      MQTT 5
  --window N              messages in flight for a publisher (32)
  --rate N                messages a second, 0: as fast as acknowledged (0)
  --stop-on-refusal       send nothing after the first refusal
  --stall SECONDS         without an answer, give up (30)

probe: pairs of a publisher and a subscriber, at a fixed rate
  --rate N                messages a second of each pair, at each QoS 0 and 1 (100)
  --pairs P               (1)
  --size BYTES            (64)
  --seconds S             (10), or
  --until-eof
  --grace SECONDS         for the last messages (5)

drain: the sessions a fill wrote to come back and take their messages
  --ledger FILE
  --session-expiry S      (for ever)
  --filter F              of a retained fill: the topics to read (PREFIX/r/#)
  --stall SECONDS         without a message, give up (10)

Exit status: 0; 1 the broker did not do all it should; 2 the tool could not
run; 3 the broker did, but the tool was late: the times are not valid.";

/// The options of the command line; one left over is unknown.
pub struct Args(BTreeMap<String, String>);

impl Args {
    fn read(words: impl Iterator<Item = String>) -> Result<Self, String> {
        let mut options = BTreeMap::new();
        let mut words = words.peekable();
        while let Some(word) = words.next() {
            let name = word
                .strip_prefix("--")
                .ok_or(format!("`{word}` is not an option"))?;
            let value = words
                .next_if(|next| !next.starts_with("--"))
                .unwrap_or_else(|| "true".to_owned());
            if options.insert(name.to_owned(), value).is_some() {
                return Err(format!("--{name} is given twice"));
            }
        }
        Ok(Self(options))
    }

    pub fn maybe<T: FromStr>(&mut self, name: &str) -> Result<Option<T>, String> {
        let Some(value) = self.0.remove(name) else {
            return Ok(None);
        };
        match value.parse() {
            Ok(value) => Ok(Some(value)),
            Err(_) => Err(format!("--{name} does not take `{value}`")),
        }
    }

    pub fn get<T: FromStr>(&mut self, name: &str, default: T) -> Result<T, String> {
        Ok(self.maybe(name)?.unwrap_or(default))
    }

    pub fn need<T: FromStr>(&mut self, name: &str) -> Result<T, String> {
        self.maybe(name)?.ok_or(format!("--{name} is needed"))
    }

    pub fn end(&self) -> Result<(), String> {
        match self.0.keys().next() {
            Some(name) => Err(format!("--{name} is not an option of this scenario")),
            None => Ok(()),
        }
    }
}

/// What every scenario takes, and how it plays.
pub struct Stage {
    pub plan: Plan,
    pub prefix: String,
    pub until_eof: bool,
    lanes: u32,
    max_late_ms: f64,
}

impl Stage {
    fn read(args: &mut Args) -> Result<Self, String> {
        let broker: String = args.need("broker")?;
        let broker = broker
            .to_socket_addrs()
            .ok()
            .and_then(|mut addresses| addresses.next())
            .ok_or(format!("--broker `{broker}` is no address"))?;
        let v5 = match args.get("mqtt", 5)? {
            5 => true,
            3 => false,
            other => return Err(format!("--mqtt is 5 or 3, not {other}")),
        };
        let lanes = args.get("threads", 2)?;
        let in_progress = args.get("in-progress", 256)?;
        let addresses = args.get("addresses", 16)?;
        if !(1..=4).contains(&lanes) {
            return Err("--threads is 1 to 4".to_owned());
        }
        if !(lanes as usize..=256).contains(&in_progress) {
            return Err("--in-progress is one for each thread at least, 256 at most".to_owned());
        }
        if !(1..=250).contains(&addresses) {
            return Err("--addresses is 1 to 250".to_owned());
        }
        Ok(Self {
            plan: Plan {
                broker,
                v5,
                clients: 0,
                rate: 1000.0,
                in_progress,
                addresses,
                patience: seconds(args.get("patience", 30.0)?),
                keep_alive: args.get("keep-alive", 60)?,
                expiry: None,
                qos: 2,
                client_id: Box::new(|_| String::new()),
                filters: Box::new(|_| 0),
                filter: Box::new(|_, _| String::new()),
            },
            prefix: args.get("prefix", "mc".to_owned())?,
            until_eof: args.get("until-eof", false)?,
            lanes,
            max_late_ms: args.get("max-late-ms", 10.0)?,
        })
    }

    pub fn one_lane(&mut self) {
        self.lanes = 1;
    }

    /// Plays `scene` in every lane, with a line of report a second; gives
    /// the lanes back with what `scene` made of each.
    pub fn play<T: Send>(
        self,
        scene: impl Fn(&mut Lane) -> T + Sync,
    ) -> Result<(Vec<(Lane, T)>, Tool), String> {
        let clients = self.plan.clients;
        descriptors(u64::from(clients) + 64)?;
        let lanes = self.lanes.min(clients.max(1));
        let mut plan = self.plan;
        plan.in_progress = (plan.in_progress / lanes as usize).max(1);
        let plan = Arc::new(plan);
        let stop = Arc::new(AtomicBool::new(false));
        if self.until_eof {
            let stop = stop.clone();
            // Left behind at the end of the run if the input is still open.
            std::thread::spawn(move || {
                let _ = std::io::stdin().read_to_end(&mut Vec::new());
                stop.store(true, Relaxed);
            });
        }
        let counters: Vec<Arc<Counters>> = (0..lanes).map(|_| Arc::new(Counters::new())).collect();
        let shared: Vec<&Counters> = counters.iter().map(|c| &**c).collect();
        let mut tool = Tool {
            usage: Usage::new(),
            busiest: 0.0,
            starved: 0.0,
            late_us: 0,
            resident_kib: 0,
            clients,
            began: now(),
            max_late_ms: self.max_late_ms,
        };
        // The last reading of the threads' use of the processor is taken
        // before they end.
        let read = Barrier::new(lanes as usize + 1);
        let (done, finished) = mpsc::channel();
        let start = now() + 20 * measure::MILLISECOND;
        let results = std::thread::scope(|scope| {
            for (i, counters) in counters.iter().enumerate() {
                let (plan, stop, done) = (plan.clone(), stop.clone(), done.clone());
                let (scene, read) = (&scene, &read);
                scope.spawn(move || {
                    let made = Lane::new(plan, counters.clone(), stop, i as u32, lanes, start);
                    let played = made.map(|mut lane| {
                        let result = scene(&mut lane);
                        (lane, result)
                    });
                    let _ = done.send(played);
                    read.wait();
                });
            }
            let mut results = Vec::new();
            let mut next = tool.began + measure::SECOND;
            while results.len() < lanes as usize {
                let wait = Duration::from_nanos(next.saturating_sub(now()));
                match finished.recv_timeout(wait) {
                    Ok(result) => results.push(result),
                    Err(_) => {
                        let mut line = tool.second(&shared);
                        line.append(&mut measure::totals(&shared));
                        print(line);
                        next += measure::SECOND;
                    }
                }
            }
            tool.second(&shared);
            read.wait();
            results
        });
        let results: Result<Vec<_>, _> = results.into_iter().collect();
        Ok((results.map_err(|e| format!("a thread: {e}"))?, tool))
    }
}

/// The tool's own cost and lateness over a run.
pub struct Tool {
    usage: Usage,
    busiest: f64,
    starved: f64,
    late_us: u64,
    resident_kib: u64,
    clients: u32,
    began: u64,
    max_late_ms: f64,
}

impl Tool {
    /// Reads the second that ends, and gives what a line says of it.
    fn second(&mut self, lanes: &[&Counters]) -> Map<String, Value> {
        let load = self.usage.load();
        self.busiest = self.busiest.max(load.busiest);
        self.starved = self.starved.max(load.starved);
        let worst = |pick: fn(&Counters) -> &std::sync::atomic::AtomicU64| {
            lanes.iter().map(|l| pick(l).swap(0, Relaxed)).max()
        };
        let late = worst(|l| &l.late_max).unwrap_or(0);
        let latency = worst(|l| &l.latency_max).unwrap_or(0);
        self.late_us = self.late_us.max(late);
        self.resident_kib = self.resident_kib.max(measure::resident_kib());
        let mut line = Map::new();
        line.insert("s".into(), json!((now() - self.began) / measure::SECOND));
        line.insert("latency_max_ms".into(), json!(latency as f64 / 1000.0));
        line.insert("tool_late_ms".into(), json!(late as f64 / 1000.0));
        line.insert("tool_cpu".into(), json!(round(load.cpu)));
        line
    }

    /// Why the times of the run are not to be believed.
    fn doubts(&self) -> Vec<String> {
        let mut doubts = Vec::new();
        let late = self.late_us as f64 / 1000.0;
        if late > self.max_late_ms {
            doubts.push(format!("the tool was late by {late} ms"));
        }
        if self.busiest > 0.9 {
            doubts.push(format!(
                "a thread of the tool used {:.0} % of a processor",
                self.busiest * 100.0
            ));
        }
        if self.starved > 0.1 {
            doubts.push(format!(
                "a thread of the tool waited for a processor {:.0} % of a second",
                self.starved * 100.0
            ));
        }
        doubts
    }

    fn json(&self) -> Value {
        let used = getrusage(UsageWho::RUSAGE_SELF)
            .map_or(0, |u| (u.user_time() + u.system_time()).num_microseconds());
        json!({
            "cpu_s": used as f64 / 1e6,
            "busiest_thread": round(self.busiest),
            "waited_for_cpu": round(self.starved),
            "late_max_ms": self.late_us as f64 / 1000.0,
            "resident_kib": self.resident_kib,
            "resident_bytes_per_client":
                self.resident_kib * 1024 / u64::from(self.clients.max(1)),
            "state_bytes_per_client": CLIENT_BYTES,
        })
    }
}

fn round(share: f64) -> f64 {
    (share * 1000.0).round() / 1000.0
}

pub fn seconds(s: f64) -> u64 {
    (s * measure::SECOND as f64) as u64
}

/// Raises the limit of open files to what the run needs, within what the
/// system allows.
fn descriptors(needed: u64) -> Result<(), String> {
    let (soft, hard) = getrlimit(Resource::RLIMIT_NOFILE).map_err(|e| e.to_string())?;
    if needed > hard {
        return Err(format!(
            "{needed} open files are needed, the system allows {hard}"
        ));
    }
    if needed > soft {
        setrlimit(Resource::RLIMIT_NOFILE, needed, hard).map_err(|e| e.to_string())?;
    }
    // The kernel grows the table of open files as they come, and makes the
    // threads that share it wait some ten milliseconds each time. One file at
    // the highest number, before there are threads, makes it grow once.
    let highest = FcntlArg::F_DUPFD_CLOEXEC(needed as i32 - 1);
    fcntl(std::io::stderr(), highest)
        .and_then(close)
        .map_err(|e| format!("open file {needed}: {e}"))
}

fn print(line: Map<String, Value>) {
    // A closed output does not end a measurement in progress.
    let _ = writeln!(std::io::stdout(), "{}", Value::Object(line));
}

/// What a scenario found.
pub struct Outcome {
    pub tool: Tool,
    pub lanes: Vec<Lane>,
    /// What the broker did not do.
    pub faults: Vec<String>,
    pub fields: Map<String, Value>,
}

impl Outcome {
    /// Notes a fault when `found` is not zero.
    pub fn fault(&mut self, found: u64, what: &str) {
        if found > 0 {
            self.faults.push(format!("{found} {what}"));
        }
    }

    /// Prints the results; the exit status says what they are worth.
    fn finish(self, scenario: &str) -> u8 {
        let mut connected = Histogram::new();
        let mut ready = Histogram::new();
        let mut pings = Histogram::new();
        let mut reasons = Map::new();
        for lane in &self.lanes {
            connected.merge(&lane.connected);
            ready.merge(&lane.ready);
            pings.merge(&lane.pings);
            for (&(kind, code), n) in &lane.reasons {
                let name = match kind {
                    "system error" => std::io::Error::from_raw_os_error(code as i32).to_string(),
                    "malformed packet" | "not ready in time" => kind.to_owned(),
                    _ => format!("{kind} 0x{code:02x}"),
                };
                let before = reasons.get(&name).and_then(Value::as_u64).unwrap_or(0);
                reasons.insert(name, json!(before + n));
            }
        }
        let doubts = self.tool.doubts();
        let mut line = Map::new();
        line.insert("scenario".into(), json!(scenario));
        line.insert("ok".into(), json!(self.faults.is_empty()));
        line.insert("faults".into(), json!(self.faults));
        line.insert("valid".into(), json!(doubts.is_empty()));
        line.insert("doubts".into(), json!(doubts));
        let counters: Vec<&Counters> = self.lanes.iter().map(|l| &*l.counters).collect();
        line.append(&mut measure::totals(&counters));
        line.insert("reasons".into(), Value::Object(reasons));
        for (name, times) in [
            ("connect", connected),
            ("ready_after", ready),
            ("ping", pings),
        ] {
            if times.count > 0 {
                line.insert(name.into(), times.json());
            }
        }
        line.extend(self.fields);
        line.insert("tool".into(), self.tool.json());
        print(line);
        match (self.faults.is_empty(), doubts.is_empty()) {
            (false, _) => 1,
            (true, false) => 3,
            (true, true) => 0,
        }
    }
}

fn run() -> Result<u8, String> {
    let mut words = std::env::args().skip(1);
    let scenario = words.next().unwrap_or_default();
    let play = match scenario.as_str() {
        "connect" => scenarios::connect,
        "fill" => scenarios::fill,
        "probe" => scenarios::probe,
        "drain" => scenarios::drain,
        _ => return Err(USAGE.to_owned()),
    };
    let mut args = Args::read(words)?;
    let stage = Stage::read(&mut args)?;
    Ok(play(stage, args)?.finish(&scenario))
}

fn main() -> ExitCode {
    match run() {
        Ok(status) => ExitCode::from(status),
        Err(message) => {
            eprintln!("{message}");
            ExitCode::from(2)
        }
    }
}
