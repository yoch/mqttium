//! Process and packet helpers for the wire tests. No product codec.
use crate::journal;
use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::unix::process::ExitStatusExt;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

// Full-store rebuilds and TLS recovery campaigns may run together. Keep
// them out of the timed floods, which used to run in separate programs.
// Acquire once per scenario before starting the broker or the clock.
static LOAD: std::sync::RwLock<()> = std::sync::RwLock::new(());

pub fn load_test() -> std::sync::RwLockWriteGuard<'static, ()> {
    LOAD.write()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

pub fn recovery_test() -> std::sync::RwLockReadGuard<'static, ()> {
    LOAD.read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Only suites that allow overriding the runtime use this command.
pub fn broker_command(binary: impl AsRef<std::ffi::OsStr>) -> Command {
    let mut command = Command::new(binary);
    if let Ok(extra) = std::env::var("MQTTIUMD_TEST_BROKER_ARGS") {
        command.args(extra.split_whitespace());
    }
    command
}

/// Owns the child until it has been reaped. A borrowed store survives a restart.
pub struct Broker {
    pub child: Child,
    pub addr: SocketAddr,
    pub sockets: Vec<SocketAddr>,
    directory: Option<PathBuf>,
    pub events: PathBuf,
    pub keep_dir: bool,
    interrupt: bool,
    before_kill: Option<fn(&mut Broker)>,
}

impl Broker {
    pub fn new(child: Child, addr: SocketAddr) -> Self {
        Self {
            child,
            addr,
            sockets: Vec::new(),
            directory: None,
            events: PathBuf::new(),
            keep_dir: true,
            interrupt: false,
            before_kill: None,
        }
    }

    /// Read all advertised listeners and drain the remaining report.
    pub fn listeners(command: &mut Command, count: usize) -> Self {
        let mut child = command.stdout(Stdio::piped()).spawn().unwrap();
        let mut reader = BufReader::new(child.stdout.take().unwrap());
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        assert!(line.starts_with("mqttiumd ready "), "readiness: {line:?}");
        let mut sockets = Vec::new();
        for _ in 0..count {
            line.clear();
            reader.read_line(&mut line).unwrap();
            let address = line
                .strip_prefix("mqttiumd listener ")
                .and_then(|rest| rest.split(": ").next())
                .and_then(|text| text.parse().ok())
                .unwrap_or_else(|| panic!("start-up report: {line:?}"));
            sockets.push(address);
        }
        std::thread::spawn(move || std::io::copy(&mut reader, &mut std::io::sink()));
        let mut broker = Self::new(child, sockets[0]);
        broker.sockets = sockets;
        broker
    }

    pub fn start(command: &mut Command) -> Self {
        Self::launch(command, false)
    }

    // Some restart suites also accept the first entry of an address list.
    pub fn start_list(command: &mut Command) -> Self {
        Self::launch(command, true)
    }

    fn launch(command: &mut Command, list: bool) -> Self {
        let mut child = command
            .stdout(Stdio::piped())
            .spawn()
            .expect("spawn mqttiumd");
        let mut line = String::new();
        let mut reader = BufReader::new(child.stdout.take().unwrap());
        let address = reader
            .read_line(&mut line)
            .ok()
            .and_then(|_| line.strip_prefix("mqttiumd ready "))
            .and_then(|rest| rest.split_whitespace().next())
            .map(|s| if list { s.trim_end_matches(',') } else { s })
            .and_then(|text| text.parse().ok());
        drop(reader);
        let Some(addr) = address else {
            let _ = child.kill();
            let _ = child.wait();
            panic!("unexpected readiness line: {line:?}")
        };
        Self::new(child, addr)
    }

    pub fn in_dir(mut self, dir: PathBuf, keep: bool) -> Self {
        self.events = dir.join("events.jsonl");
        self.directory = Some(dir);
        self.keep_dir = keep;
        self
    }

    pub fn with_events(mut self, path: PathBuf) -> Self {
        self.events = path;
        self
    }

    pub fn dir(&self) -> &std::path::Path {
        self.directory.as_deref().expect("broker directory")
    }

    pub fn diagnose(mut self, all_journals: bool) -> Self {
        self.before_kill = Some(if all_journals {
            tail_journals
        } else {
            tail_events
        });
        self
    }

    pub fn resume_on_drop(mut self) -> Self {
        self.before_kill = Some(|broker| {
            let _ = Command::new("kill")
                .args(["-CONT", &broker.child.id().to_string()])
                .stderr(Stdio::null())
                .status();
            if std::thread::panicking() {
                broker.keep_dir = true;
            }
        });
        self
    }

    pub fn interrupt_on_drop(mut self) -> Self {
        self.interrupt = true;
        self
    }

    pub fn signal(&self, signal: Signal) {
        kill(
            Pid::from_raw(i32::try_from(self.child.id()).unwrap()),
            signal,
        )
        .unwrap();
    }

    pub fn stop(mut self) {
        self.signal(Signal::SIGTERM);
        let status = self.child.wait().unwrap();
        assert!(status.success(), "clean stop: {status}");
    }

    pub fn interrupt(mut self, limit: Duration) {
        self.signal(Signal::SIGINT);
        let deadline = Instant::now() + limit;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                assert!(status.success(), "graceful stop failed: {status}");
                return;
            }
            assert!(Instant::now() < deadline, "the broker did not stop");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    pub fn kill(mut self) {
        self.child.kill().expect("kill broker");
        let status = self.child.wait().unwrap();
        assert_eq!(
            status.signal(),
            Some(9),
            "the broker was not killed: {status}"
        );
    }

    pub fn events(&self, kind: &str) -> Vec<serde_json::Value> {
        assert!(!self.events.as_os_str().is_empty());
        journal::journal_file_text(&self.events)
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .filter(|event| event["kind"] == kind)
            .collect()
    }

    pub fn closed(&self) -> Vec<String> {
        self.events("connection_closed")
            .into_iter()
            .map(|event| event["details"]["code"].as_str().unwrap_or("").to_owned())
            .collect()
    }

    pub fn opened(&self) -> Vec<String> {
        self.events("connection_opened")
            .into_iter()
            .map(|event| event["connection"].as_str().unwrap_or("").to_owned())
            .collect()
    }

    pub fn close_of(&self, connection: &str, limit: Duration) -> String {
        let end = std::time::Instant::now() + limit;
        loop {
            if let Some(event) = self
                .events("connection_closed")
                .into_iter()
                .find(|event| event["connection"].as_str() == Some(connection))
            {
                return event["details"]["code"].as_str().unwrap_or("").to_owned();
            }
            assert!(
                std::time::Instant::now() < end,
                "no close of connection {connection} within {limit:?}: {:?}",
                self.closed()
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    pub fn nth_close(&self, count: usize, limit: Duration) -> String {
        let end = Instant::now() + limit;
        loop {
            let closed = self.closed();
            if closed.len() >= count {
                return closed[count - 1].clone();
            }
            assert!(
                Instant::now() < end,
                "no close {count} within {limit:?}: {closed:?}"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        if let Some(prepare) = self.before_kill {
            prepare(self);
        }
        if self.interrupt {
            let _ = kill(Pid::from_raw(self.child.id() as i32), Signal::SIGINT);
            let deadline = Instant::now() + Duration::from_secs(5);
            while self.child.try_wait().ok().flatten().is_none() && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(10));
            }
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
        if !self.keep_dir
            && let Some(dir) = &self.directory
        {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

fn tail_journals(broker: &mut Broker) {
    if std::thread::panicking() {
        if let Ok(status) = broker.child.try_wait() {
            eprintln!("=== broker status on panic: {status:?} ===");
        }
        if let Ok(entries) = std::fs::read_dir(broker.dir()) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.extension().and_then(|e| e.to_str()) == Some("jsonl")
                    && let Ok(text) = std::fs::read_to_string(&path)
                {
                    let lines: Vec<_> = text.lines().collect();
                    let start = lines.len().saturating_sub(25);
                    eprintln!("=== tail {} ===", path.display());
                    for l in &lines[start..] {
                        eprintln!("{l}");
                    }
                }
            }
        }
    }
}

fn tail_events(broker: &mut Broker) {
    if std::thread::panicking() {
        if let Ok(status) = broker.child.try_wait() {
            eprintln!("=== broker status on panic: {status:?} ===");
        }
        if let Ok(text) = std::fs::read_to_string(broker.dir().join("events.jsonl")) {
            let lines: Vec<_> = text.lines().collect();
            let start = lines.len().saturating_sub(20);
            eprintln!("=== last events.jsonl lines ===");
            for l in &lines[start..] {
                eprintln!("{l}");
            }
        }
    }
}

const V5: u8 = 5;
pub fn varint(mut n: usize, out: &mut Vec<u8>) {
    loop {
        let mut byte = (n % 128) as u8;
        n /= 128;
        if n > 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if n == 0 {
            return;
        }
    }
}

pub fn packet(first: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![first];
    varint(body.len(), &mut out);
    out.extend_from_slice(body);
    out
}

pub fn text(value: &str, out: &mut Vec<u8>) {
    out.extend_from_slice(&u16::try_from(value.len()).unwrap().to_be_bytes());
    out.extend_from_slice(value.as_bytes());
}

pub fn read_packet(stream: &mut TcpStream) -> std::io::Result<(u8, Vec<u8>)> {
    let mut first = [0u8; 1];
    stream.read_exact(&mut first)?;
    let mut length = 0usize;
    let mut shift = 0;
    loop {
        let mut byte = [0u8; 1];
        stream.read_exact(&mut byte)?;
        length |= usize::from(byte[0] & 0x7f) << shift;
        if byte[0] & 0x80 == 0 {
            break;
        }
        shift += 7;
    }
    let mut body = vec![0; length];
    stream.read_exact(&mut body)?;
    Ok((first[0], body))
}

pub fn read_varint(bytes: &[u8]) -> (usize, usize) {
    let (mut value, mut shift) = (0usize, 0);
    for (idx, &byte) in bytes.iter().enumerate() {
        value |= usize::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return (value, idx + 1);
        }
        shift += 7;
    }
    panic!("truncated varint");
}

pub fn bytes_field(value: &[u8], out: &mut Vec<u8>) {
    out.extend_from_slice(&(value.len() as u16).to_be_bytes());
    out.extend_from_slice(value);
}
/// Require a one-byte remaining length, including when reading over TLS.
pub fn read_short(client: &mut impl Read) -> (u8, Vec<u8>) {
    let mut header = [0u8; 2];
    client.read_exact(&mut header).unwrap();
    assert!(header[1] < 0x80, "a short packet: {header:02x?}");
    let mut body = vec![0u8; usize::from(header[1])];
    client.read_exact(&mut body).unwrap();
    (header[0], body)
}

pub fn clean_connect(client_id: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    bytes_field(b"MQTT", &mut body);
    body.extend_from_slice(&[5, 0x02]);
    body.extend_from_slice(&60u16.to_be_bytes());
    body.push(0);
    bytes_field(client_id, &mut body);
    packet(0x10, &body)
}
impl Broker {
    pub fn connected(&self, id: &[u8]) -> TcpStream {
        let mut client = TcpStream::connect(self.addr).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        client.write_all(&clean_connect(id)).unwrap();
        let (first, body) = read_short(&mut client);
        assert!(
            first == 0x20 && body[1] == 0,
            "CONNACK {first:02x} {body:02x?}"
        );
        client
    }
}

/// Synchronous wire peer. Suites with different CONNECT flags and assertions
/// implement their own exchanges on this stream.
pub struct Client {
    pub stream: TcpStream,
    pub level: u8,
    pub session_present: bool,
}
impl Client {
    pub fn send(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).expect("write MQTT packet");
    }

    pub fn read(&mut self) -> (u8, Vec<u8>) {
        read_packet(&mut self.stream).expect("read MQTT packet")
    }

    pub fn connect(addr: SocketAddr, level: u8, id: &str) -> Self {
        let mut stream = TcpStream::connect(addr).expect("connect");
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut body = Vec::new();
        text("MQTT", &mut body);
        body.push(level);
        body.push(0x02);
        body.extend_from_slice(&60u16.to_be_bytes());
        if level == V5 {
            body.push(0);
        }
        text(id, &mut body);
        stream.write_all(&packet(0x10, &body)).unwrap();
        let mut client = Self {
            stream,
            level,
            session_present: false,
        };
        let (first, connack) = client.read();
        assert_eq!(first, 0x20, "a CONNACK");
        assert_eq!(connack[1], 0, "a successful CONNACK");
        client
    }

    pub fn subscribe(&mut self, packet_id: u16, filter: &str) {
        let mut body = packet_id.to_be_bytes().to_vec();
        if self.level == V5 {
            body.push(0);
        }
        text(filter, &mut body);
        body.push(1);
        self.send(&packet(0x82, &body));
        let (first, suback) = self.read();
        assert_eq!(first, 0x90, "a SUBACK");
        assert_eq!(suback.last(), Some(&1), "granted");
    }

    pub fn publish(&mut self, packet_id: u16, topic: &str, qos: u8) {
        let mut body = Vec::new();
        text(topic, &mut body);
        if qos > 0 {
            body.extend_from_slice(&packet_id.to_be_bytes());
        }
        if self.level == V5 {
            body.push(0);
        }
        body.extend_from_slice(b"payload");
        self.send(&packet(0x30 | (qos << 1), &body));
    }

    pub fn alive(&mut self) {
        self.send(&[0xc0, 0]);
        let (first, _) = self.read();
        assert_eq!(first, 0xd0, "a PINGRESP, the connection still open");
    }

    pub fn persistent(
        addr: SocketAddr,
        level: u8,
        id: &str,
        receive_max: Option<u16>,
        expiry: u32,
        wait: Duration,
    ) -> (Self, bool) {
        let mut stream = TcpStream::connect(addr).expect("connect TCP");
        stream.set_nodelay(true).expect("nodelay");
        stream.set_read_timeout(Some(wait)).expect("read timeout");
        stream.set_write_timeout(Some(wait)).expect("write timeout");

        let mut body = Vec::new();
        text("MQTT", &mut body);
        body.push(level);
        body.push(0x00); // Clean Start / Clean Session = 0 (persistent)
        body.extend_from_slice(&60u16.to_be_bytes());
        if level == V5 {
            let mut props = Vec::new();
            props.push(0x11);
            props.extend_from_slice(&expiry.to_be_bytes());
            if let Some(rm) = receive_max {
                props.push(0x21);
                props.extend_from_slice(&rm.to_be_bytes());
            }
            varint(props.len(), &mut body);
            body.extend_from_slice(&props);
        }
        text(id, &mut body);
        stream
            .write_all(&packet(0x10, &body))
            .expect("write CONNECT");

        let mut client = Self {
            stream,
            level,
            session_present: false,
        };
        let (first, connack) = client.read();
        assert_eq!(first, 0x20, "expected CONNACK for {id}");
        assert_eq!(connack[1], 0x00, "expected CONNACK success for {id}");
        client.session_present = connack[0] & 1 == 1;
        let present = client.session_present;
        (client, present)
    }
}
