//! CONNECTs that wait for their password check, on the wire: bursts past
//! the pool's bounds are served, what may wait is bounded, and one address
//! does not hold the others back.
//!
//! A CONNECT of `costly` holds its place in the pool: its line has the most
//! iterations a case has use for, and its check stops when its client
//! closes. A case that needs the pool held for long has several of them,
//! one after the other in each worker.
//! Users and passwords are made up for the tests.

use crate::support::Broker;
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpStream};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use mqttiumd::auth::passwd::pbkdf2_sha512;
use nix::sys::signal::Signal;

use crate::journal;

static NEXT: AtomicUsize = AtomicUsize::new(0);

/// How long a case waits for a step before it gives up; no bound on how
/// soon the step comes.
const PATIENCE: Duration = Duration::from_secs(60);

/// Every connection of a case is accepted, in the instrumented build too
/// (16 by default there), and the budget outlasts the case: a CONNECT is
/// answered for what the case is about, not for its deadline.
const CONF: &str = "max_connections 512\npassword_file @PASSWD@\nallow_anonymous false\n\
                    mqttiumd_connect_timeout 20\n";

fn base64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let n = chunk.iter().fold(0u32, |n, b| (n << 8) | u32::from(*b)) << (8 * (3 - chunk.len()));
        for i in 0..4 {
            if i <= chunk.len() {
                out.push(ALPHABET[(n >> (18 - 6 * i)) as usize & 63] as char);
            } else {
                out.push('=');
            }
        }
    }
    out
}

/// Alice's line, at `iterations`.
fn alice_line(iterations: u32) -> String {
    let salt = [7u8; 12];
    let digest = pbkdf2_sha512(b"alice-pw", &salt, iterations);
    format!(
        "alice:$7${iterations}${}${}",
        base64(&salt),
        base64(&digest[..])
    )
}

/// The broker on `conf` after a loopback listener, its password file
/// holding `lines`.
fn start_broker(conf: &str, lines: &[String]) -> Broker {
    use std::os::unix::fs::PermissionsExt;
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-auth-wait-wire-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let passwords = dir.join("passwd");
    std::fs::write(&passwords, lines.join("\n") + "\n").unwrap();
    std::fs::set_permissions(&passwords, std::fs::Permissions::from_mode(0o600)).unwrap();
    configure(&dir, conf);
    Broker::start(
        Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
            .arg("-c")
            .arg(dir.join("mosquitto.conf")),
    )
    .in_dir(dir, false)
}

impl Broker {
    /// The journal's records, in order.
    fn auth_journal(&self) -> Vec<serde_json::Value> {
        journal::journal_file_text(self.dir().join("events.jsonl"))
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    /// The records of `kind`, in order.
    fn auth_records(&self, kind: &str) -> Vec<serde_json::Value> {
        let mut records = self.auth_journal();
        records.retain(|record| record["kind"] == kind);
        records
    }

    /// The records of `kind`, in order, once they are `count`.
    fn all(&self, kind: &str, count: usize) -> Vec<serde_json::Value> {
        let patience = Instant::now() + PATIENCE;
        loop {
            let records = self.auth_records(kind);
            if records.len() == count {
                return records;
            }
            assert!(Instant::now() < patience, "{} {kind}", records.len());
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// The records of `kind`, in order, once one is of `connection`.
    fn up_to(&self, kind: &str, connection: &serde_json::Value) -> Vec<serde_json::Value> {
        let patience = Instant::now() + PATIENCE;
        loop {
            let records = self.auth_records(kind);
            if records.iter().any(|it| it["connection"] == *connection) {
                return records;
            }
            assert!(Instant::now() < patience, "no {kind} of {connection}");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// The first record of `kind`, once there is one.
    fn recorded(&self, kind: &str) -> serde_json::Value {
        let patience = Instant::now() + PATIENCE;
        loop {
            if let Some(record) = self.auth_records(kind).into_iter().next() {
                return record;
            }
            assert!(Instant::now() < patience, "no {kind} record");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// How many CONNECTs were answered busy, by the reason.
    fn busy(&self) -> HashMap<String, usize> {
        let mut stages = HashMap::new();
        for record in self.auth_records("connect_busy") {
            let stage = record["details"]["stage"].as_str().unwrap().to_owned();
            *stages.entry(stage).or_default() += 1;
        }
        stages
    }

    /// The checks of `count` CONNECTs of `costly`, the `n`th from
    /// `source(n)`.
    fn hold(&self, source: impl Fn(usize) -> Ipv4Addr, count: usize) -> Vec<TcpStream> {
        (0..count)
            .map(|n| self.connect(V5, source(n), &format!("held-{n}"), "costly"))
            .collect()
    }

    /// CONNECTs of alice, the `n`th from `source(n)`, one after the other
    /// until one is answered busy, and the reasons then.
    fn until_busy(
        &self,
        source: impl Fn(usize) -> Ipv4Addr,
    ) -> (Vec<TcpStream>, HashMap<String, usize>) {
        let mut clients = Vec::new();
        loop {
            assert!(clients.len() < 480, "never answered busy");
            for _ in 0..8 {
                let n = clients.len();
                clients.push(self.connect(V5, source(n), &format!("fill-{n}"), "alice"));
            }
            let busy = self.busy();
            if !busy.is_empty() {
                return (clients, busy);
            }
        }
    }

    /// A connection from `source` that sent the CONNECT of `client` as
    /// `user`.
    fn connect(&self, version: u8, source: Ipv4Addr, client: &str, user: &str) -> TcpStream {
        let socket =
            socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None).unwrap();
        socket
            .bind(&SocketAddr::new(IpAddr::V4(source), 0).into())
            .unwrap();
        socket.connect(&self.addr.into()).unwrap();
        let mut stream: TcpStream = socket.into();
        stream.set_read_timeout(Some(PATIENCE)).unwrap();
        let mut body = b"\0\x04MQTT".to_vec();
        body.extend_from_slice(&[version, 0xc2, 0, 60]);
        if version == V5 {
            body.push(0);
        }
        for bytes in [client, user, "alice-pw"] {
            body.extend_from_slice(&u16::try_from(bytes.len()).unwrap().to_be_bytes());
            body.extend_from_slice(bytes.as_bytes());
        }
        let mut packet = vec![0x10, u8::try_from(body.len()).unwrap()];
        packet.extend_from_slice(&body);
        stream.write_all(&packet).unwrap();
        stream
    }
}

const V5: u8 = 5;
const V311: u8 = 4;
const ACCEPTED: Option<u8> = Some(0);
const BUSY: Option<u8> = Some(0x89);

/// The return code of the CONNACK, `None` for a close without one.
fn code(stream: &mut TcpStream) -> Option<u8> {
    let mut head = [0u8; 4];
    stream.read_exact(&mut head).ok()?;
    assert_eq!(head[0], 0x20, "{head:02x?}");
    Some(head[3])
}

/// The `n`th client address.
fn address(n: usize) -> Ipv4Addr {
    Ipv4Addr::from(0x7f00_0201 + u32::try_from(n).unwrap())
}

/// `costly`'s line: a digest no password gives, at `iterations`.
fn costly_line(iterations: u32) -> String {
    format!(
        "costly:$7${iterations}$AAAAAAAAAAAAAAAA${}AA==",
        "A".repeat(84)
    )
}

/// The longest check there is: seconds in a debug build.
const LONGEST: u32 = mqttiumd::auth::passwd::MAX_ITERATIONS;
/// A check that outlasts the arrival of a case's CONNECTs, and of which a
/// CONNECT may wait for several within its budget.
const LONG: u32 = 50_000;

/// Fifty clients behind one address connect together, by default: every one
/// is accepted, none answered busy. Their number is the subject, not the cost
/// of a check, which has the time of its CONNECT also on a loaded machine.
#[test]
fn fifty_clients_of_one_address_connect_together() {
    let broker = start_broker(CONF, &[alice_line(1_000)]);
    let mut clients: Vec<_> = (0..50)
        .map(|n| broker.connect(V5, address(1), &format!("burst-{n}"), "alice"))
        .collect();
    let codes: Vec<_> = clients.iter_mut().map(code).collect();
    assert_eq!(codes, [ACCEPTED; 50]);
    assert_eq!(broker.busy(), HashMap::new());
}

/// Six CONNECTs of an address, MQTT 5 and MQTT 3.1.1, come while its first
/// checks run: four are checked at once and the others wait, whichever the
/// broker takes first. Every one is accepted, as is the CONNECT of another
/// address, and none is answered busy.
#[test]
fn the_fifth_connect_of_an_address_waits_and_is_accepted() {
    let broker = start_broker(CONF, &[alice_line(LONG)]);
    let mut clients: Vec<_> = [V5, V311, V5, V311, V5, V311]
        .into_iter()
        .enumerate()
        .map(|(n, version)| broker.connect(version, address(0), &format!("burst-{n}"), "alice"))
        .collect();
    clients.push(broker.connect(V5, address(1), "other", "alice"));
    let codes: Vec<_> = clients.iter_mut().map(code).collect();
    assert_eq!(codes, [ACCEPTED; 7]);
    assert_eq!(broker.busy(), HashMap::new());
}

/// Sixty addresses connect together while the pool holds costly checks:
/// one costly line in the password file makes the pool's queue short, and
/// the CONNECTs past it wait. Every one is accepted.
#[test]
fn a_burst_of_many_addresses_past_the_queue_is_accepted() {
    let broker = start_broker(CONF, &[alice_line(1_000), costly_line(LONGEST)]);
    let held = broker.hold(|_| address(0), 2);
    let mut clients: Vec<_> = (1..=60)
        .map(|n| broker.connect(V5, address(n), &format!("burst-{n}"), "alice"))
        .collect();
    drop(held);
    let codes: Vec<_> = clients.iter_mut().map(code).collect();
    assert_eq!(codes, [ACCEPTED; 60]);
    assert_eq!(broker.busy(), HashMap::new());
}

/// One address floods the broker: its CONNECTs past what may wait are
/// answered busy at once, for that reason, and those that wait are served
/// in their turn. A client of another address meanwhile is not refused, and
/// is served before them.
#[test]
fn a_flood_of_one_address_does_not_hold_another_back() {
    let broker = start_broker(CONF, &[alice_line(1_000), costly_line(LONG)]);
    let held = broker.hold(|_| address(0), 8);
    let (mut flood, busy) = broker.until_busy(|_| address(0));
    assert_eq!(
        busy.keys().collect::<Vec<_>>(),
        ["auth_source_wait_full"],
        "{busy:?}"
    );
    let mut honest = broker.connect(V5, address(1), "honest", "alice");
    let honest_opened = broker
        .all("connection_opened", held.len() + flood.len() + 1)
        .pop()
        .unwrap();
    assert_eq!(code(&mut honest), ACCEPTED);
    drop(held);
    let codes: Vec<_> = flood.iter_mut().map(code).collect();
    let refused = codes.iter().filter(|code| **code == BUSY).count();
    let served = codes.iter().filter(|code| **code == ACCEPTED).count();
    assert_eq!(refused + served, flood.len(), "{codes:?}");
    assert!(served >= 60, "{served} waited");
    broker.all("connect_busy", refused);
    assert_eq!(
        broker.busy(),
        HashMap::from([("auth_source_wait_full".to_owned(), refused)])
    );
    let order = broker.up_to("connect_validated", &honest_opened["connection"]);
    let before = order
        .iter()
        .position(|record| record["connection"] == honest_opened["connection"])
        .expect("the honest client was served");
    assert!(
        before < served / 2,
        "served after {before} of the {served} CONNECTs of the flood"
    );
}

/// Many addresses together fill what may wait: the CONNECTs past it are
/// answered busy at once, for that reason, and the others are served.
#[test]
fn a_flood_of_many_addresses_is_bounded() {
    let broker = start_broker(CONF, &[alice_line(1_000), costly_line(LONGEST)]);
    let held = broker.hold(|n| address(500 + n), 8);
    let (mut flood, busy) = broker.until_busy(address);
    assert_eq!(
        busy.keys().collect::<Vec<_>>(),
        ["auth_queue_wait_full"],
        "{busy:?}"
    );
    drop(held);
    let codes: Vec<_> = flood.iter_mut().map(code).collect();
    let refused = codes.iter().filter(|code| **code == BUSY).count();
    let served = codes.iter().filter(|code| **code == ACCEPTED).count();
    assert_eq!(refused + served, flood.len(), "{codes:?}");
    assert!(served >= 120, "{served} waited");
    assert_eq!(
        broker.busy(),
        HashMap::from([("auth_queue_wait_full".to_owned(), refused)])
    );
}

/// `mqttiumd_auth_per_source`: with one check an address, 66 CONNECTs of an
/// address are one checked, 64 that wait and one answered busy; with more
/// checks, none would be. Another address is served meanwhile. The `ready`
/// record tells the value; a reload that changes it names it and leaves it
/// as it was.
#[test]
fn the_checks_of_an_address_are_as_many_as_the_setting_says() {
    let conf = format!("{CONF}mqttiumd_auth_per_source 1\n");
    let broker = start_broker(&conf, &[alice_line(1_000), costly_line(LONGEST)]);
    assert_eq!(broker.recorded("ready")["details"]["auth_per_source"], 1);
    let mut opened = 0;
    for reloaded in [false, true] {
        if reloaded {
            configure(
                broker.dir(),
                &format!("{CONF}mqttiumd_auth_per_source 64\n"),
            );
            broker.signal(Signal::SIGHUP);
            assert_eq!(
                broker.recorded("restart_required")["details"]["directives"],
                serde_json::json!(["mqttiumd_auth_per_source"])
            );
            broker.recorded("policy_reload_completed");
        }
        let checked = || broker.auth_records("credentials_refused").len();
        let busy = || broker.auth_records("connect_busy").len();
        let (checked_before, busy_before) = (checked(), busy());
        let mut clients = Vec::new();
        let patience = Instant::now() + PATIENCE;
        while busy() == busy_before {
            assert!(Instant::now() < patience, "more than one check at once");
            // A check that ended made place for one more CONNECT.
            while clients.len() < 66 + checked() - checked_before {
                let client = format!("held-{}", clients.len());
                clients.push(broker.connect(V5, address(0), &client, "costly"));
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        let mut other = broker.connect(V5, address(1), "other", "alice");
        assert_eq!(code(&mut other), ACCEPTED);
        // Beside those answered busy, one is checked and 64 wait.
        let refused = busy() - busy_before;
        assert!(refused + 65 <= clients.len(), "{refused} answered busy");
        opened += clients.len() + 1;
        drop((clients, other));
        // What they held is given back before the next ones come.
        broker.all("connection_closed", opened);
    }
    assert_eq!(
        broker.busy().keys().collect::<Vec<_>>(),
        ["auth_source_wait_full"]
    );
}

/// A stop while CONNECTs wait is clean, and offers them nothing: they read
/// the end of their connection, no busy answer.
#[test]
fn a_stop_while_connects_wait_is_clean() {
    let mut broker = start_broker(CONF, &[alice_line(1_000), costly_line(LONGEST)]);
    let held = broker.hold(|_| address(0), 8);
    // One was refused: as many wait as may.
    let (mut clients, before) = broker.until_busy(|_| address(0));
    broker.signal(Signal::SIGTERM);
    assert!(broker.child.wait().unwrap().success());
    drop(held);
    let codes: Vec<_> = clients.iter_mut().map(code).collect();
    let refused = codes.iter().filter(|code| **code == BUSY).count();
    let ended = codes.iter().filter(|code| code.is_none()).count();
    assert_eq!(refused + ended, clients.len(), "{codes:?}");
    assert!(ended >= 60, "{ended} waited");
    // Those refused were refused for the bound, before the stop.
    assert_eq!(
        broker.busy().keys().collect::<Vec<_>>(),
        before.keys().collect::<Vec<_>>()
    );
}

fn configure(dir: &std::path::Path, conf: &str) {
    std::fs::write(
        dir.join("mosquitto.conf"),
        format!(
            "listener 0 127.0.0.1\nmqttiumd_storage_mode volatile\nlog_dest file {}\n{}",
            dir.join("events.jsonl").display(),
            conf.replace("@PASSWD@", dir.join("passwd").to_str().unwrap())
        ),
    )
    .unwrap();
}

/// The records of a connection name its address, and those of its CONNECT its
/// client and its user, served, refused or answered busy; no password is in the
/// journal.
#[test]
fn the_records_of_a_connection_say_who_it_is() {
    let broker = start_broker(CONF, &[alice_line(1_000), costly_line(LONG)]);
    let mut clients = Vec::new();
    for (user, answer) in [("alice", ACCEPTED), ("mallory", Some(0x87))] {
        let long = format!("{user}-{}", "c".repeat(40));
        let mut client = broker.connect(V5, address(3), &long, user);
        assert_eq!(code(&mut client), answer, "{user}");
        clients.push((client, long));
    }
    let from = |n: usize| clients[n].0.local_addr().unwrap().to_string();
    let opened = broker.all("connection_opened", 2);
    assert_eq!(opened[0]["details"]["address"], from(0), "{opened:?}");
    assert_eq!(opened[1]["details"]["address"], from(1), "{opened:?}");
    let served = &broker.recorded("connect_validated")["details"];
    assert_eq!(served["client"], clients[0].1, "{served}");
    assert_eq!(served["user"], "alice", "{served}");
    let refused = &broker.recorded("credentials_refused")["details"];
    assert_eq!(
        *refused,
        serde_json::json!({
            "address": from(1), "client": clients[1].1, "reason": 0x87,
            "stage": "credentials", "user": "mallory",
        })
    );

    let _held = broker.hold(|_| address(0), 8);
    let (flood, _) = broker.until_busy(|_| address(0));
    let busy = &broker.recorded("connect_busy")["details"];
    let from: Vec<_> = flood
        .iter()
        .map(|client| client.local_addr().unwrap().to_string())
        .collect();
    let n = from.iter().position(|from| busy["address"] == **from);
    let n = n.unwrap_or_else(|| panic!("{busy} of none of {from:?}"));
    assert_eq!(busy["client"], format!("fill-{n}"), "{busy}");
    assert_eq!(busy["user"], "alice", "{busy}");
    let journal = journal::journal_file_text(broker.dir().join("events.jsonl"));
    assert!(!journal.contains("alice-pw"));
}
