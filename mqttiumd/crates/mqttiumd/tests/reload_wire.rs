//! The reload of the configuration on SIGHUP, on the wire: who a new
//! password file or a new `allow_anonymous` closes, whose sessions and
//! Wills it ends, what it leaves alone, and a file that cannot be read.
//! The behaviours that match Mosquitto 2.1.4 were measured on it with the
//! same configurations; the differences are named where they are pinned.
//!
//! Users and passwords are made up for the tests.
#[path = "support/journal.rs"]
mod journal;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use mqttiumd::auth::passwd::pbkdf2_sha512;

static NEXT: AtomicUsize = AtomicUsize::new(0);

struct Broker {
    child: Child,
    addr: SocketAddr,
    dir: PathBuf,
    /// The store survives a restart (SQLite) or not (volatile).
    durable: bool,
    /// The run: each has its own journal.
    run: usize,
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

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

/// A `$7$` line as `mosquitto_passwd` writes it; `salt` varies the line of
/// one password.
fn passwd_line(user: &str, password: &str, salt: u8) -> String {
    let salt: Vec<u8> = (0..64u8)
        .map(|i| i.wrapping_mul(7).wrapping_add(salt))
        .collect();
    let digest = pbkdf2_sha512(password.as_bytes(), &salt, 1_000);
    format!("{user}:$7$1000${}${}", base64(&salt), base64(&digest[..]))
}

impl Broker {
    fn conf(&self) -> PathBuf {
        self.dir.join("mosquitto.conf")
    }

    fn passwd(&self) -> PathBuf {
        self.dir.join("passwd")
    }

    /// Writes the password file: (user, password, salt).
    fn write_users(&self, users: &[(&str, &str, u8)]) {
        let lines: Vec<String> = users
            .iter()
            .map(|(user, password, salt)| passwd_line(user, password, *salt))
            .collect();
        std::fs::write(self.passwd(), lines.join("\n") + "\n").unwrap();
        set_private(&self.passwd());
    }

    /// Writes the configuration: a loopback listener (`port` 0: any), the
    /// store, the run's journal, then `tail` (`@PASSWD@` is the password
    /// file).
    fn write_conf(&self, port: u16, tail: &str) {
        let storage = if self.durable {
            format!(
                "persistence true\npersistence_location {}/\npersistence_file state.sqlite\n",
                self.dir.display()
            )
        } else {
            "mqttiumd_storage_mode volatile\n".to_owned()
        };
        std::fs::write(
            self.conf(),
            format!(
                "listener {port} 127.0.0.1\n{storage}log_dest file {}\n{}",
                self.journal_path().display(),
                tail.replace("@PASSWD@", self.passwd().to_str().unwrap())
            ),
        )
        .unwrap();
    }

    fn journal_path(&self) -> PathBuf {
        self.dir.join(format!("events-{}.jsonl", self.run))
    }

    fn start(tail: &str, users: &[(&str, &str, u8)]) -> Self {
        Self::start_with(false, tail, users)
    }

    fn start_with(durable: bool, tail: &str, users: &[(&str, &str, u8)]) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-reload-wire-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let mut broker = Broker {
            child: Command::new("true").spawn().unwrap(),
            addr: "127.0.0.1:1".parse().unwrap(),
            dir,
            durable,
            run: 0,
        };
        let _ = broker.child.wait();
        broker.write_users(users);
        broker.write_conf(0, tail);
        broker.spawn();
        broker
    }

    /// Starts the broker on the configuration written.
    fn spawn(&mut self) {
        let mut child = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
            .args(["-c", self.conf().to_str().unwrap()])
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn mqttiumd -c");
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .expect("readiness");
        self.addr = line
            .strip_prefix("mqttiumd ready ")
            .unwrap_or_else(|| panic!("unexpected ready line: {line:?}"))
            .split_whitespace()
            .next()
            .unwrap()
            .parse()
            .unwrap();
        self.child = child;
    }

    /// Stops the broker (SIGTERM, a clean stop) and starts it again on
    /// `tail`, with a new journal.
    fn restart(&mut self, tail: &str) {
        let pid = nix::unistd::Pid::from_raw(i32::try_from(self.child.id()).unwrap());
        nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGTERM).unwrap();
        assert!(
            self.child.wait().unwrap().success(),
            "the stop was not clean"
        );
        self.run += 1;
        self.write_conf(0, tail);
        self.spawn();
    }

    fn journal(&self) -> String {
        journal::journal_file_text(self.journal_path())
    }

    /// Sends SIGHUP and waits for the `n`th record of `kind` (counted from
    /// the start of the journal).
    fn hup_until(&self, kind: &str, n: usize) -> String {
        let pid = nix::unistd::Pid::from_raw(i32::try_from(self.child.id()).unwrap());
        nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGHUP).unwrap();
        self.wait_for(kind, n)
    }

    fn wait_for(&self, kind: &str, n: usize) -> String {
        let pattern = format!("\"kind\":\"{kind}\"");
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let journal = self.journal();
            if let Some(line) = journal.lines().filter(|l| l.contains(&pattern)).nth(n - 1) {
                return line.to_owned();
            }
            assert!(Instant::now() < deadline, "no {kind} #{n} in:\n{journal}");
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

#[cfg(unix)]
fn set_private(path: &std::path::Path) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
}

fn field(bytes: &[u8], out: &mut Vec<u8>) {
    out.extend_from_slice(&u16::try_from(bytes.len()).unwrap().to_be_bytes());
    out.extend_from_slice(bytes);
}

fn packet(first: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![first];
    let mut n = body.len();
    loop {
        let mut byte = (n % 128) as u8;
        n /= 128;
        if n > 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if n == 0 {
            break;
        }
    }
    out.extend_from_slice(body);
    out
}

/// An MQTT 3.1.1 CONNECT: a persistent session (`clean` false) or not, a
/// QoS 0 Will on `will` (payload "gone") if given, credentials if given.
fn connect(client: &str, clean: bool, will: Option<&str>, user: Option<(&str, &str)>) -> Vec<u8> {
    let mut flags = if clean { 0x02 } else { 0 };
    if will.is_some() {
        flags |= 0x04;
    }
    if user.is_some() {
        flags |= 0xc0;
    }
    let mut body = Vec::new();
    field(b"MQTT", &mut body);
    body.extend_from_slice(&[4, flags, 0, 60]);
    field(client.as_bytes(), &mut body);
    if let Some(topic) = will {
        field(topic.as_bytes(), &mut body);
        field(b"gone", &mut body);
    }
    if let Some((name, password)) = user {
        field(name.as_bytes(), &mut body);
        field(password.as_bytes(), &mut body);
    }
    packet(0x10, &body)
}

fn read_packet(stream: &mut TcpStream) -> Option<(u8, Vec<u8>)> {
    let mut first = [0u8; 1];
    if stream.read(&mut first).ok()? == 0 {
        return None;
    }
    let mut len = 0usize;
    let mut shift = 0;
    loop {
        let mut b = [0u8; 1];
        stream.read_exact(&mut b).ok()?;
        len |= usize::from(b[0] & 0x7f) << shift;
        shift += 7;
        if b[0] & 0x80 == 0 {
            break;
        }
    }
    let mut body = vec![0; len];
    stream.read_exact(&mut body).ok()?;
    Some((first[0], body))
}

/// Connects; returns the stream and the CONNACK body.
fn open(addr: SocketAddr, packet: &[u8]) -> (TcpStream, Vec<u8>) {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream.write_all(packet).unwrap();
    let (first, body) = read_packet(&mut stream).expect("a CONNACK");
    assert_eq!(first, 0x20, "{body:02x?}");
    (stream, body)
}

/// Subscribes to `filter` at QoS 0 and reads the SUBACK.
fn subscribe(stream: &mut TcpStream, filter: &str) {
    let mut body = vec![0, 1];
    field(filter.as_bytes(), &mut body);
    body.push(0);
    stream.write_all(&packet(0x82, &body)).unwrap();
    let (first, _) = read_packet(stream).expect("a SUBACK");
    assert_eq!(first, 0x90);
}

/// Whether the peer closed `stream` within `limit`.
fn closed_within(stream: &mut TcpStream, limit: Duration) -> bool {
    stream.set_read_timeout(Some(limit)).unwrap();
    let mut byte = [0u8; 1];
    match stream.read(&mut byte) {
        Ok(0) => true,
        Ok(_) => false,
        Err(e) => !matches!(
            e.kind(),
            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
        ),
    }
}

/// Whether a PUBLISH reaches `stream` within `limit`.
fn receives(stream: &mut TcpStream, limit: Duration) -> bool {
    stream.set_read_timeout(Some(limit)).unwrap();
    matches!(read_packet(stream), Some((first, _)) if first & 0xf0 == 0x30)
}

/// Whether the connection still answers a PINGREQ.
fn alive(stream: &mut TcpStream) -> bool {
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    stream.write_all(&[0xc0, 0]).is_ok() && matches!(read_packet(stream), Some((0xd0, _)))
}

const ACCEPTED: [u8; 2] = [0, 0];
const PRESENT: [u8; 2] = [1, 0];
const NOT_AUTHORIZED: [u8; 2] = [0, 5];
const TAIL: &str = "allow_anonymous false\npassword_file @PASSWD@\n";

/// A user the new password file removes is closed without its Will and
/// its session is erased: added again, it finds no session. Another user
/// stays connected. Mosquitto 2.1.4 closes it without the Will and keeps
/// the session; the erase is a stated difference (a later namesake
/// inherits nothing; no abandoned queue grows).
#[test]
fn removed_user_is_closed_without_will_and_its_session_erased() {
    let users = [("alice", "a-pw", 1), ("watch", "w-pw", 2)];
    let broker = Broker::start(TAIL, &users);
    let (mut watch, ack) = open(
        broker.addr,
        &connect("w", true, None, Some(("watch", "w-pw"))),
    );
    assert_eq!(ack, ACCEPTED);
    subscribe(&mut watch, "will/#");
    let (mut alice, ack) = open(
        broker.addr,
        &connect("a", false, Some("will/a"), Some(("alice", "a-pw"))),
    );
    assert_eq!(ack, ACCEPTED);
    broker.write_users(&users[1..]);
    let done = broker.hup_until("policy_reload_completed", 1);
    assert!(
        closed_within(&mut alice, Duration::from_secs(2)),
        "alice still connected"
    );
    assert!(
        !receives(&mut watch, Duration::from_millis(500)),
        "the Will was published"
    );
    assert!(alive(&mut watch), "an unaffected user was closed");
    assert!(done.contains("\"closed_sessions\":1"), "{done}");
    // Refused now, as an unknown user.
    let (_, ack) = open(
        broker.addr,
        &connect("a", false, None, Some(("alice", "a-pw"))),
    );
    assert_eq!(ack, NOT_AUTHORIZED);
    broker.write_users(&users);
    broker.hup_until("policy_reload_completed", 2);
    let (_, ack) = open(
        broker.addr,
        &connect("a", false, None, Some(("alice", "a-pw"))),
    );
    assert_eq!(ack, ACCEPTED, "the erased session came back");
}

/// A user whose password-file line changed is closed without its Will;
/// its session is kept. The same line leaves it connected. Mosquitto
/// 2.1.4 also closes it (it checks the kept password again); a line
/// written again with the same password and a new salt closes here, not
/// there: a verified password is not kept in memory (stated difference).
#[test]
fn changed_password_closes_without_will_and_keeps_the_session() {
    let users = [("alice", "a-pw", 1), ("watch", "w-pw", 2)];
    let broker = Broker::start(TAIL, &users);
    let (mut watch, _) = open(
        broker.addr,
        &connect("w", true, None, Some(("watch", "w-pw"))),
    );
    subscribe(&mut watch, "will/#");
    let (mut alice, _) = open(
        broker.addr,
        &connect("a", false, Some("will/a"), Some(("alice", "a-pw"))),
    );
    // Nothing changed: nobody is closed.
    broker.hup_until("policy_reload_completed", 1);
    assert!(alive(&mut alice));
    broker.write_users(&[("alice", "new-pw", 3), ("watch", "w-pw", 2)]);
    broker.hup_until("policy_reload_completed", 2);
    assert!(
        closed_within(&mut alice, Duration::from_secs(2)),
        "alice still connected"
    );
    assert!(
        !receives(&mut watch, Duration::from_millis(500)),
        "the Will was published"
    );
    let (_, ack) = open(
        broker.addr,
        &connect("a", false, None, Some(("alice", "a-pw"))),
    );
    assert_eq!(ack, NOT_AUTHORIZED, "the old password still works");
    let (_, ack) = open(
        broker.addr,
        &connect("a", false, None, Some(("alice", "new-pw"))),
    );
    assert_eq!(ack, PRESENT, "the session was not kept");
}

/// `allow_anonymous` turned off: the anonymous connections close without
/// their Will and, anonymous access being off on every listener, the
/// anonymous sessions are erased. As Mosquitto 2.1.4 for the connection.
#[test]
fn anonymous_off_closes_without_will() {
    let users = [("watch", "w-pw", 2)];
    let broker = Broker::start("allow_anonymous true\npassword_file @PASSWD@\n", &users);
    let (mut watch, _) = open(
        broker.addr,
        &connect("w", true, None, Some(("watch", "w-pw"))),
    );
    subscribe(&mut watch, "will/#");
    let (mut anon, ack) = open(broker.addr, &connect("n", false, Some("will/n"), None));
    assert_eq!(ack, ACCEPTED);
    broker.write_conf(0, TAIL);
    let done = broker.hup_until("policy_reload_completed", 1);
    assert!(
        closed_within(&mut anon, Duration::from_secs(2)),
        "anonymous still connected"
    );
    assert!(
        !receives(&mut watch, Duration::from_millis(500)),
        "the Will was published"
    );
    assert!(alive(&mut watch));
    assert!(done.contains("\"closed_sessions\":1"), "{done}");
    let (_, ack) = open(broker.addr, &connect("n", false, None, None));
    assert_eq!(ack, NOT_AUTHORIZED);
}

/// `listener_allow_anonymous` turned off closes the anonymous connections of
/// its listener, whatever `allow_anonymous` says; a file whose two lines
/// contradict each other opens nothing: the rules in force stay.
#[test]
fn a_listener_closed_to_anonymous_clients_closes_them() {
    let users = [("watch", "w-pw", 2)];
    let open_to_all = "allow_anonymous true\npassword_file @PASSWD@\n";
    let broker = Broker::start(open_to_all, &users);
    let (mut anon, ack) = open(broker.addr, &connect("n", true, None, None));
    assert_eq!(ack, ACCEPTED);
    broker.write_conf(0, &format!("listener_allow_anonymous false\n{open_to_all}"));
    let done = broker.hup_until("policy_reload_completed", 1);
    assert!(
        closed_within(&mut anon, Duration::from_secs(2)),
        "anonymous still connected"
    );
    assert!(done.contains("\"closed_sessions\":1"), "{done}");
    let refused = || open(broker.addr, &connect("n", true, None, None)).1;
    assert_eq!(refused(), NOT_AUTHORIZED);
    broker.write_conf(
        0,
        &format!("listener_allow_anonymous false\nlistener_allow_anonymous true\n{open_to_all}"),
    );
    broker.hup_until("policy_reload_failed", 1);
    assert_eq!(refused(), NOT_AUTHORIZED);
}

/// A user added to the password file connects after SIGHUP.
#[test]
fn added_user_connects_after_reload() {
    let broker = Broker::start(TAIL, &[("alice", "a-pw", 1)]);
    let (_, ack) = open(
        broker.addr,
        &connect("b", true, None, Some(("bob", "b-pw"))),
    );
    assert_eq!(ack, NOT_AUTHORIZED);
    broker.write_users(&[("alice", "a-pw", 1), ("bob", "b-pw", 2)]);
    broker.hup_until("policy_reload_completed", 1);
    let (_, ack) = open(
        broker.addr,
        &connect("b", true, None, Some(("bob", "b-pw"))),
    );
    assert_eq!(ack, ACCEPTED);
}

/// A file that cannot be parsed changes nothing: the journal says so and
/// the users of the configuration in force still connect.
#[test]
fn parse_failure_keeps_old_policy() {
    let broker = Broker::start(TAIL, &[("alice", "a-pw", 1)]);
    let (mut alice, _) = open(
        broker.addr,
        &connect("a", true, None, Some(("alice", "a-pw"))),
    );
    std::fs::write(broker.conf(), "listener 0 127.0.0.1\nno_such_directive 1\n").unwrap();
    broker.hup_until("policy_reload_failed", 1);
    assert!(alive(&mut alice), "a failed reload closed a client");
    let (_, ack) = open(
        broker.addr,
        &connect("a2", true, None, Some(("alice", "a-pw"))),
    );
    assert_eq!(ack, ACCEPTED);
    assert!(!broker.journal().contains("policy_reload_started"));
}

/// A changed directive that a reload cannot apply is left as it was and
/// named; the broker keeps serving where it listened. The port of a
/// listener that runs is not one of them: the file no longer says what its
/// rules are, and is refused.
#[test]
fn non_reloadable_change_journals_restart_required() {
    let broker = Broker::start(TAIL, &[("alice", "a-pw", 1)]);
    broker.write_conf(1, TAIL);
    let record = broker.hup_until("policy_reload_failed", 1);
    assert!(record.contains("listener port 0"), "{record}");
    broker.write_conf(0, &format!("{TAIL}listener 1 127.0.0.1\n"));
    let record = broker.hup_until("restart_required", 1);
    assert!(record.contains("\"listener\""), "{record}");
    broker.wait_for("policy_reload_completed", 1);
    let (_, ack) = open(
        broker.addr,
        &connect("a", true, None, Some(("alice", "a-pw"))),
    );
    assert_eq!(ack, ACCEPTED);
}

/// `log_timestamp` changed together with `max_keepalive`, in both
/// directions: a reload names both and keeps the records as they were,
/// through the stop; the next start writes them as the file now says.
#[test]
fn a_changed_log_timestamp_waits_for_a_restart() {
    let off = format!("{TAIL}log_timestamp false\nmax_keepalive 60\n");
    let mut broker = Broker::start(TAIL, &[("alice", "a-pw", 1)]);
    for (stamped, next) in [(true, off.as_str()), (false, TAIL)] {
        broker.write_conf(0, next);
        let record = broker.hup_until("restart_required", 1);
        assert!(
            record.contains("\"log_timestamp\"") && record.contains("\"max_keepalive\""),
            "{record}"
        );
        broker.wait_for("policy_reload_completed", 1);
        broker.restart(next);
        let previous =
            std::fs::read_to_string(broker.dir.join(format!("events-{}.jsonl", broker.run - 1)))
                .unwrap();
        assert!(previous.contains("\"kind\":\"stopped\""), "{previous}");
        for line in previous.lines() {
            assert_eq!(line.contains("\"time\":"), stamped, "{line}");
        }
        broker.wait_for("ready", 1);
        for line in broker.journal().lines() {
            assert_eq!(line.contains("\"time\":"), !stamped, "{line}");
        }
    }
}

/// At start-up, the sessions of a user the configuration no longer admits
/// are erased before any listener opens, and a second start finds nothing
/// to do: the same rule as a reload, applied to every stored session.
#[test]
fn startup_pass_erases_removed_owners_sessions_once() {
    let users = [("alice", "a-pw", 1), ("bob", "b-pw", 2)];
    let mut broker = Broker::start_with(true, TAIL, &users);
    for (client, user, password) in [("a", "alice", "a-pw"), ("b", "bob", "b-pw")] {
        let (mut stream, ack) = open(
            broker.addr,
            &connect(client, false, None, Some((user, password))),
        );
        assert_eq!(ack, ACCEPTED);
        stream.write_all(&[0xe0, 0]).unwrap();
        assert!(closed_within(&mut stream, Duration::from_secs(2)));
    }
    broker.write_users(&users[1..]);
    broker.restart(TAIL);
    let pass = broker.wait_for("policy_startup_pass", 1);
    assert!(pass.contains("\"closed_sessions\":1"), "{pass}");
    broker.restart(TAIL);
    let pass = broker.wait_for("policy_startup_pass", 1);
    assert!(pass.contains("\"closed_sessions\":0"), "{pass}");
    broker.write_users(&users);
    broker.restart(TAIL);
    let (_, ack) = open(
        broker.addr,
        &connect("a", false, None, Some(("alice", "a-pw"))),
    );
    assert_eq!(ack, ACCEPTED, "the erased session came back");
    let (_, ack) = open(
        broker.addr,
        &connect("b", false, None, Some(("bob", "b-pw"))),
    );
    assert_eq!(ack, PRESENT, "an admitted user's session was erased");
}

/// Subscribes to `filter` at QoS 1 (MQTT 3.1.1) and reads the SUBACK.
fn subscribe_qos1(stream: &mut TcpStream, filter: &str) {
    let mut body = vec![0, 1];
    field(filter.as_bytes(), &mut body);
    body.push(1);
    stream.write_all(&packet(0x82, &body)).unwrap();
    let (first, _) = read_packet(stream).expect("a SUBACK");
    assert_eq!(first, 0x90);
}

/// Publishes `payload` on `topic` at QoS 1 (MQTT 3.1.1) and reads the
/// PUBACK.
fn publish_qos1(stream: &mut TcpStream, topic: &str, id: u16, payload: &[u8]) {
    let mut body = Vec::new();
    field(topic.as_bytes(), &mut body);
    body.extend_from_slice(&id.to_be_bytes());
    body.extend_from_slice(payload);
    stream.write_all(&packet(0x32, &body)).unwrap();
    let (first, _) = read_packet(stream).expect("a PUBACK");
    assert_eq!(first, 0x40);
}

/// A copy queued under the rules in force is not delivered after a restart
/// under rules that deny it: a persistent subscriber offline, two QoS 1
/// messages queued for it, the broker stopped, a `deny` added for one
/// topic, the broker started again: the subscriber resumes and receives
/// the other message only. The start-up pass judges every queued copy
/// against the rules in force before any delivery resumes.
#[test]
fn a_copy_queued_before_a_restart_is_judged_under_the_new_rules() {
    let users = [("sub", "s-pw", 1), ("pub", "p-pw", 2)];
    let mut broker = Broker::start_with(true, TAIL, &users);
    let acl = broker.dir.join("acl");
    std::fs::write(
        &acl,
        "user sub\ntopic read t/#\nuser pub\ntopic write t/#\n",
    )
    .unwrap();
    let tail = format!("{TAIL}acl_file {}\n", acl.display());
    broker.restart(&tail);
    let (mut sub, ack) = open(
        broker.addr,
        &connect("s", false, None, Some(("sub", "s-pw"))),
    );
    assert_eq!(ack, ACCEPTED);
    subscribe_qos1(&mut sub, "t/#");
    sub.write_all(&[0xe0, 0]).unwrap();
    assert!(closed_within(&mut sub, Duration::from_secs(2)));
    let (mut publisher, _) = open(
        broker.addr,
        &connect("p", true, None, Some(("pub", "p-pw"))),
    );
    publish_qos1(&mut publisher, "t/x", 1, b"denied");
    publish_qos1(&mut publisher, "t/y", 2, b"allowed");
    drop(publisher);
    std::fs::write(
        &acl,
        "user sub\ntopic deny t/x\ntopic read t/#\nuser pub\ntopic write t/#\n",
    )
    .unwrap();
    broker.restart(&tail);
    let pass = broker.wait_for("policy_startup_pass", 1);
    assert!(pass.contains("\"purged_obligations\":1"), "{pass}");
    let (mut sub, ack) = open(
        broker.addr,
        &connect("s", false, None, Some(("sub", "s-pw"))),
    );
    assert_eq!(ack, PRESENT);
    let mut received = Vec::new();
    sub.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
    while let Some((first, body)) = read_packet(&mut sub) {
        if first & 0xf0 == 0x30 {
            let topic_len = usize::from(u16::from_be_bytes([body[0], body[1]]));
            received.push(String::from_utf8(body[2..2 + topic_len].to_vec()).unwrap());
            sub.write_all(&[0x40, 2, body[2 + topic_len], body[3 + topic_len]])
                .unwrap();
        }
    }
    assert_eq!(
        received,
        ["t/y"],
        "a denied copy was delivered after the restart"
    );
}

/// An MQTT 3.1.1 CONNECT of a persistent session with a QoS 1 Will on
/// `will` (payload "gone") and credentials.
fn connect_will_qos1(client: &str, will: &str, user: (&str, &str)) -> Vec<u8> {
    let mut body = Vec::new();
    field(b"MQTT", &mut body);
    body.extend_from_slice(&[4, 0xc0 | 0x08 | 0x04, 0, 60]);
    field(client.as_bytes(), &mut body);
    field(will.as_bytes(), &mut body);
    field(b"gone", &mut body);
    field(user.0.as_bytes(), &mut body);
    field(user.1.as_bytes(), &mut body);
    packet(0x10, &body)
}

impl Broker {
    /// Kills the broker (no clean stop) and starts it again on `tail`,
    /// with a new journal.
    fn kill_and_restart(&mut self, tail: &str) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
        self.run += 1;
        self.write_conf(0, tail);
        self.spawn();
    }
}

/// The topics of the PUBLISH packets `stream` receives within `limit` of
/// silence, each acknowledged (QoS 1).
fn topics_received(stream: &mut TcpStream, limit: Duration) -> Vec<String> {
    stream.set_read_timeout(Some(limit)).unwrap();
    let mut topics = Vec::new();
    while let Some((first, body)) = read_packet(stream) {
        if first & 0xf0 == 0x30 {
            let length = usize::from(u16::from_be_bytes([body[0], body[1]]));
            topics.push(String::from_utf8(body[2..2 + length].to_vec()).unwrap());
            if first & 0x06 != 0 {
                stream
                    .write_all(&[0x40, 2, body[2 + length], body[3 + length]])
                    .unwrap();
            }
        }
    }
    topics
}

/// A Will left pending by a crash, of a user removed from the password
/// file before the restart, is never published: the start-up pass ends
/// the user's session, and a Will of an owner no listener admits is not
/// published. An admitted user's pending Will is published as usual.
#[test]
fn removed_owner_pending_will_never_fires_after_a_crash() {
    let users = [
        ("alice", "a-pw", 1),
        ("carol", "c-pw", 2),
        ("watch", "w-pw", 3),
    ];
    let mut broker = Broker::start_with(true, TAIL, &users);
    // The watcher's session keeps its QoS 1 subscription while offline.
    let (mut watch, ack) = open(
        broker.addr,
        &connect("w", false, None, Some(("watch", "w-pw"))),
    );
    assert_eq!(ack, ACCEPTED);
    subscribe_qos1(&mut watch, "will/#");
    watch.write_all(&[0xe0, 0]).unwrap();
    assert!(closed_within(&mut watch, Duration::from_secs(2)));
    let (_alice, ack) = open(
        broker.addr,
        &connect_will_qos1("a", "will/a", ("alice", "a-pw")),
    );
    assert_eq!(ack, ACCEPTED);
    let (_carol, ack) = open(
        broker.addr,
        &connect_will_qos1("c", "will/c", ("carol", "c-pw")),
    );
    assert_eq!(ack, ACCEPTED);
    // The crash: both Wills are left pending in the store.
    broker.write_users(&users[1..]);
    broker.kill_and_restart(TAIL);
    let pass = broker.wait_for("policy_startup_pass", 1);
    assert!(pass.contains("\"closed_sessions\":1"), "{pass}");
    let (mut watch, ack) = open(
        broker.addr,
        &connect("w", false, None, Some(("watch", "w-pw"))),
    );
    assert_eq!(ack, PRESENT);
    let topics = topics_received(&mut watch, Duration::from_secs(3));
    assert_eq!(
        topics,
        ["will/c"],
        "a removed user's pending Will fired, or an admitted user's did not"
    );
}

/// A reload from no `acl_file` (every write allowed) to a file that
/// refuses a topic refuses the next PUBLISH on it from a client that
/// stayed connected: whether writes are checked at all is read from each
/// policy the reload installs, never kept from the one it replaced. A
/// topic the file still allows is delivered as before.
#[test]
fn a_reload_to_restricting_rules_refuses_the_next_publish() {
    let users = [("sub", "s-pw", 1), ("pub", "p-pw", 2)];
    let broker = Broker::start(TAIL, &users);
    let (mut sub, ack) = open(
        broker.addr,
        &connect("s", true, None, Some(("sub", "s-pw"))),
    );
    assert_eq!(ack, ACCEPTED);
    subscribe(&mut sub, "t/#");
    let (mut publisher, ack) = open(
        broker.addr,
        &connect("p", true, None, Some(("pub", "p-pw"))),
    );
    assert_eq!(ack, ACCEPTED);
    publish_qos1(&mut publisher, "t/x", 1, b"open");
    assert!(
        receives(&mut sub, Duration::from_secs(2)),
        "a write under no rules"
    );
    let acl = broker.dir.join("acl");
    std::fs::write(
        &acl,
        "user sub\ntopic read t/#\nuser pub\ntopic write t/y\n",
    )
    .unwrap();
    broker.write_conf(0, &format!("{TAIL}acl_file {}\n", acl.display()));
    broker.hup_until("policy_reload_completed", 1);
    publish_qos1(&mut publisher, "t/x", 2, b"refused");
    assert!(
        !receives(&mut sub, Duration::from_secs(1)),
        "a PUBLISH the new rules refuse was delivered"
    );
    publish_qos1(&mut publisher, "t/y", 3, b"allowed");
    assert!(
        receives(&mut sub, Duration::from_secs(2)),
        "a PUBLISH the new rules allow"
    );
}

/// In log storage, `sub` may read `r/#` and `wanted` only, `pub` may write
/// everything.
fn narrowed_log_broker() -> (Broker, String) {
    let users = [("sub", "s-pw", 1), ("pub", "p-pw", 2)];
    let log = format!("{TAIL}mqttiumd_storage_mode log\n");
    let mut broker = Broker::start_with(true, &log, &users);
    let acl = broker.dir.join("acl");
    std::fs::write(
        &acl,
        "user sub\ntopic read r/#\ntopic read wanted\ntopic write mark\n\
         user pub\ntopic write #\n",
    )
    .unwrap();
    let tail = format!("{log}acl_file {}\n", acl.display());
    broker.restart(&tail);
    (broker, tail)
}

/// Publishes a retained message (QoS 1) on each of `topics`, a window at a
/// time.
fn retain_qos1(stream: &mut TcpStream, topics: &[String]) {
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    for window in topics.chunks(64) {
        let mut sent = Vec::new();
        for (topic, id) in window.iter().zip(1u16..) {
            let mut body = Vec::new();
            field(topic.as_bytes(), &mut body);
            body.extend_from_slice(&id.to_be_bytes());
            body.extend_from_slice(b"kept");
            sent.extend_from_slice(&packet(0x33, &body));
        }
        stream.write_all(&sent).unwrap();
        for _ in window {
            assert_eq!(read_packet(stream).expect("a PUBACK").0, 0x40);
        }
    }
}

/// SUBSCRIBEs whose filters match many retained messages the rules hide from
/// the client are acknowledged with nothing to replay. After a crash the
/// broker, which reads its log again before it knows the rules, still holds
/// the last subscription, and the message acknowledged after it.
#[test]
fn a_subscription_whose_replay_the_rules_empty_survives_a_crash_in_log_storage() {
    let (mut broker, tail) = narrowed_log_broker();
    let (mut publisher, ack) = open(
        broker.addr,
        &connect("p", true, None, Some(("pub", "p-pw"))),
    );
    assert_eq!(ack, ACCEPTED);
    let hidden: Vec<String> = (0..1000).map(|n| format!("h/{n}")).collect();
    retain_qos1(&mut publisher, &hidden);
    let (mut sub, ack) = open(
        broker.addr,
        &connect("s", false, None, Some(("sub", "s-pw"))),
    );
    assert_eq!(ack, ACCEPTED);
    // Each of these filters matches every hidden message, and each SUBSCRIBE
    // replays them again: 7,000 a time, for a store that holds 65,536
    // references. Only the last SUBSCRIBE names `wanted`.
    let all = ["#", "+/#", "+/+", "+/+/#", "h/#", "h/+", "h/+/#"];
    for rest in (0..10).rev() {
        let mut body = vec![0, 1];
        let wanted = (rest == 0).then_some("wanted");
        let filters: Vec<&str> = all.into_iter().chain(wanted).collect();
        for filter in &filters {
            field(filter.as_bytes(), &mut body);
            body.push(1);
        }
        sub.write_all(&packet(0x82, &body)).unwrap();
        let mut granted = vec![0, 1];
        granted.resize(2 + filters.len(), 1);
        assert_eq!(read_packet(&mut sub).expect("a SUBACK"), (0x90, granted));
    }
    sub.write_all(&[0xe0, 0]).unwrap();
    assert!(closed_within(&mut sub, Duration::from_secs(2)));
    publish_qos1(&mut publisher, "wanted", 1, b"acknowledged");
    drop(publisher);
    broker.kill_and_restart(&tail);
    let (mut sub, ack) = open(
        broker.addr,
        &connect("s", false, None, Some(("sub", "s-pw"))),
    );
    assert_eq!(ack, PRESENT);
    let received = topics_received(&mut sub, Duration::from_secs(3));
    assert_eq!(received, ["wanted"], "the message acknowledged is lost");
    let (mut publisher, _) = open(
        broker.addr,
        &connect("p", true, None, Some(("pub", "p-pw"))),
    );
    publish_qos1(&mut publisher, "wanted", 1, b"after");
    assert!(
        receives(&mut sub, Duration::from_secs(5)),
        "the subscription is lost"
    );
}

/// A client that acknowledged part of a replay the rules narrowed, then a
/// crash: it receives again what it did not acknowledge, and what had not
/// been sent yet, and neither what it acknowledged nor what the rules hide.
#[test]
fn a_replay_the_rules_narrowed_goes_on_after_a_crash_in_log_storage() {
    let (mut broker, tail) = narrowed_log_broker();
    let (mut publisher, _) = open(
        broker.addr,
        &connect("p", true, None, Some(("pub", "p-pw"))),
    );
    let topics: Vec<String> = (0..3)
        .map(|n| format!("a/hidden/{n}"))
        .chain((0..30).map(|n| format!("r/{n:02}")))
        .collect();
    retain_qos1(&mut publisher, &topics);
    let (mut sub, _) = open(
        broker.addr,
        &connect("s", false, None, Some(("sub", "s-pw"))),
    );
    subscribe_qos1(&mut sub, "#");
    sub.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
    let mut sent = Vec::new();
    while let Some((first, body)) = read_packet(&mut sub) {
        assert_eq!(first, 0x33);
        let length = usize::from(u16::from_be_bytes([body[0], body[1]]));
        let topic = String::from_utf8(body[2..2 + length].to_vec()).unwrap();
        sent.push((topic, [body[2 + length], body[3 + length]]));
    }
    assert!((8..30).contains(&sent.len()), "one window: {}", sent.len());
    let acknowledged = sent.split_off(sent.len() - 5);
    for (_, id) in &acknowledged {
        sub.write_all(&[0x40, 2, id[0], id[1]]).unwrap();
    }
    // The PUBACK of a PUBLISH that follows them: they are in the log.
    let mut body = Vec::new();
    field(b"mark", &mut body);
    body.extend_from_slice(&[0, 9, b'x']);
    sub.write_all(&packet(0x32, &body)).unwrap();
    sub.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    while read_packet(&mut sub).expect("a PUBACK").0 != 0x40 {}
    broker.kill_and_restart(&tail);
    let (mut sub, ack) = open(
        broker.addr,
        &connect("s", false, None, Some(("sub", "s-pw"))),
    );
    assert_eq!(ack, PRESENT);
    let mut received = topics_received(&mut sub, Duration::from_secs(2));
    received.sort();
    let expected: Vec<String> = topics
        .iter()
        .filter(|topic| topic.starts_with("r/"))
        .filter(|topic| acknowledged.iter().all(|(done, _)| done != *topic))
        .cloned()
        .collect();
    assert_eq!(received, expected);
}
