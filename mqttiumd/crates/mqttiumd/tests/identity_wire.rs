//! Who a connecting client is, on the wire: a user name that no password
//! file verified never stands for a user that one does, and the
//! credentials are decided before anything about the Client Identifier
//! that reads stored state; only the identifier's own rules precede them.
//!
//! Two listeners under `per_listener_settings true`: the first allows
//! anonymous access and has no password file, the second verifies names
//! against one. A name sent on the first cannot be verified: once any
//! listener verifies names, a CONNECT that carries a user name there is
//! refused as a credentials refusal; one without a name is anonymous.
//! Mosquitto 2.1.4 takes the claimed name as the user there (it takes over
//! the verified user's session and uses its rights); the difference is
//! stated: an identity is never accepted where it cannot be verified once
//! the broker verifies identities, and never silently downgraded.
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
    dir: PathBuf,
    /// The address of each listener, in the order of the configuration.
    sockets: Vec<SocketAddr>,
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

/// A `$7$` line as `mosquitto_passwd` writes it.
fn passwd_line(user: &str, password: &str, salt: u8) -> String {
    let salt: Vec<u8> = (0..64u8)
        .map(|i| i.wrapping_mul(7).wrapping_add(salt))
        .collect();
    let digest = pbkdf2_sha512(password.as_bytes(), &salt, 1_000);
    format!("{user}:$7$1000${}${}", base64(&salt), base64(&digest[..]))
}

/// The access file: anonymous clients read and write `public/#`; `alice`
/// reads and writes `secret/#`; every user its own `users/<name>/#`.
const ACL: &str = "topic readwrite public/#\n\
                   user alice\n\
                   topic readwrite secret/#\n\
                   pattern readwrite users/%u/#\n";

impl Broker {
    /// Starts a broker on `body` (`@PASSWD@` and `@ACL@` replaced), the
    /// volatile store and the journal added; `sockets` listeners.
    fn start(body: &str, users: &[(&str, &str, u8)], sockets: usize) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-identity-wire-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let mut broker = Broker {
            child: Command::new("true").spawn().unwrap(),
            dir,
            sockets: Vec::new(),
        };
        let _ = broker.child.wait();
        broker.write_users(users);
        std::fs::write(broker.dir.join("acl"), ACL).unwrap();
        set_private(&broker.dir.join("acl"));
        let conf = broker.dir.join("mosquitto.conf");
        std::fs::write(
            &conf,
            format!(
                "mqttiumd_storage_mode volatile\nlog_dest file {}\n{}",
                broker.journal_path().display(),
                body.replace("@PASSWD@", broker.passwd().to_str().unwrap())
                    .replace("@ACL@", broker.dir.join("acl").to_str().unwrap())
            ),
        )
        .unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
            .args(["-c", conf.to_str().unwrap()])
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn mqttiumd -c");
        let mut reader = BufReader::new(child.stdout.take().unwrap());
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        assert!(line.starts_with("mqttiumd ready "), "readiness: {line:?}");
        for _ in 0..sockets {
            line.clear();
            reader.read_line(&mut line).unwrap();
            let address = line
                .strip_prefix("mqttiumd listener ")
                .and_then(|rest| rest.split(": ").next())
                .and_then(|text| text.parse().ok())
                .unwrap_or_else(|| panic!("start-up report: {line:?}"));
            broker.sockets.push(address);
        }
        std::thread::spawn(move || {
            let mut sink = Vec::new();
            let _ = reader.read_to_end(&mut sink);
        });
        broker.child = child;
        broker
    }

    /// Writes the configuration again with `body`, as `start` wrote it.
    fn rewrite(&self, body: &str) {
        std::fs::write(
            self.dir.join("mosquitto.conf"),
            format!(
                "mqttiumd_storage_mode volatile\nlog_dest file {}\n{}",
                self.journal_path().display(),
                body.replace("@PASSWD@", self.passwd().to_str().unwrap())
                    .replace("@ACL@", self.dir.join("acl").to_str().unwrap())
            ),
        )
        .unwrap();
    }

    fn passwd(&self) -> PathBuf {
        self.dir.join("passwd")
    }

    fn journal_path(&self) -> PathBuf {
        self.dir.join("events.jsonl")
    }

    fn write_users(&self, users: &[(&str, &str, u8)]) {
        let lines: Vec<String> = users
            .iter()
            .map(|(user, password, salt)| passwd_line(user, password, *salt))
            .collect();
        std::fs::write(self.passwd(), lines.join("\n") + "\n").unwrap();
        set_private(&self.passwd());
    }

    fn journal(&self) -> String {
        journal::journal_file_text(self.journal_path())
    }

    /// Sends SIGHUP and waits for the `n`th `policy_reload_completed`.
    fn hup_until_reloaded(&self, n: usize) -> String {
        self.hup_until("policy_reload_completed", n)
    }

    /// Sends SIGHUP and waits for the `n`th record of `kind`.
    fn hup_until(&self, kind: &str, n: usize) -> String {
        let pid = nix::unistd::Pid::from_raw(i32::try_from(self.child.id()).unwrap());
        nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGHUP).unwrap();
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

const V5: u8 = 5;
const V311: u8 = 4;

/// A CONNECT of protocol level `version`: Clean Start/Session `clean`, a
/// User Name and a Password when given (each with its flag).
fn connect(
    version: u8,
    client: &str,
    clean: bool,
    user: Option<&str>,
    password: Option<&str>,
) -> Vec<u8> {
    let mut flags = if clean { 0x02 } else { 0 };
    if user.is_some() {
        flags |= 0x80;
    }
    if password.is_some() {
        flags |= 0x40;
    }
    let mut body = Vec::new();
    field(b"MQTT", &mut body);
    body.extend_from_slice(&[version, flags, 0, 60]);
    if version == V5 {
        body.push(0);
    }
    field(client.as_bytes(), &mut body);
    if let Some(name) = user {
        field(name.as_bytes(), &mut body);
    }
    if let Some(password) = password {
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

/// Subscribes to `filter` at QoS 1 (MQTT 3.1.1) and reads the SUBACK.
fn subscribe_qos1(stream: &mut TcpStream, filter: &str) {
    let mut body = vec![0, 1];
    field(filter.as_bytes(), &mut body);
    body.push(1);
    stream.write_all(&packet(0x82, &body)).unwrap();
    let (first, _) = read_packet(stream).expect("a SUBACK");
    assert_eq!(first, 0x90);
}

/// Publishes on `topic` at QoS 1 (MQTT 3.1.1) and reads the PUBACK.
fn publish_qos1(stream: &mut TcpStream, topic: &str, id: u16) {
    let mut body = Vec::new();
    field(topic.as_bytes(), &mut body);
    body.extend_from_slice(&id.to_be_bytes());
    body.extend_from_slice(b"x");
    stream.write_all(&packet(0x32, &body)).unwrap();
    let (first, _) = read_packet(stream).expect("a PUBACK");
    assert_eq!(first, 0x40);
}

/// The topics of the PUBLISH packets `stream` receives until `limit` of
/// silence, each QoS 1 one acknowledged.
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

/// The first listener anonymous without a password file, the second with
/// the password file; one access file for both.
const MIXED: &str = "per_listener_settings true\n\
                     listener 0 127.0.0.1\n\
                     allow_anonymous true\n\
                     acl_file @ACL@\n\
                     listener 0 ::1\n\
                     allow_anonymous false\n\
                     password_file @PASSWD@\n\
                     acl_file @ACL@\n";

const USERS: [(&str, &str, u8); 2] = [("alice", "a-pw", 1), ("watch", "w-pw", 2)];

/// A client that sends `alice` without a password on the listener that
/// verifies nothing is not `alice`: it neither resumes her stored session
/// (nor reads what is queued there) nor takes over her live one; she
/// resumes it herself, her queued message intact.
#[test]
fn a_claimed_name_does_not_take_a_verified_session() {
    let broker = Broker::start(MIXED, &USERS, 2);
    let (open_l, verified_l) = (broker.sockets[0], broker.sockets[1]);
    let (mut alice, ack) = open(
        verified_l,
        &connect(V311, "s1", false, Some("alice"), Some("a-pw")),
    );
    assert_eq!(ack, ACCEPTED);
    subscribe_qos1(&mut alice, "secret/#");
    alice.write_all(&[0xe0, 0]).unwrap();
    assert!(closed_within(&mut alice, Duration::from_secs(2)));
    let (mut publisher, _) = open(
        verified_l,
        &connect(V311, "p", true, Some("alice"), Some("a-pw")),
    );
    publish_qos1(&mut publisher, "secret/a", 1);
    drop(publisher);
    // Her stored session: the claim is refused, nothing read from it.
    let (mut claimed, ack) = open(open_l, &connect(V311, "s1", false, Some("alice"), None));
    assert_ne!(ack, PRESENT, "the claimed name resumed alice's session");
    assert_eq!(ack, NOT_AUTHORIZED);
    assert!(
        topics_received(&mut claimed, Duration::from_millis(300)).is_empty(),
        "the claimed name read alice's queued message"
    );
    let (mut alice, ack) = open(
        verified_l,
        &connect(V311, "s1", false, Some("alice"), Some("a-pw")),
    );
    assert_eq!(ack, PRESENT);
    assert_eq!(
        topics_received(&mut alice, Duration::from_millis(500)),
        ["secret/a"]
    );
    // Her live session: the claim is refused, she stays connected.
    for version in [V311, V5] {
        let (_, ack) = open(open_l, &connect(version, "s1", true, Some("alice"), None));
        assert_eq!(ack[..2], [0, if version == V5 { 0x87 } else { 5 }]);
        assert!(
            alive(&mut alice),
            "the claimed name took alice's session over"
        );
    }
}

/// A client that sends a user name on the listener that verifies nothing
/// is refused as a credentials refusal (MQTT 5 0x87, 3.1.1 return code 5),
/// with or without a password, whether the password file has a line for
/// the name or not: an identity is never accepted where it cannot be
/// verified, and never silently downgraded to anonymous. A client that
/// sends no name is anonymous there, with the anonymous rights only:
/// neither `alice`'s section nor her `%u` pattern applies to it, in
/// reading or in writing.
#[test]
fn a_name_sent_where_none_is_verified_is_refused() {
    let broker = Broker::start(MIXED, &USERS, 2);
    let (open_l, verified_l) = (broker.sockets[0], broker.sockets[1]);
    for version in [V311, V5] {
        let refusal = if version == V5 { 0x87 } else { 5 };
        for (user, password) in [
            (Some("alice"), None),
            (Some("alice"), Some("a-pw")),
            (Some("zed"), Some("x")),
        ] {
            let (code, assigned) = connack(open_l, &connect(version, "", true, user, password));
            assert_eq!(
                (code, assigned),
                (refusal, false),
                "v{version} {user:?} {password:?}"
            );
        }
    }
    let (mut alice, ack) = open(
        verified_l,
        &connect(V311, "a", true, Some("alice"), Some("a-pw")),
    );
    assert_eq!(ack, ACCEPTED);
    subscribe_qos1(&mut alice, "secret/#");
    subscribe_qos1(&mut alice, "users/alice/#");
    let (mut unnamed, ack) = open(open_l, &connect(V311, "c", true, None, None));
    assert_eq!(ack, ACCEPTED);
    // What it may not write does not reach alice.
    publish_qos1(&mut unnamed, "secret/from-claim", 1);
    publish_qos1(&mut unnamed, "users/alice/from-claim", 2);
    assert!(
        topics_received(&mut alice, Duration::from_millis(500)).is_empty(),
        "the anonymous client wrote with alice's rights"
    );
    // What it may not read does not reach it; the anonymous section does.
    for filter in ["secret/#", "users/alice/#", "public/#"] {
        subscribe_qos1(&mut unnamed, filter);
    }
    let (mut verified, _) = open(
        verified_l,
        &connect(V311, "p", true, Some("alice"), Some("a-pw")),
    );
    publish_qos1(&mut verified, "secret/b", 1);
    publish_qos1(&mut verified, "users/alice/b", 2);
    let (mut anonymous, _) = open(open_l, &connect(V311, "n", true, None, None));
    publish_qos1(&mut anonymous, "public/b", 1);
    let received = topics_received(&mut unnamed, Duration::from_millis(500));
    assert_eq!(
        received,
        ["public/b"],
        "the anonymous client read with alice's rights"
    );
}

/// `alice` removed from the password file: her stored session is erased
/// at SIGHUP although the other listener still allows anonymous access
/// (a name it does not verify admits nobody). Added again, she finds no
/// session.
#[test]
fn a_removed_user_is_erased_beside_an_anonymous_listener() {
    let broker = Broker::start(MIXED, &USERS, 2);
    let verified_l = broker.sockets[1];
    let (mut alice, ack) = open(
        verified_l,
        &connect(V311, "s1", false, Some("alice"), Some("a-pw")),
    );
    assert_eq!(ack, ACCEPTED);
    subscribe_qos1(&mut alice, "secret/#");
    alice.write_all(&[0xe0, 0]).unwrap();
    assert!(closed_within(&mut alice, Duration::from_secs(2)));
    broker.write_users(&USERS[1..]);
    let done = broker.hup_until_reloaded(1);
    assert!(done.contains("\"closed_sessions\":1"), "{done}");
    broker.write_users(&USERS);
    broker.hup_until_reloaded(2);
    let (_, ack) = open(
        verified_l,
        &connect(V311, "s1", false, Some("alice"), Some("a-pw")),
    );
    assert_eq!(ack, ACCEPTED, "the removed user's session was kept");
}

/// The start-up report names the listener where a CONNECT that carries a
/// user name is refused, and why.
#[test]
fn the_report_names_a_listener_where_names_are_refused() {
    let broker = Broker::start(MIXED, &USERS, 2);
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let journal = broker.journal();
        let warnings: Vec<&str> = journal
            .lines()
            .filter(|l| l.contains("\"kind\":\"startup_warning\""))
            .collect();
        if !warnings.is_empty() {
            let anonymous: Vec<&&str> = warnings
                .iter()
                .filter(|w| w.contains("a CONNECT that carries a user name is refused"))
                .collect();
            assert_eq!(anonymous.len(), 1, "{warnings:?}");
            assert!(
                !warnings.iter().any(|w| w.contains("any client can claim")),
                "{warnings:?}"
            );
            return;
        }
        assert!(
            Instant::now() < deadline,
            "no start-up warning in:\n{journal}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The CONNACK of a CONNECT of `version` sent to `addr`: its reason code
/// (MQTT 5) or return code (3.1.1), and whether an MQTT 5 one carries an
/// Assigned Client Identifier.
fn connack(addr: SocketAddr, packet: &[u8]) -> (u8, bool) {
    let (_, body) = open(addr, packet);
    let assigned = body.windows(5).any(|w| w == b"auto-");
    (body[1], assigned)
}

/// An empty Client Identifier's own rules, which read only the CONNECT and
/// its listener's settings, are judged before the credentials (MQTT 3.1.1
/// MQTT-3.1.3-8; Mosquitto's order): where empty identifiers are refused,
/// and on MQTT 3.1.1 with CleanSession 0, a client gets 0x85 / return code
/// 2 whatever its credentials. What reads stored state is decided after
/// them: where empty identifiers are assigned, a client that is not
/// admitted gets the credential refusal (MQTT 5 0x87, 3.1.1 return code 5)
/// and no identifier.
#[test]
fn an_empty_client_identifier_is_judged_before_the_credentials_and_assigned_after() {
    let broker = Broker::start(
        "per_listener_settings true\n\
         listener 0 127.0.0.1\n\
         allow_anonymous false\n\
         password_file @PASSWD@\n\
         allow_zero_length_clientid false\n\
         listener 0 127.0.0.1\n\
         allow_anonymous false\n\
         password_file @PASSWD@\n",
        &USERS,
        2,
    );
    let (strict, assigning) = (broker.sockets[0], broker.sockets[1]);
    for version in [V5, V311] {
        let refusal = if version == V5 { 0x87 } else { 5 };
        let bad_id = if version == V5 { 0x85 } else { 2 };
        for addr in [strict, assigning] {
            for clean in [true, false] {
                let want = if addr == strict || (version == V311 && !clean) {
                    bad_id
                } else {
                    refusal
                };
                // No credentials, a wrong password, a user without one.
                for (user, password) in [
                    (None, None),
                    (Some("alice"), Some("wrong")),
                    (Some("nobody"), Some("a-pw")),
                    (Some("alice"), None),
                ] {
                    let (code, assigned) =
                        connack(addr, &connect(version, "", clean, user, password));
                    assert_eq!(
                        (code, assigned),
                        (want, false),
                        "v{version} {addr} clean {clean} {user:?} {password:?}"
                    );
                }
            }
        }
        // Admitted: refused where empty identifiers are, assigned where
        // they are served.
        let (code, _) = connack(
            strict,
            &connect(version, "", true, Some("alice"), Some("a-pw")),
        );
        assert_eq!(code, bad_id, "v{version}");
        let (code, assigned) = connack(
            assigning,
            &connect(version, "", true, Some("alice"), Some("a-pw")),
        );
        assert_eq!((code, assigned), (0, version == V5), "v{version}");
    }
}

/// A session that a client stored under a claimed name while no listener
/// verified names is not inherited by the user of that name once a reload
/// adds a password file that verifies it: every session of a named owner
/// stored before is erased at that SIGHUP (they were all unverified
/// claims), and the anonymous sessions stay.
#[test]
fn a_claimed_session_is_not_inherited_when_names_become_verified() {
    let claimed = "listener 0 127.0.0.1\nallow_anonymous true\n";
    let broker = Broker::start(claimed, &USERS, 1);
    let addr = broker.sockets[0];
    for (client, user) in [("s1", Some("alice")), ("n1", None)] {
        let (mut stream, ack) = open(addr, &connect(V311, client, false, user, None));
        assert_eq!(ack, ACCEPTED);
        subscribe_qos1(&mut stream, "t/#");
        stream.write_all(&[0xe0, 0]).unwrap();
        assert!(closed_within(&mut stream, Duration::from_secs(2)));
    }
    broker.rewrite(&format!("{claimed}password_file @PASSWD@\n"));
    broker.hup_until_reloaded(1);
    let (_, ack) = open(
        addr,
        &connect(V311, "s1", false, Some("alice"), Some("a-pw")),
    );
    assert_eq!(
        ack, ACCEPTED,
        "the verified user inherited a session stored under a claimed name"
    );
    let (_, ack) = open(addr, &connect(V311, "n1", false, None, None));
    assert_eq!(ack, PRESENT, "an anonymous session was erased");
}

/// A reload that adds the first password file closes the live connections
/// of the other listeners that sent a name (they were claims, which no
/// longer stand for anybody); a later CONNECT with a name there is refused
/// as a credentials refusal, and one without a name is anonymous as
/// before.
#[test]
fn names_become_refused_where_unverified_when_a_reload_verifies_names() {
    let before = "per_listener_settings true\n\
                  listener 0 127.0.0.1\n\
                  allow_anonymous true\n\
                  listener 0 ::1\n\
                  allow_anonymous true\n";
    let broker = Broker::start(before, &USERS, 2);
    let open_l = broker.sockets[0];
    let (mut named, ack) = open(open_l, &connect(V311, "b", true, Some("bob"), None));
    assert_eq!(ack, ACCEPTED, "a claimed name while no listener verifies");
    let (mut unnamed, ack) = open(open_l, &connect(V311, "n", true, None, None));
    assert_eq!(ack, ACCEPTED);
    broker.rewrite(
        "per_listener_settings true\n\
         listener 0 127.0.0.1\n\
         allow_anonymous true\n\
         listener 0 ::1\n\
         allow_anonymous false\n\
         password_file @PASSWD@\n",
    );
    broker.hup_until_reloaded(1);
    assert!(
        closed_within(&mut named, Duration::from_secs(2)),
        "the claimed name stayed connected"
    );
    assert!(alive(&mut unnamed), "the anonymous client was closed");
    for version in [V311, V5] {
        let refusal = if version == V5 { 0x87 } else { 5 };
        let (code, _) = connack(open_l, &connect(version, "b2", true, Some("bob"), None));
        assert_eq!(code, refusal, "v{version}");
    }
    let (_, ack) = open(open_l, &connect(V311, "n2", true, None, None));
    assert_eq!(ack, ACCEPTED);
}

/// A listener with passwords beside one for everybody: a file read again
/// with the two blocks in the other order, or with another block above
/// them, moves the rules of neither. A file without the block of a
/// listener that runs is refused whole: nobody enters by the rules of
/// another listener, and a user removed in the same edit stays until the
/// file is corrected.
#[test]
fn a_reload_never_gives_a_listener_the_rules_of_another() {
    let closed = "listener 0 127.0.0.1\nallow_anonymous false\npassword_file @PASSWD@\n";
    let open_to_all = "listener 0 ::1\nallow_anonymous true\n";
    let own = "per_listener_settings true\n";
    let broker = Broker::start(&format!("{own}{closed}{open_to_all}"), &USERS, 2);
    let (closed_l, open_l) = (broker.sockets[0], broker.sockets[1]);
    let alice = || {
        open(
            closed_l,
            &connect(V311, "a", true, Some("alice"), Some("a-pw")),
        )
    };
    let (mut unnamed, ack) = open(open_l, &connect(V311, "n", true, None, None));
    assert_eq!(ack, ACCEPTED);
    let (mut named, ack) = alice();
    assert_eq!(ack, ACCEPTED);
    let as_started = |file: &str| {
        for version in [V311, V5] {
            let refusal = if version == V5 { 0x87 } else { 5 };
            let stranger = connect(version, "stranger", true, None, None);
            assert_eq!(connack(closed_l, &stranger).0, refusal, "{file}");
            assert_eq!(connack(open_l, &stranger).0, 0, "{file}");
        }
    };
    as_started("the start");
    for (n, (file, body)) in [
        ("other order", format!("{own}{open_to_all}{closed}")),
        (
            "one added above",
            format!("{own}listener 1 127.0.0.1\nallow_anonymous true\n{closed}{open_to_all}"),
        ),
    ]
    .into_iter()
    .enumerate()
    {
        broker.rewrite(&body);
        let done = broker.hup_until_reloaded(n + 1);
        assert!(done.contains("\"closed_connections\":0"), "{file}: {done}");
        as_started(file);
        assert!(alive(&mut unnamed) && alive(&mut named), "{file}");
    }
    broker.write_users(&USERS[1..]);
    for (n, (file, body)) in [
        ("closed one removed", format!("{own}{open_to_all}")),
        ("open one removed", format!("{own}{closed}")),
        (
            "port changed",
            format!("{own}{}{open_to_all}", closed.replace(" 0 ", " 1 ")),
        ),
    ]
    .into_iter()
    .enumerate()
    {
        broker.rewrite(&body);
        let failed = broker.hup_until("policy_reload_failed", n + 1);
        assert!(failed.contains("listener port 0"), "{file}: {failed}");
        assert!(failed.contains("a removed user included"), "{failed}");
        as_started(file);
        assert!(alive(&mut unnamed) && alive(&mut named), "{file}");
        named = alice().0;
    }
    // Corrected, the file takes effect: `alice` is removed.
    broker.rewrite(&format!("{own}{open_to_all}{closed}"));
    broker.hup_until_reloaded(3);
    assert!(closed_within(&mut named, Duration::from_secs(2)));
    as_started("corrected");
}

/// A listener that asks for passwords, its block rewritten to ask for
/// client certificates: the listener that runs asks for none, so the file
/// is refused at a reload and nobody enters without a password.
#[test]
fn a_reload_does_not_open_a_listener_rewritten_for_certificates() {
    let block = "listener 0 127.0.0.1\nallow_anonymous false\n";
    let broker = Broker::start(&format!("{block}password_file @PASSWD@\n"), &USERS, 1);
    let addr = broker.sockets[0];
    broker.rewrite(&format!(
        "{block}certfile s.crt\nkeyfile s.key\ncafile ca.crt\nrequire_certificate true\nmqttiumd_identities ids.json\n"
    ));
    let failed = broker.hup_until("policy_reload_failed", 1);
    assert!(failed.contains("`require_certificate`"), "{failed}");
    for version in [V311, V5] {
        let refusal = if version == V5 { 0x87 } else { 5 };
        let stranger = connect(version, "stranger", true, None, None);
        assert_eq!(connack(addr, &stranger).0, refusal, "v{version}");
        let alice = connect(version, "a", true, Some("alice"), Some("a-pw"));
        assert_eq!(connack(addr, &alice).0, 0, "v{version}");
    }
}
