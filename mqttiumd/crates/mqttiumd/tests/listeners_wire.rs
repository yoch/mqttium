//! Several listeners from a `mosquitto.conf`: what each binds, TLS without
//! client certificate (TLS 1.2 and 1.3), one handshake bound per listener,
//! anonymous access scoped per listener, the start-up as a user, and the
//! empty ClientID. Certificates are made by `openssl` in the test's own
//! directory.
#[path = "support/journal.rs"]
mod journal;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

static NEXT: AtomicU64 = AtomicU64::new(0);

/// How long a TLS client waits for the broker: a watchdog only.
const PATIENCE: Duration = Duration::from_secs(10);

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-listeners-{name}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("temp dir");
    dir
}

/// A broker started from a configuration; stopped and reaped on drop.
struct Broker {
    child: Child,
    dir: PathBuf,
    /// The address of each listening socket, in the order of the report.
    sockets: Vec<SocketAddr>,
}

impl Broker {
    /// Starts `body` (the journal and volatile storage added) and reads the
    /// readiness line and the `sockets` start-up report lines.
    fn start(name: &str, body: &str, sockets: usize) -> Self {
        let dir = temp_dir(name);
        Self::start_in(dir, body, sockets)
    }

    fn start_in(dir: PathBuf, body: &str, sockets: usize) -> Self {
        Self::start_with(dir, body, sockets, &[])
    }

    /// `start_in` with more options on the command line.
    fn start_with(dir: PathBuf, body: &str, sockets: usize, options: &[&str]) -> Self {
        let conf = dir.join("mosquitto.conf");
        std::fs::write(
            &conf,
            format!(
                "persistence false\nmqttiumd_events {}\n{body}",
                dir.join("events.jsonl").display()
            ),
        )
        .unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
            .args(["-c", conf.to_str().unwrap()])
            .args(options)
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn mqttiumd");
        let mut reader = BufReader::new(child.stdout.take().unwrap());
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        assert!(line.starts_with("mqttiumd ready "), "readiness: {line:?}");
        let mut addresses = Vec::new();
        for _ in 0..sockets {
            line.clear();
            reader.read_line(&mut line).unwrap();
            let address = line
                .strip_prefix("mqttiumd listener ")
                .and_then(|rest| rest.split(": ").next())
                .and_then(|text| text.parse().ok())
                .unwrap_or_else(|| panic!("start-up report: {line:?}"));
            addresses.push(address);
        }
        // The rest of the output is not read: keep the pipe drained.
        std::thread::spawn(move || {
            let mut sink = Vec::new();
            let _ = reader.read_to_end(&mut sink);
        });
        Self {
            child,
            dir,
            sockets: addresses,
        }
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// A CONNECT: `version` 4 or 5, Clean Start/Session `clean`, and for
/// MQTT 5 an optional Maximum Packet Size.
fn connect_packet(version: u8, client_id: &str, clean: bool, max_packet: Option<u32>) -> Vec<u8> {
    let mut body = vec![
        0,
        4,
        b'M',
        b'Q',
        b'T',
        b'T',
        version,
        if clean { 2 } else { 0 },
        0,
        30,
    ];
    if version == 5 {
        match max_packet {
            Some(max) => {
                body.push(5);
                body.push(0x27);
                body.extend_from_slice(&max.to_be_bytes());
            }
            None => body.push(0),
        }
    }
    body.extend_from_slice(&(client_id.len() as u16).to_be_bytes());
    body.extend_from_slice(client_id.as_bytes());
    let mut packet = vec![0x10, body.len() as u8];
    packet.extend_from_slice(&body);
    packet
}

/// The CONNACK read from `stream`: its reason (or return code), and the
/// Assigned Client Identifier when MQTT 5 carries one. None when the
/// connection closed first.
fn connack(stream: &mut impl Read) -> Option<(u8, Option<String>)> {
    let mut head = [0u8; 2];
    stream.read_exact(&mut head).ok()?;
    assert_eq!(head[0], 0x20, "not a CONNACK: {head:02x?}");
    let mut length = usize::from(head[1] & 0x7f);
    if head[1] & 0x80 != 0 {
        let mut next = [0u8; 1];
        stream.read_exact(&mut next).ok()?;
        length += usize::from(next[0]) << 7;
    }
    let mut body = vec![0u8; length];
    stream.read_exact(&mut body).ok()?;
    let mut assigned = None;
    if body.len() > 2 {
        let props = &body[3..];
        let mut at = 0;
        while at < props.len() {
            let id = props[at];
            at += 1;
            match id {
                0x12 => {
                    let n = usize::from(u16::from_be_bytes([props[at], props[at + 1]]));
                    assigned = Some(String::from_utf8(props[at + 2..at + 2 + n].to_vec()).unwrap());
                    at += 2 + n;
                }
                0x11 | 0x27 => at += 4,
                0x13 | 0x21 | 0x22 => at += 2,
                _ => at += 1,
            }
        }
    }
    Some((body[1], assigned))
}

fn plain_connack(address: SocketAddr, packet: &[u8]) -> Option<(u8, Option<String>)> {
    let mut stream = TcpStream::connect_timeout(&address, Duration::from_secs(5)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream.write_all(packet).unwrap();
    connack(&mut stream)
}

/// A CA and a server certificate for 127.0.0.1 and ::1, EC P-256.
fn certificates(dir: &Path) {
    let run = |args: &[&str]| {
        let status = Command::new("openssl")
            .args(args)
            .current_dir(dir)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .expect("openssl");
        assert!(status.success(), "openssl {args:?}");
    };
    run(&[
        "req",
        "-x509",
        "-newkey",
        "ec",
        "-pkeyopt",
        "ec_paramgen_curve:P-256",
        "-nodes",
        "-days",
        "2",
        "-subj",
        "/CN=test CA",
        "-keyout",
        "ca.key",
        "-out",
        "ca.crt",
    ]);
    run(&[
        "req",
        "-newkey",
        "ec",
        "-pkeyopt",
        "ec_paramgen_curve:P-256",
        "-nodes",
        "-subj",
        "/CN=127.0.0.1",
        "-keyout",
        "server.key",
        "-out",
        "server.csr",
    ]);
    std::fs::write(
        dir.join("server.ext"),
        "subjectAltName=IP:127.0.0.1,IP:::1\nbasicConstraints=CA:FALSE\nkeyUsage=digitalSignature\nextendedKeyUsage=serverAuth\n",
    )
    .unwrap();
    run(&[
        "x509",
        "-req",
        "-in",
        "server.csr",
        "-CA",
        "ca.crt",
        "-CAkey",
        "ca.key",
        "-CAcreateserial",
        "-days",
        "2",
        "-extfile",
        "server.ext",
        "-out",
        "server.crt",
    ]);
}

/// A TLS client trusting `ca`, offering only `versions`, sharing one
/// resumption store across its connections.
fn tls_client(
    ca: &Path,
    versions: &[&'static rustls::SupportedProtocolVersion],
    only: Option<rustls::CipherSuite>,
) -> Arc<rustls::ClientConfig> {
    let mut roots = rustls::RootCertStore::empty();
    let pem = std::fs::read(ca).unwrap();
    for cert in rustls_pemfile::certs(&mut pem.as_slice()) {
        roots.add(cert.unwrap()).unwrap();
    }
    let mut provider = rustls::crypto::ring::default_provider();
    if let Some(only) = only {
        provider.cipher_suites.retain(|suite| suite.suite() == only);
    }
    let provider = Arc::new(provider);
    Arc::new(
        rustls::ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(versions)
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth(),
    )
}

/// One TLS session to `address`: the CONNACK of an MQTT 5 CONNECT, the
/// negotiated version and suite, and whether the handshake resumed.
fn tls_connack(
    config: &Arc<rustls::ClientConfig>,
    address: SocketAddr,
    client_id: &str,
) -> Result<
    (
        u8,
        rustls::ProtocolVersion,
        rustls::CipherSuite,
        rustls::HandshakeKind,
    ),
    String,
> {
    let name = rustls::pki_types::ServerName::IpAddress(address.ip().into());
    let mut conn = rustls::ClientConnection::new(config.clone(), name).unwrap();
    let mut sock = TcpStream::connect_timeout(&address, Duration::from_secs(5)).unwrap();
    sock.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    while conn.is_handshaking() {
        conn.complete_io(&mut sock).map_err(|e| e.to_string())?;
    }
    let version = conn.protocol_version().unwrap();
    let suite = conn.negotiated_cipher_suite().unwrap().suite();
    let kind = conn.handshake_kind().unwrap();
    let mut tls = rustls::Stream::new(&mut conn, &mut sock);
    tls.write_all(&connect_packet(5, client_id, true, None))
        .unwrap();
    let (reason, _) = connack(&mut tls).ok_or("closed before CONNACK")?;
    Ok((reason, version, suite, kind))
}

/// A bare `listener` binds every interface, IPv4 and IPv6, as Mosquitto
/// does: the broker answers on 127.0.0.1 and on ::1, on one port.
#[test]
fn bare_listener_binds_v4_and_v6() {
    let broker = Broker::start("bare", "listener 0\nallow_anonymous true\n", 2);
    let [v4, v6] = broker.sockets[..] else {
        panic!("two sockets expected: {:?}", broker.sockets);
    };
    assert!(v4.ip().is_unspecified() && v4.is_ipv4(), "{v4}");
    assert!(v6.ip().is_unspecified() && v6.is_ipv6(), "{v6}");
    assert_eq!(v4.port(), v6.port());
    for host in ["127.0.0.1", "::1"] {
        let address = SocketAddr::new(host.parse().unwrap(), v4.port());
        assert_eq!(
            plain_connack(
                address,
                &connect_packet(5, &format!("bare-{}", host.len()), true, None)
            ),
            Some((0, None)),
            "{address}"
        );
    }
}

/// Clients that arrive at the same instant wait to be accepted in a queue
/// of the kernel, which drops those that find it full and makes them try
/// again a second later or more. Every listening socket, IPv4 or IPv6, TLS
/// or not, has the longest queue the kernel allows. `ss` (iproute2) reads
/// it from the socket.
#[cfg(target_os = "linux")]
#[test]
fn every_listener_has_the_longest_accept_queue_the_kernel_allows() {
    let dir = temp_dir("queue");
    certificates(&dir);
    let broker = Broker::start_in(
        dir.clone(),
        &format!(
            "listener 0\nallow_anonymous true\nlistener 0 127.0.0.1\ncertfile {0}/server.crt\nkeyfile {0}/server.key\n",
            dir.display()
        ),
        3,
    );
    let allowed = std::fs::read_to_string("/proc/sys/net/core/somaxconn").unwrap();
    for socket in &broker.sockets {
        let family = if socket.is_ipv4() { "-4" } else { "-6" };
        let shown = Command::new("ss")
            .args([family, "-ltnH", &format!("sport = :{}", socket.port())])
            .output()
            .expect("ss (iproute2)");
        let shown = String::from_utf8(shown.stdout).unwrap();
        // The state, the connections waiting, and the most that may wait.
        assert_eq!(
            shown.split_whitespace().nth(2),
            Some(allowed.trim()),
            "{socket}: {shown:?}"
        );
    }
}

/// `listener PORT localhost` binds every address of `localhost`.
#[test]
fn a_listener_on_a_host_name_binds_its_addresses() {
    let broker = Broker::start("host", "listener 0 localhost\nallow_anonymous true\n", 2);
    let ips: Vec<String> = broker.sockets.iter().map(|a| a.ip().to_string()).collect();
    assert_eq!(ips, ["127.0.0.1", "::1"]);
    assert_eq!(broker.sockets[0].port(), broker.sockets[1].port());
}

/// Two listeners with opposite `allow_anonymous` under
/// `per_listener_settings true`: each keeps its own; nothing bleeds.
#[test]
fn per_listener_anonymous_scoped() {
    let broker = Broker::start(
        "scoped",
        "per_listener_settings true\nlistener 0 127.0.0.1\nallow_anonymous true\nlistener 0 127.0.0.1\nallow_anonymous false\n",
        2,
    );
    let (open, closed) = (broker.sockets[0], broker.sockets[1]);
    for (version, refusal) in [(5, 0x87), (4, 5)] {
        assert_eq!(
            plain_connack(open, &connect_packet(version, "open", true, None)),
            Some((0, None))
        );
        assert_eq!(
            plain_connack(closed, &connect_packet(version, "closed", true, None)),
            Some((refusal, None))
        );
    }
}

/// A listener with neither password file nor anonymous access starts and
/// refuses everybody, as Mosquitto does.
#[test]
fn a_listener_without_anonymous_access_starts_and_refuses_everybody() {
    let broker = Broker::start("closed", "listener 0 127.0.0.1\n", 1);
    assert_eq!(
        plain_connack(broker.sockets[0], &connect_packet(5, "anyone", true, None)),
        Some((0x87, None))
    );
}

/// The journal records of `kind` in `dir`'s journal.
fn journal_count(dir: &Path, kind: &str) -> usize {
    let needle = format!("\"kind\":\"{kind}\"");
    journal::journal_file_text(dir.join("events.jsonl"))
        .lines()
        .filter(|line| line.contains(&needle))
        .count()
}

/// Whether `stream` is still open: no byte and no end of input to read.
fn still_open(stream: &TcpStream) -> bool {
    stream.set_nonblocking(true).unwrap();
    let open = matches!(
        stream.peek(&mut [0u8; 1]),
        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock
    );
    stream.set_nonblocking(false).unwrap();
    open
}

/// 64 handshakes stalled on the TLS listener do not hold the plain one:
/// the handshake bound is per listener. The 64 transports are accepted
/// (their `connection_opened` records) before the plain CONNECT is sent:
/// the TLS listener's budget of handshakes is spent. Their deadline is
/// twenty seconds, and every one of them is still open when the plain
/// CONNACK has arrived: the CONNACK did not wait for a handshake to end.
/// The 30 s read bound is a watchdog only.
#[test]
fn stalled_tls_handshakes_do_not_block_other_listener() {
    let dir = temp_dir("stalled");
    certificates(&dir);
    let broker = Broker::start_in(
        dir.clone(),
        &format!(
            "mqttiumd_tls_handshake_timeout 20\nmqttiumd_connect_timeout 30\nlistener 0 127.0.0.1\nmax_connections 256\nallow_anonymous true\nlistener 0 127.0.0.1\nmax_connections 256\ncertfile {0}/server.crt\nkeyfile {0}/server.key\n",
            dir.display()
        ),
        2,
    );
    let (plain, tls) = (broker.sockets[0], broker.sockets[1]);
    let stalled: Vec<TcpStream> = (0..64)
        .map(|_| TcpStream::connect_timeout(&tls, Duration::from_secs(5)).unwrap())
        .collect();
    let watchdog = Instant::now() + Duration::from_secs(30);
    while journal_count(&dir, "connection_opened") < stalled.len() {
        assert!(
            Instant::now() < watchdog,
            "{} of the stalled handshakes accepted",
            journal_count(&dir, "connection_opened")
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    let mut stream = TcpStream::connect_timeout(&plain, Duration::from_secs(30)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    stream
        .write_all(&connect_packet(5, "beside-stalled", true, None))
        .unwrap();
    assert_eq!(connack(&mut stream), Some((0, None)));
    let open = stalled.iter().filter(|held| still_open(held)).count();
    assert_eq!(
        (open, journal_count(&dir, "connection_closed")),
        (stalled.len(), 0),
        "a stalled handshake ended before the plain CONNACK"
    );
    drop(stalled);
}

/// TLS without client certificate serves TLS 1.2 and 1.3 (the floor of
/// `tls_version`, 1.2 when unset), with ECDHE AEAD suites only and no
/// resumption; `tls_version tlsv1.3` refuses TLS 1.2; a listener that
/// requires client certificates refuses TLS 1.2.
#[test]
fn tls12_on_server_only_listener() {
    let dir = temp_dir("tls12");
    certificates(&dir);
    let d = dir.display();
    let broker = Broker::start_in(
        dir.clone(),
        &format!(
            "allow_anonymous true\nlistener 0 127.0.0.1\ncertfile {d}/server.crt\nkeyfile {d}/server.key\ncafile {d}/ca.crt\nlistener 0 127.0.0.1\ncertfile {d}/server.crt\nkeyfile {d}/server.key\ntls_version tlsv1.3\n"
        ),
        2,
    );
    let (floor12, floor13) = (broker.sockets[0], broker.sockets[1]);
    let ca = dir.join("ca.crt");
    // Each ECDHE AEAD suite of TLS 1.2 (their records differ in size).
    for suite in [
        rustls::CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256,
        rustls::CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384,
        rustls::CipherSuite::TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256,
    ] {
        let client = tls_client(&ca, &[&rustls::version::TLS12], Some(suite));
        let (reason, version, negotiated, _) =
            tls_connack(&client, floor12, &format!("suite-{}", u16::from(suite))).unwrap();
        assert_eq!(
            (reason, version, negotiated),
            (0, rustls::ProtocolVersion::TLSv1_2, suite)
        );
    }
    let tls12 = tls_client(&ca, &[&rustls::version::TLS12], None);
    let tls13 = tls_client(&ca, &[&rustls::version::TLS13], None);
    for round in 0..2 {
        let (reason, version, suite, kind) =
            tls_connack(&tls12, floor12, &format!("t12-{round}")).unwrap();
        assert_eq!((reason, version), (0, rustls::ProtocolVersion::TLSv1_2));
        assert!(
            matches!(
                suite,
                rustls::CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384
                    | rustls::CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256
                    | rustls::CipherSuite::TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256
            ),
            "{suite:?}"
        );
        // The second connection offers the first session: not resumed.
        assert_eq!(kind, rustls::HandshakeKind::Full, "round {round}");
    }
    let (reason, version, _, _) = tls_connack(&tls13, floor12, "t13").unwrap();
    assert_eq!((reason, version), (0, rustls::ProtocolVersion::TLSv1_3));
    assert!(tls_connack(&tls12, floor13, "t12-refused").is_err());
    // A CBC suite is refused.
    let out = Command::new("openssl")
        .args([
            "s_client",
            "-connect",
            &floor12.to_string(),
            "-tls1_2",
            "-cipher",
            "ECDHE-ECDSA-AES128-SHA",
        ])
        .stdin(Stdio::null())
        .output()
        .expect("openssl s_client");
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(!text.contains("Cipher is ECDHE-ECDSA-AES128-SHA"), "{text}");
    drop(broker);

    // The pinned-certificate listener: TLS 1.3 only, whatever tls_version.
    let dir = temp_dir("tls12-pinned");
    certificates(&dir);
    let d = dir.display();
    // A principal whose pin no client holds: the version is refused first.
    std::fs::write(
        dir.join("identities.json"),
        format!(
            "{{\"version\":1,\"principals\":[{{\"name\":\"p\",\"certificates\":[\"{}\"],\"client_ids\":[\"c\"],\"publish\":[],\"subscribe\":[]}}]}}",
            "ab".repeat(32)
        ),
    )
    .unwrap();
    let pinned = Broker::start_in(
        dir.clone(),
        &format!(
            "listener 0 127.0.0.1\ncertfile {d}/server.crt\nkeyfile {d}/server.key\ncafile {d}/ca.crt\nrequire_certificate true\nmqttiumd_identities {d}/identities.json\ntls_version tlsv1.2\n"
        ),
        1,
    );
    let tls12 = tls_client(&dir.join("ca.crt"), &[&rustls::version::TLS12], None);
    assert!(tls_connack(&tls12, pinned.sockets[0], "c").is_err());
}

/// Not started as root, `user` has no effect; a port under 1024 the
/// process may not bind is refused, naming the capability it needs.
#[test]
fn a_user_start_ignores_user_and_names_the_bind_capability() {
    if nix::unistd::geteuid().is_root() {
        return;
    }
    let broker = Broker::start(
        "user",
        "user nobody\nlistener 0 127.0.0.1\nallow_anonymous true\n",
        1,
    );
    assert_eq!(
        plain_connack(broker.sockets[0], &connect_packet(4, "as-user", true, None)),
        Some((0, None))
    );
    drop(broker);
    let unprivileged = std::fs::read_to_string("/proc/sys/net/ipv4/ip_unprivileged_port_start")
        .ok()
        .and_then(|text| text.trim().parse::<u16>().ok())
        .unwrap_or(1024);
    if unprivileged <= 1023 {
        return;
    }
    let dir = temp_dir("low-port");
    let conf = dir.join("mosquitto.conf");
    std::fs::write(
        &conf,
        format!(
            "persistence false\nmqttiumd_events {}\nlistener 1023 127.0.0.1\nallow_anonymous true\n",
            dir.join("events.jsonl").display()
        ),
    )
    .unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
        .args(["-c", conf.to_str().unwrap()])
        .stdin(Stdio::null())
        .output()
        .expect("run");
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("CAP_NET_BIND_SERVICE"), "{stderr}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// An empty ClientID: MQTT 5 is assigned `prefix` + 128 random bits
/// (property 0x12), with Clean Start 1 or 0; MQTT 3.1.1 is served with
/// Clean Session 1 and refused with return code 2 otherwise;
/// `allow_zero_length_clientid false` refuses both (0x85, 2); a client
/// whose Maximum Packet Size cannot hold the CONNACK is refused (0x95).
#[test]
fn an_empty_client_id_is_assigned_or_refused() {
    let broker = Broker::start(
        "empty-id",
        "per_listener_settings true\nlistener 0 127.0.0.1\nallow_anonymous true\nauto_id_prefix pfx-\nlistener 0 127.0.0.1\nallow_anonymous true\nallow_zero_length_clientid false\n",
        2,
    );
    let (open, strict) = (broker.sockets[0], broker.sockets[1]);
    let mut seen = Vec::new();
    for clean in [true, false] {
        let (reason, assigned) = plain_connack(open, &connect_packet(5, "", clean, None)).unwrap();
        assert_eq!(reason, 0);
        let assigned = assigned.expect("Assigned Client Identifier");
        let hex = assigned.strip_prefix("pfx-").expect("prefix");
        let groups: Vec<usize> = hex.split('-').map(str::len).collect();
        assert_eq!(groups, [8, 4, 4, 4, 12], "{assigned}");
        assert!(
            hex.bytes()
                .all(|b| b == b'-' || b.is_ascii_digit() || b.is_ascii_uppercase())
        );
        seen.push(assigned);
    }
    assert_ne!(seen[0], seen[1]);
    assert_eq!(
        plain_connack(open, &connect_packet(4, "", true, None)),
        Some((0, None))
    );
    assert_eq!(
        plain_connack(open, &connect_packet(4, "", false, None)),
        Some((2, None))
    );
    assert_eq!(
        plain_connack(strict, &connect_packet(5, "", true, None)),
        Some((0x85, None))
    );
    assert_eq!(
        plain_connack(strict, &connect_packet(4, "", true, None)),
        Some((2, None))
    );
    // The success CONNACK with 0x12 takes 69 bytes here; 40 cannot hold it.
    assert_eq!(
        plain_connack(open, &connect_packet(5, "", true, Some(40))),
        Some((0x95, None))
    );
}

/// A TLS session to `address` past its CONNACK, kept open: the CONNACK's
/// reason and the session.
fn established(
    config: &Arc<rustls::ClientConfig>,
    address: SocketAddr,
    client_id: &str,
) -> Result<(u8, rustls::StreamOwned<rustls::ClientConnection, TcpStream>), String> {
    let name = rustls::pki_types::ServerName::IpAddress(address.ip().into());
    let conn = rustls::ClientConnection::new(config.clone(), name).unwrap();
    let sock = TcpStream::connect_timeout(&address, PATIENCE).unwrap();
    sock.set_read_timeout(Some(PATIENCE)).unwrap();
    let mut tls = rustls::StreamOwned::new(conn, sock);
    while tls.conn.is_handshaking() {
        tls.conn
            .complete_io(&mut tls.sock)
            .map_err(|e| format!("handshake: {e}"))?;
    }
    tls.write_all(&connect_packet(5, client_id, true, None))
        .map_err(|e| format!("CONNECT: {e}"))?;
    let (reason, _) = connack(&mut tls).ok_or("closed before CONNACK")?;
    Ok((reason, tls))
}

/// On a TLS listener without client certificates, a connection whose
/// handshake ended no longer counts against `mqttiumd_tls_max_handshakes`
/// (8 here): with 8 and then 12 connections established and kept, the
/// next one completes its handshake and is answered at once. Thirteen stay
/// under the 16 connections of the instrumented build's bounded profile.
#[test]
fn established_connections_do_not_hold_the_handshake_budget_of_a_server_only_listener() {
    let dir = temp_dir("server-only-budget");
    certificates(&dir);
    let d = dir.display();
    let broker = Broker::start_in(
        dir.clone(),
        &format!(
            "allow_anonymous true\nmqttiumd_tls_max_handshakes 8\nlistener 0 127.0.0.1\ncertfile {d}/server.crt\nkeyfile {d}/server.key\n"
        ),
        1,
    );
    let client = tls_client(&dir.join("ca.crt"), &[&rustls::version::TLS13], None);
    let mut kept = Vec::new();
    for n in 0..13 {
        let (reason, session) = established(&client, broker.sockets[0], &format!("kept-{n}"))
            .unwrap_or_else(|e| panic!("connection {} with {n} established and kept: {e}", n + 1));
        assert_eq!(reason, 0, "connection {}", n + 1);
        kept.push(session);
    }
    drop(kept);
    drop(broker);
}

/// What a TLS client sends first.
fn client_hello(config: &Arc<rustls::ClientConfig>, address: SocketAddr) -> Vec<u8> {
    let name = rustls::pki_types::ServerName::IpAddress(address.ip().into());
    let mut conn = rustls::ClientConnection::new(config.clone(), name).unwrap();
    let mut hello = Vec::new();
    while conn.wants_write() {
        conn.write_tls(&mut hello).unwrap();
    }
    hello
}

/// `count` connections to `address`, each after the one before it, that send
/// `first` and nothing more.
fn silent(address: SocketAddr, count: usize, first: &[u8]) -> Vec<TcpStream> {
    (0..count)
        .map(|_| {
            let mut stream = TcpStream::connect_timeout(&address, PATIENCE).unwrap();
            stream.write_all(first).unwrap();
            stream
        })
        .collect()
}

/// Waits until the journal in `dir` has `count` records of `kind`.
fn journalled(dir: &Path, kind: &str, count: usize) {
    let watchdog = Instant::now() + PATIENCE;
    while journal_count(dir, kind) < count {
        let seen = journal_count(dir, kind);
        assert!(Instant::now() < watchdog, "{seen} {kind} of {count}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Which of `streams` the broker still holds open, in order.
fn open(streams: &[TcpStream]) -> Vec<bool> {
    streams.iter().map(still_open).collect()
}

/// A TLS connection takes one of the places of the handshakes (8 here) once
/// it has sent a whole record, not before: 100 connections that send
/// nothing, or less than the TLS library needs to answer or to refuse, are
/// in front of a client, and are all still there once it is connected.
#[test]
fn silent_tls_connections_do_not_delay_a_client() {
    let dir = temp_dir("silent");
    certificates(&dir);
    let d = dir.display();
    let broker = Broker::start_in(
        dir.clone(),
        &format!(
            "allow_anonymous true\nmqttiumd_tls_max_handshakes 8\nmqttiumd_tls_handshake_timeout 30\nmqttiumd_connect_timeout 60\nlistener 0 127.0.0.1\ncertfile {d}/server.crt\nkeyfile {d}/server.key\nmax_connections 600\n"
        ),
        1,
    );
    let client = tls_client(&dir.join("ca.crt"), &[&rustls::version::TLS13], None);
    let hello = client_hello(&client, broker.sockets[0]);
    let largest = [&hello[..3], &[0x47, 0xff], &hello[5..]].concat();
    let firsts: [(&str, &[u8]); 5] = [
        ("nothing", b""),
        ("a byte of a record", &hello[..1]),
        ("a record but for its last byte", &hello[..hello.len() - 1]),
        ("the start of the largest record", &largest),
        ("a byte of something else", b"G"),
    ];
    for (n, (what, first)) in firsts.into_iter().enumerate() {
        let waiting = silent(broker.sockets[0], 100, first);
        let served = established(&client, broker.sockets[0], &format!("behind-{n}"));
        let reason = served.as_ref().map(|(reason, _)| *reason);
        assert_eq!(reason, Ok(0), "behind 100 clients that sent {what}");
        let held = open(&waiting).iter().filter(|&&open| open).count();
        assert_eq!(held, 100, "of the clients that sent {what}");
    }
}

/// At the `max_connections` of a TLS listener, a client takes the room of the
/// connection of that listener that has sent nothing for the longest: five
/// clients that arrive at once close five of nine, the oldest. Nobody else
/// is closed. With nobody silent left, a client is refused, as on a plain
/// listener.
#[test]
fn a_client_takes_the_room_of_the_oldest_silent_connection() {
    let dir = temp_dir("room");
    certificates(&dir);
    let d = dir.display();
    let broker = Broker::start_in(
        dir.clone(),
        &format!(
            "allow_anonymous true\nmqttiumd_tls_handshake_timeout 30\nmqttiumd_connect_timeout 60\nlistener 0 127.0.0.1\ncertfile {d}/server.crt\nkeyfile {d}/server.key\nmax_connections 12\n"
        ),
        1,
    );
    let address = broker.sockets[0];
    let client = tls_client(&dir.join("ca.crt"), &[&rustls::version::TLS13], None);
    let serve = |ids: std::ops::Range<usize>| -> Vec<_> {
        std::thread::scope(|scope| {
            let clients: Vec<_> = ids
                .map(|n| {
                    let client = &client;
                    scope.spawn(move || established(client, address, &format!("client-{n}")))
                })
                .collect();
            clients
                .into_iter()
                .map(|client| {
                    let (reason, session) = client.join().unwrap().expect("served");
                    assert_eq!(reason, 0);
                    session
                })
                .collect()
        })
    };
    let mut kept = serve(0..3);
    let waiting = silent(address, 9, b"");
    journalled(&dir, "connection_opened", 12);
    kept.extend(serve(3..8));
    let expected = [[false; 5].as_slice(), &[true; 4]].concat();
    assert_eq!(open(&waiting), expected, "the oldest give way");
    kept.extend(serve(8..12));
    assert_eq!(open(&waiting), [false; 9]);
    assert!(established(&client, address, "one-too-many").is_err());
    assert!(kept.iter().all(|session| still_open(&session.sock)));
    let events = journal::journal_file_text(dir.join("events.jsonl"));
    let closed: Vec<_> = events
        .lines()
        .filter(|line| line.contains("\"kind\":\"connection_closed\""))
        .collect();
    assert_eq!(closed.len(), 9, "{closed:#?}");
    assert!(
        closed
            .iter()
            .all(|line| line.contains("\"connection_limit\"")),
        "{closed:#?}"
    );
    assert_eq!(journal_count(&dir, "connection_refused"), 1);
}

/// At the `max_connections` of the broker, a client of any listener takes the
/// room of the oldest silent connection of all the TLS listeners. A plain
/// connection that has sent nothing, older still, is not closed for it.
#[test]
fn a_client_of_any_listener_takes_the_room_of_a_silent_tls_connection() {
    let dir = temp_dir("room-anywhere");
    certificates(&dir);
    let d = dir.display();
    let tls = format!("listener 0 127.0.0.1\ncertfile {d}/server.crt\nkeyfile {d}/server.key\n");
    let broker = Broker::start_with(
        dir.clone(),
        &format!(
            "allow_anonymous true\nmqttiumd_tls_handshake_timeout 30\nmqttiumd_connect_timeout 60\nlistener 0 127.0.0.1\n{tls}{tls}"
        ),
        3,
        &["--max-connections", "6"],
    );
    let [plain, first, second] = broker.sockets[..] else {
        panic!("three listeners")
    };
    let mut waiting = Vec::new();
    for (n, address) in [plain, second, first, second, first, first]
        .into_iter()
        .enumerate()
    {
        waiting.extend(silent(address, 1, b""));
        journalled(&dir, "connection_opened", n + 1);
    }
    let mut kept = TcpStream::connect_timeout(&plain, PATIENCE).unwrap();
    kept.set_read_timeout(Some(PATIENCE)).unwrap();
    kept.write_all(&connect_packet(5, "plain", true, None))
        .unwrap();
    assert_eq!(connack(&mut kept), Some((0, None)));
    assert_eq!(open(&waiting), [true, false, true, true, true, true]);
    let client = tls_client(&dir.join("ca.crt"), &[&rustls::version::TLS13], None);
    let (reason, session) = established(&client, second, "encrypted").expect("served");
    assert_eq!(reason, 0);
    assert_eq!(open(&waiting), [true, false, false, true, true, true]);
    assert!(still_open(&kept) && still_open(&session.sock));
    assert_eq!(journal_count(&dir, "connection_refused"), 0);
}

/// The wait for a place is the broker's: a client behind 32 that hold the 8
/// places one second each, in four turns, is served although the CONNECT
/// timeout is two seconds. 40 clients that arrive at once then are too.
#[test]
fn a_client_that_waits_for_a_place_has_its_whole_connect_timeout() {
    let dir = temp_dir("turns");
    certificates(&dir);
    let d = dir.display();
    let broker = Broker::start_in(
        dir.clone(),
        &format!(
            "allow_anonymous true\nmqttiumd_tls_max_handshakes 8\nmqttiumd_tls_handshake_timeout 1\nmqttiumd_connect_timeout 2\nlistener 0 127.0.0.1\ncertfile {d}/server.crt\nkeyfile {d}/server.key\nmax_connections 100\n"
        ),
        1,
    );
    let address = broker.sockets[0];
    let client = tls_client(&dir.join("ca.crt"), &[&rustls::version::TLS13], None);
    let stalled = silent(address, 32, &client_hello(&client, address));
    // One that comes right behind them may be seen before the last of them.
    std::thread::sleep(Duration::from_millis(300));
    let started = Instant::now();
    let (reason, session) = established(&client, address, "behind").expect("served");
    assert_eq!(reason, 0);
    assert!(
        started.elapsed() > Duration::from_secs(2),
        "it did not wait: {:?}",
        started.elapsed()
    );
    drop((stalled, session));
    std::thread::scope(|scope| {
        for n in 0..40 {
            let client = &client;
            scope.spawn(move || {
                let served = established(client, address, &format!("at-once-{n}"));
                assert_eq!(served.expect("served").0, 0);
            });
        }
    });
}
