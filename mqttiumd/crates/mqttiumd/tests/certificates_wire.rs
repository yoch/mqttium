//! The certificate and the key of a TLS listener: what a start says of them,
//! and what SIGHUP does with their files, on real connections. A listener
//! serves one whole pair at every moment, the last good one. Certificates are
//! made by `openssl` in the test's own directory.
#[path = "support/certificates.rs"]
mod certificates;
#[path = "support/journal.rs"]
mod journal;
#[path = "support/passwords.rs"]
mod passwords;
#[path = "support/recorded.rs"]
mod recorded;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use certificates::Authority;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use serde_json::Value;

static NEXT: AtomicU64 = AtomicU64::new(0);

/// A watchdog only: longer than the ten seconds that a bad pair is given.
const PATIENCE: Duration = Duration::from_secs(30);

/// A directory with an authority; removed at the end of the test.
struct Files(PathBuf, Authority);

impl Files {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-certificates-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let authority = Authority::new(&dir);
        Self(dir, authority)
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }

    /// Writes `body` as the configuration, `@` standing for the directory,
    /// after the lines of a store in memory and of the journal.
    fn configure(&self, body: &str) {
        let text = format!("persistence false\nlog_dest file @/events.jsonl\n{body}");
        std::fs::write(
            self.path("mosquitto.conf"),
            text.replace('@', self.0.to_str().unwrap()),
        )
        .unwrap();
    }

    /// Puts the certificate (`crt`) or the key (`key`) of the pair `from` in
    /// the place of that of `to`, in one step.
    fn put(&self, kind: &str, from: &str, to: &str) {
        let beside = self.path("beside");
        std::fs::copy(self.path(&format!("{from}.{kind}")), &beside).unwrap();
        std::fs::rename(beside, self.path(&format!("{to}.{kind}"))).unwrap();
    }

    fn put_pair(&self, from: &str, to: &str) {
        self.put("crt", from, to);
        self.put("key", from, to);
    }

    /// The certificate of the pair `name`.
    fn certificate(&self, name: &str) -> Vec<u8> {
        certificate(&self.path(&format!("{name}.crt")))
    }

    /// Waits for `count` records of `kind` in all; gives their details.
    fn wait_for(&self, kind: &str, count: usize) -> Vec<Value> {
        let deadline = Instant::now() + PATIENCE;
        loop {
            let records = self.records(kind);
            if records.len() >= count {
                assert_eq!(records.len(), count, "{kind}: {records:#?}");
                return records.iter().map(|r| r["details"].clone()).collect();
            }
            assert!(Instant::now() < deadline, "{count} {kind}: {records:#?}");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    fn records(&self, kind: &str) -> Vec<Value> {
        journal::journal_file_text(self.path("events.jsonl"))
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|record| record["kind"] == kind)
            .collect()
    }
}

impl Drop for Files {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A broker on the configuration of `files`; killed and reaped on drop.
struct Broker {
    child: Child,
    /// The address of each listener, in the order of the start-up report.
    at: Vec<SocketAddr>,
}

impl Broker {
    fn start(files: &Files, listeners: usize) -> Self {
        let conf = files.path("mosquitto.conf");
        Self::start_with(&["-c", conf.to_str().unwrap()], listeners)
    }

    fn start_with(args: &[&str], listeners: usize) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn mqttiumd");
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let ready = lines.next().expect("readiness").unwrap();
        assert!(ready.starts_with("mqttiumd ready "), "{ready:?}");
        let at = (0..listeners)
            .map(|_| {
                let line = lines.next().expect("a listener").unwrap();
                line.strip_prefix("mqttiumd listener ")
                    .and_then(|rest| rest.split(": ").next())
                    .and_then(|address| address.parse().ok())
                    .unwrap_or_else(|| panic!("start-up report: {line:?}"))
            })
            .collect();
        // The rest of the output is not read: keep the pipe drained.
        std::thread::spawn(move || lines.for_each(drop));
        Self { child, at }
    }

    fn signal(&self, signal: nix::sys::signal::Signal) {
        let pid = nix::unistd::Pid::from_raw(i32::try_from(self.child.id()).unwrap());
        nix::sys::signal::kill(pid, signal).unwrap();
    }

    fn hup(&self) {
        self.signal(nix::sys::signal::Signal::SIGHUP);
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Takes any certificate, whatever its dates and its authority, if the
/// broker proves that it holds its key.
#[derive(Debug)]
struct AnyWholePair;

impl ServerCertVerifier for AnyWholePair {
    fn verify_server_cert(
        &self,
        _: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signed: &rustls::DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        let provider = rustls::crypto::ring::default_provider();
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            signed,
            &provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signed: &rustls::DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        let provider = rustls::crypto::ring::default_provider();
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            signed,
            &provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        rustls::crypto::ring::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

/// An MQTT 3.1.1 client over TLS.
struct Client(rustls::StreamOwned<rustls::ClientConnection, TcpStream>);

impl Client {
    /// Connects as `name`, with a User Name and a Password if given; the
    /// client and what its CONNACK returned.
    fn open(
        at: SocketAddr,
        name: &str,
        user: Option<(&str, &str)>,
        certificate: Option<(&Path, &Path)>,
    ) -> std::io::Result<(Self, u8)> {
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let config = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(AnyWholePair));
        let config = match certificate {
            None => config.with_no_client_auth(),
            Some((cert, key)) => {
                let cert = std::fs::read(cert).unwrap();
                let key = std::fs::read(key).unwrap();
                let chain = rustls_pemfile::certs(&mut cert.as_slice())
                    .collect::<Result<_, _>>()
                    .unwrap();
                let key = rustls_pemfile::private_key(&mut key.as_slice());
                config
                    .with_client_auth_cert(chain, key.unwrap().unwrap())
                    .unwrap()
            }
        };
        let tls =
            rustls::ClientConnection::new(Arc::new(config), ServerName::IpAddress(at.ip().into()))
                .unwrap();
        let tcp = TcpStream::connect_timeout(&at, PATIENCE)?;
        tcp.set_read_timeout(Some(PATIENCE))?;
        let mut client = Self(rustls::StreamOwned::new(tls, tcp));
        let mut body = b"\0\x04MQTT\x04\x02\0\x3c".to_vec();
        let mut field = |text: &str| {
            body.extend_from_slice(&u16::try_from(text.len()).unwrap().to_be_bytes());
            body.extend_from_slice(text.as_bytes());
        };
        field(name);
        if let Some((user, password)) = user {
            field(user);
            field(password);
            body[7] |= 0xc0;
        }
        let mut packet = vec![0x10, u8::try_from(body.len()).unwrap()];
        packet.extend_from_slice(&body);
        client.0.write_all(&packet)?;
        let mut connack = [0; 4];
        client.0.read_exact(&mut connack)?;
        assert_eq!(connack[..2], [0x20, 2], "a CONNACK");
        Ok((client, connack[3]))
    }

    /// Whether the connection still answers a PINGREQ.
    fn alive(&mut self) -> bool {
        let mut answer = [0; 2];
        self.0.write_all(&[0xc0, 0]).is_ok()
            && self.0.read_exact(&mut answer).is_ok()
            && answer == [0xd0, 0]
    }

    /// The certificate that the broker gave it.
    fn served(&self) -> Vec<u8> {
        self.0.conn.peer_certificates().unwrap()[0].to_vec()
    }
}

/// The certificate that a new connection to `at` is given.
fn served(at: SocketAddr) -> Vec<u8> {
    let (client, returned) = Client::open(at, "looks", None, None).expect("a TLS connection");
    assert_eq!(returned, 0);
    client.served()
}

/// The SHA-256 of a certificate, as `mqttiumd_identities` writes it.
fn fingerprint(certificate: &[u8]) -> String {
    use sha2::Digest;
    let digest = sha2::Sha256::digest(certificate);
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The first certificate of the PEM file at `path`.
fn certificate(path: &Path) -> Vec<u8> {
    let pem = std::fs::read(path).unwrap();
    let first = rustls_pemfile::certs(&mut pem.as_slice()).next();
    first.unwrap().unwrap().to_vec()
}

/// A certificate that is out of its dates is served, as Mosquitto serves it,
/// and the start says so; one within them is served without a word.
#[test]
fn a_start_warns_of_a_certificate_out_of_its_dates() {
    let files = Files::new();
    files.1.pair("good");
    files
        .1
        .dated_pair("ended", "20200101000000Z", "20200301120000Z");
    let mut body = "allow_anonymous true\n".to_owned();
    for name in ["good", "ended"] {
        body += &format!("listener 0 127.0.0.1\ncertfile @/{name}.crt\nkeyfile @/{name}.key\n");
    }
    files.configure(&body);
    let broker = Broker::start(&files, 2);
    assert_eq!(served(broker.at[0]), files.certificate("good"));
    assert_eq!(served(broker.at[1]), files.certificate("ended"));
    let warned = recorded::recorded("the warning", || {
        let warned: Vec<Value> = files
            .records("startup_warning")
            .into_iter()
            .map(|record| record["details"]["warning"].clone())
            .filter(|warning| warning.as_str().unwrap().contains(".crt"))
            .collect();
        (!warned.is_empty()).then_some(warned)
    });
    let ended = files.path("ended.crt");
    assert_eq!(
        warned,
        [format!(
            "listener 0 (address 127.0.0.1): `certfile {}` expired on 2020-03-01: the clients that check its dates refuse it",
            ended.display()
        )]
    );
}

/// SIGHUP reads the pair of each listener again. The record comes once the
/// new pair is served: a connection opened after it is given it, and one that
/// was open stays. Listeners that name the same files are read and recorded
/// together; the pair already in force is said to be unchanged. Another path
/// in the file is followed; a file that is refused does not stop the renewal
/// at the path in force.
#[test]
fn a_new_pair_is_served_after_the_signal() {
    let files = Files::new();
    for name in ["old", "new", "third", "other"] {
        files.1.pair(name);
    }
    files.put_pair("old", "live");
    let on =
        |name: &str| format!("listener 0 127.0.0.1\ncertfile @/{name}.crt\nkeyfile @/{name}.key\n");
    let body = |live: &str| {
        format!(
            "allow_anonymous true\n{}{}{}",
            on(live),
            on(live).replace("127.0.0.1", "127.0.0.2"),
            on("other").replace("127.0.0.1", "127.0.0.3"),
        )
    };
    files.configure(&body("live"));
    let broker = Broker::start(&files, 3);
    let (mut open, _) = Client::open(broker.at[0], "open", None, None).unwrap();
    let path = |name: &str| files.path(name).display().to_string();
    let mut said = 0;
    let mut renewed = |step: &str, live: &str, serves: &str, changed: bool| {
        broker.hup();
        said += 2;
        let records = files.wait_for("certificate_reloaded", said);
        let of = |file: &str| {
            let mut both = records[said - 2..].iter();
            both.find(|record| record["file"] == path(file))
                .unwrap_or_else(|| panic!("{step}, {file}: {records:#?}"))
        };
        let record = of(&format!("{live}.crt"));
        assert_eq!(record["ports"], serde_json::json!([0, 0]), "{step}");
        assert_eq!(record["changed"], changed, "{step}");
        for listener in &broker.at[..2] {
            assert_eq!(served(*listener), files.certificate(serves), "{step}");
        }
        assert_eq!(record["sha256"], fingerprint(&files.certificate(serves)));
        assert!(record["valid_until"].is_string() && record["warning"].is_null());
        assert_eq!(of("other.crt")["ports"], serde_json::json!([0]), "{step}");
        assert_eq!(of("other.crt")["changed"], false, "{step}");
        assert_eq!(served(broker.at[2]), files.certificate("other"), "{step}");
    };
    renewed("the pair in force", "live", "old", false);
    files.put_pair("new", "live");
    renewed("a new pair", "live", "new", true);
    files.configure(&body("third"));
    renewed("another path", "third", "third", true);
    files.wait_for("policy_reload_completed", 3);
    files.configure(&format!("{}unknown_knob yes\n", body("live")));
    files.put_pair("old", "third");
    renewed("a configuration refused", "third", "old", true);
    files.wait_for("policy_reload_failed", 1);
    assert!(open.alive(), "a connection that was open was closed");
    assert_eq!(files.records("restart_required"), Vec::<Value>::new());
    assert_eq!(
        files.records("certificate_reload_failed"),
        Vec::<Value>::new()
    );
}

/// Half a renewal, a new certificate beside the old key or the reverse, is
/// never served: the old pair is, until the other half is there, without
/// another signal.
#[test]
fn half_a_renewal_waits_for_its_other_half() {
    let files = Files::new();
    files.1.pair("old");
    files.1.pair("new");
    files.put_pair("old", "live");
    files.configure(
        "allow_anonymous true\nlistener 0 127.0.0.1\ncertfile @/live.crt\nkeyfile @/live.key\n",
    );
    let broker = Broker::start(&files, 1);
    for (round, (halves, from, to)) in [
        (["crt", "key"], "old", "new"),
        (["key", "crt"], "new", "old"),
    ]
    .into_iter()
    .enumerate()
    {
        files.put(halves[0], to, "live");
        broker.hup();
        let until = Instant::now() + Duration::from_millis(1_500);
        while Instant::now() < until {
            assert_eq!(served(broker.at[0]), files.certificate(from), "{halves:?}");
        }
        files.put(halves[1], to, "live");
        let records = files.wait_for("certificate_reloaded", round + 1);
        assert_eq!(records[round]["changed"], true);
        assert_eq!(served(broker.at[0]), files.certificate(to), "{halves:?}");
    }
    assert_eq!(
        files.records("certificate_reload_failed"),
        Vec::<Value>::new()
    );
}

/// What a listener is found to have at SIGHUP, and what the record of its
/// refusal says: the file, the cause and the date.
type Spoiled = (
    &'static str,
    &'static str,
    &'static str,
    Option<&'static str>,
);

/// A pair that cannot be served leaves the one in force, listener by
/// listener: the good pairs are taken at once, and each bad one is named ten
/// seconds after the last signal, once.
#[test]
fn a_pair_that_cannot_be_served_leaves_the_one_in_force() {
    let files = Files::new();
    for name in ["old", "new"] {
        files.1.pair(name);
    }
    let dated = |name, from, to| files.1.dated_pair(name, from, to);
    dated("ended", "20200101000000Z", "20200301120000Z");
    dated("ended-too", "20200101000000Z", "20200401120000Z");
    dated("early", "20990102000000Z", "20990301000000Z");
    let spoiled: [Spoiled; 9] = [
        ("mismatch", "key", "server_certificate_key_mismatch", None),
        ("no-certificate", "crt", "security_file_unavailable", None),
        ("no-key", "key", "security_file_unavailable", None),
        ("cut", "crt", "invalid_certificate_file", None),
        ("large", "crt", "security_file_budget", None),
        ("text", "key", "invalid_private_key", None),
        ("empty", "crt", "certificate_chain_budget", None),
        ("expired", "crt", "certificate_expired", Some("2020-03-01")),
        (
            "later",
            "crt",
            "certificate_not_valid_yet",
            Some("2099-01-02"),
        ),
    ];
    let names: Vec<&str> = spoiled
        .iter()
        .map(|(name, ..)| *name)
        .chain(["good", "both-ended"])
        .collect();
    let mut body = "allow_anonymous true\n".to_owned();
    for (index, name) in names.iter().enumerate() {
        files.put_pair(
            if *name == "both-ended" {
                "ended"
            } else {
                "old"
            },
            name,
        );
        body += &format!(
            "listener 0 127.0.0.{}\ncertfile @/{name}.crt\nkeyfile @/{name}.key\n",
            index + 1
        );
    }
    files.configure(&body);
    let broker = Broker::start(&files, names.len());
    let whole = std::fs::read(files.path("new.crt")).unwrap();
    let write = |name: &str, bytes: &[u8]| std::fs::write(files.path(name), bytes).unwrap();
    files.put("crt", "new", "mismatch");
    std::fs::remove_file(files.path("no-certificate.crt")).unwrap();
    std::fs::remove_file(files.path("no-key.key")).unwrap();
    write("cut.crt", &whole[..whole.len() / 2]);
    write("large.crt", &[&whole[..], &[b'\n'; 48 * 1024]].concat());
    write("text.key", b"-----BEGIN PRIVATE KEY-----\n");
    write("empty.crt", b"");
    files.put_pair("ended", "expired");
    files.put_pair("early", "later");
    files.put_pair("new", "good");
    files.put_pair("ended-too", "both-ended");
    broker.hup();
    let first = files.wait_for("certificate_reloaded", 2);
    assert!(first.iter().all(|record| record["changed"] == true));
    let warned = first.iter().filter(|r| !r["warning"].is_null()).count();
    assert_eq!(warned, 1, "{first:#?}");
    broker.hup();
    let last = Instant::now();
    let again = files.wait_for("certificate_reloaded", 4);
    assert!(again[2..].iter().all(|record| record["changed"] == false));
    let failed = files.wait_for("certificate_reload_failed", spoiled.len());
    let waited = last.elapsed();
    assert!(
        waited > Duration::from_millis(9_900) && waited < Duration::from_secs(20),
        "{waited:?}"
    );
    for ((name, kind, cause, date), at) in spoiled.iter().zip(&broker.at) {
        let file = files.path(&format!("{name}.{kind}")).display().to_string();
        let record = failed.iter().find(|record| record["file"] == file);
        let record = record.unwrap_or_else(|| panic!("{name}: {failed:#?}"));
        assert_eq!(record["cause"], *cause, "{name}");
        assert_eq!(record["date"].as_str(), *date, "{name}");
        assert!(record["valid_until"].is_string(), "{name}");
        assert_eq!(served(*at), files.certificate("old"), "{name}");
    }
    assert_eq!(served(broker.at[9]), files.certificate("new"));
    assert_eq!(served(broker.at[10]), files.certificate("ended-too"));
}

/// A signal is never made to wait: while a bad pair is read again, a user
/// removed from the password file is out at the next SIGHUP, at once. The ten
/// seconds of the pair begin again, and it is taken when it is whole.
#[test]
fn a_removed_user_is_out_while_a_bad_pair_is_read_again() {
    let files = Files::new();
    files.1.pair("old");
    files.1.pair("new");
    files.put_pair("old", "live");
    let users = |names: &[&str]| {
        let lines: Vec<String> = names
            .iter()
            .map(|name| passwords::passwd_line(name, "secret", 1))
            .collect();
        std::fs::write(files.path("passwd"), lines.join("\n") + "\n").unwrap();
    };
    users(&["stays", "leaves"]);
    files.configure(
        "allow_anonymous false\npassword_file @/passwd\nlistener 0 127.0.0.1\ncertfile @/live.crt\nkeyfile @/live.key\n",
    );
    let broker = Broker::start(&files, 1);
    let open = |name: &str| {
        let client = Client::open(broker.at[0], name, Some((name, "secret")), None);
        client.expect("a TLS connection")
    };
    let ((mut stays, one), (mut leaves, other)) = (open("stays"), open("leaves"));
    assert_eq!((one, other), (0, 0));
    files.put("crt", "new", "live");
    broker.hup();
    files.wait_for("policy_reload_completed", 1);
    // Between two readings of the bad pair.
    std::thread::sleep(Duration::from_millis(1_100));
    users(&["stays"]);
    let asked = Instant::now();
    broker.hup();
    assert!(leaves.0.read(&mut [0]).map_or(true, |read| read == 0));
    let waited = asked.elapsed();
    assert!(waited < Duration::from_secs(5), "{waited:?}");
    files.wait_for("policy_reload_completed", 2);
    assert_eq!(open("leaves").1, 5, "not authorized");
    assert!(stays.alive());
    files.put("key", "new", "live");
    files.wait_for("certificate_reloaded", 1);
    assert_eq!(open("stays").0.served(), files.certificate("new"));
}

/// A stop does not wait for the reading of a bad pair.
#[test]
fn a_stop_does_not_wait_for_the_reading() {
    let files = Files::new();
    files.1.pair("old");
    files.1.pair("new");
    files.put_pair("old", "live");
    files.configure(
        "allow_anonymous true\nlistener 0 127.0.0.1\ncertfile @/live.crt\nkeyfile @/live.key\n",
    );
    let mut broker = Broker::start(&files, 1);
    files.put("crt", "new", "live");
    broker.hup();
    files.wait_for("policy_reload_completed", 1);
    let asked = Instant::now();
    broker.signal(nix::sys::signal::Signal::SIGTERM);
    assert!(broker.child.wait().unwrap().success());
    assert!(asked.elapsed() < Duration::from_secs(5));
    assert_eq!(
        files.records("certificate_reload_failed"),
        Vec::<Value>::new()
    );
}

/// A listener with client certificates, given by the file or by the command
/// line: its own pair is renewed, if it comes from the authority of the
/// start. Who may enter by a certificate waits for a restart: the record names
/// `cafile` and `mqttiumd_identities` when their contents changed.
#[test]
fn client_certificates_stay_as_the_start_read_them() {
    std::thread::scope(|scope| {
        for by_file in [true, false] {
            scope.spawn(move || renewed_with_client_certificates(by_file));
        }
    });
}

fn renewed_with_client_certificates(by_file: bool) {
    let files = Files::new();
    for name in ["old", "new", "client", "stranger"] {
        files.1.pair(name);
    }
    let elsewhere = files.path("elsewhere");
    std::fs::create_dir(&elsewhere).unwrap();
    Authority::new(&elsewhere).pair("new");
    files.put_pair("old", "live");
    let identities = |of: &str| {
        let policy = serde_json::json!({"version": 1, "principals": [{
            "name": "p", "certificates": [fingerprint(&files.certificate(of))],
            "client_ids": ["c"], "publish": [], "subscribe": [],
        }]});
        std::fs::write(files.path("identities.json"), policy.to_string()).unwrap();
    };
    identities("client");
    let path = |name: &str| files.path(name).display().to_string();
    let broker = if by_file {
        files.configure(
            "listener 0 127.0.0.1\ncertfile @/live.crt\nkeyfile @/live.key\ncafile @/ca.crt\nrequire_certificate true\nmqttiumd_identities @/identities.json\n",
        );
        Broker::start(&files, 1)
    } else {
        #[rustfmt::skip]
        let args = [
            "--storage-mode", "volatile", "--listen", "127.0.0.1:0",
            "--events", &path("events.jsonl"),
            "--tls-cert", &path("live.crt"), "--tls-key", &path("live.key"),
            "--client-ca", &path("ca.crt"), "--identities", &path("identities.json"),
        ];
        Broker::start_with(&args, 1)
    };
    let enters = |name: &str| {
        let (cert, key) = (format!("{name}.crt"), format!("{name}.key"));
        let (cert, key) = (files.path(&cert), files.path(&key));
        Client::open(broker.at[0], "c", None, Some((&cert, &key))).map(|(client, returned)| {
            assert_eq!(returned, 0);
            client.served()
        })
    };
    assert_eq!(enters("client").unwrap(), files.certificate("old"));
    // A whole pair of another authority, and other clients in the files.
    files.put_pair("elsewhere/new", "live");
    identities("stranger");
    let authority = std::fs::read(files.path("ca.crt")).unwrap();
    std::fs::copy(elsewhere.join("ca.crt"), files.path("ca.crt")).unwrap();
    broker.hup();
    let changed = files.wait_for("restart_required", 1);
    assert_eq!(
        changed[0]["directives"],
        serde_json::json!(["cafile", "mqttiumd_identities"])
    );
    let failed = files.wait_for("certificate_reload_failed", 1);
    assert_eq!(failed[0]["cause"], "server_certificate_chain_or_time");
    assert_eq!(enters("client").unwrap(), files.certificate("old"));
    // The pair of the authority of the start; the clients are the same.
    files.put_pair("new", "live");
    std::fs::write(files.path("ca.crt"), authority).unwrap();
    broker.hup();
    files.wait_for("certificate_reloaded", 1);
    let changed = files.wait_for("restart_required", 2);
    assert_eq!(
        changed[1]["directives"],
        serde_json::json!(["mqttiumd_identities"])
    );
    assert_eq!(enters("client").unwrap(), files.certificate("new"));
    assert!(enters("stranger").is_err(), "a client that was not known");
}

/// Clients that connect without a pause through renewals made in two halves
/// are each given a whole pair, and a connection that was open stays.
#[test]
fn renewals_disturb_no_connection() {
    let renewals: usize = std::env::var("RENEWALS").map_or(3, |count| count.parse().unwrap());
    let files = Files::new();
    files.1.pair("one");
    files.1.pair("two");
    files.put_pair("one", "live");
    files.configure(
        "allow_anonymous true\nlistener 0 127.0.0.1\ncertfile @/live.crt\nkeyfile @/live.key\n",
    );
    let broker = Broker::start(&files, 1);
    let at = broker.at[0];
    let (mut open, _) = Client::open(at, "open", None, None).unwrap();
    let pairs = [files.certificate("one"), files.certificate("two")];
    let over = AtomicBool::new(false);
    let connected = std::thread::scope(|scope| {
        let clients: Vec<_> = ["a", "b"]
            .map(|name| {
                let (over, pairs) = (&over, &pairs);
                scope.spawn(move || {
                    let mut given = [0_usize; 2];
                    while !over.load(Ordering::Relaxed) {
                        let (mut client, _) = Client::open(at, name, None, None).unwrap();
                        assert!(client.alive());
                        let served = client.served();
                        given[pairs.iter().position(|pair| *pair == served).unwrap()] += 1;
                    }
                    given
                })
            })
            .into_iter()
            .collect();
        for renewal in 0..renewals {
            let to = ["two", "one"][renewal % 2];
            files.put(["crt", "key"][renewal % 2], to, "live");
            broker.hup();
            std::thread::sleep(Duration::from_millis(200));
            files.put(["key", "crt"][renewal % 2], to, "live");
            files.wait_for("certificate_reloaded", renewal + 1);
        }
        over.store(true, Ordering::Relaxed);
        clients
            .into_iter()
            .map(|c| c.join().unwrap())
            .collect::<Vec<_>>()
    });
    println!("connections given each pair, by client: {connected:?}");
    assert!(connected.iter().flatten().all(|count| *count > 0));
    assert!(open.alive(), "a connection that was open was closed");
    assert_eq!(
        files.records("certificate_reload_failed"),
        Vec::<Value>::new()
    );
}
