//! The listener with pinned client certificates is the only listener of its
//! run and offers no other way in: no anonymous access, no password file,
//! no credentials, no access file. The command line that turns a configuration file's
//! listener into that listener, and a library caller that hands one to
//! `run` among others, are refused before anything is bound; the file's
//! own checks are not the only gate.
#![cfg(target_os = "linux")]
#[path = "support/journal.rs"]
mod journal;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use mqttiumd::config::{BindTo, ListenerTransport, ParsedListener, SecurityScope};
use mqttiumd::runtime::{Config, Limits, run};
use mqttiumd::security::TlsFiles;
use mqttiumd::stored_memory::StorageMode;
use mqttiumd::writer::Hooks;

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-pinned-alone-{name}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// The repository's demonstration PKI in `dir/pki`.
fn pki(dir: &Path) -> TlsFiles {
    let pki = dir.join("pki");
    let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/pki/demo-pki.py");
    let made = Command::new("python3")
        .arg(&script)
        .arg(&pki)
        .stdout(Stdio::null())
        .status()
        .expect("python3 runs the demonstration PKI");
    assert!(made.success());
    TlsFiles {
        cert: pki.join("server.crt"),
        key: pki.join("server.key"),
        client_ca: pki.join("ca.crt"),
        identities: pki.join("identities.json"),
    }
}

fn tls_args(files: &TlsFiles) -> [String; 8] {
    [
        "--tls-cert".to_owned(),
        files.cert.display().to_string(),
        "--tls-key".to_owned(),
        files.key.display().to_string(),
        "--client-ca".to_owned(),
        files.client_ca.display().to_string(),
        "--identities".to_owned(),
        files.identities.display().to_string(),
    ]
}

/// A syntactically valid `$7$` line (64-byte salt and digest of zeros):
/// read at start, never verified here.
fn password_line(user: &str) -> String {
    let zeros = format!("{}AA==", "A".repeat(84));
    format!("{user}:$7$101${zeros}${zeros}\n")
}

/// The executable on `conf` with the command line's TLS options: its exit
/// status and standard error, or `None` when it started serving (it is
/// then stopped).
fn launch(conf: &Path, files: &TlsFiles) -> Option<(Option<i32>, String)> {
    let mut child = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
        .args(["-c", conf.to_str().unwrap()])
        .args(tls_args(files))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn mqttiumd");
    // The readiness line, read on a thread of its own.
    let stdout = child.stdout.take().unwrap();
    let (ready_tx, ready) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut line = String::new();
        let _ = BufReader::new(stdout).read_line(&mut line);
        let _ = ready_tx.send(line.starts_with("mqttiumd ready "));
    });
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if ready.try_recv() == Ok(true) || Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            return None;
        }
        if let Some(status) = child.try_wait().unwrap() {
            let mut stderr = String::new();
            child
                .stderr
                .take()
                .unwrap()
                .read_to_string(&mut stderr)
                .unwrap();
            return Some((status.code(), stderr));
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// `-c` with `--tls-*` on a file whose single listener allows anonymous
/// access, reads a password file or an access file, is refused and names
/// the conflict;
/// the same listener with neither becomes the pinned listener and serves.
#[test]
fn the_command_line_pins_only_a_listener_without_another_way_in() {
    let dir = scratch("cli");
    let files = pki(&dir);
    let passwd = dir.join("passwd");
    std::fs::write(&passwd, password_line("alice")).unwrap();
    let rules = dir.join("acl");
    std::fs::write(&rules, "topic read #\n").unwrap();
    for (name, body, conflict) in [
        (
            "rules",
            format!("allow_anonymous false\nacl_file {}\n", rules.display()),
            "acl_file",
        ),
        (
            "anonymous",
            "allow_anonymous true\n".to_owned(),
            "allow_anonymous",
        ),
        (
            "passwords",
            format!(
                "allow_anonymous false\npassword_file {}\n",
                passwd.display()
            ),
            "password_file",
        ),
    ] {
        let conf = dir.join(format!("{name}.conf"));
        std::fs::write(
            &conf,
            format!("listener 0 127.0.0.1\npersistence false\n{body}"),
        )
        .unwrap();
        let (code, stderr) = launch(&conf, &files)
            .unwrap_or_else(|| panic!("{name}: the pinned listener started with `{conflict}`"));
        assert_eq!(code, Some(78), "{name}: {stderr}");
        assert!(
            stderr.contains(conflict) && stderr.contains("pinned"),
            "{name}: the refusal names the conflict: {stderr}"
        );
    }
    let conf = dir.join("alone.conf");
    std::fs::write(
        &conf,
        "listener 0 127.0.0.1\npersistence false\nallow_anonymous false\n",
    )
    .unwrap();
    assert!(
        launch(&conf, &files).is_none(),
        "a listener with no other way in is secured and serves"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

fn library_config(dir: &Path, name: &str, listeners: Vec<ParsedListener>) -> Config {
    Config {
        db: dir.join(format!("{name}.sqlite")),
        require_existing_db: false,
        storage_mode: StorageMode::Volatile {
            snapshot_interval: None,
        },
        listeners,
        user: None,
        events: Some(dir.join(format!("{name}.jsonl"))),
        sinks: Vec::new(),
        event_level: mqttiumd::events::Level::Ops,
        limits: Limits::DEFAULT,
        hooks: Hooks::default(),
        settings: mqttiumd::settings::Settings::default(),
        auth: Vec::new(),
        access: None,
        reload: None,
        service_manager: Default::default(),
    }
}

fn listener(transport: ListenerTransport, allow_anonymous: bool) -> ParsedListener {
    ParsedListener {
        port: 0,
        bind: BindTo::Address("127.0.0.1".parse().unwrap()),
        transport,
        security: SecurityScope {
            allow_anonymous: Some(allow_anonymous),
            ..SecurityScope::default()
        },
        versions: mqttiumd::codec::Versions::default(),
        max_connections: None,
        websocket: None,
        max_topic_alias: None,
    }
}

/// `run(config)` on its own thread: its failure code, or `None` when it
/// started serving (a SIGTERM to the process then stops it).
fn library_run(config: Config) -> Option<Result<(), &'static str>> {
    let events = config.events.clone().unwrap();
    let runner = std::thread::spawn(move || run(config).map_err(|failure| failure.code));
    let deadline = Instant::now() + Duration::from_secs(20);
    while !runner.is_finished() {
        let ready = journal::journal_file_text(&events).contains("\"ready\"");
        if ready || Instant::now() >= deadline {
            let status = Command::new("kill")
                .args(["-TERM", &std::process::id().to_string()])
                .status()
                .unwrap();
            assert!(status.success());
            let _ = runner.join();
            return None;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    Some(runner.join().unwrap())
}

/// A library run whose listeners hold the pinned listener beside a plain
/// one, or a pinned listener that allows anonymous access, names a
/// password file, offers credentials or comes with an access policy, is
/// refused before any bind.
#[test]
fn a_library_run_refuses_the_pinned_listener_with_another_way_in() {
    let dir = scratch("library");
    let files = pki(&dir);
    let pinned = || listener(ListenerTransport::Pinned(files.clone()), false);

    let beside = library_config(
        &dir,
        "beside",
        vec![pinned(), listener(ListenerTransport::Plain, true)],
    );
    assert_eq!(
        library_run(beside),
        Some(Err("pinned_listener_not_alone")),
        "the pinned listener and a plain one were served together"
    );

    let mut anonymous = library_config(&dir, "anonymous", vec![pinned()]);
    anonymous.listeners[0].security.allow_anonymous = Some(true);
    assert_eq!(
        library_run(anonymous),
        Some(Err("pinned_listener_not_alone")),
        "the pinned listener served with anonymous access"
    );

    let mut passwords = library_config(&dir, "passwords", vec![pinned()]);
    passwords.listeners[0].security.password_file = Some(dir.join("passwd"));
    assert_eq!(
        library_run(passwords),
        Some(Err("pinned_listener_not_alone")),
        "the pinned listener served with a password file"
    );

    let mut rules = library_config(&dir, "rules", vec![pinned()]);
    rules.access = Some(std::sync::Arc::new(mqttiumd_contract::access::AllowAll));
    assert_eq!(
        library_run(rules),
        Some(Err("pinned_listener_not_alone")),
        "the pinned listener served under an access policy"
    );

    let mut offered = library_config(&dir, "offered", vec![pinned()]);
    offered.auth = vec![mqttiumd::auth::gate::ListenerAuth {
        offered: true,
        allow_anonymous: false,
        passwords: None,
    }];
    assert_eq!(
        library_run(offered),
        Some(Err("pinned_listener_not_alone")),
        "the pinned listener served offering credentials"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

type Tls = rustls::StreamOwned<rustls::ClientConnection, TcpStream>;

/// A TLS client of `address` with the certificate `name` of `files`' PKI,
/// past its CONNACK (MQTT 3.1.1, Clean Session 0): its Session Present flag
/// and the connection.
fn client(files: &TlsFiles, address: SocketAddr, name: &str, id: &str) -> (u8, Tls) {
    let pki = files.identities.parent().unwrap();
    let pem = |name: &str| BufReader::new(std::fs::File::open(pki.join(name)).unwrap());
    let mut roots = rustls::RootCertStore::empty();
    for cert in rustls_pemfile::certs(&mut pem("ca.crt")) {
        roots.add(cert.unwrap()).unwrap();
    }
    let certs = rustls_pemfile::certs(&mut pem(&format!("{name}.crt")))
        .map(Result::unwrap)
        .collect();
    let key = rustls_pemfile::private_key(&mut pem(&format!("{name}.key")))
        .unwrap()
        .unwrap();
    let config = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS13])
    .unwrap()
    .with_root_certificates(roots)
    .with_client_auth_cert(certs, key)
    .unwrap();
    let socket = TcpStream::connect(address).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let server = address.ip().to_string().try_into().unwrap();
    let session = rustls::ClientConnection::new(Arc::new(config), server).unwrap();
    let mut stream = rustls::StreamOwned::new(session, socket);
    let mut connect = b"\x00\x04MQTT\x04\x00\x00\x3c".to_vec();
    connect.extend(string(id));
    let connack = exchange(&mut stream, 0x10, &connect);
    assert_eq!((connack[0], connack[3]), (0x20, 0), "{connack:02x?}");
    (connack[2], stream)
}

fn string(text: &str) -> Vec<u8> {
    let mut out = u16::try_from(text.len()).unwrap().to_be_bytes().to_vec();
    out.extend_from_slice(text.as_bytes());
    out
}

fn send(stream: &mut Tls, first: u8, body: &[u8]) {
    let mut packet = vec![first, u8::try_from(body.len()).unwrap()];
    packet.extend_from_slice(body);
    stream.write_all(&packet).unwrap();
}

/// The next packet, of less than 128 bytes.
fn receive(stream: &mut Tls) -> Vec<u8> {
    let mut packet = vec![0; 2];
    stream.read_exact(&mut packet).unwrap();
    packet.resize(2 + usize::from(packet[1]), 0);
    stream.read_exact(&mut packet[2..]).unwrap();
    packet
}

fn exchange(stream: &mut Tls, first: u8, body: &[u8]) -> Vec<u8> {
    send(stream, first, body);
    receive(stream)
}

/// A client with a certificate and a kept session, on a broker with a
/// configuration file: neither a restart nor a reload of the same file
/// takes from it the QoS 1 message published while it was away, and the
/// reload leaves the connected client connected. With the certificates
/// asked for by the file or by the command line, in the store of
/// `persistence true` and in the log.
#[test]
fn a_restart_and_a_reload_keep_what_a_client_with_a_certificate_waits_for() {
    let dir = scratch("kept");
    let files = pki(&dir);
    let policy = std::fs::read_to_string(&files.identities).unwrap();
    let mut policy: serde_json::Value = serde_json::from_str(&policy).unwrap();
    policy["principals"][1]["publish"] = serde_json::json!(["atelier"]);
    std::fs::write(&files.identities, policy.to_string()).unwrap();
    let topic = string("atelier/capteur-1/command");
    for (name, by_file, store) in [
        ("file", true, "persistence true"),
        ("log", true, "mqttiumd_storage_mode log"),
        ("command-line", false, "persistence true"),
    ] {
        let conf = dir.join(format!("{name}.conf"));
        let journal_path = dir.join(format!("{name}.jsonl"));
        std::fs::create_dir_all(dir.join(name)).unwrap();
        let mut body = format!(
            "listener 0 127.0.0.1\nallow_anonymous false\n{store}\npersistence_location {}\nlog_dest file {}\n",
            dir.join(name).display(),
            journal_path.display()
        );
        if by_file {
            body.push_str(&format!(
                "certfile {}\nkeyfile {}\ncafile {}\nrequire_certificate true\nmqttiumd_identities {}\n",
                files.cert.display(),
                files.key.display(),
                files.client_ca.display(),
                files.identities.display()
            ));
        }
        std::fs::write(&conf, body).unwrap();
        let start = || -> (Child, SocketAddr) {
            let mut command = Command::new(env!("CARGO_BIN_EXE_mqttiumd"));
            command.args(["-c", conf.to_str().unwrap()]);
            if !by_file {
                command.args(tls_args(&files));
            }
            let mut child = command.stdout(Stdio::piped()).spawn().unwrap();
            let mut line = String::new();
            BufReader::new(child.stdout.take().unwrap())
                .read_line(&mut line)
                .unwrap();
            let address = line
                .strip_prefix("mqttiumd ready ")
                .and_then(|rest| rest.split_whitespace().next())
                .and_then(|address| address.parse().ok())
                .unwrap_or_else(|| panic!("{name}: {line:?}"));
            (child, address)
        };
        let signal = |child: &Child, signal| {
            let pid = nix::unistd::Pid::from_raw(i32::try_from(child.id()).unwrap());
            nix::sys::signal::kill(pid, signal).unwrap();
        };
        let publish = |dashboard: &mut Tls, text: &[u8]| {
            let body = [&topic[..], b"\x00\x01", text].concat();
            assert_eq!(exchange(dashboard, 0x32, &body), [0x40, 2, 0, 1], "{name}");
        };
        // The sensor comes back: its session, and the message in it.
        let waited_for = |address, text: &[u8]| {
            let (present, mut sensor) = client(&files, address, "sensor", "capteur-1");
            assert_eq!(present, 1, "{name}: the session is gone");
            let message = receive(&mut sensor);
            assert_eq!(message[0] & 0xf6, 0x32, "{name}: {message:02x?}");
            assert!(message.ends_with(text), "{name}: {message:02x?}");
            let id = 4 + usize::from(message[3]);
            send(&mut sensor, 0x40, &message[id..id + 2]);
            send(&mut sensor, 0xe0, &[]);
        };

        let (mut child, address) = start();
        let (present, mut sensor) = client(&files, address, "sensor", "capteur-1");
        assert_eq!(present, 0, "{name}");
        let filter = [b"\x00\x01", &topic[..], b"\x01"].concat();
        assert_eq!(exchange(&mut sensor, 0x82, &filter), [0x90, 3, 0, 1, 1]);
        send(&mut sensor, 0xe0, &[]);
        let (_, mut dashboard) = client(&files, address, "dashboard", "dashboard");
        publish(&mut dashboard, b"over a restart");
        signal(&child, nix::sys::signal::Signal::SIGTERM);
        assert!(child.wait().unwrap().success(), "{name}");

        let (mut child, address) = start();
        waited_for(address, b"over a restart");
        let (_, mut dashboard) = client(&files, address, "dashboard", "dashboard");
        publish(&mut dashboard, b"over a reload");
        signal(&child, nix::sys::signal::Signal::SIGHUP);
        let deadline = Instant::now() + Duration::from_secs(10);
        let done = loop {
            let journal = journal::journal_file_text(&journal_path);
            if let Some(line) = journal
                .lines()
                .find(|line| line.contains("\"policy_reload_completed\""))
            {
                break line.to_owned();
            }
            assert!(
                Instant::now() < deadline,
                "{name}: no reload in:\n{journal}"
            );
            std::thread::sleep(Duration::from_millis(20));
        };
        assert!(done.contains("\"closed_connections\":0"), "{name}: {done}");
        assert!(done.contains("\"closed_sessions\":0"), "{name}: {done}");
        assert_eq!(exchange(&mut dashboard, 0xc0, &[]), [0xd0, 0], "{name}");
        waited_for(address, b"over a reload");
        signal(&child, nix::sys::signal::Signal::SIGTERM);
        assert!(child.wait().unwrap().success(), "{name}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}
