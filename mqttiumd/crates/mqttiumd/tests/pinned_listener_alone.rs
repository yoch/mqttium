//! The listener with pinned client certificates is the only listener of its
//! run and offers no other way in: no anonymous access, no password file,
//! no credentials, no access file. The command line that turns a configuration file's
//! listener into that listener, and a library caller that hands one to
//! `run` among others, are refused before anything is bound; the file's
//! own checks are not the only gate.
#![cfg(target_os = "linux")]
#[path = "support/journal.rs"]
mod journal;

use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use mqttiumd::config::{BindTo, ListenerTransport, ParsedListener, SecurityScope};
use mqttiumd::runtime::{Config, Limits, run};
use mqttiumd::security::TlsFiles;
use mqttiumd::writer::{Hooks, StorageMode};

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
    let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../preview/demo-pki.py");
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
        assert_eq!(code, Some(2), "{name}: {stderr}");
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
        delivery_shards: 0,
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
        max_connections: None,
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
