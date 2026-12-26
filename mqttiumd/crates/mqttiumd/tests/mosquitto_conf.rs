//! End-to-end tests for native `mosquitto.conf` subset loading (`-c` / `--config`)
//! and static checking (`mqttiumd check-config PATH`, ADR 0054).
#[path = "support/certificates.rs"]
mod certificates;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

static NEXT: AtomicU64 = AtomicU64::new(0);

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-conf-e2e-{name}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).expect("temp dir");
    dir
}

#[test]
fn check_config_exits_zero_for_supported_subset_and_refuses_blocking_directives() {
    let dir = temp_dir("check");
    let valid = dir.join("valid.conf");
    std::fs::write(
        &valid,
        "\
listener 0 127.0.0.1
protocol mqtt
allow_anonymous true
persistence true
persistence_location ./state
persistence_file mqttiumd.sqlite
log_dest file ./events.jsonl
log_type notice
max_connections 256
",
    )
    .unwrap();

    let out = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
        .args(["check-config", valid.to_str().unwrap()])
        .output()
        .expect("run check-config");
    assert!(
        out.status.success(),
        "valid config failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let parsed: serde_json::Value = serde_json::from_slice(&out.stdout).expect("json output");
    assert_eq!(parsed["ok"], true);
    assert_eq!(parsed["directives"].as_array().unwrap().len(), 9);

    let bad = dir.join("bad.conf");
    std::fs::write(
        &bad,
        "listener 1883 127.0.0.1\nallow_anonymous true\nacl_file /etc/mosquitto/acl\nunknown_knob yes\n",
    )
    .unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
        .args(["check-config", bad.to_str().unwrap()])
        .output()
        .expect("run check-config bad");
    assert!(!out.status.success());
    let parsed: serde_json::Value = serde_json::from_slice(&out.stdout).expect("json output");
    assert_eq!(parsed["ok"], false);
    assert!(
        parsed["directives"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|d| d["status"] == "blocking")
            .count()
            >= 2
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn broker_boots_and_serves_mqtt_directly_from_mosquitto_conf() {
    let dir = temp_dir("boot");
    let data = dir.join("data");
    std::fs::create_dir_all(&data).unwrap();
    let conf = dir.join("mosquitto.conf");
    std::fs::write(
        &conf,
        "\
listener 0 127.0.0.1
allow_anonymous true
mqttiumd_storage_mode volatile
autosave_interval 60
persistence_location ./data
persistence_file volatile.sqlite
log_dest file ./events.jsonl
log_type notice
mqttiumd_io_threads 2
",
    )
    .unwrap();

    // Run TWO consecutive startups with the exact same mosquitto.conf and event journal.
    for run_idx in 1..=2 {
        let mut child = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
            .args(["-c", conf.to_str().unwrap()])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn mqttiumd -c");

        let stdout = child.stdout.take().unwrap();
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        let n = reader.read_line(&mut line).expect("read readiness");
        assert!(n > 0, "run {run_idx} exited before readiness");
        assert!(
            line.contains("storage=volatile") && line.contains("periodic_atomic_snapshot"),
            "expected volatile periodic snapshot disclosure on run {run_idx}: {line}"
        );
        let addr: SocketAddr = line
            .strip_prefix("mqttiumd ready ")
            .unwrap()
            .split_whitespace()
            .next()
            .unwrap()
            .parse()
            .unwrap();

        // Verify real MQTT 5 CONNECT + PINGREQ round-trip on the configured listener.
        let mut stream = TcpStream::connect(addr).expect("connect");
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let connect = b"\x10\x13\x00\x04MQTT\x05\x02\x00\x3c\x00\x00\x06cfg-ok";
        stream.write_all(connect).unwrap();
        let mut connack = [0u8; 2];
        stream.read_exact(&mut connack).unwrap();
        assert_eq!(connack[0], 0x20);
        let mut rest = vec![0u8; usize::from(connack[1])];
        stream.read_exact(&mut rest).unwrap();
        assert_eq!(rest[1], 0);
        stream.write_all(&[0xc0, 0x00]).unwrap();
        let mut pingresp = [0u8; 2];
        stream.read_exact(&mut pingresp).unwrap();
        assert_eq!(pingresp, [0xd0, 0x00]);
        drop(stream);

        // Graceful shutdown flushes volatile snapshot to the store beside
        // `persistence_file`, `./data/volatile.sqlite.mqttiumd.sqlite`.
        let pid = nix::unistd::Pid::from_raw(child.id() as i32);
        let _ = nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGINT);
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                assert!(
                    status.success(),
                    "run {run_idx} clean shutdown failed: {status}"
                );
                break;
            }
            assert!(
                Instant::now() < deadline,
                "run {run_idx} shutdown timed out"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    // The store carries its own suffix: a Mosquitto file of the name
    // `persistence_file` gives is never opened.
    assert!(data.join("volatile.sqlite.mqttiumd.sqlite").is_file());
    assert!(!data.join("volatile.sqlite").exists());
    assert!(dir.join("events.jsonl").is_file());
    assert!(
        dir.join("events.jsonl.previous").is_file(),
        "second startup with the same journal must rotate run 1 to .previous"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

/// A listener without `allow_anonymous` starts, as Mosquitto's does: its
/// anonymous clients are refused at CONNECT (`listeners_wire.rs`).
#[test]
fn explicit_listener_without_allow_anonymous_starts_closed() {
    let dir = temp_dir("implicit-anon");
    let conf = dir.join("mosquitto.conf");
    std::fs::write(
        &conf,
        "\
listener 0 127.0.0.1
persistence false
log_dest file ./events.jsonl
",
    )
    .unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
        .args(["check-config", conf.to_str().unwrap()])
        .output()
        .expect("check-config");
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let parsed: serde_json::Value = serde_json::from_slice(&out.stdout).expect("json");
    assert_eq!(parsed["ok"], true);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn persistence_false_ignores_existing_db_and_autosave_interval() {
    let dir = temp_dir("pf-existing");
    let data = dir.join("data");
    std::fs::create_dir_all(&data).unwrap();
    // The store `persistence_file existing.sqlite` names (its own suffix).
    let db_path = data.join("existing.sqlite.mqttiumd.sqlite");

    // Seed an existing database on disk with a retained message via a durable run.
    let seed_conf = dir.join("seed.conf");
    std::fs::write(
        &seed_conf,
        "\
listener 0 127.0.0.1
allow_anonymous true
persistence true
persistence_location ./data
persistence_file existing.sqlite
log_dest file ./seed-events.jsonl
",
    )
    .unwrap();
    {
        let mut child = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
            .args(["-c", seed_conf.to_str().unwrap()])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn seed broker");
        let mut reader = BufReader::new(child.stdout.take().unwrap());
        let mut line = String::new();
        assert!(reader.read_line(&mut line).unwrap() > 0);
        let addr: SocketAddr = line
            .strip_prefix("mqttiumd ready ")
            .unwrap()
            .split_whitespace()
            .next()
            .unwrap()
            .parse()
            .unwrap();
        let mut stream = TcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        // MQTT 5 CONNECT (client_id="seeder")
        stream
            .write_all(b"\x10\x13\x00\x04MQTT\x05\x02\x00\x3c\x00\x00\x06seeder")
            .unwrap();
        let mut hdr = [0u8; 2];
        stream.read_exact(&mut hdr).unwrap();
        let mut rest = vec![0u8; usize::from(hdr[1])];
        stream.read_exact(&mut rest).unwrap();
        // Retained QoS 1 PUBLISH to topic "disk/only", payload "old"
        // topic len=9 + "disk/only" (9) + packet_id (2) + props len (1) + "old" (3) = 17
        stream
            .write_all(b"\x33\x11\x00\x09disk/only\x00\x01\x00old")
            .unwrap();
        let mut puback = [0u8; 2];
        stream.read_exact(&mut puback).unwrap();
        assert_eq!(puback[0], 0x40);
        let mut pb = vec![0u8; usize::from(puback[1])];
        stream.read_exact(&mut pb).unwrap();
        drop(stream);

        let pid = nix::unistd::Pid::from_raw(child.id() as i32);
        let _ = nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGINT);
        assert!(child.wait().unwrap().success());
    }
    let db_bytes_before = std::fs::read(&db_path).expect("seed db bytes");
    let db_mtime_before = std::fs::metadata(&db_path).unwrap().modified().unwrap();

    // Now start with `persistence false` + `autosave_interval 1` pointing at the same
    // persistence_location/persistence_file. It MUST NOT load the retained message,
    // MUST NOT write snapshots, and MUST leave `existing.sqlite` byte-for-byte untouched.
    let volatile_conf = dir.join("volatile.conf");
    std::fs::write(
        &volatile_conf,
        "\
listener 0 127.0.0.1
allow_anonymous true
persistence false
autosave_interval 1
persistence_location ./data
persistence_file existing.sqlite
log_dest file ./events.jsonl
",
    )
    .unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
        .args(["-c", volatile_conf.to_str().unwrap()])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn persistence-false broker");
    let mut reader = BufReader::new(child.stdout.take().unwrap());
    let mut line = String::new();
    assert!(reader.read_line(&mut line).unwrap() > 0);
    assert!(
        line.contains("durability=none_in_memory_only"),
        "expected pure in-memory durability with persistence false + autosave: {line}"
    );
    let addr: SocketAddr = line
        .strip_prefix("mqttiumd ready ")
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap()
        .parse()
        .unwrap();

    // Subscribe to "disk/only" and verify NO retained message was loaded from disk.
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_millis(300)))
        .unwrap();
    stream
        .write_all(b"\x10\x13\x00\x04MQTT\x05\x02\x00\x3c\x00\x00\x06reader")
        .unwrap();
    let mut hdr = [0u8; 2];
    stream.read_exact(&mut hdr).unwrap();
    let mut rest = vec![0u8; usize::from(hdr[1])];
    stream.read_exact(&mut rest).unwrap();
    // SUBSCRIBE pkt_id=1, props=0, filter="disk/only", options=1 -> len = 2+1+2+9+1 = 15
    stream
        .write_all(b"\x82\x0f\x00\x01\x00\x00\x09disk/only\x01")
        .unwrap();
    stream.read_exact(&mut hdr).unwrap();
    assert_eq!(hdr[0], 0x90, "expected SUBACK");
    let mut suback = vec![0u8; usize::from(hdr[1])];
    stream.read_exact(&mut suback).unwrap();
    // Send PINGREQ and verify PINGRESP arrives with no intervening retained PUBLISH.
    stream.write_all(&[0xc0, 0x00]).unwrap();
    let mut pingresp = [0u8; 2];
    stream.read_exact(&mut pingresp).unwrap();
    assert_eq!(
        pingresp,
        [0xd0, 0x00],
        "existing DB retained message must not be resurrected under persistence false"
    );
    drop(stream);

    let pid = nix::unistd::Pid::from_raw(child.id() as i32);
    let _ = nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGINT);
    assert!(child.wait().unwrap().success());

    // Existing DB must be completely untouched and no snapshot events emitted.
    assert_eq!(std::fs::read(&db_path).unwrap(), db_bytes_before);
    assert_eq!(
        std::fs::metadata(&db_path).unwrap().modified().unwrap(),
        db_mtime_before
    );
    let events_text = std::fs::read_to_string(dir.join("events.jsonl")).unwrap();
    assert!(!events_text.contains("volatile_snapshot_saved"));
    assert!(!events_text.contains("volatile_snapshot_failed"));

    let _ = std::fs::remove_dir_all(&dir);
}

/// The checker reads a file; a launch needs an event journal, and a
/// database where the storage has one, which the command line may give
/// instead of the file. A valid file that names neither passes the check,
/// and the report says what the command line must still give
/// (`launch_requires`): the external audit of `47e1d12` found such a file
/// accepted by the checker and refused at launch, with no word of it in
/// the report.
#[test]
fn check_config_names_what_the_launch_still_needs_from_the_command_line() {
    let dir = temp_dir("launch-requires");
    let check = |name: &str, text: &str| -> serde_json::Value {
        let path = dir.join(name);
        std::fs::write(&path, text).unwrap();
        let out = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
            .args(["check-config", path.to_str().unwrap()])
            .output()
            .expect("run check-config");
        assert!(out.status.success(), "{name}");
        let report: serde_json::Value = serde_json::from_slice(&out.stdout).expect("json");
        assert_eq!(report["ok"], true, "{name}");
        report["launch_requires"].clone()
    };
    assert_eq!(
        check(
            "memory.conf",
            "listener 0 127.0.0.1\nallow_anonymous true\npersistence false\n"
        ),
        // No store and no log file: the journal goes to standard error, as
        // Mosquitto's log does without `log_dest`.
        serde_json::json!([])
    );
    // `persistence true` alone: the working directory, as Mosquitto.
    assert_eq!(
        check(
            "disk.conf",
            "listener 0 127.0.0.1\nallow_anonymous true\npersistence true\n"
        ),
        serde_json::json!([])
    );
    // A store mode of its own names no place: the launch gives it.
    assert_eq!(
        check(
            "durable.conf",
            "listener 0 127.0.0.1\nallow_anonymous true\nmqttiumd_storage_mode durable\n"
        ),
        serde_json::json!(["--db"])
    );
    assert_eq!(
        check(
            "complete.conf",
            "listener 0 127.0.0.1\nallow_anonymous true\npersistence false\nlog_dest file ./events.jsonl\n"
        ),
        serde_json::json!([])
    );

    // The launch agrees with the report: it starts with neither, its
    // journal on standard error.
    let conf = dir.join("memory.conf");
    let mut quiet = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
        .args(["-c", conf.to_str().unwrap()])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("launch without --events");
    let mut line = String::new();
    std::io::BufRead::read_line(
        &mut std::io::BufReader::new(quiet.stdout.take().unwrap()),
        &mut line,
    )
    .unwrap();
    let _ = quiet.kill();
    let _ = quiet.wait();
    assert!(line.starts_with("mqttiumd ready "), "{line:?}");
    let mut started = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
        .args(["-c", conf.to_str().unwrap(), "--events"])
        .arg(dir.join("journal.jsonl"))
        .stdout(std::process::Stdio::piped())
        .spawn()
        .expect("launch with --events");
    let mut line = String::new();
    std::io::BufRead::read_line(
        &mut std::io::BufReader::new(started.stdout.take().unwrap()),
        &mut line,
    )
    .unwrap();
    let _ = started.kill();
    let _ = started.wait();
    assert!(line.starts_with("mqttiumd ready "), "{line:?}");
    let _ = std::fs::remove_dir_all(&dir);
}

// --- L17 slice D ---

/// `check-config` on the listener shapes of real configurations: several
/// listeners, a bare listener, TLS without client certificate with
/// `tls_version`, and the refusals (the pinned-certificate listener with
/// another one, a TLS version below 1.2).
#[test]
fn check_config_listener_matrix() {
    let dir = temp_dir("listener-matrix");
    certificates::Authority::new(&dir).pair("s");
    let check = |name: &str, body: &str| -> serde_json::Value {
        let conf = dir.join(name);
        std::fs::write(&conf, body).unwrap();
        let out = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
            .args(["check-config", conf.to_str().unwrap()])
            .output()
            .expect("check-config");
        let parsed: serde_json::Value = serde_json::from_slice(&out.stdout).expect("json");
        assert_eq!(out.status.success(), parsed["ok"] == true, "{name}");
        parsed
    };
    let blocking = |report: &serde_json::Value| -> Vec<String> {
        report["directives"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|d| d["status"] == "blocking")
            .map(|d| d["directive"].as_str().unwrap().to_owned())
            .collect()
    };
    for (name, body) in [
        ("bare.conf", "listener 1883\nallow_anonymous true\n"),
        (
            "two.conf",
            "listener 1883\nallow_anonymous true\nlistener 8883\ncertfile s.crt\nkeyfile s.key\ncafile ca.crt\ntls_version tlsv1.2\n",
        ),
        (
            "scoped.conf",
            "per_listener_settings true\nlistener 1883 127.0.0.1\nallow_anonymous true\nlistener 1884 0.0.0.0\nallow_anonymous false\n",
        ),
        (
            "server-only.conf",
            "listener 8883\ncertfile s.crt\nkeyfile s.key\nrequire_certificate false\ntls_version tlsv1.3\n",
        ),
        (
            "localhost.conf",
            "listener 1883 localhost\nallow_anonymous true\n",
        ),
    ] {
        let report = check(name, body);
        assert_eq!(report["ok"], true, "{name}: {report}");
        assert!(blocking(&report).is_empty(), "{name}");
    }
    let tls11 = check(
        "tls11.conf",
        "listener 8883\ncertfile s.crt\nkeyfile s.key\ntls_version tlsv1.1\n",
    );
    assert_eq!(blocking(&tls11), ["tls_version"]);
    let pinned = check(
        "pinned-and-plain.conf",
        "listener 8883\ncertfile s.crt\nkeyfile s.key\ncafile ca.crt\nrequire_certificate true\nmqttiumd_identities ids.json\nlistener 1883 127.0.0.1\n",
    );
    assert_eq!(pinned["ok"], false);
    assert!(
        pinned["errors"].as_array().unwrap().iter().any(|e| e
            .as_str()
            .unwrap()
            .contains("cannot be combined with another listener")),
        "{pinned}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// `check-config` and `--test-config` load the files of the TLS listeners as
/// the start does: what it refuses they refuse, naming the listener, the
/// file and the cause, and the certificate that is out of its dates, which it
/// takes, they warn of.
#[test]
fn a_check_refuses_the_certificates_that_the_start_refuses() {
    let dir = temp_dir("certificates");
    let authority = certificates::Authority::new(&dir);
    authority.pair("server");
    authority.pair("other");
    authority.dated_pair("ended", "20200101000000Z", "20200301120000Z");
    authority.dated_pair("early", "20990102000000Z", "20990301000000Z");
    std::fs::write(dir.join("text.key"), "not a key\n").unwrap();
    std::fs::write(
        dir.join("identities.json"),
        format!(
            "{{\"version\":1,\"principals\":[{{\"name\":\"p\",\"certificates\":[\"{}\"],\"client_ids\":[\"c\"],\"publish\":[],\"subscribe\":[]}}]}}",
            "ab".repeat(32)
        ),
    )
    .unwrap();
    let elsewhere = dir.join("elsewhere");
    std::fs::create_dir(&elsewhere).unwrap();
    certificates::Authority::new(&elsewhere);
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
            .args(args)
            .stdin(Stdio::null())
            .output()
            .expect("mqttiumd")
    };
    let pinned = "require_certificate true\nmqttiumd_identities @/identities.json\n";
    let other_authority = format!("cafile @/elsewhere/ca.crt\n{pinned}");
    let own_authority = format!("cafile @/ca.crt\n{pinned}");
    // The pair, what else the listener has, and what must be said of it.
    let refused = [
        (
            "server.crt",
            "other.key",
            "",
            "keyfile",
            "server_certificate_key_mismatch",
        ),
        (
            "server.crt",
            "missing.key",
            "",
            "keyfile",
            "security_file_unavailable",
        ),
        (
            "server.crt",
            "text.key",
            "",
            "keyfile",
            "invalid_private_key",
        ),
        (
            "missing.crt",
            "server.key",
            "",
            "certfile",
            "security_file_unavailable",
        ),
        (
            "server.key",
            "server.key",
            "",
            "certfile",
            "invalid_certificate_file",
        ),
        (
            "server.crt",
            "server.key",
            other_authority.as_str(),
            "certfile",
            "server_certificate_chain_or_time",
        ),
        (
            "ended.crt",
            "ended.key",
            own_authority.as_str(),
            "certfile",
            "server_certificate_chain_or_time",
        ),
    ];
    let conf = |cert: &str, key: &str, more: &str| {
        let path = dir.join("mosquitto.conf");
        let body = format!("listener 0 127.0.0.1\ncertfile @/{cert}\nkeyfile @/{key}\n{more}");
        std::fs::write(&path, body.replace('@', dir.to_str().unwrap())).unwrap();
        path.to_str().unwrap().to_owned()
    };
    for (cert, key, more, directive, cause) in refused {
        let conf = conf(cert, key, more);
        let file = dir.join(if directive == "keyfile" { key } else { cert });
        let named = format!(
            "listener 0 (address 127.0.0.1): the start refuses `{directive} {}`: {cause}",
            file.display()
        );
        let checked = run(&["check-config", &conf]);
        let report: serde_json::Value = serde_json::from_slice(&checked.stdout).expect("json");
        assert!(
            !checked.status.success() && report["ok"] == false,
            "{cert} {key}: {report}"
        );
        assert_eq!(report["errors"], serde_json::json!([named]), "{cert} {key}");
        for (args, said) in [
            (&["-c", &conf, "--test-config"][..], named.as_str()),
            (&["-c", &conf][..], cause),
        ] {
            let ran = run(args);
            let text = String::from_utf8_lossy(&ran.stderr);
            assert!(
                !ran.status.success() && text.contains(said),
                "{args:?}: {text}"
            );
        }
    }
    for (name, said) in [
        ("server", None),
        ("ended", Some("expired on 2020-03-01")),
        ("early", Some("is not valid before 2099-01-02")),
    ] {
        let conf = conf(&format!("{name}.crt"), &format!("{name}.key"), "");
        let checked = run(&["check-config", &conf]);
        let report: serde_json::Value = serde_json::from_slice(&checked.stdout).expect("json");
        assert_eq!(report["ok"], true, "{name}: {report}");
        let warned = |text: &str| text.contains(&format!("{name}.crt` {}", said.unwrap_or("")));
        let warnings = report["warnings"].as_array().unwrap();
        let of_it = warnings
            .iter()
            .filter(|w| warned(w.as_str().unwrap()))
            .count();
        assert_eq!(of_it, usize::from(said.is_some()), "{name}: {report}");
        let tested = run(&["-c", &conf, "--test-config"]);
        let text = String::from_utf8_lossy(&tested.stderr);
        assert!(tested.status.success(), "{name}: {text}");
        assert_eq!(warned(&text), said.is_some(), "{name}: {text}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// The `check-config` row of `allow_anonymous false` says who can still
/// connect on the listeners it covers: the users of the password file,
/// the certificates of the pinned listener, or nobody where a listener
/// has neither a password file nor anonymous access.
#[test]
fn check_config_says_who_connects_without_anonymous_access() {
    let dir = temp_dir("anonymous-off");
    let passwd = dir.join("passwd");
    let zeros = format!("{}AA==", "A".repeat(84));
    std::fs::write(&passwd, format!("alice:$7$101${zeros}${zeros}\n")).unwrap();
    let row = |name: &str, body: &str| -> String {
        let conf = dir.join(name);
        std::fs::write(&conf, body).unwrap();
        let out = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
            .args(["check-config", conf.to_str().unwrap()])
            .output()
            .expect("check-config");
        let parsed: serde_json::Value = serde_json::from_slice(&out.stdout).expect("json");
        let rows: Vec<String> = parsed["directives"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|d| d["directive"] == "allow_anonymous")
            .map(|d| d["reason"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(rows.len(), 1, "{name}: {parsed}");
        rows[0].clone()
    };
    let passwords = row(
        "passwords.conf",
        &format!(
            "listener 1883\nallow_anonymous false\npassword_file {}\n",
            passwd.display()
        ),
    );
    assert!(
        passwords.contains("anonymous clients refused")
            && passwords.contains("users of the password file")
            && !passwords.contains("mTLS"),
        "{passwords}"
    );
    let pinned = row(
        "pinned.conf",
        "listener 8883\ncertfile s.crt\nkeyfile s.key\ncafile ca.crt\nrequire_certificate true\nmqttiumd_identities ids.json\nallow_anonymous false\n",
    );
    assert!(pinned.contains("pinned certificate"), "{pinned}");
    let nobody = row("nobody.conf", "listener 1883\nallow_anonymous false\n");
    assert!(
        nobody.contains("no client can connect") && !nobody.contains("mTLS"),
        "{nobody}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// One MQTT 3.1.1 packet read from `stream`: its first byte and body.
fn read_packet_311(stream: &mut TcpStream) -> (u8, Vec<u8>) {
    let mut first = [0u8; 1];
    stream.read_exact(&mut first).unwrap();
    let (mut len, mut shift) = (0usize, 0);
    loop {
        let mut b = [0u8; 1];
        stream.read_exact(&mut b).unwrap();
        len |= usize::from(b[0] & 0x7f) << shift;
        shift += 7;
        if b[0] & 0x80 == 0 {
            break;
        }
    }
    let mut body = vec![0; len];
    stream.read_exact(&mut body).unwrap();
    (first[0], body)
}

/// An MQTT 3.1.1 client of ClientID `id` connected to `addr`.
fn client_311(addr: SocketAddr, id: &str) -> TcpStream {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut body = b"\x00\x04MQTT\x04\x02\x00\x3c".to_vec();
    body.extend_from_slice(&u16::try_from(id.len()).unwrap().to_be_bytes());
    body.extend_from_slice(id.as_bytes());
    let mut packet = vec![0x10, u8::try_from(body.len()).unwrap()];
    packet.extend_from_slice(&body);
    stream.write_all(&packet).unwrap();
    assert_eq!(read_packet_311(&mut stream), (0x20, vec![0, 0]), "CONNACK");
    stream
}

/// An ordinary configuration that names no store starts unmodified, as
/// Mosquitto 2.1.4 starts it: without a `persistence` line (Mosquitto's
/// default, `persistence false`: the store in memory, no file), and with
/// `persistence true` but no `persistence_location` (the store in the
/// working directory, `mqttiumd.sqlite`, as in a location; a Mosquitto
/// database found there is reported and not read). `check-config` asks
/// for nothing more at launch; each serves a QoS 1 subscription.
#[test]
fn a_configuration_naming_no_store_starts_as_mosquittos_does() {
    for (name, body, store) in [
        (
            "no-persistence-line",
            "listener 0 127.0.0.1\nallow_anonymous true\n",
            None,
        ),
        (
            "persistence-without-location",
            "listener 0 127.0.0.1\nallow_anonymous true\npersistence true\n",
            Some("mqttiumd.sqlite"),
        ),
    ] {
        let dir = temp_dir(name);
        let conf = dir.join("mosquitto.conf");
        std::fs::write(&conf, body).unwrap();
        // A Mosquitto database where Mosquitto would read it.
        std::fs::write(dir.join("mosquitto.db"), b"not ours").unwrap();
        let out = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
            .current_dir(&dir)
            .args(["check-config", "mosquitto.conf"])
            .output()
            .expect("check-config");
        let parsed: serde_json::Value = serde_json::from_slice(&out.stdout).expect("json");
        assert_eq!(parsed["ok"], true, "{name}: {parsed}");
        assert_eq!(
            parsed["launch_requires"],
            serde_json::json!([]),
            "{name}: {parsed}"
        );
        let mut child = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
            .current_dir(&dir)
            .args(["-c", "mosquitto.conf"])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn mqttiumd -c");
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        let ready = line.strip_prefix("mqttiumd ready ");
        if ready.is_none() {
            let _ = child.kill();
            let mut stderr = String::new();
            child
                .stderr
                .take()
                .unwrap()
                .read_to_string(&mut stderr)
                .unwrap();
            let _ = child.wait();
            panic!("{name}: did not start: {line:?} {stderr}");
        }
        let addr: SocketAddr = ready
            .unwrap()
            .split_whitespace()
            .next()
            .unwrap()
            .parse()
            .unwrap();
        let mut sub = client_311(addr, "sub");
        sub.write_all(b"\x82\x06\x00\x01\x00\x01t\x01").unwrap();
        assert_eq!(read_packet_311(&mut sub).0, 0x90, "{name}: SUBACK");
        let mut publisher = client_311(addr, "pub");
        publisher
            .write_all(b"\x32\x0a\x00\x01t\x00\x07hello")
            .unwrap();
        assert_eq!(read_packet_311(&mut publisher).0, 0x40, "{name}: PUBACK");
        let (first, body) = read_packet_311(&mut sub);
        assert_eq!(first & 0xf0, 0x30, "{name}: PUBLISH");
        assert!(body.ends_with(b"hello"), "{name}");
        let pid = nix::unistd::Pid::from_raw(child.id() as i32);
        let _ = nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGINT);
        assert!(child.wait().unwrap().success(), "{name}: clean stop");
        let mut stderr = String::new();
        child
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut stderr)
            .unwrap();
        let stores: Vec<String> = std::fs::read_dir(&dir)
            .unwrap()
            .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
            .filter(|file| file.ends_with(".sqlite"))
            .collect();
        match store {
            None => {
                assert!(stores.is_empty(), "{name}: a store file: {stores:?}");
                assert!(stderr.contains("store: volatile"), "{name}: {stderr}");
            }
            Some(file) => {
                assert_eq!(stores, [file], "{name}");
                assert!(stderr.contains(file), "{name}: {stderr}");
                assert!(
                    stderr.contains("Mosquitto database was found"),
                    "{name}: {stderr}"
                );
            }
        }
        assert_eq!(
            std::fs::read(dir.join("mosquitto.db")).unwrap(),
            b"not ours",
            "{name}: the Mosquitto database was touched"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
