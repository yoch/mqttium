//! The configuration files that the reader takes or refuses.
use super::*;
use crate::runtime::Limits;
use std::sync::atomic::{AtomicU64, Ordering};

static SEQ: AtomicU64 = AtomicU64::new(0);

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-cfg-{name}-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    fs::create_dir_all(&dir).unwrap();
    dir
}

/// `mqttiumd_io_threads 0` selects the single-owner mode, as
/// `--io-threads 0` does.
#[test]
fn io_threads_zero_is_the_single_owner_mode() {
    let dir = temp_dir("io-threads-zero");
    let conf = dir.join("mosquitto.conf");
    fs::write(
        &conf,
        "listener 1884 127.0.0.1\nallow_anonymous true\nmqttiumd_io_threads 0\n",
    )
    .unwrap();
    let (report, parsed) = check_file(&conf).unwrap();
    assert!(report.ok, "unexpected errors: {:?}", report.errors);
    assert_eq!(parsed.unwrap().io_threads, Some(0));
    fs::write(
        &conf,
        "listener 1884 127.0.0.1\nallow_anonymous true\nmqttiumd_io_threads 33\n",
    )
    .unwrap();
    let (report, _) = check_file(&conf).unwrap();
    assert!(!report.ok);
}

#[test]
fn valid_loopback_mosquitto_conf_parses_with_explicit_classifications() {
    let dir = temp_dir("valid-loopback");
    let conf = dir.join("mosquitto.conf");
    fs::write(
        &conf,
        "\
         # Loopback Mosquitto profile
listener 1884 127.0.0.1
protocol mqtt
allow_anonymous true
max_connections 512
persistence true
persistence_location ./data
persistence_file broker.sqlite
autosave_interval 30
log_dest file ./events.jsonl
log_type notice
mqttiumd_io_threads 4
",
    )
    .unwrap();
    let (report, parsed) = check_file(&conf).unwrap();
    assert!(report.ok, "unexpected errors: {:?}", report.errors);
    let parsed = parsed.unwrap();
    assert_eq!(parsed.listeners.len(), 1);
    assert_eq!(parsed.listeners[0].port, 1884);
    assert_eq!(
        parsed.listeners[0].bind,
        BindTo::Address("127.0.0.1".parse().unwrap())
    );
    assert_eq!(parsed.connections, Some(512));
    assert_eq!(parsed.storage_mode, StorageMode::Durable);
    // `persistence_file` names Mosquitto's file: the store adds a suffix.
    assert_eq!(
        parsed.db.unwrap(),
        dir.join("./data/broker.sqlite.mqttiumd.sqlite")
    );
    assert_eq!(parsed.events.unwrap(), dir.join("./events.jsonl"));
    assert_eq!(parsed.event_level, Level::Ops);
    assert_eq!(parsed.io_threads, Some(4));
    assert!(
        report
            .reports
            .iter()
            .any(|r| r.directive == "persistence" && r.status == DirectiveStatus::Translated)
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn unknown_and_unsafe_directives_block_without_silent_degradation() {
    let dir = temp_dir("blocking");

    // 1. Unknown directives (CFG-001), including removed options.
    let unknown = dir.join("unknown.conf");
    fs::write(
        &unknown,
        "listener 1883 127.0.0.1\nallow_anonymous true\nfrobnicate 1\nmqttiumd_delivery_shards 2\n",
    )
    .unwrap();
    let (rep, parsed) = check_file(&unknown).unwrap();
    assert!(!rep.ok);
    assert!(parsed.is_none());
    assert!(
        rep.reports
            .iter()
            .any(|r| r.directive == "frobnicate" && r.status == DirectiveStatus::Blocking)
    );
    assert!(rep.reports.iter().any(|r| {
        r.directive == "mqttiumd_delivery_shards" && r.status == DirectiveStatus::Blocking
    }));

    // Every line of a bridge is said to be one, not only its first.
    let bridge = dir.join("bridge.conf");
    let lines = "connection up\naddress 192.0.2.1\ntopic # both 0\nremote_username u\nremote_password p\ncleansession true\ntry_private true\nbridge_attempt_unsubscribe false\n";
    fs::write(&bridge, lines).unwrap();
    let (rep, _) = check_file(&bridge).unwrap();
    let said: Vec<_> = rep.reports.iter().map(|r| r.reason.as_str()).collect();
    assert_eq!(said.len(), lines.lines().count());
    assert!(
        said.iter().all(|reason| reason.contains("bridging")),
        "{said:?}"
    );

    // 2. A password file that cannot be read refuses the configuration;
    // several listeners are not refused.
    let multi = dir.join("multi.conf");
    fs::write(
        &multi,
        "listener 1883 127.0.0.1\nlistener 1884 127.0.0.1\npassword_file /etc/pw\n",
    )
    .unwrap();
    let (rep, parsed) = check_file(&multi).unwrap();
    assert!(!rep.ok);
    assert!(parsed.is_none());
    assert!(
        rep.reports
            .iter()
            .all(|r| r.directive != "listener" || r.status != DirectiveStatus::Blocking)
    );

    // 7. Contradictions with `persistence false` are refused.
    for (name, body) in [
        (
            "pf_durable.conf",
            "listener 1883 127.0.0.1\nallow_anonymous true\npersistence false\nmqttiumd_storage_mode durable\n",
        ),
        (
            "pf_snap.conf",
            "listener 1883 127.0.0.1\nallow_anonymous true\npersistence false\nmqttiumd_snapshot_interval 15\n",
        ),
        (
            "pf_existing.conf",
            "listener 1883 127.0.0.1\nallow_anonymous true\npersistence false\nmqttiumd_existing_db true\n",
        ),
    ] {
        let p = dir.join(name);
        fs::write(&p, body).unwrap();
        let (rep, parsed) = check_file(&p).unwrap();
        assert!(!rep.ok, "{name} must be refused");
        assert!(parsed.is_none());
    }

    let _ = fs::remove_dir_all(&dir);
}

/// `log_type` says what is written. That nothing goes on without its
/// record is asked by `mqttiumd_event_level audit` alone, wherever the
/// two stand.
#[test]
fn log_type_asks_for_the_detail_and_the_native_level_for_the_guarantee() {
    let dir = temp_dir("log-type");
    let conf = dir.join("mosquitto.conf");
    for (lines, level) in [
        ("log_type notice", Level::Ops),
        ("log_type debug", Level::Detail),
        ("log_type all", Level::Detail),
        ("log_type all\nlog_type error", Level::Detail),
        ("log_type error\nlog_type all", Level::Detail),
        ("mqttiumd_event_level audit", Level::Audit),
        ("mqttiumd_event_level audit\nlog_type all", Level::Audit),
        ("log_type all\nmqttiumd_event_level audit", Level::Audit),
        ("mqttiumd_event_level audit\nlog_type error", Level::Audit),
    ] {
        let text = format!("listener 1884 127.0.0.1\nallow_anonymous true\n{lines}\n");
        fs::write(&conf, text).unwrap();
        let (report, parsed) = check_file(&conf).unwrap();
        assert!(report.ok, "{lines}: {report:?}");
        assert_eq!(parsed.unwrap().event_level, level, "{lines}");
    }
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn persistence_false_ignores_autosave_interval_and_requires_no_db_path() {
    let dir = temp_dir("pf-autosave");
    let conf = dir.join("mosquitto.conf");
    fs::write(
        &conf,
        "\
         listener 1886 127.0.0.1
allow_anonymous true
persistence false
autosave_interval 30
log_dest file ./events.jsonl
",
    )
    .unwrap();
    let (rep, parsed) = check_file(&conf).unwrap();
    assert!(rep.ok, "errors: {:?}", rep.errors);
    let parsed = parsed.unwrap();
    assert_eq!(
        parsed.storage_mode,
        StorageMode::Volatile {
            snapshot_interval: None
        }
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn include_dir_loads_conf_files_in_lexicographical_order_and_volatile_mode_translates() {
    let dir = temp_dir("include");
    let inc = dir.join("conf.d");
    fs::create_dir_all(&inc).unwrap();
    fs::write(
        inc.join("01-base.conf"),
        "mqttiumd_storage_mode volatile\nautosave_interval 15\n",
    )
    .unwrap();
    fs::write(
        inc.join("02-net.conf"),
        "listener 1885 127.0.0.1\nallow_anonymous true\n",
    )
    .unwrap();
    fs::write(inc.join("ignored.txt"), "not a conf file\n").unwrap();
    let main = dir.join("main.conf");
    fs::write(
        &main,
        "include_dir conf.d\nmqttiumd_db ./state.sqlite\nmqttiumd_events ./ev.jsonl\n",
    )
    .unwrap();
    let (rep, parsed) = check_file(&main).unwrap();
    assert!(rep.ok, "errors: {:?}", rep.errors);
    let parsed = parsed.unwrap();
    assert_eq!(parsed.listeners[0].port, 1885);
    assert_eq!(
        parsed.storage_mode,
        StorageMode::Volatile {
            snapshot_interval: Some(Duration::from_secs(15))
        }
    );
    let _ = fs::remove_dir_all(&dir);
}

// --- L17 slice E ---

fn statuses(report: &ConfigReport) -> Vec<(String, DirectiveStatus)> {
    report
        .reports
        .iter()
        .map(|r| (r.directive.clone(), r.status))
        .collect()
}

fn check(dir: &Path, name: &str, body: &str) -> (ConfigReport, Option<ParsedConfig>) {
    let conf = dir.join(name);
    fs::write(&conf, body).unwrap();
    check_file(&conf).unwrap()
}

/// `log_timestamp` decides whether journal records carry `time` (on
/// without it, as in Mosquitto); `log_timestamp_format` is accepted and
/// not applied, and the start says that the time stays RFC 3339 UTC.
#[test]
fn log_timestamp_is_applied_and_its_format_is_not() {
    let dir = temp_dir("log-timestamp");
    for (directive, carried) in [
        ("", true),
        ("log_timestamp true\n", true),
        ("log_timestamp false\n", false),
    ] {
        let (report, parsed) = check(
            &dir,
            "m.conf",
            &format!(
                "listener 1883 127.0.0.1\nallow_anonymous true\n{directive}log_timestamp_format %Y-%m-%dT%H:%M:%S\n"
            ),
        );
        assert!(report.ok, "{:?}", report.errors);
        assert_eq!(
            parsed.unwrap().settings.log_timestamp,
            carried,
            "{directive:?}"
        );
        let format = report
            .reports
            .iter()
            .find(|r| r.directive == "log_timestamp_format")
            .unwrap();
        assert_eq!(format.status, DirectiveStatus::Translated);
        assert!(report.warnings.iter().any(|w| w.contains("not applied")));
        assert!(
            format.reason.contains("not applied") && format.reason.contains("RFC 3339 UTC"),
            "{}",
            format.reason
        );
    }
    let _ = fs::remove_dir_all(&dir);
}

/// Every directive of the common files has a status; none blocks.
#[test]
fn the_common_directives_start_with_their_status() {
    let dir = temp_dir("common-directives");
    let (report, parsed) = check(
        &dir,
        "m.conf",
        &format!(
            "listener 1883 127.0.0.1\nallow_anonymous true\npid_file {d}/m.pid\nlog_dest stdout\nlog_dest stderr\nlog_dest syslog\nlog_facility 5\nlog_timestamp true\nlog_timestamp_format %Y-%m-%dT%H:%M:%S\nconnection_messages false\nsys_interval 10\nmax_queued_messages 3\nmax_queued_bytes 0\ncheck_retain_source false\nmax_inflight_messages 20\nmessage_size_limit 65536\nmax_packet_size 65536\nlog_type all\n",
            d = dir.display()
        ),
    );
    assert!(report.ok, "{:?} {:?}", report.errors, statuses(&report));
    use DirectiveStatus::{Equivalent, Translated};
    let expected = [
        ("pid_file", Equivalent),
        ("log_dest", Translated),
        ("log_facility", Equivalent),
        ("log_timestamp", Translated),
        ("log_timestamp_format", Translated),
        ("connection_messages", Equivalent),
        ("sys_interval", Translated),
        ("max_queued_messages", Equivalent),
        ("max_queued_bytes", Equivalent),
        ("check_retain_source", Equivalent),
        ("max_inflight_messages", Translated),
        ("message_size_limit", Translated),
        ("max_packet_size", Equivalent),
    ];
    let got = statuses(&report);
    for (directive, status) in expected {
        assert!(
            got.iter().any(|(d, s)| d == directive && *s == status),
            "{directive}: {got:?}"
        );
    }
    let parsed = parsed.unwrap();
    assert_eq!(
        parsed.sinks,
        [
            Target::Stdout,
            Target::Stderr,
            Target::syslog(FACILITY_LOCAL0 + 5)
        ]
    );
    let settings = &parsed.settings;
    assert_eq!(settings.pid_file, Some(dir.join("m.pid")));
    assert!(!settings.connection_messages);
    assert_eq!(settings.max_queued_messages, 3);
    assert!(!settings.check_retain_source);
    assert_eq!(settings.capacities.exchanges, Some(20));
    assert_eq!(settings.message_size_limit, Some(65_536));
    assert_eq!(settings.max_packet_size, Some(65_536));
    // No store and no file named: the journal goes to the sinks.
    assert_eq!(parsed.journal_file(), None);
    let _ = fs::remove_dir_all(&dir);
}

/// A line of an ordinary file that asks for what this broker does starts
/// it. One that changes nothing though it asks for something is said at
/// the start; one that asks for what the broker does not do is refused
/// with its reason.
#[test]
fn a_line_that_asks_for_what_the_broker_does_is_accepted() {
    use DirectiveStatus::{Blocking, Equivalent, Translated};
    let dir = temp_dir("lines-already-true");
    for (line, status, reason) in [
        ("set_tcp_nodelay true", Equivalent, "on every connection"),
        ("set_tcp_nodelay 1", Equivalent, "on every connection"),
        ("set_tcp_nodelay false", Translated, "all the same"),
        ("set_tcp_nodelay yes", Blocking, "`true` or `false`"),
        ("queue_qos0_messages false", Equivalent, "is not kept"),
        (
            "queue_qos0_messages true",
            Blocking,
            "keeps no QoS 0 message",
        ),
        ("queue_qos0_messages 1", Blocking, "keeps no QoS 0 message"),
        ("allow_duplicate_messages 0", Equivalent, "one copy"),
        ("allow_duplicate_messages true", Translated, "all the same"),
        ("upgrade_outgoing_qos false", Equivalent, "the lower of"),
        ("upgrade_outgoing_qos true", Blocking, "the lower of"),
        ("use_username_as_clientid false", Equivalent, "ClientID"),
        ("use_username_as_clientid true", Blocking, "ClientID"),
        ("autosave_on_changes false", Equivalent, "not counted"),
        (
            "autosave_on_changes true",
            Translated,
            "before it is acknowledged",
        ),
        (
            "disable_client_cert_date_checks false",
            Equivalent,
            "are checked",
        ),
        (
            "disable_client_cert_date_checks true",
            Blocking,
            "always checks",
        ),
        ("enable_control_api false", Equivalent, "no `$CONTROL`"),
        ("enable_control_api true", Blocking, "no `$CONTROL`"),
        ("proxy_protocol_v2_require_tls false", Equivalent, "PROXY"),
        ("proxy_protocol_v2_require_tls true", Blocking, "PROXY"),
        ("max_inflight_bytes 0", Equivalent, "no such bound"),
        (
            "max_inflight_bytes 1000",
            Blocking,
            "`max_inflight_messages`",
        ),
        ("max_inflight_bytes many", Blocking, "number of bytes"),
        ("memory_limit 0", Equivalent, "no such bound"),
        ("memory_limit 1000000", Blocking, "whole memory"),
        ("max_topic_alias 0", Equivalent, "Topic Alias Maximum 0"),
        ("max_topic_alias 10", Equivalent, "Topic Alias Maximum 10"),
        ("max_topic_alias 65536", Blocking, "0..=65535"),
        ("max_topic_alias_broker 0", Equivalent, "without an alias"),
        ("max_topic_alias_broker 10", Translated, "without an alias"),
        ("packet_buffer_size 4096", Translated, "4096 bytes"),
        ("packet_buffer_size 255", Blocking, "256..=65535"),
        ("websockets_log_level 0", Translated, "`log_type`"),
        ("retry_interval 20", Translated, "as in Mosquitto 2.1"),
        ("dhparamfile dh.pem", Translated, "as in Mosquitto 2.1"),
        ("crlfile crl.pem", Translated, "no client certificate"),
        ("capath certs", Translated, "no client certificate"),
        (
            "require_certificate false",
            Equivalent,
            "no client certificate",
        ),
        ("log_type subscribe", Translated, "names a subscription"),
        ("log_type unsubscribe", Translated, "names a subscription"),
        ("log_type websockets", Translated, "as all the others"),
        ("log_type none", Equivalent, "no journal"),
        ("log_type internal", Blocking, "unsupported log_type"),
        (
            "retained_persistence maybe",
            Blocking,
            "retained_persistence expects",
        ),
    ] {
        let (report, parsed) = check(
            &dir,
            "m.conf",
            &format!("listener 1883 127.0.0.1\nallow_anonymous true\n{line}\n"),
        );
        assert_eq!(report.ok, status != Blocking, "{line}: {:?}", report.errors);
        assert_eq!(parsed.is_some(), report.ok, "{line}");
        let name = line.split(' ').next().unwrap();
        let got = report.reports.iter().find(|r| r.directive == name).unwrap();
        assert_eq!(got.status, status, "{line}: {}", got.reason);
        assert!(got.reason.contains(reason), "{line}: {}", got.reason);
        assert_eq!(
            report
                .warnings
                .iter()
                .any(|w| w.contains(name) || w.contains(line)),
            status == Translated,
            "{line}: {:?}",
            report.warnings
        );
    }
    let _ = fs::remove_dir_all(&dir);
}

/// `crlfile` and `capath` serve to check client certificates: a listener
/// that asks for them would lose their effect, and is refused.
#[test]
fn a_list_of_revoked_certificates_is_never_passed_over() {
    let dir = temp_dir("revoked-certificates");
    for line in ["crlfile crl.pem", "capath certs"] {
        let name = line.split(' ').next().unwrap();
        let named = |texts: &[String]| texts.iter().any(|text| text.contains(name));
        let tls = "listener 8883 127.0.0.1\nallow_anonymous true\ncertfile s.pem\nkeyfile k.pem\n";
        let (report, _) = check(&dir, "m.conf", &format!("{tls}{line}\n"));
        assert!(report.ok && named(&report.warnings), "{:?}", report.errors);
        let pinned = "listener 8883 127.0.0.1\ncertfile s.pem\nkeyfile k.pem\ncafile ca.pem\nrequire_certificate true\nmqttiumd_identities ids.json\n";
        for body in [
            format!("{pinned}{line}\n"),
            pinned.replace("certfile", &format!("{line}\ncertfile")),
            // It would belong to no listener.
            format!("{line}\nlistener 1883 127.0.0.1\n"),
        ] {
            let (report, parsed) = check(&dir, "m.conf", &body);
            assert!(parsed.is_none() && named(&report.errors), "{body}");
        }
    }
    let _ = fs::remove_dir_all(&dir);
}

/// `log_type none` takes back what the lines above it ask for; one below
/// it asks again. The destinations are left as written.
#[test]
fn log_type_none_takes_back_the_lines_above_it() {
    let own = "listener 1883\nlog_dest stdout\n";
    for (lines, none, level) in [
        ("log_type none\n", true, None),
        ("log_type all\nlog_type none\n", true, None),
        (
            "log_type all\nlog_type none\nlog_type error\n",
            false,
            Some(Level::Ops),
        ),
        (
            "log_type none\nlog_type subscribe\n",
            false,
            Some(Level::Ops),
        ),
        (
            "log_type none\nlog_type debug\n",
            false,
            Some(Level::Detail),
        ),
        (
            "mqttiumd_event_level audit\nlog_type none\nlog_type all\n",
            false,
            Some(Level::Audit),
        ),
    ] {
        let parsed = accepted("log-type-none", &format!("{own}{lines}"));
        assert_eq!(parsed.settings.log_type_none, none, "{lines}");
        assert_eq!(parsed.sinks, [Target::Stdout], "{lines}");
        if let Some(level) = level {
            assert_eq!(parsed.event_level, level, "{lines}");
        }
    }
}

/// `socket_domain` leaves a listener the addresses of one family. An
/// address of the other one is refused, as is a line that no listener
/// started here would read; a broker without a listener of its own serves
/// both loopback addresses all the same, as Mosquitto does.
#[test]
fn a_listener_binds_one_family() {
    let bind = |lines: &str| accepted("family", lines).listeners[0].bind.clone();
    let at = |ip: &str| BindTo::Address(ip.parse().unwrap());
    let host = |family| BindTo::Host("localhost".to_owned(), Some(family));
    assert_eq!(bind("listener 1884\nsocket_domain ipv4\n"), at("0.0.0.0"));
    assert_eq!(bind("listener 1884\nsocket_domain ipv6\n"), at("::"));
    assert_eq!(bind("socket_domain ipv6\nport 1884\n"), at("::"));
    assert_eq!(
        bind("listener 1884 localhost\nsocket_domain ipv4\n"),
        host(Family::Ipv4)
    );
    assert_eq!(
        bind("listener 1884 127.0.0.1\nsocket_domain ipv4\n"),
        at("127.0.0.1")
    );
    let (report, parsed) = parse("family-local", "socket_domain ipv4\n");
    assert_eq!(parsed.unwrap().listeners[0].bind, BindTo::Loopback);
    assert!(
        report.warnings[0].contains("no effect"),
        "{:?}",
        report.warnings
    );
    for (lines, why) in [
        (
            "listener 1884 127.0.0.1\nsocket_domain ipv6\n",
            "its address is",
        ),
        (
            "socket_domain ipv4\nlistener 1884\n",
            "applies to no listener",
        ),
    ] {
        let report = refused("family-refused", lines);
        assert!(
            report.errors.iter().any(|e| e.contains(why)),
            "{:?}",
            report.errors
        );
    }
    refused("family-unknown", "listener 1884\nsocket_domain unix\n");
}

/// `log_type subscribe` keeps the level that another line asks for,
/// before it or after it.
#[test]
fn log_type_subscribe_lowers_no_level() {
    let dir = temp_dir("log-type-subscribe");
    for (lines, level) in [
        ("log_type subscribe\n", Level::Ops),
        ("log_type debug\nlog_type subscribe\n", Level::Detail),
        ("log_type unsubscribe\nlog_type all\n", Level::Detail),
    ] {
        let (_, parsed) = check(
            &dir,
            "m.conf",
            &format!("listener 1883 127.0.0.1\nallow_anonymous true\n{lines}"),
        );
        assert_eq!(parsed.unwrap().event_level, level, "{lines:?}");
    }
    let _ = fs::remove_dir_all(&dir);
}

/// `retained_persistence` is another name of `persistence`: the last of
/// the two lines decides.
#[test]
fn retained_persistence_is_persistence() {
    let dir = temp_dir("retained-persistence");
    for (lines, durable) in [
        ("retained_persistence true\n", true),
        ("retained_persistence false\n", false),
        ("persistence false\nretained_persistence true\n", true),
        ("retained_persistence true\npersistence false\n", false),
    ] {
        let (report, parsed) = check(
            &dir,
            "m.conf",
            &format!(
                "listener 1883 127.0.0.1\nallow_anonymous true\npersistence_location {}\n{lines}",
                dir.display()
            ),
        );
        assert!(report.ok, "{lines:?}: {:?}", report.errors);
        assert_eq!(
            parsed.unwrap().storage_mode == StorageMode::Durable,
            durable,
            "{lines:?}"
        );
    }
    let _ = fs::remove_dir_all(&dir);
}

/// `max_connections` belongs to the listener it follows (a listener
/// setting in Mosquitto); the broker's bound is their sum.
#[test]
fn max_connections_is_a_listener_setting() {
    let dir = temp_dir("max-connections");
    let (report, parsed) = check(
        &dir,
        "m.conf",
        "listener 1883 127.0.0.1\nmax_connections 5\nallow_anonymous true\n",
    );
    assert!(report.ok, "{:?}", statuses(&report));
    let parsed = parsed.unwrap();
    assert_eq!(parsed.listeners[0].max_connections, Some(5));
    assert_eq!(parsed.connections, Some(5));
    let (_, parsed) = check(
        &dir,
        "n.conf",
        "listener 1883 127.0.0.1\nallow_anonymous true\n",
    );
    assert_eq!(parsed.unwrap().listeners[0].max_connections, None);
    let _ = fs::remove_dir_all(&dir);
}

/// `protocol websockets` and `websockets_origin` belong to the listener
/// they follow; the size of a request is one for all.
#[test]
fn a_websocket_listener_asks_what_its_lines_say() {
    let dir = temp_dir("websockets");
    let start = "listener 1883 127.0.0.1\nallow_anonymous true\n";
    let websocket = |lines: &str| {
        let (report, parsed) = check(&dir, "w.conf", &format!("{start}{lines}"));
        assert!(report.ok, "{lines}: {:?}", statuses(&report));
        let listeners = parsed.unwrap().listeners;
        let asked = listeners.into_iter().map(|listener| listener.websocket);
        (asked.collect::<Vec<_>>(), report)
    };
    let asks = |request_bytes, origins: &[&str]| {
        Some(WebSocket {
            request_bytes,
            origins: origins.iter().map(|&origin| origin.to_owned()).collect(),
        })
    };
    assert_eq!(websocket("").0, [None]);
    assert_eq!(websocket("protocol mqtt\n").0, [None]);
    assert_eq!(websocket("protocol websockets\n").0, [asks(4_096, &[])]);
    // The origins may come first, and the size from any place in the file.
    let (asked, _) = websocket(
        "websockets_origin https://a\nprotocol websockets\nwebsockets_origin https://b:8443\n\
         listener 1884\nprotocol websockets\nlistener 1885\nwebsockets_headers_size 65535\n",
    );
    let both = asks(65_535, &["https://a", "https://b:8443"]);
    assert_eq!(asked, [both, asks(65_535, &[]), None]);
    assert_eq!(
        websocket("protocol websockets\npacket_buffer_size 256\n")
            .1
            .warnings,
        [""; 0]
    );
    let (asked, report) = websocket("websockets_origin https://a\npacket_buffer_size 256\n");
    assert_eq!(asked, [None]);
    let mut lines = report.reports.iter();
    let origin = lines.find(|r| r.directive == "websockets_origin");
    assert!(origin.unwrap().reason.contains("no effect"), "{origin:?}");
    let [origin, size] = &report.warnings[..] else {
        panic!("{:?}", report.warnings);
    };
    assert!(origin.starts_with("websockets_origin https://a: no effect"));
    assert!(size.starts_with("packet_buffer_size 256: no listener"));
    for (line, why) in [
        ("protocol mqtt-sn", "`mqtt` or `websockets`"),
        ("packet_buffer_size 255", "256..=65535"),
        (
            "websockets_headers_size 65536",
            "websockets_headers_size must",
        ),
        ("http_dir /srv", "web server"),
    ] {
        let (report, _) = check(&dir, "x.conf", &format!("{start}{line}\n"));
        assert!(!report.ok, "{line}");
        let last = report.reports.last().unwrap();
        assert_eq!(last.status, DirectiveStatus::Blocking, "{line}");
        assert!(last.reason.contains(why), "{line}: {}", last.reason);
    }
    let _ = fs::remove_dir_all(&dir);
}

/// `protocol http_api` is the web page of Mosquitto's own state, which its
/// Docker image opens on port 9883: the listener is not opened, the start
/// says so, and the others serve.
#[test]
fn a_listener_of_the_web_page_is_not_opened() {
    let dir = temp_dir("web-page");
    let mqtt = "listener 1883\nallow_anonymous true\n";
    for (lines, port) in [
        // The file of the image of Mosquitto 2.1.
        (
            "listener 9883\nprotocol http_api\nhttp_dir /usr/share/mosquitto/dashboard\n",
            9883,
        ),
        // In the other order, with files that nobody reads.
        (
            "listener 9884 127.0.0.1\nhttp_dir /srv\ncertfile /absent\nkeyfile /absent\nprotocol http_api\n",
            9884,
        ),
    ] {
        for text in [format!("{mqtt}{lines}"), format!("{lines}{mqtt}")] {
            let (report, parsed) = check(&dir, "page.conf", &text);
            assert!(report.ok, "{text}: {report:?}");
            let served: Vec<u16> = parsed.unwrap().listeners.iter().map(|on| on.port).collect();
            assert_eq!(served, [1883], "{text}");
            let [warning] = &report.warnings[..] else {
                panic!("{text}: {:?}", report.warnings);
            };
            assert!(
                warning.starts_with(&format!("listener {port} (")),
                "{warning}"
            );
            assert!(warning.contains("is not opened"), "{warning}");
            for directive in ["listener", "http_dir"] {
                let line = report
                    .reports
                    .iter()
                    .rfind(|r| r.directive == directive && r.reason.contains("not opened"));
                let line = line.unwrap_or_else(|| panic!("{directive}: {report:?}"));
                assert_eq!(line.status, DirectiveStatus::Translated);
            }
        }
    }
    // The last `protocol` of a listener is its own.
    let (report, parsed) = check(
        &dir,
        "page.conf",
        &format!("{mqtt}protocol http_api\nprotocol mqtt\n"),
    );
    assert!(report.ok && report.warnings.is_empty(), "{report:?}");
    assert_eq!(parsed.unwrap().listeners.len(), 1);
    // Nobody could connect; and the files of a listener that serves MQTT
    // are asked of a web server.
    for (text, why) in [
        (
            "listener 9883\nprotocol http_api\n".to_owned(),
            "no listener serves MQTT",
        ),
        ("protocol http_api\n".to_owned(), "no listener serves MQTT"),
        (
            format!("protocol http_api\n{mqtt}"),
            "applies to no listener",
        ),
    ] {
        let (report, parsed) = check(&dir, "page.conf", &text);
        assert!(!report.ok && parsed.is_none(), "{text}");
        assert!(
            report.errors.iter().any(|e| e.contains(why)),
            "{text}: {report:?}"
        );
    }
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn max_topic_alias_is_a_listener_setting() {
    let dir = temp_dir("max-topic-alias");
    let first = "listener 1883 127.0.0.1\nallow_anonymous true\n";
    let maxima = |lines: &str| {
        let (report, parsed) = check(&dir, "a.conf", &format!("{first}{lines}"));
        let listeners = parsed.filter(|_| report.ok).map(|parsed| parsed.listeners);
        listeners.map(|all| {
            all.iter()
                .map(|one| one.max_topic_alias)
                .collect::<Vec<_>>()
        })
    };
    assert_eq!(maxima(""), Some(vec![None]));
    assert_eq!(
        maxima("max_topic_alias 0\nlistener 1884 127.0.0.1\nmax_topic_alias 65535\n"),
        Some(vec![Some(0), Some(65_535)])
    );
    assert_eq!(
        maxima("max_topic_alias 4\nlistener 1884 127.0.0.1\n"),
        Some(vec![Some(4), None])
    );
    for refused in ["-1", "65536", "ten", ""] {
        assert_eq!(maxima(&format!("max_topic_alias {refused}\n")), None);
    }
    let _ = fs::remove_dir_all(&dir);
}

/// `global_max_clients` bounds the connections: as many as the sessions
/// where `max_connections` is not set (or `-1`), and never more, with a
/// warning that names both. Its `-1` is the broker's default.
#[test]
fn global_max_clients_bounds_the_connections() {
    let dir = temp_dir("global-max-clients");
    let limits = |lines: &str| {
        let (report, parsed) = check(
            &dir,
            "g.conf",
            &format!("listener 1883 127.0.0.1\nallow_anonymous true\n{lines}"),
        );
        assert!(report.ok, "{lines}: {:?}", report.errors);
        let parsed = parsed.unwrap();
        (
            parsed.settings.applied().capacities.sessions,
            Limits::of(parsed.connections, &parsed.settings.applied().capacities).connections,
            report.warnings,
        )
    };
    let unset = Limits::unset(&Capacities::DEFAULT).connections;
    let default = Capacities::DEFAULT.sessions;
    assert_eq!(limits(""), (default, unset, vec![]));
    assert_eq!(limits("global_max_clients -1\n"), (default, unset, vec![]));
    assert_eq!(limits("max_connections -1\n"), (default, unset, vec![]));
    assert_eq!(limits("global_max_clients 5\n"), (5, 5, vec![]));
    assert_eq!(
        limits("global_max_clients 5\nmax_connections 3\n"),
        (5, 3, vec![])
    );
    let (sessions, connections, warnings) = limits("global_max_clients 5\nmax_connections 9\n");
    assert_eq!((sessions, connections), (5, 5));
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    for directive in ["global_max_clients", "max_connections"] {
        assert!(warnings[0].contains(directive), "{warnings:?}");
    }
    assert_eq!(
        limits("global_max_clients 9000\nmax_connections 9000\n"),
        (9_000, 9_000, vec![])
    );
    // The smaller of the two holds, whatever the order.
    for (lines, connections) in [
        ("global_max_connections 7\n", 7),
        ("global_max_connections 7\nmax_connections 9\n", 7),
        ("max_connections 5\nglobal_max_connections 7\n", 5),
        ("max_connections 5\nglobal_max_connections -1\n", 5),
        ("global_max_connections -1\n", unset),
    ] {
        assert_eq!(limits(lines), (default, connections, vec![]), "{lines}");
    }
    // Not written, the sessions are those of the start, which lowers the
    // connections to them.
    assert_eq!(
        limits("global_max_connections 5000\n"),
        (default, 5_000, vec![])
    );
    let (started, warning) = Limits::new(5_000).within_sessions(&Capacities::DEFAULT);
    assert_eq!(started.connections, 4_096);
    assert!(warning.is_some_and(|warning| warning.contains("global_max_clients")));
    let (report, parsed) = check(
        &dir,
        "g.conf",
        "listener 1883 127.0.0.1\nallow_anonymous true\nmqttiumd_max_stored_messages 80\nmqttiumd_max_wills 11\n",
    );
    assert!(!report.ok && parsed.is_none());
    assert_eq!(report.errors.len(), 1, "{:?}", report.errors);
    let _ = fs::remove_dir_all(&dir);
}

/// Mosquitto's own bounds (`max_packet_size` at least 20) and this
/// version's ceiling of 1 MiB refuse to start, naming it.
#[test]
fn limits_above_the_ceiling_or_below_mosquittos_floor_refuse() {
    let dir = temp_dir("limits-refused");
    for line in [
        "max_packet_size 0",
        "max_packet_size 19",
        "max_packet_size 2000000",
        "message_size_limit 2000000",
        "log_dest dlt",
        "max_inflight_messages 70000",
        // Mosquitto bounds queued bytes; this version does not.
        "max_queued_bytes 1",
    ] {
        let (report, parsed) = check(
            &dir,
            "l.conf",
            &format!("listener 1883 127.0.0.1\nallow_anonymous true\n{line}\n"),
        );
        assert!(!report.ok && parsed.is_none(), "{line} must refuse");
    }
    let (report, parsed) = check(
        &dir,
        "l.conf",
        "listener 1883 127.0.0.1\nallow_anonymous true\nmessage_size_limit 1048576\nmax_packet_size 1048584\n",
    );
    assert!(report.ok, "{:?}", statuses(&report));
    assert_eq!(parsed.unwrap().settings.message_size_limit, Some(1_048_576));
    let _ = fs::remove_dir_all(&dir);
}

/// The Debian package's default file starts unmodified: its log file is
/// the journal, its store lives in `persistence_location`.
#[test]
fn the_debian_default_conf_starts() {
    let dir = temp_dir("debian");
    fs::create_dir_all(dir.join("conf.d")).unwrap();
    fs::write(dir.join("conf.d/README"), "not a conf file\n").unwrap();
    let (report, parsed) = check(
        &dir,
        "mosquitto.conf",
        &format!(
            "# Place your local configuration in /etc/mosquitto/conf.d/\n\npersistence true\npersistence_location {d}/lib/\n\nlog_dest file {d}/log/mosquitto.log\n\ninclude_dir {d}/conf.d\n",
            d = dir.display()
        ),
    );
    assert!(report.ok, "{:?} {:?}", report.errors, statuses(&report));
    let parsed = parsed.unwrap();
    assert_eq!(parsed.db, Some(dir.join("lib/mqttiumd.sqlite")));
    assert_eq!(parsed.journal_file(), Some(dir.join("log/mosquitto.log")));
    assert!(parsed.sinks.is_empty());
    assert_eq!(parsed.settings.max_queued_messages, 1_000);
    let _ = fs::remove_dir_all(&dir);
}

/// Without `log_dest`, a store's journal goes beside it; without a
/// store either, to standard error (no file, no sink named).
#[test]
fn the_journal_goes_beside_the_store_or_to_standard_error() {
    let dir = temp_dir("journal-default");
    let (_, parsed) = check(
        &dir,
        "s.conf",
        &format!(
            "listener 1883 127.0.0.1\nallow_anonymous true\npersistence true\npersistence_location {}/\n",
            dir.display()
        ),
    );
    let parsed = parsed.unwrap();
    assert_eq!(
        parsed.journal_file(),
        Some(dir.join("mqttiumd.events.jsonl"))
    );
    let (_, parsed) = check(
        &dir,
        "v.conf",
        "listener 1883 127.0.0.1\nallow_anonymous true\npersistence false\n",
    );
    let parsed = parsed.unwrap();
    assert_eq!(parsed.journal_file(), None);
    assert!(parsed.sinks.is_empty());
    let _ = fs::remove_dir_all(&dir);
}

/// The start-up report warns where any client can claim any user name
/// and the claim carries rights (no listener verifies names and the
/// access file has a `user` section or a `%u` pattern), and of a
/// password file any user may read (world-readable only, as Mosquitto
/// 2.1.4); neither refuses a start.
#[test]
fn the_report_warns_of_unverified_names_and_world_readable_files() {
    use std::os::unix::fs::PermissionsExt;
    let dir = temp_dir("warnings");
    let acl = dir.join("acl");
    fs::write(&acl, "pattern read sensors/#\npattern read %u/#\n").unwrap();
    let (report, _) = check(
        &dir,
        "acl.conf",
        &format!(
            "listener 1883 127.0.0.1\nallow_anonymous true\nacl_file {}\n",
            acl.display()
        ),
    );
    let patterns: Vec<_> = report
        .warnings
        .iter()
        .filter(|w| w.contains("does not contain '%c' or '%u'"))
        .collect();
    assert_eq!(patterns.len(), 1, "{:?}", report.warnings);
    assert!(patterns[0].contains("sensors/#"));
    // A `%u` pattern: a claimed name carries rights.
    assert!(
        report.warnings.iter().any(|w| w.contains("not verified")),
        "{:?}",
        report.warnings
    );
    // Without an access file, or with one that names no user and has
    // no `%u` pattern, a claimed name gives nothing: no warning, a
    // development listener on the loopback included.
    let (report, _) = check(
        &dir,
        "a.conf",
        "listener 1883 127.0.0.1\nallow_anonymous true\n",
    );
    assert!(report.ok);
    assert!(
        !report.warnings.iter().any(|w| w.contains("not verified")),
        "{:?}",
        report.warnings
    );
    for (rules, warned) in [
        ("topic read public/#\npattern read %c/#\n", false),
        ("user alice\ntopic read alice/#\n", true),
        ("pattern write users/%u/#\n", true),
    ] {
        fs::write(&acl, rules).unwrap();
        let (report, _) = check(
            &dir,
            "u.conf",
            &format!(
                "listener 1883\nallow_anonymous true\nacl_file {}\n",
                acl.display()
            ),
        );
        assert!(report.ok, "{rules}");
        assert_eq!(
            report
                .warnings
                .iter()
                .filter(|w| w.contains("any client can claim any name"))
                .count(),
            usize::from(warned),
            "{rules}: {:?}",
            report.warnings
        );
    }
    let passwd = dir.join("passwd");
    fs::write(&passwd, "").unwrap();
    for (mode, warned) in [(0o644, true), (0o640, false), (0o600, false)] {
        fs::set_permissions(&passwd, fs::Permissions::from_mode(mode)).unwrap();
        let (report, _) = check(
            &dir,
            "p.conf",
            &format!(
                "listener 1883 127.0.0.1\npassword_file {}\n",
                passwd.display()
            ),
        );
        assert_eq!(
            report.warnings.iter().any(|w| w.contains("world readable")),
            warned,
            "{mode:o}: {:?}",
            report.warnings
        );
        assert!(!report.warnings.iter().any(|w| w.contains("not verified")));
    }
    let _ = fs::remove_dir_all(&dir);
}

/// The store's files with a mode wider than 0600 are made 0600 and
/// named with their former mode; a narrower one, and a file beside the
/// store that is not one of its files, are left as they are.
#[test]
fn store_files_wider_than_0600_are_tightened() {
    use std::os::unix::fs::PermissionsExt;
    let dir = temp_dir("store-modes");
    let db = dir.join("s.sqlite");
    let files = [
        ("s.sqlite", 0o644, true),
        ("s.sqlite-wal", 0o660, true),
        ("s.sqlite.writer-lock", 0o604, true),
        ("s.sqlite.mlog", 0o400, false),
        ("s.sqlite.mlog.next", 0o600, false),
        ("s.sqlite.backup", 0o644, false),
    ];
    for (name, mode, _) in files {
        fs::write(dir.join(name), b"x").unwrap();
        fs::set_permissions(dir.join(name), fs::Permissions::from_mode(mode)).unwrap();
    }
    let modes = tighten_store_files(&db);
    assert!(modes.warnings.is_empty(), "{:?}", modes.warnings);
    let want: Vec<(PathBuf, u32)> = files
        .iter()
        .filter(|(_, _, tightened)| *tightened)
        .map(|(name, mode, _)| (dir.join(name), *mode))
        .collect();
    assert_eq!(modes.tightened, want);
    for (name, mode, tightened) in files {
        let now = fs::metadata(dir.join(name)).unwrap().permissions().mode() & 0o7777;
        assert_eq!(now, if tightened { 0o600 } else { mode }, "{name}");
    }
    let _ = fs::remove_dir_all(&dir);
}

/// A store file the broker cannot change (it is not its owner: here
/// the database is a link to a world-readable file of another user)
/// keeps its mode and its world-readable warning. Not run as root,
/// who can change any file.
#[test]
fn a_store_file_of_another_owner_keeps_its_warning() {
    use std::os::unix::fs::MetadataExt;
    let me = nix::unistd::geteuid().as_raw();
    if me == 0 {
        return;
    }
    let Some(other) = ["/etc/hostname", "/etc/os-release", "/etc/passwd"]
        .into_iter()
        .map(Path::new)
        .find(|path| {
            fs::metadata(path)
                .is_ok_and(|meta| meta.is_file() && meta.uid() != me && meta.mode() & 0o004 != 0)
        })
    else {
        return;
    };
    let before = fs::metadata(other).unwrap().mode() & 0o7777;
    let dir = temp_dir("store-modes-other");
    let db = dir.join("s.sqlite");
    std::os::unix::fs::symlink(other, &db).unwrap();
    let modes = tighten_store_files(&db);
    assert!(modes.tightened.is_empty(), "{:?}", modes.tightened);
    assert_eq!(modes.warnings.len(), 1, "{:?}", modes.warnings);
    assert!(
        modes.warnings[0].contains("world readable")
            && modes.warnings[0].contains(&db.display().to_string()),
        "{:?}",
        modes.warnings
    );
    assert_eq!(fs::metadata(other).unwrap().mode() & 0o7777, before);
    let _ = fs::remove_dir_all(&dir);
}

/// A Mosquitto database where Mosquitto would read it is reported and
/// never opened: the store has a name of its own, and the file is
/// left as it was.
#[test]
fn mosquitto_db_found_not_read() {
    let dir = temp_dir("mosquitto-db");
    let found = dir.join("mosquitto.db");
    let bytes = b"\x00\xb5\x00mosquitto db fixture".to_vec();
    fs::write(&found, &bytes).unwrap();
    let (report, parsed) = check(
        &dir,
        "p.conf",
        &format!(
            "listener 1883 127.0.0.1\nallow_anonymous true\npersistence true\npersistence_location {}/\n",
            dir.display()
        ),
    );
    assert!(report.ok, "a Mosquitto database never refuses a start");
    let found_lines = |report: &ConfigReport| {
        report
            .warnings
            .iter()
            .filter(|w| w.contains("is not read"))
            .count()
    };
    assert_eq!(found_lines(&report), 1, "{:?}", report.warnings);
    let parsed = parsed.unwrap();
    assert_eq!(parsed.settings.mosquitto_db, Some(found.clone()));
    assert_ne!(parsed.db.as_deref(), Some(found.as_path()));
    assert_eq!(fs::read(&found).unwrap(), bytes);
    // `persistence_file` names Mosquitto's file; the store adds a suffix.
    let (report, parsed) = check(
        &dir,
        "q.conf",
        &format!(
            "listener 1883 127.0.0.1\nallow_anonymous true\npersistence true\npersistence_location {}/\npersistence_file mosquitto.db\n",
            dir.display()
        ),
    );
    assert_eq!(found_lines(&report), 1);
    assert_eq!(
        parsed.unwrap().db,
        Some(dir.join("mosquitto.db.mqttiumd.sqlite"))
    );
    let _ = fs::remove_dir_all(&dir);
}

/// `use_identity_as_username` and `use_subject_as_username` as
/// Mosquitto 2.1.4 reads them: `false`, its default, changes nothing
/// where it means what the listener does; `true` has no effect on a
/// listener without TLS. On a TLS listener without client certificates
/// `true` would identify clients by a certificate this broker does not
/// ask for, and on the pinned-certificate listener `false` would
/// identify them by their User Name: both refuse, saying why.
#[test]
fn certificate_identity_settings_are_read_as_mosquitto_reads_them() {
    let pinned = "listener 8883\ncertfile s.pem\nkeyfile k.pem\ncafile ca.pem\nrequire_certificate true\nmqttiumd_identities ids.json\n";
    let server_only = "listener 8883\ncertfile s.pem\nkeyfile k.pem\n";
    let plain = "listener 1883\nallow_anonymous true\n";
    for option in ["use_identity_as_username", "use_subject_as_username"] {
        for (name, body) in [
            ("plain-false", format!("{plain}{option} false\n")),
            ("plain-true", format!("{plain}{option} true\n")),
            ("tls-false", format!("{server_only}{option} false\n")),
            ("pinned-true", format!("{pinned}{option} true\n")),
            (
                "pinned-false-true",
                format!("{pinned}{option} false\nuse_identity_as_username true\n"),
            ),
        ] {
            let parsed = accepted(&format!("{option}-{name}"), &body);
            let pinned_listener =
                matches!(parsed.listeners[0].transport, ListenerTransport::Pinned(_));
            assert_eq!(
                pinned_listener,
                name.starts_with("pinned"),
                "{option}-{name}"
            );
        }
        let report = refused(
            &format!("{option}-tls-true"),
            &format!("{server_only}{option} true\n"),
        );
        assert!(
            report.errors.iter().any(|e| e.contains(option)
                && e.contains("client certificate")
                && e.contains("require_certificate true")),
            "{option}: {:?}",
            report.errors
        );
        let report = refused(
            &format!("{option}-pinned-false"),
            &format!("{pinned}{option} false\n"),
        );
        assert!(
            report
                .errors
                .iter()
                .any(|e| e.contains(option) && e.contains("User Name")),
            "{option}: {:?}",
            report.errors
        );
    }
}

/// `use_identity_as_username` or `use_subject_as_username` before the
/// first `listener` line, without `port`, applies to the default
/// listener, which is not started: refused like the other settings
/// written there, whatever the kind of the first listener and the
/// value. With `port`, the default listener is started and plain: the
/// line is accepted and changes nothing there.
#[test]
fn certificate_identity_settings_before_the_first_listener_are_not_lost() {
    let pinned = "listener 8883\ncertfile s.pem\nkeyfile k.pem\ncafile ca.pem\nrequire_certificate true\nmqttiumd_identities ids.json\n";
    let server_only = "listener 8883\ncertfile s.pem\nkeyfile k.pem\n";
    let plain = "listener 1883\nallow_anonymous true\n";
    for option in ["use_identity_as_username", "use_subject_as_username"] {
        for value in ["true", "false"] {
            for (kind, first) in [("plain", plain), ("tls", server_only), ("pinned", pinned)] {
                let name = format!("{option}-{value}-before-{kind}");
                let report = refused(&name, &format!("{option} {value}\n{first}"));
                assert!(
                    report
                        .errors
                        .iter()
                        .any(|e| e.contains(&format!("`{option}` before the first `listener`"))),
                    "{name}: {:?}",
                    report.errors
                );
            }
            for (kind, first) in [("plain", plain), ("tls", server_only)] {
                let parsed = accepted(
                    &format!("{option}-{value}-with-port-before-{kind}"),
                    &format!("port 1884\nallow_anonymous true\n{option} {value}\n{first}"),
                );
                assert_eq!(parsed.listeners.len(), 2);
            }
        }
    }
}

/// Access files that differ across listeners: `check-config` reports
/// the refusal the start gives, with the same message.
#[test]
fn access_files_that_differ_are_refused_by_check_config_as_at_start() {
    let dir = temp_dir("acl-differ");
    let acl = dir.join("acl");
    fs::write(&acl, "topic readwrite #\n").unwrap();
    let (report, parsed) = check(
        &dir,
        "differ.conf",
        &format!(
            "per_listener_settings true\nlistener 1883 127.0.0.1\nallow_anonymous true\nacl_file {}\nlistener 1884 127.0.0.1\nallow_anonymous true\n",
            acl.display()
        ),
    );
    let message = "listener port 1883 (address 127.0.0.1) has acl_file";
    assert!(!report.ok, "{:?}", report.errors);
    assert!(parsed.is_none());
    assert!(
        report
            .errors
            .iter()
            .any(|e| e.starts_with(message)
                && e.contains("every listener must have the same acl_file")),
        "{:?}",
        report.errors
    );
    let _ = fs::remove_dir_all(&dir);
}

/// One name for the store: `mqttiumd.sqlite` without `persistence_file`,
/// `NAME.mqttiumd.sqlite` with `persistence_file NAME`, in
/// `persistence_location` or, without one, in the working directory.
#[test]
fn the_store_has_one_name_with_or_without_a_location() {
    let dir = temp_dir("store-name");
    let head = "listener 1883 127.0.0.1\nallow_anonymous true\npersistence true\n";
    let located = format!("persistence_location {}/\n", dir.display());
    for (name, tail, store) in [
        ("located", located.clone(), dir.join("mqttiumd.sqlite")),
        (
            "located-named",
            format!("{located}persistence_file broker.db\n"),
            dir.join("broker.db.mqttiumd.sqlite"),
        ),
        ("working", String::new(), PathBuf::from("mqttiumd.sqlite")),
        (
            "working-named",
            "persistence_file broker.db\n".to_owned(),
            PathBuf::from("broker.db.mqttiumd.sqlite"),
        ),
    ] {
        let (_, parsed) = check(&dir, &format!("{name}.conf"), &format!("{head}{tail}"));
        assert_eq!(parsed.unwrap().db, Some(store), "{name}");
    }
    let _ = fs::remove_dir_all(&dir);
}

/// The 2.1 plugin form of the password and access files is read as
/// the old directives: the same status for the same file.
#[test]
fn the_plugin_form_reads_as_the_old_directives() {
    let dir = temp_dir("plugin-form");
    for (old, plugin, option) in [
        (
            "password_file",
            "mosquitto_password_file.so",
            "plugin_opt_password_file",
        ),
        ("acl_file", "mosquitto_acl_file.so", "plugin_opt_acl_file"),
    ] {
        let file = dir.join("f");
        fs::write(&file, "").unwrap();
        let (old_report, _) = check(
            &dir,
            "o.conf",
            &format!(
                "listener 1883 127.0.0.1\nallow_anonymous true\n{old} {}\n",
                file.display()
            ),
        );
        let (new_report, _) = check(
            &dir,
            "n.conf",
            &format!(
                "listener 1883 127.0.0.1\nallow_anonymous true\nplugin /usr/lib/aarch64-linux-gnu/mosquitto/{plugin}\n{option} {}\n",
                file.display()
            ),
        );
        let status = |report: &ConfigReport, directive: &str| {
            report
                .reports
                .iter()
                .find(|r| r.directive == directive)
                .map(|r| r.status)
        };
        assert_eq!(
            status(&new_report, "plugin"),
            Some(DirectiveStatus::Equivalent)
        );
        // The option is recorded under the directive it is read as.
        let _ = option;
        assert_eq!(status(&new_report, old), status(&old_report, old));
        assert_eq!(new_report.ok, old_report.ok);
    }
    // Any other plugin is refused.
    let (report, _) = check(
        &dir,
        "x.conf",
        "listener 1883 127.0.0.1\nallow_anonymous true\nplugin /usr/lib/x/mosquitto_dynamic_security.so\n",
    );
    assert!(!report.ok);
    let _ = fs::remove_dir_all(&dir);
}

/// A password or access file in the plugin form belongs to one listener,
/// that of its `plugin` line: a file where it could belong to another one,
/// to every one, or come beside a second one is refused.
#[test]
fn a_plugin_and_its_file_stand_together_under_one_listener() {
    let dir = temp_dir("plugin-listener");
    fs::create_dir(dir.join("inc")).unwrap();
    let own = "per_listener_settings true\n";
    let (a, b) = ("listener 1884 127.0.0.1\n", "listener 1885 127.0.0.1\n");
    for (old, other) in [("password_file", "acl_file"), ("acl_file", "password_file")] {
        for name in ["f", "g"] {
            fs::write(dir.join(name), "").unwrap();
        }
        let plugin = format!("plugin /usr/lib/mosquitto/mosquitto_{old}.so\n");
        let other = format!("plugin /usr/lib/mosquitto/mosquitto_{other}.so\n");
        let (option, plain) = (format!("plugin_opt_{old} f\n"), format!("{old} g\n"));
        fs::write(dir.join("inc").join("a.conf"), &option).unwrap();
        let together = "in the same file and under the same listener";
        // The file, and the reason of its refusal; or the listeners that
        // have the plugin's file.
        for (body, expected) in [
            (format!("{own}{a}{plugin}{option}"), Ok(vec![1884])),
            (format!("{own}{a}{plugin}{option}{b}"), Ok(vec![1884])),
            (format!("{own}{a}{b}{plugin}{option}"), Ok(vec![1885])),
            (format!("{plugin}{a}{option}{b}"), Ok(vec![1884, 1885])),
            (
                format!("global_{plugin}{a}{b}{option}"),
                Ok(vec![1884, 1885]),
            ),
            (
                format!("{own}{a}{plain}{b}{plugin}{option}"),
                Ok(vec![1885]),
            ),
            (format!("{own}{a}{plugin}{b}{option}"), Err(together)),
            (
                format!("{own}{a}{b}global_{plugin}{option}"),
                Err("under each `listener`"),
            ),
            (format!("{own}{a}{plugin}{other}{option}{b}"), Err(together)),
            (format!("{own}{a}{other}{option}{b}"), Err(together)),
            (format!("{own}{a}{plugin}{b}"), Err(together)),
            (format!("{own}{a}{option}{b}"), Err(together)),
            (
                format!("{own}{a}{plugin}{option}{option}{b}"),
                Err(together),
            ),
            (
                format!("{own}{a}{plugin}include_dir inc\n{b}"),
                Err(together),
            ),
            (
                format!("{own}{a}{plugin}{option}{plugin}{option}{b}"),
                Err("given twice"),
            ),
            (
                format!("{own}{a}{plain}{plugin}{option}{b}"),
                Err("given twice"),
            ),
            (
                format!("{own}{a}{plugin}{option}{plain}{b}"),
                Err("given twice"),
            ),
            (format!("{plugin}{option}{a}{plain}"), Err("given twice")),
            (format!("{plugin}{own}{a}{option}{b}"), Err("must precede")),
        ] {
            let (report, parsed) = check(&dir, "m.conf", &body);
            let Err(reason) = expected else {
                // Access files that differ between listeners are refused
                // in every form.
                let differ = report
                    .errors
                    .iter()
                    .any(|e| e.contains("the same acl_file"));
                if old == "acl_file" && differ {
                    assert_eq!(expected.map(|given| given.len()), Ok(1), "{body}");
                    let mut lines = report.reports.iter();
                    assert!(
                        lines.all(|r| r.status != DirectiveStatus::Blocking),
                        "{body}"
                    );
                    continue;
                }
                let parsed = parsed
                    .unwrap_or_else(|| panic!("{body}{:?} {:?}", report.errors, report.reports));
                let file = Some(dir.join("f"));
                let given = parsed.listeners.iter().filter(|listener| {
                    let rules = &listener.security;
                    rules.password_file == file || rules.acl_file == file
                });
                let given: Vec<u16> = given.map(|listener| listener.port).collect();
                assert_eq!(Ok(given), expected, "{body}");
                continue;
            };
            assert!(parsed.is_none(), "{body}");
            let mut refusals = report.reports.iter();
            assert!(
                refusals
                    .any(|r| r.status == DirectiveStatus::Blocking && r.reason.contains(reason)),
                "{body}{:?}",
                report.reports
            );
        }
    }
    let _ = fs::remove_dir_all(&dir);
}

// --- L17 slice D ---

fn parse(name: &str, body: &str) -> (ConfigReport, Option<ParsedConfig>) {
    let dir = temp_dir(name);
    let conf = dir.join("mosquitto.conf");
    fs::write(&conf, body).unwrap();
    let result = check_file(&conf).unwrap();
    let _ = fs::remove_dir_all(&dir);
    result
}

fn accepted(name: &str, body: &str) -> ParsedConfig {
    let (report, parsed) = parse(name, body);
    assert!(
        report.ok,
        "{name}: {:?} {:?}",
        report.errors, report.reports
    );
    parsed.unwrap()
}

fn refused(name: &str, body: &str) -> ConfigReport {
    let (report, parsed) = parse(name, body);
    assert!(!report.ok && parsed.is_none(), "{name} was accepted");
    report
}

/// A comment after a value changes nothing where Mosquitto does not read
/// it: the line has the status and the reason of the bare one, served or
/// refused.
#[test]
fn a_comment_after_a_value_changes_nothing() {
    let lines = [
        "allow_anonymous true",
        "allow_duplicate_messages true",
        "allow_zero_length_clientid true",
        "autosave_interval 30",
        "autosave_on_changes false",
        "check_retain_source true",
        "connection_messages true",
        "disable_client_cert_date_checks true",
        "enable_control_api false",
        "global_max_clients 100",
        "global_max_connections 100",
        "listener 1884",
        "listener 1884 127.0.0.1",
        "listener_allow_anonymous true",
        "log_dest stdout",
        "log_facility 5",
        "log_timestamp true",
        "log_type error",
        "max_connections 10",
        "max_inflight_bytes 0",
        "max_inflight_messages 20",
        "max_keepalive 120",
        "max_packet_size 1000",
        "max_qos 1",
        "max_queued_bytes 0",
        "max_queued_messages 1000",
        "max_topic_alias 10",
        "max_topic_alias_broker 10",
        "memory_limit 0",
        "message_size_limit 1000",
        "packet_buffer_size 4096",
        "per_listener_settings true",
        "persistence false",
        "persistent_client_expiration 1d",
        "port 1884",
        "protocol mqtt",
        "proxy_protocol_v2_require_tls false",
        "queue_qos0_messages true",
        "require_certificate false",
        "retain_available false",
        "retained_persistence false",
        "set_tcp_nodelay true",
        "socket_domain ipv4",
        "sys_interval 0",
        "upgrade_outgoing_qos false",
        "use_identity_as_username false",
        "use_subject_as_username false",
        "use_username_as_clientid false",
        "websockets_headers_size 4096",
        "websockets_log_level 0",
    ];
    for name in COMMENT_ALLOWED {
        assert!(
            lines.iter().any(|l| l.split(' ').next() == Some(name)),
            "{name} is not played"
        );
    }
    let said = |line: &str| {
        let (report, _) = parse("comment", &format!("listener 1883\n{line}\n"));
        let of_line: Vec<_> = report
            .reports
            .into_iter()
            .filter(|r| r.line == 2)
            .map(|r| (r.status, r.reason))
            .collect();
        assert!(!of_line.is_empty(), "{line}");
        (of_line, report.warnings)
    };
    let off = accepted("comment-off", "listener 1883\nsys_interval 0 # none\n");
    assert_eq!(off.settings.sys_interval, 0);
    for line in lines {
        for comment in [" # why", "   #why", " #", " # one # two"] {
            assert_eq!(
                said(&format!("{line}{comment}")),
                said(line),
                "{line}{comment}"
            );
        }
    }
}

/// Where Mosquitto reads the line to its end, `#` is a character of the
/// value; and it is one inside a word.
#[test]
fn a_comment_is_part_of_a_value_that_is_a_whole_line() {
    let open = "listener 1884\nallow_anonymous true\n";
    let dir = temp_dir("comment-kept");
    let journal = dir.join("a # b.log");
    let parsed = accepted(
        "comment-path",
        &format!(
            "{open}persistence true\npersistence_location data # 1/\nlog_dest file {}\n",
            journal.display()
        ),
    );
    assert_eq!(parsed.events.unwrap(), journal);
    let tab = format!("{open}log_dest file\t{}\n", journal.display());
    assert_eq!(accepted("comment-tab", &tab).events.unwrap(), journal);
    assert!(
        parsed
            .db
            .as_ref()
            .unwrap()
            .to_str()
            .unwrap()
            .contains("data # 1"),
        "{:?}",
        parsed.db
    );
    for line in [
        "allow_anonymous # true",
        "allow_anonymous true# why",
        "allow_anonymous true yes # why",
        "accept_protocol_versions 4 # not 3",
        "mqttiumd_io_threads 2 # why",
    ] {
        refused("comment-refused", &format!("listener 1884\n{line}\n"));
    }
}

/// With `per_listener_settings true`, a rule belongs to the listener that
/// its own file names last, by `listener`, `port` or `bind_address`, as in
/// Mosquitto 2.1.4 on the same files. A rule of no listener is refused, as
/// there; so is `per_listener_settings false` after `true`, which Mosquitto
/// does not follow.
#[test]
fn a_rule_belongs_to_the_listener_that_its_file_names_last() {
    for open in ["allow_anonymous true\n", "listener_allow_anonymous true\n"] {
        entered_by_a_rule_of_its_listener(open);
    }
}

/// Who enters with the line `open` at each place of a file.
fn entered_by_a_rule_of_its_listener(open: &str) {
    let own = "per_listener_settings true\n";
    let a = "listener 1884 127.0.0.1\n";
    let b = "listener 1885 127.0.0.1\n";
    let default = "port 1885\nbind_address 127.0.0.1\n";
    let files: [&[&str]; 4] = [&[], &[open], &[a, open], &[b]];
    // The main file, the included ones, and the ports that anonymous
    // clients enter: none of them, where the start is refused.
    for (main, included, expected) in [
        (
            format!("{own}{a}port 1885\n{open}"),
            files[0],
            Some(&[1885][..]),
        ),
        (
            format!("{own}{a}bind_address 127.0.0.1\n{open}"),
            files[0],
            Some(&[1883]),
        ),
        (format!("{own}{default}{open}{a}"), files[0], Some(&[1885])),
        (format!("{own}{a}{open}{default}"), files[0], Some(&[1884])),
        (format!("{own}{a}include_dir inc\n"), files[1], None),
        (
            format!("{own}{default}{a}include_dir inc\n"),
            files[1],
            None,
        ),
        (
            format!("{own}{b}include_dir inc\n"),
            files[2],
            Some(&[1884]),
        ),
        (
            format!("{own}{a}include_dir inc\n{open}"),
            files[3],
            Some(&[1884]),
        ),
        (
            format!("{own}per_listener_settings false\n{a}{open}{b}"),
            files[0],
            None,
        ),
        (
            format!("per_listener_settings false\n{own}{a}{open}{b}"),
            files[0],
            Some(&[1884]),
        ),
        (format!("{own}{own}{a}{open}{b}"), files[0], Some(&[1884])),
    ] {
        let dir = temp_dir("rule-of-its-listener");
        fs::create_dir(dir.join("inc")).unwrap();
        fs::write(dir.join("inc").join("a.conf"), included.concat()).unwrap();
        let (report, parsed) = check(&dir, "m.conf", &main);
        let entered = parsed.map(|parsed| -> Vec<u16> {
            let listeners = parsed.listeners.iter().zip(&parsed.auth);
            listeners
                .filter(|(_, rules)| rules.allow_anonymous)
                .map(|(listener, _)| listener.port)
                .collect()
        });
        assert_eq!(
            entered.as_deref(),
            expected,
            "{main}{included:?} {:?} {:?}",
            report.errors,
            report.reports
        );
        let _ = fs::remove_dir_all(&dir);
    }
}

/// With `per_listener_settings true`, every rule whose file names no
/// listener above it is refused, in an included file as in the main one,
/// whether or not `port` starts the default listener, and so is the limit
/// of a listener that does not start.
#[test]
fn a_rule_whose_file_names_no_listener_is_refused() {
    let own = "per_listener_settings true\n";
    let a = "listener 1884 127.0.0.1\n";
    let default = "port 1885\nbind_address 127.0.0.1\n";
    let dir = temp_dir("rule-of-no-listener");
    fs::create_dir(dir.join("inc")).unwrap();
    fs::write(dir.join("p"), "").unwrap();
    let inc = "include_dir inc\n";
    for line in SECURITY_RULES {
        let value = match line {
            "allow_anonymous" | "allow_zero_length_clientid" => "true",
            _ => "p",
        };
        let rule = format!("{line} {value}\n");
        fs::write(dir.join("inc").join("a.conf"), &rule).unwrap();
        for main in [
            format!("{own}{a}{inc}"),
            format!("{own}{default}{a}{inc}"),
            format!("{own}{rule}{default}"),
            format!("{own}{rule}{a}"),
        ] {
            let (report, parsed) = check(&dir, "m.conf", &main);
            assert!(parsed.is_none(), "{main}{rule}");
            let refusal = report.reports.iter().find(|r| r.directive == line);
            assert!(
                refusal.is_some_and(|r| r.status == DirectiveStatus::Blocking
                    && r.reason.contains("above it in the same file")),
                "{main}{rule}{refusal:?}"
            );
        }
    }
    fs::write(dir.join("inc").join("a.conf"), "max_connections 5\n").unwrap();
    for (main, starts) in [
        (format!("{own}{a}{inc}"), false),
        (format!("max_connections 5\n{a}"), false),
        (format!("max_connections -1\n{a}"), true),
        (format!("max_topic_alias 5\n{a}"), false),
        (format!("{default}max_topic_alias 5\n{a}"), true),
        (format!("{default}{a}{inc}"), true),
        (format!("{default}max_connections 5\n{a}"), true),
    ] {
        let (report, parsed) = check(&dir, "m.conf", &main);
        assert_eq!(parsed.is_some(), starts, "{main}{:?}", report.errors);
    }
    let _ = fs::remove_dir_all(&dir);
}

/// Several listeners, plain TCP on every interface and TLS without
/// client certificate, each with what it binds and its floor.
#[test]
fn several_listeners_plain_off_loopback_and_tls_without_client_certificate() {
    let parsed = accepted(
        "several",
        "listener 1883\nallow_anonymous true\nlistener 8883 192.0.2.7\ncertfile s.pem\nkeyfile k.pem\ncafile ca.pem\ntls_version tlsv1.2\nlistener 8884\ncertfile s.pem\nkeyfile k.pem\nrequire_certificate false\nlistener 8885\ncertfile s.pem\nkeyfile k.pem\ntls_version tlsv1.3\nlistener 1884 localhost\n",
    );
    let shape: Vec<_> = parsed
        .listeners
        .iter()
        .map(|l| {
            let floor = match &l.transport {
                ListenerTransport::Plain => None,
                ListenerTransport::ServerOnly { floor, .. } => Some(*floor),
                ListenerTransport::Pinned(_) => panic!("pinned"),
            };
            (l.port, l.bind.clone(), floor)
        })
        .collect();
    assert_eq!(
        shape,
        [
            (1883, BindTo::Every, None),
            (
                8883,
                BindTo::Address("192.0.2.7".parse().unwrap()),
                Some(TlsFloor::Tls12)
            ),
            (8884, BindTo::Every, Some(TlsFloor::Tls12)),
            (8885, BindTo::Every, Some(TlsFloor::Tls13)),
            (1884, BindTo::Host("localhost".to_owned(), None), None),
        ]
    );
    // `allow_anonymous` is the broker's without per_listener_settings.
    assert!(
        parsed
            .listeners
            .iter()
            .all(|l| l.security.allow_anonymous == Some(true))
    );
}

/// The defaults: no listener is Mosquitto's local-only mode (loopback,
/// anonymous); a listener or `port` turns anonymous access off unless
/// written; `port` and `listener` together give two listeners.
#[test]
fn listener_defaults_follow_mosquitto() {
    let local = accepted("local-only", "persistence false\n");
    assert_eq!(local.listeners.len(), 1);
    assert_eq!(local.listeners[0].bind, BindTo::Loopback);
    assert_eq!(local.listeners[0].port, 1883);
    assert_eq!(local.listeners[0].security.allow_anonymous, Some(true));
    assert_eq!(
        local.listeners[0].security.allow_zero_length_clientid,
        Some(true)
    );
    assert_eq!(
        local.listeners[0].security.auto_id_prefix.as_deref(),
        Some("auto-")
    );

    let bare = accepted("bare", "listener 1883\n");
    assert_eq!(bare.listeners[0].bind, BindTo::Every);
    assert_eq!(bare.listeners[0].security.allow_anonymous, Some(false));

    let both = accepted("port-and-listener", "port 1884\nlistener 8883 127.0.0.1\n");
    let ports: Vec<_> = both
        .listeners
        .iter()
        .map(|l| (l.port, l.bind.clone()))
        .collect();
    assert_eq!(
        ports,
        [
            (1884, BindTo::Every),
            (8883, BindTo::Address("127.0.0.1".parse().unwrap()))
        ]
    );
    let bound = accepted("bind-address", "bind_address 127.0.0.1\n");
    assert_eq!(bound.listeners[0].port, 1883);
}

/// `per_listener_settings true` scopes the security settings to the
/// listener they follow; without it the last one applies everywhere;
/// it must precede them.
#[test]
fn per_listener_anonymous_scoped() {
    let parsed = accepted(
        "per-listener",
        "per_listener_settings true\nlistener 21904 127.0.0.1\nallow_anonymous true\nallow_zero_length_clientid false\nlistener 21905 127.0.0.1\nallow_anonymous false\nauto_id_prefix pfx-\n",
    );
    let scopes: Vec<_> = parsed
        .listeners
        .iter()
        .map(|l| {
            (
                l.security.allow_anonymous,
                l.security.allow_zero_length_clientid,
                l.security.auto_id_prefix.clone(),
            )
        })
        .collect();
    assert_eq!(
        scopes,
        [
            (Some(true), Some(false), Some("auto-".to_owned())),
            (Some(false), Some(true), Some("pfx-".to_owned())),
        ]
    );
    let global = accepted(
        "global",
        "listener 21904 127.0.0.1\nallow_anonymous true\nlistener 21905 127.0.0.1\nallow_anonymous false\n",
    );
    assert!(
        global
            .listeners
            .iter()
            .all(|l| l.security.allow_anonymous == Some(false))
    );
    let late = refused(
        "late",
        "allow_anonymous true\nper_listener_settings true\nlistener 1883\n",
    );
    assert!(
        late.reports.iter().any(
            |r| r.directive == "per_listener_settings" && r.status == DirectiveStatus::Blocking
        )
    );
    // `false` changes no scope, wherever it is.
    accepted(
        "late-false",
        "allow_anonymous true\nper_listener_settings false\nlistener 1883\n",
    );
}

/// Every mix of `per_listener_settings`, `allow_anonymous` before and
/// after the listeners, and `listener_allow_anonymous`: who gets in
/// without a User Name, as Mosquitto 2.1.4 decides it on the same files.
/// A listener's own line goes before the broker's; without a line it is
/// closed. Two lines about one listener that contradict each other are
/// refused, where Mosquitto keeps the last.
#[test]
fn a_listener_of_its_own_mind_on_anonymous_clients() {
    const VALUES: [Option<bool>; 3] = [None, Some(false), Some(true)];
    let line = |name: &str, value: Option<bool>| {
        value.map_or_else(String::new, |value| format!("{name} {value}\n"))
    };
    let contradict = |a: Option<bool>, b: Option<bool>| a.is_some() && b.is_some() && a != b;
    let dir = temp_dir("own-anonymous");
    let mut started = 0;
    for mix in 0..3_usize.pow(6) {
        let value = |place: u32| VALUES[mix / 3_usize.pow(place) % 3];
        let (scoped, before) = (value(0), value(1));
        let (first, after_first) = (value(2), value(3));
        let (second, after_second) = (value(4), value(5));
        let body = [
            line("per_listener_settings", scoped),
            line("allow_anonymous", before),
            "listener 1883 127.0.0.1\n".to_owned(),
            line("listener_allow_anonymous", first),
            line("allow_anonymous", after_first),
            "listener 1884 127.0.0.1\n".to_owned(),
            line("listener_allow_anonymous", second),
            line("allow_anonymous", after_second),
        ]
        .concat();
        let expected = if scoped == Some(true) {
            (before.is_none()
                && !contradict(first, after_first)
                && !contradict(second, after_second))
            .then(|| [first.or(after_first), second.or(after_second)])
        } else {
            let broker = after_second.or(after_first).or(before);
            Some([first.or(broker), second.or(broker)])
        }
        .map(|listeners| listeners.map(|value| value == Some(true)));
        let (report, parsed) = check(&dir, "m.conf", &body);
        let got = parsed.map(|parsed| {
            assert_eq!(parsed.auth.len(), 2);
            [0, 1].map(|index| {
                let open = parsed.auth[index].allow_anonymous;
                assert_eq!(parsed.listeners[index].security.allow_anonymous, Some(open));
                open
            })
        });
        assert_eq!(got, expected, "{body}{:?}", report.errors);
        started += usize::from(got.is_some());
    }
    // 486 without `per_listener_settings true`, and 7 mixes of 9 on each
    // of two listeners with it.
    assert_eq!(started, 486 + 49);
    let _ = fs::remove_dir_all(&dir);
}

/// `listener_allow_anonymous` belongs to the listener that it follows:
/// refused without one, or when two lines of a listener contradict each
/// other. The report of an `allow_anonymous false` speaks of the
/// listeners that it decides for.
#[test]
fn listener_allow_anonymous_needs_its_listener() {
    for (body, reason) in [
        ("listener_allow_anonymous true\n", "follows the `listener`"),
        (
            "listener_allow_anonymous true\nlistener 1883\n",
            "follows the `listener`",
        ),
        (
            "listener_allow_anonymous false\nport 1883\n",
            "follows the `listener`",
        ),
        (
            "listener 1883\nlistener_allow_anonymous yes\n",
            "`true` or `false`",
        ),
        (
            "listener 1883\nlistener_allow_anonymous false\nlistener_allow_anonymous true\n",
            "says the contrary",
        ),
        (
            "listener 1883\nlistener_allow_anonymous true\nlistener_allow_anonymous false\n",
            "says the contrary",
        ),
    ] {
        let report = refused("own-anonymous-refused", body);
        assert!(
            report.reports.iter().any(|r| {
                r.directive == "listener_allow_anonymous"
                    && r.status == DirectiveStatus::Blocking
                    && r.reason.contains(reason)
            }),
            "{body}: {:?}",
            report.reports
        );
    }
    let port = accepted(
        "own-anonymous-port",
        "port 1883\nlistener_allow_anonymous 1\n",
    );
    assert_eq!(port.listeners[0].security.allow_anonymous, Some(true));

    let said = |body: &str| -> Vec<String> {
        accepted("own-anonymous-said", body)
            .reports
            .into_iter()
            .filter(|r| r.directive.ends_with("allow_anonymous"))
            .map(|r| r.reason)
            .collect()
    };
    let open = "listener 1883\nlistener_allow_anonymous true\n";
    let one = said(&format!("allow_anonymous false\n{open}"));
    assert!(one[0].contains("each listener has its own"), "{one:?}");
    assert!(one[1].contains("accepted on this listener"), "{one:?}");
    let two = said(&format!("allow_anonymous false\n{open}listener 1884\n"));
    assert!(two[0].contains("no client can connect"), "{two:?}");
    let closed = said("allow_anonymous true\nlistener 1883\nlistener_allow_anonymous false\n");
    assert!(closed[1].contains("no client can connect"), "{closed:?}");
}

/// A pinned-certificate listener takes no anonymous client: its own line
/// decides, not the broker's.
#[test]
fn a_pinned_listener_reads_its_own_anonymous_line() {
    let pinned = "listener 8883\ncertfile s.pem\nkeyfile k.pem\ncafile ca.pem\nrequire_certificate true\nmqttiumd_identities ids.json\n";
    accepted(
        "pinned-own-false",
        &format!("allow_anonymous true\n{pinned}listener_allow_anonymous false\n"),
    );
    let report = refused(
        "pinned-own-true",
        &format!("allow_anonymous false\n{pinned}listener_allow_anonymous true\n"),
    );
    assert!(
        report
            .errors
            .iter()
            .any(|e| e.contains("cannot be combined with pinned client certificates")),
        "{:?}",
        report.errors
    );
}

/// `accept_protocol_versions`: each list of Mosquitto's own test that
/// leaves a version this broker serves starts it, whatever the order and
/// the blanks, and says that MQTT 3.1 is not served when it is asked for.
#[test]
fn the_versions_that_a_listener_accepts() {
    for (list, v311, v5) in [
        ("3,4,5", true, true),
        ("5,4,3", true, true),
        ("3 ,4, 5", true, true),
        (",   3   ,    4  ,   5    ", true, true),
        ("4", true, false),
        ("5", false, true),
        ("3,4", true, false),
        ("3,5", false, true),
        ("4\t5", true, true),
    ] {
        let (report, parsed) = parse(
            "versions",
            &format!(
                "listener 1883\nallow_anonymous true\naccept_protocol_versions {list}\nlistener 1884\n"
            ),
        );
        let parsed = parsed.unwrap_or_else(|| panic!("{list}: {:?}", report.reports));
        assert_eq!(
            parsed
                .listeners
                .iter()
                .map(|l| l.versions)
                .collect::<Vec<_>>(),
            [Versions { v311, v5 }, Versions::default()],
            "{list}"
        );
        assert_eq!(
            report.warnings.iter().any(|w| w.contains("MQTT 3.1 (3)")),
            list.contains('3'),
            "{list}: {:?}",
            report.warnings
        );
    }
    for (body, reason) in [
        ("listener 1883\naccept_protocol_versions 3\n", "nobody"),
        ("listener 1883\naccept_protocol_versions ,\n", "a list of"),
        ("listener 1883\naccept_protocol_versions 4,6\n", "a list of"),
        ("listener 1883\naccept_protocol_versions 45\n", "a list of"),
        (
            "accept_protocol_versions 4\nlistener 1883\n",
            "follows the `listener`",
        ),
    ] {
        let report = refused("versions-refused", body);
        assert!(
            report
                .reports
                .iter()
                .any(|r| r.status == DirectiveStatus::Blocking && r.reason.contains(reason)),
            "{body}: {:?}",
            report.reports
        );
    }
}

/// TLS: the floor values, the pinned-certificate listener alone, TLS
/// 1.2 restated on it, and the refusals that keep a setting from being
/// lost.
#[test]
fn tls_version_and_the_pinned_listener() {
    let report = refused(
        "tls11",
        "listener 8883\ncertfile s.pem\nkeyfile k.pem\ntls_version tlsv1.1\n",
    );
    assert!(
        report
            .reports
            .iter()
            .any(|r| r.directive == "tls_version" && r.status == DirectiveStatus::Blocking)
    );
    let pinned = "listener 8883\ncertfile s.pem\nkeyfile k.pem\ncafile ca.pem\nrequire_certificate true\nmqttiumd_identities ids.json\ntls_version tlsv1.2\n";
    let (report, parsed) = parse("pinned12", pinned);
    assert!(report.ok, "{:?}", report.errors);
    assert!(matches!(
        parsed.unwrap().listeners[0].transport,
        ListenerTransport::Pinned(_)
    ));
    assert!(
        report
            .reports
            .iter()
            .any(|r| r.directive == "tls_version" && r.status == DirectiveStatus::Translated)
    );
    let combined = refused("pinned-and-plain", &format!("{pinned}listener 1883\n"));
    assert!(
        combined
            .errors
            .iter()
            .any(|e| e.contains("cannot be combined with another listener"))
    );
    refused("no-key", "listener 8883\ncertfile s.pem\n");
    refused(
        "pins-without-certificates",
        "listener 8883\ncertfile s.pem\nkeyfile k.pem\nmqttiumd_identities ids.json\n",
    );
    refused(
        "required-without-pins",
        "listener 8883\ncertfile s.pem\nkeyfile k.pem\ncafile ca.pem\nrequire_certificate true\n",
    );
    // Before the first `listener`, without `port`: no listener takes it.
    let stray = refused("stray", "certfile s.pem\nlistener 1883\n");
    assert!(
        stray
            .errors
            .iter()
            .any(|e| e.contains("`certfile` before the first `listener`"))
    );
    refused("unix", "listener 0 /run/mosquitto.sock\n");
}

/// An access file on the pinned-certificate listener is refused, in
/// the broker's scope or in the listener's own: its sessions have no
/// user name, so its rules would apply the anonymous ones to every
/// certificate.
#[test]
fn the_pinned_listener_refuses_an_access_file() {
    let dir = temp_dir("pinned-acl-rules");
    let rules = dir.join("acl");
    fs::write(&rules, "topic read #\n").unwrap();
    let pinned = "listener 8883\ncertfile s.pem\nkeyfile k.pem\ncafile ca.pem\nrequire_certificate true\nmqttiumd_identities ids.json\n";
    for (name, body) in [
        (
            "pinned-acl-global",
            format!("acl_file {}\n{pinned}", rules.display()),
        ),
        (
            "pinned-acl-listener",
            format!(
                "per_listener_settings true\n{pinned}acl_file {}\n",
                rules.display()
            ),
        ),
    ] {
        let report = refused(name, &body);
        assert!(
            report.errors.iter().any(
                |e| e.contains("`acl_file` cannot be combined with pinned client certificates")
            ),
            "{name}: {:?}",
            report.errors
        );
    }
    let _ = fs::remove_dir_all(&dir);
}

/// The reason a directive's report gives, in the configuration `body`.
fn reason(name: &str, body: &str, directive: &str) -> String {
    let (report, _) = parse(name, body);
    report
        .reports
        .iter()
        .find(|r| r.directive == directive)
        .map(|r| r.reason.clone())
        .unwrap_or_default()
}

/// `allow_anonymous true` admits anonymous clients wherever it applies:
/// a plain listener off the loopback addresses and a TLS listener alike.
#[test]
fn allow_anonymous_true_says_what_it_admits() {
    let said = reason(
        "anonymous-everywhere",
        "listener 1883\nallow_anonymous true\n",
        "allow_anonymous",
    );
    assert!(said.contains("anonymous clients"), "{said}");
    assert!(!said.contains("loopback"), "{said}");
}

/// A refused plugin or pre-shared key names what the broker reads
/// instead: the password and access files.
#[test]
fn a_refused_plugin_or_psk_names_what_is_read_instead() {
    for (directive, line) in [
        ("plugin", "plugin /usr/lib/mosquitto_dynamic_security.so"),
        ("global_plugin", "global_plugin /usr/lib/other.so"),
        ("auth_plugin", "auth_plugin /usr/lib/auth.so"),
        ("psk_file", "psk_file /etc/mosquitto/psk"),
        ("psk_hint", "psk_hint hint"),
    ] {
        let body = format!("listener 1883\n{line}\n");
        refused(directive, &body);
        let said = reason(directive, &body, directive);
        assert!(said.contains("password_file"), "{directive}: {said}");
        assert!(!said.contains("mqttiumd_identities"), "{directive}: {said}");
    }
}

/// `user` and the ClientID settings are read.
#[test]
fn user_and_client_id_settings_are_read() {
    let parsed = accepted(
        "user",
        "user broker\nallow_zero_length_clientid false\nauto_id_prefix x-\nlistener 1883\n",
    );
    assert_eq!(parsed.user.as_deref(), Some("broker"));
    assert_eq!(
        parsed.listeners[0].security.allow_zero_length_clientid,
        Some(false)
    );
    assert_eq!(
        parsed.listeners[0].security.auto_id_prefix.as_deref(),
        Some("x-")
    );
    refused(
        "long-prefix",
        &format!("auto_id_prefix {}\n", "p".repeat(65)),
    );
}

/// The two time bounds `mqttiumd_tls_handshake_timeout` and
/// `mqttiumd_connect_timeout`, in seconds, as a file writes them.
/// The handshake and the CONNECT each have their own time: any of the one
/// goes with any of the other.
#[test]
fn a_tls_handshake_timeout_is_free_of_the_connect_timeout() {
    for (handshake, connect) in [(1, 60), (3, 3), (30, 1)] {
        accepted(
            "handshake-and-connect",
            &format!(
                "mqttiumd_tls_handshake_timeout {handshake}\nmqttiumd_connect_timeout {connect}\nlistener 8883\ncertfile s.pem\nkeyfile k.pem\nallow_anonymous true\n"
            ),
        );
    }
}

/// The start-up report does not warn of a short CONNECT timeout (a
/// takeover's successor has its budget extended by the closing flush
/// of the connection it replaces), and warns of an explicit
/// `mqttiumd_tls_max_handshakes` above a TLS listener's
/// `max_connections` (the smaller bound holds there); the start goes on.
#[test]
fn the_report_warns_of_bounds_a_relation_makes_shorter() {
    for connect in [1, 2, 3] {
        let (report, parsed) = parse(
            "connect-warning",
            &format!("mqttiumd_connect_timeout {connect}\nlistener 1883\nallow_anonymous true\n"),
        );
        assert!(report.ok && parsed.is_some(), "{:?}", report.errors);
        assert!(
            !report
                .warnings
                .iter()
                .any(|w| w.starts_with("mqttiumd_connect_timeout")),
            "{connect} s: {:?}",
            report.warnings
        );
    }
    let warning = "listener 8883 (address 127.0.0.1): mqttiumd_tls_max_handshakes 16 is above this listener's max_connections 10: at most 10 TLS handshakes are in progress at once there";
    let tls = "listener 8883 127.0.0.1\ncertfile s.pem\nkeyfile k.pem\nallow_anonymous true\nmax_connections 10\n";
    let plain = "listener 8883 127.0.0.1\nallow_anonymous true\nmax_connections 10\n";
    for (body, warned) in [
        (format!("mqttiumd_tls_max_handshakes 16\n{tls}"), true),
        (format!("mqttiumd_tls_max_handshakes 10\n{tls}"), false),
        // The default (64) is not the operator's: the smaller bound holds unwarned.
        (tls.to_owned(), false),
        (format!("mqttiumd_tls_max_handshakes 16\n{plain}"), false),
    ] {
        let (report, parsed) = parse("handshakes-warning", &body);
        assert!(report.ok && parsed.is_some(), "{:?}", report.errors);
        assert_eq!(
            report.warnings.iter().any(|w| w == warning),
            warned,
            "{body}: {:?}",
            report.warnings
        );
    }
}
