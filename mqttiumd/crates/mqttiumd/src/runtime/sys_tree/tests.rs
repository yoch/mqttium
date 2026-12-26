use super::*;

/// The topics that Mosquitto 2.1.4 names (`sys_tree.c`) and this broker has,
/// but for the loads.
const NAMES: [&str; 24] = [
    "bytes/received",
    "bytes/sent",
    "clients/active",
    "clients/connected",
    "clients/disconnected",
    "clients/expired",
    "clients/inactive",
    "clients/maximum",
    "clients/total",
    "connections/socket/count",
    "messages/received",
    "messages/sent",
    "messages/stored",
    "publish/bytes/received",
    "publish/bytes/sent",
    "publish/messages/dropped",
    "publish/messages/received",
    "publish/messages/sent",
    "retained messages/count",
    "store/messages/bytes",
    "store/messages/count",
    "subscriptions/count",
    "uptime",
    "version",
];

const LOADS: [&str; 9] = [
    "bytes/received",
    "bytes/sent",
    "connections",
    "messages/received",
    "messages/sent",
    "publish/dropped",
    "publish/received",
    "publish/sent",
    "sockets",
];

/// What the topic `name` says.
fn said(sys: &SysTree, name: &str) -> String {
    String::from_utf8(sys.topics[name].text.as_slice().to_vec()).unwrap()
}

fn loads(sys: &SysTree, flow: &str) -> [String; 3] {
    ["1min", "5min", "15min"].map(|window| said(sys, &format!("load/{flow}/{window}")))
}

/// The names of the topics that the last reading changed.
fn changed(sys: &mut SysTree) -> Vec<String> {
    (sys.topics.iter_mut())
        .filter_map(|(name, topic)| std::mem::take(&mut topic.changed).then(|| name.clone()))
        .collect()
}

/// A broker that follows another in one process counts what it carried itself.
#[test]
fn the_sums_are_those_since_the_start() {
    let own = Traffic {
        bytes_sent: 7,
        packets_received: 1,
        ..Traffic::default()
    };
    let before = figures().carried;
    assert_eq!(before.plus(own).since(before), own);
}

/// Distinct figures, so that a value under another's name is seen.
fn figures() -> Figures {
    Figures {
        owner: Population {
            sessions: 12,
            connected: 5,
            subscriptions: 31,
        },
        stored: StoredMessages {
            count: 41,
            payload_bytes: 42,
            retained: 43,
        },
        carried: Traffic {
            bytes_received: 51,
            bytes_sent: 52,
            packets_received: 53,
            packets_sent: 54,
            publishes_sent: 55,
            payload_sent: 56,
        },
        counts: Counts {
            sockets: 61,
            connects: 62,
            publishes: 63,
            payload_bytes: 64,
            expired: 65,
        },
        dropped: 71,
    }
}

#[test]
fn each_topic_says_its_own_figure() {
    let start = Instant::now();
    let mut sys = SysTree::new(10, start);
    sys.read(start + Duration::from_millis(61_900), &figures());
    let loads = LOADS
        .iter()
        .flat_map(|flow| ["1min", "5min", "15min"].map(|window| format!("load/{flow}/{window}")));
    let mut names: Vec<_> = NAMES.map(str::to_owned).into_iter().chain(loads).collect();
    names.sort();
    assert_eq!(sys.topics.keys().cloned().collect::<Vec<_>>(), names);
    for (name, topic) in &sys.topics {
        let full = format!("$SYS/broker/{name}");
        assert_eq!(topic.name.as_slice(), full.as_bytes());
    }
    for (name, text) in [
        (
            "version",
            concat!("mqttiumd version ", env!("CARGO_PKG_VERSION")),
        ),
        ("uptime", "61 seconds"),
        ("clients/total", "12"),
        ("clients/maximum", "12"),
        ("clients/connected", "5"),
        ("clients/active", "5"),
        ("clients/disconnected", "7"),
        ("clients/inactive", "7"),
        ("clients/expired", "65"),
        ("subscriptions/count", "31"),
        ("messages/stored", "41"),
        ("store/messages/count", "41"),
        ("store/messages/bytes", "42"),
        ("retained messages/count", "43"),
        ("bytes/received", "51"),
        ("bytes/sent", "52"),
        ("messages/received", "53"),
        ("messages/sent", "54"),
        ("publish/messages/sent", "55"),
        ("publish/bytes/sent", "56"),
        ("connections/socket/count", "61"),
        ("publish/messages/received", "63"),
        ("publish/bytes/received", "64"),
        ("publish/messages/dropped", "71"),
    ] {
        assert_eq!(said(&sys, name), text, "{name}");
    }
    // Sixty times the figure over 61.9 s, and what is left of nothing.
    let average = |figure: f64| {
        let share = 1.0 - (-61.9f64 / 60.0).exp();
        format!("{:.2}", figure * 60.0 / 61.9 * share)
    };
    for (flow, figure) in [
        ("bytes/received", 51.0),
        ("bytes/sent", 52.0),
        ("messages/received", 53.0),
        ("messages/sent", 54.0),
        ("publish/sent", 55.0),
        ("sockets", 61.0),
        ("connections", 62.0),
        ("publish/received", 63.0),
        ("publish/dropped", 71.0),
    ] {
        assert_eq!(said(&sys, &format!("load/{flow}/1min")), average(figure));
    }
}

/// The averages of Mosquitto's `calc_load`, computed apart: 100 messages in ten
/// seconds, none in the next ten, 7 in 3.5 s, then ten minutes of nothing.
#[test]
fn the_loads_are_the_averages_of_mosquitto() {
    let mut now = Instant::now();
    let mut sys = SysTree::new(10, now);
    let mut figures = Figures::default();
    for (sent, after, expected) in [
        (100, 10_000, ["92.11", "19.67", "6.63"]),
        (100, 10_000, ["77.97", "19.03", "6.56"]),
        (107, 3_500, ["80.35", "20.20", "7.00"]),
        (107, 600_000, ["0.00", "2.73", "3.59"]),
    ] {
        now += Duration::from_millis(after);
        figures.carried.packets_sent = sent;
        sys.read(now, &figures);
        assert_eq!(loads(&sys, "messages/sent"), expected);
        assert_eq!(loads(&sys, "messages/received"), ["0.00"; 3]);
    }
}

/// The first reading says everything, a load as well; the next ones what has
/// changed. Two readings of one instant divide by nothing.
#[test]
fn a_reading_says_what_changed() {
    let start = Instant::now();
    let mut sys = SysTree::new(10, start);
    let mut figures = figures();
    sys.read(start, &figures);
    assert_eq!(changed(&mut sys).len(), NAMES.len() + 3 * LOADS.len());
    assert_eq!(loads(&sys, "sockets"), ["0.00"; 3]);
    sys.read(start, &figures);
    assert!(changed(&mut sys).is_empty());

    figures.owner.sessions = 11;
    figures.counts = Counts::default();
    let mut sys = SysTree::new(10, start);
    sys.read(start + Duration::from_secs(1), &Figures::default());
    changed(&mut sys);
    sys.read(
        start + Duration::from_secs(11),
        &Figures {
            owner: figures.owner,
            ..Figures::default()
        },
    );
    let clients = [
        "clients/active",
        "clients/connected",
        "clients/disconnected",
        "clients/inactive",
        "clients/maximum",
        "clients/total",
        "subscriptions/count",
        "uptime",
    ];
    assert_eq!(changed(&mut sys), clients);
}

/// Sessions that end leave the maximum where it was.
#[test]
fn the_maximum_is_the_highest_total_of_a_reading() {
    let mut now = Instant::now();
    let mut sys = SysTree::new(1, now);
    for (sessions, maximum) in [(1, "1"), (4, "4"), (2, "4"), (5, "5")] {
        now += Duration::from_secs(1);
        let owner = Population {
            sessions,
            ..Population::default()
        };
        sys.read(
            now,
            &Figures {
                owner,
                ..Figures::default()
            },
        );
        assert_eq!(said(&sys, "clients/total"), sessions.to_string());
        assert_eq!(said(&sys, "clients/maximum"), maximum);
    }
}
