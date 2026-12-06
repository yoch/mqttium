//! The records of a connection's life are written byte for byte as their
//! `serde_json` construction wrote them, and without allocating.
//!
//! Each record is written through `events::lifecycle` into one journal and
//! through the `Value` construction the runtime used before into another;
//! both files must equal the bytes of the former formatting (a sorted
//! `Value` record merged with the fields, serialised), reproduced here as
//! `reference_line`. The inputs are adversarial: extreme numbers, every
//! optional member present and absent, and codes with quotes, backslashes,
//! control characters, non-ASCII text and lengths on both sides of the
//! record budget.
//!
//! The global allocator of this binary counts the allocations of the
//! thread that asks: the records of one connection's life, once the
//! journal's buffer is warm, allocate nothing at either level.
use mqttiumd::codec::{Connect, Version};
use mqttiumd::events::{Events, Level, lifecycle, operation};
use mqttiumd_alloc_count::{Allocations, Counting, counted};
use mqttiumd_contract::ids::{
    ConnectionGeneration, LogicalOwnerId, OperationId, OperationSeq, Revision, RunEpoch, SessionId,
    StoreIncarnation,
};
use mqttiumd_contract::packet::SharedBytes;
use mqttiumd_contract::session::{
    SessionCancellations, SessionChange, SessionDetachment, SessionExpiry,
};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

#[global_allocator]
static ALLOCATOR: Counting = Counting;

static NEXT: AtomicU64 = AtomicU64::new(0);

struct Directory(PathBuf);

impl Directory {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "mqttiumd-journal-lines-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn journal(&self, name: &str, level: Level) -> (Events, PathBuf) {
        let path = self.0.join(name);
        (Events::open_at(&path, level).unwrap(), path)
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

const MAX_RECORD: usize = 2048;

/// The former formatting of a record (`events::event_bytes` before the
/// line writer), verbatim but for its error type.
fn reference_line(seq: u64, kind: &str, fields: &Value) -> Option<Vec<u8>> {
    let mut event = json!({
        "format": "mqttiumd.product-event",
        "schema_version": 1,
        "seq": seq.to_string(),
        "kind": kind,
        "pid": std::process::id(),
    });
    for (k, v) in fields.as_object()? {
        event[k] = v.clone();
    }
    let mut bytes = serde_json::to_vec(&event).unwrap();
    bytes.push(b'\n');
    (bytes.len() <= MAX_RECORD).then_some(bytes)
}

// The runtime's former constructions of the records, verbatim.

fn expiry_json(expiry: SessionExpiry) -> Value {
    match expiry {
        SessionExpiry::OnDisconnect => json!("OnDisconnect"),
        SessionExpiry::Never => json!("Never"),
        SessionExpiry::After(seconds) => json!({"After":seconds}),
    }
}

fn operation_text(id: OperationId) -> String {
    format!(
        "{}/{}/{}/{}",
        id.incarnation().get(),
        id.epoch().get(),
        id.owner().get(),
        id.sequence().get()
    )
}

fn old_connection_opened(generation: ConnectionGeneration, sendbuf: usize) -> Value {
    json!({
        "connection": generation.get().to_string(),
        "details": {"send_buffer_bytes": sendbuf},
    })
}

fn old_connection_refused(code: &str) -> Value {
    json!({"details":{"code":code}})
}

fn old_tls_authenticated(generation: ConnectionGeneration, handshake_us: u64) -> Value {
    json!({
        "connection": generation.get().to_string(),
        "details": {
            "version": "TLS1.3",
            "handshake_us": handshake_us,
        },
    })
}

fn old_connect_validated(generation: ConnectionGeneration, connect: &Connect) -> Value {
    json!({
        "connection": generation.get().to_string(),
        "details": {
            "protocol_level": connect.version.level(),
            "keep_alive": connect.keep_alive,
            "max_packet_size": connect.max_packet_size,
            "receive_maximum": connect.receive_maximum,
            "topic_alias_maximum": connect.topic_alias_maximum,
            "request_problem_information": connect.request_problem_information,
            "clean_start": connect.clean_start,
            "expiry": expiry_json(connect.expiry),
        },
    })
}

fn old_session_established(
    connection: Option<ConnectionGeneration>,
    changed_by: OperationId,
    session: SessionId,
    session_present: bool,
    expiry: SessionExpiry,
) -> Value {
    let mut fields = json!({
        "operation": operation(changed_by),
        "details": {
            "session": session.get().to_string(),
            "session_present": session_present,
            "expiry": expiry_json(expiry),
            "source": "lifecycle_commit",
        },
    });
    if let Some(generation) = connection {
        fields["connection"] = json!(generation.get().to_string());
    }
    fields
}

fn old_session_changed(
    connection: Option<ConnectionGeneration>,
    changed_by: OperationId,
    change: SessionChange,
) -> Value {
    let mut details = match change {
        SessionChange::Opened {
            session,
            revision,
            session_present,
            expiry,
            retired,
            route_revision,
            cancelled,
        } => json!({
            "action": "Opened",
            "session": session.get().to_string(),
            "revision": revision.get().to_string(),
            "session_present": session_present,
            "expiry": expiry_json(expiry),
            "retired_session": retired.map(|id|id.get().to_string()),
            "route_revision": route_revision.get().to_string(),
            "cancelled_inbound": cancelled.inbound,
            "cancelled_deliveries": cancelled.deliveries,
            "cancelled_routes": cancelled.routes,
        }),
        SessionChange::Detached {
            session,
            expiry,
            detached,
        } => {
            let mut details = json!({
                "action": "Detached",
                "session": session.get().to_string(),
                "expiry": expiry_json(expiry),
                "detached_by": operation_text(detached.operation),
            });
            if let Some(deadline) = detached.deadline {
                details["deadline"] = json!(deadline.to_string());
            }
            details
        }
        SessionChange::Closed {
            session,
            route_revision,
            cancelled,
        } => json!({
            "action": "Closed",
            "session": session.get().to_string(),
            "route_revision": route_revision.get().to_string(),
            "cancelled_inbound": cancelled.inbound,
            "cancelled_deliveries": cancelled.deliveries,
            "cancelled_routes": cancelled.routes,
        }),
    };
    let mut fields = json!({"operation":operation(changed_by),"details":details.take()});
    if let Some(generation) = connection {
        fields["connection"] = json!(generation.get().to_string());
    }
    fields
}

fn old_connection_closed(
    generation: ConnectionGeneration,
    code: &str,
    observed_monotonic_ns: Option<u64>,
) -> Value {
    let observed_monotonic_ns = observed_monotonic_ns.map(|ns| ns.to_string());
    let mut fields = json!({"connection":generation.get().to_string(),"details":{"code":code}});
    if let Some(ns) = observed_monotonic_ns {
        fields["details"]["observed_monotonic_ns"] = json!(ns);
    }
    fields
}

/// One record, both ways.
enum Record {
    Opened(ConnectionGeneration, usize),
    Refused(String),
    Tls(ConnectionGeneration, u64),
    Validated(ConnectionGeneration, Box<Connect>),
    Established(
        Option<ConnectionGeneration>,
        OperationId,
        SessionId,
        bool,
        SessionExpiry,
    ),
    Changed(Option<ConnectionGeneration>, OperationId, SessionChange),
    Closed(ConnectionGeneration, String, Option<u64>),
}

impl Record {
    fn kind(&self) -> &'static str {
        match self {
            Self::Opened(..) => "connection_opened",
            Self::Refused(..) => "connection_refused",
            Self::Tls(..) => "tls_authenticated",
            Self::Validated(..) => "connect_validated",
            Self::Established(..) => "session_established",
            Self::Changed(..) => "session_changed",
            Self::Closed(..) => "connection_closed",
        }
    }

    fn old(&self) -> Value {
        match self {
            Self::Opened(generation, sendbuf) => old_connection_opened(*generation, *sendbuf),
            Self::Refused(code) => old_connection_refused(code),
            Self::Tls(generation, us) => old_tls_authenticated(*generation, *us),
            Self::Validated(generation, connect) => old_connect_validated(*generation, connect),
            Self::Established(connection, by, session, present, expiry) => {
                old_session_established(*connection, *by, *session, *present, *expiry)
            }
            Self::Changed(connection, by, change) => old_session_changed(*connection, *by, *change),
            Self::Closed(generation, code, ns) => old_connection_closed(*generation, code, *ns),
        }
    }

    fn write(&self, events: &Events) -> std::io::Result<()> {
        match self {
            Self::Opened(generation, sendbuf) => {
                lifecycle::connection_opened(events, *generation, *sendbuf)
            }
            Self::Refused(code) => lifecycle::connection_refused(events, code),
            Self::Tls(generation, us) => lifecycle::tls_authenticated(events, *generation, *us),
            Self::Validated(generation, connect) => {
                lifecycle::connect_validated(events, *generation, connect)
            }
            Self::Established(connection, by, session, present, expiry) => {
                lifecycle::session_established(
                    events,
                    *connection,
                    *by,
                    *session,
                    *present,
                    *expiry,
                )
            }
            Self::Changed(connection, by, change) => {
                lifecycle::session_changed(events, *connection, *by, change)
            }
            Self::Closed(generation, code, ns) => {
                lifecycle::connection_closed(events, *generation, code, *ns)
            }
        }
    }
}

fn op(incarnation: u64, epoch: u64, owner: u64, sequence: u64) -> OperationId {
    OperationId::new(
        StoreIncarnation::new(incarnation),
        RunEpoch::new(epoch),
        LogicalOwnerId::new(owner),
        OperationSeq::new(sequence),
    )
}

fn connect(version: Version, expiry: SessionExpiry, max: bool, flags: bool) -> Connect {
    Connect {
        version,
        will: None,
        client_id: SharedBytes::copy_from(&[b'c'; 1024], 1024).unwrap(),
        clean_start: flags,
        expiry,
        keep_alive: if max { u16::MAX } else { 0 },
        max_packet_size: if max { u32::MAX } else { 1 },
        receive_maximum: if max { u16::MAX } else { 1 },
        topic_alias_maximum: if max { u16::MAX } else { 0 },
        request_problem_information: !flags,
    }
}

fn codes() -> Vec<String> {
    let mut codes: Vec<String> = [
        "",
        "client_disconnect",
        "\"",
        "\\",
        "a\"b\\c\nd\re\tf\u{8}g\u{c}h\u{0}i\u{1}j\u{1f}k\u{7f}l",
        "\u{2028}\u{2029}\u{feff}é€😀\u{10ffff}",
        "\\u0000\\\"",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    // Around the record budget: escaped control characters count six bytes.
    for length in [1_700, 1_900, 1_950, 2_000, 2_100, 5_000] {
        codes.push("x".repeat(length));
    }
    codes.push("\u{1}".repeat(330));
    codes.push("\u{1}".repeat(400));
    codes.push("€".repeat(700));
    codes
}

fn records() -> Vec<Record> {
    let generations = [
        ConnectionGeneration::new(1),
        ConnectionGeneration::new(u64::MAX),
    ];
    let operations = [op(1, 2, 3, 4), op(u64::MAX, 0, u64::MAX, 0)];
    let expiries = [
        SessionExpiry::OnDisconnect,
        SessionExpiry::Never,
        SessionExpiry::After(1),
        SessionExpiry::After(u32::MAX - 1),
    ];
    let cancellations = [
        SessionCancellations::default(),
        SessionCancellations {
            inbound: u32::MAX,
            deliveries: 7,
            routes: u32::MAX - 1,
        },
    ];
    let mut records = Vec::new();
    for generation in generations {
        for sendbuf in [0, 87_040, usize::MAX] {
            records.push(Record::Opened(generation, sendbuf));
        }
        for us in [0, 1_234, u64::MAX] {
            records.push(Record::Tls(generation, us));
        }
        for version in [Version::V311, Version::V5] {
            for expiry in expiries {
                for (max, flags) in [(false, false), (true, true), (false, true)] {
                    records.push(Record::Validated(
                        generation,
                        Box::new(connect(version, expiry, max, flags)),
                    ));
                }
            }
        }
        for code in codes() {
            for ns in [None, Some(0), Some(u64::MAX)] {
                records.push(Record::Closed(generation, code.clone(), ns));
            }
        }
    }
    for code in codes() {
        records.push(Record::Refused(code));
    }
    let connections = [None, Some(generations[0]), Some(generations[1])];
    for connection in connections {
        for by in operations {
            for (index, expiry) in expiries.into_iter().enumerate() {
                records.push(Record::Established(
                    connection,
                    by,
                    SessionId::new(u64::MAX / 3 * index as u64),
                    index % 2 == 0,
                    expiry,
                ));
                for cancelled in cancellations {
                    for retired in [
                        None,
                        Some(SessionId::new(0)),
                        Some(SessionId::new(u64::MAX)),
                    ] {
                        records.push(Record::Changed(
                            connection,
                            by,
                            SessionChange::Opened {
                                session: SessionId::new(u64::MAX),
                                revision: Revision::new(index as u64),
                                session_present: index % 2 == 1,
                                expiry,
                                retired,
                                route_revision: Revision::new(u64::MAX),
                                cancelled,
                            },
                        ));
                    }
                    records.push(Record::Changed(
                        connection,
                        by,
                        SessionChange::Closed {
                            session: SessionId::new(index as u64),
                            route_revision: Revision::new(u64::MAX - index as u64),
                            cancelled,
                        },
                    ));
                }
                for deadline in [None, Some(0), Some(u64::MAX)] {
                    for detached_by in operations {
                        records.push(Record::Changed(
                            connection,
                            by,
                            SessionChange::Detached {
                                session: SessionId::new(1),
                                expiry,
                                detached: SessionDetachment {
                                    operation: detached_by,
                                    deadline,
                                },
                            },
                        ));
                    }
                }
            }
        }
    }
    records
}

fn read(path: &Path) -> Vec<u8> {
    std::fs::read(path).unwrap()
}

/// Every migrated record, through the line writer and through the former
/// `Value` construction, is the former bytes; a record over the budget is
/// refused both ways and takes no sequence number.
#[test]
fn lifecycle_records_are_the_bytes_of_their_former_construction() {
    let directory = Directory::new();
    let (lines, lines_path) = directory.journal("lines.jsonl", Level::Audit);
    let (values, values_path) = directory.journal("values.jsonl", Level::Audit);
    let mut expected = Vec::new();
    let mut seq = 0;
    let mut kinds = std::collections::BTreeSet::new();
    let mut refused = 0;
    for record in records() {
        let old = record.old();
        let reference = reference_line(seq + 1, record.kind(), &old);
        let by_line = record.write(&lines);
        let by_value = values.emit(record.kind(), old);
        assert_eq!(by_line.is_ok(), reference.is_some(), "{}", record.kind());
        assert_eq!(by_value.is_ok(), reference.is_some(), "{}", record.kind());
        match reference {
            Some(bytes) => {
                expected.extend_from_slice(&bytes);
                seq += 1;
                kinds.insert(record.kind());
            }
            None => refused += 1,
        }
    }
    assert_eq!(kinds.len(), 7, "every migrated kind written");
    assert!(refused > 0, "the budget was crossed");
    let lines_bytes = read(&lines_path);
    assert_eq!(
        lines_bytes.len(),
        expected.len(),
        "the lines differ in length"
    );
    let first_difference = lines_bytes.iter().zip(&expected).position(|(a, b)| a != b);
    assert_eq!(first_difference, None, "the line writer's bytes differ");
    assert!(
        read(&values_path) == expected,
        "the Value path's bytes differ"
    );
}

/// Free-form records keep the former bytes: the record's own members are
/// merged among keys before, between and after them, a field of the same
/// name replaces one, and keys and strings are escaped as before.
#[test]
fn free_form_records_are_the_bytes_of_their_former_construction() {
    let directory = Directory::new();
    let (events, path) = directory.journal("values.jsonl", Level::Audit);
    let samples = [
        json!({}),
        json!({"details": {"z": 1, "a": [1, "two", null, 2.5, -3, {"b\"": "\u{0}"}]}}),
        json!({"kind": "replaced", "seq": 0, "aaa": true, "zzz": false}),
        json!({"format": {"nested": "\\"}, "pid": null, "schema_version": "x"}),
        json!({"é": "€", "\u{1}key": "\u{7f}", "Kind": 1, "kinda": -1, "p": 1e300}),
        json!({"connection": "1", "operation": operation(op(1, 2, 3, 4))}),
    ];
    let mut expected = Vec::new();
    for (index, fields) in samples.into_iter().enumerate() {
        let kind = ["starting", "k\"i\\nd", "ready"][index % 3];
        expected.extend(reference_line(index as u64 + 1, kind, &fields).unwrap());
        events.emit(kind, fields).unwrap();
    }
    assert_eq!(
        String::from_utf8(read(&path)).unwrap(),
        String::from_utf8(expected).unwrap()
    );
    // A non-object is refused, as before, and takes no sequence number.
    assert!(events.emit("starting", json!([1])).is_err());
}

/// One connection's life: accepted, CONNECT validated, session opened and
/// established, connection closed, session detached.
fn life(events: &Events, generation: ConnectionGeneration, connect: &Connect) {
    let by = op(1, 2, 3, generation.get());
    let session = SessionId::new(generation.get());
    lifecycle::connection_opened(events, generation, 87_040).unwrap();
    lifecycle::connect_validated(events, generation, connect).unwrap();
    lifecycle::session_changed(
        events,
        Some(generation),
        by,
        &SessionChange::Opened {
            session,
            revision: Revision::new(1),
            session_present: false,
            expiry: connect.expiry,
            retired: None,
            route_revision: Revision::new(9),
            cancelled: SessionCancellations::default(),
        },
    )
    .unwrap();
    lifecycle::session_established(events, Some(generation), by, session, false, connect.expiry)
        .unwrap();
    lifecycle::connection_closed(events, generation, "client_disconnect", Some(123_456_789))
        .unwrap();
    lifecycle::session_changed(
        events,
        None,
        op(1, 2, 3, generation.get() + 1),
        &SessionChange::Closed {
            session,
            route_revision: Revision::new(10),
            cancelled: SessionCancellations::default(),
        },
    )
    .unwrap();
}

/// The same life through the former construction and formatting.
fn former_life(events: &Events, generation: ConnectionGeneration, connect: &Connect) {
    let by = op(1, 2, 3, generation.get());
    let session = SessionId::new(generation.get());
    let records = [
        (
            "connection_opened",
            old_connection_opened(generation, 87_040),
        ),
        (
            "connect_validated",
            old_connect_validated(generation, connect),
        ),
        (
            "session_changed",
            old_session_changed(
                Some(generation),
                by,
                SessionChange::Opened {
                    session,
                    revision: Revision::new(1),
                    session_present: false,
                    expiry: connect.expiry,
                    retired: None,
                    route_revision: Revision::new(9),
                    cancelled: SessionCancellations::default(),
                },
            ),
        ),
        (
            "session_established",
            old_session_established(Some(generation), by, session, false, connect.expiry),
        ),
        (
            "connection_closed",
            old_connection_closed(generation, "client_disconnect", Some(123_456_789)),
        ),
        (
            "session_changed",
            old_session_changed(
                None,
                op(1, 2, 3, generation.get() + 1),
                SessionChange::Closed {
                    session,
                    route_revision: Revision::new(10),
                    cancelled: SessionCancellations::default(),
                },
            ),
        ),
    ];
    for (kind, fields) in records {
        // The former `emit`: the fields built, then the record formatted.
        let line = reference_line(generation.get(), kind, &fields).unwrap();
        std::hint::black_box(line);
        events.emit(kind, json!({})).unwrap();
    }
}

fn measure(level: Level, life: fn(&Events, ConnectionGeneration, &Connect)) -> Allocations {
    let directory = Directory::new();
    let (events, _) = directory.journal("events.jsonl", level);
    let connect = connect(Version::V5, SessionExpiry::After(300), false, true);
    // A first life warms what is kept: the journal's buffer.
    life(&events, ConnectionGeneration::new(1), &connect);
    let ((), seen) = counted(|| life(&events, ConnectionGeneration::new(2), &connect));
    seen
}

/// The witness of the allocations: the former construction allocates per
/// record; the line writer allocates nothing once its buffer is warm.
#[test]
fn a_connection_life_is_journalled_without_allocating() {
    for level in [Level::Ops, Level::Audit] {
        let former = measure(level, former_life);
        let now = measure(level, life);
        println!(
            "{level:?}: one connection life (6 records): former construction {} allocations, \
             {} bytes; line writer {} allocations, {} bytes",
            former.count, former.bytes, now.count, now.bytes
        );
        assert!(former.count > 0, "the counter sees the former allocations");
        assert_eq!(now, Allocations::default(), "{level:?}");
    }
}

/// A record the level does not write is counted without being built.
#[test]
fn a_suppressed_record_costs_no_allocation() {
    let directory = Directory::new();
    let (events, _) = directory.journal("events.jsonl", Level::Ops);
    // The first count of a kind enters the interval's map.
    events.emit_with("will_installed", || json!({})).unwrap();
    events.emit_with("frame_queued", || json!({})).unwrap();
    let ((), seen) = counted(|| {
        events
            .emit_with("will_installed", || unreachable!("built at Level::Ops"))
            .unwrap();
        events
            .emit_with("frame_queued", || unreachable!("built at Level::Ops"))
            .unwrap();
    });
    assert_eq!(seen, Allocations::default());
}
