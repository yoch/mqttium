//! The records of one connection's life in the event journal allocate
//! nothing once the journal's buffer is warm, at either level, and a record
//! the level does not write is counted without being built.
//!
//! The global allocator of this test binary counts the allocations (and
//! reallocations) of the thread that asks, and the bytes they request. The
//! former cost is a reconstructed baseline, not a run of the former
//! revision: the runtime's former `json!` constructions of the six records
//! and the former formatting (`reference_line`, the former
//! `events::event_bytes`), copied verbatim, measured in this binary.
//!
//! The byte parity of the same records is tested in the product workspace
//! (`crates/mqttiumd/tests/wire/journal_lines.rs`).

// The only `unsafe` of this workspace: a global allocator cannot be written
// without it. It forwards every call to the system allocator.
#![allow(unsafe_code)]

use mqttiumd::codec::{Connect, Credentials, Version};
use mqttiumd::events::{Events, Level, lifecycle, operation};
use mqttiumd_contract::ids::{
    ConnectionGeneration, LogicalOwnerId, OperationId, OperationSeq, Revision, RunEpoch, SessionId,
    StoreIncarnation,
};
use mqttiumd_contract::packet::SharedBytes;
use mqttiumd_contract::session::{SessionCancellations, SessionChange, SessionExpiry};
use serde_json::{Value, json};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

/// What one thread allocated while it counted.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Allocations {
    /// Allocations and reallocations.
    count: u64,
    /// The bytes they requested.
    bytes: u64,
}

thread_local! {
    /// `Some` while this thread counts.
    static COUNT: Cell<Option<Allocations>> = const { Cell::new(None) };
}

struct Counting;

fn note(bytes: usize) {
    // During the teardown of a thread the cell may be gone; nothing is
    // being counted then.
    let _ = COUNT.try_with(|count| {
        if let Some(seen) = count.get() {
            count.set(Some(Allocations {
                count: seen.count + 1,
                bytes: seen.bytes + bytes as u64,
            }));
        }
    });
}

// SAFETY: every call is forwarded unchanged to the system allocator; the
// count touches a thread-local `Cell` and never allocates.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        note(layout.size());
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        note(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        note(size);
        unsafe { System.realloc(pointer, layout, size) }
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        unsafe { System.dealloc(pointer, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// Runs `call` and returns its result with what this thread allocated
/// meanwhile.
fn counted<T>(call: impl FnOnce() -> T) -> (T, Allocations) {
    COUNT.set(Some(Allocations::default()));
    let result = call();
    let seen = COUNT.take().expect("the count was started");
    (result, seen)
}

static NEXT: AtomicU64 = AtomicU64::new(0);

const MAX_RECORD: usize = 2048;

struct Directory(PathBuf);

impl Directory {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "mqttiumd-journal-alloc-{}-{}",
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
        credentials: Credentials::default(),
    }
}

/// One connection's life: accepted, CONNECT validated, session opened and
/// established, connection closed, session detached.
fn life(events: &Events, generation: ConnectionGeneration, connect: &Connect) {
    let by = op(1, 2, 3, generation.get());
    let session = SessionId::new(generation.get());
    let peer = "127.0.0.1:50000".parse().ok();
    lifecycle::connection_opened(events, generation, peer, 87_040).unwrap();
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
    lifecycle::connection_closed(
        events,
        generation,
        "client_disconnect",
        Some(123_456_789),
        [0; 3],
    )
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

/// The same life through the former construction and formatting: the
/// reconstructed baseline. Each record's fields are built and formatted
/// as the former `emit` did, then an empty record keeps the file write.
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

/// The witness of the allocations: the reconstructed former construction
/// allocates per record; the line writer allocates nothing once its buffer is warm.
#[test]
fn a_connection_life_is_journalled_without_allocating() {
    for level in [Level::Ops, Level::Audit] {
        let former = measure(level, former_life);
        let now = measure(level, life);
        println!(
            "{level:?}: one connection life (6 records): reconstructed former construction {} allocations, \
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
