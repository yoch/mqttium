//! A broker starts again on a store its own admissions could have filled.
//! More deliveries are queued for absent sessions here than the owner has
//! exchange slots: the start recovers each of them, and a session that
//! comes back is sent its queue.
//!
//! The store is filled through its own interface, with the limits of the
//! broker, then opened by the real executable. The stores that fill an
//! account of the limits to its end take minutes, most of them to write:
//!
//! ```text
//! cargo test --release -p mqttiumd --test full_store_restart -- --ignored
//! ```
#![cfg(target_os = "linux")]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use mqttiumd_contract::capacity::{ExchangeSlots, PayloadBytes, ReceiptSlots, References};
use mqttiumd_contract::command::{
    AdmitPublication, Command as StoreCommand, Costs, DeliveryCause, FrozenRecipe, OpenEpoch,
    OpeningAttempt, OpeningTicket, PayloadRef, Recipe, Source, StartupNonce, Target, TargetVec,
};
use mqttiumd_contract::ids::{
    DeliveryId, ExchangeGeneration, ExchangeId, InboundPacketId, LogicalOwnerId, OperationId,
    OperationSeq, PayloadId, PayloadSeq, PublicationId, PublicationSeq, RequestId, RequestSeq,
    Revision, RunEpoch, SessionId, StoreIncarnation,
};
use mqttiumd_contract::outcome::{EpochOpened, OpeningOutcome, StoreOutcome, StoreReply};
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::receipts::{
    RECEIPT_CONTROL_RESERVE, ReceiptClosure, ReceiptCollection, ReceiptCollectionReply,
    ReceiptOrigin,
};
use mqttiumd_store_api::{
    AdminCommand, AdminDone, Budget, DurableStore, Limits, MESSAGE_BYTES, ReceiptLimit, Shares,
};
use mqttiumd_store_volatile::{LogStore, VolatileHandle};

/// The limits of the first stores of this broker, written out: they are part
/// of the store and compared when it is opened, so a build that lowered one
/// could refuse the stores made before it. The exchange slots and the receivers
/// of a message are more now.
const STORED: Limits = Limits {
    // Messages may take seven eighths of it: what `EVERY_PAYLOAD_BYTE` holds.
    budget: Budget::of(256 * (1_048_576 + TOPIC.len() as u64 + MESSAGE_BYTES) / 7 * 8 + 8),
    references: Shares::of(65_536),
    exchange_slots: ExchangeSlots::new(32_768),
    receipt_slots: ReceiptLimit::of(65_536),
    max_targets_per_admission: 1_024,
    max_topic_bytes: 65_535,
    max_payload_bytes: 1_048_576,
    max_sessions: 4_096,
    max_subscriptions: 20_480,
    max_subscriptions_per_session: 16_384,
    max_route_targets: 1_024,
    max_retained_topics: 4_096,
    max_wills: 4_096,
};

const INCARNATION: StoreIncarnation = StoreIncarnation::new(7);
const OWNER: LogicalOwnerId = LogicalOwnerId::new(0);
const TOPIC: &[u8] = b"queue";

/// What a store is filled with.
struct Shape {
    /// Receipts of an earlier run, with the origin that run registered.
    receipts: u64,
    /// The absent sessions that each publication is queued for.
    queued: usize,
    /// Sessions with no queue.
    idle: usize,
    /// Filters of each session, the topic of the publications included.
    filters: usize,
    publications: u64,
    /// The last publications, those a `log` store starts with in its log:
    /// each is one write to the medium. The others are in its image.
    logged: u64,
    payload_bytes: usize,
}

/// 32,769 deliveries, one more than there are exchange slots; each queue is
/// under the default `max_queued_messages`.
const PAST_THE_EXCHANGE_SLOTS: Shape = Shape {
    receipts: 0,
    queued: 33,
    idle: 0,
    filters: 1,
    publications: 993,
    logged: 64,
    payload_bytes: 8,
};
/// More receipts and origins than a start once collected before it gave up.
const MANY_RECEIPTS: Shape = Shape {
    receipts: 128 * 128,
    queued: 1,
    idle: 0,
    filters: 1,
    publications: 8,
    logged: 8,
    payload_bytes: 8,
};
/// Every reference the messages may hold, seven eighths of them, every session
/// (the producer is one), every subscription but for four, and every receipt
/// but for those a run keeps for itself.
const EVERY_ROW: Shape = Shape {
    receipts: 65_536 - 896 - RECEIPT_CONTROL_RESERVE,
    queued: 64,
    idle: 4_095 - 64,
    filters: 4,
    publications: 896,
    logged: 896,
    payload_bytes: 8,
};
/// The whole payload account, for one absent session.
const EVERY_PAYLOAD_BYTE: Shape = Shape {
    receipts: 0,
    queued: 1,
    idle: 0,
    filters: 1,
    publications: 256,
    logged: 256,
    payload_bytes: 1_048_576,
};

impl Shape {
    /// The payload of the publication `sequence`: its number, padded.
    fn payload(&self, sequence: u64) -> Vec<u8> {
        let mut payload = sequence.to_be_bytes().to_vec();
        payload.resize(self.payload_bytes, b'x');
        payload
    }
}

struct Directory(PathBuf);

impl Directory {
    fn new(name: &str) -> Self {
        let path =
            std::env::temp_dir().join(format!("mqttiumd-full-store-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn client(index: usize) -> Vec<u8> {
    format!("absent-{index}").into_bytes()
}

fn create_session(store: &mut impl DurableStore, client_id: Vec<u8>) -> SessionId {
    match store.admin(AdminCommand::CreateSession { client_id }) {
        Ok(AdminDone::SessionCreated { session, .. }) => session,
        other => panic!("the session was not created: {other:?}"),
    }
}

/// Opens the epoch of a run.
fn open_epoch(store: &mut impl DurableStore, run: u8) -> RunEpoch {
    let ledger = store.ledger().unwrap();
    let command = OpenEpoch {
        attempt: OpeningAttempt {
            startup: StartupNonce::new([run; 16]),
            ticket: OpeningTicket::new(1),
        },
        incarnation: ledger.incarnation(),
        after: ledger.last_opened(),
    };
    match store.open_epoch(&command).unwrap() {
        OpeningOutcome::Committed(EpochOpened { epoch, .. }) => epoch,
        other => panic!("the epoch was not opened: {other:?}"),
    }
}

/// A run that registered one origin and left `count` receipts.
fn leave_receipts(store: &mut impl DurableStore, count: u64) {
    let epoch = open_epoch(store, 1);
    let operation =
        |owner, sequence| OperationId::new(INCARNATION, epoch, owner, OperationSeq::new(sequence));
    let registered = store.collect_receipts(ReceiptCollection {
        closure: ReceiptClosure::empty(ReceiptOrigin::of(operation(LogicalOwnerId::new(1), 1))),
        limit: 1,
    });
    assert!(
        matches!(registered, Ok(ReceiptCollectionReply::Applied { .. })),
        "{registered:?}"
    );
    for sequence in 1..=count {
        let resolved = store.resolve_and_fence(operation(OWNER, sequence));
        assert!(resolved.fenced_now, "receipt {sequence}");
    }
}

/// The sessions a store holds, and what an admission names of them.
struct Subscribed {
    producer: SessionId,
    targets: Vec<SessionId>,
    route_revision: Revision,
}

fn subscribe(store: &mut impl DurableStore, shape: &Shape) -> Subscribed {
    let producer = create_session(store, b"producer".to_vec());
    let mut route_revision = Revision::new(0);
    let mut targets = Vec::new();
    for index in 0..shape.queued + shape.idle {
        let session = create_session(store, client(index));
        let queued = index < shape.queued;
        if queued {
            targets.push(session);
        }
        for filter in 0..shape.filters {
            let topic = if queued && filter == 0 {
                TOPIC.to_vec()
            } else {
                format!("other/{index}/{filter}").into_bytes()
            };
            match store.admin(AdminCommand::AddRoute {
                topic,
                session,
                qos: Qos::AtLeastOnce,
            }) {
                Ok(AdminDone::RouteAdded {
                    route_revision: now,
                }) => route_revision = now,
                other => panic!("the route was not added: {other:?}"),
            }
        }
    }
    Subscribed {
        producer,
        targets,
        route_revision,
    }
}

/// Queues `publications` of `shape`, admitted in `epoch`, for the sessions
/// it names.
fn publish(
    store: &mut impl DurableStore,
    shape: &Shape,
    epoch: RunEpoch,
    subscribed: &Subscribed,
    publications: std::ops::RangeInclusive<u64>,
) {
    let last = *publications.end();
    for sequence in publications {
        let payload = shape.payload(sequence);
        let command = admission(epoch, subscribed, sequence, &payload);
        match store.apply(&command).reply() {
            StoreReply::Outcome(StoreOutcome::Committed(_)) => {}
            other => panic!("publication {sequence} was not admitted: {other:?}"),
        }
    }
    let accounts = store.snapshot().unwrap().accounts;
    assert_eq!(
        accounts.references.get(),
        shape.queued as u64 * last,
        "every delivery is queued"
    );
}

fn admission(
    epoch: RunEpoch,
    subscribed: &Subscribed,
    sequence: u64,
    payload: &[u8],
) -> StoreCommand {
    let producer = subscribed.producer;
    let length = PayloadBytes::new(payload.len() as u64);
    let publication = PublicationId::new(INCARNATION, epoch, OWNER, PublicationSeq::new(sequence));
    let targets: Vec<Target> = subscribed
        .targets
        .iter()
        .zip(0u32..)
        .map(|(&session, index)| Target {
            session,
            session_revision: Revision::new(1),
            delivery: DeliveryId { publication, index },
            effective_qos: Qos::AtLeastOnce,
            cause: DeliveryCause::LiveExact,
        })
        .collect();
    let recipe = Recipe::AdmitPublication(AdmitPublication {
        operation: OperationId::new(INCARNATION, epoch, OWNER, OperationSeq::new(sequence)),
        request: RequestId::new(INCARNATION, epoch, OWNER, RequestSeq::new(sequence)),
        publication,
        source: Source {
            session: producer,
            session_revision: Revision::new(1),
            packet_id: InboundPacketId::new(1).unwrap(),
            exchange: ExchangeId {
                session: producer,
                generation: ExchangeGeneration::new(sequence),
            },
        },
        route_revision: subscribed.route_revision,
        qos: Qos::AtLeastOnce,
        retain: false,
        topic: SharedBytes::copy_from(TOPIC, 256).unwrap(),
        payload: PayloadRef {
            id: PayloadId::new(INCARNATION, epoch, OWNER, PayloadSeq::new(sequence)),
            length,
        },
        costs: Costs {
            payload_bytes: length,
            references: References::new(targets.len() as u64),
            exchange_slots: ExchangeSlots::new(0),
            receipt_slots: ReceiptSlots::new(1),
        },
        targets: TargetVec::from_slice(&targets, targets.len()).unwrap(),
    });
    StoreCommand {
        recipe: FrozenRecipe::freeze(recipe).unwrap(),
        payload: Some(SharedBytes::copy_from(payload, STORED.max_payload_bytes).unwrap()),
        digest: None,
    }
}

struct Broker {
    child: Child,
    addr: SocketAddr,
}

impl Broker {
    fn start(db: &Path, mode: &str) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
            .args(["--existing-db", db.to_str().unwrap()])
            .args([
                "--stored-messages-limit",
                // The messages and the Wills have eight ninths of it.
                &(STORED.budget.stored / 8 * 9).to_string(),
            ])
            .args(["--listen", "127.0.0.1:0", "--storage-mode"])
            .args(mode.split(' '))
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut reader = BufReader::new(child.stdout.take().unwrap());
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        let Some(addr) = line
            .strip_prefix("mqttiumd ready ")
            .and_then(|rest| rest.split_whitespace().next())
            .and_then(|text| text.parse().ok())
        else {
            let _ = child.kill();
            let _ = child.wait();
            let mut stderr = String::new();
            let _ = child.stderr.take().unwrap().read_to_string(&mut stderr);
            panic!("{mode} did not start again: {line:?}\n{stderr}");
        };
        std::thread::spawn(move || std::io::copy(&mut reader, &mut std::io::sink()));
        Self { child, addr }
    }

    /// Stops the broker as a service manager does; its exit status is 0.
    fn stop(mut self) {
        nix::sys::signal::kill(
            nix::unistd::Pid::from_raw(i32::try_from(self.child.id()).unwrap()),
            nix::sys::signal::Signal::SIGTERM,
        )
        .unwrap();
        let status = self.child.wait().unwrap();
        assert!(status.success(), "{status:?}");
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// The session `name` comes back and is sent its queue in order; it
/// acknowledges nothing, so the store keeps everything.
fn is_sent_its_queue(addr: SocketAddr, name: &[u8], shape: &Shape) {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut connect = vec![0x10, u8::try_from(12 + name.len()).unwrap()];
    connect.extend_from_slice(&[0, 4, b'M', b'Q', b'T', b'T', 4, 0, 0, 60, 0]);
    connect.push(u8::try_from(name.len()).unwrap());
    connect.extend_from_slice(name);
    stream.write_all(&connect).unwrap();
    let mut connack = [0; 4];
    stream.read_exact(&mut connack).unwrap();
    assert_eq!(connack, [0x20, 2, 1, 0], "the session is present");
    for sequence in 1..=8 {
        let mut byte = [0; 1];
        stream.read_exact(&mut byte).unwrap();
        assert_eq!(byte[0] & 0xf6, 0x32, "a QoS 1 PUBLISH");
        let mut length = 0;
        for shift in [0, 7, 14, 21] {
            stream.read_exact(&mut byte).unwrap();
            length |= usize::from(byte[0] & 0x7f) << shift;
            if byte[0] < 0x80 {
                break;
            }
        }
        let mut body = vec![0; length];
        stream.read_exact(&mut body).unwrap();
        assert_eq!(&body[2..2 + TOPIC.len()], TOPIC);
        let payload = &body[4 + TOPIC.len()..];
        assert!(payload == shape.payload(sequence), "message {sequence}");
    }
}

/// Fills a store of the storage mode `mode`, options of the broker after its
/// name included, then starts the broker twice on it, stopped in between. What the log holds is replayed by the first
/// start; the rest is written as one image.
fn starts_again(mode: &str, name: &str, shape: &Shape) {
    let directory = Directory::new(&format!("{}-{name}", mode.replace(' ', "")));
    let db = directory.0.join("store.sqlite");
    let started = Instant::now();
    let mut image = VolatileHandle::open_or_create(&db, INCARNATION, STORED, None, false).unwrap();
    leave_receipts(&mut *image, shape.receipts);
    let subscribed = subscribe(&mut *image, shape);
    let epoch = open_epoch(&mut *image, 2);
    let logged = if mode == "log" { shape.logged } else { 0 };
    let imaged = shape.publications - logged;
    publish(&mut *image, shape, epoch, &subscribed, 1..=imaged);
    image.save_snapshot().unwrap();
    drop(image);
    if logged > 0 {
        let mut log = LogStore::open_or_create(&db, INCARNATION, STORED, None, true).unwrap();
        let rest = imaged + 1..=shape.publications;
        publish(&mut log, shape, epoch, &subscribed, rest);
    }
    eprintln!("{mode} {name}: filled in {:?}", started.elapsed());
    for start in 0..2 {
        let started = Instant::now();
        let broker = Broker::start(&db, mode);
        eprintln!("{mode} {name}: ready in {:?}", started.elapsed());
        is_sent_its_queue(broker.addr, &client(start % shape.queued), shape);
        let stopped = Instant::now();
        broker.stop();
        eprintln!("{mode} {name}: stopped in {:?}", stopped.elapsed());
    }
}

#[test]
fn a_durable_store_with_more_deliveries_than_exchange_slots_starts_again() {
    assert!(33 * 993 > STORED.exchange_slots.get());
    starts_again("durable", "slots", &PAST_THE_EXCHANGE_SLOTS);
}

#[test]
fn a_log_with_more_deliveries_than_exchange_slots_starts_again() {
    starts_again("log", "slots", &PAST_THE_EXCHANGE_SLOTS);
}

#[test]
fn a_volatile_store_with_more_deliveries_than_exchange_slots_starts_again() {
    let mode = "volatile --snapshot-interval 3600";
    starts_again(mode, "slots", &PAST_THE_EXCHANGE_SLOTS);
}

#[test]
fn delivery_shards_start_again_with_more_deliveries_than_exchange_slots() {
    let mode = "durable --delivery-shards 2";
    starts_again(mode, "slots", &PAST_THE_EXCHANGE_SLOTS);
}

#[test]
fn a_durable_store_with_many_closed_receipts_starts_again() {
    starts_again("durable", "receipts", &MANY_RECEIPTS);
}

#[test]
fn a_log_with_many_closed_receipts_starts_again() {
    starts_again("log", "receipts", &MANY_RECEIPTS);
}

#[test]
#[ignore = "takes minutes: see the head of the file"]
fn a_durable_store_with_every_row_starts_again() {
    starts_again("durable", "rows", &EVERY_ROW);
}

#[test]
#[ignore = "takes minutes: see the head of the file"]
fn a_log_with_every_row_starts_again() {
    starts_again("log", "rows", &EVERY_ROW);
}

#[test]
#[ignore = "takes minutes: see the head of the file"]
fn a_durable_store_with_every_payload_byte_starts_again() {
    starts_again("durable", "payload", &EVERY_PAYLOAD_BYTE);
}

#[test]
#[ignore = "takes minutes: see the head of the file"]
fn a_log_with_every_payload_byte_starts_again() {
    starts_again("log", "payload", &EVERY_PAYLOAD_BYTE);
}

/// Every limit, by its name. What each message takes of the budget is none: a
/// store whose messages count for more than when they came opens above its
/// limit. Nor is what the receipts keep for the work that the store has.
fn each_limit(limits: Limits) -> [(&'static str, u64); 16] {
    let Limits {
        budget:
            Budget {
                stored,
                retained,
                wills,
                message: _,
                recipient: _,
            },
        references,
        exchange_slots,
        receipt_slots: ReceiptLimit { slots, control: _ },
        max_targets_per_admission,
        max_topic_bytes,
        max_payload_bytes,
        max_sessions,
        max_subscriptions,
        max_subscriptions_per_session,
        max_route_targets,
        max_retained_topics,
        max_wills,
    } = limits;
    [
        ("budget", stored),
        ("budget of the retained messages", retained),
        ("budget of the Wills", wills),
        ("references", references.whole),
        ("references of the Wills", references.wills),
        ("exchange_slots", exchange_slots.get()),
        ("receipt_slots", slots),
        (
            "max_targets_per_admission",
            max_targets_per_admission as u64,
        ),
        ("max_topic_bytes", max_topic_bytes as u64),
        ("max_payload_bytes", max_payload_bytes as u64),
        ("max_sessions", max_sessions as u64),
        ("max_subscriptions", max_subscriptions as u64),
        (
            "max_subscriptions_per_session",
            max_subscriptions_per_session as u64,
        ),
        ("max_route_targets", max_route_targets as u64),
        ("max_retained_topics", max_retained_topics as u64),
        ("max_wills", max_wills as u64),
    ]
}

#[test]
fn no_limit_written_in_a_store_is_lower_now() {
    let now = each_limit(mqttiumd::writer::limits(STORED.budget.stored));
    for ((limit, now), (_, stored)) in now.into_iter().zip(each_limit(STORED)) {
        assert!(now >= stored, "{limit}: {now} now, {stored} in a store");
    }
}
