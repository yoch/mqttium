//! A broker starts again on a store its own admissions could have filled.
//! More deliveries are queued for absent sessions here than the owner has
//! exchange slots: the start recovers each of them, and a session that
//! comes back is sent its queue.
//!
//! The store is filled through its own interface, with the limits of the
//! broker, then opened by the real executable.
#![cfg(target_os = "linux")]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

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
use mqttiumd_store_api::{AdminCommand, AdminDone, DurableStore, Limits};
use mqttiumd_store_sqlite::SqliteStore;

/// The limits every store of this broker holds, written out: they are part
/// of the store and compared when it is opened, so a build that changed one
/// would refuse the stores made before it.
const STORED: Limits = Limits {
    payload_bytes: PayloadBytes::new(256 * 1024 * 1024),
    references: References::new(65_536),
    exchange_slots: ExchangeSlots::new(32_768),
    receipt_slots: ReceiptSlots::new(65_536),
    max_targets_per_admission: 1_024,
    max_topic_bytes: 1_024,
    max_payload_bytes: 1_048_576,
    max_sessions: 4_096,
    max_route_targets: 1_024,
};

const INCARNATION: StoreIncarnation = StoreIncarnation::new(7);
const OWNER: LogicalOwnerId = LogicalOwnerId::new(0);
const TOPIC: &[u8] = b"queue";
/// 33 absent sessions hold 993 publications each: 32,769 deliveries, one
/// more than there are exchange slots, and each queue under the default
/// `max_queued_messages`.
const SESSIONS: usize = 33;
const PUBLICATIONS: u64 = 993;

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

/// Queues `PUBLICATIONS` messages for each of `SESSIONS` absent sessions.
fn fill(store: &mut impl DurableStore) {
    let producer = create_session(store, b"producer".to_vec());
    let mut route_revision = Revision::new(0);
    let targets: Vec<SessionId> = (0..SESSIONS)
        .map(|index| {
            let session = create_session(store, client(index));
            match store.admin(AdminCommand::AddRoute {
                topic: TOPIC.to_vec(),
                session,
                qos: Qos::AtLeastOnce,
            }) {
                Ok(AdminDone::RouteAdded {
                    route_revision: now,
                }) => route_revision = now,
                other => panic!("the route was not added: {other:?}"),
            }
            session
        })
        .collect();
    let ledger = store.ledger().unwrap();
    let command = OpenEpoch {
        attempt: OpeningAttempt {
            startup: StartupNonce::new([1; 16]),
            ticket: OpeningTicket::new(1),
        },
        incarnation: ledger.incarnation(),
        after: ledger.last_opened(),
    };
    let epoch = match store.open_epoch(&command).unwrap() {
        OpeningOutcome::Committed(EpochOpened { epoch, .. }) => epoch,
        other => panic!("the epoch was not opened: {other:?}"),
    };
    for sequence in 1..=PUBLICATIONS {
        let command = admission(epoch, route_revision, producer, sequence, &targets);
        match store.apply(&command).reply() {
            StoreReply::Outcome(StoreOutcome::Committed(_)) => {}
            other => panic!("publication {sequence} was not admitted: {other:?}"),
        }
    }
    let accounts = store.snapshot().unwrap().accounts;
    assert_eq!(
        accounts.references.get(),
        SESSIONS as u64 * PUBLICATIONS,
        "every delivery is queued"
    );
}

fn admission(
    epoch: RunEpoch,
    route_revision: Revision,
    producer: SessionId,
    sequence: u64,
    targets: &[SessionId],
) -> StoreCommand {
    let payload = format!("{sequence}").into_bytes();
    let length = PayloadBytes::new(payload.len() as u64);
    let publication = PublicationId::new(INCARNATION, epoch, OWNER, PublicationSeq::new(sequence));
    let targets: Vec<Target> = targets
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
        route_revision,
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
        payload: Some(SharedBytes::copy_from(&payload, 1024).unwrap()),
    }
}

struct Broker {
    child: Child,
    addr: SocketAddr,
}

impl Broker {
    fn start(db: &Path, mode: &str) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
            .args(["--db", db.to_str().unwrap(), "--listen", "127.0.0.1:0"])
            .args(["--storage-mode", mode, "--existing-db"])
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
fn is_sent_its_queue(addr: SocketAddr, name: &[u8]) {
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
        let mut head = [0; 2];
        stream.read_exact(&mut head).unwrap();
        assert_eq!(head[0] & 0xf6, 0x32, "a QoS 1 PUBLISH");
        let mut body = vec![0; usize::from(head[1])];
        stream.read_exact(&mut body).unwrap();
        assert_eq!(&body[2..2 + TOPIC.len()], TOPIC);
        let payload = &body[4 + TOPIC.len()..];
        assert_eq!(payload, format!("{sequence}").as_bytes());
    }
}

/// Starts the broker twice on the store at `db`, stopped in between.
fn starts_twice(db: &Path, mode: &str) {
    for start in 0..2 {
        let broker = Broker::start(db, mode);
        is_sent_its_queue(broker.addr, &client(start));
        broker.stop();
    }
}

#[test]
fn a_durable_store_with_more_deliveries_than_exchange_slots_starts_again() {
    let directory = Directory::new("durable");
    let db = directory.0.join("store.sqlite");
    assert!(SESSIONS as u64 * PUBLICATIONS > STORED.exchange_slots.get());
    let mut store = SqliteStore::create(&db, INCARNATION, STORED).unwrap();
    fill(&mut store);
    drop(store);
    starts_twice(&db, "durable");
}

#[test]
fn the_limits_written_in_a_store_do_not_change() {
    assert_eq!(mqttiumd::writer::limits(), STORED);
}
