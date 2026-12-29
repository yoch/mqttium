//! What a transport says of the live messages in its output (`live`): each
//! counts once, whatever its end, and gives its memory back in that act.

use super::live::{FrameEnd, LiveEnd};
use super::*;
use crate::session_time::testing::{FakeClock, ticks_of};
use mqttiumd_contract::ids::{
    ConnectionGeneration, EffectSeq, LogicalOwnerId, RunEpoch, SessionId,
};
use mqttiumd_contract::live::{Freed, Line, LiveContent, LiveFrame, LiveMessage, RECEIVER_BYTES};
use mqttiumd_contract::message_expiry::{MessageExpiry, MessageTime, NANOS_PER_SECOND};
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::pubsub::{LiveOrigin, VolatilePublicationId};
use mqttiumd_store_api::SessionClockReading;
use std::net::TcpListener;

pub(super) const KEY: ConnectionKey = ConnectionKey {
    session: SessionId::new(1),
    generation: ConnectionGeneration::new(1),
};

pub(super) fn effect(sequence: u64) -> EffectId {
    EffectId {
        epoch: RunEpoch::new(1),
        owner: LogicalOwnerId::new(1),
        sequence: EffectSeq::new(sequence),
    }
}

const PUBLICATION: VolatilePublicationId = VolatilePublicationId {
    source: KEY,
    ingress_order: 7,
};
pub(super) const ORIGIN: LiveOrigin = LiveOrigin::Volatile {
    publication: PUBLICATION,
};

/// The frame `sequence`: a PUBLISH of `content` at QoS 0, which expires two
/// seconds after 100 if `expires`.
fn message(sequence: u64, content: &[u8], live: LiveFrame, expires: bool) -> Write {
    let encoded = codec::encode_qos0_expiring(
        &SharedBytes::copy_from(b"t", 1).unwrap(),
        &SharedBytes::copy_from(content, 100).unwrap(),
        false,
        expires.then_some(2),
    )
    .unwrap();
    Write {
        correlation: Some((effect(sequence), KEY)),
        bytes: FrameBytes::from(encoded.bytes),
        payload: None,
        expiry: expires.then(|| {
            Box::new(WriteExpiry {
                expiry: MessageExpiry {
                    observed: MessageTime { logical: 100 },
                    interval: 2,
                },
                value_offset: encoded.expiry_value_offset,
                started: false,
            })
        }),
        report: WriteReport::None,
        live: Some(live),
    }
}

fn acknowledgement(sequence: u64) -> Write {
    Write {
        correlation: Some((effect(sequence), KEY)),
        bytes: FrameBytes::from_slice(&[0x40, 2, 0, 1]),
        payload: None,
        expiry: None,
        report: WriteReport::Complete,
        live: None,
    }
}

impl Connection {
    /// `frame`, a live message that the test took out of the output of this
    /// connection, is written. Returns the record of it that was asked for.
    pub(crate) fn live_is_written(&self, frame: Write) -> Option<LiveEnd> {
        let (mut reports, mut left) = (Vec::new(), live::Left::default());
        Kept::from(frame).written(&mut reports, &mut left, &mut Traffic::default());
        self.core.say_left(&mut left);
        reports.pop().map(|report| match report {
            Report::Written(Written::Live(end)) => *end,
            _ => panic!("the record of a live message"),
        })
    }
}

/// A connection, its task, its client, and the list of the coordinator. The
/// broker's time is `now`.
pub(super) struct Bench {
    pub(super) connection: Connection,
    pub(super) task: Box<Task>,
    pub(super) peer: TcpStream,
    pub(super) ready: Arc<ReadyQueue>,
}

impl Bench {
    pub(super) fn new(now: u64) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server, _) = listener.accept().unwrap();
        let ready = ReadyQueue::new();
        let (core, connection) =
            open(server, Wake::new(), Some((Arc::clone(&ready), 1)), false).unwrap();
        let reading = SessionClockReading {
            domain: [1; 32],
            tick: now,
            civil: now,
        };
        let task = Box::new(Task {
            core,
            framing: Plain,
            clock: ticks_of(Arc::new(FakeClock::new(reading))),
            leftover: None,
            parser: Parser::default(),
            stalled: None,
            active: None,
            read_owed: true,
            short_rests: false,
            may_hold_wakes: false,
            watermark: Watermark::default(),
            paused: None,
        });
        Self {
            connection,
            task,
            peer,
            ready,
        }
    }

    pub(super) fn give(&self, frames: impl IntoIterator<Item = Write>) {
        for frame in frames {
            self.connection.try_send_outgoing(frame).unwrap();
        }
    }

    pub(super) fn turn(&mut self) -> Result<Turn, &'static str> {
        self.task.turn(&mut ReactorScratch::new())
    }

    pub(super) fn gone(&self) -> OutputMark {
        self.connection.core.output.gone()
    }

    pub(super) fn reports(&self) -> Vec<Written> {
        let mut written = Vec::new();
        self.connection.drain_written(&mut written, 16);
        written
    }

    /// Whether the coordinator is to visit the connection.
    fn listed(&self) -> bool {
        let mut ids = Vec::new();
        self.ready.drain_into(&mut ids);
        let _ = self.connection.take_activity();
        !ids.is_empty()
    }
}

/// What a message of `content` bytes that went to its one receiver counts.
pub(super) fn whole(content: u64) -> u64 {
    RECEIVER_BYTES + 1 + content
}

/// The frame of a message that counts `bytes`, for its one receiver.
pub(super) fn alone(bytes: u64) -> LiveFrame {
    LiveFrame::Whole {
        publication: PUBLICATION,
        bytes,
    }
}

#[test]
fn a_message_that_expired_in_the_output_gives_its_place_back() {
    let mut bench = Bench::new(100 + 2 * NANOS_PER_SECOND);
    assert!(
        bench
            .connection
            .await_output(Line::AtMostOnce, OutputMark::new(2, 1 + 7))
            .is_none()
    );
    bench.give([
        message(1, b"expired", alone(whole(7)), true),
        message(2, b"sent", alone(whole(4)), false),
    ]);
    bench.turn().unwrap();
    assert_eq!(bench.gone(), OutputMark::new(2, 1 + 7 + 1 + 4));
    let both = whole(7) + whole(4);
    assert_eq!(
        bench.ready.live.freed(),
        Freed {
            memory: both,
            writing: both,
            ..Freed::default()
        }
    );
    assert!(
        matches!(
            bench.reports().as_slice(),
            [Written::Live(end)] if matches!(**end, LiveEnd { origin: ORIGIN, end: FrameEnd::Expired, .. })
        ),
        "only the lost one has a report"
    );
    assert!(bench.listed());
    assert_eq!(
        bench.connection.output_passed(Line::AtMostOnce),
        Some(bench.gone())
    );
    let mut read = [0; 10];
    bench.peer.read_exact(&mut read).unwrap();
    assert_eq!(&read, b"\x30\x08\x00\x01t\x00sent");
}

#[test]
fn an_acknowledgement_takes_no_place_of_the_lane() {
    let mut bench = Bench::new(100);
    assert!(
        bench
            .connection
            .await_output(Line::AtMostOnce, OutputMark::new(2, 0))
            .is_none()
    );
    bench.give([
        acknowledgement(1),
        message(2, b"sent", alone(whole(4)), false),
        acknowledgement(3),
    ]);
    bench.turn().unwrap();
    assert_eq!(bench.gone(), OutputMark::new(1, 1 + 4));
    assert_eq!(bench.connection.output_passed(Line::AtMostOnce), None);
    assert_eq!(bench.reports().len(), 2, "those of the acknowledgements");
}

/// The frames written, and what the client acknowledges of them, are counted
/// without a report. A message that was lost is not one of them.
#[test]
fn the_messages_written_without_a_report_are_counted() {
    let directory = std::env::temp_dir().join(format!("mqttiumd-live-{}", std::process::id()));
    std::fs::create_dir(&directory).unwrap();
    let journal = directory.join("events.jsonl");
    let events = crate::events::Events::open_at(&journal, crate::events::Level::Ops).unwrap();
    let mut bench = Bench::new(100 + 2 * NANOS_PER_SECOND);
    bench.ready.live.count_in(events.live_counts());
    bench.give([
        message(1, b"expired", alone(whole(7)), true),
        message(2, b"sent", alone(whole(4)), false),
        message(3, b"sent", alone(whole(4)), false),
    ]);
    bench.turn().unwrap();
    assert_eq!(bench.reports().len(), 1, "that of the one that expired");
    bench.connection.run_exchanges(codec::Version::V5, 1);
    bench.give([window_tests::message(4, Qos::AtLeastOnce, 1, false)]);
    bench.turn().unwrap();
    bench.peer.write_all(&[0x40, 2, 0, 1]).unwrap();
    bench.task.readable(false);
    tls::tests::within("the acknowledgement was never read", || {
        bench.turn().unwrap();
        bench.connection.output_progress().received == 4
    });
    events.flush_tallies().unwrap();
    let counts = events.filed_for_test(&journal);
    std::fs::remove_dir_all(&directory).unwrap();
    let counts: serde_json::Value = serde_json::from_str(counts.trim()).unwrap();
    let counts = &counts["details"]["counts"];
    assert_eq!(counts["frame_written"], "3");
    assert_eq!(counts["puback_observed"], "1");
}

/// A turn that takes the output to no point that is waited for wakes nobody.
#[test]
fn a_message_that_leaves_wakes_nobody_who_does_not_wait() {
    let mut bench = Bench::new(100);
    bench.give([message(1, b"sent", alone(whole(4)), false)]);
    bench.turn().unwrap();
    assert_eq!(bench.gone(), OutputMark::new(1, 1 + 4));
    assert!(!bench.listed());
    // Asked for once it is there: answered at once, and by nobody else.
    let point = OutputMark::new(1, 1 + 4);
    assert_eq!(
        bench.connection.await_output(Line::AtMostOnce, point),
        Some(point)
    );
    assert!(!bench.listed());
}

/// What is left in the output of a connection that ends is lost, with one
/// report each, and gives its memory back. A content that another connection
/// still writes stays.
#[test]
fn the_messages_left_in_an_output_that_ends_give_their_memory_back() {
    let content = Arc::new(LiveContent::from(LiveMessage {
        access_revision: 0,
        origin: ORIGIN,
        topic: SharedBytes::copy_from(b"t", 1).unwrap(),
        payload: SharedBytes::copy_from(b"both", 4).unwrap(),
        expiry: None,
        properties: Default::default(),
    }));
    let given = content.given() + content.given();
    assert_eq!(given, whole(4) + whole(0));
    let mut bench = Bench::new(100);
    bench.give([
        message(1, b"both", LiveFrame::Shared(Arc::clone(&content)), false),
        message(2, b"alone", alone(whole(5)), false),
        acknowledgement(3),
    ]);
    bench.connection.close();
    let code = bench.turn().unwrap_err();
    bench.task.finish(code);
    let first = whole(0) + whole(5);
    assert_eq!(
        bench.ready.live.freed(),
        Freed {
            memory: first,
            writing: first,
            ..Freed::default()
        }
    );
    let gone = bench.connection.core.output.gone();
    assert_eq!(gone, OutputMark::new(2, 1 + 4 + 1 + 5));
    let mut lost = Vec::new();
    bench.connection.drain_written(&mut lost, 16);
    assert!(
        matches!(
            lost.as_slice(),
            [Written::Live(a), Written::Live(b), Written::Failed { .. }]
                if [a, b].iter().all(|lost| matches!(lost.end, FrameEnd::Failed { .. }))
        ),
        "{lost:?}"
    );
    // The last receiver.
    bench.ready.live.add(LiveFrame::Shared(content).end());
    let all = given + whole(5);
    assert_eq!(
        bench.ready.live.freed(),
        Freed {
            memory: all,
            writing: all,
            ..Freed::default()
        }
    );
}
