use super::*;
use crate::session_time::testing::{FakeClock, system, ticks_of};
use crate::session_time::{SessionClock, SystemClock, TimeError};
use mqttiumd_contract::ids::{
    ConnectionGeneration, EffectSeq, LogicalOwnerId, RunEpoch, SessionId,
};
use mqttiumd_contract::packet::SharedBytes;
use mqttiumd_store_api::SessionClockReading;
use std::cell::Cell;
use std::net::{Shutdown, TcpListener};
use std::thread;
use std::time::{Duration, Instant};

fn pair() -> (Connection, TcpStream) {
    pair_with_clock(system())
}

pub(super) fn socket_pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (server, _) = listener.accept().unwrap();
    (server, peer)
}

fn pair_with_clock(clock: Arc<BrokerClock>) -> (Connection, TcpStream) {
    let (server, peer) = socket_pair();
    (spawn_with_clock(server, clock).unwrap(), peer)
}

fn manual_pair() -> (Connection, TcpStream) {
    // Only the test drives this connection and reserves its I/O credits.
    let (server, peer) = socket_pair();
    let (_, connection) = open(server, Wake::new(), None, false).unwrap();
    (connection, peer)
}

/// The mark changes at every record (`Connection::heard_mark`), two
/// records read on a frozen clock, at the same instant, among them.
#[test]
fn two_records_at_one_instant_give_two_marks() {
    let heard = crate::sync::AtomicU64::new(0);
    store_heard(&heard, 41);
    let first = heard.load(Ordering::Relaxed);
    store_heard(&heard, 41);
    let second = heard.load(Ordering::Relaxed);
    assert_ne!(second, first, "two records left the mark unchanged");
    assert_eq!(first, 42, "the first record stores its instant");
}

#[test]
fn a_borrowed_ingress_batch_keeps_capacity_for_its_unconsumed_suffix() {
    let (connection, _peer) = pair();
    let packet = |id: u8| Incoming::Packet {
        first: 0x30,
        body: FrameBytes::from_slice(&[id]),
        observed: Ok(MessageTime { logical: 1 }),
    };
    let core = &connection.core;
    let mut fresh: Vec<_> = (0..INPUT_SLOTS as u8).map(packet).collect();
    let mut stalled = None;
    assert!(core.push_incoming_batch(&mut fresh, &mut stalled).unwrap());
    let mut batch = VecDeque::new();
    let mut loan = connection.incoming_batch().unwrap();
    loan.take(&mut batch, 8);
    assert_eq!(batch.len(), 8);
    // The producer runs again before the coordinator knows how much of
    // this batch it can consume. It must retain the new packet itself.
    assert_eq!(core.incoming_free_slots(), 0);
    let new = core.push_incoming_one(packet(INPUT_SLOTS as u8)).unwrap();
    assert!(new.is_some());
    batch.pop_front().unwrap();
    loan.finish(&mut batch);
    assert_eq!(core.incoming_free_slots(), 1);
    assert!(core.push_incoming_one(new.unwrap()).unwrap().is_none());
    let mut all = VecDeque::new();
    connection.drain_incoming(&mut all, INPUT_SLOTS);
    let ids: Vec<_> = all
        .into_iter()
        .map(|item| match item {
            Incoming::Packet { body, .. } => body[0],
            _ => panic!("expected the ordered input stream"),
        })
        .collect();
    assert_eq!(ids, (1..=INPUT_SLOTS as u8).collect::<Vec<_>>());
}

#[test]
fn fresh_reports_reach_the_coordinator_while_input_waits() {
    let (connection, _peer) = pair();
    let (effect, key) = correlation(1).unwrap();
    let mut stalled = Some(Box::new(StalledState {
        held: VecDeque::from([Incoming::Authenticated {
            at: Instant::now(),
            elapsed: Duration::ZERO,
        }]),
        ..StalledState::default()
    }));
    let mut fresh = vec![
        Report::Progress(WireProgress {
            effect,
            connection: key,
        }),
        Report::Written(Written::Complete {
            correlation: Some((effect, key)),
            bytes: 4,
        }),
    ];
    assert!(
        connection
            .core
            .flush_reports(&mut fresh, &mut stalled)
            .unwrap()
    );
    assert!(
        fresh.is_empty(),
        "the reactor reuses its scratch after this call"
    );
    assert_eq!(stalled.as_ref().unwrap().held.len(), 1);
    let mut progress = Vec::new();
    connection.drain_wire_progress(&mut progress, WIRE_PROGRESS_SLOTS);
    assert!(matches!(progress.as_slice(), [p] if (p.effect, p.connection) == (effect, key)));
    let mut written = Vec::new();
    connection.drain_written(&mut written, WRITTEN_SLOTS);
    assert!(
        matches!(written.as_slice(), [Written::Complete { correlation: Some(ids), bytes: 4 }] if *ids == (effect, key))
    );
}

#[test]
fn fresh_reports_preserve_lane_capacity_and_retry_in_order() {
    let (connection, _peer) = pair();
    let mut stalled = None;
    let flush = |fresh: &mut Vec<Report>, stalled: &mut Option<Box<StalledState>>| {
        connection.core.flush_reports(fresh, stalled).unwrap()
    };
    let complete = |n| {
        Report::Written(Written::Complete {
            correlation: correlation(n),
            bytes: 4,
        })
    };
    let progress = |n| {
        let (effect, connection) = correlation(n).unwrap();
        Report::Progress(WireProgress { effect, connection })
    };
    for count in 1..WRITTEN_SLOTS {
        flush(&mut vec![complete(count as u64)], &mut stalled);
    }
    for count in 1..WIRE_PROGRESS_SLOTS {
        flush(&mut vec![progress(count as u64)], &mut stalled);
    }

    // One free slot per lane. The last completion stays behind the first
    // progress that cannot fit, even when written slots become available.
    let mut fresh = vec![
        complete(1101),
        progress(1102),
        progress(1103),
        complete(1104),
    ];
    flush(&mut fresh, &mut stalled);
    assert!(fresh.is_empty());
    assert_eq!(stalled.as_ref().map(|s| s.reports.len()), Some(2));
    let mut written = Vec::new();
    assert_eq!(
        connection.drain_written(&mut written, WRITTEN_SLOTS),
        DrainStatus::Empty
    );
    assert_eq!(written.len(), WRITTEN_SLOTS);
    assert!(
        matches!(written.last(), Some(Written::Complete { correlation: id, .. }) if *id == correlation(1101))
    );
    assert!(!flush(&mut fresh, &mut stalled));

    let mut wire = Vec::new();
    connection.drain_wire_progress(&mut wire, WIRE_PROGRESS_SLOTS);
    assert_eq!(wire.len(), WIRE_PROGRESS_SLOTS);
    assert_eq!(wire.last().unwrap().effect, correlation(1102).unwrap().0);
    fresh.push(complete(1105));
    assert!(flush(&mut fresh, &mut stalled));
    assert!(stalled.is_none());
    wire.clear();
    connection.drain_wire_progress(&mut wire, WIRE_PROGRESS_SLOTS);
    assert!(matches!(wire.as_slice(), [p] if p.effect == correlation(1103).unwrap().0));
    written.clear();
    connection.drain_written(&mut written, WRITTEN_SLOTS);
    assert!(matches!(written.as_slice(),
            [Written::Complete { correlation: a, .. }, Written::Complete { correlation: b, .. }]
            if *a == correlation(1104) && *b == correlation(1105)));
}

#[test]
fn a_short_frame_leaves_in_one_piece_and_a_long_one_in_its_two_parts() {
    // What the frame before left there is not sent again.
    let mut room = vec![9; 40];
    for (head, tail, one_piece) in [
        (5, 0, false),
        (5, 64, true),
        (24, 1000, true),
        (24, 1001, false),
    ] {
        let (head, tail) = (vec![b'h'; head], vec![b't'; tail]);
        let whole = [&head[..], &tail[..]].concat();
        let (first, second) = joined(&head, &tail, &mut room);
        assert_eq!([first, second].concat(), whole);
        assert_eq!(second.is_empty(), one_piece || tail.is_empty());
    }
}

#[test]
fn a_full_batch_can_return_an_ordered_suffix_after_the_producer_closes() {
    let (connection, _peer) = pair();
    let core = &connection.core;
    let mut initial: Vec<_> = (0..INPUT_SLOTS)
        .map(|_| Incoming::Authenticated {
            at: Instant::now(),
            elapsed: Duration::ZERO,
        })
        .collect();
    assert!(core.push_incoming_batch(&mut initial, &mut None).unwrap());

    let mut items = VecDeque::new();
    let mut batch = connection.incoming_batch().unwrap();
    batch.take(&mut items, INPUT_SLOTS);
    assert_eq!(
        core.incoming_free_slots(),
        0,
        "empty queue with all credits borrowed"
    );
    core.finish_task(None, "reader_closed", []);
    items.pop_front().unwrap();
    batch.finish(&mut items);
    assert_eq!(core.incoming_free_slots(), 1);

    // The next turn exits early. Drop retires exactly its currently
    // borrowed item; the rest of the lane precedes the terminal status.
    batch.take(&mut items, 1);
    items.clear();
    drop(batch);
    assert_eq!(core.incoming_free_slots(), 2);
    connection.drain_incoming(&mut items, INPUT_SLOTS);
    assert_eq!(items.len(), INPUT_SLOTS - 2);
    assert!(
        items
            .iter()
            .all(|item| matches!(item, Incoming::Authenticated { .. }))
    );
    assert_eq!(core.incoming_free_slots(), INPUT_SLOTS);
    items.clear();
    assert!(matches!(
        connection.drain_incoming(&mut items, 1),
        DrainStatus::Disconnected
    ));
}

/// A frame of `bytes` whose end is reported.
fn kept(effect: EffectId, connection: ConnectionKey, bytes: usize) -> Kept {
    Kept {
        correlation: Some((effect, connection)),
        report: WriteReport::Complete,
        bytes,
        payload: None,
        live: None,
    }
}

#[test]
fn plain_write_failure_preserves_earlier_completions_in_the_same_turn() {
    // Drive the task directly so both frames share this exact output turn.
    let (connection, _peer) = manual_pair();
    let mut task = Task {
        core: Arc::clone(&connection.core),
        framing: Plain,
        clock: ticks_of(Arc::new(FakeClock::new(reading(100)))),
        leftover: None,
        parser: Parser::default(),
        stalled: None,
        active: None,
        read_owed: true,
        short_rests: false,
        may_hold_wakes: false,
        watermark: Watermark::default(),
        paused: None,
    };
    let (first, key) = correlation(1).unwrap();
    let (second, _) = correlation(2).unwrap();
    let (bytes, mut expiry) = timed_frame();
    expiry.value_offset = Some(bytes.len());
    for (effect, expiry, bytes) in [
        (first, None, vec![0xd0, 0]),
        (second, Some(Box::new(expiry)), bytes),
    ] {
        connection
            .try_send_outgoing(Write {
                correlation: Some((effect, key)),
                expiry,
                bytes: FrameBytes::from(bytes),
                payload: None,
                report: WriteReport::Complete,
                live: None,
            })
            .unwrap();
    }
    let code = task.turn(&mut ReactorScratch::new()).unwrap_err();
    assert_eq!(code, "output_expiry_offset");
    Box::new(task).finish(code);
    let mut written = Vec::new();
    connection.drain_written(&mut written, 8);
    assert!(
        matches!(
            written.as_slice(),
            [
                Written::Complete { correlation: Some((a, _)), bytes: 2 },
                Written::Failed { correlation: Some((b, _)), .. },
            ] if *a == first && *b == second
        ),
        "{written:?}"
    );
}

/// Review SO3: a coalesced batch the socket took in part, its first
/// frame whole. When the next write fails, the first frame is reported
/// written and only the second failed, each once.
#[test]
fn a_failed_write_after_a_partial_batch_reports_its_whole_frames_written() {
    let (connection, _peer) = manual_pair();
    let mut task = manual_task(&connection);
    let (first, key) = correlation(1).unwrap();
    let (second, _) = correlation(2).unwrap();
    // The active batch as a write that took exactly the first frame
    // leaves it (`output_turn`, coalesced path).
    let mut active = Active::new(Write {
        correlation: None,
        bytes: FrameBytes::from(vec![0xd0, 0, 0xd0, 0]),
        payload: None,
        expiry: None,
        report: WriteReport::None,
        live: None,
    });
    active.batch = vec![kept(first, key, 2), kept(second, key, 2)];
    active.offset = 2;
    task.active = Some(Box::new(active));
    connection.core.stream.shutdown(Shutdown::Write).unwrap();
    let code = task.turn(&mut ReactorScratch::new()).unwrap_err();
    Box::new(task).finish(code);
    let mut written = Vec::new();
    connection.drain_written(&mut written, 8);
    assert!(
        matches!(
            written.as_slice(),
            [
                Written::Complete { correlation: Some((a, _)), bytes: 2 },
                Written::Failed { correlation: Some((b, _)), .. },
            ] if *a == first && *b == second
        ),
        "{written:?}"
    );
}

pub(super) fn manual_task(connection: &Connection) -> Task {
    Task {
        core: Arc::clone(&connection.core),
        framing: Plain,
        clock: ticks_of(Arc::new(FakeClock::new(reading(100)))),
        leftover: None,
        parser: Parser::default(),
        stalled: None,
        active: None,
        read_owed: true,
        short_rests: false,
        may_hold_wakes: false,
        watermark: Watermark::default(),
        paused: None,
    }
}

fn pingresp(sequence: u64) -> Write {
    Write {
        correlation: correlation(sequence),
        bytes: FrameBytes::from_slice(&[0xd0, 0]),
        payload: None,
        expiry: None,
        report: WriteReport::Complete,
        live: None,
    }
}

/// Leaves no room in the receipt lane, as a core that collects nothing.
fn fill_written_lane(connection: &Connection) {
    for filler in 0..WRITTEN_SLOTS as u64 {
        let mut fresh = vec![Report::Written(Written::Complete {
            correlation: correlation(10_000 + filler),
            bytes: 2,
        })];
        assert!(
            connection
                .core
                .flush_reports(&mut fresh, &mut None)
                .unwrap()
        );
    }
}

fn completed(written: &[Written]) -> Vec<Option<(EffectId, ConnectionKey)>> {
    written
        .iter()
        .map(|receipt| match receipt {
            Written::Complete { correlation, .. } => *correlation,
            other => panic!("expected a completion, got {other:?}"),
        })
        .collect()
}

#[test]
fn a_full_output_queue_refuses_a_frame_until_the_task_takes_one() {
    // No reactor drives this connection: the queue keeps what it accepts.
    let (connection, _peer) = manual_pair();
    for sequence in 0..OUTPUT_SLOTS as u64 {
        connection.try_send_outgoing(pingresp(sequence)).unwrap();
    }
    let refused = match connection.try_send_outgoing(pingresp(1000)) {
        Err(TrySendError::Full(frame)) => frame,
        other => panic!("a full queue accepted a frame or was closed: {other:?}"),
    };
    assert_eq!(
        refused.correlation,
        correlation(1000),
        "the refused frame comes back intact"
    );
    let mut taken = Vec::new();
    connection
        .core
        .pop_outgoing_batch(&mut taken, false, COALESCE_BYTES, MAX_COALESCE_FRAMES)
        .unwrap();
    assert_eq!(taken.len(), 1);
    connection.try_send_outgoing(refused).unwrap();
    assert!(matches!(
        connection.try_send_outgoing(pingresp(1001)),
        Err(TrySendError::Full(_))
    ));
}

#[test]
fn a_finished_task_seals_its_queue_and_fails_each_admitted_frame_once() {
    let (connection, mut peer) = manual_pair();
    let task = manual_task(&connection);
    connection.try_send_outgoing(pingresp(1)).unwrap();
    connection.try_send_outgoing(pingresp(2)).unwrap();
    // The task ends before it took either frame.
    Box::new(task).finish("eof");
    // A frame submitted afterwards is refused. Accepted, it would wait
    // in a queue nothing reads and get no receipt.
    assert!(matches!(
        connection.try_send_outgoing(pingresp(3)),
        Err(TrySendError::Disconnected(frame)) if frame.correlation == correlation(3)
    ));
    let mut written = Vec::new();
    assert_eq!(
        connection.drain_written(&mut written, WRITTEN_SLOTS),
        DrainStatus::Empty
    );
    let failed: Vec<_> = written
        .iter()
        .map(|receipt| match receipt {
            Written::Failed {
                correlation,
                code: "eof",
            } => *correlation,
            other => panic!("expected a failure, got {other:?}"),
        })
        .collect();
    assert_eq!(failed, [correlation(1), correlation(2)]);
    written.clear();
    assert_eq!(
        connection.drain_written(&mut written, WRITTEN_SLOTS),
        DrainStatus::Disconnected
    );
    assert!(written.is_empty());
    // The socket was shut before the queue was emptied: no queued frame left.
    peer.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
    assert_eq!(peer.read(&mut [0u8; 2]).unwrap(), 0);
}

#[test]
fn a_turn_offers_its_receipts_together_and_takes_no_frame_while_one_is_refused() {
    let (connection, mut peer) = manual_pair();
    let mut task = manual_task(&connection);
    fill_written_lane(&connection);
    // Two frames one write can carry, then two that are written alone.
    let large = |sequence: u64| Write {
        payload: Some(
            SharedBytes::copy_from(
                &[7; SEGMENTED_PAYLOAD_THRESHOLD + 1],
                SEGMENTED_PAYLOAD_THRESHOLD + 1,
            )
            .unwrap(),
        ),
        ..pingresp(sequence)
    };
    for frame in [pingresp(1), pingresp(2), large(3), large(4)] {
        connection.try_send_outgoing(frame).unwrap();
    }
    let turn = task.turn(&mut ReactorScratch::new()).unwrap();
    assert!(turn.progress && turn.deadline.is_some());
    // Every frame left in this one turn, before any receipt was offered.
    let mut bytes = vec![0; 2 * 2 + 2 * (2 + SEGMENTED_PAYLOAD_THRESHOLD + 1)];
    peer.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
    peer.read_exact(&mut bytes).unwrap();
    // The lane had no room: the task keeps the receipts of four frames.
    assert_eq!(task.stalled.as_ref().map(|s| s.reports.len()), Some(4));
    // A fifth frame stays in the queue while those receipts wait.
    connection.try_send_outgoing(pingresp(5)).unwrap();
    // The wait of the refused receipts is not what this test measures.
    task.stalled.as_mut().unwrap().stalled_since = None;
    let turn = task.turn(&mut ReactorScratch::new()).unwrap();
    assert!(!turn.progress && turn.deadline.is_some());
    assert_eq!(connection.core.outgoing.lock().unwrap().queue.len(), 1);
    assert_eq!(task.stalled.as_ref().map(|s| s.reports.len()), Some(4));
    // The core collects: the receipts leave in order, then the frame.
    let mut written = Vec::new();
    connection.drain_written(&mut written, WRITTEN_SLOTS);
    assert_eq!(written.len(), WRITTEN_SLOTS);
    assert!(task.turn(&mut ReactorScratch::new()).unwrap().progress);
    assert!(task.stalled.is_none());
    written.clear();
    connection.drain_written(&mut written, WRITTEN_SLOTS);
    assert_eq!(
        completed(&written),
        [1, 2, 3, 4, 5].map(correlation),
        "receipts in the order of their frames"
    );
    let mut last = [0u8; 2];
    peer.read_exact(&mut last).unwrap();
    assert_eq!(last, [0xd0, 0]);
}

#[test]
fn a_receipt_refused_for_the_whole_wait_ends_the_task_and_its_facts_go_past_the_full_lane() {
    let (connection, _peer) = manual_pair();
    let mut task = manual_task(&connection);
    fill_written_lane(&connection);
    connection.try_send_outgoing(pingresp(1)).unwrap();
    assert!(task.turn(&mut ReactorScratch::new()).unwrap().progress);
    // The completion of the first frame is refused; a second frame waits.
    assert_eq!(task.stalled.as_ref().map(|s| s.reports.len()), Some(1));
    connection.try_send_outgoing(pingresp(2)).unwrap();
    // The core has collected nothing for the whole wait.
    task.stalled.as_mut().unwrap().stalled_since = Some(
        Instant::now()
            .checked_sub(RESULT_WAIT)
            .expect("a monotonic clock older than the wait"),
    );
    let code = task.turn(&mut ReactorScratch::new()).unwrap_err();
    assert_eq!(code, "write_result_queue_full");
    Box::new(task).finish(code);
    // The lane had no room for the terminal facts, and nothing follows
    // them: they go past its slots, behind what it held. The
    // completion of the first frame and the failure of the second.
    let mut written = Vec::new();
    assert_eq!(
        connection.drain_written(&mut written, WRITTEN_SLOTS + 2),
        DrainStatus::Empty
    );
    assert_eq!(
        completed(&written[..WRITTEN_SLOTS]),
        (0..WRITTEN_SLOTS as u64)
            .map(|filler| correlation(10_000 + filler))
            .collect::<Vec<_>>()
    );
    assert!(
        matches!(&written[WRITTEN_SLOTS..], [
                Written::Complete { correlation: first, bytes: 2 },
                Written::Failed { correlation: second, code: "write_result_queue_full" },
            ] if *first == correlation(1) && *second == correlation(2)),
        "{:?}",
        &written[WRITTEN_SLOTS..]
    );
    written.clear();
    assert_eq!(
        connection.drain_written(&mut written, WRITTEN_SLOTS),
        DrainStatus::Disconnected
    );
    assert!(written.is_empty());
}

/// A frame written whole while the progress lane has no room: its
/// progress and its completion wait in the task. The core closes the
/// connection before it collects anything: the completion of the bytes
/// already written reaches the core once, and no failure of that frame.
#[test]
fn a_completion_held_behind_a_full_progress_lane_survives_the_close() {
    let (connection, mut peer) = manual_pair();
    let mut task = manual_task(&connection);
    for filler in 0..WIRE_PROGRESS_SLOTS as u64 {
        let (effect, connection_key) = correlation(20_000 + filler).unwrap();
        let mut fresh = vec![Report::Progress(WireProgress {
            effect,
            connection: connection_key,
        })];
        assert!(
            connection
                .core
                .flush_reports(&mut fresh, &mut None)
                .unwrap()
        );
    }
    connection
        .try_send_outgoing(Write {
            report: WriteReport::CompleteAndWireProgress,
            live: None,
            ..pingresp(1)
        })
        .unwrap();
    assert!(task.turn(&mut ReactorScratch::new()).unwrap().progress);
    let mut frame = [0u8; 2];
    peer.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
    peer.read_exact(&mut frame).unwrap();
    assert_eq!(frame, [0xd0, 0], "set-up: the frame left whole");
    assert_eq!(
        task.stalled.as_ref().map(|s| s.reports.len()),
        Some(2),
        "set-up: its progress and its completion wait in the task"
    );
    connection.close();
    let code = task.turn(&mut ReactorScratch::new()).unwrap_err();
    assert_eq!(code, "cancelled");
    Box::new(task).finish(code);
    let mut written = Vec::new();
    connection.drain_written(&mut written, WRITTEN_SLOTS);
    let receipts: Vec<_> = written
        .iter()
        .filter(|receipt| match receipt {
            Written::Complete { correlation: c, .. } | Written::Failed { correlation: c, .. } => {
                *c == correlation(1)
            }
            _ => false,
        })
        .collect();
    assert!(
        matches!(receipts.as_slice(), [Written::Complete { bytes: 2, .. }]),
        "one completion of the written frame, no failure: {written:?}"
    );
}

#[test]
fn a_frame_that_cannot_start_fails_once_and_the_frame_before_it_keeps_its_completion() {
    let (connection, _peer) = manual_pair();
    let mut task = manual_task(&connection);
    let (bytes, mut expiry) = timed_frame();
    expiry.value_offset = Some(bytes.len());
    connection.try_send_outgoing(pingresp(1)).unwrap();
    connection
        .try_send_outgoing(Write {
            correlation: correlation(2),
            bytes: FrameBytes::from(bytes),
            payload: None,
            expiry: Some(Box::new(expiry)),
            report: WriteReport::Complete,
            live: None,
        })
        .unwrap();
    let code = task.turn(&mut ReactorScratch::new()).unwrap_err();
    assert_eq!(code, "output_expiry_offset");
    Box::new(task).finish(code);
    let mut written = Vec::new();
    connection.drain_written(&mut written, WRITTEN_SLOTS);
    assert!(
        matches!(written.as_slice(), [
                Written::Complete { correlation: first, bytes: 2 },
                Written::Failed { correlation: second, code: "output_expiry_offset" },
            ] if *first == correlation(1) && *second == correlation(2)),
        "one terminal receipt per frame, in order: {written:?}"
    );
}

#[test]
fn a_closed_plain_connection_is_shut_when_its_reason_reads_and_writes_nothing_more() {
    let (connection, mut peer) = manual_pair();
    let mut task = manual_task(&connection);
    connection.try_send_outgoing(pingresp(1)).unwrap();
    // The owner closes while the frame is still queued.
    connection.close();
    assert_eq!(connection.terminal_reason(), Some("cancelled"));
    // The reason reads: the socket is already shut, whatever the task does.
    peer.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
    assert_eq!(peer.read(&mut [0u8; 2]).unwrap(), 0);
    let code = task.turn(&mut ReactorScratch::new()).unwrap_err();
    assert_eq!(code, "cancelled");
    Box::new(task).finish(code);
    let mut written = Vec::new();
    connection.drain_written(&mut written, WRITTEN_SLOTS);
    assert!(
        matches!(written.as_slice(), [Written::Failed { correlation: queued, code: "cancelled" }]
                if *queued == correlation(1)),
        "the queued frame fails once: {written:?}"
    );
}

fn control() -> AtomicBool {
    AtomicBool::new(false)
}

pub(super) fn reading(tick: u64) -> SessionClockReading {
    SessionClockReading {
        domain: [1; 32],
        tick,
        civil: tick,
    }
}

pub(super) fn timed_frame() -> (Vec<u8>, WriteExpiry) {
    let encoded = codec::encode_qos0_expiring(
        &SharedBytes::copy_from(b"t", 1).unwrap(),
        &SharedBytes::copy_from(b"payload", 7).unwrap(),
        false,
        Some(2),
    )
    .unwrap();
    (
        encoded.bytes,
        WriteExpiry {
            expiry: MessageExpiry {
                observed: MessageTime { logical: 100 },
                interval: 2,
            },
            value_offset: encoded.expiry_value_offset,
            started: false,
        },
    )
}

fn correlation(sequence: u64) -> Option<(EffectId, ConnectionKey)> {
    Some((
        EffectId {
            epoch: RunEpoch::new(1),
            owner: LogicalOwnerId::new(1),
            sequence: EffectSeq::new(sequence),
        },
        ConnectionKey {
            session: SessionId::new(1),
            generation: ConnectionGeneration::new(1),
        },
    ))
}

fn incoming(connection: &Connection) -> Incoming {
    connection
        .incoming
        .recv_timeout(Duration::from_millis(600))
        .unwrap()
}

fn refused(connection: &Connection, expected: &str) {
    match incoming(connection) {
        Incoming::Refused { code } => assert_eq!(code, expected),
        packet => panic!("expected a refused header, got {packet:?}"),
    }
}

/// The peer's end of input, which leaves the transport open for output.
pub(super) fn input_ended(connection: &Connection, expected: &str) {
    match incoming(connection) {
        Incoming::InputEnded { code } => assert_eq!(code, expected),
        packet => panic!("expected the end of the input, got {packet:?}"),
    }
    assert!(
        !connection.is_finished(),
        "{:?}",
        connection.terminal_reason()
    );
}

fn finish(connection: &mut Connection) {
    let deadline = Instant::now() + Duration::from_millis(600);
    while !connection.is_finished() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(2));
    }
    assert!(
        connection.join_finished(),
        "socket tasks outlived cancellation budget"
    );
}

#[test]
fn every_zero_progress_retry_rechecks_expiry_before_any_byte_can_leave() {
    for error_kind in [io::ErrorKind::WouldBlock, io::ErrorKind::Interrupted] {
        let clock = Arc::new(FakeClock::new(reading(100)));
        let (mut bytes, expiry) = timed_frame();
        let attempts = Cell::new(0);
        let result = write_attempts(
            &mut bytes,
            Some(expiry),
            &control(),
            &ticks_of(clock.clone()),
            |_, _| {
                attempts.set(attempts.get() + 1);
                assert_eq!(attempts.get(), 1, "expired zero-progress retry reached I/O");
                clock.set(reading(expiry.expiry.deadline()));
                Err(io::Error::from(error_kind))
            },
        );
        assert_eq!(result, Err(WriteFailure::NotStarted));
        assert_eq!(attempts.get(), 1);
    }
}

#[test]
fn expired_retained_publication_never_reaches_the_first_socket_attempt() {
    let (_, expiry) = timed_frame();
    let encoded = codec::encode_qos0_expiring(
        &SharedBytes::copy_from(b"t", 1).unwrap(),
        &SharedBytes::copy_from(b"retained", 8).unwrap(),
        true,
        Some(2),
    )
    .unwrap();
    let mut bytes = encoded.bytes;
    assert_eq!(bytes[0] & 1, 1, "retained fixture must preserve RETAIN");
    let expiry = WriteExpiry {
        value_offset: encoded.expiry_value_offset,
        ..expiry
    };
    let clock = Arc::new(FakeClock::new(reading(expiry.expiry.deadline())));
    let result = write_attempts(
        &mut bytes,
        Some(expiry),
        &control(),
        &ticks_of(clock.clone()),
        |_, _| panic!("expired_retained_reached_socket"),
    );
    assert_eq!(
        result,
        Err(WriteFailure::NotStarted),
        "expired_retained_missing_certain_disposal"
    );
}

#[test]
fn first_positive_progress_freezes_the_value_and_finishes_after_expiry() {
    let clock = Arc::new(FakeClock::new(reading(1_000_000_100)));
    let (mut bytes, expiry) = timed_frame();
    let original = bytes.clone();
    let attempts = Cell::new(0);
    let mut observed = Vec::new();
    let result = write_attempts(
        &mut bytes,
        Some(expiry),
        &control(),
        &ticks_of(clock.clone()),
        |part, _| {
            attempts.set(attempts.get() + 1);
            let count = if attempts.get() == 1 { 1 } else { part.len() };
            observed.extend_from_slice(&part[..count]);
            // The blocking first attempt was authorized while fresh. Its
            // positive result can arrive after the deadline, and nothing
            // reads the clock after it.
            clock.set(reading(expiry.expiry.deadline()));
            clock.fail(TimeError::ClockUnavailable);
            Ok(count)
        },
    );
    assert_eq!(result, Ok(()));
    assert_eq!(attempts.get(), 2);
    assert_eq!(observed, bytes);
    assert_eq!(
        &bytes[expiry.value_offset.unwrap()..expiry.value_offset.unwrap() + 4],
        &1u32.to_be_bytes()
    );
    assert_eq!(
        &bytes[..expiry.value_offset.unwrap()],
        &original[..expiry.value_offset.unwrap()]
    );
    assert_eq!(
        &bytes[expiry.value_offset.unwrap() + 4..],
        &original[expiry.value_offset.unwrap() + 4..]
    );
}

#[test]
fn a_clock_that_cannot_be_read_sends_nothing_and_expires_nothing() {
    for started in [false, true] {
        let clock = Arc::new(FakeClock::new(reading(100)));
        clock.fail(TimeError::ClockUnavailable);
        let (mut bytes, mut expiry) = timed_frame();
        expiry.started = started;
        assert_eq!(
            write_attempts(
                &mut bytes,
                Some(expiry),
                &control(),
                &ticks_of(clock),
                |_, _| panic!("a write without a time"),
            ),
            Err(WriteFailure::Failed("session_clock_unavailable"))
        );
    }
}

#[test]
fn a_known_started_exchange_replays_with_zero_after_its_expiry() {
    let (mut bytes, mut expiry) = timed_frame();
    expiry.started = true;
    let clock = Arc::new(FakeClock::new(reading(expiry.expiry.deadline())));
    let attempts = Cell::new(0);
    assert_eq!(
        write_attempts(
            &mut bytes,
            Some(expiry),
            &control(),
            &ticks_of(clock),
            |part, _| {
                attempts.set(attempts.get() + 1);
                assert_eq!(
                    &part[expiry.value_offset.unwrap()..expiry.value_offset.unwrap() + 4],
                    &[0; 4]
                );
                Ok(part.len())
            },
        ),
        Ok(())
    );
    assert_eq!(attempts.get(), 1);
}

#[test]
fn expiry_without_a_property_still_gates_a_legacy_write() {
    let (_, mut expiry) = timed_frame();
    expiry.value_offset = None;
    let clock = Arc::new(FakeClock::new(reading(100)));
    let frame = b"\x30\x05\x00\x01t\0\xff";
    let mut bytes = frame.to_vec();
    assert_eq!(
        prepare_expiry(&mut bytes, expiry, &ticks_of(clock.clone())),
        Ok(())
    );
    assert_eq!(bytes, frame);
    clock.set(reading(expiry.expiry.deadline()));
    assert_eq!(
        prepare_expiry(&mut bytes, expiry, &ticks_of(clock.clone())),
        Err(WriteFailure::NotStarted),
    );
    assert_eq!(bytes, frame);
}

#[test]
fn a_bad_expiry_value_offset_closes_without_touching_socket_bytes() {
    let (mut bytes, mut expiry) = timed_frame();
    expiry.value_offset = Some(usize::MAX);
    assert_eq!(
        write_attempts(
            &mut bytes,
            Some(expiry),
            &control(),
            &ticks_of(Arc::new(FakeClock::new(reading(100)))),
            |_, _| panic!("bad patch granted I/O"),
        ),
        Err(WriteFailure::Failed("output_expiry_offset"))
    );
}

#[test]
fn expired_queued_publication_is_disposed_without_closing_the_transport() {
    let clock = Arc::new(FakeClock::new(reading(100)));
    let (mut connection, mut peer) = pair_with_clock(ticks_of(clock.clone()));
    connection.pause_wire_progress(true);
    connection
        .outgoing
        .send(Write {
            correlation: correlation(1),
            bytes: FrameBytes::from_slice(&[0xd0, 0]),
            payload: None,
            expiry: None,
            report: WriteReport::CompleteAndWireProgress,
            live: None,
        })
        .unwrap();
    let wait = Instant::now() + Duration::from_millis(600);
    while !connection.wire_progress_is_waiting() {
        assert!(
            Instant::now() < wait,
            "first frame never reached the queue barrier"
        );
        thread::sleep(Duration::from_millis(1));
    }
    let (bytes, expiry) = timed_frame();
    connection
        .outgoing
        .send(Write {
            correlation: correlation(2),
            bytes: FrameBytes::from(bytes),
            payload: None,
            expiry: Some(Box::new(expiry)),
            report: WriteReport::CompleteAndWireProgress,
            live: None,
        })
        .unwrap();
    connection
        .outgoing
        .send(Write {
            correlation: None,
            bytes: FrameBytes::from_slice(&[0xd0, 0]),
            payload: None,
            expiry: None,
            report: WriteReport::CompleteAndWireProgress,
            live: None,
        })
        .unwrap();
    clock.set(reading(expiry.expiry.deadline()));
    connection.pause_wire_progress(false);
    assert!(
        matches!(connection.written.recv_timeout(Duration::from_millis(600)).unwrap(), Written::Complete { correlation: value, .. } if value==correlation(1))
    );
    assert!(
        matches!(connection.written.recv_timeout(Duration::from_millis(600)).unwrap(), Written::NotStarted { correlation: value } if value==correlation(2))
    );
    assert!(matches!(
        connection
            .written
            .recv_timeout(Duration::from_millis(600))
            .unwrap(),
        Written::Complete {
            correlation: None,
            bytes: 2
        }
    ));
    let mut actual = [0; 4];
    peer.set_read_timeout(Some(Duration::from_millis(600)))
        .unwrap();
    peer.read_exact(&mut actual).unwrap();
    assert_eq!(actual, [0xd0, 0, 0xd0, 0]);
    peer.write_all(&[0xc0, 0]).unwrap();
    assert!(
        matches!(incoming(&connection), Incoming::Packet {first:0xc0, body,..} if body.is_empty())
    );
    assert!(!connection.core.is_cancelled());
    connection.close();
    finish(&mut connection);
}

/// Fills `stream` towards a peer that reads nothing, until it takes no
/// more bytes.
fn fill_socket(stream: &TcpStream) {
    stream.set_nonblocking(true).unwrap();
    let chunk = vec![0u8; 64 * 1024];
    let mut quiet = 0;
    while quiet < 3 {
        let mut took = 0usize;
        loop {
            match (&*stream).write(&chunk) {
                Ok(count) => took += count,
                Err(error) if retryable(&error) => break,
                Err(error) => panic!("filling the socket: {error}"),
            }
        }
        quiet = if took == 0 { quiet + 1 } else { 0 };
        thread::sleep(Duration::from_millis(20));
    }
}

/// A frame with `left` of its lifetime left on `clock`.
fn frame_expiring_in(clock: &BrokerClock, left: Duration) -> (Vec<u8>, WriteExpiry) {
    let (bytes, mut expiry) = timed_frame();
    let now = clock.now().unwrap();
    let lived = Duration::from_secs(1).saturating_sub(left);
    expiry.expiry = MessageExpiry {
        observed: MessageTime {
            logical: now.logical - u64::try_from(lived.as_nanos()).unwrap(),
        },
        interval: 1,
    };
    (bytes, expiry)
}

/// The first byte of a frame with 40 ms of lifetime left meets a full
/// socket, which stays full. The frame expires before its write budget:
/// it is reported not started at its expiry, as the transport's 5 ms
/// sweep used to observe, and the connection survives.
#[test]
fn an_unstarted_frame_that_expires_within_its_write_budget_is_not_started() {
    let clock = system();
    let (server, _peer) = socket_pair();
    fill_socket(&server);
    let mut connection = spawn_with_clock(server, clock.clone()).unwrap();
    let (bytes, expiry) = frame_expiring_in(clock.as_ref(), Duration::from_millis(40));
    let started = Instant::now();
    connection
        .outgoing
        .send(Write {
            correlation: correlation(1),
            bytes: FrameBytes::from(bytes),
            payload: None,
            expiry: Some(Box::new(expiry)),
            report: WriteReport::CompleteAndWireProgress,
            live: None,
        })
        .unwrap();
    let receipt = connection.written.recv_timeout(Duration::from_secs(1));
    assert!(
        matches!(&receipt, Ok(Written::NotStarted { correlation: value }) if *value == correlation(1)),
        "{receipt:?} after {:?}",
        started.elapsed()
    );
    assert!(
        started.elapsed() < TEST_WRITE_TIMEOUT,
        "reported after {:?}",
        started.elapsed()
    );
    thread::sleep(TEST_WRITE_TIMEOUT + Duration::from_millis(50));
    assert!(
        !connection.core.is_cancelled() && !connection.is_finished(),
        "the transport ended: {:?}",
        connection.terminal_reason()
    );
    connection.close();
    finish(&mut connection);
}

/// A socket write interrupted by a signal wrote nothing and says
/// nothing of the socket's room: with no other edge to come, the frame
/// is written well within its budget, whatever its shape (one write,
/// a vectored header and payload, a frame with an expiry, a coalesced
/// batch).
#[test]
fn an_interrupted_write_is_retried_without_another_edge() {
    let clock = system();
    let frame = |sequence: u64, payload: Option<&[u8]>| Write {
        correlation: correlation(sequence),
        bytes: FrameBytes::from_slice(&[0xd0, 0]),
        payload: payload.map(|bytes| SharedBytes::copy_from(bytes, bytes.len()).unwrap()),
        expiry: None,
        report: WriteReport::Complete,
        live: None,
    };
    for shape in ["single", "vectored", "expiring", "coalesced"] {
        let (mut connection, _peer) = pair_with_clock(clock.clone());
        // The socket's first writable edge is taken before the test.
        thread::sleep(Duration::from_millis(20));
        let frames = match shape {
            "single" => vec![frame(1, None)],
            "vectored" => vec![frame(1, Some(b"payload"))],
            "expiring" => {
                let (bytes, expiry) = frame_expiring_in(clock.as_ref(), Duration::from_millis(900));
                vec![Write {
                    bytes: FrameBytes::from(bytes),
                    expiry: Some(Box::new(expiry)),
                    ..frame(1, None)
                }]
            }
            _ => vec![frame(1, None), frame(2, None)],
        };
        let count = frames.len();
        connection.interrupt_writes(1);
        connection.hold_output(true);
        for write in frames {
            connection.outgoing.send(write).unwrap();
        }
        let started = Instant::now();
        connection.hold_output(false);
        for _ in 0..count {
            let receipt = connection.written.recv_timeout(Duration::from_secs(1));
            assert!(
                matches!(receipt, Ok(Written::Complete { .. })),
                "{shape}: {receipt:?} after {:?}",
                started.elapsed()
            );
        }
        assert!(
            started.elapsed() < Duration::from_millis(100),
            "{shape}: written after {:?}",
            started.elapsed()
        );
        connection.close();
        finish(&mut connection);
    }
}

/// An unstarted frame with 40 ms of life whose first write a signal
/// interrupts, the message clock passing its expiry meanwhile: the
/// next attempt repeats the expiry check, the frame is reported not
/// started and no byte of it leaves.
#[test]
fn an_interrupted_first_write_that_outlives_its_message_sends_nothing() {
    let start = reading(10_000_000_000);
    let fake = Arc::new(FakeClock::new(start));
    let clock = ticks_of(fake.clone());
    let (mut connection, mut peer) = pair_with_clock(clock.clone());
    // The socket's first writable edge is taken before the test.
    thread::sleep(Duration::from_millis(20));
    let (bytes, expiry) = frame_expiring_in(clock.as_ref(), Duration::from_millis(40));
    connection.interrupt_writes(1);
    connection.on_interrupted_write(move || {
        fake.set(SessionClockReading {
            tick: start.tick + 1_000_000_000,
            ..start
        });
    });
    connection
        .outgoing
        .send(Write {
            correlation: correlation(1),
            bytes: FrameBytes::from(bytes),
            payload: None,
            expiry: Some(Box::new(expiry)),
            report: WriteReport::CompleteAndWireProgress,
            live: None,
        })
        .unwrap();
    let receipt = connection.written.recv_timeout(Duration::from_secs(1));
    peer.set_nonblocking(true).unwrap();
    let mut sent = [0u8; 64];
    let read = peer.read(&mut sent);
    assert!(
        matches!(&receipt, Ok(Written::NotStarted { correlation: value }) if *value == correlation(1)),
        "{receipt:?}, the peer read {read:?}"
    );
    assert!(
        matches!(&read, Err(error) if error.kind() == io::ErrorKind::WouldBlock),
        "the peer read {read:?}"
    );
    connection.close();
    finish(&mut connection);
}

/// A plain transport task of `pool` on `stream`, as `spawn_plain`
/// makes one on the shared reactors.
pub(super) fn spawn_plain_on(
    pool: &Reactors,
    stream: TcpStream,
    clock: Arc<BrokerClock>,
) -> Connection {
    spawn_plain_on_pool(
        pool,
        stream,
        clock,
        Wake::new(),
        None,
        true,
        false,
        TransportLimits {
            write: TEST_WRITE_TIMEOUT,
            ..TransportLimits::DEFAULT
        },
        Plain,
    )
    .unwrap()
    .opened()
}

/// Every write of a frame is interrupted by a signal while another
/// transport of the same reactor has a frame ready. The reactor runs
/// that one meanwhile, and the interrupted frame ends at one write
/// timeout counted from its first attempt: an interruption takes no byte.
#[test]
fn repeated_interruptions_keep_one_write_budget_and_let_a_ready_peer_run() {
    let pool = Reactors::new(1).unwrap();
    let clock = system();
    let (server, _interrupted_peer) = socket_pair();
    let (other_server, mut other_peer) = socket_pair();
    let interrupted = spawn_plain_on(&pool, server, clock.clone());
    let mut other = spawn_plain_on(&pool, other_server, clock);
    // The sockets' first writable edges are taken before the test.
    thread::sleep(Duration::from_millis(20));
    let frame = |sequence: u64| Write {
        correlation: correlation(sequence),
        bytes: FrameBytes::from_slice(&[0xd0, 0]),
        payload: None,
        expiry: None,
        report: WriteReport::Complete,
        live: None,
    };
    interrupted.interrupt_writes(usize::MAX);
    let started = Instant::now();
    interrupted.outgoing.send(frame(1)).unwrap();
    thread::sleep(Duration::from_millis(5));
    other.outgoing.send(frame(2)).unwrap();
    other_peer
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let mut pingresp = [0u8; 2];
    other_peer.read_exact(&mut pingresp).unwrap();
    let other_at = started.elapsed();
    let deadline = Instant::now() + Duration::from_secs(2);
    while !interrupted.is_finished() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(1));
    }
    let ended_at = started.elapsed();
    let reason = interrupted.terminal_reason();
    interrupted.interrupt_writes(0);
    other.close();
    finish(&mut other);
    assert!(
        other_at < Duration::from_millis(100),
        "the ready transport waited {other_at:?} behind the interrupted one"
    );
    assert_eq!(reason, Some("write_timeout"), "after {ended_at:?}");
    assert!(
        ended_at < TEST_WRITE_TIMEOUT + Duration::from_millis(150),
        "the interrupted frame ended after {ended_at:?}: two write budgets"
    );
}

#[test]
fn a_peer_ack_precedes_the_local_completion_receipt() {
    let clock = Arc::new(FakeClock::new(reading(100)));
    let (mut connection, mut peer) = pair_with_clock(ticks_of(clock));
    connection.pause_wire_progress(true);
    let (_, mut expiry) = timed_frame();
    let encoded = codec::encode_publish_expiring(
        mqttiumd_contract::ids::OutboundPacketId::new(7).unwrap(),
        &SharedBytes::copy_from(b"t", 1).unwrap(),
        &SharedBytes::copy_from(b"payload", 7).unwrap(),
        false,
        false,
        Some(2),
    )
    .unwrap();
    expiry.value_offset = encoded.expiry_value_offset;
    let bytes = encoded.bytes;
    let expected = bytes.clone();
    connection
        .outgoing
        .send(Write {
            correlation: correlation(1),
            bytes: FrameBytes::from(bytes),
            payload: None,
            expiry: Some(Box::new(expiry)),
            report: WriteReport::CompleteAndWireProgress,
            live: None,
        })
        .unwrap();
    let mut actual = vec![0; expected.len()];
    peer.set_read_timeout(Some(Duration::from_millis(600)))
        .unwrap();
    peer.read_exact(&mut actual).unwrap();
    assert_eq!(actual, expected);
    assert!(connection.written.try_recv().is_err());
    peer.write_all(&[0x40, 2, 0, 7]).unwrap();
    assert!(matches!(incoming(&connection), Incoming::Packet {first:0x40,body,..} if body==[0,7]));
    connection.pause_wire_progress(false);
    assert!(
        matches!(connection.written.recv_timeout(Duration::from_millis(600)).unwrap(), Written::Complete {correlation:value,..} if value==correlation(1))
    );
    assert!(connection.written.try_recv().is_err());
    connection.close();
    finish(&mut connection);
}

#[test]
fn fragmented_and_concatenated_packets_keep_their_boundaries() {
    let (mut connection, mut peer) = pair();
    peer.write_all(&[0xc0]).unwrap();
    assert!(connection.incoming.try_recv().is_err());
    peer.write_all(&[0, 0xc0, 0, 0xc0, 0]).unwrap();
    for _ in 0..3 {
        assert!(
            matches!(incoming(&connection), Incoming::Packet { first: 0xc0, body,.. } if body.is_empty())
        );
    }
    connection.close();
    finish(&mut connection);
}

#[test]
fn a_queued_disconnect_is_terminal_for_every_outgoing_handle() {
    let (mut connection, mut peer) = pair();
    let write = |bytes: &[u8]| Write {
        bytes: FrameBytes::from_slice(bytes),
        correlation: None,
        payload: None,
        expiry: None,
        report: WriteReport::Complete,
        live: None,
    };
    let publish = [0x30, 4, 0, 1, b't', 0];
    let disconnect = codec::disconnect_reason(0x8e);
    connection.try_send_outgoing(write(&publish)).unwrap();
    connection.try_send_outgoing(write(&disconnect)).unwrap();
    assert!(matches!(
        connection.try_send_outgoing(write(&publish)),
        Err(TrySendError::Disconnected(_))
    ));
    assert!(matches!(
        connection.try_send_outgoing(write(&disconnect)),
        Err(TrySendError::Disconnected(_))
    ));
    let mut received = vec![0; publish.len() + disconnect.len()];
    peer.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
    peer.read_exact(&mut received).unwrap();
    assert_eq!(received, [publish.as_slice(), &disconnect].concat());
    connection.close();
    finish(&mut connection);
}

/// The header of a trace of the family `disconnect-queue` (Q1).
#[cfg(all(feature = "model-trace", feature = "test-hooks"))]
fn queue_trace_header(planted: &str) -> String {
    serde_json::json!({
        "schema": crate::model_trace::SCHEMA,
        "family": "disconnect-queue",
        "scope": {
    "frames":["PUBLISH:1","PUBLISH:2","DISCONNECT"],
            "transport": "plain",
            "replay": "q1-disconnect-queue",
            "planted": planted,
            "from": "a connection's output held, nothing submitted",
            "to": "the task ended, the client read the end of the stream",
            "order": "one thread: emission order",
        },
    })
    .to_string()
}

/// One nanosecond of the writes' monotonic clock.
const NS: Duration = Duration::from_nanos(1);

/// A frame of `bytes`, correlated `sequence`, reported complete.
pub(super) fn tracked(sequence: u64, bytes: &[u8]) -> Write {
    Write {
        correlation: correlation(sequence),
        bytes: FrameBytes::from_slice(bytes),
        payload: None,
        expiry: None,
        report: WriteReport::Complete,
        live: None,
    }
}

/// The limit of a write whose connection stays open.
fn general(advanced: Instant) -> Instant {
    advanced + TEST_WRITE_TIMEOUT
}

/// The active write of `frames`, coalesced when there are several,
/// `offset` of its bytes gone, its time without a byte ending at
/// `deadline`.
fn active_write(frames: Vec<Write>, offset: usize, deadline: Instant) -> Active {
    let mut active = if let [_] = frames.as_slice() {
        Active::new(frames.into_iter().next().expect("one frame"))
    } else {
        let mut bytes = Vec::new();
        for frame in &frames {
            frame.append_to_vec(&mut bytes);
        }
        let mut active = Active::new(Write {
            correlation: None,
            bytes: FrameBytes::from(bytes),
            payload: None,
            expiry: None,
            report: WriteReport::None,
            live: None,
        });
        active.batch = frames.into_iter().map(Kept::from).collect();
        active
    };
    active.offset = offset;
    active.advanced = deadline - TEST_WRITE_TIMEOUT;
    active
}

/// One PUBREL, or two coalesced, correlated from 1.
fn late_frames(coalesced: bool) -> Vec<Write> {
    let mut frames = vec![tracked(1, &[0x62, 2, 0, 1])];
    if coalesced {
        frames.push(tracked(2, &[0x62, 2, 0, 2]));
    }
    frames
}

/// A write the socket takes whole is complete whatever the clock reads
/// after it, and an overdue write is attempted before it is judged: its
/// time is judged only after an attempt that leaves bytes. Single
/// and coalesced; the deadline crossed during the write, or before it
/// while the broker did not run and the peer drained its window.
#[test]
fn a_write_the_socket_takes_whole_completes_whatever_the_clock_reads() {
    let session = ticks_of(Arc::new(FakeClock::new(reading(100))));
    let cancelled = control();
    let deadline = Instant::now() + TEST_WRITE_TIMEOUT;
    // The clock's reading before the attempt, and after it.
    let schedules = [
        (deadline - NS, deadline - NS),
        (deadline - NS, deadline),
        (deadline - NS, deadline + NS),
        (deadline, deadline),
        (deadline + NS, deadline + NS),
    ];
    for coalesced in [false, true] {
        for (before, after) in schedules {
            let mut active = active_write(late_frames(coalesced), 1, deadline);
            let clock = Cell::new(before);
            let writes = Cell::new(0);
            let mut write = |head: &[u8], tail: &[u8]| {
                writes.set(writes.get() + 1);
                clock.set(after);
                Ok(head.len() + tail.len())
            };
            let result = write_attempt(
                &mut active,
                &cancelled,
                &session,
                &|| clock.get(),
                &general,
                &mut write,
            );
            let case = (before.duration_since(deadline - NS), after);
            assert_eq!(
                (result, writes.get()),
                (Ok(Attempt::Done), 1),
                "coalesced {coalesced}, {case:?}"
            );
            assert_eq!(active.offset, active.frame.total_len());
        }
    }
}

/// A late completion at the task, run as the single-owner pass runs it
/// and under a reactor thread: a write whose budget ran out while the broker did
/// not run is resumed with room in the socket and leaves whole. Each of
/// its frames is reported complete once, the connection goes on, and
/// the next frame leaves.
#[test]
fn a_late_complete_write_keeps_the_connection_and_reports_each_frame_once() {
    for coalesced in [false, true] {
        for threaded in [false, true] {
            let what = format!("coalesced {coalesced}, threaded {threaded}");
            let frames = late_frames(coalesced);
            let count = frames.len();
            let mut expected: Vec<u8> = Vec::new();
            for frame in &frames {
                frame.append_to_vec(&mut expected);
            }
            let deadline = Instant::now() + TEST_WRITE_TIMEOUT;
            let active = active_write(frames, 1, deadline);
            let (server, mut peer) = socket_pair();
            peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
            let pool = Reactors::new(1).unwrap();
            let (core, connection) = if threaded {
                open_on(&pool, server, Wake::new(), None, false).unwrap()
            } else {
                open(server, Wake::new(), None, false).unwrap()
            };
            // The broker resumes one nanosecond past the deadline.
            connection.set_write_clock(&[deadline + NS]);
            let mut task = manual_task(&connection);
            task.active = Some(Box::new(active));
            task.watermark.took(count);
            let mut manual = None;
            if threaded {
                pool.register(&core.link, Box::new(task));
            } else {
                manual = Some(task);
            }
            let mut scratch = ReactorScratch::new();
            // The single-owner pass runs the task's turns on its own
            // thread, as here; a reactor thread runs them on its own.
            let mut run = || {
                if let Some(task) = manual.as_mut() {
                    for _ in 0..2 {
                        if let Err(code) = task.turn(&mut scratch) {
                            panic!("{what}: the task ended with {code}");
                        }
                    }
                }
            };
            run();
            let mut received = vec![0; expected.len() - 1];
            peer.read_exact(&mut received)
                .unwrap_or_else(|e| panic!("{what}: {e}: {:?}", connection.terminal_reason()));
            assert_eq!(received, expected[1..], "{what}");
            let mut written = Vec::new();
            let end = Instant::now() + Duration::from_secs(2);
            while written.len() < count && Instant::now() < end {
                run();
                connection.drain_written(&mut written, 8);
                thread::sleep(Duration::from_millis(1));
            }
            assert_eq!(
                completed(&written),
                (1..=count as u64).map(correlation).collect::<Vec<_>>(),
                "{what}"
            );
            assert_eq!(connection.terminal_reason(), None, "{what}");
            // The next frame leaves, with its own receipt.
            connection
                .try_send_outgoing(tracked(9, &[0xd0, 0]))
                .unwrap();
            run();
            let mut next = [0u8; 2];
            peer.read_exact(&mut next)
                .unwrap_or_else(|e| panic!("{what}: {e}: {:?}", connection.terminal_reason()));
            assert_eq!(next, [0xd0, 0], "{what}");
            written.clear();
            let end = Instant::now() + Duration::from_secs(2);
            while written.is_empty() && Instant::now() < end {
                run();
                connection.drain_written(&mut written, 8);
                thread::sleep(Duration::from_millis(1));
            }
            assert_eq!(completed(&written), [correlation(9)], "{what}");
            assert_eq!(connection.terminal_reason(), None, "{what}");
            connection.close();
        }
    }
}

/// An attempt that takes no byte at or past the deadline ends the write
/// at once, refused (EAGAIN) or interrupted, and buys no other attempt.
/// One nanosecond before it none does. A byte taken starts the time
/// again, even past the deadline.
#[test]
fn an_attempt_without_a_byte_at_or_past_the_deadline_cannot_buy_a_retry() {
    let session = ticks_of(Arc::new(FakeClock::new(reading(100))));
    let cancelled = control();
    let deadline = Instant::now() + TEST_WRITE_TIMEOUT;
    for kind in [
        io::ErrorKind::Other,
        io::ErrorKind::WouldBlock,
        io::ErrorKind::Interrupted,
    ] {
        for (after, late) in [
            (deadline - NS, false),
            (deadline, true),
            (deadline + NS, true),
        ] {
            let case = format!("{kind:?}, read {after:?} for {deadline:?}");
            let mut active = active_write(late_frames(false), 0, deadline);
            let began = active.advanced;
            let clock = Cell::new(deadline - NS - NS);
            let writes = Cell::new(0);
            let mut write = |_: &[u8], _: &[u8]| {
                writes.set(writes.get() + 1);
                clock.set(after);
                if kind == io::ErrorKind::Other {
                    Ok(1)
                } else {
                    Err(io::Error::from(kind))
                }
            };
            let result = write_attempt(
                &mut active,
                &cancelled,
                &session,
                &|| clock.get(),
                &general,
                &mut write,
            );
            let expected = match kind {
                io::ErrorKind::Other => Ok(Attempt::Advanced),
                _ if late => Err(WriteFailure::Failed("write_timeout")),
                io::ErrorKind::WouldBlock => Ok(Attempt::Blocked),
                _ => Ok(Attempt::Interrupted),
            };
            assert_eq!((result, writes.get()), (expected, 1), "{case}");
            let short = usize::from(kind == io::ErrorKind::Other);
            assert_eq!(active.offset, short, "{case}");
            let advanced = if short == 1 { after } else { began };
            assert_eq!(active.advanced, advanced, "{case}");
        }
    }
}

/// The first frame of a write in progress on `connection`, which the
/// socket refuses at `now`, then what the task answers.
fn refused_at(
    connection: &Connection,
    task: &mut Task,
    scratch: &mut ReactorScratch,
    now: Instant,
) -> Result<Turn, &'static str> {
    connection.script_writes(&[ScriptedWrite::WouldBlock]);
    connection.set_write_clock(&[now]);
    task.turn(scratch)
}

/// A client that takes a byte from time to time, each time just before
/// the limit, is never closed for it: each byte starts the time again.
/// The first wait without a byte that reaches the limit closes it.
#[test]
fn a_client_that_takes_a_byte_from_time_to_time_is_closed_only_when_it_stops() {
    let (connection, _peer) = manual_pair();
    let mut task = manual_task(&connection);
    let mut scratch = ReactorScratch::new();
    connection
        .try_send_outgoing(tracked(1, &[0x30, 6, 0, 1, b't', 1, 2, 3]))
        .unwrap();
    // The write begins with the clock of the process, not the test's.
    let turn = refused_at(&connection, &mut task, &mut scratch, Instant::now()).unwrap();
    assert!(turn.deadline.is_some() && task.active.is_some());
    let mut now = task.active.as_ref().unwrap().advanced;
    for byte in 1..=6 {
        now += TEST_WRITE_TIMEOUT - NS;
        connection.script_writes(&[ScriptedWrite::AtMost(1), ScriptedWrite::WouldBlock]);
        connection.set_write_clock(&[now]);
        let turn = task
            .turn(&mut scratch)
            .unwrap_or_else(|code| panic!("closed at byte {byte}: {code}"));
        assert_eq!(task.active.as_ref().unwrap().offset, byte);
        assert_eq!(turn.deadline, Some(now + TEST_WRITE_TIMEOUT));
    }
    let limit = now + TEST_WRITE_TIMEOUT;
    assert!(refused_at(&connection, &mut task, &mut scratch, limit - NS).is_ok());
    assert_eq!(
        refused_at(&connection, &mut task, &mut scratch, limit),
        Err("write_timeout")
    );
}

/// The system can take a last few bytes of a client that reads nothing
/// any longer, and says nothing of it. The attempt made for them soon
/// after the output stopped starts the time again, not the one at the
/// limit. A connection closed after that does not wait.
#[test]
fn the_last_bytes_the_system_takes_start_the_time_again_soon_not_at_the_limit() {
    for closed in [false, true] {
        let (server, _peer) = socket_pair();
        let limits = TransportLimits::writing(10 * SOON);
        let pool = Reactors::shared().unwrap();
        let (_, connection) =
            open_with(pool, server, Wake::new(), None, Wire::Tcp, &limits).unwrap();
        let connection = connection.opened();
        let mut task = manual_task(&connection);
        let mut scratch = ReactorScratch::new();
        connection
            .try_send_outgoing(tracked(1, &[0x30, 4, 0, 1, b't', 1]))
            .unwrap();
        let turn = refused_at(&connection, &mut task, &mut scratch, Instant::now()).unwrap();
        let soon = task.active.as_ref().unwrap().advanced + SOON;
        assert_eq!(turn.deadline, Some(soon));
        connection.script_writes(&[ScriptedWrite::AtMost(1), ScriptedWrite::WouldBlock]);
        connection.set_write_clock(&[soon]);
        let turn = task.turn(&mut scratch).unwrap();
        assert_eq!(turn.deadline, Some(soon + SOON));
        let turn = refused_at(&connection, &mut task, &mut scratch, soon + SOON).unwrap();
        let limit = soon + 10 * SOON;
        assert_eq!(turn.deadline, Some(limit));
        let ends = if closed {
            connection.arm_flush();
            soon + SOON
        } else {
            assert!(refused_at(&connection, &mut task, &mut scratch, limit - NS).is_ok());
            limit
        };
        assert_eq!(
            refused_at(&connection, &mut task, &mut scratch, ends),
            Err("write_timeout")
        );
    }
}

/// Once the core began its closing flush, a write in progress has the
/// short time without a byte, still renewed by each byte.
#[test]
fn a_write_of_a_closing_connection_has_the_short_time_without_a_byte() {
    let (connection, _peer) = manual_pair();
    let mut task = manual_task(&connection);
    let mut scratch = ReactorScratch::new();
    connection
        .try_send_outgoing(tracked(1, &[0x30, 4, 0, 1, b't', 1]))
        .unwrap();
    refused_at(&connection, &mut task, &mut scratch, Instant::now()).unwrap();
    let began = task.active.as_ref().unwrap().advanced;
    connection.arm_flush();
    assert_eq!(task.deadline(true), Some(began + SHORT_WRITE_TIMEOUT));
    let now = began + SHORT_WRITE_TIMEOUT;
    connection.script_writes(&[ScriptedWrite::AtMost(1), ScriptedWrite::WouldBlock]);
    connection.set_write_clock(&[now]);
    let turn = task.turn(&mut scratch).unwrap();
    assert_eq!(turn.deadline, Some(now + SHORT_WRITE_TIMEOUT));
    assert_eq!(
        refused_at(
            &connection,
            &mut task,
            &mut scratch,
            now + SHORT_WRITE_TIMEOUT
        ),
        Err("write_timeout")
    );
}

/// The task of a silent client sleeps until the general limit, a minute
/// here. The core that begins its closing flush wakes it, and the client
/// is closed at the short limit. The core that needs its room wakes it
/// too, and it ends at once.
#[test]
fn a_sleeping_task_is_woken_by_the_core_that_closes_or_needs_the_room() {
    for (needed, code) in [(false, "write_timeout"), (true, "write_room_needed")] {
        let (server, _peer) = socket_pair();
        fill_socket(&server);
        let connection = spawn_with_clock(server, system()).unwrap();
        connection
            .try_send_outgoing(tracked(1, &[0xd0, 0]))
            .unwrap();
        thread::sleep(2 * SHORT_WRITE_TIMEOUT);
        assert!(
            !connection.is_finished(),
            "{:?}",
            connection.terminal_reason()
        );
        let started = Instant::now();
        if needed {
            connection.end_for_room(1, u64::MAX);
        } else {
            connection.arm_flush();
        }
        while !connection.is_finished() && started.elapsed() < Duration::from_secs(5) {
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(connection.terminal_reason(), Some(code));
        assert!(connection.is_finished());
    }
}

/// A write that waits is tried again when it is asked, without a word from
/// the system: the socket had room all along.
#[test]
fn a_write_that_waits_is_tried_again_when_asked() {
    let (server, mut peer) = socket_pair();
    let connection = spawn_with_clock(server, system()).unwrap();
    // The socket's first writable edge is taken before the test.
    thread::sleep(Duration::from_millis(50));
    connection.script_writes(&[ScriptedWrite::WouldBlock]);
    (connection.try_send_outgoing(tracked(1, &[0xd0, 0]))).unwrap();
    thread::sleep(Duration::from_millis(50));
    assert_eq!(connection.output_progress().taken, 0);
    connection.try_output();
    let mut received = [0; 2];
    peer.read_exact(&mut received).unwrap();
    assert_eq!(received, [0xd0, 0]);
}

/// A socket that is full ends the turn that begins a write, whatever is
/// written: a frame alone, one that may expire, two together. Nothing tells
/// that a further attempt would do better. What was begun leaves once, when
/// the socket takes it.
#[test]
fn a_full_socket_ends_the_turn_that_begins_a_write() {
    let (bytes, expiry) = timed_frame();
    let timed = |sequence| Write {
        expiry: Some(Box::new(expiry)),
        ..tracked(sequence, &bytes)
    };
    let plain = |sequence| tracked(sequence, &[0xd0, 0]);
    for (case, frames) in [
        ("alone", vec![plain(1)]),
        ("may expire", vec![timed(1)]),
        ("together", vec![plain(1), plain(2)]),
    ] {
        let (connection, _peer) = manual_pair();
        let mut task = manual_task(&connection);
        let mut scratch = ReactorScratch::new();
        let count = frames.len();
        for frame in frames {
            connection.try_send_outgoing(frame).unwrap();
        }
        connection.script_writes(&[ScriptedWrite::WouldBlock]);
        assert!(!task.output_turn(&mut scratch).unwrap(), "{case}");
        assert_eq!(task.active.as_ref().map(|a| a.offset), Some(0), "{case}");
        assert!(task.output_turn(&mut scratch).unwrap(), "{case}");
        assert!(task.active.is_none(), "{case}");
        let mut written = Vec::new();
        connection.drain_written(&mut written, 8);
        assert_eq!(written.len(), count, "{case}: {written:?}");
    }
}

/// The progress of an output counts the frames queued, those that left
/// and the bytes the socket took, of whole writes and of parts. A
/// connection ends for its room if one of the frames named has not left,
/// not if only later ones wait, and the frame cut short is reported
/// failed. Its task judges, after an attempt: one that brings the socket
/// to the bytes asked spares it.
#[test]
fn a_connection_is_ended_for_its_room_unless_the_frames_named_have_left() {
    let (connection, mut peer) = manual_pair();
    let mut task = manual_task(&connection);
    let mut scratch = ReactorScratch::new();
    let progress = |queued, written, taken| OutputProgress {
        queued,
        written,
        taken,
        received: 0,
        input_changes: 0,
        unanswered: None,
    };
    assert_eq!(connection.output_progress(), progress(0, 0, 0));
    let ping = |sequence| tracked(sequence, &[0xd0, 0]);
    connection.try_send_outgoing(ping(1)).unwrap();
    task.turn(&mut scratch).unwrap();
    assert_eq!(connection.output_progress(), progress(1, 1, 2));
    connection.try_send_outgoing(ping(2)).unwrap();
    connection.script_writes(&[ScriptedWrite::AtMost(1), ScriptedWrite::WouldBlock]);
    task.turn(&mut scratch).unwrap();
    connection.try_send_outgoing(ping(3)).unwrap();
    assert_eq!(connection.output_progress(), progress(3, 1, 3));
    connection.end_for_room(1, u64::MAX);
    connection.script_writes(&[ScriptedWrite::WouldBlock]);
    task.turn(&mut scratch).unwrap();
    connection.end_for_room(2, 3);
    connection.script_writes(&[ScriptedWrite::WouldBlock]);
    task.turn(&mut scratch).unwrap();
    connection.end_for_room(2, 4);
    assert_eq!(connection.terminal_reason(), None);
    connection.script_writes(&[ScriptedWrite::WouldBlock]);
    let code = task.turn(&mut scratch).unwrap_err();
    assert_eq!(code, "write_room_needed");
    Box::new(task).finish(code);
    let mut received = Vec::new();
    peer.read_to_end(&mut received).unwrap();
    assert_eq!(received, [0xd0, 0, 0xd0]);
    assert_eq!(connection.terminal_reason(), Some("write_room_needed"));
    assert_eq!(connection.output_progress(), progress(3, 1, 3));
    let mut written = Vec::new();
    connection.drain_written(&mut written, 8);
    assert!(
        matches!(written.as_slice(), [
                Written::Complete { correlation: first, bytes: 2 },
                Written::Failed { correlation: second, .. },
                Written::Failed { correlation: third, .. },
            ] if *first == correlation(1) && *second == correlation(2) && *third == correlation(3)),
        "{written:?}"
    );
}

/// The socket of a client that reads takes nothing for seconds, then some
/// bytes at the attempt that judges it: it is spared, its frame goes on,
/// and it is not asked again. One without a frame that waits is not judged.
#[test]
fn the_attempt_that_judges_spares_a_client_that_takes_bytes() {
    let (connection, _peer) = manual_pair();
    let mut task = manual_task(&connection);
    let mut scratch = ReactorScratch::new();
    connection.set_write_clock(&[Instant::now()]);
    connection.end_for_room(1, 4);
    task.turn(&mut scratch).unwrap();
    connection.try_send_outgoing(tracked(1, &[0; 9])).unwrap();
    connection.script_writes(&[ScriptedWrite::AtMost(4), ScriptedWrite::WouldBlock]);
    task.turn(&mut scratch).unwrap();
    connection.script_writes(&[ScriptedWrite::WouldBlock]);
    task.turn(&mut scratch).unwrap();
    assert_eq!(connection.output_progress().taken, 4);
    task.turn(&mut scratch).unwrap();
    assert_eq!(connection.output_progress().written, 1);
}

/// A client that reads nothing and ends its input is closed at the short
/// limit though the transport reads nothing of it until then: the poll tells
/// the end of the input, not a read. Before that end it is not closed. What
/// it sent is read once the write has failed.
#[test]
fn an_input_that_ends_unread_shortens_the_write() {
    let (server, mut peer) = socket_pair();
    fill_socket(&server);
    let connection = spawn_with_clock(server, system()).unwrap();
    connection.hold_input_for_test(true);
    connection
        .try_send_outgoing(tracked(1, &[0xd0, 0]))
        .unwrap();
    peer.write_all(&[0xc0, 0]).unwrap();
    thread::sleep(2 * SHORT_WRITE_TIMEOUT);
    assert!(
        !connection.is_finished(),
        "{:?}",
        connection.terminal_reason()
    );
    let started = Instant::now();
    peer.shutdown(Shutdown::Write).unwrap();
    while !connection.is_finished() && started.elapsed() < Duration::from_secs(5) {
        thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(connection.terminal_reason(), Some("write_timeout"));
    assert!(connection.input_ended(), "what came before is read");
}

/// Before an attempt only cancellation and the first byte's message
/// expiry are judged, as before any attempt: an overdue frame that
/// expired before its first byte is disposed of, and a cancelled one
/// ends the task, neither reaching the socket.
#[test]
fn cancellation_and_first_byte_expiry_win_over_an_overdue_attempt() {
    let deadline = Instant::now();
    let overdue = || deadline + NS;
    let (bytes, expiry) = timed_frame();
    let session = ticks_of(Arc::new(FakeClock::new(reading(expiry.expiry.deadline()))));
    let mut active = active_write(
        vec![Write {
            bytes: FrameBytes::from(bytes),
            expiry: Some(Box::new(expiry)),
            ..tracked(1, &[])
        }],
        0,
        deadline,
    );
    let mut write =
        |_: &[u8], _: &[u8]| -> io::Result<usize> { panic!("an expired frame reached the socket") };
    assert_eq!(
        write_attempt(
            &mut active,
            &control(),
            &session,
            &overdue,
            &general,
            &mut write,
        ),
        Err(WriteFailure::NotStarted)
    );
    let mut active = active_write(late_frames(true), 1, deadline);
    let cancelled = control();
    cancelled.store(true, Ordering::Release);
    let mut write = |_: &[u8], _: &[u8]| -> io::Result<usize> {
        panic!("a cancelled write reached the socket")
    };
    assert_eq!(
        write_attempt(
            &mut active,
            &cancelled,
            &ticks_of(Arc::new(FakeClock::new(reading(100)))),
            &overdue,
            &general,
            &mut write,
        ),
        Err(WriteFailure::Failed("cancelled"))
    );
}

/// The receipts of a write that its limit ends, at the task, after an
/// attempt that took a part of it: a coalesced write reports the frames
/// that left whole complete and the rest failed, each once; a timed frame
/// whose first bytes left is reported failed, once.
#[test]
fn an_overdue_incomplete_write_reports_its_prefix_and_its_remainder_once() {
    // Three coalesced frames of two bytes; the attempt takes three.
    let (connection, mut peer) = manual_pair();
    let mut task = manual_task(&connection);
    let deadline = Instant::now() + TEST_WRITE_TIMEOUT;
    let frames = (1..=3)
        .map(|sequence| tracked(sequence, &[0xd0, 0]))
        .collect();
    task.active = Some(Box::new(active_write(frames, 0, deadline)));
    task.watermark.took(3);
    connection.script_writes(&[ScriptedWrite::AtMost(3), ScriptedWrite::WouldBlock]);
    connection.set_write_clock(&[deadline, deadline + TEST_WRITE_TIMEOUT]);
    let code = task.turn(&mut ReactorScratch::new()).unwrap_err();
    assert_eq!((code, connection.socket_writes()), ("write_timeout", 2));
    Box::new(task).finish(code);
    let mut written = Vec::new();
    connection.drain_written(&mut written, 8);
    assert!(
        matches!(written.as_slice(), [
                Written::Complete { correlation: first, bytes: 2 },
                Written::Failed { correlation: second, code: "write_timeout" },
                Written::Failed { correlation: third, code: "write_timeout" },
            ] if *first == correlation(1) && *second == correlation(2) && *third == correlation(3)),
        "{written:?}"
    );
    peer.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
    let mut received = Vec::new();
    peer.read_to_end(&mut received).unwrap();
    assert_eq!(received, [0xd0, 0, 0xd0]);
    // A timed frame: its write is built by the turn.
    let (connection, _peer) = manual_pair();
    let mut task = manual_task(&connection);
    let (bytes, expiry) = timed_frame();
    connection
        .try_send_outgoing(Write {
            bytes: FrameBytes::from(bytes),
            expiry: Some(Box::new(expiry)),
            ..tracked(1, &[])
        })
        .unwrap();
    connection.script_writes(&[ScriptedWrite::AtMost(1), ScriptedWrite::WouldBlock]);
    let now = Instant::now();
    connection.set_write_clock(&[now, now + TEST_WRITE_TIMEOUT]);
    let code = task.turn(&mut ReactorScratch::new()).unwrap_err();
    assert_eq!((code, connection.socket_writes()), ("write_timeout", 2));
    Box::new(task).finish(code);
    let mut written = Vec::new();
    connection.drain_written(&mut written, 8);
    assert!(
        matches!(written.as_slice(), [
                Written::Failed { correlation: failed, code: "write_timeout" },
            ] if *failed == correlation(1)),
        "{written:?}"
    );
}

/// Close and credit stay independent of a late completion. The receipt
/// of a write that left whole past its deadline, refused by a full
/// lane, keeps the refused receipts' own budget, counted from the
/// refusal and not extended by the write; it ends the task when that
/// budget runs out, the frame reported complete once. A close makes
/// the task attempt no overdue write: its frames fail with the close's
/// reason, which stays the task's.
#[test]
fn a_late_completion_extends_neither_the_receipt_budget_nor_a_close() {
    let (connection, _peer) = manual_pair();
    let mut task = manual_task(&connection);
    fill_written_lane(&connection);
    let deadline = Instant::now() + TEST_WRITE_TIMEOUT;
    task.active = Some(Box::new(active_write(late_frames(false), 1, deadline)));
    task.watermark.took(1);
    connection.set_write_clock(&[deadline + NS]);
    let turn = task.turn(&mut ReactorScratch::new()).unwrap();
    assert!(task.active.is_none(), "the write did not complete");
    let stalled = task.stalled.as_ref().expect("the receipt was refused");
    assert_eq!(stalled.reports.len(), 1);
    let since = stalled.stalled_since.expect("the refusal's instant");
    assert_eq!(turn.deadline, Some(since + RESULT_WAIT));
    // The core collects nothing for the whole wait.
    task.stalled.as_mut().unwrap().stalled_since = Some(
        Instant::now()
            .checked_sub(RESULT_WAIT)
            .expect("a monotonic clock older than the wait"),
    );
    let code = task.turn(&mut ReactorScratch::new()).unwrap_err();
    assert_eq!(code, "write_result_queue_full");
    Box::new(task).finish(code);
    let mut written = Vec::new();
    connection.drain_written(&mut written, WRITTEN_SLOTS + 2);
    assert!(
        matches!(&written[WRITTEN_SLOTS..], [
                Written::Complete { correlation: first, bytes: 4 },
            ] if *first == correlation(1)),
        "{:?}",
        &written[WRITTEN_SLOTS..]
    );
    // A close while an overdue write waits for room.
    let (connection, mut peer) = manual_pair();
    let mut task = manual_task(&connection);
    task.active = Some(Box::new(active_write(late_frames(true), 1, deadline)));
    task.watermark.took(2);
    connection.set_write_clock(&[deadline + NS]);
    connection.close();
    let code = task.turn(&mut ReactorScratch::new()).unwrap_err();
    assert_eq!((code, connection.socket_writes()), ("cancelled", 0));
    Box::new(task).finish(code);
    let mut written = Vec::new();
    connection.drain_written(&mut written, 8);
    assert!(
        matches!(written.as_slice(), [
                Written::Failed { correlation: first, code: "cancelled" },
                Written::Failed { correlation: second, code: "cancelled" },
            ] if *first == correlation(1) && *second == correlation(2)),
        "{written:?}"
    );
    assert_eq!(connection.terminal_reason(), Some("cancelled"));
    peer.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
    let mut received = Vec::new();
    peer.read_to_end(&mut received).unwrap();
    assert!(received.is_empty(), "{received:?} left after the close");
}

/// Q1's frames and the correlation each was submitted with.
#[cfg(all(feature = "model-trace", feature = "test-hooks"))]
fn q1_submitted() -> [(&'static str, Option<(EffectId, ConnectionKey)>); 3] {
    [
        ("PUBLISH:1", correlation(1)),
        ("DISCONNECT", correlation(2)),
        ("PUBLISH:2", correlation(3)),
    ]
}

/// The frame a write report of Q1 completes: the submitted frame whose
/// correlation it carries, or none.
#[cfg(all(feature = "model-trace", feature = "test-hooks"))]
fn q1_frame(
    report: &Written,
    submitted: &[(&'static str, Option<(EffectId, ConnectionKey)>)],
) -> Option<&'static str> {
    match report {
        Written::Complete {
            correlation: Some(reported),
            ..
        } => submitted
            .iter()
            .find(|(_, submitted)| *submitted == Some(*reported))
            .map(|(frame, _)| *frame),
        _ => None,
    }
}

/// A completion names its frame by the whole correlation it was
/// submitted with: the same sequence from another connection
/// generation, session, epoch or owner names no frame of Q1.
#[cfg(all(feature = "model-trace", feature = "test-hooks"))]
#[test]
fn q1_names_a_completion_by_its_whole_correlation() {
    let submitted = q1_submitted();
    let (effect, key) = correlation(2).unwrap();
    let complete = |effect: EffectId, key: ConnectionKey| Written::Complete {
        correlation: Some((effect, key)),
        bytes: 2,
    };
    assert_eq!(
        q1_frame(&complete(effect, key), &submitted),
        Some("DISCONNECT")
    );
    let others = [
        (
            effect,
            ConnectionKey {
                generation: ConnectionGeneration::new(2),
                ..key
            },
        ),
        (
            effect,
            ConnectionKey {
                session: SessionId::new(2),
                ..key
            },
        ),
        (
            EffectId {
                epoch: RunEpoch::new(2),
                ..effect
            },
            key,
        ),
        (
            EffectId {
                owner: LogicalOwnerId::new(2),
                ..effect
            },
            key,
        ),
    ];
    for (effect, key) in others {
        assert_eq!(
            q1_frame(&complete(effect, key), &submitted),
            None,
            "{effect:?} {key:?} is not DISCONNECT's correlation"
        );
    }
    let uncorrelated = Written::Complete {
        correlation: None,
        bytes: 2,
    };
    assert_eq!(q1_frame(&uncorrelated, &submitted), None);
}

/// Q1 holds the socket while the owner submits PUBLISH, DISCONNECT, PUBLISH.
#[cfg(all(feature = "model-trace", feature = "test-hooks"))]
fn q1_recorded(no_seal: bool, planted: &str, name: &str) -> (Vec<Vec<u8>>, Vec<String>) {
    let (mut connection, mut peer) = pair();
    connection.hold_output(true);
    // Each frame correlated with its own sequence: a write report names
    // the frame it completes.
    let submitted = q1_submitted();
    let write = |bytes: &[u8], sequence: u64| Write {
        bytes: FrameBytes::from_slice(bytes),
        correlation: correlation(sequence),
        payload: None,
        expiry: None,
        report: WriteReport::Complete,
        live: None,
    };
    let reported = |report: Written| {
        q1_frame(&report, &submitted)
            .unwrap_or_else(|| panic!("not the completion of a submitted frame: {report:?}"))
    };
    let first = [0x30, 4, 0, 1, b'1', 0];
    let second = [0x30, 4, 0, 1, b'2', 0];
    let disconnect = codec::disconnect_reason(0x8e);
    crate::model_trace::begin_family("disconnect-queue");
    NO_SEAL.with(|planted| planted.set(no_seal));
    let mut admitted = 0;
    admitted += usize::from(connection.try_send_outgoing(write(&first, 1)).is_ok());
    admitted += usize::from(connection.try_send_outgoing(write(&disconnect, 2)).is_ok());
    admitted += usize::from(connection.try_send_outgoing(write(&second, 3)).is_ok());
    NO_SEAL.with(|planted| planted.set(false));
    crate::model_trace::emit(|| {
        Some(crate::model_trace::Record::new(
            crate::model_trace::Actor::Task,
            "TaskRuns",
            serde_json::json!({}),
        ))
    });
    connection.hold_output(false);
    // Every admitted frame written: a fact of the task, waited for.
    let report_read = |report: Written| {
        let frame = reported(report);
        crate::model_trace::emit(|| {
            Some(crate::model_trace::Record::new(
                crate::model_trace::Actor::Coord,
                "WriteReported",
                serde_json::json!({"report": "complete", "frame": frame}),
            ))
        });
    };
    for _ in 0..admitted {
        let report = connection.written.recv_timeout(Duration::from_secs(30));
        report_read(report.expect("a write report"));
    }
    peer.set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    let mut packets = Vec::new();
    for _ in 0..admitted {
        let mut header = [0u8; 2];
        peer.read_exact(&mut header).unwrap();
        assert!(header[1] < 0x80, "a short packet");
        let mut body = vec![0u8; usize::from(header[1])];
        peer.read_exact(&mut body).unwrap();
        let packet = [header.as_slice(), &body].concat();
        let frame = match packet[0] {
            0xe0 => "DISCONNECT".to_owned(),
            _ => format!("PUBLISH:{}", char::from(packet[4])),
        };
        crate::model_trace::emit(|| {
            Some(crate::model_trace::Record::new(
                crate::model_trace::Actor::Client,
                "ClientRead",
                serde_json::json!({ "frame": frame }),
            ))
        });
        packets.push(packet);
    }
    crate::model_trace::emit(|| {
        Some(crate::model_trace::Record::new(
            crate::model_trace::Actor::Coord,
            "Close",
            serde_json::json!({}),
        ))
    });
    connection.close();
    // A close the owner decided: the task still reports it.
    match incoming(&connection) {
        Incoming::Closed { code } => assert_eq!(code, "cancelled"),
        other => panic!("expected the close, got {other:?}"),
    }
    // The reactor retired the task: every report it published is in.
    finish(&mut connection);
    let finished = connection.is_finished();
    while let Ok(report) = connection.written.try_recv() {
        report_read(report);
    }
    let (accepting, queued) = {
        let state = connection.core.outgoing.lock().unwrap();
        (state.takes == Takes::Frames, state.queue.len())
    };
    let mut rest = Vec::new();
    let end = peer.read_to_end(&mut rest).is_ok() && rest.is_empty();
    crate::model_trace::emit(|| {
        Some(crate::model_trace::Record::new(
            crate::model_trace::Actor::Task,
            "TaskEnded",
            serde_json::json!({
                "accepting": accepting,
                "queued": queued,
                "end": end,
                "finished": finished,
            }),
        ))
    });
    let mut lines = vec![queue_trace_header(planted)];
    lines.extend(crate::model_trace::finish());
    if let Some(out) = std::env::var_os("MQTTIUMD_MODEL_TRACE_DIR") {
        let path = std::path::Path::new(&out).join(name);
        std::fs::write(&path, lines.join("\n") + "\n").unwrap();
        eprintln!("trace written to {}", path.display());
    }
    (packets, lines)
}

#[cfg(all(feature = "model-trace", feature = "test-hooks"))]
#[test]
fn q1_records_a_trace_of_the_disconnect_queue_family() {
    let (packets, _lines) = q1_recorded(false, "none", "q1.ndjson");
    let disconnect = codec::disconnect_reason(0x8e);
    assert_eq!(packets, [vec![0x30, 4, 0, 1, b'1', 0], disconnect]);
}

/// The planted defect admits PUBLISH 2 after the DISCONNECT, and the
/// socket carries it: the checker must refuse the trace.
#[cfg(all(feature = "model-trace", feature = "test-hooks"))]
#[test]
fn q1_records_the_trace_of_a_disconnect_that_does_not_seal() {
    let (packets, _lines) = q1_recorded(true, "no-seal", "q1-no-seal.ndjson");
    assert_eq!(packets.len(), 3);
    assert_eq!(packets[2], [0x30, 4, 0, 1, b'2', 0]);
}

#[test]
fn oversized_header_is_refused_without_waiting_for_its_body() {
    let (mut connection, mut peer) = pair();
    peer.write_all(&[0x34, 0xff, 0xff, 0x7f]).unwrap();
    refused(&connection, "packet_too_large");
    // The write side stays: the runtime can name the cause, and what
    // the peer still sends is dropped, not framed.
    peer.write_all(&[0xc0, 0]).unwrap();
    connection
        .outgoing
        .try_send(Write {
            correlation: None,
            bytes: FrameBytes::from_slice(&[0xe0, 2, 0x95, 0]),
            payload: None,
            expiry: None,
            report: WriteReport::Complete,
            live: None,
        })
        .unwrap();
    let mut answer = [0u8; 4];
    peer.read_exact(&mut answer).unwrap();
    assert_eq!(answer, [0xe0, 2, 0x95, 0]);
    assert!(connection.incoming.try_recv().is_err());
    // The peer's end adds nothing to the refusal, and the transport
    // still writes until it is closed.
    drop(peer);
    thread::sleep(Duration::from_millis(50));
    assert!(connection.incoming.try_recv().is_err());
    assert!(
        !connection.is_finished(),
        "{:?}",
        connection.terminal_reason()
    );
    connection.close();
    finish(&mut connection);
}

#[test]
fn eof_in_body_is_distinct_from_clean_eof() {
    let (mut connection, mut peer) = pair();
    peer.write_all(&[0x34, 3, 0]).unwrap();
    peer.shutdown(Shutdown::Write).unwrap();
    input_ended(&connection, "truncated_packet");
    connection.close();
    finish(&mut connection);
    let (mut connection, peer) = pair();
    peer.shutdown(Shutdown::Write).unwrap();
    input_ended(&connection, "eof");
    connection.close();
    finish(&mut connection);
}

#[test]
fn output_is_confirmed_only_after_all_bytes_are_written() {
    let (mut connection, mut peer) = pair();
    connection
        .outgoing
        .send(Write {
            correlation: None,
            bytes: FrameBytes::from_slice(&[0xd0, 0]),
            payload: None,
            expiry: None,
            report: WriteReport::Complete,
            live: None,
        })
        .unwrap();
    let result = connection
        .written
        .recv_timeout(Duration::from_millis(600))
        .unwrap();
    assert!(matches!(
        result,
        Written::Complete {
            correlation: None,
            bytes: 2
        }
    ));
    let mut bytes = [0; 2];
    peer.set_read_timeout(Some(Duration::from_millis(600)))
        .unwrap();
    peer.read_exact(&mut bytes).unwrap();
    assert_eq!(bytes, [0xd0, 0]);
    connection.close();
    finish(&mut connection);
}

#[test]
fn nonreading_peer_is_closed_at_its_write_timeout() {
    let pool = Reactors::new(1).unwrap();
    let (server, peer) = socket_pair();
    let mut connection = spawn_plain_on(&pool, server, system());
    socket2::SockRef::from(&peer)
        .set_recv_buffer_size(4096)
        .unwrap();
    let started = Instant::now();
    for _ in 0..OUTPUT_SLOTS {
        connection
            .outgoing
            .send(Write {
                correlation: None,
                bytes: FrameBytes::from(vec![0; 65_536]),
                payload: None,
                expiry: None,
                report: WriteReport::Complete,
                live: None,
            })
            .unwrap();
    }
    let mut failed = false;
    for _ in 0..OUTPUT_SLOTS {
        match connection
            .written
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
        {
            Written::Failed { code, .. } => {
                assert_eq!(code, "write_timeout");
                failed = true;
                break;
            }
            Written::Complete { .. } => {}
            other => panic!("unexpected result: {other:?}"),
        }
    }
    assert!(failed, "test did not reach socket backpressure");
    assert!(started.elapsed() < Duration::from_secs(1));
    finish(&mut connection);
}

#[test]
fn cancellation_ends_idle_and_partial_socket_tasks() {
    for partial in [false, true] {
        let (mut connection, mut peer) = pair();
        if partial {
            peer.write_all(&[0x34, 127, 0]).unwrap();
        }
        connection.close();
        finish(&mut connection);
    }
}

#[test]
fn noncanonical_header_is_a_malformed_packet_not_clean_eof() {
    let (mut connection, mut peer) = pair();
    peer.write_all(&[0xc0, 0x80, 0]).unwrap();
    refused(&connection, "malformed_header");
    connection.close();
    finish(&mut connection);
}

/// Runs a task the way its reactor thread does: again while it advances
/// and has not settled.
fn turn_until_rest(task: &mut Task, scratch: &mut ReactorScratch) {
    for _ in 0..reactor::TURNS {
        let done = task.turn(scratch).unwrap();
        if !done.progress || done.settled {
            return;
        }
    }
    panic!("the task did not rest within one reactor burst");
}

/// A burst smaller than the read buffer is taken by one `recv`, which
/// returns less than it asked for. The task does not ask again in that
/// turn; it reported progress, so the reactor runs it again, and that
/// turn's `recv` sees EAGAIN before the task rests. One read with data
/// and one EAGAIN, where the task used to pay a second EAGAIN in the
/// turn of the data (Lot 12 phase 0: 74 % of `recvfrom` calls).
#[test]
fn a_burst_that_fits_the_read_buffer_costs_one_read_and_one_eagain() {
    let (connection, mut peer) = manual_pair();
    let mut task = manual_task(&connection);
    let mut scratch = ReactorScratch::new();
    turn_until_rest(&mut task, &mut scratch);
    peer.write_all(&[0xc0, 0, 0xc0, 0, 0xc0, 0]).unwrap();
    thread::sleep(Duration::from_millis(20));
    let before = connection.socket_reads();
    task.readable(false);
    turn_until_rest(&mut task, &mut scratch);
    let reads = connection.socket_reads() - before;
    let mut incoming = VecDeque::new();
    connection.drain_incoming(&mut incoming, 8);
    assert_eq!(incoming.len(), 3, "the burst was not read: {incoming:?}");
    assert_eq!(reads, 2, "one read with data, one EAGAIN");
}

// Reads per scenario (lot12-io). A turn calls `recv` only while the
// task owes a read: since its start, or since its reactor last reported
// the socket readable (`Driven::readable`), and until a read returns
// EAGAIN. The reactor calls `readable` before the turn an event runs;
// these tests call it where an event would have come.

fn rest_and_count(task: &mut Task, scratch: &mut ReactorScratch, connection: &Connection) -> usize {
    let before = connection.socket_reads();
    turn_until_rest(task, scratch);
    connection.socket_reads() - before
}

/// A turn run with no readiness (a coordinator wake, a deadline tick)
/// on a drained socket calls no `recv`.
#[test]
fn a_turn_without_readiness_on_a_drained_socket_reads_nothing() {
    let (connection, _peer) = manual_pair();
    let mut task = manual_task(&connection);
    let mut scratch = ReactorScratch::new();
    assert_eq!(
        rest_and_count(&mut task, &mut scratch, &connection),
        1,
        "the first turn drains"
    );
    for _ in 0..3 {
        assert_eq!(rest_and_count(&mut task, &mut scratch, &connection), 0);
    }
}

/// A request and its response: the request costs one read with data and
/// one EAGAIN; the turns that write the response read nothing.
#[test]
fn a_request_and_its_response_cost_two_reads_and_no_read_on_the_write() {
    let (connection, mut peer) = manual_pair();
    let mut task = manual_task(&connection);
    let mut scratch = ReactorScratch::new();
    rest_and_count(&mut task, &mut scratch, &connection);
    peer.write_all(&[0xc0, 0]).unwrap();
    thread::sleep(Duration::from_millis(20));
    task.readable(false);
    assert_eq!(
        rest_and_count(&mut task, &mut scratch, &connection),
        2,
        "one read with data, one EAGAIN"
    );
    let mut incoming = VecDeque::new();
    connection.drain_incoming(&mut incoming, 8);
    assert_eq!(incoming.len(), 1, "{incoming:?}");
    connection.try_send_outgoing(pingresp(1)).unwrap();
    assert_eq!(
        rest_and_count(&mut task, &mut scratch, &connection),
        0,
        "a write-only turn read the socket"
    );
    let mut answer = [0u8; 2];
    peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    peer.read_exact(&mut answer).unwrap();
    assert_eq!(answer, [0xd0, 0]);
}

/// The input lane fills while bytes remain unread. When the core takes
/// from the lane the task runs again with no new readiness, and still
/// reads the rest: a read stopped by credit is still owed. The core knows
/// that the input stopped, and that it went on.
#[test]
fn a_read_stopped_by_a_full_lane_is_resumed_without_a_new_edge() {
    let (connection, mut peer) = manual_pair();
    let mut task = manual_task(&connection);
    let mut scratch = ReactorScratch::new();
    rest_and_count(&mut task, &mut scratch, &connection);
    assert_eq!(connection.output_progress().input_changes, 0);
    let total = INPUT_SLOTS + 4;
    let burst: Vec<u8> = (0..total).flat_map(|_| [0xc0u8, 0]).collect();
    peer.write_all(&burst).unwrap();
    thread::sleep(Duration::from_millis(20));
    task.readable(false);
    turn_until_rest(&mut task, &mut scratch);
    assert_eq!(connection.output_progress().input_changes, 1);
    let mut incoming = VecDeque::new();
    let deadline = Instant::now() + Duration::from_secs(2);
    while incoming.len() < total && Instant::now() < deadline {
        connection.drain_incoming(&mut incoming, INPUT_SLOTS);
        // The consumer returned credit: the task runs again, no event.
        turn_until_rest(&mut task, &mut scratch);
    }
    assert_eq!(incoming.len(), total, "the rest of the burst was not read");
    let progress = connection.output_progress();
    assert_eq!(
        (progress.input_changes, progress.received),
        (2, 2 * total as u64)
    );
    assert_eq!(rest_and_count(&mut task, &mut scratch, &connection), 0);
}

/// A `TimedOut` read (reported once by a connection the kernel timed
/// out, before its end of file) does not count as EAGAIN: the read
/// stays owed and the end is seen on the next turn.
#[test]
fn read_owed_is_cleared_by_eagain_only() {
    for (kind, clears) in [
        (io::ErrorKind::WouldBlock, true),
        (io::ErrorKind::TimedOut, false),
    ] {
        assert!(retryable(&io::Error::from(kind)));
        assert_eq!(clears_read_debt(&io::Error::from(kind)), clears, "{kind:?}");
    }
}

/// Review SO4: the single-owner pass tells a transport step that only
/// wrote from one that published input by `read_bytes`. A step that
/// publishes an input without a `recv` (a held packet and the leftover
/// behind it, once the core returned credit) counts as input.
#[test]
fn an_input_published_without_a_read_counts_as_input() {
    reactor::count_reads_for_test();
    let (connection, mut peer) = manual_pair();
    let mut task = manual_task(&connection);
    let mut scratch = ReactorScratch::new();
    turn_until_rest(&mut task, &mut scratch);
    let total = INPUT_SLOTS + 4;
    let burst: Vec<u8> = (0..total).flat_map(|_| [0xc0u8, 0]).collect();
    peer.write_all(&burst).unwrap();
    thread::sleep(Duration::from_millis(20));
    task.readable(false);
    turn_until_rest(&mut task, &mut scratch);
    let mut incoming = VecDeque::new();
    connection.drain_incoming(&mut incoming, total);
    assert_eq!(incoming.len(), INPUT_SLOTS, "the lane is full");
    let (before, reads) = (reactor::read_bytes(), connection.socket_reads());
    // The core returned credit: the task runs again, no event.
    turn_until_rest(&mut task, &mut scratch);
    connection.drain_incoming(&mut incoming, total);
    assert_eq!(incoming.len(), total, "the rest was not published");
    assert!(
        connection.socket_reads() - reads <= 1,
        "the rest was read from the socket, not from the task"
    );
    assert!(
        reactor::read_bytes() > before,
        "inputs published without a recv were not counted"
    );
}

/// Through a reactor: what arrives after the task rested is read on the
/// event it raises, and a frame written in between costs no read.
#[test]
fn under_a_reactor_an_arrival_after_rest_is_read_and_a_write_costs_no_read() {
    let (connection, mut peer) = pair();
    thread::sleep(Duration::from_millis(30));
    let rest = connection.socket_reads();
    connection.try_send_outgoing(pingresp(1)).unwrap();
    let mut answer = [0u8; 2];
    peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    peer.read_exact(&mut answer).unwrap();
    thread::sleep(Duration::from_millis(30));
    assert_eq!(
        connection.socket_reads(),
        rest,
        "the write turn read the socket"
    );
    peer.write_all(&[0xc0, 0]).unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        if let Ok(packet) = connection.incoming.try_recv() {
            assert!(matches!(packet, Incoming::Packet { first: 0xc0, .. }));
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the PINGREQ after rest was not read"
        );
        thread::sleep(Duration::from_millis(1));
    }
}

/// The read that stops after a short `recv` loses no readiness: what
/// arrives next, a whole packet or the rest of a split one, is read on
/// the next edge.
#[test]
fn what_arrives_after_a_short_read_is_still_read() {
    let (mut connection, mut peer) = pair();
    let next = |connection: &Connection, what: &str| {
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            if let Ok(packet) = connection.incoming.try_recv() {
                break packet;
            }
            assert!(Instant::now() < deadline, "{what} never arrived");
            thread::sleep(Duration::from_millis(1));
        }
    };
    peer.write_all(&[0xc0, 0]).unwrap();
    assert!(matches!(
        next(&connection, "the first PINGREQ"),
        Incoming::Packet { first: 0xc0, .. }
    ));
    thread::sleep(Duration::from_millis(20));
    peer.write_all(&[0xc0, 0, 0x30]).unwrap();
    assert!(matches!(
        next(&connection, "the second PINGREQ"),
        Incoming::Packet { first: 0xc0, .. }
    ));
    thread::sleep(Duration::from_millis(20));
    peer.write_all(&[4, 0, 1, b't', 7]).unwrap();
    assert!(matches!(
        next(&connection, "the split PUBLISH"),
        Incoming::Packet { first: 0x30, ref body, .. } if body.as_slice() == [0, 1, b't', 7]
    ));
    assert!(!connection.is_finished());
    connection.close();
    finish(&mut connection);
}

/// Single-owner mode (review SO1): a final packet and the end of file
/// queued before one `epoll_wait` raise one edge. The short read that
/// takes the packet does not prove the socket drained: the end of file
/// is still read, and the connection ends, with no further edge.
#[test]
fn a_final_packet_and_its_end_of_file_behind_one_edge_end_the_single_owner_task() {
    let (connection, mut peer) = manual_pair();
    let mut task = manual_task(&connection);
    task.short_rests = true;
    let mut owner = reactor::InlineHarness::new(Box::new(task));
    for _ in 0..4 {
        owner.pass();
    }
    assert!(!owner.finished());
    peer.write_all(&[0xc0, 0]).unwrap();
    peer.shutdown(Shutdown::Write).unwrap();
    thread::sleep(Duration::from_millis(20));
    for _ in 0..16 {
        owner.pass();
    }
    let mut incoming = VecDeque::new();
    connection.drain_incoming(&mut incoming, 8);
    assert!(
        matches!(incoming.front(), Some(Incoming::Packet { first: 0xc0, .. })),
        "the final packet was not read: {incoming:?}"
    );
    assert!(
        matches!(incoming.get(1), Some(Incoming::InputEnded { code: "eof" })),
        "the end of file behind the final packet was never read: {incoming:?}"
    );
    assert!(!owner.finished(), "the task ended on the peer's end");
}

/// Threaded plain-TCP tasks share `Loop::wait_with` -> `Driven::readable(closed)`
/// with single-owner mode: a short read proves the socket held no more at
/// that instant and Linux edge-triggered epoll reports every later arrival,
/// so each packet arrival must cost one `recv` with data and zero proving
/// `EAGAIN` `recv`.
#[test]
fn threaded_plain_task_short_read_rests_without_proving_eagain() {
    let pool = Reactors::new(1).unwrap();
    let clock = system();
    let (server, mut peer) = socket_pair();
    let mut connection = spawn_plain_on(&pool, server, clock);
    let wait_rest = |connection: &Connection, what: &str| {
        let deadline = Instant::now() + Duration::from_secs(2);
        while !connection.core.link.rests() {
            assert!(Instant::now() < deadline, "{what}: task did not rest");
            thread::sleep(Duration::from_millis(1));
        }
    };
    let next_ping = |connection: &Connection, what: &str| {
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            if let Ok(packet) = connection.incoming.try_recv() {
                assert!(
                    matches!(packet, Incoming::Packet { first: 0xc0, .. }),
                    "{what}: unexpected {packet:?}"
                );
                return;
            }
            assert!(Instant::now() < deadline, "{what}: packet never arrived");
            thread::sleep(Duration::from_millis(1));
        }
    };
    wait_rest(&connection, "initial rest");
    let before = connection.socket_reads();
    peer.write_all(&[0xc0, 0]).unwrap();
    next_ping(&connection, "first PINGREQ");
    wait_rest(&connection, "after first PINGREQ");
    assert_eq!(
        connection.socket_reads() - before,
        1,
        "a short read on a threaded plain task must not make a proving EAGAIN recv"
    );
    peer.write_all(&[0xc0, 0]).unwrap();
    next_ping(&connection, "second PINGREQ");
    wait_rest(&connection, "after second PINGREQ");
    assert_eq!(
        connection.socket_reads() - before,
        2,
        "the second arrival after a short-read rest must cost one recv only"
    );
    connection.close();
    finish(&mut connection);
}

/// Threaded plain-TCP tasks with `short_rests` still drain EOF behind a
/// final packet on one edge — both when the FIN arrives after the task
/// rested and when the final packet and FIN were already queued before
/// `epoll_ctl(ADD)`.
#[test]
fn threaded_plain_task_final_packet_and_eof_behind_one_edge_ends_cleanly() {
    let pool = Reactors::new(1).unwrap();
    let clock = system();

    // Case 1: final packet + FIN after initial rest.
    {
        let (server, mut peer) = socket_pair();
        let connection = spawn_plain_on(&pool, server, Arc::clone(&clock));
        let deadline = Instant::now() + Duration::from_secs(2);
        while !connection.core.link.rests() {
            assert!(Instant::now() < deadline, "task never reached initial rest");
            thread::sleep(Duration::from_millis(1));
        }
        peer.write_all(&[0xc0, 0]).unwrap();
        peer.shutdown(Shutdown::Write).unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut incoming = VecDeque::new();
        while incoming.len() < 2 {
            assert!(
                Instant::now() < deadline,
                "EOF behind final packet was never read after rest"
            );
            connection.drain_incoming(&mut incoming, 8);
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            matches!(incoming.front(), Some(Incoming::Packet { first: 0xc0, .. })),
            "the final packet was not read: {incoming:?}"
        );
        assert!(
            matches!(incoming.get(1), Some(Incoming::InputEnded { code: "eof" })),
            "{incoming:?}"
        );
        assert!(!connection.is_finished());
        connection.close();
    }

    // Case 2: final packet + FIN already queued before registration.
    {
        let (server, mut peer) = socket_pair();
        peer.write_all(&[0xc0, 0]).unwrap();
        peer.shutdown(Shutdown::Write).unwrap();
        thread::sleep(Duration::from_millis(10));
        let connection = spawn_plain_on(&pool, server, clock);
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut incoming = VecDeque::new();
        while incoming.len() < 2 {
            assert!(
                Instant::now() < deadline,
                "pre-queued EOF behind final packet was never read"
            );
            connection.drain_incoming(&mut incoming, 8);
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            matches!(incoming.front(), Some(Incoming::Packet { first: 0xc0, .. })),
            "the pre-queued final packet was not read: {incoming:?}"
        );
        assert!(
            matches!(incoming.get(1), Some(Incoming::InputEnded { code: "eof" })),
            "{incoming:?}"
        );
        assert!(!connection.is_finished());
        connection.close();
    }
}

/// A plain-TCP turn that drains its short read or completes its output
/// leaves no remaining work and reports `settled: true`, skipping both
/// the burst-time clock read and the confirming empty turn. Once a
/// closed/error edge disables `short_rests`, a short read reports
/// `settled: false` so the follow-up turn observes EOF.
#[test]
fn settled_plain_turn_skips_confirming_turn_and_closed_edge_disables_short_rests() {
    let (connection, mut peer) = manual_pair();
    let mut task = manual_task(&connection);
    task.short_rests = true;
    let mut scratch = ReactorScratch::new();
    turn_until_rest(&mut task, &mut scratch);

    // 1. Short read of a single packet settles in one turn and one recv.
    peer.write_all(&[0xc0, 0]).unwrap();
    thread::sleep(Duration::from_millis(20));
    let before = connection.socket_reads();
    task.readable(false);
    let done = task.turn(&mut scratch).unwrap();
    assert!(done.progress && done.settled && done.deadline.is_none());
    assert_eq!(connection.socket_reads() - before, 1);

    // 2. Write-only turn settles in one turn and zero recvs.
    connection.try_send_outgoing(pingresp(1)).unwrap();
    let done = task.turn(&mut scratch).unwrap();
    assert!(done.progress && done.settled && done.deadline.is_none());
    assert_eq!(connection.socket_reads() - before, 1);
    let mut reply = [0u8; 2];
    peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    peer.read_exact(&mut reply).unwrap();
    assert_eq!(reply, [0xd0, 0]);

    // 3. Closed edge disables `short_rests`, so the short read does not settle
    //    and the follow-up turn reads EOF.
    peer.write_all(&[0xc0, 0]).unwrap();
    peer.shutdown(Shutdown::Write).unwrap();
    thread::sleep(Duration::from_millis(20));
    task.readable(true);
    let done = task.turn(&mut scratch).unwrap();
    assert!(done.progress && !done.settled);
    assert!(task.turn(&mut scratch).unwrap().progress);
    let mut incoming = VecDeque::new();
    connection.drain_incoming(&mut incoming, 8);
    assert!(
        matches!(incoming.back(), Some(Incoming::InputEnded { code: "eof" })),
        "{incoming:?}"
    );
}

/// A core that takes nothing slows the peer through its transport. The
/// lane holds its packets, one more is held by the task, the rest stay
/// in the socket, and all of them arrive in order once the core takes
/// values again (record 0046).
#[test]
fn input_saturation_is_backpressure_and_loses_no_packet() {
    let (mut connection, mut peer) = pair();
    let packets = INPUT_SLOTS + 6;
    for index in 0..packets {
        peer.write_all(&[0x30, 4, 0, 1, b't', u8::try_from(index).unwrap()])
            .unwrap();
    }
    // Longer than any wait the task once bounded before closing.
    thread::sleep(Duration::from_millis(400));
    assert!(!connection.is_finished(), "a slow core closed its peer");
    assert_eq!(connection.terminal_reason(), None);
    for index in 0..packets {
        let deadline = Instant::now() + Duration::from_millis(600);
        let packet = loop {
            match connection.incoming.try_recv() {
                Ok(packet) => break packet,
                Err(_) => assert!(Instant::now() < deadline, "packet {index} never arrived"),
            }
            thread::sleep(Duration::from_millis(1));
        };
        assert!(
            matches!(packet, Incoming::Packet { first: 0x30, ref body, .. } if body.last() == Some(&u8::try_from(index).unwrap())),
            "packet {index} out of order: {packet:?}"
        );
    }
    connection.close();
    finish(&mut connection);
}

#[test]
fn cancellation_reports_every_accepted_output_frame() {
    let (mut connection, _peer) = pair();
    for _ in 0..OUTPUT_SLOTS {
        connection
            .outgoing
            .send(Write {
                correlation: None,
                bytes: FrameBytes::from(vec![0; 65_536]),
                payload: None,
                expiry: None,
                report: WriteReport::Complete,
                live: None,
            })
            .unwrap();
    }
    connection.close();
    finish(&mut connection);
    assert_eq!(connection.written.try_iter().count(), OUTPUT_SLOTS);
}

/// The bytes a socket holds, one pull at a time; empty: nothing to read.
struct Held(std::collections::VecDeque<u8>);

impl Source for Held {
    fn ahead(&mut self, _observed: &mut Option<FrameObservation>) -> Result<&[u8], &'static str> {
        Ok(self.0.make_contiguous())
    }

    fn pass(&mut self, count: usize) {
        self.0.drain(..count);
    }

    fn pull(&mut self, into: &mut [u8], _partial: bool) -> Result<usize, &'static str> {
        let count = into.len().min(self.0.len());
        for (slot, byte) in into.iter_mut().zip(self.0.drain(..count)) {
            *slot = byte;
        }
        Ok(count)
    }
}

/// The packet in progress in `parser` has waited `longer`.
fn waited(parser: &mut Parser, longer: Duration) {
    let partial = parser.partial.as_mut().unwrap();
    partial.wait.as_mut().unwrap().since -= longer;
}

/// A partial packet whose rest arrived in time but is read after the
/// timeout, because the reading thread stalled, completes: the timeout
/// is judged only once every byte available has been read. With
/// nothing more to read, the same packet times out.
#[test]
fn a_partial_packet_read_late_completes_and_times_out_only_when_starved() {
    let clock = system();
    let publish = [
        0x32, 0x0c, 0, 1, b't', 0, 7, 0, b'p', b'a', b'y', b'l', b'o', b'a',
    ];
    for split in [1, 2, 5, 13] {
        let mut parser = Parser::default();
        let mut source = Held(publish[..split].iter().copied().collect());
        assert!(matches!(
            parser.packet(&mut source, &clock, &mut None),
            Ok(None)
        ));
        waited(&mut parser, PARTIAL_PACKET_TIMEOUT + Duration::from_secs(1));
        source.0.extend(&publish[split..]);
        match parser.packet(&mut source, &clock, &mut None) {
            Ok(Some(Incoming::Packet { first, body, .. })) => {
                assert_eq!(first, 0x32);
                assert_eq!(&body[..], &publish[2..], "split {split}");
            }
            other => panic!("split {split}: the packet read late was refused: {other:?}"),
        }
        let mut parser = Parser::default();
        let mut source = Held(publish[..split].iter().copied().collect());
        assert!(matches!(
            parser.packet(&mut source, &clock, &mut None),
            Ok(None)
        ));
        waited(&mut parser, PARTIAL_PACKET_TIMEOUT);
        assert_eq!(
            parser.packet(&mut source, &clock, &mut None).err(),
            Some("partial_packet_timeout"),
            "split {split}"
        );
    }
}

/// Each byte of a packet starts its time again: a byte just before every
/// limit keeps the packet open for as long as it takes, and the first
/// silence that lasts the whole time ends it.
#[test]
fn each_byte_of_a_packet_starts_its_time_again() {
    const NEARLY: Duration = Duration::from_millis(100);
    let clock = system();
    let next = |parser: &mut Parser, bytes: &[u8]| {
        parser.packet(
            &mut Held(bytes.iter().copied().collect()),
            &clock,
            &mut None,
        )
    };
    let mut parser = Parser::default();
    assert!(matches!(next(&mut parser, &[0x30, 9, 0]), Ok(None)));
    for byte in 1..=6 {
        waited(&mut parser, PARTIAL_PACKET_TIMEOUT - NEARLY);
        assert!(matches!(next(&mut parser, &[byte]), Ok(None)), "{byte}");
        let left = parser.deadline().unwrap() - Instant::now();
        assert!(left > PARTIAL_PACKET_TIMEOUT - NEARLY, "{byte}: {left:?}");
    }
    waited(&mut parser, PARTIAL_PACKET_TIMEOUT - NEARLY);
    assert!(matches!(next(&mut parser, &[]), Ok(None)));
    waited(&mut parser, NEARLY);
    assert_eq!(
        next(&mut parser, &[]).err(),
        Some("partial_packet_timeout"),
        "a silent packet"
    );
}

/// `mqttiumd_partial_packet_timeout`: a started packet whose bytes stop
/// coming ends its connection at the configured time (1 s), not at the
/// default (60 s); a raised time (70 s) is the partial packet's deadline.
#[test]
fn a_configured_partial_packet_timeout_is_the_packet_budget() {
    let (server, mut peer) = socket_pair();
    let mut connection = spawn_plain_on_pool(
        Reactors::shared().unwrap(),
        server,
        system(),
        Wake::new(),
        None,
        false,
        false,
        TransportLimits {
            partial_packet: Duration::from_secs(1),
            ..TransportLimits::DEFAULT
        },
        Plain,
    )
    .unwrap();
    let start = Instant::now();
    peer.write_all(&[0x34, 127]).unwrap();
    match connection
        .incoming
        .recv_timeout(Duration::from_secs(4))
        .unwrap()
    {
        Incoming::InputEnded { code } => assert_eq!(code, "partial_packet_timeout"),
        packet => panic!("incomplete packet was accepted: {packet:?}"),
    }
    let took = start.elapsed();
    assert!(
        took >= Duration::from_secs(1) && took < Duration::from_secs(3),
        "ended after {took:?}"
    );
    connection.close();
    finish(&mut connection);
    // Raised: the deadline the reactor waits for is 70 s after the
    // packet first starved, and it has not timed out at 60 s.
    let clock = system();
    let mut parser = Parser::with_partial_timeout(Duration::from_secs(70));
    let mut source = Held([0x34, 127].into_iter().collect());
    let first = Instant::now();
    assert!(matches!(
        parser.packet(&mut source, &clock, &mut None),
        Ok(None)
    ));
    let deadline = parser.deadline().expect("a starved packet has a deadline");
    assert!(
        deadline >= first + Duration::from_secs(70)
            && deadline < Instant::now() + Duration::from_secs(70),
        "deadline {:?} after the first starvation",
        deadline - first
    );
    waited(&mut parser, PARTIAL_PACKET_TIMEOUT);
    assert!(matches!(
        parser.packet(&mut source, &clock, &mut None),
        Ok(None)
    ));
}

/// A body that arrives in pieces is read whole, whether its bytes come
/// through the scratch buffer or straight into the packet.
#[test]
fn a_body_in_pieces_is_assembled_exactly() {
    for length in [60usize, 3 * 65_536 + 17] {
        let (mut connection, mut peer) = pair();
        let body: Vec<u8> = (0..length).map(|i| (i % 251) as u8).collect();
        let mut header = vec![0x30];
        let mut rest = length;
        loop {
            let byte = (rest % 128) as u8;
            rest /= 128;
            header.push(if rest > 0 { byte | 0x80 } else { byte });
            if rest == 0 {
                break;
            }
        }
        header.extend_from_slice(&body[..7]);
        peer.write_all(&header).unwrap();
        for piece in body[7..].chunks(length / 3 + 1) {
            thread::sleep(Duration::from_millis(30));
            peer.write_all(piece).unwrap();
        }
        match connection
            .incoming
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
        {
            Incoming::Packet {
                first, body: got, ..
            } => {
                assert_eq!(first, 0x30);
                assert!(got == body[..], "body of {length} bytes differs");
            }
            other => panic!("no packet: {other:?}"),
        }
        connection.close();
        finish(&mut connection);
    }
}

/// A packet that arrives one byte at a time does not move at each of
/// them: its room grows when it is full, to twice what has arrived.
#[test]
fn the_room_of_a_packet_grows_only_when_it_is_full() {
    const TOTAL: usize = 100_000;
    let mut body = FrameBytes::empty();
    let mut growths = 0;
    for arrived in 1..=TOTAL {
        let before = body.room();
        grow_body(&mut body, arrived, TOTAL).unwrap();
        growths += usize::from(body.room() != before);
        body.extend_from_slice(&[7]);
        assert!((arrived..=(2 * arrived).max(64)).contains(&body.room()));
    }
    // 64 bytes, 128, and so on to 65,536, then its own length.
    assert_eq!((growths, body.room()), (12, TOTAL));
}

/// The bytes of a PUBLISH whose body has `total` bytes, each its
/// position, and the lengths of the pieces it is sent in: a header and
/// ten bytes, one byte, a few, more than the scratch buffer, the rest.
pub(super) fn in_pieces(total: usize) -> (Vec<u8>, Vec<usize>) {
    let mut bytes = vec![0x30];
    let mut rest = total;
    while rest > 0 {
        let low = (rest % 128) as u8;
        rest /= 128;
        bytes.push(if rest > 0 { low | 0x80 } else { low });
    }
    let mut pieces = vec![bytes.len() + 10, 1, 700, 40_000, 1, 100_000];
    bytes.extend((0..total).map(|at| (at % 251) as u8));
    pieces.push(bytes.len() - pieces.iter().sum::<usize>());
    (bytes, pieces)
}

/// Whether `sent` bytes of the body of the packet in progress in `parser`
/// have been read.
pub(super) fn arrived(parser: &Parser, sent: usize) -> bool {
    (parser.partial.as_ref()).is_some_and(|partial| partial.offset == sent)
}

/// The memory of the packet in progress in `parser` is counted for the
/// transport of `core`: within what is its own, then all its length.
pub(super) fn counted_whole(core: &ConnCore, parser: &Parser) {
    let Some(partial) = &parser.partial else {
        return;
    };
    let held = room::Holder::held(core);
    let memory = partial.body.room().max(INLINE_FRAME_CAP);
    assert!(
        memory <= held.room.max(room::OWN),
        "{memory} bytes of memory, {held:?}"
    );
}

/// The only packet of `connection` has the body `expected`, in as much
/// room.
pub(super) fn whole(connection: &Connection, expected: &[u8]) {
    match connection.incoming.recv_timeout(Duration::ZERO).unwrap() {
        Incoming::Packet {
            body: FrameBytes::Heap(body),
            ..
        } => {
            assert!(body == expected, "the body differs");
            assert_eq!(body.capacity(), expected.len());
        }
        other => panic!("no long packet: {other:?}"),
    }
}

/// A long packet takes memory that is counted, whatever the pieces that it
/// comes in: no more than what is its own before it has room, then its
/// length. Whole, it has the room of its bytes and no more.
#[test]
fn the_memory_of_a_long_packet_is_counted() {
    const TOTAL: usize = 1 << 20;
    let (connection, mut peer) = manual_pair();
    connection.open_input(0);
    let mut task = manual_task(&connection);
    let mut scratch = ReactorScratch::new();
    let (bytes, pieces) = in_pieces(TOTAL);
    let header = bytes.len() - TOTAL;
    let mut sent = 0;
    for piece in pieces {
        let part = &bytes[sent..sent + piece];
        sent += piece;
        thread::scope(|scope| {
            scope.spawn(|| peer.write_all(part).unwrap());
            let end = Instant::now() + Duration::from_secs(20);
            while !arrived(&task.parser, sent - header) && connection.queued_incoming() == 0 {
                assert!(Instant::now() < end, "{sent} bytes sent, not read");
                task.readable(false);
                task.turn(&mut scratch).unwrap();
                counted_whole(&task.core, &task.parser);
            }
        });
    }
    whole(&connection, &bytes[header..]);
    assert_eq!(room::Holder::held(&*task.core).whole, bytes.len());
}

/// How a deadline witness drives its transport: on the one reactor
/// thread of a pool of its own, or on the test thread as the single
/// owner does (`--io-threads 0`). Either way the pool counts the waits
/// of its loop that their bound ended: its timed wake-ups.
pub(super) enum Driver {
    Threads(Reactors),
    Owner(reactor::InlinePool),
}

impl Driver {
    pub(super) fn both() -> [Self; 2] {
        [
            Self::Threads(Reactors::new(1).unwrap()),
            Self::Owner(Reactors::inline_for_test()),
        ]
    }

    pub(super) fn pool(&self) -> &Reactors {
        match self {
            Self::Threads(pool) => pool,
            Self::Owner(owner) => &owner.0,
        }
    }

    pub(super) fn name(&self) -> &'static str {
        match self {
            Self::Threads(_) => "reactor thread",
            Self::Owner(_) => "single owner",
        }
    }

    fn timed_wakes(&self) -> usize {
        self.pool().timed_wakes_for_test()
    }

    /// Runs the transports until `done`, for at most `patience`: the
    /// owner makes its passes, each bound by what is left of it.
    pub(super) fn until(&self, patience: Duration, mut done: impl FnMut() -> bool) -> bool {
        let end = Instant::now() + patience;
        loop {
            if done() {
                return true;
            }
            let left = end.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return false;
            }
            match self {
                Self::Threads(_) => thread::sleep(left.min(Duration::from_millis(1))),
                Self::Owner(owner) => owner.pass(left),
            }
        }
    }

    /// A plain transport of this driver's pool on `server`.
    fn spawn(&self, server: TcpStream) -> Connection {
        self.spawn_parsing(server, Parser::default())
    }

    fn spawn_parsing(&self, server: TcpStream, parser: Parser) -> Connection {
        let (core, connection) = open_on(self.pool(), server, Wake::new(), None, false).unwrap();
        let task = Task {
            core: Arc::clone(&core),
            framing: Plain,
            clock: system(),
            leftover: None,
            parser,
            stalled: None,
            active: None,
            read_owed: true,
            short_rests: true,
            may_hold_wakes: true,
            watermark: Watermark::default(),
            paused: None,
        };
        self.pool().register(&core.link, Box::new(task));
        connection
    }
}

/// A partial packet whose peer goes silent ends the connection at its
/// time, two seconds here, and its loop wakes no oftener than it needs to see a
/// stop of the broker (`gaps::sleep_until`), in both I/O modes.
#[test]
fn a_silent_partial_packet_is_closed_at_its_deadline_and_seldom_woken_for_before() {
    const TIMEOUT: Duration = Duration::from_secs(2);
    for driver in Driver::both() {
        let (server, mut peer) = socket_pair();
        peer.write_all(&[0x34, 127]).unwrap();
        let before = driver.timed_wakes();
        let started = Instant::now();
        let connection = driver.spawn_parsing(server, Parser::with_partial_timeout(TIMEOUT));
        assert!(
            driver.until(TIMEOUT + Duration::from_secs(2), || {
                connection.queued_incoming() != 0
            }),
            "{}: the partial packet was never closed",
            driver.name()
        );
        let took = started.elapsed();
        let mut incoming = VecDeque::new();
        connection.drain_incoming(&mut incoming, 8);
        assert!(
            matches!(
                incoming.front(),
                Some(Incoming::InputEnded {
                    code: "partial_packet_timeout"
                })
            ),
            "{}: {incoming:?}",
            driver.name()
        );
        assert!(
            took >= TIMEOUT && took < TIMEOUT + Duration::from_secs(1),
            "{}: closed after {took:?}",
            driver.name()
        );
        let timed = driver.timed_wakes() - before;
        assert!(
            timed <= crate::gaps::sleeps(TIMEOUT) + 1,
            "{}: {timed} timed wake-ups for one deadline",
            driver.name()
        );
    }
}

/// A write the peer does not read fails at the end of its budget, and
/// the loop is seldom woken for it before, in both I/O modes.
#[test]
fn a_stalled_write_fails_at_its_deadline_and_is_seldom_woken_for_before() {
    for driver in Driver::both() {
        let (server, peer) = socket_pair();
        socket2::SockRef::from(&peer)
            .set_recv_buffer_size(4096)
            .unwrap();
        let before = driver.timed_wakes();
        let started = Instant::now();
        let connection = driver.spawn(server);
        for _ in 0..OUTPUT_SLOTS {
            connection
                .try_send_outgoing(Write {
                    correlation: None,
                    bytes: FrameBytes::from(vec![0; 65_536]),
                    payload: None,
                    expiry: None,
                    report: WriteReport::Complete,
                    live: None,
                })
                .unwrap();
        }
        let mut written = Vec::new();
        assert!(
            driver.until(Duration::from_secs(3), || {
                connection.drain_written(&mut written, WRITTEN_SLOTS);
                connection.is_finished()
            }),
            "{}: the stalled write never failed",
            driver.name()
        );
        let took = started.elapsed();
        assert_eq!(
            connection.terminal_reason(),
            Some("write_timeout"),
            "{}",
            driver.name()
        );
        assert!(
            took >= TEST_WRITE_TIMEOUT && took < Duration::from_secs(1),
            "{}: failed after {took:?}",
            driver.name()
        );
        let timed = driver.timed_wakes() - before;
        assert!(
            timed <= crate::gaps::sleeps(TEST_WRITE_TIMEOUT) + 1,
            "{}: {timed} timed wake-ups for one write deadline",
            driver.name()
        );
        drop(peer);
    }
}

/// A receipt the core leaves no room for ends the transport after its
/// wait, and the loop is seldom woken for it before, in both I/O modes.
#[test]
fn a_full_report_lane_ends_the_transport_at_its_deadline_and_is_seldom_woken_for_before() {
    for driver in Driver::both() {
        let (server, _peer) = socket_pair();
        let connection = driver.spawn(server);
        fill_written_lane(&connection);
        let before = driver.timed_wakes();
        let started = Instant::now();
        connection.try_send_outgoing(pingresp(1)).unwrap();
        assert!(
            driver.until(2 * RESULT_WAIT, || connection.is_finished()),
            "{}: the refused receipt never ended the transport",
            driver.name()
        );
        let took = started.elapsed();
        assert_eq!(
            connection.terminal_reason(),
            Some("write_result_queue_full"),
            "{}",
            driver.name()
        );
        assert!(
            took >= RESULT_WAIT && took < RESULT_WAIT + Duration::from_millis(500),
            "{}: ended after {took:?}",
            driver.name()
        );
        let timed = driver.timed_wakes() - before;
        assert!(
            timed <= crate::gaps::sleeps(RESULT_WAIT) + 1,
            "{}: {timed} timed wake-ups for one receipt deadline",
            driver.name()
        );
    }
}

fn spawn_plain_ready_on(
    pool: &Reactors,
    stream: TcpStream,
    clock: Arc<BrokerClock>,
    wake: Wake,
    ready: (Arc<ReadyQueue>, u64),
) -> Connection {
    spawn_with_ready_on(pool, stream, clock, wake, ready, true)
        .unwrap()
        .opened()
}

fn wait_task_rests(connection: &Connection, what: &str) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !connection.core.link.rests() {
        assert!(Instant::now() < deadline, "{what}: task did not rest");
        thread::sleep(Duration::from_millis(1));
    }
}

fn wait_gate_deferred(gate: &reactor::StepGate, expected: usize, what: &str) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while gate.deferred_count() < expected {
        assert!(
            Instant::now() < deadline,
            "{what}: deferred={} < {expected}",
            gate.deferred_count()
        );
        thread::sleep(Duration::from_millis(1));
    }
}

/// End-of-pass coalescing witness: two connections becoming active in one
/// reactor `run_ready` pass must publish both IDs into `ReadyQueue` and
/// coalesce into a single coordinator `Wake` signal.
#[test]
fn core_wake_end_of_pass_coalesces_two_connections_into_one_wake() {
    let pool = Reactors::new(1).unwrap();
    let clock = system();
    let ready = ReadyQueue::new();
    let wake = Wake::new();
    let gate = Arc::new(reactor::StepGate::default());
    reactor::gate_new_links_for_test(Arc::clone(&gate));
    let (s1, mut peer1) = socket_pair();
    let (s2, mut peer2) = socket_pair();
    let mut conn1 = spawn_plain_ready_on(
        &pool,
        s1,
        Arc::clone(&clock),
        wake.clone(),
        (Arc::clone(&ready), 1),
    );
    let mut conn2 = spawn_plain_ready_on(&pool, s2, clock, wake.clone(), (Arc::clone(&ready), 2));
    reactor::ungate_new_links_for_test(&gate);

    wait_task_rests(&conn1, "conn1 initial");
    wait_task_rests(&conn2, "conn2 initial");
    assert_eq!(pool.blocked_bound_for_test(0), None);

    let mut drained = Vec::new();
    ready.drain_into(&mut drained);
    let _ = conn1.take_activity();
    let _ = conn2.take_activity();
    let _ = wake.take();
    let _ = wake.take_sets_for_test();

    gate.close();
    peer1.write_all(&[0xc0, 0]).unwrap();
    wait_gate_deferred(&gate, 1, "peer1 deferred");
    peer2.write_all(&[0xc0, 0]).unwrap();
    wait_gate_deferred(&gate, 2, "peer2 deferred");
    assert_eq!(pool.blocked_bound_for_test(0), None);

    // Open under `pool.hold()` so both links enter `Shared::queue` before
    // the reactor wakes, guaranteeing both run in one `run_ready` pass.
    {
        let _hold = pool.hold();
        gate.open();
    }

    assert!(
        wake.wait(Duration::from_secs(5)),
        "end-of-pass wake never reached coordinator"
    );
    wait_task_rests(&conn1, "conn1 after pass");
    wait_task_rests(&conn2, "conn2 after pass");

    let mut ids = Vec::new();
    ready.drain_into(&mut ids);
    ids.sort_unstable();
    assert_eq!(
        ids,
        [1, 2],
        "both connections from the pass must appear in ReadyQueue"
    );
    let sets = wake.take_sets_for_test();
    assert_eq!(
        sets.len(),
        1,
        "two connections in one run_ready pass must coalesce into one wake: {sets:?}"
    );

    conn1.close();
    conn2.close();
    finish(&mut conn1);
    finish(&mut conn2);
}

/// The report of a message that only gives room back lists its connection,
/// and wakes the core only if room is wanted when the connection is listed,
/// or once half of its lane is full. Whatever comes after one that woke
/// nobody wakes the core as always.
#[test]
fn a_report_of_room_wakes_the_core_only_if_room_is_wanted() {
    let pool = Reactors::new(1).unwrap();
    let ready = ReadyQueue::new();
    let wake = Wake::new();
    let (stream, _peer) = socket_pair();
    let mut connection = spawn_plain_ready_on(
        &pool,
        stream,
        system(),
        wake.clone(),
        (Arc::clone(&ready), 1),
    );
    wait_task_rests(&connection, "initial");
    let core = Arc::clone(&connection.core);
    let write = |reports: usize| {
        let mut fresh: Vec<Report> = (0..reports)
            .map(|_| {
                Report::Room(Written::Complete {
                    correlation: None,
                    bytes: 1,
                })
            })
            .collect();
        core.flush_reports(&mut fresh, &mut None).unwrap();
    };
    // What a pass of the core does: the connections listed.
    let visit = |connection: &Connection| {
        let mut ids = Vec::new();
        ready.drain_into(&mut ids);
        connection.take_activity();
        connection.drain_written(&mut Vec::new(), WRITTEN_SLOTS);
        wake.take_pending();
        ids
    };
    visit(&connection);

    assert!(!ready.want_room(false));
    write(1);
    assert!(!wake.is_pending(), "nothing waits for the room");
    assert!(ready.want_room(true), "the core finds it before it sleeps");
    assert_eq!(visit(&connection), [1]);

    write(1);
    assert!(wake.is_pending(), "something waits for the room");
    assert_eq!(visit(&connection), [1]);

    ready.want_room(false);
    write(1);
    core.mark_active();
    assert!(wake.is_pending(), "a packet comes after the report");
    assert_eq!(visit(&connection), [1]);

    // Held back with others of its pass, it reads what is wanted when the
    // connection is listed.
    let hold = hold_core_wakes();
    write(1);
    ready.want_room(true);
    assert!(!wake.is_pending());
    drop(hold);
    assert!(
        wake.is_pending(),
        "room was wanted before the end of the pass"
    );
    assert_eq!(visit(&connection), [1]);
    ready.want_room(false);
    let hold = hold_core_wakes();
    write(1);
    drop(hold);
    assert!(!wake.is_pending());
    let hold = hold_core_wakes();
    write(1);
    core.mark_active();
    write(1);
    drop(hold);
    assert!(wake.is_pending(), "a packet came with the reports");
    assert_eq!(visit(&connection), [1]);

    write(WRITTEN_SLOTS / 2 - 1);
    assert!(!wake.is_pending());
    write(2);
    assert!(wake.is_pending(), "half of the lane is full");
    assert_eq!(visit(&connection), [1]);

    connection.close();
    finish(&mut connection);
}

/// The single-owner pass holds the coordinator's publications as a
/// reactor thread's pass does: two connections that become active in
/// one pass take the ready list's lock once and signal the coordinator
/// once.
#[test]
fn core_wake_single_owner_pass_coalesces_two_connections_into_one_lock_and_wake() {
    let owner = Reactors::inline_for_test();
    let clock = system();
    let ready = ReadyQueue::new();
    let wake = Wake::new();
    let (s1, mut peer1) = socket_pair();
    let (s2, mut peer2) = socket_pair();
    let conn1 = spawn_plain_ready_on(
        &owner.0,
        s1,
        Arc::clone(&clock),
        wake.clone(),
        (Arc::clone(&ready), 1),
    );
    let conn2 = spawn_plain_ready_on(&owner.0, s2, clock, wake.clone(), (Arc::clone(&ready), 2));
    let deadline = Instant::now() + Duration::from_secs(5);
    while !(conn1.core.link.rests() && conn2.core.link.rests()) {
        assert!(Instant::now() < deadline, "the tasks did not rest");
        owner.pass(Duration::from_millis(10));
    }
    let mut drained = Vec::new();
    ready.drain_into(&mut drained);
    let _ = conn1.take_activity();
    let _ = conn2.take_activity();
    let _ = wake.take();
    let _ = wake.take_sets_for_test();
    let _ = ready.take_publications_for_test();

    // Both packets are in their sockets before the pass polls: one pass
    // runs both tasks.
    peer1.write_all(&[0xc0, 0]).unwrap();
    peer2.write_all(&[0xc0, 0]).unwrap();
    owner.pass(Duration::from_secs(5));

    let mut ids = Vec::new();
    ready.drain_into(&mut ids);
    ids.sort_unstable();
    assert_eq!(ids, [1, 2], "both connections of the pass are listed ready");
    assert_eq!(
        ready.take_publications_for_test(),
        1,
        "two connections active in one single-owner pass take the ready list's lock once"
    );
    let sets = wake.take_sets_for_test();
    assert_eq!(
        sets.len(),
        1,
        "two connections active in one single-owner pass signal one wake: {sets:?}"
    );
    conn1.close();
    conn2.close();
}

/// The single owner's own signal is not held by its pass: the owner
/// raises it at once (`Wake::signals_its_owner`), so the second task of
/// a held pass already finds the first one's signal, while both IDs are
/// still published once at the end of the pass. The owner's signal sets
/// no external pending flag, and a signal from another thread still
/// interrupts the owner's poll.
#[test]
fn core_wake_single_owner_pass_raises_the_owners_own_signal_at_once() {
    struct Publisher {
        core: Arc<ConnCore>,
        id: u64,
        seen: Arc<Mutex<Vec<(u64, bool)>>>,
    }

    impl reactor::Driven for Publisher {
        fn descriptor(&self) -> RawFd {
            self.core.stream.as_raw_fd()
        }
        fn may_hold_core_wakes(&self) -> bool {
            true
        }
        fn turn(&mut self, _scratch: &mut ReactorScratch) -> Result<Turn, &'static str> {
            let mut seen = self.seen.lock().unwrap();
            if !seen.iter().any(|(id, _)| *id == self.id) {
                seen.push((self.id, crate::wake::take_owner_signal()));
                drop(seen);
                self.core.mark_active();
            }
            Ok(Turn {
                progress: true,
                deadline: None,
                settled: true,
            })
        }
        fn finish(self: Box<Self>, code: &'static str) {
            self.core.stop(code);
            self.core.finish_task(None, code, std::iter::empty());
        }
    }

    let owner = Reactors::inline_for_test();
    let ready = ReadyQueue::new();
    let wake = Wake::new();
    owner.tie_wake_for_test(&wake);
    assert!(wake.signals_its_owner(), "sanity: the owner's own signal");
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (server1, _peer1) = socket_pair();
    let (server2, _peer2) = socket_pair();
    let mut cores = Vec::new();
    let mut connections = Vec::new();
    for (server, id) in [(server1, 61), (server2, 62)] {
        let (core, connection) = open_on(
            &owner.0,
            server,
            wake.clone(),
            Some((Arc::clone(&ready), id)),
            false,
        )
        .unwrap();
        owner.0.register(
            &core.link,
            Box::new(Publisher {
                core: Arc::clone(&core),
                id,
                seen: Arc::clone(&seen),
            }),
        );
        cores.push(core);
        connections.push(connection);
    }
    let _ = crate::wake::take_owner_signal();
    // One pass takes both registrations and runs both tasks.
    owner.pass(Duration::from_millis(10));

    let seen = seen.lock().unwrap().clone();
    assert_eq!(seen.len(), 2, "both tasks ran in the pass: {seen:?}");
    assert!(
        seen[1].1,
        "the second task of the pass found no owner signal from the first: it was held ({seen:?})"
    );
    let mut ids = Vec::new();
    ready.drain_into(&mut ids);
    ids.sort_unstable();
    assert_eq!(
        ids,
        [61, 62],
        "both connections of the pass are listed ready"
    );
    assert_eq!(
        ready.take_publications_for_test(),
        1,
        "the pass publishes both IDs under one lock"
    );
    assert!(
        crate::wake::take_owner_signal(),
        "the second task's signal is left for the owner's next pass"
    );
    assert!(
        !crate::wake::take_owner_signal(),
        "the owner's signal is consumed once"
    );
    assert!(
        !wake.is_pending(),
        "the owner's own signal set the external pending flag"
    );

    // Another thread's signal still interrupts the owner's poll.
    let signal = wake.clone();
    let signaller = thread::spawn(move || {
        thread::sleep(Duration::from_millis(50));
        signal.wake();
    });
    let started = Instant::now();
    owner.pass(Duration::from_secs(10));
    signaller.join().unwrap();
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "another thread's signal did not interrupt the owner's poll"
    );
    assert!(wake.is_pending(), "another thread's signal is pending");
    for connection in &connections {
        connection.close();
    }
    drop(cores);
}

/// `BURST_TIME` yield witness: a task that publishes to `ReadyQueue` and
/// then yields on `BURST_TIME` while staying continuously ready must flush
/// the coordinator publication and wake at the yield boundary rather than
/// stranding it while `self.ready` stays non-empty.
#[test]
fn core_wake_burst_time_yield_flushes_while_tasks_stay_ready() {
    struct YieldPublisher {
        core: Arc<ConnCore>,
        published: bool,
        stop: Arc<AtomicBool>,
    }

    impl reactor::Driven for YieldPublisher {
        fn descriptor(&self) -> RawFd {
            self.core.stream.as_raw_fd()
        }
        fn may_hold_core_wakes(&self) -> bool {
            true
        }
        fn turn(&mut self, _scratch: &mut ReactorScratch) -> Result<Turn, &'static str> {
            if self.stop.load(Ordering::SeqCst) {
                return Err("stopped");
            }
            if !self.published {
                self.published = true;
                self.core.mark_active();
                thread::sleep(reactor::BURST_TIME + Duration::from_millis(1));
            } else {
                thread::sleep(Duration::from_millis(1));
            }
            Ok(Turn {
                progress: true,
                deadline: None,
                settled: false,
            })
        }
        fn finish(self: Box<Self>, code: &'static str) {
            self.core.stop(code);
            self.core.finish_task(None, code, std::iter::empty());
        }
    }

    let pool = Reactors::new(1).unwrap();
    let ready = ReadyQueue::new();
    let wake = Wake::new();
    let stop = Arc::new(AtomicBool::new(false));
    let gate = Arc::new(reactor::StepGate::default());
    reactor::gate_new_links_for_test(Arc::clone(&gate));
    let (server1, _peer1) = socket_pair();
    let (server2, _peer2) = socket_pair();
    let (core1, mut connection1) = open_on(
        &pool,
        server1,
        wake.clone(),
        Some((Arc::clone(&ready), 42)),
        false,
    )
    .unwrap();
    let (core2, mut connection2) = open_on(
        &pool,
        server2,
        wake.clone(),
        Some((Arc::clone(&ready), 43)),
        false,
    )
    .unwrap();
    // Close gate before registration so both tasks enter `run_ready` together
    // (`self.ready.len() == 2 > 1`), ensuring the per-pass hold is active
    // when task 1 yields on `BURST_TIME`.
    gate.close();
    pool.register(
        &core1.link,
        Box::new(YieldPublisher {
            core: Arc::clone(&core1),
            published: false,
            stop: Arc::clone(&stop),
        }),
    );
    pool.register(
        &core2.link,
        Box::new(YieldPublisher {
            core: Arc::clone(&core2),
            published: true,
            stop: Arc::clone(&stop),
        }),
    );
    reactor::ungate_new_links_for_test(&gate);
    wait_gate_deferred(&gate, 2, "yield publishers deferred");
    assert_eq!(pool.blocked_bound_for_test(0), None);
    {
        let _hold = pool.hold();
        gate.open();
    }

    assert!(
        wake.wait(Duration::from_secs(5)),
        "BURST_TIME yield did not flush coordinator wake while task stayed ready"
    );
    let mut ids = Vec::new();
    ready.drain_into(&mut ids);
    assert!(
        ids.contains(&42),
        "published id 42 missing from ReadyQueue after BURST_TIME yield: {ids:?}"
    );
    stop.store(true, Ordering::SeqCst);
    finish(&mut connection1);
    finish(&mut connection2);
}

/// Before-`wait_with` witness: once a multi-task pass publishes under the
/// per-pass hold and rests, the reactor must flush both `ReadyQueue` and
/// `Wake` before entering unbounded `epoll_wait` (`wait_with`).
#[test]
fn core_wake_flushes_before_wait_with_enters_unbounded_sleep() {
    let pool = Reactors::new(1).unwrap();
    let clock = system();
    let ready = ReadyQueue::new();
    let wake = Wake::new();
    let gate = Arc::new(reactor::StepGate::default());
    reactor::gate_new_links_for_test(Arc::clone(&gate));
    let (s1, mut peer1) = socket_pair();
    let (s2, mut peer2) = socket_pair();
    let mut conn1 = spawn_plain_ready_on(
        &pool,
        s1,
        Arc::clone(&clock),
        wake.clone(),
        (Arc::clone(&ready), 7),
    );
    let mut conn2 = spawn_plain_ready_on(&pool, s2, clock, wake.clone(), (Arc::clone(&ready), 8));
    reactor::ungate_new_links_for_test(&gate);
    wait_task_rests(&conn1, "initial conn1");
    wait_task_rests(&conn2, "initial conn2");
    assert_eq!(pool.blocked_bound_for_test(0), None);

    let mut drained = Vec::new();
    ready.drain_into(&mut drained);
    let _ = conn1.take_activity();
    let _ = conn2.take_activity();
    let _ = wake.take();

    gate.close();
    peer1.write_all(&[0xc0, 0]).unwrap();
    wait_gate_deferred(&gate, 1, "conn1 deferred");
    peer2.write_all(&[0xc0, 0]).unwrap();
    wait_gate_deferred(&gate, 2, "conn2 deferred");
    assert_eq!(pool.blocked_bound_for_test(0), None);
    {
        let _hold = pool.hold();
        gate.open();
    }

    let deadline = Instant::now() + Duration::from_secs(5);
    while conn1.framed_waiting() == 0 || conn2.framed_waiting() == 0 {
        assert!(
            Instant::now() < deadline,
            "PINGREQs were never framed by the reactor"
        );
        thread::sleep(Duration::from_millis(1));
    }
    wait_task_rests(&conn1, "after PINGREQ conn1");
    wait_task_rests(&conn2, "after PINGREQ conn2");
    assert_eq!(pool.blocked_bound_for_test(0), None);
    assert!(
        wake.is_pending(),
        "reactor entered unbounded wait_with without signalling coordinator wake"
    );
    assert!(
        ready.holds(7) && ready.holds(8),
        "reactor entered unbounded wait_with without flushing ReadyQueue"
    );
    assert!(wake.wait(Duration::from_secs(5)));
    let mut ids = Vec::new();
    ready.drain_into(&mut ids);
    ids.sort_unstable();
    assert_eq!(ids, [7, 8]);

    conn1.close();
    conn2.close();
    finish(&mut conn1);
    finish(&mut conn2);
}

/// Mid-pass retire / failure / panic witness: when task 1 publishes and
/// task 2 fails (`Err`) or panics in the same `run_ready` pass, BOTH task
/// 1's publication and task 2's terminal publication must be flushed into
/// `ReadyQueue` and signalled via `Wake` BEFORE `retire` completes and
/// sets `Link::finished`.
#[test]
fn core_wake_mid_pass_retire_and_panic_flush_before_finish_completes() {
    // Subtest A: mid-pass EOF error on task 2 behind task 1.
    {
        let pool = Reactors::new(1).unwrap();
        let clock = system();
        let ready = ReadyQueue::new();
        let wake = Wake::new();
        let gate = Arc::new(reactor::StepGate::default());
        reactor::gate_new_links_for_test(Arc::clone(&gate));
        let (s1, mut peer1) = socket_pair();
        let (s2, peer2) = socket_pair();
        let mut conn1 = spawn_plain_ready_on(
            &pool,
            s1,
            Arc::clone(&clock),
            wake.clone(),
            (Arc::clone(&ready), 11),
        );
        let mut conn2 =
            spawn_plain_ready_on(&pool, s2, clock, wake.clone(), (Arc::clone(&ready), 12));
        reactor::ungate_new_links_for_test(&gate);

        wait_task_rests(&conn1, "subtest A conn1 initial");
        wait_task_rests(&conn2, "subtest A conn2 initial");
        assert_eq!(pool.settled_bound_for_test(0), None);

        let mut drained = Vec::new();
        ready.drain_into(&mut drained);
        let _ = conn1.take_activity();
        let _ = conn2.take_activity();
        let _ = wake.take();

        let (reached, at_hold) = std::sync::mpsc::sync_channel(1);
        let (release, held) = std::sync::mpsc::sync_channel(1);
        *conn2.core.probes.finish_hold.lock().unwrap() = Some((reached, held));

        gate.close();
        peer1.write_all(&[0xc0, 0]).unwrap();
        wait_gate_deferred(&gate, 1, "subtest A conn1 deferred first");
        // A reset: an error that ends the transport.
        socket2::SockRef::from(&peer2)
            .set_linger(Some(Duration::ZERO))
            .unwrap();
        drop(peer2);
        wait_gate_deferred(&gate, 2, "subtest A conn2 deferred second");
        assert_eq!(pool.settled_bound_for_test(0), None);

        {
            let _hold = pool.hold();
            gate.open();
        }

        at_hold
            .recv_timeout(Duration::from_secs(5))
            .expect("subtest A: conn2 never reached finish_hold");
        assert!(
            !conn2.is_finished(),
            "sanity: conn2 must still be paused before finished.store(true)"
        );
        assert!(
            wake.is_pending(),
            "mid-pass EOF retire must flush coordinator wake before retire completes"
        );
        let mut ids = Vec::new();
        ready.drain_into(&mut ids);
        ids.sort_unstable();
        assert_eq!(
            ids,
            [11, 12],
            "both earlier task (11) and retiring task (12) must be in ReadyQueue mid-retire"
        );

        release.send(()).unwrap();
        finish(&mut conn2);
        assert_eq!(conn2.terminal_reason(), Some("read_io"));
        conn1.close();
        finish(&mut conn1);
    }

    // Subtest B: mid-pass panic in task 2 behind task 1.
    {
        struct PanickingTask {
            core: Arc<ConnCore>,
            armed: Arc<AtomicBool>,
        }

        impl reactor::Driven for PanickingTask {
            fn descriptor(&self) -> RawFd {
                self.core.stream.as_raw_fd()
            }
            fn may_hold_core_wakes(&self) -> bool {
                true
            }
            fn turn(&mut self, _scratch: &mut ReactorScratch) -> Result<Turn, &'static str> {
                if self.armed.load(Ordering::SeqCst) {
                    panic!("injected mid-pass task panic");
                }
                Ok(Turn::default())
            }
            fn finish(self: Box<Self>, code: &'static str) {
                self.core.stop(code);
                self.core.finish_task(None, code, std::iter::empty());
            }
            fn finish_hold(&self) -> Option<FinishHold> {
                self.core.probes.finish_hold.lock().ok()?.take()
            }
        }

        let pool = Reactors::new(1).unwrap();
        let clock = system();
        let ready = ReadyQueue::new();
        let wake = Wake::new();
        let gate = Arc::new(reactor::StepGate::default());
        reactor::gate_new_links_for_test(Arc::clone(&gate));
        let (s1, mut peer1) = socket_pair();
        let (s2, _peer2) = socket_pair();
        let mut conn1 =
            spawn_plain_ready_on(&pool, s1, clock, wake.clone(), (Arc::clone(&ready), 14));
        let armed = Arc::new(AtomicBool::new(false));
        let (core2, mut conn2) = open_on(
            &pool,
            s2,
            wake.clone(),
            Some((Arc::clone(&ready), 13)),
            false,
        )
        .unwrap();
        pool.register(
            &core2.link,
            Box::new(PanickingTask {
                core: Arc::clone(&core2),
                armed: Arc::clone(&armed),
            }),
        );
        reactor::ungate_new_links_for_test(&gate);

        wait_task_rests(&conn1, "subtest B conn1 initial");
        wait_task_rests(&conn2, "subtest B conn2 initial");
        assert_eq!(pool.settled_bound_for_test(0), None);

        let mut drained = Vec::new();
        ready.drain_into(&mut drained);
        let _ = conn1.take_activity();
        let _ = conn2.take_activity();
        let _ = wake.take();

        let (reached, at_hold) = std::sync::mpsc::sync_channel(1);
        let (release, held) = std::sync::mpsc::sync_channel(1);
        *conn2.core.probes.finish_hold.lock().unwrap() = Some((reached, held));

        gate.close();
        peer1.write_all(&[0xc0, 0]).unwrap();
        wait_gate_deferred(&gate, 1, "subtest B conn1 deferred first");
        armed.store(true, Ordering::SeqCst);
        conn2.core.link.notify();
        wait_gate_deferred(&gate, 2, "subtest B conn2 deferred second");
        assert_eq!(pool.settled_bound_for_test(0), None);

        {
            let _hold = pool.hold();
            gate.open();
        }

        at_hold
            .recv_timeout(Duration::from_secs(5))
            .expect("subtest B: panicking task never reached finish_hold");
        assert!(!conn2.is_finished());
        assert!(
            wake.is_pending(),
            "mid-pass task panic must flush coordinator wake before retire completes"
        );
        let mut ids = Vec::new();
        ready.drain_into(&mut ids);
        ids.sort_unstable();
        assert_eq!(
            ids,
            [13, 14],
            "both earlier task (14) and panicked task (13) must be in ReadyQueue mid-retire"
        );

        release.send(()).unwrap();
        finish(&mut conn2);
        assert_eq!(conn2.terminal_reason(), Some("task_panicked"));
        conn1.close();
        finish(&mut conn1);
    }
}

/// Reactor `Stop` and `Fail` witness: retiring tasks on pool drop
/// (`Message::Stop`) or fatal poll failure (`Message::Fail`) must always
/// publish into `ReadyQueue` and wake the coordinator.
#[test]
fn core_wake_reactor_stop_and_fail_never_strand_wakes() {
    let clock = system();

    // Stop path (pool drop).
    {
        let pool = Reactors::new(1).unwrap();
        let ready = ReadyQueue::new();
        let wake = Wake::new();
        let (server, _peer) = socket_pair();
        let conn = spawn_plain_ready_on(
            &pool,
            server,
            Arc::clone(&clock),
            wake.clone(),
            (Arc::clone(&ready), 31),
        );
        wait_task_rests(&conn, "stop path initial");
        assert_eq!(pool.blocked_bound_for_test(0), None);
        let mut drained = Vec::new();
        ready.drain_into(&mut drained);
        let _ = conn.take_activity();
        let _ = wake.take();

        drop(pool);
        assert!(wake.is_pending(), "Stop path did not wake coordinator");
        assert!(ready.holds(31), "Stop path did not publish id 31");
        assert_eq!(conn.terminal_reason(), Some("cancelled"));
    }

    // Fail path (fatal poll error).
    {
        let pool = Reactors::new(1).unwrap();
        let ready = ReadyQueue::new();
        let wake = Wake::new();
        let (server, _peer) = socket_pair();
        let mut conn =
            spawn_plain_ready_on(&pool, server, clock, wake.clone(), (Arc::clone(&ready), 32));
        wait_task_rests(&conn, "fail path initial");
        assert_eq!(pool.blocked_bound_for_test(0), None);
        let mut drained = Vec::new();
        ready.drain_into(&mut drained);
        let _ = conn.take_activity();
        let _ = wake.take();

        pool.fail_for_test(0);
        assert!(
            wake.wait(Duration::from_secs(5)),
            "Fail path did not wake coordinator"
        );
        finish(&mut conn);
        assert!(ready.holds(32), "Fail path did not publish id 32");
        assert_eq!(conn.terminal_reason(), Some("reactor_poll"));
    }
}

/// Panic-unwind witness: an unwinding panic while `CoreWakeHold` is active
/// must flush buffered `ReadyQueue` publications and `Wake` signals via
/// `Drop` and clear the thread-local hold so later calls are never held.
#[test]
fn core_wake_panic_unwind_flushes_and_clears_hold() {
    let pool = Reactors::new(1).unwrap();
    let ready = ReadyQueue::new();
    let wake = Wake::new();
    let (server, _peer) = socket_pair();
    let (core, _conn) = open_on(
        &pool,
        server,
        wake.clone(),
        Some((Arc::clone(&ready), 21)),
        false,
    )
    .unwrap();

    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _hold = hold_core_wakes();
        core.mark_active();
        assert!(
            !ready.holds(21),
            "sanity: id 21 must be buffered while hold is active"
        );
        assert!(
            !wake.is_pending(),
            "sanity: wake must be deferred while hold is active"
        );
        panic!("injected unwind inside core wake hold");
    }));
    assert!(res.is_err());
    assert!(
        !has_held_core_wakes(),
        "thread-local hold must be cleared after unwind"
    );
    assert!(
        wake.is_pending(),
        "CoreWakeHold::drop must wake coordinator on unwind"
    );
    assert!(
        ready.holds(21),
        "CoreWakeHold::drop must flush ReadyQueue on unwind"
    );

    // Verify the hold did not leak on this thread.
    let mut ids = Vec::new();
    ready.drain_into(&mut ids);
    assert_eq!(ids, [21]);
    core.activity.store(false, Ordering::SeqCst);
    let _ = wake.take();
    core.mark_active();
    assert!(
        ready.holds(21) && wake.is_pending(),
        "unheld mark_active after unwind must publish and wake immediately"
    );
}

/// On Linux, a short successful plain-TCP `recv` can stop at a TCP urgent
/// mark while ordinary bytes beyond the mark are already queued under the
/// same coalesced readiness event. Both single-owner (`InlineHarness`) and
/// threaded (`Reactors::new(1)`) modes must consume the ordinary suffix
/// without another arrival, FIN, or timer.
#[cfg(any(target_os = "linux", target_os = "android"))]
#[test]
fn plain_short_rests_consumes_ordinary_suffix_after_tcp_urgent_mark() {
    // Subtest A: single-owner InlineHarness, coalesced OOB after initial rest.
    {
        let (connection, mut peer) = manual_pair();
        let mut task = manual_task(&connection);
        task.short_rests = true;
        let mut owner = reactor::InlineHarness::new(Box::new(task));
        // Drive to initial rest so `read_owed` is cleared.
        let _ = owner.pass();
        let _ = owner.pass();

        peer.write_all(&[0xc0, 0]).unwrap();
        socket2::SockRef::from(&peer)
            .send_out_of_band(&[0xff])
            .unwrap();
        peer.write_all(&[0xc0, 0]).unwrap();
        thread::sleep(Duration::from_millis(20));

        for _ in 0..6 {
            let _ = owner.pass();
        }
        let mut incoming = VecDeque::new();
        connection.drain_incoming(&mut incoming, 8);
        assert_eq!(
            incoming.len(),
            2,
            "InlineHarness stranded ordinary suffix after TCP urgent mark: {incoming:?}"
        );
    }

    // Subtest B: single-owner InlineHarness, prefix + OOB + suffix pre-queued before registration.
    {
        let (connection, mut peer) = manual_pair();
        peer.write_all(&[0xc0, 0]).unwrap();
        socket2::SockRef::from(&peer)
            .send_out_of_band(&[0xff])
            .unwrap();
        peer.write_all(&[0xc0, 0]).unwrap();
        thread::sleep(Duration::from_millis(20));

        let mut task = manual_task(&connection);
        task.short_rests = true;
        let mut owner = reactor::InlineHarness::new(Box::new(task));
        for _ in 0..6 {
            let _ = owner.pass();
        }
        let mut incoming = VecDeque::new();
        connection.drain_incoming(&mut incoming, 8);
        assert_eq!(
            incoming.len(),
            2,
            "InlineHarness stranded pre-queued ordinary suffix after TCP urgent mark: {incoming:?}"
        );
    }

    // Subtest C: threaded Reactors::new(1), coalesced OOB while reactor is paused in another task.
    {
        struct BarrierTask {
            stream: TcpStream,
            hold: Option<FinishHold>,
        }
        impl reactor::Driven for BarrierTask {
            fn descriptor(&self) -> RawFd {
                self.stream.as_raw_fd()
            }
            fn turn(&mut self, _scratch: &mut ReactorScratch) -> Result<Turn, &'static str> {
                if let Some((reached, release)) = self.hold.take() {
                    let _ = reached.send(());
                    let _ = release.recv();
                }
                Err("barrier_done")
            }
            fn finish(self: Box<Self>, _code: &'static str) {}
        }

        let pool = Reactors::new(1).unwrap();
        let clock = system();
        let ready = ReadyQueue::new();
        let wake = Wake::new();
        let (server, mut peer) = socket_pair();
        let mut conn =
            spawn_plain_ready_on(&pool, server, clock, wake.clone(), (Arc::clone(&ready), 91));
        wait_task_rests(&conn, "oob threaded initial rest");
        assert_eq!(pool.blocked_bound_for_test(0), None);

        // Pause the reactor thread inside BarrierTask so prefix + OOB + suffix
        // coalesce in the kernel socket buffer before one epoll_wait event.
        let (b_srv, _b_peer) = socket_pair();
        b_srv.set_nonblocking(true).unwrap();
        let (reached, at_barrier) = std::sync::mpsc::sync_channel(1);
        let (release, held) = std::sync::mpsc::sync_channel(1);
        let b_link = pool.link(Wake::new());
        pool.register(
            &b_link,
            Box::new(BarrierTask {
                stream: b_srv,
                hold: Some((reached, held)),
            }),
        );
        at_barrier
            .recv_timeout(Duration::from_secs(5))
            .expect("barrier task never paused reactor");

        peer.write_all(&[0xc0, 0]).unwrap();
        socket2::SockRef::from(&peer)
            .send_out_of_band(&[0xff])
            .unwrap();
        peer.write_all(&[0xc0, 0]).unwrap();
        thread::sleep(Duration::from_millis(20));

        release.send(()).unwrap();

        let mut incoming = VecDeque::new();
        let deadline = Instant::now() + Duration::from_secs(2);
        while incoming.len() < 2 && Instant::now() < deadline {
            conn.drain_incoming(&mut incoming, 8);
            if incoming.len() < 2 {
                thread::sleep(Duration::from_millis(5));
            }
        }
        assert_eq!(
            incoming.len(),
            2,
            "threaded reactor stranded ordinary suffix after TCP urgent mark: {incoming:?}"
        );
        conn.close();
        finish(&mut conn);
    }
}

/// A batch of settled-after-one-turn tasks on a threaded reactor must
/// still check `BURST_TIME` periodically between tasks, yield leaving the
/// next slot first, flush held coordinator wakes on yield, and allow an
/// independently due timer to fire before the whole batch drains.
#[test]
fn threaded_settled_batch_yields_at_burst_time_for_due_timer_and_core_wake() {
    const BATCH_SIZE: usize = 16;

    struct SettledSlowTask {
        core: Arc<ConnCore>,
        publish: bool,
        ran: bool,
        completed: Arc<AtomicUsize>,
    }
    impl reactor::Driven for SettledSlowTask {
        fn descriptor(&self) -> RawFd {
            self.core.stream.as_raw_fd()
        }
        fn may_hold_core_wakes(&self) -> bool {
            true
        }
        fn turn(&mut self, _scratch: &mut ReactorScratch) -> Result<Turn, &'static str> {
            if self.core.is_cancelled() {
                return Err("cancelled");
            }
            if !self.ran {
                self.ran = true;
                if self.publish {
                    self.core.mark_active();
                }
                thread::sleep(Duration::from_millis(2));
                self.completed.fetch_add(1, Ordering::SeqCst);
                return Ok(Turn {
                    progress: true,
                    deadline: None,
                    settled: true,
                });
            }
            Ok(Turn::default())
        }
        fn finish(self: Box<Self>, code: &'static str) {
            self.core.stop(code);
            self.core.finish_task(None, code, std::iter::empty());
        }
    }

    struct TimerTask {
        stream: TcpStream,
        fire_at: Option<Instant>,
        fired: Option<std::sync::mpsc::SyncSender<(usize, bool, bool)>>,
        completed: Arc<AtomicUsize>,
        ready: Arc<ReadyQueue>,
        wake: Wake,
    }
    impl reactor::Driven for TimerTask {
        fn descriptor(&self) -> RawFd {
            self.stream.as_raw_fd()
        }
        fn turn(&mut self, _scratch: &mut ReactorScratch) -> Result<Turn, &'static str> {
            match self.fire_at {
                None => {
                    // Armed inside the same gated pass immediately before
                    // SettledSlowTask 0 runs, eliminating any pre-batch
                    // scheduling race.
                    let due = Instant::now() + Duration::from_millis(3);
                    self.fire_at = Some(due);
                    Ok(Turn {
                        progress: false,
                        deadline: Some(due),
                        settled: false,
                    })
                }
                Some(fire_at) if Instant::now() >= fire_at => {
                    if let Some(tx) = self.fired.take() {
                        let _ = tx.send((
                            self.completed.load(Ordering::SeqCst),
                            self.wake.is_pending(),
                            self.ready.holds(101),
                        ));
                    }
                    Err("timer_done")
                }
                Some(fire_at) => Ok(Turn {
                    progress: false,
                    deadline: Some(fire_at),
                    settled: false,
                }),
            }
        }
        fn finish(self: Box<Self>, _code: &'static str) {}
    }

    let pool = Reactors::new(1).unwrap();
    let ready = ReadyQueue::new();
    let wake = Wake::new();
    let completed = Arc::new(AtomicUsize::new(0));
    let gate = Arc::new(reactor::StepGate::default());
    gate.close();

    // Register the timer task FIRST and all 16 settled tasks behind the
    // same closed StepGate so the timer arms its 3 ms deadline at exact
    // batch entry (before SettledSlowTask 0 sleeps).
    reactor::gate_new_links_for_test(Arc::clone(&gate));
    let (t_srv, _t_peer) = socket_pair();
    t_srv.set_nonblocking(true).unwrap();
    let (fired_tx, fired_rx) = std::sync::mpsc::sync_channel(1);
    let t_link = pool.link(Wake::new());
    pool.register(
        &t_link,
        Box::new(TimerTask {
            stream: t_srv,
            fire_at: None,
            fired: Some(fired_tx),
            completed: Arc::clone(&completed),
            ready: Arc::clone(&ready),
            wake: wake.clone(),
        }),
    );
    let mut conns = Vec::with_capacity(BATCH_SIZE);
    let mut peers = Vec::with_capacity(BATCH_SIZE);
    for i in 0..BATCH_SIZE {
        let (server, peer) = socket_pair();
        let (core, conn) = open_on(
            &pool,
            server,
            wake.clone(),
            Some((Arc::clone(&ready), 101 + i as u64)),
            false,
        )
        .unwrap();
        pool.register(
            &core.link,
            Box::new(SettledSlowTask {
                core: Arc::clone(&core),
                publish: i == 0,
                ran: false,
                completed: Arc::clone(&completed),
            }),
        );
        conns.push(conn);
        peers.push(peer);
    }
    reactor::ungate_new_links_for_test(&gate);
    wait_gate_deferred(
        &gate,
        BATCH_SIZE + 1,
        "timer + settled batch tasks deferred",
    );
    assert_eq!(pool.blocked_bound_for_test(0), None);

    // Open gate under `pool.hold()` so TimerTask arms and all 16 settled
    // tasks immediately follow in one pass.
    {
        let _hold = pool.hold();
        gate.open();
    }

    let (settled_at_timer, wake_visible, ready_visible) = fired_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("independent timer task never fired");

    assert!(
        settled_at_timer > 0 && settled_at_timer < BATCH_SIZE,
        "threaded settled batch ran {settled_at_timer}/{BATCH_SIZE} tasks before yielding for due timer"
    );
    assert!(
        wake_visible && ready_visible,
        "held coordinator wake/ready ID must flush on threaded BURST_TIME yield (wake={wake_visible}, ready={ready_visible}, settled={settled_at_timer})"
    );

    let deadline = Instant::now() + Duration::from_secs(5);
    while completed.load(Ordering::SeqCst) < BATCH_SIZE {
        assert!(Instant::now() < deadline, "settled batch did not finish");
        thread::sleep(Duration::from_millis(1));
    }
    for mut conn in conns {
        conn.close();
        finish(&mut conn);
    }
}

/// When a plain-TCP task publishes under the per-pass wake hold and the
/// next task in the same pass is a slow or non-held task, task 1's ID and
/// coordinator wake must already be visible while task 2 is paused inside
/// its `turn()`.
#[test]
fn core_wake_flushes_before_slow_turn_runs() {
    struct GatedSlowTask {
        core: Arc<ConnCore>,
        armed: Arc<AtomicBool>,
        hold: Option<FinishHold>,
    }
    impl reactor::Driven for GatedSlowTask {
        fn descriptor(&self) -> RawFd {
            self.core.stream.as_raw_fd()
        }
        fn turn(&mut self, _scratch: &mut ReactorScratch) -> Result<Turn, &'static str> {
            if self.core.is_cancelled() {
                return Err("cancelled");
            }
            if self.armed.load(Ordering::SeqCst)
                && let Some((reached, release)) = self.hold.take()
            {
                let _ = reached.send(());
                let _ = release.recv();
            }
            Ok(Turn::default())
        }
        fn finish(self: Box<Self>, code: &'static str) {
            self.core.stop(code);
            self.core.finish_task(None, code, std::iter::empty());
        }
    }

    let pool = Reactors::new(1).unwrap();
    let clock = system();
    let ready = ReadyQueue::new();
    let wake = Wake::new();
    let gate = Arc::new(reactor::StepGate::default());
    reactor::gate_new_links_for_test(Arc::clone(&gate));

    let (s1, mut peer1) = socket_pair();
    let (s2, _peer2) = socket_pair();
    let mut conn1 = spawn_plain_ready_on(&pool, s1, clock, wake.clone(), (Arc::clone(&ready), 21));
    let (core2, mut conn2) = open_on(
        &pool,
        s2,
        wake.clone(),
        Some((Arc::clone(&ready), 22)),
        false,
    )
    .unwrap();
    let armed = Arc::new(AtomicBool::new(false));
    let (reached, at_turn) = std::sync::mpsc::sync_channel(1);
    let (release, held) = std::sync::mpsc::sync_channel(1);
    pool.register(
        &core2.link,
        Box::new(GatedSlowTask {
            core: Arc::clone(&core2),
            armed: Arc::clone(&armed),
            hold: Some((reached, held)),
        }),
    );
    reactor::ungate_new_links_for_test(&gate);

    wait_task_rests(&conn1, "slow-turn conn1 initial");
    wait_task_rests(&conn2, "slow-turn conn2 initial");
    assert_eq!(pool.settled_bound_for_test(0), None);
    let mut drained = Vec::new();
    ready.drain_into(&mut drained);
    let _ = conn1.take_activity();
    let _ = wake.take();

    gate.close();
    peer1.write_all(&[0xc0, 0]).unwrap();
    wait_gate_deferred(&gate, 1, "slow-turn conn1 deferred first");
    armed.store(true, Ordering::SeqCst);
    core2.link.notify();
    wait_gate_deferred(&gate, 2, "slow-turn conn2 deferred second");
    assert_eq!(pool.settled_bound_for_test(0), None);

    {
        let _hold = pool.hold();
        gate.open();
    }

    at_turn
        .recv_timeout(Duration::from_secs(5))
        .expect("task 2 never paused inside turn()");
    assert!(
        ready.holds(21),
        "task 1's ID must be visible in ReadyQueue before slow task 2's turn runs"
    );
    assert!(
        wake.is_pending(),
        "task 1's coordinator wake must be visible before slow task 2's turn runs"
    );

    release.send(()).unwrap();
    conn1.close();
    conn2.close();
    finish(&mut conn1);
    finish(&mut conn2);
}

/// Repeated `Interrupted` plain-TCP socket reads must yield after one read
/// per turn (bounded by `TURNS`/`BURST_TIME`), rather than spinning
/// unboundedly inside a single `read_some` / `turn()`, and must flush
/// earlier held coordinator wakes before continuing retries.
#[test]
fn interrupted_plain_reads_yield_across_turns_and_flush_core_wake() {
    // Subtest A: direct single-turn check.
    {
        let (connection, mut peer) = manual_pair();
        let mut task = manual_task(&connection);
        let mut scratch = ReactorScratch::new();
        turn_until_rest(&mut task, &mut scratch);

        peer.write_all(&[0xc0, 0]).unwrap();
        thread::sleep(Duration::from_millis(20));
        connection.script_reads(&[ScriptedRead::Interrupted, ScriptedRead::Interrupted]);
        task.readable(false);

        let reads_before = connection.socket_reads();
        let t1 = task.turn(&mut scratch).unwrap();
        assert_eq!(
            connection.socket_reads() - reads_before,
            1,
            "one turn must attempt at most one interrupted recv rather than looping"
        );
        assert!(
            t1.progress && !t1.settled,
            "interrupted read must report progress and stay unsettled for next turn: {t1:?}"
        );
        let t2 = task.turn(&mut scratch).unwrap();
        assert_eq!(connection.socket_reads() - reads_before, 2);
        assert!(t2.progress && !t2.settled);

        let _ = task.turn(&mut scratch).unwrap();
        let mut incoming = VecDeque::new();
        connection.drain_incoming(&mut incoming, 8);
        assert_eq!(
            incoming.len(),
            1,
            "PINGREQ behind repeated Interrupted reads was not decoded: {incoming:?}"
        );
    }

    // Subtest B: reactor-level check with task 1 publishing before task 2 retries.
    {
        let pool = Reactors::new(1).unwrap();
        let clock = system();
        let ready = ReadyQueue::new();
        let wake = Wake::new();
        let gate = Arc::new(reactor::StepGate::default());
        reactor::gate_new_links_for_test(Arc::clone(&gate));
        let (s1, mut peer1) = socket_pair();
        let (s2, mut peer2) = socket_pair();
        let mut conn1 = spawn_plain_ready_on(
            &pool,
            s1,
            Arc::clone(&clock),
            wake.clone(),
            (Arc::clone(&ready), 41),
        );
        let mut conn2 =
            spawn_plain_ready_on(&pool, s2, clock, wake.clone(), (Arc::clone(&ready), 42));
        reactor::ungate_new_links_for_test(&gate);
        wait_task_rests(&conn1, "interrupted conn1 initial");
        wait_task_rests(&conn2, "interrupted conn2 initial");
        assert_eq!(pool.settled_bound_for_test(0), None);
        let mut drained = Vec::new();
        ready.drain_into(&mut drained);
        let _ = conn1.take_activity();
        let _ = conn2.take_activity();
        let _ = wake.take();

        let (reached, at_hold) = std::sync::mpsc::sync_channel(1);
        let (release, held) = std::sync::mpsc::sync_channel(1);
        conn2.script_reads(&[ScriptedRead::Interrupted]);
        *conn2.core.probes.read_hold.lock().unwrap() = Some((reached, held));

        gate.close();
        peer1.write_all(&[0xc0, 0]).unwrap();
        wait_gate_deferred(&gate, 1, "interrupted conn1 deferred");
        peer2.write_all(&[0xc0, 0]).unwrap();
        wait_gate_deferred(&gate, 2, "interrupted conn2 deferred");
        assert_eq!(pool.settled_bound_for_test(0), None);

        {
            let _hold = pool.hold();
            gate.open();
        }

        at_hold
            .recv_timeout(Duration::from_secs(5))
            .expect("conn2 never reached second read after Interrupted");
        assert!(
            ready.holds(41) && wake.is_pending(),
            "task 1's ID and wake must flush before task 2 retries after Interrupted"
        );
        release.send(()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut in2 = VecDeque::new();
        while in2.is_empty() && Instant::now() < deadline {
            conn2.drain_incoming(&mut in2, 8);
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(in2.len(), 1);
        conn1.close();
        conn2.close();
        finish(&mut conn1);
        finish(&mut conn2);
    }
}

/// A one-shot `TimedOut` socket read followed by peer EOF under a single
/// readiness event must retry and observe `"eof"` rather than leaving the
/// task unqueued with EOF unseen.
#[test]
fn timed_out_read_followed_by_eof_retires_under_one_readiness_event() {
    // Subtest A: threaded Reactors::new(1).
    {
        let pool = Reactors::new(1).unwrap();
        let clock = system();
        let ready = ReadyQueue::new();
        let wake = Wake::new();
        let (server, peer) = socket_pair();
        let conn = spawn_plain_ready_on(&pool, server, clock, wake, (ready, 61));
        wait_task_rests(&conn, "timedout threaded initial");
        assert_eq!(pool.blocked_bound_for_test(0), None);

        conn.script_reads(&[ScriptedRead::TimedOut]);
        peer.shutdown(Shutdown::Write).unwrap();

        let deadline = Instant::now() + Duration::from_secs(2);
        while conn.queued_incoming() == 0 && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(5));
        }
        let mut incoming = VecDeque::new();
        conn.drain_incoming(&mut incoming, 8);
        assert!(
            matches!(incoming.front(), Some(Incoming::InputEnded { code: "eof" })),
            "threaded connection hung after one-shot TimedOut + EOF under one readiness event: {incoming:?}"
        );
        conn.close();
    }

    // Subtest B: single-owner InlineHarness.
    {
        let (connection, peer) = manual_pair();
        let mut task = manual_task(&connection);
        task.short_rests = true;
        let mut owner = reactor::InlineHarness::new(Box::new(task));
        let _ = owner.pass();
        let _ = owner.pass();

        connection.script_reads(&[ScriptedRead::TimedOut]);
        peer.shutdown(Shutdown::Write).unwrap();
        thread::sleep(Duration::from_millis(20));

        for _ in 0..4 {
            let _ = owner.pass();
            if connection.queued_incoming() != 0 {
                break;
            }
        }
        let mut incoming = VecDeque::new();
        connection.drain_incoming(&mut incoming, 8);
        assert!(
            matches!(incoming.front(), Some(Incoming::InputEnded { code: "eof" })),
            "InlineHarness hung after one-shot TimedOut + EOF under one readiness event: {incoming:?}"
        );
        assert!(!owner.finished());
    }
}

/// Test-visible `Link::rests()` must not declare a task settled while
/// `CoreWakeHold` still buffers its `ReadyQueue` ID and coordinator `Wake`
/// thread-locally.
#[test]
fn core_wake_test_visible_rest_follows_batch_flush() {
    let pool = Reactors::new(1).unwrap();
    let clock = system();
    let ready = ReadyQueue::new();
    let wake = Wake::new();
    let gate = Arc::new(reactor::StepGate::default());
    reactor::gate_new_links_for_test(Arc::clone(&gate));
    let (s1, mut peer1) = socket_pair();
    let (s2, mut peer2) = socket_pair();
    let mut conn1 = spawn_plain_ready_on(
        &pool,
        s1,
        Arc::clone(&clock),
        wake.clone(),
        (Arc::clone(&ready), 51),
    );
    let mut conn2 = spawn_plain_ready_on(&pool, s2, clock, wake.clone(), (Arc::clone(&ready), 52));
    reactor::ungate_new_links_for_test(&gate);

    wait_task_rests(&conn1, "rest-order conn1 initial");
    wait_task_rests(&conn2, "rest-order conn2 initial");
    assert_eq!(pool.blocked_bound_for_test(0), None);
    let mut drained = Vec::new();
    ready.drain_into(&mut drained);
    let _ = conn1.take_activity();
    let _ = conn2.take_activity();
    let _ = wake.take();

    gate.close();
    peer1.write_all(&[0xc0, 0]).unwrap();
    wait_gate_deferred(&gate, 1, "rest-order conn1 deferred");
    peer2.write_all(&[0xc0, 0]).unwrap();
    wait_gate_deferred(&gate, 2, "rest-order conn2 deferred");
    assert_eq!(pool.blocked_bound_for_test(0), None);

    let (reached, at_pre_flush) = std::sync::mpsc::sync_channel(1);
    let (release, held) = std::sync::mpsc::sync_channel(1);
    pool.set_pre_core_flush_hold_for_test(0, reached, held);

    {
        let _hold = pool.hold();
        gate.open();
    }

    at_pre_flush
        .recv_timeout(Duration::from_secs(5))
        .expect("reactor never reached pre-core-flush pause");
    assert!(
        !ready.holds(51) && !ready.holds(52) && !wake.is_pending(),
        "sanity: IDs and wake must still be held immediately before CoreWakeHold drop"
    );
    assert!(
        !conn1.core.link.rests() && !conn2.core.link.rests(),
        "Link::rests() must not report true before CoreWakeHold flushes ReadyQueue and Wake"
    );

    release.send(()).unwrap();
    wait_task_rests(&conn1, "rest-order conn1 settled");
    wait_task_rests(&conn2, "rest-order conn2 settled");
    assert!(
        ready.holds(51) && ready.holds(52) && wake.is_pending(),
        "once Link::rests() is true, ReadyQueue IDs and coordinator wake must already be visible"
    );

    conn1.close();
    conn2.close();
    finish(&mut conn1);
    finish(&mut conn2);
}

/// Public stream adoption witness: if a prior owner consumed `MSG_OOB`
/// while leaving ordinary bytes buffered before the urgent mark, Linux
/// clears `EPOLLPRI` while a normal `recv` still stops short at the mark.
/// Adopting the stream through the public `spawn` entry must still drain
/// the ordinary suffix without another arrival, FIN, or timer.
#[cfg(any(target_os = "linux", target_os = "android"))]
#[test]
fn public_adopted_stream_consumes_suffix_after_prior_oob_read() {
    let (server, mut peer) = socket_pair();
    peer.write_all(&[0xc0, 0]).unwrap();
    socket2::SockRef::from(&peer)
        .send_out_of_band(&[0xff])
        .unwrap();
    peer.write_all(&[0xc0, 0]).unwrap();
    thread::sleep(Duration::from_millis(20));

    // Prior owner consumes MSG_OOB, clearing EPOLLPRI while leaving the
    // ordinary stream positioned before the urgent mark.
    let mut oob = [std::mem::MaybeUninit::uninit(); 1];
    let oob_len = socket2::SockRef::from(&server)
        .recv_out_of_band(&mut oob)
        .unwrap();
    assert_eq!(oob_len, 1);

    // Gate the new link so registration's initial EPOLLIN is collected by
    // the reactor before the task's first read runs.
    let gate = Arc::new(reactor::StepGate::default());
    gate.close();
    reactor::gate_new_links_for_test(Arc::clone(&gate));
    let mut conn = spawn(server).unwrap();
    reactor::ungate_new_links_for_test(&gate);
    wait_gate_deferred(&gate, 1, "adopted stream deferred");
    thread::sleep(Duration::from_millis(20));

    gate.open();

    let mut incoming = VecDeque::new();
    let deadline = Instant::now() + Duration::from_secs(2);
    while incoming.len() < 2 && Instant::now() < deadline {
        conn.drain_incoming(&mut incoming, 8);
        if incoming.len() < 2 {
            thread::sleep(Duration::from_millis(5));
        }
    }
    assert_eq!(
        incoming.len(),
        2,
        "public adopted stream stranded ordinary suffix after prior MSG_OOB read: {incoming:?}"
    );
    conn.close();
    finish(&mut conn);
}

/// Custom-clock plain-TCP witness: a plain-TCP task with a caller-supplied
/// `SessionClock` must not run under a held coordinator wake from an
/// earlier peer; if its `SessionClock::read` waits for that earlier peer's
/// wake, it must see it immediately instead of deadlocking.
#[test]
fn custom_clock_plain_task_does_not_deadlock_waiting_for_held_wake() {
    struct WakeWaitingClock {
        inner: SystemClock,
        armed: Arc<AtomicBool>,
        ready: Arc<ReadyQueue>,
        wake: Wake,
        saw_earlier_wake: Arc<AtomicBool>,
    }
    impl SessionClock for WakeWaitingClock {
        fn read(
            &self,
        ) -> Result<mqttiumd_store_api::SessionClockReading, crate::session_time::TimeError>
        {
            if self.armed.swap(false, Ordering::SeqCst) {
                let woken = self.wake.wait(Duration::from_secs(2));
                if woken && self.ready.holds(71) {
                    self.saw_earlier_wake.store(true, Ordering::SeqCst);
                }
            }
            self.inner.read()
        }
    }

    for via_public_entry in [false, true] {
        let pool = Reactors::new(1).unwrap();
        let sys_clock = system();
        let ready = ReadyQueue::new();
        let wake = Wake::new();
        let armed = Arc::new(AtomicBool::new(false));
        let saw_earlier_wake = Arc::new(AtomicBool::new(false));
        let custom_clock = ticks_of(Arc::new(WakeWaitingClock {
            inner: SystemClock::new().unwrap(),
            armed: Arc::clone(&armed),
            ready: Arc::clone(&ready),
            wake: wake.clone(),
            saw_earlier_wake: Arc::clone(&saw_earlier_wake),
        }));

        let gate = Arc::new(reactor::StepGate::default());
        reactor::gate_new_links_for_test(Arc::clone(&gate));
        let (s1, mut peer1) = socket_pair();
        let (s2, mut peer2) = socket_pair();
        let mut conn1 = spawn_with_ready_on(
            &pool,
            s1,
            sys_clock,
            wake.clone(),
            (Arc::clone(&ready), 71),
            true,
        )
        .unwrap();
        let mut conn2 = if via_public_entry {
            spawn_with_wake_on(&pool, s2, custom_clock, wake.clone()).unwrap()
        } else {
            spawn_with_ready_on(
                &pool,
                s2,
                custom_clock,
                wake.clone(),
                (Arc::clone(&ready), 72),
                false,
            )
            .unwrap()
        };
        reactor::ungate_new_links_for_test(&gate);

        wait_task_rests(&conn1, "custom-clock conn1 initial");
        wait_task_rests(&conn2, "custom-clock conn2 initial");
        assert_eq!(pool.settled_bound_for_test(0), None);
        let mut drained = Vec::new();
        ready.drain_into(&mut drained);
        let _ = conn1.take_activity();
        let _ = conn2.take_activity();
        let _ = wake.take();

        gate.close();
        peer1.write_all(&[0xc0, 0]).unwrap();
        wait_gate_deferred(&gate, 1, "custom-clock conn1 deferred first");
        armed.store(true, Ordering::SeqCst);
        peer2.write_all(&[0xc0, 0]).unwrap();
        wait_gate_deferred(&gate, 2, "custom-clock conn2 deferred second");
        assert_eq!(pool.settled_bound_for_test(0), None);

        {
            let _hold = pool.hold();
            gate.open();
        }

        wait_task_rests(&conn2, "custom-clock conn2 after pass");
        assert!(
            saw_earlier_wake.load(Ordering::SeqCst),
            "custom-clock plain task (via_public_entry={via_public_entry}) ran while earlier peer's coordinator wake was still held"
        );

        conn1.close();
        conn2.close();
        finish(&mut conn1);
        finish(&mut conn2);
    }
}

/// Simultaneous readability + expiry behind a backlog witness: when peer
/// T1 is already queued at the tail of `ready` by socket readability and
/// its deadline expires alongside a later deadline T2 while a settled
/// backlog is yielding across `BURST_TIME`, T1 must be promoted once ahead
/// of the backlog and run before T2 (preserving earliest-first deadline order).
#[test]
fn simultaneous_readable_and_due_timer_behind_backlog_is_promoted_in_deadline_order() {
    const BACKLOG: usize = 12;

    struct BacklogTask {
        core: Arc<ConnCore>,
        ran: bool,
        completed: Arc<AtomicUsize>,
    }
    impl reactor::Driven for BacklogTask {
        fn descriptor(&self) -> RawFd {
            self.core.stream.as_raw_fd()
        }
        fn may_hold_core_wakes(&self) -> bool {
            true
        }
        fn turn(&mut self, _scratch: &mut ReactorScratch) -> Result<Turn, &'static str> {
            if self.core.is_cancelled() {
                return Err("cancelled");
            }
            if !self.ran {
                self.ran = true;
                thread::sleep(Duration::from_millis(2));
                self.completed.fetch_add(1, Ordering::SeqCst);
                return Ok(Turn {
                    progress: true,
                    deadline: None,
                    settled: true,
                });
            }
            Ok(Turn::default())
        }
        fn finish(self: Box<Self>, code: &'static str) {
            self.core.stop(code);
            self.core.finish_task(None, code, std::iter::empty());
        }
    }

    struct DualTimerTask {
        id: u8,
        stream: TcpStream,
        delay: Duration,
        fire_at: Option<Instant>,
        completed: Arc<AtomicUsize>,
        events: Arc<Mutex<Vec<(u8, usize)>>>,
    }
    impl reactor::Driven for DualTimerTask {
        fn descriptor(&self) -> RawFd {
            self.stream.as_raw_fd()
        }
        fn turn(&mut self, _scratch: &mut ReactorScratch) -> Result<Turn, &'static str> {
            let mut sink = [0u8; 16];
            let _ = (&self.stream).read(&mut sink);
            match self.fire_at {
                None => {
                    let due = Instant::now() + self.delay;
                    self.fire_at = Some(due);
                    Ok(Turn {
                        progress: false,
                        deadline: Some(due),
                        settled: false,
                    })
                }
                Some(due) if Instant::now() >= due => {
                    self.events
                        .lock()
                        .unwrap()
                        .push((self.id, self.completed.load(Ordering::SeqCst)));
                    Err("timer_done")
                }
                Some(due) => Ok(Turn {
                    progress: false,
                    deadline: Some(due),
                    settled: false,
                }),
            }
        }
        fn finish(self: Box<Self>, _code: &'static str) {}
    }

    let pool = Reactors::new(1).unwrap();
    let completed = Arc::new(AtomicUsize::new(0));
    let events = Arc::new(Mutex::new(Vec::new()));
    let gate = Arc::new(reactor::StepGate::default());
    gate.close();

    reactor::gate_new_links_for_test(Arc::clone(&gate));
    let (t1_srv, mut t1_peer) = socket_pair();
    t1_srv.set_nonblocking(true).unwrap();
    let t1_link = pool.link(Wake::new());
    pool.register(
        &t1_link,
        Box::new(DualTimerTask {
            id: 1,
            stream: t1_srv,
            delay: Duration::from_millis(2),
            fire_at: None,
            completed: Arc::clone(&completed),
            events: Arc::clone(&events),
        }),
    );
    let (t2_srv, _t2_peer) = socket_pair();
    t2_srv.set_nonblocking(true).unwrap();
    let t2_link = pool.link(Wake::new());
    pool.register(
        &t2_link,
        Box::new(DualTimerTask {
            id: 2,
            stream: t2_srv,
            delay: Duration::from_millis(4),
            fire_at: None,
            completed: Arc::clone(&completed),
            events: Arc::clone(&events),
        }),
    );

    let mut conns = Vec::with_capacity(BACKLOG);
    let mut peers = Vec::with_capacity(BACKLOG);
    for _ in 0..BACKLOG {
        let (server, peer) = socket_pair();
        let (core, conn) = open_on(&pool, server, Wake::new(), None, false).unwrap();
        pool.register(
            &core.link,
            Box::new(BacklogTask {
                core: Arc::clone(&core),
                ran: false,
                completed: Arc::clone(&completed),
            }),
        );
        conns.push(conn);
        peers.push(peer);
    }
    reactor::ungate_new_links_for_test(&gate);
    wait_gate_deferred(&gate, BACKLOG + 2, "T1, T2, and backlog deferred");
    assert_eq!(pool.blocked_bound_for_test(0), None);

    {
        let _hold = pool.hold();
        gate.open();
    }
    thread::sleep(Duration::from_millis(1));
    t1_peer.write_all(b"x").unwrap();

    let deadline = Instant::now() + Duration::from_secs(5);
    while events.lock().unwrap().len() < 2 || completed.load(Ordering::SeqCst) < BACKLOG {
        assert!(
            Instant::now() < deadline,
            "timers or backlog did not finish"
        );
        thread::sleep(Duration::from_millis(1));
    }

    let recorded = events.lock().unwrap().clone();
    let order: Vec<u8> = recorded.iter().map(|(id, _)| *id).collect();
    assert_eq!(
        order,
        [1, 2],
        "earliest-first deadline order must be preserved even when T1 is simultaneously readable: {recorded:?}"
    );
    let t1_at = recorded[0].1;
    assert!(
        t1_at < BACKLOG,
        "simultaneously readable + due T1 was not promoted ahead of backlog: {recorded:?}"
    );

    for mut conn in conns {
        conn.close();
        finish(&mut conn);
    }
}

/// A run on real threads recorded for the trace check of
/// MTransportCredit (`models/transport-credit/README.md`, "Trace
/// check"): the test thread is the core, the connection's task runs on
/// its reactor thread, which records for itself and hands its buffer
/// over at `retire`. The core submits two frames held back so that the
/// task takes them as one write; the socket, its buffers at their
/// minimum and its peer reading nothing, takes that write in part:
/// every byte of the first frame and part of the second. The write's
/// budget ends the task: the first frame is Complete, the second Failed.
#[cfg(feature = "model-trace")]
mod credit_trace {
    use super::*;
    use crate::model_trace::{Actor, Cause, Record, begin_thread, emit_in, finish_thread, handed};

    /// A socket whose send buffer and whose peer's receive buffer are
    /// at their minimum: a write of a few kilobytes is taken in part.
    fn small_pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let peer =
            socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None).unwrap();
        peer.set_recv_buffer_size(1).unwrap();
        peer.connect(&listener.local_addr().unwrap().into())
            .unwrap();
        let (server, _) = listener.accept().unwrap();
        socket2::SockRef::from(&server)
            .set_send_buffer_size(1)
            .unwrap();
        (server, peer.into())
    }

    fn frame(sequence: u64, len: usize) -> Write {
        Write {
            correlation: correlation(sequence),
            bytes: FrameBytes::from(vec![0x30; len]),
            payload: None,
            expiry: None,
            report: WriteReport::Complete,
            live: None,
        }
    }

    fn header(planted: &str) -> String {
        serde_json::json!({
            "schema": crate::model_trace::SCHEMA,
            "family": "transport-credit",
            "scope": {
                "frames": ["1:1:1@1:1", "1:1:2@1:1"],
                "sizes": [2, 16_000],
                "out_slots": OUTPUT_SLOTS,
                "written_cap": WRITTEN_SLOTS,
                "burst": BURST,
                "coalesce": MAX_COALESCE_FRAMES,
                "writable": "any",
                "preserve": true,
                "transport": "tcp",
                "run": "credit-partial-write-timeout",
                "planted": planted,
                "from": "a fresh plain connection, its output held, before the core's first frame",
                "to": "the core read the task's end and every receipt",
                "order": "real threads: per-thread order and synchronisation edges",
            },
        })
        .to_string()
    }

    fn recorded(run: u64, planted: bool, name: &str) -> (Vec<Written>, Vec<String>) {
        recorded_with(run, planted, name, 16_000, true, Duration::from_secs(60))
            .unwrap_or_else(|failure| panic!("{failure}"))
    }

    /// The run, its second frame of `second` bytes, on a socket at its
    /// minimum buffers (`small`) or an ordinary one, within `budget`.
    fn recorded_with(
        run: u64,
        planted: bool,
        name: &str,
        second: usize,
        small: bool,
        budget: Duration,
    ) -> Result<(Vec<Written>, Vec<String>), String> {
        let deadline = Instant::now() + budget;
        let (server, mut peer) = if small { small_pair() } else { socket_pair() };
        let wake = Wake::new();
        let connection = spawn_plain_on_pool(
            Reactors::shared().unwrap(),
            server,
            system(),
            wake.clone(),
            None,
            false,
            false,
            TransportLimits {
                write: TEST_WRITE_TIMEOUT,
                ..TransportLimits::DEFAULT
            },
            Plain,
        )
        .unwrap()
        .opened();
        connection.core.traced.run.store(run, Ordering::Relaxed);
        connection
            .core
            .probes
            .planted_finished_first
            .store(planted, Ordering::Relaxed);
        begin_thread("core", &["credit"]);
        connection.hold_output(true);
        connection.try_send_outgoing(frame(1, 2)).unwrap();
        connection.try_send_outgoing(frame(2, second)).unwrap();
        connection.hold_output(false);
        let mut receipts = Vec::new();
        // One deadline for the whole run: past it, the fixture fails
        // with what it observed so far.
        let failed = |what: &str, receipts: &[Written]| {
            let _ = finish_thread();
            format!(
                "{what} within {budget:?}: receipts {:?}, finished {}, terminal {:?}",
                kinds(receipts),
                connection.is_finished(),
                connection.terminal_reason(),
            )
        };
        let left = || deadline.saturating_duration_since(Instant::now());
        loop {
            let before = receipts.len();
            if connection.drain_written(&mut receipts, 8) == DrainStatus::Disconnected {
                break;
            }
            // A drain that took receipts may leave the lane's end for
            // the next one, its signal already consumed: wait only
            // after a drain that found nothing.
            if receipts.len() > before {
                continue;
            }
            if left().is_zero() {
                return Err(failed("the receipt lane did not close", &receipts));
            }
            wake.wait(left());
        }
        // `retire` hands the task's buffer over before it signals.
        let task = loop {
            let task = handed(run);
            if !task.is_empty() {
                break task;
            }
            if left().is_zero() {
                return Err(failed("the task's records were not handed over", &receipts));
            }
            wake.wait(left());
        };
        let finished = connection.is_finished();
        // The peer, which read nothing during the run, reads every byte
        // the socket took, to the end the task's shutdown left.
        // Its receive buffer, at its minimum during the run, is made
        // large first: the window it then announces lets the rest come
        // without the sender's zero-window probes.
        socket2::SockRef::from(&peer)
            .set_recv_buffer_size(1 << 20)
            .unwrap();
        let mut received = 0usize;
        let mut buffer = [0u8; 4096];
        loop {
            if left().is_zero() {
                return Err(failed(
                    &format!("the peer did not read to the end ({received} bytes read)"),
                    &receipts,
                ));
            }
            peer.set_read_timeout(Some(left())).unwrap();
            match peer.read(&mut buffer) {
                Ok(0) => break,
                Ok(count) => received += count,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => {
                    return Err(failed(
                        &format!("the peer's read failed ({error})"),
                        &receipts,
                    ));
                }
            }
        }
        emit_in("credit", || {
            Record::new(
                Actor::Thread,
                "FinishClose",
                serde_json::json!({ "finished": finished, "peer": received }),
            )
            .recv(Cause::Named("finished".to_owned()))
        });
        let mut lines = vec![header(if planted { "finished-first" } else { "none" })];
        lines.extend(finish_thread());
        for buffer in task {
            lines.extend(buffer);
        }
        if let Some(out) = std::env::var_os("MQTTIUMD_MODEL_TRACE_DIR") {
            let path = std::path::Path::new(&out).join(name);
            std::fs::write(&path, lines.join("\n") + "\n").unwrap();
            eprintln!("trace written to {}", path.display());
        }
        Ok((receipts, lines))
    }

    fn actions(lines: &[String], thread: &str) -> Vec<String> {
        lines[1..]
            .iter()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .filter(|row| row["thread"] == thread)
            .map(|row| row["action"].as_str().unwrap().to_owned())
            .collect()
    }

    fn kinds(receipts: &[Written]) -> Vec<&'static str> {
        receipts
            .iter()
            .map(|receipt| match receipt {
                Written::Complete { .. } => "Complete",
                Written::Failed { .. } => "Failed",
                Written::NotStarted { .. } => "NotStarted",
                Written::Live(live) => live.end.name(),
            })
            .collect()
    }

    #[test]
    fn credit_records_a_trace_of_the_transport_credit_family() {
        let (receipts, lines) = recorded(1, false, "credit.ndjson");
        assert_eq!(kinds(&receipts), ["Complete", "Failed"]);
        assert_eq!(
            actions(&lines, "core"),
            [
                "Submit",
                "Submit",
                "Collect",
                "Collect",
                "Ended",
                "FinishClose"
            ]
        );
        assert_eq!(
            actions(&lines, "task"),
            ["Take", "Start", "End", "Retire", "Seal", "Publish", "Flag"]
        );
    }

    #[test]
    fn credit_records_the_planted_finished_flag_before_the_facts() {
        let (receipts, lines) = recorded(2, true, "credit-finished-first.ndjson");
        assert_eq!(kinds(&receipts), ["Complete", "Failed"]);
        assert_eq!(
            actions(&lines, "task"),
            ["Take", "Start", "Flag", "End", "Retire", "Seal", "Publish"]
        );
    }

    /// A socket that takes the whole write ends nothing: the fixture
    /// gives up at its one deadline and says what it saw.
    #[test]
    fn credit_fixture_gives_up_at_its_deadline() {
        let failure = recorded_with(
            3,
            false,
            "credit-never-ends.ndjson",
            100,
            false,
            Duration::from_secs(2),
        )
        .expect_err("a write the socket took whole does not end the task");
        assert!(
            failure.contains("[\"Complete\", \"Complete\"]"),
            "{failure}"
        );
        assert!(failure.contains("finished false"), "{failure}");
        let _ = finish_thread();
    }

    fn frame_of(session: u64, sequence: u64, len: usize) -> Write {
        let (effect, _) = correlation(sequence).unwrap();
        Write {
            correlation: Some((
                effect,
                ConnectionKey {
                    session: SessionId::new(session),
                    generation: ConnectionGeneration::new(1),
                },
            )),
            bytes: FrameBytes::from(vec![0x30; len]),
            payload: None,
            expiry: None,
            report: WriteReport::Complete,
            live: None,
        }
    }

    fn receipt(connection: &Connection, wake: &Wake, deadline: Instant) -> Written {
        let mut out = Vec::new();
        loop {
            connection.drain_written(&mut out, 8);
            if let Some(written) = out.pop() {
                return written;
            }
            let left = deadline.saturating_duration_since(Instant::now());
            assert!(!left.is_zero(), "no receipt before the deadline");
            wake.wait(left);
        }
    }

    fn handed_until(run: u64, wake: &Wake, deadline: Instant) -> Vec<serde_json::Value> {
        loop {
            let buffers = handed(run);
            if !buffers.is_empty() {
                return buffers
                    .into_iter()
                    .flatten()
                    .map(|line| serde_json::from_str(&line).unwrap())
                    .collect();
            }
            let left = deadline.saturating_duration_since(Instant::now());
            assert!(
                !left.is_zero(),
                "run {run}'s records were never handed over"
            );
            wake.wait(left);
        }
    }

    /// Every frame a record names, as `<epoch>:<owner>:<sequence>@<session>:<generation>`.
    fn named_frames(row: &serde_json::Value) -> Vec<String> {
        let obs = &row["obs"];
        let mut names: Vec<String> = Vec::new();
        for key in ["frame", "frames", "published"] {
            match &obs[key] {
                serde_json::Value::String(name) => names.push(name.clone()),
                serde_json::Value::Array(items) => {
                    for item in items {
                        match item {
                            serde_json::Value::String(name) => names.push(name.clone()),
                            serde_json::Value::Array(pair) => {
                                names.push(pair[0].as_str().unwrap().to_owned());
                            }
                            _ => {}
                        }
                    }
                }
                _ => {}
            }
        }
        names
    }

    /// Two recorded connections on one reactor thread, the second
    /// retired before the first: each run's records are handed over to
    /// that run alone, numbered from 1 on their own.
    #[test]
    fn credit_hands_two_runs_of_one_reactor_over_apart() {
        let wake = Wake::new();
        let clock = system();
        let mut opened: Vec<(Connection, TcpStream)> = Vec::new();
        let (first, second) = loop {
            let (server, peer) = socket_pair();
            let connection = open::spawn_with_wake(server, clock.clone(), wake.clone()).unwrap();
            if let Some(index) = opened
                .iter()
                .position(|(other, _)| other.core.link.same_reactor(&connection.core.link))
            {
                break (opened.swap_remove(index), (connection, peer));
            }
            opened.push((connection, peer));
            assert!(opened.len() <= 256, "no two connections on one reactor");
        };
        for (connection, _) in &opened {
            connection.close();
        }
        let ((a, _a_peer), (b, _b_peer)) = (first, second);
        let (run_a, run_b) = (101, 102);
        a.core.traced.run.store(run_a, Ordering::Relaxed);
        b.core.traced.run.store(run_b, Ordering::Relaxed);
        // The test thread records nothing of either connection.
        begin_thread("core", &[]);
        let deadline = Instant::now() + Duration::from_secs(20);
        a.try_send_outgoing(frame_of(1, 1, 4)).unwrap();
        assert!(matches!(
            receipt(&a, &wake, deadline),
            Written::Complete { .. }
        ));
        b.try_send_outgoing(frame_of(2, 1, 4)).unwrap();
        assert!(matches!(
            receipt(&b, &wake, deadline),
            Written::Complete { .. }
        ));
        b.close();
        let records_b = handed_until(run_b, &wake, deadline);
        a.try_send_outgoing(frame_of(1, 2, 4)).unwrap();
        assert!(matches!(
            receipt(&a, &wake, deadline),
            Written::Complete { .. }
        ));
        a.close();
        let records_a = handed_until(run_a, &wake, deadline);
        let _ = finish_thread();
        for (records, session, run) in [(&records_a, "@1:1", run_a), (&records_b, "@2:1", run_b)] {
            let ords: Vec<u64> = records
                .iter()
                .map(|row| row["ord"].as_u64().unwrap())
                .collect();
            let expected: Vec<u64> = (1..=records.len() as u64).collect();
            assert_eq!(ords, expected, "run {run}: {records:?}");
            for row in records.iter() {
                for name in named_frames(row) {
                    assert!(
                        name.ends_with(session),
                        "run {run} names {name}: {records:?}"
                    );
                }
            }
            let actions: Vec<&str> = records
                .iter()
                .map(|row| row["action"].as_str().unwrap())
                .collect();
            assert!(
                actions.contains(&"Take") && actions.ends_with(&["Flag"]),
                "run {run}: {actions:?}"
            );
        }
        let takes = records_a
            .iter()
            .filter(|row| row["action"] == "Take")
            .count();
        assert_eq!(takes, 2, "run {run_a}: {records_a:?}");
    }
}
