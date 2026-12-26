//! The coordinator's own fast counts (`events::LocalTallies`): kept in
//! plain cells, they reach the journal as a shared count does, and none is
//! lost when the run stops before its summary is due.
use super::*;

/// At `--event-level ops`, the CONNACK the coordinator sees written is
/// counted on its own thread (`frame_written`), not written. The run is cancelled as production
/// cancels it, a few milliseconds after the count, long before the summary
/// it owes is due (`COUNTERS_INTERVAL`): the count is in the last
/// `counters` record of the run, once.
#[test]
fn a_coordinator_count_unwritten_when_the_run_stops_reaches_the_last_counters_record() {
    let directory = Directory::new();
    let event_path = directory.0.join("events.jsonl");
    let events = Events::open_at(&event_path, crate::events::Level::Ops).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let mut writer = Writer::spawn_configured_sharded(
        directory.0.join("store.sqlite"),
        events.clone(),
        Hooks::default(),
        cancel.clone(),
        None,
        false,
        crate::writer::StorageMode::Log,
        0,
    )
    .unwrap();
    let (result, counted) = thread::scope(|scope| {
        let client = scope.spawn(|| {
            let mut stream = TcpStream::connect(ready_address(&event_path)).unwrap();
            stream.set_read_timeout(Some(PATIENCE)).unwrap();
            let mut connect = vec![0x10, 16, 0, 4];
            connect.extend_from_slice(b"MQTT");
            connect.extend_from_slice(&[4, 0x02, 0, 60, 0, 4]);
            connect.extend_from_slice(b"tlly");
            stream.write_all(&connect).unwrap();
            let mut connack = [0u8; 4];
            stream.read_exact(&mut connack).unwrap();
            assert_eq!(connack, [0x20, 2, 0, 0], "CONNACK");
            // A QoS 0 PUBLISH on "t", then a PINGREQ: its PINGRESP comes
            // after the coordinator took the PUBLISH.
            stream
                .write_all(&[0x30, 5, 0, 1, b't', b'o', b'k', 0xc0, 0])
                .unwrap();
            let mut pingresp = [0u8; 2];
            stream.read_exact(&mut pingresp).unwrap();
            assert_eq!(pingresp, [0xd0, 0], "PINGRESP");
            let counted = Instant::now();
            cancel.store(true, Ordering::Relaxed);
            counted
        });
        let result = run_inner(
            &"127.0.0.1:0".parse().unwrap(),
            Hooks::default(),
            &events,
            cancel.clone(),
            StoreHandle::Threaded(&mut writer),
            None,
            None,
            Limits::BOUNDED,
            0,
        );
        (result, client.join().unwrap())
    });
    let stopped = Instant::now();
    finish_startup_writer(&mut writer);
    assert!(
        result.is_ok(),
        "the cancelled run failed: {:?}",
        result.err()
    );
    assert!(
        stopped < counted + COUNTERS_INTERVAL,
        "the run stopped after the summary was due: the test shows nothing"
    );
    // The file has every line of the run.
    events.filed_for_test(&event_path);
    let records = counters_records(&directory.0);
    let written: u64 = records
        .iter()
        .filter_map(|counts| counts["frame_written"].as_str())
        .map(|n| n.parse::<u64>().unwrap())
        .sum();
    assert_eq!(written, 1, "the coordinator's count: {records:?}");
    assert!(
        records
            .last()
            .is_some_and(|counts| counts["frame_written"] == "1"),
        "the count is not in the last summary: {records:?}"
    );
}
