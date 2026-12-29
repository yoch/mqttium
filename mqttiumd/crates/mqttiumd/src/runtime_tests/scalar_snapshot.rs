//! The periodic snapshot of a volatile store run by the coordinator (the
//! direct writer) is waited for at its instant while the store is dirty,
//! and not at all while it is clean; so is the look at a limit that refused.
use super::scalar_waits::*;
use super::*;

/// Runs `test` on a coordinator with a direct volatile store that owes a
/// snapshot every second while dirty, in `directory`.
pub(super) fn with_snapshotting_runtime(test: impl FnOnce(&mut Runtime<'_>, &Path)) {
    let directory = Directory::new();
    let events = Events::open(&directory.0.join("events.jsonl")).unwrap();
    let (mut direct, boot) = DirectWriter::open(
        &mqttiumd_store_api::progress::Progress::default(),
        directory.0.join("store.sqlite"),
        events.clone(),
        Hooks::default(),
        Arc::new(AtomicBool::new(false)),
        None,
        false,
        crate::stored_memory::StorageMode::Volatile {
            snapshot_interval: Some(Duration::from_secs(1)),
        },
        crate::writer::limits(crate::writer::STORED_BYTES).into(),
        crate::session_time::ClockStart::DEFAULT,
    )
    .unwrap();
    let mut runtime = direct_runtime(&mut direct, boot, events, 128, 128, Limits::BOUNDED);
    test(&mut runtime, &directory.0);
    for (_, peer) in std::mem::take(&mut runtime.peers) {
        peer.io.close();
    }
}

/// Whether the direct store is dirty.
fn dirty(runtime: &mut Runtime<'_>) -> bool {
    runtime
        .writer
        .direct_mut()
        .store_debug()
        .contains("dirty=true")
}

/// A client whose session outlives its connections, connected.
pub(super) fn open_persistent(
    runtime: &mut Runtime<'_>,
    client: &[u8],
) -> (ConnectionGeneration, TcpStream) {
    let (generation, socket) = peer(runtime);
    let connect = codec::Connect {
        keep_alive: 0,
        expiry: SessionExpiry::Never,
        ..connect_packet(client)
    };
    runtime.connect(generation, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    (generation, socket)
}

/// Clean, the store bounds no wait; one mutation arms the snapshot one
/// interval after the last, taken at that instant and not a nanosecond
/// before; clean again, nothing bounds the wait.
#[test]
fn a_dirty_direct_store_ends_the_wait_at_its_snapshot_and_a_clean_one_never() {
    with_snapshotting_runtime(|runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        rest(runtime, &clock);
        assert!(!dirty(runtime), "a store at rest is dirty");
        assert!(
            !ticked(runtime, clock.now(), "direct_snapshot"),
            "a clean store still needs the tick"
        );
        // A mutation after more than an interval: the pass snapshots it.
        clock.advance(Duration::from_secs(2));
        let _first = open_persistent(runtime, b"snapshot-first");
        assert!(dirty(runtime), "an opened session left the store clean");
        runtime.turn_at(clock.now()).unwrap();
        assert!(!dirty(runtime), "an overdue snapshot was not taken");
        let due = clock.now() + Duration::from_secs(1);
        // Another, at once: owed one interval after that snapshot.
        let _second = open_persistent(runtime, b"snapshot-second");
        assert!(dirty(runtime), "an opened session left the store clean");
        let now = clock.now();
        let until = wait_after(runtime, now);
        assert!(
            matches!(until, Some(Some(until)) if until > now && until <= due),
            "the wait ends at {until:?}, not at the snapshot"
        );
        clock.advance(due - Duration::from_nanos(1) - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        assert!(dirty(runtime), "snapshot taken before its instant");
        clock.advance(Duration::from_nanos(1));
        runtime.turn_at(clock.now()).unwrap();
        assert!(!dirty(runtime), "no snapshot at its instant");
        rest(runtime, &clock);
    });
}

/// A limit of the store that refused bounds the wait until the store is
/// looked at, though nothing is dirty; a limit with room bounds it no more.
#[test]
fn a_limit_that_refused_ends_the_wait_of_a_clean_direct_store() {
    with_snapshotting_runtime(|runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        rest(runtime, &clock);
        runtime.writer.direct_mut().refuse_a_message();
        let due = runtime.writer.refusals_due().expect("a limit refuses");
        let until = wait_after(runtime, clock.now());
        assert!(
            matches!(until, Some(Some(until)) if until <= due),
            "the wait ends at {until:?}, not at the look"
        );
        clock.advance(due - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        assert_eq!(
            runtime.writer.refusals_due(),
            None,
            "no look at its instant"
        );
        rest(runtime, &clock);
    });
}
