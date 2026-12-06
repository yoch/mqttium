//! The answers of business commands (publications, claims, finishes, their
//! resolutions) and of Will reads share the writer's reply storage
//! (`WRITER_INPUTS`) with the pages of stored work. A command whose answer
//! finds no room must not fence the effect box ahead of the answers whose
//! disposition returns that room.
//!
//! Each case runs on the direct store and on the threaded writer. The
//! reply storage left to business answers is lowered by raising the
//! in-flight limit, whose page share is reserved whole without delivery
//! shards (`page_quota`): the arithmetic of the 4 096-connection profile
//! (512 business answers beside 512 pages) at four answers.
use super::settled_wait::with_settling_store_exchanges;
use super::*;

/// The two writers a case runs on.
#[derive(Clone, Copy, Debug)]
pub(super) enum Mode {
    Direct,
    Threaded,
}

pub(super) fn with_mode(mode: Mode, test: impl FnOnce(&mut Runtime<'_>)) {
    with_exchanges(mode, 128, test);
}

/// `with_mode` whose owner has `max_exchanges` exchange slots.
pub(super) fn with_exchanges(mode: Mode, max_exchanges: u32, test: impl FnOnce(&mut Runtime<'_>)) {
    match mode {
        Mode::Direct => with_settling_store_exchanges(
            Limits::BOUNDED,
            crate::writer::StorageMode::Durable,
            max_exchanges,
            |runtime, _| test(runtime),
        ),
        Mode::Threaded => with_runtime(max_exchanges, |runtime, _| test(runtime)),
    }
}

/// One served round of the coordinator, its deadlines due at `now`.
pub(super) fn round(runtime: &mut Runtime<'_>, now: Instant) {
    runtime.writer_results().unwrap();
    runtime.connections().unwrap();
    runtime.due_deadlines_at(now).unwrap();
    runtime.drain_inputs().unwrap();
    runtime.dispatch().unwrap();
}

/// The business answers the writer's reply storage keeps room for in
/// these cases.
const ROOM: usize = 4;

/// The frames of `kind` (first byte) `client` reads within the patience,
/// the runtime served between reads, until `count` arrived.
fn frames_of(runtime: &mut Runtime<'_>, client: &mut TcpStream, kind: u8, count: usize) -> usize {
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut seen = 0;
    while seen < count && Instant::now() < deadline {
        round(runtime, Instant::now());
        for (first, _) in super::page_admission::received(client) {
            seen += usize::from(first == kind);
        }
        thread::sleep(Duration::from_millis(1));
    }
    seen
}

/// Major B: the reply room of business answers fences its own
/// disposition. In an effect box of sixteen places, with room for four
/// business answers, a publisher's five QoS 1 publications are queued,
/// then sixteen PINGREQs of another connection, before any is served. The
/// four first publications take the room; the fifth one's `Persist` finds
/// none. Their answers come back behind the PINGREQs, whose PINGRESPs fill
/// the box. Each answer then needs a place for its PUBACK. Nothing else is
/// released: the five PUBACKs and the sixteen PINGRESPs must arrive.
fn a_business_answer_without_room_does_not_fence_its_release(mode: Mode) {
    with_mode(mode, |runtime| {
        let renewed = runtime.owner.renew_box(
            &mut runtime._authority,
            NonZeroUsize::new(16).unwrap(),
            NonZeroU32::new(65_536).unwrap(),
        );
        assert!(renewed.is_ok(), "{mode:?}: {renewed:?}");
        runtime.limits.in_flight = WRITER_INPUTS - ROOM;
        assert_eq!(page_quota(runtime.limits.in_flight), WRITER_INPUTS - ROOM);
        let (publisher, mut publisher_client) = connected(runtime, b"room-publisher");
        let (pinger, mut pinger_client) = connected(runtime, b"room-pinger");
        for id in 1..=ROOM as u8 + 1 {
            runtime
                .packet(publisher, 0x32, vec![0, 1, b'r', 0, id, 0, b'v'])
                .unwrap();
        }
        for _ in 0..16 {
            runtime.packet(pinger, 0xc0, Vec::new()).unwrap();
        }
        let pubacks = frames_of(runtime, &mut publisher_client, 0x40, ROOM + 1);
        let pingresps = frames_of(runtime, &mut pinger_client, 0xd0, 16);
        let report = format!(
            "{mode:?}: {pubacks} PUBACKs, {pingresps} PINGRESPs; {} effects in the box, {} in flight, {} deferred; {}",
            runtime.owner.outbox().len(),
            runtime.inflight.len(),
            runtime.deferred_inputs.len(),
            runtime.rest_report()
        );
        assert_eq!(pubacks, ROOM + 1, "{report}");
        assert_eq!(pingresps, 16, "{report}");
    });
}

#[test]
fn direct_a_business_answer_without_room_does_not_fence_its_release() {
    a_business_answer_without_room_does_not_fence_its_release(Mode::Direct);
}

#[test]
fn threaded_a_business_answer_without_room_does_not_fence_its_release() {
    a_business_answer_without_room_does_not_fence_its_release(Mode::Threaded);
}
