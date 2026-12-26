//! The writer driven one step at a time on the test thread
//! (`Writer::stepped`): its start-up and each pass of its loop
//! (`WriterLoop::turn`) are explicit steps, and nothing here waits for a
//! writer that runs on this thread.
use super::*;
use std::sync::atomic::AtomicU64;

static NEXT: AtomicU64 = AtomicU64::new(0);

/// A fresh directory for one stepped writer.
fn directory(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-stepped-{name}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&dir).unwrap();
    dir
}

/// A writer built as `spawn_configured_sharded` builds it, on a durable
/// SQLite store in `dir` with no hooks directory, without its thread.
fn stepped(dir: &Path, require_existing: bool, extra_owners: usize) -> (Writer, WriterStart) {
    let clock = Arc::new(SystemClock::new().unwrap());
    Writer::stepped(
        dir.join("store.sqlite"),
        Events::open(&dir.join("events.jsonl")).unwrap(),
        Hooks::default(),
        Arc::new(AtomicBool::new(false)),
        clock,
        None,
        require_existing,
        StorageMode::Durable,
        extra_owners,
    )
    .unwrap()
}

/// Start-up is three separate steps on one thread: the owner's recovery
/// request, the writer pass that serves it, and the next pass, which
/// publishes the answer. The answer is not visible before that pass.
#[test]
fn a_stepped_writer_starts_one_explicit_step_at_a_time() {
    let dir = directory("start-up");
    let (writer, start) = stepped(&dir, false, 0);
    assert!(
        matches!(writer.boot.try_recv(), Err(TryRecvError::Empty)),
        "no boot before the start-up step"
    );
    let mut writer_loop = start.boot().expect("the store opens");
    let boot = writer.boot.try_recv().expect("the boot is offered");
    assert!(boot.is_ok(), "the store booted");

    // Nothing submitted: the first pass waits on the request lanes.
    assert!(matches!(
        writer_loop.turn(),
        WriterTurn::Wait { stalled: false, .. }
    ));
    writer
        .sender
        .try_send(Request::Recovery(None))
        .unwrap_or_else(|_| panic!("the request lane takes the recovery request"));
    assert!(
        writer_loop.requests.take(),
        "the request signals the writer"
    );
    // The serving pass queues the answer and asks for another pass.
    assert!(matches!(writer_loop.turn(), WriterTurn::Again));
    assert!(
        matches!(writer.receiver.try_recv(), Err(TryRecvError::Empty)),
        "the answer is not published by the pass that served it"
    );
    // The next pass publishes it, then waits.
    assert!(matches!(
        writer_loop.turn(),
        WriterTurn::Wait { stalled: false, .. }
    ));
    assert!(matches!(
        writer.receiver.try_recv(),
        Ok(Response::Recovery(Ok(_)))
    ));
    assert!(writer.wake.take(), "the publication signals the owner");
    drop(writer_loop);
    let _ = std::fs::remove_dir_all(dir);
}

/// A store that cannot be opened ends the start-up as it ends the thread:
/// no loop, and the boot carries the failure.
#[test]
fn a_stepped_writer_reports_a_failed_start_up_through_its_boot() {
    let dir = directory("no-store");
    let (writer, start) = stepped(&dir, true, 2);
    assert!(start.boot().is_none(), "no loop without a store");
    assert!(
        matches!(writer.boot.try_recv(), Ok(Err(_))),
        "the boot carries the failure"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// A booted stepped writer whose first pass found nothing and waits.
fn booted(dir: &Path, extra_owners: usize) -> (Writer, WriterLoop, Boot) {
    let (writer, start) = stepped(dir, false, extra_owners);
    let mut writer_loop = start.boot().expect("the store opens");
    let boot = writer.boot.try_recv().unwrap().unwrap();
    assert!(matches!(
        writer_loop.turn(),
        WriterTurn::Wait { stalled: false, .. }
    ));
    (writer, writer_loop, boot)
}

/// Stop takes two passes: the pass that takes Stop queues `Stopped` and
/// asks for another pass; the next one publishes `Stopped` and only then
/// returns the writer's result.
#[test]
fn the_writer_publishes_stopped_before_it_exits() {
    let dir = directory("two-pass-stop");
    let (writer, mut writer_loop, _boot) = booted(&dir, 0);
    assert!(writer.sender.try_send(Request::Stop).is_ok());
    assert!(writer_loop.requests.take());
    assert!(
        matches!(writer_loop.turn(), WriterTurn::Again),
        "the pass that takes Stop does not exit"
    );
    assert!(
        matches!(writer.receiver.try_recv(), Err(TryRecvError::Empty)),
        "Stopped is not published by the pass that took Stop"
    );
    assert!(
        matches!(writer_loop.turn(), WriterTurn::Exit(Ok(()))),
        "the next pass exits"
    );
    assert!(
        matches!(writer.receiver.try_recv(), Ok(Response::Stopped)),
        "Stopped was published when the writer exited"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// What makes a waiting writer runnable, read on the real `Wake`: an
/// enqueue that does not signal leaves it asleep, the later signal wakes
/// it, and an idle writer without a hooks directory waits for that signal
/// only.
#[test]
fn a_quiet_enqueue_leaves_the_writer_asleep_until_its_kick() {
    let dir = directory("quiet-kick");
    let (writer, start) = stepped(&dir, false, 0);
    let mut writer_loop = start.boot().expect("the store opens");
    let _boot = writer.boot.try_recv().unwrap().unwrap();
    let idle = match writer_loop.turn() {
        WriterTurn::Wait {
            timeout,
            stalled: false,
        } => timeout,
        _ => panic!("an idle writer waits"),
    };
    assert_eq!(idle, writer_loop.idle);
    assert_eq!(idle, None, "no time-out without a hooks directory");
    assert!(!writer_loop.requests.is_pending());

    assert!(
        writer
            .sender
            .try_send_quiet(Request::Recovery(None))
            .is_ok()
    );
    assert!(
        !writer_loop.requests.is_pending(),
        "a quiet enqueue alone leaves the writer asleep"
    );
    writer.sender.wake();
    assert!(
        writer_loop.requests.is_pending(),
        "the kick makes the writer runnable"
    );
    // Consumed on the return from the wait, as `Wake::wait` consumes it.
    assert!(writer_loop.requests.take());
    assert!(matches!(writer_loop.turn(), WriterTurn::Again));
    assert!(matches!(
        writer_loop.turn(),
        WriterTurn::Wait { stalled: false, .. }
    ));
    assert!(matches!(
        writer.receiver.try_recv(),
        Ok(Response::Recovery(Ok(_)))
    ));
    drop(writer_loop);
    let _ = std::fs::remove_dir_all(dir);
}

/// An idle writer whose store owes nothing on a timer (a durable store, a
/// clean volatile one) waits for a request only: no periodic wake-up.
#[test]
fn an_idle_writer_on_a_clean_store_waits_for_a_request_only() {
    let dir = directory("idle-clean");
    let (_writer, mut writer_loop, _boot) = booted(&dir, 0);
    let _ = writer_loop.requests.take();
    assert_eq!(
        writer_loop.turn().wait_bound(),
        Some(None),
        "an idle durable writer wakes on a timer"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// File-polled test controls have no producer to signal the writer: with
/// a hooks directory, an idle writer keeps its 1 ms poll.
#[test]
fn an_idle_writer_with_file_controls_polls_them_every_millisecond() {
    let dir = directory("idle-hooks");
    let hooks = dir.join("hooks");
    std::fs::create_dir(&hooks).unwrap();
    let (writer, start) = Writer::stepped(
        dir.join("store.sqlite"),
        Events::open(&dir.join("events.jsonl")).unwrap(),
        Hooks {
            directory: Some(hooks),
            pause: Vec::new(),
        },
        Arc::new(AtomicBool::new(false)),
        Arc::new(SystemClock::new().unwrap()),
        None,
        false,
        StorageMode::Durable,
        0,
    )
    .unwrap();
    let mut writer_loop = start.boot().expect("the store opens");
    let _boot = writer.boot.try_recv().unwrap().unwrap();
    assert_eq!(
        writer_loop.turn().wait_bound(),
        Some(Some(Duration::from_millis(1)))
    );
    drop(writer_loop);
    let _ = std::fs::remove_dir_all(dir);
}

/// The coordinator's senders gone without a Stop (its `Writer` dropped):
/// the last sender's drop signals the writer, which may wait for a signal
/// only, and its next pass finds the lane ended and exits.
#[test]
fn an_owner_that_drops_its_senders_signals_the_writer_which_exits() {
    let dir = directory("dropped-owner");
    let (writer, mut writer_loop, _boot) = booted(&dir, 0);
    let _ = writer_loop.requests.take();
    drop(writer);
    assert!(
        writer_loop.requests.is_pending(),
        "the owner's last sender went away and left the writer unsignalled"
    );
    assert!(matches!(writer_loop.turn(), WriterTurn::Exit(Ok(()))));
    let _ = std::fs::remove_dir_all(dir);
}

/// The `seq`th operation of `owner`.
fn operation(boot: &Boot, owner: usize, seq: u64) -> OperationId {
    OperationId::new(
        boot.grant.incarnation(),
        boot.grant.epoch(),
        LogicalOwnerId::new(owner as u64),
        OperationSeq::new(seq),
    )
}

/// The request of the command `recipe`, the effect with the number of its
/// operation.
fn persist(recipe: Recipe, payload: Option<SharedBytes>) -> Request {
    let operation = recipe.operation();
    let command = Command {
        recipe: FrozenRecipe::freeze(recipe).unwrap(),
        payload,
        digest: None,
    };
    Request::Effect(OwnedEffect::new(
        EffectId {
            epoch: operation.epoch(),
            owner: operation.owner(),
            sequence: EffectSeq::new(operation.sequence().get()),
        },
        Effect::Persist { command },
    ))
}

/// Opens a session of its own.
fn session_open(operation: OperationId) -> Recipe {
    let client = format!(
        "group-{}-{}",
        operation.owner().get(),
        operation.sequence().get()
    );
    Recipe::SessionLifecycle(SessionLifecycle {
        operation,
        action: SessionAction::OpenWillAt {
            owner: None,
            client_id: SharedBytes::copy_from(client.as_bytes(), MAX_CLIENT).unwrap(),
            expected: None,
            clean_start: true,
            expiry: SessionExpiry::OnDisconnect,
            now: 0,
            will: None,
        },
    })
}

/// A publication to more receivers than the listed kinds hold. A new store has
/// none of its sessions and refuses it.
fn wide_admit(operation: OperationId) -> Request {
    let (publication, message) = wide_message(operation);
    let (incarnation, epoch, owner) = (
        operation.incarnation(),
        operation.epoch(),
        operation.owner(),
    );
    let session = SessionId::new(1);
    let wide = WideAdmit {
        operation,
        request: RequestId::new(incarnation, epoch, owner, RequestSeq::new(1)),
        publication,
        source: Source {
            session,
            session_revision: Revision::new(1),
            packet_id: InboundPacketId::new(1).unwrap(),
            exchange: ExchangeId {
                session,
                generation: ExchangeGeneration::new(1),
            },
        },
        route_revision: Revision::new(1),
        qos: Qos::AtLeastOnce,
        retain: false,
        message,
    };
    persist(Recipe::WideAdmit(wide), Some(one_byte()))
}

/// Runs passes, consuming the signal of each wait as `Wake::wait` does,
/// until one asks for a wait; returns it.
fn until_wait(writer_loop: &mut WriterLoop) -> WriterTurn {
    loop {
        match writer_loop.turn() {
            WriterTurn::Again => {}
            turn @ WriterTurn::Wait { .. } => {
                let _ = writer_loop.requests.take();
                return turn;
            }
            WriterTurn::Exit(result) => panic!("the writer exited: {result:?}"),
        }
    }
}

/// What the writer answered since the last look: `p` a page, `c` a command,
/// `s` its stop.
fn answers(writer: &Writer) -> String {
    let answers = std::iter::from_fn(|| writer.receiver.try_recv().ok());
    answers
        .map(|answer| match answer {
            Response::Work { .. } => 'p',
            Response::Store { .. } => 'c',
            Response::Stopped => 's',
            _ => panic!("an answer that nothing asked for"),
        })
        .collect()
}

/// The request of a page of a session, the `seq`th effect of the coordinator.
fn page(boot: &Boot, seq: u64) -> Request {
    Request::Effect(OwnedEffect::new(
        EffectId {
            epoch: boot.grant.epoch(),
            owner: LogicalOwnerId::new(0),
            sequence: EffectSeq::new(seq),
        },
        Effect::LoadWork {
            session: SessionId::new(1),
            after: None,
            until: None,
            limit: 8,
            bytes: 1024,
        },
    ))
}

/// Many clients come back at once, each with a page of its messages to read. A
/// command that comes after all these pages is in the next commit, and after
/// that commit the pages take the time that it took, one page at least.
#[test]
fn a_command_waits_for_one_page_however_many_were_asked_for_before_it() {
    const PAGES: u64 = 2 * GROUP as u64;
    for shards in [0, 1] {
        let dir = directory("pages");
        let (writer, mut writer_loop, boot) = booted(&dir, shards);
        COMMIT_TAKES.set(Some(Duration::ZERO));
        let send = |request| assert!(writer.sender.try_send(request).is_ok());
        (1_001..=1_000 + PAGES).for_each(|seq| send(page(&boot, seq)));
        // A pass publishes what the one before it answered.
        for seq in 1..=3 {
            send(persist(session_open(operation(&boot, 0, seq)), None));
            assert!(matches!(writer_loop.turn(), WriterTurn::Again));
        }
        assert_eq!(answers(&writer), "cpcp", "{shards} shards");

        // However slow a commit is, the pages after it do not take as long.
        COMMIT_TAKES.set(Some(Duration::from_secs(3600)));
        send(persist(session_open(operation(&boot, 0, 4)), None));
        assert!(matches!(writer_loop.turn(), WriterTurn::Again));
        assert_eq!(writer_loop.pages_time, PAGES_MOST);

        // What no group takes comes after every page asked for before it.
        COMMIT_TAKES.set(Some(Duration::ZERO));
        (2_001..=2_000 + PAGES).for_each(|seq| send(page(&boot, seq)));
        send(persist(session_open(operation(&boot, 0, 5)), None));
        send(Request::Stop);
        while !matches!(writer_loop.turn(), WriterTurn::Exit(Ok(()))) {}
        let last = answers(&writer);
        assert!(last.ends_with("ps"), "{last}");
        assert_eq!(last.matches('p').count() as u64, 2 * PAGES - 2, "{last}");
        COMMIT_TAKES.set(None);
        let _ = std::fs::remove_dir_all(dir);
    }
}

/// A message to many receivers has a commit of its own. It waits for one page,
/// as the others do, and so does what comes behind it.
#[test]
fn a_command_to_many_receivers_waits_for_one_page_too() {
    for shards in [0, 1] {
        let dir = directory("pages-wide");
        let (writer, mut writer_loop, boot) = booted(&dir, shards);
        COMMIT_TAKES.set(Some(Duration::ZERO));
        let send = |request| assert!(writer.sender.try_send(request).is_ok());
        (1_001..=1_008).for_each(|seq| send(page(&boot, seq)));
        send(wide_admit(operation(&boot, 0, 1)));
        send(persist(session_open(operation(&boot, 0, 2)), None));
        // A pass publishes what the one before it answered.
        for _ in 1..=4 {
            assert!(matches!(writer_loop.turn(), WriterTurn::Again));
        }
        assert_eq!(answers(&writer), "pcpcp", "{shards} shards");
        COMMIT_TAKES.set(None);
        let _ = std::fs::remove_dir_all(dir);
    }
}

/// The coordinator's control reply lane is full and one answer more is
/// parked. The owner frees exactly one place and sends nothing: that read
/// signals the writer, whose next pass publishes the parked answer.
#[test]
fn a_parked_control_answer_is_published_once_its_owner_frees_one_place() {
    let dir = directory("parked-control");
    let (writer, mut writer_loop, _boot) = booted(&dir, 0);
    for _ in 0..=CONTROL_QUEUE {
        while writer
            .control_sender
            .try_send(ControlRequest::Barrier)
            .is_err()
        {
            let _ = until_wait(&mut writer_loop);
        }
    }
    let parked = until_wait(&mut writer_loop);
    assert!(
        matches!(parked, WriterTurn::Wait { stalled: true, .. }),
        "the answer beyond the lane's places is parked"
    );
    let _ = writer_loop.requests.take();
    assert!(matches!(
        writer.control_receiver.try_recv(),
        Ok(ControlResponse::Barrier)
    ));
    assert!(
        writer_loop.requests.is_pending(),
        "the place the owner freed did not signal the parked writer"
    );
    let _ = until_wait(&mut writer_loop);
    let mut answers = 1;
    while let Ok(ControlResponse::Barrier) = writer.control_receiver.try_recv() {
        answers += 1;
    }
    assert_eq!(answers, CONTROL_QUEUE + 1, "every barrier answered once");
    let _ = std::fs::remove_dir_all(dir);
}

/// The same on the ordinary reply lane: one answer more than its places
/// is parked; one read by the owner, and no request, publishes it.
#[test]
fn a_parked_answer_is_published_once_its_owner_frees_one_place() {
    let dir = directory("parked-ordinary");
    let (writer, mut writer_loop, _boot) = booted(&dir, 0);
    let client = SharedBytes::copy_from(b"parked", MAX_CLIENT).unwrap();
    let total = 2 * QUEUE as u64 + 1;
    let mut sent = 0;
    let parked = loop {
        while sent < total
            && writer
                .sender
                .try_send(Request::Session {
                    request: sent,
                    client: client.clone(),
                })
                .is_ok()
        {
            sent += 1;
        }
        let turn = until_wait(&mut writer_loop);
        if matches!(turn, WriterTurn::Wait { stalled: true, .. }) || sent == total {
            break turn;
        }
    };
    assert_eq!(sent, total);
    assert!(
        matches!(parked, WriterTurn::Wait { stalled: true, .. }),
        "the answer beyond the lane's places is parked"
    );
    assert!(matches!(
        writer.receiver.try_recv(),
        Ok(Response::Session { .. })
    ));
    assert!(
        writer_loop.requests.is_pending(),
        "the place the owner freed did not signal the parked writer"
    );
    let _ = until_wait(&mut writer_loop);
    let mut answers = 1;
    while let Ok(Response::Session { .. }) = writer.receiver.try_recv() {
        answers += 1;
    }
    assert_eq!(answers, total, "every request answered once");
    let _ = std::fs::remove_dir_all(dir);
}

/// The reverse: the owner's request lane refuses it for want of room, and
/// the writer's pass that takes requests from the lane signals the owner,
/// with no answer published yet.
#[test]
fn a_full_request_lane_signals_its_owner_once_the_writer_takes_from_it() {
    let dir = directory("full-requests");
    let (writer, mut writer_loop, _boot) = booted(&dir, 0);
    let client = SharedBytes::copy_from(b"full", MAX_CLIENT).unwrap();
    let mut sent = 0;
    while writer
        .sender
        .try_send(Request::Session {
            request: sent,
            client: client.clone(),
        })
        .is_ok()
    {
        sent += 1;
    }
    assert_eq!(sent, QUEUE as u64, "the lane refused its owner once full");
    let _ = writer.wake.take();
    let _ = writer_loop.requests.take();
    assert!(matches!(writer_loop.turn(), WriterTurn::Again));
    assert!(
        matches!(writer.receiver.try_recv(), Err(TryRecvError::Empty)),
        "no answer is published by the pass that took the requests"
    );
    assert!(
        writer.wake.is_pending(),
        "the places the writer freed did not signal the refused owner"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// A volatile store with a snapshot interval owes its snapshot only while
/// dirty, at its last snapshot plus the interval: the idle writer waits
/// until then, takes the snapshot when the wait ends on its bound, and,
/// clean again, waits for a request only. Virtual time on this thread.
#[test]
fn a_dirty_volatile_snapshot_is_taken_at_its_deadline_and_a_clean_store_sleeps() {
    let interval = Duration::from_secs(10);
    let clock = crate::mono::Frozen::at(Instant::now());
    let dir = directory("volatile-snapshot");
    let (writer, start) = Writer::stepped(
        dir.join("store.sqlite"),
        Events::open(&dir.join("events.jsonl")).unwrap(),
        Hooks::default(),
        Arc::new(AtomicBool::new(false)),
        Arc::new(SystemClock::new().unwrap()),
        None,
        false,
        StorageMode::Volatile {
            snapshot_interval: Some(interval),
        },
        0,
    )
    .unwrap();
    let mut writer_loop = start.boot().expect("the store opens");
    let boot = writer.boot.try_recv().unwrap().unwrap();
    let snapshots = || {
        std::fs::read_to_string(dir.join("events.jsonl"))
            .unwrap()
            .matches("\"volatile_snapshot_saved\"")
            .count()
    };
    // A fresh store owes its first snapshot an interval after its boot.
    assert_eq!(
        until_wait(&mut writer_loop).wait_bound(),
        Some(Some(interval)),
        "a fresh store's writer waits until its first snapshot is owed"
    );
    clock.advance(interval);
    assert_eq!(
        until_wait(&mut writer_loop).wait_bound(),
        Some(None),
        "a clean volatile store owes nothing on a timer"
    );
    assert_eq!(
        snapshots(),
        1,
        "the first snapshot was taken at its deadline"
    );
    // One write makes the store dirty, 4 s into the next interval.
    clock.advance(Duration::from_secs(4));
    let (incarnation, epoch) = (boot.grant.incarnation(), boot.grant.epoch());
    let owner = LogicalOwnerId::new(0);
    let operation = OperationId::new(incarnation, epoch, owner, OperationSeq::new(1));
    let command = Command {
        recipe: FrozenRecipe::freeze(Recipe::SessionLifecycle(SessionLifecycle {
            operation,
            action: SessionAction::OpenWillAt {
                owner: None,
                client_id: SharedBytes::copy_from(b"dirty", MAX_CLIENT).unwrap(),
                expected: None,
                clean_start: true,
                expiry: SessionExpiry::OnDisconnect,
                now: 0,
                will: None,
            },
        }))
        .unwrap(),
        payload: None,
        digest: None,
    };
    assert!(
        writer
            .sender
            .try_send(Request::Effect(OwnedEffect::new(
                EffectId {
                    epoch,
                    owner,
                    sequence: EffectSeq::new(1),
                },
                Effect::Persist { command },
            )))
            .is_ok()
    );
    assert_eq!(
        until_wait(&mut writer_loop).wait_bound(),
        Some(Some(Duration::from_secs(6))),
        "a dirty store's writer waits until its snapshot is owed"
    );
    assert!(matches!(
        writer.receiver.try_recv(),
        Ok(Response::Store { .. })
    ));
    assert_eq!(snapshots(), 1);
    // The wait ends on its bound: the pass takes the snapshot.
    clock.advance(Duration::from_secs(6));
    assert_eq!(
        until_wait(&mut writer_loop).wait_bound(),
        Some(None),
        "a store clean again owes nothing on a timer"
    );
    assert_eq!(snapshots(), 2, "the snapshot was taken at its deadline");
    drop(writer_loop);
    let _ = std::fs::remove_dir_all(dir);
}

// R3: the writer alone, with two delivery shard lanes, on a real SQLite
// store and no hooks directory, so its groups are the product's.
//
// What it shows: for the schedules below, the members of each group and
// their order are the product's lane selection (shard lanes first,
// round-robin from `shard_rr`, which moves on every pass; then the
// coordinator; the coordinator's reserve when the shard lanes could fill
// the group), and no member's answer is visible to its owner at the last
// point before the store call, after which every answer arrives, in its
// owner's order, with its operation established in the store. What it does
// not show: fairness between owners over time, under any other schedule,
// or with real threads.

use mqttiumd_contract::capacity::{ExchangeSlots, PayloadBytes, ReceiptSlots, References};
use mqttiumd_contract::command::{Command, Costs, FrozenRecipe, PayloadRef, Source};
use mqttiumd_contract::ids::{
    EffectSeq, ExchangeGeneration, ExchangeId, InboundPacketId, LogicalOwnerId, OperationSeq,
    PayloadId, PayloadSeq, PublicationId, PublicationSeq, RequestId, RequestSeq, Revision,
};
use mqttiumd_contract::outcome::{CommitFacts, StoreOutcome};
use mqttiumd_contract::packet::Qos;
use mqttiumd_contract::session::{SessionChange, SessionGuard, SessionLifecycle};
use mqttiumd_contract::wide::{
    MIN_WIDE_TARGETS, WideAdmit, WideMessage, WideTarget, WideTargets, WideWill,
};
use mqttiumd_contract::will::WillSpec;
use std::cell::RefCell;
use std::rc::Rc;

/// When an owner's answer was seen.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Seen {
    /// At the last point before the store call of the group of this index.
    BeforeCommit(usize),
    /// After the pass of this number returned.
    AfterPass(usize),
}

/// An answer an owner received.
#[derive(Clone, Copy, Debug)]
struct Answer {
    /// The observation that saw it; observations are numbered in order.
    event: usize,
    seen: Seen,
    owner: usize,
    operation: OperationId,
    committed: bool,
}

/// Each group's members, owner and operation, in member order.
type Groups = Vec<Vec<(usize, OperationId)>>;

/// Everything the test observed, in one numbering of observations.
#[derive(Clone, Default)]
struct Observed {
    next_event: usize,
    /// The event of each group's pre-commit observation.
    commits: Vec<usize>,
    /// The event of the observation after each pass.
    passes: Vec<usize>,
    formed: Groups,
    answers: Vec<Answer>,
}

impl Observed {
    /// Numbers a new observation and reads every answer the owners can
    /// see now under it.
    fn observe(&mut self, writer: &Writer, shards: &[ShardStoreHandle], seen: Seen) -> usize {
        let event = self.next_event;
        self.next_event += 1;
        let receivers = std::iter::once(&writer.receiver).chain(shards.iter().map(|s| &s.receiver));
        for (owner, receiver) in receivers.enumerate() {
            while let Ok(response) = receiver.try_recv() {
                let Response::Store {
                    operation, reply, ..
                } = response
                else {
                    panic!("owner {owner} received an answer that is not a store answer");
                };
                let committed = matches!(reply, StoreReply::Outcome(StoreOutcome::Committed(_)));
                self.answers.push(Answer {
                    event,
                    seen,
                    owner,
                    operation,
                    committed,
                });
            }
        }
        event
    }

    /// What contradicts "every answer is seen after its own group's
    /// pre-commit observation, once, committed, in its owner's order".
    fn violations(&self, submitted: &[Vec<OperationId>]) -> Vec<String> {
        let mut wrong = Vec::new();
        let mut answers = self.answers.clone();
        answers.sort_by_key(|answer| answer.event);
        for answer in &answers {
            let Answer {
                event,
                seen,
                owner: by,
                operation,
                committed,
            } = *answer;
            let member = self.formed.iter().enumerate().find_map(|(group, members)| {
                members
                    .iter()
                    .find(|(_, op)| *op == operation)
                    .map(|&(owner, _)| (group, owner))
            });
            match member {
                None => wrong.push(format!(
                    "owner {by} saw an answer for {operation:?}, of no group, {seen:?}"
                )),
                Some((group, owner)) if event <= self.commits[group] => wrong.push(format!(
                    "owner {by} saw an answer for {operation:?} of group {group} \
                     (owner {owner}) {seen:?}, event {event}, not after the group's \
                     pre-commit observation, event {}",
                    self.commits[group]
                )),
                Some(_) => {}
            }
            if !committed {
                wrong.push(format!(
                    "owner {by} received {operation:?} {seen:?} as not committed"
                ));
            }
        }
        for (owner, submitted) in submitted.iter().enumerate() {
            let received: Vec<OperationId> = answers
                .iter()
                .filter(|answer| answer.owner == owner)
                .map(|answer| answer.operation)
                .collect();
            if &received != submitted {
                wrong.push(format!(
                    "owner {owner} received {received:?}, submitted {submitted:?}"
                ));
            }
        }
        wrong
    }
}

/// The payload of the messages of `wide_message`.
fn one_byte() -> SharedBytes {
    SharedBytes::copy_from(b"p", 1).unwrap()
}

/// The first message of the owner of `operation`, to one receiver more than
/// the listed kinds hold.
fn wide_message(operation: OperationId) -> (PublicationId, WideMessage) {
    let (incarnation, epoch, owner) = (
        operation.incarnation(),
        operation.epoch(),
        operation.owner(),
    );
    let targets = (2..).take(MIN_WIDE_TARGETS).map(|session| WideTarget {
        session: SessionId::new(session),
        session_revision: Revision::new(1),
        effective_qos: Qos::AtLeastOnce,
        retain: false,
    });
    let message = WideMessage {
        topic: SharedBytes::copy_from(b"a", 1).unwrap(),
        payload: PayloadRef {
            id: PayloadId::new(incarnation, epoch, owner, PayloadSeq::new(1)),
            length: PayloadBytes::new(1),
        },
        costs: Costs {
            payload_bytes: PayloadBytes::new(1),
            references: References::new(MIN_WIDE_TARGETS as u64),
            exchange_slots: ExchangeSlots::ZERO,
            receipt_slots: ReceiptSlots::new(1),
        },
        targets: WideTargets::pack(targets).unwrap(),
    };
    let publication = PublicationId::new(incarnation, epoch, owner, PublicationSeq::new(1));
    (publication, message)
}

/// A stepped writer with two shard lanes and what the test saw of it.
struct GroupRun {
    dir: PathBuf,
    writer: Rc<Writer>,
    shards: Rc<Vec<ShardStoreHandle>>,
    writer_loop: WriterLoop,
    boot: Boot,
    observed: Rc<RefCell<Observed>>,
    /// Each owner's operations, in the order it submitted them.
    submitted: [Vec<OperationId>; 3],
    /// The last pass returned `Wait`: the next one runs on the return from
    /// that wait, which consumes a pending signal, as `Wake::wait` does.
    waiting: bool,
}

impl GroupRun {
    fn new(name: &str, mutant: Option<WriterMutant>) -> Self {
        Self::with_shards(name, mutant, 2)
    }

    fn with_shards(name: &str, mutant: Option<WriterMutant>, shard_lanes: usize) -> Self {
        let dir = directory(name);
        let (mut writer, start) = stepped(&dir, false, shard_lanes);
        let writer_loop = start.boot().expect("the store opens");
        let boot = writer.boot.try_recv().unwrap().unwrap();
        assert_eq!(writer_loop.lanes.len(), 1 + shard_lanes);
        assert_eq!(writer_loop.group, GROUP, "the durable store's group");
        let shards = Rc::new(writer.take_shard_handles());
        let writer = Rc::new(writer);
        let observed: Rc<RefCell<Observed>> = Rc::default();
        let (seam_writer, seam_shards) = (Rc::clone(&writer), Rc::clone(&shards));
        let seam_observed = Rc::clone(&observed);
        BEFORE_GROUP_COMMIT.with(|seam| {
            *seam.borrow_mut() = Some(Box::new(move |members: &[Member]| {
                let mut observed = seam_observed.borrow_mut();
                let index = observed.formed.len();
                observed.formed.push(
                    members
                        .iter()
                        .map(|m| (m.owner_idx, m.command.recipe.get().operation()))
                        .collect(),
                );
                let event = observed.observe(&seam_writer, &seam_shards, Seen::BeforeCommit(index));
                observed.commits.push(event);
            }));
        });
        WRITER_MUTANT.with(|planted| planted.set(mutant));
        Self {
            dir,
            writer,
            shards,
            writer_loop,
            boot,
            observed,
            submitted: Default::default(),
            waiting: false,
        }
    }

    /// The next operation of `owner`.
    fn operation(&self, owner: usize) -> OperationId {
        operation(&self.boot, owner, self.submitted[owner].len() as u64 + 1)
    }

    /// Submits `request`, the command of `operation`, on `owner`'s request
    /// lane.
    fn send(&mut self, owner: usize, operation: OperationId, request: Request) -> OperationId {
        let sent = if owner == 0 {
            self.writer.sender.try_send(request)
        } else {
            self.shards[owner - 1].sender.try_send(request)
        };
        assert!(
            sent.is_ok(),
            "owner {owner}'s request lane takes the request"
        );
        self.submitted[owner].push(operation);
        operation
    }

    /// Submits `count` session opens on `owner`'s request lane.
    fn submit(&mut self, owner: usize, count: usize) -> Vec<OperationId> {
        let mut operations = Vec::with_capacity(count);
        for _ in 0..count {
            let operation = self.operation(owner);
            let open = persist(session_open(operation), None);
            operations.push(self.send(owner, operation, open));
        }
        operations
    }

    /// Submits `wide_admit` from the coordinator.
    fn submit_wide(&mut self) -> OperationId {
        let operation = self.operation(0);
        self.send(0, operation, wide_admit(operation))
    }

    /// One writer pass, then the answers the owners can see after it. A
    /// signal is consumed only on the return from a wait, never between
    /// two passes that asked for no wait.
    fn turn(&mut self) -> WriterTurn {
        if self.waiting {
            self.writer_loop.requests.take();
        }
        let turn = self.writer_loop.turn();
        // What the thread's loop does after each pass.
        self.writer_loop.announce_cancel();
        self.waiting = matches!(turn, WriterTurn::Wait { .. });
        let mut observed = self.observed.borrow_mut();
        let pass = observed.passes.len() + 1;
        let event = observed.observe(&self.writer, &self.shards, Seen::AfterPass(pass));
        observed.passes.push(event);
        turn
    }

    /// Whether each operation of `group` is established as committed.
    fn established(&self, group: usize) -> Vec<String> {
        let mut wrong = Vec::new();
        for &(_, operation) in &self.observed.borrow().formed[group] {
            match self.writer_loop.store.established(operation) {
                Ok(Some(StoreOutcome::Committed(_))) => {}
                other => wrong.push(format!(
                    "{operation:?} of group {group} is not established: {other:?}"
                )),
            }
        }
        wrong
    }

    fn answer_violations(&self) -> Vec<String> {
        self.observed.borrow().violations(&self.submitted)
    }
}

impl Drop for GroupRun {
    fn drop(&mut self) {
        BEFORE_GROUP_COMMIT.with(|seam| seam.borrow_mut().take());
        WRITER_MUTANT.with(|planted| planted.set(None));
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Two nonempty groups on consecutive passes. The first, at `shard_rr`
/// 0, takes shard 0, shard 1, shard 0, then the coordinator's three
/// requests, although the coordinator submitted first; the second pass
/// starts the shards at shard 1. Returns what contradicts the expected
/// schedule and answers.
fn two_groups_and_their_answers(mutant: Option<WriterMutant>) -> Vec<String> {
    let mut run = GroupRun::new("r3-rotation", mutant);
    let mut wrong = Vec::new();
    assert_eq!(run.writer_loop.shard_rr, 0, "no pass ran yet");
    let c = run.submit(0, 3);
    let a = run.submit(1, 2);
    let b = run.submit(2, 1);
    assert!(matches!(run.turn(), WriterTurn::Again));
    assert_eq!(run.writer_loop.shard_rr, 1, "the pass moved the rotation");
    wrong.extend(run.established(0));
    // Submitted before the pass that publishes the first group's answers.
    let c2 = run.submit(0, 1);
    let a2 = run.submit(1, 1);
    let b2 = run.submit(2, 1);
    assert!(matches!(run.turn(), WriterTurn::Again));
    wrong.extend(run.established(1));
    assert!(matches!(
        run.turn(),
        WriterTurn::Wait { stalled: false, .. }
    ));
    let expected = vec![
        vec![
            (1, a[0]),
            (2, b[0]),
            (1, a[1]),
            (0, c[0]),
            (0, c[1]),
            (0, c[2]),
        ],
        vec![(2, b2[0]), (1, a2[0]), (0, c2[0])],
    ];
    if run.observed.borrow().formed != expected {
        wrong.push(format!(
            "groups {:?}, expected {expected:?}",
            run.observed.borrow().formed
        ));
    }
    wrong.extend(run.answer_violations());
    wrong
}

#[test]
fn r3_a_group_takes_the_shards_in_rotation_and_answers_only_after_its_commit() {
    let wrong = two_groups_and_their_answers(None);
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The planted defect publishes the first member's answer before the
/// commit: the scenario above must see it.
#[test]
fn r3_sees_an_answer_published_before_its_commit() {
    let wrong = two_groups_and_their_answers(Some(WriterMutant::AnswerBeforeCommit));
    eprintln!("AnswerBeforeCommit: {wrong:#?}");
    assert!(
        wrong
            .iter()
            .any(|w| w.contains("of group 0 (owner 1) BeforeCommit(0)")),
        "the early answer of the first member was not seen: {wrong:#?}"
    );
}

/// A publication to more receivers than the listed kinds hold takes long. It
/// joins no group: what came before it is committed and its answers leave,
/// the next pass commits the publication alone, and the one after that what
/// came behind it.
#[test]
fn a_wide_commit_is_alone() {
    for shard_lanes in [0, 2] {
        let mut run = GroupRun::with_shards("wide-alone", None, shard_lanes);
        let mut first = Vec::new();
        for shard in 1..=shard_lanes {
            first.push((shard, run.submit(shard, 1)[0]));
        }
        first.extend(run.submit(0, 2).into_iter().map(|before| (0, before)));
        let wide = run.submit_wide();
        let mut second: Vec<_> = run
            .submit(0, 2)
            .into_iter()
            .map(|after| (0, after))
            .collect();
        assert!(matches!(run.turn(), WriterTurn::Again));
        // A shard that keeps sending does not hold the publication back.
        for shard in (1..=shard_lanes).rev() {
            second.insert(0, (shard, run.submit(shard, 1)[0]));
        }
        assert!(matches!(run.turn(), WriterTurn::Again));
        assert!(matches!(run.turn(), WriterTurn::Again));
        assert!(matches!(
            run.turn(),
            WriterTurn::Wait { stalled: false, .. }
        ));
        let observed = run.observed.borrow();
        let mut groups = observed.formed.clone();
        // Which shard goes first is the rotation's, not this test's.
        groups.iter_mut().for_each(|group| group.sort_unstable());
        second.sort_unstable();
        first.sort_unstable();
        assert_eq!(groups, [first.clone(), second.clone()], "{shard_lanes}");
        for answer in &observed.answers {
            let of =
                |group: &[(usize, OperationId)]| group.contains(&(answer.owner, answer.operation));
            // It leaves at the start of the pass that follows its commit: that
            // of the publication, before the next group is committed.
            let seen = if of(&first) {
                Seen::AfterPass(2)
            } else if answer.operation == wide {
                Seen::BeforeCommit(1)
            } else {
                assert!(of(&second), "{answer:?}");
                Seen::AfterPass(4)
            };
            assert_eq!(answer.seen, seen, "{answer:?}");
        }
        assert_eq!(observed.answers.len(), first.len() + 1 + second.len());
    }
}

/// Both shard lanes could fill the group alone and the coordinator queued
/// more than its reserve: the group takes the shard budget from the
/// shards, alternating, then exactly the reserve from the coordinator;
/// the next pass takes the rest, starting at the other shard. Returns the
/// run, its two groups checked.
fn saturated_shard_lanes() -> GroupRun {
    let mut run = GroupRun::new("r3-reserve", None);
    let group = run.writer_loop.group;
    // The writer's split of a group between shard lanes and coordinator.
    let reserve = (group / 8).clamp(8, 64).min(group);
    let budget = group - reserve;
    assert!(reserve >= 8 && budget > 0 && budget.is_multiple_of(2));
    let c = run.submit(0, reserve + 2);
    let a = run.submit(1, budget);
    let b = run.submit(2, budget);
    assert!(matches!(run.turn(), WriterTurn::Again));
    assert!(matches!(run.turn(), WriterTurn::Again));
    assert!(matches!(
        run.turn(),
        WriterTurn::Wait { stalled: false, .. }
    ));
    let half = budget / 2;
    let mut first: Vec<(usize, OperationId)> =
        (0..half).flat_map(|i| [(1, a[i]), (2, b[i])]).collect();
    first.extend(c[..reserve].iter().map(|&op| (0, op)));
    let mut second: Vec<(usize, OperationId)> = (half..budget)
        .flat_map(|i| [(2, b[i]), (1, a[i])])
        .collect();
    second.extend(c[reserve..].iter().map(|&op| (0, op)));
    let formed = run.observed.borrow().formed.clone();
    assert_eq!(formed.len(), 2, "two groups");
    assert_eq!(formed[0].len(), group, "the first group is full");
    assert_eq!(formed[0], first, "shard budget, then the reserve");
    assert_eq!(formed[1], second, "the rest, from the other shard");
    run
}

#[test]
fn r3_saturated_shard_lanes_leave_the_coordinator_its_reserve() {
    let run = saturated_shard_lanes();
    let mut wrong = run.established(0);
    wrong.extend(run.established(1));
    wrong.extend(run.answer_violations());
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The oracle refuses an answer seen between passes before its own
/// group's commit. The record of the run above is altered: the first
/// answer of group two, with its owner's group-one answers before it, is
/// moved to the observation after pass 1, so every answer is still
/// unique, committed and in its owner's order, and only its timing is
/// wrong.
#[test]
fn r3_oracle_refuses_an_answer_seen_between_passes_before_its_commit() {
    let run = saturated_shard_lanes();
    let observed = run.observed.borrow().clone();
    assert!(
        observed.violations(&run.submitted).is_empty(),
        "the record as observed is accepted"
    );
    let mut forged = observed.clone();
    forged.answers.sort_by_key(|answer| answer.event);
    let second: Vec<OperationId> = forged.formed[1].iter().map(|&(_, op)| op).collect();
    let early = forged
        .answers
        .iter()
        .position(|answer| second.contains(&answer.operation))
        .expect("group two was answered");
    let (owner, operation) = (forged.answers[early].owner, forged.answers[early].operation);
    let after_first_pass = forged.passes[0];
    assert!(after_first_pass < forged.commits[1]);
    for (index, answer) in forged.answers.iter_mut().enumerate() {
        if answer.owner == owner && index <= early {
            answer.event = after_first_pass;
            answer.seen = Seen::AfterPass(1);
        }
    }
    let wrong = forged.violations(&run.submitted);
    eprintln!("forged: {wrong:#?}");
    assert_eq!(wrong.len(), 1, "only the timing is wrong: {wrong:#?}");
    assert!(
        wrong[0].contains(&format!("{operation:?} of group 1"))
            && wrong[0].contains("AfterPass(1)"),
        "{wrong:#?}"
    );
}

/// A signal raised between two passes that asked for no wait stays
/// pending until the writer's next wait, which therefore returns at once.
#[test]
fn r3_a_kick_between_two_ready_passes_survives_until_the_first_wait() {
    let mut run = GroupRun::new("r3-kick", None);
    assert!(matches!(
        run.turn(),
        WriterTurn::Wait { stalled: false, .. }
    ));
    run.submit(0, 1);
    assert!(matches!(run.turn(), WriterTurn::Again));
    assert!(
        !run.writer_loop.requests.is_pending(),
        "the return from the wait consumed the submission's signal"
    );
    run.writer.sender.wake();
    assert!(matches!(
        run.turn(),
        WriterTurn::Wait { stalled: false, .. }
    ));
    assert!(
        run.writer_loop.requests.is_pending(),
        "the kick is still pending at the first wait"
    );
    assert!(run.answer_violations().is_empty());
}

/// A writer that sets the run's cancel flag on a failure of its own (here
/// its journal refuses a store result) signals the coordinator in the pass
/// that set it: the coordinator may be waiting with no time bound, and
/// reads the flag only once awake.
#[test]
fn a_cancel_the_writer_sets_signals_the_coordinator() {
    let mut run = GroupRun::new("writer-cancel", None);
    assert!(matches!(
        run.turn(),
        WriterTurn::Wait { stalled: false, .. }
    ));
    run.writer_loop
        .events
        .fail_next_write_for_test("store_result");
    run.submit(0, 1);
    let _ = run.writer.wake.take();
    assert!(matches!(run.turn(), WriterTurn::Again));
    assert!(
        run.writer_loop.cancel.load(Ordering::SeqCst),
        "the refused journal record cancelled the run"
    );
    assert!(
        run.writer.wake.is_pending(),
        "the writer cancelled the run and left the coordinator unsignalled"
    );
}

// R3's trace of the family `group-commit` (MGroupCommit): one group of the
// writer with two shard lanes, recorded on this thread. The coordinator
// submits C (client gc-c) and D, a second open of client gc-a; shard 1
// submits A (gc-a) and the same command again; shard 2 submits B (gc-b).
// At `shard_rr` 0 the writer forms A, B, A, C, D: the third member presents
// the first one's operation again and is recognised, the fifth is refused
// (gc-a is open by then) and rolled back to its savepoint. The next pass
// publishes the answers; each owner reads its lane; the writer is dropped
// and the store read from its file.

/// One owner's request of a fresh open of `client`, effect `seq` of lane
/// `owner`.
#[cfg(feature = "model-trace")]
fn traced_open(
    boot: &Boot,
    owner: usize,
    seq: u64,
    op_seq: u64,
    client: &str,
) -> (Request, EffectId, OperationId) {
    let (incarnation, epoch) = (boot.grant.incarnation(), boot.grant.epoch());
    let owner_id = LogicalOwnerId::new(owner as u64);
    let operation = OperationId::new(incarnation, epoch, owner_id, OperationSeq::new(op_seq));
    let command = Command {
        recipe: FrozenRecipe::freeze(Recipe::SessionLifecycle(SessionLifecycle {
            operation,
            action: SessionAction::OpenWillAt {
                owner: None,
                client_id: SharedBytes::copy_from(client.as_bytes(), MAX_CLIENT).unwrap(),
                expected: None,
                clean_start: true,
                expiry: SessionExpiry::OnDisconnect,
                now: 0,
                will: None,
            },
        }))
        .unwrap(),
        payload: None,
        digest: None,
    };
    let effect = EffectId {
        epoch,
        owner: owner_id,
        sequence: EffectSeq::new(seq),
    };
    let request = Request::Effect(OwnedEffect::new(effect, Effect::Persist { command }));
    (request, effect, operation)
}

/// The actor of owner lane `lane`.
#[cfg(feature = "model-trace")]
fn owner_actor(lane: usize) -> crate::model_trace::Actor {
    if lane == 0 {
        crate::model_trace::Actor::Coord
    } else {
        crate::model_trace::Actor::Shard(lane as u64)
    }
}

/// A record of owner lane `lane` (`Submit` or `Received`, `Shard...` for a
/// shard).
#[cfg(feature = "model-trace")]
fn owner_record(
    lane: usize,
    coord: &'static str,
    shard: &'static str,
    obs: serde_json::Value,
) -> crate::model_trace::Record {
    if lane == 0 {
        crate::model_trace::Record::new(owner_actor(lane), coord, obs)
    } else {
        crate::model_trace::Record::new(owner_actor(lane), shard, obs).shard(lane as u64)
    }
}

/// Each owner reads its lane, the coordinator first; each answer read is
/// recorded. Returns `(lane, operation, reply)` of each.
#[cfg(feature = "model-trace")]
fn traced_receive(
    writer: &Writer,
    shards: &[ShardStoreHandle],
) -> Vec<(usize, OperationId, &'static str)> {
    let mut read = Vec::new();
    let receivers = std::iter::once(&writer.receiver).chain(shards.iter().map(|s| &s.receiver));
    for (lane, receiver) in receivers.enumerate() {
        while let Ok(response) = receiver.try_recv() {
            let Response::Store {
                effect,
                operation,
                reply,
                ..
            } = response
            else {
                panic!("owner {lane} received an answer that is not a store answer");
            };
            let said = trace_store_reply(&reply);
            crate::model_trace::emit(|| {
                Some(owner_record(
                    lane,
                    "Received",
                    "ShardReceived",
                    json!({
                        "effect": crate::model_trace::effect(effect),
                        "op": crate::model_trace::operation(operation),
                        "reply": said,
                    }),
                ))
            });
            read.push((lane, operation, said));
        }
    }
    read
}

/// The header of a trace of the family `group-commit` recorded from R3.
#[cfg(feature = "model-trace")]
fn group_trace_header(planted: &str) -> String {
    json!({
        "schema": crate::model_trace::SCHEMA,
        "family": "group-commit",
        "scope": {
            "shards": [1, 2],
            "lanes": [0, 1, 2],
            "clients": ["gc-a", "gc-b", "gc-c"],
            "store": "sqlite",
            "group": GROUP,
            "replay": "r3-group-commit-trace",
            "planted": planted,
            "from": "the stepped writer booted on a fresh store, no pass ran",
            "to": "every answer received, the store read from its file",
            "order": "one thread: emission order",
        },
    })
    .to_string()
}

/// Runs R3's traced group with `mutant`, recording, and returns the
/// answers the owners read and the trace's lines; writes them to
/// `MQTTIUMD_MODEL_TRACE_DIR/<name>` when that is set.
#[cfg(feature = "model-trace")]
fn r3_recorded(
    mutant: Option<WriterMutant>,
    planted: &str,
    name: &str,
) -> (Vec<(usize, OperationId, &'static str)>, Vec<String>) {
    let dir = directory("r3-group-trace");
    let (mut writer, start) = stepped(&dir, false, 2);
    let mut writer_loop = start.boot().expect("the store opens");
    let boot = writer.boot.try_recv().unwrap().unwrap();
    assert_eq!(writer_loop.lanes.len(), 3, "the coordinator and two shards");
    assert_eq!(writer_loop.shard_rr, 0, "no pass ran yet");
    let shards = writer.take_shard_handles();
    WRITER_MUTANT.with(|planted| planted.set(mutant));
    crate::model_trace::begin_family("group-commit");
    // (lane, effect sequence, operation sequence, client), in submission order.
    let submissions = [
        (0, 1, 1, "gc-c"),
        (0, 2, 2, "gc-a"),
        (1, 1, 1, "gc-a"),
        (1, 2, 1, "gc-a"),
        (2, 1, 1, "gc-b"),
    ];
    for (lane, seq, op_seq, client) in submissions {
        let (request, effect, operation) = traced_open(&boot, lane, seq, op_seq, client);
        let sent = if lane == 0 {
            writer.sender.try_send(request)
        } else {
            shards[lane - 1].sender.try_send(request)
        };
        assert!(sent.is_ok(), "lane {lane} takes the request");
        crate::model_trace::emit(|| {
            Some(owner_record(
                lane,
                "Submit",
                "ShardSubmit",
                json!({
                    "effect": crate::model_trace::effect(effect),
                    "op": crate::model_trace::operation(operation),
                    "client": client,
                }),
            ))
        });
    }
    let mut read = Vec::new();
    // The pass that forms and commits the group, then the one that
    // publishes its answers; each owner reads its lane after each.
    assert!(writer_loop.requests.take());
    assert!(matches!(writer_loop.turn(), WriterTurn::Again));
    read.extend(traced_receive(&writer, &shards));
    assert!(matches!(
        writer_loop.turn(),
        WriterTurn::Wait { stalled: false, .. }
    ));
    read.extend(traced_receive(&writer, &shards));
    WRITER_MUTANT.with(|planted| planted.set(None));
    // The writer is gone; the store is read from its file on a connection
    // of its own.
    drop(writer_loop);
    let state = mqttiumd_store_sqlite::SqliteStore::inspect(&dir.join("store.sqlite"))
        .expect("the store reads back");
    let mut decisions: Vec<serde_json::Value> = state
        .operations
        .iter()
        .map(|(operation, record)| {
            let decision = match record.decision {
                mqttiumd_store_api::Decision::Committed(_) => "committed",
                mqttiumd_store_api::Decision::Rejected(_) => "rejected",
            };
            // The client its stored recipe opens, decoded from the receipt.
            let client = match Recipe::decode_canonical(&record.recipe, 0, 0) {
                Ok(Recipe::SessionLifecycle(SessionLifecycle {
                    action: SessionAction::OpenWillAt { client_id, .. },
                    ..
                })) => String::from_utf8_lossy(client_id.as_slice()).into_owned(),
                _ => "none".to_owned(),
            };
            json!([crate::model_trace::operation(*operation), decision, client])
        })
        .collect();
    decisions.extend(
        state
            .fences
            .iter()
            .map(|operation| json!([crate::model_trace::operation(*operation), "fenced", "none"])),
    );
    let obs = json!({
        "decisions": decisions,
        "sessions": trace_store_bindings(&state),
        "incarnation": crate::model_trace::incarnation(state.ledger.incarnation().get()),
        "epoch": state.ledger.last_opened().get(),
    });
    crate::model_trace::emit(|| {
        Some(crate::model_trace::Record::new(
            crate::model_trace::Actor::Store,
            "Reopened",
            obs,
        ))
    });
    let mut lines = vec![group_trace_header(planted)];
    lines.extend(crate::model_trace::finish());
    if let Some(out) = std::env::var_os("MQTTIUMD_MODEL_TRACE_DIR") {
        let path = std::path::Path::new(&out).join(name);
        std::fs::write(&path, lines.join("\n") + "\n").unwrap();
        eprintln!("trace written to {}", path.display());
    }
    drop(writer);
    let _ = std::fs::remove_dir_all(dir);
    (read, lines)
}

#[cfg(feature = "model-trace")]
#[test]
fn r3_records_a_trace_of_the_group_commit_family() {
    let (read, lines) = r3_recorded(None, "none", "r3.ndjson");
    let said: Vec<(usize, &str)> = read.iter().map(|&(lane, _, said)| (lane, said)).collect();
    assert_eq!(
        said,
        [
            (0, "committed"),
            (0, "rejected"),
            (1, "committed"),
            (1, "committed"),
            (2, "committed"),
        ],
        "C committed, D refused, A committed twice, B committed"
    );
    assert!(lines.last().unwrap().contains("\"Reopened\""));
}

/// The planted defect publishes the first member's answer before the
/// commit, recorded: the checker must refuse it.
#[cfg(feature = "model-trace")]
#[test]
fn r3_records_the_trace_of_an_answer_published_before_its_commit() {
    let (read, _lines) = r3_recorded(
        Some(WriterMutant::AnswerBeforeCommit),
        "answer-before-commit",
        "r3-answer-before-commit.ndjson",
    );
    assert_eq!(
        read.iter()
            .filter(|&&(lane, _, said)| lane == 1 && said == "unknown")
            .count(),
        1,
        "shard 1 read A's early unknown answer"
    );
}

/// A lifecycle open on the coordinator's control lane, operation and
/// effect `seq` of a fresh client `client`.
fn lifecycle_open(boot: &Boot, seq: u64, client: &[u8]) -> ControlRequest {
    lifecycle_open_with(boot, seq, client, None)
}

/// The same open, with a Will or without.
fn lifecycle_open_with(
    boot: &Boot,
    seq: u64,
    client: &[u8],
    will: Option<WillSpec>,
) -> ControlRequest {
    let action = SessionAction::OpenWillAt {
        owner: None,
        client_id: SharedBytes::copy_from(client, MAX_CLIENT).unwrap(),
        expected: None,
        clean_start: true,
        expiry: SessionExpiry::OnDisconnect,
        now: 0,
        will,
    };
    lifecycle(boot, seq, action)
}

/// A session command, as the owner sends it.
fn lifecycle(boot: &Boot, seq: u64, action: SessionAction) -> ControlRequest {
    let (incarnation, epoch) = (boot.grant.incarnation(), boot.grant.epoch());
    let owner = LogicalOwnerId::new(0);
    let operation = OperationId::new(incarnation, epoch, owner, OperationSeq::new(seq));
    let command = Command {
        recipe: FrozenRecipe::freeze(Recipe::SessionLifecycle(SessionLifecycle {
            operation,
            action,
        }))
        .unwrap(),
        payload: None,
        digest: None,
    };
    ControlRequest::Lifecycle(
        OwnedEffect::new(
            EffectId {
                epoch,
                owner,
                sequence: EffectSeq::new(seq),
            },
            Effect::Persist { command },
        ),
        crate::writer::ReplyPermit::none(),
    )
}

/// Every CONNECT asks whether its client still has a Will. Such a question
/// between two session commands leaves them in one commit, and its answer
/// follows that commit: it sees the Will that a command before it installed,
/// and no more the one that a command behind it removed.
#[test]
fn a_question_about_a_will_does_not_divide_the_commit_of_the_session_commands() {
    let dir = directory("will-question");
    let (writer, mut writer_loop, boot) = booted(&dir, 0);
    assert!(writer_loop.group > 1, "lifecycle commands form groups");
    let will = WillSpec {
        retain: false,
        qos: Qos::AtLeastOnce,
        topic: SharedBytes::copy_from(b"status", MAX_TOPIC).unwrap(),
        payload: SharedBytes::copy_from(b"gone", MAX_PAYLOAD).unwrap(),
    };
    let question = |connection, client: &[u8]| ControlRequest::WillBarrier {
        connection: ConnectionGeneration::new(connection),
        client: SharedBytes::copy_from(client, MAX_CLIENT).unwrap(),
    };
    let first = std::cell::Cell::new(None);
    let mut answers = |requests: Vec<ControlRequest>| -> Vec<_> {
        for request in requests {
            assert!(writer.control_sender.try_send(request).is_ok());
        }
        let _ = until_wait(&mut writer_loop);
        let answer = |reply: ControlResponse| match reply {
            ControlResponse::Lifecycle {
                operation,
                reply: StoreReply::Outcome(StoreOutcome::Committed(facts)),
                ..
            } => {
                if let CommitFacts::SessionLifecycle(SessionChange::Opened { session, .. }) = facts
                {
                    first.set(first.get().or(Some(SessionGuard {
                        session,
                        opened_by: Some(operation),
                    })));
                }
                ("done", operation.sequence().get(), None)
            }
            ControlResponse::WillBarrier { connection, result } => {
                ("asked", connection.get(), result.ok())
            }
            _ => panic!("an answer to none of the requests"),
        };
        writer.control_receiver.try_iter().map(answer).collect()
    };
    assert_eq!(
        answers(vec![
            lifecycle_open_with(&boot, 1, b"with-will", Some(will)),
            question(11, b"with-will"),
            lifecycle_open(&boot, 2, b"second"),
            question(12, b"second"),
            lifecycle_open(&boot, 3, b"third"),
        ]),
        [
            ("done", 1, None),
            ("done", 2, None),
            ("done", 3, None),
            ("asked", 11, Some(true)),
            ("asked", 12, Some(false)),
        ]
    );
    // The end of the client's last session, which publishes no Will, comes
    // behind the question of its next CONNECT.
    let end = SessionAction::EndWill {
        guard: first.get().expect("the first open"),
        expiry: SessionExpiry::OnDisconnect,
        observed_at: 0,
        publish: false,
    };
    assert_eq!(
        answers(vec![
            lifecycle_open(&boot, 4, b"fourth"),
            question(13, b"with-will"),
            lifecycle(&boot, 5, end),
        ]),
        [
            ("done", 4, None),
            ("done", 5, None),
            ("asked", 13, Some(false)),
        ]
    );
    assert_eq!(groups(&dir), [3, 2], "one commit for each group");
    drop(writer_loop);
    let _ = std::fs::remove_dir_all(dir);
}

/// The number of commands of each commit, from the events of the writer.
fn groups(dir: &Path) -> Vec<u64> {
    std::fs::read_to_string(dir.join("events.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .filter(|row| row["kind"] == "store_group")
        .map(|row| row["details"]["commands"].as_u64().unwrap())
        .collect()
}

/// The commits that the store of `dir` wrote to its write-ahead log. The last
/// frame of a commit holds the size of the database after it, the others zero;
/// a frame of an earlier log does not carry the salts of the header.
fn commits(dir: &Path) -> usize {
    const HEADER: usize = 32;
    const FRAME: usize = 24;
    let log = std::fs::read(dir.join("store.sqlite-wal")).unwrap();
    let page = u32::from_be_bytes(log[8..12].try_into().unwrap()) as usize;
    (log[HEADER..].chunks_exact(FRAME + page))
        .filter(|frame| frame[8..16] == log[16..24] && frame[4..8] != [0; 4])
        .count()
}

/// A command of the ordinary lane, in the place of a message.
fn ordinary(boot: &Boot, seq: u64) -> Request {
    match lifecycle_open(boot, seq, format!("ordinary-{seq}").as_bytes()) {
        ControlRequest::Lifecycle(effect, _) => Request::Effect(effect),
        _ => unreachable!("a session command"),
    }
}

/// Queues the ordinary commands `ordinaries`, then the openings `opens` and
/// a question about the Will of the first of them.
fn one_pass(
    writer: &Writer,
    boot: &Boot,
    ordinaries: std::ops::RangeInclusive<u64>,
    opens: std::ops::RangeInclusive<u64>,
) {
    let client = |seq: &u64| format!("session-{seq}");
    let first = client(opens.start());
    for seq in ordinaries {
        assert!(writer.sender.try_send(ordinary(boot, seq)).is_ok());
    }
    for seq in opens {
        let open = lifecycle_open(boot, seq, client(&seq).as_bytes());
        assert!(writer.control_sender.try_send(open).is_ok());
    }
    let question = ControlRequest::WillBarrier {
        connection: ConnectionGeneration::new(1),
        client: SharedBytes::copy_from(first.as_bytes(), MAX_CLIENT).unwrap(),
    };
    assert!(writer.control_sender.try_send(question).is_ok());
}

/// Commands in the order of their answers, each with whether it is committed.
type Answered = Vec<(u64, bool)>;

/// The answers that the owner reads on both lanes: those to the session
/// commands, those to the others, and the number of questions answered.
fn both_lanes(writer: &Writer) -> (Answered, Answered, usize) {
    let committed = |operation: OperationId, reply: StoreReply| {
        let done = match reply {
            StoreReply::Outcome(StoreOutcome::Committed(_)) => true,
            StoreReply::Outcome(StoreOutcome::PendingOrUnknown) => false,
            other => panic!("{other:?}"),
        };
        (operation.sequence().get(), done)
    };
    let mut questions = 0;
    let mut sessions = Vec::new();
    for answer in writer.control_receiver.try_iter() {
        match answer {
            ControlResponse::Lifecycle {
                operation, reply, ..
            } => {
                assert_eq!(questions, 0, "a question answered before its commit");
                sessions.push(committed(operation, reply));
            }
            ControlResponse::WillBarrier { result, .. } => {
                assert_eq!(result.ok(), Some(false));
                questions += 1;
            }
            _ => panic!("an answer to none of the requests"),
        }
    }
    let ordinaries = std::iter::from_fn(|| writer.receiver.try_recv().ok())
        .map(|answer| match answer {
            Response::Store {
                operation, reply, ..
            } => committed(operation, reply),
            _ => panic!("an answer to none of the requests"),
        })
        .collect();
    (sessions, ordinaries, questions)
}

/// Each of `commands` with the same answer.
fn all(commands: std::ops::RangeInclusive<u64>, committed: bool) -> Vec<(u64, bool)> {
    commands.map(|seq| (seq, committed)).collect()
}

/// What the owner sent on its two lanes since the last pass costs one commit.
#[test]
fn the_session_commands_and_the_ordinary_ones_are_in_one_commit() {
    let dir = directory("one-commit");
    let (writer, mut writer_loop, boot) = booted(&dir, 0);
    let before = commits(&dir);
    one_pass(&writer, &boot, 101..=112, 1..=4);
    let _ = until_wait(&mut writer_loop);
    assert_eq!(
        both_lanes(&writer),
        (all(1..=4, true), all(101..=112, true), 1)
    );
    assert_eq!(commits(&dir) - before, 1);
    drop(writer_loop);
    let _ = std::fs::remove_dir_all(dir);
}

/// A Will to more receivers than the listed kinds hold, among session
/// commands of one pass: those before it are committed together and answered,
/// then it is committed alone, then those behind it.
#[test]
fn a_wide_will_waits_for_the_answers_before_it() {
    let dir = directory("wide-will");
    let (writer, mut writer_loop, boot) = booted(&dir, 0);
    let will = OperationId::new(
        boot.grant.incarnation(),
        boot.grant.epoch(),
        LogicalOwnerId::new(0),
        OperationSeq::new(3),
    );
    let (publication, message) = wide_message(will);
    let command = Command {
        recipe: FrozenRecipe::freeze(Recipe::WideWill(WideWill {
            operation: will,
            will: OperationId::new(
                will.incarnation(),
                will.epoch(),
                will.owner(),
                OperationSeq::new(1),
            ),
            publication,
            route_revision: Revision::new(1),
            retain: false,
            message,
        }))
        .unwrap(),
        payload: Some(one_byte()),
        digest: None,
    };
    let will = ControlRequest::Lifecycle(
        OwnedEffect::new(
            EffectId {
                epoch: will.epoch(),
                owner: will.owner(),
                sequence: EffectSeq::new(3),
            },
            Effect::Persist { command },
        ),
        crate::writer::ReplyPermit::none(),
    );
    let mut requests: Vec<_> = [1, 2, 4, 5]
        .map(|seq| lifecycle_open(&boot, seq, format!("wide-will-{seq}").as_bytes()))
        .into();
    requests.insert(2, will);
    for request in requests {
        assert!(writer.control_sender.try_send(request).is_ok());
    }
    let _ = until_wait(&mut writer_loop);
    let answered: Vec<u64> = writer
        .control_receiver
        .try_iter()
        .map(|reply| match reply {
            ControlResponse::Lifecycle { operation, .. } => operation.sequence().get(),
            _ => panic!("the answer of a session command or of the Will"),
        })
        .collect();
    assert_eq!(answered, [1, 2, 3, 4, 5]);
    let groups: Vec<_> = std::fs::read_to_string(dir.join("events.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .filter(|row| row["kind"] == "store_group")
        .map(|row| row["details"]["commands"].as_u64().unwrap())
        .collect();
    assert_eq!(groups, [2, 2]);
    drop(writer);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A message that the medium cannot take makes the common commit fail, each
/// time it comes back. The session commands of the pass are committed all the
/// same, and at once: among them are the ends that give room back.
#[test]
fn a_message_that_cannot_be_written_does_not_hold_the_session_commands() {
    let dir = directory("unwritable");
    let (writer, mut writer_loop, boot) = booted(&dir, 0);
    let epoch = boot.grant.epoch();
    let incarnation = boot.grant.incarnation();
    let owner = LogicalOwnerId::new(0);
    for (message, opens) in [(102, 1..=3), (105, 4..=6)] {
        let unwritable = OperationId::new(incarnation, epoch, owner, OperationSeq::new(message));
        UNWRITABLE.with(|wanted| wanted.set(Some(unwritable)));
        let messages = message - 1..=message + 1;
        one_pass(&writer, &boot, messages.clone(), opens.clone());
        let _ = until_wait(&mut writer_loop);
        assert_eq!(
            both_lanes(&writer),
            (all(opens, true), all(messages, false), 1)
        );
    }
    UNWRITABLE.with(|wanted| wanted.set(None));
    // Nothing of the messages was stored: the same commands are new.
    one_pass(&writer, &boot, 101..=103, 7..=7);
    let _ = until_wait(&mut writer_loop);
    assert_eq!(
        both_lanes(&writer),
        (all(7..=7, true), all(101..=103, true), 1)
    );
    drop(writer_loop);
    let _ = std::fs::remove_dir_all(dir);
}

/// The record of a message tried apart from the session commands says whether
/// other messages shared that commit, not whether the pass held others.
#[test]
fn a_message_tried_apart_says_who_shared_its_commit() {
    for (messages, shared) in [(101..=101, false), (101..=102, true)] {
        let dir = directory(if shared { "apart-two" } else { "apart-one" });
        let (writer, mut writer_loop, boot) = booted(&dir, 0);
        let (incarnation, epoch) = (boot.grant.incarnation(), boot.grant.epoch());
        let owner = LogicalOwnerId::new(0);
        let unwritable = OperationId::new(incarnation, epoch, owner, OperationSeq::new(101));
        UNWRITABLE.with(|wanted| wanted.set(Some(unwritable)));
        one_pass(&writer, &boot, messages.clone(), 1..=1);
        let _ = until_wait(&mut writer_loop);
        UNWRITABLE.with(|wanted| wanted.set(None));
        assert_eq!(
            both_lanes(&writer),
            (all(1..=1, true), all(messages, false), 1)
        );
        let journal = std::fs::read_to_string(dir.join("events.jsonl")).unwrap();
        let said: Vec<_> = (journal.lines())
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .filter(|row| row["kind"] == "store_result_undecided")
            .map(|row| row["details"]["group"].as_bool().unwrap())
            .collect();
        assert_eq!(said.first(), Some(&shared), "{journal}");
        drop(writer_loop);
        let _ = std::fs::remove_dir_all(dir);
    }
}

/// A medium that takes nothing: no command of either lane is answered as
/// done, and none of them is stored.
#[test]
fn a_medium_that_takes_nothing_leaves_both_lanes_without_a_decision() {
    let dir = directory("no-medium");
    let (writer, mut writer_loop, boot) = booted(&dir, 0);
    writer_loop.refuse_writes(true);
    one_pass(&writer, &boot, 101..=104, 1..=2);
    let _ = until_wait(&mut writer_loop);
    assert_eq!(
        both_lanes(&writer),
        (all(1..=2, false), all(101..=104, false), 1)
    );
    writer_loop.refuse_writes(false);
    for operation in [1, 2, 101, 102, 103, 104] {
        let operation = OperationId::new(
            boot.grant.incarnation(),
            boot.grant.epoch(),
            LogicalOwnerId::new(0),
            OperationSeq::new(operation),
        );
        assert!(matches!(writer_loop.store.established(operation), Ok(None)));
    }
    drop(writer_loop);
    let _ = std::fs::remove_dir_all(dir);
}

/// The owner reads none of its ordinary answers, and its lane is full. The
/// ordinary commands wait; the session commands are committed and answered.
#[test]
fn answers_that_nobody_reads_do_not_hold_the_session_commands() {
    let dir = directory("unread-ordinary");
    let (writer, mut writer_loop, boot) = booted(&dir, 0);
    let client = SharedBytes::copy_from(b"nobody", MAX_CLIENT).unwrap();
    let mut asked = 0;
    while writer_loop.lanes[0].pending.is_empty() {
        while writer
            .sender
            .try_send(Request::Session {
                request: asked,
                client: client.clone(),
            })
            .is_ok()
        {
            asked += 1;
        }
        let _ = until_wait(&mut writer_loop);
    }
    for seq in 1..=2 {
        let open = lifecycle_open(&boot, seq, format!("session-{seq}").as_bytes());
        assert!(writer.control_sender.try_send(open).is_ok());
    }
    let _ = until_wait(&mut writer_loop);
    assert!(!writer_loop.lanes[0].pending.is_empty(), "nobody reads");
    let opened = writer
        .control_receiver
        .try_iter()
        .filter(|answer| {
            matches!(
                answer,
                ControlResponse::Lifecycle {
                    reply: StoreReply::Outcome(StoreOutcome::Committed(_)),
                    ..
                }
            )
        })
        .count();
    assert_eq!(opened, 2);
    drop(writer_loop);
    let _ = std::fs::remove_dir_all(dir);
}

/// With delivery shards whose lanes are full, the session commands take their
/// places first; the coordinator keeps its part of the others.
#[test]
fn the_shards_share_the_places_that_the_session_commands_leave() {
    let mut run = GroupRun::new("shared-group", None);
    run.submit(0, 20);
    run.submit(1, 2 * GROUP);
    run.submit(2, 2 * GROUP);
    for seq in 1001..=1008 {
        let open = lifecycle_open(&run.boot, seq, format!("session-{seq}").as_bytes());
        assert!(run.writer.control_sender.try_send(open).is_ok());
    }
    run.turn();
    let formed = run.observed.borrow().formed.clone();
    assert_eq!(formed.len(), 1);
    assert_eq!(formed[0].len(), GROUP - 8);
    let of_coordinator = formed[0].iter().filter(|(owner, _)| *owner == 0).count();
    assert_eq!(of_coordinator, 8);
    assert_eq!(groups(&run.dir), [GROUP as u64]);
    let opened = run.writer.control_receiver.try_iter().count();
    assert_eq!(opened, 8);
}

/// A pass that stops on its control budget with a request still queued
/// asks for another pass. A barrier is staged behind a lifecycle group
/// whose answer is parked; the owner reads every answer, queues 32
/// barriers more, and reads each answer as soon as the writer hands it
/// over. The next pass serves the staged barrier and 31 queued ones: the
/// last barrier's signal was consumed by the wait before that pass, so a
/// wait now would leave it unanswered until another signal.
#[test]
fn a_control_pass_stopped_by_its_budget_asks_for_another_pass() {
    let dir = directory("control-budget");
    let (writer, mut writer_loop, boot) = booted(&dir, 0);
    assert!(writer_loop.group > 1, "lifecycle opens form groups");
    // The owner leaves its control answers unread until the lane is full.
    for _ in 0..CONTROL_QUEUE {
        assert!(
            writer
                .control_sender
                .try_send(ControlRequest::Barrier)
                .is_ok()
        );
    }
    let _ = until_wait(&mut writer_loop);
    assert_eq!(writer_loop.lanes[0].cctx.queued(), CONTROL_QUEUE, "unread");
    // A lifecycle group, then a barrier the group stages.
    assert!(
        writer
            .control_sender
            .try_send(lifecycle_open(&boot, 1, b"budget-open"))
            .is_ok()
    );
    assert!(
        writer
            .control_sender
            .try_send(ControlRequest::Barrier)
            .is_ok()
    );
    assert!(matches!(
        until_wait(&mut writer_loop),
        WriterTurn::Wait { stalled: true, .. }
    ));
    assert!(writer_loop.lanes[0].staged_control.is_some(), "staged");
    let mut barriers = writer
        .control_receiver
        .try_iter()
        .filter(|reply| matches!(reply, ControlResponse::Barrier))
        .count();
    assert_eq!(barriers, CONTROL_QUEUE);
    for _ in 0..CONTROL_QUEUE {
        assert!(
            writer
                .control_sender
                .try_send(ControlRequest::Barrier)
                .is_ok()
        );
    }
    // The owner now reads each answer while the pass goes on.
    let writer = Rc::new(writer);
    let read = Rc::new(RefCell::new(Vec::new()));
    let (seam_writer, seam_read) = (Rc::clone(&writer), Rc::clone(&read));
    CONTROL_ANSWERED.with(|seam| {
        *seam.borrow_mut() = Some(Box::new(move || {
            seam_read
                .borrow_mut()
                .extend(seam_writer.control_receiver.try_iter());
        }));
    });
    let mut passes = 0;
    loop {
        passes += 1;
        assert!(passes < 16, "the writer never waited");
        if let WriterTurn::Wait { .. } = writer_loop.turn() {
            break;
        }
    }
    CONTROL_ANSWERED.with(|seam| seam.borrow_mut().take());
    read.borrow_mut().extend(writer.control_receiver.try_iter());
    let read = read.borrow();
    let opened = read
        .iter()
        .filter(|reply| matches!(reply, ControlResponse::Lifecycle { .. }))
        .count();
    barriers = read
        .iter()
        .filter(|reply| matches!(reply, ControlResponse::Barrier))
        .count();
    assert_eq!(opened, 1, "the lifecycle open answered once");
    assert_eq!(
        barriers,
        CONTROL_QUEUE + 1,
        "the writer waits with a barrier still queued and its signal consumed"
    );
    drop(writer_loop);
    let _ = std::fs::remove_dir_all(dir);
}

/// A threaded volatile writer with one owner keeps its snapshot deadline
/// while an ordinary answer is parked: its wait is bounded by the
/// deadline, and the pass at the deadline takes the snapshot, the answer
/// still parked. Virtual time on this thread.
#[test]
fn a_parked_ordinary_answer_does_not_postpone_a_dirty_snapshot() {
    let interval = Duration::from_secs(10);
    let clock = crate::mono::Frozen::at(Instant::now());
    let dir = directory("volatile-parked-snapshot");
    let (writer, start) = Writer::stepped(
        dir.join("store.sqlite"),
        Events::open(&dir.join("events.jsonl")).unwrap(),
        Hooks::default(),
        Arc::new(AtomicBool::new(false)),
        Arc::new(SystemClock::new().unwrap()),
        None,
        false,
        StorageMode::Volatile {
            snapshot_interval: Some(interval),
        },
        0,
    )
    .unwrap();
    let mut writer_loop = start.boot().expect("the store opens");
    let _boot = writer.boot.try_recv().unwrap().unwrap();
    assert_eq!(writer_loop.lanes.len(), 1, "one owner");
    let snapshots = || {
        std::fs::read_to_string(dir.join("events.jsonl"))
            .unwrap()
            .matches("\"volatile_snapshot_saved\"")
            .count()
    };
    // A fresh store owes its first snapshot an interval after its boot.
    // The owner reads none of its answers: one is parked.
    let client = SharedBytes::copy_from(b"parked-snapshot", MAX_CLIENT).unwrap();
    let mut sent = 0;
    let parked = loop {
        while writer
            .sender
            .try_send(Request::Session {
                request: sent,
                client: client.clone(),
            })
            .is_ok()
        {
            sent += 1;
        }
        let turn = until_wait(&mut writer_loop);
        if matches!(turn, WriterTurn::Wait { stalled: true, .. }) {
            break turn;
        }
    };
    assert!(
        !writer_loop.lanes[0].pending.is_empty(),
        "an answer is parked"
    );
    assert_eq!(snapshots(), 0);
    assert_eq!(
        parked.wait_bound(),
        Some(Some(interval)),
        "the parked writer's wait ignores the snapshot deadline"
    );
    clock.advance(interval);
    let _ = writer_loop.turn();
    assert!(
        !writer_loop.lanes[0].pending.is_empty(),
        "the answer is still parked"
    );
    assert_eq!(snapshots(), 1, "the snapshot was not taken at its deadline");
    drop(writer_loop);
    let _ = std::fs::remove_dir_all(dir);
}

/// Once the run is told to stop, the writer starts no periodic image and
/// waits for none, however late one is: the last one, at its end, holds
/// everything.
#[test]
fn a_writer_told_to_stop_starts_no_periodic_image() {
    let dir = directory("no-image");
    let path = dir.join("store.sqlite");
    let cancel = Arc::new(AtomicBool::new(false));
    let interval = Duration::from_millis(1);
    let (writer, start) = Writer::stepped(
        path.clone(),
        Events::open(&dir.join("events.jsonl")).unwrap(),
        Hooks::default(),
        Arc::clone(&cancel),
        Arc::new(SystemClock::new().unwrap()),
        None,
        false,
        StorageMode::Volatile {
            snapshot_interval: Some(interval),
        },
        0,
    )
    .unwrap();
    let mut writer_loop = start.boot().expect("the store opens");
    writer.boot.try_recv().unwrap().unwrap();
    let mut create = |client: &[u8]| {
        writer_loop
            .admin_for_test(AdminCommand::CreateSession {
                client_id: client.to_vec(),
            })
            .unwrap();
        std::thread::sleep(2 * interval);
        writer_loop.turn()
    };
    create(b"served");
    let sessions = || {
        let state = mqttiumd_store_sqlite::SqliteStore::inspect(&path).unwrap();
        state.sessions.len()
    };
    assert_eq!(sessions(), 1, "an image is owed at each interval");
    cancel.store(true, Ordering::Relaxed);
    let turn = create(b"stopping");
    assert_eq!(sessions(), 1);
    assert!(
        matches!(turn, WriterTurn::Wait { timeout: None, .. }),
        "the writer wakes for an image it does not write"
    );
    drop(writer);
    assert!(matches!(writer_loop.turn(), WriterTurn::Exit(Ok(()))));
    assert_eq!(sessions(), 2);
    drop(writer_loop);
    let _ = std::fs::remove_dir_all(&dir);
}

/// From the stop on, an answer of the store is a step of it, a refusal as
/// well: a store that refuses everything is not a stuck one.
#[test]
fn a_refusal_of_the_store_is_a_step_of_a_stop() {
    let dir = directory("refusal");
    let (writer, mut writer_loop, boot) = booted(&dir, 0);
    writer_loop.refuse_writes(true);
    let cancel = Arc::clone(&writer_loop.cancel);
    let mut steps_of_an_open = |sequence| {
        let before = writer.ending.steps();
        let open = lifecycle_open(&boot, sequence, b"refused");
        assert!(writer.control_sender.try_send(open).is_ok());
        let _ = until_wait(&mut writer_loop);
        assert!(writer.control_receiver.try_recv().is_ok(), "no answer");
        writer.ending.steps() - before
    };
    assert_eq!(steps_of_an_open(1), 0, "nobody waits for the store yet");
    cancel.store(true, Ordering::Relaxed);
    assert_eq!([2, 3].map(&mut steps_of_an_open), [1, 1]);
    let store = mqttiumd_store_sqlite::SqliteStore::inspect(&dir.join("store.sqlite")).unwrap();
    assert!(store.sessions.is_empty(), "nothing was refused");
    drop(writer_loop);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A limit that refused bounds the wait of the writer's thread, which then
/// looks at the store and says that there is room.
#[test]
fn a_limit_that_refused_ends_the_wait_of_the_writer() {
    let dir = directory("refusals");
    let clock = crate::mono::Frozen::at(Instant::now());
    let (_writer, mut writer_loop, _boot) = booted(&dir, 0);
    writer_loop.state.refusals.refused(
        Adds::Will,
        None,
        &writer_loop.store,
        &writer_loop.events,
        &writer_loop.cancel,
        clock.now(),
    );
    let half = refusals::QUIET / 2;
    for left in [refusals::QUIET, half] {
        assert!(matches!(
            writer_loop.turn(),
            WriterTurn::Wait { timeout: Some(timeout), stalled: false } if timeout == left
        ));
        clock.advance(half);
    }
    assert!(matches!(
        writer_loop.turn(),
        WriterTurn::Wait { timeout: None, .. }
    ));
    let journal = std::fs::read_to_string(dir.join("events.jsonl")).unwrap();
    let said = |state: &str| journal.contains(&format!("\"state\":\"{state}\""));
    assert!(said("refusing") && said("resumed"), "{journal}");
    drop(writer_loop);
    let _ = std::fs::remove_dir_all(dir);
}
