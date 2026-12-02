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
/// it, and an idle writer sleeps for the product's idle time-out.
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
    assert_eq!(
        idle,
        Duration::from_millis(100),
        "the idle time-out without a hooks directory"
    );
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

/// A reply the owner has no room for is retried on the 1 ms timer: the
/// writer waits `stalled` with no signal pending, so only the time-out
/// runs it again, and that pass publishes once the owner made room.
#[test]
fn a_full_reply_lane_is_retried_on_the_short_timer_without_a_kick() {
    let dir = directory("stalled");
    let (writer, mut writer_loop, _boot) = booted(&dir, 0);
    // Fill the owner's control reply lane.
    for _ in 0..CONTROL_QUEUE {
        assert!(
            writer
                .control_sender
                .try_send(ControlRequest::Barrier)
                .is_ok()
        );
    }
    assert!(writer_loop.requests.take());
    assert!(matches!(
        writer_loop.turn(),
        WriterTurn::Wait { stalled: false, .. }
    ));
    // One answer more than the lane holds.
    assert!(
        writer
            .control_sender
            .try_send(ControlRequest::Barrier)
            .is_ok()
    );
    assert!(writer_loop.requests.take());
    assert!(
        matches!(writer_loop.turn(), WriterTurn::Again),
        "an answer left unpublished asks for another pass"
    );
    assert_eq!(
        match writer_loop.turn() {
            WriterTurn::Wait { timeout, stalled } => Some((timeout, stalled)),
            _ => None,
        },
        Some((Duration::from_millis(1), true)),
        "a full reply lane is retried on the 1 ms timer"
    );
    assert!(
        !writer_loop.requests.is_pending(),
        "nothing signals the stalled writer: its time-out runs it"
    );
    // The owner makes room; reading signals nobody.
    assert!(matches!(
        writer.control_receiver.try_recv(),
        Ok(ControlResponse::Barrier)
    ));
    assert!(!writer_loop.requests.is_pending());
    assert!(matches!(
        writer_loop.turn(),
        WriterTurn::Wait { stalled: false, .. }
    ));
    let mut answers = 1;
    while let Ok(ControlResponse::Barrier) = writer.control_receiver.try_recv() {
        answers += 1;
    }
    assert_eq!(answers, CONTROL_QUEUE + 1, "every barrier answered once");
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

use mqttiumd_contract::command::{Command, FrozenRecipe};
use mqttiumd_contract::ids::{EffectSeq, LogicalOwnerId, OperationSeq};
use mqttiumd_contract::outcome::StoreOutcome;
use mqttiumd_contract::session::SessionLifecycle;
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

/// An answer an owner received: when, which owner, which operation, and
/// whether it says the operation committed.
type Answer = (Seen, usize, OperationId, bool);

/// Each group's members, owner and operation, in member order.
type Groups = Vec<Vec<(usize, OperationId)>>;

/// Reads every answer the owners can see now.
fn read_answers(
    writer: &Writer,
    shards: &[ShardStoreHandle],
    seen: Seen,
    answers: &RefCell<Vec<Answer>>,
) {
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
            answers
                .borrow_mut()
                .push((seen, owner, operation, committed));
        }
    }
}

/// A stepped writer with two shard lanes and what the test saw of it.
struct GroupRun {
    dir: PathBuf,
    writer: Rc<Writer>,
    shards: Rc<Vec<ShardStoreHandle>>,
    writer_loop: WriterLoop,
    boot: Boot,
    /// Each group's members, owner and operation, in member order.
    formed: Rc<RefCell<Groups>>,
    answers: Rc<RefCell<Vec<Answer>>>,
    /// Each owner's operations, in the order it submitted them.
    submitted: [Vec<OperationId>; 3],
    passes: usize,
}

impl GroupRun {
    fn new(name: &str, mutant: Option<WriterMutant>) -> Self {
        let dir = directory(name);
        let (mut writer, start) = stepped(&dir, false, 2);
        let writer_loop = start.boot().expect("the store opens");
        let boot = writer.boot.try_recv().unwrap().unwrap();
        assert_eq!(writer_loop.lanes.len(), 3, "the coordinator and two shards");
        assert_eq!(writer_loop.group, GROUP, "the durable store's group");
        let shards = Rc::new(writer.take_shard_handles());
        let writer = Rc::new(writer);
        let formed: Rc<RefCell<Groups>> = Rc::default();
        let answers: Rc<RefCell<Vec<Answer>>> = Rc::default();
        let (seam_writer, seam_shards) = (Rc::clone(&writer), Rc::clone(&shards));
        let (seam_formed, seam_answers) = (Rc::clone(&formed), Rc::clone(&answers));
        BEFORE_GROUP_COMMIT.with(|seam| {
            *seam.borrow_mut() = Some(Box::new(move |members: &[Member]| {
                let index = seam_formed.borrow().len();
                seam_formed.borrow_mut().push(
                    members
                        .iter()
                        .map(|m| (m.owner_idx, m.command.recipe.get().operation()))
                        .collect(),
                );
                read_answers(
                    &seam_writer,
                    &seam_shards,
                    Seen::BeforeCommit(index),
                    &seam_answers,
                );
            }));
        });
        WRITER_MUTANT.with(|planted| planted.set(mutant));
        Self {
            dir,
            writer,
            shards,
            writer_loop,
            boot,
            formed,
            answers,
            submitted: Default::default(),
            passes: 0,
        }
    }

    /// Submits `count` session opens on `owner`'s request lane.
    fn submit(&mut self, owner: usize, count: usize) -> Vec<OperationId> {
        let (incarnation, epoch) = (self.boot.grant.incarnation(), self.boot.grant.epoch());
        let mut operations = Vec::with_capacity(count);
        for _ in 0..count {
            let seq = self.submitted[owner].len() as u64 + 1;
            let owner_id = LogicalOwnerId::new(owner as u64);
            let operation = OperationId::new(incarnation, epoch, owner_id, OperationSeq::new(seq));
            let client = format!("group-{owner}-{seq}");
            let command = Command {
                recipe: FrozenRecipe::freeze(Recipe::SessionLifecycle(SessionLifecycle {
                    operation,
                    action: SessionAction::OpenWillAt {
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
            };
            let request = Request::Effect(OwnedEffect::new(
                EffectId {
                    epoch,
                    owner: owner_id,
                    sequence: EffectSeq::new(seq),
                },
                Effect::Persist { command },
            ));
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
            operations.push(operation);
        }
        operations
    }

    /// One writer pass, then the answers the owners can see after it.
    fn turn(&mut self) -> WriterTurn {
        self.writer_loop.requests.take();
        let turn = self.writer_loop.turn();
        self.passes += 1;
        read_answers(
            &self.writer,
            &self.shards,
            Seen::AfterPass(self.passes),
            &self.answers,
        );
        turn
    }

    /// Whether each operation of `group` is established as committed.
    fn established(&self, group: usize) -> Vec<String> {
        let mut wrong = Vec::new();
        for &(_, operation) in &self.formed.borrow()[group] {
            match self.writer_loop.store.established(operation) {
                Ok(Some(StoreOutcome::Committed(_))) => {}
                other => wrong.push(format!(
                    "{operation:?} of group {group} is not established: {other:?}"
                )),
            }
        }
        wrong
    }

    /// What contradicts "no answer before its commit, every answer once,
    /// committed, in its owner's order".
    fn answer_violations(&self) -> Vec<String> {
        let mut wrong = Vec::new();
        let answers = self.answers.borrow();
        for (group, members) in self.formed.borrow().iter().enumerate() {
            for &(owner, operation) in members {
                for &(seen, by, answered, _) in answers.iter() {
                    if answered == operation
                        && matches!(seen, Seen::BeforeCommit(at) if at <= group)
                    {
                        wrong.push(format!(
                            "owner {by} saw an answer for {operation:?} of group {group} \
                             (owner {owner}) {seen:?}"
                        ));
                    }
                }
            }
        }
        for (owner, submitted) in self.submitted.iter().enumerate() {
            let received: Vec<OperationId> = answers
                .iter()
                .filter(|(_, by, _, _)| *by == owner)
                .map(|&(_, _, operation, _)| operation)
                .collect();
            if &received != submitted {
                wrong.push(format!(
                    "owner {owner} received {received:?}, submitted {submitted:?}"
                ));
            }
            for &(seen, by, operation, committed) in answers.iter() {
                if by == owner && !committed {
                    wrong.push(format!(
                        "owner {owner} received {operation:?} {seen:?} as not committed"
                    ));
                }
            }
        }
        wrong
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
    if *run.formed.borrow() != expected {
        wrong.push(format!(
            "groups {:?}, expected {expected:?}",
            run.formed.borrow()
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

/// Both shard lanes could fill the group alone and the coordinator queued
/// more than its reserve: the group takes the shard budget from the
/// shards, alternating, then exactly the reserve from the coordinator;
/// the next pass takes the rest, starting at the other shard.
#[test]
fn r3_saturated_shard_lanes_leave_the_coordinator_its_reserve() {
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
    let formed = run.formed.borrow().clone();
    assert_eq!(formed.len(), 2, "two groups");
    assert_eq!(formed[0].len(), group, "the first group is full");
    assert_eq!(formed[0], first, "shard budget, then the reserve");
    assert_eq!(formed[1], second, "the rest, from the other shard");
    let mut wrong = run.established(0);
    wrong.extend(run.established(1));
    wrong.extend(run.answer_violations());
    assert!(wrong.is_empty(), "{wrong:#?}");
}
