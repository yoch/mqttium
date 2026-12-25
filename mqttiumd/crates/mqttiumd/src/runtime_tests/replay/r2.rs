//! R2, K = 2: a shard stopped between the first `Empty` of its lane and its
//! read of `stop`, then the coordinator's real stop path with the writer.
//!
//! At shard 0's first `Empty`, the coordinator's last message (a marker)
//! and then the stop of that shard arrive: `request_stop`'s two operations
//! for one shard, in the coordinator's order. The marker must run before
//! the shard exits. Then the coordinator's stop path runs as a run ends:
//! `ShardPool::shutdown_reporting` reads each stepped shard's recorded
//! exit, and `finish_threaded` closes both shards' request lanes, offers
//! `Stop` and waits for the writer's recorded exit. Between the two closes
//! a shard thread left running offers work on each lane: the closed ones
//! (requests and controls) refuse it, the open one takes it. The writer
//! must commit what it took before it takes `Stop`, commit nothing of a
//! shard after, and publish `Stopped` before it exits. The order of the
//! commit and of `Stop` is read in one sequence of the writer's steps: the
//! return of the store call of each group and the taking of `Stop`.
//!
//! R2 covers the shard and writer suffix of the coordinator's stop path
//! only: the graceful end of the sessions and the join of the transports
//! that precede it in `run_inner` are not stepped (see the module).
//!
//! What R2 does not cover: a shard left running past the stop deadline
//! (`two_shard_stop`, real threads and time), the race of `Empty` and the
//! stop load under real preemption (`a_shard_drains_a_message_enqueued_
//! between_empty_and_stop`) and its exhaustive check (Loom).
use super::*;
use crate::delivery_shard::{AFTER_FIRST_EMPTY, CoordToShard, SKIP_REDRAIN_ON_STOP, ShardTest};
use crate::writer::{ControlRequest, Request, STOP_BEFORE_COMMIT, WRITER_STEPS, WriterStep};
use mqttiumd_contract::command::{Command, FrozenRecipe, Recipe};
use mqttiumd_contract::effects::{Effect, OwnedEffect};
use mqttiumd_contract::ids::EffectId;
use mqttiumd_contract::ids::{EffectSeq, OperationSeq};
use mqttiumd_contract::session::{SessionAction, SessionExpiry, SessionLifecycle};
use std::cell::Cell;

const R2: &str = "
mqttiumd-replay/v1 scenario=r2-shard-stop k=2 store=sqlite
writer
coord
coord
writer
writer
keep-shard-senders
coord
coord
writer
advance 1
coord
advance 1
coord
shard 0
shard 1
writer
shard 0
shard 1
coord
coord
arm-marker-at-first-empty 0
shard 0
check-marked-before-exit 0
stop-run
shard 1
poll
writer
writer
poll
";

/// What R2 does, step by step: the comment lines are what the seams of
/// the lane closes saw.
const R2_OUTCOMES: [&str; 31] = [
    "writer # boot offered",
    "coord # booted",
    "coord # recovery asked",
    "writer # again",
    "writer # wait",
    "keep-shard-senders # kept when the shards are built",
    "coord # recovered",
    "coord # registration asked; registering; pause 1ms",
    "writer # by signal; wait",
    "advance 1 # virtual +1ms",
    "coord # registering; pause 1ms",
    "advance 1 # virtual +1ms",
    "coord # registered; 2 shards built",
    "shard 0 # registering; wait 2ms",
    "shard 1 # registering; wait 2ms",
    "writer # by signal; wait",
    "shard 0 # by signal; registered; readiness sent",
    "shard 1 # by signal; registered; readiness sent",
    "coord # shards ready; listening",
    "coord # again",
    "arm-marker-at-first-empty 0 # armed",
    "shard 0 # exit ok",
    "check-marked-before-exit 0 # the marker ran before the exit",
    "stop-run # stop path exit ok",
    "shard 1 # exit ok",
    "poll # the stop wait polls again",
    " # lanes of shard 0 closed: shard 0 refused a request and a control, shard 1 took a session open",
    " # lanes of shard 1 closed: shard 1 refused a request and a control",
    "writer # by signal; again",
    "writer # exit ok; 1 unread by the coordinator",
    "poll # the stop wait polls again",
];

/// One step of the writer, in the order the writer took it.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Step {
    /// The store call of a group returned success, in this pass: each
    /// member's owner lane and operation.
    Committed(usize, Vec<(usize, OperationId)>),
    /// The coordinator's `Stop` was taken in this pass.
    StopTaken(usize),
}

/// What the seams of one run of R2 saw.
#[derive(Default)]
struct Seen {
    marked: Arc<AtomicBool>,
    /// The writer's steps, in one sequence.
    steps: Vec<Step>,
    /// The run's incarnation and epoch, for the session open a shard
    /// thread left running offers.
    grant: Option<(StoreIncarnation, RunEpoch)>,
}

/// The session open shard `shard`'s owner offers on its lane.
fn late_open(grant: (StoreIncarnation, RunEpoch), shard: usize) -> (Request, OperationId) {
    let (incarnation, epoch) = grant;
    let owner = LogicalOwnerId::new(1 + shard as u64);
    // Past the operations its registration used, inside its receipt window.
    let sequence = 64;
    let operation = OperationId::new(incarnation, epoch, owner, OperationSeq::new(sequence));
    let command = Command {
        recipe: FrozenRecipe::freeze(Recipe::SessionLifecycle(SessionLifecycle {
            operation,
            action: SessionAction::OpenWillAt {
                owner: None,
                client_id: SharedBytes::copy_from(b"r2-late", crate::writer::MAX_CLIENT).unwrap(),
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
    let request = Request::Effect(OwnedEffect::new(
        EffectId {
            epoch,
            owner,
            sequence: EffectSeq::new(sequence),
        },
        Effect::Persist { command },
    ));
    (request, operation)
}

/// The scenario's actions and seams, on `world`. Without `late_offers`, no
/// shard lane is offered anything between the closes.
fn r2_actions(world: &Shared, seen: &Rc<RefCell<Seen>>, late_offers: bool) -> Actions {
    if late_offers {
        late_offers_between_closes(world, seen);
    }
    writer_steps(world, seen);
    r2_scenario(seen)
}

/// Between the closes of the shard lanes, a shard thread left running
/// offers work on each lane.
fn late_offers_between_closes(world: &Shared, seen: &Rc<RefCell<Seen>>) {
    let (seam_world, seam_seen) = (Rc::clone(world), Rc::clone(seen));
    crate::writer::BETWEEN_SHARD_LANE_CLOSES.with(|seam| {
        *seam.borrow_mut() = Some(Box::new(move |closed: usize| {
            let world = seam_world.borrow();
            let offer = |shard: usize, request: Request| {
                world.shard_request_senders[shard].try_send(request).is_ok()
            };
            // A control request, offered on a shard's control lane.
            let control = |shard: usize| {
                world.shard_control_senders[shard]
                    .try_send(ControlRequest::WillBarrier {
                        connection: ConnectionGeneration::new(1),
                        client: SharedBytes::copy_from(b"r2-late", crate::writer::MAX_CLIENT)
                            .unwrap(),
                    })
                    .is_ok()
            };
            let grant = seam_seen.borrow().grant.expect("taken at the marker");
            let request = || late_open(grant, 1).0;
            let closed_text = |request_refused: bool, control_refused: bool| match (
                request_refused,
                control_refused,
            ) {
                (true, true) => "refused a request and a control",
                (false, true) => "TOOK a request, refused a control",
                (true, false) => "refused a request, TOOK a control",
                (false, false) => "TOOK a request and a control",
            };
            let note = if closed == 0 {
                let refused = (!offer(0, request()), !control(0));
                let took = offer(1, request());
                format!(
                    "lanes of shard 0 closed: shard 0 {}, shard 1 {}",
                    closed_text(refused.0, refused.1),
                    if took {
                        "took a session open"
                    } else {
                        "REFUSED"
                    },
                )
            } else {
                let refused = (!offer(1, request()), !control(1));
                format!(
                    "lanes of shard 1 closed: shard 1 {}",
                    closed_text(refused.0, refused.1),
                )
            };
            drop(world);
            seam_world.borrow_mut().note(note);
        }));
    });
}

/// The writer's steps, in one sequence.
fn writer_steps(world: &Shared, seen: &Rc<RefCell<Seen>>) {
    let (step_turn, step_seen) = (Rc::clone(&world.borrow().writer_turn), Rc::clone(seen));
    WRITER_STEPS.with(|seam| {
        *seam.borrow_mut() = Some(Box::new(move |step: WriterStep<'_>| {
            let step = match step {
                WriterStep::Committed(members) => Step::Committed(
                    step_turn.get(),
                    members
                        .iter()
                        .map(|member| (member.owner_lane(), member.operation()))
                        .collect(),
                ),
                WriterStep::StopTaken => Step::StopTaken(step_turn.get()),
            };
            step_seen.borrow_mut().steps.push(step);
        }));
    });
}

/// The scenario's own actions.
fn r2_scenario(seen: &Rc<RefCell<Seen>>) -> Actions {
    let seen = Rc::clone(seen);
    Rc::new(RefCell::new(
        move |world: &mut World, words: &[&str]| match words {
            #[cfg(feature = "model-trace")]
            ["trace-begin"] => {
                crate::model_trace::begin();
                Some(Ok("recording".into()))
            }
            #[cfg(feature = "model-trace")]
            ["fail-stopped-write"] => {
                world.events.fail_next_write_for_test("stopped");
                Some(Ok("the next stopped record fails".into()))
            }
            ["arm-marker-at-first-empty", "0"] => {
                let runtime = world.runtime.as_ref()?;
                let pool = runtime.shards.as_ref()?;
                seen.borrow_mut().grant = Some((runtime.incarnation, runtime.epoch));
                let lane = pool.coordinator_lane_for_test(0);
                let stop = pool.stop_flag_for_test(0);
                let marked = Arc::clone(&seen.borrow().marked);
                let fired = Cell::new(false);
                AFTER_FIRST_EMPTY.with(|point| {
                    *point.borrow_mut() = Some((
                        LogicalOwnerId::new(1),
                        Box::new(move || {
                            if fired.replace(true) {
                                return;
                            }
                            // The coordinator's last message, then its stop of
                            // this shard: `request_stop`'s store and kick.
                            assert!(
                                lane.try_send(CoordToShard::Test(ShardTest::Mark(Arc::clone(
                                    &marked
                                ))))
                                .is_ok()
                            );
                            let owner = LogicalOwnerId::new(1);
                            crate::model_trace::emit(|| {
                                Some(crate::delivery_shard::trace_coord_send(owner))
                            });
                            stop.store(true, std::sync::atomic::Ordering::Release);
                            crate::model_trace::emit(|| {
                                Some(crate::delivery_shard::trace_coord_request_stop(
                                    owner,
                                    stop.load(std::sync::atomic::Ordering::Acquire),
                                ))
                            });
                            lane.wake();
                        }),
                    ));
                });
                Some(Ok("armed".into()))
            }
            ["check-marked-before-exit", "0"] => Some(match world.shard_exit(0) {
                None => Err("shard 0 has not exited".into()),
                Some(Err(failure)) => Err(format!("shard 0 failed: {}", failure.code)),
                Some(Ok(())) if seen.borrow().marked.load(Ordering::Acquire) => {
                    Ok("the marker ran before the exit".into())
                }
                Some(Ok(())) => {
                    Err("shard 0 exited before the marker sent before its stop ran".into())
                }
            }),
            _ => None,
        },
    ))
}

/// Clears the seams a run of R2 set on this thread.
struct Seams;

impl Drop for Seams {
    fn drop(&mut self) {
        crate::writer::BETWEEN_SHARD_LANE_CLOSES.with(|seam| seam.borrow_mut().take());
        WRITER_STEPS.with(|seam| seam.borrow_mut().take());
        AFTER_FIRST_EMPTY.with(|point| point.borrow_mut().take());
        SKIP_REDRAIN_ON_STOP.with(|planted| planted.set(false));
        STOP_BEFORE_COMMIT.with(|planted| planted.set(false));
    }
}

/// A defect planted in a run of R2.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Defect {
    None,
    /// The shards take an `Empty` read before `stop` as final.
    SkipRedrain,
    /// The writer handles `Stop` before the commit of its pass.
    StopBeforeCommit,
}

/// One run of R2 with `defect`.
fn r2(defect: Defect) -> (Directory, Shared, Rc<RefCell<Seen>>, Result<(), String>) {
    r2_run(defect, R2, true)
}

/// One run of `schedule`, R2 or a variant of it, with `defect`.
fn r2_run(
    defect: Defect,
    schedule: &str,
    late_offers: bool,
) -> (Directory, Shared, Rc<RefCell<Seen>>, Result<(), String>) {
    let dir = Directory::new("r2");
    let world = world(&dir.0, schedule);
    let seen: Rc<RefCell<Seen>> = Rc::default();
    let actions = r2_actions(&world, &seen, late_offers);
    let _seams = Seams;
    SKIP_REDRAIN_ON_STOP.with(|planted| planted.set(defect == Defect::SkipRedrain));
    STOP_BEFORE_COMMIT.with(|planted| planted.set(defect == Defect::StopBeforeCommit));
    let result = try_run(&world, schedule, &actions);
    (dir, world, seen, result)
}

/// The writer committed the session open shard 1's lane took between the
/// closes, alone, and its store call returned before the writer took
/// `Stop`; nothing was committed after `Stop`.
fn committed_before_stop(steps: &[Step], late: OperationId) -> Result<(), String> {
    let commit = steps
        .iter()
        .position(|step| matches!(step, Step::Committed(_, members) if members.iter().any(|(_, operation)| *operation == late)))
        .ok_or_else(|| format!("the accepted session open was not committed: {steps:?}"))?;
    let Step::Committed(_, members) = &steps[commit] else {
        unreachable!();
    };
    if members.as_slice() != [(2, late)] {
        return Err(format!("not alone, from shard 1's lane: {steps:?}"));
    }
    let stop = steps
        .iter()
        .position(|step| matches!(step, Step::StopTaken(_)))
        .ok_or_else(|| format!("the writer took no Stop: {steps:?}"))?;
    if commit > stop {
        return Err(format!(
            "the accepted open's commit returned after Stop was taken: {steps:?}"
        ));
    }
    if steps[stop + 1..]
        .iter()
        .any(|step| matches!(step, Step::Committed(..)))
    {
        return Err(format!("a group committed after Stop: {steps:?}"));
    }
    Ok(())
}

#[test]
fn r2_shards_stop_after_their_last_message_and_the_writer_after_its_accepted_work() {
    let (dir, world, seen, result) = r2(Defect::None);
    if let Err(reason) = result {
        world.borrow().fail(&reason);
    }
    let world = world.borrow();
    eprintln!("--- replay as executed ---\n{}---", world.executed_text());
    assert_eq!(world.outcomes(), R2_OUTCOMES);
    // Both stepped workers' exits, read by the stop path.
    assert!(matches!(world.shard_exit(0), Some(Ok(()))));
    assert!(matches!(world.shard_exit(1), Some(Ok(()))));
    assert!(matches!(world.stop_result, Some(Ok(()))), "a clean stop");
    // The work shard 1's lane took between the closes was committed, and
    // its store call returned before the writer took Stop, in the same pass
    // here; nothing was committed after.
    let stop_turn = world.writer_stop_turn.expect("the writer took Stop");
    let seen = seen.borrow();
    let (_, late) = &late_open(seen.grant.unwrap(), 1);
    committed_before_stop(&seen.steps, *late).unwrap();
    assert_eq!(
        seen.steps,
        [
            Step::Committed(stop_turn, vec![(2, *late)]),
            Step::StopTaken(stop_turn)
        ],
        "one pass commits the open, then takes Stop"
    );
    // Stopped was published before the writer exited: the exit's pass found
    // it unread, and the coordinator consumed it.
    let journal: Vec<serde_json::Value> = std::fs::read_to_string(dir.0.join("events.jsonl"))
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect();
    let steps: Vec<&str> = journal
        .iter()
        .filter(|row| row["kind"] == "shutdown_step")
        .filter_map(|row| row["details"]["step"].as_str())
        .collect();
    assert_eq!(
        steps,
        [
            "shards_joined",
            "writer_stop_requested",
            "writer_stop_accepted",
            "writer_stop_consumed",
            "writer_joined"
        ]
    );
    let committed = journal.iter().any(|row| {
        row["kind"] == "store_result"
            && row["operation"] == crate::events::operation(*late)
            && row["details"]["committed_now"] == true
    });
    assert!(
        committed,
        "the accepted open committed durably: {:?}",
        journal
            .iter()
            .filter(|row| row["operation"] == crate::events::operation(*late)
                || row["kind"] == "store_group")
            .collect::<Vec<_>>()
    );
    assert!(journal.iter().any(|row| row["kind"] == "stopped"));
}

/// The mutant: a shard that takes the `Empty` it read before `stop` as
/// final exits without the message sent before the stop. R2 fails.
#[test]
fn r2_fails_without_the_redrain_after_the_stop_load() {
    let (_dir, world, _seen, result) = r2(Defect::SkipRedrain);
    let refused = result.expect_err("the mutant passes R2");
    eprintln!(
        "R2 under the mutant: {refused}\n{}",
        world.borrow().executed_text()
    );
    assert!(
        refused.contains("shard 0 exited before the marker sent before its stop ran"),
        "{refused}"
    );
}

/// The broken writer: in the pass that forms the group of the accepted
/// open and takes `Stop`, it handles `Stop` first. The open is still
/// committed in that pass and durably, so the order is all that tells it
/// apart, and R2 fails on it.
#[test]
fn r2_fails_when_the_writer_takes_stop_before_the_commit_of_its_pass() {
    let (dir, world, seen, result) = r2(Defect::StopBeforeCommit);
    if let Err(reason) = result {
        world.borrow().fail(&reason);
    }
    let world = world.borrow();
    eprintln!("--- replay as executed ---\n{}---", world.executed_text());
    let stop_turn = world.writer_stop_turn.expect("the writer took Stop");
    let seen = seen.borrow();
    let (_, late) = late_open(seen.grant.unwrap(), 1);
    // What a check of passes alone would accept: the commit in the pass of
    // Stop, durable.
    assert_eq!(
        seen.steps,
        [
            Step::StopTaken(stop_turn),
            Step::Committed(stop_turn, vec![(2, late)])
        ]
    );
    let journal = std::fs::read_to_string(dir.0.join("events.jsonl")).unwrap();
    assert!(journal.lines().any(|line| {
        serde_json::from_str::<serde_json::Value>(line).is_ok_and(|row| {
            row["kind"] == "store_result"
                && row["operation"] == crate::events::operation(late)
                && row["details"]["committed_now"] == true
        })
    }));
    let refused = committed_before_stop(&seen.steps, late).unwrap_err();
    eprintln!("R2 under the broken writer: {refused}");
    assert!(
        refused.starts_with("the accepted open's commit returned after Stop was taken"),
        "{refused}"
    );
}

/// R2 recorded for the trace check of `models/shard-stop` (ADR 0072 §4):
/// the recording starts once both shards are registered and the
/// coordinator listens, the model's initial state. Nothing is offered on a
/// shard lane between the closes: a shard that exited and still submits is
/// no behaviour of the product, and the model refuses it.
#[cfg(feature = "model-trace")]
const R2_TRACE: &str = "
mqttiumd-replay/v1 scenario=r2-shard-stop-trace k=2 store=sqlite
writer
coord
coord
writer
writer
keep-shard-senders
coord
coord
writer
advance 1
coord
advance 1
coord
shard 0
shard 1
writer
shard 0
shard 1
coord
trace-begin
coord
arm-marker-at-first-empty 0
shard 0
check-marked-before-exit 0
stop-run
shard 1
poll
writer
writer
poll
";

/// What the recorded run does, step by step.
#[cfg(feature = "model-trace")]
const R2_TRACE_OUTCOMES: [&str; 30] = [
    "writer # boot offered",
    "coord # booted",
    "coord # recovery asked",
    "writer # again",
    "writer # wait",
    "keep-shard-senders # kept when the shards are built",
    "coord # recovered",
    "coord # registration asked; registering; pause 1ms",
    "writer # by signal; wait",
    "advance 1 # virtual +1ms",
    "coord # registering; pause 1ms",
    "advance 1 # virtual +1ms",
    "coord # registered; 2 shards built",
    "shard 0 # registering; wait 2ms",
    "shard 1 # registering; wait 2ms",
    "writer # by signal; wait",
    "shard 0 # by signal; registered; readiness sent",
    "shard 1 # by signal; registered; readiness sent",
    "coord # shards ready; listening",
    "trace-begin # recording",
    "coord # again",
    "arm-marker-at-first-empty 0 # armed",
    "shard 0 # exit ok",
    "check-marked-before-exit 0 # the marker ran before the exit",
    "stop-run # stop path exit ok",
    "shard 1 # exit ok",
    "poll # the stop wait polls again",
    "writer # by signal; again",
    "writer # exit ok; 1 unread by the coordinator",
    "poll # the stop wait polls again",
];

/// The header of a trace of the family `shard-stop` recorded from R2.
#[cfg(feature = "model-trace")]
fn trace_header(planted: &str) -> String {
    serde_json::json!({
        "schema": crate::model_trace::SCHEMA,
        "family": "shard-stop",
        "scope": {
            "shards": [1, 2],
            "lane_cap": crate::delivery_shard::COORD_CHANNEL_CAP,
            "max_sent": 2,
            "replay": "r2-shard-stop-trace",
            "planted": planted,
            "order": "one thread: emission order",
            "from": "both shards registered, the coordinator listening",
            "to": "finish_threaded decided the outcome",
        },
    })
    .to_string()
}

/// Runs `schedule` with `defect`, recording, and returns the trace's lines;
/// writes them to `MQTTIUMD_MODEL_TRACE_DIR/<name>` when that is set.
#[cfg(feature = "model-trace")]
fn recorded(defect: Defect, planted: &str, schedule: &str, name: &str) -> (Shared, Vec<String>) {
    let (_dir, world, _seen, result) = r2_run(defect, schedule, false);
    let records = crate::model_trace::finish();
    if let Err(reason) = result {
        world.borrow().fail(&reason);
    }
    eprintln!(
        "--- replay as executed ---\n{}---",
        world.borrow().executed_text()
    );
    let mut lines = vec![trace_header(planted)];
    lines.extend(records);
    if let Some(dir) = std::env::var_os("MQTTIUMD_MODEL_TRACE_DIR") {
        let path = std::path::Path::new(&dir).join(name);
        std::fs::write(&path, lines.join("\n") + "\n").unwrap();
        eprintln!("trace written to {}", path.display());
    }
    (world, lines)
}

/// The actors of a recorded trace, from its records.
#[cfg(feature = "model-trace")]
fn trace_actors(lines: &[String]) -> std::collections::BTreeSet<String> {
    lines[1..]
        .iter()
        .map(|line| {
            let row: serde_json::Value = serde_json::from_str(line).unwrap();
            row["actor"].as_str().unwrap().to_owned()
        })
        .collect()
}

#[cfg(feature = "model-trace")]
#[test]
fn r2_records_a_trace_of_the_shard_stop_family() {
    let (world, lines) = recorded(Defect::None, "none", R2_TRACE, "r2.ndjson");
    let world = world.borrow();
    assert_eq!(world.outcomes(), R2_TRACE_OUTCOMES);
    assert!(matches!(world.stop_result, Some(Ok(()))), "a clean stop");
    assert_eq!(
        trace_actors(&lines),
        ["coord", "shard1", "shard2", "writer"]
            .map(String::from)
            .into(),
    );
}

/// The planted missing re-drain, recorded without the step that stops R2
/// on it: the trace of a wrong behaviour, which the checker must refuse.
#[cfg(feature = "model-trace")]
#[test]
fn r2_records_the_trace_of_a_shard_that_skips_its_redrain() {
    let schedule = R2_TRACE.replace("check-marked-before-exit 0\n", "");
    let (world, _lines) = recorded(
        Defect::SkipRedrain,
        "skip-redrain",
        &schedule,
        "r2-skip-redrain.ndjson",
    );
    let world = world.borrow();
    assert!(matches!(world.shard_exit(0), Some(Ok(()))));
    assert!(matches!(world.stop_result, Some(Ok(()))), "a clean stop");
}

/// The journal's `stopped` record fails to be written: the run is not
/// clean, and its trace must not say it is.
#[cfg(feature = "model-trace")]
#[test]
fn r2_records_no_clean_outcome_when_the_stopped_record_fails() {
    let schedule = R2_TRACE.replace("stop-run\n", "fail-stopped-write\nstop-run\n");
    let (world, lines) = recorded(
        Defect::None,
        "stopped-write-fails",
        &schedule,
        "r2-stopped-fails.ndjson",
    );
    assert!(
        matches!(world.borrow().stop_result, Some(Err(_))),
        "the failed stopped record fails the stop"
    );
    let report: serde_json::Value = serde_json::from_str(lines.last().unwrap()).unwrap();
    assert_eq!(report["action"], "CoordReport");
    assert_eq!(report["obs"]["outcome"], "incomplete", "{report}");
}
