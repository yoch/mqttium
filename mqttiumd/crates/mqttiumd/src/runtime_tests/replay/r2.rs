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
//! a shard thread left running offers work on each lane: the closed one
//! refuses it, the open one takes it. The writer must commit what it took
//! before it takes `Stop`, commit nothing of a shard after, and publish
//! `Stopped` before it exits.
//!
//! What R2 does not cover: a shard left running past the stop deadline
//! (`two_shard_stop`, real threads and time), the race of `Empty` and the
//! stop load under real preemption (`a_shard_drains_a_message_enqueued_
//! between_empty_and_stop`) and its exhaustive check (Loom).
use super::*;
use crate::delivery_shard::{AFTER_FIRST_EMPTY, CoordToShard, SKIP_REDRAIN_ON_STOP, ShardTest};
use crate::writer::{BEFORE_GROUP_COMMIT, Member, Request};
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
const R2_OUTCOMES: [&str; 26] = [
    "writer # boot offered",
    "coord # booted",
    "coord # recovery asked",
    "writer # again",
    "writer # wait 100ms",
    "keep-shard-senders # kept when the shards are built",
    "coord # recovered",
    "coord # 2 shards built",
    "shard 0 # registering; wait 2ms",
    "shard 1 # registering; wait 2ms",
    "writer # by signal; wait 100ms",
    "shard 0 # by signal; registered; readiness sent",
    "shard 1 # by signal; registered; readiness sent",
    "coord # shards ready",
    "coord # wait 20ms",
    "arm-marker-at-first-empty 0 # armed",
    "shard 0 # exit ok",
    "check-marked-before-exit 0 # the marker ran before the exit",
    "stop-run # stop path exit ok",
    "shard 1 # exit ok",
    "poll # the stop wait polls again",
    " # lanes of shard 0 closed: shard 0 refused, shard 1 took a session open",
    " # lanes of shard 1 closed: shard 1 refused",
    "writer # by signal; again",
    "writer # exit ok; 1 unread by the coordinator",
    "poll # the stop wait polls again",
];

/// What the seams of one run of R2 saw.
#[derive(Default)]
struct Seen {
    marked: Arc<AtomicBool>,
    /// Each group the writer committed: the pass, then each member's
    /// owner lane and operation.
    groups: Vec<(usize, Vec<(usize, OperationId)>)>,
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

/// The scenario's actions and seams, on `world`.
fn r2_actions(world: &Shared, seen: &Rc<RefCell<Seen>>) -> Actions {
    let (seam_world, seam_seen) = (Rc::clone(world), Rc::clone(seen));
    crate::writer::BETWEEN_SHARD_LANE_CLOSES.with(|seam| {
        *seam.borrow_mut() = Some(Box::new(move |closed: usize| {
            let world = seam_world.borrow();
            let offer = |shard: usize, request: Request| {
                world.shard_request_senders[shard].try_send(request).is_ok()
            };
            let grant = seam_seen.borrow().grant.expect("taken at the marker");
            let request = || late_open(grant, 1).0;
            let note = if closed == 0 {
                let refused = !offer(0, request());
                let took = offer(1, request());
                format!(
                    "lanes of shard 0 closed: shard 0 {}, shard 1 {}",
                    if refused { "refused" } else { "TOOK" },
                    if took {
                        "took a session open"
                    } else {
                        "REFUSED"
                    },
                )
            } else {
                let refused = !offer(1, request());
                format!(
                    "lanes of shard 1 closed: shard 1 {}",
                    if refused { "refused" } else { "TOOK" },
                )
            };
            drop(world);
            seam_world.borrow_mut().note(note);
        }));
    });
    let (commit_turn, commit_seen) = (Rc::clone(&world.borrow().writer_turn), Rc::clone(seen));
    BEFORE_GROUP_COMMIT.with(|seam| {
        *seam.borrow_mut() = Some(Box::new(move |members: &[Member]| {
            commit_seen.borrow_mut().groups.push((
                commit_turn.get(),
                members
                    .iter()
                    .map(|member| (member.owner_lane(), member.operation()))
                    .collect(),
            ));
        }));
    });
    let seen = Rc::clone(seen);
    Rc::new(RefCell::new(
        move |world: &mut World, words: &[&str]| match words {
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
                            stop.store(true, std::sync::atomic::Ordering::Release);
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
        BEFORE_GROUP_COMMIT.with(|seam| seam.borrow_mut().take());
        AFTER_FIRST_EMPTY.with(|point| point.borrow_mut().take());
        SKIP_REDRAIN_ON_STOP.with(|planted| planted.set(false));
    }
}

/// One run of R2; with `skip_redrain`, the shards take an `Empty` read
/// before `stop` as final.
fn r2(skip_redrain: bool) -> (Directory, Shared, Rc<RefCell<Seen>>, Result<(), String>) {
    let dir = Directory::new("r2");
    let world = world(&dir.0, R2);
    let seen: Rc<RefCell<Seen>> = Rc::default();
    let actions = r2_actions(&world, &seen);
    let _seams = Seams;
    SKIP_REDRAIN_ON_STOP.with(|planted| planted.set(skip_redrain));
    let result = try_run(&world, R2, &actions);
    (dir, world, seen, result)
}

#[test]
fn r2_shards_stop_after_their_last_message_and_the_writer_after_its_accepted_work() {
    let (dir, world, seen, result) = r2(false);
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
    // The work shard 1's lane took between the closes was committed by a
    // pass no later than the one that took Stop, and no pass after it
    // committed anything.
    let stop_turn = world.writer_stop_turn.expect("the writer took Stop");
    let seen = seen.borrow();
    let (_, late) = &late_open(seen.grant.unwrap(), 1);
    let late_group = seen
        .groups
        .iter()
        .find(|(_, members)| members.iter().any(|(_, operation)| operation == late))
        .unwrap_or_else(|| {
            panic!(
                "the accepted session open was not committed: groups {:?}, Stop in pass {stop_turn}",
                seen.groups
            )
        });
    assert_eq!(late_group.1, [(2, *late)], "alone, from shard 1's lane");
    assert!(late_group.0 <= stop_turn, "{:?} after Stop", seen.groups);
    assert!(
        seen.groups.iter().all(|(turn, _)| *turn <= stop_turn),
        "a group committed after Stop: {:?}",
        seen.groups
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
    let (_dir, world, _seen, result) = r2(true);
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
