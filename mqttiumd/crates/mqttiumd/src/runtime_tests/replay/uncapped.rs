//! Model `MDeadlineWait`, configuration `current-infinite-cap`, replayed
//! at K = 0 with the coordinator's idle tick removed (`UNCAPPED_IDLE`):
//! a pass finds the writer's control lane full, so its request (a
//! message-expiry sweep) stays with it and the pass makes no progress;
//! the coordinator waits with no time bound. The writer takes one turn,
//! which frees places of the lane; no client, timer or other producer
//! acts. The coordinator must be enabled by that release alone (a step
//! of a waiting actor needs its `Wake` pending) and its next pass must
//! send the request. Released behaviour, before the lane signalled its
//! space (record of the model): the wait ends only at the tick.
use super::*;

/// The writer boots, the coordinator recovers and registers its receipts,
/// listens, then waits with its wake clear (as `r1`).
const START: &str = "
writer
coord
coord
writer
writer
coord
coord
writer
advance 1
coord
advance 1
coord
coord
coord
";

/// The removal of the tick, kept for this thread until the replay ends.
struct Uncapped;

impl Uncapped {
    fn on() -> Self {
        crate::runtime::UNCAPPED_IDLE.with(|uncapped| uncapped.set(true));
        Self
    }
}

impl Drop for Uncapped {
    fn drop(&mut self) {
        crate::runtime::UNCAPPED_IDLE.with(|uncapped| {
            uncapped.set(std::env::var_os("MQTTIUMD_UNCAPPED_IDLE").is_some_and(|v| v == "1"));
        });
    }
}

fn actions() -> Actions {
    Rc::new(RefCell::new(
        move |world: &mut World, words: &[&str]| match words {
            ["fill-control-lane"] => {
                let runtime = world.runtime.as_ref()?;
                let writer = threaded(runtime);
                let mut filled = 0;
                while writer
                    .control_sender
                    .try_send(crate::writer::ControlRequest::Barrier)
                    .is_ok()
                {
                    filled += 1;
                }
                Some(Ok(format!("{filled} barriers fill the control lane")))
            }
            ["expect-wait-for-a-signal"] => {
                let runtime = world.runtime.as_ref()?;
                Some(match runtime.tick_obligation() {
                    Some(obligation) => Err(format!("the tick applies: {obligation}")),
                    None => match world.state(Actor::Coord) {
                        State::Waiting { until: None } => Ok("waits for a signal only".into()),
                        other => Err(format!("the coordinator is {}", describe(other))),
                    },
                })
            }
            ["obligation"] => {
                let runtime = world.runtime.as_ref()?;
                Some(Ok(format!("{:?}", runtime.tick_obligation())))
            }
            ["coord-rest"] => {
                // The coordinator's passes until it waits.
                let mut outcomes = Vec::new();
                while world.state(Actor::Coord) == State::Ready && outcomes.len() < 16 {
                    match world.step(Actor::Coord) {
                        Ok(outcome) => outcomes.push(outcome),
                        Err(error) => return Some(Err(error)),
                    }
                }
                Some(Ok(outcomes.join(" / ")))
            }
            ["expect-sweep-sent"] => {
                let runtime = world.runtime.as_ref()?;
                Some(if runtime.message_expiry_request.is_some() {
                    Ok("the sweep is with the writer".into())
                } else {
                    Err("the sweep was not sent".into())
                })
            }
            _ => None,
        },
    ))
}

#[test]
fn a_full_writer_lane_releases_a_coordinator_that_waits_without_a_tick() {
    let dir = Directory::new("uncapped");
    let _uncapped = Uncapped::on();
    let schedule = format!(
        "mqttiumd-replay/v1 scenario=current-infinite-cap k=0 store=sqlite\n{START}
obligation
fill-control-lane
advance 100
coord
coord-rest
obligation
expect-wait-for-a-signal
writer
coord
expect-sweep-sent
stop-run
writer
writer
poll
"
    );
    let world = world(&dir.0, &schedule);
    let result = try_run(&world, &schedule, &actions());
    let executed = world.borrow().executed_text();
    eprintln!("--- replay as executed ---\n{executed}---");
    result.unwrap();
}

/// The actions of `actions`, with the counts of another thread and the
/// summaries of the journal at `journal`.
fn counting_actions(journal: PathBuf) -> Actions {
    let shared = actions();
    Rc::new(RefCell::new(
        move |world: &mut World, words: &[&str]| match words {
            ["count-elsewhere", count] => {
                let Ok(count) = count.parse::<u32>() else {
                    return Some(Err(format!("count {count:?}")));
                };
                let runtime = world.runtime.as_ref()?;
                let producer = runtime.events.at_level_for_test(crate::events::Level::Ops);
                std::thread::spawn(move || {
                    for _ in 0..count {
                        producer.tally("frame_written");
                    }
                })
                .join()
                .unwrap();
                Some(Ok(format!("{count} frames counted by another thread")))
            }
            ["expect-wait-ms", ms] => {
                let Ok(ms) = ms.parse::<u128>() else {
                    return Some(Err(format!("wait {ms:?}")));
                };
                Some(match world.state(Actor::Coord) {
                    State::Waiting { until: Some(until) }
                        if until
                            .saturating_duration_since(crate::mono::now())
                            .as_millis()
                            == ms =>
                    {
                        Ok(format!("waits {ms}ms"))
                    }
                    other => Err(format!("the coordinator is {}", describe(other))),
                })
            }
            ["expect-summaries", expected @ ..] => {
                let summaries: Vec<String> = std::fs::read_to_string(&journal)
                    .unwrap()
                    .lines()
                    .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                    .filter(|record| record["kind"] == "counters")
                    .map(|record| record["details"]["counts"].to_string())
                    .collect();
                Some(if summaries == expected {
                    Ok(format!("{} summaries", summaries.len()))
                } else {
                    Err(format!("summaries {summaries:?}"))
                })
            }
            _ => shared.borrow_mut()(world, words),
        },
    ))
}

/// Without the tick, the counters summary is owed only while a count is
/// unwritten: an idle coordinator waits for a signal only; a count made
/// by another thread signals it; its next pass owes the summary one
/// interval later and waits until then; the pass at that instant writes
/// the exact count once, and the coordinator waits for a signal again.
#[test]
fn a_count_made_elsewhere_owes_one_summary_to_a_coordinator_that_waits_without_a_tick() {
    let dir = Directory::new("uncapped-counters");
    let _uncapped = Uncapped::on();
    let schedule = format!(
        "mqttiumd-replay/v1 scenario=uncapped-counters k=0 store=sqlite\n{START}
advance 100
coord
coord-rest
obligation
expect-wait-for-a-signal
expect-summaries
count-elsewhere 3
coord
expect-wait-ms 1000
expect-summaries
advance 1000
coord
expect-summaries {{\"frame_written\":\"3\"}}
coord-rest
expect-wait-for-a-signal
stop-run
writer
writer
writer
poll
"
    );
    let world = world(&dir.0, &schedule);
    let result = try_run(
        &world,
        &schedule,
        &counting_actions(dir.0.join("events.jsonl")),
    );
    let executed = world.borrow().executed_text();
    eprintln!("--- replay as executed ---\n{executed}---");
    result.unwrap();
}
