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
