//! Seeded campaigns (Slice 6): the replay world of this module driven by a
//! generator instead of a written schedule.
//!
//! From a `u64` seed and a scenario (`Spec`), the generator writes the
//! schedule one line at a time while it runs (`World::feed`): the clients'
//! actions of a small MQTT 5.0 workload and, at each point, the choice of
//! the next line among those enabled, drawn from the seed. The run is an
//! ordinary `mqttiumd-replay/v1` schedule whose header adds `seed=` and
//! `scheduler=`; kept as text, it replays through `try_run` with the
//! actions of this module and no generator, line for line.
//!
//! The scheduler (`SCHEDULER`) draws uniformly among the enabled
//! candidates: each actor the replay's rules enable (`World::enabled`),
//! the acceptor when a connection waits for it, each client action whose
//! precondition holds, and, with faults, a planted fault or a time
//! advance. A time advance is otherwise drawn only when nothing else is
//! enabled, and goes to the earliest instant at which an actor's wait, its
//! pause or a start-up deadline ends, or the coordinator's first armed
//! deadline falls: time never moves for nothing. No priority scheduler:
//! no probability of detection is claimed, and the coverage of a campaign
//! is the list of transitions its seeds reached (`Transition`).
//!
//! Transport facts are named: every client packet is followed by `expect
//! queued <client> <kind>` (the packet queued for the coordinator, or an
//! acknowledgement routed to its shard), a client's close by `expect ended
//! <client>`, and every step of an actor by `settle`, which waits,
//! passively, until each transport rests (`Connection::settle_for_test`):
//! it asks no run of a reactor, so a lost wake-up of a transport shows as
//! a failed `settle`, not as a repaired run. A transport has rested once
//! its task finished only when its reactor also signalled the core after
//! it. What a step asks of a transport runs after the step (`StepGate`),
//! and before the next `settle`: the candidates enabled at a choice depend
//! on the schedule alone. Client reads (`read
//! <client>`) take, without blocking, what the rested transports wrote.
//! No line sleeps: the waits are bounded passive observations.
//!
//! Late transport facts are schedule states: with faults, the seed may
//! hold a connection's input (`hold-input`: what the client sends stays
//! in the kernel, the packet's named fact is kept for the release) or its
//! output (`hold-output`: frames stay in the output queue), and release
//! it at a later seeded step. A PUBACK sent and not yet read when a
//! takeover or a stop is stepped is such a state.
//!
//! A run ends by the coordinator's stop path (`stop-run`) once the clients'
//! scripts are done and nothing is enabled any more without time; a run
//! with no enabled candidate while a client still waits, or that exceeds
//! `STEP_BUDGET` lines, fails with its schedule. The oracles (`verdicts`)
//! are then checked on the wire log, the journal and the store, and a
//! second, generated run reopens the store with each persistent session
//! (`reopen_spec`).
use super::*;
use crate::delivery_shard::{ShardTest, SteppedShard};
use crate::writer::{
    LIFECYCLE_FAULT, LifecycleFault, STORE_FAULT, STORE_FAULT_FIRED, StoreFault, WRITER_STEPS,
    WriterStep,
};
use std::collections::BTreeSet;

mod runner;
mod tests;

/// The version of the generator and of its choice rules: a kept schedule
/// names it, and a change to either gives the same seed another run.
pub(super) const SCHEDULER: &str = "s6-uniform/6";

thread_local! {
    /// The session clock of a campaign of session time: the replay world
    /// reads it instead of the system's, and `session-advance` moves it.
    /// It lives across a run and the reopen of its store.
    pub(super) static SESSION_CLOCK: RefCell<Option<Arc<crate::session_time::testing::FakeClock>>> =
        const { RefCell::new(None) };
    /// A planted defect: the broker's session clock does not move when
    /// the schedule says it does.
    pub(super) static SESSION_CLOCK_STOPPED: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// The domain and first tick of a campaign's session clock.
const SESSION_DOMAIN: [u8; 32] = [0x5e; 32];
pub(super) const SESSION_TICK0: u64 = 1_000_000_000_000;

/// Installs a fresh session clock for a campaign of session time.
pub(super) fn install_session_clock() {
    SESSION_CLOCK.with(|clock| {
        *clock.borrow_mut() = Some(Arc::new(crate::session_time::testing::FakeClock::new(
            mqttiumd_store_api::SessionClockReading {
                domain: SESSION_DOMAIN,
                tick: SESSION_TICK0,
            },
        )));
    });
}

/// Moves the campaign's session clock `seconds` forward; none installed,
/// an error.
fn advance_session_clock(seconds: u64) -> Result<u64, String> {
    use crate::session_time::SessionClock;
    SESSION_CLOCK.with(|clock| {
        let clock = clock.borrow();
        let clock = clock.as_ref().ok_or("no session clock installed")?;
        let mut reading = clock.read().map_err(|error| format!("{error:?}"))?;
        reading.tick += seconds * 1_000_000_000;
        if !SESSION_CLOCK_STOPPED.with(std::cell::Cell::get) {
            clock.set(reading);
        }
        Ok(reading.tick)
    })
}

/// The most lines a generated run executes before it fails as stuck.
pub(super) const STEP_BUDGET: usize = 4000;

/// The most consecutive time advances while a client still waits for
/// the broker before the run fails as idle.
const IDLE_ADVANCES: usize = 400;

/// The most time advances of the final drain, once the scripts are done.
const DRAIN_ADVANCES: usize = 8;

// ---- the seed ------------------------------------------------------------

/// SplitMix64.
#[derive(Clone)]
pub(super) struct Rng(u64);

impl Rng {
    pub(super) fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub(super) fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    pub(super) fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    pub(super) fn chance(&mut self, numerator: u64, denominator: u64) -> bool {
        self.next() % denominator < numerator
    }
}

// ---- the scenario ----------------------------------------------------------

/// The workload families.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Family {
    /// A persistent subscriber, a publisher of QoS 0 and QoS 1 messages,
    /// the subscriber possibly leaving and resuming.
    PubSub,
    /// Several clients opening at once, one of them with a Will, then
    /// publishing to each other.
    Opens,
    /// A client taken over by a second connection of its client id.
    Takeover,
    /// A client with a Will lost by a close, observed by a subscriber.
    Will,
    /// The reopen of a store: each persistent session resumes and drains.
    Reopen,
    /// One publisher's stream of QoS 1 messages on one topic to a
    /// persistent subscriber with a small Receive Maximum, the publisher
    /// sending the next one before the answer to the last.
    Ordered,
    /// QoS 2 exchanges in both directions, the subscriber and the
    /// publisher each leaving in the middle of one and resuming it.
    Qos2,
    /// Publications and a Will for a persistent subscriber while it is
    /// offline, then resumes that may end before their discovery does:
    /// a second resume, a takeover.
    Offline,
    /// Retained messages of QoS 0, 1 and 2, a value cleared, subscribers
    /// before and after them, one of them persistent and offline while
    /// they are published.
    Retained,
    /// Session time: finite Session Expiry Intervals, overridden or not
    /// by the DISCONNECT, publications with a Message Expiry Interval,
    /// some retained, a subscriber with a small Receive Maximum, and the
    /// session clock moved while they wait.
    Expiry,
}

impl Family {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::PubSub => "pubsub",
            Self::Opens => "opens",
            Self::Takeover => "takeover",
            Self::Will => "will",
            Self::Reopen => "reopen",
            Self::Ordered => "ordered",
            Self::Qos2 => "qos2",
            Self::Offline => "offline",
            Self::Retained => "retained",
            Self::Expiry => "expiry",
        }
    }
}

/// What a campaign runs: a family, its shards and whether faults are drawn.
#[derive(Clone, Copy, Debug)]
pub(super) struct Spec {
    pub(super) family: Family,
    pub(super) k: usize,
    pub(super) faults: bool,
    /// The answer of one store command of a drawn kind is undecided, then
    /// resolved at a later seeded step (`fault store`).
    pub(super) undecided: bool,
    /// The run stops early, just after a drawn kind of step: a writer
    /// commit, an output held, a takeover's CONNECT, a PUBACK sent, a
    /// shard's step, an undecided store answer planted.
    pub(super) stops: bool,
    /// The writer forms no group: each command is persisted alone, by its
    /// single-command path.
    pub(super) single: bool,
}

/// One client action of a script.
#[derive(Clone, Debug)]
enum Op {
    Open {
        clean: bool,
        persistent: bool,
        will: Option<(String, String)>,
        /// The Receive Maximum asked, none for the default.
        receive_max: Option<u16>,
    },
    Subscribe {
        filter: String,
        qos: u8,
    },
    Publish {
        topic: String,
        qos: u8,
        /// It takes the packet identifier of an exchange of its client id
        /// that completed, as soon as one has.
        reuse: bool,
    },
    /// A retained publication; with no payload, it clears the topic's
    /// retained value.
    Retain {
        topic: String,
        qos: u8,
        clear: bool,
    },
    Unsubscribe {
        filter: String,
    },
    /// A resumed session sends again what its QoS 2 exchanges left
    /// undone: the PUBLISH not answered, with DUP, or the PUBREL.
    Resume,
    /// DISCONNECT, reason 0x00 (the Will discarded).
    Leave,
    /// The client shuts its socket with no DISCONNECT.
    Close,
    /// An open of a session that outlives its connection by `expiry`
    /// seconds.
    OpenFor {
        expiry: u32,
        receive_max: Option<u16>,
    },
    /// DISCONNECT, reason 0x00, its Session Expiry Interval set to
    /// `expiry`.
    LeaveFor {
        expiry: u32,
    },
    /// A publication with a Message Expiry Interval, retained or not.
    PublishFor {
        topic: String,
        qos: u8,
        expiry: Option<u32>,
        retain: bool,
    },
}

/// When a script may start.
#[derive(Clone, Copy, Debug)]
enum Start {
    Now,
    /// Once script `n` is done.
    AfterDone(usize),
    /// Once script `n` has its CONNACK 0x00.
    AfterConnected(usize),
    /// Once script `n` has a SUBACK granting a subscription.
    AfterSubscribed(usize),
}

/// The actions of one client connection, in order.
#[derive(Clone, Debug)]
struct Script {
    name: String,
    client_id: String,
    start: Start,
    ops: Vec<Op>,
    /// The script sends its next publication before the answer to the
    /// last: it waits for its PUBACKs only at its end.
    pipelined: bool,
    /// The script leaves only once it acknowledged a delivery, or once
    /// the scripts that do not wait for it are done.
    ack_before_leave: bool,
}

fn open(persistent: bool) -> Op {
    Op::Open {
        clean: false,
        persistent,
        will: None,
        receive_max: None,
    }
}

/// The scripts of a seed's workload.
fn workload(spec: &Spec, rng: &mut Rng, reopen_ids: &[String]) -> Vec<Script> {
    let undecided = spec.undecided;
    let topic = |rng: &mut Rng| -> String { ["t/a", "t/b", "u/a"][rng.below(3)].to_owned() };
    let qos = |rng: &mut Rng| -> u8 { u8::from(rng.chance(3, 4)) };
    match spec.family {
        Family::PubSub => {
            let mut sub = vec![
                open(true),
                Op::Subscribe {
                    filter: ["t/#", "t/a", "t/+"][rng.below(3)].to_owned(),
                    qos: 1,
                },
            ];
            let resumes = rng.chance(1, 2);
            // With a fault of the store, the subscriber may unsubscribe.
            if undecided && rng.chance(1, 4) {
                sub.push(Op::Unsubscribe {
                    filter: match &sub[1] {
                        Op::Subscribe { filter, .. } => filter.clone(),
                        _ => unreachable!(),
                    },
                });
            }
            if resumes {
                sub.push(if rng.chance(1, 2) {
                    Op::Leave
                } else {
                    Op::Close
                });
            }
            let mut publisher = vec![open(rng.chance(1, 2))];
            for _ in 0..1 + rng.below(4) {
                publisher.push(Op::Publish {
                    topic: topic(rng),
                    qos: qos(rng),
                    reuse: false,
                });
            }
            if rng.chance(1, 2) {
                publisher.push(Op::Leave);
            }
            let mut scripts = vec![
                Script {
                    name: "S".into(),
                    client_id: "s".into(),
                    start: Start::Now,
                    ops: sub,
                    pipelined: false,
                    ack_before_leave: false,
                },
                Script {
                    name: "P".into(),
                    client_id: "p".into(),
                    start: if rng.chance(1, 2) {
                        Start::AfterConnected(0)
                    } else {
                        Start::Now
                    },
                    ops: publisher,
                    pipelined: false,
                    ack_before_leave: false,
                },
            ];
            // A subscriber that left comes back, or stays away until the
            // stop, its messages kept by the store.
            if resumes && rng.chance(2, 3) {
                scripts.push(Script {
                    name: "S2".into(),
                    client_id: "s".into(),
                    start: Start::AfterDone(0),
                    ops: vec![open(true)],
                    pipelined: false,
                    ack_before_leave: false,
                });
            }
            scripts
        }
        Family::Opens => {
            let clients = 2 + rng.below(2);
            (0..clients)
                .map(|index| {
                    let name = ["A", "B", "C"][index];
                    let mut ops = vec![Op::Open {
                        clean: rng.chance(1, 4),
                        persistent: rng.chance(3, 4),
                        will: (index == 0 && rng.chance(1, 2))
                            .then(|| ("w/a".to_owned(), "will-a".to_owned())),
                        receive_max: None,
                    }];
                    if rng.chance(1, 2) {
                        ops.push(Op::Subscribe {
                            filter: "t/#".into(),
                            qos: 1,
                        });
                    }
                    for _ in 0..rng.below(3) {
                        ops.push(Op::Publish {
                            topic: topic(rng),
                            qos: qos(rng),
                            reuse: false,
                        });
                    }
                    Script {
                        name: name.into(),
                        client_id: name.to_lowercase(),
                        start: Start::Now,
                        ops,
                        pipelined: false,
                        ack_before_leave: false,
                    }
                })
                .collect()
        }
        Family::Takeover => {
            let mut first = vec![
                open(true),
                Op::Subscribe {
                    filter: "t/#".into(),
                    qos: 1,
                },
            ];
            if rng.chance(1, 2) {
                first.push(Op::Publish {
                    topic: "t/a".into(),
                    qos: 1,
                    reuse: false,
                });
            }
            let mut publisher = vec![open(false)];
            for _ in 0..1 + rng.below(3) {
                publisher.push(Op::Publish {
                    topic: "t/a".into(),
                    qos: qos(rng),
                    reuse: false,
                });
            }
            vec![
                Script {
                    name: "A".into(),
                    client_id: "a".into(),
                    start: Start::Now,
                    ops: first,
                    pipelined: false,
                    ack_before_leave: false,
                },
                Script {
                    name: "A2".into(),
                    client_id: "a".into(),
                    // At once, or once the publisher is done, its messages
                    // delivered to A or on their way.
                    start: if rng.chance(1, 2) {
                        Start::AfterConnected(0)
                    } else {
                        Start::AfterDone(2)
                    },
                    ops: vec![Op::Open {
                        clean: rng.chance(1, 3),
                        persistent: true,
                        will: None,
                        receive_max: None,
                    }],
                    pipelined: false,
                    ack_before_leave: false,
                },
                Script {
                    name: "P".into(),
                    client_id: "p".into(),
                    start: if rng.chance(1, 2) {
                        Start::AfterConnected(0)
                    } else {
                        Start::Now
                    },
                    ops: publisher,
                    pipelined: false,
                    ack_before_leave: false,
                },
            ]
        }
        Family::Will => {
            let mut will = vec![Op::Open {
                clean: false,
                persistent: false,
                will: Some(("w/x".into(), "will-w".into())),
                receive_max: None,
            }];
            if rng.chance(1, 2) {
                will.push(Op::Publish {
                    topic: "w/y".into(),
                    qos: qos(rng),
                    reuse: false,
                });
            }
            will.push(if rng.chance(3, 4) {
                Op::Close
            } else {
                Op::Leave
            });
            // With a store fault: a second subscriber, persistent or not,
            // whose subscription races the Will's admission and commit,
            // or who connects once it is published.
            let late = (undecided && rng.chance(2, 3)).then(|| Script {
                name: "T".into(),
                client_id: "t".into(),
                start: if rng.chance(1, 2) {
                    Start::AfterConnected(1)
                } else {
                    Start::AfterDone(1)
                },
                ops: vec![
                    open(rng.chance(1, 2)),
                    Op::Subscribe {
                        filter: ["w/#", "w/x"][rng.below(2)].into(),
                        qos: 1,
                    },
                ],
                pipelined: false,
                ack_before_leave: false,
            });
            let mut scripts = vec![
                Script {
                    name: "S".into(),
                    client_id: "s".into(),
                    start: Start::Now,
                    ops: vec![
                        open(true),
                        Op::Subscribe {
                            filter: "w/#".into(),
                            qos: 1,
                        },
                    ],
                    pipelined: false,
                    ack_before_leave: false,
                },
                Script {
                    name: "W".into(),
                    client_id: "w".into(),
                    start: if rng.chance(2, 3) {
                        Start::AfterConnected(0)
                    } else {
                        Start::Now
                    },
                    ops: will,
                    pipelined: false,
                    ack_before_leave: false,
                },
            ];
            scripts.extend(late);
            scripts
        }
        Family::Reopen => reopen_ids
            .iter()
            .enumerate()
            .map(|(index, id)| Script {
                name: format!("R{index}"),
                client_id: id.clone(),
                start: Start::Now,
                ops: vec![open(true)],
                pipelined: false,
                ack_before_leave: false,
            })
            .collect(),
        Family::Ordered => ordered_workload(rng),
        Family::Qos2 => qos2_workload(rng),
        Family::Offline => offline_workload(rng),
        Family::Retained => retained_workload(rng),
        Family::Expiry => expiry_workload(rng),
    }
}

/// The expiry family: a subscriber of `x/#` whose session outlives its
/// connection by a few seconds, possibly with Receive Maximum 1, which
/// leaves (by a close, a DISCONNECT, or a DISCONNECT that changes the
/// interval, to zero included) and resumes, once or twice; a publisher of
/// one to four messages, QoS 0 or 1, most with a Message Expiry Interval,
/// some retained; sometimes a late subscriber of the retained values.
fn expiry_workload(rng: &mut Rng) -> Vec<Script> {
    let expiry = [1, 2, 5, 30][rng.below(4)];
    let receive_max = if rng.chance(1, 2) { Some(1) } else { None };
    let leave = |rng: &mut Rng| match rng.below(4) {
        0 => Op::Close,
        1 => Op::Leave,
        _ => Op::LeaveFor {
            expiry: [0, 1, 3, 60][rng.below(4)],
        },
    };
    let mut sub = vec![
        Op::OpenFor {
            expiry,
            receive_max,
        },
        Op::Subscribe {
            filter: "x/#".into(),
            qos: 1,
        },
    ];
    let leaves_early = rng.chance(2, 3);
    if leaves_early {
        sub.push(leave(rng));
    }
    let mut publisher = vec![open(false)];
    for _ in 0..1 + rng.below(4) {
        publisher.push(Op::PublishFor {
            topic: ["x/a", "x/b"][rng.below(2)].into(),
            qos: u8::from(rng.chance(3, 4)),
            expiry: [None, Some(1), Some(2), Some(4), Some(30)][rng.below(5)],
            retain: rng.chance(1, 4),
        });
    }
    let mut scripts = vec![
        Script {
            name: "S".into(),
            client_id: "s".into(),
            start: Start::Now,
            ops: sub,
            pipelined: false,
            ack_before_leave: false,
        },
        Script {
            name: "P".into(),
            client_id: "p".into(),
            start: if leaves_early && rng.chance(1, 2) {
                Start::AfterDone(0)
            } else {
                Start::AfterSubscribed(0)
            },
            ops: publisher,
            pipelined: rng.chance(1, 2),
            ack_before_leave: false,
        },
    ];
    // The resume, once the publisher is done or at once; it may itself
    // leave, and a last one resume.
    let mut resume = vec![Op::OpenFor {
        expiry: [1, 5, 30][rng.below(3)],
        receive_max,
    }];
    let again = rng.chance(1, 3);
    if again {
        resume.push(leave(rng));
    }
    if leaves_early || rng.chance(1, 2) {
        scripts.push(Script {
            name: "S2".into(),
            client_id: "s".into(),
            start: if leaves_early && rng.chance(1, 2) {
                Start::AfterDone(1)
            } else {
                Start::AfterDone(0)
            },
            ops: resume,
            pipelined: false,
            ack_before_leave: false,
        });
        if again {
            let index = scripts.len() - 1;
            scripts.push(Script {
                name: "S3".into(),
                client_id: "s".into(),
                start: Start::AfterDone(index),
                ops: vec![Op::OpenFor {
                    expiry: 30,
                    receive_max,
                }],
                pipelined: false,
                ack_before_leave: false,
            });
        }
    }
    if rng.chance(1, 3) {
        scripts.push(Script {
            name: "L".into(),
            client_id: "l".into(),
            start: Start::AfterDone(1),
            ops: vec![
                open(false),
                Op::Subscribe {
                    filter: "x/#".into(),
                    qos: 1,
                },
            ],
            pipelined: false,
            ack_before_leave: false,
        });
    }
    scripts
}

/// The retained family: an early subscriber, persistent, which may leave
/// before the retained messages are published and resume after; a
/// publisher of one to four retained messages of QoS 0, 1 or 2 on two
/// topics, the last possibly clearing a value; a late subscriber, which
/// subscribes once they are published or while they are, and may
/// unsubscribe and subscribe again.
fn retained_workload(rng: &mut Rng) -> Vec<Script> {
    let mut early = vec![
        open(true),
        Op::Subscribe {
            filter: "r/#".into(),
            qos: 1 + u8::from(rng.chance(1, 2)),
        },
    ];
    let early_leaves = rng.chance(1, 2);
    if early_leaves {
        early.push(if rng.chance(1, 2) {
            Op::Leave
        } else {
            Op::Close
        });
    }
    let mut publisher = vec![open(false)];
    let mut topics = Vec::new();
    for _ in 0..1 + rng.below(4) {
        let topic = ["r/a", "r/b"][rng.below(2)].to_owned();
        topics.push(topic.clone());
        publisher.push(Op::Retain {
            topic,
            qos: u8::try_from(rng.below(3)).unwrap(),
            clear: false,
        });
    }
    if rng.chance(1, 3) {
        publisher.push(Op::Retain {
            topic: topics[rng.below(topics.len())].clone(),
            qos: 1,
            clear: true,
        });
    }
    let filter = ["r/+", "r/a", "r/#"][rng.below(3)].to_owned();
    let mut late = vec![
        open(rng.chance(1, 2)),
        Op::Subscribe {
            filter: filter.clone(),
            qos: u8::try_from(rng.below(3)).unwrap(),
        },
    ];
    if rng.chance(1, 3) {
        late.push(Op::Unsubscribe {
            filter: filter.clone(),
        });
        late.push(Op::Subscribe { filter, qos: 1 });
    }
    let mut scripts = vec![
        Script {
            name: "E".into(),
            client_id: "e".into(),
            start: Start::Now,
            ops: early,
            pipelined: false,
            ack_before_leave: false,
        },
        Script {
            name: "P".into(),
            client_id: "p".into(),
            // Once the early subscriber is offline, or once it subscribed.
            start: if early_leaves && rng.chance(1, 2) {
                Start::AfterDone(0)
            } else {
                Start::AfterSubscribed(0)
            },
            ops: publisher,
            pipelined: rng.chance(1, 2),
            ack_before_leave: false,
        },
        Script {
            name: "L".into(),
            client_id: "l".into(),
            start: if rng.chance(2, 3) {
                Start::AfterDone(1)
            } else {
                Start::AfterConnected(1)
            },
            ops: late,
            pipelined: false,
            ack_before_leave: false,
        },
    ];
    if early_leaves {
        scripts.push(Script {
            name: "E2".into(),
            client_id: "e".into(),
            start: Start::AfterDone(1),
            ops: vec![open(true)],
            pipelined: false,
            ack_before_leave: false,
        });
    }
    scripts
}

/// The ordered family: a persistent subscriber with Receive Maximum 1, 2
/// or the default, which may leave and resume; a publisher that sends two
/// to four QoS 1 messages, most on one topic, most often without waiting
/// for each answer.
fn ordered_workload(rng: &mut Rng) -> Vec<Script> {
    let receive_max = [Some(1), Some(1), Some(2), None][rng.below(4)];
    let mut sub = vec![
        Op::Open {
            clean: false,
            persistent: true,
            will: None,
            receive_max,
        },
        Op::Subscribe {
            filter: if rng.chance(1, 2) { "o/t" } else { "o/#" }.into(),
            qos: 1,
        },
    ];
    let resumes = rng.chance(1, 2);
    if resumes {
        sub.push(if rng.chance(1, 2) {
            Op::Leave
        } else {
            Op::Close
        });
    }
    let mut publisher = vec![open(rng.chance(1, 2))];
    for _ in 0..2 + rng.below(3) {
        publisher.push(Op::Publish {
            topic: if rng.chance(4, 5) { "o/t" } else { "o/u" }.into(),
            qos: 1,
            reuse: false,
        });
    }
    let mut scripts = vec![
        Script {
            name: "S".into(),
            client_id: "s".into(),
            start: Start::Now,
            ops: sub,
            pipelined: false,
            ack_before_leave: rng.chance(3, 4),
        },
        Script {
            name: "P".into(),
            client_id: "p".into(),
            start: if rng.chance(3, 4) {
                Start::AfterSubscribed(0)
            } else {
                Start::AfterConnected(0)
            },
            ops: publisher,
            pipelined: rng.chance(3, 4),
            ack_before_leave: false,
        },
    ];
    if resumes {
        scripts.push(Script {
            name: "S2".into(),
            client_id: "s".into(),
            start: Start::AfterDone(0),
            ops: vec![Op::Open {
                clean: false,
                persistent: true,
                will: None,
                receive_max: if rng.chance(3, 4) { receive_max } else { None },
            }],
            pipelined: false,
            ack_before_leave: false,
        });
    }
    scripts
}

/// The QoS 2 family: a persistent subscriber of QoS 2 with Receive
/// Maximum 1, 2 or the default, which may leave in the middle of an
/// exchange and resume; a persistent publisher of one to three QoS 2
/// messages, which may leave in the middle of an exchange, resume it, and
/// publish again with the packet identifier of a completed exchange.
fn qos2_workload(rng: &mut Rng) -> Vec<Script> {
    let receive_max = [Some(1), Some(2), None][rng.below(3)];
    let mut sub = vec![
        Op::Open {
            clean: false,
            persistent: true,
            will: None,
            receive_max,
        },
        Op::Subscribe {
            filter: "q/t".into(),
            qos: 2,
        },
    ];
    let sub_resumes = rng.chance(2, 3);
    if sub_resumes {
        sub.push(if rng.chance(1, 2) {
            Op::Leave
        } else {
            Op::Close
        });
    }
    let mut publisher = vec![open(true)];
    for _ in 0..1 + rng.below(3) {
        publisher.push(Op::Publish {
            topic: "q/t".into(),
            qos: 2,
            reuse: false,
        });
    }
    let pub_resumes = rng.chance(2, 3);
    if pub_resumes {
        publisher.push(if rng.chance(1, 2) {
            Op::Leave
        } else {
            Op::Close
        });
    }
    let mut scripts = vec![
        Script {
            name: "S".into(),
            client_id: "s".into(),
            start: Start::Now,
            ops: sub,
            pipelined: false,
            ack_before_leave: rng.chance(3, 4),
        },
        Script {
            name: "P".into(),
            client_id: "p".into(),
            start: Start::AfterSubscribed(0),
            ops: publisher,
            pipelined: rng.chance(2, 3),
            ack_before_leave: false,
        },
    ];
    // The subscriber resumes now, or only at the reopen of the store.
    if sub_resumes && rng.chance(2, 3) {
        scripts.push(Script {
            name: "S2".into(),
            client_id: "s".into(),
            start: Start::AfterDone(0),
            ops: vec![Op::Open {
                clean: false,
                persistent: true,
                will: None,
                receive_max,
            }],
            pipelined: false,
            ack_before_leave: false,
        });
    }
    if pub_resumes {
        let mut ops = vec![open(true), Op::Resume];
        for _ in 0..1 + rng.below(2) {
            ops.push(Op::Publish {
                topic: "q/t".into(),
                qos: 2,
                reuse: rng.chance(2, 3),
            });
        }
        scripts.push(Script {
            name: "P2".into(),
            client_id: "p".into(),
            start: Start::AfterDone(1),
            ops,
            pipelined: false,
            ack_before_leave: false,
        });
    }
    scripts
}

/// The offline family: a persistent subscriber reads part of its
/// deliveries and goes away; while it is offline a publisher sends QoS 1
/// messages and a client with a Will is lost; the subscriber resumes, and
/// that connection may itself end, by a close or a takeover, at any
/// point of its discovery, before a last one resumes.
fn offline_workload(rng: &mut Rng) -> Vec<Script> {
    let receive_max = [Some(1), Some(2), None][rng.below(3)];
    let subscriber = |ops: Vec<Op>, name: &str, start: Start, ack: bool| Script {
        name: name.into(),
        client_id: "s".into(),
        start,
        ops,
        pipelined: false,
        ack_before_leave: ack,
    };
    let resume = Op::Open {
        clean: false,
        persistent: true,
        will: None,
        receive_max,
    };
    let mut scripts = vec![subscriber(
        vec![
            resume.clone(),
            Op::Subscribe {
                filter: "f/#".into(),
                qos: 1,
            },
            if rng.chance(1, 2) {
                Op::Leave
            } else {
                Op::Close
            },
        ],
        "S",
        Start::Now,
        false,
    )];
    // Before the subscriber leaves: deliveries it may leave unanswered.
    let mut before = vec![open(false)];
    for _ in 0..rng.below(3) {
        before.push(Op::Publish {
            topic: "f/a".into(),
            qos: 1,
            reuse: false,
        });
    }
    scripts.push(Script {
        name: "B".into(),
        client_id: "b".into(),
        start: Start::AfterSubscribed(0),
        ops: before,
        pipelined: true,
        ack_before_leave: false,
    });
    // While it is offline.
    let mut publisher = vec![open(false)];
    for _ in 0..1 + rng.below(3) {
        publisher.push(Op::Publish {
            topic: "f/a".into(),
            qos: 1,
            reuse: false,
        });
    }
    scripts.push(Script {
        name: "P".into(),
        client_id: "p".into(),
        start: Start::AfterDone(0),
        ops: publisher,
        pipelined: rng.chance(1, 2),
        ack_before_leave: false,
    });
    if rng.chance(1, 2) {
        scripts.push(Script {
            name: "W".into(),
            client_id: "w".into(),
            start: Start::AfterDone(0),
            ops: vec![
                Op::Open {
                    clean: false,
                    persistent: false,
                    will: Some(("f/w".into(), "will-w".into())),
                    receive_max: None,
                },
                Op::Close,
            ],
            pipelined: false,
            ack_before_leave: false,
        });
    }
    // The first resume, which may end before its discovery does.
    let ends = rng.chance(2, 3);
    let mut first = vec![resume.clone()];
    if ends && rng.chance(1, 2) {
        first.push(if rng.chance(1, 2) {
            Op::Leave
        } else {
            Op::Close
        });
    }
    let first_index = scripts.len();
    scripts.push(subscriber(
        first,
        "S2",
        Start::AfterDone(2),
        rng.chance(1, 2),
    ));
    if ends {
        // A last resume: once the first ended, or as a takeover.
        let start = if scripts[first_index].ops.len() > 1 && rng.chance(2, 3) {
            Start::AfterDone(first_index)
        } else {
            Start::AfterConnected(first_index)
        };
        scripts.push(subscriber(vec![resume], "S3", start, false));
    }
    scripts
}

// ---- the wire log ---------------------------------------------------------

/// A frame a client read.
#[derive(Clone, Debug)]
pub(super) enum Frame {
    Connack {
        present: bool,
        reason: u8,
    },
    Suback {
        pid: u16,
        reasons: Vec<u8>,
    },
    Puback {
        pid: u16,
        reason: u8,
    },
    Pubrec {
        pid: u16,
        reason: u8,
    },
    Pubrel {
        pid: u16,
    },
    Pubcomp {
        pid: u16,
    },
    Publish {
        topic: String,
        qos: u8,
        pid: u16,
        dup: bool,
        payload: String,
        /// The RETAIN flag: a retained value sent for a subscription.
        retain: bool,
        /// The Message Expiry Interval it carries.
        expiry: Option<u32>,
    },
    Unsuback {
        pid: u16,
    },
    Disconnect {
        reason: u8,
    },
    Other(u8),
}

/// What one client connection did and saw.
#[derive(Clone, Debug, Default)]
pub(super) struct Handle {
    pub(super) client_id: String,
    /// The CONNECT sent: clean start, persistent, at which event.
    pub(super) open: Option<(bool, bool, u64)>,
    pub(super) connack: Option<(u8, bool, u64)>,
    /// Frames read, each with the event at which it was read.
    pub(super) frames: Vec<(u64, Frame)>,
    pub(super) eof: bool,
    buffer: Vec<u8>,
    /// SUBSCRIBEs not answered: packet id, filter.
    subscribing: BTreeMap<u16, String>,
    /// UNSUBSCRIBEs not answered: packet id, filter.
    unsubscribing: BTreeMap<u16, String>,
    /// QoS 1 PUBLISHes not answered: packet id, publication index.
    publishing: BTreeMap<u16, usize>,
    /// What the client owes the broker, in the order it became owed: a
    /// packet id and the type of the answer (4 PUBACK, 5 PUBREC, 6 PUBREL,
    /// 7 PUBCOMP).
    pub(super) owed: VecDeque<(u16, u8)>,
    /// QoS 2 deliveries released on this connection (a PUBREL read) for
    /// an exchange this connection did not receive the PUBLISH of: their
    /// identifiers are in use until the PUBCOMP.
    pub(super) releasing: BTreeMap<u16, String>,
    /// The Receive Maximum its CONNECT asked, none for the default.
    pub(super) receive_max: Option<u16>,
    /// The QoS 1 deliveries read and not acknowledged yet: packet id,
    /// payload.
    pub(super) outstanding: BTreeMap<u16, String>,
    /// The PUBACKs the client sent: the payload, the event, and whether
    /// its transport took it (its `expect queued` seen).
    pub(super) acks: Vec<(String, u64, bool)>,
    /// The client sent DISCONNECT or closed its socket, at which event.
    pub(super) left: Option<u64>,
    /// The Session Expiry Interval of a session that outlives its
    /// connection by a finite time, from its CONNECT.
    pub(super) finite: Option<u32>,
    /// The Session Expiry Interval its DISCONNECT set.
    pub(super) leave_expiry: Option<u32>,
    /// The event at which it read the end of its connection.
    pub(super) eof_at: Option<u64>,
    /// The last client event before its connection, ended, was seen gone
    /// from the coordinator: the coordinator had observed its end, and
    /// read the session clock for it, by then.
    pub(super) gone_at: Option<u64>,
    /// What `expect queued` compares with: the packets of each kind its
    /// transport had queued, and the acknowledgements routed to a shard,
    /// when the last packet was sent.
    before_send: Option<(u8, usize, usize)>,
}

/// A publication a client sent, or a Will.
#[derive(Clone, Debug)]
pub(super) struct Publication {
    pub(super) handle: String,
    pub(super) topic: String,
    pub(super) qos: u8,
    pub(super) payload: String,
    pub(super) sent: u64,
    /// The PUBACK reason and when it was read.
    pub(super) acked: Option<(u8, u64)>,
    pub(super) will: bool,
    pub(super) retain: bool,
    /// Its Message Expiry Interval.
    pub(super) expiry: Option<u32>,
}

/// A subscription a client asked for.
#[derive(Clone, Debug)]
pub(super) struct Subscription {
    pub(super) handle: String,
    pub(super) client_id: String,
    pub(super) filter: String,
    pub(super) sent: u64,
    /// The SUBACK reason and when it was read.
    pub(super) granted: Option<(u8, u64)>,
    /// When its UNSUBSCRIBE was sent, and when the UNSUBACK was read.
    pub(super) unsubscribed: Option<(u64, Option<u64>)>,
}

/// The wire log of a run, written by the client actions as they execute,
/// so that a replay of a kept schedule rebuilds it.
#[derive(Default, Clone)]
pub(super) struct Wire {
    /// The client events so far.
    pub(super) event: u64,
    pub(super) handles: BTreeMap<String, Handle>,
    pub(super) publications: Vec<Publication>,
    pub(super) subscriptions: Vec<Subscription>,
    /// The faults planted, and those that fired.
    pub(super) planted: Vec<String>,
    pub(super) fired: Vec<String>,
    /// The operations of the writer's last commit.
    last_commit: Vec<OperationId>,
    /// A refusal for capacity planted on this operation.
    refusing: Option<OperationId>,
    /// The shards a panic was sent to.
    pub(super) panicked: Vec<usize>,
    /// Shard acknowledgements routed: seen at an `expect queued`.
    pub(super) routed_acks: usize,
    /// What the quiescence check read at the end of the drain.
    pub(super) quiescence: Option<Result<String, String>>,
    /// The clients that shut their socket with no DISCONNECT.
    pub(super) shut: BTreeSet<String>,
    /// The clients whose DISCONNECT the broker took.
    pub(super) disconnected: BTreeSet<String>,
    /// What the client reads showed as it happened: a packet identifier
    /// reused while live, a Receive Maximum exceeded, a delivery sent
    /// twice on one connection.
    pub(super) violations: Vec<String>,
    /// The payload of each publication command of the writer's last
    /// commit, by operation.
    last_payloads: Vec<(OperationId, String)>,
    /// The payloads whose admission result was refused once.
    pub(super) refused: BTreeSet<String>,
    /// The run stopped while its scripts still ran (`stop-early`): no
    /// quiet drain came before the stop.
    pub(super) early_stop: bool,
    /// The store faults that fired (`fault store`), with the answers of
    /// their resolutions.
    pub(super) store_fired: Vec<crate::writer::StoreFaultFired>,
    /// The payload whose admission result is refused, until it fires.
    refusing_payload: Option<String>,
    /// The transitions a client or fault action saw as it ran.
    pub(super) reached: BTreeSet<&'static str>,
    /// The delivery shards hold every committed inline claim.
    pub(super) inline_held: bool,
    /// The QoS 2 deliveries each client id received, by payload: the
    /// packet id, whether a PUBREL of it was read, and the event at which
    /// the client sent its PUBCOMP.
    pub(super) inbound2: BTreeMap<(String, String), (u16, bool, Option<u64>)>,
    /// The QoS 2 publications of each client id, by packet id: the
    /// publication and its phase (0 PUBLISH sent, 1 PUBREC read, 2 PUBREL
    /// sent, 3 PUBCOMP read, 4 refused by its PUBREC).
    pub(super) outbound2: BTreeMap<(String, u16), (usize, u8)>,
    /// The moves of the session clock: the event and the seconds.
    pub(super) advances: Vec<(u64, u64)>,
    /// The run before this reopen stopped early with a session end
    /// (close, detach, expire) not committed: its answer withheld or
    /// lost, or its command not yet issued (crash-like stop).
    pub(super) stopped_end_undecided: bool,
}

pub(super) type SharedWire = Rc<RefCell<Wire>>;

impl Wire {
    /// The seconds the session clock moved up to event `at`, included.
    pub(super) fn time_at(&self, at: u64) -> u64 {
        self.advances
            .iter()
            .filter(|(event, _)| *event <= at)
            .map(|(_, seconds)| seconds)
            .sum()
    }

    /// The seconds the session clock moved in the whole run.
    pub(super) fn time_end(&self) -> u64 {
        self.advances.iter().map(|(_, seconds)| seconds).sum()
    }

    /// What a reopen of the store carries over from the run before it: the
    /// clients, their publications and subscriptions, the event count.
    pub(super) fn carried(&self) -> Self {
        // The stop closed every connection of the run.
        let mut handles = self.handles.clone();
        for handle in handles.values_mut() {
            handle.left.get_or_insert(self.event);
            handle.eof = true;
        }
        Self {
            event: self.event,
            handles,
            publications: self.publications.clone(),
            subscriptions: self.subscriptions.clone(),
            shut: self.shut.clone(),
            // A stop while the scripts ran may overtake a DISCONNECT its
            // transport queued: the reopen cannot count it as taken.
            disconnected: if self.early_stop {
                BTreeSet::new()
            } else {
                self.disconnected.clone()
            },
            inbound2: self.inbound2.clone(),
            outbound2: self.outbound2.clone(),
            advances: self.advances.clone(),
            stopped_end_undecided: self.stopped_end_undecided
                || (self.early_stop
                    && self
                        .store_fired
                        .iter()
                        .any(|f| matches!(f.label, "close" | "detach" | "expire"))),
            ..Self::default()
        }
    }
}

/// A topic filter as a schedule line writes it: `#` starts a comment
/// there, so the multi-level wildcard is written `~`.
fn filter_in_line(filter: &str) -> String {
    filter.replace('#', "~")
}

// ---- packets --------------------------------------------------------------

fn remaining_length(mut length: usize, out: &mut Vec<u8>) {
    loop {
        let mut byte = (length % 128) as u8;
        length /= 128;
        if length > 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if length == 0 {
            break;
        }
    }
}

fn packet(first: u8, body: &[u8]) -> Vec<u8> {
    let mut packet = vec![first];
    remaining_length(body.len(), &mut packet);
    packet.extend_from_slice(body);
    packet
}

fn string(out: &mut Vec<u8>, value: &[u8]) {
    out.extend_from_slice(&u16::try_from(value.len()).unwrap().to_be_bytes());
    out.extend_from_slice(value);
}

/// An MQTT 5.0 CONNECT, Keep Alive 0: a persistent session never expires,
/// another ends with its connection; a Will is QoS 1, not retained, with
/// no delay; a Receive Maximum when one is asked.
fn connect(
    id: &str,
    clean: bool,
    persistent: bool,
    will: Option<(&str, &str)>,
    receive_max: Option<u16>,
    finite: Option<u32>,
) -> Vec<u8> {
    let mut flags = if clean { 0x02 } else { 0x00 };
    if will.is_some() {
        flags |= 0x04 | 0x08;
    }
    let mut body = vec![0, 4, b'M', b'Q', b'T', b'T', 5, flags, 0, 0];
    let mut properties = Vec::new();
    if let Some(seconds) = finite {
        properties.push(0x11);
        properties.extend_from_slice(&seconds.to_be_bytes());
    } else if persistent {
        properties.extend_from_slice(&[0x11, 0xff, 0xff, 0xff, 0xff]);
    }
    if let Some(receive_max) = receive_max {
        properties.push(0x21);
        properties.extend_from_slice(&receive_max.to_be_bytes());
    }
    body.push(u8::try_from(properties.len()).unwrap());
    body.extend_from_slice(&properties);
    string(&mut body, id.as_bytes());
    if let Some((topic, payload)) = will {
        body.push(0);
        string(&mut body, topic.as_bytes());
        string(&mut body, payload.as_bytes());
    }
    packet(0x10, &body)
}

fn unsubscribe(pid: u16, filter: &str) -> Vec<u8> {
    let mut body = pid.to_be_bytes().to_vec();
    body.push(0);
    string(&mut body, filter.as_bytes());
    packet(0xa2, &body)
}

fn subscribe(pid: u16, filter: &str, qos: u8) -> Vec<u8> {
    let mut body = pid.to_be_bytes().to_vec();
    body.push(0);
    string(&mut body, filter.as_bytes());
    body.push(qos);
    packet(0x82, &body)
}

fn publish_retained(
    pid: u16,
    topic: &str,
    qos: u8,
    payload: &str,
    dup: bool,
    retain: bool,
    expiry: Option<u32>,
) -> Vec<u8> {
    let mut body = Vec::new();
    string(&mut body, topic.as_bytes());
    if qos > 0 {
        body.extend_from_slice(&pid.to_be_bytes());
    }
    match expiry {
        Some(seconds) => {
            body.extend_from_slice(&[5, 0x02]);
            body.extend_from_slice(&seconds.to_be_bytes());
        }
        None => body.push(0),
    }
    body.extend_from_slice(payload.as_bytes());
    packet(
        0x30 | (qos << 1) | if dup { 0x08 } else { 0 } | u8::from(retain),
        &body,
    )
}

fn varint(bytes: &[u8], at: &mut usize) -> Option<usize> {
    let mut value = 0usize;
    for shift in 0..4 {
        let byte = *bytes.get(*at)?;
        *at += 1;
        value |= usize::from(byte & 0x7f) << (7 * shift);
        if byte & 0x80 == 0 {
            return Some(value);
        }
    }
    None
}

/// The first complete frame of `buffer`, taken out of it.
fn take_frame(buffer: &mut Vec<u8>) -> Option<Result<Frame, String>> {
    let first = *buffer.first()?;
    let mut at = 1;
    let length = varint(buffer, &mut at)?;
    if buffer.len() < at + length {
        return None;
    }
    let body: Vec<u8> = buffer[at..at + length].to_vec();
    buffer.drain(..at + length);
    Some(parse(first, &body))
}

fn parse(first: u8, body: &[u8]) -> Result<Frame, String> {
    let u16_at = |at: usize| -> Result<u16, String> {
        body.get(at..at + 2)
            .map(|b| u16::from_be_bytes([b[0], b[1]]))
            .ok_or_else(|| format!("short frame {first:#04x}: {body:02x?}"))
    };
    Ok(match first >> 4 {
        2 => Frame::Connack {
            present: body.first().is_some_and(|flags| flags & 1 == 1),
            reason: *body.get(1).ok_or("short CONNACK")?,
        },
        9 => {
            let pid = u16_at(0)?;
            let mut at = 2;
            let properties = varint(body, &mut at).ok_or("SUBACK properties")?;
            Frame::Suback {
                pid,
                reasons: body.get(at + properties..).unwrap_or_default().to_vec(),
            }
        }
        4 => Frame::Puback {
            pid: u16_at(0)?,
            reason: body.get(2).copied().unwrap_or(0),
        },
        5 => Frame::Pubrec {
            pid: u16_at(0)?,
            reason: body.get(2).copied().unwrap_or(0),
        },
        6 => Frame::Pubrel { pid: u16_at(0)? },
        7 => Frame::Pubcomp { pid: u16_at(0)? },
        3 => {
            let qos = (first >> 1) & 3;
            let topic_len = usize::from(u16_at(0)?);
            let topic =
                String::from_utf8_lossy(body.get(2..2 + topic_len).ok_or("topic")?).into_owned();
            let mut at = 2 + topic_len;
            let pid = if qos > 0 {
                at += 2;
                u16_at(at - 2)?
            } else {
                0
            };
            let properties = varint(body, &mut at).ok_or("PUBLISH properties")?;
            let expiry = message_expiry(body.get(at..at + properties).ok_or("properties")?)?;
            let payload = String::from_utf8_lossy(body.get(at + properties..).unwrap_or_default())
                .into_owned();
            Frame::Publish {
                topic,
                qos,
                pid,
                dup: first & 0x08 != 0,
                payload,
                retain: first & 0x01 != 0,
                expiry,
            }
        }
        11 => Frame::Unsuback { pid: u16_at(0)? },
        14 => Frame::Disconnect {
            reason: body.first().copied().unwrap_or(0),
        },
        _ => Frame::Other(first),
    })
}

/// The Message Expiry Interval among the properties of a PUBLISH.
fn message_expiry(mut properties: &[u8]) -> Result<Option<u32>, String> {
    let mut expiry = None;
    while let Some((&id, rest)) = properties.split_first() {
        let length = match id {
            0x01 => 1,
            0x02 | 0x23 => {
                if id == 0x02 {
                    let bytes = rest.get(..4).ok_or("short Message Expiry")?;
                    expiry = Some(u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]));
                    4
                } else {
                    2
                }
            }
            0x0b => {
                let mut at = 0;
                varint(rest, &mut at).ok_or("Subscription Identifier")?;
                at
            }
            other => return Err(format!("PUBLISH property {other:#04x} not read")),
        };
        properties = rest.get(length..).ok_or("short PUBLISH property")?;
    }
    Ok(expiry)
}

fn describe_frame(frame: &Frame) -> String {
    match frame {
        Frame::Connack { present, reason } => {
            format!("CONNACK {reason:#04x} present {}", u8::from(*present))
        }
        Frame::Suback { pid, reasons } => format!("SUBACK {pid} {reasons:02x?}"),
        Frame::Puback { pid, reason } => format!("PUBACK {pid} {reason:#04x}"),
        Frame::Pubrec { pid, reason } => format!("PUBREC {pid} {reason:#04x}"),
        Frame::Pubrel { pid } => format!("PUBREL {pid}"),
        Frame::Pubcomp { pid } => format!("PUBCOMP {pid}"),
        Frame::Publish {
            topic,
            qos,
            pid,
            dup,
            payload,
            retain,
            expiry,
        } => format!(
            "PUBLISH {topic} q{qos} {pid}{}{}{} {}",
            if *dup { " dup" } else { "" },
            if *retain { " retained" } else { "" },
            expiry.map(|e| format!(" expiry {e}")).unwrap_or_default(),
            if payload.is_empty() { "-" } else { payload }
        ),
        Frame::Unsuback { pid } => format!("UNSUBACK {pid}"),
        Frame::Disconnect { reason } => format!("DISCONNECT {reason:#04x}"),
        Frame::Other(first) => format!("frame {first:#04x}"),
    }
}

/// Whether `topic` matches the subscription `filter`.
pub(super) fn matches(filter: &str, topic: &str) -> bool {
    let mut filter = filter.split('/');
    let mut topic = topic.split('/');
    loop {
        match (filter.next(), topic.next()) {
            (Some("#"), _) => return true,
            (Some("+"), Some(_)) => {}
            (Some(f), Some(t)) if f == t => {}
            (None, None) => return true,
            _ => return false,
        }
    }
}

// ---- the client actions ---------------------------------------------------

/// Packet kinds `expect queued` names.
fn kind_code(kind: &str) -> Option<u8> {
    Some(match kind {
        "connect" => 1,
        "publish" => 3,
        "puback" => 4,
        "pubrec" => 5,
        "pubrel" => 6,
        "pubcomp" => 7,
        "subscribe" => 8,
        "unsubscribe" => 10,
        "disconnect" => 14,
        _ => return None,
    })
}

impl World {
    /// What `client`'s transport has queued of packet type `kind`, and the
    /// acknowledgements it routed to a shard and a shard has not taken.
    fn queued_counts(&self, client: &str, kind: u8) -> Option<(usize, usize, bool)> {
        let generation = self.clients.get(client)?.generation?;
        let runtime = self.runtime.as_ref()?;
        let io = &runtime.peers.get(&generation)?.io;
        let (packets, _, ended) = io.queued_for_core();
        let count = packets.iter().filter(|first| *first >> 4 == kind).count();
        Some((count, io.pending_shard_acks(), ended))
    }

    /// The earliest instant at which time alone enables an actor or fires
    /// a deadline the coordinator armed.
    fn next_instant(&self) -> Option<Instant> {
        let mut actors = vec![Actor::Coord, Actor::Writer];
        actors.extend((0..self.shards.len()).map(Actor::Shard));
        let now = crate::mono::now();
        actors
            .into_iter()
            .filter_map(|actor| match self.state(actor) {
                State::Waiting { until } => until,
                State::Sleeping { until } => Some(until),
                State::Receiving { deadline, .. } => Some(deadline),
                _ => None,
            })
            .chain(
                self.runtime
                    .as_ref()
                    .and_then(|runtime| runtime.timers.values().min().copied()),
            )
            .filter(|at| *at > now)
            .min()
    }
}

/// The client and fault actions of a campaign.
pub(super) fn actions(wire: &SharedWire) -> Actions {
    let wire = Rc::clone(wire);
    Rc::new(RefCell::new(move |world: &mut World, words: &[&str]| {
        let mut wire = wire.borrow_mut();
        client_action(world, &mut wire, words)
    }))
}

fn client_action(world: &mut World, wire: &mut Wire, words: &[&str]) -> Option<ActionResult> {
    let event = wire.event + 1;
    // A connection that ended and left the coordinator's peers since the
    // last client event: its end was observed by then.
    if let Some(runtime) = world.runtime.as_ref() {
        for (name, handle) in &mut wire.handles {
            if handle.gone_at.is_none()
                && (handle.left.is_some() || handle.eof)
                && let Some(generation) = world.clients.get(name).and_then(|c| c.generation)
                && !runtime.peers.contains_key(&generation)
            {
                handle.gone_at = Some(wire.event);
            }
        }
    }
    let result = match words {
        ["open", name, id, clean, persistent, rest @ ..] => {
            let mut will = None;
            let mut receive_max = None;
            let mut finite = None;
            for field in rest {
                if let Some(value) = field.strip_prefix("rm:") {
                    let Ok(value) = value.parse::<u16>() else {
                        return Some(Err("open: rm".into()));
                    };
                    receive_max = Some(value);
                } else if let Some(value) = field.strip_prefix("se:") {
                    let Ok(value) = value.parse::<u32>() else {
                        return Some(Err("open: se".into()));
                    };
                    finite = Some(value);
                } else if will.is_none() {
                    will = field.split_once('=');
                } else {
                    return Some(Err("open: too many fields".into()));
                }
            }
            let clean = *clean == "clean";
            // A finite session outlives its connection, for a time.
            let persistent = *persistent == "never" || finite.is_some_and(|f| f > 0);
            let packet = connect(id, clean, persistent, will, receive_max, finite);
            let handle = wire.handles.entry((*name).to_owned()).or_default();
            handle.client_id = (*id).to_owned();
            handle.open = Some((clean, persistent, event));
            handle.receive_max = receive_max;
            handle.finite = finite;
            if let Some((topic, payload)) = will {
                wire.publications.push(Publication {
                    handle: (*name).to_owned(),
                    topic: topic.to_owned(),
                    qos: 1,
                    payload: payload.to_owned(),
                    sent: event,
                    acked: None,
                    will: true,
                    retain: false,
                    expiry: None,
                });
            }
            send(world, wire, name, 1, &packet)
        }
        ["subscribe", name, pid, filter, qos] => {
            let filter = &filter.replace('~', "#");
            let (Ok(pid), Ok(qos)) = (pid.parse::<u16>(), qos.parse::<u8>()) else {
                return Some(Err("subscribe fields".into()));
            };
            let handle = wire.handles.entry((*name).to_owned()).or_default();
            handle.subscribing.insert(pid, (*filter).to_owned());
            let client_id = handle.client_id.clone();
            wire.subscriptions.push(Subscription {
                handle: (*name).to_owned(),
                client_id,
                filter: (*filter).to_owned(),
                sent: event,
                granted: None,
                unsubscribed: None,
            });
            send(world, wire, name, 8, &subscribe(pid, filter, qos))
        }
        ["publish", name, pid, topic, qos, payload, flags @ ..] => {
            let (Ok(pid), Ok(qos)) = (pid.parse::<u16>(), qos.parse::<u8>()) else {
                return Some(Err("publish fields".into()));
            };
            let mut retain = false;
            let mut expiry = None;
            for flag in flags {
                if *flag == "retain" {
                    retain = true;
                } else if let Some(Ok(seconds)) = flag.strip_prefix("me:").map(str::parse::<u32>) {
                    expiry = Some(seconds);
                } else {
                    return Some(Err("publish flags".into()));
                }
            }
            // `-` is the empty payload, which clears a retained value.
            let payload = if *payload == "-" { "" } else { *payload };
            let index = wire.publications.len();
            if qos > 0 {
                publication_reached(world, wire, name);
            }
            wire.publications.push(Publication {
                handle: (*name).to_owned(),
                topic: (*topic).to_owned(),
                qos,
                payload: payload.to_owned(),
                sent: event,
                acked: None,
                will: false,
                retain,
                expiry,
            });
            let handle = wire.handles.entry((*name).to_owned()).or_default();
            if qos > 0 {
                handle.publishing.insert(pid, index);
            }
            if qos == 2 {
                let client_id = handle.client_id.clone();
                wire.outbound2.insert((client_id, pid), (index, 0));
            }
            send(
                world,
                wire,
                name,
                3,
                &publish_retained(pid, topic, qos, payload, false, retain, expiry),
            )
        }
        ["unsubscribe", name, pid, filter] => {
            let filter = &filter.replace('~', "#");
            let Ok(pid) = pid.parse::<u16>() else {
                return Some(Err("unsubscribe fields".into()));
            };
            let handle = wire.handles.entry((*name).to_owned()).or_default();
            handle.unsubscribing.insert(pid, (*filter).to_owned());
            let client_id = handle.client_id.clone();
            for subscription in &mut wire.subscriptions {
                if subscription.client_id == client_id
                    && subscription.filter == *filter
                    && subscription.unsubscribed.is_none()
                {
                    subscription.unsubscribed = Some((event, None));
                }
            }
            send(world, wire, name, 10, &unsubscribe(pid, filter))
        }
        ["republish", name, pid] => {
            let Ok(pid) = pid.parse::<u16>() else {
                return Some(Err("republish fields".into()));
            };
            let handle = wire.handles.entry((*name).to_owned()).or_default();
            let Some((index, 0)) = wire
                .outbound2
                .get(&(handle.client_id.clone(), pid))
                .copied()
            else {
                return Some(Err(format!("no unanswered QoS 2 PUBLISH {pid}")));
            };
            handle.publishing.insert(pid, index);
            let publication = &wire.publications[index];
            let packet = publish_retained(
                pid,
                &publication.topic,
                2,
                &publication.payload,
                true,
                false,
                publication.expiry,
            );
            send(world, wire, name, 3, &packet)
        }
        [
            verb @ ("puback" | "pubrec" | "pubrel" | "pubcomp"),
            name,
            pid,
        ] => {
            let Ok(pid) = pid.parse::<u16>() else {
                return Some(Err(format!("{verb} fields")));
            };
            let kind = kind_code(verb).unwrap_or_default();
            let handle = wire.handles.entry((*name).to_owned()).or_default();
            handle.owed.retain(|owed| *owed != (pid, kind));
            match kind {
                4 => {
                    if let Some(payload) = handle.outstanding.remove(&pid) {
                        handle.acks.push((payload, event, false));
                    }
                }
                6 => {
                    let key = (handle.client_id.clone(), pid);
                    if let Some(exchange) = wire.outbound2.get_mut(&key) {
                        exchange.1 = 2;
                        handle.publishing.insert(pid, exchange.0);
                    }
                }
                7 => {
                    let payload = handle
                        .outstanding
                        .remove(&pid)
                        .or_else(|| handle.releasing.remove(&pid));
                    let client_id = handle.client_id.clone();
                    if let Some(payload) = payload
                        && let Some(exchange) = wire.inbound2.get_mut(&(client_id, payload))
                    {
                        exchange.2 = Some(event);
                    }
                }
                _ => {}
            }
            let mut packet = vec![(kind << 4) | if kind == 6 { 0x02 } else { 0 }, 0x02];
            packet.extend_from_slice(&pid.to_be_bytes());
            send(world, wire, name, kind, &packet)
        }
        ["leave", name] => {
            wire.handles.entry((*name).to_owned()).or_default().left = Some(event);
            send(world, wire, name, 14, &[0xe0, 0x00])
        }
        ["leave", name, field] => {
            let Some(Ok(seconds)) = field.strip_prefix("se:").map(str::parse::<u32>) else {
                return Some(Err("leave: se".into()));
            };
            let handle = wire.handles.entry((*name).to_owned()).or_default();
            handle.left = Some(event);
            handle.leave_expiry = Some(seconds);
            let mut packet = vec![0xe0, 0x07, 0x00, 0x05, 0x11];
            packet.extend_from_slice(&seconds.to_be_bytes());
            send(world, wire, name, 14, &packet)
        }
        ["session-advance", seconds] => {
            let Ok(seconds) = seconds.parse::<u64>() else {
                return Some(Err("session-advance seconds".into()));
            };
            // The session clock and the monotonic one move together, as
            // they do on a machine.
            world.clock.advance(Duration::from_secs(seconds));
            wire.advances.push((event, seconds));
            advance_session_clock(seconds)
                .map(|tick| format!("session clock +{seconds}s, tick {tick}"))
        }
        ["shut", name] => {
            wire.handles.entry((*name).to_owned()).or_default().left = Some(event);
            wire.shut.insert((*name).to_owned());
            match world.clients.get(*name) {
                Some(client) => client
                    .socket
                    .shutdown(std::net::Shutdown::Write)
                    .map(|()| "the client shut its socket for writing".to_owned())
                    .map_err(|error| format!("shutdown: {error}")),
                None => Err(format!("no client {name}")),
            }
        }
        ["expect", "queued", name, kind] => {
            let Some(code) = kind_code(kind) else {
                return Some(Err(format!("unknown kind {kind}")));
            };
            let outcome = expect_queued(world, wire, name, code, kind);
            // The transport took the acknowledgement: the broker has it.
            if code == 4
                && outcome.as_ref().is_ok_and(|text| !text.contains(" lost: "))
                && let Some(handle) = wire.handles.get_mut(*name)
                && let Some(ack) = handle.acks.iter_mut().rev().find(|ack| !ack.2)
            {
                ack.2 = true;
            }
            outcome
        }
        ["expect", "ended", name] => expect_ended(world, name),
        ["stop-early"] => {
            wire.early_stop = true;
            Ok("the run stops while its scripts run".into())
        }
        ["read", name] => read(world, wire, name, event),
        ["fault", "lose-answer" | "withhold", id] => {
            let fault = if words[1] == "withhold" {
                LifecycleFault::Withhold
            } else {
                LifecycleFault::LoseAnswer
            };
            LIFECYCLE_FAULT.with(|planted| {
                *planted.borrow_mut() = Some((fault, id.as_bytes().to_vec()));
            });
            wire.planted.push(format!("{} {id}", words[1]));
            Ok("planted".into())
        }
        ["fault", "store", label, mode, late] => {
            let fault = match *mode {
                "lose" => LifecycleFault::LoseAnswer,
                "withhold" => LifecycleFault::Withhold,
                _ => return Some(Err(format!("unknown store fault {mode}"))),
            };
            let Ok(late) = late.parse::<usize>() else {
                return Some(Err("fault store: late".into()));
            };
            STORE_FAULT.with(|planted| {
                *planted.borrow_mut() = Some(StoreFault {
                    label: (*label).to_owned(),
                    fault,
                    late,
                });
            });
            wire.planted.push(format!("store {label} {mode} {late}"));
            Ok(format!(
                "the next {label} command's answer is undecided, then {late} resolutions"
            ))
        }
        ["fault", "refuse-payload", payload] => {
            let Some(runtime) = world.runtime.as_mut() else {
                return Some(Err("no runtime".into()));
            };
            let Some(operation) = wire
                .last_payloads
                .iter()
                .find(|(_, p)| p == payload)
                .map(|(operation, _)| *operation)
            else {
                return Some(Err(format!("no command of {payload} in the last commit")));
            };
            runtime.force_result_capacity = Some(operation);
            wire.refusing = Some(operation);
            wire.refusing_payload = Some((*payload).to_owned());
            wire.refused.insert((*payload).to_owned());
            wire.planted.push(format!("refuse-payload {payload}"));
            Ok(format!(
                "the result of the admission of {payload} is refused once"
            ))
        }
        ["fault", verb @ ("hold-inline" | "release-inline")] => {
            let Some(pool) = world.runtime.as_mut().and_then(|r| r.shards.as_mut()) else {
                return Some(Err("no shards".into()));
            };
            let hold = *verb == "hold-inline";
            for index in 0..world.k {
                let test = if hold {
                    ShardTest::HoldInlineBehindNeedCapacity
                } else {
                    ShardTest::ReleaseHeldInline
                };
                if !pool.try_send_for_test(index, test) {
                    return Some(Err(format!("shard {index}'s lane refused the {verb}")));
                }
            }
            if !hold && inline_pending(world) {
                wire.reached.insert("held inline claim released");
            }
            wire.inline_held = hold;
            wire.planted.push((*verb).to_owned());
            Ok(if hold {
                "every shard holds the inline claims it is handed".into()
            } else {
                "every shard applies the inline claims it held".into()
            })
        }
        ["fault", "refuse-result"] => {
            let Some(runtime) = world.runtime.as_mut() else {
                return Some(Err("no runtime".into()));
            };
            let Some(operation) = wire.last_commit.first().copied() else {
                return Some(Err("no commit to refuse".into()));
            };
            runtime.force_result_capacity = Some(operation);
            wire.refusing = Some(operation);
            wire.planted.push("refuse-result".into());
            Ok("the result of the last commit's first operation is refused once".into())
        }
        [
            verb @ ("hold-input" | "release-input" | "hold-output" | "release-output"),
            name,
        ] => {
            let hold = verb.starts_with("hold");
            let io = world
                .generation(name)
                .ok()
                .and_then(|generation| world.runtime.as_ref()?.peers.get(&generation))
                .map(|peer| &peer.io);
            // The packet a held input kept is counted from the release:
            // the coordinator may have taken earlier ones meanwhile.
            let kept = wire.handles.get(*name).and_then(|h| h.before_send);
            if *verb == "release-input"
                && let Some((kind, _, _)) = kept
            {
                let counts = world.queued_counts(name, kind);
                wire.handles.get_mut(*name).unwrap().before_send =
                    counts.map(|(count, acks, _)| (kind, count, acks));
            }
            match io {
                None => Ok("its connection is gone".into()),
                Some(io) => {
                    if verb.ends_with("input") {
                        io.hold_input_for_test(hold);
                    } else {
                        io.hold_output(hold);
                    }
                    Ok(if hold { "held" } else { "released" }.into())
                }
            }
        }
        ["fault", "shard-panic", index] => {
            let Ok(index) = index.parse::<usize>() else {
                return Some(Err("shard index".into()));
            };
            let Some(pool) = world.runtime.as_mut().and_then(|r| r.shards.as_mut()) else {
                return Some(Err("no shards".into()));
            };
            if !pool.try_send_for_test(index, ShardTest::Panic) {
                return Some(Err("the shard's lane refused the panic".into()));
            }
            wire.panicked.push(index);
            wire.planted.push(format!("shard-panic {index}"));
            Ok("a panic queued for the shard".into())
        }
        // Recorded, not failed: the oracles judge it with the others.
        ["check-quiescent"] => {
            // A QoS 2 exchange a publisher left unfinished stays open in
            // the broker until its PUBREL comes.
            let unfinished = wire
                .outbound2
                .values()
                .filter(|(_, phase)| *phase <= 2)
                .count();
            let verdict = quiescent(world, wire, unfinished);
            wire.quiescence = Some(verdict.clone());
            Ok(match verdict {
                Ok(text) => text,
                Err(left) => format!("VIOLATION {left}"),
            })
        }
        ["stuck", reason @ ..] => Err(format!(
            "stuck: {}; enabled none of {}; parked: {}",
            reason.join(" "),
            enabled_actors(world)
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", "),
            world
                .runtime
                .as_ref()
                .map_or_else(|| "no runtime".into(), |r| r.parked_report()),
        )),
        _ => return None,
    };
    if words.first() != Some(&"expect") {
        wire.event = event;
    }
    // A refusal planted on an operation fired once the coordinator took it
    // (the line that took it released its slot, `World::grant_forced_release`).
    if let (Some(operation), Some(runtime)) = (wire.refusing, world.runtime.as_ref())
        && runtime.force_result_capacity.is_none()
    {
        wire.refusing = None;
        wire.fired.push(format!("refuse-result {operation:?}"));
        if let Some(payload) = wire.refusing_payload.take() {
            refusal_reached(wire, &payload);
        }
    }
    Some(result)
}

/// What a QoS 1 publication `name` is about to send meets: an earlier
/// one not answered yet, a subscriber whose Receive Maximum is reached,
/// a delivery shard holding a committed inline claim.
fn publication_reached(world: &World, wire: &mut Wire, name: &str) {
    if wire
        .handles
        .get(name)
        .is_some_and(|handle| !handle.publishing.is_empty())
    {
        wire.reached
            .insert("publication sent before the last one's answer");
    }
    if wire.handles.values().any(|handle| {
        handle.left.is_none()
            && !handle.eof
            && handle
                .receive_max
                .is_some_and(|max| handle.outstanding.len() >= usize::from(max))
    }) {
        wire.reached
            .insert("publication sent, a subscriber's quota full");
    }
    if world
        .shards
        .iter()
        .any(|shard| shard.pending_inline_for_test() > 0)
    {
        wire.reached
            .insert("publication sent behind a held inline claim");
    }
}

/// Whether a delivery shard holds a committed inline claim.
fn inline_pending(world: &World) -> bool {
    world
        .shards
        .iter()
        .any(|shard| shard.pending_inline_for_test() > 0)
}

/// A refused admission result of a publication applied while a later
/// publication of its client and topic was already sent.
fn refusal_reached(wire: &mut Wire, payload: &str) {
    let Some(index) = wire.publications.iter().position(|p| p.payload == payload) else {
        return;
    };
    let refused = &wire.publications[index];
    if wire.publications[index + 1..]
        .iter()
        .any(|later| later.handle == refused.handle && later.topic == refused.topic)
    {
        wire.reached
            .insert("refused admission result, a later publication sent");
    }
}

/// The client writes `packet`; what its transport had queued of that kind
/// is kept for the `expect queued` that follows.
fn send(world: &mut World, wire: &mut Wire, name: &str, kind: u8, packet: &[u8]) -> ActionResult {
    let counts = world.queued_counts(name, kind);
    let handle = wire.handles.entry(name.to_owned()).or_default();
    handle.before_send = counts.map(|(count, acks, _)| (kind, count, acks));
    // A connection the broker ended takes nothing: whether the kernel
    // still accepts the write or already refuses it is real timing.
    if counts.is_none_or(|(_, _, ended)| ended) && world.generation(name).is_ok() {
        handle.before_send = None;
        return Ok("not written: its connection was gone".into());
    }
    world.send(name, packet)
}

/// The packet just sent is queued for the coordinator, its connection
/// marked ready and the coordinator, if it waits, signalled; or, an
/// acknowledgement, routed to its shard.
fn expect_queued(world: &World, wire: &mut Wire, name: &str, code: u8, kind: &str) -> ActionResult {
    let handle = wire.handles.get(name).ok_or("no such client")?;
    let Some((sent_kind, before, acks)) = handle.before_send else {
        // Its connection was gone when it sent: nothing can come.
        return Ok(format!("{kind} of {name} lost: its connection was gone"));
    };
    if sent_kind != code {
        return Err(format!("{name} last sent a packet of type {sent_kind}"));
    }
    let generation = world.generation(name)?;
    let mut routed = false;
    // A transport that the broker ended, settled, before the client wrote
    // takes nothing more: what the client wrote is lost with it.
    match world.queued_counts(name, code) {
        None => return Ok(format!("{kind} of {name} lost: its connection was gone")),
        Some((count, now_acks, true)) if count <= before && now_acks <= acks => {
            return Ok(format!("{kind} of {name} lost: its transport had ended"));
        }
        _ => {}
    }
    let outcome = world.observe(&format!("{kind} of {name}"), |world| {
        let (count, now_acks, ended) = world.queued_counts(name, code)?;
        if count > before {
            let runtime = world.runtime.as_ref()?;
            return Some(world.published(runtime, generation));
        }
        if matches!(code, 4 | 5 | 7) && now_acks > acks {
            return Some(true);
        }
        (!ended).then_some(false)
    });
    if outcome.is_ok() {
        let (count, now_acks, _) = world.queued_counts(name, code).unwrap_or_default();
        routed = count <= before && now_acks > acks;
    }
    if routed {
        wire.routed_acks += 1;
        return outcome.map(|_| format!("{kind} of {name} routed to its shard"));
    }
    if code == 14 && outcome.is_ok() {
        wire.disconnected.insert(name.to_owned());
    }
    outcome
}

/// `name`'s transport has ended its publications.
fn expect_ended(world: &World, name: &str) -> ActionResult {
    let Ok(generation) = world.generation(name) else {
        return Ok("never accepted".into());
    };
    world.observe(&format!("the end of {name}"), |world| {
        let Some(runtime) = world.runtime.as_ref() else {
            return Some(true);
        };
        let Some(peer) = runtime.peers.get(&generation) else {
            return Some(true);
        };
        let (_, _, ended) = peer.io.queued_for_core();
        Some(ended)
    })
}

/// The client takes, without blocking, what its socket received, and
/// reads each complete frame of it.
fn read(world: &mut World, wire: &mut Wire, name: &str, event: u64) -> ActionResult {
    let client = world
        .clients
        .get_mut(name)
        .ok_or_else(|| format!("no client {name}"))?;
    let buffer = {
        let handle = wire.handles.entry(name.to_owned()).or_default();
        if handle.eof {
            return Err(format!("{name} read past its end"));
        }
        &mut handle.buffer
    };
    client.socket.set_nonblocking(true).unwrap();
    let mut chunk = [0u8; 4096];
    let mut ended = false;
    loop {
        match client.socket.read(&mut chunk) {
            Ok(0) => {
                ended = true;
                break;
            }
            Ok(read) => buffer.extend_from_slice(&chunk[..read]),
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => {
                ended = true;
                break;
            }
            Err(error) => {
                client.socket.set_nonblocking(false).unwrap();
                return Err(format!("read: {error}"));
            }
        }
    }
    client.socket.set_nonblocking(false).unwrap();
    let mut seen = Vec::new();
    while let Some(frame) = take_frame(&mut wire.handles.get_mut(name).unwrap().buffer) {
        let frame = frame?;
        seen.push(describe_frame(&frame));
        let handle = wire.handles.get_mut(name).unwrap();
        match &frame {
            Frame::Connack { present, reason } => {
                handle.connack = Some((*reason, *present, event));
            }
            Frame::Suback { pid, reasons } => {
                if handle.subscribing.remove(pid).is_some() {
                    let reason = reasons.first().copied().unwrap_or(0x80);
                    if let Some(subscription) = wire
                        .subscriptions
                        .iter_mut()
                        .rev()
                        .find(|s| s.handle == name && s.granted.is_none())
                    {
                        subscription.granted = Some((reason, event));
                    }
                }
            }
            Frame::Unsuback { pid } => {
                if let Some(filter) = handle.unsubscribing.remove(pid) {
                    let client_id = handle.client_id.clone();
                    for subscription in &mut wire.subscriptions {
                        if subscription.client_id == client_id
                            && subscription.filter == filter
                            && let Some((_, answered @ None)) = &mut subscription.unsubscribed
                        {
                            *answered = Some(event);
                        }
                    }
                }
            }
            Frame::Puback { pid, reason } => {
                if let Some(index) = handle.publishing.remove(pid) {
                    wire.publications[index].acked = Some((*reason, event));
                }
            }
            Frame::Pubrec { pid, reason } => {
                if let Some(index) = handle.publishing.get(pid).copied() {
                    wire.publications[index].acked = Some((*reason, event));
                    let key = (handle.client_id.clone(), *pid);
                    let refused = *reason >= 0x80;
                    if let Some(exchange) = wire.outbound2.get_mut(&key) {
                        exchange.1 = if refused { 4 } else { 1 };
                    }
                    if refused {
                        handle.publishing.remove(pid);
                    } else {
                        handle.owed.push_back((*pid, 6));
                    }
                }
            }
            Frame::Pubcomp { pid } => {
                if handle.publishing.remove(pid).is_some() {
                    let key = (handle.client_id.clone(), *pid);
                    if let Some(exchange) = wire.outbound2.get_mut(&key) {
                        exchange.1 = 3;
                    }
                }
            }
            Frame::Pubrel { pid } => {
                let client_id = handle.client_id.clone();
                let exchange = wire
                    .inbound2
                    .iter_mut()
                    .find(|((id, _), (p, _, completed))| {
                        *id == client_id && p == pid && completed.is_none()
                    });
                if let Some(((_, payload), exchange)) = exchange {
                    exchange.1 = true;
                    if !handle.outstanding.contains_key(pid) {
                        handle.releasing.insert(*pid, payload.clone());
                    }
                }
                handle.owed.push_back((*pid, 7));
            }
            Frame::Publish {
                qos,
                pid,
                dup,
                payload,
                retain,
                ..
            } if *qos > 0 => {
                if inline_pending(world) {
                    wire.reached
                        .insert("delivery read while an inline claim is held");
                }
                // MQTT-4.4.0-1: a PUBLISH is sent again only on a later
                // connection of its session; a retained value is sent
                // again for each SUBSCRIBE (MQTT-3.3.1-9).
                if !retain
                    && handle.frames.iter().any(
                        |(_, f)| matches!(f, Frame::Publish { payload: p, .. } if p == payload),
                    )
                {
                    wire.violations.push(format!(
                        "{name} read {payload} twice on one connection (event {event})"
                    ));
                }
                // Exactly once: a QoS 2 message is received in one exchange,
                // its PUBLISH not sent again once the PUBREL is.
                if *qos == 2 && !retain {
                    let key = (handle.client_id.clone(), payload.clone());
                    match wire.inbound2.get(&key) {
                        None => {
                            wire.inbound2.insert(key, (*pid, false, None));
                        }
                        Some((first, released, completed)) => {
                            if first != pid {
                                wire.violations.push(format!(
                                    "{name} received {payload} in a second QoS 2 exchange, packet id {pid} after {first} (event {event})"
                                ));
                            } else if let Some(at) = completed {
                                wire.violations.push(format!(
                                    "{name} received {payload} again after it completed its exchange at event {at} (event {event})"
                                ));
                            } else if *released {
                                wire.violations.push(format!(
                                    "{name} received the PUBLISH of {payload} again after its PUBREL (event {event})"
                                ));
                            }
                        }
                    }
                }
                // MQTT-2.2.1-4: a new PUBLISH takes an identifier not in use.
                if let Some(live) = handle
                    .outstanding
                    .get(pid)
                    .or_else(|| handle.releasing.get(pid))
                {
                    wire.violations.push(format!(
                        "{name} read {payload} ({}) with packet id {pid}, still in use by {live} it has not acknowledged (event {event})",
                        if *dup { "DUP" } else { "new" }
                    ));
                }
                handle.outstanding.insert(*pid, payload.clone());
                // MQTT-4.9.0-2: no more QoS > 0 PUBLISHes than its Receive
                // Maximum unacknowledged.
                if let Some(max) = handle.receive_max
                    && handle.outstanding.len() > usize::from(max)
                {
                    wire.violations.push(format!(
                        "{name} read {payload} with {} deliveries unacknowledged, its Receive Maximum {max} (event {event})",
                        handle.outstanding.len()
                    ));
                }
                handle.owed.push_back((*pid, if *qos == 2 { 5 } else { 4 }));
                // A later publication of its stream sent and not read yet
                // waits for this client's quota.
                if handle
                    .receive_max
                    .is_some_and(|max| handle.outstanding.len() >= usize::from(max))
                    && let Some(at) = wire.publications.iter().position(|p| &p.payload == payload)
                {
                    let this = &wire.publications[at];
                    let waiting = wire.publications[at + 1..].iter().any(|later| {
                        later.handle == this.handle
                            && later.topic == this.topic
                            && !handle.frames.iter().any(|(_, f)| {
                                matches!(f, Frame::Publish { payload: p, .. } if *p == later.payload)
                            })
                    });
                    if waiting {
                        wire.reached
                            .insert("delivery read, a later one waiting for the quota");
                    }
                }
            }
            _ => {}
        }
        wire.handles
            .get_mut(name)
            .unwrap()
            .frames
            .push((event, frame));
    }
    let handle = wire.handles.get_mut(name).unwrap();
    if ended {
        handle.eof = true;
        handle.eof_at = Some(event);
        seen.push("end".into());
    }
    if !handle.buffer.is_empty() {
        seen.push(format!("{} bytes of a frame", handle.buffer.len()));
    }
    Ok(if seen.is_empty() {
        "nothing".into()
    } else {
        seen.join("; ")
    })
}

/// Whether `name`'s socket has something to read, or its end, now.
fn readable(world: &World, wire: &Wire, name: &str) -> bool {
    if wire.handles.get(name).is_some_and(|handle| handle.eof) {
        return false;
    }
    let Some(client) = world.clients.get(name) else {
        return false;
    };
    client.socket.set_nonblocking(true).unwrap();
    let mut byte = [0u8; 1];
    let peeked = client.socket.peek(&mut byte);
    client.socket.set_nonblocking(false).unwrap();
    !matches!(peeked, Err(ref error) if error.kind() == std::io::ErrorKind::WouldBlock)
}

/// At the end of the drain: no inbound exchange, no lifecycle command and
/// no routed acknowledgement left, and no inline claim in flight on a
/// lease of a session whose client is still connected. The lease also
/// counts the identifier of a recovered claim that never started and whose
/// message expired: quarantined as transmission-uncertain, it keeps its
/// identifier (ADR 0033, "Transmission boundary"), and is no claim in
/// flight.
fn quiescent(world: &World, wire: &Wire, unfinished: usize) -> ActionResult {
    let runtime = world.runtime.as_ref().ok_or("no runtime")?;
    let status = runtime.owner.session_status();
    let mut left = Vec::new();
    if status.lifecycle_pending || !runtime.lifecycle_inflight.is_empty() {
        left.push("a lifecycle command".to_owned());
    }
    if status.inbound > unfinished {
        left.push(format!(
            "{} inbound exchanges, {unfinished} QoS 2 exchanges unfinished by their publishers",
            status.inbound
        ));
    }
    for peer in runtime.peers.values() {
        if peer.io.pending_shard_acks() != 0 {
            left.push("a routed acknowledgement".into());
        }
    }
    if let Some(pool) = runtime.shards.as_ref() {
        let live: BTreeSet<SessionId> = runtime.peers.values().filter_map(|p| p.session).collect();
        let mut state = None;
        for (session, in_flight) in pool.leases_in_flight_for_test() {
            if in_flight == 0 || !live.contains(&session) {
                continue;
            }
            let state = state.get_or_insert_with(|| {
                mqttiumd_store_sqlite::SqliteStore::inspect(&world.store_path).ok()
            });
            let quarantined = state.as_ref().map_or(0, |state| {
                state
                    .outbound
                    .iter()
                    .filter(|(delivery, record)| {
                        record.target == session
                            && !record.started
                            && state
                                .publications
                                .get(&delivery.publication)
                                .and_then(|publication| state.payloads.get(&publication.payload))
                                .is_some_and(|payload| {
                                    runner::message_may_have_expired(
                                        wire,
                                        &String::from_utf8_lossy(payload.bytes.as_slice()),
                                    )
                                })
                    })
                    .count()
            });
            let claims = usize::try_from(in_flight)
                .unwrap_or(usize::MAX)
                .saturating_sub(quarantined);
            if claims != 0 {
                left.push(format!(
                    "{claims} claims in flight on session {}",
                    session.get()
                ));
            }
        }
    }
    if let Some(stranded) = world.stranded_at_rest() {
        left.push(format!("stranded work: {stranded}"));
    }
    if left.is_empty() {
        Ok(format!(
            "quiescent: {} sessions, {} outgoing",
            status.sessions, status.outgoing
        ))
    } else {
        Err(format!("not quiescent: {}", left.join(", ")))
    }
}

fn enabled_actors(world: &World) -> Vec<Actor> {
    let mut actors = vec![Actor::Coord, Actor::Writer];
    actors.extend((0..world.shards.len()).map(Actor::Shard));
    actors
        .into_iter()
        .filter(|actor| world.enabled(*actor))
        .collect()
}

// ---- the generator --------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Phase {
    /// The scripts run.
    Run,
    /// The scripts are done: the actors run until nothing is enabled.
    Drain,
    /// `stop-run` was issued.
    Stopping,
    Done,
}

/// The faults a seed may draw.
#[derive(Clone, Debug)]
struct FaultPlan {
    lifecycle: Option<(&'static str, String)>,
    refuse_result: bool,
    shard_panic: Option<usize>,
    time: bool,
    /// Holds of a connection's input or output, released later.
    holds: bool,
    /// Refusals of a publication's admission result, by payload, left.
    refuse_payloads: usize,
    /// Holds of the shards' committed inline claims left, each released
    /// later.
    inline_holds: usize,
    /// The `fault store` line not planted yet.
    store: Option<String>,
}

/// The kinds of store command a `fault store` of a family may name.
fn store_fault_labels(family: Family) -> Vec<&'static str> {
    let mut labels = vec![
        "admission",
        "admission-claimed",
        "subscriptions",
        "finish",
        "started",
        "claim",
        "open",
        "detach",
        "close",
        "will",
        "will-end",
        "consume",
    ];
    match family {
        Family::Qos2 => labels.extend(["release", "pubrel-ready"]),
        Family::Retained => labels.extend(["retained", "retained0", "subscribe-replay"]),
        Family::Expiry => labels.extend([
            "expire",
            "message-expire",
            "detach",
            "detach",
            "expire",
            "retained",
            "retained0",
            "subscribe-replay",
        ]),
        _ => {}
    }
    labels
}

pub(super) struct Generator {
    rng: Rng,
    scripts: Vec<Script>,
    /// The next op of each script; whether its TCP connection exists.
    pc: Vec<usize>,
    connected: Vec<bool>,
    /// Whether each script's connection has its input, its output held;
    /// the named fact of a packet sent while its input is held.
    input_held: Vec<bool>,
    output_held: Vec<bool>,
    held_fact: Vec<Option<String>>,
    faults: FaultPlan,
    wire: SharedWire,
    phase: Phase,
    /// Lines generated and not executed yet.
    queue: VecDeque<String>,
    lines: usize,
    idle_advances: usize,
    drain_advances: usize,
    next_payload: usize,
    /// The QoS 2 exchanges each script resumed: script, packet id.
    resent: BTreeSet<(usize, u16)>,
    /// An undecided answer's resolution waits for a deadline the
    /// coordinator armed: with nothing enabled, time goes to it.
    undecided: bool,
    /// The run stops at this line while the scripts still run: a stop
    /// with an answer undecided, a hold or work in flight.
    early_stop: Option<usize>,
    /// The moves of the session clock left to draw.
    session_advances: usize,
    /// The kind of step the early stop follows, and the draws of where.
    stop_trigger: Option<&'static str>,
    stop_rng: Rng,
    /// The stop shape placed, recorded at the next decision.
    stop_reached: Option<&'static str>,
    /// A decision found no candidate because a script passed an op that
    /// had nothing to do (`Op::Resume` with nothing to resend): its next op
    /// is a candidate of the next decision.
    skipped_op: bool,
}

impl Generator {
    pub(super) fn new(spec: Spec, seed: u64, wire: &SharedWire, reopen_ids: &[String]) -> Self {
        let mut rng = Rng::new(seed);
        let mut scripts = workload(&spec, &mut rng, reopen_ids);
        // After a reopen of the QoS 2 family, a fresh publisher may send a
        // QoS 2 message while every reopened session is still offline:
        // they connect once it is done.
        if spec.family == Family::Reopen
            && wire.borrow().publications.iter().any(|p| p.qos == 2)
            && rng.chance(1, 2)
        {
            let publisher = scripts.len();
            for script in &mut scripts {
                script.start = Start::AfterDone(publisher);
            }
            scripts.push(Script {
                name: "Q".into(),
                client_id: "q".into(),
                start: Start::Now,
                ops: vec![
                    open(false),
                    Op::Publish {
                        topic: "q/t".into(),
                        qos: 2,
                        reuse: false,
                    },
                ],
                pipelined: false,
                ack_before_leave: false,
            });
        }
        // A reopened session resumes the QoS 2 exchanges its publisher
        // left unfinished.
        for script in &mut scripts {
            if spec.family == Family::Reopen
                && wire
                    .borrow()
                    .outbound2
                    .iter()
                    .any(|((id, _), (_, phase))| *id == script.client_id && *phase <= 2)
            {
                script.ops.push(Op::Resume);
            }
        }
        let faults = if spec.faults {
            let ids: Vec<String> = scripts.iter().map(|s| s.client_id.clone()).collect();
            FaultPlan {
                lifecycle: rng.chance(1, 2).then(|| {
                    (
                        if rng.chance(1, 2) {
                            "lose-answer"
                        } else {
                            "withhold"
                        },
                        ids[rng.below(ids.len())].clone(),
                    )
                }),
                refuse_result: rng.chance(1, 2),
                shard_panic: (spec.k > 0 && rng.chance(1, 4)).then(|| rng.below(spec.k)),
                time: rng.chance(1, 2),
                holds: rng.chance(2, 3),
                refuse_payloads: 0,
                inline_holds: 0,
                store: None,
            }
        } else {
            FaultPlan {
                lifecycle: None,
                refuse_result: false,
                shard_panic: None,
                time: false,
                holds: false,
                refuse_payloads: 0,
                inline_holds: 0,
                store: None,
            }
        };
        // The ordered family's own faults: refusals aimed at publications,
        // and, with shards, held inline claims; no other fault of the
        // result path.
        let mut faults = faults;
        if spec.faults && spec.family == Family::Ordered {
            faults.refuse_result = false;
            faults.lifecycle = None;
            faults.refuse_payloads = 1 + rng.below(3);
            faults.inline_holds = if spec.k > 0 { 1 + rng.below(2) } else { 0 };
        }
        let mut queue = VecDeque::new();
        let mut early_stop = None;
        // One store command's answer undecided, then resolved: drawn from
        // a stream of its own, planted at the start or at a seeded step.
        if spec.undecided {
            faults.lifecycle = None;
            let mut draw = Rng::new(seed ^ 0x0dec_1ded_5eed);
            let labels = store_fault_labels(spec.family);
            let label = labels[draw.below(labels.len())];
            let mode = if draw.chance(2, 3) {
                "lose"
            } else {
                "withhold"
            };
            let late = [0, 0, 1, 2][draw.below(4)];
            let line = format!("fault store {label} {mode} {late}");
            if draw.chance(1, 3) {
                queue.push_back(line);
            } else {
                faults.store = Some(line);
            }
            if draw.chance(1, 4) {
                early_stop = Some(20 + draw.below(120));
            }
        }
        if let Some((fault, id)) = &faults.lifecycle {
            queue.push_back(format!("fault {fault} {id}"));
        }
        // The stop shapes: a stream of their own, the trigger drawn among
        // the kinds this run can reach.
        let mut stop_rng = Rng::new(seed ^ 0x5709_5eed);
        let stop_trigger = spec.stops.then(|| {
            let mut kinds = vec!["writer", "puback", "takeover"];
            if spec.faults {
                kinds.push("hold-output");
                faults.holds = true;
            }
            if spec.k > 0 {
                kinds.push("shard");
            }
            if spec.undecided {
                kinds.push("undecided");
                // The stop follows the planted answer, not a line count.
                early_stop = None;
            }
            kinds[stop_rng.below(kinds.len())]
        });
        Self {
            pc: vec![0; scripts.len()],
            connected: vec![false; scripts.len()],
            input_held: vec![false; scripts.len()],
            output_held: vec![false; scripts.len()],
            held_fact: vec![None; scripts.len()],
            rng,
            scripts,
            faults,
            wire: Rc::clone(wire),
            phase: Phase::Run,
            queue,
            lines: 0,
            idle_advances: 0,
            drain_advances: 0,
            next_payload: wire.borrow().publications.len(),
            resent: BTreeSet::new(),
            undecided: spec.undecided,
            early_stop,
            session_advances: if spec.family == Family::Expiry { 4 } else { 0 },
            stop_trigger,
            stop_rng,
            stop_reached: None,
            skipped_op: false,
        }
    }

    /// With a stop trigger, the early stop placed after a step of its
    /// kind: at the next decision or one of the two after, at one such
    /// step in two.
    fn place_stop(&mut self, chosen: &[String], world: &World) {
        let Some(trigger) = self.stop_trigger else {
            return;
        };
        if self.early_stop.is_some() || self.phase != Phase::Run {
            return;
        }
        let words: Vec<&str> = chosen[0].split_whitespace().collect();
        let wire = self.wire.borrow();
        let hit = match (trigger, words.as_slice()) {
            ("writer", ["writer"]) => !wire.last_commit.is_empty(),
            ("hold-output", ["hold-output", _]) | ("puback", ["puback", ..]) => true,
            ("shard", ["shard", _]) => true,
            ("undecided", ["fault", "store", ..]) => true,
            // A CONNECT of a client id another live connection holds.
            ("takeover", ["open", name, id, ..]) => wire.handles.iter().any(|(other, h)| {
                other != name
                    && h.client_id == *id
                    && h.connack.is_some_and(|(r, _, _)| r == 0)
                    && h.left.is_none()
                    && !h.eof
            }),
            _ => false,
        };
        drop(wire);
        if hit && world.coord_phase == CoordPhase::Serving && self.stop_rng.chance(1, 2) {
            self.early_stop = Some(self.lines + 1 + self.stop_rng.below(3));
            self.stop_reached = Some(match trigger {
                "writer" => "stopped just after a writer commit",
                "hold-output" => "stopped just after an output held",
                "puback" => "stopped just after a PUBACK sent",
                "shard" => "stopped just after a shard step",
                "undecided" => "stopped just after an undecided answer planted",
                _ => "stopped just after a takeover CONNECT",
            });
        }
    }

    /// A move of the session clock, drawn.
    fn session_advance(&mut self) -> String {
        self.session_advances -= 1;
        format!("session-advance {}", [1, 1, 2, 4, 30][self.rng.below(5)])
    }

    /// The header of the run.
    pub(super) fn header(spec: &Spec, seed: u64) -> String {
        format!(
            "{VERSION} scenario={}{}{}{}{} k={} store=sqlite seed={seed} scheduler={SCHEDULER}",
            spec.family.name(),
            if spec.faults { "+faults" } else { "" },
            if spec.undecided { "+undecided" } else { "" },
            if spec.stops { "+stops" } else { "" },
            if spec.single { "+single" } else { "" },
            spec.k
        )
    }

    /// Whether script `index` is done: every op issued and answered, its
    /// open refused, or its connection ended.
    fn done(&self, index: usize, wire: &Wire) -> bool {
        let script = &self.scripts[index];
        let Some(handle) = wire.handles.get(&script.name) else {
            return false;
        };
        if handle.eof || handle.left.is_some() {
            return true;
        }
        if handle.connack.is_some_and(|(reason, _, _)| reason >= 0x80) {
            return true;
        }
        self.pc[index] == script.ops.len() && !self.waits(index, wire)
    }

    /// Whether script `index` waits for an answer of the broker.
    fn waits(&self, index: usize, wire: &Wire) -> bool {
        let Some(handle) = wire.handles.get(&self.scripts[index].name) else {
            return false;
        };
        if handle.eof || handle.left.is_some() {
            return false;
        }
        (handle.open.is_some() && handle.connack.is_none())
            || !handle.subscribing.is_empty()
            || !handle.unsubscribing.is_empty()
            || !handle.publishing.is_empty()
    }

    /// Whether script `index` waits for an answer before its next op: a
    /// pipelined script does not wait for its PUBACKs.
    fn blocked(&self, index: usize, wire: &Wire) -> bool {
        if !self.scripts[index].pipelined {
            return self.waits(index, wire);
        }
        let Some(handle) = wire.handles.get(&self.scripts[index].name) else {
            return false;
        };
        !handle.eof
            && handle.left.is_none()
            && ((handle.open.is_some() && handle.connack.is_none())
                || !handle.subscribing.is_empty()
                || !handle.unsubscribing.is_empty())
    }

    fn started(&self, index: usize, wire: &Wire) -> bool {
        match self.scripts[index].start {
            Start::Now => true,
            Start::AfterDone(other) => self.done(other, wire),
            Start::AfterConnected(other) => {
                self.done(other, wire)
                    || wire
                        .handles
                        .get(&self.scripts[other].name)
                        .and_then(|handle| handle.connack)
                        .is_some_and(|(reason, _, _)| reason == 0)
            }
            Start::AfterSubscribed(other) => {
                self.done(other, wire)
                    || wire.subscriptions.iter().any(|subscription| {
                        subscription.handle == self.scripts[other].name
                            && subscription
                                .granted
                                .is_some_and(|(reason, _)| reason < 0x80)
                    })
            }
        }
    }

    /// The candidate lines of the clients now, each a short sequence.
    fn client_candidates(&mut self, world: &World, wire: &Wire) -> Vec<Vec<String>> {
        let serving = world.coord_phase == CoordPhase::Serving && world.runtime.is_some();
        let mut candidates = Vec::new();
        if !serving {
            return candidates;
        }
        for index in 0..self.scripts.len() {
            let script = &self.scripts[index];
            let name = script.name.clone();
            let handle = wire.handles.get(&name);
            if readable(world, wire, &name) {
                candidates.push(vec![format!("read {name}")]);
            }
            // A hold lasts: it is offered rarely and released, while the
            // scripts run, at one decision in four.
            let release = self.phase != Phase::Run || self.rng.chance(1, 4);
            if self.input_held[index] && release {
                let mut lines = vec![format!("release-input {name}")];
                lines.extend(self.held_fact[index].clone());
                lines.push("settle".into());
                candidates.push(lines);
            }
            if self.output_held[index] && release {
                candidates.push(vec![format!("release-output {name}"), "settle".into()]);
            }
            let live = handle.is_some_and(|h| h.connack.is_some() && !h.eof && h.left.is_none());
            if self.faults.holds && self.phase == Phase::Run && live && self.rng.chance(1, 6) {
                if !self.input_held[index] {
                    candidates.push(vec![format!("hold-input {name}"), "settle".into()]);
                }
                if !self.output_held[index] {
                    candidates.push(vec![format!("hold-output {name}"), "settle".into()]);
                }
            }
            if let Some(handle) = handle
                && let Some((pid, kind)) = handle.owed.front()
                && !handle.eof
                && handle.left.is_none()
            {
                let verb = match kind {
                    5 => "pubrec",
                    6 => "pubrel",
                    7 => "pubcomp",
                    _ => "puback",
                };
                candidates.push(vec![
                    format!("{verb} {name} {pid}"),
                    format!("expect queued {name} {verb}"),
                    "settle".into(),
                ]);
            }
            if self.phase != Phase::Run || !self.started(index, wire) || self.done(index, wire) {
                continue;
            }
            if self.blocked(index, wire) {
                continue;
            }
            if !self.connected[index] {
                candidates.push(vec![format!("connect {name}")]);
                continue;
            }
            let Some(op) = script.ops.get(self.pc[index]) else {
                continue;
            };
            let accepted = world
                .clients
                .get(&name)
                .is_some_and(|client| client.generation.is_some());
            let open_ok = handle
                .and_then(|handle| handle.connack)
                .is_some_and(|(reason, _, _)| reason == 0);
            let lines = match op {
                Op::Open {
                    clean,
                    persistent,
                    will,
                    receive_max,
                } if accepted => {
                    let mut will = will
                        .as_ref()
                        .map(|(topic, payload)| format!(" {topic}={payload}"))
                        .unwrap_or_default();
                    if let Some(max) = receive_max {
                        will.push_str(&format!(" rm:{max}"));
                    }
                    vec![
                        format!(
                            "open {name} {} {} {}{will}",
                            script.client_id,
                            if *clean { "clean" } else { "keep" },
                            if *persistent { "never" } else { "end" },
                        ),
                        format!("expect queued {name} connect"),
                        "settle".into(),
                    ]
                }
                Op::Subscribe { filter, qos } if open_ok => {
                    let pid = self.pid(index);
                    vec![
                        format!("subscribe {name} {pid} {} {qos}", filter_in_line(filter)),
                        format!("expect queued {name} subscribe"),
                        "settle".into(),
                    ]
                }
                Op::Resume if open_ok => {
                    let present = handle
                        .and_then(|handle| handle.connack)
                        .is_some_and(|(_, present, _)| present);
                    let next = wire
                        .outbound2
                        .iter()
                        .find(|((id, pid), (_, phase))| {
                            *id == script.client_id
                                && *phase <= 2
                                && !self.resent.contains(&(index, *pid))
                        })
                        .filter(|_| present);
                    match next {
                        Some(((_, pid), (_, 0))) => vec![
                            format!("republish {name} {pid}"),
                            format!("expect queued {name} publish"),
                            "settle".into(),
                        ],
                        Some(((_, pid), _)) => vec![
                            format!("pubrel {name} {pid}"),
                            format!("expect queued {name} pubrel"),
                            "settle".into(),
                        ],
                        None => {
                            self.pc[index] += 1;
                            self.skipped_op = true;
                            continue;
                        }
                    }
                }
                Op::Publish { topic, qos, reuse } if open_ok => {
                    // The identifier of a completed exchange, if any.
                    let reused = (*reuse && *qos == 2)
                        .then(|| {
                            wire.outbound2
                                .iter()
                                .find(|((id, _), (_, phase))| {
                                    *id == script.client_id && *phase >= 3
                                })
                                .map(|((_, pid), _)| *pid)
                        })
                        .flatten();
                    let pid = match reused {
                        Some(pid) => pid,
                        None if *qos > 0 => self.pid(index),
                        None => 0,
                    };
                    let payload = format!("m{}", self.next_payload);
                    vec![
                        format!("publish {name} {pid} {topic} {qos} {payload}"),
                        format!("expect queued {name} publish"),
                        "settle".into(),
                    ]
                }
                Op::Retain { topic, qos, clear } if open_ok => {
                    let pid = if *qos > 0 { self.pid(index) } else { 0 };
                    let payload = if *clear {
                        "-".to_owned()
                    } else {
                        format!("m{}", self.next_payload)
                    };
                    vec![
                        format!("publish {name} {pid} {topic} {qos} {payload} retain"),
                        format!("expect queued {name} publish"),
                        "settle".into(),
                    ]
                }
                Op::Unsubscribe { filter } if open_ok => {
                    let pid = self.pid(index);
                    vec![
                        format!("unsubscribe {name} {pid} {}", filter_in_line(filter)),
                        format!("expect queued {name} unsubscribe"),
                        "settle".into(),
                    ]
                }
                Op::OpenFor {
                    expiry,
                    receive_max,
                } if accepted => vec![
                    format!(
                        "open {name} {} keep end se:{expiry}{}",
                        script.client_id,
                        receive_max.map(|m| format!(" rm:{m}")).unwrap_or_default()
                    ),
                    format!("expect queued {name} connect"),
                    "settle".into(),
                ],
                Op::PublishFor {
                    topic,
                    qos,
                    expiry,
                    retain,
                } if open_ok => {
                    let pid = if *qos > 0 { self.pid(index) } else { 0 };
                    vec![
                        format!(
                            "publish {name} {pid} {topic} {qos} m{}{}{}",
                            self.next_payload,
                            if *retain { " retain" } else { "" },
                            expiry.map(|e| format!(" me:{e}")).unwrap_or_default()
                        ),
                        format!("expect queued {name} publish"),
                        "settle".into(),
                    ]
                }
                Op::Leave | Op::Close | Op::LeaveFor { .. }
                    if open_ok && !self.may_leave(index, wire) =>
                {
                    continue;
                }
                Op::LeaveFor { expiry } if open_ok => vec![
                    format!("leave {name} se:{expiry}"),
                    format!("expect queued {name} disconnect"),
                    "settle".into(),
                ],
                Op::Leave if open_ok => vec![
                    format!("leave {name}"),
                    format!("expect queued {name} disconnect"),
                    "settle".into(),
                ],
                Op::Close if open_ok => vec![
                    format!("shut {name}"),
                    format!("expect ended {name}"),
                    "settle".into(),
                ],
                _ => continue,
            };
            candidates.push(lines);
        }
        candidates
    }

    /// Whether script `index` may leave now: it acknowledged a delivery,
    /// or every script that does not wait for it is done.
    fn may_leave(&self, index: usize, wire: &Wire) -> bool {
        let script = &self.scripts[index];
        !script.ack_before_leave
            || wire
                .handles
                .get(&script.name)
                .is_some_and(|handle| handle.acks.iter().any(|ack| ack.2))
            || (0..self.scripts.len())
                .filter(|other| {
                    *other != index
                        && !matches!(self.scripts[*other].start, Start::AfterDone(o) if o == index)
                })
                .all(|other| self.done(other, wire))
    }

    /// The packet identifiers of a script, from 1, each used once.
    fn pid(&self, index: usize) -> u16 {
        u16::try_from(self.pc[index] + 1).unwrap()
    }

    /// The bookkeeping of a chosen client sequence; a packet sent while its
    /// connection's input is held has its named fact kept for the release.
    fn chose_client(&mut self, mut lines: Vec<String>) -> Vec<String> {
        let first = lines[0].clone();
        let words: Vec<&str> = first.split_whitespace().collect();
        let [verb, name, ..] = words.as_slice() else {
            return lines;
        };
        let (verb, name) = (*verb, *name);
        let Some(index) = self.scripts.iter().position(|s| s.name == name) else {
            return lines;
        };
        let sends = matches!(
            verb,
            "open"
                | "subscribe"
                | "unsubscribe"
                | "publish"
                | "republish"
                | "puback"
                | "pubrec"
                | "pubrel"
                | "pubcomp"
                | "leave"
                | "shut"
        );
        if sends && self.input_held[index] {
            self.held_fact[index] = lines.get(1).cloned();
            lines.truncate(1);
        }
        match verb {
            "hold-input" => self.input_held[index] = true,
            "hold-output" => self.output_held[index] = true,
            "release-input" => {
                self.input_held[index] = false;
                self.held_fact[index] = None;
            }
            "release-output" => self.output_held[index] = false,
            "connect" => self.connected[index] = true,
            "open" | "subscribe" | "unsubscribe" | "leave" | "shut" => self.pc[index] += 1,
            "publish" => {
                self.pc[index] += 1;
                self.next_payload += 1;
            }
            "republish" | "pubrel" => {
                if let Some(pid) = words.get(2).and_then(|pid| pid.parse::<u16>().ok()) {
                    self.resent.insert((index, pid));
                }
            }
            _ => {}
        }
        lines
    }

    fn all_done(&self, wire: &Wire) -> bool {
        (0..self.scripts.len()).all(|index| self.done(index, wire))
    }

    /// The advance to the next instant time alone changes.
    fn advance(world: &World) -> Option<String> {
        let next = world.next_instant()?;
        let ms = next
            .saturating_duration_since(crate::mono::now())
            .as_millis()
            .max(1);
        Some(format!("advance {ms}"))
    }

    /// With nothing enabled: the advance to the first deadline the
    /// coordinator armed, in a run with an undecided answer; else to the
    /// next instant time alone changes.
    fn idle_advance(&self, world: &World) -> Option<String> {
        let first = world
            .runtime
            .as_ref()
            .and_then(|runtime| runtime.timers.values().min().copied())
            .into_iter()
            .chain(
                world
                    .shards
                    .iter()
                    .filter_map(SteppedShard::first_timer_for_test),
            )
            .filter(|due| *due > crate::mono::now())
            .min();
        if self.undecided
            && let Some(due) = first
        {
            let ms = due
                .saturating_duration_since(crate::mono::now())
                .as_millis()
                .max(1);
            return Some(format!("advance {ms}"));
        }
        Self::advance(world)
    }

    /// The next line of the run.
    fn next_line(&mut self, world: &World, in_stop_wait: bool) -> Option<String> {
        // A stop wait that ended leaves its last `poll` unused.
        while !in_stop_wait && self.queue.front().is_some_and(|line| line == "poll") {
            self.queue.pop_front();
        }
        if let Some(line) = self.queue.pop_front() {
            return Some(line);
        }
        if let Some(reached) = self.stop_reached.take() {
            self.wire.borrow_mut().reached.insert(reached);
        }
        self.lines += 1;
        if self.lines > STEP_BUDGET {
            return (self.phase != Phase::Done).then(|| {
                self.phase = Phase::Done;
                format!("stuck the step budget of {STEP_BUDGET} lines is spent")
            });
        }
        if in_stop_wait {
            let actors = enabled_actors(world);
            if actors.is_empty() {
                let advance = Self::advance(world)?;
                self.queue.push_back("poll".into());
                return Some(advance);
            }
            let actor = actors[self.rng.below(actors.len())];
            self.queue.push_back("poll".into());
            return Some(actor.to_string());
        }
        match self.phase {
            Phase::Done => return None,
            Phase::Stopping => {
                self.phase = Phase::Done;
                return None;
            }
            Phase::Run | Phase::Drain => {}
        }
        // A coordinator that ended can serve nothing more: the run stops.
        if world.coord_exit.is_some() {
            self.phase = Phase::Stopping;
            return Some("stop-run".into());
        }
        if self.phase == Phase::Run
            && self.early_stop.is_some_and(|at| self.lines >= at)
            && world.coord_phase == CoordPhase::Serving
        {
            self.phase = Phase::Stopping;
            self.queue.push_back("stop-run".into());
            return Some("stop-early".into());
        }
        let wire = Rc::clone(&self.wire);
        let wire = wire.borrow();
        if self.phase == Phase::Run && self.all_done(&wire) {
            self.phase = Phase::Drain;
        }
        let mut candidates: Vec<Vec<String>> = enabled_actors(world)
            .into_iter()
            .map(|actor| vec![actor.to_string(), "settle".into()])
            .collect();
        if world.coord_phase == CoordPhase::Serving
            && !world.backlog.is_empty()
            && world.accepted.len() < ACCEPTED_SLOTS
        {
            candidates.push(vec!["acceptor".into()]);
        }
        let clients = self.client_candidates(world, &wire);
        candidates.extend(clients);
        let serving = world.coord_phase == CoordPhase::Serving && world.runtime.is_some();
        if serving && self.phase == Phase::Run {
            if self.faults.refuse_result
                && !wire.last_commit.is_empty()
                && world
                    .runtime
                    .as_ref()
                    .is_some_and(|r| r.force_result_capacity.is_none())
                && wire.refusing.is_none()
            {
                candidates.push(vec!["fault refuse-result".into()]);
            }
            if let Some(line) = &self.faults.store {
                candidates.push(vec![line.clone()]);
            }
            if let Some(shard) = self.faults.shard_panic
                && wire.panicked.is_empty()
            {
                candidates.push(vec![format!("fault shard-panic {shard}")]);
            }
            if self.faults.refuse_payloads > 0
                && wire.refusing.is_none()
                && world
                    .runtime
                    .as_ref()
                    .is_some_and(|r| r.force_result_capacity.is_none())
            {
                for (_, payload) in &wire.last_payloads {
                    if !wire.refused.contains(payload) && payload.starts_with('m') {
                        candidates.push(vec![format!("fault refuse-payload {payload}")]);
                    }
                }
            }
            let subscribed = wire
                .subscriptions
                .iter()
                .any(|s| s.granted.is_some_and(|(reason, _)| reason < 0x80));
            if self.faults.inline_holds > 0 && !wire.inline_held && subscribed {
                candidates.push(vec!["fault hold-inline".into()]);
            }
            if wire.inline_held && inline_pending(world) && self.rng.chance(1, 4) {
                candidates.push(vec!["fault release-inline".into(), "settle".into()]);
            }
            if self.faults.time
                && let Some(advance) = Self::advance(world)
            {
                candidates.push(vec![advance]);
            }
            // The session clock moves once a client is connected, at one
            // decision in three.
            if self.session_advances > 0
                && wire.handles.values().any(|h| h.connack.is_some())
                && self.rng.chance(1, 3)
            {
                candidates.push(vec!["session-advance".into(), "settle".into()]);
            }
            // Time jumps to the first deadline the coordinator armed: no
            // actor runs in between, as when the machine stalls.
            if self.faults.time
                && let Some(runtime) = world.runtime.as_ref()
                && let Some(due) = runtime.timers.values().min()
                && *due > crate::mono::now()
            {
                let ms = due
                    .saturating_duration_since(crate::mono::now())
                    .as_millis()
                    .max(1);
                candidates.push(vec![format!("advance {ms}")]);
            }
        }
        if candidates.is_empty() {
            return Some(self.idle(world, &wire));
        }
        self.idle_advances = 0;
        let mut chosen = candidates.swap_remove(self.rng.below(candidates.len()));
        match chosen[0].as_str() {
            "fault refuse-result" => self.faults.refuse_result = false,
            line if line.starts_with("fault store") => self.faults.store = None,
            line if line.starts_with("fault refuse-payload") => {
                self.faults.refuse_payloads -= 1;
            }
            "fault hold-inline" => self.faults.inline_holds -= 1,
            "session-advance" => chosen[0] = self.session_advance(),
            "fault release-inline" => {}
            line if line.starts_with("fault shard-panic") => self.faults.shard_panic = None,
            _ => chosen = self.chose_client(chosen),
        }
        self.place_stop(&chosen, world);
        let mut chosen = chosen.into_iter();
        let first = chosen.next();
        self.queue.extend(chosen);
        first
    }

    /// Nothing is enabled: time advances, the drain ends, or the run is
    /// stuck.
    fn idle(&mut self, world: &World, wire: &Wire) -> String {
        // Held inline claims are released before time moves for them.
        if wire.inline_held
            && world.runtime.is_some()
            && (inline_pending(world) || self.phase == Phase::Drain)
        {
            self.queue.push_back("settle".into());
            return "fault release-inline".into();
        }
        // A hold is released before time moves for it.
        if let Some(index) = (0..self.scripts.len())
            .find(|index| self.input_held[*index] || self.output_held[*index])
        {
            let name = self.scripts[index].name.clone();
            let mut lines = if self.input_held[index] {
                let mut lines = vec![format!("release-input {name}")];
                lines.extend(self.held_fact[index].clone());
                lines
            } else {
                vec![format!("release-output {name}")]
            };
            lines.push("settle".into());
            let mut lines = self.chose_client(lines).into_iter();
            let first = lines.next().unwrap_or_default();
            self.queue.extend(lines);
            return first;
        }
        if self.phase == Phase::Drain {
            // The session clock may move once the scripts are done: what
            // it ends is seen by the drain.
            if self.session_advances > 0 && world.runtime.is_some() && self.rng.chance(1, 2) {
                self.queue.push_back("settle".into());
                return self.session_advance();
            }
            if self.drain_advances < DRAIN_ADVANCES
                && let Some(advance) = self.idle_advance(world)
            {
                self.drain_advances += 1;
                return advance;
            }
            self.phase = Phase::Stopping;
            self.queue.push_back("stop-run".into());
            return "check-quiescent".into();
        }
        let waiting: Vec<String> = (0..self.scripts.len())
            .filter(|index| self.waits(*index, wire))
            .map(|index| self.scripts[index].name.clone())
            .collect();
        if self.idle_advances < IDLE_ADVANCES
            && let Some(advance) = self.idle_advance(world)
        {
            self.idle_advances += 1;
            return advance;
        }
        // A script that passed an op with nothing to do has its next op
        // ready: a pause of the schedule lets the next decision offer it.
        // Without a timed wait to advance to (the coordinator waits for a
        // signal only), the run would end here as stuck.
        if std::mem::take(&mut self.skipped_op) {
            return "settle".into();
        }
        self.phase = Phase::Done;
        if let Some(runtime) = world.runtime.as_ref() {
            eprintln!("stuck: the coordinator holds {}", runtime.rest_report());
        }
        format!(
            "stuck nothing enabled while {} wait",
            if waiting.is_empty() {
                "no client".to_owned()
            } else {
                waiting.join(", ")
            }
        )
    }
}

/// The generator as the world's feed, and its writer seam: the operations
/// of each commit, for the capacity fault.
pub(super) fn feed(generator: Generator) -> Feed {
    let generator = Rc::new(RefCell::new(generator));
    Rc::new(RefCell::new(move |world: &World, in_stop_wait: bool| {
        generator.borrow_mut().next_line(world, in_stop_wait)
    }))
}

/// Records the operations of each writer commit in `wire`.
pub(super) fn watch_commits(wire: &SharedWire) {
    let wire = Rc::clone(wire);
    WRITER_STEPS.with(|seam| {
        *seam.borrow_mut() = Some(Box::new(move |step: WriterStep<'_>| {
            if let WriterStep::Committed(members) = step {
                let mut wire = wire.borrow_mut();
                wire.last_commit = members.iter().map(|member| member.operation()).collect();
                wire.last_payloads = members
                    .iter()
                    .filter_map(|member| {
                        let payload = member.command().payload.as_ref()?;
                        Some((
                            member.operation(),
                            String::from_utf8_lossy(payload.as_slice()).into_owned(),
                        ))
                    })
                    .collect();
            }
        }));
    });
}
