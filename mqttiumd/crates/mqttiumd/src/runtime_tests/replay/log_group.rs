//! The log store's group of two session opens at capacity (review R7,
//! audit A8 at the runtime), replayed: the claim of the real-thread test
//! `at_capacity_fresh_open_and_detached_resume_share_one_log_group` without
//! its assumption that the writer takes both requests together.
//!
//! A first run opens the session `r7-resume` and detaches it by DISCONNECT,
//! then fills the session table of the log store to its capacity with
//! sessions created by the store's administrative command. The run that
//! makes the claim reopens that store: a fresh open and the resume of the
//! detached session reach the writer's lane, and both are observed queued
//! there before the writer runs its pass. That pass is one `.mlog` frame
//! of exactly two records: the fresh open is refused for quota (CONNACK
//! 0x97) without aborting its group, and the resume commits with Session
//! Present. A reopen of copies of the files recovers that outcome.
use super::*;

/// The writer opens the empty log store, the coordinator recovers and
/// registers its receipts, then listens.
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

/// The recovery pages of the full store after the first: each one asked
/// and served.
const MORE_PAGES: usize = 64;

/// The writer opens the full log store, the coordinator recovers it page
/// by page and registers its receipts, then listens.
fn reopen_start() -> String {
    let mut start = String::from("writer\ncoord\ncoord\nwriter\nwriter\n");
    for _ in 0..MORE_PAGES {
        start.push_str("coord\ncoord\nwriter\nwriter\n");
    }
    start.push_str("coord\ncoord\nwriter\nadvance 1\ncoord\nadvance 1\ncoord\ncoord\ncoord\n");
    start
}

/// The first run: `r7-resume` opens a session that never expires, then
/// detaches it by DISCONNECT; the table is filled; the run stops.
const FILL: &str = "
connect R
acceptor
coord
send R connect r7-resume
expect incoming R connect
coord
writer
coord
writer
coord
expect connack R 0x00
send R disconnect
expect incoming R disconnect
coord
writer
coord
expect closed R
fill-sessions
stop-run
writer
writer
poll
";

/// The second run, on the full table: both opens reach the writer's lane
/// before its pass, which commits them as one group.
const GROUP: &str = "
connect F
connect R
acceptor
acceptor
coord
send F connect r7-fresh
expect incoming F connect
coord
send R connect r7-resume
expect incoming R connect
coord
writer
coord
check-queued 2
mlog-frames
writer
coord
expect connack F 0x97
expect connack R 0x00
mlog-frames
stop-run
writer
writer
poll
";

/// The record count of every v2 frame of a `.mlog`.
fn frame_records(path: &Path) -> Vec<u16> {
    let bytes = std::fs::read(path).expect("read .mlog");
    let mut pos = 44usize;
    let mut records = Vec::new();
    while pos + 6 <= bytes.len() {
        let body_len =
            u32::from_be_bytes([bytes[pos], bytes[pos + 1], bytes[pos + 2], bytes[pos + 3]])
                as usize;
        if body_len == 0 {
            break;
        }
        records.push(u16::from_be_bytes([bytes[pos + 4], bytes[pos + 5]]));
        pos += 4 + body_len + 24;
    }
    records
}

/// The scenario actions: the filling of the table, the lifecycle requests
/// on the writer's lane, and the frames of the `.mlog` (read as each
/// `mlog-frames` runs).
fn actions(mlog: PathBuf, frames: &Rc<RefCell<Vec<Vec<u16>>>>) -> Actions {
    let frames = Rc::clone(frames);
    Rc::new(RefCell::new(move |world: &mut World, words: &[&str]| {
        match words {
            // Between two writer passes, the store's table is filled to its
            // capacity with sessions its administrative command creates.
            ["fill-sessions"] => {
                let writer = world.writer_loop.as_mut()?;
                let mut created = 0usize;
                for index in 1..Capacities::DEFAULT.sessions() {
                    let created_now =
                        writer.admin_for_test(mqttiumd_store_api::AdminCommand::CreateSession {
                            client_id: format!("r7-fill-{index}").into_bytes(),
                        });
                    if let Err(refused) = created_now {
                        return Some(Err(format!("session {index}: {refused:?}")));
                    }
                    created += 1;
                }
                Some(Ok(format!("{created} sessions created")))
            }
            // Both lifecycle requests are on the writer's lane, which it
            // has not served: the next pass takes them together.
            ["check-queued", count] => {
                let runtime = world.runtime.as_ref()?;
                let queued = threaded(runtime).control_sender.queued();
                Some(if queued.to_string() == *count {
                    Ok(format!("{queued} lifecycle requests queued"))
                } else {
                    Err(format!("{queued} requests queued, not {count}"))
                })
            }
            ["mlog-frames"] => {
                let records = frame_records(&mlog);
                let outcome = format!(
                    "{} frames, the last of {:?} records",
                    records.len(),
                    records.last()
                );
                frames.borrow_mut().push(records);
                Some(Ok(outcome))
            }
            _ => None,
        }
    }))
}

#[test]
fn a_fresh_open_at_capacity_and_a_detached_resume_are_one_log_group_of_two_records() {
    let dir = Directory::new("log-group");
    let mlog = dir.0.join("store.sqlite.mlog");
    let frames: Rc<RefCell<Vec<Vec<u16>>>> = Rc::default();
    let fill = format!("mqttiumd-replay/v1 scenario=a8-fill k=0 store=log\n{START}{FILL}");
    let world1 = world(&dir.0, &fill);
    run(&world1, &fill, &actions(mlog.clone(), &frames));
    drop(world1);

    let group = format!(
        "mqttiumd-replay/v1 scenario=a8-group k=0 store=log\n{}{GROUP}",
        reopen_start()
    );
    let world2 = world(&dir.0, &group);
    run(&world2, &group, &actions(mlog.clone(), &frames));
    let executed = world2.borrow().executed_text();
    eprintln!("--- replay as executed ---\n{executed}---");
    // Both lifecycle requests were queued, then one writer pass ran
    // between the two readings of the `.mlog`.
    let lines: Vec<&str> = executed.lines().collect();
    let queued = lines
        .iter()
        .position(|line| *line == "check-queued 2 # 2 lifecycle requests queued")
        .expect(&executed);
    assert!(
        lines[queued + 1].starts_with("mlog-frames # "),
        "{executed}"
    );
    assert_eq!(lines[queued + 2], "writer # by signal; wait");
    assert!(
        lines[queued + 3..]
            .iter()
            .take_while(|line| !line.starts_with("mlog-frames"))
            .all(|line| !line.starts_with("writer"))
    );
    // The fresh open is refused for quota, the resume commits with Session
    // Present.
    let connacks: Vec<&str> = executed
        .lines()
        .filter(|line| line.starts_with("expect connack"))
        .collect();
    assert_eq!(
        connacks,
        [
            "expect connack F 0x97 # CONNACK 0x97 session present 0",
            "expect connack R 0x00 # CONNACK 0x00 session present 1",
        ]
    );
    // The writer's pass after both requests were queued is one frame of
    // exactly two records.
    let frames = frames.borrow();
    let [before, after] = frames.as_slice() else {
        panic!("frames read {} times", frames.len());
    };
    assert_eq!(
        (after.len(), after.last()),
        (before.len() + 1, Some(&2)),
        "both opens must be one group frame of two records: before {before:?}, after {after:?}"
    );
    drop(world2);

    // A reopen of copies of the files recovers the same outcome.
    let reopen = dir.0.join("reopen");
    std::fs::create_dir(&reopen).unwrap();
    for name in ["store.sqlite", "store.sqlite.mlog"] {
        std::fs::copy(dir.0.join(name), reopen.join(name)).unwrap();
    }
    let store = mqttiumd_store_volatile::LogStore::open_or_create(
        &reopen.join("store.sqlite"),
        mqttiumd_contract::ids::StoreIncarnation::new(1),
        crate::writer::limits(crate::writer::STORED_BYTES),
        None,
        true,
    )
    .unwrap();
    let state = mqttiumd_store_api::DurableStore::snapshot(store.store()).unwrap();
    assert_eq!(state.sessions.len(), Capacities::DEFAULT.sessions());
    assert!(
        !state
            .sessions
            .values()
            .any(|s| s.client_id.as_slice() == b"r7-fresh"),
        "the refused fresh open created a session on reopen"
    );
    let resume = state
        .sessions
        .values()
        .find(|s| s.client_id.as_slice() == b"r7-resume")
        .expect("the resumed session is lost on reopen");
    assert!(
        resume.detached.is_none(),
        "the resume is not recovered: {resume:?}"
    );
    assert_eq!(
        state
            .operations
            .values()
            .filter(|op| op.decision
                == mqttiumd_store_api::Decision::Rejected(
                    mqttiumd_contract::outcome::RejectReason::SessionCapacityExceeded
                ))
            .count(),
        1,
        "the refusal of the fresh open is not recovered"
    );
}
