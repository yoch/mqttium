//! R1 and R1b, K = 0: a session open committed in a real writer group whose
//! answer is lost (ADR 0071).
//!
//! Two clients connect through real TCP; their opens are one lifecycle
//! group of the threaded writer on SQLite (no hooks directory). Between the
//! group's answers and their publication, the answer of client A's open is
//! lost: A's owner reads `PendingOrUnknown`. The coordinator answers B and
//! asks for A's resolution; A gets no CONNACK until the resolution, which
//! reads A's own durable receipt, is applied. Both clients get CONNACK 0x00
//! once, each open is executed once, and a reopened store has both
//! sessions (Session Present on reconnection).
//!
//! The refused control withholds A's open from the group instead: it is
//! never executed, its resolution fences it, and A is refused. A runtime
//! that guessed "committed" for an undecided answer would pass R1 and fail
//! the control; one that guessed "refused" fails R1 (the mutant below).
//!
//! R1b: the coordinator is stepped past A's CONNECT deadline (virtual time)
//! before the resolution is published. A is closed for `connect_deadline`
//! with no CONNACK, and the resolution, applied afterwards, reconciles the
//! open: A's session is in the coordinator's live cache before the stop,
//! and the reopened store has it. The same schedule with real time passing
//! before A's open executes the same.
//!
//! Every client asks for no Keep Alive; nothing here is about Keep Alive.
use super::*;
use crate::writer::{LIFECYCLE_FAULT, LifecycleFault};

/// The writer boots, the coordinator recovers and registers its receipts
/// (the writer answers between two of its passes), listens, then waits
/// with its wake clear.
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

/// A and B connect, each CONNECT is read in its own coordinator pass, the
/// writer answers both Will barriers in one pass, both opens leave in the
/// next coordinator pass, and the writer commits them as one group.
const OPENS: &str = "
connect A
connect B
acceptor
acceptor
coord
send A connect r1-a
expect incoming A connect
coord
send B connect r1-b
expect incoming B connect
coord
writer
coord
writer
coord
expect connack B 0x00
expect written B connack
expect untouched A
";

/// The end of a run: the coordinator's stop path stops the writer, which
/// takes `Stop` in its first pass and publishes `Stopped` as it exits.
const STOP: &str = "
stop-run
writer
writer
poll
expect closed A
expect closed B
";

/// The end of a run whose coordinator left the writer a request: the writer
/// serves it, then takes `Stop`.
const STOP_AFTER_REQUEST: &str = "
stop-run
writer
writer
writer
poll
expect closed A
expect closed B
";

fn schedule(scenario: &str, fault: &str, body: &str, stop: &str) -> String {
    format!(
        "mqttiumd-replay/v1 scenario={scenario} k=0 store=sqlite\n{START}{fault}\n{OPENS}{body}{stop}"
    )
}

/// R1: the resolution, served once the coordinator asked for it.
fn r1_schedule() -> String {
    schedule(
        "r1-lost-open-answer",
        "fault lose-answer r1-a",
        "
writer
coord
expect connack A 0x00
check-reconciled
",
        STOP_AFTER_REQUEST,
    )
}

/// The refused control: A's open was never executed.
fn control_schedule() -> String {
    schedule(
        "r1-withheld-open",
        "fault withhold r1-a",
        "
writer
coord
expect connack A 0x88
check-reconciled
",
        STOP_AFTER_REQUEST,
    )
}

/// R1b: A's CONNECT deadline passes before the resolution is published;
/// the resolution, applied, puts A's session in the coordinator's cache.
fn r1b_schedule() -> String {
    schedule(
        "r1b-lost-open-answer-past-connect-deadline",
        "fault lose-answer r1-a",
        "
timers
advance 3100
coord
timers
expect closed A
writer
coord
check-reconciled
check-live r1-a
",
        STOP,
    )
}

/// The reopened store: A and B reconnect with their client ids.
const REOPEN: &str = "
mqttiumd-replay/v1 scenario=r1-reopen k=0 store=sqlite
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
connect A
connect B
acceptor
acceptor
coord
send A connect r1-a
expect incoming A connect
coord
send B connect r1-b
expect incoming B connect
coord
writer
coord
writer
coord
expect connack A 0x00
expect connack B 0x00
stop-run
writer
writer
poll
expect closed A
expect closed B
";

/// R1 as executed: a kept schedule, each line with its outcome.
const R1_EXECUTED: &str = "
mqttiumd-replay/v1 scenario=r1-lost-open-answer k=0 store=sqlite
writer # boot offered
coord # booted
coord # recovery asked
writer # again
writer # wait
coord # recovered
coord # registration asked; registering; pause 1ms
writer # by signal; wait
advance 1 # virtual +1ms
coord # registering; pause 1ms
advance 1 # virtual +1ms
coord # registered; listening
coord # again
coord # wait 20ms
fault lose-answer r1-a # planted
connect A # connected; in the listener's backlog
connect B # connected; in the listener's backlog
acceptor # took A
acceptor # took B
coord # by signal; accepted A as 1; accepted B as 2; again
send A connect r1-a # 24 bytes written
expect incoming A connect # connect of A seen
coord # again
send B connect r1-b # 24 bytes written
expect incoming B connect # connect of B seen
coord # again
writer # by signal; wait
coord # again
writer # by signal; wait
coord # again
expect connack B 0x00 # CONNACK 0x00 session present 0
expect written B connack # completed write of the connack of B seen
expect untouched A # nothing queued or received
writer # by signal; wait
coord # again
expect connack A 0x00 # CONNACK 0x00 session present 0
check-reconciled # no open left undecided
stop-run # stop path exit ok
writer # by signal; again
writer # again
writer # exit ok; 2 unread by the coordinator
poll # the stop wait polls again
expect closed A # closed, nothing received
expect closed B # closed, nothing received
";

/// R1b as executed.
const R1B_EXECUTED: &str = "
mqttiumd-replay/v1 scenario=r1b-lost-open-answer-past-connect-deadline k=0 store=sqlite
writer # boot offered
coord # booted
coord # recovery asked
writer # again
writer # wait
coord # recovered
coord # registration asked; registering; pause 1ms
writer # by signal; wait
advance 1 # virtual +1ms
coord # registering; pause 1ms
advance 1 # virtual +1ms
coord # registered; listening
coord # again
coord # wait 20ms
fault lose-answer r1-a # planted
connect A # connected; in the listener's backlog
connect B # connected; in the listener's backlog
acceptor # took A
acceptor # took B
coord # by signal; accepted A as 1; accepted B as 2; again
send A connect r1-a # 24 bytes written
expect incoming A connect # connect of A seen
coord # again
send B connect r1-b # 24 bytes written
expect incoming B connect # connect of B seen
coord # again
writer # by signal; wait
coord # again
writer # by signal; wait
coord # again
expect connack B 0x00 # CONNACK 0x00 session present 0
expect written B connack # completed write of the connack of B seen
expect untouched A # nothing queued or received
timers # 1 armed, the first due in 10000ms
advance 3100 # virtual +3100ms
coord # again
timers # 1 armed, the first due in 6900ms
expect closed A # closed, nothing received
writer # by signal; again
coord # again
check-reconciled # no open left undecided
check-live r1-a # session of r1-a live at revision 1
stop-run # stop path exit ok
writer # again
writer # exit ok; 2 unread by the coordinator
poll # the stop wait polls again
expect closed A # closed, nothing received
expect closed B # closed, nothing received
";

/// The refused control as executed.
const CONTROL_EXECUTED: &str = "
mqttiumd-replay/v1 scenario=r1-withheld-open k=0 store=sqlite
writer # boot offered
coord # booted
coord # recovery asked
writer # again
writer # wait
coord # recovered
coord # registration asked; registering; pause 1ms
writer # by signal; wait
advance 1 # virtual +1ms
coord # registering; pause 1ms
advance 1 # virtual +1ms
coord # registered; listening
coord # again
coord # wait 20ms
fault withhold r1-a # planted
connect A # connected; in the listener's backlog
connect B # connected; in the listener's backlog
acceptor # took A
acceptor # took B
coord # by signal; accepted A as 1; accepted B as 2; again
send A connect r1-a # 24 bytes written
expect incoming A connect # connect of A seen
coord # again
send B connect r1-b # 24 bytes written
expect incoming B connect # connect of B seen
coord # again
writer # by signal; wait
coord # again
writer # by signal; wait
coord # again
expect connack B 0x00 # CONNACK 0x00 session present 0
expect written B connack # completed write of the connack of B seen
expect untouched A # nothing queued or received
writer # by signal; wait
coord # again
expect connack A 0x88 # CONNACK 0x88 session present 0
check-reconciled # no open left undecided
stop-run # stop path exit ok
writer # by signal; again
writer # again
writer # exit ok; 2 unread by the coordinator
poll # the stop wait polls again
expect closed A # closed, nothing received
expect closed B # closed, nothing received
";

/// The reopened store as executed, after R1 or R1b.
const REOPEN_EXECUTED: &str = "
mqttiumd-replay/v1 scenario=r1-reopen k=0 store=sqlite
writer # boot offered
coord # booted
coord # recovery asked
writer # again
writer # wait
coord # recovered
coord # registration asked; registering; pause 1ms
writer # by signal; wait
advance 1 # virtual +1ms
coord # registering; pause 1ms
advance 1 # virtual +1ms
coord # registered; listening
coord # again
connect A # connected; in the listener's backlog
connect B # connected; in the listener's backlog
acceptor # took A
acceptor # took B
coord # accepted A as 1; accepted B as 2; again
send A connect r1-a # 24 bytes written
expect incoming A connect # connect of A seen
coord # again
send B connect r1-b # 24 bytes written
expect incoming B connect # connect of B seen
coord # again
writer # by signal; wait
coord # again
writer # by signal; wait
coord # again
expect connack A 0x00 # CONNACK 0x00 session present 1
expect connack B 0x00 # CONNACK 0x00 session present 1
stop-run # stop path exit ok
writer # by signal; again
writer # exit ok; 1 unread by the coordinator
poll # the stop wait polls again
expect closed A # closed, nothing received
expect closed B # closed, nothing received
";

/// What `check-live` read of a session in the coordinator's cache: its id,
/// its revision there and the operation that opened it.
type Live = Rc<RefCell<Option<(SessionId, Revision, OperationId)>>>;

fn r1_actions(live: &Live) -> Actions {
    let live = Rc::clone(live);
    Rc::new(RefCell::new(
        move |world: &mut World, words: &[&str]| match words {
            ["fault", fault, client] => {
                let fault = match *fault {
                    "lose-answer" => LifecycleFault::LoseAnswer,
                    "withhold" => LifecycleFault::Withhold,
                    _ => return Some(Err(format!("unknown fault {fault}"))),
                };
                LIFECYCLE_FAULT.with(|planted| {
                    *planted.borrow_mut() = Some((fault, client.as_bytes().to_vec()));
                });
                Some(Ok("planted".into()))
            }
            // The owner has no lifecycle command left in flight.
            ["check-reconciled"] => {
                let runtime = world.runtime.as_ref()?;
                Some(
                    if !runtime.owner.session_status().lifecycle_pending
                        && runtime.lifecycle_inflight.is_empty()
                    {
                        Ok("no open left undecided".into())
                    } else {
                        Err("an open is still undecided".into())
                    },
                )
            }
            // The deadlines the coordinator armed, read on the virtual clock.
            ["timers"] => {
                let runtime = world.runtime.as_ref()?;
                let now = crate::mono::now();
                let next = runtime
                    .timers
                    .values()
                    .min()
                    .map(|due| due.saturating_duration_since(now).as_millis());
                Some(Ok(match next {
                    Some(next) => {
                        format!("{} armed, the first due in {next}ms", runtime.timers.len())
                    }
                    None => "none armed".into(),
                }))
            }
            // The one real sleep of the replays: real time passes, and no
            // decision of the stepped actors may depend on it.
            ["real-sleep", ms] => {
                let Ok(ms) = ms.parse::<u64>() else {
                    return Some(Err(format!("real-sleep {ms:?}")));
                };
                thread::sleep(Duration::from_millis(ms));
                Some(Ok(format!("{ms}ms of real time passed")))
            }
            // The client's session is in the coordinator's live cache, with
            // the revision the cache keeps for it and the operation that
            // opened it.
            ["check-live", client] => {
                let runtime = world.runtime.as_ref()?;
                let Some(session) = runtime.sessions.get(client.as_bytes()) else {
                    return Some(Err(format!("no live session of {client}")));
                };
                let Some(opened_by) = session.opened_by else {
                    return Some(Err(format!("the live session of {client} has no opener")));
                };
                if runtime.session_revisions.get(&session.id) != Some(&session.revision)
                    || !runtime.session_ids.contains(&session.id)
                {
                    return Some(Err(format!("the cache of {client}'s session is torn")));
                }
                *live.borrow_mut() = Some((session.id, session.revision, opened_by));
                Some(Ok(format!(
                    "session of {client} live at revision {}",
                    session.revision.get()
                )))
            }
            _ => None,
        },
    ))
}

/// Clears the faults a run planted on this thread.
struct Faults;

impl Drop for Faults {
    fn drop(&mut self) {
        LIFECYCLE_FAULT.with(|planted| planted.borrow_mut().take());
        super::UNDECIDED_LIFECYCLE_AS_REFUSED.with(|planted| planted.set(false));
        super::SUPPRESS_CLOSED_SESSION_CHANGE.with(|planted| planted.set(false));
    }
}

/// One run of `schedule` on `dir`, then its schedule as executed.
fn replay(dir: &Directory, schedule: &str) -> (Result<(), String>, String) {
    replay_live(dir, schedule).0
}

/// `replay`, with what `check-live` read.
fn replay_live(dir: &Directory, schedule: &str) -> ((Result<(), String>, String), Live) {
    let world = world(&dir.0, schedule);
    let live = Live::default();
    let result = try_run(&world, schedule, &r1_actions(&live));
    let executed = world.borrow().executed_text();
    eprintln!("--- replay as executed ---\n{executed}---");
    ((result, executed), live)
}

/// The first failed line of a schedule as executed.
fn first_failure(executed: &str) -> Option<&str> {
    executed.lines().find(|line| line.contains(" # FAILED: "))
}

/// The R1 mutant is killed where it must be: A's premature refusal is the
/// first failure, read at the observation that precedes A's resolution.
fn killed_at_premature_refusal(executed: &str) -> Result<(), String> {
    match first_failure(executed) {
        Some("expect untouched A # FAILED: a frame was queued for A") => Ok(()),
        other => Err(format!("not killed at A's premature refusal: {other:?}")),
    }
}

/// The journal of `dir`.
fn journal(dir: &Directory) -> Vec<serde_json::Value> {
    std::fs::read_to_string(dir.0.join("events.jsonl"))
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect()
}

fn rows<'j>(journal: &'j [serde_json::Value], kind: &str) -> Vec<&'j serde_json::Value> {
    journal.iter().filter(|row| row["kind"] == kind).collect()
}

/// The operation whose answer the fault withheld: the only undecided one,
/// a session open answered in a group.
fn lost_open(journal: &[serde_json::Value]) -> serde_json::Value {
    let undecided = rows(journal, "store_result_undecided");
    assert_eq!(undecided.len(), 1, "{undecided:?}");
    assert_eq!(undecided[0]["command_kind"], "SessionOpen");
    assert_eq!(undecided[0]["details"]["cause"], "answer_withheld");
    assert_eq!(undecided[0]["details"]["group"], true);
    undecided[0]["operation"].clone()
}

/// The outcomes of `store_resolved` for `operation`.
fn resolutions(journal: &[serde_json::Value], operation: &serde_json::Value) -> Vec<String> {
    rows(journal, "store_resolved")
        .into_iter()
        .filter(|row| &row["operation"] == operation)
        .map(|row| row["details"]["outcome"].as_str().unwrap().to_owned())
        .collect()
}

/// The session opens the store executed, by operation.
fn executed_opens(journal: &[serde_json::Value]) -> Vec<(serde_json::Value, bool)> {
    rows(journal, "store_result")
        .into_iter()
        .filter(|row| row["command_kind"] == "SessionOpen")
        .map(|row| {
            (
                row["operation"].clone(),
                row["details"]["committed_now"] == true,
            )
        })
        .collect()
}

/// The CONNACK lines of a schedule as executed.
fn connacks(executed: &str) -> Vec<&str> {
    executed
        .lines()
        .filter(|line| line.starts_with("expect connack"))
        .collect()
}

#[test]
fn r1_a_lost_open_answer_of_a_group_is_resolved_from_its_own_receipt() {
    if left_out_without_the_tick(
        "r1_a_lost_open_answer_of_a_group_is_resolved_from_its_own_receipt",
        "its kept transcript records the coordinator's waits bounded by the 20 ms tick; without it a wait ends when the next obligation is due",
    ) {
        return;
    }
    let dir = Directory::new("r1");
    let _faults = Faults;
    let (result, executed) = replay(&dir, &r1_schedule());
    result.unwrap();
    assert_eq!(executed.trim(), R1_EXECUTED.trim());
    let journal = journal(&dir);
    // One lifecycle group of both opens.
    let groups: Vec<_> = rows(&journal, "store_group")
        .into_iter()
        .map(|row| row["details"]["commands"].clone())
        .collect();
    assert_eq!(groups, [serde_json::json!(2)], "the opens were one group");
    // A's resolution is the one of A's lost open, and reads its commit.
    let lost = lost_open(&journal);
    assert_eq!(resolutions(&journal, &lost), ["committed"]);
    // Each open executed once, both committed, A's among them.
    let opens = executed_opens(&journal);
    assert_eq!(opens.len(), 2, "{opens:?}");
    assert!(opens.iter().all(|(_, committed)| *committed), "{opens:?}");
    assert!(opens.iter().any(|(operation, _)| *operation == lost));
    // No CONNACK to A before its resolution; then 0x00 to each, once.
    assert_eq!(
        connacks(&executed),
        [
            "expect connack B 0x00 # CONNACK 0x00 session present 0",
            "expect connack A 0x00 # CONNACK 0x00 session present 0",
        ]
    );
    assert!(executed.contains("expect untouched A # nothing queued or received"));
    reopened_with_both_sessions(&dir);
}

/// The reopened store answers both clients with Session Present.
fn reopened_with_both_sessions(dir: &Directory) {
    let (result, executed) = replay(dir, REOPEN);
    result.unwrap();
    assert_eq!(executed.trim(), REOPEN_EXECUTED.trim());
    assert_eq!(
        connacks(&executed),
        [
            "expect connack A 0x00 # CONNACK 0x00 session present 1",
            "expect connack B 0x00 # CONNACK 0x00 session present 1",
        ]
    );
}

#[test]
fn r1_control_a_withheld_open_is_fenced_and_refused() {
    if left_out_without_the_tick(
        "r1_control_a_withheld_open_is_fenced_and_refused",
        "its kept transcript records the coordinator's waits bounded by the 20 ms tick; without it a wait ends when the next obligation is due",
    ) {
        return;
    }
    let dir = Directory::new("r1-control");
    let _faults = Faults;
    let (result, executed) = replay(&dir, &control_schedule());
    result.unwrap();
    assert_eq!(executed.trim(), CONTROL_EXECUTED.trim());
    let journal = journal(&dir);
    let lost = lost_open(&journal);
    assert_eq!(resolutions(&journal, &lost), ["rejectedcertain"]);
    let opens = executed_opens(&journal);
    assert_eq!(opens.len(), 1, "only B's open was executed: {opens:?}");
    assert!(opens.iter().all(|(operation, _)| *operation != lost));
    assert_eq!(
        connacks(&executed),
        [
            "expect connack B 0x00 # CONNACK 0x00 session present 0",
            "expect connack A 0x88 # CONNACK 0x88 session present 0",
        ]
    );
    let sessions = mqttiumd_store_sqlite::SqliteStore::inspect(&dir.0.join("store.sqlite"))
        .unwrap()
        .sessions;
    assert_eq!(sessions.len(), 1, "B's session only");
}

#[test]
fn r1b_an_open_resolved_after_its_connect_deadline_is_reconciled_without_a_connack() {
    if left_out_without_the_tick(
        "r1b_an_open_resolved_after_its_connect_deadline_is_reconciled_without_a_connack",
        "its kept transcript records the coordinator's waits bounded by the 20 ms tick; without it a wait ends when the next obligation is due",
    ) {
        return;
    }
    r1b(&r1b_schedule(), R1B_EXECUTED.trim());
}

/// R1b with three seconds of real time between the freezing of the virtual
/// clock and A's open: every deadline the coordinator arms and tests is on
/// the virtual clock, so the replay executes as R1b does.
#[test]
fn r1b_executes_the_same_after_a_real_delay_before_the_open() {
    if left_out_without_the_tick(
        "r1b_executes_the_same_after_a_real_delay_before_the_open",
        "its kept transcript records the coordinator's waits bounded by the 20 ms tick; without it a wait ends when the next obligation is due",
    ) {
        return;
    }
    const SLEEP: &str = "real-sleep 3000";
    let schedule = r1b_schedule().replacen(
        "send A connect r1-a\n",
        &format!("{SLEEP}\nsend A connect r1-a\n"),
        1,
    );
    let expected = R1B_EXECUTED.trim().replacen(
        "send A connect r1-a # ",
        &format!("{SLEEP} # 3000ms of real time passed\nsend A connect r1-a # "),
        1,
    );
    r1b(&schedule, &expected);
}

/// One run of an R1b schedule, which must execute to `expected`.
fn r1b(schedule: &str, expected: &str) {
    let dir = Directory::new("r1b");
    let _faults = Faults;
    let ((result, executed), live) = replay_live(&dir, schedule);
    result.unwrap();
    assert_eq!(executed.trim(), expected);
    let journal = journal(&dir);
    let lost = lost_open(&journal);
    assert_eq!(resolutions(&journal, &lost), ["committed"]);
    // A was closed by its CONNECT deadline, before the resolution.
    let closed: Vec<_> = rows(&journal, "connection_closed")
        .into_iter()
        .filter(|row| row["connection"] == "1")
        .map(|row| row["details"]["code"].clone())
        .collect();
    assert_eq!(closed, ["connect_deadline"], "A's close");
    // Before the stop, A's session was live in the coordinator's cache,
    // opened by the lost operation, and its establishment journalled.
    let (session, _, opened_by) = live.borrow().expect("check-live ran");
    assert_eq!(crate::events::operation(opened_by), lost);
    let established: Vec<_> = rows(&journal, "session_established")
        .into_iter()
        .filter(|row| row["operation"] == lost)
        .collect();
    assert_eq!(established.len(), 1, "{established:?}");
    assert_eq!(
        established[0]["details"]["session"],
        session.get().to_string()
    );
    assert_eq!(established[0]["details"]["source"], "lifecycle_commit");
    assert_eq!(
        connacks(&executed),
        ["expect connack B 0x00 # CONNACK 0x00 session present 0"],
        "A was closed with no CONNACK"
    );
    assert!(
        executed.contains("expect closed A # closed, nothing received")
            || executed.contains("expect closed A # reset, nothing received"),
        "{executed}"
    );
    reopened_with_both_sessions(&dir);
}

/// The mutant: a runtime that applies an undecided lifecycle answer as a
/// refusal fails R1.
#[test]
fn r1_fails_when_an_undecided_open_is_taken_as_refused() {
    let dir = Directory::new("r1-mutant");
    let _faults = Faults;
    super::UNDECIDED_LIFECYCLE_AS_REFUSED.with(|planted| planted.set(true));
    let (result, executed) = replay(&dir, &r1_schedule());
    let refused = result.expect_err("the mutant passes R1");
    eprintln!("R1 under the mutant: {refused}\n{executed}");
    killed_at_premature_refusal(&executed).unwrap();
}

/// The kill of the R1 mutant names its place: another first failure, a
/// socket time-out for one, is no kill.
#[test]
fn the_r1_mutant_kill_is_not_any_failure() {
    let premature = "coord # again\nexpect untouched A # FAILED: a frame was queued for A\n";
    killed_at_premature_refusal(premature).unwrap();
    for other in [
        "expect connack B 0x00 # FAILED: no frame: Resource temporarily unavailable (os error 11)\n",
        "expect incoming A connect # FAILED: connect of A did not happen within 30s\n",
        "expect connack B 0x00 # FAILED: no frame: timed out\n\
         expect untouched A # FAILED: a frame was queued for A\n",
        "coord # again\n",
    ] {
        assert!(killed_at_premature_refusal(other).is_err(), "{other}");
    }
}

/// The mutant of the live reconciliation: a coordinator that drops the
/// session change of A's resolved open, whose connection is closed, fails
/// R1b before the stop, although the store holds A's session.
#[test]
fn r1b_fails_when_the_session_change_of_a_closed_connection_is_dropped() {
    let dir = Directory::new("r1b-mutant");
    let _faults = Faults;
    super::SUPPRESS_CLOSED_SESSION_CHANGE.with(|planted| planted.set(true));
    let (result, executed) = replay(&dir, &r1b_schedule());
    let refused = result.expect_err("the mutant passes R1b");
    eprintln!("R1b under the mutant: {refused}\n{executed}");
    assert_eq!(
        first_failure(&executed),
        Some("check-live r1-a # FAILED: no live session of r1-a")
    );
}

/// A schedule as executed is itself a schedule: replayed, the kept text of
/// R1 executes to the same text.
#[test]
fn r1_kept_as_executed_replays_to_itself() {
    if left_out_without_the_tick(
        "r1_kept_as_executed_replays_to_itself",
        "its kept transcript records the coordinator's waits bounded by the 20 ms tick; without it a wait ends when the next obligation is due",
    ) {
        return;
    }
    let dir = Directory::new("r1-kept");
    let _faults = Faults;
    let (result, executed) = replay(&dir, R1_EXECUTED);
    result.unwrap();
    assert_eq!(executed.trim(), R1_EXECUTED.trim());
}

/// R1 with the trace of `models/session-open-batch` recorded (ADR 0072 §4):
/// from the coordinator listening on a fresh store, the model's initial
/// state, to the opens settled. `trace-begin` precedes the fault, and
/// `trace-settled` records the terminal state and ends the recording.
#[cfg(feature = "model-trace")]
fn traced(schedule: &str, fault: &str) -> String {
    let fault = format!("fault {fault} r1-a\n");
    assert_eq!(schedule.matches(&fault).count(), 1, "{schedule}");
    schedule
        .replacen(&fault, &format!("trace-begin\n{fault}"), 1)
        .replacen("check-reconciled\n", "check-reconciled\ntrace-settled\n", 1)
}

/// The records of a recording, kept when `trace-settled` ends it.
#[cfg(feature = "model-trace")]
type Records = Rc<RefCell<Vec<String>>>;

/// R1's actions and the two of the recording: `trace-begin`, and
/// `trace-settled`, which records the owner's sessions (each client's
/// session in the coordinator's cache, and the owner's count), whether an
/// open is still undecided, and the sessions the store holds, its
/// incarnation and its last opened epoch, read from its file on a connection of its own, then takes
/// the records of this thread.
#[cfg(feature = "model-trace")]
fn r1_trace_actions(live: &Live, store: std::path::PathBuf, records: &Records) -> Actions {
    let inner = r1_actions(live);
    let records = Rc::clone(records);
    Rc::new(RefCell::new(
        move |world: &mut World, words: &[&str]| match words {
            ["trace-begin"] => {
                crate::model_trace::begin();
                Some(Ok("recording".into()))
            }
            ["trace-settled"] => {
                let runtime = world.runtime.as_ref()?;
                // Each client's session as the coordinator binds it: its id
                // and the operation that opened it.
                let owner: Vec<serde_json::Value> = runtime
                    .sessions
                    .iter()
                    .map(|(client, session)| {
                        crate::model_trace::binding(
                            client.as_slice(),
                            session.id,
                            session.opened_by,
                        )
                    })
                    .collect();
                let state = match mqttiumd_store_sqlite::SqliteStore::inspect(&store) {
                    Ok(state) => state,
                    Err(error) => return Some(Err(format!("store unreadable: {error:?}"))),
                };
                let obs = serde_json::json!({
                    "owner": owner,
                    "sessions": runtime.owner.session_status().sessions,
                    "pending": runtime.owner.session_status().lifecycle_pending
                        || !runtime.lifecycle_inflight.is_empty(),
                    "store": crate::writer::trace_store_bindings(&state),
                    "incarnation": crate::model_trace::incarnation(
                        state.ledger.incarnation().get()
                    ),
                    "epoch": state.ledger.last_opened().get(),
                });
                crate::model_trace::emit(|| {
                    Some(crate::model_trace::Record::new(
                        crate::model_trace::Actor::Coord,
                        "Settled",
                        obs,
                    ))
                });
                *records.borrow_mut() = crate::model_trace::finish();
                Some(Ok("settled; recording ended".into()))
            }
            _ => (inner.borrow_mut())(world, words),
        },
    ))
}

/// The header of a trace of the family `session-open-batch` recorded from
/// R1 or its control.
#[cfg(feature = "model-trace")]
fn trace_header(scenario: &str, fault: &str, planted: &str) -> String {
    serde_json::json!({
        "schema": crate::model_trace::SCHEMA,
        "family": "session-open-batch",
        "scope": {
            // The clients that submit, A then B.
            "clients": ["r1-a", "r1-b"],
            // The owner of the coordinator's lifecycle operations.
            "owner": 0,
            "capacity": crate::writer::SESSIONS,
            // The owner's MAX_CONCURRENT_SESSION_OPENS.
            "max_concurrent": 16,
            "store": "sqlite",
            "replay": scenario,
            "fault": fault,
            // The client whose answer the fault loses or withholds.
            "fault_client": "r1-a",
            "planted": planted,
            "from": "the coordinator listening, the store fresh",
            "to": "no open left undecided",
            "order": "one thread: emission order",
        },
    })
    .to_string()
}

/// Runs `schedule` recording, and returns the run's result, its schedule as
/// executed and the trace's lines; writes them to
/// `MQTTIUMD_MODEL_TRACE_DIR/<name>` when that is set.
#[cfg(feature = "model-trace")]
fn r1_recorded(
    schedule: &str,
    scenario: &str,
    fault: &str,
    planted: &str,
    name: &str,
) -> (Result<(), String>, String, Vec<String>) {
    let dir = Directory::new("r1-trace");
    let _faults = Faults;
    if planted == "undecided-as-refused" {
        super::UNDECIDED_LIFECYCLE_AS_REFUSED.with(|planted| planted.set(true));
    }
    let world = world(&dir.0, schedule);
    let records = Records::default();
    let actions = r1_trace_actions(&Live::default(), dir.0.join("store.sqlite"), &records);
    let result = try_run(&world, schedule, &actions);
    // A run that failed before `trace-settled` leaves its records here.
    let rest = crate::model_trace::finish();
    let executed = world.borrow().executed_text();
    eprintln!("--- replay as executed ---\n{executed}---");
    let mut lines = vec![trace_header(scenario, fault, planted)];
    lines.extend(records.take());
    lines.extend(rest);
    if let Some(out) = std::env::var_os("MQTTIUMD_MODEL_TRACE_DIR") {
        let path = std::path::Path::new(&out).join(name);
        std::fs::write(&path, lines.join("\n") + "\n").unwrap();
        eprintln!("trace written to {}", path.display());
    }
    (result, executed, lines)
}

/// The actions of a recorded trace, in emission order.
#[cfg(feature = "model-trace")]
fn trace_actions(lines: &[String]) -> Vec<String> {
    lines[1..]
        .iter()
        .map(|line| {
            let row: serde_json::Value = serde_json::from_str(line).unwrap();
            row["action"].as_str().unwrap().to_owned()
        })
        .collect()
}

#[cfg(feature = "model-trace")]
#[test]
fn r1_records_a_trace_of_the_session_open_batch_family() {
    let schedule = traced(&r1_schedule(), "lose-answer");
    let (result, executed, lines) = r1_recorded(
        &schedule,
        "r1-lost-open-answer",
        "lose-answer",
        "none",
        "r1.ndjson",
    );
    result.unwrap();
    assert!(executed.contains("expect connack A 0x00 # CONNACK 0x00 session present 0"));
    assert!(executed.contains("trace-settled # settled; recording ended"));
    assert_eq!(
        trace_actions(&lines).last().map(String::as_str),
        Some("Settled")
    );
}

#[cfg(feature = "model-trace")]
#[test]
fn r1_records_the_trace_of_the_refused_control() {
    let schedule = traced(&control_schedule(), "withhold");
    let (result, executed, lines) = r1_recorded(
        &schedule,
        "r1-withheld-open",
        "withhold",
        "none",
        "r1-control.ndjson",
    );
    result.unwrap();
    assert!(executed.contains("expect connack A 0x88 # CONNACK 0x88 session present 0"));
    assert_eq!(
        trace_actions(&lines).last().map(String::as_str),
        Some("Settled")
    );
}

/// The R1 mutant, recorded without the step that stops R1 on it: the
/// runtime applies A's undecided answer as a refusal, and A is refused
/// although the store committed its open. The checker must refuse it.
#[cfg(feature = "model-trace")]
#[test]
fn r1_records_the_trace_of_an_undecided_open_taken_as_refused() {
    let schedule = traced(
        &schedule(
            "r1-lost-open-answer",
            "fault lose-answer r1-a",
            "
check-reconciled
",
            STOP,
        )
        .replacen("expect untouched A\n", "expect connack A 0x80\n", 1),
        "lose-answer",
    );
    let (result, executed, lines) = r1_recorded(
        &schedule,
        "r1-lost-open-answer",
        "lose-answer",
        "undecided-as-refused",
        "r1-undecided-as-refused.ndjson",
    );
    result.unwrap();
    // The open was refused (0x80, Unspecified error) although it committed.
    assert!(executed.contains("expect connack A 0x80 # CONNACK 0x80 session present 0"));
    assert_eq!(
        trace_actions(&lines).last().map(String::as_str),
        Some("Settled")
    );
}
