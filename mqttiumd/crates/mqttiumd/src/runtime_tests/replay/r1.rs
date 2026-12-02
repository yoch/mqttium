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
//! before the resolution is published. A is closed with no CONNACK, and
//! the resolution, applied afterwards, reconciles the open: the reopened
//! store has A's session.
//!
//! Every client asks for no Keep Alive; nothing here is about Keep Alive.
use super::*;
use crate::writer::{LIFECYCLE_FAULT, LifecycleFault};

/// The writer boots, the coordinator recovers, then waits with its wake
/// clear.
const START: &str = "
writer
coord
coord
writer
writer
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
coord
send A connect r1-a
expect incoming A
coord
send B connect r1-b
expect incoming B
coord
writer
coord
writer
coord
expect connack B 0x00
expect written B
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

/// R1b: A's CONNECT deadline passes before the resolution is published.
fn r1b_schedule() -> String {
    schedule(
        "r1b-lost-open-answer-past-connect-deadline",
        "fault lose-answer r1-a",
        "
advance 3100
coord
expect closed A
writer
coord
check-reconciled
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
coord
connect A
connect B
coord
send A connect r1-a
expect incoming A
coord
send B connect r1-b
expect incoming B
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
writer # wait 100ms
coord # recovered
coord # wait 20ms
coord # by signal; wait 20ms
fault lose-answer r1-a # planted
connect A # accepted by the acceptor
connect B # accepted by the acceptor
coord # by signal; accepted A as 1; accepted B as 2; again
send A connect r1-a # 24 bytes written
expect incoming A # incoming of A seen
coord # again
send B connect r1-b # 24 bytes written
expect incoming B # incoming of B seen
coord # again
writer # by signal; wait 100ms
coord # again
writer # by signal; wait 100ms
coord # again
expect connack B 0x00 # CONNACK 0x00 session present 0
expect written B # write receipt of B seen
expect untouched A # nothing queued or received
writer # by signal; wait 100ms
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
writer # wait 100ms
coord # recovered
coord # wait 20ms
coord # by signal; wait 20ms
fault lose-answer r1-a # planted
connect A # accepted by the acceptor
connect B # accepted by the acceptor
coord # by signal; accepted A as 1; accepted B as 2; again
send A connect r1-a # 24 bytes written
expect incoming A # incoming of A seen
coord # again
send B connect r1-b # 24 bytes written
expect incoming B # incoming of B seen
coord # again
writer # by signal; wait 100ms
coord # again
writer # by signal; wait 100ms
coord # again
expect connack B 0x00 # CONNACK 0x00 session present 0
expect written B # write receipt of B seen
expect untouched A # nothing queued or received
advance 3100 # virtual +3100ms
coord # again
expect closed A # closed, nothing received
writer # by signal; again
coord # again
check-reconciled # no open left undecided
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
writer # wait 100ms
coord # recovered
coord # wait 20ms
coord # by signal; wait 20ms
fault withhold r1-a # planted
connect A # accepted by the acceptor
connect B # accepted by the acceptor
coord # by signal; accepted A as 1; accepted B as 2; again
send A connect r1-a # 24 bytes written
expect incoming A # incoming of A seen
coord # again
send B connect r1-b # 24 bytes written
expect incoming B # incoming of B seen
coord # again
writer # by signal; wait 100ms
coord # again
writer # by signal; wait 100ms
coord # again
expect connack B 0x00 # CONNACK 0x00 session present 0
expect written B # write receipt of B seen
expect untouched A # nothing queued or received
writer # by signal; wait 100ms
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
writer # wait 100ms
coord # recovered
coord # wait 20ms
coord # by signal; wait 20ms
connect A # accepted by the acceptor
connect B # accepted by the acceptor
coord # by signal; accepted A as 1; accepted B as 2; again
send A connect r1-a # 24 bytes written
expect incoming A # incoming of A seen
coord # again
send B connect r1-b # 24 bytes written
expect incoming B # incoming of B seen
coord # again
writer # by signal; wait 100ms
coord # again
writer # by signal; wait 100ms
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

fn r1_actions() -> Actions {
    Rc::new(RefCell::new(
        |world: &mut World, words: &[&str]| match words {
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
    }
}

/// One run of `schedule` on `dir`, then its schedule as executed.
fn replay(dir: &Directory, schedule: &str) -> (Result<(), String>, String) {
    let world = world(&dir.0, schedule);
    let result = try_run(&world, schedule, &r1_actions());
    let executed = world.borrow().executed_text();
    eprintln!("--- replay as executed ---\n{executed}---");
    (result, executed)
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
    let dir = Directory::new("r1b");
    let _faults = Faults;
    let (result, executed) = replay(&dir, &r1b_schedule());
    result.unwrap();
    assert_eq!(executed.trim(), R1B_EXECUTED.trim());
    let journal = journal(&dir);
    let lost = lost_open(&journal);
    assert_eq!(resolutions(&journal, &lost), ["committed"]);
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
}

/// A schedule as executed is itself a schedule: replayed, the kept text of
/// R1 executes to the same text.
#[test]
fn r1_kept_as_executed_replays_to_itself() {
    let dir = Directory::new("r1-kept");
    let _faults = Faults;
    let (result, executed) = replay(&dir, R1_EXECUTED);
    result.unwrap();
    assert_eq!(executed.trim(), R1_EXECUTED.trim());
}
