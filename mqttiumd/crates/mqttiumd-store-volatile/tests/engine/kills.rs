//! A process killed while it writes a command, or a group of them, in the
//! log: before the frame none is there, once it is synced all are, and the
//! next run answers them as the reference does.
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::process::ExitStatusExt;
use std::process::{Child, Command as Process, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use mqttiumd_lab::store::child_spawns::spawning;
use mqttiumd_store_volatile::log::LogWritePoint;

use super::group::{lifecycle, own_message_and_claim, pair, pairs, with_a_stale_receiver};
use super::*;

/// Set in the environment of the child: the directory of its store, and
/// `scenario point contents checkpointed`.
const CHILD: &str = "MQTTIUMD_ENGINE_KILL_CHILD";
const HOW: &str = "MQTTIUMD_ENGINE_KILL_HOW";
const AT: &str = "engine-kill-child: at its point";
const PAST: &str = "engine-kill-child: past its point";
/// Exchanges that the store holds before what is cut.
const BEFORE: u64 = 3;

const POINTS: [&str; 3] = ["before", "synced", "applied"];
const SCENARIOS: [&str; 4] = ["message", "close", "replace", "group"];

fn prefix<S: DurableStore>(world: &mut World<S>, scenario: &str) {
    let mut commands = pairs(world, 1..=BEFORE);
    if ["close", "replace"].contains(&scenario) {
        commands.extend(own_message_and_claim(world));
    }
    for command in &commands {
        assert!(world.store.apply(command).committed_now());
    }
}

/// What the process is killed in: one command, or a group with a refused one
/// in its middle, whose receipt is part of it.
fn cut<S>(world: &World<S>, scenario: &str) -> Vec<Command> {
    match scenario {
        "message" => vec![pair(world, BEFORE + 1)[0].clone()],
        "close" | "replace" => vec![lifecycle(world, 10, scenario == "replace")],
        "group" => {
            let mut commands = pairs(world, BEFORE + 1..=BEFORE + 2);
            commands.push(with_a_stale_receiver(world, 100, 50));
            commands.extend(pair(world, BEFORE + 3));
            commands
        }
        _ => unreachable!("{scenario}"),
    }
}

fn submit(store: &mut LogStore, commands: &[Command]) -> Vec<Applied> {
    if let [command] = commands {
        return vec![store.apply(command)];
    }
    let members: Vec<&Command> = commands.iter().collect();
    store.apply_group(&members).expect("within the bound")
}

/// Not a test of its own: the child process, which waits at its point.
#[test]
fn child() {
    let Some(dir) = std::env::var_os(CHILD) else {
        return;
    };
    let how = std::env::var(HOW).expect("how");
    let how: Vec<&str> = how.split(' ').collect();
    let case = Case {
        contents: [Contents::InMemory, Contents::OnFile][usize::from(how[2] == "OnFile")],
        checkpointed: how[3] == "true",
    };
    // The parent removes the directory.
    let files = std::mem::ManuallyDrop::new(Files {
        dir: dir.into(),
        case,
    });
    let mut world = files.world(roomy());
    prefix(&mut world, how[0]);
    files.checkpoint(&mut world.store);
    let commands = cut(&world, how[0]);
    let stop = match how[1] {
        "before" => Some(LogWritePoint::BeforeAppend),
        "synced" => Some(LogWritePoint::AfterSync),
        _ => None,
    };
    world.store.set_write_hook(Some(Box::new(move |point| {
        if Some(point) == stop {
            park(AT);
        }
    })));
    submit(&mut world.store, &commands);
    park(if stop.is_none() { AT } else { PAST });
}

fn park(said: &str) -> ! {
    let mut out = std::io::stdout().lock();
    writeln!(out, "{said}").expect("said");
    out.flush().expect("flushed");
    loop {
        std::thread::sleep(Duration::from_secs(60));
    }
}

/// A child of this test program, killed with the value that names it.
pub(super) struct Holder(Child);

impl Holder {
    /// Runs the child with the store of `files`, and returns once it is at
    /// its point.
    fn spawn(files: &Files, scenario: &str, point: &str) -> Self {
        let Case {
            contents,
            checkpointed,
        } = files.case;
        let how = format!("{scenario} {point} {contents:?} {checkpointed}");
        let spawning = spawning();
        let mut child = Process::new(std::env::current_exe().expect("the test program"))
            .args(["--exact", "kills::child", "--nocapture", "--test-threads=1"])
            .env(CHILD, &files.dir)
            .env(HOW, how)
            .stdout(Stdio::piped())
            .spawn()
            .expect("the child process");
        let stdout = child.stdout.take().expect("its output");
        // Killed also when what follows fails.
        let holder = Self(child);
        let (sender, receiver) = std::sync::mpsc::sync_channel(1);
        std::thread::spawn(move || {
            let mut lines = BufReader::new(stdout.take(4096))
                .lines()
                .map_while(Result::ok);
            let _ = sender.send(lines.find(|line| line.contains("engine-kill-child")));
        });
        let line = receiver
            .recv_timeout(Duration::from_secs(60))
            .expect("the child says where it is");
        // It runs its program: its copies of the files of others are closed.
        drop(spawning);
        assert!(
            line.as_ref().is_some_and(|line| line.ends_with(AT)),
            "{line:?}"
        );
        holder
    }

    pub(super) fn kill(mut self) {
        self.0.kill().expect("killed");
        let status = self.0.wait().expect("reaped");
        assert_eq!(status.signal(), Some(9), "{status:?}");
    }
}

impl Drop for Holder {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// A process that has the store of `files` and waits, all it was asked answered.
pub(super) fn writer(files: &Files) -> Holder {
    Holder::spawn(files, "group", "applied")
}

fn killed_at(case: Case, scenario: &str, point: &str) {
    println!("{scenario} {point}");
    let files = Files::new(case);
    Holder::spawn(&files, scenario, point).kill();

    let mut reference = World::with_limits(&MemoryStore::create, roomy());
    prefix(&mut reference, scenario);
    let commands = cut(&reference, scenario);
    let mut answer = |commands: &[Command]| -> Vec<Applied> {
        commands
            .iter()
            .map(|command| reference.store.apply(command))
            .collect()
    };
    let there = point != "before";
    if there {
        assert!(wrote(&answer(&commands)).iter().all(|wrote| *wrote));
    }
    let mut store = files.open(roomy());
    let found = store.snapshot().expect("healthy");
    assert_eq!(accounts_match_what_is_held(&found), Ok(()));
    if !there {
        for command in &commands {
            assert_eq!(store.established(operation(command)), Ok(None));
        }
    }
    let state = reference.store.snapshot().expect("healthy");
    assert_eq!(found, state);
    // The session ended with all that was its own, and nothing else did.
    if there && ["close", "replace"].contains(&scenario) {
        assert!(!found.sessions.contains_key(&reference.b));
        assert_eq!(found.sessions.len(), 2 + usize::from(scenario == "replace"));
        assert_eq!(found.obligations.len(), 4);
        assert!((found.obligations.values()).all(|row| row.target == reference.c));
        assert!(found.outbound.is_empty() && found.inbound.is_empty());
    }
    // Submitted again: decided now, or answered from its receipt.
    let expected: Vec<Applied> = commands
        .iter()
        .map(|command| reference.store.apply(command))
        .collect();
    assert!(wrote(&expected).iter().all(|wrote| *wrote != there));
    assert_eq!(submit(&mut store, &commands), expected);
    let state = reference.store.snapshot().expect("healthy");
    assert_eq!(store.snapshot().expect("healthy"), state);
    assert_eq!(files.reopen(store).snapshot().expect("healthy"), state);
}

#[test]
fn a_killed_process_leaves_all_of_a_command_or_nothing() {
    each_case(|case| {
        for scenario in SCENARIOS {
            for point in POINTS {
                killed_at(case, scenario, point);
            }
        }
    });
}

/// A group is one frame, whose steps are passed once; a command alone is one
/// too; what is recognised is none.
#[test]
fn a_group_is_written_once() {
    each_case(|case| {
        let files = Files::new(case);
        let mut world = files.world(roomy());
        prefix(&mut world, "group");
        let passed = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&passed);
        world.store.set_write_hook(Some(Box::new(move |point| {
            seen.lock().expect("not poisoned").push(point);
        })));
        let frame = [
            LogWritePoint::BeforeAppend,
            LogWritePoint::BeforeSync,
            LogWritePoint::AfterSync,
        ];
        let written = || std::mem::take(&mut *passed.lock().expect("not poisoned"));
        let commands = cut(&world, "group");
        for new in [true, false] {
            let replies = submit(&mut world.store, &commands);
            assert_eq!(wrote(&replies), [new; 7]);
            assert_eq!(written(), if new { frame.to_vec() } else { vec![] });
        }
        assert_eq!(world.store.apply_group(&[]), Ok(vec![]));
        assert_eq!(written(), []);
        for command in pairs(&world, 10..=11) {
            assert!(world.store.apply(&command).committed_now());
            assert_eq!(written(), frame);
        }
    });
}
