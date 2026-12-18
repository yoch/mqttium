//! A configuration reload recorded for the trace check of MPolicyReload
//! (`models/policy-reload/README.md`, "Trace check"): the threaded writer
//! stepped on SQLite and the coordinator, on this thread, under the
//! replay's frozen clock (`runtime::replay`), from a run at rest to the
//! end of its events.
//!
//! The set-up, not recorded, is `reload_revocation.rs`'s; the second file
//! lets anonymous clients read `keep/a` only.
//!
//! The run `full`: the first SIGHUP's event pages its purge two copies at
//! a time, and the store defers its first page, sent again at its
//! instant; an anonymous CONNECT arrives and is held, and a second SIGHUP
//! waits for the end of the event; `alice`'s session is revoked; the
//! second event begins as the first ends, holds the CONNECT, pages its
//! purge one copy at a time and releases it at its end. The run
//! `one-page`: one SIGHUP, its purge in one page, nothing deferred, no
//! CONNECT. The planted defect `no-fence-on-deferral`
//! (`WriterMutant::NoFenceOnDeferral`) runs the deferred page without the
//! claim fence.
use super::super::replay::{self, World};
use super::reconcile_schedules::BOB;
use super::reload_revocation::{line, nothing, session_of, to_rest, world_set_up, write_config};
use super::*;
use crate::model_trace::{Actor, Record};
use crate::runtime::reload::trace::FAMILY;
use crate::writer::{WRITER_MUTANT, WriterMutant};

/// The runs of the family.
#[derive(Clone, Copy, PartialEq)]
enum Run {
    Full,
    OnePage,
}

/// A record of the replay, outside the broker.
fn env(actor: Actor, action: &'static str) {
    crate::model_trace::emit(|| Some(Record::new(actor, action, json!({})).family(FAMILY)));
}

/// Records `run` with `planted`, and returns the trace's lines; writes them
/// to `MQTTIUMD_MODEL_TRACE_DIR/<name>` when that is set.
fn recorded(run: Run, planted: Option<WriterMutant>, name: &str) -> Vec<String> {
    let directory = replay::Directory::new("policy-reload-trace");
    let (world, actions) = world_set_up(&directory.0);
    let base = {
        let mut world = world.borrow_mut();
        let runtime = world.runtime.as_mut().unwrap();
        if run == Run::Full {
            runtime.reload.test_deferrals = 1;
            runtime.reload.test_page_rows = Some(2);
        }
        runtime.reload.generation
    };
    WRITER_MUTANT.with(|mutant| mutant.set(planted));
    write_config(&directory.0, &[BOB], Some("topic readwrite keep/#\n"));
    crate::model_trace::begin_exclusive(FAMILY);
    // The model's coordinator starts about to make a pass.
    world.borrow().runtime.as_ref().unwrap().wake.wake();
    to_rest(&world, &actions, nothing);
    env(Actor::Env, "Sighup");
    world
        .borrow()
        .runtime
        .as_ref()
        .unwrap()
        .reload
        .request
        .raise();
    // The second event pages its purge one copy at a time.
    let second = |world: &mut World| {
        let runtime = world.runtime.as_mut().unwrap();
        if runtime.trace_event_generation() == Some(base + 2) {
            runtime.reload.test_page_rows = Some(1);
        }
    };
    to_rest(&world, &actions, second);
    if run == Run::Full {
        // The deferred page's instant.
        env(Actor::Env, "Tick");
        line(&world, &actions, "advance 50");
        line(
            &world,
            &actions,
            "connect late\nacceptor\ncoord\nraw late connect-late\nexpect incoming late connect",
        );
        env(Actor::Client, "Connect");
        write_config(&directory.0, &[BOB], Some("topic readwrite keep/a\n"));
        env(Actor::Env, "Sighup");
        world
            .borrow()
            .runtime
            .as_ref()
            .unwrap()
            .reload
            .request
            .raise();
        to_rest(&world, &actions, second);
    }
    env(Actor::Env, "Quiet");
    WRITER_MUTANT.with(|mutant| mutant.set(None));
    let scope = json!({
        "replay": "policy-reload-trace",
        "run": match run {
            Run::Full => "full",
            Run::OnePage => "one-page",
        },
        "planted": match planted {
            None => "none",
            Some(WriterMutant::NoFenceOnDeferral) => "no-fence-on-deferral",
            Some(other) => panic!("{other:?} is not of this family"),
        },
        "store": "sqlite",
        "k": 0,
        "from": "the run at rest after its set-up, the coordinator about to make a pass",
        "to": "the run at rest, no event under way",
        "order": "one thread: emission order",
    });
    let header = json!({
        "schema": crate::model_trace::SCHEMA,
        "family": FAMILY,
        "scope": scope,
    });
    let mut lines = vec![header.to_string()];
    lines.extend(crate::model_trace::finish());
    if let Some(out) = std::env::var_os("MQTTIUMD_MODEL_TRACE_DIR") {
        let path = Path::new(&out).join(name);
        std::fs::write(&path, lines.join("\n") + "\n").unwrap();
        eprintln!("trace written to {}", path.display());
    }
    let world = world.borrow();
    let runtime = world.runtime.as_ref().unwrap();
    assert!(
        runtime.reload.event.is_none(),
        "no event under way at the end"
    );
    assert_eq!(
        runtime.reload.generation,
        base + if run == Run::Full { 2 } else { 1 },
        "every event completed"
    );
    assert_eq!(
        session_of(&world, Some(b"alice")),
        None,
        "alice's session revoked"
    );
    lines
}

#[test]
fn reload_records_a_trace_of_the_policy_reload_family() {
    let lines = recorded(Run::Full, None, "reload.ndjson");
    assert!(lines.last().unwrap().contains("\"Quiet\""));
}

#[test]
fn reload_records_the_trace_of_a_deferred_page_run_without_its_fence() {
    recorded(
        Run::Full,
        Some(WriterMutant::NoFenceOnDeferral),
        "reload-no-fence-on-deferral.ndjson",
    );
}

#[test]
fn reload_records_the_trace_of_a_one_page_reload() {
    recorded(Run::OnePage, None, "reload-one-page.ndjson");
}
