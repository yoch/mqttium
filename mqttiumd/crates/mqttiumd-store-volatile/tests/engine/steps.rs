//! Every sequence of three steps, and every step on a medium that fails.
use mqttiumd_contract::opening::OpeningOutcome;

use super::*;
use mqttiumd_lab::store::conformance::opening_command;
use mqttiumd_store_api::AdminRefused;

#[derive(Clone, Copy, Debug)]
enum Step {
    Apply(usize),
    Resolve(u64),
    Release,
    OpenEpoch,
    Collect,
    DeleteTarget,
}

const STEPS: [Step; 9] = [
    Step::Apply(0),
    Step::Apply(1),
    Step::Apply(2),
    Step::Resolve(1),
    Step::Resolve(5),
    Step::Release,
    Step::OpenEpoch,
    Step::Collect,
    Step::DeleteTarget,
];

/// What the step answers, whatever it asks.
fn answer(step: Step, world: &World<()>, store: &mut impl DurableStore) -> String {
    let (b, c, first) = (world.b, world.c, world.epoch);
    match step {
        Step::Apply(index) => {
            let command = match index {
                0 => world.admission(1, 7, b"payload", &[b, c]),
                1 => world.admission(2, 7, b"payload", &[b]),
                _ => world.admission(3, 8, b"", &[]),
            };
            format!("{:?}", store.apply(&command))
        }
        Step::Resolve(sequence) => {
            let operation = operation_id(first, sequence);
            let known = store.established(operation);
            format!("{known:?} {:?}", store.resolve_and_fence(operation))
        }
        Step::Release => format!("{:?}", store.apply(&world.release(4, 7, 1))),
        Step::OpenEpoch => {
            let command = opening_command(store);
            format!("{:?}", store.open_epoch(&command))
        }
        Step::Collect => {
            let collect = AdminCommand::CollectClosedEpochs { through: first };
            format!("{:?}", store.admin(collect))
        }
        Step::DeleteTarget => {
            let delete = AdminCommand::DeleteSession { session: c };
            format!("{:?}", store.admin(delete))
        }
    }
}

/// The pages of what a run that starts reads.
fn pages(store: &dyn DurableStore) -> String {
    let (mut cursor, mut pages) = (None, String::new());
    loop {
        let page = store.recover(cursor, 2);
        pages += &format!("{page:?}");
        match page {
            Ok(page) if page.next.is_some() => cursor = page.next,
            _ => return pages,
        }
    }
}

/// The same answers and the same state after each step of each sequence, and
/// once the store opened again from its log, then from a checkpoint. Each
/// sequence has its own stores: one thread for each processor plays them.
#[test]
fn every_sequence_of_three_steps_is_answered_as_by_the_reference() {
    let runs = STEPS.len().pow(3);
    let next = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for _ in 0..std::thread::available_parallelism().map_or(1, usize::from) {
            scope.spawn(|| {
                loop {
                    let number = next.fetch_add(1, Ordering::Relaxed);
                    match number / runs {
                        0 => sequence(Contents::InMemory, number),
                        1 => sequence(Contents::OnFile, number % runs),
                        _ => break,
                    }
                }
            });
        }
    });
}

/// The sequence of number `run`.
fn sequence(contents: Contents, run: usize) {
    let count = STEPS.len();
    let mut files = Files::new(Case {
        contents,
        checkpointed: false,
    });
    let mut log = files.world(fixture_limits()).store;
    let mut model = None;
    let world = World::new(&MemoryStore::create).wrap(|store| model = Some(store));
    let mut model = model.expect("a store");
    let same = |log: &LogStore, model: &MemoryStore, context: &str| {
        let state = log.snapshot().expect("healthy");
        assert_eq!(state, model.snapshot().expect("healthy"), "{context}");
        assert_eq!(accounts_match_what_is_held(&state), Ok(()), "{context}");
        assert_eq!(pages(log), pages(model), "{context}");
    };
    let steps = [run % count, run / count % count, run / count / count].map(|n| STEPS[n]);
    for (depth, step) in steps.into_iter().enumerate() {
        let context = format!("{:?}", &steps[..=depth]);
        let answers = (
            answer(step, &world, &mut log),
            answer(step, &world, &mut model),
        );
        assert_eq!(answers.0, answers.1, "{context}");
        same(&log, &model, &context);
    }
    for checkpointed in [false, true] {
        files.case.checkpointed = checkpointed;
        log = files.reopen(log);
        model = MemoryStore::reopen(model.snapshot().expect("healthy"));
        same(&log, &model, &format!("{steps:?}, reopened"));
    }
}

/// No step writes, none answers for certain, and nothing is refused to the
/// same step later.
#[test]
fn a_medium_that_fails_changes_nothing() {
    each_case(|case| {
        let mut twin = Twin::new(case, fixture_limits());
        let world = &twin.model;
        let (epoch, session) = (world.epoch, world.c);
        let message = world.admission(1, 7, b"payload", &[world.b]);
        let before = twin.state();
        twin.durability(Durability::Failing);
        let reply = twin.apply(&message);
        let unknown = StoreOutcome::PendingOrUnknown;
        assert_eq!(reply.reply(), StoreReply::Outcome(unknown));
        assert!(!reply.wrote());
        assert_eq!(twin.resolve(operation_id(epoch, 9)).outcome, unknown);
        let delete = AdminCommand::DeleteSession { session };
        assert_eq!(
            twin.each(|store| store.admin(delete.clone())),
            Err(AdminRefused::WriteFailed)
        );
        let open = opening_command(&twin.model.store);
        let opened = twin.each(|store| store.open_epoch(&open));
        assert_eq!(opened, Ok(OpeningOutcome::Unknown));
        assert_eq!(twin.state(), before);
        twin.durability(Durability::Available);
        assert!(twin.apply(&message).committed_now());
    });
}
