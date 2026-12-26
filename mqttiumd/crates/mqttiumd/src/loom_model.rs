/// Runs `f` over every interleaving within the harness's own bounds.
///
/// `loom::model` takes its search bounds from the environment
/// (`loom::model::Builder::new` in Loom 0.7.3): `LOOM_MAX_PERMUTATIONS`,
/// `LOOM_MAX_DURATION` and `LOOM_MAX_PREEMPTIONS` cut the search short,
/// `LOOM_CHECKPOINT_FILE` resumes it from a stored path,
/// `LOOM_CHECKPOINT_INTERVAL` paces the first two checks and the
/// checkpoint, and `LOOM_MAX_BRANCHES` sizes each execution's path. Every
/// one of them is set here, whatever the environment says, so no variable,
/// however it reaches the process, can truncate or resume the exploration.
/// `max_branches` stays Loom's own default, 1 000: a larger value explores
/// nothing more, and an execution that exceeds it panics rather than being
/// skipped. `LOOM_LOG` and `LOOM_LOCATION` only add diagnostics and are left
/// alone. A value that does not parse still makes `Builder::new` panic,
/// which fails the harness: a mutant witness expects its own message.
pub(crate) fn model<F>(f: F)
where
    F: Fn() + Sync + Send + 'static,
{
    let mut builder = loom::model::Builder::new();
    builder.max_permutations = None;
    builder.max_duration = None;
    builder.preemption_bound = None;
    builder.checkpoint_file = None;
    builder.checkpoint_interval = 20_000;
    builder.max_branches = 1_000;
    builder.check(f);
}
