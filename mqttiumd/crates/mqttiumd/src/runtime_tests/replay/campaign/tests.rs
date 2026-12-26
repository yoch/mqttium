//! The campaigns' own tests: replayability, the oracles' bite, the smoke
//! campaign and the long campaign.
use super::runner::{
    Mutant, SeedOutcome, campaign, foreign_oracle, replay_kept, retained_read_oracle, run_seed,
};
use super::*;

fn spec(family: Family, k: usize, faults: bool) -> Spec {
    Spec {
        family,
        k,
        faults,
        undecided: false,
        stops: false,
        single: false,
    }
}

/// Every family of the campaigns, in the order of `long_campaign`.
const FAMILIES: [Family; 9] = [
    Family::PubSub,
    Family::Opens,
    Family::Takeover,
    Family::Will,
    Family::Ordered,
    Family::Qos2,
    Family::Offline,
    Family::Retained,
    Family::Expiry,
];

/// Where two runs of one seed first differ, with who set each actor's wake
/// around the lines before it in each run: `None` when they are the same.
fn divergence(first: &SeedOutcome, second: &SeedOutcome) -> Option<String> {
    for (run, (a, b)) in first.executed.iter().zip(&second.executed).enumerate() {
        if a == b {
            continue;
        }
        // The header is the first line of the text; the notes follow the
        // executed lines.
        let (a_lines, b_lines): (Vec<&str>, Vec<&str>) = (a.lines().collect(), b.lines().collect());
        let at = (0..a_lines.len().max(b_lines.len()))
            .find(|at| a_lines.get(*at) != b_lines.get(*at))
            .unwrap_or_default();
        let mut text = format!("run {run} differs at line {at}:\n");
        for (name, lines, outcome) in [("first", &a_lines, first), ("second", &b_lines, second)] {
            text.push_str(&format!("--- {name} run ---\n"));
            for line in at.saturating_sub(4)..=at {
                let note = line
                    .checked_sub(1)
                    .and_then(|index| outcome.wakes.get(run)?.get(index))
                    .map_or("", String::as_str);
                text.push_str(&format!(
                    "{line}: {}\n      wakes {note}\n",
                    lines.get(line).copied().unwrap_or("<end>")
                ));
            }
        }
        return Some(text);
    }
    (first.executed.len() != second.executed.len()).then(|| {
        format!(
            "{} runs, then {}",
            first.executed.len(),
            second.executed.len()
        )
    })
}

/// The same seed and scheduler give the same run, step for step, and a
/// run kept as text replays to itself without the generator: every
/// family, K = 0 and K = 2, with and without faults, the seeds
/// `MQTTIUMD_DETERMINISM_SEEDS` (`a..b`, 0..2 by default). A divergence
/// prints where the runs part and who set each actor's wake before it.
#[test]
fn a_seed_runs_to_the_same_schedule_twice_and_its_kept_text_replays_to_itself() {
    let seeds = std::env::var("MQTTIUMD_DETERMINISM_SEEDS").unwrap_or_else(|_| "0..2".into());
    let (a, b) = seeds.split_once("..").expect("a..b");
    let seeds = a.parse::<u64>().unwrap()..b.parse::<u64>().unwrap();
    let mut diverged = Vec::new();
    for family in FAMILIES {
        for k in [0, 2] {
            for faults in [false, true] {
                let spec = spec(family, k, faults);
                for seed in seeds.clone() {
                    let first = run_seed(spec, seed, Mutant::None);
                    let second = run_seed(spec, seed, Mutant::None);
                    if let Some(report) = divergence(&first, &second) {
                        eprintln!("{spec:?} seed {seed} ran differently twice: {report}");
                        if let Some(dir) = std::env::var_os("MQTTIUMD_CAMPAIGN_DIR") {
                            let dir = std::path::PathBuf::from(dir);
                            let _ = std::fs::create_dir_all(&dir);
                            let name = format!("{}-k{k}-{faults}-seed{seed}", family.name());
                            for (which, outcome) in [("first", &first), ("second", &second)] {
                                let mut text = String::new();
                                for (run, executed) in outcome.executed.iter().enumerate() {
                                    let notes = outcome.wakes.get(run).cloned().unwrap_or_default();
                                    for (index, line) in executed.lines().enumerate() {
                                        text.push_str(&format!("{line}\n"));
                                        if let Some(note) =
                                            index.checked_sub(1).and_then(|i| notes.get(i))
                                        {
                                            text.push_str(&format!("    wakes {note}\n"));
                                        }
                                    }
                                }
                                let _ = std::fs::write(dir.join(format!("{name}.{which}")), text);
                            }
                        }
                        diverged.push(format!("{spec:?} seed {seed}"));
                        continue;
                    }
                    for (index, (result, executed)) in replay_kept(spec, seed, &first.executed)
                        .into_iter()
                        .enumerate()
                    {
                        assert_eq!(
                            result.is_ok(),
                            first.failures.iter().all(|f| !f.starts_with("run:")),
                            "{spec:?} seed {seed}: {result:?}"
                        );
                        assert_eq!(
                            executed, first.executed[index],
                            "{spec:?} seed {seed}: run {index} kept does not replay to itself"
                        );
                    }
                }
            }
        }
    }
    assert!(diverged.is_empty(), "diverged: {diverged:#?}");
}

/// The seeds of the smoke campaign: every family, K = 0 and K = 2, with
/// and without faults.
const SMOKE: [(Family, usize, bool, std::ops::Range<u64>); 6] = [
    (Family::PubSub, 0, false, 0..6),
    (Family::Opens, 0, true, 0..6),
    (Family::Takeover, 0, false, 0..4),
    (Family::Will, 0, false, 0..4),
    (Family::PubSub, 2, true, 0..6),
    (Family::Will, 2, false, 0..3),
];

/// A short campaign of every family; it fails on any failing seed and says
/// which of its listed transitions no seed reached.
#[test]
fn smoke_campaign() {
    let mut failing = Vec::new();
    for (family, k, faults, seeds) in SMOKE {
        let (failed, _coverage) = campaign(spec(family, k, faults), seeds);
        failing.extend(failed);
    }
    assert!(failing.is_empty(), "failing seeds: {failing:#?}");
}

fn env_or<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

/// The long campaign: `MQTTIUMD_CAMPAIGN_FAMILY` (pubsub, opens,
/// takeover, will, ordered, qos2, offline, retained, expiry or all), `MQTTIUMD_CAMPAIGN_K` (0 or 2),
/// `MQTTIUMD_CAMPAIGN_FAULTS` (true or false) and
/// `MQTTIUMD_CAMPAIGN_SEEDS` (`a..b`).
#[test]
#[ignore = "long: run on demand with the MQTTIUMD_CAMPAIGN_* variables"]
fn long_campaign() {
    let family = std::env::var("MQTTIUMD_CAMPAIGN_FAMILY").unwrap_or_else(|_| "all".into());
    let k = env_or("MQTTIUMD_CAMPAIGN_K", 0usize);
    let faults = env_or("MQTTIUMD_CAMPAIGN_FAULTS", false);
    let undecided = env_or("MQTTIUMD_CAMPAIGN_UNDECIDED", false);
    let stops = env_or("MQTTIUMD_CAMPAIGN_STOPS", false);
    let single = env_or("MQTTIUMD_CAMPAIGN_SINGLE", false);
    let seeds = std::env::var("MQTTIUMD_CAMPAIGN_SEEDS").unwrap_or_else(|_| "0..100".into());
    let (a, b) = seeds.split_once("..").expect("a..b");
    let seeds = a.parse::<u64>().unwrap()..b.parse::<u64>().unwrap();
    let families: Vec<Family> = [
        Family::PubSub,
        Family::Opens,
        Family::Takeover,
        Family::Will,
        Family::Ordered,
        Family::Qos2,
        Family::Offline,
        Family::Retained,
        Family::Expiry,
    ]
    .into_iter()
    .filter(|f| family == "all" || f.name() == family)
    .collect();
    let mut failing = Vec::new();
    for family in families {
        let spec = Spec {
            undecided,
            stops,
            single,
            ..spec(family, k, faults)
        };
        let (failed, _) = campaign(spec, seeds.clone());
        failing.extend(failed);
    }
    assert!(failing.is_empty(), "failing seeds: {failing:#?}");
}

/// Searches seeds for one a mutant makes fail through `oracle`.
fn caught(mutant: Mutant, spec: Spec, seeds: std::ops::Range<u64>, oracle: &str) -> Option<u64> {
    for seed in seeds {
        let outcome = run_seed(spec, seed, mutant);
        if outcome.failures.iter().any(|f| f.contains(oracle)) {
            eprintln!("{mutant:?} caught by seed {seed}: {:?}", outcome.failures);
            return Some(seed);
        }
    }
    None
}

/// The mutants each oracle catches, and the seeds that catch them: search
/// with `MQTTIUMD_CAMPAIGN_SEARCH=1`.
#[test]
#[ignore = "a search for the seeds the kept mutant tests name"]
fn search_mutant_seeds() {
    for (mutant, spec, oracle) in [
        (
            Mutant::UndecidedAsRefused,
            spec(Family::Opens, 0, true),
            "but the store holds the session",
        ),
        (
            Mutant::LoseQos1Publish,
            spec(Family::Opens, 0, false),
            "not delivered",
        ),
        (
            Mutant::LoseQos1Publish,
            spec(Family::PubSub, 2, false),
            "quiescence",
        ),
        (
            Mutant::ClearDup,
            spec(Family::Takeover, 0, true),
            "again without DUP",
        ),
        (
            Mutant::StoppedWriteFails,
            spec(Family::PubSub, 0, false),
            "a run with no failure stopped with",
        ),
        (
            Mutant::ReorderQos1,
            spec(Family::Ordered, 0, false),
            "published before it on",
        ),
        (
            Mutant::DoubleQos1,
            spec(Family::Ordered, 0, false),
            "twice on one connection",
        ),
        (
            Mutant::DoubleQos1,
            spec(Family::Ordered, 0, false),
            "still in use by",
        ),
        (
            Mutant::MisrouteQos1,
            spec(Family::Opens, 0, false),
            "with no subscription",
        ),
        (
            Mutant::PanicOnQos1,
            spec(Family::PubSub, 0, false),
            "run: panic:",
        ),
        (
            Mutant::LoseQos1AtReopen,
            spec(Family::PubSub, 0, false),
            "was not redelivered",
        ),
        (
            Mutant::SessionClockStopped,
            spec(Family::Expiry, 0, false),
            "with Session Present, its session ended",
        ),
        (
            Mutant::SessionClockStopped,
            spec(Family::Expiry, 0, false),
            "though 1s or more had passed",
        ),
        (
            Mutant::SessionClockStopped,
            spec(Family::Expiry, 0, false),
            "after its deadline",
        ),
    ] {
        eprintln!("{mutant:?}: {:?}", caught(mutant, spec, 0..400, oracle));
    }
}

/// Whether a run's schedule took a session over while a PUBACK the old
/// connection sent was still unread by the broker (its input held), and
/// the new connection then read a redelivery with DUP: the schedule of the
/// real-thread failure of `sharded_churn_takeover_and_persistent_reconnect_replay`.
fn takeover_over_an_unread_puback(executed: &str) -> bool {
    let lines: Vec<&str> = executed.lines().collect();
    let Some(held) = lines.iter().position(|l| l.starts_with("hold-input A ")) else {
        return false;
    };
    let Some(puback) = lines[held..]
        .iter()
        .position(|l| l.starts_with("puback A "))
        .map(|at| at + held)
    else {
        return false;
    };
    let released = |from: usize, to: usize| {
        lines[from..to]
            .iter()
            .any(|l| l.starts_with("release-input A "))
    };
    let Some(open) = lines[puback..]
        .iter()
        .position(|l| l.starts_with("open A2 "))
        .map(|at| at + puback)
    else {
        return false;
    };
    !released(held, open)
        && lines[open..]
            .iter()
            .any(|l| l.starts_with("read A2 ") && l.contains(" dup "))
}

/// Searches the takeover seeds for that schedule, and names each one as it is
/// found: the kept test needs one that has it both with the 20 ms tick and
/// without it.
#[test]
#[ignore = "a search for the seed the kept takeover test names"]
fn search_takeover_over_an_unread_puback() {
    for seed in 0..3000 {
        for k in [0, 2] {
            let outcome = run_seed(spec(Family::Takeover, k, true), seed, Mutant::None);
            if takeover_over_an_unread_puback(&outcome.executed[0]) {
                eprintln!("k={k}: takeover over an unread PUBACK at seed {seed}");
            }
        }
    }
}

/// Each oracle bites: a planted defect, a seed of `s6-uniform/6` (the same
/// run as in `s6-uniform/5` and `s6-uniform/4` for these families) that
/// meets it, and the oracle's words in the failure. The same seed without
/// the defect passes every oracle. Since the replay's coordinator consumes
/// a signal left on a runnable pass, as the served loop does, the first
/// seeds that meet them (`search_mutant_seeds`, both modes) replace those
/// kept before for quiescence (0), DUP (75), routing (1) and a message
/// expired (96).
const BITES: [(Mutant, Family, usize, bool, u64, &str); 14] = [
    // Session Present and refusals against the store.
    (
        Mutant::UndecidedAsRefused,
        Family::Opens,
        0,
        true,
        1,
        "but the store holds the session",
    ),
    // At least once to each subscription that held.
    (
        Mutant::LoseQos1Publish,
        Family::Opens,
        0,
        false,
        30,
        "not delivered after the drain",
    ),
    // Quiescence at the end of the drain.
    (
        Mutant::LoseQos1Publish,
        Family::PubSub,
        2,
        false,
        1,
        "quiescence: not quiescent",
    ),
    // A second read of a QoS 1 publication is DUP.
    (
        Mutant::ClearDup,
        Family::Takeover,
        0,
        true,
        2,
        "again without DUP",
    ),
    // A named shutdown, clean when nothing failed.
    (
        Mutant::StoppedWriteFails,
        Family::PubSub,
        0,
        false,
        0,
        "a run with no failure stopped with",
    ),
    // Per-stream order of first reads (MQTT-4.6.0-5).
    (
        Mutant::ReorderQos1,
        Family::Ordered,
        0,
        false,
        0,
        "published before it on",
    ),
    // No PUBLISH sent twice on one connection (MQTT-4.4.0-1).
    (
        Mutant::DoubleQos1,
        Family::Ordered,
        0,
        false,
        0,
        "twice on one connection",
    ),
    // No identifier reused while live (MQTT-2.2.1-4).
    (
        Mutant::DoubleQos1,
        Family::Ordered,
        0,
        false,
        0,
        "still in use by",
    ),
    // No delivery without a subscription.
    (
        Mutant::MisrouteQos1,
        Family::Opens,
        0,
        false,
        7,
        "with no subscription",
    ),
    // No panic of the test thread.
    (
        Mutant::PanicOnQos1,
        Family::PubSub,
        0,
        false,
        0,
        "run: panic:",
    ),
    // The reopen redelivers what the store kept.
    (
        Mutant::LoseQos1AtReopen,
        Family::PubSub,
        0,
        false,
        22,
        "was not redelivered",
    ),
    // Session Present 0 once a session's interval passed offline.
    (
        Mutant::SessionClockStopped,
        Family::Expiry,
        0,
        false,
        4,
        "with Session Present, its session ended",
    ),
    // The remaining Message Expiry Interval, and no expired message sent.
    (
        Mutant::SessionClockStopped,
        Family::Expiry,
        0,
        false,
        14,
        "a new PUBLISH of a message expired",
    ),
    // Nothing left in the store after its expiry.
    (
        Mutant::SessionClockStopped,
        Family::Expiry,
        0,
        false,
        0,
        "after its deadline",
    ),
];

#[test]
fn each_oracle_catches_its_planted_defect_on_a_kept_seed() {
    for (mutant, family, k, faults, seed, oracle) in BITES {
        let spec = spec(family, k, faults);
        let clean = run_seed(spec, seed, Mutant::None);
        assert!(
            clean.failures.is_empty(),
            "{spec:?} seed {seed} fails with no defect: {:?}",
            clean.failures
        );
        let planted = run_seed(spec, seed, mutant);
        assert!(
            planted.failures.iter().any(|f| f.contains(oracle)),
            "{mutant:?} on {spec:?} seed {seed} not caught by {oracle:?}: {:?}",
            planted.failures
        );
    }
}

/// The generator, not a hand-written schedule, reaches the takeover over
/// an unread PUBACK, at K = 0 and K = 2: the old connection's PUBACK held
/// in its input, the new connection's CONNECT taken, the delivery read
/// again with DUP by the new connection; every oracle holds, and the kept
/// text replays to itself. The seeds are the first that reach it in both
/// modes (`search_takeover_over_an_unread_puback`).
#[test]
fn the_generator_reaches_a_takeover_over_an_unread_puback() {
    for (k, seed) in [(0, 459), (2, 226)] {
        let spec = spec(Family::Takeover, k, true);
        let outcome = run_seed(spec, seed, Mutant::None);
        assert!(
            takeover_over_an_unread_puback(&outcome.executed[0]),
            "k={k} seed {seed} no longer takes over an unread PUBACK:\n{}",
            outcome.executed[0]
        );
        assert!(outcome.failures.is_empty(), "{:?}", outcome.failures);
        for (index, (result, executed)) in replay_kept(spec, seed, &outcome.executed)
            .into_iter()
            .enumerate()
        {
            result.unwrap();
            assert_eq!(executed, outcome.executed[index]);
        }
    }
}

/// A client comes back while its old connection has not read its PUBACK, at K = 0
/// and K = 2. The takeover waits for that, and the coordinator with it: no pass
/// that a time-out began leaves something due. At K = 2 it once turned for ever,
/// as the clock of a replay stands still while an actor can run (seed 430).
#[test]
fn a_takeover_over_an_unread_puback_lets_the_coordinator_rest() {
    for (k, seed) in [(0, 459), (2, 430)] {
        let outcome = run_seed(spec(Family::Takeover, k, true), seed, Mutant::None);
        let run = &outcome.executed[0];
        let at = |line: &str| run.find(line).unwrap_or(usize::MAX);
        assert!(
            at("\nhold-input A ") < at("\npuback A 1 ") && at("\npuback A 1 ") < at("\nopen A2 "),
            "k={k} seed {seed} no longer comes back over an unread PUBACK:\n{run}"
        );
        assert!(
            !run.contains("\ncoord # by time-out; wait 0ms"),
            "k={k} seed {seed}: the coordinator turns:\n{}",
            &run[..run.len().min(16_000)]
        );
        assert!(outcome.failures.is_empty(), "{:?}", outcome.failures);
    }
}

/// The faulted seeds of the next test, with the coordinator's 20 ms tick
/// (`MQTTIUMD_CAPPED_IDLE=1`) and without it (the default run): the first
/// seeds of the qos2 family, K = 0, with faults, whose run reaches every
/// precondition of the test (`search_recovered_pubrel_seeds`). With the
/// tick, seeds 200, 201 and 298 of 0..300 meet them; seed 14, kept before,
/// no longer does once no Will discovery is due while a Will read, an
/// admission, a lifecycle operation or a subscription change is pending
/// (the stop finds nothing stored for `s`). Without it, no seed of 0..300
/// meets them, and the first above were seeds 446 and 463; seed 95, kept
/// before, no longer does on the same revision (the stop finds only m1
/// stored for `s`). Since the replay's coordinator consumes a signal left
/// on a runnable pass, as the served loop does, 446 no longer does either
/// (the stop finds nothing stored for `s`), and seeds 185, 319, 524 and
/// 551 do (with the tick: 200, 304, 305 and 398). Since a transport whose
/// peer ended its input stays open until the coordinator closes it, 200
/// no longer does with the tick (the stop finds nothing stored for `s`):
/// seeds 199, 304, 305, 398, 446 and 547 of 0..600 do; 185 still does
/// without it.
const CAPPED_PUBREL_SEED: u64 = 199;
const UNCAPPED_PUBREL_SEED: u64 = 185;

/// Whether the faulted run of `seed` reaches the preconditions of the next
/// test: two executions, m0 and m1 stored for `s` at the stop, m0 claimed,
/// m1 read by S before the stop, PUBREL 1 read by R0 after the reopen, and
/// no oracle failed.
fn reaches_a_recovered_pubrel(seed: u64) -> bool {
    let outcome = run_seed(spec(Family::Qos2, 0, true), seed, Mutant::None);
    let held = outcome.stored_at_stop.get("s").cloned().unwrap_or_default();
    outcome.executed.len() == 2
        && held.contains(&"m0".to_owned())
        && held.contains(&"m1".to_owned())
        && outcome.claimed_at_stop.contains("m0")
        && outcome.executed[0]
            .lines()
            .any(|line| line.starts_with("read S ") && line.contains(" m1"))
        && outcome.executed[1]
            .lines()
            .any(|line| line.starts_with("read R0 ") && line.contains("PUBREL 1"))
        && outcome.failures.is_empty()
}

/// Searches the faulted seeds of the next test in this run's mode
/// (`MQTTIUMD_CAPPED_IDLE=1` for the tick), seeds 0..600.
#[test]
#[ignore = "a search for the seeds the recovered PUBREL test names"]
fn search_recovered_pubrel_seeds() {
    let found: Vec<u64> = (0..600)
        .filter(|seed| reaches_a_recovered_pubrel(*seed))
        .collect();
    eprintln!(
        "uncapped {}: a recovered PUBREL at seeds {found:?}",
        uncapped()
    );
}

/// Kept seeds of the qos2 family (`s6-uniform/6`, the run of
/// `s6-uniform/5`, K = 0) where the store
/// reopens on a session whose first delivery awaits its PUBCOMP: seed 266
/// with no fault (the next delivery queued, never sent), and with faults
/// `CAPPED_PUBREL_SEED` with the 20 ms tick (`MQTTIUMD_CAPPED_IDLE=1`) or
/// `UNCAPPED_PUBREL_SEED` without it (the next one sent before the stop
/// and unanswered; with the tick, seed 14 until no Will discovery was due
/// while a lifecycle operation was pending, seed 200
/// until the Will inventory was read only when owed, 199 until the writer
/// waited for a signal only). Both runs
/// execute; the store at the stop holds m0 claimed (its PUBREL due: the
/// reopened connection reads PUBREL 1) and m1, read and unanswered or
/// never read before the stop; the
/// resumed connection must get the PUBREL, then the next PUBLISH.
#[test]
fn a_reopened_session_gets_its_next_delivery_after_a_recovered_pubrel() {
    let mut failing = Vec::new();
    let faulted = if uncapped() {
        UNCAPPED_PUBREL_SEED
    } else {
        CAPPED_PUBREL_SEED
    };
    for (faults, seed, m1_sent) in [(false, 266, false), (true, faulted, true)] {
        let outcome = run_seed(spec(Family::Qos2, 0, faults), seed, Mutant::None);
        let held = outcome.stored_at_stop.get("s").cloned().unwrap_or_default();
        assert_eq!(outcome.executed.len(), 2, "seed {seed}: the reopen ran");
        assert!(
            held.contains(&"m0".to_owned()) && held.contains(&"m1".to_owned()),
            "seed {seed}: the store held {held:?}"
        );
        assert!(outcome.claimed_at_stop.contains("m0"), "seed {seed}");
        let m1_read = outcome.executed[0]
            .lines()
            .any(|line| line.starts_with("read S ") && line.contains(" m1"));
        assert_eq!(m1_read, m1_sent, "seed {seed}: m1 read before the stop");
        assert!(
            outcome.executed[1]
                .lines()
                .any(|line| line.starts_with("read R0 ") && line.contains("PUBREL 1")),
            "seed {seed}: the reopened connection got m0's PUBREL"
        );
        if !outcome.failures.is_empty() {
            failing.push(format!(
                "qos2 k=0 faults={faults} seed {seed}: {:?}",
                outcome.failures
            ));
        }
    }
    assert!(failing.is_empty(), "{failing:#?}");
}

/// The executed line's action and its outcome.
fn action_and_outcome(line: &str) -> (Vec<&str>, &str) {
    let (action, outcome) = line.split_once(" # ").unwrap_or((line, ""));
    (action.split_whitespace().collect(), outcome)
}

/// The messages of the PUBLISH packets a read outcome holds.
fn published(outcome: &str) -> impl Iterator<Item = &str> {
    outcome
        .split("; ")
        .filter(|packet| packet.starts_with("PUBLISH "))
        .filter_map(|packet| packet.split_whitespace().last())
}

/// Whether S's filter of a pubsub run matches `topic` (`t/a`, `t/b`, `u/a`).
fn matches(filter: &str, topic: &str) -> bool {
    match filter {
        "t/#" | "t/+" => topic.starts_with("t/"),
        _ => filter == topic,
    }
}

/// The messages of the scenario of the next test that `run`, the executed
/// text of a pubsub run, carries: S leaves (DISCONNECT or a shut socket)
/// with m0 written to it and not acknowledged; at least two QoS 1 publications
/// matching S's filter are published after S left and committed (their
/// PUBACK read by the publisher) before S2 resumes the session; S2 reads
/// m0 again with DUP, acknowledges it, and only then reads each of the
/// offline messages. `None` when one of these is missing.
fn resumed_offline_delivery(run: &str) -> Option<Vec<String>> {
    let lines: Vec<_> = run.lines().map(action_and_outcome).collect();
    let at = |wanted: &dyn Fn(&[&str], &str) -> bool| {
        lines
            .iter()
            .position(|(action, outcome)| wanted(action, outcome))
    };
    let filter = lines.iter().find_map(|(action, _)| match action[..] {
        ["subscribe", "S", _, filter, _] => Some(filter),
        _ => None,
    })?;
    let left = at(&|action, _| matches!(action[..], ["leave" | "shut", "S", ..]))?;
    let resumed = at(&|action, _| matches!(action[..], ["open", "S2", ..]))?;
    let offline: Vec<String> = lines[left..resumed]
        .iter()
        .filter_map(|(action, _)| match action[..] {
            ["publish", "P", pid, topic, "1", message] if matches(filter, topic) => {
                Some((pid, message))
            }
            _ => None,
        })
        .filter(|(pid, _)| {
            let acknowledged = format!("PUBACK {pid} 0x00");
            lines[left..resumed].iter().any(|(action, outcome)| {
                action[..] == ["read", "P"] && outcome.contains(&acknowledged)
            })
        })
        .map(|(_, message)| message.to_owned())
        .collect();
    let dup = at(&|action, outcome| {
        action[..] == ["read", "S2"]
            && outcome
                .split("; ")
                .any(|packet| packet.starts_with("PUBLISH ") && packet.ends_with(" dup m0"))
    })?;
    let acknowledged = dup
        + lines[dup..]
            .iter()
            .position(|(action, _)| matches!(action[..], ["puback", "S2", _]))?;
    let after: Vec<&str> = lines[acknowledged..]
        .iter()
        .filter(|(action, _)| action[..] == ["read", "S2"])
        .flat_map(|(_, outcome)| published(outcome))
        .collect();
    (left < resumed && offline.len() >= 2 && offline.iter().all(|m| after.contains(&m.as_str())))
        .then_some(offline)
}

/// Whether the run of `seed` (pubsub family, K = 0, no fault) carries the
/// scenario of the next test (`resumed_offline_delivery`) and no oracle
/// failed.
fn reaches_a_resumed_offline_delivery(seed: u64) -> bool {
    let outcome = run_seed(spec(Family::PubSub, 0, false), seed, Mutant::None);
    outcome
        .executed
        .first()
        .is_some_and(|run| resumed_offline_delivery(run).is_some())
        && outcome.failures.is_empty()
}

/// Searches the seeds of the pubsub family that carry the scenario of the
/// next test in this run's mode (`MQTTIUMD_CAPPED_IDLE=1` for the tick),
/// seeds 0..600. None does, with or without the tick: the generator's
/// subscriber leaves before two more matching QoS 1 messages are
/// committed only rarely, and never with its first delivery written and
/// unacknowledged (the seeds kept before, 2 then 165, published a single
/// matching message, and the DUP of m0 alone passed). The scenario is a
/// directed run instead.
#[test]
#[ignore = "a search for seeds that carry the resumed offline delivery"]
fn search_resumed_offline_delivery_seeds() {
    let found: Vec<u64> = (0..600)
        .filter(|seed| reaches_a_resumed_offline_delivery(*seed))
        .collect();
    eprintln!(
        "uncapped {}: a resumed offline delivery at seeds {found:?}",
        uncapped()
    );
}

/// A step of a directed run: a line of the schedule, the acknowledgement
/// a client owes first, or `Drive`.
enum Directed {
    Line(&'static str),
    /// `puback <client> <pid>`, with the identifier of the client's first
    /// delivery not acknowledged.
    Ack(&'static str),
    /// The actors enabled are stepped, the first of the coordinator, the
    /// writer and the shards each time, each step followed by `settle`,
    /// until none is; before the coordinator serves, time advances to the
    /// next instant an actor waits for.
    Drive,
}

/// The generator of a directed run: `steps` in order, no seed.
fn directed(steps: Vec<Directed>, wire: &SharedWire) -> Feed {
    let wire = Rc::clone(wire);
    let mut steps: VecDeque<Directed> = steps.into();
    let mut settle = false;
    let mut budget = STEP_BUDGET;
    Rc::new(RefCell::new(move |world: &World, _: bool| {
        if std::mem::take(&mut settle) {
            return Some("settle".to_owned());
        }
        loop {
            match steps.front()? {
                Directed::Line(line) => {
                    let line = (*line).to_owned();
                    steps.pop_front();
                    return Some(line);
                }
                Directed::Ack(client) => {
                    let line = wire
                        .borrow()
                        .handles
                        .get(*client)
                        .and_then(|handle| handle.owed.front().copied())
                        .map_or_else(
                            || format!("puback {client} owes nothing"),
                            |(pid, _)| format!("puback {client} {pid}"),
                        );
                    steps.pop_front();
                    return Some(line);
                }
                Directed::Drive => {
                    let Some(left) = budget.checked_sub(1) else {
                        steps.clear();
                        return Some("stuck the step budget is spent".to_owned());
                    };
                    budget = left;
                    if let Some(actor) = enabled_actors(world).first() {
                        settle = true;
                        return Some(actor.to_string());
                    }
                    if world.coord_phase != CoordPhase::Serving {
                        return Generator::advance(world);
                    }
                    steps.pop_front();
                }
            }
        }
    }))
}

/// A persistent subscriber S on t/a is written m0 and leaves without
/// acknowledging it; the publisher P then publishes m1 and m2 on t/a at
/// QoS 1, each committed (its PUBACK read) while s is offline; S2 resumes
/// s with a Receive Maximum of 1, reads m0 again with DUP and acknowledges
/// it: m1, then m2, must follow, each after the acknowledgement of the
/// one before. A directed run (no seed carries it: see the search above).
#[test]
fn a_resumed_session_gets_what_was_committed_while_it_was_offline() {
    use Directed::{Ack, Drive, Line};
    let mut steps = vec![Drive];
    let lines = |text: &'static str| text.lines().map(str::trim).filter(|l| !l.is_empty());
    for part in [
        "connect S\nacceptor",
        "open S s keep never\nexpect queued S connect\nsettle",
        "read S\nsubscribe S 1 t/a 1\nexpect queued S subscribe\nsettle",
        "read S\nconnect P\nacceptor",
        "open P p keep end\nexpect queued P connect\nsettle",
        "read P\npublish P 1 t/a 1 m0\nexpect queued P publish\nsettle",
        "read P\nread S\nleave S\nexpect queued S disconnect\nsettle",
        "publish P 2 t/a 1 m1\nexpect queued P publish\nsettle",
        "read P\npublish P 3 t/a 1 m2\nexpect queued P publish\nsettle",
        "read P\nconnect S2\nacceptor",
        "open S2 s keep never rm:1\nexpect queued S2 connect\nsettle",
    ] {
        steps.extend(lines(part).map(Line));
        steps.push(Drive);
    }
    for _ in 0..3 {
        steps.extend([
            Line("read S2"),
            Ack("S2"),
            Line("expect queued S2 puback"),
            Line("settle"),
            Drive,
        ]);
    }
    let dir = Directory::new("resumed-offline");
    let header = "mqttiumd-replay/v1 scenario=resumed-offline k=0 store=sqlite";
    let world = world(&dir.0, header);
    let wire: SharedWire = Rc::new(RefCell::new(Wire::default()));
    watch_commits(&wire);
    world.borrow_mut().feed = Some(directed(steps, &wire));
    let result = try_run(&world, header, &actions(&wire));
    world.borrow_mut().feed = None;
    let run = world.borrow().executed_text();
    result.unwrap_or_else(|reason| panic!("{reason}\n{run}"));
    assert_eq!(
        resumed_offline_delivery(&run),
        Some(vec!["m1".to_owned(), "m2".to_owned()]),
        "{run}"
    );
}

/// Kept seed of the qos2 family (`s6-uniform/6`, the run of
/// `s6-uniform/5`, K = 0, no fault, seed
/// 78): after the reopen, m0's PUBREL is due; a fresh publisher sends m1
/// while s is still offline; R0 resumes and reads PUBREL 1: m1 must
/// follow.
#[test]
fn a_session_reopened_offline_gets_what_was_committed_before_it_resumed() {
    let outcome = run_seed(spec(Family::Qos2, 0, false), 78, Mutant::None);
    assert_eq!(outcome.executed.len(), 2);
    let reopen = &outcome.executed[1];
    let published = reopen.lines().position(|l| l.starts_with("publish Q "));
    let resumed = reopen.lines().position(|l| l.starts_with("open R0 "));
    assert!(published.is_some() && published < resumed, "{reopen}");
    assert!(
        reopen
            .lines()
            .any(|l| l.starts_with("read R0 ") && l.contains("PUBREL 1"))
    );
    assert!(
        outcome.failures.is_empty(),
        "qos2 k=0 seed 78: {:?}",
        outcome.failures
    );
}

/// Kept seed of the offline family (`s6-uniform/6`, the run of
/// `s6-uniform/5`, K = 0, no fault, seed
/// 60): m0 and m1 reach S, which closes without answering; a Will and m2
/// are committed for s while it is offline; S2 resumes, is handed m0
/// again and acknowledges it; S3 takes the session over: the Will and m2
/// must reach S3 before the end of the drain. It failed at 0e863416, the
/// discovery handed to S2 dying with it.
#[test]
fn a_takeover_keeps_what_was_committed_while_the_session_was_offline() {
    let outcome = run_seed(spec(Family::Offline, 0, false), 60, Mutant::None);
    let run = &outcome.executed[0];
    assert!(run.lines().any(|l| l.starts_with("shut W ")));
    assert!(
        run.lines()
            .any(|l| l.starts_with("read S2 ") && l.contains("DISCONNECT 0x8e"))
    );
    assert!(
        outcome.failures.is_empty(),
        "offline k=0 seed 60: {:?}",
        outcome.failures
    );
}

/// Kept seed of the offline family with an undecided store answer
/// (`s6-uniform/6`, K = 0, seed 130): W, with a Will, shuts its socket;
/// the session end that publishes its Will (`EndWill`) is not executed
/// and answered PendingOrUnknown; its resolution fences it, certain it
/// never ran. The Will must still reach the subscriber's session, and
/// W's session, which ends with its connection, must end: nothing may
/// wait for a restart of the broker.
#[test]
fn a_fenced_session_end_still_publishes_the_will() {
    let spec = Spec {
        undecided: true,
        ..spec(Family::Offline, 0, false)
    };
    let outcome = run_seed(spec, 130, Mutant::None);
    assert!(
        outcome
            .faults
            .iter()
            .any(|f| f == "store will-end withhold 0"),
        "{:?}",
        outcome.faults
    );
    assert!(
        outcome
            .transitions
            .contains("undecided will-end (withheld) resolved RejectedCertain")
    );
    assert!(
        outcome.executed[0]
            .lines()
            .any(|l| l.starts_with("shut W "))
    );
    assert!(
        outcome.failures.is_empty(),
        "offline+undecided k=0 seed 130: {:?}",
        outcome.failures
    );
}

/// Kept seed of the offline family with faults and an undecided store
/// answer (`s6-uniform/6`, K = 0, seed 3; 51 until the writer waited for a
/// signal only): S2 sends PUBACK for m0, then
/// a normal DISCONNECT; both are framed and wait for the coordinator when
/// S3's CONNECT of the same client takes the session over. They precede
/// that CONNECT: m0 is retired, and S3 does not read it again.
#[test]
fn a_takeover_applies_the_packets_the_old_connection_sent_before_it() {
    let spec = Spec {
        undecided: true,
        ..spec(Family::Offline, 0, true)
    };
    let outcome = run_seed(spec, 3, Mutant::None);
    let executed = &outcome.executed[0];
    let queued = executed
        .lines()
        .position(|l| l.starts_with("expect queued S2 disconnect"))
        .expect("S2's DISCONNECT framed");
    let open = executed
        .lines()
        .position(|l| l.starts_with("open S3 "))
        .expect("S3 connects");
    assert!(queued < open, "{executed}");
    assert!(
        outcome.failures.is_empty(),
        "offline+faults+undecided k=0 seed 3: {:?}",
        outcome.failures
    );
}

/// Kept seed of the ordered family with an undecided store answer
/// (`s6-uniform/6`, K = 0, no other fault, seed 142): S reads m0,
/// answers PUBACK and leaves, its DISCONNECT applied; the finish of m0 is
/// not executed and answered PendingOrUnknown, and its resolution fences
/// it. The broker had the PUBACK: m0 must not be sent again
/// (MQTT-4.4.0-1), and S2, which resumed and acknowledged the rest, must
/// stay connected.
#[test]
fn a_fenced_finish_does_not_forget_the_puback() {
    let spec = Spec {
        undecided: true,
        ..spec(Family::Ordered, 0, false)
    };
    let outcome = run_seed(spec, 142, Mutant::None);
    assert!(
        outcome
            .faults
            .iter()
            .any(|f| f == "store finish withhold 0"),
        "{:?}",
        outcome.faults
    );
    assert!(
        !outcome.executed[0]
            .lines()
            .any(|l| l.starts_with("read S2 ") && l.contains("DISCONNECT 0x97")),
        "S2 was disconnected with 0x97 when the finish was fenced"
    );
    assert!(
        outcome.failures.is_empty(),
        "ordered+undecided k=0 seed 142: {:?}",
        outcome.failures
    );
}

/// Kept seed of the Will family with an undecided store answer
/// (`s6-uniform/6`, K = 0, no other fault, seed 78): W, with a Will,
/// sends DISCONNECT 0x00, which discards its Will (MQTT-3.1.2-10); the
/// session end that discards it is not executed and answered
/// PendingOrUnknown, and its resolution fences it. The Will must never be
/// published: not in the run, nor after the store reopens.
#[test]
fn a_fenced_session_end_after_a_normal_disconnect_never_publishes_the_will() {
    let spec = Spec {
        undecided: true,
        ..spec(Family::Will, 0, false)
    };
    let outcome = run_seed(spec, 78, Mutant::None);
    assert!(
        outcome
            .faults
            .iter()
            .any(|f| f == "store will-end withhold 0"),
        "{:?}",
        outcome.faults
    );
    assert!(
        outcome.executed[0]
            .lines()
            .any(|l| l.starts_with("leave W"))
    );
    assert!(
        outcome.failures.is_empty(),
        "will+undecided k=0 seed 78: {:?}",
        outcome.failures
    );
}

/// Kept seed of the qos2 family with an undecided store answer
/// (`s6-uniform/6`, K = 0, no other fault, seed 36): S2 answers PUBREC
/// for m0 and m1; the answer of m0's PUBREL-ready command is lost. Until
/// its resolution's deadline the session has nothing to send, yet the
/// coordinator and the writer must come to rest: the run must reach that
/// deadline on the virtual clock, which moves only when no actor is
/// enabled. It spun while the readiness of the session called m2's
/// claimed PUBLISH ready though it waits behind m1's PUBREL: the owner
/// read the same empty page of the session's work (`LoadWork` after its
/// `known_through`) again and again.
#[test]
fn an_undecided_pubrel_ready_answer_lets_the_broker_rest() {
    let spec = Spec {
        undecided: true,
        ..spec(Family::Qos2, 0, false)
    };
    let outcome = run_seed(spec, 36, Mutant::None);
    assert!(
        outcome
            .faults
            .iter()
            .any(|f| f == "store pubrel-ready lose 0"),
        "{:?}",
        outcome.faults
    );
    assert!(
        outcome.failures.is_empty(),
        "qos2+undecided k=0 seed 36: {:?}",
        outcome.failures
    );
}

/// Kept seed of the retained family (`s6-uniform/6`, K = 2, no fault,
/// seed 1): E subscribes, the publisher retains m0, m1 and m2 at QoS 0,
/// each reaches E through its shard. After the quiet drain no claim may
/// stay in flight on E's lease: a QoS 0 row counted in the lease when it
/// was published is never released, since only a finished delivery with
/// a packet identifier releases one.
#[test]
fn a_lease_published_over_a_qos0_row_returns_to_zero_in_flight() {
    let outcome = run_seed(spec(Family::Retained, 2, false), 1, Mutant::None);
    assert!(
        outcome.executed[0]
            .lines()
            .any(|l| l.starts_with("read E ") && l.contains("PUBLISH r/b q0 0 m2"))
    );
    assert!(
        outcome.failures.is_empty(),
        "retained k=2 seed 1: {:?}",
        outcome.failures
    );
}

/// The retained oracle judges each publication on its own: a withheld
/// retained QoS 0 command on `r/a` excuses `m0`, the publication it
/// carried, and not `m1`, retained at QoS 0 on `r/b` and known processed
/// (a later PUBACK of its connection) before L subscribed to `r/+`. L read
/// no retained message: the replay of `m1` was lost.
#[test]
fn a_withheld_retained_command_excuses_only_its_own_publication() {
    use mqttiumd_contract::ids::{LogicalOwnerId, OperationSeq, RunEpoch, StoreIncarnation};
    let publication = |topic: &str, qos, payload: &str, sent, acked, retain| Publication {
        handle: "P".into(),
        topic: topic.into(),
        qos,
        payload: payload.into(),
        sent,
        acked,
        will: false,
        retain,
        expiry: None,
    };
    let mut wire = Wire::default();
    for (name, client_id) in [("P", "p"), ("L", "l")] {
        wire.handles.insert(
            name.into(),
            Handle {
                client_id: client_id.into(),
                ..Handle::default()
            },
        );
    }
    wire.publications = vec![
        publication("r/a", 0, "m0", 1, None, true),
        publication("r/b", 0, "m1", 2, None, true),
        publication("t", 1, "m2", 3, Some((0, 4)), false),
    ];
    wire.subscriptions = vec![Subscription {
        handle: "L".into(),
        client_id: "l".into(),
        filter: "r/+".into(),
        sent: 5,
        granted: Some((0, 6)),
        unsubscribed: None,
    }];
    wire.store_fired = vec![crate::writer::StoreFaultFired {
        label: "retained0",
        operation: OperationId::new(
            StoreIncarnation::new(1),
            RunEpoch::new(1),
            LogicalOwnerId::new(0),
            OperationSeq::new(1),
        ),
        fault: LifecycleFault::Withhold,
        resolutions: Vec::new(),
        retained0: Some((b"r/a".to_vec(), 2)),
    }];
    let mut violations = Vec::new();
    retained_read_oracle(&wire, &mut violations);
    assert_eq!(
        violations,
        ["L subscribed to r/+ after m1 was retained on r/b and did not read it"]
    );
}

/// Kept seed of the retained family with an undecided store answer
/// (`s6-uniform/6`, K = 0, seed 25): a retained QoS 0 command is withheld,
/// and L subscribes to `r/+` after m1 was retained on `r/b`. With every
/// retained message lost on the wire (`Mutant::LoseRetained`), the oracle
/// sees that L never read m1; the same seed passes with no defect.
#[test]
fn the_retained_oracle_catches_a_lost_retained_message_beside_a_withheld_command() {
    let spec = Spec {
        undecided: true,
        ..spec(Family::Retained, 0, false)
    };
    let clean = run_seed(spec, 25, Mutant::None);
    assert!(
        clean.failures.is_empty(),
        "retained+undecided k=0 seed 25: {:?}",
        clean.failures
    );
    let planted = run_seed(spec, 25, Mutant::LoseRetained);
    assert!(
        planted
            .faults
            .iter()
            .any(|f| f.starts_with("store retained0 withhold")),
        "{:?}",
        planted.faults
    );
    assert!(
        planted
            .failures
            .iter()
            .any(|f| f.contains("after m1 was retained on r/b and did not read it")),
        "{:?}",
        planted.failures
    );
}

/// Kept seed of the offline family (`s6-uniform/6`, K = 0, no fault, seed
/// 177): S2 resumes session `s`, the broker writes it m0 and m1, then S3
/// takes the session over: DISCONNECT 0x8e on S2, then S3's CONNACK and
/// the two DUP copies. S3 reads first; S2 reads its first deliveries, still
/// unread, after. Judged by the readers' clock, S2's first copies looked
/// like repeats; in the order the broker wrote, they are the first, and a
/// copy without DUP on the later connection is still a repeat.
#[test]
fn the_dup_oracle_judges_a_taken_over_connection_in_the_order_the_broker_wrote() {
    let publish = |pid, dup, payload: &str| Frame::Publish {
        topic: "f/a".into(),
        qos: 1,
        pid,
        dup,
        payload: payload.into(),
        retain: false,
        expiry: None,
    };
    let history = |s3_dup| {
        let mut wire = Wire::default();
        wire.handles.insert(
            "S2".into(),
            Handle {
                client_id: "s".into(),
                open: Some((false, true, 10)),
                frames: vec![
                    (40, publish(1, false, "m0")),
                    (40, publish(2, false, "m1")),
                    (40, Frame::Disconnect { reason: 0x8e }),
                ],
                ..Handle::default()
            },
        );
        wire.handles.insert(
            "S3".into(),
            Handle {
                client_id: "s".into(),
                open: Some((false, true, 20)),
                frames: vec![
                    (
                        30,
                        Frame::Connack {
                            present: true,
                            reason: 0,
                        },
                    ),
                    (30, publish(1, s3_dup, "m0")),
                    (30, publish(2, s3_dup, "m1")),
                ],
                ..Handle::default()
            },
        );
        let mut violations = Vec::new();
        foreign_oracle(&wire, &mut violations);
        violations.retain(|v| v.contains("again without DUP"));
        violations
    };
    assert_eq!(history(true), Vec::<String>::new());
    assert_eq!(
        history(false),
        [
            "S3 read m0 again without DUP",
            "S3 read m1 again without DUP"
        ]
    );
}

/// An expired QoS 1 copy whose claim the store refuses (the expiry sweep
/// removed it first) leaves the next obligation of the connected session
/// to be sent: here m1, committed with m0 for a session resumed with
/// Receive Maximum 1, stays in the store unclaimed while its connection is
/// open (MQTT-4.5.0-1, ADR 0033), unless the step that frees the window
/// names the session.
#[test]
fn a_refused_claim_of_an_expired_copy_lets_the_next_delivery_go() {
    let outcome = run_seed(spec(Family::Expiry, 0, false), 1163, Mutant::None);
    assert!(
        outcome.failures.is_empty(),
        "seed 1163: {:?}",
        outcome.failures
    );
}

/// A Will whose publication command was withheld, then fenced by its
/// resolution, is published while the run lasts (MQTT-3.1.2-8, ADR 0034).
/// The deferred Will has a retry deadline of its own, one resolution delay
/// later, to which the drain advances; the product no longer reads the
/// Will inventory periodically.
#[test]
fn a_fenced_will_publication_is_published_before_the_stop() {
    let spec = Spec {
        undecided: true,
        stops: true,
        ..spec(Family::Will, 0, true)
    };
    let outcome = run_seed(spec, 410, Mutant::None);
    assert!(
        outcome.failures.is_empty(),
        "seed 410: {:?}",
        outcome.failures
    );
}

/// A PUBACK the transport routed to its shard, followed on the same
/// connection by a DISCONNECT the broker took, ends the delivery: the next
/// resume of the session is not sent the message again (MQTT-4.4.0-1).
/// Offline family, K = 2, writer in groups of one.
#[test]
fn a_routed_puback_before_a_disconnect_ends_the_delivery() {
    let spec = Spec {
        single: true,
        ..spec(Family::Offline, 2, true)
    };
    let outcome = run_seed(spec, 119, Mutant::None);
    assert!(
        outcome.failures.is_empty(),
        "seed 119: {:?}",
        outcome.failures
    );
}

/// Expiry family, undecided answers, K = 2, seeds 2020 (with faults) and
/// 2080: the reopen resumes a session whose recovered claim of an expired
/// message does not say that it was sent. It may have been: it is sent again
/// (ADR 0033, "Transmission boundary"), and leaves nothing on the lease.
#[test]
fn a_recovered_claim_of_an_expired_message_ends() {
    for (seed, faults) in [(2020, true), (2080, false)] {
        let spec = Spec {
            undecided: true,
            ..spec(Family::Expiry, 2, faults)
        };
        let outcome = run_seed(spec, seed, Mutant::None);
        assert!(
            outcome.failures.is_empty(),
            "seed {seed}: {:?}",
            outcome.failures
        );
    }
}

/// Expiry family, faults, undecided answers and stops, K = 0, seed 457: a
/// takeover ends the subscriber's connection with DISCONNECT 0x8e before
/// the broker reads the subscriber's own DISCONNECT, whose Session Expiry
/// Interval override is then not taken; the CONNECT's interval stays in
/// force and the session expires during the downtime with what it kept.
#[test]
fn a_disconnect_overtaken_by_a_takeover_keeps_the_connect_interval() {
    let spec = Spec {
        undecided: true,
        stops: true,
        ..spec(Family::Expiry, 0, true)
    };
    let outcome = run_seed(spec, 457, Mutant::None);
    assert!(
        outcome.failures.is_empty(),
        "seed 457: {:?}",
        outcome.failures
    );
}

/// Expiry family, undecided answers, K = 0, seed 192, and K = 2 with
/// faults, seed 387 (985, 1091 and 2596 until the writer waited for a
/// signal only; 310 until the replay's coordinator consumed a signal left
/// on a runnable pass, after which no other seed below 1200 at K = 2
/// reaches it; no other seed below 2400 at K = 0 reaches it now):
/// the run stops early while a session's end
/// (a Detach, or the Close of a DISCONNECT with Session Expiry Interval 0)
/// is not committed, its answer withheld or its command not yet issued.
/// The campaign's stop is crash-like (the replay leaves out
/// `shutdown_sessions`, whose orderly stop reports itself incomplete while
/// an end is owed): the end is lost and the reopen re-detaches the session
/// attached at the stop (ADR 0030, ADR 0071 section 4), which resumes it
/// with Session Present.
#[test]
fn an_end_lost_at_a_crash_like_stop_is_resumed() {
    for (seed, k, faults) in [(192, 0, false), (387, 2, true)] {
        let spec = Spec {
            undecided: true,
            ..spec(Family::Expiry, k, faults)
        };
        let outcome = run_seed(spec, seed, Mutant::None);
        assert!(
            outcome.failures.is_empty(),
            "seed {seed}: {:?}",
            outcome.failures
        );
        assert!(
            outcome
                .transitions
                .contains("reopen resumed a session whose end was lost at a crash-like stop"),
            "seed {seed}: the oracle did not judge a lost end"
        );
    }
}

/// Model `MReadyWork`, `mut-keep-flag-after-pop`, replayed by kept seeds
/// of the pubsub family (`s6-uniform/6`, no fault, seed 0), K = 0 and
/// K = 2: the pop of a work turn leaves the session's once-only flag set,
/// so the next report of the session queues no turn. The checker of
/// stranded work reads the turn in the lanes and reports the session; a
/// checker that took the flag for a turn would see nothing. The same
/// seeds run clean without the defect.
#[test]
fn a_work_flag_left_set_with_no_turn_behind_it_is_reported_as_stranded() {
    for k in [0, 2] {
        let spec = spec(Family::PubSub, k, false);
        let clean = run_seed(spec, 0, Mutant::None);
        assert!(
            clean.failures.is_empty(),
            "k={k}: fails with no defect: {:?}",
            clean.failures
        );
        let planted = run_seed(spec, 0, Mutant::KeepWorkFlagAfterPop);
        assert!(
            planted.failures.iter().any(|f| f.contains("stranded work")),
            "k={k}: a flag with no turn behind it is not reported: {:?}",
            planted.failures
        );
    }
}

/// How the coordinator's waits ended up in the uncapped mode
/// (`UNCAPPED_IDLE`): for each family, K = 0, with and without faults,
/// the seeds `MQTTIUMD_CAMPAIGN_SEEDS` (`0..20` by default), the waits
/// with no time bound and those the tick or a core deadline bounded.
#[test]
#[ignore = "a measure of the uncapped mode's reach, run on demand"]
fn uncapped_wait_counts() {
    let seeds = std::env::var("MQTTIUMD_CAMPAIGN_SEEDS").unwrap_or_else(|_| "0..20".into());
    let (a, b) = seeds.split_once("..").expect("a..b");
    let seeds = a.parse::<u64>().unwrap()..b.parse::<u64>().unwrap();
    let previous = crate::runtime::UNCAPPED_IDLE.with(|uncapped| uncapped.replace(true));
    crate::runtime::WAIT_BOUNDS.with(|bounds| bounds.borrow_mut().clear());
    for family in FAMILIES {
        for faults in [false, true] {
            let (mut unbounded, mut bounded) = (0usize, 0usize);
            for seed in seeds.clone() {
                let outcome = run_seed(spec(family, 0, faults), seed, Mutant::None);
                for text in &outcome.executed {
                    for line in text.lines().filter(|line| line.starts_with("coord #")) {
                        if line.ends_with("wait for a signal") {
                            unbounded += 1;
                        } else if line.contains(" wait ") || line.contains("# wait ") {
                            bounded += 1;
                        }
                    }
                }
            }
            let bounds = crate::runtime::WAIT_BOUNDS
                .with(|bounds| std::mem::take(&mut *bounds.borrow_mut()));
            eprintln!(
                "{} faults={faults}: {unbounded} waits with no time bound, {bounded} bounded; decisions by bound {bounds:?}",
                family.name()
            );
        }
    }
    crate::runtime::UNCAPPED_IDLE.with(|uncapped| uncapped.set(previous));
}
