//! The campaigns' own tests: replayability, the oracles' bite, the smoke
//! campaign and the long campaign.
use super::runner::{Mutant, campaign, replay_kept, run_seed};
use super::*;

fn spec(family: Family, k: usize, faults: bool) -> Spec {
    Spec { family, k, faults }
}

/// The same seed and scheduler give the same run, step for step, and a
/// run kept as text replays to itself without the generator.
#[test]
fn a_seed_runs_to_the_same_schedule_twice_and_its_kept_text_replays_to_itself() {
    for (spec, seeds) in [
        (spec(Family::PubSub, 0, false), 0..4),
        (spec(Family::Opens, 0, true), 0..3),
        (spec(Family::Takeover, 0, false), 0..2),
        (spec(Family::Will, 2, false), 0..2),
        (spec(Family::PubSub, 2, true), 0..3),
    ] {
        for seed in seeds {
            let first = run_seed(spec, seed, Mutant::None);
            let second = run_seed(spec, seed, Mutant::None);
            assert_eq!(
                first.executed, second.executed,
                "{spec:?} seed {seed} ran differently twice"
            );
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
/// takeover, will or all), `MQTTIUMD_CAMPAIGN_K` (0 or 2),
/// `MQTTIUMD_CAMPAIGN_FAULTS` (true or false) and
/// `MQTTIUMD_CAMPAIGN_SEEDS` (`a..b`).
#[test]
#[ignore = "long: run on demand with the MQTTIUMD_CAMPAIGN_* variables"]
fn long_campaign() {
    let family = std::env::var("MQTTIUMD_CAMPAIGN_FAMILY").unwrap_or_else(|_| "all".into());
    let k = env_or("MQTTIUMD_CAMPAIGN_K", 0usize);
    let faults = env_or("MQTTIUMD_CAMPAIGN_FAULTS", false);
    let seeds = std::env::var("MQTTIUMD_CAMPAIGN_SEEDS").unwrap_or_else(|_| "0..100".into());
    let (a, b) = seeds.split_once("..").expect("a..b");
    let seeds = a.parse::<u64>().unwrap()..b.parse::<u64>().unwrap();
    let families: Vec<Family> = [
        Family::PubSub,
        Family::Opens,
        Family::Takeover,
        Family::Will,
    ]
    .into_iter()
    .filter(|f| family == "all" || f.name() == family)
    .collect();
    let mut failing = Vec::new();
    for family in families {
        let (failed, _) = campaign(spec(family, k, faults), seeds.clone());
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
            Mutant::SuppressClosedSessionChange,
            spec(Family::Opens, 0, true),
            "",
        ),
        (
            Mutant::LoseQos1Publish,
            spec(Family::PubSub, 0, false),
            "not delivered",
        ),
        (
            Mutant::StoppedWriteFails,
            spec(Family::PubSub, 0, false),
            "a run with no failure stopped with",
        ),
    ] {
        eprintln!("{mutant:?}: {:?}", caught(mutant, spec, 0..200, oracle));
    }
}
