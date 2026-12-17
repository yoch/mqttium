//! The relations between the native settings (`mqttiumd_*`) that the run
//! keeps by construction: each holds whatever value the settings take in
//! their own ranges.
use super::*;

/// The prompt resolution of a session open waits a third of the CONNECT
/// timeout, and never longer than the resolution delay (10 s): a CONNECT
/// timeout of 60 s does not make the prompt probe slower than the
/// fallback it precedes.
#[test]
fn the_prompt_resolution_never_waits_longer_than_the_resolution_delay() {
    for (connect, expected) in [(1, 333), (3, 1_000), (30, 10_000), (60, 10_000)] {
        assert_eq!(
            open_resolution_delay_for(Duration::from_secs(connect)),
            LogicalDuration::new(expected),
            "under a CONNECT timeout of {connect} s"
        );
    }
}
