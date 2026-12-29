//! What a CONNECT the broker has taken gets once its time has ended: Server
//! busy, or a close without an answer.
//!
//! The runtime looks up where the CONNECT waits, takes it out of there, and
//! calls `cutoff`; it then queues the answer or latches the close. A CONNECT
//! that is answered busy may come back at once: it must have left nothing
//! that still opens its session.

/// Where the CONNECT waited, already taken out of there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Waited {
    /// Held until a policy reload ends.
    ReloadHold,
    /// For its password check, or for a place in the pool of checks.
    PasswordCheck,
    /// For the Will lookup of its Client Identifier, no takeover begun.
    WillLookup,
    /// Its session open, not yet handed to the core, no takeover begun.
    OpenQueued,
    /// Nowhere it could be taken out of: its session open can no longer be
    /// withdrawn.
    Nowhere,
}

/// What the CONNECT gets.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cutoff {
    /// Server busy; the stage the journal names.
    Busy(&'static str),
    /// Its connection closes without a CONNACK.
    Silent,
}

/// The stage of a CONNECT whose password check did not end in time.
pub const CHECK_DEADLINE: &str = "check_deadline";

/// What a CONNECT past its time gets, from where it waited and whether the
/// close of an earlier connection of its session began for it.
#[must_use]
pub const fn cutoff(waited: Waited, takeover_begun: bool) -> Cutoff {
    match waited {
        // The earlier connection closes on its own.
        Waited::ReloadHold if takeover_begun => Cutoff::Silent,
        Waited::ReloadHold => Cutoff::Busy("reload_hold"),
        Waited::PasswordCheck => Cutoff::Busy(CHECK_DEADLINE),
        Waited::WillLookup => Cutoff::Busy("will_lookup"),
        Waited::OpenQueued => Cutoff::Busy("open_queued"),
        Waited::Nowhere => Cutoff::Silent,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every case there is, so nothing is left for a proof to add.
    #[test]
    fn every_case_is_as_written() {
        let busy = Cutoff::Busy;
        for (waited, alone, takeover) in [
            (Waited::ReloadHold, busy("reload_hold"), Cutoff::Silent),
            (
                Waited::PasswordCheck,
                busy("check_deadline"),
                busy("check_deadline"),
            ),
            (Waited::WillLookup, busy("will_lookup"), busy("will_lookup")),
            (Waited::OpenQueued, busy("open_queued"), busy("open_queued")),
            (Waited::Nowhere, Cutoff::Silent, Cutoff::Silent),
        ] {
            assert_eq!(cutoff(waited, false), alone, "{waited:?}");
            assert_eq!(cutoff(waited, true), takeover, "{waited:?}, takeover");
        }
    }
}
