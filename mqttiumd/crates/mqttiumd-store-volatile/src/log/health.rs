//! Whether the checkpoints of a log are made, and what the operator is told of it.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

/// What a log has to tell the operator, in the order it happened
/// ([`LogStore::take_report`](super::LogStore::take_report)).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Report {
    /// The effect of a rename could not be told: nothing more is written until
    /// the store is opened again, which reads which checkpoint holds.
    Stalled,
    /// Frames are refused at the cap of `.mlog.next` while the image is being
    /// written. Nothing is to be done: they are taken again once it is.
    Late,
    /// A step of a checkpoint failed. Each cause is told once until a
    /// checkpoint is made.
    Failed(&'static str),
    /// Frames are refused at the cap of `.mlog.next` until an image can be made:
    /// at the first one, then every [`REFUSAL_REPORT_EVERY`]. The cause is that
    /// of the first step that failed.
    Refusing { cause: &'static str, since_ms: u64 },
    /// A checkpoint was made after some that failed.
    Recovered,
    /// This many files beside the database look like images an earlier binary
    /// left there. They are kept: removing them is the operator's decision.
    LeftBeside(usize),
}

/// How often a refusal at the cap behind checkpoints that fail is told again.
pub const REFUSAL_REPORT_EVERY: Duration = Duration::from_secs(30);

#[derive(Default)]
pub(super) struct Health {
    state: State,
    untold: VecDeque<Report>,
}

#[derive(Default)]
enum State {
    #[default]
    Sound,
    /// A step of a checkpoint failed, and no checkpoint was made since.
    Failing {
        /// Each told, in the order they came.
        causes: Vec<&'static str>,
    },
    /// The names of the store are not what it left: nothing more is written.
    Stalled,
}

/// Whether frames are refused at the cap until a state is saved. It is kept with
/// that state, and leaves with it.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Refused {
    None,
    /// While it was being written, no attempt having failed: told once.
    Late,
    /// Behind an attempt that failed.
    Untold,
    /// On the clock of the writer.
    Told {
        since: Instant,
        again_at: Instant,
    },
}

impl Health {
    pub(super) fn is_stalled(&self) -> bool {
        matches!(self.state, State::Stalled)
    }

    pub(super) fn stall(&mut self) {
        if !self.is_stalled() {
            self.state = State::Stalled;
            self.untold.push_back(Report::Stalled);
        }
    }

    pub(super) fn failed(&mut self, cause: &'static str) {
        if matches!(self.state, State::Sound) {
            self.state = State::Failing { causes: Vec::new() };
        }
        if let State::Failing { causes } = &mut self.state
            && !causes.contains(&cause)
        {
            causes.push(cause);
            self.untold.push_back(Report::Failed(cause));
        }
    }

    /// A checkpoint is made, and the names it relies on are durable.
    pub(super) fn checkpoint_made(&mut self) {
        if matches!(self.state, State::Failing { .. }) {
            self.state = State::Sound;
            self.untold.push_back(Report::Recovered);
        }
    }

    /// A frame is refused at the cap until the state that `refused` is kept with
    /// is saved.
    pub(super) fn refuses(&mut self, refused: &mut Refused) {
        match (&self.state, *refused) {
            (State::Sound, Refused::None) => {
                *refused = Refused::Late;
                self.untold.push_back(Report::Late);
            }
            (State::Failing { .. }, Refused::None | Refused::Late) => *refused = Refused::Untold,
            _ => {}
        }
    }

    pub(super) fn left_beside(&mut self, files: usize) {
        if files > 0 {
            self.untold.push_back(Report::LeftBeside(files));
        }
    }

    /// `refused` is that of the state to save, if there is one.
    pub(super) fn take_report(
        &mut self,
        refused: Option<&mut Refused>,
        now: Instant,
    ) -> Option<Report> {
        if let Some(report) = self.untold.pop_front() {
            return Some(report);
        }
        let State::Failing { causes } = &self.state else {
            return None;
        };
        let refused = refused?;
        let since = match *refused {
            Refused::Untold => now,
            Refused::Told { since, again_at } if now >= again_at => since,
            _ => return None,
        };
        *refused = Refused::Told {
            since,
            again_at: now + REFUSAL_REPORT_EVERY,
        };
        let since = now.saturating_duration_since(since).as_millis();
        Some(Report::Refusing {
            cause: causes.first().copied()?,
            since_ms: u64::try_from(since).unwrap_or(u64::MAX),
        })
    }

    /// When a report is due that no event brings.
    pub(super) fn report_due(&self, refused: &Refused) -> Option<Instant> {
        match (&self.state, refused) {
            (State::Failing { .. }, Refused::Told { again_at, .. }) => Some(*again_at),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Health, Refused, Report};
    use std::time::Instant;

    fn told(health: &mut Health, refused: &mut Refused, now: Instant) -> Vec<Report> {
        std::iter::from_fn(|| health.take_report(Some(refused), now)).collect()
    }

    /// What happens between two looks of the writer is told in its order: a
    /// failure that follows a recovery does not read as over.
    #[test]
    fn reports_keep_the_order_of_what_happened() {
        let (mut health, now) = (Health::default(), Instant::now());
        health.checkpoint_made();
        health.failed("NoSpace");
        health.failed("Io");
        health.failed("NoSpace");
        health.checkpoint_made();
        health.failed("Io");
        let expected = [
            Report::Failed("NoSpace"),
            Report::Failed("Io"),
            Report::Recovered,
            Report::Failed("Io"),
        ];
        assert_eq!(told(&mut health, &mut Refused::None, now), expected);
    }

    /// A refusal at the cap is told behind the failure that makes it, for the
    /// state that it is kept with, and a stall ends all of it.
    #[test]
    fn a_refusal_is_told_while_it_lasts() {
        let (mut health, now) = (Health::default(), Instant::now());
        let mut refused = Refused::None;
        health.refuses(&mut refused);
        health.refuses(&mut refused);
        assert_eq!(told(&mut health, &mut refused, now), [Report::Late]);
        health.failed("NoSpace");
        health.refuses(&mut refused);
        let refusing = |since_ms| Report::Refusing {
            cause: "NoSpace",
            since_ms,
        };
        let first = [Report::Failed("NoSpace"), refusing(0)];
        assert_eq!(told(&mut health, &mut refused, now), first);
        let again = health.report_due(&refused).expect("told again");
        health.refuses(&mut refused);
        assert_eq!(told(&mut health, &mut refused, now), []);
        assert_eq!(told(&mut health, &mut refused, again), [refusing(30_000)]);
        assert_eq!(health.take_report(None, again + (again - now)), None);
        health.stall();
        health.failed("Io");
        health.checkpoint_made();
        assert_eq!(told(&mut health, &mut refused, again), [Report::Stalled]);
        assert_eq!(health.report_due(&refused), None);
    }
}
