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
        refusal: Refusal,
    },
    /// The names of the store are not what it left: nothing more is written.
    Stalled,
}

/// Whether frames are refused at the cap until an image can be made.
#[derive(Clone, Copy)]
enum Refusal {
    None,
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
            self.state = State::Failing {
                causes: Vec::new(),
                refusal: Refusal::None,
            };
        }
        if let State::Failing { causes, .. } = &mut self.state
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

    /// A frame is refused at the cap that a later one can pass with nothing else
    /// done. `late`: the first that the image being written holds back.
    pub(super) fn refused_for_now(&mut self, late: bool) {
        match &mut self.state {
            State::Failing { refusal, .. } => {
                if matches!(refusal, Refusal::None) {
                    *refusal = Refusal::Untold;
                }
            }
            State::Sound if late => self.untold.push_back(Report::Late),
            State::Sound | State::Stalled => {}
        }
    }

    /// A frame is refused at the cap for another cause, which is told as the
    /// failure that it is.
    pub(super) fn refused_by_a_failure(&mut self) {
        if let State::Failing { refusal, .. } = &mut self.state {
            *refusal = Refusal::None;
        }
    }

    pub(super) fn left_beside(&mut self, files: usize) {
        if files > 0 {
            self.untold.push_back(Report::LeftBeside(files));
        }
    }

    pub(super) fn take_report(&mut self, now: Instant) -> Option<Report> {
        if let Some(report) = self.untold.pop_front() {
            return Some(report);
        }
        let State::Failing { causes, refusal } = &mut self.state else {
            return None;
        };
        let since = match *refusal {
            Refusal::Untold => now,
            Refusal::Told { since, again_at } if now >= again_at => since,
            Refusal::None | Refusal::Told { .. } => return None,
        };
        *refusal = Refusal::Told {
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
    pub(super) fn report_due(&self) -> Option<Instant> {
        match self.state {
            State::Failing {
                refusal: Refusal::Told { again_at, .. },
                ..
            } => Some(again_at),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Health, Report};
    use std::time::Instant;

    fn told(health: &mut Health, now: Instant) -> Vec<Report> {
        std::iter::from_fn(|| health.take_report(now)).collect()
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
        assert_eq!(told(&mut health, now), expected);
    }

    /// A refusal at the cap is told behind the failure that makes it, no longer
    /// once frames are refused for another cause, and a stall ends all of it.
    #[test]
    fn a_refusal_is_told_while_it_lasts() {
        let (mut health, now) = (Health::default(), Instant::now());
        let refusing = Report::Refusing {
            cause: "NoSpace",
            since_ms: 0,
        };
        health.refused_for_now(true);
        assert_eq!(told(&mut health, now), [Report::Late]);
        health.failed("NoSpace");
        health.refused_for_now(true);
        assert_eq!(
            told(&mut health, now),
            [Report::Failed("NoSpace"), refusing]
        );
        assert!(health.report_due().is_some());
        health.refused_by_a_failure();
        assert_eq!(health.report_due(), None);
        health.refused_for_now(false);
        assert_eq!(told(&mut health, now), [refusing]);
        health.stall();
        health.failed("Io");
        health.checkpoint_made();
        assert_eq!(told(&mut health, now), [Report::Stalled]);
        assert_eq!(health.report_due(), None);
    }
}
