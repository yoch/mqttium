//! The thread of a reload: it reads the certificates and keys of the TLS
//! listeners, again and again while one of them is not whole, and ends once
//! every one has its answer. The coordinator asks and is answered through two
//! channels, and reads none of these files.

use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, TryRecvError, channel};
use std::time::Duration;

use serde_json::json;

use super::certificates::{Refused, Wanted};
use super::{Failure, Runtime, event_failure};
use crate::config::ParsedListener;
use crate::security::{ListenerId, Pair, Served};
use crate::wake::Wake;

/// The time between two readings of a pair that cannot be taken yet.
const BETWEEN: Duration = Duration::from_secs(1);
/// The readings of a pair after a signal, the first one at once: what replaces
/// it has ten seconds to be written whole.
const READINGS: usize = 11;

/// What a signal asks of the thread: the pairs to read, as they are in force.
struct Order {
    number: u64,
    pairs: Vec<(ListenerId, Served)>,
}

/// What the thread answers.
enum Found {
    /// The end of the reading of a pair.
    Pair(Vec<ListenerId>, Result<Pair, Refused>),
    /// The files that a restart alone reads and that no longer hold what the
    /// start read, by their directives.
    Changed(Vec<&'static str>),
    /// Every pair of the order `number` has its answer.
    Done(u64),
}

/// The thread of a reload, as the coordinator holds it: dropped, it ends the
/// thread at its next wait, and nobody waits for that.
pub(super) struct Reading {
    orders: Sender<Order>,
    found: Receiver<Found>,
    /// The number of the last order.
    asked: u64,
}

impl Reading {
    fn start(wake: Wake) -> std::io::Result<Self> {
        let (orders, taken) = channel();
        let (sender, found) = channel();
        std::thread::Builder::new()
            .name("mqttiumd-reload".into())
            .spawn(move || {
                answer(&taken, BETWEEN, |found| {
                    // The coordinator may have left: nobody is told.
                    let _ = sender.send(found);
                    wake.wake();
                });
            })?;
        Ok(Self {
            orders,
            found,
            asked: 0,
        })
    }
}

/// Answers `orders` until their sender is gone. The wait between two readings
/// is a wait for the next order, which begins everything afresh.
fn answer(orders: &Receiver<Order>, between: Duration, say: impl Fn(Found)) {
    let mut next = orders.recv().ok();
    while let Some(mut order) = next {
        while let Ok(newer) = orders.try_recv() {
            order = newer;
        }
        let mut pairs = Wanted::of(order.pairs);
        let changed: Vec<&str> = pairs
            .iter()
            .filter_map(|wanted| wanted.served.authority.as_deref())
            .flat_map(crate::security::Authority::changed)
            .collect();
        if !changed.is_empty() {
            say(Found::Changed(changed));
        }
        let mut readings = 0;
        next = loop {
            readings += 1;
            pairs.retain_mut(|wanted| {
                let answer = wanted.read(readings == READINGS);
                let settled = answer.is_some();
                if let Some(answer) = answer {
                    say(Found::Pair(std::mem::take(&mut wanted.on), answer));
                }
                !settled
            });
            if pairs.is_empty() {
                say(Found::Done(order.number));
                break orders.recv().ok();
            }
            match orders.recv_timeout(between) {
                Ok(newer) => break Some(newer),
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => break None,
            }
        };
    }
}

impl Runtime<'_> {
    /// Has the pair of every TLS listener read again, at the paths of `file`
    /// (the listeners of the configuration just accepted, in the order of
    /// those that run), or at those in force.
    pub(super) fn certificates_ask(
        &mut self,
        file: Option<&[ParsedListener]>,
    ) -> Result<(), Failure> {
        for (on, listener) in self.listeners.iter_mut().zip(file.into_iter().flatten()) {
            if let Some(served) = &mut on.served {
                served.follow(&listener.transport);
            }
        }
        let pairs: Vec<(ListenerId, Served)> = self
            .listeners
            .iter()
            .filter_map(|on| Some((on.id, on.served.clone()?)))
            .collect();
        if pairs.is_empty() {
            return Ok(());
        }
        let reading = match self.reload.reading.take() {
            Some(reading) => Ok(reading),
            None => Reading::start(self.wake.clone()),
        };
        let Ok(mut reading) = reading else {
            return Wanted::of(pairs)
                .iter()
                .try_for_each(|wanted| self.certificate_kept(&wanted.on, Refused::NO_THREAD));
        };
        reading.asked += 1;
        let number = reading.asked;
        // Refused only by a thread that has ended, which it does after this
        // sender alone.
        let _ = reading.orders.send(Order { number, pairs });
        self.reload.reading = Some(reading);
        Ok(())
    }

    /// Takes what the thread of the reload has answered since the last turn.
    pub(super) fn certificates_found(&mut self) -> Result<(), Failure> {
        while let Some(reading) = &self.reload.reading {
            match reading.found.try_recv() {
                Ok(Found::Pair(on, Ok(pair))) => self.certificate_taken(&on, &pair)?,
                Ok(Found::Pair(on, Err(refused))) => self.certificate_kept(&on, refused)?,
                Ok(Found::Changed(directives)) => self
                    .events
                    .emit(
                        "restart_required",
                        json!({"details": {
                            "directives": directives,
                            "why": "the contents of their files changed",
                        }}),
                    )
                    .map_err(event_failure)?,
                Ok(Found::Done(number)) => {
                    if number == reading.asked {
                        self.reload.reading = None;
                    }
                }
                Err(TryRecvError::Empty) => return Ok(()),
                Err(TryRecvError::Disconnected) => self.reload.reading = None,
            }
        }
        Ok(())
    }
}
