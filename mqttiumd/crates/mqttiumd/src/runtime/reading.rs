//! The thread of a reload: it reads the configuration file and the access
//! files that it names, hands them over, and only then looks at the
//! certificates and keys of the TLS listeners, again and again while one of
//! them is not whole. It ends once every one has its answer. The coordinator
//! asks and is answered through two channels, and its clients never wait for a
//! file.

use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, TryRecvError, channel};
use std::time::Duration;

use serde_json::json;

use super::certificates::{Refused, Wanted};
use super::reload::{Accepted, FileRead, FileToRead};
use super::{Failure, Runtime, event_failure};
use crate::security::{ListenerId, ListenerRuntime, Pair, Served};
use crate::wake::Wake;

/// The time between two readings of a pair that cannot be taken yet.
const BETWEEN: Duration = Duration::from_secs(1);
/// The readings of a pair after a signal, the first one at once: what replaces
/// it has ten seconds to be written whole.
const READINGS: usize = 11;

/// What a signal asks of the thread: the configuration file, if there is one,
/// and the pairs that the listeners serve, as they are in force.
pub(super) struct Order {
    pub(super) number: u64,
    pub(super) file: Option<FileToRead>,
    pub(super) pairs: Vec<(ListenerId, Served)>,
}

/// What the thread answers.
pub(super) enum Found {
    /// The configuration file, as the order of this number asked.
    File(u64, FileRead),
    /// The end of the reading of a pair.
    Pair(Vec<ListenerId>, Result<Pair, Refused>),
    /// The files that a restart alone reads and that no longer hold what the
    /// start read, by their directives.
    Changed(Vec<&'static str>),
    /// The order `number` has all its answers.
    Done(u64),
}

/// The thread of a reload, as the coordinator holds it: dropped, it ends the
/// thread at its next wait, and nobody waits for that.
pub(super) struct Reading {
    pub(super) orders: Sender<Order>,
    pub(super) found: Receiver<Found>,
    /// The number of the last order.
    pub(super) asked: u64,
    /// The last order for the configuration file, until its answer.
    pub(super) file: Option<u64>,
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
            file: None,
        })
    }
}

/// Answers `orders` until their sender is gone: who may enter first, before any
/// pair is looked at. The wait between two readings is a wait for the next
/// order, which begins everything afresh: a signal never waits for a pair.
pub(super) fn answer(orders: &Receiver<Order>, between: Duration, say: impl Fn(Found)) {
    let mut next = orders.recv().ok();
    while let Some(mut order) = next {
        while let Ok(newer) = orders.try_recv() {
            order = newer;
        }
        if let Some(file) = &order.file {
            let read = file.read();
            if let Ok(accepted) = &read {
                accepted.lead(order.pairs.iter_mut().map(|(on, served)| (*on, served)));
            }
            say(Found::File(order.number, read));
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

impl Accepted {
    /// Has the pairs of the listeners `served` read where this file names them.
    fn lead<'a>(&self, served: impl Iterator<Item = (ListenerId, &'a mut Served)>) {
        for (on, served) in served {
            if let Some(listener) = self.parsed.listeners.get(on.index()) {
                served.follow(&listener.transport);
            }
        }
    }
}

impl Runtime<'_> {
    /// Has the configuration file and the pair of every TLS listener read
    /// again.
    pub(super) fn files_ask(&mut self) -> Result<(), Failure> {
        let file = self.file_to_read();
        let pairs = self.pairs_served();
        if file.is_none() && pairs.is_empty() {
            return Ok(());
        }
        let Some(mut reading) = self.reading_thread() else {
            // The clients wait for the file, rather than a removed user stay.
            if let Some(file) = file {
                self.file_found(file.read());
            }
            return self.pairs_not_read();
        };
        reading.asked += 1;
        let number = reading.asked;
        reading.file = file.as_ref().map(|_| number).or(reading.file);
        // Refused only by a thread that has ended (`files_found`).
        let _ = reading.orders.send(Order {
            number,
            file,
            pairs,
        });
        self.reload.reading = Some(reading);
        Ok(())
    }

    /// The pair of each TLS listener.
    fn pairs_served(&self) -> Vec<(ListenerId, Served)> {
        let served = |on: &ListenerRuntime| Some((on.id, on.served.clone()?));
        self.listeners.iter().filter_map(served).collect()
    }

    /// No thread reads the pairs: those in force stay, and the journal says so.
    fn pairs_not_read(&mut self) -> Result<(), Failure> {
        Wanted::of(self.pairs_served())
            .iter()
            .try_for_each(|wanted| self.certificate_kept(&wanted.on, Refused::NO_THREAD))
    }

    /// The thread that reads already, or another.
    fn reading_thread(&mut self) -> Option<Reading> {
        #[cfg(test)]
        if self.reload.no_thread {
            return None;
        }
        let reading = self.reload.reading.take();
        reading.or_else(|| Reading::start(self.wake.clone()).ok())
    }

    /// Takes what the thread has answered since the last turn.
    pub(super) fn files_found(&mut self) -> Result<(), Failure> {
        while let Some(reading) = &mut self.reload.reading {
            match reading.found.try_recv() {
                Ok(Found::File(number, read)) => {
                    reading.file = reading.file.filter(|&last| last != number);
                    self.file_found(read);
                }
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
                // It ends after the coordinator's sender, unless it failed.
                Err(TryRecvError::Disconnected) => {
                    let file = reading.file;
                    self.reload.reading = None;
                    if file.is_some() {
                        let error = "the thread that reads the files ended before its answer";
                        self.file_found(Err(vec![error.to_owned()]));
                    }
                    self.pairs_not_read()?;
                }
            }
        }
        Ok(())
    }

    /// The configuration file was read again: what it says waits for its event,
    /// in the place of what was read before it.
    fn file_found(&mut self, read: FileRead) {
        if let Ok(accepted) = &read {
            accepted.lead(
                self.listeners
                    .iter_mut()
                    .filter_map(|on| Some((on.id, on.served.as_mut()?))),
            );
        }
        self.reload.pending = Some(read);
    }
}
