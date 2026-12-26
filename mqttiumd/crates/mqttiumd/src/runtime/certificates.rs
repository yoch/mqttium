//! The certificates and keys of the TLS listeners, read again at a reload.
//!
//! A listener always serves one whole pair, a certificate chain and its key:
//! the last good one (record 0035). [`judge`] alone says what becomes of a
//! pair that was read. The thread of a reload reads it (`reading`) and asks
//! `judge`; the coordinator puts what it is given in place, between two
//! connections.

use std::time::Duration;

use serde_json::json;

use super::{Failure, Runtime, event_failure, hex_domain};
use crate::events::day;
use crate::security::{Dates, ListenerId, Pair, Served, TlsRefusal, certificate_time};

/// What `judge` knows of a pair: its contents, and where its certificate's
/// dates put the present.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Known {
    contents: [u8; 32],
    dates: Dates,
}

/// Why a pair was not taken; for a certificate out of its dates, the date.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Refused {
    why: TlsRefusal,
    date: Option<u64>,
}

impl Refused {
    /// The files were not read: no thread could be made to read them, or it
    /// ended before its answer.
    pub(super) const NO_THREAD: Self = Self {
        why: TlsRefusal {
            directive: "certfile",
            cause: "reload_thread_unavailable",
        },
        date: None,
    };
}

/// What becomes of a pair that was read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Verdict {
    /// It is the one in force.
    Same,
    /// It takes the place of the one in force.
    Take,
    /// Neither yet: the files are read again.
    Again,
    /// The one in force stays.
    Keep(Refused),
}

/// What becomes of the pair `read` for a listener that serves `in_force`,
/// after a reading that found the contents `before` (none if it found no whole
/// pair), when it is the `last` reading.
///
/// A pair is taken once two readings have found it: a chain cut after its
/// first certificate, by a writer that has not finished, is a whole pair too.
fn judge(
    in_force: Known,
    before: Option<[u8; 32]>,
    read: Result<Known, TlsRefusal>,
    last: bool,
) -> Verdict {
    let of_cert = |cause, date| Refused {
        why: TlsRefusal {
            directive: "certfile",
            cause,
        },
        date,
    };
    let refused = match read {
        Ok(read) if read.contents == in_force.contents => return Verdict::Same,
        // A clock that is wrong puts both out of their dates.
        Ok(Known {
            dates: Dates::Ended(date),
            ..
        }) if in_force.dates == Dates::Current => of_cert("certificate_expired", Some(date)),
        Ok(Known {
            dates: Dates::Early(date),
            ..
        }) if in_force.dates == Dates::Current => of_cert("certificate_not_valid_yet", Some(date)),
        Ok(read) if before == Some(read.contents) => return Verdict::Take,
        Ok(_) => of_cert("certificate_still_changing", None),
        Err(why) => Refused { why, date: None },
    };
    if last {
        Verdict::Keep(refused)
    } else {
        Verdict::Again
    }
}

/// A pair to read, for the listeners that share it.
pub(super) struct Wanted {
    pub(super) on: Vec<ListenerId>,
    pub(super) served: Served,
    before: Option<[u8; 32]>,
}

impl Wanted {
    /// The pairs that `listeners` serve, each to be read once for those that
    /// name the same files.
    pub(super) fn of(listeners: Vec<(ListenerId, Served)>) -> Vec<Self> {
        let mut pairs: Vec<Self> = Vec::new();
        for (on, served) in listeners {
            let shared = pairs.iter_mut().find(|wanted| {
                let other = &wanted.served;
                (&other.cert, &other.key, other.pair.contents)
                    == (&served.cert, &served.key, served.pair.contents)
            });
            match shared {
                Some(wanted) => wanted.on.push(on),
                None => pairs.push(Self {
                    on: vec![on],
                    served,
                    before: None,
                }),
            }
        }
        pairs
    }

    /// Reads the pair once: what the listeners serve from now on, or why they
    /// keep theirs; none while it is to be read again.
    pub(super) fn read(&mut self, last: bool) -> Option<Result<Pair, Refused>> {
        let now = certificate_time().unwrap_or(rustls::pki_types::UnixTime::since_unix_epoch(
            Duration::ZERO,
        ));
        let known = |pair: &Pair| Known {
            contents: pair.contents,
            dates: pair.dates(now),
        };
        let read = self.served.read(now);
        let found = read.as_ref().map(known).map_err(|why| *why);
        let before = std::mem::replace(&mut self.before, found.ok().map(|found| found.contents));
        match (judge(known(&self.served.pair), before, found, last), read) {
            (Verdict::Same | Verdict::Take, Ok(pair)) => Some(Ok(pair)),
            (Verdict::Keep(refused), _) => Some(Err(refused)),
            _ => None,
        }
    }
}

impl Runtime<'_> {
    /// The listeners `on` serve `pair` from their next connection on, and the
    /// journal says so once they do.
    pub(super) fn certificate_taken(
        &mut self,
        on: &[ListenerId],
        pair: &Pair,
    ) -> Result<(), Failure> {
        let mut changed = false;
        for listener in on {
            let on = &mut self.listeners[listener.index()];
            let (Some(tls), Some(served)) = (&mut on.tls, &mut on.served) else {
                continue;
            };
            if served.pair.contents == pair.contents {
                continue;
            }
            changed = true;
            *tls = pair.within(tls);
            served.pair = pair.clone();
            // The old key leaves the memory with its last handshake.
            if let Some(security) = self.security.as_mut().filter(|_| on.mode.is_pinned()) {
                security.tls = tls.clone();
                security.pair = pair.clone();
            }
        }
        let mut details = self.certificate_of(on);
        details["changed"] = changed.into();
        let now = certificate_time();
        if now.is_some_and(|now| pair.dates(now) != Dates::Current) {
            details["warning"] =
                "out of its dates: the clients that check them refuse this certificate".into();
        }
        details["sha256"] = hex_domain(pair.fingerprint()).into();
        self.events
            .emit("certificate_reloaded", json!({ "details": details }))
            .map_err(event_failure)
    }

    /// The listeners `on` keep the pair they serve.
    pub(super) fn certificate_kept(
        &mut self,
        on: &[ListenerId],
        refused: Refused,
    ) -> Result<(), Failure> {
        let mut details = self.certificate_of(on);
        let served = self.listeners[on[0].index()].served.as_ref();
        if let Some(served) = served.filter(|_| refused.why.directive == "keyfile") {
            details["file"] = served.key.display().to_string().into();
        }
        details["cause"] = refused.why.cause.into();
        if let Some(date) = refused.date {
            details["date"] = day(date).into();
        }
        details["effect"] = "the certificate in force stays".into();
        self.events
            .emit("certificate_reload_failed", json!({ "details": details }))
            .map_err(event_failure)
    }

    /// What a record says of the pair that the listeners `on` serve now.
    fn certificate_of(&self, on: &[ListenerId]) -> serde_json::Value {
        let served = |listener: &ListenerId| self.listeners[listener.index()].served.as_ref();
        let ports: Vec<u16> = on.iter().filter_map(served).map(|s| s.port).collect();
        let first = on.first().and_then(served);
        json!({
            "ports": ports,
            "file": first.map(|served| served.cert.display().to_string()),
            "valid_until": first.and_then(|served| served.pair.valid_until()).map(day),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: Dates = Dates::Current;
    const PAST: Dates = Dates::Ended(7);
    const FUTURE: Dates = Dates::Early(9);

    const fn known(contents: u8, dates: Dates) -> Known {
        Known {
            contents: [contents; 32],
            dates,
        }
    }

    const fn refused(directive: &'static str, cause: &'static str, date: Option<u64>) -> Refused {
        Refused {
            why: TlsRefusal { directive, cause },
            date,
        }
    }

    /// The pair 1 is in force. What a reading finds, after one that found
    /// `before`, gives one answer while readings are left and, where it is to
    /// read again, one refusal at the last.
    #[test]
    fn a_pair_is_taken_whole_and_twice_read_or_not_at_all() {
        let mismatch = TlsRefusal {
            directive: "keyfile",
            cause: "server_certificate_key_mismatch",
        };
        let expired = refused("certfile", "certificate_expired", Some(7));
        let early = refused("certfile", "certificate_not_valid_yet", Some(9));
        let changing = refused("certfile", "certificate_still_changing", None);
        let taken = Verdict::Take;
        for (in_force, before, read, verdict) in [
            // The pair in force, whatever came before and whatever its dates.
            (NOW, None, Ok(known(1, NOW)), Verdict::Same),
            (NOW, Some(1), Ok(known(1, NOW)), Verdict::Same),
            (NOW, Some(2), Ok(known(1, NOW)), Verdict::Same),
            (PAST, None, Ok(known(1, PAST)), Verdict::Same),
            // Another one, found once, twice, or after a third.
            (NOW, None, Ok(known(2, NOW)), Verdict::Keep(changing)),
            (NOW, Some(3), Ok(known(2, NOW)), Verdict::Keep(changing)),
            (NOW, Some(2), Ok(known(2, NOW)), taken),
            // Half a renewal, or a file that cannot be used.
            (
                NOW,
                Some(2),
                Err(mismatch),
                Verdict::Keep(refused(mismatch.directive, mismatch.cause, None)),
            ),
            // Out of its dates: never in the place of one within them.
            (NOW, Some(2), Ok(known(2, PAST)), Verdict::Keep(expired)),
            (NOW, Some(2), Ok(known(2, FUTURE)), Verdict::Keep(early)),
            (PAST, Some(2), Ok(known(2, PAST)), taken),
            (FUTURE, Some(2), Ok(known(2, FUTURE)), taken),
            (PAST, None, Ok(known(2, PAST)), Verdict::Keep(changing)),
            (PAST, Some(2), Ok(known(2, NOW)), taken),
        ] {
            let judged = |last| {
                let before = before.map(|contents| [contents; 32]);
                judge(known(1, in_force), before, read, last)
            };
            let context = format!("{in_force:?} {before:?} {read:?}");
            assert_eq!(judged(true), verdict, "{context}, the last reading");
            let earlier = match verdict {
                Verdict::Keep(_) => Verdict::Again,
                settled => settled,
            };
            assert_eq!(judged(false), earlier, "{context}");
        }
    }
}
