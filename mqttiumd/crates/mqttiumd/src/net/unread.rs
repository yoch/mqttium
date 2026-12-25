//! Whether a client whose input the broker leaves unread is silent.
//!
//! Its packets wait in its socket, and what it sent last is not known there. The
//! system knows more: when bytes last came, and whether more could have come. A
//! client that is blocked, since its window is shut, looks as one that is gone;
//! only an answer of its own system tells them apart. So it is asked then, as TCP
//! does for a connection where nothing moves (`SO_KEEPALIVE`).

use super::Connection;
use socket2::{SockRef, TcpKeepalive};
use std::time::Duration;

/// Between two looks at a client of which nothing can be said.
const LATER: Duration = Duration::from_secs(1);
/// The questions without an answer after which there is nobody.
const UNANSWERED: u32 = 3;
/// `TCP_KEEPCNT`, the most that Linux takes: it is the broker that judges, and
/// never the system that ends the connection.
const NEVER: u32 = 127;

/// Between two questions to the system of a client that may be silent for `span`,
/// which is one and a half times its Keep Alive.
///
/// The client is silent because the broker does not read it: a link that is cut
/// for less than half its Keep Alive must not end it, as it would not if it were
/// read. The first question goes at once, the last one half a Keep Alive later,
/// 5 seconds at least.
fn question(span: Duration) -> Duration {
    let each = (span / 3).max(Duration::from_secs(5)) / QUESTIONS;
    // Linux counts them in whole seconds.
    Duration::from_secs(each.as_secs() + u64::from(each.subsec_nanos() > 0))
}
/// After the first one.
const QUESTIONS: u32 = 5;

/// How long the system of that client has to answer: the last question has the
/// time of one.
fn answers_in(span: Duration) -> Duration {
    question(span) * (QUESTIONS + 1)
}

/// What the system says of a socket.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Look {
    /// How long ago its last bytes came.
    pub(super) bytes: Duration,
    /// How long ago its peer last showed that it is there: bytes, or any answer.
    pub(super) answer: Duration,
    /// The memory that what waits takes, and the most that it may take.
    pub(super) taken: u32,
    pub(super) most: u32,
    /// The segments that the system has refused, for want of memory or of a
    /// window.
    pub(super) refused: u32,
    /// How many times what waits for an answer of the peer was sent.
    pub(super) unanswered: u32,
}

/// What that says of its client.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Judged {
    /// Its last bytes came less than its time ago.
    Speaks,
    /// It could have sent more, or its system is gone.
    Silent,
    /// The broker may be what keeps it from sending, and its system is there.
    Blocked,
    /// The same, but nobody knows whether its system is there.
    Ask,
}

impl Look {
    /// For a client that may be silent for `span`, and whose system may have been
    /// `asked`, for the time that it has.
    fn judged(self, span: Duration, asked: bool) -> Judged {
        if self.bytes < span {
            Judged::Speaks
        } else if self.refused == 0 && self.taken < self.most / 2 {
            // Linux shuts a window for want of memory only once less than half
            // of it is free (`__tcp_select_window`).
            Judged::Silent
        } else if self.answer < answers_in(span) {
            Judged::Blocked
        } else if asked && self.unanswered >= UNANSWERED {
            Judged::Silent
        } else {
            Judged::Ask
        }
    }
}

/// When a client that is not silent, as far as is known, is judged again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JudgedAgain {
    After(Duration),
    /// Once its system, which is asked, has had this time to answer.
    Asked(Duration),
}

impl Connection {
    /// For a client whose input is left unread, with bytes that wait, and which
    /// may be silent for `span`: when it is judged again, or `None` if it has been
    /// silent that long. Its system may have been `asked`, and is no more.
    ///
    /// One that has ended its input is not judged: a DISCONNECT may wait there.
    pub fn judge_unread(&self, span: Duration, asked: bool) -> Option<JudgedAgain> {
        let core = &self.core;
        let ended = core.input_closed.load(super::Ordering::Relaxed);
        let look = if ended { None } else { core.look() };
        if asked {
            self.ask_no_more();
        }
        let Some(look) = look else {
            return Some(JudgedAgain::After(LATER));
        };
        match look.judged(span, asked) {
            // To the end of the millisecond that the system counts in.
            Judged::Speaks => Some(JudgedAgain::After(
                span - look.bytes + Duration::from_millis(1),
            )),
            Judged::Silent => None,
            Judged::Blocked => Some(JudgedAgain::After(span)),
            Judged::Ask => {
                let questions = TcpKeepalive::new()
                    .with_time(question(span))
                    .with_interval(question(span))
                    .with_retries(NEVER);
                let _ = SockRef::from(&core.stream).set_tcp_keepalive(&questions);
                Some(JudgedAgain::Asked(answers_in(span)))
            }
        }
    }

    /// Ends the questions of `judge_unread`.
    pub fn ask_no_more(&self) {
        let _ = SockRef::from(&self.core.stream).set_keepalive(false);
    }

    /// From now on, the system says that nothing came for an hour, that no more
    /// can come, and that what the peer was asked `unanswered` times has no
    /// answer: none ever came if there is one of these.
    #[cfg(test)]
    pub fn script_blocked(&self, unanswered: u32) {
        let hour = Duration::from_secs(3_600);
        let look = Look {
            bytes: hour,
            answer: if unanswered == 0 { LATER } else { hour },
            taken: 1,
            most: 1,
            refused: 0,
            unanswered,
        };
        *self.core.scripted_look.lock().unwrap() = Some(look);
    }

    #[cfg(test)]
    pub fn is_asking(&self) -> bool {
        SockRef::from(&self.core.stream).keepalive().unwrap()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What Linux said of clients that a broker did not read, 41 s after their
    /// last byte, or while they sent one each second. Their Keep Alive is 20 s,
    /// and they have 12 s to answer.
    #[test]
    fn a_client_is_silent_if_it_could_have_sent_more_or_if_its_system_is_gone() {
        const OPEN: u32 = 3_960;
        const SHUT: u32 = 127_256;
        let span = Duration::from_secs(30);
        let (speaks, silent) = (Judged::Speaks, Judged::Silent);
        let (blocked, ask) = (Judged::Blocked, Judged::Ask);
        for (what, bytes, answer, taken, refused, unanswered, first, asked) in [
            ("sends", 800, 800, OPEN, 0, 0, speaks, speaks),
            ("hangs", 40_800, 500, OPEN, 0, 0, silent, silent),
            ("gone", 40_800, 38_900, OPEN, 0, 19, silent, silent),
            ("blocked", 40_800, 400, SHUT, 3, 0, blocked, blocked),
            // The same, a while after the last question.
            ("still", 40_800, 13_000, SHUT, 3, 0, ask, ask),
            // Its link was cut for a while, and the last question has an answer.
            ("cut", 40_800, 1_900, SHUT, 3, 0, blocked, blocked),
            ("gone, shut", 40_800, 38_900, SHUT, 3, 19, ask, silent),
            // An answer of the broker was on its way.
            ("gone, owed", 40_800, 38_900, SHUT, 3, 7, ask, silent),
            // The system had no memory left for what it sent.
            ("refused", 40_800, 400, OPEN, 1, 0, blocked, blocked),
            ("asked twice", 40_800, 38_900, OPEN, 1, 2, ask, ask),
        ] {
            let look = Look {
                bytes: Duration::from_millis(bytes),
                answer: Duration::from_millis(answer),
                taken,
                most: 131_072,
                refused,
                unanswered,
            };
            assert_eq!(look.judged(span, false), first, "{what}");
            assert_eq!(look.judged(span, true), asked, "{what}, asked");
            let in_time = Duration::from_secs(90);
            assert_eq!(look.judged(in_time, true), speaks, "{what}, in time");
        }
    }
    /// A cut of less than half a Keep Alive covers all the questions but one, and
    /// that one has time for its answer.
    #[test]
    fn a_cut_of_less_than_half_a_keep_alive_leaves_a_question_that_is_answered() {
        for keep_alive in [1, 10, 15, 60, 65_535] {
            let keep_alive = Duration::from_secs(keep_alive);
            let span = keep_alive * 3 / 2;
            let last = question(span) * QUESTIONS;
            assert!(last >= keep_alive / 2 && last >= Duration::from_secs(5));
            assert_eq!(answers_in(span) - last, question(span));
            assert_eq!(question(span).subsec_nanos(), 0);
        }
    }
}
