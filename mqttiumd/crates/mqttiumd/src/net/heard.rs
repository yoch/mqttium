//! When a client was last heard, and whether it may have been since.

use super::*;

/// What `ConnCore::reading` says.
pub(super) const NOT_READING: u8 = 0;

pub(super) const READING: u8 = 1;

pub(super) const HOLDING: u8 = 2;

/// One instant all the transports of the process count from.
pub(super) fn epoch() -> Instant {
    static EPOCH: OnceLock<Instant> = OnceLock::new();
    *EPOCH.get_or_init(Instant::now)
}

#[inline]
pub(super) fn record_heard(core: &ConnCore) {
    store_heard(&core.heard, epoch_mark() - 1);
}

/// This instant: its nanoseconds after `epoch`, and one, since 0 is none.
pub(super) fn epoch_mark() -> u64 {
    u64::try_from(epoch().elapsed().as_nanos()).unwrap_or(u64::MAX - 1) + 1
}

/// The instant of `mark`, if it is one.
pub(super) fn instant_of(mark: u64) -> Option<Instant> {
    epoch().checked_add(Duration::from_nanos(mark.checked_sub(1)?))
}

/// Records in `heard` a packet heard `since` nanoseconds after `epoch`:
/// `since + 1`, or the previous mark + 1 when that is larger, so that the
/// mark changes at every record (`Connection::heard_mark`), two records in
/// one tick of the clock among them. The load and the store are not one
/// atomic step: the transport's input turn is the only writer outside
/// the tests' `Connection::heard_at` (`ConnCore::record_read` is called only
/// from the input turns of `Task` and `tls::Task`, which hold their task by
/// `&mut self`).
///
/// Relaxed is enough: the record is sequenced before the turn's clear of
/// `reading` (`Release`), and the coordinator reads `heard` after a load of
/// `reading` (`reading_or_heard_since`) that sees either that clear, which
/// orders the record before its read of `heard`, or a set, which defers
/// the judgment without reading `heard`. A record of its own publishes no
/// other data: Release here and Acquire in `heard_mark` would order
/// nothing the coordinator reads (the Loom harnesses of `net::loom_tests`
/// pass with this store and the coordinator's loads of `heard` all
/// Relaxed, and fail once the clear or the load of `reading` is).
#[inline]
pub(super) fn store_heard(heard: &crate::sync::AtomicU64, since: u64) {
    let next = (since + 1).max(heard.load(Ordering::Relaxed).saturating_add(1));
    heard.store(next, Ordering::Relaxed);
}

/// What `Connection::may_have_heard_since` answers once its peek found the
/// socket empty: a turn that took bytes before the peek set `reading`
/// before its read and clears it only after its record, so either the
/// load sees it reading, or it sees the clear (`Release`, read here with
/// at least Acquire), and with it the record.
#[inline]
pub(super) fn reading_or_heard_since(
    reading: &crate::sync::AtomicU8,
    heard: &crate::sync::AtomicU64,
    mark: u64,
) -> bool {
    reading.load(Ordering::SeqCst) != NOT_READING || heard.load(Ordering::Acquire) != mark
}

/// Whether a turn may have taken bytes that `heard` does not say yet. For a look at the
/// socket that finds its window open: if a turn has opened it, the load sees that turn,
/// or its end, and with it the record.
#[inline]
pub(super) fn turn_under_way(reading: &crate::sync::AtomicU8) -> bool {
    reading.load(Ordering::SeqCst) == READING
}

/// The peeks of a socket `peeked_or_heard_since` makes while each is
/// interrupted, before it answers that the peer may have been heard.
pub(super) const PEEK_ATTEMPTS: u32 = 4;

/// What `Connection::may_have_heard_since` answers after its `peek` of the
/// socket. A byte found, the peer may have been heard, and `notify` asks
/// the transport to run. A peek interrupted by a signal (`Interrupted`)
/// says nothing of the socket: it is peeked again, and after
/// `PEEK_ATTEMPTS` interrupted peeks the answer is that the peer may have
/// been heard, the transport asked to run, as for a byte found (the
/// deferral's grace bounds the wait). Any other answer of the peek is the
/// socket found empty: "would block", the end of the peer's input (no
/// byte), or the socket's error (reset, not connected), which the kernel
/// reports only when the receive queue holds no byte, and which the
/// transport reports itself. The answer is then `reading_or_heard_since`.
#[inline]
pub(super) fn peeked_or_heard_since(
    mut peek: impl FnMut() -> io::Result<usize>,
    notify: impl FnOnce(),
    reading: &crate::sync::AtomicU8,
    heard: &crate::sync::AtomicU64,
    mark: u64,
) -> bool {
    let mut attempts = 1;
    let held = loop {
        match peek() {
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {
                if attempts == PEEK_ATTEMPTS {
                    break true;
                }
                attempts += 1;
            }
            peeked => break matches!(peeked, Ok(count) if count > 0),
        }
    };
    if held {
        notify();
        return true;
    }
    reading_or_heard_since(reading, heard, mark)
}

/// `ConnCore::mark_active`'s side of `activity`: whether this publication
/// raises the flag, and then queues the connection for the coordinator.
#[inline]
pub(super) fn raise_activity(activity: &crate::sync::AtomicBool) -> bool {
    // The publication rule of `Wake::wake`, enforced here and by the
    // coordinator's fence after it took the flag (`take_activity_flag`):
    // for every publication P of the transport made before this call and
    // every visit of the coordinator that follows its take of the flag,
    // either this fence comes first and the visit reads P, or the
    // coordinator's comes first and the load below reads the flag cleared
    // or raised again after it: the connection is queued for another
    // visit.
    crate::wake::publication_fence();
    !activity.load(Ordering::Relaxed) && !activity.swap(true, Ordering::SeqCst)
}

/// `Connection::take_activity`'s side of `activity`: whether a publication
/// raised it since the last take.
#[inline]
pub(super) fn take_activity_flag(activity: &crate::sync::AtomicBool) -> bool {
    // Acquire-release: the fence that follows a taken flag orders it.
    let taken = activity.load(Ordering::SeqCst) && activity.swap(false, Ordering::AcqRel);
    if taken {
        crate::wake::publication_fence();
    }
    taken
}
