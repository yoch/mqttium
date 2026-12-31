//! The thread that accepts the connections of a listener, and its lane to the coordinator.
use super::*;

/// How long an acceptor waits before it accepts again after a failure that
/// passes. Without descriptors `accept` fails at once, whether a client
/// waits or not: the pause keeps the thread from spinning, and bounds how
/// late it finds a descriptor returned, or the stop.
pub(super) const ACCEPT_PAUSE: Duration = Duration::from_millis(100);

/// The shortest time between two `accept_stalled` records of one listening
/// socket.
pub(super) const ACCEPT_STALLED_INTERVAL: Duration = Duration::from_secs(30);

/// What an acceptor's thread sends in place of a connection.
#[derive(Clone, Copy, Debug)]
pub(in crate::runtime) enum AcceptFailure {
    /// `accept` failed for good: the run ends (`accept_failed`).
    Ended,
    /// `accept` fails for now and is tried again: reported, at most once
    /// per `ACCEPT_STALLED_INTERVAL`.
    Stalled(AcceptStall),
}

/// An `accept_stalled` record.
#[derive(Clone, Copy, Debug)]
pub(in crate::runtime) struct AcceptStall {
    pub(super) address: SocketAddr,
    pub(super) cause: nix::errno::Errno,
    /// The accepts that failed since the previous record, this one
    /// included.
    pub(super) failures: u64,
}

impl AcceptStall {
    pub(super) fn journal(self, events: &Events) -> Result<(), Failure> {
        events
            .emit(
                "accept_stalled",
                json!({"details": {
                    "listener": self.address.to_string(),
                    "cause": format!("{:?}", self.cause),
                    "failures": self.failures,
                    "recovery": "automatic",
                }}),
            )
            .map_err(event_failure)
    }
}

/// The error of the connection an `accept` took, not of the listening
/// socket: the network errors accept(2) says to try again after, a reset or
/// a time-out. The next one is not concerned.
pub(super) fn error_of_one_connection(error: &std::io::Error) -> bool {
    use nix::errno::Errno;
    error.raw_os_error().map(Errno::from_raw).is_some_and(|e| {
        matches!(
            e,
            Errno::ENETDOWN
                | Errno::EPROTO
                | Errno::ENOPROTOOPT
                | Errno::EHOSTDOWN
                | Errno::ENONET
                | Errno::EHOSTUNREACH
                | Errno::EOPNOTSUPP
                | Errno::ENETUNREACH
                | Errno::ECONNRESET
                | Errno::ETIMEDOUT
        )
    })
}

/// The error of an `accept` that fails for now, not for good: the process
/// or the system is out of descriptors or memory, until some are returned,
/// or a rule of the system forbids it, which may be so for every one.
pub(super) fn passing_accept_error(error: &std::io::Error) -> Option<nix::errno::Errno> {
    use nix::errno::Errno;
    let errno = Errno::from_raw(error.raw_os_error()?);
    matches!(
        errno,
        Errno::EMFILE | Errno::ENFILE | Errno::ENOBUFS | Errno::ENOMEM | Errno::EPERM
    )
    .then_some(errno)
}

/// The failures of one acceptor since its last `accept_stalled` record.
#[derive(Default)]
pub(super) struct AcceptStalls {
    pub(super) reported: Option<Instant>,
    pub(super) failures: u64,
}

impl AcceptStalls {
    /// One more failure at `now`: the count to report, when a record is
    /// due.
    pub(super) fn failed(&mut self, now: Instant) -> Option<u64> {
        self.failures = self.failures.saturating_add(1);
        if self
            .reported
            .is_some_and(|at| now.saturating_duration_since(at) < ACCEPT_STALLED_INTERVAL)
        {
            return None;
        }
        self.reported = Some(now);
        Some(std::mem::take(&mut self.failures))
    }
}

/// What an acceptor's thread sends on its lane.
pub(in crate::runtime) type Accepted = Result<std::net::TcpStream, AcceptFailure>;

/// Accepts on its own thread so that the reactor never polls the listener.
/// The lane is bounded: a reactor that does not take connections leaves
/// them in the kernel backlog.
/// One acceptor per listening socket, each with its own lane.
pub(in crate::runtime) struct Acceptor {
    pub(super) accepted: std::sync::mpsc::Receiver<Accepted>,
    /// What the lane may hold for the coordinator to read: each item sent,
    /// counted before it is sent and uncounted when it is taken, and the
    /// end of the acceptor's thread, counted when its loop ends, once its
    /// lane is closed, and signalled (`LaneEnd`). At zero the lane is open and empty, and a pass
    /// does not read it (`accept_lane`). `None`: not counted, always read.
    pub(super) queued: Option<LaneCount>,
    pub(in crate::runtime) handle: thread::JoinHandle<()>,
    /// The listener the socket belongs to.
    pub(in crate::runtime) listener: security::ListenerId,
    /// The socket's own address.
    pub(in crate::runtime) address: SocketAddr,
}

impl Acceptor {
    pub(in crate::runtime) fn spawn(
        id: security::ListenerId,
        listener: TcpListener,
        cancel: Arc<AtomicBool>,
        wake: crate::wake::Wake,
    ) -> Result<Self, Failure> {
        listener
            .set_nonblocking(false)
            .map_err(|_| Failure::plain("listen_blocking"))?;
        let address = listener
            .local_addr()
            .map_err(|_| Failure::plain("listen_address"))?;
        #[cfg(test)]
        ACCEPTORS_LEFT.with(|left| match left.get().checked_sub(1) {
            Some(fewer) => {
                left.set(fewer);
                Ok(())
            }
            None => Err(Failure::plain("acceptor_spawn")),
        })?;
        let (sender, accepted) = std::sync::mpsc::sync_channel(4);
        let queued = LaneCount::new(crate::sync::AtomicUsize::new(0));
        let counted = LaneCount::clone(&queued);
        let handle = thread::Builder::new()
            .name("mqttiumd-acceptor".into())
            .spawn(move || {
                // Dropped when the loop ends, however it ends, and after the
                // sender (declared after it): the coordinator it wakes reads
                // the lane and finds it closed.
                let _end = LaneEnd(LaneCount::clone(&counted), wake.clone());
                let sender = sender;
                let mut stalls = AcceptStalls::default();
                while !cancel.load(Ordering::Relaxed) {
                    let item = match listener.accept() {
                        #[cfg(test)]
                        Ok(_) if ACCEPTOR_UNWINDS.lock().unwrap().contains(&address) => {
                            panic!("the acceptor of {address} unwinds (test)")
                        }
                        Ok((stream, _)) => Ok(stream),
                        Err(error)
                            if matches!(
                                error.kind(),
                                std::io::ErrorKind::Interrupted
                                    | std::io::ErrorKind::ConnectionAborted
                                    | std::io::ErrorKind::WouldBlock
                            ) || error_of_one_connection(&error) =>
                        {
                            continue;
                        }
                        Err(error) => match passing_accept_error(&error) {
                            Some(cause) => {
                                if let Some(failures) = stalls.failed(Instant::now()) {
                                    let stall = AcceptStall {
                                        address,
                                        cause,
                                        failures,
                                    };
                                    let item = Err(AcceptFailure::Stalled(stall));
                                    if !send_counted(&counted, &wake, || sender.send(item).is_ok())
                                    {
                                        break;
                                    }
                                }
                                if !cancel.load(Ordering::Relaxed) {
                                    thread::sleep(ACCEPT_PAUSE);
                                }
                                continue;
                            }
                            None => Err(AcceptFailure::Ended),
                        },
                    };
                    if cancel.load(Ordering::Relaxed) {
                        break;
                    }
                    let failed = item.is_err();
                    if !send_counted(&counted, &wake, || sender.send(item).is_ok()) {
                        break;
                    }
                    if failed {
                        break;
                    }
                }
            })
            .map_err(|_| Failure::plain("acceptor_spawn"))?;
        Ok(Self {
            accepted,
            queued: Some(queued),
            handle,
            listener: id,
            address,
        })
    }

    /// An acceptor whose lane the test fills itself, without a listener.
    #[cfg(test)]
    pub(in crate::runtime) fn from_lane(accepted: std::sync::mpsc::Receiver<Accepted>) -> Self {
        Self {
            accepted,
            queued: None,
            handle: thread::spawn(|| {}),
            listener: security::ListenerId(0),
            address: SocketAddr::from((std::net::Ipv4Addr::LOCALHOST, 0)),
        }
    }

    /// The lane's count (`queued`).
    #[cfg(test)]
    pub(in crate::runtime) fn queued_for_test(&self) -> Option<usize> {
        self.queued
            .as_ref()
            .map(|queued| queued.load(Ordering::Relaxed))
    }

    /// The cancel flag is already set. One local connection ends the
    /// blocking accept; the listener closes with the thread, returned.
    pub(super) fn stop(self) -> thread::JoinHandle<()> {
        drop(self.accepted);
        // A socket on every interface is reached on the loopback.
        let mut address = self.address;
        if address.ip().is_unspecified() {
            address.set_ip(match address {
                SocketAddr::V4(_) => std::net::Ipv4Addr::LOCALHOST.into(),
                SocketAddr::V6(_) => std::net::Ipv6Addr::LOCALHOST.into(),
            });
        }
        let _ = std::net::TcpStream::connect_timeout(&address, Duration::from_millis(200));
        self.handle
    }
}

/// What a test does on the serving loop of a run once that loop has read
/// the cancel flag clear and before it reads the acceptor's lane.
#[cfg(test)]
pub(in crate::runtime) type ServeSeam = Box<dyn FnMut(&Acceptor)>;

/// The addresses whose acceptor thread unwinds at its next accepted
/// connection, without a word on its lane (tests).
#[cfg(test)]
pub(in crate::runtime) static ACCEPTOR_UNWINDS: std::sync::Mutex<Vec<SocketAddr>> =
    std::sync::Mutex::new(Vec::new());

/// What an accept loop finds at the head of its lane.
pub(in crate::runtime) enum AcceptLane<T> {
    /// A transport the acceptor accepted.
    Accepted(T),
    /// The acceptor cannot accept for now.
    Stalled(AcceptStall),
    /// None waits.
    Empty,
    /// The stop closed the lane.
    Stopped,
}

/// Takes up to 32 accepted transports of each lane. `Some(true)`: each was
/// found empty, or what it holds waits for close credit or for room
/// (`Runtime::accept_waits`) and the loop may wait: the pass that returns it
/// asks for the next one (`AcceptHold`); `None`: the stop closed one. A
/// transport that waits has no CONNECT deadline yet: it starts when the
/// runtime takes it (`Runtime::accept`).
/// While the lane's four places are full the acceptor blocks, and further
/// connections wait in the listener's backlog.
pub(in crate::runtime) fn accept_some(
    runtime: &mut Runtime<'_>,
    acceptors: &[Acceptor],
    cancel: &AtomicBool,
) -> Result<Option<bool>, Failure> {
    runtime.accept_newcomers()?;
    let mut drained = true;
    let first = runtime.first_lane;
    let (last, next) = acceptors.split_at(first.min(acceptors.len()));
    for (lane, acceptor) in (first..).zip(next).chain((0..).zip(last)) {
        let before = runtime.generation;
        match accept_lane(runtime, acceptor, cancel)? {
            Some(lane_drained) => drained &= lane_drained,
            None => return Ok(None),
        }
        if runtime.generation != before {
            runtime.first_lane = lane + 1;
        }
    }
    Ok(Some(drained))
}

/// The end of an acceptor's thread, counted in its lane's `queued` once
/// its lane is closed, then signalled to the coordinator, which may be
/// waiting with nothing else to do: it reads the lane, finds it closed, and
/// fails the run (`accept_failed`) unless the run is stopping.
pub(super) struct LaneEnd(LaneCount, crate::wake::Wake);

impl Drop for LaneEnd {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::Relaxed);
        publish_counted(&self.1);
    }
}

/// An acceptor lane's count (`Acceptor::queued`), shared by the acceptor's
/// thread and the coordinator.
pub(super) type LaneCount = crate::sync::Arc<crate::sync::AtomicUsize>;

/// Sends one item on an acceptor's lane (`send`: whether the lane took it)
/// and wakes the coordinator for it. Counted before it is sent: the
/// coordinator that takes it finds it counted, and the wake makes its next
/// pass read the count.
pub(super) fn send_counted(
    counted: &crate::sync::AtomicUsize,
    wake: &crate::wake::Wake,
    send: impl FnOnce() -> bool,
) -> bool {
    counted.fetch_add(1, Ordering::Relaxed);
    if !send() {
        return false;
    }
    publish_counted(wake);
    true
}

/// Wakes the coordinator for what the acceptor has just counted and
/// published on its lane (an item, or the lane's end).
pub(super) fn publish_counted(wake: &crate::wake::Wake) {
    wake.wake();
}

/// Whether the lane is open and holds nothing, by its count: a pass then
/// does not read it.
pub(super) fn lane_is_quiet(queued: &crate::sync::AtomicUsize) -> bool {
    queued.load(Ordering::Relaxed) == 0
}

/// One item taken from the lane: the count it held before.
pub(super) fn uncount(queued: &crate::sync::AtomicUsize) -> usize {
    queued.fetch_sub(1, Ordering::Relaxed)
}

/// `accept_some` on the lane of one acceptor. A lane its count says is
/// open and empty is not read: the answer is the one `accept_from` gives
/// when it finds the lane empty.
pub(super) fn accept_lane(
    runtime: &mut Runtime<'_>,
    acceptor: &Acceptor,
    cancel: &AtomicBool,
) -> Result<Option<bool>, Failure> {
    if acceptor
        .queued
        .as_ref()
        .is_some_and(|queued| lane_is_quiet(queued))
    {
        return Ok(Some(true));
    }
    let taken = || {
        if let Some(queued) = &acceptor.queued {
            uncount(queued);
        }
    };
    accept_from(
        runtime,
        acceptor.listener,
        || match acceptor.accepted.try_recv() {
            Ok(Ok(stream)) => {
                taken();
                Ok(AcceptLane::Accepted(stream))
            }
            Ok(Err(AcceptFailure::Stalled(stall))) => {
                taken();
                Ok(AcceptLane::Stalled(stall))
            }
            Ok(Err(AcceptFailure::Ended)) => {
                taken();
                Err(Failure::plain("accept_failed"))
            }
            Err(TryRecvError::Empty) => Ok(AcceptLane::Empty),
            // The acceptor closes its lane when it reads the stop, possibly
            // after this loop read it clear: a closed lane under a stop is
            // the stop itself.
            Err(TryRecvError::Disconnected) if cancel.load(Ordering::Relaxed) => {
                Ok(AcceptLane::Stopped)
            }
            Err(TryRecvError::Disconnected) => Err(Failure::plain("accept_failed")),
        },
        |runtime, stream| runtime.accept(acceptor.listener, stream).map(drop),
    )
}

/// `accept_some` over any lane, that of `listener`: `next` reads its head,
/// `take` hands an accepted transport to the runtime (`Runtime::accept`).
/// The deterministic replay takes its own lane through it.
pub(in crate::runtime) fn accept_from<'r, T>(
    runtime: &mut Runtime<'r>,
    listener: security::ListenerId,
    mut next: impl FnMut() -> Result<AcceptLane<T>, Failure>,
    mut take: impl FnMut(&mut Runtime<'r>, T) -> Result<(), Failure>,
) -> Result<Option<bool>, Failure> {
    for _ in 0..32 {
        runtime.accept_newcomers()?;
        if runtime.accept_waits(listener) {
            return Ok(Some(true));
        }
        match next()? {
            AcceptLane::Accepted(stream) => {
                runtime.progress = runtime.progress.wrapping_add(1);
                take(runtime, stream)?;
            }
            AcceptLane::Stalled(stall) => stall.journal(&runtime.events)?,
            AcceptLane::Empty => return Ok(Some(true)),
            AcceptLane::Stopped => return Ok(None),
        }
    }
    Ok(Some(false))
}

/// Whether the accepts of a pass left the lanes waiting for close credit,
/// read after them (`accept_some`). The pass that returns it, or makes room
/// for a newcomer (`returned`), is followed by another at once, which takes
/// the transport.
#[derive(Clone, Copy)]
pub(in crate::runtime) struct AcceptHold(bool);

impl AcceptHold {
    /// Read after the accepts of a pass, `accepts_drained` their result.
    pub(in crate::runtime) fn after_accepts(runtime: &Runtime<'_>, accepts_drained: bool) -> Self {
        Self(accepts_drained && runtime.accept_waits_for_close_credit())
    }

    /// Read after the pass: whether it returned what a transport held by
    /// its accepts waits for. The next pass then follows without a wait.
    pub(in crate::runtime) fn returned(self, runtime: &Runtime<'_>) -> bool {
        (self.0 && !runtime.accept_waits_for_close_credit()) || runtime.newcomer_is_ready()
    }
}

#[cfg(test)]
mod accept_stall_tests {
    use super::{
        ACCEPT_STALLED_INTERVAL, AcceptStalls, error_of_one_connection, passing_accept_error,
    };
    use nix::errno::Errno;
    use std::time::{Duration, Instant};

    /// The first failure is reported at once, then one in each interval,
    /// with every failure since the previous report counted once.
    #[test]
    fn a_stalled_accept_is_reported_once_per_interval() {
        let start = Instant::now();
        let mut stalls = AcceptStalls::default();
        assert_eq!(stalls.failed(start), Some(1));
        let mut reported = Vec::new();
        for step in 1..=900_u32 {
            let at = start + Duration::from_millis(100) * step;
            if let Some(failures) = stalls.failed(at) {
                reported.push((at - start, failures));
            }
        }
        assert_eq!(
            reported,
            [1_u32, 2, 3].map(|n| (ACCEPT_STALLED_INTERVAL * n, 300))
        );
    }

    /// Out of descriptors or memory, or forbidden, the accept is tried again
    /// after a pause; after the error of one connection, at once. An error of
    /// the listening socket ends the acceptor.
    #[test]
    fn an_accept_error_passes_or_ends_the_acceptor() {
        let passes = |errno: Errno| passing_accept_error(&errno.into()) == Some(errno);
        for errno in [
            Errno::EMFILE,
            Errno::ENFILE,
            Errno::ENOBUFS,
            Errno::ENOMEM,
            Errno::EPERM,
        ] {
            assert!(passes(errno), "{errno}");
            assert!(!error_of_one_connection(&errno.into()), "{errno}");
        }
        for errno in [
            Errno::ENETDOWN,
            Errno::EPROTO,
            Errno::ENOPROTOOPT,
            Errno::EHOSTDOWN,
            Errno::ENONET,
            Errno::EHOSTUNREACH,
            Errno::EOPNOTSUPP,
            Errno::ENETUNREACH,
            Errno::ECONNRESET,
            Errno::ETIMEDOUT,
        ] {
            assert!(!passes(errno), "{errno}");
            assert!(error_of_one_connection(&errno.into()), "{errno}");
        }
        for errno in [Errno::EBADF, Errno::EFAULT, Errno::EINVAL, Errno::ENOTSOCK] {
            assert!(!passes(errno), "{errno}");
            assert!(!error_of_one_connection(&errno.into()), "{errno}");
        }
        assert!(passing_accept_error(&std::io::Error::other("not the system's")).is_none());
    }
}

/// Loom harnesses of the counted acceptor lanes (ADR 0072): the count
/// (`Acceptor::queued`), the lane's end (`LaneEnd`) and the wake, against a
/// coordinator that reads the lane only when its count is not zero
/// (`accept_lane`) and otherwise waits on the wake with no time bound. The
/// lane is `wake::bounded`, Loom-instrumented, in place of the `mpsc` lane
/// Loom cannot see. Bounds: two threads (acceptor, coordinator), a lane of
/// two places, two items at most, then the acceptor's end, a signal of
/// another source pending when the acceptor starts; or two acceptors of
/// one item each; three preemptions (`BOUND`).
#[cfg(all(loom, test))]
mod loom_tests {
    use super::{LaneCount, LaneEnd, lane_is_quiet, publish_counted, send_counted, uncount};
    use crate::auth::pool::loom_tests::{model_preempting, unfenced};
    use crate::sync::{AtomicUsize, Ordering};
    use crate::wake::loom_tests::lost_signal;
    use crate::wake::{LaneReceiver, LaneSender, Wake, bounded};
    use std::sync::mpsc::TryRecvError;

    /// The preemptions of an execution: every interleaving with at most
    /// three is explored.
    const BOUND: usize = 3;

    /// How the acceptor counts, publishes and wakes; `Code` is the code.
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Variant {
        Code,
        /// Relaxed on the count and a plain wake (run with `Wake`'s fences
        /// left out, `unfenced`).
        RelaxedNoFence,
        /// Release on the count, Acquire on its reading, and a plain wake
        /// (run with `Wake`'s fences left out, `unfenced`).
        ReleaseAcquireNoFence,
        /// The item counted after it is sent.
        CountedAfterSend,
        /// The end signalled without being counted.
        EndNotCounted,
        /// The end dropped before the sender.
        EndBeforeSender,
    }

    fn quiet(mode: Variant, queued: &AtomicUsize) -> bool {
        match mode {
            Variant::RelaxedNoFence => queued.load(Ordering::Relaxed) == 0,
            Variant::ReleaseAcquireNoFence => queued.load(Ordering::Acquire) == 0,
            _ => lane_is_quiet(queued),
        }
    }

    fn send(mode: Variant, queued: &AtomicUsize, wake: &Wake, lane: &LaneSender<u32>, item: u32) {
        match mode {
            Variant::RelaxedNoFence | Variant::ReleaseAcquireNoFence => {
                let order = if mode == Variant::RelaxedNoFence {
                    Ordering::Relaxed
                } else {
                    Ordering::Release
                };
                queued.fetch_add(1, order);
                lane.send(item).unwrap();
                wake.wake();
            }
            Variant::CountedAfterSend => {
                lane.send(item).unwrap();
                queued.fetch_add(1, Ordering::Relaxed);
                publish_counted(wake);
            }
            _ => assert!(send_counted(queued, wake, || lane.send(item).is_ok())),
        }
    }

    /// The end of the acceptor's thread under `mode`.
    struct End(Variant, LaneCount, Wake);

    impl Drop for End {
        fn drop(&mut self) {
            match self.0 {
                Variant::RelaxedNoFence => {
                    self.1.fetch_add(1, Ordering::Relaxed);
                    self.2.wake();
                }
                Variant::ReleaseAcquireNoFence => {
                    self.1.fetch_add(1, Ordering::Release);
                    self.2.wake();
                }
                Variant::EndNotCounted => publish_counted(&self.2),
                _ => drop(LaneEnd(LaneCount::clone(&self.1), self.2.clone())),
            }
        }
    }

    /// The coordinator's passes (`accept_lane`) until it has taken `items`
    /// and, when `end`, seen the lane closed; it waits on `wake` after a
    /// pass that found nothing.
    fn coordinate(
        mode: Variant,
        queued: &AtomicUsize,
        lane: &LaneReceiver<u32>,
        wake: &Wake,
        items: usize,
        end: bool,
    ) -> Vec<u32> {
        let mut taken = Vec::new();
        let mut closed = false;
        loop {
            if !quiet(mode, queued) {
                loop {
                    match lane.try_recv() {
                        Ok(item) => {
                            assert!(uncount(queued) > 0, "an item taken before it was counted");
                            taken.push(item);
                        }
                        Err(TryRecvError::Empty) => break,
                        Err(TryRecvError::Disconnected) => {
                            closed = true;
                            break;
                        }
                    }
                }
            }
            if taken.len() == items && closed == end {
                return taken;
            }
            wake.wait_for(None);
        }
    }

    /// An acceptor sends `items` items and keeps its lane open.
    fn items(mode: Variant, items: u32, prior_signal: bool) {
        model_preempting(BOUND, move || {
            let wake = Wake::new();
            if prior_signal {
                wake.wake();
            }
            let queued = LaneCount::new(AtomicUsize::new(0));
            let (sender, lane) = bounded::<u32>(2);
            let acceptor = {
                let (queued, wake) = (LaneCount::clone(&queued), wake.clone());
                loom::thread::spawn(move || {
                    for item in 0..items {
                        send(mode, &queued, &wake, &sender, item);
                    }
                    sender
                })
            };
            let taken = coordinate(mode, &queued, &lane, &wake, items as usize, false);
            drop(acceptor.join().unwrap());
            assert_eq!(taken, (0..items).collect::<Vec<_>>());
            assert_eq!(queued.load(Ordering::Relaxed), 0);
        });
    }

    /// Two acceptors, each with its own lane and count and one item, wake
    /// one coordinator: either one's wake may find the other's signal
    /// pending and leave it as it is. The coordinator's pass reads both
    /// lanes (`accept_some`). Bounds: three threads, one item per lane.
    fn two_acceptors(mode: Variant) {
        model_preempting(BOUND, move || {
            let wake = Wake::new();
            let lanes: Vec<_> = (0..2)
                .map(|n| {
                    let queued = LaneCount::new(AtomicUsize::new(0));
                    let (sender, lane) = bounded::<u32>(1);
                    let acceptor = {
                        let (queued, wake) = (LaneCount::clone(&queued), wake.clone());
                        loom::thread::spawn(move || {
                            send(mode, &queued, &wake, &sender, n);
                            sender
                        })
                    };
                    (queued, lane, acceptor)
                })
                .collect();
            let mut taken = [false; 2];
            while taken != [true; 2] {
                for (n, (queued, lane, _)) in lanes.iter().enumerate() {
                    if !taken[n] && !quiet(mode, queued) {
                        if let Ok(item) = lane.try_recv() {
                            assert_eq!(item, n as u32);
                            assert!(uncount(queued) > 0, "an item taken before it was counted");
                            taken[n] = true;
                        }
                    }
                }
                if taken != [true; 2] {
                    wake.wait_for(None);
                }
            }
            for (queued, _, acceptor) in lanes {
                drop(acceptor.join().unwrap());
                assert_eq!(queued.load(Ordering::Relaxed), 0);
            }
        });
    }

    /// An acceptor sends `items` items, then its thread ends: the sender is
    /// dropped before the end (declared after it), as in `Acceptor::spawn`.
    fn end(mode: Variant, items: u32, prior_signal: bool) {
        model_preempting(BOUND, move || {
            let wake = Wake::new();
            if prior_signal {
                wake.wake();
            }
            let queued = LaneCount::new(AtomicUsize::new(0));
            let (sender, lane) = bounded::<u32>(2);
            let acceptor = {
                let (queued, wake) = (LaneCount::clone(&queued), wake.clone());
                loom::thread::spawn(move || {
                    if mode == Variant::EndBeforeSender {
                        let sender = sender;
                        let _end = End(mode, LaneCount::clone(&queued), wake.clone());
                        for item in 0..items {
                            send(mode, &queued, &wake, &sender, item);
                        }
                    } else {
                        let _end = End(mode, LaneCount::clone(&queued), wake.clone());
                        let sender = sender;
                        for item in 0..items {
                            send(mode, &queued, &wake, &sender, item);
                        }
                    }
                })
            };
            let taken = coordinate(mode, &queued, &lane, &wake, items as usize, true);
            acceptor.join().unwrap();
            assert_eq!(taken, (0..items).collect::<Vec<_>>());
        });
    }

    /// A signal of another source is pending when the acceptor sends its
    /// item: its wake leaves it as it is, and the coordinator consumes it
    /// before it reads the count.
    #[test]
    fn loom_acceptor_lane_delivers_item_across_zero_skip_and_wake() {
        items(Variant::Code, 1, true);
    }

    #[test]
    fn loom_acceptor_lanes_of_two_acceptors_deliver_both_items() {
        two_acceptors(Variant::Code);
    }

    #[test]
    #[should_panic(expected = "lost signal")]
    fn loom_acceptor_lanes_of_two_acceptors_relaxed_without_fence_lose_an_item() {
        lost_signal(
            "runtime::start::loom_tests::loom_acceptor_lanes_of_two_acceptors_relaxed_without_fence_lose_an_item",
            || {
                unfenced();
                two_acceptors(Variant::RelaxedNoFence)
            },
        );
    }

    #[test]
    fn loom_acceptor_lane_delivers_two_items() {
        items(Variant::Code, 2, false);
    }

    #[test]
    fn loom_acceptor_lane_end_wakes_and_reports_disconnect() {
        end(Variant::Code, 0, true);
    }

    #[test]
    fn loom_acceptor_lane_end_after_an_item_reports_disconnect() {
        end(Variant::Code, 1, false);
    }

    #[test]
    #[should_panic(expected = "lost signal")]
    fn loom_acceptor_lane_relaxed_without_fence_loses_an_item() {
        lost_signal(
            "runtime::start::loom_tests::loom_acceptor_lane_relaxed_without_fence_loses_an_item",
            || {
                unfenced();
                items(Variant::RelaxedNoFence, 1, true)
            },
        );
    }

    #[test]
    #[should_panic(expected = "lost signal")]
    fn loom_acceptor_lane_release_acquire_without_fence_loses_an_item() {
        lost_signal(
            "runtime::start::loom_tests::loom_acceptor_lane_release_acquire_without_fence_loses_an_item",
            || {
                unfenced();
                items(Variant::ReleaseAcquireNoFence, 1, true)
            },
        );
    }

    #[test]
    #[should_panic(expected = "lost signal")]
    fn loom_acceptor_lane_relaxed_without_fence_misses_the_end() {
        lost_signal(
            "runtime::start::loom_tests::loom_acceptor_lane_relaxed_without_fence_misses_the_end",
            || {
                unfenced();
                end(Variant::RelaxedNoFence, 0, true)
            },
        );
    }

    #[test]
    #[should_panic(expected = "taken before it was counted")]
    fn loom_acceptor_lane_counted_after_send_mutant_fails() {
        items(Variant::CountedAfterSend, 2, false);
    }

    #[test]
    #[should_panic(expected = "lost signal")]
    fn loom_acceptor_lane_end_without_count_increment_misses_disconnect() {
        lost_signal(
            "runtime::start::loom_tests::loom_acceptor_lane_end_without_count_increment_misses_disconnect",
            || end(Variant::EndNotCounted, 0, false),
        );
    }

    #[test]
    #[should_panic(expected = "lost signal")]
    fn loom_acceptor_lane_end_dropped_before_sender_misses_disconnect() {
        lost_signal(
            "runtime::start::loom_tests::loom_acceptor_lane_end_dropped_before_sender_misses_disconnect",
            || end(Variant::EndBeforeSender, 0, false),
        );
    }
}
