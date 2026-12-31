//! How a connection starts, and what the process sets for all of them.

use super::*;

/// Configures the I/O reactor thread pool size prior to first socket spawn.
pub fn configure_io_threads(threads: usize) {
    reactor::configure_threads(threads);
}

/// Serve plain TCP on the coordinator thread.
pub fn configure_single_owner() {
    reactor::configure_inline();
}

/// Why the serving mode was chosen, as the readiness line states it.
static IO_MODE_REASON: std::sync::OnceLock<&'static str> = std::sync::OnceLock::new();

/// Records why the serving mode was chosen; the first record holds.
pub fn configure_io_mode_reason(reason: &'static str) {
    let _ = IO_MODE_REASON.set(reason);
}

/// Why the serving mode was chosen: `set` when no reason was recorded (an
/// explicit setting, or a library caller).
#[must_use]
pub fn io_mode_reason() -> &'static str {
    IO_MODE_REASON.get().copied().unwrap_or("set")
}

/// Whether the single-owner mode was selected.
#[must_use]
pub fn single_owner() -> bool {
    reactor::inline_configured()
}

/// The polls of the serving mode chosen: one of the single owner, or one
/// for each reactor thread.
pub(crate) fn polls() -> usize {
    if reactor::inline_configured() {
        1
    } else {
        reactor::threads()
    }
}

/// What the connections of the process have carried.
pub(crate) fn carried() -> Traffic {
    Reactors::shared()
        .map(Reactors::traffic)
        .unwrap_or_default()
}

/// Defers the wake-ups of the reactor threads until the guard is dropped.
/// A caller that serves many lanes in one pass pays one wake-up per thread
/// instead of one per lane. A deferred wake-up is late, never lost.
pub(crate) fn hold_wakes() -> Option<reactor::Held<'static>> {
    // The single-owner mode has no reactor thread to wake: the owner takes
    // what the pass queued in its own next transport step.
    if reactor::inline_configured() {
        return None;
    }
    Reactors::shared().ok().map(Reactors::hold)
}

/// Debug/test invariant check: this thread waits for a signal only once it has
/// dropped its hold (`hold_wakes`). What it deferred would wait with it.
#[cfg(any(test, debug_assertions))]
pub(crate) fn wakes_are_held() -> bool {
    reactor::wakes_are_held()
}

/// Whether Linux/Android edge-triggered `EPOLLRDHUP` + `EPOLLPRI` semantics
/// are available to let plain-TCP tasks rest after a short read without a
/// confirming `EAGAIN` `recv`.
pub(super) const SHORT_RESTS_SUPPORTED: bool =
    cfg!(any(target_os = "linux", target_os = "android"));

/// Spawns a plain-TCP connection on the shared reactor pool, whose time is
/// the system's monotonic clock.
///
/// Precondition: `stream` must keep the OS default 1-byte `SO_RCVLOWAT`
/// receive low-water mark; raising `SO_RCVLOWAT` can suppress edge-triggered
/// readiness for arrivals smaller than the watermark.
#[cfg(test)]
pub(super) fn spawn(stream: TcpStream) -> io::Result<Connection> {
    let clock = crate::session_time::SystemClock::new().map_err(io::Error::other)?;
    spawn_with_clock(stream, Arc::new(BrokerClock::from_ticks(Arc::new(clock))))
}

/// Spawns a plain-TCP connection on the shared reactor pool with a custom
/// `clock`.
///
/// Precondition: `stream` must keep the OS default 1-byte `SO_RCVLOWAT`
/// receive low-water mark.
#[cfg(test)]
pub(super) fn spawn_with_clock(
    stream: TcpStream,
    clock: Arc<BrokerClock>,
) -> io::Result<Connection> {
    spawn_with_wake(stream, clock, Wake::new())
}

/// The write timeout of the transports that `open` and `open_on` make: not
/// `SHORT_WRITE_TIMEOUT`, so that a test tells which of the two ended a write.
#[cfg(test)]
pub(super) const TEST_WRITE_TIMEOUT: Duration = Duration::from_millis(300);

/// `open_with` on the shared reactors (tests).
#[cfg(test)]
pub(super) fn open(
    stream: TcpStream,
    wake: Wake,
    ready: Option<(Arc<ReadyQueue>, u64)>,
    is_tls: bool,
) -> io::Result<(Arc<ConnCore>, Connection)> {
    open_on(Reactors::shared()?, stream, wake, ready, is_tls)
}

/// `open_with`, its write timeout `TEST_WRITE_TIMEOUT` (tests).
#[cfg(test)]
pub(super) fn open_on(
    pool: &Reactors,
    stream: TcpStream,
    wake: Wake,
    ready: Option<(Arc<ReadyQueue>, u64)>,
    is_tls: bool,
) -> io::Result<(Arc<ConnCore>, Connection)> {
    let limits = TransportLimits::writing(TEST_WRITE_TIMEOUT);
    let wire = if is_tls { Wire::Tls } else { Wire::Tcp };
    let (core, connection) = open_with(pool, stream, wake, ready, wire, &limits)?;
    Ok((core, connection.opened()))
}

/// What stands between the packets of a connection and its socket.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Wire {
    Tcp,
    /// The frames of WebSocket, on plain TCP.
    WebSocket,
    /// The records of TLS, the frames of WebSocket in them or not.
    Tls,
}

/// The shared core of one connection of `pool` and the socket settings both
/// transports share.
///
/// Preserves caller socket options other than `TCP_NODELAY` and non-blocking
/// mode; callers must leave `SO_RCVLOWAT` at its OS default (1 byte).
pub(super) fn open_with(
    pool: &Reactors,
    stream: TcpStream,
    wake: Wake,
    ready: Option<(Arc<ReadyQueue>, u64)>,
    wire: Wire,
    limits: &TransportLimits,
) -> io::Result<(Arc<ConnCore>, Connection)> {
    stream.set_nodelay(true)?;
    stream.set_nonblocking(true)?;
    let socket = socket2::SockRef::from(&stream);
    let send_buffer = u32::try_from(socket.send_buffer_size()?).unwrap_or(u32::MAX);
    let link = pool.link(wake.clone());
    let core = ConnCore::new(stream, send_buffer, limits, link, wake, ready, wire);
    let connection = Connection {
        #[cfg(test)]
        incoming: Inbound {
            receiver: InboundRx::Shared(core.clone(), LaneKind::Incoming),
        },
        #[cfg(test)]
        outgoing: Outbound {
            sender: OutboundTx::Shared(core.clone()),
        },
        #[cfg(test)]
        written: Inbound {
            receiver: InboundRx::Shared(core.clone(), LaneKind::Written),
        },
        #[cfg(test)]
        wire_progress: Inbound {
            receiver: InboundRx::Shared(core.clone(), LaneKind::WireProgress),
        },
        core: core.clone(),
    };
    Ok((core, connection))
}

/// `wake` is signalled whenever the task publishes towards the core.
///
/// Precondition: `stream` must keep the OS default 1-byte `SO_RCVLOWAT`
/// receive low-water mark.
///
/// Publicly adopted streams keep confirming `EAGAIN` reads (`short_rests: false`)
/// because a prior owner may have consumed TCP out-of-band data while leaving
/// ordinary bytes queued before the urgent mark, and disable coordinator wake
/// holding (`may_hold_wakes: false`) because `clock` may be caller-supplied.
#[cfg(test)]
pub(super) fn spawn_with_wake(
    stream: TcpStream,
    clock: Arc<BrokerClock>,
    wake: Wake,
) -> io::Result<Connection> {
    spawn_with_wake_on(Reactors::shared()?, stream, clock, wake)
}

#[cfg(test)]
pub(super) fn spawn_with_wake_on(
    pool: &Reactors,
    stream: TcpStream,
    clock: Arc<BrokerClock>,
    wake: Wake,
) -> io::Result<Connection> {
    spawn_plain_on_pool(
        pool,
        stream,
        clock,
        wake,
        None,
        false,
        false,
        TransportLimits::DEFAULT,
        Plain,
    )
    .map(Connection::opened)
}

/// Spawns a freshly broker-accepted plain-TCP connection on the shared reactor
/// pool. `system_clock` is `true` only when the broker proved `clock` is the
/// host `SystemClock` (never a caller-supplied `SessionClock`).
pub(crate) fn spawn_with_ready(
    stream: TcpStream,
    clock: Arc<BrokerClock>,
    wake: Wake,
    ready: (Arc<ReadyQueue>, u64),
    system_clock: bool,
    limits: TransportLimits,
) -> io::Result<Connection> {
    spawn_plain_on_pool(
        Reactors::shared()?,
        stream,
        clock,
        wake,
        Some(ready),
        SHORT_RESTS_SUPPORTED,
        system_clock,
        limits,
        Plain,
    )
}

/// `spawn_with_ready` for a listener whose clients speak MQTT over WebSocket,
/// as `settings` says.
pub(crate) fn spawn_websocket(
    stream: TcpStream,
    clock: Arc<BrokerClock>,
    wake: Wake,
    ready: (Arc<ReadyQueue>, u64),
    system_clock: bool,
    limits: TransportLimits,
    settings: Arc<WebSocket>,
) -> io::Result<Connection> {
    spawn_plain_on_pool(
        Reactors::shared()?,
        stream,
        clock,
        wake,
        Some(ready),
        SHORT_RESTS_SUPPORTED,
        system_clock,
        limits,
        ws::Framed::new(settings),
    )
}

/// `spawn_with_ready` on `pool` (tests): a test that stops the task in a
/// hook stops a thread of a pool of its own, not one another test's
/// connections share.
#[cfg(test)]
pub(crate) fn spawn_with_ready_on(
    pool: &Reactors,
    stream: TcpStream,
    clock: Arc<BrokerClock>,
    wake: Wake,
    ready: (Arc<ReadyQueue>, u64),
    system_clock: bool,
) -> io::Result<Connection> {
    spawn_plain_on_pool(
        pool,
        stream,
        clock,
        wake,
        Some(ready),
        SHORT_RESTS_SUPPORTED,
        system_clock,
        TransportLimits::DEFAULT,
        Plain,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn spawn_plain_on_pool<F: Framing>(
    pool: &Reactors,
    stream: TcpStream,
    clock: Arc<BrokerClock>,
    wake: Wake,
    ready: Option<(Arc<ReadyQueue>, u64)>,
    short_rests: bool,
    may_hold_wakes: bool,
    limits: TransportLimits,
    framing: F,
) -> io::Result<Connection> {
    let (core, connection) = open_with(pool, stream, wake, ready, F::WIRE, &limits)?;
    let task = Task {
        core: core.clone(),
        framing,
        clock,
        leftover: None,
        parser: Parser::with_partial_timeout(limits.partial_packet),
        stalled: None,
        active: None,
        read_owed: true,
        short_rests,
        may_hold_wakes,
        watermark: Watermark::default(),
        #[cfg(test)]
        paused: None,
    };
    pool.register(&core.link, Box::new(task));
    Ok(connection)
}

/// A connection a TLS listener accepted: it waits for its client, then for
/// one of the places of `listener`, before it has a TLS state (`arrival`).
pub(crate) fn spawn_tls(
    stream: TcpStream,
    listener: SecureListener,
    wake: Wake,
    ready: Option<(Arc<ReadyQueue>, u64)>,
) -> io::Result<Connection> {
    spawn_tls_on(Reactors::shared()?, stream, listener, wake, ready)
}

/// `spawn_tls` on `pool`: a test that stops the task in a hook stops a thread
/// of a pool of its own, not one another test's connections share.
pub(crate) fn spawn_tls_on(
    pool: &Reactors,
    stream: TcpStream,
    listener: SecureListener,
    wake: Wake,
    ready: Option<(Arc<ReadyQueue>, u64)>,
) -> io::Result<Connection> {
    let (core, connection) = open_with(pool, stream, wake, ready, Wire::Tls, &listener.limits)?;
    let task: Box<dyn Driven> = match listener.websocket.clone() {
        Some(settings) => arrival::driven(core.clone(), listener, ws::Framed::new(settings)),
        None => arrival::driven(core.clone(), listener, Plain),
    };
    pool.register(&core.link, task);
    Ok(connection)
}
