//! The clocks of the host, and the broker's time that they give (record
//! 0030).
//!
//! As long as the broker runs, its time is the monotonic clock
//! (`CLOCK_BOOTTIME`, suspend included) moved by a constant: that clock is
//! read, and no other. The civil clock is read with it at the start and at
//! each checkpoint, for the anchor alone: it says how long a stop lasted
//! when the monotonic clock is not proven to be the same one. It counts only
//! while something shows that it is right (`CivilClock`): the error of a
//! clock is never taken for a stop.
use mqttiumd_contract::message_expiry::MessageTime;
use mqttiumd_store_api::{SessionClockAnchor, SessionClockReading};
use nix::time::{ClockId, clock_gettime};
use std::fs::File;
use std::io::Read;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

const NANOS_PER_SECOND: u64 = 1_000_000_000;
/// 1 January 2026: a civil clock before it is not right, as that of a
/// hardware clock without a battery.
const EARLIEST_CIVIL: u64 = 1_767_225_600 * NANOS_PER_SECOND;
/// How far a hardware clock may be from the civil one that it confirms, and
/// the part of the time it had to drift that is added.
const HARDWARE_AGREES: u64 = 2 * NANOS_PER_SECOND;
const HARDWARE_DRIFT: u64 = 10_000;
const BOOT_ID_BYTES: usize = 64;
const OFFSET_BYTES: usize = 256;
const RECOGNIZED_DOMAIN: [u8; 4] = *b"BT01";
const PROCESS_DOMAIN: [u8; 4] = *b"BP01";

/// Stable programmatic causes; no diagnostic copies a procfs value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimeError {
    ClockUnavailable,
    RandomUnavailable,
    InvalidReading,
    ClockRegressed,
    ArithmeticOverflow,
}
impl TimeError {
    pub fn code(self) -> &'static str {
        match self {
            Self::ClockUnavailable => "session_clock_unavailable",
            Self::RandomUnavailable => "session_clock_random_unavailable",
            Self::InvalidReading => "session_clock_invalid_reading",
            Self::ClockRegressed => "session_clock_regressed",
            Self::ArithmeticOverflow => "session_clock_overflow",
        }
    }
}
impl std::fmt::Display for TimeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.code())
    }
}
impl std::error::Error for TimeError {}

/// The clocks of the host. Tests inject readings, never host clock changes.
pub trait SessionClock: Send + Sync {
    /// Every clock, read together.
    fn read(&self) -> Result<SessionClockReading, TimeError>;

    /// The monotonic clock alone.
    fn tick(&self) -> Result<u64, TimeError> {
        self.read().map(|reading| reading.tick)
    }

    fn origin_status(&self) -> &'static str {
        "injected_clock"
    }

    /// Whether a time server set the civil clock since the host started, as
    /// far as the host says.
    fn synchronized(&self) -> bool {
        false
    }

    /// Whether a hardware clock, which goes on while the host is off, is
    /// `within` so many nanoseconds of the civil clock.
    fn hardware_agrees(&self, _civil: u64, _within: u64) -> bool {
        false
    }

    /// Whether the ticks are `CLOCK_BOOTTIME` of this host, whatever
    /// identity their domain has across runs: a timer of that clock
    /// (`timerfd`) then expires at a tick, suspend included.
    fn reads_boottime(&self) -> bool {
        false
    }
}

/// The broker's time during one run: the monotonic clock, counted from the
/// anchor the run started with.
pub struct BrokerClock {
    host: Arc<dyn SessionClock>,
    start_tick: u64,
    start: u64,
}
impl BrokerClock {
    pub fn new(host: Arc<dyn SessionClock>, start: SessionClockAnchor) -> Self {
        Self {
            host,
            start_tick: start.reading.tick,
            start: start.logical,
        }
    }

    /// The broker's time is the tick of `host` (tests, tools).
    pub fn from_ticks(host: Arc<dyn SessionClock>) -> Self {
        Self {
            host,
            start_tick: 0,
            start: 0,
        }
    }

    #[inline]
    pub fn now(&self) -> Result<MessageTime, TimeError> {
        let passed = self
            .host
            .tick()?
            .checked_sub(self.start_tick)
            .ok_or(TimeError::ClockRegressed)?;
        Ok(MessageTime {
            logical: self
                .start
                .checked_add(passed)
                .ok_or(TimeError::ArithmeticOverflow)?,
        })
    }

    /// The tick of the host's clock at the instant `logical`, or that of the
    /// start for an instant before it.
    pub fn tick_at(&self, logical: u64) -> u64 {
        self.start_tick
            .saturating_add(logical.saturating_sub(self.start))
    }

    pub fn host(&self) -> &dyn SessionClock {
        &*self.host
    }
}

/// What the administrator says of the civil clock when the broker starts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClockStart {
    /// It is right (`mqttiumd_clock_trusted`).
    pub trusted: bool,
    /// How long the machine has been up when the start waits no more for it
    /// to be set (`mqttiumd_clock_timeout`); zero: it never waits.
    pub timeout: Duration,
}
impl ClockStart {
    pub const DEFAULT: Self = Self {
        trusted: false,
        timeout: Duration::from_secs(60),
    };
}

/// The clocks at the start of a run whose store holds `anchor`, as its own
/// anchor records them, and the civil clock for the anchors that follow; none
/// when `pause` says to stop.
///
/// Where the monotonic clock is not proven to be that of the anchor, only the
/// civil clock tells how long the stop lasted, if the anchor knew it, and a
/// machine without a battery sets it once its network answers. The start
/// waits for that, a `pause` after another, until the machine has been up for
/// the time given: a message sent late is not taken back.
pub fn start_reading(
    clock: &dyn SessionClock,
    anchor: Option<SessionClockAnchor>,
    given: ClockStart,
    mut pause: impl FnMut() -> bool,
) -> Result<Option<(SessionClockReading, CivilClock)>, TimeError> {
    let before = anchor.map(|anchor| anchor.reading);
    let told = given.trusted || clock.synchronized();
    let mut reading = clock.read()?;
    let mut civil = CivilClock::looked_at(reading, told);
    loop {
        let same = before.is_some_and(|before| reading.ticks_since(before).is_some());
        civil.known = civil.known
            || reading.civil >= EARLIEST_CIVIL
                && match before {
                    // A clock that was right on this monotonic clock still is.
                    Some(before) => {
                        before.civil != 0 && (same || hardware_confirms(clock, before, reading))
                    }
                    None => hardware_confirms(clock, machine_start(reading), reading),
                };
        let helps = !same && before.is_some_and(|before| before.civil != 0);
        if civil.known || !helps || u128::from(reading.tick) >= given.timeout.as_nanos() {
            return Ok(Some((civil.recorded(reading), civil)));
        }
        if !pause() {
            return Ok(None);
        }
        reading = civil.look(clock)?;
    }
}

/// Whether a hardware clock confirms the civil clock of `reading`, which goes
/// on from `before`. Both may have drifted since then.
///
/// A system without a battery writes its own time into the hardware clock
/// when it shuts down, right or not, so the two agree at the next start: this
/// is asked only after an anchor whose civil time was known, or for a new
/// store.
fn hardware_confirms(
    clock: &dyn SessionClock,
    before: SessionClockReading,
    reading: SessionClockReading,
) -> bool {
    reading
        .civil
        .checked_sub(before.civil)
        .is_some_and(|passed| {
            clock.hardware_agrees(reading.civil, HARDWARE_AGREES + passed / HARDWARE_DRIFT)
        })
}

/// The start of the machine, by the clocks of `reading`.
fn machine_start(reading: SessionClockReading) -> SessionClockReading {
    SessionClockReading {
        tick: 0,
        civil: reading.civil.saturating_sub(reading.tick),
        ..reading
    }
}

/// Whether the civil clock of the host is known to be right, as the anchors
/// of a run record it: one that is not known is recorded as such, and the
/// next start then counts no stop from it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CivilClock {
    /// Once known it stays so: the monotonic clock goes on with it.
    known: bool,
    /// The civil clock less the monotonic one when it was last read: only a
    /// clock that is set changes it.
    offset: i128,
}
impl CivilClock {
    fn looked_at(reading: SessionClockReading, known: bool) -> Self {
        Self {
            known: known && reading.civil >= EARLIEST_CIVIL,
            offset: civil_offset(reading),
        }
    }

    /// The clocks now. The civil one is known from here on if the host says
    /// that it was set, which is asked for before it is read, or if it shows
    /// since the last look.
    fn look(&mut self, clock: &dyn SessionClock) -> Result<SessionClockReading, TimeError> {
        let told = self.known || clock.synchronized();
        let reading = clock.read()?;
        let set = civil_offset(reading).abs_diff(self.offset) >= CLOCK_SET;
        *self = Self::looked_at(reading, told || set);
        Ok(reading)
    }

    fn recorded(self, reading: SessionClockReading) -> SessionClockReading {
        SessionClockReading {
            civil: if self.known { reading.civil } else { 0 },
            ..reading
        }
    }

    /// The clocks now, as an anchor records them.
    pub fn record(&mut self, clock: &dyn SessionClock) -> Result<SessionClockReading, TimeError> {
        let reading = self.look(clock)?;
        Ok(self.recorded(reading))
    }
}

/// Whether two recorded readings of one monotonic clock say the same of the
/// civil clock.
pub fn same_civil(one: SessionClockReading, other: SessionClockReading) -> bool {
    if one.civil == 0 || other.civil == 0 {
        return one.civil == other.civil;
    }
    civil_offset(one).abs_diff(civil_offset(other)) < CLOCK_SET
}

/// A change of the civil clock against the monotonic one that shows that
/// it was set, in nanoseconds: the two are read microseconds apart.
const CLOCK_SET: u128 = 500_000_000;

fn civil_offset(reading: SessionClockReading) -> i128 {
    i128::from(reading.civil) - i128::from(reading.tick)
}

pub struct SystemClock {
    domain: [u8; 32],
    origin_status: &'static str,
}
impl SystemClock {
    pub fn new() -> Result<Self, TimeError> {
        let (domain, origin_status) = match recognize_domain() {
            Ok(domain) => (domain, "boottime_origin_recognized"),
            Err(cause) => {
                let mut domain = [0; 32];
                getrandom::fill(&mut domain[..28]).map_err(|_| TimeError::RandomUnavailable)?;
                domain[28..].copy_from_slice(&PROCESS_DOMAIN);
                (domain, cause)
            }
        };
        let clock = Self {
            domain,
            origin_status,
        };
        clock.read()?;
        Ok(clock)
    }

    pub fn origin_status(&self) -> &'static str {
        self.origin_status
    }

    pub fn origin_is_recognized(&self) -> bool {
        self.origin_status == "boottime_origin_recognized"
    }

    /// The clock of a host whose origin is not recognized: a fresh process
    /// domain over the same `CLOCK_BOOTTIME` (tests).
    #[cfg(test)]
    pub(crate) fn unrecognized_for_test() -> Self {
        let mut domain = [0x77; 32];
        domain[28..].copy_from_slice(&PROCESS_DOMAIN);
        Self {
            domain,
            origin_status: "boottime_namespace_mismatch",
        }
    }
}
impl SessionClock for SystemClock {
    fn origin_status(&self) -> &'static str {
        self.origin_status
    }

    fn reads_boottime(&self) -> bool {
        true
    }

    /// The mark of systemd-timesyncd, "touched on each successful
    /// synchronization" (systemd-timesyncd.service(8)); `/run` starts empty.
    fn synchronized(&self) -> bool {
        Path::new("/run/systemd/timesync/synchronized").exists()
    }

    /// A clock that is absent, unreadable or absurd agrees with nothing.
    fn hardware_agrees(&self, civil: u64, within: u64) -> bool {
        let Ok(clocks) = std::fs::read_dir("/sys/class/rtc") else {
            return false;
        };
        clocks.flatten().any(|clock| {
            std::fs::read_to_string(clock.path().join("since_epoch"))
                .ok()
                .and_then(|seconds| seconds.trim().parse::<u64>().ok())
                .and_then(|seconds| seconds.checked_mul(NANOS_PER_SECOND))
                .is_some_and(|hardware| hardware.abs_diff(civil) <= within)
        })
    }

    fn read(&self) -> Result<SessionClockReading, TimeError> {
        Ok(SessionClockReading {
            domain: self.domain,
            tick: nanos(ClockId::CLOCK_BOOTTIME)?,
            civil: nanos(ClockId::CLOCK_REALTIME)?,
        })
    }

    #[inline]
    fn tick(&self) -> Result<u64, TimeError> {
        nanos(ClockId::CLOCK_BOOTTIME)
    }
}

#[inline]
fn nanos(clock: ClockId) -> Result<u64, TimeError> {
    let time = clock_gettime(clock).map_err(|_| TimeError::ClockUnavailable)?;
    tick_from_parts(time.tv_sec(), time.tv_nsec())
}

/// The parts have the width that the system gives them.
fn tick_from_parts(seconds: impl Into<i64>, nanoseconds: impl Into<i64>) -> Result<u64, TimeError> {
    let seconds = u64::try_from(seconds.into()).map_err(|_| TimeError::InvalidReading)?;
    let nanoseconds = u64::try_from(nanoseconds.into()).map_err(|_| TimeError::InvalidReading)?;
    if nanoseconds >= NANOS_PER_SECOND {
        return Err(TimeError::InvalidReading);
    }
    seconds
        .checked_mul(NANOS_PER_SECOND)
        .and_then(|whole| whole.checked_add(nanoseconds))
        .ok_or(TimeError::ArithmeticOverflow)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct NamespaceIdentity {
    device: u64,
    inode: u64,
}
fn namespace(path: &str) -> Result<NamespaceIdentity, &'static str> {
    let metadata = std::fs::metadata(path).map_err(|_| "boottime_namespace_unavailable")?;
    Ok(NamespaceIdentity {
        device: metadata.dev(),
        inode: metadata.ino(),
    })
}

/// Fixed buffers put the budget before reading, independently of procfs trust.
fn read_bounded<const N: usize>(path: &str) -> Result<([u8; N], usize), &'static str> {
    let mut file = File::open(path).map_err(|_| "boottime_origin_unavailable")?;
    let mut bytes = [0; N];
    let mut length = 0;
    while length < N {
        match file.read(&mut bytes[length..]) {
            Ok(0) => return Ok((bytes, length)),
            Ok(count) => length += count,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => return Err("boottime_origin_unavailable"),
        }
    }
    let mut extra = [0];
    loop {
        match file.read(&mut extra) {
            Ok(0) => return Ok((bytes, length)),
            Ok(_) => return Err("boottime_origin_limit"),
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => return Err("boottime_origin_unavailable"),
        }
    }
}

/// The time namespace of the calling thread, the one it gives its children,
/// and the one the first thread of the process gives its children. The
/// kernel has `timens_offsets` for a process only, not for a thread, and it
/// shows the offsets of the last one.
fn time_namespaces() -> Result<[NamespaceIdentity; 3], &'static str> {
    Ok([
        namespace("/proc/thread-self/ns/time")?,
        namespace("/proc/thread-self/ns/time_for_children")?,
        namespace("/proc/self/ns/time_for_children")?,
    ])
}

fn recognize_domain() -> Result<[u8; 32], &'static str> {
    let namespaces = time_namespaces()?;
    let (boot, boot_length) = read_bounded::<BOOT_ID_BYTES>("/proc/sys/kernel/random/boot_id")?;
    let (offset, offset_length) = read_bounded::<OFFSET_BYTES>("/proc/self/timens_offsets")?;
    let domain = domain_from_evidence(&boot[..boot_length], &offset[..offset_length], namespaces)?;
    if time_namespaces()? != namespaces {
        return Err("boottime_namespace_changed");
    }
    let (second_boot, second_length) =
        read_bounded::<BOOT_ID_BYTES>("/proc/sys/kernel/random/boot_id")?;
    if second_boot[..second_length] != boot[..boot_length] {
        return Err("boottime_boot_changed");
    }
    Ok(domain)
}

fn domain_from_evidence(
    boot: &[u8],
    offsets: &[u8],
    namespaces: [NamespaceIdentity; 3],
) -> Result<[u8; 32], &'static str> {
    // Without these equalities the offset cannot establish the calling
    // thread's BOOTTIME origin.
    let [current, children, described] = namespaces;
    if current != children || current != described {
        return Err("boottime_namespace_mismatch");
    }
    let boot = std::str::from_utf8(boot).map_err(|_| "boottime_boot_invalid")?;
    let boot = boot.strip_suffix('\n').unwrap_or(boot).as_bytes();
    if boot.len() != 36 {
        return Err("boottime_boot_invalid");
    }
    let mut uuid = [0; 16];
    let mut out = 0;
    let mut high = None;
    for (index, byte) in boot.iter().copied().enumerate() {
        if [8, 13, 18, 23].contains(&index) {
            if byte != b'-' {
                return Err("boottime_boot_invalid");
            }
            continue;
        }
        let nibble = match byte {
            b'0'..=b'9' => byte - b'0',
            b'a'..=b'f' => byte - b'a' + 10,
            b'A'..=b'F' => byte - b'A' + 10,
            _ => return Err("boottime_boot_invalid"),
        };
        if let Some(first) = high.take() {
            uuid[out] = first * 16 + nibble;
            out += 1;
        } else {
            high = Some(nibble);
        }
    }
    if out != uuid.len() || high.is_some() {
        return Err("boottime_boot_invalid");
    }
    let offsets = std::str::from_utf8(offsets).map_err(|_| "boottime_offset_invalid")?;
    let mut boottime = None;
    let mut monotonic = false;
    for line in offsets.lines() {
        let mut fields = line.split_ascii_whitespace();
        let clock = fields.next().ok_or("boottime_offset_invalid")?;
        let seconds = fields
            .next()
            .ok_or("boottime_offset_invalid")?
            .parse::<i64>()
            .map_err(|_| "boottime_offset_invalid")?;
        let nanos = fields
            .next()
            .ok_or("boottime_offset_invalid")?
            .parse::<u32>()
            .map_err(|_| "boottime_offset_invalid")?;
        if nanos >= 1_000_000_000 || fields.next().is_some() {
            return Err("boottime_offset_invalid");
        }
        match clock {
            "monotonic" if !monotonic => monotonic = true,
            "boottime" if boottime.is_none() => boottime = Some((seconds, nanos)),
            _ => return Err("boottime_offset_invalid"),
        }
    }
    let (seconds, nanos) = boottime.ok_or("boottime_offset_missing")?;
    if !monotonic {
        return Err("boottime_offset_invalid");
    }
    // Same kernel boot and same effective offset mean the same BOOTTIME
    // origin, even for two namespaces deliberately using equal offsets.
    let mut domain = [0; 32];
    domain[..16].copy_from_slice(&uuid);
    domain[16..24].copy_from_slice(&seconds.to_be_bytes());
    domain[24..28].copy_from_slice(&nanos.to_be_bytes());
    domain[28..].copy_from_slice(&RECOGNIZED_DOMAIN);
    Ok(domain)
}

#[cfg(test)]
pub(crate) mod testing {
    use super::*;
    use std::sync::Mutex;

    /// The broker's time is the tick of this machine's clock.
    pub fn system() -> Arc<BrokerClock> {
        ticks_of(Arc::new(SystemClock::new().unwrap()))
    }

    /// The broker's time is the tick of `host`.
    pub fn ticks_of(host: Arc<dyn SessionClock>) -> Arc<BrokerClock> {
        Arc::new(BrokerClock::from_ticks(host))
    }

    pub struct FakeClock {
        reading: Mutex<Result<SessionClockReading, TimeError>>,
    }
    impl FakeClock {
        pub fn new(reading: SessionClockReading) -> Self {
            Self {
                reading: Mutex::new(Ok(reading)),
            }
        }
        pub fn set(&self, reading: SessionClockReading) {
            *self.reading.lock().unwrap() = Ok(reading);
        }
        pub fn fail(&self, cause: TimeError) {
            *self.reading.lock().unwrap() = Err(cause);
        }
    }
    impl SessionClock for FakeClock {
        fn read(&self) -> Result<SessionClockReading, TimeError> {
            *self.reading.lock().unwrap()
        }

        /// Its civil clock is right, but before 2026, which is never.
        fn synchronized(&self) -> bool {
            true
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BOOT: &[u8] = b"94220b48-8eaf-49a1-87de-18b0392e1094\n";
    const OFFSETS: &[u8] = b"monotonic           0         0\nboottime            0         0\n";
    fn ns(inode: u64) -> NamespaceIdentity {
        NamespaceIdentity { device: 1, inode }
    }
    fn reading(domain: u8, tick: u64) -> SessionClockReading {
        SessionClockReading {
            domain: [domain; 32],
            tick,
            civil: tick,
        }
    }

    fn started(tick: u64, logical: u64) -> (Arc<testing::FakeClock>, BrokerClock) {
        let host = Arc::new(testing::FakeClock::new(reading(1, tick)));
        let anchor = SessionClockAnchor {
            reading: reading(1, tick),
            logical,
        };
        (host.clone(), BrokerClock::new(host, anchor))
    }

    #[test]
    fn the_time_of_a_run_is_its_monotonic_clock_from_the_anchor() {
        let (host, clock) = started(100, 5_000);
        let now = |tick| {
            host.set(reading(1, tick));
            clock.now().map(|now| now.logical)
        };
        assert_eq!(now(100), Ok(5_000));
        assert_eq!(now(150), Ok(5_050));
        assert_eq!(now(99), Err(TimeError::ClockRegressed));
        assert_eq!(clock.tick_at(5_050), 150);
        assert_eq!(clock.tick_at(4_000), 100, "due since before the start");
        let (host, clock) = started(100, u64::MAX - 1);
        host.set(reading(1, 102));
        assert_eq!(clock.now(), Err(TimeError::ArithmeticOverflow));
    }

    const SECOND: u64 = NANOS_PER_SECOND;
    const HOUR: u64 = 3_600 * SECOND;
    const DAY: u64 = 24 * HOUR;
    /// The civil time of `anchor`, and one after it.
    const THEN: u64 = EARLIEST_CIVIL + DAY;
    const LATER: u64 = THEN + HOUR;

    /// A host whose clocks go on by a second at each look.
    #[derive(Clone, Copy)]
    struct Host {
        domain: u8,
        up: u64,
        civil: u64,
        /// After how many looks the time server says that it set the clock.
        marked: Option<u64>,
        /// After how many looks the civil clock is set, and to what.
        set: Option<(u64, u64)>,
        /// How far the hardware clock is from the civil one.
        hardware: Option<u64>,
    }
    impl Host {
        /// Another start of the machine than the anchor's, two seconds ago.
        const fn restarted(civil: u64) -> Self {
            Self {
                domain: 2,
                up: 2 * SECOND,
                civil,
                marked: None,
                set: None,
                hardware: None,
            }
        }

        /// The start of the machine that the anchor is of, ten seconds later.
        const fn same(civil: u64) -> Self {
            Self {
                domain: 1,
                up: 15 * SECOND,
                ..Self::restarted(civil)
            }
        }

        const fn told(self) -> Self {
            Self {
                marked: Some(0),
                ..self
            }
        }

        const fn set(self, look: u64, civil: u64) -> Self {
            Self {
                set: Some((look, civil)),
                ..self
            }
        }

        const fn hardware(self, apart: u64) -> Self {
            Self {
                hardware: Some(apart),
                ..self
            }
        }
    }
    struct Looked(Host, std::sync::atomic::AtomicU64);
    impl Looked {
        fn at(host: Host) -> Self {
            Self(host, std::sync::atomic::AtomicU64::new(0))
        }
    }
    impl SessionClock for Looked {
        fn read(&self) -> Result<SessionClockReading, TimeError> {
            let Self(host, looks) = self;
            let look = looks.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let civil = match host.set {
                Some((after, right)) if look >= after => right,
                _ => host.civil,
            };
            Ok(SessionClockReading {
                domain: [host.domain; 32],
                tick: host.up + look * SECOND,
                civil: civil + look * SECOND,
            })
        }

        fn synchronized(&self) -> bool {
            let looks = self.1.load(std::sync::atomic::Ordering::Relaxed);
            self.0.marked.is_some_and(|after| looks >= after)
        }

        fn hardware_agrees(&self, _civil: u64, within: u64) -> bool {
            self.0.hardware.is_some_and(|apart| apart <= within)
        }
    }

    /// What the store holds: an anchor of another run, five seconds after the
    /// start of its machine.
    const fn anchor(known: bool) -> Option<SessionClockAnchor> {
        Some(SessionClockAnchor {
            reading: SessionClockReading {
                domain: [1; 32],
                tick: 5 * SECOND,
                civil: if known { THEN } else { 0 },
            },
            logical: DAY,
        })
    }

    /// The anchor that a run starts with, and for how many seconds it waited.
    fn starts(
        host: Host,
        anchor: Option<SessionClockAnchor>,
        given: ClockStart,
    ) -> (SessionClockAnchor, u64) {
        let mut waited = 0;
        let start = start_reading(&Looked::at(host), anchor, given, || {
            waited += 1;
            true
        });
        let (reading, _) = start.unwrap().expect("nothing stops the start");
        (
            SessionClockAnchor::advance(anchor, reading).unwrap(),
            waited,
        )
    }

    const AT_ONCE: ClockStart = ClockStart {
        trusted: false,
        timeout: Duration::ZERO,
    };

    /// What a start counts of the stop before it, and what its anchor
    /// records, in every case: a stop is counted between two civil times that
    /// are known, and a time that nothing shows to be right is not recorded.
    #[test]
    fn a_stop_is_counted_between_two_civil_times_that_are_known() {
        // The monotonic clock is the same: it counts ten seconds, whatever the
        // civil one says.
        for (host, known, civil) in [
            (Host::same(LATER), true, LATER),
            (Host::same(DAY), true, 0),
            (Host::same(LATER).told(), false, LATER),
            (Host::same(LATER), false, 0),
            (Host::same(LATER).hardware(0), false, 0),
        ] {
            let (start, waited) = starts(host, anchor(known), ClockStart::DEFAULT);
            assert_eq!(start.logical, DAY + 10 * SECOND);
            assert_eq!((start.reading.civil, waited), (civil, 0));
        }
        // A new store has no stop to count.
        for (host, civil) in [
            (Host::restarted(LATER).told(), LATER),
            (Host::restarted(LATER).hardware(0), LATER),
            (Host::restarted(LATER), 0),
        ] {
            let (start, waited) = starts(host, None, ClockStart::DEFAULT);
            assert_eq!(start.logical, 0);
            assert_eq!((start.reading.civil, waited), (civil, 0));
        }
        // Another start of the machine. No length: nothing tells it, and the
        // stop is not counted.
        for (host, known, length, civil) in [
            (Host::restarted(LATER).told(), true, Some(HOUR), LATER),
            (Host::restarted(LATER).hardware(0), true, Some(HOUR), LATER),
            (
                Host::restarted(EARLIEST_CIVIL).told(),
                true,
                Some(0),
                EARLIEST_CIVIL,
            ),
            (Host::restarted(LATER), true, None, 0),
            (Host::restarted(LATER).told(), false, None, LATER),
            (Host::restarted(LATER), false, None, 0),
            // Its own time, which the system wrote there at its last stop.
            (Host::restarted(LATER).hardware(0), false, None, 0),
        ] {
            let before = anchor(known);
            let (start, waited) = starts(host, before, AT_ONCE);
            assert_eq!(start.reading.since(before.unwrap().reading), length);
            assert_eq!(start.logical, DAY + length.unwrap_or(0));
            assert_eq!((start.reading.civil, waited), (civil, 0));
        }
    }

    /// A machine without a battery starts with its last time, the network
    /// sets it late or never, and the power is cut again and again: what a run
    /// received does not expire early by the stop before it.
    #[test]
    fn a_run_whose_clock_was_not_set_counts_no_stop_on_either_side() {
        let mut held = anchor(true);
        let mut cut_and_start = |domain, host: Host| {
            let (start, _) = starts(Host { domain, ..host }, held, AT_ONCE);
            let passed = start.logical - held.unwrap().logical;
            held = Some(start);
            passed
        };
        assert_eq!(cut_and_start(2, Host::restarted(THEN)), 0);
        assert_eq!(cut_and_start(3, Host::restarted(THEN)), 0);
        assert_eq!(cut_and_start(4, Host::restarted(LATER).told()), 0);
        let again = Host::restarted(LATER + HOUR).told();
        assert_eq!(cut_and_start(5, again), HOUR);
    }

    #[test]
    fn the_start_waits_for_a_civil_clock_only_while_it_can_count_the_stop() {
        let wait = |host, known, given| {
            let (start, waited) = starts(host, anchor(known), given);
            (start.reading.civil, waited)
        };
        let never_set = Host::restarted(LATER);
        assert_eq!(wait(never_set, true, ClockStart::DEFAULT), (0, 58));
        assert_eq!(wait(never_set, true, AT_ONCE), (0, 0));
        assert_eq!(wait(never_set, false, ClockStart::DEFAULT), (0, 0));
        let trusted = ClockStart {
            trusted: true,
            ..ClockStart::DEFAULT
        };
        assert_eq!(wait(never_set, true, trusted), (LATER, 0));
        // It is seen to be set, or the time server says so: its word counts for
        // the clocks read after it.
        let host = Host::restarted(THEN).set(3, LATER);
        let set = (LATER + 3 * SECOND, 3);
        assert_eq!(wait(host, true, ClockStart::DEFAULT), set);
        let host = Host {
            marked: Some(1),
            ..Host::restarted(THEN).set(1, LATER)
        };
        let set = (LATER + SECOND, 1);
        assert_eq!(wait(host, true, ClockStart::DEFAULT), set);
        // Nobody set a clock to a time before this program.
        let absurd = Host::restarted(DAY).told().hardware(0);
        assert_eq!(wait(absurd, true, ClockStart::DEFAULT), (0, 58));

        let clock = Looked::at(never_set);
        let start = start_reading(&clock, anchor(true), ClockStart::DEFAULT, || false);
        assert_eq!(start, Ok(None), "a stop ends the wait");
    }

    /// A hardware clock drifts while the machine is off, or while it is up and
    /// nothing sets it.
    #[test]
    fn a_hardware_clock_confirms_the_civil_one_within_its_drift() {
        let confirms = |host, anchor| starts(host, anchor, AT_ONCE).0.reading.civil != 0;
        for (off, apart, expected) in [
            (0, 2 * SECOND, true),
            (0, 2 * SECOND + 1, false),
            (7 * DAY, 60 * SECOND, true),
            (7 * DAY, 63 * SECOND, false),
        ] {
            let host = Host::restarted(THEN + off).hardware(apart);
            assert_eq!(confirms(host, anchor(true)), expected, "{off} {apart}");
        }
        let behind = Host::restarted(THEN - 1).hardware(0);
        assert!(!confirms(behind, anchor(true)));
        for (up, expected) in [(30 * DAY, true), (60 * SECOND, false)] {
            let host = Host {
                up,
                ..Host::restarted(THEN).hardware(50 * SECOND)
            };
            assert_eq!(confirms(host, None), expected, "up for {up}");
        }
    }

    /// The anchors of a run record the civil clock once something shows that
    /// it was set, and no more when it shows an absurd time.
    #[test]
    fn a_run_records_its_civil_clock_once_it_is_set() {
        // What three anchors record, and whether each says the same of the
        // clock as the one before it.
        let records = |host| {
            let clock = Looked::at(host);
            let start = start_reading(&clock, anchor(true), AT_ONCE, || false);
            let (mut last, mut civil) = start.unwrap().unwrap();
            [(); 3].map(|()| {
                let next = civil.record(&clock).unwrap();
                let same = same_civil(last, next);
                last = next;
                (next.civil, same)
            })
        };
        let host = Host::restarted(THEN);
        assert_eq!(records(host), [(0, true); 3]);
        // Less than half a second does not show that it was set.
        assert_eq!(records(host.set(2, THEN + SECOND / 3)), [(0, true); 3]);
        let first = THEN + SECOND;
        let set = [(LATER + 2 * SECOND, false), (LATER + 3 * SECOND, true)];
        let host = host.set(2, LATER);
        assert_eq!(records(host), [(0, true), set[0], set[1]]);
        assert_eq!(records(host.told()), [(first, true), set[0], set[1]]);
        let host = host.told().set(2, DAY);
        assert_eq!(records(host), [(first, true), (0, false), (0, true)]);
    }

    #[test]
    fn a_reading_out_of_range_is_refused() {
        assert_eq!(tick_from_parts(-1, 0), Err(TimeError::InvalidReading));
        assert_eq!(tick_from_parts(1, -1), Err(TimeError::InvalidReading));
        assert_eq!(
            tick_from_parts(1, 1_000_000_000),
            Err(TimeError::InvalidReading)
        );
        assert_eq!(
            tick_from_parts(i64::MAX, 0),
            Err(TimeError::ArithmeticOverflow)
        );
        assert_eq!(tick_from_parts(1, 999_999_999), Ok(1_999_999_999));
    }

    #[test]
    fn boot_and_effective_namespace_offset_identify_the_clock_origin() {
        let domain = domain_from_evidence(BOOT, OFFSETS, [ns(10); 3]).unwrap();
        assert_eq!(&domain[28..], b"BT01");
        assert_eq!(domain_from_evidence(BOOT, OFFSETS, [ns(11); 3]), Ok(domain));
        let shifted = b"monotonic 0 0\nboottime -5 123\n";
        assert_ne!(
            domain_from_evidence(BOOT, shifted, [ns(10); 3]).unwrap(),
            domain
        );
        let other_boot = b"94220b48-8eaf-49a1-87de-18b0392e1095\n";
        assert_ne!(
            domain_from_evidence(other_boot, OFFSETS, [ns(10); 3]).unwrap(),
            domain
        );
    }

    #[test]
    fn children_namespace_offset_is_not_misattributed_to_the_current_clock() {
        for [children, described] in [[11, 11], [11, 10], [10, 11]] {
            assert_eq!(
                domain_from_evidence(BOOT, OFFSETS, [ns(10), ns(children), ns(described)]),
                Err("boottime_namespace_mismatch")
            );
        }
    }

    #[test]
    fn malformed_or_duplicate_evidence_cannot_establish_continuity() {
        for offset in [
            b"boottime 0 0\n".as_slice(),
            b"monotonic 0 0\nboottime 0 1000000000\n",
            b"monotonic 0 0\nboottime 0 0\nboottime 0 0\n",
            b"monotonic 0 0\nboottime 0 0 trailing\n",
            b"monotonic 0 0\nboottime 9223372036854775808 0\n",
        ] {
            assert!(domain_from_evidence(BOOT, offset, [ns(10); 3]).is_err());
        }
        assert!(domain_from_evidence(b"not-a-boot-id", OFFSETS, [ns(10); 3]).is_err());
    }

    #[test]
    fn injected_clock_changes_are_explicit_and_typed() {
        let clock = testing::FakeClock::new(reading(1, 5));
        assert_eq!(clock.read(), Ok(reading(1, 5)));
        clock.set(reading(1, 6));
        assert_eq!(clock.read(), Ok(reading(1, 6)));
        clock.fail(TimeError::ClockUnavailable);
        assert_eq!(clock.read(), Err(TimeError::ClockUnavailable));
    }

    #[test]
    fn system_readings_are_monotone_with_one_stable_process_domain() {
        let clock = SystemClock::new().unwrap();
        let first = clock.read().unwrap();
        let second = clock.read().unwrap();
        assert_eq!(first.domain, second.domain);
        assert!(second.tick >= first.tick);
        assert!(clock.tick().unwrap() >= second.tick);
    }

    /// Where the kernel has time namespaces, the evidence of the origin is
    /// there. The thread of a test is not the first of its process.
    #[test]
    fn the_origin_of_this_machine_is_recognized() {
        if !std::path::Path::new("/proc/self/timens_offsets").exists() {
            eprintln!("no time namespaces in this kernel");
            return;
        }
        let clock = SystemClock::new().unwrap();
        assert_eq!(clock.origin_status(), "boottime_origin_recognized");
        assert_eq!(clock.domain, SystemClock::new().unwrap().domain);
    }
}
