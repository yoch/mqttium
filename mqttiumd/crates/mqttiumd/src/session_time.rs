//! The clocks of the host, and the broker's time that they give (record
//! 0030).
//!
//! As long as the broker runs, its time is the monotonic clock
//! (`CLOCK_BOOTTIME`, suspend included) moved by a constant: that clock is
//! read, and no other. The civil clock is read with it at the start and at
//! each checkpoint, for the anchor alone: it says how long a stop lasted
//! when the monotonic clock is not proven to be the same one.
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
/// How long the machine is up before the start waits no more for a civil
/// clock that was set (`mqttiumd_clock_timeout`).
pub const CLOCK_TIMEOUT: Duration = Duration::from_secs(60);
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

    /// Whether a hardware clock, which goes on while the host is off, agrees
    /// with the civil clock.
    fn hardware_agrees(&self, _civil: u64) -> bool {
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

/// The clocks at the start of a run whose store holds `anchor`, and the civil
/// clock that its own anchors will record; none when `pause` says to stop.
///
/// Where the monotonic clock is not proven to be that of the anchor, only the
/// civil clock tells how long the stop lasted, and a machine without a
/// battery sets it once its network answers. The start waits for that, a
/// `pause` after another, until the machine has been up for `uptime`: a
/// message sent late is not taken back.
pub fn start_reading(
    clock: &dyn SessionClock,
    anchor: Option<SessionClockAnchor>,
    uptime: Duration,
    mut pause: impl FnMut() -> bool,
) -> Result<Option<(SessionClockReading, CivilClock)>, TimeError> {
    let mut reading = clock.read()?;
    let started = CivilClock::starting(reading, 0);
    let Some(before) = anchor
        .map(|anchor| anchor.reading)
        .filter(|before| reading.ticks_since(*before).is_none())
    else {
        return Ok(Some((reading, started)));
    };
    loop {
        if clock.synchronized() || started.was_set(reading) {
            return Ok(Some((reading, CivilClock::starting(reading, 0))));
        }
        let behind = before.civil.saturating_sub(reading.civil);
        if (behind == 0 && clock.hardware_agrees(reading.civil))
            || u128::from(reading.tick) >= uptime.as_nanos()
        {
            let mut civil = CivilClock::starting(reading, behind);
            return Ok(Some((civil.record(reading), civil)));
        }
        if !pause() {
            return Ok(None);
        }
        reading = clock.read()?;
    }
}

/// The civil clock as the anchors of a run record it.
///
/// A machine without a battery starts with a civil clock that is behind.
/// Recorded as it is, the next start would count the difference as a stop
/// when that clock is right again. As long as nothing shows that somebody
/// set it, it goes on from the anchor of the start instead.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CivilClock {
    behind: u64,
    /// The civil clock less the monotonic one: only a clock that is set
    /// changes it.
    offset: i128,
}
impl CivilClock {
    /// The civil clock at the first reading of a run.
    fn starting(reading: SessionClockReading, behind: u64) -> Self {
        Self {
            behind,
            offset: civil_offset(reading),
        }
    }

    /// Whether the civil clock was set between the last reading and this one.
    fn was_set(&self, reading: SessionClockReading) -> bool {
        civil_offset(reading).abs_diff(self.offset) >= CLOCK_SET
    }

    /// `reading`, with the civil clock that an anchor records.
    pub fn record(&mut self, reading: SessionClockReading) -> SessionClockReading {
        if self.was_set(reading) {
            self.behind = 0;
        }
        self.offset = civil_offset(reading);
        SessionClockReading {
            civil: reading.civil.saturating_add(self.behind),
            ..reading
        }
    }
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
    fn hardware_agrees(&self, civil: u64) -> bool {
        let Ok(clocks) = std::fs::read_dir("/sys/class/rtc") else {
            return false;
        };
        clocks.flatten().any(|clock| {
            std::fs::read_to_string(clock.path().join("since_epoch"))
                .ok()
                .and_then(|seconds| seconds.trim().parse::<u64>().ok())
                .and_then(|seconds| seconds.checked_mul(NANOS_PER_SECOND))
                .is_some_and(|hardware| hardware.abs_diff(civil) <= 2 * NANOS_PER_SECOND)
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

fn tick_from_parts(seconds: i64, nanoseconds: i64) -> Result<u64, TimeError> {
    let seconds = u64::try_from(seconds).map_err(|_| TimeError::InvalidReading)?;
    let nanoseconds = u64::try_from(nanoseconds).map_err(|_| TimeError::InvalidReading)?;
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

    /// A machine that restarts: its monotonic clock is a new one, up for two
    /// seconds. Its civil clock is `civil` until it is set, after `set`
    /// seconds more, to `right`.
    struct Restarted {
        civil: u64,
        set: Option<(u64, u64)>,
        synchronized: bool,
        hardware: Option<u64>,
        looked: std::sync::atomic::AtomicU64,
    }
    impl Restarted {
        fn at(civil: u64) -> Self {
            Self {
                civil,
                set: None,
                synchronized: false,
                hardware: None,
                looked: std::sync::atomic::AtomicU64::new(0),
            }
        }

        /// The clocks when the store opens with `ANCHOR`, and how many
        /// seconds the start waited for them.
        fn opens(self, uptime: u64) -> (SessionClockReading, CivilClock, u64) {
            let mut waited = 0;
            let start = start_reading(&self, Some(ANCHOR), Duration::from_secs(uptime), || {
                waited += 1;
                true
            });
            let (reading, civil) = start.unwrap().expect("nothing stops the start");
            (reading, civil, waited)
        }
    }
    impl SessionClock for Restarted {
        fn read(&self) -> Result<SessionClockReading, TimeError> {
            let passed = self
                .looked
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let civil = match self.set {
                Some((after, right)) if passed >= after => right,
                _ => self.civil,
            };
            Ok(SessionClockReading {
                domain: [2; 32],
                tick: (2 + passed) * SECOND,
                civil: civil + passed * SECOND,
            })
        }

        fn synchronized(&self) -> bool {
            self.synchronized
        }

        fn hardware_agrees(&self, civil: u64) -> bool {
            self.hardware == Some(civil)
        }
    }

    /// What the store holds: an anchor of another run, at ten hours.
    const ANCHOR: SessionClockAnchor = SessionClockAnchor {
        reading: SessionClockReading {
            domain: [1; 32],
            tick: 5 * SECOND,
            civil: 10 * HOUR,
        },
        logical: 0,
    };

    #[test]
    fn the_start_waits_until_the_civil_clock_is_known_to_be_set() {
        // Nothing says it is right: the start waits for the uptime, and zero
        // waits for nothing.
        assert_eq!(Restarted::at(11 * HOUR).opens(60).2, 58);
        assert_eq!(Restarted::at(11 * HOUR).opens(0).2, 0);
        // It is set while the start waits.
        let mut machine = Restarted::at(0);
        machine.set = Some((3, 11 * HOUR));
        let (reading, _, waited) = machine.opens(60);
        assert_eq!((reading.civil, waited), (11 * HOUR + 3 * SECOND, 3));
        // A time server set it already, even to an earlier time.
        let mut machine = Restarted::at(9 * HOUR);
        machine.synchronized = true;
        let (reading, _, waited) = machine.opens(60);
        assert_eq!((reading.civil, waited), (9 * HOUR, 0));
        // The hardware clock went on, with a battery or without one.
        for (hour, expected) in [(11, 0), (9, 58)] {
            let mut machine = Restarted::at(hour * HOUR);
            machine.hardware = Some(hour * HOUR);
            assert_eq!(machine.opens(60).2, expected);
        }
    }

    #[test]
    fn a_first_start_and_one_on_the_same_clock_do_not_wait() {
        let never = || -> bool { panic!("nothing to wait for") };
        let started = |clock: &dyn SessionClock, anchor| {
            let start = start_reading(clock, anchor, CLOCK_TIMEOUT, never);
            start.unwrap().unwrap().0
        };
        assert_eq!(started(&Restarted::at(0), None).civil, 0);
        let same = SessionClockReading {
            tick: 6 * SECOND,
            civil: 0,
            ..ANCHOR.reading
        };
        assert_eq!(started(&testing::FakeClock::new(same), Some(ANCHOR)), same);
    }

    #[test]
    fn a_stop_ends_the_wait() {
        let start = start_reading(&Restarted::at(0), Some(ANCHOR), CLOCK_TIMEOUT, || false);
        assert_eq!(start, Ok(None));
    }

    /// The anchors of a run whose civil clock is behind go on from that of
    /// its start, until the clock is set: the next start would else count the
    /// difference as a stop.
    #[test]
    fn a_civil_clock_that_was_not_set_goes_on_from_the_anchor() {
        let (start, mut civil, _) = Restarted::at(0).opens(0);
        assert_eq!(start.civil, 10 * HOUR);
        let later = |seconds: u64, civil| SessionClockReading {
            tick: start.tick + seconds * SECOND,
            civil,
            ..start
        };
        // Slewed by less than half a second between two readings.
        for (seconds, drift) in [(30, 0), (60, SECOND / 3), (90, SECOND * 2 / 3)] {
            let read = civil.record(later(seconds, seconds * SECOND + drift));
            assert_eq!(read.civil, 10 * HOUR + seconds * SECOND + drift);
        }
        for seconds in [120, 150] {
            let right = 9 * HOUR + seconds * SECOND;
            assert_eq!(civil.record(later(seconds, right)).civil, right);
        }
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
