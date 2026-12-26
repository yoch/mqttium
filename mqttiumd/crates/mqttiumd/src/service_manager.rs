//! What the broker tells the service manager that started it: that it is
//! ready, that it stops, that a long start or a long stop still advances,
//! and, if the manager asks for it, that a broker that serves is alive.
//!
//! The protocol is systemd's notification (`sd_notify`, a unit of
//! `Type=notify`): one datagram per message to the socket `NOTIFY_SOCKET`
//! names. Without that variable nothing is sent. A message that cannot be
//! sent is lost: the broker's work never depends on it.

use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::net::{SocketAddr, UnixDatagram};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use mqttiumd_store_api::progress::Progress;

/// The shortest time between two extensions: steps can be thousands a
/// second.
const EXTENSION_INTERVAL: Duration = Duration::from_secs(1);

/// What an extension allows beyond the time the broker waits for itself: it
/// gives up first and says why, and the interval between two extensions is
/// covered.
const EXTENSION_MARGIN: Duration = Duration::from_secs(5);

/// The manager of this process, or none.
#[derive(Clone, Debug, Default)]
pub struct ServiceManager(Option<Arc<Manager>>);

#[derive(Debug)]
struct Manager {
    socket: UnixDatagram,
    address: SocketAddr,
    extended: Mutex<Option<(Instant, Duration)>>,
    /// The time after which it ends a broker that serves and does not say
    /// that it is alive.
    watchdog: Option<Duration>,
    /// When it is told next that the broker is alive.
    alive: Mutex<Option<Instant>>,
}

impl ServiceManager {
    /// The manager `NOTIFY_SOCKET` names: for the program that owns its
    /// process. A program that embeds the broker speaks for itself.
    #[must_use]
    pub fn of_this_process() -> Self {
        let given = |name| std::env::var(name).ok();
        let watchdog = watchdog(
            given("WATCHDOG_USEC").as_deref(),
            given("WATCHDOG_PID").as_deref(),
            std::process::id(),
        );
        std::env::var_os("NOTIFY_SOCKET")
            .map_or_else(Self::default, |name| Self::at(&name, watchdog))
    }

    /// The manager listening at `name`: a path, or `@` and the name of an
    /// abstract socket. None if there is no such address. It ends a broker
    /// that serves and is silent for `watchdog`.
    #[must_use]
    pub fn at(name: &OsStr, watchdog: Option<Duration>) -> Self {
        let connected = || {
            let address = match name.as_bytes() {
                #[cfg(target_os = "linux")]
                [b'@', abstract_name @ ..] => {
                    use std::os::linux::net::SocketAddrExt;
                    SocketAddr::from_abstract_name(abstract_name)
                }
                _ => SocketAddr::from_pathname(name),
            }?;
            let socket = UnixDatagram::unbound()?;
            // A manager that does not read never holds the broker.
            socket.set_nonblocking(true)?;
            std::io::Result::Ok(Manager {
                socket,
                address,
                extended: Mutex::new(None),
                watchdog,
                alive: Mutex::new(None),
            })
        };
        Self(connected().ok().map(Arc::new))
    }

    /// The start is over: clients are served.
    pub(crate) fn ready(&self) {
        self.send("READY=1");
    }

    /// The broker serves at `now`: said twice in the time that the watchdog
    /// waits, however often this is called. The instant of the next call
    /// that says it; none if there is no watchdog. Neither a start nor a
    /// stop needs it: systemd counts from the readiness to the stop.
    pub(crate) fn alive(&self, now: Instant) -> Option<Instant> {
        let manager = self.0.as_ref()?;
        let every = manager.watchdog? / 2;
        let mut next = manager.alive.lock().unwrap_or_else(PoisonError::into_inner);
        if next.is_none_or(|next| now >= next) {
            self.send("WATCHDOG=1");
            *next = Some(now + every);
        }
        *next
    }

    /// A long work of the thread that says that the broker is alive: each of
    /// its steps says it, and the work gives up once `stop` is set.
    pub(crate) fn working(&self, stop: Arc<AtomicBool>) -> Progress {
        if self.0.as_ref().is_none_or(|told| told.watchdog.is_none()) {
            return Progress::until(stop);
        }
        let manager = self.clone();
        Progress::telling(stop, move || {
            manager.alive(crate::mono::now());
        })
    }

    /// The stop begins.
    pub(crate) fn stopping(&self) {
        self.send("STOPPING=1");
    }

    /// The start or the stop advanced: the broker waits for its next step
    /// for at most `bound`, and the manager a little longer.
    pub(crate) fn extend(&self, bound: Duration) {
        let Some(manager) = &self.0 else { return };
        let now = Instant::now();
        let mut extended = manager
            .extended
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        // One a while, unless this one lasts longer: a phase of a second must
        // not hide the minute the next one is given.
        if extended.is_some_and(|(last, told)| {
            now.duration_since(last) < EXTENSION_INTERVAL && bound <= told
        }) {
            return;
        }
        *extended = Some((now, bound));
        drop(extended);
        let within = bound.saturating_add(EXTENSION_MARGIN);
        self.send(&format!("EXTEND_TIMEOUT_USEC={}", within.as_micros()));
    }

    fn send(&self, message: &str) {
        if let Some(manager) = &self.0 {
            let _ = manager
                .socket
                .send_to_addr(message.as_bytes(), &manager.address);
        }
    }
}

/// The watchdog's time, in the microseconds of `WATCHDOG_USEC`, if it is for
/// this process, `me`: `WATCHDOG_PID` names another one when the variables
/// were inherited.
fn watchdog(microseconds: Option<&str>, pid: Option<&str>, me: u32) -> Option<Duration> {
    if pid.is_some_and(|pid| pid.parse() != Ok(me)) {
        return None;
    }
    let microseconds = microseconds?.parse::<u64>().ok()?;
    (microseconds > 1).then(|| Duration::from_micros(microseconds))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn received(socket: &UnixDatagram) -> Vec<String> {
        socket.set_nonblocking(true).unwrap();
        let mut messages = Vec::new();
        let mut buffer = [0; 256];
        while let Ok(length) = socket.recv(&mut buffer) {
            messages.push(String::from_utf8(buffer[..length].to_vec()).unwrap());
        }
        messages
    }

    fn says_everything_once(manager: &ServiceManager, listening: &UnixDatagram) {
        manager.ready();
        manager.stopping();
        // Many steps at once are one extension.
        for _ in 0..100 {
            manager.extend(Duration::from_secs(60));
        }
        assert_eq!(
            received(listening),
            ["READY=1", "STOPPING=1", "EXTEND_TIMEOUT_USEC=65000000"]
        );
    }

    #[test]
    fn a_manager_is_told_at_a_path() {
        let path = std::env::temp_dir().join(format!("mqttiumd-notify-{}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let listening = UnixDatagram::bind(&path).unwrap();
        says_everything_once(&ServiceManager::at(path.as_os_str(), None), &listening);
        std::fs::remove_file(&path).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_manager_is_told_at_an_abstract_name() {
        use std::os::linux::net::SocketAddrExt;
        let name = format!("mqttiumd-notify-{}", std::process::id());
        let address = SocketAddr::from_abstract_name(name.as_bytes()).unwrap();
        let listening = UnixDatagram::bind_addr(&address).unwrap();
        let manager = ServiceManager::at(OsStr::new(&format!("@{name}")), None);
        says_everything_once(&manager, &listening);
    }

    /// A phase of a second, then one of a minute, begun at once: the manager
    /// must not go on counting from the first.
    #[test]
    fn a_longer_extension_is_told_at_once() {
        let path = std::env::temp_dir().join(format!("mqttiumd-longer-{}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let listening = UnixDatagram::bind(&path).unwrap();
        let manager = ServiceManager::at(path.as_os_str(), None);
        for seconds in [1, 60, 60, 1] {
            manager.extend(Duration::from_secs(seconds));
        }
        std::fs::remove_file(&path).unwrap();
        assert_eq!(
            received(&listening),
            [
                "EXTEND_TIMEOUT_USEC=6000000",
                "EXTEND_TIMEOUT_USEC=65000000"
            ]
        );
    }

    /// The word is repeated at half of the watchdog's time, whether the loop
    /// or a step of a long work says it first.
    #[test]
    fn a_watchdog_hears_twice_in_its_time() {
        let path = std::env::temp_dir().join(format!("mqttiumd-watchdog-{}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let listening = UnixDatagram::bind(&path).unwrap();
        let every = Duration::from_secs(5);
        let manager = ServiceManager::at(path.as_os_str(), Some(2 * every));
        let clock = crate::mono::Frozen::at(Instant::now());
        let start = clock.now();
        assert_eq!(manager.alive(start), Some(start + every));
        assert_eq!(received(&listening), ["WATCHDOG=1"]);
        let work = manager.working(Arc::default());
        clock.advance(every - Duration::from_millis(1));
        assert!(work.watch(mqttiumd_store_api::progress::advance));
        assert_eq!(received(&listening), [""; 0], "said early");
        clock.advance(Duration::from_millis(1));
        assert!(work.watch(mqttiumd_store_api::progress::advance));
        assert_eq!(manager.alive(clock.now()), Some(start + 2 * every));
        assert_eq!(received(&listening), ["WATCHDOG=1"], "once for both");
        let without = ServiceManager::at(path.as_os_str(), None);
        std::fs::remove_file(&path).unwrap();
        assert_eq!(without.alive(clock.now()), None);
        assert_eq!(received(&listening), [""; 0]);
    }

    #[test]
    fn the_watchdog_is_the_one_of_this_process() {
        let ten = Some(Duration::from_secs(10));
        assert_eq!(watchdog(Some("10000000"), None, 7), ten);
        assert_eq!(watchdog(Some("10000000"), Some("7"), 7), ten);
        for (time, pid) in [
            (None, None),
            (Some("10000000"), Some("8")),
            (Some("0"), None),
            (Some("ten"), None),
        ] {
            assert_eq!(watchdog(time, pid, 7), None, "{time:?} {pid:?}");
        }
    }

    #[test]
    fn nobody_listening_changes_nothing() {
        for manager in [
            ServiceManager::default(),
            ServiceManager::at(OsStr::new("/nowhere/notify"), Some(Duration::from_secs(1))),
            ServiceManager::at(OsStr::new(""), None),
        ] {
            manager.ready();
            manager.alive(Instant::now());
            manager.extend(Duration::ZERO);
            manager.stopping();
        }
    }
}
