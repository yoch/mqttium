//! What the broker tells the service manager that started it: that it is
//! ready, that it stops, and that a long start or a long stop still
//! advances.
//!
//! The protocol is systemd's notification (`sd_notify`, a unit of
//! `Type=notify`): one datagram per message to the socket `NOTIFY_SOCKET`
//! names. Without that variable nothing is sent. A message that cannot be
//! sent is lost: the broker's work never depends on it.

use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::net::{SocketAddr, UnixDatagram};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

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
}

impl ServiceManager {
    /// The manager `NOTIFY_SOCKET` names: for the program that owns its
    /// process. A program that embeds the broker speaks for itself.
    #[must_use]
    pub fn of_this_process() -> Self {
        std::env::var_os("NOTIFY_SOCKET").map_or_else(Self::default, |name| Self::at(&name))
    }

    /// The manager listening at `name`: a path, or `@` and the name of an
    /// abstract socket. None if there is no such address.
    #[must_use]
    pub fn at(name: &OsStr) -> Self {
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
            })
        };
        Self(connected().ok().map(Arc::new))
    }

    /// The start is over: clients are served.
    pub(crate) fn ready(&self) {
        self.send("READY=1");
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
        says_everything_once(&ServiceManager::at(path.as_os_str()), &listening);
        std::fs::remove_file(&path).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_manager_is_told_at_an_abstract_name() {
        use std::os::linux::net::SocketAddrExt;
        let name = format!("mqttiumd-notify-{}", std::process::id());
        let address = SocketAddr::from_abstract_name(name.as_bytes()).unwrap();
        let listening = UnixDatagram::bind_addr(&address).unwrap();
        let manager = ServiceManager::at(OsStr::new(&format!("@{name}")));
        says_everything_once(&manager, &listening);
    }

    /// A phase of a second, then one of a minute, begun at once: the manager
    /// must not go on counting from the first.
    #[test]
    fn a_longer_extension_is_told_at_once() {
        let path = std::env::temp_dir().join(format!("mqttiumd-longer-{}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let listening = UnixDatagram::bind(&path).unwrap();
        let manager = ServiceManager::at(path.as_os_str());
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

    #[test]
    fn nobody_listening_changes_nothing() {
        for manager in [
            ServiceManager::default(),
            ServiceManager::at(OsStr::new("/nowhere/notify")),
            ServiceManager::at(OsStr::new("")),
        ] {
            manager.ready();
            manager.extend(Duration::ZERO);
            manager.stopping();
        }
    }
}
