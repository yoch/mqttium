//! The operator settings of the common `mosquitto.conf` directives that the
//! runtime applies: Mosquitto's defaults unless a directive sets them.
use std::path::PathBuf;
use std::time::Duration;

/// Mosquitto's default `max_queued_messages`.
pub const DEFAULT_MAX_QUEUED_MESSAGES: u32 = 1_000;
/// Mosquitto's default `max_inflight_messages`: the outgoing window of an
/// MQTT 3.1.1 client.
pub const DEFAULT_INFLIGHT_311: u16 = 20;
/// The outgoing window the broker allows any connection (a v5 client's
/// Receive Maximum above it is reduced to it).
pub const MAX_OUTGOING_WINDOW: u16 = mqttiumd_core::owner::MAX_OUTGOING_WINDOW;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Settings {
    /// `max_inflight_messages`: the outgoing window of an MQTT 3.1.1
    /// client (`0` in the file: the broker's own maximum). A v5 client's
    /// own Receive Maximum is its outgoing window, as in Mosquitto.
    pub inflight_311: u16,
    /// `max_queued_messages`: QoS 1/2 messages a session may queue beyond
    /// those in flight; 0: no bound.
    pub max_queued_messages: u32,
    /// `message_size_limit`: the largest payload a PUBLISH may carry;
    /// above it the message is answered and dropped. Not announced.
    pub message_size_limit: Option<u32>,
    /// `connection_messages`: whether connections are journalled.
    pub connection_messages: bool,
    /// `pid_file`: written after the privilege drop, removed at exit.
    pub pid_file: Option<PathBuf>,
    /// A Mosquitto database found where the configuration places it: never
    /// opened; the start-up report and the journal say it was not read.
    pub mosquitto_db: Option<PathBuf>,
    /// The start-up report's warnings, which the journal records too.
    pub startup_warnings: StartupWarnings,
    /// `max_packet_size`: the Maximum Packet Size announced in CONNACK, at
    /// most the broker's own ceiling; `None`: the ceiling.
    pub max_packet_size: Option<u32>,
    /// `check_retain_source`: a retained message is served only while its
    /// producer may still write it.
    pub check_retain_source: bool,
    /// `mqttiumd_events_max_bytes`: the size of the event journal's file
    /// before it rotates to `.previous`.
    pub events_max_bytes: u64,
    /// `mqttiumd_log_checkpoint_bytes`: the size of a `log` store's log
    /// before a checkpoint compacts it.
    pub log_checkpoint_bytes: u64,
    /// The time bounds of the run (`mqttiumd_*_timeout`).
    pub bounds: Bounds,
    /// `mqttiumd_tls_max_handshakes`: TLS handshakes in progress at once;
    /// the next transports wait in the listener's backlog.
    pub tls_max_handshakes: usize,
    /// `mqttiumd_tls_chain_certificates` and
    /// `mqttiumd_tls_certificate_bytes`: the bounds of a client's chain.
    pub client_chain: crate::security::ClientChain,
}

/// The start-up report's warnings. Not a setting: two settings compare
/// equal whatever their warnings, so that a reload names a changed
/// setting, never a changed warning.
#[derive(Clone, Debug, Default)]
pub struct StartupWarnings(pub Vec<String>);

impl PartialEq for StartupWarnings {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for StartupWarnings {}

impl Default for Settings {
    fn default() -> Self {
        Self {
            inflight_311: DEFAULT_INFLIGHT_311,
            max_queued_messages: DEFAULT_MAX_QUEUED_MESSAGES,
            message_size_limit: None,
            connection_messages: true,
            pid_file: None,
            mosquitto_db: None,
            startup_warnings: StartupWarnings::default(),
            max_packet_size: None,
            check_retain_source: true,
            events_max_bytes: crate::events::MAX_LOG as u64,
            log_checkpoint_bytes: mqttiumd_store_volatile::log::DEFAULT_CHECKPOINT_BYTES,
            bounds: Bounds::DEFAULT,
            tls_max_handshakes: crate::security::MAX_UNAUTHENTICATED,
            client_chain: crate::security::ClientChain::DEFAULT,
        }
    }
}

/// The time bounds of the run that native settings open, each defaulting
/// to the value this version fixed before.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Bounds {
    /// How long the coordinator waits for the writer's start-up (its store
    /// opened and its epoch written) before `startup_deadline`.
    pub startup: Duration,
    /// How long the coordinator waits for the writer to stop before it
    /// reports the stop incomplete (`writer_deadline`).
    pub stop: Duration,
    /// The time a connection has from its acceptance to its CONNACK.
    pub connect: Duration,
    /// How long a packet may wait for a credit while the broker returns
    /// none before its connection is closed with `input_capacity`.
    pub credit: Duration,
    /// The time a TLS handshake may take.
    pub tls_handshake: Duration,
    /// The time a peer may take to finish a packet it started, once no
    /// more of its bytes are there to read.
    pub partial_packet: Duration,
}

impl Bounds {
    pub const DEFAULT: Self = Self {
        startup: crate::runtime::STARTUP_BOUND,
        stop: crate::runtime::WRITER_STOP_BUDGET_DEFAULT,
        connect: crate::runtime::CONNECT_DEADLINE,
        credit: crate::runtime::CAPACITY_WAIT,
        tls_handshake: crate::security::HANDSHAKE_TIMEOUT,
        partial_packet: crate::net::PARTIAL_PACKET_TIMEOUT,
    };
}

impl Default for Bounds {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// A native setting (`mqttiumd_*`) that opens a value this version fixed
/// before: its default is that value, and a value outside its bounds
/// refuses the configuration.
pub struct Native {
    pub directive: &'static str,
    pub min: u64,
    pub max: u64,
    pub unit: &'static str,
    /// What the setting bounds, for the `check-config` row.
    pub bounds: &'static str,
    pub set: fn(&mut Settings, u64),
    pub get: fn(&Settings) -> u64,
}

/// The native settings with explicit bounds.
pub const NATIVE: &[Native] = &[
    Native {
        directive: "mqttiumd_events_max_bytes",
        min: 1 << 20,
        max: 1 << 30,
        unit: "bytes",
        bounds: "event journal file size before rotation to `.previous`",
        set: |settings, value| settings.events_max_bytes = value,
        get: |settings| settings.events_max_bytes,
    },
    Native {
        directive: "mqttiumd_log_checkpoint_bytes",
        min: 16 << 20,
        max: 1 << 30,
        unit: "bytes",
        bounds: "log size before a checkpoint (`mqttiumd_storage_mode log`)",
        set: |settings, value| settings.log_checkpoint_bytes = value,
        get: |settings| settings.log_checkpoint_bytes,
    },
    Native {
        directive: "mqttiumd_startup_timeout",
        min: 10,
        max: 600,
        unit: "seconds",
        bounds: "wait for the store to open and the broker epoch to be written before `startup_deadline`",
        set: |settings, value| settings.bounds.startup = Duration::from_secs(value),
        get: |settings| settings.bounds.startup.as_secs(),
    },
    Native {
        directive: "mqttiumd_stop_timeout",
        min: 5,
        max: 600,
        unit: "seconds",
        bounds: "wait for the store to stop before `shutdown_incomplete`",
        set: |settings, value| settings.bounds.stop = Duration::from_secs(value),
        get: |settings| settings.bounds.stop.as_secs(),
    },
    Native {
        directive: "mqttiumd_connect_timeout",
        min: 1,
        max: 60,
        unit: "seconds",
        bounds: "time from a connection's acceptance to its CONNACK before it is closed",
        set: |settings, value| settings.bounds.connect = Duration::from_secs(value),
        get: |settings| settings.bounds.connect.as_secs(),
    },
    Native {
        directive: "mqttiumd_credit_timeout",
        min: 1,
        max: 60,
        unit: "seconds",
        bounds: "wait of a packet for a credit, the broker returning none, before `input_capacity` closes its connection",
        set: |settings, value| settings.bounds.credit = Duration::from_secs(value),
        get: |settings| settings.bounds.credit.as_secs(),
    },
    Native {
        directive: "mqttiumd_partial_packet_timeout",
        min: 1,
        max: 120,
        unit: "seconds",
        bounds: "time a peer may take to finish a packet it started before `partial_packet_timeout` closes its connection",
        set: |settings, value| settings.bounds.partial_packet = Duration::from_secs(value),
        get: |settings| settings.bounds.partial_packet.as_secs(),
    },
    Native {
        directive: "mqttiumd_tls_handshake_timeout",
        min: 1,
        max: 30,
        unit: "seconds",
        bounds: "time a TLS handshake may take before `tls_handshake_deadline` closes it",
        set: |settings, value| settings.bounds.tls_handshake = Duration::from_secs(value),
        get: |settings| settings.bounds.tls_handshake.as_secs(),
    },
    Native {
        directive: "mqttiumd_tls_max_handshakes",
        min: 8,
        max: 1_024,
        unit: "handshakes",
        bounds: "TLS handshakes in progress at once (the next connections wait in the listener's backlog)",
        set: |settings, value| {
            settings.tls_max_handshakes = usize::try_from(value).unwrap_or(usize::MAX);
        },
        get: |settings| settings.tls_max_handshakes as u64,
    },
    Native {
        directive: "mqttiumd_tls_chain_certificates",
        min: 4,
        max: 10,
        unit: "certificates",
        bounds: "certificates of a client's chain, its leaf included (32,768 bytes in all)",
        set: |settings, value| {
            settings.client_chain.certificates = usize::try_from(value).unwrap_or(usize::MAX);
        },
        get: |settings| settings.client_chain.certificates as u64,
    },
    Native {
        directive: "mqttiumd_tls_certificate_bytes",
        min: 8_192,
        max: 16_384,
        unit: "bytes",
        bounds: "size of each certificate of a client's chain (32,768 bytes in all)",
        set: |settings, value| {
            settings.client_chain.certificate_bytes = usize::try_from(value).unwrap_or(usize::MAX);
        },
        get: |settings| settings.client_chain.certificate_bytes as u64,
    },
];

/// The native setting named `directive`, if any.
#[must_use]
pub fn native(directive: &str) -> Option<&'static Native> {
    NATIVE.iter().find(|native| native.directive == directive)
}

impl Settings {
    /// What the runtime applies on its data path.
    #[must_use]
    pub fn applied(&self) -> Applied {
        Applied {
            inflight_311: self.inflight_311,
            max_queued_messages: self.max_queued_messages,
            message_size_limit: self.message_size_limit,
            connection_messages: self.connection_messages,
            max_packet_size: self.max_packet_size,
            bounds: self.bounds,
            tls_max_handshakes: self.tls_max_handshakes,
            client_chain: self.client_chain,
        }
    }
}

/// The settings the runtime applies on its data path, carried by its
/// `Limits`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Applied {
    pub inflight_311: u16,
    pub max_queued_messages: u32,
    pub message_size_limit: Option<u32>,
    pub connection_messages: bool,
    /// `max_packet_size`: the Maximum Packet Size announced to MQTT 5
    /// clients and applied to what they send; `None`: the broker's own.
    pub max_packet_size: Option<u32>,
    pub bounds: Bounds,
    pub tls_max_handshakes: usize,
    pub client_chain: crate::security::ClientChain,
}

impl Applied {
    /// Mosquitto's defaults.
    pub const DEFAULT: Self = Self {
        inflight_311: DEFAULT_INFLIGHT_311,
        max_queued_messages: DEFAULT_MAX_QUEUED_MESSAGES,
        message_size_limit: None,
        connection_messages: true,
        max_packet_size: None,
        bounds: Bounds::DEFAULT,
        tls_max_handshakes: crate::security::MAX_UNAUTHENTICATED,
        client_chain: crate::security::ClientChain::DEFAULT,
    };

    /// Whether a packet of `size` bytes on the wire is refused: above the
    /// announced Maximum Packet Size for an MQTT 5 client (MQTT-3.2.2-15),
    /// and for any client once `max_packet_size` is set (as Mosquitto).
    #[must_use]
    pub const fn packet_too_large(&self, v5: bool, size: usize) -> bool {
        (v5 || self.max_packet_size.is_some()) && size > self.announced_packet_bytes() as usize
    }

    /// The Maximum Packet Size announced in an MQTT 5 CONNACK: every later
    /// packet of the client larger than it is refused (MQTT-3.2.2-15).
    #[must_use]
    pub const fn announced_packet_bytes(&self) -> u32 {
        match self.max_packet_size {
            Some(n) => n,
            None => crate::codec::ANNOUNCED_PACKET_BYTES,
        }
    }

    /// The outgoing window of a connection whose CONNECT gave
    /// `receive_maximum` (MQTT 5) or none (`None`, MQTT 3.1.1).
    #[must_use]
    pub fn outgoing_window(&self, receive_maximum: Option<u16>) -> u16 {
        let window = match receive_maximum {
            Some(maximum) => maximum,
            None if self.inflight_311 == 0 => MAX_OUTGOING_WINDOW,
            None => self.inflight_311,
        };
        window.clamp(1, MAX_OUTGOING_WINDOW)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    /// A fresh directory for one test.
    fn directory(name: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("mqttiumd-settings-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// The settings of a configuration file of `lines`, and its report.
    fn configured(dir: &Path, lines: &str) -> (crate::config::ConfigReport, Option<Settings>) {
        let conf = dir.join("mosquitto.conf");
        std::fs::write(
            &conf,
            format!("listener 1884 127.0.0.1\nallow_anonymous true\n{lines}"),
        )
        .unwrap();
        let (report, parsed) = crate::config::check_file(&conf).unwrap();
        (report, parsed.map(|parsed| parsed.settings))
    }

    /// Every native setting defaults within its bounds, and a value outside
    /// them refuses the configuration with a reason naming the setting and
    /// the bounds.
    #[test]
    fn native_settings_refuse_a_value_outside_their_bounds() {
        let dir = directory("native-bounds");
        let defaults = Settings::default();
        for native in NATIVE {
            let default = (native.get)(&defaults);
            assert!(
                (native.min..=native.max).contains(&default),
                "{} defaults outside its bounds",
                native.directive
            );
            for value in [native.min, native.max] {
                let (report, settings) =
                    configured(&dir, &format!("{} {value}\n", native.directive));
                assert!(report.ok, "{}: {:?}", native.directive, report.errors);
                assert_eq!((native.get)(&settings.unwrap()), value);
            }
            let outside = [native.min.checked_sub(1), native.max.checked_add(1)];
            for value in outside.into_iter().flatten() {
                let (report, settings) =
                    configured(&dir, &format!("{} {value}\n", native.directive));
                assert!(
                    !report.ok && settings.is_none(),
                    "{} {value}",
                    native.directive
                );
                let expected = format!(
                    "{} expects {}..={} {}",
                    native.directive, native.min, native.max, native.unit
                );
                assert!(
                    report.reports.iter().any(|row| row.reason == expected),
                    "{} {value}: {:?}",
                    native.directive,
                    report.reports
                );
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `mqttiumd_log_checkpoint_bytes` is the threshold of the `log` store
    /// the writer opens.
    #[test]
    fn log_checkpoint_bytes_is_the_threshold_of_the_log_store() {
        let dir = directory("log-checkpoint-bytes");
        let (_, settings) = configured(&dir, "mqttiumd_log_checkpoint_bytes 16777216\n");
        let bytes = settings.unwrap().log_checkpoint_bytes;
        assert_eq!(bytes, 16 << 20);
        let events =
            crate::events::Events::open_at(&dir.join("events.jsonl"), crate::events::Level::Audit)
                .unwrap();
        let (writer, start) = crate::writer::Writer::stepped(
            dir.join("store.sqlite"),
            events,
            crate::writer::Hooks::default(),
            std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
            std::sync::Arc::new(crate::session_time::SystemClock::new().unwrap()),
            None,
            false,
            crate::writer::StorageMode::Log,
            0,
        )
        .unwrap();
        let writer_loop = start
            .with_log_checkpoint_bytes(bytes)
            .boot()
            .expect("the store opens");
        writer.boot.try_recv().unwrap().unwrap();
        assert_eq!(writer_loop.log_checkpoint_bytes_for_test(), Some(16 << 20));
        drop(writer_loop);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A reload that changes a native setting names it in its
    /// `restart_required` record, each by its directive.
    #[test]
    fn a_reload_names_each_changed_native_setting() {
        let dir = directory("native-reload");
        let parsed = |lines: &str| {
            let conf = dir.join("mosquitto.conf");
            std::fs::write(
                &conf,
                format!("listener 1884 127.0.0.1\nallow_anonymous true\n{lines}"),
            )
            .unwrap();
            crate::config::check_file(&conf).unwrap().1.unwrap()
        };
        let old = parsed("");
        for native in NATIVE {
            let value = if (native.get)(&Settings::default()) == native.max {
                native.min
            } else {
                native.max
            };
            let new = parsed(&format!("{} {value}\n", native.directive));
            assert_eq!(
                crate::runtime::reload::restart_required(&old, &new),
                vec![native.directive]
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `mqttiumd_events_max_bytes` rotates the journal's file at its value.
    #[test]
    fn events_max_bytes_rotates_the_journal_at_its_value() {
        let dir = directory("events-max-bytes");
        let (_, settings) = configured(&dir, "mqttiumd_events_max_bytes 1048576\n");
        let max_bytes = usize::try_from(settings.unwrap().events_max_bytes).unwrap();
        assert_eq!(max_bytes, 1 << 20);
        let path = dir.join("events.jsonl");
        let journal = crate::events::Journal {
            file: Some(path.clone()),
            max_bytes,
            ..crate::events::Journal::default()
        };
        let events = crate::events::Events::start(&journal, crate::events::Level::Audit).unwrap();
        let text = "x".repeat(1_000);
        for _ in 0..1_500 {
            events
                .emit(
                    "starting",
                    serde_json::json!({ "details": { "text": text } }),
                )
                .unwrap();
        }
        let previous = dir.join("events.jsonl.previous");
        assert!(previous.is_file(), "the journal rotated");
        for file in [&path, &previous] {
            assert!(std::fs::metadata(file).unwrap().len() <= 1 << 20);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `max_inflight_messages` is the window of MQTT 3.1.1 clients only; a
    /// v5 client's Receive Maximum is its own, bounded by the broker's.
    #[test]
    fn max_inflight_messages_sets_the_outgoing_window_of_311_clients() {
        let default = Settings::default().applied();
        assert_eq!(default.outgoing_window(None), 20);
        assert_eq!(default.outgoing_window(Some(65_535)), MAX_OUTGOING_WINDOW);
        assert_eq!(default.outgoing_window(Some(2)), 2);
        let five = Settings {
            inflight_311: 5,
            ..Settings::default()
        }
        .applied();
        assert_eq!(five.outgoing_window(None), 5);
        assert_eq!(five.outgoing_window(Some(50)), 50);
        let unbounded = Settings {
            inflight_311: 0,
            ..Settings::default()
        }
        .applied();
        assert_eq!(unbounded.outgoing_window(None), MAX_OUTGOING_WINDOW);
    }
}
