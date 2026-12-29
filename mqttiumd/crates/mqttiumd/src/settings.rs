//! The operator settings of the common `mosquitto.conf` directives that the
//! runtime applies: Mosquitto's defaults unless a directive sets them.
use std::path::PathBuf;
use std::time::Duration;

use mqttiumd_contract::session::SessionExpiry;

use crate::capacities::{Capacities, MAX_WINDOW, Written};
use crate::stored_memory::{SizeSetting, StorageMode};

/// Mosquitto's default `max_queued_messages`.
pub const DEFAULT_MAX_QUEUED_MESSAGES: u32 = 1_000;
/// Mosquitto's default `sys_interval`, in seconds.
pub const DEFAULT_SYS_INTERVAL: u16 = 10;
/// The longest ClientID without `mqttiumd_max_client_id_bytes`.
pub const DEFAULT_CLIENT_ID_BYTES: u16 = 1_024;
/// The longest topic name and filter without `mqttiumd_max_topic_bytes`.
pub const DEFAULT_TOPIC_BYTES: u16 = 1_024;

/// The default size of the journal file before it rotates
/// (`mqttiumd_events_max_bytes`).
pub const MAX_LOG: usize = 16 * 1024 * 1024;
/// The default room of the journal's queue, in bytes (`mqttiumd_events_queue_bytes`).
pub const QUEUE_BYTES: usize = 1 << 20;
/// The TLS handshakes in progress at once on a listener, by default
/// (`mqttiumd_tls_max_handshakes`).
pub const MAX_UNAUTHENTICATED: usize = 64;
/// The most bytes of one certificate of a chain, by default
/// (`mqttiumd_tls_certificate_bytes`).
pub const CERT_BYTES: usize = 8 * 1024;
/// The most certificates of a chain, by default
/// (`mqttiumd_tls_chain_certificates`).
pub const CHAIN_CERTS: usize = 4;
/// The most checks one source address may have queued or running, by default
/// (`mqttiumd_auth_per_source`).
pub const PER_SOURCE: u8 = 4;
/// How long the writer's boot (its store opened and its epoch written) may
/// complete no step before the coordinator refuses the start-up with
/// `startup_deadline`, and how long it waits for each answer after it (the
/// default of `mqttiumd_startup_timeout`).
pub(crate) const STARTUP_BOUND: Duration = Duration::from_secs(60);
/// How long a phase of the stop may complete no step before it is reported
/// incomplete (the default of `mqttiumd_stop_timeout`).
pub(crate) const STOP_BOUND: Duration = Duration::from_secs(60);
/// The CONNECT timeout: a connection's CONNECT must be received within it
/// of the acceptance, and what the broker does for a CONNECT it has taken,
/// up to the CONNACK, has the same budget from the take
/// (`Peer::connect_since`). A connection still pending past it is closed,
/// silently when no answer for its session open is known.
pub(crate) const CONNECT_DEADLINE: Duration = Duration::from_secs(3);
/// How long a packet may wait for a credit while the broker returns none
/// and applies no answer of the store, before its connection is closed
/// with `input_capacity` (the default of `mqttiumd_credit_timeout`,
/// independent of the partial-packet timeout).
pub(crate) const CAPACITY_WAIT: Duration = Duration::from_secs(60);
/// The default time of a TLS client for its first record, then for the end of
/// its handshake (`mqttiumd_tls_handshake_timeout`).
pub const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(2);
/// How long a packet in progress may wait without a byte arriving, unless
/// `mqttiumd_partial_packet_timeout` says otherwise: each byte that arrives
/// starts it again.
pub(crate) const PARTIAL_PACKET_TIMEOUT: Duration = Duration::from_secs(60);
/// How long a write may wait without the peer taking a byte, unless
/// `mqttiumd_write_timeout` says otherwise: each byte taken starts it again.
pub(crate) const WRITE_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Settings {
    /// What the run holds at most, as far as the configuration writes it.
    pub capacities: Written,
    /// `max_queued_messages`: the admission threshold of the per-session
    /// queue bound, `max_queued_messages + 2 x W` QoS 1/2 messages, W the
    /// outgoing window (0 while offline); not a hard maximum (a retained
    /// replay may take a session past it). 0: no bound.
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
    /// `mqttiumd_events_queue_bytes`: what waits for the event journal's
    /// file at most.
    pub events_queue_bytes: u64,
    /// `mqttiumd_log_checkpoint_bytes`: the size of the log of a store before a
    /// checkpoint; `None`: that of its mode (`log_checkpoint_bytes_in`).
    pub log_checkpoint_bytes: Option<u64>,
    /// `mqttiumd_stored_messages_limit`: what the stored messages may take
    /// of the memory, or of the file system of a `durable` store; `None`:
    /// 19% of the memory, 25% of the file system, or 256 MiB where the system
    /// does not tell its size.
    pub stored_messages_limit: Option<SizeSetting>,
    /// `mqttiumd_clean_session_messages_limit`: what the messages at QoS 1 and 2
    /// of the sessions that end with their connection may take of the memory;
    /// `None`: `CleanSessions::of` tells it.
    pub clean_session_messages_limit: Option<SizeSetting>,
    /// `mqttiumd_transit_messages_limit`: what the messages in transit may
    /// take of the memory; `None`: `Transit::of` tells it.
    pub transit_messages_limit: Option<SizeSetting>,
    /// `global_max_connections`: the connections of all the listeners; `None`:
    /// as many as sessions, if the open files and the memory allow it.
    pub max_connections: Option<u32>,
    /// The time bounds of the run (`mqttiumd_*_timeout`).
    pub bounds: Bounds,
    /// `mqttiumd_tls_max_handshakes`: TLS handshakes in progress at once on
    /// each TLS listener; the next clients wait, accepted, for a place.
    pub tls_max_handshakes: usize,
    /// `mqttiumd_tls_chain_certificates` and
    /// `mqttiumd_tls_certificate_bytes`: the bounds of a client's chain.
    pub client_chain: ClientChain,
    /// `mqttiumd_auth_per_source`: password checks one source address has
    /// in the pool at once; its next CONNECTs wait.
    pub auth_per_source: u8,
    /// `mqttiumd_max_client_id_bytes`: the longest ClientID of a CONNECT. A
    /// session stored under a longer one stays as it is.
    pub max_client_id_bytes: u16,
    /// `mqttiumd_max_topic_bytes`: the longest topic name of a PUBLISH and of
    /// a Will, and the longest filter of a SUBSCRIBE. What is stored with a
    /// longer one stays as it is.
    pub max_topic_bytes: u16,
    /// `persistent_client_expiration`: the longest a session outlives its
    /// connection, in seconds; `None`: as the client asked.
    pub persistent_client_expiration: Option<u32>,
    /// `max_keepalive`: the longest Keep Alive a client may use, in
    /// seconds; 0: any.
    pub max_keepalive: u16,
    /// `sys_interval`: the seconds between two readings of the broker's own
    /// topics (`$SYS`); 0: it has none.
    pub sys_interval: u16,
    /// `log_dest none`: the journal has no destination but those written
    /// after it, neither the file beside the store nor standard error.
    pub log_dest_none: bool,
    /// `log_type none`, or `-q`: no journal, whatever its destinations.
    pub log_type_none: bool,
    /// `log_timestamp`: every journal record carries `time`, the wall
    /// clock in RFC 3339 UTC; on by default, as in Mosquitto.
    pub log_timestamp: bool,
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
            capacities: Written::default(),
            max_queued_messages: DEFAULT_MAX_QUEUED_MESSAGES,
            message_size_limit: None,
            connection_messages: true,
            pid_file: None,
            mosquitto_db: None,
            startup_warnings: StartupWarnings::default(),
            max_packet_size: None,
            check_retain_source: true,
            events_max_bytes: MAX_LOG as u64,
            events_queue_bytes: QUEUE_BYTES as u64,
            log_checkpoint_bytes: None,
            stored_messages_limit: None,
            clean_session_messages_limit: None,
            transit_messages_limit: None,
            max_connections: None,
            bounds: Bounds::DEFAULT,
            tls_max_handshakes: MAX_UNAUTHENTICATED,
            client_chain: ClientChain::DEFAULT,
            auth_per_source: PER_SOURCE,
            max_client_id_bytes: DEFAULT_CLIENT_ID_BYTES,
            max_topic_bytes: DEFAULT_TOPIC_BYTES,
            persistent_client_expiration: None,
            max_keepalive: 0,
            sys_interval: DEFAULT_SYS_INTERVAL,
            log_dest_none: false,
            log_type_none: false,
            log_timestamp: true,
        }
    }
}

impl Settings {
    /// The size of the log of a store before a checkpoint. In `durable` mode the
    /// contents of the messages take as much of the memory until then.
    #[must_use]
    pub fn log_checkpoint_bytes_in(&self, mode: StorageMode) -> u64 {
        const DURABLE: u64 = 16 << 20;
        self.log_checkpoint_bytes.unwrap_or(match mode {
            StorageMode::Durable => DURABLE,
            StorageMode::Log | StorageMode::Volatile { .. } => {
                mqttiumd_store_volatile::log::DEFAULT_CHECKPOINT_BYTES
            }
        })
    }

    /// The refusal of a journal queue that holds more than a whole segment
    /// of the journal's file, or `None`: the file changes its segment once
    /// at most among the lines it is given together.
    #[must_use]
    pub fn events_queue_refusal(&self) -> Option<String> {
        (self.events_queue_bytes > self.events_max_bytes).then(|| {
            format!(
                "mqttiumd_events_queue_bytes {} must be at most mqttiumd_events_max_bytes {}",
                self.events_queue_bytes, self.events_max_bytes
            )
        })
    }
}

/// The bounds of a client's certificate chain: at most `certificates`
/// (the leaf included) of at most `certificate_bytes` each, and
/// `security::CHAIN_BYTES` in all (`mqttiumd_tls_chain_certificates`,
/// `mqttiumd_tls_certificate_bytes`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClientChain {
    pub certificates: usize,
    pub certificate_bytes: usize,
}

impl ClientChain {
    pub const DEFAULT: Self = Self {
        certificates: CHAIN_CERTS,
        certificate_bytes: CERT_BYTES,
    };
}

/// The time bounds of the run that native settings open.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Bounds {
    /// How long the start may complete no step before it is refused: the
    /// opening of the store (`startup_deadline`), then each answer the
    /// coordinator waits for: a recovery page, the queued counts, the
    /// collection of closed receipts, the access policy's reconciliation.
    pub startup: Duration,
    /// How long a phase of the stop may complete no step before it is
    /// reported incomplete and the next one begins (`runtime::stop`).
    pub stop: Duration,
    /// The time a connection has from its acceptance to the reception of
    /// its CONNECT, and then, from the instant the broker takes that
    /// CONNECT, the budget of what the broker does for it up to the
    /// CONNACK.
    pub connect: Duration,
    /// How long a packet may wait for a credit while the broker returns
    /// none before its connection is closed with `input_capacity`.
    pub credit: Duration,
    /// The time a TLS client may take to send its first record, then its
    /// handshake to end.
    pub tls_handshake: Duration,
    /// How long a packet a peer started may wait without a byte arriving.
    pub partial_packet: Duration,
    /// How long what the broker writes to a client may wait without the
    /// client taking a byte.
    pub write: Duration,
    /// What the start does about the civil clock of the machine.
    pub clock: crate::session_time::ClockStart,
}

impl Bounds {
    pub const DEFAULT: Self = Self {
        startup: STARTUP_BOUND,
        stop: STOP_BOUND,
        connect: CONNECT_DEADLINE,
        credit: CAPACITY_WAIT,
        tls_handshake: HANDSHAKE_TIMEOUT,
        partial_packet: PARTIAL_PACKET_TIMEOUT,
        write: WRITE_TIMEOUT,
        clock: crate::session_time::ClockStart::DEFAULT,
    };
}

impl Default for Bounds {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl Bounds {
    /// The refusal of a TLS handshake timeout not shorter than the CONNECT
    /// timeout on a broker with a TLS listener (`any_tls`), or `None`: the
    /// CONNECT deadline counts from the start of the handshake too, so it
    /// would close a handshake before the handshake's own timeout.
    /// `check-config` and the start call it.
    #[must_use]
    pub fn tls_handshake_refusal(&self, any_tls: bool) -> Option<String> {
        (any_tls && self.tls_handshake >= self.connect).then(|| {
            format!(
                "mqttiumd_tls_handshake_timeout {} s must be shorter than mqttiumd_connect_timeout {} s on a broker with a TLS listener: the CONNECT deadline counts from the start of the TLS handshake",
                self.tls_handshake.as_secs(),
                self.connect.as_secs()
            )
        })
    }
}

/// A setting that opens a value this version fixed before (`mqttiumd_*`, or
/// the directive of Mosquitto that means it): its default is that value, and
/// a value outside its bounds refuses the configuration.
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
        directive: "mqttiumd_events_queue_bytes",
        min: 64 << 10,
        max: 16 << 20,
        unit: "bytes",
        bounds: "records that wait for the event journal's file, before it lacks the next ones and counts them (not at `mqttiumd_event_level audit`, where none waits)",
        set: |settings, value| settings.events_queue_bytes = value,
        get: |settings| settings.events_queue_bytes,
    },
    Native {
        directive: "mqttiumd_log_checkpoint_bytes",
        min: 16 << 20,
        max: 1 << 30,
        unit: "bytes",
        bounds: "log size before a checkpoint (`mqttiumd_storage_mode durable` and `log`)",
        set: |settings, value| settings.log_checkpoint_bytes = Some(value),
        get: |settings| settings.log_checkpoint_bytes_in(StorageMode::Durable),
    },
    Native {
        directive: "mqttiumd_startup_timeout",
        min: 10,
        max: 600,
        unit: "seconds",
        bounds: "time without progress of the opening of the store before `startup_deadline`, and wait for each later start-up step (recovery, queued counts, closed receipts, access reconciliation) before its own refusal",
        set: |settings, value| settings.bounds.startup = Duration::from_secs(value),
        get: |settings| settings.bounds.startup.as_secs(),
    },
    Native {
        directive: "mqttiumd_clock_timeout",
        min: 0,
        max: 600,
        unit: "seconds",
        bounds: "time the machine has been up when the start waits no more for its clock to be set, after a restart of the machine and only if the store was used before (0: it never waits)",
        set: |settings, value| settings.bounds.clock.timeout = Duration::from_secs(value),
        get: |settings| settings.bounds.clock.timeout.as_secs(),
    },
    Native {
        directive: "mqttiumd_stop_timeout",
        min: 5,
        max: 600,
        unit: "seconds",
        bounds: "time without progress of a phase of the stop (clients, transports, store) before it is given up with `shutdown_incomplete`",
        set: |settings, value| settings.bounds.stop = Duration::from_secs(value),
        get: |settings| settings.bounds.stop.as_secs(),
    },
    Native {
        directive: "mqttiumd_connect_timeout",
        min: 1,
        max: 60,
        unit: "seconds",
        bounds: "time from a connection's acceptance to the reception of its CONNECT, then from the taking of that CONNECT to its CONNACK, before `connect_deadline` closes it",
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
        max: 3600,
        unit: "seconds",
        bounds: "wait of a packet a client started without a byte of it arriving, before `partial_packet_timeout` closes its connection",
        set: |settings, value| settings.bounds.partial_packet = Duration::from_secs(value),
        get: |settings| settings.bounds.partial_packet.as_secs(),
    },
    Native {
        directive: "mqttiumd_write_timeout",
        min: 1,
        max: 3_600,
        unit: "seconds",
        bounds: "wait of what the broker writes to a client that takes no byte of it, before `write_timeout` (`tls_write_timeout` with TLS) closes its connection",
        set: |settings, value| settings.bounds.write = Duration::from_secs(value),
        get: |settings| settings.bounds.write.as_secs(),
    },
    Native {
        directive: "mqttiumd_tls_handshake_timeout",
        min: 1,
        max: 30,
        unit: "seconds",
        bounds: "time a TLS client may take to send its first record, then its handshake to end, before `tls_handshake_deadline` closes it",
        set: |settings, value| settings.bounds.tls_handshake = Duration::from_secs(value),
        get: |settings| settings.bounds.tls_handshake.as_secs(),
    },
    Native {
        directive: "mqttiumd_tls_max_handshakes",
        min: 8,
        max: 1_024,
        unit: "handshakes",
        bounds: "TLS handshakes in progress at once (the next clients wait for a place)",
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
    Native {
        directive: "mqttiumd_auth_per_source",
        min: 1,
        max: 64,
        unit: "checks",
        bounds: "password checks of one source address queued or running at once (its next CONNECTs wait their turn)",
        set: |settings, value| {
            settings.auth_per_source = u8::try_from(value).unwrap_or(u8::MAX);
        },
        get: |settings| settings.auth_per_source.into(),
    },
    Native {
        directive: "mqttiumd_max_client_id_bytes",
        // Every server accepts 23 (MQTT-3.1.3-5).
        min: 23,
        max: mqttiumd_contract::session::MAX_SESSION_CLIENT_BYTES as u64,
        unit: "bytes",
        bounds: "length of the ClientID of a CONNECT (a longer one is refused, its stored session kept)",
        set: |settings, value| {
            settings.max_client_id_bytes = u16::try_from(value).unwrap_or(u16::MAX);
        },
        get: |settings| settings.max_client_id_bytes.into(),
    },
    Native {
        directive: "mqttiumd_max_topic_bytes",
        min: 1,
        max: mqttiumd_contract::topic::MAX_TOPIC_BYTES as u64,
        unit: "bytes",
        bounds: "length of the topic of a PUBLISH and of a Will, and of a filter of a SUBSCRIBE (a longer one is refused, a stored one kept)",
        set: |settings, value| {
            settings.max_topic_bytes = u16::try_from(value).unwrap_or(u16::MAX);
        },
        get: |settings| settings.max_topic_bytes.into(),
    },
    Native {
        directive: "global_max_clients",
        min: 1,
        max: Capacities::MOST_SESSIONS as u64,
        unit: "sessions",
        bounds: "sessions, connected or stored (the next CONNECT that needs one is refused)",
        set: |settings, value| settings.capacities.sessions = Some(count(value)),
        get: |settings| calculated(settings.capacities.sessions),
    },
    Native {
        directive: "global_max_connections",
        min: 1,
        max: Capacities::MOST_SESSIONS as u64,
        unit: "connections",
        bounds: "connections of all the listeners, at most as many as sessions (the next one is closed)",
        set: |settings, value| settings.max_connections = Some(count(value)),
        get: |settings| calculated(settings.max_connections),
    },
    Native {
        directive: "mqttiumd_max_subscriptions",
        min: 1,
        max: Capacities::MOST_SUBSCRIPTIONS as u64,
        unit: "subscriptions",
        bounds: "subscriptions of all the clients (the next SUBSCRIBE is refused)",
        set: |settings, value| settings.capacities.subscriptions = Some(count(value)),
        get: |settings| calculated(settings.capacities.subscriptions),
    },
    Native {
        directive: "mqttiumd_max_subscriptions_per_client",
        min: 1,
        max: Capacities::MOST_SUBSCRIPTIONS as u64,
        unit: "subscriptions",
        bounds: "subscriptions of one client (its next SUBSCRIBE is refused)",
        set: |settings, value| settings.capacities.subscriptions_per_client = Some(count(value)),
        get: |settings| calculated(settings.capacities.subscriptions_per_client),
    },
    Native {
        directive: "mqttiumd_max_stored_messages",
        min: 8,
        max: Capacities::MOST_STORED_MESSAGES as u64,
        unit: "messages",
        bounds: "stored messages, one for each receiver of a message, for each retained message and for each Will; an eighth is for the Wills",
        set: |settings, value| settings.capacities.stored_messages = Some(count(value)),
        get: |settings| calculated(settings.capacities.stored_messages),
    },
    Native {
        directive: "mqttiumd_max_retained_messages",
        min: 1,
        max: Capacities::MOST_RETAINED_MESSAGES as u64,
        unit: "messages",
        bounds: "retained messages",
        set: |settings, value| settings.capacities.retained_messages = Some(count(value)),
        get: |settings| {
            let written = settings.capacities.retained_messages;
            written
                .unwrap_or(Capacities::DEFAULT.retained_messages)
                .into()
        },
    },
    Native {
        directive: "mqttiumd_max_wills",
        min: 1,
        max: Capacities::MOST_WILLS as u64,
        unit: "Wills",
        bounds: "Wills, those of connected clients included (the next CONNECT with a Will is refused)",
        set: |settings, value| settings.capacities.wills = Some(count(value)),
        get: |settings| calculated(settings.capacities.wills),
    },
    Native {
        directive: "mqttiumd_max_receivers",
        min: 1,
        max: Capacities::MOST_RECEIVERS as u64,
        unit: "receivers",
        bounds: "receivers of one message, and subscribers of one filter",
        set: |settings, value| settings.capacities.receivers = Some(count(value)),
        get: |settings| calculated(settings.capacities.receivers),
    },
];

/// What a configuration writes of a capacity that the start calculates when it
/// is left out, 0 then: a reload names the directive that was written, changed
/// or taken out, not the numbers that follow it.
fn calculated(value: Option<u32>) -> u64 {
    value.unwrap_or(0).into()
}

/// A capacity read within its bounds, all below 2^32.
fn count(value: u64) -> u32 {
    u32::try_from(value).unwrap_or(u32::MAX)
}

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
            capacities: self.capacities.capacities(),
            max_queued_messages: self.max_queued_messages,
            message_size_limit: self.message_size_limit,
            clean_session_bytes: Applied::DEFAULT.clean_session_bytes,
            outgoing_bytes: Applied::DEFAULT.outgoing_bytes,
            arriving_bytes: Applied::DEFAULT.arriving_bytes,
            accepting_bytes: Applied::DEFAULT.accepting_bytes,
            connection_messages: self.connection_messages,
            max_packet_size: self.max_packet_size,
            bounds: self.bounds,
            tls_max_handshakes: self.tls_max_handshakes,
            client_chain: self.client_chain,
            auth_per_source: self.auth_per_source,
            max_client_id_bytes: self.max_client_id_bytes,
            max_topic_bytes: self.max_topic_bytes,
            persistent_client_expiration: self.persistent_client_expiration,
            max_keepalive: self.max_keepalive,
            sys_interval: self.sys_interval,
        }
    }
}

/// A `persistent_client_expiration` value as Mosquitto reads it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Expiration {
    /// The seconds read, at most the longest finite Session Expiry
    /// Interval.
    pub seconds: u32,
    /// The seconds Mosquitto reads, before that bound.
    pub read: i64,
    /// The text is not plainly `<digits><unit>` with the value it shows:
    /// Mosquitto reads it as `read` all the same.
    pub unplain: bool,
}

/// Reads a `persistent_client_expiration` value as Mosquitto does: the
/// first word, whose last character is the unit (`s`, `h`, `d`, `w`, `m`
/// for 30 days, `y` for 365 days) and whose other characters are read as
/// C's `atoi` reads them (a leading sign, then the digits up to the first
/// other character, as a 32-bit `int`). A value of zero or less, or an
/// unknown unit, is refused (`None`), as Mosquitto refuses it.
#[must_use]
pub fn parse_expiration(text: &str) -> Option<Expiration> {
    let word = text.split(' ').next().unwrap_or("");
    let unit = word.chars().last()?;
    let multiplier: i64 = match unit {
        's' => 1,
        'h' => 3_600,
        'd' => 86_400,
        'w' => 7 * 86_400,
        'm' => 30 * 86_400,
        'y' => 365 * 86_400,
        _ => return None,
    };
    let number = &word[..word.len() - unit.len_utf8()];
    let read = i64::from(atoi(number)) * multiplier;
    if read <= 0 {
        return None;
    }
    let plain = text == word
        && !number.is_empty()
        && number.bytes().all(|b| b.is_ascii_digit())
        && number.parse::<i64>().ok() == Some(read / multiplier);
    Some(Expiration {
        seconds: u32::try_from(read).map_or(MAX_FINITE_EXPIRY, |s| s.min(MAX_FINITE_EXPIRY)),
        read,
        unplain: !plain,
    })
}

/// The longest finite Session Expiry Interval (`0xFFFFFFFF` is "never").
pub const MAX_FINITE_EXPIRY: u32 = u32::MAX - 1;

/// C's `atoi` on glibc: `strtol` (saturated at the bounds of a 64-bit
/// `long`) truncated to a 32-bit `int`.
fn atoi(text: &str) -> i32 {
    let text = text.trim_start_matches([' ', '\t', '\n', '\r', '\x0b', '\x0c']);
    let (negative, digits) = match text.as_bytes().first() {
        Some(b'-') => (true, &text[1..]),
        Some(b'+') => (false, &text[1..]),
        _ => (false, text),
    };
    let mut value: i64 = 0;
    for b in digits.bytes().take_while(u8::is_ascii_digit) {
        let digit = i64::from(b - b'0');
        value = if negative {
            value.saturating_mul(10).saturating_sub(digit)
        } else {
            value.saturating_mul(10).saturating_add(digit)
        };
    }
    #[allow(clippy::cast_possible_truncation)]
    let int = value as i32;
    int
}

/// Reads a `max_keepalive` or a `sys_interval` as Mosquitto does: the first
/// word, a whole number in C's `strtol` base 0 (`0x` hexadecimal, a leading `0`
/// octal), within 0..=65535; `None` otherwise. The flag says the text is
/// not plainly the decimal digits of the value read.
#[must_use]
pub fn parse_seconds(text: &str) -> Option<(u16, bool)> {
    let word = text.split(' ').next().unwrap_or("");
    let (negative, unsigned) = match word.as_bytes().first() {
        Some(b'-') => (true, &word[1..]),
        Some(b'+') => (false, &word[1..]),
        _ => (false, word),
    };
    let (radix, digits) = if let Some(hex) = unsigned
        .strip_prefix("0x")
        .or_else(|| unsigned.strip_prefix("0X"))
    {
        (16, hex)
    } else if unsigned.len() > 1 && unsigned.starts_with('0') {
        (8, &unsigned[1..])
    } else {
        (10, unsigned)
    };
    if digits.is_empty() || !digits.chars().all(|c| c.is_digit(radix)) {
        return None;
    }
    let value = i64::from_str_radix(digits, radix).ok()?;
    let value = u16::try_from(if negative { -value } else { value }).ok()?;
    let plain = text == word && radix == 10 && !word.starts_with('+');
    Some((value, !plain))
}

/// What a CONNECT's Keep Alive becomes under `max_keepalive`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeepAlive {
    /// The client's own value.
    Asked(u16),
    /// The broker's: an MQTT 5 CONNACK announces it as the Server Keep
    /// Alive (MQTT-3.2.2-21).
    Server(u16),
    /// MQTT 3.1.1 has no means to tell the client another value: the
    /// CONNECT is refused with return code 2 (Identifier rejected), as
    /// Mosquitto refuses it.
    Refused,
}

/// The settings the runtime applies on its data path, carried by its
/// `Limits`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Applied {
    /// What the run holds at most.
    pub capacities: Capacities,
    pub max_queued_messages: u32,
    pub message_size_limit: Option<u32>,
    /// What the messages at QoS 1 and 2 of the sessions that end with their
    /// connection may take (`CleanSessions::bytes`).
    pub clean_session_bytes: u64,
    /// What the QoS 0 messages on their way to the clients, and apart those
    /// loaded from the store, may take in the core:
    /// the start sizes it (`Transit::outgoing`).
    pub outgoing_bytes: u64,
    /// What the packets that arrive and are not whole may take in the process
    /// (`Transit::arriving`).
    pub arriving_bytes: u64,
    /// What the messages being accepted may take (`Transit::accepting`).
    pub accepting_bytes: u64,
    pub connection_messages: bool,
    /// `max_packet_size`: the Maximum Packet Size announced to MQTT 5
    /// clients and applied to what they send; `None`: the broker's own.
    pub max_packet_size: Option<u32>,
    pub bounds: Bounds,
    pub tls_max_handshakes: usize,
    pub client_chain: ClientChain,
    pub auth_per_source: u8,
    pub max_client_id_bytes: u16,
    pub max_topic_bytes: u16,
    pub persistent_client_expiration: Option<u32>,
    pub max_keepalive: u16,
    pub sys_interval: u16,
}

impl Applied {
    /// Mosquitto's defaults.
    pub const DEFAULT: Self = Self {
        capacities: Capacities::DEFAULT,
        max_queued_messages: DEFAULT_MAX_QUEUED_MESSAGES,
        message_size_limit: None,
        clean_session_bytes: crate::stored_memory::CleanSessions::NOT_TOLD,
        outgoing_bytes: crate::stored_memory::Transit::NOT_TOLD / 3,
        arriving_bytes: crate::stored_memory::Transit::NOT_TOLD / 3,
        accepting_bytes: crate::stored_memory::Transit::MOST_ACCEPTING,
        connection_messages: true,
        max_packet_size: None,
        bounds: Bounds::DEFAULT,
        tls_max_handshakes: MAX_UNAUTHENTICATED,
        client_chain: ClientChain::DEFAULT,
        auth_per_source: PER_SOURCE,
        max_client_id_bytes: DEFAULT_CLIENT_ID_BYTES,
        max_topic_bytes: DEFAULT_TOPIC_BYTES,
        persistent_client_expiration: None,
        max_keepalive: 0,
        sys_interval: DEFAULT_SYS_INTERVAL,
    };

    /// The Session Expiry Interval the broker uses for one a client gave
    /// (or the "never" of an MQTT 3.1.1 Clean Session 0): at most
    /// `persistent_client_expiration`, as Mosquitto.
    #[must_use]
    pub fn session_expiry(&self, asked: SessionExpiry) -> SessionExpiry {
        match (asked, self.persistent_client_expiration) {
            (SessionExpiry::OnDisconnect, _) | (_, None) => asked,
            (SessionExpiry::Never, Some(cap)) => SessionExpiry::After(cap),
            (SessionExpiry::After(seconds), Some(cap)) => SessionExpiry::After(seconds.min(cap)),
        }
    }

    /// The Keep Alive of a connection whose CONNECT asked `asked`: above
    /// `max_keepalive`, or 0 (no limit) while it is set, the broker's, as
    /// Mosquitto.
    #[must_use]
    pub const fn keep_alive(&self, v5: bool, asked: u16) -> KeepAlive {
        let max = self.max_keepalive;
        if max == 0 || (asked != 0 && asked <= max) {
            KeepAlive::Asked(asked)
        } else if v5 {
            KeepAlive::Server(max)
        } else {
            KeepAlive::Refused
        }
    }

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

    /// The window of what a client sends, `max_inflight_messages`: the Receive
    /// Maximum announced to an MQTT 5 client.
    #[must_use]
    pub const fn window(&self) -> u16 {
        self.capacities.exchanges
    }

    /// The outgoing window of a connection whose CONNECT gave
    /// `receive_maximum` (MQTT 5) or none (`None`, MQTT 3.1.1), which has that
    /// of the other way.
    #[must_use]
    pub fn outgoing_window(&self, receive_maximum: Option<u16>) -> u16 {
        receive_maximum
            .unwrap_or(self.window())
            .clamp(1, MAX_WINDOW)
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

    /// The largest values of the settings that bound others: each of those
    /// may then have its own largest value.
    const ROOM: &str =
        "mqttiumd_max_subscriptions 10000000\nmqttiumd_max_stored_messages 100000000\n";

    /// Those that the start calculates when they are left out.
    const CALCULATED: [&str; 7] = [
        "global_max_clients",
        "global_max_connections",
        "mqttiumd_max_subscriptions",
        "mqttiumd_max_subscriptions_per_client",
        "mqttiumd_max_stored_messages",
        "mqttiumd_max_wills",
        "mqttiumd_max_receivers",
    ];

    /// Every other native setting defaults within its bounds, and a value outside
    /// them refuses the configuration with a reason naming the setting and
    /// the bounds.
    #[test]
    fn native_settings_refuse_a_value_outside_their_bounds() {
        let dir = directory("native-bounds");
        let defaults = Settings::default();
        for native in NATIVE {
            let default = (native.get)(&defaults);
            let left_to_the_start = CALCULATED.contains(&native.directive);
            assert!(
                (native.min..=native.max).contains(&default) != left_to_the_start
                    && (default == 0) == left_to_the_start,
                "{} defaults outside its bounds",
                native.directive
            );
            for value in [native.min, native.max] {
                let (report, settings) =
                    configured(&dir, &format!("{ROOM}{} {value}\n", native.directive));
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

    /// The limits of the messages in bytes are a percentage or a size; any other
    /// value refuses the configuration, and a reload that changes one names it.
    #[test]
    fn the_limits_of_the_messages_are_a_percentage_or_a_size() {
        type Read = fn(&Settings) -> Option<SizeSetting>;
        let settings: [(&str, Read); 3] = [
            ("mqttiumd_stored_messages_limit", |s| {
                s.stored_messages_limit
            }),
            ("mqttiumd_clean_session_messages_limit", |s| {
                s.clean_session_messages_limit
            }),
            ("mqttiumd_transit_messages_limit", |s| {
                s.transit_messages_limit
            }),
        ];
        for (directive, read) in settings {
            a_percentage_or_a_size(directive, read);
        }
    }

    fn a_percentage_or_a_size(directive: &str, read: fn(&Settings) -> Option<SizeSetting>) {
        let dir = directory(directive);
        let line = |value: &str| format!("{directive} {value}\n");
        for (lines, limit) in [
            (String::new(), None),
            (line("10%"), Some(SizeSetting::Percent(10))),
            (line("2G"), Some(SizeSetting::Bytes(2 << 30))),
        ] {
            let (report, settings) = configured(&dir, &lines);
            assert!(report.ok, "{lines}: {:?}", report.errors);
            assert_eq!(read(&settings.unwrap()), limit);
        }
        for value in ["0%", "101%", "12", "2 G", "all", ""] {
            let (report, settings) = configured(&dir, &line(value));
            assert!(!report.ok && settings.is_none(), "{value:?}");
        }
        let parsed = |lines: &str| {
            configured(&dir, lines);
            let conf = dir.join("mosquitto.conf");
            crate::config::check_file(&conf).unwrap().1.unwrap()
        };
        assert_eq!(
            crate::runtime::reload::restart_required(&parsed(""), &parsed(&line("10%"))),
            [directive]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `mqttiumd_clock_trusted` is `true` or `false`; any other value refuses
    /// the configuration, and a reload that changes it names it.
    #[test]
    fn the_clock_is_trusted_only_when_it_is_said() {
        let dir = directory("clock-trusted");
        for (lines, trusted) in [
            ("", false),
            ("mqttiumd_clock_trusted true\n", true),
            ("mqttiumd_clock_trusted false\n", false),
        ] {
            let (report, settings) = configured(&dir, lines);
            assert!(report.ok, "{lines}: {:?}", report.errors);
            assert_eq!(settings.unwrap().bounds.clock.trusted, trusted);
        }
        let (report, settings) = configured(&dir, "mqttiumd_clock_trusted yes\n");
        assert!(!report.ok && settings.is_none());
        let parsed = |lines: &str| {
            configured(&dir, lines);
            let conf = dir.join("mosquitto.conf");
            crate::config::check_file(&conf).unwrap().1.unwrap()
        };
        let trusted = parsed("mqttiumd_clock_trusted true\n");
        assert_eq!(
            crate::runtime::reload::restart_required(&parsed(""), &trusted),
            ["mqttiumd_clock_trusted"]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `mqttiumd_log_checkpoint_bytes` is the threshold of the `log` store
    /// the writer opens.
    #[test]
    fn log_checkpoint_bytes_is_the_threshold_of_the_log_store() {
        let dir = directory("log-checkpoint-bytes");
        let (_, settings) = configured(&dir, "mqttiumd_log_checkpoint_bytes 16777216\n");
        let bytes = settings.unwrap().log_checkpoint_bytes_in(StorageMode::Log);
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
            StorageMode::Log,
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
        let old = parsed(ROOM);
        for native in NATIVE {
            let value = if (native.get)(&old.settings) == native.max {
                native.min
            } else {
                native.max
            };
            let new = parsed(&format!("{ROOM}{} {value}\n", native.directive));
            assert_eq!(
                crate::runtime::reload::restart_required(&old, &new),
                vec![native.directive]
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A number that the start calculates is named by the reload that writes it,
    /// the default of another machine included; left out as before, none is.
    #[test]
    fn a_reload_names_a_calculated_number_that_is_written() {
        let dir = directory("calculated-reload");
        let parsed = |lines: &str| {
            configured(&dir, lines);
            let conf = dir.join("mosquitto.conf");
            crate::config::check_file(&conf).unwrap().1.unwrap()
        };
        let old = parsed("");
        let restart = |lines: &str| crate::runtime::reload::restart_required(&old, &parsed(lines));
        assert_eq!(restart(""), Vec::<&str>::new());
        for (directive, value) in [
            ("global_max_clients", 4_096),
            ("global_max_connections", 4_096),
            ("mqttiumd_max_subscriptions", 20_480),
            ("mqttiumd_max_subscriptions_per_client", 10_000),
            ("mqttiumd_max_stored_messages", 180_000),
            ("mqttiumd_max_wills", 4_096),
        ] {
            assert_eq!(restart(&format!("{directive} {value}\n")), [directive]);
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

    /// The queue of the journal holds one of its files at most.
    #[test]
    fn a_journal_queue_larger_than_the_file_is_refused() {
        let dir = directory("events-queue-bytes");
        let file = "mqttiumd_events_max_bytes 1048576\n";
        let (_, settings) = configured(
            &dir,
            &format!("{file}mqttiumd_events_queue_bytes 1048576\n"),
        );
        assert_eq!(settings.unwrap().events_queue_bytes, 1 << 20);
        let (report, settings) = configured(
            &dir,
            &format!("{file}mqttiumd_events_queue_bytes 1048577\n"),
        );
        assert!(settings.is_none());
        let refusal =
            "mqttiumd_events_queue_bytes 1048577 must be at most mqttiumd_events_max_bytes 1048576";
        assert!(format!("{report:?}").contains(refusal), "{report:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `max_inflight_messages` is the window of what every client sends, and of
    /// what an MQTT 3.1.1 client is sent; a v5 client's Receive Maximum is its
    /// own, bounded by the broker's.
    #[test]
    fn max_inflight_messages_sets_the_window_both_ways() {
        let written = |exchanges| {
            let capacities = Written {
                exchanges,
                ..Written::default()
            };
            Settings {
                capacities,
                ..Settings::default()
            }
            .applied()
        };
        for (value, window) in [
            (None, 20),
            (Some(5), 5),
            (Some(0), MAX_WINDOW),
            (Some(65_535), MAX_WINDOW),
        ] {
            let applied = written(value);
            assert_eq!(applied.window(), window);
            assert_eq!(applied.outgoing_window(None), window);
            assert_eq!(applied.outgoing_window(Some(2)), 2);
            assert_eq!(applied.outgoing_window(Some(65_535)), MAX_WINDOW);
            assert_eq!(
                applied.capacities.exchange_slots(),
                applied.capacities.sessions * u32::from(window)
            );
        }
    }

    /// `persistent_client_expiration` reads the manual's formats with
    /// Mosquitto 2.1.4's values (`m` is a month of 30 days), refuses what
    /// it refuses, reads what it reads from a text that is not plainly a
    /// number and a unit as it does (flagged), and saturates past the
    /// longest finite Session Expiry Interval.
    #[test]
    fn persistent_client_expiration_reads_as_mosquitto() {
        let day = 86_400;
        for (text, seconds) in [
            ("2s", 2),
            ("2m", 2 * 30 * day),
            ("14d", 14 * day),
            ("1h", 3_600),
            ("1w", 7 * day),
            ("1y", 365 * day),
            ("02h", 7_200),
        ] {
            let read = parse_expiration(text).unwrap_or_else(|| panic!("{text} refused"));
            assert_eq!((read.seconds, read.unplain), (seconds, false), "{text}");
        }
        // Started by Mosquitto 2.1.4 with these values; not plain.
        for (text, read) in [
            ("1.5h", 3_600),
            ("+3s", 3),
            ("3s5s", 3),
            ("2h extra", 7_200),
            ("4294967297s", 1),
        ] {
            let got = parse_expiration(text).unwrap_or_else(|| panic!("{text} refused"));
            assert_eq!((got.read, got.unplain), (read, true), "{text}");
        }
        // Refused by Mosquitto 2.1.4.
        for text in [
            "0s",
            "-1d",
            "10",
            "1H",
            "h",
            "xs",
            "2 h",
            "4294967296s",
            "never",
            "2x",
        ] {
            assert_eq!(parse_expiration(text), None, "{text}");
        }
        // Started by Mosquitto (99999999 years): saturated here.
        let far = parse_expiration("99999999y").unwrap();
        assert_eq!(far.read, 99_999_999 * 365 * 86_400);
        assert_eq!(far.seconds, MAX_FINITE_EXPIRY);
        assert!(!far.unplain);
    }

    /// `max_keepalive` reads a whole number of 0..=65535 as C's `strtol`
    /// in base 0 reads it, the first word only, as Mosquitto 2.1.4.
    #[test]
    fn max_keepalive_reads_as_mosquitto() {
        for (text, read) in [
            ("0", (0, false)),
            ("1", (1, false)),
            ("65535", (65_535, false)),
            ("10 20", (10, true)),
            ("0x10", (16, true)),
            ("010", (8, true)),
            ("+5", (5, true)),
        ] {
            assert_eq!(parse_seconds(text), Some(read), "{text}");
        }
        for text in ["65536", "-1", "abc", "1.5", "10s", ""] {
            assert_eq!(parse_seconds(text), None, "{text}");
        }
    }

    /// The Session Expiry Interval used is the client's, at most
    /// `persistent_client_expiration`; 0 stays 0. The Keep Alive is the
    /// client's up to `max_keepalive`; above it, or 0, it is the broker's
    /// for MQTT 5 and a refusal for MQTT 3.1.1.
    #[test]
    fn the_session_bounds_apply_as_mosquitto() {
        let free = Applied::DEFAULT;
        for asked in [
            SessionExpiry::OnDisconnect,
            SessionExpiry::After(7),
            SessionExpiry::Never,
        ] {
            assert_eq!(free.session_expiry(asked), asked);
        }
        let capped = Applied {
            persistent_client_expiration: Some(60),
            ..Applied::DEFAULT
        };
        assert_eq!(
            capped.session_expiry(SessionExpiry::OnDisconnect),
            SessionExpiry::OnDisconnect
        );
        assert_eq!(
            capped.session_expiry(SessionExpiry::After(7)),
            SessionExpiry::After(7)
        );
        assert_eq!(
            capped.session_expiry(SessionExpiry::After(61)),
            SessionExpiry::After(60)
        );
        assert_eq!(
            capped.session_expiry(SessionExpiry::Never),
            SessionExpiry::After(60)
        );
        for v5 in [false, true] {
            assert_eq!(free.keep_alive(v5, 0), KeepAlive::Asked(0));
            assert_eq!(free.keep_alive(v5, 65_535), KeepAlive::Asked(65_535));
        }
        let bounded = Applied {
            max_keepalive: 10,
            ..Applied::DEFAULT
        };
        for v5 in [false, true] {
            assert_eq!(bounded.keep_alive(v5, 10), KeepAlive::Asked(10));
            assert_eq!(bounded.keep_alive(v5, 1), KeepAlive::Asked(1));
        }
        for asked in [0, 11, 65_535] {
            assert_eq!(bounded.keep_alive(true, asked), KeepAlive::Server(10));
            assert_eq!(bounded.keep_alive(false, asked), KeepAlive::Refused);
        }
    }

    /// The `check-config` rows of the two directives, the warning of a
    /// value Mosquitto reads other than it shows, and the refusals.
    #[test]
    fn check_config_rows_of_the_session_bounds() {
        use crate::config::DirectiveStatus;
        let dir = directory("session-bounds");
        let row = |report: &crate::config::ConfigReport, directive: &str| {
            report
                .reports
                .iter()
                .find(|row| row.directive == directive)
                .map(|row| (row.status, row.reason.clone()))
                .unwrap()
        };
        let (report, settings) =
            configured(&dir, "persistent_client_expiration 14d\nmax_keepalive 60\n");
        assert!(report.ok, "{:?}", report.errors);
        let ours = |report: &crate::config::ConfigReport| {
            report
                .warnings
                .iter()
                .filter(|w| {
                    w.starts_with("persistent_client_expiration") || w.starts_with("max_keepalive")
                })
                .cloned()
                .collect::<Vec<_>>()
        };
        assert!(ours(&report).is_empty(), "{:?}", report.warnings);
        let settings = settings.unwrap();
        assert_eq!(settings.persistent_client_expiration, Some(14 * 86_400));
        assert_eq!(settings.max_keepalive, 60);
        let (status, reason) = row(&report, "persistent_client_expiration");
        assert_eq!(status, DirectiveStatus::Translated);
        assert!(
            reason.starts_with("a session outlives its connection at most 1209600s:"),
            "{reason}"
        );
        let (status, reason) = row(&report, "max_keepalive");
        assert_eq!(status, DirectiveStatus::Equivalent);
        assert!(
            reason.starts_with("a Keep Alive above 60 s, or 0, becomes 60 s"),
            "{reason}"
        );
        let (report, settings) = configured(
            &dir,
            "persistent_client_expiration 1.5h\nmax_keepalive 010\n",
        );
        assert!(report.ok, "{:?}", report.errors);
        assert_eq!(
            ours(&report),
            [
                "persistent_client_expiration 1.5h is read as 3600s",
                "max_keepalive 010 is read as 8"
            ]
        );
        let settings = settings.unwrap();
        assert_eq!(settings.persistent_client_expiration, Some(3_600));
        assert_eq!(settings.max_keepalive, 8);
        let (report, settings) = configured(&dir, "persistent_client_expiration 99999999y\n");
        assert_eq!(
            settings.unwrap().persistent_client_expiration,
            Some(MAX_FINITE_EXPIRY)
        );
        let (_, reason) = row(&report, "persistent_client_expiration");
        assert!(
            reason.contains(
                "(3153599968464000s is beyond the longest finite Session Expiry Interval)"
            ),
            "{reason}"
        );
        for line in [
            "persistent_client_expiration 0s",
            "persistent_client_expiration 10",
            "max_keepalive 65536",
        ] {
            let (report, settings) = configured(&dir, &format!("{line}\n"));
            assert!(!report.ok && settings.is_none(), "{line}");
            let directive = line.split(' ').next().unwrap();
            assert_eq!(
                row(&report, directive).0,
                DirectiveStatus::Blocking,
                "{line}"
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `sys_interval`, read as `max_keepalive`: 10 seconds unless it is written.
    #[test]
    fn sys_interval_reads_as_mosquitto() {
        let dir = std::env::temp_dir().join(format!("mqttiumd-sys-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        for (line, read) in [
            ("", 10),
            ("sys_interval 0\n", 0),
            ("sys_interval 0x10\n", 16),
            ("sys_interval 65535\n", 65_535),
        ] {
            let (report, settings) = configured(&dir, line);
            assert!(report.ok, "{line}: {:?}", report.errors);
            assert_eq!(settings.unwrap().sys_interval, read, "{line}");
        }
        for line in [
            "sys_interval 65536\n",
            "sys_interval -1\n",
            "sys_interval\n",
        ] {
            let (report, settings) = configured(&dir, line);
            assert!(!report.ok && settings.is_none(), "{line}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
