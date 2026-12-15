//! The operator settings of the common `mosquitto.conf` directives that the
//! runtime applies: Mosquitto's defaults unless a directive sets them.
use std::path::PathBuf;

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
        }
    }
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
}

impl Applied {
    /// Mosquitto's defaults.
    pub const DEFAULT: Self = Self {
        inflight_311: DEFAULT_INFLIGHT_311,
        max_queued_messages: DEFAULT_MAX_QUEUED_MESSAGES,
        message_size_limit: None,
        connection_messages: true,
        max_packet_size: None,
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
