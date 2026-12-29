//! A listener as the coordinator holds it.
use super::*;
use crate::net::Places;
use crate::security::{DEFAULT_AUTO_ID_PREFIX, SecurityScope, Served, WebSocket};
use crate::settings::MAX_UNAUTHENTICATED;

/// A listener as the coordinator holds it.
pub(crate) struct ListenerRuntime {
    pub(crate) id: ListenerId,
    pub(crate) mode: SecurityMode,
    /// The TLS configuration of the listener; None for plain TCP.
    pub(crate) tls: Option<Arc<rustls::ServerConfig>>,
    /// The lowest TLS version a handshake may conclude with.
    pub(crate) min_tls_version: rustls::ProtocolVersion,
    /// What it asks of a client that speaks MQTT over WebSocket; None for MQTT
    /// alone.
    pub(crate) websocket: Option<Arc<WebSocket>>,
    /// The certificate and key within `tls`.
    pub(crate) served: Option<Served>,
    /// The security settings in force on this listener (its own with
    /// `per_listener_settings true`, the broker's otherwise).
    pub(crate) scope: SecurityScope,
    /// `accept_protocol_versions` of this listener.
    pub(crate) versions: codec::Versions,
    /// `max_connections` of this listener: a connection it accepts beyond
    /// is refused at once, as Mosquitto refuses it. `None`: only the
    /// broker's bound.
    pub(crate) max_connections: Option<usize>,
    /// The Topic Alias Maximum of its connections (`topic_aliases::maxima`).
    pub(crate) max_topic_alias: u16,
    /// Its open connections.
    pub(crate) open: usize,
    /// Its places for TLS handshakes.
    pub(crate) places: Arc<Places>,
    /// Its connections whose TLS handshake is not over.
    pub(crate) arriving: usize,
}

impl ListenerRuntime {
    /// The single listener of today's configurations: plain TCP, or the
    /// pinned-certificate TLS listener of `security`.
    #[must_use]
    pub(crate) fn single(security: Option<&Security>) -> Vec<Self> {
        vec![Self {
            id: ListenerId(0),
            mode: SecurityMode::of(security),
            tls: security.map(|security| security.tls.clone()),
            min_tls_version: rustls::ProtocolVersion::TLSv1_3,
            websocket: None,
            served: None,
            // As the command line's listener: anonymous on plain TCP; an
            // empty ClientID refused (the native profile; a configuration
            // file follows Mosquitto's default instead).
            scope: SecurityScope {
                allow_anonymous: Some(security.is_none()),
                allow_zero_length_clientid: Some(false),
                auto_id_prefix: Some(DEFAULT_AUTO_ID_PREFIX.to_owned()),
                ..SecurityScope::default()
            },
            versions: codec::Versions::default(),
            max_connections: None,
            max_topic_alias: crate::topic_aliases::DEFAULT,
            open: 0,
            places: Places::new(MAX_UNAUTHENTICATED),
            arriving: 0,
        }]
    }
}
