//! The records of a connection's life, written without a `Value` tree.
//!
//! Each function writes the line its `serde_json` construction wrote,
//! byte for byte (the journal is a contract: `tests/wire/journal_lines.rs`
//! compares both constructions). Members are written in key order.
use super::shorten::{MARK, kept};
use super::{Events, Line};
use crate::codec::Connect;
use mqttiumd_contract::ids::{ConnectionGeneration, OperationId, SessionId};
use mqttiumd_contract::packet::SharedBytes;
use mqttiumd_contract::session::{SessionChange, SessionExpiry};
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;

/// Who a CONNECT says it is, as far as it is known: what a record names of
/// it, each text cut as [`super::shorten`] cuts one. Never its password.
#[derive(Default)]
pub struct Named {
    /// The Client Identifier. An empty one names nobody.
    pub client: Option<SharedBytes>,
    /// The User Name, when the CONNECT has one.
    pub user: Option<Arc<str>>,
}

impl Named {
    #[must_use]
    pub fn of(connect: &Connect) -> Self {
        Self {
            client: Some(connect.client_id.clone()).filter(|client| !client.is_empty()),
            user: connect.credentials.user_name.clone(),
        }
    }

    fn client(&self, details: &mut Line<'_>) {
        if let Some(client) = self.client_text() {
            details.str("client", kept(client));
        }
    }

    /// The codec takes no Client Identifier that is not UTF-8.
    fn client_text(&self) -> Option<&str> {
        std::str::from_utf8(self.client.as_ref()?.as_slice()).ok()
    }

    /// The mark of the texts that were cut, none otherwise.
    fn shortened(&self, details: &mut Line<'_>) {
        let cut = |text: Option<&str>| text.is_some_and(|text| kept(text).len() < text.len());
        let names = match (cut(self.client_text()), cut(self.user.as_deref())) {
            (true, true) => "client,user",
            (true, false) => "client",
            (false, true) => "user",
            (false, false) => return,
        };
        details.str(MARK, names);
    }

    fn user(&self, details: &mut Line<'_>) {
        if let Some(user) = &self.user {
            details.str("user", kept(user));
        }
    }
}

/// `connection_opened`: an accepted connection, from `address`; none when it
/// had gone before it was asked.
pub fn connection_opened(
    events: &Events,
    connection: ConnectionGeneration,
    address: Option<SocketAddr>,
    send_buffer_bytes: usize,
) -> io::Result<()> {
    events.emit_fields("connection_opened", |line| {
        line.u64_text("connection", connection.get());
        line.object("details", |details| {
            if let Some(address) = address {
                details.address("address", address);
            }
            details.u64("send_buffer_bytes", send_buffer_bytes as u64);
        });
    })
}

/// `connection_refused`: a connection refused before it was accepted.
pub fn connection_refused(events: &Events, code: &str) -> io::Result<()> {
    events.emit_fields("connection_refused", |line| {
        line.object("details", |details| details.str("code", code));
    })
}

/// `tls_authenticated`: a completed TLS 1.3 handshake.
pub fn tls_authenticated(
    events: &Events,
    connection: ConnectionGeneration,
    handshake_us: u64,
) -> io::Result<()> {
    events.emit_fields("tls_authenticated", |line| {
        line.u64_text("connection", connection.get());
        line.object("details", |details| {
            details.u64("handshake_us", handshake_us);
            details.str("version", "TLS1.3");
        });
    })
}

/// `connect_validated`: a CONNECT the broker accepted to serve.
pub fn connect_validated(
    events: &Events,
    connection: ConnectionGeneration,
    connect: &Connect,
) -> io::Result<()> {
    let named = Named::of(connect);
    events.emit_fields("connect_validated", |line| {
        line.u64_text("connection", connection.get());
        line.object("details", |details| {
            details.bool("clean_start", connect.clean_start);
            named.client(details);
            expiry(details, connect.expiry);
            details.u64("keep_alive", connect.keep_alive.into());
            details.u64("max_packet_size", connect.max_packet_size.into());
            details.u64("protocol_level", connect.version.level().into());
            details.u64("receive_maximum", connect.receive_maximum.into());
            details.bool(
                "request_problem_information",
                connect.request_problem_information,
            );
            named.shortened(details);
            details.u64("topic_alias_maximum", connect.topic_alias_maximum.into());
            named.user(details);
        });
    })
}

/// `credentials_refused` or `connect_busy` (`kind`): a CONNECT refused at
/// `stage` with `reason`.
pub fn connect_refused(
    events: &Events,
    kind: &str,
    connection: ConnectionGeneration,
    address: Option<SocketAddr>,
    named: &Named,
    stage: &str,
    reason: u8,
) -> io::Result<()> {
    events.emit_fields(kind, |line| {
        line.u64_text("connection", connection.get());
        line.object("details", |details| {
            if let Some(address) = address {
                details.address("address", address);
            }
            named.client(details);
            details.u64("reason", reason.into());
            named.shortened(details);
            details.str("stage", stage);
            named.user(details);
        });
    })
}

/// `session_established`: the committed open of a connection's session.
pub fn session_established(
    events: &Events,
    connection: Option<ConnectionGeneration>,
    changed_by: OperationId,
    session: SessionId,
    session_present: bool,
    session_expiry: SessionExpiry,
) -> io::Result<()> {
    events.emit_fields("session_established", |line| {
        if let Some(connection) = connection {
            line.u64_text("connection", connection.get());
        }
        line.object("details", |details| {
            expiry(details, session_expiry);
            details.u64_text("session", session.get());
            details.bool("session_present", session_present);
            details.str("source", "lifecycle_commit");
        });
        operation(line, changed_by);
    })
}

/// `session_changed`: an applied session lifecycle change. No ClientID or
/// payload bytes enter it.
pub fn session_changed(
    events: &Events,
    connection: Option<ConnectionGeneration>,
    changed_by: OperationId,
    change: &SessionChange,
) -> io::Result<()> {
    events.emit_fields("session_changed", |line| {
        if let Some(connection) = connection {
            line.u64_text("connection", connection.get());
        }
        line.object("details", |details| match *change {
            SessionChange::Opened {
                session,
                revision,
                session_present,
                expiry: session_expiry,
                retired,
                route_revision,
                cancelled,
            } => {
                details.str("action", "Opened");
                details.u64("cancelled_deliveries", cancelled.deliveries.into());
                details.u64("cancelled_inbound", cancelled.inbound.into());
                details.u64("cancelled_routes", cancelled.routes.into());
                expiry(details, session_expiry);
                match retired {
                    Some(retired) => details.u64_text("retired_session", retired.get()),
                    None => details.null("retired_session"),
                }
                details.u64_text("revision", revision.get());
                details.u64_text("route_revision", route_revision.get());
                details.u64_text("session", session.get());
                details.bool("session_present", session_present);
            }
            SessionChange::Detached {
                session,
                expiry: session_expiry,
                detached,
            } => {
                details.str("action", "Detached");
                if let Some(deadline) = detached.deadline {
                    details.u64_text("deadline", deadline);
                }
                let by = detached.operation;
                details.u64_path(
                    "detached_by",
                    &[
                        by.incarnation().get(),
                        by.epoch().get(),
                        by.owner().get(),
                        by.sequence().get(),
                    ],
                );
                expiry(details, session_expiry);
                details.u64_text("session", session.get());
            }
            SessionChange::Closed {
                session,
                route_revision,
                cancelled,
            } => {
                details.str("action", "Closed");
                details.u64("cancelled_deliveries", cancelled.deliveries.into());
                details.u64("cancelled_inbound", cancelled.inbound.into());
                details.u64("cancelled_routes", cancelled.routes.into());
                details.u64_text("route_revision", route_revision.get());
                details.u64_text("session", session.get());
            }
        });
        operation(line, changed_by);
    })
}

/// `connection_closed`: the logical close of a connection, with the
/// monotonic time its TCP close was observed (a string of digits), when
/// it was, and, when there are any, the PUBLISH packets received whole and
/// not taken, by QoS.
pub fn connection_closed(
    events: &Events,
    connection: ConnectionGeneration,
    code: &str,
    observed_monotonic_ns: Option<u64>,
    not_taken: [u32; 3],
) -> io::Result<()> {
    events.emit_fields("connection_closed", |line| {
        line.u64_text("connection", connection.get());
        line.object("details", |details| {
            details.str("code", code);
            if not_taken != [0; 3] {
                details.object("not_taken", |lost| {
                    let [qos0, qos1, qos2] = not_taken;
                    lost.u64("qos0", qos0.into());
                    lost.u64("qos1", qos1.into());
                    lost.u64("qos2", qos2.into());
                });
            }
            if let Some(ns) = observed_monotonic_ns {
                details.u64_text("observed_monotonic_ns", ns);
            }
        });
    })
}

/// A session expiry as `"OnDisconnect"`, `"Never"` or `{"After":seconds}`.
fn expiry(line: &mut Line<'_>, expiry: SessionExpiry) {
    match expiry {
        SessionExpiry::OnDisconnect => line.str("expiry", "OnDisconnect"),
        SessionExpiry::Never => line.str("expiry", "Never"),
        SessionExpiry::After(seconds) => {
            line.object("expiry", |after| after.u64("After", seconds.into()));
        }
    }
}

/// An operation identity as [`super::operation`] builds it.
fn operation(line: &mut Line<'_>, id: OperationId) {
    line.object("operation", |operation| {
        operation.u64_text("epoch", id.epoch().get());
        operation.u64_text("incarnation", id.incarnation().get());
        operation.u64_text("owner", id.owner().get());
        operation.u64_text("sequence", id.sequence().get());
    });
}
