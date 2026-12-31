//! Where the broker listens, and how: the addresses, the transport, WebSocket.

use super::*;

/// Whether the file that gives `listeners` names none: it serves the loopback
/// addresses, and `-p` chooses the ports.
#[must_use]
pub fn names_no_listener(listeners: &[ParsedListener]) -> bool {
    listeners.iter().all(|l| l.bind == BindTo::Loopback)
}

/// `-p PORT`, as Mosquitto reads it: the ports of a broker whose file names
/// no listener, on the loopback addresses, instead of 1883.
pub fn on_ports(
    listeners: &mut Vec<ParsedListener>,
    auth: &mut Vec<crate::auth::gate::ListenerAuth>,
    ports: &[u16],
) {
    listeners.truncate(1);
    let Some(one) = listeners.pop() else { return };
    listeners.extend(ports.iter().map(|&port| ParsedListener {
        port,
        bind: BindTo::Loopback,
        ..one.clone()
    }));
    if let Some(scope) = auth.first().cloned() {
        auth.resize(ports.len(), scope);
    }
}

/// What the directives of one listener set. The first is Mosquitto's
/// default listener: `port`, `bind_address` and what precedes the first
/// `listener` line.
#[derive(Default)]
pub(super) struct ListenerAcc {
    /// Where the `listener` line is, for the messages.
    pub(super) origin: String,
    pub(super) port: Option<u16>,
    pub(super) bind: Option<BindTo>,
    /// `socket_domain`.
    pub(super) family: Option<Family>,
    pub(super) certfile: Option<PathBuf>,
    pub(super) keyfile: Option<PathBuf>,
    cafile: Option<PathBuf>,
    pub(super) require_certificate: Option<bool>,
    identities: Option<PathBuf>,
    /// The `crlfile` and `capath` lines, which only serve to check client
    /// certificates.
    pub(super) client_ca_lines: Vec<&'static str>,
    /// The floor, and the index of its report (restated when the
    /// listener turns out to require client certificates).
    pub(super) tls_version: Option<(TlsFloor, usize)>,
    /// Each `use_identity_as_username` and `use_subject_as_username` line,
    /// in order: its value and the index of its report.
    pub(super) identity: Vec<(IdentityOption, bool, usize)>,
    /// This listener's security settings, in force with
    /// `per_listener_settings true`.
    pub(super) security: SecurityScope,
    /// `listener_allow_anonymous` of this listener, whatever
    /// `per_listener_settings` says.
    pub(super) allow_anonymous: Option<bool>,
    /// `accept_protocol_versions` of this listener.
    pub(super) versions: Versions,
    /// `max_connections` of this listener (a listener setting in
    /// Mosquitto, whatever `per_listener_settings` says).
    pub(super) max_connections: Option<usize>,
    /// `protocol websockets`.
    pub(super) websocket: bool,
    /// `protocol http_api`: the web page of Mosquitto's state, not opened here.
    pub(super) page: bool,
    /// The reports of its `listener` and `http_dir` lines, restated for a page.
    page_lines: Vec<usize>,
    /// Each `websockets_origin` line, and the index of its report.
    pub(super) origins: Vec<(String, usize)>,
    /// `max_topic_alias` of this listener, of the same kind.
    pub(super) max_topic_alias: Option<u16>,
}

/// Mosquitto's two options that name a client by its certificate:
/// `use_identity_as_username` (its Common Name) and
/// `use_subject_as_username` (its subject).
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum IdentityOption {
    Identity,
    Subject,
}

impl IdentityOption {
    pub(super) const fn name(self) -> &'static str {
        match self {
            Self::Identity => "use_identity_as_username",
            Self::Subject => "use_subject_as_username",
        }
    }
}

/// Listener, transport security and process directives. Whether `directive` belongs to this family.
pub(super) fn directive_listener(acc: &mut Accumulator, line: &Line<'_>) -> bool {
    let Line {
        path,
        line_no,
        directive,
        rest,
        ..
    } = *line;
    match directive {
        "per_listener_settings" => match parse_bool(rest) {
            Some(true) if acc.security_set => acc.refused(
                line,
                "per_listener_settings true must precede every security setting \
                 (allow_anonymous, password_file, acl_file, plugin, \
                 allow_zero_length_clientid, auto_id_prefix)",
            ),
            Some(false) if acc.per_listener_settings => acc.refused(
                line,
                "per_listener_settings is `true` by an earlier line, and stays so \
                 in Mosquitto: keep one of the two lines",
            ),
            Some(value) => {
                acc.per_listener_settings = value;
                acc.same(
                    line,
                    if value {
                        "security settings apply to the listener they follow"
                    } else {
                        "security settings apply to every listener"
                    },
                );
            }
            None => acc.refused(line, "per_listener_settings expects `true` or `false`"),
        },
        "listener" => {
            let tokens: Vec<&str> = rest.split_whitespace().collect();
            if tokens.len() > 2 {
                acc.refused(
                    line,
                    "listener syntax is `listener PORT [BIND_ADDRESS_OR_HOST]`",
                );
                return true;
            }
            let Ok(port) = tokens[0].parse::<u16>() else {
                acc.refused(line, "invalid listener port");
                return true;
            };
            let bind = match tokens.get(1) {
                None => BindTo::Every,
                Some(raw) => match parse_bind(raw) {
                    Ok(bind) => bind,
                    Err(reason) => {
                        acc.refused(line, reason);
                        return true;
                    }
                },
            };
            acc.default_listener();
            acc.current = Some(acc.listeners.len());
            acc.listeners.push(ListenerAcc {
                origin: format!("{}:{line_no}", path.display()),
                page_lines: vec![acc.reports.len()],
                port: Some(port),
                bind: Some(bind.clone()),
                ..ListenerAcc::default()
            });
            acc.same(
                line,
                format!("listener on port {port}, {}", bind.describe()),
            );
        }
        "port" => match rest.parse::<u16>() {
            Ok(port) => {
                acc.default_listener().port = Some(port);
                acc.current = Some(0);
                acc.same(line, format!("default listener on port {port}"));
            }
            Err(_) => acc.refused(line, "invalid port number"),
        },
        "bind_address" => match parse_bind(rest) {
            Ok(bind) => {
                acc.same(line, format!("default listener {}", bind.describe()));
                acc.default_listener().bind = Some(bind);
                acc.current = Some(0);
            }
            Err(reason) => acc.refused(line, reason),
        },
        "socket_domain" => {
            let family = match rest {
                "ipv4" => Some(Family::Ipv4),
                "ipv6" => Some(Family::Ipv6),
                _ => None,
            };
            let Some(family) = family else {
                acc.refused(line, "socket_domain expects `ipv4` or `ipv6`");
                return true;
            };
            acc.listener().family = Some(family);
            acc.same(
                line,
                format!("this listener binds its {} addresses alone", family.name()),
            );
        }
        "protocol" => {
            let (status, reason) = match rest {
                "mqtt" => (
                    DirectiveStatus::Equivalent,
                    "native MQTT over TCP/TLS".to_owned(),
                ),
                "websockets" => (
                    DirectiveStatus::Equivalent,
                    "MQTT over WebSocket on this listener, and no MQTT without it".to_owned(),
                ),
                "http_api" => (DirectiveStatus::Translated, NO_PAGE.to_owned()),
                _ => (
                    DirectiveStatus::Blocking,
                    format!("protocol `{rest}` is unsupported (`mqtt` or `websockets`)"),
                ),
            };
            let listener = acc.listener();
            listener.websocket = rest == "websockets";
            listener.page = rest == "http_api";
            acc.record(line, status, reason);
        }
        "accept_protocol_versions" => {
            let levels: Vec<&str> = rest
                .split([',', ' ', '\t'])
                .filter(|level| !level.is_empty())
                .collect();
            let versions = Versions {
                v311: levels.contains(&"4"),
                v5: levels.contains(&"5"),
            };
            let refusal = if acc.current.is_none() {
                Some("accept_protocol_versions follows the `listener` line that it belongs to")
            } else if levels.is_empty() || levels.iter().any(|v| !["3", "4", "5"].contains(v)) {
                Some(
                    "accept_protocol_versions expects a list of 3 (MQTT 3.1), 4 (MQTT 3.1.1) and 5",
                )
            } else if !versions.v311 && !versions.v5 {
                Some(
                    "accept_protocol_versions 3: this version does not serve \
                     MQTT 3.1, and nobody could connect to the listener; add 4 \
                     (MQTT 3.1.1) or 5",
                )
            } else {
                None
            };
            if let Some(reason) = refusal {
                acc.refused(line, reason);
                return true;
            }
            acc.listener().versions = versions;
            if levels.contains(&"3") {
                acc.without_effect(line, "MQTT 3.1 (3) is not served in this version");
            } else {
                acc.same(
                    line,
                    "a CONNECT of another version is refused (return code 1, or \
                     0x84 in MQTT 5)",
                );
            }
        }
        "certfile" => {
            let p = line.file(rest);
            acc.listener().certfile = Some(p.clone());
            acc.same(line, format!("server certificate chain: {}", p.display()));
        }
        "keyfile" => {
            let p = line.file(rest);
            acc.listener().keyfile = Some(p.clone());
            acc.same(line, format!("server private key: {}", p.display()));
        }
        "cafile" => {
            let p = line.file(rest);
            acc.listener().cafile = Some(p.clone());
            acc.same(
                line,
                format!(
                    "CA bundle: {} (verifies client certificates when they are required)",
                    p.display()
                ),
            );
        }
        "require_certificate" => {
            if let Some(value) = acc.yes_or_no(line) {
                acc.listener().require_certificate = Some(value);
                acc.same(
                    line,
                    if value {
                        "mandatory client certificates, pinned by `mqttiumd_identities`"
                    } else {
                        "no client certificate: the server is authenticated, \
                         clients authenticate in MQTT"
                    },
                );
            }
        }
        "tls_version" => {
            let floor = match rest {
                "tlsv1.2" => TlsFloor::Tls12,
                "tlsv1.3" => TlsFloor::Tls13,
                _ => {
                    acc.refused(
                        line,
                        format!("tls_version `{rest}`: expected `tlsv1.2` or `tlsv1.3`"),
                    );
                    return true;
                }
            };
            let report = acc.reports.len();
            acc.listener().tls_version = Some((floor, report));
            acc.same(line, format!("minimum TLS version {}", floor.name()));
        }
        // A listener setting in Mosquitto. What it means depends on the
        // listener's transport, known once the file is read
        // (`resolve_identity_options`).
        "use_identity_as_username" | "use_subject_as_username" => {
            if let Some(value) = acc.yes_or_no(line) {
                let option = if directive == "use_identity_as_username" {
                    IdentityOption::Identity
                } else {
                    IdentityOption::Subject
                };
                let report = acc.reports.len();
                acc.listener().identity.push((option, value, report));
                acc.same(line, "read with the listener's transport");
            }
        }
        "mqttiumd_identities" => {
            let p = line.file(rest);
            acc.listener().identities = Some(p.clone());
            acc.same(
                line,
                format!("native mTLS identities/grants policy: {}", p.display()),
            );
        }
        "user" => {
            acc.user = Some(rest.to_owned());
            acc.same(
                line,
                format!("started as root, the broker runs as `{rest}`; otherwise no effect"),
            );
        }
        _ => return false,
    }
    true
}

/// The bind argument of `listener` or `bind_address`: a literal address,
/// or a host name resolved at start-up. A Unix socket path is refused.
fn parse_bind(raw: &str) -> Result<BindTo, String> {
    if let Ok(ip) = raw.parse::<IpAddr>() {
        return Ok(BindTo::Address(ip));
    }
    if raw.starts_with('/') {
        return Err("Unix socket listeners are not supported".to_owned());
    }
    let host_name = !raw.is_empty()
        && raw.len() <= 253
        && raw.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        });
    if host_name {
        Ok(BindTo::Host(raw.to_owned(), None))
    } else {
        Err(format!(
            "`{raw}` is neither an IPv4 or IPv6 address nor a host name"
        ))
    }
}

/// The lines about MQTT over WebSocket. Whether `directive` is one of them.
pub(super) fn directive_websocket(acc: &mut Accumulator, line: &Line<'_>) -> bool {
    let (status, reason) = match line.directive {
        // Its report is restated once the protocol of the listener is known.
        "websockets_origin" if !line.rest.is_empty() => {
            let origin = (line.rest.to_owned(), acc.reports.len());
            acc.listener().origins.push(origin);
            (
                DirectiveStatus::Equivalent,
                format!("requests from `{}` may open a connection", line.rest),
            )
        }
        "websockets_origin" => (DirectiveStatus::Blocking, "no origin".to_owned()),
        "packet_buffer_size" | "websockets_headers_size" => match line.rest.parse::<usize>() {
            Ok(bytes @ 256..=65_535) => {
                acc.request_bytes = Some((bytes, format!("{} {bytes}", line.directive)));
                (
                    DirectiveStatus::Translated,
                    format!(
                        "at most {bytes} bytes for the request that opens a \
                         WebSocket connection; the other buffers have their own \
                         sizes"
                    ),
                )
            }
            _ => (
                DirectiveStatus::Blocking,
                format!("{} must be 256..=65535", line.directive),
            ),
        },
        "websockets_log_level" => {
            acc.without_effect(line, "`log_type` says what is written");
            return true;
        }
        "http_dir" => {
            let report = acc.reports.len();
            acc.listener().page_lines.push(report);
            (
                DirectiveStatus::Blocking,
                "this broker gives no files over HTTP: a web server does".to_owned(),
            )
        }
        _ => return false,
    };
    acc.record(line, status, reason);
    true
}

/// What becomes of a listener with `protocol http_api`.
const NO_PAGE: &str = "`protocol http_api` is the web page of Mosquitto's own state, which this \
                       broker does not have: the listener is not opened";

/// The listeners of the configuration, in the order of the file: the
/// default listener first when `port` or `bind_address` gives it, then
/// one per `listener` line. Without either, Mosquitto's local-only mode:
/// 1883 on the loopback addresses, anonymous allowed unless written.
pub(super) fn resolve_listeners(acc: &mut Accumulator) -> Vec<ParsedListener> {
    acc.default_listener();
    let default_used = acc.listeners[0].port.is_some() || acc.listeners[0].bind.is_some();
    let local_only = acc.listeners.len() == 1 && !default_used;
    if !default_used && !local_only {
        // What precedes the first `listener` line configures Mosquitto's
        // default listener, which is not started here: refused, not lost.
        let default = &acc.listeners[0];
        let stray = [
            ("certfile", default.certfile.is_some()),
            ("keyfile", default.keyfile.is_some()),
            ("cafile", default.cafile.is_some()),
            ("require_certificate", default.require_certificate.is_some()),
            ("tls_version", default.tls_version.is_some()),
            ("mqttiumd_identities", default.identities.is_some()),
            ("crlfile", default.client_ca_lines.contains(&"crlfile")),
            ("capath", default.client_ca_lines.contains(&"capath")),
            (
                "use_identity_as_username",
                default
                    .identity
                    .iter()
                    .any(|&(option, ..)| option == IdentityOption::Identity),
            ),
            (
                "use_subject_as_username",
                default
                    .identity
                    .iter()
                    .any(|&(option, ..)| option == IdentityOption::Subject),
            ),
            ("max_connections", default.max_connections.is_some()),
            ("max_topic_alias", default.max_topic_alias.is_some()),
            ("protocol websockets", default.websocket),
            ("protocol http_api", default.page),
            ("websockets_origin", !default.origins.is_empty()),
            ("socket_domain", default.family.is_some()),
        ];
        for (name, set) in stray {
            if set {
                acc.errors.push(format!(
                    "`{name}` before the first `listener` line of its file \
                     applies to no listener (no `port` starts the default \
                     listener)"
                ));
            }
        }
    }
    let mut parsed = Vec::new();
    let mut admitted_by: Vec<(usize, &str)> = Vec::new();
    for index in 0..acc.listeners.len() {
        if index == 0 && !default_used && !local_only {
            continue;
        }
        let listener = &acc.listeners[index];
        let (port, bind) = if local_only {
            (1883, BindTo::Loopback)
        } else {
            (
                listener.port.unwrap_or(1883),
                listener.bind.clone().unwrap_or(BindTo::Every),
            )
        };
        let name = if index == 0 {
            format!("default listener (port {port})")
        } else {
            format!("listener {port} ({})", listener.origin)
        };
        if listener.page {
            acc.warnings.push(format!("{name}: {NO_PAGE}"));
            for &line in &listener.page_lines {
                acc.reports[line].status = DirectiveStatus::Translated;
                NO_PAGE.clone_into(&mut acc.reports[line].reason);
            }
            continue;
        }
        let bind = match listener.family {
            Some(family) if local_only => {
                acc.warnings.push(format!(
                    "socket_domain has no effect ({}): no line names a \
                     listener, and the broker serves 127.0.0.1 and ::1",
                    family.name()
                ));
                bind
            }
            Some(family) => bind.only(family).unwrap_or_else(|why| {
                acc.errors.push(format!("{name}: {why}"));
                BindTo::Every
            }),
            None => bind,
        };
        let transport = resolve_transport(acc, index, &name);
        resolve_identity_options(acc, index, &name, &transport);
        let websocket = resolve_websocket(acc, index);
        if acc.contradicts_itself(&acc.listeners[index]) {
            acc.errors.push(format!(
                "{name}: `allow_anonymous` and `listener_allow_anonymous` \
                 contradict each other (with `per_listener_settings true` both \
                 are about this listener): keep one"
            ));
        }
        let mut security = acc.effective_scope(index);
        security.allow_anonymous.get_or_insert(local_only);
        security.allow_zero_length_clientid.get_or_insert(true);
        security
            .auto_id_prefix
            .get_or_insert_with(|| DEFAULT_AUTO_ID_PREFIX.to_owned());
        let admitted = match (&transport, security.password_file.is_some()) {
            (ListenerTransport::Pinned(_), _) => {
                "clients identified by their pinned certificate connect"
            }
            (_, true) => "the users of the password file connect",
            (_, false) => "no client can connect on this listener (no password_file)",
        };
        admitted_by.push((index, admitted));
        parsed.push(ParsedListener {
            port,
            bind,
            transport,
            security,
            versions: acc.listeners[index].versions,
            max_connections: acc.listeners[index].max_connections,
            websocket,
            max_topic_alias: acc.listeners[index].max_topic_alias,
        });
    }
    if parsed.is_empty() {
        acc.errors
            .push("no listener serves MQTT: `protocol http_api` ones are not opened".to_owned());
    }
    if let Some((_, line)) = &acc.request_bytes
        && parsed.iter().all(|listener| listener.websocket.is_none())
    {
        acc.warnings.push(format!(
            "{line}: no listener has `protocol websockets`, and the broker \
             chooses the size of its other buffers"
        ));
    }
    // Who an `allow_anonymous false` leaves able to connect, on the
    // listeners its scope covers.
    for (report, listener) in std::mem::take(&mut acc.anonymous_off) {
        let mut cases: Vec<&str> = Vec::new();
        for (_, admitted) in admitted_by.iter().filter(|(index, _)| match listener {
            Some(listener) => listener == *index,
            None => acc.listeners[*index].allow_anonymous.is_none(),
        }) {
            if !cases.contains(admitted) {
                cases.push(admitted);
            }
        }
        if cases.is_empty() && listener.is_none() {
            cases.push("each listener has its own `listener_allow_anonymous`, which goes before");
        }
        if let Some(report) = acc.reports.get_mut(report)
            && !cases.is_empty()
        {
            report.reason = format!("anonymous clients refused; {}", cases.join("; "));
        }
    }
    let pinned = parsed
        .iter()
        .filter(|listener| matches!(listener.transport, ListenerTransport::Pinned(_)))
        .count();
    if pinned > 0 && parsed.len() > 1 {
        acc.errors.push(
            "the pinned-certificate listener (`require_certificate true` with \
             `mqttiumd_identities`) cannot be combined with another listener"
                .to_owned(),
        );
    }
    parsed
}

/// What the listener `index` asks of a client that speaks MQTT over WebSocket,
/// if its clients do. On another, `websockets_origin` has no effect, as in
/// Mosquitto.
fn resolve_websocket(acc: &mut Accumulator, index: usize) -> Option<WebSocket> {
    let listener = &mut acc.listeners[index];
    let origins = std::mem::take(&mut listener.origins);
    if listener.websocket {
        return Some(WebSocket {
            request_bytes: (acc.request_bytes.as_ref()).map_or(REQUEST_BYTES, |&(bytes, _)| bytes),
            origins: origins.into_iter().map(|(origin, _)| origin).collect(),
        });
    }
    for (origin, report) in origins {
        let why = "no effect on a listener without `protocol websockets`, as in Mosquitto";
        acc.warnings
            .push(format!("websockets_origin {origin}: {why}"));
        if let Some(report) = acc.reports.get_mut(report) {
            report.status = DirectiveStatus::Translated;
            why.clone_into(&mut report.reason);
        }
    }
    None
}

/// `use_identity_as_username` and `use_subject_as_username` of the listener
/// `index`, as Mosquitto 2.1.4 reads them, the last line of each in force:
/// without TLS neither has an effect; `false`, the default, identifies a
/// client by its User Name. Where a value would mean something this
/// listener does not do, the start is refused, saying why: `true` on a TLS
/// listener that asks for no client certificate (Mosquitto would identify
/// clients by one, and refuse those without), and `false` alone on the
/// pinned-certificate listener, which identifies every client by its
/// certificate.
fn resolve_identity_options(
    acc: &mut Accumulator,
    index: usize,
    name: &str,
    transport: &ListenerTransport,
) {
    let lines = std::mem::take(&mut acc.listeners[index].identity);
    let last = |option| {
        lines
            .iter()
            .rev()
            .find(|(o, _, _)| *o == option)
            .map(|(_, value, _)| *value)
    };
    let by_certificate = [IdentityOption::Identity, IdentityOption::Subject]
        .into_iter()
        .find(|option| last(*option) == Some(true));
    for &(option, value, report) in &lines {
        let reason = match (transport, value) {
            (ListenerTransport::Plain, true) => {
                "no effect on a listener without TLS, as in Mosquitto".to_owned()
            }
            (ListenerTransport::Pinned(_), true) => {
                "each client is identified by its pinned certificate (`mqttiumd_identities`)"
                    .to_owned()
            }
            (ListenerTransport::Pinned(_), false) if by_certificate.is_some() => format!(
                "no effect: `{} true` is in force",
                by_certificate.map_or("", IdentityOption::name)
            ),
            (ListenerTransport::Pinned(_), false) => {
                acc.errors.push(format!(
                    "{name}: `{} false` would identify clients by their User \
                     Name; on the pinned-certificate listener each client is \
                     identified by its certificate (`mqttiumd_identities`): \
                     remove the line or set it true",
                    option.name()
                ));
                "refused on the pinned-certificate listener".to_owned()
            }
            (ListenerTransport::ServerOnly { .. }, true) => {
                acc.errors.push(format!(
                    "{name}: `{} true` identifies clients by their client \
                     certificate, which this listener does not ask for (only a \
                     listener with `require_certificate true` and \
                     `mqttiumd_identities` takes client certificates): remove \
                     the line or set it false",
                    option.name()
                ));
                "refused on a listener without client certificates".to_owned()
            }
            (_, false) => "Mosquitto's default: a client is identified by its User Name".to_owned(),
        };
        if let Some(report) = acc.reports.get_mut(report) {
            report.reason = reason;
        }
    }
}

/// The transport of the listener `index`: plain TCP, TLS without client
/// certificate, or TLS with pinned client certificates.
fn resolve_transport(acc: &mut Accumulator, index: usize, name: &str) -> ListenerTransport {
    let client_certificates = acc.listeners[index].require_certificate == Some(true);
    for line in std::mem::take(&mut acc.listeners[index].client_ca_lines) {
        if client_certificates {
            acc.errors.push(format!(
                "{name}: `{line}` is not read: client certificates are checked \
                 with `cafile` and `mqttiumd_identities`"
            ));
        } else {
            acc.warnings.push(format!(
                "{name}: `{line}` has no effect: the listener asks for no client certificate"
            ));
        }
    }
    let listener = &acc.listeners[index];
    let any_tls = listener.certfile.is_some()
        || listener.keyfile.is_some()
        || listener.cafile.is_some()
        || listener.identities.is_some()
        || listener.require_certificate == Some(true)
        || listener.tls_version.is_some();
    if !any_tls {
        return ListenerTransport::Plain;
    }
    let (Some(cert), Some(key)) = (listener.certfile.clone(), listener.keyfile.clone()) else {
        acc.errors.push(format!(
            "{name}: TLS requires both `certfile` and `keyfile`"
        ));
        return ListenerTransport::Plain;
    };
    let floor = listener.tls_version.map(|(floor, _)| floor);
    let floor_report = listener.tls_version.map(|(_, report)| report);
    if listener.require_certificate == Some(true) {
        let (Some(client_ca), Some(identities)) =
            (listener.cafile.clone(), listener.identities.clone())
        else {
            acc.errors.push(format!(
                "{name}: `require_certificate true` requires `cafile` and \
                 `mqttiumd_identities` (pinned client certificates)"
            ));
            return ListenerTransport::Plain;
        };
        if acc.effective_scope(index).allow_anonymous == Some(true) {
            acc.errors.push(format!(
                "{name}: `allow_anonymous true` cannot be combined with pinned client certificates"
            ));
        }
        if acc.effective_scope(index).password_file.is_some() {
            acc.errors.push(format!(
                "{name}: `password_file` cannot be combined with pinned client certificates"
            ));
        }
        // Its sessions have no user name: the file's anonymous rules would
        // apply to every certificate, beside the pinned topic policy.
        if acc.effective_scope(index).acl_file.is_some() {
            acc.errors.push(format!(
                "{name}: `acl_file` cannot be combined with pinned client \
                 certificates (they carry their own topic policy, \
                 `mqttiumd_identities`)"
            ));
        }
        if floor == Some(TlsFloor::Tls12)
            && let Some(report) = floor_report.and_then(|report| acc.reports.get_mut(report))
        {
            report.status = DirectiveStatus::Translated;
            report.reason = "a listener that requires client certificates accepts TLS 1.3 only \
                             (the pinned-certificate profile, records 0035/0036)"
                .to_owned();
        }
        return ListenerTransport::Pinned(TlsFiles {
            cert,
            key,
            client_ca,
            identities,
        });
    }
    if listener.identities.is_some() {
        acc.errors.push(format!(
            "{name}: `mqttiumd_identities` requires `require_certificate true`"
        ));
    }
    ListenerTransport::ServerOnly {
        cert,
        key,
        floor: floor.unwrap_or(TlsFloor::Tls12),
    }
}

/// The authentication settings of the listeners, checked once every
/// listener is resolved: one access file for all of them, or none, the
/// check the start and a reload make (`auth::acl::listeners_access_file`).
pub(super) fn resolve_security(acc: &mut Accumulator, listeners: &[ParsedListener]) {
    if let Err(refusal) = crate::auth::acl::listeners_access_file(listeners) {
        acc.errors.push(refusal);
    }
}

/// The connection bound (`ParsedConfig::connections`), and the refusals of the
/// capacities and of the single-owner mode.
pub(super) fn resolve_connections(
    acc: &mut Accumulator,
    tls: bool,
    listeners: &[ParsedListener],
) -> Option<usize> {
    if acc.io_threads == Some(0) && tls {
        acc.errors
            .push("mqttiumd_io_threads 0 (single-owner) does not support TLS".to_owned());
    }
    acc.errors.extend(acc.settings.capacities.refusals());
    // The broker's bound: `global_max_connections`, and the sum of the
    // listeners' own when every one sets one; otherwise as many as it may
    // hold sessions.
    let per_listener: Option<usize> = listeners
        .iter()
        .map(|listener| listener.max_connections)
        .sum();
    let capacities = acc.settings.capacities.capacities();
    let listeners = per_listener.filter(|_| !listeners.is_empty());
    let global = acc.settings.max_connections.map(|max| max as usize);
    let bound = listeners.into_iter().chain(global).min()?;
    let bound = bound.clamp(1, Capacities::MOST_SESSIONS as usize);
    // Not written, the sessions are known at the start alone, which compares
    // them (`Limits::within_sessions`).
    if acc.settings.capacities.sessions.is_none() {
        return Some(bound);
    }
    let (connections, fewer) = capacities.connections(bound);
    acc.warnings.extend(fewer);
    Some(connections)
}

/// The bytes of such a request without `packet_buffer_size`, as in Mosquitto.
const REQUEST_BYTES: usize = 4_096;
