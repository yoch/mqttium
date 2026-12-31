//! The listeners of a run: their TLS files and addresses, and their sockets.
use super::*;

/// The listener with pinned client certificates is the only listener of
/// its run and offers no other way in: no anonymous access, no password
/// file, no credentials; and no access rules (`access`): its sessions have
/// no user name, so the rules' anonymous section would apply to every
/// certificate. Checked where the listeners of a run are prepared, so that
/// every way of starting one passes it: a configuration file, the command
/// line that secures a file's listener, a library caller. The refusal
/// names each conflict.
pub(super) fn pinned_alone(
    listeners: &[crate::security::ParsedListener],
    auth: &[crate::auth::gate::ListenerAuth],
    access: bool,
) -> Result<(), String> {
    let Some(index) = listeners.iter().position(|listener| {
        matches!(
            listener.transport,
            crate::security::ListenerTransport::Pinned(_)
        )
    }) else {
        return Ok(());
    };
    let listener = &listeners[index];
    let scope = auth.get(index);
    let mut conflicts = Vec::new();
    if listeners.len() > 1 {
        conflicts.push(format!("{} other listener(s)", listeners.len() - 1));
    }
    if listener.security.allow_anonymous == Some(true) || scope.is_some_and(|s| s.allow_anonymous) {
        conflicts.push("`allow_anonymous true`".to_owned());
    }
    if listener.security.password_file.is_some() || scope.is_some_and(|s| s.passwords.is_some()) {
        conflicts.push("`password_file`".to_owned());
    }
    if scope.is_some_and(|s| s.offered) {
        conflicts.push("credentials offered".to_owned());
    }
    if listener.security.acl_file.is_some() || access {
        conflicts.push("`acl_file` (access rules)".to_owned());
    }
    if conflicts.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "the pinned-certificate listener must be the only listener and offer no other way in; it has: {}",
            conflicts.join(", ")
        ))
    }
}

/// A listener of the run: its runtime form, and the addresses it binds.
pub(in crate::runtime) struct Endpoint {
    pub(in crate::runtime) runtime: ListenerRuntime,
    pub(in crate::runtime) bind: Bind,
}

/// The addresses a listener binds.
pub(in crate::runtime) struct Bind {
    pub(in crate::runtime) listener: security::ListenerId,
    pub(in crate::runtime) addresses: Vec<SocketAddr>,
    /// Whether the IPv6 address may be missing from the host: a listener
    /// on every interface, or on the loopback.
    pub(in crate::runtime) optional_v6: bool,
}

impl Endpoint {
    /// The single listener of a test run: `listen`, plain anonymous TCP or
    /// the pinned-certificate TLS of `security`.
    #[cfg(test)]
    pub(in crate::runtime) fn single(listen: SocketAddr, security: Option<&Security>) -> Vec<Self> {
        ListenerRuntime::single(security)
            .into_iter()
            .map(|runtime| Self {
                bind: Bind {
                    listener: runtime.id,
                    addresses: vec![listen],
                    optional_v6: false,
                },
                runtime,
            })
            .collect()
    }
}

/// The endpoints of the listeners, the identities of the one with client
/// certificates, and what to warn of.
pub(super) type Prepared = (Vec<Endpoint>, Option<Security>, Vec<String>);

/// Prepares the configured `listeners`, of which `file` gave what the command
/// line did not change: loads their TLS files and resolves their host names.
pub(super) fn prepare_listeners(
    listeners: &[crate::security::ParsedListener],
    file: Option<&crate::config::ParsedConfig>,
    auth: &[crate::auth::gate::ListenerAuth],
    access: bool,
    client_chain: crate::settings::ClientChain,
    room: security::PolicyRoom,
) -> Result<Prepared, Failure> {
    use crate::security::BindTo;
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, ToSocketAddrs};
    if let Err(reason) = pinned_alone(listeners, auth, access) {
        crate::console::err(format_args!("mqttiumd: {reason}"));
        return Err(Failure::plain("pinned_listener_not_alone"));
    }
    let mut endpoints = Vec::with_capacity(listeners.len());
    let mut pinned = None;
    let mut warnings = Vec::new();
    for (index, listener) in listeners.iter().enumerate() {
        let id = security::ListenerId(
            u16::try_from(index).map_err(|_| Failure::plain("listener_count"))?,
        );
        let port = listener.port;
        let (bind, optional_v6) = match &listener.bind {
            BindTo::Every => (
                vec![
                    SocketAddr::from((Ipv4Addr::UNSPECIFIED, port)),
                    SocketAddr::from((Ipv6Addr::UNSPECIFIED, port)),
                ],
                true,
            ),
            BindTo::Loopback => (
                vec![
                    SocketAddr::from((Ipv4Addr::LOCALHOST, port)),
                    SocketAddr::from((Ipv6Addr::LOCALHOST, port)),
                ],
                true,
            ),
            BindTo::Address(ip) => (vec![SocketAddr::new(*ip, port)], false),
            BindTo::Host(host, family) => {
                let mut addresses: Vec<SocketAddr> = (host.as_str(), port)
                    .to_socket_addrs()
                    .map(Iterator::collect)
                    .unwrap_or_default();
                addresses.retain(|address| family.is_none_or(|only| only.has(address.ip())));
                // IPv4 first, then IPv6, each once.
                addresses.sort_by_key(|address| (matches!(address.ip(), IpAddr::V6(_)), *address));
                addresses.dedup();
                if addresses.is_empty() {
                    crate::console::err(format_args!(
                        "mqttiumd: listener {port}: the host name `{host}` does not resolve"
                    ));
                    return Err(Failure::plain("listen_host_unresolved"));
                }
                (addresses, false)
            }
        };
        let tls = security::ListenerTls::load(&listener.transport, client_chain, room).map_err(
            |refusal| {
                let file = refusal.file(&listener.transport).display().to_string();
                let mut failure = Failure::plain(refusal.cause);
                failure.names.push((refusal.directive, file));
                if refusal.cause == "policy_capacity_exceeded" {
                    failure
                        .names
                        .push(("setting", "global_max_clients".to_owned()));
                }
                failure
            },
        )?;
        warnings.extend(tls.as_ref().and_then(|tls| tls.warning(listener)));
        let served = tls.as_ref().zip(listener.transport.pair());
        let served = served.map(|(tls, (cert, key))| security::Served {
            pair: tls.pair.clone(),
            cert: cert.to_owned(),
            key: key.to_owned(),
            port,
            by_file: file
                .and_then(|file| file.listeners.get(index))
                .is_some_and(|of_file| of_file.transport == listener.transport),
            authority: tls.security.as_ref().map(|s| s.authority.clone()),
        });
        let (tls, min_tls_version, security) = match tls {
            Some(tls) => (Some(tls.config), tls.min_version, tls.security),
            None => (None, rustls::ProtocolVersion::TLSv1_3, None),
        };
        let mode = if security.is_some() {
            SecurityMode::PinnedMtls
        } else if listener.security.password_file.is_some() {
            SecurityMode::Credential
        } else {
            SecurityMode::Open
        };
        pinned = pinned.or(security);
        endpoints.push(Endpoint {
            runtime: ListenerRuntime {
                id,
                mode,
                tls,
                min_tls_version,
                websocket: listener.websocket.clone().map(Arc::new),
                served,
                scope: listener.security.clone(),
                versions: listener.versions,
                max_connections: listener.max_connections,
                // As many as the memory has room for, once it is known.
                max_topic_alias: 0,
                // As many as the settings say once the run has them.
                open: 0,
                places: crate::net::Places::new(crate::settings::MAX_UNAUTHENTICATED),
                arriving: 0,
            },
            bind: Bind {
                listener: id,
                addresses: bind,
                optional_v6,
            },
        });
    }
    Ok((endpoints, pinned, warnings))
}

/// One listening socket: IPv6 sockets are IPv6-only, so that a listener on
/// every interface holds one IPv4 and one IPv6 socket, as Mosquitto does.
/// The connections not accepted yet wait in the longest queue the kernel
/// allows: it lowers the length asked for to its own bound
/// (`net.core.somaxconn` on Linux), and drops the connections past it.
pub(super) fn bind_socket(address: SocketAddr) -> std::io::Result<TcpListener> {
    let socket = socket2::Socket::new(
        socket2::Domain::for_address(address),
        socket2::Type::STREAM,
        None,
    )?;
    if address.is_ipv6() {
        socket.set_only_v6(true)?;
    }
    socket.set_reuse_address(true)?;
    socket.bind(&address.into())?;
    socket.listen(i32::MAX)?;
    Ok(socket.into())
}

/// Binds every address of every listener, in order. A listener of port 0
/// binds its other addresses on the port its first one received. A port
/// the process may not bind is refused with what it needs.
pub(super) fn bind_listeners(
    binds: &[Bind],
) -> Result<Vec<(security::ListenerId, TcpListener)>, Failure> {
    let mut sockets = Vec::new();
    for endpoint in binds {
        let mut port = None;
        for address in &endpoint.addresses {
            let mut address = *address;
            if address.port() == 0
                && let Some(port) = port
            {
                address.set_port(port);
            }
            match bind_socket(address) {
                Ok(socket) => {
                    port = Some(
                        socket
                            .local_addr()
                            .map_err(|_| Failure::plain("listen_address"))?
                            .port(),
                    );
                    sockets.push((endpoint.listener, socket));
                }
                // A host without IPv6 serves the listener on IPv4 alone.
                Err(error)
                    if endpoint.optional_v6
                        && address.is_ipv6()
                        && (error.kind() == std::io::ErrorKind::AddrNotAvailable
                            || error.raw_os_error() == Some(nix::libc::EAFNOSUPPORT)) => {}
                Err(error) => {
                    crate::console::err(format_args!(
                        "mqttiumd: listener {address}: {}",
                        crate::privileges::bind_refusal(address.port(), &error)
                    ));
                    return Err(Failure::plain(
                        if error.kind() == std::io::ErrorKind::PermissionDenied
                            && address.port() < 1024
                        {
                            "listen_port_needs_cap_net_bind_service"
                        } else {
                            "listen_unavailable"
                        },
                    ));
                }
            }
        }
    }
    Ok(sockets)
}

/// How the start-up report names what a listener exposes.
pub(super) fn listener_mode(listener: &ListenerRuntime) -> String {
    let transport = match (&listener.tls, listener.mode) {
        (None, _) => "plain TCP".to_owned(),
        (Some(_), SecurityMode::PinnedMtls) => "TLS 1.3, pinned client certificates".to_owned(),
        (Some(_), _) if listener.min_tls_version == rustls::ProtocolVersion::TLSv1_2 => {
            "TLS 1.2 and 1.3, no client certificate".to_owned()
        }
        (Some(_), _) => "TLS 1.3, no client certificate".to_owned(),
    };
    let transport = match listener.websocket {
        Some(_) => format!("WebSocket on {transport}"),
        None => transport,
    };
    let anonymous = listener.scope.allow_anonymous == Some(true);
    let passwords = listener.scope.password_file.is_some();
    let access = match (listener.mode, anonymous, passwords) {
        (SecurityMode::PinnedMtls, _, _) => "clients identified by their certificate",
        (_, true, true) => "passwords checked, anonymous clients accepted",
        (_, true, false) => "anonymous clients accepted",
        (_, false, true) => "passwords checked",
        (_, false, false) => "every client refused (no password_file, allow_anonymous false)",
    };
    if listener.tls.is_none() && passwords {
        format!("{transport}, {access}, credentials in clear")
    } else {
        format!("{transport}, {access}")
    }
}
