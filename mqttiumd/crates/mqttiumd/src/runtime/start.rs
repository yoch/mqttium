//! The start and the end of a run: the paths the store and the journal
//! may not share, the thread that accepts connections, the opening of
//! the store, the owner and the listener, the readiness report, the loop
//! of the runtime, and the shutdown of the writer and the shards.

use super::*;
use crate::connection_limit::ConnectionLimit;
use crate::service_manager::ServiceManager;
use mqttiumd_store_api::progress::Progress;

fn normalize_path_for_collision(path: &std::path::Path) -> PathBuf {
    if let (Some(parent), Some(name)) = (path.parent(), path.file_name()) {
        let dir = if parent.as_os_str().is_empty() {
            std::path::Path::new(".")
        } else {
            parent
        };
        if let Ok(canon) = std::fs::canonicalize(dir) {
            return canon.join(name);
        }
    }
    path.to_path_buf()
}

/// `path` with its longest existing ancestor resolved, every symbolic link
/// in it followed, and the rest of `path` appended: where the file would
/// be opened. Unchanged when no ancestor resolves or a component is `..`.
fn resolve_for_collision(path: &std::path::Path) -> PathBuf {
    let mut rest = Vec::new();
    let mut current = path;
    loop {
        let probe = if current.as_os_str().is_empty() {
            std::path::Path::new(".")
        } else {
            current
        };
        if let Ok(mut resolved) = std::fs::canonicalize(probe) {
            for name in rest.iter().rev() {
                resolved.push(name);
            }
            return resolved;
        }
        match (current.parent(), current.file_name()) {
            (Some(parent), Some(name)) => {
                rest.push(name);
                current = parent;
            }
            _ => return path.to_path_buf(),
        }
    }
}

fn path_with_suffix(path: &std::path::Path, suffix: &str) -> PathBuf {
    let mut os = path.as_os_str().to_os_string();
    os.push(suffix);
    PathBuf::from(os)
}

fn paths_collide_with_db(events: &std::path::Path, db: &std::path::Path) -> bool {
    let ev = normalize_path_for_collision(events);
    let ev_prev = path_with_suffix(&ev, ".previous");
    let resolved = resolve_for_collision(events);
    let resolved_prev = path_with_suffix(&resolved, ".previous");
    let db_norm = normalize_path_for_collision(db);
    let db_paths = [
        db_norm.clone(),
        path_with_suffix(&db_norm, "-wal"),
        path_with_suffix(&db_norm, "-shm"),
        path_with_suffix(&db_norm, ".mlog"),
        path_with_suffix(&db_norm, ".mlog.next"),
        path_with_suffix(&db_norm, ".writer-lock"),
    ];
    if db_paths
        .iter()
        .any(|p| *p == ev || *p == ev_prev || *p == resolved || *p == resolved_prev)
    {
        return true;
    }
    // The temporary directory of the log store, and anything inside it:
    // the store owns it, refuses to open when it holds other files, and
    // removes the files there named like its temporaries. Reached through
    // a symbolic link as well: an ancestor of the path is resolved.
    let temp_dir = path_with_suffix(&db_norm, ".mqttiumd-tmp");
    events
        .ancestors()
        .filter(|a| !a.as_os_str().is_empty())
        .any(|a| normalize_path_for_collision(a) == temp_dir)
        || resolved.ancestors().any(|a| a == temp_dir)
}

/// What a file of the run is, for a refusal that names it, and whether
/// another file of the run may take its name.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// The store, or one of its side files: the journal is checked against
    /// it by `paths_collide_with_db`.
    Store,
    /// The journal or its previous segment.
    Journal,
    /// A file the run reads and never writes, or a Mosquitto database.
    Kept,
}

/// A file of the run (`protected_files`).
struct Protected {
    kind: Kind,
    what: &'static str,
    path: PathBuf,
}

/// The files of a run another file of it may not take the place of: the
/// store and its side files (when the store is on disk), the journal and
/// its previous segment, the password and access files, and a Mosquitto
/// database found where Mosquitto would read it.
fn protected_files(config: &Config, store_on_disk: bool) -> Vec<Protected> {
    let mut files = Vec::new();
    let mut add = |kind, what, path: PathBuf| files.push(Protected { kind, what, path });
    if store_on_disk {
        add(Kind::Store, "the store", config.db.clone());
        for suffix in [
            "-wal",
            "-shm",
            ".mlog",
            ".mlog.next",
            ".writer-lock",
            ".mqttiumd-tmp",
        ] {
            add(
                Kind::Store,
                "a file of the store",
                path_with_suffix(&config.db, suffix),
            );
        }
    }
    if let Some(journal) = &config.events {
        add(Kind::Journal, "the journal", journal.clone());
        add(
            Kind::Journal,
            "the journal's previous segment",
            path_with_suffix(journal, ".previous"),
        );
    }
    for listener in &config.listeners {
        if let Some(path) = &listener.security.password_file {
            add(Kind::Kept, "the password file", path.clone());
        }
        if let Some(path) = &listener.security.acl_file {
            add(Kind::Kept, "the access file", path.clone());
        }
    }
    if let Some(found) = &config.settings.mosquitto_db {
        add(Kind::Kept, "the Mosquitto database", found.clone());
    }
    files
}

/// Whether `a` and `b` name one file: the same path once their directory
/// and their links are resolved, or the same existing file.
fn same_file(a: &std::path::Path, b: &std::path::Path) -> bool {
    use std::os::unix::fs::MetadataExt as _;
    let forms = |path| {
        [
            normalize_path_for_collision(path),
            resolve_for_collision(path),
        ]
    };
    let (a_forms, b_forms) = (forms(a), forms(b));
    a_forms.iter().any(|form| b_forms.contains(form))
        || matches!(
            (std::fs::metadata(a), std::fs::metadata(b)),
            (Ok(x), Ok(y)) if (x.dev(), x.ino()) == (y.dev(), y.ino())
        )
}

/// Whether `path` names `file`, or lies inside it (the store's temporary
/// directory).
fn names(path: &std::path::Path, file: &Protected) -> bool {
    path.ancestors()
        .filter(|ancestor| !ancestor.as_os_str().is_empty())
        .any(|ancestor| same_file(ancestor, &file.path))
}

/// The paths a run must not write, decided before anything is written: the
/// `pid_file` may name no file of the run (`protected_files`); the journal,
/// either of its segments, no other one; and the store on disk, no file the
/// run keeps as it is. A collision refuses the start, naming both.
fn check_written_paths(config: &Config, store_on_disk: bool) -> Result<(), Failure> {
    let files = protected_files(config, store_on_disk);
    let refuse = |what: &str, path: &std::path::Path, file: &Protected, code| {
        crate::console::err(format_args!(
            "mqttiumd: {what} {} is {} {}: name another path",
            path.display(),
            file.what,
            file.path.display()
        ));
        Err(Failure::plain(code))
    };
    if let Some(pid_file) = &config.settings.pid_file
        && let Some(file) = files.iter().find(|file| names(pid_file, file))
    {
        return refuse("pid_file", pid_file, file, "pid_file_refused");
    }
    if let Some(journal) = &config.events {
        if store_on_disk && paths_collide_with_db(journal, &config.db) {
            let store = &files[0];
            return refuse("the journal", journal, store, "events_db_path_collision");
        }
        for segment in [journal.clone(), path_with_suffix(journal, ".previous")] {
            if let Some(file) = files
                .iter()
                .find(|file| file.kind == Kind::Kept && names(&segment, file))
            {
                return refuse("the journal", &segment, file, "events_db_path_collision");
            }
        }
    }
    for store in files.iter().filter(|file| file.kind == Kind::Store) {
        if let Some(file) = files
            .iter()
            .find(|file| file.kind == Kind::Kept && names(&store.path, file))
        {
            return refuse(store.what, &store.path, file, "store_path_collision");
        }
    }
    Ok(())
}

/// Prepares the process right after the configuration is read and before
/// anything is opened: started as root, the broker drops to `user` (by
/// default `mosquitto`) in the fixed order of `privileges`; otherwise
/// `user` has no effect. The `pid_file` returned is written once the
/// listeners are bound, as the user the drop left (`run_inner_with`), and
/// removed when the run ends.
fn prepare_process(config: &Config) -> Result<Option<crate::privileges::PidFile>, Failure> {
    use crate::privileges::{Refused, System, start_process};
    match start_process(
        &mut System,
        config.user.as_deref(),
        config.settings.pid_file.as_deref(),
    ) {
        Ok((_, pid_file)) => Ok(pid_file),
        Err(Refused::Drop(reason)) => {
            crate::console::err(format_args!("mqttiumd: {reason}"));
            Err(Failure::plain("privilege_drop_refused"))
        }
        Err(Refused::PidFile(reason)) => pid_file_refused(&reason),
    }
}

fn pid_file_refused<T>(reason: &str) -> Result<T, Failure> {
    crate::console::err(format_args!("mqttiumd: {reason}"));
    Err(Failure::plain("pid_file_refused"))
}

/// The listener with pinned client certificates is the only listener of
/// its run and offers no other way in: no anonymous access, no password
/// file, no credentials; and no access rules (`access`): its sessions have
/// no user name, so the rules' anonymous section would apply to every
/// certificate. Checked where the listeners of a run are prepared, so that
/// every way of starting one passes it: a configuration file, the command
/// line that secures a file's listener, a library caller. The refusal
/// names each conflict.
fn pinned_alone(
    listeners: &[crate::config::ParsedListener],
    auth: &[crate::auth::gate::ListenerAuth],
    access: bool,
) -> Result<(), String> {
    let Some(index) = listeners.iter().position(|listener| {
        matches!(
            listener.transport,
            crate::config::ListenerTransport::Pinned(_)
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

/// Routes the signals the broker answers to this run: SIGINT and SIGTERM
/// stop it, and the others ask what `Requests` names where the caller
/// blocked them (`crate::signals`).
fn install_signals(
    cancel: &Arc<AtomicBool>,
    stop: &crate::wake::StopWaiter,
    requests: &crate::signals::Requests,
) -> Result<crate::signals::Routed, Failure> {
    crate::signals::install(cancel, stop, requests).map_err(Failure::plain)
}

/// A listener of the run: its runtime form, and the addresses it binds.
pub(super) struct Endpoint {
    pub(super) runtime: ListenerRuntime,
    pub(super) bind: Bind,
}

/// The addresses a listener binds.
pub(super) struct Bind {
    pub(super) listener: security::ListenerId,
    pub(super) addresses: Vec<SocketAddr>,
    /// Whether the IPv6 address may be missing from the host: a listener
    /// on every interface, or on the loopback.
    pub(super) optional_v6: bool,
}

impl Endpoint {
    /// The single listener of a test run: `listen`, plain anonymous TCP or
    /// the pinned-certificate TLS of `security`.
    #[cfg(test)]
    pub(super) fn single(listen: SocketAddr, security: Option<&Security>) -> Vec<Self> {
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
type Prepared = (Vec<Endpoint>, Option<Security>, Vec<String>);

/// Prepares the configured `listeners`, of which `file` gave what the command
/// line did not change: loads their TLS files and resolves their host names.
fn prepare_listeners(
    listeners: &[crate::config::ParsedListener],
    file: Option<&crate::config::ParsedConfig>,
    auth: &[crate::auth::gate::ListenerAuth],
    access: bool,
    client_chain: security::ClientChain,
    room: security::PolicyRoom,
) -> Result<Prepared, Failure> {
    use crate::config::BindTo;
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
                // As many as the settings say once the run has them.
                open: 0,
                places: crate::net::Places::new(security::MAX_UNAUTHENTICATED),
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
fn bind_socket(address: SocketAddr) -> std::io::Result<TcpListener> {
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
fn bind_listeners(binds: &[Bind]) -> Result<Vec<(security::ListenerId, TcpListener)>, Failure> {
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
fn listener_mode(listener: &ListenerRuntime) -> String {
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

/// The start-up pass of the access policy over the recovered store, after
/// recovery and receipt registration and before any delivery or listener
/// starts (`Runtime::reload_startup_begin`): bounded by the start-up
/// timeout (`mqttiumd_startup_timeout`), it fails closed.
fn reconcile_at_startup(
    runtime: &mut Runtime<'_>,
    cancel: &AtomicBool,
    manager: &ServiceManager,
) -> Result<(), Failure> {
    runtime.reload_startup_begin()?;
    let bound = runtime.limits.settings.bounds.startup;
    let mut deadline = Instant::now() + bound;
    let mut reached = runtime.reload_reached();
    while runtime.reload.event.is_some() {
        // The queues it reads and the sessions it ends are as many as the
        // store holds: it is given up for lack of progress.
        let now = runtime.reload_reached();
        if now != reached {
            reached = now;
            deadline = Instant::now() + bound;
            manager.extend(bound);
        }
        if Instant::now() >= deadline {
            return Err(Failure::plain("startup_reconcile_deadline"));
        }
        registration_pass(runtime, cancel)?;
        runtime.reload_progress(Instant::now())?;
        if runtime.reload.event.is_some() {
            thread::sleep(Duration::from_millis(1));
        }
    }
    Ok(())
}

impl Config {
    /// Whether this run writes a store on the disk.
    #[must_use]
    pub fn stores_on_disk(&self) -> bool {
        matches!(
            self.storage_mode,
            crate::writer::StorageMode::Durable
                | crate::writer::StorageMode::Log
                | crate::writer::StorageMode::Volatile {
                    snapshot_interval: Some(_),
                }
        ) || self.require_existing_db
    }
}

pub fn run(config: Config) -> Result<(), Failure> {
    let descriptors = crate::descriptors::raise();
    crate::descriptors::size_table(
        descriptors,
        config
            .limits
            .connections
            .min(config.settings.capacities.capacities().sessions()),
        crate::net::polls(),
        config.listeners.len(),
    );
    // The privilege drop comes next: before any thread (the signal waiter
    // below) and before anything is opened. The `pid_file` is written once
    // the listeners are bound and lives as long as the run.
    let mut pid_file = prepare_process(&config)?;
    // Before any thread of the run exists.
    let cancel = Arc::new(AtomicBool::new(false));
    let asked = crate::wake::StopWaiter::default();
    let reload = super::reload::Reload {
        source: config.reload.clone(),
        retain_source_ignored: !config.settings.check_retain_source,
        ..Default::default()
    };
    // Signalled until the run returns.
    let _routed = install_signals(&cancel, &asked, &reload.requests())?;
    let disk_db_active = config.stores_on_disk();
    check_written_paths(&config, disk_db_active)?;
    // The store's existing files are made 0600 again, as the user the run
    // runs as and before the store is opened; the start-up report and the
    // journal name each file changed, or warn of one it could not change.
    let store_modes = if disk_db_active {
        crate::config::tighten_store_files(&config.db)
    } else {
        crate::config::StoreFileModes::default()
    };
    for (file, mode) in &store_modes.tightened {
        crate::console::err(format_args!(
            "mqttiumd: {} had mode {mode:04o}: changed to 0600",
            file.display()
        ));
    }
    for warning in &store_modes.warnings {
        crate::console::err(format_args!("mqttiumd: warning: {warning}"));
    }
    let settings = config.settings.applied();
    let (mut limits, fewer) = config
        .limits
        .with_settings(settings)
        .within_sessions(&settings.capacities);
    let quiet = config.settings.log_type_none;
    let journal = crate::events::Journal {
        file: config.events.clone().filter(|_| !quiet),
        sinks: if quiet {
            Vec::new()
        } else {
            config.sinks.clone()
        },
        max_bytes: usize::try_from(config.settings.events_max_bytes).unwrap_or(usize::MAX),
        queue_bytes: usize::try_from(config.settings.events_queue_bytes).unwrap_or(usize::MAX),
        none: quiet || config.settings.log_dest_none,
        timestamps: config.settings.log_timestamp,
    };
    let events = Events::start(&journal, config.event_level)
        .map_err(event_failure)?
        .with_connection_messages(limits.settings.connection_messages);
    let _journal = events.until_the_end();
    // The start-up report's warnings, in the journal as well.
    for warning in config
        .settings
        .startup_warnings
        .0
        .iter()
        .chain(&store_modes.warnings)
    {
        events
            .emit("startup_warning", json!({"details": {"warning": warning}}))
            .map_err(event_failure)?;
    }
    for (file, mode) in &store_modes.tightened {
        events
            .emit(
                "store_file_mode_tightened",
                json!({"details": {
                    "path": file.display().to_string(),
                    "previous_mode": format!("{mode:04o}"),
                    "mode": "0600",
                }}),
            )
            .map_err(event_failure)?;
    }
    // A Mosquitto database where the configuration places it is never
    // opened: the journal says so.
    if let Some(found) = &config.settings.mosquitto_db {
        events
            .emit(
                "mosquitto_db_found",
                json!({"details": {
                    "path": found.display().to_string(),
                    "read": false,
                    "effect": "nothing is imported from it",
                }}),
            )
            .map_err(event_failure)?;
    }
    // The experimental single-owner mode (`configure_single_owner`) serves
    // plain TCP without delivery shards: a library caller is refused here,
    // before anything is opened, as the command line refuses it.
    let any_tls = config
        .listeners
        .iter()
        .any(|listener| !matches!(listener.transport, crate::config::ListenerTransport::Plain));
    if crate::net::single_owner() && (any_tls || config.delivery_shards > 0) {
        let failure = Failure::plain("single_owner_unsupported");
        let _ = events.emit("startup_or_runtime_refused", failure.fields());
        return Err(failure);
    }
    let (endpoints, security, out_of_date) = match prepare_listeners(
        &config.listeners,
        config.reload.as_ref().map(|source| &source.loaded),
        &config.auth,
        config.access.is_some(),
        config.settings.client_chain,
        security::PolicyRoom::of(config.settings.capacities.capacities().sessions),
    ) {
        Ok(prepared) => prepared,
        Err(failure) => {
            let _ = events.emit("startup_or_runtime_refused", failure.fields());
            return Err(failure);
        }
    };
    for warning in fewer.into_iter().chain(out_of_date) {
        crate::console::err(format_args!("mqttiumd: warning: {warning}"));
        events
            .emit("startup_warning", json!({"details": {"warning": warning}}))
            .map_err(event_failure)?;
    }
    // The connections of the run are those its descriptors leave room for,
    // and its memory where the configuration gives no number.
    let sockets = endpoints.iter().map(|e| e.bind.addresses.len()).sum();
    let polls = crate::net::polls();
    let (files, scarce) = crate::descriptors::fit(descriptors, limits.connections, polls, sockets);
    if let Some(warning) = scarce.filter(|_| limits.written) {
        crate::console::err(format_args!("mqttiumd: warning: {warning}"));
        events
            .emit("startup_warning", json!({"details": {"warning": warning}}))
            .map_err(event_failure)?;
    }
    let memory = crate::stored_memory::memory_bytes();
    let served = ConnectionLimit::of(&limits, files, memory, any_tls);
    if served.connections < limits.connections {
        limits = Limits::new(served.connections).with_settings(limits.settings);
    }
    limits.connections_bound = served.bound;
    events
        .emit(
            "starting",
            json!({
                "details": {
                    "test_hooks": cfg!(feature="test-hooks"),
                    "sqlite_kill_points": mqttiumd_store_sqlite::KILL_POINTS_ENABLED,
                },
            }),
        )
        .map_err(event_failure)?;
    let policy = security
        .as_ref()
        .map(|security| security.policy.storage().clone());
    let stored = crate::stored_memory::Sizing::at_start(
        config.settings.stored_messages_limit,
        config.storage_mode,
        &config.db,
    )
    .map_err(|failure| refused(&events, failure))?;
    events
        .emit(
            "stored_messages_limit",
            json!({"details": stored.details()}),
        )
        .map_err(event_failure)?;
    if let Some(warning) = stored.warning() {
        crate::console::err(format_args!("mqttiumd: warning: {warning}"));
        events
            .emit("startup_warning", json!({"details": {"warning": warning}}))
            .map_err(event_failure)?;
    }
    let store_limits = stored.limits(limits.capacities());
    let mut line = format!(
        "{}, connections {} ({})",
        config.settings.capacities.line(),
        served.connections,
        served.bound
    );
    if let Some(short) = stored.short_of(limits.capacities()) {
        line = format!("{line}; {short}");
    }
    crate::console::err(format_args!("mqttiumd: limits: {line}"));
    let delivery_shards = config
        .delivery_shards
        .min(crate::delivery_shard::MAX_DELIVERY_SHARDS);
    let transit = crate::stored_memory::Transit::at_start(
        config.settings.transit_messages_limit,
        delivery_shards,
    )
    .map_err(|failure| refused(&events, failure))?;
    limits.settings.outgoing_bytes = transit.outgoing();
    limits.settings.arriving_bytes = transit.arriving();
    limits.settings.accepting_bytes = transit.accepting();
    events
        .emit(
            "transit_messages_limit",
            json!({"details": transit.details()}),
        )
        .map_err(event_failure)?;
    let use_direct = matches!(
        config.storage_mode,
        crate::writer::StorageMode::Volatile { .. }
    ) && delivery_shards == 0;
    // The writer's store serves its retained replay under the policy, with
    // `check_retain_source` (record 0081).
    let store_access = config
        .access
        .clone()
        .map(|access| crate::auth::acl::writer_policy(access, config.settings.check_retain_source));
    let mut stop = StopWait::new(
        limits.settings.bounds.stop,
        events.clone(),
        config.service_manager,
        asked,
    );
    if use_direct {
        // The store opens on this thread: another one looks at it.
        let opening = Progress::until(Arc::clone(&cancel));
        let opened = beside(
            {
                let (manager, opening) = (stop.manager().clone(), opening.clone());
                let mut steps = 0;
                move || {
                    if opening.steps() != steps {
                        steps = opening.steps();
                        manager.extend(limits.settings.bounds.startup);
                    }
                }
            },
            || {
                DirectWriter::open(
                    &opening,
                    config.db,
                    events.clone(),
                    config.hooks.clone(),
                    cancel.clone(),
                    policy,
                    config.require_existing_db,
                    config.storage_mode,
                    store_limits,
                    limits.settings.bounds.clock,
                )
            },
        );
        let (mut direct, boot) = opened.map_err(|failure| refused(&events, failure))?;
        if let Some(access) = store_access {
            direct.set_access(access);
        }
        let result = run_inner_with(
            endpoints,
            config.hooks,
            &events,
            cancel.clone(),
            StoreHandle::Direct(&mut direct),
            Some(boot),
            security,
            limits,
            0,
            &mut stop,
            config.auth.clone(),
            config.access.clone(),
            reload,
            pid_file.as_mut(),
        );
        return finish_direct(direct, &events, &cancel, result, &mut stop);
    }
    let mut writer = Writer::spawn_with_access(
        config.db,
        events.clone(),
        config.hooks.clone(),
        cancel.clone(),
        policy,
        config.require_existing_db,
        config.storage_mode,
        delivery_shards,
        store_access,
        config.settings.log_checkpoint_bytes,
        store_limits,
        limits.settings.bounds.clock,
    )
    .map_err(|failure| refused(&events, failure))?;
    let result = run_inner_with(
        endpoints,
        config.hooks,
        &events,
        cancel.clone(),
        StoreHandle::Threaded(&mut writer),
        None,
        security,
        limits,
        delivery_shards,
        &mut stop,
        config.auth,
        config.access.clone(),
        reload,
        pid_file.as_mut(),
    );
    finish_threaded_within(&mut writer, &events, &cancel, result, &mut stop)
}

/// Runs `work`, which blocks this thread on the store, while another thread
/// looks at it every 100 ms.
fn beside<T>(mut look: impl FnMut() + Send, work: impl FnOnce() -> T) -> T {
    /// Ends the other thread, whether `work` returns or unwinds.
    struct Done<'a>(&'a AtomicBool, Option<thread::Thread>);
    impl Drop for Done<'_> {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
            if let Some(looking) = &self.1 {
                looking.unpark();
            }
        }
    }
    let done = AtomicBool::new(false);
    thread::scope(|scope| {
        // Without that thread the work is done all the same, unseen.
        let looking = thread::Builder::new()
            .name("mqttiumd-progress".into())
            .spawn_scoped(scope, || {
                while !done.load(Ordering::Acquire) {
                    thread::park_timeout(Duration::from_millis(100));
                    look();
                }
            })
            .ok();
        let _done = Done(&done, looking.map(|looking| looking.thread().clone()));
        work()
    })
}

/// The steps of the end of a threaded run, each journalled as a
/// `shutdown_step` when it is reached (Lot 14, slice 1). A clean stop of a
/// writer that entered its loop has reached all five; any other is
/// incomplete. A writer that ended in its start-up took no command: its
/// Stop has nothing to answer for.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct StopSteps {
    /// Every delivery shard thread was joined (vacuous without shards).
    pub(super) shards_joined: bool,
    /// The coordinator asked the writer to stop: from here on no shard can
    /// submit to the writer.
    pub(super) requested: bool,
    /// The writer's request lane took `Request::Stop`, behind the work it
    /// had already accepted.
    pub(super) accepted: bool,
    /// The writer read Stop and answered `Response::Stopped`.
    pub(super) consumed: bool,
    /// The writer thread was joined.
    pub(super) writer_joined: bool,
}

impl StopSteps {
    fn reach(&mut self, events: &Events, step: &'static str) {
        let flag = match step {
            "shards_joined" => &mut self.shards_joined,
            "writer_stop_requested" => &mut self.requested,
            "writer_stop_accepted" => &mut self.accepted,
            "writer_stop_consumed" => &mut self.consumed,
            _ => &mut self.writer_joined,
        };
        if !*flag {
            *flag = true;
            let _ = events.emit("shutdown_step", json!({"details": {"step": step}}));
        }
    }

    /// Whether the stop is clean, for a writer that `entered` its loop or
    /// not: an unanswered Stop leaves unknown only the outcome of what a
    /// writer that entered its loop may have accepted.
    fn clean(self, entered: bool) -> bool {
        self.shards_joined
            && self.requested
            && self.writer_joined
            && (!entered || (self.accepted && self.consumed))
    }
}

/// The coordinator's record of a step of the writer's stop, with the
/// closed shard lanes counted on the lanes.
fn trace_writer_step(action: &'static str, writer: &Writer) -> crate::model_trace::Record {
    crate::model_trace::Record::new(
        crate::model_trace::Actor::Coord,
        action,
        json!({ "closed": writer.closed_shard_lanes() }),
    )
}

/// The end of a run on the writer thread: the writer is stopped after the
/// work it accepted, joined, and `stopped` is journalled only for a clean
/// release.
#[cfg(test)]
pub(super) fn finish_threaded(
    writer: &mut Writer,
    events: &Events,
    cancel: &AtomicBool,
    result: Result<(), Failure>,
) -> Result<(), Failure> {
    let mut stop = StopWait::for_test(events, stop_bound_for_test());
    stop.follow(&StoreHandle::Threaded(writer));
    if matches!(&result, Err(failure) if failure.code == SHARD_DEADLINE) {
        stop.given_up();
    }
    finish_threaded_within(writer, events, cancel, result, &mut stop)
}

/// [`finish_threaded`], the writer awaited as `stop` says.
pub(super) fn finish_threaded_within(
    writer: &mut Writer,
    events: &Events,
    cancel: &AtomicBool,
    result: Result<(), Failure>,
    stop: &mut StopWait,
) -> Result<(), Failure> {
    if let Err(failure) = &result {
        let _ = events.emit("startup_or_runtime_refused", failure.fields());
    }
    // A start refused because the store gave no answer for a whole bound:
    // the same store is not waited for another.
    if matches!(&result, Err(failure) if STORE_GAVE_NO_ANSWER.contains(&failure.code)) {
        stop.store_is_silent();
    }
    cancel.store(true, Ordering::Relaxed);
    stop.enter(StopPhase::Writer);
    let mut steps = StopSteps::default();
    // A phase left incomplete was reported: the writer joining after it
    // does not make the stop clean.
    let shard_left = matches!(&result, Err(failure) if failure.code == SHARD_DEADLINE);
    let whole = stop.is_clean();
    if !shard_left {
        steps.reach(events, "shards_joined");
    }
    steps.reach(events, "writer_stop_requested");
    crate::model_trace::emit(|| Some(trace_writer_step("WriterRequestStop", writer)));
    // Closed before Stop can be accepted: a shard's submission either
    // precedes Stop in the writer's lanes or is refused.
    writer.close_shard_lanes();
    // Stop is queued after already accepted work. No accepted command is called rejected.
    let drain = |writer: &mut Writer, steps: &mut StopSteps| {
        while let Ok(response) = writer.receiver.try_recv() {
            if matches!(response, Response::Stopped) {
                steps.reach(events, "writer_stop_consumed");
                crate::model_trace::emit(|| {
                    Some(
                        crate::model_trace::Record::new(
                            crate::model_trace::Actor::Coord,
                            "StoppedRead",
                            json!({}),
                        )
                        .recv(crate::model_trace::Cause::Named("writer-stopped".into())),
                    )
                });
            }
        }
        while writer.control_receiver.try_recv().is_ok() {}
    };
    while !writer.is_finished() && stop.goes_on(writer.ending.steps(), 1) {
        if !steps.accepted && writer.sender.try_send(Request::Stop).is_ok() {
            steps.reach(events, "writer_stop_accepted");
            crate::model_trace::emit(|| {
                Some(
                    trace_writer_step("WriterAcceptStop", writer)
                        .send(crate::model_trace::Cause::Named("writer-stop".into())),
                )
            });
        }
        drain(writer, &mut steps);
        crate::delivery_shard::stop_wait_pause();
    }
    #[cfg(test)]
    if let Some(seam) = AT_WRITER_DEADLINE.with(|seam| seam.borrow_mut().take()) {
        seam(writer);
    }
    if !writer.is_finished() {
        crate::model_trace::emit(|| {
            Some(crate::model_trace::Record::new(
                crate::model_trace::Actor::Coord,
                "CoordWriterIncomplete",
                json!({ "code": "writer_deadline" }),
            ))
        });
        let _ = events.emit(
            "shutdown_incomplete",
            json!({"details":{"code":"writer_deadline","accepted_outcome":"unknown"}}),
        );
        // A failure of the run, journalled above before the stop began,
        // stays its outcome: the writer left behind is reported after it,
        // never in its place.
        return result.and(Err(Failure::plain("writer_shutdown_deadline")));
    }
    let writer_result = writer.join_finished();
    crate::model_trace::emit(|| {
        Some(crate::model_trace::Record::new(
            crate::model_trace::Actor::Coord,
            "WriterJoin",
            json!({ "result": if writer_result.is_ok() { "ok" } else { "err" } }),
        ))
    });
    // The answer to Stop may still be in the lane of the writer that ended:
    // read once it is joined, so every reply it published is seen, even
    // one published after the last read of the loop.
    drain(writer, &mut steps);
    steps.reach(events, "writer_joined");
    // Read once the writer is joined: its last word on its start-up.
    let clean = steps.clean(writer.entered_its_loop());
    let writer_result = settle_journal(events, writer_result);
    if writer_result.is_ok() && clean && whole {
        let stopped = journal_stopped(events);
        crate::model_trace::emit(|| stopped.is_err().then(|| trace_report(false, false)));
        if let Err(failure) = stopped {
            // The first refusal stays the run's result.
            return result.and(Err(failure));
        }
    } else if writer_result.is_ok() && !clean && !shard_left {
        // The writer ended without answering the Stop it was given: what it
        // had accepted before it is not known to be done.
        let _ = events.emit(
            "shutdown_incomplete",
            json!({"details":{"code":"writer_stop_unconsumed","accepted_outcome":"unknown"}}),
        );
        return result.and(Err(Failure::plain("writer_stop_unconsumed")));
    }
    // Here `stopped` was written exactly when the stop was clean.
    crate::model_trace::emit(|| {
        Some(trace_report(
            writer_result.is_ok() && clean && whole,
            result.is_ok() && writer_result.is_ok(),
        ))
    });
    result.and(writer_result)
}

/// The coordinator's record of the outcome `finish_threaded` returns:
/// whether the journal's `stopped` record was written, and whether the
/// result is a success. Only both make a clean outcome.
fn trace_report(stopped_journalled: bool, result_ok: bool) -> crate::model_trace::Record {
    let clean = stopped_journalled && result_ok;
    crate::model_trace::Record::new(
        crate::model_trace::Actor::Coord,
        "CoordReport",
        json!({
            "outcome": if clean { "clean" } else { "incomplete" },
            "stopped_journalled": stopped_journalled,
            "result": if result_ok { "ok" } else { "err" },
        }),
    )
}
/// How long an acceptor waits before it accepts again after a failure that
/// passes. Without descriptors `accept` fails at once, whether a client
/// waits or not: the pause keeps the thread from spinning, and bounds how
/// late it finds a descriptor returned, or the stop.
const ACCEPT_PAUSE: Duration = Duration::from_millis(100);
/// The shortest time between two `accept_stalled` records of one listening
/// socket.
const ACCEPT_STALLED_INTERVAL: Duration = Duration::from_secs(30);

/// What an acceptor's thread sends in place of a connection.
#[derive(Clone, Copy, Debug)]
pub(super) enum AcceptFailure {
    /// `accept` failed for good: the run ends (`accept_failed`).
    Ended,
    /// `accept` fails for now and is tried again: reported, at most once
    /// per `ACCEPT_STALLED_INTERVAL`.
    Stalled(AcceptStall),
}

/// An `accept_stalled` record.
#[derive(Clone, Copy, Debug)]
pub(super) struct AcceptStall {
    address: SocketAddr,
    cause: nix::errno::Errno,
    /// The accepts that failed since the previous record, this one
    /// included.
    failures: u64,
}

impl AcceptStall {
    fn journal(self, events: &Events) -> Result<(), Failure> {
        events
            .emit(
                "accept_stalled",
                json!({"details": {
                    "listener": self.address.to_string(),
                    "cause": format!("{:?}", self.cause),
                    "failures": self.failures,
                    "recovery": "automatic",
                }}),
            )
            .map_err(event_failure)
    }
}

/// The error of the connection an `accept` took, not of the listening
/// socket: the network errors accept(2) says to try again after, a reset or
/// a time-out. The next one is not concerned.
fn error_of_one_connection(error: &std::io::Error) -> bool {
    use nix::errno::Errno;
    error.raw_os_error().map(Errno::from_raw).is_some_and(|e| {
        matches!(
            e,
            Errno::ENETDOWN
                | Errno::EPROTO
                | Errno::ENOPROTOOPT
                | Errno::EHOSTDOWN
                | Errno::ENONET
                | Errno::EHOSTUNREACH
                | Errno::EOPNOTSUPP
                | Errno::ENETUNREACH
                | Errno::ECONNRESET
                | Errno::ETIMEDOUT
        )
    })
}

/// The error of an `accept` that fails for now, not for good: the process
/// or the system is out of descriptors or memory, until some are returned,
/// or a rule of the system forbids it, which may be so for every one.
fn passing_accept_error(error: &std::io::Error) -> Option<nix::errno::Errno> {
    use nix::errno::Errno;
    let errno = Errno::from_raw(error.raw_os_error()?);
    matches!(
        errno,
        Errno::EMFILE | Errno::ENFILE | Errno::ENOBUFS | Errno::ENOMEM | Errno::EPERM
    )
    .then_some(errno)
}

/// The failures of one acceptor since its last `accept_stalled` record.
#[derive(Default)]
struct AcceptStalls {
    reported: Option<Instant>,
    failures: u64,
}

impl AcceptStalls {
    /// One more failure at `now`: the count to report, when a record is
    /// due.
    fn failed(&mut self, now: Instant) -> Option<u64> {
        self.failures = self.failures.saturating_add(1);
        if self
            .reported
            .is_some_and(|at| now.saturating_duration_since(at) < ACCEPT_STALLED_INTERVAL)
        {
            return None;
        }
        self.reported = Some(now);
        Some(std::mem::take(&mut self.failures))
    }
}

/// What an acceptor's thread sends on its lane.
pub(super) type Accepted = Result<std::net::TcpStream, AcceptFailure>;

/// Accepts on its own thread so that the reactor never polls the listener.
/// The lane is bounded: a reactor that does not take connections leaves
/// them in the kernel backlog.
/// One acceptor per listening socket, each with its own lane.
pub(super) struct Acceptor {
    accepted: std::sync::mpsc::Receiver<Accepted>,
    /// What the lane may hold for the coordinator to read: each item sent,
    /// counted before it is sent and uncounted when it is taken, and the
    /// end of the acceptor's thread, counted when its loop ends, once its
    /// lane is closed, and signalled (`LaneEnd`). At zero the lane is open and empty, and a pass
    /// does not read it (`accept_lane`). `None`: not counted, always read.
    queued: Option<LaneCount>,
    pub(super) handle: thread::JoinHandle<()>,
    /// The listener the socket belongs to.
    pub(super) listener: security::ListenerId,
    /// The socket's own address.
    pub(super) address: SocketAddr,
}

impl Acceptor {
    pub(super) fn spawn(
        id: security::ListenerId,
        listener: TcpListener,
        cancel: Arc<AtomicBool>,
        wake: crate::wake::Wake,
    ) -> Result<Self, Failure> {
        listener
            .set_nonblocking(false)
            .map_err(|_| Failure::plain("listen_blocking"))?;
        let address = listener
            .local_addr()
            .map_err(|_| Failure::plain("listen_address"))?;
        #[cfg(test)]
        ACCEPTORS_LEFT.with(|left| match left.get().checked_sub(1) {
            Some(fewer) => {
                left.set(fewer);
                Ok(())
            }
            None => Err(Failure::plain("acceptor_spawn")),
        })?;
        let (sender, accepted) = std::sync::mpsc::sync_channel(4);
        let queued = LaneCount::new(crate::sync::AtomicUsize::new(0));
        let counted = LaneCount::clone(&queued);
        let handle = thread::Builder::new()
            .name("mqttiumd-acceptor".into())
            .spawn(move || {
                // Dropped when the loop ends, however it ends, and after the
                // sender (declared after it): the coordinator it wakes reads
                // the lane and finds it closed.
                let _end = LaneEnd(LaneCount::clone(&counted), wake.clone());
                let sender = sender;
                let mut stalls = AcceptStalls::default();
                while !cancel.load(Ordering::Relaxed) {
                    let item = match listener.accept() {
                        #[cfg(test)]
                        Ok(_) if ACCEPTOR_UNWINDS.lock().unwrap().contains(&address) => {
                            panic!("the acceptor of {address} unwinds (test)")
                        }
                        Ok((stream, _)) => Ok(stream),
                        Err(error)
                            if matches!(
                                error.kind(),
                                std::io::ErrorKind::Interrupted
                                    | std::io::ErrorKind::ConnectionAborted
                                    | std::io::ErrorKind::WouldBlock
                            ) || error_of_one_connection(&error) =>
                        {
                            continue;
                        }
                        Err(error) => match passing_accept_error(&error) {
                            Some(cause) => {
                                if let Some(failures) = stalls.failed(Instant::now()) {
                                    let stall = AcceptStall {
                                        address,
                                        cause,
                                        failures,
                                    };
                                    let item = Err(AcceptFailure::Stalled(stall));
                                    if !send_counted(&counted, &wake, || sender.send(item).is_ok())
                                    {
                                        break;
                                    }
                                }
                                if !cancel.load(Ordering::Relaxed) {
                                    thread::sleep(ACCEPT_PAUSE);
                                }
                                continue;
                            }
                            None => Err(AcceptFailure::Ended),
                        },
                    };
                    if cancel.load(Ordering::Relaxed) {
                        break;
                    }
                    let failed = item.is_err();
                    if !send_counted(&counted, &wake, || sender.send(item).is_ok()) {
                        break;
                    }
                    if failed {
                        break;
                    }
                }
            })
            .map_err(|_| Failure::plain("acceptor_spawn"))?;
        Ok(Self {
            accepted,
            queued: Some(queued),
            handle,
            listener: id,
            address,
        })
    }

    /// An acceptor whose lane the test fills itself, without a listener.
    #[cfg(test)]
    pub(super) fn from_lane(accepted: std::sync::mpsc::Receiver<Accepted>) -> Self {
        Self {
            accepted,
            queued: None,
            handle: thread::spawn(|| {}),
            listener: security::ListenerId(0),
            address: SocketAddr::from((std::net::Ipv4Addr::LOCALHOST, 0)),
        }
    }

    /// The lane's count (`queued`).
    #[cfg(test)]
    pub(super) fn queued_for_test(&self) -> Option<usize> {
        self.queued
            .as_ref()
            .map(|queued| queued.load(Ordering::Relaxed))
    }

    /// The cancel flag is already set. One local connection ends the
    /// blocking accept; the listener closes with the thread, returned.
    fn stop(self) -> thread::JoinHandle<()> {
        drop(self.accepted);
        // A socket on every interface is reached on the loopback.
        let mut address = self.address;
        if address.ip().is_unspecified() {
            address.set_ip(match address {
                SocketAddr::V4(_) => std::net::Ipv4Addr::LOCALHOST.into(),
                SocketAddr::V6(_) => std::net::Ipv6Addr::LOCALHOST.into(),
            });
        }
        let _ = std::net::TcpStream::connect_timeout(&address, Duration::from_millis(200));
        self.handle
    }
}

/// The journal's record of a phase of the stop that is complete.
fn step(events: &Events, step: &str) {
    let _ = events.emit("shutdown_step", json!({"details": {"step": step}}));
}

/// Gives up a phase of the stop with `left` things it waited for, which
/// hold no command of the store.
fn incomplete(stop: &mut StopWait, events: &Events, code: &str, left: usize) {
    stop.given_up();
    let _ = events.emit(
        "shutdown_incomplete",
        json!({"details": {"code": code, "left": left}}),
    );
}

/// Ends the accept threads. One that does not end (no local connection
/// reaches its socket) holds nothing of a client or of the store: it is
/// given a look, left to the end of the process, and said.
fn stop_acceptors(acceptors: Vec<Acceptor>, events: &Events, stop: &mut StopWait) {
    stop.enter(StopPhase::Listeners);
    let mut accepting: Vec<_> = acceptors.into_iter().map(Acceptor::stop).collect();
    let mut fewest = Fewest::new();
    loop {
        for ended in accepting.extract_if(.., |handle| handle.is_finished()) {
            let _ = ended.join();
        }
        let left = accepting.len();
        if left == 0 || !stop.goes_on(fewest.steps([left]), left) {
            let _ = events.emit(
                "shutdown_step",
                json!({"details": {"step": "listeners_stopped", "left": left}}),
            );
            return;
        }
        thread::sleep(Duration::from_millis(2));
    }
}

/// A start-up refused before the run: its refusal is journalled.
fn refused(events: &Events, failure: Failure) -> Failure {
    let _ = events.emit("startup_or_runtime_refused", failure.fields());
    failure
}

/// The end of a run on the direct store: the run's refusal, if any, then
/// the store's finish and the journal's last records.
pub(super) fn finish_direct(
    direct: DirectWriter,
    events: &Events,
    cancel: &AtomicBool,
    result: Result<(), Failure>,
    stop: &mut StopWait,
) -> Result<(), Failure> {
    if let Err(failure) = &result {
        let _ = events.emit("startup_or_runtime_refused", failure.fields());
    }
    cancel.store(true, Ordering::Relaxed);
    stop.enter(StopPhase::Writer);
    // The last image is written on this thread, which no wait can give up:
    // another one says how it advances, to the operator and to the service
    // manager, which ends a run that no longer does.
    let ending = Progress::default();
    let finished = beside(
        || {
            stop.goes_on(ending.steps(), 1);
        },
        || direct.finish(&ending),
    );
    let writer_result = settle_journal(events, finished);
    // The first refusal stays the run's result, whichever record of the
    // end then fails.
    let stopped = if writer_result.is_ok() && stop.is_clean() {
        journal_stopped(events)
    } else {
        Ok(())
    };
    result.and(writer_result).and(stopped)
}

/// The journal before `stopped`: what the writer counted while it stopped,
/// then the drops the sinks owe, are written first; a journal that lost a
/// record, whoever wrote it, is not a clean stop, and its refusal is
/// journalled.
fn settle_journal(events: &Events, writer_result: Result<(), Failure>) -> Result<(), Failure> {
    let tallies = events.flush_tallies().map_err(event_failure);
    events.announce_owed_drops();
    let settled = writer_result.and(tallies).and(journal_complete(events));
    if let Err(failure) = &settled {
        let _ = events.emit("startup_or_runtime_refused", failure.fields());
    }
    settled
}

/// The clean stop's last record. A `stopped` the journal failed to write,
/// or written by a journal that lost a record, is not a clean stop: no
/// destination receives it, and they receive the refusal instead.
fn journal_stopped(events: &Events) -> Result<(), Failure> {
    let mut details = serde_json::Map::new();
    details.insert("writer_released".into(), true.into());
    details.insert("accepted_commands_certainly_rejected".into(), false.into());
    let stopped = events.emit_stopped(details).map_err(event_failure);
    if let Err(failure) = &stopped {
        let _ = events.emit("startup_or_runtime_refused", failure.fields());
    }
    stopped
}

fn journal_complete(events: &Events) -> Result<(), Failure> {
    if events.lost_records() {
        Err(Failure::plain("events_unavailable"))
    } else {
        Ok(())
    }
}

pub(super) fn check_startup_cancel(cancel: &AtomicBool) -> Result<(), Failure> {
    if cancel.load(Ordering::Relaxed) {
        Err(Failure::plain("startup_cancelled"))
    } else {
        Ok(())
    }
}
trait StartupRecv<T> {
    fn try_recv_startup(&self) -> Result<T, TryRecvError>;
    fn recv_timeout_startup(
        &self,
        timeout: Duration,
    ) -> Result<T, std::sync::mpsc::RecvTimeoutError>;
}

impl<T> StartupRecv<T> for std::sync::mpsc::Receiver<T> {
    fn try_recv_startup(&self) -> Result<T, TryRecvError> {
        self.try_recv()
    }
    fn recv_timeout_startup(
        &self,
        timeout: Duration,
    ) -> Result<T, std::sync::mpsc::RecvTimeoutError> {
        self.recv_timeout(timeout)
    }
}

impl<T> StartupRecv<T> for crate::wake::LaneReceiver<T> {
    fn try_recv_startup(&self) -> Result<T, TryRecvError> {
        self.try_recv()
    }
    fn recv_timeout_startup(
        &self,
        timeout: Duration,
    ) -> Result<T, std::sync::mpsc::RecvTimeoutError> {
        self.recv_timeout(timeout)
    }
}

fn startup_reply<T>(
    receiver: &impl StartupRecv<T>,
    cancel: &AtomicBool,
    deadline: Instant,
    code: &'static str,
) -> Result<T, Failure> {
    loop {
        // An already produced typed failure is read before observing the stop
        // flag. Cancelling an outstanding request never calls it rejected.
        match receiver.try_recv_startup() {
            Ok(reply) => return Ok(reply),
            Err(TryRecvError::Disconnected) => return Err(Failure::plain("writer_disconnected")),
            Err(TryRecvError::Empty) => {}
        }
        check_startup_cancel(cancel)?;
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(Failure::plain(code));
        }
        match receiver.recv_timeout_startup(remaining.min(Duration::from_millis(10))) {
            Ok(reply) => return Ok(reply),
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                return Err(Failure::plain("writer_disconnected"));
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
        }
    }
}
/// Waits for the writer to open its store, however long that takes while it
/// advances, which `manager` is told: refused with `startup_deadline` once it completed no step for
/// `bound`. A stop asked for meanwhile does not hide what the opening finds:
/// its answer is still awaited, but its steps no longer extend the wait.
pub(super) fn opened_store<T>(
    receiver: &std::sync::mpsc::Receiver<T>,
    opening: &mqttiumd_store_api::progress::Progress,
    cancel: &AtomicBool,
    bound: Duration,
    manager: &ServiceManager,
) -> Result<T, Failure> {
    const LOOK: Duration = Duration::from_millis(100);
    let mut steps = opening.steps();
    let mut deadline = Instant::now() + bound;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        match receiver.recv_timeout(left.min(LOOK)) {
            Ok(opened) => return Ok(opened),
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                return Err(Failure::plain("startup_deadline"));
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
        }
        let now = Instant::now();
        let reached = opening.steps();
        if reached != steps && !cancel.load(Ordering::Relaxed) {
            steps = reached;
            deadline = now + bound;
            manager.extend(bound);
        }
        if now >= deadline {
            check_startup_cancel(cancel)?;
            return Err(Failure::plain("startup_deadline"));
        }
    }
}

/// What start-up has read of the recovery so far: where the next page
/// starts, the facts counted, and whether the run's own epoch was among
/// them.
#[derive(Default)]
pub(super) struct Recovery {
    pub(super) cursor: Option<mqttiumd_store_api::RecoveryCursor>,
    rows: usize,
    saw_epoch: bool,
}

impl Recovery {
    /// Applies the writer's answer to one recovery request: the page is
    /// refused unless it is within the bound and its epoch is the run's,
    /// then the owner takes it whole. Whether it was the last page.
    pub(super) fn apply(
        &mut self,
        runtime: &mut Runtime<'_>,
        response: Response,
        cancel: &AtomicBool,
    ) -> Result<bool, Failure> {
        let Response::Recovery(page) = response else {
            return Err(Failure::plain("recovery_protocol"));
        };
        let page = page.map_err(|refused| match refused {
            mqttiumd_store_api::RecoveryRefused::Read(e) => Failure::read(e, ReadPhase::Recovery),
            _ => Failure::plain(refused.code()),
        })?;
        check_startup_cancel(cancel)?;
        self.rows = self
            .rows
            .checked_add(page.facts.as_slice().len())
            .filter(|rows| *rows <= mqttiumd_store_api::InventoryRows::FORMAT.facts())
            .ok_or_else(|| Failure::read(ReadError::LimitExceeded, ReadPhase::Recovery))?;
        for fact in page.facts.as_slice() {
            if let RecoveredFact::Epoch {
                incarnation: found,
                epoch: found_epoch,
            } = fact
            {
                if *found != runtime.incarnation || *found_epoch != runtime.epoch {
                    return Err(Failure::plain("recovered_epoch_mismatch"));
                }
                self.saw_epoch = true;
            }
        }
        let last = page.next.is_none();
        self.cursor = page.next;
        runtime.queue(Input::Recovery {
            facts: page.facts,
            last,
        })?;
        runtime.drain_inputs()?;
        if runtime.inputs.total() != 0 {
            return Err(Failure::plain("recovery_incomplete"));
        }
        Ok(last)
    }

    /// After the last page: the run's epoch was read and the owner left
    /// recovery.
    pub(super) fn finish(&self, runtime: &Runtime<'_>) -> Result<(), Failure> {
        if !self.saw_epoch || runtime.owner.is_recovering() {
            return Err(Failure::plain("recovery_incomplete"));
        }
        Ok(())
    }
}

/// The start-up collection of the receipts of every epoch before the run's,
/// asked again as long as the store holds more. Its number of passes is not
/// bounded here: each removes some of the receipts and origins the store
/// holds, or is the last one. One whose outcome is unknown removed nothing
/// that is known, and does not move the deadline.
pub(super) struct ClosedCollector {
    collection: ClosedReceiptCollection,
    bound: Duration,
    deadline: Instant,
}

/// What an answer to the start-up collection leaves to do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum CollectionStep {
    Complete,
    /// Ask again: some were removed, more are left.
    More,
    /// Ask again after a pause: the outcome is unknown.
    Undecided,
}

impl ClosedCollector {
    /// The pause before a pass whose outcome is unknown is asked again.
    pub(super) const PAUSE: Duration = Duration::from_millis(2);

    pub(super) fn new(
        epoch: mqttiumd_contract::ids::RunEpoch,
        bound: Duration,
        now: Instant,
    ) -> Result<Self, Failure> {
        Ok(Self {
            collection: ClosedReceiptCollection {
                through: mqttiumd_contract::ids::RunEpoch::new(
                    epoch
                        .get()
                        .checked_sub(1)
                        .ok_or_else(|| Failure::plain("epoch_underflow"))?,
                ),
                limit: mqttiumd_contract::receipts::MAX_COLLECTION_ROWS,
            },
            bound,
            deadline: now + bound,
        })
    }

    /// The next pass to ask for, and when its answer is given up.
    pub(super) fn ask(&self, now: Instant) -> Result<(ClosedReceiptCollection, Instant), Failure> {
        if now >= self.deadline {
            return Err(Failure::plain("startup_collection_deadline"));
        }
        Ok((self.collection, self.deadline))
    }

    /// The writer's answer to the pass asked for, journalled.
    pub(super) fn answered(
        &mut self,
        events: &Events,
        reply: ControlResponse,
        now: Instant,
    ) -> Result<CollectionStep, Failure> {
        let step = closed_collection_reply(events, self.collection, reply)?;
        if step == CollectionStep::More {
            self.deadline = now + self.bound;
        }
        Ok(step)
    }
}

/// The writer's answer to one step of the start-up collection of closed
/// receipts, journalled. One that removed nothing and leaves more would be
/// asked again for ever: it is refused.
fn closed_collection_reply(
    events: &Events,
    collection: ClosedReceiptCollection,
    reply: ControlResponse,
) -> Result<CollectionStep, Failure> {
    let ControlResponse::Closed {
        collection: found,
        result,
    } = reply
    else {
        return Err(Failure::plain("startup_collection_protocol"));
    };
    if found != collection {
        return Err(Failure::plain("startup_collection_protocol"));
    }
    match result? {
        ClosedReceiptReply::Applied {
            through,
            removed,
            removed_origins,
            retained,
            more,
        } => {
            events
                .emit(
                    "closed_receipts_collected",
                    json!({
                        "details": {
                            "through": through.get().to_string(),
                            "removed": removed,
                            "removed_origins": removed_origins,
                            "retained": retained.to_string(),
                            "more": more,
                        },
                    }),
                )
                .map_err(event_failure)?;
            if !more {
                Ok(CollectionStep::Complete)
            } else if removed > 0 || removed_origins > 0 {
                Ok(CollectionStep::More)
            } else {
                Err(Failure::plain("startup_collection_stalled"))
            }
        }
        ClosedReceiptReply::PendingOrUnknown => Ok(CollectionStep::Undecided),
        ClosedReceiptReply::Refused(_) => Err(Failure::plain("startup_collection_refused")),
    }
}

/// The clocks of the run and the receipt policy, journalled once the
/// coordinator's receipts are registered and before it listens.
pub(super) fn announce_clocks(
    runtime: &mut Runtime<'_>,
    events: &Events,
    limits: Limits,
    collect_closed: bool,
) -> Result<(), Failure> {
    runtime.emit_session_clock_anchor()?;
    let now = runtime.message_now()?;
    events
        .emit(
            "message_expiry_clock",
            json!({
                "details": {
                    "logical": now.logical.to_string(),
                    "policy": "broker-time",
                    "time_unit": "nanoseconds",
                    "scan_ms": 100,
                    "batch": MESSAGE_EXPIRY_PAGE_SIZE,
                    "started_proof": "positive-socket-write-then-durable-marker",
                    "terminal_input_slots": limits.terminal_inputs,
                    "socket_write_receipt_slots": net::WRITTEN_SLOTS,
                },
            }),
        )
        .map_err(event_failure)?;
    events.emit("receipt_policy",json!({
        "details": {
            "receipt_window": mqttiumd_contract::receipts::RECEIPT_WINDOW,
            "receipt_data_window": mqttiumd_contract::receipts::RECEIPT_DATA_WINDOW,
            "receipt_control_reserve": mqttiumd_contract::receipts::RECEIPT_CONTROL_RESERVE,
            "receipt_collection_rows": mqttiumd_contract::receipts::MAX_COLLECTION_ROWS,
            "receipt_collection_bytes": mqttiumd_store_api::ReadBudget::COLLECTION.max_bytes,
            "receipt_collection_field_bytes": mqttiumd_store_api::ReadBudget::COLLECTION.max_field_bytes,
            "receipt_collection_trigger": mqttiumd_contract::receipts::RECEIPT_COLLECTION_TRIGGER,
            "max_receipt_origins": mqttiumd_contract::receipts::MAX_RECEIPT_ORIGINS,
            "startup_origins_trigger": 32,
            "startup_receipts_trigger": 4096,
            "startup_closed_collection": collect_closed,
            "control_request_slots": crate::writer::CONTROL_QUEUE,
            "control_reply_slots": crate::writer::CONTROL_QUEUE,
            "control_input_slots": crate::writer::CONTROL_QUEUE,
        },
    })).map_err(event_failure)?;
    Ok(())
}

/// One pass of the coordinator while it waits for its own receipt
/// registration: no listener and no business command exist yet.
pub(super) fn registration_pass(
    runtime: &mut Runtime<'_>,
    cancel: &AtomicBool,
) -> Result<(), Failure> {
    runtime.writer_results()?;
    check_startup_cancel(cancel)?;
    runtime.due_deadlines()?;
    runtime.drain_inputs()?;
    runtime.dispatch()
}

/// How long the writer's boot (its store opened and its epoch written) may
/// complete no step before the coordinator refuses the start-up with
/// `startup_deadline`, and how long it waits for each answer after it (the
/// default of `mqttiumd_startup_timeout`).
pub(crate) const STARTUP_BOUND: Duration = Duration::from_secs(60);

/// How long a phase of the stop may complete no step before it is reported
/// incomplete (the default of `mqttiumd_stop_timeout`).
pub(crate) const STOP_BOUND: Duration = Duration::from_secs(60);

/// The bound of a test's stop: shorter than `STOP_BOUND`, for the tests
/// that hold a thread past it.
#[cfg(test)]
fn stop_bound_for_test() -> Duration {
    WRITER_STOP_BUDGET
        .with(std::cell::Cell::get)
        .unwrap_or(Duration::from_secs(5))
}

#[cfg(test)]
thread_local! {
    /// The start-up bound of the `run_inner_with` of this thread, in place
    /// of `STARTUP_BOUND`.
    pub(super) static STARTUP_BOUND_FOR_TEST: std::cell::Cell<Option<Duration>> =
        const { std::cell::Cell::new(None) };
    /// The bound of the stops of this thread, in place of
    /// `stop_bound_for_test`'s.
    pub(super) static WRITER_STOP_BUDGET: std::cell::Cell<Option<Duration>> =
        const { std::cell::Cell::new(None) };
    /// What a test does in `finish_threaded` of its thread once the
    /// writer's stop loop ended, right before the coordinator asks whether
    /// the writer finished.
    pub(super) static AT_WRITER_DEADLINE: std::cell::RefCell<Option<WriterDeadlineSeam>> =
        const { std::cell::RefCell::new(None) };
}

/// What a test does at the writer's stop deadline (`AT_WRITER_DEADLINE`).
#[cfg(test)]
pub(super) type WriterDeadlineSeam = Box<dyn FnOnce(&Writer)>;

/// What a test does to the shards of a run (`BEFORE_SHARD_STOP`).
#[cfg(test)]
pub(super) type ShardStopSeam = Box<dyn FnOnce(&mut crate::delivery_shard::ShardPool)>;

#[cfg(test)]
thread_local! {
    /// What a test does to the shards of the `run_inner` of its thread
    /// once the run is cancelled, right before they are stopped.
    pub(super) static BEFORE_SHARD_STOP: std::cell::RefCell<Option<ShardStopSeam>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn before_shard_stop(
    mut pool: crate::delivery_shard::ShardPool,
) -> crate::delivery_shard::ShardPool {
    if let Some(seam) = BEFORE_SHARD_STOP.with(|seam| seam.borrow_mut().take()) {
        seam(&mut pool);
    }
    pool
}

/// What a test does on the serving loop of a run once that loop has read
/// the cancel flag clear and before it reads the acceptor's lane.
#[cfg(test)]
pub(super) type ServeSeam = Box<dyn FnMut(&Acceptor, SocketAddr)>;

/// The addresses whose acceptor thread unwinds at its next accepted
/// connection, without a word on its lane (tests).
#[cfg(test)]
pub(super) static ACCEPTOR_UNWINDS: std::sync::Mutex<Vec<SocketAddr>> =
    std::sync::Mutex::new(Vec::new());

#[cfg(test)]
thread_local! {
    /// The serving-loop seam of the `run_inner` of its thread (`ServeSeam`).
    pub(super) static AFTER_SERVE_CANCEL_CHECK: std::cell::RefCell<Option<ServeSeam>> =
        const { std::cell::RefCell::new(None) };
    /// The `run_inner` of this thread installs the single-owner loop and
    /// fails to, as a poll that cannot be taken does (review SO8).
    pub(super) static INSTALL_INLINE_FAILS: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// The accept threads the runs of this thread may start: the next one
    /// fails to, as when the system has no thread left.
    pub(super) static ACCEPTORS_LEFT: std::cell::Cell<usize> =
        const { std::cell::Cell::new(usize::MAX) };
    /// The wake-ups of the serving loop of this thread, by cause, while a
    /// test records them (`WakeCensus`).
    pub(super) static WAKE_CENSUS: std::cell::RefCell<Option<WakeCensus>> =
        const { std::cell::RefCell::new(None) };
}

/// One wake-up of a serving loop: what ended its wait, and what the pass
/// after it did (tests).
#[cfg(test)]
#[derive(Clone, Debug)]
pub(super) struct CensusWake {
    /// When the wait ended.
    pub(super) at: Instant,
    /// `signal`, `event` (a poll the single-owner loop's sockets ended),
    /// or `timeout:` and what bounded the wait: the kind of the earliest
    /// connection deadline, or `other`.
    pub(super) cause: String,
    /// The pass after it made progress.
    pub(super) progress: bool,
    /// Idle shrinks the passes after it ran, until the next wake-up.
    pub(super) shrinks: u64,
    /// The census's shrinks before it.
    before: u64,
}

/// The wake-ups a serving loop recorded (tests).
#[cfg(test)]
#[derive(Debug, Default)]
pub(super) struct WakeCensus {
    pub(super) wakes: Vec<CensusWake>,
    /// The bound of the wait in progress, named.
    bound: Option<String>,
    /// Idle shrinks run, and the bytes of queue capacity they released.
    pub(super) shrinks: u64,
    pub(super) released: usize,
    /// At each wait, the sum over the connections of the capacities of
    /// their incoming, written and outgoing queues.
    pub(super) capacities: Vec<(Instant, [usize; 3])>,
}

/// Records, while a census runs, what the wait after a pass is bounded by.
#[cfg(test)]
fn census_bound(runtime: &Runtime<'_>, until: Option<Instant>) {
    WAKE_CENSUS.with(|census| {
        if let Some(census) = census.borrow_mut().as_mut() {
            let named = match until {
                None => "none".to_owned(),
                Some(at) => match runtime.peer_deadlines.head() {
                    Some((head, kind)) if head == at => format!("{kind:?}"),
                    _ => runtime.wait_source(Instant::now(), at).to_owned(),
                },
            };
            census.bound = Some(named);
            let mut capacities = [0; 3];
            for peer in runtime.peers.values() {
                for (sum, capacity) in capacities.iter_mut().zip(peer.io.queue_capacities()) {
                    *sum += capacity;
                }
            }
            census.capacities.push((Instant::now(), capacities));
        }
    });
}

/// Records, while a census runs, the end of a wait: `Some(signalled)`, or
/// `None` for a single-owner poll, ended by its sockets unless its bound
/// passed. `pending`: a signal was pending when the wait began, which
/// therefore did not block.
#[cfg(test)]
fn census_woke(signalled: Option<bool>, pending: bool, until: Option<Instant>, now: Instant) {
    WAKE_CENSUS.with(|census| {
        if let Some(census) = census.borrow_mut().as_mut() {
            let bound = census.bound.take().unwrap_or_else(|| "none".to_owned());
            let timed_out = match signalled {
                Some(signalled) => !signalled,
                None => until.is_some_and(|until| now >= until),
            };
            let cause = match (timed_out, signalled) {
                _ if pending => "pending".to_owned(),
                (true, _) => format!("timeout:{bound}"),
                (false, Some(_)) => "signal".to_owned(),
                (false, None) => "event".to_owned(),
            };
            census.wakes.push(CensusWake {
                at: now,
                cause,
                progress: false,
                shrinks: 0,
                before: census.shrinks,
            });
        }
    });
}

/// Records, while a census runs, the end of a pass: it belongs to the
/// last wake-up.
#[cfg(test)]
fn census_pass(progress: bool) {
    WAKE_CENSUS.with(|census| {
        if let Some(census) = census.borrow_mut().as_mut() {
            let total = census.shrinks;
            if let Some(wake) = census.wakes.last_mut() {
                wake.progress |= progress;
                wake.shrinks = total - wake.before;
            }
        }
    });
}

/// Records, while a census runs, an idle shrink that released `bytes`.
#[cfg(test)]
pub(super) fn census_shrink(bytes: usize) {
    WAKE_CENSUS.with(|census| {
        if let Some(census) = census.borrow_mut().as_mut() {
            census.shrinks += 1;
            census.released += bytes;
        }
    });
}

/// Makes this thread the owner of the single-owner loop.
fn install_owner(wake: &crate::wake::Wake) -> Result<(), Failure> {
    #[cfg(test)]
    if INSTALL_INLINE_FAILS.with(std::cell::Cell::get) {
        // A failure that takes a while (the pool's poll is created on first
        // use): a thread spawned before it reaches whatever it blocks in.
        thread::sleep(Duration::from_millis(50));
        return Err(Failure::plain("single_owner_unavailable"));
    }
    crate::net::install_inline(wake).map_err(|_| Failure::plain("single_owner_unavailable"))
}

/// What an accept loop finds at the head of its lane.
pub(super) enum AcceptLane<T> {
    /// A transport the acceptor accepted.
    Accepted(T),
    /// The acceptor cannot accept for now.
    Stalled(AcceptStall),
    /// None waits.
    Empty,
    /// The stop closed the lane.
    Stopped,
}

/// Takes up to 32 accepted transports of each lane. `Some(true)`: each was
/// found empty, or what it holds waits for close credit or for room
/// (`Runtime::accept_waits`) and the loop may wait: the pass that returns it
/// asks for the next one (`AcceptHold`); `None`: the stop closed one. A
/// transport that waits has no CONNECT deadline yet: it starts when the
/// runtime takes it (`Runtime::accept`).
/// While the lane's four places are full the acceptor blocks, and further
/// connections wait in the listener's backlog.
pub(super) fn accept_some(
    runtime: &mut Runtime<'_>,
    acceptors: &[Acceptor],
    cancel: &AtomicBool,
) -> Result<Option<bool>, Failure> {
    runtime.accept_newcomers()?;
    let mut drained = true;
    let first = runtime.first_lane;
    let (last, next) = acceptors.split_at(first.min(acceptors.len()));
    for (lane, acceptor) in (first..).zip(next).chain((0..).zip(last)) {
        let before = runtime.generation;
        match accept_lane(runtime, acceptor, cancel)? {
            Some(lane_drained) => drained &= lane_drained,
            None => return Ok(None),
        }
        if runtime.generation != before {
            runtime.first_lane = lane + 1;
        }
    }
    Ok(Some(drained))
}

/// The end of an acceptor's thread, counted in its lane's `queued` once
/// its lane is closed, then signalled to the coordinator, which may be
/// waiting with nothing else to do: it reads the lane, finds it closed, and
/// fails the run (`accept_failed`) unless the run is stopping.
struct LaneEnd(LaneCount, crate::wake::Wake);

impl Drop for LaneEnd {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::Relaxed);
        publish_counted(&self.1);
    }
}

/// An acceptor lane's count (`Acceptor::queued`), shared by the acceptor's
/// thread and the coordinator.
type LaneCount = crate::sync::Arc<crate::sync::AtomicUsize>;

/// Sends one item on an acceptor's lane (`send`: whether the lane took it)
/// and wakes the coordinator for it. Counted before it is sent: the
/// coordinator that takes it finds it counted, and the wake makes its next
/// pass read the count.
fn send_counted(
    counted: &crate::sync::AtomicUsize,
    wake: &crate::wake::Wake,
    send: impl FnOnce() -> bool,
) -> bool {
    counted.fetch_add(1, Ordering::Relaxed);
    if !send() {
        return false;
    }
    publish_counted(wake);
    true
}

/// Wakes the coordinator for what the acceptor has just counted and
/// published on its lane (an item, or the lane's end).
fn publish_counted(wake: &crate::wake::Wake) {
    wake.wake();
}

/// Whether the lane is open and holds nothing, by its count: a pass then
/// does not read it.
fn lane_is_quiet(queued: &crate::sync::AtomicUsize) -> bool {
    queued.load(Ordering::Relaxed) == 0
}

/// One item taken from the lane: the count it held before.
fn uncount(queued: &crate::sync::AtomicUsize) -> usize {
    queued.fetch_sub(1, Ordering::Relaxed)
}

/// `accept_some` on the lane of one acceptor. A lane its count says is
/// open and empty is not read: the answer is the one `accept_from` gives
/// when it finds the lane empty.
fn accept_lane(
    runtime: &mut Runtime<'_>,
    acceptor: &Acceptor,
    cancel: &AtomicBool,
) -> Result<Option<bool>, Failure> {
    if acceptor
        .queued
        .as_ref()
        .is_some_and(|queued| lane_is_quiet(queued))
    {
        return Ok(Some(true));
    }
    let taken = || {
        if let Some(queued) = &acceptor.queued {
            uncount(queued);
        }
    };
    accept_from(
        runtime,
        acceptor.listener,
        || match acceptor.accepted.try_recv() {
            Ok(Ok(stream)) => {
                taken();
                Ok(AcceptLane::Accepted(stream))
            }
            Ok(Err(AcceptFailure::Stalled(stall))) => {
                taken();
                Ok(AcceptLane::Stalled(stall))
            }
            Ok(Err(AcceptFailure::Ended)) => {
                taken();
                Err(Failure::plain("accept_failed"))
            }
            Err(TryRecvError::Empty) => Ok(AcceptLane::Empty),
            // The acceptor closes its lane when it reads the stop, possibly
            // after this loop read it clear: a closed lane under a stop is
            // the stop itself.
            Err(TryRecvError::Disconnected) if cancel.load(Ordering::Relaxed) => {
                Ok(AcceptLane::Stopped)
            }
            Err(TryRecvError::Disconnected) => Err(Failure::plain("accept_failed")),
        },
        |runtime, stream| runtime.accept(acceptor.listener, stream).map(drop),
    )
}

/// `accept_some` over any lane, that of `listener`: `next` reads its head,
/// `take` hands an accepted transport to the runtime (`Runtime::accept`).
/// The deterministic replay takes its own lane through it.
pub(super) fn accept_from<'r, T>(
    runtime: &mut Runtime<'r>,
    listener: security::ListenerId,
    mut next: impl FnMut() -> Result<AcceptLane<T>, Failure>,
    mut take: impl FnMut(&mut Runtime<'r>, T) -> Result<(), Failure>,
) -> Result<Option<bool>, Failure> {
    for _ in 0..32 {
        runtime.accept_newcomers()?;
        if runtime.accept_waits(listener) {
            return Ok(Some(true));
        }
        match next()? {
            AcceptLane::Accepted(stream) => {
                runtime.progress = runtime.progress.wrapping_add(1);
                take(runtime, stream)?;
            }
            AcceptLane::Stalled(stall) => stall.journal(&runtime.events)?,
            AcceptLane::Empty => return Ok(Some(true)),
            AcceptLane::Stopped => return Ok(None),
        }
    }
    Ok(Some(false))
}

/// Whether the accepts of a pass left the lanes waiting for close credit,
/// read after them (`accept_some`). The pass that returns it, or makes room
/// for a newcomer (`returned`), is followed by another at once, which takes
/// the transport.
#[derive(Clone, Copy)]
pub(super) struct AcceptHold(bool);

impl AcceptHold {
    /// Read after the accepts of a pass, `accepts_drained` their result.
    pub(super) fn after_accepts(runtime: &Runtime<'_>, accepts_drained: bool) -> Self {
        Self(accepts_drained && runtime.accept_waits_for_close_credit())
    }

    /// Read after the pass: whether it returned what a transport held by
    /// its accepts waits for. The next pass then follows without a wait.
    pub(super) fn returned(self, runtime: &Runtime<'_>) -> bool {
        (self.0 && !runtime.accept_waits_for_close_credit()) || runtime.newcomer_is_ready()
    }
}

/// Coordinator steps one single-owner pass may take after its first
/// transport step before it yields to the next `epoll_wait`.
const OWNER_STEPS: usize = 8;
/// The longest a write completion deferred to the next pass waits for it.
const DEFERRED_WAIT: Duration = Duration::from_millis(1);

/// The instant the single-owner loop's next `epoll_wait` ends at, `None`
/// for no bound. It reads the clock after the pass, not the one read after
/// the previous poll: a deadline the pass crossed is due now (SO5). An
/// instant, not a duration: a delay before the poll takes from the wait,
/// it does not add to it. A pass that left work polls without blocking.
pub(super) fn owner_wait(
    runtime: &mut Runtime<'_>,
    leftover: bool,
    deferred: bool,
) -> Option<Instant> {
    let now = Instant::now();
    if leftover {
        return Some(now);
    }
    if deferred {
        let bound = now + DEFERRED_WAIT;
        // The earliest connection deadline is settled only when it may end
        // the wait: an unsettled entry is never later than its deadline,
        // so one beyond the deferred instant leaves the bound as it is.
        if runtime
            .peer_deadlines
            .earliest()
            .is_some_and(|earliest| earliest <= bound)
        {
            runtime.settle_wait(now);
        }
        let idle = runtime.idle_until(now);
        Some(idle.map_or(bound, |idle| idle.min(bound)))
    } else {
        runtime.settle_wait(now);
        runtime.idle_until(now)
    }
}

#[cfg(test)]
thread_local! {
    /// Runs between the computation of the single-owner wait and its poll,
    /// as the descheduling of the owner there would (`owner_poll`).
    pub(super) static BEFORE_OWNER_POLL: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
        const { std::cell::RefCell::new(None) };
}

/// The single-owner loop's wait (`owner_wait`) and its `epoll_wait`, or,
/// after a pass that left work, a poll that does not block
/// (`net::inline_poll_now`); returns the clock read after the poll.
pub(super) fn owner_poll(
    runtime: &mut Runtime<'_>,
    leftover: bool,
    deferred: bool,
) -> Result<Instant, Failure> {
    if leftover {
        // A pass that left work polls without blocking: no bound to
        // compute, no clock reading before the poll, no sleep advertised.
        return crate::net::inline_poll_now().map_err(|_| Failure::plain("reactor_poll"));
    }
    let until = owner_wait(runtime, false, deferred);
    #[cfg(test)]
    BEFORE_OWNER_POLL.with(|seam| {
        if let Some(seam) = seam.borrow_mut().as_mut() {
            seam();
        }
    });
    #[cfg(test)]
    census_bound(runtime, until);
    let now = crate::net::inline_wait(until).map_err(|_| Failure::plain("reactor_poll"))?;
    #[cfg(test)]
    census_woke(None, false, until, now);
    Ok(now)
}

/// What one coordinator step of a single-owner pass saw.
#[derive(Clone, Copy, Debug)]
pub(super) struct OwnerStep {
    /// The step made progress.
    pub(super) turned: bool,
    /// The transport step after it ran a socket turn.
    pub(super) drove: bool,
    /// That transport step wrote and read nothing: it only published
    /// write completions.
    pub(super) wrote_only: bool,
    /// A transport published to the coordinator during it.
    pub(super) signalled: bool,
    /// The coordinator steps of this pass so far.
    pub(super) steps: usize,
}

/// How a single-owner pass goes on after a coordinator step.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum OwnerStepEnd {
    /// Another coordinator step in this pass.
    Again,
    /// The pass ends; the next poll blocks until the wait's bound.
    Wait,
    /// The pass ends; write completions it left wait for the next pass,
    /// at most `DEFERRED_WAIT` later.
    Deferred,
    /// The pass ends; the next poll does not block.
    Leftover,
}

/// The decision of the single-owner loop after a coordinator step: the
/// threaded loop's (`Runtime::pass_runnable`), within the pass's
/// fairness budget (`OWNER_STEPS`). A step that left something runnable
/// (an input no attempt refused, a scan that can go on, progress with
/// work left) is followed by another; a step whose transport turn ran or
/// signalled is too, as its input may be waiting. The accepts are the
/// poll's: the pass after one that left some takes them (`leftover`).
pub(super) fn owner_step_end(
    runtime: &Runtime<'_>,
    step: OwnerStep,
    _now: Instant,
) -> OwnerStepEnd {
    // The decision only: the wait's bound is computed once, by the poll
    // that blocks (`owner_wait`), not after every step.
    let runnable = runtime.pass_runnable(!step.turned, true);
    // Runnable whatever the transports did.
    let untried = matches!(runnable, Some(Runnable::Untried | Runnable::ScanLeft));
    // A transport step that only wrote published write completions
    // and no input; they wait in `ready_peers` for the next pass
    // (bounded by DEFERRED_WAIT) unless the core has other work.
    if !untried && step.wrote_only && (!step.turned || runtime.settled_but_peers()) {
        return OwnerStepEnd::Deferred;
    }
    if !step.drove && !step.signalled && runnable.is_none() {
        return OwnerStepEnd::Wait;
    }
    if step.steps >= OWNER_STEPS {
        return OwnerStepEnd::Leftover;
    }
    OwnerStepEnd::Again
}

/// The single-owner loop (`--io-threads 0`): ONE pass per wake-up.
///
/// `epoll_wait` (blocking, with the coordinator's own timeout, or none
/// when the previous pass left work) -> one clock reading -> accepts ->
/// the reported sockets are read -> coordinator step -> the writes it
/// produced are flushed at once -> what those writes completed (a
/// "PUBACK written" report) is taken by the next coordinator step of the
/// same pass -> back to `epoll_wait`. The pass ends when a step moved
/// nothing and signalled nothing; the budget (`INLINE_BUDGET`, about
/// 500 us or 256 KiB) ends it early, and the next pass then polls without
/// blocking. The owner never signals itself through the condvar or the
/// eventfd (`Wake::wake` records a thread-local flag) and holds no
/// wake-ups (`hold_wakes` is a no-op in this mode).
fn serve_single_owner(
    runtime: &mut Runtime<'_>,
    acceptors: &[Acceptor],
    cancel: &AtomicBool,
) -> Result<(), Failure> {
    let mut leftover = true;
    // Write completions left for the next pass (in `ready_peers`).
    let mut deferred = false;
    while !cancel.load(Ordering::Relaxed) {
        #[cfg(test)]
        AFTER_SERVE_CANCEL_CHECK.with(|seam| {
            if let Some(seam) = seam.borrow_mut().as_mut() {
                seam(&acceptors[0], acceptors[0].address);
            }
        });
        let now = owner_poll(runtime, leftover, deferred)?;
        let accepts_drained = match accept_some(runtime, acceptors, cancel)? {
            Some(drained) => drained,
            None => return Ok(()),
        };
        let held = AcceptHold::after_accepts(runtime, accepts_drained);
        let start = crate::net::inline_pass_start(now);
        // The sockets the poll reported are read first, so that the
        // coordinator step below takes what they carried.
        // A pass whose reads spent the budget still takes one coordinator
        // step: timers and other peers are not starved by a flood.
        leftover = crate::net::inline_drive(&start).spent;
        deferred = false;
        let mut steps = 0;
        #[cfg(test)]
        let pass_before = runtime.progress;
        loop {
            let before = runtime.progress;
            // This step takes every input queued so far: a signal raised
            // before it is consumed by it.
            let _ = crate::wake::take_owner_signal();
            runtime.turn_at(now)?;
            // The writes the step produced leave now.
            let read0 = crate::net::read_bytes();
            let drive = crate::net::inline_drive(&start);
            // A transport that published to the coordinator (an input, a
            // write completion) signalled the owner.
            let signalled = crate::wake::take_owner_signal();
            steps += 1;
            if drive.spent || leftover {
                leftover = true;
                break;
            }
            let step = OwnerStep {
                turned: runtime.progress != before,
                drove: drive.ran,
                wrote_only: drive.ran && crate::net::read_bytes() == read0,
                signalled,
                steps,
            };
            match owner_step_end(runtime, step, now) {
                OwnerStepEnd::Again => {}
                OwnerStepEnd::Wait => break,
                OwnerStepEnd::Deferred => {
                    deferred = true;
                    break;
                }
                OwnerStepEnd::Leftover => {
                    leftover = true;
                    break;
                }
            }
        }
        #[cfg(test)]
        census_pass(runtime.progress != pass_before);
        // An expiry scan that can go on has no producer to announce it, nor
        // has the turn of a wide message.
        // A transport held for close credit is taken by the pass after the
        // one that returned the credit.
        leftover |= !accepts_drained
            || held.returned(runtime)
            || runtime.wide_line_moves()
            || runtime.message_scan_left
            || runtime.session_scan_left
            || crate::net::inline_has_work();
    }
    Ok(())
}

/// The wait of the threaded served loop after a pass that ended in `end`;
/// none when something is runnable. Every producer signals after it
/// publishes, and every resource an input waits for signals its release;
/// the instant bounds the core's deadlines and the wall-clock checks that
/// have no producer. The time left is read when the wait blocks, not at
/// the pass's start: a pass that crossed the instant does not block.
/// `Some(signalled)` after a wait, `None` when there was none.
pub(super) fn served_wait(wake: &crate::wake::Wake, end: PassEnd) -> Option<bool> {
    end.wait_until().map(|until| wake.wait_until(until))
}

/// `run_inner_with` for a run whose stop no signal handler raises (tests).
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(super) fn run_inner(
    listen: &SocketAddr,
    hooks: Hooks,
    events: &Events,
    cancel: Arc<AtomicBool>,
    writer: StoreHandle<'_>,
    direct_boot: Option<Boot>,
    security: Option<Security>,
    limits: Limits,
    delivery_shards: usize,
) -> Result<(), Failure> {
    run_inner_with(
        Endpoint::single(*listen, security.as_ref()),
        hooks,
        events,
        cancel,
        writer,
        direct_boot,
        security,
        limits,
        delivery_shards,
        &mut StopWait::for_test(events, stop_bound_for_test()),
        Vec::new(),
        None,
        super::reload::Reload::default(),
        None,
    )
}

/// The run: start-up, the serving loop, shutdown. The requests to `stop`
/// reach the coordinator's `Wake` as soon as the run has one, before the
/// run reads `cancel` again.
#[allow(clippy::too_many_arguments)]
pub(super) fn run_inner_with(
    endpoints: Vec<Endpoint>,
    hooks: Hooks,
    events: &Events,
    cancel: Arc<AtomicBool>,
    mut writer: StoreHandle<'_>,
    direct_boot: Option<Boot>,
    security: Option<Security>,
    limits: Limits,
    delivery_shards: usize,
    stop: &mut StopWait,
    auth: Vec<crate::auth::gate::ListenerAuth>,
    access: Option<mqttiumd_contract::access::SharedAccess>,
    reload: super::reload::Reload,
    pid_file: Option<&mut crate::privileges::PidFile>,
) -> Result<(), Failure> {
    let _ = &hooks;
    stop.follow(&writer);
    // The single-owner prototype serves plain TCP without delivery shards
    // (the command line refuses the rest; a library caller is refused here).
    if crate::net::single_owner()
        && (endpoints
            .iter()
            .any(|endpoint| endpoint.runtime.tls.is_some())
            || delivery_shards > 0)
    {
        return Err(Failure::plain("single_owner_unsupported"));
    }
    let (boot, wake) = match (&mut writer, direct_boot) {
        (StoreHandle::Direct(_), Some(boot)) => (boot, crate::wake::Wake::new()),
        (StoreHandle::Threaded(w), None) => {
            let bound = limits.settings.bounds.startup;
            #[cfg(test)]
            let bound = STARTUP_BOUND_FOR_TEST
                .with(std::cell::Cell::get)
                .unwrap_or(bound);
            let boot = opened_store(&w.boot, &w.opening, &cancel, bound, stop.manager())??;
            (boot, w.wake.clone())
        }
        _ => return Err(Failure::plain("startup_protocol")),
    };
    stop.install(&wake);
    reload.requests().install(&wake);
    for over in &boot.over_budget {
        let details = crate::stored_memory::over_budget(over);
        if let Some(warning) = details["warning"].as_str() {
            crate::console::err(format_args!("mqttiumd: warning: {warning}"));
        }
        events
            .emit("startup_warning", json!({"details": details}))
            .map_err(event_failure)?;
    }
    let collect_closed = boot.collect_closed;
    let sqlite = boot.sqlite.clone();
    let storage_mode = boot.storage_mode;
    let capacities = *limits.capacities();
    let mut runtime = runtime_on_boot(
        writer,
        boot,
        wake,
        hooks,
        events,
        security,
        limits,
        delivery_shards,
    )?;
    if !auth.is_empty() {
        runtime.auth = crate::auth::gate::AuthState::new(auth, limits.settings.bounds.connect)
            .with_per_source(limits.settings.auth_per_source);
    }
    // The policy is in force before recovery: the end of recovery computes
    // every route's coverage under it, and no selection precedes it.
    if let Some(access) = access {
        runtime.swap_access(access);
    }
    runtime.reload = reload;
    let (runtimes, binds): (Vec<_>, Vec<_>) = endpoints
        .into_iter()
        .map(|mut endpoint| {
            endpoint.runtime.places = crate::net::Places::new(limits.settings.tls_max_handshakes);
            (endpoint.runtime, endpoint.bind)
        })
        .unzip();
    runtime.listeners = runtimes;
    let (epoch, incarnation) = (runtime.epoch, runtime.incarnation);
    // Each answer of the start is a step the service manager is told.
    let manager = stop.manager().clone();
    let advanced = || manager.extend(limits.settings.bounds.startup);
    // Whether clients could be served (`StopWait::given_up`).
    let mut serving = false;
    let result = (|| {
        let mut recovery = Recovery::default();
        loop {
            check_startup_cancel(&cancel)?;
            let response = match runtime.writer.exec_recovery(recovery.cursor)? {
                Some(reply) => reply,
                None => {
                    let StoreHandle::Threaded(w) = &runtime.writer else {
                        return Err(Failure::plain("recovery_protocol"));
                    };
                    startup_reply(
                        &w.receiver,
                        &cancel,
                        Instant::now() + runtime.limits.settings.bounds.startup,
                        "recovery_deadline",
                    )?
                }
            };
            advanced();
            if recovery.apply(&mut runtime, response, &cancel)? {
                break;
            }
        }
        recovery.finish(&runtime)?;
        // The per-session queue bound starts from what the store holds, and
        // the live messages of each session wait for the last row it is owed
        // at QoS 0.
        let response = match runtime.writer.exec_queued_counts()? {
            Some(reply) => reply,
            None => {
                let StoreHandle::Threaded(w) = &runtime.writer else {
                    return Err(Failure::plain("queued_counts_protocol"));
                };
                startup_reply(
                    &w.receiver,
                    &cancel,
                    Instant::now() + runtime.limits.settings.bounds.startup,
                    "queued_counts_deadline",
                )?
            }
        };
        let Response::QueuedCounts(counts) = response else {
            return Err(Failure::plain("queued_counts_protocol"));
        };
        let counts = counts.map_err(|e| Failure::read(e, ReadPhase::Recovery))?;
        advanced();
        if runtime.owner.queue_bounded() {
            runtime
                .owner
                .seed_queued_counts(counts.iter().map(|c| (c.target, c.messages)))
                .map_err(|_| Failure::plain("queued_counts_unknown_session"))?;
        }
        for count in counts.iter().filter(|count| count.qos0) {
            runtime.owner.hold_qos0(count.target, true);
        }
        if collect_closed {
            let mut collector = ClosedCollector::new(
                epoch,
                runtime.limits.settings.bounds.startup,
                Instant::now(),
            )?;
            loop {
                check_startup_cancel(&cancel)?;
                let (collection, deadline) = collector.ask(Instant::now())?;
                let reply = match runtime.writer.exec_closed_collection(collection)? {
                    Some(reply) => reply,
                    None => {
                        let StoreHandle::Threaded(w) = &runtime.writer else {
                            return Err(Failure::plain("startup_collection_protocol"));
                        };
                        startup_reply(
                            &w.control_receiver,
                            &cancel,
                            deadline,
                            "startup_collection_deadline",
                        )?
                    }
                };
                match collector.answered(events, reply, Instant::now())? {
                    CollectionStep::Complete => break,
                    CollectionStep::More => advanced(),
                    CollectionStep::Undecided => thread::sleep(ClosedCollector::PAUSE),
                }
            }
        }
        // Empty-prefix registration is itself an exact owner transition. No
        // listener or business command exists until its durable reply is applied.
        check_startup_cancel(&cancel)?;
        runtime.queue(Input::MaintainReceipts)?;
        let deadline = Instant::now() + runtime.limits.settings.bounds.startup;
        while !runtime.owner.collection_ready() {
            if Instant::now() >= deadline {
                return Err(Failure::plain("receipt_registration_deadline"));
            }
            registration_pass(&mut runtime, &cancel)?;
            thread::sleep(Duration::from_millis(1));
        }
        advanced();
        reconcile_at_startup(&mut runtime, &cancel, &manager)?;
        if delivery_shards > 0 {
            check_startup_cancel(&cancel)?;
            let shard_limits = runtime
                .owner
                .shard_limits()
                .ok_or_else(|| Failure::plain("shard_limits_missing"))?;
            let mut outboxes = Vec::with_capacity(delivery_shards);
            for i in 1..=delivery_shards {
                let ob = runtime
                    ._authority
                    .create_outbox(
                        LogicalOwnerId::new(i as u64),
                        NonZeroUsize::new(limits.effect_box).expect("nonzero"),
                        nz(64),
                    )
                    .map_err(|_| Failure::plain("shard_outbox_creation"))?;
                outboxes.push(ob);
            }
            let store_handles = match &mut runtime.writer {
                StoreHandle::Threaded(w) => w.take_shard_handles(),
                StoreHandle::Direct(_) => {
                    return Err(Failure::plain("shard_requires_threaded_writer"));
                }
            };
            let pool = crate::delivery_shard::ShardPool::spawn(
                outboxes,
                store_handles,
                shard_limits,
                (runtime.access.clone(), runtime.owner.access_revision()),
                runtime.owner.hand_over_claims(),
                limits,
                events.clone(),
                runtime.clock.clone(),
                runtime.wake.clone(),
                cancel.clone(),
            );
            match pool {
                Ok(pool) => runtime.set_shards(Some(pool)),
                Err(spawn) => {
                    // The shards already running are stopped with the
                    // pool at the end of the run: joined, or reported
                    // left running.
                    runtime.set_shards(spawn.started.map(|pool| *pool));
                    return Err(spawn.failure);
                }
            }
        }
        announce_clocks(&mut runtime, events, limits, collect_closed)?;
        if let Some(sqlite) = &sqlite {
            events
                .emit(
                    "sqlite_configuration",
                    json!({
                        "details": {
                            "journal_mode": sqlite.journal_mode,
                            "synchronous": sqlite.synchronous,
                            "wal_autocheckpoint": sqlite.wal_autocheckpoint,
                            "checkpoint_policy": sqlite.checkpoint_policy,
                            "sqlite_version": sqlite.sqlite_version,
                            "user_version": sqlite.user_version,
                            "page_size": sqlite.page_size,
                            "kill_points": sqlite.kill_points,
                            "hooks_active": false,
                            "install_order": "sqlite-autocheckpoint-before-optional-business-hook",
                        },
                    }),
                )
                .map_err(event_failure)?;
        }
        let sqlite_schema = sqlite.as_ref().map_or_else(
            || {
                if runtime.listeners.iter().any(|l| l.mode.is_pinned()) {
                    mqttiumd_store_sqlite::SECURE_SCHEMA_VERSION
                } else {
                    mqttiumd_store_sqlite::SCHEMA_VERSION
                }
            },
            |s| s.user_version,
        );
        check_startup_cancel(&cancel)?;
        let sockets = bind_listeners(&binds)?;
        #[cfg(target_os = "linux")]
        if !sockets
            .iter()
            .all(|(_, socket)| crate::net::diag::answers(socket))
        {
            let warning = "the system does not say what waits in a socket (module tcp_diag): a \
                           client that falls silent while the broker does not read it is found \
                           only once it is read";
            crate::console::err(format_args!("mqttiumd: warning: {warning}"));
            events
                .emit("startup_warning", json!({"details": {"warning": warning}}))
                .map_err(event_failure)?;
        }
        // Once the listeners are bound: an instance refused its port never
        // touches the `pid_file` of the one that holds it.
        if let Some(pid_file) = pid_file
            && let Err(
                crate::privileges::Refused::PidFile(reason)
                | crate::privileges::Refused::Drop(reason),
            ) = pid_file.write(&mut crate::privileges::System)
        {
            return pid_file_refused(&reason);
        }
        let mut bound = Vec::with_capacity(sockets.len());
        for (id, socket) in &sockets {
            let address = socket
                .local_addr()
                .map_err(|_| Failure::plain("listen_address"))?;
            bound.push((*id, address));
        }
        let address = bound
            .first()
            .map(|(_, address)| *address)
            .ok_or_else(|| Failure::plain("listen_unavailable"))?;
        check_startup_cancel(&cancel)?;
        let profile = if runtime.listeners.iter().any(|l| l.mode.is_pinned()) {
            "mtls-will-pubsub-v1"
        } else {
            "tcp-will-pubsub-v1"
        };
        let pi_candidate_limit =
            mqttiumd_core::owner::outgoing_pi_candidate_limit(capacities.delivery_rows(), u16::MAX);
        let pi_bitmap_bits = mqttiumd_core::owner::OUTGOING_PI_BITMAP_BITS;
        let mut readiness = json!({
            "details": {
                "address": address.to_string(),
                "epoch": epoch.get().to_string(),
                "incarnation": incarnation.get().to_string(),
                "max_connections": limits.connections,
                "max_connections_bound": limits.connections_bound,
                "max_sessions": capacities.sessions,
                "max_packet_bytes": net::MAX_PACKET_BYTES,
                "max_client_id_bytes": limits.settings.max_client_id_bytes,
                "max_topic_bytes": limits.settings.max_topic_bytes,
                "max_payload_bytes": crate::writer::MAX_PAYLOAD,
                "receive_maximum": limits.settings.window(),
                "max_exchange_slots": capacities.exchange_slots(),
                "input_slots": net::INPUT_SLOTS,
                "output_slots": net::OUTPUT_SLOTS,
                "writer_slots": crate::writer::QUEUE,
                "commands_in_flight": limits.in_flight,
                "max_timers": limits.timers,
                "receipt_slots": crate::writer::MAX_RECEIPTS,
                "partial_packet_ms": limits.settings.bounds.partial_packet.as_millis() as u64,
                "connect_ms": limits.settings.bounds.connect.as_millis() as u64,
                "write_ms": limits.settings.bounds.write.as_millis() as u64,
                "remembered_connections": 8,
                "max_subscriptions": capacities.subscriptions,
                "max_targets": capacities.receivers,
                "outgoing_per_connection": mqttiumd_core::owner::MAX_OUTGOING_WINDOW,
                "outgoing_metadata": limits.outgoing_bindings,
                "outgoing_packet_identifier_max": u16::MAX,
                "outgoing_packet_identifier_probe_limit": pi_candidate_limit,
                "outgoing_payload_bytes": limits.settings.outgoing_bytes,
                "work_page_items": 8,
                "work_scan_ms": 100,
                "wildcard_subscriptions": true,
                "no_local": true,
                "shared_subscriptions": false,
                "subscription_identifiers": false,
                "sqlite_schema": sqlite_schema,
                "retained_available": true,
                "retained_topics": capacities.retained_messages,
                "max_replay_candidates": mqttiumd_contract::retained::MAX_REPLAYS,
                "profile": profile,
            },
        });
        if let Some(details) = readiness["details"].as_object_mut() {
            details.insert("storage_mode".into(), json!(storage_mode.mode_name()));
            details.insert(
                "durability_guarantee".into(),
                json!(storage_mode.durability_guarantee()),
            );
            details.insert(
                "snapshot_interval_secs".into(),
                json!(storage_mode.snapshot_interval_secs()),
            );
            details.insert("delivery_shards".into(), json!(delivery_shards));
            // The handshake budget of each TLS listener and its bound, when
            // the run has one (records 0067, 0082).
            if runtime.listeners.iter().any(|l| l.tls.is_some()) {
                details.insert(
                    "max_handshakes".into(),
                    json!(limits.settings.tls_max_handshakes),
                );
                details.insert(
                    "handshake_ms".into(),
                    json!(limits.settings.bounds.tls_handshake.as_millis() as u64),
                );
            }
            details.insert(
                "auth_per_source".into(),
                json!(limits.settings.auth_per_source),
            );
            details.insert("single_owner".into(), json!(crate::net::single_owner()));
            details.insert(
                "outgoing_packet_identifier_bitmap_bits".into(),
                json!(pi_bitmap_bits),
            );
            details.insert(
                "outgoing_packet_identifier_fallback_probes".into(),
                json!(pi_candidate_limit.saturating_sub(usize::from(pi_bitmap_bits))),
            );
            details.insert(
                "qos0_window".into(),
                json!(mqttiumd_core::owner::QOS0_WINDOW),
            );
            details.insert(
                "qos0_output_reserve".into(),
                json!(net::QOS0_OUTPUT_RESERVE),
            );
            details.insert(
                "session_expiry_timer_slots".into(),
                json!(capacities.sessions),
            );
            details.insert(
                "session_expiry_per_turn".into(),
                json!(SESSION_EXPIRY_PER_TURN),
            );
        }
        if let Some(security) = &runtime.security {
            events
                .emit(
                    "tls_profile",
                    json!({
                        "details": {
                            "version": "TLS1.3",
                            "client_certificate": "required",
                            "policy_fingerprint": hex_domain(security.policy.storage().fingerprint),
                            "max_handshakes": limits.settings.tls_max_handshakes,
                            "handshake_ms": limits.settings.bounds.tls_handshake.as_millis() as u64,
                            "handshake_bytes": security::HANDSHAKE_BYTES,
                            "certificate_bytes": limits.settings.client_chain.certificate_bytes,
                            "chain_bytes": security::CHAIN_BYTES,
                            "chain_certificates": limits.settings.client_chain.certificates,
                            "tls_buffer_bytes": security::TLS_BUFFER_BYTES,
                            "resumption": false,
                            "early_data": false,
                        },
                    }),
                )
                .map_err(event_failure)?;
        }
        events
            .emit(
                "will_capabilities",
                json!({
                    "details": {
                        "will": true,
                        // The highest Will QoS accepted: 0, 1 and 2 are.
                        "will_qos": 2,
                        "will_retain": true,
                        "will_delay_interval": 0,
                        "will_message_expiry": false,
                        "max_will_intents": capacities.wills,
                        "max_will_receipt_bytes": 8388608,
                    },
                }),
            )
            .map_err(event_failure)?;
        // Single-owner mode: this thread owns the poll of every connection.
        // Installed before the acceptors start and before readiness is
        // announced: a run that cannot serve is never ready, and leaves no
        // thread holding its listener (SO8).
        let inline = crate::net::single_owner();
        #[cfg(test)]
        let inline = inline || INSTALL_INLINE_FAILS.with(std::cell::Cell::get);
        if inline {
            install_owner(&runtime.wake)?;
        }
        // Every socket is accepted from before the run is ready; a failure
        // ends the accept threads already started.
        let mut acceptors = Vec::with_capacity(sockets.len());
        let accepting = sockets
            .into_iter()
            .try_for_each(|(id, socket)| {
                Acceptor::spawn(id, socket, cancel.clone(), runtime.wake.clone())
                    .map(|acceptor| acceptors.push(acceptor))
            })
            .and_then(|()| events.emit("ready", readiness).map_err(event_failure));
        if let Err(failure) = accepting {
            cancel.store(true, Ordering::Relaxed);
            stop_acceptors(acceptors, events, stop);
            return Err(failure);
        }
        // Whoever learns that the broker is ready finds its start in the
        // journal.
        events.wait_for_the_file();
        runtime.serves(&manager);
        // The line names the serving mode and why it was chosen. The
        // sharded mode has no model of its own protocol yet and known open
        // conditions (record 0066): the operator is told. So is the
        // single-owner mode: no model of its pass and of its owner's wake.
        let mode = if crate::net::single_owner() {
            "single-owner experimental"
        } else {
            "threaded"
        };
        let reason = crate::net::io_mode_reason();
        let shards = if delivery_shards > 0 {
            format!(", io={mode} ({reason}), delivery_shards={delivery_shards} experimental")
        } else {
            format!(", io={mode} ({reason})")
        };
        match storage_mode {
            crate::writer::StorageMode::Durable => {
                crate::console::out(format_args!("mqttiumd ready {address} ({profile}{shards})"));
            }
            crate::writer::StorageMode::Log => {
                crate::console::out(format_args!(
                    "mqttiumd ready {address} ({profile}, storage=log, durability={}{shards})",
                    storage_mode.durability_guarantee()
                ));
            }
            crate::writer::StorageMode::Volatile { .. } => {
                crate::console::out(format_args!(
                    "mqttiumd ready {address} ({profile}, storage=volatile, durability={}{shards})",
                    storage_mode.durability_guarantee()
                ));
            }
        }
        // The start-up report: what each socket exposes, and how. It
        // follows the readiness line, which stays the first.
        // A reader that stopped after the readiness line (a closed pipe)
        // never stops the broker.
        {
            use std::io::Write as _;
            let mut out = std::io::stdout().lock();
            for (id, address) in &bound {
                if let Some(listener) = runtime.listeners.get(id.index()) {
                    let _ = writeln!(
                        out,
                        "mqttiumd listener {address}: {}",
                        listener_mode(listener)
                    );
                }
            }
            let _ = out.flush();
        }
        serving = true;
        let served = (|| {
            if inline {
                return serve_single_owner(&mut runtime, &acceptors, &cancel);
            }
            while !cancel.load(Ordering::Relaxed) {
                #[cfg(test)]
                AFTER_SERVE_CANCEL_CHECK.with(|seam| {
                    if let Some(seam) = seam.borrow_mut().as_mut() {
                        seam(&acceptors[0], address);
                    }
                });
                let before = runtime.progress;
                // Whether this pass took every accepted transport: only then
                // may the pass end in a wait without a confirming pass.
                let accepts_drained = match accept_some(&mut runtime, &acceptors, &cancel)? {
                    Some(drained) => drained,
                    None => return Ok(()),
                };
                let held = AcceptHold::after_accepts(&runtime, accepts_drained);
                // One clock reading serves the pass and its interval checks
                // (the counters summary included): each is at most one pass
                // late.
                let now = Instant::now();
                crate::gaps::look(now);
                runtime.turn_at(now)?;
                let idle = runtime.progress == before;
                // A pass that made progress but left nothing behind needs no
                // confirming pass (`Runtime::after_pass`).
                // A transport held for close credit is taken by the pass
                // after the one that returned the credit.
                #[cfg(test)]
                census_pass(!idle);
                if !held.returned(&runtime) {
                    // A signal raised during the pass would end the wait at
                    // once (`Wake::wait_until` consumes it first): the next
                    // pass follows without the wait's decision and bound.
                    let Some(end) = runtime.served_end(idle, accepts_drained, now) else {
                        #[cfg(test)]
                        if runtime.pass_runnable(idle, accepts_drained).is_none() {
                            census_woke(Some(true), true, None, Instant::now());
                        }
                        continue;
                    };
                    #[cfg(test)]
                    if let Some(until) = end.wait_until() {
                        census_bound(&runtime, until);
                    }
                    #[cfg(test)]
                    let pending = runtime.wake.is_pending();
                    let _signalled = served_wait(&runtime.wake, end);
                    #[cfg(test)]
                    if let Some(signalled) = _signalled {
                        census_woke(Some(signalled), pending, None, Instant::now());
                    }
                }
            }
            Ok(())
        })();
        // A run that ends on a failure stops its acceptors too: one in its
        // pause reads the flag.
        cancel.store(true, Ordering::Relaxed);
        stop_acceptors(acceptors, events, stop);
        runtime.newcomers.clear();
        served
    })();
    cancel.store(true, Ordering::Relaxed);
    // A typed startup/read failure remains authoritative and performs no
    // further durable writes. A normal stop commits the ends the next start
    // could not find.
    let session_result = if result.is_ok() {
        let sessions = runtime.shutdown_sessions(stop);
        if sessions.is_ok() {
            step(events, "clients_closed");
        }
        // The skips of the queue bound counted since the last record, inside
        // its interval included, are written before the stop.
        sessions.and(runtime.flush_queue_dropped())
    } else {
        // A run that served leaves its clients' ends uncommitted.
        if serving {
            stop.given_up();
        }
        Ok(())
    };
    for (generation, p) in std::mem::take(&mut runtime.peers) {
        p.io.close();
        runtime.retiring.retire(generation, p.io);
    }
    let socket_result = release_at_stop(&mut runtime, stop);
    if socket_result.is_ok() {
        step(events, "transports_closed");
    }
    let (shard_result, masked_shard_fault) = if let Some(pool) = runtime.take_shards() {
        #[cfg(test)]
        let pool = before_shard_stop(pool);
        pool.shutdown_reporting(stop)
    } else {
        (Ok(()), None)
    };
    // What was counted since the last summary, the stop of the shards
    // included, is not lost at the end.
    runtime.local_tallies.add_into_shared();
    let flushed = runtime.events.flush_tallies().map_err(event_failure);
    run_outcome(
        events,
        result,
        session_result,
        socket_result,
        (shard_result, masked_shard_fault),
        flushed,
    )
}

/// The runtime a run starts from the writer's boot: the owner and its
/// authority, the session cache with each recovered session's revision and
/// the expiry timer of each detached one, and every scan and interval
/// stamped at this instant of the actors' clock.
#[allow(clippy::too_many_arguments)]
pub(super) fn runtime_on_boot<'a>(
    writer: StoreHandle<'a>,
    boot: Boot,
    wake: crate::wake::Wake,
    hooks: Hooks,
    events: &Events,
    security: Option<Security>,
    limits: Limits,
    delivery_shards: usize,
) -> Result<Runtime<'a>, Failure> {
    let _ = &hooks;
    let epoch = boot.grant.epoch();
    let incarnation = boot.grant.incarnation();
    let total_owners = NonZeroU32::new(
        u32::try_from(delivery_shards)
            .ok()
            .and_then(|n| n.checked_add(1))
            .ok_or_else(|| Failure::plain("authority_allocation"))?,
    )
    .ok_or_else(|| Failure::plain("authority_allocation"))?;
    let mut authority = OwnerAuthority::from_grant(boot.grant, total_owners)
        .map_err(|_| Failure::plain("authority_allocation"))?;
    let outbox = authority
        .create_outbox(
            LogicalOwnerId::new(0),
            NonZeroUsize::new(limits.effect_box).expect("nonzero"),
            nz(64),
        )
        .map_err(|_| Failure::plain("outbox_creation"))?;
    let capacities = *limits.capacities();
    let sessions = capacities.sessions();
    let mut filter_key = [0; 16];
    getrandom::fill(&mut filter_key).map_err(|_| Failure::plain("random_unavailable"))?;
    let accepting = limits.settings.accepting_bytes;
    let accepting_retained = crate::stored_memory::Transit::accepting_retained(accepting);
    let mut owner = Owner::new(
        OwnerConfig {
            max_sessions: nz(capacities.sessions),
            max_routes: nz(capacities.subscriptions),
            max_exchanges: nz(capacities.exchange_slots()),
            max_deliveries: nz(capacities.delivery_table()),
            session_qos2_exchanges: nz(capacities.exchanges.into()),
            account: AccountId::new(1),
            outgoing_bytes: limits.settings.outgoing_bytes,
            payload_bytes: PayloadBytes::new(accepting - accepting_retained),
            resolution_delay: super::RESOLUTION_DELAY,
            retained_operations: nz(128),
            remembered_connections: nz(8),
            filter_key: FilterKey::new(filter_key),
        },
        outbox,
    )
    .map_err(|refused| Failure::unmade_owner("owner_creation", &refused.reason))?;
    owner.watch_bindings();
    if limits.settings.sys_interval != 0 {
        owner.publish_broker_topics();
    }
    owner.set_open_resolution_delay(super::open_resolution_delay_for(
        limits.settings.bounds.connect,
    ));
    owner.set_message_size_limit(limits.settings.message_size_limit);
    owner.set_queue_limit(limits.settings.max_queued_messages);
    owner.set_retained_in_flight(
        super::retained_in_flight(limits.in_flight, boot.storage_mode),
        accepting_retained,
    );
    owner.set_messages_in_flight(super::messages_in_flight(
        limits.in_flight,
        boot.storage_mode,
    ));
    // The direct writer applies a business Persist when the sink accepts it
    // and queues its answer before any later input: no deadline can fire
    // before that answer (record 0001).
    owner.set_persist_answered_on_accept(writer.is_direct());
    // A count made by any thread signals this coordinator.
    events.notify(&wake);
    #[cfg(feature = "test-hooks")]
    let enable_inline_claims = hooks.directory.is_none();
    #[cfg(not(feature = "test-hooks"))]
    let enable_inline_claims = true;
    if enable_inline_claims {
        owner.enable_inline_claims();
    }
    if delivery_shards > 0 {
        owner.enable_delegated_deliveries();
    }
    let mut session_revisions = SegmentedMap::with_limit(sessions);
    for s in boot.sessions.values() {
        session_revisions.insert(s.id, s.revision);
    }
    // The worker handle stays in outer run for cleanup even if recovery fails.
    let expiry_timers = boot
        .sessions
        .values()
        .filter_map(|s| {
            s.detached
                .as_deref()
                .copied()
                .filter(|d| d.deadline.is_some())
                .map(|detached| {
                    (
                        s.id,
                        ExpiryTimer {
                            guard: SessionGuard {
                                session: s.id,
                                opened_by: s.opened_by,
                            },
                            detached,
                            queued: false,
                        },
                    )
                })
        })
        .collect();
    let ready_peers = net::ReadyQueue::new();
    ready_peers.live.count_in(events.frames_written());
    let sys = super::sys_tree::SysTree::new(limits.settings.sys_interval, crate::mono::now())
        .with_log(events.take_for_topics(), &wake);
    Ok(Runtime {
        progress: 0,
        wake,
        counters_due: super::wait_bound::OwedInstant::NONE,
        sys,
        manager: ServiceManager::default(),
        alive_due: super::wait_bound::OwedInstant::NONE,
        local_tallies: events.local_tallies(),
        limits,
        listeners: ListenerRuntime::single(security.as_ref()),
        newcomers: Vec::new(),
        first_lane: 0,
        security,
        access: std::sync::Arc::new(mqttiumd_contract::access::AllowAll),
        auth: crate::auth::gate::AuthState::new(
            vec![crate::auth::gate::ListenerAuth::native()],
            limits.settings.bounds.connect,
        ),
        reload: super::reload::Reload::default(),
        message_expiry_request: None,
        message_expiry_retry: false,
        message_expiry_retry_attempts: 0,
        message_expiry_deferred: super::wait_bound::OwedInstant::NONE,
        message_expiry_observation: None,
        message_expiry_after: None,
        message_expiry_scan: crate::mono::now(),
        wait_bound: std::cell::Cell::default(),
        message_expiry_input: None,
        message_scan_left: false,
        session_scan_left: false,
        pass_now: None,
        message_expiry_refused: false,
        message_expiry_blocked: false,
        will_barrier_blocked: false,
        last_refusal: None,
        peer_deadlines: super::peer_deadlines::PeerDeadlines::with_bounds(limits.settings.bounds),
        message_last_time: None,
        last_message_clock_sync: crate::mono::now(),
        message_clock_needed: true,
        clock: boot.clock,
        civil: boot.civil,
        system_clock: boot.system_clock,
        clock_anchor: boot.clock_anchor,
        clock_checkpoint: None,
        clock_checkpoint_deferred: super::wait_bound::OwedInstant::NONE,
        last_clock_checkpoint: crate::mono::now(),
        anchor_used: false,
        checkpoint_degraded: false,
        session_deadlines: SessionDeadlines::restored(&expiry_timers),
        expiry_timers,
        lifecycle: super::lifecycle_queue::waiting::LifecycleQueue::default(),
        last_expiry_inventory: None,
        owner,
        _authority: authority,
        shards: None,
        shard_notices: Vec::new(),
        pending_suback_notify: SegmentedSet::with_limit(sessions),
        incarnation,
        epoch,
        writer,
        events: events.clone(),
        peers: PeerTable::new(sessions),
        topic_cache: codec::TopicCache::new(),
        ready_peers,
        room_wanted: true,
        input_room: Arc::new(
            net::InputRoom::new(
                usize::try_from(limits.settings.arriving_bytes).unwrap_or(usize::MAX),
                net::PACKET_ROOM,
            )
            .with_reserve(),
        ),
        admitted_of: Vec::new(),
        ready_raw: Vec::new(),
        pending_peers: PendingPeers::new(sessions),
        capacity_waiters: 0,
        retiring: Retiring::default(),
        stopping: false,
        session_ids: boot.sessions.values().map(|s| s.id).collect(),
        session_revisions,
        sessions: boot.sessions.into(),
        session_requests: SessionRequests::new(),
        will_connects: BTreeMap::new(),
        closing_generations: BTreeMap::new(),
        incumbents: SegmentedMap::with_limit(sessions),
        will_reads: None,
        // No request in flight yet, and no delivery shards before
        // `set_shards`: the pages' share is reserved whole.
        writer_pending: page_quota(limits.in_flight),
        last_will_deferred: None,
        next_session_request: 0,
        generation: ConnectionGeneration::new(0),
        peer_cursor: 0,
        peer_keys: Vec::new(),
        scratch_incoming: VecDeque::new(),
        scratch_written: Vec::new(),
        scratch_progress: Vec::new(),
        scratch_responses: Vec::new(),
        queue_dropped: super::QueueDroppedJournal::new(sessions),
        sink_close: Vec::new(),
        sink_output_ended: Vec::new(),
        sink_mark_pending: Vec::new(),
        sink_work_targets: Vec::new(),
        sink_attach_ready: Vec::new(),
        sink_suback_ready: Vec::new(),
        inputs: Ordered::default(),
        ack_inputs: Ordered::default(),
        ack_streak: 0,
        releases: Releases::default(),
        control_inputs: Lane::default(),
        closing_inputs: Closes::new(sessions),
        terminal_inputs: Results::default(),
        terminal_effects: ScopedSeqMap::with_scope(
            (epoch, LogicalOwnerId::new(0)),
            capacities.delivery_rows(),
        ),
        deferred_inputs: VecDeque::new(),
        deferred_by_conn: SegmentedMap::with_limit(sessions),
        business_reserve: limits.control_reserve(),
        deferred_route_packets: 0,
        effects_awaited: false,
        deferred_retries: 0,
        deferred_refusal: None,
        wide: Default::default(),
        others_went: false,
        will_read_waits: false,
        progress_at: peer_deadlines::Progress {
            credit: crate::mono::now(),
            line: crate::mono::now(),
        },
        #[cfg(test)]
        force_result_capacity: None,
        #[cfg(test)]
        force_packet_capacity: None,
        #[cfg(test)]
        force_ack_capacity: None,
        #[cfg(test)]
        forced_release_owed: false,
        #[cfg(test)]
        force_pubrec_capacity: None,
        #[cfg(test)]
        hold_delivery_claimed: false,
        #[cfg(test)]
        hold_effects: false,
        #[cfg(test)]
        hold_inbound_released: false,
        #[cfg(test)]
        hold_receipts_collected: false,
        #[cfg(test)]
        hold_will_page: false,
        #[cfg(test)]
        hold_barrier_of: None,
        #[cfg(test)]
        hold_lifecycle_plan: false,
        #[cfg(test)]
        held_barrier: None,
        #[cfg(test)]
        force_result_slots: None,
        #[cfg(test)]
        force_work_capacity: None,
        #[cfg(test)]
        held_results: Vec::new(),
        #[cfg(test)]
        selection_trace: None,
        #[cfg(feature = "model-trace")]
        takeover_trace: None,
        timers: super::timers::Timers::default(),
        inflight: ScopedSeqMap::with_scope((epoch, LogicalOwnerId::new(0)), super::WRITER_INPUTS),
        lifecycle_inflight: BTreeMap::new(),
        reply_pools: crate::writer::permits::ReplyPools::new(),
        answer_permits: Vec::new(),
        lifecycle_room_waits: false,
        lifecycle_settle_due: false,
        lifecycle_extra_steps: 0,
        #[cfg(test)]
        lifecycle_plans: Vec::new(),
        reply_room_waits: false,
        scratch_lifecycle_ops: Vec::new(),
        outbox_lifecycle_resolves: BTreeSet::new(),
        control_barriers_answered: 0,
        last_session_change: None,
        batch_session_changes: Vec::new(),
        session_cardinality_dirty: false,
        last_session_cardinality: None,
        work_reads: ScopedSeqMap::with_scope((epoch, LogicalOwnerId::new(0)), super::WRITER_INPUTS),
        page_permits: ScopedSeqMap::with_scope(
            (epoch, LogicalOwnerId::new(0)),
            super::WRITER_INPUTS,
        ),
        read_line: ReadLine::new(sessions),
        room: RoomWatch::default(),
        pending_work: Turns::new(sessions),
        queued_work_sessions: SegmentedSet::with_limit(sessions),
        cached_bindings: SegmentedMap::with_limit(sessions),
        bindings_dirty: true,
        rebound: Vec::new(),
        scratch_rebound: Vec::new(),
        timers_dirty: false,
        receipt_pressure_blocked: false,
        last_work_scan: crate::mono::now(),
        last_will_scan: crate::mono::now(),
        last_maintenance_flush: crate::mono::now(),
        maintenance_needed: false,
        maintenance_asked: None,
        #[cfg(feature = "test-hooks")]
        work_cache: BTreeMap::new(),
        #[cfg(feature = "test-hooks")]
        deferred_work: VecDeque::new(),
        #[cfg(feature = "test-hooks")]
        emission_barriers: VecDeque::new(),
        #[cfg(feature = "test-hooks")]
        last_consume_result: None,
        started: crate::mono::now(),
        #[cfg(feature = "test-hooks")]
        captured: None,
        #[cfg(feature = "test-hooks")]
        hooks,
        #[cfg(feature = "test-hooks")]
        deferred_ack: None,
        #[cfg(feature = "test-hooks")]
        deferred_ack_used: false,
        retained_output: Default::default(),
        frames: ScopedSeqMap::with_scope(
            (epoch, LogicalOwnerId::new(0)),
            capacities.delivery_rows(),
        ),
        puback_observation: 0,
        #[cfg(feature = "test-hooks")]
        copied_puback: None,
        #[cfg(feature = "test-hooks")]
        deferred_outgoing_written: None,
        #[cfg(feature = "test-hooks")]
        copied_outgoing_frame: None,
        #[cfg(feature = "test-hooks")]
        last_finish_result: None,
        #[cfg(feature = "test-hooks")]
        copied_session_change: None,
        #[cfg(feature = "test-hooks")]
        copied_session_close: None,
    })
}

/// Retires the boot-time timer and waits, as `stop` says, for the closing
/// transports to finish and for the timer's task to release it. The task
/// ends at its loop's next turn: in the single-owner mode, a drive of this
/// wait, before the thread that owns the loop returns to the caller. A
/// transport left unfinished fails the stop, and so does a timer still
/// held: the caller's thread may keep the descriptor after the run.
pub(super) fn release_at_stop(
    runtime: &mut Runtime<'_>,
    stop: &mut StopWait,
) -> Result<(), Failure> {
    runtime.session_deadlines.retire_boot_timer();
    stop.enter(StopPhase::Transports);
    let mut fewest = Fewest::new();
    loop {
        let left = runtime.retiring.iter().filter(|p| !p.is_finished()).count()
            + usize::from(!runtime.session_deadlines.boot_timer_released());
        if left == 0 || !stop.goes_on(fewest.steps([left]), left) {
            break;
        }
        // The single-owner mode drives the closing transports meanwhile.
        crate::net::pause(Duration::from_millis(2));
    }
    let mut held = 0;
    for mut p in std::mem::take(&mut runtime.retiring) {
        held += usize::from(!p.join_finished());
    }
    if held != 0 {
        incomplete(stop, &runtime.events, "socket_deadline", held);
        return Err(Failure::plain("socket_shutdown_deadline"));
    }
    if !runtime.session_deadlines.boot_timer_released() {
        incomplete(stop, &runtime.events, "boot_timer_deadline", 1);
        return Err(Failure::plain("boot_timer_shutdown_deadline"));
    }
    Ok(())
}

/// The outcome of a run once its sessions, transports and shards have
/// stopped, before the writer's: a shard left running is the outcome, any
/// earlier failure journalled after it; otherwise the first failure in the
/// order of the stop, the run's own first.
pub(super) fn run_outcome(
    events: &Events,
    result: Result<(), Failure>,
    session_result: Result<(), Failure>,
    socket_result: Result<(), Failure>,
    shards: (Result<(), Failure>, Option<Failure>),
    flushed: Result<(), Failure>,
) -> Result<(), Failure> {
    let (shard_result, masked_shard_fault) = shards;
    match shard_result {
        // A shard left running is the outcome of the run: its thread may
        // still hold accepted work. An earlier failure is journalled first,
        // and so is the fault of a shard that was joined.
        Err(failure) if failure.code == SHARD_DEADLINE => {
            let _ = events.emit(
                "shutdown_incomplete",
                json!({"details":{"code":"shard_deadline","accepted_outcome":"unknown"}}),
            );
            if let Some(joined) = masked_shard_fault {
                let _ = events.emit("startup_or_runtime_refused", joined.fields());
            }
            if let Err(earlier) = result.and(session_result).and(socket_result).and(flushed) {
                let _ = events.emit("startup_or_runtime_refused", earlier.fields());
            }
            Err(failure)
        }
        shard_result => result
            .and(session_result)
            .and(shard_result)
            .and(socket_result)
            .and(flushed),
    }
}

/// The refusals of a start whose store completed no step for its bound.
const STORE_GAVE_NO_ANSWER: [&str; 6] = [
    "startup_deadline",
    "recovery_deadline",
    "queued_counts_deadline",
    "startup_collection_deadline",
    "receipt_registration_deadline",
    "startup_reconcile_deadline",
];

/// The failure of a run that left a shard thread running.
const SHARD_DEADLINE: &str = "shard_shutdown_deadline";

/// Tests: the coordinator steps a single-owner pass may take
/// (`OWNER_STEPS`).
#[cfg(test)]
pub(super) const OWNER_STEPS_FOR_TEST: usize = OWNER_STEPS;
/// Tests: the longest wait of deferred write completions
/// (`DEFERRED_WAIT`).
#[cfg(test)]
pub(super) const DEFERRED_WAIT_FOR_TEST: Duration = DEFERRED_WAIT;

#[cfg(test)]
mod accept_stall_tests {
    use super::{
        ACCEPT_STALLED_INTERVAL, AcceptStalls, error_of_one_connection, passing_accept_error,
    };
    use nix::errno::Errno;
    use std::time::{Duration, Instant};

    /// The first failure is reported at once, then one in each interval,
    /// with every failure since the previous report counted once.
    #[test]
    fn a_stalled_accept_is_reported_once_per_interval() {
        let start = Instant::now();
        let mut stalls = AcceptStalls::default();
        assert_eq!(stalls.failed(start), Some(1));
        let mut reported = Vec::new();
        for step in 1..=900_u32 {
            let at = start + Duration::from_millis(100) * step;
            if let Some(failures) = stalls.failed(at) {
                reported.push((at - start, failures));
            }
        }
        assert_eq!(
            reported,
            [1_u32, 2, 3].map(|n| (ACCEPT_STALLED_INTERVAL * n, 300))
        );
    }

    /// Out of descriptors or memory, or forbidden, the accept is tried again
    /// after a pause; after the error of one connection, at once. An error of
    /// the listening socket ends the acceptor.
    #[test]
    fn an_accept_error_passes_or_ends_the_acceptor() {
        let passes = |errno: Errno| passing_accept_error(&errno.into()) == Some(errno);
        for errno in [
            Errno::EMFILE,
            Errno::ENFILE,
            Errno::ENOBUFS,
            Errno::ENOMEM,
            Errno::EPERM,
        ] {
            assert!(passes(errno), "{errno}");
            assert!(!error_of_one_connection(&errno.into()), "{errno}");
        }
        for errno in [
            Errno::ENETDOWN,
            Errno::EPROTO,
            Errno::ENOPROTOOPT,
            Errno::EHOSTDOWN,
            Errno::ENONET,
            Errno::EHOSTUNREACH,
            Errno::EOPNOTSUPP,
            Errno::ENETUNREACH,
            Errno::ECONNRESET,
            Errno::ETIMEDOUT,
        ] {
            assert!(!passes(errno), "{errno}");
            assert!(error_of_one_connection(&errno.into()), "{errno}");
        }
        for errno in [Errno::EBADF, Errno::EFAULT, Errno::EINVAL, Errno::ENOTSOCK] {
            assert!(!passes(errno), "{errno}");
            assert!(!error_of_one_connection(&errno.into()), "{errno}");
        }
        assert!(passing_accept_error(&std::io::Error::other("not the system's")).is_none());
    }
}
#[cfg(test)]
mod collision_tests {
    use super::paths_collide_with_db;

    /// The events journal may take no name of the store, the second
    /// segment of a log rotation included.
    #[test]
    fn the_events_path_may_not_take_a_name_of_the_store() {
        let db = std::path::Path::new("store.db");
        for name in [
            "store.db",
            "store.db-wal",
            "store.db-shm",
            "store.db.mlog",
            "store.db.mlog.next",
            "store.db.writer-lock",
        ] {
            assert!(
                paths_collide_with_db(std::path::Path::new(name), db),
                "{name}"
            );
        }
        assert!(!paths_collide_with_db(
            std::path::Path::new("events.jsonl"),
            db
        ));
    }

    /// Nor may it lie inside the temporary directory of the log store,
    /// `<db>.mqttiumd-tmp`: the store owns that directory, refuses to open
    /// when it holds anything but its own files, and removes the files
    /// there whose names are its temporary names.
    #[test]
    fn the_events_path_may_not_lie_in_the_temporary_directory_of_the_store() {
        let db = std::path::Path::new("store.db");
        for name in [
            "store.db.mqttiumd-tmp",
            "store.db.mqttiumd-tmp/events.jsonl",
            "store.db.mqttiumd-tmp/snapshot.1.2.tmp",
            "store.db.mqttiumd-tmp/deeper/events.jsonl",
        ] {
            assert!(
                paths_collide_with_db(std::path::Path::new(name), db),
                "{name}"
            );
        }
        assert!(!paths_collide_with_db(
            std::path::Path::new("store.db.mqttiumd-tmp-other/events.jsonl"),
            db
        ));
    }

    /// Nor may it reach that directory through a symbolic link: an
    /// ancestor of the events path that is a link into it is resolved
    /// before it is compared.
    #[test]
    fn the_events_path_may_not_reach_the_temporary_directory_through_a_link() {
        let dir = std::env::temp_dir().join(format!("mqttiumd-events-link-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("store.db.mqttiumd-tmp")).unwrap();
        std::os::unix::fs::symlink("store.db.mqttiumd-tmp", dir.join("link")).unwrap();
        let db = dir.join("store.db");
        for name in ["link/events.jsonl", "link/deeper/events.jsonl", "link"] {
            assert!(paths_collide_with_db(&dir.join(name), &db), "{name}");
        }
        assert!(!paths_collide_with_db(&dir.join("events.jsonl"), &db));
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// Loom harnesses of the counted acceptor lanes (ADR 0072): the count
/// (`Acceptor::queued`), the lane's end (`LaneEnd`) and the wake, against a
/// coordinator that reads the lane only when its count is not zero
/// (`accept_lane`) and otherwise waits on the wake with no time bound. The
/// lane is `wake::bounded`, Loom-instrumented, in place of the `mpsc` lane
/// Loom cannot see. Bounds: two threads (acceptor, coordinator), a lane of
/// two places, two items at most, then the acceptor's end, a signal of
/// another source pending when the acceptor starts; or two acceptors of
/// one item each; three preemptions (`BOUND`).
#[cfg(all(loom, test))]
mod loom_tests {
    use super::{LaneCount, LaneEnd, lane_is_quiet, publish_counted, send_counted, uncount};
    use crate::auth::pool::loom_tests::{model_preempting, unfenced};
    use crate::sync::{AtomicUsize, Ordering};
    use crate::wake::loom_tests::lost_signal;
    use crate::wake::{LaneReceiver, LaneSender, Wake, bounded};
    use std::sync::mpsc::TryRecvError;

    /// The preemptions of an execution: every interleaving with at most
    /// three is explored.
    const BOUND: usize = 3;

    /// How the acceptor counts, publishes and wakes; `Code` is the code.
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Variant {
        Code,
        /// Relaxed on the count and a plain wake (run with `Wake`'s fences
        /// left out, `unfenced`).
        RelaxedNoFence,
        /// Release on the count, Acquire on its reading, and a plain wake
        /// (run with `Wake`'s fences left out, `unfenced`).
        ReleaseAcquireNoFence,
        /// The item counted after it is sent.
        CountedAfterSend,
        /// The end signalled without being counted.
        EndNotCounted,
        /// The end dropped before the sender.
        EndBeforeSender,
    }

    fn quiet(mode: Variant, queued: &AtomicUsize) -> bool {
        match mode {
            Variant::RelaxedNoFence => queued.load(Ordering::Relaxed) == 0,
            Variant::ReleaseAcquireNoFence => queued.load(Ordering::Acquire) == 0,
            _ => lane_is_quiet(queued),
        }
    }

    fn send(mode: Variant, queued: &AtomicUsize, wake: &Wake, lane: &LaneSender<u32>, item: u32) {
        match mode {
            Variant::RelaxedNoFence | Variant::ReleaseAcquireNoFence => {
                let order = if mode == Variant::RelaxedNoFence {
                    Ordering::Relaxed
                } else {
                    Ordering::Release
                };
                queued.fetch_add(1, order);
                lane.send(item).unwrap();
                wake.wake();
            }
            Variant::CountedAfterSend => {
                lane.send(item).unwrap();
                queued.fetch_add(1, Ordering::Relaxed);
                publish_counted(wake);
            }
            _ => assert!(send_counted(queued, wake, || lane.send(item).is_ok())),
        }
    }

    /// The end of the acceptor's thread under `mode`.
    struct End(Variant, LaneCount, Wake);

    impl Drop for End {
        fn drop(&mut self) {
            match self.0 {
                Variant::RelaxedNoFence => {
                    self.1.fetch_add(1, Ordering::Relaxed);
                    self.2.wake();
                }
                Variant::ReleaseAcquireNoFence => {
                    self.1.fetch_add(1, Ordering::Release);
                    self.2.wake();
                }
                Variant::EndNotCounted => publish_counted(&self.2),
                _ => drop(LaneEnd(LaneCount::clone(&self.1), self.2.clone())),
            }
        }
    }

    /// The coordinator's passes (`accept_lane`) until it has taken `items`
    /// and, when `end`, seen the lane closed; it waits on `wake` after a
    /// pass that found nothing.
    fn coordinate(
        mode: Variant,
        queued: &AtomicUsize,
        lane: &LaneReceiver<u32>,
        wake: &Wake,
        items: usize,
        end: bool,
    ) -> Vec<u32> {
        let mut taken = Vec::new();
        let mut closed = false;
        loop {
            if !quiet(mode, queued) {
                loop {
                    match lane.try_recv() {
                        Ok(item) => {
                            assert!(uncount(queued) > 0, "an item taken before it was counted");
                            taken.push(item);
                        }
                        Err(TryRecvError::Empty) => break,
                        Err(TryRecvError::Disconnected) => {
                            closed = true;
                            break;
                        }
                    }
                }
            }
            if taken.len() == items && closed == end {
                return taken;
            }
            wake.wait_for(None);
        }
    }

    /// An acceptor sends `items` items and keeps its lane open.
    fn items(mode: Variant, items: u32, prior_signal: bool) {
        model_preempting(BOUND, move || {
            let wake = Wake::new();
            if prior_signal {
                wake.wake();
            }
            let queued = LaneCount::new(AtomicUsize::new(0));
            let (sender, lane) = bounded::<u32>(2);
            let acceptor = {
                let (queued, wake) = (LaneCount::clone(&queued), wake.clone());
                loom::thread::spawn(move || {
                    for item in 0..items {
                        send(mode, &queued, &wake, &sender, item);
                    }
                    sender
                })
            };
            let taken = coordinate(mode, &queued, &lane, &wake, items as usize, false);
            drop(acceptor.join().unwrap());
            assert_eq!(taken, (0..items).collect::<Vec<_>>());
            assert_eq!(queued.load(Ordering::Relaxed), 0);
        });
    }

    /// Two acceptors, each with its own lane and count and one item, wake
    /// one coordinator: either one's wake may find the other's signal
    /// pending and leave it as it is. The coordinator's pass reads both
    /// lanes (`accept_some`). Bounds: three threads, one item per lane.
    fn two_acceptors(mode: Variant) {
        model_preempting(BOUND, move || {
            let wake = Wake::new();
            let lanes: Vec<_> = (0..2)
                .map(|n| {
                    let queued = LaneCount::new(AtomicUsize::new(0));
                    let (sender, lane) = bounded::<u32>(1);
                    let acceptor = {
                        let (queued, wake) = (LaneCount::clone(&queued), wake.clone());
                        loom::thread::spawn(move || {
                            send(mode, &queued, &wake, &sender, n);
                            sender
                        })
                    };
                    (queued, lane, acceptor)
                })
                .collect();
            let mut taken = [false; 2];
            while taken != [true; 2] {
                for (n, (queued, lane, _)) in lanes.iter().enumerate() {
                    if !taken[n] && !quiet(mode, queued) {
                        if let Ok(item) = lane.try_recv() {
                            assert_eq!(item, n as u32);
                            assert!(uncount(queued) > 0, "an item taken before it was counted");
                            taken[n] = true;
                        }
                    }
                }
                if taken != [true; 2] {
                    wake.wait_for(None);
                }
            }
            for (queued, _, acceptor) in lanes {
                drop(acceptor.join().unwrap());
                assert_eq!(queued.load(Ordering::Relaxed), 0);
            }
        });
    }

    /// An acceptor sends `items` items, then its thread ends: the sender is
    /// dropped before the end (declared after it), as in `Acceptor::spawn`.
    fn end(mode: Variant, items: u32, prior_signal: bool) {
        model_preempting(BOUND, move || {
            let wake = Wake::new();
            if prior_signal {
                wake.wake();
            }
            let queued = LaneCount::new(AtomicUsize::new(0));
            let (sender, lane) = bounded::<u32>(2);
            let acceptor = {
                let (queued, wake) = (LaneCount::clone(&queued), wake.clone());
                loom::thread::spawn(move || {
                    if mode == Variant::EndBeforeSender {
                        let sender = sender;
                        let _end = End(mode, LaneCount::clone(&queued), wake.clone());
                        for item in 0..items {
                            send(mode, &queued, &wake, &sender, item);
                        }
                    } else {
                        let _end = End(mode, LaneCount::clone(&queued), wake.clone());
                        let sender = sender;
                        for item in 0..items {
                            send(mode, &queued, &wake, &sender, item);
                        }
                    }
                })
            };
            let taken = coordinate(mode, &queued, &lane, &wake, items as usize, true);
            acceptor.join().unwrap();
            assert_eq!(taken, (0..items).collect::<Vec<_>>());
        });
    }

    /// A signal of another source is pending when the acceptor sends its
    /// item: its wake leaves it as it is, and the coordinator consumes it
    /// before it reads the count.
    #[test]
    fn loom_acceptor_lane_delivers_item_across_zero_skip_and_wake() {
        items(Variant::Code, 1, true);
    }

    #[test]
    fn loom_acceptor_lanes_of_two_acceptors_deliver_both_items() {
        two_acceptors(Variant::Code);
    }

    #[test]
    #[should_panic(expected = "lost signal")]
    fn loom_acceptor_lanes_of_two_acceptors_relaxed_without_fence_lose_an_item() {
        lost_signal(
            "runtime::start::loom_tests::loom_acceptor_lanes_of_two_acceptors_relaxed_without_fence_lose_an_item",
            || {
                unfenced();
                two_acceptors(Variant::RelaxedNoFence)
            },
        );
    }

    #[test]
    fn loom_acceptor_lane_delivers_two_items() {
        items(Variant::Code, 2, false);
    }

    #[test]
    fn loom_acceptor_lane_end_wakes_and_reports_disconnect() {
        end(Variant::Code, 0, true);
    }

    #[test]
    fn loom_acceptor_lane_end_after_an_item_reports_disconnect() {
        end(Variant::Code, 1, false);
    }

    #[test]
    #[should_panic(expected = "lost signal")]
    fn loom_acceptor_lane_relaxed_without_fence_loses_an_item() {
        lost_signal(
            "runtime::start::loom_tests::loom_acceptor_lane_relaxed_without_fence_loses_an_item",
            || {
                unfenced();
                items(Variant::RelaxedNoFence, 1, true)
            },
        );
    }

    #[test]
    #[should_panic(expected = "lost signal")]
    fn loom_acceptor_lane_release_acquire_without_fence_loses_an_item() {
        lost_signal(
            "runtime::start::loom_tests::loom_acceptor_lane_release_acquire_without_fence_loses_an_item",
            || {
                unfenced();
                items(Variant::ReleaseAcquireNoFence, 1, true)
            },
        );
    }

    #[test]
    #[should_panic(expected = "lost signal")]
    fn loom_acceptor_lane_relaxed_without_fence_misses_the_end() {
        lost_signal(
            "runtime::start::loom_tests::loom_acceptor_lane_relaxed_without_fence_misses_the_end",
            || {
                unfenced();
                end(Variant::RelaxedNoFence, 0, true)
            },
        );
    }

    #[test]
    #[should_panic(expected = "taken before it was counted")]
    fn loom_acceptor_lane_counted_after_send_mutant_fails() {
        items(Variant::CountedAfterSend, 2, false);
    }

    #[test]
    #[should_panic(expected = "lost signal")]
    fn loom_acceptor_lane_end_without_count_increment_misses_disconnect() {
        lost_signal(
            "runtime::start::loom_tests::loom_acceptor_lane_end_without_count_increment_misses_disconnect",
            || end(Variant::EndNotCounted, 0, false),
        );
    }

    #[test]
    #[should_panic(expected = "lost signal")]
    fn loom_acceptor_lane_end_dropped_before_sender_misses_disconnect() {
        lost_signal(
            "runtime::start::loom_tests::loom_acceptor_lane_end_dropped_before_sender_misses_disconnect",
            || end(Variant::EndBeforeSender, 0, false),
        );
    }
}
