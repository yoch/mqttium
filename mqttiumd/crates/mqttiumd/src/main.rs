//! Experimental durable hierarchical MQTT TCP broker.
use mqttiumd::{
    capacities::Capacities,
    config,
    runtime::{Config, Limits, run},
    security::{Security, TlsFiles},
    stored_memory::SizeSetting,
    writer::{self, Hooks, StorageMode},
};
use std::path::{Path, PathBuf};
use std::time::Duration;

/// The serving mode of the network I/O.
#[derive(Debug, PartialEq, Eq)]
enum IoMode {
    /// The coordinator owns the poll and runs the socket turns.
    SingleOwner,
    /// Reactor threads: the number set, or the default number.
    Threads(Option<usize>),
}

/// Chooses the serving mode, and says why. The single-owner mode serves
/// plain TCP without delivery shards, in any storage mode (the writer
/// thread of the log and durable modes signals the owner through its
/// Wake). It is the default where it serves; TLS or delivery shards keep
/// the reactor threads by default. A setting of the I/O threads wins, and
/// an explicit `--io-threads 0` with TLS or shards is refused, not half
/// supported.
fn serving_mode(
    io_threads: Option<usize>,
    tls: bool,
    delivery_shards: usize,
) -> Result<(IoMode, &'static str), String> {
    match io_threads {
        Some(0) if tls => {
            Err("--io-threads 0 (single-owner, experimental) does not support TLS".to_owned())
        }
        Some(0) if delivery_shards > 0 => Err(
            "--io-threads 0 (single-owner, experimental) requires --delivery-shards 0".to_owned(),
        ),
        Some(0) => Ok((IoMode::SingleOwner, "set")),
        Some(threads) => Ok((IoMode::Threads(Some(threads)), "set")),
        None if tls => Ok((IoMode::Threads(None), "default with TLS")),
        None if delivery_shards > 0 => Ok((IoMode::Threads(None), "default with delivery shards")),
        None => Ok((IoMode::SingleOwner, "default for plain TCP")),
    }
}

/// The listeners of a launch. Without a configuration file: one, on
/// `--listen` (127.0.0.1:1883 by default), anonymous plain TCP or the
/// pinned-certificate TLS of the command line. With a file: its listeners;
/// `--listen` and the TLS options then apply only to a file with one
/// listener, which they readdress or secure. A listener they secure becomes
/// the pinned-certificate listener, which offers no credentials (`auth`):
/// one that allows anonymous access, reads a password file or an access
/// file is refused, naming the directive, as the file itself would be.
fn command_line_listeners(
    file: Option<Vec<config::ParsedListener>>,
    listen: Option<std::net::SocketAddr>,
    pinned: Option<TlsFiles>,
    auth: &mut [mqttiumd::auth::gate::ListenerAuth],
) -> Result<Vec<config::ParsedListener>, String> {
    let Some(mut listeners) = file else {
        let listen = listen
            .unwrap_or_else(|| std::net::SocketAddr::from((std::net::Ipv4Addr::LOCALHOST, 1883)));
        return Ok(vec![config::ParsedListener {
            port: listen.port(),
            bind: config::BindTo::Address(listen.ip()),
            security: config::SecurityScope {
                allow_anonymous: Some(pinned.is_none()),
                // The native profile refuses an empty ClientID; a
                // configuration file follows Mosquitto's default (true).
                allow_zero_length_clientid: Some(false),
                auto_id_prefix: Some(config::DEFAULT_AUTO_ID_PREFIX.to_owned()),
                ..config::SecurityScope::default()
            },
            transport: pinned.map_or(
                config::ListenerTransport::Plain,
                config::ListenerTransport::Pinned,
            ),
            versions: mqttiumd::codec::Versions::default(),
            max_connections: None,
            websocket: None,
        }]);
    };
    if listen.is_none() && pinned.is_none() {
        return Ok(listeners);
    }
    let [single] = listeners.as_mut_slice() else {
        return Err(
            "--listen and the TLS options need a configuration file with exactly one listener"
                .to_owned(),
        );
    };
    if let Some(listen) = listen {
        single.port = listen.port();
        single.bind = config::BindTo::Address(listen.ip());
    }
    if let Some(files) = pinned {
        let mut conflicts = Vec::new();
        if single.security.allow_anonymous == Some(true) {
            conflicts.push("`allow_anonymous true`");
        }
        if single.security.password_file.is_some() {
            conflicts.push("`password_file`");
        }
        if single.security.acl_file.is_some() {
            conflicts.push("`acl_file`");
        }
        if !conflicts.is_empty() {
            return Err(format!(
                "the TLS options make the file's listener the pinned-certificate listener, which offers no other way in; the file gives it {}",
                conflicts.join(" and ")
            ));
        }
        single.transport = config::ListenerTransport::Pinned(files);
        for scope in auth.iter_mut() {
            scope.offered = false;
        }
    }
    Ok(listeners)
}

/// The exit status of a command line or a configuration file that starts no
/// broker (`EX_CONFIG` of `sysexits.h`): the same start would be refused
/// again, so whoever supervises the broker has nothing to try. Every other
/// refusal, and a run that fails, exits with 2.
const WRONG_CONFIGURATION: i32 = 78;

/// `-p PORT`, as Mosquitto reads it: the ports of a broker whose file names
/// no listener, on the loopback addresses, instead of 1883.
fn on_ports(
    listeners: &mut Vec<config::ParsedListener>,
    auth: &mut Vec<mqttiumd::auth::gate::ListenerAuth>,
    ports: &[u16],
) {
    listeners.truncate(1);
    let Some(one) = listeners.pop() else { return };
    listeners.extend(ports.iter().map(|&port| config::ParsedListener {
        port,
        bind: config::BindTo::Loopback,
        ..one.clone()
    }));
    if let Some(scope) = auth.first().cloned() {
        auth.resize(ports.len(), scope);
    }
}

/// The command line, as `-h` and a refusal of it print it.
const USAGE: &str = "\
usage: mqttiumd [-c CONFIG_PATH] [-d] [-p PORT] [-q] [-v] [OPTIONS]
       mqttiumd -c CONFIG_PATH --test-config
       mqttiumd check-config CONFIG_PATH
       mqttiumd -h | --version

As Mosquitto's:
  -c, --config-file PATH  the configuration file, that of a Mosquitto broker
  -d, --daemon            in the background; the start does not wait for it
  -h, --help              this text
  -p, --port PORT         instead of 1883 where the file names no listener,
                          on this machine alone; may be repeated
  -q, --quiet             no journal, whatever the file says
  -v, --verbose           every record in the journal, whatever the file says
      --test-config       read and check the file, start nothing
      --version           the version

Without a file and without one of the options below, the broker serves this
machine alone, on port 1883, and keeps nothing: its store is in memory.

This broker's own, before the file's lines:
  --db PATH | --existing-db PATH     the store, durable by default
  --storage-mode durable|log|volatile
  --snapshot-interval SECS           with a volatile store
  --listen ADDRESS                   default 127.0.0.1:1883
  --events PATH                      the journal; default: beside the store,
                                     or standard error
  --event-level audit|ops
  --max-connections N
  --max-queued-messages N            default 1000, as Mosquitto; 0: no bound
  --stored-messages-limit PERCENT%|SIZE
                                     default 25% of the memory, or of the file
                                     system of a durable store
  --io-threads N                     0: one thread for the network and the
                                     broker, plain TCP without delivery shards,
                                     where it is the default; otherwise 2 to 4
  --delivery-shards N                experimental when N >= 1
  --tls-cert PATH --tls-key PATH --client-ca PATH --identities PATH";

/// Why the command line starts no broker.
#[derive(Debug, PartialEq, Eq)]
enum Refusal {
    /// An error of the command line itself: its message is followed by
    /// the usage text.
    Usage(String),
    /// A refusal of the configuration file the command line names (its
    /// directives, the files it names): its message alone.
    Configuration(String),
}

#[cfg(test)]
impl Refusal {
    fn message(&self) -> &str {
        match self {
            Self::Usage(message) | Self::Configuration(message) => message,
        }
    }
}

/// Mosquitto's options that take no value.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Flags {
    /// `-d`: in the background.
    daemon: bool,
    /// `-h`: the options, and nothing else.
    help: bool,
    /// `-q`: no journal, whatever the file says, and before `-v`.
    quiet: bool,
    /// `--test-config`: the file is read and checked, and nothing starts.
    test_config: bool,
    /// `-v`: every record, whatever the file says.
    verbose: bool,
    /// `--version`: the version, and nothing else.
    version: bool,
}

/// Takes the options without a value out of the command line; the others
/// are left with theirs.
fn take_flags(mut args: impl Iterator<Item = String>) -> (Vec<String>, Flags) {
    let (mut options, mut flags) = (Vec::new(), Flags::default());
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-d" | "--daemon" => flags.daemon = true,
            "-h" | "--help" => flags.help = true,
            "-q" | "--quiet" => flags.quiet = true,
            "--test-config" => flags.test_config = true,
            "-v" | "--verbose" => flags.verbose = true,
            "--version" => flags.version = true,
            _ => {
                options.push(arg);
                options.extend(args.next());
            }
        }
    }
    (options, flags)
}

/// The broker's configuration from its command line and the file it
/// names, if any. A command line with none of this broker's own options and
/// no file is one of Mosquitto's, which then starts as with an empty file.
fn configuration(options: Vec<String>, flags: Flags) -> Result<Config, Refusal> {
    let config_path = config_path(&options).map_err(Refusal::Usage)?;
    if flags.test_config && config_path.is_none() {
        return Err(Refusal::Usage(
            "--test-config needs the file to test: -c CONFIG_PATH".to_owned(),
        ));
    }
    let mosquittos = |option: &String| option == "-p" || option == "--port";
    let bare = config_path.is_none() && options.iter().step_by(2).all(mosquittos);
    let loaded = match config_path.as_deref() {
        Some(path) => Some(load_configuration(path).map_err(Refusal::Configuration)?),
        None if bare => config::without_a_file().map(|parsed| (parsed, None)),
        None => None,
    };
    let mut config = from_arguments(options, config_path, loaded).map_err(Refusal::Usage)?;
    if bare {
        mqttiumd::console::err(format_args!(
            "mqttiumd: no configuration file: only this machine is served (127.0.0.1 and ::1), without a password, and nothing is kept"
        ));
    }
    if flags.verbose {
        // As `log_type all`: the detail alone, not the promise of `audit`.
        if config.event_level != mqttiumd::events::Level::Audit {
            config.event_level = mqttiumd::events::Level::Detail;
        }
        config.settings.log_type_none = false;
    }
    config.settings.log_type_none |= flags.quiet;
    Ok(config)
}

/// Goes to the background, as `-d` asks: the process that was started ends
/// at once, and the broker goes on without its terminal, its standard
/// streams on `/dev/null`. No other thread may exist yet.
#[cfg(target_os = "linux")]
fn to_the_background(config: &Config) -> Result<(), String> {
    use mqttiumd::events::sink::Target;
    let streams = |target: &Target| matches!(target, Target::Stdout | Target::Stderr);
    let quiet = config.settings.log_type_none || config.settings.log_dest_none;
    if config.events.is_none() && config.sinks.iter().all(streams) && !quiet {
        mqttiumd::console::err(format_args!(
            "mqttiumd: warning: -d closes standard output and standard error, where the journal goes: name a `log_dest file PATH` or `log_dest syslog` to keep it"
        ));
    }
    nix::unistd::daemon(true, false).map_err(|error| format!("-d: {error}"))
}

#[cfg(not(target_os = "linux"))]
fn to_the_background(_: &Config) -> Result<(), String> {
    Err("-d is not available on this system".to_owned())
}

/// The `-c` / `--config PATH` of the command line, read first so explicit
/// options can override or complete the file configuration cleanly.
fn config_path(raw: &[String]) -> Result<Option<PathBuf>, String> {
    let mut config_path: Option<PathBuf> = None;
    let mut i = 0;
    while i < raw.len() {
        let arg = &raw[i];
        if arg == "-c" || arg == "--config" || arg == "--config-file" {
            let value = raw
                .get(i + 1)
                .ok_or_else(|| "missing argument value for --config".to_owned())?;
            if config_path.is_some() {
                return Err("duplicate --config option".to_owned());
            }
            config_path = Some(PathBuf::from(value));
            i += 2;
        } else {
            i += 2;
        }
    }
    Ok(config_path)
}

/// A configuration file read and checked, and the access policy of its
/// `acl_file`.
type Loaded = (
    config::ParsedConfig,
    Option<mqttiumd_contract::access::SharedAccess>,
);

/// The configuration file at `path`, read and checked, and the access
/// policy of its `acl_file` (record 0081); the start-up report's warnings
/// are printed.
fn load_configuration(path: &Path) -> Result<Loaded, String> {
    let (report, parsed) = config::check_file(path)?;
    // The start-up report: what starts without being read or honoured.
    for warning in &report.warnings {
        mqttiumd::console::err(format_args!("mqttiumd: warning: {warning}"));
    }
    let Some(parsed) = parsed else {
        let mut details = Vec::new();
        for r in report
            .reports
            .iter()
            .filter(|r| r.status == config::DirectiveStatus::Blocking)
        {
            details.push(format!(
                "{}:{}: `{}`: {}",
                r.file.display(),
                r.line,
                r.directive,
                r.reason
            ));
        }
        details.extend(report.errors);
        return Err(format!("configuration refused: {}", details.join("; ")));
    };
    let access = mqttiumd::auth::acl::policy_of(&parsed)?;
    Ok((parsed, access))
}

/// The configuration from the command line `raw` over the file's
/// (`loaded`); every error is one of the command line.
fn from_arguments(
    raw: Vec<String>,
    config_path: Option<PathBuf>,
    loaded: Option<Loaded>,
) -> Result<Config, String> {
    let (loaded, access) = match loaded {
        Some((parsed, access)) => (Some(parsed), access),
        None => (None, None),
    };
    // What SIGHUP reads again: the file, as read now.
    let reload = config_path
        .clone()
        .zip(loaded.clone())
        .map(|(path, loaded)| mqttiumd::runtime::reload::Source { path, loaded });
    let mut db = loaded.as_ref().and_then(|c| c.db.clone());
    let mut require_existing_db = loaded.as_ref().is_some_and(|c| c.require_existing_db);
    let mut storage_mode_from_file = loaded.as_ref().map(|c| c.storage_mode);
    let mut storage_mode_name: Option<String> = None;
    let mut snapshot_interval_secs: Option<u64> = None;
    let file_listeners = loaded.as_ref().map(|c| c.listeners.clone());
    let user = loaded.as_ref().and_then(|c| c.user.clone());
    let mut listen: Option<std::net::SocketAddr> = None;
    let mut ports: Vec<u16> = Vec::new();
    let mut events = loaded.as_ref().and_then(config::ParsedConfig::journal_file);
    let sinks = loaded.as_ref().map(|c| c.sinks.clone()).unwrap_or_default();
    let mut settings = loaded
        .as_ref()
        .map(|c| c.settings.clone())
        .unwrap_or_default();
    let mut event_level = loaded.as_ref().map(|c| c.event_level).unwrap_or_else(|| {
        // The instrumented build serves receptions that read every record.
        if cfg!(feature = "test-hooks") {
            mqttiumd::events::Level::Audit
        } else {
            mqttiumd::events::Level::Ops
        }
    });
    let mut limits = loaded
        .as_ref()
        .map_or_else(|| Limits::unset(&Capacities::DEFAULT), |c| c.limits);
    let mut io_threads = loaded.as_ref().and_then(|c| c.io_threads);
    let mut delivery_shards = loaded.as_ref().and_then(|c| c.delivery_shards).unwrap_or(0);
    // A configuration file's listener offers credentials; the command
    // line's does not (`auth::gate::ListenerAuth`).
    let mut auth = loaded
        .as_ref()
        .map(|parsed| parsed.auth.clone())
        .unwrap_or_default();
    let mut hooks = Hooks::default();
    let (mut cert, mut key, mut client_ca, mut identities) = (None, None, None, None);
    let mut db_cli_set = false;
    let mut existing_db_cli_set = false;

    let mut args = raw.into_iter();
    while let Some(arg) = args.next() {
        let value = args
            .next()
            .ok_or_else(|| "missing argument value".to_owned())?;
        match arg.as_str() {
            "-c" | "--config" | "--config-file" => {}
            "-p" | "--port" => {
                let port = value.parse().ok().filter(|&port| port != 0);
                ports.push(port.ok_or_else(|| "-p expects a port, 1 to 65535".to_owned())?);
            }
            "--db" if !existing_db_cli_set => {
                db = Some(PathBuf::from(value));
                require_existing_db = false;
                db_cli_set = true;
            }
            "--existing-db" if !db_cli_set => {
                db = Some(PathBuf::from(value));
                require_existing_db = true;
                existing_db_cli_set = true;
            }
            "--storage-mode" if storage_mode_name.is_none() => {
                storage_mode_name = Some(value);
                storage_mode_from_file = None;
            }
            "--snapshot-interval" if snapshot_interval_secs.is_none() => {
                let secs: u64 = value
                    .parse()
                    .ok()
                    .filter(|&secs| secs <= 86_400)
                    .ok_or_else(|| "invalid snapshot interval".to_owned())?;
                snapshot_interval_secs = Some(secs);
            }
            "--listen" => {
                listen = Some(
                    value
                        .parse()
                        .map_err(|_| "invalid listen address".to_owned())?,
                );
            }
            "--events" => events = Some(PathBuf::from(value)),
            "--event-level" => {
                event_level = value
                    .parse()
                    .map_err(|()| "invalid event level".to_owned())?;
            }
            "--max-queued-messages" => {
                // `max_queued_messages` of a launch without a file (0: no bound).
                settings.max_queued_messages = value
                    .parse()
                    .map_err(|_| "invalid queued message limit".to_owned())?;
            }
            "--stored-messages-limit" => {
                let limit = SizeSetting::parse(&value).ok_or_else(|| {
                    format!("--stored-messages-limit expects {}", SizeSetting::EXPECTED)
                })?;
                settings.stored_messages_limit = Some(limit);
            }
            "--max-connections" => {
                limits = value
                    .parse()
                    .ok()
                    .filter(|count| (1..=Limits::MAX_CONNECTIONS).contains(count))
                    .map(Limits::new)
                    .ok_or_else(|| "invalid connection limit".to_owned())?;
            }
            "--io-threads" => {
                let threads: usize = value
                    .parse()
                    .ok()
                    .filter(|count| (0..=32).contains(count))
                    .ok_or_else(|| "invalid io thread count".to_owned())?;
                io_threads = Some(threads);
            }
            "--delivery-shards" => {
                delivery_shards = value
                    .parse()
                    .ok()
                    .filter(|count| *count <= mqttiumd::delivery_shard::MAX_DELIVERY_SHARDS)
                    .ok_or_else(|| "invalid delivery shard count".to_owned())?;
            }
            "--tls-cert" if cert.is_none() => cert = Some(PathBuf::from(value)),
            "--tls-key" if key.is_none() => key = Some(PathBuf::from(value)),
            "--client-ca" if client_ca.is_none() => client_ca = Some(PathBuf::from(value)),
            "--identities" if identities.is_none() => identities = Some(PathBuf::from(value)),
            "--test-control" if cfg!(feature = "test-hooks") => {
                hooks.directory = Some(PathBuf::from(value))
            }
            "--test-pause" if cfg!(feature = "test-hooks") => {
                for point in value.split(',') {
                    if ![
                        "admission.prepared",
                        "retained.prepared",
                        "retained.committed",
                        "subscription.committed",
                        "release.prepared",
                        "admission.committed",
                        "ack.receipt",
                        "subscription.prepared",
                        "claim.prepared",
                        "finish.prepared",
                        "claim.committed",
                        "finish.committed",
                        "consume.prepared",
                        "consume.committed",
                        "consume.emission",
                        "publish.emission",
                        "message.delivery.expire.prepared",
                        "message.delivery.expire.committed",
                        "message.expire.prepared",
                        "message.expire.committed",
                        "receipt.close.prepared",
                        "receipt.close.committed",
                        "work.read.before",
                        "tls.frame.sealed",
                        "tls.frame.first_bytes",
                        "will.admission.prepared",
                        "will.admission.committed",
                        "will.end.prepared",
                        "will.end.logged",
                        "log.will.end.before_append",
                        "log.will.end.before_sync",
                        "log.will.end.after_sync",
                        "volatile.will.end.before_apply",
                        "will.end.committed",
                        "session.open.prepared",
                        "session.open.committed",
                        "session.close.prepared",
                        "session.close.committed",
                        "session.detach.prepared",
                        "session.detach.committed",
                        "session.expire.prepared",
                        "session.expire.committed",
                    ]
                    .contains(&point)
                    {
                        return Err("unknown test point".to_owned());
                    }
                    // Only declared unique points enter the bounded control set.
                    if !hooks.pause.iter().any(|known| known == point) {
                        hooks.pause.push(point.to_owned());
                    }
                }
            }
            // Reached only when the guard of the option's own arm refused it.
            "--db" | "--existing-db" => {
                return Err("--db and --existing-db exclude each other".to_owned());
            }
            "--storage-mode"
            | "--snapshot-interval"
            | "--tls-cert"
            | "--tls-key"
            | "--client-ca"
            | "--identities" => {
                return Err(format!("{arg} is given more than once"));
            }
            _ => return Err("unknown or unavailable option".to_owned()),
        }
    }

    let pinned = match (cert, key, client_ca, identities) {
        (None, None, None, None) => None,
        (Some(cert), Some(key), Some(client_ca), Some(identities)) => Some(TlsFiles {
            cert,
            key,
            client_ca,
            identities,
        }),
        _ => {
            return Err(
                "TLS requires --tls-cert, --tls-key, --client-ca and --identities".to_owned(),
            );
        }
    };
    let mut listeners = command_line_listeners(file_listeners, listen, pinned, &mut auth)?;
    if !ports.is_empty() {
        if listen.is_some() {
            return Err("--listen and -p exclude each other".to_owned());
        }
        if config_path.is_some() && listeners.iter().any(|l| l.bind != config::BindTo::Loopback) {
            mqttiumd::console::err(format_args!(
                "mqttiumd: warning: -p has no effect: the configuration file has its own listener"
            ));
        } else {
            on_ports(&mut listeners, &mut auth, &ports);
        }
    }
    let tls = listeners
        .iter()
        .any(|listener| !matches!(listener.transport, config::ListenerTransport::Plain));
    // The file's check saw only its own listeners: the command line's TLS
    // options may make one a TLS listener.
    if let Some(refusal) = settings.bounds.tls_handshake_refusal(tls) {
        return Err(refusal);
    }
    let (mode, reason) = serving_mode(io_threads, tls, delivery_shards)?;
    match mode {
        IoMode::SingleOwner => mqttiumd::net::configure_single_owner(),
        IoMode::Threads(Some(threads)) => mqttiumd::net::configure_io_threads(threads),
        IoMode::Threads(None) => {}
    }
    mqttiumd::net::configure_io_mode_reason(reason);

    // A file that chose no store keeps the volatile one, as Mosquitto; a
    // store the command line names is the durable one and takes precedence
    // over the file's `persistence`, as without a file.
    if (db_cli_set || existing_db_cli_set)
        && storage_mode_from_file.is_some()
        && loaded.as_ref().is_some_and(|c| c.storage_by_persistence)
    {
        storage_mode_from_file = Some(StorageMode::Durable);
    }
    let storage_mode = if let Some(mode) = storage_mode_from_file {
        match (mode, snapshot_interval_secs) {
            (StorageMode::Durable | StorageMode::Log, Some(_)) => {
                return Err("--snapshot-interval requires --storage-mode volatile".to_owned());
            }
            (StorageMode::Volatile { .. }, Some(0)) => StorageMode::Volatile {
                snapshot_interval: None,
            },
            (StorageMode::Volatile { .. }, Some(secs)) => StorageMode::Volatile {
                snapshot_interval: Some(Duration::from_secs(secs)),
            },
            (other, None) => other,
        }
    } else {
        match storage_mode_name.as_deref() {
            None | Some("durable") => {
                if snapshot_interval_secs.is_some() {
                    return Err("--snapshot-interval requires --storage-mode volatile".to_owned());
                }
                StorageMode::Durable
            }
            Some("log") => {
                if snapshot_interval_secs.is_some() {
                    return Err("--snapshot-interval requires --storage-mode volatile".to_owned());
                }
                StorageMode::Log
            }
            Some("volatile") => {
                let snapshot_interval = match snapshot_interval_secs {
                    None | Some(0) => None,
                    Some(secs) => Some(Duration::from_secs(secs)),
                };
                StorageMode::Volatile { snapshot_interval }
            }
            Some(_) => {
                return Err("invalid storage mode (expected durable, log, or volatile)".to_owned());
            }
        }
    };
    // An existing store is opened only to be kept: the volatile store
    // without snapshots would read it and never save a change.
    if require_existing_db
        && storage_mode
            == (StorageMode::Volatile {
                snapshot_interval: None,
            })
    {
        return Err(
            "an existing store (--existing-db, mqttiumd_existing_db) needs a store that saves it: the durable or log store, or the volatile store with snapshots (--snapshot-interval)"
                .to_owned(),
        );
    }
    if !hooks.pause.is_empty() && hooks.directory.is_none() {
        return Err("test pause requires --test-control".to_owned());
    }
    if let Some(dir) = &hooks.directory
        && !dir.is_dir()
    {
        return Err("test control must be an existing directory".to_owned());
    }
    let needs_db = matches!(
        storage_mode,
        StorageMode::Durable
            | StorageMode::Log
            | StorageMode::Volatile {
                snapshot_interval: Some(_),
            }
    ) || require_existing_db;
    let db = if needs_db {
        db.ok_or_else(|| "--db or --existing-db is required".to_owned())?
    } else {
        db.unwrap_or_default()
    };
    // The journal goes beside the store unless a file is named, or
    // `log_dest none` leaves it nowhere.
    let events = events.or_else(|| {
        (needs_db && !settings.log_dest_none).then(|| db.with_extension("events.jsonl"))
    });
    // The start-up report: which store, and where (its files' modes are
    // settled by the run, as the user it runs as).
    if needs_db {
        mqttiumd::console::err(format_args!(
            "mqttiumd: store: {} at {}",
            storage_mode.mode_name(),
            db.display()
        ));
    } else {
        mqttiumd::console::err(format_args!(
            "mqttiumd: store: volatile, in memory: nothing is kept across a restart"
        ));
    }
    Ok(Config {
        db,
        require_existing_db,
        storage_mode,
        listeners,
        user,
        events,
        sinks,
        event_level,
        limits,
        hooks,
        delivery_shards,
        settings,
        auth,
        access,
        reload,
        service_manager: mqttiumd::service_manager::ServiceManager::of_this_process(),
    })
}

fn main() {
    // A conformance mutant is read once, before anything runs: an unknown
    // name stops the executable here (src/mutant.rs).
    #[cfg(feature = "mutants")]
    if let Some(mutant) = mqttiumd::mutant::selected() {
        eprintln!("mqttiumd mutant selected: {}", mutant.name());
    }
    let mut args = std::env::args().skip(1).peekable();
    if args.peek().is_some_and(|arg| arg == "check-config") {
        let paths: Vec<String> = args.skip(1).collect();
        let [path] = paths.as_slice() else {
            mqttiumd::console::err(format_args!("usage: mqttiumd check-config CONFIG_PATH"));
            std::process::exit(2);
        };
        match config::check_file(Path::new(path)) {
            Ok((mut report, parsed)) => {
                if let Some(parsed) = &parsed {
                    report.try_certificates(parsed);
                }
                mqttiumd::console::out(format_args!(
                    "{}",
                    serde_json::to_string_pretty(&report.to_json())
                        .unwrap_or_else(|_| "{\"ok\":false}".to_owned())
                ));
                if !report.ok {
                    std::process::exit(2);
                }
            }
            Err(error) => {
                mqttiumd::console::err(format_args!("mqttiumd check-config refused: {error}"));
                std::process::exit(2);
            }
        }
        return;
    }
    if args.peek().is_some_and(|arg| arg == "initialize-secure-db") {
        let paths = args.skip(1).map(PathBuf::from).collect::<Vec<_>>();
        let [db, cert, key, client_ca, identities] = paths.as_slice() else {
            mqttiumd::console::err(format_args!(
                "usage: mqttiumd initialize-secure-db DB CERT KEY CLIENT_CA IDENTITIES"
            ));
            std::process::exit(2);
        };
        let files = TlsFiles {
            cert: cert.clone(),
            key: key.clone(),
            client_ca: client_ca.clone(),
            identities: identities.clone(),
        };
        let result = Security::load(&files)
            .map_err(writer::Failure::plain)
            .and_then(|security| writer::initialize_secured(db, security.policy.storage()));
        if let Err(error) = result {
            mqttiumd::console::err(format_args!("{}", error.fields()));
            std::process::exit(2);
        }
        return;
    }
    if args.peek().is_some_and(|arg| arg == "check-security") {
        let paths = args.skip(1).map(PathBuf::from).collect::<Vec<_>>();
        let [cert, key, client_ca, identities] = paths.as_slice() else {
            mqttiumd::console::err(format_args!(
                "usage: mqttiumd check-security CERT KEY CLIENT_CA IDENTITIES"
            ));
            std::process::exit(2);
        };
        let files = TlsFiles {
            cert: cert.clone(),
            key: key.clone(),
            client_ca: client_ca.clone(),
            identities: identities.clone(),
        };
        if let Err(reason) = Security::load(&files) {
            mqttiumd::console::err(format_args!("mqttiumd refused: {reason}"));
            std::process::exit(2);
        }
        return;
    }
    if args.peek().is_some_and(|arg| arg == "policy") {
        std::process::exit(mqttiumd::policy_transition::run(args.skip(1)));
    }
    let (options, flags) = take_flags(args);
    if flags.help {
        mqttiumd::console::out(format_args!("{USAGE}"));
        return;
    }
    if flags.version {
        mqttiumd::console::out(format_args!(
            "mqttiumd version {}",
            env!("CARGO_PKG_VERSION")
        ));
        return;
    }
    let mut config = match configuration(options, flags) {
        Ok(c) => c,
        Err(Refusal::Configuration(e)) => {
            mqttiumd::console::err(format_args!("mqttiumd: {e}"));
            std::process::exit(WRONG_CONFIGURATION);
        }
        Err(Refusal::Usage(e)) => {
            mqttiumd::console::err(format_args!("mqttiumd: {e}\n{USAGE}"));
            std::process::exit(WRONG_CONFIGURATION);
        }
    };
    if flags.test_config {
        let (refusals, warnings) =
            mqttiumd::security::try_listeners(&config.listeners, &config.settings);
        for warning in warnings {
            mqttiumd::console::err(format_args!("mqttiumd: warning: {warning}"));
        }
        for refusal in &refusals {
            mqttiumd::console::err(format_args!("mqttiumd: {refusal}"));
        }
        if !refusals.is_empty() {
            std::process::exit(2);
        }
        mqttiumd::console::err(format_args!("Configuration file is OK."));
        return;
    }
    if flags.daemon
        && let Err(reason) = to_the_background(&config)
    {
        mqttiumd::console::err(format_args!("mqttiumd refused: {reason}"));
        std::process::exit(2);
    }
    // This process is the broker's: the signals it answers go to its
    // waiting thread (SIGHUP reloads), blocked here before any other
    // thread exists.
    if let Err(reason) = mqttiumd::signals::block() {
        mqttiumd::console::err(format_args!("mqttiumd refused: {reason}"));
        std::process::exit(2);
    }
    // SQLite has one directory for the temporary files of the whole process,
    // which no open store may find changed: a broker names it here only.
    if config.stores_on_disk()
        && let Err(error) = mqttiumd_store_sqlite::keep_temporary_files_beside(&config.db)
    {
        let warning =
            format!("the temporary files of the store go to a directory of the system: {error}");
        mqttiumd::console::err(format_args!("mqttiumd: warning: {warning}"));
        config.settings.startup_warnings.0.push(warning);
    }
    let (db, mode) = (config.db.clone(), config.storage_mode);
    // `run` writes `pid_file` after the privilege drop, as the user the
    // broker runs as, and removes it when it returns.
    let result = run(config);
    if let Err(failure) = result {
        mqttiumd::console::err(format_args!("mqttiumd refused: {}", failure.fields()));
        if let Some(what_to_do) = failure.what_to_do(&db, mode) {
            mqttiumd::console::err(format_args!("{what_to_do}"));
        }
        std::process::exit(2);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_arguments(args: impl Iterator<Item = String>) -> Result<Config, Refusal> {
        let (options, flags) = take_flags(args);
        configuration(options, flags)
    }

    #[test]
    fn lifecycle_points_are_bounded_and_instrumented_only() {
        let points = [
            "session.open.prepared",
            "session.open.committed",
            "session.close.prepared",
            "session.close.committed",
            "session.detach.prepared",
            "session.detach.committed",
            "session.expire.prepared",
            "session.expire.committed",
            "work.read.before",
        ];
        let arguments = |value: String| {
            [
                "--db".to_owned(),
                "unused.sqlite".to_owned(),
                "--events".to_owned(),
                "unused.jsonl".to_owned(),
                "--test-control".to_owned(),
                std::env::temp_dir().to_string_lossy().into_owned(),
                "--test-pause".to_owned(),
                value,
            ]
        };
        let repeated = (0..128).flat_map(|_| points).collect::<Vec<_>>().join(",");
        let result = parse_arguments(arguments(repeated).into_iter());
        if cfg!(feature = "test-hooks") {
            assert_eq!(result.unwrap().hooks.pause, points);
            assert_eq!(
                parse_arguments(arguments("session.open.unknown".to_owned()).into_iter())
                    .err()
                    .as_ref()
                    .map(Refusal::message),
                Some("unknown test point")
            );
        } else {
            assert_eq!(
                result.err().as_ref().map(Refusal::message),
                Some("unknown or unavailable option")
            );
        }
    }

    #[test]
    fn receipt_closure_points_are_available_only_in_the_instrumented_cli() {
        let args = [
            "--db".to_owned(),
            "unused.sqlite".to_owned(),
            "--events".to_owned(),
            "unused.jsonl".to_owned(),
            "--test-control".to_owned(),
            std::env::temp_dir().to_string_lossy().into_owned(),
            "--test-pause".to_owned(),
            "receipt.close.prepared,receipt.close.committed".to_owned(),
        ];
        let result = parse_arguments(args.into_iter());
        if cfg!(feature = "test-hooks") {
            let config = result.unwrap_or_else(|error| panic!("receipt point refused: {error:?}"));
            assert_eq!(
                config.hooks.pause,
                ["receipt.close.prepared", "receipt.close.committed"]
            );
        } else {
            assert_eq!(
                result.err().as_ref().map(Refusal::message),
                Some("unknown or unavailable option")
            );
        }
    }

    /// A command line written for Mosquitto starts as there: without a file,
    /// this machine alone is served, and nothing is kept.
    #[test]
    fn a_command_line_of_mosquitto_is_read_as_there() {
        let read = |args: &[&str]| parse_arguments(args.iter().map(|arg| (*arg).to_owned()));
        let served = |config: &Config| -> Vec<(u16, config::BindTo)> {
            let of = |l: &config::ParsedListener| (l.port, l.bind.clone());
            config.listeners.iter().map(of).collect()
        };
        let here = |port| (port, config::BindTo::Loopback);
        let volatile = StorageMode::Volatile {
            snapshot_interval: None,
        };

        let bare = read(&[]).unwrap();
        assert_eq!(served(&bare), [here(1883)]);
        assert_eq!(bare.storage_mode, volatile);
        assert_eq!(bare.listeners[0].security.allow_anonymous, Some(true));
        assert!(bare.events.is_none() && !bare.settings.log_type_none);

        let two = read(&["-v", "-p", "1884", "-d", "--port", "1885"]).unwrap();
        assert_eq!(served(&two), [here(1884), here(1885)]);
        assert_eq!(two.auth.len(), 2);
        let audit = cfg!(feature = "test-hooks");
        assert_eq!(two.event_level == mqttiumd::events::Level::Audit, audit);
        assert_ne!(two.event_level, mqttiumd::events::Level::Ops);
        assert!(read(&["-q", "-v"]).unwrap().settings.log_type_none);

        // A store that the command line names stays the durable one.
        let own = read(&["--db", "unused.sqlite", "-p", "1884"]).unwrap();
        assert_eq!(served(&own), [here(1884)]);
        assert_eq!(own.storage_mode, StorageMode::Durable);
        assert!(
            read(&["--listen", "127.0.0.1:0"]).is_err(),
            "no store named"
        );

        for (args, why) in [
            (&["-p", "0"][..], "-p expects a port"),
            (&["-p", "65536"], "-p expects a port"),
            (
                &["--db", "a.sqlite", "--listen", "127.0.0.1:1", "-p", "1884"],
                "exclude each other",
            ),
            (&["--test-config"], "needs the file to test"),
        ] {
            let refusal = read(args).err();
            assert!(
                refusal.as_ref().is_some_and(|r| r.message().contains(why)),
                "{args:?}: {refusal:?}"
            );
        }
    }

    /// An option the parser knows but refuses here is named in the refusal,
    /// not reported as unknown.
    #[test]
    fn a_known_option_refused_here_is_named() {
        let refusal = |args: &[&str]| {
            parse_arguments(args.iter().map(|arg| (*arg).to_owned()))
                .err()
                .map(|refusal| refusal.message().to_owned())
                .unwrap_or_default()
        };
        assert_eq!(
            refusal(&["--db", "a.sqlite", "--existing-db", "b.sqlite"]),
            "--db and --existing-db exclude each other"
        );
        assert_eq!(
            refusal(&["--existing-db", "a.sqlite", "--db", "b.sqlite"]),
            "--db and --existing-db exclude each other"
        );
        for option in [
            "--storage-mode",
            "--snapshot-interval",
            "--tls-cert",
            "--tls-key",
            "--client-ca",
            "--identities",
        ] {
            let value = if option == "--snapshot-interval" {
                "5"
            } else {
                "durable"
            };
            assert_eq!(
                refusal(&["--db", "a.sqlite", option, value, option, value]),
                format!("{option} is given more than once")
            );
        }
        assert_eq!(
            refusal(&["--db", "a.sqlite", "--no-such-option", "x"]),
            "unknown or unavailable option"
        );
    }

    #[test]
    fn storage_mode_cli_is_explicit_and_never_degrades_silently() {
        let base = [
            "--db".to_owned(),
            "unused.sqlite".to_owned(),
            "--events".to_owned(),
            "unused.jsonl".to_owned(),
        ];
        // Default is always Durable (DUR-002).
        let default_cfg = parse_arguments(base.clone().into_iter()).unwrap();
        assert_eq!(default_cfg.storage_mode, StorageMode::Durable);

        // --snapshot-interval without --storage-mode volatile is refused.
        let mut bad_interval = base.to_vec();
        bad_interval.extend(["--snapshot-interval".to_owned(), "10".to_owned()]);
        assert!(parse_arguments(bad_interval.into_iter()).is_err());

        // Volatile pure RAM (no snapshots).
        let mut vol_ram = base.to_vec();
        vol_ram.extend(["--storage-mode".to_owned(), "volatile".to_owned()]);
        assert_eq!(
            parse_arguments(vol_ram.into_iter()).unwrap().storage_mode,
            StorageMode::Volatile {
                snapshot_interval: None
            }
        );

        // Volatile with periodic snapshot interval.
        let mut vol_snap = base.to_vec();
        vol_snap.extend([
            "--storage-mode".to_owned(),
            "volatile".to_owned(),
            "--snapshot-interval".to_owned(),
            "30".to_owned(),
        ]);
        assert_eq!(
            parse_arguments(vol_snap.into_iter()).unwrap().storage_mode,
            StorageMode::Volatile {
                snapshot_interval: Some(Duration::from_secs(30))
            }
        );

        // Log-first durable mode (--storage-mode log).
        let mut log_mode = base.to_vec();
        log_mode.extend(["--storage-mode".to_owned(), "log".to_owned()]);
        assert_eq!(
            parse_arguments(log_mode.into_iter()).unwrap().storage_mode,
            StorageMode::Log
        );
        let mut bad_log_interval = base.to_vec();
        bad_log_interval.extend([
            "--storage-mode".to_owned(),
            "log".to_owned(),
            "--snapshot-interval".to_owned(),
            "10".to_owned(),
        ]);
        assert!(parse_arguments(bad_log_interval.into_iter()).is_err());

        // Unknown mode refused.
        let mut bad_mode = base.to_vec();
        bad_mode.extend(["--storage-mode".to_owned(), "memory".to_owned()]);
        assert!(parse_arguments(bad_mode.into_iter()).is_err());

        // Delivery shards 0..=16 accepted, >16 refused.
        assert_eq!(default_cfg.delivery_shards, 0);
        let mut sharded = base.to_vec();
        sharded.extend(["--delivery-shards".to_owned(), "2".to_owned()]);
        assert_eq!(
            parse_arguments(sharded.into_iter())
                .unwrap()
                .delivery_shards,
            2
        );
        let mut bad_shards = base.to_vec();
        bad_shards.extend(["--delivery-shards".to_owned(), "17".to_owned()]);
        assert!(parse_arguments(bad_shards.into_iter()).is_err());
    }

    /// Without a setting of the I/O threads, a plain TCP listener without
    /// delivery shards is served by the single owner, and TLS or shards by
    /// the reactor threads; a setting wins, and `--io-threads 0` with TLS
    /// or shards is refused.
    #[test]
    fn the_serving_mode_defaults_to_the_single_owner_where_it_serves() {
        let single = Ok((IoMode::SingleOwner, "default for plain TCP"));
        assert_eq!(serving_mode(None, false, 0), single);
        assert_eq!(
            serving_mode(None, true, 0),
            Ok((IoMode::Threads(None), "default with TLS"))
        );
        assert_eq!(
            serving_mode(None, false, 2),
            Ok((IoMode::Threads(None), "default with delivery shards"))
        );
        assert_eq!(
            serving_mode(None, true, 2),
            Ok((IoMode::Threads(None), "default with TLS"))
        );
        assert_eq!(
            serving_mode(Some(0), false, 0),
            Ok((IoMode::SingleOwner, "set"))
        );
        for (tls, shards) in [(false, 0), (true, 0), (false, 3), (true, 3)] {
            assert_eq!(
                serving_mode(Some(2), tls, shards),
                Ok((IoMode::Threads(Some(2)), "set"))
            );
        }
        let refused = serving_mode(Some(0), true, 0).unwrap_err();
        assert_eq!(
            refused,
            "--io-threads 0 (single-owner, experimental) does not support TLS"
        );
        let refused = serving_mode(Some(0), false, 1).unwrap_err();
        assert_eq!(
            refused,
            "--io-threads 0 (single-owner, experimental) requires --delivery-shards 0"
        );
    }

    /// A file that chooses no store runs the volatile one; a store the
    /// command line names is then the durable one, as without a file.
    #[test]
    fn a_file_without_a_store_is_volatile_unless_the_command_line_names_one() {
        let dir = std::env::temp_dir().join(format!("mqttiumd-no-store-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let conf = dir.join("minimal.conf");
        std::fs::write(&conf, "listener 0 127.0.0.1\nallow_anonymous true\n").unwrap();
        let file = ["-c".to_owned(), conf.to_string_lossy().into_owned()];
        let alone = parse_arguments(file.clone().into_iter()).unwrap();
        assert_eq!(
            alone.storage_mode,
            StorageMode::Volatile {
                snapshot_interval: None
            }
        );
        for option in ["--db", "--existing-db"] {
            let mut named = file.to_vec();
            named.extend([
                option.to_owned(),
                dir.join("s.sqlite").to_string_lossy().into_owned(),
            ]);
            let config = parse_arguments(named.into_iter()).unwrap();
            assert_eq!(config.storage_mode, StorageMode::Durable, "{option}");
            assert_eq!(config.db, dir.join("s.sqlite"), "{option}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The TLS options of the command line make the file's listener a TLS
    /// listener: a TLS handshake timeout the file sets not shorter than its
    /// CONNECT timeout is refused then, as in a file with a TLS listener.
    #[test]
    fn a_tls_listener_from_the_command_line_keeps_the_handshake_shorter_than_connect() {
        let dir = std::env::temp_dir().join(format!("mqttiumd-handshake-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let conf = dir.join("plain.conf");
        std::fs::write(
            &conf,
            "mqttiumd_tls_handshake_timeout 5\nmqttiumd_connect_timeout 3\nlistener 0 127.0.0.1\n",
        )
        .unwrap();
        let file = ["-c".to_owned(), conf.to_string_lossy().into_owned()];
        assert!(parse_arguments(file.clone().into_iter()).is_ok());
        let mut tls = file.to_vec();
        for (option, name) in [
            ("--tls-cert", "s.pem"),
            ("--tls-key", "k.pem"),
            ("--client-ca", "ca.pem"),
            ("--identities", "ids.json"),
        ] {
            tls.extend([
                option.to_owned(),
                dir.join(name).to_string_lossy().into_owned(),
            ]);
        }
        assert_eq!(
            parse_arguments(tls.into_iter())
                .err()
                .as_ref()
                .map(Refusal::message),
            Some(
                "mqttiumd_tls_handshake_timeout 5 s must be shorter than mqttiumd_connect_timeout 3 s on a broker with a TLS listener: the CONNECT deadline counts from the start of the TLS handshake"
            )
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
