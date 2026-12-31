//! A run, from its configuration to its end: what is prepared before anything
//! is opened, the store, the coordinator and its listeners, the announcement
//! that it is ready, then the end.

mod acceptor;
mod announce;
#[cfg(test)]
mod census;
mod ending;
mod listeners;
mod recovery;
mod turns;
mod written_files;

use super::connection_limit::ConnectionLimit;
use super::*;
use crate::service_manager::ServiceManager;
#[cfg(test)]
use acceptor::ServeSeam;
#[cfg(test)]
pub(super) use acceptor::{ACCEPTOR_UNWINDS, AcceptLane, Accepted, accept_from};
pub(super) use acceptor::{AcceptHold, Acceptor, accept_some};
#[cfg(target_os = "linux")]
use announce::warn_of_unread_sockets;
use announce::{capabilities, readiness, say_listeners, say_ready};
#[cfg(test)]
pub(super) use census::{CensusWake, WakeCensus, census_shrink};
#[cfg(test)]
use census::{census_bound, census_pass, census_woke};
#[cfg(test)]
pub(super) use ending::{STOP_WAIT, finish_threaded};
#[cfg(test)]
use ending::{WriterDeadlineSeam, stop_bound_for_test};
pub(super) use ending::{finish_direct, finish_threaded_within, release_at_stop, run_outcome};
use ending::{step, stop_acceptors};
pub(super) use listeners::Endpoint;
use listeners::{bind_listeners, listener_mode, prepare_listeners};
use mqttiumd_store_api::progress::Progress;
pub(super) use recovery::opened_store;
#[cfg(test)]
pub(super) use recovery::{
    ClosedCollector, CollectionStep, Recovery, announce_clocks, registration_pass,
};
use recovery::{STORE_GAVE_NO_ANSWER, StartupRecv, bring_back};
#[cfg(test)]
pub(super) use turns::{
    DEFERRED_WAIT_FOR_TEST, OWNER_STEPS_FOR_TEST, OwnerStep, OwnerStepEnd, owner_poll,
    owner_step_end, owner_wait, served_wait,
};
use turns::{install_owner, serve_single_owner, serve_threaded};
use written_files::{check_writable, check_written_paths};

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

impl Config {
    /// Whether this run writes a store on the disk.
    #[must_use]
    pub fn stores_on_disk(&self) -> bool {
        self.storage_mode.on_disk()
    }
}

pub fn run(mut config: Config) -> Result<(), Failure> {
    let descriptors = crate::descriptors::raise();
    let capacities = &mut config.settings.capacities;
    capacities.in_memory = crate::stored_memory::messages_in_memory(config.storage_mode);
    capacities.by_memory = crate::stored_memory::sessions_by_memory();
    let (first, _) = config.limits.within_sessions(&capacities.capacities());
    crate::descriptors::size_table(
        descriptors,
        first.connections,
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
    check_writable(&config, disk_db_active)?;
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
    // As the user the run runs as, since SQLite may make files beside the store.
    // One that cannot be read says why when it is opened.
    if disk_db_active || config.require_existing_db {
        config.settings.capacities.last = mqttiumd_store_sqlite::last_limits(&config.db).ok();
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
        .map_err(|error| Failure {
            names: vec![("error", error.to_string())],
            ..event_failure(error)
        })?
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
    // The single-owner mode (`configure_single_owner`) serves
    // plain TCP: a library caller is refused here,
    // before anything is opened, as the command line refuses it.
    let any_tls = config.listeners.iter().any(|listener| {
        !matches!(
            listener.transport,
            crate::security::ListenerTransport::Plain
        )
    });
    if crate::net::single_owner() && any_tls {
        let failure = Failure::plain("single_owner_unsupported");
        let _ = events.emit("startup_or_runtime_refused", failure.fields());
        return Err(failure);
    }
    let (mut endpoints, security, out_of_date) = match prepare_listeners(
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
    let kept = config.settings.capacities.kept_sessions();
    for warning in kept.into_iter().chain(fewer).chain(out_of_date) {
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
    let maxima = topic_alias_maxima(&config.listeners, &limits, memory)
        .map_err(|failure| refused(&events, failure))?;
    for (endpoint, maximum) in endpoints.iter_mut().zip(&maxima) {
        endpoint.runtime.max_topic_alias = *maximum;
    }
    events
        .emit(
            "starting",
            json!({
                "details": {
                    "version": env!("CARGO_PKG_VERSION"),
                    "test_hooks": cfg!(feature="test-hooks"),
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
    .map_err(|cause| unmeasured(&events, "stored_messages_limit_unmeasured", cause))?;
    events
        .emit(
            "stored_messages_limit",
            json!({"details": stored.details()}),
        )
        .map_err(event_failure)?;
    let fewer_messages = crate::stored_memory::fewer_messages(&config.settings.capacities);
    for warning in stored.warning().into_iter().chain(fewer_messages) {
        crate::console::err(format_args!("mqttiumd: warning: {warning}"));
        events
            .emit("startup_warning", json!({"details": {"warning": warning}}))
            .map_err(event_failure)?;
    }
    let mut store_limits = stored.limits(limits.capacities());
    store_limits.calculated_count = config.settings.capacities.lowered().is_some();
    store_limits.log_checkpoint_bytes =
        Some((config.settings).log_checkpoint_bytes_in(config.storage_mode));
    let clean =
        crate::stored_memory::CleanSessions::at_start(config.settings.clean_session_messages_limit)
            .map_err(|cause| {
                unmeasured(&events, "clean_session_messages_limit_unmeasured", cause)
            })?;
    limits.settings.clean_session_bytes = clean.bytes;
    events
        .emit(
            "clean_session_messages_limit",
            json!({"details": clean.details()}),
        )
        .map_err(event_failure)?;
    let mut line = format!(
        "{}, connections {} ({}), max_topic_alias {}, {}",
        config.settings.capacities.line(),
        served.connections,
        served.bound,
        maxima
            .iter()
            .map(u16::to_string)
            .collect::<Vec<_>>()
            .join(" "),
        clean.line()
    );
    if let Some(short) = stored.short_of(limits.capacities()) {
        line = format!("{line}; {short}");
    }
    crate::console::err(format_args!("mqttiumd: limits: {line}"));
    let transit =
        crate::stored_memory::Transit::at_start(config.settings.transit_messages_limit)
            .map_err(|cause| unmeasured(&events, "transit_messages_limit_unmeasured", cause))?;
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
        crate::stored_memory::StorageMode::Volatile { .. }
    );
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
        store_access,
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

/// `topic_aliases::maxima` for the `listeners` of a run of these `limits`.
fn topic_alias_maxima(
    listeners: &[crate::security::ParsedListener],
    limits: &Limits,
    memory: Option<u64>,
) -> Result<Vec<u16>, Failure> {
    let written: Vec<_> = listeners
        .iter()
        .map(|listener| crate::topic_aliases::Written {
            max_connections: listener.max_connections,
            max_topic_alias: listener.max_topic_alias,
        })
        .collect();
    let longest = limits.settings.max_topic_bytes;
    let maxima = crate::topic_aliases::maxima(&written, limits.connections, longest, memory);
    maxima.map_err(|(held, allowed)| Failure {
        names: vec![
            ("held", held.to_string()),
            ("allowed", allowed.to_string()),
            ("setting", "max_topic_alias".to_owned()),
        ],
        ..Failure::plain("topic_aliases_over_memory")
    })
}

/// A start-up refused before the run: its refusal is journalled.
fn refused(events: &Events, failure: Failure) -> Failure {
    let _ = events.emit("startup_or_runtime_refused", failure.fields());
    failure
}

/// The refusal of a setting that is a percentage of a size the system does not
/// tell.
fn unmeasured(events: &Events, code: &'static str, cause: ReadError) -> Failure {
    let failure = Failure {
        read: Some((cause, ReadPhase::Open)),
        ..Failure::plain(code)
    };
    refused(events, failure)
}

pub(super) fn check_startup_cancel(cancel: &AtomicBool) -> Result<(), Failure> {
    if cancel.load(Ordering::Relaxed) {
        Err(Failure::plain("startup_cancelled"))
    } else {
        Ok(())
    }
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

#[cfg(test)]
thread_local! {
    /// Runs between the computation of the single-owner wait and its poll,
    /// as the descheduling of the owner there would (`owner_poll`).
    pub(super) static BEFORE_OWNER_POLL: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
        const { std::cell::RefCell::new(None) };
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
    stop: &mut StopWait,
    auth: Vec<crate::auth::gate::ListenerAuth>,
    access: Option<mqttiumd_contract::access::SharedAccess>,
    reload: super::reload::Reload,
    pid_file: Option<&mut crate::privileges::PidFile>,
) -> Result<(), Failure> {
    let _ = &hooks;
    stop.follow(&writer);
    // The single-owner prototype serves plain TCP
    // (the command line refuses the rest; a library caller is refused here).
    if crate::net::single_owner()
        && (endpoints
            .iter()
            .any(|endpoint| endpoint.runtime.tls.is_some()))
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
    let storage_mode = boot.storage_mode;
    let limits = limits.holding(boot.stored_messages);
    let mut runtime = runtime_on_boot(writer, boot, wake, hooks, events, security, limits)?;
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
    let manager = stop.manager().clone();
    // Whether clients could be served (`StopWait::given_up`).
    let mut serving = false;
    let result = (|| {
        bring_back(&mut runtime, events, &cancel, &manager, collect_closed)?;
        check_startup_cancel(&cancel)?;
        let sockets = bind_listeners(&binds)?;
        #[cfg(target_os = "linux")]
        warn_of_unread_sockets(&sockets, events)?;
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
        let readiness = readiness(&runtime, address, storage_mode);
        capabilities(&runtime, events)?;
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
        say_ready(&runtime, address, storage_mode);
        say_listeners(&runtime, &bound);
        serving = true;
        let served = if inline {
            serve_single_owner(&mut runtime, &acceptors, &cancel)
        } else {
            serve_threaded(&mut runtime, &acceptors, &cancel)
        };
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
    runtime.local_tallies.add_into_shared();
    let flushed = runtime.events.flush_tallies().map_err(event_failure);
    run_outcome(result, session_result, socket_result, flushed)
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
) -> Result<Runtime<'a>, Failure> {
    let _ = &hooks;
    let epoch = boot.grant.epoch();
    let incarnation = boot.grant.incarnation();
    let mut authority = OwnerAuthority::from_grant(boot.grant, NonZeroU32::MIN)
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
    owner.set_memory_lines(limits.settings.clean_session_bytes);
    owner.set_retained_in_flight(
        super::retained_in_flight(limits.in_flight),
        accepting_retained,
    );
    owner.set_messages_in_flight(super::messages_in_flight(limits.in_flight));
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
    ready_peers.live.count_in(events.live_counts());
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
        message_sweep: super::message_sweep::MessageSweep::new(crate::mono::now()),
        wait_bound: std::cell::Cell::default(),
        session_scan_left: false,
        pass_now: None,
        will_barrier_blocked: false,
        last_refusal: None,
        peer_deadlines: super::peer_deadlines::PeerDeadlines::with_bounds(limits.settings.bounds),
        message_last_time: None,
        last_message_clock_sync: crate::mono::now(),
        message_clock_needed: true,
        clock: boot.clock,
        civil: boot.civil,
        system_clock: boot.system_clock,
        anchor: super::clock_anchor::ClockAnchor::new(boot.clock_anchor, crate::mono::now()),
        session_deadlines: SessionDeadlines::restored(expiry_timers),
        lifecycle: super::lifecycle_queue::waiting::LifecycleQueue::default(),
        last_expiry_inventory: None,
        #[cfg(test)]
        _authority: authority,
        owner,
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
        visits: Default::default(),
        pending_peers: PendingPeers::new(sessions),
        capacity_waiters: 0,
        retiring: Retiring::default(),
        stopping: false,
        sessions: Sessions::new(boot.sessions, sessions),
        session_requests: SessionRequests::new(),
        will_connects: WillConnects::default(),
        closing_generations: BTreeMap::new(),
        incumbents: SegmentedMap::with_limit(sessions),
        will_reads: None,
        // Reserve the full quota before accepting a request.
        writer_pending: page_quota(limits.in_flight),
        last_will_deferred: None,
        next_session_request: 0,
        generation: ConnectionGeneration::new(0),
        scratch_incoming: VecDeque::new(),
        scratch_written: Vec::new(),
        scratch_progress: Vec::new(),
        scratch_responses: Vec::new(),
        queue_dropped: QueueDroppedJournal::new(sessions),
        handed: Default::default(),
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
        deferred_inputs: line::Line::with_limit(sessions),
        business_reserve: limits.control_reserve(),
        effects_awaited: false,
        wide: Default::default(),
        others_went: false,
        progress_at: peer_deadlines::Progress {
            credit: crate::mono::now(),
            line: crate::mono::now(),
        },
        #[cfg(test)]
        test_controls: Default::default(),
        #[cfg(feature = "model-trace")]
        takeover_trace: None,
        timers: super::timers::Timers::default(),
        inflight: ScopedSeqMap::with_scope((epoch, LogicalOwnerId::new(0)), super::WRITER_INPUTS),
        lifecycle_inflight: BTreeMap::new(),
        reply_pools: crate::writer::permits::ReplyPools::new(),
        answer_permits: Vec::new(),
        lifecycle_room_waits: false,
        lifecycle_settle_due: false,
        reply_room_waits: false,
        outbox_lifecycle_resolves: BTreeSet::new(),
        control_barriers_answered: 0,
        session_changes: super::session_changes::SessionChanges::default(),
        session_cardinality_dirty: false,
        last_session_cardinality: None,
        stored_reads: StoredReads::new((epoch, LogicalOwnerId::new(0)), sessions),
        room: RoomWatch::default(),
        pending_work: Turns::new(sessions),
        queued_work_sessions: SegmentedSet::with_limit(sessions),
        timers_dirty: false,
        receipt_pressure_blocked: false,
        last_work_scan: crate::mono::now(),
        last_will_scan: crate::mono::now(),
        last_maintenance_flush: crate::mono::now(),
        maintenance_needed: false,
        maintenance_asked: None,
        started: crate::mono::now(),
        #[cfg(feature = "test-hooks")]
        hooks,
        #[cfg(feature = "test-hooks")]
        held_for_hooks: HeldForHooks::default(),
        retained_output: Default::default(),
        frames: ScopedSeqMap::with_scope(
            (epoch, LogicalOwnerId::new(0)),
            capacities.delivery_rows(),
        ),
        puback_observation: 0,
    })
}
