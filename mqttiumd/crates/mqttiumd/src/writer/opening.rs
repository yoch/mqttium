//! The opening of the store and of its epoch: what is refused before a run, what
//! the start waits for, and what the run takes of the state it finds.
use super::*;

#[cfg(test)]
pub(super) fn bootstrap(path: &Path) -> Result<(StoreBackend, Boot), Failure> {
    let clock = Arc::new(SystemClock::new().map_err(|error| Failure::plain(error.code()))?);
    bootstrap_with_clock(path, clock)
}

#[cfg(test)]
pub(super) fn bootstrap_with_clock(
    path: &Path,
    clock: Arc<dyn SessionClock>,
) -> Result<(StoreBackend, Boot), Failure> {
    // A test may reopen the store it just closed (`crate::child_spawns`).
    crate::child_spawns::settle();
    let opening = Progress::default();
    bootstrap_bound(
        &opening,
        path,
        clock,
        false,
        None,
        false,
        StorageMode::Durable,
        limits(STORED_BYTES).into(),
        ClockWait::NONE,
    )
}

pub(super) fn database_open_error(error: mqttiumd_store_sqlite::OpenError) -> Failure {
    use mqttiumd_store_sqlite::OpenError;
    match error {
        // The version of the other access mode is one this build reads too.
        OpenError::SecurityPolicyMismatch
        | OpenError::SchemaVersion(
            mqttiumd_store_sqlite::SCHEMA_VERSION | mqttiumd_store_sqlite::SECURE_SCHEMA_VERSION,
        ) => Failure::plain("security_policy_mismatch"),
        OpenError::OverLimit(over) => Failure::over_limit(&over),
        OpenError::LogHoldsMore => Failure {
            names: vec![("recovery", "start the broker again".to_owned())],
            ..Failure::plain("store_log_not_in_image")
        },
        OpenError::SchemaVersion(version) => Failure::other_format(
            format!("schema {version}"),
            format!(
                "schema {} or {}",
                mqttiumd_store_sqlite::SCHEMA_VERSION,
                mqttiumd_store_sqlite::SECURE_SCHEMA_VERSION
            ),
        ),
        OpenError::UnsupportedLogFormat(version) => Failure::other_format(
            format!("log {version}"),
            format!("log {}", mqttiumd_store_volatile::log::WAL_VERSION),
        ),
        OpenError::Integrity(found) => Failure {
            names: vec![("found", found)],
            ..Failure::read(ReadError::InvalidData, ReadPhase::Open)
        },
        error => Failure::read(error.read_error(), ReadPhase::Open),
    }
}

/// Creates the durable secure schema without opening an epoch or listener.
pub fn initialize_secured(
    path: &Path,
    policy: &mqttiumd_store_sqlite::StoragePolicy,
) -> Result<(), Failure> {
    let refused = |kind| Failure::read(io_cause(kind), ReadPhase::Open);
    if path.try_exists().map_err(|error| refused(error.kind()))? {
        return Err(refused(std::io::ErrorKind::AlreadyExists));
    }
    // The first run puts the store under its own limits.
    let limits = limits(STORED_BYTES);
    let policy = Some(policy.clone());
    LogStore::open_or_create(path, new_incarnation()?, limits, policy, false)
        .map_err(database_open_error)?;
    Ok(())
}

fn new_incarnation() -> Result<StoreIncarnation, Failure> {
    let mut random = [0u8; 8];
    getrandom::fill(&mut random).map_err(|_| Failure::plain("random_unavailable"))?;
    Ok(StoreIncarnation::new(u64::from_be_bytes(random).max(1)))
}

/// How the start waits for the civil clock to be set
/// (`session_time::start_reading`), and where it says that it does.
pub(super) struct ClockWait<'a> {
    pub(super) given: ClockStart,
    pub(super) events: Option<&'a Events>,
}

#[cfg(test)]
impl ClockWait<'_> {
    pub(super) const NONE: Self = Self {
        given: ClockStart {
            trusted: false,
            timeout: Duration::ZERO,
        },
        events: None,
    };
}

/// Opens the store and the epoch of this run, counted in `opening`. Told to
/// stop, the opening gives up at its next step and says so, whatever the
/// step it left was doing.
#[allow(clippy::too_many_arguments)]
pub(super) fn bootstrap_bound(
    opening: &Progress,
    path: &Path,
    clock: Arc<dyn SessionClock>,
    system_clock: bool,
    policy: Option<mqttiumd_store_sqlite::StoragePolicy>,
    require_existing: bool,
    storage_mode: StorageMode,
    limits: RunLimits,
    clock_wait: ClockWait<'_>,
) -> Result<(StoreBackend, Boot), Failure> {
    opening
        .watch(|| {
            open_store_and_epoch(
                path,
                clock,
                system_clock,
                policy,
                require_existing,
                storage_mode,
                limits,
                clock_wait,
            )
        })
        .map_err(|error| {
            if opening.gave_up() {
                Failure::plain("startup_cancelled")
            } else {
                error
            }
        })
}

/// Between two looks at a clock that the start waits for.
const CLOCK_POLL: Duration = Duration::from_secs(1);

/// A run asked to stop writes nothing more to the store it opens.
fn still_starting() -> Result<(), Failure> {
    if mqttiumd_store_api::progress::advance() {
        Ok(())
    } else {
        Err(Failure::plain("startup_cancelled"))
    }
}

/// Puts into the store what a run of the `durable` or `log` mode that was killed
/// left in its log: the `volatile` mode does not read it. A stop asked for meanwhile is
/// heard once the image is written.
fn take_log_in(
    path: &Path,
    limits: &RunLimits,
    policy: Option<&mqttiumd_store_sqlite::StoragePolicy>,
    events: Option<&Events>,
) -> Result<(), Failure> {
    let taken = mqttiumd_store_volatile::LogStore::take_in(path, limits, policy)
        .map_err(database_open_error)?;
    if !taken {
        return Ok(());
    }
    if let Some(events) = events {
        let _ = events.emit("log_checkpoint_saved", json!({"details":{"forced":true}}));
    }
    still_starting()
}

#[allow(clippy::too_many_arguments)]
fn open_store_and_epoch(
    path: &Path,
    clock: Arc<dyn SessionClock>,
    system_clock: bool,
    policy: Option<mqttiumd_store_sqlite::StoragePolicy>,
    require_existing: bool,
    storage_mode: StorageMode,
    limits: RunLimits,
    clock_wait: ClockWait<'_>,
) -> Result<(StoreBackend, Boot), Failure> {
    // The state of an existing store is read whole before anything is written:
    // an opened one read it already to compare it with the limits.
    let mut store = match storage_mode {
        StorageMode::Durable | StorageMode::Log => {
            let exists = path
                .try_exists()
                .map_err(|e| Failure::read(io_cause(e.kind()), ReadPhase::Open))?;
            if !exists && require_existing {
                return Err(Failure::plain("existing_database_missing"));
            }
            let incarnation = new_incarnation()?;
            #[cfg(feature = "bench-stats")]
            let limits = RunLimits {
                log_checkpoint_bytes: std::env::var("MQTTIUMD_BENCH_CHECKPOINT_BYTES")
                    .ok()
                    .and_then(|bytes| bytes.parse().ok())
                    .or(limits.log_checkpoint_bytes),
                ..limits
            };
            let log_store = LogStore::open_with_contents(
                path,
                incarnation,
                limits,
                policy,
                require_existing,
                if storage_mode == StorageMode::Durable {
                    Contents::OnFile
                } else {
                    Contents::InMemory
                },
            )
            .map_err(database_open_error)?;
            StoreBackend::Log(log_store)
        }
        StorageMode::Volatile {
            snapshot_interval: None,
        } if !require_existing => {
            // Pure in-memory volatile mode (`persistence false` or `--storage-mode volatile`
            // without snapshots or `--existing-db`) never reads, locks, or overwrites any
            // database file on disk.
            let incarnation = new_incarnation()?;
            let handle = mqttiumd_store_volatile::VolatileHandle::in_memory(
                incarnation,
                limits.limits,
                policy,
            )
            .map_err(database_open_error)?;
            StoreBackend::Volatile {
                handle,
                snapshot_interval: None,
                last_snapshot: crate::mono::now(),
                dirty: false,
            }
        }
        StorageMode::Volatile { snapshot_interval } => {
            let exists = path
                .try_exists()
                .map_err(|e| Failure::read(io_cause(e.kind()), ReadPhase::Open))?;
            if !exists && require_existing {
                return Err(Failure::plain("existing_database_missing"));
            }
            take_log_in(path, &limits, policy.as_ref(), clock_wait.events)?;
            let incarnation = new_incarnation()?;
            let handle = mqttiumd_store_volatile::VolatileHandle::open_or_create(
                path,
                incarnation,
                limits,
                policy,
                require_existing,
            )
            .map_err(database_open_error)?;
            StoreBackend::Volatile {
                handle,
                snapshot_interval,
                last_snapshot: crate::mono::now(),
                dirty: !exists,
            }
        }
    };
    let session_clock =
        (store.session_clock()).map_err(|e| Failure::read(e.read_error(), ReadPhase::Snapshot))?;
    // The broker's time is established before the cleanup of the new epoch
    // derives any deadline from it, the length of the stop included. Each
    // look at the clock is a step of the opening, which a stop ends.
    let mut said = false;
    let say = |event, details| {
        if let Some(events) = clock_wait.events {
            let _ = events.emit(event, json!({"details": details}));
        }
    };
    let start = start_reading(&*clock, session_clock, clock_wait.given, || {
        if !std::mem::replace(&mut said, true) {
            let uptime = clock_wait.given.timeout.as_secs();
            say("session_clock_wait", json!({"until_uptime_s": uptime}));
        }
        thread::sleep(CLOCK_POLL);
        mqttiumd_store_api::progress::advance()
    });
    let Some((reading, civil)) = start.map_err(|error| Failure::plain(error.code()))? else {
        return Err(Failure::plain("startup_cancelled"));
    };
    still_starting()?;
    let clock_anchor = store
        .checkpoint_session_clock(session_clock, reading)
        .map_err(|error| Failure::read(error, ReadPhase::Maintenance))?;
    if clock_anchor.reading != reading {
        return Err(Failure::plain("session_clock_startup_cas"));
    }
    if let Some(before) = session_clock.map(|anchor| anchor.reading)
        && reading.since(before).is_none()
    {
        // Every lifetime that was running lasts longer by this stop.
        let code = match (before.civil != 0, reading.civil != 0) {
            (true, _) => "clock_not_known",
            (_, true) => "last_clock_not_known",
            _ => "neither_clock_known",
        };
        say(
            "session_clock_stop_not_counted",
            json!({"code": code, "setting": "mqttiumd_clock_trusted"}),
        );
    }
    let ledger = store
        .ledger()
        .map_err(|e| Failure::read(e, ReadPhase::Ledger))?;
    let mut nonce = [0; 16];
    getrandom::fill(&mut nonce).map_err(|_| Failure::plain("random_unavailable"))?;
    let mut opening = EpochOpening::new(ledger.incarnation(), StartupNonce::new(nonce));
    let command = opening
        .submit(ledger.last_opened())
        .map_err(|_| Failure::plain("opening_submit"))?;
    still_starting()?;
    let outcome = store
        .open_epoch(&command)
        .map_err(|e| Failure::read(e, ReadPhase::Opening))?;
    let _ = opening
        .observe(OpeningReply { command, outcome })
        .map_err(|_| Failure::plain("opening_reply"))?;
    if !matches!(opening.stage(), OpeningStage::Committed(_)) {
        return Err(Failure::plain("opening_unknown"));
    }
    let grant = opening
        .hand_over()
        .map_err(|_| Failure::plain("opening_grant"))?;
    // Epoch opening atomically expires previous zero-retention transports.
    // The first snapshot validated all durable discriminants before cleanup;
    // only the post-opening state supplies recovery/cache authority. Its rows
    // are read where they are, not copied.
    let Opened {
        sessions,
        collect_closed,
        over_budget,
        stored_messages,
    } = Opened::of(&mut store, &limits)
        .map_err(|e| Failure::read(e.read_error(), ReadPhase::Snapshot))?;
    Ok((
        store,
        Boot {
            grant,
            sessions,
            collect_closed,
            storage_mode,
            clock: Arc::new(BrokerClock::new(clock, clock_anchor)),
            civil,
            system_clock,
            clock_anchor,
            over_budget,
            stored_messages,
        },
    ))
}

/// What a run takes of the state its epoch opened on (`Boot`).
struct Opened {
    sessions: BTreeMap<SharedBytes, Session>,
    collect_closed: bool,
    over_budget: Vec<OverLimit>,
    stored_messages: u64,
}

impl Opened {
    fn of(store: &mut StoreBackend, run: &RunLimits) -> Result<Self, OpenError> {
        match store {
            StoreBackend::Log(s) => Self::of_rows(&s.rows()?, run),
            StoreBackend::Volatile { handle, .. } => Self::of_rows(&handle.rows()?, run),
        }
    }

    fn of_rows(state: &impl StateRows, run: &RunLimits) -> Result<Self, OpenError> {
        let mut sessions = BTreeMap::new();
        state.sessions(|id, s| {
            if s.state != SessionState::Active {
                return Ok(());
            }
            let client = SharedBytes::copy_from(&s.client_id, MAX_CLIENT)
                .map_err(|_| ReadError::LimitExceeded)?;
            if sessions.len() >= run.limits.max_sessions {
                return Err(ReadError::LimitExceeded.into());
            }
            sessions.insert(
                client.clone(),
                Session {
                    id,
                    revision: s.revision,
                    client,
                    present: true,
                    expiry: s.expiry,
                    opened_by: s.opened_by,
                    detached: s.detached.map(Box::new),
                },
            );
            Ok(())
        })?;
        let (mut left, mut origins) = (0u64, 0);
        state.operations(|_, r| {
            left += r.recipe.len() as u64;
            Ok(())
        })?;
        state.receipt_frontiers(|_| {
            origins += 1;
            Ok(())
        })?;
        let accounts = state.meta().accounts;
        let stored_messages = accounts.stored_messages();
        let allowed = run.limits.references.whole;
        let count = OverLimit {
            limit: "references",
            held: stored_messages,
            allowed,
        };
        let count = (run.calculated_count && stored_messages > allowed).then_some(count);
        let over_budget = accounts.over_budget(&run.limits.budget);
        Ok(Self {
            sessions,
            collect_closed: origins >= 32
                || accounts.receipt_slots.get() >= 4096
                || left > OpenReceipts::LEFT_BYTES,
            over_budget: over_budget.chain(count).collect(),
            stored_messages,
        })
    }
}
