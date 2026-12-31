use super::*;
use mqttiumd_contract::capacity::{ExchangeSlots, PayloadBytes, ReceiptSlots, References};
use mqttiumd_contract::ids::{EffectSeq, LogicalOwnerId};
use mqttiumd_contract::receipts::{ReceiptClosure, ReceiptOrigin};
use std::sync::atomic::AtomicU64;
use std::time::Instant;
static NEXT: AtomicU64 = AtomicU64::new(0);
/// What a refused start prints is what to do, or nothing: never that a file
/// is damaged when its disk is only full.
#[test]
fn a_store_that_took_no_write_says_that_its_disk_is_full() {
    let said = |cause, phase| {
        Failure::read(cause, phase).what_to_do(Path::new("/data/broker.sqlite"), StorageMode::Log)
    };
    let full = said(ReadError::Unavailable, ReadPhase::Maintenance).unwrap();
    assert!(full.contains("/data/broker.sqlite took no write") && full.contains("free some space"));
    assert!(!full.contains("damaged"));
    assert_eq!(said(ReadError::Unavailable, ReadPhase::Open), None);
    let damaged = said(ReadError::InvalidData, ReadPhase::Open).unwrap();
    assert!(damaged.contains("is damaged"));
}

/// A stop asked for while the store opens is heard at the next step, and
/// the epoch of the run is not opened after it: neither when it comes
/// first nor when it comes just before the first write of the run.
#[test]
fn a_stop_during_the_opening_opens_no_epoch() {
    /// Asks for the stop when it is read, once the store has been.
    struct Stopping(Arc<AtomicBool>, SystemClock);
    impl SessionClock for Stopping {
        fn read(&self) -> Result<SessionClockReading, crate::session_time::TimeError> {
            self.0.store(true, Ordering::Relaxed);
            self.1.read()
        }
    }
    let snapshot_interval = Some(Duration::from_secs(3600));
    for (mode, storage_mode) in [
        ("durable", StorageMode::Durable),
        ("log", StorageMode::Log),
        ("volatile", StorageMode::Volatile { snapshot_interval }),
    ] {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-stopped-opening-{mode}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("store.sqlite");
        let clock = || Arc::new(SystemClock::new().unwrap());
        let open = |opening: &Progress, clock: Arc<dyn SessionClock>| {
            crate::child_spawns::settle();
            bootstrap_bound(
                opening,
                &path,
                clock,
                false,
                None,
                false,
                storage_mode,
                limits(STORED_BYTES).into(),
                ClockWait::NONE,
            )
        };
        let last_opened = |store: &StoreBackend| store.ledger().unwrap().last_opened();
        let opening = Progress::default();
        let (mut store, _) = open(&opening, clock()).unwrap();
        assert!(opening.steps() > 0 && !opening.gave_up(), "{mode}");
        let first = last_opened(&store);
        if let StoreBackend::Volatile { handle, .. } = &mut store {
            handle.save_snapshot().unwrap();
        }
        drop(store);

        let opening = Progress::until(Arc::new(AtomicBool::new(true)));
        let refused = open(&opening, clock()).err().expect("told to stop");
        assert_eq!(refused.code, "startup_cancelled", "{mode}");
        assert_eq!(opening.steps(), 1, "{mode}: the first step is the last");

        let stop = Arc::new(AtomicBool::new(false));
        let opening = Progress::until(Arc::clone(&stop));
        let stopping = Stopping(stop, SystemClock::new().unwrap());
        let refused = open(&opening, Arc::new(stopping))
            .err()
            .expect("told to stop");
        assert_eq!(refused.code, "startup_cancelled", "{mode}");

        let (store, _) = open(&Progress::default(), clock()).unwrap();
        assert_eq!(
            last_opened(&store).get(),
            first.get() + 1,
            "{mode}: the two runs told to stop opened no epoch"
        );
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// A store of before a restart of the machine opens once the machine has
/// been up for the time given, if its last anchor can tell how long it was
/// off, and the journal says so once; a stop asked for during the wait
/// ends it. A start that cannot count the stop says why.
#[test]
fn the_opening_waits_for_a_civil_clock_and_says_what_it_did_not_count() {
    const SECOND: u64 = 1_000_000_000;
    /// The `run`th start of a machine that is up for as many seconds as it
    /// has been read, whose civil clock is right if `told`, and whose
    /// reading asks for a stop at the end of `stop`.
    struct Up {
        run: u8,
        told: bool,
        reads: AtomicU64,
        stop: Option<(u64, Arc<AtomicBool>)>,
    }
    impl SessionClock for Up {
        fn read(&self) -> Result<SessionClockReading, crate::session_time::TimeError> {
            let up = self.reads.fetch_add(1, Ordering::Relaxed);
            if let Some((end, stop)) = &self.stop {
                stop.store(up >= *end, Ordering::Relaxed);
            }
            Ok(SessionClockReading {
                domain: [self.run; 32],
                tick: up * SECOND,
                civil: (1_800_000_000 + up) * SECOND,
            })
        }

        fn synchronized(&self) -> bool {
            self.told
        }
    }
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-clock-wait-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&dir).unwrap();
    let journal = dir.join("events.jsonl");
    let events = Events::open_at(&journal, crate::events::Level::Ops).unwrap();
    let open = |opening: &Progress, run, told, stop| {
        crate::child_spawns::settle();
        let clock = Up {
            run,
            told,
            reads: AtomicU64::new(0),
            stop,
        };
        let given = ClockStart {
            timeout: Duration::from_secs(2),
            ..ClockStart::DEFAULT
        };
        bootstrap_bound(
            opening,
            &dir.join("store.sqlite"),
            Arc::new(clock),
            false,
            None,
            false,
            StorageMode::Durable,
            limits(STORED_BYTES).into(),
            ClockWait {
                given,
                events: Some(&events),
            },
        )
    };
    let start = |run, told| {
        let (_store, boot) = open(&Progress::default(), run, told, None).unwrap();
        boot.clock_anchor.reading.tick / SECOND
    };
    assert_eq!(start(1, true), 0, "a new store");
    let stop = Arc::new(AtomicBool::new(false));
    let opening = Progress::until(Arc::clone(&stop));
    let refused = open(&opening, 2, false, Some((1, stop)));
    assert_eq!(refused.err().unwrap().code, "startup_cancelled");
    for (run, told, waited) in [
        (3, false, 2),
        (4, false, 0),
        (5, true, 0),
        (6, true, 0),
        (6, false, 0),
    ] {
        assert_eq!(start(run, told), waited, "run {run}");
    }
    let said: Vec<_> = events
        .filed_for_test(&journal)
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .map(|event| (event["kind"].clone(), event["details"]["code"].clone()))
        .filter(|(kind, _)| kind.as_str().unwrap().starts_with("session_clock"))
        .collect();
    let not_counted = |code| (json!("session_clock_stop_not_counted"), json!(code));
    let waits = (json!("session_clock_wait"), serde_json::Value::Null);
    assert_eq!(
        said,
        [
            waits.clone(),
            waits,
            not_counted("clock_not_known"),
            not_counted("neither_clock_known"),
            not_counted("last_clock_not_known"),
        ]
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// The files of `dir`, with their bytes.
fn files(dir: &Path) -> std::collections::BTreeMap<std::path::PathBuf, Vec<u8>> {
    let paths = std::fs::read_dir(dir).unwrap().map(|e| e.unwrap().path());
    paths
        .filter(|path| path.is_file())
        .map(|path| (path.clone(), std::fs::read(path).unwrap()))
        .collect()
}

/// A stop asked for at any step of a start that takes the log in: the
/// start ends as stopped or goes on, and the next one finds everything.
/// A log that `log` mode refuses is refused in its words in these modes,
/// beside a stop too.
#[test]
fn a_stop_while_the_log_is_taken_in_loses_nothing() {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-stopped-take-in-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("store.sqlite");
    let open = |opening: &Progress, storage_mode| {
        crate::child_spawns::settle();
        let limits = limits(STORED_BYTES).into();
        let (clock, wait) = (Arc::new(SystemClock::new().unwrap()), ClockWait::NONE);
        bootstrap_bound(
            opening,
            &path,
            clock,
            false,
            None,
            false,
            storage_mode,
            limits,
            wait,
        )
    };
    let last_opened = |store: &StoreBackend| store.ledger().unwrap().last_opened().get();
    // The epoch of this run is in its log alone.
    let (store, _) = open(&Progress::default(), StorageMode::Log).unwrap();
    let first = last_opened(&store);
    drop(store);
    let left = files(&dir);
    let restore = |left: &std::collections::BTreeMap<std::path::PathBuf, Vec<u8>>| {
        for path in files(&dir).keys() {
            std::fs::remove_file(path).unwrap();
        }
        for (path, bytes) in left {
            std::fs::write(path, bytes).unwrap();
        }
    };
    let snapshot_interval = Some(Duration::from_secs(3600));
    let volatile = StorageMode::Volatile { snapshot_interval };
    let mut refusals = Vec::new();
    for storage_mode in [StorageMode::Log, StorageMode::Durable, volatile] {
        restore(&left);
        let whole = Progress::default();
        drop(open(&whole, storage_mode).unwrap());
        let mut stopped = 0;
        let apart = usize::try_from(whole.steps() / 40).unwrap() + 1;
        for step in (0..=whole.steps()).step_by(apart) {
            restore(&left);
            let stop = Arc::new(AtomicBool::new(step == 0));
            let opening = Progress::until(Arc::clone(&stop));
            let done = AtomicBool::new(false);
            let opened = std::thread::scope(|scope| {
                scope.spawn(|| {
                    while opening.steps() < step && !done.load(Ordering::Relaxed) {
                        std::hint::spin_loop();
                    }
                    stop.store(true, Ordering::Relaxed);
                });
                let opened = open(&opening, storage_mode);
                done.store(true, Ordering::Relaxed);
                opened.map(|(store, _)| last_opened(&store))
            });
            match opened {
                Ok(epoch) => assert_eq!(epoch, first + 1),
                Err(refused) => {
                    assert_eq!(refused.code, "startup_cancelled");
                    stopped += 1;
                    let (store, _) = open(&Progress::default(), storage_mode).unwrap();
                    // The stopped run may have opened its own just before.
                    assert!(last_opened(&store) > first, "stopped at {step}");
                }
            }
        }
        assert!(stopped > 0);

        // Of a format that this version does not read.
        let mut other = left.clone();
        other.get_mut(&dir.join("store.sqlite.mlog")).unwrap()[4..6].copy_from_slice(&[0, 99]);
        restore(&other);
        let refused = open(&Progress::default(), storage_mode).err().unwrap();
        assert_eq!(refused.code, "store_format_unsupported");
        let stop = Progress::until(Arc::new(AtomicBool::new(true)));
        let beside_a_stop = open(&stop, storage_mode).err().unwrap();
        refusals.push([refused.fields(), beside_a_stop.fields()]);
        assert!(files(&dir) == other, "a file changed");
    }
    assert_eq!(refusals[1], refusals[0]);
    assert_eq!(refusals[2], refusals[0]);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A run in `log` mode that lives when one in `volatile` mode looks at its
/// log, and is killed before that one has the lock of the store: the start
/// is refused, changes no file and says what to do. The next one finds
/// everything.
#[test]
fn a_log_written_after_it_was_looked_at_refuses_the_start() {
    let volatile = StorageMode::Volatile {
        snapshot_interval: Some(Duration::from_secs(3600)),
    };
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-late-log-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("store.sqlite");
    let limits = RunLimits::from(limits(STORED_BYTES));
    let open = |storage_mode| {
        crate::child_spawns::settle();
        let opened = bootstrap_bound(
            &Progress::default(),
            &path,
            Arc::new(SystemClock::new().unwrap()),
            false,
            None,
            false,
            storage_mode,
            limits,
            ClockWait::NONE,
        );
        opened.unwrap().0
    };
    let last_opened = |store: &StoreBackend| store.ledger().unwrap().last_opened();
    // The epoch of this run is in its log alone.
    let first = last_opened(&open(StorageMode::Log));
    let before = files(&dir);
    crate::child_spawns::settle();
    let first_store = StoreIncarnation::new(1);
    let refused = mqttiumd_store_volatile::VolatileHandle::open_or_create(
        &path,
        first_store,
        limits,
        None,
        false,
    )
    .map_err(database_open_error)
    .expect_err("the log holds more");
    assert_eq!(refused.code, "store_log_not_in_image");
    let recovery = ("recovery", "start the broker again".to_owned());
    assert_eq!(refused.names, [recovery]);
    assert!(files(&dir) == before, "a file changed");
    let next = last_opened(&open(volatile));
    assert_eq!(next.get(), first.get() + 1);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A store that holds more than the budget calculated for this run starts,
/// and its boot names each share it is over; the same budget written as an
/// amount refuses it, unless it was the last one too.
#[test]
fn a_store_over_a_calculated_budget_starts_and_says_so() {
    use mqttiumd_contract::command::{Command, FrozenRecipe};
    use mqttiumd_contract::ids::OperationSeq;
    use mqttiumd_contract::session::SessionLifecycle;
    use mqttiumd_contract::will::WillSpec;
    let snapshot_interval = Some(Duration::from_secs(3600));
    for (mode, storage_mode) in [
        ("durable", StorageMode::Durable),
        ("log", StorageMode::Log),
        ("volatile", StorageMode::Volatile { snapshot_interval }),
    ] {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-over-budget-{mode}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("store.sqlite");
        let open = |stored_bytes, calculated| {
            crate::child_spawns::settle();
            bootstrap_bound(
                &Progress::default(),
                &path,
                Arc::new(SystemClock::new().unwrap()),
                false,
                None,
                false,
                storage_mode,
                RunLimits {
                    limits: limits(stored_bytes),
                    calculated,
                    calculated_count: false,
                },
                ClockWait::NONE,
            )
        };
        let (mut store, boot) = open(STORED_BYTES, true).unwrap();
        assert_eq!(boot.over_budget, [], "{mode}");
        let will = WillSpec {
            retain: false,
            qos: mqttiumd_contract::packet::Qos::AtLeastOnce,
            topic: SharedBytes::copy_from(b"status", MAX_TOPIC).unwrap(),
            payload: SharedBytes::copy_from(b"last", MAX_PAYLOAD).unwrap(),
            properties: Default::default(),
        };
        let opened = store.apply(&Command {
            recipe: FrozenRecipe::freeze(Recipe::SessionLifecycle(SessionLifecycle {
                operation: OperationId::new(
                    boot.grant.incarnation(),
                    boot.grant.epoch(),
                    LogicalOwnerId::new(0),
                    OperationSeq::new(1),
                ),
                action: SessionAction::OpenWillAt {
                    owner: None,
                    client_id: SharedBytes::copy_from(b"sensor", MAX_CLIENT).unwrap(),
                    expected: None,
                    clean_start: false,
                    expiry: SessionExpiry::Never,
                    now: 0,
                    will: Some(will),
                },
            }))
            .unwrap(),
            payload: None,
            digest: None,
        });
        assert!(opened.committed_now(), "{mode}");
        if let StoreBackend::Volatile { handle, .. } = &mut store {
            handle.save_snapshot().unwrap();
        }
        drop(store);

        let refused = open(2_000, false).err().expect("it holds more");
        assert_eq!(refused.code, "store_over_limit", "{mode}");
        // 1,280, the topic, the payload and the ClientID.
        let expected = [OverLimit {
            limit: "will_bytes",
            held: 1_280 + 6 + 4 + 6,
            allowed: 250,
        }];
        // The next starts find the limits of the first in the store.
        for calculated in [true, true, false] {
            let (mut store, boot) = open(2_000, calculated).unwrap();
            assert_eq!(boot.over_budget, expected, "{mode}");
            if let StoreBackend::Volatile { handle, .. } = &mut store {
                handle.save_snapshot().unwrap();
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// A store with an owner for each client, and one without, are two formats
/// this build reads: started as the other, neither is an unknown one.
#[test]
fn a_store_of_the_other_access_mode_is_refused_as_such() {
    let path = std::env::temp_dir().join(format!(
        "mqttiumd-access-mode-{}-{}.sqlite",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let policy = mqttiumd_store_sqlite::StoragePolicy {
        fingerprint: [1; 32],
        owners: BTreeMap::from([(b"sensor".to_vec(), "alice".to_owned())]),
    };
    initialize_secured(&path, &policy).unwrap();
    let refused = bootstrap(&path).err().expect("it has owners");
    assert_eq!(refused.code, "security_policy_mismatch");
    let refused = |version| {
        database_open_error(mqttiumd_store_sqlite::OpenError::SchemaVersion(version)).code
    };
    assert_eq!(
        refused(mqttiumd_store_sqlite::SCHEMA_VERSION),
        "security_policy_mismatch"
    );
    assert_eq!(refused(14), "store_format_unsupported");
    std::fs::remove_file(&path).unwrap();
}

/// Numbers 18 and 19, with pinned certificates, had other columns: a store
/// of either is refused by its number beside those this build reads, and
/// left as it was.
#[test]
fn a_store_of_the_schema_before_is_refused_with_both_numbers() {
    let policy = mqttiumd_store_sqlite::StoragePolicy {
        fingerprint: [1; 32],
        owners: BTreeMap::from([(b"sensor".to_vec(), "alice".to_owned())]),
    };
    for (version, policy) in [(18_u32, None), (19, Some(&policy))] {
        let path = std::env::temp_dir().join(format!(
            "mqttiumd-schema-before-{}-{}.sqlite",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let created = |policy| {
            let (first, limits) = (StoreIncarnation::new(1), limits(STORED_BYTES));
            LogStore::open_or_create(&path, first, limits, policy, false)
        };
        match policy {
            Some(policy) => initialize_secured(&path, policy).unwrap(),
            None => drop(created(None).unwrap()),
        }
        // `PRAGMA user_version`: four bytes at 60 in the header of the file.
        let mut file = std::fs::read(&path).unwrap();
        file[60..64].copy_from_slice(&version.to_be_bytes());
        std::fs::write(&path, &file).unwrap();
        let refused = created(policy.cloned())
            .map_err(database_open_error)
            .expect_err("another schema");
        assert_eq!(refused.code, "store_format_unsupported");
        let names = [
            ("format", format!("schema {version}")),
            ("reads", "schema 28 or 29".to_owned()),
        ];
        assert_eq!(refused.names, names);
        assert_eq!(std::fs::read(&path).unwrap(), file, "schema {version}");
        std::fs::remove_file(&path).unwrap();
    }
}

#[test]
fn real_will_install_cancel_pending_and_read_barriers_are_correlated() {
    use mqttiumd_contract::command::{Command, FrozenRecipe};
    use mqttiumd_contract::ids::{OperationSeq, RunEpoch};
    use mqttiumd_contract::outcome::{CommitFacts, StoreOutcome};
    use mqttiumd_contract::session::{SessionChange, SessionGuard, SessionLifecycle};
    use mqttiumd_contract::will::{WillSpec, WillState};
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-will-writer-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&dir).unwrap();
    let (mut store, boot) = bootstrap(&dir.join("store.sqlite")).unwrap();
    let events = Events::open(&dir.join("events.jsonl")).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let hooks = Hooks::default();
    let mut state = BusinessState::default();
    let connection = ConnectionGeneration::new(7);
    let client = SharedBytes::copy_from(b"sensor", MAX_CLIENT).unwrap();
    let operation = |n| {
        OperationId::new(
            boot.grant.incarnation(),
            boot.grant.epoch(),
            LogicalOwnerId::new(0),
            OperationSeq::new(n),
        )
    };
    let effect = |n| EffectId {
        epoch: boot.grant.epoch(),
        owner: LogicalOwnerId::new(0),
        sequence: EffectSeq::new(n),
    };
    let lifecycle = |id, action| {
        OwnedEffect::new(
            effect(id),
            Effect::Persist {
                command: Command {
                    recipe: FrozenRecipe::freeze(Recipe::SessionLifecycle(SessionLifecycle {
                        operation: operation(id),
                        action,
                    }))
                    .unwrap(),
                    payload: None,
                    digest: None,
                },
            },
        )
    };
    let spec = WillSpec {
        retain: false,
        qos: mqttiumd_contract::packet::Qos::AtLeastOnce,
        topic: SharedBytes::copy_from(b"status", MAX_TOPIC).unwrap(),
        payload: SharedBytes::copy_from(b"SECRET-WILL", MAX_PAYLOAD).unwrap(),
        properties: Default::default(),
    };
    let open = |spec| SessionAction::OpenWillAt {
        owner: None,
        client_id: client.clone(),
        expected: None,
        clean_start: false,
        expiry: SessionExpiry::OnDisconnect,
        now: 0,
        will: Some(spec),
    };
    let first = control_response(
        &mut store,
        ControlRequest::Lifecycle(
            lifecycle(1, open(spec.clone())),
            crate::writer::ReplyPermit::none(),
        ),
        &events,
        &hooks,
        &cancel,
        &mut state,
    );
    let session = match first {
        ControlResponse::Lifecycle {
            operation: id,
            reply:
                StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                    SessionChange::Opened { session, .. },
                ))),
            ..
        } if id == operation(1) => session,
        _ => panic!("real Will Open did not commit"),
    };
    let barrier = control_response(
        &mut store,
        ControlRequest::WillBarrier {
            connection,
            client: client.clone(),
        },
        &events,
        &hooks,
        &cancel,
        &mut state,
    );
    assert!(
        matches!(barrier,ControlResponse::WillBarrier {connection:c,result:Ok(Some(_))} if c==connection),
        "installed Will must hold successor Open barrier"
    );
    let end = |guard, publish| SessionAction::EndWill {
        guard,
        expiry: SessionExpiry::OnDisconnect,
        observed_at: 1,
        publish,
    };
    let normal = control_response(
        &mut store,
        ControlRequest::Lifecycle(
            lifecycle(
                2,
                end(
                    SessionGuard {
                        session,
                        opened_by: Some(operation(1)),
                    },
                    false,
                ),
            ),
            crate::writer::ReplyPermit::none(),
        ),
        &events,
        &hooks,
        &cancel,
        &mut state,
    );
    assert!(
        matches!(
            normal,
            ControlResponse::Lifecycle {
                reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                    SessionChange::Closed { .. }
                ))),
                ..
            }
        ),
        "normal Will cancellation must commit with cleanup"
    );
    assert!(
        matches!(
            control_response(
                &mut store,
                ControlRequest::WillBarrier {
                    connection,
                    client: client.clone()
                },
                &events,
                &hooks,
                &cancel,
                &mut state
            ),
            ControlResponse::WillBarrier {
                result: Ok(None),
                ..
            }
        ),
        "cancelled intention must release successor barrier"
    );
    let second = control_response(
        &mut store,
        ControlRequest::Lifecycle(lifecycle(3, open(spec)), crate::writer::ReplyPermit::none()),
        &events,
        &hooks,
        &cancel,
        &mut state,
    );
    let next_session = match second {
        ControlResponse::Lifecycle {
            reply:
                StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                    SessionChange::Opened { session, .. },
                ))),
            ..
        } => session,
        _ => panic!("second real Will Open did not commit"),
    };
    assert_ne!(
        session, next_session,
        "ClientID reuse must not reuse durable incarnation"
    );
    let _ = control_response(
        &mut store,
        ControlRequest::Lifecycle(
            lifecycle(
                4,
                end(
                    SessionGuard {
                        session: next_session,
                        opened_by: Some(operation(3)),
                    },
                    true,
                ),
            ),
            crate::writer::ReplyPermit::none(),
        ),
        &events,
        &hooks,
        &cancel,
        &mut state,
    );
    let pending = control_response(
        &mut store,
        ControlRequest::Wills {
            effect: effect(5),
            after: None,
            limit: 1,
            now: 1,
        },
        &events,
        &hooks,
        &cancel,
        &mut state,
    );
    let ControlResponse::Wills {
        effect: read,
        result: Ok(page),
    } = pending
    else {
        panic!("bounded pending Will read failed")
    };
    assert_eq!(read, effect(5));
    assert_eq!(page.items.len(), 1);
    let intent = &page.items.as_slice()[0];
    assert_eq!(intent.id, operation(3));
    assert_eq!(intent.state, WillState::Due(0));
    assert_eq!(intent.session, next_session);
    assert!(
        !store
            .snapshot()
            .unwrap()
            .sessions
            .contains_key(&next_session),
        "pending Will must survive source expiry0"
    );
    // Old normal close cannot cancel the newer occurrence.
    let _ = control_response(
        &mut store,
        ControlRequest::Lifecycle(
            lifecycle(
                6,
                end(
                    SessionGuard {
                        session,
                        opened_by: Some(operation(1)),
                    },
                    false,
                ),
            ),
            crate::writer::ReplyPermit::none(),
        ),
        &events,
        &hooks,
        &cancel,
        &mut state,
    );
    assert_eq!(
        store
            .read_wills(None, 1, 1, ReadBudget::PAGE)
            .unwrap()
            .items
            .as_slice()[0]
            .id,
        operation(3)
    );
    assert!(matches!(
        control_response(
            &mut store,
            ControlRequest::WillBarrier { connection, client },
            &events,
            &hooks,
            &cancel,
            &mut state
        ),
        ControlResponse::WillBarrier {
            result: Ok(Some(_)),
            ..
        }
    ));
    let publication = mqttiumd_contract::ids::PublicationId::new(
        boot.grant.incarnation(),
        boot.grant.epoch(),
        LogicalOwnerId::new(0),
        mqttiumd_contract::ids::PublicationSeq::new(7),
    );
    let frozen = Command {
        recipe: FrozenRecipe::freeze(Recipe::WillPublication(
            mqttiumd_contract::will::WillPublication {
                live_retain: None,
                operation: operation(7),
                will: operation(3),
                publication,
                route_revision: store.snapshot().unwrap().route_revision,
                topic: intent.spec.topic.clone(),
                payload: mqttiumd_contract::command::PayloadRef {
                    id: mqttiumd_contract::ids::PayloadId::new(
                        boot.grant.incarnation(),
                        boot.grant.epoch(),
                        LogicalOwnerId::new(0),
                        mqttiumd_contract::ids::PayloadSeq::new(7),
                    ),
                    length: PayloadBytes::new(intent.spec.payload.len() as u64),
                },
                costs: mqttiumd_contract::command::Costs {
                    payload_bytes: PayloadBytes::new(intent.spec.payload.len() as u64),
                    references: References::new(0),
                    exchange_slots: ExchangeSlots::new(0),
                    receipt_slots: ReceiptSlots::new(1),
                },
                targets: mqttiumd_contract::capacity::BoundedVec::with_capacity(0).unwrap(),
                now: Default::default(),
            },
        ))
        .unwrap(),
        payload: Some(intent.spec.payload.clone()),
        digest: None,
    };
    let admission = control_response(
        &mut store,
        ControlRequest::Lifecycle(
            OwnedEffect::new(
                effect(7),
                Effect::Persist {
                    command: frozen.clone(),
                },
            ),
            crate::writer::ReplyPermit::none(),
        ),
        &events,
        &hooks,
        &cancel,
        &mut state,
    );
    assert!(
        matches!(admission,ControlResponse::Lifecycle {operation:id,reply:StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::WillPublished {will,publication:p})),..} if id==operation(7) && will==operation(3) && p==publication),
        "Will must admit through reserved control lane without source session"
    );
    assert!(
        store
            .read_wills(None, 1, 1, ReadBudget::PAGE)
            .unwrap()
            .items
            .is_empty()
    );
    let resolved = control_response(
        &mut store,
        ControlRequest::Lifecycle(
            OwnedEffect::new(
                effect(8),
                Effect::ResolveAndFence {
                    operation: operation(7),
                },
            ),
            crate::writer::ReplyPermit::none(),
        ),
        &events,
        &hooks,
        &cancel,
        &mut state,
    );
    assert!(
        matches!(resolved,ControlResponse::Lifecycle {reply:StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::WillPublished {will,publication:p})),..} if will==operation(3) && p==publication),
        "resolution must retain same admitted occurrence after intent removal"
    );
    let before = store.snapshot().unwrap();
    let duplicate = store.apply(&frozen);
    assert!(
        !duplicate.committed_now(),
        "same operation must never repeat Will mutation"
    );
    assert_eq!(
        store.snapshot().unwrap(),
        before,
        "repeated Will command must preserve exact durable state"
    );
    let diagnostics = std::fs::read_to_string(dir.join("events.jsonl")).unwrap();
    assert!(
        !diagnostics.contains("SECRET-WILL"),
        "Will bytes must not enter product events"
    );
    assert!(diagnostics.contains("will_installed"));
    assert!(diagnostics.contains("will_decided"));
    assert_eq!(boot.grant.epoch(), RunEpoch::new(1));
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

/// An undecided answer of the durable store is written at the ops level
/// with its cause and its operation: the first open undecided for a
/// failing medium at once, the two of the group that follows within the
/// bound counted. A committed open writes no such record.
#[test]
fn an_undecided_store_answer_is_written_at_the_ops_level_with_its_cause() {
    use crate::events::Level;
    use mqttiumd_contract::command::{Command, FrozenRecipe};
    use mqttiumd_contract::ids::{LogicalOwnerId, OperationSeq};
    use mqttiumd_contract::outcome::StoreOutcome;
    use mqttiumd_contract::session::SessionLifecycle;
    use mqttiumd_store_api::Durability;
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-undecided-writer-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&dir).unwrap();
    let (mut store, boot) = bootstrap(&dir.join("store.sqlite")).unwrap();
    let path = dir.join("events.jsonl");
    let events = Events::open_at(&path, Level::Ops).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let hooks = Hooks::default();
    let mut state = BusinessState::default();
    let operation_of = |n| {
        OperationId::new(
            boot.grant.incarnation(),
            boot.grant.epoch(),
            LogicalOwnerId::new(0),
            OperationSeq::new(n),
        )
    };
    let effect = |n| EffectId {
        epoch: boot.grant.epoch(),
        owner: LogicalOwnerId::new(0),
        sequence: EffectSeq::new(n),
    };
    let open = |n: u64, client: &[u8]| Command {
        recipe: FrozenRecipe::freeze(Recipe::SessionLifecycle(SessionLifecycle {
            operation: operation_of(n),
            action: SessionAction::OpenWillAt {
                owner: None,
                client_id: SharedBytes::copy_from(client, MAX_CLIENT).unwrap(),
                expected: None,
                clean_start: true,
                expiry: SessionExpiry::OnDisconnect,
                now: 0,
                will: None,
            },
        }))
        .unwrap(),
        payload: None,
        digest: None,
    };
    let medium = |store: &mut StoreBackend, durability| match store {
        StoreBackend::Log(log) => log.set_durability(durability),
        _ => panic!("the durable store"),
    };

    medium(&mut store, Durability::Failing);
    let alone = control_response(
        &mut store,
        ControlRequest::Lifecycle(
            OwnedEffect::new(
                effect(1),
                Effect::Persist {
                    command: open(1, b"alone"),
                },
            ),
            crate::writer::ReplyPermit::none(),
        ),
        &events,
        &hooks,
        &cancel,
        &mut state,
    );
    assert!(matches!(
        alone,
        ControlResponse::Lifecycle {
            reply: StoreReply::Outcome(StoreOutcome::PendingOrUnknown),
            ..
        }
    ));
    let mut session = SessionCommands {
        commands: vec![
            (effect(2), open(2, b"first")),
            (effect(3), open(3, b"second")),
        ],
        ..SessionCommands::default()
    };
    let wake = crate::wake::Wake::new();
    let ((_tx, rx), (_ctx, crx)) = owner_request_lanes(1, 1, &wake, &wake);
    let (rtx, _rrx) = crate::wake::bounded_with_space(1, &wake);
    let (cctx, _ccrx) = crate::wake::bounded_with_space(1, &wake);
    let mut lane = OwnerLane::new(rx, rtx, crx, cctx, wake);
    commit_pass(
        &mut store,
        &mut Refusals::default(),
        &mut session,
        &[],
        &events,
        &cancel,
        &mut lane,
    );
    let out = &lane.pending_control;
    assert_eq!(out.len(), 2);
    assert!(out.iter().all(|reply| matches!(
        reply,
        ControlResponse::Lifecycle {
            reply: StoreReply::Outcome(StoreOutcome::PendingOrUnknown),
            ..
        }
    )));

    medium(&mut store, Durability::Available);
    let healthy = control_response(
        &mut store,
        ControlRequest::Lifecycle(
            OwnedEffect::new(
                effect(4),
                Effect::Persist {
                    command: open(4, b"healthy"),
                },
            ),
            crate::writer::ReplyPermit::none(),
        ),
        &events,
        &hooks,
        &cancel,
        &mut state,
    );
    assert!(matches!(
        healthy,
        ControlResponse::Lifecycle {
            reply: StoreReply::Outcome(StoreOutcome::Committed(_)),
            ..
        }
    ));
    assert!(!cancel.load(Ordering::Relaxed));
    events.flush_tallies().unwrap();
    assert!(!events.lost_records());

    let rows: Vec<serde_json::Value> = events
        .filed_for_test(&path)
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let undecided: Vec<&serde_json::Value> = rows
        .iter()
        .filter(|row| row["kind"] == "store_result_undecided")
        .collect();
    assert_eq!(undecided.len(), 1, "the first answer only: {undecided:?}");
    let row = undecided[0];
    assert_eq!(row["operation"], operation(operation_of(1)));
    assert_eq!(row["command_kind"], "SessionOpen");
    assert_eq!(row["details"]["cause"], "failing_medium");
    assert_eq!(row["details"]["group"], false);
    assert_eq!(row["details"]["attempt_may_have_committed"], false);
    assert_eq!(row["details"].get("wrote"), None);
    assert_eq!(row["details"]["suppressed"], "0");
    let counters = rows
        .iter()
        .rev()
        .find(|row| row["kind"] == "counters")
        .expect("the counts of the interval");
    assert_eq!(
        counters["details"]["counts"]["store_result_undecided_suppressed"], "2",
        "both opens of the group counted"
    );
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

/// A store, an ops-level event file and the commands of the tests of
/// undecided records below.
struct Undecided {
    dir: PathBuf,
    store: StoreBackend,
    events: Events,
    path: PathBuf,
    cancel: Arc<AtomicBool>,
    state: BusinessState,
    grant: (StoreIncarnation, mqttiumd_contract::ids::RunEpoch),
}

impl Undecided {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-undecided-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&dir).unwrap();
        let (store, boot) = bootstrap(&dir.join("store.sqlite")).unwrap();
        let path = dir.join("events.jsonl");
        let events = Events::open_at(&path, crate::events::Level::Ops).unwrap();
        Self {
            dir,
            store,
            events,
            path,
            cancel: Arc::new(AtomicBool::new(false)),
            state: BusinessState::default(),
            grant: (boot.grant.incarnation(), boot.grant.epoch()),
        }
    }

    fn operation(&self, n: u64) -> OperationId {
        OperationId::new(
            self.grant.0,
            self.grant.1,
            LogicalOwnerId::new(0),
            mqttiumd_contract::ids::OperationSeq::new(n),
        )
    }

    fn request(&self, n: u64, effect: Effect) -> ControlRequest {
        let id = EffectId {
            epoch: self.grant.1,
            owner: LogicalOwnerId::new(0),
            sequence: EffectSeq::new(n),
        };
        ControlRequest::Lifecycle(
            OwnedEffect::new(id, effect),
            crate::writer::ReplyPermit::none(),
        )
    }

    fn open(&self, n: u64) -> ControlRequest {
        use mqttiumd_contract::command::{Command, FrozenRecipe};
        use mqttiumd_contract::session::SessionLifecycle;
        let client = format!("client-{n}");
        let command = Command {
            recipe: FrozenRecipe::freeze(Recipe::SessionLifecycle(SessionLifecycle {
                operation: self.operation(n),
                action: SessionAction::OpenWillAt {
                    owner: None,
                    client_id: SharedBytes::copy_from(client.as_bytes(), MAX_CLIENT).unwrap(),
                    expected: None,
                    clean_start: true,
                    expiry: SessionExpiry::OnDisconnect,
                    now: 0,
                    will: None,
                },
            }))
            .unwrap(),
            payload: None,
            digest: None,
        };
        self.request(n, Effect::Persist { command })
    }

    fn resolve(&self, n: u64) -> ControlRequest {
        let operation = self.operation(n);
        self.request(100 + n, Effect::ResolveAndFence { operation })
    }

    fn answer(&mut self, request: ControlRequest, hooks: &Hooks) -> StoreReply {
        let response = control_response(
            &mut self.store,
            request,
            &self.events,
            hooks,
            &self.cancel,
            &mut self.state,
        );
        let ControlResponse::Lifecycle { reply, .. } = response else {
            panic!("a lifecycle answer");
        };
        reply
    }

    fn failing(&mut self, failing: bool) {
        let StoreBackend::Log(log) = &mut self.store else {
            panic!("the durable store");
        };
        log.set_durability(if failing {
            mqttiumd_store_api::Durability::Failing
        } else {
            mqttiumd_store_api::Durability::Available
        });
    }

    /// The `store_result_undecided` records and the `counters` record
    /// written last.
    fn records(&self) -> (Vec<serde_json::Value>, Option<serde_json::Value>) {
        self.events.flush_tallies().unwrap();
        assert!(!self.events.lost_records());
        assert!(!self.cancel.load(Ordering::Relaxed));
        let rows: Vec<serde_json::Value> = self
            .events
            .filed_for_test(&self.path)
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let counters = rows
            .iter()
            .rev()
            .find(|row| row["kind"] == "counters")
            .cloned();
        let undecided = rows
            .into_iter()
            .filter(|row| row["kind"] == "store_result_undecided")
            .collect();
        (undecided, counters)
    }
}

impl Drop for Undecided {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

const UNDECIDED: StoreReply =
    StoreReply::Outcome(mqttiumd_contract::outcome::StoreOutcome::PendingOrUnknown);

/// A resolution the store leaves undecided is recorded at the ops
/// level under the finite kind `Resolve`, bounded like every other
/// undecided answer: a storm of resolutions on a failing medium writes
/// one record and counts the others.
#[test]
fn an_undecided_resolution_is_recorded_under_its_own_bounded_kind() {
    let mut t = Undecided::new("resolve");
    let hooks = Hooks::default();
    t.failing(true);
    for n in 1..=3 {
        assert_eq!(t.answer(t.open(n), &hooks), UNDECIDED);
    }
    for n in 1..=3 {
        assert_eq!(t.answer(t.resolve(n), &hooks), UNDECIDED);
    }
    t.failing(false);
    let fenced = t.answer(t.resolve(1), &hooks);
    assert_eq!(
        fenced,
        StoreReply::Outcome(mqttiumd_contract::outcome::StoreOutcome::RejectedCertain(
            mqttiumd_contract::outcome::RejectReason::Fenced
        ))
    );
    let (rows, counters) = t.records();
    let resolve: Vec<&serde_json::Value> = rows
        .iter()
        .filter(|row| row["command_kind"] == "Resolve")
        .collect();
    assert_eq!(resolve.len(), 1, "the first resolution only: {rows:?}");
    let row = resolve[0];
    assert_eq!(row["operation"], operation(t.operation(1)));
    assert_eq!(row["details"]["cause"], "resolution_undecided");
    assert_eq!(row["details"]["attempt_may_have_committed"], true);
    assert_eq!(row["details"]["suppressed"], "0");
    let opens: Vec<&serde_json::Value> = rows
        .iter()
        .filter(|row| row["command_kind"] == "SessionOpen")
        .collect();
    assert_eq!(opens.len(), 1, "{rows:?}");
    assert_eq!(opens[0]["details"]["attempt_may_have_committed"], false);
    assert_eq!(
        counters.expect("the counts of the interval")["details"]["counts"]["store_result_undecided_suppressed"],
        "4",
        "two opens and two resolutions counted"
    );
}

/// A test hook that withholds a committed answer records that the
/// attempt may have committed: it did.
#[cfg(feature = "test-hooks")]
#[test]
fn a_withheld_answer_says_its_attempt_may_have_committed() {
    let mut t = Undecided::new("withheld");
    let hooks = Hooks {
        directory: Some(t.dir.clone()),
        pause: Vec::new(),
    };
    std::fs::write(t.dir.join("hold-session-open-result"), b"").unwrap();
    assert_eq!(t.answer(t.open(1), &hooks), UNDECIDED);
    assert_eq!(t.answer(t.resolve(1), &hooks), UNDECIDED);
    let (rows, _) = t.records();
    assert_eq!(rows.len(), 2, "{rows:?}");
    for (row, kind) in rows.iter().zip(["SessionOpen", "Resolve"]) {
        assert_eq!(row["command_kind"], kind);
        assert_eq!(row["operation"], operation(t.operation(1)));
        assert_eq!(row["details"]["cause"], "answer_withheld");
        assert_eq!(row["details"]["attempt_may_have_committed"], true);
    }
}

#[cfg(feature = "test-hooks")]
#[test]
fn retired_probe_respects_all_the_identities_a_page_reserves() {
    use mqttiumd_contract::ids::{
        LogicalOwnerId, OperationSeq, PublicationId, PublicationSeq, RunEpoch,
    };
    let recipe = Recipe::ReplayPage(mqttiumd_contract::replay_page::ReplayPage {
        operation: OperationId::new(
            StoreIncarnation::new(1),
            RunEpoch::new(2),
            LogicalOwnerId::new(0),
            OperationSeq::new(3),
        ),
        session: SessionId::new(1),
        session_revision: Revision::new(1),
        cutoff: Revision::new(1),
        change: 0,
        first_publication: PublicationId::new(
            StoreIncarnation::new(1),
            RunEpoch::new(2),
            LogicalOwnerId::new(0),
            PublicationSeq::new(1000),
        ),
        limit: 64,
        observed: MessageTime { logical: 1 },
    });
    assert_eq!(recipe_identity_highwater(&recipe).unwrap(), (1063, 0));
}

#[test]
fn bootstrap_retains_fixed_deadline_across_process_anchors_and_domain_change() {
    use crate::session_time::testing::FakeClock;
    use mqttiumd_contract::command::{Command, FrozenRecipe};
    use mqttiumd_contract::ids::OperationSeq;
    use mqttiumd_contract::outcome::{CommitFacts, StoreOutcome};
    use mqttiumd_contract::session::{SessionChange, SessionGuard, SessionLifecycle};
    const SECOND: u64 = 1_000_000_000;
    const CIVIL: u64 = 1_800_000_000 * SECOND;
    let path = std::env::temp_dir().join(format!(
        "mqttiumd-clock-bootstrap-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&path).unwrap();
    let db = path.join("store.sqlite");
    let reading = |domain, tick, civil| SessionClockReading {
        domain: [domain; 32],
        tick,
        civil: CIVIL + civil,
    };
    let clock = Arc::new(FakeClock::new(reading(1, 100, 0)));
    let (mut store, boot) = bootstrap_with_clock(&db, clock.clone()).unwrap();
    assert_eq!(boot.clock_anchor.logical, 0);
    assert_eq!(
        store.snapshot().unwrap().session_clock,
        Some(boot.clock_anchor)
    );
    let operation = |sequence| {
        OperationId::new(
            boot.grant.incarnation(),
            boot.grant.epoch(),
            LogicalOwnerId::new(0),
            OperationSeq::new(sequence),
        )
    };
    let apply = |store: &mut StoreBackend, sequence, action| {
        store
            .apply(&Command {
                recipe: FrozenRecipe::freeze(Recipe::SessionLifecycle(SessionLifecycle {
                    operation: operation(sequence),
                    action,
                }))
                .unwrap(),
                payload: None,
                digest: None,
            })
            .reply()
    };
    let open = operation(1);
    let reply = apply(
        &mut store,
        1,
        SessionAction::OpenAt {
            client_id: SharedBytes::copy_from(b"fixed-deadline", MAX_CLIENT).unwrap(),
            expected: None,
            clean_start: false,
            expiry: SessionExpiry::After(10),
            now: 0,
        },
    );
    let StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
        SessionChange::Opened { session, .. },
    ))) = reply
    else {
        panic!("real finite Open commit: {reply:?}")
    };
    let guard = SessionGuard {
        session,
        opened_by: Some(open),
    };
    clock.set(reading(1, 100 + 2 * SECOND, 0));
    let reply = apply(
        &mut store,
        2,
        SessionAction::Detach {
            guard,
            expiry: SessionExpiry::After(10),
            observed_at: 2 * SECOND,
        },
    );
    let StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
        SessionChange::Detached { detached, .. },
    ))) = reply
    else {
        panic!("real Detach commit: {reply:?}")
    };
    assert_eq!(detached.deadline, Some(12 * SECOND));
    drop(store);
    for seconds in [4, 8] {
        // The civil clock says nothing here: the monotonic one is the same.
        clock.set(reading(1, 100 + seconds * SECOND, 50 * SECOND));
        let (store, boot) = bootstrap_with_clock(&db, clock.clone()).unwrap();
        assert_eq!(boot.clock_anchor.logical, seconds * SECOND);
        assert_eq!(
            store.snapshot().unwrap().sessions[&session].detached,
            Some(detached),
            "same-domain restart must not rearm the TTL"
        );
    }
    // The machine starts again: its tick says nothing, and its civil
    // clock three seconds more than at the anchor.
    clock.set(reading(2, 100 * SECOND, 53 * SECOND));
    let (store, boot) = bootstrap_with_clock(&db, clock.clone()).unwrap();
    assert_eq!(boot.clock_anchor.logical, 11 * SECOND);
    assert_eq!(
        store.snapshot().unwrap().sessions[&session].detached,
        Some(detached)
    );
    drop(store);
    clock.set(reading(2, 101 * SECOND, 0));
    let (store, boot) = bootstrap_with_clock(&db, clock).unwrap();
    assert_eq!(boot.clock_anchor.logical, 12 * SECOND);
    assert!(
        store.snapshot().unwrap().sessions.is_empty(),
        "exact deadline at startup must expire the durable offline occurrence"
    );
    drop(store);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn reserved_collection_and_lifecycle_progress_while_ordinary_replies_are_unread() {
    let path = std::env::temp_dir().join(format!(
        "mqttiumd-control-lane-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&path).unwrap();
    let db = path.join("store.sqlite");
    let events = Events::open(&path.join("events.jsonl")).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let mut writer = Writer::spawn(db.clone(), events, Hooks::default(), cancel.clone()).unwrap();
    let boot = writer
        .boot
        .recv_timeout(Duration::from_secs(3))
        .unwrap()
        .unwrap();
    let origin = ReceiptOrigin {
        incarnation: boot.grant.incarnation(),
        epoch: boot.grant.epoch(),
        owner: LogicalOwnerId::new(0),
    };
    // Exactly 64 ordinary reply slots are left unread. The 65th command
    // still has a real durable session effect, so an independent snapshot
    // establishes the worker reached the blocked reply, rather than merely
    // assuming it did from elapsed time.
    for request in 1..=65 {
        writer
            .sender
            .send(Request::Session {
                request,
                client: SharedBytes::copy_from(format!("lane-{request}").as_bytes(), MAX_CLIENT)
                    .unwrap(),
            })
            .unwrap();
    }
    // 65 durable commits: a loaded runner may take seconds. The wait
    // ends as soon as they are visible.
    let deadline = Instant::now() + Duration::from_secs(30);
    while mqttiumd_store_volatile::LogStore::inspect(&db)
        .unwrap()
        .sessions
        .len()
        != 65
        && Instant::now() < deadline
    {
        thread::sleep(Duration::from_millis(10));
    }
    let established = mqttiumd_store_volatile::LogStore::inspect(&db)
        .unwrap()
        .sessions
        .len()
        == 65;
    let collection = ReceiptCollection {
        closure: ReceiptClosure::empty(origin),
        limit: 128,
    };
    let effect = EffectId {
        epoch: origin.epoch,
        owner: origin.owner,
        sequence: EffectSeq::new(1),
    };
    writer
        .control_sender
        .send(ControlRequest::Collect {
            effect,
            collection,
            permit: crate::writer::ReplyPermit::none(),
        })
        .unwrap();
    let reply = writer.control_receiver.recv_timeout(Duration::from_secs(2));
    let clock_reading = boot.clock.host().read().unwrap();
    writer
        .control_sender
        .send(ControlRequest::ClockCheckpoint {
            expected: boot.clock_anchor,
            reading: clock_reading,
        })
        .unwrap();
    let checkpoint_reply = writer.control_receiver.recv_timeout(Duration::from_secs(2));
    let operation = OperationId::new(
        origin.incarnation,
        origin.epoch,
        origin.owner,
        mqttiumd_contract::ids::OperationSeq::new(1),
    );
    let lifecycle_effect = EffectId {
        sequence: EffectSeq::new(2),
        ..effect
    };
    let command = mqttiumd_contract::command::Command {
        recipe: mqttiumd_contract::command::FrozenRecipe::freeze(Recipe::SessionLifecycle(
            mqttiumd_contract::session::SessionLifecycle {
                operation,
                action: SessionAction::Open {
                    client_id: SharedBytes::copy_from(b"reserved-lifecycle", MAX_CLIENT).unwrap(),
                    expected: None,
                    clean_start: false,
                    expiry: SessionExpiry::OnDisconnect,
                },
            },
        ))
        .unwrap(),
        payload: None,
        digest: None,
    };
    writer
        .control_sender
        .send(ControlRequest::Lifecycle(
            OwnedEffect::new(lifecycle_effect, Effect::Persist { command }),
            crate::writer::ReplyPermit::none(),
        ))
        .unwrap();
    let lifecycle_reply = writer.control_receiver.recv_timeout(Duration::from_secs(2));
    let lifecycle_visible = mqttiumd_store_volatile::LogStore::inspect(&db)
        .unwrap()
        .sessions
        .len()
        == 66;
    let resolution_effect = EffectId {
        sequence: EffectSeq::new(3),
        ..effect
    };
    writer
        .control_sender
        .send(ControlRequest::Lifecycle(
            OwnedEffect::new(resolution_effect, Effect::ResolveAndFence { operation }),
            crate::writer::ReplyPermit::none(),
        ))
        .unwrap();
    let resolution_reply = writer.control_receiver.recv_timeout(Duration::from_secs(2));
    let session = mqttiumd_store_volatile::LogStore::inspect(&db)
        .unwrap()
        .sessions
        .into_iter()
        .find(|(_, value)| value.client_id == b"reserved-lifecycle")
        .map(|(id, _)| id);
    let close_operation = OperationId::new(
        origin.incarnation,
        origin.epoch,
        origin.owner,
        mqttiumd_contract::ids::OperationSeq::new(2),
    );
    let close_effect = EffectId {
        sequence: EffectSeq::new(4),
        ..effect
    };
    let close_reply = session.map(|session| {
        let recipe = Recipe::SessionLifecycle(mqttiumd_contract::session::SessionLifecycle {
            operation: close_operation,
            action: SessionAction::Close {
                guard: mqttiumd_contract::session::SessionGuard {
                    session,
                    opened_by: Some(operation),
                },
                reason: mqttiumd_contract::session::SessionEndReason::Disconnect,
            },
        });
        writer
            .control_sender
            .send(ControlRequest::Lifecycle(
                OwnedEffect::new(
                    close_effect,
                    Effect::Persist {
                        command: mqttiumd_contract::command::Command {
                            recipe: mqttiumd_contract::command::FrozenRecipe::freeze(recipe)
                                .unwrap(),
                            payload: None,
                            digest: None,
                        },
                    },
                ),
                crate::writer::ReplyPermit::none(),
            ))
            .unwrap();
        writer.control_receiver.recv_timeout(Duration::from_secs(2))
    });
    let close_visible = mqttiumd_store_volatile::LogStore::inspect(&db)
        .unwrap()
        .sessions
        .len()
        == 65;
    // Cleanup before asserting: even the original blocked implementation
    // must release its writer and terminate when the semantic test fails.
    cancel.store(true, Ordering::Relaxed);
    while writer.receiver.try_recv().is_ok() {}
    writer.sender.send(Request::Stop).unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    while !writer.is_finished() && Instant::now() < deadline {
        while writer.receiver.try_recv().is_ok() {}
        while writer.control_receiver.try_recv().is_ok() {}
        thread::sleep(Duration::from_millis(1));
    }
    writer.join_finished().unwrap();
    let _ = std::fs::remove_dir_all(path);
    assert!(
        established,
        "all65 ordinary commands actually completed while their replies stayed unread"
    );
    assert!(
        matches!(reply,Ok(ControlResponse::Collected { effect:e,collection:c,result:Ok(ReceiptCollectionReply::Applied { removed:0,.. }), .. }) if e==effect && c==collection),
        "reserved maintenance must reply even when the ordinary result lane is demonstrably full"
    );
    assert!(
        matches!(checkpoint_reply, Ok(ControlResponse::ClockCheckpoint { expected, reading, result: Ok(anchor) })
                if expected == boot.clock_anchor && reading == clock_reading && anchor.reading == clock_reading),
        "one correlated clock checkpoint must progress despite a full ordinary reply lane"
    );
    assert!(
        lifecycle_visible,
        "reserved lifecycle command must actually commit"
    );
    assert!(
        matches!(lifecycle_reply,
            Ok(ControlResponse::Lifecycle { effect, operation: returned, reply: StoreReply::Outcome(
                mqttiumd_contract::outcome::StoreOutcome::Committed(mqttiumd_contract::outcome::CommitFacts::SessionLifecycle(
                    mqttiumd_contract::session::SessionChange::Opened { expiry: SessionExpiry::OnDisconnect, .. }
                ))
            ), .. }) if effect == lifecycle_effect && returned == operation
        ),
        "reserved lifecycle must correlate its committed result while all ordinary results remain unread"
    );
    assert!(
        matches!(resolution_reply,
            Ok(ControlResponse::Lifecycle {effect, operation: returned, reply: StoreReply::Outcome(
                mqttiumd_contract::outcome::StoreOutcome::Committed(_)), ..})
                if effect == resolution_effect && returned == operation),
        "same-operation resolution must progress in the reserved lane"
    );
    assert!(
        close_visible,
        "known close must reclaim its durable session under ordinary reply saturation"
    );
    assert!(
        matches!(close_reply,
            Some(Ok(ControlResponse::Lifecycle {effect, operation: returned, reply: StoreReply::Outcome(
                mqttiumd_contract::outcome::StoreOutcome::Committed(mqttiumd_contract::outcome::CommitFacts::SessionLifecycle(
                    mqttiumd_contract::session::SessionChange::Closed { .. }))), .. }))
                if effect == close_effect && returned == close_operation),
        "reserved close must return its own committed result"
    );
}
/// The reserved lane does not wait for the business lane: control
/// requests queued while an ordinary command commits are all answered
/// before the worker serves the next ordinary command.
#[cfg(feature = "test-hooks")]
#[test]
fn queued_control_requests_are_answered_before_the_next_ordinary_command() {
    let path = std::env::temp_dir().join(format!(
        "mqttiumd-control-drain-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let directory = path.join("hooks");
    std::fs::create_dir_all(&directory).unwrap();
    std::fs::write(directory.join("hold-ordinary"), b"").unwrap();
    let events = Events::open(&path.join("events.jsonl")).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let hooks = Hooks {
        directory: Some(directory.clone()),
        pause: Vec::new(),
    };
    let mut writer =
        Writer::spawn(path.join("store.sqlite"), events, hooks, cancel.clone()).unwrap();
    writer
        .boot
        .recv_timeout(Duration::from_secs(3))
        .unwrap()
        .unwrap();
    let session = |request: u64| Request::Session {
        request,
        client: SharedBytes::copy_from(format!("ordinary-{request}").as_bytes(), MAX_CLIENT)
            .unwrap(),
    };
    // The first ordinary command is held before it commits.
    writer.sender.send(session(1)).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while !directory.join("held-ordinary").exists() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(1));
    }
    let held = directory.join("held-ordinary").exists();
    // Three control requests and a second ordinary command wait behind it.
    for connection in 1..=3 {
        writer
            .control_sender
            .send(ControlRequest::WillBarrier {
                connection: ConnectionGeneration::new(connection),
                client: SharedBytes::copy_from(
                    format!("client-{connection}").as_bytes(),
                    MAX_CLIENT,
                )
                .unwrap(),
            })
            .unwrap();
    }
    writer.sender.send(session(2)).unwrap();
    // The first command commits; the second is held in its turn.
    std::fs::write(directory.join("release-ordinary"), b"").unwrap();
    let mut answered = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while answered.len() < 3 && Instant::now() < deadline {
        if let Ok(ControlResponse::WillBarrier { connection, .. }) = writer
            .control_receiver
            .recv_timeout(Duration::from_millis(50))
        {
            answered.push(connection.get());
        }
    }
    // Cleanup before asserting: the worker is released either way.
    let _ = std::fs::remove_file(directory.join("hold-ordinary"));
    cancel.store(true, Ordering::Relaxed);
    writer.sender.send(Request::Stop).unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    while !writer.is_finished() && Instant::now() < deadline {
        while writer.receiver.try_recv().is_ok() {}
        while writer.control_receiver.try_recv().is_ok() {}
        thread::sleep(Duration::from_millis(1));
    }
    writer.join_finished().unwrap();
    let _ = std::fs::remove_dir_all(path);
    assert!(held, "the first ordinary command was never held");
    assert_eq!(
        answered,
        vec![1, 2, 3],
        "control requests queued during an ordinary commit waited for the next one"
    );
}
#[test]
fn collection_observation_reports_actual_absolute_frontier_after_reordered_request() {
    use mqttiumd_contract::ids::OperationSeq;
    let path = std::env::temp_dir().join(format!(
        "mqttiumd-absolute-closure-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&path).unwrap();
    let events = Events::open(&path.join("events.jsonl")).unwrap();
    let (mut store, boot) = bootstrap(&path.join("store.sqlite")).unwrap();
    let origin = ReceiptOrigin {
        incarnation: boot.grant.incarnation(),
        epoch: boot.grant.epoch(),
        owner: LogicalOwnerId::new(0),
    };
    let empty = ReceiptClosure::empty(origin);
    assert!(matches!(
        store.collect_receipts(ReceiptCollection {
            closure: empty,
            limit: 128
        }),
        Ok(ReceiptCollectionReply::Applied { .. })
    ));
    for sequence in 1..=64 {
        let _ = store.resolve_and_fence(OperationId::new(
            origin.incarnation,
            origin.epoch,
            origin.owner,
            OperationSeq::new(sequence),
        ));
    }
    let closed = ReceiptClosure {
        through: OperationSeq::new(64),
        ..empty
    };
    assert!(matches!(
        store.collect_receipts(ReceiptCollection {
            closure: closed,
            limit: 128
        }),
        Ok(ReceiptCollectionReply::Applied { .. })
    ));
    let request = ReceiptCollection {
        closure: ReceiptClosure {
            through: OperationSeq::new(32),
            ..empty
        },
        limit: 128,
    };
    let effect = EffectId {
        epoch: origin.epoch,
        owner: origin.owner,
        sequence: EffectSeq::new(1),
    };
    let response = control_response(
        &mut store,
        ControlRequest::Collect {
            effect,
            collection: request,
            permit: crate::writer::ReplyPermit::none(),
        },
        &events,
        &Hooks::default(),
        &Arc::new(AtomicBool::new(false)),
        &mut BusinessState::default(),
    );
    assert!(
        matches!(response,ControlResponse::Collected {result:Ok(ReceiptCollectionReply::Applied {closure,..}),..} if closure==closed)
    );
    let text = std::fs::read_to_string(path.join("events.jsonl")).unwrap();
    let event: serde_json::Value = serde_json::from_str(text.lines().last().unwrap()).unwrap();
    assert_eq!(event["details"]["through"], "32");
    assert_eq!(
        event["details"]["returned_through"], "64",
        "observation must preserve returned absolute knowledge rather than relabel the old request"
    );
    drop(store);
    let _ = std::fs::remove_dir_all(path);
}

/// A log store that stalls in a checkpoint it started by itself (its
/// image, written by the checkpoint worker, gone before the rename) is
/// reported once, at Ops level, with a reopen as the recovery, whatever
/// the number of writer passes. The write that reaches the threshold
/// starts the rotation; a later write installs the image (at the latest
/// the one at the cap of the second segment, which waits for it) and
/// the store stalls there, no caller seeing the checkpoint's error.
/// At the cap of the second segment the writer never waits for the
/// worker of the checkpoint image: held at a gate that does not open,
/// a write there is answered at once, unknown, and so is every later
/// one; the episode is reported once (`log_checkpoint_stalled`, nothing
/// for the operator to do); once the image is written, the next write
/// is committed.
#[cfg(feature = "test-hooks")]
#[test]
fn a_write_at_the_cap_is_answered_at_once_and_the_checkpoint_stall_reported_once() {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-log-cap-stall-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&dir).unwrap();
    let journal = dir.join("events.jsonl");
    let events = Events::open_at(&journal, crate::events::Level::Ops).unwrap();
    let mut log = mqttiumd_store_volatile::LogStore::open_or_create(
        &dir.join("store.sqlite"),
        StoreIncarnation::new(1),
        limits(STORED_BYTES),
        None,
        false,
    )
    .unwrap();
    // Bounded, so that no run can hang on it: far past every bound
    // below. Dropping the sender opens it for every worker.
    let (open, gate) = std::sync::mpsc::channel::<()>();
    let gate = std::sync::Mutex::new(gate);
    log.set_image_gate(Some(Arc::new(move || {
        let _ = gate.lock().unwrap().recv_timeout(
            mqttiumd_store_volatile::log::CAP_WORKER_WAIT * 4 + Duration::from_secs(10),
        );
    })));
    log.set_checkpoint_bytes(0);
    let mut store = StoreBackend::Log(log);
    let create = |store: &mut StoreBackend, n: u8| {
        let started = Instant::now();
        let done = store
            .admin(mqttiumd_store_api::AdminCommand::CreateSession {
                client_id: vec![b'c', n],
            })
            .is_ok();
        (done, started.elapsed())
    };
    // The write that reaches the threshold starts the rotation.
    assert!(create(&mut store, 0).0);
    let mut refused = 0;
    for n in 1..40u8 {
        let (done, took) = create(&mut store, n);
        assert!(
            took < mqttiumd_store_volatile::log::CAP_WORKER_WAIT + Duration::from_secs(1),
            "write {n} waited {took:?} for the worker"
        );
        refused += u32::from(!done);
        assert!(store.maybe_snapshot(&events, false, Instant::now()).is_ok());
        if refused == 3 {
            break;
        }
    }
    assert_eq!(refused, 3, "writes at the cap are refused");
    let rows: Vec<serde_json::Value> = events
        .filed_for_test(&journal)
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .filter(|row: &serde_json::Value| row["kind"] == "log_checkpoint_stalled")
        .collect();
    assert_eq!(rows.len(), 1, "reported once: {rows:?}");
    assert_eq!(
        rows[0]["details"],
        json!({"cause":"image_write_pending","recovery":"automatic"})
    );
    drop(open);
    let deadline = Instant::now() + Duration::from_secs(30);
    while matches!(&store, StoreBackend::Log(log) if log.image_in_progress()) {
        assert!(Instant::now() < deadline, "the worker ends");
        std::thread::sleep(Duration::from_millis(2));
    }
    assert!(
        create(&mut store, 99).0,
        "committed once the image is written"
    );
    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Two episodes of writes refused at the cap, each ended by the join of
/// its worker, with no pass of the writer's report in between: the next
/// pass (the last one, before a Stop) reports each, once. The first
/// episode's notice is not lost when its worker is joined before the
/// report is read.
#[cfg(feature = "test-hooks")]
#[test]
fn two_episodes_at_the_cap_are_reported_twice_even_when_joined_before_the_report() {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-log-cap-episodes-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&dir).unwrap();
    let journal = dir.join("events.jsonl");
    let events = Events::open_at(&journal, crate::events::Level::Ops).unwrap();
    let mut log = mqttiumd_store_volatile::LogStore::open_or_create(
        &dir.join("store.sqlite"),
        StoreIncarnation::new(1),
        limits(STORED_BYTES),
        None,
        false,
    )
    .unwrap();
    // One permit per worker; bounded, so that no run can hang on it.
    let (permit, permits) = std::sync::mpsc::channel::<()>();
    let permits = std::sync::Mutex::new(permits);
    log.set_image_gate(Some(Arc::new(move || {
        let _ = permits
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(30));
    })));
    log.set_checkpoint_bytes(0);
    let mut store = StoreBackend::Log(log);
    let mut n = 0u8;
    let mut create = |store: &mut StoreBackend| {
        n += 1;
        store
            .admin(mqttiumd_store_api::AdminCommand::CreateSession {
                client_id: vec![b'e', n],
            })
            .is_ok()
    };
    let in_progress =
        |store: &StoreBackend| matches!(store, StoreBackend::Log(log) if log.image_in_progress());
    let refuse_once = |store: &mut StoreBackend,
                       create: &mut dyn FnMut(&mut StoreBackend) -> bool| {
        for _ in 0..40 {
            if !create(store) {
                return;
            }
        }
        panic!("no write was refused at the cap");
    };
    // The write that reaches the threshold starts the first rotation.
    assert!(create(&mut store));
    refuse_once(&mut store, &mut create);
    // The worker is released and joined by the next write, which ends
    // the episode; the promoted segment starts the second rotation.
    permit.send(()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    while in_progress(&store) {
        assert!(Instant::now() < deadline, "the worker ends");
        std::thread::sleep(Duration::from_millis(2));
    }
    assert!(
        create(&mut store),
        "committed once the first image is written"
    );
    refuse_once(&mut store, &mut create);
    // One pass of the writer's report, as before a Stop: both episodes.
    assert!(store.maybe_snapshot(&events, false, Instant::now()).is_ok());
    let rows = events
        .filed_for_test(&journal)
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .filter(|row| row["kind"] == "log_checkpoint_stalled")
        .count();
    assert_eq!(rows, 2, "one report per episode");
    drop(permit);
    while in_progress(&store) {
        assert!(
            Instant::now() < deadline + Duration::from_secs(30),
            "the worker ends"
        );
        std::thread::sleep(Duration::from_millis(2));
    }
    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A log store whose image installation fails as long as `failing`
/// holds, its checkpoint size zero, with a session clock anchored; and
/// a journal at the ops level.
#[cfg(feature = "test-hooks")]
fn failing_image_store(
    name: &str,
    failing: Arc<AtomicBool>,
) -> (
    PathBuf,
    PathBuf,
    Events,
    StoreBackend,
    mqttiumd_store_api::SessionClockAnchor,
) {
    use mqttiumd_store_volatile::log::StorePoint;
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-log-{name}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&dir).unwrap();
    let journal = dir.join("events.jsonl");
    let events = Events::open_at(&journal, crate::events::Level::Ops).unwrap();
    let mut log = mqttiumd_store_volatile::LogStore::open_or_create(
        &dir.join("store.sqlite"),
        StoreIncarnation::new(1),
        limits(STORED_BYTES),
        None,
        false,
    )
    .unwrap();
    let anchor = log
        .checkpoint_session_clock(None, clock_reading(1))
        .unwrap();
    log.set_store_hook(Some(Box::new(move |point| {
        let written = matches!(point, StorePoint::ChangesDue | StorePoint::ImageWritten);
        if written && failing.load(Ordering::SeqCst) {
            Err(std::io::Error::other("injected image failure"))
        } else {
            Ok(())
        }
    })));
    log.set_checkpoint_bytes(0);
    (dir, journal, events, StoreBackend::Log(log), anchor)
}

#[cfg(feature = "test-hooks")]
fn clock_reading(tick: u64) -> SessionClockReading {
    SessionClockReading {
        domain: [0x5c; 32],
        tick,
        civil: 0,
    }
}

#[cfg(feature = "test-hooks")]
fn journal_rows(events: &Events, journal: &Path) -> Vec<serde_json::Value> {
    events
        .filed_for_test(journal)
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

/// A failure of the image at the cap, whose retry succeeds: the clock
/// checkpoints met meanwhile are deferred, never failed (the
/// coordinator would not stop), one completes once the image is
/// installed, the failure is reported with its cause and the recovery
/// once; no episode is reported as recovering by itself while the
/// failure is its cause: the retry's image, held at a gate while writes
/// reach the cap, refuses them unreported. Independent of the speed of
/// the medium: no write meets an image the test does not hold (an
/// image slower than a turn of the loop is a true stall, reported, and
/// a first image slower than the failure would never meet it), and the
/// failure ends when the retry is held, not after a time.
#[cfg(feature = "test-hooks")]
#[test]
fn a_transient_image_failure_at_the_cap_defers_maintenance_and_is_recovered() {
    let failing = Arc::new(AtomicBool::new(true));
    let (dir, journal, events, mut store, mut anchor) =
        failing_image_store("cap-transient", Arc::clone(&failing));
    // Bounded, so that no run can hang on it.
    let hold = Arc::new(AtomicBool::new(false));
    if let StoreBackend::Log(log) = &mut store {
        let hold = Arc::clone(&hold);
        log.set_image_gate(Some(Arc::new(move || {
            let deadline = Instant::now() + Duration::from_secs(30);
            while hold.load(Ordering::SeqCst) && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(2));
            }
        })));
    }
    let in_progress =
        |store: &StoreBackend| matches!(store, StoreBackend::Log(log) if log.image_in_progress());
    let cap_stalls = |store: &StoreBackend| match store {
        StoreBackend::Log(log) => log.checkpoint_stats().cap_stalls,
        _ => 0,
    };
    // Every write but those meant to meet the held retry waits for the
    // image in progress, if any, to be written.
    let settle = |store: &StoreBackend, hold: &AtomicBool| {
        let deadline = Instant::now() + Duration::from_secs(30);
        while in_progress(store) && !hold.load(Ordering::SeqCst) {
            assert!(Instant::now() < deadline, "the image is written");
            std::thread::sleep(Duration::from_millis(2));
        }
    };
    let cancel = Arc::new(AtomicBool::new(false));
    let mut state = BusinessState::default();
    let (mut tick, mut n, mut completed_after) = (2u64, 0u8, false);
    let (mut deferred, mut held_passes) = (0u32, 0u32);
    // A guard against a hang only: a commit can wait seconds for a
    // loaded medium.
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        assert!(Instant::now() < deadline, "the clock checkpoint completes");
        if hold.load(Ordering::SeqCst) && cap_stalls(&store) > 0 {
            // Writes met the held retry: a few passes of the report,
            // then the failure ends and the retry is let go.
            held_passes += 1;
            if held_passes > 3 {
                failing.store(false, Ordering::SeqCst);
                hold.store(false, Ordering::SeqCst);
            }
        }
        settle(&store, &hold);
        n = n.wrapping_add(1);
        let _ = store.admin(mqttiumd_store_api::AdminCommand::CreateSession {
            client_id: vec![b't', n],
        });
        settle(&store, &hold);
        let reply = control_response(
            &mut store,
            ControlRequest::ClockCheckpoint {
                expected: anchor,
                reading: clock_reading(tick),
            },
            &events,
            &Hooks::default(),
            &cancel,
            &mut state,
        );
        tick += 1;
        match reply {
            ControlResponse::ClockCheckpoint {
                result: Ok(next), ..
            } => {
                anchor = next;
                completed_after |= !failing.load(Ordering::SeqCst);
            }
            ControlResponse::ClockCheckpoint { result: Err(e), .. } => {
                panic!("a clock checkpoint failed at the cap: {e:?}")
            }
            ControlResponse::ClockCheckpointDeferred { .. } => deferred += 1,
            _ => {}
        }
        assert!(store.maybe_snapshot(&events, false, Instant::now()).is_ok());
        let rows = journal_rows(&events, &journal);
        if failing.load(Ordering::SeqCst)
            && rows.iter().any(|r| r["kind"] == "log_checkpoint_failed")
        {
            // The failure is reported: its retry, a second later, is held.
            hold.store(true, Ordering::SeqCst);
        }
        if completed_after && rows.iter().any(|r| r["kind"] == "log_checkpoint_saved") {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let rows = journal_rows(&events, &journal);
    let count = |kind: &str| rows.iter().filter(|row| row["kind"] == kind).count();
    assert!(deferred >= 1, "a clock checkpoint at the cap is deferred");
    assert!(
        cap_stalls(&store) >= 1,
        "writes at the cap met the retry's image being written"
    );
    assert!(count("log_checkpoint_failed") >= 1, "the failure reported");
    assert!(
        rows.iter()
            .filter(|row| row["kind"] == "log_checkpoint_failed")
            .all(|row| row["details"]["cause"] == "Io"),
        "the failure reported with its cause: {rows:?}"
    );
    assert_eq!(
        count("log_checkpoint_saved"),
        1,
        "the recovery reported once"
    );
    assert_eq!(
        rows.iter()
            .find(|row| row["kind"] == "log_checkpoint_saved")
            .map(|row| row["details"].clone()),
        Some(json!({"forced": false}))
    );
    assert_eq!(count("log_checkpoint_stalled"), 0, "{rows:?}");
    assert_eq!(store.snapshot_due(), None, "no deadline once recovered");
    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A failure of the image lasting minutes, on the writer's clock: the
/// writer has no deadline before the run, then the refusal at the cap
/// is reported at its entry (0) and every 30 s with the elapsed time,
/// the writer's deadline is each report's instant, and a clock
/// checkpoint at the cap is deferred, never failed.
#[cfg(feature = "test-hooks")]
#[test]
fn a_lasting_image_failure_at_the_cap_is_reported_every_thirty_seconds() {
    let failing = Arc::new(AtomicBool::new(true));
    let (dir, journal, events, mut store, anchor) =
        failing_image_store("cap-lasting", Arc::clone(&failing));
    assert_eq!(store.snapshot_due(), None, "no wake-up without a run");
    let cancel = Arc::new(AtomicBool::new(false));
    let mut state = BusinessState::default();
    // Writes until one is refused at the cap behind a failed image.
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut n = 0u8;
    loop {
        assert!(
            Instant::now() < deadline,
            "a write refused behind a failed image"
        );
        n = n.wrapping_add(1);
        let refused = store
            .admin(mqttiumd_store_api::AdminCommand::CreateSession {
                client_id: vec![b'l', n],
            })
            .is_err();
        let failed = journal_rows(&events, &journal)
            .iter()
            .any(|row| row["kind"] == "log_checkpoint_failed");
        if refused && failed {
            break;
        }
        assert!(store.maybe_snapshot(&events, false, Instant::now()).is_ok());
        std::thread::sleep(Duration::from_millis(20));
    }
    let reply = control_response(
        &mut store,
        ControlRequest::ClockCheckpoint {
            expected: anchor,
            reading: clock_reading(2),
        },
        &events,
        &Hooks::default(),
        &cancel,
        &mut state,
    );
    assert!(
        matches!(reply, ControlResponse::ClockCheckpointDeferred { .. }),
        "a clock checkpoint at the cap behind a failed image is not deferred"
    );
    let refusals = |rows: &[serde_json::Value]| -> Vec<u64> {
        rows.iter()
            .filter(|row| row["kind"] == "log_checkpoint_failed")
            .filter_map(|row| row["details"]["refusing_since_ms"].as_u64())
            .collect()
    };
    assert!(store.maybe_snapshot(&events, false, Instant::now()).is_ok());
    assert_eq!(
        refusals(&journal_rows(&events, &journal)),
        [0],
        "the entry is reported"
    );
    // The entry's report set the next one 30 s later.
    let first = store.snapshot_due().expect("a deadline while refusing");
    for k in 1..=10u64 {
        let at = first + Duration::from_secs(30 * (k - 1));
        assert_eq!(store.snapshot_due(), Some(at), "the writer's deadline");
        assert!(
            store
                .maybe_snapshot(&events, false, at - Duration::from_millis(1))
                .is_ok()
        );
        assert_eq!(
            refusals(&journal_rows(&events, &journal)).len(),
            k as usize,
            "early"
        );
        assert!(store.maybe_snapshot(&events, false, at).is_ok());
        assert_eq!(
            refusals(&journal_rows(&events, &journal)).last(),
            Some(&(30_000 * k)),
            "report {k}"
        );
    }
    assert_eq!(
        journal_rows(&events, &journal)
            .iter()
            .filter(|row| row["kind"] == "log_checkpoint_stalled")
            .count(),
        0
    );
    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "test-hooks")]
#[test]
fn a_stalled_log_store_is_reported_once_with_reopen_as_the_recovery() {
    use mqttiumd_store_volatile::log::StorePoint;
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-log-stall-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&dir).unwrap();
    let journal = dir.join("events.jsonl");
    let events = Events::open_at(&journal, crate::events::Level::Ops).unwrap();
    let path = dir.join("store.sqlite");
    let mut log = mqttiumd_store_volatile::LogStore::open_or_create(
        &path,
        StoreIncarnation::new(1),
        limits(STORED_BYTES),
        None,
        false,
    )
    .unwrap();
    // The image is written in the store's temporary directory.
    let scanned = dir.join("store.sqlite.mqttiumd-tmp");
    log.set_store_hook(Some(Box::new(move |point| {
        if point == StorePoint::ChangesDue {
            return Err(std::io::Error::other("an image"));
        }
        if point == StorePoint::CheckpointRenaming {
            for entry in std::fs::read_dir(&scanned)? {
                let entry = entry?;
                let name = entry.file_name().to_string_lossy().into_owned();
                if name.starts_with("snapshot.") && name.ends_with(".tmp") {
                    std::fs::remove_file(entry.path())?;
                }
            }
        }
        Ok(())
    })));
    log.set_checkpoint_bytes(0);
    let mut store = StoreBackend::Log(log);
    assert!(store.maybe_snapshot(&events, false, Instant::now()).is_ok());
    // The write that reaches the threshold is acknowledged; the
    // checkpoint it starts stalls the store and returns no error.
    assert!(
        store
            .admin(mqttiumd_store_api::AdminCommand::CreateSession {
                client_id: b"stalls".to_vec(),
            })
            .is_ok()
    );
    let stalled =
        |store: &StoreBackend| matches!(store, StoreBackend::Log(log) if log.is_stalled());
    // A write at the cap is refused at once while the worker writes the
    // image; the first one after it ended installs the image.
    let busy =
        |store: &StoreBackend| matches!(store, StoreBackend::Log(log) if log.image_in_progress());
    let deadline = Instant::now() + Duration::from_secs(60);
    for n in 0..4u8 {
        if stalled(&store) {
            break;
        }
        while busy(&store) {
            assert!(Instant::now() < deadline, "the worker ends");
            std::thread::sleep(Duration::from_millis(2));
        }
        let _ = store.admin(mqttiumd_store_api::AdminCommand::CreateSession {
            client_id: vec![b'w', n],
        });
    }
    assert!(
        stalled(&store),
        "a later write installed the image and stalled"
    );
    for _ in 0..3 {
        assert!(store.maybe_snapshot(&events, false, Instant::now()).is_ok());
    }
    assert!(store.maybe_snapshot(&events, true, Instant::now()).is_err());
    let rows: Vec<serde_json::Value> = events
        .filed_for_test(&journal)
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .filter(|row: &serde_json::Value| row["kind"] == "log_store_stalled")
        .collect();
    assert_eq!(rows.len(), 1, "reported once: {rows:?}");
    assert_eq!(
        rows[0]["details"],
        json!({"cause":"checkpoint_rename_undetermined","recovery":"reopen"})
    );
    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A periodic snapshot that fails after longer than its interval: the
/// store stays dirty, and the next attempt is owed a full interval
/// after that failure, not at once. The direct store (the
/// coordinator's pass instant) and the threaded writer (its reading
/// before the store call) both name the instant the attempt began.
#[test]
fn a_slow_failed_snapshot_owes_the_next_a_full_interval_after_it() {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-slow-snapshot-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&dir).unwrap();
    let events = Events::open(&dir.join("events.jsonl")).unwrap();
    let interval = Duration::from_secs(1);
    // No snapshot target: every save fails.
    let handle = mqttiumd_store_volatile::VolatileHandle::in_memory(
        StoreIncarnation::new(1),
        limits(STORED_BYTES),
        None,
    )
    .unwrap();
    let clock = crate::mono::Frozen::at(Instant::now());
    let mut store = StoreBackend::Volatile {
        handle,
        snapshot_interval: Some(interval),
        last_snapshot: clock.now() - interval,
        dirty: true,
    };
    for attempt in 1..=3 {
        let began = clock.now();
        assert!(
            store.snapshot_due().is_some_and(|due| due <= began),
            "attempt {attempt}: no snapshot owed"
        );
        // The store answers two intervals after the attempt began.
        clock.advance(2 * interval);
        assert!(
            store.maybe_snapshot(&events, false, began).is_err(),
            "attempt {attempt}: the save did not fail"
        );
        let failed = clock.now();
        assert_eq!(
            store.snapshot_due(),
            Some(failed + interval),
            "attempt {attempt}: the next is not owed a full interval after the failure"
        );
        assert!(
            store
                .maybe_snapshot(&events, false, failed + interval - Duration::from_nanos(1))
                .is_ok(),
            "attempt {attempt}: tried again before a full interval"
        );
        clock.advance(interval);
    }
    drop(clock);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn system_clock_provenance_is_true_only_for_host_clock_entries() {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-clock-provenance-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&dir).unwrap();
    let events = Events::open(&dir.join("events.jsonl")).unwrap();

    let stop = |mut writer: Writer, cancel: &AtomicBool| {
        cancel.store(true, Ordering::Release);
        let _ = writer.sender.send(Request::Stop);
        let deadline = Instant::now() + Duration::from_secs(3);
        while !writer.is_finished() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(1));
        }
        writer.join_finished().unwrap();
    };

    let cancel = Arc::new(AtomicBool::new(false));
    let host = Writer::spawn(
        dir.join("host.sqlite"),
        events.clone(),
        Hooks::default(),
        cancel.clone(),
    )
    .unwrap();
    let host_boot = host
        .boot
        .recv_timeout(Duration::from_secs(3))
        .unwrap()
        .unwrap();
    assert!(
        host_boot.system_clock,
        "Writer::spawn must prove host SystemClock provenance"
    );
    stop(host, &cancel);

    let cancel_custom = Arc::new(AtomicBool::new(false));
    let custom_clock: Arc<dyn SessionClock> = Arc::new(SystemClock::new().unwrap());
    let custom = Writer::spawn_with_clock(
        dir.join("custom.sqlite"),
        events.clone(),
        Hooks::default(),
        cancel_custom.clone(),
        custom_clock,
    )
    .unwrap();
    let custom_boot = custom
        .boot
        .recv_timeout(Duration::from_secs(3))
        .unwrap()
        .unwrap();
    assert!(
        !custom_boot.system_clock,
        "Writer::spawn_with_clock must treat caller-supplied clock as non-proven"
    );
    stop(custom, &cancel_custom);

    let cancel_direct = Arc::new(AtomicBool::new(false));
    let (_direct, direct_boot) = DirectWriter::open(
        &mqttiumd_store_api::progress::Progress::default(),
        dir.join("direct.sqlite"),
        events,
        Hooks::default(),
        cancel_direct,
        None,
        false,
        StorageMode::Durable,
        limits(STORED_BYTES).into(),
        ClockStart::DEFAULT,
    )
    .unwrap();
    assert!(
        direct_boot.system_clock,
        "DirectWriter::open must prove host SystemClock provenance"
    );

    let _ = std::fs::remove_dir_all(&dir);
}
