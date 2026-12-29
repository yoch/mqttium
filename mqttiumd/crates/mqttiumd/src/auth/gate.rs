//! Who may connect on a listener: the decision on a CONNECT's credentials,
//! as Mosquitto 2.1.4 takes it.
//!
//! Measured on Mosquitto 2.1.4 (the CONNECT fields read as `Credentials`
//! reads them: an empty User Name is none, an empty Password is none):
//! - without a password file on the listener, credentials are ignored and
//!   the client is admitted when anonymous access is allowed there (here:
//!   only while no listener verifies names; once one does, a User Name
//!   sent there is refused, see `claimed_name_is_principal`);
//! - with a password file, a CONNECT without a User Name is anonymous (a v5
//!   Password alone is ignored); a User Name without a Password is refused,
//!   anonymous access or not; a User Name with a Password is admitted only
//!   when the file verifies it;
//! - every refusal is the same answer (`REFUSAL`): it never tells an
//!   unknown user from a wrong password.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Arc;

// Loom's primitives under `cfg(all(loom, test))` (ADR 0072): a check's
// cancel flag is shared with the hashing workers.
use crate::sync::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use mqttiumd_contract::access::{AccessCheck, SharedAccess};
use mqttiumd_contract::ids::ConnectionGeneration;

use super::passwd::{self, PasswordFile};
use super::pool::{self, Job, Pool, Refused, ResultLane, SourceCounts, Verdict};
use super::room::{Bounds, Room};
use crate::codec::{Connect, Credentials};
use crate::security::PeerAuth;

/// The reason code of every credential refusal: MQTT 5 Not authorized
/// (0x87), MQTT 3.1.1 return code 5, as Mosquitto 2.1.4 answers.
pub const REFUSAL: u8 = 0x87;

/// The reason code of a CONNECT whose check cannot start in time: MQTT 5
/// Server busy (0x89), MQTT 3.1.1 return code 3 (Server unavailable).
pub const BUSY: u8 = 0x89;

/// Why a CONNECT is answered busy before its deadline, as the journal names
/// it (`connect_busy`): as many CONNECTs of its address wait for a place in
/// the pool as may.
pub const STAGE_SOURCE_WAIT_FULL: &str = "auth_source_wait_full";
/// As many CONNECTs, of every address, wait for a place as may.
pub const STAGE_QUEUE_WAIT_FULL: &str = "auth_queue_wait_full";
/// The pool takes no check at all, and holds none that would end a wait.
pub const STAGE_POOL_UNAVAILABLE: &str = "auth_pool_unavailable";
/// Its deadline came before its verdict, or was too near for a check.
pub const STAGE_CHECK_DEADLINE: &str = mqttiumd_core::connect_cutoff::CHECK_DEADLINE;

/// The authentication settings of one listener scope.
#[derive(Clone, Debug, Default)]
pub struct ListenerAuth {
    /// Credentials are part of the listener's profile: a listener of a
    /// `mosquitto.conf`. A broker started from its command line, and the
    /// pinned-certificate listener, do not offer them: a CONNECT that sets
    /// the User Name or Password Flag is refused as outside the profile
    /// (MQTT 5 0x83, MQTT 3.1.1 return code 4), as before.
    pub offered: bool,
    /// `allow_anonymous` as it applies to this listener.
    pub allow_anonymous: bool,
    /// `password_file` as it applies to this listener, read.
    pub passwords: Option<Arc<PasswordFile>>,
}

impl ListenerAuth {
    /// Whether this scope admits `principal` (`decide` read for a principal
    /// rather than a CONNECT): a listener that does not offer credentials
    /// admits only the anonymous principal; one that does admits it under
    /// `allow_anonymous`, and a user name when its password file has a line
    /// for it, or, without a password file, as a claimed name under
    /// `allow_anonymous` when `claimed` (`claimed_name_is_principal` of the
    /// broker's scopes).
    #[must_use]
    pub fn admits(&self, principal: Option<&[u8]>, claimed: bool) -> bool {
        let Some(name) = principal else {
            return !self.offered || self.allow_anonymous;
        };
        if !self.offered {
            return false;
        }
        match &self.passwords {
            Some(file) => std::str::from_utf8(name).is_ok_and(|name| file.contains(name)),
            None => self.allow_anonymous && claimed,
        }
    }

    /// Whether this scope verifies user names: it offers credentials and
    /// has a password file.
    #[must_use]
    pub fn verifies_names(&self) -> bool {
        self.offered && self.passwords.is_some()
    }

    /// The listener of a broker started from its command line: anonymous,
    /// no credentials offered.
    #[must_use]
    pub const fn native() -> Self {
        Self {
            offered: false,
            allow_anonymous: true,
            passwords: None,
        }
    }
}

/// What a CONNECT's credentials decide before any hash.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Decision {
    /// Admitted as this principal.
    Admit(PeerAuth),
    /// Refused with `REFUSAL`.
    Refuse,
    /// Credentials on a listener that does not offer them: refused as
    /// outside the profile.
    OutsideProfile,
    /// The password must be checked against the listener's file (off the
    /// coordinator).
    Check,
}

/// Whether a user name that no password file verified is the client's
/// principal (for the access rules, `%u` and session ownership), for a
/// broker of these `scopes`. The one place this choice is made.
///
/// Only when no listener verifies names: the claimed name is then the
/// principal, as in Mosquitto. As soon as one listener verifies names, a
/// CONNECT that carries a name where none can be verified is refused as a
/// credentials refusal (`decide`): an identity is never accepted where it
/// cannot be verified once the broker verifies identities, and never
/// silently downgraded to anonymous (Mosquitto takes the claim as the
/// user, its session and its rights included).
#[must_use]
pub fn claimed_name_is_principal(scopes: &[ListenerAuth]) -> bool {
    !scopes.iter().any(ListenerAuth::verifies_names)
}

/// The decision on `credentials` under `scope`; `claimed` is
/// `claimed_name_is_principal` of the broker's scopes.
#[must_use]
pub fn decide(scope: &ListenerAuth, claimed: bool, credentials: &Credentials) -> Decision {
    if !scope.offered {
        return if credentials.flagged {
            Decision::OutsideProfile
        } else {
            Decision::Admit(PeerAuth::Anonymous)
        };
    }
    let anonymous = || {
        if scope.allow_anonymous {
            Decision::Admit(PeerAuth::Anonymous)
        } else {
            Decision::Refuse
        }
    };
    match (
        &scope.passwords,
        &credentials.user_name,
        &credentials.password,
    ) {
        (None, Some(name), _) if claimed => match anonymous() {
            Decision::Admit(_) => admit(name),
            refused => refused,
        },
        // Another listener verifies names: a name sent where none can be
        // verified is refused, never taken as anonymous.
        (None, Some(_), _) => Decision::Refuse,
        (None, None, _) | (Some(_), None, _) => anonymous(),
        (Some(_), Some(_), None) => Decision::Refuse,
        (Some(_), Some(_), Some(_)) => Decision::Check,
    }
}

/// Admits the principal of a verified (or, per
/// `claimed_name_is_principal`, claimed) user name. A name longer than a
/// session owner may be (`MAX_SESSION_OWNER_BYTES`) is refused: it could
/// not own the session it opens.
fn admit(name: &str) -> Decision {
    mqttiumd_contract::packet::SharedBytes::copy_from(
        name.as_bytes(),
        mqttiumd_contract::session::MAX_SESSION_OWNER_BYTES,
    )
    .map_or(Decision::Refuse, |name| {
        Decision::Admit(PeerAuth::User(name))
    })
}

/// The decision once the listener's file has answered `verified`.
#[must_use]
pub fn after_check(credentials: &Credentials, verified: bool) -> Decision {
    match (&credentials.user_name, verified) {
        (Some(name), true) => admit(name),
        _ => Decision::Refuse,
    }
}

/// A test's step run after each verdict `AuthState::settle` pops, with
/// the count popped so far.
#[cfg(test)]
pub type VerdictPopSeam = Box<dyn FnMut(usize)>;

#[cfg(test)]
thread_local! {
    /// The step `AuthState::settle` runs after each verdict it pops.
    pub static AFTER_VERDICT_POP: std::cell::RefCell<Option<VerdictPopSeam>> =
        const { std::cell::RefCell::new(None) };
}

/// A CONNECT whose password is not checked yet.
struct Waiting {
    connect: Connect,
    listener: usize,
    source: Option<IpAddr>,
    deadline: Instant,
    /// Its rank among the CONNECTs submitted: the order of a source's queue.
    rank: u64,
    place: Place,
}

/// Where a waiting CONNECT's check is.
enum Place {
    /// In the pool, queued or running: it holds a slot of its source.
    Pool {
        cancel: crate::sync::Arc<AtomicBool>,
    },
    /// Nowhere yet: the CONNECT waits for a place in the pool (`Room`) and
    /// holds nothing.
    Room,
}

/// What an attempt to give a check a place in the pool came to.
enum Admission {
    /// Queued.
    Admitted,
    /// Its source has as many checks in the pool as it may.
    SourceFull,
    /// The queue is full; a check in the pool will end and free a place.
    PoolFull,
    /// The pool takes nothing, and no check in it will change that.
    Unavailable,
}

/// A CONNECT that can neither be queued nor wait: it is answered `BUSY` at
/// once, for the reason `stage` names.
pub struct Busy {
    pub connect: Box<Connect>,
    pub stage: &'static str,
}

/// What became of a CONNECT that waited for a place in the pool and got its
/// turn, when it was not queued.
pub enum Promoted {
    /// Decided without a hash: a reload changed its listener's settings.
    Decided(ConnectionGeneration, Box<Connect>, Decision),
    /// The pool takes nothing any more: answered busy.
    Busy(ConnectionGeneration, Busy),
}

/// How the bounded wait for a check was used, since the start.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct AuthCounters {
    /// CONNECTs that waited for a place in the pool.
    pub deferred_enqueued: u64,
    /// Those of them that were given one.
    pub deferred_promoted: u64,
    /// CONNECTs answered busy: as many of their address waited as may.
    pub busy_source_cap: u64,
    /// CONNECTs answered busy: as many waited as may.
    pub busy_global_cap: u64,
    /// CONNECTs whose deadline came before their verdict, or was too near
    /// for a check.
    pub busy_deadline: u64,
}

/// What a check sent again after a reload became.
pub enum Retried {
    /// Queued under the current table, or waiting for a place again (or
    /// nothing waited).
    Queued,
    /// Decided without a hash under the current settings.
    Decided(Box<Connect>, Decision),
    /// It can neither be queued nor wait: answered busy.
    Busy(Busy),
}

/// Every hashing worker has gone: the broker cannot check a password.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WorkersGone;

/// What a verdict decides, once read on the coordinator.
pub enum Settled {
    /// The connection's CONNECT and its decision.
    Decided(ConnectionGeneration, Box<Connect>, Decision),
    /// The verdict came from a table a reload replaced: the check runs
    /// again under the current one, or the CONNECT is answered busy.
    Retry(ConnectionGeneration),
    /// Its check was given up, the time left being too short: answered busy.
    Busy(ConnectionGeneration, Busy),
}

/// The coordinator's side of authentication: the listeners' settings, the
/// hashing pool (started with the first password file), the CONNECTs
/// waiting for a verdict or for a place in the pool, and the per-source
/// count of the checks in it.
///
/// Admission has one point (`admit`): a CONNECT submitted, and one whose
/// turn came after waiting, get a place in the pool there, or not. A CONNECT
/// that gets none waits while a check in the pool will end its wait, up to
/// its deadline: first in, first out for one address, the addresses in
/// turn. Every place given back owes a promotion (`promote_needed`), and
/// the coordinator never sleeps owing one.
pub struct AuthState {
    scopes: Vec<ListenerAuth>,
    /// `claimed_name_is_principal` of `scopes`.
    claimed: bool,
    /// Incremented by every reload that installs new tables.
    table_generation: u64,
    pool: Option<(Pool<PasswordFile>, ResultLane)>,
    /// The checks in the pool, of each source and of all.
    sources: SourceCounts,
    in_pool: usize,
    /// Every CONNECT that waits, wherever its check is.
    waiting: HashMap<ConnectionGeneration, Waiting>,
    /// Those that wait for a place in the pool, in the order they get one.
    room: Room,
    /// A place was given back, or the settings changed, while some wait:
    /// `promote` is owed.
    promote_needed: bool,
    /// A CONNECT waits because the queue was full, whatever its address has
    /// in the pool: a place there is for the one whose turn it is, before
    /// any new one.
    room_awaited: bool,
    /// The rank of the next CONNECT submitted.
    next_rank: u64,
    counters: AuthCounters,
    /// A verdict may be on the lane (`lane_due`).
    lane_due: bool,
    /// The decisions of finished checks, read by `connect_authorize`.
    decided: HashMap<ConnectionGeneration, Decision>,
    /// The cost of one PBKDF2 iteration, measured once by one hash.
    per_iteration: Duration,
    /// The CONNECT deadline: the queue holds what drains inside it.
    deadline: Duration,
    /// `allow_checks` before the pool starts: applied when it does.
    #[cfg(test)]
    allowed_checks: Option<usize>,
}

impl AuthState {
    /// The settings of each listener, by listener index. With a password
    /// file, one hash at its costliest count calibrates the queue depth.
    #[must_use]
    pub fn new(scopes: Vec<ListenerAuth>, deadline: Duration) -> Self {
        let mut state = Self {
            scopes: Vec::new(),
            claimed: true,
            table_generation: 0,
            pool: None,
            sources: SourceCounts::new(crate::settings::PER_SOURCE),
            in_pool: 0,
            waiting: HashMap::new(),
            room: Room::default(),
            promote_needed: false,
            room_awaited: false,
            next_rank: 0,
            counters: AuthCounters::default(),
            lane_due: false,
            decided: HashMap::new(),
            per_iteration: Duration::ZERO,
            deadline,
            #[cfg(test)]
            allowed_checks: None,
        };
        state.install(scopes);
        state
    }

    /// The checks one source address may have in the pool
    /// (`mqttiumd_auth_per_source`), set before any is queued.
    #[must_use]
    pub fn with_per_source(mut self, per_source: u8) -> Self {
        self.sources = SourceCounts::new(per_source);
        self
    }

    /// Installs the settings of a (re)load: a new table generation, the
    /// queue depth recomputed from the new costliest count. The CONNECTs
    /// that wait for a place are owed a promotion under them.
    pub fn install(&mut self, scopes: Vec<ListenerAuth>) {
        let iterations = max_iterations(&scopes);
        if self.per_iteration.is_zero() && scopes.iter().any(|s| s.passwords.is_some()) {
            self.per_iteration = passwd::calibrate(iterations);
        }
        self.claimed = claimed_name_is_principal(&scopes);
        self.scopes = scopes;
        self.table_generation = self.table_generation.wrapping_add(1);
        if let Some((pool, _)) = &self.pool {
            pool.set_depth(self.depth());
        }
        self.promote_needed = !self.room.is_empty();
    }

    /// The queue depth in force: what two workers drain inside the CONNECT
    /// deadline at the costliest count of every listener's file.
    #[must_use]
    pub fn depth(&self) -> usize {
        pool::depth_for(
            self.deadline,
            self.per_iteration,
            max_iterations(&self.scopes),
        )
    }

    /// The per-iteration cost measured at start.
    #[must_use]
    pub fn per_iteration(&self) -> Duration {
        self.per_iteration
    }

    /// The settings of every listener, by listener index.
    #[must_use]
    pub fn scopes(&self) -> &[ListenerAuth] {
        &self.scopes
    }

    /// The settings of `listener` (`scope_in`).
    #[must_use]
    pub fn scope(&self, listener: usize) -> &ListenerAuth {
        scope_in(&self.scopes, listener)
    }

    /// The decision on a CONNECT before any hash.
    #[must_use]
    pub fn decide(&self, listener: usize, credentials: &Credentials) -> Decision {
        decide(self.scope(listener), self.claimed, credentials)
    }

    /// Queues `connect`'s password check, or has it wait for a place in the
    /// pool: its source has as many checks there as it may, the queue is
    /// full, or others wait already (`promote_first` tells whether `promote`
    /// must run before).
    ///
    /// # Errors
    /// `Busy` when as many CONNECTs wait as may, of its source or in all, or
    /// when the pool takes nothing.
    pub fn submit(
        &mut self,
        connection: ConnectionGeneration,
        listener: usize,
        connect: Connect,
        source: Option<IpAddr>,
        deadline: Instant,
        wake: &crate::wake::Wake,
    ) -> Result<(), Busy> {
        let mut waiting = Waiting {
            connect,
            listener,
            source,
            deadline,
            rank: self.next_rank,
            place: Place::Room,
        };
        self.next_rank = self.next_rank.wrapping_add(1);
        debug_assert!(!self.promote_needed, "a promotion is owed first");
        // A CONNECT never passes those that wait already: its source's own,
        // nor the one whose turn it is when a worker takes a check from the
        // full queue meanwhile.
        let behind = !self.room.is_empty() && (self.room_awaited || self.room.held(source) > 0);
        if !behind {
            match self.admit(connection, &mut waiting, wake) {
                Admission::Admitted => {
                    self.waiting.insert(connection, waiting);
                    return Ok(());
                }
                Admission::SourceFull => {}
                Admission::PoolFull => self.room_awaited = true,
                Admission::Unavailable => {
                    return Err(Busy {
                        connect: Box::new(waiting.connect),
                        stage: STAGE_POOL_UNAVAILABLE,
                    });
                }
            }
        }
        self.defer(connection, waiting)
    }

    /// `waiting` gets no place in the pool now: it waits for one, unless as
    /// many wait as may.
    #[cold]
    fn defer(&mut self, connection: ConnectionGeneration, waiting: Waiting) -> Result<(), Busy> {
        let bounds = Bounds::of(self.depth(), self.sources.limit());
        let stage = if self.room.held(waiting.source) >= bounds.per_source {
            self.counters.busy_source_cap += 1;
            STAGE_SOURCE_WAIT_FULL
        } else if self.room.total() >= bounds.total {
            self.counters.busy_global_cap += 1;
            STAGE_QUEUE_WAIT_FULL
        } else {
            self.room.push(waiting.source, connection);
            self.waiting.insert(connection, waiting);
            self.counters.deferred_enqueued += 1;
            return Ok(());
        };
        Err(Busy {
            connect: Box::new(waiting.connect),
            stage,
        })
    }

    /// The one point where a check gets its place in the pool: a slot of its
    /// source, then a place in the queue.
    fn admit(
        &mut self,
        connection: ConnectionGeneration,
        waiting: &mut Waiting,
        wake: &crate::wake::Wake,
    ) -> Admission {
        if let Some(source) = waiting.source
            && !self.sources.try_take(source)
        {
            return Admission::SourceFull;
        }
        let cancel = crate::sync::Arc::new(AtomicBool::new(false));
        let refused = match self.enqueue(connection, waiting, &cancel, wake) {
            Ok(()) => {
                waiting.place = Place::Pool { cancel };
                self.in_pool += 1;
                return Admission::Admitted;
            }
            Err(refused) => refused,
        };
        if let Some(source) = waiting.source {
            self.sources.release(source);
        }
        // Without a check in the pool, nothing would end the wait.
        if refused == Refused::Full && self.in_pool > 0 {
            Admission::PoolFull
        } else {
            Admission::Unavailable
        }
    }

    fn enqueue(
        &mut self,
        connection: ConnectionGeneration,
        waiting: &Waiting,
        cancel: &crate::sync::Arc<AtomicBool>,
        wake: &crate::wake::Wake,
    ) -> Result<(), Refused> {
        let credentials = &waiting.connect.credentials;
        let (Some(table), Some(user), Some(password)) = (
            self.scope(waiting.listener).passwords.clone(),
            credentials.user_name.as_ref().map(Arc::downgrade),
            credentials.password.as_ref().map(Arc::downgrade),
        ) else {
            return Err(Refused::Stopped);
        };
        if self.pool.is_none() {
            let (results, lane) = pool::result_lane(pool::MAX_DEPTH + pool::WORKERS, wake.clone());
            let started = Pool::start(self.depth(), results).map_err(|_| Refused::Stopped)?;
            #[cfg(test)]
            started.allow_pops(self.allowed_checks);
            self.pool = Some((started, lane));
        }
        let (pool, _) = self.pool.as_ref().ok_or(Refused::Stopped)?;
        // The stops of the broker until now are known here, not in the pool.
        let taken = waiting.deadline.checked_sub(self.deadline);
        let deadline = crate::gaps::judged_at(taken.unwrap_or(waiting.deadline), waiting.deadline);
        pool.submit(Job {
            connection,
            table_generation: self.table_generation,
            table,
            user,
            password,
            since: crate::mono::now(),
            deadline,
            cancel: crate::sync::Arc::clone(cancel),
        })
        .map_err(|(refused, _)| refused)?;
        self.lane_due = true;
        Ok(())
    }

    /// Gives the free places of the pool to the CONNECTs that wait for one:
    /// one turn per source address, its oldest CONNECT first, until no
    /// address below its bound waits or the queue is full (the address in
    /// turn then keeps it). A CONNECT that the settings in force decide
    /// without a hash, or that the pool can no longer serve, is given back:
    /// the caller answers it and calls again, until `None`.
    pub fn promote(&mut self, wake: &crate::wake::Wake) -> Option<Promoted> {
        self.promote_needed = false;
        self.room_awaited = false;
        // The addresses that let the others go first since the last CONNECT
        // queued: once every one did, all are at their bound.
        let mut passed = 0;
        while passed < self.room.sources() {
            let connection = self.room.next()?;
            let mut waiting = self.waiting.remove(&connection)?;
            let decision = self.decide(waiting.listener, &waiting.connect.credentials);
            if decision != Decision::Check {
                self.room.pop();
                return Some(Promoted::Decided(
                    connection,
                    Box::new(waiting.connect),
                    decision,
                ));
            }
            let admission = self.admit(connection, &mut waiting, wake);
            if matches!(admission, Admission::Unavailable) {
                self.room.pop();
                return Some(Promoted::Busy(
                    connection,
                    Busy {
                        connect: Box::new(waiting.connect),
                        stage: STAGE_POOL_UNAVAILABLE,
                    },
                ));
            }
            self.waiting.insert(connection, waiting);
            match admission {
                Admission::Admitted => {
                    self.room.pop();
                    self.counters.deferred_promoted += 1;
                    passed = 0;
                }
                Admission::SourceFull => {
                    self.room.pass();
                    passed += 1;
                }
                Admission::PoolFull | Admission::Unavailable => {
                    self.room_awaited = true;
                    return None;
                }
            }
        }
        None
    }

    /// Whether `promote` comes before the next `submit`: it is owed, or the
    /// queue was full when a CONNECT began to wait, or at the last turn, and
    /// a worker, which signals nothing then, may have taken a check since.
    /// Otherwise every address that has a CONNECT waiting is at its bound.
    #[inline]
    #[must_use]
    pub fn promote_first(&self) -> bool {
        self.promote_needed || self.room_awaited
    }

    /// Whether `promote` is owed before the coordinator sleeps: a place was
    /// given back, or the settings changed, since the last one, while
    /// CONNECTs wait.
    #[inline]
    #[must_use]
    pub fn promote_needed(&self) -> bool {
        self.promote_needed
    }

    /// How the bounded wait was used since the start.
    #[must_use]
    pub fn counters(&self) -> AuthCounters {
        self.counters
    }

    /// A check leaves the pool: its source's slot is given back, which owes
    /// those that wait a promotion.
    fn leave_pool(&mut self, source: Option<IpAddr>) {
        self.in_pool -= 1;
        if let Some(source) = source {
            self.sources.release(source);
        }
        self.promote_needed = !self.room.is_empty();
    }

    /// Whether a CONNECT waits for its password check, or for a place in
    /// the pool.
    #[inline]
    #[must_use]
    pub fn has_waiting(&self) -> bool {
        !self.waiting.is_empty()
    }

    /// Whether a turn must read the lane (`settle`): a check was queued
    /// since the last read, or was still pending at it. The connection of
    /// that check may have gone since: its verdict decides nothing, but it
    /// holds a place on the lane, and a lane full of such verdicts would
    /// hold every worker, with no signal owed, while the next CONNECT waits.
    /// Once a read left nothing pending, only a check past its last look at
    /// its cancel flag can still send, one per worker: the lane never fills
    /// with them.
    #[inline]
    #[must_use]
    pub fn lane_due(&self) -> bool {
        self.lane_due
    }

    /// Reads the verdicts that came back.
    ///
    /// # Errors
    /// Every worker has gone.
    pub fn settle(&mut self) -> Result<Vec<Settled>, WorkersGone> {
        let mut settled = Vec::new();
        let Some((_, lane)) = &self.pool else {
            return Ok(settled);
        };
        let mut verdicts: Vec<Verdict> = Vec::new();
        while let Some(verdict) = lane.try_next().map_err(|_| WorkersGone)? {
            verdicts.push(verdict);
            #[cfg(test)]
            AFTER_VERDICT_POP.with(|seam| {
                if let Some(seam) = seam.borrow_mut().as_mut() {
                    seam(verdicts.len());
                }
            });
        }
        for verdict in verdicts {
            let Some(waiting) = self.waiting.remove(&verdict.connection) else {
                // The connection has gone since.
                #[cfg(all(loom, test))]
                if PLANTED_STOP_AT_GONE.with(std::cell::Cell::get) {
                    break;
                }
                continue;
            };
            // A verdict counts only under the table it was computed
            // against: after any reload it is checked again, as many
            // times as reloads require. The CONNECT's own deadline bounds
            // the wait (a job past it is dropped unhashed, and the CONNECT
            // is answered busy).
            if verdict.table_generation != self.table_generation {
                self.waiting.insert(verdict.connection, waiting);
                settled.push(Settled::Retry(verdict.connection));
                continue;
            }
            self.leave_pool(waiting.source);
            let Some(accepted) = verdict.accepted else {
                self.counters.busy_deadline += 1;
                settled.push(Settled::Busy(
                    verdict.connection,
                    Busy {
                        connect: Box::new(waiting.connect),
                        stage: STAGE_CHECK_DEADLINE,
                    },
                ));
                continue;
            };
            let decision = after_check(&waiting.connect.credentials, accepted);
            settled.push(Settled::Decided(
                verdict.connection,
                Box::new(waiting.connect),
                decision,
            ));
        }
        self.lane_due = self.in_pool > 0;
        Ok(settled)
    }

    /// Checks `connection`'s CONNECT again under the current settings: a
    /// reload may have replaced its listener's table, or removed
    /// it, in which case the CONNECT is decided without a hash. A full queue
    /// has it give its place up and wait again, before the CONNECTs of its
    /// source taken after it, whatever the bounds of the wait: it was
    /// admitted once.
    pub fn retry(&mut self, connection: ConnectionGeneration, wake: &crate::wake::Wake) -> Retried {
        let Some(mut waiting) = self.waiting.remove(&connection) else {
            return Retried::Queued;
        };
        let Place::Pool { cancel } = &waiting.place else {
            // No verdict comes for a CONNECT whose check is not in the pool.
            self.waiting.insert(connection, waiting);
            return Retried::Queued;
        };
        let cancel = crate::sync::Arc::clone(cancel);
        let decision = self.decide(waiting.listener, &waiting.connect.credentials);
        if decision != Decision::Check {
            self.leave_pool(waiting.source);
            return Retried::Decided(Box::new(waiting.connect), decision);
        }
        match self.enqueue(connection, &waiting, &cancel, wake) {
            Ok(()) => {
                self.waiting.insert(connection, waiting);
                Retried::Queued
            }
            // Another check in the pool will end and free a place.
            Err(Refused::Full) if self.in_pool > 1 => {
                self.leave_pool(waiting.source);
                waiting.place = Place::Room;
                let (all, rank) = (&self.waiting, waiting.rank);
                self.room.put_back(waiting.source, connection, |other| {
                    all.get(&other).is_some_and(|other| other.rank > rank)
                });
                self.waiting.insert(connection, waiting);
                self.room_awaited = true;
                self.counters.deferred_enqueued += 1;
                Retried::Queued
            }
            Err(_) => {
                self.leave_pool(waiting.source);
                Retried::Busy(Busy {
                    connect: Box::new(waiting.connect),
                    stage: STAGE_POOL_UNAVAILABLE,
                })
            }
        }
    }

    /// Keeps a finished check's decision for `connect_authorize`.
    pub fn decided(&mut self, connection: ConnectionGeneration, decision: Decision) {
        self.decided.insert(connection, decision);
    }

    /// The decision a finished check left for `connection`, taken.
    pub fn take_decided(&mut self, connection: ConnectionGeneration) -> Option<Decision> {
        self.decided.remove(&connection)
    }

    /// Whether `connection` waits for its password check, in the pool or
    /// for a place there.
    #[must_use]
    pub fn is_waiting(&self, connection: ConnectionGeneration) -> bool {
        self.waiting.contains_key(&connection)
    }

    /// The connection has gone: its check is cancelled (dropped unhashed if
    /// not started) and its source's slot released, or its wait for a place
    /// ends.
    pub fn forget(&mut self, connection: ConnectionGeneration) {
        self.decided.remove(&connection);
        self.let_go(connection);
    }

    /// `connection` waits no more: it gives back whatever it holds.
    fn let_go(&mut self, connection: ConnectionGeneration) -> Option<Waiting> {
        let waiting = self.waiting.remove(&connection)?;
        match &waiting.place {
            Place::Pool { cancel } => {
                cancel.store(true, Ordering::Release);
                self.leave_pool(waiting.source);
            }
            Place::Room => self.room.remove(waiting.source, connection),
        }
        Some(waiting)
    }

    /// The checks `source` has waiting or running (tests).
    #[cfg(all(loom, test))]
    pub(crate) fn source_held_for_test(&self, source: IpAddr) -> u8 {
        self.sources.held(source)
    }

    /// The CONNECT deadline of `connection` came while its check was
    /// pending, or while it waited for a place in the pool: it gives back
    /// what it holds (`forget`), and its CONNECT is given back to be answered
    /// busy. None when it does not wait for a verdict.
    pub fn expire(&mut self, connection: ConnectionGeneration) -> Option<Box<Connect>> {
        let waiting = self.let_go(connection)?;
        self.counters.busy_deadline += 1;
        Some(Box::new(waiting.connect))
    }

    /// Reads the hashes computed so far, from any thread.
    #[cfg(test)]
    #[must_use]
    pub fn hashed_probe(&self) -> Box<dyn Fn() -> u64> {
        match &self.pool {
            Some((pool, _)) => Box::new(pool.hashed_probe()),
            None => Box::new(|| 0),
        }
    }

    /// Hashes begun, and verdicts sent on the lane, since the start.
    #[cfg(test)]
    #[must_use]
    pub fn check_progress(&self) -> (u64, u64) {
        self.pool
            .as_ref()
            .map_or((0, 0), |(pool, _)| pool.progress())
    }

    /// The checks queued and not yet taken by a worker.
    #[cfg(test)]
    #[must_use]
    pub fn queued_checks(&self) -> usize {
        self.pool.as_ref().map_or(0, |(pool, _)| pool.queued())
    }

    /// The workers take at most `checks` more jobs (`None`: any), the
    /// pool started or not.
    #[cfg(test)]
    pub fn allow_checks(&mut self, checks: Option<usize>) {
        self.allowed_checks = checks;
        if let Some((pool, _)) = &self.pool {
            pool.allow_pops(checks);
        }
    }

    /// Whether `connection`'s check is in the pool, queued or running.
    #[cfg(test)]
    #[must_use]
    pub fn in_pool(&self, connection: ConnectionGeneration) -> bool {
        self.waiting
            .get(&connection)
            .is_some_and(|waiting| matches!(waiting.place, Place::Pool { .. }))
    }

    /// The CONNECTs of `source` that wait for a place in the pool.
    #[cfg(test)]
    #[must_use]
    pub fn deferred_of(&self, source: IpAddr) -> usize {
        self.room.held(Some(source))
    }

    /// How many CONNECTs may wait for a place now.
    #[cfg(test)]
    #[must_use]
    pub fn wait_bounds(&self) -> Bounds {
        Bounds::of(self.depth(), self.sources.limit())
    }

    /// The checks `source` holds now.
    #[cfg(test)]
    #[must_use]
    pub fn source_held(&self, source: IpAddr) -> u8 {
        self.sources.held(source)
    }

    /// Every check queued from now on is refused as by a full queue; the
    /// workers and the verdicts already on the lane stay.
    #[cfg(test)]
    pub fn refuse_checks(&self) {
        if let Some((pool, _)) = &self.pool {
            pool.refuse_jobs();
        }
    }

    /// Checks computed and jobs dropped unhashed since the start.
    #[must_use]
    pub fn pool_counts(&self) -> (u64, u64) {
        self.pool
            .as_ref()
            .map_or((0, 0), |(pool, _)| (pool.hashed(), pool.dropped()))
    }
}

#[cfg(all(loom, test))]
thread_local! {
    /// The planted defect of the Loom harness of the gate: `settle` stops
    /// at a verdict whose connection has gone, and the verdicts read after
    /// it are lost.
    pub(crate) static PLANTED_STOP_AT_GONE: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

impl Drop for AuthState {
    /// The coordinator's end of the verdict lane goes before the pool
    /// stops: a worker waiting to send on a full lane gets an error and
    /// ends, and the stop's join of every worker returns.
    fn drop(&mut self) {
        if let Some((pool, lane)) = self.pool.take() {
            drop(lane);
            drop(pool);
        }
    }
}

/// The broker's access policy: the rules of its `acl_file` (`AllowAll`
/// without one) and its listener scopes, which say who is admitted at all.
/// One snapshot, installed at start-up and swapped whole by a reload.
pub struct ScopedPolicy {
    rules: SharedAccess,
    scopes: Vec<ListenerAuth>,
}

impl ScopedPolicy {
    /// No scope at all is the listener of a broker started from its
    /// command line (`ListenerAuth::native`).
    #[must_use]
    pub fn new(rules: SharedAccess, scopes: Vec<ListenerAuth>) -> Self {
        let scopes = if scopes.is_empty() {
            vec![ListenerAuth::native()]
        } else {
            scopes
        };
        Self { rules, scopes }
    }
}

impl AccessCheck for ScopedPolicy {
    fn can_read(&self, principal: Option<&[u8]>, client: &[u8], topic: &[u8]) -> bool {
        self.rules.can_read(principal, client, topic)
    }

    fn can_write(&self, principal: Option<&[u8]>, client: &[u8], topic: &[u8]) -> bool {
        self.rules.can_write(principal, client, topic)
    }

    fn covers(&self, principal: Option<&[u8]>, client: &[u8], filter: &[u8]) -> bool {
        self.rules.covers(principal, client, filter)
    }

    fn writes_everything(&self) -> bool {
        self.rules.writes_everything()
    }

    fn admits(&self, principal: Option<&[u8]>) -> bool {
        let claimed = claimed_name_is_principal(&self.scopes);
        self.scopes
            .iter()
            .any(|scope| scope.admits(principal, claimed))
    }
}

/// The settings of `listener` in `scopes`. No scope at all is the listener
/// of a broker started from its command line (`ListenerAuth::native`); a
/// listener without its own among others refuses everybody.
pub(crate) fn scope_in(scopes: &[ListenerAuth], listener: usize) -> &ListenerAuth {
    static NATIVE: ListenerAuth = ListenerAuth::native();
    static CLOSED: ListenerAuth = ListenerAuth {
        offered: true,
        allow_anonymous: false,
        passwords: None,
    };
    if scopes.is_empty() {
        return &NATIVE;
    }
    scopes.get(listener).unwrap_or(&CLOSED)
}

fn max_iterations(scopes: &[ListenerAuth]) -> u32 {
    scopes
        .iter()
        .filter_map(|s| s.passwords.as_ref())
        .map(|p| p.max_iterations())
        .max()
        .unwrap_or(1)
}

#[cfg(all(test, not(loom)))]
mod tests;
