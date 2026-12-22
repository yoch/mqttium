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
use super::pool::{self, Job, Pool, ResultLane, SourceCounts, Verdict};
use crate::codec::{Connect, Credentials};
use crate::security::PeerAuth;

/// The reason code of every credential refusal: MQTT 5 Not authorized
/// (0x87), MQTT 3.1.1 return code 5, as Mosquitto 2.1.4 answers.
pub const REFUSAL: u8 = 0x87;

/// The reason code of a CONNECT whose check cannot start in time: MQTT 5
/// Server busy (0x89), MQTT 3.1.1 return code 3 (Server unavailable).
pub const BUSY: u8 = 0x89;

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
            return self.allow_anonymous;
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
    pub fn native() -> Self {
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

/// A CONNECT whose password is being checked.
pub struct Waiting {
    pub connect: Connect,
    pub listener: usize,
    pub source: Option<IpAddr>,
    pub deadline: Instant,
    cancel: crate::sync::Arc<AtomicBool>,
}

/// Why a CONNECT could not be queued for its check: it is answered
/// `BUSY` at once.
pub struct Busy(pub Box<Connect>);

/// What a check sent again after a reload became.
pub enum Retried {
    /// Queued under the current table (or nothing waited).
    Queued,
    /// Decided without a hash under the current settings.
    Decided(Box<Connect>, Decision),
    /// It cannot be queued: answered busy.
    Busy(Box<Connect>),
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
}

/// The coordinator's side of authentication: the listeners' settings, the
/// hashing pool (started with the first password file), the CONNECTs
/// waiting for a verdict and the per-source count of pending hashes.
pub struct AuthState {
    scopes: Vec<ListenerAuth>,
    /// `claimed_name_is_principal` of `scopes`.
    claimed: bool,
    /// Incremented by every reload that installs new tables.
    table_generation: u64,
    pool: Option<(Pool<PasswordFile>, ResultLane)>,
    sources: SourceCounts,
    waiting: HashMap<ConnectionGeneration, Waiting>,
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
            sources: SourceCounts::default(),
            waiting: HashMap::new(),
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

    /// Installs the settings of a (re)load: a new table generation, the
    /// queue depth recomputed from the new costliest count.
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

    /// The settings of `listener` (a listener without its own: the first).
    #[must_use]
    pub fn scope(&self, listener: usize) -> &ListenerAuth {
        static OPEN: std::sync::OnceLock<ListenerAuth> = std::sync::OnceLock::new();
        self.scopes
            .get(listener)
            .or_else(|| self.scopes.first())
            .unwrap_or_else(|| OPEN.get_or_init(ListenerAuth::native))
    }

    /// The decision on a CONNECT before any hash.
    #[must_use]
    pub fn decide(&self, listener: usize, credentials: &Credentials) -> Decision {
        decide(self.scope(listener), self.claimed, credentials)
    }

    /// Queues `connect`'s password check.
    ///
    /// # Errors
    /// `Busy` when its source already has `PER_SOURCE` checks pending, the
    /// queue is full, or the pool cannot start.
    pub fn submit(
        &mut self,
        connection: ConnectionGeneration,
        listener: usize,
        connect: Connect,
        source: Option<IpAddr>,
        deadline: Instant,
        wake: &crate::wake::Wake,
    ) -> Result<(), Busy> {
        if source.is_some_and(|source| !self.sources.try_take(source)) {
            return Err(Busy(Box::new(connect)));
        }
        let waiting = Waiting {
            connect,
            listener,
            source,
            deadline,
            cancel: crate::sync::Arc::new(AtomicBool::new(false)),
        };
        match self.enqueue(connection, &waiting, wake) {
            Ok(()) => {
                self.waiting.insert(connection, waiting);
                Ok(())
            }
            Err(()) => {
                if let Some(source) = waiting.source {
                    self.sources.release(source);
                }
                Err(Busy(Box::new(waiting.connect)))
            }
        }
    }

    fn enqueue(
        &mut self,
        connection: ConnectionGeneration,
        waiting: &Waiting,
        wake: &crate::wake::Wake,
    ) -> Result<(), ()> {
        let (Some(table), Some(user), Some(password)) = (
            self.scope(waiting.listener).passwords.clone(),
            waiting.connect.credentials.user_name.clone(),
            waiting.connect.credentials.password.clone(),
        ) else {
            return Err(());
        };
        if self.pool.is_none() {
            let (results, lane) = pool::result_lane(pool::MAX_DEPTH + pool::WORKERS, wake.clone());
            let started = Pool::start(self.depth(), results).map_err(|_| ())?;
            #[cfg(test)]
            started.allow_pops(self.allowed_checks);
            self.pool = Some((started, lane));
        }
        let (pool, _) = self.pool.as_ref().ok_or(())?;
        pool.submit(Job {
            connection,
            table_generation: self.table_generation,
            table,
            user,
            password,
            deadline: waiting.deadline,
            cancel: crate::sync::Arc::clone(&waiting.cancel),
        })
        // `Full` or `Stopped`: the CONNECT is answered busy.
        .map_err(|_| ())?;
        self.lane_due = true;
        Ok(())
    }

    /// Whether a CONNECT waits for a verdict.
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
            if let Some(source) = waiting.source {
                self.sources.release(source);
            }
            let decision = after_check(&waiting.connect.credentials, verdict.accepted);
            settled.push(Settled::Decided(
                verdict.connection,
                Box::new(waiting.connect),
                decision,
            ));
        }
        self.lane_due = !self.waiting.is_empty();
        Ok(settled)
    }

    /// Checks `connection`'s CONNECT again under the current settings: a
    /// reload may have replaced its listener's table, or removed
    /// it, in which case the CONNECT is decided without a hash.
    pub fn retry(&mut self, connection: ConnectionGeneration, wake: &crate::wake::Wake) -> Retried {
        let Some(waiting) = self.waiting.remove(&connection) else {
            return Retried::Queued;
        };
        let decision = self.decide(waiting.listener, &waiting.connect.credentials);
        if decision != Decision::Check {
            if let Some(source) = waiting.source {
                self.sources.release(source);
            }
            return Retried::Decided(Box::new(waiting.connect), decision);
        }
        if self.enqueue(connection, &waiting, wake).is_ok() {
            self.waiting.insert(connection, waiting);
            return Retried::Queued;
        }
        if let Some(source) = waiting.source {
            self.sources.release(source);
        }
        Retried::Busy(Box::new(waiting.connect))
    }

    /// Keeps a finished check's decision for `connect_authorize`.
    pub fn decided(&mut self, connection: ConnectionGeneration, decision: Decision) {
        self.decided.insert(connection, decision);
    }

    /// The decision a finished check left for `connection`, taken.
    pub fn take_decided(&mut self, connection: ConnectionGeneration) -> Option<Decision> {
        self.decided.remove(&connection)
    }

    /// Whether `connection` waits for a verdict.
    #[must_use]
    pub fn is_waiting(&self, connection: ConnectionGeneration) -> bool {
        self.waiting.contains_key(&connection)
    }

    /// The connection has gone: its check is cancelled (dropped unhashed if
    /// not started) and its source's slot released.
    pub fn forget(&mut self, connection: ConnectionGeneration) {
        self.decided.remove(&connection);
        if let Some(waiting) = self.waiting.remove(&connection) {
            waiting.cancel.store(true, Ordering::Release);
            if let Some(source) = waiting.source {
                self.sources.release(source);
            }
        }
    }

    /// The checks `source` has waiting or running (tests).
    #[cfg(all(loom, test))]
    pub(crate) fn source_held_for_test(&self, source: IpAddr) -> u8 {
        self.sources.held(source)
    }

    /// The CONNECT deadline of `connection` came while its check was
    /// pending: the check is cancelled (a job not started is dropped
    /// unhashed), its source's slot released, and its CONNECT given back
    /// to be answered busy. None when it does not wait for a verdict.
    pub fn expire(&mut self, connection: ConnectionGeneration) -> Option<Box<Connect>> {
        let waiting = self.waiting.remove(&connection)?;
        waiting.cancel.store(true, Ordering::Release);
        if let Some(source) = waiting.source {
            self.sources.release(source);
        }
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
