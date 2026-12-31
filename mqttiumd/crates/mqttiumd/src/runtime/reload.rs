//! The reload of the configuration (SIGHUP): what a newly read file
//! changes, decided as pure functions of the configuration in force, the
//! new one, and who is connected or owns a session.
//!
//! As Mosquitto, a reload applies what can be reloaded and leaves the rest
//! as it was, naming each such directive (`restart_required`). Here the
//! reloadable directives are the access ones, `allow_anonymous`,
//! `password_file` and `acl_file`, and `certfile` and `keyfile`, which
//! are read apart (`certificates`): neither waits for the other. Who a reload
//! affects:
//! - removed: a principal no listener of the new file admits (no line in
//!   the new password file; anonymous access turned off everywhere; a user
//!   name once its listener's file is dropped with anonymous access off).
//!   Its connections close without their Will, its sessions are erased;
//! - a connection whose own listener no longer admits its principal (for
//!   one, anonymous access turned off on that listener only) closes
//!   without its Will; its session is kept;
//! - a connection whose user's password-file line changed (a new password,
//!   or the same one written again with a new salt: a verified password is
//!   not kept in memory) closes without its Will; its session is kept;
//! - narrowed: a principal that may have lost a right under the new access
//!   rules (`auth::acl::narrowed`) stays connected.
//!
//! When the access rules change, every queued delivery its target may no
//! longer read is purged, whoever holds it (the purge is total); a reload
//! that changes only passwords or listeners' admission purges nothing. A
//! CONNECT is held until the end of the reload when its principal is
//! removed or may have lost a right: judged for each CONNECT that arrives
//! while the reload lasts, whether or not that principal held anything when
//! it began.

use std::collections::{BTreeSet, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::mpsc::TrySendError;
use std::time::{Duration, Instant};

use crate::events::lifecycle::Named;
use mqttiumd_contract::access::SharedAccess;
use mqttiumd_contract::capacity::BoundedVec;
use mqttiumd_contract::effects::Input;
use mqttiumd_contract::ids::{ConnectionGeneration, DeliveryId, SessionId};
use mqttiumd_contract::message_expiry::ExpiredDelivery;
use mqttiumd_contract::packet::SharedBytes;
use mqttiumd_contract::session::SessionGuard;
use mqttiumd_store_api::{PolicyPurgePage, PurgeScope, ReadError, ReadPhase};
use serde_json::json;

use super::{Failure, Request, Runtime, event_failure};
use crate::auth::acl::{AclPolicy, AclRules, policy_of};
use crate::auth::gate::{ListenerAuth, ScopedPolicy};
use crate::config::ParsedConfig;
use crate::security::{ListenerTransport, WebSocket};
use crate::signals::{ReloadRequest, Request as Asked, Requests};

#[cfg(feature = "model-trace")]
pub(crate) mod trace;

/// The coordinator's side of reloads: where a SIGHUP is read, the file it
/// reads again, the generation of the configuration in force, and the
/// event under way, if one is; and where the other signals that do not
/// stop the run are read.
#[derive(Default)]
pub(super) struct Reload {
    pub(super) request: ReloadRequest,
    /// The requests of the other signals (`Requests`).
    pub(super) save: Asked,
    pub(super) tree: Asked,
    pub(super) journal: Asked,
    pub(super) source: Option<Source>,
    /// The configuration the run uses for what a reload does not apply:
    /// the file as read at start-up, taken at the first reload. A
    /// directive that needs a restart is compared with it, never with
    /// the last file read.
    pub(super) running: Option<Arc<ParsedConfig>>,
    /// Incremented by each reload that parsed.
    pub(super) generation: u64,
    pub(super) event: Option<Box<Event>>,
    /// The thread that reads the files, while it has some to read.
    pub(super) reading: Option<super::reading::Reading>,
    /// Tests: no thread can be made, and the file is read by the turn that
    /// takes its signal.
    #[cfg(test)]
    pub(super) no_thread: bool,
    /// The access rules in force, as read with the configuration in force
    /// (the basis of the next reload's `narrowed`).
    pub(super) rules: Option<Arc<AclPolicy>>,
    /// `check_retain_source false` in force.
    pub(super) retain_source_ignored: bool,
    /// What the last SIGHUP has read, until its event begins: at once, or at
    /// the end of the event under way (any number of them coalesce into one).
    pub(super) pending: Option<FileRead>,
    /// The last batch of expired deliveries the drain took was the
    /// event's (a refusal gives it back to the event).
    pub(super) expired_taken: bool,
    /// Tests: the next pages the store is made to defer.
    #[cfg(test)]
    pub(super) test_deferrals: u32,
    /// Tests: the size of a page of the purge.
    #[cfg(test)]
    pub(super) test_page_rows: Option<usize>,
    /// Tests: called in each pass between the reading of the writer's
    /// results and the event's step (`Runtime::turn_from`).
    #[cfg(test)]
    pub(super) test_mid_pass: Option<fn(&Runtime<'_>)>,
}

type DeferredUntil =
    super::wait_bound::OwedInstant<{ super::wait_bound::DeadlineSource::PolicyReload as u8 }>;

/// Where the purge of a reload is in the queued deliveries, read page after
/// page from a cursor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Walk {
    /// The page after this cursor is to be asked, from this instant if the
    /// store deferred it.
    Owed(Option<DeliveryId>, DeferredUntil),
    /// It is with the writer.
    Asked(Option<DeliveryId>),
    Done,
}

/// A reload under way, from its parse to the end of its work; or the
/// total pass of start-up, which has no file to install (`parsed` none)
/// and checks every stored session's queue (`PurgeScope::All`).
pub(super) struct Event {
    generation: u64,
    /// The total pass of start-up: every stored session's queue is
    /// checked (`PurgeScope::All`), and its record is `policy_startup_pass`.
    startup: bool,
    parsed: Option<ParsedConfig>,
    policy: SharedAccess,
    /// The writer's copy of `policy`.
    store_policy: SharedAccess,
    rules: Option<Arc<AclPolicy>>,
    /// The access rules the event replaces (`None`: no `acl_file`): with
    /// `rules`, whether a principal may have lost a right.
    old_rules: Option<Arc<AclPolicy>>,
    /// The access rules change: every queued delivery is judged under the
    /// new ones (`PurgeScope::All`). Otherwise the request reads no row.
    purge: bool,
    removed: Removed,
    /// The sessions of `removed`, which the event ends, the first `REVOKING`
    /// at a time: those a walk of the held ones found when it began, and
    /// those opened since, less those seen gone.
    revoking: BTreeSet<SessionId>,
    /// The reconcile request has been sent and the policy swapped.
    swapped: bool,
    pub(super) walk: Walk,
    /// The store deferred the page the event waits for, at least once: the
    /// stall is journalled at the first deferral only.
    stalled: bool,
    /// The writer's lane refused the last page offered: it is offered
    /// again once the writer answers something, which wakes the
    /// coordinator.
    pub(super) page_blocked: bool,
    /// Purged deliveries not yet handed to the core as expired: the drain
    /// takes them (`Runtime::reload_expired_take`), apart from the
    /// message-expiry sweep's own.
    expired: VecDeque<BoundedVec<ExpiredDelivery>>,
    /// The core refused the first of `expired` since the last productive
    /// pass: it waits for a release, which wakes the coordinator.
    expired_refused: bool,
    /// CONNECTs of touched principals, held until the end.
    held: Vec<Held>,
    /// Sessions of removed principals when the event began.
    revoking_at_start: usize,
    closed_connections: usize,
    purged_obligations: u64,
    /// The pages of the purge answered.
    pages: u64,
}

impl Event {
    /// The last delivery that the purge read, until it is over.
    fn cursor(&self) -> Option<DeliveryId> {
        match self.walk {
            Walk::Owed(cursor, _) | Walk::Asked(cursor) => cursor,
            Walk::Done => None,
        }
    }

    /// Until when the store deferred a page.
    pub(super) fn deferred(&self) -> Option<Instant> {
        match self.walk {
            Walk::Owed(_, from) => from.get(),
            Walk::Asked(_) | Walk::Done => None,
        }
    }

    /// Whether a page is with the writer (tests and traces).
    #[cfg(any(test, feature = "model-trace"))]
    pub(super) fn asked(&self) -> bool {
        matches!(self.walk, Walk::Asked(_))
    }

    #[allow(clippy::too_many_arguments)]
    fn new(
        generation: u64,
        parsed: Option<ParsedConfig>,
        startup: bool,
        (policy, store_policy): (SharedAccess, SharedAccess),
        (rules, old_rules): (Option<Arc<AclPolicy>>, Option<Arc<AclPolicy>>),
        removed: Removed,
        sessions: BTreeSet<SessionId>,
        closed_connections: usize,
    ) -> Self {
        let purge = startup
            || rules.as_deref().map(AclPolicy::rules) != old_rules.as_deref().map(AclPolicy::rules);
        Self {
            generation,
            startup,
            parsed,
            policy,
            store_policy,
            rules,
            old_rules,
            purge,
            removed,
            revoking_at_start: sessions.len(),
            revoking: sessions,
            swapped: false,
            walk: Walk::Owed(None, DeferredUntil::NONE),
            stalled: false,
            page_blocked: false,
            expired: VecDeque::new(),
            expired_refused: false,
            held: Vec::new(),
            closed_connections,
            purged_obligations: 0,
            pages: 0,
        }
    }

    /// Whether `principal`'s CONNECT waits for the end of the event: no
    /// listener of the new file admits it, its sessions are being ended
    /// (`removed`: a verified user whose name was only claimed before
    /// waits until the claimed sessions are gone), or it may have lost a
    /// right under the new rules. Asked of every CONNECT that arrives while the
    /// event lasts, whatever the principal held when it began: one that
    /// may have lost a read right can neither subscribe under the old rules
    /// nor claim a delivery the purge has not judged yet; one that kept
    /// every right may read whatever was queued for it.
    fn touches(&self, principal: Option<&[u8]>) -> bool {
        !self.policy.admits(principal)
            || self.removed.holds(principal)
            || crate::auth::acl::narrowed(
                self.old_rules.as_deref().map(AclPolicy::rules),
                self.rules.as_deref().map(AclPolicy::rules),
                principal,
            )
    }
}

/// The principals a reload removed, looked up by a borrowed name.
#[derive(Default)]
struct Removed {
    anonymous: bool,
    names: BTreeSet<Box<[u8]>>,
}

impl Removed {
    fn holds(&self, principal: Option<&[u8]>) -> bool {
        principal.map_or(self.anonymous, |name| self.names.contains(name))
    }

    fn is_empty(&self) -> bool {
        !self.anonymous && self.names.is_empty()
    }
}

impl From<BTreeSet<Principal>> for Removed {
    fn from(principals: BTreeSet<Principal>) -> Self {
        Self {
            anonymous: principals.contains(&None),
            names: principals.into_iter().flatten().collect(),
        }
    }
}

/// The sessions to end that a step of an event looks at: those whose end is
/// under way, as many again behind them, and room for a few whose connection
/// is slow to close.
pub(super) const REVOKING: usize = 4 * super::SESSION_EXPIRY_PER_TURN;

#[cfg(test)]
thread_local! {
    /// The sessions the events of this thread looked at.
    pub(super) static SESSIONS_LOOKED_AT: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// A CONNECT an event holds, with its connection.
type Held = (ConnectionGeneration, crate::codec::Connect);

/// The pause before a page the store deferred is sent again.
const PAGE_RETRY: Duration = Duration::from_millis(50);

impl Reload {
    /// Where the signals leave what they ask of this run.
    pub(super) fn requests(&self) -> Requests {
        Requests {
            reload: self.request.clone(),
            save: self.save.clone(),
            tree: self.tree.clone(),
            journal: self.journal.clone(),
        }
    }
}

impl Runtime<'_> {
    /// Answers the signals taken since the last turn that ask for something
    /// else than a stop. SIGUSR1 is Mosquitto's order to write its database:
    /// the store writes what it has not written yet, or says that nothing
    /// waits. SIGUSR2 prints Mosquitto's subscriptions for its developers:
    /// not done here, and the journal says so. SIGRTMIN opens the journal's
    /// file again, as SIGHUP does, and nothing else.
    pub(super) fn answer_signals(&mut self) -> Result<(), Failure> {
        if self.reload.save.take() {
            self.writer.save_now();
        }
        if self.reload.tree.take() {
            self.events
                .emit(
                    "signal_not_served",
                    json!({"details": {"signal": "SIGUSR2"}}),
                )
                .map_err(event_failure)?;
        }
        if self.reload.journal.take() {
            self.events.reopen_file().map_err(event_failure)?;
        }
        self.reload_if_asked()
    }

    /// For a SIGHUP raised since the last turn, opens the path of the
    /// journal's file again if it leads elsewhere, then has the other files
    /// read again (`reading`); applies what was read. A configuration file
    /// that cannot be read or parsed, or that does not say what the rules of
    /// each running listener are, changes nothing and is journalled
    /// (`policy_reload_failed`); a changed directive that cannot be reloaded
    /// is left as it was and named (`restart_required`). A broker started from
    /// its command line has no such file. During an event, what was read is
    /// kept for its end. The certificates are read again whatever becomes of
    /// the file.
    pub(super) fn reload_if_asked(&mut self) -> Result<(), Failure> {
        self.files_found()?;
        if self.reload.request.take() {
            self.events.reopen_file().map_err(event_failure)?;
            self.files_ask()?;
        }
        if self.reload.event.is_some() {
            return Ok(());
        }
        match self.reload.pending.take() {
            Some(read) => self.reload_read(read, Vec::new()).map(drop),
            None => Ok(()),
        }
    }

    /// Takes the file as it was `read` and begins its event, into which the
    /// CONNECTs `carried` (held by the event just ended) go; gives them back
    /// when no event began.
    fn reload_read(&mut self, read: FileRead, carried: Vec<Held>) -> Result<Vec<Held>, Failure> {
        let generation = self.reload.generation.wrapping_add(1);
        let accepted = match read {
            Ok(accepted) => accepted,
            Err(errors) => {
                self.reload_failed(generation, &errors)?;
                return Ok(carried);
            }
        };
        if !accepted.restart.is_empty() {
            self.events
                .emit(
                    "restart_required",
                    json!({"details": {
                        "generation": generation,
                        "directives": accepted.restart,
                    }}),
                )
                .map_err(event_failure)?;
        }
        self.reload_begin(generation, *accepted, carried)
    }

    /// The reload of `generation` read no usable file: the configuration in
    /// force stays whole.
    fn reload_failed(&mut self, generation: u64, errors: &[String]) -> Result<(), Failure> {
        let mut details = json!({
            "generation": generation,
            "errors": errors.len(),
            "effect": "the configuration in force is kept whole: nothing of the new file applies, a removed user included, until it is corrected and read again, or the broker restarted",
        });
        if let Some(first) = errors.first() {
            crate::events::insert_text(&mut details, "first", first);
        }
        self.events
            .emit("policy_reload_failed", json!({"details": details}))
            .map_err(event_failure)
    }

    /// The start of the event of a parsed file: who it affects is decided,
    /// the new password tables installed, the connections it ends closed
    /// without their Will, the planning of Wills held. The CONNECTs
    /// `carried` from the event before are judged as the connections are:
    /// one this file ends is refused, the others wait for this event's
    /// end.
    fn reload_begin(
        &mut self,
        generation: u64,
        Accepted { parsed, rules, .. }: Accepted,
        mut carried: Vec<Held>,
    ) -> Result<Vec<Held>, Failure> {
        let source = self.reload.source.as_ref().expect("a source");
        let live: Vec<Live> = self
            .peers
            .iter()
            .filter(|(_, peer)| {
                peer.version.is_some()
                    && !peer.cold.as_deref().is_some_and(|c| c.authenticating)
                    && peer.retire_code().is_none()
                    // A refusal or busy answer queued before any CONNACK is
                    // flushed, never cancelled by a later file: such a
                    // connection keeps no usable session. An established
                    // one is judged as any.
                    && (peer.connected || peer.closing().is_none())
            })
            .map(|(generation, peer)| {
                (
                    *generation,
                    peer.listener.index(),
                    peer.auth.principal().map(Box::from),
                )
            })
            .collect();
        let affected = affected(
            (
                &source.loaded.auth,
                self.reload.rules.as_deref().map(AclPolicy::rules),
            ),
            (&parsed.auth, rules.as_deref().map(AclPolicy::rules)),
            live.iter().map(|(g, l, p)| (*g, *l, p.as_deref())),
            self.owner
                .session_owners()
                .map(|(_, owner, _)| owner.map(SharedBytes::as_slice)),
        );
        let (policy, store_policy) = snapshots(
            shared(rules.as_ref()),
            parsed.auth.clone(),
            !self.reload.retain_source_ignored,
        );
        let removed_principals = affected.removed.len();
        let removed = Removed::from(affected.removed);
        let sessions = self.revoked_sessions(&removed);
        self.events
            .emit(
                "policy_reload_started",
                json!({"details": {
                    "generation": generation,
                    "removed": removed_principals,
                    "narrowed": affected.narrowed.len(),
                    "closed_connections": affected.closed.len(),
                    "revoked_sessions": sessions.len(),
                }}),
            )
            .map_err(event_failure)?;
        self.auth.install(parsed.auth.clone());
        let observed_at = self.session_now()?;
        for generation in &affected.closed {
            // Each selected connection is judged again at its own turn: the
            // close of an earlier one may have drained the inputs and
            // queued this one's refusal, which is flushed, never cancelled
            // (`live` above). A closing or retiring connection is left to
            // its close; an established one is revoked at once.
            let judged = self.peers.get(generation).is_some_and(|peer| {
                peer.retire_code().is_none() && (peer.connected || peer.closing().is_none())
            });
            // A held CONNECT this file ends is refused (not authorized);
            // the others keep their admission order.
            if let Some(index) = carried.iter().position(|(g, _)| g == generation) {
                let (_, connect) = carried.remove(index);
                if !judged {
                    continue;
                }
                self.connect_refusal(
                    *generation,
                    &Named::of(&connect),
                    "policy_reload",
                    crate::auth::gate::REFUSAL,
                    connect.max_packet_size as usize,
                )?;
                continue;
            }
            if !judged {
                continue;
            }
            if self
                .peers
                .get(generation)
                .is_some_and(|peer| !peer.connected)
            {
                self.assert_within_budget(*generation);
            }
            // Closed without its Will: the Will of a client a reload
            // removed or no longer admits is not published.
            self.latch_close_facts(
                *generation,
                "policy_reload",
                Some((None, Some(false), observed_at)),
            )?;
            self.close(*generation, "policy_reload")?;
        }
        self.owner.set_will_gated(true);
        let mut event = Event::new(
            generation,
            Some(parsed),
            false,
            (policy, store_policy),
            (rules, self.reload.rules.clone()),
            removed,
            sessions,
            affected.closed.len(),
        );
        // A carried CONNECT whose connection a close of this pass ended
        // was out of every event when it was abandoned: it goes now.
        carried.retain(|(g, _)| !self.peer_terminal(*g));
        event.held = carried;
        self.reload.event = Some(Box::new(event));
        Ok(Vec::new())
    }

    /// The total pass of start-up, after recovery and before any delivery
    /// or listener starts: no old policy exists, so every stored session is
    /// judged against the configuration in force. The sessions of owners no
    /// listener admits are ended; every queued, unstarted delivery whose
    /// target may not read it is purged. Driven to its end by the caller
    /// (`reload_progress`); running it again finds nothing.
    pub(super) fn reload_startup_begin(&mut self) -> Result<(), Failure> {
        // The rules of the file in force, read once here so that the next
        // reload compares with exactly them; a run without a file keeps the
        // rules it was given. The scopes: those the run admits with (a
        // broker started from its command line has the native one).
        let rules = match &self.reload.source {
            Some(source) => policy_of(&source.loaded.listeners)
                .map_err(|_| Failure::plain("acl_file_unreadable"))?,
            None => None,
        };
        let given = match (&rules, &self.reload.source) {
            (None, None) => self.access.clone(),
            _ => shared(rules.as_ref()),
        };
        let (policy, store_policy) = snapshots(
            given,
            self.auth.scopes().to_vec(),
            !self.reload.retain_source_ignored,
        );
        let removed: BTreeSet<Principal> = self
            .owner
            .session_owners()
            .map(|(_, owner, _)| owner.map(SharedBytes::as_slice))
            .filter(|owner| !policy.admits(*owner))
            .map(|owner| owner.map(Box::from))
            .collect();
        let removed = Removed::from(removed);
        let sessions = self.revoked_sessions(&removed);
        self.owner.set_will_gated(true);
        let old_rules = rules.clone();
        self.reload.event = Some(Box::new(Event::new(
            self.reload.generation,
            None,
            true,
            (policy, store_policy),
            (rules, old_rules),
            removed,
            sessions,
            0,
        )));
        Ok(())
    }

    /// Begins an event that replaces the access rules in force by `rules`,
    /// without a file: the deterministic schedules drive it.
    #[cfg(test)]
    pub(super) fn reload_begin_rules(&mut self, rules: Arc<AclPolicy>) {
        let snapshots = snapshots(shared(Some(&rules)), self.auth.scopes().to_vec(), true);
        self.owner.set_will_gated(true);
        self.reload.event = Some(Box::new(Event::new(
            self.reload.generation.wrapping_add(1),
            None,
            false,
            snapshots,
            (Some(rules), self.reload.rules.clone()),
            Removed::default(),
            BTreeSet::new(),
            0,
        )));
    }

    /// The sessions held now whose owner is among `removed`: a walk of the
    /// held sessions, unless nobody was removed.
    fn revoked_sessions(&self, removed: &Removed) -> BTreeSet<SessionId> {
        if removed.is_empty() {
            return BTreeSet::new();
        }
        let held = self.owner.session_owners();
        #[cfg(test)]
        SESSIONS_LOOKED_AT.with(|looked| looked.set(looked.get() + held.len() as u64));
        held.filter(|(_, owner, _)| removed.holds(owner.map(SharedBytes::as_slice)))
            .map(|(guard, _, _)| guard.session)
            .collect()
    }

    /// The guard of `session` and whether a connection is bound to it,
    /// while it is held and its owner is among `removed`.
    fn revoked_session(
        &self,
        removed: &Removed,
        session: SessionId,
    ) -> Option<(SessionGuard, bool)> {
        #[cfg(test)]
        SESSIONS_LOOKED_AT.with(|looked| looked.set(looked.get() + 1));
        let (guard, owner, bound) = self.owner.held_session(session)?;
        removed
            .holds(owner.map(SharedBytes::as_slice))
            .then_some((guard, bound))
    }

    /// The core opened `session`: the event under way ends it if its owner
    /// was removed.
    pub(super) fn reload_session_opened(&mut self, session: SessionId) {
        if let Some(event) = self.reload.event.as_deref()
            && self.revoked_session(&event.removed, session).is_some()
        {
            let event = self.reload.event.as_deref_mut().expect("an event");
            event.revoking.insert(session);
        }
    }

    /// How far the event has come: whether its policy is in force, the last
    /// delivery its purge read, whether that is over, and the sessions left.
    /// Any step of the start-up pass changes it.
    pub(super) fn reload_reached(&self) -> Option<(bool, Option<DeliveryId>, bool, usize)> {
        let event = self.reload.event.as_deref()?;
        let sessions = self.owner.session_owners().len();
        let done = event.walk == Walk::Done;
        Some((event.swapped, event.cursor(), done, sessions))
    }

    /// One step of the event, every turn while it lasts: the request is
    /// sent once everything the owner drafted before it is with the
    /// writer, its pages follow one another, the purged deliveries reach
    /// the core, the sessions of removed principals are ended; at the end
    /// the held CONNECTs and Wills go on.
    pub(super) fn reload_progress(&mut self, now: Instant) -> Result<(), Failure> {
        let Some(event) = self.reload.event.as_deref() else {
            return Ok(());
        };
        if !event.swapped {
            // Every admission drafted under the old policy (a business
            // `Persist`, of the store's ordinary lane) is with the writer
            // before the request: they commit before its purge (the
            // visibility point). A frame a full output refuses is not an
            // admission and is not waited for. Until the swap no business
            // packet is read: a steady stream of them cannot keep drafted
            // admissions in the box while the writer's lane is full.
            if self.owner.outbox().business_persists() != 0 || !self.reload_send_page()? {
                self.business_reserve = usize::MAX;
                return Ok(());
            }
            self.business_reserve = self.limits.control_reserve();
            let event = self.reload.event.as_deref_mut().expect("an event");
            event.swapped = true;
            let policy = event.policy.clone();
            self.swap_access(policy);
        } else if let Walk::Owed(_, from) = event.walk
            && from.get().is_none_or(|at| now >= at)
        {
            self.reload_send_page()?;
        }
        self.reload_revoke()?;
        let event = self.reload.event.as_deref().expect("an event");
        if !self.reload_done(event) {
            return Ok(());
        }
        // The core may hold a session whose opening was not reported yet:
        // the event ends once a walk finds none.
        let sessions = self.revoked_sessions(&event.removed);
        if sessions.is_empty() {
            return self.reload_complete();
        }
        self.reload.event.as_deref_mut().expect("an event").revoking = sessions;
        self.reload_revoke()
    }

    /// Queues the revocations that may be queued now, at most
    /// `SESSION_EXPIRY_PER_TURN`, in the order of the sessions' identities,
    /// and forgets the sessions that are gone.
    fn reload_revoke(&mut self) -> Result<(), Failure> {
        let event = self.reload.event.as_deref().expect("an event");
        let (mut revoking, mut gone) = (Vec::new(), Vec::new());
        for &session in &event.revoking {
            match self.revoked_session(&event.removed, session) {
                Some(held) => revoking.push(held),
                None => gone.push(session),
            }
            if revoking.len() == REVOKING {
                break;
            }
        }
        let event = self.reload.event.as_deref_mut().expect("an event");
        for session in gone {
            event.revoking.remove(&session);
        }
        let mut budget = super::SESSION_EXPIRY_PER_TURN;
        for (guard, bound) in revoking {
            if bound || budget == 0 || !self.revocation_queueable(guard) {
                continue;
            }
            self.queue(Input::EndAbsentSession {
                guard,
                reason: mqttiumd_contract::session::SessionEndReason::PolicyRevoked,
            })?;
            budget -= 1;
        }
        Ok(())
    }

    /// The first `REVOKING` sessions the event has still to end, with the
    /// guard of their incarnation and whether a connection is bound.
    fn reload_revocations<'a>(
        &'a self,
        event: &'a Event,
    ) -> impl Iterator<Item = (SessionGuard, bool)> + 'a {
        event
            .revoking
            .iter()
            .filter_map(|session| self.revoked_session(&event.removed, *session))
            .take(REVOKING)
    }

    /// Whether an open of a removed principal is in flight: it commits a
    /// session the core does not hold yet, which the event waits for, then
    /// revokes.
    fn reload_opening(&self, event: &Event) -> bool {
        !event.removed.is_empty()
            && self
                .owner
                .opening_owners()
                .any(|owner| event.removed.holds(owner.map(SharedBytes::as_slice)))
    }

    /// Whether the revocation of the session `guard` may be queued now:
    /// the lifecycle queue holds neither it nor a close of the session,
    /// and the core no operation of it (from the drain that took one to
    /// the store's answer).
    fn revocation_queueable(&self, guard: SessionGuard) -> bool {
        !self.lifecycle.holds(&Input::EndAbsentSession {
            guard,
            reason: mqttiumd_contract::session::SessionEndReason::PolicyRevoked,
        }) && !self.lifecycle.closes_session(guard.session)
            && !self.owner.session_operation_in_flight(guard)
            && self.lifecycle.expiries_waiting() < self.limits.capacities().sessions()
    }

    /// Whether `event` is done, but for a session its last walk may still
    /// find (`reload_progress`): its request answered to its last page, its
    /// purged deliveries with the core, no session of a removed principal
    /// left and none being opened.
    fn reload_done(&self, event: &Event) -> bool {
        event.swapped
            && event.walk == Walk::Done
            && event.expired.is_empty()
            && self.reload_revocations(event).next().is_none()
            && !self.reload_opening(event)
    }

    /// Whether the event's step (`reload_progress`) can act at once, which
    /// no producer announces: the coordinator makes another pass instead
    /// of waiting. Its request or next page can be sent; purged
    /// deliveries wait for the core; a session of a removed principal can
    /// be revoked; or the event is done (a revocation or an open that
    /// committed in the drain of the pass that just ran, after its step,
    /// or an event a second SIGHUP began at the end of the one before).
    /// A page deferred by the store waits for its instant
    /// (`reload_due`); a refusal waits for the release that wakes the
    /// coordinator.
    pub(super) fn reload_immediate_work(&self) -> bool {
        let Some(event) = self.reload.event.as_deref() else {
            return false;
        };
        if !event.swapped {
            return !event.page_blocked && self.owner.outbox().business_persists() == 0;
        }
        if (!event.page_blocked
            && matches!(event.walk, Walk::Owed(_, from) if from.get().is_none()))
            || (!event.expired.is_empty() && !event.expired_refused)
        {
            return true;
        }
        self.reload_revocations(event)
            .any(|(guard, bound)| !bound && self.revocation_queueable(guard))
            || self.reload_done(event)
    }

    /// The instant a page the store deferred is sent again (`None` while
    /// none waits, or while the writer's lane refused it: its answer
    /// wakes the coordinator).
    pub(super) fn reload_due(&self) -> Option<Instant> {
        let event = self.reload.event.as_deref()?;
        event.deferred().filter(|_| !event.page_blocked)
    }

    /// Whether the event holds purged deliveries the drain may take now.
    pub(super) fn reload_expired_ready(&self) -> bool {
        self.reload
            .event
            .as_deref()
            .is_some_and(|event| !event.expired.is_empty() && !event.expired_refused)
    }

    /// The event's next batch of purged deliveries, for the core, when the
    /// drain may take one.
    pub(super) fn reload_expired_take(&mut self) -> Option<Input> {
        let event = self
            .reload
            .event
            .as_deref_mut()
            .filter(|event| !event.expired_refused)?;
        let deliveries = event.expired.pop_front()?;
        self.reload.expired_taken = true;
        Some(Input::MessagesExpired { deliveries })
    }

    /// The core refused the event's batch `deliveries`: it goes back first,
    /// until a productive pass or a release (`reload_forget_refusal`).
    pub(super) fn reload_expired_refused(&mut self, deliveries: BoundedVec<ExpiredDelivery>) {
        let event = self
            .reload
            .event
            .as_deref_mut()
            .expect("an event holds its batch until the core takes it");
        event.expired.push_front(deliveries);
        event.expired_refused = true;
    }

    /// A productive pass, or a release: a refused batch may be tried again.
    pub(super) fn reload_forget_refusal(&mut self) {
        if let Some(event) = self.reload.event.as_deref_mut() {
            event.expired_refused = false;
        }
    }

    /// Sends the page of the reconcile request that is owed; false when the
    /// lane has no room (sent again on a later turn).
    fn reload_send_page(&mut self) -> Result<bool, Failure> {
        let event = self.reload.event.as_deref().expect("an event");
        let cursor = event.cursor();
        // The rules unchanged, the request swaps the writer's copy of the
        // policy and reads no row.
        let scope = if event.purge {
            PurgeScope::All
        } else {
            PurgeScope::Principals(Vec::new())
        };
        let request = Request::PolicyReconcile(Box::new(crate::writer::PolicyReconcile {
            generation: event.generation,
            policy: event.store_policy.clone(),
            scope,
            after: cursor,
            #[cfg(test)]
            defer: self.reload.test_deferrals > 0,
            #[cfg(test)]
            page_rows: self.reload.test_page_rows,
        }));
        match self.writer.try_send(request) {
            Ok(()) => {
                #[cfg(feature = "model-trace")]
                trace::page_sent();
                #[cfg(test)]
                {
                    self.reload.test_deferrals = self.reload.test_deferrals.saturating_sub(1);
                }
                // An accepted request is progress: the direct store's
                // answer waits in its local queue, unsignalled.
                self.progress = self.progress.wrapping_add(1);
                let event = self.reload.event.as_deref_mut().expect("an event");
                event.walk = Walk::Asked(cursor);
                event.page_blocked = false;
                Ok(true)
            }
            Err(TrySendError::Full(_)) => {
                self.reload
                    .event
                    .as_deref_mut()
                    .expect("an event")
                    .page_blocked = true;
                Ok(false)
            }
            Err(TrySendError::Disconnected(_)) => Err(Failure::plain("writer_disconnected")),
        }
    }

    /// The answer to a page of the reconcile request.
    pub(super) fn reconcile_page_done(
        &mut self,
        generation: u64,
        result: Result<PolicyPurgePage, ReadError>,
    ) -> Result<(), Failure> {
        let judged = self.clock_now();
        let retry_at = judged + PAGE_RETRY;
        let Some((event, cursor)) = (self.reload.event.as_deref_mut())
            .filter(|event| event.generation == generation)
            .and_then(|event| match event.walk {
                Walk::Asked(cursor) => Some((event, cursor)),
                Walk::Owed(..) | Walk::Done => None,
            })
        else {
            return Err(Failure::plain("unexpected_policy_reconcile_result"));
        };
        #[cfg(feature = "model-trace")]
        trace::page_answered();
        match result {
            Ok(page) => {
                event.pages += u64::from(event.purge);
                event.walk = if page.more {
                    Walk::Owed(page.next, DeferredUntil::NONE)
                } else {
                    Walk::Done
                };
                event.stalled = false;
                if !page.removed.is_empty() {
                    event.purged_obligations += page.removed.len() as u64;
                    event.expired.push_back(page.removed);
                }
                Ok(())
            }
            // Nothing was written: the same page is sent again, as often
            // as the store defers it; the new policy stays in force.
            Err(ReadError::Unavailable) => {
                event.walk = Walk::Owed(cursor, DeferredUntil::deferred(judged, retry_at));
                if std::mem::replace(&mut event.stalled, true) {
                    return Ok(());
                }
                self.events
                    .emit(
                        "policy_reload_deferred",
                        json!({"details": {
                            "generation": generation,
                            "resumed": cursor.is_some(),
                        }}),
                    )
                    .map_err(event_failure)
            }
            Err(error) => Err(Failure::read(error, ReadPhase::Maintenance)),
        }
    }

    /// The end of the event: the new configuration is the one in force,
    /// the Wills and the held CONNECTs go on, and a SIGHUP that came
    /// meanwhile is read.
    fn reload_complete(&mut self) -> Result<(), Failure> {
        let event = *self.reload.event.take().expect("an event");
        let kind = if event.startup {
            "policy_startup_pass"
        } else {
            "policy_reload_completed"
        };
        self.events
            .emit(
                kind,
                json!({"details": {
                    "generation": event.generation,
                    "closed_connections": event.closed_connections,
                    "closed_sessions": event.revoking_at_start,
                    "purged_obligations": event.purged_obligations,
                    "pages": event.pages,
                }}),
            )
            .map_err(event_failure)?;
        self.reload.generation = event.generation;
        self.reload.rules = event.rules;
        if let (Some(source), Some(parsed)) = (self.reload.source.as_mut(), event.parsed) {
            source.loaded = parsed;
        }
        // What a SIGHUP read meanwhile is applied now: its event begins
        // before the held CONNECTs go on, and holds them (the Wills stay
        // gated); they go on here only when no event began.
        let held = event.held;
        let held = match self.reload.pending.take() {
            Some(read) => self.reload_read(read, held)?,
            None => held,
        };
        if self.reload.event.is_some() {
            return Ok(());
        }
        self.owner.set_will_gated(self.stopping);
        self.continue_will_discovery()?;
        for (generation, connect) in held {
            if !self
                .peers
                .get(&generation)
                .is_some_and(|peer| peer.retire_code().is_none() && peer.closing().is_none())
            {
                continue;
            }
            self.connect_admitted(generation, connect)?;
        }
        Ok(())
    }

    /// Holds the CONNECT of `generation` until the event ends when its
    /// principal is touched by it; gives it back otherwise.
    pub(super) fn reload_hold(
        &mut self,
        generation: ConnectionGeneration,
        connect: crate::codec::Connect,
    ) -> Option<crate::codec::Connect> {
        let principal = self.peers.get(&generation).map(|peer| peer.auth.clone());
        match (self.reload.event.as_deref_mut(), principal) {
            (Some(event), Some(principal)) if event.touches(principal.principal()) => {
                event.held.push((generation, connect));
                None
            }
            _ => Some(connect),
        }
    }

    /// Whether the event under way touches the principal of the
    /// connection `generation` (`Event::touches`).
    pub(super) fn reload_touches(&self, generation: ConnectionGeneration) -> bool {
        self.reload.event.as_deref().is_some_and(|event| {
            self.peers
                .get(&generation)
                .is_some_and(|peer| event.touches(peer.auth.principal()))
        })
    }

    /// An open whose CONNECT was admitted before the event began, of a
    /// principal it touches, met where it would go on (its Will barrier
    /// answered, or taken from the lifecycle queue): it leaves its session
    /// request and waits with the CONNECTs the event holds, answered busy
    /// at its deadline like them. Gives it back otherwise.
    pub(super) fn reload_rehold(
        &mut self,
        generation: ConnectionGeneration,
        connect: crate::codec::Connect,
    ) -> Option<crate::codec::Connect> {
        if !self.reload_touches(generation) {
            return Some(connect);
        }
        self.session_requests.remove_of(generation);
        self.will_connects.remove(&generation);
        if let Some(peer) = self.peers.get_mut(&generation) {
            peer.pending = false;
        }
        self.closes_may_settle();
        self.reload
            .event
            .as_deref_mut()
            .expect("an event")
            .held
            .push((generation, connect));
        None
    }

    /// The connection `generation` is gone: a CONNECT the event holds for
    /// it is forgotten, so the event never holds more CONNECTs than there
    /// are live connections.
    pub(super) fn reload_forget(&mut self, generation: ConnectionGeneration) {
        if let Some(event) = self.reload.event.as_deref_mut() {
            event.held.retain(|(g, _)| *g != generation);
        }
    }

    /// Whether a CONNECT the event holds names the ClientID `client`.
    pub(super) fn reload_holds_client(&self, client: &[u8]) -> bool {
        self.reload.event.as_deref().is_some_and(|event| {
            event
                .held
                .iter()
                .any(|(_, connect)| connect.client_id.as_slice() == client)
        })
    }

    /// Whether the CONNECT of `generation` is held for the event (tests).
    #[cfg(test)]
    pub(super) fn reload_holds(&self, generation: ConnectionGeneration) -> bool {
        self.reload
            .event
            .as_deref()
            .is_some_and(|event| event.held.iter().any(|(g, _)| *g == generation))
    }

    /// Tests: how many CONNECTs the event under way holds.
    #[cfg(test)]
    pub(super) fn reload_held_count(&self) -> usize {
        self.reload
            .event
            .as_deref()
            .map_or(0, |event| event.held.len())
    }

    /// Tests: the pages of the event under way: whether one waits for its
    /// answer, whether the purge has a cursor, how many deliveries it has
    /// purged, and whether a deferred page waits for its retry.
    #[cfg(test)]
    pub(super) fn reload_pages(&self) -> Option<(bool, bool, u64, bool)> {
        self.reload.event.as_deref().map(|event| {
            (
                event.asked(),
                event.cursor().is_some(),
                event.purged_obligations,
                event.deferred().is_some(),
            )
        })
    }

    /// The CONNECT of `generation` the event holds, taken out of the hold;
    /// the others keep their order, that of their admission (two of one
    /// ClientID are admitted in it at the event's end).
    pub(super) fn reload_release(
        &mut self,
        generation: ConnectionGeneration,
    ) -> Option<crate::codec::Connect> {
        let event = self.reload.event.as_deref_mut()?;
        let index = event.held.iter().position(|(g, _)| *g == generation)?;
        Some(event.held.remove(index).1)
    }
}

/// The configuration file a reload reads again, and what it held when it
/// was last applied.
#[derive(Clone)]
pub struct Source {
    pub path: PathBuf,
    pub loaded: ParsedConfig,
    /// The ports that the command line (`-p`) gives a file that names no
    /// listener; none without it.
    pub ports: Vec<u16>,
}

impl Source {
    /// The command line gives the file these ports, now and at each reload.
    pub fn on_ports(&mut self, ports: Vec<u16>) {
        completed(&mut self.loaded, &ports);
        self.ports = ports;
    }
}

/// Adds to what the file says, `parsed`, the `ports` of the command line.
fn completed(parsed: &mut ParsedConfig, ports: &[u16]) {
    if !ports.is_empty() && crate::config::names_no_listener(&parsed.listeners) {
        crate::config::on_ports(&mut parsed.listeners, &mut parsed.auth, ports);
    }
}

/// What a reload read of the configuration file: what the running listeners
/// take of it, or the errors for which nothing of it applies.
pub(super) type FileRead = Result<Box<Accepted>, Vec<String>>;

/// A configuration file read again, that the running listeners may take.
pub(super) struct Accepted {
    /// Its listeners in the order of those that run (`for_running`).
    pub(super) parsed: ParsedConfig,
    rules: Option<Arc<AclPolicy>>,
    /// The directives whose change waits for a restart.
    restart: Vec<&'static str>,
}

/// The configuration file to read again, and what it is read against.
pub(super) struct FileToRead {
    path: PathBuf,
    ports: Vec<u16>,
    running: Arc<ParsedConfig>,
    /// The rules in force on the running listeners.
    runs: Vec<ListenerAuth>,
}

impl FileToRead {
    /// Reads the file, and the password and access files it names: all that a
    /// reload does before it looks at who is connected.
    pub(super) fn read(&self) -> FileRead {
        let one = |error| vec![error];
        let (report, parsed) = crate::config::check_file(&self.path).map_err(one)?;
        let mut parsed = parsed.ok_or_else(|| report.refusals())?;
        completed(&mut parsed, &self.ports);
        let parsed = for_running(&self.running, &self.runs, parsed).map_err(one)?;
        Ok(Box::new(Accepted {
            rules: policy_of(&parsed.listeners).map_err(one)?,
            restart: restart_required(&self.running, &parsed),
            parsed,
        }))
    }
}

impl Runtime<'_> {
    /// The configuration file that a SIGHUP reads again, if there is one.
    pub(super) fn file_to_read(&mut self) -> Option<FileToRead> {
        let source = self.reload.source.as_ref()?;
        let running = self
            .reload
            .running
            .get_or_insert_with(|| Arc::new(source.loaded.clone()));
        Some(FileToRead {
            path: source.path.clone(),
            ports: source.ports.clone(),
            running: Arc::clone(running),
            runs: self.auth.scopes().to_vec(),
        })
    }
}

/// The snapshot the coordinator holds for `rules` and `scopes`, and the
/// one the writer's store holds (`acl::writer_policy`).
fn snapshots(
    rules: SharedAccess,
    scopes: Vec<ListenerAuth>,
    check_retain_source: bool,
) -> (SharedAccess, SharedAccess) {
    let policy: SharedAccess = Arc::new(ScopedPolicy::new(rules, scopes));
    let store = crate::auth::acl::writer_policy(policy.clone(), check_retain_source);
    (policy, store)
}

/// `rules` as the snapshot's rules: `AllowAll` without an `acl_file`.
fn shared(rules: Option<&Arc<AclPolicy>>) -> SharedAccess {
    match rules {
        Some(rules) => rules.clone(),
        None => Arc::new(mqttiumd_contract::access::AllowAll),
    }
}

/// A live connection as a reload judges it: its key, its listener, its
/// principal.
type Live = (ConnectionGeneration, usize, Option<Box<[u8]>>);

/// A principal: a user name, or None for the shared anonymous one.
pub(crate) type Principal = Option<Box<[u8]>>;

/// `parsed` as the listeners that run take it: its blocks in their order
/// (`running`: the file as read at the start; `runs`: their rules in force),
/// the blocks of listeners that do not run after them.
///
/// The access rules of a file are taken only if every running listener is,
/// as it runs, the listener that they were written for: the block with its
/// own port and address, wherever it stands, which gives it the same
/// settings among those that who may enter relies on and that only a start
/// applies (`Admission`).
///
/// # Errors
/// A running listener has no such block, or several, or its block changes
/// one of these settings: the rules written there would be applied to
/// another listener than the one meant, and could open it.
fn for_running(
    running: &ParsedConfig,
    runs: &[ListenerAuth],
    mut parsed: ParsedConfig,
) -> Result<ParsedConfig, String> {
    let mut order = Vec::with_capacity(parsed.listeners.len());
    for (index, listener) in running.listeners.iter().enumerate() {
        let scope = crate::auth::gate::scope_in(runs, index);
        let refused = |why: String| {
            let bind = listener.bind.describe();
            Err(format!(
                "the file's listener port {} ({bind}) {why}",
                listener.port
            ))
        };
        let mut own = (0..parsed.listeners.len()).filter(|&index| {
            let block = &parsed.listeners[index];
            block.port == listener.port && block.bind == listener.bind
        });
        let (Some(index), None) = (own.next(), own.next()) else {
            return refused(
                "is running, and the file must have it once, with this port and this address: a listener is moved or removed by a restart"
                    .to_owned(),
            );
        };
        let block = &parsed.listeners[index];
        let changed = |(name, admission, field): &(&'static str, Admission, TlsField)| {
            let (runs, new) = (field(&listener.transport), field(&block.transport));
            match admission {
                Admission::No => false,
                Admission::Presence => runs.is_some() != new.is_some(),
                Admission::Value => runs != new,
            }
            .then_some(*name)
        };
        let changed: Vec<&str> = TLS_DIRECTIVES.iter().filter_map(changed).collect();
        if !changed.is_empty() {
            return refused(format!(
                "is running without this change of `{}`, and who may enter relies on it: a restart applies it",
                changed.join("`, `")
            ));
        }
        // Clients enter by their certificate alone, asked for by the file or
        // by the command line: the listener keeps its rules.
        if !scope.offered {
            let rules = &block.security;
            if rules.allow_anonymous == Some(true)
                || rules.password_file.is_some()
                || rules.acl_file.is_some()
            {
                return refused(
                    "takes clients by their certificate alone (the TLS options of the command line): the file cannot give it `allow_anonymous true`, `password_file` or `acl_file`"
                        .to_owned(),
                );
            }
            parsed.auth[index] = scope.clone();
        }
        order.push(index);
    }
    let added = (0..parsed.listeners.len()).filter(|index| !order.contains(index));
    let order: Vec<usize> = order.iter().copied().chain(added).collect();
    parsed.listeners = order.iter().map(|&i| parsed.listeners[i].clone()).collect();
    parsed.auth = order.iter().map(|&i| parsed.auth[i].clone()).collect();
    Ok(parsed)
}

/// The scope of `listener` in `scopes`, as `AuthState::scope` reads it.
fn scope_of(scopes: &[ListenerAuth], listener: usize) -> ListenerAuth {
    crate::auth::gate::scope_in(scopes, listener).clone()
}

/// Whether a connection of `principal` on `listener`, admitted under `old`,
/// was verified against a password-file line that `new` no longer holds
/// identically. A connection admitted without a file and now judged with
/// one was verified against no line.
fn line_changed(old: &ListenerAuth, new: &ListenerAuth, principal: Option<&[u8]>) -> bool {
    let (Some(name), Some(newer)) = (principal, &new.passwords) else {
        return false;
    };
    let Ok(name) = std::str::from_utf8(name) else {
        return false;
    };
    old.passwords
        .as_ref()
        .is_none_or(|older| !older.same_line(newer, name))
}

/// What a reload does to whom.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Affected<K> {
    /// Admitted by no listener, or a name that was only claimed when the
    /// reload makes names verified: connections closed, sessions erased.
    pub removed: BTreeSet<Principal>,
    /// The connections closed without their Will: those of the removed,
    /// of a principal its own listener no longer admits, and of a user
    /// whose password-file line changed.
    pub closed: Vec<K>,
    /// May have lost a right: their unreadable queued deliveries are purged.
    pub narrowed: BTreeSet<Principal>,
}

impl<K> Affected<K> {
    /// Whether the reload changes nothing for anybody.
    #[cfg(test)]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.removed.is_empty() && self.closed.is_empty() && self.narrowed.is_empty()
    }
}

/// Who the change from `old` to `new` affects. `live` lists each
/// connection (its key, its listener, its principal); `owners` the owner
/// of each stored session.
#[must_use]
pub(crate) fn affected<'a, K: Copy>(
    old: (&[ListenerAuth], Option<&AclRules>),
    new: (&[ListenerAuth], Option<&AclRules>),
    live: impl IntoIterator<Item = (K, usize, Option<&'a [u8]>)> + Clone,
    owners: impl IntoIterator<Item = Option<&'a [u8]>>,
) -> Affected<K> {
    let listeners = new.0.len().max(1);
    // A name the new scopes do not verify admits nobody once one of them
    // verifies names (`claimed_name_is_principal`).
    let claimed = crate::auth::gate::claimed_name_is_principal(new.0);
    // Names become verified: every name that owns something now was only
    // claimed, so none stands for the verified user of that name.
    let claims_end = !claimed && crate::auth::gate::claimed_name_is_principal(old.0);
    let admitted_anywhere =
        |p: Option<&[u8]>| (0..listeners).any(|l| scope_of(new.0, l).admits(p, claimed));
    let mut out = Affected {
        removed: BTreeSet::new(),
        closed: Vec::new(),
        narrowed: BTreeSet::new(),
    };
    let principals: BTreeSet<Option<&[u8]>> = live
        .clone()
        .into_iter()
        .map(|(_, _, p)| p)
        .chain(owners)
        .collect();
    for principal in principals {
        if !admitted_anywhere(principal) || (claims_end && principal.is_some()) {
            out.removed.insert(principal.map(Box::from));
        } else if crate::auth::acl::narrowed(old.1, new.1, principal) {
            out.narrowed.insert(principal.map(Box::from));
        }
    }
    for (key, listener, principal) in live {
        let (was, is) = (scope_of(old.0, listener), scope_of(new.0, listener));
        if !is.admits(principal, claimed) || line_changed(&was, &is, principal) {
            out.closed.push(key);
        }
    }
    out
}

/// What a listener's transport holds of each TLS directive, `None` where
/// it holds nothing of it.
type TlsField = fn(&ListenerTransport) -> Option<TlsValue<'_>>;

/// A value one TLS directive gives a listener.
#[derive(PartialEq)]
enum TlsValue<'a> {
    Path(&'a std::path::Path),
    Floor(crate::security::TlsFloor),
    Flag(bool),
}

/// What a change of a directive that only a start applies does to who may
/// enter: a reload refuses the file whose change does something
/// (`for_running`), and names the others (`restart_required`).
enum Admission {
    No,
    /// Its presence decides: whether the listener speaks TLS at all.
    Presence,
    Value,
}

/// The TLS directives, each with what it does to who may enter, and what it
/// gives a listener's transport: TLS itself and its certificate
/// (`certfile`), its key, its lowest version, client certificates required,
/// their authority and their pinned identities.
const TLS_DIRECTIVES: [(&str, Admission, TlsField); 6] = [
    ("certfile", Admission::Presence, |t| match t {
        ListenerTransport::Plain => None,
        ListenerTransport::ServerOnly { cert, .. } => Some(TlsValue::Path(cert.as_path())),
        ListenerTransport::Pinned(files) => Some(TlsValue::Path(&files.cert)),
    }),
    ("keyfile", Admission::No, |t| match t {
        ListenerTransport::Plain => None,
        ListenerTransport::ServerOnly { key, .. } => Some(TlsValue::Path(key.as_path())),
        ListenerTransport::Pinned(files) => Some(TlsValue::Path(&files.key)),
    }),
    ("tls_version", Admission::No, |t| match t {
        ListenerTransport::ServerOnly { floor, .. } => Some(TlsValue::Floor(*floor)),
        _ => None,
    }),
    ("require_certificate", Admission::Value, |t| {
        Some(TlsValue::Flag(matches!(t, ListenerTransport::Pinned(_))))
    }),
    ("cafile", Admission::Value, |t| match t {
        ListenerTransport::Pinned(files) => Some(TlsValue::Path(&files.client_ca)),
        _ => None,
    }),
    ("mqttiumd_identities", Admission::Value, |t| match t {
        ListenerTransport::Pinned(files) => Some(TlsValue::Path(&files.identities)),
        _ => None,
    }),
];

/// The directives whose change a reload cannot apply, as the families the
/// file sets them by: each is left as it was and named in a
/// `restart_required` record. Everything but `allow_anonymous`,
/// `password_file` and `acl_file`, and `certfile` and `keyfile`: whether a
/// listener has them at all is another matter (`for_running`).
#[must_use]
pub(crate) fn restart_required(old: &ParsedConfig, new: &ParsedConfig) -> Vec<&'static str> {
    let mut changed = Vec::new();
    let mut check = |differs: bool, name: &'static str| {
        if differs {
            changed.push(name);
        }
        differs
    };
    let listeners_differ = !old
        .listeners
        .iter()
        .map(|l| (l.port, &l.bind))
        .eq(new.listeners.iter().map(|l| (l.port, &l.bind)));
    // Each listener's own directives, listener by listener (a listener
    // added or removed is `listener`).
    let pairs = || old.listeners.iter().zip(&new.listeners);
    let any = |differs: &dyn Fn(
        &crate::security::ParsedListener,
        &crate::security::ParsedListener,
    ) -> bool| { pairs().any(|(a, b)| differs(a, b)) };
    check(listeners_differ, "listener");
    let of_the_start = |name: &str| !matches!(name, "certfile" | "keyfile");
    for (name, _, field) in TLS_DIRECTIVES
        .into_iter()
        .filter(|(name, ..)| of_the_start(name))
    {
        check(
            any(&|a, b| field(&a.transport) != field(&b.transport)),
            name,
        );
    }
    check(
        old.db != new.db
            || old.storage_mode != new.storage_mode
            || old.require_existing_db != new.require_existing_db,
        "persistence",
    );
    let log_dest_none = old.settings.log_dest_none != new.settings.log_dest_none;
    check(
        old.events != new.events || old.sinks != new.sinks || log_dest_none,
        "log_dest",
    );
    let log_type_none = old.settings.log_type_none != new.settings.log_type_none;
    check(
        old.event_level != new.event_level || log_type_none,
        "log_type",
    );
    // The broker's bound follows from these and from its sessions, which
    // have their own directive.
    check(
        !old.listeners
            .iter()
            .map(|l| l.max_connections)
            .eq(new.listeners.iter().map(|l| l.max_connections)),
        "max_connections",
    );
    check(
        any(&|a, b| a.websocket.is_some() != b.websocket.is_some()),
        "protocol",
    );
    let asks = |differs: fn(&WebSocket, &WebSocket) -> bool| {
        pairs().any(|(a, b)| match (&a.websocket, &b.websocket) {
            (Some(a), Some(b)) => differs(a, b),
            _ => false,
        })
    };
    check(asks(|a, b| a.origins != b.origins), "websockets_origin");
    check(
        asks(|a, b| a.request_bytes != b.request_bytes),
        "packet_buffer_size",
    );
    check(
        any(&|a, b| a.max_topic_alias != b.max_topic_alias),
        "max_topic_alias",
    );
    check(old.io_threads != new.io_threads, "mqttiumd_io_threads");
    check(
        any(&|a, b| a.versions != b.versions),
        "accept_protocol_versions",
    );
    check(
        any(&|a, b| a.security.allow_zero_length_clientid != b.security.allow_zero_length_clientid),
        "allow_zero_length_clientid",
    );
    check(
        any(&|a, b| a.security.auto_id_prefix != b.security.auto_id_prefix),
        "auto_id_prefix",
    );
    check(old.user != new.user, "user");
    let (s, t) = (&old.settings, &new.settings);
    // These two settings are named above, with the lines they come from.
    let mut named = log_dest_none || log_type_none;
    named |= check(
        s.applied().window() != t.applied().window(),
        "max_inflight_messages",
    );
    named |= check(
        s.max_queued_messages != t.max_queued_messages,
        "max_queued_messages",
    );
    named |= check(
        s.message_size_limit != t.message_size_limit,
        "message_size_limit",
    );
    named |= check(
        s.connection_messages != t.connection_messages,
        "connection_messages",
    );
    named |= check(s.pid_file != t.pid_file, "pid_file");
    named |= check(s.max_packet_size != t.max_packet_size, "max_packet_size");
    named |= check(
        s.check_retain_source != t.check_retain_source,
        "check_retain_source",
    );
    named |= check(
        s.persistent_client_expiration != t.persistent_client_expiration,
        "persistent_client_expiration",
    );
    named |= check(s.max_keepalive != t.max_keepalive, "max_keepalive");
    named |= check(s.sys_interval != t.sys_interval, "sys_interval");
    named |= check(s.log_timestamp != t.log_timestamp, "log_timestamp");
    named |= check(
        s.stored_messages_limit != t.stored_messages_limit,
        "mqttiumd_stored_messages_limit",
    );
    named |= check(
        s.clean_session_messages_limit != t.clean_session_messages_limit,
        "mqttiumd_clean_session_messages_limit",
    );
    named |= check(
        s.transit_messages_limit != t.transit_messages_limit,
        "mqttiumd_transit_messages_limit",
    );
    named |= check(
        s.bounds.clock.trusted != t.bounds.clock.trusted,
        "mqttiumd_clock_trusted",
    );
    for native in crate::settings::NATIVE {
        named |= check((native.get)(s) != (native.get)(t), native.directive);
    }
    // A setting added later and not named above is still never applied
    // silently. The start-up warnings are not a directive: each follows
    // from directives that reload or are named above, and two settings
    // compare equal whatever their warnings.
    check(s != t && !named, "settings");
    changed
}

/// Tests: the event's batches of purged deliveries not yet with the core,
/// and whether the core refused the first since the last productive pass.
#[cfg(test)]
impl Runtime<'_> {
    pub(super) fn reload_expired_held(&self) -> Option<(usize, bool)> {
        self.reload
            .event
            .as_deref()
            .map(|event| (event.expired.len(), event.expired_refused))
    }
}

#[cfg(test)]
mod tests;
