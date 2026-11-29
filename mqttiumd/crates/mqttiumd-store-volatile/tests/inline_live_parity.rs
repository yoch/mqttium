//! Representation parity of live one-to-one QoS 1 inline claims.
//!
//! A fresh QoS 1 admission with exactly one exact live target that it claims
//! inline (`ClaimedPublication`, zero inbound exchange-slot cost) is the
//! dominant shape of the volatile pairs load. These tests drive such rows,
//! interleaved with general rows (multi-target, separately claimed,
//! expiring), through `VolatileStore`, `MemoryStore` and `SqliteStore` and
//! require identical replies, pages, cursors, errors and snapshots, before
//! and after the subscriber's PUBACK, across snapshot reopen, takeover,
//! duplicate retries, message expiry and `LogStore` replay.
//!
//! Each test also checks, through `VolatileStore::compact_live_rows`, that
//! the volatile store really held those claims as single inline rows. The
//! first admission of a scope is never strictly fresh (it sets the scope's
//! high-water mark), so it stays general; a test that needs its first claim
//! compact admits a general row first.
//!
//! Fixture trap: `World::admission` builds QoS 2 admissions, which hold an
//! inbound exchange slot; `qos1_admission` below rewrites them to QoS 1 with
//! no inbound exchange cost so the claimed row is the one-to-one QoS 1 shape.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use mqttiumd_contract::capacity::{ExchangeSlots, PayloadBytes, ReceiptSlots, References};
use mqttiumd_contract::command::{
    AdmitPublication, ClaimDelivery, ClaimedPublication, Command, ConsumeDelivery, FinishDelivery,
    FrozenRecipe, InlineClaim, Recipe,
};
use mqttiumd_contract::ids::{
    DeliveryId, OutboundPacketId, PublicationId, Revision, SessionId, StoreIncarnation,
};
use mqttiumd_contract::message_expiry::{
    ExpireDelivery, ExpiringAdmission, ExpiringPublication, MarkDeliveryStarted, MessageExpiry,
    MessageTime,
};
use mqttiumd_contract::outcome::{
    CommitFacts, RejectReason, StoreOutcome, StoreReply, StoreViolation,
};
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::retained::{RetainMask, RetainedPublication};
use mqttiumd_contract::session::{
    SessionAction, SessionEndReason, SessionExpiry, SessionGuard, SessionLifecycle,
};
use mqttiumd_lab::store::conformance::{
    self, World, accounts_match_what_is_held, fixture_limits, operation_id, publication_id,
};
use mqttiumd_lab::store::durable::MemoryStore;
use mqttiumd_lab::store::retained_conformance::expiry::at;
use mqttiumd_store_api::{
    Applied, DurableState, DurableStore, Limits, MessageExpirySweep, ReadBudget, ReadError,
    RecoveryCursor, RecoveryPage, RecoveryRefused, SessionClockReading, WorkPage,
};
use mqttiumd_store_sqlite::SqliteStore;
use mqttiumd_store_volatile::{LogStore, VolatileHandle, VolatileStore};

static NEXT: AtomicU64 = AtomicU64::new(0);

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-inline-live-{name}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).expect("isolated directory");
    dir
}

fn limits() -> Limits {
    let mut limits = fixture_limits();
    limits.payload_bytes = PayloadBytes::new(64 * 1024);
    limits.references = References::new(64);
    limits.exchange_slots = ExchangeSlots::new(32);
    limits.receipt_slots = ReceiptSlots::new(1024);
    limits
}

fn packet(id: u16) -> OutboundPacketId {
    OutboundPacketId::new(id).expect("non-zero packet id")
}

fn frozen(recipe: Recipe, payload: Option<SharedBytes>) -> Command {
    Command {
        recipe: FrozenRecipe::freeze(recipe).expect("well formed"),
        payload,
    }
}

fn delivery(publication: PublicationId, index: u32) -> DeliveryId {
    DeliveryId { publication, index }
}

/// A QoS 1 admission (no inbound exchange slot) of `payload` towards
/// `targets`, every target granted QoS 1, live and exact.
fn qos1_admission<S>(w: &World<S>, seq: u64, payload: &[u8], targets: &[SessionId]) -> Command {
    conformance::altered(&w.admission(seq, seq as u16, payload, targets), |admit| {
        admit.qos = Qos::AtLeastOnce;
        admit.costs.exchange_slots = ExchangeSlots::ZERO;
    })
}

fn admission_of(command: &Command) -> AdmitPublication {
    let Recipe::AdmitPublication(admit) =
        Recipe::decode_canonical(&command.recipe.to_canonical_bytes(), 16, 65535).unwrap()
    else {
        panic!("expected AdmitPublication");
    };
    admit
}

/// The one-to-one QoS 1 shape: one exact live target, claimed inline.
fn claimed<S>(w: &World<S>, seq: u64, out: u16, payload: &[u8], target: SessionId) -> Command {
    let base = qos1_admission(w, seq, payload, &[target]);
    frozen(
        Recipe::ClaimedPublication(ClaimedPublication {
            admission: admission_of(&base),
            claim: InlineClaim {
                target_index: 0,
                packet_id: packet(out),
            },
        }),
        base.payload,
    )
}

/// A non-retained QoS 1 admission with a message expiry (general rows).
fn expiring<S>(
    w: &World<S>,
    seq: u64,
    payload: &[u8],
    targets: &[SessionId],
    expiry: MessageExpiry,
) -> Command {
    let base = qos1_admission(w, seq, payload, targets);
    frozen(
        Recipe::ExpiringPublication(ExpiringPublication {
            admission: ExpiringAdmission::Qos12(RetainedPublication {
                admission: admission_of(&base),
                retain_targets: RetainMask::EMPTY,
            }),
            expiry,
        }),
        base.payload,
    )
}

fn finish_recipe<S>(
    w: &World<S>,
    seq: u64,
    publication: u64,
    target: SessionId,
    out: u16,
    claim: u64,
) -> FinishDelivery {
    FinishDelivery {
        operation: operation_id(w.epoch, seq),
        delivery: delivery(publication_id(w.epoch, publication), 0),
        target,
        target_revision: Revision::new(1),
        packet_id: packet(out),
        claim: operation_id(w.epoch, claim),
    }
}

/// The finish (PUBACK) of the inline claim of admission `publication`.
fn finish<S>(w: &World<S>, seq: u64, publication: u64, target: SessionId, out: u16) -> Command {
    frozen(
        Recipe::FinishDelivery(finish_recipe(w, seq, publication, target, out, publication)),
        None,
    )
}

fn claim_delivery<S>(
    w: &World<S>,
    seq: u64,
    publication: u64,
    index: u32,
    target: SessionId,
    out: u16,
) -> Command {
    frozen(
        Recipe::ClaimDelivery(ClaimDelivery {
            operation: operation_id(w.epoch, seq),
            delivery: delivery(publication_id(w.epoch, publication), index),
            target,
            target_revision: Revision::new(1),
            packet_id: packet(out),
        }),
        None,
    )
}

fn open<S>(w: &World<S>, seq: u64, client: &[u8], guard: SessionGuard, clean: bool) -> Command {
    frozen(
        Recipe::SessionLifecycle(SessionLifecycle {
            operation: operation_id(w.epoch, seq),
            action: SessionAction::Open {
                client_id: SharedBytes::copy_from(client, 64).unwrap(),
                expected: Some(guard),
                clean_start: clean,
                expiry: SessionExpiry::Never,
            },
        }),
        None,
    )
}

fn committed(reply: &Applied) -> CommitFacts {
    match reply.reply {
        StoreReply::Outcome(StoreOutcome::Committed(facts)) => facts,
        ref other => panic!("not committed: {other:?}"),
    }
}

fn rejected(reason: RejectReason) -> StoreReply {
    StoreReply::Outcome(StoreOutcome::RejectedCertain(reason))
}

fn copy_database(from: &Path, to: &Path) {
    std::fs::copy(from, to).expect("copy snapshot database");
    for suffix in ["-wal", "-shm"] {
        let side = PathBuf::from(format!("{}{suffix}", from.display()));
        if side.exists() {
            std::fs::copy(&side, format!("{}{suffix}", to.display())).expect("copy sidecar");
        }
    }
}

/// The same fixture on the three stores; every call is compared.
struct Trio {
    vol: World<VolatileStore>,
    mem: World<MemoryStore>,
    sql: World<SqliteStore>,
    dir: PathBuf,
}

impl Drop for Trio {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl Trio {
    fn new(name: &str) -> Self {
        let dir = temp_dir(name);
        let path = dir.join("sql.sqlite");
        let limits = limits();
        let trio = Self {
            vol: World::with_limits(&VolatileStore::create, limits),
            mem: World::with_limits(&MemoryStore::create, limits),
            sql: World::with_limits(
                &|incarnation, lim| SqliteStore::create(&path, incarnation, lim).expect("sqlite"),
                limits,
            ),
            dir,
        };
        assert_eq!((trio.vol.b, trio.vol.c), (trio.sql.b, trio.sql.c));
        assert_eq!((trio.vol.b, trio.vol.c), (trio.mem.b, trio.mem.c));
        trio.same();
        trio
    }

    fn apply(&mut self, command: &Command) -> Applied {
        let vol = self.vol.store.apply(command);
        assert_eq!(vol, self.mem.store.apply(command), "memory reply differs");
        assert_eq!(vol, self.sql.store.apply(command), "sqlite reply differs");
        self.same();
        vol
    }

    fn commit(&mut self, command: &Command) -> CommitFacts {
        let reply = self.apply(command);
        assert!(reply.committed_now, "{reply:?}");
        committed(&reply)
    }

    fn refuse(&mut self, command: &Command, reason: RejectReason) {
        let reply = self.apply(command);
        assert_eq!(reply.reply, rejected(reason));
    }

    fn same(&self) -> DurableState {
        let vol = self.vol.store.snapshot();
        assert_eq!(vol, self.mem.store.snapshot(), "memory snapshot differs");
        assert_eq!(vol, self.sql.store.snapshot(), "sqlite snapshot differs");
        let state = vol.expect("snapshot");
        accounts_match_what_is_held(&state).expect("accounts match what is held");
        state
    }

    fn clock(&mut self, now: MessageTime) {
        let reading = SessionClockReading {
            domain: now.domain,
            tick: now.tick,
        };
        let expected = self.vol.store.snapshot().unwrap().session_clock;
        let vol = self.vol.store.checkpoint_session_clock(expected, reading);
        assert_eq!(
            vol,
            self.mem.store.checkpoint_session_clock(expected, reading)
        );
        assert_eq!(
            vol,
            self.sql.store.checkpoint_session_clock(expected, reading)
        );
        vol.expect("clock checkpoint");
    }

    fn work(
        &self,
        session: SessionId,
        after: Option<DeliveryId>,
        limit: usize,
        budget: ReadBudget,
    ) -> Result<WorkPage, ReadError> {
        let vol = self
            .vol
            .store
            .read_work_with_budget(session, after, limit, budget);
        let mem = self
            .mem
            .store
            .read_work_with_budget(session, after, limit, budget);
        let sql = self
            .sql
            .store
            .read_work_with_budget(session, after, limit, budget);
        assert_eq!(
            vol, mem,
            "memory work page differs at {after:?}/{limit}/{budget:?}"
        );
        assert_eq!(
            vol, sql,
            "sqlite work page differs at {after:?}/{limit}/{budget:?}"
        );
        vol
    }

    fn recover(
        &self,
        cursor: Option<RecoveryCursor>,
        limit: usize,
        budget: ReadBudget,
    ) -> Result<RecoveryPage, RecoveryRefused> {
        let vol = self.recover_vs_memory(cursor, limit, budget);
        let sql = self.sql.store.recover_with_budget(cursor, limit, budget);
        assert_eq!(
            vol, sql,
            "sqlite recovery page differs at {cursor:?}/{limit}"
        );
        vol
    }

    /// Recovery at a tight budget, compared with the reference store only:
    /// `SqliteStore` meters recovery pages by a formula of its own and
    /// refuses some byte budgets the two in-memory stores accept (seen on
    /// the unchanged tree, rows of every kind).
    fn recover_vs_memory(
        &self,
        cursor: Option<RecoveryCursor>,
        limit: usize,
        budget: ReadBudget,
    ) -> Result<RecoveryPage, RecoveryRefused> {
        let vol = self.vol.store.recover_with_budget(cursor, limit, budget);
        let mem = self.mem.store.recover_with_budget(cursor, limit, budget);
        assert_eq!(
            vol, mem,
            "memory recovery page differs at {cursor:?}/{limit}/{budget:?}"
        );
        vol
    }

    fn expire(
        &mut self,
        now: MessageTime,
        after: Option<PublicationId>,
        limit: u32,
    ) -> Result<MessageExpirySweep, ReadError> {
        let vol = self.vol.store.expire_messages(now, after, limit);
        assert_eq!(vol, self.mem.store.expire_messages(now, after, limit));
        assert_eq!(vol, self.sql.store.expire_messages(now, after, limit));
        self.same();
        vol
    }

    /// Pages the work of `session` at `limit`, comparing each page, and
    /// returns every item's delivery in page order.
    fn page_all_work(&self, session: SessionId, limit: usize) -> Vec<DeliveryId> {
        let mut seen = Vec::new();
        let mut after = None;
        loop {
            let page = self
                .work(session, after, limit, ReadBudget::PAGE)
                .expect("work page");
            assert!(page.items.len() <= limit);
            seen.extend(page.items.as_slice().iter().map(|item| item.delivery));
            match page.next {
                Some(next) => after = Some(next),
                None => return seen,
            }
        }
    }

    /// Scans byte and row budgets around the edge of the first work page
    /// after `after` and requires the three stores to agree on each; returns
    /// whether both an accepted and a refused budget were seen.
    fn work_budget_edge(
        &self,
        session: SessionId,
        after: Option<DeliveryId>,
        limit: usize,
    ) -> bool {
        let base = ReadBudget::PAGE;
        let full = self.work(session, after, limit, base).expect("page");
        let bytes: usize = full
            .items
            .as_slice()
            .iter()
            .map(|item| 256 + item.topic.len() + item.payload.len())
            .sum();
        let rows = full.items.len();
        let (mut ok, mut refused) = (false, false);
        for max_bytes in bytes.saturating_sub(3)..=bytes + 3 {
            for max_rows in [rows.saturating_sub(1), rows, rows + 1] {
                let budget = ReadBudget {
                    max_rows,
                    max_bytes,
                    max_field_bytes: base.max_field_bytes.min(max_bytes),
                };
                match self.work(session, after, limit, budget) {
                    Ok(_) => ok = true,
                    Err(_) => refused = true,
                }
            }
        }
        ok && refused
    }

    /// Pages the recovery inventory at `limit`, scanning each page's byte
    /// budget edge; returns every fact in order.
    fn page_all_recovery(&self, limit: usize) -> usize {
        let mut cursor = None;
        let mut facts = 0;
        loop {
            for max_bytes in (limit * 128).saturating_sub(2)..=limit * 128 + 48 {
                for max_rows in [limit - 1, limit] {
                    let _ = self.recover_vs_memory(
                        cursor,
                        limit,
                        ReadBudget {
                            max_rows,
                            max_bytes,
                            max_field_bytes: max_bytes,
                        },
                    );
                }
            }
            let page = self
                .recover(cursor, limit, ReadBudget::PAGE)
                .expect("recovery page");
            facts += page.facts.len();
            match page.next {
                Some(next) => cursor = Some(next),
                None => return facts,
            }
        }
    }

    /// The smallest snapshot byte and row budgets the volatile store accepts;
    /// the reference store must agree on them and on one less. `SqliteStore`
    /// meters snapshots by a formula of its own (it refuses some budgets the
    /// two in-memory stores accept, on the unchanged tree too), so it is
    /// compared at the default budget only (`same`).
    fn snapshot_budget_edge(&self) {
        let fits = |max_bytes: usize| {
            let budget = ReadBudget {
                max_bytes,
                ..ReadBudget::SNAPSHOT
            };
            let vol = self.vol.store.snapshot_with_budget(budget);
            assert_eq!(vol, self.mem.store.snapshot_with_budget(budget));
            vol.is_ok()
        };
        let (mut low, mut high) = (0usize, 1usize << 24);
        assert!(fits(high));
        while low + 1 < high {
            let mid = low + (high - low) / 2;
            if fits(mid) {
                high = mid;
            } else {
                low = mid;
            }
        }
        assert!(fits(high) && !fits(high - 1));
        let rows = |max_rows: usize| {
            let budget = ReadBudget {
                max_rows,
                ..ReadBudget::SNAPSHOT
            };
            let vol = self.vol.store.snapshot_with_budget(budget);
            assert_eq!(vol, self.mem.store.snapshot_with_budget(budget));
            vol.is_ok()
        };
        let (mut low, mut high) = (0usize, 4096usize);
        assert!(rows(high));
        while low + 1 < high {
            let mid = low + (high - low) / 2;
            if rows(mid) {
                high = mid;
            } else {
                low = mid;
            }
        }
        assert!(rows(high) && !rows(high - 1));
    }
}

/// Live inline claims interleaved with general rows for one subscriber: work
/// pages, recovery pages and snapshots agree at limits 1 and 2 and at the
/// exact and one-short budgets, before and after each PUBACK.
#[test]
fn live_inline_claims_page_recover_and_snapshot_like_sqlite_and_memory() {
    let mut t = Trio::new("pages");
    let (b, c) = (t.vol.b, t.vol.c);
    // The first admission of the scope stays general; the separate claim
    // (a command that moves inline rows to the general tables) comes before
    // the compact rows so that they stay compact.
    t.commit(&claimed(&t.vol, 1, 11, b"compact-one", b));
    t.commit(&qos1_admission(&t.vol, 2, b"general-two", &[b, c]));
    t.commit(&claim_delivery(&t.vol, 4, 2, 0, b, 13));
    t.commit(&claimed(&t.vol, 3, 12, b"compact-three", b));
    t.commit(&claimed(&t.vol, 5, 14, b"compact-five", c));
    t.commit(&qos1_admission(&t.vol, 6, b"general-six", &[b]));
    t.commit(&claimed(&t.vol, 7, 15, b"compact-seven-longer", b));
    assert_eq!(t.vol.store.compact_live_rows(), 3, "compact path not taken");

    for round in 0..4 {
        for limit in [1, 2] {
            let all = t.page_all_work(b, limit);
            assert_eq!(all, t.page_all_work(b, 8));
            let _ = t.page_all_work(c, limit);
            let mut edges = 0;
            let starts = std::iter::once(None).chain(all.iter().copied().map(Some));
            for after in starts.take(all.len()) {
                if t.work_budget_edge(b, after, limit) {
                    edges += 1;
                }
            }
            assert!(all.is_empty() || edges > 0, "no budget edge reached");
            let facts = t.page_all_recovery(limit);
            assert!(facts > 0);
        }
        t.snapshot_budget_edge();
        match round {
            0 => {
                t.commit(&finish(&t.vol, 20, 3, b, 12));
                assert_eq!(t.vol.store.compact_live_rows(), 2, "finished in place");
            }
            1 => {
                let f = frozen(
                    Recipe::FinishDelivery(FinishDelivery {
                        operation: operation_id(t.vol.epoch, 21),
                        delivery: delivery(publication_id(t.vol.epoch, 2), 0),
                        target: b,
                        target_revision: Revision::new(1),
                        packet_id: packet(13),
                        claim: operation_id(t.vol.epoch, 4),
                    }),
                    None,
                );
                t.commit(&f);
                t.commit(&finish(&t.vol, 22, 5, c, 14));
                assert_eq!(t.vol.store.compact_live_rows(), 1);
            }
            2 => {
                t.commit(&finish(&t.vol, 23, 1, b, 11));
                t.commit(&finish(&t.vol, 24, 7, b, 15));
            }
            _ => {}
        }
    }
    let state = t.same();
    assert!(state.outbound.is_empty());
    assert_eq!(state.accounts.exchange_slots, ExchangeSlots::ZERO);
    assert_eq!(t.vol.store.compact_live_rows(), 0);
}

/// A snapshot taken before the subscriber's PUBACK reopens as SQLite and as
/// a volatile store with the same claim, packet identifier, payload and
/// accounts, and the delivery finishes exactly once on each.
#[test]
fn a_snapshot_before_the_puback_reopens_and_finishes_once() {
    let dir = temp_dir("snapshot-puback");
    let path = dir.join("store.sqlite");
    let limits = limits();
    let handle =
        VolatileHandle::open_or_create(&path, StoreIncarnation::new(1), limits, None, false)
            .expect("volatile handle");
    let mut vol = World::prepare(handle);
    let mut mem = World::with_limits(&MemoryStore::create, limits);
    let (b, c) = (vol.b, vol.c);
    let commands = [
        qos1_admission(&vol, 1, b"general", &[b, c]),
        claimed(&vol, 2, 11, b"before-puback", b),
        claimed(&vol, 3, 11, b"other-target", c),
    ];
    for command in &commands {
        let reply = vol.store.apply(command);
        assert!(reply.committed_now, "{reply:?}");
        assert_eq!(reply, mem.store.apply(command));
    }
    assert_eq!(vol.store.compact_live_rows(), 2, "compact path not taken");
    let expected = vol.store.snapshot().expect("snapshot");
    assert_eq!(Ok(&expected), mem.store.snapshot().as_ref());
    vol.store.save_snapshot().expect("save snapshot");
    let epoch = vol.epoch;
    drop(vol);

    let sql_path = dir.join("copy-sql.sqlite");
    let vol_path = dir.join("copy-vol.sqlite");
    copy_database(&path, &sql_path);
    copy_database(&path, &vol_path);
    let mut sql = SqliteStore::open(&sql_path).expect("reopen as sqlite");
    let mut reopened =
        VolatileHandle::open_or_create(&vol_path, StoreIncarnation::new(9), limits, None, true)
            .expect("reopen as volatile");
    assert_eq!(sql.snapshot().as_ref(), Ok(&expected));
    assert_eq!(reopened.snapshot().as_ref(), Ok(&expected));

    for session in [b, c] {
        let page = reopened.read_work(session, None, 8);
        assert_eq!(page, sql.read_work(session, None, 8));
        assert_eq!(page, mem.store.read_work(session, None, 8));
    }
    let page = reopened.read_work(b, None, 8).expect("work");
    let item = &page.items.as_slice()[1];
    assert_eq!(item.delivery, delivery(publication_id(epoch, 2), 0));
    assert_eq!(item.payload.as_slice(), b"before-puback");
    let claim = item.claim.expect("inline claim survives the snapshot");
    assert_eq!(claim.packet_id, packet(11));
    assert_eq!(claim.operation, operation_id(epoch, 2));
    assert_eq!(
        reopened.recover(None, 64),
        sql.recover(None, 64),
        "recovery after reopen"
    );

    let fin = frozen(
        Recipe::FinishDelivery(FinishDelivery {
            operation: operation_id(epoch, 10),
            delivery: delivery(publication_id(epoch, 2), 0),
            target: b,
            target_revision: Revision::new(1),
            packet_id: packet(11),
            claim: operation_id(epoch, 2),
        }),
        None,
    );
    let first = reopened.apply(&fin);
    assert!(first.committed_now);
    assert_eq!(first, sql.apply(&fin));
    assert_eq!(first, mem.store.apply(&fin));
    let again = reopened.apply(&fin);
    assert!(!again.committed_now);
    assert_eq!(again.reply, first.reply);
    assert_eq!(again, sql.apply(&fin));
    let second = frozen(
        Recipe::FinishDelivery(FinishDelivery {
            operation: operation_id(epoch, 11),
            ..match fin.recipe.get() {
                Recipe::FinishDelivery(f) => *f,
                _ => unreachable!(),
            }
        }),
        None,
    );
    let refused = reopened.apply(&second);
    assert_eq!(refused.reply, rejected(RejectReason::PreconditionFailed));
    assert_eq!(refused, sql.apply(&second));
    assert_eq!(refused, mem.store.apply(&second));
    let after = reopened.snapshot().expect("snapshot");
    assert_eq!(sql.snapshot().as_ref(), Ok(&after));
    assert_eq!(mem.store.snapshot().as_ref(), Ok(&after));
    accounts_match_what_is_held(&after).expect("accounts");
    drop(reopened);
    drop(sql);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Across a takeover, a stale PUBACK (old claim, packet identifier or
/// revision) is refused and the right one finishes once; a clean start
/// cancels only the old target's work, and closing the last target returns
/// every exchange, reference and payload byte.
#[test]
fn takeover_refuses_a_stale_ack_and_clean_start_cancels_only_its_target() {
    let mut t = Trio::new("takeover");
    let (b, c) = (t.vol.b, t.vol.c);
    t.commit(&claimed(&t.vol, 1, 11, b"to-b", b));
    t.commit(&claimed(&t.vol, 2, 11, b"to-c", c));
    t.commit(&qos1_admission(&t.vol, 3, b"to-both", &[b, c]));
    t.commit(&claimed(&t.vol, 4, 12, b"to-b-again", b));
    assert_eq!(t.vol.store.compact_live_rows(), 2, "compact path not taken");
    t.commit(&open(
        &t.vol,
        5,
        b"p1-b",
        SessionGuard {
            session: b,
            opened_by: None,
        },
        false,
    ));
    let stale = finish_recipe(&t.vol, 6, 1, b, 11, 1);
    let wrongs = [
        FinishDelivery {
            claim: operation_id(t.vol.epoch, 2),
            ..stale
        },
        FinishDelivery {
            packet_id: packet(12),
            ..stale
        },
        FinishDelivery {
            target_revision: Revision::new(2),
            ..stale
        },
        FinishDelivery { target: c, ..stale },
    ];
    for (op, wrong) in (30..).zip(wrongs) {
        let wrong = FinishDelivery {
            operation: operation_id(t.vol.epoch, op),
            ..wrong
        };
        t.refuse(
            &frozen(Recipe::FinishDelivery(wrong), None),
            RejectReason::PreconditionFailed,
        );
    }
    let good = FinishDelivery {
        operation: operation_id(t.vol.epoch, 7),
        ..stale
    };
    t.commit(&frozen(Recipe::FinishDelivery(good), None));
    t.refuse(
        &frozen(
            Recipe::FinishDelivery(FinishDelivery {
                operation: operation_id(t.vol.epoch, 8),
                ..good
            }),
            None,
        ),
        RejectReason::PreconditionFailed,
    );
    assert_eq!(t.page_all_work(b, 1).len(), 2);

    // Clean start of c cancels c's inline and general work, not b's.
    let before = t.same();
    t.commit(&open(
        &t.vol,
        9,
        b"p1-c",
        SessionGuard {
            session: c,
            opened_by: None,
        },
        true,
    ));
    let after = t.same();
    let held = |state: &DurableState, s: SessionId| {
        state
            .obligations
            .values()
            .filter(|record| record.target == s)
            .count()
    };
    assert_eq!(held(&before, c), 2);
    assert_eq!(held(&after, c), 0);
    assert_eq!(held(&after, b), held(&before, b));
    assert_eq!(t.page_all_work(b, 2).len(), 2);

    // Closing b ends its remaining inline and general work.
    t.commit(&frozen(
        Recipe::SessionLifecycle(SessionLifecycle {
            operation: operation_id(t.vol.epoch, 10),
            action: SessionAction::Close {
                guard: SessionGuard {
                    session: b,
                    opened_by: Some(operation_id(t.vol.epoch, 5)),
                },
                reason: SessionEndReason::Disconnect,
            },
        }),
        None,
    ));
    let end = t.same();
    assert!(end.obligations.is_empty(), "{:?}", end.obligations);
    assert!(end.outbound.is_empty());
    assert_eq!(end.accounts.exchange_slots, ExchangeSlots::ZERO);
    assert_eq!(end.accounts.references, References::new(0));
    assert_eq!(end.accounts.payload_bytes, PayloadBytes::new(0));
}

/// A retried live inline claim returns its original facts; a changed payload
/// byte or recipe field is a mismatch; its packet identifier is reserved
/// until the PUBACK and reusable after it.
#[test]
fn a_retried_live_inline_claim_returns_its_facts_or_a_mismatch() {
    let mut t = Trio::new("retry");
    let (b, c) = (t.vol.b, t.vol.c);
    t.commit(&qos1_admission(&t.vol, 1, b"sets-the-scope", &[c]));
    let original = claimed(&t.vol, 2, 11, b"retry-body", b);
    let facts = t.commit(&original);
    assert_eq!(t.vol.store.compact_live_rows(), 1, "compact path not taken");
    let check_retry = |t: &mut Trio, facts: CommitFacts, live: bool| {
        let again = t.apply(&original);
        assert!(!again.committed_now);
        assert_eq!(
            again.reply,
            StoreReply::Outcome(StoreOutcome::Committed(facts))
        );
        let mut bytes = b"retry-body".to_vec();
        bytes[0] ^= 1;
        let changed_byte = Command {
            recipe: original.recipe.clone(),
            payload: Some(SharedBytes::copy_from(&bytes, 1024).unwrap()),
        };
        // Changed bytes are a mismatch while the payload is held; once the
        // PUBACK freed it no store can compare them and all three return the
        // original facts.
        let reply = t.apply(&changed_byte);
        if live {
            assert_eq!(
                reply.reply,
                StoreReply::Violation(StoreViolation::RecipeMismatch)
            );
        } else {
            assert_eq!(
                reply.reply,
                StoreReply::Outcome(StoreOutcome::Committed(facts))
            );
        }
        let changed_field = claimed(&t.vol, 2, 12, b"retry-body", b);
        let reply = t.apply(&changed_field);
        assert_eq!(
            reply.reply,
            StoreReply::Violation(StoreViolation::RecipeMismatch)
        );
    };
    check_retry(&mut t, facts, true);
    // Collision on (b, 11) while live.
    t.refuse(
        &claimed(&t.vol, 3, 11, b"collides", b),
        RejectReason::PreconditionFailed,
    );
    assert_eq!(
        t.vol.store.compact_live_rows(),
        1,
        "retries kept the inline row"
    );
    t.refuse(
        &claim_delivery(&t.vol, 4, 2, 0, b, 12),
        RejectReason::PreconditionFailed,
    );
    t.commit(&finish(&t.vol, 5, 2, b, 11));
    check_retry(&mut t, facts, false);
    // Reuse of the released packet identifier.
    t.commit(&claimed(&t.vol, 6, 11, b"reuses", b));
    assert_eq!(t.vol.store.compact_live_rows(), 1, "reuse is compact again");
    t.commit(&finish(&t.vol, 7, 6, b, 11));
    assert_eq!(t.vol.store.compact_live_rows(), 0, "finished in place");
}

/// Every command but the finish addressed to a live inline delivery is
/// refused as by SQLite and leaves it intact.
#[test]
fn other_delivery_commands_on_a_live_inline_claim_are_refused_like_sqlite() {
    let mut t = Trio::new("refusals");
    let (b, c) = (t.vol.b, t.vol.c);
    t.clock(at(0));
    t.commit(&qos1_admission(&t.vol, 1, b"sets-the-scope", &[c]));
    t.commit(&claimed(&t.vol, 2, 11, b"live", b));
    assert_eq!(t.vol.store.compact_live_rows(), 1, "compact path not taken");
    let d = delivery(publication_id(t.vol.epoch, 2), 0);
    let fin = finish_recipe(&t.vol, 8, 2, b, 11, 2);
    let epoch = t.vol.epoch;
    let commands = [
        claim_delivery(&t.vol, 3, 2, 0, b, 12),
        frozen(
            Recipe::MarkDeliveryStarted(MarkDeliveryStarted {
                operation: operation_id(epoch, 4),
                delivery: d,
                target: b,
                target_revision: Revision::new(1),
                packet_id: packet(11),
                claim: operation_id(epoch, 2),
            }),
            None,
        ),
        frozen(
            Recipe::PreparePubrel(FinishDelivery {
                operation: operation_id(epoch, 5),
                ..fin
            }),
            None,
        ),
        frozen(
            Recipe::ExpireDelivery(ExpireDelivery {
                finish: FinishDelivery {
                    operation: operation_id(epoch, 6),
                    ..fin
                },
                expiry: MessageExpiry {
                    observed: at(0),
                    interval: 1,
                },
                observed: at(5),
            }),
            None,
        ),
        frozen(
            Recipe::ConsumeDelivery(ConsumeDelivery {
                operation: operation_id(epoch, 7),
                delivery: d,
                target: b,
                target_revision: Revision::new(1),
            }),
            None,
        ),
    ];
    for command in &commands {
        t.refuse(command, RejectReason::PreconditionFailed);
    }
    assert_eq!(t.page_all_work(b, 1), vec![d]);
    t.commit(&frozen(Recipe::FinishDelivery(fin), None));
}

/// The message expiry sweep pages across non-expiring inline rows and
/// expiring general rows at limit 1 like SQLite and the reference store:
/// next, more, removals and accounts, pages removing nothing included.
#[test]
fn expiry_pages_cross_inline_and_expiring_rows_like_sqlite_and_memory() {
    let mut t = Trio::new("expiry");
    let (b, c) = (t.vol.b, t.vol.c);
    t.clock(at(0));
    let short = MessageExpiry {
        observed: at(0),
        interval: 2,
    };
    let long = MessageExpiry {
        observed: at(0),
        interval: 100,
    };
    t.commit(&claimed(&t.vol, 1, 11, b"compact-1", b));
    t.commit(&expiring(&t.vol, 2, b"short-2", &[b], short));
    t.commit(&claimed(&t.vol, 3, 11, b"compact-3", c));
    t.commit(&expiring(&t.vol, 4, b"short-4", &[b, c], short));
    t.commit(&claimed(&t.vol, 5, 12, b"compact-5", b));
    t.commit(&expiring(&t.vol, 6, b"long-6", &[c], long));
    assert_eq!(t.vol.store.compact_live_rows(), 2, "compact path not taken");
    for now in [at(1), at(5)] {
        for limit in [1, 2] {
            let mut after = None;
            let mut pages = 0;
            loop {
                let sweep = t.expire(now, after, limit).expect("sweep");
                pages += 1;
                if !sweep.more {
                    break;
                }
                after = sweep.next;
                assert!(pages < 32);
            }
        }
    }
    let state = t.same();
    assert_eq!(state.outbound.len(), 3);
    t.commit(&finish(&t.vol, 7, 1, b, 11));
    t.commit(&finish(&t.vol, 8, 3, c, 11));
    t.commit(&finish(&t.vol, 9, 5, b, 12));
}

/// `LogStore` replays committed live inline claims and a partial finish:
/// the reopened store matches SQLite, resumes the remaining claims and
/// finishes them once.
#[test]
fn log_store_replays_live_inline_claims_and_partial_finishes() {
    let dir = temp_dir("log-replay");
    let log_path = dir.join("log.sqlite");
    let sql_path = dir.join("sql.sqlite");
    let limits = limits();
    let mut log = World::with_limits(
        &|incarnation, lim| {
            let mut store =
                LogStore::open_or_create(&log_path, incarnation, lim, None, false).expect("log");
            store.set_checkpoint_bytes(64 * 1024 * 1024);
            store
        },
        limits,
    );
    let mut sql = World::with_limits(
        &|incarnation, lim| SqliteStore::create(&sql_path, incarnation, lim).expect("sqlite"),
        limits,
    );
    let (b, c) = (log.b, log.c);
    let commands = [
        claimed(&log, 1, 11, b"log-one", b),
        claimed(&log, 2, 11, b"log-two", c),
        qos1_admission(&log, 3, b"log-general", &[b, c]),
        claimed(&log, 4, 12, b"log-four", b),
        finish(&log, 5, 1, b, 11),
    ];
    for command in &commands {
        let reply = log.store.apply(command);
        assert!(reply.committed_now, "{reply:?}");
        assert_eq!(reply, sql.store.apply(command));
    }
    assert_eq!(
        log.store.store().compact_live_rows(),
        2,
        "compact path not taken"
    );
    let expected = sql.store.snapshot().expect("sqlite snapshot");
    assert_eq!(log.store.snapshot().as_ref(), Ok(&expected));
    let epoch = log.epoch;
    drop(log);
    let mut reopened =
        LogStore::open_or_create(&log_path, StoreIncarnation::new(77), limits, None, true)
            .expect("reopen log");
    assert_eq!(reopened.snapshot().as_ref(), Ok(&expected));
    for session in [b, c] {
        assert_eq!(
            reopened.read_work(session, None, 8),
            sql.store.read_work(session, None, 8)
        );
    }
    let w = World {
        store: (),
        producer: sql.producer,
        b,
        c,
        epoch,
        route_revision: sql.route_revision,
    };
    for command in [finish(&w, 6, 2, c, 11), finish(&w, 7, 4, b, 12)] {
        let reply = reopened.apply(&command);
        assert!(reply.committed_now, "{reply:?}");
        assert_eq!(reply, sql.store.apply(&command));
        let again = reopened.apply(&command);
        assert!(!again.committed_now);
        assert_eq!(again, sql.store.apply(&command));
    }
    assert_eq!(reopened.snapshot(), sql.store.snapshot());
    drop(reopened);
    drop(sql);
    let _ = std::fs::remove_dir_all(&dir);
}
