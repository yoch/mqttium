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

use mqttiumd_contract::capacity::{BoundedVec, ExchangeSlots, PayloadBytes, References};
use mqttiumd_contract::command::{
    AdmitPublication, ChangeSubscriptions, ClaimDelivery, ClaimedPublication, Command,
    ConsumeDelivery, FinishDelivery, FrozenRecipe, InlineClaim, Recipe,
};
use mqttiumd_contract::ids::{
    DeliveryId, LogicalOwnerId, OperationId, OperationSeq, OutboundPacketId, PayloadId, PayloadSeq,
    PublicationId, PublicationSeq, RequestId, RequestSeq, Revision, RunEpoch, SessionId,
    StoreIncarnation,
};
use mqttiumd_contract::message_expiry::{
    ExpireDelivery, ExpiringAdmission, ExpiringPublication, MarkDeliveryStarted, MessageExpiry,
    MessageTime,
};
use mqttiumd_contract::opening::OpeningOutcome;
use mqttiumd_contract::outcome::{
    CommitFacts, RejectReason, StoreOutcome, StoreReply, StoreViolation,
};
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::pubsub::{SubscriptionChange, WorkCursor, WorkItem};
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
    Applied, Budget, Durability, DurableState, DurableStore, ExpiryCursor, Limits,
    MessageExpirySweep, ReadBudget, ReadError, ReceiptLimit, RecoveryCursor, RecoveryPage,
    RecoveryRefused, SessionClockReading, Shares, WorkPage,
};
use mqttiumd_store_sqlite::SqliteStore;
use mqttiumd_store_volatile::{AdmissionPaths, LogStore, VolatileHandle, VolatileStore};

const PAGE_BYTES: u64 = ReadBudget::PAGE.max_bytes as u64;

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
    limits.budget = Budget::of(64 * 1024);
    limits.references = Shares::of(64);
    limits.exchange_slots = ExchangeSlots::new(32);
    limits.receipt_slots = ReceiptLimit::of(1024);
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
    match reply.reply() {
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
        assert!(reply.committed_now(), "{reply:?}");
        committed(&reply)
    }

    fn refuse(&mut self, command: &Command, reason: RejectReason) {
        let reply = self.apply(command);
        assert_eq!(reply.reply(), rejected(reason));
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
        after: Option<WorkCursor>,
        limit: usize,
        bytes: u64,
    ) -> Result<WorkPage, ReadError> {
        let vol = self
            .vol
            .store
            .read_work_within(session, after, limit, bytes);
        let mem = self
            .mem
            .store
            .read_work_within(session, after, limit, bytes);
        let sql = self
            .sql
            .store
            .read_work_within(session, after, limit, bytes);
        assert_eq!(
            vol, mem,
            "memory work page differs at {after:?}/{limit}/{bytes}"
        );
        assert_eq!(
            vol, sql,
            "sqlite work page differs at {after:?}/{limit}/{bytes}"
        );
        vol
    }

    /// A page of the three stores: `cursor` is that of the two in-memory
    /// stores, `sql_cursor` that of `SqliteStore`, whose reads are numbered
    /// apart: it is not asked every page they are (`recover_vs_memory`).
    /// The pages agree but for that number. Returns the page and the next
    /// cursor of `SqliteStore`.
    fn recover(
        &self,
        cursor: Option<RecoveryCursor>,
        sql_cursor: Option<RecoveryCursor>,
        limit: usize,
        budget: ReadBudget,
    ) -> Result<(RecoveryPage, Option<RecoveryCursor>), RecoveryRefused> {
        let place = |next: Option<RecoveryCursor>| next.map(|c| (c.revision(), c.position()));
        let vol = self.recover_vs_memory(cursor, limit, budget);
        let sql = self
            .sql
            .store
            .recover_with_budget(sql_cursor, limit, budget);
        assert_eq!(
            vol.as_ref().map(|page| (&page.facts, place(page.next))),
            sql.as_ref().map(|page| (&page.facts, place(page.next))),
            "sqlite recovery page differs at {cursor:?}/{limit}"
        );
        Ok((vol?, sql?.next))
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
        after: Option<ExpiryCursor>,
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
    fn page_all_work(&self, session: SessionId, limit: usize) -> Vec<WorkCursor> {
        let mut seen = Vec::new();
        let mut after = None;
        loop {
            let page = self
                .work(session, after, limit, PAGE_BYTES)
                .expect("work page");
            assert!(page.items.len() <= limit);
            seen.extend(page.items.as_slice().iter().map(WorkItem::cursor));
            match page.next {
                Some(next) => after = Some(next),
                None => return seen,
            }
        }
    }

    /// The deliveries of [`Self::page_all_work`].
    fn deliveries(&self, session: SessionId) -> Vec<DeliveryId> {
        let work = self.page_all_work(session, 1);
        work.iter().map(|cursor| cursor.delivery).collect()
    }

    /// Reads the first page after `after` with every bound around the end of
    /// each of its rows: the three stores agree, and the page ends before the
    /// first row that does not fit, with what it needs. Returns whether some
    /// page was cut.
    fn work_page_ends(&self, session: SessionId, after: Option<WorkCursor>, limit: usize) -> bool {
        let full = self
            .work(session, after, limit, PAGE_BYTES)
            .expect("page")
            .items;
        let rows: Vec<u64> = full
            .as_slice()
            .iter()
            .map(|item| 256 + (item.topic.len() + item.payload.len()) as u64)
            .collect();
        for whole in 0..=rows.len() {
            let end: u64 = rows[..whole].iter().sum();
            for bytes in end.saturating_sub(1)..=end + 1 {
                let page = self.work(session, after, limit, bytes).expect("page");
                let mut total = 0;
                let fit = rows
                    .iter()
                    .take_while(|&&row| {
                        total += row;
                        total <= bytes
                    })
                    .count();
                assert_eq!(page.items.as_slice(), &full.as_slice()[..fit]);
                assert_eq!(page.left_out, rows.get(fit).copied().unwrap_or(0));
                if fit < rows.len() {
                    let last = page.items.as_slice().last();
                    assert_eq!(page.next, last.map(WorkItem::cursor));
                }
            }
        }
        !rows.is_empty()
    }

    /// Pages the recovery inventory at `limit`, scanning each page's byte
    /// budget edge; returns every fact in order.
    fn page_all_recovery(&self, limit: usize) -> usize {
        let (mut cursor, mut sql_cursor) = (None, None);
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
            let (page, sql_next) = self
                .recover(cursor, sql_cursor, limit, ReadBudget::PAGE)
                .expect("recovery page");
            sql_cursor = sql_next;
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
                if t.work_page_ends(b, after, limit) {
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
        assert!(reply.committed_now(), "{reply:?}");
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
    assert!(first.committed_now());
    assert_eq!(first, sql.apply(&fin));
    assert_eq!(first, mem.store.apply(&fin));
    let again = reopened.apply(&fin);
    assert!(!again.committed_now());
    assert_eq!(again.reply(), first.reply());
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
    assert_eq!(refused.reply(), rejected(RejectReason::PreconditionFailed));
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
        assert!(!again.committed_now());
        assert_eq!(
            again.reply(),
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
                reply.reply(),
                StoreReply::Violation(StoreViolation::RecipeMismatch)
            );
        } else {
            assert_eq!(
                reply.reply(),
                StoreReply::Outcome(StoreOutcome::Committed(facts))
            );
        }
        let changed_field = claimed(&t.vol, 2, 12, b"retry-body", b);
        let reply = t.apply(&changed_field);
        assert_eq!(
            reply.reply(),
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
    assert_eq!(t.deliveries(b), vec![d]);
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
        assert!(reply.committed_now(), "{reply:?}");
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
        assert!(reply.committed_now(), "{reply:?}");
        assert_eq!(reply, sql.store.apply(&command));
        let again = reopened.apply(&command);
        assert!(!again.committed_now());
        assert_eq!(again, sql.store.apply(&command));
    }
    assert_eq!(reopened.snapshot(), sql.store.snapshot());
    drop(reopened);
    drop(sql);
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// Lot 12 S1b: the inline row's fallbacks, its untested inputs, and its scope
// (reopen, epoch opening, other owners, other sessions' traffic).
// ---------------------------------------------------------------------------

/// Builds the store's own (incarnation, epoch, owner) identities for
/// `owner`, so that a second owner admits in the same epoch.
fn owned_ids(
    epoch: RunEpoch,
    owner: u32,
    seq: u64,
) -> (OperationId, RequestId, PublicationId, PayloadId) {
    let incarnation = conformance::INCARNATION;
    let owner = LogicalOwnerId::new(u64::from(owner));
    (
        OperationId::new(incarnation, epoch, owner, OperationSeq::new(seq)),
        RequestId::new(incarnation, epoch, owner, RequestSeq::new(seq)),
        PublicationId::new(incarnation, epoch, owner, PublicationSeq::new(seq)),
        PayloadId::new(incarnation, epoch, owner, PayloadSeq::new(seq)),
    )
}

/// `claimed` under the identities of `owner`.
fn claimed_by<S>(
    w: &World<S>,
    owner: u32,
    seq: u64,
    out: u16,
    payload: &[u8],
    target: SessionId,
) -> Command {
    let base = qos1_admission(w, seq, payload, &[target]);
    let (operation, request, publication, payload_id) = owned_ids(w.epoch, owner, seq);
    let altered = conformance::altered(&base, |admit| {
        admit.operation = operation;
        admit.request = request;
        admit.publication = publication;
        admit.payload.id = payload_id;
        let mut targets: Vec<_> = admit.targets.as_slice().to_vec();
        for target in &mut targets {
            target.delivery.publication = publication;
        }
        admit.targets =
            mqttiumd_contract::command::TargetVec::from_slice(&targets, targets.len()).unwrap();
    });
    frozen(
        Recipe::ClaimedPublication(ClaimedPublication {
            admission: admission_of(&altered),
            claim: InlineClaim {
                target_index: 0,
                packet_id: packet(out),
            },
        }),
        altered.payload,
    )
}

fn subscribe_change(
    epoch: RunEpoch,
    seq: u64,
    session: SessionId,
    route_revision: Revision,
    topic: &[u8],
    subscribe: bool,
) -> Command {
    let mut changes = BoundedVec::with_capacity(1).unwrap();
    changes
        .try_push(SubscriptionChange {
            topic: SharedBytes::copy_from(topic, 128).unwrap(),
            subscribe,
        })
        .unwrap();
    frozen(
        Recipe::ChangeSubscriptions(ChangeSubscriptions {
            operation: operation_id(epoch, seq),
            session,
            session_revision: Revision::new(1),
            route_revision,
            changes,
        }),
        None,
    )
}

fn open_new(epoch: RunEpoch, seq: u64, client: &[u8], clean: bool) -> Command {
    frozen(
        Recipe::SessionLifecycle(SessionLifecycle {
            operation: operation_id(epoch, seq),
            action: SessionAction::Open {
                client_id: SharedBytes::copy_from(client, 64).unwrap(),
                expected: None,
                clean_start: clean,
                expiry: SessionExpiry::Never,
            },
        }),
        None,
    )
}

impl Trio {
    fn set_route_revision(&mut self, revision: Revision) {
        self.vol.route_revision = revision;
        self.mem.route_revision = revision;
        self.sql.route_revision = revision;
    }

    /// Opens the next epoch on the three stores and moves the fixtures to it.
    fn open_next_epoch(&mut self) -> RunEpoch {
        let epoch = conformance::open(&mut self.vol.store);
        assert_eq!(epoch, conformance::open(&mut self.mem.store));
        assert_eq!(epoch, conformance::open(&mut self.sql.store));
        self.vol.epoch = epoch;
        self.mem.epoch = epoch;
        self.sql.epoch = epoch;
        self.same();
        epoch
    }

    fn paths(&self) -> AdmissionPaths {
        self.vol.store.admission_paths()
    }
}

/// How a wrong PUBACK differs from the right one.
type WrongFinish = fn(FinishDelivery, &World<VolatileStore>) -> FinishDelivery;

/// A PUBACK that names a live compact row with a wrong packet identifier, a
/// wrong claim or another active session moves that row to the general
/// tables and is refused as by SQLite and the reference store; the right
/// PUBACK then finishes it once.
#[test]
fn a_wrong_puback_on_a_live_compact_row_is_refused_like_sqlite() {
    let mut t = Trio::new("wrong-puback");
    let (b, c) = (t.vol.b, t.vol.c);
    t.commit(&qos1_admission(&t.vol, 1, b"sets-the-scope", &[c]));
    let wrongs: [(u64, WrongFinish); 3] = [
        (2, |f, _| FinishDelivery {
            packet_id: packet(19),
            ..f
        }),
        (3, |f, w| FinishDelivery {
            claim: operation_id(w.epoch, 1),
            ..f
        }),
        (4, |f, w| FinishDelivery { target: w.c, ..f }),
    ];
    for (seq, wrong) in wrongs {
        let out = 10 + seq as u16;
        t.commit(&claimed(&t.vol, seq, out, b"live", b));
        assert_eq!(t.vol.store.compact_live_rows(), 1, "compact path not taken");
        let right = finish_recipe(&t.vol, 100 + seq, seq, b, out, seq);
        let wrong = FinishDelivery {
            operation: operation_id(t.vol.epoch, 200 + seq),
            ..wrong(right, &t.vol)
        };
        t.refuse(
            &frozen(Recipe::FinishDelivery(wrong), None),
            RejectReason::PreconditionFailed,
        );
        assert_eq!(
            t.vol.store.compact_live_rows(),
            0,
            "the refused PUBACK moved its row to the general tables"
        );
        assert_eq!(t.page_all_work(b, 1).len(), 1);
        t.commit(&frozen(Recipe::FinishDelivery(right), None));
        t.refuse(
            &frozen(
                Recipe::FinishDelivery(FinishDelivery {
                    operation: operation_id(t.vol.epoch, 300 + seq),
                    ..right
                }),
                None,
            ),
            RejectReason::PreconditionFailed,
        );
        assert!(t.page_all_work(b, 1).is_empty());
    }
}

/// Each delivery command other than the finish meets a compact row of its
/// own (a fresh fixture per command) and is refused as by SQLite.
#[test]
fn each_other_delivery_command_meets_a_compact_row_and_is_refused_like_sqlite() {
    for index in 0..5 {
        let mut t = Trio::new("refusal-each");
        let (b, c) = (t.vol.b, t.vol.c);
        t.clock(at(0));
        t.commit(&qos1_admission(&t.vol, 1, b"sets-the-scope", &[c]));
        t.commit(&claimed(&t.vol, 2, 11, b"live", b));
        let d = delivery(publication_id(t.vol.epoch, 2), 0);
        let fin = finish_recipe(&t.vol, 8, 2, b, 11, 2);
        let epoch = t.vol.epoch;
        let command = match index {
            0 => claim_delivery(&t.vol, 3, 2, 0, b, 12),
            1 => frozen(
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
            2 => frozen(
                Recipe::PreparePubrel(FinishDelivery {
                    operation: operation_id(epoch, 5),
                    ..fin
                }),
                None,
            ),
            3 => frozen(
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
            _ => frozen(
                Recipe::ConsumeDelivery(ConsumeDelivery {
                    operation: operation_id(epoch, 7),
                    delivery: d,
                    target: b,
                    target_revision: Revision::new(1),
                }),
                None,
            ),
        };
        assert_eq!(
            t.vol.store.compact_live_rows(),
            1,
            "command {index}: no compact row to refuse on"
        );
        t.refuse(&command, RejectReason::PreconditionFailed);
        assert_eq!(t.deliveries(b), vec![d], "command {index}");
        t.commit(&frozen(Recipe::FinishDelivery(fin), None));
        assert!(t.page_all_work(b, 1).is_empty());
    }
}

/// A zero-length QoS 1 payload is held compact, paged, snapshotted and
/// finished like SQLite; the accounts hold no payload byte for it.
#[test]
fn a_zero_length_payload_is_held_compact_like_sqlite() {
    let mut t = Trio::new("empty-payload");
    let (b, c) = (t.vol.b, t.vol.c);
    t.commit(&qos1_admission(&t.vol, 1, b"sets-the-scope", &[c]));
    t.commit(&claimed(&t.vol, 2, 11, b"", b));
    t.commit(&claimed(&t.vol, 3, 12, b"", b));
    assert_eq!(t.vol.store.compact_live_rows(), 2, "compact path not taken");
    let page = t.work(b, None, 8, PAGE_BYTES).expect("work");
    assert!(
        page.items
            .as_slice()
            .iter()
            .all(|item| item.payload.is_empty())
    );
    t.recover(None, None, 8, ReadBudget::SNAPSHOT)
        .expect("recovery");
    t.commit(&finish(&t.vol, 4, 2, b, 11));
    t.commit(&finish(&t.vol, 5, 3, b, 12));
    let state = t.same();
    assert_eq!(
        state.accounts.payload_bytes.get(),
        "sets-the-scope".len() as u64
    );
}

/// `apply_group` on `VolatileStore` and on `LogStore`, with compact rows
/// live, answers as `SqliteStore::apply_group` and as the commands applied
/// one by one to the reference store.
#[test]
fn apply_group_with_compact_rows_matches_sqlite() {
    let mut t = Trio::new("group");
    let (b, c) = (t.vol.b, t.vol.c);
    t.commit(&qos1_admission(&t.vol, 1, b"sets-the-scope", &[c]));
    t.commit(&claimed(&t.vol, 2, 11, b"before-group", b));
    assert_eq!(t.vol.store.compact_live_rows(), 1);
    let group = [
        claimed(&t.vol, 3, 12, b"in-group-3", b),
        finish(&t.vol, 4, 2, b, 11),
        claimed(&t.vol, 5, 11, b"in-group-5", c),
        qos1_admission(&t.vol, 6, b"general-in-group", &[b, c]),
        // A duplicate inside the group returns its first facts.
        claimed(&t.vol, 3, 12, b"in-group-3", b),
        // A collision on (b, 12) is refused.
        claimed(&t.vol, 7, 12, b"collides", b),
    ];
    let refs: Vec<&Command> = group.iter().collect();
    let vol = t.vol.store.apply_group(&refs).expect("volatile group");
    let sql = t.sql.store.apply_group(&refs).expect("sqlite group");
    let mem: Vec<Applied> = group.iter().map(|c| t.mem.store.apply(c)).collect();
    assert_eq!(vol, sql);
    assert_eq!(vol, mem);
    t.same();
    assert_eq!(
        t.vol.store.compact_live_rows(),
        2,
        "group rows held compact"
    );
    t.commit(&finish(&t.vol, 8, 3, b, 12));
    t.commit(&finish(&t.vol, 9, 5, c, 11));

    // The same group through `LogStore`, then replayed from its file.
    let dir = temp_dir("group-log");
    let log_path = dir.join("log.sqlite");
    let sql_path = dir.join("sql.sqlite");
    let limits = limits();
    let mut log = World::with_limits(
        &|incarnation, lim| {
            LogStore::open_or_create(&log_path, incarnation, lim, None, false).expect("log")
        },
        limits,
    );
    let mut sql = World::with_limits(
        &|incarnation, lim| SqliteStore::create(&sql_path, incarnation, lim).expect("sqlite"),
        limits,
    );
    let (b, c) = (log.b, log.c);
    for command in [
        qos1_admission(&log, 1, b"sets-the-scope", &[c]),
        claimed(&log, 2, 11, b"before-group", b),
    ] {
        assert_eq!(log.store.apply(&command), sql.store.apply(&command));
    }
    let group = [
        claimed(&log, 3, 12, b"in-group-3", b),
        finish(&log, 4, 2, b, 11),
        claimed(&log, 5, 11, b"in-group-5", c),
        claimed(&log, 7, 12, b"collides", b),
    ];
    let refs: Vec<&Command> = group.iter().collect();
    assert_eq!(
        log.store.apply_group(&refs).expect("log group"),
        sql.store.apply_group(&refs).expect("sqlite group")
    );
    assert_eq!(log.store.store().compact_live_rows(), 2);
    let expected = sql.store.snapshot().expect("snapshot");
    assert_eq!(log.store.snapshot().as_ref(), Ok(&expected));
    drop(log);
    let reopened =
        LogStore::open_or_create(&log_path, StoreIncarnation::new(77), limits, None, true)
            .expect("reopen log");
    assert_eq!(reopened.snapshot().as_ref(), Ok(&expected));
    drop(reopened);
    drop(sql);
    let _ = std::fs::remove_dir_all(&dir);
}

/// With compact rows live, `LogStore` writing nothing (failing durability)
/// answers unknown to an admission, a finish, a session open and a
/// subscription change and changes no snapshot; once writable again the
/// same commands answer as on SQLite.
#[test]
fn log_store_failing_durability_with_compact_rows_changes_nothing() {
    let dir = temp_dir("log-failing");
    let log_path = dir.join("log.sqlite");
    let sql_path = dir.join("sql.sqlite");
    let limits = limits();
    let mut log = World::with_limits(
        &|incarnation, lim| {
            LogStore::open_or_create(&log_path, incarnation, lim, None, false).expect("log")
        },
        limits,
    );
    let mut sql = World::with_limits(
        &|incarnation, lim| SqliteStore::create(&sql_path, incarnation, lim).expect("sqlite"),
        limits,
    );
    let (b, c) = (log.b, log.c);
    for command in [
        qos1_admission(&log, 1, b"sets-the-scope", &[c]),
        claimed(&log, 2, 11, b"live-b", b),
        claimed(&log, 3, 11, b"live-c", c),
    ] {
        let reply = log.store.apply(&command);
        assert!(reply.committed_now());
        assert_eq!(reply, sql.store.apply(&command));
    }
    assert_eq!(log.store.store().compact_live_rows(), 2);
    let before = sql.store.snapshot().expect("snapshot");
    let probes = [
        claimed(&log, 4, 12, b"probe", b),
        finish(&log, 5, 2, b, 11),
        open(
            &log,
            6,
            b"p1-c",
            SessionGuard {
                session: c,
                opened_by: None,
            },
            false,
        ),
        subscribe_change(
            log.epoch,
            7,
            log.producer,
            log.route_revision,
            b"other/topic",
            true,
        ),
    ];
    log.store.set_durability(Durability::Failing);
    for probe in &probes {
        let reply = log.store.apply(probe);
        assert!(!reply.committed_now(), "{reply:?}");
        assert_eq!(
            reply.reply(),
            StoreReply::Outcome(StoreOutcome::PendingOrUnknown)
        );
        assert_eq!(log.store.snapshot().as_ref(), Ok(&before));
    }
    let refs: Vec<&Command> = probes.iter().collect();
    let group = log.store.apply_group(&refs).expect("failing group");
    assert!(group.iter().all(|r| !r.committed_now()));
    assert_eq!(log.store.snapshot().as_ref(), Ok(&before));
    // An epoch opening probes the inner store with failing durability: it
    // opens nothing and changes no snapshot.
    let opening = conformance::opening_command(&log.store);
    let outcome = log.store.open_epoch(&opening).expect("probe read");
    assert!(
        !matches!(outcome, OpeningOutcome::Committed(_)),
        "{outcome:?}"
    );
    assert_eq!(log.store.snapshot().as_ref(), Ok(&before));
    log.store.set_durability(Durability::Available);
    for probe in &probes {
        assert_eq!(log.store.apply(probe), sql.store.apply(probe));
        assert_eq!(log.store.snapshot(), sql.store.snapshot());
    }
    drop(log);
    drop(sql);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A second owner's admissions in the same epoch are held and finished as by
/// SQLite, interleaved with the first owner's compact rows.
#[test]
fn a_second_owner_in_the_same_epoch_matches_sqlite() {
    let mut t = Trio::new("second-owner");
    let (b, c) = (t.vol.b, t.vol.c);
    t.commit(&qos1_admission(&t.vol, 1, b"sets-the-scope", &[c]));
    t.commit(&claimed(&t.vol, 2, 11, b"owner-0", b));
    t.commit(&claimed_by(&t.vol, 1, 1, 12, b"owner-1-first", b));
    t.commit(&claimed_by(&t.vol, 1, 2, 11, b"owner-1-second", c));
    t.commit(&claimed(&t.vol, 3, 13, b"owner-0-again", b));
    let compact = t.vol.store.compact_live_rows();
    t.page_all_work(b, 1);
    t.page_all_work(c, 1);
    let (_, _, p1, _) = owned_ids(t.vol.epoch, 1, 1);
    let (_, _, p2, _) = owned_ids(t.vol.epoch, 1, 2);
    let (o1, _, _, _) = owned_ids(t.vol.epoch, 1, 1);
    let (o2, _, _, _) = owned_ids(t.vol.epoch, 1, 2);
    let (f1, _, _, _) = owned_ids(t.vol.epoch, 1, 10);
    let (f2, _, _, _) = owned_ids(t.vol.epoch, 1, 11);
    for (op, publication, target, out, claim) in [(f1, p1, b, 12, o1), (f2, p2, c, 11, o2)] {
        t.commit(&frozen(
            Recipe::FinishDelivery(FinishDelivery {
                operation: op,
                delivery: delivery(publication, 0),
                target,
                target_revision: Revision::new(1),
                packet_id: packet(out),
                claim,
            }),
            None,
        ));
    }
    t.commit(&finish(&t.vol, 4, 2, b, 11));
    t.commit(&finish(&t.vol, 5, 3, b, 13));
    assert!(t.same().outbound.is_empty());
    assert_eq!(
        compact, EXPECTED_SECOND_OWNER_COMPACT,
        "owner 0 rows held compact"
    );
}

/// Owner 0's rows still compact after owner 1's admissions (parity is
/// asserted separately): owner 1 is never strictly fresh, and its
/// admissions move only the inline rows they read.
const EXPECTED_SECOND_OWNER_COMPACT: usize = 2;

/// SUBSCRIBE and CONNECT traffic of other sessions, interleaved with compact
/// rows: a subscription change, a new client's open, the takeover of `c`
/// and its clean start all answer as on SQLite, and the rows of `b` survive
/// them.
#[test]
fn other_sessions_subscribe_and_connect_traffic_matches_sqlite() {
    let mut t = Trio::new("other-traffic");
    let (b, c) = (t.vol.b, t.vol.c);
    let producer = t.vol.producer;
    t.commit(&qos1_admission(&t.vol, 1, b"sets-the-scope", &[c]));
    t.commit(&claimed(&t.vol, 2, 11, b"b-2", b));
    t.commit(&claimed(&t.vol, 3, 11, b"c-3", c));
    assert_eq!(t.vol.store.compact_live_rows(), 2);
    let epoch = t.vol.epoch;
    let facts = t.commit(&subscribe_change(
        epoch,
        4,
        producer,
        t.vol.route_revision,
        b"other/topic",
        true,
    ));
    let CommitFacts::SubscriptionsChanged { route_revision, .. } = facts else {
        panic!("{facts:?}");
    };
    t.set_route_revision(route_revision);
    let after_subscribe = t.vol.store.compact_live_rows();
    t.commit(&open_new(epoch, 5, b"a-new-client", true));
    let after_new_client = t.vol.store.compact_live_rows();
    t.commit(&claimed(&t.vol, 6, 12, b"b-6", b));
    // Takeover of c, then its clean start: c's rows end, b's do not.
    t.commit(&open(
        &t.vol,
        7,
        b"p1-c",
        SessionGuard {
            session: c,
            opened_by: None,
        },
        false,
    ));
    let after_takeover = t.vol.store.compact_live_rows();
    t.page_all_work(b, 1);
    t.page_all_work(c, 1);
    t.commit(&open(
        &t.vol,
        8,
        b"p1-c",
        SessionGuard {
            session: c,
            opened_by: Some(operation_id(epoch, 7)),
        },
        true,
    ));
    let state = t.same();
    assert!(state.obligations.values().all(|o| o.target != c));
    // The clean start removed the routes of c.
    t.set_route_revision(state.route_revision);
    let facts = t.commit(&subscribe_change(
        epoch,
        9,
        producer,
        t.vol.route_revision,
        b"other/topic",
        false,
    ));
    let CommitFacts::SubscriptionsChanged { route_revision, .. } = facts else {
        panic!("{facts:?}");
    };
    t.set_route_revision(route_revision);
    t.commit(&claimed(&t.vol, 10, 13, b"b-10", b));
    let at_end = t.vol.store.compact_live_rows();
    t.commit(&finish(&t.vol, 11, 2, b, 11));
    t.commit(&finish(&t.vol, 12, 6, b, 12));
    t.commit(&finish(&t.vol, 13, 10, b, 13));
    assert!(t.same().outbound.is_empty());
    assert_eq!(
        (after_subscribe, after_new_client, after_takeover, at_end),
        EXPECTED_OTHER_TRAFFIC_COMPACT,
        "compact rows after subscribe, new client, takeover of c, end"
    );
}

/// What `other_sessions_subscribe_and_connect_traffic_matches_sqlite`
/// observes of the representation (parity is asserted separately).
const EXPECTED_OTHER_TRAFFIC_COMPACT: (usize, usize, usize, usize) = (2, 2, 2, 3);

/// Admissions of an epoch opened on a live store, compact rows of the old
/// epoch still unfinished: parity with SQLite and the reference store, and
/// the old rows finish once.
#[test]
fn an_epoch_opened_on_a_live_store_matches_sqlite() {
    let mut t = Trio::new("open-epoch");
    let (b, c) = (t.vol.b, t.vol.c);
    t.commit(&qos1_admission(&t.vol, 1, b"sets-the-scope", &[c]));
    t.commit(&claimed(&t.vol, 2, 11, b"old-epoch", b));
    assert_eq!(t.vol.store.compact_live_rows(), 1);
    let old = t.vol.epoch;
    let before = t.paths();
    t.open_next_epoch();
    // A store's sessions do not survive an opening unless persistent; the
    // fixture's are, so b and c stay active at revision 1.
    t.commit(&qos1_admission(&t.vol, 1, b"sets-the-new-scope", &[c]));
    t.commit(&claimed(&t.vol, 2, 12, b"new-epoch-2", b));
    t.commit(&claimed(&t.vol, 3, 11, b"new-epoch-3", c));
    t.page_all_work(b, 1);
    let compact_new = t.paths().compact - before.compact;
    let w_old = World {
        store: (),
        producer: t.vol.producer,
        b,
        c,
        epoch: old,
        route_revision: t.vol.route_revision,
    };
    t.commit(&frozen(
        Recipe::FinishDelivery(FinishDelivery {
            operation: operation_id(t.vol.epoch, 20),
            ..finish_recipe(&w_old, 0, 2, b, 11, 2)
        }),
        None,
    ));
    t.commit(&finish(&t.vol, 21, 2, b, 12));
    t.commit(&finish(&t.vol, 22, 3, c, 11));
    assert!(t.same().outbound.is_empty());
    assert_eq!(
        compact_new, EXPECTED_NEW_EPOCH_COMPACT,
        "compact admissions in the new epoch"
    );
}

const EXPECTED_NEW_EPOCH_COMPACT: u64 = 2;

/// A volatile store reopened from a snapshot, then an epoch opening and new
/// admissions: parity with SQLite opened on the same snapshot.
#[test]
fn a_volatile_store_reopened_from_a_snapshot_then_opened_matches_sqlite() {
    let dir = temp_dir("snapshot-epoch");
    let path = dir.join("store.sqlite");
    let limits = limits();
    let handle =
        VolatileHandle::open_or_create(&path, conformance::INCARNATION, limits, None, false)
            .expect("volatile handle");
    let mut vol = World::prepare(handle);
    let (b, c) = (vol.b, vol.c);
    for command in [
        qos1_admission(&vol, 1, b"sets-the-scope", &[c]),
        claimed(&vol, 2, 11, b"before-snapshot", b),
    ] {
        assert!(vol.store.apply(&command).committed_now());
    }
    vol.store.save_snapshot().expect("save snapshot");
    let route_revision = vol.route_revision;
    let producer = vol.producer;
    drop(vol);
    let sql_path = dir.join("copy-sql.sqlite");
    let vol_path = dir.join("copy-vol.sqlite");
    copy_database(&path, &sql_path);
    copy_database(&path, &vol_path);
    let mut sql = SqliteStore::open(&sql_path).expect("sqlite");
    let mut reopened =
        VolatileHandle::open_or_create(&vol_path, conformance::INCARNATION, limits, None, true)
            .expect("reopen");
    assert_eq!(reopened.snapshot(), sql.snapshot());
    let epoch = conformance::open(&mut reopened);
    assert_eq!(epoch, conformance::open(&mut sql));
    let w = World {
        store: (),
        producer,
        b,
        c,
        epoch,
        route_revision,
    };
    let compact_before = reopened.admission_paths().compact;
    for command in [
        qos1_admission(&w, 1, b"sets-the-new-scope", &[c]),
        claimed(&w, 2, 12, b"after-reopen-2", b),
        claimed(&w, 3, 11, b"after-reopen-3", c),
        claimed(&w, 2, 12, b"after-reopen-2", b),
        finish(&w, 4, 2, b, 12),
        claimed(&w, 5, 12, b"after-reopen-5", b),
    ] {
        let reply = reopened.apply(&command);
        assert_eq!(reply, sql.apply(&command));
        assert_eq!(reopened.snapshot(), sql.snapshot());
    }
    for session in [b, c] {
        assert_eq!(
            reopened.read_work(session, None, 8),
            sql.read_work(session, None, 8)
        );
    }
    let compact_after = reopened.admission_paths().compact - compact_before;
    let wo = World {
        epoch: RunEpoch::new(epoch.get() - 1),
        ..w
    };
    for command in [
        frozen(
            Recipe::FinishDelivery(FinishDelivery {
                operation: operation_id(epoch, 6),
                ..finish_recipe(&wo, 0, 2, b, 11, 2)
            }),
            None,
        ),
        finish(&w, 7, 3, c, 11),
        finish(&w, 8, 5, b, 12),
    ] {
        let reply = reopened.apply(&command);
        assert!(reply.committed_now(), "{reply:?}");
        assert_eq!(reply, sql.apply(&command));
    }
    let end = reopened.snapshot().expect("snapshot");
    assert_eq!(Ok(&end), sql.snapshot().as_ref());
    assert!(end.outbound.is_empty());
    accounts_match_what_is_held(&end).expect("accounts");
    assert_eq!(
        compact_after, EXPECTED_SNAPSHOT_REOPEN_COMPACT,
        "compact admissions after reopen"
    );
    drop(reopened);
    drop(sql);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A `LogStore` reopened from its `.mlog`, then an epoch opening and new
/// admissions: parity with SQLite that received the same commands.
#[test]
fn a_log_store_reopened_then_opened_matches_sqlite() {
    let dir = temp_dir("mlog-epoch");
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
    for command in [
        qos1_admission(&log, 1, b"sets-the-scope", &[c]),
        claimed(&log, 2, 11, b"before-restart", b),
    ] {
        assert_eq!(log.store.apply(&command), sql.store.apply(&command));
    }
    let (producer, route_revision) = (log.producer, log.route_revision);
    drop(log);
    let mut reopened =
        LogStore::open_or_create(&log_path, conformance::INCARNATION, limits, None, true)
            .expect("reopen log");
    assert_eq!(reopened.snapshot(), sql.store.snapshot());
    let epoch = conformance::open(&mut reopened);
    assert_eq!(epoch, conformance::open(&mut sql.store));
    let w = World {
        store: (),
        producer,
        b,
        c,
        epoch,
        route_revision,
    };
    let compact_before = reopened.store().admission_paths().compact;
    for command in [
        qos1_admission(&w, 1, b"sets-the-new-scope", &[c]),
        claimed(&w, 2, 12, b"after-restart-2", b),
        claimed(&w, 3, 11, b"after-restart-3", c),
        finish(&w, 4, 2, b, 12),
    ] {
        let reply = reopened.apply(&command);
        assert_eq!(reply, sql.store.apply(&command));
        assert_eq!(reopened.snapshot(), sql.store.snapshot());
    }
    let compact_after = reopened.store().admission_paths().compact - compact_before;
    // A second restart replays both epochs, compact rows included.
    let expected = sql.store.snapshot().expect("snapshot");
    drop(reopened);
    let mut again =
        LogStore::open_or_create(&log_path, conformance::INCARNATION, limits, None, true)
            .expect("reopen log again");
    assert_eq!(again.snapshot().as_ref(), Ok(&expected));
    let wo = World {
        epoch: RunEpoch::new(epoch.get() - 1),
        ..w
    };
    for command in [
        frozen(
            Recipe::FinishDelivery(FinishDelivery {
                operation: operation_id(epoch, 5),
                ..finish_recipe(&wo, 0, 2, b, 11, 2)
            }),
            None,
        ),
        finish(&w, 6, 3, c, 11),
    ] {
        let reply = again.apply(&command);
        assert!(reply.committed_now(), "{reply:?}");
        assert_eq!(reply, sql.store.apply(&command));
    }
    assert_eq!(again.snapshot(), sql.store.snapshot());
    assert_eq!(
        compact_after, EXPECTED_LOG_REOPEN_COMPACT,
        "compact admissions after restart"
    );
    drop(again);
    drop(sql);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Compact admissions after a reopen and an epoch opening (the first
/// admission of the new epoch is never compact: it sets the scope).
const EXPECTED_SNAPSHOT_REOPEN_COMPACT: u64 = 3;
const EXPECTED_LOG_REOPEN_COMPACT: u64 = 2;
