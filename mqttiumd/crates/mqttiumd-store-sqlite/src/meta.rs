//! The single row of `meta`: the ledger, the limits and the accounts.

use rusqlite::{Connection, params};

use mqttiumd_contract::capacity::{ExchangeSlots, PayloadBytes, ReceiptSlots, References};
use mqttiumd_contract::command::EpochLedger;
use mqttiumd_contract::ids::{Revision, RunEpoch, SessionId, StoreIncarnation};
use mqttiumd_store_api::{Accounts, Budget, Limits, ReceiptLimit, Shares};

use crate::codec::{attempt_blob, blob_attempt, blob_u64, u64_blob, usize_blob};
use crate::error::Fault;
use crate::reader;
use crate::schema::FORMAT;

/// The single row of `meta`, decoded.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Meta {
    pub(crate) ledger: EpochLedger,
    pub(crate) collected_through: RunEpoch,
    pub(crate) revision: u64,
    /// Those under which everything after this row was, and is, decided.
    pub(crate) limits: Limits,
    pub(crate) accounts: Accounts,
    pub(crate) next_session: SessionId,
    pub(crate) route_revision: Revision,
}

/// The row of the metadata.
pub(crate) fn read_meta(conn: &Connection) -> Result<Meta, Fault> {
    let mut statement = conn.prepare_cached(
        "SELECT format, opened_by, incarnation, last_opened, collected_through, revision,
                next_session, route_revision,
                limit_stored_budget, limit_retained_budget, limit_wills_budget,
                budget_msg_overhead, budget_extra_recipient,
                limit_references, limit_will_references, limit_exchange_slots,
                limit_receipt_slots, limit_control_receipts,
                max_targets_per_admission, max_topic_bytes, max_payload_bytes, max_sessions,
                max_subscriptions, max_subscriptions_per_session, max_route_targets,
                max_retained_topics, max_wills,
                used_payloads, used_payload_bytes, used_publication_bytes, used_references,
                used_wills, used_will_bytes, used_retained, used_retained_bytes,
                used_kept, used_kept_bytes,
                used_exchange_slots, used_receipt_slots
           FROM meta WHERE one = 1",
    )?;
    let mut rows = statement.query([])?;
    let row = rows.next()?.ok_or(Fault::Corrupt)?;
    if !matches!(row.get_ref(0)?, rusqlite::types::ValueRef::Text(bytes) if bytes == FORMAT.as_bytes())
    {
        return Err(Fault::Corrupt);
    }
    let opened_by = match row.get_ref(1)? {
        rusqlite::types::ValueRef::Null => None,
        _ => Some(blob_attempt(reader::borrow_blob(row, 1, 24)?)?),
    };
    // Each number that follows, in the order of the columns.
    let mut index = 1;
    let mut next = || -> Result<u64, Fault> {
        index += 1;
        Ok(blob_u64(reader::borrow_blob(row, index, 8)?)?)
    };
    let size = |number: u64| usize::try_from(number).map_err(|_| Fault::Corrupt);
    let ledger = EpochLedger::from_durable(
        StoreIncarnation::new(next()?),
        RunEpoch::new(next()?),
        opened_by,
    )
    .map_err(|_| Fault::Corrupt)?;
    let collected_through = RunEpoch::new(next()?);
    let revision = next()?;
    let next_session = SessionId::new(next()?);
    let route_revision = Revision::new(next()?);
    let budget = Budget {
        stored: next()?,
        retained: next()?,
        wills: next()?,
        message: next()?,
        recipient: next()?,
    };
    let limits = Limits {
        budget,
        references: Shares {
            whole: next()?,
            wills: next()?,
        },
        exchange_slots: ExchangeSlots::new(next()?),
        receipt_slots: ReceiptLimit {
            slots: next()?,
            control: next()?,
        },
        max_targets_per_admission: size(next()?)?,
        max_topic_bytes: size(next()?)?,
        max_payload_bytes: size(next()?)?,
        max_sessions: size(next()?)?,
        max_subscriptions: size(next()?)?,
        max_subscriptions_per_session: size(next()?)?,
        max_route_targets: size(next()?)?,
        max_retained_topics: size(next()?)?,
        max_wills: size(next()?)?,
    };
    let accounts = Accounts {
        payloads: next()?,
        payload_bytes: PayloadBytes::new(next()?),
        publication_bytes: next()?,
        references: References::new(next()?),
        wills: next()?,
        will_bytes: next()?,
        retained: next()?,
        retained_bytes: next()?,
        kept: next()?,
        kept_bytes: next()?,
        exchange_slots: ExchangeSlots::new(next()?),
        receipt_slots: ReceiptSlots::new(next()?),
    };
    Ok(Meta {
        ledger,
        collected_through,
        revision,
        next_session,
        route_revision,
        limits,
        accounts,
    })
}

/// Writes the row of the metadata of a new file.
pub(crate) fn create_meta(conn: &Connection, meta: &Meta) -> Result<(), Fault> {
    conn.execute(
        "INSERT INTO meta (one, format, incarnation, last_opened, collected_through, revision,
             next_session, route_revision, limit_stored_budget, limit_retained_budget,
             limit_wills_budget, limit_references, limit_will_references, limit_exchange_slots,
             limit_receipt_slots, limit_control_receipts,
             max_targets_per_admission, max_topic_bytes, max_payload_bytes, max_sessions,
             max_subscriptions, max_subscriptions_per_session, max_route_targets,
             max_retained_topics, max_wills, budget_msg_overhead, budget_extra_recipient,
             used_payload_bytes, used_payloads, used_publication_bytes, used_references,
             used_exchange_slots, used_receipt_slots, used_wills, used_will_bytes,
             used_retained, used_retained_bytes, used_kept, used_kept_bytes)
         VALUES (1, ?1, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2,
             ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2)",
        params![FORMAT, u64_blob(0).as_slice()],
    )?;
    write_run(conn, meta)?;
    write_meta(conn, meta)
}

/// Writes what only the opening of an epoch changes: the ledger, and the
/// limits of the run.
pub(crate) fn write_run(conn: &Connection, meta: &Meta) -> Result<(), Fault> {
    let limits = &meta.limits;
    let opened_by = meta.ledger.opened_by().map(attempt_blob);
    let budget = &limits.budget;
    let changed = conn
        .prepare_cached(
            "UPDATE meta SET incarnation = ?1, last_opened = ?2, opened_by = ?3,
                limit_stored_budget = ?4, limit_retained_budget = ?5, limit_wills_budget = ?6,
                limit_references = ?7, limit_exchange_slots = ?8, limit_receipt_slots = ?9,
                max_targets_per_admission = ?10, max_topic_bytes = ?11, max_payload_bytes = ?12,
                max_sessions = ?13, max_subscriptions = ?14, max_subscriptions_per_session = ?15,
                max_route_targets = ?16, max_retained_topics = ?17, max_wills = ?18,
                budget_msg_overhead = ?19, budget_extra_recipient = ?20,
                limit_will_references = ?21, limit_control_receipts = ?22
          WHERE one = 1",
        )?
        .execute(params![
            u64_blob(meta.ledger.incarnation().get()),
            u64_blob(meta.ledger.last_opened().get()),
            opened_by.as_ref().map(<[u8; 24]>::as_slice),
            u64_blob(budget.stored),
            u64_blob(budget.retained),
            u64_blob(budget.wills),
            u64_blob(limits.references.whole),
            u64_blob(limits.exchange_slots.get()),
            u64_blob(limits.receipt_slots.slots),
            usize_blob(limits.max_targets_per_admission)?,
            usize_blob(limits.max_topic_bytes)?,
            usize_blob(limits.max_payload_bytes)?,
            usize_blob(limits.max_sessions)?,
            usize_blob(limits.max_subscriptions)?,
            usize_blob(limits.max_subscriptions_per_session)?,
            usize_blob(limits.max_route_targets)?,
            usize_blob(limits.max_retained_topics)?,
            usize_blob(limits.max_wills)?,
            u64_blob(budget.message),
            u64_blob(budget.recipient),
            u64_blob(limits.references.wills),
            u64_blob(limits.receipt_slots.control),
        ])?;
    if changed == 1 {
        Ok(())
    } else {
        Err(Fault::Corrupt)
    }
}

/// Writes what every commit may change.
pub(crate) fn write_meta(conn: &Connection, meta: &Meta) -> Result<(), Fault> {
    let accounts = &meta.accounts;
    let changed = conn
        .prepare_cached(
            "UPDATE meta SET collected_through = ?1, revision = ?2, next_session = ?3,
                route_revision = ?4, used_payloads = ?5, used_payload_bytes = ?6,
                used_publication_bytes = ?7, used_references = ?8, used_wills = ?9,
                used_will_bytes = ?10, used_retained = ?11, used_retained_bytes = ?12,
                used_exchange_slots = ?13, used_receipt_slots = ?14, used_kept = ?15,
                used_kept_bytes = ?16
          WHERE one = 1",
        )?
        .execute(params![
            u64_blob(meta.collected_through.get()),
            u64_blob(meta.revision),
            u64_blob(meta.next_session.get()),
            u64_blob(meta.route_revision.get()),
            u64_blob(accounts.payloads),
            u64_blob(accounts.payload_bytes.get()),
            u64_blob(accounts.publication_bytes),
            u64_blob(accounts.references.get()),
            u64_blob(accounts.wills),
            u64_blob(accounts.will_bytes),
            u64_blob(accounts.retained),
            u64_blob(accounts.retained_bytes),
            u64_blob(accounts.exchange_slots.get()),
            u64_blob(accounts.receipt_slots.get()),
            u64_blob(accounts.kept),
            u64_blob(accounts.kept_bytes),
        ])?;
    if changed == 1 {
        Ok(())
    } else {
        Err(Fault::Corrupt)
    }
}
