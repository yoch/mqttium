//! The receipts of the operations, and how far those of each origin were
//! collected.

use std::collections::BTreeMap;

use rusqlite::{Connection, params};

use mqttiumd_contract::ids::{
    DeliveryId, LogicalOwnerId, OperationId, OperationSeq, OutboundPacketId, PayloadSeq,
    PublicationId, PublicationSeq, Revision, RunEpoch, SessionId,
};
use mqttiumd_contract::outcome::{CommitFacts, ReplayOrder};
use mqttiumd_contract::receipts::{MAX_RECEIPT_ORIGINS, ReceiptClosure, ReceiptOrigin};
use mqttiumd_store_api::{Decision, ReadBudget, ReadError};

use crate::codec::{Corrupt, blob_exchange, blob_u64, codes_reason, exchange_blob, reason_codes};
use crate::error::Fault;
use crate::meta::Meta;
use crate::{reader, sessions};

pub(crate) fn decision_of(
    row: &rusqlite::Row<'_>,
    first: usize,
) -> rusqlite::Result<DecisionColumns> {
    Ok(DecisionColumns {
        decision: row.get(first)?,
        publication: reader::optional_blob(row, first + 1, 32)?,
        exchange: reader::optional_blob(row, first + 2, 16)?,
        reason: row.get(first + 3)?,
        resource: row.get(first + 4)?,
        facts: reader::optional_blob(row, first + 5, 96)?,
    })
}

pub(crate) struct DecisionColumns {
    decision: i64,
    publication: Option<Vec<u8>>,
    exchange: Option<Vec<u8>>,
    reason: Option<i64>,
    resource: Option<i64>,
    facts: Option<Vec<u8>>,
}

const DECISION_ADMITTED: i64 = 1;
const DECISION_RELEASED: i64 = 2;
const DECISION_REJECTED: i64 = 3;

impl DecisionColumns {
    pub(crate) fn decode(&self) -> Result<Decision, Corrupt> {
        let exchange = || blob_exchange(self.exchange.as_deref().ok_or(Corrupt)?);
        match self.decision {
            DECISION_ADMITTED => Ok(Decision::Committed(CommitFacts::PublicationAdmitted {
                publication: PublicationId::from_be_slice(
                    self.publication.as_deref().ok_or(Corrupt)?,
                )
                .map_err(|_| Corrupt)?,
                exchange: exchange()?,
            })),
            DECISION_RELEASED => Ok(Decision::Committed(CommitFacts::InboundReleased {
                exchange: exchange()?,
            })),
            DECISION_REJECTED => Ok(Decision::Rejected(codes_reason(
                self.reason.ok_or(Corrupt)?,
                self.resource,
            )?)),
            4..=15 => Ok(Decision::Committed(decode_facts(
                self.decision,
                self.facts.as_deref().ok_or(Corrupt)?,
            )?)),
            _ => Err(Corrupt),
        }
    }
}

pub(crate) fn insert_operation(
    conn: &Connection,
    operation: OperationId,
    recipe: &[u8],
    decision: Decision,
) -> Result<(), Fault> {
    let (code, publication, exchange, reason, resource, facts) = match decision {
        Decision::Committed(CommitFacts::PublicationAdmitted {
            publication,
            exchange,
        }) => (
            DECISION_ADMITTED,
            Some(publication.to_be_bytes()),
            Some(exchange_blob(exchange)),
            None,
            None,
            None,
        ),
        Decision::Committed(CommitFacts::InboundReleased { exchange }) => (
            DECISION_RELEASED,
            None,
            Some(exchange_blob(exchange)),
            None,
            None,
            None,
        ),
        Decision::Committed(facts) => {
            let (code, bytes) = facts_blob(facts).ok_or(Fault::Corrupt)?;
            (code, None, None, None, None, Some(bytes))
        }
        Decision::Rejected(rejected) => {
            let (reason, resource) = reason_codes(rejected);
            (DECISION_REJECTED, None, None, Some(reason), resource, None)
        }
    };
    conn.prepare_cached(
        "INSERT INTO operations(id,decision,publication,exchange,reason,resource,recipe,facts) \
         VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
    )?
    .execute(params![
        operation.to_be_bytes().as_slice(),
        code,
        publication.as_ref().map(<[u8; 32]>::as_slice),
        exchange.as_ref().map(<[u8; 16]>::as_slice),
        reason,
        resource,
        recipe,
        facts
    ])?;
    Ok(())
}

/// None for facts that have columns of their own.
/// Decision4: session8 + routeRevision8 + replayed4 + replayedQos0:4 + paged1 +
/// order8. Older inline receipts have no order (zero). Decisions5/6: publication32 + index4 + target8 +
/// packet2 + claim32. Decision14: session8 + served4 + replayed4 + exhausted1.
/// Decision15: publication32 + value1.
/// Every integer is big-endian.
fn facts_blob(facts: CommitFacts) -> Option<(i64, Vec<u8>)> {
    let mut bytes = Vec::new();
    let code = match facts {
        CommitFacts::WillPublished { will, publication } => {
            bytes.extend_from_slice(&will.to_be_bytes());
            bytes.extend_from_slice(&publication.to_be_bytes());
            12
        }
        CommitFacts::SessionLifecycle(change) => return Some((8, sessions::encode(change))),
        CommitFacts::RetainedQos0Stored { publication } => {
            bytes.extend_from_slice(&publication.to_be_bytes());
            9
        }
        CommitFacts::RetainedQos0Short { publication, value } => {
            bytes.extend_from_slice(&publication.to_be_bytes());
            bytes.push(value.into());
            15
        }
        CommitFacts::DeliveryConsumed { delivery, target } => {
            bytes.extend_from_slice(&delivery.publication.to_be_bytes());
            bytes.extend_from_slice(&delivery.index.to_be_bytes());
            bytes.extend_from_slice(&target.to_be_bytes());
            7
        }
        CommitFacts::SubscriptionsChanged {
            session,
            route_revision,
            replayed,
            replayed_qos0,
            replay_order,
        } => {
            bytes.extend_from_slice(&session.to_be_bytes());
            bytes.extend_from_slice(&route_revision.to_be_bytes());
            bytes.extend_from_slice(&replayed.to_be_bytes());
            bytes.extend_from_slice(&replayed_qos0.to_be_bytes());
            bytes.push(replay_order.cutoff_rev().is_some().into());
            let order = replay_order.order_rev().unwrap_or(Revision::new(0));
            bytes.extend_from_slice(&order.to_be_bytes());
            4
        }
        CommitFacts::ReplayPageServed {
            session,
            served,
            replayed,
            exhausted,
        } => {
            bytes.extend_from_slice(&session.to_be_bytes());
            bytes.extend_from_slice(&served.to_be_bytes());
            bytes.extend_from_slice(&replayed.to_be_bytes());
            bytes.push(exhausted.into());
            14
        }
        CommitFacts::DeliveryClaimed {
            delivery,
            target,
            packet_id,
            claim,
        }
        | CommitFacts::DeliveryFinished {
            delivery,
            target,
            packet_id,
            claim,
        }
        | CommitFacts::DeliveryPubrelReady {
            delivery,
            target,
            packet_id,
            claim,
        }
        | CommitFacts::DeliveryExpired {
            delivery,
            target,
            packet_id,
            claim,
        } => {
            bytes.extend_from_slice(&delivery.publication.to_be_bytes());
            bytes.extend_from_slice(&delivery.index.to_be_bytes());
            bytes.extend_from_slice(&target.to_be_bytes());
            bytes.extend_from_slice(&packet_id.get().to_be_bytes());
            bytes.extend_from_slice(&claim.to_be_bytes());
            match facts {
                CommitFacts::DeliveryClaimed { .. } => 5,
                CommitFacts::DeliveryFinished { .. } => 6,
                CommitFacts::DeliveryExpired { .. } => 11,
                CommitFacts::DeliveryPubrelReady { .. } => 13,
                _ => return None,
            }
        }
        _ => return None,
    };
    Some((code, bytes))
}

fn decode_facts(code: i64, bytes: &[u8]) -> Result<CommitFacts, Corrupt> {
    if code == 12 && bytes.len() == 64 {
        return Ok(CommitFacts::WillPublished {
            will: OperationId::from_be_slice(&bytes[..32]).map_err(|_| Corrupt)?,
            publication: PublicationId::from_be_slice(&bytes[32..]).map_err(|_| Corrupt)?,
        });
    }
    if code == 9 {
        return Ok(CommitFacts::RetainedQos0Stored {
            publication: PublicationId::from_be_slice(bytes).map_err(|_| Corrupt)?,
        });
    }
    if code == 15 {
        let (value, publication) = bytes.split_last().ok_or(Corrupt)?;
        return Ok(CommitFacts::RetainedQos0Short {
            publication: PublicationId::from_be_slice(publication).map_err(|_| Corrupt)?,
            value: match value {
                0 => false,
                1 => true,
                _ => return Err(Corrupt),
            },
        });
    }
    if code == 8 {
        return sessions::decode(bytes);
    }
    if code == 7 && bytes.len() == 44 {
        return Ok(CommitFacts::DeliveryConsumed {
            delivery: DeliveryId {
                publication: PublicationId::from_be_slice(&bytes[..32]).map_err(|_| Corrupt)?,
                index: u32::from_be_bytes(bytes[32..36].try_into().map_err(|_| Corrupt)?),
            },
            target: SessionId::from_be_slice(&bytes[36..44]).map_err(|_| Corrupt)?,
        });
    }
    if code == 4 && bytes.len() == 33 {
        let replayed = u32::from_be_bytes(bytes[16..20].try_into().map_err(|_| Corrupt)?);
        let replayed_qos0 = u32::from_be_bytes(bytes[20..24].try_into().map_err(|_| Corrupt)?);
        let inline = replayed != 0 || replayed_qos0 != 0;
        let replay_order = match (bytes[24], blob_u64(&bytes[25..])?, inline) {
            // Earlier receipts also used zero when they queued inline copies.
            (0, 0, _) => ReplayOrder::None,
            (0, rev, true) => ReplayOrder::Inline(Revision::new(rev)),
            (1, rev, false) if rev > 0 => ReplayOrder::Pages(Revision::new(rev)),
            _ => return Err(Corrupt),
        };
        return Ok(CommitFacts::SubscriptionsChanged {
            session: SessionId::from_be_slice(&bytes[..8]).map_err(|_| Corrupt)?,
            route_revision: Revision::new(blob_u64(&bytes[8..16])?),
            replayed,
            replayed_qos0,
            replay_order,
        });
    }
    if code == 14 && bytes.len() == 17 {
        return Ok(CommitFacts::ReplayPageServed {
            session: SessionId::from_be_slice(&bytes[..8]).map_err(|_| Corrupt)?,
            served: u32::from_be_bytes(bytes[8..12].try_into().map_err(|_| Corrupt)?),
            replayed: u32::from_be_bytes(bytes[12..16].try_into().map_err(|_| Corrupt)?),
            exhausted: match bytes[16] {
                0 => false,
                1 => true,
                _ => return Err(Corrupt),
            },
        });
    }
    if !matches!(code, 5 | 6 | 11 | 13) || bytes.len() != 78 {
        return Err(Corrupt);
    }
    let delivery = DeliveryId {
        publication: PublicationId::from_be_slice(&bytes[..32]).map_err(|_| Corrupt)?,
        index: u32::from_be_bytes(bytes[32..36].try_into().map_err(|_| Corrupt)?),
    };
    let target = SessionId::from_be_slice(&bytes[36..44]).map_err(|_| Corrupt)?;
    let packet_id = OutboundPacketId::new(u16::from_be_bytes(
        bytes[44..46].try_into().map_err(|_| Corrupt)?,
    ))
    .ok_or(Corrupt)?;
    let claim = OperationId::from_be_slice(&bytes[46..78]).map_err(|_| Corrupt)?;
    Ok(if code == 5 {
        CommitFacts::DeliveryClaimed {
            delivery,
            target,
            packet_id,
            claim,
        }
    } else if code == 6 {
        CommitFacts::DeliveryFinished {
            delivery,
            target,
            packet_id,
            claim,
        }
    } else if code == 13 {
        CommitFacts::DeliveryPubrelReady {
            delivery,
            target,
            packet_id,
            claim,
        }
    } else {
        CommitFacts::DeliveryExpired {
            delivery,
            target,
            packet_id,
            claim,
        }
    })
}

fn decode_frontier(row: &rusqlite::Row<'_>, meta: &Meta) -> Result<ReceiptClosure, Fault> {
    let value =
        |index| -> Result<u64, Fault> { Ok(blob_u64(reader::borrow_blob(row, index, 8)?)?) };
    let origin = ReceiptOrigin {
        incarnation: meta.ledger.incarnation(),
        epoch: RunEpoch::new(value(0)?),
        owner: LogicalOwnerId::new(value(1)?),
    };
    if origin.epoch.get() == 0 || origin.epoch > meta.ledger.last_opened() {
        return Err(Fault::Corrupt);
    }
    Ok(ReceiptClosure {
        origin,
        through: OperationSeq::new(value(2)?),
        publication_through: PublicationSeq::new(value(3)?),
        payload_through: PayloadSeq::new(value(4)?),
    })
}

pub(crate) fn all_frontiers(
    conn: &Connection,
    meta: &Meta,
    budget: ReadBudget,
) -> Result<BTreeMap<ReceiptOrigin, ReceiptClosure>, Fault> {
    let mut out = BTreeMap::new();
    let mut meter = reader::Meter::new(budget);
    let mut statement = conn.prepare_cached("SELECT \
                                             epoch,owner,consumed_through,publication_through,payload_through \
                                             FROM receipt_origins \
                                             ORDER BY epoch,owner \
                                             LIMIT ?1")?;
    let mut rows =
        statement.query([i64::try_from(MAX_RECEIPT_ORIGINS + 1).map_err(|_| Fault::Corrupt)?])?;
    while let Some(row) = rows.next()? {
        meter.charge(128)?;
        if out.len() >= MAX_RECEIPT_ORIGINS {
            return Err(Fault::Read(ReadError::LimitExceeded));
        }
        let closure = decode_frontier(row, meta)?;
        out.insert(closure.origin, closure);
    }
    Ok(out)
}

#[cfg(test)]
mod facts_codec_tests {
    use super::*;

    /// The last eight bytes carry the order of inline copies too. They are 0 in
    /// the receipts written before.
    #[test]
    fn inline_order_in_the_old_receipt_slot() {
        for (q1, q0) in [(1, 0), (0, 1)] {
            let facts = |replay_order| CommitFacts::SubscriptionsChanged {
                session: SessionId::new(7),
                route_revision: Revision::new(9),
                replayed: q1,
                replayed_qos0: q0,
                replay_order,
            };
            let ordered = facts(ReplayOrder::Inline(Revision::new(57)));
            let (code, mut bytes) = facts_blob(ordered).unwrap();
            assert_eq!((code, bytes.len(), bytes[24]), (4, 33, 0));
            assert_eq!(&bytes[25..], &57u64.to_be_bytes());
            assert_eq!(decode_facts(code, &bytes), Ok(ordered));
            bytes[24] = 1;
            assert!(decode_facts(code, &bytes).is_err());
            bytes[24..].fill(0);
            assert_eq!(decode_facts(code, &bytes), Ok(facts(ReplayOrder::None)));
        }
    }

    /// The facts of a subscription change keep through the stored receipt the
    /// number of copies its retained replay queued at QoS 1 or 2 (the
    /// per-session queue bound settles its reservation from it), that of
    /// messages published at QoS 0, and whether the rest comes in pages.
    #[test]
    fn subscription_facts_round_trip_with_the_replayed_counts() {
        for (replayed, replayed_qos0, cutoff_rev) in [
            (0, 0, None),
            (u32::MAX, 1, None),
            (1, u32::MAX, None),
            (0, 0, Some(1)),
            (0, 0, Some(u64::MAX)),
        ] {
            let facts = CommitFacts::SubscriptionsChanged {
                session: SessionId::new(7),
                route_revision: Revision::new(9),
                replayed,
                replayed_qos0,
                replay_order: cutoff_rev
                    .map_or(ReplayOrder::None, |n| ReplayOrder::Pages(Revision::new(n))),
            };
            let (code, bytes) = facts_blob(facts).expect("stored");
            let mut stored = vec![0, 0, 0, 0, 0, 0, 0, 7, 0, 0, 0, 0, 0, 0, 0, 9];
            stored.extend_from_slice(&replayed.to_be_bytes());
            stored.extend_from_slice(&replayed_qos0.to_be_bytes());
            stored.push(u8::from(cutoff_rev.is_some()));
            stored.extend_from_slice(&cutoff_rev.unwrap_or(0).to_be_bytes());
            assert_eq!((code, &bytes), (4, &stored));
            assert_eq!(decode_facts(code, &bytes), Ok(facts));
            for short in 0..bytes.len() {
                assert!(decode_facts(code, &bytes[..short]).is_err());
            }
            for paged in [stored[24] ^ 1, 2] {
                stored[24] = paged;
                assert!(decode_facts(code, &stored).is_err());
            }
        }
    }

    #[test]
    fn page_facts_round_trip() {
        for exhausted in [false, true] {
            let facts = CommitFacts::ReplayPageServed {
                session: SessionId::new(7),
                served: 3,
                replayed: 2,
                exhausted,
            };
            let (code, mut bytes) = facts_blob(facts).expect("stored");
            let mut stored = vec![0, 0, 0, 0, 0, 0, 0, 7, 0, 0, 0, 3, 0, 0, 0, 2];
            stored.push(u8::from(exhausted));
            assert_eq!((code, &bytes), (14, &stored));
            assert_eq!(decode_facts(code, &bytes), Ok(facts));
            assert!(decode_facts(code, &bytes[..16]).is_err());
            bytes[16] = 2;
            assert!(decode_facts(code, &bytes).is_err());
        }
    }
}
