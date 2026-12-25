use mqttiumd_contract::command::DeliveryCause;
use mqttiumd_contract::ids::{
    LogicalOwnerId, PublicationId, PublicationSeq, Revision, RunEpoch, SessionId, StoreIncarnation,
};
use mqttiumd_contract::packet::Qos;
use mqttiumd_store_api::ObligationPhase;

use super::*;

fn scope(epoch: u64) -> Scope {
    let (store, owner) = (StoreIncarnation::new(1), LogicalOwnerId::new(0));
    (store, RunEpoch::new(epoch), owner)
}

fn delivery(sequence: u64, index: u32) -> DeliveryId {
    DeliveryId {
        publication: PublicationId::from_parts(scope(1), PublicationSeq::new(sequence)),
        index,
    }
}

fn record(target: u64) -> ObligationRecord {
    ObligationRecord {
        retain: false,
        target: SessionId::new(target),
        target_revision: Revision::new(1),
        qos: Qos::AtLeastOnce,
        cause: DeliveryCause::LiveExact,
        phase: ObligationPhase::Pending,
        order_rev: Revision::new(1),
    }
}

/// A claim for the session `target` by the run `epoch`.
fn claim(target: u64, epoch: u64) -> OutboundRecord {
    OutboundRecord {
        target: SessionId::new(target),
        target_revision: Revision::new(1),
        packet_id: OutboundPacketId::new(7).unwrap(),
        claim: OperationId::from_parts(scope(epoch), OperationSeq::new(target)),
    }
}

/// A claim is given back as it was set, from its row, whatever run made it.
#[test]
fn a_claim_is_in_the_row_of_its_delivery() {
    let mut held = Obligations::default();
    for sequence in 1..=300 {
        held.insert(delivery(sequence, 0), record(sequence));
        held.set_claim(delivery(sequence, 0), claim(sequence, 1 + sequence % 3));
    }
    assert_eq!(
        (held.claims(), held.apart.len(), held.scopes.len()),
        (300, 0, 3)
    );
    let view = held.share();
    for sequence in 1..=300 {
        let id = delivery(sequence, 0);
        let expected = Some(claim(sequence, 1 + sequence % 3));
        assert_eq!(held.claim(&id), expected);
        assert_eq!(held.remove(&id), Some((record(sequence), expected)));
        assert_eq!((held.claim(&id), view.claim(&id)), (None, expected));
    }
    assert_eq!((held.len(), held.claims(), view.claims()), (0, 0, 300));
}

/// A claim that is not of a delivery, or not as the delivery is, is kept and
/// given back all the same: the reading of the state refuses it.
#[test]
fn a_claim_that_agrees_with_no_delivery_is_kept_apart() {
    let mut held = Obligations::default();
    held.insert(delivery(1, 0), record(1));
    let mut late = claim(1, 1);
    late.target_revision = Revision::new(9);
    held.set_claim(delivery(1, 0), late);
    held.set_claim(delivery(2, 0), claim(2, 1));
    assert_eq!(held.claim(&delivery(1, 0)), Some(late));
    assert_eq!(held.claim(&delivery(2, 0)), Some(claim(2, 1)));
    assert_eq!(
        (held.len(), held.claims(), held.claimed().count()),
        (1, 2, 0)
    );
    let ids: Vec<_> = held.claimed_ids().collect();
    assert_eq!(ids, [delivery(1, 0), delivery(2, 0)]);
    assert_eq!(held.remove(&delivery(1, 0)), Some((record(1), Some(late))));
    assert_eq!(held.claims(), 1);
}

/// The claims of more runs than a row can name are all kept.
#[test]
fn the_claims_of_any_number_of_runs_are_kept() {
    let mut held = Obligations::default();
    let runs = SCOPES as u64 + 10;
    for run in 1..=runs {
        held.insert(delivery(run, 0), record(run));
        held.set_claim(delivery(run, 0), claim(run, run));
    }
    assert_eq!((held.claims(), held.apart.len()), (runs as usize, 10));
    for run in 1..=runs {
        let expected = Some((record(run), Some(claim(run, run))));
        assert_eq!(held.remove(&delivery(run, 0)), expected);
    }
    assert_eq!(held.claims(), 0);
}
