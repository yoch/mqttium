use std::collections::BTreeSet;
use std::ops::Bound;

use mqttiumd_contract::ids::{
    LogicalOwnerId, PublicationId, PublicationSeq, RunEpoch, StoreIncarnation,
};

use super::*;

fn place(order_rev: u64, epoch: u64, publication: u64, index: u32) -> WorkCursor {
    WorkCursor {
        order_rev: Revision::new(order_rev),
        delivery: DeliveryId {
            publication: PublicationId::new(
                StoreIncarnation::new(1),
                RunEpoch::new(epoch),
                LogicalOwnerId::new(0),
                PublicationSeq::new(publication),
            ),
            index,
        },
    }
}

fn check(rows: &SessionObligations, model: &BTreeSet<WorkCursor>) {
    assert!(rows.iter_after(None).eq(model.iter().copied()));
    let SessionObligations::Large(Runs(runs)) = rows else {
        return;
    };
    let least = usize::from(runs.len() > 1);
    let (mut held, mut room) = (0, 0);
    for run in runs {
        assert!((least..=Runs::FULL).contains(&run.places.len()));
        held += run.places.len();
        room += run.places.capacity();
    }
    // One run may have more, that was the only one.
    assert!(
        room <= 4 * held + 4 * runs.len() + Runs::FULL,
        "{room} for {held}"
    );
}

/// Against an ordered set: whatever comes last, first or among the others, of
/// this run of the broker or of one before, and whatever goes.
#[test]
fn the_deliveries_of_a_session_are_those_of_an_ordered_set() {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut draw = |most: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state >> 16) % most
    };
    let mut rows = SessionObligations::default();
    let mut model = BTreeSet::new();
    let mut longest = 0;
    for step in 0..12_000u64 {
        // It grows for a while, then goes, and grows again.
        let grows = step / 1_500 % 2 == 0;
        if draw(8) < if grows { 6 } else { 2 } {
            let row = match draw(8) {
                0 => place(draw(step + 1), 1 + draw(3), draw(50), 0),
                1 => place(step / 2, 3, draw(50), 1),
                _ => place(step, 1 + step / 5_000, step, 0),
            };
            rows.insert(row);
            model.insert(row);
        } else if !model.is_empty() {
            let at = match draw(4) {
                0 => draw(model.len() as u64) as usize,
                1 => model.len() - 1,
                _ => 0,
            };
            let gone = *model.iter().nth(at).expect("a row");
            assert!(model.remove(&gone) && rows.remove(&gone) && !rows.remove(&gone));
        }
        longest = longest.max(model.len());
        if step % 7 == 0 {
            check(&rows, &model);
            // After one that is there, and after one that is not.
            for after in [
                place(draw(step + 1), 1 + draw(3), draw(50), 0),
                model
                    .iter()
                    .nth(model.len() / 2)
                    .copied()
                    .unwrap_or(place(0, 1, 0, 0)),
            ] {
                let left = model.range((Bound::Excluded(after), Bound::Unbounded));
                assert!(rows.iter_after(Some(after)).eq(left.copied()));
            }
        }
    }
    assert!(longest > 4 * Runs::FULL, "{longest}");
    while let Some(gone) = model.pop_first() {
        assert!(rows.remove(&gone));
        check(&rows, &model);
    }
    rows.insert(place(1, 9, 1, 0));
    assert_eq!(rows.deliveries(), [place(1, 9, 1, 0).delivery]);
}

/// What a long queue takes: 24 bytes a delivery, and the room of a run at
/// most for each run of the broker.
#[test]
fn a_long_queue_takes_little_more_than_its_places() {
    let mut rows = SessionObligations::default();
    for step in 0..100_000 {
        rows.insert(place(step, 1 + step / 50_000, step, 0));
    }
    let SessionObligations::Large(Runs(runs)) = &rows else {
        panic!("{rows:?}");
    };
    let room: usize = runs.iter().map(|run| run.places.capacity()).sum();
    let bytes = room * size_of::<Place>() + runs.capacity() * size_of::<Run>();
    assert!(bytes < 100_000 * 26, "{bytes}");
}
