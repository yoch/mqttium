//! What several commands of one group take from one payload is written once,
//! and is what the same commands take one by one.

use mqttiumd_contract::command::{ClaimDelivery, FinishDelivery, FrozenRecipe};
use mqttiumd_contract::ids::{
    DeliveryId, OperationSeq, OutboundPacketId, PayloadSeq, PublicationSeq,
};
use mqttiumd_contract::receipts::{
    MAX_COLLECTION_ROWS, ReceiptClosure, ReceiptCollection, ReceiptCollectionReply, ReceiptOrigin,
};
use mqttiumd_lab::store::conformance::{
    accounts_match_what_is_held, admission_in, altered, fixture_limits, operation_id,
    publication_id,
};

use super::retained_cache_tests::{Dir, Ids, create, retained_admission, route, subscribe};
use super::target_sessions_tests::{Bench, RECEIVERS, Statements};
use super::*;

/// The copy `index` of `publication` for `target`, sent under `packet`.
#[derive(Clone, Copy)]
struct Sent {
    publication: u64,
    index: u32,
    target: SessionId,
    packet: u16,
}

impl Sent {
    /// Its claim, whose operation is `seq`, then its acknowledgement.
    fn claim(self, epoch: RunEpoch, seq: u64) -> Command {
        command(Recipe::ClaimDelivery(ClaimDelivery {
            operation: operation_id(epoch, seq),
            delivery: self.delivery(epoch),
            target: self.target,
            target_revision: Revision::new(1),
            packet_id: OutboundPacketId::new(self.packet).expect("not zero"),
        }))
    }

    fn finish(self, epoch: RunEpoch, seq: u64, claimed_by: u64) -> Command {
        command(Recipe::FinishDelivery(FinishDelivery {
            operation: operation_id(epoch, seq),
            delivery: self.delivery(epoch),
            target: self.target,
            target_revision: Revision::new(1),
            packet_id: OutboundPacketId::new(self.packet).expect("not zero"),
            claim: operation_id(epoch, claimed_by),
        }))
    }

    fn delivery(self, epoch: RunEpoch) -> DeliveryId {
        DeliveryId {
            publication: publication_id(epoch, self.publication),
            index: self.index,
        }
    }
}

fn command(recipe: Recipe) -> Command {
    Command {
        recipe: FrozenRecipe::freeze(recipe).expect("well formed"),
        payload: None,
        digest: None,
    }
}

/// Two stores that received the same commands: one in groups, the other one
/// by one.
struct Twins {
    grouped: SqliteStore,
    alone: SqliteStore,
    ids: Ids,
    /// How many counts the last group wrote.
    counts: usize,
    _dir: Dir,
}

impl Twins {
    fn new(name: &str, limits: Limits) -> Self {
        let dir = Dir::new(name);
        let (grouped, ids) = create(&dir.db("grouped"), limits);
        let (alone, _) = create(&dir.db("alone"), limits);
        Self {
            grouped,
            alone,
            ids,
            counts: 0,
            _dir: dir,
        }
    }

    /// Requires the same answers and the same state of both. Which of the
    /// commands were committed.
    fn apply(&mut self, commands: &[Command]) -> Vec<bool> {
        let group: Vec<&Command> = commands.iter().collect();
        contents::take_counts();
        let grouped = self.grouped.apply_group(&group).expect("small");
        self.counts = contents::take_counts();
        let alone: Vec<_> = group.iter().map(|one| self.alone.apply(one)).collect();
        let answers = |applied: &[Applied]| applied.iter().map(Applied::reply).collect::<Vec<_>>();
        assert_eq!(answers(&grouped), answers(&alone));
        let state = self.grouped.snapshot().expect("snapshot");
        assert_eq!(state, self.alone.snapshot().expect("snapshot"));
        assert_eq!(accounts_match_what_is_held(&state), Ok(()));
        grouped.iter().map(Applied::committed_now).collect()
    }

    fn all(&mut self, commands: &[Command]) {
        assert_eq!(self.apply(commands), vec![true; commands.len()]);
    }
}

fn limits() -> Limits {
    Limits {
        budget: Budget::of(1 << 20),
        references: Shares::of(1024),
        exchange_slots: ExchangeSlots::new(256),
        receipt_slots: ReceiptLimit::of(1024),
        ..fixture_limits()
    }
}

/// The retained message `seq` of `topic`, for the sessions b and c.
fn message(ids: Ids, rev: Revision, seq: u64, topic: &[u8], qos: Qos) -> Command {
    let targets = [(ids.b, 1), (ids.c, 1)];
    retained_admission(ids, rev, seq, topic, b"payload", &targets, qos)
}

/// The message `seq`, not retained, for `targets`.
fn live(ids: Ids, rev: Revision, seq: u64, targets: &[SessionId]) -> Command {
    let admission = admission_in(ids.epoch, rev, ids.producer, seq, 7, b"live", targets);
    altered(&admission, |admit| {
        admit.qos = Qos::AtLeastOnce;
        admit.costs.exchange_slots = ExchangeSlots::ZERO;
    })
}

#[test]
fn the_references_of_a_message_are_written_once_for_each_commit() {
    let mut bench = Bench::new("references");
    let epoch = bench.world.epoch;
    let message = bench.message(1..=RECEIVERS);
    assert!(bench.world.store.apply(&message).committed_now());
    let copies: Vec<Sent> = (0..64)
        .map(|index| Sent {
            publication: 1,
            index,
            target: SessionId::new(u64::from(index) + 1),
            packet: 1,
        })
        .collect();
    let claims: Vec<_> = (100..)
        .zip(&copies)
        .map(|(seq, c)| c.claim(epoch, seq))
        .collect();
    let finishes: Vec<_> = (100..)
        .zip(&copies)
        .map(|(seq, c)| c.finish(epoch, seq + 100, seq))
        .collect();
    let group: Vec<_> = claims.iter().collect();
    let applied = bench.world.store.apply_group(&group).expect("small");
    assert!(applied.iter().all(Applied::committed_now));
    contents::take_counts();
    let group: Vec<_> = finishes.iter().collect();
    let applied = bench.world.store.apply_group(&group).expect("small");
    assert!(applied.iter().all(Applied::committed_now));
    assert_eq!(contents::take_counts(), 1);
    let state = bench.world.store.snapshot().expect("snapshot");
    assert_eq!(accounts_match_what_is_held(&state), Ok(()));
}

/// More messages than are kept at once, whose copies end in turn, and the
/// end of a session among them.
#[test]
fn messages_acknowledged_in_turn_leave_what_they_leave_one_by_one() {
    let mut twins = Twins::new("in-turn", limits());
    let ids = twins.ids;
    let rev = route(&twins.grouped);
    let topics: Vec<String> = (0..7).map(|n| format!("t/{n}")).collect();
    let messages: Vec<_> = (1..)
        .zip(&topics)
        .map(|(seq, topic)| message(ids, rev, seq, topic.as_bytes(), Qos::AtLeastOnce))
        .collect();
    twins.all(&messages);
    let copies: Vec<Sent> = [(0, ids.b), (1, ids.c)]
        .into_iter()
        .flat_map(|(index, target)| {
            (1..8).map(move |publication| Sent {
                publication,
                index,
                target,
                packet: publication as u16,
            })
        })
        .collect();
    let claims: Vec<_> = (100..)
        .zip(&copies)
        .map(|(seq, copy)| copy.claim(ids.epoch, seq))
        .collect();
    twins.all(&claims);
    let mut ends: Vec<_> = (100..)
        .zip(&copies)
        .map(|(seq, copy)| copy.finish(ids.epoch, seq + 100, seq))
        .collect();
    // Half way: a value replaced whose copies are partly gone, which takes
    // the reference of the old one.
    ends.insert(9, message(ids, rev, 50, b"t/1", Qos::ExactlyOnce));
    ends.insert(5, message(ids, rev, 51, b"t/6", Qos::AtLeastOnce));
    twins.all(&ends);
}

/// The copies of two replays have each a publication, and one payload.
#[test]
fn copies_of_one_payload_under_several_publications_share_its_count() {
    let mut twins = Twins::new("shared", limits());
    let ids = twins.ids;
    let rev = route(&twins.grouped);
    let first = retained_admission(ids, rev, 1, b"t/x", b"payload", &[], Qos::AtLeastOnce);
    twins.all(&[first]);
    let copies = [(100_000, ids.b), (200_000, ids.c)].map(|(publication, target)| Sent {
        publication,
        index: 0,
        target,
        packet: 1,
    });
    for (seq, copy) in (10..).zip(copies) {
        let rev = route(&twins.grouped);
        twins.all(&[subscribe(
            ids,
            rev,
            seq,
            copy.publication,
            copy.target,
            &[b"t/#"],
        )]);
        twins.all(&[copy.claim(ids.epoch, seq + 10)]);
    }
    let rev = route(&twins.grouped);
    let [b, c] = [(30, 20, copies[0]), (31, 21, copies[1])]
        .map(|(seq, claim, copy)| copy.finish(ids.epoch, seq, claim));
    // Between the two ends, one more replay takes a reference to the payload.
    let last = Sent {
        publication: 300_000,
        target: ids.producer,
        ..copies[0]
    };
    let replay = subscribe(ids, rev, 32, last.publication, last.target, &[b"t/#"]);
    twins.all(&[b, replay, c]);
    twins.all(&[last.claim(ids.epoch, 33)]);
    let rev = route(&twins.grouped);
    let newer = retained_admission(ids, rev, 34, b"t/x", b"newer", &[], Qos::AtLeastOnce);
    twins.all(&[newer, last.finish(ids.epoch, 35, 33)]);
    let state = twins.grouped.snapshot().expect("snapshot");
    assert_eq!(state.payloads.len(), 1, "the newer value only");
}

/// Without a receipt left, an acknowledgement is undone after it took its
/// reference: the others keep theirs. The last copy of the message, undone,
/// brings back what its end had deleted.
#[test]
fn an_acknowledgement_undone_alone_gives_its_reference_back() {
    for free in 0..3 {
        let few = Limits {
            receipt_slots: ReceiptLimit {
                slots: 5 + free,
                control: 0,
            },
            ..limits()
        };
        let mut twins = Twins::new("undone", few);
        let ids = twins.ids;
        let rev = route(&twins.grouped);
        let live = |seq| live(ids, rev, seq, &[ids.b, ids.c]);
        twins.all(&[live(1)]);
        let copies = [(0, ids.b), (1, ids.c)].map(|(index, target)| Sent {
            publication: 1,
            index,
            target,
            packet: 1,
        });
        // With the message, three receipts, and two more.
        twins.all(&[
            copies[0].claim(ids.epoch, 10),
            copies[1].claim(ids.epoch, 11),
        ]);
        twins.all(&[live(2), live(3)]);
        let ends = [
            copies[0].finish(ids.epoch, 20, 10),
            copies[1].finish(ids.epoch, 21, 11),
        ];
        assert_eq!(twins.apply(&ends), [free > 0, free > 1]);
        let state = twins.grouped.snapshot().expect("snapshot");
        let kept = state
            .publications
            .contains_key(&publication_id(ids.epoch, 1));
        assert_eq!(kept, free < 2);
    }
}

/// Four counts are kept: the fifth message acknowledged takes the place of
/// the first, whose count it writes. Undone alone, it gives the place back
/// with its own reference.
#[test]
fn an_acknowledgement_undone_alone_gives_back_the_place_it_took() {
    for free in [4, 5] {
        let few = Limits {
            // The messages and the claims take twelve.
            receipt_slots: ReceiptLimit {
                slots: 12 + free,
                control: 0,
            },
            ..limits()
        };
        let mut twins = Twins::new("place", few);
        let ids = twins.ids;
        let rev = route(&twins.grouped);
        let messages: Vec<_> = (1..7)
            .map(|seq| live(ids, rev, seq, &[ids.b, ids.c]))
            .collect();
        twins.all(&messages);
        let copies = (1..7).map(|publication| Sent {
            publication,
            index: 0,
            target: ids.b,
            packet: publication as u16,
        });
        let (claims, ends): (Vec<_>, Vec<_>) = (10..)
            .zip(copies)
            .map(|(seq, copy)| {
                (
                    copy.claim(ids.epoch, seq),
                    copy.finish(ids.epoch, seq + 10, seq),
                )
            })
            .unzip();
        twins.all(&claims);
        let committed: Vec<bool> = (0..6).map(|end| end < free).collect();
        assert_eq!(twins.apply(&ends), committed);
        // One by each of the last two, and those kept at the commit.
        assert_eq!(twins.counts, 2 + 4);
    }
}

/// A collection reads and deletes the receipts by range: its statements do
/// not grow with their number.
#[test]
fn receipts_are_collected_by_range() {
    let dir = Dir::new("range");
    let (mut store, ids) = create(&dir.db("store"), limits());
    let rev = route(&store);
    let origin = ReceiptOrigin::of(operation_id(ids.epoch, 1));
    let mut closure = ReceiptClosure::empty(origin);
    assert!(collect(&mut store, closure).is_some());
    let run = Statements::of(&mut store);
    let mut statements = [0; 2];
    for (count, statements) in [8, 128].into_iter().zip(&mut statements) {
        let from = closure.through.get() + 1;
        let through = closure.through.get() + count;
        for seq in from..=through {
            // One number of eight has a fence in place of a receipt.
            if seq % 8 == 0 {
                assert!(
                    store
                        .resolve_and_fence(operation_id(ids.epoch, seq))
                        .fenced_now
                );
            } else {
                assert!(store.apply(&live(ids, rev, seq, &[])).committed_now());
            }
        }
        closure.through = OperationSeq::new(through);
        closure.publication_through = PublicationSeq::new(through);
        closure.payload_through = PayloadSeq::new(through);
        run.take("");
        assert_eq!(collect(&mut store, closure), Some(count as u16));
        *statements = run.take("");
    }
    assert_eq!(statements[0], statements[1], "for 8 receipts, then for 128");
    let state = store.snapshot().expect("snapshot");
    assert!(state.operations.is_empty() && state.fences.is_empty());
    assert_eq!(accounts_match_what_is_held(&state), Ok(()));
}

/// How many receipts and fences the collection removed.
fn collect(store: &mut SqliteStore, closure: ReceiptClosure) -> Option<u16> {
    let limit = MAX_COLLECTION_ROWS;
    match store.collect_receipts(ReceiptCollection { closure, limit }) {
        Ok(ReceiptCollectionReply::Applied { removed, .. }) => Some(removed),
        _ => None,
    }
}
