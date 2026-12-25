//! Bounded exhaustive interleaving harnesses under `cfg(all(loom, test))`
//! (ADR 0072, Lot 14 Slice 3).
//!
//! Each harness exercises the production primitive directly within explicitly
//! stated thread, sequence, capacity, and pass bounds, paired with its own
//! demonstrated missing-recheck mutant.

use super::*;

/// Runs `f` over every interleaving within the harness's own bounds.
///
/// `loom::model` takes its search bounds from the environment
/// (`loom::model::Builder::new` in Loom 0.7.3): `LOOM_MAX_PERMUTATIONS`,
/// `LOOM_MAX_DURATION` and `LOOM_MAX_PREEMPTIONS` cut the search short,
/// `LOOM_CHECKPOINT_FILE` resumes it from a stored path,
/// `LOOM_CHECKPOINT_INTERVAL` paces the first two checks and the
/// checkpoint, and `LOOM_MAX_BRANCHES` sizes each execution's path. Every
/// one of them is set here, whatever the environment says, so no variable,
/// however it reaches the process, can truncate or resume the exploration.
/// `max_branches` stays Loom's own default, 1 000: a larger value explores
/// nothing more, and an execution that exceeds it panics rather than being
/// skipped. `LOOM_LOG` and `LOOM_LOCATION` only add diagnostics and are left
/// alone. A value that does not parse still makes `Builder::new` panic,
/// which fails the harness: a mutant witness expects its own message.
pub(crate) fn model<F>(f: F)
where
    F: Fn() + Sync + Send + 'static,
{
    let mut builder = loom::model::Builder::new();
    builder.max_permutations = None;
    builder.max_duration = None;
    builder.preemption_bound = None;
    builder.checkpoint_file = None;
    builder.checkpoint_interval = 20_000;
    builder.max_branches = 1_000;
    builder.check(f);
}

fn total_used_bits(lease: &InlineClaimLease) -> u32 {
    lease
        .used_pi
        .iter()
        .map(|word| word.load(SyncOrdering::Acquire).count_ones())
        .sum()
}

/// Harness 1a (`InlineClaimLease` stale publish vs newer dirty sequence).
///
/// Bounds: 2 threads (shard + coordinator), 2 dirty sequences (`1`, `2`),
/// `preclaim_cap = 1`, empty initial bitmap.
///
/// A delayed `publish_eligible(..., acked_seq = 1)` from the shard races the
/// coordinator advancing `dirty_seq` from `1` to `2` via `mark_dirty()` and
/// immediately calling `try_reserve()`. In every interleaving, `try_reserve()`
/// must return `None` and leave `in_flight == 0` with an empty bitmap.
#[test]
fn loom_inline_lease_stale_publish_rejected() {
    model(|| {
        let lease = InlineClaimLease::new();
        let seq1 = lease.mark_dirty();
        assert_eq!(seq1, 1);

        let shard_lease = SyncArc::clone(&lease);
        let shard = loom::thread::spawn(move || {
            shard_lease.publish_eligible(ConnectionGeneration::new(10), 1, 0, [0; 8], seq1);
        });

        let seq2 = lease.mark_dirty();
        assert_eq!(seq2, 2);
        let reserved = lease.try_reserve(false);
        assert_eq!(
            reserved, None,
            "stale publish_eligible(acked_seq=1) must never permit reservation after mark_dirty(seq=2)"
        );

        shard.join().unwrap();
        assert_eq!(lease.in_flight.load(SyncOrdering::Acquire), 0);
        assert_eq!(total_used_bits(&lease), 0);
    });
}

/// Harness 1b (missing-recheck mutant for `InlineClaimLease`).
///
/// Identical bounds to [`loom_inline_lease_stale_publish_rejected`], except
/// `try_reserve_inner` skips the `acked_dirty_seq == dirty` recheck. Loom must
/// find the interleaving where the stale `publish_eligible` overwrites
/// `eligible_gen` after `mark_dirty()` and admits a stale reservation.
#[test]
#[should_panic(expected = "stale reservation")]
fn loom_inline_lease_missing_recheck_mutant_fails() {
    model(|| {
        let lease = InlineClaimLease::new();
        let seq1 = lease.mark_dirty();
        assert_eq!(seq1, 1);

        let shard_lease = SyncArc::clone(&lease);
        let shard = loom::thread::spawn(move || {
            shard_lease.publish_eligible(ConnectionGeneration::new(10), 1, 0, [0; 8], seq1);
        });

        let seq2 = lease.mark_dirty();
        assert_eq!(seq2, 2);
        let reserved = lease.try_reserve_inner(false, ReserveMutant::SkipAckedSeqRecheck);
        assert_eq!(reserved, None, "stale reservation admitted by mutant");

        shard.join().unwrap();
    });
}

/// Harness 1c (`InlineClaimLease` concurrent `release_pi` and reuse).
///
/// Bounds: 2 threads (shard releasing `PI 1` + coordinator calling
/// `try_reserve`), checked for both `preclaim_cap = 1` (single slot reuse) and
/// `preclaim_cap = 2` (two sequential `try_reserve` attempts while `PI 1` is
/// concurrently released). Checks mutual exclusion (no duplicate live packet
/// id), bitmap ownership, and exact `in_flight == popcount(used_pi) <= cap`
/// once both actors finish.
#[test]
fn loom_inline_lease_concurrent_release_and_reuse() {
    let pi1 = OutboundPacketId::new(1).unwrap();
    let pi2 = OutboundPacketId::new(2).unwrap();
    let gen1 = ConnectionGeneration::new(10);

    // Sub-model A: cap = 1, PI 1 initially live.
    model(move || {
        let lease = InlineClaimLease::new();
        let seq = lease.mark_dirty();
        let mut used = [0u64; 8];
        used[0] = 1u64;
        lease.publish_eligible(gen1, 1, 1, used, seq);

        let shard_lease = SyncArc::clone(&lease);
        let shard = loom::thread::spawn(move || {
            shard_lease.release_pi(pi1);
        });

        let reserved = lease.try_reserve(false);
        shard.join().unwrap();

        let in_flight = lease.in_flight.load(SyncOrdering::Acquire);
        let bits = total_used_bits(&lease);
        assert_eq!(bits, in_flight);
        assert!(in_flight <= 1);
        match reserved {
            Some((g, pi)) => {
                assert_eq!(g, gen1);
                assert_eq!(pi, pi1);
                assert_eq!(in_flight, 1);
                assert_eq!(lease.used_pi[0].load(SyncOrdering::Acquire), 0b1);
            }
            None => {
                assert_eq!(in_flight, 0);
                assert_eq!(lease.used_pi[0].load(SyncOrdering::Acquire), 0);
            }
        }
    });

    // Sub-model B: cap = 2, PI 1 initially live, coordinator attempts two
    // reservations concurrently with shard releasing PI 1.
    model(move || {
        let lease = InlineClaimLease::new();
        let seq = lease.mark_dirty();
        let mut used = [0u64; 8];
        used[0] = 1u64;
        lease.publish_eligible(gen1, 2, 1, used, seq);

        let shard_lease = SyncArc::clone(&lease);
        let shard = loom::thread::spawn(move || {
            shard_lease.release_pi(pi1);
        });

        let r1 = lease.try_reserve(false);
        let r2 = lease.try_reserve(false);
        shard.join().unwrap();

        let (g1, id1) = r1.expect("cap=2 with 1 initial in_flight must allow first claim");
        assert_eq!(g1, gen1);
        assert!(id1 == pi1 || id1 == pi2);

        let mut expected_mask = 1u64 << (id1.get() - 1);
        let mut expected_count = 1u32;
        if let Some((g2, id2)) = r2 {
            assert_eq!(g2, gen1);
            assert_ne!(id2, id1, "live packet identifier must never be duplicated");
            assert!(id2 == pi1 || id2 == pi2);
            expected_mask |= 1u64 << (id2.get() - 1);
            expected_count = 2;
        }

        assert_eq!(lease.in_flight.load(SyncOrdering::Acquire), expected_count);
        assert_eq!(total_used_bits(&lease), expected_count);
        assert_eq!(lease.used_pi[0].load(SyncOrdering::Acquire), expected_mask);
    });
}

/// Harness 1d (missing-recheck `in_flight >= cap` mutant for concurrent
/// `release_pi` and reuse).
///
/// Identical setup to Sub-model A of
/// [`loom_inline_lease_concurrent_release_and_reuse`] (`preclaim_cap = 1`,
/// `PI 1` initially live, shard concurrently releasing `PI 1`), except
/// `try_reserve_inner` skips the `in_flight >= cap` check. Loom must find the
/// interleaving where `try_reserve_inner` runs while `PI 1` is still live and
/// admits `PI 2`, exceeding `cap = 1`.
#[test]
#[should_panic(expected = "cap=1 exceeded")]
fn loom_inline_lease_release_reuse_cap_mutant_fails() {
    let pi1 = OutboundPacketId::new(1).unwrap();
    let gen1 = ConnectionGeneration::new(10);

    model(move || {
        let lease = InlineClaimLease::new();
        let seq = lease.mark_dirty();
        let mut used = [0u64; 8];
        used[0] = 1u64;
        lease.publish_eligible(gen1, 1, 1, used, seq);

        let shard_lease = SyncArc::clone(&lease);
        let shard = loom::thread::spawn(move || {
            shard_lease.release_pi(pi1);
        });

        let reserved = lease.try_reserve_inner(false, ReserveMutant::SkipInFlightCapCheck);
        shard.join().unwrap();

        if let Some((_, pi)) = reserved {
            assert_eq!(
                pi, pi1,
                "cap=1 exceeded: admitted {pi:?} while PI 1 was still live"
            );
        }
    });
}

/// Harness 2a (shard stop/receive decision across `wake::bounded` `has_items`
/// fast path and drain-budget boundary).
///
/// Exercises the production `crate::wake::bounded` (`has_items` Acquire/Release
/// fast path) together with production `drain_lane_pass`:
/// - Sub-model A: 2 threads, capacity-1 lane, 1 message + `stop.store(true,
///   Release)`, `budget = 4`. Any pass returning `stopped = true` must have
///   already consumed the message; otherwise subsequent passes drain it before
///   stopping.
/// - Sub-model B: 2 threads, capacity-2 lane, 2 messages + `stop.store(true,
///   Release)`, `budget = 1`. Exhausting the drain budget across multiple
///   passes must never stop prematurely or lose the second message.
#[test]
fn loom_shard_stop_receive_drains_across_empty_and_budget() {
    // Sub-model A: capacity-1 lane, single message racing first Empty and stop.
    model(|| {
        let (tx, rx) = crate::wake::bounded::<u32>(1);
        let stop = SyncArc::new(SyncAtomicBool::new(false));
        let coord_stop = SyncArc::clone(&stop);

        let coord = loom::thread::spawn(move || {
            tx.try_send(42).unwrap();
            coord_stop.store(true, SyncOrdering::Release);
            tx
        });

        let mut received = Vec::new();
        let mut stopped = drain_lane_pass(
            &rx,
            &stop,
            4,
            &mut received,
            |out, msg| -> Result<(), ()> {
                out.push(msg);
                Ok(())
            },
            #[cfg(feature = "test-hooks")]
            |_| {},
            false,
            #[cfg(feature = "model-trace")]
            |_, _| {},
        )
        .unwrap();

        let _tx = coord.join().unwrap();

        // Only continue draining if the concurrent pass did NOT already decide
        // to stop; a buggy early stop leaves `received` incomplete.
        for _ in 0..3 {
            if stopped {
                break;
            }
            stopped = drain_lane_pass(
                &rx,
                &stop,
                4,
                &mut received,
                |out, msg| -> Result<(), ()> {
                    out.push(msg);
                    Ok(())
                },
                #[cfg(feature = "test-hooks")]
                |_| {},
                false,
                #[cfg(feature = "model-trace")]
                |_, _| {},
            )
            .unwrap();
        }

        assert!(stopped, "shard must observe stop once coordinator finishes");
        assert_eq!(received, vec![42]);
    });

    // Sub-model B: capacity-2 lane, drain-budget = 1 across multiple passes.
    model(|| {
        let (tx, rx) = crate::wake::bounded::<u32>(2);
        let stop = SyncArc::new(SyncAtomicBool::new(false));
        let coord_stop = SyncArc::clone(&stop);

        let coord = loom::thread::spawn(move || {
            tx.try_send(1).unwrap();
            tx.try_send(2).unwrap();
            coord_stop.store(true, SyncOrdering::Release);
            tx
        });

        let mut received = Vec::new();
        let mut stopped = false;
        let mut passes = 0usize;
        for _ in 0..2 {
            if stopped {
                break;
            }
            passes += 1;
            stopped = drain_lane_pass(
                &rx,
                &stop,
                1,
                &mut received,
                |out, msg| -> Result<(), ()> {
                    out.push(msg);
                    Ok(())
                },
                #[cfg(feature = "test-hooks")]
                |_| {},
                false,
                #[cfg(feature = "model-trace")]
                |_, _| {},
            )
            .unwrap();
        }

        let _tx = coord.join().unwrap();

        for _ in 0..4 {
            if stopped {
                break;
            }
            passes += 1;
            stopped = drain_lane_pass(
                &rx,
                &stop,
                1,
                &mut received,
                |out, msg| -> Result<(), ()> {
                    out.push(msg);
                    Ok(())
                },
                #[cfg(feature = "test-hooks")]
                |_| {},
                false,
                #[cfg(feature = "model-trace")]
                |_, _| {},
            )
            .unwrap();
        }

        assert!(stopped, "shard must stop once both messages drain");
        assert_eq!(received, vec![1, 2]);
        assert!(
            passes >= 3,
            "budget=1 with two messages requires at least 3 passes before Empty after stop"
        );
    });
}

/// Harness 2b (missing-recheck `EmptyBeforeStop` mutant for shard stop/receive).
///
/// Bounds: 2 threads, capacity-1 lane, 1 message + `stop.store(true, Release)`,
/// `budget = 4`, with `skip_redrain_on_stop = true`. Loom must find the
/// interleaving where `Empty` is observed before `try_send` and `stop`, then
/// the mutant stops without re-draining and drops message `42`.
#[test]
#[should_panic(expected = "message lost across stop")]
fn loom_shard_stop_missing_redrain_mutant_fails() {
    model(|| {
        let (tx, rx) = crate::wake::bounded::<u32>(1);
        let stop = SyncArc::new(SyncAtomicBool::new(false));
        let coord_stop = SyncArc::clone(&stop);

        let coord = loom::thread::spawn(move || {
            tx.try_send(42).unwrap();
            coord_stop.store(true, SyncOrdering::Release);
            tx
        });

        let mut received = Vec::new();
        let mut stopped = drain_lane_pass(
            &rx,
            &stop,
            4,
            &mut received,
            |out, msg| -> Result<(), ()> {
                out.push(msg);
                Ok(())
            },
            #[cfg(feature = "test-hooks")]
            |_| {},
            true,
            #[cfg(feature = "model-trace")]
            |_, _| {},
        )
        .unwrap();

        let _tx = coord.join().unwrap();

        for _ in 0..3 {
            if stopped {
                break;
            }
            stopped = drain_lane_pass(
                &rx,
                &stop,
                4,
                &mut received,
                |out, msg| -> Result<(), ()> {
                    out.push(msg);
                    Ok(())
                },
                #[cfg(feature = "test-hooks")]
                |_| {},
                true,
                #[cfg(feature = "model-trace")]
                |_, _| {},
            )
            .unwrap();
        }

        assert!(stopped);
        assert_eq!(received, vec![42], "message lost across stop");
    });
}

/// Harness 3a (`InlineClaimLease::completed`: the deliveries a shard
/// finished, which the coordinator takes off the session's queue bound).
///
/// Bounds: 2 threads, one lease, two completions reported one at a time,
/// two coordinator passes. The shard adds what it finished
/// (`DeliveryShard::report_completions`, `fetch_add(count, Release)`); a
/// coordinator pass reads the count where a receiver is at its bound
/// (`ShardPool::completed`, `load(Acquire)`) and subtracts what it read
/// when the change is applied (`ShardPool::consume_completed`,
/// `fetch_sub(read, AcqRel)`). The lease belongs to the session, not to
/// its connection (`ShardPool::lease_of`, removed by `retire_session`
/// only): between the two passes the session detaches and reconnects, and
/// the second pass finds the same lease, which the shard kept. In every
/// interleaving each completion is subtracted exactly once: never more
/// than reported (no wrap below zero), and what the passes took plus what
/// remains is the number reported.
fn completed_conservation(clear: bool) {
    model(move || {
        let mut leases = std::collections::HashMap::new();
        let lease = InlineClaimLease::new();
        leases.insert(1u64, SyncArc::clone(&lease));
        let shard_lease = lease;
        let shard = loom::thread::spawn(move || {
            for _ in 0..2 {
                shard_lease.completed.fetch_add(1, SyncOrdering::Release);
            }
        });
        let mut consumed = 0u32;
        for _pass in 0..2 {
            // Detached and reconnected after the first pass: the session's
            // lease is found again by its key.
            let lease = SyncArc::clone(&leases[&1]);
            let read = lease.completed.load(SyncOrdering::Acquire);
            if read > 0 {
                if clear {
                    lease.completed.store(0, SyncOrdering::Release);
                } else {
                    let before = lease.completed.fetch_sub(read, SyncOrdering::AcqRel);
                    assert!(before >= read, "completion count wrapped below zero");
                }
                consumed += read;
            }
        }
        shard.join().unwrap();
        let left = leases[&1].completed.load(SyncOrdering::Acquire);
        assert_eq!(
            consumed + left,
            2,
            "completion lost or counted twice: consumed {consumed}, left {left}"
        );
    });
}

#[test]
fn loom_inline_lease_completed_conservation() {
    completed_conservation(false);
}

/// Harness 3b (mutant of 3a): the coordinator clears the count with
/// `store(0)` instead of subtracting what it read; a completion reported
/// between the read and the clear is lost.
#[test]
#[should_panic(expected = "completion lost")]
fn loom_inline_lease_completed_clear_mutant_fails() {
    completed_conservation(true);
}

/// Harness 4a (`CurrentAccess`): the rules set before a message are known to
/// the shard that has taken it.
///
/// Bounds: 2 threads (coordinator + shard), one replacement of the rules,
/// one message, for which a flag stands. The coordinator sets the rules,
/// then sends the message. The shard takes the message, then looks at the
/// rules (`DeliveryShardWorker::take_access`). With `looks_first`, it looks
/// before it takes the message.
fn rules_before_a_message(looks_first: bool) {
    let rules = || std::sync::Arc::new(mqttiumd_contract::access::AllowAll);
    model(move || {
        let access = SyncArc::new(CurrentAccess::new(rules(), 0));
        let lane = SyncArc::new(SyncAtomicBool::new(false));
        let (set, sent) = (SyncArc::clone(&access), SyncArc::clone(&lane));
        let coordinator = loom::thread::spawn(move || {
            set.set(rules(), 1);
            sent.store(true, SyncOrdering::Release);
        });
        let early = looks_first.then(|| access.other_than(0));
        let taken = lane.load(SyncOrdering::Acquire);
        let found = early.unwrap_or_else(|| access.other_than(0));
        if taken {
            let revision = found.map(|(_, revision)| revision);
            assert_eq!(revision, Some(1), "the rules before the message are missed");
        }
        coordinator.join().unwrap();
    });
}

#[test]
fn loom_access_rules_before_a_message_are_known() {
    rules_before_a_message(false);
}

/// Harness 4b (mutant of 4a): the shard looks at the rules, then takes the
/// message.
#[test]
#[should_panic(expected = "the rules before the message are missed")]
fn loom_access_rules_looked_at_first_mutant_fails() {
    rules_before_a_message(true);
}
