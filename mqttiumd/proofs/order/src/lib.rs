//! Proofs of the owner's answer and receipt decisions.
#[cfg(kani)]
mod harnesses {
    use mqttiumd_core::{contract::ids::*, owner::order::*};

    fn row(index: usize) -> Row {
        let origin =
            kani::any::<bool>().then(|| (ConnectionGeneration::new(kani::any()), kani::any()));
        (index, kani::any(), origin)
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn same_connection() {
        let rows = [row(0), row(1), row(2)];
        let n: usize = kani::any();
        kani::assume((1..=3).contains(&n));
        let candidate: usize = kani::any();
        kani::assume(candidate < n);
        let (_, waiting, origin) = rows[candidate];
        let current = kani::any::<bool>().then(|| ConnectionGeneration::new(kani::any()));
        let total: usize = kani::any();
        let mut count = 0usize;
        let mut earlier = false;
        for &(_, pending, source) in &rows[..n] {
            count += usize::from(pending);
            if let (Some((peer, order)), Some((other, at))) = (origin, source) {
                earlier |= pending && Some(peer) == current && other == peer && at < order;
            }
        }
        kani::assume(total >= count);
        let all = || Some((n, rows[..n].iter().copied()));
        let wait = must_wait(total, waiting, origin, all, || current);
        assert!(
            wait == earlier,
            "O1: wait exactly for a prior unanswered row"
        );
        // For a repeated PUBREC the candidate is already answered. Its
        // new order need not be the one stored in the row.
        if !waiting {
            let order: u64 = kani::any();
            let any = rows[..n].iter().any(|&(_, pending, source)| {
                pending && source.is_some_and(|(peer, at)| Some(peer) == current && at < order)
            });
            assert!(
                preceded(total, order, None, all, || current) == any,
                "O3: repeated answer at the new order"
            );
            kani::cover!(any, "repeated answer blocked");
        }
        kani::cover!(wait && waiting, "ordered");
        kani::cover!(n == 1 && total > 1 && !wait, "singleton");
        kani::cover!(total == 0, "no unanswered");
        kani::cover!(current.is_none() && total > 1, "detached");
        kani::cover!(
            candidate == 0
                && n == 2
                && rows[1].1
                && origin.is_some_and(|(p, order)| Some(p) == current
                    && rows[1].2.is_some_and(|(q, at)| p != q && at < order))
                && !wait,
            "old connection"
        );
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn projected_order() {
        let rows = [row(0), row(1), row(2)];
        let n: usize = kani::any();
        let changed: usize = kani::any();
        kani::assume(n <= 3 && changed < n);
        let (order, replacement): (u64, Option<u64>) = kani::any();
        let current = ConnectionGeneration::new(kani::any());
        let wait = preceded(
            kani::any(),
            order,
            Some((changed, replacement)),
            || Some((n, rows[..n].iter().copied())),
            || Some(current),
        );
        let mut any = replacement.is_some_and(|at| at < order);
        for &(i, pending, origin) in &rows[..n] {
            if i != changed
                && pending
                && let Some((peer, at)) = origin
            {
                any |= peer == current && at < order;
            }
        }
        assert!(wait == any, "O2: planned row supersedes the old place");
        kani::cover!(n == 1 && wait, "projected earlier");
        kani::cover!(replacement.is_none() && !wait && rows[changed].1, "removed");
        kani::cover!(replacement.is_none() && wait, "another blocker");
    }

    use mqttiumd_core::owner::proof::{Image, Probe};

    fn effect() -> EffectId {
        EffectId {
            epoch: RunEpoch::new(kani::any()),
            owner: LogicalOwnerId::new(kani::any()),
            sequence: EffectSeq::new(kani::any()),
        }
    }

    #[kani::proof]
    #[kani::unwind(7)]
    fn retained_names() {
        let persist = effect();
        let q = effect();
        let image: Option<Image> = kani::any();
        let named = Probe::new(persist, image).names(q);
        let scope = persist.epoch == q.epoch && persist.owner == q.owner;
        let (_, bits, words) = image.unwrap_or_default();
        let mut hits = 0u8;
        for i in 0..6 {
            if words[i] == q.sequence.get() {
                hits |= 1 << i;
            }
        }
        assert!(
            named == (persist == q || scope && hits & bits != 0),
            "O4: only populated words in scope or persist"
        );
        kani::cover!(image.is_none() && named, "persist alone");
        kani::cover!(scope && persist != q && hits & bits == 1, "recent");
        kani::cover!(scope && persist != q && hits & bits == 32, "landmark");
        kani::cover!(
            scope && image.is_some() && hits != 0 && !named,
            "inactive word"
        );
        kani::cover!(
            persist.owner != q.owner && persist.epoch == q.epoch && hits & bits != 0,
            "foreign owner"
        );
        kani::cover!(
            persist.epoch != q.epoch && persist.owner == q.owner && hits & bits != 0,
            "foreign epoch"
        );
    }

    #[kani::proof]
    #[kani::unwind(7)]
    fn resolution_step() {
        let persist = effect();
        let next = effect();
        let image: Option<Image> = kani::any();
        let (id, after) = Probe::new(persist, image).record(next);
        let accept = persist.epoch == next.epoch && persist.owner == next.owner;
        let (old, bits, before) = image.unwrap_or_default();
        let (rank, mask, words) = after.unwrap_or_default();
        assert!(persist == id && after.is_some() == (image.is_some() || accept));
        let advance = accept && old != u64::MAX;
        assert!(rank == if advance { old + 1 } else { old });
        let mut writes = 0u8;
        if accept {
            writes = if rank & 1 == 0 { 1 } else { 2 };
            // Each nibble selects the exponent modulo four.
            if rank & (rank - 1) == 0 {
                writes |= if rank & 0x1111_1111_1111_1111 != 0 {
                    4
                } else if rank & 0x2222_2222_2222_2222 != 0 {
                    8
                } else if rank & 0x4444_4444_4444_4444 != 0 {
                    16
                } else {
                    32
                };
            }
        }
        assert!(mask == bits | writes, "O5: presence tracks both writes");
        for i in 0..6 {
            let expected = if writes & (1 << i) != 0 {
                next.sequence.get()
            } else {
                before[i]
            };
            assert!(words[i] == expected, "O6: exact replacement");
        }
        kani::cover!(accept && image.is_none(), "first");
        kani::cover!(!accept && image.is_some(), "ignored");
        kani::cover!(accept && rank == 3, "only recent");
        kani::cover!(accept && rank == 16 && bits & 4 != 0, "landmark eviction");
        kani::cover!(accept && old == u64::MAX, "saturated");
    }

    use mqttiumd_core::{
        contract::receipts::*,
        owner::proof::{collection, prefix},
    };

    #[kani::proof]
    #[kani::unwind(9)]
    fn consumed_prefix() {
        // Any eight consecutive entries after a known prefix. The first
        // clear bit, or the end of this chunk, stops the extension.
        let (start, n, bits): (usize, usize, u8) = kani::any();
        kani::assume(start <= RECEIPT_WINDOW && n <= 8 && start + n <= RECEIPT_WINDOW);
        let found = prefix(start, |i| {
            (i < start + n).then(|| bits & (1 << (i - start)) != 0)
        });
        let expected = start + (bits.trailing_ones() as usize).min(n);
        assert!(found == expected, "O7: stop at first unknown");
        kani::cover!(
            n == 8 && found == start + 8 && found == RECEIPT_WINDOW,
            "end of window"
        );
        kani::cover!(n == 0, "empty");
        kani::cover!(start > 0 && n == 3 && bits == 5, "interior hole");
        kani::cover!(n > 1 && bits == 2, "first unknown");
    }

    fn closure() -> ReceiptClosure {
        ReceiptClosure {
            origin: ReceiptOrigin {
                incarnation: StoreIncarnation::new(kani::any()),
                epoch: RunEpoch::new(kani::any()),
                owner: LogicalOwnerId::new(kani::any()),
            },
            through: OperationSeq::new(kani::any()),
            publication_through: PublicationSeq::new(kani::any()),
            payload_through: PayloadSeq::new(kani::any()),
        }
    }

    #[kani::proof]
    fn collect_boundary() {
        let (registered, sweep, pressure): (bool, bool, bool) = kani::any();
        let (len, count): (usize, usize) = kani::any();
        kani::assume(count <= len && len <= RECEIPT_WINDOW);
        let ack = closure();
        let boundary = closure();
        let mut selected = None;
        let result = collection(registered, sweep, pressure, len, count, ack, |i| {
            selected = Some(i);
            boundary
        });
        let due =
            !registered || sweep || count >= RECEIPT_COLLECTION_TRIGGER || (pressure && count != 0);
        assert!(result.is_some() == due, "O8: exact trigger");
        if let Some(batch) = result {
            let last = if count == 0 {
                None
            } else if count > MAX_COLLECTION_ROWS as usize {
                Some(MAX_COLLECTION_ROWS as usize - 1)
            } else {
                Some(count - 1)
            };
            assert!(selected == last, "O9: last consumed and capped");
            assert!(batch.limit == MAX_COLLECTION_ROWS);
            assert!(
                batch.closure == if count == 0 { ack } else { boundary },
                "O10: complete closure"
            );
        }
        let normal = registered && !sweep;
        kani::cover!(
            normal && pressure && count == 1 && count < len && due,
            "pressure"
        );
        kani::cover!(
            normal && pressure && count == 0 && len > 0 && !due,
            "no progress"
        );
        kani::cover!(
            normal && !pressure && count + 1 == RECEIPT_COLLECTION_TRIGGER && !due,
            "below trigger"
        );
        kani::cover!(
            normal && !pressure && count == RECEIPT_COLLECTION_TRIGGER && due,
            "trigger"
        );
        kani::cover!(normal && count == RECEIPT_WINDOW && due, "cap");
        kani::cover!(!registered && !sweep && count == 0 && due, "registration");
        kani::cover!(registered && sweep && count == 0 && due, "sweep");
    }
}
