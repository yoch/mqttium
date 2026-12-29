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
}
