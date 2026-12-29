//! Arithmetic in the broker and in its wire encoder.
#[cfg(kani)]
mod harnesses {
    use core::time::Duration;
    use mqttiumd_core::{owner::publish_packet_size, times::*};

    fn duration() -> Duration {
        let nanos: u32 = kani::any();
        kani::assume(nanos < 1_000_000_000);
        Duration::new(kani::any(), nanos)
    }

    #[kani::proof]
    fn keep_alive() {
        let seconds: u16 = kani::any();
        let limit = keep_alive_enabled(seconds).then(|| keep_alive_ms(seconds));
        let ms = u64::from(seconds) * 1_500;
        assert!(
            limit == (seconds != 0).then_some(ms),
            "T1: strict Keep Alive deadline or disabled"
        );
        assert!(
            ms * 1_000_000 < u64::MAX,
            "T2: strict threshold fits in nanoseconds"
        );
        let elapsed: u64 = kani::any();
        let fire = limit.map(|v| v * 1_000_000 + 1);
        assert!(
            fire.is_some_and(|at| elapsed >= at) == (seconds != 0 && elapsed > ms * 1_000_000),
            "T2b: exactly the silent times past the limit"
        );
        kani::cover!(seconds == 1 && elapsed == 1_500_000_001, "first due");
        kani::cover!(seconds == 0 && limit.is_none(), "disabled");
        kani::cover!(seconds == u16::MAX && limit.is_some(), "maximum");
        kani::cover!(seconds == 1 && limit == Some(1500), "one second");
    }

    #[kani::proof]
    fn first_instant() {
        let span = duration();
        let strict: bool = kani::any();
        let n = span.subsec_nanos() + u32::from(strict);
        let carry = n == 1_000_000_000;
        let seconds = span.as_secs().checked_add(u64::from(carry));
        let result = fire_after(span, strict);
        assert!(
            result.map(|d| (d.as_secs(), d.subsec_nanos()))
                == seconds.map(|s| (s, if carry { 0 } else { n })),
            "T3: first nanosecond or unrepresentable"
        );
        kani::cover!(result.is_none(), "exhaustion");
        kani::cover!(!strict && span == Duration::MAX, "inclusive maximum");
        kani::cover!(
            strict && result.is_some_and(|at| at.subsec_nanos() == 0),
            "carry"
        );
    }

    #[kani::proof]
    fn ordered_grid() {
        let (a, b) = (duration(), duration());
        kani::assume(a <= b);
        assert!(
            grid_cell(a) <= grid_cell(b),
            "T4: cells do not go backwards"
        );
        assert!(
            !same_cell(a, b)
                || (b.as_secs() == a.as_secs()
                    && b.subsec_nanos() - a.subsec_nanos() < 100_000_000),
            "T5: equal cells are less than 100 ms apart"
        );
        kani::cover!(
            same_cell(a, b) && b.subsec_nanos() - a.subsec_nanos() == 99_999_999,
            "last nanosecond"
        );
        kani::cover!(!same_cell(a, b) && b == Duration::MAX, "different cells");
    }

    fn cap(ns: u128) -> u64 {
        ns.min(u128::from(u64::MAX)) as u64
    }

    #[kani::proof]
    fn grace_and_recheck() {
        let mut d = ReadDeferral {
            basis: kani::any(),
            first: kani::any(),
            recheck: kani::any(),
        };
        let (basis, now, sample): (u64, u64, u64) = kani::any();
        let reset = d.basis != basis;
        let start = if reset { now.max(sample) } else { d.first };
        let prior = if reset { start } else { d.recheck };
        let end = cap(u128::from(start) + 5_000_000_001);
        let step = cap(u128::from(if reset { start } else { now }) + 20_000_000);
        let allowed = d.read_grace(basis, now, || sample);
        assert!(
            d.basis == basis && d.first == start && allowed == (now < end),
            "T6: grace is fixed by the first reading"
        );
        let next = if now < end && end < step { end } else { step };
        assert!(
            d.recheck == next.max(prior),
            "T7: bounded step never retracts an alarm"
        );
        kani::cover!(reset && sample > now && allowed, "late sample");
        kani::cover!(!reset && allowed && step > end, "last step");
        kani::cover!(!reset && !allowed && now == end, "past grace");
        kani::cover!(step == u64::MAX, "saturated step");
    }

    #[kani::proof]
    fn unread() {
        let (basis, from, span, ask): (u64, u64, u64, bool) = kani::any();
        let d = ReadDeferral::after_read(basis, from, span, ask);
        let at = cap(u128::from(from) + u128::from(span));
        assert!(
            d.basis == basis && d.recheck == at && d.first == if ask { u64::MAX } else { at },
            "T8: unread recheck saturates"
        );
        kani::cover!(ask && d.asks(), "ask");
        kani::cover!(!ask && !d.asks(), "delay");
        kani::cover!(!ask && at == u64::MAX && d.asks(), "sentinel collision");
    }

    #[kani::proof]
    fn deferred_wake() {
        let d = ReadDeferral {
            basis: kani::any(),
            first: kani::any(),
            recheck: kani::any(),
        };
        let (basis, fire, unread): (u64, u64, bool) = kani::any();
        let at = d.judgment(|| basis, fire, d.recheck);
        let cancel = d.stale_ask(unread, || basis);
        if d.asks() {
            assert!(
                at == d.recheck && cancel == (!unread || basis != d.basis),
                "T12: query follows the unread basis"
            );
            // A query issued at or after fire cannot advance it. A stale
            // query is cancelled and the ordinary deadline is rechecked.
            assert!(
                cancel || d.recheck < fire || at >= fire,
                "T13: current query keeps the floor"
            );
        } else {
            let applies = d.basis == basis && basis != u64::MAX;
            assert!(
                !cancel && at == if applies { fire.max(d.recheck) } else { fire },
                "T14: only the matching basis may postpone the check"
            );
        }
        kani::cover!(cancel && at < fire, "early stale query");
        kani::cover!(d.asks() && !cancel && at >= fire, "current query");
        kani::cover!(!d.asks() && at > fire, "postponed");
        kani::cover!(
            !d.asks() && at == fire && d.recheck < fire,
            "ordinary floor"
        );
    }

    // Number of base-128 digits on the MQTT domain.
    fn digits(n: u128) -> u128 {
        1 + u128::from(n >> 7 != 0) + u128::from(n >> 14 != 0) + u128::from(n >> 21 != 0)
    }

    #[kani::proof]
    fn publication() {
        let (topic, payload, id, expiry, props): (usize, usize, bool, bool, usize) = kani::any();
        let size = publish_packet_size(topic, payload, id, expiry, props);
        let encoder =
            mqttiumd_wire::codec::publication_lengths(true, topic, payload, id, expiry, props);
        assert!(
            size == encoder.map(|(_, _, n)| n),
            "T9: admission equals encoder including overflow"
        );
        let properties = props as u128 + 5 * u128::from(expiry);
        // All lengths of a legal packet fit in 28 bits. Above this
        // domain only the equality of the two checked results is claimed.
        if topic <= 268_435_455 && payload <= 268_435_455 && props <= 268_435_455 {
            let body = (topic as u128 + payload as u128)
                + (2 + 2 * u128::from(id))
                + (digits(properties) + properties);
            let total = body + (digits(body) + 1);
            assert!(
                size == Some(total as usize),
                "T10: exact field sum with four byte length ceiling"
            );
            if body <= 268_435_455 {
                assert!(
                    encoder == Some((properties as usize, body as usize, total as usize)),
                    "T11: both encoded lengths"
                );
            }

            kani::cover!(
                topic == 1 && body == 268_435_455 && id && expiry,
                "largest MQTT packet"
            );
            kani::cover!(body == 127 && !id && !expiry, "one digit");
            kani::cover!(body == 128 && id, "two digits");
            kani::cover!(properties == 16_384 && digits(body) == 3, "three digits");
            kani::cover!(properties == 2_097_152 && body < 268_435_455, "four digits");
        }
        kani::cover!(size.is_none(), "overflow");
    }

    #[kani::proof]
    #[kani::unwind(5)]
    fn length_octets() {
        let value: usize = kani::any();
        kani::assume(value <= 268_435_455);
        let mut bytes = mqttiumd_wire::FrameBytes::empty();
        mqttiumd_wire::codec::push_varint_frame(&mut bytes, value);
        assert!(
            bytes.len() as u128 == digits(value as u128),
            "T15: encoder writes the predicted digit count"
        );
        kani::cover!(value == 0, "empty properties");
        kani::cover!(value == 128, "second digit");
        kani::cover!(value == 16_384, "third digit");
        kani::cover!(value == 268_435_455, "largest remaining length");
    }
}
