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
        let limit = (seconds != 0).then(|| keep_alive_ms(seconds));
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
    fn connect_deadline() {
        let budget = duration();
        let (arriving, taken, begun): (bool, bool, bool) = kani::any();
        let span = connect_span(budget, arriving, taken, || begun);
        let fire = span.and_then(|d| fire_after(d, true));
        let extra = if taken && begun { 2 } else { 0 };
        let seconds = budget.as_secs().checked_add(extra);
        let expected = seconds
            .map(|s| Duration::new(s, budget.subsec_nanos()))
            .unwrap_or(Duration::MAX);
        assert!(
            span == (!arriving).then_some(expected),
            "T16: only a taken takeover gains two seconds"
        );
        let nanos = budget.subsec_nanos() + 1;
        let carry = nanos == 1_000_000_000;
        let first = seconds
            .and_then(|s| s.checked_add(u64::from(carry)))
            .map(|s| (s, if carry { 0 } else { nanos }));
        assert!(
            fire.map(|d| (d.as_secs(), d.subsec_nanos())) == if arriving { None } else { first },
            "T17: strict CONNECT eligibility or unrepresentable"
        );
        kani::cover!(arriving && span.is_none(), "transport owns time");
        kani::cover!(!taken && begun && fire.is_some(), "untaken");
        kani::cover!(taken && !begun && fire.is_some(), "ordinary take");
        kani::cover!(
            taken && begun && carry && fire.is_some(),
            "takeover and carry"
        );
        kani::cover!(!arriving && seconds.is_none(), "extension saturates");
        kani::cover!(
            !arriving && seconds.is_some() && fire.is_none(),
            "strict step exhausted"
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
        // The final whole second contains only six representable tenths.
        kani::assume(b.as_secs() <= u64::MAX / 10);
        kani::assume(b.as_secs() != u64::MAX / 10 || b.subsec_nanos() < 600_000_000);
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
        kani::cover!(!same_cell(a, b) && grid_cell(b) == u64::MAX, "last cell");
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

    use mqttiumd_core::contract::{
        decimal::{DecimalError, append_digit, check_spelling, parse_u64},
        ids::*,
        message_expiry::{ExpiryState, MessageExpiry, MessageTime},
        session::{SessionDetachment, SessionExpiry},
    };

    #[kani::proof]
    fn message_lifetime() {
        let (start, waited, interval): (u64, u64, u32) = kani::any();
        let expiry = MessageExpiry {
            observed: MessageTime { logical: start },
            interval,
        };
        let left = u64::from(interval).saturating_sub(waited);
        let remaining = match expiry.after_seconds(waited) {
            ExpiryState::Expired => None,
            ExpiryState::Fresh { remaining } => Some(u64::from(remaining)),
        };
        assert!(
            remaining == (left != 0).then_some(left),
            "S1: only complete seconds count"
        );
        let span = u64::from(interval) * 1_000_000_000;
        assert!(
            expiry.deadline() == start.saturating_add(span),
            "S2: deadline clamps without wrapping"
        );
        kani::cover!(interval == 0 && remaining.is_none(), "zero");
        kani::cover!(waited == u64::MAX && remaining.is_none(), "old");
        kani::cover!(
            start == u64::MAX && interval == 1 && waited == 0 && remaining == Some(1),
            "fresh at saturation"
        );
        kani::cover!(
            start == 0 && interval == u32::MAX && waited == 1 && remaining.is_some(),
            "finite"
        );
        let m = MessageExpiry {
            observed: MessageTime { logical: 1 },
            interval: 1,
        };
        assert!(
            m.state(MessageTime { logical: 0 }) == ExpiryState::Fresh { remaining: 1 }
                && m.state(MessageTime {
                    logical: 1_000_000_000
                }) == ExpiryState::Fresh { remaining: 1 }
                && m.state(MessageTime {
                    logical: 1_000_000_001
                }) == ExpiryState::Expired,
            "S22: clock regression and the last fraction"
        );
    }

    fn operation(a: u64, b: u64, c: u64, d: u64) -> OperationId {
        OperationId::new(
            StoreIncarnation::new(a),
            RunEpoch::new(b),
            LogicalOwnerId::new(c),
            OperationSeq::new(d),
        )
    }

    #[kani::proof]
    fn detachment() {
        use SessionExpiry::*;
        let (which, start, deadline): (u8, u64, Option<u64>) = kani::any();
        let seconds = if which == 0 {
            u32::MAX - 1
        } else {
            u32::from(which)
        };
        let row = SessionDetachment {
            operation: operation(0, 0, 0, 0),
            deadline,
        };
        let after = After(seconds);
        let span = u64::from(seconds).checked_mul(1_000_000_000).unwrap();
        let expected = start.checked_add(span);
        let wire: u32 = kani::any();
        let parsed = SessionExpiry::from_wire(wire).unwrap();
        assert!(
            parsed.to_wire() == wire
                && parsed
                    == match wire {
                        0 => OnDisconnect,
                        u32::MAX => Never,
                        _ => After(wire),
                    },
            "S3: wire policies round trip"
        );
        assert!(
            after.deadline(start) == expected.map(Some),
            "S4: finite overflow refuses"
        );
        assert!(
            row.valid_for(after) == deadline.is_some_and(|d| d >= span),
            "S5: policy matches durable shape"
        );
        assert!(
            Never.deadline(start) == Some(None)
                && OnDisconnect.deadline(start) == Some(Some(start))
                && row.valid_for(Never) == deadline.is_none()
                && !row.valid_for(OnDisconnect)
                && After(0).deadline(start).is_none()
                && After(u32::MAX).deadline(start).is_none()
                && !row.valid_for(After(0))
                && !row.valid_for(After(u32::MAX)),
            "S6: permanent and immediate policies"
        );
        kani::cover!(deadline.is_none(), "forever");
        kani::cover!(seconds == 1 && deadline == Some(1_000_000_000), "minimum");
        kani::cover!(seconds == 1 && deadline == Some(999_999_999), "too early");
        kani::cover!(seconds == 1 && start == u64::MAX, "overflow");
        kani::cover!(seconds == u32::MAX - 1 && start == 0, "largest interval");
    }

    #[kani::proof]
    fn generation() {
        let raw: u64 = kani::any();
        let result = mqttiumd_core::owner::next_generation(ExchangeGeneration::new(raw));
        let last = raw as u32 == u32::MAX;
        assert!(
            result.map(ExchangeGeneration::get) == if last { Err(Exhausted) } else { Ok(raw + 1) },
            "S7: advance only within epoch"
        );
        kani::cover!(raw == u64::MAX, "last epoch");
        kani::cover!(last && raw != u64::MAX, "epoch crossing");
        kani::cover!(!last && raw > u64::from(u32::MAX), "advance");
    }

    #[kani::proof]
    #[kani::unwind(10)]
    fn identities() {
        let (a, b, c, d): (u64, u64, u64, u64) = kani::any();
        let id = operation(a, b, c, d);
        let bytes = id.to_be_bytes();
        assert!(
            u64::from_be_bytes(bytes[..8].try_into().unwrap()) == a
                && u64::from_be_bytes(bytes[8..16].try_into().unwrap()) == b
                && u64::from_be_bytes(bytes[16..24].try_into().unwrap()) == c
                && u64::from_be_bytes(bytes[24..].try_into().unwrap()) == d,
            "S8: big endian components in order"
        );
        assert!(
            OperationId::from_be_slice(&bytes) == Ok(id),
            "S9: scoped identity round trip"
        );
        let scalar = OperationSeq::new(d);
        assert!(
            OperationSeq::from_be_slice(&scalar.to_be_bytes()) == Ok(scalar),
            "S10: scalar identity round trip"
        );
        assert!(
            scalar.checked_next().map(OperationSeq::get) == d.checked_add(1).ok_or(Exhausted),
            "S11: checked increment"
        );
        assert!(
            (OperationSeq::new(a).to_be_bytes() < scalar.to_be_bytes()) == (a < d),
            "S12: lexical order"
        );
        // One expansion of each byte macro and both packet identifier types.
        let raw: u16 = kani::any();
        assert!(
            InboundPacketId::new(raw).map(InboundPacketId::get) == (raw != 0).then_some(raw)
                && OutboundPacketId::new(raw).map(OutboundPacketId::get)
                    == (raw != 0).then_some(raw),
            "S15: nonzero packet identifiers"
        );
        kani::cover!(raw == 0, "reserved zero");
        kani::cover!(raw == u16::MAX, "largest packet identifier");
        let n: usize = kani::any();
        kani::assume(n <= 33);
        let buffer = [0u8; 33];
        assert!(
            OperationId::from_be_slice(&buffer[..n]).is_ok() == (n == 32)
                && OperationSeq::from_be_slice(&buffer[..n]).is_ok() == (n == 8),
            "S13: exact lengths"
        );
        kani::cover!(n == 8 && d == u64::MAX, "scalar exhausted");
        kani::cover!(n == 32 && a != b && b != c && c != d, "distinct fields");
        kani::cover!(n == 33, "long");
        kani::cover!(n == 0, "short");
    }

    #[kani::proof]
    #[kani::unwind(23)]
    fn decimal_text() {
        let data: [u8; 21] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= 21);
        let bytes = &data[..len];
        let result = check_spelling(bytes);
        let mut valid = true;
        for &byte in bytes {
            valid &= (48..=57).contains(&byte);
        }
        let expected = if len == 0 {
            Err(DecimalError::Empty)
        } else if !valid {
            Err(DecimalError::NonDigit)
        } else if len > 1 && bytes[0] == 48 {
            Err(DecimalError::LeadingZero)
        } else if len > 20 {
            Err(DecimalError::TooLong)
        } else {
            Ok(())
        };
        assert!(result == expected, "S14: exact canonical syntax");
        kani::cover!(len == 0, "empty");
        kani::cover!(!valid, "non-digit");
        kani::cover!(result == Err(DecimalError::LeadingZero), "leading zero");
        kani::cover!(result == Err(DecimalError::TooLong), "too long");
        kani::cover!(result.is_ok() && len == 20, "longest");
        kani::cover!(result.is_ok() && bytes == b"0", "zero");
    }

    #[kani::proof]
    #[kani::unwind(22)]
    fn decimal_step() {
        let prefix: u64 = kani::any();
        let byte: u8 = kani::any();
        kani::assume(byte.is_ascii_digit());
        let exact = u128::from(prefix) * 10 + u128::from(byte - 48);
        let got = append_digit(prefix, byte - b'0');
        assert!(
            got == u64::try_from(exact).map_err(|_| DecimalError::Overflow),
            "S19: exact digit step"
        );
        assert!(
            parse_u64("18446744073709551615") == Ok(u64::MAX)
                && parse_u64("18446744073709551616") == Err(DecimalError::Overflow),
            "S20: assembled parser at the boundary"
        );
        kani::cover!(got == Ok(u64::MAX), "maximum");
        kani::cover!(exact == u128::from(u64::MAX) + 1, "addition overflow");
        kani::cover!(prefix == u64::MAX, "multiplication overflow");
    }
}
