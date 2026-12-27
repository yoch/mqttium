//! Kani proof of `mqttiumd_contract::window` (`Exchanges` and `Window`):
//!
//! 1. Full-domain (`size` in `1..=256`, `MOST_SENT = 256`) inductive proofs
//!    of `Exchanges::new`, `Exchanges::give_back`, `Exchanges::take`, and
//!    `Exchanges::acknowledge`: every identifier issued is free and within
//!    `1..=size`, no other exchange moves, and an identifier is freed only
//!    when its exchange ends (QoS 1 `PUBACK`, QoS 2 pre-release refusal
//!    `PUBREC >= 0x80`, or QoS 2 `PUBCOMP` after positive `PUBREC < 0x80`).
//! 2. Concrete-prefix proofs of `Window<u8>` (`enter`, `next_ready`, `acknowledge`,
//!    `give_back`, `drop_waiting`): no message is lost, none is delivered
//!    twice, messages leave in FIFO order without overtaking a waiting line,
//!    queued messages keep their QoS, `drop_waiting` partitions without loss
//!    or reorder, and a QoS 2 identifier is reused only after both sides
//!    have finished.

#[cfg(kani)]
mod harnesses {
    use mqttiumd_core::contract::ids::OutboundPacketId;
    use mqttiumd_core::contract::window::{
        Acknowledged, Acknowledgement, Exchanges, Identifiers, MOST_SENT, Window,
    };

    fn any_identifier() -> OutboundPacketId {
        let raw: u16 = kani::any();
        kani::assume(raw != 0);
        OutboundPacketId::new(raw).unwrap()
    }

    fn any_acknowledgement() -> Acknowledgement {
        match kani::any::<u8>() {
            0 => Acknowledgement::Puback,
            1 => Acknowledgement::Pubrec,
            _ => Acknowledgement::Pubcomp,
        }
    }

    /// Any window whose identifiers are within its size and whose marks are
    /// those of messages that it holds. Each step below keeps it so.
    fn any_window() -> Exchanges {
        let window = Exchanges {
            size: kani::any(),
            sent: Identifiers(kani::any()),
            exact: Identifiers(kani::any()),
            released: Identifiers(kani::any()),
        };
        kani::assume(sound(&window));
        window
    }

    fn sound(window: &Exchanges) -> bool {
        let (sent, exact) = (window.sent.0, window.exact.0);
        let released = window.released.0;
        let mut sound = 1 <= window.size && window.size <= MOST_SENT;
        for word in 0..sent.len() {
            let first = word as u16 * 64;
            let within = match window.size.saturating_sub(first) {
                0 => 0,
                n if n < 64 => (1 << n) - 1,
                _ => u64::MAX,
            };
            sound &= sent[word] & !within == 0
                && exact[word] & !sent[word] == 0
                && released[word] & !exact[word] == 0;
        }
        sound
    }

    /// Exact structural equality of two `Exchanges` values without invoking
    /// `memcmp`'s byte-by-byte loop inside CBMC.
    fn same_exchanges(a: &Exchanges, b: &Exchanges) -> bool {
        a.size == b.size
            && a.sent.0[0] == b.sent.0[0]
            && a.sent.0[1] == b.sent.0[1]
            && a.sent.0[2] == b.sent.0[2]
            && a.sent.0[3] == b.sent.0[3]
            && a.exact.0[0] == b.exact.0[0]
            && a.exact.0[1] == b.exact.0[1]
            && a.exact.0[2] == b.exact.0[2]
            && a.exact.0[3] == b.exact.0[3]
            && a.released.0[0] == b.released.0[0]
            && a.released.0[1] == b.released.0[1]
            && a.released.0[2] == b.released.0[2]
            && a.released.0[3] == b.released.0[3]
    }

    /// The exchange of `id`: held, at QoS 2, released.
    fn of(window: &Exchanges, id: OutboundPacketId) -> (bool, bool, bool) {
        let marks = (window.sent, window.exact, window.released);
        (marks.0.has(id), marks.1.has(id), marks.2.has(id))
    }

    #[kani::proof]
    #[kani::unwind(6)]
    fn new_and_give_back_keep_the_window_sound() {
        let asked: u16 = kani::any();
        let fresh = Exchanges::new(asked);
        assert!(sound(&fresh), "N1: a new window is sound");
        assert!(
            fresh.size == asked.clamp(1, MOST_SENT),
            "N2: its size is clamped to 1..=MOST_SENT"
        );
        assert!(fresh.held() == 0, "N3: a new window holds no message");
        kani::cover!(asked == 0, "zero asked clamps to one");
        kani::cover!(asked > MOST_SENT, "large asked clamps to MOST_SENT");

        let before = any_window();
        let mut after = before;
        let (id, other) = (any_identifier(), any_identifier());
        after.give_back(id);
        assert!(sound(&after), "G1: give_back keeps the window sound");
        assert!(
            of(&after, id) == (false, false, false),
            "G2: give_back clears its identifier"
        );
        if other != id {
            assert!(
                of(&after, other) == of(&before, other),
                "G3: give_back moves no other exchange"
            );
        }
        kani::cover!(
            before.released.has(id),
            "give_back clears a released QoS 2 identifier"
        );
    }

    #[kani::proof]
    #[kani::unwind(6)]
    fn take_gives_a_free_identifier() {
        let before = any_window();
        let mut after = before;
        let exactly_once: bool = kani::any();
        let other = any_identifier();
        let given = after.take(exactly_once);
        match given {
            Some(id) => {
                assert!(id.get() <= before.size, "T2: within the size");
                assert!(!before.sent.has(id), "T3: it held no message");
                assert!(
                    of(&after, id) == (true, exactly_once, false),
                    "T4: its exchange begins"
                );
                if other != id {
                    assert!(
                        of(&after, other) == of(&before, other),
                        "T5: no other moves"
                    );
                }
                kani::cover!(id.get() == MOST_SENT, "the last identifier");
            }
            None => {
                if other.get() <= before.size {
                    assert!(before.sent.has(other), "T6: it holds all that it can");
                }
                assert!(same_exchanges(&after, &before), "T7: nothing moves");
                kani::cover!(before.size == 1, "a window of one");
            }
        }
        assert!(sound(&after), "T1: the window stays sound");
    }

    #[kani::proof]
    #[kani::unwind(6)]
    fn an_acknowledgement_moves_its_own_exchange() {
        let before = any_window();
        let mut after = before;
        let said = any_acknowledgement();
        let (id, other) = (any_identifier(), any_identifier());
        let reason: u8 = kani::any();
        let answer = after.acknowledge(said, id, reason);
        assert!(sound(&after), "A1: the window stays sound");
        if other != id {
            assert!(
                of(&after, other) == of(&before, other),
                "A2: no other moves"
            );
        }
        let (held, exact, released) = of(&before, id);
        match answer {
            Acknowledged::Over => {
                assert!(held && !after.sent.has(id), "A3: a message leaves");
                assert!(
                    match said {
                        Acknowledgement::Puback => !exact,
                        Acknowledgement::Pubrec => exact && !released && reason >= 0x80,
                        Acknowledgement::Pubcomp => released,
                    },
                    "A4: by the packet that ends its exchange"
                );
            }
            Acknowledged::Release => {
                assert!(
                    said == Acknowledgement::Pubrec && reason < 0x80 && exact,
                    "A5: a PUBREL answers a PUBREC"
                );
                assert!(of(&after, id) == (true, true, true), "A6: it is released");
                assert!(
                    after.sent.has(id),
                    "A9: a positive PUBREC keeps the identifier held until PUBCOMP"
                );
            }
            Acknowledged::Ignored | Acknowledged::Refused => {
                assert!(same_exchanges(&after, &before), "A7: nothing moves");
            }
        }
        assert!(
            (answer == Acknowledged::Refused) == !said.accepts(reason),
            "A8: only what is not of the protocol is refused"
        );
        kani::cover!(
            answer == Acknowledged::Release && released,
            "a second PUBREC"
        );
        kani::cover!(
            answer == Acknowledged::Over && said == Acknowledgement::Pubcomp,
            "a PUBCOMP"
        );
        kani::cover!(
            answer == Acknowledged::Over && said == Acknowledgement::Pubrec,
            "a refusing PUBREC before release"
        );
        kani::cover!(
            answer == Acknowledged::Ignored
                && said == Acknowledgement::Pubrec
                && released
                && reason >= 0x80,
            "a refusing PUBREC after release is ignored"
        );
        kani::cover!(answer == Acknowledged::Ignored && held, "not expected now");
    }

    #[kani::proof]
    #[kani::unwind(5)]
    fn window_keeps_fifo_order_loses_none_and_delivers_none_twice() {
        let id1 = OutboundPacketId::new(1).unwrap();
        let m0: u8 = kani::any();
        let m1: u8 = kani::any();
        let m2: u8 = kani::any();
        let q0: bool = kani::any();
        let q1: bool = kani::any();
        let q2: bool = kani::any();

        let mut window: Window<u8> = Window::new(1);

        // m0 enters an empty window of size 1 and leaves immediately with id 1.
        assert!(
            window.enter(q0, m0) == Some((id1, m0)),
            "W1: no message is delivered twice or swapped"
        );
        assert!(
            window.held() == 1 && window.waiting() == 0,
            "W3: no message is lost"
        );

        // m1 enters a full window: it must queue, never drop or reuse id 1.
        assert!(
            window.enter(q1, m1).is_none(),
            "W4: full window issues no identifier"
        );
        assert!(
            window.held() == 1 && window.waiting() == 1,
            "W3: no message is lost"
        );

        // Calling next_ready() while full must return None and leave m1 in line.
        assert!(
            window.next_ready().is_none(),
            "W4: full window issues no identifier"
        );
        assert!(
            window.held() == 1 && window.waiting() == 1,
            "W3: no message is lost"
        );

        // Free id 1 (m0 ends); m1 is still waiting, so entering m2 must queue
        // behind m1 rather than overtaking it into the free slot.
        window.give_back(id1);
        assert!(
            window.held() == 0 && window.waiting() == 1,
            "W3: no message is lost"
        );
        assert!(
            window.enter(q2, m2).is_none(),
            "W6: a new message waits behind those already in line"
        );
        assert!(
            window.held() == 0 && window.waiting() == 2,
            "W3: no message is lost"
        );

        // Drain the line: m1 leaves first, then m2, then nothing (none lost,
        // none delivered twice, exact FIFO order).
        assert!(
            window.next_ready() == Some((id1, m1)),
            "W2: messages leave in FIFO order"
        );
        assert!(
            window.held() == 1 && window.waiting() == 1,
            "W3: no message is lost"
        );
        window.give_back(id1);
        assert!(
            window.next_ready() == Some((id1, m2)),
            "W2: messages leave in FIFO order"
        );
        assert!(
            window.held() == 1 && window.waiting() == 0,
            "W3: no message is lost"
        );
        window.give_back(id1);
        assert!(
            window.next_ready().is_none() && window.held() == 0 && window.waiting() == 0,
            "W1: no message is delivered twice or swapped"
        );

        kani::cover!(q0 && !q1 && q2, "mixed QoS messages keep exact FIFO order");
    }

    #[kani::proof]
    #[kani::unwind(5)]
    fn qos2_identifier_waits_for_both_sides_before_next_message_leaves() {
        let id1 = OutboundPacketId::new(1).unwrap();
        let m0: u8 = kani::any();
        let m1: u8 = kani::any();
        let q1: bool = kani::any();

        let mut window: Window<u8> = Window::new(1);
        assert!(window.enter(true, m0) == Some((id1, m0)));
        assert!(window.enter(q1, m1).is_none());

        // Before PUBREC, any PUBACK or PUBCOMP (with any u8 reason) cannot
        // free id1 or let m1 leave.
        let r_early: u8 = kani::any();
        let early_pkt = if kani::any() {
            Acknowledgement::Puback
        } else {
            Acknowledgement::Pubcomp
        };
        let early_ans = window.acknowledge(early_pkt, id1, r_early);
        assert!(
            early_ans
                == if early_pkt.accepts(r_early) {
                    Acknowledged::Ignored
                } else {
                    Acknowledged::Refused
                },
            "Q1: neither PUBACK nor early PUBCOMP ends a QoS 2 exchange"
        );
        assert!(
            window.next_ready().is_none() && window.held() == 1 && window.waiting() == 1,
            "Q2: identifier stays held until both sides finish"
        );

        let r_pubrec: u8 = kani::any();
        kani::assume(Acknowledgement::Pubrec.accepts(r_pubrec));
        if r_pubrec >= 0x80 {
            // Receiver refused before release: exchange ends immediately.
            assert!(
                window.acknowledge(Acknowledgement::Pubrec, id1, r_pubrec) == Acknowledged::Over,
                "Q3: pre-release refusal PUBREC ends QoS 2 exchange"
            );
            kani::cover!(true, "QoS 2 refused before release");
        } else {
            // Positive PUBREC moves to released; id1 MUST stay held until PUBCOMP.
            assert!(
                window.acknowledge(Acknowledgement::Pubrec, id1, r_pubrec) == Acknowledged::Release,
                "Q2: identifier stays held until both sides finish"
            );
            assert!(
                window.next_ready().is_none() && window.held() == 1 && window.waiting() == 1,
                "Q2: identifier stays held until both sides finish"
            );

            // While released, any PUBACK or PUBREC (positive or negative) still
            // leaves id1 held and m1 waiting.
            let r_mid: u8 = kani::any();
            let mid_pkt = if kani::any() {
                Acknowledgement::Puback
            } else {
                Acknowledgement::Pubrec
            };
            let mid_ans = window.acknowledge(mid_pkt, id1, r_mid);
            let expected_mid = if !mid_pkt.accepts(r_mid) {
                Acknowledged::Refused
            } else if mid_pkt == Acknowledgement::Pubrec && r_mid < 0x80 {
                Acknowledged::Release
            } else {
                Acknowledged::Ignored
            };
            assert!(
                mid_ans == expected_mid,
                "Q2: identifier stays held until both sides finish"
            );
            assert!(
                window.next_ready().is_none() && window.held() == 1 && window.waiting() == 1,
                "Q2: identifier stays held until both sides finish"
            );

            // Both sides finish only when PUBCOMP arrives.
            let r_comp: u8 = kani::any();
            kani::assume(Acknowledgement::Pubcomp.accepts(r_comp));
            assert!(
                window.acknowledge(Acknowledgement::Pubcomp, id1, r_comp) == Acknowledged::Over,
                "Q4: PUBCOMP after PUBREC frees the identifier"
            );
            kani::cover!(r_comp == 0, "QoS 2 completed by PUBCOMP 0x00");
            kani::cover!(r_comp == 0x92, "QoS 2 completed by PUBCOMP 0x92");
        }

        // Now id1 is free and m1 leaves with its own QoS intact.
        assert!(
            window.next_ready() == Some((id1, m1)),
            "W2: messages leave in FIFO order"
        );
        assert!(
            window.held() == 1 && window.waiting() == 0,
            "W3: no message is lost"
        );
        let after_puback = window.acknowledge(Acknowledgement::Puback, id1, 0);
        assert!(
            after_puback
                == if q1 {
                    Acknowledged::Ignored
                } else {
                    Acknowledged::Over
                },
            "W5: a queued message keeps its QoS when leaving the line"
        );
        kani::cover!(q1, "queued QoS 2 message retains QoS 2 after next_ready");
        kani::cover!(!q1, "queued QoS 1 message retains QoS 1 after next_ready");
    }

    #[kani::proof]
    #[kani::unwind(5)]
    fn drop_waiting_partitions_without_loss_or_reorder() {
        let id1 = OutboundPacketId::new(1).unwrap();
        let mut window: Window<u8> = Window::new(1);
        assert!(window.enter(false, 0) == Some((id1, 0)));
        assert!(window.enter(false, 1).is_none());
        assert!(window.enter(true, 2).is_none());

        let keep1: bool = kani::any();
        let keep2: bool = kani::any();
        let dropped = window.drop_waiting(|&m| if m == 1 { keep1 } else { keep2 });

        let expected_dropped = usize::from(!keep1) + usize::from(!keep2);
        let expected_kept = usize::from(keep1) + usize::from(keep2);
        assert!(
            dropped.len() == expected_dropped
                && window.waiting() == expected_kept
                && window.held() == 1,
            "D1: drop_waiting partitions waiting messages without loss or reorder"
        );
        match (keep1, keep2) {
            (false, false) => assert!(
                dropped[0] == 1 && dropped[1] == 2,
                "D1: drop_waiting partitions waiting messages without loss or reorder"
            ),
            (false, true) => assert!(
                dropped[0] == 1,
                "D1: drop_waiting partitions waiting messages without loss or reorder"
            ),
            (true, false) => assert!(
                dropped[0] == 2,
                "D1: drop_waiting partitions waiting messages without loss or reorder"
            ),
            (true, true) => {}
        }

        // Drain the kept messages and verify exact FIFO order and no extras.
        assert!(window.acknowledge(Acknowledgement::Puback, id1, 0) == Acknowledged::Over);
        if keep1 {
            assert!(
                window.next_ready() == Some((id1, 1)),
                "D1: drop_waiting partitions waiting messages without loss or reorder"
            );
            window.give_back(id1);
        }
        if keep2 {
            assert!(
                window.next_ready() == Some((id1, 2)),
                "D1: drop_waiting partitions waiting messages without loss or reorder"
            );
            window.give_back(id1);
        }
        assert!(
            window.next_ready().is_none() && window.waiting() == 0 && window.held() == 0,
            "D1: drop_waiting partitions waiting messages without loss or reorder"
        );
        kani::cover!(keep1 && !keep2, "keep first, drop second");
        kani::cover!(!keep1 && keep2, "drop first, keep second");
        kani::cover!(!keep1 && !keep2, "drop both in order");
        kani::cover!(keep1 && keep2, "keep both in order");
    }
}
