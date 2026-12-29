//! Kani proofs of the stored ends and expiries of a session and of its first
//! form of opening (`mqttiumd_contract::session`), kind 8. The other openings
//! are in `recipe-openings`.

#[cfg(kani)]
#[path = "../../recipe-lists/src/bytes.rs"]
mod bytes;

#[cfg(kani)]
mod harnesses {
    use core::mem::forget;

    use mqttiumd_contract::ids::SessionId;
    use mqttiumd_contract::session::{
        SessionAction, SessionDetachment, SessionEndReason, SessionExpiry, SessionGuard,
        SessionLifecycle, encode_expiry, encode_guard, read_expiry, read_guard,
    };

    use crate::bytes::{Written, any_operation};

    // --- the expiry and the guard ---

    #[kani::proof]
    #[kani::unwind(4)]
    fn expiry_is_canonical() {
        let bytes: [u8; 6] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= 6);
        let mut rest = &bytes[..len];
        let got = read_expiry(&mut rest);
        if let Ok(expiry) = got {
            let mut out = Written::<6>::new();
            encode_expiry(&mut out, expiry);
            assert!(
                out.is(&bytes[..len - rest.len()]),
                "an expiry is written again to the same bytes"
            );
        }
        kani::cover!(matches!(got, Ok(SessionExpiry::OnDisconnect)));
        kani::cover!(matches!(got, Ok(SessionExpiry::Never)));
        kani::cover!(matches!(got, Ok(SessionExpiry::After(_))));
        kani::cover!(got.is_err() && len == 6);
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn guard_is_canonical() {
        let bytes: [u8; 42] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= 42);
        let mut rest = &bytes[..len];
        let got = read_guard(&mut rest);
        if let Ok(guard) = got {
            let mut out = Written::<42>::new();
            encode_guard(&mut out, guard);
            assert!(
                out.is(&bytes[..len - rest.len()]),
                "a guard is written again to the same bytes"
            );
        }
        kani::cover!(got.is_ok_and(|guard| guard.opened_by.is_some()));
        kani::cover!(got.is_ok_and(|guard| guard.opened_by.is_none()));
        kani::cover!(got.is_err() && len == 42);
    }

    // --- the changes of a session ---

    #[kani::proof]
    #[kani::unwind(4)]
    fn change_is_an_operation_and_an_action() {
        let mut bytes: [u8; 44] = kani::any();
        (bytes[0], bytes[33], bytes[42]) = (8, 1, 0);
        let mut rest = &bytes[1..];
        let got = SessionLifecycle::decode(&mut rest);
        kani::cover!(got.is_ok());
        if let Ok(change) = got {
            assert!(rest.is_empty(), "a change is read whole");
            let SessionAction::Close { guard, reason } = change.action else {
                panic!("the tag 1 is an end")
            };
            let change = SessionLifecycle {
                operation: change.operation,
                action: SessionAction::Close { guard, reason },
            };
            let mut out = Written::<44>::new();
            change.encode(&mut out);
            assert!(
                out.is(&bytes),
                "a change is written again to the same bytes"
            );
            forget(change);
        }
        let short = SessionLifecycle::decode(&mut &bytes[1..32]);
        assert!(short.is_err(), "an operation cut short is refused");
        forget(short);
    }

    /// What is accepted of the `bytes` of an action is written again to them.
    /// `same` gives back the action that it takes: the solver would lose which one
    /// it is, and that it has no guard.
    fn action_of<const SIZE: usize>(
        bytes: &[u8; SIZE],
        same: impl Fn(SessionAction) -> SessionAction,
    ) {
        let mut rest = &bytes[..];
        let got = SessionAction::decode(&mut rest);
        kani::cover!(got.is_ok());
        if let Ok(action) = got {
            assert!(rest.is_empty(), "an action is read whole");
            let action = same(action);
            let mut out = Written::<SIZE>::new();
            action.encode(&mut out);
            assert!(
                out.is(bytes),
                "an action is written again to the same bytes"
            );
            forget(action);
        }
        let short = SessionAction::decode(&mut &bytes[..SIZE - 1]);
        assert!(short.is_err(), "an action cut short is refused");
        forget(short);
    }

    fn unguarded(expected: Option<SessionGuard>) -> Option<SessionGuard> {
        assert!(expected.is_none(), "no guard is read where there is none");
        None
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn close_is_canonical() {
        let mut bytes: [u8; 11] = kani::any();
        (bytes[0], bytes[9]) = (1, 0);
        action_of(&bytes, |action| match action {
            SessionAction::Close { guard, reason } => SessionAction::Close { guard, reason },
            _ => panic!("another action"),
        });
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn detach_is_canonical() {
        let mut bytes: [u8; 19] = kani::any();
        (bytes[0], bytes[9], bytes[10]) = (3, 0, 1);
        action_of(&bytes, |action| match action {
            SessionAction::Detach {
                guard,
                expiry,
                observed_at,
            } => SessionAction::Detach {
                guard,
                expiry,
                observed_at,
            },
            _ => panic!("another action"),
        });
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn end_with_a_will_is_canonical() {
        let mut bytes: [u8; 20] = kani::any();
        (bytes[0], bytes[9], bytes[10]) = (6, 0, 1);
        action_of(&bytes, |action| match action {
            SessionAction::EndWill {
                guard,
                expiry,
                observed_at,
                publish,
            } => SessionAction::EndWill {
                guard,
                expiry,
                observed_at,
                publish,
            },
            _ => panic!("another action"),
        });
    }

    fn expire(action: SessionAction) -> SessionAction {
        match action {
            SessionAction::Expire {
                guard,
                detached,
                now,
            } => SessionAction::Expire {
                guard,
                detached,
                now,
            },
            _ => panic!("another action"),
        }
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn expire_is_canonical() {
        let mut bytes: [u8; 59] = kani::any();
        (bytes[0], bytes[9], bytes[42]) = (4, 0, 1);
        action_of(&bytes, expire);
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn expire_without_a_deadline_is_canonical() {
        let mut bytes: [u8; 51] = kani::any();
        (bytes[0], bytes[9], bytes[42]) = (4, 0, 0);
        action_of(&bytes, expire);
    }

    // An opening has no guard here, and a client identifier of one byte.

    #[kani::proof]
    #[kani::unwind(4)]
    fn open_is_canonical() {
        let mut bytes: [u8; 7] = kani::any();
        (bytes[0], bytes[3], bytes[4], bytes[5]) = (0, 0, 0, 1);
        action_of(&bytes, |action| match action {
            SessionAction::Open {
                client_id,
                expected,
                clean_start,
                expiry,
            } => SessionAction::Open {
                client_id,
                expected: unguarded(expected),
                clean_start,
                expiry,
            },
            _ => panic!("another action"),
        });
    }

    // --- what is written is read back ---

    fn any_guard() -> SessionGuard {
        SessionGuard {
            session: SessionId::new(kani::any()),
            opened_by: None,
        }
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn expiry_and_guard_round_trip() {
        let expiry = match kani::any::<u8>() {
            0 => SessionExpiry::OnDisconnect,
            1 => SessionExpiry::Never,
            _ => after(),
        };
        let mut out = Written::<5>::new();
        encode_expiry(&mut out, expiry);
        assert!(
            read_expiry(&mut out.reader().bytes) == Ok(expiry),
            "an expiry is read back"
        );
        let guard = SessionGuard {
            session: SessionId::new(kani::any()),
            opened_by: kani::any::<bool>().then(any_operation),
        };
        let mut out = Written::<41>::new();
        encode_guard(&mut out, guard);
        assert!(
            read_guard(&mut out.reader().bytes) == Ok(guard),
            "a guard is read back"
        );
    }

    /// A number of seconds: 0 and the greatest one say the two other expiries.
    fn after() -> SessionExpiry {
        let seconds = kani::any();
        kani::assume(seconds != 0 && seconds != u32::MAX);
        SessionExpiry::After(seconds)
    }

    /// An action, written, is read back whole.
    fn action_back<const SIZE: usize>(action: SessionAction) {
        let mut out = Written::<SIZE>::new();
        action.encode(&mut out);
        assert!(out.len == SIZE, "an action has its length");
        let mut rest = &out.bytes[..];
        let got = SessionAction::decode(&mut rest);
        assert!(
            rest.is_empty() && got.as_ref() == Ok(&action),
            "an action is read back"
        );
        forget((got, action));
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn close_round_trips() {
        let reason = match kani::any::<u8>() {
            0 => SessionEndReason::Disconnect,
            1 => SessionEndReason::TransportLost,
            2 => SessionEndReason::Replaced,
            3 => SessionEndReason::Startup,
            _ => SessionEndReason::PolicyRevoked,
        };
        action_back::<11>(SessionAction::Close {
            guard: any_guard(),
            reason,
        });
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn detach_round_trips() {
        action_back::<23>(SessionAction::Detach {
            guard: any_guard(),
            expiry: after(),
            observed_at: kani::any(),
        });
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn end_with_a_will_round_trips() {
        action_back::<24>(SessionAction::EndWill {
            guard: any_guard(),
            expiry: after(),
            observed_at: kani::any(),
            publish: kani::any(),
        });
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn expire_round_trips() {
        action_back::<59>(SessionAction::Expire {
            guard: any_guard(),
            detached: SessionDetachment {
                operation: any_operation(),
                deadline: Some(kani::any()),
            },
            now: kani::any(),
        });
    }
}
