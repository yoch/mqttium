//! Kani proofs of `mqttiumd_wire::codec` CONNECT decoding (`valid_connect`,
//! `client_connect`, and `check_client_id`) against MQTT 3.1.1 §3.1 and
//! MQTT 5.0 §3.1, compiled without the `mutants` feature.
//!
//! Harnesses:
//! 1. `connect_arbitrary_bytes_exact`: completely arbitrary 0..=12-byte bodies
//!    (unconstrained Protocol Name, Level, Flags, Keep Alive, ClientID length),
//!    all `v311` and credential profile settings. Proves totality (no panic),
//!    exact acceptance against an independent §3.1 specification, rejection of
//!    every invalid name/level/flag/truncation, and exact returned fields.
//! 2. `connect_v311_will_credentials_and_flags_exact`: 27-byte MQTT 3.1.1 /
//!    bridge CONNECT with all 256 flag values, symbolic Keep Alive, ClientID,
//!    Will topic/payload, User Name, Password, and listener flags. Proves exact
//!    §3.1 acceptance (reserved bit, Will QoS 3, Will topic rules, trailing
//!    bytes) and byte-exact returned fields.
//! 3. `connect_v5_will_credentials_and_flags_exact`: 29-byte MQTT 5.0 CONNECT
//!    with all 256 flag values, symbolic Keep Alive, ClientID, Will topic and
//!    payload, User Name, Password, and listener flags. Proves exact §3.1
//!    acceptance and byte-exact returned fields.
//! 4. `connect_credentials_by_version_exact`: 16-byte MQTT 3.1.1 vs 17-byte
//!    MQTT 5.0 CONNECT across all 256 flags, proving MQTT-3.1.2-22 (V3.1.1
//!    forbids Password without User Name) vs MQTT 5.0 §3.1.2.9 (V5.0 allows
//!    Password without User Name), Will-bits-without-Will-flag rejection, and
//!    truncated Will/Password rejection.
//! 5. `client_connect_packages_owned_fields_exact`: end-to-end check of
//!    `client_connect` (owned `SharedBytes`, `WillSpec`, `Credentials`) and
//!    `check_client_id` (MQTT-3.1.3-7 / MQTT-3.1.3-8 for both versions).

#[cfg(kani)]
mod harnesses {
    use mqttiumd_contract::packet::Qos;
    use mqttiumd_contract::session::SessionExpiry;
    use mqttiumd_wire::codec::{
        Bounds, Error, ErrorKind, Version, Versions, check_client_id, client_connect,
        offer_credentials, serve_versions, topic, valid_connect,
    };

    // -------------------------------------------------------------------------
    // Independent MQTT 1.5.4 UTF-8 and §4.7.1 topic-name helpers (loop-free;
    // proved equivalent to `codec::utf8` on 0..=4 bytes in `mqttiumd-proof-wire`)
    // -------------------------------------------------------------------------

    /// Flat, loop-free MQTT 1.5.4 UTF-8 validator for 0..=2-byte slices.
    fn valid_mqtt_utf8_2(bytes: &[u8]) -> bool {
        let len = bytes.len();
        if len == 0 {
            return true;
        }
        if len == 1 {
            return (0x20..0x7f).contains(&bytes[0]);
        }
        if len == 2 {
            let b0 = bytes[0];
            let b1 = bytes[1];
            if (0x20..0x7f).contains(&b0) && (0x20..0x7f).contains(&b1) {
                return true;
            }
            if (0xC2..=0xDF).contains(&b0) && (b1 & 0xC0) == 0x80 {
                return !(b0 == 0xC2 && b1 <= 0x9F);
            }
            return false;
        }
        false
    }

    /// Independent MQTT §4.7.1 topic name check on 0..=2-byte slices:
    /// non-empty, valid MQTT 1.5.4 UTF-8, and free of `+` and `#`.
    fn spec_valid_topic_name_2(bytes: &[u8]) -> bool {
        let len = bytes.len();
        if len == 0 || len > 2 || !valid_mqtt_utf8_2(bytes) {
            return false;
        }
        bytes[0] != b'+' && bytes[0] != b'#' && (len < 2 || (bytes[1] != b'+' && bytes[1] != b'#'))
    }

    fn slices_eq_2(a: &[u8], b: &[u8]) -> bool {
        a.len() == b.len() && (a.is_empty() || a[0] == b[0]) && (a.len() < 2 || a[1] == b[1])
    }

    // -------------------------------------------------------------------------
    // Stubs (zero `unsafe`, asserted bounds)
    // -------------------------------------------------------------------------

    #[allow(dead_code, invalid_from_utf8)]
    const MODEL_UTF8_ERROR: core::str::Utf8Error = match core::str::from_utf8(&[0xFF]) {
        Err(err) => err,
        Ok(_) => unreachable!(),
    };

    #[allow(dead_code)]
    const ASCII_128: &str = "\x00\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0a\x0b\x0c\x0d\x0e\x0f\
\x10\x11\x12\x13\x14\x15\x16\x17\x18\x19\x1a\x1b\x1c\x1d\x1e\x1f\
\x20!\"#$%&'()*+,-./0123456789:;<=>?\
@ABCDEFGHIJKLMNOPQRSTUVWXYZ[\\]^_\
`abcdefghijklmnopqrstuvwxyz{|}~\x7f";
    const _: [(); 128] = [(); ASCII_128.len()];

    /// Sound `codec::utf8` stub for CONNECT harnesses: exact MQTT 1.5.4 on
    /// 0..=2-byte slices (all ClientID, Will Topic, and User Name fields); on
    /// 3..=10-byte slices (Protocol Name only), returns `Ok(())` so
    /// `valid_connect` enforces `== b"MQTT"` (which is valid ASCII) and rejects
    /// every other 3..=10-byte name.
    #[allow(dead_code)]
    fn model_codec_utf8_connect(bytes: &[u8]) -> Result<(), Error> {
        let len = bytes.len();
        assert!(
            len <= 10,
            "C0: stubbed codec::utf8 only sees 0..=10-byte slices here"
        );
        if len <= 2 {
            if valid_mqtt_utf8_2(bytes) {
                Ok(())
            } else {
                Err(topic(&[]).unwrap_err())
            }
        } else {
            Ok(())
        }
    }

    /// Asserts `core::str::from_utf8` is unreachable in harnesses without PFI=1.
    #[allow(dead_code)]
    fn model_from_utf8_unreachable(_bytes: &[u8]) -> Result<&str, core::str::Utf8Error> {
        unreachable!("C0: core::str::from_utf8 is unreachable in this harness")
    }

    /// Exact, zero-`unsafe`, loop-free `core::str::from_utf8` stub returning
    /// the real `&str` for 0..=1-byte slices (used by `client_connect` ->
    /// `Credentials::read` on 1-byte User Name).
    #[allow(dead_code)]
    fn model_from_utf8_1(bytes: &[u8]) -> Result<&str, core::str::Utf8Error> {
        assert!(
            bytes.len() <= 1,
            "C0: stubbed core::str::from_utf8 only sees 0..=1-byte slices here"
        );
        if bytes.is_empty() {
            Ok("")
        } else if bytes[0] < 0x80 {
            let b = usize::from(bytes[0]);
            Ok(&ASCII_128[b..b + 1])
        } else {
            Err(MODEL_UTF8_ERROR)
        }
    }

    /// No-op stub for `zeroize::optimization_barrier` (contains aarch64 inline
    /// `asm!("# {}")` unsupported by Kani; does not affect byte values).
    #[allow(dead_code)]
    fn noop_barrier<T: ?Sized>(_val: &T) {}

    fn test_bounds() -> Bounds {
        Bounds {
            max_packet: 128,
            max_client_id: 16,
            max_topic: 16,
            max_filters: 8,
            max_payload: 16,
            bridge: false,
        }
    }

    // -------------------------------------------------------------------------
    // Harness 1: Completely arbitrary 0..=12-byte CONNECT bodies
    // -------------------------------------------------------------------------

    struct SpecConnect12 {
        clean_start: bool,
        expiry: SessionExpiry,
        keep_alive: u16,
    }

    /// Independent MQTT 3.1.1 §3.1 specification for any 0..=12-byte CONNECT
    /// body when only 3.1.1 is served (minimum valid V5 CONNECT is 13 bytes,
    /// and any Will / User Name / Password / non-empty ClientID needs >= 13
    /// bytes).
    fn spec_connect_12(body: &[u8], v311_served: bool) -> Option<SpecConnect12> {
        if body.len() != 12 {
            return None;
        }
        if body[0] != 0
            || body[1] != 4
            || body[2] != b'M'
            || body[3] != b'Q'
            || body[4] != b'T'
            || body[5] != b'T'
        {
            return None;
        }
        if !v311_served || (body[6] != 4 && body[6] != 0x84) {
            return None;
        }
        let flags = body[7];
        // Reserved bit 0, Will, Will QoS, Will Retain, Password, User Name must
        // all be 0 (any of Will/User/Pass requires >= 2 more bytes past ClientID).
        if (flags & !0x02) != 0 {
            return None;
        }
        // Empty ClientID (0x00, 0x00) is the only ClientID fitting in 12 bytes.
        if body[10] != 0 || body[11] != 0 {
            return None;
        }
        let clean_start = (flags & 0x02) != 0;
        let expiry = if clean_start {
            SessionExpiry::OnDisconnect
        } else {
            SessionExpiry::Never
        };
        Some(SpecConnect12 {
            clean_start,
            expiry,
            keep_alive: u16::from_be_bytes([body[8], body[9]]),
        })
    }

    #[kani::proof]
    #[kani::stub(mqttiumd_wire::codec::utf8, model_codec_utf8_connect)]
    #[kani::stub(core::str::from_utf8, model_from_utf8_unreachable)]
    #[kani::unwind(5)]
    fn connect_arbitrary_bytes_exact() {
        let raw: [u8; 12] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= 12);
        let body = &raw[..len];

        let creds_offered: bool = kani::any();
        let v311_served: bool = kani::any();
        offer_credentials(creds_offered);
        serve_versions(Versions {
            v311: v311_served,
            v5: false,
        });

        let expected = spec_connect_12(body, v311_served);
        let actual = valid_connect(body, test_bounds());

        match (&expected, actual) {
            (None, Err(_)) => {}
            (Some(spec), Ok(c)) => {
                assert!(c.version == Version::V311, "C1b: decoded version is V311");
                assert!(
                    c.clean_start == spec.clean_start,
                    "C1b: clean_start matches"
                );
                assert!(c.expiry == spec.expiry, "C1b: expiry matches clean_start");
                assert!(c.keep_alive == spec.keep_alive, "C1b: keep_alive matches");
                assert!(c.client_id.is_empty(), "C1b: client_id is empty");
                assert!(c.will.is_none(), "C1b: no will");
                assert!(c.user_name.is_none(), "C1b: no user_name");
                assert!(c.password.is_none(), "C1b: no password");
            }
            (None, Ok(_)) => panic!("C1a: valid_connect accepted input forbidden by §3.1"),
            (Some(_), Err(_)) => panic!("C1a: valid_connect rejected valid §3.1 CONNECT"),
        }

        kani::cover!(
            len == 12 && raw[6] == 4 && raw[7] == 0x02 && expected.is_some(),
            "C1-valid-v311-clean"
        );
        kani::cover!(
            len == 12 && raw[6] == 0x84 && raw[7] == 0x00 && expected.is_some(),
            "C1-valid-bridge-persistent"
        );
        kani::cover!(
            len == 12 && raw[2] != b'M' && expected.is_none(),
            "C1-bad-protocol-name-rejected"
        );
    }

    // -------------------------------------------------------------------------
    // Harness 2: MQTT 3.1.1 / bridge full CONNECT across all 256 flags, Will,
    // User Name, Password, and implicit trailing-bytes rejection.
    // -------------------------------------------------------------------------
    #[kani::proof]
    #[kani::stub(mqttiumd_wire::codec::utf8, model_codec_utf8_connect)]
    #[kani::stub(core::str::from_utf8, model_from_utf8_unreachable)]
    #[kani::unwind(5)]
    fn connect_v311_will_credentials_and_flags_exact() {
        let flags: u8 = kani::any();
        let keep_alive: u16 = kani::any();
        let [ka0, ka1] = keep_alive.to_be_bytes();
        let cid_b: u8 = kani::any();
        let wt0: u8 = kani::any();
        let wt1: u8 = kani::any();
        let wp0: u8 = kani::any();
        let wp1: u8 = kani::any();
        let u_b: u8 = kani::any();
        let p_b: u8 = kani::any();
        let creds_offered: bool = kani::any();
        let v311_served: bool = kani::any();

        // 27-byte packet containing all fields (ClientID, Will topic/payload,
        // User Name, Password). Any flag clearing Will/User/Pass leaves
        // unconsumed trailing bytes (except when flags request a different
        // parse that either fails or leaves trailing bytes — verified against
        // an exact byte-level §3.1 reader below).
        let pkt = [
            0, 4, b'M', b'Q', b'T', b'T', 4, flags, ka0, ka1, 0, 1, cid_b, 0, 2, wt0, wt1, 0, 2,
            wp0, wp1, 0, 1, u_b, 0, 1, p_b,
        ];

        let will_flag = (flags & 0x04) != 0;
        let will_qos_bits = (flags >> 3) & 0x03;
        let will_retain = (flags & 0x20) != 0;
        let password_flag = (flags & 0x40) != 0;
        let username_flag = (flags & 0x80) != 0;

        // Exact §3.1 acceptance on these 27 bytes:
        // - If will=1, user=1, pass=1: consumes 10 + 3 + 4 + 4 + 3 + 3 = 27 bytes.
        // - Any other flag combo consumes < 27 bytes (since each omitted field
        //   is >= 3 bytes and no field length header here exceeds 2), so
        //   trailing bytes remain -> MUST be rejected!
        let flags_ok = (flags & 0x01) == 0
            && will_flag
            && will_qos_bits != 3
            && username_flag
            && password_flag;
        let cid = [cid_b];
        let wt = [wt0, wt1];
        let wp = [wp0, wp1];
        let user = [u_b];
        let pass = [p_b];
        let should_accept = v311_served
            && creds_offered
            && flags_ok
            && valid_mqtt_utf8_2(&cid)
            && spec_valid_topic_name_2(&wt)
            && valid_mqtt_utf8_2(&user);

        offer_credentials(creds_offered);
        serve_versions(Versions {
            v311: v311_served,
            v5: false,
        });
        let res = valid_connect(&pkt, test_bounds());

        assert!(
            res.is_ok() == should_accept,
            "C2a: V3.1.1 CONNECT acceptance matches §3.1"
        );
        if v311_served && (flags & 0x01) != 0 {
            assert!(
                res.as_ref()
                    .is_err_and(|err| err.kind() == ErrorKind::Malformed),
                "C2c: reserved Connect Flag bit 0 is rejected as Malformed (MQTT-3.1.2-3)"
            );
        }
        if let Ok(c) = res {
            assert!(c.version == Version::V311, "C2b: version is V311");
            assert!(
                c.clean_start == ((flags & 0x02) != 0),
                "C2b: clean_start preserved"
            );
            let exp_expiry = if (flags & 0x02) == 0 {
                SessionExpiry::Never
            } else {
                SessionExpiry::OnDisconnect
            };
            assert!(c.expiry == exp_expiry, "C2b: V3.1.1 expiry preserved");
            assert!(c.keep_alive == keep_alive, "C2b: keep_alive preserved");
            assert!(slices_eq_2(c.client_id, &cid), "C2b: client_id preserved");
            let w = c.will.expect("C2b: will present");
            let exp_qos = match will_qos_bits {
                0 => Qos::AtMostOnce,
                1 => Qos::AtLeastOnce,
                _ => Qos::ExactlyOnce,
            };
            assert!(w.qos == exp_qos, "C2b: will qos preserved");
            assert!(w.retain == will_retain, "C2b: will retain preserved");
            assert!(slices_eq_2(w.topic, &wt), "C2b: will topic preserved");
            assert!(slices_eq_2(w.payload, &wp), "C2b: will payload preserved");
            assert!(
                c.user_name.is_some_and(|u| slices_eq_2(u, &user)),
                "C2b: user_name preserved"
            );
            assert!(
                c.password.is_some_and(|p| slices_eq_2(p, &pass)),
                "C2b: password preserved"
            );
        }

        kani::cover!(
            should_accept && will_retain && will_qos_bits == 2,
            "C2-v311-full-qos2-retain"
        );
        kani::cover!(v311_served && (flags & 1) != 0, "C2-reserved-bit-rejected");
        kani::cover!(
            !should_accept && !will_flag && !username_flag && !password_flag && flags == 0x02,
            "C2-trailing-fields-rejected"
        );
    }

    // -------------------------------------------------------------------------
    // Harness 3: MQTT 5.0 full CONNECT across all 256 flags, Will, User Name,
    // Password, and implicit trailing-bytes rejection.
    // -------------------------------------------------------------------------
    #[kani::proof]
    #[kani::stub(mqttiumd_wire::codec::utf8, model_codec_utf8_connect)]
    #[kani::stub(core::str::from_utf8, model_from_utf8_unreachable)]
    #[kani::unwind(5)]
    fn connect_v5_will_credentials_and_flags_exact() {
        let flags: u8 = kani::any();
        let keep_alive: u16 = kani::any();
        let [ka0, ka1] = keep_alive.to_be_bytes();
        let cid_b: u8 = kani::any();
        let wt0: u8 = kani::any();
        let wt1: u8 = kani::any();
        let wp0: u8 = kani::any();
        let wp1: u8 = kani::any();
        let u_b: u8 = kani::any();
        let p_b: u8 = kani::any();
        let creds_offered: bool = kani::any();
        let v5_served: bool = kani::any();

        // 29-byte V5.0 packet with empty CONNECT properties (offset 10) and
        // empty Will properties (offset 14). Note: when will=0 and user=1 and
        // pass=1, user reads (0, 0) at 14..16, pass reads (2, wt0) at 16..18 ->
        // length >= 512 > 29 -> Truncated! When will=0 and user=0/1, pass=0 ->
        // trailing bytes! So ONLY will=1 & user=1 & pass=1 can consume all 29
        // bytes cleanly!
        let pkt = [
            0, 4, b'M', b'Q', b'T', b'T', 5, flags, ka0, ka1, 0, 0, 1, cid_b, 0, 0, 2, wt0, wt1, 0,
            2, wp0, wp1, 0, 1, u_b, 0, 1, p_b,
        ];

        let will_flag = (flags & 0x04) != 0;
        let will_qos_bits = (flags >> 3) & 0x03;
        let will_retain = (flags & 0x20) != 0;
        let password_flag = (flags & 0x40) != 0;
        let username_flag = (flags & 0x80) != 0;

        let flags_ok = (flags & 0x01) == 0
            && will_flag
            && will_qos_bits != 3
            && username_flag
            && password_flag;
        let cid = [cid_b];
        let wt = [wt0, wt1];
        let wp = [wp0, wp1];
        let user = [u_b];
        let pass = [p_b];
        let should_accept = v5_served
            && creds_offered
            && flags_ok
            && valid_mqtt_utf8_2(&cid)
            && spec_valid_topic_name_2(&wt)
            && valid_mqtt_utf8_2(&user);

        offer_credentials(creds_offered);
        serve_versions(Versions {
            v311: false,
            v5: v5_served,
        });
        let res = valid_connect(&pkt, test_bounds());

        assert!(
            res.is_ok() == should_accept,
            "C3a: V5.0 CONNECT acceptance matches §3.1"
        );
        if let Ok(c) = res {
            assert!(c.version == Version::V5, "C3b: version is V5");
            assert!(
                c.clean_start == ((flags & 0x02) != 0),
                "C3b: clean_start preserved"
            );
            assert!(
                c.expiry == SessionExpiry::OnDisconnect,
                "C3b: V5 default expiry is OnDisconnect"
            );
            assert!(c.keep_alive == keep_alive, "C3b: keep_alive preserved");
            assert!(slices_eq_2(c.client_id, &cid), "C3b: client_id preserved");
            let w = c.will.expect("C3b: will present");
            let exp_qos = match will_qos_bits {
                0 => Qos::AtMostOnce,
                1 => Qos::AtLeastOnce,
                _ => Qos::ExactlyOnce,
            };
            assert!(w.qos == exp_qos, "C3b: will qos preserved");
            assert!(w.retain == will_retain, "C3b: will retain preserved");
            assert!(slices_eq_2(w.topic, &wt), "C3b: will topic preserved");
            assert!(slices_eq_2(w.payload, &wp), "C3b: will payload preserved");
            assert!(
                c.user_name.is_some_and(|u| slices_eq_2(u, &user)),
                "C3b: user_name preserved"
            );
            assert!(
                c.password.is_some_and(|p| slices_eq_2(p, &pass)),
                "C3b: password preserved"
            );
        }

        kani::cover!(
            should_accept && will_retain && will_qos_bits == 1,
            "C3-v5-full-qos1-retain"
        );
        kani::cover!(
            !should_accept && will_qos_bits == 3,
            "C3-v5-will-qos3-rejected"
        );
        kani::cover!(
            !should_accept && !creds_offered && flags_ok,
            "C3-v5-creds-outside-profile-rejected"
        );
    }

    // -------------------------------------------------------------------------
    // Harness 4: Password without User Name by version (MQTT-3.1.2-22 forbids
    // it in MQTT 3.1.1; MQTT 5.0 §3.1.2.9 allows it), plus User-only CONNECT.
    // -------------------------------------------------------------------------
    #[kani::proof]
    #[kani::stub(mqttiumd_wire::codec::utf8, model_codec_utf8_connect)]
    #[kani::stub(core::str::from_utf8, model_from_utf8_unreachable)]
    #[kani::unwind(5)]
    fn connect_credentials_by_version_exact() {
        let is_v5: bool = kani::any();
        let flags: u8 = kani::any();
        let keep_alive: u16 = kani::any();
        let [ka0, ka1] = keep_alive.to_be_bytes();
        let cid_b: u8 = kani::any();
        let cred_b: u8 = kani::any();
        let creds_offered: bool = kani::any();

        let cid = [cid_b];
        let cred = [cred_b];
        let will_flag = (flags & 0x04) != 0;
        let will_qos_bits = (flags >> 3) & 0x03;
        let will_retain = (flags & 0x20) != 0;
        let password_flag = (flags & 0x40) != 0;
        let username_flag = (flags & 0x80) != 0;

        // Exactly one credential field follows ClientID:
        // - If user=1, pass=0: valid in BOTH V3.1.1 and V5.0 (iff cred is valid UTF-8).
        // - If user=0, pass=1: FORBIDDEN in V3.1.1 (MQTT-3.1.2-22), ALLOWED in V5.0
        //   for ANY binary byte `cred_b` (including NUL and 0xFF)!
        // - Any other flag combo has reserved/will errors, misses the second
        //   credential (Truncated), or leaves trailing bytes.
        let one_cred_ok = (flags & 0x01) == 0
            && !will_flag
            && will_qos_bits == 0
            && !will_retain
            && ((username_flag && !password_flag && valid_mqtt_utf8_2(&cred))
                || (!username_flag && password_flag && is_v5));
        let should_accept = creds_offered && one_cred_ok && valid_mqtt_utf8_2(&cid);

        offer_credentials(creds_offered);
        serve_versions(Versions::BOTH);

        let pkt311 = [
            0, 4, b'M', b'Q', b'T', b'T', 4, flags, ka0, ka1, 0, 1, cid_b, 0, 1, cred_b,
        ];
        let pkt5 = [
            0, 4, b'M', b'Q', b'T', b'T', 5, flags, ka0, ka1, 0, 0, 1, cid_b, 0, 1, cred_b,
        ];
        let res = if !is_v5 {
            valid_connect(&pkt311, test_bounds())
        } else {
            valid_connect(&pkt5, test_bounds())
        };

        assert!(
            res.is_ok() == should_accept,
            "C4a: credential-flag acceptance by version matches §3.1"
        );
        if let Ok(c) = res {
            if username_flag {
                assert!(
                    c.user_name.is_some_and(|u| slices_eq_2(u, &cred)) && c.password.is_none(),
                    "C4b: user-only credentials preserved"
                );
            } else {
                assert!(
                    c.user_name.is_none() && c.password.is_some_and(|p| slices_eq_2(p, &cred)),
                    "C4b: V5 password-only binary preserved"
                );
            }
        }

        kani::cover!(
            should_accept && is_v5 && !username_flag && password_flag && cred_b == 0xff,
            "C4-v5-password-only-binary-accepted"
        );
        kani::cover!(
            !should_accept && !is_v5 && !username_flag && password_flag && creds_offered,
            "C4-v311-password-only-rejected"
        );
        kani::cover!(
            should_accept && !is_v5 && username_flag && !password_flag,
            "C4-v311-user-only-accepted"
        );
    }

    // -------------------------------------------------------------------------
    // Harness 5: End-to-end `client_connect` packaging (`SharedBytes`,
    // `WillSpec`, `Credentials`) and `check_client_id` (MQTT-3.1.3-7 / -8).
    // -------------------------------------------------------------------------
    #[kani::proof]
    #[kani::stub(mqttiumd_wire::codec::utf8, model_codec_utf8_connect)]
    #[kani::stub(core::str::from_utf8, model_from_utf8_1)]
    #[kani::stub(zeroize::optimization_barrier, noop_barrier)]
    #[kani::unwind(5)]
    fn client_connect_packages_owned_fields_exact() {
        let keep_alive: u16 = kani::any();
        let [ka0, ka1] = keep_alive.to_be_bytes();
        let wp_b: u8 = kani::any();
        let p_b: u8 = kani::any();

        // Complete 25-byte V3.1.1 CONNECT with flags 0xf6 (user|pass|
        // will_retain|will_qos=2|will|clean) exercising every owned-field copy
        // (`SharedBytes`, `WillSpec`, `Credentials`). Concrete ASCII strings
        // avoid re-checking UTF-8 inside `client_connect` (already proved over
        // arbitrary bytes in `valid_connect` harnesses 1–4) while keeping
        // `keep_alive`, Will payload, and binary Password fully symbolic.
        let pkt = [
            0, 4, b'M', b'Q', b'T', b'T', 4, 0xf6, ka0, ka1, 0, 1, b'c', 0, 1, b'w', 0, 1, wp_b, 0,
            1, b'u', 0, 1, p_b,
        ];

        offer_credentials(true);
        serve_versions(Versions {
            v311: true,
            v5: false,
        });
        let c = client_connect(&pkt, test_bounds())
            .expect("C5a: valid CONNECT must be accepted by client_connect");

        assert!(c.version == Version::V311, "C5b: packaged version");
        assert!(c.clean_start, "C5b: packaged clean_start");
        assert!(c.keep_alive == keep_alive, "C5b: packaged keep_alive");
        assert!(
            c.client_id.len() == 1 && c.client_id.as_slice()[0] == b'c',
            "C5b: packaged client_id"
        );
        let w = c.will.as_ref().expect("C5b: packaged will present");
        assert!(
            w.qos == Qos::ExactlyOnce && w.retain,
            "C5b: packaged will qos and retain"
        );
        assert!(
            w.topic.len() == 1 && w.topic.as_slice()[0] == b'w',
            "C5b: packaged will topic"
        );
        assert!(
            w.payload.len() == 1 && w.payload.as_slice()[0] == wp_b,
            "C5b: packaged will payload"
        );
        assert!(c.credentials.flagged, "C5b: credentials.flagged");
        let u = c.credentials.user_name.as_deref().expect("C5b: user_name");
        assert!(
            u.len() == 1 && u.as_bytes()[0] == b'u',
            "C5b: user_name byte"
        );
        let p = c.credentials.password.as_deref().expect("C5b: password");
        assert!(p.len() == 1 && p.as_slice()[0] == p_b, "C5b: password byte");
        // Skip Arc/Zeroizing drop glue after every field has been verified
        // (documented in README; drop safety is standard library Arc/Vec).
        core::mem::forget(c);

        // MQTT-3.1.3-7 / MQTT-3.1.3-8: empty ClientID check for both versions.
        let check_v5: bool = kani::any();
        let check_clean: bool = kani::any();
        let assign_id: bool = kani::any();
        let peer_max: u32 = kani::any();
        let ver = if check_v5 { Version::V5 } else { Version::V311 };
        let cid_res = check_client_id(ver, check_clean, assign_id, peer_max);
        let should_allow = assign_id && (check_v5 || check_clean);
        assert!(
            cid_res.is_ok() == should_allow,
            "C5c: check_client_id enforces MQTT-3.1.3-7 and MQTT-3.1.3-8"
        );
        if let Err(err) = cid_res {
            assert!(err.reason == 0x85, "C5c: rejected empty ClientID uses 0x85");
        }

        kani::cover!(p_b == 0x00 && wp_b == 0xff, "C5-full-binary-pass");
        kani::cover!(
            !check_v5 && !check_clean && assign_id,
            "C5-v311-empty-cid-persistent-rejected"
        );
        kani::cover!(
            check_v5 && !check_clean && assign_id,
            "C5-v5-empty-cid-persistent-allowed"
        );
    }
}
