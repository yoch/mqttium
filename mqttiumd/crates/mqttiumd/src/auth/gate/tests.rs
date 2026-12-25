use super::*;
use crate::auth::passwd::{MAX_ITERATIONS, PasswordFile};

/// `alice` / `alice-pw`, one PBKDF2 iteration (made up for the tests).
fn table() -> Arc<PasswordFile> {
    let digest = crate::auth::passwd::pbkdf2_sha512(b"alice-pw", &[1; 12], 1);
    let b64 = |bytes: &[u8]| {
        const A: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut out = String::new();
        for chunk in bytes.chunks(3) {
            let n =
                chunk.iter().fold(0u32, |n, b| (n << 8) | u32::from(*b)) << (8 * (3 - chunk.len()));
            for i in 0..4 {
                if i <= chunk.len() {
                    out.push(A[(n >> (18 - 6 * i)) as usize & 63] as char);
                } else {
                    out.push('=');
                }
            }
        }
        out
    };
    let line = format!("alice:$7$1${}${}", b64(&[1; 12]), b64(&digest[..]));
    Arc::new(PasswordFile::parse(line.as_bytes(), MAX_ITERATIONS).unwrap())
}

fn creds(user: Option<&str>, password: Option<&[u8]>) -> Credentials {
    Credentials {
        user_name: user.map(Arc::from),
        password: password.map(|p| zeroize::Zeroizing::new(p.to_vec()).into()),
        flagged: user.is_some() || password.is_some(),
    }
}

fn user(name: &str) -> Decision {
    Decision::Admit(PeerAuth::User(
        mqttiumd_contract::packet::SharedBytes::copy_from(name.as_bytes(), name.len()).unwrap(),
    ))
}

/// The matrix of the Mosquitto 2.1.4 runs: (user, password) by the
/// listener's password file and `allow_anonymous`. "Check" then decides by
/// the file. Pins who is anonymous and that every refusal is the same.
#[test]
fn credential_matrix_as_mosquitto() {
    let anonymous = Decision::Admit(PeerAuth::Anonymous);
    let cases: [(Option<&str>, Option<&[u8]>); 5] = [
        (None, None),
        (None, Some(b"x")),
        (Some("alice"), None),
        (Some("alice"), Some(b"alice-pw")),
        (Some("zed"), Some(b"x")),
    ];
    let with_file = |allow_anonymous| ListenerAuth {
        offered: true,
        allow_anonymous,
        passwords: Some(table()),
    };
    let without_file = |allow_anonymous| ListenerAuth {
        offered: true,
        allow_anonymous,
        passwords: None,
    };
    let expect = [
        // file, anonymous false
        [
            Decision::Refuse,
            Decision::Refuse,
            Decision::Refuse,
            Decision::Check,
            Decision::Check,
        ],
        // file, anonymous true: no fallback for a refused user
        [
            anonymous.clone(),
            anonymous.clone(),
            Decision::Refuse,
            Decision::Check,
            Decision::Check,
        ],
        // no file, anonymous false: everybody refused
        [
            Decision::Refuse,
            Decision::Refuse,
            Decision::Refuse,
            Decision::Refuse,
            Decision::Refuse,
        ],
        // no file, anonymous true, no listener verifies names:
        // credentials ignored, the claimed name is the principal
        // (`claimed_name_is_principal`)
        [
            anonymous.clone(),
            anonymous.clone(),
            user("alice"),
            user("alice"),
            user("zed"),
        ],
    ];
    let scopes = [
        with_file(false),
        with_file(true),
        without_file(false),
        without_file(true),
    ];
    for (scope, row) in scopes.iter().zip(expect) {
        for ((name, password), want) in cases.iter().zip(row) {
            assert_eq!(
                decide(scope, true, &creds(*name, *password)),
                want,
                "{scope:?} {name:?}"
            );
        }
    }
    // Another listener verifies names: a name sent where none is verified
    // is refused, with or without a password, as a credentials refusal;
    // no name is anonymous, as before.
    assert!(claimed_name_is_principal(&scopes[2..]));
    assert!(!claimed_name_is_principal(&scopes));
    for (name, password) in cases {
        let want = if name.is_some() {
            Decision::Refuse
        } else {
            anonymous.clone()
        };
        assert_eq!(
            decide(&without_file(true), false, &creds(name, password)),
            want,
            "{name:?}"
        );
        assert_eq!(
            decide(&without_file(false), false, &creds(name, password)),
            Decision::Refuse,
            "{name:?}"
        );
    }
    // A listener that does not offer credentials verifies nothing, even
    // with a file.
    let pinned = ListenerAuth {
        offered: false,
        ..with_file(false)
    };
    assert!(claimed_name_is_principal(&[pinned, without_file(true)]));
    let file = table();
    for ((name, password), want) in [
        ((Some("alice"), Some(&b"alice-pw"[..])), user("alice")),
        ((Some("alice"), Some(&b"wrong"[..])), Decision::Refuse),
        ((Some("zed"), Some(&b"alice-pw"[..])), Decision::Refuse),
    ] {
        let c = creds(name, password);
        let verified = file.check(
            c.user_name.as_deref().unwrap(),
            c.password.as_deref().unwrap(),
        );
        assert_eq!(after_check(&c, verified), want);
    }
    assert_eq!((REFUSAL, BUSY), (0x87, 0x89));
    // A listener that does not offer credentials refuses any that are
    // flagged, empty ones included, and admits the rest as anonymous.
    let native = ListenerAuth::native();
    let mut empty = creds(None, None);
    empty.flagged = true;
    assert_eq!(decide(&native, true, &empty), Decision::OutsideProfile);
    assert_eq!(
        decide(&native, true, &creds(Some("alice"), None)),
        Decision::OutsideProfile
    );
    assert_eq!(decide(&native, true, &creds(None, None)), anonymous);
}

/// A user name longer than a session owner may be cannot own its session:
/// refused (a difference from Mosquitto, which has no owner).
#[test]
fn a_name_longer_than_an_owner_is_refused() {
    let open = ListenerAuth {
        offered: true,
        allow_anonymous: true,
        passwords: None,
    };
    let limit = mqttiumd_contract::session::MAX_SESSION_OWNER_BYTES;
    let at = "u".repeat(limit);
    let over = "u".repeat(limit + 1);
    assert_eq!(decide(&open, true, &creds(Some(&at), None)), user(&at));
    assert_eq!(
        decide(&open, true, &creds(Some(&over), None)),
        Decision::Refuse
    );
}

/// The policy's `admits`: a user name is admitted where a password file
/// has its line, or where names are claimed under anonymous access and no
/// listener verifies names; the anonymous principal where anonymous access
/// is allowed. Admitted on one listener is admitted. The access rules are
/// not consulted.
#[test]
fn the_scoped_policy_admits_who_some_listener_admits() {
    let scoped = |scopes: Vec<ListenerAuth>| {
        ScopedPolicy::new(Arc::new(mqttiumd_contract::access::AllowAll), scopes)
    };
    let with_file = |anonymous| ListenerAuth {
        offered: true,
        allow_anonymous: anonymous,
        passwords: Some(table()),
    };
    let claimed = |anonymous| ListenerAuth {
        offered: true,
        allow_anonymous: anonymous,
        passwords: None,
    };
    let (alice, bob) = (Some(&b"alice"[..]), Some(&b"bob"[..]));
    let policy = scoped(vec![with_file(false)]);
    assert!(policy.admits(alice));
    assert!(!policy.admits(bob), "a user with no line");
    assert!(!policy.admits(None), "anonymous with anonymous access off");
    let policy = scoped(vec![with_file(false), claimed(true)]);
    assert!(
        !policy.admits(bob),
        "a name claimed beside a listener that verifies names"
    );
    assert!(policy.admits(alice));
    assert!(policy.admits(None));
    let policy = scoped(vec![claimed(true), claimed(false)]);
    assert!(policy.admits(bob), "a name claimed where none is verified");
    let policy = scoped(vec![claimed(false)]);
    assert!(
        !policy.admits(alice),
        "names unverified, anonymous access off"
    );
    // No scope: the command line's listener, anonymous only.
    let policy = scoped(Vec::new());
    assert!(policy.admits(None));
    assert!(!policy.admits(alice));
}

/// The check of a CONNECT has no copy of its password, and none is left in the
/// queue of the workers by a connection that goes.
#[test]
fn a_check_that_outlives_its_connection_holds_no_password() {
    let scope = ListenerAuth {
        offered: true,
        allow_anonymous: false,
        passwords: Some(table()),
    };
    let mut auth = AuthState::new(vec![scope], Duration::from_secs(3));
    auth.allow_checks(Some(0));
    let connect = Connect {
        version: crate::codec::Version::V5,
        will: None,
        client_id: mqttiumd_contract::packet::SharedBytes::copy_from(b"c", 1).unwrap(),
        clean_start: true,
        expiry: mqttiumd_contract::session::SessionExpiry::OnDisconnect,
        keep_alive: 10,
        max_packet_size: 65_536,
        receive_maximum: 8,
        topic_alias_maximum: 0,
        request_problem_information: true,
        credentials: creds(Some("alice"), Some(&[b'p'; 65_535])),
    };
    let password = Arc::downgrade(connect.credentials.password.as_ref().unwrap());
    let connection = ConnectionGeneration::new(1);
    let deadline = crate::mono::now() + Duration::from_secs(60);
    let wake = crate::wake::Wake::new();
    let queued = auth.submit(connection, 0, connect, None, deadline, &wake);
    assert!(queued.is_ok());
    assert_eq!((auth.queued_checks(), password.strong_count()), (1, 1));
    auth.forget(connection);
    assert_eq!((auth.queued_checks(), password.strong_count()), (1, 0));
}
