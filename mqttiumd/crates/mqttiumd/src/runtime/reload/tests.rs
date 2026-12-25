//! Who a reload affects, and what it cannot apply.

use super::*;
use crate::auth::passwd::{MAX_ITERATIONS, PasswordFile};

/// Two lines of the same user with different hashes (as a new password, or
/// the same one written again with a new salt, leaves them).
const ALICE: &str = "alice:$6$AAECAwQFBgcICQoL$GJ1NH7k1iFBdwzWMfPygAk1CxY0FzbH/9QT06JWyr0SaR1oWG+TzP24aa3tZTHuYs3NGAqtD9UtVqgoQjQEcUw==";
const ALICE_RESALTED: &str = "alice:$6$9Cv3/QxaglXpdP6Wnp3QUU+beQwpv3tGaAWq/2ilpiWi3YloJsSeBxcjngx/mRgmWlx+IKWFgB3+Cnlza3kZKA==$j08QT5LvzvM9faooUvuJfY57fRo+ylQrIJ11VSl9C8jcTsTWuXAbKZc/tVrrFKf17Nw4aBbjnmpCpBfTxGCjTw==";
const BOB: &str = "bob:$6$AAECAwQFBgcICQoL$GJ1NH7k1iFBdwzWMfPygAk1CxY0FzbH/9QT06JWyr0SaR1oWG+TzP24aa3tZTHuYs3NGAqtD9UtVqgoQjQEcUw==";

fn file(lines: &[&str]) -> Option<Arc<PasswordFile>> {
    Some(Arc::new(
        PasswordFile::parse(lines.join("\n").as_bytes(), MAX_ITERATIONS).unwrap(),
    ))
}

fn scope(allow_anonymous: bool, passwords: Option<Arc<PasswordFile>>) -> ListenerAuth {
    ListenerAuth {
        offered: true,
        allow_anonymous,
        passwords,
    }
}

const A: Option<&[u8]> = Some(b"alice");
const B: Option<&[u8]> = Some(b"bob");

fn key(p: Option<&[u8]>) -> Principal {
    p.map(Box::from)
}

fn run(
    old: &[ListenerAuth],
    new: &[ListenerAuth],
    live: &[(u32, usize, Option<&'static [u8]>)],
    owners: &[Option<&'static [u8]>],
) -> Affected<u32> {
    affected(
        (old, None),
        (new, None),
        live.iter().copied(),
        owners.iter().copied(),
    )
}

/// A user with no line in the new password file is removed: its
/// connection closes and its sessions are erased; another stays.
#[test]
fn reload_diff_removed_user() {
    let old = [scope(false, file(&[ALICE, BOB]))];
    let new = [scope(false, file(&[BOB]))];
    let out = run(&old, &new, &[(1, 0, A), (2, 0, B)], &[A, B]);
    assert_eq!(out.removed, BTreeSet::from([key(A)]));
    assert_eq!(out.closed, vec![1]);
    // A stored session of a removed user with no connection is removed too.
    let out = run(&old, &new, &[], &[A]);
    assert_eq!(out.removed, BTreeSet::from([key(A)]));
    assert!(out.closed.is_empty());
}

/// A user whose line changed (a new password, or the same written again
/// with a new salt) is closed, not removed: its session is kept. The same
/// line leaves the connection alone.
#[test]
fn reload_diff_changed_line_closes_and_keeps() {
    let old = [scope(false, file(&[ALICE, BOB]))];
    let new = [scope(false, file(&[ALICE_RESALTED, BOB]))];
    let out = run(&old, &new, &[(1, 0, A), (2, 0, B)], &[A, B]);
    assert!(out.removed.is_empty());
    assert_eq!(out.closed, vec![1]);
    let out = run(&old, &old, &[(1, 0, A), (2, 0, B)], &[A, B]);
    assert!(out.is_empty(), "{out:?}");
}

/// Anonymous access turned off on one listener closes that listener's
/// anonymous connections and keeps their sessions; turned off on every
/// listener, the anonymous principal is removed.
#[test]
fn reload_diff_anonymous_off_per_listener_and_global() {
    let old = [scope(true, None), scope(true, None)];
    let one = [scope(false, None), scope(true, None)];
    let out = run(&old, &one, &[(1, 0, None), (2, 1, None)], &[None]);
    assert!(out.removed.is_empty());
    assert_eq!(out.closed, vec![1]);
    let all = [scope(false, None), scope(false, None)];
    let out = run(&old, &all, &[(1, 0, None), (2, 1, None)], &[None]);
    assert_eq!(out.removed, BTreeSet::from([None]));
    assert_eq!(out.closed, vec![1, 2]);
}

/// Without a password file a user name is claimed under anonymous access:
/// turning anonymous access off removes every claimed user; adding the
/// first file closes every claimed connection and removes every claimed
/// name, the ones it lists included (none was verified), and keeps the
/// anonymous principal.
#[test]
fn reload_diff_claimed_names() {
    let old = [scope(true, None)];
    let off = [scope(false, None)];
    let out = run(&old, &off, &[(1, 0, A)], &[A]);
    assert_eq!(out.removed, BTreeSet::from([key(A)]));
    let with_file = [scope(true, file(&[ALICE]))];
    let out = run(&old, &with_file, &[(1, 0, A), (2, 0, B)], &[A, B, None]);
    assert_eq!(out.removed, BTreeSet::from([key(A), key(B)]));
    assert_eq!(out.closed, vec![1, 2]);
    // Dropping the file under anonymous access keeps a verified user: the
    // claim it now makes is admitted.
    let out = run(&with_file, &old, &[(1, 0, A)], &[A]);
    assert!(out.is_empty(), "{out:?}");
}

/// A listener that does not offer credentials admits the anonymous
/// principal only.
#[test]
fn reload_diff_native_listener() {
    let native = [ListenerAuth::native()];
    assert!(native[0].admits(None, true));
    assert!(!native[0].admits(A, true));
    // Its clients enter by their certificate, whatever `allow_anonymous`
    // says: a reload that changes nothing keeps them and their sessions.
    let certificates = [ListenerAuth {
        allow_anonymous: false,
        ..ListenerAuth::native()
    }];
    for scopes in [&native, &certificates] {
        let out = run(scopes, scopes, &[(1, 0, None)], &[None]);
        assert!(out.is_empty(), "{out:?}");
    }
}

/// Narrowed access rules leave the principal connected and name it for
/// the purge; a removed principal is not also narrowed.
#[test]
fn reload_diff_narrowed() {
    let old_rules =
        AclRules::parse(b"user alice\ntopic readwrite a/#\nuser bob\ntopic readwrite a/#\n")
            .unwrap();
    let new_rules =
        AclRules::parse(b"user alice\ntopic readwrite a/x\nuser bob\ntopic readwrite a/x\n")
            .unwrap();
    let old = [scope(false, file(&[ALICE, BOB]))];
    let new = [scope(false, file(&[ALICE]))];
    let out = affected(
        (&old[..], Some(&old_rules)),
        (&new[..], Some(&new_rules)),
        [(1_u32, 0, A), (2, 0, B)],
        [A, B],
    );
    assert_eq!(out.narrowed, BTreeSet::from([key(A)]));
    assert_eq!(out.removed, BTreeSet::from([key(B)]));
    assert_eq!(out.closed, vec![2]);
}

fn parsed(dir: &std::path::Path, text: &str) -> ParsedConfig {
    let conf = dir.join("mosquitto.conf");
    std::fs::write(&conf, text).unwrap();
    let (report, parsed) = crate::config::check_file(&conf).unwrap();
    assert!(report.ok, "{:?}", report.errors);
    parsed.unwrap()
}

/// `user` and a listener's own `max_connections` are not applied by a
/// reload: a change of either is named, never left silently.
#[test]
fn a_changed_user_or_listener_bound_is_named() {
    let dir = std::env::temp_dir().join(format!("mqttiumd-reload-silent-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let two = "listener 1884 127.0.0.1\nallow_anonymous true\nlistener 1885 127.0.0.1\n";
    let old = parsed(&dir, &format!("user broker\n{two}"));
    let user = parsed(&dir, &format!("user other\n{two}"));
    assert_eq!(restart_required(&old, &user), vec!["user"]);
    // One listener gains a bound, the other has none: the broker's bound
    // is unchanged, the listener's is not.
    let bounded = parsed(
        &dir,
        "user broker\nlistener 1884 127.0.0.1\nallow_anonymous true\nmax_connections 10\nlistener 1885 127.0.0.1\n",
    );
    assert_eq!(restart_required(&old, &bounded), vec!["max_connections"]);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A changed directive that a reload cannot apply is named; the access
/// directives are not.
#[test]
fn non_reloadable_change_is_named() {
    let dir = std::env::temp_dir().join(format!("mqttiumd-reload-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("passwd"), format!("{ALICE}\n")).unwrap();
    let base = "listener 1884 127.0.0.1\nallow_anonymous true\n";
    let old = parsed(&dir, base);
    let access = parsed(
        &dir,
        &format!(
            "listener 1884 127.0.0.1\nallow_anonymous false\npassword_file {}\n",
            dir.join("passwd").display()
        ),
    );
    assert!(restart_required(&old, &access).is_empty());
    let moved = parsed(&dir, "listener 1885 127.0.0.1\nallow_anonymous true\n");
    assert_eq!(restart_required(&old, &moved), vec!["listener"]);
    let queued = parsed(&dir, &format!("{base}max_queued_messages 10\n"));
    assert_eq!(restart_required(&old, &queued), vec!["max_queued_messages"]);
    let bounded = parsed(
        &dir,
        &format!("{base}persistent_client_expiration 1d\nmax_keepalive 60\n"),
    );
    assert_eq!(
        restart_required(&old, &bounded),
        vec!["persistent_client_expiration", "max_keepalive"]
    );
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A change of `log_timestamp` is named, in both directions, alone and
/// together with another setting a reload does not apply.
#[test]
fn a_changed_log_timestamp_is_named() {
    let dir = std::env::temp_dir().join(format!("mqttiumd-reload-stamp-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let base = "listener 1884 127.0.0.1\nallow_anonymous true\n";
    let on = parsed(&dir, base);
    let off = parsed(&dir, &format!("{base}log_timestamp false\n"));
    let off_bounded = parsed(
        &dir,
        &format!("{base}log_timestamp false\nmax_keepalive 60\n"),
    );
    let on_bounded = parsed(&dir, &format!("{base}max_keepalive 60\n"));
    assert_eq!(restart_required(&on, &off), vec!["log_timestamp"]);
    assert_eq!(restart_required(&off, &on), vec!["log_timestamp"]);
    assert_eq!(
        restart_required(&on, &off_bounded),
        vec!["max_keepalive", "log_timestamp"]
    );
    assert_eq!(
        restart_required(&off_bounded, &on),
        vec!["max_keepalive", "log_timestamp"]
    );
    assert_eq!(restart_required(&on, &on_bounded), vec!["max_keepalive"]);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Each directive a reload cannot apply is named for itself: a change of
/// `auto_id_prefix` alone is not `allow_zero_length_clientid`, and a
/// change of `tls_version` alone is not `certfile`.
#[test]
fn a_change_is_named_by_its_own_directive() {
    let dir = std::env::temp_dir().join(format!("mqttiumd-reload-names-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let base = "listener 1884 127.0.0.1\nallow_anonymous true\n";
    let old = parsed(&dir, base);
    let prefixed = parsed(&dir, &format!("{base}auto_id_prefix pre-\n"));
    assert_eq!(restart_required(&old, &prefixed), vec!["auto_id_prefix"]);
    let zero = parsed(&dir, &format!("{base}allow_zero_length_clientid false\n"));
    assert_eq!(
        restart_required(&old, &zero),
        vec!["allow_zero_length_clientid"]
    );
    std::fs::write(dir.join("cert.pem"), b"").unwrap();
    std::fs::write(dir.join("key.pem"), b"").unwrap();
    let tls = |floor: &str| {
        format!(
            "{base}certfile {}\nkeyfile {}\ntls_version {floor}\n",
            dir.join("cert.pem").display(),
            dir.join("key.pem").display()
        )
    };
    let tls12 = parsed(&dir, &tls("tlsv1.2"));
    let tls13 = parsed(&dir, &tls("tlsv1.3"));
    assert_eq!(restart_required(&tls12, &tls13), vec!["tls_version"]);
    std::fs::remove_dir_all(&dir).unwrap();
}
