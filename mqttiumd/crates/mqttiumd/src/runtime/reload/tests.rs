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

/// Every change of the rules of two listeners, for a user and for nobody: whoever
/// loses the right to enter has no connection left, whoever keeps a connection is
/// admitted by the same line as before, a name that nobody verified gives nothing
/// to the user who proves it is theirs, and the same rules change nothing.
#[test]
fn a_reload_leaves_no_connection_that_it_does_not_admit() {
    use crate::auth::gate::claimed_name_is_principal;
    let files = [
        None,
        file(&[BOB]),
        file(&[ALICE, BOB]),
        file(&[ALICE_RESALTED, BOB]),
    ];
    let scopes: Vec<ListenerAuth> = (0..16)
        .map(|drawn| ListenerAuth {
            offered: drawn & 1 != 0,
            allow_anonymous: drawn & 2 != 0,
            passwords: files[drawn >> 2].clone(),
        })
        .collect();
    let pair = |drawn: usize| [scopes[drawn % 16].clone(), scopes[drawn / 16].clone()];
    // A line is known by its file: the first two have none for the user.
    let line = |scope: &ListenerAuth| {
        let held = |file: &Option<Arc<PasswordFile>>| match (file, &scope.passwords) {
            (Some(one), Some(other)) => Arc::ptr_eq(one, other),
            _ => false,
        };
        files.iter().skip(2).position(held)
    };
    for before in 0..256 {
        let old = pair(before);
        let was_claimed = claimed_name_is_principal(&old);
        // The connections that these rules admitted.
        let live: Vec<(u32, usize, Option<&'static [u8]>)> = [(0, None), (1, None), (0, A), (1, A)]
            .into_iter()
            .zip(0..)
            .filter(|&((listener, who), _)| old[listener].admits(who, was_claimed))
            .map(|((listener, who), key)| (key, listener, who))
            .collect();
        for after in 0..256 {
            let new = pair(after);
            let claimed = claimed_name_is_principal(&new);
            let out = run(&old, &new, &live, &[]);
            for &(connection, listener, who) in &live {
                let says = || format!("{old:?} -> {new:?}, {listener} {who:?}");
                let closed = out.closed.contains(&connection);
                if out.removed.contains(&key(who)) {
                    assert!(closed, "erased, and still connected: {}", says());
                }
                if !closed {
                    let (was, is) = (&old[listener], &new[listener]);
                    assert!(is.admits(who, claimed), "not admitted: {}", says());
                    if who.is_some() && is.verifies_names() {
                        assert_eq!(line(was), line(is), "by another line: {}", says());
                    }
                }
            }
            for who in [None, A] {
                let nowhere = !new.iter().any(|scope| scope.admits(who, claimed));
                let known = live.iter().any(|&(_, _, one)| one == who);
                // Once names are verified, the one that was only claimed is nobody's.
                let was_only_claimed = who.is_some() && was_claimed && !claimed;
                if known && (nowhere || was_only_claimed) {
                    assert!(out.removed.contains(&key(who)), "{old:?} -> {new:?}");
                }
            }
            if before == after {
                assert!(out.is_empty(), "{old:?}: {out:?}");
            }
        }
    }
}

fn parsed(dir: &std::path::Path, text: &str) -> ParsedConfig {
    let conf = dir.join("mosquitto.conf");
    std::fs::write(&conf, text).unwrap();
    let (report, parsed) = crate::config::check_file(&conf).unwrap();
    assert!(report.ok, "{:?}", report.errors);
    parsed.unwrap()
}

/// The rules of a running listener are those of the block with its own port
/// and address, wherever that block stands in the file read again and
/// however it is written; a file that has none, or two, is refused and
/// names the listener.
#[test]
fn a_running_listener_takes_the_rules_of_its_own_block() {
    let dir = std::env::temp_dir().join(format!("mqttiumd-reload-block-{}", std::process::id()));
    std::fs::create_dir_all(dir.join("more")).unwrap();
    for (name, line) in [("alice", ALICE), ("bob", BOB)] {
        std::fs::write(dir.join(name), format!("{line}\n")).unwrap();
    }
    let block = |address: &str, rules: &str| format!("listener {address}\n{rules}\n");
    let alice = "password_file alice";
    let bob = "password_file bob";
    let own = "per_listener_settings true\n";
    let first = block("1884 127.0.0.1", alice);
    let second = block("1885 ::1", "allow_anonymous true");
    let start = parsed(&dir, &format!("{own}{first}{second}"));
    // What each listener that runs lets in: anonymous clients, `alice`, `bob`.
    let lets_in = |parsed: &ParsedConfig| -> Vec<[bool; 3]> {
        (0..2)
            .map(|listener| {
                let scope = scope_of(&parsed.auth, listener);
                [None, A, B].map(|principal| scope.admits(principal, false))
            })
            .collect()
    };
    let as_started = vec![[false, true, false], [true, false, false]];
    assert_eq!(lets_in(&start), as_started);

    std::fs::write(dir.join("more").join("a.conf"), &second).unwrap();
    for (body, expected, named) in [
        (format!("{own}{first}{second}"), &as_started, false),
        (format!("{own}{second}{first}"), &as_started, false),
        (
            format!(
                "{own}{}{first}{second}",
                block("1886", "allow_anonymous true")
            ),
            &as_started,
            true,
        ),
        (
            format!(
                "{own}{first}{second}{}",
                block("1886", "allow_anonymous true")
            ),
            &as_started,
            true,
        ),
        // The password files change places with the blocks, or without them.
        (
            format!(
                "{own}{}{}",
                block("1885 ::1", alice),
                block("1884 127.0.0.1", bob)
            ),
            &vec![[false, false, true], [false, true, false]],
            false,
        ),
        // The same address and port written otherwise.
        (
            format!("{own}{}{first}", block("1885 0:0:0:0:0:0:0:1", bob)),
            &vec![[false, true, false], [false, false, true]],
            false,
        ),
        (
            format!("{own}include_dir more\n{first}"),
            &as_started,
            false,
        ),
        (
            format!("{own}port 1884\nbind_address 127.0.0.1\n{alice}\n{second}"),
            &as_started,
            false,
        ),
    ] {
        let read = for_running(&start, &start.auth, parsed(&dir, &body)).expect(&body);
        assert_eq!(&lets_in(&read), expected, "{body}");
        let restart = restart_required(&start, &read);
        assert_eq!(restart.contains(&"listener"), named, "{body}: {restart:?}");
    }

    let gone = "listener port 1884 (address 127.0.0.1)";
    for (body, listener) in [
        (format!("{own}{second}"), gone),
        (format!("{own}{first}"), "listener port 1885 (address ::1)"),
        (
            format!("{own}{}{second}", block("1887 127.0.0.1", alice)),
            gone,
        ),
        (format!("{own}{}{second}", block("1884", alice)), gone),
        (format!("{own}{}{second}", block("1884 ::1", alice)), gone),
        (format!("{own}{first}{second}{first}"), gone),
        (String::new(), gone),
    ] {
        let error = for_running(&start, &start.auth, parsed(&dir, &body))
            .map(drop)
            .unwrap_err();
        assert!(error.contains(listener), "{body}: {error}");
    }

    // One rule for every listener: the order of the blocks changes nothing.
    let shared = format!("allow_anonymous false\n{alice}\n");
    let (one, two) = (block("1884 127.0.0.1", ""), block("1885 ::1", ""));
    let start = parsed(&dir, &format!("{shared}{one}{two}"));
    for body in [format!("{shared}{two}{one}"), format!("{two}{one}{shared}")] {
        let read = for_running(&start, &start.auth, parsed(&dir, &body)).expect(&body);
        assert_eq!(lets_in(&read), vec![[false, true, false]; 2], "{body}");
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The settings that who may enter relies on and that only a start applies:
/// a file that changes one of them for a running listener is refused,
/// whichever way, and names the listener and the setting. The others are
/// named, and the rest of the file is taken.
#[test]
fn a_file_written_for_another_kind_of_listener_is_refused() {
    let dir = std::env::temp_dir().join(format!("mqttiumd-reload-kind-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    for name in ["s.crt", "s.key", "ca.crt", "ids.json", "other"] {
        std::fs::write(dir.join(name), b"").unwrap();
    }
    std::fs::write(dir.join("alice"), format!("{ALICE}\n")).unwrap();
    let plain = "listener 1884 127.0.0.1\n".to_owned();
    let tls = format!("{plain}certfile s.crt\nkeyfile s.key\n");
    let certificates =
        format!("{tls}cafile ca.crt\nrequire_certificate true\nmqttiumd_identities ids.json\n");
    let taken = |from: &str, to: &str| {
        let start = parsed(&dir, from);
        for_running(&start, &start.auth, parsed(&dir, to))
            .map(|read| restart_required(&start, &read))
    };
    for (one, other, settings) in [
        (&plain, tls.clone(), &["certfile"][..]),
        (
            &plain,
            certificates.clone(),
            &[
                "certfile",
                "require_certificate",
                "cafile",
                "mqttiumd_identities",
            ][..],
        ),
        (
            &tls,
            certificates.clone(),
            &["require_certificate", "cafile", "mqttiumd_identities"][..],
        ),
        (
            &certificates,
            certificates.replace("ca.crt", "other"),
            &["cafile"][..],
        ),
        (
            &certificates,
            certificates.replace("ids.json", "other"),
            &["mqttiumd_identities"][..],
        ),
    ] {
        for (from, to) in [(one, &other), (&other, one)] {
            assert_eq!(taken(from, from), Ok(vec![]), "{from}");
            let error = taken(from, to).expect_err(to);
            assert!(error.contains("listener port 1884"), "{error}");
            assert!(
                error.contains(&format!("`{}`", settings.join("`, `"))),
                "{from}{to}{error}"
            );
        }
    }
    for (from, to, named) in [
        // Another certificate or key is taken by the reload itself.
        (&tls, tls.replace("s.crt", "other"), &[][..]),
        (&tls, tls.replace("s.key", "other"), &[]),
        (&certificates, certificates.replace("s.crt", "other"), &[]),
        (
            &tls,
            format!("{tls}tls_version tlsv1.3\n"),
            &["tls_version"],
        ),
        (
            &plain,
            format!("{plain}max_connections 5\n"),
            &["max_connections"],
        ),
        (
            &plain,
            format!("{plain}allow_zero_length_clientid false\n"),
            &["allow_zero_length_clientid"],
        ),
        (
            &plain,
            format!("{plain}auto_id_prefix p-\n"),
            &["auto_id_prefix"],
        ),
    ] {
        for (from, to) in [(from, &to), (&to, from)] {
            assert_eq!(taken(from, to), Ok(named.to_vec()), "{from}{to}");
        }
    }

    // Certificates asked for by the command line: the file says nothing of
    // them, and gives the listener no other way in, as at the start.
    let start = parsed(&dir, &plain);
    let runs = [ListenerAuth {
        offered: false,
        ..start.auth[0].clone()
    }];
    let read = for_running(&start, &runs, parsed(&dir, &plain)).unwrap();
    assert!(!read.auth[0].offered && read.auth[0].admits(None, false));
    for line in [
        "allow_anonymous true",
        "password_file alice",
        "acl_file other",
    ] {
        let body = format!("{plain}{line}\n");
        let error = for_running(&start, &runs, parsed(&dir, &body))
            .map(drop)
            .expect_err(line);
        assert!(error.contains("by their certificate alone"), "{error}");
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A listener without rules of its own among others that have some lets
/// nobody in; without any, it is the one of a broker started from its
/// command line.
#[test]
fn a_listener_without_rules_is_closed() {
    let open = [scope(true, None)];
    let none = scope_of(&open, 1);
    for principal in [None, A] {
        assert!(!none.admits(principal, true));
        assert!(scope_of(&open, 0).admits(principal, true));
    }
    assert!(scope_of(&[], 1).admits(None, true));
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
    let aliases = parsed(&dir, &format!("user broker\n{two}max_topic_alias 4\n"));
    assert_eq!(restart_required(&old, &aliases), vec!["max_topic_alias"]);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// What a WebSocket listener asks is not applied by a reload either. On one of
/// MQTT alone nothing asks it, and nothing changes.
#[test]
fn a_changed_websocket_listener_is_named() {
    let dir = std::env::temp_dir().join(format!("mqttiumd-reload-ws-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mqtt = "listener 1884 127.0.0.1\nallow_anonymous true\n";
    let websocket = format!("{mqtt}protocol websockets\n");
    let changes = |old: &str, new: &str| restart_required(&parsed(&dir, old), &parsed(&dir, new));
    let origin = "websockets_origin http://a\n";
    let size = "packet_buffer_size 512\n";
    assert_eq!(changes(mqtt, &websocket), ["protocol"]);
    assert_eq!(
        changes(&websocket, &format!("{websocket}{origin}")),
        ["websockets_origin"]
    );
    assert_eq!(
        changes(&websocket, &format!("{websocket}{size}")),
        ["packet_buffer_size"]
    );
    let asked = format!("{mqtt}{origin}{size}");
    assert_eq!(changes(mqtt, &asked), [""; 0]);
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
/// `auto_id_prefix` alone is not `allow_zero_length_clientid`.
#[test]
fn a_change_is_named_by_its_own_directive() {
    let dir = std::env::temp_dir().join(format!("mqttiumd-reload-names-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let base = "listener 1884 127.0.0.1\nallow_anonymous true\n";
    let old = parsed(&dir, base);
    let prefixed = parsed(&dir, &format!("{base}auto_id_prefix pre-\n"));
    assert_eq!(restart_required(&old, &prefixed), vec!["auto_id_prefix"]);
    let versions = parsed(&dir, &format!("{base}accept_protocol_versions 5\n"));
    assert_eq!(
        restart_required(&old, &versions),
        vec!["accept_protocol_versions"]
    );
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
