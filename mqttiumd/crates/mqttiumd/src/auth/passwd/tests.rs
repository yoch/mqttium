use super::*;

// Lines written by `mosquitto_passwd` 2.1.4 for made-up users (see
// `MOSQUITTO_*`), and lines computed independently (PBKDF2-HMAC-SHA512 and
// SHA-512 of a standard library) for the edge cases it cannot write.

/// `mosquitto_passwd -c -b <file> alice alice-pw` (the default: `$7$`, 20,000
/// iterations).
const MOSQUITTO_ALICE: &str = "alice:$7$20000$Oifmzs3wOfsje4ifDGqqMqvKt08nzIlJGNuhfrNdgMHMynERxI3VTW7iWQnQBDbuVdRAa+2iugKTZQAs/WXXSg==$tnf2AkZpiMRTtHxKEOgcC1Yh55bElsczUbivDMSCvER3GhBTgKGlQU4IPB7ckAgTwZuBXtAkPveBZdIfiLriqA==";
/// `mosquitto_passwd -b <file> bob 'b0b:pw$x'`: a password with `:` and `$`.
const MOSQUITTO_BOB: &str = "bob:$7$20000$unXuLqYg36Y6YA+bMxYmhIqbosLQzzeCc4fzlRJ8Exy3SwdGBjyliyIq2BoVgPoziA4UuFMJxLsJkhs5bHVuqQ==$ErlbzefzE95aIEAafAmp97BN9/q8r/rd8op3jeJQFndi9NiltJKe+1V9jxlyP9JQxrOiWzG4XQhgCmDBIvlDYg==";
/// `mosquitto_passwd -b <file> empty ''`: the empty password.
const MOSQUITTO_EMPTY: &str = "empty:$7$20000$VeqaVmK9gQyJjul1MjKi5sxzzSRjJKlxoBV3EM7RVQP7yeJMuYavwBaHoHMqzRgSfi0ygrWaK442BhSl1Fj7Rw==$oZVaeNQqn7SBreIuP1lVDP8BKn0ubyWUtW4DRqgLeqbDp5oz6r4upVXEq59JZ7JO9p/0Xoe2LXiTzhunN1tN/Q==";
/// `mosquitto_passwd -I 1000 -c -b <file> carol carol-pw`.
const MOSQUITTO_CAROL: &str = "carol:$7$1000$/dGAPTLCZsyeRni0jF3w9CefVlSAc1WdS7fuv9JvasteMaCcqw6IL9dnWq5e7R3vKE9LLDP3eFjgq1Mt3UzhLg==$ygGfJjLqVQMLn93OL+X30fxC8e27pwLo8ZhFqOxCzf73tqXQPh2uiNNP/XJfmhuGuRCoavIBKROuIIsPWeH9CA==";
/// `mosquitto_passwd -I 1 -b <file> dave d`.
const MOSQUITTO_DAVE: &str = "dave:$7$1$wKdxd16te9nlxwrSSBgO/giITm2fbOgYjFG2pfKCBcA3UInbLp6NSO52yaqH266S8G3uOjn+NHwTPkz/C5Q2Ww==$r44kjtY+89j+GHVrAqXMJ8B2d/QsXHqrfK6gFUKxbpINRBo9/L6HhZqi57nfSbhq5uOB7Aay72wBFu7rb1AFJA==";
/// `mosquitto_passwd -H sha512 -c -b <file> erin erin-pw` (`$6$`).
const MOSQUITTO_ERIN: &str = "erin:$6$9Cv3/QxaglXpdP6Wnp3QUU+beQwpv3tGaAWq/2ilpiWi3YloJsSeBxcjngx/mRgmWlx+IKWFgB3+Cnlza3kZKA==$j08QT5LvzvM9faooUvuJfY57fRo+ylQrIJ11VSl9C8jcTsTWuXAbKZc/tVrrFKf17Nw4aBbjnmpCpBfTxGCjTw==";
/// An argon2id line in the PHC form Mosquitto writes when built with
/// argon2 (the local `mosquitto_passwd -H argon2id` answers "Unable to hash
/// password"): made up, never checked.
const ARGON2ID: &str = "frank:$argon2id$v=19$m=65536,t=2,p=1$c29tZXNhbHRzb21lc2FsdA$YWJjZGVmZ2hpamtsbW5vcHFyc3R1dnd4eXo";

/// Salt `00 01 … 0b`.
const SALT: &str = "AAECAwQFBgcICQoL";
/// SHA-512("six-pw" ‖ salt).
const SIX: &str = "six:$6$AAECAwQFBgcICQoL$GJ1NH7k1iFBdwzWMfPygAk1CxY0FzbH/9QT06JWyr0SaR1oWG+TzP24aa3tZTHuYs3NGAqtD9UtVqgoQjQEcUw==";
/// PBKDF2-HMAC-SHA512("p" × 200, salt, 3): a password longer than the HMAC
/// block is hashed first.
const LONG: &str = "long:$7$3$AAECAwQFBgcICQoL$6Rmw7tR7dKgPPTsJNTLYUGrnhskimOuVKorzhC63azMy/6blYVDTmQZPzO36uATqd8hC5BkOq5DjP0IqOWQlVw==";
/// PBKDF2-HMAC-SHA512("", salt, 2).
const BLANK: &str = "blank:$7$2$AAECAwQFBgcICQoL$cn4SI6Ts803+hVnj17fW0Gs+B3A+Sp2i4xpL1h1viki6f+F4BGIlGlBTNJfqfkXxbVNOgJpRxR5xF3WmqL+Z/A==";

fn file(lines: &[&str]) -> PasswordFile {
    PasswordFile::parse(lines.join("\n").as_bytes(), MAX_ITERATIONS).unwrap()
}

#[test]
fn mosquitto_pbkdf2_lines_verify() {
    let table = file(&[
        MOSQUITTO_ALICE,
        MOSQUITTO_BOB,
        MOSQUITTO_EMPTY,
        MOSQUITTO_CAROL,
    ]);
    assert_eq!(table.len(), 4);
    assert!(table.check("alice", b"alice-pw"));
    assert!(!table.check("alice", b"alice-pW"));
    // The password is every byte sent: no truncation at a NUL. (Trailing
    // zero bytes alone are a property of HMAC, whose key is padded with
    // zeros: PBKDF2 gives them the same key.)
    assert!(
        !table.check("alice", b"alice-pw\0junk"),
        "the password is every byte sent"
    );
    assert!(table.check("bob", b"b0b:pw$x"));
    assert!(table.check("empty", b""));
    assert!(!table.check("empty", b" "));
    assert!(table.check("carol", b"carol-pw"));
    assert_eq!(table.max_iterations(), 20_000);
    let low = file(&[MOSQUITTO_DAVE, MOSQUITTO_ERIN]);
    assert!(low.check("dave", b"d"));
    assert!(!low.check("dave", b"e"));
    assert!(
        low.check("erin", b"erin-pw"),
        "a `$6$` line of `mosquitto_passwd -H sha512`"
    );
    assert!(!low.check("erin", b"erin-pW"));
    assert_eq!(low.max_iterations(), 1);
}

#[test]
fn sha512_and_independent_vectors_verify() {
    let table = file(&[SIX, LONG, BLANK]);
    assert!(table.check("six", b"six-pw"));
    assert!(!table.check("six", b"six-px"));
    assert!(table.check("long", &[b'p'; 200]));
    assert!(!table.check("long", &[b'p'; 199]));
    assert!(table.check("blank", b""));
    assert_eq!(table.max_iterations(), 3);
}

#[test]
fn argon2id_refuses_the_file() {
    let text = [MOSQUITTO_ALICE, ARGON2ID].join("\n");
    let refusal = PasswordFile::parse(text.as_bytes(), MAX_ITERATIONS).unwrap_err();
    assert_eq!(refusal, FileRefusal::Argon2id { line: 2 });
    assert!(refusal.to_string().starts_with("line 2: argon2id"));
}

#[test]
fn over_ceiling_refuses_the_file_naming_the_line() {
    let over = format!(
        "big:$7${}${SALT}${}",
        MAX_ITERATIONS + 1,
        &SIX[SIX.len() - 88..]
    );
    let text = ["# users", MOSQUITTO_ALICE, &over].join("\n");
    let refusal = PasswordFile::parse(text.as_bytes(), MAX_ITERATIONS).unwrap_err();
    assert_eq!(
        refusal,
        FileRefusal::OverCeiling {
            line: 3,
            iterations: MAX_ITERATIONS + 1,
            ceiling: MAX_ITERATIONS
        }
    );
    let message = refusal.to_string();
    assert!(message.starts_with("line 3: "), "{message}");
    assert!(
        !message.contains("big"),
        "the line's content stays out: {message}"
    );
    // At the ceiling exactly, the file is read.
    let at = format!("big:$7${MAX_ITERATIONS}${SALT}${}", &SIX[SIX.len() - 88..]);
    assert!(PasswordFile::parse(at.as_bytes(), MAX_ITERATIONS).is_ok());
}

#[test]
fn a_user_name_not_utf8_is_read_but_unreachable() {
    let mut text = b"caf\xe9:".to_vec();
    text.extend_from_slice(&SIX.as_bytes()[4..]);
    let table = PasswordFile::parse(&text, MAX_ITERATIONS).unwrap();
    assert!(table.is_empty());
    let mut bad_hash = b"caf\xe9:".to_vec();
    bad_hash.extend_from_slice(b"garbage");
    assert!(PasswordFile::parse(&bad_hash, MAX_ITERATIONS).is_err());
}

/// What Mosquitto 2.1.4 ignores, reads, or refuses to start on, line by
/// line (each case alone after a valid line).
#[test]
fn lines_are_read_as_mosquitto_reads_them() {
    let digest = &SIX[SIX.len() - 88..];
    let pbkdf2 = |count: &str, salt: &str| format!("$7${count}${salt}${digest}");
    let salt8 = "AAECAwQFBgc=";
    let salt16 = "AAECAwQFBgcICQoLDA0ODw==";
    let salt64 = "A".repeat(84) + "AA==";
    // Ignored, the file is read.
    for ignored in [
        "# a comment with a: colon",
        "",
        "no colon here",
        "\u{0}",
        ":",
        "::",
    ] {
        let table = file(&[SIX, ignored]);
        assert_eq!(table.len(), 1, "{ignored:?}");
    }
    // Read: blanks trimmed, a carriage return, a leading `:`, a third
    // token, both salt lengths.
    let read = [
        format!("  six  :  {}  ", &SIX[4..]),
        format!("{SIX}\r"),
        format!(":{SIX}"),
        format!("{SIX}:tail"),
        format!("six:{}", pbkdf2("5", &salt64)),
    ];
    for line in &read {
        let table = file(&[line]);
        assert!(table.contains("six"), "{line:?}");
    }
    assert!(file(&[&read[0]]).check("six", b"six-pw"));
    // Refused, naming the line.
    let refused = [
        "bad:garbage".to_owned(),
        "nohash:".to_owned(),
        "   :x".to_owned(),
        format!("zero:{}", pbkdf2("0", SALT)),
        format!("neg:{}", pbkdf2("-5", SALT)),
        format!("plus:{}", pbkdf2("+5", SALT)),
        "only:$7$".to_owned(),
        format!("s8:{}", pbkdf2("5", salt8)),
        format!("s16:{}", pbkdf2("5", salt16)),
        format!("nopad:{}", pbkdf2("5", SALT).trim_end_matches('=')),
        "short:$6$AAECAwQFBgcICQoL$AAAA".to_owned(),
    ];
    for line in &refused {
        let first = SIX.replace("six:", "first:");
        let text = ["# users", first.as_str(), line].join("\n");
        let refusal = PasswordFile::parse(text.as_bytes(), MAX_ITERATIONS).unwrap_err();
        assert!(
            matches!(refusal, FileRefusal::Malformed { line: 3, .. }),
            "{line:?}: {refusal:?}"
        );
    }
    let dup = [SIX, SIX].join("\n");
    assert_eq!(
        PasswordFile::parse(dup.as_bytes(), MAX_ITERATIONS).unwrap_err(),
        FileRefusal::Malformed {
            line: 2,
            reason: "the user is already defined on an earlier line"
        }
    );
}

#[test]
fn base64_is_canonical_and_exact() {
    assert_eq!(decode_exact::<3>("AQID"), Some([1, 2, 3]));
    assert_eq!(decode_exact::<2>("AQI="), Some([1, 2]));
    assert_eq!(decode_exact::<1>("AQ=="), Some([1]));
    assert_eq!(decode_exact::<1>("AR=="), None, "stray bits");
    assert_eq!(decode_exact::<2>("AQI"), None, "missing padding");
    assert_eq!(decode_exact::<3>("AQ==AQID"), None, "padding inside");
    assert_eq!(decode_exact::<3>("AQI*"), None);
    assert_eq!(decode_exact::<2>("AQID"), None, "too long");
    assert_eq!(decode_exact::<4>("AQID"), None, "too short");
    assert_eq!(decode_exact::<1>("A==="), None);
}

#[test]
fn unknown_user_costs_equal_work() {
    // A file with mixed counts: the costliest is the stand-in's.
    let table = file(&[MOSQUITTO_ALICE, MOSQUITTO_CAROL, SIX]);
    let mut charged = Vec::new();
    for (user, password) in [
        ("alice", &b"alice-pw"[..]),
        ("alice", b"wrong"),
        ("nobody", b"alice-pw"),
        ("", b""),
    ] {
        let accepted = table.check_with(user, password, |hash, pw| {
            charged.push(hash.iterations());
            hash.verify(pw)
        });
        assert_eq!(accepted, user == "alice" && password == b"alice-pw");
    }
    assert_eq!(
        charged,
        vec![20_000; 4],
        "one check at the costliest count each"
    );
    // A file of `$6$` lines: the stand-in is one SHA-512 too.
    let sha = file(&[SIX]);
    let mut kinds = Vec::new();
    for user in ["six", "nobody"] {
        let _ = sha.check_with(user, b"x", |hash, _| {
            kinds.push(matches!(hash, StoredHash::Sha512 { .. }));
            false
        });
    }
    assert_eq!(kinds, vec![true, true]);
    // An empty file still costs a hash.
    let empty = PasswordFile::parse(b"", MAX_ITERATIONS).unwrap();
    let mut calls = 0;
    assert!(!empty.check_with("x", b"y", |_, _| {
        calls += 1;
        true
    }));
    assert_eq!(
        calls, 1,
        "an unknown user is refused even if the stand-in matched"
    );
}

#[test]
fn removed_users_are_those_without_a_line() {
    let old = file(&[MOSQUITTO_ALICE, SIX, BLANK]);
    let changed_six = format!("six:$6${SALT}${}AA==", "A".repeat(84));
    let new = file(&[MOSQUITTO_ALICE, &changed_six]);
    assert_eq!(old.removed_in(&new), vec![Box::<str>::from("blank")]);
    assert_eq!(old.changed_in(&new), vec![Box::<str>::from("six")]);
    assert!(old.changed_in(&file(&[MOSQUITTO_ALICE, SIX])).is_empty());
}

#[test]
fn debug_output_holds_no_hash() {
    let table = file(&[SIX]);
    let text = format!("{table:?} {:?}", table.users.get("six").unwrap());
    assert!(!text.contains(SALT) && !text.contains("GJ1N"), "{text}");
}

#[test]
fn calibration_is_positive() {
    CALIBRATION_IN_TESTS.with(|fixed| fixed.set(None));
    assert!(calibrate(64) > Duration::ZERO);
}
