use super::*;

fn rules(text: &str) -> AclRules {
    AclRules::parse(text.as_bytes()).expect("valid acl")
}

fn policy(text: &str) -> AclPolicy {
    AclPolicy::new(rules(text))
}

fn err(text: &str) -> AclError {
    AclRules::parse(text.as_bytes()).expect_err("refused")
}

fn read(p: &AclPolicy, user: Option<&str>, client: &str, topic: &str) -> bool {
    p.can_read(user.map(str::as_bytes), client.as_bytes(), topic.as_bytes())
}

fn write(p: &AclPolicy, user: Option<&str>, client: &str, topic: &str) -> bool {
    p.can_write(user.map(str::as_bytes), client.as_bytes(), topic.as_bytes())
}

fn covered(p: &AclPolicy, user: Option<&str>, client: &str, filter: &str) -> bool {
    p.covers(
        user.map(str::as_bytes),
        client.as_bytes(),
        filter.as_bytes(),
    )
}

// --- 1. The file format ---

#[test]
fn parser_reads_each_line_form() {
    let r = rules(
        "# comment\n\
         topic read anon/#\n\
         topic anonrw/#\n\
         \n\
         user bob\n\
         topic read home/#\n\
         topic write out/#\n\
         topic readwrite both/#\n\
         topic deny home/secret\n\
         pattern read devices/%u/#\n\
         user   alice smith  \n\
         topic readwrite a b/c\n\
         user bob\n\
         topic read more/#\n",
    );
    let bob = r.users.get(&b"bob"[..]).expect("bob");
    let filters: Vec<(&[u8], u8)> = bob.grants.iter().map(|g| (&*g.filter, g.access)).collect();
    assert_eq!(
        filters,
        [
            (&b"home/#"[..], READ),
            (&b"out/#"[..], WRITE),
            (&b"both/#"[..], READ | WRITE),
            (&b"more/#"[..], READ),
        ],
        "a repeated `user` line continues the same section"
    );
    assert_eq!(bob.denies, [Box::from(&b"home/secret"[..])]);
    // A user name runs to the end of the line, inner spaces kept; a topic too.
    let alice = r.users.get(&b"alice smith"[..]).expect("alice smith");
    assert_eq!(&*alice.grants[0].filter, b"a b/c");
    // No access word: read and write.
    assert_eq!(r.anonymous.grants[1].access, READ | WRITE);
    assert_eq!(&*r.anonymous.grants[1].filter, b"anonrw/#");
    // A pattern belongs to every client wherever it stands.
    assert_eq!(r.patterns.grants.len(), 1);
}

#[test]
fn parser_takes_a_lone_word_after_topic_as_the_topic() {
    // `topic read` is the topic `read` with read and write, as in Mosquitto.
    let r = rules("topic read\n");
    assert_eq!(&*r.anonymous.grants[0].filter, b"read");
    assert_eq!(r.anonymous.grants[0].access, READ | WRITE);
}

#[test]
fn parser_trims_trailing_space_and_carriage_returns() {
    let r = rules("topic readwrite a/#  \r\nuser bob\t\r\ntopic read b\r\n");
    assert_eq!(&*r.anonymous.grants[0].filter, b"a/#");
    assert!(r.users.contains_key(&b"bob"[..]));
}

#[test]
fn parser_skips_leading_spaces_before_a_keyword() {
    let r = rules("   topic   read   a/b\n");
    assert_eq!(&*r.anonymous.grants[0].filter, b"a/b");
    assert_eq!(r.anonymous.grants[0].access, READ);
}

#[test]
fn parser_refuses_bad_lines_with_their_number() {
    for (text, line, reason) in [
        ("foo bar\n", 1, AclErrorReason::UnknownLine),
        (
            "topic read a\n  # indented comment\n",
            2,
            AclErrorReason::UnknownLine,
        ),
        ("topic\tread a\n", 1, AclErrorReason::UnknownLine),
        ("\ttopic read a\n", 1, AclErrorReason::UnknownLine),
        ("\n\ntopic\n", 3, AclErrorReason::MissingTopic),
        ("pattern\n", 1, AclErrorReason::MissingTopic),
        ("topic bogus a/#\n", 1, AclErrorReason::UnknownAccess),
        ("user\n", 1, AclErrorReason::MissingUser),
        ("user   \n", 1, AclErrorReason::MissingUser),
        ("topic read a/#/b\n", 1, AclErrorReason::InvalidTopic),
        ("topic read a/b#\n", 1, AclErrorReason::InvalidTopic),
        ("topic read a+/b\n", 1, AclErrorReason::InvalidTopic),
        (
            "pattern read devices/%u+\n",
            1,
            AclErrorReason::InvalidTopic,
        ),
        ("topic read a\0b\n", 1, AclErrorReason::Nul),
    ] {
        let e = err(text);
        assert_eq!((e.line, e.reason.clone()), (line, reason), "{text:?}");
        assert!(e.to_string().starts_with(&format!("line {line}: ")), "{e}");
    }
}

#[test]
fn a_pattern_without_a_substitution_is_warned_of() {
    let r = rules("topic read t\npattern read pub/#\npattern deny a/%u\npattern read x-%c/y\n");
    assert_eq!(
        r.warnings(),
        ["ACL pattern 'pub/#' does not contain '%c' or '%u'"]
    );
    assert!(rules("topic read a\n").warnings().is_empty());
}

#[test]
fn parser_accepts_a_topic_with_a_space() {
    // Only the access word is split off: the rest is the topic.
    let r = rules("topic read a/b c\n");
    assert_eq!(&*r.anonymous.grants[0].filter, b"a/b c");
}

#[test]
fn parser_bounds_the_levels_of_a_rule() {
    let deep = "a/".repeat(MAX_SEPARATORS) + "a";
    assert!(AclRules::parse(format!("topic read {deep}\n").as_bytes()).is_ok());
    let deeper = "a/".repeat(MAX_SEPARATORS + 1) + "a";
    assert_eq!(
        err(&format!("topic read {deeper}\n")).reason,
        AclErrorReason::InvalidTopic
    );
}

#[test]
fn an_empty_file_grants_nothing() {
    for text in ["", "\n\n", "# only a comment\n"] {
        let p = policy(text);
        assert!(!read(&p, None, "c", "a"));
        assert!(!write(&p, None, "c", "a"));
        assert!(!read(&p, Some("bob"), "c", "a"));
        assert!(!covered(&p, None, "c", "a"));
    }
}

// --- Decisions: sections, tiers, deny ---

const MAIN: &str = "\
topic read anon/#
topic write anonw/#

user bob
topic read home/#
topic deny home/secret

user alice
topic readwrite #

user dave
topic read zone/#
topic deny devices/dave/secret

pattern read devices/%u/#
pattern readwrite clients/%c/#
pattern deny zone/%u
";

#[test]
fn the_anonymous_section_is_for_anonymous_clients_only() {
    let p = policy(MAIN);
    assert!(read(&p, None, "c", "anon/a"));
    assert!(!write(&p, None, "c", "anon/a"));
    assert!(write(&p, None, "c", "anonw/x"));
    assert!(!read(&p, None, "c", "anonw/x"));
    // A user, with or without a section of its own, never gets it.
    assert!(!read(&p, Some("bob"), "c", "anon/a"));
    assert!(!read(&p, Some("eve"), "c", "anon/a"));
}

#[test]
fn deny_wins_over_a_grant_of_the_same_section_whatever_the_order() {
    for text in [
        "user bob\ntopic read home/#\ntopic deny home/secret\n",
        "user bob\ntopic deny home/secret\ntopic read home/#\n",
    ] {
        let p = policy(text);
        assert!(read(&p, Some("bob"), "c", "home/a"));
        assert!(!read(&p, Some("bob"), "c", "home/secret"));
        assert!(
            read(&p, Some("bob"), "c", "home/secret/x"),
            "deny `home/secret` is exact"
        );
        assert!(
            !write(&p, Some("bob"), "c", "home/a"),
            "read gives no write"
        );
    }
}

#[test]
fn a_grant_without_the_access_asked_for_does_not_stop_the_search() {
    let p = policy("user bob\ntopic write a/#\ntopic read a/b\n");
    assert!(read(&p, Some("bob"), "c", "a/b"));
    assert!(write(&p, Some("bob"), "c", "a/b"));
    assert!(!read(&p, Some("bob"), "c", "a/c"));
}

#[test]
fn the_section_decides_before_the_patterns() {
    let p = policy(MAIN);
    // A section grant is final: the pattern `deny zone/%u` does not reach it.
    assert!(read(&p, Some("dave"), "d", "zone/dave"));
    // A section deny is final: the pattern `read devices/%u/#` does not reach it.
    assert!(!read(&p, Some("dave"), "d", "devices/dave/secret"));
    assert!(read(&p, Some("dave"), "d", "devices/dave/x"));
    // Pattern deny over a pattern grant: carol has no section.
    let q = policy("pattern read zone/#\npattern deny zone/%u\n");
    assert!(read(&q, Some("carol"), "d", "zone/other"));
    assert!(!read(&q, Some("carol"), "d", "zone/carol"));
}

#[test]
fn patterns_substitute_user_and_client() {
    let p = policy(MAIN);
    assert!(read(&p, Some("eve"), "e1", "devices/eve/x"));
    assert!(!read(&p, Some("eve"), "e1", "devices/bob/x"));
    assert!(!write(&p, Some("eve"), "e1", "devices/eve/x"));
    assert!(read(&p, Some("eve"), "e1", "clients/e1/x"));
    assert!(write(&p, Some("eve"), "e1", "clients/e1"));
    assert!(!write(&p, Some("eve"), "e1", "clients/e2/x"));
    // Only a whole level is substituted; inside a level `%u` is literal.
    let q = policy("pattern read d/x-%u-%c/%u\n");
    assert!(!read(&q, Some("u"), "c", "d/x-u-c/u"));
    assert!(read(&q, Some("u"), "c", "d/x-%u-%c/u"));
    assert!(!read(&q, Some("u"), "c", "d/x-%u-%c/v"));
    let r = policy("pattern read a/%x/%%c/%c/%u\n");
    assert!(read(&r, Some("u"), "c", "a/%x/%%c/c/u"));
    // In a `topic` line, `%u` is literal.
    let s = policy("user u\ntopic read a/%u\n");
    assert!(read(&s, Some("u"), "c", "a/%u"));
    assert!(!read(&s, Some("u"), "c", "a/u"));
}

// --- 2. Substitution safety, `$` levels ---

#[test]
fn a_user_pattern_never_applies_to_an_anonymous_client() {
    let p = policy("pattern read devices/%u/#\npattern read clients/%c/#\n");
    assert!(!read(&p, None, "c", "devices//x"));
    assert!(!read(&p, None, "c", "devices/x"));
    // The ClientID pattern still applies.
    assert!(read(&p, None, "c", "clients/c/x"));
    // And a `%u` deny does not refuse an anonymous client.
    let q = policy("pattern read clients/%c/#\npattern deny clients/%c/%u\n");
    assert!(read(&q, None, "c", "clients/c/x"));
    // Nor does a pattern with `%u` inside a level, where it is literal text
    // for a named user: Mosquitto skips every pattern that contains `%u`.
    let r = policy("pattern read d/x-%u-y/#\npattern read e/#\npattern deny e/x-%u-y/#\n");
    assert!(!read(&r, None, "c", "d/x-%u-y/z"));
    assert!(!covered(&r, None, "c", "d/x-%u-y/#"));
    assert!(read(&r, None, "c", "e/x-%u-y/z"), "the deny is skipped too");
    assert!(covered(&r, None, "c", "e/#"));
    // A named user gets the literal text, as a grant and as a deny.
    assert!(read(&r, Some("dave"), "c", "d/x-%u-y/z"));
    assert!(!read(&r, Some("dave"), "c", "d/x-dave-y/z"));
    assert!(!read(&r, Some("dave"), "c", "e/x-%u-y/z"));
    assert!(read(&r, Some("dave"), "c", "e/x-dave-y/z"));
    assert!(!covered(&r, Some("dave"), "c", "e/#"));
}

#[test]
fn a_wildcard_identity_gets_nothing_from_patterns() {
    let p = policy("pattern read devices/%u/#\npattern read clients/%c/#\n");
    for user in ["+", "#", "a+", "b#c"] {
        assert!(!read(&p, Some(user), "c", "devices/a/x"), "{user}");
        assert!(
            !read(&p, Some(user), "c", "clients/c/x"),
            "{user}: every pattern"
        );
        assert!(
            !read(&p, Some(user), "c", &format!("devices/{user}/x")),
            "{user}"
        );
    }
    for client in ["+", "#", "x+y"] {
        assert!(!read(&p, Some("u"), client, "clients/a/x"), "{client}");
        assert!(
            !read(&p, Some("u"), client, "devices/u/x"),
            "{client}: every pattern"
        );
    }
    // Even a pattern that substitutes neither (Mosquitto refuses them all).
    let q = policy("pattern read pub/#\n");
    assert!(!read(&q, Some("a+"), "c", "pub/x"));
    assert!(read(&q, Some("a"), "c", "pub/x"));
    // A section still applies.
    let r = policy("user a+\ntopic read own/#\npattern read devices/%u/#\n");
    assert!(read(&r, Some("a+"), "c", "own/x"));
}

#[test]
fn a_substituted_value_must_be_one_non_empty_level() {
    let p = policy("pattern read devices/%u/#\npattern read clients/%c/#\npattern read pub/#\n");
    for user in ["", "a/b", "/", "a/"] {
        assert!(!read(&p, Some(user), "c", "devices//x"), "{user:?}");
        assert!(!read(&p, Some(user), "c", "devices/a/b/x"), "{user:?}");
        assert!(!read(&p, Some(user), "c", "devices/a/x"), "{user:?}");
        // Only the patterns that substitute the value lose it.
        assert!(read(&p, Some(user), "c", "pub/x"), "{user:?}");
        assert!(read(&p, Some(user), "c", "clients/c/x"), "{user:?}");
    }
    for client in ["", "a/b"] {
        assert!(!read(&p, Some("u"), client, "clients/a/b/x"), "{client:?}");
        assert!(!read(&p, Some("u"), client, "clients//x"), "{client:?}");
        assert!(read(&p, Some("u"), client, "devices/u/x"), "{client:?}");
    }
    // A refusal whose value is not one level refuses nothing, as a grant
    // with it grants nothing.
    let q = policy("pattern read s/#\npattern deny s/%u\n");
    assert!(read(&q, Some("e/f"), "c", "s/e/f"));
    assert!(!read(&q, Some("e"), "c", "s/e"));
}

#[test]
fn a_dollar_first_level_never_matches_a_wildcard() {
    let p = policy("user u\ntopic readwrite #\ntopic readwrite +/x\n");
    assert!(!read(&p, Some("u"), "c", "$SYS/x"));
    assert!(!write(&p, Some("u"), "c", "$SYS/x"));
    assert!(!read(&p, Some("u"), "c", "$x"));
    assert!(read(&p, Some("u"), "c", "a/x"));
    assert!(read(&p, Some("u"), "c", "a$/x"));
    let q = policy("user u\ntopic readwrite $SYS/#\ntopic read a/+/#\n");
    assert!(read(&q, Some("u"), "c", "$SYS/x"));
    assert!(
        read(&q, Some("u"), "c", "a/$x/y"),
        "only the first level is special"
    );
    let r = policy("pattern read +/%u\n");
    assert!(!read(&r, Some("u"), "c", "$SYS/u"));
    // The rule text decides, before substitution: a `%u` or `%c` first level
    // never matches a topic that starts with `$`, whatever the value, as a
    // grant or as a deny (Mosquitto's `topic_matches_sub`).
    let s = policy("pattern readwrite %c/#\npattern readwrite %u/#\n");
    assert!(!write(&s, None, "$c", "$c/x"));
    assert!(!read(&s, None, "$c", "$c/x"));
    assert!(!covered(&s, None, "$c", "$c/#"));
    assert!(!write(&s, Some("$u"), "c", "$u/x"));
    assert!(!read(&s, Some("$u"), "c", "$u/x"));
    assert!(!covered(&s, Some("$u"), "c", "$u/#"));
    assert!(write(&s, Some("u"), "c", "c/x"));
    assert!(read(&s, Some("u"), "c", "u/x"));
    let t = policy("pattern read $c/#\npattern deny %c/#\n");
    assert!(read(&t, None, "$c", "$c/x"));
    assert!(covered(&t, None, "$c", "$c/#"));
    assert!(!read(&t, None, "c", "c/x"));
}

#[test]
fn matching_follows_mqtt_levels() {
    let p = policy("user u\ntopic read a/#\ntopic read b/+\ntopic read c\n");
    for (topic, yes) in [
        ("a", true),
        ("a/", true),
        ("a/x/y", true),
        ("ab", false),
        ("b/x", true),
        ("b/", true),
        ("b", false),
        ("b/x/y", false),
        ("c", true),
        ("c/", false),
        ("C", false),
    ] {
        assert_eq!(read(&p, Some("u"), "c", topic), yes, "{topic}");
    }
}

// --- 3. `covers` and disjointness ---

#[test]
fn covers_matrix() {
    for (rule, filter, yes) in [
        ("#", "#", true),
        ("#", "a/#", true),
        ("#", "+", true),
        ("#", "+/x", true),
        ("#", "$SYS/#", false),
        ("#", "$SYS", false),
        ("+/#", "$x/y", false),
        ("$SYS/#", "$SYS/x", true),
        ("$SYS/#", "$SYS", true),
        ("a/#", "a", true),
        ("a/#", "a/b", true),
        ("a/#", "a/+", true),
        ("a/#", "a/#", true),
        ("a/#", "b", false),
        ("a", "a/#", false),
        ("a", "a", true),
        ("a", "a/b", false),
        ("a/+", "a", false),
        ("a/+", "a/b", true),
        ("a/+", "a/+", true),
        ("a/+", "a/#", false),
        ("a/+", "a/b/c", false),
        ("a/b", "a/+", false),
        ("a/+/c", "a/+/c", true),
        ("a/+/c", "a/b/c", true),
        ("a/+/c", "a/b/+", false),
        ("+", "a", true),
        ("+", "+", true),
        ("+", "#", false),
        ("+/+", "a/b", true),
        ("a/b/#", "a/b", true),
        ("a/b/#", "a/+/c", false),
        // Rule texts compared before substitution: a token first level
        // never reaches a `$` topic.
        ("#", "%c/x", true),
        ("+/#", "%u/x", true),
        ("%u/#", "$u/#", false),
        ("$u/#", "%u/#", false),
    ] {
        assert_eq!(
            covers(rule.as_bytes(), filter.as_bytes(), None),
            yes,
            "{rule} covers {filter}"
        );
    }
}

#[test]
fn disjoint_matrix() {
    for (rule, filter, yes) in [
        ("a", "b", true),
        ("a", "a", false),
        ("a", "a/#", false),
        ("a/#", "a", false),
        ("a/b", "a/#", false),
        ("a/b", "a/+", false),
        ("a/b", "a/c", true),
        ("a/b", "a", true),
        ("a", "a/b", true),
        ("a/+", "a", true),
        ("a/+", "a/b/c", true),
        ("a/+/c", "a/b/+", false),
        ("a/+/c", "a/b/d", true),
        ("#", "x", false),
        ("#", "$SYS/x", true),
        ("+/x", "$SYS/x", true),
        ("$SYS/#", "#", true),
        ("$SYS/#", "+/x", true),
        ("$SYS/#", "$SYS/x", false),
        ("+", "+", false),
        ("#", "#", false),
        ("home/secret", "home/#", false),
        ("home/secret", "home/+", false),
        ("home/secret", "x/#", true),
        ("%c/#", "$c/#", true),
        ("%c/#", "#", false),
        ("$c/#", "%c/x", true),
    ] {
        assert_eq!(
            disjoint(rule.as_bytes(), filter.as_bytes(), None),
            yes,
            "{rule} disjoint from {filter}"
        );
    }
}

/// Every topic of a small universe that `filter` matches is readable, by brute
/// force: `covers` must never be true where this is false.
fn covered_by_brute_force(p: &AclPolicy, user: Option<&str>, client: &str, filter: &str) -> bool {
    let levels = ["a", "b", "secret", "u", "c", "$SYS", "", "$u", "$c"];
    let mut topics: Vec<String> = Vec::new();
    for x in levels {
        topics.push(x.to_owned());
        for y in levels {
            topics.push(format!("{x}/{y}"));
            for z in levels {
                topics.push(format!("{x}/{y}/{z}"));
            }
        }
    }
    topics
        .iter()
        .filter(|t| !t.is_empty())
        .filter(|t| mqttiumd_contract::topic::matches(filter.as_bytes(), t.as_bytes()))
        .all(|t| read(p, user, client, t))
}

#[test]
fn covers_never_skips_a_check_it_needs() {
    let files = [
        MAIN,
        "user u\ntopic read a/#\ntopic deny a/secret\n",
        "user u\ntopic read a/#\ntopic deny a/+/secret\n",
        "user u\ntopic read #\ntopic deny $SYS/#\n",
        "user u\ntopic read +/b\n",
        "pattern read a/%u/#\npattern deny a/%u/secret\n",
        "pattern read %u/#\n",
        "pattern read c/%c/#\npattern read a/#\npattern deny a/b/%c\n",
        "topic read a/#\ntopic deny a/b\npattern read a/b/%c\n",
        "pattern read %c/#\npattern read %u/#\n",
        "pattern read #\npattern deny %u/#\npattern deny %c/secret\n",
        "pattern read $u/#\npattern read $c/#\npattern deny %u/#\npattern deny %c/#\n",
        "user $u\ntopic read #\ntopic read $u/#\ntopic deny %u/a\n",
        "pattern read +/#\npattern read a/%u/#\npattern deny +/%c\n",
    ];
    let filters = [
        "#",
        "+",
        "a",
        "a/#",
        "a/+",
        "a/b",
        "a/b/#",
        "a/+/secret",
        "a/secret",
        "a/u/#",
        "a/u/secret",
        "a/u/+",
        "+/b",
        "a/b/c",
        "$SYS/#",
        "$SYS/a",
        "c/c/#",
        "u/#",
        "u/a",
        "+/+/+",
        "$u/#",
        "$u/a",
        "$c/#",
        "$c/+",
        "$c/secret",
        "+/secret",
    ];
    let identities = [
        (None, "c"),
        (Some("u"), "c"),
        (Some("bob"), "c"),
        (Some("dave"), "c"),
        (Some("$u"), "c"),
        (Some("u"), "$c"),
        (None, "$c"),
    ];
    for file in files {
        let p = policy(file);
        for (user, client) in identities {
            for filter in filters {
                if covered(&p, user, client, filter) {
                    assert!(
                        covered_by_brute_force(&p, user, client, filter),
                        "{file:?}: {user:?}/{client} {filter} marked covered, but a topic is not readable"
                    );
                }
            }
        }
    }
}

/// How the lines are put together, for every way in which one line of each kind
/// can be about two topics: each topic gets what its lines say in their order,
/// and the filter that has both is readable only if both are, even when what is
/// known of a line and a filter is less than what is true.
#[test]
fn the_lines_are_put_together_the_same_way_for_a_filter_as_for_its_topics() {
    // A line is known by its first two letters; what it is about is drawn.
    let line = |rule: &[u8]| {
        let kinds: [&[u8]; 4] = [b"od", b"og", b"pd", b"pg"];
        kinds.iter().position(|kind| *kind == &rule[..2]).unwrap()
    };
    let own = "topic deny od\ntopic read og\n";
    for value in ["%c", "%u"] {
        let file = format!("{own}user u\n{own}pattern deny pd/{value}\npattern read pg/{value}\n");
        let rules = rules(&file);
        for principal in [Some(&b"u"[..]), Some(b"other"), None] {
            let has_lines = principal != Some(b"other");
            let has_patterns = value == "%c" || principal.is_some();
            for drawn in 0..1_u32 << 12 {
                let topics = |rule: &[u8]| drawn >> (2 * line(rule)) & 3;
                let unsure = |rule: &[u8]| drawn >> (8 + line(rule)) & 1 == 1;
                let of_topic = [1, 2].map(|topic| {
                    let about = |rule: &[u8], _: Option<Subst>| topics(rule) & topic != 0;
                    let [od, og, pd, pg] =
                        [&b"od"[..], b"og", b"pd", b"pg"].map(|l| about(l, None));
                    let expected = if has_lines && od {
                        false
                    } else if has_lines && og {
                        true
                    } else {
                        has_patterns && !pd && pg
                    };
                    let said = rules.verdict(principal, b"c", READ, about, about);
                    assert_eq!(said, expected, "{file}{principal:?} {drawn:#x} {topic}");
                    said
                });
                let of_filter = rules.verdict(
                    principal,
                    b"c",
                    READ,
                    |rule, _| topics(rule) != 0 || unsure(rule),
                    |rule, _| topics(rule) == 3 && !unsure(rule),
                );
                assert!(
                    !of_filter || of_topic == [true; 2],
                    "{file}{principal:?} {drawn:#x}"
                );
                let clear = (0..4).all(|l| matches!(drawn >> (2 * l) & 3, 0 | 3));
                if clear && drawn >> 8 == 0 {
                    assert_eq!(of_filter, of_topic[0], "{file}{principal:?} {drawn:#x}");
                }
            }
        }
    }
}

#[test]
fn covers_answers_the_common_cases_yes() {
    let p = policy(MAIN);
    assert!(covered(&p, Some("alice"), "c", "#"));
    assert!(covered(&p, Some("alice"), "c", "a/+/b"));
    assert!(!covered(&p, Some("alice"), "c", "$SYS/#"));
    assert!(covered(&p, Some("bob"), "c", "home/kitchen/#"));
    assert!(covered(&p, Some("bob"), "c", "home/+/x"));
    // Overlapping a deny: not covered, checked per message.
    assert!(!covered(&p, Some("bob"), "c", "home/#"));
    assert!(!covered(&p, Some("bob"), "c", "home/+"));
    assert!(!covered(&p, Some("bob"), "c", "home/secret"));
    // Outside every grant: not covered.
    assert!(!covered(&p, Some("bob"), "c", "x/#"));
    // Pattern grants, with their substitution.
    assert!(covered(&p, Some("eve"), "e1", "devices/eve/#"));
    assert!(covered(&p, Some("eve"), "e1", "clients/e1/+"));
    assert!(!covered(&p, Some("eve"), "e1", "devices/+/x"));
    assert!(!covered(&p, Some("eve"), "e1", "clients/e2/#"));
    // Dave: a pattern deny `zone/%u` does not reach his section's grant.
    assert!(covered(&p, Some("dave"), "d", "zone/#"));
    // Dave's section deny overlaps his pattern grant.
    assert!(!covered(&p, Some("dave"), "d", "devices/dave/#"));
    assert!(covered(&p, Some("dave"), "d", "devices/dave/x/#"));
    assert!(covered(&p, None, "c", "anon/#"));
    assert!(!covered(&p, None, "c", "anonw/#"), "write only");
}

#[test]
fn covers_for_a_wildcard_or_multi_level_identity_is_no() {
    let p = policy("pattern read devices/%u/#\n");
    assert!(!covered(&p, Some("a/b"), "c", "devices/a/b/#"));
    assert!(!covered(&p, Some("+"), "c", "devices/+/#"));
    assert!(!covered(&p, None, "c", "devices/#"));
}

// --- 12. `narrowed` ---

fn narrowed_between(old: &str, new: &str, user: Option<&str>) -> bool {
    narrowed(
        Some(&rules(old)),
        Some(&rules(new)),
        user.map(str::as_bytes),
    )
}

#[test]
fn narrowed_matrix() {
    let base = "topic read anon/#\nuser bob\ntopic read home/#\ntopic deny home/secret\npattern read devices/%u/#\n";
    for (new, user, yes, why) in [
        (base, Some("bob"), false, "unchanged"),
        (base, None, false, "unchanged, anonymous"),
        (
            "topic read anon/#\nuser bob\ntopic read home/#\ntopic read x/#\ntopic deny home/secret\npattern read devices/%u/#\n",
            Some("bob"),
            false,
            "a grant added",
        ),
        (
            "topic read anon/#\nuser bob\ntopic readwrite home/#\ntopic deny home/secret\npattern read devices/%u/#\n",
            Some("bob"),
            false,
            "an access widened",
        ),
        (
            "topic read anon/#\nuser bob\ntopic read #\ntopic deny home/secret\npattern read devices/%u/#\n",
            Some("bob"),
            false,
            "a grant widened",
        ),
        (
            "topic read anon/#\nuser bob\ntopic read home/#\npattern read devices/%u/#\n",
            Some("bob"),
            false,
            "a deny removed",
        ),
        (
            "topic read anon/#\nuser bob\ntopic read home/+\ntopic deny home/secret\npattern read devices/%u/#\n",
            Some("bob"),
            true,
            "a grant narrowed",
        ),
        (
            "topic read anon/#\nuser bob\ntopic write home/#\ntopic deny home/secret\npattern read devices/%u/#\n",
            Some("bob"),
            true,
            "an access changed",
        ),
        (
            "topic read anon/#\nuser bob\ntopic read home/#\ntopic deny home/+\npattern read devices/%u/#\n",
            Some("bob"),
            true,
            "a deny widened",
        ),
        (
            "topic read anon/#\nuser bob\ntopic read home/#\ntopic deny home/secret\ntopic deny home/attic\npattern read devices/%u/#\n",
            Some("bob"),
            true,
            "a deny added",
        ),
        (
            "topic read anon/#\nuser bob\ntopic read home/#\ntopic deny home/secret\n",
            Some("bob"),
            true,
            "a pattern grant removed",
        ),
        (
            "topic read anon/#\nuser bob\ntopic read home/#\ntopic deny home/secret\n",
            None,
            false,
            "a %u pattern removed: never anonymous's",
        ),
        (
            "topic read anon/#\nuser bob\ntopic read home/#\ntopic deny home/secret\npattern read devices/%u/#\npattern deny devices/%u/x\n",
            Some("bob"),
            true,
            "a pattern deny added",
        ),
        (
            "topic read anon/#\nuser bob\ntopic read home/#\ntopic deny home/secret\npattern read devices/%u/#\npattern deny devices/%u/x\n",
            None,
            false,
            "a %u pattern deny added: never anonymous's",
        ),
        (
            "user bob\ntopic read home/#\ntopic deny home/secret\npattern read devices/%u/#\n",
            None,
            true,
            "the anonymous section lost a grant",
        ),
        (
            "topic read anon/#\nuser bob\ntopic read home/#\ntopic deny home/secret\npattern read devices/%u/#\npattern read clients/%c/#\n",
            Some("bob"),
            false,
            "a pattern grant added",
        ),
        (
            "topic read anon/#\nuser bob\ntopic read home/#\ntopic deny home/secret\npattern read devices/%u/#\nuser eve\ntopic deny devices/eve/x\n",
            Some("eve"),
            true,
            "a new section shadows: its deny is new",
        ),
        (
            "topic read anon/#\nuser bob\ntopic read home/#\ntopic deny home/secret\npattern read devices/%u/#\nuser eve\ntopic read x/#\n",
            Some("eve"),
            false,
            "a new section with grants only keeps every pattern grant",
        ),
    ] {
        assert_eq!(narrowed_between(base, new, user), yes, "{why}");
    }
}

#[test]
fn narrowed_between_no_file_and_a_file() {
    let r = rules("topic read #\n");
    assert!(narrowed(None, Some(&r), Some(b"bob")));
    assert!(narrowed(None, Some(&r), None));
    assert!(!narrowed(Some(&r), None, Some(b"bob")));
    assert!(!narrowed(None, None, None));
}

#[test]
fn narrowed_raw_comparison_keeps_dollar_users_safe() {
    // `%u/#` never grants a topic that starts with `$`: its text does not
    // start with `$`. For a user named `$x` it grants nothing, so `+/#` in
    // its place loses nothing, as for any other user.
    assert!(!narrowed_between(
        "pattern read %u/#\n",
        "pattern read +/#\n",
        Some("$x")
    ));
    assert!(!narrowed_between(
        "pattern read a/%u/#\n",
        "pattern read a/+/#\n",
        Some("u")
    ));
    // A rule whose text starts with `$` is never kept by a wildcard first
    // level.
    assert!(narrowed_between(
        "pattern read $x/%u/#\n",
        "pattern read +/%u/#\n",
        Some("u")
    ));
    // A pattern with `%u` inside a level was never an anonymous client's.
    assert!(!narrowed_between("pattern read d/x-%u-y/#\n", "", None));
    assert!(narrowed_between("pattern read d/x-%u-y/#\n", "", Some("u")));
}

#[test]
fn narrowed_never_misses_a_lost_right() {
    // Brute force over a small universe: whenever some topic became
    // unreadable or unwritable, `narrowed` says yes.
    let files = [
        "user u\ntopic read a/#\n",
        "user u\ntopic read a/+\n",
        "user u\ntopic readwrite a/#\ntopic deny a/b\n",
        "user u\ntopic write a/#\n",
        "user u\ntopic read #\n",
        "pattern read a/%u/#\n",
        "pattern read a/+/#\npattern deny a/%u\n",
        "user u\ntopic read a/b\npattern deny a/%u\npattern read a/#\n",
        "topic read a/#\nuser u\ntopic read a/u\n",
        "pattern read %u/#\npattern readwrite %c/#\n",
        "pattern read +/#\npattern deny %c/#\n",
        "pattern read $u/#\npattern read $c/+\n",
        "pattern read #\npattern deny %u/+\n",
        "pattern read a/x-%u/#\npattern read a/#\npattern deny a/b-%u\n",
        "",
    ];
    let levels = ["a", "b", "u", "$x", "$u", "$c", "a/x-%u", "b-%u"];
    let mut topics = Vec::new();
    for x in levels {
        topics.push(x.to_owned());
        for y in levels {
            topics.push(format!("{x}/{y}"));
            for z in levels {
                topics.push(format!("{x}/{y}/{z}"));
            }
        }
    }
    for old in files {
        for new in files {
            let (o, n) = (policy(old), policy(new));
            for (user, client) in [
                (None, "c"),
                (Some("u"), "c"),
                (Some("$u"), "c"),
                (Some("u"), "$c"),
                (None, "$c"),
            ] {
                let lost = topics.iter().any(|t| {
                    (read(&o, user, client, t) && !read(&n, user, client, t))
                        || (write(&o, user, client, t) && !write(&n, user, client, t))
                });
                if lost {
                    assert!(
                        narrowed(Some(o.rules()), Some(n.rules()), user.map(str::as_bytes)),
                        "{old:?} -> {new:?} for {user:?}/{client}"
                    );
                }
            }
        }
    }
}

#[test]
fn the_writer_policy_honours_check_retain_source() {
    let shared: SharedAccess = std::sync::Arc::new(policy(MAIN));
    for (check, producer_may_serve) in [(true, false), (false, true)] {
        let writer = writer_policy(shared.clone(), check);
        // bob may not write home/x: his retained message is served only
        // when the source is not checked.
        assert_eq!(
            writer.can_write(Some(b"bob"), b"c", b"home/x"),
            producer_may_serve
        );
        // Reading is unchanged either way.
        assert!(writer.can_read(Some(b"bob"), b"c", b"home/x"));
        assert!(!writer.can_read(Some(b"bob"), b"c", b"home/secret"));
    }
}

#[test]
fn one_policy_for_the_broker_or_a_named_refusal() {
    use std::path::Path;
    assert_eq!(shared_access_file(&[]), Ok(None));
    assert_eq!(
        shared_access_file(&[("1883", None), ("8883", None)]),
        Ok(None)
    );
    let a = Path::new("a.acl");
    let b = Path::new("b.acl");
    for (scopes, says) in [
        (
            [("1883", Some(a)), ("8883", Some(b))],
            "listener 1883 has acl_file a.acl and listener 8883 has acl_file b.acl",
        ),
        (
            [("1883", Some(a)), ("8883", None)],
            "listener 1883 has acl_file a.acl and listener 8883 has no acl_file",
        ),
        (
            [("1883", None), ("8883", Some(a))],
            "listener 1883 has no acl_file and listener 8883 has acl_file a.acl",
        ),
    ] {
        let error = shared_access_file(&scopes).expect_err("refused");
        assert!(error.starts_with(says), "{error}");
        assert!(error.contains("the same acl_file"), "{error}");
    }
    let missing = Path::new("/nonexistent/acl/file");
    assert_eq!(
        shared_access_file(&[("1883", Some(missing)), ("8883", Some(missing))]),
        Ok(Some(missing))
    );
    let error = load(missing).err().expect("refused");
    assert!(
        error.starts_with("acl_file /nonexistent/acl/file: "),
        "{error}"
    );
}
