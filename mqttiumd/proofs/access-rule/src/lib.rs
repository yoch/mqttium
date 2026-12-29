//! Kani proofs of `mqttiumd_contract::access_rule`: `filter_matches` matches
//! the topics that a line of an `acl_file` says, and `covers` and `disjoint`,
//! asked once for a whole subscription, never say more than `filter_matches`
//! would say of each of its topics.
//!
//! What a filter matches is said by `mqttiumd_proof_topics::standard`, which
//! `mqttiumd_contract::topic::matches` is proved equal to.

#[cfg(kani)]
mod pattern;

#[cfg(kani)]
mod harnesses {
    use mqttiumd_contract::access_rule::{covers, disjoint, filter_matches};
    use mqttiumd_proof_topics::standard::{any_filter, any_name, matches};

    use crate::pattern::{self, any_identity, memchr_model};

    #[kani::proof]
    #[kani::unwind(4)]
    fn the_model_of_a_search_is_that_of_the_library() {
        let (two, one): ([u8; 2], [u8; 1]) = (kani::any(), kani::any());
        let byte = kani::any();
        assert!(
            two.contains(&byte) == memchr_model(byte, &two).is_some()
                && one.contains(&byte) == memchr_model(byte, &one).is_some()
                && [].contains(&byte) == memchr_model(byte, &[]).is_some(),
            "U2: the model finds what the library finds"
        );
        kani::cover!(two.contains(&byte) && two[0] != byte);
    }

    #[kani::proof]
    #[kani::unwind(7)]
    fn a_line_without_values_is_a_filter() {
        let (rule, topic) = (any_filter::<5>(), any_name::<5>());
        let is_matched = pattern::matches(&rule, &topic, None);
        assert!(
            is_matched == matches(&rule, &topic),
            "O1: a line without values matches what the standard says of a filter"
        );
        kani::cover!(is_matched && rule.length == topic.length + 2);
    }

    #[kani::proof]
    #[kani::unwind(7)]
    #[kani::stub(core::slice::memchr::memchr, memchr_model)]
    fn a_rule_matches_what_its_line_says() {
        let (rule, topic) = (any_filter::<4>(), any_name::<4>());
        let (who, is_pattern) = (any_identity(), kani::any::<bool>());
        let values = who.places(&topic);
        let is_matched = filter_matches(
            rule.bytes(),
            topic.bytes(),
            is_pattern.then_some(who.subst()),
        );
        assert!(
            is_matched == pattern::matches(&rule, &topic, is_pattern.then_some(&values)),
            "R1: a rule matches the topics that its line says"
        );
        let ends_with_value = rule.length == 4 && rule.all[1] == b'/' && rule.all[2] == b'%';
        kani::cover!(is_matched && is_pattern && ends_with_value && topic.length == 3);
        kani::cover!(is_matched && !is_pattern && ends_with_value);
    }

    #[kani::proof]
    #[kani::unwind(7)]
    #[kani::stub(core::slice::memchr::memchr, memchr_model)]
    fn a_covered_filter_gives_no_topic_that_its_rule_does_not() {
        let (rule, filter) = (any_filter::<4>(), any_filter::<4>());
        let topic = any_name::<4>();
        let (who, is_pattern) = (any_identity(), kani::any::<bool>());
        let values = who.places(&topic);
        let is_covered = covers(
            rule.bytes(),
            filter.bytes(),
            is_pattern.then_some(who.subst()),
        );
        let is_topic = matches(&filter, &topic);
        assert!(
            !(is_covered && is_topic)
                || pattern::matches(&rule, &topic, is_pattern.then_some(&values)),
            "C1: a rule that covers a filter matches each of its topics"
        );
        kani::cover!(is_covered && is_topic && is_pattern && rule.all[0] != filter.all[0]);
    }

    #[kani::proof]
    #[kani::unwind(7)]
    #[kani::stub(core::slice::memchr::memchr, memchr_model)]
    fn a_disjoint_filter_has_no_topic_of_the_rule() {
        let (rule, filter) = (any_filter::<4>(), any_filter::<4>());
        let topic = any_name::<4>();
        let (who, is_pattern) = (any_identity(), kani::any::<bool>());
        let values = who.places(&topic);
        let is_disjoint = disjoint(
            rule.bytes(),
            filter.bytes(),
            is_pattern.then_some(who.subst()),
        );
        let of_filter = matches(&filter, &topic);
        let of_rule = pattern::matches(&rule, &topic, is_pattern.then_some(&values));
        assert!(
            !(is_disjoint && of_filter && of_rule),
            "D1: no topic is that of a rule and of a filter disjoint from it"
        );
        kani::cover!(is_disjoint && of_filter);
        kani::cover!(is_disjoint && of_rule);
    }

    /// What a reload asks: whether a new pattern keeps all that an old one
    /// gave, from their two texts and without an identity.
    #[kani::proof]
    #[kani::unwind(7)]
    fn a_pattern_covered_as_a_text_is_covered_for_each_identity() {
        let (new, old) = (any_filter::<4>(), any_filter::<4>());
        let topic = any_name::<4>();
        let values = any_identity().places(&topic);
        let is_covered = covers(new.bytes(), old.bytes(), None);
        let was_given = pattern::matches(&old, &topic, Some(&values));
        assert!(
            !(is_covered && was_given) || pattern::matches(&new, &topic, Some(&values)),
            "T1: a pattern that covers another as a text gives all that it gave"
        );
        kani::cover!(is_covered && was_given && old.all[0] == b'%' && topic.all[0] != b'%');
    }
}
