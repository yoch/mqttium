//! The rules of an `acl_file` and the `AccessCheck` they answer with.
//!
//! The file format is Mosquitto's: `topic [read|write|readwrite|deny] <filter>`,
//! `user <name>`, `pattern [read|write|readwrite|deny] <filter>` with `%u`
//! (user name) and `%c` (ClientID), and `#` comment lines. `topic` lines before
//! the first `user` line form the anonymous section; a later `user` line with
//! a name already seen continues that user's section. A `pattern` line applies
//! to every client wherever it stands.
//!
//! A decision has two tiers, as in Mosquitto, and neither depends on the order
//! of the lines:
//! 1. the client's section (its user's, or the anonymous one): a matching
//!    `deny` refuses; otherwise a matching grant with the access asked for
//!    allows;
//! 2. the patterns, if the first tier decided nothing: a matching `deny`
//!    refuses; otherwise a matching grant allows.
//!
//! Anything neither tier allows is refused. A rule matches a topic that
//! starts with `$` only when its own text starts with `$`, judged before any
//! substitution: neither a `+` or `#` first level nor a `%u` or `%c` one
//! reaches a `$` topic, as in Mosquitto.
//!
//! In a pattern, a level that is exactly `%u` or `%c` matches the one topic
//! level equal to the user name or ClientID; elsewhere `%` is literal. A value
//! that is empty or contains `/` matches no level, so it never reaches
//! another identity's subtree. Patterns give nothing to a client whose user
//! name or ClientID contains `+` or `#`. A pattern that contains `%u`
//! anywhere never applies to an anonymous client.
//!
//! Checks walk the rules in place and allocate nothing.

use std::collections::BTreeMap;
use std::fmt;

use mqttiumd_contract::access::{AccessCheck, SharedAccess};

const READ: u8 = 1;
const WRITE: u8 = 2;

/// The most levels a rule may have, as Mosquitto's `TOPIC_HIERARCHY_LIMIT`.
const MAX_SEPARATORS: usize = 200;

/// One grant: a filter and the accesses it gives.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Grant {
    filter: Box<[u8]>,
    access: u8,
}

/// One tier's rules for one client: refusals and grants.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Section {
    denies: Vec<Box<[u8]>>,
    grants: Vec<Grant>,
}

impl Section {
    fn is_empty(&self) -> bool {
        self.denies.is_empty() && self.grants.is_empty()
    }
}

/// The values `%u` and `%c` stand for, when a pattern is matched.
#[derive(Clone, Copy)]
struct Subst<'a> {
    user: Option<&'a [u8]>,
    client: &'a [u8],
}

/// A parsed `acl_file`: an immutable snapshot.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AclRules {
    anonymous: Section,
    users: BTreeMap<Box<[u8]>, Section>,
    patterns: Section,
}

/// Why a file was refused, and on which line (from 1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AclError {
    pub line: usize,
    pub reason: AclErrorReason,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AclErrorReason {
    /// A NUL byte: the file is not text.
    Nul,
    /// The first word is none of `topic`, `pattern`, `user`.
    UnknownLine,
    /// `topic` or `pattern` with nothing after it.
    MissingTopic,
    /// The word before the filter is not `read`, `write`, `readwrite` or `deny`.
    UnknownAccess,
    /// The filter is not a valid subscription filter.
    InvalidTopic,
    /// `user` with no name.
    MissingUser,
}

impl fmt::Display for AclError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let what = match self.reason {
            AclErrorReason::Nul => "a NUL byte",
            AclErrorReason::UnknownLine => {
                "a line that is not `topic`, `pattern`, `user` or a comment"
            }
            AclErrorReason::MissingTopic => "`topic` or `pattern` without a topic",
            AclErrorReason::UnknownAccess => {
                "an access that is not `read`, `write`, `readwrite` or `deny`"
            }
            AclErrorReason::InvalidTopic => "an invalid topic filter",
            AclErrorReason::MissingUser => "`user` without a name",
        };
        write!(f, "line {}: {what}", self.line)
    }
}

impl std::error::Error for AclError {}

/// Mosquitto's `isspace` in the C locale.
fn is_space(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r')
}

fn trim(mut s: &[u8]) -> &[u8] {
    while let [first, rest @ ..] = s {
        if !is_space(*first) {
            break;
        }
        s = rest;
    }
    while let [rest @ .., last] = s {
        if !is_space(*last) {
            break;
        }
        s = rest;
    }
    s
}

/// The next word delimited by spaces (only spaces, as Mosquitto's `strtok`),
/// and what follows the single space that ends it.
fn word(s: &[u8]) -> Option<(&[u8], &[u8])> {
    let start = s.iter().position(|&b| b != b' ')?;
    let s = &s[start..];
    match s.iter().position(|&b| b == b' ') {
        Some(end) => Some((&s[..end], &s[end + 1..])),
        None => Some((s, &[][..])),
    }
}

/// Mosquitto's `mosquitto_sub_topic_check` (broker build).
fn valid_rule_filter(filter: &[u8]) -> bool {
    if filter.is_empty() || filter.len() > usize::from(u16::MAX) {
        return false;
    }
    let mut separators = 0usize;
    for (i, &b) in filter.iter().enumerate() {
        let starts_level = i == 0 || filter[i - 1] == b'/';
        let ends_level = i + 1 == filter.len() || filter[i + 1] == b'/';
        match b {
            b'+' if !(starts_level && ends_level) => return false,
            b'#' if !(starts_level && i + 1 == filter.len()) => return false,
            b'/' => separators += 1,
            _ => {}
        }
    }
    separators <= MAX_SEPARATORS
}

/// Whether a rule contains `%u` anywhere: Mosquitto never applies such a
/// pattern to an anonymous client, even where `%u` is literal text.
fn mentions_user(filter: &[u8]) -> bool {
    filter.windows(2).any(|w| w == b"%u")
}

impl AclRules {
    /// Parses the bytes of an `acl_file` as Mosquitto reads it.
    ///
    /// # Errors
    /// The first line Mosquitto would refuse, with its number; also a NUL byte.
    pub fn parse(text: &[u8]) -> Result<Self, AclError> {
        let mut rules = Self::default();
        let mut user: Option<Box<[u8]>> = None;
        for (index, raw) in text.split(|&b| b == b'\n').enumerate() {
            let line = index + 1;
            let fail = |reason| Err(AclError { line, reason });
            if raw.contains(&0) {
                return fail(AclErrorReason::Nul);
            }
            // Trailing white space is trimmed; a comment starts in column one.
            let mut end = raw.len();
            while end > 0 && is_space(raw[end - 1]) {
                end -= 1;
            }
            let content = &raw[..end];
            if content.first() == Some(&b'#') {
                continue;
            }
            let Some((keyword, rest)) = word(content) else {
                continue;
            };
            match keyword {
                b"topic" | b"pattern" => {
                    let Some((first, after)) = word(rest) else {
                        return fail(AclErrorReason::MissingTopic);
                    };
                    let after = trim(after);
                    let (access, filter) = if after.is_empty() {
                        (READ | WRITE, first)
                    } else {
                        let access = match first {
                            b"read" => READ,
                            b"write" => WRITE,
                            b"readwrite" => READ | WRITE,
                            b"deny" => 0,
                            _ => return fail(AclErrorReason::UnknownAccess),
                        };
                        (access, after)
                    };
                    if !valid_rule_filter(filter) {
                        return fail(AclErrorReason::InvalidTopic);
                    }
                    let section = if keyword == b"pattern" {
                        &mut rules.patterns
                    } else if let Some(name) = &user {
                        rules.users.entry(name.clone()).or_default()
                    } else {
                        &mut rules.anonymous
                    };
                    if access == 0 {
                        section.denies.push(filter.into());
                    } else {
                        section.grants.push(Grant {
                            filter: filter.into(),
                            access,
                        });
                    }
                }
                b"user" => {
                    let name = trim(rest);
                    if name.is_empty() {
                        return fail(AclErrorReason::MissingUser);
                    }
                    user = Some(name.into());
                }
                _ => return fail(AclErrorReason::UnknownLine),
            }
        }
        Ok(rules)
    }

    /// Whether a user name gives rights under these rules: a `user`
    /// section, or a pattern that substitutes `%u`.
    #[must_use]
    pub fn names_carry_rights(&self) -> bool {
        !self.users.is_empty()
            || self
                .patterns
                .denies
                .iter()
                .map(|f| &f[..])
                .chain(self.patterns.grants.iter().map(|g| &g.filter[..]))
                .any(mentions_user)
    }

    /// The warnings Mosquitto prints for this file, one per line, for the
    /// start-up report: a pattern that substitutes neither `%u` nor `%c`.
    #[must_use]
    pub fn warnings(&self) -> Vec<String> {
        let names_nobody = |f: &[u8]| !f.windows(2).any(|w| w == b"%u" || w == b"%c");
        self.patterns
            .denies
            .iter()
            .map(|f| &f[..])
            .chain(self.patterns.grants.iter().map(|g| &g.filter[..]))
            .filter(|f| names_nobody(f))
            .map(|f| {
                format!(
                    "ACL pattern '{}' does not contain '%c' or '%u'",
                    String::from_utf8_lossy(f)
                )
            })
            .collect()
    }

    fn section(&self, principal: Option<&[u8]>) -> Option<&Section> {
        match principal {
            None => Some(&self.anonymous),
            Some(name) => self.users.get(name),
        }
    }

    /// Whether the patterns may give anything to this identity.
    fn patterns_apply(&self, principal: Option<&[u8]>, client: &[u8]) -> bool {
        let wild = |v: &[u8]| v.iter().any(|&b| b == b'+' || b == b'#');
        !self.patterns.is_empty() && !principal.is_some_and(wild) && !wild(client)
    }

    fn allowed(&self, principal: Option<&[u8]>, client: &[u8], topic: &[u8], want: u8) -> bool {
        if let Some(section) = self.section(principal) {
            if section
                .denies
                .iter()
                .any(|d| filter_matches(d, topic, None))
            {
                return false;
            }
            if section
                .grants
                .iter()
                .any(|g| g.access & want != 0 && filter_matches(&g.filter, topic, None))
            {
                return true;
            }
        }
        if !self.patterns_apply(principal, client) {
            return false;
        }
        let subst = Subst {
            user: principal,
            client,
        };
        let applies = |filter: &[u8]| principal.is_some() || !mentions_user(filter);
        if self
            .patterns
            .denies
            .iter()
            .any(|d| applies(d) && filter_matches(d, topic, Some(subst)))
        {
            return false;
        }
        self.patterns.grants.iter().any(|g| {
            g.access & want != 0
                && applies(&g.filter)
                && filter_matches(&g.filter, topic, Some(subst))
        })
    }

    fn covered(&self, principal: Option<&[u8]>, client: &[u8], filter: &[u8]) -> bool {
        if let Some(section) = self.section(principal) {
            if !section.denies.iter().all(|d| disjoint(d, filter, None)) {
                return false;
            }
            if section
                .grants
                .iter()
                .any(|g| g.access & READ != 0 && covers(&g.filter, filter, None))
            {
                return true;
            }
        }
        if !self.patterns_apply(principal, client) {
            return false;
        }
        let subst = Subst {
            user: principal,
            client,
        };
        let applies = |f: &[u8]| principal.is_some() || !mentions_user(f);
        self.patterns
            .denies
            .iter()
            .all(|d| !applies(d) || disjoint(d, filter, Some(subst)))
            && self.patterns.grants.iter().any(|g| {
                g.access & READ != 0 && applies(&g.filter) && covers(&g.filter, filter, Some(subst))
            })
    }
}

/// One level of a rule against one level of a topic or filter. In a pattern,
/// a level that is exactly `%u` or `%c` stands for its value, which must be
/// one non-empty level.
fn level_eq(rule: &[u8], other: &[u8], subst: Option<Subst<'_>>) -> bool {
    let value = match (subst, rule) {
        (Some(s), b"%u") => s.user,
        (Some(s), b"%c") => Some(s.client),
        _ => return rule == other,
    };
    value.is_some_and(|v| !v.is_empty() && !v.contains(&b'/') && v == other)
}

/// Whether a rule text, a topic or a filter starts with `$`. A rule and a
/// topic match only when both do or neither does, judged on the rule's text
/// before substitution (Mosquitto's `topic_matches_sub`). A filter's topics
/// all start with `$` when its text does, and none does otherwise.
fn dollar(text: &[u8]) -> bool {
    text.first() == Some(&b'$')
}

fn is_wild(level: &[u8]) -> bool {
    level == b"+" || level == b"#"
}

/// Whether `topic` matches the rule `filter`, allocation-free.
fn filter_matches(filter: &[u8], topic: &[u8], subst: Option<Subst<'_>>) -> bool {
    if dollar(filter) != dollar(topic) {
        return false;
    }
    let mut rule = filter.split(|&b| b == b'/');
    let mut levels = topic.split(|&b| b == b'/');
    loop {
        match (rule.next(), levels.next()) {
            (Some(b"#"), _) => return true,
            (Some(b"+"), Some(_)) => {}
            (Some(r), Some(t)) => {
                if !level_eq(r, t, subst) {
                    return false;
                }
            }
            (None, None) => return true,
            _ => return false,
        }
    }
}

/// Whether every topic `filter` matches is matched by `rule`. Conservative:
/// false when unsure. With no values (`subst` `None`), `filter` may itself be
/// a rule text: a level holding a token is then a literal of its own, and
/// the `$` test, made on the texts, holds for every identity.
fn covers(rule: &[u8], filter: &[u8], subst: Option<Subst<'_>>) -> bool {
    if dollar(rule) != dollar(filter) {
        return false;
    }
    let mut r_levels = rule.split(|&b| b == b'/');
    let mut f_levels = filter.split(|&b| b == b'/');
    loop {
        match (r_levels.next(), f_levels.next()) {
            // `#` takes the rest; the filter ended: its topics end here, and
            // `x/#` matches `x`.
            (Some(b"#"), _) => return true,
            (Some(_), Some(b"#")) => return false,
            (Some(b"+"), Some(_)) => {}
            (Some(_), Some(b"+")) => return false,
            (Some(r), Some(f)) => {
                if !level_eq(r, f, subst) {
                    return false;
                }
            }
            (None, None) => return true,
            _ => return false,
        }
    }
}

/// Whether no topic matches both `rule` and `filter`. Conservative: false
/// when unsure.
fn disjoint(rule: &[u8], filter: &[u8], subst: Option<Subst<'_>>) -> bool {
    if dollar(rule) != dollar(filter) {
        return true;
    }
    let mut r_levels = rule.split(|&b| b == b'/');
    let mut f_levels = filter.split(|&b| b == b'/');
    loop {
        match (r_levels.next(), f_levels.next()) {
            (Some(r), Some(f)) if is_wild(r) || is_wild(f) => {
                if r == b"#" || f == b"#" {
                    return false;
                }
            }
            (Some(r), Some(f)) => {
                if !level_eq(r, f, subst) {
                    return true;
                }
            }
            (Some(b"#"), None) | (None, Some(b"#")) | (None, None) => return false,
            _ => return true,
        }
    }
}

/// The policy of an `acl_file`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AclPolicy {
    rules: AclRules,
}

impl AclPolicy {
    #[must_use]
    pub fn new(rules: AclRules) -> Self {
        Self { rules }
    }

    #[must_use]
    pub fn rules(&self) -> &AclRules {
        &self.rules
    }
}

impl AccessCheck for AclPolicy {
    fn can_read(&self, principal: Option<&[u8]>, client: &[u8], topic: &[u8]) -> bool {
        self.rules.allowed(principal, client, topic, READ)
    }

    fn can_write(&self, principal: Option<&[u8]>, client: &[u8], topic: &[u8]) -> bool {
        self.rules.allowed(principal, client, topic, WRITE)
    }

    fn covers(&self, principal: Option<&[u8]>, client: &[u8], filter: &[u8]) -> bool {
        self.rules.covered(principal, client, filter)
    }
}

/// Reads and parses the `acl_file` at `path`.
///
/// # Errors
/// The file cannot be read, or the first line Mosquitto would refuse; the
/// message names the file.
pub fn load(path: &std::path::Path) -> Result<AclRules, String> {
    let text =
        std::fs::read(path).map_err(|error| format!("acl_file {}: {error}", path.display()))?;
    AclRules::parse(&text).map_err(|error| format!("acl_file {}: {error}", path.display()))
}

/// The one access file of the listeners' security scopes, each named as
/// the start-up report names its listener (`None`: that scope names no
/// file): none when no scope names one; that file when every scope names
/// it. Scopes that name different files, or that do not all name one, are
/// refused: the coordinator holds one policy, while Mosquitto's
/// per-listener rules follow the listener a client last connected through,
/// which a session does not record. `check-config`, the start and a reload
/// all ask it.
///
/// # Errors
/// The two listeners that differ and what is supported.
pub fn shared_access_file<'a>(
    scopes: &[(&str, Option<&'a std::path::Path>)],
) -> Result<Option<&'a std::path::Path>, String> {
    let Some(&(first_name, first)) = scopes.first() else {
        return Ok(None);
    };
    if let Some(&(name, other)) = scopes.iter().find(|(_, file)| *file != first) {
        let shown = |file: Option<&std::path::Path>| {
            file.map_or_else(
                || "no acl_file".to_owned(),
                |f| format!("acl_file {}", f.display()),
            )
        };
        return Err(format!(
            "listener {first_name} has {} and listener {name} has {}: every listener must \
             have the same acl_file (or none has one); per-listener access rules are not \
             supported",
            shown(first),
            shown(other)
        ));
    }
    Ok(first)
}

/// The broker's one access policy from the `acl_file` of each listener's
/// security scope ([`shared_access_file`]): no policy when no scope names
/// one.
///
/// # Errors
/// As [`shared_access_file`], or a file [`load`] refuses.
pub fn broker_policy(
    scopes: &[(&str, Option<&std::path::Path>)],
) -> Result<Option<SharedAccess>, String> {
    match shared_access_file(scopes)? {
        None => Ok(None),
        Some(path) => Ok(Some(std::sync::Arc::new(AclPolicy::new(load(path)?)))),
    }
}

/// The access file of `listeners`: [`shared_access_file`] over their
/// scopes, each named by its address.
///
/// # Errors
/// As [`shared_access_file`].
pub fn listeners_access_file(
    listeners: &[crate::config::ParsedListener],
) -> Result<Option<&std::path::Path>, String> {
    let names: Vec<String> = listeners
        .iter()
        .map(|listener| format!("port {} ({})", listener.port, listener.bind.describe()))
        .collect();
    let scopes: Vec<(&str, Option<&std::path::Path>)> = names
        .iter()
        .zip(listeners)
        .map(|(name, listener)| (name.as_str(), listener.security.acl_file.as_deref()))
        .collect();
    shared_access_file(&scopes)
}

/// The access policy of a parsed configuration: the policy of
/// [`listeners_access_file`]. The start-up and a reload both build the
/// policy with it.
///
/// # Errors
/// As [`listeners_access_file`], or a file [`load`] refuses.
pub fn policy_of(config: &crate::config::ParsedConfig) -> Result<Option<SharedAccess>, String> {
    match listeners_access_file(&config.listeners)? {
        None => Ok(None),
        Some(path) => Ok(Some(std::sync::Arc::new(AclPolicy::new(load(path)?)))),
    }
}

/// The policy the writer installs in its store, whose retained replay asks
/// `can_write` for one thing only: whether the producer of a retained message
/// may still write it. `check_retain_source false` (Mosquitto's option,
/// true by default) turns that question off; reading is unchanged.
struct RetainSourceIgnored(SharedAccess);

impl AccessCheck for RetainSourceIgnored {
    fn can_read(&self, principal: Option<&[u8]>, client: &[u8], topic: &[u8]) -> bool {
        self.0.can_read(principal, client, topic)
    }

    fn can_write(&self, _principal: Option<&[u8]>, _client: &[u8], _topic: &[u8]) -> bool {
        true
    }

    fn covers(&self, principal: Option<&[u8]>, client: &[u8], filter: &[u8]) -> bool {
        self.0.covers(principal, client, filter)
    }

    fn writes_everything(&self) -> bool {
        true
    }
}

/// The policy to install in the writer's store for `policy` and the
/// configuration's `check_retain_source`.
#[must_use]
pub fn writer_policy(policy: SharedAccess, check_retain_source: bool) -> SharedAccess {
    if check_retain_source {
        policy
    } else {
        std::sync::Arc::new(RetainSourceIgnored(policy))
    }
}

/// Whether one tier may have lost something: an old grant no new grant keeps
/// with at least the same access, or a new refusal no old refusal contained.
fn tier_narrowed<'a>(
    old: impl Iterator<Item = &'a Section> + Clone,
    new: impl Iterator<Item = &'a Section> + Clone,
    keep: impl Fn(&[u8]) -> bool + Copy,
) -> bool {
    let lost_grant = old
        .clone()
        .flat_map(|s| &s.grants)
        .filter(|g| keep(&g.filter[..]))
        .any(|g| {
            !new.clone().flat_map(|s| &s.grants).any(|n| {
                keep(&n.filter[..])
                    && n.access & g.access == g.access
                    && covers(&n.filter, &g.filter, None)
            })
        });
    lost_grant
        || new
            .flat_map(|s| &s.denies)
            .filter(|d| keep(&d[..]))
            .any(|d| {
                !old.clone()
                    .flat_map(|s| &s.denies)
                    .any(|o| keep(&o[..]) && covers(o, d, None))
            })
}

/// Whether `principal` may have lost a right going from `old` to `new`
/// (`None`: no `acl_file`, everything allowed). Conservative: a true answer
/// may be wrong (it only costs a pass that finds nothing); a false one never.
/// Whether the user still authenticates is the caller's question.
#[must_use]
pub fn narrowed(old: Option<&AclRules>, new: Option<&AclRules>, principal: Option<&[u8]>) -> bool {
    let (old, new) = match (old, new) {
        (_, None) => return false,
        (None, Some(_)) => return true,
        (Some(old), Some(new)) => (old, new),
    };
    let all = |_: &[u8]| true;
    if tier_narrowed(
        old.section(principal).into_iter(),
        new.section(principal).into_iter(),
        all,
    ) {
        return true;
    }
    let for_principal = |f: &[u8]| principal.is_some() || !mentions_user(f);
    tier_narrowed(
        core::iter::once(&old.patterns),
        core::iter::once(&new.patterns),
        for_principal,
    )
}

#[cfg(test)]
mod tests;
