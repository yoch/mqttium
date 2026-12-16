//! The access policy: what a user may read and write, decided against its
//! current rights at the moment of use.
//!
//! A principal is the user name a client authenticated with, or `None`, the
//! one principal shared by every anonymous client. `client` is the ClientID
//! (for `%c` patterns), `topic` a topic name and `filter` a subscription
//! filter, all as bytes. The policy is an immutable snapshot: a reload swaps
//! the whole object, it never changes one in place. Answers allocate nothing.

/// The policy as the coordinator and the writer hold it: one immutable
/// snapshot, replaced whole.
pub type SharedAccess = alloc::sync::Arc<dyn AccessCheck + Send + Sync>;

/// The questions a policy answers.
pub trait AccessCheck {
    /// Whether `principal` may receive a message published on `topic`.
    fn can_read(&self, principal: Option<&[u8]>, client: &[u8], topic: &[u8]) -> bool;

    /// Whether `principal` may publish on `topic`.
    fn can_write(&self, principal: Option<&[u8]>, client: &[u8], topic: &[u8]) -> bool;

    /// Conservative: true only if `can_read` is true for EVERY topic that
    /// `filter` matches, so a route marked covered needs no check per
    /// message. Unknown answers false (not covered).
    fn covers(&self, principal: Option<&[u8]>, client: &[u8], filter: &[u8]) -> bool;

    /// Whether `principal` may still connect on some listener: false for a
    /// user the configuration removed (no password-file line where names
    /// are verified; for the anonymous principal, anonymous access off
    /// everywhere). A Will whose owner is admitted nowhere does not fire.
    /// Default: everybody is admitted.
    fn admits(&self, principal: Option<&[u8]>) -> bool {
        let _ = principal;
        true
    }

    /// Whether `can_write` is true for every principal, client and topic,
    /// for the life of this snapshot: a PUBLISH then needs no write check.
    /// Conservative: a policy that does not know answers false. Default:
    /// false.
    fn writes_everything(&self) -> bool {
        false
    }
}

/// The policy of a broker without access rules: every answer is yes.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct AllowAll;

impl AccessCheck for AllowAll {
    fn can_read(&self, _principal: Option<&[u8]>, _client: &[u8], _topic: &[u8]) -> bool {
        true
    }

    fn can_write(&self, _principal: Option<&[u8]>, _client: &[u8], _topic: &[u8]) -> bool {
        true
    }

    fn covers(&self, _principal: Option<&[u8]>, _client: &[u8], _filter: &[u8]) -> bool {
        true
    }

    fn writes_everything(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allow_all_answers_yes_to_the_three_questions() {
        let policy: &dyn AccessCheck = &AllowAll;
        for principal in [None, Some(&b"alice"[..]), Some(&b""[..])] {
            for client in [&b"c"[..], &b""[..]] {
                for topic in [&b"a/b"[..], &b"$SYS/x"[..]] {
                    assert!(policy.can_read(principal, client, topic));
                    assert!(policy.can_write(principal, client, topic));
                }
                for filter in [&b"#"[..], &b"a/+"[..], &b"$SYS/#"[..]] {
                    assert!(policy.covers(principal, client, filter));
                }
                assert!(policy.admits(principal));
            }
        }
        assert!(policy.writes_everything());
    }
}
