//! The privilege drop at start-up (Mosquitto 2.0 and later: "as soon as
//! the configuration file has been read").
//!
//! Started as root, the broker becomes the configured `user` (by default
//! `mosquitto`) before it opens anything: the event journal, the store,
//! the certificates and the listeners are all opened as that user. The
//! order is fixed: the supplementary groups are cleared, then the group is
//! set, then the user, and last the broker checks that root cannot be
//! regained. Started as another user, `user` has no effect.
//!
//! The account `mosquitto` must exist when it is the target: the broker
//! does not fall back to `nobody`, an account other daemons share, so that
//! what the broker creates belongs to the broker alone.
//!
//! The system calls go through [`ProcessIdentity`] so that the order can be
//! tested without root.

/// The account the broker runs as when root starts it without `user`.
pub const DEFAULT_USER: &str = "mosquitto";

/// A user account as the drop needs it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Account {
    pub uid: u32,
    pub gid: u32,
}

/// The system interface of the drop. Every method is one system call, or
/// a lookup in the account database.
pub trait ProcessIdentity {
    /// The effective user id of the process.
    fn effective_uid(&self) -> u32;
    /// The account of `name`, or None when there is no such account.
    fn account(&self, name: &str) -> Result<Option<Account>, String>;
    /// Removes every supplementary group.
    fn clear_groups(&mut self) -> Result<(), String>;
    /// Sets the real, effective and saved group ids.
    fn set_gid(&mut self, gid: u32) -> Result<(), String>;
    /// Sets the real, effective and saved user ids.
    fn set_uid(&mut self, uid: u32) -> Result<(), String>;
    /// Tries to become root again: true when it succeeded.
    fn regains_root(&mut self) -> bool;
}

/// What the drop did.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Dropped {
    /// The process was not started as root: `user` has no effect.
    NotRoot { uid: u32 },
    /// Root, and `user root` asked to stay root.
    StayedRoot,
    /// The process now runs as `user`.
    To { user: String, uid: u32, gid: u32 },
}

/// Drops root to `user` (or [`DEFAULT_USER`]), in the fixed order.
pub fn drop_privileges(
    system: &mut impl ProcessIdentity,
    user: Option<&str>,
) -> Result<Dropped, String> {
    let uid = system.effective_uid();
    if uid != 0 {
        return Ok(Dropped::NotRoot { uid });
    }
    let name = user.unwrap_or(DEFAULT_USER);
    let account = system.account(name)?.ok_or_else(|| {
        if user.is_none() {
            format!(
                "started as root without `user`: the account `{DEFAULT_USER}` does not exist (create it, or name an existing account with `user`)"
            )
        } else {
            format!("started as root: the account `{name}` named by `user` does not exist")
        }
    })?;
    if account.uid == 0 {
        return Ok(Dropped::StayedRoot);
    }
    system
        .clear_groups()
        .map_err(|e| format!("privilege drop: clearing the supplementary groups failed: {e}"))?;
    system
        .set_gid(account.gid)
        .map_err(|e| format!("privilege drop: setting group {} failed: {e}", account.gid))?;
    system
        .set_uid(account.uid)
        .map_err(|e| format!("privilege drop: setting user `{name}` failed: {e}"))?;
    if system.regains_root() {
        return Err("privilege drop: root could be regained after the drop".to_owned());
    }
    Ok(Dropped::To {
        user: name.to_owned(),
        uid: account.uid,
        gid: account.gid,
    })
}

/// The process's own identity, through `nix`.
pub struct System;

impl ProcessIdentity for System {
    fn effective_uid(&self) -> u32 {
        nix::unistd::geteuid().as_raw()
    }

    fn account(&self, name: &str) -> Result<Option<Account>, String> {
        nix::unistd::User::from_name(name)
            .map(|user| {
                user.map(|user| Account {
                    uid: user.uid.as_raw(),
                    gid: user.gid.as_raw(),
                })
            })
            .map_err(|e| format!("account lookup of `{name}` failed: {e}"))
    }

    fn clear_groups(&mut self) -> Result<(), String> {
        nix::unistd::setgroups(&[]).map_err(|e| e.to_string())
    }

    fn set_gid(&mut self, gid: u32) -> Result<(), String> {
        let gid = nix::unistd::Gid::from_raw(gid);
        nix::unistd::setresgid(gid, gid, gid).map_err(|e| e.to_string())
    }

    fn set_uid(&mut self, uid: u32) -> Result<(), String> {
        let uid = nix::unistd::Uid::from_raw(uid);
        nix::unistd::setresuid(uid, uid, uid).map_err(|e| e.to_string())
    }

    fn regains_root(&mut self) -> bool {
        nix::unistd::setuid(nix::unistd::Uid::from_raw(0)).is_ok()
    }
}

/// The refusal of a listener whose port the process may not bind: below
/// the system's first unprivileged port, a process that is not root needs
/// the capability to bind it.
#[must_use]
pub fn bind_refusal(port: u16, error: &std::io::Error) -> String {
    if error.kind() == std::io::ErrorKind::PermissionDenied && port < 1024 {
        format!(
            "port {port} needs CAP_NET_BIND_SERVICE: the broker opens its listeners after dropping root"
        )
    } else {
        format!("port {port}: {error}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Records the calls in order; root or not, accounts and failures are
    /// set by the test.
    struct Fake {
        euid: u32,
        accounts: Vec<(&'static str, Account)>,
        calls: Vec<String>,
        regain: bool,
        fail: Option<&'static str>,
    }

    impl Fake {
        fn root() -> Self {
            Self {
                euid: 0,
                accounts: vec![
                    ("mosquitto", Account { uid: 102, gid: 105 }),
                    ("broker", Account { uid: 990, gid: 991 }),
                    ("root", Account { uid: 0, gid: 0 }),
                ],
                calls: Vec::new(),
                regain: false,
                fail: None,
            }
        }

        fn step(&mut self, call: String, name: &'static str) -> Result<(), String> {
            self.calls.push(call);
            if self.fail == Some(name) {
                Err("EPERM".to_owned())
            } else {
                Ok(())
            }
        }
    }

    impl ProcessIdentity for Fake {
        fn effective_uid(&self) -> u32 {
            self.euid
        }
        fn account(&self, name: &str) -> Result<Option<Account>, String> {
            Ok(self
                .accounts
                .iter()
                .find(|(known, _)| *known == name)
                .map(|(_, account)| *account))
        }
        fn clear_groups(&mut self) -> Result<(), String> {
            self.step("groups=[]".to_owned(), "groups")
        }
        fn set_gid(&mut self, gid: u32) -> Result<(), String> {
            self.step(format!("gid={gid}"), "gid")
        }
        fn set_uid(&mut self, uid: u32) -> Result<(), String> {
            self.step(format!("uid={uid}"), "uid")
        }
        fn regains_root(&mut self) -> bool {
            self.calls.push("regain?".to_owned());
            self.regain
        }
    }

    /// Root drops in the fixed order: groups, group, user, then the check
    /// that root cannot be regained; without `user` the target is
    /// `mosquitto`.
    #[test]
    fn privilege_drop_order() {
        let mut system = Fake::root();
        assert_eq!(
            drop_privileges(&mut system, None),
            Ok(Dropped::To {
                user: "mosquitto".to_owned(),
                uid: 102,
                gid: 105
            })
        );
        assert_eq!(system.calls, ["groups=[]", "gid=105", "uid=102", "regain?"]);

        let mut system = Fake::root();
        assert!(matches!(
            drop_privileges(&mut system, Some("broker")),
            Ok(Dropped::To {
                uid: 990,
                gid: 991,
                ..
            })
        ));
        assert_eq!(system.calls, ["groups=[]", "gid=991", "uid=990", "regain?"]);
    }

    /// Without the `mosquitto` account, root refuses to start: no fallback
    /// to `nobody`, and nothing is changed.
    #[test]
    fn a_missing_mosquitto_account_is_refused() {
        let mut system = Fake::root();
        system.accounts.retain(|(name, _)| *name != "mosquitto");
        system.accounts.push((
            "nobody",
            Account {
                uid: 65534,
                gid: 65534,
            },
        ));
        let refusal = drop_privileges(&mut system, None).unwrap_err();
        assert!(refusal.contains("`mosquitto` does not exist"), "{refusal}");
        assert!(system.calls.is_empty());
        let refusal = drop_privileges(&mut system, Some("absent")).unwrap_err();
        assert!(refusal.contains("`absent`"), "{refusal}");
        assert!(system.calls.is_empty());
    }

    /// A failing step stops the drop there, and a root that can be regained
    /// is refused.
    #[test]
    fn a_partial_drop_is_refused() {
        for (step, calls) in [
            ("groups", &["groups=[]"][..]),
            ("gid", &["groups=[]", "gid=105"][..]),
            ("uid", &["groups=[]", "gid=105", "uid=102"][..]),
        ] {
            let mut system = Fake::root();
            system.fail = Some(step);
            assert!(drop_privileges(&mut system, None).is_err());
            assert_eq!(system.calls, calls);
        }
        let mut system = Fake::root();
        system.regain = true;
        let refusal = drop_privileges(&mut system, None).unwrap_err();
        assert!(refusal.contains("regained"), "{refusal}");
    }

    /// Not started as root, `user` has no effect and no call is made; `user
    /// root` started as root stays root.
    #[test]
    fn not_root_is_a_no_op_and_user_root_stays() {
        let mut system = Fake::root();
        system.euid = 1000;
        assert_eq!(
            drop_privileges(&mut system, Some("broker")),
            Ok(Dropped::NotRoot { uid: 1000 })
        );
        assert!(system.calls.is_empty());
        let mut system = Fake::root();
        assert_eq!(
            drop_privileges(&mut system, Some("root")),
            Ok(Dropped::StayedRoot)
        );
        assert!(system.calls.is_empty());
    }

    /// The real interface, not as root: a no-op (the tests never run as
    /// root, so the root path is exercised only through `Fake`).
    #[test]
    fn the_real_interface_is_a_no_op_for_a_user() {
        if nix::unistd::geteuid().is_root() {
            return;
        }
        assert!(matches!(
            drop_privileges(&mut System, Some("mosquitto")),
            Ok(Dropped::NotRoot { .. })
        ));
    }

    /// A port under 1024 refused for permission names the capability.
    #[test]
    fn a_low_port_refusal_names_the_capability() {
        let denied = std::io::Error::from(std::io::ErrorKind::PermissionDenied);
        assert!(bind_refusal(883, &denied).contains("CAP_NET_BIND_SERVICE"));
        assert!(!bind_refusal(1883, &denied).contains("CAP_NET_BIND_SERVICE"));
    }
}
