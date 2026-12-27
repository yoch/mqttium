//! `acl_file` in a configuration (record 0081): the file is read and checked
//! when the configuration is, and belongs to the security scope in force.

use std::path::PathBuf;

use mqttiumd::config::{DirectiveStatus, check_file};

fn dir(name: &str) -> PathBuf {
    let dir =
        std::env::temp_dir().join(format!("mqttiumd-acl-config-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn status_of(
    reports: &[mqttiumd::config::DirectiveReport],
    directive: &str,
) -> (DirectiveStatus, String) {
    let report = reports
        .iter()
        .find(|report| report.directive == directive)
        .expect("the directive is reported");
    (report.status, report.reason.clone())
}

#[test]
fn a_valid_acl_file_is_accepted_in_the_broker_scope() {
    let dir = dir("valid");
    std::fs::write(dir.join("acl"), "user bob\ntopic read home/#\n").unwrap();
    let conf = dir.join("m.conf");
    std::fs::write(
        &conf,
        "listener 21883 127.0.0.1\nallow_anonymous true\nacl_file acl\n",
    )
    .unwrap();
    let (report, parsed) = check_file(&conf).unwrap();
    assert_eq!(
        status_of(&report.reports, "acl_file").0,
        DirectiveStatus::Equivalent
    );
    let parsed = parsed.expect("a valid configuration");
    // A relative path is read from the configuration's directory.
    assert_eq!(
        parsed.listeners[0].security.acl_file.as_deref(),
        Some(dir.join("acl").as_path())
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn an_invalid_acl_file_refuses_the_configuration_with_its_line() {
    let dir = dir("invalid");
    std::fs::write(dir.join("acl"), "user bob\ntopic bogus home/#\n").unwrap();
    let conf = dir.join("m.conf");
    std::fs::write(
        &conf,
        "listener 21883 127.0.0.1\nallow_anonymous true\nacl_file acl\n",
    )
    .unwrap();
    let (report, parsed) = check_file(&conf).unwrap();
    assert!(!report.ok);
    assert!(parsed.is_none());
    let (status, reason) = status_of(&report.reports, "acl_file");
    assert_eq!(status, DirectiveStatus::Blocking);
    assert!(reason.contains("line 2:"), "{reason}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_missing_acl_file_refuses_the_configuration() {
    let dir = dir("missing");
    let conf = dir.join("m.conf");
    std::fs::write(
        &conf,
        "listener 21883 127.0.0.1\nallow_anonymous true\nacl_file nowhere\n",
    )
    .unwrap();
    let (report, _) = check_file(&conf).unwrap();
    assert!(!report.ok);
    assert_eq!(
        status_of(&report.reports, "acl_file").0,
        DirectiveStatus::Blocking
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn an_acl_file_after_a_listener_belongs_to_it_with_per_listener_settings() {
    let dir = dir("per-listener");
    std::fs::write(dir.join("acl"), "topic read #\n").unwrap();
    let conf = dir.join("m.conf");
    std::fs::write(
        &conf,
        "per_listener_settings true\nlistener 21883 127.0.0.1\nallow_anonymous true\nacl_file acl\n",
    )
    .unwrap();
    let (report, parsed) = check_file(&conf).unwrap();
    assert_eq!(
        status_of(&report.reports, "acl_file").0,
        DirectiveStatus::Equivalent
    );
    if let Some(parsed) = parsed {
        assert_eq!(
            parsed.listeners[0].security.acl_file.as_deref(),
            Some(dir.join("acl").as_path())
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}
