//! The contract and the core cannot reach the outside world (DEM-003,
//! ADR 0007). Three layers enforce it:
//!
//! 1. `#![no_std]` outside tests: files, sockets, clocks, threads and the
//!    randomly seeded `HashMap` do not exist for these crates. The compiler
//!    enforces it.
//! 2. `#![forbid(unsafe_code)]`: enforced by the compiler.
//! 3. No dependency beyond an explicit list, no build script, no feature.
//!
//! Checked here: that both crates carry the two attributes, and the third
//! layer, through `cargo metadata`. ADR 0007 says what no layer covers.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use serde_json::Value;

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

#[test]
fn pure_crates_are_no_std_and_forbid_unsafe() {
    for (name, _) in ALLOWED_DEPENDENCIES {
        let path = root().join("crates").join(name).join("src/lib.rs");
        let lib = fs::read_to_string(path).expect("lib.rs");
        for attribute in ["#![cfg_attr(not(test), no_std)]", "#![forbid(unsafe_code)]"] {
            assert!(
                lib.lines().any(|line| line == attribute),
                "{name} must carry {attribute}"
            );
        }
    }
}

/// The dependencies each pure crate may have. A proof dependency may be
/// added here by an explicit decision record only (ADR 0007).
const ALLOWED_DEPENDENCIES: [(&str, &[&str]); 2] = [
    ("mqttiumd-contract", &[]),
    ("mqttiumd-core", &["mqttiumd-contract"]),
];

#[test]
fn pure_crates_have_no_unlisted_dependency_build_script_or_feature() {
    let output = Command::new(env!("CARGO"))
        .args([
            "metadata",
            "--format-version",
            "1",
            "--no-deps",
            "--offline",
        ])
        .current_dir(root())
        .output()
        .expect("cargo metadata runs");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let metadata: Value = serde_json::from_slice(&output.stdout).expect("metadata is JSON");
    for (name, allowed) in ALLOWED_DEPENDENCIES {
        let package = metadata["packages"]
            .as_array()
            .expect("packages")
            .iter()
            .find(|package| package["name"] == name)
            .unwrap_or_else(|| panic!("{name} is not in the workspace"));
        let dependencies: Vec<&str> = package["dependencies"]
            .as_array()
            .expect("dependencies")
            .iter()
            .map(|dependency| dependency["name"].as_str().expect("name"))
            .collect();
        assert_eq!(dependencies, allowed, "{name}: dependencies");
        let features = package["features"].as_object().expect("features");
        assert!(features.is_empty(), "{name}: features {features:?}");
        for target in package["targets"].as_array().expect("targets") {
            let kinds = target["kind"].as_array().expect("kind");
            assert!(
                !kinds
                    .iter()
                    .any(|kind| kind == "custom-build" || kind == "proc-macro"),
                "{name}: target {kinds:?}"
            );
        }
    }
}
