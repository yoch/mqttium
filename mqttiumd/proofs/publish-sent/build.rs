//! Compile unchanged sender code against a bounded observation of the output.
use std::{env, fs, path::PathBuf};
fn between(path: &str, begin: &str, end: &str) -> String {
    println!("cargo:rerun-if-changed={path}");
    let s = fs::read_to_string(path).unwrap();
    assert_eq!(s.matches(begin).count(), 1, "{begin}");
    assert_eq!(s.matches(end).count(), 1, "{end}");
    s[s.find(begin).unwrap()..s.find(end).unwrap()].to_owned()
}
fn main() {
    let path = "../../crates/mqttiumd-contract/src/properties.rs";
    let sizes = between(path, "fn property_bytes(", "impl PublishProperties {");
    let methods = between(
        path,
        "    /// Whether no property is present.",
        "    /// The length of what",
    );
    let code = between(
        "../../crates/mqttiumd-wire/src/codec.rs",
        "pub fn encode_qos0(",
        "#[cfg(test)]\nmod tests {",
    );
    // Compile both size guards, leaving queueing and transport to runtime tests.
    let sink = "../../crates/mqttiumd/src/runtime/sink/emit.rs";
    println!("cargo:rerun-if-changed={sink}");
    let text = fs::read_to_string(sink).unwrap();
    let guards: Vec<_> = text
        .lines()
        .filter_map(|l| l.trim().strip_prefix("Ok(encoded) if "))
        .map(|s| s.split_once(" =>").unwrap().0)
        .collect();
    let [live, delivery] = guards[..] else {
        panic!("expected both outgoing publication guards")
    };
    fs::write(
        PathBuf::from(env::var_os("OUT_DIR").unwrap()).join("guards.rs"),
        format!("fn guards(encoded:Size,peer:Peer)->(bool,bool){{({live},{delivery})}}"),
    )
    .unwrap();
    fs::write(
        PathBuf::from(env::var_os("OUT_DIR").unwrap()).join("sent.rs"),
        format!("{sizes}\nimpl PublishProperties {{\n{methods}\n}}\n{code}"),
    )
    .unwrap();
}
