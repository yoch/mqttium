//! Compile the decoder verbatim against small storage and property models.
//! Source boundaries must be unique. Mutants edit the source before this runs.
use std::{env, fs, path::PathBuf};

fn main() {
    let path = "../../crates/mqttiumd-wire/src/codec.rs";
    println!("cargo:rerun-if-changed={path}");
    let text = fs::read_to_string(path).unwrap();
    let mut out = String::new();
    for (begin, end) in [
        ("pub struct Error {", "impl Error {"),
        ("const fn malformed(", "/// Inspect at most five bytes."),
        ("struct Cursor<'a> {", "#[inline]\npub fn utf8("),
        ("fn topic_refused(", "/// Validates a topic filter,"),
        ("fn identifier(", "fn versioned_properties"),
        ("fn publish_topic(", "fn pubrel("),
        (
            "fn frame_admitted(",
            "/// Whether a complete packet decodes,",
        ),
    ] {
        assert_eq!(text.matches(begin).count(), 1, "{begin}");
        assert_eq!(text.matches(end).count(), 1, "{end}");
        let range = text.find(begin).unwrap()..text.find(end).unwrap();
        out.push_str(&text[range]);
    }
    fs::write(
        PathBuf::from(env::var_os("OUT_DIR").unwrap()).join("received.rs"),
        out,
    )
    .unwrap();
}
