//! Reading a broker's journal while it runs.

use std::path::Path;

/// The complete lines of the journal file at `path` (empty without a
/// file). The broker appends while a test reads, and a read can return an
/// append that has not finished, a page at a time: what follows the last
/// newline is a record still being written, left for a later read.
pub fn journal_file_text(path: impl AsRef<Path>) -> String {
    let mut bytes = match std::fs::read(path.as_ref()) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(error) => panic!("the journal could not be read: {error}"),
    };
    bytes.truncate(
        bytes
            .iter()
            .rposition(|&b| b == b'\n')
            .map_or(0, |end| end + 1),
    );
    String::from_utf8(bytes).expect("a complete journal line that is not UTF-8")
}
