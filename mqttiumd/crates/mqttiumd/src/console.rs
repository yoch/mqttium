//! The start-up streams: the readiness line and the start-up report on
//! standard output, the warnings and refusals on standard error. A write
//! that fails (a stream closed, a pipe nobody reads any more) is ignored:
//! there is nowhere to report it, and the run goes on. The journal is
//! where a run is recorded.

use std::io::Write as _;

/// One line on standard output.
pub fn out(line: std::fmt::Arguments<'_>) {
    let mut stdout = std::io::stdout().lock();
    let _ = writeln!(stdout, "{line}");
    let _ = stdout.flush();
}

/// One line on standard error.
pub fn err(line: std::fmt::Arguments<'_>) {
    let _ = writeln!(std::io::stderr().lock(), "{line}");
}
