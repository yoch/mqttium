# Journal allocations

`tests/journal_allocations.rs` counts the allocations of one connection's
lifecycle records in the event journal, with a counting global allocator.
It lives in this workspace of its own because the allocator needs `unsafe`,
which the product workspace forbids. Run it from this directory:

    cargo test --locked -- --nocapture

The byte parity of the same records is tested in the product workspace
(`crates/mqttiumd/tests/wire/journal_lines.rs`).
