# 0007 — How the purity of the core is enforced

Status: **Accepted with amendments** (14 November 2026, review of PR yoch/mqttium#647).
Applied in lot L0. Completes DEM-003.

Amended 22 December 2026, by the project owner (the rules on the tokens of the
sources are removed; the compiler and the list of dependencies remain).

## Context

DEM-003 forbids the core network, disk, system clock, ambient randomness
and async runtime, through "a verification of dependencies and APIs", and
mentions `no_std + alloc` as an optional strengthening. A list of forbidden
APIs is never complete. The default `HashMap` seeds its hasher from the
operating system, so its iteration order is ambient randomness, which
DEM-013 excludes from replay.

## Decision

`mqttiumd-contract` and `mqttiumd-core` are `no_std + alloc`. Three layers
enforce the boundary; each covers what the others do not.

| Layer | Enforced by | Guarantees |
| - | - | - |
| `#![no_std]` outside tests | The compiler; that both crates carry it, `tests/boundary.rs` | No file, socket, clock, thread or randomly seeded `HashMap` |
| `#![forbid(unsafe_code)]` | The compiler; that both crates carry it, `tests/boundary.rs` | No `unsafe` in these crates |
| Dependencies | `cargo metadata`, in `tests/boundary.rs` | Only the listed dependencies; no build script; no feature |

Encoding is written by hand in these crates: canonical bytes for recipes,
eight big-endian bytes for identities. No serialization framework enters
them.

### What no layer covers

- What a macro reads while the crate is compiled (`include_bytes!`, `env!`): a
  review must refuse it.
- `--cfg` flags passed from outside the sources: the run manifest records the
  flags the binary was built with.
- Global state in a `static`. Nothing in these crates uses one today; a review
  must refuse it.

### Proof dependencies

A dependency needed by a proof tool may be admitted by an explicit decision
record that names it and its scope. It is then added to the allow-list of
`tests/boundary.rs`. DEM-021 allows discarding an unsuitable tool with
justification; Kani needs only `cfg(kani)`.

## Consequences

Files, sockets, clocks, threads and `HashMap` are unavailable by
construction rather than by lint. JSON lives in `mqttiumd-lab`.
