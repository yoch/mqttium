# Proofs of mqttiumd

Each proof here is bounded model checking, with Kani (CBMC), of named
production functions built from the product's sources, under the bounds,
stubs and assumptions its pin and its README state; it shows nothing
outside them. A proof crate depends on the production crates by path; the
workspace is analysed under the compiler that Kani brings
(`proofs/TOOLCHAIN`), and the result is claimable only for that compiler's
target, `x86_64-unknown-linux-gnu`.

## Targets

| Target | Production function | Pin |
| - | - | - |
| `command` | `mqttiumd_core::command::CommandPhase::on` (`command/README.md`) | `pins/command.json` |
| `credits` | `mqttiumd_core::credits::release_if_current`, the pilot (`credits/PROOF.md`) | `pins/credits.json` |
| `lease-lighten` | `mqttiumd_core::leases::LeaseTable::lighten` (`lease-lighten/README.md`) | `pins/lease-lighten.json` |

## The shared runner

`run_proofs.py` runs a target against its pin, keeps the
transcript of each command and writes a result manifest; `collect` judges
the transcripts of every target again, at one revision; `selftest.py`
breaks each claim once and expects its refusal. The steps, the exit codes
and what each refuses are in the docstrings of the two scripts. A pin
binds a proof to the code it read: its packages, harnesses, named witnesses
and checks, the regions of each function, the mutants with the checks each
must fail, the model links and the digest of every input. After a change of
one of them, `record` runs the harnesses and the coverage again and, when
they pass, rewrites the digests. A result is never tracked.

The inputs of a pin are the files in which the proof reached a region, the
manifests, the crates' roots and the tools, not every module of the crates
it builds: a change to a module that the proof does not reach leaves the
pin valid.

The pilot's own scripts under `credits/` stay its reference. The runner
reproduces it as a known answer: the digests it computes, with a lexer of
Rust rather than the pilot's column-one slicing, must equal
`credits/BODY.sha256` byte for byte, and its harnesses and cover counts
`credits/harnesses.txt`. The pilot's mutants, its allocation test and its
check of `unsafe` run under its own scripts only.

## Measured cost

On a Raspberry Pi 5 (aarch64, 4 cores, 16 GB), Kani 0.68.0, each target run
alone (`run TARGET --coverage --mutants`) from an empty build directory:
the clean run therefore includes Kani's build of the production crates.
Peak memory is the largest resident process of the step's tree.

| Target | Clean run | Coverage run | Mutants | Whole run |
| - | - | - | - | - |
| `command` | 10.6 s, 308 MiB | 11.5 s, 311 MiB | 19 in 95.2 s (4 to 10 s each), 308 MiB | 117 s |
| `credits` | 16.6 s, 184 MiB | 40.0 s, 577 MiB | none under this runner | 57 s |
| `lease-lighten` | 33.2 s, 797 MiB | 73.9 s, 2.18 GiB | 1 in 36.8 s, 798 MiB | 144 s |

On the hosted `ubuntu-24.04` runner, with the preflight, the whole run took
88 s for `command`, 35 s for `credits` and 107 s for `lease-lighten`, and
installing the tools about 25 s more. These figures are of one run each.

## Reaching the executable crate

A proof crate that depends on `crates/mqttiumd` by path builds and links
under Kani: the whole dependency tree, `ring` and the SQLite library
included, took 93 s from an empty build directory on the machine above, and
a harness of the public `mqttiumd::codec::header` over at most five bytes
was verified in 1.8 s, 626 MiB at peak. The constructs Kani does not
support in that tree were not reached. A private module of that crate
cannot be reached this way: naming `mqttiumd::receiving` fails with
`E0603: module receiving is private`, and the crate admits no `cfg(kani)`
(its `unexpected_cfgs` list names `loom` only). A function of the
executable crate is therefore proved from its public API, or after it moves
to a pure crate that may carry a `cfg(kani)` bridge (ADR 0007).
