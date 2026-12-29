# mqttiumd

`mqttiumd` is the working name of a standalone MQTT broker in Rust,
associated with MQTTium. Its central contract: in Durable mode, a positive
acknowledgement becomes eligible only after every responsibility it stands
for is durably committed.

**Status: an MQTT 3.1.1 and 5 broker, before its first release.** It starts
from an ordinary `mosquitto.conf`, on plain TCP, TLS and WebSocket, with QoS
0, 1 and 2, retained messages, Message Expiry and Wills. The core is a pure
state machine: the laboratory plays it against a deterministic store and
against the store of the product, with real process kills, and an oracle in Python reads the
results. What it accepts and refuses is in the
[product guide](docs/product-tcp.md), what is not done yet in
[the open conditions](docs/reception/open-conditions.md). It makes no claim of
complete MQTT conformance or of performance.

## Quick start

From this directory, with the toolchain `rust-toolchain.toml` pins:

```bash
cargo build -p mqttiumd --profile dist --locked
./target/dist/mqttiumd check-config /etc/mosquitto/mosquitto.conf
./target/dist/mqttiumd -c /etc/mosquitto/mosquitto.conf
```

`check-config` classifies every directive and names what refuses the start.
What the broker reads of the file, how it differs from Mosquitto 2.1.4 and
what it refuses are in the [migration guide](docs/migration-from-mosquitto.md);
the protocol profile, the command-line options and the bounds are in the
[product guide](docs/product-tcp.md).

## Runtime since record 0044

The product executable no longer sleeps a millisecond in every loop. Each connection is one
non-blocking task on a small pool of `mio` reactor threads, the core and
the store worker wait for a signal (three 100 ms rescans remain: pending
work, Wills, message expiry), and the store commits the commands
waiting in its lane as one write of its log
([0044](docs/decisions/0044-reactor-runtime-and-evidence-tiers.md),
[0045](docs/decisions/0045-group-commit.md),
[0046](docs/decisions/0046-input-backpressure.md)). The connection limit
is an option (`--max-connections`), and input pressure slows a
peer instead of disconnecting it. The first measurements on that runtime
are in [report 0027](docs/reports/0027-reactor-runtime-load.md); the
storage engine has changed since.
[Report 0028](docs/reports/0028-input-pressure-reconciliation.md) accounts
for every publication offered beyond what the store commits (submitted,
refused, acknowledged, delivered) and for the return to a nominal load.

What the broker accepts of MQTT is still the bounded profile described in
[the product guide](docs/product-tcp.md). The gap to the pinned Mosquitto
is listed scenario by scenario in `tests/compat/` and statement by
statement in `conformance/`. The receptions of the first preview are in the
history ([report 0026](docs/reports/0026-frozen-receptions.md)).

## What exists

| Path | Content |
| - | - |
| `docs/spec/fr/` | The four specification chapters, archived verbatim in French with their digests |
| `docs/decisions/` | Decisions and proposed amendments to the specification |
| `crates/mqttiumd-contract/` | Identities, bounded quantities, the four store outcomes, the step interface, effect ownership, frozen recipes |
| `crates/mqttiumd-core/` | Pure prepared/applied transitions, bounded effects, recovery and incoming exchange state |
| `crates/mqttiumd-store-api/`, `crates/mqttiumd-store-sqlite/` | Contract of the store; the SQLite file, its format and its typed bounded readers |
| `crates/mqttiumd-checksum/` | The CRC-32C of what the store writes, by the processor's instruction where it has one: the one line of `unsafe` of the broker |
| `crates/mqttiumd-store-volatile/` | The one storage engine: the state in memory, alone or behind its log |
| `crates/mqttiumd/` | Product TCP executable, bounded socket adapters and exclusive store worker |
| `crates/mqttiumd-lab/` | Deterministic store, adapters, child supervisor, campaign runner and format reader |
| `tests/oracle/` | Independent Python semantic reader, assertions and campaign qualification |
| `tools/build_corpus.py` | Rebuilds the derived contract files: the requirement register and the examples |
| `tools/check_schemas.py` | A second, independent reader of the schemas, with pinned versions |
| `tools/install-tools.sh` | Installs the proof, model and fuzzing tools at pinned versions |
| `docs/reception/open-conditions.md` | What is deliberately not done yet, and which lot closes it |
| `docs/missions/` | What each lot set out to deliver, kept as history |
| `contracts/schema/v1/` | JSON Schema 2020-12 files of every v1 format |
| `contracts/v1/` | Catalogues, requirement register, seed transition registry |
| `contracts/examples/v1/` | Valid and invalid examples with the reason each invalid one must be refused for |
| `tests/scenarios/p1/`, `tests/fixtures/p1/` | Scenario P1-02 and its fixture |

## Commands

Run from this directory. The toolchain is pinned by `rust-toolchain.toml`.

```bash
cargo fmt --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo run -q -p mqttiumd-lab -- validate --contracts contracts/v1 --scenario tests/scenarios/p1/P1-02.json
cargo run -q -p mqttiumd-lab -- manifest
```

```bash
python tools/build_corpus.py --check
python -m pip install -r tools/requirements.txt
python tools/check_schemas.py
```

`validate` prints the digest that identifies the contracts by exact content,
and exits 0 when every document is accepted and 2 otherwise. It checks the
document; only the oracle's `recompute` checks assertions and qualification
conditions again. `run` produces evidence, never a verdict. `replay` keeps
the backend, process mode and reconstruction scope of its campaign.

```bash
tools/run_read_failure_reception.sh /tmp/read-failures
tools/run_transactional_reception.sh /tmp/transaction-points 1
```

The first command receives typed read/control failures; an interrupted
business exchange remains INCONCLUSIVE or FAIL. The second requires fresh
qualifying K1/K2b/K3 campaigns, recomputation and matching second builds.

## Reading order

1. `docs/spec/README.md` for the chapters and the precedence between them.
2. `docs/decisions/README.md` for what was decided and what is proposed.
3. `contracts/README.md` for the formats and the example corpus.
4. `docs/reception/open-conditions.md` for what later lots must close.
5. `AGENTS.md` before changing anything.
