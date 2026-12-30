# Open conditions

What this version leaves open, on purpose or not, and what its evidence does not
cover. What it does not offer beside Mosquitto is in the
[migration guide](../migration-from-mosquitto.md#gaps). A change that closes a
condition removes it here.

## What the evidence does not cover

| Open | What there is |
| - | - |
| **Power cuts are simulated only.** No test cut the power of a machine | The tests take away from the files what was not synchronised, record by record, and start again; processes are killed for real |
| **The broker as a whole is not proved** | The parts that are proved, and the bound of each proof, are in [`proofs/`](../../proofs/README.md). The protocols between threads and with the disk are finite models in [`models/`](../../models/README.md), which prove nothing of the Rust code. The table of what each safety property rests on is in both |
| **Some statements of MQTT have partial evidence.** Most of them say what a server never does, order messages between many clients, or put a bound that this broker refuses before it is reached | The [register](../../conformance/SUMMARY.md) counts them and says, for each, what is missing |
| **No person has compared each claim of the register with its statement** | Each was read again by a reader that had not written it, and has a planted defect that its test finds |
| **ARM in 32 bits was not tried**, nor macOS and Windows | The tests pass on x86-64, on ARM64, and on x86 in 32 bits. A program of 32 bits reads the clock until January 2038 |
| **The turn of the default serving mode has no model.** The mode of one thread (`io=single-owner`) reads, decides and writes in one loop | Its sleep and its wake are explored by Loom (`crates/mqttiumd/src/wake.rs`); the loop has the tests of the whole broker, which play it |
| **The decoder of packets has no fuzzer guided by coverage** | Generated inputs with a fixed seed (`crates/mqttiumd-wire/tests/codec_properties.rs`), and proofs of each kind of packet within their bounds |

## What the broker does not do

| Open | What happens |
| - | - |
| **A store is not converted.** One made by a version with another format is refused | The start says so and changes nothing. Before 1.0.0 a version may change the format; its [page](../../CHANGELOG.md) says it |
| **An altered topic, property, session or subscription is not detected** when the page that holds it stays valid | The content of each message has its own check, [read each time](../product-tcp.md#a-damaged-store) |
| **A CONNECT that takes the place of a living connection has no time kept for the store.** Its limit of time runs while the old connection ends. With `mqttiumd_connect_timeout` of 2 seconds or less it can end before the takeover does | The client is closed without a CONNACK and tries again. The start warns of such a setting |
| **A disk that does not answer can outlast the stop** | The broker says that its stop is not complete; the end of the process gives everything back. What was acknowledged is on the disk |
| **A message at QoS 0 for very many receivers is one step.** The others wait while it is handed out | About a second for 100,000 receivers on a small machine. The other qualities of service go by shares |
| **A big store starts slowly from a cold disk** | The start asks the service manager for more time while it reads |

## The laboratory

The laboratory plays the core against its stores and an oracle judges what it
did. It is a tool of the development; nothing of it is in the packages.

| Open | What there is |
| - | - |
| **`validate` does not judge.** It checks that a result is complete and agrees with the files it names, not that its assertions are true, nor that the conditions of a qualifying run still hold | `recompute`, of the oracle, does both |
| **A manifest does not prove that a binary comes from the checkout beside it** | `run --rebuild` packs the sources, builds the binary from them alone, and plays the campaign with it |
| **An answer late by many resolutions, in a steady regime, is not played** | One such answer is (`tests/scenarios/audit/F3-steady-lag.json`), and the core keeps landmarks for the others |
