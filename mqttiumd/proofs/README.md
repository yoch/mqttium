# What is proved

Each folder here proves some functions of the broker, with
[Kani](https://github.com/model-checking/kani), on the sources of the product and
not on a copy. A proof holds for **every** input within its bound, where a test
holds for the inputs it plays. Each has planted defects, which its assertions must
find. Its `README.md` says what is shown, within which bound, what was read and not
proved, and what is not shown.

**The broker as a whole is not proved.** What calls these functions, the disk, the
network and the libraries are not in these proofs. The protocols between threads and
with the disk are finite models, in [`models/`](../models/README.md); the statements
of MQTT are in the [register](../conformance/SUMMARY.md).

| Subject | Folder | In one line | Bound |
| - | - | - | - |
| Packets received | `wire` | Header, UTF-8, rules of PUBLISH, reader of WebSocket frames | Short packets and texts of 4 bytes |
| | `connect` | A CONNECT is accepted if and only if the standard accepts it, and every field is read as it is | 12 bytes whole; then each field alone, short |
| | `subscribe` | The same for SUBSCRIBE and UNSUBSCRIBE | Filters of 3 bytes |
| | `publish` | The same for PUBLISH, with the topic aliases; the limits come before any copy | Bodies of 5 to 8 bytes |
| | `properties` | Which property in which packet, its value, its duplicates, the length declared | Values of 4 or 5 bytes |
| Packets sent | `encode` | Every packet but PUBLISH is read back by an independent reader | Short lists and texts, and the lengths where the header grows |
| | `publish-sent` | The PUBLISH: its fields, its limits, one buffer or several | Texts of one letter; the lengths alone, all of them |
| Topics and rights | `topics` | Names, filters, shared filters and matching are those of the standard | 8 bytes, 12 for `$share/` |
| | `access-rule` | A line of an `acl_file` never gives what it does not say, nor does a short cut | 4 bytes |
| QoS 1 and 2 | `window` | An identifier that is held is not given again; the phases of QoS 2 | Every identifier; a line of a few messages |
| | `durable-ack` | PUBACK, PUBREC and PUBCOMP come after the answer of the store | One decision, every value |
| | `exchange-in` | Nothing is accepted before its commit, no PUBCOMP leaves before the release, a copy opens nothing | One exchange, any event, every number |
| | `order` | An answer does not overtake that of an earlier message | Three rows |
| | `command` | The phases of a command that waits for the store | Every phase and event |
| Bounds of memory | `credits` | A reservation is counted whole or refused, and given back exactly, once | Every number |
| | `lease-lighten` | An account is charged for the reservations that it holds, and for no other | Three places |
| | `outbox`, `slab`, `flat-map` | The tables of the core lose nothing and hold no more than they may | Three places; 16 for the map |
| Time | `times` | Keep Alive, the grace, the limit of a CONNECT, the numbers written in decimal | Every value |
| Files | `log-frame` | A record of the log is read back as written, and a cut one is not taken for whole | Short records |
| | `checksum` | The CRC-32C by tables is the one of its definition | See its page: one step, and sums of steps |
| | `changes` | A write gives the file the rows that the memory has | One row more, from any state |
| | `recipe`, `recipe-*` | Every stored command is read back as written, part by part ([table](recipe-lists/README.md)) | Texts and lists of 0 to 2 |

`preflight` checks the prover itself: that it still refuses what is false.

```bash
python3 proofs/prove.py topics   # one folder, then its planted defects
```

The versions of the tools are in `TOOLCHAIN`; `tools/install-tools.sh` installs them.
A proof can take several gigabytes of memory: play one at a time.
