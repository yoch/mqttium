# Requested-release mutants (record 0074)

Each patch breaks one rule of the amendment in the pure core; the named
test in `crates/mqttiumd-core/src/owner/release_requested.rs` must fail
with the patch applied and pass without it.

| Mutant | Rule it breaks | Test that detects it |
| - | - | - |
| `reply-room-only` | `inbound_qos2.await_pubrel.pubrel.request`: the recording covers the room for the answer only, a PUBREL short of effect slots or receipts is handed back | `rule_pubrel_request_effect_slots_short` (also `rule_pubrel_request_receipts_short`, `rule_pubrel_request_several_short`) |
| `wake-submits-nothing` | `inbound_qos2.release_requested.wake.submit`: the wake is consumed and the release is never submitted | `rule_pubrel_request_wake_waits_then_submits` (also every test that submits through `wake`) |

From the repository root:

```bash
git apply mqttiumd/tests/mutants/release-requested/<name>.mutant
cargo test -p mqttiumd-core -- owner::release_requested   # from mqttiumd/: must fail
git apply -R mqttiumd/tests/mutants/release-requested/<name>.mutant
```
