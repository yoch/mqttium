# Requested-release mutants (record 0074)

Each patch breaks one rule of the amendment in the pure core; the named
test in `crates/mqttiumd-core/src/owner/release_requested.rs`,
`release_wake.rs` or `registry_guards.rs` must fail
with the patch applied and pass without it.

| Mutant | Rule it breaks | Test that detects it |
| - | - | - |
| `reply-room-only` | `inbound_qos2.await_pubrel.pubrel.request`: the recording covers the room for the answer only, a PUBREL short of effect slots or receipts is handed back | `rule_pubrel_request_effect_slots_short` (also `rule_pubrel_request_receipts_short`, `rule_pubrel_request_several_short`) |
| `wake-submits-nothing` | `inbound_qos2.release_requested.wake.submit`: the wake is consumed and the release is never submitted | `rule_pubrel_request_wake_waits_then_submits` (also every test that submits through `wake`) |
| `held-answer-beyond-box` | `inbound_qos2.release_requested.wake.submit` in the smallest box receipts allow: a held answer is planned beside the release whatever the box can ever hold, and the wake waits for ever | `a_four_slot_box_submits_the_release_of_a_held_repeat_and_the_answers_follow` |
| `requested-before-fenced` | `release_continuation.outstanding.continuation.fenced_retry`: the shared continuation serves a requested release before a known fenced one awaiting its retry | `a_fenced_retry_takes_precedence_over_a_requested_release` |
| `wake-ends-with-an-exchange` | `release_continuation.outstanding.continuation.requested` and `inbound_qos2.absent.wake.unreachable`: the wake is taken as addressed to one exchange and ends with its session, leaving the surviving request unserved | `a_shared_wake_submits_a_surviving_request_after_another_one_ended` |
| `publish-guard-skipped` | `inbound_qos2.*.publish.held`, the guard every PUBLISH meets first: a PUBLISH no longer waits behind a pending control result | `a_publish_of_a_requested_identifier_waits_behind_a_pending_control_then_closes` (also `a_publish_waits_behind_a_pending_control_in_every_state_then_a_repeat_is_absorbed`) |
| `history-not-judged` | `inbound_qos2.release_requested.admission_result.contradiction`: a late result of another terminal class than its operation's retained history is absorbed | `a_late_admission_result_is_judged_against_the_history_it_names` |
| `repeat-closes` | `inbound_qos2.release_requested.pubrel.repeat` (an empty effect set): a repeated PUBREL closes the connection | `rule_pubrel_request_repeated` |
| `pending-admission-repeat-ungated` | `inbound_qos2.admission_pending.publish.held`: a PUBLISH repeating an admission still pending passes the guard every PUBLISH meets and is absorbed behind a pending control result | `a_publish_waits_behind_a_pending_control_in_every_state_then_a_repeat_is_absorbed` (`publish-guard-skipped` breaks the guard in every state: the same test fails at the first state, Absent) |

From the repository root:

```bash
git apply mqttiumd/tests/mutants/release-requested/<name>.mutant
cargo test -p mqttiumd-core -- owner::release_requested owner::release_wake owner::registry_guards   # from mqttiumd/: must fail
git apply -R mqttiumd/tests/mutants/release-requested/<name>.mutant
```
