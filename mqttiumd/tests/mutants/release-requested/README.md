# Requested-release mutants (record 0074)

Each patch breaks one rule of the amendment in the pure core; the named
test in `crates/mqttiumd-core/src/owner/release_requested.rs`,
`release_wake.rs`, `registry_guards.rs` or `registry_fidelity.rs` must fail
with the patch applied and pass without it.

| Mutant | Rule it breaks | Test that detects it |
| - | - | - |
| `reply-room-only` | `inbound_qos2.await_pubrel.pubrel.request`: the recording covers the room for the answer only, a PUBREL short of effect slots or receipts is handed back | `rule_pubrel_request_effect_slots_short` (also `rule_pubrel_request_receipts_short`, `rule_pubrel_request_several_short`) |
| `wake-submits-nothing` | `inbound_qos2.release_requested.wake.submit`: the wake is consumed and the release is never submitted | `rule_pubrel_request_wake_waits_then_submits` (also every test that submits through `wake`) |
| `held-answer-beyond-box` | `inbound_qos2.release_requested.wake.submit` in the smallest box receipts allow: a held answer is planned beside the release whatever the box can ever hold, and the wake waits for ever | `a_four_slot_box_submits_the_release_of_a_held_repeat_and_the_answers_follow` |
| `requested-before-fenced` | `release_continuation.outstanding.continuation.fenced_retry`: the shared continuation serves a requested release before a known fenced one awaiting its retry | `a_fenced_retry_takes_precedence_over_a_requested_release` |
| `wake-ends-with-an-exchange` | `release_continuation.outstanding.continuation.requested` and `inbound_qos2.absent.wake.unreachable`: the wake is taken as addressed to one exchange and ends with its session, leaving the surviving request unserved | `a_shared_wake_submits_a_surviving_request_after_another_one_ended` |
| `publish-guard-skipped` | `inbound_qos2.*.publish.held`, the guard a PUBLISH for the store meets first: it no longer waits behind a pending control result | `a_publish_of_a_requested_identifier_waits_behind_a_pending_control_then_closes` (also `a_publish_waits_behind_a_pending_control_in_every_state_then_a_repeat_is_absorbed`) |
| `history-not-judged` | `inbound_qos2.{await_pubrel,release_requested,release_pending}.admission_result.contradiction` and `.release_result.contradiction`: a late result of another terminal class than its operation's retained history is absorbed | `a_late_admission_result_is_judged_against_the_history_it_names` (also `a_late_refusal_of_a_committed_release_still_retained_is_a_fault`, `a_late_refusal_of_the_admission_on_a_resolution_no_longer_retained_is_absorbed`) |
| `repeat-closes` | `inbound_qos2.release_requested.pubrel.repeat` (an empty effect set): a repeated PUBREL closes the connection | `rule_pubrel_request_repeated` |
| `pending-admission-repeat-ungated` | `inbound_qos2.admission_pending.publish.held`: a PUBLISH repeating an admission still pending passes the guard a PUBLISH for the store meets and is absorbed behind a pending control result | `a_publish_waits_behind_a_pending_control_in_every_state_then_a_repeat_is_absorbed` (`publish-guard-skipped` breaks the guard in every state: the same test fails at the first state, Absent) |
| `late-answer-uncorrelated-judged` | `inbound_qos2.{await_pubrel,release_requested,release_pending}.admission_result.unanswered` and `.release_result.unanswered`: a late result is judged against the history of its operation whatever effect it answers | `a_late_refusal_of_the_admission_on_a_resolution_no_longer_retained_is_absorbed` (also `a_late_refusal_of_a_committed_release_still_retained_is_a_fault`) |
| `in-flight-answer-uncorrelated-applied` | `inbound_qos2.release_pending.release_result.unanswered` for the release the exchange waits for: an answer to a resolution no longer retained is applied | `the_release_waited_for_is_judged_by_the_effect_it_answers_then_by_its_facts` |
| `released-history-not-judged` | `inbound_qos2.{await_pubrel,release_requested,release_pending}.release_result.contradiction`: a late result of a committed release is absorbed, as if every stale release result were | `a_late_refusal_of_a_committed_release_still_retained_is_a_fault` |
| `collision-behind-gate` | `inbound_qos2.absent.publish.collision`: the guard a PUBLISH for the store meets is examined before the identifier collision, and a PUBLISH of the identifier of a pending SUBSCRIBE is handed back instead of closing the connection | `a_publish_of_the_identifier_of_a_pending_subscribe_closes_before_the_gate` |
| `fenced-refusal-rearmed` | `inbound_qos2.release_pending.release_result.retained`: a fenced refusal repeated on a release that retains its first one until reissue arms a second deadline, and the original one goes stale | `a_second_fenced_refusal_of_a_release_arms_no_second_deadline` |
| `repeat-answer-overtakes` | `inbound_qos2.await_pubrel.publish.replay_held`: a PUBREC sent again leaves past an unanswered earlier publication of its connection instead of being held for reception order | `a_repeated_pubrec_behind_an_unanswered_publication_is_held_not_emitted` |
| `repeat-releases-no-held-answer` | `inbound_qos2.admission_pending.publish.repeat_on_live_connection` and `.replay_after_reconnect`: the repeat of a pending admission no longer releases, beside its row, another exchange's eligible held answer | `a_repeat_of_a_pending_admission_releases_another_exchanges_held_answer` |
| `held-answer-dropped-without-room` | `inbound_qos2.admission_pending.publish.defer`: a repeat short of room for the held answer it would release is absorbed instead of handed back | `a_repeat_of_a_pending_admission_releases_another_exchanges_held_answer` |

From the repository root:

```bash
git apply mqttiumd/tests/mutants/release-requested/<name>.mutant
cargo test -p mqttiumd-core -- owner::release_requested owner::release_wake owner::registry_guards owner::registry_fidelity   # from mqttiumd/: must fail
git apply -R mqttiumd/tests/mutants/release-requested/<name>.mutant
```
