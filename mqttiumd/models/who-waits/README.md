# Who waits for whom in the store

`MWhoWaits` models the order between the session commands (a client that comes,
leaves or is replaced) and the rest: messages, SUBSCRIBE, UNSUBSCRIBE and Wills.
The two kinds go to the store by two lanes, and one commit takes both.

A message names its receivers and the revision of the subscriptions when the
owner plans it. The store refuses it if one of them has changed since. So a
message may not cross a command that changes the subscriptions. The other
session commands change nothing for it: a client that connects under a flood of
messages waits for none of them, and none waits for it.

## The rule

**For its own client**, a command waits only for what it could spoil:

| Command | Waits for |
| - | - |
| The end of a session, or its replacement by a clean start | The last answer to its SUBSCRIBE and its PUBREL; the first answer to its messages |
| A detach, a resume | No answer: the session stays. The broker waits for the last answer to its PUBREL here too, which the model shows not to be needed |
| Any connection | The Will that the client left |

**For the other clients**, only the changes of the subscriptions count:
SUBSCRIBE, UNSUBSCRIBE, and the end or the replacement of a session that has
some.

- A message or a Will waits for the last answer to each change.
- A change waits for the last answer to the one before, whoever sent it. After
  an answer "unknown" to a SUBSCRIBE, the revision that the end of another
  session brings would hide the one of the SUBSCRIBE
  (`mut-an-end-after-the-first-answer-to-a-change`). The end of a session with
  subscriptions waits for the first answer to each message too.
- What waits when a change is answered goes before the next change. Without this
  turn, one change after the other holds the messages for ever.

The rest follows from three details:

- **A deadline that passes is no answer.** The command may still be in its lane.
- **The owner keeps the revision that a session command answers only if the
  command removed subscriptions.** Otherwise the revision may be that of a
  SUBSCRIBE whose own answer is still to come, and the owner then takes that
  answer for a contradiction.
- **A retained message that goes again gives way to the Will** that its client
  left after it: the Will is the last value of the topic.

## What the end of a session waits for, and why

- **Its SUBSCRIBE, to the last answer.** The first may be "unknown". The owner
  then takes the session for one without subscriptions, and its end removes one
  that the owner does not know of.
- **Its messages, to the first answer only.** After it the message has run or
  will never run, and the store knows which.

A retained message at QoS 0 that was fenced goes again under the same session,
and not beside the end of it (`mut-a-retained-message-after-its-session`). If
its client has left, the message is lost: nothing acknowledges it at QoS 0, and
the end of the session does not wait for that. For the same reason a fenced
message is no message without an answer. An end that waited for one would wait
for ever, because the message waits for the end
(`mut-a-fenced-message-holds-the-end`).

A detach and a resume need none of this: the session stays. The Will of the
client does not pass a message that it sent before, because the Will goes behind
it in the same lane (`repaired-a-will-and-a-message`,
`mut-a-will-on-the-reserved-lane`). That an answer does not reach the wrong
connection is another rule, in `models/answer-connection/`.

## Properties

| Property | Meaning |
| - | - |
| `NoHealthyRefusal` | The store refuses no message, PUBREL or SUBSCRIBE of a client that did nothing wrong. |
| `NoLifecycleRefusal` | It refuses no session command. |
| `NoWillRefusal`, `WillBeforeOpen` | It refuses no Will, and a client comes back only once its Will is published. |
| `PubrelBeforeEnd` | A session ends only once the PUBREL that its client sent is stored. |
| `NoContradiction` | The revision in an answer is the one that the owner expects. The broker stops otherwise. |
| `NoGhostRoute` | No subscription stays in the owner after its session. |
| `WillIsTheLastValue` | No message of a client runs after the Will that it left behind them, not even a retained one that was fenced and goes again. |
| `OwnerKnowsTheStore` | With nothing in flight, the owner and the store agree. |
| `EveryoneServed` | A client that comes or leaves, a message and a Will that wait are served, while the others never stop. |

`EveryoneServed` leans on weak fairness only. Its configurations have one client
that sends messages without a pause, and a commit waits there for the answers of
the last one: the safety configurations have the two side by side.

## Correspondence

| Model action | In the broker | Replay |
| - | - | - |
| `PubArrives`, `ClientWants` | None: the clients. | none |
| `PlanOpen`, `PlanCleanStart` | `Owner::plan_session_open` | `a_client_comes_and_one_leaves_beside_a_message_and_a_subscription`, `clients_that_start_anew_go_together` |
| `PlanEnd`, `PlanDetach` | `Owner::plan_session_end`, `Owner::plan_session_will_end`, `Owner::plan_session_detach` | `an_end_waits_for_the_first_answer_to_the_messages_of_its_client`, `an_end_waits_for_the_last_answer_to_the_subscription_of_its_client`, `a_session_that_is_resumed_keeps_its_subscriptions_for_its_end` |
| `PlanSub` | `Owner::plan_pubsub_packet` | `an_end_with_subscriptions_and_what_names_the_routes_exclude_each_other` |
| `PlanPub`, `PlanPubrel` | `Owner::plan_packet` | `an_end_that_waits_holds_nothing_else`, `an_end_with_subscriptions_waits_for_a_message_and_holds_the_next` |
| `PlanRet`, `PlanRetAgain` | `Owner::plan_pubsub_packet`, `Owner::plan_fenced_retained_reissue` | `a_fenced_retained_message_an_ending_session_and_an_unsubscribe_are_all_served`, `a_fenced_retained_message_does_not_go_beside_the_end_of_its_session` |
| `PlanWill` | `Owner::plan_will_page` | `a_subscription_during_the_read_of_a_will_refuses_neither_the_will_nor_its_client`, `a_will_goes_behind_the_publications_before_it` |
| `SendHeld` | `Sink::offer`: a change that waits for the first answers | `an_end_that_waits_holds_nothing_else`, `an_end_with_subscriptions_goes_while_clients_subscribe_and_connect`, `an_end_with_subscriptions_goes_while_the_store_is_full_and_clients_connect` |
| `Ask` | The deadline of a command, and the question that follows (`ResolveAndFence`) | `the_deadline_of_an_end_that_waits_does_not_run`, `an_end_waits_for_the_first_answer_to_the_messages_of_its_client` |
| `WriterCommit` | One group of `WriterLoop::turn`, or a group whose answers are lost, or that is undone | `the_session_commands_and_the_ordinary_ones_are_in_one_commit` |
| `TakeAnyAnswer` | `Owner::apply_session` and the answers of the other lane | `an_end_without_subscriptions_does_not_move_the_revision_of_the_routes`, `a_client_goes_past_an_end_that_waits_for_a_subscription` |
| `Over` | None: the end of the run. | none |

## What the model leaves out

- **One client comes and goes.** Several at a time, of which some are replaced,
  is `models/lifecycle-batch/`.
- **One SUBSCRIBE at a time.** The client that comes and goes may have a
  subscription while another one changes its own.
- **A message at QoS 1 or 2 after its first answer.** It holds nobody any more,
  and the model forgets it.
- **The order inside a lane.** A command that was sent keeps its place, so a
  Will stays behind the messages that its client sent before.
- **How often an outcome is unknown.** Once in a run at most in seven of the
  repaired configurations. Twice for the messages of the client itself, the
  retained message, the PUBREL and the two ends with a subscription beside a
  SUBSCRIBE.
- **How many commands a commit takes.** Two here, with every split between the
  lanes; 64 in the broker.
- **A command that finds no place**, in a lane or among the sessions.
- **The liveness while an outcome stays unknown.** An operator sees it, and the
  commands that wait for its last answer wait as long.
