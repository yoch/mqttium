# Which session command starts next

`MLifecycleGate` models the queue of the session commands: clients that
connect, clients that leave, sessions that expire. It asks one question: can
one of them, or a message, wait without end?

`models/lifecycle-batch/` models what a group of these commands does in the
store. Its runs are finite, so a wait without end is not in them. Here the same
few clients come again and again, and a packet always waits for a place in the
store.

## The rule

Only one kind of command changes what a message leans on: the end of a session
**with subscriptions**. Every other command is neutral: a client that connects,
one that detaches, the end of a session without subscriptions.

1. **A neutral command starts at once**, if it has a place and the class that
   leads is its own. It waits for no message and holds none. One wait stays as
   it is today: while an expiry is live and the background leads, an opening
   waits for the end of that set.
2. **A command that changes routes starts when none that started before it is
   live**, and no subscription change is with the store. Several may start
   together. It does not ask that the lifecycle is empty: with neutral commands
   coming without a pause, it never is.
3. **A packet that waits is tried again on the same condition.**
4. **What waits goes first.** Nothing starts before the packets that wait were
   tried: at each answer of the store they come before the next choice. A
   SUBSCRIBE gives way until a command that changes routes has started. A
   fenced end that is issued again, and refused, stays at the head of the line.
5. **A command that its gate holds is not ready.** It waits for the end of
   another one and holds nobody: the others go past it.
6. **The class that leads leaves one of the places for ends to the other**, if
   an end waits there, and takes it only if the other did not. A command that
   changes routes gets few occasions beside SUBSCRIBEs, and one class must not
   take them all.
7. **After a group that was not committed, the writer presents both parts again,
   each alone, in the same turn**: the session commands, then the messages. One
   message that is too big for the disk then holds no session command.

## Properties

| Property | Meaning |
| - | - |
| `EveryCommandIsDone` | Every command that waits is done, although others never stop coming. |
| `PacketsGoOn` | Messages, or subscription changes, never stop for good. |
| `WaitsWithinTheBound` | The command of one client waits for a bounded number of commits. |
| `NoPacketBesideAChange` | No packet is with the store beside a command that changes routes. |
| `WithinThePlaces` | The places are respected. |
| `AnOpeningPassesAnEnd` | An opening starts beside live commands if it finds a place, whatever they wait for, unless the background leads or is ready. |

The liveness properties lean on weak fairness only, and none is asked of the
clients.

## What each planted defect shows

| Defect | What happens |
| - | - |
| `gate-asks-for-an-empty-lifecycle` | Clients that connect in turn keep the lifecycle from being empty: an end with subscriptions never starts. |
| `packet-asks-for-an-empty-lifecycle` | The same, for the messages: none is tried again. |
| `held-command-is-ready` | An expiry that waits for the end of another command keeps the openings out. |
| `tried-first-on-an-empty-lifecycle-only` | A message waits for the end of a session with subscriptions, beside an opening. At the answer another such end starts before the message is tried, each time. |
| `expiries-take-every-place` | Openings use the turn of their class while a SUBSCRIBE is with the store. The next one gives way when the expiries lead, and they take every place: the end of a session never starts. |
| `fenced-end-goes-behind` | A fenced end that is refused goes behind the SUBSCRIBE that came meanwhile. That one is with the store at the next try, and the end is refused again. |
| `subscribe-gives-way-once` | A SUBSCRIBE lets the others go for one choice only. An end that cannot join in that choice never goes. |
| `failed-group-goes-together-again` | An end is put each time in the group of a message too big for the disk. |
| `failed-group-then-alone-once` | Alone until a commit succeeds: the commit of another client succeeds, and the end meets the next big message. |

## How long a command waits

In commits of the store, its own not counted. Each bound is the least that
holds. It is no figure for the broker, which has more places and more clients:
it says that the wait has an end which does not depend on when the others come.

| What waits | Clients that connect | 3 places, 2 for ends | 6 places, 4 for ends |
| - | - | - | - |
| An opening, with up to 2 commits before the one that holds the message | 1 | 6 | 6 |
| The end of a session with subscriptions | 3 | 7 | 6 |
| An expiry | 2 | 7 | 7 |
| A message, for a place in the store | 2 | 2 | 2 |
| A SUBSCRIBE | 2 | 4 | 4 |

**Twice the places lengthen no wait in commits.** What gets longer is one of
these commits: it may hold twice as many ends of sessions with subscriptions,
and the messages that came meanwhile wait for it.

## Correspondence

| Model action | In the broker | Replay |
| - | - | - |
| `Arrive` | None: the clients, and the expiry of a session. | none |
| `Plan` | `LifecycleQueue::decide`, for the whole set that it chooses | `an_end_with_subscriptions_goes_while_the_store_is_full_and_clients_connect` |
| `TryAnEnd` | The deadline of a fenced end, which issues it again (`Runtime::retry_deferred`) | `a_fenced_end_with_subscriptions_goes_again_while_clients_subscribe` |
| `TryThePacket` | `Runtime::retry_deferred`, then the plan of the packet | `a_client_comes_and_one_leaves_beside_a_message_and_a_subscription` |
| `Send` | `Owner::dispatch`: a command that changes routes leaves once the store has answered every message | `an_end_with_subscriptions_waits_for_a_message_and_holds_the_next` |
| `Take` | `WriterLoop::turn`: one group from both lanes | `the_session_commands_and_the_ordinary_ones_are_in_one_commit` |
| `Commit` | `Service::commit` and its answers | `a_message_that_cannot_be_written_does_not_hold_the_session_commands` |

## What the model leaves out

- **What a command does in the store**, and what a client waits for itself:
  `models/lifecycle-batch/` and `models/who-waits/`.
- **The number of places.** Three or six here, two or four of them for commands
  other than openings; 32 and 24 in the broker.
- **More than one message at a time.** `Behind` stands for the others: the
  commits before the one that holds the message.
- **An outcome that stays unknown.** The place stays taken as long as it lasts.
- **A store that never writes again.** Outages end here.
