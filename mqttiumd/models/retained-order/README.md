# Retained QoS 0 messages in one ordered list

`MRetainedOrder` checks a proposed change: the retained QoS 0 messages in
flight between the owner and the store as one ordered list, where the owner
holds one today (`pubsub.retained`, `Owner::plan_retained_qos0`; record 0071,
section 4). The code is not written, so the sidecar says `proposed`, and the
acceptance gate refuses it until the code and its tests come with it. It is
a specification, not evidence about the broker.

## The rules

1. A retained message enters at the end of the list and its command goes to
   the writer. It waits for no other.
2. A command without a certain answer closes the list: nothing enters, a
   SUBSCRIBE included, until it is decided.
3. Once every command of the list has its answer, the fenced ones are issued
   again in their place, the oldest first, and once a SUBSCRIBE in flight has
   its answer. A fenced command whose topic has a later committed command is
   dropped instead.
4. A retained Will closes the list from the reading that finds it to the
   answer of its publication. It goes once the list is empty. A Will that is
   fenced opens the list again until its retry deadline.
5. A SUBSCRIBE sent behind commands in flight marks those of its topics. If
   one of them is fenced, its second issue goes to that client too.
6. The commands that may still store a copy for a session are counted, by
   session, beside the list.

## The question asked when a session returns

The lane of a session that returns stays closed while a command submitted
before may still store it a copy. With one command, one comparison for each
of its receivers answers that. With a list, a search would read 256 commands
of up to 1,024 receivers, 262,144 comparisons for one session. The same
question is asked again for each stored receiver at each answer of the store,
where the search would cost up to 1,024 times that.

The count answers it with one lookup: a `SegmentedMap<SessionId, u32>` next
to the list, of the kind of `non_inline_by_session`, with the sessions whose
count is not zero. It costs one addition for each stored receiver when the
command is submitted and one subtraction when it is decided. A fence decides
nothing, and a second issue adds nothing. A connected receiver is not
counted, so a flow to connected clients never touches it. A session
identifier is never used twice: the count of a session that ended leaves
with its last command. The Will in flight counts like a command.

`CountExact` states that the count and the search agree in every state.
`mut-forget-fenced` subtracts at the fence: the count is then wrong, and
`mut-forget-fenced-order` shows what the client sees, an old value after a
new one.

## What is modelled

Three places in the list, two topics, groups of two commands, one failure
(two in `two-faults`). The flow never ends: a command that is decided leaves,
and its place is used again. A failure is a group that commits nothing, a
group that commits and whose answer is unknown, or a command held for
unknown before the writer has taken it.

One client reads topic 1. With `Client = "subscribes"` it is connected and
subscribes at any time. With `Client = "returns"` it is away with its
subscription and comes back at any time. A connected client gets a message
at once, by the lane, before the commit; the copies of a client that is away
are written by the message's own command.

Values are positions in the list, so that the state stays finite under an
endless flow: 0 is the value of a command that has left, or of the Will, and
STALE any older one. Only the last row and the last message of the lane are
kept, since rows are read before the lane.

Not modelled: retained QoS 1 and 2 admissions, which take their place in the
same order and are never issued again by the broker; a refusal by the store;
the bounds of the list (256 commands and the byte budget of the
publications) and of the lane, which drops the newest; the delay before a
second issue; a session that ends; the delivery shards; a crash, after which
a retained QoS 0 message that was not committed is lost.

## Properties

| Property | Statement |
| - | - |
| `LastValueStored` | once the commands of a topic are decided, the store holds the last value admitted on it |
| `ClientHasStoredValue` | once nothing is on its way to the client, the last value it read is the stored one |
| `CountExact` | the count is the number of commands that may still store the client a copy |
| `WillIsPublished` | a retained Will that is ready is published, whatever the flow does |
| `SubscribeIsAnswered` | a SUBSCRIBE is answered, whatever the flow does |
| `FailureIsDecided` | a command that is unknown or fenced is decided |
| `LaneOpens` | the count of a session that is back returns to zero |

The last four assume that the broker's own steps are fair. Nothing is
assumed of the flow, the client or the failures.

| Mutant | What it removes | Broken |
| - | - | - |
| `ignore-newer` | the drop of a fenced command behind a newer value | `LastValueStored` |
| `reissue-at-once` | the wait for the other answers before a second issue | `LastValueStored` |
| `stays-open` | the closing of the list after a failure | `FailureIsDecided` |
| `will-waits-open` | the closing of the list for a Will | `WillIsPublished` |
| `subscribe-waits-for-all` | rule 2 for a SUBSCRIBE: it waits for an empty list | `SubscribeIsAnswered` |
| `forget-subscriber` | the mark of rule 5 | `ClientHasStoredValue` |
| `pass-subscribe` | the wait of a second issue for the SUBSCRIBE in flight | `ClientHasStoredValue` |
| `forget-fenced`, `forget-fenced-order` | the count of a fenced command | `CountExact`, `ClientHasStoredValue` |

`stays-open` breaks no value: the second issue still waits for every other
answer. Under a constant flow there is always one, so it never comes.

## Running

From `mqttiumd/`:

```bash
MQTTIUM_MODELS_ALLOW_PENDING=1 python -B models/check_models.py
python ../tools/formal/run_tlc.py --models-dir models/retained-order
```

24 configurations, about 23 minutes on a shared 4-core ARM board with other
work on it; the largest explores 728,863 states.

## Correspondence

The functions are those of today's slot, or of the lane for connected
receivers, which the list replaces or extends. The tests come with the code.

| Model action | Code | Replay |
| - | - | - |
| `AdmitAny` | `Owner::plan_retained_qos0`: `blocked` while the list is closed, no longer while a command is held | none yet |
| `ServeAny` | `Writer::turn`: the group taken from the business lane, `apply_group` | none yet |
| `DeliverPublish` | `Owner::plan_retained_qos0_result` | none yet |
| `TimeoutAny` | the deadline of the command, then `Effect::ResolveAndFence` | none yet |
| `ResolveAny` | the answer of `resolve_and_fence`; `Change::RetainedFenceKept` | none yet |
| `DropAny`, `ReissueAny` | `Owner::plan_fenced_retained_reissue` | none yet |
| `LeaveAny` | the command leaves the list (model only: its place is used again) | none yet |
| `Subscribe`, `DeliverSubscribe`, `ResolveSubscribe` | `Owner::plan_pubsub_packet` and the answer of its command; a fenced SUBSCRIBE is refused to its client | none yet |
| `Return` | the attach of a session: the question above | none yet |
| `ReadRows`, `ReadLane` | the stored copies read, then the lane of the connection opens | none yet |
| `WillReady`, `WillSend` | `Owner::plan_will_page`: the Will read again, then planned | none yet |
| `WillServeAny`, `ResolveWill` | the Will's publication in the writer's control lane; `Owner::plan_will_result` | none yet |
| `WillAgain` | the Will's retry deadline | none yet |
