# The order of QoS 0 messages, live or stored

The messages published at QoS 0 that a session gets come two ways. A connected
session gets them through the lane of its connection, in memory: a plain one,
one with RETAIN, and a Will once its commit is known. A row is stored for an
absent session, and by a SUBSCRIBE that brings a copy of the retained value: it
is read back, consumed in the store, then sent. `MQos0Hold` states the rule
that keeps both in the order of reception, but for the known gap below, in a
broker without shards; `MShardQos0Hold` has the messages between the
coordinator and a shard. Both are refinement models. The place of a message
published at QoS 1 or 2 and sent at QoS 0 is the subject of `qos0-queue`.

## The rule

- **The key of the session.** The lane is closed until the reads of the session
  have passed its key and no row at QoS 0 is left. The commit of such a row
  raises the key, for an absent session too (`mut-absent-raises-nothing`). A
  row that expires or is purged leaves it: the lane opens when the reads pass
  it. The key survives the connection, and the store gives it back at recovery.
- **A command open at the attach.** A row given to the store while the session
  was absent may commit after it came back, and a live message would pass it.
  A command still open that has the session among its stored receivers closes
  the lane too. The question is yes or no, and is asked again at each answer:
  a refusal is one (`mut-refused-command-keeps-the-hold`); a fence is not,
  since the command is issued again.
- **A commit brings the reads back.** The reads do not wait for an open
  command, and may have passed its key when it commits: a command that was
  fenced is issued again behind others, and a Will takes another way to the
  store than a message with RETAIN. So each key that is raised makes the reads
  start again from its row (`mut-reissue-keeps-its-key`, `EveryRowIsRead`;
  `MShardQos0Hold-mut-raise-keeps-the-read`, `InOrder`).
- **No row waits for the lane.** The owner sends what it has before it reads: a
  row that has not left the table stops the reads, and the lane may need one of
  them to open. Each would wait for the other
  (`mut-row-waits-for-the-lane`).
- No message has a key of its own, and no row enters the lane. A message that
  finds the lane full takes the place of the oldest one, which is dropped, and
  the lane stays closed (`mut-full-lane-ends-the-hold`).

While a SUBSCRIBE of the session waits for the store, the owner takes no message
for it (`Owner::plan_qos0_packet`) and does not attach it: that is why its commit
is early enough to raise the key (`mut-live-beside-its-subscribe`). A row stored
for a connected session would need more than this rule
(`mut-row-for-a-connected-session`).

## The known gap

The copies of a SUBSCRIBE pass the live messages that had not left when it
committed. `comparison-subscribe-passes-the-lane` has the trace:

1. a SUBSCRIBE commits a copy, and the lane is closed;
2. "b" arrives, then "d" with RETAIN, on the same topic: both go to the lane;
3. a second SUBSCRIBE commits a copy of "d";
4. both copies are sent, then the lane opens: the client gets "d", then "b",
   then "d" again. A full lane drops its oldest message, so "b" would go before
   the last "d": the client is left with "d", the last value.

`InOrder` states this exception and no other: the message that leaves late is a
live one, and what passed it is a copy of a SUBSCRIBE that committed before it
had left. Any other reversal breaks it. In `MQos0Hold` such a message waits in a
closed lane. In the code it can also be on its way there: with shards, the
order to close the lane is read before the live messages that the shard
received just before it, and no earlier hold is needed
(`MShardQos0Hold-reach-gap-without-an-earlier-hold`): a client that subscribes
again under traffic is enough.

The reason is that a copy of a SUBSCRIBE is a stored row, and rows do not look
at the lane. They cannot wait for it as things are: a row that waits stops the
reads (`mut-row-waits-for-the-lane`). A replay that starts its copies behind
what the lane holds at the commit would close the gap.

## The replay streams

A SUBSCRIBE with more copies than one command takes opens a stream, whose pages
commit the copies later. They take their place at the cutoff of the stream, so
the reads stop there while it is open, before the rows committed after it.

- **The stream holds the lane from its commit**, to its cutoff, since the QoS of
  its copies is not known (`mut-stream-raises-nothing`). It may turn out to
  bring none, and the lane then opens at its end.
- **A read that a stream stopped has passed nothing**, though it found no row
  (`MShardQos0Hold-mut-stopped-read-passes`).
- **Its end is told like the answer of a command**: the reads start again, and
  find the copies and the rows that waited behind them
  (`MShardQos0Hold-mut-end-of-stream-is-not-told`,
  `mut-end-of-stream-asks-for-no-read`).

## MShardQos0Hold: the coordinator and the shard

With shards the coordinator takes the messages, gives the commands to the store
and learns their answers; the shard has the lane, reads the rows and sends. One
queue goes from the first to the second, and keeps its order.

- **`Qos0Hold`** leaves in the step that applies the answer of a command, before
  any message received after it. It says whether a row was stored, a refusal
  being told too (`mut-refusal-is-not-told`), and has the answer to the question
  of the attach. It does not wait for the SUBACK
  (`mut-close-with-the-suback`): a live message would be in the queue first.
- **It names no connection.** The hold belongs to the session, and the shard
  keeps it while there is no connection: a SUBSCRIBE may commit just before its
  connection ends, and a row may be stored while the session is absent
  (`mut-close-needs-a-connection`, `mut-detach-forgets-the-hold`). The session
  is absent only once the shard has let its connection go: before that the
  shard could read the row for the old connection, and send it ahead of live
  messages it still has.
- **`Attach`** says whether a command is open (`mut-attach-says-nothing`), and
  not whether there is a row, which the shard knows. After a restart, recovery
  tells it (`mut-recovery-tells-no-shard`).
- **No live message goes before the `Attach`** (`AttachGoesFirst`). The session
  is open on its connection before the CONNACK is queued and the shard told. A
  message with RETAIN accepted in between is stored, as while the session is
  absent, and the attach says that it may come. Sent live, it would reach a
  shard that does not know the connection, which drops it, and the store would
  have no copy (`mut-live-before-the-attach`).
- **The shard ends the hold**, once the reads have passed the row and none is
  left to send. The coordinator knows what it has told, not what was sent
  (`mut-coordinator-ends-the-hold`).
- **Nobody tells the revision of a row.** The rows are read in the order of
  their commits, and a page gives the revision of the store when it was read.
  The first page of a read begun after the row was told gives the bound: the row
  is not after it (`BoundIsAfterTheRows`). The reads have passed the row when
  that read ends, or goes beyond the bound. One in flight may have missed the
  row (`mut-read-in-flight-counts`), and so may its next pages, if the row is
  behind its cursor (`reach-row-below-the-cursor`). So each row that is told
  undoes what the reads have passed (`mut-raise-keeps-the-read`), and asks for a
  read from the first row, with the `NotifyDirty` that follows, even if a page
  in flight has the row already (`reach-page-with-the-row`). Without that read
  nothing would open the lane (`mut-raise-asks-for-no-read`).
- A copy can be read, and sent, before the hold of its SUBSCRIBE arrives
  (`reach-copy-before-its-hold`). It is early, and nothing passes it.

Without shards the owner does all this in one place, and asks for the read in
the step that raises the key: `Shards` is then `FALSE` (`repaired-one-owner`).
The queue only adds delays to what it does.

## Configurations

`MQos0Hold`:

| Configuration | Workload | Expected |
| - | - | - |
| `repaired-lane` | Five live messages or SUBSCRIBEs, a lane of two | every invariant and no deadlock |
| `repaired-rows` | Five messages, some stored at QoS 1, a lane of two, a Receive Maximum of one | the same |
| `repaired-removals` | Four messages; rows expire or are purged, commands are refused, and nothing that waits in the lane expires | the same |
| `repaired-expiry` | Five messages; those that wait in the lane expire | the same |
| `repaired-stream` | Four messages and SUBSCRIBEs, some of which open a replay stream that brings one copy, at QoS 0 or 1, or none | the same |
| `repaired-cut` | Four messages, some stored at QoS 1, one connection lost and a return | the same |
| `repaired-fenced` | The same without QoS 1; commands refused, or fenced and issued again | the same |
| `repaired-restart` | Four messages and SUBSCRIBEs, replay streams, one restart | the same |
| `comparison-subscribe-passes-the-lane` | Four messages, and the order without its exception | `InOrderWithoutException` violated: the known gap |
| `mut-row-waits-for-the-lane` | A row at QoS 0 waits while the lane has messages | deadlock |
| `mut-open-at-the-attach-holds-nothing` | A command open at the attach does not close the lane | `InOrder` violated |
| `mut-subscribe-raises-nothing`, `mut-stream-raises-nothing` | The copies of a SUBSCRIBE, or its stream, do not raise the key | `InOrder` violated |
| `mut-live-beside-its-subscribe` | A message is taken while the session has a SUBSCRIBE open | `InOrder` violated |
| `mut-absent-raises-nothing` | A row of an absent session does not raise the key | `InOrder` violated |
| `mut-recovery-forgets`, `mut-end-of-connection-forgets` | The key is lost with the process, or with the connection | `InOrder` violated |
| `mut-full-lane-ends-the-hold` | A full lane lets its messages go | `InOrder` violated |
| `mut-row-for-a-connected-session` | A message with RETAIN is a row for a connected session too | `InOrder` violated |
| `mut-older-read-passes` | A scan that ends passes what was committed since it began: that row is never read | `EveryRowIsRead` violated |
| `mut-reissue-keeps-its-key` | A fenced command is issued again under its first key | `EveryRowIsRead` violated |
| `mut-every-row-raises` | A row at QoS 1 raises the key | `HeldForARow` violated |
| `mut-waits-for-a-removed-row` | The lane waits for a row that expired | deadlock |
| `mut-refused-command-keeps-the-hold` | The question of the attach is not asked again at a refusal | deadlock |
| `reach-full-closed-lane` | The lane is full, and still closed | reached |
| `reach-held-after-return` | A session comes back, and a live message waits for a row stored while it was absent | reached |
| `reach-held-by-a-command` | It waits for an open command only, no row being left | reached |
| `reach-hold-without-its-row` | The lane opens though the row was removed before it was read | reached |
| `reach-row-beyond-a-fence` | A command is fenced, and a later row is committed | reached |
| `reach-older-read` | A scan that found nothing ends after a row was committed | reached |

`MShardQos0Hold`:

| Configuration | Workload | Expected |
| - | - | - |
| `repaired-subscribe` | A connected session, four live messages or SUBSCRIBEs, at most two of them, a lane of two | every invariant and no deadlock |
| `repaired-stored` | A session absent first, four messages, one SUBSCRIBE, a lane of one; commands refused | the same |
| `repaired-fenced` | Three of the same, a lane of two; commands refused, or fenced and issued again | the same |
| `repaired-wills` | A session absent first; three messages or SUBSCRIBEs, some with RETAIN and some Wills, which commit in any order, a lane of one | the same |
| `repaired-one-owner` | A session absent first, four messages, one SUBSCRIBE, a lane of one, without shards | the same |
| `repaired-stream` | Three of the same, a lane of two; the SUBSCRIBE may open a replay stream that brings one copy or none | the same |
| `repaired-stream-one-owner` | The same, without shards | the same |
| `repaired-cut` | Three of the same, one connection lost, before its attach or after it, and a return | the same |
| `repaired-restart` | Three of the same, one restart | the same |
| `mut-close-with-the-suback` | The hold leaves with the SUBACK, behind a live message | `InOrder` violated |
| `mut-live-beside-its-subscribe` | A message is taken while the session has a SUBSCRIBE open | `InOrder` violated |
| `mut-coordinator-ends-the-hold` | The request to read ends the hold | `InOrder` violated |
| `mut-close-needs-a-connection` | The shard ignores a hold while the session has no connection | `InOrder` violated |
| `mut-detach-forgets-the-hold` | The hold ends with the connection | `InOrder` violated |
| `mut-attach-says-nothing` | The attach does not say that a command is open | `InOrder` violated |
| `mut-live-before-the-attach` | A message is live as soon as the session is open | `AttachGoesFirst` violated |
| `mut-recovery-tells-no-shard` | Recovery does not tell that there is a row | `InOrder` violated |
| `mut-read-in-flight-counts` | A read begun before the row was told passes it | `InOrder` violated |
| `mut-raise-keeps-the-read` | A row does not undo what the reads have passed | `InOrder` violated |
| `mut-stopped-read-passes` | A read that a stream stopped passes the row | `InOrder` violated |
| `mut-end-of-stream-is-not-told` | The shard does not learn that a stream has ended | `EveryRowIsRead` violated |
| `mut-end-of-stream-asks-for-no-read` | The end of a stream closes the lane, and no read follows | `EveryRowIsRead` violated |
| `mut-raise-asks-for-no-read` | Without shards, a row told while a page is in flight asks for no read | deadlock |
| `mut-refusal-is-not-told` | The shard does not learn that a command was refused | deadlock |
| `reach-copy-before-its-hold` | A copy leaves before the hold of its SUBSCRIBE has arrived | reached |
| `reach-hold-for-an-absent-session` | A hold arrives while the session has no connection | reached |
| `reach-held-by-a-command` | The lane waits for an open command only | reached |
| `reach-old-message` | A message of the connection that ended is with the shard when the next one is attached | reached |
| `reach-row-behind-a-read` | A row is committed while a read that does not have it is in flight | reached |
| `reach-page-with-the-row` | The page in flight has a row that was told after it began | reached |
| `reach-row-below-the-cursor` | A row is told between two pages of a read that has passed it | reached |
| `reach-held-by-a-stream` | The lane waits for a stream only | reached |
| `reach-gap-without-an-earlier-hold` | The known gap, with one SUBSCRIBE and nothing stored before it | reached |

## Bounds

One session, one topic, one row a page. In `MShardQos0Hold` a row is consumed
and sent in one step, and two messages with RETAIN beside a Will have no
SUBSCRIBE after them. The lane also waits for the output of the connection,
which is not modelled. Nor are the turns in which the owner looks again: every
event that opens the lane must ask for one, and a refusal, which no read
follows, is such an event. The key of a row is its place among the commits. The
commit of a command and its answer are one step in `MQos0Hold`, and two in
`MShardQos0Hold`, where a Will can commit before a command given earlier. A
stream brings one copy at most, in one page. Between a Will and another stored
row nothing says which came first, and `InOrder` asks nothing.

## Running

```bash
python models/check_models.py
python ../tools/formal/run_tlc.py --models-dir models/qos0-hold
```

## Correspondence

| Model action | Code | Replay |
| - | - | - |
| `ReceiveLive` | A message published at QoS 0 for a connected session (`Owner::plan_qos0_packet`): sent at once, or put in the lane (`VolatileQueue`), which drops its oldest message when it is full. | `a_qos0_message_does_not_pass_an_earlier_one_with_retain`, `stored_and_live_qos0_messages_keep_one_order` |
| `ReceiveStored` | A message with RETAIN that is a row for this absent session (`Owner::plan_admission`), or a SUBSCRIBE that commits a copy or opens a replay stream. | `a_retained_qos0_message_is_stored_for_the_absent_sessions_only`, `a_qos0_message_does_not_pass_the_retained_one_of_a_subscribe` |
| `Commit` | The store commits a command, or opens a replay stream; in `MQos0Hold`, the owner learns it, raises the key, and asks the question of the attach again. | `a_qos0_message_does_not_pass_the_one_stored_for_an_absent_session`, `a_row_said_after_the_reads_keeps_the_lane_closed`, `a_message_stored_at_qos1_closes_no_lane` |
| `Refuse` | The store refuses a command, or commits it without a row for this session. | `a_live_qos0_message_waits_for_the_last_answer_of_an_earlier_command` |
| `Fence` | A command stays without an answer and is fenced (`Effect::ResolveAndFence`); in `MShardQos0Hold`, issued again in the same step. | `a_qos0_message_waits_for_the_second_issue_of_a_fenced_one` |
| `Reissue` | The fenced command is issued again, behind what was given since. | `a_qos0_message_waits_for_the_second_issue_of_a_fenced_one` |
| `Page` | The replay page of a stream commits its copy, or ends the stream without one. | `a_long_replay_comes_whole_before_the_live_messages`, `live_qos0_waits_for_the_copies` |
| `Remove` | A row expires, is purged, or goes with its subscription. | `a_full_closed_lane_drops_the_oldest_and_opens_in_order` |
| `BeginRead` | A read of the rows starts, nothing being left to send and the Receive Maximum having room (`Owner::plan_work`). | `a_page_that_brings_the_row_opens_the_lane` |
| `EndRead` | A work page is applied (`Connections::complete_page`). | `a_read_begun_before_the_row_opens_no_lane`, `a_page_that_brings_the_row_opens_the_lane` |
| `Consume` | A row at QoS 0 is consumed in the store (`Recipe::ConsumeDelivery`). | `a_page_that_brings_the_row_opens_the_lane` |
| `SendRow0` | The answer of the consumption: the row is sent (`Owner::plan_qos0_consumed`). | `a_page_that_brings_the_row_opens_the_lane` |
| `SendRow1` | A row at QoS 1 is sent (`Owner::plan_delivery_emit`). | `a_message_stored_at_qos1_closes_no_lane` |
| `Acknowledge` | The PUBACK of a row sent at QoS 1. | `a_qos0_message_does_not_pass_a_retained_one_behind_a_full_window` |
| `Drain` | The first message of the lane is sent (`Owner::plan_qos0_continue`). | `a_full_closed_lane_drops_the_oldest_and_opens_in_order` |
| `ExpireInLane` | A message of the lane expires. | `message_expiry_volatile_qos0_drops_expired_work_without_durable_identity_or_mqtt_credit` |
| `Cut` | The connection ends and its lane with it; the rows not consumed stay stored, and the key stays. | `a_connection_that_ends_drops_what_waits_in_its_closed_lane` |
| `Restart` | The process ends; recovery gives the rows and the key of the session. | `a_qos0_message_does_not_pass_the_one_stored_before_a_restart` |
| `Attach` | The session comes back; its reads start again from the first row, and the question of the open commands is asked (`Runtime::attach_ready_shards` with shards, `Owner::shard_attached`). | `a_live_qos0_message_waits_for_the_last_answer_of_an_earlier_command`, `a_message_beside_a_return_is_stored_or_sent_and_never_both` |
| `ReceiveCommand` | `MShardQos0Hold`: a message with RETAIN for an absent session, or a SUBSCRIBE, given to the store. | `a_qos0_message_does_not_pass_the_retained_one_of_a_subscribe` |
| `Answer` | `MShardQos0Hold`: the coordinator applies the answer of a command, and tells the shard (`ShardPool::send_to`). | `a_qos0_message_waits_for_the_second_issue_of_a_fenced_one` |
| `Suback` | `MShardQos0Hold`: the SUBACK is queued, and the shard is asked to read (`ShardPool::notify_dirty`). | `a_qos0_message_does_not_pass_the_retained_one_of_a_waiting_suback` |
| `Connect` | `MShardQos0Hold`: the session is open on a connection that its shard does not know yet (`Owner::settled_connection` has none). | `a_qos0_message_does_not_pass_the_one_stored_for_an_absent_session` |
| `Disconnect` | `MShardQos0Hold`: the transport of the connection has ended, and the shard is told (`ShardPool::detach_session`). | `a_qos0_message_does_not_pass_the_one_stored_for_an_absent_session` |
| `Closed` | `MShardQos0Hold`: the shard has let the connection go, and only then is the session absent (`Runtime::finish_close`). | `a_qos0_message_does_not_pass_the_one_stored_for_an_absent_session` |
| `Take` | `MShardQos0Hold`: the shard takes the next message of the queue (`DeliveryShardWorker::handle_coord_message`). | `a_qos0_message_does_not_pass_the_one_stored_for_an_absent_session` |
| `StepLive` | `MShardQos0Hold`: the shard steps a live message it received (`DeliveryShardWorker::drain_pending_qos0`, `Owner::step_shard_qos0`). | `a_qos0_message_does_not_pass_the_one_stored_for_an_absent_session` |
| `SendRow` | `MShardQos0Hold`: a row is consumed and sent. | `a_qos0_message_does_not_pass_the_one_stored_for_an_absent_session` |
| `EndHold` | `MShardQos0Hold`: the hold ends (`Owner::plan_work`). | `a_full_closed_lane_drops_the_oldest_and_opens_in_order` |
| `Done` | Nothing is left to do | every configuration |
