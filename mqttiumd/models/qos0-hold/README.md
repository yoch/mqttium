# The order of QoS 0 messages, live or stored

The messages published at QoS 0 that a session gets come two ways. A connected
session gets them through the lane of its connection, in memory: a plain one,
one with RETAIN, and a Will once its commit is known. A row is stored for an
absent session, and by a SUBSCRIBE that brings a copy of the retained value: it
is read back, consumed in the store, then sent. `MQos0Hold` states the rule
that keeps both in the order of reception, but for the known gap below. It is a
specification model, of a broker without shards. A message published at QoS 1
or 2 and sent at QoS 0 is outside the rule.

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
- **The reads stay behind an open command.** A command that was fenced commits
  after rows with higher keys. If the reads had passed its key, its row would
  never be read (`mut-reads-pass-an-open-command`, `EveryRowIsRead`).
- **No row waits for the lane.** The owner sends what it has before it reads: a
  row that has not left the table stops the reads, and the lane may need one of
  them to open. Each would wait for the other
  (`mut-row-waits-for-the-lane`).
- No message has a key of its own, and no row enters the lane. A message that
  finds the lane full is dropped, and the lane stays closed
  (`mut-full-lane-ends-the-hold`).

While a SUBSCRIBE waits for the store, the owner takes no PUBLISH and attaches
no session (`State::control_pending`): that is why its commit is early enough
to raise the key. A row stored for a connected session would need more than
this rule (`mut-row-for-a-connected-session`).

## The known gap

The copies of a SUBSCRIBE pass the live messages that were in the lane when it
committed. `comparison-subscribe-passes-the-lane` has the trace:

1. a SUBSCRIBE commits a copy, and the lane is closed;
2. "b" arrives, then "d" with RETAIN, on the same topic: both go to the lane;
3. a second SUBSCRIBE commits a copy of "d";
4. both copies are sent, then the lane opens: the client gets "d", then "b",
   then "d" again. If the lane was full, the last "d" was dropped, and the
   client is left with "b", the older value.

`InOrder` states this exception and no other: the message that leaves late is a
live one, and what passed it is a copy of a SUBSCRIBE that committed while the
lane had messages. Any other reversal breaks it.

## What waits for the replay in pages

A replay stream raises the key at its commit, to its cutoff, since the QoS of
its copies is not known (`mut-stream-raises-nothing`). Streams come with the
order by commit revision: `AllowStream`, `repaired-stream` and the streams of
`repaired-restart` are about nothing before it.

## Configurations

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
| `mut-absent-raises-nothing` | A row of an absent session does not raise the key | `InOrder` violated |
| `mut-recovery-forgets`, `mut-end-of-connection-forgets` | The key is lost with the process, or with the connection | `InOrder` violated |
| `mut-full-lane-ends-the-hold` | A full lane lets its messages go | `InOrder` violated |
| `mut-row-for-a-connected-session` | A message with RETAIN is a row for a connected session too | `InOrder` violated |
| `mut-older-read-passes` | A scan that ends passes what was committed since it began: that row is never read | `EveryRowIsRead` violated |
| `mut-reads-pass-an-open-command` | The reads pass the key of a command that is not answered for good | `EveryRowIsRead` violated |
| `mut-every-row-raises` | A row at QoS 1 raises the key | `HeldForARow` violated |
| `mut-waits-for-a-removed-row` | The lane waits for a row that expired | deadlock |
| `mut-refused-command-keeps-the-hold` | The question of the attach is not asked again at a refusal | deadlock |
| `reach-full-closed-lane` | The lane is full, and still closed | reached |
| `reach-held-after-return` | A session comes back, and a live message waits for a row stored while it was absent | reached |
| `reach-held-by-a-command` | It waits for an open command only, no row being left | reached |
| `reach-hold-without-its-row` | The lane opens though the row was removed before it was read | reached |
| `reach-row-beyond-a-fence` | A command is fenced, and a later row is committed | reached |
| `reach-older-read` | A scan that found nothing ends after a row was committed | reached |

## Bounds

One session, one topic, one row a page. The lane also waits for the output of
the connection, which is not modelled. Nor are the turns in which the owner
looks again: every event that opens the lane must ask for one. The commit of a
command and its answer are one step; a row that is read before the answer is
known finds the lane closed by the open command.

## Running

```bash
python models/check_models.py
python ../tools/formal/run_tlc.py --models-dir models/qos0-hold
```

## Correspondence

| Model action | Code | Replay |
| - | - | - |
| `ReceiveLive` | A message published at QoS 0 for a connected session (`Owner::plan_qos0_packet`): sent at once, put in the lane (`VolatileQueue`), or dropped. | to be written with the hold of live QoS 0 |
| `ReceiveStored` | A message with RETAIN that is a row for this absent session (`Owner::plan_admission`), or a SUBSCRIBE that commits a copy or opens a replay stream. | to be written with the hold of live QoS 0 |
| `Commit` | The store commits the commands in their order; the owner learns it, raises the key, and asks the question of the attach again. | to be written with the hold of live QoS 0 |
| `Refuse` | The store refuses a command, or commits it without a row for this session. | to be written with the hold of live QoS 0 |
| `Fence` | A command stays without an answer and is fenced (`Effect::ResolveAndFence`). | to be written with the hold of live QoS 0 |
| `Reissue` | The fenced command is issued again under its key. | to be written with the hold of live QoS 0 |
| `Page` | The replay page of a stream commits its copy, or ends the stream without one. | to be written with the paged replay |
| `Remove` | A row expires, is purged, or goes with its subscription. | to be written with the hold of live QoS 0 |
| `BeginRead` | A read of the rows starts, nothing being left to send and the Receive Maximum having room (`Owner::plan_work`). | to be written with the hold of live QoS 0 |
| `EndRead` | A work page is applied (`Connections::complete_page`). | to be written with the hold of live QoS 0 |
| `Consume` | A row at QoS 0 is consumed in the store (`Recipe::ConsumeDelivery`). | to be written with the hold of live QoS 0 |
| `SendRow0` | The answer of the consumption: the row is sent (`Owner::plan_qos0_consumed`). | to be written with the hold of live QoS 0 |
| `SendRow1` | A row at QoS 1 is sent (`Owner::plan_delivery_emit`). | to be written with the hold of live QoS 0 |
| `Acknowledge` | The PUBACK of a row sent at QoS 1. | to be written with the hold of live QoS 0 |
| `Drain` | The first message of the lane is sent (`Owner::plan_qos0_continue`). | to be written with the hold of live QoS 0 |
| `ExpireInLane` | A message of the lane expires. | to be written with the hold of live QoS 0 |
| `Cut` | The connection ends and its lane with it; the rows not consumed stay stored, and the key stays. | to be written with the hold of live QoS 0 |
| `Restart` | The process ends; recovery gives the rows and the key of the session. | to be written with the hold of live QoS 0 |
| `Attach` | The session comes back; its reads start again from the first row, and the question of the open commands is asked. | to be written with the hold of live QoS 0 |
| `Done` | Nothing is left to do | every configuration |
