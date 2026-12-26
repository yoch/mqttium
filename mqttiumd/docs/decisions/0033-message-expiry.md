# 0033 — Message lifetime and transmission authority

Status: **Accepted with amendments** (21 November 2026, decided under the
repository owner's delegation on the advice of the independent audit of
`8e4303d`). This extends the implemented profile without accepting 0030,
0032 or other proposed decisions.

Amended 26 December 2026, by the project owner (the broker's one time; a
message that may have been sent is sent again after its lifetime; a message with
many receivers expires in several requests).

Amendment of acceptance (21 November 2026).
Derive the terminal-input bound from the one fact of each registered frame
plus the effect-box bound. Payload bytes,
retained topics, target count and receipt-store quotas have independent
limits. Record 0048 states the capacities of the runtime and their
derivation; the sixteen-connection numbers below describe the bounded
qualification profile.

Note (21 November 2026): the budgets this record states for sixteen connections are
the bounded profile of `runtime::Limits`. The connection limit is an option
since record 0046 (proposed), and the queues sized for sixteen connections
grow with it.

## Lifetime and temporal authority

Message Expiry is separate from Session Expiry. Absence means no lifetime;
present zero expires at reception; every positive u32, including 0xffffffff,
is a finite number of seconds. Reception freezes an immutable instant, in the
broker's time (record 0030), and interval when the complete TCP frame is read,
before
the reader channel, pending CONNECT queue or core ingress deferral. Deadline arithmetic
is checked. Retry, Resolve, retained replay, replacement and PUBREL never
renew this origin. Replay copies the original metadata into its own occurrence.

The existing safe provider supplies time outside the pure core. A message is
fresh or has expired: there is no third state. The time that the broker is
stopped counts, as record 0030 counts it. An expired copy whose transmission
has certainly not started is never sent, and its place is given back
[MQTT-3.3.2-5]; what is sent carries the interval less all the time spent in
the broker [MQTT-3.3.2-6]. An observation later than the reading compared with
it has age zero.

A monotonic clock that cannot be read expires nothing: the connection
concerned is closed, or the broker stops when the reading was its own. The
message keeps its place and its origin.

## Admission and replay

QoS1/2 admission commits expiry, retained replacement/clearing, all live
responsibilities, references and result together. Inbound QoS2 handshakes
continue even after the Application Message expires. Retained QoS0 remains a
durable operation without an invented MQTT identifier, acknowledgement or
Receive Maximum credit; ordinary QoS0 remains volatile.

The original publication owns expiry independently of its producer session.
Retained and each owed copy carry the same temporal origin. Subscription updates
use one frozen admissible observation when materializing ordered RH replays.
They skip expired values, never re-read the
current value during emission and never create a fresh lifetime. Existing RH,
RAP, No Local and overlap semantics remain those of 0032.

## Transmission boundary

A claim reserves an identifier; it does not prove that bytes left a socket.
Every zero-progress socket write attempt checks the frozen expiry and patches
the remaining interval immediately before trying the first byte. Remaining
seconds round upward within the original integer interval; established expiry
blocks a new transmission. Once positive bytes have been written, that MQTT
frame completes or its connection closes. Mid-frame expiry cannot truncate it.
The pre-attempt sample establishes local write eligibility; neither physical
network departure nor arbitrary host preemption is timestamped or bounded.
This is an explicit limitation, not a strict real-time wire-deadline claim.

An exchange that may have started keeps its payload, identifier and
correlation through its acknowledgement, including after the lifetime. The
store keeps no record of a first byte: its absence would prove nothing.
Retransmission keeps the original claim
and reports remaining zero after expiry, rather than inventing freshness.

A recovered claim may have been sent. It is sent again with its identifier,
and reports remaining zero after its lifetime: neither freed as certainly
unsent nor kept back. A NotStarted observation applies only to
its exact frame/connection and cannot erase an earlier attempt's uncertainty.
Only claim-level certain-never-started work can be conditionally expired.

The PUBACK association is registered before socket submission. A valid PUBACK
may precede collection of the local callback. Old start/stop facts, durable
answers, pages and callbacks cannot act on a new claim or connection generation.

## Cleanup, capacity and formats

A receiptless writer-maintenance lane scans at most four publications per
request, and at most 4,096 deliveries of those that have expired, with a live
key cursor, one frozen observation per complete scan, one request outstanding
and absolute results. A message with more deliveries expires in several
requests: the cursor then names the last delivery visited, and the retained
value goes with the last deliveries. The deliveries of a message that has not
expired are not read. The cursor is a place: what stood there may have left
since. A stopped clock cannot reuse a completed
scan header. A lost-result retry preserves its header and has a three-attempt
budget; stale/duplicated replies are ignored without returning credit twice.
It removes current retained references and unclaimed expired recipient copies
conditionally, preserving inbound QoS2 markers and every potentially started
claim. Removed identities are reconciled with the owner; the timer itself
grants no credits. Exact, guarded expiry of a certainly unsent claimed copy
uses the normal correlated operation and unknown-result resolution.

Each delivery has at most one Finish/Expire control flight at a time;
known results are consumed before allocating a subsequent control identity.
The existing512 control-window reserve remains shared with inbound releases
and lifecycle work; resolution and receiptless maintenance need no new receipt.
One socket fact, its end, is reserved for each accepted frame.

All existing quotas remain:32 retained topics/1MiB,128 references/4MiB shared
payload,16 live destinations,8 filters,256 replay candidates and8192 receipts.
Old owed versions remain charged until their own responsibility ends. Work
progress and controls retain independent bounded lanes; no row is added for
each scan or clock reading.

New recipe tags13..16 extend canonical format1; historical tags1..12 retain
their bytes and meaning. The SQLite store explicitly refuses old/future
formats (record 0055) before write-affecting setup; no reset or migration is
supplied. Readers
validate lifetime shape and checked deadline before selection or allocation.
Default new fields are omitted from legacy evidence.

## Evidence and scope

MQTT5 sections3.3.2.3.3,3.3.1.3 and4.1 guide this feature; QoS2 acknowledgement
continuation also follows4.3.3-13. Finite model results, implementation tests,
network system receptions and historical oracle qualification remain distinct.
The preview claims only its exercised profile, not universal clock, MQTT,
performance or power-loss proof.
