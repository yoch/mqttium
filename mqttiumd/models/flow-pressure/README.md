# MQTT flow control under pressure

Four finite-state models of what the broker does when a client sends more
than a window admits, and of what may end its connection meanwhile. They are runtime-tier evidence (ADR 0044): each
encodes the predicates of the Rust functions it names, with mutant
configurations. None is a proof of that code, and none replaces its tests.

| Module | Code | Question |
| - | - | - |
| `MReadBehind` | `Peer::overtakes_deferred`, `Peer::keep_behind`, `Peer::lookahead_blocked` in `crates/mqttiumd/src/runtime.rs`; `Window::all_wait_for_remote_pubrel` in `receiving.rs`; record 0060 | What may be read behind an MQTT 3.1.1 PUBLISH that waits for a slot, how much, and when does the wait end? |
| `MReadBehindEnd` | `Runtime::judge_prefix`, `ShadowWindow::admit`, `Runtime::window_releases`, `Runtime::blocking_decision`, `Runtime::take_up_decoded_prefix`, `Runtime::on_input_ended`, `Runtime::close_at_transport_end`, `Runtime::cold_peer_prelude`, `Runtime::retry_deferred_publish` in `crates/mqttiumd/src/runtime.rs`; records 0060 and 0076 (point 5 and its amendment) | Behind a waiting publication, which packet, end or failure decides the close and with which facts, and does anything pass or follow that decision? |
| `MSessionQuota` | `Owner::plan_admission` and `slots_by_session` in `crates/mqttiumd-core/src/owner.rs`; record 0061 | Does a session hold more QoS 2 exchanges than its bound across its connections, and when is a publication at the bound refused? |
| `MQos0Window` | `Owner::plan_qos0_continue` and `VolatileQueue` in `crates/mqttiumd-core/src/owner/pubsub.rs`; record 0063 | Is a volatile QoS 0 burst paced by the window of its connection, in order, without one stalled socket holding another? |

## Scope

The four models describe the default runtime, `--delivery-shards 0`: one
owner, on the runtime thread that takes the packets of every connection.

With `--delivery-shards K >= 1` (record 0066):

- `MReadBehind`, `MReadBehindEnd` and `MSessionQuota`: the reader and the admission are the
  same functions, run by the Coordinator. PUBLISH and PUBREL of a publisher
  still reach it (`ConnCore::push_incoming_batch` steers only PUBACK,
  PUBREC and PUBCOMP to a shard). Nothing was examined beyond that, and
  every replay below runs with no delivery shard.
- `MQos0Window` does not describe that mode. The Coordinator hands a
  volatile QoS 0 publication to the shards (`Change::Qos0Delegated` in
  `Owner::plan_qos0_packet`), each shard paces it in an `Owner` of its own
  (`step_shard_qos0` in `owner/shard.rs`) and gets its write receipts through
  `ShardInbox`. None of that is modelled.

## Running

From `mqttiumd/`:

```bash
python models/check_models.py
python ../tools/formal/run_tlc.py --models-dir models/flow-pressure --list
python ../tools/formal/run_tlc.py --models-dir models/flow-pressure
```

36 configurations, the whole directory in about three minutes on a shared machine;
the largest (`MReadBehindEnd-safety`, `-progress`) explore 9,777 states.

## MReadBehind

Two occupied receive slots and a third PUBLISH, identifier 3, waiting for
room. Five input streams exercise a PUBREL that may pass and one that may
not, the packet bound, the byte bound and a slot freed by the broker's own
work. Two packets or two byte units fit behind the waiting publication.

The product keeps `BEHIND_PACKETS` = 32 packets and `BEHIND_BYTES` = the
bytes of one largest packet behind it, on a window of
`MAXIMUM` = 8 slots (`receiving.rs`). Byte units stand for encoded body sizes;
the comparison is checked at equality and past it.

A slot is `RecQueued` (the PUBREC is not written yet: `ReceiveStep::Pubrec`),
`RecWritten` (`RemotePubrel`: only the PUBREL of the client frees it),
`Releasing` (`ReleaseObserved`: the PUBREL was read), `OwnAck` (a QoS 1
publication, freed by the broker's own PUBACK) or `Free`.

Abstracted away: the serial of an occurrence, the encoding of a PUBREC, the
store and transport stages inside each action. `FinishRel` spans the
broker's PUBACK, or the commit of a release and the write of its PUBCOMP.
A PUBREL may be read before the core applied the write receipt of its
PUBREC. The model stops at the decision for the waiting publication:
nothing moves after a close. What a persistent client finds when it comes
back is in the socket tests, not here.

| Property | Statement | How it can fail |
| - | - | - |
| `Bounded` | At most two packets and two byte units are kept behind. | `mut-bytes` (`NoByteBound`: a packet is kept whatever the bytes already kept). The bound is the guard of the branch that keeps a packet, read back on what was kept: it guards a regression of `PeerCold::room_behind`. |
| `NoPublishOvertaken` | A packet handed to the core ahead of the waiting PUBLISH is not preceded, in what was read, by a PUBLISH of its own identifier that is still waiting or kept behind. It is stated on the stream and on the positions that went ahead; it names neither `behind` nor `Independent`. | `mut-cross` (`AnyRel`: any PUBREL passes). A scratch run with `Independent` forgetting the packets kept behind violates it too. |
| `CloseOnlyWhenPeerOwes` | A closed connection has every slot at `RecWritten`. | `mut-close` (`CloseEarly`). **This is the closing guard written a second time**, on the state the close leaves, and nothing moves after a close: it guards a regression of that guard or of `AllOwed`, and shows nothing about whether the guard is the right one. |
| `Terminates` | Under weak fairness of the reader, of the writes and of the releases already submitted, the wait ends: admission or close. | `mut-wait` (`WaitForever`: the reader never closes). |

Three `reach-` configurations make TLC exhibit a close at the packet
bound, a close at the byte bound and an admission after a release.

## MReadBehindEnd

This model extends `MReadBehind`, whose streams hold only publications and
PUBRELs. Here a stream can also hold:

- a valid DISCONNECT (`D`);
- packets that do not decode: `X` (a PINGREQ with a payload), `XP(i)` (a
  PUBLISH whose raw identifier is `i`) and `XR` (a PUBREL of identifier
  zero);
- a second CONNECT (`C`);
- other packets that decode (`G`);
- publications beyond what the window can become.

The transport decodes the stream into its lane one packet at a time. After
any prefix, the peer's input may end (`PeerEnd`, an `Incoming::InputEnded`
queued behind what was decoded) or the transport may fail (`Fail`). The core
may take a failure at any point after it happens (`TakeFailure`): either as
the lane's last item or through a write receipt.
`Runtime::close_at_transport_end` serves both the same way.

The window has two slots, held by identifiers 1 and 2 at the start. Two
packets fit behind the waiting publication; the byte bound is modelled in
`MReadBehind`. A slot is `RecQueued`, `RecWritten`, `Releasing` (the PUBREL
applied, its PUBCOMP queued), `OwnAck` (a QoS 1 PUBACK queued) or `Free`.
The occurrences that `Runtime::window_releases` returns are `Releasing` and
`OwnAck`. The starting windows are:

- MQTT 3.1.1: both slots written; one slot not written; or one slot freed
  by the broker's own PUBACK;
- MQTT 5: a PUBACK pending, so the publication waits for the wire; or both
  slots written, so the first publication exceeds the Receive Maximum.

`Judge` is `Runtime::judge_prefix` together with the loop of
`ShadowWindow::admit`. It clones the window and places the waiting
publication first. It pops each release once, and a release completes its
occurrence only if no publication of the prefix refreshed it
(`Window::complete_frame` on serial 0). `Judge` is used where the code uses
it:

- in the scan of `Runtime::take_up_decoded_prefix`, over what is kept
  behind, the held packet and the lane;
- in `Runtime::blocking_decision`, over what is kept behind, when a PUBREL
  is read or the lookahead bound is reached.

The properties compare against `Ref`, a reference written separately from
`Judge`. `Ref` is the first deciding packet in reception order among the
packets that were decoded and neither applied nor discarded: the waiting
publication, what is kept behind, the held packet and the lane. It counts
slots and releases, and each release excuses one publication over the
window. `Ref` is recorded as history when a decision is latched; no guard
reads it.

| Property | Statement | How it can fail |
| - | - | - |
| `CloseFactsFirst` | The close carries the facts of the first deciding packet in reception order among the packets pending when the close was decided. If none of them decides, the close carries the facts of the decision itself: the end, the failure, the bound or the deadline. | Today's code (`code-held`, `code-deadline`, below); `mut-noscan`, `mut-pass`, `mut-anyrelease`, `mut-boundfirst`. |
| `NoPassDeciding` | A PUBREL that went ahead of the waiting publication passed nothing that `Ref` finds deciding. It restates the rule of `Runtime::blocking_decision` in another form: releases counted rather than completed. | `mut-pass-applied`. |
| `NothingAfterDecision` | Nothing is admitted or applied once the close is decided. **This is the guard of `Runtime::retry_deferred_publish` read back on the history**; the reading loops stop once a decision is latched. | `mut-admit`. |
| `Terminates` | Under weak fairness of the core, the transport and the writes, the connection either closes or has read everything and waits only for a PUBREL that its peer owes and has not sent. A PUBREL already received and parked does not count as owed. | `mut-blockonly`. |

The safety configuration explores every scenario with `HeldJudged` and
`DeadlineJudged` set to the repaired rule.

### Two counterexamples of the code at 606d9ce6

Two switches select a rule each: `HeldJudged` and `DeadlineJudged`. `FALSE`
reproduces the code at `606d9ce6`; `TRUE` is the repaired rule, which the
safety and progress configurations check. **A repair of both rules is in
progress.** When it lands, the two configurations below set their switch to
`TRUE` and expect `pass`; nothing else changes.

`code-held` (`HeldJudged = FALSE`):

- Set-up: MQTT 3.1.1, both slots awaiting the client's PUBREL, the stream
  P3, G, G, D.
- P3 waits. G and G are kept behind, which reaches the bound.
- D is read; `Peer::keep_behind` refuses it, so it becomes the held packet.
- `Runtime::cold_peer_prelude` finds the lookahead blocked and every slot
  owed. `Runtime::blocking_decision` judges `behind` only.
- The connection closes with `receive_lookahead_capacity` and the Will is
  published, although the client's DISCONNECT was decoded (state 10 of 10,
  23 states).
- From the same state 9, a transport failure taken first goes through the
  scan of `Runtime::take_up_decoded_prefix`, which reads the held packet.
  The connection closes with `client_disconnect` and the Will is discarded.
  The facts therefore depend on the interleaving.

A held packet that does not decode also closes on the bound, not with
`packet_refused`. In the product the bound is `BEHIND_PACKETS`, 32 packets.
An MQTT 3.1.1 DISCONNECT has no body, so the byte bound never refuses it.

`code-deadline` (`DeadlineJudged = FALSE`):

- Set-up: MQTT 5, a PUBACK pending whose write the transport has not
  reported, the stream P3, D.
- P3 waits for the wire. D is kept behind.
- The wire progress deadline fires: `Runtime::close_overdue_wire`, or
  `Runtime::retry_deferred_publish` past 500 ms.
- The connection closes with `wire_progress_deadline` without reading what
  was decoded, and the DISCONNECT's facts are lost (state 5 of 5,
  8 states).

### The MQTT 5 non-equivalence, a decision on record

A PUBREL read while a publication waits goes ahead and is applied: its
PUBCOMP is queued, and that is a release. A PUBREL left in the prefix read
by the closing scan is not applied, so it gives no release. The same stream
therefore closes differently depending on whether the core applied the
PUBREL before the failure. With MQTT 5, a PUBACK pending and the stream
P3, R1, P4, D:

- `reach-excused`: P3 waits; R1 goes ahead and is applied; P4 and D are
  decoded; the transport fails. The scan places P3 and P4 on the two
  releases and closes with `client_disconnect` (9 states deep,
  96 states).
- `reach-refused`: the transport decodes all four packets and fails before
  the core has read any of them. The scan gives P3 the one release; R1 is
  not applied; P4 exceeds the Receive Maximum. The close is
  `receive_maximum` (7 states deep, 44 states).

This is the documented leniency, not a defect. A client's quota comes back
when it receives a PUBACK or a PUBCOMP (MQTT 5, 4.9). P4 was sent before the
client could have received PUBCOMP 1, so it is a violation in both runs. As
in the ordinary reading, the broker excuses a publication while an answer
that may free a slot is queued, whenever that answer was queued.
`CloseFactsFirst` judges each close on what was pending when it was
decided, so both runs satisfy it.

### Mutations and their replays

Each counterexample configuration is pinned, through `Scenario`, to the
sequence of a test in `runtime_tests/disconnect_behind_deferred.rs`. Two
scenario flags match the tests' set-ups:

- `whole`: the end follows the whole burst;
- `paused`: the PUBACK's progress is held until the close is decided, as
  `pause_wire_progress` does.

| Configuration | Mutation (the code before its repair) | Trace | Replay |
| - | - | - | - |
| `mut-noscan` | `NoScan`: an end or a failure decides alone | 3.1.1, P3 waits, D kept behind, the FIN: `eof`, the Will published (7 states deep) | `a_3_1_1_disconnect_behind_a_waiting_publication_and_a_fin_discards_the_will` |
| `mut-pass` | `PassTerminal`: a PUBREL passes whatever is kept behind | 3.1.1, P3 waits, D kept behind, the PUBREL of identifier zero goes ahead and decides `packet_refused` (7 deep) | `a_pubrel_read_after_the_disconnect_does_not_overtake_it`, `a_pubrel_read_after_the_disconnect_by_a_waiting_connection_does_not_overtake_it` |
| `mut-pass-applied` | `PassTerminal` | 3.1.1, P3 waits, X kept behind, PUBREL 1 goes ahead and is applied (7 deep) | `a_pubrel_read_after_a_malformed_packet_is_not_applied_ahead_of_it`, `a_pubrel_read_after_a_malformed_packet_by_a_waiting_connection_is_not_applied_ahead_of_it` |
| `mut-anyrelease` | `AnyRelease`: one pending release excuses every publication over the window | MQTT 5, one PUBACK pending, P3 waits, P4 and D kept behind, the FIN: `client_disconnect` although P4 exceeds the window (9 deep) | `one_pending_release_excuses_one_publication_over_the_window` |
| `mut-blockonly` | `BlockOnly`: a PUBREL that may not pass is kept behind and nothing is decided | 3.1.1, P3 waits, X then PUBREL 1 kept behind, the connection open: P3 waits forever for a slot whose PUBREL is parked (stuttering at state 8) | `a_pubrel_blocked_by_a_malformed_packet_ends_the_open_connection_now` |
| `mut-boundfirst` | `BoundFirst`: the full lookahead closes on the bound | 3.1.1, P3 waits, X and G kept behind, G held: `receive_lookahead_capacity` although X came first (10 deep) | `a_full_lookahead_ends_on_the_first_protocol_error_it_holds` |
| `mut-admit` | `AdmitWhileClosing`: no test of the decision before an admission | MQTT 5, one PUBACK pending, P3 waits, P4 kept behind, PUBREL 1 meets P4 beyond the window: `receive_maximum`; the PUBACK is written during the flush and P3 is admitted (9 deep) | `a_waiting_publication_is_not_admitted_after_the_refusal_of_a_later_packet` |

Notes on the replays:

- `a_pubrel_does_not_overtake_a_publication_beyond_the_receive_maximum`
  plays the stream of `mut-admit`, with a FIN and the progress held.
- `a_full_lookahead_ends_on_the_first_protocol_error_it_holds` stages the
  packets kept behind through `Peer::keep_behind`, like the lookahead tests
  of `MReadBehind`.
- `reach-scan-disconnect` shows the scan giving a DISCONNECT kept behind
  its own facts on the FIN.
- `reach-blocked-pubrel` shows a PUBREL ending an open connection on the
  malformed packet it cannot pass.
- `code-held`, `code-deadline` and the two `reach-` configurations of the
  non-equivalence have no test of their own yet.

Abstracted away, and not modelled:

- TLS and its terminal grace;
- a packet held behind a pending Open (the scan reads it);
- the byte bound and the MQTT 5 maximum packet size;
- the authorization policy;
- a DISCONNECT that raises a Session Expiry Interval of zero;
- Keep Alive;
- identifier reuse: no stream reuses an identifier, and `CHOOSE` fixes the
  order in which releases are popped;
- the store commit between an applied PUBREL and its queued PUBCOMP, taken
  as one step;
- the refusal written while the output still writes;
- what the session holds when the client comes back.

A closing reply's flush is one step (`Flush`). The terminal answers still
written during it are `FinishRel` steps.

## MSessionQuota

Two sessions, a bound of one QoS 2 exchange each (the product sets
`OwnerConfig::session_qos2_exchanges` to the window of a connection,
`MAXIMUM` = 8 in `receiving.rs`), two packet identifiers, two connection
generations.

An exchange is `Admitting` (the result of its admission is awaited, or its
first PUBREC is held behind an earlier answer), `AwaitRel`
(`SlotState::AwaitPubrel`, or a PUBREC held again for a PUBLISH received
again, `SlotState::AnswerHeld` with `resent`), `Releasing` or `Free`. All
but `Free` count. A reconnection keeps the exchanges and their original
generation; the client may send an owed PUBREL on its current connection.

Abstracted away: a PUBLISH received again for a held exchange (not a new
admission), QoS 1 exchanges (not counted by the code), the lease table and
its bytes, the store. **A wait is the absence of a step**: the model has no
waiting publication. In the runtime the publication is deferred, tried
again when a result of the store is applied, and its connection is closed
with `input_capacity` once `CAPACITY_WAIT` (5 s) passed without progress.
The model asserts nothing about that wait, nor about memory.

| Property | Statement | How it can fail |
| - | - | - |
| `PerSession` | A session never holds more exchanges than its bound. | `mut-reconnect` (`ResetAtConnect`: only the exchanges of the current connection are counted). |
| `RefusedSessionOnlyOwes` | A session whose connection was closed at the bound is at the bound and every exchange it holds awaits the PUBREL of its client, from the refusal until the client is back. It reads the connections and the exchanges only. | `mut-refusal` (`RefuseLocalWork`: refuse whatever the owner is doing). A scratch run with `Owes` also accepting a release in flight violates it too. It is what the refusal guard establishes, checked on every later state: an owner step on an exchange of a refused session would break it. It does not show that waiting is *needed* while an admission is in flight: such a wait ends in the same refusal once the admission commits. |

`reach-peer` exhibits one session full of an exchange of its earlier
connection while its neighbour releases one of its own.

## MQos0Window

A fast and a slow subscriber. Each has a window of one frame, two parking
places and an output queue of two frames; one control frame may enter the
queue of the slow one. An emitted frame holds its place of the window
after the wire write, until its receipt is applied.

The product: `QOS0_WINDOW` = 224 frames in flight per connection,
`QOS0_PARKED` = 1,024 deliveries waiting per connection, within half of
the volatile queue and of its payload limit for all connections together
(`VolatileQueue::may_park`), and `OUTPUT_SLOTS` = 256 places in the output
queue, of which `QOS0_OUTPUT_RESERVE` = 32 are left to other frames (a
compile-time assertion of `net.rs`). The finite inputs stay within the
process-wide limits, which are not modelled.

Abstracted away: the pending queue shared by all connections (`Arrive` is
the continuation taking its oldest delivery), the round-robin among ready
lanes (weak fairness of `Serve` on both lanes stands for it), expiry, a
packet too large, the end of a connection. Deliveries consumed from the
store, retained replay and transport failure have other state. Only the
fast socket and its receipts must progress; the slow one may stall for
ever.

| Property | Statement | How it can fail |
| - | - | - |
| `WithinWindow` | Frames in flight, parked deliveries and queued frames stay within their bounds. | `mut-window-flight` (`NoWindow`). It reads back the bounds the guards of `Arrive` and `Serve` test: a regression guard of those tests. |
| `ControlRoom` | Until the control frame is admitted, the queue of the slow subscriber has a place for it. | `mut-window` (`NoWindow`: data is emitted whatever the window). |
| `Ordered` | On the wire, the publications a connection is sent keep the order of their arrival. It is stated on `sent`, the wire history, which no guard reads. | `mut-order` (`NewestFirst`: the lane serves its newest waiting delivery) and `mut-pass-parked` (`PassParked`: a pending delivery is emitted without regard to those waiting in its lane). **It holds only because of those two rules**: `VolatileQueue::serve_ready` pops the front of the lane, and `Owner::plan_qos0_continue` parks a delivery whose lane is not empty. It is their regression guard, not a property the queues have by themselves. |
| `FastCompletes` | Under weak fairness of the fast lane, its socket and its receipts, the fast subscriber is sent everything. | `mut-stall` (`WaitForSlow`: nothing is taken for the fast lane while the slow window is full). |

`reach-isolation` exhibits the fast lane drained while the slow one holds
its full parking budget and has dropped a newer arrival.

In the unmutated model the test `Len(parked[p]) = 0` of `Arrive` never
decides: a lane with a waiting delivery and room is served first, so
whenever `Arrive(p)` is enabled with room, the lane of `p` is empty (1,230
states, scratch run). The code has both tests as well, and
`mut-pass-parked` removes both.

## The four invariants that were true by construction

An audit found three invariants that restated the guard of the action
they constrain through a variable computed from that same guard, and one
that follows from a single guard of the model.

| Was | Evidence | Now |
| - | - | - |
| `NoPrematureRefusal` (`MSessionQuota`): `refusal # "Premature"`, where the refusal wrote `"Premature"` exactly when `Owes(s)` was false, in a branch guarded by `Owes(s)`. | It failed under `RefuseLocalWork` (8 states) and under nothing else: with `Owes` itself changed to accept a release in flight, the unmutated configuration still passed (1,475 states). | Replaced by `RefusedSessionOnlyOwes`; the variable `refusal` is gone. The same broken `Owes` now violates it. |
| `IndependentOnly` (`MReadBehind`): `~crossed`, where `crossed` recorded `~Independent(p)` in a branch guarded by `Independent(p)`. | It failed under `AnyRel` (37 states) and under nothing else: with `Independent` changed to forget the packets kept behind, the unmutated configuration still passed (164 states). | Replaced by `NoPublishOvertaken` over `passed`, a history of positions; `crossed` is gone. The same broken `Independent` now violates it. |
| `CloseOnlyWhenPeerOwes` (`MReadBehind`): `state = "Closed" => AllOwed`, in a model where the close is guarded by `AllOwed` and nothing moves after it. | It fails under `CloseEarly` (53 states). With `AllOwed` changed to accept a PUBREC not yet written it still passed (156 states). | Kept as the regression guard of that mutant and presented as such above. It no longer goes through `AllOwed`, so the same broken `AllOwed` violates it; it still says no more than the guard. |
| `Ordered` (`MQos0Window`). | It is stated on the wire history and fails under `NewestFirst` (595 states). It is not a restated guard, but it depended on one rule only as far as the configurations showed. | Kept; `mut-pass-parked` (512 states) shows the second rule it depends on, and the table above says so. |

The scratch runs are not configurations of this directory: they change an
operator of the module itself, not the constant `Mutation`.

## Replays

`MReadBehind`. The two closing counterexamples (`reach-packets`,
`reach-bytes`) are `mqtt311_packet_lookahead_closes_only_the_blocked_peer`
and `mqtt311_byte_lookahead_closes_only_the_blocked_peer`: a full window
whose PUBREC are all written, the bound reached, one more packet, the
close with `receive_lookahead_capacity`, another client still served, and
the session resumed with its eight exchanges. The trace `mut-close` would
close in is `mqtt311_saturated_lookahead_waits_for_an_already_observed_release`
(a PUBREL already read: the connection stays open) and
`lookahead_requires_written_pubrec_for_every_live_occurrence` (a PUBREC not
written, a stale write receipt, a PUBREL read before the receipt, a QoS 1
slot: none lets the window say that only the peer can free it). The three
tests of `runtime_tests.rs` stage the packets kept behind through
`Peer::keep_behind`; they do not read them from a socket.

`MSessionQuota`. `a_session_holds_a_bounded_number_of_exchanges_across_its_connections`
drives one owner through the model's steps: an exchange left by a first
connection, a second being admitted while a third waits (`NeedCapacity`),
the close once both await their PUBREL, the client back, its PUBREL on the
new connection, a publication that waits while that release is in flight
and is admitted after it. `stale_qos2_exchanges_of_a_3_1_1_session_are_bounded_and_lose_no_publication`
plays the refusal and the recovery on the executable.
`one_session_cannot_hold_the_inbound_exchanges_of_every_client` shows the
neighbour admitted. No test drives the neighbour's PUBREL of `reach-peer`.

`MQos0Window`. `product_qos0_burst_is_paced_by_the_window_and_resumes_in_order`
gives one owner a burst for two connections, completes one write of the
first and checks that one frame follows, for that connection, the next in
order, while the second holds its window; then every write in turn.
`product_qos0_past_what_a_connection_keeps_waiting_the_newest_is_dropped`
fills the parking budget and checks which deliveries are dropped.
`a_qos0_burst_waits_for_the_output_of_its_subscriber_and_keeps_its_order`
holds the output of a subscriber of the runtime, releases it and checks
the order received.

## Correspondence

| Model action | Module | Code | Replay |
| - | - | - | - |
| `Read` | `MReadBehind` | The ingress loop of `Runtime::connections_at`: `Peer::overtakes_deferred`, then `Peer::keep_behind`, which refuses past `PeerCold::room_behind`; a PUBREL that passes reaches `Window::pubrel_observed`; `Peer::lookahead_blocked` and `Window::all_wait_for_remote_pubrel` decide the close | `only_the_pubrel_of_another_exchange_goes_ahead_of_a_waiting_publication` (what passes, both bounds), `mqtt311_packet_lookahead_closes_only_the_blocked_peer`, `mqtt311_byte_lookahead_closes_only_the_blocked_peer`, `mqtt311_saturated_lookahead_waits_for_an_already_observed_release` |
| `WriteRec` | `MReadBehind` | `Runtime::written_complete`: `Window::pubrec_written` | `lookahead_requires_written_pubrec_for_every_live_occurrence` |
| `FinishRel` | `MReadBehind` | `Peer::receiving_complete` (`Window::complete_frame`), from `Runtime::wire_progress` and `Runtime::written_complete` | `a_3_1_1_client_with_more_qos2_exchanges_than_the_window_completes_them_all` |
| `Resume` | `MReadBehind` | `Runtime::retry_deferred_publish`: `Window::publish_qos` succeeds | `a_3_1_1_client_with_more_qos2_exchanges_than_the_window_completes_them_all` |
| `Terminal` | `MReadBehind` | The end of a run of the model | Not an action of the code |
| `Read` | `MReadBehindEnd` | The two reading loops of `Runtime::connections_at`: what was kept behind once no publication waits, else the held packet, else the lane. A PUBREL first meets `Runtime::blocking_decision` (`Runtime::close_on_blocking_decision`, `Runtime::read_deciding_packet`), then `Peer::overtakes_deferred` and `Peer::keep_behind`. Any other packet goes to `Runtime::packet_at`, which defers a publication or refuses it (`Runtime::refuse_receive_maximum`) | The replays of `mut-pass`, `mut-pass-applied`, `mut-blockonly` and `mut-admit`; `a_pubrel_does_not_overtake_a_publication_beyond_the_receive_maximum` |
| `InputEnded` | `MReadBehindEnd` | `Incoming::InputEnded` taken in order: `Runtime::on_input_ended` and its scan `Runtime::take_up_decoded_prefix` (`Runtime::judge_prefix`); else the end's facts (`PeerCold::input_end`) and `Runtime::begin_closing_flush` | `a_3_1_1_disconnect_behind_a_waiting_publication_and_a_fin_discards_the_will`, `one_pending_release_excuses_one_publication_over_the_window` |
| `TakeFailure` | `MReadBehindEnd` | `Runtime::close_at_transport_end`: the scan, then `Runtime::close` | `a_3_1_1_disconnect_decoded_before_a_reset_discards_the_will`, `a_publication_beyond_the_receive_maximum_decoded_before_a_reset_publishes_the_will` |
| `Lookahead` | `MReadBehindEnd` | `Runtime::cold_peer_prelude`: `Peer::lookahead_blocked`, `Window::all_wait_for_remote_pubrel` and `Runtime::blocking_decision`; else the close `receive_lookahead_capacity` | `a_full_lookahead_ends_on_the_first_protocol_error_it_holds`; none yet for `code-held` |
| `WireDeadline` | `MReadBehindEnd` | `Runtime::close_overdue_wire` and the deadline branch of `Runtime::retry_deferred_publish` | None yet (`code-deadline`) |
| `Resume` | `MReadBehindEnd` | `Runtime::retry_deferred_publish`, which admits nothing once the close is decided | `a_waiting_publication_is_not_admitted_after_the_refusal_of_a_later_packet` |
| `WriteRec`, `FinishRel` | `MReadBehindEnd` | As in `MReadBehind`; `FinishRel` also runs during the closing flush | `a_waiting_publication_is_not_admitted_after_the_refusal_of_a_later_packet` |
| `Flush` | `MReadBehindEnd` | The closing flush reaches its target (`Connection::flush_complete`) and the connection retires | `the_closing_scan_writes_the_refusal_of_its_decision_on_a_half_close` |
| `Decode`, `PeerEnd`, `Fail` | `MReadBehindEnd` | The transport decodes a packet into the lane; the peer's FIN (`Incoming::InputEnded`); a reset or a failed write | Every replay above, through `burst_then_end` in `disconnect_behind_deferred.rs` |
| `Terminal` | `MReadBehindEnd` | The end of a run of the model | Not an action of the code |
| `Publish` | `MSessionQuota` | `Owner::plan_admission`: the QoS 2 slots of `slots_by_session`, `OwnerConfig::session_qos2_exchanges`, `CloseReason::CapacityExceeded` or a `NeedCapacity` | `a_session_holds_a_bounded_number_of_exchanges_across_its_connections`, `stale_qos2_exchanges_of_a_3_1_1_session_are_bounded_and_lose_no_publication` |
| `CommitAdmission`, `CommitRelease` | `MSessionQuota` | The result of the store applied to the slot: `SlotState::AwaitPubrel` (or a held answer); the slot removed at the end of a release | `a_session_holds_a_bounded_number_of_exchanges_across_its_connections` |
| `Rel`, `Reconnect` | `MSessionQuota` | A PUBREL of the current connection for an exchange of an earlier one; a CONNECT that resumes the session | `a_session_holds_a_bounded_number_of_exchanges_across_its_connections`, `stale_qos2_exchanges_of_a_3_1_1_session_are_bounded_and_lose_no_publication` |
| `Arrive` | `MQos0Window` | `Owner::plan_qos0_continue` on the oldest pending delivery: `VolatileQueue::promote_front_to_inflight`, `VolatileQueue::park_front_pending` within `VolatileQueue::may_park`, or `VolatileQueue::drop_front_pending` | `product_qos0_burst_is_paced_by_the_window_and_resumes_in_order`, `product_qos0_past_what_a_connection_keeps_waiting_the_newest_is_dropped` |
| `Serve` | `MQos0Window` | `Owner::plan_qos0_continue` on `VolatileQueue::front_ready`, applied by `VolatileQueue::serve_ready` | `product_qos0_burst_is_paced_by_the_window_and_resumes_in_order` |
| `Control` | `MQos0Window` | `ConnCore::try_send_outgoing` for a frame that is not a volatile QoS 0 publication; the room is `QOS0_OUTPUT_RESERVE` | No deterministic replay: no test fills the window and then sends a control frame; the room is a compile-time assertion |
| `Write` | `MQos0Window` | The socket task takes the queue in order (`ConnCore::pop_outgoing_batch`) | `a_qos0_burst_waits_for_the_output_of_its_subscriber_and_keeps_its_order` |
| `ApplyWritten` | `MQos0Window` | The receipt of the write applied by the owner: `VolatileQueue::remove_inflight` | `product_qos0_burst_is_paced_by_the_window_and_resumes_in_order` |
| `Idle` | `MSessionQuota`, `MQos0Window` | Stuttering: a client that sends nothing, a socket that stalls | Not an action of the code |
