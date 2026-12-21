# Lot 16 — hardening

**Report of 19 December 2026.** Lot 16 ran from 8 to 19 December 2026 on
the integration branch `dev/lot16`, from the lot's base `6d6cdc64` (the head of
`dev/lot15` at the close of Lot 15: `7e9bbc9c` and the commit of report
0053) to `934d39db9` (547 commits). `dev/lot16` stood at `f4525a36` (495
commits) from 14 December; the 28 commits after it repair defects found
by the end-of-lot verification and its follow-ups (sections 2.12 and 5),
and `dev/lot16` moved to `034d85a18` (523 commits) after its gate on 17
December (section 7.3). The 24 commits after `034d85a18` port three
repairs and hardenings found by the concurrency verification of Lot 17 in
mechanisms both lots share (section 2.13); `dev/lot16` was moved to
`934d39db9` after the final gate of section 7.4 and the replays of its two
claims that the full conformance run did not certify.
Nothing of it is on `main`. Its subject is
hardening: what ends a connection and in which order its last frames
leave; the broker's behaviour at its production limits; the capacity line
and the log checkpoint rotation, both left out of Lot 15; a mechanical
check of the inbound registry; the selection of lifecycle operations; the
serving mode a plain TCP listener gets by default; the deadlines a
connection is charged with when the broker reads late; and a measurement
instrument that resolves changes of one or two per cent. Raw outputs and
helper scripts stay outside the repository; every number below is copied
from the output that holds it.

## 1. Scope and state

| Branch (on `origin`) | Head | What it holds | State |
| - | - | - | - |
| `dev/lot16` | `f4525a36` during the earlier verification, `034d85a18` from 17 December, `934d39db9` at the close | The lot (sections 2 to 6) | Integration branch; each batch pushed after its gates (section 9); verifications of section 7 |

Two lines were closed without integration and are kept as commits only:
single-owner queues without locks (`9fcee3e0`, section 3.4: negative) and
the previous mechanism for set-aside opens (`bca58fa6`, section 2.8:
superseded).

Not in scope: the delivery shards (`--delivery-shards K`, K > 0) beyond two
defects repaired in passing (section 6); TLS in the single-owner mode; a
release. The serving-mode default changed at the end of the lot (section
2.11).

## 2. What was hardened

### 2.1 The end of a client's input: the half-closed transport

**The defect.** After a client's DISCONNECT over TLS the broker closed the
connection without close_notify; libmosquitto, which half-closes right after
its DISCONNECT, then ended with an unexpected end of stream
(`mosquitto_sub -E` exits in error). It was found by playing an on-demand
reception against the real client (section 6, row 1). The transport read the
DISCONNECT and the FIN in one turn and retired with `tls_eof` before the
core's close. Plain TCP had the same window: a final reply the core queued as
the peer sent its FIN (a refusal, a take-over's 0x8E, the DISCONNECT 0x81
after a refused header) was dropped with the transport (section 6, row 2).

**What did not converge.** A first repair sent close_notify on a list of end
codes and wrote what was left in the outgoing lane inside the task's end.
Two independent readings found that this re-implemented the output path
without its guarantees (shard completion routing, retried receipts, write
budgets, the core's ordering); the repair was not integrated.

**The rule.** The end of the peer's input is not the end of the transport
(record 0076, accepted 13 December, `cb5006a5`). The transport stops
reading, appends `Incoming::InputEnded { code }` behind every packet it
decoded, and serves only its output until the core closes it; close_notify
is sent at the core's close only, on a healthy session with nothing left to
write (`61a97cb6`, `e82e6ccb`; a connection whose output was blocked never
took the end, found by the full suite: `b049d3e2`). The pattern already
existed for a refused header (`Incoming::Refused`). No core, contract or
registry change.

**Evidence.** `tests/half_close_wire.rs` (both serving modes) and
`tests/tls_close_wire.rs` (a strict rustls client, which read an unexpected
end before the change); the packaged sensor demonstration of the receptions,
which failed on the defect, passes. The bounds of an ended transport are stated
per state in record 0076: no timer of the transport retires an ended
transport the core leaves idle; what bounds it is the core's state of the
connection.

### 2.2 Terminal outcomes and traces

**The invariant.** Readings of the half-closed transport found that each
layer kept its own partial view of what was in flight and of when the
connection died: an ordinary reply queued in the same drain as the end was
cancelled; with a full progress lane a cancellation abandoned the stalled
reports, including a Complete for bytes already written (older than the
lot); a shard's frame written whole could be reported Failed; a QoS 0 close
could sweep as refused a frame whose Complete sat past the lane's slots;
the close instant was not latched on every branch (a delayed write shifted a
finite session expiry). Two rounds of local repairs each found the same
class one layer deeper. The lot then stated the invariant before code:
**exactly one terminal outcome per admitted frame, once, in order, whatever
ends the transport**, and made it true by construction:

- one router for a transport's receipts, used by the normal flush and by the
  task's end (`ConnCore::route_written`); a per-transport watermark over every
  admitted frame, a frame asking for no receipt included
  (`OutgoingState::admitted`, `ConnCore::advance_published_seq`,
  `ConnCore::arm_flush`); the end's wake-up on its first setting (`743daf13`);
- a close reads every receipt before it fails a frame, waits for its
  transport while any tracked frame of the connection remains, and its close
  facts are latched once (`552724a7`, `81e25ed8`; record 0076 points 5 to 7);
- a single frame whose last byte left before its deadline was observed is
  reported Complete (`9cf69d37`; the defect was older than the lot: its
  witness fails on `60c7faa1`); the end of a peer's input reserves its close
  facts before the queued inputs are applied (`8fae69f1`, `f024ff2a`); a
  take-over latches the incumbent's session clock at its decision
  (`dfa441dd`, `ebcdf94e`).

The test-only forcing of a receipt was removed: the witnesses run the
production path that asks for none. Each witness failed first for the
reason of a mutation of the model (section 4): a shard PUBREL reported
failed although written; a QoS 0 frame reported refused although written; an
untracked PUBLISH and a shard PUBREL lost at the peer's end; a session expiry
of 70 s instead of 60 s; `write_timeout` recorded instead of
`malformed_header` (`runtime_tests/input_end_flush.rs`, the transport tests
of `net.rs` named in record 0076).

**Traces.** The trace recorder (`model-trace,test-hooks`) had not compiled
since `61a97cb6` and no gate built that feature combination; repaired
(`3857cfa4`) and the lint added to the gates. Once it ran, the three
`takeover` traces were judged malformed. The commit that changed the verdict
is `552724a7` (a close reads every receipt before it fails anything); the
wrong side was the trace checker, narrower than the model (it cut a take at
its first Failed, while the model's `CoreCollect` takes the lane's head
whatever came before), plus a recorder gap (`Runtime::close` loaded
`is_finished()` without recording it). Repaired (`5600267c`, `feb12d2e`,
`edd945fa`); `check_trace.py --record` passes with every fixture as declared.
Not a product defect. CI runs that step on pushes to `main` and on pull
requests only, so the work branches had never run it.

### 2.3 The decoded prefix, up to what decides a close

**The defect.** A normal DISCONNECT parked behind a publication waiting for
the client's window, then overtaken by the end of the client's input, gave a
close as a loss: the Will was published after a clean DISCONNECT
(MQTT-3.14.4-3). Found by reading, reproduced by runtime witnesses for MQTT
3.1.1 with a FIN, 3.1.1 with a reset and MQTT 5 with a FIN (the MQTT 5 reset
form does not reproduce and is kept as a guard) and by the wire file
`tests/disconnect_behind_wire.rs`; repaired (`af0163b8`).

**The rule** (record 0076 point 5, amended 13 December, `7af6b995`, and its
stated limit, `5a4cba28`). A failure of the transport or the end of the
peer's input follows every complete packet the transport queued before it.
Deciding such a close with no facts latched, the core reads that prefix once,
in order, with the ordinary decoder and the checks that need no owner or
store state, admitting none of it: the first protocol error decides, as a
loss; else the first valid DISCONNECT decides, with its own facts. No wait,
timer or second close decision is added. The closing scan admits no pending
publication, SUBSCRIBE or UNSUBSCRIBE.

**Convergence.** The first implementation kept a scan beside the ordinary
reading; four successive readings each found the two paths disagreeing on
some packet (a PUBREL overtaking a parked DISCONNECT or a publication
already beyond the possible window; a held packet that does not decode
skipped; one possible window release excusing two excess publications; a
liveness regression where a PUBREL parked behind a packet that does not
decode kept the connection open with nothing to end it). It converged when
the early decision became the ordinary path's own: one judgement of the
decoded prefix whose window is the ordinary reading's (`a797b362`), the
deciding packet read by the ordinary path (`d26f2633`, `606d9ce6`), an ended
output lane closing after what the transport decoded (`6d169f73`,
`6fc39e6b`), the authorisation policy applied behind a pending Open too
(`1cd8bf89`), nothing admitted once the close is decided (`6efe91b8`; before
it, a waiting publication was admitted and delivered after the refusal), a
full look-ahead ending on the first protocol error it holds (`1380112a`).
Wire evidence: `tests/prefix_policy_wire.rs`.

**What decides a close.** An exhaustive search of an extended model
(`models/flow-pressure/MReadBehindEnd`, section 4) then found the property
false on the integrated code at `606d9ce6`: MQTT 3.1.1, the window full, the
packets kept behind a waiting publication at their bound (32), a DISCONNECT
held for want of room: the look-ahead check closed as
`receive_lookahead_capacity` and published the Will, whereas a transport
failure from the same state gave `client_disconnect`. By reading, the wire
progress deadline did not go through the judgement either. Witness
`b9539c17`; repair `1eb2a954`: one function decides every close the broker
decides for its own reason (`Runtime::close_decided`, which first runs
`Runtime::take_up_decoded_prefix`: what is kept behind, then the held
packet, then the transport's lane, in reception order). It serves the full
look-ahead, the wire progress deadline, the connection deadlines (Keep
Alive), the shutdown, the shard attachment faults, a delivery over the
client's maximum packet size, and a take-over (judged before its notice is
written). The model with the switches flipped passes (`5a37739b`).

Witnesses for the four own-close forms that had none (Keep Alive, shutdown,
take-over, oversized delivery, the last through the loop and through a
delivery thread's notice) and the two MQTT 5 traces where the client is
treated more leniently are integrated (`47c30c04`); each fails with the
judgement removed. They show that a take-over behind a kept DISCONNECT sends
the old connection no 0x8E and the DISCONNECT's zero expiry ends the
session; no workload reaches the oversized-delivery close sites (the owner
discards such a delivery before it is emitted): they are guards.

**Every close code, judged or not.** The rule: a close is judged against
the decoded prefix whenever its reason is not a packet the core has already
read; a reason that is such a packet comes, in reception order, before
everything still waiting, so there is nothing ahead of it to judge. A
survey of every close code (from the literals passed to the close
functions, the sink's close list, the delivery threads' notices, the owner's
close reasons and the transport codes) gives:

| Code | Judged? |
| - | - |
| `client_disconnect` | The client's own decision, and the outcome the judgement selects |
| `keep_alive`, `connect_deadline`, `input_capacity` (capacity-wait deadline) | Judged (`peer_deadline_check`). With no CONNECT read there is nothing to judge |
| `input_capacity` (requeue) | Not judged: the refused input was read before anything waiting |
| `receive_lookahead_capacity` | Judged |
| `wire_progress_deadline` | Judged (both sites) |
| `shutdown` | Judged |
| `session_taken_over` | Judged (`start_takeover`, `takeover_close`, `shard_close`) |
| `shard_attach_without_revision`, `shard_attached_twice` | Judged |
| `outgoing_packet_limit` | Judged for deliveries; not judged for the SUBACK or UNSUBACK of a SUBSCRIBE already read that is too large |
| `outgoing_encode_failed` (delivery thread) | Judged |
| `outgoing_queue_full` | Judged when the output lane has ended; not judged for an answer to a packet already read that cannot be encoded within the client's maximum. A full output never closes: it is backpressure |
| `failure_without_wire_ack` | Not judged: the acknowledgement of a packet already read |
| `capacity_exceeded` | Not judged: decided on an inbound publication already applied |
| `protocol_error` | Not judged: the owner's close on a packet it already applied |
| `outcome_unknown` | Never produced: declared, never constructed (dead code, to remove) |
| `session_refused`, `session_request_limit` | Not judged: decided on the CONNECT itself (no session, no Will) |
| `second_connect`, `packet_refused`, `packet_before_connack`, `tls_principal_missing`, `not_authorized`, `receive_maximum` | Not judged: a protocol error established on a packet already read; each is also the outcome when the judgement's deciding packet is read by the ordinary path |
| `packet_too_large`, `malformed_header` | Not judged: established on the packet or header itself |
| `closing_flushed` | Not a decision: a flush completing for a close already decided |
| `reader_closed`, `writer_closed` and every transport code | Judged: they reach the core only as a transport's end or failure |

No code that closes without the judgement was found to need it: none is a
defect. Not witnessed: a real oversized delivery reaching its close site;
`mut-nolane` of `MReadBehindEnd`. The text of record 0076 point 5 still
names only a failure of the transport or the end of the peer's input; its
amendment for the closes the broker decides for its own reason is not yet
written (section 8).

### 2.4 Behaviour at the production limits

Every production limit that the frozen receptions no longer exercised (they
were sized for the earlier quotas of record 0051) has a wire test against the
real executable at the production value, on both sides of the limit, with the
capacity usable again after release (`tests/limits_wire.rs`, `a296b120`):
`references_at_their_limit` (the 65 536th accepted, the 65 537th refused
0x97), `receipts_beyond_their_slot_count` and
`receipts_live_window_over_four_slot_counts` (on demand),
`retained_topics_at_their_limit_under_message_expiry` and
`every_expired_retained_slot_comes_back`, `a_will_with_the_session_store_full`,
`a_will_at_the_destination_limit`, `wildcard_fanout_at_the_destination_limit`,
`output_pressure_on_a_wildcard_destination`, `the_tls_handshake_limit`,
`the_tls_connection_limit`, `a_retained_will_at_the_retained_and_destination_limits`.
The receptions' cases sized by the old quotas are counted as named
non-exercises (`tools/count_not_exercised.py`), never skipped silently.

Two product defects were found there (section 6, rows 6 and 7):

- **A reconnect behind its own deferred retained Will was never answered.**
  Not a wait cycle: a missed wake-up. A Will deferred for fan-out waited for
  its retry deadline (`resolution_delay`, 10 s in production), longer than the
  3 s CONNECT deadline, because a route removal owed no new read of the Will
  inventory. Repaired in the core (`efcc3b6f`; witness
  `a_reconnect_waits_for_a_retained_will_at_the_retained_and_destination_limits`,
  on demand). A Will refused by the store for a capacity had the same missed
  wake-up, which record 0071 stated as the rule; the rule was revised (a Will
  refused for a capacity is read again at its retry deadline or as soon as
  the core's `Owner` observes a release of that capacity, whichever comes first; a
  fenced Will keeps the delay; record 0071 amended, `2314f2b3`; code
  `adafa093`, `d4e7f890`). Cost on the healthy path: 5 instructions in total
  for 256 QoS 1 deliveries (measurement P, section 9).
- **A CONNECT starved behind a mass expiry.** With the session store full,
  once 4 095 sessions expired together a newcomer's CONNECT got no CONNACK
  and was closed by its 3 s CONNECT deadline: lifecycle operations were
  applied one at a time for the whole broker
  (`session_expiry_with_the_session_store_full`, on demand). The writer and
  the store already grouped lifecycle commands; the serialisation was in the
  core (each lifecycle planner required an empty lifecycle) and in the
  runtime's input priority. Repaired by lifecycle operations of disjoint
  entities sharing a store group, a drain barrier for waiting route
  admissions, four places kept for opens and 16 expiries per pass
  (`bc11b83f`, `8bb300af`, `de7da06b`, `4ee526c1`; record 0069 section 3 and
  record 0030 amended, `70ba2987`, `f0d59259`). The rule was chosen from a
  model (section 4). A reconnect waiting for its own pending Will during an
  expiry wave could still be closed by its CONNECT deadline; repaired by the
  barrier raised for it and the Will read going first on an idle lifecycle
  (`f1951138`). Record 0069 states the cost and what stays open (an owed Will
  read that no CONNECT waits for can be delayed to the end of a wave).

Two documentation findings: at the TLS handshake limit the product holds a
connection back in the listener's backlog instead of refusing it, a change
made in `bf7d72ee` (20 November) that no decision record states (now
described in `docs/product-tcp.md`, `8d8e4da3`; the record that states it
is not yet written, section 8); `ready` does not announce the reference
limit.

### 2.5 The capacity line

The capacity line of Lot 15 (reservation before emission, the release
continuation, a closing record per generation) is integrated (`83a1db7c`,
119 commits on `a5e70475`). Its two blocking findings from Lot 15 were
repaired with witnesses first on its own base, then ported: a successor
could resume a session already expired with Session Present 1 (every finite
detach now gates the successor until it is in the lifecycle order,
`90dd32f9`); after a definitive refusal the runtime dispatched before
returning the fatal result, so a nested close could submit the successor's
open (`63ee34a9`). The gate is not redundant with the base's rules: an
isolating witness fails with it reverted
(`a_successor_waits_behind_a_finite_detach_refused_for_a_non_open_place`).
A PUBREL recorded for want of effect slots gets its PUBCOMP once room
returns (`e998f0c4`).

The core half was ported first, with the mechanical checker extended to the
requested release, the release continuation and its wake, and required at
zero findings with no allowlist (section 4). The closing record was re-read
against the terminal-outcome close of section 2.2 before the runtime half
was ported: no disagreement of rules. Defects met during the port:

- a seal removed deferred route packets without their count
  (`deferred_route_packets_out_of_step` in thirteen of the line's own seal
  tests; `caa7c7cd`; the port's own);
- on the integration branch itself, three defects of the dispatch tail
  (section 6, rows 13 to 15).

Cost on the delivery path (measurement N): within the floor in every cell;
instructions grow by 1.34 % (single owner, QoS 0), 1.63 % (single owner,
QoS 1) and 2.49 % (threaded coordinator, QoS 1), all real by the rule,
offset by a higher IPC; the step loop `Runtime::drain_inputs` grew from
29 428 to 35 608 bytes (section 3.3, step loop).

### 2.6 The log store's checkpoint rotation

The rotation parked in Lot 15 (rotate before the checkpoint into a transient
`.mlog.next`, a background worker writes the image, promotion by rename, a
seal as the format fence) was absent from the integration branch and was
ported as a reconciliation, not a redesign. Its defects were repaired, each
with a witness failing first: files named like the store's temporaries
removed (`dc6903f1`); an uncommitted frame left past the end not cut at a
checkpoint (`04259c19`); a repair left by the last promotion
(`5835daca`); a seal one bit away from the unsealed flags (`28591813`); a
delayed creator (`ff51873e`); an events path inside the temporary directory
(`cf44f1ae`). Stores written before the rotation open unchanged; a binary
without it refuses a sealed store with `UnsupportedLogFormat` (record 0075,
accepted 13 December, `870fdfc4`).

Five reading rounds then hardened its file handling. The findings and their
repairs: a temporary directory adopted without an owner or mode check and an
image installed by name, so that another local user could have a forged
checkpoint promoted (`a9045951`); the removal of an earlier binary's images,
added on a first reading's suggestion, could delete an operator's
standalone SQLite backup of that name (now left and reported once,
`49484014`; event `log_store_leftovers`); a failed identity read taken as "no
identity" (`eba75f62`); recovery and a fresh log promoting by name
(`e56bcac9`); a torn ownership record blocking every later open
(`60d10881`); adoption of a directory holding only a staging file could
write into an operator's hard-linked file (`ec6814a8`); a write at the log's
cap joining the image worker, so one hung image write blocked the only
writer (`2a8d9419`, `84453686`); maintenance refused at the cap ending the
coordinator (`2a255aed`); a name collision of the temporary directory after
a stop when the broker is process 1 (`626f4d3c`); a failed image write
treated as a temporary refusal and never reported (`bea0cac0`).

The rule for a failed image write was settled after two rounds of
independent readings that first disagreed: while the rotation remains
recoverable, maintenance refused at the cap is deferred, including during a
run of failed image writes; the broker keeps serving; it reports the first
failure with its cause, the entry into refusal at the cap, every 30 s, and
the recovery once (`79214320`; record 0075). A first choice of an
immediate stop was withdrawn: a stop becomes a restart loop when recovery
needs the missing space (an open at the cap with its checkpoint not
installed and the temporary directory unwritable is refused, both segments
kept, by test). Two new operator event kinds, `log_store_leftovers` and
`log_checkpoint_stalled`, and a detail on `log_checkpoint_failed`; the event
schema file is unchanged.

Not established: the uid branch of the adoption check has no test (it needs
another user); the window between the identity check and the rename is
narrowed against the same user, not closed; the renames without replacement
exist only with glibc (stated in record 0075); no live executable run of the
failure reports; no real power loss.

### 2.7 Receptions, the event contract and a refused start

Every on-demand reception was played (the frozen-receptions workflow, which
Lot 15 had not run). The drifts behind their failures were repaired on the
reception side, each traced to an intended product change (probe bounds read
from the schema; SQLite schemas 14/15; batched writer reports; PUBACK reason
0x10 under record 0049; Request Response Information accepted; a `$share`
filter refused with 0x9E; the default event level). They found:

- a contract mismatch: the product's `ready` event carried `single_owner`
  (since `404299f2`, Lot 12) and `store_result_undecided` carried
  `command_kind: "Resolve"` (since `a62ab79e`), neither admitted by the closed
  v1 schema. The schema was amended (record 0077, `f8ef2610`);
  `tools/test_product_event_details.py` now starts the real executable in six
  serving modes and compares the names the code can emit with the schema
  both ways;
- the TLS close defect of section 2.1;
- a broker refusing a corrupt store at start-up journalled
  `shutdown_incomplete {code: writer_stop_unconsumed}` instead of `stopped`
  (since `5ca82b24`, Lot 14, applied literally where the writer never
  accepted a command); repaired (`04577fa4`), with the converse guard (a
  serving writer that ends without answering its Stop is still incomplete);
- two controls of the receptions no longer detected their defect: one no
  longer compiled against the cached retained inventory; the other's planted
  defect had stopped being a loss by design (record 0065): it now also cuts
  the wake that carries the work. Controls are replaced, never deleted.

No misbehaviour of the reference client library was found.

### 2.8 The selection of lifecycle operations

Lifecycle operations are the session opens (each CONNECT), the closes, Will
ends and detachments of a connection's session (each loss of a transport or
DISCONNECT), and the expiries of detached sessions whose interval passed.
After section 2.4 they share up to 16 places in the lifecycle, at most 12 of
them for operations other than opens, and some of them need the lifecycle
empty (an exclusive open, a route publication). Which waiting operation goes
next is the subject of this section. The selection is integrated
(`65d00e7d`), with a small cleanup (`df94a666`: a set whose last member is
disposed of is still dispatched at once; one read recorded per hold; an
`Option` instead of a vector per decision; stale comments) and the removal
of its cost on the publication path (`795a1969`, below).

**The diagnosis.** Two kinds of work compete for the places. Interactive
work is work somebody waits for: a client behind its 3 s CONNECT deadline,
third parties behind a Will, a reconnect behind its predecessor's close.
Background work is work nobody waits for: due expiries, possibly thousands
at once. The requirement is a scheduling one and had not been stated as
such: interactive work must not wait behind background bulk, background
work must still progress, each class keeps its arrival order, and a waiter
needing an empty lifecycle must get one. It had instead been met case by
case. The integration branch keeps several lanes, each with its own order,
rotation on refusal and per-pass budget. A first repair of the measured
cases added an ordered queue of set-aside opens, a priority, a drain, an
ends turn, an alternation between closes and expiries, per-pass cursors and
two kept flags refreshed at a dozen sites. It flattened every measured
table, and yet each of three reading rounds found new defects, the last an
infinite busy pass and two starvations (`bca58fa6`, not integrated).
Every finding was an inconsistency between two pieces of that state. The
tables pinned a few schedules and the model checked the policy on an
abstraction that left the mechanism out, so both stayed green while the
mechanism was wrong. The principle adopted: one decision, one function,
over explicit state; nothing derived is kept unless a check recomputes it.

**The one function** (`runtime/lifecycle_queue.rs`). `plan()` is a pure
function of who waits and what is live. It returns Admit, with a set of
operations, or Hold, or nothing. The set is formed at once when the
lifecycle is empty, and nothing joins it while the other class has an
eligible operation waiting. Its only memory is two kept bits (`Turn`): the
class that leads the live group, and whether the background leads the next
one. Without the second bit no choice serves both classes: a choice that
reads only the waiting and live sets must prefer the interactive class on
an idle lifecycle, and then prefers it for ever. An operation that cannot be
admitted stays where its key puts it, and a held choice changes nothing.

Three paper readings of successive forms came before any code. They found
that nothing closed a cohort, so the leading class could refill every freed
place; that the open reserve was wasted; and that an admission made outside
the function reversed the turn. Each was repaired in the specification.

**The exhaustive exploration and its bounds** (`runtime/lifecycle_queue/tests.rs`
and `detail.rs`, `87049094`, `be231e75`). The function passes in two
models, with no counterexample to its stated claims and no reachable cycle
that waits for ever.

- The first model has 3 places (1 kept for opens) and 3 clients. It covers
  every kind of operation, answers one at a time in any order, a set partly
  refused, fences, reissues, drops and every external flag. Each member of
  a set is checked against the owner's admission rule with the members
  before it.
- The second model adds unsettled closes, one total order, re-keying,
  parking, connection identity and a room of 0 to 3. It runs 3 clients to
  depth 4 and 2 clients to depth 5.

The exploration is calibrated. On an earlier candidate it found unaided the
wasted reserve, an open passing its own client's close and a fair
unbounded-wait cycle. It also finds five deliberately wrong variants, each
with a shortest trace.

What it does not cover:

- the owner's admission predicate is re-encoded, not the owner's own;
- commits and the wall clock;
- answers arriving between two admissions;
- the scan bound;
- more than 3 places and 3 clients;
- the runtime's own hooks.

**The wiring** (`439408d2`, with `f47acd87`: the owner says how a waiting
operation would join the live flights). One `LifecycleQueue`
(`runtime/lifecycle_queue/waiting.rs`) holds every waiting lifecycle
operation, and `plan()` decides, walked over the real containers by
`LifecycleQueue::decide`.

The queue's order:

- opens wait by the number of their CONNECT;
- close, Will end and detach intents wait by their arrival, or by an earlier
  CONNECT of their client still outstanding;
- a close comes before an open of the same number;
- expiries wait in the order they fell due;
- an intent whose generation cannot yet close waits unsettled, ahead of
  every younger operation sharing its client, session or connection;
- opens and expiries of a session whose close waits are parked until that
  close leaves.

Deleted:

- the expiry lane;
- the lifecycle closes of the closing lane;
- opens set aside, with all their release and re-insertion code;
- the tests that pinned the old counts (`parked_open_fairness.rs`).

A transport's close that needs no store work stays in the closing lane, in
arrival order. The repair of the deferred route retry goes with the wiring
(`b370b833`): a deferred PUBLISH, SUBSCRIBE or UNSUBSCRIBE is retried when
the lifecycle can be empty, not after every answer. With it, retries
refused again fall to none
(`a_deferred_publication_is_not_retried_while_the_lifecycle_stays_live`).

Two points are kept for judgement and are not special cases. First, the
CONNECT gate stays before the queue: an open is created only once its Will
check has answered and its predecessor's close intent is in the lifecycle
order. An independent reading judged this a legitimate protocol
prerequisite. Second, the transport's close without store work may be
applied on either side of the lifecycle close of its generation.

**The standing guard: test-build checks.** In every test build, the runtime
checks itself at four points:

- each decision is recomputed by the pure `plan()` from the real queue, the
  owner's live flights and fenced ends and the same conditions, and
  compared (`LifecycleQueue::check_decision`);
- the two bits are recomputed from the transition of every step
  (`Runtime::check_lifecycle_bits`);
- at every drain's end the queue's indexes are checked
  (`LifecycleQueue::check_consistent`), and the recomputed decision must
  admit nothing unless a plan is owed (`Runtime::check_lifecycle_idle`:
  `lifecycle_idle_with_admission`); a kept hold must still be a hold
  (`Runtime::check_lifecycle_held`);
- any step that raises the live lifecycle without being a planned member,
  or a fenced end issued again at its deadline, fails the test; and a
  member the owner refuses fails the test unless the test forces that
  refusal (`Runtime::lifecycle_member_refused`).

The whole runtime library runs under these checks: 995 tests, none failing
with `test-hooks` at `65d00e7d`.

**Tables before and after**
(`runtime_tests/lifecycle_tables.rs`,
`the_oldest_eligible_operation_waits_a_bounded_time_in_six_set_ups`, which
prints them and fails beyond the claims). Each table measures one operation,
the oldest eligible one, with K = 1, 4, 16, 64 competitors:

- *groups* is the number of groups committed while that operation waited;
- *other-class admissions* is the number of operations of the other class
  admitted after it arrived.

"Before" is the mechanism of the integration branch with the deferred-retry
repair, measured on `b370b833` with this test, its three helpers rewritten
for the containers of that mechanism (the queued expiries, the closing
lane); "after" is the wired `plan()`, measured on `934d39db9`. Each side
was run three times and gave the same figures each time.

| Set-up | Before: groups / other-class admissions | After |
| - | - | - |
| 1. Exclusive open during expiries | 1, 1, 2, 6 / 0, 0, 4, 52 | 1, 1, 1, 1 / 0, 0, 0, 0 |
| 2. Resume under the route barrier, a PUBLISH every group | 1, 1, 2, 2 / 0, 0, 4, 12 | 1, 1, 1, 1 / 0 |
| 3. Resume while another client's CONNECT waits for its pending Will | 1, 4, 16, 64 / 0, 3, 15, 63 | 1, 1, 1, 1 / 0 |
| 4. Resume among arriving opens, 16 per group | 0, 0, 0, 0 | 1, 1, 1, 1 |
| 5. Close queued after an expiry wave | 0, 0, 1, 1 | 1, 1, 1, 1 / 0 |
| 6. Expiry behind a stream of closes | 0, 0, 0, 0 | 1, 1, 1, 1 / 0 |

After the wiring, the oldest eligible operation waits at most one group in
every set-up, whatever K. The cost is that set-ups 4, 5 and 6, which used to
join the group under way, now wait for it to end. For set-up 4 this is the
open direction of record 0069 (section 8). The two bounds for an operation
arriving behind its own class are measured too
(`the_oldest_eligible_operation_behind_its_own_class_waits_two_groups`):

- an exclusive open behind a live open, with 16 expiries due, waits 2
  groups, with 12 expiries admitted after it;
- an expiry behind 12 live expiries, with 16 opens waiting, waits 2 groups,
  with 16 opens admitted after it.

Other measurements of the wiring:

- **Scan bound.** With 4 102 expiries waiting and 6 live, a decision
  inspects 12 entries, and at most 12 over 171 groups
  (`a_decision_walks_a_bounded_number_of_waiting_operations`).
- **Hot path.** With nothing waiting, 100 publications make no lifecycle
  decision (`a_publication_with_nothing_waiting_costs_no_lifecycle_choice`).
  This was not enough: the end-of-lot comparison (measurement Q, section
  3.5) found the wiring costing on a publication with nothing waiting in the
  single-owner mode, before vs after the wiring (`47c30c04` against
  `008f1005`): coordinator instructions +1.78 % (io0 QoS 0 50 000/s) and
  +1.30 % (io0 QoS 1 25 000/s), user cycles +3.66 % and +2.16 %, all real;
  total CPU within the floor or not resolved; the threaded cell within the
  floor on every column. A profile located it in bookkeeping run on every
  step with nothing waiting: `LifecycleQueue::take_planned` out of line on
  every pop, `LifecycleQueue::member_applied` after every step outside the
  data plane, `Runtime::lifecycle_untried` at every pass, two reads of the
  live count per such step in `drain_inputs`. Removed by one inline test,
  "nothing waiting, nothing in flight", in front of all of it (`795a1969`;
  a call counter asserted zero over 100 QoS 1 publications; the checks of
  the test builds stay total). Measured again on `795a1969` (measurement
  R, `47c30c04` against `795a1969`, K = 4): the three functions no longer
  appear in the profile and user cycles are within the floor; coordinator
  instructions remain +1.27 % (io0 QoS 0) and +1.07 % (io0 QoS 1), real 4 of
  4; no time column resolves (total +0.86 % within a 5.88 % floor; +1.15 %
  not resolved). What remains lies in `drain_inputs` itself (+334 and +386
  instructions per delivery, one profile per side) and is not attributed.
- **Lifecycle waves** (measurement R, 1 000 clients, io0, volatile, session
  expiry 5 s, three runs per side): a reconnect wave after a cut completes
  in 103.4 ms against 126.3 ms before the wiring (−18.1 %) with −19.6 %
  coordinator CPU, ranges disjoint; the expiry of 1 000 sessions falling due
  together costs +4.5 % coordinator CPU (27.7 → 29.0 ms, ranges disjoint,
  n = 3); a connect wave costs the same CPU on both (82.1 and 83.3 ms) and
  its completion time falls at about 1.45 s or 2.72 s whatever the binary,
  consistent with a TCP SYN retried after the listen backlog overflowed (not
  shown): not a comparison of the binaries.
- **Behaviour change by design.** A successor's open now waits behind an
  unchanged detach of its own session instead of taking a place kept for
  opens ahead of it
  (`ended_session::a_successor_waits_behind_an_unchanged_detach_of_its_session_and_keeps_it`).
  The successor then resumes with Session Present 1, and nothing is lost.
  The second order described in the note of record 0074 no longer occurs.

**Findings of two independent readings of the wiring, each settled by a
test** (witnesses `a7381edd`, repairs `65d00e7d`):

| Finding | Settled by | Outcome |
| - | - | - |
| A transport's close of a session that ends at disconnect without a Will could plan a session end outside `plan()` | `lifecycle_wiring::a_transport_close_admits_no_lifecycle_operation_outside_the_plan` | Not reachable in the runtime: every session the runtime opens manages its Will, so the owner plans no such end. Kept as a regression test, together with the general check on admissions outside a plan |
| A hold kept after the session it judged was unbound: a lost wake, which ended in the drain-end check | `a_hold_is_made_again_when_the_session_it_read_is_unbound` | Reproduced (`lifecycle_idle_with_admission`). Repaired: a hold stands only while the owner's view of every operation the decision judged reads the same |
| Stale expiries of one session accumulated in the queue | `the_expiry_of_a_resumed_session_leaves_the_queue` | Reproduced, repaired |
| Beside live flights, a decision walked 24 entries for 12 waiting | `a_decision_beside_live_flights_walks_the_other_class_once` | Reproduced, repaired: 12 |
| The unsettled closes were walked at every plan: 10 walks in 10 drains with no release | `an_unsettled_close_is_not_looked_at_again_without_a_release` | Reproduced, repaired: 0 |
| A re-entrancy in a defensive path | `an_open_blocked_again_leaves_the_set_before_its_incumbent_is_closed` | Passed before; the reorder applied |
| A set was not dispatched at its end | `a_set_is_dispatched_at_its_end_before_any_other_input` | Reproduced, repaired |
| The bound of a drain on a direct writer | `a_drain_with_lifecycle_sets_stays_within_its_bound` | Each member now takes a step of the drain's budget; a drain takes at most `drain_steps` + 15 steps |
| A latch test released the latch by hand | `a_refused_member_is_admitted_after_a_real_answer` | Passed before; documents the release by a real answer |

A confirmation reading judged the repairs complete. It left two cleanups and
one allocation per decision to remove (`df94a666`).

**What is not established**

- The residual +1.1–1.3 % coordinator instructions of the single-owner
  cells against the head before the wiring, with no time column resolved,
  is not attributed (measurement R).
- The lost-wake finding was found by reading, not by the exploration.
- The machine code of the publication path is not measured.
- Commits per group are not bounded: the writer may commit one group in
  several transactions.
- There is no bound for an operation whose own session has an earlier
  operation waiting, nor under a failing store.
- The TLC model `MLifecycleBatch` no longer describes the selection (its
  `Pass` action); the pure function and its exploration are the check of
  the selection.
- Record 0069 section 3 still describes the earlier rule. Its new text, as
  guarantees, is not yet written, nor are the corrections of nine sentences
  of records 0069, 0030 and 0074 that the rewiring made false (section 8; for
  example "the runtime queues and takes 16 due expiries per pass": it still
  queues at most 16 per pass, `SESSION_EXPIRY_PER_TURN`, but takes none by a
  budget of its own; the expiry lane of record 0030 no longer exists).
  The maintained documents and the model's README follow the code
  (`008f1005`).

### 2.9 The inbound registry, checked against the core's `Owner`

A mechanical checker of the P1 registry's inbound QoS 2 rows steps the core's
`Owner` from reachable pre-states and compares each outcome with the row the
registry selects (`crates/mqttiumd-lab/src/registry_check/`, `285ae76c`;
a read-only probe `Owner::raw_exchange`; tests `registry_check.rs` and
`registry_gaps.rs`). It runs in the lab crate, so the crate boundary keeps
it from reusing the `Owner`'s decisions. Detection is proven: a past registry
repair reverted in memory and a planted required effect are each reported.

It found 44 known gaps in nine causes, among them two not in the earlier
audit list (`b68c8bd6`, `registry_gaps.rs`). In all nine the `Owner` was right
and the registry lagged accepted decisions and core invariants: no core
defect. One named amendment was accepted (record 0078, `24f892bf`,
with `9a93e072` to `36f4b20c`); the known gaps went to none and the
catalogue schema admits twelve guard dimensions per event class
(`d990267c`). For `inbound_qos2`, "complete" now
means structural completeness and checked fidelity within a stated
perimeter. With the capacity line the checker covers the requested release
and the release continuation at zero findings with no allowlist
(`0a4f8925`, `d06faa69`, `d775837b`); strengthened, it found the `Owner`
answering Fatal to a repeated maintenance request with receipts off,
unreachable in the product since receipts are on in every runtime, repaired
in the `Owner` to match its rows (`6282f0ed`).

Not covered (stated perimeter): deadlines and the reissue of a fenced
release as registry events; SUBSCRIBE and UNSUBSCRIBE; the end of a session;
the `command` machine.

### 2.10 Contracts, decision records and the digest ledger

Records of the lot: 0069 accepted with section 3 and amended; 0030
amended; 0071 amended; 0074 (the capacity line) with dated notes; 0075
accepted; 0076 accepted and point 5 amended; 0077 and 0078 accepted. Every
change of the contract digest has its ledger row in `contracts/README.md`;
rows made on parallel lines were re-chained at integration, so the ledger
is one chain (`contracts/README.md` at `47c30c04`):

| Date | Change | Previous | New |
| - | - | - | - |
| 8 December | Record 0077 (event schema) | `42f17253…ea96` | `a3f39797…f7a7` |
| 9 December | Record 0071 amended | `a3f39797…f7a7` | `49f7f01f…b9f3` |
| 9 December | Record 0078 (inbound registry) | `49f7f01f…b9f3` | `94b81409…5e60` |
| 9 December | Record 0069 accepted with section 3, record 0030 amended | `94b81409…5e60` | `c4f0cfce…86e7` |
| 9 December | Record 0069 amended (the Will-connect barrier) | `c4f0cfce…86e7` | `6cce2227…2e97` |
| 13 December | Record 0076 accepted | `6cce2227…2e97` | `0403d4df…c92b` |
| 9 December, chained 13 December | Record 0074 ported after record 0078 | `0403d4df…c92b` | `0bb4a090…101c` |
| 12 December, chained 13 December | Record 0074, note on the reply room | `0bb4a090…101c` | `bd9b812d…c420` |
| 13 December | Record 0074, notes on shards and on the successor of an unchanged detach | `bd9b812d…c420` | `1db7fc02…7882` |
| 13 December | Record 0075 accepted | `1db7fc02…7882` | `c36be17a…ca42` |
| 13 December, chained 13 December | Record 0076 point 5 amended | `c36be17a…ca42` | `cb8d9a3e…4628` |
| 13 December, chained 13 December | Record 0076 point 5, the limit of the closing scan | `cb8d9a3e…4628` | `14b9ff44…8fea` |

`mqttiumd-lab validate` accepts 17 documents at `14b9ff44…8fea` (section
7). No commit after `f4525a36`, up to `934d39db9`, changes a contract
file. The record
amendments decided at the end of the lot and not yet written are listed in
section 8; each that moves the digest adds its row to the same chain.

### 2.11 The serving mode of a plain TCP listener by default

**Decision of 14 December 2026.** A plain TCP listener without
delivery shards is now served by default in the single-owner mode: the
coordinator thread does the network I/O, with no reactor thread
(`b9468349`; documentation `a1f114ce`). The measured reason is section 3.6:
per delivery, 1.4–2.1 times the reference broker's CPU at QoS 1 in that mode,
against 2.2–2.7 times in the threaded mode.

**The rule** (`main.rs`, `serving_mode`):

| Setting | Listener and shards | Serving mode | Reason given |
| - | - | - | - |
| none | plain TCP, no delivery shards | single-owner | `default for plain TCP` |
| none | TLS | threaded, default number of reactor threads | `default with TLS` |
| none | delivery shards (K ≥ 1) | threaded, default number of reactor threads | `default with delivery shards` |
| `--io-threads 0` | plain TCP, no delivery shards | single-owner | `set` |
| `--io-threads 0` | TLS, or delivery shards | refused at start-up, as before | none |
| `--io-threads N`, N ≥ 1 | any | threaded, N reactor threads | `set` |

A setting, on the command line or in the configuration file
(`mqttiumd_io_threads`), always wins. The readiness line names the mode and
its reason. The `ready` event keeps recording the mode in `single_owner`
(record 0077), which is now `true` for a default plain TCP start.

**What is verified in each mode.**
- *Single-owner, now by default:* 23 wire test files and every conformance
  witness switched to the default and pass. Already explicit before:
  `tests/single_owner.rs`, `tests/single_owner_library.rs`, the two modes of
  `half_close_wire.rs` and `disconnect_behind_wire.rs`,
  `ping_wakes_single_owner`, and the event tool's single-owner mode.
- *Threaded:* kept explicit through these:
  - `--io-threads 2` in the threaded entries of `single_owner.rs`,
    `fairness.rs`, `half_close_wire.rs` and `disconnect_behind_wire.rs`;
  - a `threaded` and a `delivery-shards` mode of the event tool;
  - the CI's second workspace run, which sets `--io-threads 2` for every
    hooked wire file.

  TLS wire files and delivery-shard cases stay threaded by the rule. The
  in-process runtime library stays threaded.

**Why "experimental" stays.**
- No TLA+ model and no trace check covers the single owner's wake branch
  or the inline pass and wait (`models/reactor-wake`, "Not covered"). Since
  the port of section 2.13, Loom harnesses run the single owner's sleep
  (its sleeping flag, the pending check, its eventfd and the consumption
  of the signal) against one or two producers, for the publication rule
  only, at a bounded number of preemptions.
- Its wait and short-read rules are listed open in
  `docs/reception/open-conditions.md`.
- TLS and delivery shards are refused in that mode, not served.

**Run in the new default by the verifications of section 7:** the
conformance gate with its mutants, the compatibility matrix against
Mosquitto 2.1.4 and its listener profiles, and two of the frozen
receptions (plain TCP and QoS 1), which failed under shared load only at
steps that pass alone. The other frozen receptions were not played in the
new default. The record that states the default (record 0051 says
otherwise) is not yet written (section 8).

The default exposed the first defect of section 2.12: the single owner is
the thread that reads, so any stall of the coordinator delays every read,
and deadlines judged before the read were charged to the peer.

### 2.12 Deadlines charged to the peer when the broker reads late

The defects below, in the lot's scope, were found after `f4525a36` and
repaired on the candidate `034d85a18`; the last is a defect of a
conformance mutant, not of the product. Each product repair has a witness
committed before it and failing on the code it repairs.

**The deadlines charged to the peer were judged before reading what had
arrived.** The plain-TCP frozen reception, played on `f4525a36` in the new
default, once saw a PUBLISH sent in two parts 134 ms apart never read: the
broker closed the connection about 5 s later with `partial_packet_timeout`.
Stopping the whole broker (SIGSTOP) for 5 s or more between the two parts
reproduces it in both serving modes, every time. The parser judged the
partial-packet bound before it read: a packet whose rest arrived in time
but was read late, after a stall of the reading thread, was refused with
its bytes in the socket; and after a stop and continue, a poll interrupted
by the signal reports no readiness while the deadline still runs the task.
The bound is now judged when a read finds nothing more, and the turn at the
deadline reads once first (`eb5f41411`; witness `bf558f68d`,
`tests/stalled_reader_wire.rs`). Keep Alive had the same shape: it was
judged on the last packet read, so a PINGREQ sent in time and left unread
by such a poll closed the connection; bytes still in the socket now defer
the judgment. The TLS handshake bound was checked before each read: a last
flight sent in time and read late failed the handshake; it is now judged
when a turn finds nothing to read or send, and a partial packet of a TLS
connection at its deadline is read once first, as on plain TCP
(`a031887ab`; witnesses `f121a681f`, `stalled_reader_wire.rs` and
`tests/tls_close_wire.rs`). The CONNECT deadline is not changed (section 8).

**Keep Alive judged between a transport's read and its record of the
packet.** With reactor threads the transport reads on its own thread and
records the packets of a turn after the turn's reads. Between the read that
empties the socket and that record, the coordinator found the socket empty
and the old last packet, and closed the peer as silent. A broker continued
after a stall runs into this interval: its transports read what arrived
during the stall while the coordinator judges the deadlines that passed.
The wire test `stalled_reader_wire::a_pingreq_sent_during_a_broker_stall_is_answered`
failed so in about one run in six with two reactor threads: 5 of 30 runs
before the fix, 0 of 30 after. An input turn that may read now sets a flag
before its reads and clears it after its record; the judgment reads the
mark, peeks the socket, reads the flag, then the mark again, and any of
the three defers it (`11f60604d`; witness `d2aa93c84`, a test seam between
the read and the record). The cost is two stores per input turn that reads.
The single-owner mode reads and records on the coordinator's own thread and
has no such interval.

**Two TLS cases of that deferral.** (a) *A packet spanning a whole burst of
records.* The bound of a TLS input turn counted iterations of one parse and
one read and was checked before the parse, so a turn could end right after
a read with the plaintext it decrypted unframed; when that read took a
packet's last record, the socket was empty, no turn was reading and the
packet was not recorded heard, and Keep Alive closed a client that had sent
it in time. The bound now counts reads and is checked before a read, so
every read is followed by the parser (`e50f6bc0a`; witness `111f5993e`).
(b) *A peer sending records without application bytes held the deferral.*
Key updates or empty application records are read, frame nothing, arm no
partial-packet deadline and leave the last packet heard where it was: a TLS
peer streaming them was never closed for Keep Alive. The deferral now lasts
at most the partial-packet timeout, 5 s, from its first use past the
deadline (`f06fac5ed`; witness `644bb588a`).

**The deferral re-armed its deadline at a past instant.** While Keep Alive
was deferred, the connection's deadline stayed armed at its past instant:
the wait after each pass ended at once and the coordinator judged the
deadline in a loop for the whole grace, and for ever on a connection that
records a packet just before each grace ends. The witnesses serve the run
on a frozen clock that each wait moves; before the fix they reported "2000
passes over 0 ns of a deferred Keep Alive". A deferral now stores the
instant the deadline is judged again, 20 ms later (`READ_DEFER_STEP`) and
the end of the grace at the latest; the deadline is armed and decided at
the later of its own instant and that one, by one function in the index
and the check (`Peer::keep_alive_at`), so the index's entry stays a lower
bound (`d33c63de6`; witnesses `9e79a1b60`, `runtime_tests/read_deferral_wait.rs`:
about one pass per 20 ms of simulated deferral, a packet arriving during the
deferral served in the pass its signal causes, a peer that sent one byte
and stopped closed at its deadline).

**The take-over mutant of a conformance claim.** The conformance gate of
section 7 certified 308 of 309 claims: for MQTT 5.0 `MQTT-3.1.4-3`
(`takeover-old-connection-closed`), the mutant `takeover-kept-open` was
reached but its witness failed at an earlier assertion
(`takeover-disconnect-0x8e`). The mutant left the old connection open only
in the step of the take-over; each later pass of the pump of pending
CONNECTs took it over again and queued another DISCONNECT 0x8E until the
output refused one and closed the connection. The product was right: the
runtime test added without the mutant, which pins that an incumbent is
taken over once, passed before any change. The mutant now leaves the
connection open on every later path and the witness fails at its own
assertion (`5bfc69aac`; outside the `mutants` feature the product code is
unchanged). The claim's digest moved; an independent reading found the
claim sound and it was played again: certified (register record
`audit:L16-CLAIMS`, `05af51c9d`; 309 of 309 claims certified).

### 2.13 Three ports from the concurrency verification of Lot 17

The 24 commits after `034d85a18` (`5c10ff756` to `934d39db9`, 17 to 19
December) port to this lot's code what the concurrency verification of
Lot 17 (Loom harnesses, a TLA+ model of the read deferral, replay tests)
found in mechanisms both lots share. Each repair has its witness committed
before it, on this lot's code. No contract file, no claim digest and no
TLA+ model specification changed (claim digests identical to `034d85a18`).

**A publication lost behind a pending signal: the wake path.** A producer
publishes, then signals its consumer (`Wake::wake`) or asks a reactor to
run a transport task (`Link::notify`). Both read their flag first and
returned without a write when they found it already set by another
source's signal. The consumer's consumption of that pending signal and its
look at its sources then had no order with the publication: the look could
read the publication's old value (the store-buffering shape), and the
consumer slept with the publication unread until an unrelated signal. The
connection's activity flag had the same shape: a transport's raise
(`ConnCore::mark_active`) coalesced into the flag its earlier packet had
set while the coordinator, having taken the flag
(`Connection::take_activity`), read the transport's pending flag's old
value; the connection was not queued again and its packet waited for the
next packet or the Keep Alive pass. The load-first fast paths of
`Wake::wake` and `Link::notify` date from `4be87e63a` (27 November, before
the lot); the activity flag's was already there at the lot's base. These
are executions the language's memory model allows; no failure of the
product was observed. *How found:* Loom harnesses that start from a
signal already pending, one or two producers, for each kind of publication
the broker makes before it signals (a relaxed read-modify-write count, a
flag stored with release, a signalled lane, a queue gated by a relaxed
count); the earlier Loom test of `wake.rs` started with no pending signal,
and the TLA+ wake models take every publication as sequentially
consistent, so they cannot show it (`models/reactor-wake/README.md`,
`fba0ef472`). The activity flag's case was found by reading, after the
repair of the first, and then shown by its own harnesses. *The fix:* one rule, in `Wake` alone: a sequentially
consistent fence (`wake::publication_fence`) before the signal reads its
flag, now a relaxed load, and one after every consumption that took a
signal (`take`, `take_pending`, `wait_until`, `wait`); in the single total
order of the two fences, either the look reads the publication or the
signal reads the flag cleared and raises it (`5dddd608c`). The link
(`run_wanted`, `run_taken`, `fbf75fc94`) and the activity flag
(`raise_activity`, `take_activity_flag`, `b767b4564`) follow the same
rule. No producer and no lane needs a fence of its own; the single owner's
own signals still take no atomic. Four orderings were then reduced, each
with the harnesses still passing and their mutants still failing: the
reactor's clear of a run mark is relaxed before its fence (one full barrier
per run taken instead of two, `1e4eb5c3d`); a notification claims a free
run mark with acquire-release after its fence (`dcc395006`); the counters'
announcement drops its own fence, which the signal's now provides
(`92b5c7de5`); the coordinator's take of a connection's activity swaps with
acquire-release (`80824d569`). *Tests:* `wake::loom_tests`
(`loom_relaxed_count_*`, `loom_released_flag_*`, `loom_signalled_lane_*`,
`loom_counted_queue_*`, one and two producers each;
`loom_counted_queue_one_producer_two_items_are_seen`;
`loom_inline_owner_relaxed_count_two_producers_are_seen`,
`loom_inline_owner_signalled_lane_two_producers_are_seen`,
`loom_inline_owner_two_cycles_at_bound_four`; the consumer sleeps in the
coordinator's wait, in a wait for a signal only, or as the single owner),
`net::reactor::loom_tests::loom_link_released_flag_*` and
`loom_link_relaxed_count_*`, `net::activity_loom_tests::loom_activity_one_transport_is_visited`
and `loom_activity_two_transports_are_visited`; eight planted mutants that
leave the fences out (`PLANTED_UNFENCED`, the `*_unfenced_mutant_fails`
tests) must deadlock. The crate's Loom suites on `c4d5cef12`, the head
after this port: 44 passed in 2 134 s. *Not claimed:* the harnesses with
two producers explore at a preemption bound of 3 and the single owner's
two-cycle harness at 4 (unbounded, their exploration does not end within
hours, `a74fe27b8`); those with one producer are unbounded. They model the
publication by its kind, not each producer site; the path that holds the
coordinator's wake-ups (`buffer_core_wake`) decides by the same raise and
has no harness of its own (`263212c60`). The cost of the fences was not
measured on this lot's code (section 3.5).

**The read grace and the credit wait started from a stale pass clock.**
A pass reads its clock once. The first deferral of Keep Alive (section
2.12) recorded that reading as the start of its 5 s grace: a whole process
stopped longer than the grace between the pass's clock reading and its
check of a peer found the grace spent at the next pass, and closed for
Keep Alive a peer whose packet, sent in time, was still unread. Likewise
the progress that restarts the wait of a connection waiting for a credit
took the pass's reading: a stop between that reading and the credit's
return was charged to the waiting connections. The grace dates from
`f06fac5ed` (this lot), the credit progress from `ab68f460f` (29 November,
before the lot). *How found:* the first by the TLA+ model of the read
deferral written for Lot 17, the second by looking for every other start
taken from a pass's clock. *The fix:* the first deferral reads the clock
when it is recorded (one read, on that path only) and its next judgment is
computed from it; whether a deferral is within the grace is still judged
at the pass's clock (`d894fa582`, with its sentence in
`docs/product-tcp.md`). The credit's return reads the clock when it
returns, only while a connection waits (`35733ee82`). *Tests* (frozen
clock; each fails before its fix):
`runtime_tests::read_deferral_wait::a_stop_inside_a_pass_does_not_spend_the_read_grace`,
`read_deferral_wait::a_stop_inside_a_pass_leaves_the_read_grace_bounded`
(the grace still bounds a peer that records nothing, counted from when the
broker runs again) and
`runtime_tests::peer_deadlines::a_stop_inside_a_pass_does_not_spend_the_credit_wait`.
*Not claimed:* the defect needs a stop of the whole process longer than
the grace inside one pass; it was not reproduced on the wire.

**Hardenings with no observable change on Linux today.**

- *An interrupted trial read.* Before Keep Alive closes a client, the
  coordinator peeks the peer's socket (`Connection::may_have_heard_since`).
  A peek that fails with `Interrupted` says nothing of what the socket
  holds and was taken for an empty socket. It is now retried, and after
  four interrupted peeks in a row (`PEEK_ATTEMPTS`) the answer is that the
  peer may have been heard and the transport is asked to run, as for a
  byte found; the deferral's grace bounds the wait. "Would block", the end
  of the input and the socket's errors keep their answer: the kernel
  reports them only when the receive queue holds no byte (`ca0bc798d`).
  *Tests:* `runtime_tests::keep_alive_read_record::an_interrupted_peek_is_retried_before_keep_alive_is_judged`
  (one interrupted peek) and
  `keep_alive_read_record::a_peek_interrupted_every_time_defers_keep_alive`
  (four), through a test-only seam of the peek (`2332c220e`); both fail
  before the fix. *Not claimed:* that the interruption is reachable. By
  reasoning, not measured: on Linux the peek is one non-blocking `recv`
  with `MSG_PEEK`, which returns "would block" before signals are
  examined, so it is not interrupted today. A portability hardening, not a
  reproduced defect.
- *The heard mark changes at every record.* `Connection::heard_mark`
  promises a change whenever the transport hears a packet; the record
  stored the packet's instant plus one, so two records in one tick of the
  clock stored the same mark. It now stores the larger of that and the
  previous mark plus one; the instant a mark decodes to can then be a few
  nanoseconds late when records share a tick (`8a1c6eefe`; test
  `net::tests::two_records_at_one_instant_give_two_marks`, `bccf6f8d5`,
  failing before). By reasoning, not measured: no reader of the mark
  reached a wrong outcome from two equal marks (a contract hardening), and
  the change costs a few instructions per packet.
- *Keep Alive judged between a record and the lane.* A transport records
  a packet heard, clears its reading flag, then offers the packet to the
  coordinator's input lane. Three tests stop a transport in that gap (a
  plain turn, the last read of a TLS turn, a packet the full lane refuses)
  and judge Keep Alive past its earlier instant:
  `runtime_tests::read_record_gap::keep_alive_judged_after_the_record_of_a_plain_turn_runs_from_it`,
  `read_record_gap::keep_alive_judged_after_the_last_read_of_a_tls_turn_runs_from_its_record`,
  `read_record_gap::keep_alive_judged_after_the_record_of_a_packet_the_full_lane_refuses_runs_from_it`
  (`934d39db9`; the plain input turn gets the test-only hook the TLS turn
  had). They pass with no product change: no defect found.

**Not ported.** The Loom harness of the trial read: this lot's `heard` and
`reading` flags are the standard library's atomics, not taken from the
module that switches to Loom's types, so no harness can model them. The
tests of the CONNECT deferral: this lot has no CONNECT deferral (section
8).

**Formal coverage.** In this lot, no TLA+ model and no trace check covers
the read deferral of section 2.12, its grace, the trial read or the heard
mark: the model that found the stale first instant, the models of these
mechanisms and their trace checks arrive with Lot 17. The publication rule
of the wake path has no TLA+ model either; the Loom harnesses above carry
it.

## 3. Measurements

Measurement host and conditions as in report 0053 section 3 (4 ×
Cortex-A76; broker CPUs 0–2, single owner on one CPU, load generator on CPU
3; measurements alone on the machine). "io0" is `--io-threads 0` (single
owner), "io2" `--io-threads 2`. Values are broker CPU per delivery in µs
unless stated. Measurements are named by letter; section 9 gives the
binaries each compares.

### 3.1 The instrument

Gains of one or two per cent were being chased with a build-to-build layout
variation of several per cent: the maintained wait bound measured 3.5 %
slower than its base from single binaries (io0 QoS 0, 14.685 → 15.205,
measurement D, single-binary run), while the same commits measured with the
new tool removed real work and showed no loss (below).

`tools/arm64_bench/layout_ab.py` (`fb90b6fa`, `819f839c`) builds one fat-LTO
binary per side and relinks it K times with shuffled sections, runs the
sides alternated without address randomisation, pinned per mode, with
per-thread CPU from runs without counters and counters in a separate round
per layout, and gives a verdict: **real** when at least 5 of 6 layouts (or 7
of 8) move the same way, the interquartile ranges are disjoint and the
rank-sum p ≤ 0.05; otherwise within the floor. Validation (measurement A):
layout is the dominant noise; six layouts of one commit spread over 4.1 %
(interquartile range 1.8 %), two runs of one layout under 1 %; per-thread
counting itself raises broker CPU by 6.5 %, so CPU figures come from runs
without counters; K = 6 per side resolves about 1.5–2 %. Coordinator user
instructions per delivery are the steady quantity and are reported beside
CPU.

The shipped binary links with GNU ld; every layout of this lot and of Lot 15
used the toolchain's lld. The shipped binary of the three cells lies inside
the distribution of eight shuffled lld layouts, in its fast part
(measurement I: io0 QoS 0 14.95 against 15.21 [14.70..16.18]; io0 QoS 1
34.91 against 35.21 [34.79..35.42]; io2 QoS 1 43.31 against 43.89
[43.43..44.17]): the layout comparisons describe the product; whether the
shipped layout is systematically faster is not resolved (one binary).

### 3.2 Correction of a figure of report 0053

Report 0053 (section 3.4, final comparison) gave the single-owner QoS 0
cell at **+2.3 %** over the Lot 15 base (`d990dd00` 14.55 µs against the
candidate's product code 14.885 µs, ranges overlapping), from single
binaries. Measured with the layout tool (measurement B: `d990dd00` against
`c8fc7be9`, which carries the product code of the Lot 15 close plus comments
and a test; K = 6; p ≤ 0.004 in every cell), the residual is real in all four
cells measured:

| Cell | Report 0053 | Measurement B | Base → close (µs) |
| - | -: | -: | - |
| io0 QoS 0 50 000/s | +2.3 % (overlap) | **+8.1 %** | 14.37 → 15.57 |
| io0 QoS 1 25 000/s | +4.8 % | +4.75 % | 33.81 → 35.47 |
| io2 QoS 1 25 000/s | +1.4 % | +2.4 % | (coordinator +2.63 µs, +12.65 %; I/O threads −1.62 µs) |
| TLS io2 QoS 1 10 000/s | +5.3 % | +3.9 % | (coordinator +3.01 µs, +12.5 %; I/O threads −0.74 µs) |

The figure of +2.3 % for io0 QoS 0 is corrected to **+8.1 %**. Per thread,
the threaded residual is entirely on the coordinator; the I/O threads got
faster and masked it in the totals. The coordinator's bill in io2 QoS 1
(measurement C, same binaries) is +4 108 user instructions per delivery,
spread over the exact-deadline and pass-decision code added in Lot 15
(`wait_until` +1 075, `settled_core` +401, `maintenance_due` +341,
`PeerDeadlines::settle` +277, `settle_peer_deadlines` +238, `pass_runnable`
+223, `drain_inputs` +485; `connections_at` −699).

### 3.3 Levers measured, and their verdicts

| Lever | Commits (integration) | Measurement | Result | Verdict |
| - | - | - | - | - |
| Maintained wait bound with a whole-bound oracle | `c28cd8e6`, `82af13df`, `1bce57e3` | D | Coordinator user instructions per delivery 15 510 → 15 210 (−1.93 %, 6/6, p = 0.002) io0 QoS 0; 35 690 → 35 170 (−1.46 %, 6/6) io2 QoS 1; CPU −0.35 % and −0.20 %, within the floor | Integrated: real work removed, guarded by an exact-equality oracle at every wait |
| TLS turn: rest on a short read; a record that leaves whole sealed into the scratch | `a79c1a8c`, `00920e94`, `65d17cbf`, `3c371f92` | E | recv per delivery 4.00 → 2.00; malloc 14.75 → 10.77; clock readings 26.86 → 22.89; instructions 127 776 → 122 444 (−4.2 %, disjoint); I/O-thread CPU 28.37 [27.84..29.05] → 26.74 [26.56..27.61] (−5.7 %, disjoint); coordinator unchanged | Integrated. Socket calls per delivery were the same at `d990dd00` and `6d6cdc64`: write coalescing does not explain the Lot 15 TLS residual (hypothesis refuted) |
| Per-wait costs: one pass decision, no 128-bit division, earliest timer kept, closing index without healthy PUBACKs, index walked only when due | `ee3fcda9`, `479439ff`, `8ea09cc8`, `b356e5d4` | F | io2 QoS 1: coordinator instructions 35 820 → 33 900, total 44.66 → 43.78 µs (base 43.80): back to the base; io0 QoS 0: instructions 15 500 → 14 850 (base 14 750), time 15.43 → 15.33 (base 14.43); io0 QoS 1: 35.48 → 35.12 (base 33.94) | Integrated. Threaded mode repaired in total CPU; the single-owner residual became cycles without instructions. `8ea09cc8` carried a bounded-work regression, repaired (section 6, row 4) |
| Single-owner attribution, a lazy `settled()`, a poll for a pass that left work, outlining | not integrated | G | io0 QoS 0 +1 240 user cycles per delivery over `d990dd00` (front end +1 035), io0 QoS 1 +1 710 (front end +1 130, back end +406); in `settled_core`, `pass_runnable`, `wait_bound` front-end stalls are 55–72 % of their cycles and loads barely miss; the four commits all inside the floor | Not integrated (exact, no measured gain). The instructions moved from code run per connection into code run once per step or wait, refetched cold on each call |
| Wait plumbing: the kept bound no longer bypassed by receipt maintenance, the control lane read only when it holds something, a poll without the sleeping path, the wake borrowed, a task notified directly | `831f50fe`, `e73a721f`, `dcd67a86`, `fb27b307`, `ed2e5c22`, `bc08f735` | J | The kept bound was recomputed on 1.505 of 1.505 waits per delivery at QoS 1, 0.001 after (hardware breakpoints); K = 8: io0 QoS 1 total −1.33 % real (user cycles −3.06 %); io0 QoS 0 user cycles −5.29 % real, total −1.59 % within the floor; io2 QoS 1 −0.06 % | Integrated |
| Payload reference counts moved instead of cloned | `18547e78`, `3204bed4`, `6c03151c`, `b5712066`, `e8b5f58d`, `302594fa` | L | Reference-count operations per delivery −6.03 at QoS 0, −2.4 at QoS 1 (low-rate cell), by breakpoints | Integrated as waste removed; no CPU figure |
| Coordinator tallies in plain cells; ready list held per pass | `b88005b6`, `7f04f726`, `71a7cc44` | M | Atomic adds per delivery io0 QoS 1 14.97 → 7.99, io0 QoS 0 4.00 → 2.00, io2 QoS 1 16.91 → 8.96; K = 4: every cell within its floor; io2 coordinator +0.76 % (floor 0.71, p = 0.11) not resolved | Integrated for simplicity (one path instead of two, no mode pays), no resolvable gain |
| The step loop: one classification of the input per step, the reply room's pending sum as a kept count checked in test builds, cold arms out of line | `c0d03e93`, `bdd26048`, `b2abf7a5`, `9043838a` | O | `drain_inputs` 35 644 → 19 376 bytes; coordinator instructions −1.93 % (io0 QoS 0), −1.49 % (io0 QoS 1), −1.49 % (io2), real; io2 coordinator time −1.43 % real; total within the floor in every cell | Integrated. The kept count's check found 64 tests writing the limits directly |
| A Will read on a capacity release | `adafa093`, `d4e7f890` | P | 17 953 057 → 17 953 062 instructions for 256 healthy QoS 1 deliveries | Integrated |
| The capacity line | `83a1db7c` | N | io0 QoS 0 15.30 → 15.02 (−1.88 %, floor 1.96 %); io0 QoS 1 35.26 → 35.30 (+0.10 %); io2 QoS 1 44.00 → 44.01 (+0.01 %); instructions +1.34 / +1.63 / +2.49 % real | No CPU cost resolvable |

Idle wake-ups did not rise with any integrated lever: with no connection
0.00/s in both modes, with 100 idle connections 3.333/s (io0) and 6.617/s
(io2 coordinator) on the wait plumbing's head `b6992336`, 3.333/s and 6.65/s
on the tallies' head `0d233c01` (idle measurement of each, as in report 0053
section 3.1).

### 3.4 Negative results, closed with evidence

- **Single-owner queues without locks** (`9fcee3e0`, measurement K). The
  four connection queues that only the owner thread touches in io0 were
  moved to thread-local slabs reached by a checked index and tag, keeping
  the workspace free of `unsafe`. Lock pairs per QoS 1 delivery fell from
  13.84 to 0.016 (breakpoints), and yet: io0 QoS 0 coordinator user cycles
  +3.63 % real, instructions +2.03 % real; io0 QoS 1 0.00 %; io2 I/O-thread
  user cycles +5.26 % real. The thread-local access does not inline and both
  paths run at every site (L1 instruction misses +3.5 %). At those rates the
  removed helpers were 4.10 % (QoS 0) and 2.29 % (QoS 1) of the
  coordinator's user cycles, a ceiling the safe form cannot reach without
  the threaded mode paying. Closed; the commit is kept as evidence.
  The price of a removed lock pair in place was 100–280 cycles (measurement
  J, side A–D against A–E), not the 35 cycles of a micro-benchmark.
- **A linker symbol-ordering file** (measurement H: one fat-LTO build of
  `f68d8022`, 259 symbols, 441 KiB placed first, K = 8). io0 QoS 1 −1.69 %
  real (repeated −1.84, −1.62, −1.97 %), about half of the gap to the base;
  io2 QoS 1 −0.71 % real; io0 QoS 0 user cycles −5.05 % real but CPU not
  resolved (floor 5.1 %) and dependent on the list. Mechanism: instruction-TLB
  refills and front-end stalls, not L1 instruction refills. Adoption would
  need a link wrapper, a pattern list (5 of 138 mangled names were lost in 17
  commits) and CI checks, on a release path of the same family as
  profile-guided optimisation, which stays deferred. Not adopted in this lot.
- **Atomic helpers** (measurement I). The out-of-line atomic helpers carry
  8.2 % (head) and 8.6 % (base) of the coordinator's user cycles at io0
  QoS 0, 5.4 and 5.8 % at io0 QoS 1: equal, they do not explain the regression
  against the base; payload reference counts were their largest group (7.5
  calls per delivery at QoS 0, 13.7 at QoS 1), hence the moves of 3.3.
- **A loopback transfer between the generator and the broker** as the cause
  of the QoS 0 spread was rejected (measurement I: the kernel's backlog
  processing stays at most 37 cycles per delivery in every run, the slow ones
  included). At 35 000/s, with no slow run in ten, head minus base was
  +0.21 µs (+1.1 %): in a clean regime the single-owner QoS 0 gap is of the
  order of 1 %; the slow runs at 50 000/s carry a kernel-side regime (pure
  ACKs) not resolved.
- **A lazily evaluated `settled()`** (measurement G): −0.4 % / +0.1 % cycles,
  within the floor; almost every step needs the read anyway.

### 3.5 End-of-lot comparison against the lot's base

Measurements S, Q and R (section 9). Each campaign ran in one exclusive call
with `layout_ab.py`: K layouts per side alternated, 16 pairs, 256-byte
payloads, window 8, volatile store, no address randomisation, broker on CPU
0 (io0) or CPUs 0–2 (io2), generator on CPU 3. One invalid run was retried
or excluded, as stated. Values are medians over the layouts; the floor and
the verdict follow the rule of 3.1. "mTLS" is the TLS cell of report 0053:
a server certificate, client certificates required, explicit identities.

**The lot's base against `008f1005`** (measurement S: `6d6cdc64`
against `008f1005`, K = 8). `008f1005` is the integration head before the
removal of the wiring's cost (`795a1969`), the serving-mode default and
the fixes of section 2.12; the comparison was not repeated on the
candidate `034d85a18`.

| Cell | Total µs | Coordinator µs | Coordinator user cycles | Coordinator user instructions |
| - | - | - | - | - |
| io0 QoS 0 50 000/s | 15.35 → 15.38, +0.16 % (floor 4.27), within | +0.17 %, within | −2.80 % (floor 1.71), real | −3.46 % (floor 0.08), real |
| io0 QoS 1 25 000/s | 35.41 → 35.54, +0.38 % (floor 1.02), within | +0.39 %, within | +1.38 % (floor 1.81), real by the rule | +1.36 % (floor 1.19), 8/8 real |
| io2 QoS 1 25 000/s | 44.45 → 44.26, −0.44 % (floor 0.69), within | 22.23 → 21.80, −1.96 % (floor 1.10), real | −2.28 %, within | −3.32 % (floor 1.39), real |
| mTLS io2 QoS 1 10 000/s | 53.71 → 51.82, −3.57 % (floor 1.59), 8/8 real | 25.17 → 24.76, −1.66 %, within | −2.74 %, within | −4.14 % (floor 0.11), real |

I/O threads: io2 +0.66 %, within the floor; mTLS 28.50 → 27.12 µs (−4.94 %,
floor 1.52), real. One run was excluded (`schedule_lag_exceeded`) in the
io0 QoS 1 cell and one in the mTLS cell.

Over the lot, the coordinator executes fewer instructions per delivery in
three cells and more in one. The io0 QoS 1 excess is the wiring's cost,
removed afterwards (2.8 and the next table). In CPU time, the three plain
cells are within their floor and the mTLS cell is 3.57 % cheaper, a real
change.

**Before the wiring against `008f1005` and against `795a1969`**
(measurement Q: `47c30c04` against `008f1005`, K = 8; measurement R:
`47c30c04` against `795a1969`, K = 4, single-owner cells only):

| Cell | Q: total µs | Q: coordinator user instructions | R: total µs | R: coordinator user instructions |
| - | - | - | - | - |
| io0 QoS 0 50 000/s | 15.24 → 15.36, +0.75 % (floor 2.99), within | +1.78 % (floor 0.08), real | 15.18 → 15.30, +0.86 % (floor 5.88), within | +1.27 % (floor 0.11), 4/4 real |
| io0 QoS 1 25 000/s | 35.32 → 35.55, +0.66 % (floor 0.65), not resolved | +1.30 % (floor 0.70), real | 35.08 → 35.48, +1.15 % (floor 0.74), not resolved | +1.07 % (floor 0.65), 4/4 real |
| io2 QoS 1 25 000/s | 44.02 → 44.22, +0.48 %, within | +0.36 %, within | not measured | not measured |

Coordinator user cycles went from +3.66 % and +2.16 % (Q, real) to
+1.74 % and +0.47 % (R, within the floor). Lifecycle waves: section 2.8.

**Caveat.** The runner that serialises exclusive runs suspended only the
first level of a registered long run, so a model-checking process started
by the verification kept running on another core during part of the
measurements of this section and of measurements T and U. The alternated
comparisons cancel the bias of a constant load but not its noise; the
validity rules rejected the runs it caught (`host_load_pre_run`,
`schedule_lag_exceeded`). The runner now suspends the whole process tree.

**Not established.**
- The final head `934d39db9` against the lot's base: S measured
  `008f1005`; R re-measured only the two single-owner cells, against
  `47c30c04`. The commits after `795a1969` (the serving-mode default, the
  deadline fixes of section 2.12, among them two stores per input turn
  that reads and a stored re-judgment instant per deferral, and the ports
  of section 2.13: a sequentially consistent fence per signal, per
  notification and per raise of a connection's activity, and per
  consumption that took one, and a larger-of on each record of a packet
  heard) were not measured for CPU per delivery on this lot's code.
- The comparison against Lot 15's base `d990dd00` (the figures of 3.2)
  was not repeated at the end of the lot.
- The io2 coordinator's unexplained +0.72 % (measurement J) and +0.76 %
  (measurement M) are not separated: S shows the coordinator in io2 −1.96 %
  over the lot as a whole.
- Idle wake-ups and memory per idle connection were measured on `008f1005`
  (measurement T), not on the final head.
- The start-up time of the log mode with the rotation on a stalled disk.

### 3.6 Comparison with the reference broker

The comparison of `mqttiumd` with Mosquitto 2.1.4 (measurement T:
`008f1005`, dist build, in both serving modes) is a separate
document, not part of this report and not in the repository; the only
figure this report takes from
it is the one behind the serving-mode default of section 2.11 (CPU per
delivery at QoS 1, plain TCP, volatile store: 1.4–2.1 times Mosquitto's in
the single-owner mode, 2.2–2.7 times in the threaded mode).

## 4. What the models and mechanical checks found

| Model or check | What it found |
| - | - |
| `models/transport-credit` (`MTransportCredit`; `fa8727bd`, `114d5a35`) | Extended first with shard owners, report modes, the closing flush, close causes and a two-instant session clock; each defect of section 2.2 is a mutation with its counterexample (`DropAtFinish`, `UnroutedStalledShard`, `SingleChunkBeforeSweep`, `CoordOnlyCutoff`, `UnlatchedRefusalObservedAt`, `TimeoutOverwritesCause`, then `SingleFrameFailedAtDeadline`, `EndFactsAfterDrain`, `CloseWaitsForPublicationsOnly`, `ReplyClockAtNextVisit`); 38 configurations as declared. The tests came from the mutations. Liveness is checked at two frames only |
| `models/lifecycle-batch/MLifecycleBatch` (`33db426e`, `f2981940`, `0297172b`) | Bounded progress fails for the released design (an open waits for every expiry) and for batching without a rule (a held PUBLISH starves for the whole wave even at one expiry per pass; with 16 expiries for 16 places the open starves): the barrier plus places reserved for opens were chosen from it. Its first passing configuration raised the barrier for an owed Will read, which the code did not ship; that hid a liveness regression found by reading. Since `0297172b` it checks exactly the shipped rule, with a table from each constant to its code symbol |
| `models/flow-pressure/MReadBehindEnd` (`4ed33d10`, `5a37739b`) | By exhaustive search, the property false on the integrated code at `606d9ce6` (section 2.3), after four reading rounds had not seen it; the repaired code passes (the model's README: 9 777 states for the safety and progress configurations at `4ed33d10`); the six earlier defects of the series, put back as mutations, each give their counterexample and replay their repository test |
| Registry checker (`registry_check/`) | 44 gaps in nine causes, owner right in all (section 2.9); zero findings with the capacity line; one owner disagreement, unreachable in the product |
| Trace checker (`check_trace.py --record`) | A checker narrower than its model, and a recorder gap (section 2.2) |
| Exhaustive exploration of `plan()` (`runtime/lifecycle_queue/tests.rs`, `detail.rs`) | Found unaided the defects of earlier candidates and five planted wrong variants; the chosen function passes within its bounds (section 2.8) |
| Loom harnesses of the wake path (`wake.rs`, `net/reactor.rs`, `net/activity_loom_tests.rs`; ported from Lot 17) | A publication lost when its signal coalesces into one already pending, in `Wake`, in a reactor's link and in a connection's activity flag; repaired by one fence rule; eight planted mutants without the fences deadlock (section 2.13) |
| TLA+ model of the read deferral (Lot 17; not in this lot's repository) | The first instant of the Keep Alive read grace taken from a stale pass clock; repaired and witnessed on this lot's code (section 2.13) |

Two lessons of method came from these. A model's passing configuration must
be the shipped rule, mapped constant by constant to the code. A model that
checks a policy on an abstraction leaves the mechanism unverified: the
parked-open mechanism passed its model (`MParkedOpen`, on a branch not
integrated) at every round while each reading found defects in it.

What this lot's models do not cover: the read deferral of section 2.12
(the deferral of Keep Alive, its grace and re-judgment instant, the trial
read of the socket, the heard mark) has no TLA+ model and no trace check
in this lot; its model and trace checks arrive with Lot 17, and here it is
covered by its tests only. The wake models assume a sequentially
consistent publication; the Loom harnesses of section 2.13 carry that
assumption, at the preemption bounds stated there.

## 5. Test hardening

Tests that passed alone and failed under the shared load of the lot were
taken one by one, each made deterministic, compared with what the product
measures, or reported as a product defect; never a raised bound, a retry or
an ignore. One of them was a product defect: the stalled PINGREQ wire test,
whose failure was the Keep Alive check between a transport's read and its
record (section 2.12). The causes of the others:

- **Set-up connections subject to the product's real-time deadlines.** Under
  disk load the store's open took more than 3 s and the CONNECT deadline
  closed a test's set-up connection, by design; likewise the 2 s handshake
  deadline and a bystander's 10 s Keep Alive. A set-up connection now gets
  the harness's patience as its deadline (`b5847fc5`); tests whose subject
  is the deadline keep the product's (`accepted_peer`; `3714c9a1` repaired
  the one case left behind). Only disk load reproduced these failures
  (single synced writes up to several seconds); CPU load alone reproduced
  none.
- **Tests that measured the scheduler instead of the broker.** The flood
  tests of `tests/single_owner.rs` bound the broker's own busy time per round
  trip and the median, from kernel per-thread accounting (`3edd6d2d`,
  `63199c51`, `f980ca44`); the TLS control-write test uses the product's own
  readings.
- **Tests that replaced product plumbing.** A test replaced the writer's
  control sender and dropped the real one, so the writer exited at its next
  turn; the sender is now kept and restored (`with_held_control_lane`).
- **Waits for a time instead of a condition**, and **counters counting a
  request already in flight**: `a_silent_subscriber_past_its_keep_alive_drops_its_held_qos0_window`
  waited a fixed 40 × 1 ms; `idle_discovery::the_first_expiring_publication_after_an_idle_interval_is_swept_at_its_time`
  counted a sweep asked before its window as new (`98681f4d`: with a 40 ms
  writer stall, 12 of 12 failed before and 12 of 12 passed after).
- **Self-deadlocks of a test's choreography.** The hang carried from report
  0053 section 5.2, `boot_timer_stop::a_boot_timer_whose_last_drop_is_paused_before_the_close_is_not_released`,
  was the test thread becoming the last holder of a test-only pause that only
  it could release; the product stop path is not affected (`b13fe767`; under
  contention 107 of 438 runs hung before, 0 of 2 002 after). A held gate of
  the rotation tests deadlocked the same way. A failed client thread could
  leave the harness serving for ever (`6c4f1843` and siblings).
- **Watchdogs and patience.** The replay watchdog bounds a step from the last
  executed line and its message reaches standard error (`2aa0e045`).
- **A test that required more than the product promises** (a waiter past
  the product's 5 s capacity wait) was restated on a frozen clock
  (`192b529f`).
- **Interactions between lines.** A test-only series green on its base met
  the behaviour of what had landed since; the integration gate found it
  (`3714c9a1`).

- **A process left running beside exclusive runs.** At the last gates, the
  runtime library failed two tests in one run and two other tests in an
  exclusive rerun, each comparing a real-time obligation with the test's own
  clock. Alone, the same tests passed 10 of 10, 20 of 20 and 19 of 20. The
  cause was the runner: it suspended only the first level of a registered
  long run, so a model-checking process of the verification kept about one
  and a half cores busy beside every "exclusive" run. Repaired (the whole
  process tree is suspended). With the repaired runner the same library run
  passed 995 of 995 on `795a1969`. The head was not at fault.
- **Answers late behind slow synchronisations.** The functional comparison
  with the reference broker found two scenarios in which a second SUBSCRIBE
  to the same filter got no SUBACK within the bench's quiet window (0.3 s),
  a candidate regression. The SUBACK was always sent: 750 iterations over
  the three store modes, never missing within 15 s. In the durable and log
  modes it was sometimes late: median 15–25 ms, tails to 0.56 s (once 4.9 s
  durable, 2.1 s log); volatile at most 11 ms. A system-call trace in the
  durable mode showed every late SUBACK sent within about 1 ms of the end of
  the store thread's write (synchronisations of 0.35 and 0.30 s, a 0.26 s
  write), with no gap without disk I/O: not a lost wake-up. The bench now
  replays once, on a 3 s window, a scenario that differs only by an empty
  quiet step, and records it as late (`f4525a36`). The full corpus has 137
  scenarios and 0 unclassified.
- **A test oracle that judged in the readers' order.** The long replay
  campaigns' check "read again without DUP" ordered every copy by the
  moment its client read it. A connection taken over can still hold, unread,
  the first deliveries the broker wrote to it before its successor's DUP
  copies, so a later reader flagged a correct broker (offline family,
  K = 0, no fault, seed 177; the same failure on `008f1005` and
  `f4525a36`). The broker's write order, probed on each client socket after
  every executed line, was correct. The copies are now ordered by
  connection, in the order a client identifier's connections were opened,
  and within a connection by its stream (`56b2ec4e1`; witness `9c213f8bc`,
  the kept history of seed 177).
- **Tests whose verdict depended on the storage medium's speed.** The store,
  core and runtime library tests were run once with their temporary
  directory on tmpfs, where a sync is nearly free (the verifications run on
  the machine's disk). The store crates and the core were clean; four
  tests were not, none for a store defect. The failed-checkpoint retry test
  let commits outrun the image worker, so the log length it compared
  depended on when the first failure was read (16 of 20 runs failed on
  tmpfs before; 50 of 50 on tmpfs and 10 of 10 on disk after); it now waits
  for the worker's result after each admission (`4697c7d21`). The automatic
  compaction test wrote at a fixed pace while its fixture admits only a few
  exchanges; it now waits for the worker (`be8ad6e7a`). The retained QoS 0
  batching test counted log frames that depend on how many consumes the
  runtime submitted during a sync; the writer now takes its turns at fixed
  points and the count is exact: one frame for the SUBSCRIBE and one per
  page of eight replays (`a4ed54180`; 30 of 30 on tmpfs, 10 of 10 on disk).
  The transient image-failure test of the rotation failed about one run in
  four, on sequences that depended on how long the first image took to
  write; every write now waits for an image the test does not hold, and the
  failure ends when the retry's image has been met at the cap rather than
  after a time (`ed5f0a841`). What each test pins is unchanged.
- **Tests that parked a thread of the shared reactor pool.** The witness of
  the bounded TLS Keep Alive grace stopped its transport at the end of a
  read turn and judged the deadline every 20 ms of real time for up to
  seven seconds; its transport ran on the process-wide reactor pool, so the
  stop parked one of its threads for that long, and concurrent tests with a
  one-second real-time Keep Alive on that thread were closed. With that
  test skipped, ten parallel runs of the `keep_alive` and `tls` filters went
  from 10 and 9 runs with a failure to none. Three witnesses now hold a
  transport of a reactor the test creates and judge on a frozen clock
  (`b1b545516`, `59445e297`, `034d85a18`), and the deferral witnesses use
  Keep Alive 10 s so that a CONNACK delayed behind another test cannot
  close their connection before the case begins (`78dc676e4`). Each still
  fails when the bound it pins is removed. After: ten parallel runs of the
  `keep_alive`, `tls` and `peer_deadlines` filters, none with a failure.
- **A stall test that wrote before the broker had stopped.** `kill -STOP`
  returns once the signal is sent; on a loaded machine the transport thread
  went on for milliseconds, read the PINGREQ written then and recorded it
  before the stall, and the broker then closed the connection correctly
  after six silent seconds. The stall now begins once every thread of the
  broker is in the stopped state (`543df05fd`); the failure message gives
  the broker's status, the close codes and the timings (`d71a60ebd`) and
  waits up to 10 s for a close record held by a loaded disk (`b34be8203`).

Not repaired: `the_tls_handshake_limit` fails under heavy load; one
`open_resolution` test failed once under load, not diagnosed.

## 6. Defects found in integrated code, and how

"Since" is the commit that introduced the defect when it is known; "found
by" is how it was first seen: a test written for another purpose, a
reception, a reading, a model, or the mechanical checker.

| # | Defect | Since | Found by | Repair | Witness |
| - | - | - | - | - | - |
| 1 | No close_notify after a client's DISCONNECT over TLS; libmosquitto exits in error | before the lot | Reception against the real client | `61a97cb6`, `e82e6ccb` | `tests/tls_close_wire.rs` |
| 2 | Plain TCP: a final reply queued as the peer sends its FIN is never written | before the lot | Test probe in `net.rs` | `61a97cb6` | `tests/half_close_wire.rs` |
| 3 | With a full progress lane a cancellation abandons stalled reports, including a Complete for bytes written | before the lot | Reading | `552724a7` | `a_completion_held_behind_a_full_progress_lane_survives_the_close` |
| 4 | Binding then closing a session of 30 000 recovered slots examined 30 000 slots at each (0 before) | `8ea09cc8` (this lot) | Reading of a count, then an honest count | `2a97f39e`; removing a session re-pointed only the moved row (`2dca987f`) | in the commit |
| 5 | The settle gate could end a wait almost a Keep Alive early (an extra idle wake-up, no wrong close) | `c28cd8e6` (this lot) | Reading | `1bce57e3`, `6af1d513`, `b9eabac4` | frozen-clock tests in the commits |
| 6 | A reconnect behind its own deferred retained Will never answered | before the lot | Wire test at the limit | `efcc3b6f` | `a_reconnect_waits_for_a_retained_will_at_the_retained_and_destination_limits` |
| 7 | A CONNECT starved behind a mass expiry | before the lot | Wire test at the limit | `bc11b83f` to `f1951138` | `session_expiry_with_the_session_store_full` |
| 8 | A broker refusing its store at start-up journals `shutdown_incomplete` | `5ca82b24` (Lot 14) | Reception | `04577fa4` | in the commit |
| 9 | A shard PUBREL or a QoS 0 frame written whole reported failed or refused; an untracked PUBLISH and a shard PUBREL lost at the peer's end; an expiry shifted by the flush; a write timeout replacing the end's cause | `61a97cb6` and before | Reading, then model mutations | `743daf13`, `552724a7` | `runtime_tests/input_end_flush.rs` |
| 10 | A single frame whose last byte left reported Failed at its deadline | before the lot (witness fails on `60c7faa1`) | Reading, then a model mutation | `9cf69d37` | in the commit |
| 11 | The kept wait bound recomputed on every QoS 1 wait (performance) | `82af13df` (this lot) | Reading, then hardware breakpoints | `831f50fe` | the oracle; breakpoint counts (measurement J) |
| 12 | A Will after a normal DISCONNECT parked behind a waiting publication and overtaken by the end of input | before the lot | Reading | `af0163b8` | `tests/disconnect_behind_wire.rs` |
| 13 | A committed lifecycle answer never asked for the Will read a waiting CONNECT needed (100 ms late, by the throttle) | before the lot | Reading, then a frozen-clock witness | `666d208a`, `df171a19` | `lifecycle_batch::a_committed_answer_that_empties_the_lifecycle_asks_for_the_will_read_at_once` |
| 14 | A nested inline dispatch ran with the outer sink's vectors still filled; a session change could be lost behind a closing flush that drained a later one | before the lot | Reading, then a debug assertion in the build without features; the loss reproduced later | `de61b711`, `b6ebc277` | `ad8558b4` |
| 15 | A delivery shard's wait cycle (a read refused at the head of its box, never gated) | before the lot; shards are off by default | Reading | `a179a21e` | `b62188ca` |
| 16 | A DISCONNECT already decoded when the transport fails gives a close as a loss and the Will | before the lot | Reading of a witness | `67afff8c` and section 2.3 | section 2.3 |
| 17 | A waiting publication admitted and delivered after the refusal that closed its connection | this lot (decoded-prefix series) | Reading | `6efe91b8` | in the commit |
| 18 | A DISCONNECT held at the look-ahead bound, or behind the wire progress deadline, gives a close as a loss and the Will | this lot (decoded-prefix series) | Model (exhaustive search) | `1eb2a954` | `b9539c17` |
| 19 | The trace recorder no longer compiled; no gate built its features | `61a97cb6` (this lot) | The build of a later line | `3857cfa4` | the fifth lint of the gates |
| 20 | A failed start in any storage mode reports the writer's stop overrun (`writer_shutdown_deadline`) instead of its own cause (`startup_deadline`, `listen_unavailable`, `recovery_deadline`, start-up collection and receipt-registration refusals) | before the lot | Load tests (observation), then a deterministic witness | `8f173dc1`; documented `d34966c8` | `1ffa8554` |
| 21 | A deferred PUBLISH, SUBSCRIBE or UNSUBSCRIBE retried after every lifecycle answer while other flights of the group stay live: each retry is refused again and spends a step of the drain | this lot (the drain barrier of section 2.4) | Counting the refused retries in a test | `b370b833` | `a_deferred_publication_is_not_retried_while_the_lifecycle_stays_live` |
| 22 | A close reason `outcome_unknown` declared and never constructed (dead code, no behaviour) | before the lot | Survey of every close code (section 2.3) | Not removed in the lot (still declared at `934d39db9`) | none needed |
| 23 | A partial packet whose rest arrived in time but was read late, after a stall of the reading thread, refused with `partial_packet_timeout`, its bytes in the socket | not dated (present at `f4525a36`) | The plain-TCP frozen reception in the new default, then a SIGSTOP witness | `eb5f41411` | `bf558f68d` |
| 24 | Keep Alive judged on the last packet read, and the TLS handshake bound before each read: a PINGREQ or a last handshake flight sent in time and read late closed the connection | not dated (present at `f4525a36`) | Reading, after row 23 | `a031887ab` | `f121a681f` |
| 25 | With reactor threads, Keep Alive judged between a transport's read and its record of the packet: a client whose PINGREQ was read closed as silent | not dated (present at `f4525a36`) | A wire test failing about one run in six | `11f60604d` | `d2aa93c84`; `stalled_reader_wire` 5 of 30 failing before, 0 of 30 after |
| 26 | A TLS turn ending after a read with the packet it completed unframed (a packet spanning a burst of records), closed for Keep Alive | not dated (present at `f4525a36`) | Reading of the repair of row 25 | `e50f6bc0a` | `111f5993e` |
| 27 | A TLS peer streaming records without application bytes never closed for Keep Alive | `a031887ab` (this lot: the deferral) | Reading of the repair of row 25 | `f06fac5ed` | `644bb588a` |
| 28 | A deferred Keep Alive re-armed at its past instant: the coordinator passed in a loop for the grace, for ever on a peer that records a packet before each grace ends | `a031887ab` (this lot) | Reading | `d33c63de6` | `9e79a1b60` ("2000 passes over 0 ns" before) |
| 29 | A publication lost when its signal (`Wake::wake`) or its task notification (`Link::notify`) coalesces into one already pending: the consumer sleeps with it unread until an unrelated signal | `4be87e63a` (before the lot) | Loom harnesses written for Lot 17 | `5dddd608c`, `fbf75fc94` | `2a1c5640f`, `d3196e6a4`, `a74fe27b8` |
| 30 | The same with a connection's activity flag: the connection not queued again, its packet waiting for the next one or the Keep Alive pass | before the lot (present at `6d6cdc64`) | Reading, after row 29, then Loom harnesses | `b767b4564` | `263212c60` |
| 31 | The first instant of the Keep Alive read grace taken from the pass's clock: a stop longer than the grace inside a pass closes a peer whose packet arrived in time | `f06fac5ed` (this lot) | A TLA+ model of the read deferral written for Lot 17 | `d894fa582` | `00896bf71` |
| 32 | The progress of a credit wait taken from the pass's clock: a stop inside a pass charged to the connections waiting for a credit | `ab68f460f` (before the lot) | Looking for every other start taken from a pass's clock, after row 31 | `35733ee82` | `bae6fba27` |

Two hardenings of section 2.13 are not defects of the product on Linux
today: a trial read of the socket interrupted by a signal (not reachable
on Linux, by reasoning; `ca0bc798d`, witnesses `2332c220e`) and two
records of a packet heard in one tick giving one mark (no wrong outcome
reachable, by reasoning; `8a1c6eefe`, witness `bccf6f8d5`).

The findings of the readings of the lifecycle wiring (section 2.8: a lost
wake of a hold, stale expiries, scan and settle costs, a set not dispatched
at its end) were in code not yet integrated when they were found, and were settled before it landed, each by
a test. No code that closes without the decoded-prefix judgement was found
to need it (section 2.3).

Defects found before integration in the lot's own lines (the first TLS
fast path left decrypted packets stranded at the end of the handshake; a
quadratic release of thousands of parked opens; a liveness regression of the
first lifecycle batching; the inline re-entry check able to stop the broker)
were repaired before their line landed and are not listed.

Three defects of the gates themselves: the integration script ran the wrong
test binary for the library with `test-hooks` on one push (a corrective run
on that head passed, and binaries are since taken from cargo's artefact
list); no gate built `model-trace,test-hooks` (row 19); the work branches
never ran the trace step of CI.

A fourth gap of the same kind: `tests/delivery_shards.rs` asserted
`session_expiry_per_turn == 4` in `ready` while the constant had been 16
since `8bb300af`. No gate run on the lot's branches ran that file. It was
found when the serving-mode default made the shard cases explicit, and
repaired (`2d223cd0`). The fact behind both: the CI workflow runs only on
pushes to the main branch and on pull requests, so the workspace-wide tests
never ran on the lot's branches during the lot. The integration gate ran a
chosen set of test binaries; the end-of-lot verifications ran the rest
(section 7).

Candidate regressions that turned out not to be product defects (section
5): failures of real-time tests caused by a process left running beside
exclusive runs; late SUBACKs behind slow synchronisations; a campaign seed
flagged by a test oracle that judged in the readers' order; tests whose
verdict depended on the storage medium's speed or on a shared reactor
thread being parked; and a conformance mutant that did not reach its
claim's assertion (section 2.12). The
verification also found that a `--workspace` build gives package `mqttiumd`
a different binary (features unify differently): a feature state the
integration gate does not cover.

## 7. End-of-lot verification

Every run below was made in a detached worktree, changing nothing; the
long-running ones alone on the machine unless stated. The verifications,
in order:

- **The earlier verification** ran on `008f1005` (models, Loom, TLC, the
  contract campaigns: 14 and 15 December, partly under shared load) and on
  `f4525a36` (everything that runs the product executable: 15 December).
  Its failures and the defects they led to are in sections 2.12 and 5.
- **The closing verification** ran on the candidate `50829c773` (`f4525a36`
  with the fixes of section 2.12 up to the bounded TLS grace and the test
  repairs of section 5), on 16 December, alone on the machine, in 6 h
  27 min (section 7.1).
- **Eight commits came after it** (`5bfc69aac` to `034d85a18`). One changes
  product code: `d33c63de6`, the re-judgment instant of a deferred Keep
  Alive. `5bfc69aac` changes the conformance mutant (its product code is
  unchanged outside the `mutants` feature), `05af51c9d` is the register
  record, and the five others are tests. What was run on them is section
  7.2; the gate on `034d85a18`, after which `dev/lot16` moved to it, is
  section 7.3.
- **The 24 commits of the ports** (`5c10ff756` to `934d39db9`, section
  2.13). Product code changes in eleven of them: the fence rule of the wake
  path (`5dddd608c`, `fbf75fc94`, `b767b4564`), the four reduced orderings
  (`1e4eb5c3d`, `dcc395006`, `92b5c7de5`, `80824d569`), the read grace and
  the credit stamp (`d894fa582`, `35733ee82`), the trial read
  (`ca0bc798d`) and the heard mark (`8a1c6eefe`); two others move code
  into functions the Loom harnesses can model, with no change of behaviour
  (`d3196e6a4`, `263212c60`); the rest are tests, a re-export for the
  harnesses, a model README paragraph and a lint. What was run on them
  before the final gate is in section 7.2; the final gate on `934d39db9` is
  section 7.4.

The CI workflow runs on pushes to the main branch and on pull requests
only, so the workspace-wide tests never ran on the lot's branches during
the lot; these verifications ran them.

### 7.1 The closing verification, on `50829c773`

| Step | Command | Result | Duration |
| - | - | - | - |
| Format | `cargo fmt --all --check` | clean | 12 s |
| Lints, the four feature sets of the workflow | `cargo clippy --workspace --all-targets --locked -- -D warnings`; the same with `--features mqttiumd-lab/kill-points`; `-p mqttiumd --all-targets --features mutants`; `-p mqttiumd --all-targets --features test-hooks` | clean | 98 s, 79 s, 70 s, 70 s |
| Conformance mutant patches | `git apply --check` of each | 59 of 59 apply | — |
| Corpus | `python3 tools/build_corpus.py --check` | 637 derived files, 0 not up to date | 1 s |
| Register | `python3 conformance/check.py --check` | 309 claims certified (MQTT 5.0 198, MQTT 3.1.1 111); rows: 5.0 direct 178 certified, 3.1.1 direct 101 certified | 34 s |
| Every test of `mqttiumd`, with `test-hooks` | `cargo test -p mqttiumd --features test-hooks --locked --no-fail-fast` | 1 397 passed, 0 failed, 14 ignored, 43 test binaries; the runtime library among them: 1 001 passed, 0 failed, 9 ignored | 1 213 s |
| Every other test of the workspace | `cargo test --workspace --exclude mqttiumd --locked --no-fail-fast` | 1 438 passed, 0 failed, 83 test binaries | 602 s |
| Runtime library, `test-hooks`, capped idle state | the library binary with `MQTTIUMD_CAPPED_IDLE=1` | 1 001 passed, 0 failed, 9 ignored | 585 s |
| Runtime library, no features, default state | the library binary | 944 passed, 0 failed, 9 ignored | 551 s |
| Runtime library, no features, capped idle state, the filters of the workflow | the library binary with `MQTTIUMD_CAPPED_IDLE=1`, filters `wait`, `deadline`, `idle`, `timer`, `reactor` | `wait`: 156 passed, **1 failed** (`runtime::tests::the_single_owner_wait_owes_the_counters_summary_only_while_a_count_is_unwritten`, `runtime_tests.rs:5384`), 1 ignored; the test passed alone, then 20 runs of the whole `wait` filter passed, 157 passed each. `deadline` 70, `idle` 20, `timer` 24, `reactor` 31 passed, 0 failed | 217 s, 17 s, 1 s, 2 s, 2 s; the 20 runs 216–224 s each |
| Conformance unit tests | `python3 -m unittest discover -s mqttiumd/conformance -p 'test_*.py'` | 32 tests, OK | 483 s |
| Conformance gate with mutants | `python3 mqttiumd/conformance/run.py --all --verify-mutants` | 309 claims played (builds 3 204.7 s, plays 1 510.19 s): 308 certified; 5.0 `MQTT-3.1.4-3` **not certified**: baseline passed, the mutant failed at an unrelated assertion; the same when played alone (section 2.12) | 4 741.2 s |
| Receipts | `python3 mqttiumd/conformance/check.py --check --receipts` | 1 error: the same claim | 17 s |
| k2a sweep, alone | `tools/run_k2a_sweep.sh` | pass: 64 calibration trials; 1 000 campaign trials, 1 000 usable, 0 errors (exploratory data, not an oracle verdict) | 291 s |
| WAL-prefix experiment | `tools/run_wal_prefix_experiment.sh` | pass: 9 frames of 4 120 bytes, every one of 30 cuts recovers before or after the commit; 30 WAL-image trials, 29 before, 1 after, 0 errors | under 1 s |
| Compatibility tests | `python3 -m unittest discover -s tests/compat -p 'test_*.py'` | 66 tests, OK | 6 s |
| Compatibility matrix against Mosquitto 2.1.4 (the pinned prebuilt reference), release build | `python3 tests/compat/run.py --reference … --broker …` | 137 scenarios: 105 same, 15 profile-refused, 7 reference-nonconformant, 10 unspecified, 0 defect; 35 expectations on `mqttiumd`: 34 pass, 0 fail, 1 not applicable | 58 s |
| Listener profiles | `python3 tests/compat/listener_profiles.py` | pass: TLS 1.3 on both brokers; exact and subtree subscriptions, owned session resumed, subscribed reading received on both; anonymous identifier resumed and pings before and after a journal rotation (7 928 publications acknowledged) | 2 s |
| Distribution build | `cargo build -p mqttiumd --profile dist --locked` | built; SHA-256 `d6d5ca178ee7bdc6894878d6e171e424ba6d164e45f149f2dff060da51f4ea79` | 282 s |
| Short checks of the CI workflow | `tools/check_kill_points.sh`; `cargo test -p mqttiumd-store-volatile --features log-write-points --test log_faults`; `mqttiumd-lab validate` (P1-02); `tools/test-install-tools.sh`; `tools/check_schemas.py`; `tools/test_product_event_details.py` against the release build; `tests/oracle/build_traces.py --check` and the oracle's unit tests; `tools/test_perf_gate.py`; `models/test_check_models.py` and `models/check_models.py`; `models/test_check_trace.py` | all pass: `log_faults` 9 passed; `validate` accepts 17 documents at `14b9ff44…8fea`; schemas: 661 documents, 0 disagreements; event details 8 tests; oracle 279 tests; models 18 tests, every model directory consistent; trace checker 323 tests (stopped by its 900 s limit in the shared run, passed alone) | 0–145 s each; trace checker 1 111 s alone |

### 7.2 What was run on the commits after `50829c773`

| Commits | Run | Result |
| - | - | - |
| `5bfc69aac` (the take-over mutant and its runtime test) | the runtime test without the mutant, before the change; the runtime library; `check.py --check` | the test passed before any change; library 1 002 passed, 0 failed; one claim digest moved (5.0 `MQTT-3.1.4-3`), every other identical |
| `05af51c9d` (register record `audit:L16-CLAIMS`) | an independent reading of that claim; the claim played with its mutant; `check.py --check`; corpus; mutant patches | sound; certified (baseline passed, mutant failed at its assertion; 31.3 s); 309 of 309 claims certified, 0 errors; corpus and patches clean |
| `9e79a1b60`, `d33c63de6`, `78dc676e4` (the re-judgment instant) | the two witnesses before the fix; every test of `mqttiumd` with `test-hooks`; every other test; the wait-bound filters in both idle states; `stalled_reader_wire`; `check.py --check` | witnesses failed before ("2000 passes over 0 ns of a deferred Keep Alive"), pass after; 1 402 passed, 0 failed; 1 438 passed, 0 failed; filters pass; `stalled_reader_wire` 20 of 20; 309 of 309 certified, claim digests identical |
| `b1b545516`, `59445e297`, `034d85a18` (witnesses on a reactor of their own) | ten parallel runs of the `keep_alive`, `tls` and `peer_deadlines` filters; the runtime library; claim digests | 0 of 10 runs with a failure for each filter (18, 53 and 19 tests); library 1 006 passed, 0 failed; digests unchanged |
| `5c10ff756` to `c4d5cef12` (the wake path, section 2.13) | the crate's Loom suites; lints; the runtime library; `check.py --check` | Loom 44 passed (2 134 s); lints clean; library 1 006 passed, 0 failed; 0 errors, claim digests identical to `034d85a18` |
| `00896bf71` to `35733ee82` (the read grace and the credit stamp) | the three witnesses before and after their fix; the runtime library; format and three lint sets; `check.py --check`; mutant patches | 3 of 3 fail before, pass after; library 1 009 passed, 0 failed; clean; 0 errors, no digest moved; patches apply |
| `2332c220e` to `934d39db9` (the trial read, the heard mark, the gap tests) | the witnesses before and after their fix; format and three lint sets; `check.py --check`; the runtime library, alone on the machine | witnesses fail before, pass after; clean; 198 + 111 claims certified, digests identical to `034d85a18`; library 1 015 passed, 0 failed |

The compatibility matrix, the listener profiles, the k2a sweep, the
WAL-prefix experiment and the distribution build were not run again after
`50829c773`; the distribution build of `934d39db9` is in section 7.4. Of
the eight commits up to `034d85a18` only `d33c63de6` changes what the
product executable does (the instant at which a deferred Keep Alive is
judged again); of the 24 after it, the eleven named at the head of this section.

### 7.3 The gate on `034d85a18`, 17 December

Run alone on the machine.

| Step | Command | Result | Duration |
| - | - | - | - |
| Static: format, the four lint sets, conformance mutant patches, corpus, register | `cargo fmt --all --check`; `cargo clippy --workspace --all-targets --locked -- -D warnings`; `-p mqttiumd-lab --features kill-points --all-targets`; `-p mqttiumd --features mutants --all-targets`; `-p mqttiumd --features test-hooks --all-targets` (each `--locked -- -D warnings`); `git apply --check` of each mutant; `tools/build_corpus.py --check`; `conformance/check.py --check` | clean; every mutant patch applies; corpus up to date; 0 errors | 20 min with the test builds |
| Every test of `mqttiumd`, with `test-hooks` | `cargo test -p mqttiumd --features test-hooks --locked --no-fail-fast` | 1 402 passed, 0 failed, 14 ignored, 43 test binaries; the runtime library among them: 1 006 passed, 0 failed, 9 ignored | 19 min (library 602 s) |
| Every other test of the workspace | `cargo test --workspace --exclude mqttiumd --locked --no-fail-fast` | 1 438 passed, 0 failed, 83 test binaries | 11 min |
| Conformance gate with mutants | `python3 conformance/run.py --all --verify-mutants` | 309 claims played, 309 certified, 0 not certified (builds 3 799.0 s, plays 1 703.13 s) | 5 528.2 s |

### 7.4 The final gate, on `934d39db9`

Started on 19 December. Build, static steps, Loom and the distribution
build under shared load; the two test runs and the conformance gate alone
on the machine.

| Step | Command | Result | Duration |
| - | - | - | - |
| Static: format, the four lint sets, conformance mutant patches, corpus, model directories, register | as in 7.3, plus `models/check_models.py` and `models/test_check_models.py` | clean; 59 of 59 mutant patches apply; corpus: 637 derived files, 0 not up to date, 0 stale; every model directory consistent; model checker's tests: 18, OK; register: 0 errors, MQTT 5.0 198 claims certified (direct rows 178 certified), MQTT 3.1.1 111 (direct rows 101 certified) | 36 min with the test builds |
| Every test of `mqttiumd`, with `test-hooks` | `cargo test -p mqttiumd --features test-hooks --locked --no-fail-fast` | 1 411 passed, 0 failed, 14 ignored, 43 test binaries; the runtime library among them: 1 015 passed, 0 failed, 9 ignored | 18 min (library 579 s) |
| Every other test of the workspace | `cargo test --workspace --exclude mqttiumd --locked --no-fail-fast` | 1 438 passed, 0 failed, 83 test binaries | 10 min |
| Loom, the crate's suites | `RUSTFLAGS="--cfg loom" cargo test -p mqttiumd --lib --locked loom -- --test-threads=1` | 44 passed, 0 failed | 2 042 s |
| Conformance gate with mutants | `python3 conformance/run.py --all --verify-mutants` | 309 claims played in one run (builds 3 409.8 s, plays 1 636.69 s): 307 certified, **2 not certified**. 3.1.1 `MQTT-3.8.4-3`, assertion `resubscribe-replaces`: baseline and mutant both guard-not-reached (no packet and no close within the witness's 5 s read bound; plays of 31.3 s and 24.1 s). 5.0 `MQTT-3.8.4-4`, assertion `rh0-resubscribe-resends-every-match`: baseline passed, mutant guard-not-reached (play of 12.0 s). Both witnesses play on the SQLite store | 5 072.3 s |
| The two statements replayed alone, with their mutants | `python3 conformance/run.py --only <statement> --verify-mutants`, three times each | 12 of 12 claim plays certified (both claims of each witness, three runs per statement); every play, baseline and mutant, 0.4 to 1.0 s | about 10 min |
| Distribution build | `cargo build -p mqttiumd --profile dist --locked` | built; SHA-256 `a1add943655858253ca3f1d5f354424641d60e02d63cff26b1f70b21c8372ce2` | — |

Every one of the 309 claims has a certifying receipt on `934d39db9`: 307
from the full run and 2 from the isolated replays. The full run itself did
not certify all of them: two plays were slow, and their cause is not
established (a storage stall of the test machine is suspected, not shown).
The gate on `034d85a18` certified 309 of 309 in one run (section 7.3).

Not run on `934d39db9`: the trace recorder's lint (`model-trace,test-hooks`),
TLC (no model specification changed after `008f1005`), the trace checker,
the receptions, the campaigns, the compatibility matrix and the other short
checks of 7.1.

### 7.5 Passed in the earlier verification, not run again

| Step | Head | Result | Duration |
| - | - | - | - |
| Every test binary and the doc tests of the workspace build with `mqttiumd-lab/kill-points`, the wire tests with `MQTTIUMD_TEST_BROKER_ARGS="--io-threads 2"` (the CI's second workspace run) | `f4525a36` | all pass; the `mqttiumd` library of that build 938 passed | 573 s for the library |
| The `mqttiumd` wire and binary tests without features (40 files); the `mqttiumd` library and wire tests of the workspace build without features, whose feature unification gives another binary | `f4525a36` | 379 passed, 0 failed; library 938 passed, wire files all pass | about 7 min; 589 s for the library |
| Read-failure reception | `008f1005` | pass | 1 558 s |
| The 18 contract campaigns (9 families × simulated and SQLite store) | `008f1005` | 18 of 18 PASS | 5–2 160 s per campaign |
| Long replay campaigns, K = 0, seeds 0..200, 9 families × faults off and on | `f4525a36` | 17 of 18; the offline family without faults failed at seed 177 on the test oracle of section 5; with its fix, 18 of 18 | 31–56 s each |
| Loop mutants, simulated and SQLite store | `f4525a36` | pass, pass | 1 467 s, 4 034 s |
| Qualifying runs ×2, recompute, killed campaign, transactional reception and negative | `f4525a36` | pass | 393–7 384 s |
| TLC, 19 model directories (`flow-pressure`, `lifecycle-batch` and `session-open-batch` ran in their own lines' gates) | `008f1005`; no model specification changed after it up to `934d39db9` (one README paragraph, `fba0ef472`) | 404 configurations with their declared outcome; 5 timed out under load (`MReceiptClosure-two-origins`, two `M1` safety configurations, one `MTransportCredit` liveness configuration, one `MReadyWork` liveness configuration) and passed alone, 3 runs each, on `f4525a36` | 10–9 205 s; 60–550 s alone |
| Loom | `008f1005` | 18 harnesses and the non-test guard pass; run again with the harnesses of section 2.13 on `c4d5cef12` (section 7.2) and in the final gate (section 7.4) | 1 064 s |
| Kept traces | `008f1005` | pass | — |
| Frozen receptions: plain TCP and QoS 1 | `f4525a36` | plain TCP: **failed** criterion B (framing) under shared load; criterion B alone passed 3 of 3 in each serving mode; its first failure had the shape of the partial-packet defect of section 2.12. QoS 1: **failed** in a unit test of the pilot (a proxy socket timeout under load), which passed 3 of 3 alone; the reception itself was not reached | 1 411 s, 2 501 s |

Durations of the runs on `008f1005` include waits for the machine under
shared load. Up to `934d39db9`, the core changed after `008f1005` by one
line (`795a1969`), and the lab, the stores' interface, the contracts, the
oracle and the scenarios not at all.

**Not run.** The other six product receptions (QoS 0, receipt, session,
expiry, the packet-identifier reuse and the publish-subscribe receptions);
the pilot proof and its mutants (Kani is not runnable on this machine;
`proofs/` and the files `proofs/credits/BODY.sha256` covers are unchanged
since the lot's base); the rebuild of the compatibility reference (no
network: the pinned prebuilt Mosquitto 2.1.4 was used); the
`model-trace,test-hooks` lint in the closing verification (it ran in the
integration gates).

## 8. What is not established

- **The single-owner residual over the Lot 15 base.** Its attribution is
  measured: front end, in code run once per step or wait. The threaded mode
  is back at the base in total CPU (measurement F). No remedy recovered the
  single-owner cells beyond the floor except the wait plumbing (io0 QoS 1
  −1.33 %, measurement J). Over this lot the plain cells are within their
  floor (measurement S, on `008f1005`). The comparison against `d990dd00`
  was not repeated at the end. Not identified: the QoS 1 growth of L2 data
  refills and of `Deliveries` (measurement G); whether the shipped GNU ld
  layout is systematically faster than the measured lld layouts.
- **CPU per delivery on the final head.** Not measured after `795a1969`
  on this lot's code, the fences of section 2.13 included (section 3.5).
- **The lifecycle selection**: its residual cost of +1.1–1.3 % instructions
  is not attributed, and the further limits are listed in section 2.8.
- **Record amendments decided and not yet written.** The records below
  describe behaviour the lot changed or added; their new text is decided
  at the end of the lot and is not in this report:
  - record 0076, point 5: the closes the broker decides for its own reason
    (connection deadlines, the wire progress deadline, the receive
    look-ahead bound, a take-over, the shutdown, a delivery or frame the
    client cannot accept, a shard attachment fault) are judged against the
    decoded prefix like a transport's end;
  - record 0069, section 3: the guarantees of the lifecycle selection, and
    one sentence that the runtime queues 16 due expiries per pass but takes
    none by a budget of its own; its verification paragraph names a model
    whose `Pass` action no longer describes the selection;
  - record 0030: the same sentence on due expiries; a fresh CONNECT on a
    full store with nothing due is no longer kept waiting by a continuous
    flow of other operations (by reading of the code, no test shows it);
    the expiry lane it describes no longer exists;
  - record 0074, note of 13 December: the successor of an unchanged detach
    waits in the lifecycle queue behind the detach, and the second of the
    two orders it describes no longer occurs;
  - a new record: a TLS connection past the handshake budget waits in the
    listener's backlog instead of being refused (the behaviour since
    `bf7d72ee`);
  - the default serving mode (record 0051 states the earlier default);
  - the positioning sentence of `docs/product-tcp.md` and
    `docs/migration-from-mosquitto.md`, which contradict each other;
  - the fixed start-up bound (10 s) and stop budget (5 s), stated as
    guarantees or opened as settings.
- **A test of the plain capped-idle `wait` filter**,
  `runtime::tests::the_single_owner_wait_owes_the_counters_summary_only_while_a_count_is_unwritten`,
  failed once in the closing verification (an idle runtime held a
  deadline where none is expected) and passed alone and in 20 runs of the
  whole filter. Cause not found.
- **Tests on a one-second real-time Keep Alive.** The parallel failures of
  section 5 came from tests with a Keep Alive of 1 s of real time sharing a
  reactor thread with a test that parked it. The three tests that parked
  it no longer do; the tests on a one-second real-time Keep Alive remain
  exposed to any other stall of their thread and are not moved to a frozen
  clock.
- **The CONNECT deadline is judged without reading what arrived first.**
  Unlike the three deadlines of section 2.12, the 3 s CONNECT deadline
  covers both the peer's CONNECT and the broker's open (records 0022 and
  0071): a broker stalled for 3 s or more closes a client without a
  CONNACK. A change of the order of judgment failed in the threaded mode,
  cause not found, and was left out of the lot.
- **A PINGREQ parked unparsed in the leftover buffer under input
  backpressure** is not covered by the deferral of section 2.12.
- **The read deferral has no formal model in this lot.** The deferral of
  Keep Alive, its grace, the trial read and the heard mark (sections 2.12
  and 2.13) are covered by their tests only: no TLA+ model, no trace check
  and no Loom harness of this lot's code covers them (the Loom harness of
  the trial read was not ported: this lot's flags are not taken from the
  module that switches to Loom's types). Their models and trace checks
  arrive with Lot 17.
- **The wake path's publication rule** is checked by Loom at a preemption
  bound of 3 for two producers and 4 for the single owner's two-cycle
  harness, not exhaustively; the TLA+ wake models assume sequential
  consistency (section 2.13).
- **An interrupted trial read is not reachable on Linux**, by reasoning,
  not by test; its retry is a portability hardening (section 2.13).
- **Two slow conformance plays on the final head.** The full conformance
  run on `934d39db9` did not certify 3.1.1 `MQTT-3.8.4-3`
  (`resubscribe-replaces`) and 5.0 `MQTT-3.8.4-4`
  (`rh0-resubscribe-resends-every-match`): their plays, on the SQLite
  store, reached the witness's 5 s read bound with no packet and no close.
  Replayed alone, three times each, every play took 0.4 to 1.0 s and
  certified. Why the two plays were slow is not established; a storage
  stall of the test machine is suspected, not shown (section 7.4).
- **The serving-mode default**: the single-owner mode stays experimental
  (section 2.11). In the new default the conformance gate, the
  compatibility matrix and two receptions ran (section 7); the other
  receptions did not.
- **The reconnect wave in the durable mode.** 4 000 clients reconnecting
  after a restart: 2 438 of 12 000 reconnects (three runs, `008f1005`)
  were closed at their 3 s CONNECT deadline without a CONNACK; after a
  cut, and in the `log` mode, none. Every CONNECT first sends a
  pending-Will check on the same control lane, and the writer ends a
  lifecycle group at any request that is not a Persist (read from the
  code), so the groups are small and the wave is bound by the disk's
  commits (measurement U). None of the levers (full groups during
  arrivals, the writer's CPU per commit, no commit for an open whose
  connection reached its deadline, an index of the due pending CONNECTs)
  is built.
- **The start-up bound and the stop budget are fixed.** Under disk load a
  log-mode broker can be refused at start (`startup_deadline`, the writer's
  10 s boot bound, `runtime/start.rs`) or left behind at its stop
  (`writer_shutdown_deadline`, the 5 s stop budget). Neither is an operator
  option. A refused start now reports its own cause, then the stop's
  overrun (`8f173dc1`). Whether they stay fixed is not decided.
- **Delivery shards**: their wait cycle is repaired by reading and a runtime
  witness, not on the wire. Whether a page answer frees `work_reads` without
  a box slot under shards is not tested.
- **Terminal outcomes**: liveness is checked at two frames; the 2 s flush
  fallback has one deterministic test; two sites sample the session clock at
  the settle of the same step.
- **The decoded prefix**: TLS-specific timing; Keep Alive is measured on the
  real clock; `mut-nolane` of `MReadBehindEnd` has no test; no real
  oversized delivery reaches its close site.
- **The rotation**: section 2.6.
- **Every disk-bound number** holds for the reference disk only, as stated
  in report 0053 section 5.1. Tests that failed on storage time-outs were
  reproduced only with synced writes. Late answers behind slow
  synchronisations reach half a second and more on this disk (section 5).
  The store, core and runtime library tests ran once on tmpfs (section 5);
  the wire tests and the campaigns did not.
- **Measurements of the last days** ran partly beside a model-checking
  process (3.5, caveat).
- **Receptions**: each of the fifteen passed end to end at some point of
  the lot after its repair; they were not played together on one head, and
  six were not played after `008f1005`. The long run of one reception
  (65 537 deliveries) is sensitive to load.
- **Tests that fail under heavy load, not repaired**:
  `limits_wire::the_tls_handshake_limit`; one `open_resolution` test failed
  once under load, not diagnosed.
- **Behaviour at limits**: receipt continuation-window pressure is not
  verified; `ready` does not announce the reference limit. A connect wave
  of 1 000 clients may overflow the listen backlog (2.8, not shown).
- **Settings**: many operator-facing values are fixed in the code; an
  inventory exists for the next lot. One cost of opening them: the store
  saves nine limits and refuses to start when they differ.
- No real power loss. The product executable was killed (SIGKILL) only in
  the restart measurements of the comparison document, at one size, once
  per stop and mode.

## 9. Method

Integration: each line was gated on its own branch, then assembled as a
batch of clean cherry-picks onto `dev/lot16` and pushed only after the
batch's full gates (fmt, clippy in five feature sets, core, lab, runtime
library in three configurations, the wire files, models and TLC of the
models touched, the trace recorder, corpus, register, mutant patches) were
green on the batch head; a failing step was classified (rerun alone,
compared with the previous head) before any push. Every test invocation is
bounded by a time limit outside the runner that serialises exclusive runs;
the exclusive runner settles the disk (a small synced write under 100 ms
five times in a row) before it starts.

The 28 commits after `f4525a36` were assembled on the candidate in the
same way, each repair with its witness run first on the code it repairs,
and verified by the runs of section 7. The 24 commits after `034d85a18`
port commits made first on Lot 17's code, with their witnesses, where
this lot has the mechanism (section 2.13); they were gated again on this
lot's code (sections 7.2 and 7.4).

Readings: every product line was read independently before integration;
when two readings disagreed, a second round with each reading given the
other's answer settled it; a rule that changes a decision record was
decided before the record changed. Records are signed once, at the end of
their line, on a result built, measured and re-read, and state guarantees.

Measurements (binaries named as in section 3; layout comparisons with
`tools/arm64_bench/layout_ab.py`, alternated, without address randomisation,
CPU from runs without counters):

| Name | Binaries | Form |
| - | - | - |
| A | one commit (tool validation) | 8 runs with and without randomisation; 6 layouts |
| B | `d990dd00` against `c8fc7be9` | K = 6, four cells |
| C | as B | per-function bill, io2 QoS 1 |
| D | `5e7e3407` against `86dc1303` (the wait bound before its later repairs) | K = 6; and one single-binary run |
| E | `d990dd00`, `6d6cdc64`, `03c14350` (the TLS commits before integration as `3c371f92`) | 6 passes each, without randomisation, system-call and allocation counts |
| F | `d990dd00`, `819f839c`, `0bb0b92f` (the per-wait commits before integration) | K = 6 |
| G | `d990dd00`, `60c7faa1`, `fd03afd2` | K = 6, per-symbol counters |
| H | `f68d8022` shuffled against ordered, and `d990dd00` | K = 8 |
| I | the shipped GNU ld binary of `f68d8022` against eight lld layouts of the same commit; atomic helpers by breakpoints and sampling, `f68d8022` against `d990dd00`; the loopback runs, `f68d8022` linked with the ordering file of measurement H against a shuffled layout of `d990dd00` | as stated in 3.1 and 3.4 |
| J | `f68d8022` against `b6992336` (the wait plumbing before integration), with a side A–D | K = 8 |
| K | `ffe6cb9e` against `9fcee3e0` | K = 8 |
| L | `ee756806` against `e6f03a9f` | breakpoint counts |
| M | `ae2a8207` against `0d233c01` | K = 4 |
| N | `a5e70475` against `83a1db7c` | K = 8 |
| O | `5a4cba28` against `ea70fb8d` (the step loop before integration) | K = 8 |
| Q | `47c30c04` (before the wiring) against `008f1005` | K = 8; profile of instructions, one per side |
| R | `47c30c04` against `795a1969` | K = 4, single-owner cells; lifecycle waves, 1 000 clients, three runs per side |
| S | `6d6cdc64` (the lot's base) against `008f1005` | K = 8, four cells including mTLS |
| T | `008f1005` in both serving modes against Mosquitto 2.1.4 | alternated passes, rates matched; a separate document, not in the repository |
| U | `008f1005`, reconnect wave of 4 000 durable clients | journals of the closes; commits and opens per commit |
| P | the parent of `adafa093` against `d4e7f890` (the Will read on a capacity release with its follow-up) | callgrind, 256 QoS 1 deliveries |
