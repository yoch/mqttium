# Deadlines deferred to read what the peer sent

Two models. `MReadDeferral` is a connection's deadline charged to the peer, Keep Alive or the
CONNECT deadline before the coordinator takes the CONNECT, judged by the
coordinator while the connection's transport reads the socket on another
thread. It is runtime-tier evidence: a TLA+ model with one configuration per
defect as it shipped, not a proof of the Rust code and not a replacement for
its tests.

| Module | Status | Question |
| - | - | - |
| `MReadDeferral` | refinement | Can the coordinator close a peer whose packet arrived in time, spin at zero time on a deferred deadline, defer for longer than its grace, or wait past the deadline? |
| `MStoppedReading` | refinement | While the transport has stopped reading, its lane towards the core full: can Keep Alive close a client whose bytes wait there, or miss one that is gone? |

The repaired configurations are the code with the read grace counted from
when its first deferral is recorded (`3065f3fc0`), an interrupted peek
retried (`d82d82f5d`) and a heard mark that changes at every record
(`6fc8edb0f`).

## What is modelled

The transport (`crates/mqttiumd/src/net.rs`, `net/tls.rs`). An input turn
that owes a read sets `ConnCore::reading` before its first read and frames
what it read. At the end of the turn, in this order and as separate steps:
it records a packet heard (`record_heard`: `ConnCore::heard` changes, a
mark), clears the flag, and publishes the packet in the connection's input
lane (`ConnCore::push_incoming_batch`), which signals the coordinator or,
when the connection's input queue is full of earlier input
(`FullLane`, Keep Alive only: a CONNECT is a connection's first packet),
holds the packet (`StalledState`). The coordinator's visit takes the
earlier input, room returns, and a later turn flushes the held packet
(`ConnCore::flush_held_incoming`). A turn reads at most `BURST` times (one read here), and every read is
followed by the parser. A TLS handshake turn (`Task::handshake_steps`) sets
the flag before it reads the client's last flight and the CONNECT behind
it; ending the handshake with that CONNECT decrypted (`Task::handshake_turn`,
`carried`), it keeps the flag set until the first active input turn
records it. Bytes that frame no packet (TLS records without application
data, a partial packet) may arrive at any time, again and again. A Keep
Alive peer may send a second PINGREQ after its first was recorded
(`MaxPkts = 2`), which moves the basis a deferral was opened for.

The coordinator (`crates/mqttiumd/src/runtime.rs`). A pass reads its clock
(`Runtime::turn_at`), takes the index entries due at that instant
(`PeerDeadlines::take_due`: popped when the deadline still is due, slid to
it otherwise), visits the connection when popped or when its lane holds a
packet (`Runtime::connections_at`: the visit touches the entry
(`PeerDeadlines::touch`), takes the lane, and runs
`Runtime::peer_deadline_check` when a deadline fired or the CONNECT is
pending), re-arms a popped entry (`PeerDeadlines::arm`), settles the index
head (`PeerDeadlines::settle`) and waits (`Wake::wait_until`). A CONNECT
queued for its password check is taken without a visit
(`Runtime::wait_for_credentials`); `Runtime::take_connect` stamps the take
from a clock read of its own, ends a deferral of the peer's part and touches
the entry.

The check reads the heard mark and the instant Keep Alive runs from, and
judges the deadline as `Peer::keep_alive_at` / `Peer::connect_at` give it
(`Peer::read_deferred_at`: the instant, or the deferral's recheck when
later). Past it, the code's predicates:

- Keep Alive defers iff `may_have_heard_since(mark) && (read_grace(last heard) || heard_mark() != mark)`,
  the grace begins anew while the transport leaves the input unread
  (`MStoppedReading`);
- the CONNECT deadline defers iff `!connect_taken && (mark != 0 || may_have_heard_since(mark)) && (read_grace(acceptance) || heard_mark() != mark)`;

where `Connection::may_have_heard_since` is three observations, three
steps of the model: the socket peek (`DecidePeek`), the flag (`DecideFlag`),
then the mark again (`Decide`). The peek (`peeked_or_heard_since`) finds
bytes exactly when the socket holds some unless it is interrupted; an
interrupted peek is retried, and four in a row answer "may have been
heard" whatever the socket holds; the model chooses that run freely at
every check. `Peer::read_grace` as fixed by `3065f3fc0`:
a first call for a basis reads the clock (`from = max(now, mono::now())`)
and opens the deferral with `first = recheck = from`; the check is within
the grace while the pass's `now < first + GRACE + 1`; the recheck moves to
`min(from + STEP, first + GRACE + 1)` (past the grace: `from + STEP`), never
earlier than before; a later call for the same basis takes `from = now`.
A Keep Alive deferral's basis is the record it was opened for: the code
compares `last_heard`, which since `6fc8edb0f` differs at every record,
even two in the same clock tick; the model compares the record's identity
(`marks`), not its instant. The model has the same short-circuits.

The settle gate (`PeerDeadlines::settle`): kept when the last settle was
less than `SETTLE_GRID` before, the head is the one it left and is not due,
the connection was not touched and, a Keep Alive, its transport heard
nothing since. Otherwise `PeerDeadlines::settle_head` keeps the head when
its deadline is not later, or later within the same cell of `SETTLE_GRID`
(`same_cell`), and moves it to the deadline otherwise.

Time is a logical clock `0..MaxClock` (6). One tick is the step of a
deferral (`READ_DEFER_STEP`); the grid is 2 ticks (`GridSize`, larger than
the step as in production: 100 ms against 20 ms); the deadline is 2 ticks
from its basis, the broker's budget 2 (3 in the grid configurations, so the
take crosses a cell), the grace (`READ_DEFER_GRACE`) 2, larger than the
step. The production ratios (a grace of 250 steps, a deadline of at least
15 cells) are not kept: the model keeps their order, not their size.

Time passes at any point (`Stalls = "inside"` in every safety
configuration): inside a pass, between the pass reading its clock and the
check reaching the deferral, and while the transport holds a packet it read
or recorded. The clock action forbids no state. The grace is named by the
safety property instead: a ghost, `realFirstDefer`, is the clock when the
first deferral of the current basis was decided, reset when the basis
moves (a record for Keep Alive, the take for the CONNECT); it is read from
the clock, never from the code's `ReadDeferral`. The liveness
configurations use `Stalls = "none"`: time passes only while the
coordinator waits for a later instant, and the transport may still lag
behind it.

Assumptions:

- A packet is in time when sent before its deadline: one sent at the very
  instant of the deadline races the judgment, which closes at `now >= at`.
- Two records give two marks (`6fc8edb0f`; see Equal marks).
- The three observations of `may_have_heard_since` are sequentially
  consistent steps; their memory orderings are for the Loom harnesses of
  the read record.

Invariants:

- `NoCloseOfPacketReadInTime`: a close is never decided while a packet the
  peer sent in time is unaccounted by the judgment (Keep Alive: the
  judgment's mark predates its record; CONNECT: not taken), unless the
  grace from the first real deferral of its basis ran out at the pass's
  instant (`GraceSpent`: a transport that records nothing for the grace).
- `NoSpinAfterPass`: asleep, the wait is armed later than the pass's own
  instant. A deferred deadline never leaves the wait at or before `now`.
- `DeferralWithinGrace`: a deferral with nothing recorded since the
  judgment's mark is decided within the grace from the first real
  deferral, never past it.
- `ArmedWithinGrid`: asleep, the wait never ends after the connection's
  deadline, and ends at the deadline the connection had when the wait was
  armed, or early within its cell of `SETTLE_GRID`. (A record moves a Keep
  Alive later without a visit: that wait ends early once and `take_due`
  slides the entry.)

`Progress` (under `FairSpec`: weak fairness of each transport step, of the
coordinator and of time; nothing of the peer):

- `PktOut ~> (Served \/ unreadClose \/ untakenClose)`: every packet sent in
  time is served (Keep Alive: recorded heard; CONNECT: taken), or the peer
  is closed past the grace from the first deferral, in one of two exits,
  each with its reach witness: its transport recorded nothing
  (`unreadClose`, `reach-unread-close`), or, a CONNECT, its transport
  recorded it and did not put it in the input queue within the grace (a
  transport stopped between the record and the publication;
  `untakenClose`, `reach-untaken-close`). The CONNECT deadline charges that
  second exit to the peer: the record shows the CONNECT arrived, and still
  the deferral ends with the grace. Both exits are bounded by the grace and
  `NoCloseOfPacketReadInTime`, checked in the same configurations, holds on
  them.
- `~PktOut ~> (closed \/ PktOut)`: a peer that sends no packet is closed,
  by its deadline or, sending bytes that frame none, at the end of the
  grace.

## Configurations

Constants unless stated: `MaxClock = 6`, `Span = 2`, `BrokerSpan = 2`,
`GraceSpan = 2`, `DeferStep = 1`, `GridSize = 2`, `MaxPkts = 1`,
`FullLane = FALSE`, `Stalls = "inside"`. Every configuration checks
deadlocks.

| Configuration | Kind | Constants | Expected | Shows |
| - | - | - | - | - |
| `repaired-ka-plain` | repaired | Keep Alive, plain | every safety invariant holds | (TLS is the same for Keep Alive but for the read bound's mutant) |
| `repaired-ka-two-packets` | repaired | Keep Alive, `MaxPkts = 2` | the same | a second PINGREQ moves the basis of a deferral |
| `repaired-connect-plain` | repaired | CONNECT, plain | the same | the take without a visit included |
| `repaired-connect-tls` | repaired | CONNECT, TLS | the same | the handshake turn included |
| `repaired-ka-held` | repaired | Keep Alive, plain, `FullLane = TRUE` | the same | the full input queue refuses the recorded PINGREQ until the coordinator takes the earlier input |
| `repaired-connect-grid` | repaired | CONNECT, plain, `BrokerSpan = 3` | the same | the take crosses a cell of the grid |
| `repaired-liveness-ka-tls` | repaired | Keep Alive, TLS, no stop | `Progress` and `NoCloseOfPacketReadInTime` hold | |
| `repaired-liveness-connect-tls` | repaired | CONNECT, TLS, no stop | the same | |
| `released-judged-between-read-and-record` | released | Keep Alive, plain, no flag | `NoCloseOfPacketReadInTime` violated | the check runs between the transport's read and its record (fixed by `4b0cc9fc7`) |
| `released-connect-judged-between-read-and-record` | released | CONNECT, plain, no flag | the same | the same for the CONNECT (`46b1d5e6c`) |
| `released-tls-handshake-turn-without-flag` | released | CONNECT, TLS | the same | the handshake turn ends with the CONNECT decrypted and the flag clear (`4e43dee48`) |
| `released-burst-bound-before-parser` | released | Keep Alive, TLS | the same | the read bound ends a turn after a read, before the parser (`f97c4960a`) |
| `released-armed-in-the-past` | released | Keep Alive, plain | `NoSpinAfterPass` violated | a deferral leaves the deadline at its past instant (`126c45b12`) |
| `released-grace-not-bounded` | released | Keep Alive, TLS | `DeferralWithinGrace` violated | bytes that frame no packet defer without end (`ddf270ae4`) |
| `released-take-without-touch` | released | CONNECT, plain, `BrokerSpan = 3` | `ArmedWithinGrid` violated | the take moves the deadline a cell later and the settle gate keeps the old head (`e6f80e8c4`) |
| `released-grace-from-the-pass-clock` | released | Keep Alive, plain | `NoCloseOfPacketReadInTime` violated | the first deferral counts its grace from the pass's clock, read before a stop (`3065f3fc0`) |
| `released-connect-grace-from-the-pass-clock` | released | CONNECT, plain | the same | the same for the CONNECT (`3065f3fc0`) |
| `released-interrupted-peek-as-empty` | released | Keep Alive, plain | `NoCloseOfPacketReadInTime` violated | four interrupted peeks answer an empty socket (`d82d82f5d`) |
| `released-connect-interrupted-peek-as-empty` | released | CONNECT, plain | the same | the same for the CONNECT |
| `reach-packet-sent` | reach | Keep Alive, plain | `NoPacketWitness` violated | the antecedent of `Progress`'s first clause |
| `reach-silent-peer` | reach | Keep Alive, plain | `NoSilentPeerWitness` violated (initial state) | the antecedent of its second clause |
| `reach-second-packet-resets-basis` | reach | Keep Alive, `MaxPkts = 2` | `NoBasisResetWitness` violated | a deferral for the first PINGREQ's basis, then one for the second's |
| `reach-gap-after-record` | reach | CONNECT, plain | `NoGapJudgedWitness` violated | the flag is loaded after the record and the flag's clear, the CONNECT not yet in the queue |
| `reach-ka-gap-after-record` | reach | Keep Alive, TLS | the same | the same for a PINGREQ |
| `reach-lasting-noise` | reach | Keep Alive, TLS | `NoNoiseCloseWitness` violated | bytes that frame no packet, found by the last check's peek, defer a silent peer until the grace ends; it is closed |
| `reach-served-after-deferral` | reach | Keep Alive, plain | `NoServedAfterDeferralWitness` violated | a PINGREQ deferred for is recorded |
| `reach-connect-served-after-deferral` | reach | CONNECT, TLS | the same | a CONNECT deferred for is taken |
| `reach-held-then-taken` | reach | Keep Alive, plain, `FullLane = TRUE` | `NoHeldThenTakenWitness` violated | a PINGREQ the full queue refused is put in it after the coordinator took the earlier input, and taken |
| `reach-unread-close` | reach | Keep Alive, plain | `NoUnreadCloseWitness` violated | a peer whose transport records nothing for the grace is closed |
| `reach-untaken-close` | reach | CONNECT, plain | `NoUntakenCloseWitness` violated | a CONNECT recorded and not put in the queue within the grace: the peer is closed |

The other instants a pass takes from its clock were asked the same
question, with a stop inside the pass allowed in every safety
configuration. The judgment that the deadline has passed, at a stale `now`,
can only be late. Whether the check is within the grace is judged at the
pass's `now`: judging it on a fresh clock would close a CONNECT recorded in
time behind the pass's intake when the broker stops inside the pass
(`a_connect_recorded_within_the_grace_is_answered_after_a_stop`). The take
of the CONNECT reads its own clock. None closes a peer wrongly or spins.

## Counterexamples

The steps of each trace TLC reports.

`released-judged-between-read-and-record`:

```
PeerSendPacket  the PINGREQ is in the socket
TxBegin         a turn starts; the flag is not set
TxRead          the socket is read empty; the packet is not framed yet
Tick, Tick      clock = 2
Resume, Intake  the pass at 2 pops the Keep Alive entry
JudgeMark       mark = 1 (the CONNECT's), basis 0
DecidePeek, DecideFlag, Decide  socket empty, flag clear, mark unchanged: closed
```

`released-connect-judged-between-read-and-record` is the same with the
CONNECT (mark 0).

`released-tls-handshake-turn-without-flag`:

```
PeerSendPacket  the last flight and the CONNECT are in the socket
HsBegin         the handshake turn sets the flag and reads
HsFinish        it finishes with the CONNECT decrypted and clears the flag
Tick, Tick, Resume, Intake, JudgeMark   mark = 0
DecidePeek, DecideFlag, Decide          socket empty, flag clear: closed
```

`released-burst-bound-before-parser`:

```
PeerSendPacket  the PINGREQ is in the socket
TxBegin, TxRead the last read of the turn decrypts the PINGREQ
TxRecord        the turn ends at its read bound, before the parser: nothing recorded
TxClearReading  the flag is cleared
Tick, Tick, Resume, Intake, JudgeMark (mark 1), DecidePeek, DecideFlag
Decide          closed
```

`released-armed-in-the-past`:

```
PeerSendPacket  the PINGREQ is in the socket
Tick, Tick, Resume, Intake, JudgeMark (now = 2)
DecidePeek      bytes in the socket
DecideFlag, Decide  deferred, first 2
Settle          the deadline stays at 2: the wait is armed at 2 <= now
```

`released-grace-not-bounded`:

```
PeerSendNoise   a TLS record without application data in the socket
Tick, Tick, Resume, Intake, JudgeMark, DecidePeek, DecideFlag
Decide          deferred at 2, first 2, recheck 3
Settle, Tick x3 clock = 5, the end of the grace
Resume, Intake, JudgeMark, DecidePeek, DecideFlag
Decide          the socket still holds the record: deferred again at 5,
                nothing recorded since the mark
```

`released-take-without-touch` (`BrokerSpan = 3`):

```
PeerSendPacket, TxBegin, TxRead, TxParse   the CONNECT is framed
TxRecord, TxClearReading   recorded (mark 1), the flag cleared
Tick, Tick, Resume, Intake   the pass at 2 pops the CONNECT entry
TxPublish       the CONNECT is published; a signal
JudgeMark, DecidePeek, DecideFlag
Decide          mark 1: deferred, recheck 3
Settle          the settle gate records its head 3 at 2
Resume          the signal: a pass at 2
IntakeQueued    the CONNECT is taken for its password check, no visit,
                no touch: its deadline is now 2 + 3 = 5, the next cell
Settle          the gate keeps the head 3: the wait ends a cell early
```

`released-grace-from-the-pass-clock`:

```
PeerSendPacket  the PINGREQ is in the socket
Tick, Tick      clock = 2
Resume, Intake  the pass reads its clock: now = 2
JudgeMark       mark 1, past the deadline
DecidePeek      bytes in the socket
DecideFlag
Tick            the broker stops inside the pass until 3
Decide          deferred, first = now = 2 (the real first deferral is at 3)
Settle, Tick, Tick, Resume   a pass at 5
Intake, JudgeMark, DecidePeek, DecideFlag
Decide          5 >= 2 + 2 + 1: past the grace by the pass's clock, the
                mark unchanged: closed, 2 ticks after the real first
                deferral, the PINGREQ still unread
```

`released-connect-grace-from-the-pass-clock` is the same with the CONNECT.

`released-interrupted-peek-as-empty`:

```
PeerSendPacket  the PINGREQ is in the socket
Tick, Tick, Resume, Intake, JudgeMark   past the deadline at 2, mark 1
DecidePeek      four peeks interrupted: taken for an empty socket
DecideFlag      no turn reading
Decide          mark unchanged: closed, the PINGREQ in the socket
```

`released-connect-interrupted-peek-as-empty` is the same with the CONNECT.

## Equal marks

`record_heard` stored the record's clock in nanoseconds plus one, so two
records in the same nanosecond stored the same mark; since `6fc8edb0f`
every record changes it (`two records of a packet heard at one instant give
two marks`, `4e4ce6025`). The mark and `Connection::last_heard` are the
same value, so an equal mark was an equal basis and no judgment changed:
no configuration showed a defect from it, and none is kept as released.
The model counts records (`marks`) and takes a Keep Alive deferral's basis
from that count, as the code now does.

## Replays

The runtime tests are under `crates/mqttiumd/src/runtime_tests/`, the wire
tests under `crates/mqttiumd/tests/`.

| Configuration | Replayed by |
| - | - |
| `released-judged-between-read-and-record` | `keep_alive_read_record.rs`: `a_packet_read_and_not_yet_recorded_heard_defers_the_keep_alive`; on the wire, by chance, `stalled_reader_wire.rs`: `a_pingreq_sent_during_a_broker_stall_is_answered` |
| `released-connect-judged-between-read-and-record` | `connect_read_record.rs`: `a_connect_read_and_not_yet_recorded_defers_the_connect_deadline`; on the wire, by chance, `a_connect_sent_during_a_broker_stall_is_answered` |
| `released-tls-handshake-turn-without-flag` | `connect_tls_handshake.rs`: `a_connect_sent_with_the_last_handshake_flight_is_received_in_time` |
| `released-burst-bound-before-parser` | `keep_alive_tls_turn.rs`: `a_packet_completed_by_the_last_read_of_a_tls_turn_is_heard_in_that_turn`, `a_tls_input_turn_reads_at_most_one_burst` |
| `released-armed-in-the-past` | `read_deferral_wait.rs`: `a_deferred_keep_alive_is_judged_again_at_a_bounded_rate`, `a_deferred_connect_deadline_is_judged_again_at_a_bounded_rate` |
| `released-grace-not-bounded` | `keep_alive_tls_turn.rs`: `records_without_application_bytes_defer_keep_alive_for_a_bounded_grace`; `connect_read_record.rs`: `a_connect_never_taken_defers_the_connect_deadline_for_a_bounded_grace` |
| `released-take-without-touch` | `connect_take_settle.rs`: `the_take_after_a_deferral_settles_the_connect_deadline_again_in_the_same_cell` (the schedule above: a deferred head settled, then the take within the settle gate's window); `the_take_of_a_connect_waiting_for_its_password_check_settles_its_deadline_again` (a take before the first deadline) |
| `released-grace-from-the-pass-clock` | `read_deferral_wait.rs`: `a_stop_inside_a_pass_does_not_spend_the_read_grace`, `a_stop_inside_a_pass_leaves_the_read_grace_bounded` |
| `released-connect-grace-from-the-pass-clock` | `read_deferral_wait.rs`: `a_stop_inside_a_pass_does_not_spend_the_connect_read_grace`, `a_connect_recorded_within_the_grace_is_answered_after_a_stop` |
| `released-interrupted-peek-as-empty` | `keep_alive_read_record.rs`: `an_interrupted_peek_is_retried_before_keep_alive_is_judged`, `a_peek_interrupted_every_time_defers_keep_alive` |
| `released-connect-interrupted-peek-as-empty` | `connect_read_record.rs`: `an_interrupted_peek_does_not_close_a_peer_whose_connect_waits_in_its_socket` |

The Loom harnesses of the read record (`crates/mqttiumd/src/net/loom_tests.rs`)
carry the memory orderings the model takes as sequentially consistent:
`loom_read_record_window_always_defers`, `loom_read_record_two_turns_always_defer`
and `loom_read_record_minimal_orderings_suffice` for the repaired order;
`loom_missing_reading_flag_closes_between_read_and_record` (both
judged-between-read-and-record configurations),
`loom_tls_handshake_clearing_reading_when_carried_fails`
(`released-tls-handshake-turn-without-flag`) and
`loom_interrupted_peek_taken_for_an_empty_socket_fails` (both
interrupted-peek configurations) for the defects, beside
`loom_tls_handshake_carry_always_defers` and
`loom_interrupted_peeks_always_defer`. They check orderings, not a
schedule: none stops a transport between its record and its publication.

Reach configurations replayed by a test that forces their schedule
(`read_record_gap.rs`: a transport stopped after `record_heard` and the
flag's clear, before `push_incoming_batch`, and the check run then):

| Configuration | Replayed by |
| - | - |
| `reach-gap-after-record` | `the_connect_deadline_judged_after_the_record_of_the_connect_defers` |
| `reach-ka-gap-after-record` | `keep_alive_judged_after_the_record_of_a_plain_turn_runs_from_it`, `keep_alive_judged_after_the_last_read_of_a_tls_turn_runs_from_its_record` |
| `reach-held-then-taken` | `keep_alive_judged_after_the_record_of_a_packet_the_full_lane_refuses_runs_from_it`: the queue full of earlier PINGREQs, the next recorded and refused, judged in the gap; it is answered after the coordinator takes the earlier input (one PINGRESP for each, the held one included) |

## Left out

Several connections and the order of the index
(`runtime_tests/peer_deadlines.rs`), the memory orderings of `reading`,
`heard` and the peek (Loom harnesses of the read record), errors of the
peek other than an interruption (a reset peer), the TLS handshake's own
deadline and byte bound, the partial-packet timeout, the session open after
the take and the answer busy to a CONNECT held for a policy reload, more
than one read per turn, and the two loads of `ConnCore::heard` in the check
(the mark, then `last_heard`): one step here, which loses nothing, since a
record between them moves the basis to the record's instant, never before
the pass's `now`, and the deadline judged from it is not yet due.

## A transport that has stopped reading

`MStoppedReading` is one client under Keep Alive and a transport that reads no
more once the packets that it framed have filled the lane towards the core
(`ConnCore::note_input`). A client whose bytes wait then, in the socket or in
the hands of the transport, has spoken, and only the broker has not listened:
past its deadline the grace of the read begins anew at each judgement
(`Connection::leaves_unread`, `Peer::read_grace`). The turn that takes these
bytes records them heard, even when they end no packet
(`ConnCore::record_read`), so the clock starts again there.

The core empties the lane when it pleases, and the client may send no more at
any point. In the `on-time` configurations no time passes inside a turn nor
before a judgement that is due: the bound on a dead client is stated there.

| Property | Statement | How it can fail |
| - | - | - |
| `NotJudgedUnheard` | A client is not closed when, at the start of the pass, its bytes waited and the input was stopped. | `mut-judged-unheard`: the code before the rule, which closed it once the grace of a late read was over. `mut-hand-forgotten`: the transport does not say that it holds bytes |
| `AWholeSpanFromTheReading` | Whoever is closed was silent for one and a half Keep Alive since the transport took up its reading, when its judgement began. | `mut-never-restarts`: the clock does not start again when a stopped input is read. `mut-part-not-recorded`: it does not for bytes that end no packet, and a client stopped in the middle of a long packet is closed as soon as it is read again |
| `ADeadClientIsFound` | A client that sends no more is closed one and a half Keep Alive after its last byte was taken, and the grace, at most. | `mut-any-stop`: every client of a full lane is spared, the silent ones too. `mut-stop-kept`: an input once stopped stays so for the coordinator, and a client that is gone after its bytes were read is never found |

The four `reach-` configurations show a client spared, one closed after it was
spared, a clock started again by a part of a packet, and a silent client closed
behind a full lane. How long the input may stay stopped is not in the model: the
store, the write of the answers and the wait for a credit have their own limits.

## Running

From `mqttiumd/`:

```bash
python models/check_models.py
python ../tools/formal/run_tlc.py --models-dir models/read-deferral
```

42 configurations. Of `MReadDeferral` the largest explores 1,036,698 distinct
states (`repaired-ka-two-packets`, about eight minutes with coverage on an idle
machine), the others at most 379,395 (`repaired-ka-held`). Of `MStoppedReading`
the two that pass explore 3,688,073 (`repaired`) and 2,222,075
(`repaired-on-time`), in seven and three minutes with coverage on a busy one.

## Correspondence

| Model action | Code | Replay |
| - | - | - |
| `PeerSendPacket` | the peer writes its PINGREQ, or its last handshake flight and its CONNECT | every test of the table above |
| `PeerSendNoise` | TLS records without application data, or a partial packet | `records_without_application_bytes_defer_keep_alive_for_a_bounded_grace` |
| `HsBegin` | `Task::handshake_steps` (`net/tls.rs`): `ConnCore::reading` set before `Task::read_ciphertext` | `a_connect_sent_with_the_last_handshake_flight_is_received_in_time` |
| `HsFinish` | the last flight read, the handshake finished, `Task::handshake_turn` keeping the flag when carried | `a_connect_sent_with_the_last_handshake_flight_is_received_in_time` |
| `TxBegin` | `Task::input_turn` (`net.rs`, `net/tls.rs`) with a read owed: `ConnCore::reading` set | `a_packet_read_and_not_yet_recorded_heard_defers_the_keep_alive` |
| `TxRead` | the read of the socket (`Task::read_ciphertext` in TLS) | `a_packet_read_and_not_yet_recorded_heard_defers_the_keep_alive` |
| `TxParse` | the parser frames a packet | `a_packet_completed_by_the_last_read_of_a_tls_turn_is_heard_in_that_turn` |
| `TxRecord` | the parser loop ends (the read bound `BURST`); `record_heard` into `ConnCore::heard` | `a_packet_completed_by_the_last_read_of_a_tls_turn_is_heard_in_that_turn` |
| `TxClearReading` | `ConnCore::reading` cleared after the record | `a_packet_read_and_not_yet_recorded_heard_defers_the_keep_alive` |
| `TxPublish` | `ConnCore::push_incoming_batch`: the queue takes the batch and signals, or `StalledState` holds it; `ConnCore::flush_held_incoming` | `a_connect_read_and_not_yet_recorded_defers_the_connect_deadline` |
| `Resume` | `Wake::wait_until` returns; `Runtime::turn_at` reads the clock | `a_deferred_keep_alive_is_judged_again_at_a_bounded_rate` |
| `Intake` | `PeerDeadlines::take_due`, the visit of `Runtime::connections_at` (`PeerDeadlines::touch`, the lane taken, `Runtime::take_connect`) | `a_connect_read_and_not_yet_recorded_defers_the_connect_deadline` |
| `IntakeQueued` | `Runtime::wait_for_credentials`: `Runtime::take_connect` without a visit | `the_take_of_a_connect_waiting_for_its_password_check_settles_its_deadline_again` |
| `JudgeMark` | `Runtime::peer_deadline_check`: `Connection::heard_mark`, `Connection::last_heard`, `Peer::keep_alive_at`, `Peer::connect_at` | `a_packet_read_and_not_yet_recorded_heard_defers_the_keep_alive` |
| `DecidePeek` | `Connection::may_have_heard_since`: the peek of the socket, `peeked_or_heard_since` | `a_connect_read_and_not_yet_recorded_defers_the_connect_deadline` |
| `DecideFlag` | `Connection::may_have_heard_since`: the load of `ConnCore::reading` | `a_packet_read_and_not_yet_recorded_heard_defers_the_keep_alive` |
| `Decide` | `Connection::may_have_heard_since`: the mark again; `Peer::read_grace` (`ReadDeferral::first`, `ReadDeferral::recheck`), the close; `PeerDeadlines::arm` | `a_stop_inside_a_pass_does_not_spend_the_read_grace`, `a_connect_never_taken_defers_the_connect_deadline_for_a_bounded_grace` |
| `Settle` | `Runtime::settle_wait`, `PeerDeadlines::settle` and its gate, `PeerDeadlines::settle_head`, then the wait | `the_take_of_a_connect_waiting_for_its_password_check_settles_its_deadline_again` |
| `Tick` | time; a stop of the broker | `a_stop_inside_a_pass_does_not_spend_the_read_grace` |
| `Quiescent` | the end of the logical clock | none |

`MStoppedReading`:

| Model action | Code | Replay |
| - | - | - |
| `Send` | the client writes packets, or the start of one | `a_client_gone_behind_a_stopped_reading_is_closed_once_its_bytes_are_read` |
| `Room` | the coordinator takes the lane of the connection | `keep_alive_does_not_judge_a_client_whose_messages_wait_for_the_store` |
| `Begin`, `Take` | `Task::input_turn` (`net.rs`, `net/tls.rs`): `ConnCore::reading` set, then the bytes in its hands or those of the socket | `a_client_gone_behind_a_stopped_reading_is_closed_once_its_bytes_are_read` |
| `Record` | `ConnCore::record_read` | `a_client_gone_behind_a_stopped_reading_is_closed_once_its_bytes_are_read` |
| `Clear` | `ConnCore::reading` cleared after the record | `a_client_gone_behind_a_stopped_reading_is_closed_once_its_bytes_are_read` |
| `Note` | `ConnCore::push_incoming_batch` leaves a packet without room, then `ConnCore::note_input` | `keep_alive_does_not_judge_a_client_whose_bytes_the_transport_holds` |
| `Judge` | `Runtime::peer_deadline_check`: `Connection::heard_mark`, `Peer::keep_alive_at` | `a_silent_client_is_closed_although_its_lane_is_full` |
| `Load` | `Connection::leaves_unread` | `keep_alive_does_not_judge_a_client_whose_messages_wait_for_the_store` |
| `Peek`, `Flag` | `Connection::may_have_heard_since` | `keep_alive_does_not_judge_a_client_whose_bytes_the_transport_holds` |
| `Decide` | `Peer::read_grace`, `Runtime::close_decided` | `keep_alive_does_not_judge_a_client_whose_messages_wait_for_the_store` |
| `Tick` | time | `keep_alive_does_not_judge_a_client_whose_messages_wait_for_the_store` |
