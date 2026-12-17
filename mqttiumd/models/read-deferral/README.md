# Deadlines deferred to read what the peer sent

One model of a connection's deadline charged to the peer, Keep Alive or the
CONNECT deadline before the coordinator takes the CONNECT, judged by the
coordinator while the connection's transport reads the socket on another
thread. It is runtime-tier evidence: a TLA+ model with one configuration per
defect as it shipped, not a proof of the Rust code and not a replacement for
its tests.

| Module | Status | Question |
| - | - | - |
| `MReadDeferral` | refinement | Can the coordinator close a peer whose packet arrived in time, spin at zero time on a deferred deadline, or defer for longer than its grace? |

## What is modelled

The transport (`crates/mqttiumd/src/net.rs`, `net/tls.rs`). An input turn
that owes a read sets `ConnCore::reading` before its first read, frames what
it read, records a packet heard (`ConnCore::heard` changes: a mark), puts it
in the connection's input lane, signals, and clears the flag. A turn reads
at most `BURST` times (one read here), and every read is followed by the
parser. A TLS handshake turn (`Task::handshake_turn`) reads the client's
last flight and the CONNECT behind it, finishes the handshake with that
CONNECT decrypted, and keeps the flag set until the first active input turn
records it. Bytes that frame no packet (TLS records without application
data, a partial packet) may arrive at any time.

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

The check reads the heard mark, then the instant Keep Alive runs from, and
judges the deadline as `Peer::keep_alive_at` / `Peer::connect_at` give it
(`Peer::read_deferred_at`: the instant, or the deferral's recheck when
later). Past it, the code's predicates:

- Keep Alive defers iff `may_have_heard_since(mark) && (read_grace(last heard) || heard_mark() != mark)`;
- the CONNECT deadline defers iff `!connect_taken && (mark != 0 || may_have_heard_since(mark)) && (read_grace(acceptance) || heard_mark() != mark)`;

where `Connection::may_have_heard_since` is the socket peek, then the flag,
then the mark again, and `Peer::read_grace` opens a deferral at its first
call for a basis, is within the grace while `now < first + GRACE + 1`, and
moves the recheck to `min(now + STEP, first + GRACE + 1)` (past the grace:
`now + STEP`), never earlier than before. The model has the same
short-circuits: the grace is consulted only when the conjuncts before it
hold. Once taken, the CONNECT deadline is the broker's budget from the take
and is deferred by nothing.

Time is a logical clock `0..MaxClock` (6). One tick stands for the step of
a deferral (`READ_DEFER_STEP`) and the cell of the settle gate
(`SETTLE_GRID`); the deadline is 2 ticks from its basis, the broker's
budget 2, the grace (`READ_DEFER_GRACE`) 2.

Assumptions, each stated in the module:

- The transport reads and records the peer's packet before the grace a
  deferral opened ends: `Tick` is disabled while the packet is in the
  socket, read and not framed, or framed and not recorded, once the next
  tick would end the grace. That is what the grace is for; before a
  deferral opens, the transport may lag for any time.
- With `Stalls = "inside"` (every safety configuration) the whole broker
  may stop at any point for any time, between the pass reading its clock
  and the check reaching the deferral included. The liveness
  configurations use `"none"` (time passes only while the coordinator waits
  for a later instant): with the logical clock bounded, a stop that eats
  the clock would leave a deferral beyond the end of time, which is not a
  defect.
- `reading`, the mark and the peek are sequentially consistent: one step
  reads all three. Their memory orderings are a separate question, for a
  model checker of the Rust atomics.

Invariants:

- `NoCloseOfPacketReadInTime`: a close is never decided while a packet the
  peer sent at or before its deadline, before the judgment, is unaccounted
  (Keep Alive: the judgment's mark predates the packet's record; CONNECT:
  not taken).
- `NoSpinAfterPass`: asleep, the wait is armed later than the pass's own
  instant. A deferred deadline never leaves the wait at or before `now`, so
  consecutive passes have increasing instants.
- `DeferralWithinGrace`: a deferral with nothing recorded since the
  judgment's mark is decided within the grace from the first deferral.
- `ArmedAtTheDeadline`: the wait ends at the connection's deadline as the
  last settle computed it. `DeadlineBound`: it never ends after the
  deadline the connection has now.

`Progress` (under `FairSpec`: weak fairness of each transport step, of the
coordinator and of time; nothing of the peer): a packet sent in time is
served (Keep Alive: recorded heard; CONNECT: taken), and a peer that sends
no packet is closed, by its deadline or, sending bytes that frame none, at
the end of the grace.

## Configurations

| Configuration | Constants | Expected | Shows |
| - | - | - | - |
| `repaired-ka-plain` | Keep Alive, plain | every safety invariant holds | |
| `repaired-ka-tls` | Keep Alive, TLS | the same | |
| `repaired-connect-plain` | CONNECT, plain | the same | the take without a visit included |
| `repaired-connect-tls` | CONNECT, TLS | the same | the handshake turn included |
| `repaired-liveness-ka-tls` | Keep Alive, TLS, no stop | `Progress` holds | |
| `repaired-liveness-connect-tls` | CONNECT, TLS, no stop | `Progress` holds | |
| `released-judged-between-read-and-record` | Keep Alive, plain, no flag | `NoCloseOfPacketReadInTime` violated | the check runs between the transport's read and its record (fixed by `4b0cc9fc7`) |
| `released-connect-judged-between-read-and-record` | CONNECT, plain, no flag | the same | the same for the CONNECT |
| `released-tls-handshake-turn-without-flag` | CONNECT, TLS | the same | the handshake turn ends with the CONNECT decrypted and the flag clear (`4e43dee48`) |
| `released-burst-bound-before-parser` | Keep Alive, TLS | the same | the read bound ends a turn after a read, before the parser (`f97c4960a`) |
| `released-armed-in-the-past` | Keep Alive, plain | `NoSpinAfterPass` violated | a deferral leaves the deadline at its past instant (`126c45b12`) |
| `released-grace-not-bounded` | Keep Alive, TLS | `DeferralWithinGrace` violated | bytes that frame no packet defer without end (`ddf270ae4`) |
| `released-take-without-touch` | CONNECT, plain | `ArmedAtTheDeadline` violated | the take moves the deadline later and the settle gate keeps the old head (`e6f80e8c4`) |
| `released-grace-from-the-pass-clock` | Keep Alive, plain | `NoCloseOfPacketReadInTime` violated | the first deferral counts its grace from the pass's clock, read before a stop |
| `released-connect-grace-from-the-pass-clock` | CONNECT, plain | the same | the same for the CONNECT |

The repaired configurations encode the code as it is, except for the grace
of the first deferral: it counts from a clock read when the deferral is
recorded, while whether the check is within the grace and the recheck are
judged at the pass's `now`. Judging `within` on that fresh clock as well
would close a CONNECT recorded in time behind the pass's intake when the
broker stops inside the pass: the record is not taken by this pass, the
stop ends the grace on the fresh clock, and the mark read after the record
has not moved. With `within` at the pass's `now` the check defers and the
next pass takes the CONNECT.

The other instants a pass takes from its clock were asked the same
question, with a stop inside the pass allowed in every safety
configuration. The judgment that the deadline has passed, at a stale `now`,
can only be late. The recheck at `now + STEP` may already be past when the
wait starts: the wait then ends once, and the next pass has a fresh `now`,
so it is not a spin (`NoSpinAfterPass` holds). The take of the CONNECT
reads its own clock. None closes a peer wrongly or spins.

## Counterexamples

Variables that changed, per step. Constants: deadline at 2, grace 2, step 1.

`released-judged-between-read-and-record` (10 states):

```
PeerSendPacket  the PINGREQ is in the socket
TxBegin         a turn starts; the flag is not set
TxRead          the socket is read empty; the packet is not framed yet
Tick, Tick      clock = 2
Resume, Intake  the pass at 2 pops the Keep Alive entry
JudgeMark       mark = 1 (the CONNECT's), basis 0
Decide          socket empty, flag clear, mark unchanged: closed
```

`released-connect-judged-between-read-and-record` is the same with the
CONNECT (mark 0).

`released-tls-handshake-turn-without-flag` (9 states):

```
PeerSendPacket  the last flight and the CONNECT are in the socket
HsRead          the handshake turn reads them, finishes with the CONNECT
                decrypted and clears the flag
Tick, Tick      clock = 2
Resume, Intake, JudgeMark  mark = 0
Decide          socket empty, flag clear, mark 0: closed
```

`released-burst-bound-before-parser` (11 states):

```
PeerSendPacket  the PINGREQ is in the socket
TxBegin         the flag is set
TxRead          the last read of the turn decrypts the PINGREQ
TxEnd           the turn ends at its read bound, before the parser: the
                flag is cleared, nothing recorded
Tick, Tick, Resume, Intake, JudgeMark (mark 1)
Decide          closed
```

`released-armed-in-the-past` (9 states):

```
PeerSendPacket  the PINGREQ is in the socket
Tick, Tick, Resume, Intake, JudgeMark (now = 2)
Decide          the socket holds bytes: deferred, first 2
Settle          the deadline stays at 2: the wait is armed at 2 <= now
```

`released-grace-not-bounded` (16 states):

```
PeerSendNoise   a TLS record without application data in the socket
Tick, Tick, Resume, Intake, JudgeMark
Decide          deferred at 2, first 2, recheck 3
Settle          armed 3
Tick x3         clock = 5, the end of the grace
Resume, Intake, JudgeMark
Decide          the socket still holds the record: deferred again at 5,
                nothing recorded since the mark
```

`released-take-without-touch` (16 states):

```
PeerSendPacket, TxBegin, TxRead, TxParse   the CONNECT is framed
Tick, Tick, Resume, Intake   the pass at 2 pops the CONNECT entry
TxEnd           the CONNECT is recorded and published; a signal
JudgeMark, Decide  mark 1: deferred, recheck 3
Settle          the settle gate records its head 3 at 2
Resume          the signal: a pass at 2
IntakeQueued    the CONNECT is taken for its password check, no visit,
                no touch: its deadline is now 2 + 2 = 4
Settle          the gate keeps the head 3: the wait ends where nothing is due
```

`released-grace-from-the-pass-clock` (16 states), the defect found by this
model:

```
PeerSendPacket  the PINGREQ is in the socket
Tick, Tick      clock = 2
Resume, Intake  the pass reads its clock: now = 2
JudgeMark       mark 1, past the deadline
Tick x3         the broker stops inside the pass until 5
Decide          the socket holds bytes: deferred, first = now = 2
Settle, Resume  the recheck 3 is past: a pass at 5
Intake, JudgeMark
Decide          5 >= 2 + 2 + 1: past the grace, the mark unchanged: closed,
                the PINGREQ still unread
```

`released-connect-grace-from-the-pass-clock` is the same with the CONNECT.

## Replays

| Configuration | Replayed by |
| - | - |
| `released-judged-between-read-and-record` | `keep_alive_read_record.rs`: `a_packet_read_and_not_yet_recorded_heard_defers_the_keep_alive`; on the wire, by chance, `stalled_reader_wire.rs`: `a_pingreq_sent_during_a_broker_stall_is_answered` |
| `released-connect-judged-between-read-and-record` | `connect_read_record.rs`: `a_connect_read_and_not_yet_recorded_defers_the_connect_deadline`; on the wire, by chance, `a_connect_sent_during_a_broker_stall_is_answered` |
| `released-tls-handshake-turn-without-flag` | `connect_tls_handshake.rs`: `a_connect_sent_with_the_last_handshake_flight_is_received_in_time` |
| `released-burst-bound-before-parser` | `keep_alive_tls_turn.rs`: `a_packet_completed_by_the_last_read_of_a_tls_turn_is_heard_in_that_turn`, `a_tls_input_turn_reads_at_most_one_burst` |
| `released-armed-in-the-past` | `read_deferral_wait.rs`: `a_deferred_keep_alive_is_judged_again_at_a_bounded_rate`, `a_deferred_connect_deadline_is_judged_again_at_a_bounded_rate` |
| `released-grace-not-bounded` | `keep_alive_tls_turn.rs`: `records_without_application_bytes_defer_keep_alive_for_a_bounded_grace`; `connect_read_record.rs`: `a_connect_never_taken_defers_the_connect_deadline_for_a_bounded_grace` |
| `released-take-without-touch` | `connect_take_settle.rs`: `the_take_of_a_connect_waiting_for_its_password_check_settles_its_deadline_again` |
| `released-grace-from-the-pass-clock`, `released-connect-grace-from-the-pass-clock` | none yet: REPLAY-TEST-PENDING in `read_deferral_wait.rs` |

The runtime tests are under `crates/mqttiumd/src/runtime_tests/` and the wire
test under `crates/mqttiumd/tests/`.

## Left out

Several connections and the order of the index heap (`runtime_tests/peer_deadlines.rs`),
the index's lower bounds within a cell of `SETTLE_GRID` (one tick here:
exact), the memory orderings of `reading` and `heard`, the TLS handshake's
own deadline and byte bound, the partial-packet timeout, the session open
after the take and the answer busy to a CONNECT held for a policy reload,
more than one packet from the peer, and more than one read per turn.

## Running

From `mqttiumd/`:

```bash
python models/check_models.py
python ../tools/formal/run_tlc.py --models-dir models/read-deferral
```

15 configurations; the largest explores 53,519 distinct states
(`repaired-connect-plain`), each runs in under 30 seconds.

## Correspondence

| Model action | Code | Replay |
| - | - | - |
| `PeerSendPacket` | the peer writes its PINGREQ, or its last handshake flight and its CONNECT | every test of the table above |
| `PeerSendNoise` | TLS records without application data, or a partial packet | `records_without_application_bytes_defer_keep_alive_for_a_bounded_grace` |
| `HsRead` | `Task::handshake_turn` and `Task::handshake_steps` (`net/tls.rs`): reading from the first read, carried to the first active turn | `a_connect_sent_with_the_last_handshake_flight_is_received_in_time` |
| `TxBegin` | `Task::input_turn` (`net.rs`, `net/tls.rs`) with a read owed: `ConnCore::reading` set | `a_packet_read_and_not_yet_recorded_heard_defers_the_keep_alive` |
| `TxRead` | the read of the socket (`Task::read_ciphertext` in TLS) | `a_packet_read_and_not_yet_recorded_heard_defers_the_keep_alive` |
| `TxParse` | the parser frames a packet | `a_packet_completed_by_the_last_read_of_a_tls_turn_is_heard_in_that_turn` |
| `TxEnd` | `record_heard` into `ConnCore::heard`, the input lane, the flag cleared; the read bound `BURST` | `a_packet_completed_by_the_last_read_of_a_tls_turn_is_heard_in_that_turn` |
| `Resume` | `Wake::wait_until` returns; `Runtime::turn_at` reads the clock | `a_deferred_keep_alive_is_judged_again_at_a_bounded_rate` |
| `Intake` | `PeerDeadlines::take_due`, the visit of `Runtime::connections_at` (`PeerDeadlines::touch`, the lane taken, `Runtime::take_connect`) | `a_connect_read_and_not_yet_recorded_defers_the_connect_deadline` |
| `IntakeQueued` | `Runtime::wait_for_credentials`: `Runtime::take_connect` without a visit | `the_take_of_a_connect_waiting_for_its_password_check_settles_its_deadline_again` |
| `JudgeMark` | `Runtime::peer_deadline_check`: `Connection::heard_mark`, `Connection::last_heard`, `Peer::keep_alive_at`, `Peer::connect_at` | `a_packet_read_and_not_yet_recorded_heard_defers_the_keep_alive` |
| `Decide` | `Connection::may_have_heard_since`, `Peer::read_grace` (`ReadDeferral::first`, `ReadDeferral::recheck`), the close; `PeerDeadlines::arm` | `a_deferred_connect_deadline_is_judged_again_at_a_bounded_rate`, `a_connect_never_taken_defers_the_connect_deadline_for_a_bounded_grace` |
| `Settle` | `Runtime::settle_wait`, `PeerDeadlines::settle` and its gate, then the wait | `the_take_of_a_connect_waiting_for_its_password_check_settles_its_deadline_again` |
| `Tick` | time; a stop of the broker | `a_pingreq_sent_during_a_broker_stall_is_answered` (whole broker, at a point it does not choose) |
| `Quiescent` | the end of the logical clock | none |
