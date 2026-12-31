----------------------------- MODULE MReadyWork -----------------------------
(***************************************************************************)
(* MReadyWork: who gives a session with sendable work its next work turn.  *)
(* The coordinator's adapter of the owner (crates/mqttiumd/src/runtime/,   *)
(* --delivery-shards 0) with no periodic scan: a session whose row can     *)
(* leave must be named by the step that made it so, and get a turn.        *)
(*                                                                         *)
(* Owner state (crates/mqttiumd-core): per session, its Queued rows and    *)
(* its window (rows in flight, at most Window = Receive Maximum). A row is *)
(* sendable when it is queued and the window has room; Sendable is         *)
(* computed from those two numbers alone, never from the adapter's bits   *)
(* (Owner::ready_work_generation, with every other gate open).            *)
(*                                                                         *)
(* Steps of the owner, each followed at once by the adapter's rearm of the *)
(* sessions it names (runtime/: `rearm_ready_work`):                       *)
(*   StepRow    a commit or a page loads a row; it names its session.      *)
(*   StepAck    a PUBACK frees a slot; the input names its session.        *)
(*   StepSweep  the message clock evicts copies of several sessions and    *)
(*              names each of them (push_ready_target_once: first + extra) *)
(*   StepWork   a WorkAvailable turn: popped (the once-only flag cleared), *)
(*              one row sent if sendable, the session rearmed.             *)
(* Rearm: a flagged session is left alone; one with nothing sendable too;  *)
(* with room in the ordinary lane and nobody parked the flag is set and    *)
(* the turn pushed in front (queue_work_front), else the session is parked *)
(* once in pending_work, behind the others, which drain_pending_work moves *)
(* to the lane when room returns. Room counts the turns in the lane and    *)
(* the unstepped ACKs (Runtime::ordinary_room: ack_inputs are              *)
(* reservations); the lane takes LANE_TURNS turns at most (turn_room),     *)
(* a smaller Room.                                                         *)
(*                                                                         *)
(* Other threads publish an input and then signal the Wake: the swap of    *)
(* `pending` notifies only on its clear-to-set edge (model MWake). The     *)
(* adapter goes to wait only when settled, and the wait re-checks          *)
(* `pending` before it blocks.                                             *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    NumSessions, \* subscriber sessions, all connected
    Window,      \* Receive Maximum of each connection
    MaxRows,     \* rows published for one session in a run
    MaxSweeps,   \* message-clock evictions in a run
    Room,        \* capacity of the ordinary lane, in turns and ACKs
    Mutation     \* "none" or the name of a model mutation

Mutations == {"none", "NoReportOnRelease", "FirstTargetOnly", "KeepFlagAfterPop",
              "NoRecheck"}

ASSUME /\ NumSessions \in Nat \ {0} /\ Window \in Nat \ {0}
       /\ MaxRows \in Nat \ {0} /\ MaxSweeps \in Nat /\ Room \in Nat \ {0}
       /\ Mutation \in Mutations

Sessions == 1..NumSessions
SessionSets == SUBSET Sessions

VARIABLES
    loaded,   \* per session: rows the owner has taken in
    queued,   \* per session: rows Queued, not sent
    inflight, \* per session: rows holding a slot of the window
    arrRows,  \* per session: row inputs published, not stepped
    arrAcks,  \* per session: PUBACK inputs published, not stepped
    sweepIn,  \* evictions due, not stepped
    sweeps,   \* evictions that became due so far
    lane,     \* the WorkAvailable turns of the ordinary lane, in order
    flag,     \* Runtime::queued_work_sessions
    parked,   \* Runtime::pending_work, in order
    wake,     \* Wake::pending
    phase     \* "run", "prepare" (decided to wait), "sleep"

vars == <<loaded, queued, inflight, arrRows, arrAcks, sweepIn, sweeps, lane, flag,
          parked, wake, phase>>

Range(q) == {q[i] : i \in 1..Len(q)}
Sum(f) == LET S[n \in 0..NumSessions] ==
              IF n = 0 THEN 0 ELSE f[n] + S[n - 1]
          IN S[NumSessions]

\* Derived from the owner's numbers only.
SendableIn(q, inf, s) == q[s] > 0 /\ inf[s] < Window
Sendable(s) == SendableIn(queued, inflight, s)
HasTurn(s) == s \in Range(lane) \/ s \in Range(parked)
RoomOf(ln, acks) == IF Len(ln) + Sum(acks) < Room THEN Room - Len(ln) - Sum(acks) ELSE 0
Published(s) == loaded[s] + arrRows[s]
SentRows(s) == loaded[s] - queued[s]

Init ==
    /\ loaded = [s \in Sessions |-> 0]
    /\ queued = [s \in Sessions |-> 0]
    /\ inflight = [s \in Sessions |-> 0]
    /\ arrRows = [s \in Sessions |-> 0]
    /\ arrAcks = [s \in Sessions |-> 0]
    /\ sweepIn = 0 /\ sweeps = 0
    /\ lane = <<>> /\ flag = {} /\ parked = <<>>
    /\ wake = FALSE /\ phase = "run"

(***************************************************************************)
(* The wake of another thread, after it published: `pending.swap(true)`;   *)
(* on the clear-to-set edge, `notify_one` ends a blocked wait, whose       *)
(* re-check consumes the signal.                                           *)
(***************************************************************************)
Signal ==
    IF wake
    THEN UNCHANGED <<wake, phase>>
    ELSE IF phase = "sleep"
         THEN phase' = "run" /\ wake' = FALSE
         ELSE wake' = TRUE /\ UNCHANGED phase

\* A store answer or a committed publication for s is published.
ArriveRow(s) ==
    /\ Published(s) < MaxRows
    /\ arrRows' = [arrRows EXCEPT ![s] = @ + 1]
    /\ Signal
    /\ UNCHANGED <<loaded, queued, inflight, arrAcks, sweepIn, sweeps, lane, flag, parked>>

\* The client acknowledges a row in flight; a reactor publishes the PUBACK.
ArriveAck(s) ==
    /\ arrAcks[s] < inflight[s]
    /\ arrAcks' = [arrAcks EXCEPT ![s] = @ + 1]
    /\ Signal
    /\ UNCHANGED <<loaded, queued, inflight, arrRows, sweepIn, sweeps, lane, flag, parked>>

\* An eviction becomes due (its deadline is MDeadlineWait's business).
ArriveSweep ==
    /\ sweeps < MaxSweeps
    /\ sweeps' = sweeps + 1 /\ sweepIn' = sweepIn + 1
    /\ Signal
    /\ UNCHANGED <<loaded, queued, inflight, arrRows, arrAcks, lane, flag, parked>>

(***************************************************************************)
(* The adapter's rearm of the sessions a step named, read right after the  *)
(* step from the owner's new state (q, inf) and the ACKs still unstepped.  *)
(***************************************************************************)
RearmOne(s, st, q, inf, acks) ==
    IF s \in st.flag \/ ~SendableIn(q, inf, s)
    THEN st
    ELSE IF RoomOf(st.lane, acks) > 0 /\ st.parked = <<>>
         THEN [st EXCEPT !.flag = @ \cup {s}, !.lane = <<s>> \o @]
         ELSE IF s \in Range(st.parked)
              THEN st
              ELSE [st EXCEPT !.parked = Append(@, s)]

\* Names in order, folded left.
RearmAll(names, st, q, inf, acks) ==
    LET F[i \in 0..Len(names)] ==
            IF i = 0 THEN st ELSE RearmOne(names[i], F[i - 1], q, inf, acks)
    IN F[Len(names)]

Adapter == [lane |-> lane, flag |-> flag, parked |-> parked]

SetAdapter(st) == lane' = st.lane /\ flag' = st.flag /\ parked' = st.parked

\* The sessions of S, in increasing order.
SeqOf(S) == LET F[T \in SUBSET Sessions] ==
                IF T = {} THEN <<>>
                ELSE LET m == CHOOSE x \in T : \A y \in T : x <= y
                     IN <<m>> \o F[T \ {m}]
            IN F[S]

StepRow(s) ==
    /\ phase = "run" /\ arrRows[s] > 0
    /\ arrRows' = [arrRows EXCEPT ![s] = @ - 1]
    /\ loaded' = [loaded EXCEPT ![s] = @ + 1]
    /\ queued' = [queued EXCEPT ![s] = @ + 1]
    /\ SetAdapter(RearmAll(<<s>>, Adapter, queued', inflight, arrAcks))
    /\ UNCHANGED <<inflight, arrAcks, sweepIn, sweeps, wake, phase>>

StepAck(s) ==
    /\ phase = "run" /\ arrAcks[s] > 0
    /\ arrAcks' = [arrAcks EXCEPT ![s] = @ - 1]
    /\ inflight' = [inflight EXCEPT ![s] = @ - 1]
    /\ SetAdapter(RearmAll(<<s>>, Adapter, queued, inflight', arrAcks'))
    /\ UNCHANGED <<loaded, queued, arrRows, sweepIn, sweeps, wake, phase>>

\* The eviction removes one copy holding a slot from each session of S
\* (no slot whose PUBACK is already published). The input names no
\* session: only the step's report reaches the adapter.
Evictable == {s \in Sessions : inflight[s] > arrAcks[s]}
Reported(S) ==
    CASE Mutation = "NoReportOnRelease" -> <<>>
      [] Mutation = "FirstTargetOnly" /\ S # {} -> <<Head(SeqOf(S))>>
      [] OTHER -> SeqOf(S)

StepSweep(S) ==
    /\ phase = "run" /\ sweepIn > 0
    /\ S \subseteq Evictable
    /\ sweepIn' = sweepIn - 1
    /\ inflight' = [s \in Sessions |-> IF s \in S THEN inflight[s] - 1 ELSE inflight[s]]
    /\ SetAdapter(RearmAll(Reported(S), Adapter, queued, inflight', arrAcks))
    /\ UNCHANGED <<loaded, queued, arrRows, arrAcks, sweeps, wake, phase>>

\* pop_ordinary_input clears the flag of the turn it pops; the turn's
\* plan sends one row if it can; the input names its session.
StepWork ==
    /\ phase = "run" /\ Len(lane) > 0
    /\ LET s == Head(lane)
           popped == [lane |-> Tail(lane),
                      flag |-> IF Mutation = "KeepFlagAfterPop" THEN flag ELSE flag \ {s},
                      parked |-> parked]
           sends == Sendable(s)
           q2 == IF sends THEN [queued EXCEPT ![s] = @ - 1] ELSE queued
           inf2 == IF sends THEN [inflight EXCEPT ![s] = @ + 1] ELSE inflight
       IN /\ queued' = q2 /\ inflight' = inf2
          /\ SetAdapter(RearmAll(<<s>>, popped, q2, inf2, arrAcks))
    /\ UNCHANGED <<loaded, arrRows, arrAcks, sweepIn, sweeps, wake, phase>>

\* drain_pending_work: the oldest parked session gets a turn when the
\* lane has room again, without asking whether it is still ready.
DrainParked ==
    /\ phase = "run" /\ Len(parked) > 0 /\ RoomOf(lane, arrAcks) > 0
    /\ LET s == Head(parked) IN
       /\ parked' = Tail(parked)
       /\ IF s \in flag
          THEN UNCHANGED <<lane, flag>>
          ELSE flag' = flag \cup {s} /\ lane' = Append(lane, s)
    /\ UNCHANGED <<loaded, queued, inflight, arrRows, arrAcks, sweepIn, sweeps, wake, phase>>

\* Nothing left that only another pass would find (Runtime::settled):
\* no turn, no parked session, no input published and not taken.
Settled ==
    /\ Len(lane) = 0 /\ Len(parked) = 0
    /\ \A s \in Sessions : arrRows[s] = 0 /\ arrAcks[s] = 0
    /\ sweepIn = 0

PrepareWait ==
    /\ phase = "run" /\ Settled
    /\ phase' = "prepare"
    /\ UNCHANGED <<loaded, queued, inflight, arrRows, arrAcks, sweepIn, sweeps, lane, flag,
                   parked, wake>>

\* Wake::wait_until: `pending.swap(false)` under the lock ends the wait at
\* once; otherwise the thread blocks. NoRecheck blocks without looking.
Block ==
    /\ phase = "prepare"
    /\ IF wake /\ Mutation # "NoRecheck"
       THEN wake' = FALSE /\ phase' = "run"
       ELSE phase' = "sleep" /\ UNCHANGED wake
    /\ UNCHANGED <<loaded, queued, inflight, arrRows, arrAcks, sweepIn, sweeps, lane, flag,
                   parked>>

\* Every row published was sent and acknowledged, every eviction stepped,
\* and the adapter waits with nothing owed.
Terminal ==
    /\ \A s \in Sessions : Published(s) = MaxRows /\ queued[s] = 0 /\ inflight[s] = 0
                           /\ arrRows[s] = 0 /\ arrAcks[s] = 0
    /\ sweeps = MaxSweeps /\ sweepIn = 0
    /\ phase = "sleep" /\ ~wake

Quiescent == Terminal /\ UNCHANGED vars

Next ==
    \/ \E s \in Sessions : ArriveRow(s)
    \/ \E s \in Sessions : ArriveAck(s)
    \/ ArriveSweep
    \/ \E s \in Sessions : StepRow(s)
    \/ \E s \in Sessions : StepAck(s)
    \/ \E S \in SessionSets : StepSweep(S)
    \/ StepWork
    \/ DrainParked
    \/ PrepareWait
    \/ Block
    \/ Quiescent

Spec == Init /\ [][Next]_vars

\* The adapter runs when it has a step. The only release assumed is the
\* acknowledgement of a row in flight; nothing is assumed of new rows,
\* evictions or other traffic.
AdapterStep ==
    \/ \E s \in Sessions : StepRow(s) \/ StepAck(s)
    \/ \E S \in SessionSets : StepSweep(S)
    \/ StepWork \/ DrainParked \/ PrepareWait \/ Block

FairSpec ==
    /\ Spec
    /\ WF_vars(AdapterStep)
    /\ \A s \in Sessions : WF_vars(ArriveAck(s))

(***************************************************************************)
(* Safety.                                                                 *)
(***************************************************************************)

TypeOK ==
    /\ loaded \in [Sessions -> 0..MaxRows]
    /\ queued \in [Sessions -> 0..MaxRows]
    /\ inflight \in [Sessions -> 0..Window]
    /\ arrRows \in [Sessions -> 0..MaxRows]
    /\ arrAcks \in [Sessions -> 0..Window]
    /\ sweepIn \in 0..MaxSweeps /\ sweeps \in 0..MaxSweeps
    /\ lane \in Seq(Sessions) /\ Len(lane) <= Room
    /\ flag \subseteq Sessions
    /\ parked \in Seq(Sessions) /\ Len(parked) <= NumSessions
    /\ wake \in BOOLEAN
    /\ phase \in {"run", "prepare", "sleep"}

\* The plain statement: no connected session with a sendable row while
\* the adapter sleeps with neither a turn of its own nor a wake pending.
NoStrandedWork ==
    ~\E s \in Sessions : Sendable(s) /\ phase = "sleep" /\ ~HasTurn(s) /\ ~wake

\* Stronger, at every state: a session with a sendable row has a turn of
\* its own in the lane or in pending_work. Read from the queues, not from
\* the once-only flag (Runtime::stranded_work reads the flag too).
TurnForReadyWork == \A s \in Sessions : Sendable(s) => HasTurn(s)

\* An adapter asleep has nothing to do and nothing published unread.
NoSleepOverWork == phase = "sleep" => Settled

(***************************************************************************)
(* Progress under FairSpec: every published row is eventually sent.       *)
(***************************************************************************)
EveryRowSent ==
    \A s \in Sessions : \A n \in 1..MaxRows : (Published(s) >= n) ~> (SentRows(s) >= n)

(***************************************************************************)
(* Non-vacuity: each the negation of a state TLC must reach.               *)
(***************************************************************************)

\* Two sessions ready at once share one slot: one turn in the lane, the
\* other parked.
NoSharedSlotWitness ==
    ~(\A s \in Sessions : Sendable(s)) \/ Len(lane) = 0 \/ Len(parked) = 0

\* A signal raised while the adapter prepares its wait is found by the
\* re-check.
NoSignalWhilePreparingWitness == ~(phase = "prepare" /\ wake)

=============================================================================
