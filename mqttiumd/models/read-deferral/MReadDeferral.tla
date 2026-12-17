---------------------------- MODULE MReadDeferral ----------------------------
(***************************************************************************)
(* MReadDeferral: one connection's deadline charged to the peer (Keep      *)
(* Alive, or the CONNECT deadline before the take), judged by the          *)
(* coordinator while the connection's transport reads the socket on        *)
(* another thread (plain TCP or TLS).                                      *)
(*                                                                         *)
(* Transport (net.rs, net/tls.rs): an input turn that may read sets        *)
(* `reading` before its first read, frames what it read, records a packet  *)
(* heard (record_heard: the `heard` mark changes) and clears `reading`. A  *)
(* TLS handshake turn reads the client's last flight with the CONNECT      *)
(* behind it, and, ending the handshake with that CONNECT decrypted, keeps *)
(* `reading` set until the first active input turn records it. A TLS input *)
(* turn reads at most BURST times, and every read is followed by the       *)
(* parser.                                                                 *)
(*                                                                         *)
(* Coordinator (runtime.rs): a pass at its instant `now` takes the entries *)
(* of the deadline index due at `now` (PeerDeadlines::take_due), visits    *)
(* the connection (takes its input lane, then Runtime::peer_deadline_check *)
(* when a deadline is due or the CONNECT is pending), re-arms the entry,   *)
(* settles the index head (PeerDeadlines::settle) and waits until the head *)
(* or a signal. The check reads the heard mark, then the instant Keep      *)
(* Alive runs from, judges the deadline (Peer::keep_alive_at,              *)
(* Peer::connect_at) and, past it, defers while the peer may have been     *)
(* heard (Connection::may_have_heard_since: bytes in the socket, a turn    *)
(* reading, or a mark that moved) for the grace of Peer::read_grace, which *)
(* also moves the instant the deadline is judged again past `now`.         *)
(*                                                                         *)
(* Time is a logical clock 0..MaxClock; one tick stands for the step of a  *)
(* deferral (READ_DEFER_STEP) and the cell of the index's settle gate      *)
(* (SETTLE_GRID). Atomicity of `reading` against `heard` and the peek is   *)
(* assumed sequentially consistent (SeqCst store and load of `reading`,    *)
(* the socket's own lock): the weak-memory question is not asked here.     *)
(***************************************************************************)
EXTENDS Integers

CONSTANTS
    Kind,        \* "keep_alive" or "connect"
    Transport,   \* "plain" or "tls"
    MaxClock,    \* the clock runs 0..MaxClock
    Span,        \* the deadline from its basis (Keep Alive x 1.5, CONNECT_DEADLINE)
    BrokerSpan,  \* the CONNECT deadline from the take (the broker's budget)
    GraceSpan,   \* READ_DEFER_GRACE
    DeferStep,   \* READ_DEFER_STEP
    Stalls,      \* when time may pass: "none", or "inside" (anywhere, inside a pass too)
    Mutation     \* "none" or the defect as it shipped

Mutations == {"none", "NoReadingFlag", "HandshakeNoCarry", "BurstEndsBeforeParse",
              "DeferInPast", "UnboundedGrace", "NoTakeTouch", "GraceFromPassClock"}

Horizon == MaxClock + Span + BrokerSpan + GraceSpan + DeferStep
NoDue == Horizon + 1   \* no deadline: wait for a signal only
NONE == NoDue          \* ReadDeferral::NONE (basis u64::MAX)

ASSUME /\ Kind \in {"keep_alive", "connect"}
       /\ Transport \in {"plain", "tls"}
       /\ MaxClock \in Nat \ {0} /\ Span \in Nat \ {0} /\ BrokerSpan \in Nat \ {0}
       /\ GraceSpan \in Nat \ {0} /\ DeferStep \in Nat \ {0}
       /\ Stalls \in {"none", "inside"} /\ Mutation \in Mutations

Max(a, b) == IF a > b THEN a ELSE b
Min(a, b) == IF a < b THEN a ELSE b

VARIABLES
    clock,
    \* the peer and the socket
    pktSent,    \* the peer sent its packet (a PINGREQ, or its CONNECT)
    sockPkt,    \* the socket holds that packet
    sockNoise,  \* the socket holds bytes that frame no packet
    \* the transport (ConnCore, net::Task, tls::Task)
    hs,         \* TLS handshake not finished
    tx,         \* "idle"; in a turn: "read" (may read), "parse" (after its
                \* read), "end" (parsed after its read: the read bound is reached)
    bufPkt,     \* a complete packet read and not framed (plaintext, leftover)
    framed,     \* a packet framed by this turn, not yet recorded heard
    reading,    \* ConnCore::reading
    marks,      \* ConnCore::heard as a mark: 0 never heard, +1 per record
    heardAt,    \* the instant of the last record (Connection::last_heard)
    lane,       \* a packet published in the input lane, not taken
    wake,       \* Wake::pending
    \* the coordinator
    cphase,     \* "sleep", "intake", "judge", "decide", "settle"
    passNow,    \* the instant of the current (or last) pass
    popped,     \* take_due popped the entry: the visit re-arms it
    markSeen,   \* heard_mark read by the check
    basisSeen,  \* last_heard read by the check
    taken,      \* Peer::connect_taken
    takenAt,    \* Peer::connect_taken_ns
    dBasis,     \* ReadDeferral::basis (NONE for none)
    dFirst,     \* ReadDeferral::first
    dRecheck,   \* ReadDeferral::recheck
    indexDue,   \* the entry of the connection in PeerDeadlines (NoDue: none)
    settledAt,  \* the settle gate: the pass of the last settle, -1 forgotten
    settledDue, \*   the head it left
    settledMark,\*   the heard mark it read
    armed,      \* D of the wait
    closed,
    \* history, for the invariants
    falseClose, \* closed while a packet sent in time was not accounted
    lateDefer,  \* deferred past the grace with nothing recorded since the mark
    exactArm    \* the last wait armed at the connection's deadline

vars == <<clock, pktSent, sockPkt, sockNoise, hs, tx, bufPkt, framed, reading, marks,
          heardAt, lane, wake, cphase, passNow, popped, markSeen, basisSeen, taken,
          takenAt, dBasis, dFirst, dRecheck, indexDue, settledAt, settledDue, settledMark,
          armed, closed, falseClose, lateDefer, exactArm>>

peerVars == <<pktSent, sockPkt, sockNoise>>
txVars == <<hs, tx, bufPkt, framed, reading, marks, heardAt, lane, wake>>
coordVars == <<cphase, passNow, popped, markSeen, basisSeen, taken, takenAt, dBasis,
               dFirst, dRecheck, indexDue, settledAt, settledDue, settledMark, armed,
               closed, falseClose, lateDefer, exactArm>>

(***************************************************************************)
(* The deadline (Peer::keep_alive_at, Peer::connect_at,                    *)
(* Peer::read_deferred_at, peer_deadlines::deadline_of): from the basis    *)
(* (Keep Alive: the last packet heard; CONNECT: the acceptance at 0, then  *)
(* the take), and, while a deferral of that basis waits, its recheck when  *)
(* later. Once taken, the CONNECT deadline is the broker's and is never    *)
(* deferred. DeferInPast: the deferral leaves the instant at `fire`.       *)
(***************************************************************************)
DueWith(h, tk, tAt, db, dr) ==
    LET basis == IF Kind = "keep_alive" THEN h ELSE 0
        fire == IF Kind = "keep_alive" THEN h + Span
                ELSE IF tk THEN tAt + BrokerSpan ELSE Span
        deferrable == Kind = "keep_alive" \/ ~tk
    IN IF deferrable /\ db = basis /\ Mutation # "DeferInPast"
       THEN Max(fire, dr) ELSE fire

EffectiveDue == DueWith(heardAt, taken, takenAt, dBasis, dRecheck)
BaseFire == IF Kind = "keep_alive" THEN heardAt + Span
            ELSE IF taken THEN takenAt + BrokerSpan ELSE Span
Basis == IF Kind = "keep_alive" THEN heardAt ELSE 0
DeferralOpen == (Kind = "keep_alive" \/ ~taken) /\ dBasis = Basis

\* A packet sent in time and not accounted by the judgment: Keep Alive, the
\* judgment's mark predates its record; CONNECT, not taken.
Owed == pktSent /\ IF Kind = "keep_alive" THEN markSeen < 2 ELSE ~taken

\* The packet was served: Keep Alive, recorded heard (the clock restarts
\* from it); CONNECT, taken by the coordinator.
Served == pktSent /\ IF Kind = "keep_alive" THEN marks = 2 ELSE taken

\* The transport holds, or is between reading and recording, the packet.
TxPending == sockPkt \/ bufPkt \/ framed

Init ==
    /\ clock = 0
    /\ pktSent = FALSE /\ sockPkt = FALSE /\ sockNoise = FALSE
    /\ hs = (Transport = "tls" /\ Kind = "connect")
    /\ tx = "idle" /\ bufPkt = FALSE /\ framed = FALSE /\ reading = FALSE
    \* Keep Alive: the CONNECT was heard at 0; CONNECT: nothing heard yet.
    /\ marks = IF Kind = "keep_alive" THEN 1 ELSE 0
    /\ heardAt = 0
    /\ lane = FALSE /\ wake = FALSE
    /\ cphase = "sleep" /\ passNow = 0 /\ popped = FALSE
    /\ markSeen = 0 /\ basisSeen = 0
    /\ taken = (Kind = "keep_alive") /\ takenAt = 0
    /\ dBasis = NONE /\ dFirst = 0 /\ dRecheck = 0
    /\ indexDue = Span /\ settledAt = -1 /\ settledDue = NoDue /\ settledMark = 0
    /\ armed = Span
    /\ closed = FALSE
    /\ falseClose = FALSE /\ lateDefer = FALSE /\ exactArm = TRUE

(***************************************************************************)
(* The peer. Its packet is in time when sent at or before the deadline      *)
(* (strict: `now >= at` closes); bytes that frame no packet (TLS records    *)
(* without application data, a partial packet) may come at any time.       *)
(***************************************************************************)
PeerSendPacket ==
    /\ ~pktSent /\ ~closed
    /\ Kind = "keep_alive" \/ ~taken
    /\ clock <= BaseFire
    /\ pktSent' = TRUE /\ sockPkt' = TRUE
    /\ UNCHANGED <<clock, sockNoise, txVars, coordVars>>

PeerSendNoise ==
    /\ ~closed /\ ~hs /\ ~sockNoise
    /\ sockNoise' = TRUE
    /\ UNCHANGED <<clock, pktSent, sockPkt, txVars, coordVars>>

(***************************************************************************)
(* The transport.                                                          *)
(***************************************************************************)

\* tls::Task::handshake_turn: the turn counts as reading from its first
\* read; it takes the last flight and the CONNECT behind it, finishes the
\* handshake with the CONNECT decrypted and, `carried`, keeps `reading`
\* for the first active input turn (read_owed). HandshakeNoCarry clears it.
HsRead ==
    /\ ~closed /\ hs /\ tx = "idle" /\ sockPkt
    /\ hs' = FALSE /\ sockPkt' = FALSE /\ bufPkt' = TRUE
    /\ reading' = (Mutation \notin {"HandshakeNoCarry", "NoReadingFlag"})
    /\ UNCHANGED <<clock, pktSent, sockNoise, tx, framed, marks, heardAt, lane, wake,
                   coordVars>>

\* net::Task::input_turn / tls::Task::input_turn with a read owed: sets
\* `reading` before its first read. NoReadingFlag: never set.
TxBegin ==
    /\ ~closed /\ ~hs /\ tx = "idle" /\ (sockPkt \/ sockNoise \/ bufPkt)
    /\ tx' = "read"
    /\ reading' = (reading \/ Mutation # "NoReadingFlag")
    /\ UNCHANGED <<clock, peerVars, hs, bufPkt, framed, marks, heardAt, lane, wake,
                   coordVars>>

\* One read takes what the socket holds. A turn reads at most BURST times;
\* one read stands for them all here.
TxRead ==
    /\ ~closed /\ tx = "read" /\ (sockPkt \/ sockNoise)
    /\ bufPkt' = (bufPkt \/ sockPkt)
    /\ sockPkt' = FALSE /\ sockNoise' = FALSE
    /\ tx' = "parse"
    /\ UNCHANGED <<clock, pktSent, hs, framed, reading, marks, heardAt, lane, wake,
                   coordVars>>

\* The parser frames a complete packet read; noise frames nothing. A turn
\* frames what an earlier turn decrypted before it reads.
TxParse ==
    /\ ~closed /\ (tx = "parse" \/ (tx = "read" /\ bufPkt))
    /\ framed' = (framed \/ bufPkt)
    /\ bufPkt' = FALSE
    /\ tx' = IF tx = "parse" THEN "end" ELSE "read"
    /\ UNCHANGED <<clock, peerVars, hs, reading, marks, heardAt, lane, wake, coordVars>>

\* The end of the turn: record_heard when a packet was framed, publish it
\* in the input lane and signal, then clear `reading`. A turn that owes a
\* read reads what the socket holds (read_owed). A turn ends after
\* the parser has run on what it read; BurstEndsBeforeParse: a TLS turn
\* ends at its read bound right after a read.
TxEnd ==
    /\ ~closed
    /\ \/ tx = "read" /\ ~bufPkt /\ ~sockPkt /\ ~sockNoise
       \/ tx = "end"
       \/ tx = "parse" /\ Mutation = "BurstEndsBeforeParse" /\ Transport = "tls"
    /\ IF framed
       THEN /\ marks' = marks + 1 /\ heardAt' = clock
            /\ lane' = TRUE /\ wake' = TRUE
       ELSE UNCHANGED <<marks, heardAt, lane, wake>>
    /\ framed' = FALSE
    /\ reading' = FALSE
    /\ tx' = "idle"
    /\ UNCHANGED <<clock, peerVars, hs, bufPkt, coordVars>>

(***************************************************************************)
(* The coordinator.                                                        *)
(***************************************************************************)

\* Wake::wait_until returns at D or at a signal; the pass reads the clock.
Resume ==
    /\ cphase = "sleep" /\ ~closed
    /\ wake \/ armed <= clock
    /\ cphase' = "intake" /\ passNow' = clock /\ wake' = FALSE
    /\ UNCHANGED <<clock, peerVars, hs, tx, bufPkt, framed, reading, marks, heardAt, lane,
                   popped, markSeen, basisSeen, taken, takenAt, dBasis, dFirst, dRecheck,
                   indexDue, settledAt, settledDue, settledMark, armed, closed,
                   falseClose, lateDefer, exactArm>>

\* Runtime::take_connect: the take stamps the CONNECT deadline's new
\* basis from a clock read of its own (mono::now, not the pass's `now`),
\* ends a deferral of the peer's part and touches the index entry.
TakeConnect(touch) ==
    /\ taken' = TRUE /\ takenAt' = clock /\ dBasis' = NONE
    /\ settledAt' = IF touch THEN -1 ELSE settledAt
    /\ UNCHANGED <<dFirst, dRecheck>>

\* One pass over the connection (Runtime::connections_at). take_due pops
\* the entry when it is due and its deadline still is, slides it to the
\* deadline otherwise. The connection is visited when popped or with
\* input in its lane: the visit touches the entry, takes the lane, then
\* checks the deadlines when one fired or the CONNECT is pending.
Intake ==
    /\ cphase = "intake"
    /\ LET due == indexDue <= passNow /\ EffectiveDue <= passNow
           slid == IF indexDue <= passNow /\ ~due THEN EffectiveDue ELSE indexDue
           visit == due \/ lane
           check == due \/ (visit /\ ~taken)
       IN /\ popped' = due
          /\ indexDue' = IF due THEN NoDue ELSE slid
          /\ lane' = FALSE
          /\ IF visit
             THEN IF lane /\ Kind = "connect" /\ ~taken
                  THEN TakeConnect(TRUE)
                  ELSE /\ settledAt' = -1
                       /\ UNCHANGED <<taken, takenAt, dBasis, dFirst, dRecheck>>
             ELSE UNCHANGED <<settledAt, taken, takenAt, dBasis, dFirst, dRecheck>>
          /\ cphase' = IF check THEN "judge" ELSE "settle"
    /\ UNCHANGED <<clock, peerVars, hs, tx, bufPkt, framed, reading, marks, heardAt, wake,
                   passNow, markSeen, basisSeen, settledDue, settledMark, armed, closed,
                   falseClose, lateDefer, exactArm>>

\* A CONNECT queued for its password check is taken without a visit of
\* its connection (Runtime::wait_for_credentials, connect_take_settle.rs):
\* only take_connect's own touch tells the settle gate. NoTakeTouch: none.
IntakeQueued ==
    /\ cphase = "intake" /\ Kind = "connect" /\ ~taken /\ lane
    /\ ~(indexDue <= passNow)
    /\ lane' = FALSE
    /\ TakeConnect(Mutation # "NoTakeTouch")
    /\ cphase' = "settle"
    /\ UNCHANGED <<clock, peerVars, hs, tx, bufPkt, framed, reading, marks, heardAt, wake,
                   passNow, popped, markSeen, basisSeen, indexDue, settledDue, settledMark,
                   armed, closed, falseClose, lateDefer, exactArm>>

\* Re-arming after the check (PeerDeadlines::arm): an entry popped goes
\* back at the deadline the connection has now.
Rearmed(due) == IF popped THEN due ELSE indexDue

\* Runtime::peer_deadline_check, first part: the heard mark, then the
\* instant Keep Alive runs from, then whether the deadline is past.
JudgeMark ==
    /\ cphase = "judge"
    /\ markSeen' = marks /\ basisSeen' = heardAt
    /\ IF DueWith(heardAt, taken, takenAt, dBasis, dRecheck) <= passNow
       THEN cphase' = "decide" /\ UNCHANGED indexDue
       ELSE cphase' = "settle" /\ indexDue' = Rearmed(EffectiveDue)
    /\ UNCHANGED <<clock, peerVars, txVars, passNow, popped, taken, takenAt, dBasis, dFirst,
                   dRecheck, settledAt, settledDue, settledMark, armed, closed,
                   falseClose, lateDefer, exactArm>>

\* The second part: Connection::may_have_heard_since (peek, `reading`, the
\* mark again), Peer::read_grace, and the close or the deferral.
\*   Keep Alive : defer iff may_have_heard_since(mark)
\*                       /\ (read_grace(last heard) \/ heard_mark # mark)
\*   CONNECT    : defer iff ~taken /\ (mark # 0 \/ may_have_heard_since(mark))
\*                       /\ (read_grace(acceptance) \/ heard_mark # mark)
\* read_grace runs only when the conjuncts before it hold. A first
\* deferral counts the grace from the clock read when it is recorded
\* (`at`); whether the check is within the grace, and the recheck, are
\* judged at the pass's `now`. GraceFromPassClock: the first deferral
\* counts from the pass's `now`, read before the check.
Decide ==
    /\ cphase = "decide"
    /\ LET at == IF Mutation = "GraceFromPassClock" THEN passNow ELSE clock
           may == sockPkt \/ sockNoise \/ reading \/ marks # markSeen
           b == IF Kind = "keep_alive" THEN basisSeen ELSE 0
           callGrace == IF Kind = "keep_alive" THEN may ELSE ~taken /\ (markSeen # 0 \/ may)
           same == dBasis = b
           first == IF same THEN dFirst ELSE at
           recheck0 == IF same THEN dRecheck ELSE passNow
           graceEnd == first + GraceSpan + 1
           inGrace == passNow < graceEnd
           within == inGrace \/ Mutation = "UnboundedGrace"
           step == passNow + DeferStep
           recheck == Max(recheck0, IF inGrace THEN Min(step, graceEnd) ELSE step)
           defer == callGrace /\ (within \/ marks # markSeen)
           nb == IF callGrace THEN b ELSE dBasis
           nf == IF callGrace THEN first ELSE dFirst
           nr == IF callGrace THEN recheck ELSE dRecheck
       IN /\ dBasis' = nb /\ dFirst' = nf /\ dRecheck' = nr
          /\ IF defer
             THEN /\ lateDefer' = (lateDefer \/ (~inGrace /\ marks = markSeen))
                  /\ indexDue' = Rearmed(DueWith(heardAt, taken, takenAt, nb, nr))
                  /\ UNCHANGED <<closed, falseClose>>
             ELSE /\ closed' = TRUE /\ falseClose' = (falseClose \/ Owed)
                  /\ indexDue' = NoDue
                  /\ UNCHANGED lateDefer
    /\ cphase' = "settle"
    /\ UNCHANGED <<clock, peerVars, txVars, passNow, popped, markSeen, basisSeen, taken,
                   takenAt, settledAt, settledDue, settledMark, armed, exactArm>>

\* PeerDeadlines::settle before the wait, then Wake::wait_until(D). The
\* gate keeps the head when the last settle was in the same cell, the head
\* is the one it left and is not due, the connection was not touched and,
\* a Keep Alive, its transport heard nothing since. Otherwise the head
\* moves to the connection's deadline when that is later.
Settle ==
    /\ cphase = "settle"
    /\ IF closed
       THEN /\ armed' = NoDue /\ exactArm' = TRUE
            /\ UNCHANGED <<indexDue, settledAt, settledDue, settledMark>>
       ELSE LET skip == /\ settledAt = passNow /\ indexDue = settledDue
                        /\ indexDue > passNow
                        /\ (Kind = "keep_alive" => marks = settledMark)
                head == IF EffectiveDue <= indexDue THEN indexDue ELSE EffectiveDue
            IN IF skip
               THEN /\ armed' = indexDue /\ exactArm' = (indexDue = EffectiveDue)
                    /\ UNCHANGED <<indexDue, settledAt, settledDue, settledMark>>
               ELSE /\ indexDue' = head /\ armed' = head
                    /\ settledAt' = passNow /\ settledDue' = head /\ settledMark' = marks
                    /\ exactArm' = (head = EffectiveDue)
    /\ cphase' = "sleep" /\ popped' = FALSE
    /\ UNCHANGED <<clock, peerVars, txVars, passNow, markSeen, basisSeen, taken, takenAt,
                   dBasis, dFirst, dRecheck, closed, falseClose, lateDefer>>

(***************************************************************************)
(* Time. The transport reads and records the packet before the grace that  *)
(* a deferral opened ends (READ_DEFER_GRACE: the time it is given).        *)
(* Before that, the broker may stop for any time (a stop, a pause):        *)
(*   "none"    : never; time passes only while the coordinator waits for a *)
(*               later instant;                                            *)
(*   "inside"  : at any point, between the pass reading its clock and the  *)
(*               check reaching the deferral included.                     *)
(***************************************************************************)
Tick ==
    /\ clock < MaxClock
    /\ ~(~closed /\ TxPending /\ DeferralOpen /\ clock + 1 >= dFirst + GraceSpan + 1)
    /\ \/ Stalls = "inside"
       \/ cphase = "sleep" /\ ~wake /\ (closed \/ armed > clock)
    /\ clock' = clock + 1
    /\ UNCHANGED <<peerVars, txVars, coordVars>>

\* The end of the logical clock: the thread waits beyond it.
Quiescent ==
    /\ clock = MaxClock /\ cphase = "sleep" /\ ~wake /\ (closed \/ armed > clock)
    /\ UNCHANGED vars

TxStep == HsRead \/ TxBegin \/ TxRead \/ TxParse \/ TxEnd
CoordStep == Resume \/ Intake \/ IntakeQueued \/ JudgeMark \/ Decide \/ Settle

Next ==
    \/ PeerSendPacket
    \/ PeerSendNoise
    \/ HsRead
    \/ TxBegin
    \/ TxRead
    \/ TxParse
    \/ TxEnd
    \/ Resume
    \/ Intake
    \/ IntakeQueued
    \/ JudgeMark
    \/ Decide
    \/ Settle
    \/ Tick
    \/ Quiescent

Spec == Init /\ [][Next]_vars

\* The transport and the coordinator run when they have a step, and time
\* passes. Nothing is assumed of the peer.
FairSpec ==
    /\ Spec
    /\ WF_vars(HsRead) /\ WF_vars(TxBegin) /\ WF_vars(TxRead) /\ WF_vars(TxParse)
    /\ WF_vars(TxEnd)
    /\ WF_vars(CoordStep)
    /\ WF_vars(Tick)

(***************************************************************************)
(* Safety.                                                                 *)
(***************************************************************************)
TypeOK ==
    /\ clock \in 0..MaxClock
    /\ pktSent \in BOOLEAN /\ sockPkt \in BOOLEAN /\ sockNoise \in BOOLEAN
    /\ hs \in BOOLEAN /\ tx \in {"idle", "read", "parse", "end"}
    /\ bufPkt \in BOOLEAN /\ framed \in BOOLEAN /\ reading \in BOOLEAN
    /\ marks \in 0..2 /\ heardAt \in 0..MaxClock /\ lane \in BOOLEAN /\ wake \in BOOLEAN
    /\ cphase \in {"sleep", "intake", "judge", "decide", "settle"}
    /\ passNow \in 0..MaxClock /\ popped \in BOOLEAN
    /\ markSeen \in 0..2 /\ basisSeen \in 0..MaxClock
    /\ taken \in BOOLEAN /\ takenAt \in 0..MaxClock
    /\ dBasis \in (0..MaxClock) \cup {NONE} /\ dFirst \in 0..MaxClock
    /\ dRecheck \in 0..Horizon
    /\ indexDue \in 0..NoDue /\ settledAt \in (-1)..MaxClock
    /\ settledDue \in 0..NoDue /\ settledMark \in 0..2
    /\ armed \in 0..NoDue
    /\ closed \in BOOLEAN
    /\ falseClose \in BOOLEAN /\ lateDefer \in BOOLEAN /\ exactArm \in BOOLEAN

\* No close of a peer whose packet was sent in time and read: the judgment
\* that closes has accounted every packet the peer sent before it.
NoCloseOfPacketReadInTime == ~falseClose

\* After a pass, the wait is armed later than the pass's instant: a
\* deferral never leaves the deadline at or before `now` (no zero-time
\* spin).
NoSpinAfterPass == (cphase = "sleep" /\ ~closed) => armed > passNow

\* A deferral with nothing recorded since the judgment began is decided
\* within the grace from the first deferral, never past it.
DeferralWithinGrace == ~lateDefer

\* Asleep, the wait ends at the connection's deadline as the last settle
\* computed it, and never after the deadline it has now.
ArmedAtTheDeadline == (cphase = "sleep" /\ ~closed) => exactArm
DeadlineBound == (cphase = "sleep" /\ ~closed) => armed <= EffectiveDue

(***************************************************************************)
(* Progress under FairSpec: a packet sent in time is served; a peer that   *)
(* sends no packet is closed (by its deadline, or at the end of the grace  *)
(* when it sends bytes that frame none).                                   *)
(***************************************************************************)
Progress ==
    /\ pktSent ~> Served
    /\ ~pktSent ~> (closed \/ pktSent)

=============================================================================
