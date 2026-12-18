---------------------------- MODULE MReadDeferral ----------------------------
(***************************************************************************)
(* MReadDeferral: one connection's deadline charged to the peer (Keep      *)
(* Alive, or the CONNECT deadline before the take), judged by the          *)
(* coordinator while the connection's transport reads the socket on        *)
(* another thread (plain TCP or TLS).                                      *)
(*                                                                         *)
(* Transport (net.rs, net/tls.rs): an input turn that may read sets        *)
(* `reading` before its first read and frames what it read; at the end of  *)
(* the turn it records a packet heard (record_heard: the `heard` mark      *)
(* changes), clears `reading`, and only then publishes the packet in the   *)
(* input lane (push_incoming_batch), which may refuse it for want of room  *)
(* until a later turn. A TLS handshake turn sets `reading` before it reads *)
(* the client's last flight with the CONNECT behind it and, ending the     *)
(* handshake with that CONNECT decrypted, keeps `reading` set until the    *)
(* first active input turn records it. A TLS input turn reads at most      *)
(* BURST times, and every read is followed by the parser.                  *)
(*                                                                         *)
(* Coordinator (runtime.rs): a pass at its instant `now` takes the entries *)
(* of the deadline index due at `now` (PeerDeadlines::take_due), visits    *)
(* the connection (takes its input lane, then Runtime::peer_deadline_check *)
(* when a deadline is due or the CONNECT is pending), re-arms the entry,   *)
(* settles the index head (PeerDeadlines::settle) and waits until the head *)
(* or a signal. The check reads the heard mark and the instant Keep Alive  *)
(* runs from, judges the deadline (Peer::keep_alive_at, Peer::connect_at)  *)
(* and, past it, defers while the peer may have been heard                 *)
(* (Connection::may_have_heard_since: a peek of the socket, then the       *)
(* `reading` flag, then the mark again) for the grace of Peer::read_grace, *)
(* which also moves the instant the deadline is judged again past `now`.   *)
(*                                                                         *)
(* Time is a logical clock 0..MaxClock; one tick stands for the step of a  *)
(* deferral (READ_DEFER_STEP); the settle gate's grid (SETTLE_GRID) is     *)
(* GridSize ticks. Time passes at any point, inside a pass and while the   *)
(* transport holds what it read included: the clock action forbids no     *)
(* state. The grace is a bound the safety property names: a close is      *)
(* wrong unless the grace from the first deferral really ran out (the     *)
(* ghost `realFirstDefer`, read from the clock, not from the code's        *)
(* ReadDeferral). The memory orderings of `reading`, `heard` and the peek  *)
(* are not asked here (Loom harnesses of the read record).                 *)
(***************************************************************************)
EXTENDS Integers

CONSTANTS
    Kind,           \* "keep_alive" or "connect"
    Transport,      \* "plain" or "tls"
    MaxClock,       \* the clock runs 0..MaxClock
    Span,           \* the deadline from its basis (Keep Alive x 1.5, CONNECT_DEADLINE)
    BrokerSpan,     \* the CONNECT deadline from the take (the broker's budget)
    GraceSpan,      \* READ_DEFER_GRACE
    DeferStep,      \* READ_DEFER_STEP
    GridSize,       \* SETTLE_GRID
    MaxPkts,        \* packets the peer sends: 1, or 2 for Keep Alive
    FullLane,       \* earlier input of the connection fills its input queue at the start
    Stalls,         \* when time may pass: "none", or "inside" (anywhere, inside a pass too)
    Mutation        \* "none" or the defect as it shipped

Mutations == {"none", "NoReadingFlag", "HandshakeNoCarry", "BurstEndsBeforeParse",
              "DeferInPast", "UnboundedGrace", "NoTakeTouch", "GraceFromPassClock",
              "InterruptedPeekAsEmpty"}

Horizon == MaxClock + Span + BrokerSpan + GraceSpan + DeferStep
NoDue == Horizon + 1   \* no deadline: wait for a signal only
NONE == NoDue          \* ReadDeferral::NONE (basis u64::MAX); no ghost instant

ASSUME /\ Kind \in {"keep_alive", "connect"}
       /\ Transport \in {"plain", "tls"}
       /\ MaxClock \in Nat \ {0} /\ Span \in Nat \ {0} /\ BrokerSpan \in Nat \ {0}
       /\ GraceSpan \in Nat \ {0} /\ DeferStep \in Nat \ {0} /\ GridSize \in Nat \ {0}
       /\ MaxPkts \in 1..2 /\ (Kind = "connect" => MaxPkts = 1)
       /\ FullLane \in BOOLEAN /\ (FullLane => Kind = "keep_alive")
       /\ Stalls \in {"none", "inside"} /\ Mutation \in Mutations

Max(a, b) == IF a > b THEN a ELSE b
Min(a, b) == IF a < b THEN a ELSE b

\* The cell of SETTLE_GRID an instant lies in (peer_deadlines::same_cell).
Cell(t) == t \div GridSize

VARIABLES
    clock,
    \* the peer and the socket
    pktSent,    \* packets the peer sent (PINGREQs, or its CONNECT)
    sockPkt,    \* the socket holds a packet
    sockNoise,  \* the socket holds bytes that frame no packet
    \* the transport (ConnCore, net::Task, tls::Task)
    hs,         \* TLS handshake: "none" (done, or plain), "idle", "reading"
    tx,         \* "idle"; in a turn: "read" (may read), "parse" (after its read),
                \* "end" (parsed after its read: the read bound is reached),
                \* "clear" (recorded, flag still set), "publish" (flag cleared)
    bufPkt,     \* a complete packet read and not framed (plaintext, leftover)
    framed,     \* a packet framed by this turn, not yet recorded heard
    reading,    \* ConnCore::reading
    marks,      \* ConnCore::heard as a mark: 0 never heard, +1 per record
    heardAt,    \* the instant of the last record (Connection::last_heard)
    toPublish,  \* recorded and not yet accepted by the input lane (held)
    laneFull,   \* the connection's input queue is full of earlier input (no room)
    lane,       \* a packet published in the input lane, not taken
    wake,       \* Wake::pending
    \* the coordinator
    cphase,     \* "sleep", "intake", "judge", "peek", "flag", "decide", "settle"
    passNow,    \* the instant of the current (or last) pass
    popped,     \* take_due popped the entry: the visit re-arms it
    markSeen,   \* heard_mark read by the check
    basisSeen,  \* last_heard read by the check
    peeked,     \* the peek of may_have_heard_since found bytes (or gave up)
    flagSeen,   \* the `reading` load of may_have_heard_since
    peekNoise,  \* the peek found bytes that frame no packet (ghost)
    gapAtFlag,  \* at the flag's load: recorded, cleared, not in the lane (ghost)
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
    dueAtWait,  \* the connection's deadline when the wait was armed (ghost)
    closed,
    \* ghosts, for the properties
    realFirstDefer, \* the clock at the first deferral of the true basis (NONE)
    falseClose,     \* closed while a packet sent in time was unaccounted, within the grace
    unreadClose,    \* closed past the grace with a packet sent in time never recorded
    untakenClose,   \* closed past the grace with a CONNECT recorded and not taken
    noiseClose,     \* a peer that sent no packet closed past the grace, noise peeked
    refused,        \* the input queue refused a recorded packet
    heldTaken,      \* a refused packet was published after room returned, and taken
    lateDefer,      \* deferred past the grace with nothing recorded since the mark
    freshDefers,    \* deferrals opened for a new basis (0..2)
    deferredOwed    \* a deferral while a packet sent in time was unaccounted

vars == <<clock, pktSent, sockPkt, sockNoise, hs, tx, bufPkt, framed, reading, marks,
          heardAt, toPublish, laneFull, lane, wake, cphase, passNow, popped, markSeen,
          basisSeen, peeked, flagSeen, peekNoise, gapAtFlag, taken, takenAt, dBasis, dFirst,
          dRecheck, indexDue,
          settledAt, settledDue, settledMark, armed, dueAtWait, closed, realFirstDefer,
          falseClose, unreadClose, untakenClose, noiseClose, refused, heldTaken, lateDefer,
          freshDefers, deferredOwed>>

peerVars == <<pktSent, sockPkt, sockNoise>>
txVars == <<hs, tx, bufPkt, framed, reading, marks, heardAt, toPublish, laneFull, lane, wake>>
judgeVars == <<markSeen, basisSeen, peeked, flagSeen, peekNoise, gapAtFlag>>
deferVars == <<dBasis, dFirst, dRecheck>>
gateVars == <<indexDue, settledAt, settledDue, settledMark, armed, dueAtWait>>
ghostVars == <<realFirstDefer, falseClose, unreadClose, untakenClose, noiseClose, refused,
               heldTaken, lateDefer, freshDefers, deferredOwed>>

(***************************************************************************)
(* The deadline (Peer::keep_alive_at, Peer::connect_at,                    *)
(* Peer::read_deferred_at, peer_deadlines::deadline_of): from the basis    *)
(* (Keep Alive: the last packet heard; CONNECT: the acceptance at 0, then  *)
(* the take), and, while a deferral of that basis waits, its recheck when  *)
(* later. Once taken, the CONNECT deadline is the broker's and is never    *)
(* deferred. DeferInPast: the deferral leaves the instant at `fire`.       *)
(***************************************************************************)
DueWith(h, tk, tAt, db, dr) ==
    LET basis == IF Kind = "keep_alive" THEN marks ELSE 0
        fire == IF Kind = "keep_alive" THEN h + Span
                ELSE IF tk THEN tAt + BrokerSpan ELSE Span
        deferrable == Kind = "keep_alive" \/ ~tk
    IN IF deferrable /\ db = basis /\ Mutation # "DeferInPast"
       THEN Max(fire, dr) ELSE fire

EffectiveDue == DueWith(heardAt, taken, takenAt, dBasis, dRecheck)
BaseFire == IF Kind = "keep_alive" THEN heardAt + Span
            ELSE IF taken THEN takenAt + BrokerSpan ELSE Span
Basis == IF Kind = "keep_alive" THEN marks ELSE 0

PktOut == pktSent > 0

\* A packet sent in time and not accounted by the judgment: Keep Alive, the
\* judgment's mark predates its record (marks start at 1, the CONNECT's);
\* CONNECT, not taken.
Owed == PktOut /\ IF Kind = "keep_alive" THEN markSeen < pktSent + 1 ELSE ~taken

\* Every packet sent was served: Keep Alive, recorded heard (the clock
\* restarts from it); CONNECT, taken by the coordinator.
Served == PktOut /\ IF Kind = "keep_alive" THEN marks = pktSent + 1 ELSE taken

\* The grace from the first real deferral of the basis ran out at the
\* pass's instant.
GraceSpent == realFirstDefer # NONE /\ passNow >= realFirstDefer + GraceSpan + 1

Init ==
    /\ clock = 0
    /\ pktSent = 0 /\ sockPkt = FALSE /\ sockNoise = FALSE
    /\ hs = IF Transport = "tls" /\ Kind = "connect" THEN "idle" ELSE "none"
    /\ tx = "idle" /\ bufPkt = FALSE /\ framed = FALSE /\ reading = FALSE
    \* Keep Alive: the CONNECT was heard at 0; CONNECT: nothing heard yet.
    /\ marks = IF Kind = "keep_alive" THEN 1 ELSE 0
    /\ heardAt = 0
    /\ toPublish = FALSE /\ laneFull = FullLane
    \* earlier input waiting in the queue has signalled the coordinator
    /\ lane = FALSE /\ wake = FullLane
    /\ cphase = "sleep" /\ passNow = 0 /\ popped = FALSE
    /\ markSeen = 0 /\ basisSeen = 0 /\ peeked = FALSE /\ flagSeen = FALSE
    /\ peekNoise = FALSE /\ gapAtFlag = FALSE
    /\ taken = (Kind = "keep_alive") /\ takenAt = 0
    /\ dBasis = NONE /\ dFirst = 0 /\ dRecheck = 0
    /\ indexDue = Span /\ settledAt = -1 /\ settledDue = NoDue /\ settledMark = 0
    /\ armed = Span /\ dueAtWait = Span
    /\ closed = FALSE
    /\ realFirstDefer = NONE /\ falseClose = FALSE
    /\ unreadClose = FALSE /\ untakenClose = FALSE /\ noiseClose = FALSE
    /\ refused = FALSE /\ heldTaken = FALSE
    /\ lateDefer = FALSE /\ freshDefers = 0 /\ deferredOwed = FALSE

(***************************************************************************)
(* The peer. Its packet is in time when sent before the deadline (`now >= *)
(* at` closes: one sent at the instant races the judgment); a second       *)
(* PINGREQ follows a recorded first.                                       *)
(* Bytes that frame no packet (TLS records without application data, a    *)
(* partial packet) may come at any time, again and again.                 *)
(***************************************************************************)
PeerSendPacket ==
    /\ pktSent < MaxPkts /\ ~closed /\ ~sockPkt
    /\ Kind = "keep_alive" \/ ~taken
    /\ Kind = "keep_alive" => marks = pktSent + 1
    /\ clock < BaseFire
    /\ pktSent' = pktSent + 1 /\ sockPkt' = TRUE
    /\ UNCHANGED <<clock, sockNoise, txVars, cphase, passNow, popped, judgeVars, taken,
                   takenAt, deferVars, gateVars, closed, ghostVars>>

PeerSendNoise ==
    /\ ~closed /\ hs = "none" /\ ~sockNoise
    /\ sockNoise' = TRUE
    /\ UNCHANGED <<clock, pktSent, sockPkt, txVars, cphase, passNow, popped, judgeVars,
                   taken, takenAt, deferVars, gateVars, closed, ghostVars>>

(***************************************************************************)
(* The transport.                                                          *)
(***************************************************************************)
TxUnchanged == UNCHANGED <<clock, cphase, passNow, popped, judgeVars, taken, takenAt,
                           deferVars, gateVars, closed>>

\* tls::Task::handshake_steps: `reading` is set before the read of the
\* client's flight (read_ciphertext).
HsBegin ==
    /\ ~closed /\ hs = "idle" /\ tx = "idle" /\ sockPkt
    /\ hs' = "reading"
    /\ reading' = (Mutation # "NoReadingFlag")
    /\ TxUnchanged
    /\ UNCHANGED <<peerVars, tx, bufPkt, framed, marks, heardAt, toPublish, laneFull, lane,
                   wake, ghostVars>>

\* The read takes the last flight and the CONNECT behind it, the handshake
\* ends with the CONNECT decrypted and handshake_turn, `carried`, keeps
\* `reading` for the first active input turn (read_owed). HandshakeNoCarry:
\* cleared.
HsFinish ==
    /\ ~closed /\ hs = "reading"
    /\ hs' = "none" /\ sockPkt' = FALSE /\ bufPkt' = TRUE
    /\ reading' = (Mutation \notin {"HandshakeNoCarry", "NoReadingFlag"})
    /\ TxUnchanged
    /\ UNCHANGED <<pktSent, sockNoise, tx, framed, marks, heardAt, toPublish, laneFull, lane,
                   wake, ghostVars>>

\* net::Task::input_turn / tls::Task::input_turn with a read owed: sets
\* `reading` before its first read. NoReadingFlag: never set.
TxBegin ==
    /\ ~closed /\ hs = "none" /\ tx = "idle" /\ (sockPkt \/ sockNoise \/ bufPkt)
    /\ tx' = "read"
    /\ reading' = (reading \/ Mutation # "NoReadingFlag")
    /\ TxUnchanged
    /\ UNCHANGED <<peerVars, hs, bufPkt, framed, marks, heardAt, toPublish, laneFull, lane,
                   wake, ghostVars>>

\* One read takes what the socket holds. A turn reads at most BURST times;
\* one read stands for them all here.
TxRead ==
    /\ ~closed /\ tx = "read" /\ (sockPkt \/ sockNoise)
    /\ bufPkt' = (bufPkt \/ sockPkt)
    /\ sockPkt' = FALSE /\ sockNoise' = FALSE
    /\ tx' = "parse"
    /\ TxUnchanged
    /\ UNCHANGED <<pktSent, hs, framed, reading, marks, heardAt, toPublish, laneFull, lane,
                   wake, ghostVars>>

\* The parser frames a complete packet read; noise frames nothing. A turn
\* frames what an earlier turn decrypted before it reads.
TxParse ==
    /\ ~closed /\ (tx = "parse" \/ (tx = "read" /\ bufPkt))
    /\ framed' = (framed \/ bufPkt)
    /\ bufPkt' = FALSE
    /\ tx' = IF tx = "parse" THEN "end" ELSE "read"
    /\ TxUnchanged
    /\ UNCHANGED <<peerVars, hs, reading, marks, heardAt, toPublish, laneFull, lane, wake,
                   ghostVars>>

\* The parser loop ends: record_heard when a packet was framed. A turn that
\* owes a read reads what the socket holds (read_owed); it ends after the
\* parser has run on what it read. BurstEndsBeforeParse: a TLS turn ends at
\* its read bound right after a read. `reading` is still set.
TxRecord ==
    /\ ~closed
    /\ \/ tx = "read" /\ ~bufPkt /\ ~sockPkt /\ ~sockNoise
       \/ tx = "end"
       \/ tx = "parse" /\ Mutation = "BurstEndsBeforeParse" /\ Transport = "tls"
    /\ IF framed
       THEN /\ marks' = marks + 1 /\ heardAt' = clock /\ toPublish' = TRUE
            /\ realFirstDefer' = IF Kind = "keep_alive" THEN NONE ELSE realFirstDefer
       ELSE UNCHANGED <<marks, heardAt, toPublish, realFirstDefer>>
    /\ framed' = FALSE
    /\ tx' = "clear"
    /\ TxUnchanged
    /\ UNCHANGED <<peerVars, hs, bufPkt, reading, laneFull, lane, wake, falseClose, unreadClose,
                   untakenClose, noiseClose, refused, heldTaken, lateDefer, freshDefers,
                   deferredOwed>>

\* `reading` cleared (Release), after the record, before the publication.
TxClearReading ==
    /\ ~closed /\ tx = "clear"
    /\ reading' = FALSE
    /\ tx' = IF toPublish THEN "publish" ELSE "idle"
    /\ TxUnchanged
    /\ UNCHANGED <<peerVars, hs, bufPkt, framed, marks, heardAt, toPublish, laneFull, lane,
                   wake, ghostVars>>

\* ConnCore::push_incoming_batch: the input queue takes the packet and the
\* coordinator is signalled; or the queue is full of earlier input and the
\* packet is held (StalledState::held) until the coordinator takes that
\* input (room returns, the link owes the transport a turn) and a later
\* turn flushes it (ConnCore::flush_held_incoming).
TxPublish ==
    /\ ~closed /\ toPublish /\ tx \in {"publish", "idle"}
    /\ tx' = "idle"
    /\ IF laneFull
       THEN /\ tx = "publish" /\ refused' = TRUE
            /\ UNCHANGED <<lane, wake, toPublish>>
       ELSE /\ lane' = TRUE /\ wake' = TRUE /\ toPublish' = FALSE
            /\ UNCHANGED refused
    /\ TxUnchanged
    /\ UNCHANGED <<peerVars, hs, bufPkt, framed, reading, marks, heardAt, laneFull,
                   realFirstDefer, falseClose, unreadClose, untakenClose, noiseClose,
                   heldTaken, lateDefer, freshDefers, deferredOwed>>

(***************************************************************************)
(* The coordinator.                                                        *)
(***************************************************************************)

\* Wake::wait_until returns at D or at a signal; the pass reads the clock.
Resume ==
    /\ cphase = "sleep" /\ ~closed
    /\ wake \/ armed <= clock
    /\ cphase' = "intake" /\ passNow' = clock /\ wake' = FALSE
    /\ UNCHANGED <<clock, peerVars, hs, tx, bufPkt, framed, reading, marks, heardAt,
                   toPublish, laneFull, lane, popped, judgeVars, taken, takenAt, deferVars,
                   gateVars, closed, ghostVars>>

\* Runtime::take_connect: the take stamps the CONNECT deadline's new
\* basis from a clock read of its own (mono::now, not the pass's `now`),
\* ends a deferral of the peer's part and touches the index entry.
TakeConnect(touch) ==
    /\ taken' = TRUE /\ takenAt' = clock /\ dBasis' = NONE
    /\ settledAt' = IF touch THEN -1 ELSE settledAt
    /\ realFirstDefer' = NONE
    /\ UNCHANGED <<dFirst, dRecheck>>

\* One pass over the connection (Runtime::connections_at). take_due pops
\* the entry when it is due and its deadline still is, slides it to the
\* deadline otherwise. The connection is visited when popped or with
\* input in its queue: the visit touches the entry, takes the input (room
\* returns in the queue), then checks the deadlines when one fired or the
\* CONNECT is pending.
Intake ==
    /\ cphase = "intake"
    /\ LET due == indexDue <= passNow /\ EffectiveDue <= passNow
           slid == IF indexDue <= passNow /\ ~due THEN EffectiveDue ELSE indexDue
           visit == due \/ lane \/ laneFull
           check == due \/ (visit /\ ~taken)
       IN /\ popped' = due
          /\ indexDue' = IF due THEN NoDue ELSE slid
          /\ lane' = FALSE
          /\ laneFull' = (laneFull /\ ~visit)
          /\ heldTaken' = (heldTaken \/ (lane /\ refused))
          /\ IF visit
             THEN IF lane /\ Kind = "connect" /\ ~taken
                  THEN TakeConnect(TRUE)
                  ELSE /\ settledAt' = -1
                       /\ UNCHANGED <<taken, takenAt, deferVars, realFirstDefer>>
             ELSE UNCHANGED <<settledAt, taken, takenAt, deferVars, realFirstDefer>>
          /\ cphase' = IF check THEN "judge" ELSE "settle"
    /\ UNCHANGED <<clock, peerVars, hs, tx, bufPkt, framed, reading, marks, heardAt,
                   toPublish, wake, passNow, judgeVars, settledDue, settledMark, armed,
                   dueAtWait, closed, falseClose, unreadClose, untakenClose, noiseClose,
                   refused, lateDefer, freshDefers, deferredOwed>>

\* A CONNECT queued for its password check is taken without a visit of
\* its connection (Runtime::wait_for_credentials, connect_take_settle.rs):
\* only take_connect's own touch tells the settle gate. NoTakeTouch: none.
IntakeQueued ==
    /\ cphase = "intake" /\ Kind = "connect" /\ ~taken /\ lane
    /\ ~(indexDue <= passNow)
    /\ lane' = FALSE
    /\ TakeConnect(Mutation # "NoTakeTouch")
    /\ cphase' = "settle"
    /\ UNCHANGED <<clock, peerVars, hs, tx, bufPkt, framed, reading, marks, heardAt,
                   toPublish, laneFull, wake, passNow, popped, judgeVars, indexDue,
                   settledDue, settledMark, armed, dueAtWait, closed, falseClose, unreadClose,
                   untakenClose, noiseClose, refused, heldTaken, lateDefer, freshDefers,
                   deferredOwed>>

\* Re-arming after the check (PeerDeadlines::arm): an entry popped goes
\* back at the deadline the connection has now.
Rearmed(due) == IF popped THEN due ELSE indexDue

\* Runtime::peer_deadline_check, first part: the heard mark, then the
\* instant Keep Alive runs from (both from ConnCore::heard), then whether
\* the deadline is past.
JudgeMark ==
    /\ cphase = "judge"
    /\ markSeen' = marks /\ basisSeen' = marks
    /\ IF DueWith(heardAt, taken, takenAt, dBasis, dRecheck) <= passNow
       THEN cphase' = "peek" /\ UNCHANGED indexDue
       ELSE cphase' = "settle" /\ indexDue' = Rearmed(EffectiveDue)
    /\ UNCHANGED <<clock, peerVars, txVars, passNow, popped, peeked, flagSeen, peekNoise,
                   gapAtFlag, taken, takenAt, deferVars, settledAt, settledDue, settledMark,
                   armed, dueAtWait, closed, ghostVars>>

\* Connection::may_have_heard_since, the peek (peeked_or_heard_since). A
\* peek not interrupted finds bytes exactly when the socket holds some. An
\* interrupted peek is retried; four interrupted in a row answer "may have
\* been heard" whatever the socket holds (`intr` stands for that run).
\* InterruptedPeekAsEmpty: that run answers an empty socket, the only
\* outcome the mutant changes.
DecidePeek ==
    /\ cphase = "peek"
    /\ \E intr \in BOOLEAN :
          /\ peeked' = IF intr THEN Mutation # "InterruptedPeekAsEmpty"
                       ELSE sockPkt \/ sockNoise
          /\ peekNoise' = (~intr /\ sockNoise)
    /\ cphase' = "flag"
    /\ UNCHANGED <<clock, peerVars, txVars, passNow, popped, markSeen, basisSeen, flagSeen,
                   gapAtFlag, taken, takenAt, deferVars, gateVars, closed, ghostVars>>

\* Then the `reading` load (SeqCst). The ghost notes whether, at that load,
\* the transport had already recorded a packet, cleared the flag and not
\* yet put the packet in the queue.
DecideFlag ==
    /\ cphase = "flag"
    /\ flagSeen' = reading
    /\ gapAtFlag' = (~reading /\ toPublish /\ ~lane /\ marks # markSeen)
    /\ cphase' = "decide"
    /\ UNCHANGED <<clock, peerVars, txVars, passNow, popped, markSeen, basisSeen, peeked,
                   peekNoise, taken, takenAt, deferVars, gateVars, closed, ghostVars>>

\* Then the mark again, Peer::read_grace, and the close or the deferral.
\*   Keep Alive : defer iff may_have_heard_since(mark)
\*                       /\ (read_grace(last heard) \/ heard_mark # mark)
\*   CONNECT    : defer iff ~taken /\ (mark # 0 \/ may_have_heard_since(mark))
\*                       /\ (read_grace(acceptance) \/ heard_mark # mark)
\* read_grace runs only when the conjuncts before it hold. A first
\* deferral of a basis counts its grace and its first step from a clock
\* read when it is recorded (`from`); whether the check is within the
\* grace is judged at the pass's `now`. GraceFromPassClock: the first
\* deferral counts from the pass's `now`, read before the check.
Decide ==
    /\ cphase = "decide"
    /\ LET may == peeked \/ flagSeen \/ marks # markSeen
           b == IF Kind = "keep_alive" THEN basisSeen ELSE 0
           callGrace == IF Kind = "keep_alive" THEN may ELSE ~taken /\ (markSeen # 0 \/ may)
           same == dBasis = b
           from == IF same \/ Mutation = "GraceFromPassClock" THEN passNow
                   ELSE Max(passNow, clock)
           first == IF same THEN dFirst ELSE from
           recheck0 == IF same THEN dRecheck ELSE from
           graceEnd == first + GraceSpan + 1
           inGrace == passNow < graceEnd
           within == inGrace \/ Mutation = "UnboundedGrace"
           step == from + DeferStep
           recheck == Max(recheck0, IF inGrace THEN Min(step, graceEnd) ELSE step)
           defer == callGrace /\ (within \/ marks # markSeen)
           nb == IF callGrace THEN b ELSE dBasis
           nf == IF callGrace THEN first ELSE dFirst
           nr == IF callGrace THEN recheck ELSE dRecheck
       IN /\ dBasis' = nb /\ dFirst' = nf /\ dRecheck' = nr
          /\ realFirstDefer' = IF callGrace /\ realFirstDefer = NONE /\ b = Basis
                               THEN clock ELSE realFirstDefer
          /\ freshDefers' = IF callGrace /\ ~same THEN Min(freshDefers + 1, 2)
                            ELSE freshDefers
          /\ IF defer
             THEN /\ lateDefer' = (lateDefer \/ (GraceSpent /\ marks = markSeen))
                  /\ deferredOwed' = (deferredOwed \/ Owed)
                  /\ indexDue' = Rearmed(DueWith(heardAt, taken, takenAt, nb, nr))
                  /\ UNCHANGED <<closed, falseClose, unreadClose, untakenClose,
                                 noiseClose>>
             ELSE /\ closed' = TRUE
                  /\ falseClose' = (falseClose \/ (Owed /\ ~GraceSpent))
                  /\ unreadClose' = (unreadClose \/ (Owed /\ GraceSpent
                                        /\ (Kind = "keep_alive" \/ markSeen = 0)))
                  /\ untakenClose' = (untakenClose \/ (Owed /\ GraceSpent
                                          /\ Kind = "connect" /\ markSeen # 0))
                  /\ noiseClose' = (noiseClose \/ (~PktOut /\ GraceSpent /\ peekNoise))
                  /\ indexDue' = NoDue
                  /\ UNCHANGED <<lateDefer, deferredOwed>>
    /\ cphase' = "settle"
    /\ UNCHANGED <<clock, peerVars, txVars, passNow, popped, judgeVars, taken, takenAt,
                   settledAt, settledDue, settledMark, armed, dueAtWait, refused, heldTaken>>

\* PeerDeadlines::settle before the wait, then Wake::wait_until(D). The
\* gate keeps the head when the last settle was less than SETTLE_GRID
\* before, the head is the one it left and is not due, the connection was
\* not touched and, a Keep Alive, its transport heard nothing since.
\* Otherwise settle_head keeps the head when its connection's deadline is
\* not later, or later within the head's cell; else it moves the head to
\* that deadline.
Settle ==
    /\ cphase = "settle"
    /\ IF closed
       THEN /\ armed' = NoDue
            /\ UNCHANGED <<indexDue, settledAt, settledDue, settledMark>>
       ELSE LET skip == /\ settledAt # -1 /\ passNow - settledAt < GridSize
                        /\ indexDue = settledDue /\ indexDue > passNow
                        /\ (Kind = "keep_alive" => marks = settledMark)
                head == IF EffectiveDue <= indexDue THEN indexDue
                        ELSE IF Cell(indexDue) = Cell(EffectiveDue) THEN indexDue
                        ELSE EffectiveDue
            IN IF skip
               THEN /\ armed' = indexDue
                    /\ UNCHANGED <<indexDue, settledAt, settledDue, settledMark>>
               ELSE /\ indexDue' = head /\ armed' = head
                    /\ settledAt' = passNow /\ settledDue' = head /\ settledMark' = marks
    /\ dueAtWait' = EffectiveDue
    /\ cphase' = "sleep" /\ popped' = FALSE
    \* the check's observations end with the pass (locals of the check)
    /\ markSeen' = 0 /\ basisSeen' = 0 /\ peeked' = FALSE /\ flagSeen' = FALSE
    /\ peekNoise' = FALSE /\ gapAtFlag' = FALSE
    /\ UNCHANGED <<clock, peerVars, txVars, passNow, taken, takenAt, deferVars,
                   closed, ghostVars>>

(***************************************************************************)
(* Time, and stops of the broker:                                          *)
(*   "none"    : time passes only while the coordinator waits for a later  *)
(*               instant (the transport may still lag behind it);          *)
(*   "inside"  : at any point, between the pass reading its clock and the  *)
(*               check reaching the deferral included.                     *)
(***************************************************************************)
Tick ==
    /\ clock < MaxClock
    /\ \/ Stalls = "inside"
       \/ cphase = "sleep" /\ (closed \/ (~wake /\ armed > clock))
    /\ clock' = clock + 1
    /\ UNCHANGED <<peerVars, txVars, cphase, passNow, popped, judgeVars, taken, takenAt,
                   deferVars, gateVars, closed, ghostVars>>

\* The end of the logical clock: the thread waits beyond it.
Quiescent ==
    /\ clock = MaxClock /\ cphase = "sleep" /\ (closed \/ (~wake /\ armed > clock))
    /\ UNCHANGED vars

CoordStep == Resume \/ Intake \/ IntakeQueued \/ JudgeMark \/ DecidePeek \/ DecideFlag
             \/ Decide \/ Settle

Next ==
    \/ PeerSendPacket
    \/ PeerSendNoise
    \/ HsBegin
    \/ HsFinish
    \/ TxBegin
    \/ TxRead
    \/ TxParse
    \/ TxRecord
    \/ TxClearReading
    \/ TxPublish
    \/ Resume
    \/ Intake
    \/ IntakeQueued
    \/ JudgeMark
    \/ DecidePeek
    \/ DecideFlag
    \/ Decide
    \/ Settle
    \/ Tick
    \/ Quiescent

Spec == Init /\ [][Next]_vars

\* The transport and the coordinator run when they have a step, and time
\* passes. Nothing is assumed of the peer.
FairSpec ==
    /\ Spec
    /\ WF_vars(HsBegin) /\ WF_vars(HsFinish) /\ WF_vars(TxBegin) /\ WF_vars(TxRead)
    /\ WF_vars(TxParse) /\ WF_vars(TxRecord) /\ WF_vars(TxClearReading)
    /\ WF_vars(TxPublish)
    /\ WF_vars(CoordStep)
    /\ WF_vars(Tick)

(***************************************************************************)
(* Safety.                                                                 *)
(***************************************************************************)
TypeOK ==
    /\ clock \in 0..MaxClock
    /\ pktSent \in 0..MaxPkts /\ sockPkt \in BOOLEAN /\ sockNoise \in BOOLEAN
    /\ hs \in {"none", "idle", "reading"}
    /\ tx \in {"idle", "read", "parse", "end", "clear", "publish"}
    /\ bufPkt \in BOOLEAN /\ framed \in BOOLEAN /\ reading \in BOOLEAN
    /\ marks \in 0..(MaxPkts + 1) /\ heardAt \in 0..MaxClock
    /\ toPublish \in BOOLEAN /\ laneFull \in BOOLEAN
    /\ lane \in BOOLEAN /\ wake \in BOOLEAN
    /\ cphase \in {"sleep", "intake", "judge", "peek", "flag", "decide", "settle"}
    /\ passNow \in 0..MaxClock /\ popped \in BOOLEAN
    /\ markSeen \in 0..(MaxPkts + 1) /\ basisSeen \in 0..MaxClock
    /\ peeked \in BOOLEAN /\ flagSeen \in BOOLEAN /\ peekNoise \in BOOLEAN
    /\ gapAtFlag \in BOOLEAN
    /\ taken \in BOOLEAN /\ takenAt \in 0..MaxClock
    /\ dBasis \in (0..MaxClock) \cup {NONE} /\ dFirst \in 0..MaxClock
    /\ dRecheck \in 0..Horizon
    /\ indexDue \in 0..NoDue /\ settledAt \in (-1)..MaxClock
    /\ settledDue \in 0..NoDue /\ settledMark \in 0..(MaxPkts + 1)
    /\ armed \in 0..NoDue /\ dueAtWait \in 0..NoDue
    /\ closed \in BOOLEAN
    /\ realFirstDefer \in (0..MaxClock) \cup {NONE}
    /\ falseClose \in BOOLEAN /\ unreadClose \in BOOLEAN /\ untakenClose \in BOOLEAN
    /\ noiseClose \in BOOLEAN /\ refused \in BOOLEAN /\ heldTaken \in BOOLEAN
    /\ lateDefer \in BOOLEAN
    /\ freshDefers \in 0..2 /\ deferredOwed \in BOOLEAN

\* No close of a peer whose packet was sent in time and is unaccounted by
\* the judgment, unless the grace from the first real deferral of its
\* basis ran out (a transport that records nothing for READ_DEFER_GRACE).
NoCloseOfPacketReadInTime == ~falseClose

\* After a pass, the wait is armed later than the pass's instant: a
\* deferral never leaves the deadline at or before `now` (no zero-time
\* spin).
NoSpinAfterPass == (cphase = "sleep" /\ ~closed) => armed > passNow

\* A deferral with nothing recorded since the judgment's mark is decided
\* within the grace from the first real deferral, never past it.
DeferralWithinGrace == ~lateDefer

\* Asleep, the wait never ends after the connection's deadline, and ends at
\* the deadline the connection had when the wait was armed, or early within
\* its cell of SETTLE_GRID. (A record moves a Keep Alive later without a
\* visit: the wait then ends early once and take_due slides the entry.)
ArmedWithinGrid ==
    (cphase = "sleep" /\ ~closed) =>
        /\ armed <= EffectiveDue
        /\ (armed = dueAtWait \/ Cell(armed) = Cell(dueAtWait))

(***************************************************************************)
(* Reach witnesses: each is violated in the repaired state space, so the   *)
(* branch it names happens there.                                          *)
(***************************************************************************)
\* The antecedents of Progress.
NoPacketWitness == ~PktOut
NoSilentPeerWitness == PktOut
\* A deferral for a first basis, then one for the basis a second PINGREQ set.
NoBasisResetWitness == freshDefers < 2
\* The judgment loads the flag after the record and the flag's clear, the
\* packet not yet in the queue.
NoGapJudgedWitness == ~(cphase = "decide" /\ gapAtFlag)
\* Bytes that frame no packet, found by the last check's peek, keep a peer
\* that sent none deferred until the grace ends; it is closed.
NoNoiseCloseWitness == ~noiseClose
\* A packet deferred for while unaccounted is served.
NoServedAfterDeferralWitness == ~(Served /\ deferredOwed)
\* A PINGREQ the full queue refused is put in it once the coordinator took
\* the earlier input, and taken.
NoHeldThenTakenWitness == ~heldTaken
\* A packet its transport never records within the grace: the peer is closed.
NoUnreadCloseWitness == ~unreadClose
\* A CONNECT recorded and not put in the queue within the grace (the
\* transport stopped between the two): the peer is closed.
NoUntakenCloseWitness == ~untakenClose

(***************************************************************************)
(* Progress under FairSpec: every packet sent in time is served, or the    *)
(* peer is closed past the grace from the first deferral, its transport    *)
(* having recorded nothing (unreadClose) or, a CONNECT, recorded it and    *)
(* not put it in the queue (untakenClose): exits the grace bounds, safe by *)
(* NoCloseOfPacketReadInTime. A peer that sends no packet is closed (by    *)
(* its deadline, or at the end of the grace when it sends bytes that frame *)
(* none).                                                                  *)
(***************************************************************************)
Progress ==
    /\ PktOut ~> (Served \/ unreadClose \/ untakenClose)
    /\ ~PktOut ~> (closed \/ PktOut)

=============================================================================
