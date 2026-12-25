--------------------------- MODULE MStoppedReading ---------------------------
(***************************************************************************)
(* MStoppedReading: Keep Alive of one client while its transport may have  *)
(* stopped reading, for want of room in the lane towards the core.         *)
(*                                                                         *)
(* Transport (net.rs, net/tls.rs). A turn runs when bytes wait and the     *)
(* lane has room. It sets `reading`, takes bytes, records them heard when  *)
(* they end a packet, or when the input was stopped (ConnCore::record_read)*)
(* and clears `reading`. At its end (ConnCore::note_input) it says whether *)
(* the input is stopped, the packets that it framed having filled the      *)
(* lane, and sets `reading` again if it leaves bytes in its hands.         *)
(*                                                                         *)
(* Coordinator (runtime.rs, Runtime::peer_deadline_check). Past the        *)
(* deadline it loads whether the input is stopped                          *)
(* (Connection::leaves_unread), then looks for bytes as in MReadDeferral:  *)
(* the peek, the flag, the mark. If it finds some it puts the judgement    *)
(* off within a grace, which begins anew at each judgement while the input *)
(* is stopped (Peer::read_grace).                                          *)
(*                                                                         *)
(* The core empties the lane when it pleases: the store, and whatever      *)
(* makes it wait, are the environment. An interrupted peek and the index   *)
(* of the deadlines are in MReadDeferral.                                  *)
(***************************************************************************)
EXTENDS Integers

CONSTANTS
    MaxClock,   \* the clock runs 0..MaxClock
    Span,       \* one and a half Keep Alive
    GraceSpan,  \* READ_DEFER_GRACE
    DeferStep,  \* READ_DEFER_STEP, UNREAD_DEFER_STEP
    MaxSends,   \* how often the client sends
    OnTime,     \* TRUE: no time passes inside a turn, nor before a judgement
    Mutation    \* "none", or a planted defect

ASSUME Mutation \in {"none", "JudgedUnheard", "HandForgotten", "PartNotRecorded",
                     "NeverRestarts", "AnyStop", "StopKept"}

Max(a, b) == IF a > b THEN a ELSE b
Min(a, b) == IF a < b THEN a ELSE b
NONE == -1
\* Bytes that end no packet, or a whole one.
Bytes == {"none", "part", "packet"}

VARIABLES
    clock,
    sent,       \* how often the client sent
    sock,       \* what waits in the socket
    hand,       \* what the transport took and has not framed
    full,       \* the lane is full
    unread,     \* ConnCore::input_unread
    tx,         \* the turn: "idle", "begun", "read", "recorded", "cleared"
    got,        \* what it took
    fresh,      \* from the socket: one read leaves bytes in the hands once
    reading,    \* ConnCore::reading
    marks,      \* ConnCore::heard as a mark
    heardAt,    \* its instant
    cp,         \* the coordinator: "sleep", "load", "peek", "flag", "decide"
    now,        \* the instant of its pass
    markSeen, unreadSeen, maybe,
    dBasis, dFirst, dRecheck,   \* ReadDeferral
    closed,
    \* what a person knows of it
    lastTaken,  \* when bytes were last taken, at the record of their turn
    resumedAt,  \* the same, for a turn that took up a stopped input
    resumedSeen, \* resumedAt at the start of the pass
    unheard,    \* Unheard at the start of the pass
    spared,     \* a judgement was put off for that
    byPart      \* the clock started again on bytes that end no packet

txVars == <<hand, full, unread, tx, got, fresh, reading, marks, heardAt, lastTaken,
            resumedAt, byPart>>
cpVars == <<cp, now, markSeen, unreadSeen, maybe, dBasis, dFirst, dRecheck, closed,
            resumedSeen, unheard, spared>>
vars == <<clock, sent, sock, txVars, cpVars>>

Init ==
    /\ clock = 0 /\ sent = 0 /\ sock = "none" /\ hand = "none"
    /\ full = FALSE /\ unread = FALSE /\ tx = "idle" /\ got = "none" /\ fresh = FALSE
    /\ reading = FALSE
    /\ marks = 1 /\ heardAt = 0
    /\ cp = "sleep" /\ now = 0 /\ markSeen = 0 /\ unreadSeen = FALSE /\ maybe = FALSE
    /\ dBasis = NONE /\ dFirst = 0 /\ dRecheck = 0 /\ closed = FALSE
    /\ lastTaken = 0 /\ resumedAt = NONE /\ resumedSeen = NONE
    /\ unheard = FALSE /\ spared = FALSE /\ byPart = FALSE

\* The client writes a packet, or the start of one. It may send no more at any
\* point: a client that is gone.
Send ==
    /\ sent < MaxSends /\ sock # "packet" /\ ~closed
    /\ sent' = sent + 1
    /\ \E bytes \in Bytes \ {"none"} : sock' = bytes
    /\ UNCHANGED <<clock, txVars, cpVars>>

\* The core takes the packets of the lane.
Room ==
    /\ full /\ ~closed
    /\ full' = FALSE
    /\ UNCHANGED <<clock, sent, sock, hand, unread, tx, got, fresh, reading, marks,
                   heardAt, lastTaken, resumedAt, byPart, cpVars>>

\* Task::input_turn: also without bytes, to take up a stopped input.
Begin ==
    /\ tx = "idle" /\ ~full /\ (sock # "none" \/ unread) /\ ~closed
    /\ tx' = "begun" /\ reading' = TRUE
    /\ UNCHANGED <<clock, sent, sock, hand, full, unread, got, fresh, marks, heardAt,
                   lastTaken, resumedAt, byPart, cpVars>>

Take ==
    /\ tx = "begun"
    /\ tx' = "read"
    /\ fresh' = (hand = "none")
    /\ IF hand # "none"
       THEN got' = hand /\ hand' = "none" /\ sock' = sock
       ELSE got' = sock /\ sock' = "none" /\ hand' = hand
    /\ UNCHANGED <<clock, sent, full, unread, reading, marks, heardAt, lastTaken, resumedAt,
                   byPart, cpVars>>

\* ConnCore::record_read. PartNotRecorded: only a packet is recorded.
\* NeverRestarts: nothing is, by the turn that takes up a stopped input.
Record ==
    /\ tx = "read"
    /\ LET again == unread /\ got # "none"
           heard == /\ got = "packet" \/ (again /\ Mutation # "PartNotRecorded")
                    /\ ~(again /\ Mutation = "NeverRestarts")
       IN /\ marks' = IF heard THEN marks + 1 ELSE marks
          /\ heardAt' = IF heard THEN clock ELSE heardAt
          /\ lastTaken' = IF got # "none" THEN clock ELSE lastTaken
          /\ resumedAt' = IF again THEN clock ELSE resumedAt
          /\ byPart' = (byPart \/ (again /\ got = "part"))
    /\ tx' = "recorded"
    /\ UNCHANGED <<clock, sent, sock, hand, full, unread, got, fresh, reading, cpVars>>

Clear ==
    /\ tx = "recorded"
    /\ tx' = "cleared" /\ reading' = FALSE
    /\ UNCHANGED <<clock, sent, sock, hand, full, unread, got, fresh, marks, heardAt,
                   lastTaken, resumedAt, byPart, cpVars>>

\* ConnCore::note_input. A packet may have filled the lane, more of the same read
\* being left in the hands of the transport. HandForgotten: it does not say so.
\* StopKept: an input once stopped stays so for the coordinator.
Note ==
    /\ tx = "cleared"
    /\ tx' = "idle" /\ got' = "none"
    /\ \E fills \in (IF got = "packet" THEN BOOLEAN ELSE {FALSE}) :
       \E rest \in (IF fills /\ fresh THEN Bytes ELSE {"none"}) :
          /\ full' = fills /\ hand' = rest
          /\ LET kept == unread /\ Mutation = "StopKept"
             IN /\ unread' = (fills \/ kept)
                /\ reading' = ((rest # "none" /\ Mutation # "HandForgotten") \/ kept)
    /\ UNCHANGED <<clock, sent, sock, fresh, marks, heardAt, lastTaken, resumedAt, byPart,
                   cpVars>>

\* Peer::keep_alive_at.
Due == IF dBasis = marks THEN Max(heardAt + Span, dRecheck) ELSE heardAt + Span

\* Bytes that came while the input was stopped, until the turn that takes it up
\* again has recorded them. What comes after its read finds an input that reads.
Unheard ==
    /\ unread
    /\ \/ tx \in {"idle", "begun"} /\ (sock # "none" \/ hand # "none")
       \/ tx = "read" /\ got # "none"

\* A pass past the deadline reads the mark.
Judge ==
    /\ cp = "sleep" /\ ~closed /\ Due <= clock
    /\ cp' = "load" /\ now' = clock /\ markSeen' = marks
    /\ unheard' = Unheard /\ resumedSeen' = resumedAt
    /\ UNCHANGED <<clock, sent, sock, txVars, unreadSeen, maybe, dBasis, dFirst, dRecheck,
                   closed, spared>>

\* Connection::leaves_unread. JudgedUnheard: the code before it.
Load ==
    /\ cp = "load"
    /\ cp' = "peek" /\ unreadSeen' = (unread /\ Mutation # "JudgedUnheard")
    /\ UNCHANGED <<clock, sent, sock, txVars, now, markSeen, maybe, dBasis, dFirst, dRecheck,
                   closed, resumedSeen, unheard, spared>>

\* Connection::may_have_heard_since: the peek, then the flag, then the mark.
\* AnyStop: a stopped input is enough, whether or not bytes wait.
Peek ==
    /\ cp = "peek"
    /\ LET found == sock # "none" \/ (unreadSeen /\ Mutation = "AnyStop")
       IN maybe' = found /\ cp' = IF found THEN "decide" ELSE "flag"
    /\ UNCHANGED <<clock, sent, sock, txVars, now, markSeen, unreadSeen, dBasis, dFirst,
                   dRecheck, closed, resumedSeen, unheard, spared>>

Flag ==
    /\ cp = "flag"
    /\ maybe' = (reading \/ marks # markSeen)
    /\ cp' = "decide"
    /\ UNCHANGED <<clock, sent, sock, txVars, now, markSeen, unreadSeen, dBasis, dFirst,
                   dRecheck, closed, resumedSeen, unheard, spared>>

\* Peer::read_grace, and the close.
Decide ==
    /\ cp = "decide"
    /\ LET opens == unreadSeen \/ dBasis # markSeen
           from == IF opens THEN clock ELSE now
           first == IF opens THEN clock ELSE dFirst
           recheck == IF opens THEN clock ELSE dRecheck
           within == now < first + GraceSpan + 1
           next == IF within THEN Min(from + DeferStep, first + GraceSpan + 1)
                   ELSE from + DeferStep
       IN IF maybe
          THEN /\ dBasis' = markSeen /\ dFirst' = first /\ dRecheck' = Max(recheck, next)
               /\ closed' = ~(within \/ marks # markSeen)
               /\ spared' = (spared \/ (unheard /\ ~closed'))
          ELSE closed' = TRUE /\ UNCHANGED <<dBasis, dFirst, dRecheck, spared>>
    /\ cp' = "sleep"
    /\ UNCHANGED <<clock, sent, sock, txVars, now, markSeen, unreadSeen, maybe, resumedSeen,
                   unheard>>

Tick ==
    /\ clock < MaxClock /\ ~closed
    /\ OnTime => tx = "idle" /\ cp = "sleep" /\ clock < Due
    /\ clock' = clock + 1
    /\ UNCHANGED <<sent, sock, txVars, cpVars>>

\* The end of the logical clock, or of the connection.
Quiescent == (closed \/ clock = MaxClock) /\ UNCHANGED vars

Next == Send \/ Room \/ Begin \/ Take \/ Record \/ Clear \/ Note
        \/ Judge \/ Load \/ Peek \/ Flag \/ Decide \/ Tick \/ Quiescent

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ clock \in 0..MaxClock /\ sent \in 0..MaxSends
    /\ sock \in Bytes /\ hand \in Bytes /\ got \in Bytes
    /\ tx \in {"idle", "begun", "read", "recorded", "cleared"}
    /\ cp \in {"sleep", "load", "peek", "flag", "decide"}
    /\ heardAt \in 0..MaxClock /\ marks \in Nat

\* A client whose bytes wait while the broker does not read is not closed.
NotJudgedUnheard == ~(closed /\ unheard)
\* The clock starts again when the transport takes up its reading: whoever is
\* closed was silent for a whole Span since, when its judgement began.
AWholeSpanFromTheReading == (closed /\ resumedSeen # NONE) => now >= resumedSeen + Span
\* A client that sends no more is closed one Span after its last byte was taken,
\* and the grace, at most: the broker being on time (OnTime).
ADeadClientIsFound ==
    (sock = "none" /\ hand = "none" /\ tx = "idle" /\ ~closed)
        => clock <= lastTaken + Span + GraceSpan + 1

NoSparedWitness == ~spared
NoClockStartedByAPartWitness == ~byPart
NoSilentClientBehindAFullLaneWitness == ~(closed /\ full /\ sock = "none" /\ hand = "none")
NoCloseAfterItWasSparedWitness == ~(closed /\ spared)
=============================================================================
