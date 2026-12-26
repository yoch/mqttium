--------------------------- MODULE MStoppedReading ---------------------------
(***************************************************************************)
(* MStoppedReading: Keep Alive of one client while its transport may have  *)
(* stopped reading, for want of room.                                      *)
(*                                                                         *)
(* The client writes when it pleases. What it writes comes if the window   *)
(* of the socket is open and the system has the memory; if not, its own    *)
(* system keeps the bytes and tries again: the client is blocked. At any   *)
(* point it may say nothing more (it hangs), it may end its input, or its  *)
(* link may be cut: for less than half a Keep Alive, or for ever (it is    *)
(* gone).                                                                  *)
(*                                                                         *)
(* Transport (net.rs, net/tls.rs). A turn sets `reading`, takes bytes,     *)
(* records them heard when they end a packet, or when the input was        *)
(* stopped (ConnCore::record_read), says whether the input is stopped      *)
(* (ConnCore::note_input), and leaves `reading` set if it has bytes in its *)
(* hands. While it does not read, it ends a client that has ended in a     *)
(* packet that can never be whole (ConnCore::end_input_cut_short).         *)
(*                                                                         *)
(* Coordinator (runtime.rs, Peer::keep_alive_waits). Past the deadline it  *)
(* loads whether the input is stopped, and looks for bytes: the peek, the  *)
(* flag, the mark. If there are some, and the broker reads, it puts the    *)
(* judgement off within a grace (Peer::read_grace). If it does not read,   *)
(* it asks the system (Connection::judge_unread): when the last bytes came,*)
(* whether the window is open, whether a segment was ever refused, and     *)
(* when the machine of the client last showed itself. If this is not       *)
(* enough, that machine is asked, and judged again once it had its time.   *)
(*                                                                         *)
(* The room is the environment. The system tells everything at one         *)
(* instant. An interrupted peek and the index of the deadlines are in      *)
(* MReadDeferral.                                                          *)
(***************************************************************************)
EXTENDS Integers, Sequences

CONSTANTS
    Span,           \* one and a half Keep Alive
    GraceSpan,      \* READ_DEFER_GRACE
    Half,           \* half a Keep Alive: a client whose link was cut for less lives
    Answers,        \* what the machine of a client has to answer: Half, 5 s at least
    Keeps,          \* BOOLEAN: the client writes a packet in each Keep Alive
    Pieces,         \* BOOLEAN: it only writes bytes that end no packet
    AlwaysRoom,     \* BOOLEAN: the transport never stops for want of room
    AllowCut,       \* BOOLEAN: the link of the client may be cut
    AllowRefusal,   \* BOOLEAN: the system may refuse a segment for want of memory
    AllowEnd,       \* BOOLEAN: the client may end its input
    EmptyRefuses,   \* BOOLEAN: it may even if nothing waits in the socket
    ProbesCounted,  \* BOOLEAN: a segment sent to a shut window counts as refused
    Delays,         \* how often the broker is stopped at most, inside a turn or before what
                    \* is due
    StopsFor,       \* how long: a set
    Counted,        \* how much of a gap counts as time in which the broker ran
    Alone,          \* BOOLEAN: only the transport is late, and the coordinator goes on
    Mutation        \* "none", or a planted defect

ASSUME Mutation \in {
    "none",
    "JudgedUnheard", "HandForgotten", "PartNotRecorded", "NeverRestarts",
    "LastBytesNotSeen", "LastBytesAlone", "RefusedNotSeen", "NoQuestion", "MarkNotReadAgain",
    "TurnNotSeen", "AskedThoughItReads", "QuestionsGoOn", "QuestionKept",
    "TimeFromTheJudgement",
    "GapGivesNothing", "OneTimeForEveryWait", "TimeRunsInAGap", "FirstGapDecides",
    "GapThatRanOutIsForgotten",
    "EndIsJudged", "EndIsNotCompared", "EndWaitsForItsTurn"}

Max(a, b) == IF a > b THEN a ELSE b
Min(a, b) == IF a < b THEN a ELSE b
NONE == -1
KeepAlive == Span - Half
\* Bytes that end no packet, or at least a whole one.
Bytes == {"none", "part", "packet"}

VARIABLES
    clock,
    delays,     \* how often it was stopped
    \* the client
    pending,    \* its system has bytes that did not come: it is blocked
    wroteAt,    \* when it last wrote
    awaySince,  \* its link, or its machine, is cut since then
    back,       \* it has just come back
    ended,      \* it has ended its input
    \* what the system of the broker knows
    sock,       \* what waits in the socket
    shut,       \* its window is shut
    refused,    \* a segment was refused
    cameAt,     \* the last bytes
    signAt,     \* the last sign of the machine
    asking,     \* it asks that machine
    \* the transport
    hand,       \* what it took and has not framed
    unread,     \* ConnCore::input_unread: it had no room
    tx,         \* the turn: "idle", "read", "timed", "recorded", "noted"
    got,        \* what it took
    fresh,      \* from the socket: one read leaves bytes in the hands once
    reading,    \* ConnCore::reading
    stamp,      \* the clock that it read, to say when it heard the client
    marks,      \* ConnCore::heard as a mark
    heardAt,    \* its instant
    seen,       \* ConnCore::input_closed
    \* the coordinator
    cp,         \* "sleep", "load", "peek", "flag", "grace", "look", "mark"
    now,        \* the instant of its pass
    markSeen,
    early,      \* Keep Alive is not over, but for a question
    unreadSeen,
    dBasis, dFirst, dRecheck, dAsks,    \* ReadDeferral
    gaps,       \* the gaps between two passes, the first one first: [from; at: its end; left:
                \* the running time that it still gives; out: when it had none left; and what
                \* only the properties read. before, calm: the steps without a gap just before
                \* it and since it; ran: all that the core has run since it]
    closed,     \* "no", "silent" (Keep Alive), "cut" (in a packet), "end"
    \* what a person knows of it
    resumedAt,  \* bytes that had waited were last taken
    waits,      \* at the start of the pass: it could not send, before this instant, and two
                \* stops "crowded" its time, or not ("blocked"). Then it is "short" of time if
                \* it had neither a Span in which it could send, nor one grace. "ended", behind
                \* a whole packet that the broker did not read; "spoke": its bytes wait
    held,       \* the steps since it was last heard in which its bytes could not come
    over,       \* the steps that the core has run since its judgement was due, and put off
    soon        \* a judgement was put off to an instant that is not later

time == <<clock, delays, gaps, held, over>>
linkVars == <<awaySince, back>>
clientVars == <<pending, wroteAt, linkVars, ended>>
sysVars == <<sock, shut, refused, cameAt, signAt>>
txVars == <<hand, unread, tx, got, fresh, reading, stamp, marks, heardAt, seen, resumedAt>>
deferVars == <<dBasis, dFirst, dRecheck, dAsks>>
cpVars == <<cp, now, markSeen, early, unreadSeen, waits, soon>>
vars == <<time, clientVars, sysVars, asking, txVars, deferVars, cpVars, closed>>

Init ==
    /\ clock = 0 /\ delays = 0 /\ gaps = <<>> /\ held = 0 /\ over = 0
    /\ pending = FALSE /\ wroteAt = 0 /\ ended = FALSE
    /\ awaySince = NONE /\ back = FALSE
    /\ sock = "none" /\ shut = FALSE /\ refused = FALSE /\ cameAt = 0 /\ signAt = 0
    /\ asking = FALSE
    /\ hand = "none" /\ unread = FALSE
    /\ tx = "idle" /\ got = "none" /\ fresh = FALSE /\ reading = FALSE
    /\ stamp = 0 /\ marks = 1 /\ heardAt = 0 /\ seen = FALSE /\ resumedAt = NONE
    /\ cp = "sleep" /\ now = 0 /\ markSeen = 0 /\ early = FALSE /\ unreadSeen = FALSE
    /\ dBasis = NONE /\ dFirst = 0 /\ dRecheck = 0 /\ dAsks = FALSE
    /\ closed = "no" /\ waits = "no" /\ soon = FALSE

Open == closed = "no"
Away == awaySince # NONE
\* It may come back.
Lives == Away => clock - awaySince < Half
-----------------------------------------------------------------------------
\* The client, and the system

\* Bytes come. They may fill the memory of the socket.
Comes ==
    /\ \E bytes \in (IF Pieces THEN {"part"} ELSE IF sock = "packet" \/ Keeps THEN {"packet"}
                     ELSE {"part", "packet"}) :
        sock' = bytes
    /\ shut' \in BOOLEAN
    /\ cameAt' = clock /\ signAt' = clock
    /\ UNCHANGED refused

Write ==
    /\ Open /\ ~pending /\ ~ended
    /\ wroteAt' = clock
    /\ \/ ~shut /\ ~Away /\ Comes /\ pending' = FALSE
       \/ (shut \/ Away) /\ pending' = TRUE /\ UNCHANGED sysVars
       \/ /\ AllowRefusal /\ ~shut /\ ~Away /\ (sock # "none" \/ EmptyRefuses)
          /\ pending' = TRUE /\ refused' = TRUE /\ signAt' = clock
          /\ UNCHANGED <<sock, shut, cameAt>>
    /\ UNCHANGED <<time, linkVars, ended, asking, txVars, deferVars, cpVars, closed>>

\* Its system sends again what did not come.
SendAgain ==
    /\ Open /\ pending /\ ~Away /\ ~shut
    /\ pending' = FALSE /\ Comes
    /\ UNCHANGED <<time, wroteAt, linkVars, ended, asking, txVars, deferVars, cpVars,
                   closed>>

Cut ==
    /\ Open /\ AllowCut /\ ~Away /\ ~back
    /\ awaySince' = clock /\ UNCHANGED back
    /\ UNCHANGED <<time, pending, wroteAt, ended, sysVars, asking, txVars, deferVars,
                   cpVars, closed>>

Return ==
    /\ Open /\ Away /\ Lives
    /\ awaySince' = NONE /\ back' = TRUE
    /\ UNCHANGED <<time, pending, wroteAt, ended, sysVars, asking, txVars, deferVars,
                   cpVars, closed>>

\* The end comes behind all that it wrote.
End ==
    /\ AllowEnd /\ Open /\ ~Away /\ ~ended /\ ~pending
    /\ ended' = TRUE /\ signAt' = clock
    /\ UNCHANGED <<time, pending, wroteAt, linkVars, sock, shut, refused, cameAt, asking,
                   txVars, deferVars, cpVars, closed>>

-----------------------------------------------------------------------------
\* The transport

\* The poll says that the client has ended.
NoticeEnd ==
    /\ Open /\ ended /\ ~seen
    /\ seen' = TRUE
    /\ UNCHANGED <<time, clientVars, sysVars, asking, hand, unread, tx, got, fresh,
                   reading, stamp, marks, heardAt, resumedAt, deferVars, cpVars,
                   closed>>

\* Task::input_turn, also without bytes, to take up a stopped input: the room comes when it
\* pleases.
Take ==
    /\ Open /\ tx = "idle" /\ (sock # "none" \/ unread)
    /\ tx' = "read" /\ reading' = TRUE
    /\ fresh' = (hand = "none")
    /\ IF hand # "none"
       THEN got' = hand /\ hand' = "none" /\ UNCHANGED <<sock, shut>>
       ELSE got' = sock /\ sock' = "none" /\ shut' = FALSE /\ hand' = hand
    /\ UNCHANGED <<time, clientVars, refused, cameAt, signAt, asking, unread, stamp, marks,
                   heardAt, seen, resumedAt, deferVars, cpVars, closed>>

\* ConnCore::record_read, in two steps if time may pass between them: it reads the clock,
\* then stores the mark.
\* PartNotRecorded: only a packet is recorded. NeverRestarts: nothing is, by the turn that
\* takes up a stopped input.
Again == unread /\ got # "none"
Heard == /\ got = "packet" \/ (Again /\ Mutation # "PartNotRecorded")
         /\ ~(Again /\ Mutation = "NeverRestarts")
TwoSteps == Delays > 0 /\ (Heard \/ Again)
ReadClock ==
    /\ Open /\ tx = "read" /\ TwoSteps
    /\ tx' = "timed" /\ stamp' = clock
    /\ UNCHANGED <<time, clientVars, sysVars, asking, hand, unread, got, fresh,
                   reading, marks, heardAt, seen, resumedAt, deferVars, cpVars, closed>>

Record ==
    /\ Open /\ tx = (IF TwoSteps THEN "timed" ELSE "read")
    /\ marks' = IF Heard THEN marks + 1 ELSE marks
    /\ LET at == IF TwoSteps THEN stamp ELSE clock
       IN /\ heardAt' = IF Heard THEN at ELSE heardAt
          /\ resumedAt' = IF Again THEN at ELSE resumedAt
    /\ held' = (IF Heard THEN 0 ELSE held) /\ over' = (IF Heard THEN 0 ELSE over)
    /\ tx' = "recorded"
    /\ LET Counts(g) == g.at > heardAt'
       IN gaps' = IF Heard /\ Mutation # "OneTimeForEveryWait" THEN SelectSeq(gaps, Counts)
                  ELSE gaps
    /\ UNCHANGED <<clock, delays, clientVars, sysVars, asking, hand, unread, got, fresh,
                   reading, stamp, seen, deferVars, cpVars, closed>>

\* ConnCore::note_input. A packet may have filled the lane, more of the same read
\* being left in the hands of the transport; or the one that begins has no room.
Note ==
    /\ Open /\ tx = "recorded"
    /\ tx' = "noted" /\ got' = "none" /\ fresh' = FALSE
    /\ \E stops \in (IF got # "none" /\ ~AlwaysRoom THEN BOOLEAN ELSE {FALSE}) :
       \E rest \in (IF stops /\ fresh /\ got = "packet" THEN Bytes ELSE {"none"}) :
          unread' = stops /\ hand' = rest
    /\ UNCHANGED <<time, clientVars, sysVars, asking, reading, stamp, marks, heardAt, seen,
                   resumedAt, deferVars, cpVars, closed>>

\* HandForgotten: it does not say that it has bytes in its hands.
Clear ==
    /\ Open /\ tx = "noted"
    /\ tx' = "idle"
    /\ reading' = (hand # "none" /\ Mutation # "HandForgotten")
    /\ UNCHANGED <<time, clientVars, sysVars, asking, hand, unread, got, fresh, stamp, marks,
                   heardAt, seen, resumedAt, deferVars, cpVars, closed>>

Whole == sock = "packet" \/ hand = "packet"

\* ConnCore::end_input_cut_short, at a turn that does not read.
CanCut ==
    /\ tx = "idle" /\ unread /\ seen /\ Mutation # "EndWaitsForItsTurn"
    /\ sock # "none" \/ hand # "none"
    /\ ~Whole \/ Mutation = "EndIsNotCompared"
CutShort ==
    /\ Open /\ CanCut
    /\ closed' = "cut"
    /\ UNCHANGED <<time, clientVars, sysVars, asking, txVars, deferVars, cpVars>>

\* All was read, up to the end.
CanEnd == tx = "idle" /\ seen /\ ~unread /\ sock = "none" /\ hand = "none"
EndRead ==
    /\ Open /\ CanEnd
    /\ closed' = "end"
    /\ UNCHANGED <<time, clientVars, sysVars, asking, txVars, deferVars, cpVars>>

-----------------------------------------------------------------------------
\* The coordinator

\* Peer::keep_alive_at.
Due == IF dAsks THEN dRecheck
       ELSE IF dBasis = marks THEN Max(heardAt + Span, dRecheck) ELSE heardAt + Span

\* Bytes wait that came while the input was stopped, until the turn that takes it
\* up again has recorded them.
Unheard ==
    /\ unread
    /\ \/ tx = "idle" /\ (sock # "none" \/ hand # "none")
       \/ tx = "read" /\ got # "none"

\* The broker does not read the client: from the turn that stops its input, until the one
\* that takes it up again has taken what waited.
NotRead == unread /\ (tx \in {"idle", "noted"} \/ got # "none")

\* A wait that a gap has cut ends nobody until the core has run for one grace. The first gap
\* counts that ended after its basis and still gave time at its deadline: one that had no
\* more by then has cost it nothing at the end. Each wait has its own.
\* FirstGapDecides: the first one counts, whenever its time was over.
\* GapThatRanOutIsForgotten: a later gap gives time again.
Quieted ==
    /\ \E x \in 1..Len(gaps) : gaps[x].left > 0 /\ gaps[x].at > heardAt
    /\ IF Mutation = "OneTimeForEveryWait" THEN gaps[Len(gaps)].left > 0
       ELSE \/ Mutation = "GapThatRanOutIsForgotten"
            \/ \A x \in 1..Len(gaps) :
                  ~(/\ gaps[x].left = 0 /\ gaps[x].at > heardAt
                    /\ gaps[x].out > Due \/ Mutation = "FirstGapDecides")

\* What the properties read. A gap is on its own if the core had run for one grace since the
\* one before: the wait was judged then, or was not due. The others come in a crowd.
Those == LET Cuts(g) == g.at > heardAt IN SelectSeq(gaps, Cuts)
Firsts(those) ==
    {x \in 1..Len(those) :
        \/ x = 1 \/ those[x].before > GraceSpan
        \/ those[x].before = GraceSpan /\ those[x].from < Due}
Crowded == LET those == Those
           IN those # <<>> /\ Len(those) \notin Firsts(those) /\ those[Len(those)].calm < GraceSpan
HadOneGrace ==
    LET those == Those
        first == CHOOSE x \in Firsts(those) : \A y \in Firsts(those) : y <= x
    IN those[first].ran >= GraceSpan

Judge ==
    /\ Open /\ cp = "sleep" /\ Due <= clock /\ ~Quieted
    /\ cp' = "load" /\ now' = clock /\ markSeen' = marks
    /\ early' = (clock < heardAt + Span)
    /\ waits' = IF /\ pending /\ wroteAt < clock
                   /\ \/ ~Away /\ ~back
                      \/ unread /\ (shut \/ (refused /\ (sock # "none" \/ EmptyRefuses)))
                THEN IF ~Crowded THEN "blocked"
                     ELSE IF HadOneGrace \/ clock - heardAt - held >= Span THEN "crowded"
                     ELSE "short"
                ELSE IF NotRead /\ seen /\ Whole THEN "ended"
                ELSE IF Unheard THEN "spoke" ELSE "no"
    /\ soon' = FALSE
    /\ over' = 0
    /\ UNCHANGED <<clock, delays, gaps, held, clientVars, sysVars, asking, txVars, unreadSeen,
                   deferVars, closed>>

\* Peer::keep_alive_waits: whether the input is stopped, and the end of a question for
\* a client that was read since. AskedThoughItReads: the question goes on.
Load ==
    /\ Open /\ cp = "load"
    /\ unreadSeen' = (unread /\ Mutation # "JudgedUnheard")
    /\ IF dAsks /\ ~(unread /\ dBasis = markSeen) /\ Mutation # "AskedThoughItReads"
       THEN /\ asking' = (asking /\ Mutation = "QuestionsGoOn")
            /\ dBasis' = NONE /\ dFirst' = 0 /\ dRecheck' = 0 /\ dAsks' = FALSE
            /\ cp' = IF early THEN "sleep" ELSE "peek"
            /\ soon' = (early /\ heardAt + Span <= now)
       ELSE cp' = "peek" /\ UNCHANGED <<asking, deferVars, soon>>
    /\ UNCHANGED <<time, clientVars, sysVars, txVars, now, markSeen, early, waits, closed>>

\* The transport has stored a mark whose instant is itself too old: it is judged at once.
OldMark == marks # markSeen /\ heardAt + Span <= now

\* Connection::may_have_heard_since: the peek, then the flag and the mark.
Judges == cp' = IF unreadSeen THEN "look" ELSE "grace"

Peek ==
    /\ Open /\ cp = "peek"
    /\ IF sock # "none" THEN Judges ELSE cp' = "flag"
    /\ UNCHANGED <<time, clientVars, sysVars, asking, txVars, deferVars, now, markSeen, early,
                   unreadSeen, waits, soon, closed>>

Flag ==
    /\ Open /\ cp = "flag"
    /\ IF reading \/ marks # markSeen
       THEN Judges /\ closed' = "no"
       ELSE cp' = "sleep" /\ closed' = "silent"
    /\ UNCHANGED <<time, clientVars, sysVars, asking, txVars, deferVars, now, markSeen, early,
                   unreadSeen, waits, soon>>

\* Peer::read_grace, then the mark.
Grace ==
    /\ Open /\ cp = "grace"
    /\ UNCHANGED txVars
    /\ LET opens == dBasis # markSeen
           from == IF opens THEN clock ELSE now
           first == IF opens THEN clock ELSE dFirst
           recheck == IF opens THEN clock ELSE dRecheck
           within == now < first + GraceSpan + 1
           next == IF within THEN Min(from + 1, first + GraceSpan + 1) ELSE from + 1
       IN /\ dBasis' = markSeen /\ dFirst' = first /\ dRecheck' = Max(recheck, next)
          /\ closed' = IF within \/ marks # markSeen THEN "no" ELSE "silent"
    /\ dAsks' = dAsks /\ soon' = (closed' = "no" /\ Due' <= now /\ ~OldMark)
    /\ cp' = "sleep"
    /\ UNCHANGED <<time, clientVars, sysVars, asking, now, markSeen, early, unreadSeen, waits>>

\* Look::judged.
Judged ==
    IF seen /\ Mutation # "EndIsJudged" THEN "ended"
    ELSE IF clock < cameAt + Span /\ Mutation # "LastBytesNotSeen" THEN "speaks"
    ELSE IF \/ ~shut /\ (~refused \/ Mutation = "RefusedNotSeen")
            \/ Mutation = "LastBytesAlone" THEN "silent"
    ELSE IF clock < signAt + Answers \/ Mutation = "NoQuestion" THEN "blocked"
    ELSE IF dAsks THEN "silent"
    ELSE "ask"

\* Connection::judge_unread. A client that answers is judged again one Span after its
\* answer, one step later at least. TimeFromTheJudgement: one Span after the judgement.
Look ==
    /\ Open /\ cp = "look"
    /\ UNCHANGED txVars
    /\ asking' = (Judged = "ask" \/ (asking /\ Mutation = "QuestionsGoOn"))
    /\ IF Judged = "silent"
       THEN cp' = "mark" /\ UNCHANGED <<deferVars, soon>>
       ELSE /\ cp' = "sleep"
            /\ dBasis' = markSeen /\ dAsks' = (Judged = "ask")
            /\ dRecheck' = CASE Judged = "ended" -> clock + 1
                             [] Judged = "speaks" -> cameAt + Span
                             [] Judged = "blocked" ->
                                    IF Mutation = "TimeFromTheJudgement" THEN clock + Span
                                    ELSE Max(signAt + Span, clock + 1)
                             [] Judged = "ask" -> clock + Answers
            /\ dFirst' = dRecheck'
            /\ soon' = (Due' <= now /\ ~OldMark)
    /\ UNCHANGED <<time, clientVars, sysVars, now, markSeen, early, unreadSeen, waits, closed>>

\* A client found silent is closed, unless something of it was recorded meanwhile, or a
\* turn may have taken its bytes before the look and has not recorded them: it is judged
\* one step later then. TurnNotSeen: only the record counts. A question is over, and with
\* it the instant that it was judged again at. QuestionKept: that instant, which is past,
\* stays.
Mark ==
    /\ Open /\ cp = "mark"
    /\ UNCHANGED txVars
    /\ cp' = "sleep"
    /\ LET takes == tx # "idle" /\ Mutation # "TurnNotSeen"
       IN /\ closed' = IF (marks # markSeen /\ Mutation # "MarkNotReadAgain") \/ takes
                       THEN "no" ELSE "silent"
          /\ IF marks = markSeen /\ takes
             THEN /\ dBasis' = markSeen /\ dAsks' = FALSE
                  /\ dFirst' = clock + 1 /\ dRecheck' = clock + 1
             ELSE IF dAsks /\ Mutation # "QuestionKept"
             THEN dBasis' = NONE /\ dFirst' = 0 /\ dRecheck' = 0 /\ dAsks' = FALSE
             ELSE UNCHANGED deferVars
    /\ soon' = (closed' = "no" /\ Due' <= now /\ ~OldMark)
    /\ UNCHANGED <<time, clientVars, sysVars, asking, now, markSeen, early, unreadSeen, waits>>

-----------------------------------------------------------------------------
\* Time

\* What waits for nothing but its thread. A stopped input may, if its room has come.
Busy ==
    \/ tx # "idle" \/ cp # "sleep" \/ (Due <= clock /\ ~Quieted)
    \/ ~unread /\ sock # "none"
    \/ (ended /\ ~seen) \/ CanCut \/ CanEnd

\* A gap gives one grace of running time. A short part of a gap counts as running time too, so
\* that waits end on a broker that is always late. GapGivesNothing. TimeRunsInAGap: all of it
\* counts. OneTimeForEveryWait: there is one time, and a gap in it moves its end.
Gaps(n, late) ==
    LET runs == IF late THEN Counted ELSE 1
        takes == IF late /\ Mutation = "TimeRunsInAGap" THEN n ELSE runs
        Older(g) == [g EXCEPT !.left = Max(@ - takes, 0),
                              !.out = IF g.left > 0 /\ g.left <= takes THEN clock + g.left ELSE @,
                              !.ran = @ + runs, !.calm = IF late THEN @ ELSE @ + 1]
        older == [x \in 1..Len(gaps) |-> Older(gaps[x])]
        last == Len(gaps)
        gives == IF Mutation = "GapGivesNothing" \/ Alone THEN 0
                 ELSE IF Mutation = "OneTimeForEveryWait" /\ last > 0 /\ gaps[last].left > 0
                 THEN older[last].left ELSE GraceSpan
    IN IF ~late THEN older
       ELSE Append(older, [from |-> clock, at |-> clock + n, left |-> gives, out |-> clock + n,
                           before |-> IF last = 0 THEN GraceSpan + 1 ELSE gaps[last].calm,
                           calm |-> 0, ran |-> 0])

\* The machine of a client answers a question in less than a tick, and tries a shut
\* window, or what was refused, again and again, at longer and longer intervals. An
\* open window takes what is sent again, and so does an empty socket whatever the memory
\* left. A client that keeps to its Keep Alive has written before it is over, unless what it
\* wrote before has not left.
Tick ==
    /\ Open
    /\ ~(pending /\ ~Away /\ ~shut /\ (~refused \/ (sock = "none" /\ ~EmptyRefuses)))
    /\ Keeps => pending \/ clock < wroteAt + KeepAlive
    /\ \E late \in (IF Busy THEN {TRUE} ELSE {FALSE, unread}) :
       /\ delays' = IF late THEN delays + 1 ELSE delays
       /\ delays' <= Delays
       /\ late /\ Alone => cp = "sleep" /\ Due > clock
       /\ \E n \in (IF late THEN StopsFor ELSE {1}) :
             clock' = clock + n /\ gaps' = Gaps(n, late)
       /\ over' = IF cp = "sleep" /\ Due <= clock /\ Quieted
                   THEN over + (IF late THEN Counted ELSE 1) ELSE over
    /\ signAt' \in (IF Away THEN {signAt} ELSE IF asking THEN {clock'}
                    ELSE IF pending THEN {signAt, clock'} ELSE {signAt})
    /\ refused' = (refused \/ (pending /\ ~Away /\ shut /\ ProbesCounted))
    /\ back' = FALSE
    /\ held' = IF pending /\ ~Away THEN held + clock' - clock ELSE held
    /\ UNCHANGED <<pending, wroteAt, awaySince, ended, sock, shut, cameAt, asking, txVars,
                   deferVars, cpVars, closed>>

\* The end of the connection.
Quiescent == ~Open /\ UNCHANGED vars

Next ==
    \/ Write \/ SendAgain \/ Cut \/ Return \/ End
    \/ NoticeEnd \/ Take \/ ReadClock \/ Record \/ Note \/ Clear \/ CutShort \/ EndRead
    \/ Judge \/ Load \/ Peek \/ Flag \/ Grace \/ Look \/ Mark
    \/ Tick \/ Quiescent

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Properties

TypeOK ==
    /\ clock \in Nat
    /\ sock \in Bytes /\ hand \in Bytes /\ got \in Bytes
    /\ tx \in {"idle", "read", "timed", "recorded", "noted"}
    /\ cp \in {"sleep", "load", "peek", "flag", "grace", "look", "mark"}
    /\ closed \in {"no", "silent", "cut", "end"}
    /\ waits \in {"no", "blocked", "crowded", "short", "spoke", "ended"}
    /\ heardAt \in 0..clock /\ cameAt \in 0..clock /\ signAt \in 0..clock

\* A client that lives, and that could not send when the pass began, is not closed: its
\* window was shut, or the system had refused its bytes. Nor is one that the broker does not
\* read, though its link be cut for less than half a Keep Alive. A stop of the broker changes
\* nothing of it, if the next one leaves it one grace.
ABlockedClientIsSpared == ~(closed = "silent" /\ waits = "blocked" /\ Lives)
\* If not, whoever is closed had a whole Span in which it could send, or the core has run for
\* one grace since the first of these stops.
WhoIsClosedHadItsTime == ~(closed = "silent" /\ waits = "short" /\ Lives)
\* It may be closed then: this does not hold.
ACrowdOfStopsIsMadeGood == ~(closed = "silent" /\ waits = "crowded" /\ Lives)
\* Nor is one that writes a packet in each Keep Alive, whether it is read or not.
WhoKeepsItIsSpared == Keeps => ~(closed = "silent" /\ Lives)
\* Nor is one whose bytes came within one and a half Keep Alive, before the pass, and wait.
WhoSpokeIsSpared ==
    (closed = "silent" /\ waits = "spoke" /\ cameAt < now) => clock >= cameAt + Span
\* What a client wrote before it ended is read, if it is whole: it may be a DISCONNECT.
WhatIsWholeIsRead ==
    /\ ~(closed = "silent" /\ waits = "ended")
    /\ closed = "cut" => ~Whole
\* The clock starts again when the transport takes up its reading: whoever is closed
\* was silent for a whole Span since, when its judgement began.
AWholeSpanFromTheReading == closed = "silent" => now >= Max(heardAt, resumedAt) + Span
\* A judgement put off is for later, unless the transport has stored an old mark since: the
\* coordinator does not turn round.
AWaitEndsLater == ~soon
\* The system asks nothing once nobody waits for the answer.
QuestionsEnd == cp = "sleep" /\ Open => asking = dAsks

\* However often the broker is stopped, a wait that is due ends once the core has run for one
\* grace.
AStopGivesOneGrace == over <= GraceSpan

\* The broker being on time (Delays = 0). A client that could have written more is found
\* one Span after its last bytes, or after they were taken, and the step of a judgement
\* that met a turn.
WhoCouldWriteIsFound ==
    (Open /\ tx = "idle" /\ ~pending /\ ~shut /\ ~refused /\ ~(seen /\ Whole))
        => clock <= Max(cameAt, heardAt) + Max(Span, Answers) + 1
\* One that is gone, whatever its window: a question has its time after that.
AGoneClientIsFound ==
    (Open /\ tx = "idle" /\ Away /\ ~(seen /\ Whole))
        => clock <= Max(signAt, heardAt) + Max(Span, Answers) + Answers + 1
\* The first bound does not hold for a client that hangs behind a shut window.
EveryClientIsFound ==
    (Open /\ tx = "idle" /\ ~pending /\ ~(seen /\ Whole))
        => clock <= Max(cameAt, heardAt) + Max(Span, Answers) + 1

NoBlockedClientIsAskedWitness == ~(asking /\ pending /\ ~Away)
NoCutClientIsAskedWitness == ~(asking /\ pending /\ Away /\ awaySince < clock /\ Lives)
NoCloseBehindAShutWindowWitness == ~(closed = "silent" /\ shut)
NoReadWhileAskedWitness == ~(dAsks /\ ~unread)
NoRefusedClientIsSparedWitness ==
    ~(cp = "sleep" /\ dBasis = marks /\ refused /\ ~shut /\ pending /\ ~Away /\ Open)
NoEndAfterAWaitWitness == ~(closed = "end" /\ resumedAt # NONE)
NoCutWitness == closed # "cut"
NoSilentClientWithBytesThatWaitWitness == ~(closed = "silent" /\ sock # "none" /\ ~shut)

\* The clock has no end. Two states are the same if their instants are as long ago, or
\* so long ago that nothing depends on it any more, and if what is left of an earlier
\* judgement counts no more. The bounds for a broker on time look further back than the rule.
Ago(at, most) == IF at = NONE THEN NONE ELSE Min(clock - at, most)
Late == IF cp = "sleep" THEN 0 ELSE clock - now
\* A gap that ended before the client was heard counts no more.
GapView(g) ==
    <<g.left, g.left = 0 /\ g.out > Due, g.left = 0 /\ g.out > heardAt + Span,
      IF tx = "timed" THEN <<clock - g.at, clock - g.from, clock - g.out>> ELSE <<>>,
      IF Delays > 1 THEN <<Min(g.ran, GraceSpan), Min(g.calm, GraceSpan + 1),
                           Min(g.before, GraceSpan + 1), g.from < Due,
                           g.from < heardAt + Span>> ELSE <<>> >>
Cutting == LET those == IF Mutation = "OneTimeForEveryWait" THEN gaps ELSE Those
           IN [x \in 1..Len(those) |-> <<GapView(those[x]), those[x].at > heardAt>>]
\* The last bytes and the last sign of the client count only while something of it is not read.
Unsettled ==
    unread \/ sock # "none" \/ hand # "none" \/ got # "none" \/ cp # "sleep"
\* Once the connection is over, only what the properties say of its end counts.
View ==
    IF ~Open
    THEN <<closed, waits, soon, Lives, shut, sock # "none", resumedAt # NONE,
           WhoSpokeIsSpared, WhatIsWholeIsRead,
           AWholeSpanFromTheReading, AStopGivesOneGrace>>
    ELSE
    <<pending, ended, Ago(awaySince, Half), back,
      IF Keeps THEN Ago(wroteAt, KeepAlive) ELSE pending /\ wroteAt < clock,
      sock, shut, refused, asking,
      IF Unsettled THEN <<Ago(cameAt, Span + Late), Ago(signAt, Answers)>> ELSE <<>>,
      hand, unread, tx, got, fresh, reading,
      IF tx = "timed" THEN clock - stamp ELSE 0, seen, soon,
      delays, IF Delays > 1 THEN Min(clock - heardAt - held, Span) ELSE 0, over, Cutting,
      Ago(heardAt, Span + Late),
      IF resumedAt > heardAt THEN Ago(resumedAt, Span + Late) ELSE NONE,
      IF Delays = 0
      THEN <<Ago(Max(cameAt, heardAt), Max(Span, Answers) + 2),
             Ago(Max(signAt, heardAt), Max(Span, Answers) + Answers + 2)>>
      ELSE <<>>,
      IF cp = "sleep" THEN <<>>
      ELSE <<cp, clock - now, markSeen = marks, dBasis = markSeen, early, unreadSeen, waits>>,
      dAsks,
      IF dAsks THEN <<dBasis = marks, Max(dRecheck - clock, -Late)>>
      ELSE IF dBasis = marks \/ cp # "sleep"
      THEN <<dBasis = marks, Max(dRecheck - clock, -Late),
             Max(dFirst - clock, -Late - GraceSpan - 1)>>
      ELSE <<>> >>
=============================================================================
