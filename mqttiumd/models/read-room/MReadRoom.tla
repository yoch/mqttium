----------------------------- MODULE MReadRoom ------------------------------
(***************************************************************************)
(* Who reads next when the memory for the stored messages is short. One    *)
(* owner, a shard or the only core, reads the rows of its sessions from    *)
(* the store. The contents it has loaded, and those its reads may bring,   *)
(* stay within one part of the memory.                                     *)
(*                                                                         *)
(* A read takes its room before it leaves: what is loaded, what the other  *)
(* reads have taken and its own bound stay within the part. The store      *)
(* stops before the row that would pass the bound, and says what that row  *)
(* counts. The real size then replaces the room that was taken, and is     *)
(* never more: no page is refused, kept aside or cut once it is there. The *)
(* next read asks for what that row counts, or for the first bound if that *)
(* is more. If the first row alone passes the bound the page is empty and  *)
(* says so.                                                                *)
(*                                                                         *)
(* Who has no room waits in one line, in the order in which it began to,   *)
(* and nobody passes in front of it. A session keeps its rank until it     *)
(* gets a page with rows: after an empty one it goes back to its rank,     *)
(* which is not always the front, as two reads may be under way. A message *)
(* claimed with its admission takes room only if nobody waits; without     *)
(* room it gives its content up, and is read as the others are.            *)
(*                                                                         *)
(* A subscriber may take what is written and never acknowledge it, and any *)
(* number of them may. So the room must not wait for them:                 *)
(* - a content leaves the memory once it is written, not when it is        *)
(*   acknowledged. After a reconnection it is read again. The report of a  *)
(*   write costs a step, so it may be asked for only above a threshold,    *)
(*   half of the part: at most this much then waits for acknowledgements;  *)
(* - beside no more than the threshold there is room for any message. So   *)
(*   the only excess is one message that counts more than what is left.    *)
(*   With a threshold of 0 it is alone;                                    *)
(* - when the first in the line has no room, the contents that cannot be   *)
(*   written now are given up: their rows have no place in the window of   *)
(*   their client, or go behind a row whose content is not here;           *)
(* - a session whose window is full does not wait in the line. It does     *)
(*   when an acknowledgement opens the window.                             *)
(*                                                                         *)
(* A stored message may have to be sent at QoS 0. It needs no place in the *)
(* window, but waits behind what is before it, and so for the same         *)
(* acknowledgements: its content is given up as the others are.            *)
(*                                                                         *)
(* The line is not looked at all the time, only when something may have    *)
(* made room: a content or a room given back, a page that arrives, a       *)
(* connection that ends; and a session that enters an empty line.          *)
(*                                                                         *)
(* A client may also take its bytes for ever and never a whole message.    *)
(* While there is no room and nothing to give up, each client that has     *)
(* something to take has a time for it, from the moment it is seen to have *)
(* it. One that has taken nothing then is closed. One that took some, or   *)
(* all that it had, has its time again. If the line has waited as long and *)
(* no read was under way, those that took some are closed too, once each   *)
(* has had its time. The first in the line is tried again after each time. *)
(*                                                                         *)
(* A client that does not read while it sends takes nothing, for as long   *)
(* as its message is on its way, or as the broker leaves its socket unread *)
(* because it has no place for what comes. It has done nothing wrong. It   *)
(* is judged as one that took some: after those that are silent, but in    *)
(* the end it is closed too.                                               *)
(*                                                                         *)
(* The transport also reports the end of the answers to what a client      *)
(* publishes. The next answer waits for that report.                       *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Sessions,       \* a set of numbers
    Stored,         \* messages in the store when the clients come back; 0: all are here
    Messages,       \* most messages for them in all, these included
    Endless,        \* BOOLEAN: most at the same time, and as many as they like in all
    Weights,        \* what a message at QoS 1 may count
    WeightsOfQos0,  \* what a stored message to send at QoS 0 may count, {} without any
    Limit,          \* the part of the memory
    Threshold,      \* what may be loaded without a report of the writes: 0, or half of it
    Bound,          \* the first bound of a read
    Wide,           \* what a client may have to take while nobody waits and the part stays within
                    \* the threshold; Bound: no more than at any other time
    InTime,         \* TRUE: every client takes a whole message in the time that it has
    Window,         \* most messages written to a client and not acknowledged
    AllowClaims,    \* BOOLEAN: a message may be claimed with its admission
    Leaves,         \* how many connections end; Always: those of the clients that are not slow end
                    \* as often as they like
    Slow,           \* sessions whose client may take bytes for ever and never a whole message
    Senders,        \* those of them whose client does not read while it sends
    Operations,     \* TRUE: a message is claimed in the store before the transport gets it
    Replies,        \* most answers to its own messages that a client waits for at once
    Mutation        \* "none", or the one rule left out

Mutations == {
    "none",
    "room-after-the-read",
    "empty-page-goes-behind",
    "empty-page-goes-first",
    "same-bound-again",
    "any-room-is-enough",
    "the-longest-only-alone",
    "claim-passes-the-line",
    "a-claim-forgets-the-bound",
    "dropped-answer-keeps-the-room",
    "content-leaves-at-the-acknowledgement",
    "waiting-content-stays",
    "content-behind-a-gap-stays",
    "qos0-content-stays",
    "full-window-stays-in-line",
    "opened-window-asks-nothing",
    "written-content-wakes-nobody",
    "page-wakes-nobody",
    "end-of-connection-wakes-nobody",
    "room-returns-with-the-connection",
    "an-ended-read-ends-the-next-one",
    "an-ended-read-keeps-its-place",
    "one-that-left-stays-in-the-line",
    "only-the-first-look-sees-them",
    "a-time-starts-again-while-nobody-reads",
    "a-time-stays-for-the-next-content",
    "the-others-are-not-awaited",
    "each-first-reader-starts-the-time-again",
    "one-left-unread-is-silent",
    "one-that-sends-is-silent",
    "a-stop-counts-only-at-the-end",
    "one-left-unread-is-spared",
    "a-reply-is-taken-for-a-message",
    "a-page-keeps-what-cannot-be-sent",
    "an-end-keeps-what-cannot-be-sent",
    "an-operation-keeps-what-cannot-be-sent",
    "a-refused-claim-waits-as-a-read",
    "no-bound-for-a-client",
    "the-bound-counts-what-cannot-be-sent",
    "the-bound-forgets-what-waits-for-the-window",
    "beyond-the-half",
    "beyond-half-of-the-rest",
    "a-read-is-not-cut-to-the-half",
    "beyond-the-bound-before-those-that-wait",
    "a-bound-that-moved-wakes-nobody",
    "reads-take-rows-of-the-table"
}

ASSUME Senders \subseteq Slow

VARIABLES
    rows,           \* [Sessions -> its rows in order: [q: the QoS, 0 or 1; w: what it
                    \* counts; in: where its content is, "memory", or in the "store" only]]
    published,      \* messages so far
    written,        \* [Sessions -> how many rows, the first ones, wait for their
                    \* acknowledgement only: they are at QoS 1]
    after,          \* [Sessions -> its next read starts after so many rows]
    state,          \* [Sessions -> "idle", "line", "asked" or "answered"]
    line,           \* those that wait for room, the next one first
    rank,           \* those that wait for a row, in the order in which they began to
    want,           \* [Sessions -> the bound of its next read]
    taken,          \* [Sessions -> the room of its read under way, or 0]
    page,           \* [Sessions -> the answer: how many rows of it are left, what the next
                    \* one counts, and whether it was empty]
    again,          \* [Sessions -> a content was given up during the read under way: the
                    \* next one starts after so many rows; Messages if none was]
    connected,      \* [Sessions -> BOOLEAN]
    old,            \* [Sessions -> the rooms of its reads whose connection has ended]
    noted,          \* [Sessions -> how many messages, the next ones, its client had to take when
                    \* its time began; 0 without a time]
    over,           \* [Sessions -> BOOLEAN: this time is over]
    took,           \* [Sessions -> BOOLEAN: the client took something since it began]
    stopped,        \* [Sessions -> BOOLEAN: the broker leaves its socket unread]
    sends,          \* [Sessions -> what the broker knows of a send of its own in this time:
                    \* "no" one, "bytes" of one, or it was left "unread" at some moment]
    unserved,       \* BOOLEAN: somebody has waited as long as such a time, and no read was under
                    \* way in all of it
    given,          \* [Sessions -> the transport has the rows up to this one]
    op,             \* [Sessions -> the row whose claim is under way in the store, 0 without
                    \* one, and whether its connection is still the same]
    left,           \* connections ended
    replies,        \* [Sessions -> how many answers to its messages the client waits for: the
                    \* transport has the first one, the others wait for its report]
    reporting,      \* [Sessions -> BOOLEAN: this report is to come]
    look,           \* BOOLEAN: the first in the line is to be tried
    overtaken,      \* history: one took room before another that had waited longer
    empty           \* [Sessions -> history: empty pages, one after the other]

lineVars == <<state, line, rank, want>>
readVars == <<taken, page, again, old>>
sessionVars == <<connected, left, given, op>>
replyVars == <<replies, reporting>>
timeVars == <<noted, over, took, stopped, sends>>
noteVars == <<timeVars, unserved>>
vars == <<rows, published, written, after, lineVars, readVars, sessionVars, noteVars, replyVars,
          look, overtaken, empty>>

NoOp == [at |-> 0, now |-> FALSE]
\* The turn of the session was taken for that of a read: it has none before it is the first.
Lost == [at |-> 0, now |-> TRUE]
Always == 9
NoPage == [rows |-> 0, next |-> 0, none |-> FALSE]

RECURSIVE Total(_, _)
Total(f, S) == IF S = {} THEN 0 ELSE LET s == CHOOSE x \in S : TRUE IN f[s] + Total(f, S \ {s})
Kinds == ({1} \X Weights) \cup ({0} \X WeightsOfQos0)
Row(k, in) == [q |-> k[1], w |-> k[2], in |-> in]
Rows == UNION {[1..n -> {Row(k, "store") : k \in Kinds}] : n \in 0..Stored}
Backlogs == {r \in [Sessions -> Rows] : Total([s \in Sessions |-> Len(r[s])], Sessions) = Stored}

Init ==
    /\ Mutation \in Mutations
    /\ rows \in Backlogs /\ published = Stored
    /\ written = [s \in Sessions |-> 0] /\ after = [s \in Sessions |-> 0]
    /\ state = [s \in Sessions |-> "idle"] /\ line = <<>> /\ rank = <<>>
    /\ want = [s \in Sessions |-> Bound] /\ taken = [s \in Sessions |-> 0]
    /\ page = [s \in Sessions |-> NoPage]
    /\ again = [s \in Sessions |-> Messages] /\ old = [s \in Sessions |-> <<>>]
    /\ connected = [s \in Sessions |-> Stored = 0] /\ left = 0
    /\ noted = [s \in Sessions |-> 0] /\ given = [s \in Sessions |-> 0]
    /\ over = [s \in Sessions |-> FALSE] /\ took = [s \in Sessions |-> FALSE]
    /\ stopped = [s \in Sessions |-> FALSE] /\ sends = [s \in Sessions |-> "no"]
    /\ unserved = FALSE
    /\ replies = [s \in Sessions |-> 0] /\ reporting = [s \in Sessions |-> FALSE]
    /\ op = [s \in Sessions |-> NoOp]
    /\ look = FALSE /\ overtaken = FALSE /\ empty = [s \in Sessions |-> 0]

RECURSIVE Sum(_)
Sum(q) == IF q = <<>> THEN 0 ELSE Head(q) + Sum(Tail(q))
Loaded(q) == Sum([i \in 1..Len(q) |-> IF q[i].in = "memory" THEN q[i].w ELSE 0])
AllLoaded == Total([s \in Sessions |-> Loaded(rows[s])], Sessions)
Ended == Total([s \in Sessions |-> Sum(old[s])], Sessions)
Used == AllLoaded + Total(taken, Sessions) + Ended
Fits(w) ==
    LET used == Used - (IF Mutation = "room-returns-with-the-connection" THEN Ended ELSE 0)
    IN \/ used + w <= Limit
       \/ used <= (IF Mutation = "the-longest-only-alone" THEN 0 ELSE Threshold)
       \/ Mutation = "any-room-is-enough" /\ used < Limit
Min(a, b) == IF a < b THEN a ELSE b

Without(q, s) == SelectSeq(q, LAMBDA x : x # s)
\* Of two that wait, s began to first.
First(r, s, t) == \E i, j \in 1..Len(r) : i < j /\ r[i] = s /\ r[j] = t
\* The session goes back to its rank in the line.
AtItsRank(q, s) ==
    SelectSeq(q, LAMBDA x : First(rank, x, s)) \o <<s>>
        \o SelectSeq(q, LAMBDA x : ~First(rank, x, s))

Reads(s) == state[s] \in {"asked", "answered"}

\* The session has something to wait for: a row to read while its window is open.
ToRead(q, n) == \E i \in (n + 1)..Len(q) : q[i].in = "store"
\* The transport has the messages that nothing holds back: their contents are here, up to the
\* first that is not, and they have a place in the window.
Full(q, i) == q[i].q = 1 /\ Cardinality({j \in 1..i : q[j].q = 1}) > Window
With(q, n) ==
    {i \in (n + 1)..Len(q) : \A j \in (n + 1)..i : q[j].in = "memory" /\ ~Full(q, j)}
\* What it has or gets without another read: the contents that are here one behind the other,
\* those that wait for a place in the window too, as acknowledgements may open it at any time.
InARow(q, n) == {i \in (n + 1)..Len(q) : \A j \in (n + 1)..i : q[j].in = "memory"}
Unwritten(q, n) ==
    LET S == CASE Mutation = "the-bound-counts-what-cannot-be-sent" ->
                      {i \in (n + 1)..Len(q) : q[i].in = "memory"}
               [] Mutation = "the-bound-forgets-what-waits-for-the-window" -> With(q, n)
               [] OTHER -> InARow(q, n)
    IN Total([i \in S |-> q[i].w], S)
Waits(q, n) ==
    /\ ToRead(q, n)
    /\ n < Window \/ Mutation = "full-window-stays-in-line"
    /\ Unwritten(q, n) < Bound \/ Mutation = "no-bound-for-a-client"

\* Beyond its first bound a client is read for, or given the content of a claim, only while
\* nobody waits, and only within the threshold: there is room for any message beside it. So
\* what it has more makes nobody wait.
Has(s) == Unwritten(rows[s], written[s])
Beyond(s, w) ==
    /\ Wide > Bound
    /\ \A i \in 1..Len(line) :
          line[i] = s \/ Mutation = "beyond-the-bound-before-those-that-wait"
    /\ CASE Mutation = "beyond-the-half" -> Used + w <= Limit
         [] Mutation = "beyond-half-of-the-rest" -> Has(s) + w <= Limit - Used
         [] Mutation = "a-read-is-not-cut-to-the-half" -> Used + want[s] <= Threshold
         [] OTHER -> Used + w <= Threshold

\* The rows of a session whose contents are not its own to give up: the transport has them,
\* or their claim is under way.
Held(s) == 1..given[s] \cup {op[s].at}

\* What a session that has the rows q, n of them written, cannot send now: no place in the
\* window, or behind a row whose content is not here, or no connection. All but `held'.
\* The code before this rule passed over the rows at QoS 0.
Seen(q, i) == q[i].q = 1 \/ Mutation # "qos0-content-stays"
CannotBeWritten(q, n, on, held) ==
    {i \in ((n + 1)..Len(q)) \ held :
        /\ Seen(q, i) /\ q[i].in = "memory"
        /\ \/ ~on
           \/ \E j \in (n + 1)..i : Full(q, j)
           \/ /\ Mutation # "content-behind-a-gap-stays"
              /\ \E j \in (n + 1)..(i - 1) : Seen(q, j) /\ q[j].in = "store"}
Emptied(q, S) == [i \in 1..Len(q) |-> IF i \in S THEN [q[i] EXCEPT !.in = "store"] ELSE q[i]]
Before(S) == IF S = {} THEN Messages ELSE (CHOOSE x \in S : \A y \in S : x <= y) - 1

\* An idle session with the rows q, n of them written, goes to the end of the line if it
\* has something to wait for; one in the line that has not leaves it.
\* With a second bound a session may be idle after an empty page: the bound of its next read
\* stays what the row left out needs.
Settle(s, q, n, on) ==
    LET waits == on /\ Waits(q, n)
    IN CASE state[s] = "idle" /\ waits ->
                /\ state' = [state EXCEPT ![s] = "line"]
                /\ line' = Append(line, s) /\ rank' = Append(rank, s)
                /\ want' = IF Wide > Bound THEN want ELSE [want EXCEPT ![s] = Bound]
         [] state[s] = "line" /\ ~waits ->
                /\ state' = [state EXCEPT ![s] = "idle"]
                /\ line' = Without(line, s) /\ rank' = Without(rank, s)
                /\ UNCHANGED want
         [] OTHER -> UNCHANGED lineVars

\* An action that changes the line, and is not a read that leaves.
StillUnserved ==
    unserved' = /\ unserved /\ line' # <<>>
                /\ \/ Mutation # "each-first-reader-starts-the-time-again"
                   \/ Head(line') = Head(line)

-----------------------------------------------------------------------------
\* A message is stored for a session.
Publish(s, k) ==
    /\ published < Messages
    /\ published' = published + 1
    /\ rows' = [rows EXCEPT ![s] = Append(@, Row(k, "store"))]
    /\ Settle(s, rows'[s], written[s], connected[s])
    /\ StillUnserved
    /\ UNCHANGED <<timeVars, replyVars, written, after, readVars, sessionVars, overtaken, empty>>
    /\ look' = (look \/ line = <<>>)

\* A message is claimed with its admission, for a session that has nothing to read and a
\* place in its window. Its content is here, and takes room if nobody waits for some and its
\* client does not hold one bound already.
CanClaim(s) ==
    /\ AllowClaims /\ published < Messages
    /\ connected[s] /\ state[s] = "idle"
    /\ ~ToRead(rows[s], written[s]) /\ Len(rows[s]) < Window
    /\ published' = published + 1
HasRoom(s, w) ==
    \/ /\ Fits(w) /\ (line = <<>> \/ Mutation = "claim-passes-the-line")
       /\ Unwritten(rows[s], written[s]) < Bound \/ Mutation = "a-claim-forgets-the-bound"
    \/ Beyond(s, w) /\ Has(s) >= Bound /\ Has(s) < Wide
Claim(s, w) ==
    /\ CanClaim(s) /\ HasRoom(s, w)
    /\ rows' = [rows EXCEPT ![s] = Append(@, Row(<<1, w>>, "memory"))]
    /\ after' = [after EXCEPT ![s] = Len(rows'[s])]
    /\ overtaken' = (overtaken \/ line # <<>>)
    /\ UNCHANGED <<noteVars, replyVars, written, lineVars, readVars, sessionVars, look, empty>>

\* Without room it gives its content up, and its session reads it as any other.
ClaimWithoutRoom(s, w) ==
    /\ CanClaim(s) /\ ~HasRoom(s, w)
    /\ rows' = [rows EXCEPT ![s] = Append(@, Row(<<1, w>>, "store"))]
    /\ Settle(s, rows'[s], written[s], TRUE)
    /\ StillUnserved
    /\ UNCHANGED <<timeVars, replyVars, written, after, readVars, sessionVars, overtaken, empty>>
    /\ look' = (look \/ line = <<>>)

\* A read may bring rows that the owner does not know. The table of the rows has a margin
\* for the reads under way. Without it the rows of the store alone may fill it.
RowsAreFree ==
    Mutation = "reads-take-rows-of-the-table" =>
        Total([s \in Sessions |-> Len(rows[s]) + (IF taken[s] # 0 THEN 1 ELSE 0)], Sessions)
            < Messages

\* What the transport has for a client.
Given(s) ==
    CASE ~connected[s] -> {}
      [] Operations -> (written[s] + 1)..given[s]
      [] OTHER -> With(rows[s], written[s])
Weight(s, S) == Total([i \in S |-> rows[s][i].w], S)

\* The first in the line has been refused, and waits.
Waiting == line # <<>> /\ ~look
\* It is tried again when it has room, and another one is when it becomes the first. The last
\* part of each action that may bring this about.
LookAgain ==
    look' = \/ look
            \/ /\ line' # <<>>
               /\ line = <<>> \/ Head(line') # Head(line) \/ Fits(want[Head(line)])'

\* A time that began before the first in the line began to wait is over before that one has
\* waited as long, and begins again. So with InTime each client takes a whole message after it.
TimesBeginAgain ==
    IF ~InTime THEN UNCHANGED timeVars
    ELSE /\ noted' = [s \in Sessions |-> 0] /\ over' = [s \in Sessions |-> FALSE]
         /\ took' = [s \in Sessions |-> FALSE] /\ sends' = [s \in Sessions |-> "no"]
         /\ UNCHANGED stopped

\* The first in the line has room: its read leaves. If nobody else waits it may ask for more.
TakeRoom ==
    /\ look /\ line # <<>>
    /\ LET s == Head(line)
           late == Mutation = "room-after-the-read"
       IN /\ (Fits(want[s]) \/ late) /\ RowsAreFree
          /\ overtaken' = (overtaken \/ \E i \in 1..Len(line) : First(rank, line[i], s))
          /\ state' = [state EXCEPT ![s] = "asked"] /\ line' = Tail(line)
          /\ \E w \in want[s]..(IF Wide > want[s] THEN Wide ELSE want[s]) :
                /\ w = want[s] \/ Beyond(s, w)
                /\ taken' = [taken EXCEPT ![s] = IF late THEN 0 ELSE w]
                /\ want' = [want EXCEPT ![s] = w]
    /\ unserved' = FALSE /\ TimesBeginAgain
    /\ UNCHANGED <<replyVars, rows, published, written, after, rank, page, again, old, sessionVars,
                   look, empty>>

\* One that has its first bound to take is read for all the same. It takes its rank as if it
\* had waited. No fairness: another one may always come first, and the end of its next write
\* looks again.
ReadMore(s) ==
    /\ connected[s] /\ state[s] = "idle" /\ written[s] < Window /\ ToRead(rows[s], written[s])
    /\ Has(s) >= Bound /\ Has(s) < Wide
    /\ \E w \in want[s]..Wide :
          /\ Beyond(s, w)
          /\ taken' = [taken EXCEPT ![s] = w] /\ want' = [want EXCEPT ![s] = w]
    /\ state' = [state EXCEPT ![s] = "asked"] /\ rank' = Append(rank, s)
    /\ overtaken' = (overtaken \/ line # <<>>) /\ unserved' = FALSE
    /\ TimesBeginAgain
    /\ UNCHANGED <<replyVars, rows, published, written, after, line, page, again, old, sessionVars,
                   look, empty>>

\* The store answers with the rows that the bound allows, and with what the next one
\* counts. It does not know which of them the owner has already.
Counts(q, from, n) == Sum([i \in 1..n |-> q[from + i].w])
Read(s) ==
    /\ state[s] = "asked"
    /\ state' = [state EXCEPT ![s] = "answered"]
    /\ LET q == rows[s]
           rest == Len(q) - after[s]
           may == {n \in 0..rest : Counts(q, after[s], n) <= want[s]}
           n == CHOOSE x \in may : \A y \in may : y <= x
       IN page' = [page EXCEPT ![s] =
                    [rows |-> n, next |-> IF n = rest THEN 0 ELSE q[after[s] + n + 1].w,
                     none |-> n = 0 /\ rest # 0]]
    /\ UNCHANGED <<noteVars, replyVars, rows, published, written, after, line, rank, want, taken,
                   again, old, sessionVars, look, overtaken, empty>>

\* The page arrives. What it brings replaces the room of the read: a row that is written,
\* or whose content is here, brings nothing.
Apply(s) ==
    /\ state[s] = "answered"
    /\ LET from == after[s]
           to == from + page[s].rows
           none == page[s].none
           here == [i \in 1..Len(rows[s]) |->
                    IF i > from /\ i <= to /\ i > written[s] /\ rows[s][i].in = "store"
                    THEN [rows[s][i] EXCEPT !.in = "memory"] ELSE rows[s][i]]
           no == IF Waiting /\ Mutation # "a-page-keeps-what-cannot-be-sent"
                 THEN CannotBeWritten(here, written[s], TRUE, Held(s)) ELSE {}
           q == Emptied(here, no)
           waits == Waits(q, written[s])
       IN /\ rows' = [rows EXCEPT ![s] = q]
          /\ after' = [after EXCEPT ![s] = Min(Min(to, again[s]), Before(no))]
          /\ want' = [want EXCEPT ![s] = IF page[s].next > Bound /\ Mutation # "same-bound-again"
                                         THEN page[s].next ELSE Bound]
          /\ state' = [state EXCEPT ![s] = IF waits THEN "line" ELSE "idle"]
          /\ line' = CASE ~waits -> line
                       [] none /\ Mutation = "empty-page-goes-first" -> <<s>> \o line
                       [] none /\ Mutation # "empty-page-goes-behind" -> AtItsRank(line, s)
                       [] OTHER -> Append(line, s)
          /\ rank' = IF ~waits THEN Without(rank, s)
                     ELSE IF none THEN rank ELSE Append(Without(rank, s), s)
          /\ empty' = [empty EXCEPT ![s] = IF none THEN @ + 1 ELSE 0]
    /\ taken' = [taken EXCEPT ![s] = 0] /\ page' = [page EXCEPT ![s] = NoPage]
    /\ again' = [again EXCEPT ![s] = Messages]
    /\ StillUnserved
    /\ UNCHANGED <<timeVars, replyVars, published, written, old, sessionVars, overtaken>>
    /\ IF Mutation = "page-wakes-nobody" THEN look' = (look \/ line = <<>>)
       ELSE LookAgain

\* A row leaves the queue. The places of the read under way, and of the next one, follow.
Remove(s, i) ==
    /\ rows' = [rows EXCEPT ![s] = SubSeq(@, 1, i - 1) \o SubSeq(@, i + 1, Len(@))]
    /\ after' = [after EXCEPT ![s] = IF @ >= i THEN @ - 1 ELSE @]
    /\ again' = [again EXCEPT ![s] = IF @ # Messages /\ @ >= i THEN @ - 1 ELSE @]
    /\ page' = IF after[s] < i /\ i <= after[s] + page[s].rows
               THEN [page EXCEPT ![s].rows = @ - 1] ELSE page
    /\ published' = IF Endless THEN published - 1 ELSE published
    /\ given' = [given EXCEPT ![s] = IF @ >= i THEN @ - 1 ELSE @]
    /\ op' = [op EXCEPT ![s].at = IF @ > i THEN @ - 1 ELSE @]
    /\ empty' = [empty EXCEPT ![s] = 0]

\* The transport has taken the last byte of the next message, which has a place in the
\* window at QoS 1 and needs none at QoS 0. Its content leaves the memory, unless it is at
\* QoS 1 and the report of the write was not asked for. If this fills the window the
\* session leaves the line.
CanWrite(s) ==
    /\ connected[s] /\ written[s] < Len(rows[s]) /\ (Operations => written[s] < given[s])
    /\ LET m == rows[s][written[s] + 1] IN m.in = "memory" /\ (m.q = 0 \/ written[s] < Window)
Write(s) ==
    /\ CanWrite(s) /\ ~stopped[s]
    /\ LET i == written[s] + 1
           stays == /\ rows[s][i].q = 1
                    /\ \/ AllLoaded + rows[s][i].w <= Threshold
                       \/ Mutation = "content-leaves-at-the-acknowledgement"
       IN /\ IF rows[s][i].q = 0
             THEN Remove(s, i) /\ UNCHANGED written
             ELSE /\ written' = [written EXCEPT ![s] = i]
                  /\ rows' = [rows EXCEPT ![s][i].in = IF stays THEN @ ELSE "store"]
                  /\ UNCHANGED <<published, after, again, page, empty, given, op>>
          /\ noted' = [noted EXCEPT ![s] = IF @ = 0 THEN 0 ELSE @ - 1]
          /\ over' = [over EXCEPT ![s] =
                        @ /\ (noted[s] > 1 \/ Mutation = "a-time-stays-for-the-next-content")]
          /\ took' = [took EXCEPT ![s] = noted[s] > 1]
          /\ sends' = [sends EXCEPT ![s] = IF noted[s] > 1 THEN @ ELSE "no"]
          /\ IF /\ Mutation = "a-bound-that-moved-wakes-nobody" /\ state[s] = "idle"
                /\ Has(s) < Wide
             THEN UNCHANGED lineVars ELSE Settle(s, rows'[s], written'[s], TRUE)
    /\ StillUnserved
    /\ UNCHANGED <<stopped, replyVars, taken, old, connected, left, overtaken>>
    /\ IF Mutation = "written-content-wakes-nobody" THEN UNCHANGED look ELSE LookAgain

\* An acknowledgement, which opens the window. No fairness: it may never come.
Acknowledge(s) ==
    /\ connected[s] /\ written[s] > 0 /\ ~stopped[s]
    /\ Remove(s, 1) /\ written' = [written EXCEPT ![s] = @ - 1]
    /\ IF Mutation = "opened-window-asks-nothing" THEN UNCHANGED lineVars
       ELSE Settle(s, rows'[s], written'[s], TRUE)
    /\ StillUnserved
    /\ UNCHANGED <<timeVars, replyVars, taken, old, connected, left, overtaken>>
    /\ LookAgain

\* The claim of the next message leaves for the store.
CanAsk(s) ==
    /\ Operations /\ connected[s] /\ op[s].at = 0
    /\ op[s] = Lost /\ state[s] = "line" => Head(line) = s
    /\ given[s] + 1 \in With(rows[s], written[s])
Ask(s) ==
    /\ CanAsk(s) /\ op' = [op EXCEPT ![s] = [at |-> given[s] + 1, now |-> TRUE]]
    /\ UNCHANGED <<noteVars, replyVars, rows, published, written, after, lineVars, readVars,
                   connected, left, given, look, overtaken, empty>>

\* The claim finds no place for its answer. This is not the room of the messages: the session
\* tries again, and does not wait behind the reads with what they lack.
Refuse(s) ==
    /\ CanAsk(s)
    /\ IF Mutation = "a-refused-claim-waits-as-a-read" /\ state[s] = "idle"
       THEN /\ op' = [op EXCEPT ![s] = Lost] /\ state' = [state EXCEPT ![s] = "line"]
            /\ line' = Append(line, s) /\ rank' = Append(rank, s)
            /\ want' = [want EXCEPT ![s] = Bound]
            /\ StillUnserved /\ look' = (look \/ line = <<>>)
            /\ UNCHANGED <<timeVars, replyVars, rows, published, written, after, readVars,
                           connected, left, given, overtaken, empty>>
       ELSE UNCHANGED vars
\* The answer: the message goes to the transport, or waits again, which it always does when
\* the connection has ended. Its content then follows the others.
Answer(s) ==
    /\ op[s].at # 0 /\ op' = [op EXCEPT ![s] = NoOp]
    /\ \/ op[s].now /\ given' = [given EXCEPT ![s] = op[s].at] /\ UNCHANGED <<rows, after, again>>
       \/ /\ UNCHANGED given
          /\ LET no == CASE Mutation = "an-operation-keeps-what-cannot-be-sent" -> {}
                         [] OTHER -> (IF op[s].now THEN {} ELSE {op[s].at}) \cup
                                (IF Waiting
                                 THEN CannotBeWritten(rows[s], written[s], connected[s],
                                                      1..given[s])
                                 ELSE {})
             IN /\ rows' = [rows EXCEPT ![s] = Emptied(@, no)]
                /\ IF Reads(s)
                   THEN again' = [again EXCEPT ![s] = Min(@, Before(no))] /\ UNCHANGED after
                   ELSE after' = [after EXCEPT ![s] = Min(@, Before(no))] /\ UNCHANGED again
    /\ Settle(s, rows'[s], written[s], connected[s])
    /\ StillUnserved
    /\ UNCHANGED <<timeVars, replyVars, published, written, taken, page, old, connected, left,
                   overtaken, empty>>
    /\ LookAgain

\* The first in the line has no room: every session gives up what it cannot send now. While
\* that one waits, a session gives it up at once when it appears: when a page comes, and when
\* a connection ends. The rows are read again, from the first of them.
Unsendable(s) == CannotBeWritten(rows[s], written[s], connected[s], Held(s))
Refused == look /\ line # <<>> /\ ~(Fits(want[Head(line)]) /\ RowsAreFree)
GiveUp(s) ==
    /\ Refused /\ Mutation # "waiting-content-stays" /\ Unsendable(s) # {}
    /\ rows' = [rows EXCEPT ![s] = Emptied(@, Unsendable(s))]
    /\ IF Reads(s)
       THEN again' = [again EXCEPT ![s] = Min(@, Before(Unsendable(s)))] /\ UNCHANGED after
       ELSE after' = [after EXCEPT ![s] = Min(@, Before(Unsendable(s)))] /\ UNCHANGED again
    /\ Settle(s, rows'[s], written[s], connected[s])
    /\ StillUnserved
    /\ UNCHANGED <<timeVars, replyVars, published, written, taken, page, old, sessionVars, look,
                   overtaken, empty>>

\* What cannot be sent has been given up.
NothingToGiveUp ==
    Mutation = "waiting-content-stays" \/ \A s \in Sessions : Unsendable(s) = {}
Stopped == Refused /\ NothingToGiveUp

\* The client took and sent nothing since its time began, though the broker read its socket in all
\* of it. Otherwise it may be one that does not read before its send returns: it is not silent,
\* and is asked after those that are.
Silent(s) ==
    /\ ~took[s]
    /\ CASE Mutation = "one-left-unread-is-silent" -> sends[s] # "bytes"
         [] Mutation = "one-that-sends-is-silent" -> sends[s] # "unread"
         [] Mutation = "a-stop-counts-only-at-the-end" -> sends[s] # "bytes" /\ ~stopped[s]
         [] OTHER -> sends[s] = "no"

\* The time of a client begins when it is seen to have something to take: while there is no
\* room, all of them are looked at again and again. It begins again when all that the client
\* had then has left, and once it is over if the client took something: but not if the line
\* has waited as long. The same if it sent something, or was left unread at some moment of it.
Lacks == line # <<>> /\ ~(Fits(want[Head(line)]) /\ RowsAreFree)
Begin(s) ==
    /\ Lacks /\ Slow # {} /\ Given(s) # {}
    /\ \/ noted[s] = 0 /\ (Mutation = "only-the-first-look-sees-them" => look)
       \/ /\ over[s] /\ ~Silent(s)
          /\ \/ ~unserved
             \/ Mutation = "a-time-starts-again-while-nobody-reads"
             \/ Mutation = "one-left-unread-is-spared" /\ sends[s] = "unread"
    /\ noted' = [noted EXCEPT ![s] = Cardinality(Given(s))]
    /\ over' = [over EXCEPT ![s] = @ /\ Mutation = "a-time-stays-for-the-next-content"]
    /\ took' = [took EXCEPT ![s] = FALSE]
    /\ sends' = [sends EXCEPT ![s] = IF stopped[s] THEN "unread" ELSE "no"]
    /\ UNCHANGED <<stopped, unserved, rows, published, written, after, lineVars, readVars,
                   sessionVars, replyVars, look, overtaken, empty>>

\* A client takes some of a message. No fairness: it may never do it.
Take(s) ==
    /\ ~InTime /\ noted[s] > 0 /\ ~took[s] /\ ~stopped[s] /\ took' = [took EXCEPT ![s] = TRUE]
    /\ UNCHANGED <<noted, over, stopped, sends, unserved, rows, published, written, after,
                   lineVars, readVars, sessionVars, replyVars, look, overtaken, empty>>

\* A client is in the middle of a send, and reads nothing before it returns. Some of what it
\* sends comes, or the broker leaves its socket unread because it has no place for it. No
\* fairness: the client may send for ever, and the broker may stop and go on for ever.
Send(s) ==
    /\ s \in Senders /\ noted[s] > 0 /\ sends[s] = "no" /\ sends' = [sends EXCEPT ![s] = "bytes"]
    /\ UNCHANGED <<noted, over, took, stopped, unserved, rows, published, written, after, lineVars,
                   readVars, sessionVars, replyVars, look, overtaken, empty>>
Stop(s) ==
    /\ s \in Senders /\ connected[s] /\ ~stopped[s]
    /\ stopped' = [stopped EXCEPT ![s] = TRUE]
    /\ sends' = [sends EXCEPT ![s] = IF noted[s] > 0 /\ @ = "no" THEN "unread" ELSE @]
    /\ UNCHANGED <<noted, over, took, unserved, rows, published, written, after, lineVars,
                   readVars, sessionVars, replyVars, look, overtaken, empty>>
Resume(s) ==
    /\ stopped[s] /\ stopped' = [stopped EXCEPT ![s] = FALSE]
    /\ UNCHANGED <<noted, over, took, sends, unserved, rows, published, written, after, lineVars,
                   readVars, sessionVars, replyVars, look, overtaken, empty>>

\* The time of a client is over. This may come at any moment after the beginning; with InTime,
\* once the client has taken a whole message.
Over(s) ==
    /\ noted[s] > 0 /\ ~over[s] /\ (InTime => took[s]) /\ over' = [over EXCEPT ![s] = TRUE]
    /\ UNCHANGED <<noted, took, stopped, sends, unserved, rows, published, written, after,
                   lineVars, readVars, sessionVars, replyVars, look, overtaken, empty>>

\* Somebody has waited as long, whoever was the first, and no read was under way.
Unserved ==
    /\ Slow # {} /\ line # <<>> /\ ~unserved /\ \A s \in Sessions : ~Reads(s) /\ old[s] = <<>>
    /\ unserved' = TRUE
    /\ UNCHANGED <<timeVars, rows, published, written, after, lineVars, readVars, sessionVars,
                   replyVars, look, overtaken, empty>>

\* Who is closed while there is no room: one whose time is over and that is silent. If there is
\* none, and the line has waited as long, one that is not, once each of the others has had its
\* time.
Late(s) ==
    \/ over[s] /\ Silent(s)
    \/ /\ over[s] /\ unserved /\ ~(Mutation = "one-left-unread-is-spared" /\ sends[s] = "unread")
       /\ \/ \A t \in Sessions : Given(t) # {} => over[t] /\ ~Silent(t)
          \/ Mutation = "the-others-are-not-awaited"

\* The line waits for the next event. With no slow client every write ends soon, and
\* the times are left out.
Wait ==
    /\ Stopped
    /\ look' = FALSE
    /\ UNCHANGED <<rows, published, written, after, lineVars, readVars, sessionVars, noteVars,
                   replyVars, overtaken, empty>>

\* The connection ends, and the contents that it had loaded go with it, but the one whose
\* claim is under way. What was written and not acknowledged is to be sent again. A read under
\* way ends too, and gives its room back when its page comes.
End(s) ==
    /\ connected' = [connected EXCEPT ![s] = FALSE]
    /\ noted' = [noted EXCEPT ![s] = 0] /\ over' = [over EXCEPT ![s] = FALSE]
    /\ took' = [took EXCEPT ![s] = FALSE] /\ given' = [given EXCEPT ![s] = 0]
    /\ stopped' = [stopped EXCEPT ![s] = FALSE] /\ sends' = [sends EXCEPT ![s] = "no"]
    /\ replies' = [replies EXCEPT ![s] = 0] /\ reporting' = [reporting EXCEPT ![s] = FALSE]
    /\ op' = [op EXCEPT ![s].now = FALSE]
    /\ written' = [written EXCEPT ![s] = 0] /\ after' = [after EXCEPT ![s] = 0]
    /\ old' = [old EXCEPT ![s] = IF Reads(s) THEN Append(@, taken[s]) ELSE @]
    /\ taken' = [taken EXCEPT ![s] = 0] /\ page' = [page EXCEPT ![s] = NoPage]
    /\ again' = [again EXCEPT ![s] = Messages] /\ empty' = [empty EXCEPT ![s] = 0]
    /\ state' = [state EXCEPT ![s] = "idle"] /\ want' = [want EXCEPT ![s] = Bound]
    /\ line' = IF Mutation = "one-that-left-stays-in-the-line" THEN line ELSE Without(line, s)
    /\ rank' = IF Mutation = "an-ended-read-keeps-its-place" /\ page[s].none
               THEN rank ELSE Without(rank, s)
    /\ rows' = [rows EXCEPT ![s] =
                   IF Mutation = "an-end-keeps-what-cannot-be-sent" THEN @
                   ELSE Emptied(@, CannotBeWritten(@, 0, FALSE, {op[s].at}))]
    /\ StillUnserved
    /\ UNCHANGED <<published, overtaken>>
    /\ IF Mutation = "end-of-connection-wakes-nobody" THEN UNCHANGED look ELSE LookAgain
Leave(s) ==
    /\ connected[s] /\ End(s)
    /\ IF Leaves = Always THEN s \notin Slow /\ UNCHANGED left
       ELSE left < Leaves /\ left' = left + 1

\* There is no room, and nothing to give up: the connection of one of those is closed. The
\* model does not count bytes: "nothing" is less than a small number of them, and of those that
\* took some, any may be the one that took least. MWriteAttempt has the request, the last
\* attempt to write to the client, and what spares it: here they are one step.
Close(s) == Lacks /\ NothingToGiveUp /\ Late(s) /\ End(s) /\ UNCHANGED left

\* The page of a read whose connection has ended comes. It is dropped, and its room given
\* back. It says nothing of the read that the next connection may have under way.
Drop(s) ==
    /\ old[s] # <<>>
    /\ old' = [old EXCEPT ![s] = Tail(@)]
    /\ taken' = [taken EXCEPT ![s] =
                    IF Mutation = "dropped-answer-keeps-the-room" THEN @ + Head(old[s]) ELSE @]
    /\ IF Mutation = "an-ended-read-ends-the-next-one" /\ state[s] = "line"
       THEN /\ state' = [state EXCEPT ![s] = "idle"] /\ UNCHANGED want
            /\ line' = Without(line, s) /\ rank' = Without(rank, s)
       ELSE UNCHANGED lineVars
    /\ StillUnserved
    /\ UNCHANGED <<timeVars, replyVars, rows, published, written, after, page, again, sessionVars,
                   overtaken, empty>>
    /\ LookAgain

\* The client comes back, and waits behind those that wait already.
Return(s) ==
    /\ ~connected[s]
    /\ connected' = [connected EXCEPT ![s] = TRUE]
    /\ IF \E i \in 1..Len(rank) : rank[i] = s
       THEN /\ state' = [state EXCEPT ![s] = "line"] /\ line' = AtItsRank(line, s)
            /\ overtaken' = (overtaken \/ line'[Len(line')] # s) /\ UNCHANGED <<rank, want>>
       ELSE Settle(s, rows[s], 0, TRUE) /\ UNCHANGED overtaken
    /\ look' = (look \/ line = <<>>)
    /\ StillUnserved
    /\ UNCHANGED <<timeVars, replyVars, rows, published, written, after, readVars, left, given, op,
                   empty>>

\* An answer to a message of the client. The transport gets it if no other one is there.
Receive(s) ==
    /\ connected[s] /\ replies[s] < Replies
    /\ replies' = [replies EXCEPT ![s] = @ + 1] /\ reporting' = [reporting EXCEPT ![s] = TRUE]
    /\ UNCHANGED <<rows, published, written, after, lineVars, readVars, sessionVars, noteVars, look,
                   overtaken, empty>>

\* The transport reports the end of that answer, and gets the next one. The reports of the
\* messages come in between, and are not told apart by the time at which they come.
Report(s) ==
    /\ reporting[s]
    /\ LET mistaken == Mutation = "a-reply-is-taken-for-a-message" /\ Given(s) # {}
       IN /\ replies' = [replies EXCEPT ![s] = IF mistaken THEN @ ELSE @ - 1]
          /\ reporting' = [reporting EXCEPT ![s] = ~mistaken /\ replies[s] > 1]
    /\ UNCHANGED <<rows, published, written, after, lineVars, readVars, sessionVars, noteVars, look,
                   overtaken, empty>>

Terminal ==
    /\ published = Messages /\ line = <<>>
    /\ \A s \in Sessions : /\ connected[s] /\ state[s] = "idle" /\ rows[s] = <<>>
                           /\ replies[s] = 0
Done == Terminal /\ UNCHANGED vars

Next ==
    \/ \E s \in Sessions, k \in Kinds : Publish(s, k)
    \/ \E s \in Sessions, w \in Weights : Claim(s, w) \/ ClaimWithoutRoom(s, w)
    \/ TakeRoom \/ Wait \/ Unserved
    \/ \E s \in Sessions : \/ ReadMore(s) \/ Read(s) \/ Apply(s) \/ Write(s)
                           \/ Acknowledge(s) \/ GiveUp(s)
                           \/ Ask(s) \/ Refuse(s) \/ Answer(s)
                           \/ Receive(s) \/ Report(s)
                           \/ Leave(s) \/ Close(s) \/ Drop(s) \/ Return(s)
                           \/ Begin(s) \/ Take(s) \/ Over(s) \/ Send(s) \/ Stop(s)
                           \/ Resume(s)
    \/ Done

\* What the owner, the store and the transport do is done in the end; what a client or a
\* publisher does may never come. So the write to a slow client may never end. What a
\* configuration never does needs no fairness, which takes time to check.
Fair ==
    /\ WF_vars(TakeRoom \/ Wait) /\ (Slow = {} \/ WF_vars(\E s \in Sessions : Close(s)))
    /\ Slow = {} \/ WF_vars(Unserved)
    /\ \A s \in (IF Slow = {} THEN {} ELSE Sessions) : WF_vars(Begin(s)) /\ WF_vars(Over(s))
    /\ \A s \in Sessions \ Slow : WF_vars(Write(s))
    /\ \A s \in Sessions : WF_vars(Read(s)) /\ WF_vars(Apply(s)) /\ WF_vars(GiveUp(s))
    /\ \A s \in (IF Leaves = 0 /\ Slow = {} THEN {} ELSE Sessions) : WF_vars(Drop(s))
    /\ \A s \in (IF Operations THEN Sessions ELSE {}) : WF_vars(Ask(s)) /\ WF_vars(Answer(s))
Spec == Init /\ [][Next]_vars /\ Fair

-----------------------------------------------------------------------------
\* Properties

TypeOK ==
    /\ published \in 0..Messages /\ left \in 0..Leaves
    /\ state \in [Sessions -> {"idle", "line", "asked", "answered"}]
    /\ \A s \in Sessions : /\ (state[s] = "line") = (\E i \in 1..Len(line) : line[i] = s)
                           /\ written[s] <= Window /\ written[s] <= Len(rows[s])
                           /\ after[s] <= Len(rows[s])
    /\ Cardinality({line[i] : i \in 1..Len(line)}) = Len(line)
    /\ \A s \in Sessions : /\ noted[s] <= Cardinality(Given(s))
                           /\ took[s] \/ sends[s] # "no" => noted[s] > 0
                           /\ sends[s] \in {"no", "bytes", "unread"}
                           /\ stopped[s] => s \in Senders /\ connected[s]
    /\ unserved => line # <<>>

\* What is loaded or may come stays within the part. The only excess is one message beside
\* no more than the threshold.
WithinThePart ==
    Used > Limit => \E k \in Kinds : k[2] > Limit - Threshold /\ Used <= Threshold + k[2]

\* What waits for acknowledgements keeps no more than the threshold.
TheSilentKeepLittle ==
    Total([s \in Sessions |-> Loaded(SubSeq(rows[s], 1, written[s]))], Sessions) <= Threshold

\* While the first in the line waits, nobody holds a content that it cannot send.
NothingIsHeldInVain == Waiting => \A s \in Sessions : Unsendable(s) = {}

\* Nobody takes room before one that has waited longer and waits still.
InOrderOfArrival == ~overtaken

\* After an empty page the next one is not.
OneEmptyPage == \A s \in Sessions : empty[s] <= 1

\* However slow, a client keeps less than one bound and one read, or is within the threshold
\* with all the others.
Largest == CHOOSE x \in {k[2] : k \in Kinds} \cup {Bound} : \A k \in Kinds : k[2] <= x /\ Bound <= x
OneClientKeepsLittle ==
    \A s \in Sessions :
        LET S == InARow(rows[s], written[s])
        IN \/ Weight(s, S) + taken[s] < Bound + Largest
           \/ Wide > Bound /\ Weight(s, S) + taken[s] <= Threshold

\* Room is taken only for a read under way.
RoomIsForARead == \A s \in Sessions : taken[s] # 0 => state[s] \in {"asked", "answered"}

\* Who waits can send what it gets.
OnlyWhoCanSendWaits ==
    \A i \in 1..Len(line) :
        connected[line[i]] /\ written[line[i]] < Window

\* Who can send and has a row to read waits for it, or reads.
NobodyIsForgotten ==
    \A s \in Sessions : state[s] = "idle" /\ connected[s] => ~Waits(rows[s], written[s])

\* While the first in the line is refused, something is to come that does not depend on a
\* client: a page, the answer to a claim, the end of a write, or, if the client is slow, the end
\* of its time, which has begun or is to begin, or of its connection.
NothingHoldsTheLine ==
    line # <<>> /\ ~look =>
        \E s \in Sessions : \/ Reads(s)
                            \/ old[s] # <<>> \/ op[s].at # 0 \/ CanAsk(s)
                            \/ CanWrite(s) /\ s \notin Slow
                            \/ noted[s] > 0 /\ ~over[s]
                            \/ Late(s) \/ ENABLED Begin(s)

\* Whoever may be closed had something to take, has it still, and had its time for it.
NobodyIsClosedBeforeItsTime == \A s \in Sessions : Late(s) => noted[s] > 0

\* If every client takes a whole message in the time that it has, none is closed.
WhoTakesInTimeIsNotClosed ==
    InTime => ~\E s \in Sessions : Lacks /\ NothingToGiveUp /\ Late(s)

\* A client that took or sent something, or was left unread, is closed only if each of those
\* that have something to take is in one of these two cases, and nobody reads.
Excused(s) == took[s] \/ sends[s] # "no"
TheSilentAreClosedFirst ==
    \A s \in Sessions :
        Late(s) /\ Excused(s) =>
            unserved /\ \A t \in Sessions : Given(t) # {} => Excused(t)

\* Who has a row to read and could send it reads in the end, if its client acknowledges.
\* (NobodyIsForgotten says that it waits; this one, that what it has loaded lets it.)
NobodyStopsItself ==
    \A s \in Sessions :
        /\ connected[s] /\ state[s] = "idle" /\ ToRead(rows[s], written[s])
        /\ written[s] < Window
        => With(rows[s], written[s]) # {}

\* Whoever waits reads in the end, whoever acknowledges nothing: with the last message the
\* line empties. So the first in it always reads, and no two sessions give way to each
\* other for ever.
TheLineEmpties == line # <<>> ~> line = <<>>

\* The same when clients are closed and come back: each one that waits reads in the end.
WhoWaitsReads == \A s \in Sessions : state[s] = "line" ~> state[s] # "line"

\* While somebody waits somebody reads in the end, even if those that wait leave and come
\* back for ever.
SomebodyReads == line # <<>> ~> line = <<>> \/ \E s \in Sessions : Reads(s)

\* The client gets each answer that it waits for: the report that lets the next one go is to
\* come.
EveryReplyLeaves == \A s \in Sessions : replies[s] > 0 => reporting[s]

-----------------------------------------------------------------------------
\* Reach witnesses

\* Two empty pages at once: the one that came first is answered last.
NoTwoEmptyPagesWitness ==
    ~\E s, t \in Sessions :
        /\ First(rank, s, t) /\ state[s] = "answered" /\ page[s].none
        /\ state[t] = "line" /\ empty[t] = 1

\* A session waits, and all the others have a full window, more to be sent, and a client
\* that has acknowledged nothing.
NoSilentClientsWitness ==
    ~(/\ line # <<>>
      /\ \A s \in Sessions \ {Head(line)} : written[s] = Window /\ Len(rows[s]) > Window)

\* The first in the line has no room, and nothing can be given up.
NoRefusalWitness == ~(line # <<>> /\ ~look)

\* A message is loaded beside others, and passes the part.
NoExcessWitness ==
    ~(AllLoaded > Limit /\ Cardinality({s \in Sessions : Loaded(rows[s]) # 0}) > 1)

\* A content is loaded behind a row whose content was given up.
NoGapWitness ==
    ~\E s \in Sessions : \E i, j \in (written[s] + 1)..Len(rows[s]) :
        i < j /\ rows[s][i].in = "store" /\ rows[s][j].in = "memory"

\* The client is back before the answer to the read of its last connection.
NoLateAnswerWitness == ~\E s \in Sessions : old[s] # <<>> /\ state[s] = "asked"

\* The report of an answer comes while the transport has messages for the same client, and
\* another answer waits for it.
NoReportAmongMessagesWitness ==
    ~\E s \in Sessions : reporting[s] /\ replies[s] > 1 /\ Given(s) # {}

\* A client that did not take a long message in time is closed, and gets it again.
NoCloseForALongMessageWitness ==
    ~\E s \in Sessions : /\ left = 0 /\ ~connected[s] /\ rows[s] # <<>>
                         /\ rows[s][1].w > Bound /\ line # <<>>

\* A client that the broker left unread, and that took nothing, is closed in the end.
NoCloseOfOneLeftUnreadWitness ==
    ~\E s \in Sessions : sends[s] = "unread" /\ ~took[s] /\ Late(s) /\ Lacks

\* A client that has its first bound to take is read for.
NoReadBeyondTheBoundWitness ==
    ~\E s \in Sessions : state[s] = "asked" /\ Has(s) >= Bound

\* The first in the line has no room, and one client has two first bounds to take.
NoWaitBesideAWiderClientWitness ==
    ~\E s \in Sessions : /\ Lacks /\ NothingToGiveUp /\ taken[s] = 0
                         /\ Has(s) = 2 * Bound
                         /\ Cardinality(InARow(rows[s], written[s])) = 2

\* A message at QoS 0 is written though the window is full.
NoQos0WithAFullWindowWitness ==
    ~\E s \in Sessions : written[s] = Window /\ CanWrite(s)

=============================================================================
