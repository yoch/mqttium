---------------------------- MODULE MReplayRoom ----------------------------
(***************************************************************************)
(* Who asks for the next page of a retained replay when the session lives  *)
(* on a delivery shard (records 0063, 0066 and 0079).                      *)
(*                                                                         *)
(* The coordinator owns the replay streams and asks the store for their    *)
(* pages; the shard owns the rows, so it alone knows how many copies wait. *)
(* One permission to ask, the room, passes between them. It is always in   *)
(* one place, and in one only (`OneRoom`):                                 *)
(* - the coordinator holds it, and spends it on a page;                    *)
(* - the page is served: its news go to the shard, in `NotifyDirty`, which *)
(*   waits for the SUBACK. The shard reads the store, and gives the room   *)
(*   back (`ReplayRoom`) once a scan begun after the news has ended and    *)
(*   fewer than Low sendable copies are in its memory. It does so for the  *)
(*   last page too: a later SUBSCRIBE needs the room;                      *)
(* - the store refuses the page, being full: the shard is asked for the    *)
(*   room again, given back at no copy, for a page of one copy. No other   *)
(*   event tells the coordinator that the last copy is gone. The store     *)
(*   never refuses that page, whoever fills it: were it to, nothing of     *)
(*   this session could end and make room;                                 *)
(* - the stream was removed meanwhile: the room stays with the             *)
(*   coordinator.                                                          *)
(*                                                                         *)
(* A page also takes a place of the coordinator's own, a receipt, and      *)
(* others may hold them all. The page is then not asked, and the room      *)
(* stays with the coordinator: the release of a place must make it plan    *)
(* again, as every event that lets it ask for a page.                      *)
(*                                                                         *)
(* A SUBSCRIBE that matches few retained messages may commit their copies  *)
(* itself, inline, without a stream. It does so only if its session has no *)
(* stream open; else it opens one, however few they are. The store reads   *)
(* nothing beyond the frontier, the cutoff of the oldest open stream: a    *)
(* copy committed inline beyond it could not be sent before that stream    *)
(* ends, and counts among the copies that the stream waits for.            *)
(*                                                                         *)
(* Live messages published at QoS 0 wait behind the copies, by the rule of *)
(* MQos0Hold and MShardQos0Hold. The commit of a SUBSCRIBE tells the shard *)
(* a key, the cutoff of its stream or the revision of its copies, and closes*)
(* the lane. The shard opens it again once a scan begun after that has     *)
(* passed the key, no copy being left to send. A scan passes no stream that*)
(* is still open, and the store says so with what it answers: the shard is *)
(* not told that the replay is over, only asked for one more read then.    *)
(*                                                                         *)
(* A session that leaves and comes back: the shard keeps the rows, the key *)
(* and the room it owes, so its new connection asks for nothing that was   *)
(* said already. `Attach` says only what the coordinator had not said yet, *)
(* because it waited for the SUBACK of the connection that ended. After a  *)
(* restart nothing was said: recovery tells the key, and `Attach` the rest.*)
(*                                                                         *)
(* The shard decides in a work turn of the session. Every event that can   *)
(* change a decision must ask for one: a copy sent, acknowledged, expired  *)
(* or purged, quarantined, or whose claim the store refuses, and the end   *)
(* of a scan.                                                              *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Subs,           \* number of SUBSCRIBEs, at most one replay stream each
    MaxLeft,        \* most copies of one SUBSCRIBE
    PageMax,        \* most copies of a page
    Low,            \* copies in memory under which the next page is asked
    AllowFull,      \* BOOLEAN: the store may be full, whoever fills it
    AllowRemoval,   \* BOOLEAN: copies expire, are purged or quarantined
    Busy,           \* times that others take the last place a page needs
    AllowInline,    \* BOOLEAN: a SUBSCRIBE may commit its copies, inline
    AllowUnsub,     \* BOOLEAN: one UNSUBSCRIBE
    AllowQos0,      \* BOOLEAN: one live QoS 0 message, at any time
    Leave,          \* "never", "cut": the connection is lost once and comes
                    \* back; "restart": the process is
    Mutation        \* "none", or the one rule left out

Mutations == {
    "none",
    "refused-asks-nobody",
    "refused-asks-at-once",
    "full-refuses-one-copy",
    "inline-under-a-stream",
    "inline-under-a-stream-counted",
    "subscribe-plans-nothing",
    "room-plans-nothing",
    "fenced-plans-nothing",
    "attach-plans-nothing",
    "released-plans-nothing",
    "room-before-the-scan",
    "room-counts-quarantined",
    "fenced-loses-the-room",
    "removed-asks-no-read",
    "news-wait-for-a-dead-suback",
    "attach-asks-again",
    "recovery-tells-no-key",
    "detach-forgets-the-key",
    "scan-ignores-the-stream",
    "older-scan-counts",
    "sent-asks-no-turn",
    "acknowledged-asks-no-turn",
    "expired-asks-no-turn",
    "quarantined-asks-no-turn",
    "refused-claim-asks-no-turn",
    "scan-asks-no-turn"
}

Streams == 1..Subs
Copies == 1..(Subs * MaxLeft)

MaxOf(S) == IF S = {} THEN 0 ELSE CHOOSE x \in S : \A y \in S : y <= x
MinOf(S) == CHOOSE x \in S : \A y \in S : x <= y
Least(a, b) == IF a <= b THEN a ELSE b
One(b) == IF b THEN 1 ELSE 0

NoPage == [stream |-> 0, limit |-> 0]

VARIABLES
    \* The store
    open,           \* streams still open
    left,           \* [Streams -> copies not paged yet]
    removed,        \* the stream an UNSUBSCRIBE removed, or 0
    store,          \* [Copies -> "none", "stored", "claimed" or "gone"]
    rev,            \* [Copies -> the SUBSCRIBE whose revision orders the copy,
                    \* or 0 if it is not stored]
    inline,         \* the SUBSCRIBEs that committed their copies
    \* The coordinator
    subs,           \* SUBSCRIBEs committed
    known,          \* streams it believes open
    connected,
    subackDue,      \* a SUBACK waits for a place in the output
    room,           \* it may ask for a page
    asked,          \* the page in flight
    answer,         \* "none", "served", "refused" or "fenced"
    small,          \* the page before was refused: ask for one copy
    news,           \* what the shard must be told: "no", "low": a page was
                    \* served; "zero": a page was refused
    plan,           \* the coordinator will look whether a page can be asked
    busy,           \* others hold the last place a page needs
    turns,          \* times that they took it
    holding,        \* it told a key, and did not ask for a read since the replay
                    \* is over
    chan,           \* messages to the shard, first in, first out
    \* The shard
    attached,
    mem,            \* [Copies -> "absent", "held", "sent", "quarantined" or "done"]
    scan,           \* "no", "owed" or "reading"
    snap,           \* the copies the store answered with
    hold,           \* the key that closes the lane: a SUBSCRIBE, or 0
    scanKey,        \* the key that the scan in flight will pass
    passed,         \* the key that the scans have passed
    owes,           \* the room it owes: "no", or the threshold, "low" or "zero"
    turn,           \* a work turn of the session is asked for
    rooms,          \* ReplayRoom notices on their way to the coordinator
    qos0,           \* "none", "coming", "parked" or "out"
    leftOnce           \* the session left once

storeVars == <<open, left, removed, store, rev, inline>>
coordVars == <<subs, known, connected, subackDue, room, asked, answer, small,
               news, holding>>
planVars == <<plan, busy, turns>>
holdVars == <<hold, scanKey, passed>>
shardVars == <<attached, mem, scan, snap, holdVars, owes, turn>>
vars == <<storeVars, coordVars, planVars, chan, shardVars, rooms, qos0, leftOnce>>

Msg(t, want, h, c) == [t |-> t, want |-> want, h |-> h, c |-> c]
Send(m) == chan' = Append(chan, m)

Init ==
    /\ Mutation \in Mutations
    /\ open = {} /\ left = [s \in Streams |-> 0] /\ removed = 0
    /\ store = [c \in Copies |-> "none"] /\ rev = [c \in Copies |-> 0]
    /\ inline = {}
    /\ subs = 0 /\ known = {} /\ connected = TRUE /\ subackDue = FALSE
    /\ room = TRUE /\ asked = NoPage /\ answer = "none" /\ small = FALSE
    /\ news = "no" /\ holding = FALSE
    /\ plan = FALSE /\ busy = FALSE /\ turns = 0
    /\ chan = <<>>
    /\ attached = TRUE /\ mem = [c \in Copies |-> "absent"]
    /\ scan = "no" /\ snap = {} /\ owes = "no" /\ turn = FALSE
    /\ hold = 0 /\ scanKey = 0 /\ passed = 0
    /\ rooms = 0 /\ qos0 = "none" /\ leftOnce = FALSE

\* Copies the store counts: neither finished nor quarantined.
Stored == {c \in Copies : store[c] \in {"stored", "claimed"}}
Sendable == {c \in Stored : mem[c] # "quarantined"}

\* What a read of the store may answer with: nothing beyond the frontier.
Frontier == IF open = {} THEN Subs ELSE MinOf(open)
Readable == {c \in Stored : rev[c] <= Frontier}

\* The next n copies are committed, in the order of the SUBSCRIBE s.
Commit(n, s) ==
    LET first == Cardinality({c \in Copies : store[c] # "none"})
        new == (first + 1)..(first + n)
    IN /\ store' = [c \in Copies |-> IF c \in new THEN "stored" ELSE store[c]]
       /\ rev' = [c \in Copies |-> IF c \in new THEN s ELSE rev[c]]

-----------------------------------------------------------------------------
\* The coordinator and the store

\* An event that lets the coordinator ask for a page makes it plan, unless the
\* mutant forgets this one.
PlanAgain(mutant) == plan' = (plan \/ Mutation # mutant)

\* A SUBSCRIBE commits. It opens a stream, or commits its copies itself if no
\* stream is open; without any copy it may do nothing. Its key leaves in the same
\* step.
MayInline(n) ==
    \/ open = {} \/ n = 0
    \/ Mutation \in {"inline-under-a-stream", "inline-under-a-stream-counted"}
Subscribe ==
    /\ connected /\ subs < Subs
    /\ LET s == subs + 1
       IN /\ subs' = s
          /\ \E n \in 0..MaxLeft :
              \/ /\ open' = open \cup {s}
                 /\ known' = known \cup {s}
                 /\ left' = [left EXCEPT ![s] = n]
                 /\ UNCHANGED <<store, rev, inline>>
              \/ /\ AllowInline /\ MayInline(n)
                 /\ inline' = inline \cup {s}
                 /\ Commit(n, s)
                 /\ UNCHANGED <<open, known, left>>
    /\ holding' = TRUE
    /\ subackDue' = TRUE
    /\ PlanAgain("subscribe-plans-nothing")
    /\ Send(Msg("Qos0Hold", "no", subs + 1, 0))
    /\ UNCHANGED <<busy, turns, removed, connected, room, asked, answer, small, news, shardVars,
                   rooms, qos0, leftOnce>>

\* The SUBACK finds a place in the output of its connection. The mutant waits,
\* after the connection was lost, for the one that no output will take.
QueueSuback ==
    /\ subackDue /\ connected
    /\ Mutation = "news-wait-for-a-dead-suback" => ~leftOnce
    /\ subackDue' = FALSE
    /\ UNCHANGED <<planVars, storeVars, subs, known, connected, room, asked, answer, small,
                   news, holding, chan, shardVars, rooms, qos0, leftOnce>>

\* The coordinator plans. It asks for one page, paid with the room, if it holds
\* it and finds a place for the page; if not, it does nothing and does not look
\* again by itself.
MayAsk == connected /\ room /\ known # {} /\ ~busy
AskPage ==
    /\ plan
    /\ plan' = FALSE
    /\ IF MayAsk
       THEN /\ room' = FALSE
            /\ asked' = [stream |-> MinOf(known), limit |-> IF small THEN 1 ELSE PageMax]
            /\ small' = FALSE
       ELSE UNCHANGED <<room, asked, small>>
    /\ UNCHANGED <<busy, turns, storeVars, subs, known, connected, subackDue, answer, news,
                   holding, chan, shardVars, rooms, qos0, leftOnce>>

\* Others take the last place that a page needs, and give it back later.
TakePlace ==
    /\ ~busy /\ turns < Busy
    /\ busy' = TRUE /\ turns' = turns + 1
    /\ UNCHANGED <<plan, storeVars, coordVars, chan, shardVars, rooms, qos0, leftOnce>>

ReleasePlace ==
    /\ busy
    /\ busy' = FALSE
    /\ PlanAgain("released-plans-nothing")
    /\ UNCHANGED <<turns, storeVars, coordVars, chan, shardVars, rooms, qos0, leftOnce>>

\* The store serves the page and closes the stream with its last copy; or finds
\* the stream gone; or refuses it, being full, with copies of this session or of
\* others. A page of one copy, for a session with no sendable one left, goes over
\* the limit instead: one more reference for each session, at most.
StorePage ==
    /\ asked # NoPage /\ answer = "none"
    /\ LET s == asked.stream
           k == Least(asked.limit, left[s])
       IN \/ /\ s \notin open
             /\ answer' = "fenced"
             /\ UNCHANGED storeVars
          \/ /\ s \in open
             /\ answer' = "served"
             /\ Commit(k, s)
             /\ left' = [left EXCEPT ![s] = @ - k]
             /\ open' = IF left[s] = k THEN open \ {s} ELSE open
             /\ UNCHANGED <<removed, inline>>
          \/ /\ AllowFull /\ s \in open /\ k > 0
             /\ asked.limit = 1 /\ Sendable = {} => Mutation = "full-refuses-one-copy"
             /\ answer' = "refused"
             /\ UNCHANGED storeVars
    /\ UNCHANGED <<planVars, subs, known, connected, subackDue, room, asked, small, news,
                   holding, chan, shardVars, rooms, qos0, leftOnce>>

\* The coordinator learns the outcome of the page.
ApplyAnswer ==
    /\ answer # "none"
    /\ answer = "fenced" => asked.stream \notin known    \* answers come in order
    /\ answer' = "none" /\ asked' = NoPage
    /\ CASE answer = "served" ->
              /\ news' = "low"
              /\ known' = IF left[asked.stream] = 0 THEN known \ {asked.stream} ELSE known
              /\ UNCHANGED <<room, small, plan>>
         [] answer = "fenced" ->
              /\ room' = (Mutation # "fenced-loses-the-room")
              /\ PlanAgain("fenced-plans-nothing")
              /\ UNCHANGED <<news, known, small>>
         [] answer = "refused" ->
              /\ small' = TRUE
              /\ room' = (Mutation = "refused-asks-at-once")
              /\ plan' = (plan \/ Mutation = "refused-asks-at-once")
              /\ news' = IF Mutation \in {"refused-asks-nobody", "refused-asks-at-once"}
                         THEN news ELSE "zero"
              /\ UNCHANGED known
    /\ UNCHANGED <<busy, turns, storeVars, subs, connected, subackDue, holding, chan, shardVars,
                   rooms, qos0, leftOnce>>

\* An UNSUBSCRIBE commits; the coordinator learns it later.
Unsubscribe ==
    /\ AllowUnsub /\ connected /\ removed = 0
    /\ \E s \in open :
        /\ open' = open \ {s}
        /\ removed' = s
    /\ UNCHANGED <<planVars, left, store, rev, inline, coordVars, chan, shardVars, rooms,
                   qos0, leftOnce>>

LearnUnsubscribe ==
    /\ removed \in known
    /\ known' = known \ {removed}
    /\ UNCHANGED <<planVars, storeVars, subs, connected, subackDue, room, asked, answer, small,
                   news, holding, chan, shardVars, rooms, qos0, leftOnce>>

\* The replay is over: no stream, no page in flight. The shard needs one more read
\* to learn it from the store.
Over == holding /\ known = {} /\ asked = NoPage
Due ==
    \/ news # "no"
    \/ Over /\ (Mutation = "removed-asks-no-read" => removed = 0)

\* What the shard must know waits for the SUBACK.
Notify ==
    /\ connected /\ ~subackDue /\ Due
    /\ Send(Msg("NotifyDirty", news, 0, 0))
    /\ news' = "no"
    /\ holding' = (holding /\ ~Over)
    /\ UNCHANGED <<planVars, storeVars, subs, known, connected, subackDue, room, asked, answer,
                   small, shardVars, rooms, qos0, leftOnce>>

ReceiveRoom ==
    /\ rooms > 0
    /\ rooms' = rooms - 1
    /\ room' = TRUE
    /\ PlanAgain("room-plans-nothing")
    /\ UNCHANGED <<busy, turns, storeVars, subs, known, connected, subackDue, asked, answer, small,
                   news, holding, chan, shardVars, qos0, leftOnce>>

AdmitQos0 ==
    /\ AllowQos0 /\ connected /\ qos0 = "none"
    /\ qos0' = "coming"
    /\ Send(Msg("Qos0Deliver", "no", 0, 0))
    /\ UNCHANGED <<planVars, storeVars, coordVars, shardVars, rooms, leftOnce>>

\* A copy never claimed expires or is purged: the store removes it, and the
\* shard is told on its lane, without the cause.
Remove ==
    /\ AllowRemoval
    /\ \E c \in Copies :
        /\ store[c] = "stored" /\ mem[c] # "quarantined"
        /\ store' = [store EXCEPT ![c] = "gone"]
        /\ rev' = [rev EXCEPT ![c] = 0]
        /\ Send(Msg("MessagesExpired", "no", 0, c))
    /\ UNCHANGED <<planVars, open, left, removed, inline, coordVars, shardVars, rooms, qos0,
                   leftOnce>>

\* The connection ends. Its SUBACK will never be queued: nothing waits for it.
Cut ==
    /\ Leave = "cut" /\ connected /\ ~leftOnce
    /\ leftOnce' = TRUE
    /\ connected' = FALSE
    /\ subackDue' = (subackDue /\ Mutation = "news-wait-for-a-dead-suback")
    /\ Send(Msg("Detach", "no", 0, 0))
    /\ UNCHANGED <<planVars, storeVars, subs, known, room, asked, answer, small, news, holding,
                   shardVars, rooms, qos0>>

\* The process ends: a page whose answer was not known is committed or not, and
\* the shard recovers every copy of the store, some for a clock that is gone.
Restart ==
    /\ Leave = "restart" /\ ~leftOnce
    /\ leftOnce' = TRUE
    /\ connected' = FALSE /\ subackDue' = FALSE
    /\ known' = open /\ holding' = (open # {})
    /\ room' = FALSE /\ asked' = NoPage /\ answer' = "none" /\ small' = FALSE
    /\ news' = "low" /\ plan' = FALSE /\ busy' = FALSE
    /\ LET key == MaxOf(open \cup {rev[c] : c \in Stored})
       IN chan' = IF key = 0 \/ Mutation = "recovery-tells-no-key" THEN <<>>
                  ELSE <<Msg("Qos0Hold", "no", key, 0)>>
    /\ rooms' = 0
    /\ attached' = FALSE
    /\ mem' = [c \in Copies |->
                  IF c \in Readable /\ mem[c] # "quarantined" THEN "held" ELSE mem[c]]
    /\ scan' = "no" /\ snap' = {} /\ owes' = "no" /\ turn' = FALSE
    /\ hold' = 0 /\ scanKey' = 0 /\ passed' = 0
    /\ qos0' = IF qos0 = "none" THEN "none" ELSE "out"
    /\ UNCHANGED <<turns, storeVars, subs>>

\* The client comes back, once the shard has let the old connection go. A notice
\* may still be on its way: the two threads share a flag for the one, a lane for
\* the other.
Attach ==
    /\ ~connected /\ ~attached
    /\ connected' = TRUE
    /\ PlanAgain("attach-plans-nothing")
    /\ LET told == ~subackDue
           want == IF Mutation = "attach-asks-again" /\ known # {} /\ ~room /\ asked = NoPage
                   THEN "low"
                   ELSE IF told THEN news ELSE "no"
       IN /\ Send(Msg("Attach", want, 0, 0))
          /\ news' = IF told THEN "no" ELSE news
          /\ holding' = (holding /\ ~Over)
    /\ UNCHANGED <<busy, turns, storeVars, subs, known, subackDue, room, asked, answer, small,
                   shardVars, rooms, qos0, leftOnce>>

-----------------------------------------------------------------------------
\* The shard

UnsentCopy(m) == \E c \in Copies : m[c] = "held"
Held == hold # 0

\* An event asks for a work turn, unless the mutant forgets this one.
AskTurn(mutant) == turn' = (turn \/ Mutation # mutant)

Recv ==
    /\ chan # <<>>
    /\ chan' = Tail(chan)
    /\ LET m == Head(chan)
       IN CASE m.t = "Qos0Hold" ->
                 /\ hold' = MaxOf({hold, m.h})
                 /\ passed' = 0
                 /\ scanKey' = IF Mutation = "older-scan-counts" THEN m.h ELSE 0
                 /\ UNCHANGED <<attached, mem, scan, snap, owes, turn, qos0>>
            [] m.t \in {"NotifyDirty", "Attach"} ->
                 /\ attached' = TRUE
                 /\ scan' = "owed" /\ snap' = {} /\ scanKey' = 0
                 /\ owes' = IF m.want = "no" THEN owes ELSE m.want
                 /\ turn' = TRUE
                 /\ UNCHANGED <<mem, hold, passed, qos0>>
            [] m.t = "Detach" ->
                 /\ attached' = FALSE
                 /\ mem' = [c \in Copies |-> IF mem[c] = "sent" THEN "held" ELSE mem[c]]
                 /\ scan' = "no" /\ snap' = {} /\ turn' = FALSE
                 /\ scanKey' = 0 /\ passed' = 0
                 /\ hold' = IF Mutation = "detach-forgets-the-key" THEN 0 ELSE hold
                 /\ qos0' = IF qos0 = "parked" THEN "out" ELSE qos0
                 /\ UNCHANGED owes
            [] m.t = "MessagesExpired" ->
                 /\ IF mem[m.c] = "held"
                    THEN /\ mem' = [mem EXCEPT ![m.c] = "done"]
                         /\ AskTurn("expired-asks-no-turn")
                    ELSE UNCHANGED <<mem, turn>>
                 /\ UNCHANGED <<attached, scan, snap, holdVars, owes, qos0>>
            [] m.t = "Qos0Deliver" ->
                 /\ qos0' = IF attached /\ Held THEN "parked" ELSE "out"
                 /\ UNCHANGED shardVars
    /\ UNCHANGED <<planVars, storeVars, coordVars, rooms, leftOnce>>

\* The store answers with the copies and with its frontier: the scan passes the key
\* if no stream up to it is open.
BeginScan ==
    /\ attached /\ scan = "owed"
    /\ scan' = "reading"
    /\ snap' = Readable
    /\ scanKey' = IF Mutation = "scan-ignores-the-stream" \/ \A s \in open : s > hold
                  THEN hold ELSE 0
    /\ UNCHANGED <<planVars, storeVars, coordVars, chan, attached, mem, hold, passed, owes,
                   turn, rooms, qos0, leftOnce>>

EndScan ==
    /\ scan = "reading"
    /\ scan' = "no" /\ snap' = {}
    /\ mem' = [c \in Copies |-> IF c \in snap /\ mem[c] = "absent" THEN "held" ELSE mem[c]]
    /\ passed' = MaxOf({passed, scanKey}) /\ scanKey' = 0
    /\ AskTurn("scan-asks-no-turn")
    /\ UNCHANGED <<planVars, storeVars, coordVars, chan, attached, hold, owes, rooms, qos0,
                   leftOnce>>

\* The shard claims its first copy and sends it. The store refuses the claim of
\* a copy that it has removed: the row leaves the memory.
SendCopy ==
    /\ attached /\ UnsentCopy(mem)
    /\ LET c == MinOf({x \in Copies : mem[x] = "held"})
       IN IF store[c] = "gone"
          THEN /\ mem' = [mem EXCEPT ![c] = "done"]
               /\ AskTurn("refused-claim-asks-no-turn")
               /\ UNCHANGED store
          ELSE /\ mem' = [mem EXCEPT ![c] = "sent"]
               /\ store' = [store EXCEPT ![c] = "claimed"]
               /\ AskTurn("sent-asks-no-turn")
    /\ UNCHANGED <<planVars, open, left, removed, rev, inline, coordVars, chan, attached,
                   scan, snap, holdVars, owes, rooms, qos0, leftOnce>>

Acknowledge ==
    /\ attached
    /\ \E c \in Copies :
        /\ mem[c] = "sent"
        /\ mem' = [mem EXCEPT ![c] = "done"]
        /\ store' = [store EXCEPT ![c] = "gone"]
        /\ rev' = [rev EXCEPT ![c] = 0]
    /\ AskTurn("acknowledged-asks-no-turn")
    /\ UNCHANGED <<planVars, open, left, removed, inline, coordVars, chan, attached, scan, snap,
                   holdVars, owes, rooms, qos0, leftOnce>>

\* The shard finds that it cannot tell the age of a copy: it stays, unsent, until
\* the session ends.
Quarantine ==
    /\ AllowRemoval /\ attached
    /\ \E c \in Copies :
        /\ mem[c] = "held" /\ store[c] # "gone"
        /\ mem' = [mem EXCEPT ![c] = "quarantined"]
    /\ AskTurn("quarantined-asks-no-turn")
    /\ UNCHANGED <<planVars, storeVars, coordVars, chan, attached, scan, snap, holdVars, owes,
                   rooms, qos0, leftOnce>>

\* The work turn: the lane opens, the QoS 0 message leaves, the room goes back. The
\* count is of the copies in memory; one moved by every commit also has those that
\* no read has answered with.
Waiting ==
    {c \in Copies : \/ mem[c] \in {"held", "sent"}
                    \/ mem[c] = "quarantined" /\ Mutation = "room-counts-quarantined"
                    \/ c \in Sendable /\ Mutation = "inline-under-a-stream-counted"}
HoldEnds == hold # 0 /\ passed >= hold /\ ~UnsentCopy(mem)
GivesRoom ==
    /\ owes # "no"
    /\ scan = "no" \/ Mutation = "room-before-the-scan"
    /\ Cardinality(Waiting) < (IF owes = "zero" THEN 1 ELSE Low)
Turn ==
    /\ attached /\ turn
    /\ turn' = FALSE
    /\ LET h == IF HoldEnds THEN 0 ELSE hold
       IN /\ hold' = h
          /\ passed' = IF h = 0 THEN 0 ELSE passed
          /\ qos0' = IF qos0 = "parked" /\ h = 0 THEN "out" ELSE qos0
    /\ owes' = IF GivesRoom THEN "no" ELSE owes
    /\ rooms' = rooms + One(GivesRoom)
    /\ UNCHANGED <<planVars, storeVars, coordVars, chan, attached, mem, scan, snap, scanKey,
                   leftOnce>>

Terminal ==
    /\ connected /\ attached /\ subs = Subs
    /\ open = {} /\ known = {} /\ asked = NoPage /\ news = "no"
    /\ ~subackDue /\ ~holding /\ ~plan
    /\ chan = <<>> /\ rooms = 0 /\ room
    /\ scan = "no" /\ ~turn /\ hold = 0 /\ owes = "no"
    /\ Sendable = {}
    /\ qos0 \in {"none", "out"}

Done == Terminal /\ UNCHANGED vars

Next ==
    \/ Subscribe \/ QueueSuback \/ AskPage \/ TakePlace \/ ReleasePlace
    \/ StorePage \/ ApplyAnswer
    \/ Unsubscribe \/ LearnUnsubscribe \/ Notify \/ ReceiveRoom \/ AdmitQos0
    \/ Remove \/ Cut \/ Restart \/ Attach
    \/ Recv \/ BeginScan \/ EndScan \/ SendCopy \/ Acknowledge \/ Quarantine
    \/ Turn \/ Done

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Safety

TypeOK ==
    /\ open \subseteq Streams /\ known \subseteq Streams
    /\ left \in [Streams -> 0..MaxLeft] /\ removed \in 0..Subs
    /\ store \in [Copies -> {"none", "stored", "claimed", "gone"}]
    /\ rev \in [Copies -> 0..Subs] /\ inline \subseteq Streams
    /\ mem \in [Copies -> {"absent", "held", "sent", "quarantined", "done"}]
    /\ answer \in {"none", "served", "refused", "fenced"}
    /\ news \in {"no", "low", "zero"} /\ owes \in {"no", "low", "zero"}
    /\ hold \in 0..Subs /\ scanKey \in 0..Subs /\ passed \in 0..Subs
    /\ scan \in {"no", "owed", "reading"}
    /\ rooms \in 0..2
    /\ qos0 \in {"none", "coming", "parked", "out"}

\* The room is in one place, and in one only: no page is asked twice for one
\* room, and none is forgotten.
OneRoom ==
    One(room) + One(asked # NoPage) + One(news # "no")
      + Cardinality({i \in 1..Len(chan) : chan[i].want # "no"})
      + One(owes # "no") + rooms = 1

\* A page is asked only while fewer than Low sendable copies of the pages before
\* are left, read by the shard or not: never more than Low - 1 + PageMax are. The
\* copies committed inline are beside this bound: no SUBSCRIBE waits for room.
PageAskedWithRoom ==
    asked # NoPage /\ answer = "none"
    => Cardinality({c \in Sendable : rev[c] \notin inline}) < Low

\* No copy waits for the end of a stream that waits for it.
NothingBeyondTheFrontier == Stored \subseteq Readable

\* A page of one copy is asked when no sendable one is left: never refused.
NoPageInVain == answer = "refused" => asked.limit > 1

InChan(t) == \E i \in 1..Len(chan) : chan[i].t = t

\* A live QoS 0 message that the shard would let go now, and that was admitted
\* after the SUBSCRIBE, has every copy sent before it. The lane keeps it behind
\* the key and behind the attachment.
HoldCoversTheCopies ==
    (attached /\ ~Held /\ ~InChan("Qos0Hold") /\ ~InChan("Attach") /\ ~InChan("Detach"))
    => /\ open = {}
       /\ \A c \in Sendable : store[c] = "claimed"

\* A decision that the shard can take has a work turn asked for. Without it the
\* decision waits for an event of another kind, which may never come: a
\* subscriber may acknowledge nothing.
NothingStranded ==
    attached /\ (HoldEnds \/ GivesRoom \/ (qos0 = "parked" /\ ~Held)) => turn

\* The same on the coordinator: a page that can be asked is about to be.
NoPageForgotten == MayAsk => plan

-----------------------------------------------------------------------------
\* Reach witnesses

\* The room comes back because a copy was removed, none being acknowledged.
NoRoomAfterRemovalWitness ==
    ~(/\ rooms = 1 /\ known # {}
      /\ \A c \in Copies : store[c] # "claimed"
      /\ \E c \in Copies : store[c] = "gone" /\ mem[c] = "done"
      /\ \E c \in Copies : mem[c] = "quarantined")

\* A page refused by a full store while a copy is left waits for the shard.
NoRefusedPageWaitsWitness ==
    ~(owes = "zero" /\ scan = "no" /\ Sendable # {} /\ known # {})

\* A second SUBSCRIBE opens a stream while the first one is being replayed.
NoSubscribeUnderAStreamWitness ==
    ~(open = {1, 2} /\ left[1] > 0 /\ left[2] = 1 /\ \E c \in Copies : store[c] = "claimed")

\* A page is asked while copies committed inline before its stream still wait.
NoPageBesideInlineCopiesWitness ==
    ~(asked # NoPage /\ answer = "none" /\ Cardinality(Sendable) >= Low)

\* The coordinator has the room and no place: the page waits for others, and
\* nothing of this session is left to end.
NoPageWaitsForOthersWitness ==
    ~(/\ connected /\ attached /\ busy /\ room /\ known # {} /\ ~plan
      /\ Sendable = {} /\ chan = <<>> /\ ~turn /\ scan = "no")

\* A page of one copy for a session without any, the store being full before it.
NoOneCopyWitness ==
    ~(asked.limit = 1 /\ answer = "none" /\ Sendable = {} /\ left[asked.stream] > 0)

\* The new connection opens while the notice of before it is on its way.
NoNoticeAcrossAttachWitness ==
    ~(leftOnce /\ connected /\ rooms = 1 /\ InChan("Attach") /\ known # {})

\* The connection ends before its SUBACK is queued, a page being served: only
\* the attachment tells the shard.
NoNewsInAttachWitness ==
    ~(\E i \in 1..Len(chan) : chan[i].t = "Attach" /\ chan[i].want # "no")

\* The shard comes back in the middle of the scan that opens the lane.
NoHoldAcrossAttachWitness ==
    ~(attached /\ leftOnce /\ hold # 0 /\ open = {} /\ scan = "owed"
      /\ ~InChan("NotifyDirty")
      /\ \E c \in Copies : store[c] = "stored" /\ mem[c] = "absent")

\* A page finds its stream gone, another stream being open.
NoFencedPageWitness == ~(answer = "fenced" /\ known # {} /\ subs = 2)

=============================================================================
