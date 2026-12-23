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
(* - the page is answered: if a replay is under way its news go to the     *)
(*   shard, in `NotifyDirty`, which waits for the SUBACK. The shard reads  *)
(*   the store, and gives the room back (`ReplayRoom`) once a scan begun   *)
(*   after the news has ended and fewer than Low sendable copies are in    *)
(*   its memory. If no replay is left the coordinator keeps the room;      *)
(* - a replay starts, by a SUBSCRIBE or a recovery: the coordinator gives  *)
(*   the room to the shard in the same way, for copies of the replays      *)
(*   before may be left. It has nothing to give if the room is away, or    *)
(*   spent on a page whose answer is to come;                              *)
(* - the store refuses the page, being full: the shard is asked for the    *)
(*   room again, given back at no copy, for a page of one copy. No other   *)
(*   event tells the coordinator that the last copy is gone. The store     *)
(*   takes that page, whoever fills it, from a session that has no copy    *)
(*   left: were it not to, nothing of this session could end and make      *)
(*   room. As many copies as a full page holds are asked so, one by one,   *)
(*   before one is tried again: tried after each copy, in a store that     *)
(*   stays full, it would have one request out of two refused              *)
(*   (`FewRefusals`);                                                      *)
(* - the store refuses even one copy: the session has another that has     *)
(*   expired. The shard has let it go, the store has it until its sweep.   *)
(*   The coordinator asks for nothing before it learns that a copy was     *)
(*   removed, or it would be refused again and again (`NoPageForNothing`). *)
(*   It may learn it before the refusal, so a page in flight notes it      *)
(*   (`WaitHasAnEnd`).                                                     *)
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
(* MShardQos0Hold, which has the other ways to close and to open the lane. *)
(* Here they meet a replay whose pages wait: for the copies before, for a  *)
(* full store, or for a receipt. The shard is told to close the lane when  *)
(* a replay starts, and again when the last one is over, before it is      *)
(* asked for one more read. It opens the lane once a read begun after that *)
(* has ended, no stream being open, and no copy is left to send. A message *)
(* that waits in the lane is not a copy: if it counted as one, the page    *)
(* and the message would wait for each other.                              *)
(*                                                                         *)
(* A session that leaves and comes back: the shard keeps the rows, the     *)
(* hold and the room it owes, so its new connection asks for nothing that  *)
(* was said already. `Attach` says only what the coordinator had not said  *)
(* yet, because it waited for the SUBACK of the connection that ended.     *)
(* After a restart nothing was said: recovery says that there may be a     *)
(* row, and `Attach` asks for the room if a stream is open.                *)
(*                                                                         *)
(* The shard decides in a work turn of the session. Every event that can   *)
(* change a decision must ask for one: a copy sent, acknowledged, expired, *)
(* removed, or whose claim the store refuses, and the end of a scan.       *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Subs,           \* number of SUBSCRIBEs, at most one replay stream each
    MaxLeft,        \* most copies of one SUBSCRIBE
    PageMax,        \* most copies of a page
    Low,            \* copies in memory under which the next page is asked
    Full,           \* the store has no room for more than one copy, whoever
                    \* fills it: "never", "sometimes", at any page, or "always"
    AllowRemoval,   \* BOOLEAN: copies expire, and are removed unsent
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
    "whole-page-after-one-copy",
    "one-by-one-asks-low",
    "full-refuses-one-copy",
    "refused-copy-asks-at-once",
    "removal-ends-no-wait",
    "removal-in-flight-is-lost",
    "inline-under-a-stream",
    "inline-under-a-stream-counted",
    "start-lends-nothing",
    "start-lends-beside-a-page",
    "start-lends-a-room-away",
    "room-plans-nothing",
    "attach-plans-nothing",
    "released-plans-nothing",
    "room-before-the-scan",
    "fenced-loses-the-room",
    "removed-asks-no-read",
    "news-wait-for-a-dead-suback",
    "attach-asks-again",
    "parked-keeps-the-room",
    "sent-asks-no-turn",
    "acknowledged-asks-no-turn",
    "expired-asks-no-turn",
    "clock-asks-no-turn",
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
    inline,         \* history: the SUBSCRIBEs that committed their copies
    \* The coordinator
    subs,           \* SUBSCRIBEs committed
    known,          \* streams it believes open
    connected,
    subackDue,      \* a SUBACK waits for a place in the output
    room,           \* it may ask for a page
    asked,          \* the page in flight
    answer,         \* "none", "served", "empty": served without a copy,
                    \* "refused" or "fenced"
    oneByOne,       \* how many more copies it asks for one by one
    taken,          \* history: the copies that the store has taken since it
                    \* refused a page of these replays, a full page at most
    waits,          \* a page of one copy was refused: it asks for no other before
                    \* it learns that a copy was removed
    noted,          \* it has learned so since it asked for the page in flight
    vain,           \* history: a page of one copy was refused, and it has not
                    \* learned so since it asked for that page
    swept,          \* how many removals it has still to learn
    news,           \* what the shard must be told: "no", or that a page was
                    \* answered, and at how many copies the next one is asked:
                    \* "low", fewer than Low, or "zero"
    plan,           \* the coordinator will look whether a page can be asked
    busy,           \* others hold the last place a page needs
    turns,          \* times that they took it
    holding,        \* it closed the lane, and did not ask for a read since the
                    \* replay is over
    chan,           \* messages to the shard, first in, first out
    \* The shard
    attached,
    mem,            \* [Copies -> "absent", "held", "sent", "expired": let go
                    \* before the store has removed it, or "done"]
    scan,           \* "no", "owed" or "reading"
    snap,           \* the copies the store answered with
    hold,           \* the lane is closed
    counts,         \* the read in flight has begun since it was last closed, and no
                    \* stream was open
    passed,         \* such a read has ended
    owes,           \* the room it owes: "no", or the threshold, "low" or "zero"
    turn,           \* a work turn of the session is asked for
    rooms,          \* ReplayRoom notices on their way to the coordinator
    qos0,           \* "none", "coming", "parked" or "out"
    leftOnce           \* the session left once

storeVars == <<open, left, removed, store, rev, inline>>
waitVars == <<waits, noted, vain, swept>>
countVars == <<oneByOne, taken, waitVars>>
coordVars == <<subs, known, connected, subackDue, room, asked, answer, countVars,
               news, holding>>
planVars == <<plan, busy, turns>>
holdVars == <<hold, counts, passed>>
shardVars == <<attached, mem, scan, snap, holdVars, owes, turn>>
vars == <<storeVars, coordVars, planVars, chan, shardVars, rooms, qos0, leftOnce>>

Msg(t, want, c) == [t |-> t, want |-> want, c |-> c]
Send(m) == chan' = Append(chan, m)

\* What closes the lane, for a session that may have a live message.
CloseLane == IF AllowQos0 THEN <<Msg("Qos0Hold", "no", 0)>> ELSE <<>>
\* The last replay ends: the lane is closed again in the same step.
CloseAtTheEnd(streams) == chan' = IF known # {} /\ streams = {} THEN chan \o CloseLane ELSE chan

Init ==
    /\ Mutation \in Mutations
    /\ open = {} /\ left = [s \in Streams |-> 0] /\ removed = 0
    /\ store = [c \in Copies |-> "none"] /\ rev = [c \in Copies |-> 0]
    /\ inline = {}
    /\ subs = 0 /\ known = {} /\ connected = TRUE /\ subackDue = FALSE
    /\ room = TRUE /\ asked = NoPage /\ answer = "none"
    /\ oneByOne = 0 /\ taken = PageMax
    /\ waits = FALSE /\ noted = FALSE /\ vain = FALSE /\ swept = 0
    /\ news = "no" /\ holding = FALSE
    /\ plan = FALSE /\ busy = FALSE /\ turns = 0
    /\ chan = <<>>
    /\ attached = TRUE /\ mem = [c \in Copies |-> "absent"]
    /\ scan = "no" /\ snap = {} /\ owes = "no" /\ turn = FALSE
    /\ hold = FALSE /\ counts = FALSE /\ passed = FALSE
    /\ rooms = 0 /\ qos0 = "none" /\ leftOnce = FALSE

\* The copies the store still has, and those of them that have not expired.
Stored == {c \in Copies : store[c] \in {"stored", "claimed"}}
Sendable == {c \in Stored : mem[c] # "expired"}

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

\* The news of a room that goes to the shard: at how many copies it comes back.
Threshold(copies) == IF copies = 0 THEN "low" ELSE "zero"

\* A replay starts. If the coordinator has the room it gives it to the shard.
LendAtStart ==
    IF \/ room /\ Mutation # "start-lends-nothing"
       \/ asked # NoPage /\ Mutation = "start-lends-beside-a-page"
       \/ ~room /\ asked = NoPage /\ Mutation = "start-lends-a-room-away"
    THEN room' = FALSE /\ news' = Threshold(oneByOne)
    ELSE UNCHANGED <<room, news>>

\* An event that lets the coordinator ask for a page makes it plan, unless the
\* mutant forgets this one.
PlanAgain(mutant) == plan' = (plan \/ Mutation # mutant)

\* A SUBSCRIBE commits. It opens a stream, or commits its copies itself if no
\* stream is open; without any copy it may do nothing. The lane is closed in the same
\* step. The owner makes one change of subscriptions at a time: it has applied the
\* answer to the UNSUBSCRIBE before.
MayInline(n) ==
    \/ open = {} \/ n = 0
    \/ Mutation \in {"inline-under-a-stream", "inline-under-a-stream-counted"}
Subscribe ==
    /\ connected /\ subs < Subs /\ removed \notin known
    /\ LET s == subs + 1
       IN /\ subs' = s
          /\ \E n \in 0..MaxLeft :
              \/ /\ open' = open \cup {s}
                 /\ known' = known \cup {s}
                 /\ left' = [left EXCEPT ![s] = n]
                 /\ LendAtStart
                 /\ UNCHANGED <<store, rev, inline>>
              \/ /\ AllowInline /\ MayInline(n)
                 /\ inline' = inline \cup {s}
                 /\ Commit(n, s)
                 /\ UNCHANGED <<open, known, left, room, news>>
    /\ holding' = TRUE
    /\ subackDue' = TRUE
    /\ plan' = TRUE
    /\ chan' = chan \o CloseLane
    /\ UNCHANGED <<busy, turns, removed, connected, asked, answer, countVars, shardVars, rooms,
                   qos0, leftOnce>>

\* The SUBACK finds a place in the output of its connection. The mutant waits,
\* after the connection was lost, for the one that no output will take.
QueueSuback ==
    /\ subackDue /\ connected
    /\ Mutation = "news-wait-for-a-dead-suback" => ~leftOnce
    /\ subackDue' = FALSE
    /\ UNCHANGED <<planVars, storeVars, subs, known, connected, room, asked, answer, countVars,
                   news, holding, chan, shardVars, rooms, qos0, leftOnce>>

\* The coordinator plans. It asks for one page, paid with the room, if it holds
\* it, does not wait for a removal, and finds a place for the page; if not, it does
\* nothing and does not look again by itself.
MayAsk == connected /\ room /\ known # {} /\ ~busy /\ ~waits
AskPage ==
    /\ plan
    /\ plan' = FALSE
    /\ IF MayAsk
       THEN /\ room' = FALSE
            /\ asked' = [stream |-> MinOf(known),
                         limit |-> IF oneByOne > 0 THEN 1 ELSE PageMax]
            /\ noted' = FALSE
       ELSE UNCHANGED <<room, asked, noted>>
    /\ UNCHANGED <<busy, turns, storeVars, subs, known, connected, subackDue, answer,
                   oneByOne, taken, waits, vain, swept, news, holding, chan, shardVars, rooms,
                   qos0, leftOnce>>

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
\* others. A page of one copy, for a session that has none left, expired or not, goes
\* over the limit instead: one more reference for each session, at most.
NeedsRoom == asked.limit > 1 \/ Stored # {} \/ Mutation = "full-refuses-one-copy"
StorePage ==
    /\ asked # NoPage /\ answer = "none"
    /\ LET s == asked.stream
           k == Least(asked.limit, left[s])
       IN \/ /\ s \notin open
             /\ answer' = "fenced"
             /\ UNCHANGED <<storeVars, taken>>
          \/ /\ s \in open
             /\ Full = "always" => k = 0 \/ ~NeedsRoom
             /\ answer' = IF k > 0 THEN "served" ELSE "empty"
             /\ taken' = Least(PageMax, taken + k)
             /\ Commit(k, s)
             /\ left' = [left EXCEPT ![s] = @ - k]
             /\ open' = IF left[s] = k THEN open \ {s} ELSE open
             /\ UNCHANGED <<removed, inline>>
          \/ /\ Full # "never" /\ s \in open /\ k > 0 /\ NeedsRoom
             /\ answer' = "refused"
             /\ UNCHANGED <<storeVars, taken>>
    /\ UNCHANGED <<planVars, subs, known, connected, subackDue, room, asked, oneByOne,
                   waitVars, news,
                   holding, chan, shardVars, rooms, qos0, leftOnce>>

\* The count goes with the last of the replays: the next one starts with a full
\* page.
Count(streams, copies, since) ==
    /\ oneByOne' = IF streams = {} THEN 0 ELSE copies
    /\ taken' = IF streams = {} THEN PageMax ELSE since

\* It waits after the refusal of a page of one copy, and only then, unless a removal
\* was learned while the page was in flight.
Wait(streams) ==
    LET refused == streams # {} /\ answer = "refused" /\ asked.limit = 1
    IN /\ waits' = (/\ refused /\ Mutation # "refused-copy-asks-at-once"
                    /\ ~noted \/ Mutation = "removal-in-flight-is-lost")
       /\ vain' = (refused /\ ~noted)
       /\ noted' = FALSE

\* The coordinator learns the outcome of the page. After a refusal it asks for as
\* many copies as a full page holds, one by one, each at no copy left; a page that
\* has stored none does not count. If a replay is under way the room goes to the shard,
\* whatever the outcome: that replay may have started since the page was asked.
ApplyAnswer ==
    /\ answer # "none"
    /\ answer = "fenced" => asked.stream \notin known    \* answers come in order
    /\ answer' = "none" /\ asked' = NoPage
    /\ known' = IF answer \in {"served", "empty"} /\ left[asked.stream] = 0
                THEN known \ {asked.stream} ELSE known
    /\ CASE answer = "refused" ->
              Count(known', IF Mutation = "whole-page-after-one-copy" THEN 1 ELSE PageMax, 0)
         [] answer = "served" /\ asked.limit = 1 /\ oneByOne > 0 ->
              Count(known', oneByOne - 1, taken)
         [] OTHER -> Count(known', oneByOne, taken)
    /\ Wait(known')
    /\ CloseAtTheEnd(known')
    /\ CASE answer = "fenced" /\ Mutation = "fenced-loses-the-room" ->
              UNCHANGED <<room, plan, news>>
         [] answer = "refused" /\ Mutation = "refused-asks-at-once" ->
              /\ room' = TRUE /\ plan' = TRUE
              /\ UNCHANGED news
         [] answer = "refused" /\ Mutation = "refused-asks-nobody" ->
              UNCHANGED <<room, plan, news>>
         [] OTHER ->
              /\ room' = (known' = {})
              /\ news' = IF known' = {} THEN "no"
                         ELSE IF answer # "refused" /\ Mutation = "one-by-one-asks-low" THEN "low"
                         ELSE Threshold(oneByOne')
              /\ UNCHANGED plan
    /\ UNCHANGED <<busy, turns, storeVars, subs, connected, subackDue, swept, holding,
                   shardVars, rooms, qos0, leftOnce>>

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
    /\ CloseAtTheEnd(known')
    /\ Count(known', oneByOne, taken)
    /\ waits' = (waits /\ known' # {}) /\ vain' = (vain /\ known' # {})
    /\ UNCHANGED <<planVars, storeVars, subs, connected, subackDue, room, asked, answer,
                   noted, swept, news, holding, shardVars, rooms, qos0, leftOnce>>

\* The replay is over: no stream, no page in flight. The shard needs one more read
\* to learn it from the store.
Over == holding /\ known = {} /\ asked = NoPage
Due ==
    \/ news # "no"
    \/ Over /\ (Mutation = "removed-asks-no-read" => removed = 0)

\* What the shard must know waits for the SUBACK.
Notify ==
    /\ connected /\ ~subackDue /\ Due
    /\ Send(Msg("NotifyDirty", news, 0))
    /\ news' = "no"
    /\ holding' = (holding /\ ~Over)
    /\ UNCHANGED <<planVars, storeVars, subs, known, connected, subackDue, room, asked, answer,
                   countVars, shardVars, rooms, qos0, leftOnce>>

ReceiveRoom ==
    /\ rooms > 0
    /\ rooms' = rooms - 1
    /\ room' = TRUE
    /\ PlanAgain("room-plans-nothing")
    /\ UNCHANGED <<busy, turns, storeVars, subs, known, connected, subackDue, asked, answer,
                   countVars, news, holding, chan, shardVars, qos0, leftOnce>>

AdmitQos0 ==
    /\ AllowQos0 /\ connected /\ qos0 = "none"
    /\ qos0' = "coming"
    /\ Send(Msg("Qos0Deliver", "no", 0))
    /\ UNCHANGED <<planVars, storeVars, coordVars, shardVars, rooms, leftOnce>>

\* The store removes a copy never claimed, by the sweep of those that have expired or by
\* a purge. The shard is told on its lane, without the cause. The coordinator learns it
\* apart from the answers to its pages: before or after an older one.
Remove ==
    /\ AllowRemoval
    /\ \E c \in Copies :
        /\ store[c] = "stored"
        /\ store' = [store EXCEPT ![c] = "gone"]
        /\ rev' = [rev EXCEPT ![c] = 0]
        /\ Send(Msg("MessagesExpired", "no", c))
    /\ swept' = swept + 1
    /\ UNCHANGED <<planVars, open, left, removed, inline, subs, known, connected, subackDue,
                   room, asked, answer, oneByOne, taken, waits, noted, vain, news, holding,
                   shardVars, rooms, qos0, leftOnce>>

LearnRemoval ==
    /\ swept > 0
    /\ swept' = swept - 1
    /\ noted' = (asked # NoPage)
    /\ vain' = FALSE
    /\ IF waits /\ Mutation # "removal-ends-no-wait"
       THEN waits' = FALSE /\ plan' = TRUE
       ELSE UNCHANGED <<waits, plan>>
    /\ UNCHANGED <<busy, turns, storeVars, subs, known, connected, subackDue, room, asked, answer,
                   oneByOne, taken, news, holding, chan, shardVars, rooms, qos0, leftOnce>>

\* The connection ends. Its SUBACK will never be queued: nothing waits for it.
Cut ==
    /\ Leave = "cut" /\ connected /\ ~leftOnce
    /\ leftOnce' = TRUE
    /\ connected' = FALSE
    /\ subackDue' = (subackDue /\ Mutation = "news-wait-for-a-dead-suback")
    /\ Send(Msg("Detach", "no", 0))
    /\ UNCHANGED <<planVars, storeVars, subs, known, room, asked, answer, countVars, news, holding,
                   shardVars, rooms, qos0>>

\* The process ends: a page whose answer was not known is committed or not, and
\* the shard recovers every copy that the store shows it. The room waits for these if the
\* session has a replay; if not, the coordinator has it.
Restart ==
    /\ Leave = "restart" /\ ~leftOnce
    /\ leftOnce' = TRUE
    /\ connected' = FALSE /\ subackDue' = FALSE
    /\ known' = open /\ holding' = (open # {})
    /\ room' = (open = {}) /\ asked' = NoPage /\ answer' = "none"
    /\ oneByOne' = 0 /\ taken' = PageMax
    /\ waits' = FALSE /\ noted' = FALSE /\ vain' = FALSE /\ swept' = 0
    /\ news' = (IF open = {} THEN "no" ELSE "low") /\ plan' = FALSE /\ busy' = FALSE
    /\ chan' = IF open \cup Stored = {} THEN <<>> ELSE CloseLane
    /\ rooms' = 0
    /\ attached' = FALSE
    /\ mem' = [c \in Copies |-> IF c \in Readable THEN "held"
                               ELSE IF store[c] = "gone" THEN "done" ELSE "absent"]
    /\ scan' = "no" /\ snap' = {} /\ owes' = "no" /\ turn' = FALSE
    /\ hold' = FALSE /\ counts' = FALSE /\ passed' = FALSE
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
       IN /\ Send(Msg("Attach", want, 0))
          /\ news' = IF told THEN "no" ELSE news
          /\ holding' = (holding /\ ~Over)
    /\ UNCHANGED <<busy, turns, storeVars, subs, known, subackDue, room, asked, answer, countVars,
                   shardVars, rooms, qos0, leftOnce>>

-----------------------------------------------------------------------------
\* The shard

UnsentCopy(m) == \E c \in Copies : m[c] = "held"

\* An event asks for a work turn, unless the mutant forgets this one.
AskTurn(mutant) == turn' = (turn \/ Mutation # mutant)

Recv ==
    /\ chan # <<>>
    /\ chan' = Tail(chan)
    /\ LET m == Head(chan)
       IN CASE m.t = "Qos0Hold" ->
                 /\ hold' = TRUE /\ counts' = FALSE /\ passed' = FALSE
                 /\ UNCHANGED <<attached, mem, scan, snap, owes, turn, qos0>>
            [] m.t \in {"NotifyDirty", "Attach"} ->
                 /\ attached' = TRUE
                 /\ scan' = "owed" /\ snap' = {} /\ counts' = FALSE
                 /\ owes' = IF m.want = "no" THEN owes ELSE m.want
                 /\ turn' = TRUE
                 /\ UNCHANGED <<mem, hold, passed, qos0>>
            [] m.t = "Detach" ->
                 /\ attached' = FALSE
                 /\ mem' = [c \in Copies |-> IF mem[c] = "sent" THEN "held" ELSE mem[c]]
                 /\ scan' = "no" /\ snap' = {} /\ turn' = FALSE
                 /\ counts' = FALSE /\ passed' = FALSE
                 /\ qos0' = IF qos0 = "parked" THEN "out" ELSE qos0
                 /\ UNCHANGED <<hold, owes>>
            [] m.t = "MessagesExpired" ->
                 /\ IF mem[m.c] = "held"
                    THEN /\ mem' = [mem EXCEPT ![m.c] = "done"]
                         /\ AskTurn("expired-asks-no-turn")
                    ELSE UNCHANGED <<mem, turn>>
                 /\ UNCHANGED <<attached, scan, snap, holdVars, owes, qos0>>
            [] m.t = "Qos0Deliver" ->
                 /\ qos0' = IF attached /\ hold THEN "parked" ELSE "out"
                 /\ UNCHANGED <<attached, mem, scan, snap, holdVars, owes, turn>>
    /\ UNCHANGED <<planVars, storeVars, coordVars, rooms, leftOnce>>

\* The store answers with the copies, and says whether a stream is open.
BeginScan ==
    /\ attached /\ scan = "owed"
    /\ scan' = "reading"
    /\ snap' = Readable
    /\ counts' = (hold /\ open = {})
    /\ UNCHANGED <<planVars, storeVars, coordVars, chan, attached, mem, hold, passed, owes,
                   turn, rooms, qos0, leftOnce>>

EndScan ==
    /\ scan = "reading"
    /\ scan' = "no" /\ snap' = {} /\ counts' = FALSE
    /\ mem' = [c \in Copies |-> IF c \in snap /\ mem[c] = "absent" THEN "held" ELSE mem[c]]
    /\ passed' = (passed \/ counts)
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

\* The shard finds that a copy has expired, by its clock or because the store refuses the
\* claim, and lets it go; the store has it until the sweep. One claimed before is sent
\* again whatever its age.
Expire ==
    /\ AllowRemoval /\ attached
    /\ \E c \in Copies :
        /\ mem[c] = "held" /\ store[c] # "claimed"
        /\ mem' = [mem EXCEPT ![c] = "expired"]
    /\ AskTurn("clock-asks-no-turn")
    /\ UNCHANGED <<planVars, storeVars, coordVars, chan, attached, scan, snap, holdVars, owes,
                   rooms, qos0, leftOnce>>

\* The work turn: the lane opens, the QoS 0 message leaves, the room goes back. The count
\* is of the copies in memory; one moved by every commit also has those that no read has
\* answered with.
Waiting ==
    {c \in Copies : \/ mem[c] \in {"held", "sent"}
                    \/ c \in Sendable /\ Mutation = "inline-under-a-stream-counted"}
HoldEnds == hold /\ passed /\ ~UnsentCopy(mem)
GivesRoom ==
    /\ owes # "no"
    /\ scan = "no" \/ Mutation = "room-before-the-scan"
    /\ Cardinality(Waiting) + One(qos0 = "parked" /\ Mutation = "parked-keeps-the-room")
         < (IF owes = "zero" THEN 1 ELSE Low)
Turn ==
    /\ attached /\ turn
    /\ turn' = FALSE
    /\ hold' = (hold /\ ~HoldEnds)
    /\ passed' = (passed /\ hold')
    /\ qos0' = IF qos0 = "parked" /\ ~hold' THEN "out" ELSE qos0
    /\ owes' = IF GivesRoom THEN "no" ELSE owes
    /\ rooms' = rooms + One(GivesRoom)
    /\ UNCHANGED <<planVars, storeVars, coordVars, chan, attached, mem, scan, snap, counts,
                   leftOnce>>

Terminal ==
    /\ connected /\ attached /\ subs = Subs
    /\ open = {} /\ known = {} /\ asked = NoPage /\ news = "no"
    /\ ~subackDue /\ ~holding /\ ~plan /\ swept = 0
    /\ chan = <<>> /\ rooms = 0 /\ room
    /\ scan = "no" /\ ~turn /\ ~hold /\ owes = "no"
    /\ Stored = {}
    /\ qos0 \in {"none", "out"}

Done == Terminal /\ UNCHANGED vars

Next ==
    \/ Subscribe \/ QueueSuback \/ AskPage \/ TakePlace \/ ReleasePlace
    \/ StorePage \/ ApplyAnswer
    \/ Unsubscribe \/ LearnUnsubscribe \/ Notify \/ ReceiveRoom \/ AdmitQos0
    \/ Remove \/ LearnRemoval \/ Cut \/ Restart \/ Attach
    \/ Recv \/ BeginScan \/ EndScan \/ SendCopy \/ Acknowledge \/ Expire
    \/ Turn \/ Done

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Safety

TypeOK ==
    /\ open \subseteq Streams /\ known \subseteq Streams
    /\ left \in [Streams -> 0..MaxLeft] /\ removed \in 0..Subs
    /\ store \in [Copies -> {"none", "stored", "claimed", "gone"}]
    /\ rev \in [Copies -> 0..Subs] /\ inline \subseteq Streams
    /\ mem \in [Copies -> {"absent", "held", "sent", "expired", "done"}]
    /\ answer \in {"none", "served", "empty", "refused", "fenced"}
    /\ oneByOne \in 0..PageMax /\ taken \in 0..PageMax
    /\ waits \in BOOLEAN /\ noted \in BOOLEAN /\ vain \in BOOLEAN
    /\ swept \in 0..Cardinality(Copies)
    /\ news \in {"no", "low", "zero"} /\ owes \in {"no", "low", "zero"}
    /\ hold \in BOOLEAN /\ counts \in BOOLEAN /\ passed \in BOOLEAN
    /\ scan \in {"no", "owed", "reading"}
    /\ rooms \in 0..2
    /\ qos0 \in {"none", "coming", "parked", "out"}

\* The room is in one place, and in one only: no page is asked twice for one
\* room, and none is forgotten.
OneRoom ==
    One(room) + One(asked # NoPage) + One(news # "no")
      + Cardinality({i \in 1..Len(chan) : chan[i].want # "no"})
      + One(owes # "no") + rooms = 1

\* A page is asked only while fewer than Low sendable copies of the pages before are left,
\* read by the shard or not, and from before a restart or not: never more than
\* Low - 1 + PageMax are. The copies committed inline are beside this bound: no SUBSCRIBE
\* waits for room, and the shard may have it since before such a one.
PageAskedWithRoom ==
    asked # NoPage /\ answer = "none"
    => Cardinality({c \in Sendable : rev[c] \notin inline}) < Low

\* No copy waits for the end of a stream that waits for it.
NothingBeyondTheFrontier == Stored \subseteq Readable

\* A page of one copy is asked when no copy is left to send: only one that the shard has
\* let go may have it refused.
NoPageInVain ==
    answer = "refused" /\ asked.limit = 1 => \A c \in Stored : mem[c] = "expired"

\* Between two refusals of a full page the store has taken as many copies, unless every
\* replay has ended meanwhile. So in a store that stays full a replay has one refused
\* for each full page of its copies, and one for those that are left.
FewRefusals == answer = "refused" /\ asked.limit > 1 => taken = PageMax

\* After the refusal of a page of one copy none is asked before a removal is learned. So
\* there are no more of them than removals, and one.
NoPageForNothing == asked # NoPage => ~vain

\* The coordinator waits only for a removal that it is still to learn: that of a copy
\* which has expired.
WaitHasAnEnd == waits => swept > 0 \/ \E c \in Stored : mem[c] = "expired"

InChan(t) == \E i \in 1..Len(chan) : chan[i].t = t

\* A live QoS 0 message that the shard would let go now, and that was admitted
\* after the SUBSCRIBE, has every copy sent before it. The lane keeps it behind
\* the hold and behind the attachment.
HoldCoversTheCopies ==
    (/\ AllowQos0 /\ attached /\ ~hold
     /\ ~InChan("Qos0Hold") /\ ~InChan("Attach") /\ ~InChan("Detach"))
    => /\ open = {}
       /\ \A c \in Sendable : store[c] = "claimed"

\* A decision that the shard can take has a work turn asked for. Without it the
\* decision waits for an event of another kind, which may never come: a
\* subscriber may acknowledge nothing.
NothingStranded ==
    attached /\ (HoldEnds \/ GivesRoom \/ (qos0 = "parked" /\ ~hold)) => turn

\* The same on the coordinator: a page that can be asked is about to be.
NoPageForgotten == MayAsk => plan

-----------------------------------------------------------------------------
\* Reach witnesses

\* The next page waits for the sweep, and for nothing else.
NoPageWaitsForTheSweepWitness ==
    ~(/\ waits /\ swept = 0 /\ connected /\ attached /\ room /\ ~busy /\ ~subackDue
      /\ news = "no" /\ chan = <<>> /\ scan = "no" /\ ~turn /\ Sendable = {})

\* A removal is learned before the refusal that it makes out of date.
NoRemovalBeforeTheRefusalWitness ==
    ~(noted /\ answer = "refused" /\ asked.limit = 1 /\ Stored = {} /\ swept = 0)

\* A page refused by a full store while a copy is left waits for the shard.
NoRefusedPageWaitsWitness ==
    ~(owes = "zero" /\ scan = "no" /\ Sendable # {} /\ known # {})

\* A second SUBSCRIBE opens a stream while the first one is being replayed.
NoSubscribeUnderAStreamWitness ==
    ~(open = {1, 2} /\ left[1] > 0 /\ left[2] = 1 /\ \E c \in Copies : store[c] = "claimed")

\* A page is asked while copies committed inline before its stream still wait: the shard
\* had the room for a replay removed since, and had begun its read before them.
NoPageBesideInlineCopiesWitness ==
    ~(asked.stream \in known /\ answer = "none" /\ Cardinality(Sendable) >= Low)

\* The first page of a replay waits for the copies of before the restart.
NoStartBesideRecoveredCopiesWitness ==
    ~(/\ leftOnce /\ owes = "low" /\ scan = "no" /\ Cardinality(Sendable) >= Low
      /\ \E s \in open : subs = s /\ \A c \in Copies : rev[c] # s)

\* A replay starts while a page of another one, removed since, has no answer yet.
NoStartBesideAPageWitness ==
    ~(answer = "fenced" /\ removed # 0 /\ \E s \in known : s > removed)

\* The coordinator has the room and no place: the page waits for others, and
\* nothing of this session is left to end.
NoPageWaitsForOthersWitness ==
    ~(/\ connected /\ attached /\ busy /\ room /\ known # {} /\ ~plan
      /\ Sendable = {} /\ chan = <<>> /\ ~turn /\ scan = "no")

\* A page of one copy for a session without any, the store being full before it.
NoOneCopyWitness ==
    ~(asked.limit = 1 /\ answer = "none" /\ Stored = {} /\ left[asked.stream] > 0)

\* In a store that stays full, a full page is tried again, each time after as many
\* copies as it would have held.
NoRefusedAgainWitness ==
    ~(answer = "refused" /\ Cardinality({c \in Copies : store[c] # "none"}) = 2 * PageMax)

\* The new connection opens while the notice of before it is on its way.
NoNoticeAcrossAttachWitness ==
    ~(leftOnce /\ connected /\ rooms = 1 /\ InChan("Attach") /\ known # {})

\* The connection ends before its SUBACK is queued, a page being served: only
\* the attachment tells the shard.
NoNewsInAttachWitness ==
    ~(\E i \in 1..Len(chan) : chan[i].t = "Attach" /\ chan[i].want # "no")

\* The two waits meet: a live message waits in the lane for the end of a replay, whose
\* next page waits itself until fewer copies are left.
NoLiveBehindAPageThatWaitsWitness ==
    ~(/\ qos0 = "parked" /\ owes = "low" /\ scan = "no" /\ Cardinality(Waiting) >= Low
      /\ \E s \in known : s \in open /\ left[s] > 0)

\* The same after a refusal: the page of one copy waits until none is left.
NoLiveBehindARefusedPageWitness ==
    ~(/\ qos0 = "parked" /\ owes = "zero" /\ scan = "no" /\ Waiting # {}
      /\ \E s \in known : s \in open /\ left[s] > 0)

\* A page finds its stream gone, another stream being open.
NoFencedPageWitness == ~(answer = "fenced" /\ known # {} /\ subs = 2)

=============================================================================
