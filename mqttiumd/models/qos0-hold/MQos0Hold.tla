----------------------------- MODULE MQos0Hold -----------------------------
(***************************************************************************)
(* The messages published at QoS 0 that one session gets leave in the order*)
(* in which they were received, whichever way they come.                   *)
(*                                                                         *)
(* A connected session gets every such message through the lane of its     *)
(* connection, in memory: a plain one, one with RETAIN, and a Will once    *)
(* its commit is known. A row is stored for an absent session, and by a    *)
(* SUBSCRIBE that brings a copy of the retained value: it is read back,    *)
(* consumed in the store, and then sent. Losses are allowed. A message     *)
(* published at QoS 1 or 2 and sent at QoS 0 is outside this rule.         *)
(*                                                                         *)
(* - The session has a key: its lane is closed until its reads have passed *)
(*   that key and no such row is left. The commit of such a row raises it, *)
(*   for an absent session too; so does the commit of a SUBSCRIBE that     *)
(*   opens a replay stream, to the cutoff of the stream, since the QoS of  *)
(*   its copies is not known. It survives the connection, and the store    *)
(*   gives it back at recovery.                                            *)
(* - At the attach, a command still open that has the session among its    *)
(*   stored receivers closes the lane too. The question is yes or no, and  *)
(*   is asked again at each answer. A command without an answer is fenced  *)
(*   and issued again, under a new key: it is open until it is answered for*)
(*   good.                                                                 *)
(* - No message has a key of its own, no row enters the lane, and no row   *)
(*   waits for it. A message that finds the lane full takes the place of   *)
(*   the oldest one, which is dropped, and the lane stays closed.          *)
(* - The reads do not wait for an open command: its commit makes them start*)
(*   again from its row, whatever they have passed.                        *)
(*                                                                         *)
(* One known gap: the copies of a SUBSCRIBE are rows, and rows do not look *)
(* at the lane. They pass a live message that had not left when the        *)
(* SUBSCRIBE committed. `InOrder` states that exception, and no other.     *)
(*                                                                         *)
(* One session, one topic, a broker without shards. Here the key of a row  *)
(* is its place among the commits; MShardQos0Hold has the keys that the    *)
(* commands are given, which can commit in another order. While a SUBSCRIBE*)
(* of the session waits for the store, the broker takes no message for it  *)
(* and does not attach it; while a message with RETAIN waits, it takes no  *)
(* other one.                                                              *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    N,              \* messages and SUBSCRIBEs received, in order 1..N
    LaneMax,        \* places of the lane
    ReceiveMax,     \* rows sent at QoS 1 without their PUBACK
    AllowStream,    \* BOOLEAN: a SUBSCRIBE may open a replay stream
    AllowRow1,      \* BOOLEAN: a message may be a row to be sent at QoS 1
    AllowRemoval,   \* BOOLEAN: rows expire, are purged or go with a subscription
    AllowExpiry,    \* BOOLEAN: what waits in the lane expires
    AllowRefusal,   \* BOOLEAN: a command may be refused, or make no row
    AllowFence,     \* BOOLEAN: a command is fenced and issued again
    Leave,          \* "never", "cut": the connection ends once and comes back;
                    \* "restart": the process does
    Mutation        \* "none", or the one rule left out

Mutations == {
    "none",
    "row-for-a-connected-session",
    "row-waits-for-the-lane",
    "subscribe-raises-nothing",
    "stream-raises-nothing",
    "absent-raises-nothing",
    "recovery-forgets",
    "end-of-connection-forgets",
    "open-at-the-attach-holds-nothing",
    "full-lane-ends-the-hold",
    "every-row-raises",
    "older-read-passes",
    "reissue-keeps-its-key",
    "waits-for-a-removed-row",
    "refused-command-keeps-the-hold",
    "live-beside-its-subscribe"
}

Items == 1..N
MaxOf(S) == IF S = {} THEN 0 ELSE CHOOSE x \in S : \A y \in S : y <= x
MinOf(S) == IF S = {} THEN 0 ELSE CHOOSE x \in S : \A y \in S : x <= y

VARIABLES
    next,           \* the next item to receive
    kind,           \* [Items -> "none"; "live"; "row0" or "row1": a row to be sent
                    \* at that QoS; "copy" or "stream": a SUBSCRIBE that commits
                    \* its copy or opens a stream, until the copy is a row]
    value,          \* [Items -> the message it carries: itself, or for a SUBSCRIBE
                    \* the retained one, 0 being older than the first item]
    retained,       \* the last message with RETAIN that is committed
    place,          \* [Items -> its place among the commits, or 0]
    store,          \* [Items -> "none"; "open": given to the store, no answer;
                    \* "fenced": to be issued again; "stream": an open replay
                    \* stream; "stored" or "gone"]
    connected,
    key,            \* the key of the session
    awaits,         \* a command that was open at the attach still is
    lane,           \* the lane, first to leave first
    passing,        \* the SUBSCRIBEs that committed while the lane had messages
    mem,            \* [Items -> "no"; "read": in the table; "consumed": the answer
                    \* of the store is on its way; "sent" at QoS 1; or "done"]
    passed,         \* the reads of this connection have passed this key
    read,           \* the read in flight: the row it brings, or 0 at the end, and
                    \* the last key that was settled when it began
    sent,           \* the items sent at QoS 0
    disorder,       \* one left after a later one that carries a newer message: "no",
                    \* "yes", or "gap": it was in the lane when the SUBSCRIBE that
                    \* brought the other one committed
    left            \* the connection, or the process, ended once

itemVars == <<next, kind, value, retained, place>>
holdVars == <<key, awaits>>
laneVars == <<lane, passing>>
readVars == <<passed, read>>
outVars == <<sent, disorder>>
vars == <<itemVars, store, connected, holdVars, laneVars, mem, readVars, outVars, left>>

NoRead == [busy |-> FALSE, item |-> 0, to |-> 0]

Init ==
    /\ Mutation \in Mutations
    /\ next = 1 /\ kind = [i \in Items |-> "none"]
    /\ value = [i \in Items |-> 0] /\ retained = 0
    /\ place = [i \in Items |-> 0]
    /\ store = [i \in Items |-> "none"]
    /\ connected = TRUE /\ key = 0 /\ awaits = FALSE
    /\ lane = <<>> /\ passing = {}
    /\ mem = [i \in Items |-> "no"]
    /\ passed = 0 /\ read = NoRead
    /\ sent = {} /\ disorder = "no" /\ left = FALSE

-----------------------------------------------------------------------------
\* The rules

Raises(k) ==
    \/ k = "row0"
    \/ k = "copy" /\ Mutation # "subscribe-raises-nothing"
    \/ k = "stream" /\ Mutation # "stream-raises-nothing"
    \/ k = "row1" /\ Mutation = "every-row-raises"

Row0(r) == kind[r] = "row0"
Row1(r) == kind[r] = "row1"

\* The key of an item that is committed.
Keyed == {i \in Items : place[i] # 0}
KeyAt(i, p) == IF Mutation = "reissue-keeps-its-key" THEN i ELSE p[i]
Key(i) == KeyAt(i, place)
Earliest(S) == IF S = {} THEN 0 ELSE CHOOSE i \in S : \A j \in S : Key(i) <= Key(j)

\* The lane is closed: a row may not be read yet, is in the table, or is being
\* consumed; or a command that was open at the attach may still make one.
Closed ==
    \/ passed < key
    \/ \E r \in Items : Row0(r) /\ mem[r] \in {"read", "consumed"}
    \/ awaits
    \/ /\ Mutation = "waits-for-a-removed-row"
       /\ \E r \in Keyed : Row0(r) /\ Key(r) <= key /\ store[r] = "gone" /\ mem[r] = "no"

Room == Len(lane) < LaneMax

\* The question of the attach, asked again at each answer: is a command open that
\* has the session among its stored receivers?
OpenFor(st) == \E i \in Items : Row0(i) /\ st[i] \in {"open", "fenced"}

\* The items of S leave. A copy may well carry an older message than what has
\* left: it is what the SUBSCRIBE asked for.
Send(S) ==
    /\ sent' = sent \cup S
    /\ LET late == {p \in S \X sent : p[1] < p[2] /\ value'[p[1]] < value'[p[2]]}
           gap == {p \in late : kind[p[1]] = "live" /\ p[2] \in passing}
       IN disorder' = IF late # gap THEN "yes"
                      ELSE IF gap # {} /\ disorder = "no" THEN "gap" ELSE disorder

-----------------------------------------------------------------------------
\* What is received

Subscribing == \E i \in Items : kind[i] \in {"copy", "stream"} /\ store[i] \in {"open", "fenced"}

\* A message for a connected session: sent, or put in the lane, which drops its
\* oldest one if it is full. A lost one, for an absent session, is one without RETAIN.
ReceiveLive ==
    /\ next <= N /\ (~Subscribing \/ Mutation = "live-beside-its-subscribe")
    /\ next' = next + 1
    /\ kind' = [kind EXCEPT ![next] = "live"]
    /\ value' = [value EXCEPT ![next] = next]
    /\ UNCHANGED place
    /\ \/ UNCHANGED retained
       \/ connected /\ ~OpenFor(store) /\ retained' = next
    /\ IF ~connected
       THEN UNCHANGED <<lane, outVars>>
       ELSE IF lane = <<>> /\ ~Closed
       THEN UNCHANGED lane /\ Send({next})
       ELSE IF Room
       THEN lane' = Append(lane, next) /\ UNCHANGED outVars
       ELSE IF Mutation = "full-lane-ends-the-hold"
       THEN lane' = <<>> /\ Send({lane[x] : x \in 1..Len(lane)} \cup {next})
       ELSE lane' = Append(Tail(lane), next) /\ UNCHANGED outVars
    /\ UNCHANGED <<store, connected, holdVars, passing, mem, readVars, left>>

\* A message with RETAIN for an absent session, a SUBSCRIBE, or a message at QoS 1.
ReceiveStored ==
    /\ next <= N /\ ~Subscribing
    /\ next' = next + 1
    /\ \E k \in (IF ~OpenFor(store) /\ (~connected \/ Mutation = "row-for-a-connected-session")
                 THEN {"row0"} ELSE {})
              \cup (IF connected THEN {"copy"} ELSE {})
              \cup (IF connected /\ AllowStream THEN {"stream"} ELSE {})
              \cup (IF AllowRow1 THEN {"row1"} ELSE {}) :
        kind' = [kind EXCEPT ![next] = k]
    /\ value' = [value EXCEPT ![next] = next]
    /\ UNCHANGED <<retained, place>>
    /\ store' = [store EXCEPT ![next] = "open"]
    /\ UNCHANGED <<connected, holdVars, laneVars, mem, readVars, outVars, left>>

-----------------------------------------------------------------------------
\* The store

FirstOpen == MinOf({i \in Items : store[i] = "open"})

Committed(i) ==
    /\ store' = [store EXCEPT ![i] = IF kind[i] = "stream" THEN "stream" ELSE "stored"]
    /\ kind' = [kind EXCEPT ![i] = IF @ = "copy" THEN "row0" ELSE @]
    /\ place' = [place EXCEPT ![i] = 1 + MaxOf({place[j] : j \in Items})]
    /\ value' = [value EXCEPT ![i] = IF kind[i] \in {"copy", "stream"} THEN retained ELSE @]
    /\ retained' = IF Row0(i) THEN i ELSE retained
    /\ key' = IF Raises(kind[i]) /\ (connected \/ Mutation # "absent-raises-nothing")
              THEN MaxOf({key, KeyAt(i, place')}) ELSE key
    /\ awaits' = (awaits /\ OpenFor(store'))
    /\ passing' = IF kind[i] \in {"copy", "stream"} /\ lane # <<>>
                  THEN passing \cup {i} ELSE passing
    /\ UNCHANGED <<next, connected, lane, mem, readVars, outVars, left>>

\* The store commits what it is given, in order.
Commit == FirstOpen # 0 /\ Committed(FirstOpen)

\* It refuses a command, or commits it without a row for this session.
Refuse ==
    /\ AllowRefusal /\ FirstOpen # 0
    /\ store' = [store EXCEPT ![FirstOpen] = "gone"]
    /\ awaits' = (awaits /\ (OpenFor(store') \/ Mutation = "refused-command-keeps-the-hold"))
    /\ UNCHANGED <<itemVars, connected, key, laneVars, mem, readVars, outVars, left>>

\* A command stays without an answer: it is fenced, and will not be committed. The
\* owner issues it again, behind what it was given since.
Fence ==
    /\ AllowFence /\ FirstOpen # 0
    /\ store' = [store EXCEPT ![FirstOpen] = "fenced"]
    /\ UNCHANGED <<itemVars, connected, holdVars, laneVars, mem, readVars, outVars, left>>

Reissue == \E i \in Items : store[i] = "fenced" /\ Committed(i)

\* The page of a stream commits its copy, at QoS 0 or 1, and ends the stream; or
\* finds nothing to copy, or the stream goes with its subscription.
Page ==
    \E i \in Items :
        /\ store[i] = "stream"
        /\ \/ \E k \in {"row0", "row1"} :
                /\ kind' = [kind EXCEPT ![i] = k]
                /\ store' = [store EXCEPT ![i] = "stored"]
                /\ key' = IF k = "row0" THEN MaxOf({key, Key(i)}) ELSE key
           \/ /\ store' = [store EXCEPT ![i] = "gone"]
              /\ UNCHANGED <<kind, key>>
        /\ UNCHANGED <<next, value, retained, place, connected, awaits, laneVars, mem,
                       readVars, outVars, left>>

\* A row expires, is purged, or goes with its subscription. Its copy in memory,
\* if any, finds that out when it is to be consumed.
Remove ==
    /\ AllowRemoval
    /\ \E r \in Items :
        /\ store[r] = "stored" /\ mem[r] # "sent"
        /\ store' = [store EXCEPT ![r] = "gone"]
    /\ UNCHANGED <<itemVars, connected, holdVars, laneVars, mem, readVars, outVars, left>>

-----------------------------------------------------------------------------
\* The reads, in the order of the keys, one row a page

\* The last key that a read can pass now: what is committed, but nothing beyond an
\* open stream.
Settled == MaxOf({Key(i) : i \in {j \in Keyed :
                     \A s \in Items : store[s] = "stream" => Key(j) < Key(s)}})

\* The owner sends what it has before it reads: a row that has not left the table
\* stops the reads, and so does a full Receive Maximum.
BeginRead ==
    /\ connected /\ ~read.busy /\ passed < Settled
    /\ \A r \in Items : mem[r] # "read"
    /\ Cardinality({r \in Items : mem[r] = "sent"}) < ReceiveMax
    /\ read' = [busy |-> TRUE, to |-> Settled,
                item |-> Earliest({r \in Items : /\ store[r] = "stored"
                                                 /\ passed < Key(r) /\ Key(r) <= Settled})]
    /\ UNCHANGED <<itemVars, store, connected, holdVars, laneVars, mem, passed, outVars, left>>

\* A page that ends the scan passes what was settled when the read began, and
\* nothing committed since.
EndRead ==
    /\ read.busy
    /\ read' = NoRead
    /\ IF read.item # 0
       THEN /\ mem' = [mem EXCEPT ![read.item] = "read"]
            /\ passed' = Key(read.item)
       ELSE /\ passed' = IF Mutation = "older-read-passes" THEN MaxOf({read.to, key}) ELSE read.to
            /\ UNCHANGED mem
    /\ UNCHANGED <<itemVars, store, connected, holdVars, laneVars, outVars, left>>

-----------------------------------------------------------------------------
\* The rows leave

\* They leave in one order, whatever their QoS.
First == Earliest({r \in Items : mem[r] \in {"read", "consumed"}})

\* A row at QoS 0 is consumed in the store before it is sent: once, or never. The
\* store refuses to consume a row that is gone.
Consume ==
    /\ connected /\ First # 0 /\ Row0(First) /\ mem[First] = "read"
    /\ Mutation = "row-waits-for-the-lane" => lane = <<>>
    /\ store' = [store EXCEPT ![First] = "gone"]
    /\ mem' = [mem EXCEPT ![First] = IF store[First] = "gone" THEN "done" ELSE "consumed"]
    /\ UNCHANGED <<itemVars, connected, holdVars, laneVars, readVars, outVars, left>>

SendRow0 ==
    /\ connected /\ First # 0 /\ mem[First] = "consumed"
    /\ mem' = [mem EXCEPT ![First] = "done"]
    /\ UNCHANGED itemVars
    /\ Send({First})
    /\ UNCHANGED <<store, connected, holdVars, laneVars, readVars, left>>

SendRow1 ==
    /\ connected /\ First # 0 /\ Row1(First)
    /\ mem' = [mem EXCEPT ![First] = IF store[First] = "gone" THEN "done" ELSE "sent"]
    /\ UNCHANGED <<itemVars, store, connected, holdVars, laneVars, readVars, outVars, left>>

Acknowledge ==
    /\ connected
    /\ \E r \in Items :
        /\ mem[r] = "sent"
        /\ mem' = [mem EXCEPT ![r] = "done"]
        /\ store' = [store EXCEPT ![r] = "gone"]
    /\ UNCHANGED <<itemVars, connected, holdVars, laneVars, readVars, outVars, left>>

-----------------------------------------------------------------------------
\* The lane

\* The first message leaves, once nothing closes the lane.
Drain ==
    /\ lane # <<>> /\ ~Closed
    /\ UNCHANGED itemVars
    /\ lane' = Tail(lane)
    /\ Send({Head(lane)})
    /\ UNCHANGED <<store, connected, holdVars, passing, mem, readVars, left>>

ExpireInLane ==
    /\ AllowExpiry
    /\ \E x \in 1..Len(lane) :
        lane' = SubSeq(lane, 1, x - 1) \o SubSeq(lane, x + 1, Len(lane))
    /\ UNCHANGED <<itemVars, store, connected, holdVars, passing, mem, readVars, outVars, left>>

-----------------------------------------------------------------------------
\* The connection and the process

\* The lane is lost. What is stored is read again.
Forget ==
    /\ connected' = FALSE /\ left' = TRUE
    /\ lane' = <<>> /\ awaits' = FALSE
    /\ mem' = [i \in Items |-> IF store[i] = "stored" \/ mem[i] = "no" THEN "no" ELSE "done"]
    /\ passed' = 0 /\ read' = NoRead

Cut ==
    /\ Leave = "cut" /\ connected /\ ~left
    /\ Forget
    /\ key' = IF Mutation = "end-of-connection-forgets" THEN 0 ELSE key
    /\ UNCHANGED <<itemVars, store, passing, outVars>>

\* A command without an answer is lost, or was committed just before.
Restart ==
    /\ Leave = "restart" /\ ~left
    /\ Forget
    /\ store' = [i \in Items |-> IF store[i] \in {"open", "fenced"} THEN "gone" ELSE store[i]]
    /\ key' = IF Mutation = "recovery-forgets" THEN 0
              ELSE MaxOf({Key(i) : i \in {j \in Items :
                              (store[j] = "stored" /\ Row0(j)) \/ store[j] = "stream"}})
    /\ UNCHANGED <<itemVars, passing, outVars>>

Attach ==
    /\ ~connected /\ ~Subscribing
    /\ connected' = TRUE
    /\ awaits' = (Mutation # "open-at-the-attach-holds-nothing" /\ OpenFor(store))
    /\ UNCHANGED <<itemVars, store, key, laneVars, mem, readVars, outVars, left>>

Terminal ==
    /\ next > N /\ connected /\ lane = <<>> /\ ~read.busy
    /\ \A i \in Items : store[i] \in {"none", "gone"} /\ mem[i] \in {"no", "done"}

Done == Terminal /\ UNCHANGED vars

Next ==
    \/ ReceiveLive \/ ReceiveStored \/ Commit \/ Refuse \/ Fence \/ Reissue
    \/ Page \/ Remove
    \/ BeginRead \/ EndRead \/ Consume \/ SendRow0 \/ SendRow1 \/ Acknowledge
    \/ Drain \/ ExpireInLane \/ Cut \/ Restart \/ Attach \/ Done

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Properties. Every behaviour is finite: that the hold ends is the absence of a
\* deadlock.

TypeOK ==
    /\ next \in 1..(N + 1)
    /\ kind \in [Items -> {"none", "live", "row0", "row1", "copy", "stream"}]
    /\ value \in [Items -> 0..N] /\ retained \in 0..N /\ place \in [Items -> 0..N]
    /\ store \in [Items -> {"none", "open", "fenced", "stream", "stored", "gone"}]
    /\ mem \in [Items -> {"no", "read", "consumed", "sent", "done"}]
    /\ key \in 0..N /\ passed \in 0..N /\ sent \subseteq Items
    /\ awaits \in BOOLEAN /\ passing \subseteq Items
    /\ Len(lane) <= LaneMax
    /\ disorder \in {"no", "gap", "yes"}

\* What is sent at QoS 0 leaves in the order of reception, but for one case: a copy
\* passes a live message that had not left when its SUBSCRIBE committed. Here such a
\* message is in the lane.
InOrder == disorder # "yes"

\* The same without the exception: the known gap violates it.
InOrderWithoutException == disorder = "no"

\* A row stored for a present session is in memory, or the reads will come to it.
EveryRowIsRead ==
    connected => \A r \in Items : store[r] = "stored" /\ mem[r] = "no" => passed < Key(r)

\* The lane is closed only for a session that was given a row to be sent at QoS 0,
\* or may still be, or a stream, which may turn out to bring none.
HeldForARow ==
    Closed => \/ \E i \in Keyed : Key(i) = key /\ (Row0(i) \/ AllowStream)
              \/ awaits

-----------------------------------------------------------------------------
\* Reach witnesses

\* The lane is full, and still closed.
NoFullClosedLaneWitness == ~(lane # <<>> /\ ~Room /\ Closed)

\* A live message of a session that came back waits for a row that was stored for
\* it while it was absent.
NoHeldAfterReturnWitness == ~(left /\ connected /\ lane # <<>> /\ passed < key)

\* It waits for a command only, all rows being read and sent.
NoHeldByACommandWitness ==
    ~(lane # <<>> /\ awaits /\ passed >= key
      /\ ~\E r \in Items : Row0(r) /\ mem[r] \in {"read", "consumed"})

\* The lane opens though the row was removed before it was read.
NoHoldWithoutItsRowWitness ==
    ~(lane # <<>> /\ ~Closed /\ \E i \in Keyed : Key(i) = key /\ Row0(i) /\ mem[i] = "no")

\* A read that began before a row was committed ends the scan after it.
NoOlderReadWitness ==
    ~(read.busy /\ read.item = 0 /\ read.to < key /\ Settled >= key /\ lane # <<>>)

\* A command is fenced while a later row is committed.
NoRowBeyondAFenceWitness ==
    ~(connected /\ \E i, j \in Items : i < j /\ store[i] = "fenced" /\ store[j] = "stored")

=============================================================================
