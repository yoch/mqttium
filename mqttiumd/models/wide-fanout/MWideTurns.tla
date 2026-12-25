--------------------------- MODULE MWideTurns ---------------------------
(***************************************************************************)
(* MWideTurns: who waits for the wide messages of clients that never       *)
(* pause.                                                                  *)
(*                                                                         *)
(* A wide message is committed alone, and that commit is long. One is in   *)
(* flight at a time. What waits for a session command waits in a line,     *)
(* the oldest first, and holds the session commands that come later: a     *)
(* wide message that waited there for the one in flight would hold         *)
(* everybody, commit after commit.                                         *)
(*                                                                         *)
(* So it waits aside, with the packets of its connection, and holds        *)
(* nobody else. When the commit in flight is answered, the CONNECTs that   *)
(* waited then go first, and the next wide message goes behind the line:   *)
(* everybody waits for one wide commit at most. One that has just come    *)
(* does not pass the line either. Once it is there, it is not sent aside   *)
(* again: what holds it then, a change of the subscriptions or a session   *)
(* command with the store, holds every stored message.                     *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Wides,     \* the clients that publish wide messages, and small ones between them
    Smalls,    \* the clients that publish small messages, one after the other
    Changes,   \* those of Smalls that change their subscriptions instead: nothing
               \* of the line goes beside such a change, nor does a CONNECT
    Conns,     \* the clients that connect, again and again
    Behind,    \* those of Conns that take the place of a client of Wides: they
               \* are ready once it has nothing left, and it sends no more
    Places,    \* the most session commands with the store at the same time
    Window,    \* the messages that a client of Wides may have without answer
    Mutation   \* "none" or the name of a planted defect

ASSUME Places \in Nat \ {0} /\ Window \in Nat \ {0}
ASSUME Mutation \in {"none", "WaitsInTheLine", "LeavesItsConnection", "GoesToTheHead",
                     "OneGroupGoesFirst", "AllGoFirst", "ANewOneTakesThePlace",
                     "CountsWhoIsNotReady", "KeptForOneThatWent", "CountsIfOneIsAside",
                     "GoesBeforeTheOthers", "ForgetsThoseThatRead", "LosesItsTurn",
                     "PassesTheLine"}
ASSUME Behind \subseteq Conns /\ Changes \subseteq Smalls

VARIABLES
    line,      \* the messages that wait, the oldest first
    aside,     \* those that wait for the wide place, and those of their connections
    asks,      \* the clients whose CONNECT waits, the oldest first
    known,     \* those of asks whose stored Will was read: the first step of a
               \* CONNECT, which the store answers in the order of its commits
    lane,      \* what is with the store: messages and session commands
    taken,     \* how many of them, the first ones, are in the commit under way
    turn,      \* the session commands that still go before the next wide message
    released,  \* the client whose wide message came back to the line, or "none"
    gaveWay,   \* the change at the head of the line has let CONNECTs go before it
    waited,    \* the wide commits that ended since each client asked
    inOrder    \* no message has passed an older one of its client

vars == <<line, aside, asks, known, lane, taken, turn, released, gaveWay, waited, inOrder>>

\* A message: its client, whether it is wide, and its rank among those of its
\* client that have not gone.
Msg(p, w, n) == [of |-> p, wide |-> w, n |-> n]
Open(c) == [of |-> c, wide |-> FALSE, n |-> 0]
Read(c) == [of |-> c, wide |-> FALSE, n |-> Window + 1]
Range(s) == {s[k] : k \in 1..Len(s)}
Of(s, p) == SelectSeq(s, LAMBDA x : x.of = p)
NotOf(s, p) == SelectSeq(s, LAMBDA x : x.of # p)
Waiting(p) == Len(Of(line, p)) + Len(Of(aside, p))
InLane(p) == Cardinality({k \in 1..Len(lane) : lane[k].of = p})
Opens == {k \in 1..Len(lane) : lane[k].n = 0}
Full == \E k \in 1..Len(lane) : lane[k].wide
\* What is with the store may move the routes, which each message names.
RoutesMayMove == Opens # {} \/ \E k \in 1..Len(lane) : lane[k].of \in Changes
Ready(c) == c \in Behind => \A p \in Wides : Waiting(p) + InLane(p) = 0
\* The place is kept for those that wait for it already, and until those that
\* go before the next wide message have gone.
Kept(p) == /\ Mutation \notin {"ANewOneTakesThePlace", "WaitsInTheLine"}
           /\ aside # <<>> \/ released # "none" \/ turn > 0
           /\ released # p
\* Whatever becomes of the message brought back, the place is offered again.
Tried(m) == IF released = m.of /\ (Mutation # "KeptForOneThatWent" \/ m.wide)
            THEN "none" ELSE released
NoPlace(m) == m.wide /\ (Full \/ Kept(m.of))
\* The others of its client are one older.
Older(s, p) == [k \in 1..Len(s) |-> IF s[k].of = p THEN [s[k] EXCEPT !.n = @ - 1] ELSE s[k]]

\* A change lets the CONNECTs that can go do so before it, once.
CanGo == SelectSeq(asks, LAMBDA c : Ready(c) /\ c \in known)
GivesWay(m) == m.of \in Changes /\ ~gaveWay /\ CanGo # <<>>

Init == /\ line = <<>> /\ aside = <<>> /\ asks = <<>> /\ known = {} /\ lane = <<>> /\ taken = 0 /\ turn = 0
        /\ released = "none" /\ gaveWay = FALSE /\ waited = [c \in Smalls \cup Conns |-> 0] /\ inOrder = TRUE

---------------------------------------------------------------------------
\* A message goes to the store.
Goes(m) == /\ lane' = Append(lane, m)
           /\ inOrder' = (inOrder /\ m.n = 1)
           /\ released' = Tried(m)
\* It finds no place for a wide one: it waits aside, and all those of its client
\* that wait go with it.
StepsAside(m, rest) ==
    /\ IF Mutation = "LeavesItsConnection"
       THEN aside' = Append(aside, m) /\ line' = rest
       ELSE aside' = Append(aside, m) \o Of(rest, m.of) /\ line' = NotOf(rest, m.of)
    /\ released' = Tried(m)

\* The head of the line waits for what is with the store, or for the CONNECTs
\* that go before it.
HeadStops == \/ RoutesMayMove
             \/ GivesWay(Head(line))
             \/ NoPlace(Head(line)) /\ Mutation = "WaitsInTheLine"
\* A wide message that comes while others wait in the line goes behind them.
PassesTheLine(m) == /\ Mutation \notin {"WaitsInTheLine", "PassesTheLine"}
                    /\ m.wide /\ line # <<>>
\* A message comes. The line is served first. Then the message waits behind
\* those of its client, or it is tried.
Comes(m) ==
    /\ line # <<>> => HeadStops
    /\ UNCHANGED <<asks, known, taken, turn, gaveWay>>
    /\ IF Of(aside, m.of) # <<>> /\ Mutation # "LeavesItsConnection"
       THEN aside' = Append(aside, m) /\ UNCHANGED <<line, lane, released, inOrder>>
       ELSE IF RoutesMayMove \/ GivesWay(m) \/ Of(line, m.of) # <<>> \/ (NoPlace(m) /\ Mutation = "WaitsInTheLine")
       THEN line' = Append(line, m) /\ UNCHANGED <<aside, lane, released, inOrder>>
       ELSE IF NoPlace(m) \/ PassesTheLine(m) THEN StepsAside(m, line) /\ UNCHANGED <<lane, inOrder>>
       ELSE Goes(m) /\ UNCHANGED <<line, aside>>
WideComes(p, w) == /\ Behind \cap Range(asks) = {}
                   /\ Waiting(p) + InLane(p) < Window
                   /\ Comes(Msg(p, w, Waiting(p) + 1)) /\ UNCHANGED waited
SmallComes(p) == /\ Waiting(p) + InLane(p) = 0 /\ Comes(Msg(p, FALSE, 1))
                 /\ waited' = [waited EXCEPT ![p] = 0]
ConnComes(c) == /\ c \notin Range(asks) /\ \A k \in Opens : lane[k].of # c
                /\ asks' = Append(asks, c) /\ lane' = Append(lane, Read(c))
                /\ waited' = [waited EXCEPT ![c] = 0]
                /\ UNCHANGED <<line, aside, known, taken, turn, released, gaveWay, inOrder>>

---------------------------------------------------------------------------
\* A message that waited in the line for another reason is found to be wide at
\* its turn there: those behind it may have waited for a wide commit already.
PassesOthers(m) == /\ Mutation \notin {"WaitsInTheLine", "GoesBeforeTheOthers"}
                   /\ m.wide /\ released # m.of /\ NotOf(line, m.of) # <<>>
HeadIsTried ==
    /\ line # <<>> /\ ~HeadStops
    \* Its receivers may have left since it was refused.
    /\ \E m \in {Head(line), [Head(line) EXCEPT !.wide = FALSE]} :
       IF NoPlace(m) \/ PassesOthers(m) THEN StepsAside(m, Tail(line)) /\ UNCHANGED <<lane, inOrder>>
       ELSE /\ Goes(m)
            /\ IF m.wide /\ Mutation \notin {"WaitsInTheLine", "LeavesItsConnection"}
               \* What its client sent after it steps aside without a try.
               THEN /\ line' = NotOf(Tail(line), m.of)
                    /\ aside' = Older(aside \o Of(Tail(line), m.of), m.of)
               ELSE line' = Older(Tail(line), m.of) /\ aside' = Older(aside, m.of)
    /\ gaveWay' = FALSE
    /\ UNCHANGED <<asks, known, taken, turn, waited>>
\* It is tried and refused, for another reason than the wide place: it stays at
\* the head, and the place is still kept for it.
HeadIsRefused ==
    /\ line # <<>> /\ HeadStops
    /\ released' = IF Mutation = "LosesItsTurn" THEN Tried(Head(line)) ELSE released
    /\ UNCHANGED <<line, aside, asks, known, lane, taken, turn, gaveWay, waited, inOrder>>
\* What waits in the line holds the session commands: none joins those in
\* flight, and they go before a change only, or one at a time while its head
\* goes neither.
OpensGo ==
    /\ line # <<>> => (HeadStops /\ Opens = {})
    /\ RoutesMayMove => Opens # {}
    /\ LET ready == CanGo
           before == line # <<>> /\ GivesWay(Head(line))
           room == IF line # <<>> /\ ~before THEN 1 ELSE Places - Cardinality(Opens)
           k == IF Len(ready) < room THEN Len(ready) ELSE room
           go == SubSeq(ready, 1, k)
           left == SelectSeq(asks, LAMBDA c : c \notin Range(go)) IN
       /\ k > 0
       /\ lane' = lane \o [i \in 1..k |-> Open(go[i])] /\ asks' = left
       /\ known' = known \ Range(go)
       /\ turn' = IF Mutation = "OneGroupGoesFirst" \/ turn <= k THEN 0
                  ELSE IF turn - k > Len(left) THEN Len(left) ELSE turn - k
       /\ gaveWay' = before
    /\ UNCHANGED <<line, aside, taken, released, waited, inOrder>>
\* Nothing goes before the next wide message any more: those that waited have
\* gone, or none of them is ready.
TurnIsOver == \/ turn = 0
              \/ /\ Mutation # "CountsWhoIsNotReady"
                 /\ \A c \in Range(asks) : ~Ready(c) \/ (Mutation = "ForgetsThoseThatRead" /\ c \notin known)
\* The place is free, and those that waited then have gone: the first wide
\* message comes back behind the line, and those of its client behind it.
Release ==
    /\ aside # <<>> /\ ~Full /\ released = "none"
    /\ IF Mutation = "AllGoFirst" THEN asks = <<>> ELSE TurnIsOver
    /\ LET p == Head(aside).of IN
       /\ released' = p /\ aside' = NotOf(aside, p)
       /\ line' = IF Mutation = "GoesToTheHead" THEN Of(aside, p) \o line ELSE line \o Of(aside, p)
    /\ UNCHANGED <<asks, known, lane, taken, turn, gaveWay, waited, inOrder>>

---------------------------------------------------------------------------
\* The store: a wide message alone, or all that comes before the next one.
Found == IF Head(lane).wide THEN 1
         ELSE CHOOSE k \in 1..Len(lane) :
                  /\ \A i \in 1..k : ~lane[i].wide
                  /\ k < Len(lane) => lane[k + 1].wide
StoreTakes == /\ lane # <<>> /\ taken = 0 /\ taken' = Found
              /\ UNCHANGED <<line, aside, asks, known, lane, turn, released, gaveWay, waited, inOrder>>
Asked(c) == \/ c \in Range(asks) \/ \E k \in 1..Len(lane) : lane[k].of = c
            \/ c \in Smalls /\ Waiting(c) + InLane(c) > 0
StoreAnswers ==
    /\ taken > 0 /\ taken' = 0 /\ lane' = SubSeq(lane, taken + 1, Len(lane))
    /\ known' = known \cup {lane[k].of : k \in {i \in 1..taken : lane[i].n = Window + 1}}
    /\ LET wide == Head(lane).wide IN
       /\ waited' = [c \in DOMAIN waited |-> IF wide /\ Asked(c) /\ waited[c] < 3 THEN waited[c] + 1 ELSE waited[c]]
       /\ turn' = IF wide /\ (Mutation = "CountsIfOneIsAside" => aside # <<>>) THEN Len(asks) ELSE turn
    /\ UNCHANGED <<line, aside, asks, released, gaveWay, inOrder>>

Next == \/ HeadIsTried \/ HeadIsRefused \/ OpensGo \/ Release \/ StoreTakes \/ StoreAnswers
        \/ \E p \in Wides, w \in BOOLEAN : WideComes(p, w)
        \/ \E p \in Smalls : SmallComes(p)
        \/ \E c \in Conns : ConnComes(c)
Spec == Init /\ [][Next]_vars
        /\ WF_vars(HeadIsTried) /\ WF_vars(OpensGo) /\ WF_vars(Release)
        /\ WF_vars(StoreTakes) /\ WF_vars(StoreAnswers)

---------------------------------------------------------------------------
TypeOK == /\ known \subseteq Range(asks) /\ taken <= Len(lane) /\ turn <= Len(asks) /\ Cardinality(Opens) <= Places
          /\ released \in Wides \cup {"none"} /\ gaveWay \in BOOLEAN /\ waited \in [Smalls \cup Conns -> 0..3]
          /\ \A p \in Wides : Waiting(p) + InLane(p) <= Window
          /\ \A p \in Smalls : Waiting(p) + InLane(p) <= 1
OneWideInFlight == Cardinality({k \in 1..Len(lane) : lane[k].wide}) <= 1
\* No message passes an older one of its client.
InOrder == inOrder
AMessageWaitsForOneWide == \A c \in Smalls : waited[c] <= 1
AConnectWaitsForOneWide == \A c \in Conns \ Behind : waited[c] <= 1

EveryWideGoes == \A p \in Wides : (Waiting(p) > 0) ~> (InLane(p) > 0)
EveryMessageGoes == \A p \in Smalls : (Waiting(p) > 0) ~> (Waiting(p) = 0)
EveryConnectGoes == \A c \in Conns : (c \in Range(asks)) ~> (c \notin Range(asks))

---------------------------------------------------------------------------
\* Situations that must be reached.
NobodyWaitsForAWideWitness == \A c \in DOMAIN waited : waited[c] = 0
NoTwoGoFirstWitness == turn < 2
NoTwoAsideWitness == \A p, q \in Wides : Of(aside, p) # <<>> /\ Of(aside, q) # <<>> => p = q
NoOpenBesideAsideWitness == ~(aside # <<>> /\ Cardinality(Opens) = Places)
=============================================================================
