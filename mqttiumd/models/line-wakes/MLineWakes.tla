------------------------------ MODULE MLineWakes ------------------------------
(***************************************************************************)
(* What wakes the head of the line. The page of a Will waits there, a      *)
(* change of subscriptions behind it, and the end of a session behind the  *)
(* change. Each waits for something: an answer of the store, a place, a    *)
(* receipt, room in the box, the end of a reload. The broker does not look *)
(* at them again until an event tells it to. So each step here is taken    *)
(* when its flag is set, and not when its condition holds: `tries` for the *)
(* line, `held` for the session commands, `hand` for the box, `visit` for  *)
(* a connection, `settle` for a session whose release is not settled.      *)
(*                                                                         *)
(* The store answers by two lanes. The broker reads the lane of the Wills  *)
(* and of the session commands, then the other. An answer may come between *)
(* the two reads, and the later one be applied first.                      *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Obstacles,  \* what is in the way at the start, among All
    Moves,      \* the ends that move the routes: 1 is that of the client of the Will
    Places,     \* the commands of the first lane that may be under way
    Mutation    \* "none", "the-rule-of-today", or the name of a planted defect

All == {"message", "release", "place", "receipt", "routes", "box", "reload", "change"}
Ends == {1, 2}
Later == {"message", "box", "reload"}
ASSUME Obstacles \subseteq All /\ Moves \subseteq Ends /\ Places >= 1

VARIABLES
    first,    \* the answers of the first lane: "end 1", "end 2", "stored", "refused", "receipt"
    second,   \* those of the other lane, the pages of the Wills with them
    looked,   \* the first lane was found empty, and the other is read now
    line,     \* what waits, from the oldest: "page", "change"
    tries,    \* how many of them may be tried again
    awaited,  \* one of them waits for room in the box
    hand,     \* the box may be handed on
    sess,     \* the end of each session
    conn,     \* the connection whose client sent the change: "up", "ended", "closed"
    visit,    \* this connection is to be visited
    settle,   \* a session whose release was not settled is to be looked at again
    held,     \* the session commands were held, on what the plan reads now
    will,     \* the Will in the store: "no", "due", "done"
    flight,   \* its command: "no", "box", "sent", "told"
    read,     \* the read of the Wills: "no", "out", "back", "line"
    owed,     \* a read is owed
    putOff,   \* what a Will that was put off waits for
    retry,    \* the deadline at which it is read again, whatever it waits for
    freed,    \* a place was given back since this command was planned
    change,   \* the change: "no", "line", "sent", "told", "done"
    world     \* each thing in the way: "later", "on", "told" (its end is in a lane),
              \* "over"

lanes == <<first, second, looked>>
queue == <<line, tries, awaited>>
ends == <<sess, conn, visit, settle>>
wills == <<will, flight, read, owed, putOff, retry, freed>>
others == <<change, world>>
vars == <<lanes, queue, hand, ends, held, wills, others>>

Init ==
    /\ first = <<>> /\ second = <<>> /\ looked = FALSE
    /\ line = <<>> /\ tries = 0 /\ awaited = FALSE /\ hand = FALSE
    /\ sess = [e \in Ends |-> "up"] /\ conn = "up" /\ visit = FALSE /\ settle = FALSE
    /\ held = FALSE
    /\ will = "no" /\ flight = "no" /\ read = "no" /\ owed = TRUE /\ putOff = {}
    /\ retry = FALSE /\ freed = FALSE
    /\ change = (IF "change" \in Obstacles THEN "no" ELSE "done")
    /\ world = [x \in All \ {"change"} |-> IF x \notin Obstacles THEN "over"
                                           ELSE IF x \in Later THEN "later" ELSE "on"]

---------------------------------------------------------------------------
Name == <<"end 1", "end 2">>
Is(name) == Mutation = name
On(x) == world[x] \in {"on", "told"}
Over(x) == [world EXCEPT ![x] = "over"]
Live(s) == {e \in Ends : s[e] \in {"box", "sent", "told"}}
Changing == change \in {"sent", "told"}
Full == On("box")
Reloading == On("reload")
Free == Places - Cardinality(Live(sess)) - (IF flight = "no" THEN 0 ELSE 1)

\* An event that may let the line go: all of it is tried again, unless a
\* session command is still under way, whose answer will say it.
Tries(tells, l, s) == IF tells /\ (l = <<>> \/ Live(s) = {}) THEN Len(l) ELSE tries

\* A plan of the session commands that held them stands until something
\* that it read has changed.
Asking == {e \in Ends : sess[e] = "asks"}
Read == IF Is("a-held-plan-is-not-made-again") THEN <<Asking>>
        ELSE <<Asking, Live(sess), line # <<>>, Free, Changing, Full, flight # "no">>
KeepsThePlan == held' = (held /\ Read' = Read)

---------------------------------------------------------------------------
\* The page of the Wills, from the lane or from the head of the line.
PageStays(l) ==
    /\ line' = <<"page">> \o l /\ read' = "line" /\ tries' = 0
    /\ UNCHANGED <<owed, flight, putOff, retry, freed>>
PageGoes(l) ==
    /\ line' = l /\ read' = "no" /\ UNCHANGED awaited
    /\ LET left == IF tries = 0 THEN 0 ELSE tries - 1
       IN tries' = IF Is("the-walk-stops-at-the-page") THEN 0
                   ELSE IF l = <<>> \/ Live(sess) = {} THEN Len(l) ELSE left
PutsOff(why) ==
    /\ putOff' = putOff \cup {why} /\ retry' = TRUE /\ UNCHANGED <<flight, freed>>
PageStep(found, l) ==
    CASE ~found ->
           /\ PageGoes(l) /\ UNCHANGED <<flight, putOff, retry, freed>>
           /\ owed' = (owed /\ ~Is("an-end-beside-a-read-is-forgotten"))
      [] found /\ Reloading ->
           /\ PageGoes(l) /\ UNCHANGED <<flight, putOff, retry, freed>>
           /\ owed' = (owed \/ ~Is("a-page-read-before-a-reload-is-lost"))
      [] found /\ ~Reloading /\ (Changing \/ Live(sess) \cap Moves # {}) ->
           PageStays(l) /\ UNCHANGED awaited
      [] OTHER ->
           IF On("receipt") THEN PageGoes(l) /\ PutsOff("receipt") /\ owed' = TRUE
           ELSE IF On("routes") THEN PageGoes(l) /\ PutsOff("routes") /\ UNCHANGED owed
           ELSE IF Free <= 0 THEN PageStays(l) /\ UNCHANGED awaited
           ELSE IF Full THEN PageStays(l) /\ awaited' = TRUE
           ELSE /\ PageGoes(l) /\ flight' = "box" /\ freed' = FALSE
                /\ UNCHANGED <<owed, putOff, retry>>

\* The change. The end of its connection waits until it leaves the line.
MayChange == Live(sess) = {} /\ flight = "no" /\ ~Full
ChangeWaits ==
    awaited' = (awaited \/ (Live(sess) = {} /\ flight = "no" /\ Full))
Tells == visit' = (visit \/ (conn = "ended" /\ ~Is("the-packet-that-leaves-tells-nobody")))

\* The head of the line is tried again. If it stays, the walk ends.
TriesTheHead ==
    /\ tries > 0 /\ hand' = TRUE
    /\ IF Head(line) = "page"
       THEN /\ PageStep(TRUE, Tail(line))
            /\ UNCHANGED <<lanes, ends, will, others>>
       ELSE /\ Tells
            /\ IF MayChange
               THEN /\ line' = Tail(line) /\ tries' = tries - 1 /\ change' = "sent"
                    /\ UNCHANGED awaited
               ELSE tries' = 0 /\ ChangeWaits /\ UNCHANGED <<line, change>>
            /\ UNCHANGED <<lanes, sess, conn, settle, wills, world>>
    /\ KeepsThePlan

---------------------------------------------------------------------------
RoutesWake == "routes" \in putOff /\ ~Is("routes-that-go-wake-nobody")
WillWakes == ~Is("the-answer-of-a-will-wakes-nobody")
\* The answers. The line goes first, as long as it may be tried.
TakesFirst ==
    /\ tries = 0 /\ first # <<>> /\ first' = Tail(first) /\ looked' = FALSE
    /\ hand' = TRUE /\ UNCHANGED <<second, line, awaited, conn, visit, will, read, change>>
    /\ settle' = (settle \/ sess[2] = "unsettled")
    /\ LET what == Head(first) IN
       CASE what \in {"end 1", "end 2"} ->
              /\ sess' = [e \in Ends |-> IF what = Name[e] THEN "gone" ELSE sess[e]]
              /\ tries' = Tries(~Is("the-answer-of-an-end-wakes-nobody")
                                /\ ((\E e \in Moves : what = Name[e])
                                    \/ ~Is("room-that-comes-back-wakes-nobody")),
                                line, sess')
              /\ world' = IF what = "end 2" /\ 2 \in Moves THEN Over("routes") ELSE world
              /\ owed' = (owed \/ (what = "end 1" /\ ~Is("the-end-asks-for-no-read"))
                               \/ (world' # world /\ RoutesWake))
              /\ UNCHANGED <<flight, putOff, retry, freed>>
         [] what = "stored" ->
              /\ flight' = "no" /\ tries' = Tries(WillWakes, line, sess)
              /\ UNCHANGED <<sess, world, owed, putOff, retry, freed>>
         [] what = "refused" ->
              /\ flight' = "no" /\ tries' = Tries(WillWakes, line, sess)
              /\ retry' = TRUE /\ UNCHANGED <<sess, world, freed>>
              /\ putOff' = putOff \cup {"place"}
              /\ owed' = (owed \/ (freed /\ ~Is("the-rule-of-today")))
         [] what = "receipt" ->
              /\ world' = Over("receipt") /\ tries' = Tries(TRUE, line, sess)
              /\ putOff' = IF Is("a-receipt-wakes-nobody") THEN putOff ELSE putOff \ {"receipt"}
              /\ UNCHANGED <<sess, flight, owed, retry, freed>>
    /\ KeepsThePlan

LooksAtTheFirst ==
    /\ tries = 0 /\ first = <<>> /\ ~looked /\ looked' = TRUE
    /\ UNCHANGED <<first, second, queue, hand, ends, wills, others>>
    /\ KeepsThePlan
TakesSecond ==
    /\ tries = 0 /\ looked /\ second # <<>> /\ second' = Tail(second) /\ looked' = FALSE
    /\ UNCHANGED <<first, sess, conn, visit, will>>
    /\ settle' = (settle \/ (sess[2] = "unsettled"
                             /\ ~(Head(second) = "release" /\ Is("a-release-settles-nothing"))))
    /\ hand' = (hand \/ ~(Head(second) = "message" /\ Is("the-box-is-not-handed-on-again")))
    /\ LET what == Head(second) IN
       CASE what \in {"a page", "an empty page"} ->
              PageStep(what = "a page", line) /\ UNCHANGED others
         [] what = "change" ->
              /\ change' = "done" /\ world' = Over("routes") /\ UNCHANGED <<line, awaited>>
              /\ tries' = Tries(~Is("the-answer-of-a-change-wakes-nobody"), line, sess)
              /\ owed' = (owed \/ (world' # world /\ RoutesWake))
              /\ UNCHANGED <<flight, read, putOff, retry, freed>>
         [] what \in {"message", "release", "place"} ->
              /\ world' = Over(what) /\ tries' = Tries(TRUE, line, sess)
              /\ UNCHANGED <<line, awaited, flight, read, putOff, retry, change>>
              /\ IF what # "place" THEN UNCHANGED <<owed, freed>>
                 ELSE /\ owed' = (owed \/ ("place" \in putOff /\ ~Is("a-place-wakes-nobody")))
                      /\ freed' = (flight # "no")
    /\ KeepsThePlan

---------------------------------------------------------------------------
\* A read of the Wills starts as soon as it may: the broker looks at what
\* it owes each time that it goes to sleep.
ReadStarts ==
    /\ owed /\ read = "no" /\ flight = "no" /\ ~Changing /\ ~Full
    /\ ~Reloading /\ "receipt" \notin putOff
    /\ read' = "out" /\ owed' = FALSE /\ putOff' = {}
    /\ UNCHANGED <<lanes, queue, hand, ends, will, flight, retry, freed, others>>
    /\ KeepsThePlan
Retry ==
    /\ retry /\ retry' = FALSE /\ owed' = TRUE /\ putOff' = putOff \ {"receipt"}
    /\ UNCHANGED <<lanes, queue, hand, ends, will, flight, read, freed, others>>
    /\ KeepsThePlan

\* The box is handed on after each step. The Will in it goes behind the
\* messages that the store has, and an end that moves the routes behind
\* them and behind the Will.
HandsOn ==
    /\ hand /\ hand' = FALSE /\ (flight = "box" \/ \E e \in Ends : sess[e] = "box")
    /\ flight' = IF flight = "box" /\ ~On("message") THEN "sent" ELSE flight
    /\ sess' = [e \in Ends |-> IF sess[e] = "box"
                                  /\ (e \in Moves => ~On("message") /\ flight' # "box")
                               THEN "sent" ELSE sess[e]]
    /\ LET some == flight' # flight \/ sess' # sess IN
       /\ awaited' = (awaited /\ ~some) /\ tries' = Tries(awaited /\ some, line, sess)
    /\ UNCHANGED <<lanes, line, conn, visit, settle, will, read, owed, putOff, retry, freed>>
    /\ UNCHANGED others
    /\ KeepsThePlan
\* The box was full of other things, which go now.
BoxEmpties ==
    /\ Full /\ tries = 0 /\ world' = Over("box") /\ hand' = TRUE /\ awaited' = FALSE
    /\ tries' = Tries(awaited /\ ~Is("the-box-that-empties-wakes-nobody"), line, sess)
    /\ UNCHANGED <<lanes, line, ends, wills, change>>
    /\ KeepsThePlan

\* The connection that has ended is visited, then its session ends.
Visits ==
    /\ visit /\ visit' = FALSE /\ UNCHANGED <<lanes, queue, hand, settle, wills, others>>
    /\ IF change = "line" THEN UNCHANGED <<sess, conn>>
       ELSE /\ conn' = "closed"
            /\ sess' = [sess EXCEPT ![2] = IF On("release") THEN "unsettled" ELSE "asks"]
    /\ KeepsThePlan
Settles ==
    /\ settle /\ settle' = FALSE /\ UNCHANGED <<lanes, queue, hand, conn, visit, wills, others>>
    /\ sess' = IF sess[2] = "unsettled" /\ ~On("release") THEN [sess EXCEPT ![2] = "asks"] ELSE sess
    /\ KeepsThePlan

\* The plan of the session commands.
Room == IF line # <<>> THEN 1 ELSE Free
MayJoin == /\ ~Changing /\ ~Full /\ Free > 0
           /\ (line # <<>> => Live(sess) = {} /\ flight = "no")
Plans ==
    /\ tries = 0 /\ Asking # {} /\ ~held
    /\ UNCHANGED <<lanes, queue, conn, visit, settle, wills, others>>
    /\ IF MayJoin
       THEN /\ hand' = TRUE /\ held' = FALSE
            /\ sess' = [e \in Ends |->
                          IF e \in Asking /\ Cardinality({d \in Asking : d <= e}) <= Room
                          THEN "box" ELSE sess[e]]
       ELSE held' = TRUE /\ UNCHANGED <<hand, sess>>

---------------------------------------------------------------------------
\* The store does the commands of the first lane, then those of the other;
\* what comes to it meanwhile may be done in any order.
StoreEnds(e) ==
    /\ sess[e] = "sent" /\ sess' = [sess EXCEPT ![e] = "told"] /\ first' = Append(first, Name[e])
    /\ will' = IF e = 1 THEN "due" ELSE will
    /\ UNCHANGED <<second, looked, queue, hand, conn, visit, settle, others>>
    /\ UNCHANGED <<flight, read, owed, putOff, retry, freed>>
    /\ KeepsThePlan
StoreWill ==
    /\ flight = "sent" /\ flight' = "told"
    /\ LET fits == world["place"] # "on" IN
       /\ will' = IF fits THEN "done" ELSE will
       /\ first' = Append(first, IF fits THEN "stored" ELSE "refused")
    /\ UNCHANGED <<second, looked, queue, hand, ends, read, owed, putOff, retry, freed, others>>
    /\ KeepsThePlan
StoreReads ==
    /\ read = "out" /\ read' = "back"
    /\ second' = Append(second, IF will = "due" THEN "a page" ELSE "an empty page")
    /\ UNCHANGED <<first, looked, queue, hand, ends, will, flight, owed, putOff, retry, freed>>
    /\ UNCHANGED others
    /\ KeepsThePlan
StoreChanges ==
    /\ change = "sent" /\ change' = "told" /\ second' = Append(second, "change")
    /\ UNCHANGED <<first, looked, queue, hand, ends, wills, world>>
    /\ KeepsThePlan
\* A message or a release that it had, a delivery that ends, a receipt.
StoreFrees(x) ==
    /\ world[x] = "on" /\ world' = [world EXCEPT ![x] = "told"]
    /\ IF x = "receipt" THEN first' = Append(first, x) /\ UNCHANGED second
       ELSE second' = Append(second, x) /\ UNCHANGED first
    /\ UNCHANGED <<looked, queue, hand, ends, wills, change>>
    /\ KeepsThePlan

---------------------------------------------------------------------------
\* The clients: that of the Will dies, the other changes its subscriptions
\* and ends its connection. The administrator reloads the policy.
Dies ==
    /\ sess[1] = "up" /\ sess' = [sess EXCEPT ![1] = "asks"]
    /\ UNCHANGED <<lanes, queue, hand, conn, visit, settle, wills, others>>
    /\ KeepsThePlan
ChangeComes ==
    /\ change = "no" /\ conn = "up" /\ tries = 0 /\ hand' = TRUE
    /\ IF MayChange THEN change' = "sent" /\ UNCHANGED <<line, awaited>>
       ELSE change' = "line" /\ line' = Append(line, "change") /\ ChangeWaits
    /\ UNCHANGED <<lanes, tries, ends, wills, world>>
    /\ KeepsThePlan
ConnectionEnds ==
    /\ conn = "up" /\ change # "no" /\ conn' = "ended" /\ visit' = TRUE
    /\ UNCHANGED <<lanes, queue, hand, sess, settle, wills, others>>
    /\ KeepsThePlan
\* A message goes to the store, unless the routes may move. The box fills
\* with other things. A reload begins.
Begins(x) ==
    /\ world[x] = "later" /\ (x = "message" => Live(sess) = {} /\ ~Changing)
    /\ world' = [world EXCEPT ![x] = "on"]
    /\ UNCHANGED <<lanes, queue, hand, ends, wills, change>>
    /\ KeepsThePlan
ReloadEnds ==
    /\ Reloading /\ world' = Over("reload")
    /\ UNCHANGED <<lanes, queue, hand, ends, wills, change>>
    /\ KeepsThePlan

---------------------------------------------------------------------------
\* What the broker and the store do, all but the deadline. A collection of
\* receipts is with the store already.
Broker == \/ TriesTheHead \/ TakesFirst \/ LooksAtTheFirst \/ TakesSecond \/ ReadStarts
          \/ HandsOn \/ BoxEmpties \/ Visits \/ Settles \/ Plans
Store == \/ (\E e \in Ends : StoreEnds(e)) \/ StoreWill \/ StoreReads \/ StoreChanges
         \/ (\E x \in {"message", "release", "receipt"} : StoreFrees(x))
Goes == Broker \/ Store
\* What the clients and the administrator do. A place comes back when a
\* receiver acknowledges what it holds.
Outside == \/ (\E x \in Later : Begins(x)) \/ ReloadEnds
           \/ Dies \/ ChangeComes \/ ConnectionEnds
           \/ StoreFrees("place")
Finished == /\ will = "done" /\ flight = "no" /\ read = "no" /\ ~owed /\ line = <<>>
            /\ \A e \in Ends : sess[e] = "gone"
Done == Finished /\ ~ENABLED Goes /\ UNCHANGED vars
Next == \/ TriesTheHead \/ TakesFirst \/ LooksAtTheFirst \/ TakesSecond \/ ReadStarts \/ Retry
        \/ HandsOn \/ BoxEmpties \/ Visits \/ Settles \/ Plans
        \/ (\E e \in Ends : StoreEnds(e)) \/ StoreWill \/ StoreReads \/ StoreChanges
        \/ (\E x \in {"message", "release", "place", "receipt"} : StoreFrees(x))
        \/ Dies \/ ChangeComes \/ ConnectionEnds \/ (\E x \in Later : Begins(x)) \/ ReloadEnds
        \/ Done

Spec == Init /\ [][Next]_vars /\ WF_vars(Goes) /\ WF_vars(Outside)
SpecWithTheDeadline == Spec /\ WF_vars(Retry)

---------------------------------------------------------------------------
TypeOK ==
    /\ line \in {<<>>, <<"page">>, <<"change">>, <<"page", "change">>} /\ tries \in 0..Len(line)
    /\ (read = "line") = (line # <<>> /\ Head(line) = "page")
    /\ (change = "line") = (line # <<>> /\ line[Len(line)] = "change")
    /\ sess \in [Ends -> {"up", "unsettled", "asks", "box", "sent", "told", "gone"}]
    /\ conn \in {"up", "ended", "closed"} /\ will \in {"no", "due", "done"}
    /\ flight \in {"no", "box", "sent", "told"} /\ read \in {"no", "out", "back", "line"}
    /\ putOff \subseteq {"receipt", "routes", "place"} /\ Free >= 0
    /\ world \in [All \ {"change"} -> {"later", "on", "told", "over"}]
\* When the broker and the store have nothing more to do, nobody waits for
\* them: not in the line, nor in the box, nor for a visit or a plan. A Will
\* still waits only if what it waits for is still there.
StillInTheWay == \/ Reloading \/ ("place" \in putOff /\ On("place"))
                 \/ ("routes" \in putOff /\ On("routes"))
NobodyIsLeft == ~ENABLED Goes =>
    /\ line = <<>> /\ conn # "ended" /\ \A e \in Ends : sess[e] \in {"up", "gone"}
    /\ will = "due" => StillInTheWay
TheWillGoes == <>(will = "done")

---------------------------------------------------------------------------
NoReleaseBeforeTheRefusalWitness ==
    ~(freed /\ first # <<>> /\ Head(first) = "refused" /\ ~On("place"))
NoPageBehindAChangeWitness == ~(read = "line" /\ Changing /\ tries = 0)
NoPageBehindAnEndWitness == ~(line = <<"page", "change">> /\ Live(sess) \cap Moves # {})
NoPageWithoutRoomWitness == ~(read = "line" /\ Free = 0 /\ Live(sess) \cap Moves = {})
NoWaitForTheBoxWitness == ~(awaited /\ read = "line" /\ change = "line")
NoWillBehindAMessageWitness == ~(flight = "box" /\ sess[2] = "box" /\ On("message"))
NoEndBehindTheLineWitness == ~(held /\ sess[2] = "asks" /\ read = "line")
NoEndUnsettledWitness == ~(sess[2] = "unsettled" /\ flight # "no")
===============================================================================
