--------------------------- MODULE MReadAgain ---------------------------
(***************************************************************************)
(* MReadAgain: the core reads again messages whose content it gave back,   *)
(* while others end.                                                       *)
(*                                                                         *)
(* The page of a read and the answer of an end come by two roads, so in    *)
(* any order. A page may then show a message whose end the core knows.     *)
(* Taken as it is, the message would be sent again.                        *)
(*                                                                         *)
(* A place is [rev, id]: the revision of the commit, then the identity.    *)
(* The store orders by it. The core has the exact place of what a page     *)
(* showed. For a message claimed with its admission it knows no revision:  *)
(* it takes the greatest one that it holds, which is too low.              *)
(*                                                                         *)
(* One client, its messages at QoS 1, and no other connection.             *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Count,     \* the messages are 1..Count: their identities, in the order of admission
    Copies,    \* those that one SUBSCRIBE stores together: they share a revision
    Wills,     \* those whose command may pass the others
    Page,      \* the most messages in a page
    Window,    \* the most messages sent and not acknowledged
    GiveBacks, \* how many times contents are given back
    Rule,      \* "place-in-memory", "whole-revision" or "leaves-out"
    Mutation   \* "none" or the name of a planted defect

ASSUME /\ Count >= 2 /\ Copies \subseteq 1..Count /\ Wills \subseteq (1..Count) \ Copies
       /\ Page >= 1 /\ Window >= 1 /\ GiveBacks \in Nat
       /\ Rule \in {"place-in-memory", "whole-revision", "leaves-out"}
       /\ Mutation \in {"none", "begins-after-the-revision", "spares-the-same-revision",
                        "compares-no-identity", "leaves-nothing-out",
                        "a-void-page-is-not-asked-again"}

Messages == 1..Count

VARIABLES
    rev,     \* the last revision of the store
    store,   \* "none", "lane" (its command is on the way), "there" or "gone"
    place,   \* the place in the store
    row,     \* in the core: "none", "waits", "sent" or "ended" (the answer is on its road)
    mine,    \* the place that the core has for it
    full,    \* the messages that wait with their content
    times,   \* how many times it was sent
    cursor,  \* the reads have passed what stands up to this place
    owed,    \* the core owes a read
    read,    \* the read under way
    backs    \* how many times contents may still be given back

core == <<row, mine, full, times>>
vars == <<rev, store, place, core, cursor, owed, read, backs>>

Lowest == [rev |-> 0, id |-> 0]
Below(a, b) == a.rev < b.rev \/ (a.rev = b.rev /\ a.id < b.id)
Least(a, b) == IF Below(a, b) THEN a ELSE b
Greatest(places) == IF places = {} THEN Lowest
                    ELSE CHOOSE p \in places : \A q \in places : ~Below(p, q)
\* at: "no", "asked" or "read"; after: where it begins; rows: what the page shows; more:
\* rows are left behind them; void: not to be used; late: the messages stored meanwhile;
\* lost: contents were given back meanwhile; gone: the messages that ended meanwhile.
NoRead == [at |-> "no", after |-> Lowest, rows |-> {}, more |-> FALSE, void |-> FALSE,
           late |-> {}, lost |-> FALSE, gone |-> {}]

Init ==
    /\ rev = 0 /\ store = [m \in Messages |-> "none"] /\ place = [m \in Messages |-> Lowest]
    /\ row = [m \in Messages |-> "none"] /\ mine = [m \in Messages |-> Lowest] /\ full = {}
    /\ times = [m \in Messages |-> 0] /\ cursor = Lowest /\ owed = FALSE /\ read = NoRead
    /\ backs = GiveBacks

---------------------------------------------------------------------------
\* Admission. The copies of one SUBSCRIBE come together.
Together(m) == IF m \in Copies THEN Copies ELSE {m}
IsNext(m) == store[m] = "none" /\ \A n \in Messages : store[n] = "none" => m <= n
Alone(m) == store[m] = "lane" /\ row[m] = "none"

\* A message is stored alone: a page will show it.
StoredAlone(m) ==
    /\ IsNext(m) /\ store' = [n \in Messages |-> IF n \in Together(m) THEN "lane" ELSE store[n]]
    /\ UNCHANGED <<rev, place, core, cursor, owed, read, backs>>
\* The command that stores it claims it too. No read is owed nor under way, and no
\* message is on its way to the store alone.
Claimed(m) ==
    /\ IsNext(m) /\ m \notin Copies \cup Wills
    /\ ~owed /\ read.at = "no" /\ \A n \in Messages : ~Alone(n)
    /\ store' = [store EXCEPT ![m] = "lane"] /\ row' = [row EXCEPT ![m] = "waits"]
    /\ full' = full \cup {m}
    /\ mine' = [mine EXCEPT ![m] =
                   [rev |-> Greatest({mine[n] : n \in {o \in Messages : row[o] # "none"}}).rev,
                    id |-> m]]
    /\ UNCHANGED <<rev, place, times, cursor, owed, read, backs>>

\* The store does the commands in their order. That of a Will may pass the others.
Commits(m) ==
    /\ store[m] = "lane"
    /\ \A n \in Messages : store[n] = "lane" => m <= n \/ m \in Wills
    /\ rev' = rev + 1
    /\ store' = [n \in Messages |-> IF n \in Together(m) THEN "there" ELSE store[n]]
    /\ place' = [n \in Messages |-> IF n \in Together(m) THEN [rev |-> rev + 1, id |-> n]
                                    ELSE place[n]]
    /\ IF row[m] # "none" THEN UNCHANGED <<cursor, owed, read>>
       ELSE /\ owed' = TRUE
            /\ cursor' = IF cursor.id >= m THEN Lowest ELSE cursor
            /\ read' = IF read.at = "no" THEN read
                       ELSE [read EXCEPT !.late = @ \cup Together(m)]
    /\ UNCHANGED <<core, backs>>

---------------------------------------------------------------------------
\* The core sends in the order of the places that it has.
Rows(state) == {m \in Messages : row[m] = state}
Send(m) ==
    /\ row[m] = "waits" /\ m \in full /\ place[m] # Lowest
    /\ \A n \in Rows("waits") : ~Below(mine[n], mine[m])
    /\ Cardinality(Rows("sent")) < Window
    /\ row' = [row EXCEPT ![m] = "sent"] /\ full' = full \ {m}
    /\ times' = [times EXCEPT ![m] = @ + 1]
    /\ UNCHANGED <<rev, store, place, mine, cursor, owed, read, backs>>
\* The client acknowledges, in any order, and the store ends the message.
Ends(m) ==
    /\ row[m] = "sent" /\ row' = [row EXCEPT ![m] = "ended"]
    /\ store' = [store EXCEPT ![m] = "gone"]
    /\ UNCHANGED <<rev, place, mine, full, times, cursor, owed, read, backs>>

\* Whether a read that began after this place may show the message that ended. After a
\* whole revision the second test is always true: each end makes the page void.
MayShow(done, after) ==
    IF Mutation = "spares-the-same-revision" /\ after.id = 0 THEN done.rev > after.rev
    ELSE ~Below(done, after) \/ (done.id >= after.id /\ Mutation # "compares-no-identity")
\* The answer of an end reaches the core.
EndComes(m) ==
    /\ row[m] = "ended" /\ row' = [row EXCEPT ![m] = "none"]
    /\ mine' = [mine EXCEPT ![m] = Lowest]
    /\ read' = CASE read.at = "no" -> read
                 [] Rule = "leaves-out" -> [read EXCEPT !.gone = @ \cup {m}]
                 [] OTHER -> [read EXCEPT !.void = @ \/ MayShow(mine[m], read.after)]
    /\ UNCHANGED <<rev, store, place, full, times, cursor, owed, backs>>

\* Room is needed: from some message on, those that wait lose their content. A message
\* on its way to the store keeps it. The next read begins after the row before them.
Begins(before) ==
    CASE Mutation = "begins-after-the-revision" -> [rev |-> before.rev, id |-> Count + 1]
      [] Rule = "whole-revision" -> [rev |-> before.rev, id |-> 0]
      [] OTHER -> before
GivesBack ==
    /\ backs > 0 /\ backs' = backs - 1
    /\ \E m \in full :
        /\ store[m] = "there"
        /\ LET lack == {mine[n] : n \in Rows("waits") \ full} \cup {mine[m]}
               first == CHOOSE p \in lack : \A q \in lack : ~Below(q, p)
               before == Greatest({mine[n] : n \in {o \in Messages :
                                       row[o] # "none" /\ Below(mine[o], first)}})
           IN /\ full' = {n \in full : Below(mine[n], first) \/ store[n] = "lane"}
              /\ cursor' = Least(cursor, Begins(before))
    /\ owed' = TRUE
    /\ read' = IF read.at = "no" THEN read ELSE [read EXCEPT !.lost = TRUE]
    /\ UNCHANGED <<rev, store, place, row, mine, times>>

---------------------------------------------------------------------------
Asks ==
    /\ owed /\ read.at = "no" /\ owed' = FALSE
    /\ read' = [NoRead EXCEPT !.at = "asked", !.after = cursor]
    /\ UNCHANGED <<rev, store, place, core, cursor, backs>>
StoreReads ==
    /\ read.at = "asked"
    /\ LET behind == {m \in Messages : store[m] = "there" /\ Below(read.after, place[m])}
           shown == {m \in behind :
                       Cardinality({n \in behind : Below(place[n], place[m])}) < Page}
       IN read' = [read EXCEPT !.at = "read", !.rows = shown, !.more = (shown # behind)]
    /\ UNCHANGED <<rev, store, place, core, cursor, owed, backs>>
\* A message that the core has gets its content back if it waits. One that it does not
\* have is new for it, with its exact place.
PageComes ==
    /\ read.at = "read" /\ read' = NoRead
    /\ IF read.void
       THEN /\ owed' = (Mutation # "a-void-page-is-not-asked-again" \/ owed)
            /\ UNCHANGED <<core, cursor>>
       ELSE LET out == IF Rule = "leaves-out" /\ Mutation # "leaves-nothing-out"
                       THEN read.gone ELSE {}
                new == {m \in read.rows \ out : row[m] = "none"}
                last == Greatest({place[m] : m \in read.rows})
                missed == \/ read.lost
                          \/ \E m \in read.late \ read.rows : m <= last.id
            IN /\ row' = [m \in Messages |-> IF m \in new THEN "waits" ELSE row[m]]
               /\ mine' = [m \in Messages |-> IF m \in new THEN place[m] ELSE mine[m]]
               /\ full' = full \cup new \cup (read.rows \cap Rows("waits"))
               /\ cursor' = IF missed \/ read.rows = {} THEN cursor ELSE last
               /\ owed' = (read.more \/ read.lost \/ ~(read.late \subseteq read.rows))
               /\ UNCHANGED times
    /\ UNCHANGED <<rev, store, place, backs>>

Done == /\ \A m \in Messages : store[m] = "gone" /\ row[m] = "none"
        /\ ~owed /\ read.at = "no" /\ UNCHANGED vars

Next ==
    \/ \E m \in Messages : \/ StoredAlone(m) \/ Claimed(m) \/ Commits(m)
                           \/ Send(m) \/ Ends(m) \/ EndComes(m)
    \/ GivesBack \/ Asks \/ StoreReads \/ PageComes \/ Done

Spec == Init /\ [][Next]_vars
        /\ WF_vars(Asks) /\ WF_vars(StoreReads) /\ WF_vars(PageComes)
        /\ \A m \in Messages : /\ WF_vars(Commits(m)) /\ WF_vars(Send(m))
                               /\ WF_vars(Ends(m)) /\ WF_vars(EndComes(m))

---------------------------------------------------------------------------
TypeOK ==
    /\ store \in [Messages -> {"none", "lane", "there", "gone"}]
    /\ row \in [Messages -> {"none", "waits", "sent", "ended"}]
    /\ full \subseteq Rows("waits") /\ rev <= Count /\ owed \in BOOLEAN
    /\ \A m \in Messages : store[m] = "none" => row[m] = "none" /\ place[m] = Lowest
\* A message is sent once: the client has one connection only.
SentOnce == \A m \in Messages : times[m] <= 1
\* With no read owed nor under way, the core lacks nothing of what the store has.
NothingIsSkipped ==
    ~owed /\ read.at = "no" =>
        \A m \in Messages : store[m] = "there" => row[m] = "sent" \/ m \in full
\* The place that the core has is the exact one, or a lower one.
NeverTooHigh ==
    \A m \in Messages : row[m] # "none" /\ place[m] # Lowest => ~Below(place[m], mine[m])
\* The client gets the messages in the order of the store.
InOrder ==
    \A m, n \in Messages : times[m] > 0 /\ times[n] = 0 /\ place[n] # Lowest
                               => Below(place[m], place[n])
\* Each message that is stored ends.
EachOneGoes == \A m \in Messages : (store[m] = "there") ~> (store[m] = "gone")

---------------------------------------------------------------------------
\* Situations that must be reached.
\* The page shows a message whose end the core has.
NoEndBeforeThePageWitness ==
    ~(read.at = "read" /\ \E m \in read.rows : row[m] = "none" /\ times[m] > 0)
\* One copy is known, and another of the same revision has lost its content.
NoSharedRevisionWitness ==
    ~(\E m, n \in Copies : row[m] # "none" /\ row[n] = "waits" /\ n \notin full
                           /\ Below(mine[m], mine[n]) /\ owed)
\* A claimed message stands in the store behind the place where the read began, and
\* the place that the core has for it is before.
NoPlaceTooLowWitness ==
    ~(read.at = "read" /\ \E m \in read.rows : row[m] # "none" /\ Below(mine[m], read.after))
\* A Will was stored before a message claimed before it.
NoWillThatPassedWitness ==
    ~(\E m \in Wills, n \in Messages : n < m /\ row[n] # "none" /\ Below(place[m], place[n])
                                       /\ row[m] # "none")
=============================================================================
