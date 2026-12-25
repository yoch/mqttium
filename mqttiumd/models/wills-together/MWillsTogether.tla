------------------------ MODULE MWillsTogether ------------------------
(***************************************************************************)
(* MWillsTogether: several Wills with the store at once, beside the        *)
(* retained QoS 0 messages that share their commits.                       *)
(*                                                                         *)
(* The owner reads a page of the Wills that are due, and admits them one   *)
(* after the other, as it does the messages: each is a command of its own, *)
(* in the one lane of the writer. The writer commits together as many      *)
(* commands as it finds, whatever they are. So a commit is not a page: it  *)
(* may take half of one, and messages with it.                             *)
(*                                                                         *)
(* A commit may fail, and leaves nothing; or take place, and its answers   *)
(* are lost: every command in it is then unknown, until its own receipt is *)
(* asked for. One command alone may be refused, or left without an answer, *)
(* while the others are stored.                                            *)
(*                                                                         *)
(* One client reads everything at QoS 0, connected throughout. A Will is   *)
(* for it when the owner knows that it is stored: one that is not is       *)
(* published again. A message is for it at once. What is retained on a     *)
(* topic reaches it in the order of the commands: behind a Will without a  *)
(* last answer it waits in memory (`models/qos0-queue`). Nothing waits     *)
(* before its command.                                                     *)
(*                                                                         *)
(* Another reads the same at QoS 1. The commit that stores a Will claims   *)
(* its copy, with a packet identifier: it leaves with the answer. If there *)
(* is no room for one more, or if the outcome of an earlier claim is       *)
(* unknown, the copy is read from the store after the commit.              *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Wills,     \* 1..n, in the order in which they came due
    Kept,      \* those that are retained, all on one topic
    Messages,  \* how many retained QoS 0 messages come
    Group,     \* the most commands in one commit
    Most,      \* the most Wills without a last answer
    Faults,    \* how many commits, or commands, end without a sure answer
    Refusals,  \* how many Wills the store refuses for want of room
    Returns,   \* whether the client of Will 1 comes back
    Window,    \* how many Wills the reader at QoS 1 may have, claimed or not acknowledged; 0: there is no such reader
    Removes,   \* whether the user of Will 1 may lose its access, and its Will with it
    Mutation   \* "none" or the name of a planted defect

ASSUME /\ Wills = 1..Cardinality(Wills) /\ Kept \subseteq Wills
       /\ Messages < 10 /\ Cardinality(Wills) < 10
       /\ Returns \in BOOLEAN /\ Removes \in BOOLEAN
       /\ Mutation \in {"none", "GivesBeforeTheAnswer", "ForgetsTheUnknown", "WillPassesWill",
                        "MessagePassesWill", "AsksOnlyTheStore", "AnotherLane",
                        "TakesARowAgain", "ForgetsTheRefused", "UnknownHoldsAll",
                        "OldMessageComesBack", "RefusalWakesNobody", "ReadsThemAll",
                        "RefusedKeepsItsClaim", "ReadsBesideAnUnknown"}

VARIABLES
    list,     \* the commands without a last answer, in their order of admission: [id, ph, out]
    lane,     \* what the writer has yet to serve: [what, id]
    replies,  \* its answers, that the owner has yet to take: [id, says]
    page,     \* the Wills read and not admitted yet
    reading,  \* a read is in the lane
    owed,     \* a read is owed
    retry,    \* the deadline runs after which the Wills refused are read again
    open,     \* what is retained and has not reached the reader, in the order of the commands:
              \* [id, known], known once it is for the reader
    rows,     \* the Wills in the store, not published yet
    saved,    \* the messages stored
    value,    \* what the store holds as the value of the topic of Kept
    given,    \* how many times the reader got each Will
    last,     \* what the reader got last, of what is retained on that topic
    said,     \* the messages that came
    client,   \* the client of Will 1
    passed,   \* a message of its new session reached the reader before its Will
    removed,  \* Will 1 was removed from the store, published by nobody
    \* The reader at QoS 1:
    claimed,  \* the Wills without a last answer that have a claim for it
    held,     \* those stored whose copy waits behind a claim of unknown outcome
    late,     \* those stored without a claim: their copy is still to be read
    flight,   \* those that it has not acknowledged
    got,      \* how many times it got each
    final,     \* what it got last, of what is retained on the topic of Kept
    ahead,    \* it got a message of the new session of client 1 before its Will
    faults, refusals

owner == <<list, page, reading, owed, retry, open>>
store == <<rows, saved, value>>
reader == <<given, last>>
atQos1 == <<claimed, held, late, flight, got, final, ahead>>
budget == <<faults, refusals>>
vars == <<owner, lane, replies, store, reader, said, client, passed, removed, atQos1, budget>>

IsWill(i) == i \in Wills
Message(n) == 10 + n
\* A Will that is not retained has no order with the others: 0.
Topic(i) == IF IsWill(i) /\ i \notin Kept THEN 0 ELSE 1
Same(i, j) == Topic(i) # 0 /\ Topic(i) = Topic(j)
Ids(seq) == {seq[k].id : k \in 1..Len(seq)}
Range(seq) == {seq[k] : k \in 1..Len(seq)}
Place(i) == CHOOSE k \in 1..Len(list) : list[k].id = i
Phase(i) == list[Place(i)].ph
WillsHeld == Ids(list) \cap Wills
\* They have had no answer yet at all.
Awaited == {i \in WillsHeld : Phase(i) = "sent"}
RECURSIVE Sorted(_)
Sorted(set) == IF set = {} THEN <<>>
               ELSE LET least == CHOOSE i \in set : \A j \in set : i <= j
                    IN <<least>> \o Sorted(set \ {least})

Init ==
    /\ list = <<>> /\ lane = <<>> /\ replies = <<>> /\ page = <<>>
    /\ reading = FALSE /\ owed = TRUE /\ retry = FALSE /\ open = <<>>
    /\ rows = Wills /\ saved = {} /\ value = 0
    /\ given = [w \in Wills |-> 0] /\ last = 0 /\ said = 0
    /\ client = "away" /\ passed = FALSE /\ removed = FALSE
    /\ claimed = {} /\ held = {} /\ late = {} /\ flight = {}
    /\ got = [w \in Wills |-> 0] /\ final = 0 /\ ahead = FALSE
    /\ faults = Faults /\ refusals = Refusals

---------------------------------------------------------------------------
\* The owner.
Admit(i) == /\ list' = Append(list, [id |-> i, ph |-> "sent", out |-> FALSE])
            /\ LET command == [what |-> "store", id |-> i]
               IN lane' = IF Mutation = "AnotherLane" /\ IsWill(i) THEN <<command>> \o lane
                          ELSE Append(lane, command)
\* `seq` once those at its head that are for the reader have reached it.
RECURSIVE Known(_)
Known(seq) == IF seq = <<>> \/ ~Head(seq).known THEN 0 ELSE 1 + Known(Tail(seq))
Reaches(seq) ==
    LET n == Known(seq)
        gone == {seq[k].id : k \in 1..n}
    IN /\ open' = SubSeq(seq, n + 1, Len(seq))
       /\ given' = [w \in Wills |-> IF w \in gone THEN given[w] + 1 ELSE given[w]]
       /\ last' = IF n = 0 THEN last ELSE seq[n].id
Marked(i) == [k \in 1..Len(open) |-> IF open[k].id = i THEN [open[k] EXCEPT !.known = TRUE]
                                     ELSE open[k]]
\* It passes what is before it.
Passes(i) == /\ open' = SelectSeq(open, LAMBDA e : e.id # i) /\ last' = i
             /\ given' = IF IsWill(i) THEN [given EXCEPT ![i] = @ + 1] ELSE given
\* The Will i is stored.
Give(i) == IF i \notin Kept
           THEN given' = [given EXCEPT ![i] = @ + 1] /\ UNCHANGED <<last, open>>
           ELSE IF Mutation = "WillPassesWill" THEN Passes(i) ELSE Reaches(Marked(i))
\* It is not.
Drop(i) == Reaches(SelectSeq(open, LAMBDA e : e.id # i))

\* The reader at QoS 1. What is retained at QoS 0 reaches it as it does the other
\* one: `Reaches`, for what is no Will.
Unsure(claims, l) == \E k \in 1..Len(l) : l[k].id \in claims /\ l[k].ph # "sent"
Taken == Cardinality(claimed \cup held \cup flight)
Claims(w) == /\ Mutation # "ReadsThemAll" /\ Taken < Window /\ late = {}
             /\ ~Unsure(claimed, list)
\* It gets those of `some`, stored and claimed.
Sent(some, seq) ==
    LET n == Known(seq)
        its == {k \in 1..n : seq[k].id \in some \/ ~IsWill(seq[k].id)}
    IN /\ got' = [w \in Wills |-> IF w \in some THEN got[w] + 1 ELSE got[w]]
       /\ final' = IF its = {} THEN final ELSE seq[CHOOSE k \in its : \A l \in its : l <= k].id
\* The Will i has its last answer.
Ended(i, stored) ==
    LET claims == IF ~stored /\ Mutation = "RefusedKeepsItsClaim" THEN claimed ELSE claimed \ {i}
        ready == held \cup (IF stored THEN claimed \cap {i} ELSE {})
        waits == Unsure(claims, SelectSeq(list, LAMBDA e : e.id # i))
        goes == IF waits THEN {} ELSE ready
        queue == IF ~stored THEN SelectSeq(open, LAMBDA e : e.id # i)
                 ELSE IF i \in Kept THEN Marked(i) ELSE <<>>
    IN IF Window = 0 THEN UNCHANGED atQos1 ELSE
       /\ claimed' = claims /\ held' = ready \ goes /\ flight' = flight \cup goes
       /\ late' = IF stored /\ i \notin claimed THEN late \cup {i} ELSE late
       /\ Sent(goes, queue) /\ UNCHANGED ahead

MessageComes ==
    /\ said < Messages /\ said' = said + 1
    /\ LET i == Message(said + 1)
       IN /\ Admit(i)
          /\ IF Mutation = "MessagePassesWill" THEN Passes(i)
             ELSE Reaches(Append(open, [id |-> i, known |-> TRUE]))
          /\ IF Window = 0 THEN UNCHANGED <<got, final>>
             ELSE Sent({}, Append(open, [id |-> i, known |-> TRUE]))
    /\ UNCHANGED <<replies, page, reading, owed, retry, store, client, passed, removed, claimed,
                   held, late, flight, ahead, budget>>

\* One read at a time, once every Will sent has a first answer. One whose
\* outcome is unknown does not hold it.
CanRead == /\ owed /\ ~reading /\ page = <<>>
           /\ Awaited = {} /\ Cardinality(WillsHeld) < Most
           /\ ~(Mutation = "UnknownHoldsAll" /\ WillsHeld # {})
ReadGoes ==
    /\ CanRead /\ reading' = TRUE /\ owed' = FALSE
    /\ lane' = Append(lane, [what |-> "read", id |-> 0])
    /\ UNCHANGED <<list, page, retry, open, replies, store, reader, said, client, passed, removed, atQos1,
                   budget>>

\* The first Will of the page. One without a last answer is passed over: its
\* row may still be there.
PlanWill ==
    /\ page # <<>>
    /\ LET w == Head(page) IN
       IF w \in WillsHeld /\ Mutation # "TakesARowAgain"
       THEN page' = Tail(page) /\ UNCHANGED <<list, lane, owed, open, reader, claimed>>
       ELSE IF Cardinality(WillsHeld) >= Most
       THEN page' = <<>> /\ owed' = TRUE /\ UNCHANGED <<list, lane, open, reader, claimed>>
       ELSE /\ page' = Tail(page) /\ Admit(w) /\ UNCHANGED owed
            /\ claimed' = IF Claims(w) THEN claimed \cup {w} ELSE claimed
            /\ IF w \in Kept
               THEN Reaches(Append(open, [id |-> w, known |-> Mutation = "GivesBeforeTheAnswer"]))
               ELSE IF Mutation = "GivesBeforeTheAnswer" THEN Give(w) ELSE UNCHANGED <<open,
                                                                                       reader>>
    /\ UNCHANGED <<reading, retry, replies, store, said, client, passed, removed, held, late,
                   flight, got, final, ahead, budget>>

\* A command has its last answer. Stored, it ends the older ones of its topic
\* that are not: they are not issued again.
Decided(i, stored) ==
    LET ends(e) == stored /\ Same(e.id, i) /\ Mutation # "OldMessageComesBack"
        older == SelectSeq(SubSeq(list, 1, Place(i) - 1), LAMBDA e : ~(ends(e) /\ e.ph = "fenced"))
    IN [k \in 1..Len(older) |-> [older[k] EXCEPT !.out = @ \/ ends(older[k])]]
       \o SubSeq(list, Place(i) + 1, Len(list))
SetPhase(i, ph) == [list EXCEPT ![Place(i)].ph = ph]
TakeReply ==
    /\ replies # <<>> /\ replies' = Tail(replies)
    /\ LET i == Head(replies).id
           says == IF Head(replies).says = "unknown" /\ Mutation = "ForgetsTheUnknown" /\ IsWill(i)
                   THEN "no" ELSE Head(replies).says
       IN /\ CASE i \notin Ids(list) -> UNCHANGED <<list, open, retry, reader, client>>
               [] i \in Ids(list) /\ says = "unknown" ->
                 list' = SetPhase(i, "unknown") /\ UNCHANGED <<open, retry, reader, client>>
               [] i \in Ids(list) /\ IsWill(i) /\ says = "yes" ->
                 /\ list' = Decided(i, TRUE) /\ UNCHANGED retry
                 /\ IF Mutation = "GivesBeforeTheAnswer" THEN UNCHANGED <<open, reader>> ELSE
                                                                          Give(i)
                 /\ client' = IF i = 1 /\ client = "waits" THEN "asks" ELSE client
               [] i \in Ids(list) /\ IsWill(i) /\ says = "no" ->
                 /\ list' = Decided(i, FALSE) /\ Drop(i)
                 /\ client' = IF i = 1 /\ client = "waits" /\ Mutation # "RefusalWakesNobody"
                              THEN "asks" ELSE client
                 /\ retry' = (retry \/ Mutation # "ForgetsTheRefused")
               [] i \in Ids(list) /\ ~IsWill(i) /\ says = "yes" ->
                 list' = Decided(i, TRUE) /\ UNCHANGED <<open, retry, reader, client>>
               [] i \in Ids(list) /\ ~IsWill(i) /\ says = "no" ->
                 /\ list' = IF list[Place(i)].out THEN Decided(i, FALSE) ELSE SetPhase(i, "fenced")
                 /\ UNCHANGED <<open, retry, reader, client>>
          /\ IF i \in Ids(list) /\ IsWill(i) /\ says # "unknown" THEN Ended(i, says = "yes")
             ELSE UNCHANGED atQos1
    /\ UNCHANGED <<lane, page, reading, owed, store, said, passed, removed, budget>>

\* After a delay, the receipt of a command of unknown outcome is asked for;
\* if there is none, the store fences the command.
AskReceipt(i) ==
    /\ i \in Ids(list) /\ Phase(i) = "unknown" /\ list' = SetPhase(i, "asked")
    /\ lane' = Append(lane, [what |-> "receipt", id |-> i])
    /\ UNCHANGED <<replies, page, reading, owed, retry, open, store, reader, said, client,
                   passed, removed, atQos1, budget>>
\* A message that was fenced is issued again: the oldest first, once the
\* later commands of its topic have their answer.
SendAgain(i) ==
    /\ i \in Ids(list) /\ ~IsWill(i) /\ Phase(i) = "fenced"
    /\ \A k \in 1..Len(list) : Same(list[k].id, i) /\ k # Place(i) =>
           IF k < Place(i) THEN list[k].ph # "fenced" ELSE list[k].ph = "fenced"
    /\ list' = SetPhase(i, "sent") /\ lane' = Append(lane, [what |-> "store", id |-> i])
    /\ UNCHANGED <<replies, page, reading, owed, retry, open, store, reader, said, client,
                   passed, removed, atQos1, budget>>
Retry == /\ retry /\ retry' = FALSE /\ owed' = TRUE
         /\ UNCHANGED <<list, page, reading, open, lane, replies, store, reader, said, client,
                        passed, removed, atQos1, budget>>

---------------------------------------------------------------------------
\* The writer and the store.
Stored(i) == IF IsWill(i) THEN i \notin rows /\ ~(i = 1 /\ removed) ELSE i \in saved
\* The first commands of the lane that one commit may take.
RECURSIVE Run(_)
Run(seq) == IF seq = <<>> \/ Head(seq).what # "store" THEN 0 ELSE 1 + Run(Tail(seq))
\* `one` is the command that has an answer of its own, `alone`.
Commit(n, how, one, alone) ==
    LET ids == [k \in 1..n |-> lane[k].id]
        done == {i \in Range(ids) : how # "fails" /\ i # one /\ (IsWill(i) => i \in rows)}
        kept == SelectSeq(ids, LAMBDA i : i \in done /\ Topic(i) = 1)
        says(i) == CASE how # "answers" -> "unknown" [] how = "answers" /\ i = one -> alone
                     [] OTHER -> IF i \in done THEN "yes" ELSE "no"
    IN /\ rows' = rows \ done /\ saved' = saved \cup (done \ Wills)
       /\ value' = IF kept = <<>> THEN value ELSE kept[Len(kept)]
       /\ replies' = replies \o [k \in 1..n |-> [id |-> ids[k], says |-> says(ids[k])]]
       /\ lane' = SubSeq(lane, n + 1, Len(lane))
GroupCommits ==
    /\ \E n \in 1..(IF Run(lane) < Group THEN Run(lane) ELSE Group) :
        LET ids == {lane[k].id : k \in 1..n} IN
        \/ Commit(n, "answers", 0, "") /\ UNCHANGED budget
        \/ /\ faults > 0 /\ faults' = faults - 1 /\ UNCHANGED refusals
           /\ \/ \E how \in {"fails", "is lost"} : Commit(n, how, 0, "")
              \/ n > 1 /\ \E one \in ids : Commit(n, "answers", one, "unknown")
        \/ /\ refusals > 0 /\ refusals' = refusals - 1 /\ UNCHANGED faults
           /\ \E one \in ids \cap rows : Commit(n, "answers", one, "no")
    /\ UNCHANGED <<owner, reader, said, client, passed, removed, atQos1>>
ServeRead ==
    /\ lane # <<>> /\ Head(lane).what = "read" /\ lane' = Tail(lane)
    /\ page' = Sorted(rows) /\ reading' = FALSE
    /\ UNCHANGED <<list, owed, retry, open, replies, store, reader, said, client, passed, removed, atQos1,
                   budget>>
ServeReceipt ==
    /\ lane # <<>> /\ Head(lane).what = "receipt" /\ lane' = Tail(lane)
    /\ replies' = Append(replies, [id |-> Head(lane).id,
                                   says |-> IF Stored(Head(lane).id) THEN "yes" ELSE "no"])
    /\ UNCHANGED <<owner, store, reader, said, client, passed, removed, atQos1, budget>>

\* The next page of what the store has for it.
ReadsLate ==
    /\ late # {} /\ Taken < Window /\ held = {}
    /\ (Unsure(claimed, list) => Mutation = "ReadsBesideAnUnknown")
    /\ LET unsure == IF Mutation # "ReadsBesideAnUnknown" THEN {}
                     ELSE {w \in claimed : Stored(w)}
           w == CHOOSE i \in late : \A j \in late : i <= j
       IN /\ late' = late \ {w} /\ flight' = flight \cup {w} \cup unsure
          /\ got' = [i \in Wills |-> IF i \in {w} \cup unsure THEN got[i] + 1 ELSE got[i]]
          /\ final' = IF w \in Kept THEN w ELSE final
    /\ UNCHANGED <<owner, lane, replies, store, reader, said, client, passed, removed, claimed,
                   held, ahead, budget>>
Acknowledged ==
    /\ \E w \in flight : flight' = flight \ {w}
    /\ UNCHANGED <<owner, lane, replies, store, reader, said, client, passed, removed, claimed,
                   held, late, got, final, ahead, budget>>

---------------------------------------------------------------------------
\* The client of Will 1 comes back. Its session opens once the store has its
\* Will no more, and the owner holds it no more: the store may have published
\* it, and the reader not have it yet. It asks again when its Will has gone.
ClientAsks ==
    /\ Returns /\ client \in {"away", "asks"}
    /\ client' = IF 1 \in rows \/ (1 \in WillsHeld /\ Mutation # "AsksOnlyTheStore") THEN "waits"
                 ELSE "open"
    /\ UNCHANGED <<owner, lane, replies, store, reader, said, passed, removed, atQos1, budget>>
\* Its user loses its access: the end of a session of this user takes Will 1 out
\* of the store, once every Will sent has a first answer. A page read before is
\* read again. Its answer lets the clients that wait ask again.
WillIsRemoved ==
    /\ Removes /\ 1 \in rows /\ Awaited = {} /\ page = <<>>
    /\ rows' = rows \ {1} /\ removed' = TRUE
    /\ client' = IF client = "waits" THEN "asks" ELSE client
    /\ UNCHANGED <<owner, lane, replies, saved, value, reader, said, passed, atQos1, budget>>
\* It waited too long: it is refused, and will try again.
ClientIsRefused ==
    /\ client = "waits" /\ client' = "away"
    /\ UNCHANGED <<owner, lane, replies, store, reader, said, passed, removed, atQos1, budget>>
\* A message of the new session on the topic of its Will, not retained. It waits
\* behind that Will if this one waits for the reader (`models/qos0-queue`).
ClientPublishes ==
    /\ client = "open" /\ client' = "said"
    /\ passed' = (given[1] = 0 /\ 1 \notin Ids(open) /\ ~removed)
    /\ ahead' = (Window > 0 /\ got[1] = 0 /\ 1 \notin Ids(open) /\ ~removed)
    /\ UNCHANGED <<owner, lane, replies, store, reader, said, removed, claimed, held, late, flight,
                   got, final, budget>>

Quiet == /\ lane = <<>> /\ replies = <<>> /\ page = <<>> /\ list = <<>> /\ ~owed /\ ~retry
         /\ said = Messages /\ (Returns => client = "said") /\ late = {} /\ flight = {}
Done == Quiet /\ UNCHANGED vars

Receipts == \E i \in Ids(list) : AskReceipt(i)
Again == \E i \in Ids(list) : SendAgain(i)
Broker == \/ ReadGoes \/ PlanWill \/ TakeReply \/ Retry \/ Again
          \/ GroupCommits \/ ServeRead \/ ServeReceipt
\* It reads, and answers what it gets.
Other == ReadsLate \/ Acknowledged
Next == \/ ReadGoes \/ PlanWill \/ TakeReply \/ Retry \/ Again
        \/ GroupCommits \/ ServeRead \/ ServeReceipt
        \/ Receipts \/ MessageComes \/ ClientAsks \/ ClientIsRefused \/ ClientPublishes
        \/ WillIsRemoved \/ ReadsLate \/ Acknowledged
        \/ Done

\* Nothing is assumed of the messages. The client tries again for ever.
Spec == Init /\ [][Next]_vars /\ WF_vars(Broker) /\ WF_vars(Receipts) /\ WF_vars(ClientAsks)
        /\ WF_vars(Other)
\* The delay before a receipt is asked for lasts for ever.
SpecSlow == Init /\ [][Next]_vars /\ WF_vars(Broker)

---------------------------------------------------------------------------
TypeOK ==
    /\ \A k \in 1..Len(list) : list[k].ph \in {"sent", "unknown", "asked", "fenced"}
    /\ rows \subseteq Wills /\ given \in [Wills -> 0..2]
    /\ client \in {"away", "asks", "waits", "open", "said"}
    /\ faults \in 0..Faults /\ refusals \in 0..Refusals
\* A Will has one command at most without a last answer.
OneCommandEach == \A k, l \in 1..Len(list) : list[k].id = list[l].id => k = l
WithinTheTable == Cardinality(WillsHeld) <= Most
\* The store has it, or the owner is about to know, or it is for the reader; or
\* its user lost its access.
NoWillIsLost == \A w \in Wills : \/ w \in rows \/ w \in WillsHeld \/ given[w] > 0
                                 \/ [id |-> w, known |-> TRUE] \in Range(open)
                                 \/ w = 1 /\ removed
NoWillComesTwice == \A w \in Wills : given[w] < 2
\* Once every command of the topic has its last answer, the reader ends on
\* the value that the store has, whoever wrote it.
ReaderEndsOnTheValue == (\A i \in Ids(list) : Topic(i) # 1) => last = value
\* A Will goes before what its client says in its next session.
OwnWillFirst == ~passed
\* The reader at QoS 1. A claim has its command, and the identifiers are within
\* the window.
AClaimHasItsCommand == claimed \subseteq WillsHeld /\ Taken <= Window
NoCopyComesTwice == \A w \in Wills : got[w] < 2
\* If its window is never full and no answer is lost, it gets the Will of a client
\* before what this client says next, and ends on the value that the store has.
OwnWillFirstAtQos1 == ~ahead
TheOtherEndsOnTheValue == (\A i \in Ids(list) : Topic(i) # 1) => final = value
\* A client waits for a Will that is somewhere: what waits for nothing is woken
\* by nothing.
NobodyWaitsForNothing == client = "waits" => 1 \in rows \cup WillsHeld
\* What waits for the reader waits for a Will without a last answer.
OnlyAWillHoldsACopy == open # <<>> => ~Head(open).known /\ Head(open).id \in WillsHeld

EveryCopyComes == \A w \in Wills : <>(got[w] = 1 \/ (w = 1 /\ removed))
EveryWillComes == \A w \in Wills : <>(given[w] = 1 \/ (w = 1 /\ removed))
\* The outcome of one may stay unknown for ever: the Wills that are not
\* retained come.
TheOthersCome == \A w \in Wills \ Kept : <>(given[w] = 1 \/ w \in WillsHeld)
\* A client that is refused and tries again gets in.
TheClientGetsIn == Returns => <>(client \in {"open", "said"})

---------------------------------------------------------------------------
\* Situations that must be reached.
Pair(k, one, two) == replies[k].says = one /\ replies[k + 1].says = two
NoTwoWillsInACommitWitness ==
    ~(\E k \in 1..Len(replies) - 1 : {replies[k].id, replies[k + 1].id} \subseteq Wills
                                     /\ Pair(k, "yes", "yes"))
\* A message and a Will of its topic in one commit that failed.
NoFailureTogetherWitness ==
    ~(\E k \in 1..Len(replies) - 1 : ~IsWill(replies[k].id) /\ Pair(k, "unknown", "unknown")
                                     /\ replies[k + 1].id \in Kept \cap rows)
\* One Will of a commit is refused, and the next one is stored.
NoRefusalAloneWitness ==
    ~(\E k \in 1..Len(replies) - 1 : {replies[k].id, replies[k + 1].id} \subseteq Wills
                                     /\ Pair(k, "no", "yes"))
\* A page of which a part is stored and the rest still in the lane.
NoPageInTwoWitness ==
    ~(\E w \in Awaited \ rows : \E k \in 1..Len(lane) : lane[k].id \in Awaited \cap rows)
\* A stored Will, then a message, wait for a Will of unknown outcome.
NoWillBehindWitness == ~(Len(open) = 3 /\ open[2].known /\ IsWill(open[2].id)
                         /\ Phase(open[1].id) = "unknown")
\* A read finds the row of a Will of unknown outcome.
NoRowPassedOverWitness == ~(page # <<>> /\ Head(page) \in WillsHeld)
\* The store has published the Will of a client that asks, and the reader does
\* not have it yet.
NoAnswerOnItsWayWitness == ~(client = "waits" /\ 1 \notin rows /\ given[1] = 0)
\* A message kept since before a Will of its topic, that the Will has ended.
NoOldMessageEndedWitness == ~(said > 0 /\ list = <<>> /\ value \in Kept /\ saved = {})
\* Two retained Wills of one topic, the older one stored last.
NoOlderValueWitness == ~(value = 1 /\ given[2] = 1 /\ given[1] = 1 /\ list = <<>>)
\* The reader at QoS 1: a stored copy waits behind a claim of unknown outcome.
NoCopyBehindAnUnknownWitness == held = {}
\* Its window is full, and a Will is stored without a claim.
NoFullWindowWitness == ~(late # {} /\ Taken = Window)
=============================================================================
