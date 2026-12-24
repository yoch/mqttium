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
(* One client reads everything at QoS 0, connected throughout. It gets a   *)
(* message when it is admitted, and a Will when the owner knows that it is *)
(* stored: a Will that is not stored is published again.                   *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Wills,     \* 1..n, in the order in which they came due
    Kept,      \* those that are retained, all on one topic
    Messages,  \* how many retained QoS 0 messages come
    Elsewhere, \* those of them on a topic that no Will has; the others are on that of Kept
    Group,     \* the most commands in one commit
    Most,      \* the most Wills without a last answer
    Faults,    \* how many commits, or commands, end without a sure answer
    Refusals,  \* how many Wills the store refuses for want of room
    Returns,   \* whether the client of Will 1 comes back
    Mutation   \* "none" or the name of a planted defect

ASSUME /\ Wills = 1..Cardinality(Wills) /\ Kept \subseteq Wills
       /\ Messages < 10 /\ Cardinality(Wills) < 10 /\ Elsewhere \subseteq 1..Messages
       /\ Returns \in BOOLEAN
       /\ Mutation \in {"none", "GivesBeforeTheAnswer", "ForgetsTheUnknown", "TwoOnOneTopic",
                        "MessagePassesWill", "WaitsForAnyWill", "AsksOnlyTheStore", "AnotherLane",
                        "TakesARowAgain", "ForgetsTheRefused", "ForgetsWhoWaits",
                        "UnknownHoldsAll", "OldMessageComesBack"}

VARIABLES
    list,     \* the commands without a last answer, in their order of admission: [id, ph, out]
    lane,     \* what the writer has yet to serve: [what, id]
    replies,  \* its answers, that the owner has yet to take: [id, says]
    page,     \* the Wills read and not admitted yet
    reading,  \* a read is in the lane
    owed,     \* a read is owed
    retry,    \* the deadline runs after which the Wills refused are read again
    behind,   \* a Will was put off for its topic: it is read again once that topic is free
    rows,     \* the Wills in the store, not published yet
    saved,    \* the messages stored
    value,    \* what the store holds as the value of the topic of Kept
    given,    \* how many times the reader got each Will
    last,     \* what the reader got last, of what is retained on that topic
    said,     \* the messages that came
    client,   \* the client of Will 1
    passed,   \* a message of its new session reached the reader before its Will
    faults, refusals

owner == <<list, page, reading, owed, retry, behind>>
store == <<rows, saved, value>>
reader == <<given, last>>
budget == <<faults, refusals>>
vars == <<owner, lane, replies, store, reader, said, client, passed, budget>>

IsWill(i) == i \in Wills
Message(n) == 10 + n
\* A Will that is not retained has no order with the others: 0.
Topic(i) == IF IsWill(i) THEN (IF i \in Kept THEN 1 ELSE 0)
            ELSE IF i - 10 \in Elsewhere THEN 2 ELSE 1
Same(i, j) == Topic(i) # 0 /\ Topic(i) = Topic(j)
Ids(seq) == {seq[k].id : k \in 1..Len(seq)}
Range(seq) == {seq[k] : k \in 1..Len(seq)}
Place(i) == CHOOSE k \in 1..Len(list) : list[k].id = i
Phase(i) == list[Place(i)].ph
WillsHeld == Ids(list) \cap Wills
\* They have had no answer yet at all.
Awaited == {i \in WillsHeld : Phase(i) = "sent"}
\* The retained Wills of the topic of i.
WillsOn(i) == {w \in WillsHeld : Same(w, i)}
RECURSIVE Sorted(_)
Sorted(set) == IF set = {} THEN <<>>
               ELSE LET least == CHOOSE i \in set : \A j \in set : i <= j
                    IN <<least>> \o Sorted(set \ {least})

Init ==
    /\ list = <<>> /\ lane = <<>> /\ replies = <<>> /\ page = <<>>
    /\ reading = FALSE /\ owed = TRUE /\ retry = FALSE /\ behind = FALSE
    /\ rows = Wills /\ saved = {} /\ value = 0
    /\ given = [w \in Wills |-> 0] /\ last = 0 /\ said = 0
    /\ client = "away" /\ passed = FALSE
    /\ faults = Faults /\ refusals = Refusals

---------------------------------------------------------------------------
\* The owner.
Admit(i) == /\ list' = Append(list, [id |-> i, ph |-> "sent", out |-> FALSE])
            /\ LET command == [what |-> "store", id |-> i]
               IN lane' = IF Mutation = "AnotherLane" /\ IsWill(i) THEN <<command>> \o lane
                          ELSE Append(lane, command)
Give(i) == /\ given' = [given EXCEPT ![i] = @ + 1]
           /\ last' = IF i \in Kept THEN i ELSE last

\* A message waits for a retained Will of its topic: the reader gets that
\* Will after its commit, and the message at once. It waits for nothing else.
HoldsMessage(i) == CASE Mutation = "MessagePassesWill" -> FALSE
                     [] Mutation = "WaitsForAnyWill" -> WillsHeld # {}
                     [] OTHER -> WillsOn(i) # {}
MessageComes ==
    /\ said < Messages /\ said' = said + 1
    /\ LET i == Message(said + 1)
       IN ~HoldsMessage(i) /\ Admit(i) /\ last' = IF Topic(i) = 1 THEN i ELSE last
    /\ UNCHANGED <<replies, page, reading, owed, retry, behind, store, given, client, passed,
                   budget>>

\* One read at a time, once every Will sent has a first answer. One whose
\* outcome is unknown does not hold it.
CanRead == /\ owed /\ ~reading /\ page = <<>>
           /\ Awaited = {} /\ Cardinality(WillsHeld) < Most
           /\ ~(Mutation = "UnknownHoldsAll" /\ WillsHeld # {})
ReadGoes ==
    /\ CanRead /\ reading' = TRUE /\ owed' = FALSE /\ behind' = FALSE
    /\ lane' = Append(lane, [what |-> "read", id |-> 0])
    /\ UNCHANGED <<list, page, retry, replies, store, reader, said, client, passed, budget>>

\* The first Will of the page. One without a last answer is passed over: its
\* row may still be there. A Will of the topic of another ends the page if that
\* one is about to be answered, and is put off alone if its outcome is unknown.
PlanWill ==
    /\ page # <<>>
    /\ LET w == Head(page)
           ahead == IF Mutation = "TwoOnOneTopic" THEN {} ELSE WillsOn(w)
       IN IF w \in WillsHeld /\ Mutation # "TakesARowAgain"
          THEN page' = Tail(page) /\ UNCHANGED <<list, lane, owed, behind, reader>>
          ELSE IF Cardinality(WillsHeld) >= Most \/ ahead \cap Awaited # {}
          THEN page' = <<>> /\ owed' = TRUE /\ UNCHANGED <<list, lane, behind, reader>>
          ELSE IF ahead # {}
          THEN /\ page' = Tail(page) /\ behind' = (Mutation # "ForgetsWhoWaits")
               /\ UNCHANGED <<list, lane, owed, reader>>
          ELSE /\ page' = Tail(page) /\ Admit(w) /\ UNCHANGED <<owed, behind>>
               /\ IF Mutation = "GivesBeforeTheAnswer" THEN Give(w) ELSE UNCHANGED reader
    /\ UNCHANGED <<reading, retry, replies, store, said, client, passed, budget>>

\* A command has its last answer. Stored, it ends the older ones of its topic
\* that are not: they are not issued again.
Decided(i, stored) ==
    LET ends(e) == stored /\ Same(e.id, i) /\ Mutation # "OldMessageComesBack"
        older == SelectSeq(SubSeq(list, 1, Place(i) - 1), LAMBDA e : ~(ends(e) /\ e.ph = "fenced"))
    IN [k \in 1..Len(older) |-> [older[k] EXCEPT !.out = @ \/ ends(older[k])]]
       \o SubSeq(list, Place(i) + 1, Len(list))
SetPhase(i, ph) == [list EXCEPT ![Place(i)].ph = ph]
Leaves(i) == /\ owed' = (owed \/ (behind /\ i \in Kept))
             /\ behind' = (behind /\ i \notin Kept)
TakeReply ==
    /\ replies # <<>> /\ replies' = Tail(replies)
    /\ LET i == Head(replies).id
           says == IF Head(replies).says = "unknown" /\ Mutation = "ForgetsTheUnknown" /\ IsWill(i)
                   THEN "no" ELSE Head(replies).says
       IN CASE i \notin Ids(list) -> UNCHANGED <<list, owed, behind, retry, reader, client>>
            [] i \in Ids(list) /\ says = "unknown" ->
                 list' = SetPhase(i, "unknown") /\ UNCHANGED <<owed, behind, retry, reader, client>>
            [] i \in Ids(list) /\ IsWill(i) /\ says = "yes" ->
                 /\ list' = Decided(i, TRUE) /\ Leaves(i) /\ UNCHANGED retry
                 /\ IF Mutation = "GivesBeforeTheAnswer" THEN UNCHANGED reader ELSE Give(i)
                 /\ client' = IF i = 1 /\ client = "waits" THEN "asks" ELSE client
            [] i \in Ids(list) /\ IsWill(i) /\ says = "no" ->
                 /\ list' = Decided(i, FALSE) /\ Leaves(i) /\ UNCHANGED <<reader, client>>
                 /\ retry' = (retry \/ Mutation # "ForgetsTheRefused")
            [] i \in Ids(list) /\ ~IsWill(i) /\ says = "yes" ->
                 list' = Decided(i, TRUE) /\ UNCHANGED <<owed, behind, retry, reader, client>>
            [] i \in Ids(list) /\ ~IsWill(i) /\ says = "no" ->
                 /\ list' = IF list[Place(i)].out THEN Decided(i, FALSE) ELSE SetPhase(i, "fenced")
                 /\ UNCHANGED <<owed, behind, retry, reader, client>>
    /\ UNCHANGED <<lane, page, reading, store, said, passed, budget>>

\* After a delay, the receipt of a command of unknown outcome is asked for;
\* if there is none, the store fences the command.
AskReceipt(i) ==
    /\ i \in Ids(list) /\ Phase(i) = "unknown" /\ list' = SetPhase(i, "asked")
    /\ lane' = Append(lane, [what |-> "receipt", id |-> i])
    /\ UNCHANGED <<replies, page, reading, owed, retry, behind, store, reader, said, client,
                   passed, budget>>
\* A message that was fenced is issued again: the oldest first, once the
\* later commands of its topic have their answer.
SendAgain(i) ==
    /\ i \in Ids(list) /\ ~IsWill(i) /\ Phase(i) = "fenced"
    /\ \A k \in 1..Len(list) : Same(list[k].id, i) /\ k # Place(i) =>
           IF k < Place(i) THEN list[k].ph # "fenced" ELSE list[k].ph = "fenced"
    /\ list' = SetPhase(i, "sent") /\ lane' = Append(lane, [what |-> "store", id |-> i])
    /\ UNCHANGED <<replies, page, reading, owed, retry, behind, store, reader, said, client,
                   passed, budget>>
Retry == /\ retry /\ retry' = FALSE /\ owed' = TRUE
         /\ UNCHANGED <<list, page, reading, behind, lane, replies, store, reader, said, client,
                        passed, budget>>

---------------------------------------------------------------------------
\* The writer and the store.
Stored(i) == IF IsWill(i) THEN i \notin rows ELSE i \in saved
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
    /\ UNCHANGED <<owner, reader, said, client, passed>>
ServeRead ==
    /\ lane # <<>> /\ Head(lane).what = "read" /\ lane' = Tail(lane)
    /\ page' = Sorted(rows) /\ reading' = FALSE
    /\ UNCHANGED <<list, owed, retry, behind, replies, store, reader, said, client, passed, budget>>
ServeReceipt ==
    /\ lane # <<>> /\ Head(lane).what = "receipt" /\ lane' = Tail(lane)
    /\ replies' = Append(replies, [id |-> Head(lane).id,
                                   says |-> IF Stored(Head(lane).id) THEN "yes" ELSE "no"])
    /\ UNCHANGED <<owner, store, reader, said, client, passed, budget>>

---------------------------------------------------------------------------
\* The client of Will 1 comes back. Its session opens once the store has its
\* Will no more, and the owner holds it no more: the store may have published
\* it, and the reader not have it yet. It asks again when its Will has gone.
ClientAsks ==
    /\ Returns /\ client \in {"away", "asks"}
    /\ client' = IF 1 \in rows \/ (1 \in WillsHeld /\ Mutation # "AsksOnlyTheStore") THEN "waits"
                 ELSE "open"
    /\ UNCHANGED <<owner, lane, replies, store, reader, said, passed, budget>>
\* It waited too long: it is refused, and will try again.
ClientIsRefused ==
    /\ client = "waits" /\ client' = "away"
    /\ UNCHANGED <<owner, lane, replies, store, reader, said, passed, budget>>
\* A message of the new session, that is not retained: no list holds it.
ClientPublishes ==
    /\ client = "open" /\ client' = "said" /\ passed' = (given[1] = 0)
    /\ UNCHANGED <<owner, lane, replies, store, reader, said, budget>>

Quiet == /\ lane = <<>> /\ replies = <<>> /\ page = <<>> /\ list = <<>> /\ ~owed /\ ~retry
         /\ said = Messages /\ (Returns => client = "said")
Done == Quiet /\ UNCHANGED vars

Receipts == \E i \in Ids(list) : AskReceipt(i)
Again == \E i \in Ids(list) : SendAgain(i)
Broker == \/ ReadGoes \/ PlanWill \/ TakeReply \/ Retry \/ Again
          \/ GroupCommits \/ ServeRead \/ ServeReceipt
Next == \/ ReadGoes \/ PlanWill \/ TakeReply \/ Retry \/ Again
        \/ GroupCommits \/ ServeRead \/ ServeReceipt
        \/ Receipts \/ MessageComes \/ ClientAsks \/ ClientIsRefused \/ ClientPublishes
        \/ Done

\* Nothing is assumed of the messages. The client tries again for ever.
Spec == Init /\ [][Next]_vars /\ WF_vars(Broker) /\ WF_vars(Receipts) /\ WF_vars(ClientAsks)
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
\* The store has it, or the owner is about to know, or the reader has it.
NoWillIsLost == \A w \in Wills : w \in rows \/ w \in WillsHeld \/ given[w] > 0
NoWillComesTwice == \A w \in Wills : given[w] < 2
\* Once every command of the topic has its last answer, the reader ends on
\* the value that the store has, whoever wrote it.
ReaderEndsOnTheValue == (\A i \in Ids(list) : Topic(i) # 1) => last = value
\* A Will goes before what its client says in its next session.
OwnWillFirst == ~passed
\* A message waits for a retained Will of its own topic, and for nothing else:
\* not for a Will of another topic, nor for another message, whatever their
\* outcome.
OnlyItsTopicHoldsAMessage ==
    said < Messages => (WillsOn(Message(said + 1)) # {} \/ ENABLED MessageComes)

EveryWillComes == \A w \in Wills : <>(given[w] = 1)
\* The outcome of one may stay unknown for ever: the Wills that are not on its
\* topic come.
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
\* A Will put off behind one of its topic whose outcome is unknown.
NoWillBehindWitness == ~behind
\* A read finds the row of a Will of unknown outcome.
NoRowPassedOverWitness == ~(page # <<>> /\ Head(page) \in WillsHeld)
\* The store has published the Will of a client that asks, and the reader does
\* not have it yet.
NoAnswerOnItsWayWitness == ~(client = "waits" /\ 1 \notin rows /\ given[1] = 0)
\* A message kept since before a Will of its topic, that the Will has ended.
NoOldMessageEndedWitness == ~(said > 0 /\ list = <<>> /\ value \in Kept /\ saved = {})
\* Two retained Wills of one topic, the older one stored last.
NoOlderValueWitness == ~(value = 1 /\ given[2] = 1 /\ given[1] = 1 /\ list = <<>>)
=============================================================================
