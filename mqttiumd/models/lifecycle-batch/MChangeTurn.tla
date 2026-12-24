-------------------------- MODULE MChangeTurn --------------------------
(***************************************************************************)
(* MChangeTurn: subscription changes, session commands and Wills, each     *)
(* coming without pause, take turns to the store (record 0069, section 3). *)
(*                                                                         *)
(* A subscription change goes to the store alone: beside no other change,  *)
(* no session command, no Will being published. Those that wait stand in   *)
(* one line, tried again at each answer of the store before any other      *)
(* work. So the change at its head, once nothing is with the store, gives  *)
(* way once: the read of a Will that is owed starts, the session commands  *)
(* that wait go, as one group, and then the change. A change goes beside   *)
(* the read of a Will, and that Will then waits for it. It is the only one *)
(* to pass that Will: the store answers the read before the change sent    *)
(* after it, and the Will then stands before the line.                     *)
(*                                                                         *)
(* The Wills are read in passes, one Will at a time. One of them may be    *)
(* put off, for it has too many receivers: each pass reads it again, and   *)
(* the next pass waits for a delay. The model lets that delay last for     *)
(* ever, where nothing else may wait for it.                               *)
(***************************************************************************)
EXTENDS Naturals, Sequences

CONSTANTS
    Subs,      \* the clients that subscribe, one change after the other
    Sess,      \* the clients that open or end a session, one after the other
    PutOff,    \* there is a Will that is put off
    Mutation   \* "none" or the name of a model mutation

ASSUME PutOff \in BOOLEAN
ASSUME Mutation \in {"none", "NeverGivesWay", "AlwaysGivesWay", "ReadStaysBehind",
                     "ChangeBesideWill", "DelayInsideAPass", "ReadNeedsNoSession",
                     "PagePassesSession", "PagePassesChange",
                     "ChangePassesPage", "SessionPassesWill",
                     "SessionPassesPage", "SessionsGoMeanwhile"}

VARIABLES
    line,     \* the changes that wait, the oldest first
    change,   \* one is with the store
    gave,     \* the head of the line has let the others go before it
    wills,    \* the Wills that started since the head is the head
    passed,   \* the changes that went since the last read of a Will started
    sess,     \* the command of each client of Sess. "behind": with the
              \* store, on the lane of the Wills behind one of them
    will,     \* the Will of a client that comes and goes; "flies": planned
    pass,     \* the Wills the pass under way has yet to read
    owed,     \* a pass is owed
    delay,    \* the delay between two passes runs
    read,     \* the read of a Will: "out", or "page" once it is there
    moved     \* the routes have changed since the Will that flies was planned

lane == <<line, change, gave, wills, passed>>
reader == <<pass, owed, delay, read>>
vars == <<lane, sess, will, reader, moved>>

Asking == {s \in Sess : sess[s] = "asks"}
SessionsBusy == \E s \in Sess : sess[s] \in {"sent", "behind"}
WillFlies == will = "flies"
WillBusy == read # "no" \/ WillFlies
\* The page of a Will that waits stands before the line.
PageWaits == read = "page"
PageHolds == PageWaits /\ Mutation # "ChangePassesPage"
HoldsChange == SessionsBusy \/ PageHolds \/ (WillFlies /\ Mutation # "ChangeBesideWill")
\* The head of the line goes to the store.
Goes == /\ line' = Tail(line) /\ change' = TRUE /\ gave' = FALSE /\ wills' = 0

\* It goes beside the session commands: it waits for none and holds none.
ReadOwed == /\ read = "no" /\ ~WillFlies /\ ~change /\ (pass # <<>> \/ owed)
            /\ ~(SessionsBusy /\ Mutation = "ReadNeedsNoSession")
\* A pass under way goes on at once.
CanRead == ReadOwed /\ (~delay \/ (pass # <<>> /\ Mutation # "DelayInsideAPass"))
\* No session command joins the others while the page of a Will waits for
\* them. (The broker sees the page when it takes it from its queue: one
\* group more may go after its arrival.)
CanJoin == Asking # {} /\ ~change /\ (~PageWaits \/ Mutation = "SessionPassesPage")

Init == /\ line = <<>> /\ change = FALSE /\ gave = FALSE /\ wills = 0 /\ passed = 0
        /\ sess = [s \in Sess |-> "idle"] /\ will = "none"
        /\ pass = <<>> /\ owed = FALSE /\ delay = FALSE /\ read = "no" /\ moved = FALSE

---------------------------------------------------------------------------
\* What comes, when it wants or never.
SessionAsks(s) == /\ sess[s] = "idle" /\ sess' = [sess EXCEPT ![s] = "asks"]
                  /\ UNCHANGED <<lane, will, reader, moved>>
WillIsDue == /\ will = "none" /\ will' = "due" /\ owed' = TRUE
             /\ UNCHANGED <<lane, sess, pass, delay, read, moved>>
\* A packet is taken once the reads and the session commands that can go
\* are gone. The first of the line that finds others with the store does
\* not let more of them go before it.
SubscriptionComes(c) ==
    /\ \A i \in 1..Len(line) : line[i] # c
    /\ line = <<>> => ~CanRead /\ ~CanJoin
    /\ line' = Append(line, c)
    /\ gave' = (gave \/ (line = <<>> /\ ~change /\ ~PageWaits /\ (SessionsBusy \/ WillFlies)))
    /\ UNCHANGED <<change, wills, passed, sess, will, reader, moved>>
DelayEnds == /\ delay /\ delay' = FALSE
             /\ UNCHANGED <<lane, sess, will, pass, owed, read, moved>>

---------------------------------------------------------------------------
\* What the broker does.
SendAsking ==
    [s \in Sess |-> IF sess[s] # "asks" THEN sess[s]
                    ELSE IF WillFlies /\ Mutation # "SessionPassesWill" THEN "behind"
                    ELSE "sent"]
StartRead == /\ read' = "out" /\ delay' = TRUE
             /\ IF pass # <<>> THEN UNCHANGED <<pass, owed>>
                ELSE /\ owed' = FALSE
                     /\ pass' = (IF PutOff THEN <<"put off">> ELSE <<>>)
                                \o (IF will = "due" THEN <<"due">> ELSE <<>>)
NoRead == UNCHANGED reader

\* Nobody waits in the line. The read starts first, and the session
\* commands go in the same pass of the broker.
OthersGo == /\ line = <<>> /\ (CanRead \/ CanJoin)
            /\ IF CanRead THEN StartRead ELSE NoRead
            /\ sess' = IF CanJoin THEN SendAsking ELSE sess
            /\ passed' = (IF CanRead THEN 0 ELSE passed)
            /\ UNCHANGED <<line, change, gave, wills, will, moved>>

\* One turn of the head of the line, in one pass of the broker.
GivesWay ==
    /\ line # <<>> /\ ~change /\ ~gave /\ ~PageHolds /\ UNCHANGED <<will, moved>>
    /\ LET starts == CanRead /\ Mutation \notin {"NeverGivesWay", "ReadStaysBehind"}
           join == CanJoin /\ Mutation # "NeverGivesWay"
       IN /\ IF starts THEN StartRead ELSE NoRead
          /\ sess' = IF join THEN SendAsking ELSE sess
          /\ IF HoldsChange'
             THEN /\ gave' = (Mutation # "AlwaysGivesWay")
                  /\ wills' = IF starts /\ wills < 2 THEN wills + 1 ELSE wills
                  /\ passed' = (IF starts THEN 0 ELSE passed)
                  /\ UNCHANGED <<line, change>>
             ELSE Goes /\ passed' = (IF starts THEN 1 ELSE IF passed < 2 THEN passed + 1 ELSE 2)
\* The change that gave way waits. The read of a Will starts meanwhile, if
\* one is owed, but no session command goes, not even while the change waits
\* for a Will only: a read would start beside it, and its Will pass the
\* change again.
ReadGoes ==
    /\ line # <<>> /\ gave /\ HoldsChange /\ UNCHANGED <<line, change, gave, will, moved>>
    /\ \/ /\ CanRead /\ StartRead /\ UNCHANGED sess
          /\ wills' = (IF wills < 2 THEN wills + 1 ELSE 2) /\ passed' = 0
       \/ /\ Mutation = "SessionsGoMeanwhile" /\ WillFlies /\ ~SessionsBusy /\ CanJoin
          /\ sess' = SendAsking /\ UNCHANGED <<wills, passed, reader>>
\* The change goes, beside the read of the next Will if one is owed.
ChangeGoes ==
    /\ line # <<>> /\ ~change /\ gave /\ ~HoldsChange
    /\ IF CanRead THEN StartRead ELSE NoRead
    /\ Goes /\ passed' = (IF CanRead THEN 1 ELSE IF passed < 2 THEN passed + 1 ELSE 2)
    /\ UNCHANGED <<sess, will, moved>>

PageComes == /\ read = "out" /\ read' = "page"
             /\ UNCHANGED <<lane, sess, will, pass, owed, delay, moved>>
\* The page waits for the change and the session commands with the store,
\* which may move the routes. The Will goes, or is put off.
PageTaken ==
    /\ PageWaits /\ (~SessionsBusy \/ Mutation = "PagePassesSession")
    /\ ~change \/ Mutation = "PagePassesChange"
    /\ read' = "no" /\ pass' = Tail(pass)
    /\ IF Head(pass) = "due" THEN will' = "flies" /\ moved' = FALSE
       ELSE UNCHANGED <<will, moved>>
    /\ UNCHANGED <<lane, sess, owed, delay>>

---------------------------------------------------------------------------
\* What the store answers. A change may bring back the Will that is put
\* off, and moves the routes, as does the end of a session. A read that is
\* out was sent before it, on the same lane, and is answered before it.
\* (True of a writer on its own thread. One that runs in the broker's pass
\* answers a change at once and the read at the end of the pass: the changes
\* of one pass may go before the page, and no more.)
ChangeAnswered ==
    /\ change /\ read # "out" /\ change' = FALSE /\ owed' = (owed \/ PutOff)
    /\ moved' = (moved \/ WillFlies)
    /\ UNCHANGED <<line, gave, wills, passed, sess, will, pass, delay, read>>
SessionAnswered(s) ==
    /\ sess[s] = "sent" \/ (sess[s] = "behind" /\ ~WillFlies)
    /\ sess' = [sess EXCEPT ![s] = "idle"] /\ moved' = (moved \/ WillFlies)
    /\ UNCHANGED <<lane, will, reader>>
WillPublished == /\ WillFlies /\ will' = "none"
                 /\ UNCHANGED <<lane, sess, reader, moved>>

Broker == OthersGo \/ GivesWay \/ ReadGoes \/ ChangeGoes \/ PageComes \/ PageTaken
Store == ChangeAnswered \/ WillPublished \/ \E s \in Sess : SessionAnswered(s)
Next == \/ Broker \/ Store \/ WillIsDue \/ DelayEnds
        \/ \E s \in Sess : SessionAsks(s) \/ \E c \in Subs : SubscriptionComes(c)

Spec == Init /\ [][Next]_vars
\* The delay may last for ever.
FairSpec == /\ Spec
            /\ WF_vars(OthersGo) /\ WF_vars(GivesWay) /\ WF_vars(ReadGoes) /\ WF_vars(ChangeGoes)
            /\ WF_vars(PageComes) /\ WF_vars(PageTaken)
            /\ WF_vars(ChangeAnswered) /\ WF_vars(WillPublished)
            /\ \A s \in Sess : WF_vars(SessionAnswered(s))
FairDelaySpec == FairSpec /\ WF_vars(DelayEnds)

---------------------------------------------------------------------------
TypeOK == /\ Len(line) <= 2 /\ change \in BOOLEAN /\ gave \in BOOLEAN /\ wills \in 0..2
          /\ passed \in 0..2
          /\ sess \in [Sess -> {"idle", "asks", "sent", "behind"}]
          /\ will \in {"none", "due", "flies"} /\ read \in {"no", "out", "page"}
          /\ pass \in {<<>>, <<"due">>, <<"put off">>, <<"put off", "due">>}
          /\ read # "no" => pass # <<>>
          /\ owed \in BOOLEAN /\ delay \in BOOLEAN /\ moved \in BOOLEAN
ChangeGoesAlone == change => ~SessionsBusy /\ ~WillFlies
\* The store refuses a Will planned on routes that have changed.
NoWillIsRefused == WillFlies => ~moved
\* The head of the line waits for one Will at most.
HeadWaitsForOneWill == wills <= 1
\* From the start of its read to its publication, one change passes a Will.
OneChangePassesAWill == WillBusy => passed <= 1

EveryChangeGoes == \A c \in Subs :
    (\E i \in 1..Len(line) : line[i] = c) ~> ~(\E i \in 1..Len(line) : line[i] = c)
EverySessionGoes == \A s \in Sess : (sess[s] = "asks") ~> (sess[s] # "asks")
\* Only the start of a pass waits for the delay.
EveryPassEnds == (pass # <<>>) ~> (pass = <<>>)
EveryWillLeaves == (will = "due") ~> (will = "none")

---------------------------------------------------------------------------
\* Reached states.
NoTurnOfBothWitness == ~(gave /\ wills = 1 /\ WillBusy /\ SessionsBusy)
NoChangeBehindAnotherWitness == ~(change /\ line # <<>> /\ Asking # {} /\ will = "due")
NoPageThatWaitsWitness == ~(PageWaits /\ SessionsBusy /\ line # <<>>)
NoPageBehindAChangeWitness == ~(PageWaits /\ change /\ line # <<>>)
NoSessionBehindAWillWitness == ~(\E s \in Sess : sess[s] = "behind" /\ WillFlies)
NoPassBehindTheOneOffWitness == ~(pass = <<"due">> /\ PutOff /\ delay /\ line # <<>>)
=============================================================================
