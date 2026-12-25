---------------------- MODULE MWillsBesideChanges ----------------------
(***************************************************************************)
(* MWillsBesideChanges: pages of Wills, subscription changes and session   *)
(* commands, none of which ever pauses.                                    *)
(*                                                                         *)
(* The command of a Will names its receivers and the revision of the       *)
(* routes, as that of a publication does. So a page waits for what may     *)
(* move the routes and is with the store: a change, or session commands.   *)
(* What comes after a page goes behind it: a change by the same lane; a    *)
(* session command has a lane of its own, that the writer serves first,    *)
(* and is held until the Wills are answered.                               *)
(*                                                                         *)
(* A change goes with no other change and no session command. It lets the  *)
(* session commands that wait go before it once, as one group.             *)
(*                                                                         *)
(* Each change is a commit of its own, however many wait. The read of the  *)
(* Wills stands in the line behind one of them at most, or it would wait   *)
(* for as many commits. So the line gives one turn to a change and one to  *)
(* a page, and neither side can hold the other.                            *)
(*                                                                         *)
(* An answer of the store wakes the line: each packet of it is tried in    *)
(* its turn, until one must wait. A change may need no command, as a       *)
(* SUBSCRIBE that the broker refuses: no answer of the store comes after   *)
(* it, and what stands behind it must be tried all the same.               *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Subs,      \* the clients that subscribe, one change after the other
    Sess,      \* the clients that open or end a session, one after the other
    Mutation   \* "none" or the name of a planted defect

ASSUME Mutation \in {"none", "PagePassesSessions", "PagePassesAChange", "SessionPassesWills",
                     "SessionsJoinBeforeThePage", "NeverGivesWay", "AlwaysGivesWay",
                     "TheReadGoesFirst", "TheReadGoesLast", "ReadsBeforeTheSessions",
                     "TheTriesAreCounted"}

VARIABLES
    line,     \* what waits, the oldest first: a client of Subs, or 0 for the next read
    page,     \* a page waits, before the line
    tries,    \* how many of those that wait are tried now, the page first; none: the first one waits
    gave,     \* the change at the head of the line has let the others go before it
    lane,     \* the lane of the writer: "change", "read", "wills"
    sess,     \* the command of each client of Sess: "idle", "asks" or "sent"
    moved,    \* the routes have changed since the Wills of the lane were planned
    over,     \* the pages that went since each change came in the line
    place,    \* its place among the changes of the line when it came
    passed,   \* the changes that went since the next read was asked for
    commits,  \* those that the store has made since then, until the page goes
    before    \* the pages that went since each session command was asked for

vars == <<line, page, tries, gave, lane, sess, moved, over, place, passed, commits, before>>
counts == <<over, place, passed, commits>>

In(seq, what) == \E k \in 1..Len(seq) : seq[k] = what
Asking == {s \in Sess : sess[s] = "asks"}
Busy == \E s \in Sess : sess[s] = "sent"
Changing == In(lane, "change")
AtHead == line # <<>> /\ Head(line) \in Subs
\* Session commands join those with the store, unless something waits for the
\* last of them.
CanJoin == /\ Asking # {} /\ ~Changing
           /\ ~page \/ Mutation = "SessionsJoinBeforeThePage"
Join == sess' = [s \in Sess |-> IF sess[s] = "asks" THEN "sent" ELSE sess[s]]
\* One more, up to one above the greatest bound.
More(n) == IF n < Cardinality(Subs) + 2 THEN n + 1 ELSE n
Changes == SelectSeq(line, LAMBDA x : x \in Subs)
\* A read has been asked for, and its page has not gone.
Awaited == In(line, 0) \/ In(lane, "read") \/ page
Waiting == Len(line) + (IF page THEN 1 ELSE 0)
\* One of the line has gone: all the others are tried, whenever they came.
TriesTheRest == tries' = IF Mutation = "TheTriesAreCounted" THEN tries - 1 ELSE Len(line')
\* An answer wakes the line, but not a change that waits for more session commands.
Wakes == tries' = IF ~page /\ AtHead /\ \E s \in Sess : sess'[s] = "sent" THEN tries ELSE Waiting

Init == /\ line = <<>> /\ page = FALSE /\ tries = 0 /\ gave = FALSE /\ lane = <<>> /\ moved = FALSE
        /\ sess = [s \in Sess |-> "idle"] /\ over = [c \in Subs |-> 0]
        /\ place = [c \in Subs |-> 1] /\ passed = 0 /\ commits = 0
        /\ before = [s \in Sess |-> 0]

---------------------------------------------------------------------------
\* What comes, when it wants or never. More Wills are always due. Who finds
\* nobody is tried at once.
ChangeComes(c) == /\ ~In(line, c) /\ line' = Append(line, c) /\ over' = [over EXCEPT ![c] = 0]
                  /\ tries = 0 /\ tries' = IF Waiting = 0 THEN 1 ELSE 0
                  /\ place' = [place EXCEPT ![c] = Len(Changes) + 1]
                  /\ UNCHANGED <<page, gave, lane, sess, moved, passed, commits, before>>
SessionAsks(s) == /\ sess[s] = "idle" /\ sess' = [sess EXCEPT ![s] = "asks"]
                  /\ before' = [before EXCEPT ![s] = 0]
                  /\ UNCHANGED <<line, page, tries, gave, lane, moved, counts>>

---------------------------------------------------------------------------
\* What the broker does. The next read is asked for once the Wills of the
\* last page are answered, and stands in the line behind the first change.
AsksToRead ==
    /\ ~In(line, 0) /\ ~In(lane, "read") /\ ~In(lane, "wills") /\ ~page
    /\ passed' = 0 /\ commits' = 0
    /\ IF Mutation = "TheReadGoesFirst" THEN lane' = Append(lane, "read") /\ UNCHANGED <<line, tries>>
       ELSE /\ line' = IF line = <<>> \/ Mutation = "TheReadGoesLast" THEN Append(line, 0)
                       ELSE <<Head(line), 0>> \o Tail(line)
            /\ tries' = IF line = <<>> THEN 1 ELSE tries
            /\ UNCHANGED lane
    /\ UNCHANGED <<page, gave, sess, moved, over, place, before>>
PageGoes ==
    /\ page /\ page' = FALSE /\ lane' = Append(lane, "wills") /\ tries > 0 /\ tries' = tries - 1
    /\ ~Busy \/ Mutation = "PagePassesSessions"
    /\ ~Changing \/ Mutation = "PagePassesAChange"
    /\ moved' = Changing
    /\ over' = [c \in Subs |-> IF In(line, c) THEN More(over[c]) ELSE over[c]]
    /\ before' = [s \in Sess |-> IF sess[s] = "asks" THEN More(before[s]) ELSE before[s]]
    /\ UNCHANGED <<line, gave, sess, place, passed, commits>>
\* The session commands that may go are handed over before a read is asked
\* for: its page would hold them again.
ReadGoes == /\ ~page /\ line # <<>> /\ Head(line) = 0
            /\ line' = Tail(line) /\ lane' = Append(lane, "read") /\ tries > 0 /\ TriesTheRest
            /\ IF CanJoin /\ Mutation # "ReadsBeforeTheSessions" THEN Join ELSE UNCHANGED sess
            /\ UNCHANGED <<page, gave, moved, counts, before>>
GivesWay == /\ ~page /\ AtHead /\ CanJoin /\ Join /\ Mutation # "NeverGivesWay"
            /\ ~gave /\ gave' = (Mutation # "AlwaysGivesWay") /\ tries > 0
            /\ UNCHANGED <<line, page, tries, lane, moved, counts, before>>
ChangeGoes == /\ ~page /\ AtHead /\ ~Changing /\ ~Busy /\ tries > 0
              /\ gave \/ Asking = {} \/ Mutation = "NeverGivesWay"
              /\ line' = Tail(line) /\ TriesTheRest /\ gave' = FALSE
              /\ \/ /\ lane' = Append(lane, "change")
                    /\ passed' = IF In(line, 0) THEN More(passed) ELSE passed
                 \/ UNCHANGED <<lane, passed>>  \* it needs no command
              /\ UNCHANGED <<page, sess, moved, over, place, commits, before>>
\* Nothing waits that needs the last of them to end.
SessionsGo == /\ ~AtHead /\ CanJoin /\ Join
              /\ UNCHANGED <<line, page, tries, gave, lane, moved, counts, before>>
\* The first one must wait: so do those behind it.
FirstWaits == /\ tries > 0 /\ tries' = 0
              /\ ~ENABLED (PageGoes \/ ReadGoes \/ GivesWay \/ ChangeGoes)
              /\ UNCHANGED <<line, page, gave, lane, sess, moved, counts, before>>

---------------------------------------------------------------------------
\* What the store does. The lane is served in order. The answer to a read is a
\* page, which is tried at once; the others wake the line.
LaneIsServed ==
    /\ lane # <<>> /\ lane' = Tail(lane) /\ page' = (page \/ Head(lane) = "read")
    /\ commits' = IF Awaited /\ Head(lane) = "change" THEN More(commits) ELSE commits
    /\ UNCHANGED <<line, gave, sess, moved, over, place, passed, before>>
    /\ IF Head(lane) = "read" THEN tries' = tries + 1 ELSE Wakes
SessionIsServed(s) ==
    /\ sess[s] = "sent" /\ sess' = [sess EXCEPT ![s] = "idle"] /\ Wakes
    /\ ~In(lane, "wills") \/ Mutation \in {"SessionPassesWills", "PagePassesSessions"}
    /\ moved' = (moved \/ In(lane, "wills"))
    /\ UNCHANGED <<line, page, gave, lane, counts, before>>

Next == \/ AsksToRead \/ PageGoes \/ ReadGoes \/ GivesWay \/ ChangeGoes \/ SessionsGo
        \/ FirstWaits \/ LaneIsServed \/ \E s \in Sess : SessionAsks(s) \/ SessionIsServed(s)
        \/ \E c \in Subs : ChangeComes(c)
Spec == Init /\ [][Next]_vars
        /\ WF_vars(AsksToRead) /\ WF_vars(PageGoes) /\ WF_vars(ReadGoes) /\ WF_vars(GivesWay)
        /\ WF_vars(ChangeGoes) /\ WF_vars(SessionsGo) /\ WF_vars(FirstWaits)
        /\ WF_vars(LaneIsServed)
        /\ \A s \in Sess : WF_vars(SessionIsServed(s))

---------------------------------------------------------------------------
TypeOK == /\ sess \in [Sess -> {"idle", "asks", "sent"}] /\ Len(lane) <= 3
          /\ Len(line) <= Cardinality(Subs) + 1 /\ tries \in 0..Waiting
          /\ over \in [Subs -> 0..Cardinality(Subs) + 2] /\ place \in [Subs -> 1..Cardinality(Subs)]
          /\ passed \in 0..Cardinality(Subs) + 2 /\ commits \in 0..Cardinality(Subs) + 2
          /\ before \in [Sess -> 0..Cardinality(Subs) + 2]
\* The store refuses a Will planned on routes that have changed.
NoWillIsRefused == In(lane, "wills") => ~moved
ChangeGoesAlone == Changing => ~Busy
\* Who is not tried waits for an answer that wakes the line.
NobodyIsLeft == Waiting > 0 /\ tries = 0 => Busy \/ Changing
\* The two halves of one rule. A change waits for one page, and for one more for
\* each change before it; a read waits for one change of the line.
AChangeWaitsForAPageEach == \A c \in Subs : In(line, c) => over[c] <= place[c]
AReadWaitsForOneChange == In(line, 0) => passed <= 1
\* What it comes to for a Will: the change with the store already, the one of the
\* line, and the one that goes in behind the read while the store reads.
AWillWaitsForThreeCommits == Awaited => commits <= 3
ASessionWaitsForTwoPages == \A s \in Sess : sess[s] = "asks" => before[s] <= 2

EveryChangeGoes == \A c \in Subs : In(line, c) ~> ~In(line, c)
EverySessionGoes == \A s \in Sess : (sess[s] = "asks") ~> (sess[s] = "sent")
ThePagesGoOn == []<>In(lane, "wills")

---------------------------------------------------------------------------
\* Situations that must be reached.
NoPageBehindSessionsWitness == ~(page /\ Busy /\ Asking # {} /\ AtHead)
NoPageBehindAChangeWitness == ~(page /\ Changing)
NoSessionHeldWitness == ~(Busy /\ In(lane, "wills"))
NoChangeBehindWillsWitness == ~(\E k \in 1..Len(lane) : lane[k] = "wills" /\ k < Len(lane)
                                                        /\ lane[k + 1] = "change")
\* The bounds are reached: neither can be lower.
NoChangeBehindAPageEachWitness == ~(\E c \in Subs : In(line, c) /\ place[c] = 3 /\ over[c] = 3)
NoWillBehindThreeCommitsWitness == ~(Awaited /\ commits = 3)
NoReadBehindAChangeWitness == ~(In(line, 0) /\ passed = 1)
NoSessionBehindTwoPagesWitness == ~(\E s \in Asking : before[s] = 2)
=============================================================================
