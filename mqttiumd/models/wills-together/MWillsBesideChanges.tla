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
(* The changes of several clients go together, up to a limit, and with no  *)
(* session command. A group closes as soon as something waits for its end, *)
(* and stays closed until its last change is answered, even if a session   *)
(* that waited is withdrawn: the first change of the line was refused by a *)
(* closed group, and only an answer has it tried again.                    *)
(* The first change of a group lets the session commands that wait go      *)
(* before it once, together.                                               *)
(*                                                                         *)
(* What waits for the end of the changes in flight closes their group. A   *)
(* change that waits for the former one of its client, or for a place,     *)
(* does not, and others that come meanwhile pass it.                       *)
(*                                                                         *)
(* The read of the Wills stands in the line behind one change at most, or  *)
(* it would wait for as many commits as the line has groups. It closes no  *)
(* group: the changes behind it follow it to the store. So neither side    *)
(* can hold the other.                                                     *)
(*                                                                         *)
(* An answer of the store wakes the line: each packet of it is tried in    *)
(* its turn, until one must wait. A change may need no command, as a       *)
(* SUBSCRIBE that the broker refuses: no answer of the store comes after   *)
(* it, and what stands behind it must be tried all the same.               *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Subs,      \* the clients that subscribe, one change after the other
    Sess,      \* the clients that open or end a session, one after the other
    Together,  \* the most changes with the store at the same time
    Mutation   \* "none" or the name of a planted defect

ASSUME Together \in Nat \ {0}
ASSUME Mutation \in {"none", "ChangesPassThePage", "PagePassesSessions", "PagePassesAChange", "SessionPassesWills",
                     "SessionsJoinBeforeThePage", "NeverGivesWay", "AlwaysGivesWay",
                     "TheReadGoesFirst", "TheReadGoesLast", "ReadsBeforeTheSessions",
                     "TheTriesAreCounted", "OpensAgain"}

VARIABLES
    line,     \* what waits, the oldest first: a client of Subs, or 0 for the next read
    page,     \* a page waits, before the line
    tries,    \* how many of those that wait are tried now, the page first; none: the first one waits
    gave,     \* the change at the head of the line has let the others go before it
    lane,     \* the lane of the writer: a client of Subs, Read or Wills
    taken,    \* how many of them, the first ones, are in the commit under way
    closed,   \* something waits, or has waited, for the end of the changes in flight
    sess,     \* the command of each client of Sess: "idle", "asks", "sent", or "taken" by the commit under way
    moved,    \* the routes have changed since the Wills of the lane were planned
    over,     \* the pages that went since each change came in the line
    place,    \* where it was among the changes of the line when it came
    passed,   \* the changes of the line that went since the next read was asked for
    commits,  \* those that the store has made since then, until the page goes
    before,   \* the pages that went since each session command was asked for
    ends,     \* the commits of session commands since the next read was asked for, until its page goes
    turn      \* what the lane holds is served before the next commit of session commands

vars == <<line, page, tries, gave, lane, closed, taken, sess, moved, over, place, passed, commits, before, ends, turn>>
counts == <<over, place, passed, commits>>

Read == 0
Wills == 100
In(seq, what) == \E k \in 1..Len(seq) : seq[k] = what
Asking == {s \in Sess : sess[s] = "asks"}
InCommit == \E s \in Sess : sess[s] = "taken"
Busy == InCommit \/ \E s \in Sess : sess[s] = "sent"
Flying == {c \in Subs : In(lane, c)}
Changing == Flying # {}
AtHead == line # <<>> /\ Head(line) \in Subs
\* Session commands join those with the store, unless something waits for the
\* last of them.
CanJoin == /\ Asking # {} /\ ~Changing
           /\ ~page \/ Mutation = "SessionsJoinBeforeThePage"
Join == sess' = [s \in Sess |-> IF sess[s] = "asks" THEN "sent" ELSE sess[s]]
\* One more, up to one above the greatest bound.
Most == Cardinality(Subs) + 4
More(n) == IF n < Most THEN n + 1 ELSE n
\* The changes that may go now, all in one turn of the owner: those at the head
\* of the line, each of another client, for which there is a place.
MayGo(k) == /\ Cardinality(Flying) + k <= Together
            /\ \A i \in 1..k : line[i] \in Subs \ Flying
Run == CHOOSE k \in 0..Len(line) : MayGo(k) /\ (k = Len(line) \/ ~MayGo(k + 1))
Changes == SelectSeq(line, LAMBDA x : x \in Subs)
\* A read has been asked for, and its page has not gone.
Awaited == In(line, Read) \/ In(lane, Read) \/ page
\* Part of each step.
Closes == /\ closed' = (Changing' /\ (page' \/ Asking' # {} \/ (closed /\ Mutation # "OpensAgain")))
          /\ ends' = IF ~Awaited' THEN 0 ELSE IF InCommit /\ ~InCommit' THEN More(ends) ELSE ends
Waiting == Len(line) + (IF page THEN 1 ELSE 0)
\* The first n of the line have gone: all the others are tried, whenever they
\* came.
TriesTheRest(n) == tries' = IF Mutation # "TheTriesAreCounted" THEN Len(line')
                            ELSE IF n < tries THEN tries - n ELSE 0
\* An answer wakes the line, but not a change that waits for more session commands.
Wakes == tries' = IF ~page /\ AtHead /\ Busy' THEN tries ELSE Waiting

Init == /\ line = <<>> /\ page = FALSE /\ tries = 0 /\ gave = FALSE /\ lane = <<>> /\ closed = FALSE /\ taken = 0 /\ moved = FALSE
        /\ sess = [s \in Sess |-> "idle"] /\ over = [c \in Subs |-> 0]
        /\ place = [c \in Subs |-> 1] /\ passed = 0 /\ commits = 0
        /\ before = [s \in Sess |-> 0] /\ ends = 0 /\ turn = FALSE

---------------------------------------------------------------------------
\* What comes, when it wants or never. More Wills are always due. Who finds
\* nobody is tried at once.
ChangeComes(c) == /\ ~In(line, c) /\ line' = Append(line, c) /\ over' = [over EXCEPT ![c] = 0]
                  /\ tries = 0 /\ tries' = IF Waiting = 0 THEN 1 ELSE 0
                  /\ place' = [place EXCEPT ![c] = Len(Changes) + 1]
                  /\ UNCHANGED <<page, gave, lane, taken, sess, moved, passed, commits, before, turn>>
                  /\ Closes
\* Its client is gone before the command is sent.
SessionLeaves(s) == /\ sess[s] = "asks" /\ sess' = [sess EXCEPT ![s] = "idle"]
                    /\ UNCHANGED <<line, page, tries, gave, lane, taken, moved, counts, before, turn>>
                    /\ Closes
\* The first of the line has been tried, and waits for something that closes no
\* group: a change of a client that has nothing there goes at once.
ChangePasses(c) == /\ tries = 0 /\ line # <<>> /\ ~In(line, c) /\ c \notin Flying
                   /\ Cardinality(Flying) < Together /\ ~Busy /\ ~page /\ ~closed
                   /\ lane' = Append(lane, c)
                   /\ UNCHANGED <<line, page, tries, gave, taken, sess, moved, counts, before, turn>>
                   /\ Closes
SessionAsks(s) == /\ sess[s] = "idle" /\ sess' = [sess EXCEPT ![s] = "asks"]
                  /\ before' = [before EXCEPT ![s] = 0]
                  /\ UNCHANGED <<line, page, tries, gave, lane, taken, moved, counts, turn>>
                  /\ Closes

---------------------------------------------------------------------------
\* What the broker does. The next read is asked for once the Wills of the
\* last page are answered, and stands in the line behind one change at most.
AsksToRead ==
    /\ ~Awaited /\ ~In(lane, Wills)
    /\ passed' = 0 /\ commits' = 0
    /\ IF Mutation = "TheReadGoesFirst" THEN lane' = Append(lane, Read) /\ UNCHANGED <<line, tries>>
       ELSE /\ line' = IF line = <<>> \/ Mutation = "TheReadGoesLast" THEN Append(line, Read)
                       ELSE <<Head(line), Read>> \o Tail(line)
            /\ tries' = IF line = <<>> THEN 1 ELSE tries
            /\ UNCHANGED lane
    /\ UNCHANGED <<page, gave, taken, sess, moved, over, place, before, turn>>
    /\ Closes
PageGoes ==
    /\ page /\ page' = FALSE /\ lane' = Append(lane, Wills) /\ tries > 0 /\ tries' = tries - 1
    /\ ~Busy \/ Mutation = "PagePassesSessions"
    /\ ~Changing \/ Mutation = "PagePassesAChange"
    /\ moved' = Changing
    /\ over' = [c \in Subs |-> IF In(line, c) THEN More(over[c]) ELSE over[c]]
    /\ before' = [s \in Sess |-> IF sess[s] = "asks" THEN More(before[s]) ELSE before[s]]
    /\ UNCHANGED <<line, gave, taken, sess, place, passed, commits, turn>>
    /\ Closes
\* The session commands that may go are handed over before a read is asked
\* for: its page would hold them again.
ReadGoes == /\ ~page /\ line # <<>> /\ Head(line) = Read
            /\ line' = Tail(line) /\ lane' = Append(lane, Read) /\ tries > 0 /\ TriesTheRest(1)
            /\ IF CanJoin /\ Mutation # "ReadsBeforeTheSessions" THEN Join ELSE UNCHANGED sess
            /\ UNCHANGED <<page, gave, taken, moved, counts, before, turn>>
            /\ Closes
GivesWay == /\ ~page /\ AtHead /\ CanJoin /\ Join /\ Mutation # "NeverGivesWay"
            /\ ~gave /\ gave' = (Mutation # "AlwaysGivesWay") /\ tries > 0
            /\ UNCHANGED <<line, page, tries, lane, taken, moved, counts, before, turn>>
            /\ Closes
ChangesGo == /\ AtHead /\ Run > 0 /\ ~Busy /\ tries > 0 /\ gave' = FALSE
             /\ (~page /\ ~closed) \/ Mutation = "ChangesPassThePage"
             /\ Changing \/ gave \/ Asking = {} \/ Mutation = "NeverGivesWay"
             /\ \/ /\ line' = SubSeq(line, Run + 1, Len(line)) /\ TriesTheRest(Run)
                   /\ lane' = lane \o SubSeq(line, 1, Run)
                   /\ passed' = IF ~In(line, Read) THEN passed
                                ELSE IF passed + Run < Most THEN passed + Run ELSE Most
                \/ /\ line' = Tail(line) /\ TriesTheRest(1)  \* the first one needs no command
                   /\ UNCHANGED <<lane, passed>>
             /\ UNCHANGED <<page, taken, sess, moved, over, place, commits, before, turn>>
             /\ Closes
\* Nothing waits that needs the last of them to end, and what waits has been
\* tried first.
SessionsGo == /\ ~AtHead /\ CanJoin /\ Join /\ tries = 0
              /\ UNCHANGED <<line, page, tries, gave, lane, taken, moved, counts, before, turn>>
              /\ Closes
\* The first one must wait: so do those behind it.
FirstWaits == /\ tries > 0 /\ tries' = 0
              /\ ~ENABLED (PageGoes \/ ReadGoes \/ GivesWay \/ ChangesGo)
              /\ UNCHANGED <<line, page, gave, lane, taken, sess, moved, counts, before, turn>>
              /\ Closes

\* The first one is tried in one step, with what waits at that moment: sessions
\* that ask and leave do not put it off.
IsTried == PageGoes \/ ReadGoes \/ GivesWay \/ ChangesGo \/ FirstWaits

---------------------------------------------------------------------------
\* What the store does. The writer goes by passes: one commit takes the session
\* commands that it finds, unless Wills are in the lane; then what the lane held
\* when it began is served, before the next one. The lane is served in order. A commit takes all the
\* changes that it finds at the head of the lane. The answer to a read is a page,
\* which is tried at once; the others wake the line.
Found == CHOOSE k \in 1..Len(lane) :
             /\ k > 1 => \A i \in 1..k : lane[i] \in Subs
             /\ (Head(lane) \in Subs /\ k < Len(lane)) => lane[k + 1] \notin Subs
MayBeTaken == /\ \E s \in Sess : sess[s] = "sent"
              /\ ~In(lane, Wills) \/ Mutation \in {"SessionPassesWills", "PagePassesSessions"}
StoreTakes ==
    /\ lane # <<>> /\ taken = 0 /\ taken' = Found /\ ~InCommit
    /\ turn \/ ~MayBeTaken
    /\ UNCHANGED <<line, page, tries, gave, lane, sess, moved, counts, before, turn>>
    /\ Closes
StoreAnswers ==
    /\ taken > 0 /\ taken' = 0 /\ turn' = FALSE /\ lane' = SubSeq(lane, taken + 1, Len(lane))
    /\ page' = (page \/ Head(lane) = Read)
    /\ commits' = IF Awaited /\ Head(lane) \in Subs THEN More(commits) ELSE commits
    /\ UNCHANGED <<line, gave, sess, moved, over, place, passed, before>>
    /\ IF Head(lane) = Read THEN tries' = tries + 1 ELSE Wakes
    /\ Closes
SessionsAreTaken ==
    /\ MayBeTaken /\ ~InCommit /\ taken = 0 /\ ~turn /\ turn' = (lane # <<>>)
    /\ sess' = [s \in Sess |-> IF sess[s] = "sent" THEN "taken" ELSE sess[s]]
    /\ UNCHANGED <<line, page, tries, gave, lane, taken, moved, counts, before>>
    /\ Closes
SessionsAreServed ==
    /\ InCommit /\ sess' = [s \in Sess |-> IF sess[s] = "taken" THEN "idle" ELSE sess[s]] /\ Wakes
    /\ moved' = (moved \/ In(lane, Wills))
    /\ UNCHANGED <<line, page, gave, lane, taken, counts, before, turn>>
    /\ Closes

Next == \/ AsksToRead \/ PageGoes \/ ReadGoes \/ GivesWay \/ ChangesGo \/ SessionsGo
        \/ FirstWaits \/ StoreTakes \/ StoreAnswers
        \/ \E s \in Sess : SessionAsks(s) \/ SessionLeaves(s)
        \/ SessionsAreTaken \/ SessionsAreServed
        \/ \E c \in Subs : ChangeComes(c) \/ ChangePasses(c)
Spec == Init /\ [][Next]_vars
        /\ WF_vars(AsksToRead) /\ WF_vars(IsTried) /\ WF_vars(SessionsGo)
        /\ WF_vars(StoreTakes) /\ WF_vars(StoreAnswers)
        /\ WF_vars(SessionsAreTaken) /\ WF_vars(SessionsAreServed)

---------------------------------------------------------------------------
TypeOK == /\ sess \in [Sess -> {"idle", "asks", "sent", "taken"}] /\ taken <= Len(lane)
          /\ Len(lane) <= Together + 1 /\ Cardinality(Flying) <= Together
          /\ Len(line) <= Cardinality(Subs) + 1 /\ tries \in 0..Waiting
          /\ over \in [Subs -> 0..Most] /\ place \in [Subs -> 1..Cardinality(Subs)]
          /\ passed \in 0..Most /\ commits \in 0..Most /\ ends \in 0..Most
          /\ turn \in BOOLEAN /\ before \in [Sess -> 0..Most]
\* The store refuses a Will planned on routes that have changed.
NoWillIsRefused == In(lane, Wills) => ~moved
NoChangeBesideSessions == Changing => ~Busy
\* Who is not tried waits for an answer that wakes the line.
NobodyIsLeft == Waiting > 0 /\ tries = 0 => Busy \/ Changing
\* The two halves of one rule. A change waits for one page, and for one more for
\* each change before it; a read waits for one change of the line.
AChangeWaitsForAPageEach == \A c \in Subs : In(line, c) => over[c] <= place[c]
AReadWaitsForOneChange == In(line, Read) => passed <= 1
\* What it comes to for a Will, with the changes that pass.
AWillWaitsForFiveCommits == Awaited => commits <= 5
\* The same for the commits of session commands, and for the two kinds together.
AWillWaitsForFiveCommitsOfSessions == Awaited => ends <= 5
AWillWaitsForSevenInAll == Awaited => commits + ends <= 7
ASessionWaitsForTwoPages == \A s \in Sess : sess[s] = "asks" => before[s] <= 2

EveryChangeGoes == \A c \in Subs : In(line, c) ~> ~In(line, c)
EverySessionGoes == \A s \in Sess : (sess[s] = "asks") ~> (sess[s] # "asks")
ThePagesGoOn == []<>In(lane, Wills)

---------------------------------------------------------------------------
\* Situations that must be reached.
NoPageBehindSessionsWitness == ~(page /\ Busy /\ Asking # {} /\ AtHead)
NoPageBehindAChangeWitness == ~(page /\ Changing)
NoSessionHeldWitness == ~(Busy /\ In(lane, Wills))
NoChangeBehindWillsWitness == ~(\E k \in 1..Len(lane) : lane[k] = Wills /\ k < Len(lane)
                                                        /\ lane[k + 1] \in Subs)
NoCommitOfTwoWitness == taken < 2
\* The bounds are reached: none can be lower.
NoChangeBehindAPageEachWitness == ~(\E c \in Subs : In(line, c) /\ place[c] = 2 /\ over[c] = 2)
NoWillBehindFiveCommitsWitness == ~(Awaited /\ commits = 5)
NoWillBehindFiveCommitsOfSessionsWitness == ~(Awaited /\ ends = 5)
NoWillBehindSevenInAllWitness == ~(Awaited /\ commits + ends = 7)
NoReadBehindAChangeWitness == ~(In(line, Read) /\ passed = 1)
\* Two situations that differ only in what has been counted, or in who is who, are
\* one: for the invariants that read no counter but the commits.
WithoutCounts == <<line, page, tries, gave, lane, closed, taken, sess, moved, commits, ends, turn>>
Alike == Permutations(Subs) \cup Permutations(Sess)
NoSessionBehindTwoPagesWitness == ~(\E s \in Asking : before[s] = 2)
=============================================================================
