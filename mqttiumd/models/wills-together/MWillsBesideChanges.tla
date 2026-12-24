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
(***************************************************************************)
EXTENDS Naturals, Sequences

CONSTANTS
    Subs,      \* the clients that subscribe, one change after the other
    Sess,      \* the clients that open or end a session, one after the other
    Mutation   \* "none" or the name of a planted defect

ASSUME Mutation \in {"none", "PagePassesSessions", "PagePassesAChange", "SessionPassesWills",
                     "SessionsJoinBeforeThePage", "NeverGivesWay", "AlwaysGivesWay",
                     "TheReadGoesFirst", "ReadsBeforeTheSessions"}

VARIABLES
    line,     \* what waits, the oldest first: a client of Subs, or 0 for the next read
    page,     \* a page waits, before the line
    gave,     \* the change at the head of the line has let the others go before it
    lane,     \* the lane of the writer: "change", "read", "wills"
    sess,     \* the command of each client of Sess: "idle", "asks" or "sent"
    moved,    \* the routes have changed since the Wills of the lane were planned
    over,     \* the pages that went since each change came in the line
    before    \* the pages that went since each session command was asked for

vars == <<line, page, gave, lane, sess, moved, over, before>>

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
More(n) == IF n < 3 THEN n + 1 ELSE n

Init == /\ line = <<>> /\ page = FALSE /\ gave = FALSE /\ lane = <<>> /\ moved = FALSE
        /\ sess = [s \in Sess |-> "idle"] /\ over = [c \in Subs |-> 0]
        /\ before = [s \in Sess |-> 0]

---------------------------------------------------------------------------
\* What comes, when it wants or never. More Wills are always due.
ChangeComes(c) == /\ ~In(line, c) /\ line' = Append(line, c) /\ over' = [over EXCEPT ![c] = 0]
                  /\ UNCHANGED <<page, gave, lane, sess, moved, before>>
SessionAsks(s) == /\ sess[s] = "idle" /\ sess' = [sess EXCEPT ![s] = "asks"]
                  /\ before' = [before EXCEPT ![s] = 0]
                  /\ UNCHANGED <<line, page, gave, lane, moved, over>>

---------------------------------------------------------------------------
\* What the broker does. The next read is asked for once the Wills of the
\* last page are answered, and stands in the line.
AsksToRead ==
    /\ ~In(line, 0) /\ ~In(lane, "read") /\ ~In(lane, "wills") /\ ~page
    /\ IF Mutation = "TheReadGoesFirst" THEN lane' = Append(lane, "read") /\ UNCHANGED line
       ELSE line' = Append(line, 0) /\ UNCHANGED lane
    /\ UNCHANGED <<page, gave, sess, moved, over, before>>
PageGoes ==
    /\ page /\ page' = FALSE /\ lane' = Append(lane, "wills")
    /\ ~Busy \/ Mutation = "PagePassesSessions"
    /\ ~Changing \/ Mutation = "PagePassesAChange"
    /\ moved' = Changing
    /\ over' = [c \in Subs |-> IF In(line, c) THEN More(over[c]) ELSE over[c]]
    /\ before' = [s \in Sess |-> IF sess[s] = "asks" THEN More(before[s]) ELSE before[s]]
    /\ UNCHANGED <<line, gave, sess>>
\* The session commands that may go are handed over before a read is asked
\* for: its page would hold them again.
ReadGoes == /\ ~page /\ line # <<>> /\ Head(line) = 0
            /\ line' = Tail(line) /\ lane' = Append(lane, "read")
            /\ IF CanJoin /\ Mutation # "ReadsBeforeTheSessions" THEN Join ELSE UNCHANGED sess
            /\ UNCHANGED <<page, gave, moved, over, before>>
GivesWay == /\ ~page /\ AtHead /\ CanJoin /\ Join /\ Mutation # "NeverGivesWay"
            /\ ~gave /\ gave' = (Mutation # "AlwaysGivesWay")
            /\ UNCHANGED <<line, page, lane, moved, over, before>>
ChangeGoes == /\ ~page /\ AtHead /\ ~Changing /\ ~Busy
              /\ gave \/ Asking = {} \/ Mutation = "NeverGivesWay"
              /\ line' = Tail(line) /\ lane' = Append(lane, "change") /\ gave' = FALSE
              /\ UNCHANGED <<page, sess, moved, over, before>>
\* Nothing waits that needs the last of them to end.
SessionsGo == /\ ~AtHead /\ CanJoin /\ Join
              /\ UNCHANGED <<line, page, gave, lane, moved, over, before>>

---------------------------------------------------------------------------
\* What the store does. The lane is served in order.
LaneIsServed ==
    /\ lane # <<>> /\ lane' = Tail(lane) /\ page' = (page \/ Head(lane) = "read")
    /\ UNCHANGED <<line, gave, sess, moved, over, before>>
SessionIsServed(s) ==
    /\ sess[s] = "sent" /\ sess' = [sess EXCEPT ![s] = "idle"]
    /\ ~In(lane, "wills") \/ Mutation \in {"SessionPassesWills", "PagePassesSessions"}
    /\ moved' = (moved \/ In(lane, "wills"))
    /\ UNCHANGED <<line, page, gave, lane, over, before>>

Next == \/ AsksToRead \/ PageGoes \/ ReadGoes \/ GivesWay \/ ChangeGoes \/ SessionsGo
        \/ LaneIsServed \/ \E s \in Sess : SessionAsks(s) \/ SessionIsServed(s)
        \/ \E c \in Subs : ChangeComes(c)
Spec == Init /\ [][Next]_vars
        /\ WF_vars(AsksToRead) /\ WF_vars(PageGoes) /\ WF_vars(ReadGoes) /\ WF_vars(GivesWay)
        /\ WF_vars(ChangeGoes) /\ WF_vars(SessionsGo) /\ WF_vars(LaneIsServed)
        /\ \A s \in Sess : WF_vars(SessionIsServed(s))

---------------------------------------------------------------------------
TypeOK == /\ sess \in [Sess -> {"idle", "asks", "sent"}] /\ Len(line) <= 3 /\ Len(lane) <= 3
          /\ over \in [Subs -> 0..3] /\ before \in [Sess -> 0..3]
\* The store refuses a Will planned on routes that have changed.
NoWillIsRefused == In(lane, "wills") => ~moved
ChangeGoesAlone == Changing => ~Busy
\* One page at most goes before a change, wherever it stands in the line.
AChangeWaitsForOnePage == \A c \in Subs : In(line, c) => over[c] <= 1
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
NoSessionBehindTwoPagesWitness == ~(\E s \in Asking : before[s] = 2)
=============================================================================
