--------------------------- MODULE MLeaseOwnRead ---------------------------
(***************************************************************************)
(* The lease of MInlineLease, with a read the shard decides by itself.     *)
(*                                                                         *)
(* In MInlineLease the shard reads the store only because a message of the *)
(* coordinator asks for it, and each such message withdraws the lease. It  *)
(* has other reasons. When all its reads are in use a session keeps a      *)
(* place, and may be read by another way before its turn comes. And a row  *)
(* that is not sent yet may be without its content, which a read brings    *)
(* back. Nothing tells the coordinator, which still reserves identifiers   *)
(* on the published lease: the store may hold rows whose committed claim   *)
(* is on its way to the shard.                                             *)
(*                                                                         *)
(* The read is two steps, since a message may come between the request     *)
(* and its page.                                                           *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    N, Ids, Cap, Unknown, Replay, ForeignIds, PublishWaits, HoldBehind, ScanGate,
    NotifyAfterStep, Mutation,   \* those of MInlineLease
    Ways,     \* why the shard reads by itself: "place", a place is kept after
              \* the read it was for; "claim", a committed claim finds no room
              \* for its content; "given-up", a row that waits gives its own up
    OwnRead   \* what such a read brings while the lease is published:
              \* "every-row", what the store holds;
              \* "rows-held", the contents of the rows the shard holds, and
              \* no read if none lacks its content;
              \* "judged-at-its-page", the same, by the lease when the page comes

VARIABLES
    \* those of MInlineLease
    next, applied, kind, pid, adm, replies, store, replayed,
    dirty, acked, elig, inflight, used, count, nonInline, barrier, held, chan, outbox,
    seen, scanned, published, fenced, coreDirty, pendingInl,
    rows, rowPi, foreign, sent, emitted,
    \* the reads of the shard's own
    bare,     \* rows of the shard, not sent, without their content
    lost,     \* rows that have been without it: once each, so that a run ends
    place,    \* a place kept after a read: "none", "kept" or "used", one a run
    reading,  \* the read under way: "none", "every-row" or "rows-held"
    asked     \* the rows it was asked for

Lease == INSTANCE MInlineLease

coord == << next, applied, kind, pid, adm, replies, store, replayed,
            dirty, acked, elig, inflight, used, count, nonInline, barrier, held, chan,
            outbox >>
shard == << seen, scanned, published, fenced, coreDirty, pendingInl,
            rows, rowPi, foreign, sent, emitted >>
own == << bare, lost, place, reading, asked >>
vars == << coord, shard, own >>

Init ==
    /\ Lease!Init
    /\ bare = {} /\ lost = {} /\ place = "none" /\ reading = "none" /\ asked = {}

-----------------------------------------------------------------------------
(* The steps of MInlineLease that the contents leave as they are.          *)
Admit == Lease!Admit /\ UNCHANGED own
StoreApply == Lease!StoreApply /\ UNCHANGED own
ReplayCommit == Lease!ReplayCommit /\ UNCHANGED own
Reply == Lease!Reply /\ UNCHANGED own
Resolve == Lease!Resolve /\ UNCHANGED own
CoordSend == Lease!CoordSend /\ UNCHANGED own
Recv == Lease!Recv /\ UNCHANGED own
ApplyInline == Lease!ApplyInline /\ UNCHANGED own
Ack == Lease!Ack /\ UNCHANGED own

\* A read that a message asked for brings the contents too.
Scan ==
    /\ reading = "none" /\ Lease!Scan /\ bare' = {}
    /\ place' = IF "place" \in Ways /\ place = "none" THEN "kept" ELSE place
    /\ UNCHANGED << lost, reading, asked >>

\* A row without its content stops those behind it.
Emit ==
    /\ rows \ sent # {}
    /\ Lease!Min(rows \ sent) \notin bare
    /\ Lease!Emit /\ UNCHANGED own

\* Owner::shard_inline_eligibility: no read owed or under way.
TryPublish == bare = {} /\ reading = "none" /\ Lease!TryPublish /\ UNCHANGED own

-----------------------------------------------------------------------------
\* Owner::step_shard_inline_committed, without room for the content.
ClaimWithoutRoom ==
    /\ "claim" \in Ways
    /\ Lease!ApplyInline
    /\ LET p == Head(pendingInl) IN
       /\ p \notin rows \cup lost
       /\ bare' = bare \cup {p}
       /\ lost' = lost \cup {p}
    /\ UNCHANGED << place, reading, asked >>

\* Owner::evict_unsendable_payloads, for a session that is connected.
GiveUp ==
    /\ "given-up" \in Ways
    /\ \E p \in rows \ (sent \cup lost) :
        /\ bare' = bare \cup {p}
        /\ lost' = lost \cup {p}
    /\ UNCHANGED << coord, shard, place, reading, asked >>

\* Owner::plan_page_read, for rows without their content. A read that a
\* message asked for goes first.
AskOwnRead ==
    /\ bare # {} /\ reading = "none" /\ ~coreDirty /\ ~fenced
    /\ reading' = IF published /\ OwnRead # "every-row" THEN "rows-held" ELSE "every-row"
    /\ asked' = bare
    /\ UNCHANGED << coord, shard, bare, lost, place >>

\* A session read since it took its place has its turn all the same.
TurnOfKeptPlace ==
    /\ place = "kept" /\ reading = "none" /\ ~coreDirty /\ ~fenced
    /\ ~published \/ OwnRead = "every-row"
    /\ place' = "used"
    /\ reading' = "every-row" /\ asked' = bare
    /\ UNCHANGED << coord, shard, bare, lost >>

\* The page of either. The sequence of the last scan (`scanned`) does not move.
OwnPage ==
    /\ reading # "none"
    /\ LET contents == IF OwnRead = "judged-at-its-page" THEN published
                       ELSE reading = "rows-held"
           st == Lease!LoadFrom([rows |-> rows, pi |-> rowPi, caught |-> TRUE], 0)
       IN IF contents THEN UNCHANGED << rows, rowPi >>
          ELSE rows' = st.rows /\ rowPi' = st.pi
    /\ bare' = bare \ asked
    /\ reading' = "none" /\ asked' = {}
    /\ UNCHANGED << coord, seen, scanned, published, fenced, coreDirty, pendingInl,
                    foreign, sent, emitted, lost, place >>

Terminal == Lease!Terminal /\ reading = "none"
Done == Terminal /\ UNCHANGED vars

Next ==
    \/ Admit \/ StoreApply \/ ReplayCommit \/ Reply \/ Resolve \/ CoordSend
    \/ Recv \/ ApplyInline \/ Scan \/ Emit \/ Ack \/ TryPublish
    \/ ClaimWithoutRoom \/ GiveUp \/ AskOwnRead \/ TurnOfKeptPlace \/ OwnPage \/ Done

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
TypeOK ==
    /\ Lease!TypeOK
    /\ bare \subseteq rows \ sent /\ lost \subseteq 0..N /\ asked \subseteq 0..N
    /\ place \in {"none", "kept", "used"}
    /\ reading \in {"none", "every-row", "rows-held"}

UniqueIds == Lease!UniqueIds
InOrder == Lease!InOrder
NoDuplicate == Lease!NoDuplicate
TerminalDelivered == Lease!TerminalDelivered
TerminalEligible == Lease!TerminalEligible

\* When nothing more happens, no row waits for its content.
NoContentForgotten == Terminal => bare = {}
=============================================================================
