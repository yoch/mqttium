--------------------------- MODULE MLeaseOwnRead ---------------------------
(***************************************************************************)
(* The lease of MInlineLease, with a read the shard decides by itself.     *)
(*                                                                         *)
(* In MInlineLease the shard reads the store only because a message of the *)
(* coordinator asks for it, and each such message withdraws the lease. But *)
(* a session that finds all the reads of its shard in use keeps a place in *)
(* a line, and a message may have it read before its turn comes. The place *)
(* then gives it one more read, which nothing tells the coordinator: it    *)
(* still reserves identifiers on the published lease, and the store may    *)
(* hold rows whose committed claim is on its way to the shard.             *)
(*                                                                         *)
(* The read is two steps, since a message may come between the request     *)
(* and its page.                                                           *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    N, Ids, Cap, Unknown, Replay, ForeignIds, PublishWaits, HoldBehind, ScanGate,
    NotifyAfterStep, Mutation,   \* those of MInlineLease
    ReadsLeased   \* whether a kept place reads a session whose lease is
                  \* published: TRUE before the repair

VARIABLES
    \* those of MInlineLease
    next, applied, kind, pid, adm, replies, store, replayed,
    dirty, acked, elig, inflight, used, count, nonInline, barrier, held, chan, outbox,
    seen, scanned, published, fenced, coreDirty, pendingInl,
    rows, rowPi, foreign, sent, emitted,
    \* the reads of the shard's own
    place,    \* a place kept after a read: "none", "kept" or "used", one a run
    reading   \* whether its read is under way

Lease == INSTANCE MInlineLease

coord == << next, applied, kind, pid, adm, replies, store, replayed,
            dirty, acked, elig, inflight, used, count, nonInline, barrier, held, chan,
            outbox >>
shard == << seen, scanned, published, fenced, coreDirty, pendingInl,
            rows, rowPi, foreign, sent, emitted >>
own == << place, reading >>
vars == << coord, shard, own >>

Init == Lease!Init /\ place = "none" /\ reading = FALSE

-----------------------------------------------------------------------------
(* The steps of MInlineLease that a kept place leaves as they are.         *)
Admit == Lease!Admit /\ UNCHANGED own
StoreApply == Lease!StoreApply /\ UNCHANGED own
ReplayCommit == Lease!ReplayCommit /\ UNCHANGED own
Reply == Lease!Reply /\ UNCHANGED own
Resolve == Lease!Resolve /\ UNCHANGED own
CoordSend == Lease!CoordSend /\ UNCHANGED own
Recv == Lease!Recv /\ UNCHANGED own
ApplyInline == Lease!ApplyInline /\ UNCHANGED own
Ack == Lease!Ack /\ UNCHANGED own
Emit == Lease!Emit /\ UNCHANGED own

\* A message has the session read, whose place stays in the line.
Scan ==
    /\ ~reading /\ Lease!Scan
    /\ place' = IF place = "none" THEN "kept" ELSE place
    /\ UNCHANGED reading

\* Owner::shard_inline_eligibility: no read under way.
TryPublish == ~reading /\ Lease!TryPublish /\ UNCHANGED own

-----------------------------------------------------------------------------
\* DeliveryShardWorker::wake_page_waiters, then Owner::plan_work.
TurnOfKeptPlace ==
    /\ place = "kept" /\ ~reading /\ ~coreDirty /\ ~fenced
    /\ ~published \/ ReadsLeased
    /\ place' = "used" /\ reading' = TRUE
    /\ UNCHANGED << coord, shard >>

\* The page of that read: every row the store holds. The sequence of the
\* last scan (`scanned`) does not move.
OwnPage ==
    /\ reading
    /\ LET st == Lease!LoadFrom([rows |-> rows, pi |-> rowPi, caught |-> TRUE], 0)
       IN rows' = st.rows /\ rowPi' = st.pi
    /\ reading' = FALSE
    /\ UNCHANGED << coord, seen, scanned, published, fenced, coreDirty, pendingInl,
                    foreign, sent, emitted, place >>

Terminal == Lease!Terminal /\ ~reading
Done == Terminal /\ UNCHANGED vars

Next ==
    \/ Admit \/ StoreApply \/ ReplayCommit \/ Reply \/ Resolve \/ CoordSend
    \/ Recv \/ ApplyInline \/ Scan \/ Emit \/ Ack \/ TryPublish
    \/ TurnOfKeptPlace \/ OwnPage \/ Done

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
TypeOK ==
    /\ Lease!TypeOK
    /\ place \in {"none", "kept", "used"} /\ reading \in BOOLEAN

UniqueIds == Lease!UniqueIds
InOrder == Lease!InOrder
NoDuplicate == Lease!NoDuplicate
TerminalDelivered == Lease!TerminalDelivered
TerminalEligible == Lease!TerminalEligible
=============================================================================
