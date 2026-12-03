------------------------- MODULE MSessionOpenBatch -------------------------
EXTENDS Integers, FiniteSets

(*
 * Bounded concurrent distinct-client_id session openings batched into one
 * Writer::apply_group transaction (reserve R4 of docs/missions/L11-optimisation.md,
 * amending ADR 0048 LIFECYCLE_IN_FLIGHT = 1).
 *
 * Distinct fresh / non-destructive-resume Open flights run concurrently up to
 * MaxConcurrent while exclusive lifecycle transitions (takeover, destructive
 * CleanStart, Close, Detach, Expire) run strictly serialized when flights = {}.
 *
 * Lot 14, slice 2: the durable decision of the store is kept apart from what
 * the owner knows. Each flight carries `durable`, the store's decision and its
 * receipt ("none", "committed", "refused", "fenced"), and `stage`, the owner's
 * knowledge. With Faults, a commit may be durable while its answers are lost
 * or unknown (a logged commit whose call fails, record 0045:
 * `PendingOrUnknown` for every member; slice 5: or only some members' answers
 * lost, as replay R1 loses one), and a group may roll back (nothing
 * durable, answers unknown). A flight whose answer did not come times out and
 * is resolved by the store (`ResolveAndFence`): from its receipt if one
 * exists, otherwise by a fence that makes it certainly refused.
 *
 * Mutations:
 * - "none"                 : repaired concurrent-open policy
 * - "AllowSameClient"      : omits distinct client_id check
 * - "NoCapacityGuard"      : omits pending_fresh + sessions < Capacity guard
 * - "AllowExclusiveOverlap": permits Close alongside in-flight BatchOpen
 * - "ResolveRefuses"       : a resolution always refuses (the model before
 *                            Lot 14), whatever the receipt says
 * - "ResolveCommits"       : a resolution always commits, whatever the store
 *                            holds
 *)

CONSTANTS
    MaxClients,
    Capacity,
    MaxConcurrent,
    Faults,
    Mutation

VARIABLES
    store_sessions,
    owner_sessions,
    flights,
    next_op,
    batch_committed,
    mixed_capacity_batch_committed,
    unexpected_refusal,
    unanswered_commit,
    mixed_batch_unanswered,
    rollback_resolved

vars == <<
    store_sessions, owner_sessions, flights, next_op,
    batch_committed, mixed_capacity_batch_committed, unexpected_refusal,
    unanswered_commit, mixed_batch_unanswered, rollback_resolved
>>

witnesses == << batch_committed, mixed_capacity_batch_committed,
                unexpected_refusal, unanswered_commit, mixed_batch_unanswered,
                rollback_resolved >>

Clients == 1..MaxClients
Ops == 1..6

FlightRecord == [
    op : Ops,
    client : Clients,
    kind : {"BatchOpen", "ExclusiveOpen", "ExclusiveClose"},
    creates : BOOLEAN,
    at_capacity : BOOLEAN,
    stage : {"Submitted", "Committed", "Refused", "Indeterminate"},
    durable : {"none", "committed", "refused", "fenced"},
    rolled_back : BOOLEAN
]

Init ==
    /\ store_sessions = {}
    /\ owner_sessions = {}
    /\ flights = {}
    /\ next_op = 1
    /\ batch_committed = FALSE
    /\ mixed_capacity_batch_committed = FALSE
    /\ unexpected_refusal = FALSE
    /\ unanswered_commit = FALSE
    /\ mixed_batch_unanswered = FALSE
    /\ rollback_resolved = FALSE

TypeOK ==
    /\ store_sessions \subseteq Clients
    /\ owner_sessions \subseteq Clients
    /\ flights \subseteq FlightRecord
    /\ next_op \in 1..7
    /\ batch_committed \in BOOLEAN
    /\ mixed_capacity_batch_committed \in BOOLEAN
    /\ unexpected_refusal \in BOOLEAN
    /\ unanswered_commit \in BOOLEAN
    /\ mixed_batch_unanswered \in BOOLEAN
    /\ rollback_resolved \in BOOLEAN

PendingFresh == Cardinality({ f \in flights : f.creates })
AllBatchSafe == \A f \in flights : f.kind = "BatchOpen"
DistinctClient(c) == \A f \in flights : f.client # c

\* The owner's knowledge once an answer for a decision arrives.
Known(d) == IF d = "committed" THEN "Committed" ELSE "Refused"

\* A flight the store has not decided yet: submitted, or timed out with its
\* resolution still on its way (the commit may reach the store first).
Undecided(f) == f.durable = "none" /\ f.stage \in {"Submitted", "Indeterminate"}

NewFlight(c, kind, creates, at_cap) == [
    op |-> next_op,
    client |-> c,
    kind |-> kind,
    creates |-> creates,
    at_capacity |-> at_cap,
    stage |-> "Submitted",
    durable |-> "none",
    rolled_back |-> FALSE
]

\* A batch-safe Open of client c (a fresh open, or a non-destructive resume).
SubmitBatchOpenOf(c) ==
    LET creates == c \notin owner_sessions
        at_cap == creates /\ Cardinality(owner_sessions) = Capacity
    IN
    /\ next_op \in Ops
    /\ Cardinality(flights) < MaxConcurrent
    /\ AllBatchSafe
    /\ (Mutation = "AllowSameClient" \/ DistinctClient(c))
    /\ (Mutation = "NoCapacityGuard"
        \/ ~creates
        \/ flights = {}
        \/ Cardinality(owner_sessions) + PendingFresh < Capacity)
    /\ flights' = flights \cup {NewFlight(c, "BatchOpen", creates, at_cap)}
    /\ next_op' = next_op + 1
    /\ UNCHANGED << store_sessions, owner_sessions >>
    /\ UNCHANGED witnesses

SubmitBatchOpen == \E c \in Clients : SubmitBatchOpenOf(c)

\* Exclusive Open: a takeover or destructive clean_start of an existing
\* session, or an open by a new client that is not batch-safe (no Will, no
\* session expiry) at the capacity boundary, which the store refuses for
\* SessionCapacityExceeded.
SubmitExclusiveOpen ==
    /\ next_op \in Ops
    /\ flights = {}
    /\ \E c \in Clients :
        LET creates == c \notin owner_sessions IN
        /\ (~creates \/ Cardinality(owner_sessions) = Capacity)
        /\ flights' = {NewFlight(c, "ExclusiveOpen", creates, creates)}
        /\ next_op' = next_op + 1
        /\ UNCHANGED << store_sessions, owner_sessions >>
        /\ UNCHANGED witnesses

SubmitExclusiveClose ==
    /\ next_op \in Ops
    /\ (Mutation = "AllowExclusiveOverlap" \/ flights = {})
    /\ \E c \in owner_sessions :
        /\ (Mutation = "AllowExclusiveOverlap" \/ DistinctClient(c))
        /\ flights' = flights \cup {NewFlight(c, "ExclusiveClose", FALSE, FALSE)}
        /\ next_op' = next_op + 1
        /\ UNCHANGED << store_sessions, owner_sessions >>
        /\ UNCHANGED witnesses

\* Atomic group commit of 1..K undecided BatchOpen flights
\* (Writer::apply_group). The store decides every member and keeps a receipt
\* of each decision. The answers of the members in `answered` reach the
\* owner; with Faults, the commit can be durable while the answers of the
\* others are lost or unknown (a logged commit whose call fails, record
\* 0045: every member; one answer lost between the group's answers and
\* their publication: that member), and their owner's stage is unchanged.
\* Without Faults every answer arrives.
CommitGroup(batch, answered) ==
    /\ batch # {}
    /\ batch \subseteq flights
    /\ \A f \in batch : f.kind = "BatchOpen" /\ Undecided(f) /\ ~f.rolled_back
    /\ answered \subseteq batch
    /\ (Faults \/ answered = batch)
    \* Commit members sequentially inside one atomic transaction.
    \* Existing clients (resumes) always commit; new clients commit iff
    \* all new clients fit in remaining Capacity, else are refused for
    \* SessionCapacityExceeded. A fresh open admitted alone at capacity
    \* (`at_capacity`) is an expected refusal even when a detached resume
    \* joins its batch.
    /\ LET new_clients == { f.client : f \in batch } \ store_sessions
           room == Capacity - Cardinality(store_sessions)
           all_fit == Cardinality(new_clients) <= room
           accepted_clients == IF all_fit THEN new_clients ELSE {}
           Decision(f) == IF f.client \in store_sessions \/ f.client \in accepted_clients
                          THEN "committed" ELSE "refused"
           decided == {
               [f EXCEPT !.durable = Decision(f),
                         !.stage = IF f \in answered THEN Known(Decision(f)) ELSE f.stage]
               : f \in batch
           }
           mixed == (\E u \in decided : u.durable = "committed")
                    /\ (\E u \in decided : u.durable = "refused")
           unexpected == ~all_fit /\ (\E f \in batch : f.creates /\ ~f.at_capacity)
           unanswered == \E f \in batch \ answered : f.client \in accepted_clients
       IN
           /\ store_sessions' = store_sessions \cup accepted_clients
           /\ flights' = (flights \ batch) \cup decided
           /\ batch_committed' = (batch_committed \/ Cardinality(batch) >= 2)
           /\ mixed_capacity_batch_committed' = (mixed_capacity_batch_committed \/ mixed)
           /\ unexpected_refusal' = (unexpected_refusal \/ unexpected)
           /\ unanswered_commit' = (unanswered_commit \/ unanswered)
           /\ mixed_batch_unanswered' = (mixed_batch_unanswered \/ (answered = {} /\ mixed))
           /\ UNCHANGED << owner_sessions, next_op, rollback_resolved >>

GroupCommitBatch ==
    LET sub == { f \in flights : f.kind = "BatchOpen" /\ Undecided(f) /\ ~f.rolled_back } IN
    \E batch \in (SUBSET sub \ {{}}) :
        \E answered \in (IF Faults THEN SUBSET batch ELSE {batch}) :
            CommitGroup(batch, answered)

\* With Faults: the group's commit fails and rolls back. Nothing is durable,
\* no receipt exists, and every member is answered PendingOrUnknown.
GroupRollback ==
    LET sub == { f \in flights : f.kind = "BatchOpen" /\ Undecided(f) /\ ~f.rolled_back } IN
    /\ Faults
    /\ sub # {}
    /\ \E batch \in (SUBSET sub \ {{}}) :
        /\ flights' = (flights \ batch) \cup {[f EXCEPT !.rolled_back = TRUE] : f \in batch}
        /\ UNCHANGED << store_sessions, owner_sessions, next_op >>
        /\ UNCHANGED witnesses

CommitExclusive ==
    \E f \in flights, answered \in (IF Faults THEN BOOLEAN ELSE {TRUE}) :
        /\ f.kind # "BatchOpen"
        /\ Undecided(f)
        /\ ~f.rolled_back
        /\ IF f.kind = "ExclusiveClose" THEN
                /\ store_sessions' = store_sessions \ {f.client}
                /\ flights' = (flights \ {f}) \cup {[f EXCEPT
                        !.durable = "committed",
                        !.stage = IF answered THEN "Committed" ELSE f.stage]}
                /\ unanswered_commit' = (unanswered_commit \/ ~answered)
           ELSE \* ExclusiveOpen (takeover / destructive clean_start commits;
                \* a new client at capacity is refused cleanly)
                LET ok == (f.client \in store_sessions) \/ (Cardinality(store_sessions) < Capacity)
                    d == IF ok THEN "committed" ELSE "refused"
                IN
                /\ store_sessions' = IF ok THEN store_sessions \cup {f.client} ELSE store_sessions
                /\ flights' = (flights \ {f}) \cup {[f EXCEPT
                        !.durable = d,
                        !.stage = IF answered THEN Known(d) ELSE f.stage]}
                /\ unanswered_commit' = (unanswered_commit \/ (~answered /\ ok))
        /\ UNCHANGED << owner_sessions, next_op, batch_committed,
                        mixed_capacity_batch_committed, unexpected_refusal,
                        mixed_batch_unanswered, rollback_resolved >>

\* The owner asks the store to resolve a flight whose answer has not come
\* (Owner::plan_session_deadline at its result deadline, or an answer
\* PendingOrUnknown).
TimeoutAndResolveOf(f) ==
    /\ f \in flights
    /\ f.stage = "Submitted"
    /\ flights' = (flights \ {f}) \cup {[f EXCEPT !.stage = "Indeterminate"]}
    /\ UNCHANGED << store_sessions, owner_sessions, next_op >>
    /\ UNCHANGED witnesses

TimeoutAndResolve == \E f \in flights : TimeoutAndResolveOf(f)

\* The store's `resolve_and_fence`: a decided operation is answered from its
\* receipt; an undecided one is fenced (it never executes later) and
\* answered as refused. The owner learns the outcome. The mutants guess.
ResolveIndeterminateOf(f) ==
    /\ f \in flights
    /\ f.stage = "Indeterminate"
    /\ LET d == IF f.durable = "none" THEN "fenced" ELSE f.durable
           known == CASE Mutation = "ResolveRefuses" -> "Refused"
                      [] Mutation = "ResolveCommits" -> "Committed"
                      [] OTHER -> Known(d)
       IN
       /\ flights' = (flights \ {f}) \cup {[f EXCEPT !.durable = d, !.stage = known]}
       /\ rollback_resolved' = (rollback_resolved \/ (f.rolled_back /\ f.durable = "none"))
    /\ UNCHANGED << store_sessions, owner_sessions, next_op, batch_committed,
                    mixed_capacity_batch_committed, unexpected_refusal,
                    unanswered_commit, mixed_batch_unanswered >>

ResolveIndeterminate == \E f \in flights : ResolveIndeterminateOf(f)

\* Owner may receive and apply completed flight results in ANY order.
ApplyResultOf(f) ==
    /\ f \in flights
    /\ f.stage \in {"Committed", "Refused"}
    /\ flights' = flights \ {f}
    /\ owner_sessions' =
        IF f.stage = "Committed" THEN
            IF f.kind = "ExclusiveClose" THEN owner_sessions \ {f.client}
            ELSE owner_sessions \cup {f.client}
        ELSE owner_sessions
    /\ UNCHANGED << store_sessions, next_op >>
    /\ UNCHANGED witnesses

ApplyResult == \E f \in flights : ApplyResultOf(f)

Done ==
    /\ next_op = 7
    /\ flights = {}
    /\ UNCHANGED vars

Next ==
    \/ SubmitBatchOpen
    \/ SubmitExclusiveOpen
    \/ SubmitExclusiveClose
    \/ GroupCommitBatch
    \/ GroupRollback
    \/ CommitExclusive
    \/ TimeoutAndResolve
    \/ ResolveIndeterminate
    \/ ApplyResult
    \/ Done

Spec == Init /\ [][Next]_vars

CapacityRespected ==
    /\ Cardinality(store_sessions) <= Capacity
    /\ Cardinality(owner_sessions) <= Capacity

AtMostOneFlightPerClient ==
    \A f1, f2 \in flights : (f1 # f2) => (f1.client # f2.client)

NoExclusiveOverlap ==
    (\E f \in flights : f.kind # "BatchOpen") => (Cardinality(flights) = 1)

OwnerStoreConsistentWhenIdle ==
    (flights = {}) => (owner_sessions = store_sessions)

NoUnexpectedBatchRefusal ==
    ~unexpected_refusal

\* What the owner knows never contradicts what the store decided: a flight
\* known committed has a commit receipt, one known refused has a refusal
\* receipt or a fence.
KnowledgeMatchesDecision ==
    \A f \in flights :
        /\ (f.stage = "Committed" => f.durable = "committed")
        /\ (f.stage = "Refused" => f.durable \in {"refused", "fenced"})

NeverBatched ==
    ~batch_committed

NeverMixedCapacityBatch ==
    ~mixed_capacity_batch_committed

\* Reachability: a durable commit whose answer never reached the owner.
NeverCommittedUnanswered ==
    ~unanswered_commit

\* Reachability: the mixed at-capacity group (a refusal and a resume)
\* committed while every answer was lost.
NeverMixedBatchUnanswered ==
    ~mixed_batch_unanswered

\* Reachability: a member of a rolled-back group resolved (by a fence).
NeverRollbackResolved ==
    ~rollback_resolved

=============================================================================
