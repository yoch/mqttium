------------------------------ MODULE M1aAccept ------------------------------
(***************************************************************************)
(* M1aAccept: M1a with a store adapter that answers a business Persist at  *)
(* its acceptance (record 0001, "When the delay starts"; commit 55bb8366). *)
(*                                                                         *)
(* The direct writer of the single-owner runtime applies the command when  *)
(* the sink accepts Persist and queues its answer before any later input   *)
(* of the owner. The core then arms no deadline for that Persist: none     *)
(* could fire before the answer. An answer that leaves the outcome         *)
(* unknown arms the first deadline, and the resolution goes on as in M1a.  *)
(*                                                                         *)
(* The module reuses the state, the actions and the invariants of M1a. It  *)
(* replaces Submit by SubmitAnswered, adds DeliverAnswer, and records the  *)
(* deadline firings and armings in its own history. Every Persist of M1a   *)
(* is an admission, a business command: none keeps the deadline that       *)
(* session lifecycle and will commands keep.                               *)
(*                                                                         *)
(* Not in NextAccept, because the direct mode has no such step:            *)
(* Represent (the core never presents an unresolved identity again; a      *)
(* deadline emits ResolveAndFence), and HoldCommand, ReleaseCommand,       *)
(* ApplyCommand, RejectCommand (tCmd stays empty: no command waits         *)
(* between its acceptance and its application).                            *)
(*                                                                         *)
(* AcceptMutation selects one wrong predicate of the new mode; Mutation    *)
(* of M1a stays "none" in every configuration of this module.              *)
(***************************************************************************)
EXTENDS M1a

CONSTANT AcceptMutation

AcceptMutations == {"none", "UnknownArmsNothing", "ArmAtAcceptToo"}

ASSUME AcceptMutation \in AcceptMutations

VARIABLES
    tAnswer,    \* answers queued at acceptance, ahead of any later input;
                \* the adapter's claim: never lost, erased by a crash only
    hArms,      \* history: per identity, the deadlines armed outside a
                \* resolution (at acceptance, or by an unknown answer)
    hFired      \* history: identities a deadline fired for

newv  == <<tAnswer, hArms, hFired>>
varsA == <<vars, newv>>

TypeOKAccept ==
    /\ TypeOK
    /\ tAnswer \subseteq Results
    /\ hArms \in [Ops -> 0..2]
    /\ hFired \subseteq Ops

InitAccept ==
    /\ Init
    /\ tAnswer = {}
    /\ hArms = [o \in Ops |-> 0]
    /\ hFired = {}

(***************************************************************************)
(* Acceptance answered at once. The core's step (Prepared -> Submitted,    *)
(* no deadline drawn) and the sink's acceptance, application and queued    *)
(* answer are one step: between them the Persist waits in the effect box,  *)
(* and nothing about it is unknown yet (record 0001). The store applies    *)
(* the command; its answer is the truth, or unknown (a lost answer of an   *)
(* applied command). A refusal of the store's own (RejectCommand of M1a)   *)
(* fences the identity.                                                    *)
(***************************************************************************)
Reported(truth, unknown) == IF unknown THEN "PendingOrUnknown" ELSE truth

SubmitAnswered(o) ==
    LET r == RecipeOf(o) IN
    /\ proc = "up" /\ vKnow[o] = "Prepared"
    /\ hPresented' = hPresented \cup {<<o, r>>}
    /\ vKnow' = [vKnow EXCEPT ![o] = "Submitted"]
    /\ IF AcceptMutation = "ArmAtAcceptToo"
       THEN /\ vDeadline' = [vDeadline EXCEPT ![o] = TRUE]
            /\ hArms' = [hArms EXCEPT ![o] = @ + 1]
       ELSE UNCHANGED <<vDeadline, hArms>>
    /\ \E unknown \in BOOLEAN :
        \/ /\ dDecision[o] = "none" /\ SlotFree(r)
           /\ Commit(o, r)
           /\ tAnswer' = tAnswer \cup
                  {[op |-> o, out |-> Reported("Committed", unknown)]}
           /\ UNCHANGED <<dEpoch, dNextOp>>
        \* The slot is taken, or the store refuses for a reason of its own.
        \/ /\ dDecision[o] = "none"
           /\ Fence(o)
           /\ tAnswer' = tAnswer \cup
                  {[op |-> o, out |-> Reported("RejectedCertain", unknown)]}
           /\ UNCHANGED <<dPub, dSlot, dObl, dAcct, dEpoch, dNextOp, hAdmit>>
    /\ UNCHANGED <<vSlot, vOp, vPrep, vFault, internal, conn, external,
                   client, env, hKnown, hRefused, hAuth, hEvents, hFired>>

(***************************************************************************)
(* The core applies the answer queued at acceptance. An unknown answer     *)
(* arms the first deadline when none is armed.                             *)
(***************************************************************************)
DeliverAnswer(r) ==
    LET o == r.op
        k == vKnow[o]
    IN
    /\ proc = "up" /\ r \in tAnswer
    /\ tAnswer' = tAnswer \ {r}
    /\ \/ /\ k \in {"Submitted", "Unknown"} /\ r.out = "Committed"
          /\ vKnow' = [vKnow EXCEPT ![o] = "Committed"]
          /\ vDeadline' = [vDeadline EXCEPT ![o] = FALSE]
          /\ hKnown' = hKnown \cup {o}
          /\ UNCHANGED <<hRefused, hArms>>
       \/ /\ k \in {"Submitted", "Unknown"} /\ r.out = "RejectedCertain"
          /\ vKnow' = [vKnow EXCEPT ![o] = "Rejected"]
          /\ vDeadline' = [vDeadline EXCEPT ![o] = FALSE]
          /\ hRefused' = hRefused \cup {o}
          /\ UNCHANGED <<hKnown, hArms>>
       \/ /\ k \in {"Submitted", "Unknown"} /\ r.out = "PendingOrUnknown"
          /\ vKnow' = [vKnow EXCEPT ![o] = "Unknown"]
          /\ IF ~vDeadline[o] /\ AcceptMutation # "UnknownArmsNothing"
             THEN /\ vDeadline' = [vDeadline EXCEPT ![o] = TRUE]
                  /\ hArms' = [hArms EXCEPT ![o] = @ + 1]
             ELSE UNCHANGED <<vDeadline, hArms>>
          /\ UNCHANGED <<hKnown, hRefused>>
       \* Not reachable (AnswerFindsSubmitted); absorbed for totality.
       \/ /\ k \notin {"Submitted", "Unknown"}
          /\ UNCHANGED <<vKnow, vDeadline, hKnown, hRefused, hArms>>
    /\ UNCHANGED <<durable, vSlot, vOp, vPrep, vFault, internal, conn,
                   external, client, env, hAdmit, hPresented, hFenced, hAuth,
                   hEvents, hFired>>

\* The deadline of M1a: it asks for a resolution and stays armed.
TimeoutA(o) ==
    /\ Timeout(o)
    /\ hFired' = hFired \cup {o}
    /\ UNCHANGED <<tAnswer, hArms>>

\* A crash also erases the answers queued at acceptance.
CrashA ==
    /\ Crash
    /\ tAnswer' = {}
    /\ UNCHANGED <<hArms, hFired>>

QuiescentA == Terminal /\ tAnswer = {} /\ UNCHANGED varsA

NextAccept ==
    \/ /\ \/ \E p \in Pubs : \/ ClientPublish(p) \/ ClientResend(p)
                             \/ Receive(p) \/ Prepare(p)
                             \/ Authorize(p) \/ Refuse(p)
          \/ ClientReconnect
          \/ \E f \in xWire : ClientObserve(f)
          \/ \E f \in xAuth : SubmitFrame(f)
          \/ \E o \in Ops : Resolve(o)
          \/ \E r \in tResult : DeliverResult(r) \/ LoseResult(r)
          \/ Recover
       /\ UNCHANGED newv
    \/ \E o \in Ops : SubmitAnswered(o) \/ TimeoutA(o)
    \/ \E r \in tAnswer : DeliverAnswer(r)
    \/ CrashA
    \/ QuiescentA

SpecAccept == InitAccept /\ [][NextAccept]_varsA

(***************************************************************************)
(* Safety. No fairness is assumed.                                         *)
(***************************************************************************)

\* Every invariant M1a-safety.cfg checks, in this mode.
InheritedSafety ==
    /\ OneAdmissionPerExchange
    /\ AtomicObligations
    /\ AnswerOnKnowledge
    /\ OneRecipePerIdentity
    /\ FenceForbidsExecution
    /\ AccountsMatch
    /\ KnowledgeSound
    /\ TerminalKnowledgeStable
    /\ DelayedCommandKept

\* The elision itself: a deadline runs only for an outcome the core holds
\* as unknown. No deadline at acceptance, none after a terminal answer.
DeadlineOnlyOnUnknown ==
    \A o \in Ops : vDeadline[o] => vKnow[o] = "Unknown"

\* No resolution without a deadline: a deadline fired, or a resolution is
\* pending, only for an identity a deadline was armed for.
ResolutionNeedsDeadline ==
    \A o \in Ops : (o \in hFired \/ o \in tResolve) => hArms[o] >= 1

\* No double arming: one deadline is armed outside a resolution per
\* identity; later ones are armed by the deadline that fires (Timeout).
OneArmingPerOperation ==
    \A o \in Ops : hArms[o] <= 1

\* The adapter's claim: the answer queued at acceptance reaches the core
\* before anything else about its identity.
AnswerFindsSubmitted ==
    \A r \in tAnswer : vKnow[r.op] = "Submitted"

(***************************************************************************)
(* Non-vacuity: an unknown answer at acceptance, the deadline it armed     *)
(* fired, the resolution established the commit, and the client holds      *)
(* PUBREC on its first connection.                                         *)
(***************************************************************************)
ReachUnknownDeadlineResolution ==
    \E p \in Pubs :
        /\ kPhase[p] = "acked" /\ kSentGen[p] = 1
        /\ vOp[p] # NoOp
        /\ hArms[vOp[p]] = 1 /\ vOp[p] \in hFired
        /\ vKnow[vOp[p]] = "Committed"

NoUnknownDeadlineResolution == ~ReachUnknownDeadlineResolution

(***************************************************************************)
(* Liveness. The broker's actions of FairBroker in M1a, with SubmitAnswered *)
(* for Submit and the delivery of the answer queued at acceptance. Nothing *)
(* is assumed of the client, the peer or the bench.                        *)
(***************************************************************************)
FairAccept ==
    /\ \A o \in Ops :
        /\ WF_varsA(Resolve(o) /\ UNCHANGED newv)
        /\ WF_varsA(TimeoutA(o))
        /\ WF_varsA(SubmitAnswered(o))
        /\ WF_varsA(\E r \in tAnswer : r.op = o /\ DeliverAnswer(r))
        /\ \A out \in Outcomes :
            WF_varsA(DeliverResult([op |-> o, out |-> out]) /\ UNCHANGED newv)
    /\ \A p \in Pubs :
        /\ WF_varsA(Authorize(p) /\ UNCHANGED newv)
        /\ WF_varsA(Refuse(p) /\ UNCHANGED newv)
        /\ WF_varsA(\E f \in xAuth : f.pub = p /\ SubmitFrame(f) /\ UNCHANGED newv)
        /\ WF_varsA(Receive(p) /\ UNCHANGED newv)
        /\ WF_varsA(Prepare(p) /\ UNCHANGED newv)
    /\ WF_varsA(Recover /\ UNCHANGED newv)

LiveSpecAccept == SpecAccept /\ FairAccept

\* An operation whose answer is unknown is eventually resolved, and its
\* exchange answered: the analogue of LivePathResolves of M1a.
UnknownResolves ==
    /\ \A o \in Ops :
        (vKnow[o] = "Unknown") ~> (vKnow[o] \in {"Committed", "Rejected"})
    /\ \A p \in Pubs :
        (vSlot[p] = "AdmissionPending" /\ vKnow[vOp[p]] = "Unknown")
            ~> Answered(p)

=============================================================================
