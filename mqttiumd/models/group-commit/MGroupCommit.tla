---------------------------- MODULE MGroupCommit ----------------------------
EXTENDS Naturals, Sequences, FiniteSets

\* One call, with an optional split after Split. Each part has its own sync.
CONSTANTS NumMembers, Repeats, Settled, Faults, Mutation, Split
Members == 1..NumMembers
OpOf == [m \in Members |-> IF m \in Repeats THEN 1 ELSE m]
Owner == [m \in Members |-> 1]
ASSUME /\ NumMembers \in Nat \ {0} /\ Split \in 0..(NumMembers-1)
       /\ Repeats \subseteq 2..NumMembers /\ Settled \subseteq Members
       /\ Faults \in BOOLEAN
       /\ Mutation \in {"none","Early","Prefix","SkipRefusal","Reverse","Certain","Forget"}

\* Inputs fix the guard outcomes. A conflict needs the state left by the
\* earlier member: two opens of the same client under different identities.
Modes == {"accept","refuse","conflict"} \cup (IF Faults THEN {"noRoom"} ELSE {})
Initial == [o \in Members |-> IF o \in Settled THEN "applied" ELSE "absent"]
Empty == [m \in Members |-> "none"]
Counts(d) == [o \in Members |-> IF d[o] = "applied" THEN 1 ELSE 0]
Answer(s) == CASE s = "applied" -> "Committed" [] s = "rejected" -> "Rejected"
               [] s = "fenced" -> "Fenced" [] OTHER -> "Unknown"

VARIABLES plan, pc, first, cur, frame, tail, failed, kept,
          live, durable, effects, reply, wrote, released, known, killed
vars == <<plan, pc, first, cur, frame, tail, failed, kept,
          live, durable, effects, reply, wrote, released, known, killed>>

Last == IF first <= Split THEN Split ELSE NumMembers
Part == first..Last
Needed == {m \in Part : live[OpOf[m]] = "absent"}
ChooseResult(d,o) ==
    CASE d[o] # "absent" -> d[o]
      [] plan[o] = "noRoom" -> "absent"
      [] plan[o] = "refuse" \/ (o # 1 /\ plan[o] = "conflict" /\ d[1] = "applied")
         -> "rejected"
      [] OTHER -> "applied"

\* Disk is represented by its replay, independent of the live loop.
\* kept records the intended surviving positions, independent of decoding.
RECURSIVE Replay(_,_,_)
Replay(d, ids, backwards) ==
    IF ids = {} THEN d
    ELSE LET m == CHOOSE i \in ids : \A j \in ids : IF backwards THEN i >= j ELSE i <= j
             o == OpOf[m]
         IN Replay([d EXCEPT ![o] = ChooseResult(d,o)], ids \ {m}, backwards)
ReadFrame(ids) == Replay(durable, ids, Mutation = "Reverse")
Expected == Replay(Initial, kept, FALSE)

Init ==
    /\ plan \in [Members -> Modes]
    /\ pc = "idle" /\ first = 1 /\ cur = 1
    /\ frame = {} /\ tail = {} /\ failed = {} /\ kept = {}
    /\ live = Initial /\ durable = Initial /\ effects = Counts(Initial)
    /\ reply = Empty /\ released = Empty /\ known = Empty
    /\ wrote = [m \in Members |-> FALSE] /\ killed = FALSE

Begin ==
    /\ pc = "idle"
    /\ pc' = "encode"
    /\ UNCHANGED <<plan,first,cur,frame,tail,failed,kept,live,durable,effects,
                   reply,wrote,released,known,killed>>

\* Read-only members still get an answer in their original position.
Encode ==
    /\ pc = "encode"
    /\ frame' = Needed
    /\ pc' = IF Needed = {} THEN "member" ELSE "append"
    /\ UNCHANGED <<plan,first,cur,tail,failed,kept,live,durable,effects,
                   reply,wrote,released,known,killed>>

\* A fresh append overwrites any previous uncut tail.
WriteFrame ==
    /\ pc = "append"
    /\ tail' = frame /\ pc' = "sync"
    /\ released' = IF Mutation = "Early"
                   THEN [released EXCEPT ![first] = "Committed"] ELSE released
    /\ UNCHANGED <<plan,first,cur,frame,failed,kept,live,durable,effects,
                   reply,wrote,known,killed>>

SyncFrame ==
    /\ pc = "sync"
    /\ pc' = "member" /\ tail' = {}
    /\ kept' = kept \cup Needed
    /\ durable' = ReadFrame(frame)
    /\ UNCHANGED <<plan,first,cur,frame,failed,live,effects,
                   reply,wrote,released,known,killed>>

SyncFails ==
    /\ pc = "sync" /\ Faults
    /\ pc' = "cut"
    /\ UNCHANGED <<plan,first,cur,frame,tail,failed,kept,live,durable,effects,
                   reply,wrote,released,known,killed>>

\* A failed cut can leave a whole frame. A failure with a writer makes
\* the entire part unknown, including any already settled neighbour.
CutFrame ==
    /\ pc = "cut"
    /\ tail' \in {{},frame} /\ pc' = "decide"
    /\ failed' = failed \cup (IF \E m \in frame : plan[OpOf[m]] # "noRoom" THEN Part ELSE frame)
    /\ LET writing == \E m \in frame : plan[OpOf[m]] # "noRoom"
       IN reply' = [m \in Members |->
            IF m \notin Part THEN reply[m]
            ELSE IF Mutation = "Certain" THEN "Rejected"
            ELSE IF writing THEN "Unknown" ELSE Answer(live[OpOf[m]])]
    /\ UNCHANGED <<plan,first,cur,frame,kept,live,durable,effects,
                   wrote,released,known,killed>>

Member ==
    /\ pc = "member"
    /\ LET o == OpOf[cur]
           result == ChooseResult(live,o)
           fresh == live[o] = "absent" /\ result # "absent"
       IN /\ live' = IF Mutation = "SkipRefusal" /\ result = "rejected" THEN live
                     ELSE [live EXCEPT ![o] = result]
          /\ effects' = IF fresh /\ result = "applied" THEN [effects EXCEPT ![o] = @ + 1]
                        ELSE effects
          /\ reply' = [reply EXCEPT ![cur] = Answer(result)]
          /\ wrote' = [wrote EXCEPT ![cur] = fresh]
    /\ pc' = IF cur = Last THEN "decide" ELSE "member"
    /\ cur' = cur + 1
    /\ UNCHANGED <<plan,first,frame,tail,failed,kept,durable,released,known,killed>>

\* Cutting a synced no-op frame leaves its replay unchanged.
Decide ==
    /\ pc = "decide"
    /\ kept' = IF \E m \in Part : wrote[m] THEN kept ELSE kept \ frame
    /\ pc' = IF Last = NumMembers THEN "reply" ELSE "encode"
    /\ first' = Last + 1 /\ cur' = Last + 1
    /\ UNCHANGED <<plan,frame,tail,failed,live,durable,effects,reply,wrote,released,known,killed>>

Release(m) ==
    /\ pc = "reply" /\ released[m] = "none"
    /\ \A k \in Members : k < m /\ Owner[k] = Owner[m] => released[k] # "none"
    /\ released' = [released EXCEPT ![m] = reply[m]]
    /\ UNCHANGED <<plan,pc,first,cur,frame,tail,failed,kept,live,durable,effects,
                   reply,wrote,known,killed>>

Finish ==
    /\ pc = "reply" /\ \A m \in Members : released[m] # "none"
    /\ pc' = "done"
    /\ UNCHANGED <<plan,first,cur,frame,tail,failed,kept,live,durable,effects,
                   reply,wrote,released,known,killed>>

\* Kill and restart together. Discard live work even between two members.
\* The surviving tail, if any, is replayed once, in full.
Crash ==
    /\ Faults /\ pc # "idle" /\ ~killed /\ known = Empty
    /\ \E found \in {{},tail} :
        /\ kept' = kept \cup found
        /\ LET read == IF Mutation = "Prefix" /\ Cardinality(found) > 1
                       THEN {CHOOSE i \in found : \A j \in found : i <= j} ELSE found
           IN durable' = ReadFrame(read)
    /\ live' = durable' /\ effects' = Counts(durable')
    /\ pc' = "done" /\ killed' = TRUE /\ tail' = {}
    /\ UNCHANGED <<plan,first,cur,frame,failed,reply,wrote,released,known>>

\* One more successful request for a lost or uncertain answer. A fence
\* or a retry that writes supersedes any tail left by the failed cut.
Reconcile(m,fence) ==
    /\ pc = "done" /\ released[m] \in {"none","Unknown"} /\ known[m] = "none"
    /\ LET o == OpOf[m]
           forget == Mutation = "Forget" /\ killed /\ m \in failed /\ ~fence
           seen == IF forget THEN [live EXCEPT ![o] = "absent"] ELSE live
           old == seen[o]
           result == IF fence /\ old = "absent" THEN "fenced" ELSE ChooseResult(seen,o)
       IN /\ live' = [live EXCEPT ![o] = result]
          /\ durable' = [durable EXCEPT ![o] = result]
          /\ known' = [known EXCEPT ![m] = Answer(result)]
          /\ effects' = IF result = "applied" /\ old = "absent"
                        THEN [effects EXCEPT ![o] = @ + 1] ELSE effects
          /\ tail' = IF old # result THEN {} ELSE tail
    /\ UNCHANGED <<plan,pc,first,cur,frame,failed,kept,reply,wrote,released,killed>>

Resolve(m) == Reconcile(m,TRUE)
Represent(m) == Reconcile(m,FALSE)
WorkerStep ==
    \/ Begin \/ Encode \/ WriteFrame \/ SyncFrame \/ SyncFails \/ CutFrame
    \/ Member \/ Decide \/ Finish \/ \E m \in Members : Release(m)
Next ==
    \/ WorkerStep
    \/ Crash
    \/ \E m \in Members : Resolve(m) \/ Represent(m)
    \/ pc = "done" /\ UNCHANGED vars
Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ WF_vars(WorkerStep)
EveryMemberAnswered ==
    (pc = "encode") ~> (killed \/ \A m \in Members : released[m] # "none")

TypeOK ==
    /\ live \in [Members -> {"applied","rejected","absent","fenced"}]
    /\ durable \in [Members -> {"applied","rejected","absent","fenced"}]
    /\ effects \in [Members -> 0..2]
    /\ frame \subseteq Members /\ tail \subseteq Members /\ kept \subseteq Members
    /\ pc \in {"idle","encode","append","sync","cut","member","decide","reply","done"}
    /\ failed \subseteq Members /\ killed \in BOOLEAN /\ plan \in [Members -> Modes]
    /\ first \in 1..(NumMembers+1) /\ cur \in 1..(NumMembers+1)
    /\ reply \in [Members -> {"none","Unknown","Committed","Rejected"}]
    /\ released \in [Members -> {"none","Unknown","Committed","Rejected"}]
    /\ known \in [Members -> {"none","Unknown","Committed","Rejected","Fenced"}]
    /\ wrote \in [Members -> BOOLEAN]
AckAfterCommit ==
    /\ pc \notin {"reply","done"} => released = Empty
    /\ \A m \in Members : released[m] \notin {"none","Unknown"} =>
          released[m] = Answer(durable[OpOf[m]])
GroupAtomic == known = Empty => durable = Expected
ReplayAgrees ==
    /\ pc \in {"decide","reply","done"} => live = durable
    /\ \A m \in Members : reply[m] \notin {"none","Unknown"} =>
         reply[m] = Answer(durable[OpOf[m]])
FailureUnknown ==
    \A m \in failed : released[m] \in {"none","Unknown"}
ReconciledFromDisk ==
    \A m \in Members : known[m] # "none" =>
        /\ released[m] \in {"none","Unknown"}
        /\ known[m] = "Unknown" \/ known[m] = Answer(durable[OpOf[m]])
NoSecondEffect ==
    effects = Counts(live)
RefusalIsolated ==
    pc = "decide" => \A m \in Part : reply[m] = "Rejected" => live[OpOf[m]] = "rejected"

NoMixedGroupWitness ==
    ~(\E m,k \in Members : released[m] = "Committed" /\ released[k] = "Rejected")
NoCrashAfterPartialReleaseWitness ==
    ~(killed /\ \E m,k \in Members : released[m] = "Committed" /\ released[k] = "none" /\ wrote[k])
NoRecognisedInGroupWitness ==
    ~(\E m \in Repeats : reply[m] = "Committed" /\ ~wrote[m] /\ wrote[1])
NoNothingToCommitWitness == ~(pc = "reply" /\ kept = {} /\ frame = {})
NoEmptyCutWitness == ~(pc = "reply" /\ kept = {} /\ frame # {} /\ failed = {})
NoCommitFailureWitness == ~(pc = "reply" /\ failed # {} /\ tail = {})
NoUncertainCommitReconciledWitness ==
    ~(killed /\ failed = Members /\ kept = Members
      /\ \A m \in Members : released[m] = "Unknown" /\ known[m] = "Committed")
NoFenceAfterFailureWitness ==
    ~(\E m \in failed : known[m] = "Fenced")
NoSplitWitness == ~(killed /\ Split = 1 /\ kept = {1} /\ durable[1] = "applied"
                   /\ durable[2] = "absent" /\ first = 2)
=============================================================================
