---------------------------- MODULE MLogBoundary ----------------------------
(* The files of a store in `log` mode across a rotation: the state file, the *)
(* log `.mlog`, its successor `.mlog.next`, and their names in the           *)
(* directory. A checkpoint moves the file from the base of one log to the    *)
(* base of the next, by a commit in the file or by a rename that replaces    *)
(* it. A checkpoint that is asked for, at a stop, saves the state first and  *)
(* replaces its log then. Power may fail and the process may be killed at    *)
(* any step, those of the starts that follow among them.                     *)
(*                                                                           *)
(* A frame is one operation, and moves the revision by one. A name is        *)
(* visible as soon as it changes and survives a power cut once the directory *)
(* is synced; until then either name may be found.                           *)

EXTENDS Integers, Sequences, FiniteSets

CONSTANTS
    MAX_OPS,
    MAX_CUTS,
    MAX_KILLS,
    COMMIT_IN_PIECES,       (* a start commits a log by parts               *)
    ANSWER_BEFORE_DIR_SYNC, (* a frame is answered in a log whose name may  *)
                            (* be lost                                      *)
    SEAL_BEFORE_CUT,        (* a log is sealed with a frame that its writer *)
                            (* gave up at its end                           *)
    WRITE_AFTER_FAILED_SAVE, (* the log whose checkpoint was asked for goes *)
                            (* on when that checkpoint is reported failed   *)
    SAVE_BEFORE_NAMES,      (* a promotion whose result cannot be read is   *)
                            (* repaired without a sync of the directory     *)
    TRUST_COMMIT_FOUND      (* who takes a commit found in the file for a   *)
                            (* durable one: nobody, a retry or a start      *)

ASSUME /\ MAX_OPS \in Nat \ {0}
       /\ MAX_CUTS \in Nat
       /\ MAX_KILLS \in Nat
       /\ {COMMIT_IN_PIECES, ANSWER_BEFORE_DIR_SYNC, SEAL_BEFORE_CUT,
           WRITE_AFTER_FAILED_SAVE, SAVE_BEFORE_NAMES} \subseteq BOOLEAN
       /\ TRUST_COMMIT_FOUND \in {"nobody", "retry", "start"}

OPS == 1..MAX_OPS
(* Two logs at most have a name, visible or durable. *)
SEG == 1..2
NONE == 0

VARIABLES
    segs,       (* each log: its base, sealed or not, its frames as they    *)
                (* are read (`ops`) and as a power cut leaves them (`held`) *)
    vis, dur,   (* the logs that the names `.mlog` and `.mlog.next` lead to *)
    file, held, (* the state in the visible file, and in the durable one    *)
    answered,   (* the operations answered to a client                      *)
    nextOp, cuts, kills,
    (* What the process knows. *)
    phase,      (* running, or a step of a start, or refused                *)
    active,     (* the log appended to                                      *)
    rev, live,  (* the state in memory                                      *)
    tail,       (* clean; written: a frame not synced; left: given up       *)
    due,        (* a sync of the directory is owed                          *)
    rot         (* none, sealed, next (`.mlog.next` has its name), written; *)
                (* saving, saved: of a checkpoint that is asked for         *)

vars == <<segs, vis, dur, file, held, answered, nextOp, cuts, kills,
          phase, active, rev, live, tail, due, rot>>
storage == <<segs, vis, dur, file, held>>
faults == <<cuts, kills>>
memory == <<active, rev, live, tail, due, rot>>

Elements(s) == {s[i] : i \in 1..Len(s)}
Log(base) == [base |-> base, sealed |-> FALSE, ops |-> <<>>, held |-> <<>>]
End(s) == s.base + Len(s.ops)
Synced(s) == [s EXCEPT !.held = s.ops]
(* A log that no name leads to is gone. *)
Kept(logs, v, d) ==
    [id \in SEG |-> IF id \in {v.mlog, v.next, d.mlog, d.next} THEN logs[id] ELSE Log(0)]
With(state, s) == [rev |-> End(s), ops |-> state.ops \cup Elements(s.ops)]

Init ==
    /\ segs = [id \in SEG |-> Log(0)]
    /\ vis = [mlog |-> 1, next |-> NONE]
    /\ dur = vis
    /\ file = [rev |-> 0, ops |-> {}]
    /\ held = file
    /\ answered = {}
    /\ nextOp = 1
    /\ cuts = MAX_CUTS
    /\ kills = MAX_KILLS
    /\ phase = "running"
    /\ active = 1
    /\ rev = 0
    /\ live = {}
    /\ tail = "clean"
    /\ due = FALSE
    /\ rot = "none"

-----------------------------------------------------------------------------
(* The writer. *)

WriteFrame ==
    /\ phase = "running"
    /\ nextOp \in OPS
    /\ tail = "clean"
    /\ rot \notin {"sealed", "saving", "saved"}
    /\ ~due \/ (ANSWER_BEFORE_DIR_SYNC /\ rot = "next")
    /\ segs' = [segs EXCEPT ![active].ops = Append(@, nextOp)]
    /\ nextOp' = nextOp + 1
    /\ tail' = "written"
    /\ UNCHANGED <<vis, dur, file, held, answered, faults, phase,
                   active, rev, live, due, rot>>

SyncFrame ==
    /\ phase = "running"
    /\ tail = "written"
    /\ LET op == segs[active].ops[Len(segs[active].ops)] IN
       /\ segs' = [segs EXCEPT ![active] = Synced(@)]
       /\ live' = live \cup {op}
       /\ answered' = answered \cup {op}
    /\ rev' = rev + 1
    /\ tail' = "clean"
    /\ UNCHANGED <<vis, dur, file, held, nextOp, faults, phase, active, due, rot>>

(* The sync is reported failed, whatever it did. *)
FrameFails ==
    /\ phase = "running"
    /\ tail = "written"
    /\ \E reached \in BOOLEAN :
        segs' = IF reached THEN [segs EXCEPT ![active] = Synced(@)] ELSE segs
    /\ tail' = "left"
    /\ UNCHANGED <<vis, dur, file, held, answered, nextOp, faults, phase,
                   active, rev, live, due, rot>>

CutFrame ==
    /\ phase = "running"
    /\ tail = "left"
    /\ segs' = [segs EXCEPT ![active] =
                  Synced([@ EXCEPT !.ops = SubSeq(@, 1, Len(@) - 1)])]
    /\ tail' = "clean"
    /\ UNCHANGED <<vis, dur, file, held, answered, nextOp, faults, phase,
                   active, rev, live, due, rot>>

SyncDirectory ==
    /\ phase = "running"
    /\ due
    /\ dur' = vis
    /\ held' = file
    /\ segs' = Kept(segs, vis, vis)
    /\ due' = FALSE
    /\ UNCHANGED <<vis, file, answered, nextOp, faults, phase,
                   active, rev, live, tail, rot>>

Seal ==
    /\ phase = "running"
    /\ rot = "none"
    /\ ~due
    /\ tail = "clean" \/ (SEAL_BEFORE_CUT /\ tail = "left")
    /\ rev > segs[active].base
    /\ segs' = [segs EXCEPT ![active].sealed = TRUE]
    /\ rot' = "sealed"
    /\ UNCHANGED <<vis, dur, file, held, answered, nextOp, faults, phase,
                   active, rev, live, tail, due>>

(* The next log gets its name, durable or not. *)
NameNext ==
    /\ phase = "running"
    /\ rot = "sealed"
    /\ LET next == 3 - active IN
       /\ segs' = [segs EXCEPT ![next] = Log(rev)]
       /\ vis' = [vis EXCEPT !.next = next]
       /\ active' = next
    /\ \E synced \in BOOLEAN :
        /\ dur' = IF synced THEN vis' ELSE dur
        /\ due' = ~synced
    /\ tail' = "clean"
    /\ rot' = "next"
    /\ UNCHANGED <<file, held, answered, nextOp, faults, phase, rev, live>>

(* It does not: the sealed log is appended to, as any log. *)
NextNotNamed ==
    /\ phase = "running"
    /\ rot = "sealed"
    /\ rot' = "none"
    /\ UNCHANGED <<storage, answered, nextOp, faults, phase,
                   active, rev, live, tail, due>>

(* What changed is committed in the file, once the name of the next log is   *)
(* durable. The end of its journal commits, and survives a power cut once    *)
(* the directory is synced: until then the journal may come back, and undo.  *)
(* A commit whose end is not known durable is made again, and changes        *)
(* nothing then, or an image replaces the file.                              *)
CommitChanges ==
    /\ phase = "running"
    /\ rot = "next"
    /\ ~due
    /\ file' = With(file, segs[vis.mlog])
    /\ \E synced \in BOOLEAN :
        /\ held' = IF synced THEN file' ELSE held
        /\ rot' = IF synced \/ (TRUST_COMMIT_FOUND = "retry" /\ file.rev = segs[active].base)
                  THEN "written" ELSE "next"
    /\ UNCHANGED <<segs, vis, dur, answered, nextOp, faults, phase,
                   active, rev, live, tail, due>>

(* An image of the state takes the name of the file. *)
ReplaceFile ==
    /\ phase = "running"
    /\ rot = "next"
    /\ file' = With(file, segs[vis.mlog])
    /\ \E synced \in BOOLEAN :
        /\ held' = IF synced THEN file' ELSE held
        /\ dur' = IF synced THEN vis ELSE dur
        /\ due' = ~synced
    /\ rot' = "written"
    /\ UNCHANGED <<segs, vis, answered, nextOp, faults, phase,
                   active, rev, live, tail>>

(* The new log takes the name of the old one. Where the writer cannot tell   *)
(* that it did, it saves the state and begins a log of its own.              *)
Promote ==
    /\ phase = "running"
    /\ rot = "written"
    /\ ~due
    /\ vis' = [mlog |-> vis.next, next |-> NONE]
    /\ \/ /\ \E synced \in BOOLEAN :
              /\ dur' = IF synced THEN vis' ELSE dur
              /\ due' = ~synced
          /\ rot' = "none"
       \/ /\ dur' = dur
          /\ due' = ~SAVE_BEFORE_NAMES
          /\ rot' = "saving"
    /\ segs' = Kept(segs, vis', dur')
    /\ UNCHANGED <<file, held, answered, nextOp, faults, phase,
                   active, rev, live, tail>>

(* A checkpoint that is asked for: the file takes the state in memory, by a  *)
(* commit or by an image, and its log is as it was. One reported failed may  *)
(* have reached the file: it is made again before the next frame.            *)
Save ==
    /\ phase = "running"
    /\ rot \in {"none", "saving"}
    /\ ~due
    /\ tail # "written"
    /\ rev > segs[active].base \/ rot = "saving"
    /\ file' = [rev |-> rev, ops |-> live]
    /\ \E synced, image \in BOOLEAN :
        /\ held' = IF synced THEN file' ELSE held
        /\ due' = (image /\ ~synced)
        /\ rot' = IF synced \/ image THEN "saved"
                  ELSE IF WRITE_AFTER_FAILED_SAVE THEN "none"
                  ELSE "saving"
    /\ UNCHANGED <<segs, vis, dur, answered, nextOp, faults, phase,
                   active, rev, live, tail>>

(* The state is saved: an empty log takes the name of the one that led to it. *)
ReplaceLog ==
    /\ phase = "running"
    /\ rot = "saved"
    /\ ~due
    /\ LET next == 3 - active IN
       /\ vis' = [vis EXCEPT !.mlog = next]
       /\ \E synced \in BOOLEAN :
           /\ dur' = IF synced THEN vis' ELSE dur
           /\ due' = ~synced
       /\ segs' = Kept([segs EXCEPT ![next] = Log(rev)], vis', dur')
       /\ active' = next
    /\ tail' = "clean"
    /\ rot' = "none"
    /\ UNCHANGED <<file, held, answered, nextOp, faults, phase, rev, live>>

-----------------------------------------------------------------------------
(* The faults. *)

Forgotten ==
    /\ phase' = "read"
    /\ active' = NONE
    /\ rev' = 0
    /\ live' = {}
    /\ tail' = "clean"
    /\ due' = FALSE
    /\ rot' = "none"

Kill ==
    /\ kills > 0
    /\ phase \notin {"read", "refused"}
    /\ kills' = kills - 1
    /\ Forgotten
    /\ UNCHANGED <<storage, answered, nextOp, cuts>>

(* Of what is not synced, any part may be found. *)
PowerCut ==
    /\ cuts > 0
    /\ phase # "refused"
    /\ cuts' = cuts - 1
    /\ \E names \in {vis, dur}, state \in {file, held}, bytes \in BOOLEAN :
        LET found(s) == IF bytes THEN Synced(s) ELSE [s EXCEPT !.ops = s.held] IN
        /\ vis' = names
        /\ dur' = names
        /\ file' = state
        /\ held' = state
        /\ segs' = Kept([id \in SEG |-> found(segs[id])], names, names)
    /\ Forgotten
    /\ UNCHANGED <<answered, nextOp, kills>>

-----------------------------------------------------------------------------
(* A start. It syncs the names and the end of the log before anything else. *)

Lone == vis.next = NONE

(* The pair that a rotation leaves. *)
PairFits ==
    /\ segs[vis.mlog].sealed
    /\ ~segs[vis.next].sealed
    /\ segs[vis.next].base > segs[vis.mlog].base
    /\ \/ file.rev = segs[vis.next].base
       \/ /\ file.rev = segs[vis.mlog].base
          /\ End(segs[vis.mlog]) = segs[vis.next].base

Read ==
    /\ phase = "read"
    /\ phase' = IF Lone
                THEN CASE file.rev = segs[vis.mlog].base -> "serve"
                       [] file.rev > segs[vis.mlog].base -> "fresh"
                       [] OTHER -> "refused"
                ELSE IF ~PairFits THEN "refused"
                ELSE IF file.rev = segs[vis.next].base THEN "promote"
                ELSE "write"
    /\ dur' = vis
    /\ held' = IF TRUST_COMMIT_FOUND = "start" THEN held ELSE file
    /\ segs' = Kept([id \in SEG |-> Synced(segs[id])], vis, vis)
    /\ UNCHANGED <<vis, file, answered, nextOp, faults, memory>>

(* The file is past the base of the log: a new one takes its name. *)
FreshLog ==
    /\ phase = "fresh"
    /\ LET next == 3 - vis.mlog IN
       /\ segs' = [segs EXCEPT ![next] = Log(file.rev)]
       /\ vis' = [vis EXCEPT !.mlog = next]
    /\ phase' = "sync"
    /\ UNCHANGED <<dur, file, held, answered, nextOp, faults, memory>>

CommitPiece ==
    /\ COMMIT_IN_PIECES
    /\ phase = "write"
    /\ file.rev = segs[vis.mlog].base
    /\ \E n \in 1..(Len(segs[vis.mlog].ops) - 1) :
        file' = [rev |-> file.rev + n,
                 ops |-> file.ops \cup Elements(SubSeq(segs[vis.mlog].ops, 1, n))]
    /\ held' = file'
    /\ UNCHANGED <<segs, vis, dur, answered, nextOp, faults, phase, memory>>

(* By a commit in the file or by an image that takes its name.               *)
StartWritesFile ==
    /\ phase = "write"
    /\ file' = With(file, segs[vis.mlog])
    /\ phase' = "written"
    /\ UNCHANGED <<segs, vis, dur, held, answered, nextOp, faults, memory>>

StartSyncsFile ==
    /\ phase = "written"
    /\ held' = file
    /\ phase' = "promote"
    /\ UNCHANGED <<segs, vis, dur, file, answered, nextOp, faults, memory>>

StartPromotes ==
    /\ phase = "promote"
    /\ vis' = [mlog |-> vis.next, next |-> NONE]
    /\ phase' = "sync"
    /\ UNCHANGED <<segs, dur, file, held, answered, nextOp, faults, memory>>

StartSyncsNames ==
    /\ phase = "sync"
    /\ dur' = vis
    /\ segs' = Kept(segs, vis, vis)
    /\ phase' = "serve"
    /\ UNCHANGED <<vis, file, held, answered, nextOp, faults, memory>>

Serve ==
    /\ phase = "serve"
    /\ phase' = "running"
    /\ active' = vis.mlog
    /\ rev' = End(segs[vis.mlog])
    /\ live' = With(file, segs[vis.mlog]).ops
    /\ UNCHANGED <<storage, answered, nextOp, faults, tail, due, rot>>

(* All is done, or the store is refused. *)
Done ==
    /\ phase = "refused" \/ (phase = "running" /\ nextOp \notin OPS)
    /\ UNCHANGED vars

-----------------------------------------------------------------------------
Next ==
    \/ WriteFrame \/ SyncFrame \/ FrameFails \/ CutFrame \/ SyncDirectory
    \/ Seal \/ NameNext \/ NextNotNamed
    \/ CommitChanges \/ ReplaceFile \/ Promote
    \/ Save \/ ReplaceLog
    \/ Kill \/ PowerCut
    \/ Read \/ FreshLog \/ CommitPiece \/ StartWritesFile
    \/ StartSyncsFile \/ StartPromotes \/ StartSyncsNames \/ Serve
    \/ Done

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
States == [rev : 0..MAX_OPS, ops : SUBSET OPS]
Names == [mlog : SEG, next : SEG \cup {NONE}]

TypeOK ==
    /\ \A id \in SEG :
        /\ segs[id].base \in 0..MAX_OPS
        /\ segs[id].sealed \in BOOLEAN
        /\ Elements(segs[id].ops) \cup Elements(segs[id].held) \subseteq OPS
    /\ vis \in Names /\ dur \in Names
    /\ file \in States /\ held \in States
    /\ answered \subseteq OPS
    /\ nextOp \in 1..(MAX_OPS + 1)
    /\ cuts \in 0..MAX_CUTS /\ kills \in 0..MAX_KILLS
    /\ phase \in {"running", "read", "fresh", "write", "written", "promote",
                  "sync", "serve", "refused"}
    /\ active \in SEG \cup {NONE}
    /\ rev \in 0..MAX_OPS
    /\ live \subseteq OPS
    /\ tail \in {"clean", "written", "left"}
    /\ due \in BOOLEAN
    /\ rot \in {"none", "sealed", "next", "written", "saving", "saved"}

(* No start refuses what the broker left. *)
NeverRefusesItsStore == phase # "refused"

(* What was answered is in the state served, whatever came before. *)
AnsweredIsServed == phase = "running" => answered \subseteq live

(* Each operation is in it once: the revision counts them. *)
ServedOnce == phase = "running" => Cardinality(live) = rev

(* The file, visible or durable, holds the state at the base of a log. *)
FileAtABase ==
    /\ Cardinality(file.ops) = file.rev
    /\ Cardinality(held.ops) = held.rev
    /\ vis.next # NONE =>
        file.rev \in {segs[vis.mlog].base, segs[vis.next].base}
    /\ dur.next # NONE =>
        held.rev \in {segs[dur.mlog].base, segs[dur.next].base}

=============================================================================
