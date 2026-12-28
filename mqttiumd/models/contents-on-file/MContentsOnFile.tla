-------------------------- MODULE MContentsOnFile --------------------------
(* The contents of the stored messages in `durable` mode. A content is in    *)
(* memory until the file holds it for good, then in the file only. The       *)
(* writer reads the file while a checkpoint writes it, and lets go what the  *)
(* checkpoint wrote once it takes its end.                                   *)
(*                                                                           *)
(* Each change of a message is a frame of the log, synced before it is       *)
(* answered: `log-boundary` shows that a start gets them back, and that the  *)
(* file and the logs fit. Here a start is one step.                          *)

EXTENDS Integers, FiniteSets

CONSTANTS
    MAX_CONTENTS,
    MAX_REV,
    MAX_STOPS,           (* power cuts and kills                            *)
    LET_GO_AT_SHARE,     (* what a checkpoint is to write leaves the memory *)
                         (* as it begins                                    *)
    LET_GO_ALL,          (* the end of a checkpoint lets go what came since *)
    LET_GO_WRITTEN,      (* only what this very attempt wrote leaves, not   *)
                         (* what one reported failed had committed          *)
    READER_STAYS         (* a read leaves its transaction open              *)

ASSUME /\ MAX_CONTENTS \in Nat \ {0}
       /\ MAX_REV \in Nat \ {0}
       /\ MAX_STOPS \in Nat
       /\ {LET_GO_AT_SHARE, LET_GO_ALL, LET_GO_WRITTEN, READER_STAYS} \subseteq BOOLEAN

C == 1..MAX_CONTENTS
NONE == [rev |-> 0, contents |-> {}, before |-> 0]

VARIABLES
    rev,
    holders,    (* of each content: messages and the retained one           *)
    born,       (* the revision that stored it, 0 before                    *)
    memory,     (* the contents in memory                                   *)
    file, held, (* the state in the file: as it is read, as a cut leaves it *)
    base,       (* the revision the oldest log starts from                  *)
    view,       (* what the checkpoint under way writes                     *)
    step,       (* rest; shared; wrote: this attempt committed it; again    *)
    seen,       (* the state of the file that the reader has                *)
    stops

vars == <<rev, holders, born, memory, file, held, base, view, step, seen, stops>>

Live == {c \in C : holders[c] > 0}
(* A read that is over looks at the file anew the next time. *)
Seen(old, new) == IF READER_STAYS THEN old ELSE new

Init ==
    /\ rev = 0
    /\ holders = [c \in C |-> 0]
    /\ born = [c \in C |-> 0]
    /\ memory = {}
    /\ file = [rev |-> 0, contents |-> {}]
    /\ held = file
    /\ base = 0
    /\ view = NONE
    /\ step = "rest"
    /\ seen = file
    /\ stops = MAX_STOPS

-----------------------------------------------------------------------------
(* The writer. *)

Store(c) ==
    /\ rev < MAX_REV
    /\ born[c] = 0
    /\ \A d \in C : d < c => born[d] # 0
    /\ rev' = rev + 1
    /\ born' = [born EXCEPT ![c] = rev + 1]
    /\ holders' = [holders EXCEPT ![c] = 1]
    /\ memory' = memory \cup {c}
    /\ UNCHANGED <<file, held, base, view, step, seen, stops>>

(* One more holds it: a copy of the retained message. *)
Hold(c) ==
    /\ rev < MAX_REV
    /\ holders[c] = 1
    /\ rev' = rev + 1
    /\ holders' = [holders EXCEPT ![c] = 2]
    /\ UNCHANGED <<born, memory, file, held, base, view, step, seen, stops>>

Leave(c) ==
    /\ rev < MAX_REV
    /\ holders[c] > 0
    /\ rev' = rev + 1
    /\ holders' = [holders EXCEPT ![c] = @ - 1]
    /\ memory' = IF holders'[c] = 0 THEN memory \ {c} ELSE memory
    /\ UNCHANGED <<born, file, held, base, view, step, seen, stops>>

Share ==
    /\ step = "rest"
    /\ rev > base
    /\ view' = [rev |-> rev, contents |-> Live, before |-> base]
    /\ step' = "shared"
    /\ memory' = IF LET_GO_AT_SHARE THEN {} ELSE memory
    /\ UNCHANGED <<rev, holders, born, file, held, base, seen, stops>>

(* The commit is read as soon as it is made. It is reported done once it is *)
(* synced; one reported failed may have been made, or not.                  *)
Commit ==
    /\ step \in {"shared", "again"}
    /\ file.rev # view.rev
    /\ \E made \in BOOLEAN, synced \in BOOLEAN :
        /\ synced => made
        /\ file' = IF made THEN [rev |-> view.rev, contents |-> view.contents] ELSE file
        /\ held' = IF synced THEN file' ELSE held
        /\ step' = IF synced THEN "wrote" ELSE "again"
    /\ seen' = Seen(seen, file')
    /\ UNCHANGED <<rev, holders, born, memory, base, view, stops>>

(* An attempt finds that the one before had made it: it syncs it. *)
SyncFound ==
    /\ step = "again"
    /\ file.rev = view.rev
    /\ held' = file
    /\ step' = "found"
    /\ UNCHANGED <<rev, holders, born, memory, file, base, view, seen, stops>>

(* The writer takes the end of the checkpoint: the next log takes the name  *)
(* of the first, and what the view brought to the file leaves the memory.   *)
TakeEnd ==
    /\ step \in {"wrote", "found"}
    /\ LET brought == {c \in view.contents : born[c] > view.before} IN
       memory' = CASE LET_GO_ALL -> {}
                   [] LET_GO_WRITTEN /\ step = "found" -> memory
                   [] OTHER -> memory \ brought
    /\ base' = view.rev
    /\ step' = "rest"
    /\ view' = NONE
    /\ UNCHANGED <<rev, holders, born, file, held, seen, stops>>

-----------------------------------------------------------------------------
(* A power cut or a kill, and the start that follows: it syncs the file it   *)
(* finds, and the logs bring back what came after that state.                *)
Stop ==
    /\ stops > 0
    /\ stops' = stops - 1
    /\ \E found \in {file, held} :
        /\ file' = found
        /\ held' = found
        /\ seen' = found
        /\ base' = found.rev
        /\ memory' = {c \in Live : born[c] > found.rev}
    /\ step' = "rest"
    /\ view' = NONE
    /\ UNCHANGED <<rev, holders, born>>

Done ==
    /\ rev = MAX_REV
    /\ step = "rest"
    /\ base = rev
    /\ UNCHANGED vars

Next ==
    \/ \E c \in C : Store(c) \/ Hold(c) \/ Leave(c)
    \/ Share \/ Commit \/ SyncFound \/ TakeEnd
    \/ Stop
    \/ Done

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
States == [rev : 0..MAX_REV, contents : SUBSET C]

TypeOK ==
    /\ rev \in 0..MAX_REV
    /\ holders \in [C -> 0..2]
    /\ born \in [C -> 0..MAX_REV]
    /\ memory \subseteq C
    /\ file \in States /\ held \in States /\ seen \in States
    /\ base \in 0..MAX_REV
    /\ view \in [rev : 0..MAX_REV, contents : SUBSET C, before : 0..MAX_REV]
    /\ step \in {"rest", "shared", "wrote", "again", "found"}
    /\ stops \in 0..MAX_STOPS

(* A message that is stored can be read, at any moment. *)
StoredIsRead == Live \subseteq memory \cup seen.contents

(* A cut now loses no content: the logs have what the file lacks. *)
CutLosesNone ==
    \A found \in {file, held} :
        /\ found.rev >= base
        /\ {c \in Live : born[c] <= found.rev} \subseteq found.contents

(* What stays in memory came after the oldest log began. *)
MemoryIsRecent == \A c \in memory : born[c] > base

=============================================================================
