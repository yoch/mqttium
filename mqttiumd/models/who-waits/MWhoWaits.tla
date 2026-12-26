------------------------------- MODULE MWhoWaits -------------------------------
(****************************************************************************)
(* Who waits for whom in the store.                                         *)
(*                                                                          *)
(* A message names its receivers and the revision of the subscriptions when  *)
(* the owner plans it, and the store refuses it if one of them has changed. *)
(* So a message may not cross a command that changes the subscriptions:     *)
(* SUBSCRIBE, UNSUBSCRIBE, the end or the replacement of a session that has  *)
(* some. The other session commands change nothing for a message, and        *)
(* neither waits for the other.                                             *)
(*                                                                          *)
(* The rule:                                                                *)
(* - For its own client, the end of a session waits for the last answer to   *)
(*   its SUBSCRIBE and its PUBREL, and for the first answer to its messages. *)
(*   A detach and a resume wait for no answer. A client comes back after its *)
(*   Will.                                                                  *)
(* - For the others, a message waits for the last answer to each change, and *)
(*   the end or the replacement of a session with subscriptions waits for the *)
(*   last answer to each change too, and for the first answer to each        *)
(*   message. Nothing else waits.                                           *)
(* - What waits when a change is answered goes before the next change.      *)
(* - A retained message that goes again gives way to the Will that its client *)
(*   left after it.                                                         *)
(* - One commit takes both lanes, the reserved one first.                   *)
(* - The owner keeps the revision of an answer only if the command removed   *)
(*   subscriptions.                                                         *)
(*                                                                          *)
(* One client `c` comes and goes. The publishers send without pause. One    *)
(* subscription, of `c` or of `p1`; or `c` has one, and `p1` changes its own. *)
(****************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Mode,           \* "safety": MaxOps commands, each with its number | "liveness": no end
    InitKind,       \* "absent" | "attached" | "attached_sub" | "detached" | "detached_will"
    SubOwner,       \* "c" | "p1" | "both": c has a subscription, and p1 changes its own
    Publishers,     \* the other clients that send messages
    MaxOps,         \* safety: how many commands
    AllowSub, AllowWill, AllowPubrel, AllowRetained, AllowOwnPub,
    AllowUnknown,   \* a commit may fail, or its answer be lost; a deadline may pass
    Faults,         \* how often that happens in a run at most; 0: no bound
    AllowRefusal,   \* the store may have no room for a subscription or a Will
    Watched,        \* the situations that a witness looks for
    Mutation

ASSUME Mode \in {"safety", "liveness"}
ASSUME InitKind \in {"absent", "attached", "attached_sub", "detached", "detached_will"}
ASSUME SubOwner \in {"c", "p1", "both"}
ASSUME Publishers \subseteq {"p1", "p2"}
ASSUME MaxOps \in Nat \ {0}
ASSUME {AllowSub, AllowWill, AllowPubrel, AllowRetained, AllowOwnPub, AllowUnknown,
        AllowRefusal} \subseteq BOOLEAN
ASSUME Mode = "liveness" => ~AllowUnknown
ASSUME Faults \in Nat
ASSUME Mutation \in {
    "none",
    "EveryAnswerMovesTheRevision",
    "SubscribeFirstAnswer",      \* the end of c waits for the first answer to its SUBSCRIBE only
    "ChangeFirstAnswer",         \* the end of a session with subscriptions waits for the first
                                 \* answer to the SUBSCRIBE of another client only
    "FencedHoldsTheEnd",         \* the end of a session waits for a fenced message too
    "RetainedNotAwaited",        \* it does not wait for its retained message at QoS 0
    "OwnMessagesNotAwaited",     \* it does not wait for its messages at QoS 1 and 2
    "DeadlineIsAnAnswer",        \* a deadline that passes counts as the first answer
    "ChangingEndDoesNotWait",    \* a session with subscriptions ends beside the messages
    "MessagePassesAChange",      \* a message does not wait for the changes
    "OpenPassesTheWill",
    "RetainedPassesTheWill",     \* a retained message goes again after the Will
    "RetainedAfterItsSession",   \* or beside the end of its session
    "WillOnTheReservedLane",
    "EndPassesThePubrel",
    "NoTurn"}                    \* the next change goes before what waits

Lifecycle == {"Open", "CleanStart", "End", "Detach"}
Messages == {"Pub", "Ret", "WillPub"}
Ids == 1..MaxOps
LaneCap == 4

VARIABLES
    \* The store.
    sSess,        \* the session of c: "none" | "attached" | "detached"
    sId,          \* its identity, never used again
    sSub, sWill, sPubrel, sRev,
    sWillId,      \* the command that stored the last Will, or 0
    sDone,        \* what became of each command: "none" | "ok" | "refused" | "fenced"
    sAnswer,      \* its answer, for a question asked later
    \* The owner.
    oSess, oId, oSub, oWill, oPubrel, oRev,
    oWillId,      \* the command of the last Will, or 0
    nextOp, inFlight, reserved, ordinary, replies,
    \* What waits (liveness).
    cWant,        \* "none" | "open" | "clean" | "end"
    pubWant,      \* the publishers whose message waits
    turn,         \* what goes before the next change
    \* What went wrong.
    healthyRefused, lifecycleRefused, willPassed, willRefused, pubrelLost, olderValueLast,
    contradiction, ghostRoute,
    faults,         \* how many outcomes were unknown so far, where they are counted
    \* What happened, for the witnesses only.
    seen

See(what) == seen' = seen \cup (what \cap Watched)

store == <<sSess, sId, sSub, sWill, sPubrel, sRev, sWillId, sDone, sAnswer>>
known == <<oSess, oId, oSub, oWill, oPubrel, oRev, oWillId>>
lanes == <<reserved, ordinary>>
wants == <<cWant, pubWant, turn>>
storeWrong == <<healthyRefused, lifecycleRefused, willPassed, willRefused, pubrelLost,
                olderValueLast>>
ownerWrong == <<contradiction, ghostRoute>>
vars == <<store, known, nextOp, inFlight, lanes, replies, wants, faults, storeWrong,
          ownerWrong, seen>>
\* For the safety configurations: no step reads `seen`, nor what became of a command that
\* nobody can ask about any more.
SafetyView ==
    LET open == {f.id : f \in inFlight} \cup {reserved[i].id : i \in 1..Len(reserved)}
                                        \cup {ordinary[i].id : i \in 1..Len(ordinary)}
    IN <<sSess, sId, sSub, sWill, sPubrel, sRev, sWillId, [i \in open |-> sAnswer[i]],
         known, nextOp, inFlight, lanes, replies, wants, faults, storeWrong, ownerWrong>>

----------------------------------------------------------------------------
(* What is in flight *)

OpId == IF Mode = "liveness" THEN 1 ELSE nextOp

\* sid: the session of c that sends it. target: the session of c that receives it, or 0.
\* first: the number that a message had when its client sent it.
Command(kind, actor, will, target) ==
    [id |-> OpId, first |-> OpId, kind |-> kind, actor |-> actor,
     rev |-> oRev, sid |-> IF actor = "c" THEN oId ELSE 0, target |-> target, will |-> will]

\* phase: "held" (planned, not sent) | "sent" | "unknown" | "asked" | "again" (fenced)
Flight(cmd, phase, changes) ==
    [id |-> cmd.id, kind |-> cmd.kind, actor |-> cmd.actor, will |-> cmd.will, phase |-> phase,
     changes |-> changes, answered |-> FALSE, cmd |-> cmd]

InFlight(kind) == \E f \in inFlight : f.kind = kind
LifecycleInFlight == \E f \in inFlight : f.kind \in Lifecycle
ChangeInFlight == \E f \in inFlight : f.changes
\* A message that was fenced has its answer, and holds nobody while it waits to go again.
MessageUnanswered ==
    \E f \in inFlight :
        /\ f.kind \in Messages /\ ~f.answered
        /\ f.phase = "again" => Mutation = "FencedHoldsTheEnd"
HasPub(a) == \E f \in inFlight : f.kind = "Pub" /\ f.actor = a

HasBudget == Mode = "liveness" \/ nextOp <= MaxOps
Numbered == nextOp' = IF Mode = "liveness" THEN nextOp ELSE nextOp + 1
\* The client that sends SUBSCRIBE, and whether c may have a subscription.
Changer == IF SubOwner = "c" THEN "c" ELSE "p1"
HasSub == SubOwner # "p1"
\* The subscription that is followed: that of c when both have one.
Toggled(sub) == IF SubOwner = "both" THEN sub ELSE ~sub
Subscribed == HasSub /\ oSub

SendReserved(cmd, changes) ==
    /\ Len(reserved) < LaneCap
    /\ reserved' = Append(reserved, cmd)
    /\ inFlight' = inFlight \cup {Flight(cmd, "sent", changes)}
    /\ UNCHANGED ordinary

SendOrdinary(cmd, changes) ==
    /\ Len(ordinary) < LaneCap
    /\ ordinary' = Append(ordinary, cmd)
    /\ inFlight' = inFlight \cup {Flight(cmd, "sent", changes)}
    /\ UNCHANGED reserved

Hold(cmd) ==
    /\ inFlight' = inFlight \cup {Flight(cmd, "held", TRUE)}
    /\ UNCHANGED lanes

----------------------------------------------------------------------------
(* What a session command of c waits for, for its own client *)

OwnSubscribeAnswered ==
    SubOwner = "c" =>
        ~\E f \in inFlight : f.kind = "Sub" /\ (Mutation = "SubscribeFirstAnswer" => ~f.answered)

\* A PUBREL that was read goes to the store before the session command, always.
PubrelSent == ~(oPubrel = "waiting" /\ ~InFlight("Pubrel"))
PubrelAnswered == PubrelSent /\ (Mutation # "EndPassesThePubrel" => ~InFlight("Pubrel"))

\* A message of c that the store has not answered at all.
OwnMessagesAnswered ==
    Mutation # "OwnMessagesNotAwaited" =>
        ~\E f \in inFlight : f.kind = "Pub" /\ f.actor = "c" /\ ~f.answered

\* A retained message at QoS 0 that was fenced is sent again, and only while its session stands.
\* The end does not wait for that: the message is then lost, and nothing acknowledges it.
OwnRetainedAnswered ==
    Mutation # "RetainedNotAwaited" =>
        ~\E f \in inFlight : f.kind = "Ret" /\ f.phase # "again" /\ ~f.answered

EndMayGo ==
    /\ ~LifecycleInFlight
    /\ OwnSubscribeAnswered /\ PubrelAnswered /\ OwnMessagesAnswered /\ OwnRetainedAnswered

\* A detach and a resume wait for no answer: the session stays.
PauseMayGo == ~LifecycleInFlight /\ PubrelSent

WillIsGone == Mutation = "OpenPassesTheWill" \/ (oWill = "none" /\ ~InFlight("WillPub"))

\* The end or the replacement of the session of c.
SendEnd(cmd) ==
    IF Subscribed /\ Mutation # "ChangingEndDoesNotWait"
    THEN (Mutation # "NoTurn" => turn = {}) /\ Hold(cmd)
    ELSE SendReserved(cmd, FALSE)

----------------------------------------------------------------------------
(* The clients (liveness) *)

PubArrives(p) ==
    /\ Mode = "liveness" /\ p \notin pubWant
    /\ pubWant' = pubWant \cup {p}
    /\ UNCHANGED <<store, known, nextOp, inFlight, lanes, replies, cWant, turn, faults, storeWrong,
                   ownerWrong, seen>>

ClientWants ==
    /\ Mode = "liveness" /\ cWant = "none" /\ ~LifecycleInFlight
    /\ cWant' \in CASE oSess = "none" -> {"open"}
                    [] oSess = "detached" -> {"open", "clean"}
                    [] oSess = "attached" -> {"end"}
    /\ UNCHANGED <<store, known, nextOp, inFlight, lanes, replies, pubWant, turn, faults,
                   storeWrong,
                   ownerWrong, seen>>

Wants(what) == Mode = "liveness" => cWant = what
Served(what) == cWant' = IF cWant = what THEN "none" ELSE cWant

----------------------------------------------------------------------------
(* The owner plans *)

PlanOpen(will) ==
    /\ HasBudget /\ Wants("open")
    /\ will => AllowWill
    /\ oSess \in {"none", "detached"}
    /\ PauseMayGo /\ WillIsGone
    /\ SendReserved(Command("Open", "c", will, 0), FALSE)
    /\ Numbered /\ Served("open")
    /\ UNCHANGED <<store, known, replies, pubWant, turn, faults, storeWrong, ownerWrong, seen>>

PlanCleanStart ==
    /\ HasBudget /\ Wants("clean")
    /\ oSess # "none"
    /\ EndMayGo /\ WillIsGone
    /\ SendEnd(Command("CleanStart", "c", FALSE, 0))
    /\ Numbered /\ Served("clean")
    /\ UNCHANGED <<store, known, replies, pubWant, turn, faults, storeWrong, ownerWrong, seen>>

PlanEnd(will) ==
    /\ HasBudget /\ Wants("end")
    /\ will => oWill = "armed"
    /\ oSess = "attached"
    /\ EndMayGo
    /\ SendEnd(Command("End", "c", will, 0))
    /\ Numbered /\ Served("end")
    /\ UNCHANGED <<store, known, replies, pubWant, turn, faults, storeWrong, ownerWrong, seen>>

PlanDetach(will) ==
    /\ HasBudget /\ Wants("end")
    /\ will => oWill = "armed"
    /\ oSess = "attached"
    /\ PauseMayGo
    /\ SendReserved(Command("Detach", "c", will, 0), FALSE)
    /\ Numbered /\ Served("end")
    /\ UNCHANGED <<store, known, replies, pubWant, turn, faults, storeWrong, ownerWrong, seen>>

\* What a message and a SUBSCRIBE of c ask of its session.
Speaks(a) == a = "c" => (oSess = "attached" /\ ~LifecycleInFlight /\ cWant = "none")

PlanSub ==
    /\ AllowSub /\ HasBudget
    /\ Speaks(Changer)
    /\ ~ChangeInFlight
    /\ Mutation # "NoTurn" => turn = {}
    /\ SendOrdinary(Command("Sub", Changer, FALSE, 0), TRUE)
    /\ Numbered
    /\ UNCHANGED <<store, known, replies, wants, faults, storeWrong, ownerWrong, seen>>

NoChangeAhead == Mutation = "MessagePassesAChange" \/ ~ChangeInFlight
Target == IF Subscribed THEN oId ELSE 0

PlanPub(a) ==
    /\ HasBudget
    /\ a = "c" => (AllowOwnPub /\ Mode = "safety")
    /\ Speaks(a) /\ ~HasPub(a)
    /\ Mode = "liveness" => a \in pubWant
    /\ NoChangeAhead
    /\ SendOrdinary(Command("Pub", a, FALSE, IF a = "c" THEN 0 ELSE Target), FALSE)
    /\ Numbered
    /\ pubWant' = pubWant \ {a} /\ turn' = turn \ {a}
    /\ UNCHANGED <<store, known, replies, cWant, faults, storeWrong, ownerWrong, seen>>

PlanRet ==
    /\ AllowRetained /\ HasBudget
    /\ Speaks("c") /\ ~InFlight("Ret")
    /\ NoChangeAhead
    /\ SendOrdinary(Command("Ret", "c", FALSE, 0), FALSE)
    /\ Numbered
    /\ UNCHANGED <<store, known, replies, wants, faults, storeWrong, ownerWrong, seen>>

\* A retained message that was fenced goes again, unless its client left a Will since: the
\* newer value of the topic wins. Past the last command of the run it is forgotten: a limit
\* of the model.
PlanRetAgain ==
    \E f \in inFlight :
        /\ f.phase = "again"
        /\ InFlight("End") \/ InFlight("CleanStart") => Mutation = "RetainedAfterItsSession"
        /\ IF \/ ~HasBudget
              \/ f.cmd.first < oWillId /\ Mutation # "RetainedPassesTheWill"
           THEN inFlight' = inFlight \ {f} /\ UNCHANGED <<nextOp, lanes, seen>>
           ELSE LET cmd == [Command("Ret", "c", FALSE, 0) EXCEPT !.sid = f.cmd.sid,
                                                                  !.first = f.cmd.first] IN
                /\ NoChangeAhead /\ Len(ordinary) < LaneCap
                /\ ordinary' = Append(ordinary, cmd)
                /\ inFlight' = (inFlight \ {f}) \cup {Flight(cmd, "sent", FALSE)}
                /\ Numbered /\ UNCHANGED reserved
                /\ See({"sent again"})
        /\ UNCHANGED <<store, known, replies, wants, faults, storeWrong, ownerWrong>>

PlanPubrel ==
    /\ HasBudget
    /\ oSess = "attached" /\ ~LifecycleInFlight
    /\ oPubrel = "waiting" /\ ~InFlight("Pubrel")
    /\ SendOrdinary(Command("Pubrel", "c", FALSE, 0), FALSE)
    /\ Numbered
    /\ UNCHANGED <<store, known, replies, wants, faults, storeWrong, ownerWrong, seen>>

\* The lane keeps a Will behind the messages that its client sent before.
PlanWill ==
    /\ HasBudget
    /\ oWill = "pending" /\ ~InFlight("WillPub")
    /\ NoChangeAhead
    /\ LET cmd == Command("WillPub", "c", FALSE, IF oSess = "none" THEN 0 ELSE Target)
       IN IF Mutation = "WillOnTheReservedLane" THEN SendReserved(cmd, FALSE)
          ELSE SendOrdinary(cmd, FALSE)
    /\ Numbered /\ oWillId' = IF Mode = "liveness" THEN 0 ELSE nextOp
    /\ turn' = turn \ {"will"}
    /\ UNCHANGED <<store, oSess, oId, oSub, oWill, oPubrel, oRev, replies, cWant, pubWant,
                   faults, storeWrong, ownerWrong, seen>>

\* The end of a session with subscriptions goes once each message has its first answer.
SendHeld ==
    \E f \in inFlight :
        /\ f.phase = "held"
        /\ ~MessageUnanswered
        /\ ~\E s \in inFlight :
              s.kind = "Sub" /\ (Mutation = "ChangeFirstAnswer" => ~s.answered)
        /\ Len(reserved) < LaneCap
        /\ reserved' = Append(reserved, f.cmd)
        /\ inFlight' = (inFlight \ {f}) \cup {[f EXCEPT !.phase = "sent"]}
        /\ UNCHANGED <<store, known, nextOp, ordinary, replies, wants, faults, storeWrong,
                       ownerWrong,
                       seen>>

\* An answer that is lost, a commit that is undone, or a deadline that passes in the lane.
Fault ==
    /\ Faults # 0 => faults < Faults
    /\ faults' = IF Faults = 0 THEN 0 ELSE faults + 1

InLane(id) ==
    \/ \E i \in 1..Len(reserved) : reserved[i].id = id
    \/ \E i \in 1..Len(ordinary) : ordinary[i].id = id

\* The owner asks what became of a command, on the lane of that command: its answer is
\* "unknown", or its deadline passes while it waits in its lane.
Ask ==
    \E f \in inFlight :
        /\ \/ f.phase = "unknown" /\ UNCHANGED faults
           \/ AllowUnknown /\ f.phase = "sent" /\ InLane(f.id) /\ Fault
        /\ LET q == [f.cmd EXCEPT !.kind = "Ask"] IN
           IF f.kind \in Lifecycle
           THEN Len(reserved) < LaneCap /\ reserved' = Append(reserved, q) /\ UNCHANGED ordinary
           ELSE Len(ordinary) < LaneCap /\ ordinary' = Append(ordinary, q) /\ UNCHANGED reserved
        /\ inFlight' = (inFlight \ {f}) \cup
               {[f EXCEPT !.phase = "asked",
                          !.answered = @ \/ Mutation = "DeadlineIsAnAnswer"]}
        /\ UNCHANGED <<store, known, nextOp, replies, wants, storeWrong, ownerWrong, seen>>

----------------------------------------------------------------------------
(* The store *)

Now == [sess |-> sSess, id |-> sId, sub |-> sSub, will |-> sWill, pubrel |-> sPubrel,
        rev |-> sRev, done |-> sDone, answer |-> sAnswer,
        healthy |-> healthyRefused, lifecycle |-> lifecycleRefused, passed |-> willPassed,
        willRef |-> willRefused, pubrelLost |-> pubrelLost, older |-> olderValueLast,
        willId |-> sWillId]

NoAnswer == [status |-> "none", rev |-> 0, removed |-> FALSE, sid |-> 0]
Answer(status, rev, removed, sid) ==
    [status |-> status, rev |-> rev, removed |-> removed, sid |-> sid]

NextRev(r) == IF Mode = "liveness" THEN (r + 1) % 2 ELSE r + 1
NextId(i) == IF Mode = "liveness" THEN 3 - i ELSE i + 1

\* One command on the state `st`: the state after it, and its answer.
Apply(st, cmd, noRoom) ==
    LET known_ == st.done[cmd.id] # "none"
        Keep(new, ans) ==
            [st |-> IF Mode = "liveness" THEN new
                    ELSE [new EXCEPT !.done[cmd.id] = ans.status, !.answer[cmd.id] = ans],
             answer |-> ans]
        No(new) == Keep(new, Answer("refused", st.rev, FALSE, st.id))
        Yes(new, removed) == Keep(new, Answer("ok", new.rev, removed, new.id))
        removes == HasSub /\ st.sub
    IN
    CASE cmd.kind = "Ask" ->
           IF known_ THEN [st |-> st, answer |-> st.answer[cmd.id]]
           ELSE Keep(st, Answer("fenced", st.rev, FALSE, st.id))
      \* Fenced before it ran, or done already.
      [] cmd.kind # "Ask" /\ Mode = "safety" /\ known_ ->
           [st |-> st, answer |-> st.answer[cmd.id]]
      [] OTHER -> CASE cmd.kind = "Open" ->
                       IF st.will # "none" THEN No([st EXCEPT !.passed = TRUE])
                       ELSE IF st.sess = "attached" THEN No([st EXCEPT !.lifecycle = TRUE])
                       ELSE Yes([st EXCEPT !.sess = "attached",
                                           !.id = IF st.sess = "none" THEN NextId(@) ELSE @,
                                           !.will = IF cmd.will THEN "armed" ELSE "none"], FALSE)
                    [] cmd.kind = "CleanStart" ->
                       IF st.will = "pending" THEN No([st EXCEPT !.passed = TRUE])
                       ELSE IF st.sess = "none" THEN No([st EXCEPT !.lifecycle = TRUE])
                       ELSE Yes([st EXCEPT !.sess = "attached", !.id = NextId(@), !.will = "none",
                                           !.sub = IF HasSub THEN FALSE ELSE @,
                                           !.rev = IF removes THEN NextRev(@) ELSE @,
                                           !.pubrelLost = @ \/ st.pubrel = "waiting",
                                           !.pubrel = "none"], removes)
                    [] cmd.kind = "End" ->
                       IF st.sess # "attached" THEN No([st EXCEPT !.lifecycle = TRUE])
                       ELSE Yes([st EXCEPT !.sess = "none",
                                           !.will = IF cmd.will THEN "pending" ELSE "none",
                                           !.sub = IF HasSub THEN FALSE ELSE @,
                                           !.rev = IF removes THEN NextRev(@) ELSE @,
                                           !.pubrelLost = @ \/ st.pubrel = "waiting",
                                           !.pubrel = "none"], removes)
                    [] cmd.kind = "Detach" ->
                       IF st.sess # "attached" THEN No([st EXCEPT !.lifecycle = TRUE])
                       ELSE Yes([st EXCEPT !.sess = "detached",
                                           !.will = IF cmd.will THEN "pending" ELSE "none"], FALSE)
                    [] cmd.kind = "Sub" ->
                       IF noRoom THEN No(st)
                       ELSE IF \/ cmd.rev # st.rev
                               \/ cmd.actor = "c" /\ (st.sess = "none" \/ cmd.sid # st.id)
                       THEN No([st EXCEPT !.healthy = TRUE])
                       ELSE Yes([st EXCEPT !.sub = Toggled(@), !.rev = NextRev(@)], FALSE)
                    [] cmd.kind \in {"Pub", "Ret"} ->
                       IF \/ cmd.rev # st.rev
                          \/ cmd.actor = "c" /\ (st.sess = "none" \/ cmd.sid # st.id)
                          \/ cmd.target # 0 /\ (st.sess = "none" \/ cmd.target # st.id)
                       THEN No([st EXCEPT !.healthy = TRUE])
                       ELSE Yes([st EXCEPT
                                  !.older = @ \/ (cmd.actor = "c" /\ cmd.first < st.willId)],
                                FALSE)
                    [] cmd.kind = "Pubrel" ->
                       IF st.sess = "none" \/ cmd.sid # st.id \/ st.pubrel # "waiting"
                       THEN No([st EXCEPT !.healthy = TRUE])
                       ELSE Yes([st EXCEPT !.pubrel = "released"], FALSE)
                    [] cmd.kind = "WillPub" ->
                       IF noRoom THEN No(st)
                       ELSE IF \/ st.will # "pending" \/ cmd.rev # st.rev
                               \/ cmd.target # 0 /\ (st.sess = "none" \/ cmd.target # st.id)
                       THEN No([st EXCEPT !.willRef = TRUE])
                       ELSE Yes([st EXCEPT !.will = "none",
                                           !.willId = IF Mode = "liveness" THEN 0 ELSE cmd.id],
                                FALSE)

RECURSIVE ApplyAll(_, _, _)
\* The commands of a group, one after the other. `full`: the one that finds no room, or 0.
ApplyAll(st, group, full) ==
    IF group = <<>> THEN [st |-> st, answers |-> <<>>]
    ELSE LET one == Apply(st, Head(group), full = 1)
             rest == ApplyAll(one.st, Tail(group), IF full = 0 THEN 0 ELSE full - 1)
         IN [st |-> rest.st, answers |-> <<one.answer>> \o rest.answers]

Unknown == Answer("unknown", 0, FALSE, 0)

\* One commit: `r` commands of the reserved lane, then `o` of the ordinary one.
Commit(r, o, full, fate) ==
    LET group == SubSeq(reserved, 1, r) \o SubSeq(ordinary, 1, o)
        run == ApplyAll(Now, group, full)
        st == run.st
        said(i) == IF fate = "told" THEN run.answers[i] ELSE Unknown
        new == {[id |-> group[i].id, kind |-> group[i].kind, actor |-> group[i].actor,
                 answer |-> said(i)] : i \in 1..Len(group)}
        went(kinds) == \E i \in 1..Len(group) :
                           group[i].kind \in kinds /\ run.answers[i].status = "ok"
    IN
    /\ reserved' = SubSeq(reserved, r + 1, Len(reserved))
    /\ ordinary' = SubSeq(ordinary, o + 1, Len(ordinary))
    /\ replies' = replies \cup new
    /\ IF fate = "told" THEN UNCHANGED faults ELSE Fault
    /\ IF fate = "undone" THEN UNCHANGED <<store, storeWrong, seen>>
       ELSE /\ sSess' = st.sess /\ sId' = st.id /\ sSub' = st.sub /\ sWill' = st.will
            /\ sPubrel' = st.pubrel /\ sRev' = st.rev /\ sDone' = st.done /\ sAnswer' = st.answer
            /\ healthyRefused' = st.healthy /\ lifecycleRefused' = st.lifecycle
            /\ willPassed' = st.passed /\ willRefused' = st.willRef /\ pubrelLost' = st.pubrelLost
            /\ olderValueLast' = st.older /\ sWillId' = st.willId
            /\ See(IF went(Lifecycle) /\ went({"Pub"}) THEN {"mixed"} ELSE {})
    /\ UNCHANGED <<known, nextOp, inFlight, wants, ownerWrong>>

Min(a, b) == IF a <= b THEN a ELSE b

WriterCommit ==
    \E r \in 0..Min(2, Len(reserved)), o \in 0..Min(2, Len(ordinary)) :
        /\ r + o \in 1..2
        /\ Mode = "liveness" => replies = {}
        \* The reserved lane first; the rest of the group is for the ordinary one.
        /\ Mode = "liveness" => r = Min(2, Len(reserved)) /\ o = Min(2 - r, Len(ordinary))
        /\ o > 0 => r = Min(2, Len(reserved))
        /\ \E full \in {0} \cup (IF AllowRefusal THEN 1..(r + o) ELSE {}),
              fate \in {"told"} \cup (IF AllowUnknown THEN {"lost", "undone"} ELSE {}) :
               Commit(r, o, full, fate)

----------------------------------------------------------------------------
(* The owner takes an answer *)

TakeAnswer(rep) ==
    /\ replies' = replies \ {rep}
    /\ LET a == rep.answer
           mine == {f \in inFlight : f.id = rep.id /\ f.actor = rep.actor
                                     /\ (rep.kind = "Ask" \/ f.kind = rep.kind)
                                     /\ f.phase \in {"sent", "asked"}}
       IN
       IF mine = {} THEN UNCHANGED <<known, inFlight, turn, ownerWrong, seen>>
       ELSE LET f == CHOOSE x \in mine : TRUE IN
         IF a.status = "unknown" THEN
            \* It asks, unless a question is under way already. A message at QoS 1 or 2 holds
            \* nobody after its first answer: the model forgets it.
            /\ inFlight' = (inFlight \ {f}) \cup
                   (IF f.kind = "Pub" THEN {}
                    ELSE {[f EXCEPT !.phase = IF rep.kind = "Ask" \/ @ = "sent" THEN "unknown"
                                              ELSE @,
                                    !.answered = TRUE]})
            /\ UNCHANGED <<known, turn, ownerWrong, seen>>
         ELSE
            LET ok == a.status = "ok"
                ends == ok /\ f.kind \in {"End", "CleanStart"}
                again == f.kind = "Ret" /\ a.status = "fenced"
                moves == ok /\ f.kind \in Lifecycle
                         /\ (a.removed \/ Mutation = "EveryAnswerMovesTheRevision")
            IN
            /\ inFlight' = {x \in inFlight \ {f} : ~(ends /\ x.phase = "again")} \cup
                   (IF again /\ oSess # "none" /\ oId = f.cmd.sid
                    THEN {[f EXCEPT !.phase = "again"]} ELSE {})
            /\ oSess' = CASE ok /\ f.kind \in {"Open", "CleanStart"} -> "attached"
                          [] ok /\ f.kind = "End" -> "none"
                          [] ok /\ f.kind = "Detach" -> "detached"
                          [] OTHER -> oSess
            /\ UNCHANGED oWillId
            /\ oId' = IF ok /\ f.kind \in Lifecycle THEN a.sid ELSE oId
            /\ oSub' = CASE ok /\ f.kind = "Sub" -> Toggled(oSub)
                         [] ends /\ HasSub -> FALSE
                         [] OTHER -> oSub
            /\ oWill' = CASE ok /\ f.kind = "Open" -> IF f.will THEN "armed" ELSE "none"
                          [] ok /\ f.kind \in {"End", "Detach"} ->
                               IF f.will THEN "pending" ELSE "none"
                          [] ok /\ f.kind \in {"CleanStart", "WillPub"} -> "none"
                          [] OTHER -> oWill
            /\ oPubrel' = CASE ok /\ f.kind = "Pubrel" -> "released"
                            [] ends -> "none"
                            [] OTHER -> oPubrel
            /\ oRev' = CASE ok /\ f.kind = "Sub" -> a.rev
                         [] moves /\ Mode = "liveness" -> a.rev
                         [] moves /\ Mode = "safety" -> IF a.rev > oRev THEN a.rev ELSE oRev
                         [] OTHER -> oRev
            /\ contradiction' = (contradiction \/ (ok /\ f.kind = "Sub" /\ a.rev # NextRev(oRev)))
            /\ ghostRoute' = (ghostRoute \/ (HasSub /\ oSub' /\ oSess' = "none"))
            \* What waits when a change is answered goes before the next change.
            /\ turn' = IF f.changes
                       THEN pubWant \cup
                            (IF Mode = "liveness" /\ oWill' = "pending" THEN {"will"} ELSE {})
                       ELSE turn
            /\ See({w \in Watched :
                   \/ w = "beside a SUBSCRIBE" /\ ok /\ f.kind \in Lifecycle /\ InFlight("Sub")
                   \/ w = "end under a flood" /\ ok /\ f.kind = "End" /\ pubWant # {}
                   \/ w = "open under a flood" /\ ok /\ f.kind = "Open" /\ pubWant # {}
                   \/ w = "message behind an end" /\ f.changes /\ f.kind # "Sub" /\ pubWant # {}
                   \/ w = "will under a flood" /\ ok /\ f.kind = "WillPub" /\ InFlight("Pub")
                   \/ w = "known later" /\ ok /\ f.phase = "asked"})
    /\ UNCHANGED <<store, nextOp, lanes, cWant, pubWant, faults, storeWrong>>

TakeAnyAnswer == \E rep \in replies : TakeAnswer(rep)

Quiet == inFlight = {} /\ reserved = <<>> /\ ordinary = <<>> /\ replies = {}

\* The run is over (safety): no command is left to number.
Over == Mode = "safety" /\ ~HasBudget /\ Quiet /\ UNCHANGED vars

----------------------------------------------------------------------------

Init ==
    /\ sSess = CASE InitKind = "absent" -> "none"
                 [] InitKind \in {"attached", "attached_sub"} -> "attached"
                 [] OTHER -> "detached"
    /\ sId = 1
    /\ sSub = (InitKind = "attached_sub"
               \/ (InitKind \in {"detached", "detached_will"} /\ HasSub))
    /\ sWill = CASE InitKind = "detached_will" -> "pending"
                 [] InitKind \in {"attached", "attached_sub"} /\ AllowWill -> "armed"
                 [] OTHER -> "none"
    /\ sPubrel = IF AllowPubrel /\ sSess = "attached" THEN "waiting" ELSE "none"
    /\ sRev = 0 /\ sWillId = 0 /\ oWillId = 0
    /\ sDone = [i \in Ids |-> "none"] /\ sAnswer = [i \in Ids |-> NoAnswer]
    /\ oSess = sSess /\ oId = sId /\ oSub = sSub
    /\ oWill = sWill /\ oPubrel = sPubrel /\ oRev = sRev
    /\ nextOp = 1 /\ inFlight = {} /\ reserved = <<>> /\ ordinary = <<>> /\ replies = {}
    /\ cWant = "none" /\ pubWant = {} /\ turn = {}
    /\ healthyRefused = FALSE /\ lifecycleRefused = FALSE /\ willPassed = FALSE
    /\ willRefused = FALSE /\ pubrelLost = FALSE
    /\ olderValueLast = FALSE
    /\ contradiction = FALSE /\ ghostRoute = FALSE
    /\ seen = {} /\ faults = 0

PlanAnyOpen == \E w \in BOOLEAN : PlanOpen(w)
PlanAnyEnd == \E w \in BOOLEAN : PlanEnd(w)
PlanAnyDetach == \E w \in BOOLEAN : PlanDetach(w)

Next ==
    \/ \E p \in Publishers : PubArrives(p)
    \/ ClientWants
    \/ \E w \in BOOLEAN : PlanOpen(w)
    \/ PlanCleanStart
    \/ \E w \in BOOLEAN : PlanEnd(w)
    \/ \E w \in BOOLEAN : PlanDetach(w)
    \/ PlanSub
    \/ \E a \in Publishers \cup {"c"} : PlanPub(a)
    \/ PlanRet
    \/ PlanRetAgain
    \/ PlanPubrel
    \/ PlanWill
    \/ SendHeld
    \/ Ask
    \/ WriterCommit
    \/ TakeAnyAnswer
    \/ Over

Spec == Init /\ [][Next]_vars

\* The owner and the writer go on, and each answer is taken: a commit waits for those of the
\* last one. Weak fairness only: a message leans on its turn. What c wants is one thing until it
\* is served, so one condition does for its session commands.
FairSpec ==
    /\ Spec
    /\ WF_vars(WriterCommit) /\ WF_vars(SendHeld) /\ WF_vars(TakeAnyAnswer)
    /\ \A p \in Publishers : WF_vars(PlanPub(p))
    /\ WF_vars(PlanAnyOpen \/ PlanCleanStart \/ PlanAnyEnd \/ PlanAnyDetach)
    /\ WF_vars(PlanWill)

----------------------------------------------------------------------------

TypeOK ==
    /\ sSess \in {"none", "attached", "detached"} /\ oSess \in {"none", "attached", "detached"}
    /\ sWill \in {"none", "armed", "pending"} /\ oWill \in {"none", "armed", "pending"}
    /\ sPubrel \in {"none", "waiting", "released"} /\ {sSub, oSub} \subseteq BOOLEAN
    /\ Len(reserved) <= LaneCap /\ Len(ordinary) <= LaneCap
    /\ cWant \in {"none", "open", "clean", "end"} /\ pubWant \subseteq Publishers
    /\ turn \subseteq Publishers \cup {"will"}
    /\ Cardinality({f \in inFlight : f.kind \in Lifecycle}) <= 1

\* The store refuses no message and no SUBSCRIBE of a client that did nothing wrong.
NoHealthyRefusal == ~healthyRefused
NoLifecycleRefusal == ~lifecycleRefused
\* A client comes back only once its Will is published.
WillBeforeOpen == ~willPassed
NoWillRefusal == ~willRefused
\* A session ends only once the PUBREL that its client sent is stored.
PubrelBeforeEnd == ~pubrelLost
\* The revision in an answer is the one that the owner expects. The broker stops otherwise.
NoContradiction == ~contradiction
NoGhostRoute == ~ghostRoute
\* A retained message at QoS 0 that was fenced is sent again.
\* A retained message that goes again is not stored after the Will that came after it.
WillIsTheLastValue == ~olderValueLast
OwnerKnowsTheStore ==
    Quiet => <<oSess, oSub, oWill, oPubrel, oRev>> = <<sSess, sSub, sWill, sPubrel, sRev>>

EveryoneServed ==
    /\ (cWant \in {"open", "clean"}) ~> (oSess = "attached")
    /\ (cWant = "end") ~> (oSess # "attached")
    /\ \A p \in Publishers : (p \in pubWant) ~> (p \notin pubWant)
    /\ (oWill = "pending") ~> (oWill = "none")

NoMixedCommitWitness == "mixed" \notin seen
NoSessionBesideSubscribeWitness == "beside a SUBSCRIBE" \notin seen
NoOpenUnderFloodWitness == "open under a flood" \notin seen
NoEndUnderFloodWitness == "end under a flood" \notin seen
NoMessageBehindAnEndWitness == "message behind an end" \notin seen
NoWillUnderFloodWitness == "will under a flood" \notin seen
NoRetainedSentAgainWitness == "sent again" \notin seen
NoKnownLaterWitness == "known later" \notin seen
=============================================================================
