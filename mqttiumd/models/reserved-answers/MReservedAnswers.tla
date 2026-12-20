-------------------------- MODULE MReservedAnswers --------------------------
(***************************************************************************)
(* MReservedAnswers: the places of one connection's output queue reserved *)
(* for the answers of the packets the coordinator took, as written in      *)
(* crates/mqttiumd/src/net.rs (`ConnCore::reserve_answers`,                *)
(* `ConnCore::try_send`, `ConnCore::lower_reserved_answers`,               *)
(* `pop_outgoing_batch_locked`) and runtime.rs (`Runtime::answer_held`,    *)
(* `Runtime::end_answer_visit`, `Runtime::reconcile_answers`,              *)
(* `Runtime::held_answers`, `Runtime::count_queued_answers`), with the     *)
(* owner's counts of mqttiumd-core (`Owner::owed_answers`).                *)
(*                                                                         *)
(* Scope: one connection, counts only. The coordinator takes packets that  *)
(* its client is answered for with a frame (`TakeAnswer`), each with one   *)
(* reserved place, or holds the packet when no place is free beside the    *)
(* queued frames and the reservations. A taken packet's answer is owed     *)
(* while it waits in a lane of the core (`inInput`), in the owner for the  *)
(* store or its turn (`inStore`), or in the effect box (`inOutbox`); some  *)
(* end owing nothing (a refusing PUBREC, an absorbed PUBREL, a close: the  *)
(* two `Drops` actions). The coordinator queues an answer in any free      *)
(* place (`SendAnswer`) and that place was reserved. Another producer (a   *)
(* delivery shard, or the coordinator's deliveries) queues frames beside   *)
(* the reservations only (`OtherWrite`), else waits to be woken. The       *)
(* client reads, or not (`Reads`). After a dispatch the reservations are   *)
(* lowered to the answers still owed (`Reconcile`), never raised; `dirty`  *)
(* marks an answer dropped since the last one.                             *)
(*                                                                         *)
(* With `Deliveries`, the coordinator also queues deliveries through the  *)
(* effect box (`CoordDelivery`). The frames of one connection leave the     *)
(* box in the order of their two classes (`Effect::blocks_wire_of`): a      *)
(* waiting answer holds every later frame, a waiting delivery holds the    *)
(* later deliveries only, so an answer passes a delivery refused for want  *)
(* of room (`Blocks`). While a refused delivery waits the connection's      *)
(* input is not read (`cold_peer_prelude`, `blocked_output`). A delivery    *)
(* drafted while answers are owed in the store and before they are planned *)
(* is ahead of them. A frame that answers no packet of this connection (a  *)
(* PUBREL resent after a reconnection, `MaxUnres`) is of the delivery      *)
(* class: it takes a place beside the reservations and pays none           *)
(* (`UnreservedEnters`, `SendUnreserved`); the answers drafted before it   *)
(* leave the box first, in their order (`unresAhead`). `bypassed` records  *)
(* an answer queued while a refused delivery waits, `passed` a frame that  *)
(* left before an answer drafted ahead of it.                              *)
(*                                                                         *)
(* Not modelled: a retained replay refused for want of room, which leaves  *)
(* the input read, and the PUBREL a delivery shard drafts for a routed     *)
(* PUBREC, which reserves no place: every refused delivery here stops the  *)
(* taking of packets (`TakeAnswer`).                                       *)
(*                                                                         *)
(* All of it runs under the `outgoing` lock, or on the coordinator's       *)
(* thread when the connection has no delivery shard: each action is one   *)
(* atomic step. Memory orderings are not modelled.                         *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS Slots, MaxPkts, Backlog, Reads, Mutation, Deliveries, MaxUnres

ASSUME Slots \in Nat \ {0} /\ MaxPkts \in Nat /\ Backlog \in Nat
ASSUME Reads \in BOOLEAN /\ Deliveries \in BOOLEAN /\ MaxUnres \in Nat
ASSUME Mutation \in {"none", "no_reconcile", "shard_ignores_reservation",
                     "drop_store_pending_owed", "lost_wake_on_lower",
                     "delivery_blocks_answer", "unreserved_answer_pays",
                     "unreserved_passes_answer"}
ASSUME MaxUnres <= 1

VARIABLES out, reserved, inInput, inStore, inOutbox, taken, backlog,
          waiting, dirty, delivered, delivBlocked, unresOutbox, unresSent,
          unresAhead, bypassed, passed

vars == <<out, reserved, inInput, inStore, inOutbox, taken, backlog,
          waiting, dirty, delivered, delivBlocked, unresOutbox, unresSent,
          unresAhead, bypassed, passed>>

Min(a, b) == IF a < b THEN a ELSE b

deliv == <<delivered, delivBlocked, unresOutbox, unresSent, unresAhead,
           bypassed, passed>>

\* `Effect::blocks_wire_of`: a waiting frame of class `older` holds a
\* later frame of class `newer` of its connection. The released rule held
\* every later frame (`delivery_blocks_answer`).
Blocks(older, newer) ==
    \/ Mutation = "delivery_blocks_answer"
    \/ older = "answer"
    \/ newer = "delivery"

\* An answer in the effect box can be queued: a place is free and no
\* waiting frame of its connection holds it.
CanSendAnswer == out < Slots /\ ~(delivBlocked /\ Blocks("delivery", "answer"))

Owed == inInput + inStore + inOutbox

TypeOK ==
    /\ out \in 0..Slots
    /\ reserved \in 0..Slots
    /\ inInput \in 0..MaxPkts
    /\ inStore \in 0..MaxPkts
    /\ inOutbox \in 0..MaxPkts
    /\ taken \in 0..MaxPkts
    /\ backlog \in 0..Backlog
    /\ waiting \in BOOLEAN
    /\ dirty \in BOOLEAN
    /\ delivered \in BOOLEAN
    /\ delivBlocked \in BOOLEAN
    /\ unresOutbox \in 0..MaxUnres
    /\ unresSent \in 0..MaxUnres
    /\ unresAhead \in 0..MaxPkts
    /\ bypassed \in BOOLEAN
    /\ passed \in BOOLEAN

Init ==
    /\ out = 0
    /\ reserved = 0
    /\ inInput = 0
    /\ inStore = 0
    /\ inOutbox = 0
    /\ taken = 0
    /\ backlog = Backlog
    /\ waiting = FALSE
    /\ dirty = FALSE
    /\ delivered = FALSE
    /\ delivBlocked = FALSE
    /\ unresOutbox = 0
    /\ unresSent = 0
    /\ unresAhead = 0
    /\ bypassed = FALSE
    /\ passed = FALSE

\* A place opened: the producer that waits for one is woken (the take of
\* `pop_outgoing_batch_locked`, or `lower_reserved_answers`).
Wake(o, r) == IF waiting /\ o + r < Slots THEN FALSE ELSE waiting

\* `Runtime::answer_held`: a packet answered with a frame is taken with a
\* reserved place, or stays with its transport.
TakeAnswer ==
    /\ ~delivBlocked
    /\ taken < MaxPkts
    /\ out + reserved < Slots
    /\ reserved' = reserved + 1
    /\ inInput' = inInput + 1
    /\ taken' = taken + 1
    /\ UNCHANGED <<out, inStore, inOutbox, backlog, waiting, dirty>>
    /\ UNCHANGED deliv

\* The owner applies the packet: its answer goes to the store or waits its
\* turn (`AdmissionPending`, `AnswerHeld`, `ReleasePending`...).
EntersStore ==
    /\ inInput > 0
    /\ inInput' = inInput - 1
    /\ inStore' = inStore + 1
    /\ UNCHANGED <<out, reserved, inOutbox, taken, backlog, waiting, dirty>>
    /\ UNCHANGED deliv

\* The owner answers at once (a PINGRESP, a PUBCOMP 0x92).
AnswerPlanned ==
    /\ inInput > 0
    /\ inInput' = inInput - 1
    /\ inOutbox' = inOutbox + 1
    /\ UNCHANGED <<out, reserved, inStore, taken, backlog, waiting, dirty>>
    /\ UNCHANGED deliv

\* The store answers: the frame is planned.
StoreAnswers ==
    /\ inStore > 0
    /\ inStore' = inStore - 1
    /\ inOutbox' = inOutbox + 1
    /\ UNCHANGED <<out, reserved, inInput, taken, backlog, waiting, dirty>>
    /\ UNCHANGED deliv

\* A packet ends owing nothing in a lane (a PUBREC that refuses its
\* delivery, a close that purges the lanes).
InputDrops ==
    /\ inInput > 0
    /\ inInput' = inInput - 1
    /\ dirty' = TRUE
    /\ UNCHANGED <<out, reserved, inStore, inOutbox, taken, backlog, waiting>>
    /\ UNCHANGED deliv

\* An exchange ends owing nothing in the owner (a refused termination, the
\* end of its session).
StoreDrops ==
    /\ inStore > 0
    /\ inStore' = inStore - 1
    /\ dirty' = TRUE
    /\ UNCHANGED <<out, reserved, inInput, inOutbox, taken, backlog, waiting>>
    /\ UNCHANGED deliv

\* `Producer::CoordinatorAnswer`: an answer takes any free place; it was
\* reserved, if one was. The answers leave the box in their order: the
\* oldest first, so one drafted before an unreserved frame leaves first.
SendAnswer ==
    /\ inOutbox > 0
    /\ CanSendAnswer
    /\ out' = out + 1
    /\ inOutbox' = inOutbox - 1
    /\ reserved' = IF reserved > 0 THEN reserved - 1 ELSE 0
    /\ unresAhead' = IF unresAhead > 0 THEN unresAhead - 1 ELSE 0
    /\ bypassed' = (bypassed \/ delivBlocked)
    /\ UNCHANGED <<inInput, inStore, taken, backlog, waiting, dirty>>
    /\ UNCHANGED <<delivered, delivBlocked, unresOutbox, unresSent, passed>>

\* The room another producer sees: the places beside the reservations.
OtherRoom ==
    IF Mutation = "shard_ignores_reservation"
    THEN out < Slots
    ELSE out + reserved < Slots

\* `Producer::Shard` (and the coordinator's deliveries): a frame beside the
\* reservations, else the producer waits (`outgoing_waiter`).
OtherWrite ==
    /\ backlog > 0
    /\ ~waiting
    /\ IF OtherRoom
       THEN /\ out' = out + 1
            /\ backlog' = backlog - 1
            /\ UNCHANGED waiting
       ELSE /\ waiting' = TRUE
            /\ UNCHANGED <<out, backlog>>
    /\ UNCHANGED <<reserved, inInput, inStore, inOutbox, taken, dirty>>
    /\ UNCHANGED deliv

\* The client reads a frame.
ClientReads ==
    /\ Reads
    /\ out > 0
    /\ out' = out - 1
    /\ waiting' = Wake(out - 1, reserved)
    /\ UNCHANGED <<reserved, inInput, inStore, inOutbox, taken, backlog, dirty>>
    /\ UNCHANGED deliv

\* `Runtime::reconcile_answers` after a dispatch: lowered to the answers
\* still owed, and a waiting producer woken.
LoweredTo ==
    IF Mutation = "drop_store_pending_owed"
    THEN Min(reserved, inInput + inOutbox)
    ELSE Min(reserved, Owed)

Reconcile ==
    /\ IF Mutation = "no_reconcile"
       THEN UNCHANGED reserved
       ELSE reserved' = LoweredTo
    /\ IF Mutation = "lost_wake_on_lower"
       THEN UNCHANGED waiting
       ELSE waiting' = Wake(out, LoweredTo)
    /\ dirty' = FALSE
    /\ UNCHANGED <<out, inInput, inStore, inOutbox, taken, backlog>>
    /\ UNCHANGED deliv

\* `Effect::EmitPublish` of the coordinator, drafted ahead of the answers
\* still owed in the store (`DeliveryAhead`): queued beside the
\* reservations, or refused, and then it holds every frame of its
\* connection drafted behind it.
CoordDelivery ==
    /\ Deliveries
    /\ ~delivered
    /\ inStore > 0
    /\ inOutbox = 0
    /\ delivered' = TRUE
    /\ IF out + reserved < Slots
       THEN /\ out' = out + 1
            /\ UNCHANGED delivBlocked
       ELSE /\ delivBlocked' = TRUE
            /\ UNCHANGED out
    /\ UNCHANGED <<reserved, inInput, inStore, inOutbox, taken, backlog,
                   waiting, dirty, unresOutbox, unresSent, unresAhead,
                   bypassed, passed>>

\* The refused delivery is tried again once a place is free beside the
\* reservations.
RetryDelivery ==
    /\ delivBlocked
    /\ out + reserved < Slots
    /\ out' = out + 1
    /\ delivBlocked' = FALSE
    /\ UNCHANGED <<reserved, inInput, inStore, inOutbox, taken, backlog,
                   waiting, dirty, delivered, unresOutbox, unresSent,
                   unresAhead, bypassed, passed>>

\* A PUBREL resent after a reconnection (`EmitFrame` with `answer` false)
\* enters the effect box: no packet of this connection asked for it, and
\* no place was reserved for it.
UnreservedEnters ==
    /\ unresOutbox + unresSent < MaxUnres
    /\ unresOutbox' = unresOutbox + 1
    /\ unresAhead' = inOutbox
    /\ UNCHANGED <<out, reserved, inInput, inStore, inOutbox, taken, backlog,
                   waiting, dirty, delivered, delivBlocked, unresSent,
                   bypassed, passed>>

\* It is queued as a delivery: behind a waiting delivery and the answers
\* drafted before it (`Blocks("answer", "delivery")`), in a place beside
\* the reservations, and it pays none (`try_send_outgoing`). The mutation
\* `unreserved_answer_pays` queues it as an answer, in any free place,
\* paying one; `unreserved_passes_answer` lets it leave before them.
SendUnreserved ==
    /\ unresOutbox > 0
    /\ ~(delivBlocked /\ Blocks("delivery", "delivery"))
    /\ (unresAhead = 0 \/ Mutation = "unreserved_passes_answer")
    /\ passed' = (passed \/ unresAhead > 0)
    /\ IF Mutation = "unreserved_answer_pays"
       THEN /\ out < Slots
            /\ reserved' = IF reserved > 0 THEN reserved - 1 ELSE 0
       ELSE /\ out + reserved < Slots
            /\ UNCHANGED reserved
    /\ out' = out + 1
    /\ unresOutbox' = unresOutbox - 1
    /\ unresSent' = unresSent + 1
    /\ UNCHANGED <<inInput, inStore, inOutbox, taken, backlog, waiting, dirty,
                   delivered, delivBlocked, unresAhead, bypassed>>

Next ==
    \/ TakeAnswer
    \/ EntersStore
    \/ AnswerPlanned
    \/ StoreAnswers
    \/ InputDrops
    \/ StoreDrops
    \/ SendAnswer
    \/ OtherWrite
    \/ ClientReads
    \/ Reconcile
    \/ CoordDelivery
    \/ RetryDelivery
    \/ UnreservedEnters
    \/ SendUnreserved

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* The queued frames and the reservations fit the queue.
QueueAndReservedFit == out + reserved <= Slots

\* After a reconciliation the reservations do not exceed the answers owed:
\* none is kept for an answer that will never be queued.
ReservedWithinOwed == ~dirty => reserved <= Owed

\* After a reconciliation every answer owed has its place: no answer waits
\* in the effect box for a place another frame took.
AnswersHavePlaces == ~dirty => Owed <= Slots - out

\* A producer waits only while no place is free beside the reservations.
NoStrandedWaiter == waiting => out + reserved >= Slots

\* After a reconciliation every answer owed holds its reservation: a
\* reservation lost to another frame is found even while free places
\* would still let `AnswersHavePlaces` hold.
OwedHaveReservations == ~dirty => Owed <= reserved

\* No frame of the delivery class leaves before an answer drafted ahead
\* of it (`Blocks("answer", "delivery")`, the reverse edge).
NoFramePassesAnAnswer == ~passed

\* After a reconciliation an answer in the effect box can be queued at
\* once, whatever its client reads (violated by the released rule, under
\* which a refused delivery drafted ahead of it held it).
ReservedAnswerCanSend == (inOutbox > 0 /\ ~dirty) => CanSendAnswer

\* Reach: an answer is planned while the queue holds another frame and
\* the other producer waits.
NoContendedAnswerWitness == ~(inOutbox > 0 /\ out > 0 /\ waiting)

\* Reach: an answer is queued while a delivery its output refused waits
\* in the box, ahead of it.
NoBypassWitness == ~bypassed
=============================================================================
