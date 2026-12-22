--------------------------- MODULE MReceiptWindow ---------------------------
(***************************************************************************)
(* Specification model of the owner's bounded receipt window and the open  *)
(* reserve (records 0027 and 0069).                                        *)
(*                                                                         *)
(* The owner's window holds W receipts (4,096 in the product): new work    *)
(* stops at D = W - C (3,584), leaving C (512) for continuations.          *)
(* Collection returns at most B (512, equal to C = W - D) consecutive      *)
(* consumed receipts from the front, with one collection in flight at a    *)
(* time. Because W - B = D, continuous delivery continuations (claim, then *)
(* finish) can refill every collected slot before an open sees room.       *)
(*                                                                         *)
(* Repaired rule:                                                          *)
(* - R of the D data-window receipts (64 of 3,584) are reserved by kind    *)
(*   for session opens only: neither ordinary business nor continuations   *)
(*   may spend the unused portion HeldForOpens = max(0, R - n_open);       *)
(* - collection keeps running whenever consumed receipts remain at the     *)
(*   front of the window.                                                  *)
(*                                                                         *)
(* Proves under writer fairness and unstoppable deliveries:                *)
(* - WindowNotPassed: Len(entries) <= W always;                            *)
(* - ContinuationHasReceipt: while fewer than C continuations hold         *)
(*   receipts, Free("control") > 0 always;                                 *)
(* - EveryOpenPasses: every waiting session open is eventually admitted.   *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    W,          \* Total receipt window (product: 4,096; model: 5)
    C,          \* Continuation reserve (product: 512; model: 2)
    R,          \* Open reserve taken from D = W - C (product: 64; model: 1)
    B,          \* Max receipts collected per pass (product: 512 = C; model: 2)
    Mutation    \* "none", "no-open-reserve", "reserve-on-total",
                \* "reserve-from-continuations"

Mutations == {
    "none",
    "no-open-reserve",
    "reserve-on-total",
    "reserve-from-continuations"
}

D == W - C

SatSub(a, b) == IF a > b THEN a - b ELSE 0
Min(a, b) == IF a <= b THEN a ELSE b
Max(a, b) == IF a >= b THEN a ELSE b
MinSet(S) == CHOOSE x \in S : \A y \in S : x <= y
MaxSet(S) == CHOOSE x \in S : \A y \in S : y <= x

VARIABLES
    entries,            \* FIFO sequence of [cls \in {"open", "business", "control"}, consumed \in BOOLEAN]
    collecting,         \* BOOLEAN: one CollectReceipts in flight
    collectCount,       \* 0..B: prefix size locked into the in-flight collection
    openWaiting,        \* BOOLEAN: tracked session open waiting at the head of the open queue
    waitedAtFull,       \* Witness helper: tracked open waited while Total = W and NOpen >= R
    sawFullOpenPassed   \* Reach witness: tracked open arrived at full window with R opens held, then passed

vars == << entries, collecting, collectCount, openWaiting, waitedAtFull, sawFullOpenPassed >>

Total == Len(entries)
CountClass(cls) == Cardinality({i \in 1..Len(entries) : entries[i].cls = cls})
NOpen == CountClass("open")
NBiz  == CountClass("business")
NCtrl == CountClass("control")

\* Unused portion of the R receipts reserved exclusively for session opens.
HeldForOpens == SatSub(R, NOpen)

\* Remaining receipts available to commands of each class.
Free(cls) ==
    CASE Mutation = "no-open-reserve" ->
            IF cls = "control" THEN SatSub(W, Total)
            ELSE SatSub(D, Total)
      [] Mutation = "reserve-on-total" ->
            IF cls = "control" THEN SatSub(W, Total)
            ELSE IF cls = "open" THEN SatSub(D, Total)
            ELSE SatSub(D - R, Total)
      [] Mutation = "reserve-from-continuations" ->
            IF cls = "control" THEN SatSub(W, Total + HeldForOpens)
            ELSE IF cls = "business" THEN SatSub(D, Total)
            ELSE Min(SatSub(W, Total), Max(SatSub(D, Total), HeldForOpens))
      [] OTHER ->
            IF cls = "control" THEN SatSub(W, Total + HeldForOpens)
            ELSE IF cls = "business" THEN SatSub(D, Total + HeldForOpens)
            ELSE Min(SatSub(W, Total), Max(SatSub(D, Total), HeldForOpens))

ConsumedPrefix ==
    LET lim == Min(B, Len(entries))
        ok == {k \in 1..lim : \A j \in 1..k : entries[j].consumed}
    IN IF ok = {} THEN 0 ELSE MaxSet(ok)

Init ==
    /\ Mutation \in Mutations
    /\ entries = << >>
    /\ collecting = FALSE
    /\ collectCount = 0
    /\ openWaiting = FALSE
    /\ waitedAtFull = FALSE
    /\ sawFullOpenPassed = FALSE

\* 1. Delivery continuation (claim, finish, or session end) takes a Control receipt.
\*    Unbounded and adversarial (no fairness restriction: deliveries never stop).
AdmitDelivery ==
    /\ Free("control") > 0
    /\ entries' = Append(entries, [cls |-> "control", consumed |-> FALSE])
    /\ UNCHANGED << collecting, collectCount, openWaiting, waitedAtFull, sawFullOpenPassed >>

\* 2. Non-open business command (PUBLISH, SUBSCRIBE) takes a Business receipt.
AdmitBusiness ==
    /\ Free("business") > 0
    /\ entries' = Append(entries, [cls |-> "business", consumed |-> FALSE])
    /\ UNCHANGED << collecting, collectCount, openWaiting, waitedAtFull, sawFullOpenPassed >>

\* 3. Earlier unrelated session open takes an Open receipt before the tracked open arrives.
\*    Once openWaiting holds, FIFO arrival order prevents younger opens jumping ahead.
AdmitBackgroundOpen ==
    /\ ~openWaiting
    /\ Free("open") > 0
    /\ entries' = Append(entries, [cls |-> "open", consumed |-> FALSE])
    /\ UNCHANGED << collecting, collectCount, openWaiting, waitedAtFull, sawFullOpenPassed >>

\* 4. Tracked session open arrives at the head of the open queue.
OpenArrives ==
    /\ ~openWaiting
    /\ openWaiting' = TRUE
    /\ waitedAtFull' = (Total = W /\ NOpen >= R)
    /\ UNCHANGED << entries, collecting, collectCount, sawFullOpenPassed >>

\* 5. Owner admits the waiting tracked open when an Open receipt is free.
AdmitOpen ==
    /\ openWaiting
    /\ Free("open") > 0
    /\ entries' = Append(entries, [cls |-> "open", consumed |-> FALSE])
    /\ openWaiting' = FALSE
    /\ sawFullOpenPassed' = (sawFullOpenPassed \/ waitedAtFull)
    /\ waitedAtFull' = FALSE
    /\ UNCHANGED << collecting, collectCount >>

\* 6. Store writer replies and consumes the oldest unconsumed receipt in entries.
WriterConsumeFront ==
    /\ \E i \in 1..Len(entries) : ~entries[i].consumed
    /\ LET idx == MinSet({i \in 1..Len(entries) : ~entries[i].consumed})
       IN entries' = [entries EXCEPT ![idx].consumed = TRUE]
    /\ UNCHANGED << collecting, collectCount, openWaiting, waitedAtFull, sawFullOpenPassed >>

\* 7. Store writer consumes a later receipt out of order, leaving an unresolved hole ahead of it.
WriterConsumeLater ==
    /\ \E i \in 2..Len(entries) :
        /\ ~entries[i].consumed
        /\ \E j \in 1..(i - 1) : ~entries[j].consumed
        /\ entries' = [entries EXCEPT ![i].consumed = TRUE]
    /\ UNCHANGED << collecting, collectCount, openWaiting, waitedAtFull, sawFullOpenPassed >>

\* 8. Owner starts one bounded CollectReceipts pass while consumed receipts remain at the front.
StartCollect ==
    /\ ~collecting
    /\ ConsumedPrefix > 0
    /\ collecting' = TRUE
    /\ collectCount' = ConsumedPrefix
    /\ UNCHANGED << entries, openWaiting, waitedAtFull, sawFullOpenPassed >>

\* 9. Store writer completes the in-flight collection and pops its confirmed prefix.
FinishCollect ==
    /\ collecting
    /\ entries' = SubSeq(entries, collectCount + 1, Len(entries))
    /\ collecting' = FALSE
    /\ collectCount' = 0
    /\ UNCHANGED << openWaiting, waitedAtFull, sawFullOpenPassed >>

Next ==
    \/ AdmitDelivery
    \/ AdmitBusiness
    \/ AdmitBackgroundOpen
    \/ OpenArrives
    \/ AdmitOpen
    \/ WriterConsumeFront
    \/ WriterConsumeLater
    \/ StartCollect
    \/ FinishCollect

Spec == Init /\ [][Next]_vars

\* Fairness of the writer, continuous collection while consumed receipts remain,
\* and weak fairness of AdmitOpen (admitted only once Free("open") stays > 0).
\* Deliveries (AdmitDelivery) and business traffic (AdmitBusiness) are completely unfair.
FairWriter ==
    /\ WF_vars(WriterConsumeFront)
    /\ WF_vars(StartCollect)
    /\ WF_vars(FinishCollect)
    /\ WF_vars(AdmitOpen)

FairSpec == Spec /\ FairWriter

-----------------------------------------------------------------------------
\* Safety invariants
-----------------------------------------------------------------------------

TypeOK ==
    /\ collecting \in BOOLEAN
    /\ collectCount \in 0..B
    /\ openWaiting \in BOOLEAN
    /\ waitedAtFull \in BOOLEAN
    /\ sawFullOpenPassed \in BOOLEAN
    /\ (collecting => (collectCount >= 1 /\ collectCount <= Len(entries)))

\* The receipt window W is never exceeded.
WindowNotPassed ==
    Len(entries) <= W

\* While fewer than C continuations hold receipts, a continuation never lacks a receipt.
ContinuationHasReceipt ==
    (NCtrl < C) => (Free("control") > 0)

\* Business plus the reserved/held open share never intrude on the C continuation slots.
OpenReserveHeld ==
    (Mutation = "none") => (NBiz + Max(NOpen, R) <= D /\ Total + HeldForOpens <= W)

-----------------------------------------------------------------------------
\* Liveness property and reachability witness
-----------------------------------------------------------------------------

\* Every waiting session open eventually passes even while deliveries never stop.
EveryOpenPasses ==
    openWaiting ~> ~openWaiting

NoFullOpenWaitWitness ==
    ~sawFullOpenPassed

=============================================================================
