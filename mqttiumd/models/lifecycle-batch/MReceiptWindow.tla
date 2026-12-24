--------------------------- MODULE MReceiptWindow ---------------------------
(***************************************************************************)
(* The owner's bounded receipt window and the parts of the two kinds of    *)
(* new work (records 0027 and 0069).                                       *)
(*                                                                         *)
(* The owner's window holds W receipts (4,096 in the product): new work    *)
(* stops at D = W - C (3,584), leaving C (512) for continuations.          *)
(* Collection returns at most B (512, equal to C = W - D) consecutive      *)
(* consumed receipts from the front, with one collection in flight at a    *)
(* time. Because W - B = D, continuous delivery continuations (claim, then *)
(* finish) can refill every collected slot before new work sees room.      *)
(*                                                                         *)
(* The rule:                                                               *)
(* - of the D receipts of new work, R are for session opens alone and P    *)
(*   for the other new work (PUBLISH, SUBSCRIBE) alone: what a kind has    *)
(*   not taken of its part, HeldForOpens and HeldForBusiness, neither the  *)
(*   other kind nor the continuations may take;                            *)
(* - collection keeps running whenever consumed receipts remain at the     *)
(*   front of the window;                                                  *)
(* - while a Will, itself a continuation, was put off for want of a        *)
(*   receipt, the other continuations leave the last one free, and no Will *)
(*   behind it is read: the pass over them waits before that one.          *)
(*                                                                         *)
(* Proves under writer fairness, deliveries that never stop and opens that *)
(* never stop:                                                             *)
(* - WindowNotPassed: Len(entries) <= W always;                            *)
(* - ContinuationHasReceipt: while fewer than C continuations hold         *)
(*   receipts, Free("control") > 0 always;                                 *)
(* - EveryOpenPasses: every waiting session open is eventually admitted;   *)
(* - EveryPublicationPasses: so is every waiting publication;              *)
(* - EveryWillPasses: so is every Will that was put off for a receipt.     *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    W,          \* Total receipt window (product: 4,096; model: 5)
    C,          \* Continuation reserve (product: 512; model: 2)
    R,          \* Part of the session opens in D = W - C (product: 64; model: 1)
    P,          \* Part of the other new work in D (product: 512; model: 1)
    B,          \* Max receipts collected per pass (product: 512 = C; model: 2)
    Mutation    \* "none", or one of the wrong rules below

Mutations == {
    "none",
    "no-open-reserve",
    "no-business-reserve",
    "reserve-on-total",
    "reserve-from-continuations",
    "receipt-not-kept",
    "receipt-to-the-next-will"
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
    pubWaiting,         \* BOOLEAN: tracked publication waiting at the head of its connection
    waitedAtFull,       \* Witness helper: tracked open waited while Total = W and NOpen >= R
    sawFullOpenPassed,  \* Reach witness: tracked open arrived at full window with R opens held, then passed
    pubAtFull,          \* The same two for the tracked publication and its P
    sawFullPubPassed,
    willWaiting         \* BOOLEAN: the tracked Will was put off for want of a receipt

vars == << entries, collecting, collectCount, openWaiting, pubWaiting, waitedAtFull, sawFullOpenPassed, pubAtFull, sawFullPubPassed, willWaiting >>

Total == Len(entries)
CountClass(cls) == Cardinality({i \in 1..Len(entries) : entries[i].cls = cls})
NOpen == CountClass("open")
NBiz  == CountClass("business")
NCtrl == CountClass("control")

\* What each kind of new work has not taken of its part.
HeldForOpens == SatSub(R, NOpen)
HeldForBusiness == SatSub(P, NBiz)

\* What a kind of new work can still take: room below D, or its own part,
\* beside what is held for the others.
NewWork(own, others) ==
    Min(SatSub(W, Total + others), Max(SatSub(D, Total + others), own))

\* Remaining receipts available to commands of each class.
Free(cls) ==
    CASE Mutation = "no-open-reserve" ->
            IF cls = "control" THEN SatSub(W, Total + HeldForBusiness)
            ELSE IF cls = "business" THEN NewWork(HeldForBusiness, 0)
            ELSE SatSub(D, Total + HeldForBusiness)
      [] Mutation = "no-business-reserve" ->
            IF cls = "control" THEN SatSub(W, Total + HeldForOpens)
            ELSE IF cls = "business" THEN SatSub(D, Total + HeldForOpens)
            ELSE NewWork(HeldForOpens, 0)
      [] Mutation = "reserve-on-total" ->
            IF cls = "control" THEN SatSub(W, Total)
            ELSE IF cls = "open" THEN SatSub(D, Total)
            ELSE SatSub(D - R, Total)
      [] Mutation = "reserve-from-continuations" ->
            IF cls = "control" THEN SatSub(W, Total + HeldForOpens + HeldForBusiness)
            ELSE IF cls = "business" THEN NewWork(HeldForBusiness, 0)
            ELSE NewWork(HeldForOpens, 0)
      [] OTHER ->
            IF cls = "control" THEN SatSub(W, Total + HeldForOpens + HeldForBusiness)
            ELSE IF cls = "business" THEN NewWork(HeldForBusiness, HeldForOpens)
            ELSE NewWork(HeldForOpens, HeldForBusiness)

\* What the continuations other than a Will can still take.
FreeToOthers ==
    SatSub(Free("control"), IF willWaiting /\ Mutation /= "receipt-not-kept" THEN 1 ELSE 0)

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
    /\ pubWaiting = FALSE
    /\ waitedAtFull = FALSE
    /\ sawFullOpenPassed = FALSE
    /\ pubAtFull = FALSE
    /\ sawFullPubPassed = FALSE
    /\ willWaiting = FALSE

\* 1. Delivery continuation (claim, finish, or session end) takes a Control receipt.
\*    Unbounded and adversarial (no fairness restriction: deliveries never stop).
AdmitDelivery ==
    /\ FreeToOthers > 0
    /\ entries' = Append(entries, [cls |-> "control", consumed |-> FALSE])
    /\ UNCHANGED << collecting, collectCount, openWaiting, pubWaiting, waitedAtFull, sawFullOpenPassed, pubAtFull, sawFullPubPassed, willWaiting >>

\* 2. Other new work (PUBLISH, SUBSCRIBE) takes a Business receipt before the tracked
\*    publication arrives.
AdmitBusiness ==
    /\ ~pubWaiting
    /\ Free("business") > 0
    /\ entries' = Append(entries, [cls |-> "business", consumed |-> FALSE])
    /\ UNCHANGED << collecting, collectCount, openWaiting, pubWaiting, waitedAtFull, sawFullOpenPassed, pubAtFull, sawFullPubPassed, willWaiting >>

\* 3. Earlier unrelated session open takes an Open receipt before the tracked open arrives.
\*    Once openWaiting holds, FIFO arrival order prevents younger opens jumping ahead.
AdmitBackgroundOpen ==
    /\ ~openWaiting
    /\ Free("open") > 0
    /\ entries' = Append(entries, [cls |-> "open", consumed |-> FALSE])
    /\ UNCHANGED << collecting, collectCount, openWaiting, pubWaiting, waitedAtFull, sawFullOpenPassed, pubAtFull, sawFullPubPassed, willWaiting >>

\* 4. Tracked session open arrives at the head of the open queue.
OpenArrives ==
    /\ ~openWaiting
    /\ openWaiting' = TRUE
    /\ waitedAtFull' = (Total = W /\ NOpen >= R)
    /\ UNCHANGED << entries, collecting, collectCount, pubWaiting, sawFullOpenPassed, pubAtFull, sawFullPubPassed, willWaiting >>

\* 5. Owner admits the waiting tracked open when an Open receipt is free.
AdmitOpen ==
    /\ openWaiting
    /\ Free("open") > 0
    /\ entries' = Append(entries, [cls |-> "open", consumed |-> FALSE])
    /\ openWaiting' = FALSE
    /\ sawFullOpenPassed' = (sawFullOpenPassed \/ waitedAtFull)
    /\ waitedAtFull' = FALSE
    /\ UNCHANGED << collecting, collectCount, pubWaiting, pubAtFull, sawFullPubPassed, willWaiting >>

\* 6. Tracked publication arrives, and passes once a Business receipt is free.
PublicationArrives ==
    /\ ~pubWaiting
    /\ pubWaiting' = TRUE
    /\ pubAtFull' = (Total = W /\ NBiz >= P)
    /\ UNCHANGED << entries, collecting, collectCount, openWaiting, waitedAtFull, sawFullOpenPassed, sawFullPubPassed, willWaiting >>

AdmitPublication ==
    /\ pubWaiting
    /\ Free("business") > 0
    /\ entries' = Append(entries, [cls |-> "business", consumed |-> FALSE])
    /\ pubWaiting' = FALSE
    /\ sawFullPubPassed' = (sawFullPubPassed \/ pubAtFull)
    /\ pubAtFull' = FALSE
    /\ UNCHANGED << collecting, collectCount, openWaiting, waitedAtFull, sawFullOpenPassed, willWaiting >>

\* 7. Store writer replies and consumes the oldest unconsumed receipt in entries.
WriterConsumeFront ==
    /\ \E i \in 1..Len(entries) : ~entries[i].consumed
    /\ LET idx == MinSet({i \in 1..Len(entries) : ~entries[i].consumed})
       IN entries' = [entries EXCEPT ![idx].consumed = TRUE]
    /\ UNCHANGED << collecting, collectCount, openWaiting, pubWaiting, waitedAtFull, sawFullOpenPassed, pubAtFull, sawFullPubPassed, willWaiting >>

\* 8. Store writer consumes a later receipt out of order, leaving an unresolved hole ahead of it.
WriterConsumeLater ==
    /\ \E i \in 2..Len(entries) :
        /\ ~entries[i].consumed
        /\ \E j \in 1..(i - 1) : ~entries[j].consumed
        /\ entries' = [entries EXCEPT ![i].consumed = TRUE]
    /\ UNCHANGED << collecting, collectCount, openWaiting, pubWaiting, waitedAtFull, sawFullOpenPassed, pubAtFull, sawFullPubPassed, willWaiting >>

\* 9. Owner starts one bounded CollectReceipts pass while consumed receipts remain at the front.
StartCollect ==
    /\ ~collecting
    /\ ConsumedPrefix > 0
    /\ collecting' = TRUE
    /\ collectCount' = ConsumedPrefix
    /\ UNCHANGED << entries, openWaiting, pubWaiting, waitedAtFull, sawFullOpenPassed, pubAtFull, sawFullPubPassed, willWaiting >>

\* 10. Store writer completes the in-flight collection and pops its confirmed prefix.
FinishCollect ==
    /\ collecting
    /\ entries' = SubSeq(entries, collectCount + 1, Len(entries))
    /\ collecting' = FALSE
    /\ collectCount' = 0
    /\ UNCHANGED << openWaiting, pubWaiting, waitedAtFull, sawFullOpenPassed, pubAtFull, sawFullPubPassed, willWaiting >>

\* 11. The Will that is read finds no receipt: it is put off. One that finds one is a
\*     continuation as the others are.
WillPutOff ==
    /\ ~willWaiting
    /\ Free("control") = 0
    /\ willWaiting' = TRUE
    /\ UNCHANGED << entries, collecting, collectCount, openWaiting, pubWaiting, waitedAtFull, sawFullOpenPassed, pubAtFull, sawFullPubPassed >>

\* 12. It is read again once a collection has given a receipt back, and goes if one is left.
AdmitWill ==
    /\ willWaiting
    /\ Free("control") > 0
    /\ entries' = Append(entries, [cls |-> "control", consumed |-> FALSE])
    /\ willWaiting' = FALSE
    /\ UNCHANGED << collecting, collectCount, openWaiting, pubWaiting, waitedAtFull, sawFullOpenPassed, pubAtFull, sawFullPubPassed >>

\* 13. Clients go on leaving, and there is always another Will behind the one put off. Read
\*     before it, as the pass that went on did, it takes the receipt kept.
AdmitWillBehind ==
    /\ Mutation = "receipt-to-the-next-will"
    /\ willWaiting
    /\ Free("control") > 0
    /\ entries' = Append(entries, [cls |-> "control", consumed |-> FALSE])
    /\ UNCHANGED << collecting, collectCount, openWaiting, pubWaiting, waitedAtFull, sawFullOpenPassed, pubAtFull, sawFullPubPassed, willWaiting >>

Next ==
    \/ AdmitDelivery
    \/ AdmitBusiness
    \/ AdmitBackgroundOpen
    \/ OpenArrives
    \/ AdmitOpen
    \/ PublicationArrives
    \/ AdmitPublication
    \/ WriterConsumeFront
    \/ WriterConsumeLater
    \/ StartCollect
    \/ FinishCollect
    \/ WillPutOff
    \/ AdmitWill
    \/ AdmitWillBehind

Spec == Init /\ [][Next]_vars

\* Fairness of the writer, continuous collection while consumed receipts remain,
\* and weak fairness of AdmitOpen, AdmitPublication and AdmitWill (admitted only once a
\* receipt of their kind stays free). An open or a publication that has passed may be followed by
\* another at once: neither kind ever stops.
\* Deliveries (AdmitDelivery), business traffic (AdmitBusiness) and the Wills behind the one put
\* off (AdmitWillBehind) are completely unfair.
FairWriter ==
    /\ WF_vars(WriterConsumeFront)
    /\ WF_vars(StartCollect)
    /\ WF_vars(FinishCollect)
    /\ WF_vars(AdmitOpen)
    /\ WF_vars(AdmitPublication)
    /\ WF_vars(AdmitWill)

FairSpec == Spec /\ FairWriter

-----------------------------------------------------------------------------
\* Safety invariants
-----------------------------------------------------------------------------

TypeOK ==
    /\ collecting \in BOOLEAN
    /\ collectCount \in 0..B
    /\ openWaiting \in BOOLEAN
    /\ pubWaiting \in BOOLEAN
    /\ waitedAtFull \in BOOLEAN
    /\ sawFullOpenPassed \in BOOLEAN
    /\ pubAtFull \in BOOLEAN
    /\ sawFullPubPassed \in BOOLEAN
    /\ willWaiting \in BOOLEAN
    /\ (collecting => (collectCount >= 1 /\ collectCount <= Len(entries)))

\* The receipt window W is never exceeded.
WindowNotPassed ==
    Len(entries) <= W

\* While fewer than C continuations hold receipts, a continuation never lacks a receipt;
\* the last one is for the Will that was put off, if any.
ContinuationHasReceipt ==
    (NCtrl < C) => (Free("control") > 0)

\* New work and what is held for it leave the C continuation slots alone.
PartsHeld ==
    (Mutation = "none") =>
        /\ Max(NOpen, R) + Max(NBiz, P) <= D
        /\ Total + HeldForOpens + HeldForBusiness <= W

-----------------------------------------------------------------------------
\* Liveness properties and reachability witness
-----------------------------------------------------------------------------

\* Every waiting session open eventually passes even while deliveries never stop.
EveryOpenPasses ==
    openWaiting ~> ~openWaiting

\* So does every waiting publication, even while neither deliveries nor opens stop.
EveryPublicationPasses ==
    pubWaiting ~> ~pubWaiting

\* So does every Will that was put off, even while deliveries never stop and clients go on
\* leaving.
EveryWillPasses ==
    willWaiting ~> ~willWaiting

NoWillPutOffWitness ==
    ~willWaiting

NoFullOpenWaitWitness ==
    ~sawFullOpenPassed

NoFullPublicationWaitWitness ==
    ~sawFullPubPassed

=============================================================================
