------------------------ MODULE MWillsInPasses ------------------------
(***************************************************************************)
(* MWillsInPasses: more Wills are due than one page holds.                 *)
(*                                                                         *)
(* The Wills are read in passes: a pass covers those that are due when it  *)
(* starts, the oldest first, one page at a time. A client that comes back  *)
(* waits until its own Will has gone.                                      *)
(*                                                                         *)
(* A Will that cannot go is one of two things. It is put off alone, if the *)
(* cause is its own: the store refuses it, or it has too many receivers.   *)
(* It ends the page, if it finds no receipt: none behind it would find one *)
(* either. The rest of the page then goes back to where it stood.          *)
(*                                                                         *)
(* A pass that can find only Wills put off waits for a short delay after   *)
(* the start of the last one. The delay holds nothing else.                *)
(*                                                                         *)
(* The clients die and come back without a pause.                          *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Clients,   \* each has one Will at most, that is due or not
    Gone,      \* those that never come back
    Refused,   \* those whose Will the store refuses each time
    Page,      \* the most Wills read at once
    Receipts,  \* the receipts that the Wills share with the other commands; 0: no lack of them
    Others,    \* whether those commands take receipts without a pause
    Unknowns,  \* how many times the outcome of what was sent is unknown
    Delays,    \* whether there is a delay between two passes
    Mutation   \* "none" or the name of a planted defect

ASSUME /\ Gone \subseteq Clients /\ Refused \subseteq Clients /\ Page >= 2 /\ Receipts \in Nat
       /\ Others \in BOOLEAN /\ Delays \in BOOLEAN /\ Unknowns \in Nat
       /\ Mutation \in {"none", "GoesOnWithoutAReceipt", "RestLosesItsPlace", "NoReceiptKept",
                        "RefusalEndsThePage", "DelayInsideAPass", "ThePassNeverEnds"}

VARIABLES
    away,     \* the clients that died and are not back
    due,      \* the clients whose Will is in the store, the oldest Will first
    pass,     \* what the pass under way has yet to take
    owed,     \* a pass is owed
    delay,    \* the delay since the start of the last one is not over
    retry,    \* the deadline runs after which the Wills put off are read again
    page,     \* the Wills read and not sent yet
    sent,     \* the Wills with the store, without a first answer
    unknown,  \* those whose outcome is unknown
    free,     \* the receipts left
    wants,    \* a Will waits for a receipt
    order,    \* the pass as it should be taken
    jumped,   \* a Will went before an older one of its pass: must never happen
    unknowns

passes == <<pass, owed, delay, retry, page, order>>
receipts == <<free, wants>>
vars == <<away, due, passes, sent, unknown, receipts, jumped, unknowns>>

Range(seq) == {seq[k] : k \in 1..Len(seq)}
Less(seq, set) == SelectSeq(seq, LAMBDA c : c \notin set)
First(seq, n) == SubSeq(seq, 1, IF Len(seq) < n THEN Len(seq) ELSE n)

Init ==
    /\ away = {} /\ due = <<>> /\ pass = <<>> /\ owed = FALSE /\ delay = FALSE /\ retry = FALSE
    /\ page = <<>> /\ sent = {} /\ unknown = {} /\ free = Receipts /\ wants = FALSE
    /\ order = <<>> /\ jumped = FALSE /\ unknowns = Unknowns

---------------------------------------------------------------------------
\* The clients. A Will that comes due is read at once, whatever the delay: it
\* owes a pass, and has no part in the one under way.
Dies(c) ==
    /\ c \notin away /\ away' = away \cup {c}
    /\ due' = Append(due, c) /\ owed' = TRUE /\ delay' = FALSE
    /\ IF Mutation = "ThePassNeverEnds" /\ pass # <<>>
       THEN pass' = Append(pass, c) /\ order' = Append(order, c)
       ELSE UNCHANGED <<pass, order>>
    /\ UNCHANGED <<retry, page, sent, unknown, receipts, jumped, unknowns>>
\* A client gets in once its Will has gone.
ComesBack(c) ==
    /\ c \in away \ Gone /\ c \notin Range(due) /\ away' = away \ {c}
    /\ UNCHANGED <<due, passes, sent, unknown, receipts, jumped, unknowns>>

---------------------------------------------------------------------------
\* The owner. One page at a time: the next is read once every Will sent has a
\* first answer. One whose outcome is unknown is passed over. The delay holds
\* the start of a pass, not the pages of the pass under way.
Read ==
    /\ page = <<>> /\ sent = {} /\ (wants => free > 0)
    /\ pass # <<>> \/ (owed /\ ~delay)
    /\ Mutation = "DelayInsideAPass" => ~delay
    /\ LET starts == pass = <<>>
           now == IF starts THEN Less(due, unknown) ELSE pass
       IN /\ page' = First(now, Page) /\ pass' = now
          /\ owed' = (owed /\ ~starts) /\ delay' = (delay \/ (starts /\ Delays))
          /\ order' = (IF starts THEN now ELSE order)
    /\ UNCHANGED <<away, due, retry, sent, unknown, receipts, jumped, unknowns>>

DelayEnds == /\ delay /\ delay' = FALSE
             /\ UNCHANGED <<away, due, pass, owed, retry, page, order, sent, unknown, receipts,
                            jumped, unknowns>>

\* The first Will of the page.
IsPutOff(c) ==
    /\ retry' = TRUE
    /\ IF Mutation = "RefusalEndsThePage" THEN page' = <<>> /\ UNCHANGED <<pass, order>>
       ELSE page' = Tail(page) /\ pass' = Less(pass, {c}) /\ order' = Less(order, {c})
    /\ UNCHANGED <<sent, receipts, jumped>>
FindsNoReceipt(c) ==
    /\ wants' = TRUE
    /\ CASE Mutation = "GoesOnWithoutAReceipt" -> page' = Tail(page) /\ pass' = Less(pass, {c})
         [] Mutation = "RestLosesItsPlace" -> page' = <<>> /\ pass' = Less(pass, Range(page))
         [] OTHER -> page' = <<>> /\ UNCHANGED pass
    /\ UNCHANGED <<retry, order, sent, free, jumped>>
Goes(c) ==
    /\ sent' = sent \cup {c} /\ wants' = FALSE /\ page' = Tail(page)
    /\ free' = IF Receipts = 0 THEN 0 ELSE free - 1
    /\ pass' = Less(pass, {c}) /\ order' = Less(order, {c})
    /\ jumped' = (jumped \/ Head(order) # c)
    /\ UNCHANGED retry
PlanWill ==
    /\ page # <<>>
    /\ LET c == Head(page)
       IN IF c \in Refused THEN IsPutOff(c)
          ELSE IF Receipts > 0 /\ free = 0 THEN FindsNoReceipt(c) ELSE Goes(c)
    /\ UNCHANGED <<away, due, owed, delay, unknown, unknowns>>
Retry == /\ retry /\ retry' = FALSE /\ owed' = TRUE
         /\ UNCHANGED <<away, due, pass, delay, page, order, sent, unknown, receipts, jumped,
                        unknowns>>

\* The first answers. The writer may cut a page in two.
Answer ==
    /\ sent # {} /\ sent' = {}
    /\ \/ due' = Less(due, sent) /\ UNCHANGED <<unknown, unknowns>>
       \/ /\ unknowns > 0 /\ unknowns' = unknowns - 1 /\ unknown' = unknown \cup sent
          /\ UNCHANGED due
    /\ UNCHANGED <<away, passes, receipts, jumped>>
\* The receipts are asked for, one by one, after a delay.
Settles(c) ==
    /\ c \in unknown /\ unknown' = unknown \ {c}
    /\ \/ due' = Less(due, {c}) /\ UNCHANGED retry
       \/ retry' = TRUE /\ UNCHANGED due
    /\ UNCHANGED <<away, pass, owed, delay, page, order, sent, receipts, jumped, unknowns>>

---------------------------------------------------------------------------
\* The other commands leave the last receipt to a Will that waits for one.
Kept == IF wants /\ Mutation # "NoReceiptKept" THEN 1 ELSE 0
AnotherTakes == /\ Others /\ free > Kept /\ free' = free - 1
                /\ UNCHANGED <<away, due, passes, sent, unknown, wants, jumped, unknowns>>
ReceiptComes == /\ free < Receipts /\ free' = free + 1
                /\ UNCHANGED <<away, due, passes, sent, unknown, wants, jumped, unknowns>>

Next == \/ \E c \in Clients : Dies(c) \/ ComesBack(c) \/ Settles(c)
        \/ Read \/ DelayEnds \/ PlanWill \/ Retry \/ Answer \/ AnotherTakes \/ ReceiptComes

\* Nothing is assumed of the other commands, nor of the clients that die. In
\* LastingSpec the delay may last for ever.
LastingSpec == Init /\ [][Next]_vars
        /\ WF_vars(Read) /\ WF_vars(PlanWill) /\ WF_vars(Retry) /\ WF_vars(Answer)
        /\ WF_vars(ReceiptComes) /\ \A c \in Clients : WF_vars(Settles(c)) /\ WF_vars(ComesBack(c))
Spec == LastingSpec /\ WF_vars(DelayEnds)

---------------------------------------------------------------------------
TypeOK ==
    /\ away \subseteq Clients /\ free \in 0..Receipts /\ delay \in BOOLEAN
    /\ Len(page) <= Page /\ sent \cup unknown \subseteq Range(due)
    /\ Range(due) \subseteq away /\ sent \cap unknown = {}
\* The Wills of a pass go from the oldest to the newest, but those put off.
ThePassKeepsItsOrder == ~jumped

EveryWillGoes == \A c \in Clients \ Refused : (c \in Range(due)) ~> (c \notin Range(due))
\* Only the start of a pass waits for the delay.
EveryPassEnds == (pass # <<>>) ~> (pass = <<>>)

---------------------------------------------------------------------------
\* Situations that must be reached.
NoPassBesideTheDelayWitness == ~(delay /\ pass # <<>> /\ page = <<>> /\ sent = {})
NoPageCutWitness == ~(wants /\ sent # {} /\ pass # <<>>)
NoWillBesideAnUnknownWitness == ~(unknown # {} /\ sent # {})
=============================================================================
