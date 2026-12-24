------------------- MODULE MWillsBesidePublications -------------------
(***************************************************************************)
(* MWillsBesidePublications: the pages of Wills and the publications share *)
(* one lane to the store, and neither ever pauses.                         *)
(*                                                                         *)
(* The lane has a number of places, and what is in it goes in order. What  *)
(* finds no place waits in one line, tried again from its head at each     *)
(* answer of the store. The read of the Wills stands in that line as a     *)
(* publication does. The page that it brings goes at the head.             *)
(*                                                                         *)
(* A publication on the topic of a retained Will waits for the answer of   *)
(* that Will. If its outcome is unknown, that may last: the publication    *)
(* waits aside, and not in the line.                                       *)
(***************************************************************************)
EXTENDS Naturals, Sequences

CONSTANTS
    Page,      \* the Wills of one page; there are always more
    Places,    \* the places of the lane
    Line,      \* the most that wait in the line
    Group,     \* the most commands of one commit
    Unknown,   \* whether the outcome of a Will may be unknown, for ever
    Mutation   \* "none" or the name of a planted defect

ASSUME /\ Page \in Nat /\ Places \in Nat /\ Line \in Nat /\ Unknown \in BOOLEAN
       /\ Mutation \in {"none", "ReadsBeforeTheAnswers", "TheReadGoesFirst", "TheLineGoesFirst",
                        "PassesTheLine", "WaitsInTheLine"}

VARIABLES
    lane,     \* "will", "read", "other", or "mine": the publication that is counted
    line,     \* the same, but a Will; and "topic", behind the Will of unknown outcome
    rest,     \* the Wills of the page that have not gone yet; they stand before the line
    stuck,    \* the outcome of a Will is unknown
    aside,    \* a publication waits aside for it
    over,     \* the Wills that go before "mine", since it came
    under     \* the publications that go to the store since the read was asked for, and
              \* before the last Will of its page

vars == <<lane, line, rest, stuck, aside, over, under>>

Count(seq, what) == Len(SelectSeq(seq, LAMBDA x : x = what))
IsHere(what) == Count(lane, what) + Count(line, what) > 0
Place == Len(lane) < Places
Mine == IsHere("mine")
\* A page has yet to go, or a part of it.
PageGoes == IsHere("read") \/ rest > 0 \/ IsHere("will")
\* The most publications that go before it.
Most == Line + 2 * Places
\* One more, up to one above the bound.
Up(n, bound) == IF n > bound THEN n ELSE n + 1

Init == /\ lane = <<>> /\ line = <<>> /\ rest = 0 /\ stuck = FALSE /\ aside = FALSE
        /\ over = 0 /\ under = 0

---------------------------------------------------------------------------
\* It goes at once if nobody waits and it finds a place.
Stands(what) ==
    IF Place /\ rest = 0 /\ (line = <<>> \/ (Mutation = "PassesTheLine" /\ what = "other"))
    THEN lane' = Append(lane, what) /\ UNCHANGED line
    ELSE Len(line) < Line /\ line' = Append(line, what) /\ UNCHANGED lane
PublicationComes ==
    /\ \/ Stands("other") /\ UNCHANGED over
       \/ ~Mine /\ Stands("mine") /\ over' = Count(lane, "will")
    /\ UNCHANGED <<rest, stuck, aside, under>>
\* One on the topic of the Will of unknown outcome.
OnTheTopic ==
    /\ stuck /\ ~aside /\ ~IsHere("topic")
    /\ IF Mutation = "WaitsInTheLine"
       THEN Len(line) < Line /\ line' = Append(line, "topic") /\ UNCHANGED aside
       ELSE aside' = TRUE /\ UNCHANGED line
    /\ UNCHANGED <<lane, rest, stuck, over, under>>

\* The next read is asked for once every Will of the last page is answered.
AsksToRead ==
    /\ ~IsHere("read") /\ rest = 0
    /\ Count(lane, "will") = 0 \/ Mutation = "ReadsBeforeTheAnswers"
    /\ CASE Mutation = "TheReadGoesFirst" ->
                Place /\ lane' = Append(lane, "read") /\ UNCHANGED line
         [] Mutation = "TheLineGoesFirst" ->
                Place /\ line = <<>> /\ lane' = Append(lane, "read") /\ UNCHANGED line
         [] OTHER ->
                IF Place /\ line = <<>> THEN lane' = Append(lane, "read") /\ UNCHANGED line
                ELSE line' = Append(line, "read") /\ UNCHANGED lane
    /\ under' = 0 /\ UNCHANGED <<rest, stuck, aside, over>>

\* A place is given to the page first, then to the head of the line.
PlaceGoes ==
    /\ Place
    /\ IF rest > 0
       THEN /\ rest' = rest - 1 /\ lane' = Append(lane, "will") /\ UNCHANGED line
            /\ over' = IF Count(line, "mine") > 0 THEN Up(over, Page) ELSE over
       ELSE /\ line # <<>> /\ Head(line) # "topic"
            /\ lane' = Append(lane, Head(line)) /\ line' = Tail(line) /\ UNCHANGED <<rest, over>>
    /\ UNCHANGED <<stuck, aside, under>>

\* The writer takes the first commands of the lane; a read goes alone.
RECURSIVE Run(_)
Run(seq) == IF seq = <<>> \/ Head(seq) = "read" THEN 0 ELSE 1 + Run(Tail(seq))
Gone(n) == SubSeq(lane, 1, n)
Commit ==
    /\ \E n \in 1..(IF Run(lane) < Group THEN Run(lane) ELSE Group) :
        LET rests == SubSeq(lane, n + 1, Len(lane))
            now == under + n - Count(Gone(n), "will")
        IN /\ lane' = rests
           /\ over' = IF Count(Gone(n), "mine") > 0 THEN 0 ELSE over
           /\ under' = CASE ~PageGoes \/ (~IsHere("read") /\ rest + Count(rests, "will") = 0) -> 0
                         [] OTHER -> IF now > Most THEN Most + 1 ELSE now
           /\ stuck' \in (IF Unknown /\ Count(Gone(n), "will") > 0 THEN {TRUE, stuck} ELSE {stuck})
    /\ UNCHANGED <<line, rest, aside>>
ReadIsServed ==
    /\ lane # <<>> /\ Head(lane) = "read" /\ lane' = Tail(lane) /\ rest' = Page
    /\ UNCHANGED <<line, stuck, aside, over, under>>
\* Its receipt says what became of it. This may take for ever.
Settles == /\ stuck /\ stuck' = FALSE /\ aside' = FALSE
           /\ line' = [k \in 1..Len(line) |-> IF line[k] = "topic" THEN "other" ELSE line[k]]
           /\ UNCHANGED <<lane, rest, over, under>>

Next == \/ PublicationComes \/ OnTheTopic \/ AsksToRead \/ PlaceGoes \/ Commit \/ ReadIsServed
        \/ Settles
Spec == Init /\ [][Next]_vars /\ WF_vars(AsksToRead) /\ WF_vars(PlaceGoes)
             /\ WF_vars(Commit) /\ WF_vars(ReadIsServed)

---------------------------------------------------------------------------
TypeOK == /\ Len(lane) <= Places /\ Len(line) <= Line + 1 /\ rest \in 0..Page
          /\ Count(line, "read") + Count(lane, "read") <= 1
\* One page at most goes before a publication, wherever it stands in the line.
APublicationWaitsForOnePage == over <= Page
\* What goes before a page once its read is asked for: the line and the lane
\* as they are then, and the lane once more while the page comes back.
APageWaitsForABoundedPart == under <= Most

EveryPublicationGoes == Mine ~> ~Mine
\* The pages follow one another for ever, whatever the publications.
ThePagesGoOn == []<>IsHere("will")

---------------------------------------------------------------------------
\* Situations that must be reached.
NoMineBehindAPageWitness == ~(line # <<>> /\ rest = Page /\ Mine)
NoReadBehindOthersWitness == ~(Count(line, "read") > 0 /\ Head(line) # "read")
NoReadBeforeOthersWitness == ~(\E k \in 1..Len(line) - 1 : line[k] = "read")
NoLineBesideTheOneAsideWitness == ~(aside /\ Mine /\ Count(line, "mine") > 0)
NoCommitOfBothWitness == ~(Count(lane, "will") > 0 /\ Count(lane, "mine") > 0 /\ Run(lane) > 1)
=============================================================================
