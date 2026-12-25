------------------------- MODULE MChangesTogether -------------------------
(***************************************************************************)
(* MChangesTogether: the subscription changes of several clients are with  *)
(* the store together, and one commit takes several of them.               *)
(*                                                                         *)
(* Every change moves the number of the subscriptions by one. The command  *)
(* of a publication names its receivers and that number: the store refuses *)
(* it if the number has moved. A change names the number too, but it       *)
(* touches the subscriptions of its own session only: the store refuses it *)
(* only if it has not reached that number.                                 *)
(*                                                                         *)
(* The outcome of a commit may be unknown: the store has it whole, or has  *)
(* nothing of it. The owner then asks for the receipt of each command. The *)
(* store gives it, or fences the command, which it will never execute.     *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Clients,   \* each has one subscription at most
    Places,    \* the most subscriptions that the store takes
    Room,      \* the most that the owner can hold: the same number in the
               \* product, more here where the store has to judge alone
    Together,  \* the most changes with the store at the same time
    Asks,      \* how many changes each client sends: it subscribes first,
               \* and does the opposite each time
    Faults,    \* the commits of unknown outcome, and the receipts asked for
               \* while the command is still on its way
    Mutation   \* "none" or the name of a planted defect

ASSUME Places \in Nat \ {0} /\ Room >= Places /\ Together \in Nat \ {0}
ASSUME Mutation \in {"none", "OnlyThePresentNumber", "NamesTheNumberToCome",
                     "JudgedBeforeTheGroup", "TwoOfOneClient", "LowersTheNumber",
                     "ComparesWithTheNumberHeld", "PublicationGoesBeside",
                     "NeverCloses", "ForgetsThoseInFlight",
                     "CountsWhatLeaves", "RefusedBesideOneThatLeaves"}

VARIABLES
    left,      \* the changes that each client has still to send
    toPublish, \* the PUBLISH has still to come
    line,      \* the packets that wait in the owner: a client, or 0 for the PUBLISH
    known,     \* the subscriptions, as the owner knows them
    held,      \* their number, as the owner knows it
    flights,   \* the changes without a last answer
    awaited,   \* something was told to wait for the end of the changes in flight
    issued,    \* the commands issued so far: the identity of the next
    lane,      \* the commands on their way to the store, in order
    subs,      \* the subscriptions, in the store
    number,    \* their number, in the store
    receipts,  \* what the store has decided of each change
    answers,   \* on their way to the owner
    faults,    \* those that may still happen
    passed,    \* a change went beside those whose end something waits for
    blamed,    \* a change was refused for no cause of its own
    lost,      \* a publication was refused, or missed a subscriber
    odd        \* the owner took a true answer for a contradiction

owner == <<left, toPublish, line, known, held, flights, awaited, issued, passed, odd>>
store == <<subs, number, receipts, lost>>
vars == <<owner, store, blamed, lane, answers, faults>>

Max(a, b) == IF a > b THEN a ELSE b
Range(s) == {s[i] : i \in 1..Len(s)}
\* The first change of a client subscribes, the next one is the opposite.
Subscribes(c) == (Asks - left[c]) % 2 = 0
Change(op, c, on, named) == [op |-> op, who |-> c, on |-> on, named |-> named, to |-> {}]
Publication(to, named) == [op |-> 0, who |-> 0, on |-> FALSE, named |-> named, to |-> to]

Init ==
    /\ left = [c \in Clients |-> Asks] /\ toPublish = TRUE /\ line = <<>>
    /\ known = {} /\ held = 0 /\ flights = {} /\ awaited = FALSE
    /\ issued = 0 /\ passed = FALSE
    /\ lane = <<>> /\ subs = {} /\ number = 0 /\ receipts = {} /\ answers = <<>>
    /\ faults = Faults /\ blamed = FALSE /\ lost = FALSE /\ odd = FALSE

---------------------------------------------------------------------------
\* The owner. Its room: it counts what the changes in flight add, and never what
\* they remove, as that may be refused, or be answered later.
Adding == {f.who : f \in {g \in flights : g.on}}
Leaving == {f.who : f \in {g \in flights : ~g.on}}
Counted == CASE Mutation = "ForgetsThoseInFlight" -> known
             [] Mutation = "CountsWhatLeaves" -> (known \ Leaving) \cup Adding
             [] OTHER -> known \cup Adding
Fits(c) == ~Subscribes(c) \/ Cardinality(Counted \cup {c}) <= Room
\* What does not fit is refused only if nothing in flight may still free a place.
Refused(c) == ~Fits(c) /\ (flights = {} \/ Mutation = "RefusedBesideOneThatLeaves")
\* Something waits for the end of the changes in flight: no other joins them.
Closed == awaited /\ Mutation # "NeverCloses"
\* One change of a client at a time, and only so many in all.
Own(c) == (\E f \in flights : f.who = c) /\ Mutation # "TwoOfOneClient"
ChangeMayGo(c) == /\ ~Own(c) /\ ~Closed
                  /\ Refused(c) \/ (Fits(c) /\ Cardinality(flights) < Together)
PublicationMayGo == flights = {} \/ Mutation = "PublicationGoesBeside"
MayGo(x) == IF x = 0 THEN PublicationMayGo ELSE ChangeMayGo(x)
\* Whether x, tried now, is told to wait for the end of all the changes in flight.
\* A change that waits for its own client, or for a place, is not.
Told(x) == IF x = 0 THEN ~PublicationMayGo ELSE ~Own(x) /\ ~Fits(x) /\ ~Refused(x)
\* The packets that wait are tried before new ones. What cannot go keeps its
\* place, and nothing that waits passes it.
Settled == IF line = <<>> THEN TRUE
           ELSE ~MayGo(Head(line)) /\ (Told(Head(line)) => awaited)
Waits(c) == c \in Range(line)

SendChange(c) ==
    LET named == IF Mutation = "NamesTheNumberToCome" THEN held + Cardinality(flights) ELSE held
        x == Change(issued + 1, c, Subscribes(c), named)
    IN /\ lane' = Append(lane, x) /\ flights' = flights \cup {x}
       /\ issued' = issued + 1 /\ UNCHANGED blamed
\* The owner answers the client itself.
RefuseChange(c) ==
    /\ blamed' = (blamed \/ Cardinality((known \ Leaving) \cup Adding \cup {c}) <= Room)
    /\ UNCHANGED <<lane, flights, issued>>
ChangeGoes(c) == /\ IF Refused(c) THEN RefuseChange(c) ELSE SendChange(c)
                 /\ left' = [left EXCEPT ![c] = @ - 1]
SendPublication ==
    /\ lane' = Append(lane, Publication(known, held))
    /\ UNCHANGED <<left, flights, issued, blamed>>
Goes(x) == IF x = 0 THEN SendPublication ELSE ChangeGoes(x)

\* A packet that comes is tried at once. The packets of a client that has one
\* in the line are not read.
ChangeComes(c) ==
    /\ left[c] > 0 /\ ~Waits(c) /\ Settled
    /\ IF ChangeMayGo(c)
       THEN ChangeGoes(c) /\ passed' = (passed \/ awaited \/ Waits(0)) /\ UNCHANGED <<line, awaited>>
       ELSE /\ line' = Append(line, c) /\ awaited' = (awaited \/ Told(c))
            /\ UNCHANGED <<lane, left, flights, issued, passed, blamed>>
    /\ UNCHANGED <<toPublish, known, held, odd, store, answers, faults>>
PublicationComes ==
    /\ toPublish /\ toPublish' = FALSE /\ Settled
    /\ IF PublicationMayGo
       THEN SendPublication /\ UNCHANGED <<line, awaited>>
       ELSE line' = Append(line, 0) /\ awaited' = TRUE /\ UNCHANGED <<lane, left, flights, issued, blamed>>
    /\ UNCHANGED <<known, held, passed, odd, store, answers, faults>>
HeadGoes ==
    /\ line # <<>> /\ MayGo(Head(line)) /\ Goes(Head(line)) /\ line' = Tail(line)
    /\ passed' = (passed \/ (awaited /\ Head(line) # 0))
    /\ UNCHANGED <<toPublish, known, held, awaited, odd, store, answers, faults>>
HeadIsTold ==
    /\ line # <<>> /\ ~awaited /\ ~MayGo(Head(line)) /\ Told(Head(line)) /\ awaited' = TRUE
    /\ UNCHANGED <<left, toPublish, line, known, held, flights, issued, passed, odd,
                   store, blamed, lane, answers, faults>>

\* The last answer of a change: its own subscription, and the highest number.
TakeAnswer ==
    /\ answers # <<>> /\ answers' = Tail(answers)
    /\ LET a == Head(answers)
           mine == {f \in flights : f.op = a.op}
       IN IF mine = {} THEN UNCHANGED <<known, held, flights, awaited, odd>>
          ELSE LET f == CHOOSE f \in mine : TRUE
                   base == IF Mutation = "ComparesWithTheNumberHeld" THEN held ELSE f.named
               IN /\ flights' = flights \ mine
                  /\ awaited' = (awaited /\ flights' # {})
                  /\ IF ~a.ok THEN UNCHANGED <<known, held, odd>>
                     ELSE /\ known' = IF f.on THEN known \cup {f.who} ELSE known \ {f.who}
                          /\ held' = IF Mutation = "LowersTheNumber" THEN a.number
                                     ELSE Max(held, a.number)
                          /\ odd' = (odd \/ a.number <= base \/ a.number > held + Cardinality(flights))
    /\ UNCHANGED <<left, toPublish, line, issued, passed, store, blamed, lane, faults>>

---------------------------------------------------------------------------
\* The store: each command on what those before it have left, in one commit.
Receipt(op, ok, n) == [op |-> op, ok |-> ok, number |-> n]
Decided(s, op) == \E r \in s.receipts : r.op = op
Refuse(s, x, cause) ==
    [s EXCEPT !.receipts = @ \cup {Receipt(x.op, FALSE, 0)}, !.blamed = @ \/ ~cause]
Applied(s, x, first) ==
    LET judged == IF Mutation = "JudgedBeforeTheGroup" THEN first ELSE s.subs
        full == x.on /\ x.who \notin judged /\ Cardinality(judged) >= Places
        moved == IF Mutation \in {"OnlyThePresentNumber", "NamesTheNumberToCome"}
                 THEN x.named # s.number ELSE x.named > s.number
    IN IF x.who = 0 THEN [s EXCEPT !.lost = @ \/ x.named # s.number \/ x.to # s.subs]
       ELSE IF Decided(s, x.op) THEN s
       ELSE IF moved THEN Refuse(s, x, FALSE)
       ELSE IF full THEN Refuse(s, x, TRUE)
       ELSE [s EXCEPT !.subs = IF x.on THEN @ \cup {x.who} ELSE @ \ {x.who},
                      !.number = @ + 1,
                      !.receipts = @ \cup {Receipt(x.op, TRUE, s.number + 1)}]
RECURSIVE All(_, _, _)
All(s, xs, first) == IF xs = <<>> THEN s ELSE All(Applied(s, Head(xs), first), Tail(xs), first)

Now == [subs |-> subs, number |-> number, receipts |-> receipts, blamed |-> blamed, lost |-> lost]
Stores(s) == /\ subs' = s.subs /\ number' = s.number /\ receipts' = s.receipts
             /\ blamed' = s.blamed /\ lost' = s.lost
Of(s, op) == CHOOSE r \in s.receipts : r.op = op
RECURSIVE Replies(_, _)
Replies(s, xs) == IF xs = <<>> THEN <<>>
                  ELSE IF Head(xs).who = 0 THEN Replies(s, Tail(xs))
                  ELSE <<Of(s, Head(xs).op)>> \o Replies(s, Tail(xs))

\* The writer takes what it finds in the lane, or the first part of it.
Commit(k) ==
    LET s == All(Now, SubSeq(lane, 1, k), subs)
    IN /\ Stores(s) /\ lane' = SubSeq(lane, k + 1, Len(lane))
       /\ answers' = answers \o Replies(s, SubSeq(lane, 1, k))
       /\ UNCHANGED <<owner, faults>>
CommitOfUnknownOutcome(k) ==
    /\ faults > 0 /\ faults' = faults - 1
    /\ \/ Stores(All(Now, SubSeq(lane, 1, k), subs))
       \/ UNCHANGED <<store, blamed>>
    /\ lane' = SubSeq(lane, k + 1, Len(lane)) /\ UNCHANGED <<owner, answers>>
\* The receipt of a change is asked for when its answer is late: the command
\* was lost, or is still on its way.
Resolve(f) ==
    /\ ~\E a \in Range(answers) : a.op = f.op
    /\ IF f \in Range(lane) THEN faults > 0 /\ faults' = faults - 1 ELSE UNCHANGED faults
    /\ LET s == IF Decided(Now, f.op) THEN Now ELSE Refuse(Now, f, TRUE)
       IN Stores(s) /\ answers' = Append(answers, Of(s, f.op))
    /\ UNCHANGED <<owner, lane>>

Done == /\ \A c \in Clients : left[c] = 0
        /\ ~toPublish /\ line = <<>> /\ lane = <<>> /\ answers = <<>> /\ flights = {}
Next ==
    \/ \E c \in Clients : ChangeComes(c)
    \/ PublicationComes \/ HeadGoes \/ HeadIsTold \/ TakeAnswer
    \/ \E k \in 1..Len(lane) : Commit(k)
    \/ \E k \in 1..Len(lane) : CommitOfUnknownOutcome(k)
    \/ \E f \in flights : Resolve(f)
    \/ Done /\ UNCHANGED vars
Spec == Init /\ [][Next]_vars

---------------------------------------------------------------------------
TypeOK ==
    /\ left \in [Clients -> 0..Asks] /\ toPublish \in BOOLEAN /\ (awaited => flights # {})
    /\ known \subseteq Clients /\ subs \subseteq Clients
    /\ held \in Nat /\ held <= number /\ faults \in 0..Faults
    /\ Cardinality(flights) <= Together
    /\ \A f \in flights : f.who \in Clients /\ f.on \in BOOLEAN /\ f.op \in 1..issued
    /\ Range(line) \subseteq Clients \cup {0}
\* A change is refused because it is itself too much, or was never executed.
NobodyPaysForAnother == ~blamed
WithinThePlaces == Cardinality(subs) <= Places
\* A publication has the receivers that the store finds for it.
NoPublicationIsLost == ~lost
NoContradiction == ~odd
\* Nothing in flight: the owner knows what the store has.
TheyAgree == flights = {} => known = subs /\ held = number
NoChangePassesWhatWaits == ~passed
\* The answer of a change always finds room, in whatever order the answers come.
TheOwnerHasRoom == Cardinality(known) <= Room

---------------------------------------------------------------------------
\* Situations that must be reached.
Two(xs) == \E a, b \in xs : a.op # b.op /\ a.ok /\ b.ok
NoTwoInACommitWitness == ~(Len(answers) >= 2 /\ Two(Range(answers)) /\ lane = <<>>)
NoRefusalInAGroupWitness ==
    ~(\E i \in 1..Len(answers) : i > 1 /\ i < Len(answers) /\ answers[i - 1].ok
                                  /\ ~answers[i].ok /\ answers[i + 1].ok)
NoOlderAnswerWitness == ~(answers # <<>> /\ Head(answers).ok /\ Head(answers).number < held)
NoPublicationBeforeChangesWitness ==
    ~(Len(lane) >= 3 /\ lane[1].who = 0 /\ lane[2].who # 0 /\ lane[3].who # 0)
NoChangeWaitsForRoomWitness == ~(line # <<>> /\ Head(line) # 0 /\ awaited /\ Told(Head(line)))
NoPublicationWaitsWitness == ~(Len(line) >= 2 /\ line[1] = 0)
=============================================================================
