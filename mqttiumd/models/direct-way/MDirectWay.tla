--------------------------- MODULE MDirectWay ---------------------------
(***************************************************************************)
(* MDirectWay: a client that once had too much waiting goes back to the    *)
(* direct way while its publishers go on without a pause.                  *)
(*                                                                         *)
(* A message at QoS 1 goes to its client by one of two ways. The direct    *)
(* one: the command that stores it claims it, it stays in memory, and it   *)
(* leaves once the commit is known. The other: it is stored alone, read    *)
(* back in a page, claimed by a second command, then sent.                 *)
(*                                                                         *)
(* The messages that memory does not have are a gap. Those that come       *)
(* behind it are stored alone too, but memory keeps them, with one gap in  *)
(* front of them at most. When a page shows one of those kept, the gap is  *)
(* closed: they are claimed in their order, and then the next message goes *)
(* by the direct way.                                                      *)
(*                                                                         *)
(* One client, and one lane of commands, first in, first out.              *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Ids,       \* the names of the messages; one that is finished is used again
    Calm,      \* the most messages under way once the client keeps up
    Room,      \* the messages in memory
    Window,    \* the messages sent and not acknowledged
    Page,      \* the most messages in a page
    Faults,    \* how many publications the store refuses, answers "unknown", or removes
               \* before they are claimed
    Mutation   \* "none", "the-rule-of-today", or the name of a planted defect

ASSUME /\ Ids \subseteq Nat \ {0} /\ Calm \in 1..Cardinality(Ids) /\ Room >= 2 /\ Page >= 1
       /\ Window >= 1 /\ Faults \in Nat
       /\ Mutation \in {"none", "the-rule-of-today", "claims-behind-the-gap",
                        "the-gap-ends-with-the-page", "keeps-behind-two-gaps",
                        "a-row-read-goes-last", "a-row-kept-enters-twice",
                        "a-page-goes-past-those-kept", "an-empty-page-ends-the-gap",
                        "an-end-given-up-ends-the-gap", "a-page-brings-back",
                        "a-refused-row-stays", "kept-rows-hold-the-room",
                        "a-message-waits-for-the-claims", "claims-wait-for-the-window",
                        "room-is-given-before-it-is-needed",
                        "a-page-whose-end-is-over-is-the-last"}

VARIABLES
    queue,    \* the messages from admission to the end, in the order of admission
    at,       \* "free", "lane", "stored", "maybe" (stored) or "lost" (not stored), whose
              \* outcome the owner does not know
    lane,     \* the commands: [does, id], does: "store", "both", "claim"
    claimed,  \* the messages that are claimed in the store
    line,     \* the messages in memory, in the order in which the owner sends them
    step,     \* of those: "no", "asked", "ready", "sent", "acked"
    open,     \* the owner lacks some message: there is a gap
    kept,     \* the messages in memory behind the gap
    tail,     \* the owner lacks some message behind those kept too
    passed,   \* the messages at or before the cursor of the reads
    page,     \* the read under way: [at, end, most, ids, reached, left]; at: "no",
              \* "asked" or "read"; end: the first message kept, 0 if none is; reached:
              \* the store has met the end; left: there was no room for the first one
    direct,   \* the messages under way that were claimed with their admission
    calm,     \* the client keeps up from now on
    faults

owner == <<line, open, kept, tail>>
rest == <<calm, faults>>
vars == <<queue, at, lane, claimed, step, owner, passed, page, direct, rest>>

Range(seq) == {seq[k] : k \in 1..Len(seq)}
Only(seq, set) == SelectSeq(seq, LAMBDA c : c \in set)
Less(seq, set) == SelectSeq(seq, LAMBDA c : c \notin set)
Position(c) == CHOOSE k \in 1..Len(queue) : queue[k] = c
None == [at |-> "no", end |-> 0, most |-> 0, ids |-> <<>>, reached |-> FALSE,
         left |-> FALSE]
Given == {c \in Ids : step[c] \in {"sent", "acked"}}
\* A client below its limit may be read for, or get one message more. A page may
\* go past the limit.
Free == Len(line) < Room
Command(does, c) == [does |-> does, id |-> c]
\* What the owner lacks: known by the cursor of the reads (`MWorkCursorFrontier`).
Lacks(q, memory, read) == Range(q) \ (Range(memory) \cup read) # {}

Init ==
    /\ queue = <<>> /\ at = [c \in Ids |-> "free"] /\ lane = <<>> /\ claimed = {}
    /\ line = <<>> /\ step = [c \in Ids |-> "no"] /\ open = FALSE /\ kept = {} /\ tail = FALSE
    /\ passed = {} /\ page = None /\ direct = {} /\ calm = FALSE
    /\ faults = Faults

---------------------------------------------------------------------------
\* The claims that may be asked for: those of the messages in front of the gap.
Unasked == SelectSeq(line, LAMBDA c : c \notin kept /\ step[c] = "no")
Claims(seq) == [k \in 1..Len(seq) |-> Command("claim", seq[k])]
\* The claims wait for no answer, nor for the window: only the PUBLISH does.
Ahead == Cardinality({c \in Range(line) : step[c] \in {"asked", "ready", "sent"}})
InWindow(n) == Mutation = "claims-wait-for-the-window" => Ahead + n <= Window
AsksClaim ==
    /\ Unasked # <<>> /\ InWindow(1)
    /\ step' = [step EXCEPT ![Head(Unasked)] = "asked"]
    /\ lane' = Append(lane, Command("claim", Head(Unasked)))
    /\ UNCHANGED <<queue, at, claimed, owner, passed, page, direct, rest>>

\* A message is admitted. By the direct way, the claims left go before it.
MayGoDirect ==
    /\ Free /\ (open => Mutation = "claims-behind-the-gap") /\ InWindow(Len(Unasked))
    /\ Mutation = "a-message-waits-for-the-claims" =>
           Unasked = <<>> /\ \A c \in Range(line) : step[c] # "asked"
    /\ Mutation = "the-rule-of-today" =>
           page.at = "no" /\ Unasked = <<>> /\ \A k \in 1..Len(lane) : lane[k].does # "store"
GoesDirect(c) ==
    /\ MayGoDirect /\ line' = Append(line, c) /\ direct' = direct \cup {c}
    /\ step' = [d \in Ids |-> IF d = c \/ d \in Range(Unasked) THEN "asked" ELSE step[d]]
    /\ lane' = lane \o Claims(Unasked) \o <<Command("both", c)>>
    /\ UNCHANGED <<open, kept, tail>>
MayKeep == /\ Free /\ (tail => Mutation = "keeps-behind-two-gaps")
           /\ Mutation # "the-rule-of-today"
IsKept(c) ==
    /\ MayKeep /\ line' = Append(line, c) /\ kept' = IF open THEN kept \cup {c} ELSE kept
    /\ lane' = Append(lane, Command("store", c)) /\ UNCHANGED <<step, open, tail, direct>>
IsDropped(c) ==
    /\ open' = TRUE /\ tail' = (kept # {})
    /\ lane' = Append(lane, Command("store", c)) /\ UNCHANGED <<line, step, kept, direct>>
\* Until the client keeps up, any message may find no room, for any reason.
Admit ==
    /\ Len(queue) < (IF calm THEN Calm ELSE Cardinality(Ids))
    /\ LET names == {c \in Ids : at[c] = "free" /\ c \notin Range(line)
                                 /\ \A k \in 1..Len(lane) : lane[k].id # c}
       IN \E c \in names \ (Range(page.ids) \cup {page.end}) :
           /\ \A d \in names \ (Range(page.ids) \cup {page.end}) : c <= d
           /\ queue' = Append(queue, c) /\ at' = [at EXCEPT ![c] = "lane"]
           /\ \/ GoesDirect(c)
              \/ (calm => ~MayGoDirect) /\ IsKept(c)
              \/ (calm => ~MayGoDirect /\ ~MayKeep) /\ IsDropped(c)
    /\ UNCHANGED <<claimed, passed, page, rest>>
KeepsUp == /\ ~calm /\ calm' = TRUE
           /\ UNCHANGED <<queue, at, lane, claimed, step, owner, passed, page, direct, faults>>

---------------------------------------------------------------------------
\* The message c leaves the owner and the store.
Ends(c) ==
    LET q == Less(queue, {c})
        memory == IF Mutation = "a-refused-row-stays" /\ step[c] # "acked" THEN line
                  ELSE Less(line, {c})
        others == (kept \cap Range(memory)) \ {c}
    IN /\ queue' = q /\ at' = [at EXCEPT ![c] = "free"] /\ claimed' = claimed \ {c}
       /\ step' = [step EXCEPT ![c] = "no"] /\ passed' = passed \ {c} /\ direct' = direct \ {c}
       /\ line' = memory /\ kept' = others
       \* With none kept, what the owner lacks is one gap.
       /\ IF others = {} THEN tail' = FALSE /\ open' = Lacks(q, memory, passed)
          ELSE UNCHANGED <<tail, open>>

\* The store does the first command. It refuses to claim a message that it does
\* not have: this ends the message.
Commit ==
    /\ lane # <<>> /\ lane' = Tail(lane)
    /\ LET c == Head(lane).id
           does == Head(lane).does
           ready == IF does # "store" THEN [step EXCEPT ![c] = "ready"] ELSE step
           now == IF does # "store" THEN claimed \cup {c} ELSE claimed
       IN \/ /\ IF does = "claim" THEN at[c] \in {"stored", "maybe"} ELSE TRUE
             /\ at' = [at EXCEPT ![c] = "stored"] /\ step' = ready /\ claimed' = now
             /\ UNCHANGED <<queue, owner, passed, direct, faults>>
          \/ /\ does = "claim" /\ at[c] = "lost" /\ Ends(c) /\ UNCHANGED faults
          \/ /\ does = "claim" /\ at[c] = "free"
             /\ UNCHANGED <<queue, at, claimed, step, owner, passed, direct, faults>>
          \/ /\ does # "claim" /\ faults > 0 /\ faults' = faults - 1
             /\ \/ Ends(c)
                \/ /\ at' = [at EXCEPT ![c] = "maybe"] /\ claimed' = now
                   /\ UNCHANGED <<queue, step, owner, passed, direct>>
                \/ /\ at' = [at EXCEPT ![c] = "lost"]
                   /\ UNCHANGED <<queue, claimed, step, owner, passed, direct>>
    /\ UNCHANGED <<page, calm>>
\* An unknown outcome is known.
Settles(c) ==
    /\ \/ /\ at[c] = "maybe" /\ at' = [at EXCEPT ![c] = "stored"]
          /\ step' = IF c \in claimed /\ step[c] = "asked" THEN [step EXCEPT ![c] = "ready"]
                     ELSE step
          /\ UNCHANGED <<queue, claimed, owner, passed, direct>>
       \/ at[c] = "lost" /\ Ends(c)
    /\ UNCHANGED <<lane, page, rest>>

\* A stored message that nobody has claimed ends: its time is over, or a reload of the
\* access policy removes it. A read or its page may be under way.
Expires(c) ==
    /\ faults > 0 /\ faults' = faults - 1
    /\ at[c] = "stored" /\ c \notin claimed /\ Ends(c)
    /\ UNCHANGED <<lane, page, calm>>

---------------------------------------------------------------------------
\* The last message kept leaves the memory: it is then behind those kept.
Waiting == Only(line, kept)
LastOf(seq) == {c \in Range(seq) : c = seq[Len(seq)]}
Gives(set) == /\ line' = Less(line, set) /\ kept' = kept \ set
              /\ tail' = ((tail \/ set # {}) /\ kept \ set # {}) /\ UNCHANGED open
\* Another client needs the room.
GivesUp ==
    /\ ~calm /\ kept # {} /\ Gives(LastOf(Waiting))
    /\ UNCHANGED <<queue, at, lane, claimed, step, passed, page, direct, rest>>

\* A read goes on from the cursor, up to the first message kept. Without room it is
\* made all the same, for no byte at all.
Read ==
    /\ page.at = "no" /\ open /\ (Free \/ kept # {})
    /\ \E c \in Range(queue) \ passed : at[c] = "stored"
    /\ LET early == ~Free /\ Mutation = "room-is-given-before-it-is-needed"
           set == IF early THEN LastOf(Waiting) ELSE {}
       IN /\ Gives(set)
          /\ page' = [None EXCEPT !.at = "asked", !.most = IF Free \/ early THEN Page ELSE 0,
                                  !.end = IF kept \ set = {} THEN 0 ELSE Head(Waiting)]
    /\ UNCHANGED <<queue, at, lane, claimed, step, passed, direct, rest>>
\* The store shows what follows the cursor, those in memory too. It stops at the end,
\* if that message is stored by then.
StoreReads ==
    /\ page.at = "asked"
    /\ LET met == page.end # 0 /\ at[page.end] \in {"stored", "maybe"}
           last == IF met THEN Position(page.end) - 1 ELSE Len(queue)
           rows == SelectSeq(SubSeq(queue, 1, last),
                             LAMBDA c : at[c] \in {"stored", "maybe"} /\ c \notin passed)
           n == IF page.most < Len(rows) THEN page.most ELSE Len(rows)
       IN page' = [page EXCEPT !.at = "read", !.ids = SubSeq(rows, 1, n),
                               !.reached = (met /\ n = Len(rows)),
                               !.left = (n = 0 /\ rows # <<>>)]
    /\ UNCHANGED <<queue, at, lane, claimed, step, owner, passed, direct, rest>>

\* The gap is closed once the page has reached its end, if that one is still kept,
\* or shows a message kept since the read was asked. What it shows before that one
\* goes in front of those kept, and what it shows behind it goes behind them all:
\* nothing is kept behind a second gap, so they follow each other in the store. The
\* messages that ended since the read was asked for are left out. A page whose end is
\* over says nothing of what is behind that place.
PageComes ==
    /\ page.at = "read" /\ page' = None
    /\ IF page.left
       THEN /\ Gives(IF ~Free /\ kept # {} /\ Mutation # "kept-rows-hold-the-room"
                     THEN LastOf(Waiting) ELSE {})
            /\ UNCHANGED passed
       ELSE LET shown == IF Mutation = "a-page-brings-back" THEN page.ids
                         ELSE SelectSeq(page.ids, LAMBDA c : at[c] # "free")
                meets == {k \in 1..Len(shown) : shown[k] \in kept}
                first == IF meets = {} \/ Mutation = "a-page-goes-past-those-kept"
                         THEN Len(shown) + 1 ELSE CHOOSE k \in meets : \A l \in meets : k <= l
                closed == \/ meets # {} \/ Mutation = "the-gap-ends-with-the-page"
                          \/ page.reached /\ (page.end \in kept
                                              \/ Mutation = "an-end-given-up-ends-the-gap")
                          \/ /\ Mutation = "an-empty-page-ends-the-gap"
                             /\ page.end \in kept /\ Len(page.ids) < Page
                read == passed \cup Range(page.ids)
                front == Less(line, kept)
                before == Less(SubSeq(shown, 1, first - 1), Range(line))
                behind == Less(SubSeq(shown, first, Len(shown)), Range(line))
                memory == CASE Mutation = "a-row-read-goes-last" -> line \o before \o behind
                            [] Mutation = "a-row-kept-enters-twice" ->
                                  front \o Less(shown, Range(front)) \o Waiting
                            [] OTHER -> front \o before \o Waiting \o behind
            IN /\ passed' = {c \in read : at[c] # "free"} /\ line' = memory
               /\ kept' = IF closed THEN {} ELSE kept
               /\ tail' = (tail /\ ~closed)
               /\ open' = IF closed THEN tail /\ Lacks(queue, memory, read)
                          ELSE \/ kept # {}
                               \/ /\ Lacks(queue, memory, read)
                                  /\ Mutation = "a-page-whose-end-is-over-is-the-last" =>
                                         ~page.reached
    /\ UNCHANGED <<queue, at, lane, claimed, step, direct, rest>>

---------------------------------------------------------------------------
\* The owner sends the messages in the order of its line.
Send(c) ==
    /\ Less(line, Given) # <<>> /\ c = Head(Less(line, Given)) /\ step[c] = "ready"
    /\ Cardinality({d \in Ids : step[d] = "sent"}) < Window
    /\ step' = [step EXCEPT ![c] = "sent"]
    /\ UNCHANGED <<queue, at, lane, claimed, owner, passed, page, direct, rest>>
Acknowledged(c) ==
    /\ step[c] = "sent" /\ step' = [step EXCEPT ![c] = "acked"]
    /\ UNCHANGED <<queue, at, lane, claimed, owner, passed, page, direct, rest>>
Finish(c) ==
    /\ step[c] = "acked" /\ Ends(c)
    /\ UNCHANGED <<lane, page, rest>>

Next ==
    \/ Admit \/ KeepsUp \/ AsksClaim \/ Commit \/ GivesUp \/ Read \/ StoreReads \/ PageComes
    \/ \E c \in Ids : Settles(c) \/ Expires(c) \/ Send(c) \/ Acknowledged(c) \/ Finish(c)

\* Nothing is assumed of the publishers: they may go on for ever without a pause.
Spec == Init /\ [][Next]_vars
        /\ WF_vars(AsksClaim) /\ WF_vars(Commit) /\ WF_vars(Read)
        /\ WF_vars(StoreReads) /\ WF_vars(PageComes)
        /\ \A c \in Ids : /\ WF_vars(Settles(c)) /\ WF_vars(Send(c))
                          /\ WF_vars(Acknowledged(c)) /\ WF_vars(Finish(c))

---------------------------------------------------------------------------
TypeOK ==
    /\ Range(queue) = {c \in Ids : at[c] # "free"} /\ Len(queue) = Cardinality(Range(queue))
    /\ Cardinality(Range(line)) <= Room + Page
    /\ passed \cup claimed \cup direct \subseteq Range(queue) /\ kept \subseteq Range(line)
    /\ tail => open /\ kept # {}
    /\ kept # {} => open
\* The owner knows that it lacks something that the store has, or may have soon.
TheGapIsKnown == Lacks(SelectSeq(queue, LAMBDA c : at[c] # "lost"), line, passed) => open
\* The client gets the messages in the order of their admission.
InOrder == \A k, l \in 1..Len(queue) :
    k < l /\ queue[l] \in Given => queue[k] \in Given \/ at[queue[k]] = "lost"
\* In the store, no claimed message is behind one that is not. So after a crash,
\* or on another connection, the claimed ones may go first.
ClaimsComeFirst == \A k, l \in 1..Len(queue) :
    k < l /\ queue[l] \in claimed => queue[k] \in claimed \/ at[queue[k]] = "lost"
\* No message is in memory twice, nor after its end.
NothingTwice == Len(line) = Cardinality(Range(line)) /\ Range(line) \subseteq Range(queue)

\* Each message leaves, whatever comes behind it.
EveryMessageGoes == \A c \in Ids : (at[c] # "free") ~> (at[c] = "free")
\* Once the client keeps up, all its messages go by the direct way in the end.
ComesBack == <>[](calm => Range(queue) \subseteq direct)

---------------------------------------------------------------------------
\* Situations that must be reached.
NoGapOnBothSidesWitness == ~(tail /\ kept # {})
NoPageOfBothWitness == ~(Range(page.ids) \cap kept # {} /\ ~(Range(page.ids) \subseteq kept))
NoPageBeyondThoseKeptWitness ==
    ~(\E k \in 2..Len(page.ids) : page.ids[k] \notin Range(line) /\ page.ids[k - 1] \in kept)
NoEndDuringAReadWitness == ~(\E k \in 1..Len(page.ids) : at[page.ids[k]] = "free")
NoNothingBeforeTheEndWitness == ~(page.reached /\ page.most = 0)
NoEndGivenUpWitness == ~(page.reached /\ page.end \notin kept /\ kept # {})
NoLastOneKeptOverWitness ==
    ~(page.reached /\ at[page.end] = "free" /\ kept = {} /\ Lacks(queue, line, passed))
NoRoomGivenBackWitness == ~(page.left /\ ~Free /\ kept # {})
NoClaimBeforeTheOutcomeWitness ==
    ~(\E k, l \in 1..Len(lane) : k < l /\ lane[k].does = "store" /\ lane[l].id = lane[k].id)
NoClaimOfALostOneWitness ==
    ~(lane # <<>> /\ Head(lane).does = "claim" /\ at[Head(lane).id] = "lost")
NoFirstOneKeptLostWitness ==
    ~(Cardinality(kept) > 1 /\ at[Head(Only(line, kept))] = "lost")
\* A message goes by the direct way behind the claims of those that were kept.
NoWayBackWitness == ~(calm /\ Len(lane) >= 2 /\ lane[Len(lane)].does = "both"
                      /\ lane[Len(lane) - 1].does = "claim")
=============================================================================
