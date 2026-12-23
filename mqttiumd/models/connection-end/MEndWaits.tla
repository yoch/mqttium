----------------------------- MODULE MEndWaits -----------------------------
(***************************************************************************)
(* MEndWaits: an end of a connection waits for what its client sent before *)
(* it, as written in crates/mqttiumd/src/runtime.rs (`take_input_end`,     *)
(* `end_waits`, `input_end_turn`, `finish_close`, `EndWait::limit`,        *)
(* `note_deferred_pop_of`, `seal_inputs`).                                 *)
(*                                                                         *)
(*   - The packets that the core puts aside form one line for all the      *)
(*     connections (`Runtime::deferred_inputs`), served from its head. One *)
(*     that "goes" leaves it once the store answers; a "stuck" one waits   *)
(*     for ever, as for an exchange that another client never ends.        *)
(*   - Behind them, a connection holds packets that it has not given to    *)
(*     the core. A "never" one is a QoS 2 PUBLISH that waits for a place   *)
(*     of its window while each place waits for a PUBREL that did not come *)
(*     before the end.                                                     *)
(*   - The end of the client's input waits for both. Any other end waits   *)
(*     for the line only, and gives up what the connection holds.          *)
(*   - The wait has a limit, counted from the last progress: a packet of   *)
(*     the client was taken, or, for a connection that has one in the      *)
(*     line, the head of the line left it. At the limit the connection     *)
(*     gives up all that it still has, and ends.                           *)
(*   - An open connection whose own packet is the stuck head has the same  *)
(*     limit (`PeerCold::capacity_wait`) and is closed at it.              *)
(*                                                                         *)
(* A connection that is gone may come back with other packets: its open    *)
(* waits for the old one to be gone (`takeover_blocked_by`), so a takeover *)
(* completes when the end does. Time is a counter for each connection, and *)
(* a deadline is served before time goes on. A connection has one packet   *)
(* in the line here, eight in the program.                                 *)
(***************************************************************************)
EXTENDS Naturals, Sequences

CONSTANTS
    Conns,      \* the connections
    Limit,      \* the limit of a wait, in ticks
    Mutation    \* "none" or the name of a model mutation

Mutations == {"none", "DiscardAtClose", "AnyPacketIsProgress", "WindowWithoutLimit"}
ASSUME Limit \in Nat \ {0} /\ Mutation \in Mutations

Ends == {"input", "close"}
Kinds == {"go", "stuck", "never"}
Brought == {<<>>, <<"go">>, <<"stuck">>, <<"go", "go">>, <<"never">>, <<"never", "go">>}

VARIABLES
    line,       \* the packets put aside: <<connection, kind>>, oldest first
    held,       \* per connection: the packets it has not given to the core
    state,      \* per connection: "open", an end that waits, or "gone"
    age,        \* per connection: the ticks since the last progress
    discarded   \* a packet of the line was dropped before the limit

vars == <<line, held, state, age, discarded>>

InLine(c) == \E i \in 1..Len(line) : line[i][1] = c
HeadOf(c) == line # <<>> /\ Head(line)[1] = c
StuckHead(c) == HeadOf(c) /\ Head(line)[2] = "stuck"
Without(c) == SelectSeq(line, LAMBDA packet : packet[1] # c)
\* The ages once the line has become `left`: a packet of `own` was taken,
\* and `moved` says that the head left. The test
\* `a_message_taken_from_the_line_is_progress` holds the code to the first,
\* `the_line_goes_on_past_the_end_of_a_connection_that_never_gets_its_exchange`
\* to the second.
Ages(left, own, moved) ==
    [c \in Conns |->
        IF c = own \/ (moved /\ \E i \in 1..Len(left) : left[i][1] = c)
        THEN 0 ELSE age[c]]

\* The connections whose limit runs. WindowWithoutLimit leaves out one that
\* waits for a place of its window.
Waits(c) ==
    \/ /\ state[c] \in Ends
       /\ ~ /\ Mutation = "WindowWithoutLimit" /\ ~InLine(c)
            /\ held[c] # <<>> /\ Head(held[c]) = "never"
    \/ state[c] = "open" /\ StuckHead(c)

Init ==
    /\ line = <<>> /\ held \in [Conns -> Brought]
    /\ state = [c \in Conns |-> "open"] /\ age = [c \in Conns |-> 0]
    /\ discarded = FALSE

\* `packet_at`: the oldest packet a connection holds is given to the core,
\* which puts it aside. A connection that the broker closes reads no more.
Give(c) ==
    /\ state[c] \in {"open", "input"} /\ held[c] # <<>> /\ Head(held[c]) # "never"
    /\ ~InLine(c)
    /\ line' = Append(line, <<c, Head(held[c])>>)
    /\ held' = [held EXCEPT ![c] = Tail(@)]
    /\ age' = [age EXCEPT ![c] = 0]
    /\ UNCHANGED <<state, discarded>>

\* The head of the line is taken.
Take ==
    /\ line # <<>> /\ Head(line)[2] = "go"
    /\ line' = Tail(line)
    /\ age' = Ages(line', Head(line)[1], TRUE)
    /\ UNCHANGED <<held, state, discarded>>

End(c, how) ==
    /\ state[c] = "open"
    /\ state' = [state EXCEPT ![c] = how]
    /\ age' = [age EXCEPT ![c] = 0]
    /\ UNCHANGED <<line, held, discarded>>

\* The end has its turn: nothing that it waits for is before it.
\* DiscardAtClose does not look at the line.
Leave(c) ==
    /\ state[c] \in Ends
    /\ ~InLine(c) \/ Mutation = "DiscardAtClose"
    /\ state[c] = "input" => held[c] = <<>>
    /\ state' = [state EXCEPT ![c] = "gone"]
    /\ held' = [held EXCEPT ![c] = <<>>]
    /\ discarded' = (discarded \/ InLine(c))
    /\ line' = Without(c)
    /\ age' = Ages(line', c, HeadOf(c))

\* The limit is reached: what is left of the connection is given up.
\* AnyPacketIsProgress takes a packet that leaves from behind the head for
\* progress of the line.
GiveUp(c) ==
    /\ state[c] \in Ends /\ Waits(c) /\ age[c] = Limit
    /\ state' = [state EXCEPT ![c] = "gone"]
    /\ held' = [held EXCEPT ![c] = <<>>]
    /\ line' = Without(c)
    /\ age' = Ages(line', c, HeadOf(c) \/ (Mutation = "AnyPacketIsProgress" /\ InLine(c)))
    /\ UNCHANGED discarded

\* No PUBREL can come after the end: the publication is given up at once.
\* What follows it, if it is taken, is a publication at QoS 0.
GiveUpWindow(c) ==
    /\ state[c] = "input" /\ held[c] # <<>> /\ Head(held[c]) = "never"
    /\ Mutation # "WindowWithoutLimit"
    /\ held' = [held EXCEPT ![c] = Tail(@)]
    /\ UNCHANGED <<line, state, age, discarded>>

\* `input_capacity`: the wait it is closed for counts in the wait of its end.
CloseStuck(c) ==
    /\ state[c] = "open" /\ StuckHead(c) /\ age[c] = Limit
    /\ state' = [state EXCEPT ![c] = "close"]
    /\ UNCHANGED <<line, held, age, discarded>>

Return(c) ==
    /\ state[c] = "gone"
    /\ state' = [state EXCEPT ![c] = "open"]
    /\ held' \in {[held EXCEPT ![c] = brought] : brought \in Brought}
    /\ age' = [age EXCEPT ![c] = 0]
    /\ UNCHANGED <<line, discarded>>

Tick ==
    /\ \E c \in Conns : Waits(c)
    /\ \A c \in Conns : Waits(c) => age[c] < Limit
    /\ age' = [c \in Conns |-> IF Waits(c) THEN age[c] + 1 ELSE age[c]]
    /\ UNCHANGED <<line, held, state, discarded>>

Next ==
    \/ Take \/ Tick
    \/ \E c \in Conns :
          \/ Give(c) \/ Leave(c) \/ GiveUp(c) \/ GiveUpWindow(c) \/ CloseStuck(c)
          \/ Return(c) \/ \E how \in Ends : End(c, how)

Spec == Init /\ [][Next]_vars

FairSpec ==
    /\ Spec
    /\ WF_vars(Take) /\ WF_vars(Tick)
    /\ \A c \in Conns :
          /\ WF_vars(Give(c)) /\ WF_vars(Leave(c)) /\ WF_vars(GiveUp(c))
          /\ WF_vars(GiveUpWindow(c)) /\ WF_vars(CloseStuck(c))

(***************************************************************************)
(* Properties                                                              *)
(***************************************************************************)

TypeOK ==
    /\ \A i \in 1..Len(line) : line[i] \in Conns \X (Kinds \ {"never"})
    /\ Len(line) <= 3
    /\ held \in [Conns -> Brought \cup {<<"go">>, <<>>}]
    /\ state \in [Conns -> {"open", "gone"} \cup Ends]
    /\ age \in [Conns -> 0..Limit]
    /\ discarded \in BOOLEAN

\* A packet put aside is taken, or given up at the limit.
TakenOrGivenUp == ~discarded

\* Nothing of a connection that is gone stays.
GoneLeavesNothing ==
    \A c \in Conns : state[c] = "gone" => ~InLine(c) /\ held[c] = <<>>

\* An end that waits is taken, and with it the open of a successor. The test
\* `an_end_that_waits_goes_at_its_limit` holds the code to it, with a delivery
\* shard too.
EndTaken == \A c \in Conns : (state[c] \in Ends) ~> (state[c] = "gone")

\* A packet of the line leaves it, whatever is before it.
LineGoesOn == \A c \in Conns : InLine(c) ~> ~InLine(c)

\* Witnesses: an end waits behind the packet of another connection, and a
\* connection is gone with something given up behind a stuck head.
NoEndBehindAnotherWitness ==
    ~ \E c \in Conns : state[c] = "input" /\ InLine(c) /\ ~HeadOf(c)
NoLimitBehindAStuckHeadWitness ==
    ~ \E c, d \in Conns :
        c # d /\ state[c] \in Ends /\ InLine(c) /\ age[c] = Limit /\ StuckHead(d)
=============================================================================
