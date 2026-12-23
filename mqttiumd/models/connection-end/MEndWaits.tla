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
(*   - A "leave" one is the client's DISCONNECT, read in its turn. It is   *)
(*     an end of its own, with its own facts: no Will.                     *)
(*   - The end of the client's input waits for both. Any other end waits   *)
(*     for the line only, and gives up what the connection holds.          *)
(*   - The wait has a limit, counted from the last progress: a packet of   *)
(*     the client was taken, or, for a connection that has one in the      *)
(*     line, the head of the line left it. At the limit the connection     *)
(*     gives up the publications that it still has. A DISCONNECT behind    *)
(*     them is read, then the connection ends.                             *)
(*   - A connection is visited when something asks for it: its transport,  *)
(*     its packet that left the line, its deadline, or a visit that did    *)
(*     something. A visit that finds nothing to do asks for no other: it   *)
(*     is part of the step before it.                                      *)
(*   - An open connection whose own packet is the stuck head has the same  *)
(*     limit (`PeerCold::capacity_wait`) and is closed at it.              *)
(*                                                                         *)
(* A connection that is gone may come back with other packets: its open    *)
(* waits for the old one to be gone (`takeover_blocked_by`), so a takeover *)
(* completes when the end does. Time is a counter for each connection, and *)
(* a deadline is served before time goes on. A connection has one packet   *)
(* in the line here, eight in the program.                                 *)
(***************************************************************************)
EXTENDS Naturals, Sequences, TLC

CONSTANTS
    Conns,      \* the connections
    Limit,      \* the limit of a wait, in ticks
    Mutation    \* "none" or the name of a model mutation

Mutations == {"none", "DiscardAtClose", "AnyPacketIsProgress", "WindowWithoutLimit",
              "DisconnectLostAtTheLimit", "LimitWithoutVisit"}
ASSUME Limit \in Nat \ {0} /\ Mutation \in Mutations

Ends == {"input", "close"}
Brought == {<<>>, <<"go">>, <<"stuck">>, <<"go", "go">>, <<"never">>, <<"never", "go">>,
            <<"never", "leave">>, <<"go", "go", "leave">>}

VARIABLES
    line,       \* the packets put aside: <<connection, kind>>, oldest first
    held,       \* per connection: the packets it has not given to the core
    state,      \* per connection: "open", an end that waits, or "gone"
    age,        \* per connection: the ticks since the last progress
    over,       \* per connection: its end reached the limit
    asked,      \* per connection: something asked for its next visit
    lost        \* what was dropped: a "packet" of the line before the limit, a
                \* "disconnect" that was received

ConnSym == Permutations(Conns)
vars == <<line, held, state, age, over, asked, lost>>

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

Received(c) == {held[c][i] : i \in 1..Len(held[c])}
\* `give_up_waiting`: what is left of `sequence` at the limit.
Kept(sequence) == SelectSeq(sequence, LAMBDA kind : kind = "leave")

\* The connections whose limit runs. WindowWithoutLimit leaves out one that
\* waits for a place of its window.
Waits(c) ==
    \/ /\ state[c] \in Ends /\ ~over[c]
       /\ ~ /\ Mutation = "WindowWithoutLimit" /\ ~InLine(c)
            /\ held[c] # <<>> /\ Head(held[c]) = "never"
    \/ state[c] = "open" /\ StuckHead(c)

HoldsNext(c, kind) == held[c] # <<>> /\ Head(held[c]) = kind

\* What a visit of a connection can do.
CanGive(c) ==
    /\ state[c] \in {"open", "input"} /\ (HoldsNext(c, "go") \/ HoldsNext(c, "stuck"))
    /\ ~InLine(c)
CanRead(c) == state[c] \in {"open", "input"} /\ HoldsNext(c, "leave")
CanGiveUpWindow(c) ==
    state[c] = "input" /\ HoldsNext(c, "never") /\ Mutation # "WindowWithoutLimit"
CanLeave(c) ==
    /\ state[c] \in Ends
    /\ ~InLine(c) \/ over[c] \/ Mutation = "DiscardAtClose"
    /\ \/ state[c] = "close" \/ held[c] = <<>>
       \/ Mutation = "DisconnectLostAtTheLimit" /\ over[c]

Init ==
    /\ line = <<>> /\ held \in [Conns -> Brought]
    /\ state = [c \in Conns |-> "open"] /\ age = [c \in Conns |-> 0]
    /\ over = [c \in Conns |-> FALSE] /\ lost = {}
    /\ asked = [c \in Conns |-> CanGive(c) \/ CanRead(c)]

\* The next visit of `c` is asked for. It ends at once if it finds nothing to
\* do then.
Ask(c) ==
    asked' = [asked EXCEPT ![c] =
        (CanGive(c) \/ CanRead(c) \/ CanGiveUpWindow(c) \/ CanLeave(c))']

\* `packet_at`: the oldest packet a connection holds is given to the core,
\* which puts it aside. A connection that the broker closes reads no more.
Give(c) ==
    /\ asked[c] /\ CanGive(c)
    /\ line' = Append(line, <<c, Head(held[c])>>)
    /\ held' = [held EXCEPT ![c] = Tail(@)]
    /\ age' = [age EXCEPT ![c] = 0]
    /\ UNCHANGED <<state, over, lost>> /\ Ask(c)

\* The head of the line is taken. Its connection is visited after that
\* (`note_deferred_pop_of`).
Take ==
    /\ line # <<>> /\ Head(line)[2] = "go"
    /\ line' = Tail(line)
    /\ age' = Ages(line', Head(line)[1], TRUE)
    /\ UNCHANGED <<held, state, over, lost>>
    /\ \E c \in Conns : c = Head(line)[1] /\ Ask(c)

End(c, how) ==
    /\ state[c] = "open"
    /\ state' = [state EXCEPT ![c] = how]
    /\ age' = [age EXCEPT ![c] = 0]
    /\ UNCHANGED <<line, held, over, lost>> /\ Ask(c)

\* The DISCONNECT is read: an end that waits for the line only.
Read(c) ==
    /\ asked[c] /\ CanRead(c)
    /\ state' = [state EXCEPT ![c] = "close"]
    /\ held' = [held EXCEPT ![c] = <<>>]
    /\ age' = [age EXCEPT ![c] = 0]
    /\ UNCHANGED <<line, over, lost>> /\ Ask(c)

\* The end has its turn: nothing that it waits for is before it, or its limit
\* was reached. DiscardAtClose does not look at the line. AnyPacketIsProgress
\* takes a packet that leaves from behind the head for progress of the line.
Leave(c) ==
    /\ asked[c] /\ CanLeave(c)
    /\ state' = [state EXCEPT ![c] = "gone"]
    /\ held' = [held EXCEPT ![c] = <<>>]
    /\ lost' = lost \cup (IF InLine(c) /\ ~over[c] THEN {"packet"} ELSE {})
                    \cup (IF state[c] = "input" /\ "leave" \in Received(c)
                          THEN {"disconnect"} ELSE {})
    /\ line' = Without(c)
    /\ age' = Ages(line', c, HeadOf(c) \/ (Mutation = "AnyPacketIsProgress" /\ InLine(c)))
    /\ over' = [over EXCEPT ![c] = FALSE]
    /\ asked' = [asked EXCEPT ![c] = FALSE]

\* The deadline of the wait: the limit is reached. The publications that the
\* connection holds are given up, and it asks for its next visit, which reads
\* its DISCONNECT, if it holds one, or takes its end.
\* DisconnectLostAtTheLimit takes the end without it. LimitWithoutVisit asks
\* for no visit, and the connection has no deadline left.
GiveUp(c) ==
    /\ state[c] \in Ends /\ Waits(c) /\ age[c] = Limit
    /\ over' = [over EXCEPT ![c] = TRUE]
    /\ held' = [held EXCEPT ![c] = Kept(@)]
    /\ UNCHANGED <<line, state, age, lost>>
    /\ IF Mutation = "LimitWithoutVisit" THEN asked' = [asked EXCEPT ![c] = FALSE] ELSE Ask(c)

\* No PUBREL can come after the end: the publication is given up at once.
\* What follows it, if it is taken, is a publication at QoS 0.
GiveUpWindow(c) ==
    /\ asked[c] /\ CanGiveUpWindow(c)
    /\ held' = [held EXCEPT ![c] = Tail(@)]
    /\ UNCHANGED <<line, state, age, over, lost>> /\ Ask(c)

\* `input_capacity`: the wait it is closed for counts in the wait of its end.
CloseStuck(c) ==
    /\ state[c] = "open" /\ StuckHead(c) /\ age[c] = Limit
    /\ state' = [state EXCEPT ![c] = "close"]
    /\ UNCHANGED <<line, held, age, over, lost>> /\ Ask(c)

Return(c) ==
    /\ state[c] = "gone"
    /\ state' = [state EXCEPT ![c] = "open"]
    /\ held' \in {[held EXCEPT ![c] = brought] : brought \in Brought}
    /\ age' = [age EXCEPT ![c] = 0]
    /\ UNCHANGED <<line, over, lost>> /\ Ask(c)

Tick ==
    /\ \E c \in Conns : Waits(c)
    /\ \A c \in Conns : Waits(c) => age[c] < Limit
    /\ age' = [c \in Conns |-> IF Waits(c) THEN age[c] + 1 ELSE age[c]]
    /\ UNCHANGED <<line, held, state, over, asked, lost>>

Next ==
    \/ Take \/ Tick
    \/ \E c \in Conns :
          \/ Give(c) \/ Read(c) \/ Leave(c) \/ GiveUp(c) \/ GiveUpWindow(c)
          \/ CloseStuck(c) \/ Return(c) \/ \E how \in Ends : End(c, how)

Spec == Init /\ [][Next]_vars

FairSpec ==
    /\ Spec
    /\ WF_vars(Take) /\ WF_vars(Tick)
    /\ \A c \in Conns :
          /\ WF_vars(Give(c)) /\ WF_vars(Read(c)) /\ WF_vars(Leave(c))
          /\ WF_vars(GiveUp(c)) /\ WF_vars(GiveUpWindow(c)) /\ WF_vars(CloseStuck(c))

(***************************************************************************)
(* Properties                                                              *)
(***************************************************************************)

TypeOK ==
    /\ \A i \in 1..Len(line) : line[i] \in Conns \X {"go", "stuck"}
    /\ Len(line) <= 3
    /\ held \in [Conns -> Brought \cup {<<"leave">>, <<"go", "leave">>}]
    /\ state \in [Conns -> {"open", "gone"} \cup Ends]
    /\ age \in [Conns -> 0..Limit]
    /\ over \in [Conns -> BOOLEAN] /\ asked \in [Conns -> BOOLEAN]
    /\ lost \subseteq {"packet", "disconnect"}

\* A packet put aside is taken, or given up at the limit.
TakenOrGivenUp == "packet" \notin lost

\* A DISCONNECT that was received decides the end: it is not lost with the
\* publications given up before it. The test
\* `a_disconnect_behind_what_is_given_up_is_read` holds the code to it.
DisconnectRead == "disconnect" \notin lost

\* Nothing of a connection that is gone stays.
GoneLeavesNothing ==
    \A c \in Conns : state[c] = "gone" => ~InLine(c) /\ held[c] = <<>>

\* An end that waits is taken, and with it the open of a successor. The test
\* `an_end_that_waits_goes_at_its_limit` holds the code to it, with a delivery
\* shard too, and `the_limit_of_an_end_asks_for_the_next_visit` to the visit
\* after the limit.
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
NoDisconnectAfterTheLimitWitness ==
    ~ \E c \in Conns : state[c] = "input" /\ over[c] /\ held[c] = <<"leave">>
=============================================================================
