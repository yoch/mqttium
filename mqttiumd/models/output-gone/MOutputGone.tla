---------------------------- MODULE MOutputGone ----------------------------
(***************************************************************************)
(* What the core learns of the messages at QoS 0 that have left. Nobody    *)
(* reports them. The I/O thread of a connection writes how many have gone, *)
(* with their bytes, in one variable. The core reads it when a message has *)
(* to wait for this client. The memory that the messages take is in        *)
(* another one, which goes down where a content is freed.                  *)
(*                                                                         *)
(* If a message has to wait for its client, the core writes on the         *)
(* connection the point at which it wants to be told, then reads how far   *)
(* the output has gone. The I/O thread writes how far it has gone, then    *)
(* reads the point. Whoever takes the point back answers it. If many wait, *)
(* the core asks for a nearer point, over the one that it had written.     *)
(*                                                                         *)
(* A message that is lost in the output has a report, for its record. The  *)
(* reports go through a lane, and the end of a connection loses none.      *)
(*                                                                         *)
(* One core, and one I/O thread for each client. The core sleeps when it   *)
(* has nothing to do, and its sleep has no end of its own. That it wakes   *)
(* once a client is in the list is in MWake and MReactorWake.              *)
(***************************************************************************)
EXTENDS Naturals, Integers, Sequences, FiniteSets

CONSTANTS
    Clients,
    Messages,    \* how many come in all
    Sizes,       \* the bytes that a message may have
    Count,       \* a client has less than this many being written, to get one more
    Bytes,       \* and less than this many bytes
    Pressed,     \* if this many wait, the core asks for the first place
    Keeps,       \* no more than this many wait for a client: the oldest leaves
    Memory,      \* the bytes that the messages may take
    Others,      \* frames of another kind, which the lane does not count
    Ending,      \* the clients whose connection may end. Their losses are followed
    Reports,     \* the reports that the lane of a connection takes while it lives
    Mutation

Mutations == {
    "none",
    "the-output-is-not-read-again",
    "the-point-is-read-too-early",
    "a-newer-point-is-answered",
    "a-point-beyond-the-last-message",
    "many-that-wait-ask-for-half",
    "nobody-asks-for-a-nearer-point",
    "another-frame-is-counted",
    "an-expired-frame-is-not-counted",
    "counted-until-the-core-looks",
    "each-copy-gives-room-back",
    "a-close-trusts-what-has-gone"}

ASSUME /\ Messages \in Nat /\ Sizes \subseteq Nat \ {0} /\ Count \in Nat \ {0}
       /\ Bytes \in Nat \ {0} /\ Memory \in Nat /\ Others \in Nat
       /\ Pressed \in 2..Keeps /\ Ending \subseteq Clients /\ Reports \in Nat \ {0}
       /\ Mutation \in Mutations

Ids == 1..Messages
None == [n |-> 0, b |-> 0]
Told == [n |-> 0, b |-> -1]     \* in the place of a point: the output has got there

VARIABLES
    size,        \* per message: its bytes, 0 before it comes and once it is freed
    born,        \* how many have come
    parked,      \* per client: the messages that wait in the core
    line,        \* per client: the frames given to its connection, 0 for one of another kind
    gave,        \* per client: messages and bytes that the core has given
    known,       \* per client: how far its output had gone when the core last read it
    asked,       \* per client: the point that the core waits for, None if it waits for none
    press,       \* the clients for which the core has to ask for a nearer point
    gone,        \* per client: those that have left, written by the I/O thread
    point,       \* per client: where the core wants to be told, or Told, or None
    taken,       \* the bytes of the messages in memory
    owed,        \* per client: a mutant only, bytes freed that are still counted
    io, frame, seen,          \* per client: the step of its I/O thread, and what it holds
    last,        \* per client: the I/O thread has begun its last turn, and takes no frame
    held, lane,  \* per client: the reports that wait in the I/O thread, and in the lane
    untold,      \* per client, history: the messages lost in its output without a record yet
    phase,       \* per client: its connection for the core, "open", "closing" or "removed"
    list,        \* what the core has to look at
    core, cur, g,             \* the step of the core, its client, what it has read
    others

ioVars == <<line, gone, io, frame, seen>>
endVars == <<last, held, lane, untold, phase>>
laneVars == <<parked, gave, known, asked, press>>
vars == <<size, born, ioVars, endVars, laneVars, point, taken, owed, list, core, cur, g, others>>

Range(q) == {q[i] : i \in 1..Len(q)}
Live(q) == Range(q) \ {0}
RECURSIVE Sum(_, _)
Sum(f, S) == IF S = {} THEN 0 ELSE LET x == CHOOSE y \in S : TRUE IN f[x] + Sum(f, S \ {x})
Half(x) == (x + 1) \div 2
Less(x, y) == IF x > y THEN x - y ELSE 0
Plus(p, bytes) == [n |-> p.n + 1, b |-> p.b + bytes]
Passed(p, where) == p.n >= where.n /\ p.b >= where.b
IsPoint(p) == p \notin {None, Told}

\* The messages that each client still holds, in the core or in its output.
Copies(c, q, l) == Live(q[c]) \cup Live(l[c]) \cup ({frame[c]} \ {0})
HeldByOthers(id, c) == \E d \in Clients \ {c} : id \in Copies(d, parked, line)

\* What nobody holds any more, with `q' that waits and `l' in the outputs, is freed.
NobodyHolds(q, l) ==
    {id \in Ids : size[id] > 0 /\ \A c \in Clients : id \notin Copies(c, q, l)}
Frees(q, l) ==
    LET freed == NobodyHolds(q, l)
    IN /\ taken' = taken - Sum(size, freed)
       /\ size' = [id \in Ids |-> IF id \in freed THEN 0 ELSE size[id]]

Init ==
    /\ size = [i \in Ids |-> 0] /\ born = 0
    /\ parked = [c \in Clients |-> <<>>] /\ line = parked
    /\ gave = [c \in Clients |-> None] /\ gone = gave /\ point = gave /\ asked = gave
    /\ known = gave /\ seen = gave /\ press = {}
    /\ taken = 0 /\ owed = [c \in Clients |-> 0]
    /\ io = [c \in Clients |-> "turn"] /\ frame = owed
    /\ last = [c \in Clients |-> FALSE] /\ held = owed /\ lane = owed /\ untold = owed
    /\ phase = [c \in Clients |-> "open"]
    /\ list = {} /\ core = "turn" /\ cur = 0 /\ g = None
    /\ others = Others

(***************************************************************************)
(* The I/O thread of a client.                                             *)
(***************************************************************************)

\* The first frame leaves the output: its last byte is written, or it expired before its first. That
\* one is lost: its report goes in the lane, or waits here if the lane is full. Nothing else is
\* written meanwhile.
Leaves(c, written) ==
    /\ io[c] = "turn" /\ line[c] # <<>> /\ held[c] = 0 /\ (Head(line[c]) = 0 => written)
    /\ line' = [line EXCEPT ![c] = Tail(@)] /\ frame' = [frame EXCEPT ![c] = Head(line[c])]
    /\ LET counts == \/ Head(line[c]) # 0
                     \/ Mutation = "another-frame-is-counted"
           tells == counts /\ (written \/ Mutation # "an-expired-frame-is-not-counted")
           next == IF tells THEN "tell" ELSE IF Head(line[c]) # 0 THEN "free" ELSE "turn"
           early == IF Mutation = "the-point-is-read-too-early" THEN point[c] ELSE None
           lost == IF ~written /\ c \in Ending THEN 1 ELSE 0
           fits == IF lane[c] < Reports THEN lost ELSE 0
       IN /\ io' = [io EXCEPT ![c] = next] /\ seen' = [seen EXCEPT ![c] = early]
          /\ untold' = [untold EXCEPT ![c] = @ + lost]
          /\ lane' = [lane EXCEPT ![c] = @ + fits] /\ held' = [held EXCEPT ![c] = lost - fits]
    /\ UNCHANGED <<size, born, gone, laneVars, point, taken, owed, last, phase, list, core, cur, g,
                   others>>
Writes(c) == Leaves(c, TRUE)
Expires(c) == Leaves(c, FALSE)

\* The report that waited goes in the lane.
Reported(c) ==
    /\ io[c] = "turn" /\ held[c] > 0 /\ lane[c] < Reports
    /\ held' = [held EXCEPT ![c] = 0] /\ lane' = [lane EXCEPT ![c] = @ + held[c]]
    /\ UNCHANGED <<size, born, ioVars, laneVars, point, taken, owed, last, untold, phase, list,
                   core, cur, g, others>>

\* It writes how far the output has gone, the number and the bytes at once. At the end of the
\* connection that is all that it was given.
Tells(c) ==
    /\ io[c] = "tell" /\ io' = [io EXCEPT ![c] = "point"]
    /\ LET bytes == IF frame[c] = 0 THEN 1 ELSE size[frame[c]]
       IN gone' = [gone EXCEPT ![c] = IF last[c] THEN gave[c] ELSE Plus(@, bytes)]
    /\ UNCHANGED <<size, born, line, frame, seen, endVars, laneVars, point, taken, owed, list, core,
                   cur, g, others>>

After(c) == IF last[c] THEN "reports" ELSE IF frame[c] = 0 THEN "turn" ELSE "free"
ReadsThePoint(c) ==
    /\ io[c] = "point"
    /\ LET p == IF Mutation = "the-point-is-read-too-early" THEN seen[c] ELSE point[c]
           passed == IsPoint(p) /\ Passed(gone[c], p)
       IN /\ seen' = [seen EXCEPT ![c] = IF passed THEN p ELSE None]
          /\ io' = [io EXCEPT ![c] = IF passed THEN "take" ELSE After(c)]
    /\ UNCHANGED <<size, born, line, gone, frame, endVars, laneVars, point, taken, owed, list, core,
                   cur, g, others>>

\* It answers the point that it has read, if it is still that one, and lists its client.
TakesThePoint(c) ==
    /\ io[c] = "take" /\ io' = [io EXCEPT ![c] = After(c)] /\ seen' = [seen EXCEPT ![c] = None]
    /\ IF point[c] = seen[c] \/ Mutation = "a-newer-point-is-answered"
       THEN point' = [point EXCEPT ![c] = Told] /\ list' = list \cup {c}
       ELSE UNCHANGED <<point, list>>
    /\ UNCHANGED <<size, born, line, gone, frame, endVars, laneVars, taken, owed, core, cur, g,
                   others>>

\* The frame goes. The last share of a content frees it, and gives its bytes back in that act.
Goes(c) ==
    /\ io[c] = "free" /\ io' = [io EXCEPT ![c] = "turn"]
    /\ LET alone == ~HeldByOthers(frame[c], c)
           back == IF alone \/ Mutation = "each-copy-gives-room-back" THEN size[frame[c]] ELSE 0
           late == Mutation = "counted-until-the-core-looks"
       IN /\ taken' = IF late THEN taken ELSE taken - back
          /\ owed' = [owed EXCEPT ![c] = IF late THEN @ + back ELSE @]
          /\ size' = IF alone THEN [size EXCEPT ![frame[c]] = 0] ELSE size
    /\ frame' = [frame EXCEPT ![c] = 0]
    /\ UNCHANGED <<born, line, gone, seen, endVars, laneVars, point, list, core, cur, g, others>>

\* The connection ends, for the core or for the client. The last turn takes no frame, and those that
\* are left are lost: it gives their memory back, says that all has gone, and only then puts the
\* reports in the lane, whatever room there is.
Stops(c) ==
    /\ io[c] = "turn" /\ c \in Ending
    /\ last' = [last EXCEPT ![c] = TRUE] /\ line' = [line EXCEPT ![c] = <<>>]
    /\ Frees(parked, [line EXCEPT ![c] = <<>>])
    /\ LET lost == Cardinality(Live(line[c]))
       IN /\ untold' = [untold EXCEPT ![c] = @ + lost] /\ held' = [held EXCEPT ![c] = @ + lost]
          /\ io' = [io EXCEPT ![c] = IF lost = 0 THEN "reports" ELSE "tell"]
    /\ UNCHANGED <<born, gone, frame, seen, lane, phase, laneVars, point, owed, list, core, cur, g,
                   others>>
LastReports(c) ==
    /\ io[c] = "reports" /\ io' = [io EXCEPT ![c] = "finish"]
    /\ held' = [held EXCEPT ![c] = 0]
    /\ lane' = [lane EXCEPT ![c] = IF phase[c] = "removed" THEN @ ELSE @ + held[c]]
    /\ UNCHANGED <<size, born, line, gone, frame, seen, laneVars, point, taken, owed, last, untold,
                   phase, list, core, cur, g, others>>
Finishes(c) ==
    /\ io[c] = "finish" /\ io' = [io EXCEPT ![c] = "over"]
    /\ list' = IF phase[c] = "removed" THEN list ELSE list \cup {c}
    /\ UNCHANGED <<size, born, line, gone, frame, seen, endVars, laneVars, point, taken, owed, core,
                   cur, g, others>>

(***************************************************************************)
(* The core.                                                               *)
(***************************************************************************)

\* It has done all that its last step asks for.
AtTurn == core = "turn" /\ press = {}

\* A message comes for some clients. It is lost if the memory has no room for it. If too many wait
\* for a client, its oldest leaves. A client that waits for its output is not looked at, but it may
\* have to ask for a nearer point.
Comes(to, z) ==
    /\ AtTurn /\ born < Messages /\ to # {} /\ born' = born + 1
    /\ \A c \in to : phase[c] # "removed"
    /\ IF taken + z <= Memory
       THEN LET left(c) == IF Len(parked[c]) = Keeps THEN Tail(parked[c]) ELSE parked[c]
                q == [c \in Clients |-> IF c \in to THEN Append(left(c), born + 1) ELSE parked[c]]
                freed == NobodyHolds(q, line)
            IN /\ taken' = taken + z - Sum(size, freed) /\ parked' = q
               /\ size' = [id \in Ids |-> IF id = born + 1 THEN z
                                          ELSE IF id \in freed THEN 0 ELSE size[id]]
               /\ list' = list \cup {c \in to : asked[c] = None}
               /\ press' = {c \in to : asked[c] # None /\ Len(parked[c]) + 1 = Pressed
                                        /\ Mutation # "nobody-asks-for-a-nearer-point"}
       ELSE UNCHANGED <<taken, size, parked, list, press>>
    /\ UNCHANGED <<ioVars, endVars, gave, known, asked, point, owed, core, cur, g, others>>

\* A frame of another kind: an acknowledgement, a message at QoS 1, a stored message.
Another(c) ==
    /\ AtTurn /\ others > 0 /\ ~last[c] /\ others' = others - 1
    /\ line' = [line EXCEPT ![c] = Append(@, 0)]
    /\ UNCHANGED <<size, born, gone, io, frame, seen, endVars, laneVars, point, taken, owed, list,
                   core, cur, g>>

\* It looks at a client of the list. If its output has got to the point, it reads how far that is.
Looks(c) ==
    /\ AtTurn /\ c \in list /\ list' = list \ {c}
    /\ taken' = taken - owed[c] /\ owed' = [owed EXCEPT ![c] = 0]
    /\ IF io[c] = "over"
       THEN /\ core' = "collect" /\ cur' = c /\ phase' = [phase EXCEPT ![c] = "closing"]
            /\ UNCHANGED <<known, asked, point>>
       ELSE LET told == point[c] = Told
                serves == told \/ asked[c] = None
            IN /\ point' = [point EXCEPT ![c] = IF told THEN None ELSE @]
               /\ known' = [known EXCEPT ![c] = IF told THEN gone[c] ELSE @]
               /\ asked' = [asked EXCEPT ![c] = IF told THEN None ELSE @]
               /\ core' = IF serves THEN "give" ELSE "turn"
               /\ cur' = IF serves THEN c ELSE 0
               /\ UNCHANGED phase
    /\ UNCHANGED <<size, born, ioVars, last, held, lane, untold, parked, gave, press, g, others>>

\* It gives what fits. An output that has ended takes nothing: what waits is lost, and the core
\* writes the record itself.
RECURSIVE Give(_, _, _)
Give(q, l, sum) ==
    IF q = <<>> \/ sum.n - known[cur].n >= Count \/ sum.b - known[cur].b >= Bytes
    THEN [q |-> q, l |-> l, sum |-> sum]
    ELSE Give(Tail(q), Append(l, Head(q)), Plus(sum, size[Head(q)]))
Gives ==
    /\ core = "give"
    /\ LET now == IF last[cur] THEN [q |-> <<>>, l |-> line[cur], sum |-> gave[cur]]
                  ELSE Give(parked[cur], line[cur], gave[cur])
       IN /\ parked' = [parked EXCEPT ![cur] = now.q] /\ line' = [line EXCEPT ![cur] = now.l]
          /\ gave' = [gave EXCEPT ![cur] = now.sum]
          /\ IF last[cur] THEN Frees(parked', line) ELSE UNCHANGED <<taken, size>>
          /\ core' = IF now.q = <<>> THEN "turn" ELSE "ask"
          /\ cur' = IF now.q = <<>> THEN 0 ELSE cur
    /\ UNCHANGED <<born, gone, io, frame, seen, endVars, known, asked, press, point, owed, list, g,
                   others>>

\* The point: once half of what is being written has left, in messages and in bytes. If many wait,
\* it is where the window has its first place.
InTheWindow(c) == [n |-> gave[c].n - known[c].n, b |-> gave[c].b - known[c].b]
HalfWay(c) ==
    LET n == IF Mutation = "a-point-beyond-the-last-message" THEN Count ELSE InTheWindow(c).n
    IN [n |-> known[c].n + Half(n), b |-> known[c].b + Half(InTheWindow(c).b)]
FirstPlace(c) ==
    [n |-> known[c].n + Less(InTheWindow(c).n, Count - 1),
     b |-> known[c].b + Less(InTheWindow(c).b, Bytes - 1)]
WaitsFor(c, p) ==
    /\ point' = [point EXCEPT ![c] = p] /\ asked' = [asked EXCEPT ![c] = p]
    /\ core' = IF Mutation = "the-output-is-not-read-again" THEN "turn" ELSE "again"
    /\ cur' = IF Mutation = "the-output-is-not-read-again" THEN 0 ELSE c
    /\ UNCHANGED <<size, born, ioVars, endVars, parked, gave, known, taken, owed, list, g, others>>
Asks ==
    /\ core = "ask" /\ UNCHANGED press
    /\ WaitsFor(cur, IF Len(parked[cur]) < Pressed \/ Mutation = "many-that-wait-ask-for-half"
                     THEN HalfWay(cur) ELSE FirstPlace(cur))

\* One more waits, and that makes many: the core asks for the first place, whatever it has asked for
\* and whether it was told.
Presses(c) ==
    /\ core = "turn" /\ c \in press /\ press' = press \ {c}
    /\ WaitsFor(c, FirstPlace(c))

\* It reads how far the output has gone. If that is past the point, it takes the point back. If the
\* I/O thread was faster, that one has listed the client.
ReadsAgain ==
    /\ core = "again"
    /\ IF Passed(gone[cur], asked[cur]) THEN core' = "takes" /\ g' = gone[cur] /\ UNCHANGED cur
       ELSE core' = "turn" /\ cur' = 0 /\ UNCHANGED g
    /\ UNCHANGED <<size, born, ioVars, endVars, laneVars, point, taken, owed, list, others>>
TakesBack ==
    /\ core = "takes" /\ g' = None
    /\ IF point[cur] = asked[cur]
       THEN /\ point' = [point EXCEPT ![cur] = None] /\ asked' = [asked EXCEPT ![cur] = None]
            /\ known' = [known EXCEPT ![cur] = g] /\ core' = "give" /\ UNCHANGED cur
       ELSE core' = "turn" /\ cur' = 0 /\ UNCHANGED <<point, asked, known>>
    /\ UNCHANGED <<size, born, ioVars, endVars, parked, gave, press, taken, owed, list, others>>

\* A message that waits is dropped: it expired. Its content may be freed here.
Drops(c) ==
    /\ AtTurn /\ parked[c] # <<>>
    /\ parked' = [parked EXCEPT ![c] = Tail(@)] /\ Frees(parked', line)
    /\ UNCHANGED <<born, ioVars, endVars, gave, known, asked, press, point, owed, list, core, cur,
                   g, others>>

\* It reads the reports of the lane, and writes a record for each.
Collects(c) ==
    /\ AtTurn /\ lane[c] > 0
    /\ lane' = [lane EXCEPT ![c] = 0] /\ untold' = [untold EXCEPT ![c] = @ - lane[c]]
    /\ UNCHANGED <<size, born, ioVars, last, held, phase, laneVars, point, taken, owed, list, core,
                   cur, g, others>>

(***************************************************************************)
(* The core closes a connection: because it wants to, or since the I/O     *)
(* thread is over (`Looks'). It stops the I/O thread, reads the lane, then *)
(* looks whether that thread is over. If it is, nothing more comes: it     *)
(* reads the lane once more, and removes the connection. If not, it comes  *)
(* back when it is. It does not wait for a connection that was given no    *)
(* message.                                                                *)
(***************************************************************************)
Closes(c) ==
    /\ AtTurn /\ c \in Ending /\ phase[c] = "open"
    /\ phase' = [phase EXCEPT ![c] = "closing"] /\ core' = "collect" /\ cur' = c
    /\ UNCHANGED <<size, born, ioVars, last, held, lane, untold, laneVars, point, taken, owed, list,
                   g, others>>
CollectsAll ==
    /\ core \in {"collect", "last"} /\ core' = IF core = "last" THEN "remove" ELSE "check"
    /\ lane' = [lane EXCEPT ![cur] = 0] /\ untold' = [untold EXCEPT ![cur] = @ - lane[cur]]
    /\ UNCHANGED <<size, born, ioVars, last, held, phase, laneVars, point, taken, owed, list, cur,
                   g, others>>
Checks ==
    /\ core = "check"
    /\ LET nothing == \/ gave[cur].n = 0
                      \/ Mutation = "a-close-trusts-what-has-gone" /\ gone[cur] = gave[cur]
       IN /\ core' = IF io[cur] = "over" THEN "last" ELSE IF nothing THEN "remove" ELSE "turn"
          /\ cur' = IF io[cur] = "over" \/ nothing THEN cur ELSE 0
    /\ UNCHANGED <<size, born, ioVars, endVars, laneVars, point, taken, owed, list, g, others>>
Removes ==
    /\ core = "remove" /\ core' = "turn" /\ cur' = 0
    /\ phase' = [phase EXCEPT ![cur] = "removed"] /\ list' = list \ {cur}
    /\ parked' = [parked EXCEPT ![cur] = <<>>] /\ Frees(parked', line)
    /\ asked' = [asked EXCEPT ![cur] = None] /\ point' = [point EXCEPT ![cur] = None]
    /\ UNCHANGED <<born, ioVars, last, held, lane, untold, gave, known, press, owed, g, others>>

Idle == AtTurn /\ list = {} /\ \A c \in Clients : lane[c] = 0
Done ==
    /\ Idle /\ \A c \in Clients : line[c] = <<>> /\ held[c] = 0 /\ io[c] \in {"turn", "over"}
    /\ UNCHANGED vars

IoStep(c) ==
    \/ Writes(c) \/ Reported(c) \/ Tells(c) \/ ReadsThePoint(c) \/ TakesThePoint(c) \/ Goes(c)
    \/ LastReports(c) \/ Finishes(c)
CoreStep ==
    \/ \E c \in Clients : Looks(c) \/ Presses(c) \/ Collects(c)
    \/ Gives \/ Asks \/ ReadsAgain \/ TakesBack \/ CollectsAll \/ Checks \/ Removes

Next ==
    \/ \E c \in Clients : Writes(c)
    \/ \E c \in Clients : Expires(c)
    \/ \E c \in Clients : Reported(c)
    \/ \E c \in Clients : Tells(c)
    \/ \E c \in Clients : ReadsThePoint(c)
    \/ \E c \in Clients : TakesThePoint(c)
    \/ \E c \in Clients : Goes(c)
    \/ \E c \in Clients : Stops(c)
    \/ \E c \in Clients : LastReports(c)
    \/ \E c \in Clients : Finishes(c)
    \/ \E to \in SUBSET Clients, z \in Sizes : Comes(to, z)
    \/ \E c \in Clients : Another(c)
    \/ \E c \in Clients : Looks(c)
    \/ Gives
    \/ Asks
    \/ \E c \in Clients : Presses(c)
    \/ ReadsAgain
    \/ TakesBack
    \/ \E c \in Clients : Drops(c)
    \/ \E c \in Clients : Collects(c)
    \/ \E c \in Clients : Closes(c)
    \/ CollectsAll
    \/ Checks
    \/ Removes
    \/ Done

\* The clients take what they are given, and an I/O thread that is told to stop does. Nothing else
\* has to happen.
Spec ==
    /\ Init /\ [][Next]_vars /\ WF_vars(CoreStep)
    /\ \A c \in Clients : WF_vars(IoStep(c)) /\ SF_vars(phase[c] # "open" /\ Stops(c))

(***************************************************************************)
(* Properties.                                                             *)
(***************************************************************************)

TypeOK ==
    /\ size \in [Ids -> Sizes \cup {0}] /\ born \in 0..Messages
    /\ \A c \in Clients :
        /\ Range(parked[c]) \subseteq Ids /\ Len(parked[c]) <= Keeps
        /\ Range(line[c]) \subseteq Ids \cup {0}
        /\ Passed(gone[c], known[c])
        /\ held[c] \in 0..Messages /\ lane[c] \in 0..Messages /\ untold[c] \in 0..Messages
    /\ io \in [Clients -> {"turn", "tell", "point", "take", "free", "reports", "finish", "over"}]
    /\ last \in [Clients -> BOOLEAN] /\ phase \in [Clients -> {"open", "closing", "removed"}]
    /\ frame \in [Clients -> Ids \cup {0}]
    /\ list \subseteq Clients /\ press \subseteq Clients /\ cur \in Clients \cup {0}
    /\ core \in {"turn", "give", "ask", "again", "takes", "collect", "check", "last", "remove"}
    /\ others \in 0..Others

\* What the core gave less what has gone is what is in the output.
InTheOutput(c) ==
    Cardinality(Live(line[c])) + IF io[c] = "tell" /\ frame[c] # 0 THEN 1 ELSE 0
TheLaneIsKnown ==
    \A c \in Clients : (last[c] /\ io[c] = "tell") \/ gave[c].n - gone[c].n = InTheOutput(c)

\* What is counted is what is in memory. So a message is lost only if there is no room for it.
WhatIsCountedIsKept ==
    taken = Sum(size, UNION {Copies(c, parked, line) : c \in Clients})

\* The I/O thread has said how far the output has gone, and has told the core if it asked for that.
HasSaid(c) == io[c] \notin {"tell", "point", "take"} /\ ~last[c]

\* The core does not sleep beside a client that it could serve.
NobodyWaitsBesideRoom ==
    Idle => \A c \in Clients : parked[c] # <<>> /\ HasSaid(c) =>
                IsPoint(point[c]) /\ ~Passed(gone[c], point[c]) /\ Passed(gave[c], point[c])

\* It is told of the point that it waits for, and of no other.
WhoIsToldHasAsked ==
    \A c \in Clients : point[c] = Told => IsPoint(asked[c]) /\ Passed(gone[c], asked[c])

\* If the next message makes the oldest one leave, the window of its client is full.
NobodyIsLostBesideRoom ==
    AtTurn => \A c \in Clients :
        Len(parked[c]) = Keeps /\ HasSaid(c) /\ c \notin list =>
            gave[c].n - gone[c].n >= Count \/ gave[c].b - gone[c].b >= Bytes

\* Each message lost in an output has its record before the connection is forgotten.
EachLossHasItsRecord == \A c \in Clients : phase[c] = "removed" => untold[c] = 0

WhoWaitsIsServed == \A c \in Clients : parked[c] # <<>> ~> parked[c] = <<>>
WhoEndsIsRemoved == \A c \in Clients : last[c] \/ phase[c] # "open" ~> phase[c] = "removed"

(***************************************************************************)
(* What is reached, each the negation of an invariant that TLC refutes.    *)
(***************************************************************************)

\* The output goes past the point between the two steps of the core.
NoPointPassedAtOnceWitness == ~(core = "again" /\ Passed(gone[cur], asked[cur]))
\* Both have seen the other, and the I/O thread is the one that answers.
NoAnswerOfTheOtherWitness == ~(core = "takes" /\ point[cur] = Told)
\* The core writes a newer point while the I/O thread holds an older one.
NoNewerPointWitness == ~(\E c \in Clients : io[c] = "take" /\ point[c] # seen[c])
\* It asks for a nearer point when it was just told that the former one is passed.
NoNearerPointOnceToldWitness == ~(\E c \in press : point[c] = Told)
\* A content for two clients stays in memory once the first has taken it.
NoContentForTwoWitness ==
    ~(\E c \in Clients : io[c] = "free" /\ HeldByOthers(frame[c], c))
\* A message comes while the memory is full.
NoFullMemoryWitness == ~(AtTurn /\ born < Messages /\ taken = Memory)
\* All has gone, and the core would close, but the last reports are not in the lane yet.
NoReportToComeWitness ==
    ~(core = "check" /\ last[cur] /\ gone[cur] = gave[cur] /\ held[cur] > 0)
\* The same without an end: the lane was full when a message expired.
NoReportHeldBackWitness ==
    ~(core = "check" /\ ~last[cur] /\ gone[cur] = gave[cur] /\ held[cur] > 0)
=============================================================================
