---------------------------- MODULE MMemoryRoom ----------------------------
(***************************************************************************)
(* The messages that are kept in memory for the sessions that end with     *)
(* their connection, and who waits for room (in bytes only, and no late    *)
(* receiver waits).                                                        *)
(*                                                                         *)
(* A client publishes and receives. Its packets come in one stream: its    *)
(* messages, and the acknowledgements of what it receives. A message that  *)
(* cannot be taken for lack of room waits at its own connection,           *)
(* unanswered. The broker reads on behind it, some messages further. An    *)
(* acknowledgement that it finds there passes; one that is further away is *)
(* not seen.                                                               *)
(*                                                                         *)
(* The content of a message has room until the last of its receivers has   *)
(* taken it. What a client has not acknowledged holds nothing, but its     *)
(* window is closed, and what comes next waits.                            *)
(*                                                                         *)
(* The rule. A receiver queues up to `Most' waiting messages; any          *)
(* further incoming message misses that receiver. A message waits only for *)
(* room, in one FIFO line.                                                 *)
(*                                                                         *)
(* A receiver that does nothing for some time though it could is silent.   *)
(* When room lacks, a silent receiver gives up all that was not sent. If   *)
(* that is not enough, those that keep the room in their output have the   *)
(* same time once more, and are closed if they take nothing in it. One of  *)
(* them may be a good client that reads only after its send, and that the  *)
(* broker does not read because its own message waits. So in that time the *)
(* messages of these clients wait for nothing: they pass the limit, one at *)
(* a time.                                                                 *)
(*                                                                         *)
(* A client may leave while a message of its own waits. That message still *)
(* goes, and the connection ends only then. So what waited for that client *)
(* gives its room back first: else its own message could wait for it.      *)
(*                                                                         *)
(* Left out: the order of the messages (MMemoryOrder), retained vs live    *)
(* merge (MHeldLive), what the messages with a command wait for, and the   *)
(* bytes: a message counts 1 or 2.                                         *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Clients,        \* small numbers
    Sends,          \* 10 * c + r: what `c' publishes goes to `r'
    Long,           \* those whose messages count 2, not 1
    OneThread,      \* those whose client reads nothing while its send waits
    Slow,           \* those whose client may do nothing for a time, then goes on
    NoAnswer,       \* those whose client reads and never acknowledges
    Silent,         \* those whose client reads nothing
    Ends,           \* those whose connection may end by itself
    Reloads,        \* those whose rights a reload may narrow
    Open,           \* the most messages without an answer that a client has
    Socket,         \* what is between a client and the broker holds that many packets
    Ahead,          \* the most messages that are kept behind the one that waits
    Window,         \* the most messages sent and not acknowledged
    Most,           \* the most that waits for a receiver
    Limit,          \* the room
    Watched,        \* those whose lost messages are remembered
    Mutation        \* "none", or the one rule left out

Mutations == {
    "none",
    "an-acknowledgement-keeps-its-place",
    "a-silent-one-keeps-its-messages",
    "a-silent-one-is-never-closed",
    "one-that-keeps-the-room-waits-too",
    "whoever-fits-passes",
    "a-write-wakes-nobody",
    "a-silent-one-wakes-nobody",
    "an-end-wakes-nobody",
    "one-that-leaves-keeps-its-messages",
    "what-is-given-up-wakes-nobody",
    "a-reload-wakes-nobody",
    "what-a-reload-took-keeps-room"
}

VARIABLES
    stream,         \* [Clients -> what the client has sent and the broker has not read: "M" for
                    \* a message, "A" for an acknowledgement]
    sending,        \* [Clients -> BOOLEAN: a client with one thread is in its send]
    held,           \* [Clients -> its messages that are read and not taken]
    at,             \* [Clients -> "none", or waiting for "room"]
    line,           \* those that wait for room, the first one first
    look,           \* BOOLEAN: the line is to be looked at
    has,            \* [Contents -> the receivers that it is kept for]
    counts,         \* [Contents -> what it counts]
    queue,          \* [Clients -> the contents that wait for its window]
    out,            \* [Clients -> those given to its connection, that it has not taken]
    drops,          \* [Clients -> BOOLEAN: its connection is to give up what it has not sent]
    flight,         \* [Clients -> how many were sent and are not acknowledged, for the broker]
    owes,           \* [Clients -> how many it has taken and not acknowledged]
    silent,         \* [Clients -> BOOLEAN: it did nothing for some time though it could]
    warned,         \* [Clients -> BOOLEAN: it kept the room in a shortage, and took nothing since]
    gone,           \* [Clients -> BOOLEAN: it has left; its messages that were read still go]
    lost,           \* history: those of `Watched' that missed a message
    wronged,        \* history: a non-silent receiver below `Most' missed a message
    closed          \* history: the clients that the broker closed

clientVars == <<stream, sending, owes>>
lineVars == <<line, look>>
roomVars == <<has, counts, queue, out, drops>>
timeVars == <<silent, warned>>
pastVars == <<lost, wronged, closed>>
vars == <<clientVars, held, at, lineVars, roomVars, flight, timeVars, gone, pastVars>>

Contents == 1..(Limit + 2)
To(c) == {r \in Clients : 10 * c + r \in Sends}
Size(c) == IF c \in Long THEN 2 ELSE 1

RECURSIVE Total(_, _)
Total(f, S) == IF S = {} THEN 0 ELSE LET s == CHOOSE x \in S : TRUE IN f[s] + Total(f, S \ {s})
Taken == Total(counts, Contents)
Range(q) == {q[i] : i \in 1..Len(q)}
Without(q, c) == SelectSeq(q, LAMBDA x : x # c)
IsMessage(p) == p = "M"
Messages(c) == Len(SelectSeq(stream[c], IsMessage))

Init ==
    /\ Mutation \in Mutations
    /\ stream = [c \in Clients |-> <<>>] /\ sending = [c \in Clients |-> FALSE]
    /\ held = [c \in Clients |-> 0] /\ at = [c \in Clients |-> "none"]
    /\ drops = [c \in Clients |-> FALSE]
    /\ line = <<>> /\ look = FALSE
    /\ has = [m \in Contents |-> {}] /\ counts = [m \in Contents |-> 0]
    /\ queue = [c \in Clients |-> <<>>] /\ out = [c \in Clients |-> <<>>]
    /\ flight = [c \in Clients |-> 0] /\ owes = [c \in Clients |-> 0]
    /\ silent = [c \in Clients |-> FALSE] /\ warned = [c \in Clients |-> FALSE]
    /\ gone = [c \in Clients |-> FALSE]
    /\ lost = {} /\ wronged = FALSE /\ closed = {}

----------------------------------------------------------------------------
\* The room.

Waiting(r) == Len(queue[r]) + Len(out[r])
Receivers(c) == {r \in To(c) : ~gone[r]}
Counted(c) == {r \in Receivers(c) : ~silent[r]}

\* As in the other rooms: at most half is taken, or it fits. The longest passes in the end.
FitsBeside(n, c) == n <= Limit \div 2 \/ n + Size(c) <= Limit
Fits(c) == FitsBeside(Taken, c)

\* When room lacks, a silent receiver gives up everything that was not sent.
GivesUp(r) == silent[r] /\ queue[r] # <<>> /\ Mutation # "a-silent-one-keeps-its-messages"

RoomLacks == line # <<>> /\ ~Fits(line[1]) /\ Counted(line[1]) # {}
\* What only silent ones keep: the rest comes back by itself.
KeptInVain == Total(counts, {m \in Contents : has[m] # {} /\ \A r \in has[m] : silent[r]})
Shortage ==
    /\ RoomLacks /\ ~FitsBeside(KeptInVain, line[1]) /\ \A r \in Clients : ~GivesUp(r) /\ ~drops[r]

CanRead(c) ==
    /\ ~gone[c] /\ stream[c] # <<>>
    /\ IF Head(stream[c]) = "M" THEN held[c] <= Ahead
       ELSE held[c] = 0 \/ Mutation # "an-acknowledgement-keeps-its-place"

\* The contents once `r' does not need those of the set `M' any more.
Released(M, r) ==
    /\ has' = [m \in Contents |-> IF m \in M THEN has[m] \ {r} ELSE has[m]]
    /\ counts' = [m \in Contents |-> IF m \in M /\ has[m] = {r} THEN 0 ELSE counts[m]]

\* The first message of `c' goes. If it has no room, nobody that counts is there to get it.
\* A receiver with `Most' waiting messages misses the incoming message.
Goes(c, room) ==
    LET gets == {r \in Receivers(c) : room /\ Waiting(r) < Most}
        free == CHOOSE m \in Contents : has[m] = {} /\ \A n \in Contents : n < m => has[n] # {}
        misses == Receivers(c) \ gets
    IN
    /\ held' = [held EXCEPT ![c] = @ - 1]
    /\ lost' = lost \cup (misses \cap Watched)
    /\ wronged' = (wronged \/ \E r \in misses : ~silent[r] /\ Waiting(r) < Most)
    /\ IF gets = {} THEN UNCHANGED <<has, counts, queue>>
       ELSE /\ has' = [has EXCEPT ![free] = gets] /\ counts' = [counts EXCEPT ![free] = Size(c)]
            /\ queue' = [r \in Clients |->
                            IF r \in gets THEN Append(queue[r], free) ELSE queue[r]]

----------------------------------------------------------------------------
\* The clients.

\* It publishes. With one thread it does nothing else until its packet has gone, and it answers what
\* it has read before it publishes again.
Publishes(c) ==
    /\ To(c) # {} /\ ~gone[c] /\ c \notin OneThread
    /\ Messages(c) + held[c] < Open /\ Len(stream[c]) < Socket
    /\ stream' = [stream EXCEPT ![c] = Append(@, "M")]
    /\ UNCHANGED <<sending, owes, held, at, lineVars, roomVars, flight, timeVars, gone, pastVars>>

BeginsToSend(c) ==
    /\ To(c) # {} /\ ~gone[c] /\ c \in OneThread /\ ~sending[c]
    /\ owes[c] = 0 \/ c \in NoAnswer
    /\ Messages(c) + held[c] < Open
    /\ sending' = [sending EXCEPT ![c] = TRUE]
    /\ UNCHANGED <<stream, owes, held, at, lineVars, roomVars, flight, timeVars, gone, pastVars>>

HasSent(c) ==
    /\ sending[c] /\ ~gone[c] /\ Len(stream[c]) < Socket
    /\ sending' = [sending EXCEPT ![c] = FALSE]
    /\ stream' = [stream EXCEPT ![c] = Append(@, "M")]
    /\ UNCHANGED <<owes, held, at, lineVars, roomVars, flight, timeVars, gone, pastVars>>

CanTake(c) == ~gone[c] /\ out[c] # <<>> /\ ~sending[c] /\ c \notin Silent
CanAnswer(c) ==
    /\ ~gone[c] /\ owes[c] > 0 /\ ~sending[c] /\ Len(stream[c]) < Socket
    /\ c \notin Silent \cup NoAnswer

\* It takes a message. The last receiver to do so gives the content back.
Takes(c) ==
    /\ CanTake(c)
    /\ out' = [out EXCEPT ![c] = Tail(@)] /\ Released({Head(out[c])}, c)
    /\ UNCHANGED <<queue, drops>>
    /\ owes' = [owes EXCEPT ![c] = @ + 1]
    /\ silent' = [silent EXCEPT ![c] = FALSE] /\ warned' = [warned EXCEPT ![c] = FALSE]
    /\ look' = (look \/ (line # <<>> /\ Mutation # "a-write-wakes-nobody"))
    /\ UNCHANGED <<stream, sending, held, at, line, flight, gone, pastVars>>

Answers(c) ==
    /\ CanAnswer(c)
    /\ owes' = [owes EXCEPT ![c] = @ - 1]
    /\ stream' = [stream EXCEPT ![c] = Append(@, "A")]
    /\ UNCHANGED <<sending, held, at, lineVars, roomVars, flight, timeVars, gone, pastVars>>

----------------------------------------------------------------------------
\* The broker.

Reads(c) ==
    /\ CanRead(c)
    /\ stream' = [stream EXCEPT ![c] = Tail(@)]
    /\ IF Head(stream[c]) = "M"
       THEN held' = [held EXCEPT ![c] = @ + 1] /\ UNCHANGED flight
       ELSE flight' = [flight EXCEPT ![c] = @ - 1] /\ UNCHANGED held
    /\ UNCHANGED <<sending, owes, at, lineVars, roomVars, timeVars, gone, pastVars>>

\* Its first message goes at once if room allows, or stands in the FIFO line for room.
Proceeds(c) ==
    IF line = <<>> /\ Fits(c)
    THEN Goes(c, TRUE) /\ at' = [at EXCEPT ![c] = "none"] /\ UNCHANGED lineVars
    ELSE /\ at' = [at EXCEPT ![c] = "room"] /\ line' = Append(line, c) /\ look' = TRUE
         /\ UNCHANGED <<held, lost, wronged, has, counts, queue>>

Looks(c) ==
    /\ held[c] > 0 /\ at[c] = "none"
    /\ Proceeds(c)
    /\ UNCHANGED <<clientVars, out, drops, flight, timeVars, gone, closed>>

\* The first of the line goes when it fits, or when nobody that counts would get it.
MayGo(i) ==
    /\ i = 1 \/ Mutation = "whoever-fits-passes"
    /\ Fits(line[i]) \/ Counted(line[i]) = {}
Leading == {i \in 1..Len(line) : MayGo(i) /\ \A j \in 1..(i - 1) : ~MayGo(j)}
FromTheLine ==
    /\ look /\ \E i \in Leading :
        LET c == line[i] IN
        /\ Goes(c, Fits(c)) /\ line' = Without(line, c) /\ at' = [at EXCEPT ![c] = "none"]
    /\ UNCHANGED <<clientVars, look, out, drops, flight, timeVars, gone, closed>>

\* Room lacks: what a silent receiver has not sent is dropped by its connection.
Asks(r) ==
    /\ look /\ RoomLacks /\ GivesUp(r) /\ ~drops[r]
    /\ drops' = [drops EXCEPT ![r] = TRUE]
    /\ UNCHANGED <<clientVars, held, at, lineVars, has, counts, queue, out, flight,
                   timeVars, gone, pastVars>>

\* The connection drops its waiting messages later, and wakes the line.
GivesAllUp(r) ==
    /\ drops[r] /\ drops' = [drops EXCEPT ![r] = FALSE]
    /\ Released(Range(queue[r]), r) /\ queue' = [queue EXCEPT ![r] = <<>>]
    /\ look' = (look \/ (line # <<>> /\ Mutation # "what-is-given-up-wakes-nobody"))
    /\ lost' = IF queue[r] = <<>> THEN lost ELSE lost \cup ({r} \cap Watched)
    /\ UNCHANGED <<clientVars, held, at, line, out, flight, timeVars, gone, wronged, closed>>

\* A reload narrows what `r' may read: an unsent message leaves its line and gives its room back.
Withdraws(r) ==
    /\ r \in Reloads /\ \E i \in 1..Len(queue[r]) :
        /\ IF Mutation = "what-a-reload-took-keeps-room"
           THEN UNCHANGED <<has, counts>>
           ELSE Released({queue[r][i]}, r)
        /\ queue' = [queue EXCEPT ![r] = SubSeq(@, 1, i - 1) \o SubSeq(@, i + 1, Len(@))]
    /\ look' = (look \/ (line # <<>> /\ Mutation # "a-reload-wakes-nobody"))
    /\ UNCHANGED <<clientVars, held, at, line, out, drops, flight, timeVars, gone, pastVars>>

LookedAt ==
    /\ look /\ Leading = {} /\ ~(RoomLacks /\ \E r \in Clients : GivesUp(r) /\ ~drops[r])
    /\ look' = FALSE
    /\ UNCHANGED <<clientVars, held, at, line, roomVars, flight, timeVars, gone, pastVars>>

\* A shortage: the silent ones that keep the room in their output are given the same time once more.
Keeps(r) == ~gone[r] /\ silent[r] /\ out[r] # <<>>
Warns ==
    /\ Shortage /\ \E r \in Clients : Keeps(r) /\ ~warned[r]
    /\ warned' = [r \in Clients |-> warned[r] \/ Keeps(r)]
    /\ UNCHANGED <<clientVars, held, at, lineVars, roomVars, flight, silent, gone, pastVars>>

\* In that time the first message of each warned holder waits for nothing, one past the limit.
Passes(c) ==
    /\ Shortage /\ warned[c] /\ at[c] # "none" /\ Taken <= Limit
    /\ Mutation # "one-that-keeps-the-room-waits-too"
    /\ Goes(c, TRUE) /\ line' = Without(line, c) /\ at' = [at EXCEPT ![c] = "none"]
    /\ look' = TRUE
    /\ UNCHANGED <<clientVars, out, drops, flight, timeVars, gone, closed>>

SendsTo(r) ==
    /\ ~gone[r] /\ queue[r] # <<>> /\ flight[r] < Window
    /\ out' = [out EXCEPT ![r] = Append(@, Head(queue[r]))]
    /\ queue' = [queue EXCEPT ![r] = Tail(@)]
    /\ flight' = [flight EXCEPT ![r] = @ + 1]
    /\ UNCHANGED <<clientVars, held, at, lineVars, has, counts, drops, timeVars, gone, pastVars>>

\* What it does is under way: its client is about to act, or the broker to read what it did.
WouldMove(r) ==
    \/ out[r] # <<>> /\ r \notin Silent
    \/ owes[r] > 0 /\ r \notin Silent \cup NoAnswer
Moves(r) ==
    \/ CanTake(r) \/ CanAnswer(r)
    \/ sending[r] /\ Len(stream[r]) < Socket /\ WouldMove(r)
    \/ warned[r] /\ WouldMove(r) /\ Mutation # "one-that-keeps-the-room-waits-too"
    \/ CanRead(r) /\ ("A" \in Range(stream[r]) \/ WouldMove(r))

\* For some time, while somebody waits for room, it took nothing, though it had something to take
\* or to acknowledge: its output alone tells it.
BecomesSilent(r) ==
    /\ ~gone[r] /\ ~silent[r] /\ flight[r] > 0 /\ \E c \in Clients : at[c] # "none"
    /\ r \in Slow \/ ~Moves(r)
    /\ silent' = [silent EXCEPT ![r] = TRUE]
    /\ look' = (look \/ (line # <<>> /\ Mutation # "a-silent-one-wakes-nobody"))
    /\ UNCHANGED <<clientVars, held, at, line, roomVars, flight, warned, gone, pastVars>>

\* The client has left, or its connection is closed: all that was kept for it goes. Its own messages
\* that were read stay, and its connection ends once they have gone. With the mutation, what waits
\* for it stays as long as one of them does; once they have gone, nobody waits there.
Leaves(c) ==
    LET keeps == Mutation = "one-that-leaves-keeps-its-messages" /\ held[c] > 0 IN
    /\ gone' = [gone EXCEPT ![c] = TRUE]
    /\ Released((IF keeps THEN {} ELSE Range(queue[c])) \cup Range(out[c]), c)
    /\ queue' = [queue EXCEPT ![c] = IF keeps THEN @ ELSE <<>>]
    /\ out' = [out EXCEPT ![c] = <<>>]
    /\ drops' = [drops EXCEPT ![c] = FALSE]
    /\ stream' = [stream EXCEPT ![c] = <<>>] /\ sending' = [sending EXCEPT ![c] = FALSE]
    /\ owes' = [owes EXCEPT ![c] = 0] /\ flight' = [flight EXCEPT ![c] = 0]
    /\ silent' = [silent EXCEPT ![c] = FALSE] /\ warned' = [warned EXCEPT ![c] = FALSE]
    /\ look' = (look \/ (line # <<>> /\ Mutation # "an-end-wakes-nobody"))
    /\ UNCHANGED <<held, at, line, lost, wronged>>

EndsByItself(c) == c \in Ends /\ ~gone[c] /\ Leaves(c) /\ UNCHANGED closed

\* That time is over, and it took nothing.
Closes(r) ==
    /\ Shortage /\ Keeps(r) /\ warned[r] /\ (r \in Slow \/ ~Moves(r))
    /\ Mutation # "a-silent-one-is-never-closed"
    /\ Leaves(r) /\ closed' = closed \cup {r}

\* Those that publish have all gone, and their messages too.
Rests == (\A c \in Clients : To(c) # {} => gone[c] /\ held[c] = 0) /\ UNCHANGED vars

Next ==
    \/ \E c \in Clients :
        \/ Publishes(c) \/ BeginsToSend(c) \/ HasSent(c) \/ Takes(c) \/ Answers(c)
        \/ Reads(c) \/ Looks(c) \/ Asks(c) \/ GivesAllUp(c) \/ Withdraws(c)
        \/ SendsTo(c) \/ BecomesSilent(c) \/ Passes(c) \/ EndsByItself(c) \/ Closes(c)
    \/ FromTheLine \/ LookedAt \/ Warns \/ Rests

\* The clients go on, but for what `NoAnswer' and `Silent' say, and the broker does.
Publishers == {c \in Clients : To(c) # {}}
Readers == UNION {To(c) : c \in Clients}
TheLine == FromTheLine \/ LookedAt \/ Warns \/ \E r \in Clients : Asks(r)
Fairness ==
    /\ WF_vars(TheLine)
    /\ \A c \in OneThread \cap Publishers : WF_vars(HasSent(c))
    /\ \A c \in Publishers : WF_vars(Looks(c) \/ Passes(c))
    /\ \A c \in Publishers \cup (Readers \ (Silent \cup NoAnswer)) : WF_vars(Reads(c))
    /\ \A c \in Readers :
        /\ WF_vars(SendsTo(c)) /\ WF_vars(BecomesSilent(c) /\ ~Moves(c)) /\ WF_vars(GivesAllUp(c))
    /\ \A c \in Readers \cap (Silent \cup Slow) : SF_vars(Closes(c) /\ ~Moves(c))
    \* A send takes these two away from a client for a time, and gives them back.
    /\ \A c \in Readers \ Silent :
        IF c \in OneThread \cap Publishers THEN SF_vars(Takes(c)) ELSE WF_vars(Takes(c))
    /\ \A c \in Readers \ (Silent \cup NoAnswer) :
        IF c \in Publishers THEN SF_vars(Answers(c)) ELSE WF_vars(Answers(c))
Spec == Init /\ [][Next]_vars /\ Fairness

----------------------------------------------------------------------------
TypeOK ==
    /\ \A c \in Clients :
        /\ Len(stream[c]) <= Socket /\ held[c] \in 0..(Ahead + 1)
        /\ at[c] \in {"none", "room"}
        /\ flight[c] \in 0..Window /\ owes[c] \in 0..Window
        /\ Len(out[c]) <= flight[c] /\ Waiting(c) <= Most
        /\ (at[c] = "room") = (c \in Range(line))
        /\ at[c] # "none" => held[c] > 0
    /\ look \in BOOLEAN /\ Len(line) = Cardinality(Range(line))

\* The room is passed by one message at most.
RoomIsBounded == Taken <= Limit + 2

\* Each content is kept for those that have it to come, and for nobody else.
KeptForItsReceivers ==
    \A m \in Contents :
        /\ has[m] = {r \in Clients : m \in Range(queue[r]) \cup Range(out[r])}
        /\ (counts[m] = 0) = (has[m] = {})

\* Whoever is not silent and below `Most' misses nothing.
OnlyFullOrSilentMiss == ~wronged
NobodyMisses == lost = {}
NobodyIsClosed == closed = {}
\* A client that goes on reading (or only waits to acknowledge) is not closed.
OnlySilentOnesAreClosed == closed \subseteq Silent \cup Slow

\* A message waits in the line only while room lacks.
NobodyHoldsAnother == ~look /\ line # <<>> => RoomLacks

\* A message that waits goes.
WhoeverWaitsGoes == \A c \in Publishers : at[c] # "none" ~> at[c] = "none"

NoWaitForRoomWitness == line = <<>> \/ look
NoAnswerThatPassesWitness ==
    ~\E c \in Clients : at[c] = "room" /\ stream[c] # <<>> /\ Head(stream[c]) = "A"
NoMessagePastTheLimitWitness == Taken <= Limit
NoCloseWitness == closed = {}
\* Each of the two waits for the other, or one for itself, and neither reads before its send ends.
Stuck(c) == at[c] = "room" /\ sending[c] /\ Len(stream[c]) = Socket /\ held[c] > Ahead
NoCircleOfSendsWitness ==
    ~\E c, d \in Clients : Stuck(c) /\ Stuck(d) /\ d \in Receivers(c) /\ c \in Receivers(d)
NoSilentOneThatComesBackWitness == \A c \in Clients : ~(silent[c] /\ CanTake(c))
=============================================================================
