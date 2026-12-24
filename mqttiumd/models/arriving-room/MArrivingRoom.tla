--------------------------- MODULE MArrivingRoom ---------------------------
(***************************************************************************)
(* The memory of the packets that have arrived, or arrive, and that the    *)
(* core has not admitted yet. All of them are in one account.              *)
(*                                                                         *)
(* Each connection has a little of its own. A packet that does not fit in  *)
(* what is left of it asks for room once, for its whole length, and is not *)
(* read further without it: so whoever has room can end. The room goes     *)
(* back when the core admits the packet, or drops it. An acknowledgement   *)
(* without properties takes no room and never waits. A longer one asks for *)
(* room as any packet: a PUBREL may wait in the line.                      *)
(*                                                                         *)
(* Those without room wait in one line, in order of arrival. The broker    *)
(* does not read them meanwhile, whatever is behind the packet that waits: *)
(* a PUBREL that would free a place, or the end of a send, before which a  *)
(* client with one thread reads no answer.                                 *)
(*                                                                         *)
(* A long SUBSCRIBE or UNSUBSCRIBE has a long answer. It takes the place   *)
(* of its request in the account, for what it counts, until the client has *)
(* read it. Such a client may have several, and more requests behind them. *)
(*                                                                         *)
(* The store gives back the room of a whole packet, but for two cases in   *)
(* which only the client can: all the places of its connection wait for a  *)
(* PUBREL, or no answer can leave because the client does not read, its    *)
(* answers or what others send to it. There is a shortage when the free    *)
(* room, and what the store alone will give back, are less than what the   *)
(* first in the line needs. In a shortage:                                 *)
(* - the first in the line goes on past the limit, one connection at a     *)
(*   time: its turn. It reads two of the longest packets at most, and what *)
(*   it asks for meanwhile is not in the line. The turn ends when the      *)
(*   account is within the limit again;                                    *)
(* - a client that has had its time and still holds room in vain is closed.*)
(*   No time runs for a connection in the line. The connection ends at     *)
(*   once if something of it waits for its client. If not, its input ends, *)
(*   and the store takes what came before, for a while at most.            *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Connections,    \* a set of numbers, from 1
    Flight,         \* the messages that a client sends without an answer
    Long,           \* those whose messages count 2. The others count 1,
    Growing,        \* but for the third and the next ones of these
    Once,           \* those that send their first messages alone. The others send one more each
                    \* time that one ends, without a pause
    Qos2,           \* those that publish at QoS 2, the others at QoS 1
    Paced,          \* those that have one message under way, as many as their places: MQTT 5
                    \* obliges its clients to this, MQTT 3.1.1 does not
    LongPubrel,     \* those whose PUBREL has properties, as MQTT 5 allows: it counts 1, and asks
                    \* for room
    LongAnswers,    \* those of `Long' that send requests: each is served at once, and has an answer
                    \* that counts 1
    Flooded,        \* those that others send messages to, more than what is between the broker and
                    \* the client can hold. They publish at QoS 1
    OneThread,      \* those whose client reads no answer before its send returns
    Silent,         \* those whose client may stop at any moment
    Longest,        \* what the longest packet that is allowed counts
    Own,            \* what a connection holds outside the account
    Limit,          \* the room
    Ends,           \* how many connections end by themselves
    Counted,        \* the connections for which `passed' is kept
    Mutation        \* "none", or the one rule left out

Mutations == {
    "none",
    "the-room-comes-as-the-packet-grows",
    "what-waits-for-its-client-is-the-stores",
    "nobody-goes-past-the-limit",
    "a-turn-only-for-a-pubrel",
    "two-turns-at-once",
    "a-turn-ends-above-the-limit",
    "a-turn-lasts-until-it-has-moved",
    "a-turn-asks-in-the-line",
    "two-packets-in-vain-close-at-once",
    "a-time-runs-while-the-store-has-them",
    "a-time-runs-in-the-line",
    "a-time-begins-again-at-each-wait",
    "a-time-begins-again-at-each-shortage",
    "the-end-of-its-time-closes-it",
    "the-new-first-is-not-looked-at",
    "a-wait-for-a-client-asks-no-look",
    "an-end-keeps-the-room",
    "whoever-fits-passes",
    "a-short-pubrel-asks",
    "a-long-pubrel-does-not-ask",
    "a-long-pubrel-gives-a-new-time",
    "an-answer-keeps-no-room",
    "an-unread-answer-holds-its-packets",
    "an-unread-answer-takes-no-time",
    "what-waits-behind-unread-messages-is-the-stores",
    "an-end-waits-for-its-client"
}

VARIABLES
    sent,           \* [Connections -> what the client has sent and the broker has not read: a
                    \* PUBLISH by what it counts, a PUBREL as 0, or as WithProperties]
    now,            \* [Connections -> how the packet that is read goes: "none", it "asks" for
                    \* room, or it arrives with "room"]
    size,           \* [Connections -> that packet, as in `sent', 0 without one]
    given,          \* [Connections -> the room that it has]
    lane,           \* [Connections -> its whole PUBLISH packets: what each counts, and "own" or
                    \* "room"]
    place,          \* [Connections -> its only place: "free", or its message is with the "store",
                    \* or its answer waits for the client to read ("answer"), or for the output
                    \* that is "full", or the "pubrel" is to come]
    unread,         \* [Connections -> its long answers that the client has not read]
    refuses,        \* [Connections -> BOOLEAN: its socket takes no more until the client reads]
    ending,         \* [Connections -> BOOLEAN: its input has ended for the room that it held, and
                    \* the store takes what came before]
    line,           \* those that wait for room, the first one first
    count,          \* the room taken
    turn,           \* the connection that goes past the limit, 0 without one
    past,           \* what it has read so
    moved,          \* BOOLEAN: one of its packets was admitted meanwhile (for two mutations)
    time,           \* [Connections -> the time of its client to act: "no" part of it is used,
                    \* "some" is, or it is "over"]
    waits,          \* [Connections -> history: how often the client took nearly all of a time,
                    \* since the last moment when its own had to begin]
    excused,        \* [Connections -> history: its time ran when the client could do nothing]
    passed,         \* [Connections -> history: the room given to the others while it waited for
                    \* room, since the core last admitted one of its packets]
    look,           \* BOOLEAN: the line is to be looked at
    ended,          \* connections that ended by themselves
    wronged         \* history: a client was closed without need

turnVars == <<turn, past, moved>>
timeVars == <<time, waits, excused, passed>>
outVars == <<refuses, ending>>
vars == <<sent, now, size, given, lane, place, unread, outVars, line, count, turnVars, timeVars,
          look, ended, wronged>>

Counts(c, i) == IF c \in Long \/ (c \in Growing /\ i > 2) THEN 2 ELSE 1
First(c) == [i \in 1..(IF c \in Paced THEN 1 ELSE Flight) |-> Counts(c, i)]
WithProperties == 3
Pubrel(c) ==
    IF c \in LongPubrel \/ Mutation = "a-short-pubrel-asks" THEN WithProperties ELSE 0
Room(n) == IF n = WithProperties THEN 1 ELSE n
Next1(c) == IF c \in Once THEN <<>> ELSE <<Counts(c, Flight)>>

Init ==
    /\ Mutation \in Mutations /\ LongAnswers \subseteq Long \ (Qos2 \cup Counted) /\ Own < 2
    /\ Flooded \subseteq Connections \ (Qos2 \cup LongAnswers)
    /\ sent = [c \in Connections |-> First(c)]
    /\ now = [c \in Connections |-> "none"]
    /\ size = [c \in Connections |-> 0] /\ given = [c \in Connections |-> 0]
    /\ lane = [c \in Connections |-> <<>>] /\ place = [c \in Connections |-> "free"]
    /\ unread = [c \in Connections |-> 0]
    /\ refuses = [c \in Connections |-> FALSE] /\ ending = [c \in Connections |-> FALSE]
    /\ line = <<>> /\ count = 0 /\ turn = 0 /\ past = 0 /\ moved = FALSE
    /\ time = [c \in Connections |-> "no"] /\ waits = [c \in Connections |-> 0]
    /\ excused = [c \in Connections |-> FALSE] /\ passed = [c \in Connections |-> 0]
    /\ look = FALSE /\ ended = 0 /\ wronged = FALSE

RECURSIVE Sum(_)
Sum(q) == IF q = <<>> THEN 0 ELSE Head(q) + Sum(Tail(q))
RECURSIVE Total(_, _)
Total(f, S) == IF S = {} THEN 0 ELSE LET s == CHOOSE x \in S : TRUE IN f[s] + Total(f, S \ {s})
Without(q, c) == SelectSeq(q, LAMBDA x : x # c)

InLane(c, where) ==
    Sum([i \in 1..Len(lane[c]) |-> IF lane[c][i][2] = where THEN lane[c][i][1] ELSE 0])
\* What its answers have of the account.
Kept(c) == IF Mutation = "an-answer-keeps-no-room" THEN 0 ELSE unread[c]
Holds(c) == InLane(c, "room") + given[c] + Kept(c)

\* Its whole packets wait for what its client alone can do. If its socket takes no more, that is so
\* though the store has yet to answer: no answer will leave.
Stuck(c) ==
    /\ lane[c] # <<>>
    /\ \/ place[c] \in {"full", "pubrel"} \/ (place[c] = "answer" /\ c \in Qos2)
       \/ /\ refuses[c] /\ place[c] # "free"
          /\ Mutation # "what-waits-behind-unread-messages-is-the-stores"
\* An answer that it has not read holds none of them: the store goes on with these.
SeemsStuck(c) ==
    Stuck(c) \/ (Mutation = "an-unread-answer-holds-its-packets" /\ unread[c] > 0)
OfTheStore ==
    Total([c \in Connections |->
              IF ending[c] THEN Holds(c)
              ELSE IF SeemsStuck(c) /\ Mutation # "what-waits-for-its-client-is-the-stores"
              THEN 0 ELSE InLane(c, "room")], Connections)

\* What a packet asks for.
Asks(c) == IF Mutation = "the-room-comes-as-the-packet-grows" THEN 1 ELSE Room(size[c])
Fits(n) == count + n <= Limit

\* Those that wait. The connection in turn that has read its two packets, and asks for one more,
\* is the first of them, though it is not in the line.
InTheTurn(c) == turn = c /\ Mutation # "a-turn-asks-in-the-line"
Waiting ==
    IF turn # 0 /\ InTheTurn(turn) /\ now[turn] = "asks" THEN <<turn>> \o line ELSE line
Shortage == Waiting # <<>> /\ count + Asks(Head(Waiting)) > Limit + OfTheStore

\* A client holds room, the broker reads it, and it alone can give some back: its packets wait for
\* it, or its answers do.
CanAct(c) ==
    /\ ~ending[c] /\ now[c] # "asks"
    /\ \/ now[c] = "room" \/ (Stuck(c) /\ InLane(c, "room") > 0)
       \/ Kept(c) > 0 /\ Mutation # "an-unread-answer-takes-no-time"
\* Whether its time runs.
Runs(c) ==
    /\ Waiting # <<>>
    /\ CASE Mutation = "a-time-runs-while-the-store-has-them" -> Holds(c) > 0 /\ now[c] # "asks"
         [] Mutation = "a-time-runs-in-the-line" ->
                CanAct(c) \/ (now[c] = "asks" /\ Stuck(c) /\ InLane(c, "room") > 0)
         [] OTHER -> CanAct(c)

\* What can be done for the first of those that wait: it has room, or, in a shortage, goes past the
\* limit. This is for the first in the line, whatever it waits for, and one connection at a time.
MayServe == Waiting # <<>> /\ Fits(Asks(Head(Waiting)))
Candidates ==
    IF Mutation = "a-turn-only-for-a-pubrel"
    THEN {i \in 1..Len(line) : Stuck(line[i]) /\ line[i] \in Qos2}
    ELSE {1}
MayTurn ==
    /\ ~MayServe /\ Shortage /\ Candidates # {}
    /\ turn = 0 \/ Mutation = "two-turns-at-once"
    /\ Mutation # "nobody-goes-past-the-limit"

-----------------------------------------------------------------------------
\* The last part of each action.

\* The time of a client runs while somebody waits for room, its packets wait for it, and the
\* broker reads it. It stops otherwise, and what is used of it stays used. It begins with the
\* room, when somebody waits again, or when the connection leaves the line. The room of a PUBREL
\* begins nothing: the packets that waited for it have had that time.
HasNewRoom(c) == given'[c] > given[c] \/ (now[c] = "asks" /\ now'[c] # "asks")
Begins(c) ==
    \/ HasNewRoom(c) /\ size[c] # WithProperties /\ size'[c] # WithProperties
    \/ Waiting' = <<>> \/ Waiting = <<>> \/ Holds(c)' = 0
Times ==
    LET again(c) ==
            \/ Mutation = "a-time-begins-again-at-each-shortage" /\ ~Shortage'
            \/ Mutation = "a-time-begins-again-at-each-wait" /\ ~Runs(c) /\ Runs(c)'
            \/ Mutation = "a-long-pubrel-gives-a-new-time" /\ HasNewRoom(c)
    IN /\ time' = [c \in Connections |-> IF Begins(c) \/ again(c) THEN "no" ELSE time[c]]
       /\ waits' = [c \in Connections |-> IF Begins(c) THEN 0 ELSE waits[c]]
       /\ excused' = [c \in Connections |->
                         \/ ~Begins(c) /\ excused[c]
                         \/ Runs(c)' /\ ~CanAct(c)']

\* The line is looked at when something is given back, when another one is the first, when a turn
\* ends, and when what the store was to give back now waits for a client. A look that finds nothing
\* to do is left out.
Looks ==
    look' = /\ MayServe' \/ MayTurn'
            /\ \/ look \/ Waiting = <<>> \/ count' < count \/ turn' # turn
               \/ /\ Head(Waiting') # Head(Waiting)
                  /\ Mutation # "the-new-first-is-not-looked-at"
               \/ /\ \E c \in Connections : Stuck(c)' /\ ~Stuck(c)
                  /\ Mutation # "a-wait-for-a-client-asks-no-look"

\* What the others are given while a connection waits for room, until one of its own packets is
\* admitted. `e' is the connection that ends, 0 for none.
AtMost == Flight * 2 * Longest * (Cardinality(Connections) - 1)
Passes(e) ==
    LET gifts(c) == Total([d \in Connections |-> IF d # c /\ given'[d] > given[d]
                                                 THEN given'[d] - given[d] ELSE 0], Connections)
        least(m, n) == IF m < n THEN m ELSE n
    IN passed' = [c \in Connections |->
                     IF c \notin Counted \/ c = e \/ (place[c] = "free" /\ place'[c] = "store")
                     THEN 0
                     ELSE IF now[c] = "asks" THEN least(passed[c] + gifts(c), AtMost + 1)
                     ELSE passed[c]]
AtTheEnd == UNCHANGED outVars /\ Looks /\ Times /\ Passes(0)

\* The turn ends, or not, and the line is `q' but for that. Whoever still asks for room at the end
\* of its turn goes in the line.
Turns(ends, m, q) ==
    IF ends
    THEN /\ turn' = 0 /\ past' = 0 /\ moved' = FALSE
         /\ line' = (IF now'[turn] = "asks" /\ q = Without(q, turn) THEN Append(q, turn) ELSE q)
    ELSE moved' = m /\ line' = q /\ UNCHANGED <<turn, past>>
Moved(c) ==
    /\ Mutation \in {"a-turn-ends-above-the-limit", "a-turn-lasts-until-it-has-moved"}
    /\ moved \/ turn = c
IsOver(m, n) ==
    /\ turn # 0
    /\ CASE Mutation = "a-turn-ends-above-the-limit" -> m
         [] Mutation = "a-turn-lasts-until-it-has-moved" -> m /\ n <= Limit
         [] OTHER -> n <= Limit

-----------------------------------------------------------------------------
\* The transport.

\* A packet asks for `n'. In the turn of its connection it has room, up to two of the longest
\* packets. Otherwise it has the room that is free, or goes in the line if somebody waits.
Gives(c, n) ==
    now' = [now EXCEPT ![c] = "room"] /\ given' = [given EXCEPT ![c] = @ + n] /\ count' = count + n
Ask(c, n) ==
    /\ CASE InTheTurn(c) /\ past + n <= 2 * Longest ->
                Gives(c, n) /\ past' = past + n /\ UNCHANGED line
         [] InTheTurn(c) /\ past + n > 2 * Longest ->
                now' = [now EXCEPT ![c] = "asks"] /\ UNCHANGED <<given, count, past, line>>
         [] ~InTheTurn(c) /\ Fits(n) /\ (Waiting = <<>> \/ Mutation = "whoever-fits-passes") ->
                Gives(c, n) /\ UNCHANGED <<past, line>>
         [] OTHER ->
                /\ now' = [now EXCEPT ![c] = "asks"] /\ line' = Append(line, c)
                /\ UNCHANGED <<given, count, past>>
    /\ UNCHANGED <<turn, moved>>

\* The broker looks at the next packet of a connection. A PUBREL frees its place, once it is whole.
\* What fits in what is left of its own comes whole.
Read(c) ==
    /\ now[c] = "none" /\ sent[c] # <<>>
    /\ LET n == Head(sent[c])
       IN CASE n = 0 \/ (n = WithProperties /\ InLane(c, "own") + 1 <= Own) ->
                 /\ place' = [place EXCEPT ![c] = "free"]
                 /\ sent' = [sent EXCEPT ![c] = Tail(@) \o Next1(c)]
                 /\ UNCHANGED <<now, size, given, lane, line, count, turnVars>>
            [] n \in 1..2 /\ InLane(c, "own") + n <= Own ->
                 /\ lane' = [lane EXCEPT ![c] = Append(@, <<n, "own">>)]
                 /\ sent' = [sent EXCEPT ![c] = Tail(@)]
                 /\ UNCHANGED <<now, size, given, place, line, count, turnVars>>
            [] n = WithProperties /\ Mutation = "a-long-pubrel-does-not-ask" ->
                 /\ sent' = [sent EXCEPT ![c] = Tail(@)] /\ size' = [size EXCEPT ![c] = n]
                 /\ Gives(c, 1) /\ UNCHANGED <<lane, place, line, turnVars>>
            [] OTHER ->
                 /\ sent' = [sent EXCEPT ![c] = Tail(@)] /\ size' = [size EXCEPT ![c] = n]
                 /\ Ask(c, IF Mutation = "the-room-comes-as-the-packet-grows" THEN 1 ELSE Room(n))
                 /\ UNCHANGED <<lane, place>>
    /\ UNCHANGED <<unread, ended, wronged>>
    /\ AtTheEnd

\* The rest of the packet comes. A PUBREL passes those that wait for a place, and frees its own at
\* once: its room goes back.
Arrive(c) ==
    /\ now[c] = "room"
    /\ IF given[c] < Room(size[c])
       THEN Ask(c, 1) /\ UNCHANGED <<sent, lane, place, size>>
       ELSE /\ now' = [now EXCEPT ![c] = "none"] /\ size' = [size EXCEPT ![c] = 0]
            /\ given' = [given EXCEPT ![c] = 0]
            /\ IF size[c] = WithProperties
               THEN /\ place' = [place EXCEPT ![c] = "free"]
                    /\ sent' = [sent EXCEPT ![c] = @ \o Next1(c)]
                    /\ count' = count - given[c] /\ UNCHANGED lane
                    /\ LET m == Moved(c) IN Turns(IsOver(m, count'), m, line)
               ELSE /\ lane' = [lane EXCEPT ![c] = Append(@, <<size[c], "room">>)]
                    /\ UNCHANGED <<sent, place, line, count, turnVars>>
    /\ UNCHANGED <<unread, ended, wronged>>
    /\ AtTheEnd

-----------------------------------------------------------------------------
\* The line.

Enter(c) ==
    /\ now' = [now EXCEPT ![c] = "room"] /\ given' = [given EXCEPT ![c] = @ + Asks(c)]
    /\ count' = count + Asks(c) /\ line' = Without(line, c)
    /\ UNCHANGED <<sent, size, lane, place, unread, ended, wronged>>
Serve == look /\ MayServe /\ Enter(Head(Waiting)) /\ UNCHANGED turnVars /\ AtTheEnd

Turn ==
    /\ look /\ MayTurn
    /\ LET c == line[CHOOSE i \in Candidates : \A j \in Candidates : i <= j]
       IN Enter(c) /\ turn' = c /\ past' = Asks(c) /\ moved' = FALSE
    /\ AtTheEnd

-----------------------------------------------------------------------------
\* The core and the store.

\* The core admits the next message, which has a place. Its room goes back. A request is served, and
\* its answer goes to the output: it keeps its part of the room.
Admit(c) ==
    /\ place[c] = "free" /\ lane[c] # <<>>
    /\ lane' = [lane EXCEPT ![c] = Tail(@)]
    /\ IF c \in LongAnswers
       THEN unread' = [unread EXCEPT ![c] = @ + 1] /\ UNCHANGED place
       ELSE place' = [place EXCEPT ![c] = "store"] /\ UNCHANGED unread
    /\ count' = count + Kept(c)' - Kept(c)
               - (IF Head(lane[c])[2] = "room" THEN Head(lane[c])[1] ELSE 0)
    /\ UNCHANGED <<sent, now, size, given, ended, wronged>>
    /\ LET m == Moved(c) IN Turns(IsOver(m, count'), m, line)
    /\ AtTheEnd

\* The store has the message. A client that reads has its answer: at QoS 2 the place waits for its
\* PUBREL, which comes behind all that it has sent before. Nothing is read once its input has ended.
Sends(c, q) == sent' = [sent EXCEPT ![c] = IF ending[c] THEN @ ELSE @ \o q]
Answered(c) ==
    IF c \in Qos2
    THEN place' = [place EXCEPT ![c] = "pubrel"] /\ Sends(c, <<Pubrel(c)>>)
    ELSE place' = [place EXCEPT ![c] = "free"] /\ Sends(c, Next1(c))
Commit(c) ==
    /\ place[c] = "store"
    /\ IF refuses[c] \/ c \in (OneThread \cup Silent) \ Flooded
       THEN place' = [place EXCEPT ![c] = "answer"] /\ UNCHANGED sent
       ELSE Answered(c)
    /\ UNCHANGED <<now, size, given, lane, unread, line, count, turnVars, ended, wronged>>
    /\ AtTheEnd

-----------------------------------------------------------------------------
\* The clients.

Reads(c) == c \notin OneThread \/ (sent[c] = <<>> /\ now[c] = "none")

\* Such a client reads an answer when it wants, or when its send has returned. A long one gives its
\* room back.
Answer(c) ==
    /\ Reads(c) /\ ~refuses[c] /\ UNCHANGED <<now, size, given, lane, ended, wronged>>
    /\ IF unread[c] > 0
       THEN /\ unread' = [unread EXCEPT ![c] = @ - 1] /\ count' = count + Kept(c)' - Kept(c)
            /\ Sends(c, Next1(c))
            /\ Turns(IsOver(moved, count'), moved, line) /\ UNCHANGED place
       ELSE /\ place[c] \in {"answer", "full"} /\ Answered(c)
            /\ UNCHANGED <<unread, line, count, turnVars>>
    /\ AtTheEnd

\* It does not read, and its answers fill what is between it and the broker.
Fill(c) ==
    /\ place[c] = "answer" /\ c \notin Qos2 \cup Flooded /\ (c \in Silent \/ ~Reads(c))
    /\ place' = [place EXCEPT ![c] = "full"]
    /\ UNCHANGED <<sent, now, size, given, lane, unread, line, count, turnVars, ended, wronged>>
    /\ AtTheEnd

\* What others send to a client fills its socket, and no answer leaves. This may last though the
\* client reads a little from time to time. Once it has read enough, the answers leave.
Refuses(c) ==
    /\ c \in Flooded /\ ~refuses[c] /\ refuses' = [refuses EXCEPT ![c] = TRUE]
    /\ UNCHANGED <<sent, now, size, given, lane, place, unread, ending, line, count, turnVars,
                   ended, wronged>>
    /\ Looks /\ Times /\ Passes(0)
Takes(c) ==
    /\ refuses[c] /\ Reads(c) /\ refuses' = [refuses EXCEPT ![c] = FALSE]
    /\ IF place[c] = "answer" THEN Answered(c) ELSE UNCHANGED <<sent, place>>
    /\ UNCHANGED <<now, size, given, lane, unread, ending, line, count, turnVars, ended, wronged>>
    /\ Looks /\ Times /\ Passes(0)

\* The time of a client passes. One that is silent may act when little of it is left, or never. One
\* that does all it can acts in time, unless it could not.
Pass(c) ==
    /\ Runs(c) /\ time[c] = "no" /\ c \in Silent
    /\ time' = [time EXCEPT ![c] = "some"] /\ waits' = [waits EXCEPT ![c] = @ + 1]
    /\ UNCHANGED <<sent, now, size, given, lane, place, unread, outVars, line, count, turnVars,
                   excused, passed, look, ended, wronged>>
Over(c) ==
    /\ Runs(c) /\ time[c] # "over" /\ (c \in Silent \/ excused[c])
    /\ time' = [time EXCEPT ![c] = "over"]
    /\ UNCHANGED <<sent, now, size, given, lane, place, unread, outVars, line, count, turnVars,
                   waits, excused, passed, look, ended, wronged>>

\* A connection ends, and all that it holds goes back. The client comes back with a new one, which
\* has no rank. A takeover is the same.
End(c) ==
    /\ sent' = [sent EXCEPT ![c] = First(c)] /\ now' = [now EXCEPT ![c] = "none"]
    /\ size' = [size EXCEPT ![c] = 0] /\ given' = [given EXCEPT ![c] = 0]
    /\ lane' = [lane EXCEPT ![c] = <<>>] /\ place' = [place EXCEPT ![c] = "free"]
    /\ unread' = [unread EXCEPT ![c] = 0] /\ refuses' = [refuses EXCEPT ![c] = FALSE]
    /\ ending' = [ending EXCEPT ![c] = FALSE]
    /\ count' = count - (IF Mutation = "an-end-keeps-the-room" THEN InLane(c, "room") ELSE Holds(c))
    /\ Turns(turn = c \/ IsOver(moved, count'), moved, Without(line, c))
    /\ Looks /\ Times /\ Passes(c)
Leave(c) == ended < Ends /\ ended' = ended + 1 /\ End(c) /\ UNCHANGED wronged

\* In a shortage, a client that had its time is closed. If something waits for it, or if the store
\* has nothing of it, the connection ends at once.
IsClosed(c) ==
    /\ time[c] = "over" /\ Runs(c)
    /\ Shortage \/ Mutation = "the-end-of-its-time-closes-it"
    /\ wronged' = (wronged \/ c \notin Silent \/ ~Shortage) /\ UNCHANGED ended
WaitsForItsClient(c) == Stuck(c) \/ unread[c] > 0
AtOnce(c) ==
    \/ lane[c] = <<>> /\ unread[c] = 0
    \/ WaitsForItsClient(c) /\ Mutation # "an-end-waits-for-its-client"
Close(c) == IsClosed(c) /\ AtOnce(c) /\ End(c)

\* Otherwise only the packet that was on its way is dropped, and nothing more is read. Its room
\* counts as coming back from now on: that must not depend on the client any more.
EndsLater(c) ==
    /\ IsClosed(c) /\ ~AtOnce(c) /\ ending' = [ending EXCEPT ![c] = TRUE]
    /\ sent' = [sent EXCEPT ![c] = <<>>] /\ now' = [now EXCEPT ![c] = "none"]
    /\ size' = [size EXCEPT ![c] = 0] /\ given' = [given EXCEPT ![c] = 0]
    /\ count' = count - given[c] /\ UNCHANGED <<lane, place, unread, refuses>>
    /\ Turns(IsOver(moved, count'), moved, line) /\ Looks /\ Times /\ Passes(0)
\* The store has taken all of it, or nothing for a while. The client may have stopped to read since.
Gone(c) ==
    /\ ending[c] /\ (Mutation = "an-end-waits-for-its-client" => ~WaitsForItsClient(c))
    /\ End(c) /\ UNCHANGED <<ended, wronged>>

\* Two packets were not enough. The connection waits in its turn as long as some room can move: a
\* packet arrives, the store has one to admit, or the time of a client runs. It is closed when
\* all the room that is held belongs to connections that wait for room, and whose packets and
\* answers wait for their client. Nobody has room meanwhile, so this comes, or the turn ends.
Moves(c, stuck) ==
    IF now[c] # "asks" THEN Holds(c) ELSE IF stuck THEN 0 ELSE Holds(c) - Kept(c)
NothingMoves == Total([c \in Connections |-> Moves(c, Stuck(c))], Connections) = 0
SeemsStill == Total([c \in Connections |-> Moves(c, SeemsStuck(c))], Connections) = 0
InVain(c) == InTheTurn(c) /\ now[c] = "asks" /\ SeemsStill /\ Shortage
TooMuch(c) ==
    /\ \/ InVain(c)
       \/ /\ Mutation = "two-packets-in-vain-close-at-once"
          /\ InTheTurn(c) /\ now[c] = "asks" /\ Stuck(c)
    /\ wronged' = (wronged \/ ~NothingMoves)
    /\ End(c) /\ UNCHANGED ended

\* Nobody sends any more.
Rest ==
    /\ \A c \in Connections :
        /\ sent[c] = <<>> /\ now[c] = "none" /\ lane[c] = <<>> /\ place[c] = "free"
        /\ unread[c] = 0 /\ ~ending[c]
    /\ UNCHANGED vars

Next ==
    \/ Serve \/ Turn \/ Rest
    \/ \E c \in Connections : \/ Read(c) \/ Arrive(c) \/ Admit(c) \/ Commit(c)
                              \/ Answer(c) \/ Fill(c) \/ Pass(c) \/ Over(c)
                              \/ Refuses(c) \/ Takes(c)
                              \/ Leave(c) \/ Close(c) \/ EndsLater(c) \/ Gone(c) \/ TooMuch(c)

\* The broker and the store do what they can in the end, and so do the clients that are not
\* silent. Time that is used stays used, and shortages come and go: strong fairness for these two.
Fair ==
    /\ WF_vars(Serve \/ Turn)
    /\ \A c \in Connections :
        /\ WF_vars(Read(c)) /\ WF_vars(Admit(c)) /\ WF_vars(Commit(c))
        /\ WF_vars(Fill(c)) /\ WF_vars(TooMuch(c)) /\ WF_vars(Gone(c))
    /\ \A c \in Silent : SF_vars(Over(c)) /\ SF_vars(Close(c) \/ EndsLater(c))
    /\ \A c \in Connections \ Silent :
        WF_vars(Arrive(c)) /\ WF_vars(Answer(c)) /\ WF_vars(Takes(c))
Spec == Init /\ [][Next]_vars /\ Fair

-----------------------------------------------------------------------------
\* Properties

InLine(c) == \E i \in 1..Len(line) : line[i] = c
TypeOK ==
    /\ now \in [Connections -> {"none", "asks", "room"}]
    /\ size \in [Connections -> 0..2 \cup {WithProperties}] /\ given \in [Connections -> 0..2]
    /\ place \in [Connections -> {"free", "store", "answer", "full", "pubrel"}]
    /\ time \in [Connections -> {"no", "some", "over"}]
    /\ refuses \in [Connections -> BOOLEAN] /\ ending \in [Connections -> BOOLEAN]
    /\ \A c \in Connections :
        /\ (now[c] = "none") = (size[c] = 0)
        /\ ending[c] => sent[c] = <<>> /\ now[c] = "none"
    /\ turn \in Connections \cup {0} /\ (turn = 0) = (past = 0) /\ (moved => turn # 0)

\* Whoever asks for room is in the line once, or goes on in its turn.
OneRankEach ==
    /\ Cardinality({line[i] : i \in 1..Len(line)}) = Len(line)
    /\ \A c \in Connections : InLine(c) = (now[c] = "asks" /\ turn # c)

\* A packet that has room has all its room.
WhoHasRoomCanEnd ==
    \A c \in Connections : given[c] = (IF now[c] = "room" THEN Room(size[c]) ELSE 0)

\* The connection in turn has something to do with it.
AnEmptyTurnIsOver == turn # 0 => Holds(turn) > 0 \/ now[turn] = "asks"

\* The account is what the connections hold: all the room comes back.
AllTheRoomComesBack == count = Total([c \in Connections |-> Holds(c)], Connections)

\* The limit is passed by one connection, by two of the longest packets at most.
WithinTheLimit == count <= Limit + past
TheWorstSum == count <= Limit + 2 * Longest
\* So is what the broker has of them all, with the long answers that nobody reads.
AllThatIsHeldIsBounded ==
    Total([c \in Connections |-> InLane(c, "room") + given[c] + unread[c]], Connections)
        <= Limit + 2 * Longest

\* There is a shortage when somebody is closed, and that one is a client that did nothing in its
\* time, or the connection in turn when no room can come back otherwise.
NobodyIsWronged == ~wronged

\* However a client goes about it, its packets wait for it no longer than its time for each room
\* that it has while somebody waits.
OneTimeForEachRoom == \A c \in Connections : waits[c] <= 1

\* No client that does all it can is closed (only if no client has more under way than its place
\* and its turn can bring to an end).
NobodyIsClosedInVain == \A c \in Connections \ Silent : ~InVain(c)
\* Beside clients that have more under way than that, and whose PUBRELs ask for room, nobody else
\* is closed so, if it sends at QoS 1, or no more at QoS 2 than its places.
NobodyElseIsClosedInVain ==
    \A c \in Connections \ (Qos2 \cap LongPubrel) : ~InVain(c)

\* What can be done for those that wait is about to be done.
NobodyIsMissed == MayServe \/ MayTurn => look

\* Whoever asks for room has some in the end.
WhoWaitsIsServed == \A c \in Connections : now[c] = "asks" ~> now[c] # "asks"

\* The end of a turn gives the room back to all, and the others may fill it again before the one
\* that had it, or the next one, has a packet admitted. Each time that a connection waits for room,
\* each of the others passes before it once at most: with one packet, or with those of its turn. So
\* what they are given is bounded until one of its own packets is admitted, and one is.
TheOthersPassABoundedPart == \A c \in Counted : passed[c] <= AtMost
WhoSendsIsAdmitted == \A c \in Counted \ Once : []<><<Admit(c)>>_vars

\* While the connection in turn waits, the room taken only shrinks, and so does the part of it that
\* is held outside the line: each of those has one time (OneTimeForEachRoom), then asks, or ends.
TurnWaits == turn # 0 /\ InTheTurn(turn) /\ now[turn] = "asks"
Outside == Total([c \in Connections |-> IF now[c] = "asks" THEN 0 ELSE Holds(c)], Connections)
TheWaitOfATurnIsBounded ==
    [][TurnWaits /\ TurnWaits' /\ turn' = turn => count' <= count /\ Outside' <= Outside]_vars

\* Nobody holds room in vain for ever while others wait.
NobodyHoldsInVain ==
    \A c \in Silent : now[c] = "room" /\ line # <<>> ~> now[c] # "room" \/ line = <<>>

\* Situations that the model must reach.
NoPubrelBehindASmallPublishWitness ==
    ~(\E c \in Connections :
        now[c] = "asks" /\ InLane(c, "own") > 0 /\ place[c] = "pubrel" /\ Shortage)
NoCircleOfBlockedSendersWitness ==
    ~(Shortage /\ \A c \in Connections : c \in OneThread /\ (Stuck(c) \/ now[c] = "asks"))
NoLongPubrelInAFullRoomWitness ==
    ~(\E c \in Connections : now[c] = "asks" /\ size[c] = WithProperties
                              /\ Shortage /\ OfTheStore = 0 /\ count >= Limit)
NoHonestClientIsClosedWitness == NobodyIsClosedInVain
NoOtherClientIsClosedWitness == NobodyElseIsClosedInVain
NoOthersFillItAgainWitness ==
    ~(\E c \in Counted : passed[c] > 0 /\ now[c] = "asks" /\ InLane(c, "room") > 0)
NoAnswersFillTheRoomWitness ==
    ~(Shortage /\ OfTheStore = 0 /\ Total(unread, Connections) >= Limit)
NoPacketsBehindUnreadMessagesWitness ==
    ~(Shortage /\ OfTheStore = 0 /\ \E c \in Flooded : place[c] = "store" /\ InLane(c, "room") > 0)
NoEndBehindTheStoreWitness ==
    ~(Waiting # <<>> /\ \E c \in Connections : ending[c] /\ InLane(c, "room") > 0 /\ Stuck(c))
NoTurnOfTwoPacketsWitness == past < 2 * Longest
NoOverdueClientIsKeptWitness ==
    ~(\E c \in Connections : time[c] = "over" /\ Runs(c) /\ ~Shortage)
=============================================================================
