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
(* A part of the room is a reserve for short packets, which do not wait    *)
(* for the long ones. All that a connection holds is there, or nothing of  *)
(* it. Whoever waits leaves the reserve with what only its client gives    *)
(* back: that counts in the rest of the room from then on, past its limit  *)
(* if need be, and the reserve is smaller by what is past it.              *)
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
(* - a client that has had its time and still holds room in vain is closed,*)
(*   one that has some of the reserve if a short packet lacks it.          *)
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
    Limit,          \* the room, but for the reserve
    Reserve,        \* the reserve
    Short,          \* the most that a connection holds there
    Slow,           \* those whose packets the store may keep for ever
    Late,           \* those whose turn may last until its time is over (fewer states without them)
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
    "an-end-waits-for-its-client",
    "the-reserve-does-not-come-back",
    "a-long-packet-enters-the-reserve",
    "a-short-packet-waits-for-the-long-ones",
    "whoever-waits-stays-in-the-reserve",
    "the-reserve-forgets-what-has-left-it",
    "a-turn-takes-from-the-reserve",
    "a-turn-has-no-time"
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
    count,          \* the room taken, but for the reserve
    lent,           \* what is taken of the reserve
    part,           \* [Connections -> where all that it holds is counted: the "room", the
                    \* "reserve", or the room since it has "left" the reserve]
    shorts,         \* those that wait for room and may have it in the reserve, the first one first
    turn,           \* the connection that goes past the limit, 0 without one
    past,           \* what it has read so
    moved,          \* BOOLEAN: one of its packets was admitted meanwhile (for two mutations)
    late,           \* BOOLEAN: the time of that turn is over
    time,           \* [Connections -> the time of its client to act: "no" part of it is used,
                    \* "some" is, or it is "over"]
    waits,          \* [Connections -> history: how often the client took nearly all of a time,
                    \* since the last moment when its own had to begin]
    excused,        \* [Connections -> history: its time ran when the client could do nothing]
    passed,         \* [Connections -> history: the room given to the others while it waited for
                    \* room, since the core last admitted one of its packets]
    spent,          \* history: how often its client took nearly all of a time while others waited
    look,           \* BOOLEAN: the line is to be looked at
    ended,          \* connections that ended by themselves
    wronged         \* history: a client was closed without need

turnVars == <<turn, past, moved, late>>
timeVars == <<time, waits, excused, passed, spent>>
outVars == <<refuses, ending>>
roomVars == <<count, lent, part, shorts>>
vars == <<sent, now, size, given, lane, place, unread, outVars, line, roomVars, turnVars,
          timeVars, look, ended, wronged>>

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
    /\ lent = 0 /\ part = [c \in Connections |-> "room"] /\ shorts = <<>>
    /\ line = <<>> /\ count = 0 /\ turn = 0 /\ past = 0 /\ moved = FALSE
    /\ late = FALSE /\ spent = 0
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
OfStore(c) ==
    IF ending[c] THEN Holds(c)
    ELSE IF SeemsStuck(c) /\ Mutation # "what-waits-for-its-client-is-the-stores" THEN 0
    ELSE InLane(c, "room")

\* What it holds of the room, and of the reserve.
InRoom(c) == IF part[c] = "reserve" THEN 0 ELSE Holds(c)
InReserve(c) == Holds(c) - InRoom(c)
\* What `c' has taken out of the reserve.
Left(c) == IF part[c] = "left" THEN Holds(c) ELSE 0
\* What is sure to come back without a client. Not what has left the reserve: more may come from
\* there each time that some goes back.
OfTheStore ==
    Total([c \in Connections |->
              IF part[c] = "reserve" \/ (part[c] = "left" /\ ~ending[c]) THEN 0
              ELSE OfStore(c)], Connections)
OfTheStoreInReserve ==
    Total([c \in Connections |-> IF part[c] = "reserve" THEN OfStore(c) ELSE 0], Connections)

\* What a packet asks for, and what its connection needs to have it in the room, with what it holds
\* in the reserve.
Asks(c) == IF Mutation = "the-room-comes-as-the-packet-grows" THEN 1 ELSE Room(size[c])
Needs(c) == Asks(c) + InReserve(c)
Fits(n) == count + n <= Limit

\* Those that wait. The connection in turn that has read its two packets, and asks for one more,
\* is the first of them, though it is not in the line.
InTheTurn(c) == turn = c /\ Mutation # "a-turn-asks-in-the-line"
Waiting ==
    IF turn # 0 /\ InTheTurn(turn) /\ now[turn] = "asks" THEN <<turn>> \o line ELSE line
Shortage == Waiting # <<>> /\ count + Needs(Head(Waiting)) > Limit + OfTheStore

\* The reserve. What has left it is missing there as far as it has no place in the rest of the room.
\* That of `c', which asks for room, comes back with it.
IsShort(c) == Reserve > 0 /\ Holds(c) + Asks(c) <= Short
MayEnter(c) == IsShort(c) \/ Mutation = "a-long-packet-enters-the-reserve"
More(m, n) == IF m > n THEN m - n ELSE 0
LeftOfOthers(c) == Total([d \in Connections |-> IF d = c THEN 0 ELSE Left(d)], Connections)
MissingOfThem(c) ==
    More(LeftOfOthers(c), More(Limit, count - InRoom(c) - LeftOfOthers(c)))
Missing(c) ==
    CASE Mutation = "the-reserve-forgets-what-has-left-it" -> 0
      [] Mutation = "a-turn-takes-from-the-reserve" -> More(count - InRoom(c), Limit)
      [] OTHER -> MissingOfThem(c)
WouldTake(c) == lent + Missing(c) + InRoom(c) + Asks(c)
MayLend ==
    /\ shorts # <<>> /\ WouldTake(Head(shorts)) <= Reserve
    /\ Mutation = "a-short-packet-waits-for-the-long-ones" => Head(shorts) = Head(Waiting)
ShortageThere == shorts # <<>> /\ WouldTake(Head(shorts)) > Reserve + OfTheStoreInReserve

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

\* What can be done for those that wait: the first of the short ones has room in the reserve. The
\* first of them all has room, or, in a shortage, goes past the limit. This is for the first in the
\* line, whatever it waits for, and one connection at a time.
MayServe == Waiting # <<>> /\ Fits(Needs(Head(Waiting)))
Candidates ==
    IF Mutation = "a-turn-only-for-a-pubrel"
    THEN {i \in 1..Len(line) : Stuck(line[i]) /\ line[i] \in Qos2}
    ELSE {1}
MayTurn ==
    /\ ~MayServe /\ Shortage /\ Candidates # {}
    /\ turn = 0 \/ Mutation = "two-turns-at-once"
    /\ Mutation # "nobody-goes-past-the-limit"
MayDo == MayLend \/ MayServe \/ MayTurn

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
       /\ spent' = IF turn' \in {0} \cup (Connections \ {turn}) \/ Waiting' = <<>> THEN 0 ELSE spent

\* The line is looked at when something is given back, when another one is the first, when a turn
\* ends, and when what the store was to give back now waits for a client. A look that finds nothing
\* to do is left out.
Looks ==
    look' = /\ MayDo'
            /\ \/ look \/ Waiting = <<>> \/ count' < count \/ turn' # turn
               \/ lent' < lent \/ shorts' # shorts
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
AtTheEnd == Looks /\ Times /\ Passes(0)

\* What `c' holds is counted in one part from now on, `to' or what is left of its own. `was' is what
\* it held.
Stays(c) ==
    IF part[c] # "reserve" THEN part[c]
    ELSE IF Waiting = <<>> /\ count < Limit THEN "room"
    ELSE IF /\ now'[c] = "asks" /\ (IF Stuck(c)' THEN 0 ELSE InLane(c, "room")') < Holds(c)'
            /\ Mutation # "whoever-waits-stays-in-the-reserve"
    THEN "left" ELSE "reserve"
Books(c, to, was) ==
    LET q == Without(shorts, c)
        comesBack == Mutation # "the-reserve-does-not-come-back" \/ to # "reserve"
    IN /\ part' = [part EXCEPT ![c] = IF Holds(c)' = 0 THEN "room" ELSE to]
       /\ count' = count + InRoom(c)' - (IF part[c] = "reserve" THEN 0 ELSE was)
       /\ lent' = lent + InReserve(c)'
                  - (IF part[c] = "reserve" /\ (comesBack \/ Holds(c)' >= was) THEN was
                     ELSE IF part[c] = "reserve" THEN Holds(c)' ELSE 0)
       /\ shorts' = IF now'[c] # "asks" \/ ~MayEnter(c)' THEN q
                    ELSE IF q = shorts THEN Append(q, c) ELSE shorts
Stay(c) == Books(c, Stays(c), Holds(c))

\* The whole room is within its limit, and what was never in the reserve within that of the rest.
Within ==
    /\ count - Total([c \in Connections |-> Left(c)], Connections) <= Limit
    /\ count + lent <= Limit + Reserve

\* The turn ends, or not, and the line is `q' but for that. Whoever still asks for room at the end
\* of its turn goes in the line.
Turns(ends, m, q) ==
    IF ends
    THEN /\ turn' = 0 /\ past' = 0 /\ moved' = FALSE /\ late' = FALSE
         /\ line' = (IF now'[turn] = "asks" /\ q = Without(q, turn) THEN Append(q, turn) ELSE q)
    ELSE moved' = m /\ line' = q /\ UNCHANGED <<turn, past, late>>
Moved(c) ==
    /\ Mutation \in {"a-turn-ends-above-the-limit", "a-turn-lasts-until-it-has-moved"}
    /\ moved \/ turn = c
IsOver(m, n) ==
    /\ turn # 0
    /\ CASE Mutation = "a-turn-ends-above-the-limit" -> m
         [] Mutation = "a-turn-lasts-until-it-has-moved" -> m /\ n <= Limit
         [] OTHER -> Within' \/ \E c \in {turn} : InRoom(c)' = 0

-----------------------------------------------------------------------------
\* The transport.

\* A packet asks for `n'. In the turn of its connection it has room, up to two of the longest
\* packets, as long as the turn is not late. Otherwise it has the room that is free, or goes in the
\* line if somebody waits.
Gives(c, n) ==
    now' = [now EXCEPT ![c] = "room"] /\ given' = [given EXCEPT ![c] = @ + n]
GoesOn(c, n) ==
    InTheTurn(c) /\ past + n <= 2 * Longest /\ (~late \/ Mutation = "a-turn-has-no-time")
HasRoom(c, n) ==
    /\ ~InTheTurn(c) /\ Fits(n + InReserve(c))
    /\ Waiting = <<>> \/ Mutation = "whoever-fits-passes"
Ask(c, n) ==
    /\ CASE GoesOn(c, n) -> Gives(c, n) /\ past' = past + n /\ UNCHANGED line
         [] HasRoom(c, n) -> Gives(c, n) /\ UNCHANGED <<past, line>>
         [] OTHER ->
                /\ now' = [now EXCEPT ![c] = "asks"]
                /\ line' = (IF InTheTurn(c) THEN line ELSE Append(line, c))
                /\ UNCHANGED <<given, past>>
    /\ UNCHANGED <<turn, moved, late>>
\* Where it is counted then.
Asked(c, n) ==
    IF GoesOn(c, n) \/ HasRoom(c, n) THEN Books(c, "room", Holds(c)) ELSE Stay(c)

\* The broker looks at the next packet of a connection. A PUBREL frees its place, once it is whole.
\* What fits in what is left of its own comes whole.
Read(c) ==
    /\ now[c] = "none" /\ sent[c] # <<>> /\ UNCHANGED <<unread, outVars>>
    /\ LET n == Head(sent[c])
           asks == IF Mutation = "the-room-comes-as-the-packet-grows" THEN 1 ELSE Room(n)
       IN CASE n = 0 \/ (n = WithProperties /\ InLane(c, "own") + 1 <= Own) ->
                 /\ place' = [place EXCEPT ![c] = "free"]
                 /\ sent' = [sent EXCEPT ![c] = Tail(@) \o Next1(c)]
                 /\ UNCHANGED <<now, size, given, lane, line, turnVars>> /\ Stay(c)
            [] n \in 1..2 /\ InLane(c, "own") + n <= Own ->
                 /\ lane' = [lane EXCEPT ![c] = Append(@, <<n, "own">>)]
                 /\ sent' = [sent EXCEPT ![c] = Tail(@)]
                 /\ UNCHANGED <<now, size, given, place, line, turnVars>> /\ Stay(c)
            [] n = WithProperties /\ Mutation = "a-long-pubrel-does-not-ask" ->
                 /\ sent' = [sent EXCEPT ![c] = Tail(@)] /\ size' = [size EXCEPT ![c] = n]
                 /\ Gives(c, 1) /\ UNCHANGED <<lane, place, line, turnVars>> /\ Stay(c)
            [] OTHER ->
                 /\ sent' = [sent EXCEPT ![c] = Tail(@)] /\ size' = [size EXCEPT ![c] = n]
                 /\ Ask(c, asks) /\ UNCHANGED <<lane, place>> /\ Asked(c, asks)
    /\ UNCHANGED <<ended, wronged>>
    /\ AtTheEnd

\* The rest of the packet comes. A PUBREL passes those that wait for a place, and frees its own at
\* once: its room goes back.
Arrive(c) ==
    /\ now[c] = "room" /\ UNCHANGED <<unread, outVars>>
    /\ IF given[c] < Room(size[c])
       THEN Ask(c, 1) /\ UNCHANGED <<sent, lane, place, size>> /\ Asked(c, 1)
       ELSE /\ now' = [now EXCEPT ![c] = "none"] /\ size' = [size EXCEPT ![c] = 0]
            /\ given' = [given EXCEPT ![c] = 0]
            /\ IF size[c] = WithProperties
               THEN /\ place' = [place EXCEPT ![c] = "free"]
                    /\ sent' = [sent EXCEPT ![c] = @ \o Next1(c)] /\ UNCHANGED lane
               ELSE /\ lane' = [lane EXCEPT ![c] = Append(@, <<size[c], "room">>)]
                    /\ UNCHANGED <<sent, place>>
            /\ Stay(c)
            /\ IF size[c] = WithProperties
               THEN LET m == Moved(c) IN Turns(IsOver(m, count'), m, line)
               ELSE UNCHANGED <<line, turnVars>>
    /\ UNCHANGED <<ended, wronged>>
    /\ AtTheEnd

-----------------------------------------------------------------------------
\* The line.

Enter(c, to) ==
    /\ now' = [now EXCEPT ![c] = "room"] /\ given' = [given EXCEPT ![c] = @ + Asks(c)]
    /\ UNCHANGED <<sent, size, lane, place, unread, outVars, ended, wronged>>
    /\ Books(c, to, Holds(c))
Serve ==
    /\ look /\ MayServe
    /\ \E c \in {Head(Waiting)} : Enter(c, "room") /\ line' = Without(line, c)
    /\ UNCHANGED turnVars /\ AtTheEnd

Turn ==
    /\ look /\ MayTurn
    /\ \E c \in {line[CHOOSE i \in Candidates : \A j \in Candidates : i <= j]} :
        /\ Enter(c, "room") /\ line' = Without(line, c)
        /\ turn' = c /\ past' = Needs(c) + Left(c) /\ moved' = FALSE /\ late' = FALSE
    /\ AtTheEnd

\* A short packet has room in the reserve, wherever it is in the line.
Lend ==
    /\ look /\ MayLend
    /\ \E c \in {Head(shorts)} :
        Enter(c, "reserve") /\ Turns(IsOver(moved, count'), moved, Without(line, c))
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
    /\ UNCHANGED <<sent, now, size, given, outVars, ended, wronged>>
    /\ Stay(c)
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
    /\ UNCHANGED <<now, size, given, lane, unread, outVars, line, turnVars, ended, wronged>>
    /\ Stay(c) /\ AtTheEnd

-----------------------------------------------------------------------------
\* The clients.

Reads(c) == c \notin OneThread \/ (sent[c] = <<>> /\ now[c] = "none")

\* Such a client reads an answer when it wants, or when its send has returned. A long one gives its
\* room back.
Answer(c) ==
    /\ Reads(c) /\ ~refuses[c]
    /\ UNCHANGED <<now, size, given, lane, outVars, ended, wronged>>
    /\ IF unread[c] > 0
       THEN /\ unread' = [unread EXCEPT ![c] = @ - 1] /\ UNCHANGED place
            /\ Sends(c, Next1(c)) /\ Stay(c)
            /\ Turns(IsOver(moved, count'), moved, line)
       ELSE /\ place[c] \in {"answer", "full"} /\ Answered(c)
            /\ UNCHANGED <<unread, line, turnVars>> /\ Stay(c)
    /\ AtTheEnd

\* It does not read, and its answers fill what is between it and the broker.
Fill(c) ==
    /\ place[c] = "answer" /\ c \notin Qos2 \cup Flooded /\ (c \in Silent \/ ~Reads(c))
    /\ place' = [place EXCEPT ![c] = "full"]
    /\ UNCHANGED <<sent, now, size, given, lane, unread, outVars, line, turnVars, ended, wronged>>
    /\ Stay(c) /\ AtTheEnd

\* What others send to a client fills its socket, and no answer leaves. This may last though the
\* client reads a little from time to time. Once it has read enough, the answers leave.
Refuses(c) ==
    /\ c \in Flooded /\ ~refuses[c] /\ refuses' = [refuses EXCEPT ![c] = TRUE]
    /\ UNCHANGED <<sent, now, size, given, lane, place, unread, ending, line, turnVars, ended,
                   wronged>>
    /\ Stay(c) /\ AtTheEnd
Takes(c) ==
    /\ refuses[c] /\ Reads(c) /\ refuses' = [refuses EXCEPT ![c] = FALSE]
    /\ IF place[c] = "answer" THEN Answered(c) ELSE UNCHANGED <<sent, place>>
    /\ UNCHANGED <<now, size, given, lane, unread, ending, line, turnVars, ended, wronged>>
    /\ Stay(c) /\ AtTheEnd

\* The time of a client passes. One that is silent may act when little of it is left, or never. One
\* that does all it can acts in time, unless it could not. A turn is late after two such times.
Pass(c) ==
    /\ Runs(c) /\ time[c] = "no" /\ c \in Silent
    /\ time' = [time EXCEPT ![c] = "some"] /\ waits' = [waits EXCEPT ![c] = @ + 1]
    /\ IF turn = c /\ c \in Late
       THEN spent' = spent + 1 /\ late' = (late \/ spent > 0)
       ELSE UNCHANGED <<spent, late>>
    /\ UNCHANGED <<sent, now, size, given, lane, place, unread, outVars, line, roomVars, turn, past,
                   moved, excused, passed, look, ended, wronged>>
Over(c) ==
    /\ Runs(c) /\ time[c] # "over" /\ (c \in Silent \/ excused[c])
    /\ time' = [time EXCEPT ![c] = "over"]
    /\ UNCHANGED <<sent, now, size, given, lane, place, unread, outVars, line, roomVars, turnVars,
                   waits, excused, passed, spent, look, ended, wronged>>

\* So does the time of a turn, which is that of a clock. A client that does all it can has asked for
\* its two packets before, unless it had to wait for an answer.
Lateness ==
    /\ turn \in Late /\ ~late /\ late' = TRUE
    /\ turn \in Silent \/ (sent[turn] = <<>> /\ now[turn] = "none")
    /\ UNCHANGED <<sent, now, size, given, lane, place, unread, outVars, line, roomVars, turn, past,
                   moved, timeVars, look, ended, wronged>>

\* A connection ends, and all that it holds goes back. The client comes back with a new one, which
\* has no rank. A takeover is the same.
End(c) ==
    /\ sent' = [sent EXCEPT ![c] = First(c)] /\ now' = [now EXCEPT ![c] = "none"]
    /\ size' = [size EXCEPT ![c] = 0] /\ given' = [given EXCEPT ![c] = 0]
    /\ lane' = [lane EXCEPT ![c] = <<>>] /\ place' = [place EXCEPT ![c] = "free"]
    /\ unread' = [unread EXCEPT ![c] = 0] /\ refuses' = [refuses EXCEPT ![c] = FALSE]
    /\ ending' = [ending EXCEPT ![c] = FALSE]
    /\ Books(c, "room", IF Mutation = "an-end-keeps-the-room" THEN InLane(c, "room") ELSE Holds(c))
    /\ Turns(turn = c \/ IsOver(moved, count'), moved, Without(line, c))
    /\ Looks /\ Times /\ Passes(c)
Leave(c) == ended < Ends /\ ended' = ended + 1 /\ End(c) /\ UNCHANGED wronged

\* In a shortage, a client that had its time is closed. If something waits for it, or if the store
\* has nothing of it, the connection ends at once.
IsWanted(c) == IF part[c] = "reserve" THEN ShortageThere ELSE Shortage
IsClosed(c) ==
    /\ time[c] = "over" /\ Runs(c)
    /\ IsWanted(c) \/ Mutation = "the-end-of-its-time-closes-it"
    /\ wronged' = (wronged \/ c \notin Silent \/ ~IsWanted(c)) /\ UNCHANGED ended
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
    /\ UNCHANGED <<lane, place, unread, refuses>> /\ Stay(c)
    /\ Turns(IsOver(moved, count'), moved, line) /\ AtTheEnd
\* The store has taken all of it, or nothing for a while. The client may have stopped to read since.
Gone(c) ==
    /\ ending[c] /\ (Mutation = "an-end-waits-for-its-client" => ~WaitsForItsClient(c))
    /\ End(c) /\ UNCHANGED <<ended, wronged>>

\* Its turn was not enough. The connection waits in its turn as long as some room can move: a
\* packet arrives, the store has one to admit, or the time of a client runs. It is closed when
\* all the room that is held belongs to connections that wait for room, and whose packets and
\* answers wait for their client. Nobody has room meanwhile, so this comes, or the turn ends. What
\* moves in the reserve, or has left it, gives it nothing.
Moves(c, stuck) ==
    IF now[c] # "asks" THEN InRoom(c)
    ELSE IF stuck \/ part[c] # "room" THEN 0 ELSE Holds(c) - Kept(c)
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
    \/ Serve \/ Turn \/ Lend \/ Lateness \/ Rest
    \/ \E c \in Connections : \/ Read(c) \/ Arrive(c) \/ Admit(c) \/ Commit(c)
                              \/ Answer(c) \/ Fill(c) \/ Pass(c) \/ Over(c)
                              \/ Refuses(c) \/ Takes(c)
                              \/ Leave(c) \/ Close(c) \/ EndsLater(c) \/ Gone(c) \/ TooMuch(c)

\* The broker and the store do what they can in the end, and so do the clients that are not
\* silent. Time that is used stays used, and shortages come and go: strong fairness for these two.
Fair ==
    /\ WF_vars(Serve \/ Turn) /\ WF_vars(Lend)
    /\ \A c \in Connections \ Slow : WF_vars(Admit(c))
    /\ \A c \in Connections :
        /\ WF_vars(Read(c)) /\ WF_vars(Commit(c))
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
    /\ part \in [Connections -> {"room", "reserve", "left"}]
    /\ \A c \in Connections : part[c] = "left" => now[c] = "asks"
    /\ turn \in Connections \cup {0} /\ (turn = 0) = (past = 0) /\ (moved \/ late => turn # 0)

\* Whoever asks for room is in the line once, or goes on in its turn.
OneRankEach ==
    /\ Cardinality({line[i] : i \in 1..Len(line)}) = Len(line)
    /\ \A c \in Connections : InLine(c) = (now[c] = "asks" /\ turn # c)
    /\ Cardinality({shorts[i] : i \in 1..Len(shorts)}) = Len(shorts)
    /\ \A c \in Connections :
        (\E i \in 1..Len(shorts) : shorts[i] = c) = (now[c] = "asks" /\ MayEnter(c))

\* A packet that has room has all its room.
WhoHasRoomCanEnd ==
    \A c \in Connections : given[c] = (IF now[c] = "room" THEN Room(size[c]) ELSE 0)

\* The connection in turn has something to do with it.
AnEmptyTurnIsOver == turn # 0 => InRoom(turn) > 0

\* The account is what the connections hold: all the room comes back.
AllTheRoomComesBack ==
    /\ count = Total([c \in Connections |-> InRoom(c)], Connections)
    /\ lent = Total([c \in Connections |-> InReserve(c)], Connections)

\* The limit is passed by one connection, by two of the longest packets at most.
WithinTheLimit == count + lent <= Limit + Reserve + past /\ lent <= Reserve
TheWorstSum == count + lent <= Limit + Reserve + 2 * Longest
\* So is what the broker has of them all, with the long answers that nobody reads.
AllThatIsHeldIsBounded ==
    Total([c \in Connections |-> InLane(c, "room") + given[c] + unread[c]], Connections)
        <= Limit + Reserve + 2 * Longest

\* The reserve has short packets alone, and nothing that waits for the client of a connection that
\* is not read.
OnlyWhatGoesOnIsInTheReserve ==
    \A c \in Connections :
        part[c] = "reserve" =>
            Holds(c) <= Short /\ (now[c] = "asks" => ~Stuck(c) /\ Holds(c) = InLane(c, "room"))

\* There is a shortage when somebody is closed, and that one is a client that did nothing in its
\* time, or the connection in turn when no room can come back otherwise.
NobodyIsWronged == ~wronged

\* However a client goes about it, its packets wait for it no longer than its time for each room
\* that it has while somebody waits.
OneTimeForEachRoom == \A c \in Connections : waits[c] <= 1

\* A client keeps its turn for the time of a turn, and that of its last packet, whatever it sends.
OneTimeForATurn == spent <= 2

\* No client that does all it can is closed (only if no client has more under way than its place
\* and its turn can bring to an end).
NobodyIsClosedInVain == \A c \in Connections \ Silent : ~InVain(c)
\* Beside clients that have more under way than that, and whose PUBRELs ask for room, nobody else
\* is closed so, if it sends at QoS 1, or no more at QoS 2 than its places.
NobodyElseIsClosedInVain ==
    \A c \in Connections \ (Qos2 \cap LongPubrel) : ~InVain(c)

\* What can be done for those that wait is about to be done.
NobodyIsMissed == MayDo => look

\* Whoever asks for room has some in the end.
WhoWaitsIsServed == \A c \in Connections : now[c] = "asks" ~> now[c] # "asks"

\* A short packet has some though the store never takes the long ones, unless what has left the
\* reserve is missing there for ever.
WhoIsShortIsServed ==
    \A c \in Connections :
        now[c] = "asks" /\ IsShort(c) ~> now[c] # "asks" \/ [](MissingOfThem(c) > 0)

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
NoShortPacketWaitsWitness ==
    ~(\E c \in Connections : now[c] = "asks" /\ IsShort(c) /\ MissingOfThem(c) >= Reserve)
NothingLeavesTheReserveWitness == ~(\E c \in Connections : part[c] = "left" /\ count > Limit)
NoShortPacketBesideATurnWitness ==
    ~(turn # 0 /\ count > Limit /\ \E c \in Connections : part[c] = "reserve")
NoOverdueClientIsKeptWitness ==
    ~(\E c \in Connections : time[c] = "over" /\ Runs(c) /\ ~Shortage)
=============================================================================
