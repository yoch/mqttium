--------------------------- MODULE MAnswerConnection ---------------------------
(****************************************************************************)
(* The connection that gets the answer to a message of a client.            *)
(*                                                                          *)
(* One client with a stored session, one Packet Identifier. The client sends *)
(* a message, and the store takes its time. The client may leave and come   *)
(* back meanwhile. It then sends a copy of what has no answer yet           *)
(* (MQTT-4.4.0-1), and the store may answer before that copy, after it, or   *)
(* never.                                                                   *)
(*                                                                          *)
(* A client may use the identifier again as soon as it has read the answer. *)
(* So an answer that it reads for a packet that it sent on an earlier        *)
(* connection frees the identifier while the copy is still on its way.      *)
(* The broker then takes the next message for a copy, and drops it.         *)
(*                                                                          *)
(* The rule: an answer goes only to the connection that carried the packet   *)
(* that it answers, and a copy takes the answer with it.                    *)
(****************************************************************************)
EXTENDS Naturals, Sequences

CONSTANTS
    Qos,          \* 1 | 2
    Messages,     \* the client sends 1..Messages, one after the other
    Connections,  \* it connects this many times at most
    SkipsCopies,  \* BOOLEAN: it may come back and send no copy
    WaitsForFirstAnswer,  \* BOOLEAN: it cannot come back before the store said something
    Mutation

ASSUME Qos \in {1, 2} /\ Messages \in Nat \ {0} /\ Connections \in Nat \ {0}
ASSUME {SkipsCopies, WaitsForFirstAnswer} \subseteq BOOLEAN
ASSUME Mutation \in {
    "none",
    "AnswerGoesToTheCurrentConnection",  \* every answer of the store
    "PubrecGoesToTheCurrentConnection",
    "PubcompGoesToTheCurrentConnection",
    "CopyDoesNotTakeTheAnswer",          \* of a PUBLISH
    "PubrelCopyDoesNotTakeTheAnswer",
    "LateCopyGetsNoPubrec"}

VARIABLES
    \* The client.
    here,        \* it is connected
    conn,        \* its last connection
    next,        \* the message that it sends, or sends next
    step,        \* "idle" | "sent" (waits for PUBACK or PUBREC) | "released" (for PUBCOMP)
    owes,        \* it came back and has not sent its copy yet
    done,        \* the messages that it takes for delivered
    \* The connection, both ways. What is on its way is lost with it.
    up, down,
    \* The broker.
    slot,        \* the exchange of the identifier
    stored,      \* how many times each message was stored
    \* What went wrong.
    stray,       \* the client took the answer to one message for the answer to another
    refused,     \* the broker saw a protocol error
    \* What happened, for the witnesses only.
    joined,      \* a copy joined a command under way
    skipped      \* the client sent no copy

client == <<here, conn, next, step, owes, done>>
wires  == <<up, down>>
broker == <<slot, stored>>
wrong  == <<stray, refused>>
seen   == <<joined, skipped>>
vars   == <<client, wires, broker, wrong, seen>>

NoSlot == [phase |-> "none", msg |-> 0, from |-> 0, told |-> FALSE]
Packet(kind, m) == [kind |-> kind, msg |-> m]

Init ==
    /\ here = TRUE /\ conn = 1 /\ next = 1 /\ step = "idle" /\ owes = FALSE
    /\ done = {}
    /\ up = <<>> /\ down = <<>>
    /\ slot = NoSlot
    /\ stored = [m \in 1..Messages |-> 0]
    /\ stray = FALSE /\ refused = FALSE
    /\ joined = FALSE /\ skipped = FALSE

----------------------------------------------------------------------------
(* The client *)

Send ==
    /\ here /\ step = "idle" /\ next <= Messages
    /\ up' = Append(up, Packet("PUBLISH", next))
    /\ step' = "sent"
    /\ UNCHANGED <<here, conn, next, owes, done, down, broker, wrong, seen>>

Leave ==
    /\ here /\ conn < Connections
    /\ here' = FALSE /\ owes' = FALSE
    /\ up' = <<>> /\ down' = <<>>
    /\ UNCHANGED <<conn, next, step, done, broker, wrong, seen>>

Return ==
    /\ ~here
    /\ WaitsForFirstAnswer => (slot.phase \notin {"storing", "releasing"} \/ slot.told)
    /\ here' = TRUE /\ conn' = conn + 1
    /\ owes' = (step # "idle")
    /\ UNCHANGED <<next, step, done, wires, broker, wrong, seen>>

SendCopy ==
    /\ here /\ owes
    /\ up' = Append(up, Packet(IF step = "sent" THEN "PUBLISH" ELSE "PUBREL", next))
    /\ owes' = FALSE
    /\ UNCHANGED <<here, conn, next, step, done, down, broker, wrong, seen>>

SkipCopy ==
    /\ SkipsCopies
    /\ here /\ owes
    /\ owes' = FALSE /\ skipped' = TRUE
    /\ UNCHANGED <<here, conn, next, step, done, wires, broker, wrong, joined>>

Finish ==
    /\ done' = done \cup {next}
    /\ next' = next + 1 /\ step' = "idle" /\ owes' = FALSE

\* `msg` of a packet is not on the wire: a client knows its identifier only.
\* The client reads it nowhere but in `stray`.
ReadAnswer ==
    /\ here /\ down # <<>>
    /\ LET p == Head(down) IN
       /\ down' = Tail(down)
       /\ stray' = (stray \/ (step # "idle" /\ p.msg # next))
       /\ CASE step = "idle" -> UNCHANGED <<next, step, owes, done, up>>
            [] step # "idle" /\ p.kind \in {"PUBACK", "PUBCOMP"} -> Finish /\ UNCHANGED up
            \* It answers each PUBREC (MQTT-4.3.3-4).
            [] step # "idle" /\ p.kind = "PUBREC" ->
                 /\ step' = "released" /\ owes' = FALSE
                 /\ up' = Append(up, Packet("PUBREL", next))
                 /\ UNCHANGED <<next, done>>
    /\ UNCHANGED <<here, conn, broker, refused, seen>>

----------------------------------------------------------------------------
(* The broker *)

Answer(kind, m) == down' = Append(down, Packet(kind, m))

\* The packet `p` arrives, and the exchange of its identifier is in `slot`.
ReadPublish(p) ==
    CASE slot.phase = "none" ->
           /\ slot' = [phase |-> "storing", msg |-> p.msg, from |-> conn, told |-> FALSE]
           /\ UNCHANGED <<down, refused, joined>>
      \* A copy: no command and no answer of its own.
      [] slot.phase = "storing" ->
           /\ slot' = IF Mutation = "CopyDoesNotTakeTheAnswer" THEN slot
                      ELSE [slot EXCEPT !.from = conn]
           /\ joined' = TRUE
           /\ UNCHANGED <<down, refused>>
      [] slot.phase = "stored" ->
           /\ IF Mutation = "LateCopyGetsNoPubrec" THEN UNCHANGED down
              ELSE Answer("PUBREC", slot.msg)
           /\ UNCHANGED <<slot, refused, joined>>
      [] slot.phase = "releasing" ->
           /\ refused' = TRUE
           /\ UNCHANGED <<slot, down, joined>>

ReadPubrel(p) ==
    CASE slot.phase = "none" ->
           /\ Answer("PUBCOMP", p.msg)
           /\ UNCHANGED <<slot, refused, joined>>
      [] slot.phase = "storing" ->
           /\ refused' = TRUE
           /\ UNCHANGED <<slot, down, joined>>
      [] slot.phase = "stored" ->
           /\ slot' = [slot EXCEPT !.phase = "releasing", !.from = conn, !.told = FALSE]
           /\ UNCHANGED <<down, refused, joined>>
      [] slot.phase = "releasing" ->
           /\ slot' = IF Mutation = "PubrelCopyDoesNotTakeTheAnswer" THEN slot
                      ELSE [slot EXCEPT !.from = conn]
           /\ joined' = TRUE
           /\ UNCHANGED <<down, refused>>

ReadPacket ==
    /\ here /\ up # <<>>
    /\ up' = Tail(up)
    /\ LET p == Head(up) IN
       IF p.kind = "PUBLISH" THEN ReadPublish(p) ELSE ReadPubrel(p)
    /\ UNCHANGED <<client, stored, stray, skipped>>

\* An answer of the store leaves, or nothing does.
Tell(kind) ==
    IF /\ here
       /\ \/ slot.from = conn
          \/ Mutation = "AnswerGoesToTheCurrentConnection"
          \/ Mutation = "PubrecGoesToTheCurrentConnection" /\ kind = "PUBREC"
          \/ Mutation = "PubcompGoesToTheCurrentConnection" /\ kind = "PUBCOMP"
    THEN Answer(kind, slot.msg)
    ELSE UNCHANGED down

Stored ==
    /\ slot.phase = "storing"
    /\ stored' = [stored EXCEPT ![slot.msg] = @ + 1]
    /\ IF Qos = 1
       THEN Tell("PUBACK") /\ slot' = NoSlot
       ELSE Tell("PUBREC") /\ slot' = [slot EXCEPT !.phase = "stored", !.told = FALSE]
    /\ UNCHANGED <<client, up, wrong, seen>>

Released ==
    /\ slot.phase = "releasing"
    /\ Tell("PUBCOMP") /\ slot' = NoSlot
    /\ UNCHANGED <<client, up, stored, wrong, seen>>

\* The store cannot tell what became of the command. The broker asks again, and
\* `Stored` or `Released` comes later, or never.
Unknown ==
    /\ slot.phase \in {"storing", "releasing"} /\ ~slot.told
    /\ slot' = [slot EXCEPT !.told = TRUE]
    /\ UNCHANGED <<client, wires, stored, wrong, seen>>

----------------------------------------------------------------------------

\* The client has nothing more to do, or it waits for an answer that it did not ask for again.
Over ==
    /\ here /\ up = <<>> /\ down = <<>> /\ ~owes
    /\ slot.phase \in {"none", "stored"}
    /\ next > Messages \/ skipped
    /\ UNCHANGED vars

Next ==
    \/ Send
    \/ Leave
    \/ Return
    \/ SendCopy
    \/ SkipCopy
    \/ ReadAnswer
    \/ ReadPacket
    \/ Stored
    \/ Released
    \/ Unknown
    \/ Over

Spec == Init /\ [][Next]_vars

\* The client goes on, and each outcome is known one day.
FairSpec ==
    /\ Spec
    /\ WF_vars(Send) /\ WF_vars(Return) /\ WF_vars(SendCopy) /\ WF_vars(ReadAnswer)
    /\ WF_vars(ReadPacket) /\ WF_vars(Stored) /\ WF_vars(Released)

----------------------------------------------------------------------------

TypeOK ==
    /\ here \in BOOLEAN /\ conn \in 1..Connections /\ next \in 1..(Messages + 1)
    /\ step \in {"idle", "sent", "released"} /\ owes \in BOOLEAN
    /\ done \subseteq 1..Messages
    /\ slot.phase \in {"none", "storing", "stored", "releasing"}
    /\ slot.from \in 0..Connections
    /\ \A m \in 1..Messages : stored[m] \in 0..Connections

\* What the client takes for delivered is stored.
DoneIsStored == \A m \in done : stored[m] > 0

\* The same, less what is still on its way: what breaks this is lost for good.
NothingIsLost ==
    \A m \in done : \/ stored[m] > 0
                    \/ slot.phase = "storing" /\ slot.msg = m
                    \/ \E i \in 1..Len(up) : up[i].msg = m /\ up[i].kind = "PUBLISH"

\* Each answer that the client reads speaks of the message that it waits for.
AnswerMeetsItsMessage == ~stray

\* QoS 2 stores once, whatever the copies.
StoredOnce == Qos = 2 => \A m \in 1..Messages : stored[m] <= 1

\* A client that keeps to the protocol is not refused.
NothingIsRefused == ~refused

\* At QoS 1 nothing stays in the broker once the store has answered.
NothingIsLeft == Qos = 1 => slot.phase \in {"none", "storing"}

EachMessageIsDone == <>(done = 1..Messages)

\* The situations that must be reached.
NoCopyJoinsWitness == ~(joined /\ done = 1..Messages)
NoMessageIsStoredTwiceWitness == ~(\E m \in 1..Messages : stored[m] = 2 /\ m \in done)
NoThirdConnectionWitness == ~(conn = 3 /\ joined /\ done = 1..Messages)
NoIdentifierStaysTakenWitness ==
    ~(skipped /\ slot.phase = "stored" /\ up = <<>> /\ down = <<>> /\ here /\ ~owes)
=============================================================================
