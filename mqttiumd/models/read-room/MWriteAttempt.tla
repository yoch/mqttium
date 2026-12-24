--------------------------- MODULE MWriteAttempt ----------------------------
(***************************************************************************)
(* Which client is closed as silent while a read of the stored messages    *)
(* has no room. MReadRoom says when; here is how a client that takes       *)
(* nothing is told from one that reads, and how soon.                      *)
(*                                                                         *)
(* A client that reads is not always seen to. The system says that a       *)
(* socket takes bytes again only once a good part of its buffer has left:  *)
(* until then only a write shows that the client took some. The network    *)
(* thread makes the writes, when it can. So the owner closes nobody. While *)
(* there is no room it looks at the clients again and again. Each has a    *)
(* time to take something, from the first look that sees it. Once it is    *)
(* over, one that no write has shown to take bytes is to try once more. At *)
(* the next look the owner asks for the end of those that still show       *)
(* nothing, no more of them than it needs. The network thread then tries   *)
(* to write to each of these again, and judges by this attempt: one that   *)
(* takes bytes is spared, one that takes none is closed. The owner sees    *)
(* who was spared, and asks others.                                        *)
(*                                                                         *)
(* The code before asked for the attempt, and closed the client itself a   *)
(* little later, whatever the network thread had done. If room came in     *)
(* between, what it knew of the client stayed, and the attempt with it.    *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Clients,        \* those that hold room, a set of numbers
    Looks,          \* how many looks the time of a client lasts
    Mutation        \* "none", or the one rule left out

Mutations == {
    "none",
    "an-old-attempt-counts",
    "a-request-counts",
    "nobody-is-spared",
    "a-spared-client-is-awaited",
    "a-time-starts-again-at-each-look",
    "the-lowest-is-asked-first"
}

VARIABLES
    lack,           \* BOOLEAN: a read waits, and has no room; the end of one client gives it
    state,          \* [Clients -> what the owner did last: "new", "timed": its time has begun,
                    \* "tried", "asked" to end; or "closed"]
    age,            \* [Clients -> how many looks since its time began, Looks at most]
    order,          \* the clients, the one whose time began first before the others
    todo,           \* the clients whose attempt is asked for and still to come
    hidden,         \* the clients that took bytes that no write has shown
    shown,          \* those that a write has shown to take bytes since their time began
    took,           \* history: the clients that took bytes since their time began
    quiet           \* history: [Clients -> how many looks have found it silent, one after the
                    \* other, while no answer to a request was awaited]
vars == <<lack, state, age, order, todo, hidden, shown, took, quiet>>

In(S) == {c \in Clients : state[c] \in S}
Among(S) == [i \in 1..Cardinality(S) |-> CHOOSE c \in S : Cardinality({d \in S : d < c}) = i - 1]

Init ==
    /\ Mutation \in Mutations
    /\ lack = FALSE /\ state = [c \in Clients |-> "new"] /\ age = [c \in Clients |-> 0]
    /\ order = Among(Clients)
    /\ todo = {} /\ hidden = {} /\ shown = {} /\ took = {} /\ quiet = [c \in Clients |-> 0]

-----------------------------------------------------------------------------
\* A read has no room. It gets some, whatever gives it back.
NoRoom == ~lack /\ lack' = TRUE /\ UNCHANGED <<state, age, order, todo, hidden, shown, took, quiet>>
Room ==
    /\ lack /\ lack' = FALSE /\ quiet' = [c \in Clients |-> 0]
    /\ UNCHANGED <<state, age, order, todo, hidden, shown, took>>

\* A client takes bytes.
Take(c) ==
    /\ state[c] # "closed" /\ hidden' = hidden \cup {c} /\ took' = took \cup {c}
    /\ quiet' = [quiet EXCEPT ![c] = 0]
    /\ UNCHANGED <<lack, state, age, order, todo, shown>>

\* The owner looks at all the clients. The answer of those that were asked is awaited until a
\* write shows that they took bytes.
Awaited == {c \in In({"asked"}) : c \notin shown \/ Mutation = "a-spared-client-is-awaited"}
IsOver(c) == age[c] + 1 >= Looks
Begins(c) ==
    \/ state[c] = "new"
    \/ c \notin Awaited /\ IsOver(c) /\ c \in shown
    \/ Mutation = "a-time-starts-again-at-each-look" /\ state[c] = "timed"
IsSilent(c) == state[c] \in {"timed", "tried"} /\ IsOver(c) /\ ~Begins(c)
\* The end of one client gives the room: nobody is asked while an answer is awaited. Of those
\* that took nothing the first is the one whose time began first.
First(S) ==
    LET waits == IF Mutation = "the-lowest-is-asked-first" THEN Among(S)
                 ELSE SelectSeq(order, LAMBDA c : c \in S)
    IN IF Awaited # {} \/ S = {} THEN {} ELSE {waits[1]}
Look ==
    /\ lack
    /\ LET try == {c \in Clients : IsSilent(c) /\ state[c] = "timed"}
           end == First({c \in Clients : IsSilent(c) /\ state[c] = "tried"})
           \* The code before: the owner closes who was tried, however long ago; or whether
           \* the attempt has taken place or not.
           closes == CASE Mutation = "an-old-attempt-counts" -> end \ todo
                       [] Mutation = "a-request-counts" -> end
                       [] OTHER -> {}
           asks == IF Mutation \in {"an-old-attempt-counts", "a-request-counts"} THEN {} ELSE end
           begin == {c \in Clients : state[c] # "closed" /\ Begins(c)}
       IN /\ state' = [c \in Clients |-> CASE c \in begin -> "timed" [] c \in try -> "tried"
                                           [] c \in asks -> "asked" [] c \in closes -> "closed"
                                           [] OTHER -> state[c]]
          /\ age' = [c \in Clients |-> IF c \in begin \cup closes THEN 0
                                       ELSE IF IsOver(c) THEN Looks ELSE age[c] + 1]
          /\ order' = SelectSeq(order, LAMBDA c : c \notin begin) \o Among(begin)
          /\ todo' = (todo \cup try \cup asks) \ closes
          /\ hidden' = hidden \ closes /\ shown' = shown \ begin
          /\ took' = took \ begin
          /\ quiet' = [c \in Clients |->
                          CASE state'[c] \in {"asked", "closed"} -> 0
                            [] Awaited # {} -> quiet[c]
                            [] c \in hidden \cup shown -> 0
                            [] OTHER -> quiet[c] + 1]
    /\ UNCHANGED lack

\* The network thread tries to write: when it is asked to, whether there is room again or not,
\* or when the system says that the socket takes bytes. If the client was asked to end it
\* judges.
Attempt(c) ==
    /\ c \in todo \cup hidden
    /\ LET ends == /\ state[c] = "asked" /\ c \in todo
                   /\ c \notin hidden \cup shown \/ Mutation = "nobody-is-spared"
       IN /\ state' = [state EXCEPT ![c] = IF ends THEN "closed" ELSE @]
          /\ shown' = IF ends THEN shown \ {c} ELSE shown \cup ({c} \cap hidden)
          /\ age' = [age EXCEPT ![c] = IF ends THEN 0 ELSE @]
    /\ todo' = todo \ {c} /\ hidden' = hidden \ {c}
    /\ UNCHANGED <<lack, order, took, quiet>>

Next ==
    \/ NoRoom \/ Room \/ Look
    \/ \E c \in Clients : Take(c) \/ Attempt(c)

\* The owner looks, and the network thread does what it is asked, all in the end. That a
\* client takes bytes, or that the system tells of it, may never come.
Fair == WF_vars(Look) /\ \A c \in Clients : WF_vars(c \in todo /\ Attempt(c))
Spec == Init /\ [][Next]_vars /\ Fair

-----------------------------------------------------------------------------
\* Properties

TypeOK ==
    /\ lack \in BOOLEAN /\ age \in [Clients -> 0..Looks]
    /\ state \in [Clients -> {"new", "timed", "tried", "asked", "closed"}]
    /\ Len(order) = Cardinality(Clients) /\ Clients = {order[i] : i \in 1..Len(order)}
    /\ hidden \cup shown \cup todo \subseteq Clients \ In({"closed"}) /\ took \subseteq Clients

\* No client that took bytes since its time began is closed as silent: so none that took some
\* since the request.
WhoReadsIsNotClosed == took \cap In({"closed"}) = {}

\* A client that takes nothing is asked to end at a bounded number of looks after the first
\* that sees it: its time, one look to try, and one for each of the others that is asked
\* before it and spared. Those made while an answer is awaited are not counted.
ASilentOneIsAskedSoon == \A c \in Clients : quiet[c] <= Looks + Cardinality(Clients)

\* A client that takes nothing any more is closed, if there is no room for ever.
TheSilentAreClosed ==
    \A c \in Clients : <>[](lack /\ c \notin hidden) => <>(state[c] = "closed")

-----------------------------------------------------------------------------
\* Reach witnesses

\* A client is closed, and another one is asked to end though it took bytes, which nothing
\* has shown yet.
NoReaderIsAskedToEndWitness ==
    ~(In({"closed"}) # {} /\ In({"asked"}) \cap hidden # {})

=============================================================================
