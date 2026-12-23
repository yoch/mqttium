--------------------------- MODULE MWriteAttempt ----------------------------
(***************************************************************************)
(* Which client is closed as silent while a read of the stored messages    *)
(* has no room. MReadRoom says when; here is how a client that takes       *)
(* nothing is told from one that reads.                                    *)
(*                                                                         *)
(* A client that reads is not always seen to. The system says that a       *)
(* socket takes bytes again only once a good part of its buffer has left:  *)
(* until then only a write shows that the client took some. The network    *)
(* thread makes the writes, when it can. So the owner closes nobody: once  *)
(* the note has its age and there is still no room, it asks for the end of *)
(* the clients that no write has shown to take bytes since the note. The   *)
(* network thread then tries to write to each of them once more, and       *)
(* judges by this attempt: one that takes bytes is spared, one that takes  *)
(* none is closed. The owner sees who was spared, and counts no more on    *)
(* its end.                                                                *)
(*                                                                         *)
(* The code before asked for the attempt, and closed the client itself a   *)
(* little later, whatever the network thread had done. If room came in     *)
(* between, the note stayed, and the attempt with it.                      *)
(***************************************************************************)
EXTENDS FiniteSets

CONSTANTS
    Clients,        \* those that hold room when the note is taken
    Mutation        \* "none", or the one rule left out

Mutations == {
    "none",
    "an-old-attempt-counts",
    "a-request-counts",
    "nobody-is-spared",
    "a-spared-client-is-awaited"
}

VARIABLES
    lack,           \* BOOLEAN: a read waits, and has no room
    aged,           \* BOOLEAN: the note has its age
    state,          \* [Clients -> what the owner knows of it: "named" by the note; "seen" to
                    \* take bytes since; "asked" to end; "closed". In the code before "tried":
                    \* the attempt that was asked showed nothing. With a rule left out
                    \* "awaited": it was spared, and the owner does not see it]
    hidden,         \* the clients that took bytes that no write has shown
    took            \* history: the clients that took bytes since the note that named them, or
                    \* by which they were asked
vars == <<lack, aged, state, hidden, took>>

In(S) == {c \in Clients : state[c] \in S}

\* A note that has its age and names nobody is the same as none.
Init ==
    /\ Mutation \in Mutations
    /\ lack = FALSE /\ aged = TRUE /\ state = [c \in Clients |-> "seen"]
    /\ hidden = {} /\ took = {}

-----------------------------------------------------------------------------
\* A read has no room. It gets some, whatever gives it back.
NoRoom == ~lack /\ lack' = TRUE /\ UNCHANGED <<aged, state, hidden, took>>
Room == lack /\ lack' = FALSE /\ UNCHANGED <<aged, state, hidden, took>>

\* A note is taken when the last one leaves nobody to ask. Who was asked stays so.
Note ==
    /\ lack /\ aged /\ In({"seen", "asked"}) # {} /\ In({"named", "tried", "awaited"}) = {}
    /\ aged' = FALSE
    /\ state' = [c \in Clients |-> IF state[c] = "seen" THEN "named" ELSE state[c]]
    /\ took' = took \cap In({"asked"})
    /\ UNCHANGED <<lack, hidden>>

\* Time passes, enough of it for a client that reads to take bytes. The clients S do. In the
\* code before, the owner closed those that were tried first, unless room had come.
Time(S) ==
    /\ S \cap In({"closed"}) = {} /\ (lack => In({"tried"}) = {})
    /\ aged' = TRUE /\ hidden' = hidden \cup S /\ took' = took \cup S
    /\ UNCHANGED <<lack, state>>

\* The owner asks for the end of a client that was not seen to take bytes since the note.
Ask(c) ==
    /\ lack /\ aged /\ state[c] = "named"
    /\ state' = [state EXCEPT ![c] = "asked"]
    /\ UNCHANGED <<lack, aged, hidden, took>>

\* The network thread tries to write: when it is asked to, whether there is room again or not,
\* or when the system says that the socket takes bytes. If it was asked it judges.
Judged(c) ==
    CASE state[c] # "asked" -> "seen"
      [] Mutation = "nobody-is-spared" -> "closed"
      [] c \in hidden -> IF Mutation = "a-spared-client-is-awaited" THEN "awaited" ELSE "seen"
      [] Mutation \in {"an-old-attempt-counts", "a-request-counts"} -> "tried"
      [] OTHER -> "closed"
Attempt(c) ==
    /\ state[c] = "asked" \/ c \in hidden
    /\ state' = [state EXCEPT ![c] = IF @ = "awaited" THEN @ ELSE Judged(c)]
    /\ hidden' = hidden \ {c}
    /\ UNCHANGED <<lack, aged, took>>

\* The code before: the owner closes who was tried, however long ago; or who was asked,
\* whether it was tried or not.
OwnerCloses(c) ==
    /\ lack /\ state[c] = CASE Mutation = "an-old-attempt-counts" -> "tried"
                            [] Mutation = "a-request-counts" -> "asked"
                            [] OTHER -> "nobody"
    /\ state' = [state EXCEPT ![c] = "closed"] /\ hidden' = hidden \ {c}
    /\ UNCHANGED <<lack, aged, took>>

Next ==
    \/ NoRoom \/ Room \/ Note
    \/ \E S \in SUBSET Clients : Time(S)
    \/ \E c \in Clients : Ask(c) \/ Attempt(c) \/ OwnerCloses(c)

\* The note gets its age, the owner looks, and the network thread does what it is asked, all
\* in the end. That a client takes bytes, or that the system tells of it, may never come.
Fair ==
    /\ WF_vars(Note) /\ WF_vars(~aged /\ \E S \in SUBSET Clients : Time(S))
    /\ \A c \in Clients : WF_vars(Ask(c)) /\ WF_vars(state[c] = "asked" /\ Attempt(c))
Spec == Init /\ [][Next]_vars /\ Fair

-----------------------------------------------------------------------------
\* Properties

TypeOK ==
    /\ lack \in BOOLEAN /\ aged \in BOOLEAN
    /\ state \in [Clients -> {"named", "seen", "asked", "closed"}]
    /\ hidden \subseteq Clients \ In({"closed"}) /\ took \subseteq Clients

\* No client that took bytes since the note is closed as silent: so none that took some since
\* the request.
WhoReadsIsNotClosed == took \cap In({"closed"}) = {}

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
