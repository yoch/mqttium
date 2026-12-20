----------------------------- MODULE MConnectHeap -----------------------------
(***************************************************************************)
(* MConnectHeap: the selection of the due taken CONNECTs at the top of a   *)
(* turn (PeerDeadlines::take_due_connects, pass 1 of the CONNECT budget),  *)
(* from the connection deadline index, a heap of mixed entries (CONNECT    *)
(* entries and entries of other kinds, Keep Alive, close-flush fallback,   *)
(* read deferral). The pass pops the entries due at `Now` in heap order.   *)
(* Another kind goes back unfired at its instant. A CONNECT entry is       *)
(* revalidated against its peer (deadline_of): no longer owed (a closing   *)
(* peer, or one answered: a success CONNACK queued in an earlier turn      *)
(* cleared pending while its armed entry stayed at the old instant) it is  *)
(* dropped; moved later (a takeover extension: the entry is stale) it goes *)
(* back at its actual instant; a CONNECT not yet taken goes back at its    *)
(* instant; a taken one is selected. Entries set aside go back when the    *)
(* pass ends. The overdue set is computed from the peers' state,           *)
(* independently of the heap.                                              *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Mutation,       \* "none", "stop_at_head", "no_revalidate", "no_answer_check", "drop_stash", "drop_stale"
    AllowMissing,   \* a taken, owed CONNECT may have no entry (index maintenance lost it)
    AllowStale      \* a CONNECT entry may be earlier than its peer's actual instant

ASSUME Mutation \in {"none", "stop_at_head", "no_revalidate", "no_answer_check", "drop_stash",
                     "drop_stale"}

Peers == {1, 2}
Now == 2
Instants == 0..3

VARIABLES
    peer,       \* each peer: taken, closing, answered, actual CONNECT instant (fixed)
    heap,       \* the deadline index: entries [peer, kind, at]
    stash,      \* due entries set aside by the pass
    latched,    \* peers selected by the pass
    phase,      \* "pop" or "done"
    orig        \* the heap before the pass (ghost)

vars == <<peer, heap, stash, latched, phase, orig>>

Entry(i, k, t) == [peer |-> i, kind |-> k, at |-> t]

\* deadline_of for a CONNECT: owed while no closing reply and pending or
\* not connected (unanswered).
Owed(pr) == ~pr.closing /\ ~pr.answered

\* The CONNECT entries a peer may have: owed, at its instant, earlier
\* (stale), or none (missing); no longer owed, its armed entry at any
\* earlier instant, or none.
ConnectEntries(i, pr) ==
    IF ~Owed(pr) THEN {{}} \cup {{Entry(i, "connect", t)} : t \in 0..pr.at}
    ELSE {{Entry(i, "connect", pr.at)}}
         \cup (IF AllowStale THEN {{Entry(i, "connect", t)} : t \in 0..pr.at} ELSE {})
         \cup (IF AllowMissing /\ pr.taken THEN {{}} ELSE {})

OtherEntries(i) == {{}} \cup {{Entry(i, "other", t)} : t \in Instants}

Init ==
    /\ peer \in {pp \in [Peers -> [taken : BOOLEAN, closing : BOOLEAN, answered : BOOLEAN,
                                    at : Instants]] :
                 \A i \in Peers : pp[i].answered => pp[i].taken}
    /\ \E c1 \in ConnectEntries(1, peer[1]), c2 \in ConnectEntries(2, peer[2]),
          o1 \in OtherEntries(1), o2 \in OtherEntries(2) :
           heap = c1 \cup c2 \cup o1 \cup o2
    /\ orig = heap
    /\ stash = {}
    /\ latched = {}
    /\ phase = "pop"

Due == {e \in heap : e.at <= Now}
\* The heap's head among the due entries (ties in either order).
Heads == {e \in Due : \A d \in Due : e.at <= d.at}

\* The pass stops at a head of another kind (mutation stop_at_head).
Stopped == Mutation = "stop_at_head" /\ \E e \in Heads : e.kind = "other"

\* One due entry popped (take_due_connects). Mutations: no_answer_check
\* takes a taken, non-closing peer as owed; no_revalidate selects without
\* comparing the actual instant; drop_stale drops a moved entry.
Pop ==
    /\ phase = "pop"
    /\ ~Stopped
    /\ \E e \in Heads :
        LET pr == peer[e.peer]
            owed == IF Mutation = "no_answer_check" THEN ~pr.closing ELSE Owed(pr)
        IN
        IF e.kind = "other"
        THEN /\ stash' = stash \cup {e}
             /\ heap' = heap \ {e}
             /\ UNCHANGED latched
        ELSE IF ~owed
        THEN /\ heap' = heap \ {e}
             /\ UNCHANGED <<stash, latched>>
        ELSE IF pr.at > Now /\ Mutation /= "no_revalidate"
        THEN /\ heap' = IF Mutation = "drop_stale" THEN heap \ {e}
                        ELSE (heap \ {e}) \cup {Entry(e.peer, "connect", pr.at)}
             /\ UNCHANGED <<stash, latched>>
        ELSE IF ~pr.taken
        THEN /\ stash' = stash \cup {e}
             /\ heap' = heap \ {e}
             /\ UNCHANGED latched
        ELSE /\ latched' = latched \cup {e.peer}
             /\ heap' = heap \ {e}
             /\ UNCHANGED stash
    /\ UNCHANGED <<peer, phase, orig>>

\* The pass ends: the entries set aside go back into the heap.
Restore ==
    /\ phase = "pop"
    /\ Due = {} \/ Stopped
    /\ heap' = IF Mutation = "drop_stash" THEN heap ELSE heap \cup stash
    /\ stash' = {}
    /\ phase' = "done"
    /\ UNCHANGED <<peer, latched, orig>>

\* The pass is over.
PassEnded == phase = "done" /\ UNCHANGED vars

Next == Pop \/ Restore \/ PassEnded

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ latched \subseteq Peers
    /\ phase \in {"pop", "done"}

\* The turn's overdue set (connect_overdue_at): taken, unanswered, no
\* closing reply, at or past the actual instant, whatever the heap holds.
DueSet == {i \in Peers : peer[i].taken /\ Owed(peer[i]) /\ peer[i].at <= Now}

\* Every overdue CONNECT is selected by the pass.
AllDueLatched == phase = "done" => DueSet \subseteq latched

\* No CONNECT is selected that is not overdue.
NoEarlyLatch == latched \subseteq DueSet

\* When the pass ends, before any close of pass 2 can drain: the selected
\* set is the overdue set.
SelectedIsOverdue == phase = "done" => latched = DueSet

\* Every entry the pass set aside is in the heap again.
EntriesRestored ==
    phase = "done" =>
        \A e \in orig : e.at <= Now /\ (e.kind = "other" \/ (Owed(peer[e.peer]) /\ ~peer[e.peer].taken
                                                          /\ peer[e.peer].at <= Now))
                       => e \in heap

\* A taken, owed CONNECT not yet due keeps an entry, at its actual instant
\* once popped.
NotDueKeepsEntry ==
    phase = "done" =>
        \A i \in Peers :
            (peer[i].taken /\ Owed(peer[i]) /\ peer[i].at > Now
             /\ \E e \in orig : e.peer = i /\ e.kind = "connect")
                => \E e \in heap : e.peer = i /\ e.kind = "connect" /\ e.at <= peer[i].at

=============================================================================
