----------------------------- MODULE MConnectHeap -----------------------------
(***************************************************************************)
(* MConnectHeap: the selection of the due taken CONNECTs at the top of a   *)
(* turn (proposed: pass 1 of the CONNECT budget), from the connection      *)
(* deadline index, a heap of mixed entries (PeerDeadlines: CONNECT entries *)
(* and entries of other kinds, Keep Alive, close-flush fallback, read      *)
(* deferral). The pass pops the entries due at `Now` in heap order: a      *)
(* CONNECT entry of a taken peer with no closing reply is revalidated      *)
(* against the peer's actual instant (Peer::connect_at, which a takeover   *)
(* extension moves later without moving the entry: the entry is stale)    *)
(* and latched when due, armed again at its actual instant when not; every *)
(* other due entry (another kind, a CONNECT not yet taken, a closing peer) *)
(* is stashed and restored when the pass ends, for connections_at. The     *)
(* due set is computed from the peers' state, independently of the heap.  *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Mutation,       \* "none", "stop_at_head", "no_revalidate", "drop_stash", "drop_stale"
    AllowMissing,   \* a taken peer may have no CONNECT entry (index maintenance lost it)
    AllowStale      \* a CONNECT entry may be earlier than its peer's actual instant

ASSUME Mutation \in {"none", "stop_at_head", "no_revalidate", "drop_stash", "drop_stale"}

Peers == {1, 2}
Now == 2
Instants == 0..3

VARIABLES
    peer,       \* each peer: taken, closing, actual CONNECT instant (fixed)
    heap,       \* the deadline index: entries [peer, kind, at]
    stash,      \* due entries set aside by the pass
    latched,    \* peers latched by the pass
    phase,      \* "pop" or "done"
    orig        \* the heap before the pass (ghost)

vars == <<peer, heap, stash, latched, phase, orig>>

Entry(i, k, t) == [peer |-> i, kind |-> k, at |-> t]

\* The CONNECT entries a peer may have: at its instant, earlier (stale), or
\* none (missing).
ConnectEntries(i, pr) ==
    {{Entry(i, "connect", pr.at)}}
    \cup (IF AllowStale THEN {{Entry(i, "connect", t)} : t \in 0..pr.at} ELSE {})
    \cup (IF AllowMissing /\ pr.taken THEN {{}} ELSE {})

OtherEntries(i) == {{}} \cup {{Entry(i, "other", t)} : t \in Instants}

Init ==
    /\ peer \in [Peers -> [taken : BOOLEAN, closing : BOOLEAN, at : Instants]]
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

\* One due entry popped (PeerDeadlines::take_due, proposed revalidation).
Pop ==
    /\ phase = "pop"
    /\ ~Stopped
    /\ \E e \in Heads :
        LET pr == peer[e.peer] IN
        IF e.kind = "other" \/ ~pr.taken \/ pr.closing
        THEN /\ stash' = stash \cup {e}
             /\ heap' = heap \ {e}
             /\ UNCHANGED latched
        ELSE IF pr.at <= Now \/ Mutation = "no_revalidate"
        THEN /\ latched' = latched \cup {e.peer}
             /\ heap' = heap \ {e}
             /\ UNCHANGED stash
        ELSE /\ heap' = IF Mutation = "drop_stale" THEN heap \ {e}
                        ELSE (heap \ {e}) \cup {Entry(e.peer, "connect", pr.at)}
             /\ UNCHANGED <<stash, latched>>
    /\ UNCHANGED <<peer, phase, orig>>

\* The pass ends: the stashed entries go back into the heap.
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

\* Taken, no closing reply, at or past the actual instant: due, whatever the heap holds.
DueSet == {i \in Peers : peer[i].taken /\ ~peer[i].closing /\ peer[i].at <= Now}

\* Every due taken CONNECT is latched by the pass.
AllDueLatched == phase = "done" => DueSet \subseteq latched

\* No CONNECT is latched before its actual instant.
NoEarlyLatch == latched \subseteq DueSet

\* Every entry the pass set aside is in the heap again.
EntriesRestored ==
    phase = "done" =>
        \A e \in orig : (e.kind = "other" \/ ~peer[e.peer].taken \/ peer[e.peer].closing) => e \in heap

\* A taken CONNECT not yet due keeps an entry, at its actual instant once popped.
NotDueKeepsEntry ==
    phase = "done" =>
        \A i \in Peers :
            (peer[i].taken /\ ~peer[i].closing /\ peer[i].at > Now
             /\ \E e \in orig : e.peer = i /\ e.kind = "connect")
                => \E e \in heap : e.peer = i /\ e.kind = "connect" /\ e.at <= peer[i].at

=============================================================================
