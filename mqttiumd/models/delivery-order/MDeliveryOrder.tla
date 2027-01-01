-------------------------- MODULE MDeliveryOrder --------------------------
(***************************************************************************)
(* One subscriber session of a broker whose deliveries have one order,     *)
(* (order_rev, publication), where order_rev is the revision the operation *)
(* committed at (the cutoff of the stream for a copy of a retained value). *)
(*                                                                         *)
(* The model looks for a way to break that order from the claims made      *)
(* inline: a publication admitted together with its claim is in the        *)
(* owner's memory, bytes included, before the store committed it, so the   *)
(* owner orders it before it can know its revision. It covers:             *)
(* - the ordinary request lane, first in first out, committing groups of   *)
(*   commands with one revision per member, and answers that are lost: the *)
(*   outcome stays unknown to the owner until a resolution reads it;       *)
(* - a Will, on the same lane, and the rule that keeps an inline claim    *)
(*   from passing it;                                                      *)
(* - SUBSCRIBEs whose retained values are copied later, below the live     *)
(*   messages of the meantime: the replays go one after the other, the     *)
(*   lowest cutoff first, and the store shows nothing beyond that one;     *)
(* - work pages that load the committed rows in the order of the store,    *)
(*   a window of unacknowledged messages and a bound on the loaded bytes;  *)
(* - the loss of the connection, at once or some time after its client     *)
(*   ceased to read, and of the process;                                   *)
(* - rows that lose their bytes and keep their place: every row a restart  *)
(*   recovers, and, while the session is absent, some of its rows, whose   *)
(*   bytes give way to the page of another session.                        *)
(*                                                                         *)
(* `Claims` selects how the owner orders an inline claim:                  *)
(* - "place": the claim takes, when it is planned, the greatest order_rev  *)
(*   the session holds in memory, with its own publication, and keeps that *)
(*   place while it is in memory. There is one comparison, and every known *)
(*   commit is sent from memory;                                           *)
(* - "read-again": it is compared by publication alone until its answer,   *)
(*   then by the revision the answer carries. The receipt of a resolved    *)
(*   outcome carries none: the row gives up its bytes, stands before every *)
(*   other row and is read again from the store.                           *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Max,                \* Identities in all: publications, Will, SUBSCRIBE, page
    Live,               \* Publications of the ordinary lane
    Group,              \* Most commands one transaction commits
    AllowWill,          \* BOOLEAN: a Will addressed to the session
    Replays,            \* SUBSCRIBEs with a paged retained value, one after the other
    AllowLost,          \* BOOLEAN: the answers of a group may be lost
    AllowCut,           \* BOOLEAN: the connection is lost once
    AllowCrash,         \* BOOLEAN: the process is lost once
    AllowEvict,         \* BOOLEAN: rows of the absent session may lose their bytes
    Window,             \* Receive Maximum of the connection
    Cache,              \* Rows whose bytes the owner may hold
    PageLimit,          \* Rows of one work page
    Claims,             \* "place" or "read-again"
    Mutation            \* "none", or the one rule left out

Mutations == {
    "none",
    "read-again-by-publication",
    "sends-past-unknown-claim",
    "will-overtakes-claim",
    "claim-under-pending-will",
    "claim-behind-open-publication",
    "claim-during-replay",
    "claim-on-a-connection-that-leaves",
    "page-rewrites-key",
    "order-by-publication",
    "frontier-of-the-last-replay"
}

Ids == 1..Max
Rows == {"claim", "live", "will", "copy"}

VARIABLES
    nextId,             \* Next identity; identities are given when an operation is planned
    kind,               \* [Ids -> what the identity names]
    rev,                \* Store: order_rev of the row, 0 while not committed
    last,               \* Store: last commit revision
    streams,            \* Store: cutoffs of the active replay streams
    lane,               \* Ordinary requests submitted, in order
    answers,            \* Answers of the ordinary lane, in order: [id, lost]
    status,             \* Owner: [Ids -> "open", "unknown" or "settled"]
    own,                \* Owner: [Ids -> "absent", "pending", "bare" or "loaded"]
    key,                \* Owner: [Ids -> order_rev by which the owner orders the row]
    replaying,          \* Owner: how many streams of the session are active
    connected,
    leaves,             \* The client no longer reads: the connection is to end
    dirty,              \* The connection owes a scan
    read,               \* "none", "asked" or "answered"
    page,               \* Rows the answered read carries
    sent,               \* Rows sent on this connection
    window,             \* Rows holding a place of the window
    done,               \* Rows acknowledged, or operations that never committed
    first,              \* History: rows in the order of their first sending
    resentBad,          \* Latch: a row was sent again before one first sent earlier
    cuts, crashes

vars == <<nextId, kind, rev, last, streams, lane, answers, status, own, key,
          replaying, connected, leaves, dirty, read, page, sent, window, done, first,
          resentBad, cuts, crashes>>

store == <<rev, last, streams, lane, answers>>
wire == <<sent, window, done, first, resentBad>>
scan == <<dirty, read, page>>
link == <<connected, leaves>>
faults == <<cuts, crashes>>

Before(revA, a, revB, b) == revA < revB \/ (revA = revB /\ a < b)

Min(S) == CHOOSE x \in S : \A y \in S : x <= y
MaxOf(S) == CHOOSE x \in S : \A y \in S : y <= x
Range(s) == {s[i] : i \in DOMAIN s}

Used == 1..(nextId - 1)
Open == {p \in Used : status[p] # "settled"}
InMemory == {p \in Used \ done : own[p] # "absent"}
\* Rows whose bytes the owner holds.
Bytes == {p \in InMemory : own[p] \in {"pending", "loaded"}}
\* Rows of the session that the store holds.
Stored == {p \in Used \ done : kind[p] \in Rows /\ rev[p] > 0}

Init ==
    /\ Mutation \in Mutations
    /\ Claims \in {"place", "read-again"}
    /\ nextId = 1
    /\ kind = [p \in Ids |-> "none"]
    /\ rev = [p \in Ids |-> 0]
    /\ last = 0
    /\ streams = {}
    /\ lane = <<>>
    /\ answers = <<>>
    /\ status = [p \in Ids |-> "settled"]
    /\ own = [p \in Ids |-> "absent"]
    /\ key = [p \in Ids |-> 0]
    /\ replaying = 0
    /\ connected = TRUE
    /\ leaves = FALSE
    /\ dirty = FALSE
    /\ read = "none"
    /\ page = {}
    /\ sent = {}
    /\ window = {}
    /\ done = {}
    /\ first = <<>>
    /\ resentBad = FALSE
    /\ cuts = 0
    /\ crashes = 0

-----------------------------------------------------------------------------
\* What the owner plans

HasRoom == Cardinality(window) < Window

\* A message of the session may be claimed inline only when the owner holds
\* every committed row of the session, and nothing planned before it can still
\* commit a row for the session: no other publication, no Will, no SUBSCRIBE
\* or page, no claim whose outcome is unknown, no copy still to send. A
\* connection that its client leaves is not told of the rows committed since
\* (`Committed`), and claims none.
MayClaim ==
    /\ connected /\ ~dirty /\ read = "none"
    /\ ~leaves \/ Mutation = "claim-on-a-connection-that-leaves"
    /\ Cardinality(Bytes) < Cache
    /\ \A p \in Used : kind[p] = "claim" => status[p] # "unknown"
    /\ Mutation = "claim-behind-open-publication"
       \/ \A p \in Open : kind[p] # "live"
    /\ Mutation = "claim-under-pending-will"
       \/ \A p \in Open : kind[p] # "will"
    /\ \A p \in InMemory : own[p] # "bare"
    /\ Mutation = "claim-during-replay"
       \/ /\ replaying = 0
          /\ \A p \in Open : kind[p] \notin {"subscribe", "copy"}
          /\ \A p \in InMemory : kind[p] = "copy" => p \in sent

New(k) ==
    /\ nextId <= Max
    /\ nextId' = nextId + 1
    /\ kind' = [kind EXCEPT ![nextId] = k]
    /\ status' = [status EXCEPT ![nextId] = "open"]

\* A publication that is claimed inline: its row is in memory at once.
\* It takes a place of the window if one is free and no earlier row waits.
PlanClaim ==
    /\ Cardinality({p \in Used : kind[p] \in {"claim", "live"}}) < Live
    /\ MayClaim
    /\ New("claim")
    /\ own' = [own EXCEPT ![nextId] = "pending"]
    /\ key' = [key EXCEPT ![nextId] =
                  IF Claims = "place" THEN MaxOf({0} \cup {key[p] : p \in InMemory})
                  ELSE 0]
    /\ lane' = Append(lane, nextId)
    /\ window' = IF HasRoom /\ InMemory \subseteq window
                 THEN window \cup {nextId} ELSE window
    /\ UNCHANGED <<rev, last, streams, answers, replaying, link, scan,
                   sent, done, first, resentBad, faults>>

\* A publication stored for the session: a work page brings its row.
PlanLive ==
    /\ Cardinality({p \in Used : kind[p] \in {"claim", "live"}}) < Live
    /\ New("live")
    /\ lane' = Append(lane, nextId)
    /\ UNCHANGED <<rev, last, streams, answers, own, key, replaying, link,
                   scan, wire, faults>>

PlanWill ==
    /\ AllowWill
    /\ \A p \in Used : kind[p] # "will"
    /\ New("will")
    /\ lane' = IF Mutation = "will-overtakes-claim" THEN lane ELSE Append(lane, nextId)
    /\ UNCHANGED <<rev, last, streams, answers, own, key, replaying, link,
                   scan, wire, faults>>

\* The owner makes one change of subscriptions at a time.
PlanSubscribe ==
    /\ connected
    /\ Cardinality({p \in Used : kind[p] = "subscribe"}) < Replays
    /\ \A p \in Open : kind[p] # "subscribe"
    /\ New("subscribe")
    /\ lane' = Append(lane, nextId)
    /\ UNCHANGED <<rev, last, streams, answers, own, key, replaying, link,
                   scan, wire, faults>>

\* The page that copies the retained value and exhausts the stream of the lowest cutoff.
PlanPage ==
    /\ replaying > 0 /\ connected
    /\ \A p \in Open : kind[p] # "copy"
    /\ New("copy")
    /\ lane' = Append(lane, nextId)
    /\ UNCHANGED <<rev, last, streams, answers, own, key, replaying, link,
                   scan, wire, faults>>

-----------------------------------------------------------------------------
\* What the store commits

\* The writer commits the first n requests of the ordinary lane in one
\* transaction, one revision each. Its answers reach the owner, or are lost;
\* a transaction whose answers are lost may have committed or not.
CommitGroup ==
    \E n \in 1..Group :
        /\ n <= Len(lane)
        /\ \E result \in {"answered", "lost", "undone"} :
            /\ result # "answered" => AllowLost
            \* A page that did not commit is planned again: as if it never was.
            /\ result = "undone" => \A i \in 1..n : kind[lane[i]] # "copy"
            /\ LET members == {lane[i] : i \in 1..n}
                   at(p) == last + CHOOSE i \in 1..n : lane[i] = p
                   subs == {p \in members : kind[p] = "subscribe"}
                   copies == {p \in members : kind[p] = "copy"}
               IN IF result = "undone"
                  THEN UNCHANGED <<rev, last, streams>>
                  ELSE /\ rev' = [p \in Ids |->
                              IF p \notin members THEN rev[p]
                              ELSE IF p \in copies THEN Min(streams)
                              ELSE at(p)]
                       /\ last' = last + n
                       /\ streams' = (IF copies = {} THEN streams ELSE streams \ {Min(streams)})
                                         \cup {at(p) : p \in subs}
            /\ answers' = answers \o
                   [i \in 1..n |-> [id |-> lane[i], lost |-> result # "answered"]]
            /\ lane' = SubSeq(lane, n + 1, Len(lane))
    /\ UNCHANGED <<nextId, kind, status, own, key, replaying, link, scan,
                   wire, faults>>

\* The defect: a Will has a lane of its own, which overtakes the ordinary one.
CommitWill ==
    /\ Mutation = "will-overtakes-claim"
    /\ \E p \in Open :
        /\ kind[p] = "will" /\ rev[p] = 0
        /\ rev' = [rev EXCEPT ![p] = last + 1]
        /\ last' = last + 1
    /\ UNCHANGED <<nextId, kind, streams, lane, answers, status, own, key,
                   replaying, link, scan, wire, faults>>

-----------------------------------------------------------------------------
\* What the owner learns

\* An operation is known to have committed. The scan of the rows it stored is
\* owed by the connection, or by the next one if the client leaves this one.
Committed(p, fromReceipt) ==
    /\ status' = [status EXCEPT ![p] = "settled"]
    /\ CASE kind[p] = "claim" ->
            /\ IF fromReceipt /\ Claims = "read-again"
               THEN /\ own' = [own EXCEPT ![p] = "bare"]
                    /\ key' = [key EXCEPT ![p] = 0]
                    /\ dirty' = (dirty \/ ~leaves)
               ELSE /\ own' = [own EXCEPT ![p] = "loaded"]
                    /\ key' = IF Claims = "place" THEN key
                              ELSE [key EXCEPT ![p] = rev[p]]
                    /\ UNCHANGED dirty
            /\ UNCHANGED replaying
         [] kind[p] = "subscribe" ->
            /\ replaying' = replaying + 1 /\ dirty' = (dirty \/ ~leaves) /\ UNCHANGED <<own, key>>
         [] kind[p] = "copy" ->
            /\ replaying' = replaying - 1 /\ dirty' = (dirty \/ ~leaves) /\ UNCHANGED <<own, key>>
         [] OTHER ->
            /\ dirty' = (dirty \/ ~leaves) /\ UNCHANGED <<own, key, replaying>>

\* The next answer of the ordinary lane.
Answer ==
    /\ answers # <<>>
    /\ answers' = Tail(answers)
    /\ LET p == Head(answers).id
       IN IF Head(answers).lost
          THEN /\ status' = [status EXCEPT ![p] = "unknown"]
               /\ UNCHANGED <<own, key, dirty, replaying>>
          ELSE Committed(p, FALSE)
    /\ UNCHANGED <<nextId, kind, rev, last, streams, lane, link, read,
                   page, wire, faults>>

\* The resolution of an unknown outcome, whatever happened meanwhile: the
\* receipt of the commit, or the fence of an operation that never commits.
Resolve ==
    /\ \E p \in Open :
        /\ status[p] = "unknown"
        /\ IF rev[p] > 0
           THEN /\ Committed(p, TRUE)
                /\ window' = IF Mutation = "read-again-by-publication"
                             THEN window \ {p} ELSE window
                /\ UNCHANGED done
           ELSE /\ status' = [status EXCEPT ![p] = "settled"]
                /\ own' = [own EXCEPT ![p] = "absent"]
                /\ done' = done \cup {p}
                /\ window' = window \ {p}
                /\ UNCHANGED <<key, dirty, replaying>>
    /\ UNCHANGED <<nextId, kind, store, link, read, page, sent, first,
                   resentBad, faults>>

\* The answer of a Will that has a lane of its own.
AnswerWill ==
    /\ Mutation = "will-overtakes-claim"
    /\ \E p \in Open :
        /\ kind[p] = "will" /\ rev[p] > 0
        /\ Committed(p, FALSE)
    /\ UNCHANGED <<nextId, kind, store, link, read, page, wire, faults>>

-----------------------------------------------------------------------------
\* Work pages: the committed rows, in the order of the store, up to the cutoff
\* of the active stream, the lowest if there are several.

BeginRead ==
    /\ connected /\ dirty /\ read = "none" /\ HasRoom
    /\ dirty' = FALSE /\ read' = "asked" /\ page' = {}
    /\ UNCHANGED <<nextId, kind, store, status, own, key, replaying, link,
                   wire, faults>>

Frontier == IF Mutation = "frontier-of-the-last-replay" THEN MaxOf(streams) ELSE Min(streams)
Wanted == {p \in Stored : own[p] \in {"absent", "bare"}
                          /\ (streams = {} \/ rev[p] <= Frontier)}

ServeRead ==
    /\ read = "asked"
    /\ read' = "answered"
    /\ page' = {p \in Wanted :
                  Cardinality({q \in Wanted : Before(rev[q], q, rev[p], p)}) < PageLimit}
    /\ dirty' = (dirty \/ Cardinality(Wanted) > PageLimit)
    /\ UNCHANGED <<nextId, kind, store, status, own, key, replaying, link,
                   wire, faults>>

\* A row that has no key yet: new in memory, or, with the other rule, resolved
\* from a receipt that gave none.
WithoutKey(p) == own[p] = "absent" \/ (Claims = "read-again" /\ key[p] = 0)

\* A page whose bytes do not fit waits, whole, for bytes to be released. It
\* gives a key to the rows new in memory only: to a row that is there without
\* its bytes it gives the bytes, and the row keeps the key it has.
ApplyPage ==
    /\ read = "answered"
    /\ Cardinality(Bytes) + Cardinality(page \ done) <= Cache
    /\ LET rows == {p \in page \ done : own[p] \in {"absent", "bare"}}
       IN /\ own' = [p \in Ids |-> IF p \in rows THEN "loaded" ELSE own[p]]
          /\ key' = [p \in Ids |->
                 IF p \in rows /\ (WithoutKey(p) \/ Mutation = "page-rewrites-key")
                 THEN rev[p] ELSE key[p]]
    /\ read' = "none" /\ page' = {}
    /\ UNCHANGED <<nextId, kind, store, status, replaying, link, dirty,
                   wire, faults>>

-----------------------------------------------------------------------------
\* The wire

\* Whether a, still to send, goes before the loaded row b.
Holds(a, b) ==
    CASE status[a] = "unknown" /\ Mutation = "sends-past-unknown-claim" -> FALSE
      [] Mutation = "order-by-publication" -> a < b
      [] own[a] = "pending" /\ Claims = "read-again" -> a < b
      [] key[a] = 0 /\ Mutation = "read-again-by-publication" -> a < b
      [] OTHER -> Before(key[a], a, key[b], b)

Send ==
    /\ connected
    /\ \E p \in InMemory \ sent :
        /\ own[p] = "loaded"
        /\ p \in window \/ HasRoom
        /\ \A q \in InMemory \ (sent \cup {p}) : ~Holds(q, p)
        /\ sent' = sent \cup {p}
        /\ window' = window \cup {p}
        /\ first' = IF p \in Range(first) THEN first ELSE Append(first, p)
        /\ resentBad' = (resentBad \/ \E i, j \in DOMAIN first :
              i < j /\ first[j] = p /\ first[i] \notin (sent \cup done))
    /\ UNCHANGED <<nextId, kind, store, status, own, key, replaying, link,
                   scan, done, faults>>

Acknowledge ==
    /\ connected
    /\ \E p \in sent \ done :
        /\ done' = done \cup {p}
        /\ window' = window \ {p}
        /\ own' = [own EXCEPT ![p] = "absent"]
    /\ UNCHANGED <<nextId, kind, store, status, key, replaying, link, scan,
                   sent, first, resentBad, faults>>

\* The client was seen to read no more, or opened another connection. This one
\* ends later: what the broker wrote to it goes first.
Leave ==
    /\ AllowCut /\ connected /\ ~leaves /\ cuts = 0
    /\ leaves' = TRUE
    /\ UNCHANGED <<nextId, kind, store, status, own, key, replaying, connected,
                   scan, wire, faults>>

Disconnect ==
    /\ AllowCut /\ connected /\ cuts = 0
    /\ leaves \/ sent \ done # {}
    /\ connected' = FALSE /\ leaves' = FALSE /\ cuts' = 1
    /\ read' = "none" /\ page' = {} /\ dirty' = TRUE
    /\ sent' = {} /\ window' = {}
    /\ UNCHANGED <<nextId, kind, store, status, own, key, replaying, done,
                   first, resentBad, crashes>>

Reconnect ==
    /\ ~connected
    /\ connected' = TRUE
    /\ UNCHANGED <<nextId, kind, store, status, own, key, replaying, leaves, scan,
                   wire, faults>>

\* The page of another session needs the room: a row of the absent session, whose
\* outcome is known, gives its bytes up. The scan that the session owes since it
\* left will bring them back. Its neighbours may keep theirs.
Evict ==
    /\ AllowEvict /\ ~connected
    /\ \E p \in InMemory :
        /\ own[p] = "loaded"
        /\ own' = [own EXCEPT ![p] = "bare"]
    /\ UNCHANGED <<nextId, kind, store, status, key, replaying, link, scan,
                   wire, faults>>

\* The process is lost and recovers: every stored row is known again, with
\* its order_rev and without its bytes. What was not committed never will be;
\* a Will not published yet is planned again under a new identity.
Crash ==
    /\ AllowCrash /\ crashes = 0
    /\ Stored # {}
    /\ crashes' = 1
    /\ connected' = FALSE /\ leaves' = FALSE
    /\ lane' = <<>> /\ answers' = <<>>
    /\ status' = [p \in Ids |-> "settled"]
    /\ done' = done \cup {p \in Used : rev[p] = 0}
    /\ kind' = [p \in Ids |-> IF kind[p] = "will" /\ rev[p] = 0 THEN "gone" ELSE kind[p]]
    /\ own' = [p \in Ids |-> IF p \in Stored THEN "bare" ELSE "absent"]
    /\ key' = [p \in Ids |-> IF p \in Stored THEN rev[p] ELSE 0]
    /\ replaying' = Cardinality(streams)
    /\ read' = "none" /\ page' = {} /\ dirty' = TRUE
    /\ sent' = {} /\ window' = {}
    /\ UNCHANGED <<nextId, rev, last, streams, first, resentBad, cuts>>

-----------------------------------------------------------------------------
\* Everything planned is settled and every stored row was acknowledged. A
\* state that can go nowhere else is a delivery that waits for ever.
Done ==
    /\ connected
    /\ Open = {} /\ Stored = {} /\ replaying = 0
    /\ ~dirty /\ read = "none"
    /\ UNCHANGED vars

Next ==
    \/ PlanClaim
    \/ PlanLive
    \/ PlanWill
    \/ PlanSubscribe
    \/ PlanPage
    \/ CommitGroup
    \/ CommitWill
    \/ Answer
    \/ Resolve
    \/ AnswerWill
    \/ BeginRead
    \/ ServeRead
    \/ ApplyPage
    \/ Send
    \/ Acknowledge
    \/ Leave
    \/ Disconnect
    \/ Reconnect
    \/ Evict
    \/ Crash
    \/ Done

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
TypeOK ==
    /\ nextId \in 1..(Max + 1)
    /\ \A p \in Ids : kind[p] \in Rows \cup {"none", "subscribe", "gone"}
    /\ \A p \in Ids : status[p] \in {"open", "unknown", "settled"}
    /\ \A p \in Ids : own[p] \in {"absent", "pending", "bare", "loaded"}
    /\ leaves => connected
    /\ window \subseteq Used /\ sent \subseteq Used /\ done \subseteq Used
    /\ Cardinality(window) <= Window
    /\ Cardinality(Bytes) <= Cache

\* The rows of a session go on the wire for the first time in the order of
\* the store, which a restart will read them in.
WireFollowsCommits ==
    \A i, j \in DOMAIN first :
        i < j => Before(rev[first[i]], first[i], rev[first[j]], first[j])

\* MQTT-4.6.0-1: messages sent again go in the order of their first sending.
ResentInOriginalOrder == ~resentBad

\* The key the owner orders by agrees with the order of the store, for every
\* pair of committed rows it holds, a claim without an answer and a row without
\* its bytes included.
OneOrder ==
    \A p, q \in InMemory :
        (p # q /\ rev[p] > 0 /\ rev[q] > 0
         /\ (Claims = "read-again" => own[p] # "bare" /\ own[q] # "bare"))
        => IF Claims = "read-again" /\ (own[p] = "pending" \/ own[q] = "pending")
           THEN (p < q) <=> Before(rev[p], p, rev[q], q)
           ELSE Before(key[p], p, key[q], q) <=> Before(rev[p], p, rev[q], q)

-----------------------------------------------------------------------------
\* Reach witnesses

\* A claim whose outcome was unknown is resolved while a later row of the
\* session, already loaded, waits for it.
NoLateResolutionWitness ==
    ~(\E p, q \in InMemory : kind[p] = "claim" /\ status[p] = "unknown"
          /\ rev[p] > 0 /\ q > p /\ own[q] = "loaded" /\ q \notin sent)

\* A Will committed with the claim before it, and the owner knows of neither.
NoUnknownWillWitness ==
    ~(\E p, q \in Stored : kind[p] = "will" /\ kind[q] = "claim"
          /\ rev[p] = rev[q] + 1 /\ status[p] = "unknown" /\ status[q] = "unknown")

\* A claim made inline and recovered after a crash is sent again.
NoRecoveredClaimWitness ==
    ~(crashes = 1 /\ \E p \in sent : kind[p] = "claim" /\ p \in Range(first)
          /\ Len(first) >= 2)

\* The bytes of a claim made inline and sent come back, those of the claim after
\* it never left: their keys are equal, or the first would lie above the second.
NoEvictedClaimWitness ==
    ~(/\ connected /\ cuts = 1 /\ crashes = 0
      /\ \E p, q \in InMemory :
            /\ p < q /\ kind[p] = "claim" /\ kind[q] = "claim"
            /\ p \in Range(first) /\ q \in Range(first)
            /\ own[p] = "bare" /\ own[q] = "loaded" /\ read = "answered" /\ p \in page)
=============================================================================
