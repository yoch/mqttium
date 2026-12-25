--------------------------- MODULE MReceiptClosure ---------------------------
(***************************************************************************)
(* Finite receipt-retirement model (records 0027, 0065, 0066, and 0079).   *)
(* A fixed origin abstracts (incarnation, epoch, logical owner).           *)
(* Data identities have their own issuance counters, not OperationSeq.     *)
(* Extended with compact wide digest receipts (MQDD) and bounded           *)
(* ReplayPage publication-identity ranges whose unused tail must be        *)
(* closed by publication_through before physical deletion.                 *)
(* h-prefixed values are verifier history: no transition guard reads them. *)
(* Atomic store steps assume the SQLite transaction contract.              *)
(***************************************************************************)
EXTENDS Integers, FiniteSets, TLC

CONSTANTS Origins, NumOps, Window, DataWindow, MaxAdvance, AllowWideAndReplay, Mutation

Mutations == {"none", "CrossHole", "DeleteUnclosed", "OldPublication",
              "OldPayload", "DoubleCredit", "DropReplayPageRange",
              "ReceiptForgetsPayload"}
ASSUME /\ Origins # {} /\ IsFiniteSet(Origins)
       /\ NumOps \in Nat /\ NumOps >= 2
       /\ Window \in Nat /\ DataWindow \in Nat
       /\ 0 < DataWindow /\ DataWindow < Window
       /\ MaxAdvance \in Nat /\ MaxAdvance > 0
       /\ AllowWideAndReplay \in BOOLEAN
       /\ Mutation \in Mutations

Seqs == 1..NumOps
MaxPubId == IF AllowWideAndReplay THEN 4 ELSE (NumOps \div 2)
MaxPayId == IF AllowWideAndReplay THEN 2 ELSE (NumOps \div 2)
PubIds == 1..MaxPubId
PayIds == 1..MaxPayId
PubDomain == 0..MaxPubId
PayDomain == 0..MaxPayId
Ops == [origin : Origins, seq : Seqs]
PubIdentities == [origin : Origins, serial : PubIds]
PayIdentities == [origin : Origins, serial : PayIds]

Role(n) ==
    IF AllowWideAndReplay THEN
        IF n = 1 THEN "WideAdmission"
        ELSE IF n = 2 THEN "ReplayPage"
        ELSE "Admission"
    ELSE
        IF n % 2 = 0 THEN "Admission"
        ELSE IF n % 3 = 0 THEN "Control" ELSE "Business"

IssuedPub(n) ==
    IF ~AllowWideAndReplay THEN
        Cardinality({s \in 1..n : Role(s) = "Admission"})
    ELSE IF n = 0 THEN 0
    ELSE IF n = 1 THEN 1
    ELSE IF n = 2 THEN IF Mutation = "DropReplayPageRange" THEN 2 ELSE 3
    ELSE 4

IssuedPay(n) ==
    IF ~AllowWideAndReplay THEN
        Cardinality({s \in 1..n : Role(s) = "Admission"})
    ELSE IF n = 0 THEN 0
    ELSE IF n <= 2 THEN 1
    ELSE 2

Op(o, n) == [origin |-> o, seq |-> n]
Identity(o, n) == [origin |-> o, serial |-> n]
NoRecipe == [kind |-> "None", publication |-> 0, payload |-> 0, digest |-> 0]
IsRecipe(r) ==
    \/ r = NoRecipe
    \/ (r.kind \in {"Business", "Control"} /\ r.publication = 0 /\ r.payload = 0 /\ r.digest = 0)
    \/ (r.kind = "Admission" /\ r.publication \in PubIds /\ r.payload \in PayIds /\ r.digest = 0)
    \/ (r.kind = "WideAdmission" /\ r.publication \in PubIds /\ r.payload \in PayIds /\ r.digest = 1)
    \/ (r.kind = "ReplayPage" /\ r.publication = 2 /\ r.payload = 0 /\ r.digest = 0)
IsLiveObj(obj) ==
    /\ obj.op.origin \in Origins /\ obj.op.seq \in Seqs
    /\ obj.publication \in PubIds /\ obj.payload \in 0..MaxPayId
IsClosure(cl) ==
    /\ cl.origin \in Origins /\ cl.through \in 0..NumOps
    /\ cl.publication \in 0..MaxPubId /\ cl.payload \in 0..MaxPayId
Closure(o, n) == [origin |-> o, through |-> n,
                  publication |-> IssuedPub(n), payload |-> IssuedPay(n)]
Capacity == Cardinality(Origins) * Window
Max(a, b) == IF a >= b THEN a ELSE b
OriginSym == Permutations(Origins)

VARIABLES
    issued,          \* external never-reused issuance authority, per origin
    commands,        \* bounded accepted recipes waiting for the writer
    rows, canonical, \* retained receipt/fence and exact recipe (or MQDD digest); absent costs zero
    live,            \* business records, independently of retained outcomes
    floor, publicationFloor, payloadFloor, \* compact durable nonexecution guards
    knownFloor,      \* absolute durable closure acknowledged by each origin
    consumed,        \* bounded results applied/consumed beyond knownFloor
    results,         \* authentic terminal replies; may be lost/duplicated
    requests, replies, lastRequest, \* bounded maintenance transport, no OperationId
    used,            \* physical receipt/fence account
    hExecuted, hPublicationUses, hPayloadUses, hConsumed, hDeleted

vars == <<issued, commands, rows, canonical, live, floor,
          publicationFloor, payloadFloor, knownFloor, consumed, results,
          requests, replies, lastRequest, used, hExecuted,
          hPublicationUses, hPayloadUses, hConsumed, hDeleted>>

Init ==
    /\ issued = [o \in Origins |-> 0]
    /\ commands = [op \in Ops |-> NoRecipe]
    /\ rows = [op \in Ops |-> "Absent"]
    /\ canonical = [op \in Ops |-> NoRecipe]
    /\ live = {}
    /\ floor = [o \in Origins |-> 0]
    /\ publicationFloor = [o \in Origins |-> 0]
    /\ payloadFloor = [o \in Origins |-> 0]
    /\ knownFloor = [o \in Origins |-> 0]
    /\ consumed = {} /\ results = {} /\ requests = {} /\ replies = {}
    /\ lastRequest = [o \in Origins |-> Closure(o, 0)]
    /\ used = 0
    /\ hExecuted = [op \in Ops |-> 0]
    /\ hPublicationUses = [id \in PubIdentities |-> 0]
    /\ hPayloadUses = [id \in PayIdentities |-> 0]
    /\ hConsumed = {} /\ hDeleted = {}

Issue(o, p, b) ==
    LET n == issued[o] + 1
        role == Role(n)
        limit == IF role = "Control" THEN Window ELSE DataWindow
        dig == IF role = "WideAdmission" THEN 1 ELSE 0
        recipe == [kind |-> role, publication |-> p, payload |-> b, digest |-> dig]
    IN /\ n \in Seqs
       /\ issued[o] - knownFloor[o] < limit
       /\ IF role = "WideAdmission"
              THEN /\ p = 1 /\ b = 1
          ELSE IF role = "ReplayPage"
              THEN /\ p = 2 /\ b = 0
          ELSE IF role = "Admission"
              THEN /\ p \in 1..(IF AllowWideAndReplay THEN 4 ELSE IssuedPub(n))
                   /\ b \in 1..(IF AllowWideAndReplay THEN 2 ELSE IssuedPay(n))
          ELSE /\ p = 0 /\ b = 0
       /\ issued' = [issued EXCEPT ![o] = n]
       /\ commands' = [commands EXCEPT ![Op(o, n)] = recipe]
       /\ UNCHANGED <<rows, canonical, live, floor, publicationFloor,
                      payloadFloor, knownFloor, consumed, results,
                      requests, replies, lastRequest, used, hExecuted,
                      hPublicationUses, hPayloadUses, hConsumed, hDeleted>>

NamesPublication(o, p) ==
    \/ \E object \in live : object.op.origin = o /\ object.publication = p
    \/ \E s \in Seqs :
        LET op == Op(o, s) IN
        /\ rows[op] = "Committed"
        /\ \/ (canonical[op].kind \in {"Admission", "WideAdmission"}
               /\ canonical[op].publication = p)
           \/ (canonical[op].kind = "ReplayPage"
               /\ p \in {canonical[op].publication, canonical[op].publication + 1})

NamesPayload(o, b) ==
    \/ \E object \in live : object.op.origin = o /\ object.payload = b
    \/ /\ Mutation # "ReceiptForgetsPayload"
       /\ \E s \in Seqs :
            LET op == Op(o, s) IN
            /\ rows[op] = "Committed"
            /\ canonical[op].kind \in {"Admission", "WideAdmission"}
            /\ canonical[op].payload = b

FreshPublication(o, p) ==
    /\ ~NamesPublication(o, p)
    /\ (Mutation = "OldPublication" \/ p > publicationFloor[o])

FreshPayload(o, b) ==
    /\ ~NamesPayload(o, b)
    /\ (Mutation = "OldPayload" \/ b > payloadFloor[o])

ApplyCommand(op) ==
    LET recipe == commands[op]
        isAdm == recipe.kind \in {"Admission", "WideAdmission"}
        isReplay == recipe.kind = "ReplayPage"
        fresh == IF isAdm THEN
                     FreshPublication(op.origin, recipe.publication)
                     /\ FreshPayload(op.origin, recipe.payload)
                 ELSE IF isReplay THEN
                     FreshPublication(op.origin, recipe.publication)
                     /\ FreshPublication(op.origin, recipe.publication + 1)
                 ELSE TRUE
        decision == IF fresh THEN "Committed" ELSE "Rejected"
    IN /\ recipe # NoRecipe
       /\ op.seq > floor[op.origin]
       /\ rows[op] = "Absent"
       /\ used < Capacity
       /\ rows' = [rows EXCEPT ![op] = decision]
       /\ canonical' = [canonical EXCEPT ![op] = recipe]
       /\ commands' = [commands EXCEPT ![op] = NoRecipe]
       /\ results' = results \cup {op}
       /\ used' = used + 1
       /\ live' = IF (isAdm \/ isReplay) /\ fresh
                     THEN live \cup {[op |-> op, publication |-> recipe.publication,
                                      payload |-> recipe.payload]}
                     ELSE live
       /\ hExecuted' = [hExecuted EXCEPT ![op] = @ + IF fresh THEN 1 ELSE 0]
       /\ hPublicationUses' =
            IF isAdm /\ fresh THEN
                [hPublicationUses EXCEPT ![Identity(op.origin, recipe.publication)] = @ + 1]
            ELSE IF isReplay /\ fresh THEN
                [hPublicationUses EXCEPT
                   ![Identity(op.origin, recipe.publication)] = @ + 1,
                   ![Identity(op.origin, recipe.publication + 1)] = @ + 1]
            ELSE hPublicationUses
       /\ hPayloadUses' = IF isAdm /\ fresh
                THEN [hPayloadUses EXCEPT
                       ![Identity(op.origin, recipe.payload)] = @ + 1]
                ELSE hPayloadUses
       /\ UNCHANGED <<issued, floor, publicationFloor, payloadFloor,
                      knownFloor, consumed, requests, replies, lastRequest,
                      hConsumed, hDeleted>>

Fence(op) ==
    /\ op.seq <= issued[op.origin] /\ op.seq > floor[op.origin]
    /\ rows[op] = "Absent" /\ used < Capacity
    /\ rows' = [rows EXCEPT ![op] = "Fenced"]
    /\ canonical' = [canonical EXCEPT ![op] = NoRecipe]
    /\ commands' = [commands EXCEPT ![op] = NoRecipe]
    /\ results' = results \cup {op} /\ used' = used + 1
    /\ UNCHANGED <<issued, live, floor, publicationFloor, payloadFloor,
                   knownFloor, consumed, requests, replies, lastRequest,
                   hExecuted, hPublicationUses, hPayloadUses, hConsumed, hDeleted>>

Resolve(op) ==
    /\ op.seq > floor[op.origin] /\ rows[op] # "Absent"
    /\ results' = results \cup {op}
    /\ UNCHANGED <<issued, commands, rows, canonical, live, floor,
                   publicationFloor, payloadFloor, knownFloor, consumed,
                   requests, replies, lastRequest, used, hExecuted,
                   hPublicationUses, hPayloadUses, hConsumed, hDeleted>>

LoseResult(op) ==
    /\ op \in results /\ results' = results \ {op}
    /\ UNCHANGED <<issued, commands, rows, canonical, live, floor,
                   publicationFloor, payloadFloor, knownFloor, consumed,
                   requests, replies, lastRequest, used, hExecuted,
                   hPublicationUses, hPayloadUses, hConsumed, hDeleted>>

ConsumeResult(op) ==
    /\ op \in results
    /\ results' = results \ {op}
    /\ consumed' = IF op.seq > knownFloor[op.origin]
                    THEN consumed \cup {op} ELSE consumed
    /\ hConsumed' = hConsumed \cup {op}
    /\ UNCHANGED <<issued, commands, rows, canonical, live, floor,
                   publicationFloor, payloadFloor, knownFloor,
                   requests, replies, lastRequest, used, hExecuted,
                   hPublicationUses, hPayloadUses, hDeleted>>

RequestCollection(o, n) ==
    /\ n > knownFloor[o] /\ n <= issued[o]
    /\ lastRequest[o].through <= knownFloor[o]
    /\ ~\E request \in requests : request.origin = o
    /\ ~\E reply \in replies : reply.origin = o
    /\ Cardinality(requests) < Cardinality(Origins) * 2
    /\ IF Mutation = "CrossHole"
          THEN Op(o, n) \in consumed
          ELSE \A s \in (knownFloor[o] + 1)..n : Op(o, s) \in consumed
    /\ requests' = requests \cup {Closure(o, n)}
    /\ lastRequest' = [lastRequest EXCEPT ![o] = Closure(o, n)]
    /\ UNCHANGED <<issued, commands, rows, canonical, live, floor,
                   publicationFloor, payloadFloor, knownFloor, consumed,
                   results, replies, used, hExecuted,
                   hPublicationUses, hPayloadUses, hConsumed, hDeleted>>

RetryCollection(o, n) ==
    /\ n > 0 /\ (n = lastRequest[o].through \/ n <= knownFloor[o])
    /\ ~\E request \in requests : request.origin = o
    /\ Cardinality(requests) < Cardinality(Origins) * 2
    /\ requests' = requests \cup {Closure(o, n)}
    /\ UNCHANGED <<issued, commands, rows, canonical, live, floor,
                   publicationFloor, payloadFloor, knownFloor, consumed,
                   results, replies, lastRequest, used, hExecuted,
                   hPublicationUses, hPayloadUses, hConsumed, hDeleted>>

ApplyCollection(request) ==
    LET o == request.origin
        n == request.through
        eligible == {Op(o, s) : s \in {k \in 1..n : rows[Op(o, k)] # "Absent"}}
        removed == IF eligible = {} THEN {}
                     ELSE {CHOOSE op \in eligible : TRUE}
        advance == Mutation # "DeleteUnclosed"
        nextFloor == IF advance THEN Max(floor[o], n) ELSE floor[o]
        nextPublication == IF advance
                             THEN Max(publicationFloor[o], request.publication)
                             ELSE publicationFloor[o]
        nextPayload == IF advance THEN Max(payloadFloor[o], request.payload)
                           ELSE payloadFloor[o]
        answer == [origin |-> o, through |-> nextFloor,
                   publication |-> nextPublication, payload |-> nextPayload]
        count == IF Mutation = "DoubleCredit" /\ used >= 3
                    /\ Cardinality(removed) = 1
                    THEN 2 ELSE Cardinality(removed)
    IN /\ request \in requests
       /\ n - floor[o] <= MaxAdvance
       /\ \A s \in (floor[o] + 1)..n : rows[Op(o, s)] # "Absent"
       /\ \A reply \in replies : reply.origin # o \/ reply = answer
       /\ Cardinality(replies) < Cardinality(Origins) * 2
       /\ floor' = [floor EXCEPT ![o] = nextFloor]
       /\ publicationFloor' = [publicationFloor EXCEPT ![o] = nextPublication]
       /\ payloadFloor' = [payloadFloor EXCEPT ![o] = nextPayload]
       /\ rows' = [op \in Ops |-> IF op \in removed THEN "Absent" ELSE rows[op]]
       /\ canonical' = [op \in Ops |-> IF op \in removed THEN NoRecipe ELSE canonical[op]]
       /\ used' = used - count
       /\ requests' = requests \ {request}
       /\ replies' = replies \cup {answer}
       /\ hDeleted' = hDeleted \cup removed
       /\ UNCHANGED <<issued, commands, live, knownFloor, consumed, results,
                      lastRequest, hExecuted, hPublicationUses,
                      hPayloadUses, hConsumed>>

ObserveCollection(reply) ==
    LET o == reply.origin
        learned == Max(knownFloor[o], reply.through)
    IN /\ reply \in replies
       /\ knownFloor' = [knownFloor EXCEPT ![o] = learned]
       /\ consumed' = {op \in consumed : op.origin # o \/ op.seq > learned}
       /\ replies' = replies \ {reply}
       /\ UNCHANGED <<issued, commands, rows, canonical, live, floor,
                      publicationFloor, payloadFloor, results, requests,
                      lastRequest, used, hExecuted, hPublicationUses,
                      hPayloadUses, hConsumed, hDeleted>>

LoseCollectionReply(reply) ==
    /\ reply \in replies /\ replies' = replies \ {reply}
    /\ UNCHANGED <<issued, commands, rows, canonical, live, floor,
                   publicationFloor, payloadFloor, knownFloor, consumed,
                   results, requests, lastRequest, used, hExecuted,
                   hPublicationUses, hPayloadUses, hConsumed, hDeleted>>

Settle(object) ==
    /\ object \in live /\ live' = live \ {object}
    /\ UNCHANGED <<issued, commands, rows, canonical, floor,
                   publicationFloor, payloadFloor, knownFloor, consumed,
                   results, requests, replies, lastRequest, used, hExecuted,
                   hPublicationUses, hPayloadUses, hConsumed, hDeleted>>

InjectLateReply(o, n) ==
    /\ n \in 1..knownFloor[o]
    /\ ~\E reply \in replies : reply.origin = o
    /\ replies' = replies \cup {Closure(o, n)}
    /\ UNCHANGED <<issued, commands, rows, canonical, live, floor,
                   publicationFloor, payloadFloor, knownFloor, consumed,
                   results, requests, lastRequest, used, hExecuted,
                   hPublicationUses, hPayloadUses, hConsumed, hDeleted>>

ReplayOld(op) ==
    \* Logical closure is tested BEFORE looking at a retained physical row.
    \* For compact wide receipts (MQDD), matching digest replays cached outcome
    \* and mutated digest returns RecipeMismatch; neither re-executes.
    /\ op.seq <= issued[op.origin]
    /\ (op.seq <= floor[op.origin] \/ rows[op] # "Absent")
    /\ UNCHANGED vars

Idle == UNCHANGED vars
Next ==
    \/ \E o \in Origins, p \in PubDomain, b \in PayDomain : Issue(o, p, b)
    \/ \E op \in Ops : ApplyCommand(op)
    \/ \E op \in Ops : Fence(op)
    \/ \E op \in Ops : Resolve(op)
    \/ \E op \in Ops : LoseResult(op)
    \/ \E op \in Ops : ConsumeResult(op)
    \/ \E o \in Origins, n \in Seqs : RequestCollection(o, n)
    \/ \E o \in Origins, n \in Seqs : RetryCollection(o, n)
    \/ \E request \in requests : ApplyCollection(request)
    \/ \E reply \in replies : ObserveCollection(reply)
    \/ \E reply \in replies : LoseCollectionReply(reply)
    \/ \E o \in Origins, n \in Seqs : InjectLateReply(o, n)
    \/ \E object \in live : Settle(object)
    \/ \E op \in Ops : ReplayOld(op)
    \/ Idle
Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ \A o \in Origins :
        /\ issued[o] \in 0..NumOps
        /\ floor[o] \in 0..NumOps
        /\ publicationFloor[o] \in 0..MaxPubId
        /\ payloadFloor[o] \in 0..MaxPayId
        /\ knownFloor[o] \in 0..NumOps
        /\ IsClosure(lastRequest[o])
    /\ \A op \in Ops :
        /\ IsRecipe(commands[op])
        /\ IsRecipe(canonical[op])
        /\ rows[op] \in {"Absent", "Committed", "Rejected", "Fenced"}
        /\ hExecuted[op] \in 0..2
    /\ \A obj \in live : IsLiveObj(obj)
    /\ consumed \subseteq Ops /\ results \subseteq Ops
    /\ \A req \in requests : IsClosure(req)
    /\ \A rep \in replies : IsClosure(rep)
    /\ Cardinality(requests) <= Cardinality(Origins) * 2
    /\ Cardinality(replies) <= Cardinality(Origins) * 2
    /\ used \in (-Capacity)..Capacity
    /\ \A id \in PubIdentities : hPublicationUses[id] \in 0..2
    /\ \A id \in PayIdentities : hPayloadUses[id] \in 0..2
    /\ hConsumed \subseteq Ops /\ hDeleted \subseteq Ops

ClosedResultsConsumed ==
    \A o \in Origins : \A n \in 1..floor[o] : Op(o, n) \in hConsumed
DeletedOnlyAfterClosure == \A op \in hDeleted : op.seq <= floor[op.origin]
CreditsExact == used = Cardinality({op \in Ops : rows[op] # "Absent"})
WithinWindow == \A o \in Origins : issued[o] - knownFloor[o] <= Window
OriginMetadataBounded ==
    \A o \in Origins : Cardinality({op \in consumed : op.origin = o}) <= Window
ClosureKnowledgeSound == \A o \in Origins : knownFloor[o] <= floor[o]
AdmissionIdentityUnique == \A op \in Ops : hExecuted[op] <= 1
PublicationIdentityUnique == \A id \in PubIdentities : hPublicationUses[id] <= 1
PayloadIdentityUnique == \A id \in PayIdentities : hPayloadUses[id] <= 1
NoUnknownGapWitness ==
    ~\E o \in Origins : /\ rows[Op(o, 1)] # "Absent"
                        /\ Op(o, 1) \notin hConsumed /\ Op(o, 2) \in consumed
NoWindowReuseWitness == \A o \in Origins : issued[o] <= Window
NoClosedLiveObjectWitness == \A object \in live : object.op.seq > floor[object.op.origin]
=============================================================================
