------------------------- MODULE MMessageExpiry -------------------------
EXTENDS Naturals, Integers, FiniteSets, TLC

CONSTANTS ExpiryInterval, MaxCrashes, CivilClock, AllowWideSweep, Mutation

VARIABLES origin, stamp, state, retained, referenced, references, payload,
          claims, packets, socket, acked, ambiguous, attempts, sourceAlive,
          replaySelected, running, now, real, crashes, civilWrong,
          cursor, wideSweeps, retainedReleases, retainedReleasedEarly,
          sawMultiSlice, sawMultiSliceFinal,
          hAdmitted, hExpired, hFinished, hPositive, hRetainedExpired,
          hBadFirstSend, hRetriedPastTTL, hRecoveredAmbiguous,
          hExpiredInStop

vars == <<origin, stamp, state, retained, referenced, references, payload,
          claims, packets, socket, acked, ambiguous, attempts, sourceAlive,
          replaySelected, running, now, real, crashes, civilWrong,
          cursor, wideSweeps, retainedReleases, retainedReleasedEarly,
          sawMultiSlice, sawMultiSliceFinal,
          hAdmitted, hExpired, hFinished, hPositive, hRetainedExpired,
          hBadFirstSend, hRetriedPastTTL, hRecoveredAmbiguous, hExpiredInStop>>

Deliveries == IF AllowWideSweep THEN 1..3 ELSE 1..2
SweepSliceLimit == 2
MinSet(S) == CHOOSE x \in S : \A y \in S : x <= y
\* TLC's machine integers cannot represent the wire maximum 4294967295.
\* Four is its finite ordered abstraction, not a claim about conversion.
MaximumInterval == 4
\* The last anchor of the broker's time is at the instant 0, and the message
\* arrives after it, at the instant 1.
Arrival == 1
LastInstant == Arrival + MaximumInterval
Instants == 0..LastInstant
DeliveryStates == {"absent", "pending", "claim", "known-started",
                   "ambiguous-claim", "expired", "finished"}
RetainedStates == {"retained-current", "expired"}
SocketStates == {"idle", "socket-start-uncertain", "positive"}
CursorStates == {"none", "within_1", "within_2", "within_3", "after"}
ExpiryRecords == [logical : Instants, interval : {0, 2, MaximumInterval}]
OwnedStates == {"pending", "claim", "known-started", "ambiguous-claim"}
Bit(b) == IF b THEN 1 ELSE 0
RetainedOwns == retained = "retained-current"
\* A message is fresh or has expired at an instant of the broker's time. One
\* that is later than the instant has age zero.
FreshAt(st, instant) ==
    (IF instant < st.logical THEN 0 ELSE instant - st.logical) < st.interval
Fresh(st) == FreshAt(st, now)
Due(st) == ~Fresh(st)
\* What a clock that never stops says, which the broker does not have.
ReallyDue == real - Arrival >= ExpiryInterval

Init ==
    /\ origin = [logical |-> Arrival, interval |-> ExpiryInterval]
    /\ stamp = [d \in Deliveries |-> origin]
    /\ state = [d \in Deliveries |-> IF AllowWideSweep \/ d = 1 THEN "pending" ELSE "absent"]
    /\ retained = "retained-current"
    /\ referenced = IF AllowWideSweep THEN Deliveries ELSE {1}
    /\ references = IF AllowWideSweep THEN 4 ELSE 2
    /\ payload = TRUE /\ claims = {} /\ packets = {}
    /\ socket = [d \in Deliveries |-> "idle"]
    /\ acked = {} /\ ambiguous = {} /\ attempts = [d \in Deliveries |-> 0]
    /\ sourceAlive = TRUE /\ replaySelected = FALSE /\ running = TRUE
    /\ now = Arrival /\ real = Arrival /\ crashes = 0 /\ civilWrong = FALSE
    /\ cursor = "none" /\ wideSweeps = 0 /\ retainedReleases = 0
    /\ retainedReleasedEarly = FALSE
    /\ sawMultiSlice = FALSE /\ sawMultiSliceFinal = FALSE
    /\ hAdmitted = IF AllowWideSweep THEN Deliveries ELSE {1}
    /\ hExpired = {} /\ hFinished = {} /\ hPositive = {}
    /\ hRetainedExpired = FALSE /\ hBadFirstSend = FALSE
    /\ hRetriedPastTTL = {} /\ hRecoveredAmbiguous = FALSE
    /\ hExpiredInStop = FALSE

\* A finite sample of instants includes both sides of the ordinary boundary
\* and the abstract maximum finite interval. The broker's time follows its
\* monotonic clock while it runs. Real time goes on while it is stopped.
Tick ==
    /\ \E later \in Instants :
          /\ later > real /\ real' = later
          /\ now' = IF ~running THEN now
                    ELSE IF now + (later - real) > LastInstant THEN LastInstant
                    ELSE now + (later - real)
    /\ UNCHANGED <<origin, stamp, state, retained, referenced, references,
                   payload, claims, packets, socket, acked, ambiguous, attempts,
                   sourceAlive, replaySelected, running, crashes,
                   civilWrong, cursor, wideSweeps, retainedReleases,
                   retainedReleasedEarly, sawMultiSlice, sawMultiSliceFinal,
                   hAdmitted, hExpired, hFinished, hPositive,
                   hRetainedExpired, hBadFirstSend, hRetriedPastTTL,
                   hRecoveredAmbiguous, hExpiredInStop>>

\* Recipient 2 gets a distinct obligation to the original publication.
\* Selection rechecks freshness even before retained maintenance has run.
SelectReplay ==
    /\ ~AllowWideSweep /\ running /\ ~replaySelected /\ retained = "retained-current"
    /\ Fresh(origin)
    /\ state' = [state EXCEPT ![2] = "pending"]
    /\ stamp' = [stamp EXCEPT ![2] = IF Mutation = "ttl-reset"
                 THEN [logical |-> now, interval |-> origin.interval]
                 ELSE origin]
    /\ referenced' = referenced \cup {2} /\ references' = references + 1
    /\ replaySelected' = TRUE /\ hAdmitted' = hAdmitted \cup {2}
    /\ UNCHANGED <<origin, retained, payload, claims, packets, socket, acked,
                   ambiguous, attempts, sourceAlive, running, now, real,
                   crashes, civilWrong, cursor, wideSweeps, retainedReleases,
                   retainedReleasedEarly, sawMultiSlice, sawMultiSliceFinal,
                   hExpired, hFinished, hPositive,
                   hRetainedExpired, hBadFirstSend, hRetriedPastTTL,
                   hRecoveredAmbiguous, hExpiredInStop>>

Claim(d) ==
    /\ running /\ state[d] = "pending" /\ Fresh(stamp[d])
    /\ (~AllowWideSweep \/ Cardinality(claims) < 1)
    /\ state' = [state EXCEPT ![d] = "claim"]
    /\ claims' = claims \cup {d} /\ packets' = packets \cup {d}
    /\ UNCHANGED <<origin, stamp, retained, referenced, references, payload,
                   socket, acked, ambiguous, attempts, sourceAlive,
                   replaySelected, running, now, real, crashes, civilWrong,
                   cursor, wideSweeps, retainedReleases, retainedReleasedEarly,
                   sawMultiSlice, sawMultiSliceFinal,
                   hAdmitted, hExpired, hFinished, hPositive, hRetainedExpired,
                   hBadFirstSend, hRetriedPastTTL, hRecoveredAmbiguous, hExpiredInStop>>

\* This is the last authorization before the first possible socket byte.
\* A durable claim alone is not permission to first-send stale data.
SocketStart(d) ==
    /\ running /\ socket[d] = "idle"
    /\ attempts[d] < (IF AllowWideSweep THEN 1 ELSE 2)
    /\ (state[d] = "known-started"
        \/ (state[d] = "claim"
            /\ (Fresh(stamp[d]) \/ Mutation = "stale-send")))
    /\ socket' = [socket EXCEPT ![d] = "socket-start-uncertain"]
    /\ ambiguous' = ambiguous \cup {d}
    /\ attempts' = [attempts EXCEPT ![d] = @ + 1]
    /\ hBadFirstSend' = (hBadFirstSend
           \/ (state[d] = "claim" /\ ReallyDue /\ ~civilWrong))
    /\ hRetriedPastTTL' = IF state[d] = "known-started" /\ Due(origin)
                          THEN hRetriedPastTTL \cup {d} ELSE hRetriedPastTTL
    /\ UNCHANGED <<origin, stamp, state, retained, referenced, references,
                   payload, claims, packets, acked, sourceAlive, replaySelected,
                   running, now, real, crashes, civilWrong,
                   cursor, wideSweeps, retainedReleases, retainedReleasedEarly,
                   sawMultiSlice, sawMultiSliceFinal,
                   hAdmitted, hExpired, hFinished, hPositive, hRetainedExpired,
                   hRecoveredAmbiguous, hExpiredInStop>>

PositiveSend(d) ==
    /\ running /\ socket[d] = "socket-start-uncertain"
    /\ socket' = [socket EXCEPT ![d] = "positive"]
    /\ hPositive' = hPositive \cup {d}
    /\ UNCHANGED <<origin, stamp, state, retained, referenced, references,
                   payload, claims, packets, acked, ambiguous, attempts,
                   sourceAlive, replaySelected, running, now, real, crashes,
                   civilWrong, cursor, wideSweeps, retainedReleases,
                   retainedReleasedEarly, sawMultiSlice, sawMultiSliceFinal,
                   hAdmitted, hExpired, hFinished,
                   hRetainedExpired, hBadFirstSend, hRetriedPastTTL,
                   hRecoveredAmbiguous, hExpiredInStop>>

DurableStarted(d) ==
    /\ running /\ state[d] \in {"claim", "ambiguous-claim"}
    /\ d \in claims /\ socket[d] = "positive"
    /\ state' = [state EXCEPT ![d] = "known-started"]
    /\ UNCHANGED <<origin, stamp, retained, referenced, references, payload,
                   claims, packets, socket, acked, ambiguous, attempts,
                   sourceAlive, replaySelected, running, now, real, crashes,
                   civilWrong, cursor, wideSweeps, retainedReleases,
                   retainedReleasedEarly, sawMultiSlice, sawMultiSliceFinal,
                   hAdmitted, hExpired, hFinished, hPositive,
                   hRetainedExpired, hBadFirstSend, hRetriedPastTTL,
                   hRecoveredAmbiguous, hExpiredInStop>>

\* A retry may be after TTL, but cannot refresh publication metadata.
Retry(d) ==
    /\ ~AllowWideSweep /\ running /\ state[d] = "known-started" /\ socket[d] = "positive"
    /\ d \notin acked /\ attempts[d] < 2
    /\ socket' = [socket EXCEPT ![d] = "idle"]
    /\ stamp' = [stamp EXCEPT ![d] = IF Mutation \in {"ttl-reset", "retry-ttl-reset"}
                 THEN [logical |-> now, interval |-> origin.interval]
                 ELSE @]
    /\ UNCHANGED <<origin, state, retained, referenced, references, payload,
                   claims, packets, acked, ambiguous, attempts, sourceAlive,
                   replaySelected, running, now, real, crashes, civilWrong,
                   cursor, wideSweeps, retainedReleases, retainedReleasedEarly,
                   sawMultiSlice, sawMultiSliceFinal,
                   hAdmitted, hExpired, hFinished, hPositive, hRetainedExpired,
                   hBadFirstSend, hRetriedPastTTL, hRecoveredAmbiguous, hExpiredInStop>>

\* ACK can be observed before the positive-start fact is durably engaged.
Ack(d) ==
    /\ running /\ socket[d] = "positive" /\ d \notin acked
    /\ acked' = acked \cup {d}
    /\ UNCHANGED <<origin, stamp, state, retained, referenced, references,
                   payload, claims, packets, socket, ambiguous, attempts,
                   sourceAlive, replaySelected, running, now, real, crashes,
                   civilWrong, cursor, wideSweeps, retainedReleases,
                   retainedReleasedEarly, sawMultiSlice, sawMultiSliceFinal,
                   hAdmitted, hExpired, hFinished, hPositive,
                   hRetainedExpired, hBadFirstSend, hRetriedPastTTL,
                   hRecoveredAmbiguous, hExpiredInStop>>

DurableFinish(d) ==
    /\ running /\ state[d] = "known-started" /\ d \in acked
    /\ state' = [state EXCEPT ![d] = "finished"]
    /\ referenced' = referenced \ {d} /\ references' = references - 1
    /\ payload' = (references' > 0)
    /\ claims' = claims \ {d} /\ packets' = packets \ {d}
    /\ socket' = [socket EXCEPT ![d] = "idle"]
    /\ acked' = acked \ {d} /\ ambiguous' = ambiguous \ {d}
    /\ hFinished' = hFinished \cup {d}
    /\ UNCHANGED <<origin, stamp, retained, attempts, sourceAlive,
                   replaySelected, running, now, real, crashes, civilWrong,
                   cursor, wideSweeps, retainedReleases, retainedReleasedEarly,
                   sawMultiSlice, sawMultiSliceFinal,
                   hAdmitted, hExpired, hPositive, hRetainedExpired,
                   hBadFirstSend, hRetriedPastTTL, hRecoveredAmbiguous, hExpiredInStop>>

ExpireDelivery(d) ==
    /\ ~AllowWideSweep /\ running /\ Due(stamp[d])
    /\ (state[d] \in {"pending", "claim", "ambiguous-claim"}
        \/ (Mutation = "free-started-ref" /\ state[d] = "known-started"))
    /\ LET drops == d \notin ambiguous \/ state[d] = "known-started"
       IN /\ state' = [state EXCEPT ![d] = IF drops THEN "expired"
                                          ELSE "ambiguous-claim"]
          /\ referenced' = IF drops THEN referenced \ {d} ELSE referenced
          /\ references' = references - Bit(drops)
          /\ payload' = (references' > 0)
          /\ claims' = IF drops THEN claims \ {d} ELSE claims
          /\ packets' = IF drops THEN packets \ {d} ELSE packets
          /\ socket' = IF drops THEN [socket EXCEPT ![d] = "idle"] ELSE socket
          /\ acked' = IF drops THEN acked \ {d} ELSE acked
          /\ hExpired' = IF drops THEN hExpired \cup {d} ELSE hExpired
    /\ UNCHANGED <<origin, stamp, retained, ambiguous, attempts, sourceAlive,
                   replaySelected, running, now, real, crashes, civilWrong,
                   cursor, wideSweeps, retainedReleases, retainedReleasedEarly,
                   sawMultiSlice, sawMultiSliceFinal,
                   hAdmitted, hFinished, hPositive, hRetainedExpired,
                   hBadFirstSend, hRetriedPastTTL, hRecoveredAmbiguous, hExpiredInStop>>

ExpireRetained ==
    /\ ~AllowWideSweep /\ running /\ RetainedOwns /\ Due(origin)
    /\ retained' = "expired" /\ references' = references - 1
    /\ payload' = (references' > 0) /\ hRetainedExpired' = TRUE
    /\ UNCHANGED <<origin, stamp, state, referenced, claims, packets, socket,
                   acked, ambiguous, attempts, sourceAlive, replaySelected,
                   running, now, real, crashes, civilWrong,
                   cursor, wideSweeps, retainedReleases, retainedReleasedEarly,
                   sawMultiSlice, sawMultiSliceFinal,
                   hAdmitted, hExpired, hFinished, hPositive, hBadFirstSend,
                   hRetriedPastTTL, hRecoveredAmbiguous, hExpiredInStop>>

\* Multi-slice expire_messages sweep with ExpiryCursor::WithinPublication(DeliveryId):
\* scans at most SweepSliceLimit obligations per slice, preserves claimed rows,
\* counts those rows in the slice, and releases retained at most once and only
\* on the final slice (when no obligation with idx > lastIdx remains).
\* Mutant "release-retained-on-first-slice" removes retained before remaining slices finish.
SweepExpirySlice ==
    /\ AllowWideSweep /\ running /\ cursor # "after" /\ wideSweeps < 3
    /\ Due(origin)
    /\  LET afterIdx == IF cursor = "none" THEN 0
                       ELSE IF cursor = "within_1" THEN 1
                       ELSE IF cursor = "within_2" THEN 2
                       ELSE 3
           rem == {d \in Deliveries : d > afterIdx /\ state[d] \in OwnedStates}
           firstD == IF rem = {} THEN 0 ELSE MinSet(rem)
           rem2 == rem \ {firstD}
           secondD == IF rem2 = {} THEN 0 ELSE MinSet(rem2)
           slice == (IF firstD > 0 THEN {firstD} ELSE {})
                    \cup (IF secondD > 0 THEN {secondD} ELSE {})
           lastIdx == IF secondD > 0 THEN secondD
                      ELSE IF firstD > 0 THEN firstD ELSE afterIdx
           hasMore == \E d \in Deliveries : d > lastIdx /\ state[d] \in OwnedStates
           toExpire == {d \in slice : state[d] = "pending"}
           releaseRet == IF Mutation = "release-retained-on-first-slice"
                         THEN RetainedOwns
                         ELSE (RetainedOwns /\ ~hasMore)
           nextCur == IF ~hasMore THEN "after"
                      ELSE IF lastIdx = 1 THEN "within_1"
                      ELSE IF lastIdx = 2 THEN "within_2"
                      ELSE "within_3"
           keptClaim == \E d \in slice : state[d] \in {"claim", "known-started"}
           anyClaim == \E d \in Deliveries : state[d] \in {"claim", "known-started"}
       IN /\ state' = [d \in Deliveries |->
                         IF d \in toExpire THEN "expired" ELSE state[d]]
          /\ referenced' = referenced \ toExpire
          /\ retained' = IF releaseRet THEN "expired" ELSE retained
          /\ references' = references - Cardinality(toExpire) - Bit(releaseRet)
          /\ payload' = (references' > 0)
          /\ cursor' = nextCur
          /\ wideSweeps' = wideSweeps + 1
          /\ retainedReleases' = retainedReleases + Bit(releaseRet)
          /\ retainedReleasedEarly' = (retainedReleasedEarly \/ (releaseRet /\ hasMore))
          /\ sawMultiSlice' = (sawMultiSlice \/ (hasMore /\ keptClaim))
          /\ sawMultiSliceFinal' =
                 (sawMultiSliceFinal \/ (sawMultiSlice /\ ~hasMore /\ releaseRet /\ anyClaim))
          /\ hExpired' = hExpired \cup toExpire
          /\ hRetainedExpired' = (hRetainedExpired \/ releaseRet)
          /\ UNCHANGED <<origin, stamp, claims, packets, socket, acked, ambiguous,
                         attempts, sourceAlive, replaySelected, running, now, real,
                         crashes, civilWrong, hAdmitted, hFinished, hPositive,
                         hBadFirstSend, hRetriedPastTTL, hRecoveredAmbiguous, hExpiredInStop>>

\* The source session owns neither the retained slot nor recipient work.
SourceDeath ==
    /\ ~AllowWideSweep /\ running /\ sourceAlive /\ sourceAlive' = FALSE
    /\ UNCHANGED <<origin, stamp, state, retained, referenced, references,
                   payload, claims, packets, socket, acked, ambiguous, attempts,
                   replaySelected, running, now, real, crashes, civilWrong,
                   cursor, wideSweeps, retainedReleases, retainedReleasedEarly,
                   sawMultiSlice, sawMultiSliceFinal,
                   hAdmitted, hExpired, hFinished, hPositive, hRetainedExpired,
                   hBadFirstSend, hRetriedPastTTL, hRecoveredAmbiguous, hExpiredInStop>>

Crash ==
    /\ running /\ crashes < MaxCrashes
    /\ running' = FALSE /\ crashes' = crashes + 1
    /\ socket' = [d \in Deliveries |-> "idle"]
    /\ acked' = {} /\ ambiguous' = {}
    /\ cursor' = "none"
    /\ UNCHANGED <<origin, stamp, state, retained, referenced, references,
                   payload, claims, packets, attempts, sourceAlive,
                   replaySelected, now, real, civilWrong,
                   wideSweeps, retainedReleases, retainedReleasedEarly,
                   sawMultiSlice, sawMultiSliceFinal,
                   hAdmitted, hExpired, hFinished, hPositive, hRetainedExpired,
                   hBadFirstSend, hRetriedPastTTL, hRecoveredAmbiguous, hExpiredInStop>>

\* What the broker's time advances by across a stop, counted from its last
\* anchor. A monotonic clock proven to be the same one, or a civil clock that
\* is right at both ends, gives the real time. A civil clock that is not set or
\* that was changed gives anything, but never takes time back.
Passed ==
    IF Mutation = "stop-not-counted" THEN {now}
    ELSE IF CivilClock = "right" /\ Mutation # "tick-across-break" THEN {real}
    ELSE Instants

\* Recovery cannot distinguish a claimed-but-never-sent delivery from an
\* unrecorded positive send. Expired claims remain charged.
Recover ==
    /\ ~running /\ running' = TRUE /\ ambiguous' = claims
    /\ now' \in Passed
    /\ civilWrong' = (CivilClock # "right" /\ now' # real)
    /\ LET due(d) == ~FreshAt(stamp[d], now')
       IN /\ state' = [d \in Deliveries |->
                IF state[d] = "claim" /\ due(d) THEN "ambiguous-claim"
                ELSE state[d]]
          /\ hRecoveredAmbiguous' = (hRecoveredAmbiguous
                \/ \E d \in Deliveries : state[d] = "claim" /\ due(d))
    /\ hExpiredInStop' = (Fresh(origin) /\ ~FreshAt(origin, now')
                          /\ RetainedOwns /\ state[1] = "pending")
    /\ UNCHANGED <<origin, stamp, retained, referenced, references, payload,
                   claims, packets, socket, acked, attempts, sourceAlive,
                   replaySelected, real, crashes,
                   cursor, wideSweeps, retainedReleases, retainedReleasedEarly,
                   sawMultiSlice, sawMultiSliceFinal,
                   hAdmitted, hExpired, hFinished, hPositive, hRetainedExpired,
                   hBadFirstSend, hRetriedPastTTL>>

Idle == UNCHANGED vars
Next == Tick \/ SelectReplay \/ (\E d \in Deliveries : Claim(d))
        \/ (\E d \in Deliveries : SocketStart(d))
        \/ (\E d \in Deliveries : PositiveSend(d))
        \/ (\E d \in Deliveries : DurableStarted(d))
        \/ (\E d \in Deliveries : Retry(d))
        \/ (\E d \in Deliveries : Ack(d))
        \/ (\E d \in Deliveries : DurableFinish(d))
        \/ (\E d \in Deliveries : ExpireDelivery(d))
        \/ ExpireRetained \/ SweepExpirySlice \/ SourceDeath
        \/ Crash \/ Recover \/ Idle
Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ origin \in ExpiryRecords /\ origin.interval = ExpiryInterval
    /\ stamp \in [Deliveries -> ExpiryRecords]
    /\ state \in [Deliveries -> DeliveryStates] /\ retained \in RetainedStates
    /\ referenced \subseteq Deliveries /\ references \in 0..4 /\ payload \in BOOLEAN
    /\ claims \subseteq Deliveries /\ packets \subseteq Deliveries
    /\ socket \in [Deliveries -> SocketStates]
    /\ acked \subseteq Deliveries /\ ambiguous \subseteq Deliveries
    /\ attempts \in [Deliveries -> 0..2]
    /\ sourceAlive \in BOOLEAN /\ replaySelected \in BOOLEAN /\ running \in BOOLEAN
    /\ now \in Instants /\ real \in Instants /\ crashes \in 0..MaxCrashes
    /\ civilWrong \in BOOLEAN /\ cursor \in CursorStates
    /\ wideSweeps \in 0..3 /\ retainedReleases \in 0..2
    /\ retainedReleasedEarly \in BOOLEAN
    /\ sawMultiSlice \in BOOLEAN /\ sawMultiSliceFinal \in BOOLEAN
    /\ hAdmitted \subseteq Deliveries
    /\ hExpired \subseteq Deliveries /\ hFinished \subseteq Deliveries
    /\ hPositive \subseteq Deliveries /\ hRetainedExpired \in BOOLEAN
    /\ hBadFirstSend \in BOOLEAN /\ hRetriedPastTTL \subseteq Deliveries
    /\ hRecoveredAmbiguous \in BOOLEAN /\ hExpiredInStop \in BOOLEAN

PublicationExpiryFixed ==
    /\ origin = [logical |-> Arrival, interval |-> ExpiryInterval]
    /\ \A d \in Deliveries : state[d] # "absent" => stamp[d] = origin
ReferencesExact ==
    /\ referenced = {d \in Deliveries : state[d] \in OwnedStates}
    /\ references = Cardinality(referenced) + Bit(RetainedOwns)
PayloadLifetimeExact == payload = (references > 0)
ClaimOwnershipExact ==
    /\ packets = claims /\ claims \subseteq referenced
    /\ \A d \in Deliveries : state[d] \in {"claim", "known-started"} => d \in claims
NoStaleFirstSend == ~hBadFirstSend
StartedReferenceHeld ==
    \A d \in hPositive \ hFinished : d \in referenced /\ d \in claims /\ d \in packets
\* Unless the civil clock was wrong, a message leaves no sooner than its time.
NoEarlyExpiry ==
    ~civilWrong /\ (hExpired # {} \/ hRetainedExpired) => ReallyDue
NoLostObligations ==
    /\ hAdmitted = {d \in Deliveries : state[d] # "absent"}
    /\ hExpired = {d \in Deliveries : state[d] = "expired"}
    /\ hFinished = {d \in Deliveries : state[d] = "finished"}
    /\ hRetainedExpired = (retained = "expired")
WideRetainedSingleAndFinal ==
    /\ retainedReleases <= 1
    /\ ~retainedReleasedEarly

NoPastTTLFinishWitness == ~(hRetriedPastTTL \cap hFinished # {})
NoAmbiguousExpiryWitness ==
    ~(hRecoveredAmbiguous /\ running /\ Due(origin)
      /\ \E d \in hPositive : state[d] = "ambiguous-claim"
                                /\ d \in claims /\ d \in referenced /\ d \in packets)
NoExpiryInStopWitness ==
    ~(hExpiredInStop /\ retained = "expired" /\ state[1] = "expired"
      /\ references = 0 /\ ~payload)
NoLaterThanNowWitness ==
    ~(running /\ now < origin.logical /\ 1 \in hPositive)
NoFiniteBoundaryWitness ==
    ~(now = Arrival + ExpiryInterval /\ retained = "expired" /\ state[1] = "expired"
      /\ references = 0 /\ ~payload)
NoWideMultiSliceWitness ==
    ~sawMultiSliceFinal
=============================================================================
