----------------------- MODULE MRetainedOwnership -----------------------
EXTENDS Naturals, Integers, FiniteSets, TLC

CONSTANTS MaxCrashes, StartStaleStream, Mutation
VARIABLES retained, references, payloads, liveOther, replay, frozen, finished,
          replaced, cleared, producerAlive, lastWrite, phase, receipt, retired,
          repeated, executions, running, crashes,
          staleStream, dupReplay,
          usedRetained, usedRetainedBytes, usedPubBytes
vars == <<retained, references, payloads, liveOther, replay, frozen, finished,
          replaced, cleared, producerAlive, lastWrite, phase, receipt, retired,
          repeated, executions, running, crashes,
          staleStream, dupReplay,
          usedRetained, usedRetainedBytes, usedPubBytes>>

Versions == 1..2
ReplayIds == 1..4
SelectedIds == 1..2
UnusedIds == 3..4
Bit(b) == IF b THEN 1 ELSE 0
PayloadLen(v) == IF v = 1 THEN 4 ELSE IF v = 2 THEN 2 ELSE 0
PubBytes(v)   == IF v = 1 THEN 2 ELSE IF v = 2 THEN 1 ELSE 0
Alive(refs) == {v \in Versions : refs[v] > 0}
ReplayCount(rs, v) == Cardinality({i \in ReplayIds : rs[i] = v})
ExpectedReferences == [v \in Versions |-> Bit(retained = v)
                       + Bit(liveOther /\ v = 1) + ReplayCount(replay, v)]
ExpectedUsedRetained == Bit(retained > 0)
ExpectedUsedRetainedBytes == IF retained > 0
                             THEN PayloadLen(retained) + PubBytes(retained) ELSE 0
ExpectedUsedPubBytes ==
    Bit(retained = 1 \/ liveOther) * PubBytes(1)
    + Bit(retained = 2) * PubBytes(2)
    + ReplayCount(replay, 1) * PubBytes(1)
    + ReplayCount(replay, 2) * PubBytes(2)

Init == /\ retained = 1 /\ references = [v \in Versions |-> IF v = 1 THEN 2 ELSE 0]
        /\ payloads = {1} /\ liveOther = TRUE
        /\ replay = [i \in ReplayIds |-> 0]
        /\ frozen = [i \in ReplayIds |-> 0]
        /\ finished = [i \in ReplayIds |-> FALSE]
        /\ replaced = FALSE /\ cleared = FALSE /\ producerAlive = TRUE
        /\ lastWrite = 1 /\ phase = "idle" /\ receipt = FALSE /\ retired = FALSE
        /\ repeated = FALSE /\ executions = 0
        /\ running = TRUE /\ crashes = 0
        /\ staleStream = StartStaleStream /\ dupReplay = FALSE
        /\ usedRetained = 1
        /\ usedRetainedBytes = PayloadLen(1) + PubBytes(1)
        /\ usedPubBytes = PubBytes(1)

SubmitReplay == /\ running /\ phase = "idle" /\ phase' = "submitted"
                /\ UNCHANGED <<retained, references, payloads, liveOther,
                               replay, frozen, finished, replaced, cleared,
                               producerAlive, lastWrite, receipt, retired,
                               repeated, executions, running, crashes,
                               staleStream, dupReplay,
                               usedRetained, usedRetainedBytes, usedPubBytes>>

\* Selection freezes at this actual commit, not at submission. Two ordered
\* RH0 filter occurrences each select the current topic for subscriber A.
\* An inline RH=0 SUBSCRIBE atomically deletes any stale replay_streams row
\* for (session, filter); mutant "stale-paged-on-inline-restart" forgets to.
CommitReplay ==
    /\ running /\ phase = "submitted"
    /\ replay' = [i \in ReplayIds |-> IF i \in SelectedIds THEN retained ELSE 0]
    /\ frozen' = replay'
    /\ references' = [v \in Versions |-> references[v] + 2 * Bit(retained = v)]
    /\ payloads' = Alive(references')
    /\ usedPubBytes' = usedPubBytes + 2 * PubBytes(retained)
    /\ staleStream' = IF Mutation = "stale-paged-on-inline-restart"
                      THEN staleStream ELSE FALSE
    /\ phase' = "unknown" /\ receipt' = TRUE /\ executions' = executions + 1
    /\ UNCHANGED <<retained, liveOther, finished, replaced, cleared,
                   producerAlive, lastWrite, retired, repeated, running, crashes,
                   dupReplay, usedRetained, usedRetainedBytes>>

\* A pre-existing paged replay_streams row may finish cleanly before an inline
\* RH=0 restart; if left behind after CommitReplay, serving it creates a duplicate.
ServeStaleStreamPage ==
    /\ running /\ staleStream /\ retained > 0 /\ ~dupReplay
    /\ staleStream' = FALSE
    /\ dupReplay' = (phase \notin {"idle", "submitted"})
    /\ UNCHANGED <<retained, references, payloads, liveOther, replay, frozen,
                   finished, replaced, cleared, producerAlive, lastWrite, phase,
                   receipt, retired, repeated, executions, running, crashes,
                   usedRetained, usedRetainedBytes, usedPubBytes>>

ResolveSameOperation == /\ running /\ phase = "unknown" /\ receipt
                        /\ phase' = "known"
                        /\ UNCHANGED <<retained, references, payloads, liveOther,
                                       replay, frozen, finished, replaced, cleared,
                                       producerAlive, lastWrite, receipt, retired,
                                       repeated, executions, running, crashes,
                                       staleStream, dupReplay,
                                       usedRetained, usedRetainedBytes, usedPubBytes>>
ConsumeResult == /\ running /\ phase = "known" /\ phase' = "consumed"
                 /\ UNCHANGED <<retained, references, payloads, liveOther,
                                replay, frozen, finished, replaced, cleared,
                                producerAlive, lastWrite, receipt, retired,
                                repeated, executions, running, crashes,
                                staleStream, dupReplay,
                                usedRetained, usedRetainedBytes, usedPubBytes>>
CollectReceipt == /\ running /\ phase = "consumed" /\ receipt
                  /\ receipt' = FALSE /\ retired' = TRUE
                  /\ UNCHANGED <<retained, references, payloads, liveOther,
                                 replay, frozen, finished, replaced, cleared,
                                 producerAlive, lastWrite, phase, repeated,
                                 executions, running, crashes,
                                 staleStream, dupReplay,
                                 usedRetained, usedRetainedBytes, usedPubBytes>>

\* The bounded reserved range includes unused positions 3/4. After collection,
\* the compact retired guard must forbid materializing them by an old command.
RepeatRetiredReplay ==
    /\ running /\ retired /\ ~repeated
    /\ repeated' = TRUE
    /\ LET broken == Mutation = "reexecute-retired"
       IN /\ replay' = IF broken
                       THEN [i \in ReplayIds |-> IF i \in UnusedIds THEN retained ELSE replay[i]]
                       ELSE replay
          /\ references' = [v \in Versions |-> references[v]
                               + IF broken THEN 2 * Bit(retained = v) ELSE 0]
          /\ payloads' = Alive(references')
          /\ usedPubBytes' = usedPubBytes + IF broken THEN 2 * PubBytes(retained) ELSE 0
          /\ executions' = executions + Bit(broken)
    /\ UNCHANGED <<retained, liveOther, frozen, finished, replaced, cleared,
                   producerAlive, lastWrite, phase, receipt, retired, running, crashes,
                   staleStream, dupReplay, usedRetained, usedRetainedBytes>>

Replace ==
    /\ running /\ producerAlive /\ ~replaced
    /\ retained' = 2 /\ replaced' = TRUE /\ lastWrite' = 2
    /\ replay' = IF Mutation = "retarget-replay"
                 THEN [i \in ReplayIds |-> IF replay[i] > 0 THEN 2 ELSE 0]
                 ELSE replay
    /\ LET ordinary == [v \in Versions |-> references[v]
                         + Bit(v = 2) - Bit(retained = v)
                         + ReplayCount(replay', v) - ReplayCount(replay, v)]
       IN references' = IF Mutation = "free-old-payload" /\ retained # 0 /\ retained # 2
                         THEN [ordinary EXCEPT ![retained] = 0] ELSE ordinary
    /\ payloads' = Alive(references')
    /\ usedRetained' = 1
    /\ usedRetainedBytes' = PayloadLen(2) + PubBytes(2)
    /\ usedPubBytes' = usedPubBytes
                       - Bit(retained = 1 /\ ~liveOther) * PubBytes(1)
                       + Bit(retained # 2) * PubBytes(2)
                       + (ReplayCount(replay', 1) - ReplayCount(replay, 1)) * PubBytes(1)
                       + (ReplayCount(replay', 2) - ReplayCount(replay, 2)) * PubBytes(2)
    /\ UNCHANGED <<liveOther, frozen, finished, cleared, producerAlive,
                   phase, receipt, retired, repeated, executions, running, crashes,
                   staleStream, dupReplay>>

Clear ==
    /\ running /\ producerAlive /\ ~cleared
    /\ retained' = 0 /\ cleared' = TRUE /\ lastWrite' = 0
    /\ references' = [v \in Versions |-> references[v] - Bit(retained = v)]
    /\ payloads' = Alive(references')
    /\ usedRetained' = 0
    /\ usedRetainedBytes' = 0
    /\ usedPubBytes' = usedPubBytes
                       - Bit(retained = 1 /\ ~liveOther) * PubBytes(1)
                       - Bit(retained = 2) * PubBytes(2)
    /\ UNCHANGED <<liveOther, replay, frozen, finished, replaced, producerAlive,
                   phase, receipt, retired, repeated, executions, running, crashes,
                   staleStream, dupReplay>>

ProducerDeath ==
    /\ running /\ producerAlive /\ producerAlive' = FALSE
    /\ LET broken == Mutation = "producer-owns-retained"
       IN /\ retained' = IF broken THEN 0 ELSE retained
          /\ references' = [v \in Versions |-> references[v]
                              - IF broken THEN Bit(retained = v) ELSE 0]
          /\ usedRetained' = IF broken THEN 0 ELSE usedRetained
          /\ usedRetainedBytes' = IF broken THEN 0 ELSE usedRetainedBytes
          /\ usedPubBytes' = IF broken
                             THEN usedPubBytes
                                  - Bit(retained = 1 /\ ~liveOther) * PubBytes(1)
                                  - Bit(retained = 2) * PubBytes(2)
                             ELSE usedPubBytes
    /\ payloads' = Alive(references')
    /\ UNCHANGED <<liveOther, replay, frozen, finished, replaced, cleared,
                   lastWrite, phase, receipt, retired, repeated, executions,
                   running, crashes, staleStream, dupReplay>>

FinishOther == /\ running /\ liveOther /\ liveOther' = FALSE
               /\ references' = [references EXCEPT ![1] = @ - 1]
               /\ payloads' = Alive(references')
               /\ usedPubBytes' = usedPubBytes - Bit(retained # 1) * PubBytes(1)
               /\ UNCHANGED <<retained, replay, frozen, finished, replaced,
                              cleared, producerAlive, lastWrite, phase, receipt,
                              retired, repeated, executions, running, crashes,
                              staleStream, dupReplay, usedRetained, usedRetainedBytes>>

FinishReplay(i) ==
    /\ running /\ i \in ReplayIds /\ replay[i] > 0
    /\ references' = [references EXCEPT ![replay[i]] = @ - 1]
    /\ replay' = [replay EXCEPT ![i] = 0]
    /\ finished' = [finished EXCEPT ![i] = TRUE]
    /\ payloads' = Alive(references')
    /\ usedPubBytes' = usedPubBytes - PubBytes(replay[i])
    /\ UNCHANGED <<retained, liveOther, frozen, replaced, cleared, producerAlive,
                   lastWrite, phase, receipt, retired, repeated, executions,
                   running, crashes, staleStream, dupReplay,
                   usedRetained, usedRetainedBytes>>

\* A process cut loses availability, not committed business/receipt state.
\* The concrete epoch/recovery protocol is an explicit assumption here.
Crash == /\ running /\ crashes < MaxCrashes
         /\ running' = FALSE /\ crashes' = crashes + 1
         /\ UNCHANGED <<retained, references, payloads, liveOther, replay, frozen,
                        finished, replaced, cleared, producerAlive, lastWrite,
                        phase, receipt, retired, repeated, executions,
                        staleStream, dupReplay,
                        usedRetained, usedRetainedBytes, usedPubBytes>>
Recover == /\ ~running /\ running' = TRUE
           /\ UNCHANGED <<retained, references, payloads, liveOther, replay, frozen,
                          finished, replaced, cleared, producerAlive, lastWrite,
                          phase, receipt, retired, repeated, executions, crashes,
                          staleStream, dupReplay,
                          usedRetained, usedRetainedBytes, usedPubBytes>>
Idle == UNCHANGED vars
Next == SubmitReplay \/ CommitReplay \/ ServeStaleStreamPage
        \/ ResolveSameOperation \/ ConsumeResult
        \/ CollectReceipt \/ RepeatRetiredReplay \/ Replace \/ Clear
        \/ ProducerDeath \/ FinishOther \/ (\E i \in ReplayIds : FinishReplay(i))
        \/ Crash \/ Recover \/ Idle
Spec == Init /\ [][Next]_vars

TypeOK == /\ retained \in 0..2 /\ references \in [Versions -> 0..6]
          /\ payloads \subseteq Versions /\ liveOther \in BOOLEAN
          /\ replay \in [ReplayIds -> 0..2] /\ frozen \in [ReplayIds -> 0..2]
          /\ finished \in [ReplayIds -> BOOLEAN]
          /\ replaced \in BOOLEAN /\ cleared \in BOOLEAN /\ producerAlive \in BOOLEAN
          /\ lastWrite \in 0..2
          /\ phase \in {"idle", "submitted", "unknown", "known", "consumed"}
          /\ receipt \in BOOLEAN /\ retired \in BOOLEAN /\ repeated \in BOOLEAN
          /\ executions \in 0..2 /\ running \in BOOLEAN /\ crashes \in 0..MaxCrashes
          /\ staleStream \in BOOLEAN /\ dupReplay \in BOOLEAN
          /\ usedRetained \in 0..1 /\ usedRetainedBytes \in 0..6 /\ usedPubBytes \in 0..12

ReferencesExact == references = ExpectedReferences
PayloadLifetimeExact == payloads = Alive(ExpectedReferences)
CountersMatchTables ==
    /\ usedRetained = ExpectedUsedRetained
    /\ usedRetainedBytes = ExpectedUsedRetainedBytes
    /\ usedPubBytes = ExpectedUsedPubBytes
FrozenReplay == \A i \in ReplayIds : replay[i] = IF finished[i] THEN 0 ELSE frozen[i]
RetainedIndependentOfProducer == retained = lastWrite
NoReexecution == executions <= 1
RetirementRequiresConsumption == retired => phase = "consumed"
NoStaleStreamDuplicate ==
    /\ ~dupReplay
    /\ (phase \notin {"idle", "submitted"} => ~staleStream)

NoOwnershipWitness == ~(retired /\ replaced /\ ~producerAlive /\ retained = 2
                         /\ replay[1] = 1 /\ replay[2] = 1 /\ liveOther
                         /\ payloads = Versions)
=============================================================================
