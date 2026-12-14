-------------------------- MODULE MReadBehindEnd --------------------------
(***************************************************************************)
(* What may end a connection while a publication waits for a slot of the  *)
(* receive window (records 0060 and 0076 point 5 with its amendment), as   *)
(* written in crates/mqttiumd/src/runtime.rs and receiving.rs. It extends  *)
(* MReadBehind: the stream also holds a DISCONNECT, packets that do not    *)
(* decode, a second CONNECT, a publication beyond what the window can      *)
(* become, and other packets; the transport may end or fail after any      *)
(* prefix of it.                                                           *)
(*                                                                         *)
(*   Read            the reading loops of Runtime::connections_at          *)
(*   Overtakes       Peer::overtakes_deferred                              *)
(*   Blocking        Runtime::blocking_decision                            *)
(*   PacketAt        Runtime::packet_at, Runtime::refuse_receive_maximum   *)
(*   Judge           Runtime::judge_prefix with ShadowWindow::admit, its   *)
(*                   releases those of Runtime::window_releases            *)
(*   InputEnded      Runtime::on_input_ended                               *)
(*   TakeFailure     Runtime::close_at_transport_end                       *)
(*   Lookahead       Runtime::cold_peer_prelude: Peer::lookahead_blocked,  *)
(*                   Window::all_wait_for_remote_pubrel                    *)
(*   Resume          Runtime::retry_deferred_publish                       *)
(*   WireDeadline    Runtime::close_overdue_wire                           *)
(*   OwnClose        Runtime::close_decided, Runtime::start_takeover       *)
(*                                                                         *)
(* The window has two slots; identifiers 1 and 2 hold them at the start.   *)
(* Two packets fit behind the waiting publication. A stream position is    *)
(* the identity of a packet. `facts` and `log` are history: no guard reads *)
(* their ghost parts (`ref`, `bad`), and `Ref` is written apart from       *)
(* `Judge`, counting releases instead of completing occurrences.           *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets
CONSTANTS Mutation, Scenario, HeldJudged, DeadlineJudged
\* HeldJudged: the close on the lookahead bound reads the decoded prefix
\* first (Runtime::close_decided: what is kept behind, the held packet, the
\* lane). TRUE is the code; FALSE is the code before that repair, which
\* judged `behind` only (Runtime::blocking_decision).
\* DeadlineJudged: the wire progress deadline of a waiting publication reads
\* the decoded prefix first (Runtime::close_decided from
\* Runtime::close_overdue_wire and Runtime::retry_deferred_publish). TRUE is
\* the code; FALSE is the code before that repair, which closed at once.

Ids == 1..5
Cap == 2
BehindCap == 2
Pkt(k, i) == [k |-> k, id |-> i]
P(i) == Pkt("P", i)      \* a QoS 2 PUBLISH
R(i) == Pkt("R", i)      \* a PUBREL
D == Pkt("D", 0)         \* a valid DISCONNECT
X == Pkt("X", 0)         \* a packet that does not decode (a PINGREQ with a payload)
XP(i) == Pkt("XP", i)    \* a PUBLISH that does not decode, raw identifier i
XR == Pkt("XR", 0)       \* a PUBREL of identifier zero: does not decode
C == Pkt("C", 0)         \* a second CONNECT
G == Pkt("G", 0)         \* any other packet that decodes (PINGREQ)

Streams == { <<P(3), D>>,
             <<P(3), D, XR>>,
             <<P(3), X, R(1)>>,
             <<P(3), XP(1), R(1)>>,
             <<P(3), C, D>>,
             <<P(3), P(4), D>>,
             <<P(3), P(4), R(1)>>,
             <<P(3), R(1), P(4), D>>,
             <<P(3), X, G, G>>,
             <<P(3), G, G, D>>,
             <<P(3), G, G, X>>,
             <<P(3), G, G, G, D>> }
Win(a, b) == [i \in Ids |-> CASE i = 1 -> a [] i = 2 -> b [] OTHER -> "Free"]
\* RecQueued: ReceiveStep::Pubrec, the PUBREC not written. RecWritten:
\* RemotePubrel. Releasing: the PUBREL applied, its PUBCOMP queued.
\* OwnAck: a QoS 1 occurrence, its PUBACK queued. The last two are the
\* occurrences Runtime::window_releases lists.
Windows(v) == IF v = "V311"
              THEN { Win("RecWritten", "RecWritten"), Win("RecQueued", "RecWritten"),
                     Win("OwnAck", "RecWritten") }
              ELSE { Win("RecWritten", "OwnAck"), Win("RecWritten", "RecWritten") }
RW == Win("RecWritten", "RecWritten")
RA == Win("RecWritten", "OwnAck")
\* A scenario fixes the version, the window, the stream and how the peer's
\* input may end ({} : the client keeps its connection open). "All" is
\* every combination; the others are the sequences of repository tests.
\* `whole`: the end follows the whole stream (a test ends its stream once
\* the transport decoded its last packet). `paused`: no terminal answer is
\* written before the close is decided (a test that pauses the progress
\* of the pending PUBACK). `timer`: the wire progress deadline may fire
\* (WireDeadline); a test reads its burst well within it. `own`: the broker
\* may close for a reason of its own (OwnClose).
Sc(v, w, st, e) == [vers |-> {v}, wins |-> {w}, streams |-> {st}, ends |-> e,
                    whole |-> TRUE, paused |-> FALSE, timer |-> FALSE, own |-> FALSE]
Paused(sc) == [sc EXCEPT !.paused = TRUE]
Scen == CASE Scenario = "All" -> [vers |-> {"V311", "V5"}, wins |-> {},
                                   streams |-> Streams, ends |-> {"fin", "fail"},
                                   whole |-> FALSE, paused |-> FALSE, timer |-> TRUE,
                                   own |-> TRUE]
          [] Scenario = "DisconnectFin" -> Sc("V311", RW, <<P(3), D>>, {"fin"})
          [] Scenario = "DisconnectThenBadPubrel" -> Sc("V311", RW, <<P(3), D, XR>>, {"fin"})
          [] Scenario = "TwoOverOneRelease" -> Paused(Sc("V5", RA, <<P(3), P(4), D>>, {"fin"}))
          [] Scenario = "MalformedThenPubrelFin" -> Sc("V311", RW, <<P(3), X, R(1)>>, {"fin"})
          [] Scenario = "PubrelBehindMalformed" -> Sc("V311", RW, <<P(3), X, R(1)>>, {})
          [] Scenario = "FullLookaheadError" -> Sc("V311", RW, <<P(3), X, G, G>>, {})
          [] Scenario = "RefusalThenRelease" -> Paused(Sc("V5", RA, <<P(3), P(4), R(1)>>, {}))
          [] Scenario = "HeldDisconnect" -> Sc("V311", RW, <<P(3), G, G, D>>, {})
          [] Scenario = "HeldMalformed" -> Sc("V311", RW, <<P(3), G, G, X>>, {})
          [] Scenario = "LaneBehindHeld" -> Sc("V311", RW, <<P(3), G, G, G, D>>, {})
          [] Scenario = "DisconnectBehindOwnClose" -> [Sc("V311", RW, <<P(3), D>>, {}) EXCEPT !.own = TRUE]
          [] Scenario = "DisconnectBehindWire" -> [Paused(Sc("V5", RA, <<P(3), D>>, {})) EXCEPT !.timer = TRUE]
          [] Scenario = "PubrelBeforeExcess" -> Sc("V5", RA, <<P(3), R(1), P(4), D>>, {"fail"})

VARIABLES ver, stream, slots, dec, tend, endAt, failed, taken, behind, held,
          deferred, facts, phase, log
vars == <<ver, stream, slots, dec, tend, endAt, failed, taken, behind, held,
          deferred, facts, phase, log>>

NoFacts == [code |-> "none", ref |-> "none"]
Init == /\ ver \in Scen.vers
        /\ slots \in IF Scen.wins = {} THEN Windows(ver) ELSE Scen.wins
        /\ stream \in Scen.streams
        /\ dec = 0 /\ tend = "none" /\ endAt = 0 /\ failed = FALSE /\ taken = 0
        /\ behind = <<>> /\ held = 0 /\ deferred = 0 /\ facts = NoFacts
        /\ phase = "Open" /\ log = <<>>

Max(S) == CHOOSE x \in S : \A y \in S : x >= y
Occupied(w) == Cardinality({i \in Ids : w[i] # "Free"})
Releases(w) == {i \in Ids : w[i] \in {"OwnAck", "Releasing"}}
\* Window::publish_qos: refreshes an identifier present, else takes a slot.
Admits(w, i) == w[i] # "Free" \/ Occupied(w) < Cap
\* raw_publish_id: none (NoId) for a packet that is not a PUBLISH.
NoId == 99
RawPubId(p) == IF p.k \in {"P", "XP"} THEN p.id ELSE NoId
RelHeader(p) == p.k \in {"R", "XR"}       \* first >> 4 == 6
WaitId == IF deferred = 0 THEN NoId ELSE stream[deferred].id
Overtakes(p) == /\ RelHeader(p) /\ p.id # WaitId
                /\ \A i \in 1..Len(behind) : RawPubId(stream[behind[i]]) # p.id
Seq0(k) == IF k = 0 THEN <<>> ELSE <<k>>
LanePos == [i \in 1..(dec - taken) |-> taken + i]
\* What was decoded and neither applied nor discarded, in reception order.
Pending == Seq0(deferred) \o behind \o Seq0(held) \o LanePos
Pkts(ps) == [i \in 1..Len(ps) |-> stream[ps[i]]]
None == [at |-> 0, code |-> "none"]

(* ---- Runtime::judge_prefix ------------------------------------------- *)
\* An occurrence refreshed by a publication of the prefix (serial 0) is
\* "Pub0": no release completes it any more (Window::complete_frame).
ShadowPublish(w, i) == IF Admits(w, i) THEN [ok |-> TRUE, w |-> [w EXCEPT ![i] = "Pub0"]]
                       ELSE [ok |-> FALSE, w |-> w]
RECURSIVE PopLoop(_, _, _)
PopLoop(w, rels, i) ==
    IF rels = {} THEN [ok |-> FALSE, w |-> w, rels |-> rels]
    ELSE LET r == Max(rels) IN
         IF w[r] \in {"OwnAck", "Releasing"}
         THEN LET pub == ShadowPublish([w EXCEPT ![r] = "Free"], i)
              IN [ok |-> pub.ok, w |-> pub.w, rels |-> rels \ {r}]
         ELSE PopLoop(w, rels \ {r}, i)
\* ShadowWindow::admit. AnyRelease: any pending release excuses every
\* publication over the window and takes no slot (the code before the
\* releases were counted).
ShadowAdmit(st, i) ==
    LET pub == ShadowPublish(st.w, i) IN
    IF pub.ok THEN [ok |-> TRUE, w |-> pub.w, rels |-> st.rels]
    ELSE IF ver = "V311" THEN [ok |-> TRUE, w |-> st.w, rels |-> st.rels]
    ELSE IF Mutation = "AnyRelease" THEN [ok |-> st.rels # {}, w |-> st.w, rels |-> st.rels]
    ELSE PopLoop(st.w, st.rels, i)
RECURSIVE JudgeFrom(_, _, _)
JudgeFrom(q, n, st) ==
    IF n > Len(q) THEN None
    ELSE LET p == q[n] IN
         CASE p.k = "C" -> [at |-> n, code |-> "second_connect"]
           [] p.k \in {"X", "XP", "XR"} -> [at |-> n, code |-> "packet_refused"]
           [] p.k = "D" -> [at |-> n, code |-> "client_disconnect"]
           [] p.k = "P" -> LET a == ShadowAdmit(st, p.id) IN
                           IF a.ok THEN JudgeFrom(q, n + 1, [w |-> a.w, rels |-> a.rels])
                           ELSE [at |-> n, code |-> "receive_maximum"]
           [] OTHER -> JudgeFrom(q, n + 1, st)
\* The positions `ps` read after the waiting publication, which takes its
\* place first (pressure, judged when it was read).
Judge(ps) ==
    LET st0 == [w |-> slots, rels |-> Releases(slots)]
        st == IF deferred = 0 THEN st0 ELSE LET a == ShadowAdmit(st0, WaitId)
                                            IN [w |-> a.w, rels |-> a.rels]
        j == JudgeFrom(Pkts(ps), 1, st)
    IN IF j.at = 0 THEN None ELSE [at |-> ps[j.at], code |-> j.code]
Blocking == IF behind = <<>> THEN None ELSE Judge(behind)

(* ---- The reference: the first deciding packet in reception order ---- *)
\* Written apart from Judge, on a count of slots and of releases. Each
\* release excuses one publication over the window (MQTT 5 4.9: the quota
\* comes back with a PUBACK or PUBCOMP the client may have received).
\* MQTT 3.1.1 announces no maximum: a publication over it is pressure.
\* No stream reuses an identifier, so the count needs no identity.
RECURSIVE RefFrom(_, _, _, _, _)
RefFrom(ps, n, occ, present, budget) ==
    IF n > Len(ps) THEN "none"
    ELSE LET p == stream[ps[n]]
             next(o, pr, b) == RefFrom(ps, n + 1, o, pr, b)
         IN CASE p.k = "C" -> "second_connect"
              [] p.k \in {"X", "XP", "XR"} -> "packet_refused"
              [] p.k = "D" -> "client_disconnect"
              [] p.k = "P" ->
                   IF p.id \in present THEN next(occ, present, budget)
                   ELSE IF occ < Cap THEN next(occ + 1, present \cup {p.id}, budget)
                   ELSE IF ver = "V5" /\ budget > 0
                        THEN next(occ, present \cup {p.id}, budget - 1)
                   ELSE IF ver = "V311" \/ ps[n] = deferred
                        THEN next(occ, present, budget)
                   ELSE "receive_maximum"
              [] OTHER -> next(occ, present, budget)
Ref(ps) == RefFrom(ps, 1, Occupied(slots), {i \in Ids : slots[i] # "Free"},
                   Cardinality(Releases(slots)))

Entry(e, k, bad) == [e |-> e, k |-> k, bad |-> bad]
\* A decision to close, latched once (Runtime::latch_close_facts). The
\* reference is read on what was pending when it was taken.
Decide(code, ps, ph) ==
    /\ facts' = [code |-> code, ref |-> Ref(ps)]
    /\ phase' = ph
    /\ log' = Append(log, Entry("decide", 0, FALSE))

Remove(s, k) == SelectSeq(s, LAMBDA x : x # k)

(* ---- Runtime::packet_at on the packet at position k ------------------ *)
PacketAt(k, ps, ghost) ==
    LET p == stream[k] IN
    CASE p.k = "P" ->
           IF Admits(slots, p.id)
           THEN /\ slots' = [slots EXCEPT ![p.id] = "RecQueued"]
                /\ log' = Append(log, Entry("admit", k, FALSE))
                /\ UNCHANGED <<deferred, facts, phase>>
           \* MQTT 3.1.1: pressure. MQTT 5: an answer that may free a slot
           \* is queued (a wire wait), else a Receive Maximum violation.
           ELSE IF ver = "V311" \/ Releases(slots) # {}
           THEN /\ deferred' = k
                /\ UNCHANGED <<slots, facts, phase, log>>
           ELSE /\ Decide("receive_maximum", ps, "Closing")
                /\ UNCHANGED <<slots, deferred>>
      [] p.k = "R" ->
           /\ slots' = IF slots[p.id] \in {"RecWritten", "RecQueued"}
                       THEN [slots EXCEPT ![p.id] = "Releasing"] ELSE slots
           /\ log' = Append(log, ghost)
           /\ UNCHANGED <<deferred, facts, phase>>
      [] p.k = "G" ->
           /\ log' = Append(log, ghost)
           /\ UNCHANGED <<slots, deferred, facts, phase>>
      [] p.k \in {"X", "XP", "XR"} ->
           /\ Decide("packet_refused", ps, "Closing") /\ UNCHANGED <<slots, deferred>>
      [] p.k = "D" ->
           /\ Decide("client_disconnect", ps, "Closing") /\ UNCHANGED <<slots, deferred>>
      [] p.k = "C" ->
           /\ Decide("second_connect", ps, "Closing") /\ UNCHANGED <<slots, deferred>>

\* The next packet a reading loop takes: from what was kept behind once no
\* publication waits, else the held packet, else the transport's lane.
Src == IF deferred = 0 /\ behind # <<>> THEN "behind"
       ELSE IF held # 0 THEN "held"
       ELSE IF taken < dec THEN "lane" ELSE "none"
Reading == phase = "Open" /\ facts.code = "none"

Read ==
    /\ Reading /\ Src # "none"
    /\ LET k == CASE Src = "behind" -> behind[1] [] Src = "held" -> held
                     [] Src = "lane" -> taken + 1
           p == stream[k]
           b0 == IF Src = "behind" THEN Tail(behind) ELSE behind
           h0 == IF Src = "held" THEN 0 ELSE held
           t0 == IF Src = "lane" THEN taken + 1 ELSE taken
           blk == Blocking
           \* A PUBREL meets the packets kept behind: one that ends the
           \* connection is read now (Runtime::close_on_blocking_decision).
           \* PassTerminal: no such check. BlockOnly: the PUBREL is kept
           \* behind instead, and nothing is decided.
           ends == /\ deferred # 0 /\ RelHeader(p) /\ blk.at # 0
                   /\ Mutation \notin {"PassTerminal", "BlockOnly"}
           keep == /\ deferred # 0 /\ ~ends
                   /\ (~Overtakes(p) \/ (Mutation = "BlockOnly" /\ RelHeader(p) /\ blk.at # 0))
       IN
       IF ends THEN
            /\ behind' = Remove(behind, blk.at) /\ held' = h0 /\ taken' = t0
            /\ Decide(blk.code, Pending, "Closing")
            /\ UNCHANGED <<slots, deferred>>
       ELSE IF keep THEN
            \* Peer::keep_behind, or the held packet when it is refused.
            IF Len(b0) < BehindCap
            THEN /\ behind' = Append(b0, k) /\ held' = h0 /\ taken' = t0
                 /\ UNCHANGED <<slots, deferred, facts, phase, log>>
            ELSE /\ Src = "lane"
                 /\ held' = k /\ taken' = t0
                 /\ UNCHANGED <<behind, slots, deferred, facts, phase, log>>
       ELSE \* Ordinary reading, or a PUBREL going ahead of the waiting
            \* publication. `bad`: what it passed holds a deciding packet.
            /\ behind' = b0 /\ held' = h0 /\ taken' = t0
            /\ PacketAt(k, Pending,
                        IF deferred # 0
                        THEN Entry("pass", k, Ref(Seq0(deferred) \o behind) # "none")
                        ELSE Entry("apply", k, FALSE))
    /\ UNCHANGED <<ver, stream, dec, tend, endAt, failed>>

\* Runtime::take_up_decoded_prefix: the prefix the transport decoded, read
\* once in reception order, nothing admitted. NoScan: none (the code
\* before a transport's end stopped overtaking what it decoded).
Scan == IF Mutation = "NoScan" THEN None ELSE Judge(behind \o Seq0(held) \o LanePos)

\* The end of the peer's input, taken in order behind what was decoded
\* before it (Incoming::InputEnded, Runtime::on_input_ended).
InputEnded ==
    /\ Reading /\ tend = "fin" /\ Src = "none"
    /\ LET s == Scan IN
       IF s.at # 0 THEN Decide(s.code, Pending, "Closing") ELSE Decide("eof", Pending, "Closing")
    /\ UNCHANGED <<ver, stream, slots, dec, tend, endAt, failed, taken, behind, held, deferred>>

\* A failure of the transport, taken by the core at any point after it:
\* the lane's last item, or a write receipt (Runtime::close_at_transport_end).
TakeFailure ==
    /\ failed /\ phase # "Retired"
    /\ IF facts.code = "none"
       THEN LET s == Scan IN
            IF s.at # 0 THEN Decide(s.code, Pending, "Retired")
            ELSE Decide("reset", Pending, "Retired")
       ELSE /\ phase' = "Retired" /\ UNCHANGED <<facts, log>>
    /\ UNCHANGED <<ver, stream, slots, dec, tend, endAt, failed, taken, behind, held, deferred>>

\* MQTT 3.1.1: the held packet neither fits nor passes and only the peer
\* can free a slot (Runtime::cold_peer_prelude, then Runtime::close_decided).
\* BoundFirst: the close on the bound whatever is kept behind (the code
\* before the full lookahead was judged). NoLane: the held packet judged
\* but not the lane behind it.
AllOwed == Occupied(slots) = Cap /\ \A i \in Ids : slots[i] \in {"Free", "RecWritten"}
Lookahead ==
    /\ Reading /\ ver = "V311" /\ deferred # 0 /\ held # 0
    /\ Len(behind) >= BehindCap /\ ~Overtakes(stream[held]) /\ AllOwed
    /\ LET blk == CASE Mutation = "BoundFirst" -> None
                    [] HeldJudged /\ Mutation = "NoLane" -> Judge(behind \o Seq0(held))
                    [] HeldJudged -> Judge(behind \o Seq0(held) \o LanePos)
                    [] OTHER -> Blocking
       IN
       IF blk.at # 0
       THEN Decide(blk.code, Pending, "Closing")
       ELSE Decide("receive_lookahead_capacity", Pending, "Retired")
    /\ UNCHANGED <<ver, stream, slots, dec, tend, endAt, failed, taken, behind, held, deferred>>

\* MQTT 5: the waiting publication's wire progress deadline passes while
\* its window still refuses it (Runtime::close_overdue_wire,
\* Runtime::retry_deferred_publish). A timer: it may fire at any time of
\* the wait and is not fair.
WireDeadline ==
    /\ Scen.timer /\ Reading /\ ver = "V5" /\ deferred # 0 /\ ~Admits(slots, WaitId)
    /\ LET s == IF DeadlineJudged THEN Scan ELSE None IN
       IF s.at # 0 THEN Decide(s.code, Pending, "Closing")
       ELSE Decide("wire_progress_deadline", Pending, "Retired")
    /\ UNCHANGED <<ver, stream, slots, dec, tend, endAt, failed, taken, behind, held, deferred>>

\* Runtime::retry_deferred_publish. AdmitWhileClosing: no test of the
\* decision (the code before a decided close stopped admissions).
\* A close the broker decides for a reason of its own at any time: Keep
\* Alive and the other connection deadlines, a take-over, the shutdown, a
\* delivery over the client's maximum packet size. Runtime::close_decided
\* reads the decoded prefix first (Runtime::start_takeover before its
\* notice). OwnUnjudged: the code before that repair, a close at once.
OwnClose ==
    /\ Scen.own /\ Reading
    /\ LET s == IF Mutation = "OwnUnjudged" THEN None ELSE Scan IN
       IF s.at # 0 THEN Decide(s.code, Pending, "Closing")
       ELSE Decide("own_reason", Pending, "Retired")
    /\ UNCHANGED <<ver, stream, slots, dec, tend, endAt, failed, taken, behind, held, deferred>>

Resume ==
    /\ deferred # 0
    /\ IF Mutation = "AdmitWhileClosing" THEN phase # "Retired" ELSE Reading
    /\ Admits(slots, WaitId)
    /\ slots' = [slots EXCEPT ![WaitId] = "RecQueued"]
    /\ deferred' = 0
    /\ log' = Append(log, Entry("admit", deferred, FALSE))
    /\ UNCHANGED <<ver, stream, dec, tend, endAt, failed, taken, behind, held, facts, phase>>

\* Window::pubrec_written, from Runtime::written_complete.
WriteRec == /\ phase # "Retired"
            /\ \E i \in Ids : slots[i] = "RecQueued" /\ slots' = [slots EXCEPT ![i] = "RecWritten"]
            /\ UNCHANGED <<ver, stream, dec, tend, endAt, failed, taken, behind, held,
                           deferred, facts, phase, log>>
\* Peer::receiving_complete: a terminal answer written frees its slot, also
\* while the closing flush writes.
FinishRel == /\ phase # "Retired" /\ (Scen.paused => facts.code # "none")
             /\ \E i \in Ids : slots[i] \in {"OwnAck", "Releasing"} /\ slots' = [slots EXCEPT ![i] = "Free"]
             /\ UNCHANGED <<ver, stream, dec, tend, endAt, failed, taken, behind, held,
                            deferred, facts, phase, log>>
\* The closing flush reaches its target (Connection::flush_complete).
Flush == /\ phase = "Closing" /\ phase' = "Retired"
         /\ UNCHANGED <<ver, stream, slots, dec, tend, endAt, failed, taken, behind, held,
                        deferred, facts, log>>

\* The transport decodes the next packet into the lane; the peer ends its
\* input or the transport fails after any prefix, and decodes no more.
Decode == /\ phase # "Retired" /\ tend = "none" /\ ~failed /\ dec < Len(stream)
          /\ dec' = dec + 1
          /\ UNCHANGED <<ver, stream, slots, tend, endAt, failed, taken, behind, held,
                         deferred, facts, phase, log>>
PeerEnd == /\ "fin" \in Scen.ends /\ (Scen.whole => dec = Len(stream)) /\ phase # "Retired" /\ tend = "none" /\ ~failed
           /\ tend' = "fin" /\ endAt' = dec
           /\ UNCHANGED <<ver, stream, slots, dec, failed, taken, behind, held,
                          deferred, facts, phase, log>>
Fail == /\ "fail" \in Scen.ends /\ (Scen.whole => dec = Len(stream)) /\ phase # "Retired" /\ ~failed /\ failed' = TRUE
        /\ UNCHANGED <<ver, stream, slots, dec, tend, endAt, taken, behind, held,
                       deferred, facts, phase, log>>
Terminal == phase = "Retired" /\ UNCHANGED vars

Next == Read \/ InputEnded \/ TakeFailure \/ Lookahead \/ WireDeadline \/ OwnClose \/ Resume \/ WriteRec
        \/ FinishRel \/ Flush \/ Decode \/ PeerEnd \/ Fail \/ Terminal
FairSpec == Init /\ [][Next]_vars
            /\ WF_vars(Read) /\ WF_vars(InputEnded) /\ WF_vars(TakeFailure)
            /\ WF_vars(Lookahead) /\ WF_vars(Resume) /\ WF_vars(WriteRec)
            /\ WF_vars(FinishRel) /\ WF_vars(Flush) /\ WF_vars(Decode)

(* ---- Properties ------------------------------------------------------ *)
\* The facts of the close are those of the first deciding packet, in
\* reception order, among what was decoded and not applied when the close
\* was decided; with none, those of the decision itself (the end, the
\* failure, the bound). Read on `facts` alone.
CloseFactsFirst == facts.code = "none" \/ facts.ref = "none" \/ facts.ref = facts.code
\* A PUBREL that went ahead of the waiting publication passed no packet
\* that ends the connection.
NoPassDeciding == \A n \in 1..Len(log) : log[n].e = "pass" => ~log[n].bad
\* Nothing is admitted or applied once the close is decided.
NothingAfterDecision ==
    \A m, n \in 1..Len(log) : (m < n /\ log[m].e = "decide") => log[n].e = "decide"
\* The connection ends, or has read everything and waits only for its peer:
\* a PUBREL the peer owes and has not sent, or more input.
PeerOwes == /\ AllOwed
            /\ ~\E n \in 1..Len(Pending) :
                   stream[Pending[n]].k = "R" /\ slots[stream[Pending[n]].id] = "RecWritten"
Quiet == \/ phase = "Retired"
         \/ /\ phase = "Open" /\ facts.code = "none" /\ tend = "none" /\ ~failed
            /\ dec = Len(stream) /\ taken = dec /\ held = 0
            /\ (deferred = 0 => behind = <<>>)
            /\ (deferred # 0 => PeerOwes)
Terminates == <>[]Quiet

\* Reachability: the scan gives a DISCONNECT kept behind its own facts on
\* the end; a PUBREL ends the connection on what it cannot pass.
NoScanDisconnect == ~(facts.code # "none" /\ facts.code = "client_disconnect" /\ tend = "fin"
                      /\ deferred # 0 /\ behind # <<>>)
\* The MQTT 5 non-equivalence (PubrelBeforeExcess): a PUBREL applied before
\* the failure queues a release that excuses the later excess publication;
\* the same PUBREL unapplied in the scanned prefix does not.
Passed == \E n \in 1..Len(log) : log[n].e = "pass"
NoExcusedByApplied == ~(failed /\ Passed /\ facts.code = "client_disconnect")
NoRefusedInScan == ~(failed /\ ~Passed /\ facts.code = "receive_maximum")
NoBlockedPubrel == ~(facts.code # "none" /\ facts.code = "packet_refused" /\ tend = "none" /\ ~failed
                     /\ deferred # 0 /\ dec = Len(stream) /\ stream[dec].k = "R")
============================================================================
