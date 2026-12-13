---------------------------- MODULE MParkedOpen ----------------------------
EXTENDS Integers, Sequences

(*
 * Opens parked behind a lifecycle operation of their own session: the
 * progress side of MLifecycleBatch (record 0069, section 3) at the level of
 * the runtime's admission rounds. The safety of a batch (disjointness,
 * capacity, route revisions, fenced ends) is MLifecycleBatch's; this module
 * keeps its admission predicate (Owner::lifecycle_joins: an idle lifecycle
 * admits anything but a startable Will read's competitor; a live one admits
 * no exclusive operation, nothing beside an exclusive one, nothing past
 * MaxConcurrent places, nothing while the drain barrier is raised, and no
 * operation other than an open past MaxConcurrent - OpenReserve places)
 * and asks how many admission rounds an open waits once the operation it
 * collided with is decided.
 *
 * Items. The subject "s": an open parked aside (Runtime::drain_inputs,
 * Input::OpenSessionWillAt handed back and parked by Ordered::park_aside)
 * behind its own prerequisite, a detachment either in flight or still
 * queued among the closing inputs. An optional second waiter "w", older or
 * younger, with its own prerequisite. Anonymous competitors: due expiries
 * (Runtime::expiry_inputs), closes queued before the subject's detachment
 * and younger ones (Runtime::closing_inputs), fresh compatible opens of
 * other clients arriving among the ordinary inputs, younger exclusive
 * parked opens, a steady publisher whose PUBLISH meets a live lifecycle
 * (deferred: Runtime::route_admission_deferred raises the drain barrier),
 * another client's CONNECT waiting for its pending Will
 * (Runtime::will_connect_waits), one tracked due expiry "x".
 *
 * A drain (Runtime::drain_inputs) is three actions: ApplyAnswers (the
 * store answers queued in the control lane, Runtime::retain_answer, applied
 * by Owner::apply_session), ObserveRelease (Ordered::release_aside with
 * park_released, and the deferred PUBLISH retried, Runtime::retain_deferred)
 * and Select (the inputs offered to the owner in lane order). The present
 * runtime observes releases at the top of the drain, before the answers
 * (the answer of the operation a parked open waited for releases it only at
 * the next drain), retries the deferred packets first, then selects the
 * closing lane, the expiry lane (Runtime::pop_selected_input) and the
 * ordinary inputs, where a released open is at the back
 * (Ordered::release_aside pushes it behind the opens queued meanwhile) and a
 * refused one is parked aside again.
 *
 * The rule of record 0069 section 3 as amended ("Parked opens"; not yet
 * implemented in the runtime): each toggle below is one sentence of it.
 * Every action or branch that only a toggle enables is marked "amended
 * rule, not implemented".
 * - ReleaseInDrain     : answers first, then the release re-check, in the
 *                        same drain;
 * - ArrivalOrder       : a released open keeps its CONNECT's stamp, ahead
 *                        of younger ordinary inputs;
 * - ParkedFirst        : eligible parked opens, in CONNECT order, before
 *                        ends and fresh opens, admitting compatible ones up
 *                        to the first needing an empty lifecycle;
 * - DrainForEmpty      : while the oldest eligible waiter needs an empty
 *                        lifecycle and no ends turn is owed, the drain
 *                        barrier holds until the lifecycle is empty;
 * - EndsTurn           : an actual parked-open admission before eligible
 *                        ends owes ends the next cohort, cleared by an
 *                        actual end admission;
 * - SharedEndOrder     : closes and expiries in one arrival-stamp order
 *                        (otherwise the closing lane before the expiry
 *                        lane);
 * - BorrowStamp        : a queued prerequisite takes its oldest waiting
 *                        CONNECT's stamp among the ends;
 * - RemoveClosedWaiter : a closed transport's waiter is removed at once
 *                        (otherwise it is discarded when it is offered).
 *)

CONSTANTS
    MaxConcurrent,      \* places of the lifecycle (MAX_CONCURRENT_SESSION_OPENS)
    OpenReserve,        \* places kept for opens (LIFECYCLE_OPEN_RESERVE)
    ReleaseInDrain, ArrivalOrder, ParkedFirst, DrainForEmpty, EndsTurn,
    SharedEndOrder, BorrowStamp, RemoveClosedWaiter,
    SNeedsEmpty,        \* the subject is exclusive (Clean Start, expired
                        \* replacement) or a fresh open at session capacity
    SPre,               \* its prerequisite: "live" (in flight) or "queued"
    Beside,             \* expiries admitted beside that prerequisite
    WithW, WOlder, WNeedsEmpty,
    WPre,               \* "none" (eligible at once), "live" or "queued"
    ExpWave,            \* due expiries queued at the start
    OldCloses,          \* closes queued before the subject's detachment
    CloseCap,           \* younger closes, replenished up to this many queued
    ArrRate, ArrBudget, ArrCap, \* fresh opens: per arrival, in all, queued
                        \* at most
    ArrForever,         \* fresh opens replenished without end
    XCap,               \* younger exclusive parked opens, replenished
    WithX,              \* the tracked due expiry
    SteadyPub,          \* a PUBLISH meets every live lifecycle
    WillWaiting,        \* another client's CONNECT waits for its pending Will
    RoundBound, EndsBound, PreBound

VARIABLES
    phase,              \* "idle", "a", "b": the drain's steps done
    s, w,               \* the tracked waiters
    x,                  \* the tracked expiry
    le, ae,             \* anonymous ends in flight: live, answered
    lo, ao,             \* anonymous fresh opens in flight
    lx, ax,             \* anonymous exclusive opens in flight
    exq, clq, cold,     \* queued: expiries, younger closes, older closes
    arr, arr_left, xq,  \* queued fresh opens, arrivals left, younger
                        \* exclusive parked opens
    pub,                \* "none" | "waiting": a deferred PUBLISH
    will,               \* "none" | "waiting" | "read" | "answered"
    turn,               \* the ends turn owed (amended rule, not implemented)
    rounds,             \* admission rounds the subject waited
    ends_waited,        \* parked-open admissions ahead of an eligible end
    pre_waits           \* end cohorts admitted ahead of the subject's
                        \* queued prerequisite

vars == << phase, s, w, x, le, ae, lo, ao, lx, ax, exq, clq, cold,
           arr, arr_left, xq, pub, will, turn, rounds, ends_waited, pre_waits >>

Phases == {"idle", "a", "b"}
WStates == {"absent", "parked", "queued", "live", "answered", "served", "gone"}
PreStates == {"queued", "live", "answered", "none"}
Waiter == [st : WStates, pre : PreStates, vis : BOOLEAN, pos : 0..ArrCap, dead : BOOLEAN]
EndsPlaces == MaxConcurrent - OpenReserve
Admitted == {"live", "answered", "served"}

Min(a, b) == IF a <= b THEN a ELSE b
B(b) == IF b THEN 1 ELSE 0

NewWaiter(present, pre) ==
    [st |-> IF ~present THEN "absent"
            ELSE IF pre = "none" THEN "queued" ELSE "parked",
     pre |-> IF present THEN pre ELSE "none",
     vis |-> FALSE, pos |-> 0, dead |-> FALSE]

Init ==
    /\ phase = "idle"
    /\ s = NewWaiter(TRUE, SPre)
    /\ w = NewWaiter(WithW, WPre)
    /\ x = IF WithX THEN "queued" ELSE "none"
    /\ le = Beside /\ ae = 0
    /\ lo = 0 /\ ao = 0 /\ lx = 0 /\ ax = 0
    /\ exq = ExpWave /\ clq = 0 /\ cold = OldCloses
    /\ arr = 0 /\ arr_left = ArrBudget /\ xq = 0
    /\ pub = "none"
    /\ will = IF WillWaiting THEN "waiting" ELSE "none"
    /\ turn = FALSE
    /\ rounds = 0 /\ ends_waited = 0 /\ pre_waits = 0

TypeOK ==
    /\ phase \in Phases
    /\ s \in Waiter /\ w \in Waiter
    /\ x \in {"none", "queued", "live", "answered", "done"}
    /\ {le, ae, lo, ao, lx, ax} \subseteq 0..MaxConcurrent
    /\ exq \in 0..ExpWave /\ clq \in 0..CloseCap /\ cold \in 0..OldCloses
    /\ arr \in 0..ArrCap /\ xq \in 0..XCap
    /\ pub \in {"none", "waiting"}
    /\ will \in {"none", "waiting", "read", "answered"}
    /\ turn \in BOOLEAN
    /\ rounds \in 0..(RoundBound + 1)
    /\ ends_waited \in 0..(EndsBound + 1)
    /\ pre_waits \in 0..(PreBound + 1)

(* The state a drain step reads and writes, as one record. *)
Ctx == [s |-> s, w |-> w, x |-> x, le |-> le, ae |-> ae, lo |-> lo, ao |-> ao,
        lx |-> lx, ax |-> ax, exq |-> exq, clq |-> clq, cold |-> cold,
        arr |-> arr, xq |-> xq, pub |-> pub, will |-> will, turn |-> turn,
        turn0 |-> turn, ew |-> ends_waited, others |-> 0, sadm |-> FALSE,
        endadm |-> FALSE]

Store(c) ==
    /\ s' = c.s /\ w' = c.w /\ x' = c.x
    /\ le' = c.le /\ ae' = c.ae /\ lo' = c.lo /\ ao' = c.ao
    /\ lx' = c.lx /\ ax' = c.ax
    /\ exq' = c.exq /\ clq' = c.clq /\ cold' = c.cold
    /\ arr' = c.arr /\ xq' = c.xq /\ pub' = c.pub /\ will' = c.will
    /\ turn' = c.turn /\ ends_waited' = Min(c.ew, EndsBound + 1)

Get(c, id) == IF id = "s" THEN c.s ELSE c.w
Put(c, id, r) == IF id = "s" THEN [c EXCEPT !.s = r] ELSE [c EXCEPT !.w = r]
NeedsEmpty(id) == IF id = "s" THEN SNeedsEmpty ELSE WNeedsEmpty
\* Parked opens in CONNECT order (the younger exclusive ones come after).
Order == IF WOlder THEN << "w", "s" >> ELSE << "s", "w" >>

Occ(r) == r.st \in {"live", "answered"}
PreOcc(r) == r.pre \in {"live", "answered"}
XOcc(c) == c.x \in {"live", "answered"}

\* The live lifecycle: every flight admitted whose answer is not applied.
Live(c) == c.le + c.ae + c.lo + c.ao + c.lx + c.ax
           + B(Occ(c.s)) + B(Occ(c.w)) + B(PreOcc(c.s)) + B(PreOcc(c.w)) + B(XOcc(c))
NonOpens(c) == c.le + c.ae + B(PreOcc(c.s)) + B(PreOcc(c.w)) + B(XOcc(c))
ExclusiveLive(c) == c.lx + c.ax > 0
                    \/ (Occ(c.s) /\ SNeedsEmpty) \/ (Occ(c.w) /\ WNeedsEmpty)

\* The barrier the shipped rule raises (Runtime::route_admission_deferred,
\* Runtime::will_connect_waits).
ExternalBarrier(c) == c.pub = "waiting" \/ c.will \in {"waiting", "read"}

\* The first eligible parked open needs an empty lifecycle (amended rule, not implemented).
RECURSIVE FirstEligibleNeedsEmpty(_, _)
FirstEligibleNeedsEmpty(c, ids) ==
    IF ids = << >> THEN c.xq > 0
    ELSE LET id == Head(ids) IN
         IF Get(c, id).st = "queued" THEN NeedsEmpty(id)
         ELSE FirstEligibleNeedsEmpty(c, Tail(ids))

\* The drain barrier for a waiter needing an empty lifecycle (amended rule, not implemented):
\* not while an ends turn is owed at the start of the selection.
DrainBarrier(c) == DrainForEmpty /\ ~c.turn0 /\ FirstEligibleNeedsEmpty(c, Order)

\* Owner::lifecycle_joins, for kind "end", "open" (compatible) or "xopen".
Joins(c, kind) ==
    IF Live(c) = 0
    THEN ~(c.will = "waiting")     \* Owner::set_will_read_first
    ELSE /\ kind # "xopen"
         /\ ~ExclusiveLive(c)
         /\ Live(c) < MaxConcurrent
         /\ ~ExternalBarrier(c)
         /\ ~DrainBarrier(c)
         /\ (kind # "end" \/ NonOpens(c) < EndsPlaces)

(* ------------------------------ ends ------------------------------ *)

\* The next end offered. Shared order (amended rule, not implemented): a queued prerequisite
\* with its waiter's stamp (BorrowStamp), the tracked expiry, the closes
\* queued before the detachment, the prerequisite at its own stamp, the
\* younger expiries and closes. Present: the closing lane (older closes,
\* prerequisites, younger closes) before the expiry lane.
PreTag(c, id) == IF Get(c, id).pre = "queued" THEN {id} ELSE {}

NextEnd(c) ==
    LET pres == << IF Order[1] \in PreTag(c, Order[1]) THEN Order[1] ELSE "",
                   IF Order[2] \in PreTag(c, Order[2]) THEN Order[2] ELSE "" >>
        pre == IF pres[1] # "" THEN pres[1] ELSE pres[2]
    IN
    IF SharedEndOrder THEN
        CASE BorrowStamp /\ pre # "" -> pre
          [] c.x = "queued" -> "x"
          [] c.cold > 0 -> "cold"
          [] pre # "" -> pre
          [] c.exq > 0 -> "exq"
          [] c.clq > 0 -> "clq"
          [] OTHER -> "none"
    ELSE
        CASE c.cold > 0 -> "cold"
          [] pre # "" -> pre
          [] c.clq > 0 -> "clq"
          [] c.x = "queued" -> "x"
          [] c.exq > 0 -> "exq"
          [] OTHER -> "none"

EligibleEnds(c) == NextEnd(c) # "none"

TakeEnd(c, tag) ==
    LET c1 == CASE tag = "x" -> [c EXCEPT !.x = "live"]
                [] tag = "cold" -> [c EXCEPT !.cold = @ - 1, !.le = @ + 1]
                [] tag = "exq" -> [c EXCEPT !.exq = @ - 1, !.le = @ + 1]
                [] tag = "clq" -> [c EXCEPT !.clq = @ - 1, !.le = @ + 1]
                [] OTHER -> Put(c, tag, [Get(c, tag) EXCEPT !.pre = "live"])
    IN [c1 EXCEPT !.others = @ + 1, !.endadm = TRUE, !.turn = FALSE, !.ew = 0]

RECURSIVE OfferEnds(_, _)
OfferEnds(c, k) ==
    IF k = 0 \/ ~EligibleEnds(c) \/ ~Joins(c, "end") THEN c
    ELSE OfferEnds(TakeEnd(c, NextEnd(c)), k - 1)

(* -------------------------- parked opens -------------------------- *)

\* A parked open admitted: before any end of this selection while ends are
\* eligible, it owes them the next cohort (amended rule, not implemented) and counts against
\* their wait.
OweEnds(c) ==
    IF ~c.endadm /\ EligibleEnds(c)
    THEN [c EXCEPT !.turn = (EndsTurn \/ @), !.ew = @ + 1]
    ELSE c

AdmitWaiter(c, id) ==
    LET c1 == OweEnds(c)
        c2 == Put(c1, id, [Get(c1, id) EXCEPT !.st = "live", !.pos = 0])
    IN IF id = "s" THEN [c2 EXCEPT !.sadm = TRUE]
       ELSE [c2 EXCEPT !.others = @ + 1]

\* Eligible parked opens in CONNECT order (amended rule, not implemented, ParkedFirst). An
\* ineligible one (parked) is skipped: it holds no place and blocks no
\* younger one. A dead one is discarded. Compatible ones are admitted while
\* they join; the first needing an empty lifecycle is admitted only on an
\* empty lifecycle, and stops the offers. compat_only: after an ends turn,
\* only compatible ones before any waiter needing an empty lifecycle.
RECURSIVE OfferParked(_, _, _)
OfferParked(c, ids, compat_only) ==
    IF ids = << >> THEN
        IF c.xq > 0 /\ ~compat_only /\ Live(c) = 0 /\ Joins(c, "xopen")
        THEN LET c1 == OweEnds(c) IN
             [c1 EXCEPT !.xq = @ - 1, !.lx = @ + 1, !.others = @ + 1]
        ELSE c
    ELSE
        LET id == Head(ids)
            r == Get(c, id)
        IN
        IF r.st # "queued" THEN OfferParked(c, Tail(ids), compat_only)
        ELSE IF r.dead THEN OfferParked(Put(c, id, [r EXCEPT !.st = "gone"]), Tail(ids), compat_only)
        ELSE IF NeedsEmpty(id) THEN
            IF ~compat_only /\ Live(c) = 0 /\ Joins(c, "xopen")
            THEN AdmitWaiter(c, id)
            ELSE c
        ELSE IF Joins(c, "open")
             THEN OfferParked(AdmitWaiter(c, id), Tail(ids), compat_only)
             ELSE c

(* --------------------------- fresh opens --------------------------- *)

RECURSIVE OfferArrivals(_, _)
OfferArrivals(c, n) ==
    IF n = 0 \/ c.arr = 0 \/ ~Joins(c, "open") THEN c
    ELSE OfferArrivals([c EXCEPT !.arr = @ - 1, !.lo = @ + 1, !.others = @ + 1,
                                 !.s.pos = IF @ > 0 THEN @ - 1 ELSE 0], n - 1)

\* The present ordinary lane: the opens queued ahead of the subject, the
\* subject (admitted, or parked aside again), the opens behind it.
OfferOrdinary(c) ==
    IF c.s.st = "queued" THEN
        LET c1 == OfferArrivals(c, c.s.pos)
            kind == IF SNeedsEmpty THEN "xopen" ELSE "open"
            c2 == IF c1.s.dead THEN [c1 EXCEPT !.s.st = "gone"]
                  ELSE IF Joins(c1, kind) THEN AdmitWaiter(c1, "s")
                  ELSE [c1 EXCEPT !.s.st = "parked", !.s.vis = FALSE, !.s.pos = 0]
        IN OfferArrivals(c2, c2.arr)
    ELSE OfferArrivals(c, c.arr)

(* ----------------------------- a drain ----------------------------- *)

\* The answers in the control lane, applied first in a drain
\* (Runtime::retain_answer, Owner::apply_session). Present: an answer
\* applied is a release a parked open will see at the next drain.
ApplyAnswersOf(c) ==
    LET applied == c.ae + c.ao + c.ax > 0 \/ c.s.st = "answered" \/ c.w.st = "answered"
                   \/ c.s.pre = "answered" \/ c.w.pre = "answered" \/ c.x = "answered"
        done(r) == [r EXCEPT !.st = IF @ = "answered" THEN "served" ELSE @,
                             !.pre = IF @ = "answered" THEN "none" ELSE @,
                             !.vis = @ \/ (applied /\ r.st = "parked")]
    IN [c EXCEPT !.ae = 0, !.ao = 0, !.ax = 0, !.s = done(@), !.w = done(@),
                 !.x = IF @ = "answered" THEN "done" ELSE @]

\* Ordered::release_aside: present, a parked open whose release came goes back
\* to the ordinary inputs, behind those queued (ArrivalOrder, amended rule, not implemented: at
\* its stamp); still colliding, it is parked again. ReleaseInDrain
\* (amended rule, not implemented): re-checked after this drain's answers, no release needed.
ReleaseOf(c, r) ==
    IF r.st = "parked" /\ (ReleaseInDrain \/ r.vis) THEN
        IF r.pre = "none"
        THEN [r EXCEPT !.st = "queued", !.vis = FALSE,
                       !.pos = IF ArrivalOrder \/ ParkedFirst THEN 0 ELSE c.arr]
        ELSE [r EXCEPT !.vis = FALSE]
    ELSE r

\* The deferred PUBLISH retried (Runtime::retain_deferred): admitted on an
\* empty lifecycle, the barrier drops.
RetryPublication(c) ==
    IF c.pub = "waiting" /\ Live(c) = 0 THEN [c EXCEPT !.pub = "none"] ELSE c

ObserveReleaseOf(c) ==
    RetryPublication([c EXCEPT !.s = ReleaseOf(c, @), !.w = ReleaseOf(c, @)])

\* A read of the Will inventory for the waiting CONNECT starts on an empty
\* lifecycle, before any operation (Runtime::ask_will_read_for_connect,
\* Owner::will_discovery_startable).
TryWill(c) ==
    IF c.will = "waiting" /\ Live(c) = 0 THEN [c EXCEPT !.will = "read"] ELSE c

\* The selection of one drain (Runtime::pop_selected_input).
SelectOf(c0) ==
    LET c == TryWill(c0) IN
    IF ParkedFirst THEN
        \* amended rule, not implemented
        IF c.turn /\ EligibleEnds(c)
        THEN OfferArrivals(OfferParked(OfferEnds(c, MaxConcurrent), Order, TRUE), c.arr)
        ELSE OfferArrivals(OfferEnds(OfferParked(c, Order, FALSE), MaxConcurrent), c.arr)
    ELSE OfferOrdinary(OfferEnds(c, MaxConcurrent))

\* Phases. Present: release (top of the drain), answers, selection.
\* ReleaseInDrain (amended rule, not implemented): answers, release re-check, selection.
ApplyAnswers ==
    /\ phase = IF ReleaseInDrain THEN "idle" ELSE "a"
    /\ phase' = IF ReleaseInDrain THEN "a" ELSE "b"
    /\ Store(ApplyAnswersOf(Ctx))
    /\ UNCHANGED << arr_left, rounds, pre_waits >>

ObserveRelease ==
    /\ phase = IF ReleaseInDrain THEN "a" ELSE "idle"
    /\ phase' = IF ReleaseInDrain THEN "b" ELSE "a"
    /\ Store(ObserveReleaseOf(Ctx))
    /\ UNCHANGED << arr_left, rounds, pre_waits >>

\* A round the subject waits: a cohort admitted without it, once the
\* answer of its prerequisite has been applied (an answer that comes during
\* a drain is applied by the next one).
Select ==
    /\ phase = "b"
    /\ phase' = "idle"
    /\ LET c == SelectOf(Ctx)
           waiting == s.st \in {"parked", "queued"} /\ s.pre = "none"
       IN /\ Store(c)
          /\ rounds' = IF waiting /\ ~c.sadm /\ c.others > 0
                       THEN Min(rounds + 1, RoundBound + 1) ELSE rounds
          /\ pre_waits' = IF s.pre = "queued" /\ c.endadm /\ c.s.pre = "queued"
                          THEN Min(pre_waits + 1, PreBound + 1) ELSE pre_waits
    /\ UNCHANGED arr_left

(* ------------------------- the store, arrivals ------------------------- *)

\* The writer commits some of the live flights (any set: a superset of the
\* lane prefixes SqliteStore::apply_group takes) and their answers come.
Commit(r) == [r EXCEPT !.st = IF @ = "live" THEN "answered" ELSE @,
                       !.pre = IF @ = "live" THEN "answered" ELSE @]

GroupCommit ==
    /\ \E ke \in 0..le, ko \in 0..lo, kx \in 0..lx,
          cs \in BOOLEAN, cp \in BOOLEAN, ws \in BOOLEAN, wp \in BOOLEAN, cx \in BOOLEAN :
        /\ cs => s.st = "live"
        /\ cp => s.pre = "live"
        /\ ws => w.st = "live"
        /\ wp => w.pre = "live"
        /\ cx => x = "live"
        /\ ke + ko + kx + B(cs) + B(cp) + B(ws) + B(wp) + B(cx) > 0
        /\ le' = le - ke /\ ae' = ae + ke
        /\ lo' = lo - ko /\ ao' = ao + ko
        /\ lx' = lx - kx /\ ax' = ax + kx
        /\ s' = [s EXCEPT !.st = IF cs THEN "answered" ELSE @,
                          !.pre = IF cp THEN "answered" ELSE @]
        /\ w' = [w EXCEPT !.st = IF ws THEN "answered" ELSE @,
                          !.pre = IF wp THEN "answered" ELSE @]
        /\ x' = IF cx THEN "answered" ELSE x
    /\ UNCHANGED << phase, exq, clq, cold, arr, arr_left, xq, pub, will, turn,
                    rounds, ends_waited, pre_waits >>

\* The store takes every live flight: an instance of GroupCommit, the one
\* its weak fairness is stated for (the writer takes the lane in order, so
\* no submitted operation waits for ever behind later ones).
CommitAll ==
    /\ le' = 0 /\ ae' = ae + le
    /\ lo' = 0 /\ ao' = ao + lo
    /\ lx' = 0 /\ ax' = ax + lx
    /\ s' = Commit(s) /\ w' = Commit(w)
    /\ x' = IF x = "live" THEN "answered" ELSE x
    /\ << le, lo, lx, s, w, x >> # << le', lo', lx', s', w', x' >>
    /\ UNCHANGED << phase, exq, clq, cold, arr, arr_left, xq, pub, will, turn,
                    rounds, ends_waited, pre_waits >>

\* Fresh opens of other clients arrive (CONNECTs read, their opens queued).
OpensArrive ==
    /\ phase = "idle"
    /\ ArrForever \/ arr_left > 0
    /\ LET n == IF ArrForever THEN ArrRate ELSE Min(ArrRate, arr_left) IN
       /\ arr + n <= ArrCap
       /\ arr' = arr + n
       /\ arr_left' = IF ArrForever THEN arr_left ELSE arr_left - n
    /\ UNCHANGED << phase, s, w, x, le, ae, lo, ao, lx, ax, exq, clq, cold, xq,
                    pub, will, turn, rounds, ends_waited, pre_waits >>

\* An unrelated close is queued.
CloseArrives ==
    /\ phase = "idle"
    /\ clq < CloseCap
    /\ clq' = clq + 1
    /\ UNCHANGED << phase, s, w, x, le, ae, lo, ao, lx, ax, exq, cold, arr,
                    arr_left, xq, pub, will, turn, rounds, ends_waited, pre_waits >>

\* A younger exclusive open parks, eligible.
ExclusiveArrives ==
    /\ phase = "idle"
    /\ xq < XCap
    /\ xq' = xq + 1
    /\ UNCHANGED << phase, s, w, x, le, ae, lo, ao, lx, ax, exq, clq, cold, arr,
                    arr_left, pub, will, turn, rounds, ends_waited, pre_waits >>

\* A PUBLISH meets a live lifecycle and is deferred.
PublicationArrives ==
    /\ phase = "idle"
    /\ SteadyPub /\ pub = "none"
    /\ Live(Ctx) > 0
    /\ pub' = "waiting"
    /\ UNCHANGED << phase, s, w, x, le, ae, lo, ao, lx, ax, exq, clq, cold, arr,
                    arr_left, xq, will, turn, rounds, ends_waited, pre_waits >>

\* The Will read started, the Will published and the waiting CONNECT's
\* check answered: the barrier it raised drops. A separate action from the
\* read, at any later time.
WillConnectClears ==
    /\ phase = "idle"
    /\ will = "read"
    /\ will' = "answered"
    /\ UNCHANGED << phase, s, w, x, le, ae, lo, ao, lx, ax, exq, clq, cold, arr,
                    arr_left, xq, pub, turn, rounds, ends_waited, pre_waits >>

\* The second waiter's transport closes (Runtime::close). Present: its open
\* stays among the inputs until offered and discarded. RemoveClosedWaiter
\* (amended rule, not implemented): removed at once.
DisconnectWaiter ==
    /\ phase = "idle"
    /\ w.st \in {"parked", "queued"} /\ ~w.dead
    /\ w' = IF RemoveClosedWaiter THEN [w EXCEPT !.st = "gone"] ELSE [w EXCEPT !.dead = TRUE]
    /\ UNCHANGED << phase, s, x, le, ae, lo, ao, lx, ax, exq, clq, cold, arr,
                    arr_left, xq, pub, will, turn, rounds, ends_waited, pre_waits >>

Next ==
    \/ ApplyAnswers
    \/ ObserveRelease
    \/ Select
    \/ GroupCommit
    \/ OpensArrive
    \/ CloseArrives
    \/ ExclusiveArrives
    \/ PublicationArrives
    \/ WillConnectClears
    \/ DisconnectWaiter

Spec == Init /\ [][Next]_vars

\* Weak fairness of the scheduler (the three steps of a drain) and of the
\* store; none of an individual candidate, an arrival or a disconnection.
FairScheduler ==
    /\ WF_vars(ApplyAnswers)
    /\ WF_vars(ObserveRelease)
    /\ WF_vars(Select)
    /\ WF_vars(CommitAll)

SpecFair == Spec /\ FairScheduler

(* --------------------------- properties --------------------------- *)

\* A parked open is admitted within RoundBound admission rounds of its
\* prerequisite's commit.
ParkedOpenRoundsWithin == rounds <= RoundBound

\* An eligible end waits behind at most EndsBound parked-open admissions.
EndsServedWithin == ends_waited <= EndsBound

\* A queued prerequisite of a waiting open is in one of the first
\* PreBound + 1 end cohorts admitted.
PrerequisiteServedWithin == pre_waits <= PreBound

\* The subject's detachment is decided, the subject admitted, the tracked
\* expiry decided.
EventualService ==
    /\ <>(s.pre = "none")
    /\ <>(s.st \in Admitted)
    /\ <>(x = "done")

=============================================================================
