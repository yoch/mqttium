---------------------------- MODULE MBrokerClock ----------------------------
EXTENDS Integers

(***************************************************************************)
(* The broker has one time, for the ends of its sessions and the ages of   *)
(* its messages. While it runs, that time follows the monotonic clock of   *)
(* the machine. The store keeps an anchor: the broker's time at an         *)
(* instant, with the monotonic clock and the civil clock read then. After  *)
(* a stop the start counts how long the stop lasted. This module is the    *)
(* rule of that count.                                                     *)
(*                                                                         *)
(* The length of a stop is counted only by the same monotonic clock, or    *)
(* between two civil times that are both known to be right. An anchor      *)
(* holds a civil time only if it was known. Everywhere else nothing is     *)
(* counted: what is stored then lives longer, and never expires early.     *)
(*                                                                         *)
(* The machine: `civil' is the civil clock, `real' the real time, which    *)
(* the broker never reads. When the machine starts, its civil clock comes  *)
(* from a hardware clock, or from a time that the system saved, or it says *)
(* 1970. A time server sets it, somebody sets it, or nobody does. The      *)
(* system of a machine without a battery may write a wrong time into its   *)
(* hardware clock when it shuts down (`hardware-written-back').            *)
(*                                                                         *)
(* The broker: it is started (Begin), may wait for a known clock, and      *)
(* opens by one of the lines of the table: SameClock (1 to 3), NewStore (4 *)
(* and 5), Counted (6), NotCounted (7 to 9). An anchor is written at the   *)
(* start, with a command, from time to time and at a clean stop. A message *)
(* is stored without one.                                                  *)
(*                                                                         *)
(* `Rule = "before"' is the rule that this one replaces: a civil clock     *)
(* that is behind goes on from the anchor of the start, and a stop is      *)
(* always counted.                                                         *)
(*                                                                         *)
(* Abstractions. A tick is any length, and an error is two. That the       *)
(* hardware clock agrees within a tolerance is that it agrees: what the    *)
(* tolerance hides is an error like the others. The wait has no length: a  *)
(* start opens at any moment. The model gives no bound to the age of an    *)
(* anchor. One message stands for all, and for the end of a session, whose *)
(* instant is written with an anchor.                                      *)
(***************************************************************************)

CONSTANTS Length, Stops, Reboots, Pauses, FirstMachines, Machines, Sets, Trusted,
          Rule, Mutation

(* 1970 is 0 and the first of January 2026 is Floor. The broker is started *)
(* for the first time at First. A wrong clock is wrong by Error.           *)
Floor == 10
Error == 2
First == Floor + Error
Last == First + Length
Unknown == 0

VARIABLES real, tick, civil, hardware, server, reboots, pauses,
          state, stops, base, from, offset, known, behind,
          anchor, stamp, errors, lost, floor, forgot

machine == <<real, tick, civil, hardware, server, reboots, pauses>>
run == <<state, stops, base, from, offset, known, behind>>
ghosts == <<stamp, errors, lost, floor, forgot>>
vars == <<machine, run, anchor, ghosts>>

Max(a, b) == IF a > b THEN a ELSE b
Is(m) == Mutation = m
Table == Rule = "table"

NoClock == [there |-> FALSE, error |-> 0]
NoStamp == [real |-> 0, logical |-> 0]
Empty == [there |-> FALSE, same |-> FALSE, tick |-> 0, civil |-> Unknown,
          logical |-> 0, real |-> 0]

(* The civil clock and the hardware clock when the machine starts.         *)
AtBoot(kind) ==
    LET hard(error) == <<real + error, [there |-> TRUE, error |-> error]>>
    IN CASE kind = "hardware" -> {hard(0)}
         [] kind = "hardware-1970" -> {hard(-real)}
         [] kind = "hardware-slow" -> {hard(-Error)}
         [] kind = "hardware-ahead" -> {hard(Error)}
         [] kind = "saved" -> {<<real - e, NoClock>> : e \in {1, Error}}
         [] kind = "saved-ahead" -> {<<real + Error, NoClock>>}
         [] kind = "1970" -> {<<0, NoClock>>}
         [] kind = "hardware-written-back" -> {hard(civil - real)}

(***************************************************************************)
(* What the broker knows.                                                  *)
(***************************************************************************)
Same == anchor.there /\ anchor.same
Agrees == hardware.there /\ civil = real + hardware.error
Changed == civil - tick # offset
Now == base + (tick - from)

Signs ==
    \/ server
    \/ Changed
    \/ /\ state = "starting" /\ Agrees /\ civil >= anchor.civil
       /\ \/ anchor.there => anchor.civil # Unknown
          \/ Is("the-hardware-clock-counts-after-an-unknown-run")
    \/ Same /\ anchor.civil # Unknown /\ ~Is("known-is-forgotten")
    \/ Trusted /\ state = "starting"

Known == \/ (civil >= Floor \/ Is("a-clock-of-1970-is-known")) /\ (known \/ Signs)
         \/ Is("unknown-is-recorded") /\ state = "open"

(* The rule before the table: a clock that is behind goes on from the      *)
(* anchor of the start until somebody sets it.                             *)
Late == IF server \/ Changed THEN 0 ELSE Max(0, anchor.civil - civil)

Reading ==
    CASE Table -> IF Known THEN civil ELSE Unknown
      [] state = "starting" -> civil + (IF Same \/ ~anchor.there THEN 0 ELSE Late)
      [] OTHER -> civil + (IF Changed THEN 0 ELSE behind)

Recorded(logical, reading) ==
    [there |-> TRUE, same |-> TRUE, tick |-> tick, civil |-> reading,
     logical |-> logical, real |-> real]

(***************************************************************************)
(* The machine.                                                            *)
(***************************************************************************)
Init ==
    /\ real = First /\ tick = 0 /\ server = FALSE
    /\ \E kind \in FirstMachines : \E b \in AtBoot(kind) :
           civil = b[1] /\ hardware = b[2]
    /\ reboots = 0 /\ pauses = 0
    /\ state = "stopped" /\ stops = 0 /\ base = 0 /\ from = 0 /\ offset = 0
    /\ known = FALSE /\ behind = 0
    /\ anchor = Empty /\ stamp = NoStamp /\ errors = 0 /\ lost = 0 /\ floor = 0
    /\ forgot = FALSE

Tick ==
    /\ real < Last /\ real' = real + 1 /\ tick' = tick + 1 /\ civil' = civil + 1
    /\ UNCHANGED <<hardware, server, reboots, pauses, run, anchor, ghosts>>

(* A virtual machine that is stopped with its memory and goes on: none of  *)
(* its clocks counted.                                                     *)
Pause ==
    /\ real < Last /\ pauses < Pauses /\ pauses' = pauses + 1 /\ real' = real + 1
    /\ UNCHANGED <<tick, civil, hardware, server, reboots, run, anchor, ghosts>>

(* A time server sets the clock, and leaves its mark.                      *)
ServerSets ==
    /\ "server" \in Sets /\ ~server /\ server' = TRUE /\ civil' = real
    /\ UNCHANGED <<real, tick, hardware, reboots, pauses, run, anchor, ghosts>>

(* Somebody sets it, and only the change shows it.                         *)
SetClock ==
    /\ \/ "right" \in Sets /\ civil' = real
       \/ "behind" \in Sets /\ civil' = real - Error
    /\ civil' # civil
    /\ UNCHANGED <<real, tick, hardware, server, reboots, pauses, run, anchor,
                   ghosts>>

Reboot ==
    /\ state = "stopped" /\ reboots < Reboots /\ reboots' = reboots + 1
    /\ anchor.there /\ tick' = 0 /\ server' = FALSE
    /\ \E kind \in Machines : \E b \in AtBoot(kind) :
           civil' = b[1] /\ hardware' = b[2]
    /\ anchor' = [anchor EXCEPT !.same = FALSE, !.tick = 0]
    /\ UNCHANGED <<real, pauses, run, ghosts>>

(***************************************************************************)
(* The start, by the lines of the table.                                   *)
(***************************************************************************)
(* The first reading. The wait for a known clock is between this and the   *)
(* anchor of the start.                                                    *)
Begin ==
    /\ state = "stopped" /\ (stops > 0 => stops <= Stops)
    /\ state' = "starting" /\ offset' = civil - tick
    /\ UNCHANGED <<machine, stops, base, from, known, behind, anchor, ghosts>>

Open(counted) ==
    LET logical == anchor.logical + counted
    IN /\ state = "starting" /\ state' = "open"
       /\ base' = logical /\ from' = tick /\ offset' = civil - tick
       /\ known' = (Table /\ Known)
       /\ behind' = IF Table \/ Same \/ ~anchor.there THEN 0 ELSE Late
       /\ anchor' = Recorded(logical,
              IF Is("not-counted-keeps-the-time") /\ Reading = Unknown
              THEN anchor.civil ELSE Reading)
       /\ UNCHANGED <<machine, stops, stamp, floor>>

(* Lines 1 to 3.                                                           *)
SameClock ==
    /\ Same
    /\ Open(IF Is("same-clock-by-the-civil-one") THEN Max(0, civil - anchor.civil)
            ELSE tick - anchor.tick)
    /\ forgot' = (forgot \/ (anchor.civil # Unknown /\ anchor'.civil = Unknown))
    /\ UNCHANGED <<errors, lost>>

(* Lines 4 and 5.                                                          *)
NewStore ==
    /\ ~anchor.there /\ Open(0) /\ lost' = real /\ UNCHANGED <<errors, forgot>>

BothKnown == ~Same /\ anchor.there /\ anchor.civil # Unknown /\ (Table => Known)

(* Line 6.                                                                 *)
Counted ==
    /\ BothKnown
    /\ LET passed == Reading - anchor.civil
       IN Open(IF Is("a-stop-can-be-negative") THEN passed ELSE Max(0, passed))
    /\ errors' = errors + Max(0, anchor.real - anchor.civil) + Max(0, civil - real)
    /\ UNCHANGED <<lost, forgot>>

(* Lines 7 to 9.                                                           *)
NotCounted ==
    /\ ~Same /\ anchor.there /\ ~BothKnown
    /\ Open(IF Is("unknown-is-counted") THEN Max(0, civil - anchor.civil) ELSE 0)
    /\ lost' = lost + (real - anchor.real) /\ UNCHANGED <<errors, forgot>>

(***************************************************************************)
(* The run.                                                                *)
(***************************************************************************)
(* A message is received: its instant is stored, and no anchor with it.    *)
Receive ==
    /\ state = "open" /\ stamp = NoStamp
    /\ stamp' = [real |-> real, logical |-> Now]
    /\ UNCHANGED <<machine, run, anchor, errors, lost, floor, forgot>>

(* A session ends, opens or expires: the anchor before it advances to that *)
(* instant in the same transaction. It reads no clock.                     *)
Command ==
    /\ state = "open" /\ Now > anchor.logical
    /\ LET passed == Now - anchor.logical
           time == IF anchor.civil = Unknown
                      /\ ~Is("a-command-advances-an-unknown-time")
                   THEN Unknown ELSE anchor.civil + passed
       IN anchor' = [anchor EXCEPT !.tick = @ + passed, !.civil = time,
                                   !.logical = Now, !.real = real]
    /\ floor' = Now
    /\ UNCHANGED <<machine, run, stamp, errors, lost, forgot>>

(* Every thirty seconds, from the clocks.                                  *)
Read(next) ==
    /\ state = "open" /\ anchor' = Recorded(Now, Reading)
    /\ state' = next /\ known' = (Table /\ Known /\ next = "open")
    /\ behind' = IF Changed \/ next = "stopped" THEN 0 ELSE behind
    /\ offset' = IF next = "stopped" THEN 0
                 ELSE IF Table THEN offset ELSE civil - tick

Checkpoint ==
    /\ Read("open") /\ anchor' # anchor
    /\ UNCHANGED <<machine, stops, base, from, ghosts>>

Stopped == stops' = stops + 1 /\ base' = 0 /\ from' = 0

Shows(reading) ==
    reading.civil # Unknown /\ civil = reading.civil + (Now - reading.logical)

(* A clean stop writes an anchor when the clock is known and does not say  *)
(* what the last one says.                                                 *)
CleanStop ==
    /\ state = "open" /\ stops < Stops /\ Stopped
    /\ IF Table /\ Known /\ ~Shows(anchor) /\ ~Is("a-clean-stop-writes-nothing")
       THEN Read("stopped")
       ELSE /\ state' = "stopped" /\ offset' = 0 /\ known' = FALSE
            /\ behind' = 0 /\ UNCHANGED anchor
    /\ forgot' = (forgot \/ (Table /\ Known /\ ~Shows(anchor')))
    /\ UNCHANGED <<machine, stamp, errors, lost, floor>>

(* A cut, or a stop whose anchor the store refused.                        *)
Cut ==
    /\ state # "stopped" /\ stops < Stops /\ Stopped
    /\ state' = "stopped" /\ offset' = 0 /\ known' = FALSE /\ behind' = 0
    /\ UNCHANGED <<machine, anchor, ghosts>>

Done == real = Last /\ UNCHANGED vars

Next ==
    \/ Tick \/ Pause \/ ServerSets \/ SetClock \/ Reboot
    \/ Begin \/ SameClock \/ NewStore \/ Counted \/ NotCounted
    \/ Receive \/ Command \/ Checkpoint \/ CleanStop \/ Cut
    \/ Done

Spec == Init /\ [][Next]_vars

(***************************************************************************)
(* What must hold.                                                         *)
(***************************************************************************)
TypeOK ==
    /\ real \in First..Last /\ tick \in 0..Length /\ civil \in 0..Last + Error
    /\ hardware.there \in BOOLEAN /\ hardware.error \in -Last..Error
    /\ server \in BOOLEAN /\ reboots \in 0..Reboots /\ pauses \in 0..Pauses
    /\ state \in {"stopped", "starting", "open"} /\ stops \in 0..Stops
    /\ base \in Int /\ from \in 0..Length /\ offset \in Int
    /\ known \in BOOLEAN /\ behind \in Nat
    /\ anchor.there \in BOOLEAN /\ anchor.same \in BOOLEAN
    /\ anchor.tick \in 0..Length /\ anchor.civil \in Int
    /\ stamp.real \in {0} \cup (First..Last) /\ errors \in Nat /\ lost \in Nat

Opened == state = "open"
Age == Now - stamp.logical
RealAge == real - stamp.real

(* A message is never older for the broker than it is.                     *)
NothingExpiresEarly == Opened /\ stamp # NoStamp => Age <= RealAge

(* The same with clocks that are wrong and said to be known: by the errors *)
(* of the stops counted, and by the pauses, at most.                       *)
EarlyByTheErrors ==
    Opened /\ stamp # NoStamp => Age <= RealAge + errors + pauses

(* The last column of the table: what is not counted is what passed since  *)
(* the last anchor, at the lines 7 to 9, and nothing else.                 *)
LateAsTheTableSays == Opened => Now = real - lost

(* What was decided at an instant is not before its time after a restart.  *)
NeverBackwards == Opened => Now >= floor

(* The broker's time against the first start, whatever was received.       *)
NeverAhead == Opened => Now <= real - First

(* A time that is known is right: what the sign of the clock is worth.     *)
KnownIsRight == Opened /\ known /\ ~Changed => civil = real

(* A restart of the broker alone keeps a time that was known, and a clean  *)
(* stop leaves the time that the clock shows.                              *)
NothingKnownIsLost == ~forgot

(***************************************************************************)
(* Situations that must be reached.                                        *)
(***************************************************************************)
(* The known limits: a message that expires early, and by more than the    *)
(* error of one start.                                                     *)
NoEarlyExpiryWitness == NothingExpiresEarly
NoSumOfErrorsWitness ==
    Opened /\ stamp # NoStamp => Age <= RealAge + Error

(* The time server answers while the start waits.                          *)
NoWaitThatHelpsWitness ==
    ~(state = "starting" /\ server /\ Changed /\ BothKnown /\ stamp # NoStamp)

(* The machine is right, and the broker does not know it again.            *)
NoUnknownAgainWitness ==
    ~(Opened /\ ~known /\ lost > First /\ hardware.there /\ civil = real)
=============================================================================
