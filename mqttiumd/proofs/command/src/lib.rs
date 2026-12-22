//! Bounded Kani proof of `mqttiumd_core::command::CommandPhase::on`.
//!
//! Every harness calls the production function of `mqttiumd-core`, built
//! from the product's sources by path. The domain is finite and is covered
//! exhaustively: the seven phases times the eight events (four classes of
//! store result, a deadline, a submission and a replay with the same or
//! another recipe). There is no loop, no unwinding bound and no stub. `c1`
//! assumes only that its two indices are in range; the `m1a_*` harnesses
//! also assume a phase that has a counterpart in the model.
//!
//! `c1` compares each verdict with `ORACLE`, a table of 56 cells written
//! cell by cell from the rules of machine `command` in
//! `contracts/v1/p1.transitions.json`, not from the body of the function.
//! `proofs/command/oracle.py` reads the table out of this file and requires
//! it to equal the registry before any harness is believed. Each cell is
//! assigned to the arm of the production `match` that should decide it
//! (`Arm`); each arm has its own witness and its own assertion, so a cover
//! that is not satisfied names the arm that no input reaches, and a mutant
//! of one arm fails the assertion of that arm.
//!
//! The `m1a_*` harnesses state three actions of the model
//! `models/m1/M1a.tla` (configuration `M1a-safety.cfg`, `Mutation =
//! "none"`) over the knowledge of one identity (`vKnow`, and `vFault` for
//! a contradiction) and check the single-step refinement of each by the
//! function: enabledness, rejection or stutter, successor and the
//! branch-to-cover ledger. `ReceiptClosed` and the store result `Retired`
//! have no counterpart in the model: they are outside these three harnesses
//! and inside `c1`. The model's `Mismatch` result has no counterpart in the
//! function and is in no harness.
//! The model's other variables (deadlines, the history, the transport) are
//! the owner's and are not proved here, nor are the parts of the guards
//! that read them: an armed deadline, a result in the queue, a running
//! process. A result for a `Prepared` command, which the function declares
//! unreachable, is accepted as a step that changes nothing; `vFault` is
//! observed only as the verdict `Fault`. The transcription of the actions
//! into Rust is written by hand and is not itself proved.
//!
//! Each assertion and cover carries a name that the reviewed pin of the
//! target (`proofs/pins/command.json`) lists; the shared runner
//! (`proofs/run_proofs.py`) requires exactly those names.

#[cfg(kani)]
mod harnesses {
    use mqttiumd_core::command::CommandEvent::{Replay, ResultTimeout, StoreResult, Submit};
    use mqttiumd_core::command::CommandPhase::{
        Committed, Consumed, Indeterminate, Prepared, ReceiptClosed, RejectedCertain, Submitted,
    };
    use mqttiumd_core::command::{CommandEvent, CommandPhase, OutcomeClass, Verdict};

    const IGN: Verdict = Verdict::IgnoreStale;
    const REJ: Verdict = Verdict::Reject;
    const FLT: Verdict = Verdict::Fault;
    const UNR: Verdict = Verdict::Unreachable;
    const fn to(phase: CommandPhase) -> Verdict {
        Verdict::Transition(phase)
    }

    // oracle:begin
    #[rustfmt::skip]
    const PHASES: [CommandPhase; 7] = [
        Prepared, Submitted, Indeterminate, Committed, RejectedCertain, Consumed, ReceiptClosed,
    ];
    #[rustfmt::skip]
    const EVENTS: [CommandEvent; 8] = [
        Submit,
        StoreResult(OutcomeClass::Committed),
        StoreResult(OutcomeClass::RejectedCertain),
        StoreResult(OutcomeClass::Unknown),
        StoreResult(OutcomeClass::Retired),
        ResultTimeout,
        Replay { same_recipe: true },
        Replay { same_recipe: false },
    ];
    // Columns in the order of EVENTS: submit, committed, rejected, unknown,
    // retired, timeout, replay with the same recipe, with another.
    #[rustfmt::skip]
    const ORACLE: [[Verdict; 8]; 7] = [
        /* Prepared */        [to(Submitted), UNR, UNR, UNR, UNR, UNR, UNR, UNR],
        /* Submitted */       [REJ, to(Committed), to(RejectedCertain), to(Indeterminate), to(ReceiptClosed), to(Indeterminate), IGN, FLT],
        /* Indeterminate */   [REJ, to(Committed), to(RejectedCertain), to(Indeterminate), to(ReceiptClosed), to(Indeterminate), IGN, FLT],
        /* Committed */       [REJ, IGN, FLT, IGN, IGN, IGN, IGN, FLT],
        /* RejectedCertain */ [REJ, FLT, IGN, IGN, IGN, IGN, REJ, FLT],
        /* Consumed */        [REJ, IGN, FLT, IGN, IGN, IGN, IGN, FLT],
        /* ReceiptClosed */   [REJ, IGN, IGN, IGN, IGN, IGN, REJ, REJ],
    ];
    // oracle:end

    /// The arm of the production `match` that decides a cell. The ledger is
    /// written over the inputs, independently of the verdicts.
    #[derive(Clone, Copy)]
    enum Arm {
        B01PreparedSubmit,
        B02PreparedOther,
        B03Resubmit,
        B04ClosedResult,
        B05ClosedReplay,
        B06RecipeMismatch,
        B07RejectedReplay,
        B08SameReplay,
        B09aOpenCommitted,
        B09bOpenRejected,
        B09cOpenUnknown,
        B09dOpenRetired,
        B10OpenTimeout,
        B11aCommittedContradiction,
        B11bCommittedLate,
        B12aRejectedContradiction,
        B12bRejectedLate,
        B13TerminalTimeout,
    }

    fn arm(phase: CommandPhase, event: CommandEvent) -> Arm {
        use Arm::*;
        let open = matches!(phase, Submitted | Indeterminate);
        let committed = matches!(phase, Committed | Consumed);
        match event {
            Submit if phase == Prepared => B01PreparedSubmit,
            _ if phase == Prepared => B02PreparedOther,
            Submit => B03Resubmit,
            StoreResult(_) | ResultTimeout if phase == ReceiptClosed => B04ClosedResult,
            Replay { .. } if phase == ReceiptClosed => B05ClosedReplay,
            Replay { same_recipe: false } => B06RecipeMismatch,
            Replay { same_recipe: true } if phase == RejectedCertain => B07RejectedReplay,
            Replay { same_recipe: true } => B08SameReplay,
            StoreResult(OutcomeClass::Committed) if open => B09aOpenCommitted,
            StoreResult(OutcomeClass::RejectedCertain) if open => B09bOpenRejected,
            StoreResult(OutcomeClass::Unknown) if open => B09cOpenUnknown,
            StoreResult(OutcomeClass::Retired) if open => B09dOpenRetired,
            ResultTimeout if open => B10OpenTimeout,
            StoreResult(OutcomeClass::RejectedCertain) if committed => B11aCommittedContradiction,
            StoreResult(_) if committed => B11bCommittedLate,
            StoreResult(OutcomeClass::Committed) => B12aRejectedContradiction,
            StoreResult(_) => B12bRejectedLate,
            ResultTimeout => B13TerminalTimeout,
        }
    }

    /// Two symbolic indices: every cell of the table.
    fn any_cell() -> (usize, usize) {
        let p: usize = kani::any();
        let e: usize = kani::any();
        kani::assume(p < PHASES.len() && e < EVENTS.len());
        (p, e)
    }

    #[kani::proof]
    fn c1_on_equals_the_registry_table() {
        let (p, e) = any_cell();
        let (phase, event) = (PHASES[p], EVENTS[e]);
        let verdict = phase.on(event);
        let ok = verdict == ORACLE[p][e];
        match arm(phase, event) {
            Arm::B01PreparedSubmit => {
                kani::cover!(true, "B01: Prepared, Submit");
                assert!(ok, "C1-B01: a prepared command is submitted");
            }
            Arm::B02PreparedOther => {
                kani::cover!(true, "B02: Prepared, any other event");
                assert!(
                    ok,
                    "C1-B02: nothing but a submission reaches a prepared command"
                );
            }
            Arm::B03Resubmit => {
                kani::cover!(true, "B03: a submission after the first");
                assert!(ok, "C1-B03: a second submission is refused");
            }
            Arm::B04ClosedResult => {
                kani::cover!(true, "B04: ReceiptClosed, a result or a deadline");
                assert!(ok, "C1-B04: a closed receipt ignores results and deadlines");
            }
            Arm::B05ClosedReplay => {
                kani::cover!(true, "B05: ReceiptClosed, a replay");
                assert!(ok, "C1-B05: a closed receipt refuses a replay");
            }
            Arm::B06RecipeMismatch => {
                kani::cover!(true, "B06: a replay with another recipe");
                assert!(ok, "C1-B06: another recipe for the identity is a fault");
            }
            Arm::B07RejectedReplay => {
                kani::cover!(true, "B07: RejectedCertain, a replay with the same recipe");
                assert!(ok, "C1-B07: a rejected command is not presented again");
            }
            Arm::B08SameReplay => {
                kani::cover!(
                    true,
                    "B08: a replay with the same recipe, open or committed"
                );
                assert!(ok, "C1-B08: the same recipe again is ignored");
            }
            Arm::B09aOpenCommitted => {
                kani::cover!(true, "B09a: open, result Committed");
                assert!(ok, "C1-B09a: an open command commits");
            }
            Arm::B09bOpenRejected => {
                kani::cover!(true, "B09b: open, result RejectedCertain");
                assert!(ok, "C1-B09b: an open command is rejected");
            }
            Arm::B09cOpenUnknown => {
                kani::cover!(true, "B09c: open, result Unknown");
                assert!(
                    ok,
                    "C1-B09c: an unknown result leaves the command indeterminate"
                );
            }
            Arm::B09dOpenRetired => {
                kani::cover!(true, "B09d: open, result Retired");
                assert!(ok, "C1-B09d: a retired outcome closes the receipt");
            }
            Arm::B10OpenTimeout => {
                kani::cover!(true, "B10: open, deadline");
                assert!(ok, "C1-B10: a deadline makes an open command indeterminate");
            }
            Arm::B11aCommittedContradiction => {
                kani::cover!(true, "B11a: committed, result RejectedCertain");
                assert!(ok, "C1-B11a: a rejection after a commit is a fault");
            }
            Arm::B11bCommittedLate => {
                kani::cover!(true, "B11b: committed, any other result");
                assert!(ok, "C1-B11b: a late result after a commit is ignored");
            }
            Arm::B12aRejectedContradiction => {
                kani::cover!(true, "B12a: RejectedCertain, result Committed");
                assert!(ok, "C1-B12a: a commit after a rejection is a fault");
            }
            Arm::B12bRejectedLate => {
                kani::cover!(true, "B12b: RejectedCertain, any other result");
                assert!(ok, "C1-B12b: a late result after a rejection is ignored");
            }
            Arm::B13TerminalTimeout => {
                kani::cover!(true, "B13: terminal, deadline");
                assert!(ok, "C1-B13: a deadline after a terminal result is ignored");
            }
        }
    }

    // --- Refinement of three actions of M1a ------------------------------

    /// `vKnow` of one identity in M1a, less `None` (no command exists).
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Know {
        Prepared,
        Submitted,
        Unknown,
        Committed,
        Rejected,
    }

    /// The abstraction: a phase as the model knows it. `Consumed` is a
    /// committed command whose dependent effects were published, which the
    /// model does not distinguish; `ReceiptClosed` has no counterpart.
    fn alpha(phase: CommandPhase) -> Option<Know> {
        match phase {
            Prepared => Some(Know::Prepared),
            Submitted => Some(Know::Submitted),
            Indeterminate => Some(Know::Unknown),
            Committed | Consumed => Some(Know::Committed),
            RejectedCertain => Some(Know::Rejected),
            ReceiptClosed => None,
        }
    }

    /// What one action of the model does to `vKnow` and `vFault`. Each
    /// transcription of an action below holds the witness that links it to
    /// the model: only a harness that calls it reports that witness.
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Step {
        /// The guard is false: the model takes no such step.
        Disabled,
        /// The action is taken and leaves `vKnow` and `vFault` as they are.
        Unchanged,
        /// The action sets `vKnow` to this value.
        Move(Know),
        /// The action sets `vFault`.
        Fault,
    }

    /// `Submit(o)`: `vKnow[o] = "Prepared"`, then `vKnow'[o] = "Submitted"`.
    fn model_submit(k: Know) -> Step {
        if k == Know::Prepared {
            kani::cover!(true, "refines m1/M1a Submit under M1a-safety.cfg");
            Step::Move(Know::Submitted)
        } else {
            Step::Disabled
        }
    }

    /// The store results of M1a that the function knows; `Mismatch` has no
    /// class, and `Retired` no result of the model.
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Out {
        Committed,
        RejectedCertain,
        PendingOrUnknown,
    }

    fn class(out: Out) -> OutcomeClass {
        match out {
            Out::Committed => OutcomeClass::Committed,
            Out::RejectedCertain => OutcomeClass::RejectedCertain,
            Out::PendingOrUnknown => OutcomeClass::Unknown,
        }
    }

    /// `DeliverResult(r)` under `Mutation = "none"`, one arm per case.
    fn model_deliver_result(k: Know, out: Out) -> Step {
        let open = matches!(k, Know::Submitted | Know::Unknown);
        kani::cover!(open, "refines m1/M1a DeliverResult under M1a-safety.cfg");
        match (k, out) {
            (_, Out::Committed) if open => Step::Move(Know::Committed),
            (_, Out::RejectedCertain) if open => Step::Move(Know::Rejected),
            (_, Out::PendingOrUnknown) if open => Step::Move(Know::Unknown),
            (Know::Prepared, _) => Step::Unchanged,
            (Know::Committed, Out::Committed | Out::PendingOrUnknown) => Step::Unchanged,
            (Know::Rejected, Out::RejectedCertain | Out::PendingOrUnknown) => Step::Unchanged,
            (Know::Committed, Out::RejectedCertain) => Step::Fault,
            (Know::Rejected, Out::Committed) => Step::Fault,
            _ => Step::Disabled,
        }
    }

    /// `Timeout(o)` under `Mutation = "none"`, on `vKnow`: the guard's
    /// `vDeadline[o]` is the owner's (it delivers a deadline only while one
    /// is armed) and is not part of the abstraction.
    fn model_timeout(k: Know) -> Step {
        if matches!(k, Know::Submitted | Know::Unknown) {
            kani::cover!(true, "refines m1/M1a Timeout under M1a-safety.cfg");
            Step::Move(Know::Unknown)
        } else {
            Step::Disabled
        }
    }

    /// A phase with a counterpart in the model.
    fn any_modelled_phase() -> (CommandPhase, Know) {
        let p: usize = kani::any();
        kani::assume(p < PHASES.len());
        let phase = PHASES[p];
        let known = alpha(phase);
        kani::assume(known.is_some());
        (phase, known.unwrap())
    }

    /// The four parts of the single-step refinement, for one input.
    fn refines(known: Know, verdict: Verdict, step: Step) {
        let after = match verdict {
            Verdict::Transition(next) => alpha(next),
            _ => Some(known),
        };
        match step {
            Step::Move(next) => {
                assert!(
                    matches!(verdict, Verdict::Transition(_)),
                    "R1: an enabled step of the model is a transition of the function"
                );
                assert!(after == Some(next), "R3: the successor is the model's");
            }
            Step::Disabled | Step::Unchanged => {
                assert!(
                    !matches!(verdict, Verdict::Fault),
                    "R2: where the model changes nothing the function does not stop"
                );
                assert!(
                    after == Some(known),
                    "R2: where the model changes nothing the abstract state stays"
                );
            }
            Step::Fault => {
                assert!(
                    matches!(verdict, Verdict::Fault),
                    "R3: a contradiction of the model is a fault of the function"
                );
            }
        }
    }

    #[kani::proof]
    fn m1a_submit_refines() {
        let (phase, known) = any_modelled_phase();
        let step = model_submit(known);
        refines(known, phase.on(Submit), step);
        kani::cover!(
            step == Step::Move(Know::Submitted),
            "S1: Prepared is submitted"
        );
        kani::cover!(step == Step::Disabled, "S2: Submit is disabled");
    }

    #[kani::proof]
    fn m1a_deliver_result_refines() {
        let (phase, known) = any_modelled_phase();
        let out = match kani::any::<u8>() {
            0 => Out::Committed,
            1 => Out::RejectedCertain,
            _ => Out::PendingOrUnknown,
        };
        let step = model_deliver_result(known, out);
        refines(known, phase.on(StoreResult(class(out))), step);
        kani::cover!(
            step == Step::Move(Know::Committed),
            "D1: an open command commits"
        );
        kani::cover!(
            step == Step::Move(Know::Rejected),
            "D2: an open command is rejected"
        );
        kani::cover!(
            step == Step::Move(Know::Unknown),
            "D3: an open command stays unknown"
        );
        kani::cover!(
            known == Know::Prepared,
            "D4: a result before submission changes nothing"
        );
        kani::cover!(
            known == Know::Committed && step == Step::Unchanged,
            "D5: a late or repeated result after a commit changes nothing"
        );
        kani::cover!(
            known == Know::Rejected && step == Step::Unchanged,
            "D6: a late or repeated result after a rejection changes nothing"
        );
        kani::cover!(
            known == Know::Committed && step == Step::Fault,
            "D7: a rejection after a commit is a fault"
        );
        kani::cover!(
            known == Know::Rejected && step == Step::Fault,
            "D8: a commit after a rejection is a fault"
        );
        kani::cover!(
            phase == Consumed,
            "D9: a consumed command is a committed one"
        );
    }

    #[kani::proof]
    fn m1a_timeout_refines() {
        let (phase, known) = any_modelled_phase();
        let step = model_timeout(known);
        refines(known, phase.on(ResultTimeout), step);
        kani::cover!(
            known == Know::Submitted,
            "T1: a submitted command becomes unknown"
        );
        kani::cover!(
            known == Know::Unknown,
            "T2: an unknown command stays unknown"
        );
        kani::cover!(step == Step::Disabled, "T3: Timeout is disabled");
    }
}
