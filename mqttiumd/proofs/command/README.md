# The verdicts of `CommandPhase::on`

`mqttiumd_core::command::CommandPhase::on` is the phase machine of one
command: a pure function of a phase and an event. Its domain is finite,
seven phases times eight events (a submission, a store result of each of
the four classes, a result deadline, a replay with the same recipe or with
another), and the harnesses cover it exhaustively.

What is shown, by bounded model checking with Kani (CBMC) on the production
body built from the product's sources, one step, with no stub, no loop and
no unwinding bound. The first harness assumes nothing of its inputs; the
three refinement harnesses assume a phase that has a counterpart in the
model, which leaves out `ReceiptClosed` alone:

- `c1_on_equals_the_registry_table`: every one of the 56 verdicts equals
  `ORACLE`, a table written cell by cell from the rules of machine `command`
  in `contracts/v1/p1.transitions.json`. `oracle.py` derives that table from
  the registry and requires it to equal the one in the source before any
  harness runs. Each cell is assigned to the arm of the production `match`
  that decides it; each of the 18 arms has a named witness (`B01` to `B13`)
  and a named assertion (`C1-B01` to `C1-B13`), and coverage requires every
  region of the function to be reached.
- `m1a_submit_refines`, `m1a_deliver_result_refines`, `m1a_timeout_refines`:
  the function refines the actions `Submit`, `DeliverResult` and `Timeout`
  of `models/m1/M1a.tla` under `M1a-safety.cfg` (`Mutation = "none"`), on
  the knowledge of one identity (`vKnow`, and `vFault` for a contradiction):
  where the model's step is enabled the function moves (R1) to the model's
  successor under the abstraction (R3); where the model changes nothing the
  function neither stops nor moves the abstract state (R2); a contradiction
  of the model is a fault of the function (R3). Each represented case of
  this projection on one identity has a named witness. `M1a.json` links each action to its harness under
  `proved_by`; the transcription of each action in the proof crate holds the
  witness of that link, so a harness that checks another action has not
  got it.

Bounds and what is not shown. `ReceiptClosed` and the store result
`Retired` have no counterpart in the model: they are outside the three
refinement harnesses and inside `c1`. The model's `Mismatch` result has no
counterpart in the function and is in no harness. The guards of the actions
are compared on `vKnow` only: that the process runs, that the result is in
the queue and that a deadline is armed are the owner's part and are
assumed. A result for a `Prepared` command, for which the function answers
`Unreachable`, is accepted as a step that changes nothing, and `vFault` is
observed only as the verdict `Fault`. The transcription of the actions into
Rust is written by hand and reviewed, not proved. The model's deadlines,
history and transport are not proved here; neither is the owner that calls
the function, nor any property of a sequence of steps.

Each of the 19 mutants in `proofs/pins/command.json` changes one arm (or
the order of two arms) of the function in a copy of the sources; the run
requires the failed checks of each harness to be exactly the mutant's
`kills`, so a mutant that fails for another reason, or that a check of
another arm catches, is refused.

~~~sh
python3 proofs/run_proofs.py run command --coverage --mutants
~~~
