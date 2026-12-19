# Model tooling

`check_models.py` checks the model directories without TLC; `run_tlc.py`
(`../tools/formal/`) runs their configurations. `check_trace.py` judges a
trace recorded from the runtime under the test-only feature `model-trace`
against a model (ADR 0072 §4); each trace family has a trace specification
under `<model>/trace/` and its design in that model's README, section
"Trace check". `test_check_models.py` and `test_check_trace.py` are their
selftests.

## Kept traces

Each trace family registers its kept traces and the verdict each must get
(`check_trace.py`, `ALL_RECORDED`); that list is the only one. `python -B
models/check_trace.py --kept` judges every kept trace against it, and fails
on a kept trace that is missing and on a `.ndjson` file under a `trace/`
directory that no family keeps; `--kept --list` prints it. CI runs the
same command.

## What a new trace family must meet

A family is added to `check_trace.py` only when it meets each point below,
and each point has a selftest that a trace breaking it is refused:

1. Every kept fixture is pinned by its file name: family, replay, fault,
   the target of the fault, planted defect and expected verdict. A fixture
   is replaced only once every fixture of every family got its verdict.
2. Every identity (operation, client, session, shard...) is checked in its
   concrete domain before it is numbered for TLC: a canonical spelling, its
   bounds, the run it belongs to (store incarnation, epoch, owner), the
   scope's set, and uniqueness. Numbering must not erase a difference.
3. Each action is recorded where it takes effect, on every path that
   makes it take effect (a retry after a full lane included), not where it
   is prepared.
4. Submissions, membership of a batch, sends and receives are tied to the
   same operation identity, and their order is checked where the product
   fixes it (submission order, a lane's FIFO order).
5. Durable facts, the replies applied and the terminal bindings are read
   independently, from the store, where the owner steps them and from the
   owner's state, and each is compared with the model on its own.
6. A run's named fault and its precondition must occur together in one
   execution (the fault's target named in the scope, the group it acts on
   recorded before it acts).
7. Legality is checked before coverage (TLC without coverage, then with
   it); a planted defect must be refused by the first run, at the record
   of its own decision, not for missing coverage.
8. Before kept evidence is updated, the selftests try correlated edits of
   several records, reordered records and one fixture substituted for
   another, and each is refused.

## Acceptance of a model

A model directory is accepted when its sidecar declares `"acceptance": 2`
and `check_models.py` and `run_tlc.py` both pass. A module whose sidecar does
not declare it is legacy: it is listed in `acceptance-legacy.txt`, which only
shrinks. A new module declares it; a listed module that declares it, or a
line naming a module whose sidecar did not exist when the list was
introduced, is refused. Both tools apply the rules below mechanically; they
do not judge whether a mutant removes one real guard, whether constants stay
at production's floors, or whether a replay forces the counterexample's
interleaving: those remain for the reader.

### Sidecar reference

| Field | Where | Rule |
| --- | --- | --- |
| `acceptance` | sidecar | `2` |
| `applies_to` | sidecar, optional per configuration | `head` or `proposed`; the gate refuses `proposed` |
| `kind` | configuration | `repaired` (expects `pass`), `released`, `guard` (both keep a counterexample), `comparison`, `reach` (expects the violation of `No<Event>Witness`) |
| `fixed_by` | `released` | the commit of the repair, an ancestor of `HEAD`; `null` only while `proposed` |
| `replayed_by` | `released`, `guard`, `comparison` | `[{file, test}]`: a test function of a file listed in `tests` |
| `verified_by` | same | `[{file, test}]`: a Loom test function |
| `neighbour` | `guard` only | `{tests: [{file, test}], differs}`: a test that catches the same mutation in the product by a different schedule (files listed in `tests`); `differs` says how the schedule differs from the configuration's counterexample; never with `pending`; each directory's summary line counts them |
| `non_product` | `comparison` only | the reason it is not evidence about the product |
| `pending` | instead of evidence | `{date, reason}`; accepted only with `MQTTIUM_MODELS_ALLOW_PENDING=1`, never by the gate |
| `allow_deadlock` | any but `repaired` | the reason, required exactly when the `.cfg` sets `CHECK_DEADLOCK FALSE` |
| `disabled_actions` | `repaired` | `{action: reason}`: actions that never fire in this configuration |
| `mutant_actions` | sidecar | `{action: reason}`: actions only a mutation enables |
| `witnesses` | sidecar | `{property: [reach configurations]}` for every property with `~>` that a configuration must satisfy |
| `lint_exceptions` | sidecar | `[{rule, subject, reason}]`: suppresses exactly one static finding |

`released` and `guard` name `replayed_by` or `verified_by`; a `guard` may
instead name `neighbour`; a `comparison` names one of them or `non_product`. `REPLAY-TEST-PENDING` in the sidecar or
the README is refused under `head`. An action that TLC cannot name after an
operator (a disjunct of `Next` quantified over a variable) is written
`Next@L`, `L` the line where the disjunct starts.

### What the tools check

1. **Revision binding.** `fixed_by` is found with `git merge-base
   --is-ancestor <sha> HEAD`. Outside a git checkout, or in a shallow clone
   that lacks the commit, the check is printed as `SKIPPED`; with
   `MQTTIUM_MODELS_GATE=1`, set by CI, a skip is a defect.
2. **Evidence.** Each test named exists as a function of the file named,
   found by name as for `replays`; that it replays the counterexample is
   not checked.
3. **Action coverage** (`run_tlc.py`). Each `repaired` configuration runs
   with `-coverage 1`; the runner reads the last coverage report and prints
   the counts of each action (states generated / distinct states). An action
   that fires in no state of the configuration must be in its
   `disabled_actions` or in `mutant_actions`; an action so listed must not
   fire; across the `repaired` configurations every action not in
   `mutant_actions` fires. Coverage counts executions, not the reasons an
   action fired.
4. **Reach.** Each passing property with `~>` lists in `witnesses` at least
   as many `reach` configurations as its definition has `~>`. The pairing
   of a witness with a clause's antecedent is declared, not derived.
5. **Static checks** (`tla_lint.py`, text heuristics on the module with
   comments blanked):
   - `case-guards`: a CASE of two arms or more must have guards `d =
     literal` on one discriminant with distinct literals (`OTHER` allowed);
     otherwise use nested IF. It cannot see that guards of another shape are
     exclusive, read past a nested CASE, or follow a CASE laid out with its
     `[]` arms no deeper than its own line.
   - `mutant-only-state`: a mutant region is the branch of an IF, or the arm
     of a CASE, whose condition only tests `Mutation`, and the conjunction
     list holding `/\ Mutation = ...`. A variable whose every primed write,
     or a string value whose every occurrence in the operators reachable
     from `Init` and `Next`, lies in a mutant region is refused when an
     invariant reads it; so is an invariant that reads `Mutation`. Type
     membership (`v \in ...`, literals listed in a set after `\in`) is not a
     read. It cannot follow a value built by an operator called from a
     mutant region, nor a region whose condition mixes `Mutation` with other
     tests.
   A false positive is suppressed only by a `lint_exceptions` entry naming
   the rule, the subject the finding names (the operator, the variable, the
   quoted value or `Mutation`) and the reason; an entry that matches no
   finding is refused.
6. **Deadlock.** No `repaired` configuration sets `CHECK_DEADLOCK FALSE`.

## Time budgets

CI checks each model directory in a job of its own (`models
(<directory>)`, listed from the tree by `check_models.py --directories`),
next to one job for the model files and kept traces and one for Loom. Each
limit is twice the wall time measured on a shared 4-core ARM board,
rounded up; the workflow states the measurements.

- A configuration stays within 900 s on one TLC worker (the slowest
  measured, `MDeadlineWait-repaired-liveness-lane`, took 279 s):
  `run_tlc.py` stops it at `--timeout` (900 s by default) and reports
  `timeout`, a failure.
- A directory stays within 40 minutes, its job's limit (the slowest
  measured, `ready-deadline`, took 1,106 s).
- A Loom harness stays within 5,000 s (`run_loom.py --bound`; the slowest
  measured took 2,462 s), and all of them, with the build, within the
  `loom` job's 210 minutes.

Over its limit a check fails; it is never cut short and counted as
passed. A directory or harness that outgrows its budget is split, or its
bounds reduced, in the change that makes it grow.

## Before pushing a concurrent mechanism

From `mqttiumd/`, on the head to push:

```bash
MQTTIUM_MODELS_GATE=1 python -B models/check_models.py   # the acceptance gate
python ../tools/formal/run_tlc.py --models-dir models/<directory>   # TLC, coverage of repaired configurations
python ../tools/formal/run_loom.py --bound 5000 --prefix <module path or loom_ name>
```

The first takes seconds; the second runs every configuration of the
directory and prints its time and, for an accepted sidecar, its action
counts; the third builds the Loom test binary once (`RUSTFLAGS="--cfg
loom"`) and runs each selected harness alone, then prints a table of
harness, kind (`must pass` or `should panic`), outcome and seconds.

CI (`.github/workflows/mqttiumd.yml`) runs on every change under
`mqttiumd/` or `tools/formal/`: the self-tests of both checkers, the gate,
`check_trace.py --kept`, `run_tlc.py` on every model directory (one job
each, `fail-fast: false`), and `run_loom.py` on every harness.
