# Model tooling

`check_models.py` checks the model directories without TLC; `run_tlc.py`
(`../tools/formal/`) runs their configurations. `check_trace.py` judges a
trace recorded from the runtime under the test-only feature `model-trace`
against a model (ADR 0072 §4); each trace family has a trace specification
under `<model>/trace/` and its design in that model's README, section
"Trace check". `test_check_models.py` and `test_check_trace.py` are their
selftests.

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
