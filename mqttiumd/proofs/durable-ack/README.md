# Durable inbound acknowledgements (`PUBACK`, `PUBREC`, `PUBCOMP`)

`mqttiumd_core::durable_ack` holds the pure decision functions that `Owner`
calls when submitting an inbound durable admission or release (`on_submit`),
judging a store reply (`on_store_result`), advancing a result deadline
(`on_timeout`), and handling a duplicate `PUBLISH` (`on_duplicate_publish`)
or `PUBREL` (`on_pubrel`) on an open inbound exchange. `SubmitDecision`,
`TimeoutDecision`, `PubrelDecision`, and `ResultDecision::Await` carry no
`OutboundFrame` by construction.

What is shown, by bounded model checking with Kani (CBMC) on the production
bodies built from `mqttiumd-core`, with an independent expected-frame oracle
in the harnesses, no loop, no heap allocation, no stub and no unwinding bound:

- `submission_moves_only_from_prepared_to_submitted`: over all 7
  `CommandPhase` values, submission succeeds only from `Prepared` and moves
  to `Submitted` (and returns a type carrying no frame).
- `store_result_acknowledges_only_what_the_store_decided`: over all 7 phases,
  all exchange kinds, retired/live and `session_ending` flags, full 64-bit
  `PublicationId` and `ExchangeId` fields, all `RejectReason` x `Resource`
  variants, matching/mismatched/unrelated `CommitFacts`, `PendingOrUnknown`,
  `RetiredOutcomeUnavailable` and `RecipeMismatch`:
  - a positive `PUBACK` (`0x00`/`0x10`), `PUBREC` (`0x00`) or `PUBCOMP`
    (`0x00`) leaves only for an open, non-retired exchange whose store reply
    is `Committed` with exact matching `CommitFacts`, and carries the exact
    frame kind, reason code and packet identifier required by the exchange;
  - `PendingOrUnknown` on an open command stays `Indeterminate` (no frame);
  - a refusal `PUBACK` or `PUBREC` leaves only on `RejectedCertain` of an
    open, non-retired admission, with the protocol refusal reason code;
  - a `Release` never emits `PUBCOMP` on rejection: `Fenced` or
    `PreconditionFailed` while `session_ending` is kept (`keep_release`), and
    every other rejection faults;
  - a retired exchange, wrong-facts commit, `RecipeMismatch`, non-open phase,
    or `RetiredOutcomeUnavailable` never emits a frame.
- `timeout_moves_only_open_commands_to_indeterminate`: over all 7 phases,
  only `Submitted` and `Indeterminate` time out into `Indeterminate`.
- `duplicate_and_pubrel_never_anticipate_the_store`: over all 6
  `InboundStage` values, a duplicate `PUBLISH` re-emits `PUBREC(Success)`
  only in `AwaitPubrel`, and `PUBREL` before `PUBREC` was eligible is a
  protocol error while live `PUBREL` returns a frameless `PubrelDecision`.

What is not shown: `Owner` caller wiring around these functions (slot lookup,
`is_ending`, held-answer ordering, connection matching, `Answers::names`),
pre-admission policy refusals (`NotAuthorized`/`OverSizeLimit` in
`owner/routing.rs`), unknown-id `PUBCOMP(PacketIdentifierNotFound)`
(`owner.rs`), SQLite group commit (`MGroupCommit`), crash/recovery
(`models/m1`), and wire encoding/socket flushing in `mqttiumd`.

Each of the 13 mutants in `proof.toml` mutates one decision in
`durable_ack.rs` and must make the named checks fail.

~~~sh
python3 proofs/prove.py durable-ack
~~~
