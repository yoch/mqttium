# Lot 13 — conformance evidence

**Report of 30 November 2026.** Lot 13 turned the server conformance
register from a map of citations into rows that a test would fail without.
The lot's work is on the branch `lot13/remainder` (head given in section 9);
nothing of it is on `main`, and the branch is not pushed. The lot is not
"done" in the sense of its mission: section 8 lists what is owed. The
mission is [L13](../missions/L13-conformance-evidence.md), the register and
its gate are under [`../../conformance/`](../../conformance/README.md).

## 1. Scope

The lot started from `perf/lot12-final` (`d93e6663`) with the unfinished
slice 1 of an earlier attempt (`9da7ce7c`), then ran slices 1 to 5, a
closing wave and two remainder waves. Its question: for each MQTT 5.0 and
MQTT 3.1.1 statement the register calls `covered`, does a test exist that
would fail if the broker did not do what the statement asks?

Not in scope: changing the profile (what the broker refuses stays refused),
the order guarantees under concurrency (lot 14), and the system receptions
frozen by record 0044.

## 2. The gate

A row is **certified** only when at least one of its citations is a
*claim* of [`claims.json`](../../conformance/claims.json) that the runner
witnessed end to end. A claim is keyed (version, statement, witness,
assertion) and names exactly one mutant.

- **Witnesses.** A *wire witness* is a TOML file of
  [`witnesses/`](../../conformance/witnesses/) in a strict subset
  (unknown fields, duplicate marks and actions at the wrong protocol level
  are refused by [`wire_witness.py`](../../conformance/wire_witness.py)),
  compiled into the steps of the compatibility bench of `tests/compat/`
  and played against the executable. A *native witness* is a Rust test
  whose deciding assertion panics with `conformance-assert: <name>` and
  whose preconditions panic with `conformance-guard: <name>`.
- **Mutants.** A *runtime mutant* is one named deviation at one decision
  point of the runtime crate, compiled only under its test-only feature
  `mutants` (`crates/mqttiumd/src/mutant.rs`), selected at start by
  `MQTTIUMD_MUTANT` and announced on standard error when first taken; a
  build without debug assertions refuses the feature. A *diff mutant* is a
  product-only patch of [`mutants/`](../../conformance/mutants/), applied
  in a detached worktree of HEAD with its own target directory; it is the
  only kind the pure crates can have (ADR 0007, `boundary.rs`).
- **Kill conditions**, all four: the witness passes on the clean checkout
  built without features (and, for a runtime mutant, on the mutants build
  with none selected); the mutant builds and is reached; the witness fails
  at the claim's own assertion (native: exactly one test runs); the failure
  is not a timeout, a crash, a guard, another assertion or a skipped test.
  Absence is read from a positive marker, a fence packet or a bounded
  number of marker rounds, never from a read that times out.
- **Receipts.** [`run.py`](../../conformance/run.py) writes one receipt
  per claim: HEAD, the git trees of `mqttiumd/crates` and `Cargo.lock`,
  the sha256 of the witness, the mutant, the claim, the runner and its
  helpers, the build commands, `rustc -Vv`, and every result with its time.
  [`check.py`](../../conformance/check.py) `--receipts` recomputes the
  certification from those results and refuses a missing, failing or stale
  receipt. Receipts are artifacts of a run, never committed.

To run it, from the repository root:

```bash
python3 mqttiumd/conformance/run.py --all --verify-mutants --out <dir> [--target-dir <dir>]
python3 mqttiumd/conformance/check.py --check --receipts <dir>/receipts
python3 mqttiumd/conformance/check.py --selftest
python3 -m unittest discover -s mqttiumd/conformance -p "test_*.py"
```

`--only 5.0:MQTT-3.1.2-28` plays one statement's claims. A wire witness can
also be played against the pinned Mosquitto (`--reference`); agreement with
it certifies nothing.

At the end of the lot: 303 claims (MQTT 5.0: 193, MQTT 3.1.1: 110); 17 on
wire witnesses, 286 on native ones; 230 runtime mutants and 73 claims on 51
diff mutants.

A killed mutant shows that the witness fails without one behaviour, not
that the witness tests what the clause requires. Since the regrade wave
(section 3a), a claim may carry a `review` (verdict, source, and the
violating behaviour the witness excludes), and a covered direct row has one
of two grades: **certified** when every claim it cites was compared with
the clause text and found sound, **killed-unreviewed** when its mutants are
killed but at least one of its claims has no sound review. `check.py`
enforces both directions and counts them apart. The last full run on the Pi 5 is in section 9.

## 3. The register before and after

Before, at `49d056c8` (from the mission):

| Version | covered | implemented-untested | profile-refused | not-applicable | open |
| - | -: | -: | -: | -: | -: |
| MQTT 5.0 | 149 | 41 | 28 | 33 | 0 |
| MQTT 3.1.1 | 84 | 30 | 8 | 17 | 0 |

Of the 233 covered rows, 44 had been graded (20 direct, 24 partial); an
independent regrade of the other 189 found 87 direct, 88 partial and 14
wrong citations (tests that never reach the condition of their statement).
No row was certified: nothing showed that a cited test would fail.

After, at the head of section 9:

| Version | direct: certified | direct: killed-unreviewed | partial | not reviewed | implemented-untested | profile-refused | not-applicable | open |
| - | -: | -: | -: | -: | -: | -: | -: | -: |
| MQTT 5.0 | 46 | 132 | 10 | 2 | 0 | 28 | 33 | 0 |
| MQTT 3.1.1 | 30 | 71 | 11 | 1 | 1 | 8 | 17 | 0 |

Every direct row's mutants are killed; no direct row is pending. Before the
regrade wave all 279 were counted "certified direct"; 203 of them are now
killed-unreviewed, because a claim they cite was never compared with the
clause text by an independent reader who recorded it (section 3a, batch 2). The 14 wrong
citations were replaced by witnesses (12 certified in slices 1 and 2;
`3.10.4-3` in both versions certified in slice 3). The 71
implemented-untested rows of the mission were each witnessed, graded
partial with their missing case, or kept with a reason (one, section 6).

### Grading corrections of the last wave

The mission's rule is that a certified claim must witness the statement it
is filed under. The last wave found one claim that did not: MQTT 5.0
`4.3.3-7` ("in the QoS 2 delivery protocol, the sender MUST NOT apply
Application Message expiry if a PUBLISH packet has been sent") was
certified by a QoS 1 witness. It is now certified by a QoS 2 witness
(`resume_phases_wire.rs::a_sent_qos2_publish_is_not_expired_on_resume`) with
two claims: the unacknowledged QoS 2 PUBLISH is sent again after its expiry
(diff mutant `MQTT-4.3.3-7.mutant`) and the PUBREL of a released one is
sent again after its expiry (`MQTT-4.3.3-7-released.mutant`). The QoS 1
witness stays as complementary evidence without a claim.

The same mismatch was then searched mechanically over every certified row:
the statement text was matched for QoS 2 / PUBREC / PUBREL / PUBCOMP, QoS 1
/ PUBACK, retained messages, Will, shared subscriptions and expiry, and the
row's claims (witness names, assertions, mutant descriptions) for the same
subject. Eight rows were flagged:

| Row | Finding | Outcome |
| - | - | - |
| 5.0 `4.3.3-7` | QoS 1 witness for a QoS 2 statement | Fixed (above) |
| 5.0 `3.3.4-9` | Receive Maximum counts QoS 1 and QoS 2 sends until PUBACK or PUBCOMP; only QoS 1 was witnessed | Fixed: `pending_wire.rs::an_unfinished_qos2_exchange_stays_within_the_receive_maximum` (a positive PUBREC does not give the slot back), diff mutant `MQTT-3.3.4-9-qos2.mutant` |
| 3.1.1 `3.1.2-5` | Flagged for QoS 1/2 | Justified: the witness stores A at QoS 1, B and C at QoS 2 |
| 3.1.1 `4.4.0-1` | Flagged for PUBREL | Justified: the assertion requires the PUBREL of B with its identifier |
| 5.0 and 3.1.1 `4.3.2-1` | Flagged for QoS 1 | Justified: both witnesses read QoS 1 deliveries |
| 3.1.1 `3.8.4-6` | Flagged for QoS 1 | Justified: a QoS 1 publication to a QoS 0 subscription is the minimum rule's case |
| 5.0 `3.8.4-3` | Flagged for "shared" | Justified: the statement is about non-shared subscriptions, which the witness uses |

The search matches words; it does not find a witness of the wrong
direction or phase whose name carries the right words. That remains for
the human review (section 8).

### Rows certified in the last wave

5.0 `4.3.3-5` (the PUBREL sent again on resume until PUBCOMP), 5.0 `3.1.2-6`
(Clean Start 0 without a session creates one), 5.0 `3.1.2-25` (a too large
delivery is not sent, mutant on the core's and the writer's size tests, and
ends as completed, mutant keeping it owed), and `3.1.2-10` in both versions
on its "once published" half (a store mutant that keeps the published Will
gets it published again). No defect was found.

## 3a. Two audits of the certified claims, and the regrade

Two independent, read-only audits compared certified claims with the clause
texts at `4a935bef` (298 claims then). Neither ran anything; both accepted
every recorded kill.

- A **risk-biased sample of 43 claims** (chosen where a weaker witness was
  likely): 15 to regrade, 35 %. Two mutants fail before the clause's
  decision is made (5.0 `4.3.3-9`, `4.3.3-13`); thirteen witnesses test a
  weaker or another requirement than the clause.
- A **random sample of 40** of the 238 claims the first audit had not
  touched (seed recorded in the audit): 9 to regrade, 22.5 % (90 % Wilson
  interval 13.6 % to 34.9 %); 3 serious, 7.5 % (5.0 `3.8.4-7`, 3.1.1
  `3.10.4-5` filed under the wrong statement, 5.0 `3.14.0-1`), six of low
  severity (one value of an "any other value" clause, or only the success
  path of a size limit).

What fails is never the kill: a witness sets up an easier case than the
clause (a grant equal to the request, a valid CONNECT, no existing
subscriber, a fixed Keep Alive), tests one direction of a minimum, one value
of a parametric clause, or only a success acknowledgement under a size
limit.

**The regrade.** Each audit verdict is recorded on its claim (`review`).
The 31 sound claims of the random sample and the sound list of the
risk-biased one keep certification; every other claim is unreviewed, and a
row citing one is killed-unreviewed.

**The 24 flagged claims.** 17 are fixed: the witness was tightened so that
the violating broker the audit described fails, and the claim states what
it now excludes. One claim was moved to the statement it witnesses (3.1.1
UNSUBACK identifier, from `3.10.4-5` to `3.10.4-4`); a runtime mutant was
added for the half the witness did not cover (`refused-connect-disconnect`
for 5.0 `3.14.0-1`). For the other direction of the minimum (5.0 `3.8.4-8`,
3.1.1 `3.8.4-6`) the witness now asserts it, but the mutant written for it
(every delivery at the granted QoS) survived: a QoS 0 publication does not
take the route index's minimum computation, so that half has no claim. No tightened witness
failed on the unmodified broker: **no product defect was found**. Seven
remain flagged, with their reason:

| Claim | Why it is not fixed |
| - | - |
| 5.0 `3.8.4-7` (SUBACK code is the grant) | The precondition is unreachable here: the broker accepts only `max_qos 2` and grants every QoS requested, so a grant below the request cannot be set up |
| 5.0 `4.3.3-13` (QoS 2 sequence continues after expiry) | Off-target mutant; a witness must observe an applied expiry on an inbound exchange, which needs the core's logical clock |
| 5.0 `4.3.2-4`, `4.3.3-8` (acknowledge after accepting ownership) | Needs the admission stalled by a test barrier (`test-hooks`) and the acknowledgement order observed |
| 5.0 `3.8.4-4`, 3.1.1 `3.8.4-3` (replacement of an identical subscription) | Needs live traffic during the replacement, a race a socket witness cannot order without a barrier |
| 5.0 `3.2.2-20` (CONNACK User Property within the limit) | Witness widened in batch 2 (a refusing CONNACK 0x8C under the limit, below); awaiting an independent review |

**The recurring patterns, applied to all claims.**
- (a) *"Any other value" with one wrong value*: every fixed-header flag
  claim now plays a table (0000, 0011, 0110, 1010, 1110 where 0010 is
  required; each reserved bit for AUTH and DISCONNECT): 5.0 `3.6.1-1`,
  `3.8.1-1`, `3.10.1-1`, `3.14.1-1`, `3.15.1-1`; 3.1.1 `2.2.2-2`,
  `3.6.1-1`, `3.8.1-1`, `3.10.1-1`, `3.14.1-1`. The Topic Name wildcard
  claims (5.0 `3.3.2-2`, `4.7.0-1`) play several names and positions.
- (b) *Size limits seen on the success path only*: the wire witness adds a
  failing SUBACK (0x97) for 5.0 `3.9.2-1` and `3.9.2-2`; the native one a
  PUBCOMP 0x92 for `3.7.2-2` and `3.7.2-3`. Not yet: CONNACK
  (`3.2.2-19/-20`), PUBACK and PUBREC (`3.4.2-2/-3`, `3.5.2-2/-3`), UNSUBACK
  (`3.11.2-1/-2`), whose failing forms the witnesses do not produce; the
  DISCONNECT claims are refusals already.
- (c) *Minimum and maximum*: 5.0 `3.8.4-8` and 3.1.1 `3.8.4-6` assert both
  directions (the second without a killed mutant, above); 5.0 `4.9.0-1` accepts every legal quota; the Receive Maximum
  claims (`3.3.4-9`) already bound from both sides (one sent, not two).
- (d) *A helper's assertion attributed to its neighbour*: every witness
  serving several statements (22) was compared with the statement texts;
  one misattribution was found and moved (3.1.1 `3.10.4-5` to `3.10.4-4`).
  Noted, not changed: 5.0 `2.2.1-4` ("non zero ... currently unused") is
  claimed on its non-zero half, the "unused" half sitting in the claim of
  `4.3.2-1`.

### Batch 2 of the claims review, and review as a gate condition

A second random review read 40 of the 208 claims still unreviewed at
`a8eafed7` (seeded draw, recorded in the review) and compared each witness
and mutant with the clause text.

- **14 of 40 need regrading, 35 %** (90 % Wilson interval 24 % to 48 %, about
  50 to 100 of the 208): 11 weaker witnesses, 1 testing another statement,
  2 mutants off-target, and a swap found beside the draw (5.0 `4.8.2-1` and
  `4.8.2-2` carried each other's claim). **Serious: 9 of 40, 22.5 %**
  (13.6 % to 34.9 %).
- **Both random samples together: 23 of 80 faulty** (9 + 14), 29 %.
- **The pattern fixes of the regrade wave did not measurably lower the rate**
  among the claims still unreviewed: the point estimates rose (22.5 % to
  35 %, serious 7.5 % to 22.5 %) and the intervals overlap. They were applied
  to the clause families named, which a random draw seldom hits; most
  remaining faults sit in the session, retained, Will and takeover families.
- Three new patterns: (A) the mutant or the marker on a sibling or
  descriptive rule instead of the MUST; (B) "all subscribers" witnessed on the
  live path only; (C) a symmetric relation tested one way.

**The 14 and the swap: 13 fixed, the swap undone, 5.0 `3.3.1-7` not fixed**
(witness tightened so that the violating broker the review names fails, or
the mutant moved onto the MUST); no tightened witness failed on the
unmodified broker, **no product defect**:

| Claim | Fix |
| - | - |
| 5.0 `3.1.4-3` takeover | After the DISCONNECT 0x8E the old connection must close within 3 s (`takeover-old-connection-closed`), judged before the new CONNACK is read; runtime mutant `takeover-kept-open` (0x8E sent, connection left open) replaces the one on the descriptive 0x8E |
| 3.1.1 `3.1.4-2` takeover | Runtime mutant `legacy-takeover-kept-open` replaces `legacy-takeover-disconnect` (which still closed); the old connection must close within 3 s, judged before the new CONNACK is read (a kept-open predecessor keeps the new CONNECT from completing here) |
| 3.1.1 `3.3.1-5` retained QoS | Also QoS 1 retained under a QoS 2 subscription, replayed at QoS 1 |
| 3.1.1 `4.3.2-2` reused identifier | The reused PUBLISH also with DUP 1 |
| 5.0 `3.3.2-20` Content Type | Live, retained replay and offline queue |
| 3.1.1 `3.3.5-1` overlap | Both subscription orders |
| 5.0 `3.3.1-7` not stored | **Not fixed.** A diff installing the zero-byte message as the retained one makes the store refuse the later SUBSCRIBE (the witness stops at its guard): no clean deviation. The claim keeps the removal diff and its off-target verdict |
| 5.0 `3.10.4-1` exact match | Also a wildcard UNSUBSCRIBE filter against a concrete held filter |
| 5.0 `4.8.2-1` / `4.8.2-2` | The two claims swapped back to the statements they witness |
| 3.1.1 `3.1.2-10` (both claims) | The Will client keeps its session (CleanSession 0); a later Will-less connection of it is lost and no Will may follow |
| 3.1.1 `3.3.2-2` | `#` as well as `+` in the Topic Name |
| 5.0 `3.5.2-3` | Only the success path is reachable: the PUBREC failures this broker writes (0x97, 0x83) need a store at capacity, which no witness produces yet; recorded in `excludes`, not widened |
| 5.0 `3.1.3-2` | The same ClientId resumes (Session Present 1) as well as another not |

**The patterns where they recur.** (A): 3.1.1 `3.3.1-11` shares the
off-target removal diff of 5.0 `3.3.1-7` and stays with it, for the same
reason. (B): 5.0 `3.3.2-4` (Payload Format Indicator 0), `3.3.2-15`
(Response Topic), `3.3.2-16` (Correlation Data), `3.3.2-17` and `3.3.2-18`
(User Properties) are asserted on the live, retained and offline-queue paths;
5.0 `3.3.2-5`/`-6` (Message Expiry) were not changed. (C): 5.0 `3.3.4-2`
(overlap, both orders), 3.1.1 `3.10.4-1` (UNSUBSCRIBE both ways). Pattern (b)
of the regrade wave: a refusing CONNACK 0x8C (unsupported Authentication
Method) under Maximum Packet Size 24 for 5.0 `3.2.2-19`/`-20` (the wire
format now takes string properties); an UNSUBACK 0x11 for `3.11.2-1`/`-2`
(this broker writes no UNSUBACK failure code a client can provoke); PUBACK and
PUBREC (`3.4.2-2/-3`, `3.5.2-2/-3`) still see no failure acknowledgement, for
the reason above.

**Review is now a condition of the grade.** A claim backs a certified row
only if it records, beside a sound verdict, `excludes` (one sentence: "a
broker that ... would fail this") and `reviewed` (`{by, at}`: who compared
the witness with the clause text, and at which commit). `check.py` refuses a
certified row otherwise, and a sound verdict without `excludes`, a malformed
`reviewed`, or a `reviewed` without a verdict whatever the grade (selftest
`test_certified_needs_excludes_and_reviewed`). The author of a witness may
write `excludes`, never `reviewed`. The 85 claims the three independent
reviews judged sound (the risk-biased audit's 28, batch 1's 31, batch 2's 26)
carry both; the 29 claims their author judged sound after a fix (the regrade
wave) carry `excludes` only and fall back to killed-unreviewed, as do the
claims fixed in this wave. Claims: 303; reviewed sound 85, author-sound 29,
weaker 17, off-target 3, different 2, unreviewed 167; `excludes` on 141.

Rows by grade after this wave:

| Version | direct: certified | direct: killed-unreviewed | partial | not reviewed |
| - | -: | -: | -: | -: |
| MQTT 5.0 | 46 | 132 | 10 | 2 |
| MQTT 3.1.1 | 30 | 71 | 11 | 1 |

## 4. Product changes the lot caused

No witness found an MQTT non-conformance of mqttiumd. Two behaviours
changed, each test first:

1. **Will QoS 2 refused with CONNACK 0x9B** (QoS not supported) instead of
   0x83 for an MQTT 5 CONNECT (`212e3f75`, witness
   `connect_wire.rs::a_will_qos_beyond_the_profile_is_refused_then_closed`
   and the claim `will-qos-not-supported` of 5.0 `3.2.2-12`). Will QoS 0 and
   the other profile refusals keep 0x83; MQTT 3.1.1 keeps return code 3.
   A compatibility scenario written for 0x83 was re-fingerprinted.
2. **The secured store's trigger refusal is a certain rejection.** An open
   whose ClientID the secured SQLite data set refuses (`secure_session_insert`,
   `ABORT 'unowned ClientID'`) was answered as an unknown outcome, so the
   connection waited for the CONNECT deadline without CONNACK. The INSERT
   now maps `SQLITE_CONSTRAINT_TRIGGER` to a refusal: the open is rejected
   with certainty and the client reads CONNACK 0x80 (test `a188ba63`, fix
   `db9af2f6`). Not reachable without a mutant, since the runtime's
   ownership check is stronger than the trigger; a failure-mode change, not
   a conformance repair.

The last wave changed no product code.

## 5. Reference comparison against Mosquitto 2.1.4

The witnesses that existed before the last wave were played against the
pinned Mosquitto 2.1.4 built by `tests/compat/build-reference.sh` (the
witnesses added or tightened in the last waves were not, except the QoS 2
witnesses of 5.0 `4.3.3-7` and `4.3.3-5`): the 17 wire witnesses through
`--reference`, and the native witnesses by running their test executables
against Mosquitto behind a shim that stands for the broker binary (outside
the repository; there is no `--reference` path for native witnesses). Of
260 native claims, 207 agreed, 28 were not comparable (store inspection 9,
broker restart or clean-stop check 17, mTLS 2) and 25 disagreed; of the 17
wire witnesses, 14 agreed and 3 disagreed. Each disagreement is classified
in its claim's `reference` field:

- **The witness encodes a broker choice** (20 claims, 17 statements): the
  stimulus or the observed code is one the statement leaves to the server,
  such as the Will QoS 2 refusal stimulus, refusal stimuli the profile
  chooses, the reason code of a malformed packet where the statement names
  none (0x82 here, 0x81 there), a copy per overlapping subscription, or
  shared subscriptions supported.
- **Mosquitto deviates** (nine statements):
  1. 5.0 `3.15.1-1`: AUTH with reserved flags answered 0x82, not as
     malformed;
  2. 5.0 `3.8.3-2`: SUBSCRIBE without a filter answered 0x81, a Protocol
     Error by the statement;
  3. 5.0 `3.10.3-2`: the same for UNSUBSCRIBE;
  4. 5.0 `4.8.2-2`: `$share//t` granted (empty ShareName);
  5. 5.0 `3.14.1-1`: DISCONNECT with reserved flags answered 0x82, not 0x81;
  6. 5.0 `3.14.4-2` (guard): Maximum QoS 3 option answered 0x81, a
     Protocol Error by the statement;
  7. 5.0 `3.2.2-22`: a Keep Alive of 1 s closed 5 to 6 s after the last
     packet, beyond one and a half times;
  8. 5.0 `4.3.3-7`: a sent, unacknowledged PUBLISH dropped at its expiry on
     resume. First seen with the QoS 1 witness the row had; the QoS 2
     witness that now certifies it was played against Mosquitto in the last
     wave and fails at `sent-qos2-publish-not-expired` (nothing before the
     marker: neither the QoS 2 PUBLISH nor the PUBREL of the released
     message is sent again); the deviation is recorded on both claims;
  9. 3.1.1 `3.3.1-9`: RETAIN 1 forwarded to a level-4 client on a level-5
     Retain As Published route.
- **mqttiumd deviates**: none.

The full compatibility bench (137 scenarios) gave 105 same, 15
profile-refused, 7 reference-nonconformant, 10 unspecified, 0 defect; its
selftests (65) pass.

## 6. Rows that are not certified

MQTT 5.0 (12) and MQTT 3.1.1 (13), by reason.

**Deferred to the concurrency lot (lot 14).** Order under a stalled commit,
sharding or takeover: 5.0 `4.6.0-5`, `4.6.0-6`; 3.1.1 `4.6.0-2`, `4.6.0-3`,
`4.6.0-4`, `4.6.0-5`, `4.6.0-6`. The runtime barrier tests stand; a socket
cannot stall one commit while another finishes.

**Beyond the profile's bounds.** 5.0 and 3.1.1 `4.7.3-3`: the 65,535-byte
boundary of a topic; the codec's lower limit refuses before the rule
applies. 3.1.1 `3.1.2-8`: only a QoS 1 Will is accepted, so the statement's
other Will QoS cannot be witnessed.

**Absence by construction.** 5.0 `3.1.2-26` (no Topic Alias sent),
`3.1.2-29` (no Reason String or User Property sent), `4.12.0-6` (no
Authentication Method): every encoder writes a fixed layout; a mutant
would have to add the feature.

**Exact deadline.** 5.0 `3.1.2-22` and 3.1.1 `3.1.2-24` (Keep Alive one and
a half times): the bounds are certified elsewhere in a 1.5 to 2.5 s window;
the exact instant and the "handled as a network failure" half need a
logical clock (lot 14's simulated clock).

**Second guard.** 5.0 and 3.1.1 `4.3.3-1`: the mutant of the identifier
choice is stopped by the owner's identifier index, which closes the
connection; the observation the statement asks for is not reached. A
mutant on both guards would describe two deviations at once.

**One half missing.**
- 5.0 `4.4.0-1`: the resend on resume is certified; "MUST NOT resend at any
  other time" has no in-session resend to mutate.
- 5.0 `3.1.2-24`: certified at the smallest reachable cap; a cap that
  leaves room for a diagnostic is not exercised (the broker sends none).
- 3.1.1 `4.1.0-2`: the deciding code is shared and driven at level 5; no
  level-4 witness.

**Judgement calls.** 3.1.1 `3.2.0-1` (partial): every level-4 witness reads
CONNACK first, but no single decision point exists for a statement-scoped
mutant. 3.1.1 `3.2.2-6` (implemented-untested): which return codes are
"deemed applicable"; the reading is in the row.

**Not reviewed** (no claim yet; each has a reading in its note).
- 5.0 `3.3.1-5` (retained replace): store replacement mutants trip the
  store's cost check (a crash, not the observation).
- 5.0 `4.1.0-1` (no discard while attached): no expiry timer is armed for
  an attached session, and the expiry is refused twice while attached (the
  core's `plan_session_expire` requires no connection and the same
  detachment; the store's guard requires the detachment it recorded). A
  mutant must invent a detachment and lift both guards, which describes
  more than this statement's deviation; close to absence by construction.
- 3.1.1 `4.8.0-2` (a transient error closes): what is transient is the
  server's; a witness through the store's kill-point faults is not written.

## 7. What the lot does not prove

- A witness is one behaviour and a mutant one deviation. A certified row
  shows that this test fails under that deviation, not that every case of
  the statement is tested or that no other deviation survives.
- The sharded writer paths (`delivery_shard.rs`, `--delivery-shards` of 1
  or more) carry no mutant; the witnesses run the default single-owner
  configuration.
- Store variants: the witnesses inspect the SQLite store where they inspect
  one; the volatile store, the log store and group commit are not.
- Diff mutants of the pure crates cost a build each (about 15 to 40 s on
  the Pi 5); the runtime mutants share one build. An optional ADR 0007
  amendment would make the core decision points runtime mutants too.
- The keyword audit of section 3 finds a missing subject, not a wrong
  direction or phase.
- Agreement with Mosquitto certifies nothing, and the reference run of the
  native witnesses used a shim outside the repository.

## 8. What is owed

- **The decision record "Conformance certification".** The register's
  evidence rule, its schema and its guide changed; the mission says this
  needs a record, which is the owner's. Proposed text in the annex below.
- **A review of the killed-unreviewed claims against their clause text**
  (section 3a): 199 direct rows wait for it. The two audits read 83 claims;
  the random one estimates that about a fifth of the rest test a weaker
  requirement, mostly of low severity. The patterns of section 3a lower
  that share; only a reading moves a row to certified.
- The rows of section 6. Within the lot's reach: 5.0 `3.3.1-5`, 3.1.1
  `4.8.0-2` and 3.1.1 `4.1.0-2`, and the second-guard and exact-deadline
  rows if a mutant on both guards is accepted as one deviation.
- The `test-hooks` configuration of the product suites on the lot's head
  (the workspace suite result is in section 9).

## 9. Final run

On the Raspberry Pi 5 (4 cores):

- `run.py --all --verify-mutants` at `c460f517`, after the regrade fixes:
  303 of 305 claims witnessed and killed in 1,018 s (builds 604 s, plays
  392 s); the two others, the second direction of the QoS minimum, had a
  surviving mutant and were withdrawn (section 3a). At `b4f2661a` the two
  claims whose entry changed were played again (`--only`, 33 s); with the
  receipts of both runs, `check.py --check --receipts` accepts the register.
- `check.py --selftest`, `test_gate.py` (21) and the compatibility selftests
  (65): pass.
- `cargo test --workspace --locked --no-fail-fast` at `a2e3b505` (before
  the regrade wave): 106 test binaries, 1,863 passed, 0 failed, 1 ignored.
  The regrade wave changed test files and two mutation points only; the
  gate ran each changed witness.
- `cargo fmt --all --check`, `cargo clippy --workspace --all-targets
  --locked -- -D warnings`, and clippy of `mqttiumd` with `--features
  mutants`, at `b4f2661a`: clean.

After batch 2 of the review (section 3a), at `6bd5635b`:

- `run.py --all --verify-mutants`: 303 of 303 claims witnessed and killed in
  1,080 s (builds 522 s, plays 524 s); `check.py --check --receipts`
  accepts the register at the documentation head. A first run had shown
  five claims not killed at their assertion (the kept-open takeover mutants
  stopped the new CONNECT, the Will republish closed the resumption, the
  zero-byte retained install broke the SUBSCRIBE); the witnesses were
  reordered and the 3.3.1-7 mutant withdrawn before this run.
- `check.py --selftest`, `test_gate.py` (22, with
  `test_certified_needs_excludes_and_reviewed`), compatibility selftests (65):
  pass. Test targets changed (`pending_wire`, `connect_wire`,
  `retained_wire`, `forwarding_wire`, `reviewed_wire`, `strings_will_wire`,
  `acks_wire`): pass; no full workspace run.
- `cargo fmt --all --check`, `cargo clippy --workspace --all-targets
  --locked -- -D warnings`, clippy of `mqttiumd` with `--features mutants`:
  clean.

## Annex: proposed decision record "Conformance certification"

Context. The server register cited tests that may not reach their clause
(regrade of `7d334bd8`: 14 wrong, 88 partial, 71 implemented-untested).
The register needs a rule for what makes a row evidence, and a gate CI can
check.

Decision.

1. Two witness kinds. A wire witness is a TOML file of
   `conformance/witnesses/` in the strict subset of `wire_witness.py`,
   compiled into the compatibility harness's steps; cited `{"wire":
   "<area>/<name>-vN", "assertion": "<name>"}`. A native witness is a Rust
   test whose deciding assertion panics with `conformance-assert: <name>`
   and whose preconditions panic with `conformance-guard: <name>`; cited
   `{"file", "test", "assertion"}`. A test may carry several assertions,
   each the deciding one of a different claim, in an order that lets each
   claim's mutant fail its own assertion first.
2. A claim of `conformance/claims.json` is keyed (version, statement,
   witness, assertion) and names exactly one mutant. A runtime mutant (one
   named deviation at one decision point of the runtime crate, test-only
   feature `mutants`, selected by `MQTTIUMD_MUTANT`, announced when first
   taken, refused without debug assertions) serves one claim. A diff mutant
   (a product-only patch applied in a detached worktree with its own target
   directory; the only kind for the pure crates) may serve the claims of
   one deciding code shared by both protocol versions or by rows of the
   same decision; a field checked by two layers is certified by one diff on
   both, and both checks stay.
3. Kill conditions (all four): the witness passes on the clean checkout
   built without features, and on the mutants build with none selected;
   the mutant builds and is reached; the witness fails at the claim's own
   assertion (native: exactly one test run); the failure is not a timeout,
   a crash (the broker stopping or closing the connection instead of the
   observation), a guard, another assertion or a skipped test. Absence is
   never read from a timeout.
4. The receipt records HEAD, the dirty flag, the git trees of
   `mqttiumd/crates` and `Cargo.lock`, the sha256 of witness, diff mutant,
   claim entry, runner and helpers, build commands, `rustc -Vv`, each
   result and its time. `check.py --receipts` recomputes the certification
   and refuses a missing, failing or stale receipt. Receipts are CI
   artifacts, regenerated on every candidate tree, never committed.
5. Grades. `certification: "certified"` only on a covered direct row whose
   claim citations all have current receipts and were each reviewed against
   the clause text and found sound (the claim's `review` names its source
   and, when it is not an audit, the violating behaviour the witness
   excludes); `"killed-unreviewed"` on such a row when a claim lacks that
   review. A direct row without it is
   pending. A covered partial row may cite claims (held to receipts) and
   names its missing case in its note; a row certified on one half of its
   statement is partial; a claim must witness the statement it is filed
   under (for a QoS 2 statement, a QoS 2 exchange). A wrong citation
   leaves `covered` for `implemented-untested` with the deciding code
   cited, or `open`. A witness that shows a non-conformance makes the row
   `open` until the test-first fix.
6. A compatibility scenario of `tests/compat/` is not citable; agreement
   with Mosquitto certifies nothing (`--reference` results are kept apart).

Consequences. On the Pi 5 a runtime claim costs well under a second to
play and a diff claim a build of about 15 to 40 s; the full ledger takes
about a quarter of an hour. An optional ADR 0007 amendment (a `mutants`
feature in the pure crates) would turn the core and store diffs into
runtime mutants.
