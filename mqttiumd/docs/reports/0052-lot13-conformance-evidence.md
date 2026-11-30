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

## 3a. The full review under the written bar

Earlier reviews read samples of the claims (a risk-biased audit of 43, two
random batches of 40) and an internal pass judged 153 claims sound. That
internal pass was too lenient: a blind calibration of 25 of its "sound"
claims, read cold by the independent reviewer, found 16 weaker. The
independent reviewer then judged **every claim** at `ff3547fe` against its
clause text: 299 claims (the four added since were not in the pass). Its
later chunks had applied an unbounded standard (any conceivable violating
broker); they were re-tagged under the written bar below, which the owner
is adopting.

**The bar for "certified".** (1) the witness sets up the precondition that
makes the clause bite; (2) its assertion observes the effect the clause
obliges, not a proxy (precision: a second packet from the test that can
itself cause the observed closure does not establish that the first packet
caused it — use passive EOF/reset); (3) the mutant deviates at the decision
the clause is about and is killed on that assertion; (4) a parametric or
quantified clause ("any other value", "every", "minimum of", both
directions) is exercised at two or more distinct values of the parameter
the clause names, including a boundary, and on each path the clause names.
NOT required: excluding a broker whose violation depends on a condition the
clause does not mention. It is the definition of certified in
[`conformance/README.md`](../../conformance/README.md) and the text proposed
for the owner's decision record.

**Outcome of the full pass.**

| Verdict under the bar | Claims |
| - | -: |
| certified (meets (1) to (4)) | 138 |
| needs a completion, B (fails only (4)) | 85 |
| needs a correction, A (fails (1), (2) or (3)) | 76 |
| judged | 299 |

Every claim records its outcome (`README.md`, *Certified*): the 138 carry a
sound review, the reviewer's `excludes` and `reviewed` (`independent
review, full pass`, `ff3547fe`); the 161 others carry `needs` (`A` or `B`),
the reviewer's `finding` ("violating broker => fix") and its severity, so
the registry is the work list. Claims an earlier reviewer had judged sound
and this pass tagged A or B lost their certification; the four claims
outside the pass keep their earlier reading in a note and count as
unreviewed. `check.py` counts the claims as certified, needs-A, needs-B,
fixed awaiting review and unreviewed, and refuses a `needs` or `fixed`
beside a sound review.

**What this wave fixed** (branch `lot13/bar`). Twenty-eight claims of
group A (24 of serious severity, 4 unrated), each left killed-unreviewed
with `fixed: {at, excludes}` for the reviewer:

- *The close after a refusal, observed passively* (`f9e74a53`,
  `12416e72`). The CONNECT refusals of `connect_wire.rs` sent a second
  CONNECT to decide whether the connection was closed, a packet that could
  itself cause the close. They now send nothing and require end of stream
  or a reset within 1.5 s. A first cut waited 3 s and the gate showed five
  kept-open mutants surviving: the broker closes every unconnected peer 3 s
  after it connected (its CONNECT deadline), whatever the refusal did, so
  the wait must end before that deadline. The claims: 5.0 `3.1.2-2`, `3.2.2-12` (both claims), `3.1.4-1`, `3.1.3-8`,
  `3.2.2-7`, `4.12.0-1`; 3.1.1 `3.1.2-2`, `3.1.3-8`, `3.1.3-9`, `3.2.2-5`.
  The exact return code and the close are one assertion where the clause
  binds both. The refusal of an unsupported level accepts only nothing,
  CONNACK 0x84, or the 3.1.1 return code 0x01 that a broker serving both
  versions owes a level-6 client under MQTT 3.1.1 `3.1.2-2` (the broker
  sends the latter; the two clauses overlap on a level that is neither);
  the refusal of an authentication method accepts only nothing, 0x8C or
  0x87.
- *Every forbidden flag value, then the close* (`f9e74a53`): 5.0 `3.6.1-1`
  (PUBREL), `3.8.1-1` (SUBSCRIBE), `3.10.1-1` (UNSUBSCRIBE) play the 15
  values other than 0010, `3.15.1-1` (AUTH) the 15 nonzero values; each
  requires the error DISCONNECT (0x81 for AUTH) and then the passive close.
  DISCONNECT with reserved flags, 5.0 and 3.1.1 `3.14.1-1`: the 15 nonzero
  values, DISCONNECT 0x81 then the close at level 5, a close without a
  packet at level 4, and the Will published each time.
- *Acknowledgement after ownership* (`2d4a84ee`), the bar's facility (a):
  5.0 `4.3.2-4` (PUBACK), `4.3.3-8` (PUBREC), 3.1.1 `4.3.3-2` (PUBREC).
  The witness `admission_barrier_wire.rs` holds the admission at the
  existing `test-hooks` barrier `admission.prepared` (rows written, COMMIT
  not called), requires silence while it is held, then the acknowledgement
  of the PUBLISH identifier and the delivery once released. Two new core
  diff mutants send the acknowledgement when the admission is planned
  (`ack-before-ownership-qos1`, `-qos2`). The gate now builds a native
  witness with the product features it declares (`witness.features`,
  `test-hooks` only).

- *What the clause allows, and nothing else* (`c7d5f5f2`): 5.0 `3.1.2-1`
  (a wrong Protocol Name: nothing or CONNACK 0x84, then the close within
  1.5 s), 5.0 `3.1.0-2` (a second CONNECT: only DISCONNECT 0x82 may
  precede the close), 3.1.1 `3.1.2-3` (a malformed level-4 CONNECT closes
  within 1.5 s with no packet; silence until the CONNECT deadline no
  longer passes).
- *Every delivery up to a marker, the old value shown stored first*: 5.0
  `3.3.1-11` (Retain Handling 2), 3.1.1 `3.3.1-10` (cleared by an empty
  retained PUBLISH), 3.1.1 `3.3.1-7` (QoS 0 retained discards the old
  value) at `391ab07a`; 5.0 `3.1.2-14`, 3.1.1 `3.1.2-16` (a Will with Will
  Retain 0 is not retained) at `3c3e32a0`. A later subscriber reads every
  PUBLISH until a marker sent after the live one, so a forbidden replay
  after the live delivery is seen.

No tightened witness failed on the unmodified broker: **no product
defect**. Facility (d), a failure acknowledgement a client can provoke,
exists in the product (a new retained topic beyond the retained inventory
of 4,096 is refused with PUBACK 0x97, `delivery_shards.rs`) but no witness
uses it yet; (b), a logical clock for expiry claims, and (c), live traffic
during a subscription replacement, are not built.

**Wave 2: the reviewer's reading of the 28, and the rework.** The
independent reviewer read the 28 fixed claims under the bar at
`4f7f3f8e`: 8 certified (`reviewed`: independent review, wave 1), 20
refused. Most of the 20 had one structural defect: the broker closes any
peer that has not completed CONNECT 3 s after it connected, and a witness
that waited 1.5 s *after reading the refusal* could not tell a
refusal-driven close from that watchdog (a broker answering late and never
closing passed). Rework (`90def523`):

- *One absolute budget.* `connect_wire.rs` reads the refusal and the close
  against one deadline, 1.5 s after the moment before the TCP connect; its
  read helper retries an interrupted read and never maps a timed-out one to
  a close (the helper has a test of its own). Every refusal, malformed
  CONNECT and refused-input witness of the file uses it: 16 of the 20
  through the shared helper. No refusal path of the broker relied on the
  watchdog: every tightened witness passes on the unmodified broker.
- *The reason the clause names.* A wrong-flags PUBREL, SUBSCRIBE or
  UNSUBSCRIBE may be answered only by DISCONNECT 0x81 (no longer any
  reason of 0x80 or more, such as Not Authorized); an AUTH with wrong flags
  must get 0x81 while a well-formed unsolicited AUTH gets 0x82, so the
  malformed header decides, not the authentication state.
- *More values.* 3.1.1 levels 3 and 6; return codes 0x01 and 0x02 for
  3.1.1 `3.2.2-5`; MQTT 5 refusals 0x83, 0x85, 0x8C and 0x9B for
  `3.2.2-7` (no CONNACK 0x80 is provokable here).
- *5.0 `3.1.2-2`, a level-6 CONNECT.* It falls under MQTT 5 `3.1.2-2`
  (MAY CONNACK 0x84, MUST close) and MQTT 3.1.1 `3.1.2-2` (MUST answer
  return code 0x01 and disconnect a level the server does not support). A
  broker serving both is bound by both; the 3.1.1 answer satisfies both
  texts, 0x84 only the MQTT 5 one. The broker sends `20 02 00 01`; the
  witness accepts that, 0x84 or nothing, and asserts the close within the
  budget. The reading is recorded in the claim (`reading`) for the
  reviewer, who held the opposite view.
- *Ownership against the commit* (5.0 `4.3.2-4`, `4.3.3-8`, 3.1.1
  `4.3.3-2`). The admission is held at `admission.prepared` and again at
  `admission.committed` (COMMIT returned, the store's answer not yet given
  to the broker), the same operation at both: nothing may be acknowledged
  before then. The 3.1.1 witness adds a duplicate PUBLISH before PUBREL (a
  PUBREC again, no second delivery), PUBREL answered by PUBCOMP, and the
  identifier reused for a new owned message.

The intermittent 3.1.2-10 witnesses: under their mutant the broker
publishes the kept Will again and again; the flooded subscriber sometimes
waited more than 5 s on a marker behind those copies and stopped at a read
guard. The first Will read after the publication decides, so the reading
now stops there (`77660143`).

New group-A fixes of wave 2, awaiting review: 5.0 `3.8.4-5`, 3.1.1
`3.8.4-4`, `3.8.4-5` (every filter of the SUBSCRIBE then delivers a QoS 2
publication at its grant); 3.1.1 and 5.0 `3.14.4-3` (the Will client keeps
its session and is lost again after resuming without a Will); 5.0
`3.1.2-7` (two clients' Wills, one per loss); 3.1.1 `3.1.2-12` (watched on
every topic) at `c5c98a6d`; 5.0 `3.1.2-8` (no Will while connected), 5.0
`3.1.2-10` both claims (surviving session resumed and lost), 3.1.1
`3.1.2-1` (MQIsdp, mqtt, MQTTx) at `7c43fd2d`. Facility (d) is built
(`refused_by_full_retained_inventory`: the retained inventory filled, then
a new retained topic refused with Quota exceeded; half a second on the
volatile store) and used by 5.0 `3.4.2-1` (a refusing PUBACK checked as
well). Facilities (b) and (c) are not built.

**Wave 3: the reviewer's second reading, and the deadline carried through
every read.** At `616f0aef` the reviewer certified 11 of the 32 fixed
claims (`reviewed`: independent review, wave 2) and refused 21 (19 A,
2 B). The refusals were again mostly one helper defect: after the refusal
was read, the helper restored a 5 s timeout, so one further byte before
1.5 s and the CONNECT watchdog's close at 3 s counted as a timely close,
and a partial frame was taken for a close. Rework (`fbcb0ad6`):

- *One `Deadline`, every read.* `connect_wire.rs` creates it before the
  TCP connect and passes it to every byte read of a refused exchange; no
  read sets a timeout of its own. A frame begun and not completed is
  `Truncated`, never a close; after the complete refusal, the next read
  must be raw end of stream or a reset under the same deadline. A
  scripted-peer test of the helper covers clean EOF, refusal then EOF,
  refusal then a byte and a late EOF, refusal then a late EOF, a partial
  frame then EOF, a partial frame then a late EOF, and silence. All 44
  claims of `connect_wire.rs` were gated again: killed at their assertion.
  No refusal path of the broker relies on the watchdog.
- *5.0 `3.1.2-2`, by the coordinator's arbitration:* the claim certifies
  the closure only. The witness sends a valid MQTT 5 CONNECT with only its
  level changed to 6 and the same level in the 3.1.1 layout; it accepts no
  answer, a complete CONNACK 0x84, or the complete 3.1.1 CONNACK 0x01 (this
  broker's answer, recorded as a broker choice in `reference`), then
  requires the raw close. 3.1.1 `3.1.2-1` pins the profile's answer to a
  wrong protocol name: no packet, a bare close.
- *Wills observed in the store* (`55694bdd`): the witnesses read the
  running broker's SQLite store; the Will intent is held while connected,
  absent from the surviving session after DISCONNECT and after its
  publication (5.0 `3.14.4-3`, `3.1.2-10` both claims; 3.1.1 `3.14.4-3`,
  `3.1.2-10` published), never stored for a connection without a Will
  (3.1.1 `3.1.2-12`, which a `$` topic would hide from `#`). 3.1.1
  `3.8.4-5` adds a refused shared subscription (0x80) between granted
  filters. 5.0 `3.1.2-8` is scoped to the profile's only Will case (Will
  Delay 0; others are refused), recorded in its `reading`.
- *Facility (c)* (`50920eac`): a publisher thread sends 200 numbered QoS 1
  publications while the subscriber repeats its identical SUBSCRIBE; every
  number must arrive once and in order. Used by 3.1.1 `3.8.4-3` and 5.0
  `3.8.4-4`. Facility (b) is not built. The connected-peer closure helpers
  of `packet_rules_wire.rs` and `strings_will_wire.rs` still read a frame
  with their own timeout (no watchdog applies to a connected peer there).

**Wave 4, the last rework of these claims in this lot.** At `46aed480` the
reviewer certified 3 and refused 21. At `7b188297`:

- *Late is not closed.* The lowest read of `connect_wire.rs` takes the
  clock after every read returns; a byte, end of stream or a reset seen
  once the deadline has passed is `Late`, a failure distinct from a close
  (the thread may have been descheduled between computing the timeout and
  reading). Past the deadline a read only looks at what is already there.
  The helper test adds three scripted cases: end of stream read after the
  deadline, a refusal's close read after it, a frame read after it. The
  fourteen refusal claims record it. The named 0x80 boundary of 5.0
  `3.2.2-7` is not added: this broker writes CONNACK 0x80 only when the
  store rejects a session open for a reason other than capacity, which no
  client can provoke without a fault.
- *Replacement overlap by construction* (3.1.1 `3.8.4-3`, 5.0 `3.8.4-4`):
  the identical SUBSCRIBE is held at the test barrier
  `subscription.prepared`; numbered publications are written while it is
  held, then it is released; every number must arrive once, in order. The
  witnesses are built with `test-hooks`.
- *Wills:* 5.0 `3.1.2-10` (normal DISCONNECT) is killed by a new store
  diff mutant that keeps the Will without publishing it, so the store check
  decides; 5.0 and 3.1.1 `3.1.2-10` (published) require exactly one Will
  publication and an empty store after it; 3.1.1 `3.1.2-12` checks the
  store at the loss as well.
- *3.1.1 `3.8.4-5`:* the refused filter is one the profile cannot store
  (1,100 bytes, 0x80 at level 4; `$share/g/s` is an ordinary 3.1.1 filter
  under record 0049), and the store holds no route for it.

Claims by review status after this wave:

| Version | certified | needs-A | needs-B | fixed, awaiting review | unreviewed |
| - | -: | -: | -: | -: | -: |
| MQTT 5.0 | 95 | 26 | 59 | 11 | 2 |
| MQTT 3.1.1 | 65 | 8 | 25 | 10 | 2 |

Rows by grade (a row is certified only when every claim it cites is):

| Version | direct: certified | direct: killed-unreviewed | partial | not reviewed |
| - | -: | -: | -: | -: |
| MQTT 5.0 | 89 | 89 | 10 | 2 |
| MQTT 3.1.1 | 59 | 42 | 11 | 1 |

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
- **The work list of the full review** (section 3a): 34 claims need a
  correction (A) and 84 a completion (B), each with the reviewer's finding
  in `claims.json`; the 21 fixed and awaiting review and the four outside the pass
  wait for an independent reading. Facility still to build: a logical
  clock (b).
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

After the full review under the bar (section 3a), branch `lot13/bar` at
`3b1107e8` (the last commits change documentation only):

- `run.py --all --verify-mutants`: 301 of 303 claims witnessed and killed in
  1,196 s (builds 716 s, plays 440 s). The two others, 5.0 and 3.1.1
  `3.1.2-10` (published Will removed), had their diff mutant stop at a
  guard (no packet within 5 s) in that run; played again with `--only`
  (299 s for the four claims of the statement) all four were killed at
  their assertion. A timing-sensitive guard of that witness, not a change
  of this wave (no product file changed). With the receipts of both runs,
  `check.py --check --receipts` accepts the register.
- Before it, the gate of the twenty first fixes showed five kept-open
  refusal mutants surviving a 3 s passive wait (the CONNECT deadline closes
  the peer at 3 s); with 1.5 s, 20 of 20 were killed.
- `check.py --selftest`, `test_gate.py` (24): pass. Test targets changed
  (`connect_wire`, `packet_rules_wire`, `strings_will_wire`,
  `retained_wire`, and `admission_barrier_wire` with `--features
  test-hooks`): pass; no full workspace run.
- `cargo fmt --all --check`, `cargo clippy --workspace --all-targets
  --locked -- -D warnings`, clippy of `mqttiumd` with `--features mutants`
  and with `--features test-hooks`: clean.

Wave 2 of the bar, branch `lot13/bar` at `d98452a0` (later commits change
documentation only):

- `run.py --all --verify-mutants`: 303 of 303 claims witnessed and killed
  in 1,020 s (builds 593 s, plays 390 s); `check.py --check --receipts`
  accepts the register. A first full run had three mutants stop at a guard
  (a split SUBACK read where a delivery was expected; a PUBACK of a
  reserved reason stopping the filling of the retained inventory); the
  witnesses now judge their assertion first.
- `check.py --selftest`, `test_gate.py` (24): pass. Test targets changed
  (`connect_wire`, `packet_rules_wire`, `pending_wire`,
  `strings_will_wire`, `reviewed_wire`, and `admission_barrier_wire` with
  `--features test-hooks`): pass; no full workspace run.
- `cargo fmt --all --check`, `cargo clippy --workspace --all-targets
  --locked -- -D warnings`, clippy of `mqttiumd` with `--features mutants`
  and with `--features test-hooks`: clean.

Wave 3 of the bar, at `cc45548f`: `run.py --all --verify-mutants` 303 of 303
claims witnessed and killed in 1,222 s (builds 786 s, plays 399 s);
`check.py --check --receipts` accepts the register; `check.py
--selftest`, `test_gate.py` (24) pass; test targets changed
(`connect_wire`, `strings_will_wire`, `reviewed_wire`, `retained_wire`)
pass; `cargo fmt --all --check`, clippy of the workspace and of `mqttiumd`
with `--features mutants` and with `--features test-hooks`: clean.

Wave 4, at `f4415ff8`: `run.py --all --verify-mutants` 303 of 303 claims
witnessed and killed in 1,069 s (builds 632 s, plays 397 s); `check.py
--check --receipts` accepts the register. A first full run had two
mutants stop before their assertion (the normal-DISCONNECT store mutant
makes the store unreadable, now counted as no proof of removal; the
dropped-code SUBACK mutant, now judged before the delivery phase).
`check.py --selftest`, `test_gate.py` (24), the changed test targets (with
`test-hooks` for `retained_wire`), `cargo fmt --all --check` and clippy
(plain, `mutants`, `test-hooks`): pass.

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
   claim citations all have current receipts and were each reviewed by an
   independent reader against the clause text and found to meet the bar of
   section 3a (the claim records the violating behaviour the witness
   excludes, who reviewed it and at which commit, and nothing left to do); `"killed-unreviewed"` on such a row when a claim lacks that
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
