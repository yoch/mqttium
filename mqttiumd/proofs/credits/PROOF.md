# The proof of `release_if_current`

`mqttiumd_core::credits::release_if_current`, in
`crates/mqttiumd-core/src/credits.rs`, gives the credits of a lease back to
its account. The product calls it at one site, `LeaseTable::release`; a unit
test counts it. The proof crate depends on `mqttiumd-core` by path and calls
the production function, with Kani; there is no copy. Requirements DEM-021,
V3-019, ARC-027, RES-001; record 0010 holds the decisions on the interface.

```bash
python3 proofs/prove.py credits                          # from mqttiumd/
cd proofs && cargo test --locked -p mqttiumd-proof-credits   # no allocation
```

The first command verifies the thirteen harnesses with all their witnesses,
then applies each of the thirteen mutants of `proof.toml` to a copy of the
sources: each must make the checks it aims at fail. CI runs both in the job
`pilot proof`, on the sources of the revision it checks.

## Properties

Every row of the DEM-021 table has a harness of its own, and harness `p1`
states the whole table with no assumption. `Pna` names an assertion, `Wna`
a witness of non-vacuity (a cover property).

| DEM-021 condition | Required result | Harness | Checks |
| - | - | - | - |
| Stale key | No mutation | `p2_stale_key_mutates_nothing` | P2b nothing changes; P2a the result is `Stale` |
| Repeated release of a released lease | No second subtraction | `p3_repeated_release_subtracts_once` | P3a a second call changes nothing; P3c the lease is not held; P3b the result is `AlreadyReleased` |
| Wrong account | Explicit error, no change | `p4_wrong_account_is_refused_whole` | P4b nothing changes; P4a the result is `WrongAccount` |
| Cost above a usage | Explicit error, neither dimension changed | `p5_cost_above_usage_changes_neither_dimension` | P5b bytes unchanged; P5c slots unchanged; P5d still held; P5e nothing changes; P5a the result is `CostExceedsUsage` |
| Current key and coherent account | Exact subtraction of bytes and slots, then `Released` | `p6_current_key_releases_exactly` | P6b bytes reduced exactly; P6c slots reduced exactly; P6d released; P6e limits, identities and cost unchanged; P6f still coherent; P6a the result is `Released` |
| Old key after the slot was reused | The new reservation unchanged | `p7_old_key_leaves_the_reused_slot` | P7a the first lease is released; P7c the new reservation and its account are unchanged; P7d it is still held; P7b the result is `Stale` |
| The whole table, no assumption | Each outcome and final state, and no other outcome | `p1_total_specification` | P1a to P1l |
| Incoherent account, refusal | No mutation | `p8_incoherent_account_refusal_mutates_nothing` | P8a |
| Incoherent account, release | Exact, by the right key only | `p9_incoherent_account_release_is_exact` | P9a, P9b, P9c |
| Coherent account | `used <= limit` preserved by every outcome | `p10_coherence_is_preserved` | P10a |
| Reserve then release | The account as it was | `p11_reserve_then_release_restores_the_account` | P11a, P11b |
| The precondition, broken on purpose | What the function then does | `p12_a_second_record_of_a_held_lease_is_released_too` | P12a, P12b; see "Preconditions and assumptions" |
| Any account and cost | Exact reservation or atomic refusal, bytes first | `p13_reservation` | P13a–e cover identity, limits, both charges, lease and refusal |

A failed assertion ends its path, as a panic does: a later assertion is
examined only where the earlier ones hold. So each harness asserts the
state first and the returned value last. With the returned value first, a mutation
of the state would be reported as a wrong return value only.

The tool also checks, in the production body and in everything it calls,
its default properties (arithmetic overflow, invalid values, panics). None
fails.

## Preconditions and assumptions

The function has one precondition, and the harnesses cannot establish
it: **each held lease has one record.** An account counts usage and does
not know its leases, so the function cannot tell a second record of a
held lease from the first. `LeaseRecord` is not `Clone`, but `from_parts`
and the getters can rebuild a record. The product does not call
`from_parts`: a held record comes from `Account::reserve`, both in
`LeaseTable::reserve` and in `LeaseTable::restore`, which recovery uses
once per durable row (record 0010). Only this proof crate calls
`from_parts`.

Harness `p12` builds the state the precondition forbids, a second record
of the same held lease, and shows what follows: each release is exact on
its own, both succeed while the usage covers the cost twice (W12a), and
the cost of one lease then has left the account twice (P12b). The usage
is undercounted and the account will admit more than its limit. `p3`
does not cover this: it repeats the release on the same record. The
lease table owes the guarantee that each record exists once.

Nothing else is required of the arguments: `p1`, `p3` and `p11` assume
nothing about the lease, the account or the key.

| Harness | `kani::assume` | Why it does not hide an error path |
| - | - | - |
| `p1` | None | |
| `p2` | The key differs from the lease's key | The row is about stale keys. W2a to W2c show each component differing alone; W2e shows a key that only its generation keeps from a real subtraction |
| `p3` | None | |
| `p4` | The account presented is not the lease's | W4a: that account could have paid; W4b: the lease was already released |
| `p5` | Right account, held lease, at least one cost above its usage | W5a to W5c: each dimension short alone, and both; W5d, W5e: one unit short at both ends of the range |
| `p6` | Coherent account, right account, held lease, both costs within the usage | W6a: both costs `u64::MAX`; W6b: zero cost; W6c: full account; W6d: every identity at its largest; W6e: something stays in use |
| `p7` | The new generation differs from the old one; both `reserve` calls succeed | W7b: the next generation; W7c: a generation that went backwards |
| `p8`, `p9` | The account is incoherent (`used > limit` in a dimension) | W8a to W8d: every refusal is reached; W9a, W9b: a release leaves the account incoherent, or makes it coherent; W9c, W9d: each dimension over its limit alone |
| `p10` | The account is coherent | W10a: a release; W10b: a refusal |
| `p11` | `reserve` succeeds | W11a: a cost in both dimensions |
| `p12` | None; the second record copies the first | W12a: both releases succeed; W12b: the second is refused only when the usage no longer covers the cost |
| `p13` | None | W13a–d cover exact fits, both sums overflowing, only slots overflowing and finite refusal |

## Bounds

Every field is symbolic over its whole type: all of `u64` for the three
identities of the key, the account identity, both costs, both usages and
both limits; all of `u32` for the slot; both lease states. There is no
loop and no recursion, so no unwinding bound. No value is restricted to a
small range.

## Functions assumed or excluded

None. No stub, no function contract, no `kani::assume` inside production
code. The body is analysed with everything it calls: the derived
comparison of `LeaseKey` and `checked_sub` of the contract crate.

The states are built with the public `from_parts` constructors, which
check nothing. Without them the proof crate could not state an incoherent
account, or a held lease that its account never counted: the
encapsulation of the types would have excluded those states from the
proof. The product does not use them; recovery goes through
`Account::reserve`.

What the result rests on, and is not proved here:

- Kani and CBMC, and the compiler Kani brings. The product is built by
  another compiler (`rust-toolchain.toml`); the unit tests run under that
  one, the proof under Kani's. The two checks complete each other; neither
  shows that the two compilers agree.
- The harness reads the state through the public getters.
- "Does not allocate" is a test, not a Kani property:
  `tests/no_allocation.rs` installs a counting global allocator, calls
  the function once per outcome and `reserve` once per outcome, and
  requires zero allocations; a control shows the counter sees one. It
  runs under the product toolchain, in the test profile, on the calls it
  makes. The proof shows these are all the outcomes; it does not show
  that no input allocates.
- That test is the only file of `proofs/` that uses `unsafe`: a global
  allocator cannot be written without it. The proof workspace denies it,
  and the product crates forbid it.
- "Does no IO" has no check of its own. The crate is `no_std` and the
  boundary test of the product refuses what could reach a file or a
  socket (ADR 0007).
- `Account::reserve` is exercised by `p7` and `p11` only. It is not the
  function of the pilot proof.
- The moment of the call. This proof protects the calculation and its
  guards. MU-05 and the integration traces still have to catch a release
  that comes too early.

## The order of the guards

The function examines four conditions in a fixed order. The order is a
decision; each rank has a case that another order would break.

| Rank | Guard | Why here | What another order breaks |
| - | - | - | - |
| 1 | The key is not the key of the record: `Stale` | A key says which reservation the caller means. Until it matches, nothing the record or the account holds concerns the caller | After a slot is reused, an old key may name another account than the new reservation. With the account examined first, that late release would be `WrongAccount`, a fault, where it is a release that came late. Mutant `account-checked-before-the-key`, check P2a, witness W2c |
| 2 | The account is not the lease's: `WrongAccount` | The key is current, so the caller means this lease, and presented an account it is not charged to. That is a fault of the caller whatever the state of the lease | With the state examined first, a released lease presented with a wrong account would answer `AlreadyReleased`, and the fault would go unseen. Unit test `a_wrong_account_is_reported_for_a_released_lease_too`, check P4a with witness W4b |
| 3 | The lease is released: `AlreadyReleased` | Before any arithmetic: a released lease owes nothing, so its cost is never compared with a usage | With the subtractions examined first, a repeated release from an account that no longer holds the cost would answer `CostExceedsUsage`, a fault, for a harmless repetition; with the guard dropped, the cost is subtracted twice. Mutant `release-repeated`, checks P3a and P3b |
| 4 | Both subtractions, then the writes | Both differences are computed and checked before either usage or the state is written | Any write placed before the last check is a partial mutation on a refusal. Mutants `bytes-subtracted-before-slots-checked` and `state-written-before-checks`, checks P5b and P5d |

Bytes are examined before slots. When both exceed their usage the error
names the bytes; nothing depends on which is named, and nothing is
written in either case.

An account whose usage exceeds a limit is not refused. A release only
lowers a usage, so refusing it would keep an incoherent account
incoherent for longer; the release is exact or refused whole (`p8`,
`p9`).

## Verus

A trial with Verus also verified the function and refuted two of the mutants,
but it needs a dependency and attributes in both pure crates, which record
0007 does not allow. Kani needs neither.
