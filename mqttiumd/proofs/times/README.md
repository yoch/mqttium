# Connection timing and publication size

Run `python3 proofs/prove.py times` in mqttiumd. The manifest names one
production edit per harness and the assertion it must break. No stubs.

## Shown

- T1–T3. Every u16 Keep Alive gives 1500 ms per second or is disabled at
  zero. The harness supplies the zero guard, read at the runtime call site.
  For all u64 elapsed nanoseconds the strict threshold first holds
  one nanosecond later. Separately, for every normalized Duration, the
  production offset is exact for strict and inclusive checks, including
  carry and exhaustion. These are the two sides of the runtime's conversion
  from milliseconds to Duration.
- T4–T5. For every ordered pair of Durations the cell number never falls.
  For representable tenths, equal cells have the same whole second and
  differ by less than 100 ms. This covers over 58 billion years, through
  u64::MAX / 10 seconds plus 599999999 ns. In that last second the
  saturating u64 index aliases tenths six through nine with the fifth.
- T6–T8 and T12–T14. One step over arbitrary u64 readings and deferral
  fields. A changed basis samples anew. The inclusive five seconds of
  grace run from that first reading. A 20 ms step stops at the grace
  boundary while inside, with no retreat of the same basis's recheck.
  Additions clamp. Only a matching ordinary deferral can postpone a
  deadline. A transport query uses its own recheck and is stale when the
  basis changes or unread data disappears. A non-query recheck at u64::MAX
  also sets the query sentinel. The harness witnesses that collision.
- T9–T11 and T15. For all 64-bit usize lengths and both switches, the core
  and MQTT 5 encoder agree on size or arithmetic overflow, checked against
  a wider field sum for inputs through 268435455 each. The independent digit count agrees with the actual
  variable-byte writer for 0 through 268435455 (five unwind iterations).
  The largest legal Remaining Length gives 268435460 bytes total. Above
  the MQTT range the arithmetic caps digit counts at four.
- T16–T17. For every Duration and all combinations of arriving, taken and
  takeover begun, no CONNECT judgment is armed while arriving. Otherwise
  a taken takeover gets two seconds once, saturating at Duration::MAX.
  Every other ready case uses the original budget. The first eligible
  offset is one ns past the selected span or absent on exhaustion.

## Read, not proved

Peer::connect_at supplies the original budget on every call. The adapter
passes a strict check, adds the offset with Instant::checked_add
and tests now >= at. A peer ending input suppresses the check. A stale
query triggers cancellation and a fresh check. Scheduler gaps and unread
input can delay judgment. Kani establishes eligibility, not when a socket
closes, that the deadline index wakes, or that the latest packet was seen.

The encoder checks its local cap separately. Header flags, topic length,
identifier, expiry field and the payload segments were inspected. Kani
does not allocate a maximum packet or verify property serialization.
MQTT 3.1.1 has no property section and is outside the equality claim.

## Assumed

The adapter supplies monotone representable instants since startup,
exact millisecond conversion and an accurate packet basis. Clock offsets
stay below the reserved u64 maximum. A current query starts at or after
its original deadline. The MQTT 5 inputs describe the same validated
destination fields, with property lengths excluding the separate expiry.

## Scalar results

These one-step properties use the same production sources without stubs.

- S1–S2, S22. For every u64 complete-second age and u32 interval,
  the wire remainder is the positive part of interval minus age.
  It therefore cannot increase with age. The deadline is the sum clamped
  to u64 for every observation. The adapter in `state` computes age by
  saturating subtraction and division by a billion. That composition is
  read and checked at regression, the last nanosecond and expiry. At the
  saturated deadline a message can still be fresh. A zero interval expires
  even before its observation. Use state to decide expiry.
- S3–S6. Every wire policy round trips, including zero and infinity.
  For all u64 clocks and optional deadlines with finite intervals of
  1–255 or 4294967294 seconds, deadlines add the interval in nanoseconds or refuse overflow. A detached
  row must have the right shape and a finite deadline at least the interval.
  The operation is fixed because validation never reads it. Invalid finite
  encodings of zero and infinity are checked separately. The full product
  of intervals and clocks timed out. By inspection, all intermediate
  intervals scale exactly (4294967294 × 1000000000 < 2^64), checked
  addition is increasing until refusal, and the same zero-origin value is
  the lower bound in valid_for.
- S7–S13 and S15. Every u64 exchange generation advances exactly once
  or exhausts at the low 32-bit maximum. OperationSeq and OperationId round
  trip over all components, one instance per byte macro. Components are
  big endian. Scalar byte order preserves numeric order, hence concatenating fixed-width
  components preserves tuple order. Wrong lengths are checked at 0–33
  bytes with zero-filled input on one expansion of each macro. The length
  guard precedes any byte access. Both u16 packet IDs exclude zero.
- S14 and S19–S20. The spelling check covers arbitrary byte strings of
  length 0–21. The inductive step covers every u64 prefix and decimal
  digit, with exact u128 reference and refusal above u64::MAX. Starting
  at zero, a refused prefix cannot regain range. The assembled parser is
  checked at the maximum and its successor. The traversal in order, the
  str-to-bytes conversion and standard decimal formatting are read or
  assumed, outside the universal step proof.

Unwinds are 10 for IDs, 23 for syntax and 22 for the assembled parser.
See `../credits/PROOF.md` for the independent reservation proof.
