# Connection timing and publication size

Run `python3 proofs/prove.py times` in mqttiumd. The manifest names one
production edit per harness and the assertion it must break. No stubs.

## Shown

- T1–T3. Every u16 Keep Alive gives 1500 ms per second or is disabled at
  zero. For all u64 elapsed nanoseconds the strict threshold first holds
  one nanosecond later. Separately, for every normalized Duration, the
  production offset is exact for strict and inclusive checks, including
  carry and exhaustion. These are the two sides of the runtime's conversion
  from milliseconds to Duration.
- T4–T5. For every ordered pair of Durations the cell number never falls.
  Equal cells have the same whole second and differ by less than 100 ms.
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

## Read, not proved

The adapter passes a strict check, adds the offset with Instant::checked_add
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
