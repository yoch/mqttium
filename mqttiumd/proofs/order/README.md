# Answer order and operation identity

Run `python3 proofs/prove.py order` in mqttiumd. No stubs. Each planted
change in proof.toml must break the named assertion.

## Shown

- O1, O3. One to three rows, every candidate index, arbitrary u64
  generations and reception orders, optional origins and current connection.
  The production shortcuts and comparison give exactly the full scan,
  including a repeated answer at a new order on an answered row. Covers
  include a singleton, zero outstanding, a detached session, an older
  connection and both kinds of blocked answer.
- O2. Replacing any one row's position with a planned position or removing
  it gives the same decision as scanning the other rows and the replacement
  separately. Covers include another blocker and a singleton override.

## Read, not proved

The owner supplies the session index and maps AdmissionPending and
AnswerHeld to unanswered. A planned position has already been projected
onto the current generation. Without an override the candidate belongs
to the session at its own place or has already been answered. For longer
lists the same existential comparison visits rows until a match.

## Assumed

Indices are distinct and refer to live slots. The global unanswered
count includes at least the unanswered rows of this session. No proof
here of index maintenance, scheduling or eventual transmission.

## Resolution retention

**Shown.** O4 checks lookup for arbitrary persist and query IDs (all
three u64 components), with no resolutions or arbitrary contents and
presence mask. Only the persist ID and marked entries in its epoch and
owner match. O5–O6 check a single production update from either state,
including the first allocation. For every u64 count the next rank
saturates, its parity selects one recent word, and only powers of two
also replace the landmark at the exponent modulo four. Other words and
bits survive. A foreign epoch or owner changes nothing. Covers include
an inactive match, both arrays, both scope failures, rank 3, reuse at
16 and saturation.

**Read, not proved.** Starting empty and repeating that step retains
the last two resolutions and the last four power-of-two landmarks while
ranks advance. Rank 3 can already be absent at rank 5. No progress
claim about late replies follows from this lookup.

**Assumed.** The owner issues unique effects and associates each update
with its operation. The Kani-only probe packs and unpacks private fields.
Allocation succeeds. At saturation another update reuses the same rank.
