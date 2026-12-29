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
