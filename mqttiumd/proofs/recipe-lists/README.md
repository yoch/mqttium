# Stored commands: the table of the kinds, and the lists (`mqttiumd-contract`)

The broker writes a command as a recipe and reads it back at a start. A recipe
is `MQDR`, a format of 2 bytes, a kind of 1 byte, then the body of the kind.
All integers are big-endian. `recipe` proves the header.

| Kind | What | Fixed part, in bytes | Parts of a variable length | Proved in |
|---|---|---|---|---|
| 1 | a message admitted | head 132, payload and costs 72 | topic, list of targets of 22 | `recipe-fields`, `recipe-lists`: every part |
| 2 | end of an incoming exchange | 50 | none | `recipe`: whole |
| 3 | change of subscriptions, first form | head 56, count 1 | 1 to 8 filters: flag 1, text | `recipe-subscriptions`: every part |
| 4 | claim of a delivery | 86 | none | `recipe`: whole |
| 5, 19 | end of a delivery, PUBREL to come | 118 | none | `recipe`: whole |
| 6 | delivery at QoS 0 | 84 | none | `recipe`: whole |
| 7 | change of subscriptions | head 56, count 1 | 1 to 8 filters: grant 1, text | `recipe-subscriptions`: every part |
| 8 | opening, end, expiry of a session | operation 32, action 1 | see `recipe-session` | `recipe-session`, `recipe-openings` |
| 9 | kind 7 with options | as 7 | grant 1, options 1, text | `recipe-subscriptions`: every part |
| 10 | a retained message admitted | mask 2 | length 4 and a recipe of the kind 1 | the inner recipe as kind 1; the rest read, tested |
| 11 | a retained message at QoS 0 | head 136, payload and costs 72, count 1, mask 2 | topic, targets as in 1 | parts in `recipe-publications`, `recipe-fields`, `recipe-lists` |
| 12, 14, 15 | none: refused | | | `recipe` (header), tested |
| 13 | a message with an expiry | expiry 12 | length 4 and a recipe | `recipe-publications` |
| 16 | a delivery that expires | 138 | none | `recipe-publications`: whole but the check of the time |
| 17, 18 | the message of a Will; 18 with a mask of 2 | head 112, payload and costs 72, count 1 | topic, targets as in 1 | parts, as 11 |
| 20, 21, 22 | 10, 11 and 17 for 17 to 1,024 targets | count 2 (21, 22) | mask: length 2, one bit for each target | the mask in `recipe-publications`, the rest as 10, 11, 17 |
| 23 | a message with its properties | none | length 4 and properties, length 4 and a recipe | `recipe-lists` (the two parts), `recipe-fields` (the properties) |
| 24 | kind 1 and one claim | as 1, claim 4 | as 1 | every part, as 1 |
| 25 | kind 1 and claims | as 1 | as 1, count 2 and claims of 4 | every part, as 1 |
| 26 | kind 1 for 1,025 targets or more | as 1 | topic, count 4 and targets of 17 | head, topic, payload; a target; the list read, tested |
| 27 | kind 11 for as many | as 11 without count or mask | as 26 | as 26 |
| 28 | kind 17 for as many | as 17 without count, RETAIN 1 | as 26 | as 26 |
| 29 | a page of a replay | 99 | none | `recipe-publications`: whole but the check of its bounds |
| 30 | a publication and its claims | none | claims as in 25, length 4 and a recipe | `recipe-lists` |
| 31 | a publication and the identifiers of its receivers | none | count 4 and, for each, place 4, length 2 and identifiers; length 4 and a recipe | an identifier and the inner recipe in `recipe-subscriptions`; the list read, tested |
| 32 | kind 9 with an identifier | as 7 | grant 1, options 1, identifier 4, text | `recipe-subscriptions`: every part |

## How a kind is made of its parts

The encoder of a kind calls the encoder of each of its parts in turn; its
decoder calls their decoders in the same order, then refuses what is left. For
each part two things are proved of the functions of the product:

1. over arbitrary bytes its decoder does not panic, and what it accepts is the
   very bytes that its encoder writes for the value, followed by what it leaves;
2. what its encoder writes for a value, its decoder gives back.

They hold of a sequence of parts as they hold of each. With the refusal of what
is left (`Reader::end`), one byte less or more is refused: a shorter or a longer
body that is accepted would be written again to other bytes than its own. That
the two sides of a kind name the same parts in the same order is read, and
tested by `mqttiumd-contract` for every kind; the solver could not do it within
its limits: the bodies of `AdmitPublication` and of `ChangeSubscriptions` with
one or two items take more than 100 s or 1,800 MB, since it loses the length of a
list that is within an enum.

## What is shown here

- `target_is_canonical`, `target_round_trips`: the two sentences, over all the
  22 bytes and all the values of a target.
- `the_number_of_targets_is_bounded`: over every number of 2 bytes, every bound
  and 0 to 48 bytes, the number is accepted if and only if it is within the
  bound and the bytes hold as many targets.
- `no_target_is_canonical`, `one_target_is_canonical`,
  `two_targets_are_canonical`: `Reader::each`, which reads the items of every
  list but those of the kinds 26 to 28 and 31, gives 0, 1 or 2 targets, each
  once, in the order of the bytes, and `encode_targets` writes them again in it.
- `one_claim_is_canonical`, `two_claims_are_canonical`, `claims_round_trip`,
  `claims_are_bounded`: the same for the claims of the kinds 25 and 30, with
  their list; no more of them than targets.
- `annotated_is_canonical`, `annotated_round_trips`: over every body of the kind
  23 of 0 to 19 bytes, the two parts have their lengths, neither is empty, the
  inner recipe has one of the kinds allowed, and they are written again to the
  same bytes; parts of 1 to 3 and 7 to 9 bytes are read back.
- `with_claims_is_canonical`: the same for the kind 30 with one claim and an
  inner recipe of 8 bytes; one byte less or more is refused.

## What is not proved

- The containers that keep the items (`TargetVec`, `BoundedVec`) for targets:
  tested. For claims `BoundedVec` is part of the proof.
- The rules between fields that a decoder checks after it has read
  (`check_retained`, `check_claims`): they are the same function on both sides,
  so they change nothing of the two sentences. That they are the right rules is
  tested.
- Lists of more than two items, and texts of more than two bytes.
- `Recipe::decode_up_to`, which gives each kind to its decoder, and the inner
  recipes of the kinds 10, 13, 20, 23, 30 and 31, which it reads: read, tested.

## What is assumed

`--no-memory-safety-checks`: the contract and the proofs have no `unsafe`.
Indexes out of bounds, overflows and failed unwraps remain checked.

~~~sh
python3 proofs/prove.py recipe-lists
~~~
