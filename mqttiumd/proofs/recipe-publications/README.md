# Stored publications: retained, of a Will, to many targets (`mqttiumd-contract`)

What the kinds 10, 11, 13, 16 to 18, 20 to 22 and 26 to 29 have of their own. The
README of `recipe-lists` has the table of the kinds and says how a kind is made of
its parts; `recipe-fields` has the topic, the payload and the head of the kind 26,
`recipe-lists` the targets of the kinds 10, 11, 17, 18 and 20 to 22.

What is shown, on the functions of the product. "Canonical": over the bytes said,
the decoder does not panic, what it accepts is written again to the same bytes, it
takes them all, and refuses them without the last one. "Round trip": every value
written is read back.

- `retained_head_is_canonical`, `retained_head_round_trips`: over all the 136
  bytes before the topic of the kinds 11, 21 and 27.
- `will_head_is_canonical`, `will_head_round_trips`: over all the 112 bytes before
  the topic of the kinds 17, 18, 22 and 28.
- `mask_of_17_targets_is_canonical`, `mask_of_72_targets_is_canonical`: over every
  mask of 3 bytes for 17 targets and of 9 bytes for 72, a mask is accepted if and
  only if it marks no target that there is not; it marks those that its bits mark,
  and is written again to the same bytes, whatever its form in memory.
- `many_targets_are_canonical`, `a_target_among_many_round_trips`: over every two
  targets of 17 bytes (kinds 26 to 28), what is accepted is written again to the
  same bytes, comes by session, and what is said of all, their highest QoS and
  whether one has RETAIN, is true; every target written is accepted and read back.
- `expiring_is_canonical`: over every body of the kind 13 of 0 to 25 bytes, the
  inner recipe has its length and one of the kinds allowed.
- `expire_delivery_is_canonical`, `expire_delivery_round_trips`: over all the 138
  bytes of the kind 16.
- `replay_page_is_canonical`, `replay_page_round_trips`: over all the 99 bytes of
  the kind 29.

What is not proved:

- the list of the kinds 26 to 28, which has 1,025 targets at least: its number, and
  its copy from the bytes, are read, tested;
- the number of the targets of the kinds 11, 17, 18, 21 and 22: read, tested;
- the rules that are checked once a recipe is read, such as the time of the kind 16
  (a division of 64 bits) and the bounds of the kind 29.

Assumed: `--no-memory-safety-checks`, as in `recipe-lists`.

~~~sh
python3 proofs/prove.py recipe-publications
~~~
