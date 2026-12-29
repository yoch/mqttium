# Stored openings of a session, their owner and their Will (`mqttiumd-contract`)

The tags 2, 5, 7, 8 and 9 of the kind 8. The README of `recipe-session` has the
table of the tags, that of `recipe-lists` the table of the kinds and how a kind is
made of its parts.

What is shown, on the functions of the product. "Canonical": over the bytes said,
the decoder does not panic, what it accepts is written again to the same bytes, it
takes them all, and refuses them when they are cut short.

- `opening_is_canonical`, `opening_with_an_expiry_is_canonical`: the clean start,
  the expiry `Never` or any number of seconds, a client identifier of one byte and
  the instant, without a guard.
- `owner_is_canonical`, `no_owner_is_canonical`: an owner of one byte, and none.
- `tag_5_with_a_will_is_canonical`, `tag_7_is_canonical`,
  `tag_8_with_a_will_is_canonical`: a Will after the opening, with a topic and a
  payload of one byte, over every RETAIN and QoS.
- `an_opening_has_one_tag`: over every Will and owner that may be read under a tag,
  whatever the RETAIN, the QoS, the delay and the expiry, the reader accepts the tag
  if and only if the encoder gives it (`armed_tag`). So an opening has one form,
  though four tags could say it.
- `will_is_canonical`, `will_times_are_canonical`: a Will of a topic and a payload
  of one byte, and the delay and the expiry of a Will.
- `opening_round_trips`, `owner_round_trips`, `will_round_trips`: an opening with
  an expiry in seconds, an owner of one byte, and a Will under the tag 8 with the
  topic `a` and a payload of one byte are read back.

What is not proved:

- the whole of the tag 9, and a Will whose message has properties: more than 80 s.
  Its flags are read as those of the tag 8, its times are proved, the bytes of the
  properties are proved in `recipe-fields`; their length and their place are read,
  tested;
- a guard with an operation within an opening: the guard is proved in
  `recipe-session`;
- the rules that are checked once the change is read (`SessionLifecycle::check`).

Assumed: `--no-memory-safety-checks`, as in `recipe-lists`.

~~~sh
python3 proofs/prove.py recipe-openings
~~~
