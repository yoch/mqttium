# The fields that the stored commands share (`mqttiumd-contract`)

The README of `recipe-lists` has the table of the kinds and says how a kind is
made of its parts. These are the parts that several kinds have.

What is shown, on the functions of the product:

- `head_is_canonical`, `head_round_trips`: over all the 132 bytes and all the
  values of the head of an admission (`AdmitHead`, kinds 1, 24, 25 and 26), what
  is accepted is written again to the same bytes, 131 bytes are refused, and a
  value written is read back.
- `payload_is_canonical`, `payload_round_trips`: the same for a payload and its
  costs, 72 bytes, none of which is refused.
- `text_is_canonical`, `text_round_trips`: over every text of 0, 1 and 2 bytes,
  whatever they are, a text leaves what follows it, is written again to the same
  bytes and is refused when cut short; 2 bytes written are read back.
- `a_format_is_canonical`, `a_content_type_is_canonical`,
  `a_response_topic_is_canonical`, `correlation_data_is_canonical`,
  `user_properties_are_canonical`, `all_properties_are_canonical`: the
  properties of a message with one of the five, then with all, each text of one
  byte and one pair of the user with two empty texts, are read, written again to
  the same bytes, have the length that `canonical_len` says, and are refused
  when cut short.

What is not proved: the other mixes of properties, longer texts and other pairs
of the user; what a text may contain (`valid_mqtt_utf8`, `valid_name`), which is
checked after the fields are read, by one function for both sides, and is the
matter of `wire`.

Assumed: `--no-memory-safety-checks`, as in `recipe-lists`.

~~~sh
python3 proofs/prove.py recipe-fields
~~~
