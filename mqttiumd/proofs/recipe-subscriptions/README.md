# Stored changes of subscriptions (`mqttiumd-contract`)

Kinds 3, 7, 9, 31 and 32. The README of `recipe-lists` has the table of the kinds
and says how a kind is made of its parts.

What is shown, on the functions of the product:

- `head_is_canonical`, `head_round_trips`: the two sentences, over all the 56
  bytes and all the values of the head of a change (`SubscriptionHead`).
- `the_number_of_filters_is_bounded`: over every byte and 1 to 48 bytes, the
  number is accepted if and only if it is from 1 to 8 and the bytes can hold as
  many filters.
- `a_filter_of_kind_3_is_canonical`, `a_filter_of_kind_7_is_canonical`,
  `a_filter_of_kind_9_is_canonical`, `a_filter_of_kind_32_is_canonical`: over
  every grant, options, identifier and a text of one byte, a filter is written
  again to the same bytes, leaves what follows it and is refused when cut short.
  The kinds 7 and 9 give nothing that they do not say.
- `a_filter_of_kind_32_round_trips`: every such filter is read back.
- `one_kind_says_a_change`: for every two filters, `check_kind` accepts a kind if
  and only if it is the one that the encoder chooses (`kind_of`). So a change has
  one form, though three kinds could say it.
- `identifier_is_canonical`, `identifier_round_trips`: over every 0 to 6 bytes
  and every value of 32 bits, an identifier has one form in a packet, which is
  read back, and is from 1 to 268,435,455.
- `identified_recipe_is_canonical`: over every 0 to 12 bytes, the recipe within
  one of the kind 31 has its length, ends the bytes, is not of the kind 31 and is
  written again to the same bytes.

What is not proved: that a list of filters keeps its order in `BoundedVec`
(`Reader::each` is proved in `recipe-lists`); the list of the receivers of the
kind 31 (`ReceiverIds`), which sorts and groups: more than 100 s for one receiver
and one identifier. Both are tested. What a filter may contain is the matter of
`wire`.

Assumed: `--no-memory-safety-checks`, as in `recipe-lists`.

~~~sh
python3 proofs/prove.py recipe-subscriptions
~~~
