# The grammar and the matching of topics (`mqttiumd_contract::topic`)

Every topic name and every filter that a client sends is judged by `valid_name`
and `valid_filter`, and `matches` says whether a message goes to a
subscription. `shared` finds the filter within `$share/{ShareName}/{filter}`,
and `matched` the filter that topics are matched with.

The rules are written a second time in `src/standard.rs`, from the statements of
MQTT 5.0 that it names, and in another shape than the code: a grammar is a walk
through a table of states, a byte after the other, and matching is a table
filled from the ends of both texts, where the code goes level by level from the
beginning.

## What is shown

By bounded model checking with Kani (CBMC), on the code of the product, and with
it that nothing panics:

- `N1`: `valid_name` accepts what 4.7 allows and nothing else, for any bytes, up
  to 8 of them.
- `F1`: `valid_filter` accepts what 4.7 and 4.8.2 allow and nothing else, for any
  bytes, up to 8 of them.
- `S4`: the same of `$share/` followed by any bytes, up to 5 of them: 12 in all.
  The shortest shared subscription has ten, so `F1` alone would meet none.
- `S1`, `S2`, `S3`: on these texts, `shared` gives what follows the ShareName and
  its `/`, or nothing when the ShareName is empty, holds a wildcard, or is not
  followed by a filter; `matched` gives the same, or else the whole text.
- `M1`: `matches` gives the answer of 4.7.1 and 4.7.2, for any valid filter and
  any name without a wildcard, up to 5 bytes each: `#` also matches the parent
  level, `+` matches one whole level, also an empty one, and a filter that
  begins with a wildcard matches no topic that begins with `$`.
- `U1`: the model of UTF-8 below accepts what `core::str::from_utf8` accepts, for
  any bytes, up to 6 of them.

## What is read, not proved

- `core::str::from_utf8` is too heavy for the solver within the harnesses of the
  grammar: a model takes its place, the grammar of RFC 3629. `U1` proves the two
  equal up to 6 bytes. That they are for the 7 to 12 bytes of `N1`, `F1` and `S4`
  is assumed: a text is well formed when each of its characters is, and a
  character has at most 4 bytes.
- The most `/` of a text (`MAX_SEPARATORS`, 200) and its most bytes (65,535) are
  far above these lengths. The tests of the crate look at both bounds.
- Kani's checks of memory are left out, since the crate forbids `unsafe`.

## What is not shown

Longer texts, and the other places where the product matches topics: the tree of
the filters with a wildcard in `mqttiumd-core`, compared with `matches` by its
tests, and the check of the filters of a SUBSCRIBE in `mqttiumd-wire`.

~~~sh
python3 proofs/prove.py topics
~~~
