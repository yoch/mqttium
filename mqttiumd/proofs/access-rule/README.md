# The rules of an `acl_file` (`mqttiumd_contract::access_rule`)

A client reads and writes what the lines of an `acl_file` give it. Three functions
decide, each from one line and one text:

- `filter_matches(rule, topic, …)`: whether the line is about this topic;
- `covers(rule, filter, …)`: whether the line is about every topic of this
  subscription, so that its messages need no check one by one;
- `disjoint(rule, filter, …)`: whether the line, a refusal, is about no topic of
  this subscription.

The last two may say false when they do not know, which costs a check for each
message. A true that is wrong is the danger: the client would read what it may
not. This is what is proved never to happen.

A `topic` line is a filter. In a `pattern` line, a level that is `%u` or `%c`
stands for the user name or the ClientID.

## What is shown

By bounded model checking with Kani (CBMC), on the code of the product, and with
it that nothing panics. The rule, the filter and the topic are any valid ones up to
4 bytes. The rule is that of a `topic` line, or that of a `pattern` line for any
user name, or none, and any ClientID: any bytes, 2 at most, or empty.

- `R1`: `filter_matches` is true of the topics that the line says, as
  `src/pattern.rs` writes it from the description of the file. A value that is
  empty or holds a `/` stands for nothing. A line matches a topic that begins with
  `$` when its own text does, whatever its values begin with.
- `C1`: when `covers` is true, each topic that the filter matches is matched by the
  rule.
- `D1`: when `disjoint` is true, no topic is matched by both.
- `T1`: when `covers` is true of two patterns compared as texts, without values,
  each topic that the second gives to an identity, the first gives too. A reload
  asks this to know who has lost a right.
- `O1`: without values, what `src/pattern.rs` says of a line is what
  `standard::matches` of `proofs/topics` says of a filter, up to 5 bytes. It is
  proved there of `topic::matches`: with `R1`, `filter_matches` of a `topic` line
  equals `topic::matches`.
- `U2`: the model of a search below finds what `contains` finds, in any value of
  up to 2 bytes.

## What is read, not proved

- How the lines are put together: a refusal before a grant, and the section of the
  user before the patterns. This is `AclRules::verdict`, in the broker: one rule
  for a topic and for a filter, that a test plays for every way in which one line
  of each kind can be about two topics.
- No pattern for an identity that holds a wildcard, and the parsing of the file:
  looked at by the tests of the broker.
- That `covers` and `disjoint` say true when they could. Were they to say false
  more often, the broker would do more work and give the same answers.
- `contains` looks for a `/` in a value by `core::slice::memchr`, which reads a word
  at a time in a long text and is heavy for the solver. In `R1`, `C1` and `D1` a
  comparison of each byte takes its place. `U2` proves the two equal on the only
  lengths that it is asked for, and the model refuses any other.
- Kani's checks of memory are left out, since the crate forbids `unsafe`.

## What is not shown

Longer texts, and longer names.

~~~sh
python3 proofs/prove.py access-rule
~~~
