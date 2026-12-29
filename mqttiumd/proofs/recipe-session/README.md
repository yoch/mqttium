# Stored openings, ends and expiries of a session (`mqttiumd-contract`)

Kind 8. The README of `recipe-lists` has the table of the kinds and says how a kind
is made of its parts. The body is an operation of 32 bytes and an action:

| Tag | Action | After the tag |
|---|---|---|
| 0 | `Open` | clean start 1, expiry 1, guard, client identifier |
| 1 | `Close` | guard, reason 1 |
| 2 | `OpenAt` | an opening |
| 3 | `Detach` | guard, expiry, instant 8 |
| 4 | `Expire` | guard, operation 32, deadline 1 or 9, instant 8 |
| 5, 7 | `OpenWillAt`; 7 for a Will with RETAIN | an opening, Will |
| 6 | `EndWill` | guard, expiry, instant 8, publish 1 |
| 8 | the same with an owner, or a Will at QoS 0 or 2 | an opening, owner, RETAIN 1 and QoS 1 of the Will, Will |
| 9 | the same for a Will that has properties | as 8, then delay 4, expiry 5, length 5 and properties |

A guard has 9 or 41 bytes, an expiry 1 or 5. An opening is clean start 1, expiry,
guard, client identifier, instant 8. A client identifier, an owner and a topic
have a length of 2 bytes, the payload of a Will one of 4.

What is shown, on the functions of the product. "Canonical": over the bytes said,
the decoder does not panic, what it accepts is written again to the same bytes, it
takes them all, and refuses them without the last one.

- `expiry_is_canonical`, `guard_is_canonical`: over every 0 to 6 and 0 to 42
  bytes.
- `change_is_an_operation_and_an_action`: a change of the tag 1 is canonical, over
  every operation.
- `close_is_canonical`, `detach_is_canonical`, `end_with_a_will_is_canonical`,
  `expire_is_canonical`, `expire_without_a_deadline_is_canonical`,
  `open_is_canonical`: each action, over every byte but its tag, a guard without
  an operation, an expiry `Never` (tags 3 and 6) and a client identifier of one
  byte.
- `expiry_and_guard_round_trip`: every expiry and every guard is read back.
- `close_round_trips`, `detach_round_trips`, `end_with_a_will_round_trips`,
  `expire_round_trips`: every end, detachment and expiry of a session is read back,
  for a guard without an operation, an expiry in seconds and a deadline.

The tags 2, 5, 7, 8 and 9 are proved in `recipe-openings`.

What is not proved:

- that an opening of the tag 0 is read back: canonical only, tested;
- an action with a guard that has an operation, or with another expiry: the guard
  and the expiry are proved apart, and each action writes and reads them with the
  same functions;
- the rules that are checked once the change is read (`SessionLifecycle::check`).

Assumed: `--no-memory-safety-checks`, as in `recipe-lists`.

~~~sh
python3 proofs/prove.py recipe-session
~~~
