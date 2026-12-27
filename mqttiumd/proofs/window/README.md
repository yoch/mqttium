# The window of a connection and the phases of QoS 2

`mqttiumd_contract::window` holds `Exchanges` (the packet identifiers held by
a client at QoS 1 or 2 and their phase) and `Window<M>` (the exchanges plus
the FIFO line of messages waiting for an identifier).

What is shown, by bounded model checking with Kani (CBMC) on the production
bodies built from `mqttiumd-contract`, with no stub:

- `new_and_give_back_keep_the_window_sound` (`size` in `1..=256`,
  `#[kani::unwind(6)]`): `Exchanges::new` clamps any `u16` to `1..=256` and
  starts empty and sound (inductive base case); `Exchanges::give_back` from
  any sound state clears only its identifier and keeps the window sound.
- `take_gives_a_free_identifier` (`size` in `1..=256`, `#[kani::unwind(6)]`):
  from any sound state, `take` returns a free identifier within `1..=size`,
  begins its exchange with the requested QoS, moves no other exchange, and
  returns `None` only when every identifier in `1..=size` is held.
- `an_acknowledgement_moves_its_own_exchange` (`size` in `1..=256`,
  `#[kani::unwind(6)]`): from any sound state, for any `Acknowledgement`,
  identifier and `u8` reason code, no other exchange moves, only protocol-
  invalid reason codes are refused, `PUBREL` answers a positive `PUBREC` on
  QoS 2 while keeping the identifier held, and an identifier is freed (`Over`)
  only on QoS 1 `PUBACK`, QoS 2 pre-release refusal `PUBREC >= 0x80`, or
  QoS 2 `PUBCOMP` after release.
- `window_keeps_fifo_order_loses_none_and_delivers_none_twice` (`Window<u8>`,
  size 1, 3 symbolic messages with arbitrary QoS, `#[kani::unwind(5)]`):
  `enter` delivers into a free slot only when the line is empty, queues
  without loss when full or behind waiting messages even after a slot frees,
  `next_ready` while full loses nothing, and draining delivers every queued message
  once in exact FIFO order.
- `qos2_identifier_waits_for_both_sides_before_next_message_leaves`
  (`Window<u8>`, size 1, QoS 2 message followed by a waiting message of
  arbitrary QoS, full `u8` reason codes, `#[kani::unwind(5)]`): neither
  `PUBACK`, early `PUBCOMP`, positive `PUBREC` (moving to `released`), nor
  post-release `PUBACK`/`PUBREC` frees the identifier or lets the waiting
  message leave; only pre-release refusal `PUBREC >= 0x80` or post-release
  `PUBCOMP` (`0x00`/`0x92`) frees it, and the waiting message then leaves
  with its own QoS intact.
- `drop_waiting_partitions_without_loss_or_reorder` (`Window<u8>`, size 1,
  1 in-flight + 2 waiting messages, all 4 keep/drop subsets,
  `#[kani::unwind(5)]`): `drop_waiting` partitions the waiting line into kept
  and dropped messages in exact FIFO order without loss, duplication, or
  effect on the in-flight exchange.

Bounds and what is not shown: the `Exchanges` harnesses are unbounded in
step count by induction over the full `1..=256` size domain. The `Window<u8>`
harnesses verify fixed-length concrete prefixes (`size = 1`, up to 3
messages, up to 2 waiting in `drop_waiting`, so `VecDeque` does not grow
symbolically inside CBMC); ring-buffer wraparound past initial `VecDeque`
capacity is exercised by unit and differential tests (`window::tests`,
`owner/pubsub/tests/acknowledged.rs`), not by CBMC. What the connection
adapter does with returned `(id, M)` pairs and `Acknowledged` verdicts is
outside this crate.

Each of the 11 mutants in `proof.toml` changes one rule of `window.rs` and
must make the named check fail.

~~~sh
python3 proofs/prove.py window
~~~
