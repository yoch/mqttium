# The checksum (`mqttiumd-checksum`)

The CRC-32C of the records of the log and of each stored content is computed by
the processor's own instruction where there is one, and otherwise by tables,
`by_table`, a byte or eight bytes at a time.

## What is shown

Of the tables, against the definition, one bit after the other:

- `K1`: a step of the definition is additive, so the whole definition is: what
  several bits give is the sum without carry of what each gives.
- `K2`: one byte gives what the definition says, from any state.
- `K3`: a byte alone among eight zero ones gives what the definition says, at any
  place, whether it comes from the word or from the state before it.

## What is read, not proved

That eight bytes together give the sum of what each gives alone. `by_table` adds
eight reads without carry, one for each byte, the first four of them with the
state added: this is what its lines say. With it, `K1` and `K3` make eight bytes
equal to the definition from any state, and with `K2` any length. The solver does
not end on it: long sums without carry are what it is worst at. The tests of the
crate compare each bit, and every length up to 300 bytes.

## What is assumed

Kani does not run the instruction of the processor. That it gives the same is a
test of the crate, `each_bit_of_a_state_and_of_a_word_counts_as_the_definition_says`,
played on the processor at hand. The manuals define it as a remainder without
carry, so the test compares each bit of the state and of the word. That the
circuit does what its manual says, and that the processor answers the truth when
it is asked whether it has the instruction, are assumed.
