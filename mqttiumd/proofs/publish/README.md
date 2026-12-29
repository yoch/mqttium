# Received PUBLISH

Run `python3 proofs/prove.py publish` from mqttiumd. Each mutant edits
the wire source and must fail its named assertion.

## Shown

P1 checks all first bytes and every 0–5 byte body at both levels,
with room for the frame, topic and payload and no aliases negotiated.
Acceptance matches an independent layout check and the returned payload
is the entire suffix. A zero identifier is forbidden at QoS 1 and 2.
At QoS 0 those same bytes may be data. The flags include the DUP
prohibition at QoS 0.

P2 checks the returned topic, QoS, RETAIN, DUP, identifier and exact
payload on valid 3–8 byte layouts in both versions. One legal topic byte,
all legal flags and nonzero identifiers, zero to two arbitrary payload
bytes, no properties. Suffix length distinguishes the payload offset even
when all bytes coincide.

P3 checks MQTT 5 with one arbitrary topic byte, every legal flag pattern,
arbitrary identifier bytes when needed, zero property length and zero or
one payload byte. Two harnesses use the same oracle. The fast harness
fails on a call to the property parser. The other disables the shortcut
and leaves the zero for that parser. Both check acceptance and all fields
of the accepted packet.

P4 uses MQTT 5 QoS 0 with an empty name, a new one-byte name or a
wildcard, and one arbitrary payload byte. The table model observes the
queried key and every give. For all u16 maxima and all optional nonzero
aliases, the result uses the right name and only an accepted definition
writes the supplied key and name, once. The old name is distinct and
assumed valid under unchanged connection limits.

P4 uses a three-byte symbolic projection of properties, not a wire
encoding. It supplies alias or absence, unsupported, text format and
materialization failure independently. The real table allocation,
property syntax, expiry and forwarded metadata are outside this model.

## Assumed

build.rs takes verbatim ranges of codec.rs, including frame_admitted,
flags, Cursor, identifier, valid_publish, publish and with_payload.
They compile against the production QoS, identifier and bounds types
and small proof-local storage and packet types. Every byte of a copy
is modeled up to three bytes. The allocator, Arc and packet destructors
are outside this check. An unmatched or ambiguous range fails the build.

The framing layer supplies exactly the body. Topic and UTF-8 predicates
are shared assumptions with the layout oracle. They implement the short
broker profile (including control and noncharacter exclusions). Up to
three bytes cannot reach the separator limit. See proofs/wire for the
separate checks of these primitives.

The property table and successful materialization are assumed. On a
nonempty name through five body bytes only an
empty property section can fit. An
empty topic cannot succeed with maximum alias zero. This stub projects
the table onto acceptance. It does not check forwarded properties.

## Read, not proved

The wrapper mirrors the PUBLISH dispatch. Other packet types, the
owned-frame sharing path, the topic cache and resource exhaustion
are outside these proofs.
