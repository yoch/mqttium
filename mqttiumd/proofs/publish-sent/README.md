# Outgoing PUBLISH

Run `python3 proofs/prove.py publish-sent` from mqttiumd. Each harness has
a reachable example and a separately planted source defect.

## Scope and assumptions

The build script includes verbatim encoder and property size functions and
the two runtime sink comparisons. Kani observes an arbitrary byte of each
append-only buffer and tracks every append's length and capacity. When
copying the header, the source observation follows the destination index.
No index in the result is excluded. This models successful allocation,
slice copies and immutable input blocks. It assumes valid topics, properties
(including check_copy), legal DUP and the correct wrapper for the QoS.
It does not prove allocation, property validation, caller selection, later
identifier or expiry patching, queueing or transport.

## 1. Framing and limits

* shortest checks every digit and width for 0 through 268435455.
* framing checks flags and Remaining Length in both versions, all QoS,
  identifier 7 where needed, one topic byte, zero or one payload byte,
  optional arbitrary expiry and no other properties.
* limits uses lengths alone (topic 1..65536, u32 payload, u16 Content Type)
  and traps header reservation on a rejected size. The local packet cap
  already excludes everything above the protocol maximum.
* client_limit checks the sink guards against independent wire arithmetic
  and the core preflight estimate (exact for v5, conservative for v3.1.1).
  Topic 1..65535, payload through MAX_PAYLOAD, 0..1116000 property bytes
  plus optional expiry, optional identifier and any nonzero u32 peer cap.
  The codec has no client cap argument. Scratch encoding can precede this
  check. By inspection runtime/given.rs relies on core admission for live
  QoS 1/2. These proofs do not follow control flow to a socket.

## 2. Independent read-back

read_back consumes the contiguous output in order, comparing each field
against its expected bytes and requiring exact exhaustion. Both versions,
all legal flags, nonzero u16 identifiers, one letter each for topic and
payload (a..p), any expiry, both payload formats, content type x, response
topic r, one arbitrary correlation byte, subscription identifiers 1 and
128 in order and user property k=v. Only v5 carries these properties.

The separate roundtrip integration test uses the actual buffers and
decoder for a QoS 2 example in both versions. It omits server-only
subscription identifiers. Run with
`cargo test --manifest-path proofs/Cargo.toml -p mqttiumd-proof-publish-sent --test roundtrip`.

## 3. Segments and contiguous output

same_bytes aligns the arbitrary observation with the separately encoded
header and compares against the supplied payload beyond it. It checks
length and expiry offset too. Both versions, all legal flags and IDs,
topic a..p, 0..2 arbitrary payload bytes, expiry supplied, with or without
the pair of subscription identifiers and PFI 0 together. The integration
test also compares the QoS 0 convenience forms on a concrete binary payload
with no application properties, varying retain and expiry.

## 4. Property combinations

combinations enumerates the 128 presence masks for expiry, payload format,
content type, response topic, correlation data, the ordered pair of IDs and
one user property. Values and sizes are fixed (one-byte topic and payload,
one-byte string and binary fields, IDs 1 and 128, user k=v). Both versions
and all QoS levels use the live wrapper. Compare the three declared sizes
with an independent sum, the emitted length fields and actual frame size.
Check the live identifier placeholder and expiry offset as well. This covers
all subsets at these widths. The separate shortest proof covers multibyte
lengths without allocating large frames.
