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
