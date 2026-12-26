# 0024 — Receive credits follow bounded transport progress

Status: **Accepted** (21 November 2026, by the repository owner).

Amended 26 December 2026, by the project owner (a publication past the
window waits as long as a place comes free without its client).

Receive Maximum accounting must not confuse a delayed internal callback with
an outstanding MQTT exchange. A peer can receive PUBACK and send a new
identifier before the reactor consumes Written. Seven held QoS 2 exchanges
plus sequential acknowledged QoS 1 exchanges exposed a false 0x93 refusal.

Each connection has a separate bounded 13-record WireProgress lane. The socket
writer publishes successful completion there before its ordinary Written
receipt. The reactor reconciles exact effect, generation, PUBLISH occurrence
and terminal QoS before charging another input. An ack.receipt test hold affects
the core receipt, not this independent transport fact. Written never releases
the same credit twice; stale/duplicate receipt guards remain.

The writer can be preempted after bytes become visible but before publishing
progress. At a full window, retain at most one decoded PUBLISH per peer while
a place comes free without the client: that of a publication at QoS 1, or at
QoS 2 once its PUBREL is received. Retry after actual progress. The wait has
no limit of its own: it ends with the store, or with the write of the answers.
Submission alone never
returns credit or admits the
deferred packet. Closure/deadline stays explicit and bounded. A full window
whose places all wait for a PUBREL refuses one more exchange of an MQTT 5
client. The occurrence and QoS guards are unchanged.

Deterministic real-reactor tests hold Written after client receipt and pause
the private test-only write/progress gap. A normal bounded TCP trial keeps
seven QoS 2 exchanges open while completing 65 QoS 1 publications with new
identifiers. Existing same-ID and cross-QoS delayed-receipt cases and the
stale_receipt_released mutation remain obligations. The private gap seam is
absent from both normal and product-hook executables.
