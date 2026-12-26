# 0080 — Session owner, Will QoS and revocation in the stores (schema 16/17)

Status: **Accepted** (19 December 2026, by the project owner; proposed 14 December 2026). Gives the stores, the oracle and the
core the semantics of the declarations of
[record 0079](0079-lot17-contract-additions.md) for the session owner, the
Will QoS, `PolicyRevoked` and the policy purge (mission
[L17](../missions/L17-usable.md), slice A). Applies to `mqttiumd-contract`,
`mqttiumd-store-api`, `mqttiumd-store-sqlite`, `mqttiumd-store-volatile`, the
oracle of `mqttiumd-lab` and the session planner of `mqttiumd-core`.

Point 6 amended 22 December 2026, by the project owner (the fence held while
the purge lasts). Point 7 amended 26 December 2026, by the project owner
(what is counted).

## Context

With password files a session must belong to the user who opened it, a Will
is published at the QoS its client asked for (MQTT-3.1.2-12, MQTT-3.1.2-14 of
3.1.1), a retained message must remember who produced it for the replay
filter, and a reload that removes a user must be able to end its sessions
and drop the queued copies it may no longer read. Mosquitto 2.1.4 lets
another user who presents a ClientID resume or erase its stored session; the
access rules a password file implies forbid it.

## Decision

1. **One schema change.** SQLite schema 14 becomes 16 and the
   pinned-certificate schema 15 becomes 17, with `sessions.owner`,
   `wills.qos`, `wills.owner` and `retained.producer_owner` (a NULL owner is
   the shared anonymous principal). No column holds the per-session count.
   Every earlier file is refused by its version before anything is written;
   none is migrated.
2. **Ownership.** The owner of the Open that creates a session is stored with
   it. An Open of that ClientID by another principal is refused with
   `OwnerMismatch` inside the Open's transaction, before any change, Clean
   Start included and whatever guard it names: the store is the authority.
   The core keeps the owner on its session (from the Open's commit and from
   recovery) and refuses such a CONNECT (0x87, return code 5) before any
   takeover effect, so the incumbent stays connected. The anonymous clients
   are one principal, distinct from every user name, the empty one included.
   A session keeps its owner until it is erased, an expired one included.
3. **Will QoS.** A Will row keeps its QoS and its owner. Its publication is
   admitted at that QoS without an inbound exchange, and no receiver gets it
   above that QoS; a retained Will keeps it for its replays.
4. **Retained producer's owner.** Copied at the retained write only, from
   the producing session (one statement reads its ClientID and owner) or
   from the Will's owner. No PUBLISH recipe changes.
5. **`PolicyRevoked`.** A Close that ends a live or detached session whatever
   its expiry. Its armed Will is deleted before the erase, which would make
   it Pending, and the Pending Wills of its owner are deleted with it.
6. **The policy purge.** Receiptless pages of at most 512 deliveries visited
   in key order, no time guard: a copy with an outbound claim finishes; every
   other copy the policy no longer lets its target read ends and is returned
   with its payload length. A page run again ends nothing more. From the
   moment the policy is installed until the purge ends, a claim or a
   consumption of a copy its target may no longer read is refused as fenced:
   no such copy starts to be sent while a page waits. The log store records
   the identities a page ended and the refusals of that fence, and replays
   exactly them; the policy is not part of the log.
7. **Recovery count.** Per target, the number of its durable QoS 1/2
   obligations and whether it has some at QoS 0, from one read. Their bytes
   are not counted for each target.

## Consequences

- An existing data set does not open; the lot ships with no deployment to
  migrate.
- Stated difference from Mosquitto 2.1.4: another user cannot resume or
  erase a stored session. Requirement: conformity to the access rules a
  password file implies. Nothing planned would remove it.
- The contract digest does not move: the new fields are Rust types and the
  evidence formats omit them.
