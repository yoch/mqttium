# 0079 — The contract additions of Lot 17: session owner, Will QoS, revocation, access policy

Status: **Accepted** (19 December 2026, by the project owner; proposed 14 December 2026). Declares, in one change, every
contract type the lot needs; the slices of the lot give them their
semantics (mission [L17](../missions/L17-usable.md)). Applies to
`mqttiumd-contract`, `mqttiumd-store-api`, the rejection reasons of
`contracts/schema/v1/primitives.schema.json` and
`contracts/schema/v1/store-snapshot.schema.json`, the canonical recipe
format of `contracts/README.md` and its independent reader
(`tests/oracle/mqttiumd_oracle/recipe.py`).

## Context

Lot 17 makes an ordinary `mosquitto.conf` start unmodified: password files,
access rules, reload on SIGHUP, Will QoS 0/1/2, several listeners. Five
slices fill it in parallel. Each needs contract types that the others read,
and the contract digest must move once for the lot, not once per slice.

## Decision

1. **Session owner.** `SessionAction::OpenWillAt` and
   `Input::OpenSessionWillAt` carry `owner: Option<SharedBytes>`: the user
   name the connection authenticated with, at most
   `MAX_SESSION_OWNER_BYTES` (1,024) bytes of UTF-8 without NUL. `None` is
   the one principal shared by every anonymous client. It is a field of the
   existing action, not a new action kind.
2. **Will QoS.** `WillSpec.qos` is the Will QoS the client asked for.
3. **Canonical form.** Kind8 action8 is the only encoding of an Open with an
   owner or with a Will at QoS 0 or 2 (`contracts/README.md`). Actions 5
   and 7 keep their bytes; an action8 that actions 5 or 7 could express is
   refused.
4. **Revocation.** `SessionEndReason::PolicyRevoked` (Close reason 4) ends a
   session whose user lost its access at a reload, whatever its expiry,
   without publishing its Will.
5. **Ownership refusal.** `RejectReason::OwnerMismatch` refuses an Open of a
   ClientID whose session belongs to another user, before any change; the
   CONNACK is 0x87 (MQTT 3.1.1 return code 5).
6. **Access policy.** The trait `access::AccessCheck` answers `can_read`,
   `can_write` and the conservative `covers` (true only when every topic a
   filter matches is readable; unknown is not covered). `AllowAll` answers
   yes to all three. The policy is an immutable snapshot
   (`access::SharedAccess`), held by the coordinator and the writer only,
   each replacing it through one entry point.
7. **Purge interface.** `DurableStore::set_access_policy` and
   `DurableStore::purge_unreadable` (pages of at most
   `POLICY_PURGE_PAGE_ROWS`, 512) remove queued, never-started deliveries
   their target may no longer read, receiptless and idempotent; no recipe
   carries a revocation.
8. **Queue bound.** `ExpiredDelivery.payload_len` reports the payload bytes a
   removed copy held; `Effect::SessionQueueDropped` reports a QoS 1/2
   receiver skipped because its session holds the per-session bound.

## Consequences

When this record was written, every declaration kept the behaviour of the
time: no owner was recorded, every Will was QoS 1, no session was revoked,
the policy allowed everything, the purge was not called, `payload_len` was
0 and the effect was never emitted; records 0080 and 0081 gave them their
semantics (`payload_len` and the effect received theirs with the
per-session queue bound of the same lot). The rejection reason entered the
two schema enums, which moved the contract digest once (ledger of
`contracts/README.md`).
