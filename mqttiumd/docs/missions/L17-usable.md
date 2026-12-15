# Lot 17: an ordinary `mosquitto.conf` starts unmodified — start here

Status: started 14 December 2026. Base `dev/lot16`.

An ordinary `mosquitto.conf` starts unmodified and Mosquitto's own clients
work against it: several listeners, TLS without client certificate, plain
TCP off loopback, `password_file`, `acl_file`, an empty ClientID, Will QoS
0/1/2, reload on SIGHUP and the common directives. A behaviour that differs
from Mosquitto 2.1.4 is kept only when conformity or a named higher standard
requires it; each such difference is listed with that requirement in the
report of the lot.

The lot's contract additions are declared at once by record
[0079](../decisions/0079-lot17-contract-additions.md); the slices below give
them their semantics. Acceptance runs Mosquitto's clients against the
configurations of `tests/system/l17/` (`home.conf`, `edge.conf`, `dev.conf`,
`minimal.conf` and the Debian package's layout `pkg/`) with
`tests/system/l17_acceptance.sh`; `L17_BROKER=both` runs the same checks
against Mosquitto 2.1.4 and prints them side by side, each expected
difference named with its requirement.

## Seams (slice S0)

The declarations each slice fills, with today's behaviour kept until then.

- Listeners: `security::SecurityMode` (`Open`, `Credential`, `PinnedMtls`),
  `ListenerId`, `ListenerRuntime` (its TLS configuration and lowest TLS
  version), `Runtime::accept(listener, stream)`; the TLS task takes an
  optional pinned policy (no principal without a client certificate) and
  the listener's lowest version.
- CONNECT: `Runtime::admit_connect` (`Ready` or `Pending`), the verdict
  drain `Runtime::drain_auth_results` in every turn, then the hooks
  `connect_identify`, `connect_authorize` (the pinned-certificate checks),
  `connect_settings`, `connack_size`, in that order; `security::PeerAuth`;
  `codec::ConnectProfile`; the CONNACK properties `codec::connack_properties`
  of `codec::ConnackInfo`.
- Configuration: the directive families of `config.rs`
  (`directive_listener`, `_auth`, `_acl`, `_clientid`, `_limits`, `_ops`,
  `_storage`, `_native`), the resolution steps (`resolve_listeners`,
  `_security`, `_storage`, `_limits`), `ListenerAcc`, `ParsedListener`.
- Start-up: `prepare_process` (before anything is opened),
  `install_signals`, `reconcile_at_startup` (after recovery and receipt
  registration, before the shards and the bind), `bind_listeners`.
- Access policy: `AccessCheck` and `AllowAll` (contract), the coordinator's
  `Runtime::swap_access`, the writer's `swap_access` inside
  `Request::PolicyReconcile` (ordinary lane) answered by
  `Response::PolicyReconcileDone`; `DurableStore::set_access_policy` and
  `DurableStore::purge_unreadable`.
- Core: `owner`, `queued_messages`, `queued_bytes` on the core session;
  `fully_covered` on a route.

## Slices

| Slice | Subject | Record |
| - | - | - |
| S0 | The seams above and the contract declarations | [0079](../decisions/0079-lot17-contract-additions.md) |
| A | Schema 16/17, Will QoS 0/1/2, session ownership, retained producer owner, revocation in the store | 0080 (reserved) |
| B | `acl_file`: the rules, the read check at receiver selection, the retained replay filter | 0081 (reserved) |
| C | Passwords and the hashing pool; the reload event at SIGHUP and at start-up | 0082 (reserved) |
| D | Listeners, TLS without client certificate, the privilege drop, an empty ClientID | 0083 (reserved) |
| E | The common directives, the log sinks, the per-session queue bound | 0084 (reserved) |

### S0

The declarations only: nothing an operator or a client sees changes.

- `codec::client_connect` is not split into separate functions, in this lot
  or later: its header is part of the conformance evidence of about forty
  statements (the digests of the mutant sites it holds). `ConnectProfile`
  stays declared; a slice adds its part as a call to a new helper from
  inside the body, outside the mutant sites.
- Left to the slices: the configuration-level TLS test at the start of
  `runtime::start::run` (`config.tls.is_some()`, before any listener mode
  exists) goes with `resolve_listeners` (D); `Peer.listener`, with the
  accept lane carrying `(ListenerId, TcpStream)` (D); where a connection
  keeps its `PeerAuth` (C).
- The product-event schema will change again: D's TLS records
  (`tls_profile`) and E's readiness fields (`ready`). Each of D and E lands
  its schema change in one commit, so that the digest ledger of
  `contracts/README.md` gets one row per change.

### A

One schema change for the lot: SQLite schema 14 becomes 16 and the
pinned-certificate schema 15 becomes 17, with the columns `wills.qos`,
`wills.owner`, `sessions.owner` and `retained.producer_owner`, and no column
for the per-session count (rebuilt at recovery). Every earlier database is
refused.

Record [0080](../decisions/0080-session-owner-will-qos-and-revocation-in-the-stores.md).
A session belongs to the user of the Open that created it (the anonymous
clients share one principal); another user's Open of its ClientID is refused
inside the store's Open transaction (`OwnerMismatch`) and, before any
takeover, by the core (CONNACK 0x87, return code 5). A Will keeps the QoS
its client asked for. A retained message records its producer's user.
`PolicyRevoked` ends a session without any Will of its user; the receiptless
policy purge ends the unclaimed copies a target may no longer read; the
stores give the per-target count of durable QoS 1/2 obligations at recovery.
Stated difference from Mosquitto 2.1.4, which lets another user resume or
erase a stored session: conformity to the access rules a password file
implies. Tests: `ownership_conformance` (oracle, SQLite, in-memory and log
stores), `ownership` in the core, `will_qos_wire`.

### B

Record [0081](../decisions/0081-access-rules.md). The `acl_file` is read as
Mosquitto 2.1.4 reads it and decides in its two tiers (the client's section,
then the patterns). Every SUBSCRIBE is granted; the read right is checked
when the receivers of a publication are chosen, a fully covered route paying
one branch; a PUBLISH without the write right, or on a topic reserved for
the broker, is answered (MQTT 5: 0x87) after the connection's earlier
answers, routed nowhere, the connection kept; a Will is dropped at fire when
its owner may not write; the retained replay serves only what the subscriber
may read and its producer may still write (`check_retain_source`). The
policy is built once from the listeners' scopes and installed at start-up on
the coordinator and on the writer. Stated differences from Mosquitto 2.1.4:
an empty substituted `%u`/`%c` value matches nothing, and a NUL byte refuses
the file (higher standard: a substituted value names the identity's own
level; no access rule is silently shortened). Gap: listeners with different
`acl_file` settings under `per_listener_settings true` are refused at start,
because a session does not record the listener it last connected through,
which Mosquitto's rules follow; a scope index on the core session set at
Open and a per-scope policy table would remove it. Wire evidence:
`acl_boot_wire` and `refused_publish_wire`; no protocol statement covers a
PUBLISH refused by access rules (MQTT-3.1.4-2 concerns CONNECT checks, whose
failure closes the connection, and access rules never act at CONNECT).
Parity matrix: `tests/system/l17_acl.py` (29/29 on Mosquitto 2.1.4).

### C

Part 1, passwords. `auth::passwd` reads the file `mosquitto_passwd` writes,
as Mosquitto 2.1.4 reads it (measured line by line): `$7$` (PBKDF2-HMAC-SHA512)
and `$6$` lines, salts of 12 or 64 bytes, canonical base64; comments, blank
lines and lines without `:` are ignored; any other line it cannot decode, a
duplicate user, an `argon2id` line (refused by the installed Mosquitto build
too) and a `$7$` count above `MAX_ITERATIONS` (300,000: a single hash of
about 241 ms on the target board) refuse the start, naming the line and never
its content. `auth::gate` decides a CONNECT as Mosquitto: an empty User Name
or Password counts as absent; without a password file, credentials are
ignored and `allow_anonymous` decides; with one, no User Name is anonymous, a
User Name without a Password is refused, and a User Name with a Password is
checked. Every refusal is one answer, MQTT 5 0x87 / MQTT 3.1.1 return code 5,
whether the user is unknown or the password wrong. A name nobody verified is
the principal only while no listener verifies names; once one does, a User
Name sent on a listener without a password file is refused with that same
answer (`gate::claimed_name_is_principal`, the one place of that choice).

Checks run off the coordinator in `auth::pool`: two workers, a queue as deep
as they drain inside the CONNECT deadline at the costliest count (one hash
calibrates the cost per iteration at start), at most four pending checks per
source address; a CONNECT that cannot be queued is answered busy at once
(0x89 / return code 3). A check whose connection has gone stops within 1,024
iterations; an unknown user costs a hash at the costliest count of the file.
The packets behind a CONNECT wait as behind one whose session opens. The
journal records `credentials_refused` (stage, reason) and `connect_busy`;
it never holds a user name or a password. The listener of a broker started
from its command line, and the pinned-certificate listener, do not offer
credentials: a CONNECT that sets either flag is refused as before (0x83 /
return code 4).

### D

Listeners, TLS without client certificate, the privilege drop, the empty
ClientID. What Mosquitto 2.1.4 does was run on a loopback port above 20000
before the code; each difference below has the requirement that keeps it.

- Listeners: one per `listener` line, plus the default listener of `port`
  or `bind_address`; none is the local-only mode (1883 on 127.0.0.1 and
  ::1, anonymous allowed unless written). A bare listener binds two
  sockets, IPv4 and IPv6-only; a host name binds every address it
  resolves to at start-up. One acceptor and one lane per socket; the bound
  of 64 TLS handshakes is per listener. The start-up report prints one
  `mqttiumd listener ADDRESS: MODE` line per socket after the readiness
  line.
- `per_listener_settings` must precede the scoped settings
  (`SecurityScope`); C, B and E read their fields from it.
- TLS without client certificate: 1.3, and 1.2 unless `tls_version
  tlsv1.3`. Differences: no TLS 1.2 resumption and AEAD suites only (higher
  standard); a listener that requires client certificates accepts TLS 1.3
  only and stays alone (records 0035, 0036).
- Privilege drop before anything is opened: groups, group, user, then a
  check that root cannot be regained. Difference: a missing `mosquitto`
  account is refused, where Mosquitto falls back to `nobody` (higher
  standard). Not read: `PUID`/`PGID` (Mosquitto 2.1), a gap. The root path
  is tested through an injected interface only.
- Empty ClientID: assigned `auto_id_prefix` + 128 random bits, never an
  identifier held by a session or a pending CONNECT. Difference:
  `allow_zero_length_clientid false` answers 0x85 where Mosquitto answers
  0x80 (conformity: the specification's reason code for a rejected
  identifier). The command line without a file keeps refusing it.

### E
