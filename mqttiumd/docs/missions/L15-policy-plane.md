# Lot 15: one policy plane for listeners, authentication, ACL, limits and reload — start here

Sequencing revised on 29 November 2026: see
[the missions index](README.md#sequencing-revised-on-29-november-2026).

Status: design, challenged by an independent reviewer on 29 November 2026;
not started. The design below is the designer's second version, which
answers the challenge point by point; it supersedes the first, and the
first version's claim that no SQLite schema change is needed is withdrawn.

Mission for the lot that replaces the single static mTLS profile by one
immutable, versioned policy covering listeners, transport security,
principals, authorisation, per-connection limits and an online reload. It
gives the model, the reload state machine and its invariants (to be
modelled in TLA+ before any code), durable ownership, the Mosquitto
compatibility classifications, the decisions the owner must take, the
slices, and the tests and model required first. Read this file, then
ADR [0035](../decisions/0035-private-mtls-profile.md),
[0036](../decisions/0036-offline-monotone-policy.md),
[0044](../decisions/0044-reactor-runtime-and-evidence-tiers.md),
[0046](../decisions/0046-input-backpressure.md),
[0048](../decisions/0048-runtime-limits.md),
[0054](../decisions/0054-mosquitto-config-subset.md), and
[`../migration-from-mosquitto.md`](../migration-from-mosquitto.md).

Code references were checked at `49d056c8` (`perf/lot12-cpu-profile`).

## Open question

The I/O ownership model of the runtime, I/O threads handing packets to the
coordinator or the coordinator owning the sockets itself, is under
measurement in Lot 12. The fence of the reload (below) is placed where
frames are queued for a socket and where threads hold policy; if the
ownership changes, the fence points and the mode the model checks first
change with it. Confirm the outcome of Lot 12 before slice 15.0 fixes the
model's actors.

## What the broker does today

| Area | Today | Where |
| - | - | - |
| Listeners | One IP-literal listener; a second `listener` line, `per_listener_settings` (unrecognised) and server-only TLS are `Blocking` | [`config.rs`](../../crates/mqttiumd/src/config.rs) |
| Transport | TLS 1.3 only, mandatory client certificate, DER pins (ADR 0035) | `security.rs`, `config.rs` (`tls_version`) |
| Principals | `Principal(usize)`, an index into one static policy | [`security.rs`](../../crates/mqttiumd/src/security.rs) |
| Credentials and ACL | `password_file`, `acl_file`, `psk_*`, `plugin` are `Blocking`; CONNECT with username or password is refused | `config.rs`, [`codec.rs`](../../crates/mqttiumd/src/codec.rs) |
| Empty ClientID | Refused (0x85) | `codec.rs` |
| Limits | Receive Maximum fixed at 8 (`receiving::MAXIMUM`); custom `max_packet_size`, `max_inflight_messages`, `max_qos` below 2 refused | [`receiving.rs`](../../crates/mqttiumd/src/receiving.rs), `config.rs` |
| Reload | SIGHUP stops the broker (`ctrlc` with its `termination` feature) | [`runtime/start.rs`](../../crates/mqttiumd/src/runtime/start.rs) |
| Durable ownership | Schema 14 (`SCHEMA_VERSION`); the secure store is schema 15 (`SECURE_SCHEMA_VERSION`) with `security_policy`, `security_client_owners`, `security_session_owners`; policy changes offline and monotone only (ADR 0036, `policy_transition.rs`) | [`mqttiumd-store-sqlite/src/security.rs`](../../crates/mqttiumd-store-sqlite/src/security.rs) |

These are the deployment gaps ranked 1, 2, 3, 7 and the reload part of 8
in the reviewer's inventory of Mosquitto parity (credentials and ACL;
listeners and TLS; Assigned Client Identifier; limits; SIGHUP).

## The model

One immutable root is the only source of truth for transport security and
MQTT authorisation, so TLS configuration and policy can never be of
different generations:

- **`PolicyRoot`**: a strictly increasing generation, the compiled
  listeners (TLS server configuration, client-certificate verifier,
  listener policy), global limits, the authority mode of the store, the
  static mTLS storage policy when ADR 0035 applies, and a digest.
- **`PrincipalKey`** = (security domain, method, subject). The domain is
  shared or one listener; the method is pinned mTLS, certificate CN,
  password or anonymous; the subject is canonical UTF-8, empty only for
  anonymous. Vector positions, CNs and bare usernames can coincide across
  listeners; the key cannot.
- **Handshake evidence per connection** (`TransportAuth`): the accepting
  listener, the generation it was accepted under, the verified certificate
  chain (bounded as ADR 0035 bounds it: four certificates of up to 8 KiB),
  its digest and CN, and the Unix peer uid.
- **Authentication ends on failure.** A CONNECT that carries a username or
  password must authenticate; failure is CONNACK 0x86 (MQTT 5.0) or 0x04 /
  0x05 (MQTT 3.1.1) and close, never a fallback to anonymous. CN
  authentication requires a verified mandatory client certificate. A
  remote cleartext password is refused. A Unix socket is trusted only with
  an explicit mode (no world write) and no symlink.
- **Password verification off the coordinator** (`AuthPool`): an unknown
  user runs a dummy verifier at the configured cost and gets the same
  failure as a wrong password. Global caps on credential bytes, hash cost,
  queued jobs, running jobs and undelivered results; a reserved share per
  listener and for established peers' control traffic (ADR 0046). A job
  that times out keeps its worker slot until the verification returns. A
  late result is discarded by connection and policy generation. Passwords
  and verifiers never reach the event journal.
- **The pure crates learn no I/O, file syntax, crypto or clock.** What they
  do learn (per-connection limits in `Input::ConnectionSettings`, a
  principal on `SessionAction::Open*`, a discard reason) is a contract
  change under the core regime.

## The reload state machine

```
Idle(N) --SIGHUP--> Staging(N+1) --parse, validate or reduction guard fails--> Idle(N), nothing changed
                         |
                      stage ok
                         v
                  InstallRoot(N+1)   one atomic publication; no new accept or authentication uses N
                         v
                  Fencing(N+1)       every shard receives the fence; pending authentication, deferred
                                     inputs and established peers are re-checked; unstarted frames of
                                     generation <= N on revoked or narrowed connections are cancelled
                         |
           every shard acknowledged N+1 and every affected connection fenced
                         v
                  Complete(N+1)      completed generation := N+1; journal the reload; Idle(N+1)
```

Mechanics the model must contain:

1. **Stale CONNECT and deferred retries.** An authentication result of a
   generation older than the active one is not admitted: it is
   resubmitted once under the active generation within the handshake
   deadline, or refused (0x87). Every queued or deferred input carries the
   generation it was authorised under and is re-checked right before the
   owner admits it, including each retry popped by
   `Runtime::pop_deferred_front` ([`runtime.rs`](../../crates/mqttiumd/src/runtime.rs)).
2. **Shard fence.** A fence message on the FIFO coordinator-to-shard lane
   (`CoordToShard`, [`delivery_shard.rs`](../../crates/mqttiumd/src/delivery_shard.rs))
   updates the shard's policy, cancels unstarted frames for revoked or
   narrowed connections, and acknowledges.
3. **Started frames.** A frame of which one byte has left, including a
   partial TLS record, finishes or fails as today; it is never dropped
   silently and never given a fabricated completion. An unstarted frame is
   cancelled as not started, under the connection's outgoing lock, and any
   later enqueue of an older generation is refused there.
4. **Certificate authorities.** When a listener's trust roots change, an
   established peer is closed unless its stored chain validates under the
   new roots; a leaf digest and CN alone do not establish that.
5. **Completion.** The reload is reported complete only when every shard
   has acknowledged and every affected connection is fenced. A failed
   stage leaves listeners, peers and durable state unchanged.

### Invariants (designer's model draft, `models/policy-reload/`)

Constants: two listeners, two generations, one shared ClientID,
principals of each listener and anonymous, one shard (and a K = 0
configuration with none).

| Invariant | Statement |
| - | - |
| `NoStaleConnectAdmitted` | Every active connection was admitted under the generation active at admission and authorised under it |
| `NoUnauthorizedUnstartedFrameAfterReload` | Once the reload completes, no frame unstarted at installation and no longer authorised reaches the wire; started frames and protocol ACK/DISCONNECT frames may |
| `UniqueDurableClientOwnership` | The shared ClientID has at most one durable owner; neither takeover nor resume transfers it to another principal key |
| `ExactlyOnceSettlement` | Every admitted exchange is settled or durably revoked at most once, and eventually once under fairness; no settlement without a finished frame |
| `FailedReloadPreservesAuthority` | After a failed reload the active and completed generations, the durable owner and all connections are unchanged |
| `AuthSlotBounded` | Slots used never exceed the cap and equal running plus timed-out-running jobs |
| `EventualControlProgress` (liveness) | Established connections' ACK and control work completes while every authentication slot is busy |

Mutant configurations that must fail: admission without the generation
check (`NoStaleConnectAdmitted`); takeover across principals without the
owner check (`UniqueDurableClientOwnership`); completion without shard
acknowledgements (`NoUnauthorizedUnstartedFrameAfterReload`); a slot freed
on timeout (`AuthSlotBounded`). Each counterexample is replayed as a
deterministic barrier test before the code that removes it.

The designer's draft lists three values for its phase variable (`Idle`,
`Staging`, `Fencing`) for five phases; the model must represent every
phase the code has, or state which ones are merged and why.

## Durable ownership

The first version of the design said the SQLite schema would not change.
Dynamic ownership and retained provenance need a new schema version (the
designer numbers it 16) under the core evidence tier.

- **Authority mode** recorded once in the store: unauthenticated (schema
  14, as today), static mTLS (schema 15, unchanged; only the offline
  `policy-transition` widens it, and a reload may rotate certificates, CAs
  and pins only while the storage-policy fingerprint stays identical), or
  dynamic policy (new). A store opened under a different mode is refused
  before an epoch opens.
- **Sessions** gain an immutable owning principal key; **retained rows**
  gain the publishing principal key (for Mosquitto's `check_retain_source`).
- **One atomic check before resume and before clean takeover**, inside the
  store transaction: an existing session owned by another key is refused
  (0x87 / 0x05) and the incumbent's session, routes, obligations and Will
  are untouched. Restart, prefix overlap and a CONNACK budget too small are
  tested.
- **Anonymous persistence.** Under dynamic policy an anonymous principal
  cannot create or resume a persistent session: a shared anonymous key
  proves no entitlement to resume.
- **Assigned Client Identifier.** Only where the listener allows a
  zero-length ClientID (and, in MQTT 3.1.1, with Clean Session 1). A
  candidate is checked against configured and pinned ClientIDs, live and
  detached sessions, pending opens and earlier reservations; a collision
  retries a bounded number of times and never disturbs an incumbent. The
  CONNACK with the Assigned Client Identifier is sized before the open; if
  it does not fit the peer's maximum, the connection closes and no session
  is created.

## Mosquitto compatibility

Classifications use ADR 0054's vocabulary (`Equivalent`, `Translated`,
`RestartRequired`, `Blocking`).

- **Eviction on reload is `Translated`.** Mosquitto 2.1.4 keeps
  established clients when the password file is reloaded; revoking
  established peers on SIGHUP is stronger, and is stated as such.
- **Targeted directives** (designer's list, each to be shown by a
  differential test before it is classified `Equivalent`): `listener`
  (several, and Unix sockets), `per_listener_settings`,
  `require_certificate`, `tls_version` (1.2 and 1.3), `ciphers`,
  `ciphers_tls1.3`, `use_identity_as_username`, `password_file`,
  `acl_file`, `allow_anonymous` per listener, `clientid_prefixes`,
  `allow_zero_length_clientid`, `auto_id_prefix`, `max_packet_size`,
  `max_inflight_messages`, `max_qos`, `retain_available`, `max_keepalive`,
  `max_queued_messages`, `max_queued_bytes`, `queue_qos0_messages`,
  `max_connections` per listener.
- **Still `Blocking`**: TLS below 1.2, `protocol websockets` (Lot 18),
  `psk_file`/`psk_hint`, `plugin`/`auth_plugin`, bridges.
- **Reload keeps ADR 0054's include bounds and symlink rules.**
- **Test gaps the reviewer found**: the password fixture of
  [`listener_profiles.py`](../../tests/compat/listener_profiles.py)
  (`password_profile`) authenticates against the reference only; the
  outside-grant SUBACK assertion runs against mqttiumd only. The ACL
  matrix must cover: default shared versus listener-local settings,
  including a disconnected durable client's last listener; anonymous rules
  before the first user; global patterns after a user; whole-level `%u`
  and `%c` substitution; identities that contain wildcards; `$` topics;
  narrower denies inside broad grants. SUBACK and actual delivery are
  compared independently. Hash fixtures are generated with the pinned
  `mosquitto_passwd` for each supported scheme; unsupported or over-budget
  records are refused before the swap.

## Decisions the owner must take

Before online ACL narrowing is enabled on live sessions. Until the owner
decides R1 and R3, the reviewer's rule applies: a reload that would
invalidate an armed Will or an outstanding duty is refused (ADR 0036
permits offline expansion only).

| Duty | Options | Designer's recommendation | Consequence |
| - | - | - | - |
| R1. In-flight QoS 1/2 when a subscriber loses `read` | **R1-A**: inbound QoS 1/2 exchanges already admitted always complete; an outbound delivery not started is settled durably with a new discard reason (`AuthorizationRevoked`); started frames finish or fail normally. **R1-B**: refuse the reload while a live session holds an unsettled outbound obligation the new ACL revokes | R1-A, with R1-B shipped first | R1-A adds a variant to `DeliveryDiscardReason` (contract change, core regime); R1-B changes no contract |
| R2. Retained replay | **R2-A**: deliver only if the recipient may read and, with `check_retain_source` (Mosquitto's default), the stored publisher may still write under the current policy. **R2-B**: recipient check only, `check_retain_source false` by default, classified `Translated` | R2-A | R2-A needs the publisher key on retained rows (new schema); R2-B none |
| R3. Armed or delayed Will on eviction or ACL loss | **R3-A**: re-authorise at the moment the Will would fire; if unauthorised, cancel it durably and journal it. **R3-B**: refuse a reload that revokes an armed Will's publisher or topic. **R3-C**: let already-armed Wills publish once | R3-A, with R3-B until its recipe and oracle gate land | R3-A adds a Will recipe (core regime); R3-B none; R3-C publishes bytes a revoked principal could no longer publish |
| Eviction mode | Revoke established peers on reload (`Translated`), or an option keeping Mosquitto's behaviour | Revoke, with the option if the owner wants parity | Classification in ADR 0054's table |

Each fresh delivery, retransmission and offline replay is re-authorised;
the disposition of withheld obligations persists across restart. A sink
refusal that retries forever must not block unrelated completions, and a
fabricated write receipt must never retire undelivered work: whichever
option is chosen.

**Decision records needed.** One record for the policy plane and fenced
reload, amending 0035, 0036, 0046, 0048 and 0054: the principal key,
the authentication pool and its bounds, the root and the reload protocol,
the dynamic authority mode and its schema, the Assigned Client Identifier,
the per-connection limits, and the choices R1 to R3. The contract changes
(`Input::ConnectionSettings`, the principal on `SessionAction::Open*`, a
discard reason, the schema) follow the contract-change procedure of
[`README.md`](README.md). The design also assumes new dependencies (an
atomic pointer swap, which the designer names `ArcSwap`, and a PBKDF2
implementation; neither is in `crates/mqttiumd/Cargo.toml`): the record
says whether they are added or written with `std` and the existing
`sha2`.

## Slices

Estimates are the designer's, in agent-days, revised after the challenge;
they are unverified.

| Slice | Content | Gate and tests | Estimate |
| - | - | - | -: |
| 15.0 Formal gate | The decision record; `models/policy-reload/` with the invariants and four mutant configurations; the recomputation of ADR 0048's aggregate byte and slot bounds at the largest configurable windows, packet sizes and queues (including the pool and retained chains) | TLC passes the model and fails every mutant; `models/check_models.py` green. **No runtime code of the lot merges before 15.0 passes** | 2.0 |
| 15.1 Listeners and transport | Several listeners, `per_listener_settings`, TLS 1.2/1.3, ciphers, Unix sockets with mode and owner checks; the published root; handshake evidence with the stored chain; remote cleartext passwords refused | Two listeners with identical ClientIDs and usernames isolated, in both protocol versions; TLS 1.2/1.3 accepted, 1.1 refused; the pinned TLS 1.3 profile unchanged; a world-writable mode or symlink refused; the `config.rs` classification matrix | 2.0 |
| 15.2 Password authentication | CONNECT username and password; the pool (PBKDF2-SHA512 `$7$`, SHA-512 `$6$`, dummy verifier, cost cap, slot held until exit, listener fairness, redaction); `use_identity_as_username` only with a verified mandatory certificate | Fixtures from the pinned `mosquitto_passwd`; a deterministic fake verifier counting equal work for an unknown user and a wrong password, and the held slot on timeout; established peers' control progress under an authentication flood; differential tests in both versions | 2.5 |
| 15.3 ACL and durable ownership | The compiled `acl_file`; the new schema with authority mode, owning and publishing keys, the atomic ownership check | The ACL matrix above against Mosquitto 2.1.4; takeover and resume across principals refused with the incumbent intact; mixed-authority reopen refused; oracle and restart campaigns | 3.0 |
| 15.4 Assigned ClientID and limits | Reservation with bounded retries and the CONNACK size check; CONNACK capabilities from the policy; per-connection limits through `Input::ConnectionSettings`; per-connection receive window | Lot 13 witnesses and mutants for `MQTT-3.1.3-6/7/8`, `3.2.2-11/14/16`, `3.3.1-4`; prefix-overlap and tiny-budget tests; the size of `Input` measured before and after; restart parity; a stress test at the largest windows | 2.5 |
| 15.5 Fenced reload | Signals split (SIGHUP no longer stops); background staging; the atomic publication; shard and coordinator fences; CA re-verification; deferred re-checks; R1–R3 as decided; the ADR 0036 guard on static mTLS stores | The barrier matrix below in K = 0 and K = 2; the four model counterexamples replayed; mutants omitting the generation check, the owner check or the shard fence fail | 3.0 |

Total: 15.0 agent-days (the designer's; the first version said 11).

## Tests and model required before any code

1. **The model of 15.0**, passing, with its four mutants failing.
2. **The ADR 0048 bound recomputation**, recorded in the decision record.
3. **Barrier tests** at six points: handshake, password completion,
   capacity retry, store commit, shard hand-off, first write. Each is
   crossed with a successful reload, a failed reload, a close and a
   reopen, in K = 0 and K = 2. Each compares wire results, owner rows,
   receipts, retained replay and delayed Wills.
4. **A deterministic fake verifier** that counts verifier work and
   occupied slots.
5. **Both protocol versions with identical names on two listeners.**
6. **Core-regime evidence for the contract changes** (ADR 0044): contract
   tests, the oracle, mutations, the canonical recipe bytes, and restart
   parity, before any claim that a schema or digest is unchanged. Files,
   TLS, hashing, clocks and workers stay in adapters; the files pinned by
   `proofs/credits/BODY.sha256` are not touched.

## Traps

- **A peer sweep is not a fence.** It cannot tell when authorisation
  changed for a pending store operation, or for a shard that already owns
  a frame. Only the generation carried by each input and frame does.
- **Never free an authentication slot on timeout.** The verification is
  still running; freeing its slot lets a flood exceed the cap.
- **Do not grandfather by default.** A reload that cannot settle an armed
  Will or an outstanding duty under the new policy is refused until R1 and
  R3 are decided.
- **Static mTLS stores** (ADR 0035/0036) keep the offline transition as the
  only way to widen authority; a reload that changes their storage-policy
  fingerprint is refused.
- **The first version's figures are withdrawn**: "zero schema change" and
  "Equivalent" eviction. Do not reuse them.
