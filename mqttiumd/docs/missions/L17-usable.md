# Lot 17: an ordinary `mosquitto.conf` starts unmodified

Status: code complete. Base `dev/lot16`.

An ordinary `mosquitto.conf` starts unmodified and Mosquitto's own clients
work against it: several listeners, TLS without client certificate, plain
TCP off loopback, `password_file`, `acl_file`, an empty ClientID, Will QoS
0/1/2, reload on SIGHUP and the common directives. A behaviour that differs
from Mosquitto 2.1.4 is kept only when conformity or a named higher standard
requires it. What an operator meets, every stated difference with its
requirement, and every gap are in the
[migration guide](../migration-from-mosquitto.md); this page does not repeat
them.

The lot's contract additions are declared at once by record
[0079](../decisions/0079-lot17-contract-additions.md); the slices below give
them their semantics.

## Slices

| Slice | Subject | Record |
| - | - | - |
| S0 | The seams and the contract declarations | [0079](../decisions/0079-lot17-contract-additions.md) |
| A | Schema 16/17, Will QoS 0/1/2, session ownership, the retained producer's owner, revocation in the store | [0080](../decisions/0080-session-owner-will-qos-and-revocation-in-the-stores.md) |
| B | `acl_file`: the rules, the read check at receiver selection, the retained replay filter | [0081](../decisions/0081-access-rules.md) |
| C | Passwords and the hashing pool; the reload at SIGHUP and at start-up | none |
| D | Listeners, TLS without client certificate, the privilege drop, an empty ClientID | none |
| E | The common directives, the log sinks, the per-session queue bound, `persistent_client_expiration` and `max_keepalive` | none |

### S0

Declarations only, nothing an operator or a client sees: the listener
security modes, the CONNECT hooks in the order identify, authorize,
settings, CONNACK size; the configuration's directive families and
resolution steps; the start-up steps (`prepare_process` before anything is
opened, `reconcile_at_startup` after recovery and before the bind); the
access-policy trait held by the coordinator and the writer. `codec::client_connect`
is not split, in this lot or later: its header is part of the conformance
evidence of about forty statements.

### A

SQLite schema 16, and 17 for the pinned-certificate store, with the columns
`wills.qos`, `wills.owner`, `sessions.owner` and `retained.producer_owner`;
every earlier database is refused. A session belongs to the user of the Open
that created it (anonymous clients share one owner); another user's Open of
its ClientID is refused by the core before any takeover and inside the
store's Open transaction (`OwnerMismatch`). A Will keeps the QoS its client
asked for. `PolicyRevoked` ends a session without any Will. Tests:
`ownership_conformance` (oracle, SQLite, in-memory and log stores),
`ownership` in the core, `will_qos_wire`.

### B

The `acl_file` read as Mosquitto 2.1.4 reads it, decided in its two tiers;
every SUBSCRIBE granted and the read right checked where the receivers of a
publication are chosen; a PUBLISH without the write right, or on a topic
reserved for the broker, answered (MQTT 5: 0x87) and routed nowhere, the
connection kept; a Will dropped when it fires if its owner may not write; the
retained replay filtered by the subscriber's read right and, with
`check_retain_source`, the producer's write right. One policy for the
broker: listeners whose access files differ are refused at start. Tests:
`acl_boot_wire`, `refused_publish_wire`; parity matrix `tests/system/l17_acl.py`
(29/29 on Mosquitto 2.1.4).

### C

`auth::passwd` reads the `$7$` and `$6$` lines of `mosquitto_passwd`; an
argon2id line and a `$7$` count above 300,000 refuse the start, naming the
line and never its content. `auth::gate` decides a CONNECT as Mosquitto
does, every refusal one answer (5 / 0x87); a User Name is a claim where no
listener verifies names and is refused where it cannot be verified once one
does (`gate::claimed_name_is_principal`). Checks run off the coordinator in
`auth::pool` (two workers, a queue drained inside the CONNECT deadline, four
pending checks per source address; a further CONNECT waits its turn within
the CONNECT deadline, busy 3 / 0x89 at the deadline or when as many wait as
may). The reload
event (`runtime::reload`) at SIGHUP and its total pass at start-up. Tests:
`credentials_wire`, `identity_wire`, `reload_wire`, the reconcile schedules
of `runtime_tests`.

### D

One listener per `listener` line, plus the default listener of `port` or
`bind_address`, or the local-only mode without either; TLS 1.2 and 1.3
without client certificate; the privilege drop before anything is opened;
an empty ClientID assigned `auto_id_prefix` and 128 random bits. Tests:
`listeners_wire`, `pinned_listener_alone`, the unit tests of `privileges.rs`
(an injected interface), and the drop run as root on the `dist` binary
(see the known limits of the migration guide).

### E

The common directives (`pid_file`, `include_dir`, `log_dest` file, stdout,
stderr and syslog through one bounded sink, `log_type`,
`connection_messages`, `sys_interval`, `max_packet_size`,
`message_size_limit`, `max_inflight_messages`, `check_retain_source`,
`max_queued_messages`, `max_queued_bytes 0`) and the native settings with
bounds. The store when the file names none: in memory, as Mosquitto's
default; a Mosquitto database is reported and never opened; the store's
files are created 0600. The per-session bound: `max_queued_messages` plus
twice the session's outgoing window, a reservation taken when a receiver is
chosen and released by every definitive outcome, rebuilt at recovery; the
retained replay of a SUBSCRIBE is counted and never truncated.
`persistent_client_expiration` and `max_keepalive` as Mosquitto reads them.
Tests: `directives_wire`, `queue_bound_wire`, `session_bounds_wire`,
`store_file_modes`, `mosquitto_conf`, `start_refusals`; parity
`tests/system/session_bounds_parity.py`.

## Acceptance

`tests/system/l17_acceptance.sh` runs Mosquitto's own clients
(`mosquitto_pub`, `mosquitto_sub`, `mosquitto_passwd`, `openssl s_client`)
against the configurations of `tests/system/l17/` (`home.conf`, `edge.conf`,
`dev.conf`, `minimal.conf`, `minimal-persistent.conf`, `mixed.conf`,
`bounds.conf` and the Debian package's layout `pkg/`). With
`L17_BROKER=both` it runs the same checks against Mosquitto 2.1.4 and prints
them side by side; a check whose outcome differs is a stated difference and
passes on each broker only with that broker's own outcome. All 52 checks
pass on this broker, and the 46 that apply pass on Mosquitto 2.1.4 (the six
`check-config` checks do not apply to it).

| Item of the goal | Checks that show it |
| - | - |
| An ordinary file starts unmodified | `home-start`, `edge-start`, `dev-start`, `minimal-start`, `mixed-start`, `bounds-start`, `pkg-start`, `minimal-persistent-serves`; `check-config` accepts each file alone: `home-`, `edge-`, `dev-`, `minimal-`, `minimal-persistent-`, `pkg-check-config` |
| Several listeners | `edge-tls-receives-plain` (a TLS subscriber receives a plain-TCP publication), `mixed-anonymous`, `mixed-verified` |
| TLS without client certificate | `edge-tls12`, `edge-tls13` |
| Plain TCP off loopback | `home-pubsub`, `pkg-pubsub` (the host's LAN address); `dev-not-on-lan` (a loopback listener is not reachable there) |
| `password_file` | `home-pubsub`, `home-refusals` (3.1.1 return code 5, MQTT 5 0x87), `mixed-verified`, `mixed-name-unverified` |
| `acl_file` | `edge-wide-subscription-granted`, `edge-publish-refused-not-routed`, `edge-deny`, `edge-pattern-user`, `edge-owner` |
| An empty ClientID | `home-empty-id` (MQTT 5, assigned `auto-…`) |
| Will QoS 0/1/2 | `home-will-qos0`, `dev-will-qos2` |
| Reload on SIGHUP | `home-reload-user`, `home-reload-remove-user`, `home-reload-password`, `edge-reload-rule`, `edge-reload-narrow` |
| The common directives | `home-pid-file`, `home-log-file`, `dev-log-stdout`, `home-max-queued`, `home-max-packet`, `edge-size-limit`, `home-restart` and `minimal-persistent-serves` (persistence), `minimal-persistent-store-private` (mode 0600), `minimal-pubsub` (no `persistence` line), `pkg-*` (`include_dir`), `bounds-session-expires`, `bounds-max-keepalive` |
| Mosquitto's own clients, both protocol versions | `dev-three` (3.1.1 and 5 publishers, a claimed name where none is verified), `dev-no-unverified-name-warning`, `s0-smoke` (the harness) |
| A refusal is readable | `refusal-without-usage` (the reason, without the usage text) |

### Not met, or not shown by the acceptance

- Not met: the gaps of the [migration guide](../migration-from-mosquitto.md#gaps),
  among them a non-zero Will Delay Interval and Will properties, WebSocket,
  bridges, argon2id password lines, access files that differ across
  listeners, `max_queued_bytes` other than 0, the reload of directives other
  than `allow_anonymous`, `password_file` and `acl_file`, the bound of
  `persistent_client_expiration` on a session stored before it was set
  (applied at its next connection, not at start-up), and the fixed limits
  (Receive Maximum 8, Topic Alias Maximum 0, 1 MiB of payload).
- Shown by tests but not by the acceptance script: Will QoS 1
  (`will_qos_wire`), an empty ClientID on MQTT 3.1.1 (`listeners_wire`),
  `log_dest syslog` (the sink's unit tests), the start-up warnings of a
  world-readable password or access file (`config.rs`), a store file
  made 0600 again at start-up (`config.rs`, `store_file_modes`), an
  empty ClientID judged before the credentials (`client_id_rules_wire`).
- Run outside the test suites: the privilege drop as root on the `dist`
  binary (the observations are under "Known limits" in the migration
  guide); the suites test its injected interface.
