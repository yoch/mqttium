# Migrating a Mosquitto deployment: what is open

`mqttiumd` replaces Mosquitto for one deployment profile: one or several
listeners, plain TCP on any interface or TLS without client certificate
(TLS 1.2 and 1.3), each with its own anonymous scope under
`per_listener_settings`; or a single TLS 1.3 listener with pinned client
certificates and explicit identities; MQTT 3.1.1 and 5.0, the features of
record 0049. A deployment outside that profile needs work before it can
move. This page lists that work as decisions to take. It commits to none of
them.

The list comes from the external audit of `47e1d12` against Mosquitto 2.1.4
(reports 0031 to 0034) and from the tests written after it. "Observed" is
what the audit or a test of this repository saw; nothing here was measured
on another deployment.

## How to read a row

- **Today**: what the broker does, and where it is tested or recorded.
- **Who needs it**: the configuration or the client that cannot move
  without it.
- **Decision**: the question to answer. A refusal that is a product choice
  stays a refusal until someone decides otherwise.

## Configuration

| Feature | Today | Who needs it | Decision |
| - | - | - | - |
| `password_file`, usernames and passwords | Read as Mosquitto 2.1.4 reads it: `$7$` (PBKDF2-SHA512, the `mosquitto_passwd` default) and `$6$` lines; a line Mosquitto cannot decode refuses the start, naming the line. Two refusals of its own: an `argon2id` line (the installed Mosquitto build refuses it as well) and a `$7$` count above the ceiling one CONNECT check may cost. Every credential refusal answers CONNACK 5 (3.1.1) / 0x87 (5), as Mosquitto; a check that cannot start in time answers 3 / 0x89. Without a password file, credentials are ignored and `allow_anonymous` decides. When no listener has a password file, a User Name sent is the client's user for the access rules (`%u` included) and session ownership, as Mosquitto, and, where the access file gives a name rights (a `user` section or a `%u` pattern), the start-up report warns that any client can claim any name on each listener without a password file (Mosquitto prints no such warning). As soon as one listener verifies names, a CONNECT that carries a User Name (with or without a Password) on a listener without a password file is refused with the credentials refusal, 5 / 0x87; a CONNECT without a User Name there is anonymous as before; the start-up report names each such listener and says why. A reload that adds the first password file closes the live connections that sent a name on the other listeners. Mosquitto admits the name as that user there, session and rights included; the difference is stated, its requirement: an identity is never accepted where it cannot be verified once the broker verifies identities, and never silently downgraded to anonymous (`tests/identity_wire.rs`). To remove it: give that listener the password file, or send no User Name there. The credentials are decided before anything about the Client Identifier: a client not admitted is answered 5 / 0x87 whatever its identifier, empty included (Mosquitto judges an empty identifier first: 2 / 0x80); nothing about the identifier is computed or told to a client before it is admitted. The command line's listener and the pinned-certificate listener do not offer credentials (CONNACK 4 / 0x83, as before) | Deployments that hash with argon2id, or above the iteration ceiling | Rewrite those users with `mosquitto_passwd -H sha512-pbkdf2` |
| `acl_file` | Blocking directive. Grants are native, per identity (record 0035); `preview/mosquitto-config.py` converts static per-user rules | Deployments with ACL files using patterns (`%u`, `%c`), roles or per-listener rules | Extend the converter, or read the file natively. Patterns need a grant model the broker does not have |
| Several listeners, `per_listener_settings` | Served. A bare `listener PORT` binds every interface, IPv4 and IPv6 (two sockets); a host name binds every address it resolves to at start-up. `allow_anonymous`, `password_file`, `acl_file`, `allow_zero_length_clientid` and `auto_id_prefix` belong to the listener they follow under `per_listener_settings true`. Each TLS listener has its own bound of 64 handshakes. The start-up report prints one `mqttiumd listener ADDRESS: MODE` line per socket, naming "credentials in clear" where passwords cross plain TCP (`tests/listeners_wire.rs`) | — | Done. The pinned-certificate listener stays alone and offers no other way in: combined with another listener, with `allow_anonymous true`, with a `password_file`, offering credentials or with an `acl_file` (its sessions have no user name: the file's anonymous rules would apply to every certificate, beside the identities file's topic policy), it is refused at start, naming the conflict, whether it comes from the file, from `-c` with the TLS options, or from a library caller |
| TLS without client certificate, `tls_version` | Served: TLS 1.3, and TLS 1.2 unless `tls_version tlsv1.3`. TLS 1.2 uses ECDHE AEAD suites only and resumes no session; Mosquitto also accepts CBC suites and resumes with tickets. A listener that requires client certificates accepts TLS 1.3 only (records 0035, 0036) | Clients limited to CBC suites | Kept: AEAD only and no resumption are the stronger profile |
| `user`, start as root | Started as root, the broker clears its supplementary groups, sets the group, then the user, and checks that root cannot be regained, before it opens anything (as Mosquitto 2.0). Without `user` it becomes `mosquitto`; if that account is missing it refuses to start, where Mosquitto falls back to `nobody`. A port under 1024 then needs `CAP_NET_BIND_SERVICE`, and the refusal names it. The `PUID`/`PGID` variables of Mosquitto 2.1 are not read | Packages that run Mosquitto without a `mosquitto` account | Kept: `nobody` is shared with other daemons. `PUID`/`PGID`: open |
| `persistent_client_expiration`, `max_keepalive` | Read as Mosquitto 2.1.4 reads them; a value it reads other than it shows (`1.5h` is 1 h) starts with a warning naming the value read, and a value beyond the longest finite Session Expiry Interval saturates there. `persistent_client_expiration` bounds how long a session outlives its connection: an MQTT 3.1.1 Clean Session 0 session, otherwise kept for ever, and an MQTT 5 session whose interval, from its CONNECT or a DISCONNECT, is longer; a shorter interval, or 0, is kept. Counted from the disconnection; the session and its queued messages then end by the ordinary expiry. Unlike Mosquitto, an MQTT 5 CONNACK whose interval was shortened says so (Session Expiry Interval, MQTT 5 3.2.2.3.2), and the time the broker was stopped counts within one boot of the host and not across a reboot, where Mosquitto counts wall-clock time (a clock step must not end a session early). Gap: a session stored before the directive was set gets the bound at its next connection; Mosquitto gives it the bound at start-up. A Will Delay Interval is refused (see Will), so no Will waits for a bounded session's end as in Mosquitto. `max_keepalive`: a Keep Alive above it, or 0, becomes it, announced to an MQTT 5 client as the Server Keep Alive and enforced; an MQTT 3.1.1 client, which has no means to be told, is refused with return code 2 and closed, as Mosquitto. Unlike Mosquitto, that refused CONNECT leaves no session. Neither reloads at SIGHUP (gap: Mosquitto reloads `persistent_client_expiration`, not `max_keepalive`) | Deployments that expire abandoned persistent sessions or bound Keep Alive | Decided. Reload of `persistent_client_expiration`: see SIGHUP reload below |
| WebSocket | Not offered | Browser clients | A transport beside TCP and TLS |
| Plugins, Dynamic Security | Not offered | Deployments that manage identities at run time | An administration surface. None exists |
| Bridges | Not offered | Deployments that forward between brokers | Out of the profile unless a use is named |
| `$SYS` topics | A filter on `$SYS` is granted and receives nothing | Monitoring built on `$SYS` | Publish a subset, or point monitoring at the event journal |
| MQTT 3.1 (`MQIsdp`) | Closed before CONNACK | Old devices | Product decision [#674](https://github.com/yoch/mqttium/issues/674) |

`mqttiumd check-config FILE` classifies every directive and names in
`launch_requires` what the command line must still give
([ADR 0054](decisions/0054-mosquitto-config-subset.md)).

A file that names no store starts as Mosquitto's does. Without a
`persistence` line (Mosquitto's default, `persistence false`) the store is
in memory and no file is written; `persistence true` without
`persistence_location` keeps the store in the working directory, under the
name `persistence_file` gives (Mosquitto's default `mosquitto.db`) with the
store's suffix `.mqttiumd.sqlite`; a Mosquitto database found there is
reported and never read. `--db` and `--existing-db` on the command line
name a durable store and take precedence. The start-up report says which
store is in use and where (`tests/mosquitto_conf.rs`).

The store creates its files private to the user the broker runs as, mode
0600, as Mosquitto 2.1.4 creates `mosquitto.db`: the database, its
write-ahead and shared-memory files, the writer's lock, the log store's
segments and the images it saves. An existing file keeps its mode: one that
others can read is named by a start-up warning, as an access or password
file is. Mosquitto warns of a world-readable `mosquitto.db` and its next
save writes the file again 0600; here the mode is never changed silently,
so the warning stays until the operator changes it (`chmod 0600`)
(`tests/store_file_modes.rs`).

## MQTT 5 capabilities

| Feature | Today | Who needs it | Decision |
| - | - | - | - |
| Shared subscriptions | Announced unavailable; `$share/…` from an MQTT 5 client is DISCONNECT 0x9E. In MQTT 3.1.1 it is an ordinary filter, refused in the SUBACK (0x80) | Consumers that share a load | A delivery policy among members and its durable state |
| Subscription identifiers | Announced unavailable; DISCONNECT 0xA1 | Clients that route on the identifier | Store and return the identifier per subscription |
| Topic aliases | Topic Alias Maximum 0; an alias is DISCONNECT 0x94 | Clients that send aliases without reading the CONNACK | Accept inbound aliases. The audit saw Mosquitto announce 10 |
| Receive Maximum | 8, fixed; the audit saw Mosquitto announce 20 | A 3.1.1 client with many QoS 2 exchanges in flight: up to 41 small exchanges can complete in a single burst. At a saturated packet or byte budget, a connection waiting only for an unread PUBREL closes and its persistent session can resume (record 0060) | Raise the window, make it configurable, or keep it. It sizes the exchange table and bounds a session (record 0061) |
| Maximum Packet Size | 1,048,584 bytes; the audit saw Mosquitto announce 2,000,000 | Publishers of payloads over 1 MiB | Raise `MAX_PAYLOAD` and what is sized from it |
| Empty ClientID | From a configuration file, as Mosquitto: MQTT 5 is assigned `auto_id_prefix` (`auto-`) and 128 random bits, returned in the CONNACK (0x12), never an identifier held by a session or a pending CONNECT; MQTT 3.1.1 is served with Clean Session 1 and refused with return code 2 otherwise. `allow_zero_length_clientid false` refuses it with 0x85 (Mosquitto answers 0x80; 0x85 is the specification's code for a rejected identifier). The command line without a file, and the pinned-certificate listener, refuse it as before | — | Done |

## Will

| Feature | Today | Who needs it | Decision |
| - | - | - | - |
| Will QoS 0 and 2 | Refused at CONNECT: QoS 0 with 0x83, QoS 2 with 0x9B (QoS not supported); CONNACK 3 for both in 3.1.1. Only QoS 1 is stored (record 0034) | Clients whose library defaults to a QoS 0 Will | Admit QoS 0 as a volatile Will, QoS 2 as a durable one |
| Will Delay Interval | A non-zero delay is refused | Clients that want a reconnection to cancel the Will | A durable timer per Will |
| Will properties | Refused, Message Expiry included | Clients that set Content Type or User Properties on the Will | Carry them as record 0053 does for PUBLISH |

## Operation

| Matter | Today | Who needs it | Decision |
| - | - | - | - |
| SIGHUP | Reloads the configuration file, as Mosquitto. `allow_anonymous`, `password_file` and `acl_file` take effect; any other changed directive is left as it was and named in a `restart_required` journal record; a file that cannot be read changes nothing (`policy_reload_failed`). A user the new file removes (no password line where names are verified; the anonymous principal once anonymous access is off on every listener) is closed without its Will and its sessions and pending Wills are erased; Mosquitto keeps its session (a later namesake would inherit it). A reload that adds the first password file (names become verified) treats every name that owns a session as removed, the names the new file lists included: those sessions were stored under unverified claims, so they are erased and the CONNECTs of those users wait for the end of the reload; the anonymous sessions stay. Mosquitto lets the verified user resume the session stored under the claim. A start-up cannot do the same: the store does not record whether names were verified when a session was stored, so a session stored under a claimed name before a restart with a password file that lists the name is kept for that user. A connection whose listener no longer admits its principal, or whose user's password line changed, is closed without its Will and its session kept; a line written again with the same password and a new salt closes here (a verified password is not kept in memory), not in Mosquitto. A user whose access rules narrowed stays connected. When the access rules change, every queued message its target may no longer read is purged, whoever holds it; a reload that changes only passwords purges nothing. Messages already claimed for sending to a session, at most its outgoing window, are delivered as claimed, at a reload as after a restart; everything else is judged under the rules in force when it is delivered. A CONNECT whose user the reload removes or whose access rules may have narrowed (judged for each CONNECT that arrives while the reload lasts, whether or not that user held anything when it began) and new Will publications wait for the end of the reload, a CONNECT at most until its 3 s deadline, then answered 3 / 0x89 (Server busy). Start-up applies the same rules to every stored session | A supervisor or an operator who changes users or rules without a restart | Decided |
| Durability of a DISCONNECT | Durable at the commit of the end of the session; the end of the stream is not an acknowledgement (record 0059) | Clients that rely on a Will not being published after a normal disconnection | Decided: keep. Record 0059 says what closing after the commit would cost |
| QoS 0 in bursts | Paced per connection (record 0063): live QoS 0 deliveries are queued in order within the per-connection and aggregate budgets. A required retained replay waits for room on its original connection. Up to 1,024 messages wait for a subscriber; past that the newest is dropped and counted (`qos0_dropped`, `output_saturated`). Mosquitto queues up to `max_queued_messages`, 1,000 by default | Publishers of QoS 0 bursts larger than about a thousand messages towards one slow subscriber | Decided. Raise the bound if a deployment needs more, or use QoS 1 |
| Bursts of connections on a slow disk | A CONNECT waits until the store has opened its session, and a connection without its CONNACK 3 s after it was accepted is closed (record 0022). Up to sixteen lifecycle operations of distinct clients and sessions are in flight at once, and the store commits consecutive ones as one transaction (record 0069); a take-over, a destructive Clean Start or the replacement of an expired session runs alone. Waiting openings and due session expiries take turns: while both wait, the groups are led alternately by the connections, in the order they arrived, and by the expiries, and expiries, detachments, closes and Will ends take at most twelve of the sixteen places. A CONNECT that arrives during a mass expiry therefore does not wait for the whole expiry. The durable and log stores synchronise the disk at each commit; the volatile store does not. Report 0048 measured the earlier rule, one opening at a time: at 10 ms per synchronisation, 128 clients that reconnect together needed about 2.6 s; with every `fsync` slowed to 80 ms, a burst of seventeen in log mode had two connections closed | Deployments where many clients reconnect at once, after a restart for instance, on storage that synchronises slowly | Decided: openings of distinct clients are grouped (record 0069). The time a burst needs under this rule is not stated here |
| A session holds at most eight inbound QoS 2 exchanges | The MQTT 5 Receive Maximum applies per network connection. Record 0061 separately limits persistent session resources. A session that owes eight PUBREL and publishes a new QoS 2 message is closed with `capacity_exceeded`, MQTT 5 after DISCONNECT 0x97; the publication is not acknowledged. QoS 0 and 1 are served | A device that loses its state, keeps its session and never sends the PUBREL it owes: it publishes nothing at QoS 2 until the session ends | Keep. The bound is what stops one session from holding the exchanges of every client; a client that sends its PUBREL again on reconnection never meets it |

## Policy differences a client can see

These are not gaps. Both behaviours are allowed; a client written against
one can be surprised by the other.

| Situation | This broker | Mosquitto 2.1.4, as the audit saw it |
| - | - | - |
| A PUBLISH the policy forbids | Closes the connection in 3.1.1; DISCONNECT 0x87 in MQTT 5 | Acknowledges without distributing in 3.1.1; in MQTT 5 keeps the connection, ignores QoS 0, answers 0x87 to QoS 1 and 2 |
| A subscription wider than the grants | Refused in the SUBACK | Can be granted, the deliveries filtered |
| A Will the policy forbids | CONNECT refused (5 in 3.1.1, 0x87 in 5) | CONNECT accepted; the Will is not delivered |
| Overlapping subscriptions | One copy, at the highest QoS that applies (record 0049) | Can deliver one copy per subscription |
| A DISCONNECT with reason 0x80 or 0x83 | The Will is published (record 0058) | The Will is not published |
| A PUBLISH without subscriber | PUBACK 0x10; PUBREC plain | Not compared |

## Migration decisions and current verification

The integration owner requested a product decision on each of the following
deployment requirements. The current broker profile applies until the
corresponding decision changes it.

| Deployment requirement | Current profile | Product decision |
| - | - | - |
| Session expiry override | `persistent_client_expiration` bounds the interval of every session, MQTT 3.1.1 Clean Session 0 included, and an MQTT 5 CONNACK tells the interval used (see Configuration) | [#673](https://github.com/yoch/mqttium/issues/673) |
| MQTT 3.1 clients | Listeners accept MQTT 3.1.1 and 5.0 | [#674](https://github.com/yoch/mqttium/issues/674) |
| Per-client byte budgets and retained scale | `max_queued_bytes` other than 0 refuses to start: this version bounds the number of messages a session queues (`max_queued_messages`), not their payload bytes, which Mosquitto bounds by a rule of its own that is not built here. `max_queued_bytes 0`, Mosquitto's default, is accepted. `max_inflight_bytes` is not read and refuses to start. The retained inventory allows 4,096 topics and 64 MiB | [#675](https://github.com/yoch/mqttium/issues/675) |
| SIGHUP reload | Reloads the access directives; the others need a restart (see Operation). Gap: `persistent_client_expiration`, which Mosquitto reloads (a session disconnected after the reload takes the new value); `max_keepalive` Mosquitto 2.1.4 does not reload either, whatever its manual says | [#676](https://github.com/yoch/mqttium/issues/676) |
| Configurable TLS suites | TLS 1.3 with the library's suites | [#677](https://github.com/yoch/mqttium/issues/677) |
| HTTP service and distributed image inventory | No HTTP listener. The release inventory requires an identified image digest | [#678](https://github.com/yoch/mqttium/issues/678) |

The differential bench uses Mosquitto 2.1.4. Its restart cases preserve
each broker's own data and exercise the reference's SQLite plugin.
The listener checks use a shared certificate authority, static read/write
grants and two application identities. Password-file authentication is
exercised on Mosquitto. The same directive blocks migration to mqttiumd.
[Compatibility matrix](../tests/compat/MATRIX.md) · [Listener checks](../tests/compat/listener_profiles.py)
