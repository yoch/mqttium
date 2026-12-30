# Migrating from Mosquitto 2.1.4

`mqttiumd` starts from an ordinary `mosquitto.conf`:

```bash
mqttiumd check-config /etc/mosquitto/mosquitto.conf   # every directive classified, in JSON
mqttiumd -c /etc/mosquitto/mosquitto.conf
```

`check-config` gives each directive one status (`equivalent`, `translated`,
`restart_required` or `blocking`) with its reason, the start-up warnings,
and `launch_requires`, what the command line must still give
([ADR 0054](decisions/0054-mosquitto-config-subset.md)). A `blocking`
directive refuses the start. It also loads the certificate and the key of
each TLS listener as the start does, and refuses what the start refuses, such
as a key that is not that of the certificate: run it with the rights of the
account that the broker runs as. The reference is Mosquitto 2.1.4. Its
behaviours below were observed on it, by `tests/system/l17_acceptance.sh`
(`L17_BROKER=both` prints the two brokers side by side), the parity scripts
`tests/system/l17_acl.py` and `tests/system/session_bounds_parity.py`, and
the [compatibility matrix](../tests/compat/MATRIX.md), except where a row
cites its manual.

This page has six parts: what works unmodified, the stated differences
(each with the requirement that forces it), the gaps (what Mosquitto does
and this version does not), the refusals to start, the start-up report, and
the known limits.

## What works unmodified

As Mosquitto 2.1.4 unless a row of [stated differences](#stated-differences)
or [gaps](#gaps) is named.

A comment may follow a value on its line where Mosquitto stops reading: after
`true`, `false`, a number, or one word such as `stdout` or `mqtt`, and after
the port or the address of a `listener`. Elsewhere `#` is part of the value, as
in a path or a name.

| Family | Directives | Behaviour |
| - | - | - |
| Listeners | `listener PORT [ADDRESS\|HOST]`, `port`, `bind_address`, `protocol mqtt`, `per_listener_settings`, `max_connections`, `listener_allow_anonymous`, `accept_protocol_versions`, `socket_domain` | No listener at all: 1883 on 127.0.0.1 and ::1, anonymous clients allowed. A bare `listener PORT` binds every interface, IPv4 and IPv6; a host name binds every address it resolves to at start-up. `socket_domain ipv4` (or `ipv6`) leaves both the addresses of that family; it refuses the start under a listener whose address is of the other. On a `listener`, anonymous clients need `allow_anonymous true`; a listener with neither a password file nor anonymous access starts and refuses everybody. `per_listener_settings true` scopes `allow_anonymous`, `password_file`, `acl_file`, `allow_zero_length_clientid` and `auto_id_prefix` to the listener they follow: the one that the same file names last, by `listener`, `port` or `bind_address`, so that a rule is refused in an included file, or in the main one, above the first of these lines; it must precede them. `listener_allow_anonymous` decides for the listener that it follows, whatever `per_listener_settings` says and wherever `allow_anonymous` stands; two lines about one listener that contradict each other refuse the start, where Mosquitto keeps the last. `accept_protocol_versions` names the versions that a listener serves, 4 (MQTT 3.1.1) and 5: a CONNECT of the other is refused with return code 1, or 0x84 in MQTT 5; 3 is accepted beside them with a warning, since [MQTT 3.1](#gaps) is not served. `max_connections` belongs to its listener: with that many connections open on it, the next one is taken and closed at once without a byte (`connection_refused` with `listener_connection_limit` in the journal), and a new one is served when one ends; `-1` leaves only the limit of the broker (`global_max_connections`). The connections need open files, 4,137 for 4,096 on one address: the start raises the soft limit to the hard limit (systemd `LimitNOFILE=`), which bounds them |
| TLS | `certfile`, `keyfile`, `cafile`, `tls_version`, `require_certificate false`, `use_identity_as_username false`, `use_subject_as_username false` | TLS 1.3, and TLS 1.2 unless `tls_version tlsv1.3`, without client certificate; clients authenticate in MQTT. See [TLS suites](#stated-differences) |
| WebSocket | `protocol websockets`, `websockets_origin`, `packet_buffer_size` or `websockets_headers_size`, `websockets_log_level` | The clients of that listener speak MQTT 3.1.1 and MQTT 5 over WebSocket, `ws://` without a certificate and `wss://` with one, on any path of the address. `packet_buffer_size` (256 to 65,535, 4,096 by default) bounds the request that opens a connection, for all the listeners; the other buffers have their own sizes. `websockets_log_level` has no effect: `log_type` says what is written. See [the origin of a request](#stated-differences) and [its listeners](product-tcp.md#mqtt-over-websocket) |
| Passwords | `password_file`, `allow_anonymous`; the plugin form `plugin …/mosquitto_password_file.so` with `plugin_opt_password_file` | The file `mosquitto_passwd` writes: `$7$` (PBKDF2-SHA512, its default) and `$6$` lines. An empty User Name or Password counts as absent; without a password file, credentials are ignored and `allow_anonymous` decides; with one, a User Name without a Password is refused and a User Name with a Password is checked. Every credential refusal answers CONNACK 5 (3.1.1) / 0x87 (MQTT 5), unknown user and wrong password alike; a check that is not made within the CONNECT timeout answers 3 / 0x89. At most 4 checks of one source address are queued or run at once (`mqttiumd_auth_per_source`, 1 to 64), and its further CONNECTs wait their turn: clients that connect together from one address (a gateway, a NAT, a script starting several clients) are served one after the other. With 64 CONNECTs of one address waiting (more with a higher setting), its next one is answered 3 / 0x89 at once and must be sent again; so is any CONNECT once the addresses together fill what may wait ([product guide](product-tcp.md)). When no listener has a password file, a User Name sent is a claim: it is the client's user for the access rules (`%u` included) and for session ownership |
| Access rules | `acl_file`; the plugin form `plugin …/mosquitto_acl_file.so` with `plugin_opt_acl_file`; `check_retain_source` | The client's own section decides first, then the patterns (`%u`, `%c`), `deny` included. Every SUBSCRIBE is granted; the read right is checked for each message. A PUBLISH without the write right, or on `$SYS/…` (except `$SYS/broker/connection/+/state`) or `$share/…` with or without an access file, is not stored or routed and the connection stays: MQTT 5 PUBACK or PUBREC 0x87, MQTT 3.1.1 the plain acknowledgement. A Will its owner may not write is accepted at CONNECT and not published. The retained replay serves what the subscriber may read and, with `check_retain_source true` (the default), what its producer may still write. Record [0081](decisions/0081-access-rules.md) |
| Client identifiers | `allow_zero_length_clientid`, `auto_id_prefix`, `listener_auto_id_prefix` | An empty ClientID: MQTT 5 is assigned `auto_id_prefix` (`auto-`) and 128 random bits, returned in the CONNACK, never an identifier held by a session or a pending CONNECT; MQTT 3.1.1 is served with Clean Session 1 and refused with return code 2 otherwise. As in Mosquitto, these rules, which read only the CONNECT and the listener's settings, are judged before the credentials, and before a password check is queued: a zero-byte ClientID refused by them gets 2 / 0x85 whatever the credentials (MQTT 3.1.1 MQTT-3.1.3-8), costs no password check and is never answered busy (3 / 0x89); what reads stored state (the identifier assigned, a session's owner) is decided only for a client the credentials admit |
| Sessions and queues | `max_queued_messages`, `max_queued_bytes 0`, `max_inflight_messages`, `persistent_client_expiration`, `max_keepalive`, `max_qos 2`, `retain_available true` | `max_queued_messages` (default 1,000; 0: no bound) is an admission threshold, not a hard maximum: a new QoS 1/2 message skips a session that holds `max_queued_messages` plus twice its outgoing window QoS 1/2 messages or more (`max_queued_messages` alone while it has no connection; every unfinished QoS 1/2 delivery of the session counts, in flight included); the publication goes on for its other receivers, its publisher is answered as usual, and a `session_queue_dropped` record is written. A SUBSCRIBE's retained replay is never truncated and may take a session past the threshold, a disconnection lowers it without removing what is already queued, and such a session takes no new message until it is below. `max_inflight_messages` (default 20; 0, or more than 256: 256) governs both directions, as there: the messages at QoS 1 and 2 that a client may send before their end, announced to an MQTT 5 client as the Receive Maximum, and those an MQTT 3.1.1 client is sent; an MQTT 5 client's own Receive Maximum is its outgoing window. `persistent_client_expiration` bounds how long a session outlives its connection (an MQTT 3.1.1 Clean Session 0 session, an MQTT 5 session whose interval, from its CONNECT or a DISCONNECT, is longer), counted from the disconnection; a value Mosquitto reads other than it shows (`1.5h` is 1 h) starts with a warning. `max_keepalive`: a Keep Alive above it, or 0, becomes it, sent to an MQTT 5 client as Server Keep Alive; an MQTT 3.1.1 client asking more, or 0, is refused with return code 2 |
| Limits | `global_max_clients`, `global_max_connections`, `message_size_limit`, `max_packet_size`, `max_topic_alias` | `global_max_clients` (1 to 1,000,000) bounds the sessions, connected or stored, and the connections with them; without it, or at `-1`, 25,000 for each GiB of the memory, from 4,096 to 100,000. `global_max_connections` (1 to 1,000,000) bounds the connections of all the listeners; without it, or at `-1`, as many as the sessions, fewer where the open files or an eighth of the memory do not allow them. `message_size_limit` (at most 1,048,576) is checked per PUBLISH and not announced: a larger message is answered (see [0x97](#stated-differences)), not routed, and the connection stays. `max_packet_size` (20 to 1,048,584) is announced in every MQTT 5 CONNACK, assigned ClientID included; a larger packet closes the connection (MQTT 5: DISCONNECT 0x95). `max_topic_alias` (0 to 65,535, of the listener it follows, 10 by default) is the Topic Alias Maximum announced there, 0 to allow none; the topics that all the clients could keep, twice for each, have an eighth of the memory: the default is lowered to that, and a written value that needs more refuses to start |
| Logging | `log_dest file\|stdout\|stderr\|syslog\|topic\|none`, `log_type`, `log_facility`, `log_timestamp`, `log_timestamp_format`, `connection_messages` | Without `log_dest`, standard error. `log_dest none` removes the destinations written before it and those written after it are used, as in Mosquitto; with no destination after it, no record is written anywhere, the journal beside the store included (the start-up report on standard error stays). `log_dest file PATH` is the journal file (created 0600); `stdout`, `stderr` and `syslog` (a datagram to `/dev/log`, facility `daemon`, or `local0` to `local7` from `log_facility`) receive it through a bounded queue of 4,096 lines that never makes the broker wait: what it cannot hold is dropped, counted and announced. `topic` publishes the records under `$SYS/broker/log/`, at QoS 0 and not at QoS 2, on `E`, `W`, `N` and `I` ([details](product-tcp.md#the-topics-of-the-broker-sys)); nothing is published on `M/subscribe` and `M/unsubscribe`. `log_type error\|warning\|notice\|information` is the `ops` level; `debug\|all` write every record. With any of them the broker goes on when the journal file is slow or refuses its lines; `mqttiumd_event_level audit` asks for the contrary, that nothing goes on without its record. `subscribe\|unsubscribe\|websockets` is the `ops` level too, with a warning at the start: no record names a subscription, and the connections over WebSocket are written as all the others. `log_type none` takes back the `log_type` lines above it: with none below it, no record is written anywhere. `connection_messages false` counts connections instead of writing them. `log_timestamp` (on by default, as in Mosquitto) gives every record a `time` member, the wall clock in RFC 3339 UTC with microseconds; `log_timestamp false` removes it. `log_timestamp_format` is accepted and not applied, with a warning at the start. The records are [JSON lines](#stated-differences) |
| Statistics | `sys_interval` | The topics under `$SYS/broker/`, with Mosquitto's names and forms, read every `sys_interval` seconds (10 by default; 0: there are none). A filter that begins with a wildcard does not match them, and the access rules say who reads them, as for any topic: without an access file, every client may. See [`$SYS` topics](#stated-differences) and the [list](product-tcp.md#the-topics-of-the-broker-sys) |
| Process | `user`, `pid_file`, `include_dir` | Started as root, the broker clears its supplementary groups, sets the group, then the user (`user`, by default `mosquitto`), and checks that root cannot be regained, before it opens anything; not started as root, `user` has no effect. `pid_file` is written after that drop, as the user it left, once the listeners are bound, and removed at exit if it still holds the broker's process identifier; a directory that user cannot write refuses the start, and so does a `pid_file` naming a file the broker manages (the store or one of its files, the journal or its previous segment, the password or access file, a Mosquitto database found beside the store). The configuration file and the files it names must be readable by the account the broker drops to, otherwise a reload fails and is reported (`policy_reload_failed`). `include_dir` reads the directory's `*.conf` files in lexicographic order (one level, at most 64 files); `per_listener_settings` scoping continues across them |
| Persistence | `persistence` (or `retained_persistence`, its other name), `persistence_location`, `persistence_file`, `autosave_interval` | No `persistence` line (or `persistence false`): the store is in memory and no file is written. `persistence true`: a durable store that commits each change before it is acknowledged (`autosave_interval` is accepted and has no effect). Its file is `mqttiumd.sqlite`, or `<persistence_file>.mqttiumd.sqlite` with `persistence_file`, in `persistence_location` or, without one, in the working directory. The journal goes beside it (the store's name with `.events.jsonl` in place of `.sqlite`) unless `log_dest file` names one or `log_dest none` is written. `--db` and `--existing-db` on the command line name a durable store and take precedence, whatever `persistence` says; an existing store (`--existing-db`) with the volatile store without snapshots is refused, as it would be read and never saved. The journal, either of its segments, may not take the name of the store's files, the password or access file or a Mosquitto database found beside the store, nor the store that of the last three: the start is refused before anything is written. The store creates its files 0600 (database, write-ahead and shared-memory files, lock, log and next log); at start-up, as the user the broker runs as, an existing one with a wider mode is made 0600 again, as Mosquitto makes `mosquitto.db` 0600 again at its next save, and the start-up report and a `store_file_mode_tightened` journal record name each file changed and its former mode; a file the broker cannot change (not its owner) keeps its mode and, when others can read it, a start-up warning. See [the store](#stated-differences) |
| Reload | SIGHUP | A journal file that `logrotate` moved is left for a new one at its path (see the [product guide](product-tcp.md#signals)). The configuration file is read again. `allow_anonymous`, `listener_allow_anonymous`, `password_file` and `acl_file` take effect, and the certificate and key of each TLS listener are [read again](#certificates-read-again); a changed directive of any other family is left as it was and named in a `restart_required` journal record (see [gaps](#gaps)); a file that cannot be read changes nothing (`policy_reload_failed`). An added user connects. A removed user's connections close without their Will. A connection whose user's password line changed closes without its Will, its session kept. A user whose rules narrowed stays connected and no longer receives what it lost: when the rules change, every stored message its target may no longer read is purged, and a live QoS 0 message that waits is judged again as it leaves; those already being sent finish (at most 240 messages at QoS 0), and so does every QoS 1 or 2 message that has its Packet Identifier, sent or not: at most the session's outgoing window and as many more, 8 at least and 256 at most. A CONNECT whose user the reload removes or may narrow waits for the end of the reload, at most until its 3 s deadline, then is answered 3 / 0x89. Start-up applies the same rules to every stored session |
| Bridges of another Mosquitto | None here: that broker has the `connection` lines, with or without `try_private` and at any `bridge_protocol_version` but `mqttv31` | Its bridge connects as any client does. At MQTT 3.1.1 it says that it is a bridge (`try_private`, on by default) and gets what Mosquitto gives it: the messages it publishes do not come back to it, and a live message keeps its RETAIN flag, so that both brokers hold the same retained messages. This broker opens no bridge itself ([gaps](#gaps)) |
| Command line | `-c`, `-d`, `-h`, `-p`, `-q`, `-v`, `--test-config`, `--version`, and their long names | As there, with or without a file ([details](product-tcp.md#mosquittos-command-line)). `-v` is `log_type all` |
| Other signals | SIGUSR1, SIGUSR2, SIGRTMIN | SIGUSR1, on which Mosquitto writes its database, writes an image of the store where one waits (`mqttiumd_storage_mode volatile` with snapshots); with `persistence true` each change is already on the disk and the journal says so (`save_without_effect`). SIGUSR2, on which Mosquitto prints its subscriptions, leaves one record (`signal_not_served`). SIGRTMIN opens the journal's file again, as there. See [the product guide](product-tcp.md#signals), and what may be copied after SIGUSR1 |
| Lines that change nothing | The value of the default: `queue_qos0_messages false`, `upgrade_outgoing_qos false`, `use_username_as_clientid false`, `enable_control_api false`, `disable_client_cert_date_checks false`, `proxy_protocol_v2_require_tls false`, `max_inflight_bytes 0`, `memory_limit 0`, `require_certificate false`. Any value: `set_tcp_nodelay`, `allow_duplicate_messages`, `autosave_on_changes`, `max_topic_alias_broker`, `retry_interval`, `dhparamfile`; `crlfile` and `capath` on a listener that asks for no client certificate | The broker does what the line asks for, or the line has no effect on it, and then a [warning](#start-up-report) at the start says what the broker does |

### Around the configuration file

What signals Mosquitto by its name, or gives it a file, must know this broker.
Under systemd, with the unit
[`mqttiumd.service`](../service/mqttiumd.service):

- **The account.** The unit runs the broker as `mqttiumd`, whatever `user`
  says. The files that the configuration names (`keyfile`, `password_file`,
  `acl_file`) belong to `mosquitto`, often with mode 0600, and the broker then
  refuses to start. Either copy
  [`mosquitto-paths.conf`](../service/mosquitto-paths.conf) where its first lines
  say: the broker runs as `mosquitto`, in its folders, and nothing changes
  owner. Or give each of these files away, as in
  `chown mqttiumd: /etc/mosquitto/certs/server.key`, and name folders of
  `mqttiumd` in `persistence_location`, `log_dest file` and `pid_file`: the unit
  lets the broker write nowhere else.
- **`logrotate`.** In `/etc/logrotate.d/mosquitto`, the lines between
  `postrotate` and `endscript` ask Mosquitto alone. Without a signal, the broker
  goes on writing to the file that was moved. Replace them with these:

  ```sh
  if systemctl --quiet is-active mqttiumd; then
      systemctl kill --kill-whom=main --signal=SIGRTMIN mqttiumd
  fi
  ```

- **The renewal of certificates.** In the script for certbot that comes with
  Mosquitto (`mosquitto-copy.sh`), the last command, `pkill -HUP -x mosquitto`,
  does not find this broker. Replace it with `systemctl reload mqttiumd`.
  Without `mosquitto-paths.conf`, its `chown mosquitto:` becomes
  `chown mqttiumd:`. See also [the script given
  here](#certificates-read-again).

Without systemd, `kill -HUP` with the process number that `pid_file` holds sends
the same signal.

### In a container

[`container/Dockerfile`](../container/Dockerfile) makes an image that takes the
place of `eclipse-mosquitto`: the folders `/mosquitto/config`, `/mosquitto/data`
and `/mosquitto/log`, the account `mosquitto` (1883), `PUID` and `PGID`, the file
`/mosquitto-no-auth.conf`, a command that begins with `mosquitto`, and the clients
`mosquitto_pub`, `mosquitto_sub` and `mosquitto_rr` for a health check. No image is
published yet. From the folder `mqttiumd`:

```bash
docker build -f container/Dockerfile -t mqttiumd .
docker run -p 1883:1883 -v "$PWD/config:/mosquitto/config" -v mqtt-data:/mosquitto/data mqttiumd
```

- Without a configuration of yours, the image serves port 1883 to all without a
  password, as Mosquitto's does since 2.1. It has no web page on port 9883: the
  file of Mosquitto's image serves as it is, and the start says that this port is
  not opened.
- `mosquitto_passwd` is not in it: write the password file with Mosquitto's image.
- Docker kills a container 10 s after it asked it to stop. Give a longer time
  (`stop_grace_period`) where [the stop](product-tcp.md#stopping-the-broker) has
  much to write; with `persistence true`, a broker that is killed loses nothing that
  it acknowledged, and its next start is longer.
- The broker counts the memory limit of the container, not that of the machine.

## Stated differences

Each row is a behaviour of this broker that differs from Mosquitto 2.1.4,
with the requirement that forces it.

| Difference | Mosquitto 2.1.4 | This broker | Requirement | What the operator or client sees |
| - | - | - | - | - |
| Payload over `message_size_limit` | PUBACK/PUBREC 0x95; its own client reports a protocol error and disconnects | PUBACK/PUBREC 0x97 (Quota exceeded); QoS 0 dropped; not routed; the connection stays | Conformity: 0x95 is not a PUBACK or PUBREC reason code (MQTT 5 §3.4.2.1, §3.5.2.1) | `mosquitto_pub -d` prints `RC:151`; MQTT 3.1.1 gets the plain acknowledgement. The journal counts the messages refused as `publish_refused` |
| Session ownership | Another user who presents the ClientID resumes or erases the stored session | A session belongs to the user of the CONNECT that created it (anonymous clients share one owner); another user's CONNECT of that ClientID is refused before any change, Clean Start included | Conformity to the access rules a password file implies: no user reads or erases another user's queued messages | CONNACK 5 / 0x87 |
| A removed user's sessions | A user removed at a reload is disconnected; its stored session is kept, and a later user of that name inherits it | Its connections close without their Will; its sessions and pending Wills are erased. Anonymous access turned off on every listener removes the anonymous sessions likewise | Higher standard: an account created again later inherits nothing, and no abandoned queue grows | `policy_reload_started` counts `revoked_sessions`; the session is gone (Session Present 0) |
| A User Name where it cannot be verified | Admitted as that user, session and rights included | Once any listener has a password file, a CONNECT carrying a User Name on a listener without one is refused; without a User Name it is anonymous | Higher standard: an identity is never accepted where it cannot be verified, nor silently downgraded to anonymous | CONNACK 5 / 0x87; the start-up report names each such listener |
| A reload that makes names verified | The verified user resumes the session stored under the claimed name | The first password file a reload adds treats every name that owns a session as removed, the names the new file lists included: those sessions are erased, the connections that sent a name on the other listeners close, anonymous sessions stay | Same requirement: a session stored under an unverified claim is never handed to a verified user | Session Present 0 for those users. A restart does not do the same: see [known limits](#known-limits) |
| Session Expiry Interval shortened by `persistent_client_expiration` | Sends nothing | The MQTT 5 CONNACK carries the Session Expiry Interval used | Conformity: MQTT 5 §3.2.2.3.2 (the server tells the client the interval when it differs) | CONNACK property 0x11 |
| A CONNECT the broker cannot serve in time | No budget between a CONNECT and its CONNACK | From the instant it takes a CONNECT, the broker's work for it (password check, reload hold, session open) has the CONNECT timeout, 3 s by default, until its CONNACK enters the connection's output, extended once by a fixed 2 s when a live connection of its ClientID is selected for closure (the total measured from the take, no part of it reserved for the store); it is judged at the start of the broker's first turn past it, and a CONNECT past it is never advanced. A busy or refusal CONNACK already queued is flushed, never cancelled by a later policy reload; a success CONNACK already queued makes an established connection, which a reload may still close. One for which no takeover began at any point of the attempt (no live connection of its ClientID selected for closure) and that the broker can still withdraw (its check or its verdict, a reload hold, the Will lookup of its ClientID or its session open still waiting in the broker, unplanned or put back from its plan before the owner took it) is answered busy, and nothing of it is stored. The busy answer is a decision, journalled first: when its CONNACK exceeds an MQTT 5 client's Maximum Packet Size or cannot be queued, the connection is closed `server_busy` without a byte of it; a transport that accepted it may fail after a partial write. One whose takeover began, or whose open was planned or may still commit, or whose answer was decided and not yet queued, is closed without a CONNACK and its open completed in the background | Conformity: no refusal while the session open may still take effect (MQTT 5 §3.1.4 and §3.2.2.2, MQTT 3.1.1 §3.2.2.3) | CONNACK 3 / 0x89, Session Present 0, then the close, journalled `connect_busy` and `connection_closed` with code `server_busy` (that close counted, not written, with `connection_messages false`); or the same `server_busy` close without a CONNACK when it cannot be sent; or a close with no CONNACK, journalled `connection_closed` with code `connect_deadline`. Either way the client connects again |
| A refused CONNECT | An MQTT 3.1.1 CONNECT refused by `max_keepalive` leaves a session | Leaves nothing | Conformity: MQTT 3.1.1 §3.1.4, the session is processed only after the CONNECT is accepted | The next CONNECT gets Session Present 0 |
| Session deadlines across a stop | Counted in wall-clock time | The time the broker was stopped counts within one boot of the host, not across a reboot | Higher standard: a step of the wall clock never ends a session early | After a reboot a finite session lasts longer by the time the host was down |
| `allow_zero_length_clientid false` | MQTT 5 reason 0x80 | MQTT 5 reason 0x85 (Client Identifier not valid) | Conformity: the specification's code for a refused identifier (MQTT 5 §3.2.2.2) | MQTT 3.1.1: return code 2 on both |
| A password line written again with the same password | The client stays connected | Its connections close without their Will, the session kept | Higher standard: a verified password is not kept in memory, so a new salt cannot be told from a new password | The client reconnects |
| A NUL byte in the access file | The line is silently cut there | The file is refused | Higher standard: no access rule is shortened without notice | The start, or the reload, is refused naming the line |
| DISCONNECT with reason 0x80 or 0x83 | The Will is not published | The Will is published | Conformity: MQTT-3.14.4-3, only reason 0x00 discards the Will (record [0058](decisions/0058-client-disconnect-reasons-and-tls-close-notify.md)) | The Will message |
| Overlapping subscriptions | Can deliver one copy per matching subscription | One copy, at the highest QoS granted | Conformity: the delivery MQTT-3.3.4-2 / MQTT-3.3.5-1 require; further copies are optional (record [0049](decisions/0049-functional-compatibility.md)) | One message where Mosquitto may send several |
| Retained messages at the queue bound | A SUBSCRIBE's retained messages beyond `max_queued_messages` are dropped | The retained replay is always complete; it may take a session past its bound by the replay's own size | Conformity: MQTT-3.3.1-9 (MQTT 5) and MQTT-3.3.1-6 (3.1.1), the matching retained messages must be sent | Every matching retained message |
| TLS without client certificate | Also CBC suites; resumes sessions with tickets | ECDHE with AEAD suites only (AES-GCM, ChaCha20-Poly1305); no session resumption, no ticket, no early data | Higher standard: AEAD suites only, as RFC 9325 (BCP 195) recommends; no session state kept by the server | A client limited to CBC suites fails its handshake |
| Origin and subprotocol of a WebSocket request | With `websockets_origin` and its own WebSocket code, a request is allowed when its `Origin` is the beginning of one of the origins, or when it has none (built with libwebsockets, it compares as this broker does). The subprotocols `mqtt` and `mqttv3.1` are taken | The `Origin` must be there and be one of the origins, exactly. The subprotocol must be `mqtt`; the others offered with it are passed over | Higher standard for the origin: `http://a` does not stand for `http://a.example`. Conformity for the subprotocol: MQTT-6.0.0-4 | HTTP 403 for the origin and 400 for the subprotocol, and `connection_closed` with `ws_origin_not_allowed` or `ws_subprotocol` |
| A second instance with the same `pid_file` | Writes its identifier over the first one's and removes the file as it fails to bind | Fails on its bind and never touches the file; the file is removed at exit only while it holds the process's own identifier | Higher standard: a process never replaces nor removes what another running process wrote | The first instance's `pid_file` stays |
| Started as root with no `mosquitto` account | Runs as `nobody` | Refuses to start | Higher standard: `nobody` is shared with other daemons, so the files the broker creates would not be its alone | The message under [refusals](#refusals-to-start) |
| The store is its own file | Reads and writes `mosquitto.db` | The store is `mqttiumd.sqlite` (`<persistence_file>.mqttiumd.sqlite` with `persistence_file`) in its own format; a Mosquitto database found where Mosquitto would read it is never opened nor modified | Requirement: another program's data is never read in a format it does not define nor put at risk; an import is not part of this version | Nothing is imported from it; a start-up warning and a `mosquitto_db_found` journal record say so |
| Logs | Text lines, with a timestamp prefix when `log_timestamp` is on, formatted by `log_timestamp_format` | JSON lines, one typed record each; every record is offered to every destination as the same line, and a destination whose queue of 4,096 lines is full or whose write fails loses its own copy (drops counted, their announcement best effort once the destination accepts lines again); a gap in `seq` alone does not show a loss, since a failed change of journal segment at `audit`, or a last record that the file refused, also leaves one; a journal file that is slow or refuses its lines (a full disk) neither holds the broker nor ends the run, whatever `log_type` says: the lines wait in a queue of 1 MiB (`mqttiumd_events_queue_bytes`), the other destinations, or standard error, are warned, the file is tried again once a second, and a record says how many lines it lacks and since when, while with `mqttiumd_event_level audit` the broker waits for its file and the run ends with `events_unavailable` when it refuses a line; in a record too long for its line, each text (a ClientID, a path) is cut to its first 256 characters and named in `details.shortened`; and without a journal file two destinations can receive records in different orders, each put in order by `seq` once collected. Each record's `seq` is its order; with `log_timestamp` on (the default) it also carries `time`, the wall clock read once for it under the lock that gives it its sequence number (a rotation marker reads none: it carries the time of the record that caused it), as RFC 3339 UTC with microseconds at a fixed width (`2026-12-19T21:57:45.161840Z`): ordered by `seq` and by `time` the records agree unless the wall clock steps back, and `time` can step. `log_timestamp_format` is accepted and not applied: the time is always RFC 3339 UTC. Every record valid under the preceding product-event schema remains valid under the current one, but a reader that checks records against an earlier copy of the closed schema refuses a record with `time`: upgrade validating readers first. For identical fields, `pid` and `seq`, `log_timestamp false` keeps the earlier line encoding; turning `time` off removes only this incompatibility. `log_type all` writes every internal record. A start begins a new journal file and keeps the one before it alone, as `.previous`, where Mosquitto adds to its file: `log_dest syslog` keeps them all | Requirement: the journal is the broker's typed event record (record [0067](decisions/0067-bounded-operational-event-details.md)), one format for every destination | Tools that parse Mosquitto's text lines need another parser |
| 25,000 stored sessions for each GiB of the memory, from 4,096 to 100,000 | No limit on stored sessions unless `global_max_clients` sets one | Once so many sessions are stored, every CONNECT that needs a session is refused, a clean session included (MQTT 5 0x97, MQTT 3.1.1 return code 3) | `global_max_clients` | `session_refused` with `lifecycle_rejected_certain`. Clients that change their ClientID at each connection fill the table unless `persistent_client_expiration` removes their sessions |
| 100,000 retained topics | No limit on their number | A message at QoS 1 or 2 that would retain a further topic is refused: MQTT 5 PUBACK or PUBREC 0x97, MQTT 3.1.1 the connection is closed without a packet. A topic already retained is still replaced or cleared | `mqttiumd_max_retained_messages`, 1,000,000 at most, with `mqttiumd_max_stored_messages`, seven eighths of which bound it | A site with more must raise both before it moves. An MQTT 3.1.1 client sends the refused message again each time it comes back and is closed again (`connection_closed` with `capacity_exceeded`): nothing it publishes behind that message passes. On the Mosquitto in service, `$SYS/broker/retained messages/count` gives their number, its own `$SYS` topics included |
| 10 stored messages in the broker for each client of `global_max_clients`, 180,000 at least | No limit on their number in the broker: `max_queued_messages` counts those of one client | A message counts once for each receiver that gets it at QoS 1 or 2, if its session outlives its connection, or that is absent, a retained one and a Will once; seven eighths of the places are for the messages, the last for the Wills. Past that, a QoS 1 or 2 message is refused: MQTT 5 PUBACK or PUBREC 0x97, MQTT 3.1.1 the connection is closed without a packet | `mqttiumd_max_stored_messages`; `mqttiumd_stored_messages_limit` for their bytes | MQTT 3.1.1: `connection_closed` with `capacity_exceeded`, again each time the client sends the message again. MQTT 5: the reason code; no journal record names the refusal. With 1,000,000 places, 875 absent clients with 1,000 messages each are enough |
| 6 % of the memory for the messages at QoS 1 and 2 of the clean sessions | No limit on their bytes unless `memory_limit` sets one | Never stored, whatever `persistence` says. When they fill it, the publisher of the next one waits for its acknowledgement; a client that takes nothing for 2 s loses the messages that it was not sent | `mqttiumd_clean_session_messages_limit` | `session_queue_dropped` for the messages lost, and `connection_closed` with `write_room_needed` if those already sent to the client fill it |
| 5 subscriptions in the broker for each client of `global_max_clients`, 20,480 at least; 10,000 for one client | No limit | Past either, a SUBSCRIBE is refused (MQTT 5 0x97, MQTT 3.1.1 0x80) | `mqttiumd_max_subscriptions`; `mqttiumd_max_subscriptions_per_client` | The SUBACK code; no journal record names the refusal |
| A relative path in the file (`password_file`, `acl_file`, `certfile`, `persistence_location`, `include_dir` …) | Read from the directory in which the broker was started | Read from the directory of the file that names it | Operation: the same files are read whoever starts the broker, and wherever | A path that worked from the working directory only refuses the start and is printed in full |

## Gaps

What Mosquitto 2.1.4 does and this version does not, with no requirement
behind it. Each refusal is quoted under [refusals to start](#refusals-to-start).

| Gap | Mosquitto 2.1.4 | Here |
| - | - | - |
| State and files over HTTP | `protocol http_api`, `http_dir` | A listener with `protocol http_api` is not opened, whatever its other lines say: the other listeners serve, and the start says it. Refuses to start when no listener is left, and for `http_dir` on any other: a web server gives the files. The state is under [`$SYS`](product-tcp.md#the-topics-of-the-broker-sys) |
| Bridges | `connection`, `address`, `topic`, `bridge_*` | Refuses to start |
| argon2id password lines | Read when built with argon2 (the Debian build of 2.1.4 is not) | Refuses to start, naming the line; rewrite the user with `mosquitto_passwd -H sha512-pbkdf2`. A `$7$` line above 300,000 iterations, the cost one CONNECT check may take, is refused too |
| Access files that differ across listeners | Each listener's own `acl_file` under `per_listener_settings true`; the rules of the listener a client last connected through apply | Refuses to start when the listeners do not all name the same `acl_file` (or none); `check-config` reports the same refusal |
| `max_queued_bytes` other than 0 | Bounds the payload bytes a session queues | Refuses to start; only the number of messages is bounded ([#675](https://github.com/yoch/mqttium/issues/675)) |
| Long ClientID | Up to 65,535 bytes | Up to `mqttiumd_max_client_id_bytes`, 1,024 by default and 65,535 at most; a longer one refuses the CONNECT (MQTT 5 0x85, MQTT 3.1.1 return code 2) |
| Long topic or filter | Up to 65,535 bytes | Up to `mqttiumd_max_topic_bytes`, 1,024 by default and 65,535 at most. A PUBLISH with a longer topic closes the connection (MQTT 5: DISCONNECT 0x90), a longer Will topic refuses the CONNECT (MQTT 5 0x90, MQTT 3.1.1 return code 3), and a longer filter is refused in the SUBACK (MQTT 5 0x97, MQTT 3.1.1 0x80), the others of the SUBSCRIBE served |
| Client certificates | `require_certificate true` with `cafile`; `use_identity_as_username`, `use_subject_as_username`; beside other listeners, password files and access files | `require_certificate true` needs `mqttiumd_identities` (pinned certificates with their own topic grants, records [0035](decisions/0035-private-mtls-profile.md), [0036](decisions/0036-offline-monotone-policy.md)), TLS 1.3 only, and must be the only listener, without `allow_anonymous true`, `password_file` or `acl_file`. There each client is identified by its certificate: `use_identity_as_username true` or `use_subject_as_username true` says so; either written `false` with neither `true` would identify clients by their User Name and refuses to start. On a TLS listener without client certificates, `true` (with which Mosquitto identifies clients by an optional certificate and refuses those without one) refuses to start. On a plain listener both are accepted and change nothing, as in Mosquitto; `false`, Mosquitto's default, is accepted on any listener but the pinned one. Written before the first `listener` line without `port`, either, `true` or `false`, is refused as the other settings written there are: Mosquitto opens a default listener on port 1883 of every address for it, which the file does not name |
| Reload of other directives | Its manual marks these reloaded: `max_queued_messages`, `max_queued_bytes`, `message_size_limit`, `max_inflight_messages`, `persistent_client_expiration`, `connection_messages`, `log_type`, `log_dest`, `persistence*`, `autosave_interval`, `check_retain_source`, `retain_available`, `sys_interval`, and the certificate and key files | Only `allow_anonymous`, `listener_allow_anonymous`, `password_file`, `acl_file`, `certfile` and `keyfile` reload. Any other change waits for a restart and is named in `restart_required`, compared with what the running broker uses (named at every reload until a restart; a return to the running value names nothing): `listener` (one added), `tls_version`, `protocol`, `websockets_origin` and `packet_buffer_size` of a WebSocket listener, `persistence`, `log_dest`, `log_type`, `max_connections` (the broker's or a listener's), `accept_protocol_versions`, `allow_zero_length_clientid`, `auto_id_prefix`, `max_inflight_messages`, `max_queued_messages`, `message_size_limit`, `connection_messages`, `pid_file`, `user`, `max_packet_size`, `check_retain_source`, `persistent_client_expiration`, `sys_interval`, `max_keepalive` (Mosquitto 2.1.4 does not reload it either, whatever its manual says), and every other `mqttiumd_*` setting. A change of the listeners that run refuses the file: see [what a reload takes](#what-a-reload-takes) ([#676](https://github.com/yoch/mqttium/issues/676)) |
| A session stored before `persistent_client_expiration` was set | Bounded at start-up | Bounded at its next connection |
| Fixed limits | Configurable or larger | Payload 1,048,576 bytes (`message_size_limit` above it, or `max_packet_size` above 1,048,584, refuses to start); a window of at most 256 in each direction; no Topic Alias in what the broker sends; 200 `/` in a topic name and in a filter, as in Mosquitto: a PUBLISH with more closes the connection (DISCONNECT 0x90 in MQTT 5), a Will with more refuses the CONNECT (0x90, MQTT 3.1.1 return code 3), and a filter with more is refused for itself (0x97 in the SUBACK, 0x80 in MQTT 3.1.1) where Mosquitto closes the connection; 1,024 QoS 0 messages waiting for one subscriber (past that the oldest is dropped and counted); as many inbound QoS 2 exchanges per session as that window (record [0061](decisions/0061-session-exchange-bound.md)); one stored Will for each client of `global_max_clients` and 4,096 at least, past which a CONNECT with a Will is refused (`mqttiumd_max_wills`); ten stored messages for each and 180,000 at least, one for each receiver (`mqttiumd_max_stored_messages`); the stored messages take at most 19 % of the memory, or 25 % of the file system of a `durable` store (`mqttiumd_stored_messages_limit`), the retained ones half of that and the Wills an eighth |
| Shared subscriptions | Each message goes to the next member in turn, whatever its state: it waits for one that is away, and is lost if that one may not read the topic or has a full queue | Served, to MQTT 3.1.1 clients as in Mosquitto. The members take turns too, but one that is connected with room in its window goes first, then one with room in its queue, then one that is away: a message is lost only if no member can take it |
| Subscription identifiers | Served, however many a message has | Served, 128 at most in one message: a SUBSCRIBE after which a message could have more is refused for the filters that would do it (SUBACK 0x97) |
| `$SYS` topics | Retained messages at QoS 2, stored with the others | Messages at QoS 0 from memory, never stored; a new subscription is given the present values with RETAIN 1, as it would the retained ones. `version` says `mqttiumd version …`. Not published: `heap/…`, `packet/out/…`, `shared_subscriptions/count` and the state of bridges. `messages/stored`, `store/messages/…` and `retained messages/count` do not count the `$SYS` topics themselves. A message for a clean session leaves these counts once it is written, not once it is acknowledged. `clients/maximum` is published from the start, not from 2 clients on. The readings follow the start of the broker, not the wall clock |
| MQTT 3.1 (`MQIsdp`) | Served | Closed before CONNACK ([#674](https://github.com/yoch/mqttium/issues/674)) |
| `queue_qos0_messages true` | QoS 0 messages are kept for a session without a connection | Refuses to start; what an absent client must receive is published at QoS 1 |
| `log_dest dlt` | Accepted | Refuse to start |
| `upgrade_outgoing_qos true`, `use_username_as_clientid true`, `max_inflight_bytes` or `memory_limit` other than 0, `disable_client_cert_date_checks true`, `enable_control_api true`, `proxy_protocol_v2_require_tls true` | Accepted | Refuse to start |
| `PUID` and `PGID` environment variables | Read by Mosquitto 2.1 | Not read |
| Unix socket listeners | `listener 0 /path` | Refuse to start |
| Plugins and Dynamic Security | Any plugin; `psk_file`, `psk_hint`, `auth_plugin` | Only the password-file and access-file plugins are read; any other plugin, and TLS with pre-shared keys, refuses to start, naming `password_file` and `acl_file` as what is read instead |
| `max_qos` other than 2; `retain_available false` | Accepted | Refuse to start |
| Command-line option | `--tls-keylog` | Refused |
| Every other directive | Accepted | Refuses to start (`unknown or unsupported directive`): `auth_plugin_deny_special_chars`, `bind_interface`, `ciphers`, `ciphers_tls1.3`, `clientid_prefixes`, `enable_proxy_protocol`, `http_api`, `mount_point`, `retain_expiry_interval`, `tls_engine`, `tls_engine_kpass_sha1`, `tls_keyform` |

## Refusals to start

A refusal prints its message on standard error, without the command line's
usage text (that follows only an error of the command line itself). It exits
with status 78 when the same start would be refused again: the command line, the
configuration file or a file that it names is wrong (a certificate or a key that
is not one, a key that is not that of the certificate), the account may not bind
the port, or the store has another format, another security policy or more than a
limit of the configuration. It exits with status 2 for the rest, since a later
start may succeed: an address that is in use or not there yet, a certificate, a
key or a folder that is missing or closed to the account (it may be issued or
mounted later), a store that another process holds, or a full disk.

A refused directive is printed as
`mqttiumd: configuration refused: FILE:LINE: \`DIRECTIVE\`: REASON`, several
joined by `; `, followed by the file-level errors. It goes to standard error only
(`journalctl -u mqttiumd` has it), since the journal is not open yet. The reasons:

| Cause | REASON |
| - | - |
| A directive this version does not know | ``CFG-001: unknown or unsupported directive `NAME` `` |
| `protocol`, neither `mqtt`, `websockets` nor `http_api` | ``protocol `VALUE` is unsupported (`mqtt` or `websockets`)`` |
| `http_dir`, not after `protocol http_api` | `this broker gives no files over HTTP: a web server does` |
| `packet_buffer_size`, `websockets_headers_size`; `websockets_origin` | `NAME must be 256..=65535`; `no origin` |
| A line of a bridge: `connection`, and what follows it (`address`, `topic`, `remote_username`, `cleansession`, `bridge_…`) | ``CFG-002: MQTT bridging directive `NAME` is not supported``. Take the whole block out, or keep a Mosquitto that bridges to this broker |
| `plugin` or `global_plugin` (another plugin), `auth_plugin` | ``CFG-002: `NAME VALUE`: only Mosquitto's password-file and access-file plugins are read (`mosquitto_password_file.so`, `mosquitto_acl_file.so`); use them, or `password_file` and `acl_file` `` |
| `psk_file`, `psk_hint` | ``CFG-002: `NAME`: TLS with pre-shared keys is not supported; use TLS with a certificate (`certfile`, `keyfile`) and `password_file` `` |
| `queue_qos0_messages`, `upgrade_outgoing_qos`, `use_username_as_clientid`, `disable_client_cert_date_checks`, `enable_control_api` or `proxy_protocol_v2_require_tls`, `true` | `NAME true: this version WHAT IT DOES; set false or remove the line`, and what to use in its place where there is something |
| `max_inflight_bytes N`, `memory_limit N` | `this version bounds the messages being sent to a client by their number; set 0 or remove the line, and use` `` `max_inflight_messages` and `message_size_limit` ``; ``this version has no bound on its whole memory; set 0 or remove the line, and bound the connections and the messages (`max_connections`, `max_queued_messages`, `message_size_limit`)`` |
| `accept_protocol_versions` | ``accept_protocol_versions follows the `listener` line that it belongs to``; `accept_protocol_versions expects a list of 3 (MQTT 3.1), 4 (MQTT 3.1.1) and 5`; `accept_protocol_versions 3: this version does not serve MQTT 3.1, and nobody could connect to the listener; add 4 (MQTT 3.1.1) or 5` |
| `listener_allow_anonymous` | ``listener_allow_anonymous follows the `listener` line that it belongs to``; ``this listener has a `listener_allow_anonymous` line that says the contrary: keep one`` |
| `max_queued_bytes N` | `max_queued_bytes N: this version does not bound the payload bytes a session queues (only their number, max_queued_messages); set 0 or remove the line` |
| `message_size_limit` above the ceiling | ``message_size_limit `N` is above the broker's payload ceiling (1048576 bytes, a fixed limit of this version)`` |
| `max_packet_size` above the ceiling, or below 20 | `max_packet_size N is above the broker's packet ceiling (1048584 bytes, a fixed limit of this version)`; `max_packet_size must be >= 20 (as Mosquitto 2.1 requires)` |
| `max_connections` | `max_connections must be -1 or 1..=1000000` |
| `max_topic_alias` | `max_topic_alias expects 0..=65535`; when the aliases could take more than an eighth of the memory, the refusal `topic_aliases_over_memory` with both sizes: lower it, `mqttiumd_max_topic_bytes` or the connections |
| `max_qos`, `retain_available false` | `only max_qos 2 is supported`; `disabling retained messages is not supported` |
| `persistent_client_expiration`, `max_keepalive` | ``persistent_client_expiration `VALUE` expects a positive whole number and a unit (s, h, d, w, m = 30 days, y = 365 days)``; ``max_keepalive `VALUE` expects 0..=65535 seconds`` |
| `log_dest`, `log_type` | ``log_dest `VALUE` is unsupported (supported: file PATH, stdout, stderr, syslog, topic, none)``; ``unsupported log_type `VALUE` `` |
| `tls_version` | ``tls_version `VALUE`: expected `tlsv1.2` or `tlsv1.3` `` |
| A Unix socket or an invalid bind | `Unix socket listeners are not supported`; `` `VALUE` is neither an IPv4 or IPv6 address nor a host name`` |
| A security setting whose file names no listener above it, with `per_listener_settings true` | ``with `per_listener_settings true`, this line requires a `listener`, `port` or `bind_address` above it in the same file`` |
| `per_listener_settings false` after `true` | `` per_listener_settings is `true` by an earlier line, and stays so in Mosquitto: keep one of the two lines `` |
| `plugin_opt_password_file` or `plugin_opt_acl_file` that does not follow its own `plugin` line in the same file and under the same listener, or a `plugin` line without its option | ``requires `plugin_opt_NAME` below it, in the same file and under the same listener`` on the `plugin` line; ``requires above it, in the same file and under the same listener, a `plugin` line of `mosquitto_NAME.so` that has no file yet`` on the option |
| `global_plugin` with `per_listener_settings true` | ``with `per_listener_settings true`, a `global_plugin` is about every listener, which is not supported: write `NAME` under each `listener` instead`` |
| A password or access file from a plugin beside another one for the same listener | `` `NAME` is given twice, once by a plugin: keep one `` |
| `per_listener_settings true` after a security setting | `per_listener_settings true must precede every security setting (allow_anonymous, password_file, acl_file, plugin, allow_zero_length_clientid, auto_id_prefix)` |
| An access file it cannot read or parse | `acl_file PATH: line N: WHAT`, WHAT one of: `a NUL byte`; ``a line that is not `topic`, `pattern`, `user` or a comment``; ``an access that is not `read`, `write`, `readwrite` or `deny` ``; `an invalid topic filter`; ``` `user` without a name ```; ``` `topic` or `pattern` without a topic ``` |
| `include_dir` | `nested include_dir exceeds maximum depth (1)`; `include_dir exceeds max included files (64)`; `include_dir PATH must be a regular directory` |

File-level errors, printed after the directives:

| Cause | Message |
| - | - |
| A password file | `password_file PATH: line N: argon2id hashes are not supported; write this user with` `` `mosquitto_passwd -H sha512-pbkdf2` ``; `password_file PATH: line N: I iterations is above the ceiling of 300000 a single CONNECT check may cost`; `password_file PATH: line N: the user is already defined on an earlier line` (or `empty user name`, `no password hash`, `the hash is not base64` …) |
| TLS settings of a listener | `NAME: TLS requires both` `` `certfile` and `keyfile` ``; ``NAME: `require_certificate true` requires `cafile` and `mqttiumd_identities` (pinned client certificates)``; ``NAME: `allow_anonymous true` / `password_file` / `acl_file` cannot be combined with pinned client certificates``; ``NAME: `OPTION true` identifies clients by their client certificate, which this listener does not ask for (only a listener with `require_certificate true` and `mqttiumd_identities` takes client certificates): remove the line or set it false``; ``NAME: `OPTION false` would identify clients by their User Name; on the pinned-certificate listener each client is identified by its certificate (`mqttiumd_identities`): remove the line or set it true`` (OPTION: `use_identity_as_username` or `use_subject_as_username`) |
| The pinned-certificate listener with another | ``the pinned-certificate listener (`require_certificate true` with `mqttiumd_identities`) cannot be combined with another listener`` |
| Access files that differ across listeners | `listener port P (BIND) has acl_file PATH and listener port Q (BIND) has no acl_file: every listener must have the same acl_file (or none has one); per-listener access rules are not supported` |
| A TLS handshake timeout not shorter than the CONNECT timeout, with a TLS listener (the file's, or one the command line's TLS options make) | `mqttiumd_tls_handshake_timeout H s must be shorter than mqttiumd_connect_timeout C s on a broker with a TLS listener: the CONNECT deadline counts from the start of the TLS handshake` (H and C the values in force; `check-config` reports it in `errors`; when the command line's TLS options make the listener, it is refused as an error of the command line) |
| `allow_anonymous` and `listener_allow_anonymous` of one listener under `per_listener_settings true`, one `true` and the other `false` | ``NAME: `allow_anonymous` and `listener_allow_anonymous` contradict each other (with `per_listener_settings true` both are about this listener): keep one`` |
| `crlfile` or `capath` on the pinned-certificate listener | ``NAME: `crlfile` is not read: client certificates are checked with `cafile` and `mqttiumd_identities` `` |
| `protocol http_api` on every listener | ``no listener serves MQTT: `protocol http_api` ones are not opened`` |
| Settings before the first `listener` of the main file or of an included one, with no `port` | `` `NAME` before the first `listener` line of its file applies to no listener (no `port` starts the default listener) `` |

Refusals after the file is read print `mqttiumd: MESSAGE`, then
`mqttiumd refused: {"details":{"code":"CODE"}}`:

| Cause | MESSAGE | CODE |
| - | - | - |
| Root without `user` and no `mosquitto` account | ``started as root without `user`: the account `mosquitto` does not exist (create it, or name an existing account with `user`)`` | `privilege_drop_refused` |
| Root, `user NAME` missing | ``started as root: the account `NAME` named by `user` does not exist`` | `privilege_drop_refused` |
| A step of the privilege drop failed | `privilege drop: clearing the supplementary groups failed: …`, `… setting group G failed: …`, `` … setting user `NAME` failed: … ``, `privilege drop: root could be regained after the drop` | `privilege_drop_refused` |
| `pid_file` | `pid_file PATH cannot be written: ERROR` | `pid_file_refused` |
| `pid_file` naming a file the broker manages | `pid_file PATH is WHAT PATH: name another path`, WHAT one of `the store`, `a file of the store`, `the journal`, `the journal's previous segment`, `the password file`, `the access file`, `the Mosquitto database` | `pid_file_refused` |
| The journal naming a file it may not replace | `the journal PATH is WHAT PATH: name another path` (WHAT as above) | `events_db_path_collision` |
| The folder of the store or of the journal is missing, or the account may not write there | `the store PATH cannot be written: ERROR`, `the journal PATH cannot be written: ERROR` | `file_not_writable`, with `path` and `error` |
| The store naming a file it may not replace | `the store PATH is WHAT PATH: name another path` (or `a file of the store PATH …`) | `store_path_collision` |
| A port under 1024 without the capability | `listener ADDRESS: port P needs CAP_NET_BIND_SERVICE: the broker opens its listeners after dropping root` | `listen_port_needs_cap_net_bind_service` |
| The journal cannot be opened for another reason, most often because another broker uses the same store | None | `events_unavailable`, with `error` |
| A host name that does not resolve | ``listener P: the host name `HOST` does not resolve`` | `listen_host_unresolved` |
| A `certfile`, `keyfile`, `cafile` or `mqttiumd_identities` that cannot be used | None: the code has the directive and its file beside it | `security_file_unavailable`, `invalid_certificate_file`, `invalid_private_key`, `server_certificate_key_mismatch` (the key is not that of the certificate), `server_certificate_chain_or_time` (client certificates required: the server's certificate does not come from `cafile`, or is out of its dates), and others |

### What a reload takes

The access rules of a file are taken only if every running listener is, as
it runs, the listener that they were written for. The broker finds the block
of a listener by its port and address, wherever it stands in the file.

| Changed in the file | What the reload does |
| - | - |
| `allow_anonymous`, `listener_allow_anonymous`, `password_file`, `acl_file`, and what these two files say | In force at once |
| `certfile` and `keyfile` of a TLS listener, another file or other contents | [Taken when they are whole](#certificates-read-again), whatever becomes of the rest of the file |
| For a running listener: its port or address, its block removed or written twice, TLS or not (`certfile`), `require_certificate`, and `cafile` or `mqttiumd_identities` where certificates are required | **The whole file is refused** |
| Any other directive, among them `tls_version`, `max_connections`, `allow_zero_length_clientid`, `auto_id_prefix`, or a listener added | Named in `restart_required` until a restart; the rest of the file is in force |

`policy_reload_failed` names the listener and what changed. Until the file is
corrected and read again, or the broker restarted, **nothing of it applies, a
removed user included**: that user still connects. This refusal is all or
nothing; Mosquitto stops reading at the line of a listener that it does not
run, and may keep what the file says above that line. It does not notice a
removed block.

A file that a `plugin_opt_…` line names is read at a reload as at the start:
another path is in force at once, where Mosquitto takes it at a restart.

The first `password_file` counts even when it is that of an added listener:
names are verified from then on, as after [any reload that makes names
verified](#stated-differences).

With the TLS options of the command line, a file that gives the listener
`allow_anonymous true`, `password_file` or `acl_file` is refused at a reload,
as at the start.

### Certificates read again

SIGHUP reads `certfile` and `keyfile` again, for each TLS listener apart. A
listener always serves one whole pair, the last good one:

- A new certificate and its key are given to the connections that come from
  then on, once two readings, a second apart, have found the same bytes. The
  connections that are open stay.
- Otherwise the pair in force stays: a key that is not that of the
  certificate, a file that is missing, cut or unreadable, a certificate out of
  its dates while the one in force is within them. The broker reads the files
  again each second for ten seconds, so that a signal sent in the middle of a
  renewal is enough. Mosquitto takes a new certificate beside the old key, and
  then nobody can connect until the next good signal.
- The access rules do not wait for the certificates, nor the reverse: a
  configuration that is refused does not stop the renewal of the files in
  force.

One record says how it ended, for each pair: `certificate_reloaded`, written
once the pair is served, with its ports, `changed`, the SHA-256 of the
certificate and its last day; or `certificate_reload_failed`, with the file, the
`cause` and the last day of the certificate that stays.

What `cafile` and `mqttiumd_identities` contain decides who may enter, and is
read at the start only: a client certificate is withdrawn by a restart. A
SIGHUP names them in `restart_required` when their contents changed.

The files must be readable by the account of the broker, which is no longer
root when it reads them, at the start and later. With certbot, whose files only
root reads, put this script in `/etc/letsencrypt/renewal-hooks/deploy/`, make it
executable, and change its first three lines:

```sh
#!/bin/sh
name=example.com            # the certificate: the name of its directory under live/
to=/etc/mosquitto/certs     # where the broker reads server.pem and server.key
account=mqttiumd            # the account of the broker: see "Around the configuration file"

set -eu
[ "$(basename "$RENEWED_LINEAGE")" = "$name" ] || exit 0
install -o "$account" -g "$account" -m 0600 "$RENEWED_LINEAGE/fullchain.pem" "$to/server.pem.new"
install -o "$account" -g "$account" -m 0600 "$RENEWED_LINEAGE/privkey.pem" "$to/server.key.new"
mv "$to/server.pem.new" "$to/server.pem"
mv "$to/server.key.new" "$to/server.key"
systemctl reload mqttiumd
```

`systemctl reload` fails when the configuration has a mistake, and the script
then ends with an error, though the broker has read the new files. The script
follows what certbot documents (`RENEWED_LINEAGE`). It was run with that
variable set by hand, not by certbot itself. For the script that comes with
Mosquitto, see [what to change in it](#around-the-configuration-file).

To know from outside that a listener serves a certificate, with any broker:

```sh
#!/bin/sh
# served.sh CERTFILE HOST:PORT
new=$(openssl x509 -in "$1" -noout -fingerprint -sha256)
for i in $(seq 15); do
    served=$(openssl s_client -connect "$2" </dev/null 2>/dev/null | openssl x509 -noout -fingerprint -sha256)
    [ "$served" = "$new" ] && exit 0
    sleep 1
done
echo "$2 does not serve $1" >&2
exit 1
```

## Start-up report

On standard error, before anything is bound: one line per warning, then the
store, then one line per file of the store made 0600 again, then the limits
of the run (`docs/product-tcp.md`, the settings of the broker). A line that
cannot be written (a stream closed, a pipe nobody reads) is dropped and the
start goes on.

```text
mqttiumd: warning: WARNING
mqttiumd: store: durable at PATH          (or log, or volatile with snapshots)
mqttiumd: store: volatile, in memory: nothing is kept across a restart
mqttiumd: PATH had mode MODE: changed to 0600
mqttiumd: limits: global_max_clients 100000 (25000 per GiB of memory), max_inflight_messages 20, mqttiumd_max_subscriptions 500000 (5 per client), ...
```

On standard output, once the broker serves: the readiness line, then one
line per socket.

```text
mqttiumd ready ADDRESS (tcp-will-pubsub-v1, storage=volatile, durability=none_in_memory_only, io=single-owner experimental (default for plain TCP))
mqttiumd listener 0.0.0.0:1883: plain TCP, passwords checked, credentials in clear
mqttiumd listener [::]:8883: TLS 1.2 and 1.3, no client certificate, passwords checked
```

A socket's mode is its transport (`WebSocket on` first with `protocol
websockets`; `plain TCP`, `TLS 1.2 and 1.3, no client
certificate`, `TLS 1.3, no client certificate`, `TLS 1.3, pinned client
certificates`), who connects (`passwords checked`, `anonymous clients
accepted`, `passwords checked, anonymous clients accepted`, `every client
refused (no password_file, allow_anonymous false)`, `clients identified by
their certificate`) and `credentials in clear` where passwords cross plain
TCP.

The warnings, each also journalled as `startup_warning`. None stops the
start.

| Warning | When |
| - | - |
| `listener P (BIND): a CONNECT that carries a user name is refused on this listener: it has no password_file and another listener verifies names (an identity is never accepted where it cannot be verified)` | Anonymous access on a listener without a password file, while another listener has one |
| `listener P (BIND): user names are not verified on this listener scope (no password_file): any client can claim any name, and the rights the access file gives that name` | No listener has a password file, and the access file gives names rights (a `user` section or a `%u` pattern) |
| `PATH has world readable permissions (mode MODE); to fix this, chmod 0600 it` | A password file or an access file that others can read, or a file of the store that others can read and the broker cannot make 0600 (it is not its owner) |
| `the temporary files of the store go to a directory of the system: REASON` | The directory of the store cannot be written, or its path is not UTF-8 |
| `ACLFILE: ACL pattern 'PATTERN' does not contain '%c' or '%u'` | As Mosquitto |
| `a Mosquitto database was found at PATH and is not read: nothing is imported from it` | `mosquitto.db` (or `persistence_file`) in `persistence_location`, or in the working directory with `persistence true` |
| `NAME VALUE: WHAT THE BROKER DOES`, as `set_tcp_nodelay false: TCP_NODELAY is set on every connection all the same: a small packet leaves at once` | A [line that changes nothing](#what-works-unmodified) though it asks for something: `log_type subscribe`, `unsubscribe` or `websockets`, `set_tcp_nodelay false`, `allow_duplicate_messages true`, `autosave_on_changes true`, `max_topic_alias_broker` other than 0, `retry_interval`, `dhparamfile`, `log_timestamp_format`, `websockets_log_level`; `websockets_origin` on a listener without `protocol websockets`, and `packet_buffer_size` or `websockets_headers_size` in a file without such a listener; and `accept_protocol_versions` with 3 |
| ``NAME: `crlfile` has no effect: the listener asks for no client certificate``, and the same for `capath` | `crlfile` or `capath` on a listener without `require_certificate true` |
| ``listener P (BIND): `certfile PATH` expired on DAY: the clients that check its dates refuse it``, or `… is not valid before DAY: …` | The certificate of a listener without client certificates is out of its dates. It is served all the same, as Mosquitto serves it |
| `persistent_client_expiration VALUE is read as Ns`; `max_keepalive VALUE is read as N` | A value Mosquitto reads other than it shows |
| `the limit of L open files leaves room for R connections of the N configured (max_connections or global_max_connections): at most R are served; N need a hard limit of H (systemd: LimitNOFILE=H)` | The hard limit of open files is below what the connections that are configured need. Written once the listeners are bound: `check-config` does not show it |
| `each connection needs a session, and the broker holds S at most (global_max_clients): at most S connections of the N configured (max_connections or global_max_connections) are served` | `global_max_connections`, or the sum of the `max_connections` of the listeners, is above `global_max_clients`. Where that one is not written, `check-config` does not show it |
| `global_max_clients N comes from the last run on this store, above the default of this machine, D: a lower global_max_clients in the configuration lowers it` | `global_max_clients` is not written, and the store was last run with more clients than the memory gives now. Written once the listeners are bound |
| `listener P (BIND): mqttiumd_tls_max_handshakes M is above this listener's max_connections N: at most N TLS handshakes are in progress at once there` | `mqttiumd_tls_max_handshakes` written above the `max_connections` of a TLS listener (the default, 64, is not warned) |

BIND is `every interface (IPv4 and IPv6)`, `address IP`, ``every address of
`HOST` (resolved at start-up)`` or `the loopback addresses 127.0.0.1 and
::1`.

## Known limits

- **Clients that do not read.** Such a client is owed at most one frame of
  the shared effect box, with one residual: the packets of one visit (at
  most 32, or 256 PUBRELs and PUBRECs) whose answers lose their room to
  other frames in the same turn wait in the box, once per connection, until
  the client reads or leaves. The exact statement is in the
  [product guide](product-tcp.md#bounds-and-transport).
- **The privilege drop.** The order (groups, group, user, the check that
  root cannot be regained), the refusals of a missing account and of a
  partial drop, the no-op when not root and the `pid_file` written after the
  drop are tested through an injected interface (`privileges.rs`). A
  broker started as an ordinary user is tested end to end: `user` is
  ignored and a port under 1024 is refused naming `CAP_NET_BIND_SERVICE`.
  Run as root with `user mosquitto`, and with no `user` line (the default
  account), every thread of the process runs with the account's user and
  group as real, effective, saved and filesystem identity, with no
  capability and no supplementary group; the store's files, the journal
  and the `pid_file` are created by that account (the store and the
  journal 0600), and the `pid_file` is removed at the stop; the broker
  serves. An account that does not exist refuses the start (exit status 2,
  `privilege_drop_refused`) and creates no file. A listener port under
  1024 refuses the start naming `CAP_NET_BIND_SERVICE`, because the
  listeners are opened after the drop. A SIGHUP when the configuration
  file cannot be read by the account the broker dropped to is reported as
  a failed reload (`policy_reload_failed`, "the configuration in force is
  kept") and the broker keeps serving.
- **Claimed names after a restart.** The store does not record whether a
  session's owner was verified. A session stored under a claimed name
  before a restart that adds a password file listing that name is kept for
  that user, where a reload would erase it.
- **A process lost before a commit.** A normal DISCONNECT is durable when
  the end of its session commits, not when the stream ends; a process lost
  before that commit resumes the session and publishes the Will the
  DISCONNECT cancelled (record [0059](decisions/0059-disconnect-durability-boundary.md)).
- **Reconnection bursts on a slow disk.** A CONNECT waits until the store
  has opened its session. When the CONNECT timeout
  (`mqttiumd_connect_timeout`, 3 s by default) runs out after the broker
  took it, a CONNECT whose open has reached the store is closed without
  CONNACK, and one whose open has not is answered Server busy. Up to thirty-two openings of distinct clients are committed
  together (record [0069](decisions/0069-concurrent-distinct-session-open-batching.md)).
- **`mosquitto_pub -l` at QoS 1.** This is a limit of the Mosquitto client,
  not of a broker. `mosquitto_pub -l -q 1` (2.1.4) stops sending the lines
  of its standard input when acknowledgements take a few milliseconds,
  closes its connection and exits with status 0: most lines are never
  published
  ([mosquitto#3880](https://github.com/eclipse-mosquitto/mosquitto/issues/3880)).
  It does so against Mosquitto itself behind a link that delays the
  acknowledgements by 20 ms, and against this broker with a store, which
  commits a QoS 1 publication before it acknowledges it if the message is
  retained or has a receiver whose session is kept. The broker does
  not acknowledge earlier to hide it: a script that pipes lines into
  `mosquitto_pub -l -q 1` must not take its exit status as proof that they
  were published.

The broker's own protocol profile and bounds are in the
[product guide](product-tcp.md); the scenario-by-scenario comparison with
Mosquitto 2.1.4 is the [compatibility matrix](../tests/compat/MATRIX.md).
