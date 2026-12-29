# Reference of the broker

To install the broker, configure it, back it up and read its journal, begin with
the [guide](guide.md). This page is its reference: the settings and their bounds,
what it accepts of MQTT, what it promises, and how it keeps its store.

A broker started from a `mosquitto.conf` serves its listeners: plain TCP on
any interface, TLS 1.2 and 1.3 without client certificate, either of them with
[WebSocket](#mqtt-over-websocket), password files and access rules; the [migration guide](migration-from-mosquitto.md) states what it reads and how it differs from
Mosquitto 2.1.4. Started from its command line alone, with a store (`--db`)
or a `--storage-mode`, it serves one anonymous plain TCP listener (`--listen`,
127.0.0.1:1883 by default); with neither, see
[Mosquitto's command line](#mosquittos-command-line). The
optional pinned-certificate listener uses TLS 1.3, explicit client certificate pins,
ClientID ownership and static topic grants; see
[record 0035](decisions/0035-private-mtls-profile.md). It uses SQLite
schema 29 and a database separate from the schema 28 of the other listeners.
The sections below describe the MQTT behaviour all listeners share.
Limits are those of the executable today; its readiness event lists the
effective ones. [Bounds and transport](#bounds-and-transport) sets them beside
the bounded profile of the earlier receptions, which
`contracts/v1/product-profile.json` freezes.

The same listener accepts MQTT 3.1.1 and MQTT 5, with one routing for both.
The adapter retains the protocol level for each transport generation.
[record 0038](decisions/0038-mqtt311-wire-profile.md) specifies the level-4
profile. [record 0040](decisions/0040-mqtt311-incoming-qos2.md) adds incoming
QoS 2 with the same durable admission and replay state as MQTT 5.
[record 0041](decisions/0041-outgoing-qos2.md) describes the outbound exchanges.

The product receives QoS 0/1/2 publications on both protocol levels, including
durable retained values and Wills, with their delay, their properties and
optional Retain.
MQTT 5 supports Message Expiry. The broker delivers
at QoS 0, 1 or 2 to persistent exact and hierarchical subscriptions. Sessions and filters
are durable. A connected session receives QoS 0 publications by a bounded volatile path;
QoS 1/2 admissions atomically create durable recipient obligations for the
sessions that outlive their connection; the others have their messages in
memory (`mqttiumd_clean_session_messages_limit`). This is
an experimental subset, not complete MQTT conformance or reception of all
P1/P2 behavior; the [migration guide](migration-from-mosquitto.md) lists what differs from Mosquitto.

Effective delivery QoS is the minimum of the published and granted QoS:

| Published QoS | Granted subscription 0 | Granted subscription 1 | Granted subscription 2 |
| - | - | - | - |
| 0 | Outgoing 0 | Outgoing 0 | Outgoing 0 |
| 1 | Outgoing 0 | Outgoing 1 | Outgoing 1 |
| 2 | Outgoing 0 | Outgoing 1 | Outgoing 2 |

Replacing a filter changes
future matching decisions, not the QoS of an existing obligation.

## Topic filters

`atelier/+/temperature` selects one level; `atelier/#` includes the parent and
all descendants. Empty levels are significant. Leading wildcards exclude `$`
topics; `$SYS/#` reads [those of the broker](#the-topics-of-the-broker-sys). Matching
preserves UTF-8 bytes and case. A session with several eligible matching
filters gets one delivery at their maximum granted QoS, capped by the published
QoS. No Local is applied separately to each contribution.
UNSUBSCRIBE removes a literal stored filter only. The destination set is frozen
at admission; later replacement or removal never reroutes an old obligation.

The destination limit (`mqttiumd_max_receivers`) applies to the copies of a
message, not to the filters that match: one for the subscriptions of a client,
all together, and one for each group of a shared subscription. It is as many as
the subscriptions (`mqttiumd_max_subscriptions`) by default, up to 1,000,000:
under that number, only a value written lower is ever reached.
Exactly that many are allowed. One more refuses the complete
durable admission or explicitly drops the whole volatile occurrence before any
output. The limit is on the receivers: a retained message at QoS 0 dropped for
all of them still replaces the retained value of its topic. It is the limit of
the subscribers of one filter too, and the total subscription limit
(`mqttiumd_max_subscriptions`) remains in force. [ADR 0031](decisions/0031-hierarchical-subscriptions.md) records
the decision and versioned canonical options; current schema 28 and schema 29 (pinned certificates) refuse older formats
without modification or implicit migration.

## Launch and external clients

From `mqttiumd/`, with the pinned Rust toolchain:

```bash
cargo build --locked -p mqttiumd
./target/debug/mqttiumd --db /tmp/mqttiumd.sqlite \
  --listen 127.0.0.1:1883 --events /tmp/mqttiumd.events.jsonl
python -m pip install -r tests/system/requirements.txt
```

### Mosquitto's command line

The options of `mosquitto` mean what they mean there; `-h` lists them with this
broker's own.

| Option | What it does |
| - | - |
| `-c PATH`, `--config-file PATH` (or `--config`) | Reads the configuration file |
| `-p PORT`, `--port PORT` | The port on 127.0.0.1 and ::1, instead of 1883, of a broker whose file names no listener or that has no file; it may be repeated. When the file names a listener the option has no effect, and a warning says so |
| `-v`, `--verbose` | Every record in the journal, whatever the file's `log_type`: as `log_type all` |
| `-q`, `--quiet` | No journal, whatever the file and `-v` say. The warnings of the start and a refusal to start are still printed |
| `-d`, `--daemon` | In the background (Linux only): the command ends with status 0 once the configuration is read, before the broker serves; a later refusal is in the journal alone. Standard output and standard error are closed, and a warning says so when the journal goes nowhere else |
| `--test-config` | Reads and checks the file that `-c` names, starts nothing, and ends with status 0 when the broker would accept it, certificates and keys included. `check-config PATH` gives the decision on every line |
| `-h`, `--help`; `--version` | On standard output; nothing starts |

Without a file and without any option of its own, as `mqttiumd`, `mqttiumd -v`
or `mqttiumd -p 1884`, the broker starts as `mosquitto` does: anonymous
clients of this machine alone, and a store in memory. One line on standard
error says so.

### The options of this broker

Five options size and observe the executable (records 0044, 0046, 0051
and 0066):

| Option | Values | Default |
| - | - | - |
| `--io-threads N` | 0 to 32. `0` is the single-owner mode: the coordinator thread also does the network I/O, with no reactor thread; it serves plain TCP only, and is refused at start-up with TLS. `N >= 1` runs `N` reactor threads beside the coordinator (the threaded mode). The configuration file sets the same with `mqttiumd_io_threads N`; the command line wins | Single-owner for a plain TCP listener; otherwise the threaded mode, with as many reactor threads as the CPUs available, within 2 to 4 |
| `--max-connections N` | 1 to 1,000,000; another value is refused. Each connection needs a session: a value above `global_max_clients` serves as many connections as that, with a start-up warning | That of `global_max_connections` below; 16 in a build with `test-hooks`, the profile of the earlier receptions |
| `--stored-messages-limit LIMIT` | What the stored messages may take, a percentage or a size: `mqttiumd_stored_messages_limit` below | 19% in the `log` and `volatile` modes, 25% in the `durable` mode |
| `--event-level LEVEL` | `ops` writes lifecycle, refusal and fault records and counts every per-message observation in one `counters` record per second; `audit` writes every record (the PUBACKs of messages in memory stay counts), and the broker goes no further without it: the thread whose record it is waits for the journal file, and a file that refuses it ends the run. At `ops` the file has a thread of its own: neither a slow file nor a full one holds the broker or ends the run | `ops`; `audit` in a build with `test-hooks` |

Native settings with explicit bounds open values this version fixed
before. Each defaults to the value it had; a value outside its bounds
refuses the configuration (`check-config` names the setting and its
bounds, and the start refuses the file). A valid value is reported
`equivalent`. A reload that changes one leaves it as it was and names it
in its `restart_required` record.

| Setting | What it bounds | Default | Bounds | Raising or lowering it |
| - | - | - | - | - |
| `mqttiumd_events_max_bytes` | Size of the event journal's file before it rotates to `.previous` | 16,777,216 bytes | 1,048,576 to 1,073,741,824 bytes | Raising keeps a longer history on disk, at up to twice the value; lowering rotates sooner and keeps less |
| `mqttiumd_events_queue_bytes` | Records that wait for the event journal's file, while it is slow or refuses them, before it lacks the next ones and counts them. Not used at `mqttiumd_event_level audit`, where none waits | 1,048,576 bytes | 65,536 to 16,777,216 bytes, and `mqttiumd_events_max_bytes` at most | Raising keeps more records through a longer stall or a longer time without room, for up to twice as much memory while they wait; lowering loses some sooner |
| `mqttiumd_log_checkpoint_bytes` | Size of the log of a store, in the `durable` and `log` modes, before a checkpoint writes what changed into the database and the log starts again | 16,777,216 bytes in the `durable` mode, 134,217,728 in the `log` mode | 16,777,216 to 1,073,741,824 bytes | Raising checkpoints less often, at the cost of more disk (while a checkpoint is written, the two segments may together reach four times the value, and what it writes comes on top, about the size of the database at most) and a longer start-up replay; lowering bounds both, at the cost of more frequent checkpoints. In the `durable` mode the contents of the messages stay in memory until the checkpoint that writes them: up to about twice the value |
| `mqttiumd_startup_timeout` | Time the store may take to open, and the broker epoch to be written, without completing a step (pages checked, a row read, a record of the log replayed, 16 MiB of a new image synced) before the start is refused with `startup_deadline`, and bound of each later step of the start-up, each from its own start: a recovery page (`recovery_deadline`), the queued counts (`queued_counts_deadline`), the collection of closed receipts (`startup_collection_deadline`, from the last pass that removed some), the registration of the run's receipts (`receipt_registration_deadline`), the access policy's reconciliation (`startup_reconcile_deadline`, from the last page it read or session it ended) | 60 s | 10 to 600 s | A large store or a long `log` replay does not need it raised: it advances. Raising tolerates a disk that stops answering for longer; it also delays the refusal of a start-up that cannot end |
| `mqttiumd_clock_timeout` | How long the machine has been up when the start waits no more for the civil clock to be set, after a restart of the machine and only if the store's last anchor knew that clock ([the broker's time](#the-brokers-time-record-0030)) | 60 s | 0 to 600 s; 0 never waits | Raising gives a slow network the time to set the clock of a machine without a battery; lowering opens the broker sooner, and a stop may then not be counted |
| `mqttiumd_clock_trusted` | Says that the civil clock of this host is right when the broker starts: a stop is then counted, and the start does not wait ([the broker's time](#the-brokers-time-record-0030)) | `false` | `true` or `false` | `true` is for a host without a hardware clock whose time is set by something else than systemd-timesyncd, and for a container on such a host, or where `session_clock_stop_not_counted` comes at each start. If that clock is wrong all the same, sessions and messages may expire early, by its error |
| `mqttiumd_stop_timeout` | Time a phase of the stop may take without completing a step (a connection closed, a command committed, 16 MiB of the last image synced) before it is given up and the stop reported incomplete (`shutdown_incomplete`): the clients, then their transports, and the store | 60 s | 5 to 600 s | Many clients or a large final image do not need it raised: the stop advances. Raising tolerates a disk that stops answering for longer; it also delays the exit of a broker whose store does not answer. Keep it longer than `mqttiumd_credit_timeout`: the end of a connection may wait that long for what its client sent before it |
| `mqttiumd_connect_timeout` | Time from a connection's acceptance, or on a TLS listener from the start of its handshake, to the reception of its CONNECT, and then, from the instant the broker takes that CONNECT, the budget of what the broker does for it until its CONNACK enters the connection's output, judged at the start of the broker's first turn past it; a connection still pending past either is closed (`connect_deadline`, or `server_busy` after a busy CONNACK). The session open's prompt resolution waits a third of it, and at most the fixed 10 s resolution delay (from a CONNECT timeout of 30 s up it is that delay), and a CONNECT past it is never advanced: with no takeover begun for it (no live connection of its ClientID selected for closure), one whose password check or its verdict, reload hold, Will lookup or session open not yet with the owner still waits is answered Server busy at it; one whose takeover began, or whose open was planned or may still commit in the store, is closed without a CONNACK | 3 s | 1 to 60 s | Raising lets a burst of reconnections on a slow disk complete, at the cost of holding unauthenticated connections longer; lowering closes slow or silent clients sooner. A CONNECT for which a takeover began has that budget extended once by a fixed 2 s (the close-flush fallback of the connection it replaces), the total measured from the take, with no part of it reserved for the store |
| `mqttiumd_credit_timeout` | Silence of the broker (no credit returned, no store answer applied) a publication waiting for a credit tolerates before its connection is closed (`input_capacity`); also how long the end of a connection waits, without progress, for the packets received before it | 60 s | 1 to 60 s | Raising keeps a publisher waiting through a longer store stall; lowering closes it sooner, its session kept, and gives up sooner what a client sent just before it left |
| `mqttiumd_partial_packet_timeout` | Time a packet a client has started may wait without a byte of it arriving: past it the connection ends (`partial_packet_timeout`). Each byte starts the time again, so a client on a slow link sends a long packet whole. On TLS, a record a client has started has the same time, whatever its Keep Alive, 0 included; one that brings nothing to a packet does not start the time of that packet again. When other clients wait for the memory that its packets hold, it has 5 s and 1 s more for each 32 KiB that it sends (`packet_room_needed`, see `mqttiumd_transit_messages_limit`). A CONNECT must also be whole within `mqttiumd_connect_timeout` of the accept, however it advances | 60 s | 1 to 3,600 s | Raising serves clients whose link stops for longer in the middle of a packet; lowering frees sooner what a client that disappeared had begun to send. It does not change the fixed 5 s for which a deadline charged to the peer waits while what the peer sent is read (see [Bounds and transport](#bounds-and-transport)) |
| `mqttiumd_write_timeout` | Time a client may take no byte of what the broker writes to it: past it the connection ends (`write_timeout`, `tls_write_timeout`). Each byte its socket takes starts the time again, so a client on a slow link receives a long message whole. It is 2 s at most once the broker has decided to close the connection, or the client has ended its input: in MQTT 5, a device that comes back when its link has just been cut can wait as long for its CONNACK. It can be closed sooner when others need the memory it holds (`write_room_needed`, see `mqttiumd_transit_messages_limit`) | 60 s | 1 to 3,600 s | Raising keeps a client whose link is cut for longer; lowering closes a client that no longer reads sooner, and with it one whose link was only silent |
| `mqttiumd_tls_handshake_timeout` | Time a client of a TLS listener may take to send its first TLS record, from the accept, and then time its handshake may take, from the place it is given (`mqttiumd_tls_max_handshakes`); past either `tls_handshake_deadline` closes it. The wait for a place, between the two, is the broker's and is not counted | 2 s | 1 to 30 s | Raising serves clients on slow links or with slow certificate checks, at the cost of holding a silent connection, or a handshake place for a client that never finishes, longer; lowering frees them sooner. With a TLS listener it must stay shorter than `mqttiumd_connect_timeout`, which counts from the same place there: otherwise the start and `check-config` refuse the configuration |
| `mqttiumd_tls_max_handshakes` | TLS handshakes in progress at once on each TLS listener, counted apart so that one listener's stalled handshakes never hold another; the next clients of that listener wait, accepted, for a place | 64 | 8 to 1,024 | Raising accepts a reconnection storm faster, at the cost of the CPU and memory of more concurrent unauthenticated handshakes, up to 64 KiB each; lowering bounds them more tightly and lengthens the wait for a place. A TLS listener's `max_connections` bounds its handshakes too: a value written above it draws a start-up warning, the smaller bound holding |
| `mqttiumd_tls_chain_certificates` | Certificates of a client's chain, its leaf included, on a listener that requires client certificates; the chain stays within 32,768 bytes in all | 4 | 4 to 10 | Raising admits deeper client PKIs (more intermediates), at the cost of more signature checks per handshake |
| `mqttiumd_tls_certificate_bytes` | Size of each certificate of a client's chain, on a listener that requires client certificates; the chain stays within 32,768 bytes in all | 8,192 bytes | 8,192 to 16,384 bytes | Raising admits certificates with large extensions, at the cost of more bytes parsed per unauthenticated handshake |
| `mqttiumd_auth_per_source` | Password checks of one source address queued or running at once; its next CONNECTs wait their turn within the CONNECT timeout, at most four times this many (at least 64) | 4 | 1 to 64 | Raising serves many clients behind one address (a gateway, a NAT) sooner while other addresses also connect, at the cost of a larger share of the checks one address can take from the others; lowering bounds that share more tightly |
| `mqttiumd_max_client_id_bytes` | Length of the ClientID of a CONNECT; a longer one is refused (0x85, or return code 2 in MQTT 3.1.1) | 1,024 bytes | 23 to 65,535 bytes | Raising serves clients with longer identifiers. No other limit counts the ClientIDs of the sessions: the broker keeps, in memory and in the store, up to this many bytes for each session `global_max_clients` allows, 102 MB for 100,000 clients and 6.5 GB for as many at 65,535 bytes. Lowering refuses the clients whose ClientID is longer: a store that holds one opens all the same, and its session waits for the setting to be raised, or expires |
| `mqttiumd_max_topic_bytes` | Length of the topic of a message, of the topic of a Will, and of a filter of a SUBSCRIBE. A PUBLISH with a longer topic closes the connection (DISCONNECT 0x90 in MQTT 5), a CONNECT with a longer Will topic is refused (0x90, or return code 3 in MQTT 3.1.1), a longer filter is refused for itself (0x97, or 0x80 in MQTT 3.1.1) | 1,024 bytes | 1 to 65,535 bytes | Raising serves longer topics. The topics of the stored messages count in `mqttiumd_stored_messages_limit`, but no limit counts the filters: the broker keeps, in memory and in the store, up to this many bytes for each subscription `mqttiumd_max_subscriptions` allows, 512 MB for 500,000 subscriptions and 33 GB for as many at 65,535 bytes. The messages on their way to a slow client, 1,248 at most at QoS 0, are counted by their payload, not by their topic. Lowering keeps what is stored with a longer topic or filter: the messages are delivered, the subscriptions served, and an UNSUBSCRIBE removes them |
| `global_max_clients` | Sessions, connected or stored; a CONNECT that needs one more is refused (0x97, or return code 3 in MQTT 3.1.1). Mosquitto's directive; `-1`, no limit there, is the default here | 25,000 for each GiB of the memory, from 4,096 to 100,000; no fewer than in the last run on the store (below the table) | 1 to 1,000,000 | Raising serves more clients, and reserves their places at the start: about 8.6 KB of address space each, which takes memory as the clients come. Lowering refuses the clients past it. A policy file (`mqttiumd_identities`) may hold as many principals, certificates and ClientIDs, 4,096 of each at least, with four rules for each |
| `global_max_connections` | Connections of all the listeners; the next one is closed at once, as at `max_connections`, the limit of one listener. Mosquitto's directive; `-1`, no limit there, is the default here. `--max-connections` on the command line wins | As many as `global_max_clients`, if the open files and an eighth of the memory allow it | 1 to 1,000,000; no more than `global_max_clients` are served | Lowering keeps memory and open files for the rest. A value that is written is not lowered by the memory, only by the sessions and the open files, with a start-up warning |
| `max_inflight_messages` | Messages at QoS 1 and 2 that a client may have sent before their end, announced to an MQTT 5 client as the Receive Maximum; also those an MQTT 3.1.1 client is sent before it acknowledges them. Mosquitto's directive | 20 | 1 to 256; 0 and a larger value are 256 | Raising serves clients that send more at once without waiting, and reserves about 420 bytes of address space for each more of each client of `global_max_clients`. Lowering bounds what one client may hold; a client that sends more than it is told is closed. [Some libraries](#the-window-of-a-client) have more under way by default |
| `max_topic_alias` | Topic Aliases that an MQTT 5 client may give on a connection to the listener that it follows, announced as the Topic Alias Maximum; a larger one closes the connection (DISCONNECT 0x94). Mosquitto's directive | 10, or as many as the memory has room for | 0 to 65,535 | Raising lets clients leave out more topic names. The topics that all the clients could give, up to `mqttiumd_max_topic_bytes` each and twice for each connection, have an eighth of the memory: a written value that needs more refuses to start |
| `mqttiumd_max_subscriptions` | Subscriptions of all the clients; a SUBSCRIBE that needs one more is refused (0x97, or 0x80 in MQTT 3.1.1) | 5 for each client of `global_max_clients`, 20,480 at least | 1 to 10,000,000 | Raising reserves about 40 bytes of address space for each |
| `mqttiumd_max_subscriptions_per_client` | Subscriptions of one client, refused in the same way; at most `mqttiumd_max_subscriptions` | 10,000 | 1 to 10,000,000 | Lowering keeps one client from taking the subscriptions of the others |
| `mqttiumd_max_stored_messages` | Stored messages: a message counts once for each receiver that gets it at QoS 1 or 2, if its session outlives its connection, or that is absent, a retained one and a Will once. An eighth of them is for the Wills. Past it a message at QoS 1 or 2 is refused (0x97, or the connection is closed in MQTT 3.1.1: see below the table) | 10 for each client of `global_max_clients`, 180,000 at least; in the `durable` mode, no more than the memory has room for (below the table) | 8 to 100,000,000 | Raising keeps more messages for absent clients, and reserves about 360 bytes of address space for each |
| `mqttiumd_max_retained_messages` | Retained messages; one for a further topic is refused in the same way. At most seven eighths of `mqttiumd_max_stored_messages` | 100,000, or those seven eighths when they are fewer | 1 to 1,000,000 | Raising serves more topics; `mqttiumd_max_stored_messages` has to leave them room, and room for the messages on their way. Lowering keeps that room for the others |
| `mqttiumd_max_wills` | Wills, those of the connected clients included; past it a CONNECT with a Will is refused (0x97, or return code 3 in MQTT 3.1.1). At most an eighth of `mqttiumd_max_stored_messages` | 1 for each client of `global_max_clients`, 4,096 at least | 1 to 1,000,000 | Raising lets more clients have a Will |
| `mqttiumd_max_receivers` | Receivers of one message, where a client counts once for its own subscriptions and once for each group that chose it, and subscribers of one filter. A message for more is delivered to none: at QoS 1 or 2 the connection of its publisher is closed (DISCONNECT 0x97 in MQTT 5), at QoS 0 there is one `qos0_dropped` record. A SUBSCRIBE of one more client to the same filter is refused (0x97, or 0x80 in MQTT 3.1.1) | `mqttiumd_max_subscriptions`, 1,000,000 at most: up to that number no message has too many | 1 to 1,000,000 | Lowering bounds what one publication may cost |

These nine settings bound what the broker holds.
Without `global_max_clients`, the memory of the machine, or of its container
when that is lower, gives the number of the clients: 12,500 with 512 MiB,
25,000 with 1 GiB, 100,000 from 4 GiB on, and 4,096 where the system does not
tell it. What is calculated refuses no store: of the clients, their
subscriptions, those of one client, the stored messages and the Wills, each that
is not written is no lower than in the last run on the store. So a store that
moves to a smaller machine opens with the clients it had, and a warning says so:
write a lower `global_max_clients` to lower it. A number that is written is taken
as it is, and refuses a store that holds more. One start does not see the numbers
of the last run: that which follows a run killed while SQLite replaced pages of
the file, in the `log` mode for example. If it is refused for that, the next one
opens.

`global_max_clients 100000` alone is enough to hold so many clients: the
subscriptions, the stored messages and the Wills left out follow it. Their
connections need as many open files too: look at `connections` in the line below,
or write `global_max_connections`, and the start warns when they do not all have a
place. A
setting left out whose default would pass one that is written is lowered to
it: `mqttiumd_max_stored_messages 800` leaves 100 places for the Wills. Two
settings written that contradict each other refuse the configuration, and the
refusal names both. Where nothing gives the number of the connections, an idle
one is counted for 6 KiB, or for 16 KiB when a listener has TLS, what the
kernel takes for it included, and all of them have an eighth of the memory of
the machine or of its container: 4 GiB hold 32,768 of them with TLS and 87,381
without. It is one number for all the listeners, so with one TLS listener the
connections of the others are counted for 16 KiB too: where most clients come
without TLS, write `global_max_connections`. The start
says the nine on standard error, which are written, which follow the memory, the
clients or the last run,
what bounds the connections (`written`, `global_max_clients`, `open files` or
`memory`, also in `max_connections_bound` of the `ready` event), and when
`mqttiumd_stored_messages_limit` has no room for so many messages or Wills,
how many it has room for:

```text
mqttiumd: limits: global_max_clients 100000 (written), max_inflight_messages 20, mqttiumd_max_subscriptions 500000 (5 per client), mqttiumd_max_subscriptions_per_client 10000, mqttiumd_max_stored_messages 1000000 (10 per client), mqttiumd_max_retained_messages 100000, mqttiumd_max_wills 100000 (1 per client), mqttiumd_max_receivers 500000 (5 per client), connections 8192 (memory), mqttiumd_clean_session_messages_limit 6% (64424509 bytes); the 204010946 bytes of mqttiumd_stored_messages_limit 19% hold at most 123964 messages of one receiver and 17709 Wills
```

`mqttiumd_stored_messages_limit` (`--stored-messages-limit` on the command
line, which wins) bounds what the stored messages may take, retained messages
and Wills included. It is a percentage, from `1%` to `100%`, or a size of at
least `1M` (`K`, `M`, `G` and `T` are powers of 1,024). By default it is `19%`
in the `log` and `volatile` modes and `25%` in the `durable` mode.
A percentage is that of the memory of the machine, or of the limit of its
container (control groups, version 2 or 1) when that is lower, in the `log`
and `volatile` modes; in the `durable` mode it is that of the file system that
holds the store. It is read once, at the start. Where the system does not tell
that size (the memory, on macOS; a file system that reports none), the stored
messages may take 256 MiB if nothing is written, and a percentage that is
written refuses the start (`stored_messages_limit_unmeasured`): a size must be
given. In the `durable` mode the messages are in the file, and what says who has
each of them to receive is in memory too, at most 300 bytes a message. The
number of the stored messages is therefore bounded by 14% of the memory in that
mode, 500,000 on a machine of 1 GiB: a higher `mqttiumd_max_stored_messages` is
lowered to it, with a warning at the start. The Wills stay in memory whole: in
that mode they may take 5% of it at most, 53 MB on that machine. A
store that holds more, since the memory was reduced, starts, says so, and
refuses what adds to them until enough is released. A message counts its content (its payload, its topic and its
properties) and 1,280 bytes, and 960 bytes for each receiver after the first.
A retained message counts, besides, the ClientID and the user of the client
that sent it. One sent to a new subscriber counts 960 bytes, its topic and
its properties again, not its payload; a QoS 2 message that waits for its
PUBREL once every receiver has it, its topic and its properties; a Will, its
payload, its topic, the ClientID and the user of its client, and 1,280 bytes.

The messages may take seven ninths of the limit, the retained ones, which are
among them, four ninths: a new message past that is refused, those accepted are
kept. A retained message at QoS 0 is not refused, since its clients may have
read it already: without room for all of it, its value is kept and the absent
sessions miss it; without room for its value, the topic has no retained value
any more. Either is one `qos0_dropped` record, with `capacity_exceeded`.
Another ninth is for the Wills of the clients that are connected or left
without a DISCONNECT, and for the messages they become: that of a Will takes
the place its Will had. So the client whose queue fills the store and whose
connection is cut has its Will published at once, comes back, and empties its
queue. The limit is never passed: as long as the store stays full, the messages
of the Wills that no receiver has acknowledged take from the ninth of the
Wills. The last ninth is set apart for the retained messages that are replaced
while a new subscriber has yet to receive them ([how they are
sent](#the-retained-messages-of-a-new-subscription)). Once the Wills fill
theirs, a CONNECT with a Will is refused (0x97, or return code 3 in MQTT 3.1.1),
and a Will for several absent receivers may have to wait, each of them after the
first counting 960 bytes more. The number of
the stored messages is limited too (`mqttiumd_max_stored_messages`): of
1,000,000, a message counting for one with each of its receivers and a Will for
one, seven eighths (875,000) are for the messages, the last for the Wills. The
journal's `stored_messages_limit` record gives what the run obtained: `setting`, `of`
(what it is a part of), `total_bytes`, `available_bytes` (`durable` only: what
is free, or taken by the store already), `limit_bytes`, the whole,
`stored_bytes`, the eight ninths of the messages and the Wills, and its shares
`message_bytes`, `retained_bytes` and `will_bytes`. A limit above
`available_bytes` draws a start-up warning.

A message at QoS 1 or 2 is refused when it has no room: in the number of the
stored messages, in their bytes or, for a retained one, in the number of the
topics. No receiver gets it. An MQTT 5 client reads 0x97 in the PUBACK or the
PUBREC and stays connected; the journal has no record for each of them. MQTT
3.1.1 has no code for it, and its PUBACK would say that the message is accepted:
the connection is closed without a packet, and the journal has a
`connection_closed` record with `capacity_exceeded`. The session is kept as at
any other end. A client that sends the message again when it comes back is
closed again, as long as there is no room. That record does not say which limit
was reached: `stored_messages_refused` does (below). By default the number is
157,500: raise `mqttiumd_max_stored_messages` if so many messages wait for absent
clients, `mqttiumd_stored_messages_limit` if they are large, or
`mqttiumd_max_retained_messages` for the topics. `max_queued_messages` limits what waits for one client.

A message whose payload is over `message_size_limit` is another case: it would
be refused at every attempt. No receiver gets it and its client stays
connected. MQTT 5 answers 0x97; MQTT 3.1.1 answers the plain acknowledgement,
as for a message that the access rules refuse, since a client that is closed
instead sends the message again each time it comes back. The journal counts
them as `publish_refused` in its `counters` record; with `--event-level audit`
each one has its own record, with the connection, `cause`, `qos`, `topic`,
`payload_bytes` and `limit_bytes`. A message that the access rules refuse is
counted and recorded there too, at every QoS, with `cause` `not_authorized` and
without the two sizes.

The journal says when the store begins to refuse messages for want of room, and
when it has room again, not each refusal. The first message or Will that a limit
refuses writes `stored_messages_refused` with `state: refusing`. Once the store
holds nine tenths of that limit or less, and the limit has refused nothing for
30 seconds, the same record comes with `state: resumed`; the store is looked at
every 30 seconds until then. Both name the `limit`: a share above
(`message_bytes`, `retained_bytes`, `will_bytes`) or a number (`references`,
that of the stored messages, `max_retained_topics`, `max_wills`). They give the
`setting` to raise, what the store holds of it (`held`) and what is `allowed`.
The second also tells how many were `refused`, a Will that is tried again
counting each time, and the milliseconds since the first (`since_ms`).

`mqttiumd_clean_session_messages_limit` is the limit of the messages at QoS 1
and 2 for the sessions that end with their connection: Clean Session 1 in MQTT
3.1.1, a Session Expiry Interval of 0 or absent in MQTT 5. They stay in memory
in the three modes, for nobody can come back to such a session: they are not
among the stored messages, and their publisher waits for no disk. (A client that
takes up a session that was kept has its messages in the store, whatever it asks
of its end.) It is a percentage of the memory of the machine, or of its
container, or a size, written as above: 6% by default, with a minimum of 4 MiB,
or 128 MiB if the system does not report its memory. A message counts its payload
once, and its topic, its properties and 320 bytes for each receiver, until it is
written.

When these messages fill their memory, the publisher of the next one waits: its
message is not acknowledged, its next packets wait behind it, and it stays
connected, in MQTT 3.1.1 as in MQTT 5. The others go on, and what it
acknowledges passes. Meanwhile a receiver that takes nothing for 2 s, or that has
been sent all it may have and acknowledges nothing, loses the messages it was not
sent yet, and those that come while the memory is full: the journal counts them as
for a full `max_queued_messages`. If what it was sent fills the memory by itself,
its connection is closed 2 s later (`write_room_needed`). The journal's
`clean_session_messages_limit` record gives what the run obtained: `setting`,
`of`, `total_bytes` and `limit_bytes`.

`mqttiumd_transit_messages_limit` is the limit of the messages in transit, in
three equal parts: the messages at QoS 0 that wait for the turn of their
client, those at QoS 1 and 2 loaded from the store to be sent, and the packets
that arrive and are not whole yet. It is a percentage of the memory of the
machine, or of its container, or a size, written as above. Where it is not
written, it is 9%, with a minimum of 12 MiB. The default is 192 MiB if the system does not report its memory.

The packets that arrive count from their first byte until the broker has taken
them: stored, answered or refused. Those that were read at once, 32 KiB at most,
or came in one TLS record, count until the last of them is taken: the broker keeps
them together. The answer to a long SUBSCRIBE or UNSUBSCRIBE,
if it has more than 30 bytes, then counts in the place of its request until it
has left. A packet kept behind a publication that waits for a place in the window
counts 58 bytes more, whatever its length. Each connection has 2 KiB of its own,
which does not count in the part. A packet that is longer than what is left of them
takes the room of its whole length, once, and is then read to its end. When the
part is full, it waits, and the rest of it stays in the socket of its client,
which TCP slows down. Those that wait are served in their order.

A quarter of the part is for short packets, so that they do not wait for the
long ones: a SUBSCRIBE of thousands of filters keeps its room until the store has
taken them. A connection that has 64 KiB at most in the broker, its next packet
included, takes room there when there is no other. When the quarter is full too,
the short packets wait, and are served in their order. A connection that must
wait, and whose packets wait for its client, for a PUBREL most often, leaves the
quarter: what it has counts with the long packets from then on. What has no
place in their three quarters is missing in the quarter until some of it ends.

A packet of 9 bytes at most neither counts nor waits, so an acknowledgement or a
PINGREQ always passes.

On TLS a record can be read only once it is whole. One that has begun counts what
the broker needs to keep it, its length or 24 KiB at most, until it is whole, and
waits for that room as a packet does; its packets count then. A packet that takes
the room of its whole length takes 24 KiB more, for the records that bring it:
one of more than 40 KiB is a long one on TLS. A record of 64 bytes at most
neither counts nor waits: that is room for eight acknowledgements. Known limit: a
client of MQTT 3.1.1 with more than eight messages at QoS 2 under way, whose
PUBREL comes in a longer record, may lose its connection though it does all it
can, when such clients alone fill the part. So may another client beside them
with more than eight at QoS 2 under way, whatever its records. So may a client
that reads slowly while others wait for room, since what it reads gives it no
time: one that has not read the whole answer to a SUBSCRIBE of more than about
2,000 filters, or one of MQTT 3.1.1 with more than eight messages under way,
whose socket does not take their acknowledgements. The session of each is kept.

While a client waits, one that holds room and whose packets the broker cannot
take without it, because one or its TLS record is not whole or it owes a PUBREL
or does not read, so that an answer cannot leave before them, has 5 seconds, and
1 second more for each 32 KiB that it sends. So has one whose long answer has not
left. Then its connection ends (`packet_room_needed`): at once, and all its room
comes back; or, if only its last packet was not whole, once the broker has taken
the packets before it. It waits for nothing of that client then, for 5 seconds at
most after the last of them that it takes. The time that a client waits
for room itself is not counted, there or in `mqttiumd_partial_packet_timeout`.
When what the broker can store by itself would not be enough for the first that
waits, that one goes past the part, one connection at a time and for two packets
at most: a packet larger than the part can still arrive. It must ask for the
second within 5 seconds, and 1 second more for each 32 KiB that it was given;
past them the broker reads no more of it while others wait.

A CONNECT never waits. Beyond the 2 KiB of its connection, it counts apart, as
its bytes come and until its session is open: the CONNECTs have an eighth of the
part, and never less than two of the longest packets. The connection of one that
finds no room there ends at once (`connect_room_full`); a CONNECT of 2 KiB at
most never does. What a client sends behind its CONNECT has the 2 KiB of its
connection alone, and the rest waits for its session to be open.

The messages being accepted, from their admission to the answer of the store, do
not count in it. They have 3% of the memory, 4 MiB at least and 64 MiB at most,
and no setting changes it. Each counts its payload, its topic and its
properties, and one that finds no room there waits. The messages that wait
behind another one to be sent at QoS 0 (see [their
order](#the-order-of-qos-0-messages-and-what-may-be-lost)) count there too,
whatever the QoS at which they were published, each with 320 bytes and its topic
and properties for each receiver. They are the first to go: when room is
lacking, the oldest of the client and topic that hold the most is dropped, with
the reason `capacity_exceeded`. One that the store has not answered yet is not
dropped. Three quarters are for the messages at QoS 1 and 2. One quarter is for
the retained messages at QoS 0: one that the store did not execute is kept until
it is sent there again, and does not hold back the messages at QoS 1 and 2. The
longest message has room as soon as half of that quarter is free.

A QoS 0 message counts its payload once, and its topic, its properties and 320
bytes for each receiver; one at QoS 1 or 2 counts its payload, its topic and
its properties for each. When a QoS 0 message has no room, those that wait for
the clients that hold the most are dropped for it, the oldest first: a client
that does not read costs the others nothing. The journal's `qos0_dropped`
record gives the number of deliveries lost at a time (`receivers`), with the
reason `output_saturated`. If what is being written fills the share by itself,
the message reaches the receivers it has room for and is lost for the others,
with the reason `capacity_exceeded`. A stored one waits in the store. It is
read for a client that has less than 1 MiB to be written, as long as the
messages loaded for all of them fill less than half of the share; past that
half, for one that has less than 64 KiB.

What is being written at QoS 0 does not give way to another message, so each
client has a limit for it: 256 KiB, and the message that passes it. One that was
given as much as its limit, and has taken it all while others waited for it, may
have twice as much the next time. What goes past 256 KiB each stays within half
of the share for all of them together. One of them gets no more than it leaves
to the others: a quarter of the share if it is alone. Each may pass these limits
by one message. A client is back at 256 KiB when nothing is left for it. One
that read quickly and stops can thus keep a quarter of the share, until it is
closed as below or takes it.

What the system keeps for its connection counts as taken, even if the client
reads nothing. The broker then has at most 256 KiB and one message more being
written for it than the system keeps: together, about twice what the system
keeps. Measured with messages of 64 KiB for a client that never reads, on the
machine of the broker, with the default buffers and two I/O threads, this was
256 KiB with a steady 50 MiB/s, and 512 to 2,048 KiB after bursts of 64
messages at once. The system kept 2.6 to 4.1 MiB in the first case.

That limit is also what a client can get in one turn of the broker, in which a
publisher can send 32 messages. A quarter of the share is that many messages of
240 KiB on a machine of 1 GiB, and of 32 KiB where the share is the smallest,
4 MiB. If longer ones come without a pause, some may be lost for a client that
reads: raise `mqttiumd_transit_messages_limit`.

When messages lack room, the broker looks at the clients that hold some: each
has 2 s to take 1 KiB, counted from the first look that sees something to write
for it. One that takes as much, or all that was to be written for it, has 2 s
again. So has one that may read only once its own write is over: what it sends
counts like what it takes, and so does any stop of the broker in reading it,
because its packets wait. For the others, the
connection tries to write once more, and a tenth of a second later it is closed
after one last attempt (`write_room_needed`): the least advanced first, no more
of them than the need asks for. If a stored message has waited 4 s for room and
none could be read for anybody meanwhile, the broker goes on with the clients
that advance or that it does not read, in the same order, once each has had its
2 s. The system may still take some bytes for a client that reads nothing: it
advances in its first 2 s, not in the next ones. A message at QoS 1 or 2 thus
waits a little over 2 s for clients that take nothing, or over 4 s in that case,
as many times as they fill the share,
and 6 s at most for those that advance. Known limit: if tens of thousands of
clients hold messages at that moment, it can be twice as long, and the broker
may stop for some tenths of a second when it looks for room. At QoS 0 nothing
waits, and the broker looks at the clients only when a message is lost for want
of room: one that takes and sends nothing is closed at the second loss that
comes once its 2 s are over. Clients whose connection takes or sends 1 KiB or
more every 2 s, but slowly, and those that the broker does not read are never
closed for a QoS 0 message: they can make others lose some, and the journal
counts them.

A message leaves the count once it is written or acknowledged, so that a client
that acknowledges nothing does not keep the others from their messages. No
limit is too small to work:
each share can be passed by one message, 1,115,136 bytes at most, the largest
packet. At QoS 1 or 2 it is loaded beside half of the share at most, and at
QoS 0 it is sent when no other waits. The journal's `transit_messages_limit`
record gives what the run obtained: `setting`, `of` and `total_bytes` as above,
`transit_bytes`, the whole, `arriving_bytes`, the part of the packets that
arrive, `shares`, the number of shares of each of the two others, `share_bytes`,
what one share is, and `accepting_bytes`, the room of the messages being
accepted.

On a machine of 1 GiB the default 19% has room for 122,000 messages of 16
bytes, topic included, for one receiver, 68,800 of 1 KiB or 13,700 of 10 KiB:
the bytes come before the default number, 157,500. A message of 16 bytes for
800 receivers counts 768,336: that machine keeps 196 of them at the default
number, and 206 where it is raised. A new one past that is refused, 0x97 at QoS 1 or 2
in MQTT 5; in MQTT 3.1.1 its connection is closed without an acknowledgement.

In the `log` mode, what a checkpoint takes while it is written is not in the
limit (in the `durable` mode neither, for the 14% above): until then the messages that end keep their memory, and the rows that
change are copied. That is at most as much again as the state took when it
began, and about 60 bytes a message for the thread that writes it. On a
machine of 512 MiB, write `mqttiumd_stored_messages_limit 17%` in this mode, 12%
with a TLS listener, so that a checkpoint leaves the system enough.

**A store under other limits.** The limits belong to the run, not to the store.
The same or higher ones never refuse a start. An amount lower than at the last
one does when the store holds more of it,
`mqttiumd_stored_messages_limit` written as a size among them: the start is
refused with `store_over_limit`, whose record names the `limit`
(`max_sessions`, `max_subscriptions`, `max_subscriptions_per_session`,
`max_route_targets`, `max_retained_topics`, `max_wills`, `references`,
`exchange_slots`, `receipt_slots`, `stored_bytes`, `retained_bytes` or
`will_bytes`), what the store holds (`held`), what is `allowed` and the
`setting` to raise, where one sizes it. Of `mqttiumd_stored_messages_limit`,
`allowed` is the part above: eight ninths for `stored_bytes`, four for
`retained_bytes`, one for `will_bytes`. That is decided before the run
writes anything: a refused start changes nothing of what the store holds, a log
whose end is torn or a checkpoint in progress included, and it opens again
under limits that have room. Only a change of the file that a power cut
stopped halfway is undone first, which gives back its last committed content.

A percentage never refuses a start: the machine may be smaller than at the last
one, or measure its memory otherwise, with nothing changed in the
configuration. A size that is still the same does not either, when a new
version counts more for each message. A store that holds more than the limit
now gives opens, with a start-up warning for the limit and for each share it is
over (`limit`, `held`, `allowed`). It delivers, acknowledges and removes what it
holds, and takes a message that replaces a larger retained one; it refuses what
adds to them until enough is released. A SUBSCRIBE is served all the same: where
the store has no room, it sends the retained messages one at a time. Retained messages do not leave by themselves: where they fill the
share, clients have to clear some of them, or the limit has to be raised.

The bounds of one message (its content, its topic, its receivers) are not
compared: they apply to the next messages, and what is stored is delivered
whatever they are. A store of another format is refused as well, unchanged,
with `store_format_unsupported`, its `format` and those that this version
`reads`; one made with pinned client certificates and started without them, or
the reverse, with `security_policy_mismatch`.

**Serving modes.** When neither the command line nor the configuration
file sets the I/O threads, plain TCP uses the single-owner mode and TLS uses the
threaded mode. An explicit setting takes precedence. At the rates measured
for this choice (5,000 to 40,000 messages per second) the single-owner mode
spends less CPU per delivered message and wakes fewer times per idle
PINGREQ; the threaded mode keeps a higher peak throughput, mostly for bulk
large payloads. Choose `--io-threads N` (`N >= 1`) for the highest peak
throughput, or to keep the earlier default. The readiness line names the
mode and why it was chosen, for example
`io=single-owner experimental (default for plain TCP)`,
`io=threaded (default with TLS)` or `io=threaded (set)`. The `ready` event records the mode in
`single_owner`. The single-owner mode is still marked **experimental**: its
pass, its wait and the wake of its owner have no model
(`models/reactor-wake/README.md`, "Not covered"), and its open conditions
are listed in `docs/reception/open-conditions.md`.

The distributed executable is built with
`cargo build -p mqttiumd --profile dist --locked`.

Start a build in `mqttiumd/` or below: `.cargo/config.toml` there has SQLite
call `fdatasync`. A build started elsewhere, or with a `LIBSQLITE3_FLAGS` of
your own, is as safe, but a checkpoint in the `durable` and `log` modes then costs more
flushes of the disk; add `-DHAVE_FDATASYNC=1` to that variable to avoid it.

Database and event paths in these examples must be fresh. The database may be
absent, with an existing parent directory. A failed open never falls back to
creating an empty replacement. Event files are created exclusively so earlier
observations cannot be overwritten. Readiness follows exclusive writer startup,
one durable broker epoch and complete owner recovery, not exhaustion of every
recipient queue. An epoch belongs to the broker lifetime, not each connection.

The coordinator waits for the writer's start-up (the store opened and the
broker epoch written) as long as it advances: once it has completed no step
for 60 seconds, neither pages checked, a row read, a record of the log
replayed nor a part of a new image synced, the start is refused with `startup_deadline`. The time a store
takes to open grows with what it holds, up to its limits, and is not bounded.
A stop asked for meanwhile is heard at the next step: the start ends with
`startup_cancelled` and the process with status 0, since it was told to, and no
epoch is opened after it. Each later step of the start-up that
waits for the store (a recovery page, the queued counts, the collection of closed
receipts, the registration of the run's receipts, the access policy's
reconciliation) has the same bound from its own
start, or from its last progress for the two whose work grows with the store
(the closed receipts and the reconciliation), and its own refusal (`recovery_deadline`, `queued_counts_deadline`,
`startup_collection_deadline`, `receipt_registration_deadline`,
`startup_reconcile_deadline`).
`mqttiumd_startup_timeout` sets the bound (60 s by default, settable from 10
to 600 s).
With an available journal, every refusal, at start-up or while serving,
is journalled as `startup_or_runtime_refused` with its code; a failure
before the journal is open (an unreadable configuration, a journal file
that cannot be opened) cannot be journalled and is printed only. The
run's own result survives the writer's shutdown: the first refusal's code
is the one the run returns and the process prints (`mqttiumd refused: ...`)
before it exits with status 2, or 78 when
[the same start would be refused again](migration-from-mosquitto.md#refusals-to-start),
unless it was asked to stop while it started.
The writer is then waited for as in any stop (below, "Stopping the
broker"). One given up is journalled after the refusal as
`shutdown_incomplete` (`writer_deadline`, outcome unknown), and no `stopped`
record follows; it does not replace the refusal's code. Only a run with no
failure of its own returns `writer_shutdown_deadline`. The process exits
without waiting for that writer: the store's lease, a lock on a file beside
the database, ends with the process, and the store is left as after a loss
of the process.

For initially QoS 0, keep the subscribers online. In two separate terminals,
run these commands and wait for `subscription_ready` in their new event files:

```bash
python tests/system/external_pubsub.py --client mqttium --action receive \
  --port 1883 --client-id demo-zero --filter demo/exact --qos 0 --count 1 \
  --expected-granted-qos 0 --expected-delivery-qos 0 --events /tmp/demo-zero.jsonl
python tests/system/external_pubsub.py --client paho --action receive \
  --port 1883 --client-id demo-one --filter demo/exact --qos 1 --count 1 \
  --expected-granted-qos 1 --expected-delivery-qos 0 --events /tmp/demo-one.jsonl
```

Then publish in another terminal:

```bash
python tests/system/external_pubsub.py --client mqttium --action publish \
  --port 1883 --client-id demo-publisher --topic demo/exact --payload volatile --qos 0
```

Both subscribers receive QoS 0, including the subscriber granted QoS 1.
Neither submits manual PUBACK. A successful QoS 0 publisher receipt means
`local-write-only` completion; it proves neither broker processing nor
subscriber receipt. Each subscriber's message is the positive observation.
QoS 0 has `packet_id: null`; a separately recorded Paho receipt token is
not a wire Packet Identifier.

To try mixed durable fanout, run the subscriber commands again with fresh event
paths. Keep expected delivery QoS 0 for `demo-zero`, change it to 1 for
`demo-one`, then publish with Paho:

```bash
python tests/system/external_pubsub.py --client paho --action publish \
  --port 1883 --client-id demo-durable-publisher --topic demo/exact --payload durable --qos 2
```

One admission creates distinct QoS 0 and QoS 1 obligations. Only the QoS 1
recipient sends PUBACK. `--allow-mixed-delivery-qos` also permits observing
both output QoS values on one connection. Receipts retain each message's actual
QoS and identity. Swap `--client mqttium` and `--client paho` to exchange roles;
the matrix reception exercises both implementations.

For offline durable work, create a QoS 0 subscription and disconnect, then
publish an incoming QoS 1 or 2 message:

```bash
python tests/system/external_pubsub.py --client mqttium --action subscribe \
  --port 1883 --client-id demo-offline --filter demo/offline --qos 0
python tests/system/external_pubsub.py --client paho --action publish \
  --port 1883 --client-id demo-offline-source --topic demo/offline --payload queued --qos 1
python tests/system/external_pubsub.py --client mqttium --action receive \
  --port 1883 --client-id demo-offline --resume-without-subscribe \
  --expected-session-present 1 --expected-delivery-qos 0 --count 1
python tests/system/external_pubsub.py --client mqttium --action unsubscribe \
  --port 1883 --client-id demo-offline --filter demo/offline --expected-session-present 1
```

The same offline example with an initially QoS 0 publisher deliberately loses
that occurrence. It is not retained for a later connection.

The helpers use only public mqttium/Paho APIs and wait for subscription results
and client publication receipts. QoS 1 reception uses actual manual ACK:
`--hold-acks --release-acks PATH` withholds it until that file exists within
`--wait-timeout`. Without a release path it disconnects after the requested
count without acknowledging those QoS 1 messages. QoS 0 never enters this ACK
policy. Sleeping after automatic acknowledgement is not proof of held work.

## Accepted profile

Without a configuration file CONNECT requires a nonempty UTF-8 ClientID; from a
configuration file an empty one is assigned or served as Mosquitto does (see the
[migration guide](migration-from-mosquitto.md)). In MQTT 3.1.1, Clean Session 1
creates a fresh session that expires on disconnect. Clean Session 0 opens or
resumes a persistent session, kept indefinitely unless
`persistent_client_expiration` bounds it. In MQTT 5, both Clean Start values
are supported. Session Expiry Interval may be absent (zero) or any u32 value: zero, finite
1..0xfffffffe, or `0xffffffff` (infinity).
The existing command-line pub/sub helpers request infinity explicitly.

| Request | Existing session | Public result |
| - | - | - |
| Clean Start 0, infinity | Persistent | Resume same SessionId, Session Present 1 |
| Clean Start 0, zero/absent | Persistent | Resume state/SP1, set zero retention; end on subsequent close |
| Clean Start 0 | Absent | New SessionId, Session Present 0 |
| Clean Start 1 | Present or absent | End old incarnation if any; new SessionId, SP0 |
| DISCONNECT, expiry zero | Persistent connected | Explicit durable termination |
| Transport close, infinity | Current binding | Preserve session and outstanding responsibilities |
| Transport close, zero | Current binding | End incarnation and recover capacity |
| Transport close, finite | Current binding | Persist original close observation and fixed deadline |
| Reconnect before finite deadline | Detached current incarnation | Resume state/SP1 and invalidate old deadline |
| Reconnect at/after finite deadline | Detached current incarnation | Atomically retire it and create fresh incarnation/SP0 |

CONNACK success waits for a correlated known commit applied by the owner. Open,
replace and close retain one OperationId through unknown outcomes and resolution;
a lost answer cannot cause a second replacement. The durable attachment token
and transport generation guard later closes independently of reusable ClientID.
A takeover first looks at the old connection. If some of what the client sent on
it may still be unread, the takeover is decided once nothing is left to read, or
after 20 ms. A DISCONNECT found there counts as if it had been read in time, so
with reason 0x00 no Will is published, unless a packet sent before it still waits
to be taken. Then the takeover closes the old transport, before it opens the
session: a client that comes back while its
old connection takes nothing waits up to 2 s for its CONNACK. An old zero-retention session ends
before Clean Start handling, so Clean Start 0 then creates a new session/SP0.
The successor's CONNECT deadline (`mqttiumd_connect_timeout`, 3 s by default)
runs from the instant the broker takes its CONNECT. When the broker selects a
live incumbent for closure, that deadline is extended once by a fixed 2 s (the
old connection's flush fallback); the total, at most the timeout plus 2 s, is
still measured from the take. The old connection's close may use those 2 s
when its output cannot be written, and the lookups and the open before it use
the same total: no remainder of it is guaranteed to the store. If the
successor's CONNACK has not entered its connection's output by then,
the successor is closed silently with cause `connect_deadline` and no CONNACK;
with a CONNECT timeout above 2 s the old connection is gone by then, so the
client's retry waits for no flush. With a CONNECT timeout of 2 s or less, which
the start-up report warns about, the successor can reach its deadline before
the takeover ends
(an accepted limit, [open conditions](reception/open-conditions.md)).

A DISCONNECT of any reason code a client may send ends the connection and is
never answered ([ADR 0058](decisions/0058-client-disconnect-reasons-and-tls-close-notify.md)):
its Session Expiry Interval applies whatever the reason, and only reason 0x00
discards the Will. A server-only or undefined reason is Protocol Error 0x82.
DISCONNECT without the property preserves the CONNECT policy; explicit infinity
is supported only when CONNECT was nonzero. CONNECT zero followed by any
nonzero DISCONNECT expiry is Protocol Error 0x82. Duplicate properties and
malformed encodings remain protocol/malformed errors. Finite overrides are
supported; they do not reset a deadline when a command result is delayed. DISCONNECT has no MQTT ACK:
local client completion alone does not establish durable termination.

The end of a client's input (a FIN, its close_notify, a packet cut short)
does not end the transport
([record 0076](decisions/0076-half-closed-transport.md)). The broker stops
reading and takes every packet received before the end, in order, as if the
client had stayed; then it closes, once every frame admitted to the
connection before that decision is written, at once when nothing is owed. A
reply queued meanwhile, a DISCONNECT that answers a refusal for instance,
reaches the client before the end of the stream. The flush is bounded by the
2-second closing fallback, and a frame the client does not read may fail
sooner, 2 s after the last byte it took. On TLS the close sends close_notify
when the session is healthy and no frame is left partly or never written;
otherwise the client reads a truncated stream.

A DISCONNECT waits its turn in the same way: the publications received before
it are taken first. The acknowledgements of the last ones may not be written,
since the client said that it leaves; a client that wants them waits for them
before its DISCONNECT. A new connection with the same ClientID, and any close that the
broker decides, waits for the packets that the core has already put aside, a
few milliseconds as a rule.

An end does not wait for ever. When nothing of the client was taken for the
time of `mqttiumd_credit_timeout`, 60 s by default, the PUBLISH, SUBSCRIBE and
UNSUBSCRIBE packets still waiting are given up, and those behind them as well:
none is taken after an earlier one was given up. An MQTT 3.1.1 publication that
waits for the answers to the ones before it has more time: until these answers
have left, while the client goes on reading. A DISCONNECT behind the packets
given up is read all the same, with its own expiry and Will decision. The
broker reads at most 1,024 packets behind one that waits, though: a
DISCONNECT behind more than that is still in the socket when the connection
closes, is not read, and the Will is published. At QoS 2 the broker takes at
most twenty publications without a PUBREL, whether the client stays or not:
after the end of the input no PUBREL can come, so the next one and every
publication at QoS 1 or 2 behind it are given up at once. A client that sends
its DISCONNECT behind such a publication and leaves its socket open has
not ended its input: only its Keep Alive closes it. `connection_closed`
counts the PUBLISH packets given up, by QoS, in `not_taken`:
`{"qos0": 0, "qos1": 0, "qos2": 1}`; the field is absent when there is none.

A client whose end waits must still read what it is sent. If it takes no byte
for 2 s, or does not read while others need the memory it holds
(`mqttiumd_transit_messages_limit`), its transport ends before that limit: the
packets that the core has already put aside are taken and the others are given
up. The reason in `connection_closed` stays the end of its input, which came
first.

A close's facts (its code, its instant and session clock, and for a
DISCONNECT its expiry and Will decision) are fixed by the first decision to
close, and neither the flush nor a write that fails during it changes them:
`connection_closed` records that code, and a finite session expiry runs
from that clock. When the transport fails, a new connection takes the session
over, or the broker decides the close for a reason of its own, while packets
wait behind a publication held for capacity, those packets are read once, in
order, and none is admitted: the first protocol error among them decides the
close as a loss; otherwise the first valid DISCONNECT decides it, with its own
expiry and Will decision. A held PUBLISH, SUBSCRIBE or UNSUBSCRIBE is then
neither admitted nor acknowledged, and the publications are counted in
`not_taken`; a client that did not receive its acknowledgement sends the
request again when it resumes.

The broker closes the transport before it commits the end of the session
([ADR 0059](decisions/0059-disconnect-durability-boundary.md)). The end of
the client's stream, or close_notify, is therefore not an acknowledgement.
The end is durable when the lifecycle command commits:

| `--storage-mode` | The end of a session is durable when |
| - | - |
| `durable`, `log` | the `fdatasync` of the record in the log returns |
| `volatile` | the next snapshot is written, or never without snapshots |

If the process is lost before that commit, a session opened with a non-zero
interval and ended with interval 0 is resumed (Session Present 1), and a
Will that a normal DISCONNECT cancelled is published by the restart. The
`session_changed` event (`Closed` or `Detached`) is written once the store
has answered.

[ADR 0029](decisions/0029-explicit-session-lifecycle.md) defines the
atomic target-only cancellation and lifecycle authority. Ending a session
cancels its own filters, deliveries, claims and incoming markers. Publications
already owed to other destinations survive their producer's termination.
Cancelled obligations are not counted as successful deliveries. No terminal
session row is retained per historical ClientID; SessionIds never repeat.
Actual broker-epoch opening ends previous zero-retention sessions before owner
recovery/readiness. Persistent sessions remain until explicitly ended or until the bound of
`persistent_client_expiration`; there is no other eviction, and
`global_max_clients` bounds the sessions.

For a short lifecycle demonstration against the running broker:

```bash
python tests/system/external_sessions.py --client mqttium --port 1883 \
  --client-id demo-ephemeral --clean-start 1 --expiry 0 \
  --topic demo/lifecycle --qos 1 --expected-session-present 0
python tests/system/external_sessions.py --client paho --port 1883 \
  --client-id demo-persistent --clean-start 0 --expiry infinite \
  --expected-session-present 0
python tests/system/external_sessions.py --client paho --port 1883 \
  --client-id demo-persistent --clean-start 0 --expiry infinite \
  --disconnect-expiry 0 --expected-session-present 1
```

These helpers use the public APIs.

The profile accepts ordinary and retained QoS 0/1/2 PUBLISH, PUBREL, hierarchical SUBSCRIBE and
UNSUBSCRIBE, recipient PUBACK/PUBREC/PUBCOMP, PINGREQ and ordinary DISCONNECT. Completed valid
packets reset the 1.5-times-Keep-Alive deadline; fragments do not. Keep Alive 0
disables that MQTT timer, not partial-packet/write deadlines, unless
`max_keepalive` replaces it. PINGREQ passes
through the core and produces PINGRESP.

User Name and Password are checked against the `password_file` of a
configuration file's listener (see the [migration guide](migration-from-mosquitto.md)); the command line's listener and
the pinned-certificate listener do not offer them, and refuse a CONNECT that
sets either (0x83 / return code 4). Enhanced Authentication is outside this
profile, and the broker sends no topic alias. No Local,
Retain As Published and valid Retain
Handling values are accepted and durably preserved per subscription. No Local
removes only its own matching contribution before aggregation. RAP is combined across eligible live contributions; retained replay always sets
RETAIN1. RH is evaluated per ordered filter occurrence as described below.

A client gets one copy of a message for its own subscriptions, with the
Subscription Identifier of each of them that matches it and has one, two equal
ones both; a
retained message sent for a SUBSCRIBE has that of its subscription alone. They
are those of the time the message came: a message that waits for a client keeps
them when the subscription is replaced or removed, and once the broker is
started again. One copy has 128 at most. A SUBSCRIBE after which a copy could
have more is refused for the filters that would do it, with 0x97 in the SUBACK,
and the others are served: no message is refused, or loses an identifier, for
that. The store counts 64 bytes and the identifiers for each copy that has some,
until that copy ends.

The clients that subscribe to one `$share/{ShareName}/{filter}` are a group,
those of MQTT 3.1.1 too, and the group gets one copy of each message that the
filter matches, beside those of the other subscriptions of its members. So a
client may get several copies of a message: one for its own subscriptions, and
one for each group that chose it, with the identifier of that subscription
alone. The member is chosen for each message, from the one after the last one
chosen: the first that is connected with room in its window, else the first that
is connected with room in its queue (`max_queued_messages`), else the first that
is away with room in its queue. One that may not read the topic is passed over,
as is one that is away for a copy at QoS 0. If nobody can take the message, the
group does not get it; if that is for a full queue, it is counted as any other
that a full queue refused. A member gets its copies at the QoS that it was granted, and
they are its own from then on: they wait for it while it is away, and nobody else
gets them if it refuses them, if it unsubscribes or if its session ends. In this
last case the standard says that a message sent at QoS 1 and not acknowledged
SHOULD go to another member (MQTT 5 §4.8.2): the broker departs from it. A shared
subscription is given no retained message, and it has no No Local: a member may
get what it publishes. A group ends with its last member.

So a worker whose session ends with its connection loses the work that waited for it
when it stops, while the others are idle. Workers that must lose none connect with
an identifier of their own that stays the same and a session that outlives the
longest stop (Session Expiry Interval, or Clean Session 0), without Clean Start, and
acknowledge a message once the work is done: each finds its own messages again.

Information the protocol gives a server nothing to do with is validated and left unused: a User Property on CONNECT,
SUBSCRIBE, UNSUBSCRIBE, an acknowledgement or DISCONNECT, the Reason String of an acknowledgement or of a DISCONNECT, and
Request Response Information (no Response Information is returned).

An MQTT 5 publication carries its application properties end to end
([record 0053](decisions/0053-publish-properties.md)): Payload Format
Indicator, Content Type, Response Topic, Correlation Data and its User
Properties, in their order. They are stored with the publication, sent
unaltered to MQTT 5 subscribers, live and in retained replay, and left out
of the PUBLISH an MQTT 3.1.1 subscriber receives. Only the length of the
packet, 1,115,136 bytes, bounds them and the number of User Properties; a
longer packet is refused with 0x95. A Payload Format
Indicator of 1 over a payload that is not UTF-8 is refused with 0x99. The
message of a Will has the properties that its CONNECT gave, under the same
rules.
Malformed options are distinguished from well-formed unsupported options.

Necessary CONNECT properties are validated. Peer Maximum Packet Size constrains
every output. Peer Receive Maximum constrains QoS 1 and QoS 2 output in addition to the
local limit; QoS 0 neither consumes nor returns receive-window credit in either
direction. Topic Alias Maximum and Request Problem Information are checked;
no alias or diagnostic string is emitted. CONNACK advertises Receive Maximum 20 (or `max_inflight_messages`),
Maximum Packet Size 1,048,584 (or `max_packet_size`), Topic Alias Maximum 10 (or
`max_topic_alias`), wildcard, retained, subscription-identifier and
shared-subscription availability. The announced size follows the payload limit: no
PUBLISH within it carries more than 1,048,576 bytes of payload, so none is refused
for its size. The announcement is also a limit: an MQTT 5 packet larger than
it, of any kind, is answered DISCONNECT 0x95 and the connection is closed.
The transport itself reads frames up to 1,115,136 bytes, which a CONNECT with a
large Will needs before any announcement, and which bounds an MQTT 3.1.1
packet, to whose client nothing is announced. Maximum QoS is omitted: that property can
only encode 0 or 1, while this profile accepts incoming QoS 2.

Malformed encodings, invalid protocol/context and valid unsupported features
have distinct stable error/event codes. Complete properties are validated before
classifying an unsupported feature. A refusal attempts a bounded MQTT response
when the peer's limit is known, then closes the unusable connection. Ignoring
a feature never produces a false success.

A fixed header the transport refuses is answered the same way without waiting
for a body: an MQTT 5 client that holds its CONNACK receives DISCONNECT 0x95
for a packet larger than the transport reads and 0x81 for forbidden flags or a
malformed Remaining Length. The transport frames nothing further and drops
what the peer still sends until the connection closes, with
`packet_too_large` or `malformed_header` as its cause. A refused first header
names no protocol version and MQTT 3.1.1 has no packet for it: both are closed
without one.

A SUBSCRIBE or an UNSUBSCRIBE may carry as many filters as its packet holds. The
core takes eight in one request, so a larger one is served as the sequence of
its unit requests, in order, each authorized as a request of its own, and
acknowledged once with one code per filter: what it leaves subscribed or removed
is what the unit requests would leave (MQTT-3.8.4-5, MQTT-3.10.4-6). No other
packet of the connection is taken while it lasts. The packet is checked whole
first, then kept as it came: each unit request is read from it when its turn
comes. A filter of a SUBSCRIBE longer than `mqttiumd_max_topic_bytes`, 1,024 by
default, or with more than 200 `/`, is refused for itself (0x97, 0x80 in MQTT
3.1.1) and its neighbours are served: 0x97 names a limit of the broker, the same
for every client, where 0x8F would say that this client may not use the filter.
An UNSUBSCRIBE takes a filter of any length, which may be stored since a larger
setting; one with more than 200 `/` holds no subscription (0x11 in MQTT 5). A
filter that the client is not subscribed to is answered without the store. A
topic name has the same two bounds: a PUBLISH past one closes the connection
(0x90), and a CONNECT whose Will is past one is refused (0x90, return code 3 in
MQTT 3.1.1).

One SUBSCRIBE is served for as many filters as a client may have subscriptions
(`mqttiumd_max_subscriptions_per_client`, 10,000 by default): the first ones,
which are granted or refused as in any SUBSCRIBE. Those behind them are refused,
each with its own code (0x97, 0x80 in MQTT 3.1.1). A filter given several times
counts each time. If the last one is refused so, the subscription stays as the
one before made it.

## Bounds and transport

The executable reports its profile, `tcp-will-pubsub-v1` or
`mtls-will-pubsub-v1`, and its effective limits in the readiness event.
`contracts/v1/product-profile.json` freezes the bounded profile of the earlier
receptions under the same identifier; the receptions this guide cites ran
with it, at sixteen connections.

| Limit | Frozen reception profile | Executable today |
| - | -: | -: |
| Connections (`--max-connections`) | 16 | As many as sessions |
| Sessions (`global_max_clients`) | 128 | 25,000 for each GiB of the memory by default, from 4,096 to 100,000 |
| Subscriptions (`mqttiumd_max_subscriptions`) | 128 | 5 for each session by default, 20,480 at least |
| Filters per core request | 8 | 8; a larger SUBSCRIBE is split |
| Receivers of a publication (`mqttiumd_max_receivers`) | 16 | As many as subscriptions by default |
| Packet read from the transport, bytes | 65,536 | 1,115,136 |
| Maximum Packet Size announced, bytes | 32,776 | 1,048,584 |
| ClientID (`mqttiumd_max_client_id_bytes`), bytes | 1,024 | 1,024 by default |
| Topic and filter (`mqttiumd_max_topic_bytes`), bytes | 1,024 | 1,024 by default |
| `/` of a topic and of a filter | | 200, as Mosquitto |
| Topic Aliases of a client (`max_topic_alias`) | 0 | 10 by default |
| Payload, bytes | 32,768 | 1,048,576 |
| Payload of a Will, bytes | 32,768 | 65,535, the most a CONNECT carries |
| Input queue of a connection, items | 4 | 32 |
| Output queue of a connection, items | 4 | 256 |
| Writer queue | 32 | 1,024 |
| Commands in flight | 16 | 16 per sixteen connections, at most 512 |
| Timers | 512 | 512 per sixteen connections |
| Stored messages, one for each receiver that gets it at QoS 1 or 2, if its session outlives its connection, or that is absent (`mqttiumd_max_stored_messages`, `references` in the journal) | - | 10 for each session by default, 180,000 at least: seven eighths for the messages, and the whole for those the Wills become. The Wills, armed or waiting to be published, may take an eighth of the number: more than the one for each session that a store keeps by default (`mqttiumd_max_wills`) |
| Physical receipts | 8,192 | 65,536 |
| Closed generations remembered | 8 | 8 |
| TLS handshakes in progress at once | 8 | 64 per TLS listener (`mqttiumd_tls_max_handshakes`) |
| Password checks of one source address, queued or running | - | 4 (`mqttiumd_auth_per_source`) |
| CONNECTs waiting their turn for a password check, in all | - | 128 to 4,096 |
| The same, of one source address | - | 64, or four times `mqttiumd_auth_per_source` when that is more |

A TLS listener accepts a connection at once, as a plain one does. The
connection waits without TLS state until its client has sent its first TLS
record whole, and takes one of the listener's places for handshakes then, 64 by
default. While they are all taken, the next clients wait for one in the order
in which the broker finds their records whole, close to that of their arrival,
and are served as handshakes complete, fail or reach their 2-second deadline
(`mqttiumd_tls_handshake_timeout`). So a client that connects and sends
nothing, or only the beginning of a record, holds no place, and delays nobody:
it is closed two seconds after its accept (`connection_closed` with
`tls_handshake_deadline`). One that sends a whole record and then stops
does hold its place for two seconds. Connections already established are served
meanwhile ([record 0082](decisions/0082-tls-handshake-budget-backlog.md)).

Until its handshake timeout, a silent client loses its room only when a new
client needs it: the broker is full, or its listener is at its own
`max_connections`. In detail:

- The connection limit (`max_connections`, of the listener or
  of the broker) counts the TLS connections that wait too. A listener accepts
  no more as long as those whose handshake is not over hold as much room as
  they leave to the others: a flood on one listener leaves them half the room.
  Past that, its next clients wait in the kernel's queue, and those of the
  other listeners are served. That wait is the rule and not a fault: behind
  4,000 clients of its own listener that took up to 1.5 seconds to speak, one
  was served after 2.5 seconds.
- A client that has sent no whole record an eighth of
  `mqttiumd_tls_handshake_timeout` after its accept, 0.25 seconds by default,
  is late. It keeps its connection and is served if it speaks later, but its
  room counts as one left to the others. When none is free, a new client has
  the room of the oldest late one, of its own listener first, unless that one
  has begun its handshake. The late one is closed (`connection_closed` with
  `connection_limit`) and has to come again. A client that sends its first
  record in time is never closed for another, nor is a plain connection.
- Late clients that speak, and begin their handshake, take back what they left
  to the others: at most `mqttiumd_tls_max_handshakes` rooms on a listener (64
  by default), each for one handshake timeout.
- When no client is late, a new one waits for a handshake to end. With none
  under way it is taken and closed at once without a byte
  (`connection_refused` with `connection_limit`, or
  `listener_connection_limit`); when a connection ends, a new one is served.

`crates/mqttiumd/tests/limits_wire.rs` and
`crates/mqttiumd/tests/wire/listeners_wire.rs` drive these limits.

Each connection takes a file descriptor, and the broker keeps some for
itself, so that the store, the journal, a reload and the stop still open
their files with every connection taken: 32, 2 for each I/O thread (2 in all
in the single-owner mode), and 7 for each listening socket (a listener
without an address has two, IPv4 and IPv6). So 100,000 connections
on one address need 100,000 + 32 + 2 + 7 = 100,041 descriptors. A service commonly
starts with a soft limit of 1,024 and a hard limit of 524,288: the start
raises the soft limit to the hard limit, and nothing has to be set. A hard
limit below the need does not refuse the start: the broker serves the
connections there is room for and refuses the next ones as above
(`max_connections` of the `ready` event is the number served). A number that
the configuration gives and that has no room draws a warning on standard error
and in the journal (`startup_warning`, with both numbers). The start also
gives the kernel's table of the process's descriptors the size of the run, so
that it does not grow while the clients come: 8,192 places and 66 KiB for
4,096 connections, 131,072 places and 1 MiB for 100,000. systemd gives a
service a hard limit of 524,288, so its unit needs no `LimitNOFILE`, and a
lower one there would take connections away. For more connections than that:

```ini
[Service]
LimitNOFILE=1048576
```

The kernel setting `net.core.somaxconn` bounds the clients that may arrive at
the same instant on a listening socket, 4,096 by default on current kernels:
they wait there to be accepted. The kernel drops the connections past it, their
clients try again a second later or more, and `nstat -az TcpExtListenDrops`
counts the drops.

If descriptors or memory run out all the same (another program took the
system's, or the limit was lowered while the broker runs), the connections
open are served, and a listener that cannot accept tries again ten times a
second: the next clients wait in its TCP backlog and are served once a
descriptor is returned. The journal says so when it begins, then every 30
seconds while it lasts: `accept_stalled`, with the `listener`, the `cause`
(`EMFILE`, `ENFILE`, `ENOBUFS` or `ENOMEM`), the `failures` since the
previous record and `recovery: automatic`. The same happens while a rule of
the system forbids the accept (`EPERM`). A network error of one connection
is passed over: the listener takes the next one at once. An error of the
listening socket itself ends the run (`accept_failed`).
`crates/mqttiumd/tests/wire/descriptor_limit_wire.rs` drives these cases.

Timers, ordinary inputs and the effect box are multiplied for every further
sixteen connections of the limit; the effect box stops at 4,096 and the commands in flight at 512. A full input queue slows its peer through
TCP and closes nothing; the store worker commits the commands waiting in
its queue as one transaction (record 0045). Maintenance and up to thirty-two
session lifecycle operations in flight share the writer's reserved control
lanes of 64 places; the lifecycle commands that wait are committed with those
commands, in one transaction of which they are the first and take at most half
(record 0069). The question of a CONNECT about the Will of its client does not
divide it: it is answered after the commit. When the store cannot commit such a
transaction, the lifecycle commands and the others are presented again, apart:
a message too large for the disk does not hold the end of a session.

Only the end of a session with subscriptions, or the CONNECT that replaces it,
changes what a message leans on. Such an operation starts when no message and
no subscription change is waiting for the store's answer, and those that wait
go first; several start together. Every other one, a client that connects or
one that leaves its session behind, starts beside them. The lifecycle
operations that wait for a place
(session opens, the close, Will-end and detach intents, due session
expiries) wait in one queue: the connections' operations in the order their
CONNECT or intent arrived, the expiries in the order they fell due. The
coordinator admits a set of them when none is in flight, the kind that
leads it first: while both kinds wait, a set led by the connections'
operations is followed by one led by the expiries, and the reverse.
Operations other than opens take at most twenty-four of the thirty-two places,
and the kind that leads leaves one of these to the other. While a set is in
flight, nothing joins it if an operation of the other kind could be admitted:
a CONNECT waits for the end of a set of expiries, and no longer. No two operations of one Client Identifier,
session or connection are in flight together; among the connections'
operations a later one sharing any of them with an earlier one waits
behind it, and an expiry waits behind a waiting close, Will end or detach
of its session. Maintenance has four owner control inputs. Closure facts
are bounded at two per transport: a transport's close waits in a lane of
its own, its end, Will end or detach in the lifecycle queue, both under
that one bound. Known terminal operation
timers are removed only after their corresponding owner transition applies.

A client that does not read its output is owed at most one frame of the
shared effect box. The packets the broker answers with a frame to their
sender (PINGREQ, PUBREL, QoS 1 and 2 PUBLISH, PUBREC, SUBSCRIBE,
UNSUBSCRIBE) are read from a connection, in one visit, only while its
output queue has room for their answers (read once a visit); once its
output refuses a frame, nothing more of it is read until it reads. A
client that reads is never slowed. Known limit: the room is read when the
packets are taken, not reserved. A connection whose output has room may
send up to the packets of one visit (32, or 256 PUBRELs and PUBRECs)
while, in the same turn and before their answers are dispatched, other
frames to that same connection (QoS 0 deliveries) take that room. Those answers then wait in the effect box, at most
the packets of that one visit, once per connection, until that client
reads or leaves. Reserving each answer's place in the connection's own
output when its packet is taken, deliveries seeing the room less those
reservations, would close it without slowing anyone.

With 4,096 sessions, the least by default, there are 81,920 incoming exchange
entries, twenty for each session the broker can hold (`global_max_clients`) whatever
`--max-connections`
([ADR 0061](decisions/0061-session-exchange-bound.md)), and a separate
outgoing delivery table of 180,000 entries: one
entry for every reference the durable account admits. A restart gives an entry
to each stored delivery already claimed for its client; those still queued stay
in the store until their session has room to send them.
The coordinator finds each delivery by its packet identifier. A binding does not occupy a place in the PUBLISH
window: PUBRELs a resumed session is sent again take none of the new
connection's window, so one connection may hold more bindings than its window.
QoS 0 messages have
a volatile queue of 32,768 entries. The memory of both is that of
`mqttiumd_transit_messages_limit`. The frozen profile had 128 entries and 4 MiB for each. With as many
sessions, the durable account has 180,000 references, 261,920 exchange slots and the memory
`mqttiumd_stored_messages_limit` gives the stored messages. The slots are twenty
for each session, for incoming QoS 2, and one for each message the store may
hold, which a stored message sent at QoS 1 or 2 takes until its client has
acknowledged it: what some clients leave unacknowledged takes no slot of the
others. Seven eighths of the references are for the messages, the whole for those the Wills become. For outgoing QoS 1 and 2 the broker caps the active PUBLISH window at
256 per connection and honors a smaller Receive Maximum from the peer. The
twenty announced by the broker is the incoming limit. QoS 0 uses no such slot.

A packet in progress takes 2 KiB at most until that much of it has arrived,
then the memory of its whole length, which is counted: a peer that announces
1 MiB and sends ten bytes holds almost nothing. A CONNECT takes the memory of
the bytes that have arrived, twice at most. Socket
send buffers keep the size the system gives them; the effective value is
recorded. Separate
reader/writer tasks serve each connection. SQLite runs on its exclusive worker,
never in the owner reactor. A packet that has begun to arrive has 60 seconds
without a byte of it (`mqttiumd_partial_packet_timeout`), again after each
byte, as a TLS record has, or 5 seconds and 1 more for each 32 KiB when others
wait for the room that it holds (`packet_room_needed`). A socket is left unread
while its packet waits for its part of `mqttiumd_transit_messages_limit`. CONNECT has 3 seconds from the accept
(`mqttiumd_connect_timeout`), and each active write (a frame, a coalesced
batch, or a TLS control output) 60 seconds without a byte taken
(`mqttiumd_write_timeout`): the time counts from its activation, and starts
again at each byte the socket takes. It is 2 s at most once the broker has
decided to close the connection, or the client has ended its input, even if
the broker has not read the bytes before that end. While the broker leaves
unread what the client sends, because that waits for room or for the store, the
client may be blocked in its own send: the time stops, and starts again when the
broker reads. It runs if that waits for the client itself, which does not read
its answers or owes a PUBREL. A connection whose memory
others need can end before that time (`write_room_needed`,
`mqttiumd_transit_messages_limit`). That time is judged only
immediately after a non-blocking write attempt that leaves bytes
outstanding: a write whose every byte the
socket accepted is complete whatever the clock reads, and an overdue write
gets at most one more attempt, so a broker that stalled past the deadline
while the peer drained its window sends the write instead of closing the
connection. On TLS a frame is encrypted by records of 16 KiB, each once the
socket has taken the one before: one record at most is held twice. A frame
with message expiry is encrypted once the socket has taken the first byte of
its record, and says the lifetime left at that moment. A plain write is
activated when an immediate write leaves bytes outstanding, or before the first attempt of a frame with message expiry (an
immediate write that completes has no limit); an encrypted frame before it
is sealed; a TLS control output at its first attempt. Cancellation, and a
frame's message expiry before its first byte, are still checked before each
attempt. A deadline charged to the peer (partial packet, Keep
Alive, TLS handshake) is judged only after the bytes that have already
arrived are read: a broker that stalled past it (a slow disk, a stopped
process, a coordinator busy in the single-owner mode) reads what the peer
sent in time and does not close the connection for its own lateness. With
reactor threads, Keep Alive also waits for a transport that has taken bytes
from the socket and not yet recorded the packet they frame. A TLS input turn
frames what its last read decrypted before it ends, so a packet whose last
record that read took is recorded heard in that turn. A CONNECT a TLS client
sends with the last flight of its handshake, read by the turn that completes
the handshake, counts as being read until the first turn after it frames
and records it. Past the Keep Alive
deadline that wait lasts at most 5 s from its first deferral, counted from
the instant the broker records that deferral, not from the clock reading of
the pass that made it (a process stopped in the middle of a pass does not
spend the grace of a packet sent in time), a fixed grace that
`mqttiumd_partial_packet_timeout` does not change (a longer
partial-packet timeout would let a peer hold its connection that much
longer past its deadline): a peer whose bytes frame no packet (TLS records with no application
data) is then closed for Keep Alive. During the wait the broker judges the
deadline again every 20 ms and at the end of the wait, not at every pass: a
deferred deadline costs at most about 250 judgments of its connection, and a
peer that keeps one deferred does not keep the broker busy. A packet that
arrives meanwhile is served at once, as any packet is; a peer whose bytes have
all been read, a byte of a packet and silence included, is not deferred and is
closed at its deadline.

When the broker has stopped reading a client whose bytes wait, for the store, for
room, for a place in its window or for a credit, Keep Alive runs from the last bytes
that its socket has received, read or not. Past it, on Linux, the broker looks at the
socket:

- the client could have sent more, since at least half of the memory of its socket is
  free and the system refused nothing of what it sent: it is silent, and is closed;
- it may be blocked, since the broker does not read it: its system is asked whether it
  is there, for a little more than half a Keep Alive, 6 seconds at least. A link that is
  cut for less than half a Keep Alive ends no client. Without an answer it is closed,
  at 2.1 Keep Alive, or a little later if some output waited for it. With one it is
  not, and is judged again one and a half Keep Alive after it.

A client that only waits for a PINGRESP, and sends nothing meanwhile, is silent too: the
answer to its PINGREQ may wait behind packets that the broker does not read yet.

Linux answers through its module `tcp_diag`, which it loads by itself. Where it is not
there, the start says so (`startup_warning`), and the broker does as on another system.

A client that ends its connection, or whose system resets it, in the middle of a packet
that waits for room is known at once. In two cases a client that waits for room is
found only when its turn comes: its program hangs while its system answers, its socket
being full; or it ended behind whole packets that the broker has not read, where a
DISCONNECT may be. On other systems than Linux, every silent client is found then only.

No single time bounds that turn: it depends on those that wait before it. Each of them
has 5 seconds, and 1 second more for each 32 KiB that it sends: 39 seconds at most for
the longest packet. As many have theirs at once as three quarters of the part hold,
about twenty of the longest packets on a machine of 1 GiB. Meanwhile such a client keeps
its connection and about 34 KiB, and its Will is not published; its own next connection
takes its place at once.

When the broker reads again, the clock starts with what it reads, and with each 256 KiB
that it reads at once of a longer packet; a client is then found 5 seconds late at most,
if the broker was reading as it was judged. The write of its answers has its own limit
(`mqttiumd_write_timeout`).

The time in which the broker does not run counts against no client. After a stop of more
than half a second (a paused container, a machine that swaps), a wait that began before it
has 5 seconds more, counted while the broker runs and given once, before it ends a
connection. Message Expiry, Session Expiry and Will Delay go on. A slow disk is no stop.

The CONNECT deadline has two parts. The
peer's: its CONNECT received within the CONNECT timeout (3 s by default) of
the acceptance, judged the same
way (bytes in the socket, a transport reading them, or a packet the transport
framed and the broker has not taken yet defer it, for at most the same
fixed 5 s from the first deferral, judged again every 20 ms). The broker's: once it has
taken the CONNECT, the password check, a hold for a policy reload and the
session open have the same timeout again, from the take, extended once by the
2 s close-flush fallback when a takeover of a live incumbent begins for it
within that budget (one fixed addition, made when a live incumbent is
selected for closure, the total still measured from the take: at most the
timeout plus 2 s, and no part of it is reserved for the store). The budget
bounds the wait until the CONNECT's answer enters its connection's output: the
expiry alone never cancels a CONNACK queued before it ends (its writing stays
subject to the write deadline, the close-flush fallback and the transport),
and an answer still inside the broker when it ends is never sent. The broker judges it on the clock of one
turn: at the start of the first turn past the deadline, every CONNECT past it
is decided before anything that turn reads is applied.

At most `mqttiumd_auth_per_source` password checks of one source address (4 by
default) are queued or run at once, and the queue of checks is bounded. A
CONNECT past either bound waits its turn for a check: in the order the broker
takes them within one address, the addresses one after the other, and a new
CONNECT never before those that wait. What may wait is bounded too: in all,
twice the length of the queue of checks, at least 128 and at most 4,096
CONNECTs; of one address, four times `mqttiumd_auth_per_source`, at least 64 and
at most half of that total. A CONNECT past one of these two bounds is answered
Server busy at once, without waiting for the deadline; one that waits is checked
in its turn, or answered Server busy at the end of its budget, or shortly
before: a check that, at the pace it runs, could not end in the time left is
given up, and its CONNECT is answered at once. With more CONNECTs than the
broker can check, its time then goes to checks that end. The new
CONNECTs of one address therefore never take more than half of what may wait,
and those of another address still wait and get their turn. Several addresses
together can fill it: the excess is then answered Server busy until a place
frees. A CONNECT whose check a reload makes run again, and that finds the queue
full, waits again whatever these bounds, before those of its address taken after
it.

The budget is a cutoff: a CONNECT past it is
never advanced, even when what would advance it (its check's verdict or a
check again under a reloaded table, the end of the reload that held it or the
start of the next one, its Will lookup's answer, the step of its planned open,
the answer of its committed open, the store's refusal of it) is read after the
deadline, in whatever order the broker's turn reads it; it is judged as it
stood at the deadline, and a policy reload neither refuses nor closes it. A
refusal or a busy answer already queued on a connection whose CONNACK was
not sent is flushed and never cancelled by a later reload; a success CONNACK
already queued makes an established connection, which a reload may still
close at once like any other. A takeover has begun for a
CONNECT once the broker selected a live connection of its ClientID for closure,
even if that connection was already flushing its own close or ends by a
DISCONNECT it had sent before. A CONNECT for which no takeover has begun at any
point of the attempt is answered Server busy (MQTT 5 reason 0x89, MQTT 3.1.1
return code 3, Session Present 0) and closed when the broker can still withdraw
it for certain: its password check had not ended or its verdict was not yet
applied (the check is cancelled, and a job not started is dropped unhashed), a
policy reload held it, it waited for the Will lookup of its ClientID, or its
session open waited unplanned in the broker's lifecycle queue or was put back
from its plan before the owner took it. The attempt is
withdrawn first (a late lookup answer is ignored, the queued open is removed),
so nothing of it is ever stored: no session opened or erased, no Will armed,
and the retry's Session Present is what it would have been. Any other CONNECT
still pending then is closed silently, with cause `connect_deadline`: one whose
takeover began (a reload hold after it included), or whose open was planned,
taken by the owner or offered to the store, since that open may still commit
(record 0071), or whose answer (a success, or the store's refusal) was decided
and not yet queued; it is reconciled in the background. The two closes are
told apart in the journal: `server_busy` when a busy CONNACK was decided,
`connect_deadline` when no CONNACK was sent. On a silent close, a client
DISCONNECT the transport decoded before the deadline keeps its own facts (its
Session Expiry Interval, its Will decision, its close code); an attempt
answered busy is answered before any such packet is read. Every busy answer is
journalled `connect_busy` at the default event level, its `stage` naming what
the CONNECT waited for (`check_deadline` for a password check, running, queued
or waiting its turn, `reload_hold`
for a reload hold, `will_lookup` or `open_queued` for an attempt withdrawn) or
why it could not wait for a password check (`auth_source_wait_full` or
`auth_queue_wait_full` when as many CONNECTs waited as may, of its address or in
all, `auth_pool_unavailable` when no check can be made), then its close, `connection_closed`
with code `server_busy` (with `connection_messages false` that close is counted,
not written, while `connect_busy` is still recorded). The busy answer is a
decision, journalled before its CONNACK is queued: when that CONNACK exceeds an
MQTT 5 client's Maximum Packet Size or cannot be queued on the transport, the
connection is closed `server_busy` and no byte of it is sent; a transport that
accepted it may still fail after writing part of it. An open submitted to a store that
then stalls past the deadline is still closed silently: the busy answer does
not remove those closes. A CONNECT sent during a broker stall as long as the CONNECT timeout or longer is answered once
the broker runs again. Cancellation closes both socket halves. A started frame
completes or its transport closes.

The bounded Outbox retains effects with the same identity until acceptance or
a correlated outcome. For ordinary live QoS 0 deliveries, output saturation returns a typed
refusal to the owner for an explicit drop. The owner
paces QoS 0 per connection
([ADR 0063](decisions/0063-qos0-paced-per-connection.md)): at most 224 QoS 0
frames, or fewer if they reach the limit in bytes of the client (above, with
`mqttiumd_transit_messages_limit`), are in the output queue of a
connection, which has 256 places, and the
next ones leave once half of these have been written, or as soon as one has when 912 deliveries or more
wait. Up to 1,024 deliveries wait for a connection,
in order; past that the oldest is dropped with `output_saturated`. For a required retained replay at QoS 0, a full queue
leaves the send pending on its original connection. Each generation holds
up to 16 consumed deliveries. They preserve order while other subscribers
continue to receive theirs. A write or a terminal connection outcome releases
the charge. The write deadline closes a transport that cannot progress. Durable
results remain correlated after socket closure. Generations do not repeat,
and the runtime checks its live map before core delivery even after the core's
bounded closed-generation memory evicts an old entry. Late store results may
reconcile knowledge but do not authorize output on a retired connection.

### MQTT over WebSocket

A listener with `protocol websockets` serves the clients that speak MQTT over
WebSocket (RFC 6455, and section 6 of MQTT 3.1.1 and MQTT 5), the browsers
among them, and no others: MQTT without WebSocket needs a listener of its own.

```text
listener 9001
protocol websockets
websockets_origin https://dashboard.example.com
```

A client opens it with an HTTP/1.1 request, for any path, that offers the
subprotocol `mqtt`. With `websockets_origin`, once for each origin, the request
must come from one of them, written as the browser sends it: scheme, host, and
port if it is not that of the scheme. That holds back the pages of other sites
in a browser and nothing else, since any other program sends the origin that it
likes: the access is still for the passwords and the access rules to decide.
A request that is refused has its answer and the connection ends:

| Answer | `connection_closed` | Cause |
| - | - | - |
| 400 | `ws_malformed_request`, `ws_not_requested` | Not an HTTP request, or one that asks for no WebSocket connection: a client of MQTT alone, a page opened in a browser |
| 400 | `ws_subprotocol` | The client does not offer `mqtt`, alone or among others: offer it, `mqttv3.1` is not enough |
| 403 | `ws_origin_not_allowed` | No origin, or one that no `websockets_origin` names |
| 405, 426, 505 | `ws_method`, `ws_version`, `ws_http_version` | Not `GET`; not version 13 of WebSocket; not HTTP/1 |
| 431 | `ws_request_too_long` | More bytes than `packet_buffer_size`, 4,096 by default: cookies, most often |

The packets then travel in binary frames, wherever the frames are cut. A frame
of text ends the connection (`ws_text_frame`), and so does a fault of the
frames (`ws_unmasked_frame`, `ws_invalid_length`, `ws_protocol_error`). No
extension is accepted, so nothing is compressed. The broker answers a Ping, but
it is no packet: the Keep Alive of a client asks for a PINGREQ. The limits and
the times are those of any other connection: the request, and the CONNECT behind
it, have `mqttiumd_connect_timeout` together and take the same room, and the
limits on the sizes count the packets without their frames.

`wss://` is the same listener with `certfile` and `keyfile`. The broker names no
application protocol in the TLS handshake (ALPN): the clients of WebSocket go on
with HTTP/1.1 then. A proxy in front of the broker must speak HTTP/1.1 to it, not
`h2`.

`crates/mqttiumd/tests/websocket_wire.rs` drives such listeners.

## Filters, ordering and initially QoS 0

SUBSCRIBE grants the requested QoS 0, 1 or 2 to an eligible filter, with
results in request order. A filter that begins with `$share/` and lacks its
ShareName or its filter, or whose ShareName has a wildcard, is a Protocol Error
in MQTT 5: DISCONNECT 0x82, and the connection is closed. MQTT 3.1.1 has no rule
for it: return code 0x80 for that filter, its neighbours served and the
connection kept. The durable SessionId/revision owns the subscription. Replacement
of the same session/filter, including 0→1 and 1→0, is atomic without duplicate
or remove/add gap. An unknown mutation retains its OperationId and authorizes
no positive SUBACK.

FIFO submissions and routing revision define the cut. Earlier admissions
precede a mutation. New admissions wait rather than use its stale projection. A
QoS 0 PUBLISH without RETAIN, of which the store is told nothing, waits only for
an open SUBSCRIBE or UNSUBSCRIBE of its own client or of one of its receivers,
never for a session that opens or ends. A known mutation installs the new
projection before SUBACK/UNSUBACK and subsequent admissions.
UNSUBSCRIBE prevents new matching work while preserving obligations already
admitted, including their original effective QoS.

A message that the store keeps for more than 1,024 receivers is one long commit,
and the store is given one such message at a time. The next ones wait, with the
later packets of their own client, and hold nobody else. A client that connects,
subscribes or publishes to fewer receivers waits for one of these commits at
most, however many such messages come. The Wills to that many receivers count
among them, and take their turn all together as one client does. Three waits may
be longer:

- A SUBSCRIBE or an UNSUBSCRIBE of more than 8 filters is given to the store in
  several requests, and each may wait for one of these commits.
- A client that connects again while its former connection has such messages
  waiting, or a Will to that many receivers, waits until they are stored. With
  many before them that may take longer than its CONNECT may wait
  (`mqttiumd_connect_timeout`), and it has to connect again.
- In the mode `volatile` the broker does nothing else during such a commit. The
  others then come first, for as long as it took at most. If what they sent
  takes longer to serve, some of them wait for several of these commits: the two
  then share the time of the broker, about half each.

ARC-025's non-retained initially QoS 0 path creates no publication Persist,
durable receipt, claim or AwaitPuback state. Initial session and subscription
writes are separate. PUBLISH has no MQTT identifier, requires DUP 0 and receives
no ACK. Content equality does not merge occurrences; a typed volatile identity
uses the source ConnectionKey and ingress order. The owner reuses the routing
projection, captures destination generations and shares immutable bytes.

Absent subscribers get no retained volatile work. A later connection or restart
cannot replay it. The owner records `qos0_dropped` with origin, target when
applicable, and one of `message_expired`,
`no_subscribers`, `destination_absent`, `capacity_exceeded`,
`packet_too_large`, `connection_closed`, `output_saturated`,
`access_revoked` or `write_failed`, and with the number of receivers that lose
the message. Each loses it on its own: one the memory or the queue has no room
for, or a closed, absent, slow/saturated or undersized one, while the others and
the controls progress. A local or ambiguous write
outcome never grants a new attempt on another connection.

A QoS 0 PUBLISH with RETAIN reaches the connected sessions by the same path. It
does not wait for its own command, which stores the value and one copy for each
absent session, but may wait for older messages of its topic, as said below. A
Will, whatever its QoS, reaches the connected sessions that get it at QoS 0 by
the same path, once its command is committed: a crash cannot send it twice. It
goes to the connection that a session had when the Will was given to the store:
a client that reconnects before the commit does not get it.

### The order of QoS 0 messages, and what may be lost

A session receives the messages sent to it at QoS 0 in the order the broker
received them from each client on each topic, whatever the QoS at which they were
published. A Will, or a message published at QoS 1 or 2 that is retained or that a
session kept without its connection receives too, is sent once the store has
committed it. Those that the same client publishes on the same topic after it,
at QoS 0, wait behind it: usually for one commit, for about 10 seconds and a
commit when an answer of the store is lost, and for as long as the store gives
no answer at all. What is published on another topic does not wait for them, nor
does what another client publishes, unless it is retained.

The retained messages of a topic, the retained Wills among them, have one order
more: they are sent at QoS 0 in the order the broker received them, whoever
published them. A connected session thus ends on the value that the store holds.
A retained message waits for the older ones of its topic that were published at
QoS 1 or 2, or are a Will, and that the store has not answered, and for those
that wait themselves: as long as above. Its own command does not wait, nor does
the PUBACK or the PUBREC of its publisher.

A client that subscribes at QoS 1 or 2 gets them in the same order while it keeps
up: it has had the messages stored for it, it acknowledges those it is sent, and
its connection takes them. One that is behind can get a message at QoS 0 before
one published earlier at QoS 1 or 2, or after a later one, on the same topic too.
So can any client when the store is near its limit or gave no answer. For a topic
that holds a state, publish at one QoS.

When the store holds QoS 0 messages for a session, published while it was absent
or copied for its SUBSCRIBE, the live ones wait in the queue of its connection
until those are sent. They are read in the order of all the stored messages, so
a session that is slow to acknowledge QoS 1 or 2 messages stored before them
waits longer. The queue keeps the newest 1,024 and drops the oldest, as above:
while many retained values are sent to a slow client, the first of the live
messages beyond that number are dropped and counted. The retained values never
are.

A live message that waits is judged again as it leaves if a reload replaced
the access rules meanwhile. By the rules then in force, a client that may not
read its topic does not receive it, and the drop is recorded with
`access_revoked`.

At QoS 0, a message may be lost, and in a few rare cases a client may miss a
retained value or read an older one after it:

- A message published at QoS 1 or 2 is a QoS 0 message for a client whose
  subscription is granted QoS 0. A connected client does not get it later if its
  connection ends before it is sent, or if it is dropped for want of room, in
  the queue of its connection or while it waits behind another one. A client
  counts as connected until the broker sees that its connection is lost: at once
  in most cases, and after one and a half times the Keep Alive at the latest, if
  the client set one. What is sent to it at QoS 0 before that is lost, also for
  a session that stays. A client that must lose nothing subscribes at QoS 1.
- Such a message is acknowledged to its publisher once it is committed, at once
  if nothing of it is stored, and is then in memory only for a connected client at
  QoS 0. If the broker stops or
  crashes before it is sent, the client does not get it after the restart, even
  if its session stays. At most 1,024 messages wait for a client that is slow to
  read, and one that takes nothing is closed after `mqttiumd_write_timeout`.
- A client that closes only its sending side gets no message at QoS 0 from then
  on, not even one that it published itself just before on a topic that it reads.
- A session that ends its connection before a message was sent on it does not
  receive it later, with RETAIN or not. It may miss a Will that was being
  committed then, even if it has come back meanwhile.
- A retained message is sent to the connected sessions before the store commits
  it. These clients have read a value that the broker does not hold yet, and a
  SUBSCRIBE may bring the value before it, if there was one: after a stop or a
  loss of power between the two, or while the store gives no answer. In the
  second case the message comes after that value, with RETAIN 1 if it is not
  empty, unless the session of its publisher has ended meanwhile, or its
  publisher has sent another message on the topic, even if the client lost that
  one for want of room. One at QoS 1 or 2, or a Will, counts once it is stored.
- The queue of a connection is full and drops a retained message. A SUBSCRIBE
  then brings its value before the older messages that still wait.
- A client that is subscribed sends its SUBSCRIBE again while QoS 0 messages
  still wait to be sent to it, just after it came back for instance. It gets the
  stored value first, with RETAIN 1, then the messages that waited, in their
  order: it reads the newest value, older ones, and the newest again. It ends on
  the stored value, unless a message for it was dropped for want of room.

### The topics of the broker (`$SYS`)

The broker publishes what it counts about itself under `$SYS/broker/`, with the
names and the forms of Mosquitto's topics, so that the tools that read those
read these. The setting is Mosquitto's `sys_interval`: the seconds between two
readings, 10 by default, 0 for no such topic.

| Topic, after `$SYS/broker/` | Value |
| - | - |
| `version` | `mqttiumd version` and the version |
| `uptime` | Time since the start: `<n> seconds` |
| `clients/total`, `clients/maximum` | The sessions, connected or not, and the most a reading found |
| `clients/connected`, `clients/active` | The sessions a client is connected to |
| `clients/disconnected`, `clients/inactive` | The others |
| `clients/expired` | The sessions that ended by their Session Expiry Interval |
| `subscriptions/count` | The subscriptions |
| `retained messages/count` | The topics with a retained message |
| `messages/stored`, `store/messages/count`, `store/messages/bytes` | The messages held, in the store and in memory for the sessions that end with their connection, each once however many receivers it has, and the bytes of their payloads. One in memory leaves the count once it is written to its last receiver, one that is stored once it is acknowledged |
| `messages/received`, `messages/sent` | The MQTT packets of every kind |
| `bytes/received`, `bytes/sent` | Their bytes, without those of TLS nor of the frames of WebSocket |
| `publish/messages/received`, `publish/messages/sent` | The PUBLISH packets |
| `publish/bytes/received`, `publish/bytes/sent` | The bytes of their payloads |
| `publish/messages/dropped` | The copies that found no room: beyond `max_queued_messages`, or at QoS 0 in the output of their receiver |
| `connections/socket/count` | The connections accepted at a listener |
| `load/<what>/1min`, `5min`, `15min` | How much a count grows in a minute, as an average over that time, with two decimals. `<what>`: `messages/received`, `messages/sent`, `publish/received`, `publish/sent`, `publish/dropped`, `bytes/received`, `bytes/sent`, `sockets` (the connections accepted), `connections` (the CONNECT packets) |

They are live messages at QoS 0, made from memory: nothing is stored. A new
subscription is given every value as it was last read, with RETAIN 1, if its
Retain Handling asks for retained messages. Each reading then sends the values
that changed. While no client subscribes to them, the broker does not wake up
to read them.

A subscription to `#` does not match them (MQTT-4.7.2-1), and no client may
publish on them. The access rules say who reads them, as for any topic; a rule
for `#` does not include them, one for `$SYS/#` does. Without an access file,
every client may read them.

With `log_dest topic`, the records of the event journal are published too, each
once, as the JSON line that the other destinations get, for the clients that
subscribe to them at that moment: on `$SYS/broker/log/E` those of a fault, on `W`
those of a refusal, a failure or a loss, on `N` those of the start and the stop,
on `I` the others. They tell what happens to the broker and to its clients.
Whatever `log_type` says, there is no record for each message there, nor the
`counters` record: one sent to a client that reads these topics would make
another. They name clients, users and addresses: where not every client may know
them, an access file must keep `$SYS/broker/log/#` for those who may. A broker
whose only destination is `topic` keeps its journal nowhere, and what happens
while nobody subscribes is lost.

Under load, records are lost for these topics rather than any client waiting. A
client that reads them too slowly loses the oldest of those that wait for it, as
with any message at QoS 0. When the broker has 4,096 of them still to publish,
the newer ones are lost, and an `events_dropped` record says how many once there
is room again. The other destinations have their own queues.

## Durable obligations delivered at QoS 0

QoS 1/2 admissions atomically include the obligations at QoS 1 and 2 of all
recipients whose session outlives its connection, and at QoS 0 those of the
recipients that are absent. A connected recipient at
QoS 0 gets the message from memory, once the admission is known. Publisher
PUBACK/PUBREC success depends on known admission, not recipient completion. In
this bounded profile an absent recipient's QoS 0 obligation may wait durably for
its next connection. This choice differs from initially QoS 0 traffic and is not
a general MQTT mandate.

The owner loads payload into bounded RAM, captures the current ConnectionKey,
and submits conditional, canonical, idempotent ConsumeDelivery. Only known
commit of obligation/reference removal permits one volatile EmitQos0 attempt
on that captured generation. RAM retains the bytes after durable release.
No outgoing Packet Identifier, QoS 1 claim/window or AwaitPuback is introduced.

| Interruption | Result for the same obligation |
| - | - |
| Before consumption commits | Work stays durably discoverable. |
| After consumption, before emission | Loss is allowed; recovery does not reconstruct an emission. |
| After PUBLISH was emitted | No resurrection or retransmission of the consumed obligation. |
| Consumption result lost | No emission while unknown; resolve/fence the original OperationId, then at most one attempt if the original process/connection still permits it. |

Close/takeover invalidates the old permission instead of moving it to a new
generation. Duplicate results, callbacks, wakeups and old pages do not create
a second permission. A historical consumption receipt is command-replay
evidence, not startup emission work. A lawful new incoming QoS 1 admission can
create another obligation with identical bytes; that is a different identity.
Consumption releases its resources once and collects payload after the final
reference, independently of command-result receipt retirement.

## Incoming and outgoing QoS 1/2 guarantees

A positive incoming PUBACK/PUBREC requires known atomic admission of the
message, if anything of it is stored: it is retained, a recipient's session
outlives its connection, or it is published at QoS 2 by such a session. Every
other message is acknowledged once it is in the memory of its receivers, and ends
with the broker, as their sessions do. Certain
refusal may use Quota Exceeded (0x97) or Implementation Specific Error (0x83).
MQTT 3.1.1 has no code for either: the connection is closed without a packet
(`capacity_exceeded`, or `failure_without_wire_ack` for the second). An
unknown outcome allows neither success nor certain rejection and keeps the
OperationId for resolution. Incoming QoS 1 has no durable AwaitPubrel marker,
no durable exchange charge and no ReleaseInbound; its admission/pending PUBACK
still holds a bounded volatile lease. Unreferenced publications are collected.

In MQTT 5 the PUBACK of a publication accepted without a matching
subscription carries 0x10 (No matching subscribers), retained or not; its
PUBREC is always 0x00, as the reference broker's is
([record 0049](decisions/0049-functional-compatibility.md)). The PUBACK and
PUBREC of a connection leave in the order in which the broker received
their PUBLISH packets: when the result of an earlier admission is unknown,
the acknowledgements of the later publications of that connection wait for
its resolution
([record 0050](decisions/0050-acknowledgements-in-order-of-reception.md)).

After PUBACK is sent another PUBLISH with the same identifier is a new
occurrence, even with DUP or equal bytes (MQTT-4.3.2-5). Lost PUBACK/restart can
therefore create another admission.

A client that comes back may have lost its state, and count its identifiers from
1 again. So a PUBLISH that has, on another connection, the identifier of an
exchange still open is a copy of its message in one case only: both are at QoS 2,
and the content is the same, or the broker has forgotten it by restarting. The
content is the topic, the payload, RETAIN and the properties without the expiry;
DUP is not looked at. Any other is a new message. If the open exchange is at
QoS 1, the new message is stored beside it, and only the new one is
acknowledged. If it is at QoS 2, the new message waits until that exchange has
ended, as with a PUBREL. Whoever was owed the first message still receives it. A
client that comes back while its QoS 1 messages are being stored, and sends them
again, therefore has them stored twice.

Before knowledge of admission, internal replay keeps its operation identity.
Retained ACK effects freeze ingress order; old receipts cannot finish a new
occurrence or release its credit. Completion also checks QoS/packet kind: PUBACK
for 1, PUBCOMP or negative PUBREC for 2.

Receive Maximum uses actual bounded terminal-ACK wire progress rather than
waiting for ordinary Written callbacks. Connection/effect/occurrence/QoS guards
remain. Submission alone returns no credit. A PUBLISH that finds none waits, as
long as it takes, while one comes back without the client: the credit of a
publication at QoS 1, or at QoS 2 once its PUBREL is received. When every credit
waits for a PUBREL, an MQTT 5 client is refused with DISCONNECT 0x93.

### The window of a client

The window has twenty places, as many as the messages that libmosquitto and
Paho for Python have under way by default. `max_inflight_messages`, 20 by
default, gives another number, 256 at most (0 is as many); it is also the
window of what an MQTT 3.1.1 client is sent, as in Mosquitto. Each place more
takes memory only for a client that uses it.

One PUBLISH more waits for a place, whatever the version of MQTT, as long as the
answers before it take to leave: a client that sends at QoS 1 more messages at
once than the window has places is slowed, never closed for it. The broker goes
on reading behind the PUBLISH that waits
([ADR 0060](decisions/0060-reading-behind-a-waiting-publication.md)): the
PUBREL of another exchange goes ahead and frees a place, an acknowledgement of a
message that the client was sent goes ahead too, and a PINGREQ. Every other packet
waits behind in order, up to 1,024 packets and the bytes of one largest packet;
then the reading stops. A client that publishes a lot goes on receiving meanwhile.

At QoS 2 a place comes free once the client has sent its PUBREL. When all of them
wait for one, the two versions differ. MQTT 5 announces the window, as the
Receive Maximum: one PUBLISH more is a violation, and the client is closed with
DISCONNECT 0x93. MQTT 3.1.1 announces none: the PUBLISH waits, and the PUBREL is
looked for behind it.
With twenty places, a 3.1.1 client can have 1,045 QoS 2 exchanges in flight, as long as the messages
that wait have no more than 1,115,136 bytes together. Beyond that, once only its
own PUBRELs could free a place, its connection is closed
(`receive_lookahead_capacity`), and its session kept.

Some libraries have more than twenty messages under way by default in MQTT
3.1.1: rumqttc 100, MQTT.js, Paho Go and the asynchronous client of Paho C as
many as there are identifiers. A burst of large messages at QoS 2 from one of
them is closed so, and the first messages come again while the rest is late, or
never arrives with a clean session: write `max_inflight_messages 100` for
rumqttc, and give the others a limit of their own, or let the application wait
for the end of its first messages.

Paho for Python keeps to its twenty while it is connected, but not at a new
connection: it sends at once all the messages at QoS 1 and 2 that it holds, those
published while it was offline included, whatever the Receive Maximum. In MQTT
3.1.1, and at QoS 1 in MQTT 5, they wait as above. In MQTT 5, more than twenty at
QoS 2 are a violation: the client is closed with 0x93, and again at each new
connection. Let the application publish once it is connected.

A client of MQTT 3.1.1 that sends at QoS 2 more than the numbers above before it
reads can turn in a circle: it is closed, comes back, sends the same messages
again and is closed again. The journal then has the same client at each
reconnection, twice a second with Paho, with the code
`receive_lookahead_capacity`. Two settings help, either of them:

- on the broker, `max_inflight_messages 256`: 256 messages of any size, or 1,281
  small ones, then pass at once. A session can hold thirteen times the memory for
  its open exchanges;
- in the client, a bound on the messages that it keeps:
  `max_queued_messages_set(1000)` in Paho for Python.

At QoS 1 no number of messages closes the connection.

The window is also the bound of a session
([ADR 0061](decisions/0061-session-exchange-bound.md)): a session holds at
most as many inbound QoS 2 exchanges, twenty by default, across its connections. A session that
owes as many PUBREL and publishes a new QoS 2 message is not acknowledged
and its connection is closed with `capacity_exceeded`; an MQTT 5 client is
sent DISCONNECT 0x97 first. Sending the owed PUBREL again, as a client
must when it reconnects, makes room. An exchange that awaits its PUBREL holds an entry and
none of the 64 MiB of payload lent to the publications being admitted.

The outgoing side has the per-session queue bound of Mosquitto.
`max_queued_messages` (default 1,000; 0: no bound) is an admission
threshold, not a hard maximum: a new QoS 1/2 message skips a session that
holds `max_queued_messages` plus twice its outgoing window QoS 1/2
messages or more (`max_queued_messages` alone while it has no connection;
every unfinished QoS 1/2 delivery of the session counts, in flight
included); the publication goes on for its other receivers, and a
`session_queue_dropped` record is written. Its publisher reads a success even
if no receiver was left, and nothing tells it: the journal does. That answer may
come late, while the broker waits for room; no client should count on having it
at once. A SUBSCRIBE's retained replay is never truncated and may take a session past
the threshold, a disconnection lowers it without removing what is already
queued, and such a session takes no new message until it is below. The
bound is read at start: a change applies at a restart, not at a reload.

A connected reader can meet this bound too, in a burst of more than 1,000 messages
that come faster than it takes them: a publisher that sends without a pause has
twenty messages stored at once (`max_inflight_messages`), where a window of eight
held it to the pace of the reader. The record names the session, the number of
messages left out and the bound. Raise `max_queued_messages` for such readers, or
write 0 and let `mqttiumd_max_stored_messages` alone bound them.

What follows is for stored messages. Those of a session that ends with its
connection have their identifiers and acknowledgements in that connection, and
end with it.

Outgoing QoS 1 progresses Queued → ClaimPending → AwaitPuback → FinishPending
→ Terminal. Known ClaimDelivery commit associates DeliveryId, target/revision,
PI and claim operation before PUBLISH eligibility. Claim identity also guards
the slot generation. Fresh known claims emit DUP 0; recovered claims retain PI
and identity and conservatively use DUP 1. Intent, local write and peer ACK
are distinct, and no live-connection retransmission timer is added.

A valid recipient PUBACK, including a negative reason, starts conditional
idempotent FinishDelivery. Only known finish commit frees its window/slot and
reference, collecting the final payload. Unknown outcomes retain their operation.
Peer packet limits apply before output. A QoS 1 or 2 delivery whose PUBLISH
would exceed the client's Maximum Packet Size is not sent and is discarded as
a completed delivery (MQTT-3.1.2-25, record 0025 as amended): its guarded
FinishDelivery ends the claim and the obligation, the connection stays open
and later deliveries are sent. The owner records `delivery_discarded` with the
finish operation, the delivery, its target and the reason `packet_too_large`
(a counter at the ops event level). The message is lost for that subscriber;
a claim not yet discarded is sent on a reconnection that accepts it. A full
outgoing window leaves ACK, PING, closure and results runnable. Each
destination owns its window.

Incoming and outgoing PI spaces are independent. The client's active PUBLISH,
SUBSCRIBE and UNSUBSCRIBE share its sender space; active collisions are errors.
Server PIs are recyclable resources: all live claims reserve their number,
including unknown Claim/Finish outcomes and recovered claims before payload
loading. Known durable Finish application makes the number available to a new
claim. A reconnect restores outstanding claims with their original PIs and
fences old generation callbacks/observations. Causal identities never wrap.

## Recovery, discovery and formats

Recovery restores sessions, granted subscriptions, obligations and claim
metadata before readiness. Typed work pages load at most eight items in durable
DeliveryId order for this one-owner FIFO product. Useful pages, results,
readiness and available credits rearm a bounded deduplicated fair continuation;
ready backlog does not wait for a 100 ms tick per message. Empty or blocked
work is not rearmed unconditionally, and work notifications are not lost: a
session whose notification finds the ordinary lane full is kept until there
is room. No periodic scan looks for work.

The coordinator does not wake periodically: it waits
for a signal of a producer (a transport, the writer, a reactor timer) or for
the earliest deadline it owes (connection deadlines, session expiries, the
clock checkpoint, throttled receipt maintenance, the Will
inventory read and the message-expiry sweep while one is owed, the counters
summary). The only bounded re-check is the boot-time timer's fallback
(`session_timer_fallback`).

Correlations/stamps reject stale pages after finish, consumption or takeover.
The start checks every stored row, and each page of work the rows that it
gives, so an invalid obligation cannot appear as absent work: it is refused
when its page is read. Artificial SQL changes after readiness
are corruption controls, not supported product operations; typed failures stop
the runtime safely. Payload reads obey separate byte budgets.

Canonical format 1 adds kind 6 ConsumeDelivery, kind 7 UpdateSubscriptions and
kind 8 SessionLifecycle.
The latter encodes granted QoS in its decision. Existing kinds 1–5 preserve
their bytes and meanings; kind 3 remains implicit QoS 1 rather than silently
being reinterpreted. [ADR 0026](decisions/0026-qos0-volatile-and-consumed.md)
specifies the layouts and separate volatile/consumed cycles.

The SQLite schema, 28, and 29 for the pinned-certificate listener,
stores among the rest compact receipt guards, retention/attachment, durable
detachment/deadline and one temporal anchor. A file of any other schema
version, older or newer, is refused with a typed schema-version error before
write-affecting pragmas. There is no implicit migration, checkpoint, reset or
empty replacement; older-format files remain historical inputs until a
separate migration is supplied. Invalid/over-budget current files also refuse
readiness without resetting partial recovery.

What the store writes stays in the directory of its database, its temporary
files included.

Publication metadata is collected after its final marker/obligation reference;
a zero-target admission does not archive payload. Live command-result retirement
removes the cumulative receipt ceiling described below. Outgoing QoS 1 numbers
are recycled after known durable Finish application; session capacity, active
claims, checked causal identities and storage budgets remain finite.

### Signals

SIGINT and SIGTERM [stop the broker](#stopping-the-broker). Four others ask
something of it while it serves, as they do of Mosquitto:

| Signal | What the broker does |
| - | - |
| SIGHUP | Opens the path of its journal file again if the file was moved, as `logrotate` does. Reads its configuration file again, and the [certificate and key](migration-from-mosquitto.md#certificates-read-again) of each TLS listener |
| SIGUSR1 | Writes what its store has not written yet. In `volatile` mode with snapshots, an image, whatever the interval: `volatile_snapshot_saved`, with `forced` true, says that the file is whole and holds everything acknowledged before the signal. Otherwise nothing waits, and `save_without_effect` says why in `cause`: `each_change_is_on_disk` (`durable` and `log`), `store_in_memory_only` (no file to write), `snapshot_is_current` (nothing changed since the last image) |
| SIGUSR2 | Nothing but the record `signal_not_served`. Mosquitto prints its subscriptions and retained topics for its developers |
| SIGRTMIN (Linux) | Opens the journal's file again if it was moved, and nothing else |

After SIGUSR1 the file of `volatile` mode may be copied, since each image
replaces the last one whole. The files of `durable` and `log` modes are
written all the time: copy them while the broker is stopped, all of them. They
are the database `<db>` with its `-wal` and `-shm` files (`durable`), the log
`<db>.mlog`, with `<db>.mlog.next` while a checkpoint is written, and
`<db>.mqttiumd-tmp`. A clean stop leaves everything in `<db>`.

### Stopping the broker

SIGINT and SIGTERM close sockets and drain accepted writer work before releasing
the writer. At the stop, before the first connection is closed, every taken CONNECT not yet
answered, past its budget or not, is closed `shutdown` with the stop's own
facts, unless a packet the transport decoded behind it decides the close (a
DISCONNECT keeps its Session Expiry Interval and its Will decision): the stop
offers it nothing (no busy answer, no `connect_busy`, no CONNACK from what a
close reads), and a committed open is reconciled as at any close.
The stop's closes cancel what is still queued on a connection, a busy or
refusal CONNACK queued before the stop included.

A program that embeds the broker must block the signals itself for SIGHUP to
mean "reload" rather than "stop", and for the three others to reach the
broker: it calls `mqttiumd::signals::block()` in its main thread before it
starts any other thread and before the run, as the executable does, so that
every thread inherits the mask and the broker's one waiting thread takes them.
A run never changes the signal mask of a thread it did not start: when the
calling thread has not blocked SIGINT, SIGTERM and SIGHUP, the run installs a
process-wide handler for these three instead, and any of them, SIGHUP
included, stops the run cleanly. The others are then the program's own. On
Linux `block()` keeps every real-time signal for the broker, which answers
SIGRTMIN alone.

The stop lasts as long as it advances. The listeners end first. Then its
phases follow one another: the clients (their connections closed, the ends of
their sessions and the commands already accepted committed), the transports,
and the store with its last image (`log` and `volatile`
modes); the journal has a `shutdown_step` for each one complete. A phase
is given up once it has completed no step for `mqttiumd_stop_timeout`
(60 s by default, settable from 5 to 600 s); one that waits for a store
already found stuck is given one second, unless the store completes something
again. A step is something that
cannot happen twice in one stop, so the stop always ends: a store that
refuses every write completes none. Every five seconds, and at once when
SIGINT or SIGTERM is received again, the journal says where the stop is:
`shutdown_progress`, with the `phase`, what is `left`, the `steps` completed
and the time `since_last_step_ms`. A signal received again shortens nothing.

The stop commits only what the next start could not find out by itself. A
session whose expiry is zero is left as it is: the next start erases it, with
its subscriptions and its queue, before the broker serves. A Will is left too:
the next start publishes it, as soon as it serves, and the stop publishes
none. What is committed is the instant from which a finite Session Expiry
Interval is counted, the interval a DISCONNECT changed, and the Will a normal
DISCONNECT discarded. So is the end of a session whose interval had passed.

A phase given up is reported by `shutdown_incomplete`, whose `code` names it
(`pending_or_unknown` for the clients, `socket_deadline`,
`boot_timer_deadline`, `writer_deadline`); the next ones
follow all the same, no `stopped` record is written and the exit status is 2.
Nor is one written when the broker stops because it failed while it served: it
then commits no end at all.
Accepted commands are not called certainly rejected: their outcome is unknown.
The next start finds the store as after a loss of the process: it erases the
sessions of zero expiry, counts a finite interval from that start, and
publishes the Will of each client whose end was not committed.

Under systemd, the broker says when it is ready, when it stops, and that it
still advances, so the two timeouts of the unit only bound a broker that says
nothing. [`service/mqttiumd.service`](../service/mqttiumd.service) is a whole
unit, with the restrictions that the broker bears: no privilege, no capability,
and a system that it can only read, but for its own folders. A reload sends
SIGHUP, then checks the configuration (`mqttiumd check-config`), so `systemctl
reload` fails on a mistake, and the system's journal says which. What has no
mistake is taken all the same: a user who was removed is out though a
certificate is not ready yet, and a new certificate is served though the
configuration is refused. A broker that ends on a fault is started again after
2 s, for as long as it takes, unless its configuration is wrong (exit status
78). The unit starts the broker as its own account, and the drop of privileges
(`user`) then has nothing to do. For a port under 1024 it needs the capability
that the unit names. In a unit of a user's own session (`systemctl --user`),
leave out `ProtectHome`: it hides the socket on which the broker says that it is
ready.

The other files of [`service/`](../service/) are the account
(`sysusers.conf`), the configuration that a new installation starts with
(`mqttiumd.conf`), and what to add to the unit to keep the configuration and
the folders of Mosquitto (`mosquitto-paths.conf`).

The broker also answers a watchdog (`WatchdogSec`), which our unit does not ask
for and Mosquitto's does: its main loop says that it is alive twice in that
time, and at each step of the image that it writes itself (`volatile` mode), so that a long one is not taken for a broker that
hangs. With `mqttiumd_event_level audit`, a loop that waits for a slow disk to
take a line of the journal says nothing meanwhile: 3 minutes, as in
Mosquitto's unit, leave room for that, and a few seconds do not.

systemd waits 90 s for a start and for a stop unless `TimeoutStartSec` and
`TimeoutStopSec` say more. Keep both above `mqttiumd_startup_timeout` and
`mqttiumd_stop_timeout`. A container runtime hears nothing of this and kills
the broker a fixed time after its signal, 10 s for Docker and 30 s for
Kubernetes: raise it (`--stop-timeout`, `terminationGracePeriodSeconds`) above
the time a stop takes with your clients and your store. In `volatile` mode that
time must cover one whole image of the store. In `durable` and `log` modes it must cover two
checkpoints: the one under way at the signal is finished, and another follows
if anything was committed since. A checkpoint writes what changed since the
last one or, in `log` mode, a whole image where that is less or where another program is
reading the database. A program that opens the database during a checkpoint
finds it locked until the end: give it a `busy_timeout`. While the broker runs,
such a program reads the state of the last checkpoint: what follows is in the
log alone. The journal of a stop
shows how long it took: from the `shutdown_step` before the image's record
(`log_checkpoint_saved` or `volatile_snapshot_saved`, with `forced` true) to
that record. A broker killed before its end is found in `durable` and `log` modes as after any loss of the
process; in `volatile` mode everything since the last whole snapshot is lost. A
periodic snapshot under way at the signal is given up and none starts after it,
since the last one holds all of it: a broker killed during the last one goes
back to the snapshot before both.

**Changing the storage mode.** A start in another mode finds what a start in
the same mode would find, after a clean stop and after a kill. The `durable` and `log` modes have the same files. After a kill in one
of them, a start in `volatile` mode with snapshots
first writes into the database what the log holds: it takes that time once, and
the memory that `log` mode takes for this store. The
journal then has `log_checkpoint_saved` with `forced` true. A stop asked for
meanwhile waits for that. What a killed run left in a log that these modes
refuse, damaged or of another store, refuses the start in `volatile` mode too, and
the log is kept. A start in `volatile` mode while a broker in another mode is still
ending may be refused with `store_log_not_in_image`: start again. `volatile`
mode without snapshots reads no store.

`mqttiumd policy plan` and `apply` do not write it. They refuse a
store that a killed `durable` or `log` mode left, with `store_log_not_in_image`: start the
broker on it once and stop it, then run them again.

## Live receipt retirement

[ADR 0027](decisions/0027-live-receipt-retirement.md) separates result
consumption from completion of the responsibility a command created. Only an
applied, correlated terminal store result whose consequences are retained by
the pure owner can close its sequence position. Unknown outcomes, disconnection,
timeouts and history eviction cannot. An offline obligation, an active claim
or an incoming QoS 2 marker can outlast the full admission/claim receipt.

Each origin has at most 4,096 issued but not durably confirmed positions. New
business stops at span 3,584, leaving 512 positions for inbound, outgoing and
session-termination continuations. Of the 3,584, 64 are for session opens
alone and 512 for the other new work alone: neither the other kind nor the
continuations take what a kind has not taken of its own, so a client connects,
publishes and subscribes while deliveries and other clients fill the rest. The
receipts not yet collected are counted in bytes too, each kind apart: a session
open waits for the next collection once those of the opens hold 8 MiB, the other
new work once its own do, and the publication of a Will once those of the
continuations hold 4 MiB. The other continuations are short and wait for no
bytes, so a collection is always possible. Ordinary
business cannot spend the final 512 of the 65,536 physical receipt
slots. Resolution uses its original operation identity. Maintenance itself
creates neither an OperationId nor another receipt. Its reserved paths can
progress when ordinary result/input queues or network output are blocked.

The owner closes only a contiguous consumed prefix, with the PublicationSeq
and PayloadSeq issuance boundaries at that exact position. Each pass advances at most 512 new
positions and collects at most 512 physical receipt or fence rows. Prefix
validation allows 32 MiB of fields per read and 2 MiB per field: it reads the
receipts of the present run only, which the bytes above keep under 32 MiB. The
separate ordinary work and recovery page budget allows 10 MiB per read
and 2 MiB per field. The startup `receipt_policy` event reports the
collection row, byte and field limits. A known absolute closure
returns issuance capacity once; repeated/lost replies never grant credits twice.
The usual trigger is 512 consumed results, as many as one pass collects: a
pass has a commit of its own, which the commands behind it wait for. A kind of
command without room for one more triggers it sooner. Hole-blocked or empty
producers do not spin. A deferred fenced Release can consume its terminal result
at a full window and prepare its new attempt only after collection makes room.

SQLite atomically installs all three monotone guards, deletes bounded receipt/
fence rows and updates actual receipt accounting. Old OperationIds return
RetiredOutcomeUnavailable, including with different recipe bytes: their detail
may be unavailable, but they cannot execute again. Retained nonretired receipts
still compare canonical bytes. New operations cannot reuse old publication or
payload identities after the business rows and original receipt have vanished.
Live business rows keep their own identities/guards and are not deleted by GC.

There are at most 64 compact origin rows. On startup, after complete validated
recovery, 32 retained origins, 4096 receipts, or receipts of more than 7.8 MiB
in all, trigger bounded sweeping of closed epochs before readiness and before the
first command. A start that finds less sweeps nothing and writes nothing. This does not rotate an active owner's epoch. Initial
opt-in compatibility uses the existing snapshot read budget; normal product
origins register empty before accepting business. Legacy epoch-zero fixtures
remain outside this live-origin protocol. No incompatible database is reset.

The optional product event log retains at most a 16 MiB active segment and one
16 MiB `.previous` segment (`mqttiumd_events_max_bytes` sets the size of
each), with continuous sequence numbers and explicit
rotation. The sequence number `seq` is the order of the records. Unless
`log_timestamp false`, each record also carries `time`, the wall clock read
once for it, under the lock that gives it its sequence number (a rotation
marker reads none: it carries the time of the record that caused it):
RFC 3339, UTC, microseconds,
at a fixed width (`2026-12-19T21:57:45.161840Z`). Ordered by `seq` and by
`time`, the records agree as long as the wall clock does not step back;
`time` is what the clock read, and it can step, so order and gaps are read
from `seq`. A clock set before 1970 is written as the epoch. Every record
is offered to every destination as the same line, the marker included (at
`audit`, a marker once the file has it), and a destination keeps it unless
it loses its own copy:
standard output, standard error and syslog queue at most 4,096 lines each,
and a line that finds the queue full or fails to be written is dropped and
counted; while the run serves, the count is announced (`events_dropped`)
on a best-effort basis once the destination accepts lines again, at most
once a second, and the announcement can itself be dropped; at the stop,
before `stopped`, the broker attempts once the announcement of each
destination's outstanding count. Drops after that count was taken (the
announcement itself, on a full destination, or a write that fails later)
are counted and not necessarily announced. A gap in `seq` alone does not
show that a destination lost a record. At `audit`, a change of segment that
fails consumes the marker's number, which no destination receives, nor the
record that caused it; at the other levels, a `stopped` that the file refused
is given again under a later number. With a journal file, each
destination receives the records in `seq` order; without one, two
records written at once can reach two destinations in different orders,
and each destination is put in order by `seq` once collected. The
product-event schema names `time` without a new `schema_version`: every
record valid under the preceding schema remains valid under it, but a
reader holding an earlier copy refuses a record that carries `time`, so
upgrade validating readers first. For identical fields, `pid` and `seq`,
`log_timestamp false` keeps the earlier line encoding; turning `time` off
removes only this incompatibility. A receiver requiring a complete long-run history must drain it during
the run; bounded retention is not a permanent archive. Actual writer SQLite
settings and receipt policy are emitted before readiness. WAL measurements in
the receipt reception use the normal build and its normal autocheckpoint.

The journal's file can refuse a line: a full disk or quota (`ENOSPC`,
`EDQUOT`), a medium that fails (`EIO`), a change of segment that finds no
descriptor (`EMFILE`). It can also neither take a line nor refuse it for a
while: a disk that stalls. What follows depends on the event level.

- At `ops` the run goes on. A thread of the broker adds its record to a
  queue and never waits for the file: the journal's own thread writes the
  records, in the order of `seq`, as soon as the file takes them. The same
  holds with `log_type debug` or `all`, which write every record.

  When the file refuses lines, its thread keeps them, cuts off a line that
  the refusal left unfinished, and tries again once a second, with room asked
  for first; a change of segment that failed is finished in the same way. The
  other destinations are warned at once, and once for the whole suspension:
  an `events_dropped` record of `sink: file` and `state: suspended`, with the
  `cause` and the `step` that failed (`append` or `rotation`). Without another
  destination the warning is written on standard error. A file removed,
  replaced or shortened in the meantime, to make room for instance, is left,
  and a new one opened at the path.

  The queue holds 1 MiB of records (`mqttiumd_events_queue_bytes`), of which
  one of a connection takes about 300 bytes. A record that finds it full keeps
  its sequence number and reaches the other destinations; the file lacks it,
  and every later one until the queue is at most half full. If the file had
  refused nothing, the warning is given then, with `cause: queue_full`.

  Once the file takes its lines again, an `events_dropped` of `state: resumed`
  says how many are missing: `dropped`, from the number `since_seq` on, the
  suspension having begun `since_ms` milliseconds earlier. `seq` keeps the
  hole, of exactly that size, right before this record; `dropped` is `0` when
  the queue had room for them all. The `counters` record that follows a loss,
  or more than one when the kinds are many, counts the missing lines by kind,
  each as `<kind>_lost`.

  At the stop, and when a start is refused, the file has one second to take
  what waits, a file that refuses being tried once more. The run ends well,
  and `stopped` says in `events_lost` how many lines the file lacked in all,
  if any; when the file does not take that record, it goes to the other
  destinations, or to standard error. A write that hangs until the end may
  still reach the file after it: its lines are counted apart, in
  `events_unconfirmed`, and the file stays locked meanwhile, so that a run that
  the same process starts on it is refused. A broker that is killed, or that
  crashes, loses the records that were still in the queue.
- At `audit` every record is owed: the thread whose record it is writes it
  before it goes on. A medium that neither takes nor refuses a line holds that
  thread until it does. A file that refuses a line is written no more: what it
  holds is no longer known, so no sequence number can be written to it twice.
  The other destinations keep receiving the records, each write of a record
  is reported as failed, and the run ends as for any lost record, without a
  clean stop and with `events_unavailable`, unless an earlier refusal is
  already the run's result: a `stopped` the file failed to take reaches no
  destination, and the destinations still accepting lines receive the refusal
  (`startup_or_runtime_refused`) instead; the file itself receives neither.

  Only `mqttiumd_event_level audit` and `--event-level audit` ask for it;
  `log_type` never does.

At every level a journal file that cannot be opened refuses the start.

A program that rotates logs, such as `logrotate`, moves the file, then sends
SIGHUP or SIGRTMIN. If the path no longer leads to the file in use, the broker
leaves that file, whose last line is whole, and opens the path again, and the
sequence goes on. It does so within moments of the signal, and what it writes
in between is still in the moved file: compress that one at the next rotation
(`delaycompress`). An empty file which the program put at the path is used as
it is, with its owner and its mode; any other becomes the `.previous` segment,
as at a start, unless another run writes it. When the path cannot be opened,
the file in use stays in use, and a `log_reopen_failed` record gives the
`cause`; the next signal tries again. Without a signal the broker writes to the
moved file until its next change of segment, which opens a new one at the path.

SIGRTMIN is the one to send, since it asks nothing else of the broker. In the
file of `logrotate`:

```
postrotate
    systemctl kill --kill-whom=main --signal=SIGRTMIN mqttiumd
endscript
```

`systemctl reload` sends nothing while the configuration has a mistake: our
unit checks it first. The file that comes with Mosquitto
(`/etc/logrotate.d/mosquitto`) speaks to Mosquitto's service alone: change its
`postrotate` as above for a broker that writes to
`/var/log/mosquitto/mosquitto.log`.

A record's line is at most 2,048 bytes, 2,085 with `time`. A text that
comes from outside the broker (a ClientID, a path, the error of a
configuration line) can be longer, and longer still once escaped in JSON:
the record is then written shortened, never refused. Each of its texts longer
than 256 characters is cut to its first 256, and `details.shortened` names
the members that were cut, separated by commas
(`"details":{"dropped":3,"shortened":"client_id",...}`); `*` stands for all of
them, where only the record's own members are left. A topic, and the client and
the user that a CONNECT names, are cut to that length and named in the same way
in every record. A record without
`shortened` carries every text whole: a reader that matches a ClientID or a
path looks for the member before it compares. A `counters` summary too long
for one line is written as several records, each count in one of them.

In the `durable` and `log` storage modes five events report the state of the store's
files, each at the `ops` level and once per occurrence
([record 0075](decisions/0075-log-checkpoint-rotation-off-the-acknowledgement-path.md)):

| Event | Details | Meaning and recovery |
| - | - | - |
| `log_store_stalled` | `cause: checkpoint_rename_undetermined`, `recovery: reopen` | a rename's effect could not be told: nothing more is written (writes answered unknown) until the broker is restarted, which reads which checkpoint holds |
| `log_checkpoint_stalled` | `cause: image_write_pending`, `recovery: automatic` | the log reached twice the checkpoint size while the checkpoint was still being written: writes are refused at once (operations stay undecided, are resolved later, and are refused or issued again) until it is written, then the store writes again by itself. At the default size this needs 32 MiB of log in `durable` mode, 256 MiB in `log` mode, during one checkpoint (an overloaded or hung medium); a small configured checkpoint size makes it ordinary |
| `log_checkpoint_failed` | `cause: <read error>`, `forced: false`, and `refusing_since_ms` while writes are refused | an attempt of the automatic checkpoint failed (no space, an error of the medium in `<db>.mqttiumd-tmp`; a promotion or directory sync that failed; a checkpoint that could not begin, after which the log keeps growing and the next attempt waits for one more checkpoint size of it; or, with `cause: InvalidData`, a state that no start would accept, by a defect of the broker or because a message was altered in its memory since it was stored: every attempt fails, the files keep every acknowledged write, and a restart reads them again): reported once at the failure, without `refusing_since_ms`. After a failed image, if the second segment then reaches its cap, writes are refused there: reported again at that moment with `refusing_since_ms: 0`, then every 30 s with the milliseconds since; attempts go on once a second and the broker keeps serving, its own maintenance writes waiting. A failed promotion or directory sync is not waited for at the cap (see below). Free the space or repair the medium: the end of every run so reported is reported by `log_checkpoint_saved` |
| `log_checkpoint_saved` | `forced: false` | the automatic checkpoint completed after a run of failures (with `forced: true`, the checkpoint of a clean stop, or that of a start in `volatile` mode after a kill in another one) |
| `log_store_leftovers` | `images: <count>`, `cleanup: operator` | at start, files `<db>.snapshot.<pid>.<seq>.tmp` beside the database look like checkpoint images an earlier binary left after a crash. They are kept, as is any `-journal` beside them, since a backup can look the same: remove them yourself once you know they are not yours |

The checkpoint of a clean stop that fails is reported as
`log_checkpoint_failed` with its `cause` and `forced: true`, and the stop
reports the failure.

A store in these modes keeps its temporary files in a directory beside the
database, `<db>.mqttiumd-tmp`, mode `0o700`, marked by a file `owner`. Two
refusals at start concern it, and the broker does not start until the
operator acts:

- `log_temporary_directory_not_owned`: something else is at that name (a
  file, a link, a directory of another user or writable by others). Move
  it away if it is not needed.
- `log_temporary_directory_unmarked`: a directory of the broker's user
  without the whole `owner` record (written by an earlier build, or left
  by someone else). The broker writes nothing into it; check what it holds
  and remove it, and the next start creates a new one.

A first start interrupted while that directory is built leaves
`<db>.mqttiumd-tmp.<pid>.<seq>.new` beside the database. No start uses or
removes it, and none needs it; remove it at leisure.

The broker's own maintenance writes are sent again when the store refuses
them for a cause that can pass by itself, and only then: the pages of the
purge of a policy reload (the queued messages the new access rules revoke)
every 50 ms, the message-expiry pages and the session-clock checkpoint
every 100 ms, until the store accepts them. Those causes are:

- the second segment at its cap while the
  checkpoint is still being written, or is retried after a failure
  (which has its own records, above);
- a full disk, when the part of the record already
  written was cut off the log again.

Anything else stops the broker with its error: a read or a write the
medium fails otherwise, a file that became read-only, stored rows that do
not decode, a commit whose outcome is not known, a record that could not be cut off
again, a promotion that failed, a directory sync owed or a stall.

While the purge of a reload waits, the new rules stay in force. No stored
message they revoke starts to be sent, and no live one, with two exceptions:
what a subscriber was already being sent when they came into force finishes,
and so does a QoS 1 or 2 message that had its Packet Identifier by then. The
broker gives one to as many messages as the Receive Maximum of the subscriber
allows, and to as many more, 8 at least and 256 at most: these are ready when a
PUBACK or a PUBCOMP comes. A CONNECT
the reload holds stays held up to its deadline. `policy_reload_deferred` is
recorded once per stall, not at each attempt, and `policy_reload_completed`
once the purge has ended by itself. A clock checkpoint deferred long enough
is reported late (`session_clock_degraded`), as any late one. A
message-expiry page that waits leaves no record of its own.

A broker restarted while its second segment is at its cap and the checkpoint
still cannot be written (the file system of `<db>` full)
does not start: the open's recovery must write that checkpoint first. The
error names `<db>.mqttiumd-tmp`, on the same file system; both segments are kept, and the next start
after space is freed recovers every acknowledged write.

### A damaged store

A start that is refused with `"code":"durable_read"`, `"cause":"InvalidData"`
and `"phase":"Open"` has a file that is damaged. So has a `durable` broker that
stops with the same code and cause and another phase, as `Work`: it met the
damage while it was serving. After its refusal it prints the file, what the
check of the file found (`found` in the record) and what to do, with what each
way costs. **Do not delete the store:** messages that were acknowledged may be
nowhere else.

With `"cause":"Io"` the disk returned an error while the broker read or wrote
the store. The files may be whole: do not replace them before you have looked at
the disk, its free space, its cable and the system log. The steps below are for
a file that is damaged.

Where the database is damaged:

1. Stop the service, so that it is not started again and again. A broker that
   stopped while it was serving may start again and stop at the same place: the
   check at the start reads the structure of every page, and does not compare
   an index with its table. The content of each message is compared with its
   CRC-32C each time it is read from the file, and one that differs is sent to
   nobody. A `log` broker reads them all at its start; a `durable` one reads
   each when it sends it, so that its start does not say that all are whole. A
   topic, a property, a session or a subscription has no such check: one that is
   altered while the structure of its page stays valid is not detected.
2. Move the database and every file whose name begins with that of the database
   to another place, and keep them. None of them may stay beside a backup: the
   old `-wal` would be read into it. Look at the disk too, before it holds the
   store again: the damage may come from it.
3. Put a backup in their place, made while the broker was stopped. What was
   stored since is lost, and what was delivered since may be delivered again.
4. Without a backup, start with an empty store (`--db`: `--existing-db` refuses
   one that is missing). The retained messages, the messages not yet delivered
   and the sessions are lost. The clients must subscribe again, and one that
   counts on its session does so only if it looks at Session Present in the
   CONNACK.

In the `durable` and `log` modes the damage may be in the log alone, `<db>.mlog` and `<db>.mlog.next`.
The refused start changed neither.

1. Stop the broker, copy every file whose name begins with that of the
   database, and keep the copy. Compare the size of each file with its
   copy: a log that is cut short can open without an error, and what was
   acknowledged in the missing part is lost.
2. Start this version. Those before it also refused some logs whose last
   record a power cut had cut short, though nothing acknowledged was lost.
   This version opens them.
3. If it refuses too, restore a backup. Without one, the last resort is to
   remove `<db>.mlog` and `<db>.mlog.next`, once they are copied. If the
   database itself is whole, the broker starts from its last checkpoint. What
   was acknowledged since is lost. If the database is damaged, only an empty
   store is left, at the price given above.

## Recyclable outgoing QoS 1 identifiers

[ADR 0028](decisions/0028-outgoing-packet-identifier-reuse.md) removes
the cumulative 65535-delivery connection limit. The owner selects the smallest
free PI in 1..65535 for the target session. Selection consults all live claims,
including pending/unknown Claim, pending/unknown Finish and recovered metadata
before payload loading. The common path checks up to eight 64-bit words
covering identifiers 1 through 512. When the cached bitmap has collisions,
the owner rebuilds it from live claims. If the low range is full, the
owner builds a set of distinct occupied identifiers from the session and
tests candidates from 513 through the smaller of 65,535 and the number
of occupied identifiers plus one: at most 65,023 individual set lookups. The
`ready` field `outgoing_packet_identifier_probe_limit` reports that candidate
ceiling. `outgoing_packet_identifier_fallback_probes` reports the maximum
number of individual set lookups. The broker stores no per-historical-message
allocation table. QoS 0 does not reserve, release or await an acknowledgement for a PI.

A known Finish commit must be applied by the owner before its PI can be
reused. A writer submission, timeout, PUBACK alone, local Written callback or
physical receipt deletion is insufficient. The next occupant has another
DeliveryId/claim OperationId/frame EffectId and its initial PUBLISH has DUP 0.
An interrupted live claim instead recovers with its original PI/claim and
conservative DUP 1. There is no periodic in-session retransmission. Valid
negative PUBACK reasons keep the existing durable terminal behavior.

The TCP adapter freezes a PUBACK's full occurrence target, or explicit absence
of target, after dequeuing and decoding the reader-channel packet and before
enqueueing the owner input. The target is the owner's live delivery that holds
the identifier on that connection, once the connection's output has accepted
its PUBLISH or PUBREL: a legitimate early PUBACK does not wait for the local
Written callback, and a frame that was not sent is no target. Already
associated observations, store results, write callbacks and connection
generations cannot migrate to a later occupant of the same resource number.
Bytes still in the earlier reader channel/socket are outside this observation
boundary. Arbitrary identical wire ACKs first observed after reuse carry no
internal claim identity; the broker cannot promise to distinguish them as old
packets.

The simultaneous session limit is `global_max_clients`. Explicit termination and finite
expiry recover eligible capacity; valid offline infinite sessions are preserved.
No automatic eviction or unlimited-service claim follows from these mechanisms.


## Finite session expiry

Finite retention starts at the first observed transport close, never while the
connection is active. The original policy, observation and attachment survive
pending Open and unknown Detach results. A known committed detachment installs
one fixed logical deadline. Reconnection is ordered with conditional expiration:
Open itself checks whether the old offline deadline is due; a delayed timer
cannot cause an expired session to resume. A valid earlier resume invalidates
the old detachment. All cancellations use target-only cleanup, preserving work
already owed to other destinations.

```bash
# Resume/create a session, keep it for five seconds after close:
python tests/system/external_sessions.py --client mqttium --port 1883 \
  --client-id demo-finite --clean-start 0 --expiry 5 --expected-session-present 0
# Paho exposes the supported DISCONNECT expiry override through public APIs:
python tests/system/external_sessions.py --client paho --port 1883 \
  --client-id demo-override --clean-start 0 --expiry infinite \
  --disconnect-expiry 2 --expected-session-present 0
```

The mqttium helper uses only public APIs; it does not expose DISCONNECT expiry
properties, so Paho and the independent TCP probe exercise those overrides.
Local DISCONNECT completion is not proof of durable detachment or deletion.

### The broker's time (record 0030)

The broker has one time, for the sessions and the messages that expire. While
it runs, that time is `CLOCK_BOOTTIME`, which counts a suspend: a civil clock
that is set, forwards or backwards, moves no expiry. A broker started again on
the same machine goes on with the same clock, which the boot identifier and the
origin of the boot-time clock prove. After a restart of the machine, or in a
time namespace with another origin, the broker's time advances by what the
civil clock (`CLOCK_REALTIME`) did since the last anchor, and never goes
backwards. `session_clock_anchor` reports the clocks and the broker's time.

A stop is counted only between two civil times that are both known to be right,
that of the last anchor and that of the start: the error of a clock is never
taken for a stop. The civil clock is known when it says 2026 or later and one of
these is true:

- systemd-timesyncd says that it synchronized it since the machine started;
- it changes by half a second or more while the broker starts or runs: chrony,
  ntpd or an administrator set it;
- it was known on this start of the machine, by the last anchor;
- at the start of the broker, a hardware clock agrees with it, within two seconds
  and one ten-thousandth of the time since the last anchor (for a new store, since
  the machine started), and it is not behind that anchor. After a run that did not
  know the clock, this sign says nothing;
- the configuration says so: `mqttiumd_clock_trusted true`.

Without a battery the civil clock is wrong until the network answers. After a
restart of the machine, the start waits for it to be known if the last anchor knew
its own, and no longer than until the machine has been up for
`mqttiumd_clock_timeout`; `session_clock_wait` says that it waits.

When one of the two times is not known, the stop is not counted: sessions and
messages live longer than asked by its length, never less.
`session_clock_stop_not_counted` says it, once per start, with the reason in
`code`: `clock_not_known` (the clock of this start), `last_clock_not_known` (that of
the last anchor) or `neither_clock_known`. This does not end by itself. Once a run
did not know its clock, only systemd-timesyncd, a change that the broker sees, or
`mqttiumd_clock_trusted` makes it known again, also on a host with a good hardware
clock. Set `mqttiumd_clock_trusted true` on a host whose clock is right before the
broker starts and gives no other sign: one without a hardware clock whose time is
set by chrony, ntpd or a GPS receiver, or a container on such a host, which does not
see the mark of systemd-timesyncd. Set back to `false`, it still holds for the
anchors that it made known, until the machine restarts and for the stop that
follows.

What remains wrong is a clock that is known and yet wrong. Sessions and messages
can then expire early, by the error of each such start, added up:

- someone set a wrong time, or declared a wrong clock right;
- a hardware clock that lost time or is ahead, which nothing corrected since;
- a virtual machine resumed from a saved state, whose clock is behind by the pause
  until it is synchronized;
- a board without a battery on which a script writes the system time to the
  hardware clock at shutdown (`hwclock --systohc`, as old init scripts do), when the
  broker is installed, or did not start, after a power cut without a network: remove
  that script. This case was not checked on a machine.

A clock that is known and behind the last anchor counts no time. A correction made
little by little moves `CLOCK_BOOTTIME` as much as the civil clock, so it does not
show that the clock was set.

A session already durably detached never starts its lifetime again. A finite
connection lost in a crash gets one persisted initial detachment at the first
reliable recovery observation.

One anchor is committed at each start, with each command that ends, opens or
expires a session, and every 30 seconds while a detached session or a stored
message can expire. A clean stop commits a last one if the civil clock was set
since the one before. An anchor that is needed and more than 31 seconds old emits
`session_clock_degraded`. At most one checkpoint is in flight. The
coordinator waits for the earliest session expiry, at its instant; a
`CLOCK_BOOTTIME` timer (`timerfd`) armed at the same instant wakes it when a
suspend brings that instant forward. While such an expiry is owed and no live
timer is armed at it (the timer could not be created or armed, or its task
ended), the wait is bounded by a
20 ms re-check instead, and `session_timer_fallback` records `state` `entered`
with its `cause` (`timer_unavailable`, `arm_failed`, `timer_ended`,
`not_armed`), then `left` when a timer is armed again or nothing is owed. Each
detached session with a finite deadline has one entry in the session expiry
timer map, bounded by the live sessions (`global_max_clients`). Each reactor turn queues at
most thirty-two due sessions, as many as the lifecycle has places (record 0069), and marks them queued to avoid duplicate expiry
inputs; the rest wait for the next turn. A queued expiry is admitted from
the one queue of waiting lifecycle operations, not by a budget of its own:
see [Bounds and transport](#bounds-and-transport). The separate message
expiry scan is described below.
Unknown lifecycle commands retain their OperationId. A session end (Detach,
Expire, Close, the Will end) whose resolution fences it never executed and is
still owed: the core keeps the exact end and issues it again under a fresh
OperationId one resolution delay later, until it is decided (ADR 0071). Any
other certain refusal of Detach/Expire stops with
`session_detach_rejected`/`session_expire_rejected`, so unavailable
continuation is observable instead of silently losing expiry. Any other
certain refusal of a Close or a Will end whose guard still names the session
as it is held stops with `session_close_rejected`/`session_will_end_rejected`:
the end the client chose is neither done nor owed again, and a successor of
its Client Identifier would otherwise resume the session with Session
Present 1. Each stop is journalled as `startup_or_runtime_refused` with its
code, and the process exits with status 2.

See [0030](decisions/0030-finite-session-expiry.md) and
[the finite model](../models/session-expiry/README.md). Will variants outside the received profile and general migration remain separate increments.


## Durable retained values (record 0032)

The normal preview stores up to 100,000 exact retained topics by default
(`mqttiumd_max_retained_messages`), which may take four ninths of
`mqttiumd_stored_messages_limit` (32 topics and 1 MiB in the frozen profile).
Each topic owns one reference independently of subscribers
and producer session lifetime. It records the original producer ClientID for
No Local. The durable payload and reference quotas also apply; old
versions still owed to recipients remain charged. Replacing or clearing a value
releases only the retained-owned reference. Empty RETAIN1 clears and remains a
normal live publication; RETAIN0 does not mutate the stored value.

QoS1/2 retained changes, complete live fanout, reference/account updates and
receipt are one admission transaction. QoS2 changes at admission before PUBREC;
PUBREL only releases its inbound marker. Retained QoS0 uses its own durable
operation without a Packet Identifier, acknowledgement, inbound slot or Receive
Maximum credit. As many of its commands are held at once as one commit takes
(256), within their quarter of the
room of the messages being accepted, and at most half of the commands that the
store is given at once are theirs. The message of another client, once it is
given to the store, is thus behind those of one commit at most, however long the
flow is. Before that it may wait in one line with all the packets that have no
room yet, also behind the retained ones: a QoS1/2 PUBLISH does while any session
opens or ends, or a subscription changes. None waits for another, nor does a
SUBSCRIBE wait for them, even if the outcome of one is uncertain. The values
keep their order on each topic. One that the store refused without executing it
is issued again, once the later ones of its topic are answered and no
subscription change or session command is in flight. It is dropped instead once
a later value or clear of its topic is committed, or once the session of its
publisher has ended. A client that subscribed between the two issues gets it
too: a value with RETAIN 1, a clear with RETAIN 0, or 1 with Retain As
Published. It does not if a later message of the topic was for it meanwhile,
sent or lost, from the same publisher, or retained and still to be stored; one of
the same publisher at QoS1/2, or its Will, counts once it is stored. A retained
Will takes its place in the same order. The connected sessions that get them at
QoS0 get them in the order in which the broker received them (see [their
order](#the-order-of-qos-0-messages-and-what-may-be-lost)).

Ordinary QoS0 remains volatile. Client QoS0 completion alone is not evidence of
broker commit, nor is the message at a client that was already connected;
observe the value at a client that subscribes afterwards, or after a restart.
Unknown commands keep their exact operation and recipe; historical lookup
precedes execution and collection preserves non-execution frontiers.

A subscription update considers up to 8 ordered filter occurrences. RH0 always requests replay; RH1 only when that literal
filter is absent at that step; RH2 never. Repeated filters are evaluated in order,
including intermediate effects. The final route keeps the last options. Each
eligible occurrence gives each matching topic once: overlapping requested
filters can intentionally give a topic several times, unlike live one/session
aggregation. No Local excludes the stored producer ClientID's contribution.
Replay always carries RETAIN1; live delivery uses the OR of RAP on eligible
contributions and the incoming RETAIN flag.

### The retained messages of a new subscription

A SUBSCRIBE copies none of them. Its commit opens one replay for each filter
that is owed the retained messages: the values of that commit, at the QoS and
with the options granted then, sent 64 topics at a time. The next 64 are read
once fewer than 32 of those before are left to send. So a filter that
matches 100,000 topics costs the broker no more memory than one that matches a
hundred, and the other clients do not wait for it. One commit takes four such
readings at most, whatever the number of clients that subscribe at once.

- A value that is replaced or cleared meanwhile is kept for the replays that
  still owe it: the client reads the value of its SUBSCRIBE, then the newer one.
  One that has expired is not sent.
- The live messages for the client wait for the end of its replays, as [those at
  QoS 0](#the-order-of-qos-0-messages-and-what-may-be-lost) do.
- The replays of a session that stays go on when the client comes back, also
  after a restart of the broker. Each SUBSCRIBE has its own: the same filter
  subscribed twice is served twice. An UNSUBSCRIBE ends those of its filter.
- With an access policy a client gets only the values that it may read and whose
  producer may still write their topic, as the rules are when they are read.

The values kept that way have a share of their own, an eighth of
`mqttiumd_max_stored_messages` in number and a ninth of
`mqttiumd_stored_messages_limit` in bytes. No message is refused for them. Past
that share the oldest leave, and a client that had yet to read one passes over
it: it gets only the newer value, as a client that was subscribed already. That
takes a client that reads slowly, or is away, while many retained messages are
replaced. The journal says so with a `replay_overtaken` record, at once, then
every 30 seconds at most: how many `values` left since the last record, and in
`total` since the start. Those that every client had already read count too.

Each reading is a commit of the store, which freezes the topic, the payload, the
effective QoS and the flag of its copies and gives each a new identity. The log
of the `durable` and `log` storage modes names the messages that it served and
where it stopped: recovery serves the same values and does not consult the
policy.

Schema8 adds the retained map, replay version and frozen delivery RETAIN flag.
Historical SQLite schemas are refused before modification; no migration/reset
is provided. New canonical tags10/11/12 preserve tags1–9 byte meanings. Readers
validate bounded inventory, producer fields, QoS, causes, flags and version
relationships; physical quick_check alone is insufficient.

Enhanced Authentication and shared
subscriptions remain outside the profile.

## Message Expiry (record 0033)

Property0x02 is accepted only for PUBLISH, once, as four-byte seconds. Absence
is unlimited, zero expires at reception and every positive value including
0xffffffff is finite. Other unsupported properties retain their refusals.
The interval and the instant of reception, in the broker's time, are frozen at
TCP frame completion before the reader channel, pending CONNECT or core input
deferral and copied unchanged through retained replay and old owed versions.
Tags13..16 preserve all historical tags1..12. Current SQLite schema 28/29 refuses older formats before modification.

A stored message is fresh or has expired, whatever stopped in between: the time
that the broker is stopped counts, as [the broker's
time](#the-brokers-time-record-0030) does. One that expired is never sent for
the first time, and gives back its place. A monotonic clock that cannot be read
expires nothing: the connection concerned is closed, and the broker stops when
the reading was its own.

The network writer checks every zero-progress write attempt, including queue
and retry delay, and patches the remaining property before first-byte admission.
Once positive bytes are written, the frame completes or its transport closes.
Temporary socket-queue pressure retains a durable QoS1 PUBLISH effect for
retry with its original identity and lifetime. The provisional ACK binding is
removed until actual acceptance. The socket has 256 output slots and the write timeout (`mqttiumd_write_timeout`); disconnection and a write past it still close the transport.
The exact pre-attempt reading is the local decision boundary; physical departure
and arbitrary host scheduling are not timestamped or bounded by this preview.
The lifetime bounds the start of an exchange, not its end. A PUBLISH that may
have left before its connection ended, or before the broker stopped, is sent
again to the client that comes back, with its Packet Identifier, and reports
zero remaining once its lifetime has passed. The store keeps no record of a
first byte: after a restart, every claimed copy may have been sent.

A receiptless maintenance lane scans four publications per request with a live
key cursor and one outstanding request. It preserves unknown outcomes and
potentially started claims; conditional claimed-copy expiry requires an exact
certain-never-started fact. The limits of references, retained topics,
destinations, filters, replay candidates and receipts given under
[Bounds and transport](#bounds-and-transport) and above remain. A connection
has 265 frame registrations (its 256 output places and nine more); each
reserves one runtime input for the end of its frame, plus the effect box.
Correlated lifecycle/receipt controls retain independent lanes.

Message Expiry does not implement
dynamic authentication or schema migration.


## Durable Will (record 0034)

A CONNECT Will is accepted at QoS 0, 1 or 2 and published at its QoS, with either RETAIN value.
The broker binds
localhost by default. The authenticated listener has a separate configuration and storage profile.

OpenWillAt installs the exact attachment's immutable Will before known Open
allows CONNACK. Normal DISCONNECT0 cancels it durably; DISCONNECT4 and every other reason
code a client may send request it.
EOF/RST, transport error, Keep Alive expiry and a protocol close after accepted
Open make it Pending, unless a normal DISCONNECT the transport decoded before
the end or the failure decides the close first (see the end of a client's
stream above).

A Will has one time at which it is due, fixed in the commit that records the loss
of its connection: once its Will Delay Interval has passed, or when its session
ends if that comes first. Without a delay, or for a session that ends with its
connection, that is at once. Until then a CONNECT that resumes the session takes
the Will back in its own commit, and it is never published. From then on, the Will
is published before the session of a new CONNECT of that client opens. A CONNECT
with Clean Start 1 ends the session, so its Will goes at once, before that CONNECT
is answered. The time stands across a restart: a Will that waited is published
when it is due, or at the start if that has passed. The Wills of the clients that
were connected when the broker stopped begin their delay at the start.

A takeover follows the same rules: it closes the old transport, and the new
CONNECT takes a Will that waits back, or has it published first. Peer.session and
the original opening OperationId guard delayed closure; ClientID is not an
attachment identity. A rejected CONNECT installs nothing. A committed Open may
survive even if the client did not receive CONNACK.

A Pending intention survives source-session cleanup. One kind17 WillPublication
atomically consumes it, admits the frozen canonical target set and records the
result. Unknown outcomes keep the original operation/bytes. No Local compares
the saved producer ClientID; normal output QoS0/1 and durable Finish apply to its
targets. Offline recipients remain responsible references after source expiry.
Existing receipt retirement protects kind17 publication/payload identities.

There is at most one intention for each session by default (`mqttiumd_max_wills`), of 65,535 payload bytes and
`mqttiumd_max_topic_bytes` topic bytes each. They and the messages they become have a ninth of
`mqttiumd_stored_messages_limit`, and an eighth of the number of stored messages, that no
other message takes. The receipts of the CONNECTs with a Will are bounded in the
stores too, at 16 MiB, which the waits of the owner and the sweep of a start keep
out of reach: a CONNECT waits for a collection, it is not refused. The session,
message reference and receipt limits remain unchanged. Full intention storage refuses a new Will CONNECT.
Fanout or message-capacity pressure retains Pending state and emits a bounded
`will_deferred` cause; it never truncates the target set. The inventory is read
one row at a time, only while a read is owed: a deferred Will is read again one
resolution delay later (record 0071), or as soon as the core observes the capacity
it waits for released, whichever comes first: a Will deferred for its fan-out when
an UNSUBSCRIBE or a subscription replacement removes or replaces a route; one
refused for message references or payload bytes, of the accounts or of the retained
inventory, when a stored delivery ends, a retained value is cleared or replaced, or
a QoS 2 exchange is released;
one refused for the receipt window when receipts are collected. A reconnect of its
ClientID waiting behind it is then answered within the CONNECT deadline. A fenced
Will keeps the delay. The broker does not observe a retained value removed by message expiry here. Such a release waits for the retry
deadline.
The Wills are read in the order in which their clients connected, in passes over
those there were when the pass began: newer clients that keep dying do not hold
back the Will of an older one. A CONNECT that waits for the Will of its ClientID
asks the store for it once, then again when that Will has gone.
Between a Will and what other clients publish on its topic, their Wills included,
no order is promised when the store refused or lost the Will: it is published
again, after them, and a retained one stays the value of the topic.
No historical intention row remains after cancellation or admission.

The original Will uses kind 8 actions 5/6 and kind 17 for the admission. The
standalone finite model and Will system tests are separate from the historically
qualified K1/K2b/K3 fixture campaigns. Hex-encoded maximum-capacity Will snapshots
may exceed the independent document reader's16MiB evidence budget: that reader
refuses them; product bounded raw readers retain their32MiB limit.

The message of a Will is published with the Payload Format Indicator, Content
Type, Response Topic, Correlation Data and User Properties of its CONNECT, whose
bytes count with those of its payload. Its Message Expiry Interval begins when it
is published. Cancellation survives a crash only after its
transaction commits; a parsed normal DISCONNECT followed by an earlier crash
cannot leave recoverable proof of an uncommitted cancellation. Server shutdown
or failure may defer Wills until restart. This is not a guarantee of notification
before a server SIGKILL, power-loss certification, or complete MQTT compliance.

## Retained presence (record 0037)

A retained Will replaces the stored value without subscribers.
An empty Will clears the value and is delivered live according to the same
QoS and RAP rules as other retained publications. Fresh SUBSCRIBE replay uses
the saved producer ClientID for No Local even after the source session ends.
Already owed deliveries preserve their original payloads and QoS.

Kind 8 action 7 installs the retained intent. Kind 18 admits it and appends a
live RAP bitmap. Older canonical encodings are unchanged. The retained reference,
live obligations, intent consumption and receipt have one commit boundary.
Same-ClientID CONNECT waits on the durable Will barrier, so that nothing the
client publishes once back comes before its Will. Messages that fill the store
do not make it wait, the Will having its place; three causes may, until its
deadline: a retained inventory with no room for a retained Will (another topic,
or more bytes than the value it replaces), a Will for more receivers than
`mqttiumd_max_receivers`, and a Will whose answer was lost, for the ten seconds
until its receipt is asked for. The event `will_connect_deferred`
identifies a waiting transport. A reconnect timeout can require another attempt.
Existing and unrelated connections keep progressing. SQLite schemas 28 and
29 refuse older formats before modification. The [decision](decisions/0037-retained-will.md)
describes the ordering and the bounded deferral.
