# Installing and running mqttiumd

This page is for whoever installs the broker and keeps it running. Two others
have the detail: the [migration guide](migration-from-mosquitto.md) says how each
line of a `mosquitto.conf` is read and what differs from Mosquitto 2.1.4, and the
[product guide](product-tcp.md) is the reference of the settings, of the limits
and of what the broker promises.

## Install

The package is for Debian 12 and 13, Raspberry Pi OS in 64 bits, and Ubuntu 22.04
and later, on x86-64 (`amd64`) and ARM64 (`arm64`). It is on [the page of the
version](https://github.com/yoch/mqttium/releases/tag/mqttiumd-v0.1.0), with the
sums of the files. No image is published yet: it is built from the sources.

| | Get it | Then |
| - | - | - |
| Debian package | `mqttiumd_0.1.0_amd64.deb` or `mqttiumd_0.1.0_arm64.deb` | `apt install ./mqttiumd_0.1.0_*.deb` makes the account `mqttiumd`, `/etc/mqttiumd/` and the service, which is started by `systemctl enable --now mqttiumd` |
| Container | `docker build -f container/Dockerfile -t mqttiumd .` in the folder `mqttiumd` of the sources | It takes the place of `eclipse-mosquitto`: [the same folders](migration-from-mosquitto.md#in-a-container) |
| Program alone | `cargo build -p mqttiumd --profile dist --locked` | `target/dist/mqttiumd`; [`service/`](../service/) has the unit for systemd, the account and a first configuration |

In the same folder, `dpkg-buildpackage --build=binary --no-sign` builds the package.

## Configure

The configuration has the format of `mosquitto.conf`. With the package it is
`/etc/mqttiumd/mqttiumd.conf`, which reads every file ending in `.conf` of
`/etc/mqttiumd/conf.d/`: write yours there.

Without a `listener` line, the broker serves port 1883 of its own machine, to
anyone there. With one, it serves the network and refuses clients without a name,
until the file says otherwise:

```text
listener 1883
password_file /etc/mqttiumd/passwords
acl_file /etc/mqttiumd/acl

listener 8883
certfile /etc/mqttiumd/server.crt
keyfile /etc/mqttiumd/server.key
password_file /etc/mqttiumd/passwords
```

- **Passwords.** `mosquitto_passwd -c FILE NAME` writes the file and `mosquitto_passwd
  FILE NAME` adds to it. Debian has this command in the package `mosquitto`, the
  broker itself: disable its service, or write the file on another machine.
- **Rights.** The file of `acl_file` has the lines of Mosquitto: `user NAME`, then
  `topic read|write|readwrite|deny FILTER`; `pattern` with `%u` and `%c`.
- **The files of passwords, of rights and of keys** belong to the account of the
  broker, and to nobody else: `chown mqttiumd: FILE; chmod 600 FILE`.

`mqttiumd check-config FILE` says what each line does and what would refuse the
start. `systemctl reload mqttiumd` applies the users, the rights and the
certificates while the broker serves, and fails when the file has a mistake; the
other settings wait for a restart, and the journal names them
(`restart_required`).

## Choose where the messages are kept

`persistence true` and `persistence_location` say that they outlive the broker.
`mqttiumd_storage_mode` says how:

| `mqttiumd_storage_mode` | After a kill or a power cut | Memory | For |
| - | - | - | - |
| `durable`, the default with `persistence true` | Everything that was acknowledged is there | Who has which message to receive; the contents are in the file | Most installations |
| `log` | The same | Every stored message too | Fewer reads of the disk, when the messages have room in memory |
| `volatile`, with `mqttiumd_snapshot_interval SECONDS` | The last image, written each time so many seconds have passed, at SIGUSR1 and at a clean stop. What came after it is lost, though it was acknowledged | Every stored message | A disk that must be written little |
| `volatile` alone, the default without `persistence` | Nothing is kept, not even by a clean stop | Every stored message | Tests, or clients that need no memory of the broker |

`persistence true` with `mqttiumd_storage_mode volatile` and no
`mqttiumd_snapshot_interval` is the last line: nothing is kept. The start says it
on its line `mqttiumd: store:`.

A store may be started again in another of these modes; the last one reads none.

## Back up and restore

Copy the files while the broker is stopped, all those whose name begins with that
of the database:

```sh
systemctl stop mqttiumd
cp -a /var/lib/mqttiumd /var/backups/mqttiumd
systemctl start mqttiumd
```

To restore, stop the broker, move every one of these files away, put the copy in
their place with the account of the broker as its owner, and start it. No file of
the store that was there may stay beside the copy.

**A copy of the database made while the broker runs lacks the last messages**, and
opens without an error: they are in its log, `mqttiumd.sqlite.mlog`. In `volatile`
mode with an interval, SIGUSR1 writes a whole image, and the file may be copied
once `volatile_snapshot_saved` is in the journal.

A start that is refused for a damaged store prints the file and what to do; see
[a damaged store](product-tcp.md#a-damaged-store). Do not delete it: messages may
be nowhere else.

## Read the journal

Each record is one line of JSON: `kind`, `time`, `details`, and `connection`, the
number that all the records of one connection have. `log_dest` says where they go.
The package sends them to the journal of the system: `journalctl -u mqttiumd`.

- **To a file** (`log_dest file PATH`), each start begins a new one. The runs before
  it are in `PATH.previous`, the oldest first, up to 16 MiB: after a start refused
  again and again, look there for the first reason. The record `starting` of each run
  names the version of the broker.
- **A configuration that is refused is told on standard error only**, with its file
  and its line, since the journal is not open yet: under systemd, `journalctl -u
  mqttiumd` has it, a file of `log_dest` does not.

Why was a client refused, or its connection closed?

| Record | It says | What to do |
| - | - | - |
| `credentials_refused` | The client, its user and its address. `stage` is `credentials`: the name or the password is wrong, or the listener wants a name; `session_owner`: this client identifier belongs to another user | Look at the password file; one changed since the start needs a reload |
| `authorization_refused` | A subscription that the rights of the user do not allow; the record `connect_validated` of the same `connection` names the client | Look at the file of `acl_file` |
| `publish_refused`, a number in the record `counters` of that second | Messages that nobody receives, because the rights of the user do not allow their topic, or because they are longer than `message_size_limit`. A client of MQTT 3.1.1 is not told. With `mqttiumd_event_level audit`, each has a record with its topic and its `cause` | The same file, or `message_size_limit` |
| `connect_busy` | The passwords of this address wait for their turn to be checked | `mqttiumd_auth_per_source`, when many clients come from one address |
| `connection_refused` | `connection_limit`: the broker has as many connections as it may; `listener_connection_limit`: its listener has | See [Many clients](#many-clients) |
| `session_refused` | There are as many sessions as there may be, or as many Wills | `global_max_clients`, `mqttiumd_max_wills` |
| `packet_refused` | The client sent what MQTT, or a limit of the broker, does not allow; `reason` is the code of MQTT 5 | `max_packet_size`, `message_size_limit`, or the client |
| `stored_messages_refused` | The store has no room for more; the record names the limit and the setting. It comes again when there is room | An absent client whose messages nobody reads, or the setting |
| `connection_closed` | `code`. `client_disconnect`: the client said goodbye; `eof`: it left without it, and its Will is published (`mosquitto_pub` does so now and then after a message at QoS 1 or 2); `keep_alive`: it was silent for one and a half times its Keep Alive; `session_taken_over`: another connection came with the same client identifier; `write_timeout`: it no longer read; `connect_deadline`: it sent no CONNECT in time | Two clients with one identifier close each other for ever: `session_taken_over`, again and again |

Why did the broker not start? Its last line on standard error is
`mqttiumd refused:` with a code, or `configuration refused:` with the file and the
line. The [migration guide](migration-from-mosquitto.md#refusals-to-start) lists
them. Two are frequent. `file_not_writable` names a path: its folder does not exist
(the broker makes none), or the account of the broker may not write there.
`events_unavailable` says that another broker already uses this store. The status
of the program is 78 when something must be corrected first, and 2 when a later
start may succeed; the service tries again by itself in the second case only.

Why did a reload change nothing? `policy_reload_failed` says how many mistakes
there are and quotes the `first` one, with its file and its line.

## Many clients

Without a setting, the broker holds 25,000 sessions for each GiB of the memory, from
4,096 to 100,000. `global_max_clients N` is enough for it to hold another number: the
subscriptions, the stored messages and the Wills follow. The connections also need
as many open files, and an eighth of the memory. The start says what it obtained,
and what bounds it, on its line `mqttiumd: limits:`:

```text
connections 9959 (open files)
```

Here the system gives too few open files for `global_max_clients 20000`: the broker
takes all it may, so the hard limit must be raised (`LimitNOFILE` in the unit;
`ulimit -Hn` shows it). Write `global_max_connections 20000` as
well: the start then warns when they do not all have a place.

The stored messages may take a part of the memory, or of the disk in `durable`
mode, which the start says too; past it, new messages are refused and those that
were accepted are kept. The settings, their bounds and what each costs are in
[the options of this broker](product-tcp.md#the-options-of-this-broker).

## What it does not do

It opens no bridge to another broker, serves no MQTT 3.1, loads no plugin but the
two of Mosquitto for passwords and rights, and refuses the enhanced authentication
of MQTT 5 (AUTH). A whole `connection` block must be taken out of a
`mosquitto.conf`, its lines `remote_username`, `remote_password` and `cleansession`
included; a Mosquitto that keeps its bridge may connect to this broker. The
[migration guide](migration-from-mosquitto.md#gaps) has the whole list.
