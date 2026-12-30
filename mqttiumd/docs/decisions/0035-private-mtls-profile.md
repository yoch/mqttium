# 0035 — TLS 1.3, durable session ownership and static topic grants

Status: **Accepted with amendments** (21 November 2026, decided under the
repository owner's delegation on the advice of the independent audit of
`8e4303d`). This decision applies to the private-network MQTT 5 product and
preserves the existing clear-text loopback profile.

Amended 26 December 2026, by the project owner (when a frame is sealed, its
write deadline, where the two seconds of a handshake start, the size of a policy).

Amended 26 December 2026, by the project owner (the certificate and the
key of a listener are read again while the broker runs).

Amended 30 December 2026, by the project owner (ten seconds and 512 places for
handshakes by default, the CONNECT timeout starts when the handshake is over).

Amendment of acceptance (21 November 2026).
Amended by 0058 (accepted): the broker sends close_notify on an orderly TLS
close, and the TLS task shuts its own socket.
Amended by 0039. Authorize each SUBSCRIBE filter independently, encode one
SUBACK result per position and apply the commit fence to granted changes.
Size unauthenticated handshakes, certificate chains, policies and durable
ownership independently of total transport capacity. Record 0048 states the
capacities of the runtime and their derivation; the sixteen-connection
numbers below describe the bounded qualification profile.

Amended by 0037 (record 0047): schemas 10 and 11 are refused without
migration; "Schema 10 continues to serve the loopback profile" below no
longer holds.

Note (21 November 2026): the budgets this record states for sixteen connections are
the bounded profile of `runtime::Limits`. The connection limit is an option
since record 0046 (proposed), and the queues sized for sixteen connections
grow with it.

## Trust and storage authority

The listener loads its complete configuration before it starts a writer.
Rustls 0.23.46 with ring negotiates TLS 1.3 exclusively. WebPki verifies
client chains, dates, client-auth usage and signatures of the handshake.
The verified leaf must match a configured SHA-256 DER pin. The server
certificate and key must match and its chain must verify under the configured
trust anchors for server-auth usage. The client independently verifies the
server name. The application offers no TLS tickets, resumption or early data.
The certificate verifier needs an admissible system wall-clock reading.
Certificate dates and the storage clock for Message Expiry have separate roles.

A generation receives its immutable principal after the handshake finishes.
A policy assigns each MQTT ClientID to exactly one named principal. The
runtime checks CONNECT including Will authorization before allocating an
Open operation, examining the old attachment for takeover or entering the
lifecycle cut. Unauthorized CONNECT receives CONNACK 0x87 with SP0. A new
certificate pinned to the same principal can regain the same authority.

SQLite schema 11 extends the schema 10 tables with a singleton policy hash,
a bounded client owner registry and one owner row for each live session.
Creation installs the registry before any Open. A session INSERT adds its
owner in the same SQLite transaction; session deletion removes that owner
when existing lifecycle cleanup removes the session. Open resume preserves
it. The existing OperationId and attachment continue to identify the
lifecycle command and its replay. They keep their canonical encodings.
The rules and normalized ownership map are checked read-only before settling
the writer or changing an epoch. Refusals preserve the file. Schema 10
continues to serve the loopback profile. Opening either mode's database in
the other mode fails; neither mode migrates or resets a file.

Canonical hashing includes all identities, ClientIDs and literal prefixes
with length delimiters and normalized ordering. Pins and CA material do
not participate. Rotating credentials under the same authorization registry
preserves checked ownership. Any change to the registry or topic grants
requires an explicit offline data transition because existing obligations
and retained replay were authorized under the recorded policy. The trusted
operator and filesystem control the database and configuration.

## Certificate and key read again

A listener, with or without client certificates, serves one whole pair: a
certificate chain and its private key. SIGHUP reads both files again, for each
listener apart. Their paths are those of the configuration read with the same
signal, or those in force if it is refused or if there is none.

A pair takes the place of the one in force when all of this holds:

- the files are within the bounds of the start, and the key belongs to the
  certificate;
- its dates include the present, or those of the pair in force exclude it too;
- where the listener requires client certificates, the chain verifies under the
  trust anchors in force, as the start requires already;
- two readings, one second apart, have found the same bytes.

Otherwise the pair in force stays. The files are read again each second, for ten
seconds, and then the journal names the file and the cause. The files are never
read by the thread that serves clients. A new SIGHUP begins everything afresh, and
the access rules never wait for a pair.

A handshake uses the pair in force when the broker took its connection, and an
established connection is not touched. No session is resumed, so every later
connection is given the new certificate.

The pairs and the access rules do not wait for each other. A pair that cannot be
taken leaves the new rules in force, and a configuration that is refused does not
stop the renewal of a pair at its path in force.

The trust anchors of the clients and the file of identities are read at the start
only. They decide who may enter: to change them would oblige the broker to end the
connections that they no longer admit. A SIGHUP that finds other contents in them
names the file in `restart_required`.

## Topic authority

An allowed prefix consists of literal MQTT levels, including any empty
levels and dollar-prefixed levels. A topic is inside the grant when it is
equal to the root or follows it at a slash boundary. A validated subscription
filter must have the same literal leading levels. Wildcards can occur after
those levels, so a valid filter cannot escape the granted subtree. The
selector still implements the MQTT dollar rule and preserves case and UTF-8.
Publish, retain, Will, subscribe and unsubscribe checks apply before store
operations and before queuing a core packet. The profile rejects a whole
forbidden MQTT packet with DISCONNECT 0x87. Established sessions obey normal
Will rules for abnormal disconnect. A rejected packet cannot create a
business admission. Session reopening retains the recorded rights for
durable routes and obligations.

## Transport progress

One nonblocking task owns the socket I/O and a single TLS state. Unauthenticated
handshakes may occupy the transport slots up to a number per TLS listener
of 512 (default; settable from 8 to 1,024 by `mqttiumd_tls_max_handshakes`);
the bounded qualification profile of this record used eight of its 16
transport slots. Each has a ten-second (default; settable from 1 to 30 seconds
by `mqttiumd_tls_handshake_timeout`) and 64 KiB incoming budget. The ten
seconds count from the place, after as much for the first record of the client
(record 0082); the CONNECT timeout starts when the handshake is over. Up to four
certificates (default;
settable from 4 to 10 by `mqttiumd_tls_chain_certificates`) of up to 8 KiB
each (default; settable from 8,192 to 16,384 bytes by
`mqttiumd_tls_certificate_bytes`) are permitted per chain, and 32 KiB in
all. The TLS library send buffers
have a 96 KiB limit; the application holds one bounded MQTT frame and
one sealed ciphertext frame in addition to existing bounded input and
output queues. The policy file admits as many principals, distinct ClientIDs
and certificate pins as `global_max_clients`, 4,096 of each at least, with
four prefix rules for each.

Handshake, alert and KeyUpdate outputs use the control path. The TLS task
drains queued control ciphertext before sealing one MQTT frame. It verifies
the resulting length against the pinned TLS 1.3 record framing and refuses
ambiguous output before writing it. The first positive socket write of that
ciphertext publishes the correlated Started fact. MQTT plaintext acceptance
does not publish Started. A frame with a message expiry is sealed once the
transport has accepted a byte of it: the header of its first record, which
depends on its length alone, is offered first. Before each such offer the task
checks the original expiration timestamp and writes the lifetime left into the
frame. A frame that expires before is reported NotStarted, and the connection
goes on, since nothing of it was sealed. After positive progress the same
frame completes or its connection closes at its write deadline (record 0022),
which is judged only after an attempt that leaves ciphertext outstanding:
ciphertext the transport accepted whole completes the frame whatever the clock
reads. A frame longer than one record (16 KiB of plaintext) is sealed one
record at a time, each once the transport has accepted the one before; a
control output may leave between two records.
Started and completion remain independent observations, and the existing
durable claim handles early PUBACK and an interrupted write.

TLS close_notify is a transport observation. Without MQTT DISCONNECT it
follows the Will loss path. Failed TLS handshakes cannot arm a Will.
The test hooks tls.frame.sealed and tls.frame.first_bytes pause the actual
TLS task before any ciphertext or after three application-record bytes.
These hooks are excluded from the normal binary.

## Reception scope

A source-pinned receiver exercises real public clients, negative certificates,
unauthorized ClientIDs and topics, authenticated replay, resource limits,
and TLS fragmentation at the socket boundary. It uses private, ephemeral
credentials and keeps only diagnostic and business observations. Linux
monotonic observations correlate physical close, SQLite commit return and
recipient PUBLISH in the finite service measurement, using the same workload
on clear-text loopback and mTLS. Keep Alive has a separate detection
measurement. The finite tests and measurements cover this profile.
