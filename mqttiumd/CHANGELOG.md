# Changes

## After 0.1.0, not published yet

- With `log_dest file PATH`, the journals of the runs before the last one are kept
  in `PATH.previous`, up to 16 MiB: a service started again several times no longer
  loses the run that failed first. The record `starting` of each run names the
  version of the broker.
- With `mqttiumd_storage_mode log`, a start refused because the disk is full says so,
  and what to do.
- On a disk almost full, a message is refused only when it finds no room itself, no
  longer when the 256 KiB to 4 MiB that the log reserves ahead do not fit.
- With `mqttiumd_storage_mode log` or `durable`, a broker killed during a checkpoint
  starts without writing it first: it serves at once, even when the disk has no room
  for the checkpoint, and completes it meanwhile.
- The journal says `log_checkpoint_saved` only once a checkpoint is made after some
  that failed. It could say so while they still failed, or before the failure that
  came after.
- A client that sends a packet the broker refuses, then a DISCONNECT, while an
  earlier message waits for its place: the refusal always decides now, with its own
  reason. When the refusal was that of a SUBSCRIBE or an UNSUBSCRIBE whose answer is
  longer than what the client takes, the Will could be lost.
- A client never has a DISCONNECT in place of its CONNACK: when the broker ended a
  connection whose CONNACK still waited for a place, the DISCONNECT went first. The
  connection is now closed without one.
- When a client connects again while its old connection is still open, a DISCONNECT that
  it had sent on the old one always counts. Under load, one that came behind another
  packet could be lost: the Will was published, and the session expiry that it gave was
  forgotten.
- A client whose session ends with its connection left while messages that waited for
  it filled `mqttiumd_clean_session_messages_limit`, and one of its own messages waited
  for that memory: its end waited for itself. For a minute, or several, no message for
  such sessions was taken, and clients could not connect again. What waits for a client
  now gives its memory back as soon as the client leaves.
- A client with a kept session that connects again while its old connection is still
  open, having stopped reading on it: some messages could come before older ones.
- **Stored messages no longer stop for everyone.** When many clients with a kept
  session came back at once, as after a network failure, and one left again while it
  waited for its stored messages, the others could stay without theirs, until that
  client came back or the broker was started again. It happened with the default
  settings.
- In rare cases a client that left could not come back for a minute: its CONNECT
  had no answer, and a stop of the broker waited as long. It had sent messages
  that waited for the store just before it left. Its old connection was not
  looked at any more once they were stored.
- A client with TLS that left right after its CONNECT, before its CONNACK was
  sent, stopped every other client until the time allowed for a CONNECT had
  passed (3 seconds by default), and in rarer cases until the broker was
  stopped. Such a connection now closes at once, like one without TLS, and
  nothing waits for it.
- A client with TLS that sends many small messages at once is no longer cut. With
  some sizes, above 33 KB in one burst, or when it ended the connection right behind
  them, the broker closed it without a reason, its last messages unread, and published
  its Will. No other client was touched.
- A client that says DISCONNECT and closes at once, while messages are on their way
  to it, no longer has its Will published for that. The write that failed ended the
  connection before the DISCONNECT, already there, was read. Behind more than 32
  packets of the client that the broker has not taken yet, it is still not read.
- A client with a kept session that left while the broker held more than a few stored
  messages at QoS 0 for it could stop the whole broker. It took stored writes that
  had no answer yet at that moment.
- **Messages with a Message Expiry Interval no longer cost anything while they wait.**
  With many of them held for clients that do not acknowledge, or retained, the broker
  read them all again, ten times a second or at each message of any client: 90,000
  retained ones took half of a core at rest, and 40,000 copies sent to 400 clients a
  whole core, with answers a thousand times slower for everybody. It now looks only at
  those whose time has come.
- **Over WebSocket, a client whose messages expire before they can be sent goes on
  receiving.** Each message at QoS 1 or 2 with a Message Expiry Interval that expired
  while the connection was behind took one place of the client's Receive Maximum for
  good; once all were gone, it received no QoS 1 or 2 message until it connected again.
- A TLS 1.3 client whose first key exchange group the broker does not have, P-521 for
  example, can connect with another one that both have. It was refused each time, once
  its handshake was over.
- A client that leaves with thousands of shared subscriptions to one filter no longer
  holds the others up: 129 ms for 9,900 of them, now 19 ms.

## 0.1.0

The first version: an MQTT 5.0 and 3.1.1 broker for one machine, which starts from
an ordinary `mosquitto.conf`.

**What it does**

- MQTT 5.0 and 3.1.1 over TCP, TLS 1.2 and 1.3, and WebSocket: QoS 0, 1 and 2,
  retained messages, Wills with their delay, message expiry, shared subscriptions,
  topic aliases, subscription identifiers.
- The configuration, the password files and the access files of Mosquitto 2.1.
  `mqttiumd check-config FILE` says what each line does here, and what would refuse
  the start.
- With `persistence true`, by default, a message is acknowledged once it is on the
  disk with all that its acknowledgement promises. Nothing that was acknowledged is
  lost when the broker is killed.
- Bounds for everything that a client can make grow, calculated from the memory of
  the machine; each is a setting.
- A Debian package for x86-64 and ARM64. The sources also hold what builds an image
  that takes the place of `eclipse-mosquitto`: none is published yet.

**What it does not do**

- No bridge to another broker, no MQTT 3.1, no plugin but the two of Mosquitto for
  passwords and rights, no enhanced authentication of MQTT 5, no web page of its
  state. The [migration guide](docs/migration-from-mosquitto.md#gaps) has the whole
  list, and what else differs from Mosquitto 2.1.4.

**How it was checked, and how far**

- Each normative statement of the two specifications is in a
  [register](conformance/SUMMARY.md). For most of those that bind a server, a test
  shows it, which a defect planted in the broker makes fail; the register counts
  them, and says what the others lack. Seven are refused by this version (enhanced
  authentication).
- Parts of the code are [proved](proofs/README.md), each within its bound: packets,
  topics and rights, windows and QoS 2, times, the formats on the disk. The protocols
  between threads and with the disk are checked on finite models. The broker as a
  whole is not proved.
- Killed processes are played for real; power cuts are simulated only, by the loss of
  what was not synchronised.
- The tests pass on x86-64, on ARM64, and on x86 in 32 bits. ARM in 32 bits was not
  tried.

**Before 1.0.0**, a version may change the settings that begin with `mqttiumd_` and
the format of the store. Its page says so.
