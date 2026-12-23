# many-clients

Plays up to 100,000 MQTT clients from one Linux machine and says what the
broker did with each of them. One run plays one scenario, prints a JSON line a
second and one with the results. Without argument it lists every option.

```console
cargo build --release --locked        # here: target/release/many-clients
B="--broker 127.0.0.1:1883"
many-clients connect $B --clients 1000 --subs 1 --recipients 10 --persistent --hold 0
many-clients fill    $B --clients 1000 --recipients 10 --messages 5000 --ledger L
many-clients drain   $B --ledger L
many-clients probe   $B --pairs 10 --seconds 10
```

- `connect`: clients connect, subscribe, stay and leave. Times to the CONNACK
  and the SUBACK.
- `fill`: messages for the absent sessions of a persistent `connect`. The
  ledger keeps what became of each: acknowledged, refused, in doubt.
- `drain`: those sessions come back. What each receives is held against the
  ledger: missing, twice, never acknowledged.
- `probe`: pairs of a publisher and a subscriber at a fixed rate. Latency from
  the time a message was due, so that a silence of the broker counts whole.

`run_broker.py --port PORT -- BROKER ARGUMENT...` starts a broker, samples its
memory and the processor time of its threads, and times its start and its stop.

## The two verdicts

- `ok` is about the broker: every client was served and every acknowledged
  message came once. `faults` says what was not.
- `valid` is about the tool: it was never late nor short of processor. `doubts`
  says when. The counts of a run that is not valid are exact, its times are not
  the broker's.

Exit status: 0 both, 1 not `ok`, 2 the tool could not run, 3 `ok` but not `valid`.

## What to measure

Beside each of these, `probe --until-eof` says what the other clients feel.

1. A small load to compare with: `connect --clients 1000`, then 10,000.
2. Sessions: `connect --clients 100000 --subs 5 --persistent --hold 0`, and
   `connect --clients 1 --subs-on-one 10000 --prefix one`.
3. Live connections: `connect --clients 100000 --rate 4000 --hold 180`, with
   the Keep Alive and with `--keep-alive 0`.
4. Stored messages: `fill --stop-on-refusal` with more `--messages` than the
   broker holds, then `drain`.
5. Retained messages: `fill --retain --recipients 0 --topics 100000 --messages
   100000`, then `drain --filter` with one topic, a level of wildcard, and `#`.
6. All of it at once, then the broker stopped, started again and drained.

## Limits

The time of a client counts from when it was due by `--rate`. At most 256 are
between their connection and their last SUBACK (`--in-progress`): behind a
broker slower than the rate, a client also waits for its turn in the tool.
TCP without TLS, and no client has a Will. A refused CONNECT is not tried
again. On a busy machine a run is not `valid`. 100,000 clients need as many
descriptors on each side.
