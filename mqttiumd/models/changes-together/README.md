# changes-together

The subscription changes of several clients are with the store together, and one
commit takes several of them. `MChangesTogether` says what each command may name,
what the owner may conclude from an answer, and who waits for whom;
`MChangesWithoutPause` says that nobody waits for ever. They are TLA+ models of a
few clients. They prove nothing of the Rust code and replace none of its tests.
While its `applies_to` is `proposed`, the tests that its rows name are to be
written.

## The rule

1. **A change names the subscriptions of its own session.** It carries the number
   of all the subscriptions too, which every change moves by one. The store
   refuses it only if it has not reached that number, and no longer because others
   have moved it. A publication still names the present number: its receivers were
   chosen among all the subscriptions.
2. **Each change is judged on what those before it have left,** in the same commit
   too: no limit is passed because two changes were counted at the same time.
3. **One change of a client at a time.** The next one waits for its answer.
4. **The owner keeps the highest number.** The answers of one commit come in order,
   but one that was asked for again may be older than those already taken. It is
   compared with the number held when the change was sent.
5. **A publication waits until no change is in flight,** and so does whatever else
   names the present number, or would move it unseen.
6. **A change never passes a publication that waits.** One that comes later goes
   behind it, or a flow of changes would hold it for ever
   (`mut-change-passes-a-publication`). It may pass a change of another client, which
   waits for its own client only: else one client that sends two SUBSCRIBEs in a row
   would hold everybody.

## Why the number is not compared any more

A change that must name the *present* number is refused as soon as another one goes
before it in the lane (`mut-only-the-present-number`). It could name the number that
those before it will leave. Then one refusal, for want of room, makes all those
behind it wrong: they are refused, and did nothing (`mut-names-the-number-to-come`).

## An answer that comes late

The outcome of a commit may be unknown. The store has the group whole, or has nothing
of it. Each command is then asked for alone, and those of the next commit may be
answered first (`reach-older-answer`):

1. client 1 subscribes, and the outcome of the commit is unknown;
2. client 2 subscribes, and is answered: the number is 2;
3. the receipt of client 1 says that its change was stored, and left the number 1.

If the owner took that number, the next publication would be refused
(`mut-lowers-the-number`). If it compared it with the number held now, it would take
a true answer for a contradiction, and stop
(`mut-compares-with-the-number-held`). If client 1 had two changes in flight, the
older one could be applied last: the owner would hold a subscription that the store
has not (`mut-two-of-one-client`).

## Flows without pause

`MChangesWithoutPause` has three clients that subscribe and two that publish, none
of which ever stops. It keeps the rules of the line, and nothing of the store but its
answers. **Neither flow holds the other for ever.**

- *A publication that waits* has a fixed number of changes before it: those with the
  store, and those ahead of it in the line. No later one joins them. Without that
  rule, two clients that take turns are enough to hold it for ever: a change is always
  in flight (`mut-change-passes-a-publication`).
- *A change that waits* is behind a fixed number of packets too. A publication that
  comes later finds a change in flight, and goes behind it in the line. What must hold
  is that the line is tried before what is new, or a new change could take each free
  place first (`mut-new-before-the-line`).

## Properties

| Property | Meaning |
| - | - |
| `NobodyPaysForAnother` | A change is refused because it is itself too much, or because it was never executed. |
| `WithinThePlaces` | The store never holds more subscriptions than its limit. |
| `NoPublicationIsLost` | A publication is stored for the subscribers that the store has at that moment. |
| `NoContradiction` | The owner never takes a true answer for a contradiction. |
| `TheyAgree` | Once no change is in flight, the owner knows the subscriptions and the number of the store. |
| `NoChangePassesAPublication` | Only the changes that came before a publication go before it. |

| `EveryPublicationGoes`, `EveryChangeGoes` | A packet that waits leaves the line, though the others never stop. |

In `MChangesTogether` the clients send a fixed number of packets and no deadlock is
allowed: every packet is served in the end, whatever fails.

## What the model leaves out

- The session commands and the Wills, which never go beside a change either. What
  goes first between them is the model of the turns (`MChangeTurn`, in
  `lifecycle-batch`).
- The retained messages of a SUBSCRIBE. They are chosen by its own command, from the
  subscriptions of its own session; no retained message goes to the store beside a
  change, as no publication does.
- The rights. They are judged when the packet enters the core, and when a
  subscription is applied.
- A client with several subscriptions, and the limit of each client: that limit is
  judged by the same command, alone in flight for its client.

## Running

From `mqttiumd/`:

```bash
python models/check_models.py
python ../tools/formal/run_tlc.py --models-dir models/changes-together
```

## Correspondence

| Model action | Rule | In the code | Replay |
| - | - | - | - |
| `ChangeComes` | 3, 6 | `Owner::plan_pubsub_packet`: a SUBSCRIBE or an UNSUBSCRIBE goes, or is handed back and waits in the line (`Runtime::defer`) | to be written with the code |
| `PublicationComes` | 5 | `Owner::routes_may_move` | to be written with the code |
| `HeadGoes` | 3, 5 | the packets that wait are tried again at an answer, the oldest first (`Runtime::pop_selected_input`) | to be written with the code |
| `TakeAnswer` | 4 | `Owner::plan_pubsub_result`, `Change::ControlEnd` | to be written with the code |
| `Commit` | 1, 2 | the writer's group; `route_updates` (SQLite), `plan_routes` (memory and log) | to be written with the code |
| `CommitOfUnknownOutcome` | none | `apply_group` answers `PendingOrUnknown` for each member | to be written with the code |
| `Resolve` | none | `Owner::plan_pubsub_deadline` emits `ResolveAndFence` | to be written with the code |
| `Done` | none | nothing is left | none |
| `Comes` | 3, 6 | as `ChangeComes` and `PublicationComes` | to be written with the code |
| `Answered` | 4 | as `TakeAnswer`: the answer frees a place, then the line is tried first (`Runtime::retry_deferred`) | to be written with the code |
