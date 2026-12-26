# changes-together

The subscription changes of several clients are with the store together, and one
commit takes several of them. `MChangesTogether` says what each command may name,
what the owner may conclude from an answer, and who waits for whom;
`MChangesWithoutPause` says that nobody waits for ever. They are TLA+ models of a
few clients. They prove nothing of the Rust code and replace none of its tests.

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
   compared with the number held when the change was sent. It is above the present
   number by no more than the changes in flight, itself included.
5. **What names the present number, or would move it unseen, waits until no change is
   in flight:** a publication that is stored, the page of a Will, the end of a session
   with subscriptions. The other session commands wait for no change, and no change waits
   for them.
6. **A group closes as soon as something waits for its end.** From then on no change
   goes, neither a new one nor one of the line, until the last one in flight is
   answered. It does not matter what waits, nor where: in the
   line (a publication, a retained message sent again, a message at QoS 0 for a client
   whose change is in flight) or outside it (the read of the Wills, or the end of a
   session with subscriptions, whether its connection ended, a CONNECT asks for a new
   session, or it is sent again). What was told to wait counts; no list of them is
   kept, so none can be forgotten. Two waits do not count: a change that waits for the
   change of its own client, or for a place among those in flight. Else one client that
   sends two SUBSCRIBEs in a row would hold everybody.
7. **What waits outside the line goes before the next group.** The line is tried first
   when an answer comes, and its head may be a change. That change gives way once, to
   all those that are ready together, then it goes.
8. **Only what is ready counts, in 6 and in 7:** what would go at once if no change were
   in flight, and no other session command. An end may wait for a place among those that
   are to be sent again, and nobody knows for how long. So a command asks for the end of
   the changes last, after all that it needs.
9. **The owner has room for every answer.** Before it sends a change, it counts the
   subscriptions that those in flight add, and never what they remove. If the change
   does not fit while others are in flight, it waits for their end, as in 5. It is
   refused only when nothing in flight may still free a place.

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

The room of the owner needs such an answer too. The store takes a removal, then a new
subscription in its place. If the second answer comes first, the owner holds one too
many, and its table has no row for it. So a place that a change in flight frees is not
counted (`mut-counts-what-leaves`), and what those in flight add is
(`mut-forgets-those-in-flight`). But a client must not be refused for a place that is
about to be free, as it is not today (`mut-refused-beside-one-that-leaves`).

## Flows without pause

`MChangesWithoutPause` has three clients that subscribe, two that publish, and two
that wait outside the line. None of them ever stops. It keeps the rules of the line, and
nothing of the store but its answers. **No flow holds another for ever.**

- *What waits for the end of the changes* has a fixed number of them before it: those
  with the store, and those ahead of it in the line. Without rule 6, two clients that
  take turns are enough to hold it for ever, as a change is always in flight
  (`mut-never-closes`, `mut-only-the-line-counts`). It is not enough to stop the new
  changes: they feed the line, whose changes would go on past what waits outside it
  (`mut-only-new-ones-stop`). Without rule 7, the
  changes of the line follow each other before what is outside
  (`mut-the-head-does-not-give-way`).
- *What waits outside may wait for something else too*, and nobody knows for how long.
  A change that let it go first until it is gone could wait for ever
  (`mut-waits-for-what-is-not-ready`). So could one that gives way each time that
  something is ready (`mut-always-gives-way`). A group that closed for it would take
  nobody forward: the changes would go one after the other again.
- *A change that waits* is behind a fixed number of packets too. A publication that
  comes later finds a change in flight, and goes behind it in the line. What must hold
  is that the line is tried before what is new, or a new change could take each free
  place first (`mut-new-before-the-line`).

## Properties

| Property | Meaning |
| - | - |
| `NobodyPaysForAnother` | A change is refused, by the store or by the owner, because it is itself too much, or because it was never executed. |
| `WithinThePlaces` | The store never holds more subscriptions than its limit. |
| `NoPublicationIsLost` | A publication is stored for the subscribers that the store has at that moment. |
| `NoContradiction` | The owner never takes a true answer for a contradiction. |
| `TheyAgree` | Once no change is in flight, the owner knows the subscriptions and the number of the store. |
| `TheOwnerHasRoom` | The owner has a row for every answer, in whatever order they come. |
| `NoChangePassesWhatWaits` | No change goes beside those whose end something waits for. |
| `EveryPublicationGoes`, `EveryChangeGoes`, `EveryOutsiderGoes` | What waits goes in the end, though the others never stop. What waits outside the line goes if it is ready from some moment on. |

In `MChangesTogether` the clients send a fixed number of packets and no deadlock is
allowed: every packet is served in the end, whatever fails.

## What the model leaves out

- What the session commands and the Wills do once it is their turn, and what goes first
  between them: `MWillsBesideChanges`, in `wills-together`. Here they are only what waits
  outside the line. No session begins, ends or is taken over beside a change.
- A publication sent again after a fence: it names a new number, so it waits as in 5.
- A publication in the line that waits for a receipt. It holds those behind it, as
  today; the new changes go meanwhile, and it closes the group when it is ready.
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
| `ChangeComes` | 3, 6, 9 | `Owner::plan_pubsub_packet`: a SUBSCRIBE or an UNSUBSCRIBE goes, or is handed back and waits in the line (`Runtime::defer`) | `the_changes_of_sixty_four_clients_go_together`, `a_client_has_one_change_with_the_store_at_a_time` (`mut-two-of-one-client`), `a_change_that_does_not_fit_beside_the_others_waits` (`mut-forgets-those-in-flight`), `a_row_about_to_be_free_is_waited_for` (`mut-counts-what-leaves`) |
| `PublicationComes` | 5 | `Owner::routes_at_rest` | `a_group_closes_for_what_waits_for_its_end` (`mut-publication-goes-beside`), `a_message_at_qos0_passes_the_changes_of_others` |
| `HeadGoes`, `HeadIsTold` | 3, 5, 6 | the packets that wait are tried again at an answer, the oldest first (`Runtime::pop_selected_input`) | `a_new_change_does_not_take_the_place_of_one_that_waits` (`mut-new-before-the-line`), `a_retained_message_sent_again_goes_among_changes_without_pause` (`mut-never-closes`) |
| `TakeAnswer` | 4 | `Owner::plan_pubsub_result`, `Change::ControlEnd` | `an_older_answer_moves_no_number_back` (`mut-lowers-the-number`), `a_number_that_no_change_can_leave_is_a_contradiction` |
| `Commit` | 1, 2 | the writer's group; `route_updates` (SQLite), `plan_routes` (memory and log) | `a_group_of_changes_stops_at_the_limit_of_the_subscriptions` (`mut-only-the-present-number`, `mut-judged-before-the-group`), `the_limit_of_one_client_holds_in_a_group`; `the_subscriptions_of_twelve_clients_share_one_commit` |
| `CommitOfUnknownOutcome` | none | `apply_group` answers `PendingOrUnknown` for each member | `each_change_of_a_commit_without_answer_is_asked_for` |
| `Resolve` | none | `Owner::plan_pubsub_deadline` emits `ResolveAndFence` | `each_change_of_a_commit_without_answer_is_asked_for` |
| `Done` | none | nothing is left | none |
| `ComesOutside`, `OutsiderIsTold`, `GoesOutside` | 6, 7, 8 | what is refused outside the line because a change is in flight: the ends of sessions with subscriptions (`Owner::no_change_in_flight`), and those of them that wait for the choice (`Runtime::lifecycle_plan`, `LifecycleQueue::route_change_waits`); an end sent again | `a_connect_that_ends_a_session_goes_among_changes_without_pause` (`mut-only-the-line-counts`), `a_connect_that_waits_for_a_place_does_not_part_the_changes` (`mut-waits-for-what-is-not-ready`) |
| `HeadGivesWay` | 7, 8 | `Runtime::head_lets_others_go`, once for each group (`others_went`); an end sent again waits at the head of the line, before every change | `a_session_end_sent_again_goes_among_changes_without_pause` (`mut-the-head-does-not-give-way`), `a_change_gives_way_once_to_clients_that_connect_without_pause` (`mut-always-gives-way`), `a_client_that_waits_does_not_part_the_changes_of_the_line` |
| `ReadinessTurns` | 8 | what else the end needs: a place among the ends that are to be sent again, a receipt | `a_connect_that_waits_for_a_place_does_not_part_the_changes` |
| `Comes` | 3, 6 | as `ChangeComes` and `PublicationComes` | as `ChangeComes` and `PublicationComes` |
| `Answered` | 4 | as `TakeAnswer`: the answer frees a place, then the line is tried first (`Runtime::retry_deferred`) | as `TakeAnswer` and `HeadGoes` |
