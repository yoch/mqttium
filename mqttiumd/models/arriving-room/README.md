# The room of the packets that have arrived

`MArrivingRoom` models the memory of the packets from their first byte until the
core has admitted them. The code is in `net/room.rs`, which decides, and in
`net/intake.rs`, which counts. It is a TLA+ model of three connections at most.
It proves nothing of the Rust code and replaces none of its tests.

## The rule

1. **One account.** A packet counts from its first byte until the core has
   admitted it, or drops it. The answer to a long SUBSCRIBE or UNSUBSCRIBE then
   counts in its place, for its own length, until it has left. A packet that
   waits behind a publication counts the memory of its place there too
   (`Behind::places`), which the model leaves out: the shortest packets count
   nowhere else. Each connection has a little of its own, outside the account.
2. **The room is asked for once.** A packet that does not fit in what is left of
   that asks for its whole length, and is not read further without it: whoever
   has room can end. A packet of a few bytes takes no room and never waits: an
   acknowledgement without properties is one. So the first bytes of a packet are
   read whatever the connection holds, as many as tell whether it is one. A
   longer one asks for room as any packet does, whatever its type.
3. **One line, in order of arrival**, with one rank for each connection. A
   connection that ends leaves it at once, and the new first is looked at. The
   next connection of the same client inherits no rank.
4. **The shortage.** There is one when the free room, and what the store alone
   will give back, are less than what the first in the line needs. The store
   gives back every whole packet but in two cases, in which only the client
   can: all the places of its connection wait for a PUBREL, or its answers
   cannot leave because it does not read. This second case begins as soon as its
   socket takes no more, though the store has yet to answer: what others send to
   it fills the socket too. The store never gives back a long answer
   that has not left, and goes on with the packets beside it. The shortage is
   judged when the account changes, and when a connection enters one of these
   two cases, which moves no byte.
5. **In a shortage, the first in the line goes on past the limit**, whatever it
   waits for, one connection at a time: its turn. It reads two of the longest
   packets at most, in the time of one client. What it asks for meanwhile belongs
   to the turn, not to the line. The turn ends when the account is within the
   limit again, or when it holds none of the room any more. If it still asks for
   room then, it goes to the end of the line.
6. **When its two packets or its time are used up, the connection waits in its
   turn**, before all those of the line. It is closed only when nothing else can
   give room back: all the room that is held belongs to connections that wait
   for room, and whose packets and long answers wait for their client.
7. **In a shortage, a client that holds room in vain is closed** once it has
   had its time. The time runs only while somebody waits for room and the
   packets of the client, or its long answers, wait for it. It stops while the
   store has them, and while the connection waits for room, since the broker
   does not read it then. What is used of it stays used. It begins again only
   with a new room, when somebody waits again after nobody did, and when the
   connection leaves the line. The room of an acknowledgement begins nothing.
   Once it is over the client is closed at the next shortage.
8. **An end does not wait for its client.** When something of the connection
   waits for the client, it ends at once. If not, its input ends, the packet
   that was on its way is dropped, and the store takes what came before. All
   that it holds counts as coming back from then on, so nothing that the client
   does, or leaves undone, may keep it.
9. **A part of the room is a reserve for short packets.** A connection that
   lacks room, and holds little with its next packet, has it there at once, in
   the order of the short ones, wherever it is in the line. All that it holds is
   in the reserve, or nothing of it. Whoever waits leaves the reserve with what
   only its client gives back: that counts in the rest of the room from then on,
   past its limit if need be. The reserve is smaller by what has no place there,
   and nobody's turn lasts longer for it. The time of a client that holds some of the reserve is that
   of rule 7, and it is closed only when a short packet lacks what it holds.

## Why a turn

Without it (`mut-nobody-goes-past-the-limit`) two circles stop every
connection for ever, and no client is at fault:

- **a PUBREL behind a small PUBLISH** (`reach-a-pubrel-behind-a-small-publish`).
  Small packets count too. The whole packets of a connection wait for a place,
  the place waits for a PUBREL, and the PUBREL is behind a packet that waits for
  room;
- **clients blocked in their send** (`reach-a-circle-of-blocked-senders`). A
  client with one thread reads no answer before its send returns. The broker
  does not read it, for want of room, so no answer can leave and its whole
  packets stay. There is no PUBREL in this one.

A turn for those alone that wait for a PUBREL leaves the second circle
(`mut-a-turn-only-for-a-pubrel`). It also leaves the first in the line there for
ever beside QoS 2 clients that never pause: each of their turns reads as many
messages as it admits, and the account never goes down
(`mut-a-turn-only-for-a-pubrel-flows`).

A turn ends when the account is within the limit again, and for no other reason:

- not when one of its packets has been admitted. A connection that held small
  messages reads long ones in its turn. The small ones are admitted, the long
  ones stay. If the turn ended there, the next connection would do the same, and
  nothing would bound the sum (`mut-a-turn-ends-above-the-limit`);
- not only once one of its packets has been admitted too. The others may have
  given all their room back before. The connection would then use up its two
  packets within the limit, and be closed though room is free
  (`mut-a-turn-lasts-until-it-has-moved`).

It has one time besides, whatever it is given. The time of a client begins again
with each packet that has room. One that owes the reading of a long answer, and
sends a few bytes each time that its own is nearly over, would keep its turn
until these make two of the longest packets, which is days. All the others that
hold room are in the line then, where no time runs
(`mut-a-turn-has-no-time`, `repaired-a-turn-has-one-time`). That time is the one
of a client that sends what the turn was given, so no client that keeps to the
slowest rate is late for its second packet. One that waited for the store before
it sent more may be, and loses nothing by it if it has no more under way than
its places (`repaired-flows-whose-turn-is-late`,
`repaired-blocked-senders-whose-turn-is-late`).

## A PUBREL that waits for room

With properties, a PUBREL can be as long as any packet. If it took its room
without asking, each connection would pass the limit with one
(`mut-a-long-pubrel-does-not-ask`). So it asks, and may wait in the line while
the room is full of messages that wait for their client
(`reach-a-long-pubrel-in-a-full-room`). It needs no place of its own at the head
of the line: the turn is for the first one, whatever it waits for, so each
PUBREL passes when it comes to its place (`WhoSendsIsAdmitted`), and nobody is
closed for it.

This holds because no client has both whole messages that wait behind a PUBREL
and a PUBREL that waits for room. The first needs more messages under way than
the broker has places, which MQTT 5 forbids and MQTT 3.1.1 does not. The second
needs properties, which only MQTT 5 has. If one client did both, the PUBREL that
gives the room back could wait behind a connection that has used up its turn,
and that one would be closed (`reach-a-client-of-both-kinds-is-closed`). To read
PUBRELs first in the line would not change it: the turn is taken before the
PUBREL comes. For the same reason a connection does not ask for room to learn
what its next packet is: the short PUBREL of an MQTT 3.1.1 client would wait too
(`mut-a-short-pubrel-asks`).

Its room gives its client no new time. Otherwise a client that sends each PUBREL
at the last moment would keep the room of its whole packets for one time more
with each (`mut-a-long-pubrel-gives-a-new-time`). It would not even need an
exchange to end: the broker reads a PUBREL that ends nothing past a publication
that waits, answers it, and gives its room back.

**On TLS** nobody knows what a record holds before it is whole. One that has
begun, and that is longer than eight short acknowledgements, asks for room as a
packet does, and its room gives no new time either. So for the client that puts
a short PUBREL in a long record, that PUBREL asks: `LongPubrel` says which
clients do, whatever the reason. `repaired-long-pubrels` and
`repaired-long-pubrels-in-a-full-room` hold for them. The case of both kinds
above needs no properties there: a client of MQTT 3.1.1 can meet it. It is
closed then. A client beside it that sends at QoS 1, or that has no more
messages at QoS 2 than its places, is not, and has the room that it asks for
(`repaired-beside-clients-of-both-kinds`, `repaired-beside-them-at-qos2`). One
that has more at QoS 2 can be closed too, though its PUBRELs are short
(`reach-a-client-beside-them-is-closed`).

## A long answer

A SUBSCRIBE or an UNSUBSCRIBE of the longest packet has an answer of a third of
it. If the room came back whole once the request is served, a client that reads
nothing could have such an answer in each place of its output, outside every
account (`mut-an-answer-keeps-no-room`). So the answer keeps its part of the
room of its request. It asks for nothing: it is never longer than the request.

Nothing but the client gives this room back, though its packets are served:

- its time runs for an answer as for a packet. Otherwise the connection in turn
  waits for ever for a client that stopped
  (`mut-an-unread-answer-takes-no-time`);
- the answer says nothing of the other packets of the connection. The store has
  them, and gives their room back. If they counted as waiting for the client
  too, the connection in turn would be closed while a request is being served
  (`mut-an-unread-answer-holds-its-packets`), and a long one takes a while.

Such clients can fill the room alone (`reach-long-answers-fill-the-room`), some
with one more request in the line, some not. The first ones have their turn,
then their time. The others have their time. A client behind them has its
packets admitted (`repaired-behind-long-answers`).

## Messages that a client does not read

A client that publishes at QoS 1 also has subscriptions, and does not read what
others send to it. Its socket takes no more. Nothing of its own is written to
its output then: the answers to its packets are held back, each one keeps its
place, and the packets behind them stay
(`reach-packets-behind-unread-messages`). The store seems to have them, but each
answer that it gives stays too. If they counted as the store's, there would be
no shortage, so no turn, and nobody would be closed: the line would stop for
ever (`mut-what-waits-behind-unread-messages-is-the-stores`). So the refusal of
the socket decides, not the number of places that wait.

The cost is that such a connection counts as waiting for its client a little
early, while the store still has some of its packets.

An end that waits stops the line in the same way, since its room counts as
coming back (`mut-an-end-waits-for-its-client`). The client may stop reading
once its input has ended (`reach-an-end-behind-the-store`): the end has its own
time, and what the client reads makes it no longer.

## Short packets

The store may take long for a long packet: a SUBSCRIBE of many filters is served
in many steps. Nobody is at fault then and there is no shortage, so the line
stands behind it, and a short packet would wait as long
(`mut-a-short-packet-waits-for-the-long-ones`). With the reserve it has room
though the store never takes the long ones
(`repaired-short-packets-beside-slow-ones`), as long as the reserve is whole.

A connection of the reserve may begin a long packet while its short ones wait
for a PUBREL. It is not read as long as it waits in the line, so the PUBREL does
not come, and its place in the reserve would be held for as long
(`mut-whoever-waits-stays-in-the-reserve`). So it leaves the reserve
(`repaired-whoever-waits-leaves-the-reserve`):

- what has left it counts still. If the reserve were whole again at once,
  connections that leave it one after the other would pass any limit
  (`mut-the-reserve-forgets-what-has-left-it`);
- it is not among what the store gives back, even once the client has read and
  the store has it again. The first in the line would wait for it, others would
  leave the reserve meanwhile, and so on for ever. This takes three connections
  that leave it one after the other, beside the first in the line: too many
  states for a configuration, so a test alone shows it
  (`what_has_left_the_reserve_does_not_hold_the_line`). The cost is a turn given
  a little early.

What the connection in turn holds past the limit is not missing in the reserve:
its packets may take long too (`mut-a-turn-takes-from-the-reserve`).

**What the reserve does not give.** While the store keeps the long packets, those
that have left the reserve may be missing in all of it, and a short packet waits
then (`reach-a-short-packet-that-waits`). It waits for the long packets, or for
the turns of those that have left if there are none, and for nothing else
(`repaired-a-short-packet-that-waits`).

## When the others never pause

The end of a turn gives the room to all, and the others can fill it again before
the connection that had the turn has a packet admitted
(`reach-the-others-fill-it-again`). It asks for more room then, and waits once
more. This does not go on for ever:

- each time that a connection waits, each of the others passes before it once at
  most, with one packet, or with the two longest of its turn. What it asks for
  next puts it behind;
- each wait ends with a packet that has room, and no more than what the client
  has under way can come before the PUBREL that frees a place.

The reserve changes nothing here: what the short packets take of it was never
for the one that waits.

So what the others are given while a connection waits is bounded, until one of
its own packets is admitted (`TheOthersPassABoundedPart`), and one is
(`WhoSendsIsAdmitted`). Both come from the order of the line alone. If a packet
that fits takes the free room while others wait, a long packet beside short ones
that never pause is never admitted (`mut-whoever-fits-passes`,
`mut-whoever-fits-passes-for-ever`).

## When two packets are not enough

A turn can use up its two packets though its client does all it can. The
messages of a QoS 2 client that never pauses are admitted one after the other,
but a long packet of another client is on its way and holds the room, so the
account stays above the limit. To close the connection at that moment would be
wrong (`mut-two-packets-in-vain-close-at-once`): the other packet ends, or its
client has had its time.

So the connection waits. Nobody has room meanwhile, and a connection outside the
line can only ask for room, and so go in the line, or give some back: the room
held outside the line only shrinks (`TheWaitOfATurnIsBounded`). What is there
moves within the time of one client, or with the store. The bound holds because
that time does not begin again each time the packets begin to wait for their
client: one that sends a PUBREL at the last moment would have a new time for
each of its packets (`mut-a-time-begins-again-at-each-wait`).

**A known cost.** If all the room is held by QoS 2 clients that never pause, and
that have more messages under way than their places can bring to their PUBREL,
nothing moves, and the connection in turn is closed though its client does all
it can (`reach-an-honest-client-is-closed`). One is closed, then the line is
looked at again. The same holds for clients that read no answer before their
send returns, once their long answers hold all the room and each of them has
more than two long packets still to send
(`reach-a-client-that-reads-late-is-closed`).

## Properties

| Property | Meaning |
| - | - |
| `OneRankEach` | Whoever asks for room is in the line once, or goes on in its turn. |
| `WhoHasRoomCanEnd` | A packet that has room has all its room. |
| `AnEmptyTurnIsOver` | The connection in turn holds some of the room, the reserve not counted. |
| `AllTheRoomComesBack` | The account is what the connections hold, whatever ended. |
| `WithinTheLimit` | The limit is passed only by what the connection in turn has read, or had taken out of the reserve. |
| `TheWorstSum` | The limit is passed by two of the longest packets at most. |
| `AllThatIsHeldIsBounded` | So is all that the broker has of them, with the long answers that nobody reads. |
| `OnlyWhatGoesOnIsInTheReserve` | The reserve holds short packets alone, and of a connection that waits only what the store gives back. |
| `NobodyIsWronged` | When somebody is closed there is a shortage, and it is a client that did nothing in its time, or the connection in turn while no room can come back otherwise. |
| `NobodyIsClosedInVain` | No client that does all it can is closed. Checked where no client has more messages under way than its place and its turn can bring to an end. |
| `NobodyElseIsClosedInVain` | Beside clients that have more under way than that, and whose PUBRELs ask for room, no other client is closed so, if it sends at QoS 1, or no more at QoS 2 than its places. |
| `OneTimeForEachRoom` | However a client goes about it, its packets wait for it no longer than its time for each room that it has while somebody waits. |
| `OneTimeForATurn` | A client keeps its turn for the time of a turn and that of its last packet, whatever it sends. |
| `NobodyIsMissed` | What can be done for those that wait is about to be done. |
| `TheWaitOfATurnIsBounded` | While the connection in turn waits, the room taken only shrinks, and so does the part held outside the line. |
| `TheOthersPassABoundedPart` | While a connection waits for room, the others are given a bounded part of it until one of its own packets is admitted: for each message that its client has under way, two of the longest packets for each other connection. |
| `WhoWaitsIsServed` | Whoever asks for room has some in the end, if the store answers. |
| `WhoIsShortIsServed` | A short packet that waits has room in the end, though the store never takes the long ones (`Slow`), unless what has left the reserve is missing there for as long. |
| `WhoSendsIsAdmitted` | A client that sends without a pause has its packets admitted for ever, though the others never pause. |
| `NobodyHoldsInVain` | No client keeps for ever the room of a packet that it does not end while others wait. |

The last four are liveness properties, under weak fairness of what the broker,
the store and the clients that are not silent do. Fairness is strong for the
time of a silent client, since what is used of it stays used, and for its end,
since the shortages come and go.

## Correspondence

The tests are in `net/room_tests.rs`, `net/intake_tests.rs` and
`runtime_tests/arriving_room.rs`.

| Model action | Rule | In the code | Replay |
| - | - | - | - |
| `Read` | 1, 2, 3, 5 | the transport has the length of the next packet: the parser asks for room, in the line or in its turn, or goes on | `a_long_packet_asks_once_for_its_whole_length` (`mut-the-room-comes-as-the-packet-grows`); `a_pubrel_with_long_properties_asks_for_room` (`mut-a-long-pubrel-does-not-ask`); `a_short_pubrel_is_read_though_the_room_is_short` (`mut-a-short-pubrel-asks`); `one_connection_at_a_time_goes_past_the_limit` (`mut-a-turn-asks-in-the-line`) |
| `Arrive` | 2 | the last byte of the packet comes, and it goes in the lane towards the core; a PUBREL passes the publication that waits for its place (`Peer::overtakes_deferred`) | `a_long_packet_asks_once_for_its_whole_length`; `long_pubrels_in_a_full_room_all_pass` |
| `Serve` | 3 | the first in the line has room, and its transport is woken | `the_line_goes_on_when_its_first_leaves` (`mut-the-new-first-is-not-looked-at`); `the_line_goes_on_when_its_first_leaves` (`mut-whoever-fits-passes`); `a_long_message_passes_among_short_ones_that_never_pause` (`mut-whoever-fits-passes-for-ever`) |
| `Turn` | 5 | the first in the line goes past the limit | `clients_blocked_in_their_send_all_go_on` (`mut-nobody-goes-past-the-limit`, `mut-a-turn-only-for-a-pubrel`); `a_long_message_passes_beside_qos2_flows_that_never_pause` (`mut-a-turn-only-for-a-pubrel-flows`); `one_connection_at_a_time_goes_past_the_limit` (`mut-two-turns-at-once`) |
| `Lend` | 9 | the first of the short packets has room in the reserve, and its transport is woken | `a_short_packet_does_not_wait_for_long_ones` (`mut-a-short-packet-waits-for-the-long-ones`, `mut-a-long-packet-enters-the-reserve`); `a_full_reserve_serves_short_packets_in_their_order` (`mut-the-reserve-does-not-come-back`); `whoever_waits_for_a_long_packet_leaves_the_reserve` (`mut-whoever-waits-stays-in-the-reserve`); `what_has_left_the_reserve_is_missing_there_until_a_long_packet_ends` (`mut-the-reserve-forgets-what-has-left-it`); `what_has_left_the_reserve_does_not_hold_the_line`; `a_turn_leaves_the_reserve_to_the_short_packets` (`mut-a-turn-takes-from-the-reserve`) |
| `Lateness` | 5 | the time of the turn is over | `a_turn_has_one_time` (`mut-a-turn-has-no-time`); `a_slow_client_sends_two_packets_in_its_turn` |
| `TooMuch` | 6 | the two packets are used up, or the time of the turn, and no room can move | `a_turn_waits_for_a_long_packet_of_another_client` (`mut-two-packets-in-vain-close-at-once`); `a_turn_waits_for_a_request_that_the_store_has_beside_an_unread_answer` (`mut-an-unread-answer-holds-its-packets`); `one_client_is_closed_when_no_room_can_move` |
| `Admit` | 1, 5 | the core admits the message: its room goes back, but for what the answer to a request keeps | `a_turn_ends_within_the_limit_and_for_no_other_reason` (`mut-a-turn-ends-above-the-limit`, `mut-a-turn-lasts-until-it-has-moved`); `an_unread_answer_keeps_its_room_until_it_has_left` (`mut-an-answer-keeps-no-room`) |
| `Commit` | 4 | the store has the message, and its answer leaves; a QoS 2 place waits for the PUBREL from there on | `a_connection_that_waits_for_its_client_wakes_the_first_of_the_line`, `the_last_pubrec_wakes_the_first_in_the_line` (`mut-a-wait-for-a-client-asks-no-look`) |
| `Fill` | 4 | the output of the client is full | `an_output_that_becomes_full_wakes_the_first_in_the_line`; `packets_that_wait_for_their_client_are_not_those_of_the_store` (`mut-what-waits-for-its-client-is-the-stores`); `a_slow_store_is_no_shortage` |
| `Answer` | 4 | the client reads an answer, and sends its PUBREL or its next message; a long answer that has left gives its room back | `a_pubrel_behind_a_small_publish_is_read`; `an_unread_answer_keeps_its_room_until_it_has_left` |
| `Pass`, `Over` | 7 | the time of the client passes, and is over | `a_late_store_uses_nothing_of_the_time_of_a_client` (`mut-a-time-runs-while-the-store-has-them`); `only_the_time_of_a_client_that_can_act_is_used` (the same, `mut-a-time-runs-in-the-line`, `mut-a-time-begins-again-at-each-wait`, `mut-a-time-begins-again-at-each-shortage`); `a_long_pubrel_gives_no_new_time`, `a_long_pubrel_that_waited_gives_no_new_time` (`mut-a-long-pubrel-gives-a-new-time`); `a_client_that_reads_no_long_answer_is_closed_in_a_shortage` (`mut-an-unread-answer-takes-no-time`) |
| `Refuses` | 4 | the socket takes no more, and the transport says so to the room | `an_answer_that_cannot_leave_wakes_the_first_in_the_line` (`mut-what-waits-behind-unread-messages-is-the-stores`); `clients_that_read_too_little_leave_the_room_to_the_others` |
| `Takes` | 4 | the client has read, and the answers that were held back leave | `an_answer_that_cannot_leave_wakes_the_first_in_the_line` |
| `Close` | 7, 8 | the client is closed, at once: something waits for it, or the store has nothing of it | `a_silent_client_is_closed_and_a_slow_one_is_kept`; `a_slow_client_is_kept_without_a_shortage` (`mut-the-end-of-its-time-closes-it`) |
| `EndsLater` | 8 | the client is closed: its input ends, and the store takes what came before | `an_end_for_room_comes_behind_what_the_store_takes` (`mut-an-end-waits-for-its-client`) |
| `Gone` | 8 | the store has taken it all, or the time of the end is over | `an_end_for_room_gives_no_new_time_to_a_client_that_reads` (`mut-an-end-waits-for-its-client`); `a_client_that_does_not_read_ends_at_once_for_room_as_one_that_sends_no_more` |
| `Leave` | 3 | the connection ends or is taken over, and gives back all it has, with the room that comes at that moment | `a_connection_that_ends_gives_all_its_room_back` (`mut-an-end-keeps-the-room`) |
| `Rest` | - | nobody sends any more | - |

## What is not here

- Durations: how long the time of a client is, and that it is longer for a long
  packet. A client that does all it can is taken to do it in time. In most
  configurations a turn has no time (`Late`).
- The packets that fit in what a connection has of its own. They take no room,
  and pass whoever waits for some.
- The places of a client, which are one here, and a lane that is full.
- That no more connections are closed than the first in the line needs is only
  said by the shortage, which is judged again after each one. That a message
  which was acknowledged is kept belongs to the store.
- What a read takes past the end of a packet, and the bytes of a packet that
  come before its length is known. Those of a packet that waits for room do not
  move, whatever the store does. Until the transport takes them, neither the
  store nor the client gives them back, so a shortage may be seen a little early:
  a turn then begins too soon, within its bound.
- The reads under way at the moment when the room lacks. Each thread that reads
  may pass the limit by one read.
- What is read ahead while nobody waits. What a connection has in the reserve
  goes to the rest of the room then, so that no more is read ahead than there
  is room for.
- A PUBLISH at QoS 0, a SUBSCRIBE and an UNSUBSCRIBE with a short answer: the
  store gives their room back as it does that of a PUBLISH at QoS 1 that is
  answered.
- An output that is full of long answers. The next request waits then, as any
  packet behind a full output.
- The time that a client has to take what is written to it. It is another one,
  and an unread answer alone does not make it run while the broker leaves
  unread what the client sends: the client may be blocked there.
- CONNECT, which has a counter of its own and never waits.
- A grant that meets the end of its connection. The model makes each of them in
  one step: a test of the lock must show it.
- A store that never answers. Then whoever waits is not served, and nobody is
  closed for it.
- PUBRELs that end nothing. In the model each one ends an exchange. One that
  ends nothing takes its room and gives it back, and no time begins with it.
- Long answers, or messages at QoS 2, of a client that does not read what others
  send to it either. Each case is here alone.
- How long an end may take: only that it comes whatever the client does.
