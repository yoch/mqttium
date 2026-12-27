//! Where the messages of a session are, and how long it lasts: in memory if it
//! ends with its connection, in the store otherwise. A restart, and the return of
//! each client, show what was kept.
#![cfg(feature = "test-hooks")]
use super::session_bounds::{SECOND, START, arm_recovered, connected, reading};
use super::*;
use crate::session_time::testing::FakeClock;
use std::collections::BTreeMap;

const MOST: u32 = u32::MAX;

#[derive(Clone, Copy, Debug)]
enum End {
    Lost,
    /// DISCONNECT, with a Session Expiry Interval of its own or not.
    Disconnects(Option<u32>),
    /// Another connection with the same CONNECT, which is lost.
    TakenOver,
    /// The broker ends first.
    Stays,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Lasts {
    No,
    Seconds(u64),
    Forever,
}

/// A client that connects with these, after a session that was kept or not.
#[derive(Clone, Copy, Debug)]
struct Case {
    level: u8,
    clean: bool,
    expiry: Option<u32>,
    after_kept: bool,
    end: End,
    /// Its messages are in the store.
    stored: bool,
    lasts: Lasts,
}

fn cases() -> Vec<Case> {
    use End::{Disconnects, Lost, Stays, TakenOver};
    use Lasts::{Forever, No, Seconds};
    let mut cases = Vec::new();
    let mut add = |(level, expiry), (clean, after_kept), stored, ends: &[(End, Lasts)]| {
        cases.extend(ends.iter().map(|&(end, lasts)| Case {
            level,
            clean,
            expiry,
            after_kept,
            end,
            stored,
            lasts,
        }));
    };
    let every = |lasts| [Lost, Disconnects(None), TakenOver, Stays].map(|end| (end, lasts));
    for after_kept in [false, true] {
        add((4, None), (true, after_kept), false, &every(No));
        add((4, None), (false, after_kept), true, &every(Forever));
        for expiry in [None, Some(0)] {
            add((5, expiry), (true, after_kept), false, &every(No));
            // It has the messages of the session that it resumes.
            add((5, expiry), (false, after_kept), after_kept, &every(No));
        }
        for clean in [false, true] {
            let ten = [
                (Lost, Seconds(10)),
                (TakenOver, Seconds(10)),
                (Disconnects(None), Seconds(10)),
                (Disconnects(Some(0)), No),
                (Disconnects(Some(MOST)), Forever),
            ];
            add((5, Some(10)), (clean, after_kept), true, &ten);
            add((5, Some(MOST)), (clean, after_kept), true, &every(Forever));
            let shorter = (Disconnects(Some(10)), Seconds(10));
            add((5, Some(MOST)), (clean, after_kept), true, &[shorter]);
        }
    }
    cases
}

impl Case {
    /// Its topic brings it messages once its first connection has ended.
    fn still_receives(&self) -> bool {
        self.lasts != Lasts::No && !(self.clean && matches!(self.end, End::TakenOver))
    }

    fn connect(&self, client_id: &str) -> codec::Connect {
        let mut body = [
            &b"\0\x04MQTT"[..],
            &[self.level, u8::from(self.clean) << 1, 0, 0],
        ]
        .concat();
        if self.level == 5 {
            let interval = self.expiry.map(u32::to_be_bytes);
            body.push(interval.map_or(0, |_| 5));
            body.extend(
                interval
                    .into_iter()
                    .flat_map(|bytes| [&[0x11], &bytes[..]].concat()),
            );
        }
        body.extend([0, u8::try_from(client_id.len()).unwrap()]);
        body.extend(client_id.as_bytes());
        match codec::decode(0x10, &body, BOUNDS) {
            Ok(Packet::Connect(connect)) => connect,
            other => panic!("{other:?}"),
        }
    }

    fn subscribe(&self, topic: &[u8]) -> Vec<u8> {
        let none = &[0][..usize::from(self.level == 5)];
        [&[0, 1], none, &[0, 2], topic, &[1]].concat()
    }
}

/// The topic of the case `index`: two letters.
fn topic(index: usize) -> [u8; 2] {
    [index / 26, index % 26].map(|letter| b'a' + u8::try_from(letter).unwrap())
}

/// The payload of the next message, and DUP.
fn message(runtime: &mut Runtime<'_>, client: &mut TcpStream) -> (u8, bool) {
    let (first, body) = served_frame(runtime, client);
    assert_eq!(first & 0xf7, 0x32, "a message at QoS 1");
    (*body.last().unwrap(), first & 8 != 0)
}

/// How many messages the store has for each client.
fn rows(directory: &Path) -> BTreeMap<String, i64> {
    let store = rusqlite::Connection::open_with_flags(
        directory.join("store.sqlite"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let mut rows = store
        .prepare(
            "SELECT CAST(client_id AS TEXT), count(*) FROM obligations \
             JOIN sessions ON target = id GROUP BY client_id",
        )
        .unwrap();
    let rows = rows.query_map([], |row| Ok((row.get(0)?, row.get(1)?)));
    rows.unwrap().map(Result::unwrap).collect()
}

/// `client` publishes `payload` for the case `index`. Returns whether somebody
/// gets it.
fn publishes(
    runtime: &mut Runtime<'_>,
    (generation, client): &mut (ConnectionGeneration, TcpStream),
    index: usize,
    payload: u8,
) -> bool {
    let body = [&[0, 2], &topic(index)[..], &[0, 1, 0, payload]].concat();
    runtime.packet(*generation, 0x32, body).unwrap();
    let (first, answer) = served_frame(runtime, client);
    assert_eq!((first, &answer[..2]), (0x40, &[0, 1][..]));
    answer.get(2) != Some(&0x10)
}

#[test]
fn the_messages_of_a_session_are_where_it_lasts() {
    let directory = Directory::new();
    let clock = Arc::new(FakeClock::new(reading(START)));
    let cases = cases();
    let run = |test: &mut dyn FnMut(&mut Runtime<'_>, &Path)| {
        let writer = TestWriter::Single(clock.clone());
        let hooks = Hooks::default();
        with_runtime_at(
            &directory.0,
            512,
            256,
            writer,
            hooks,
            |runtime, directory| {
                test(runtime, directory);
            },
        );
    };
    let id = |index: usize| format!("client-{index}");
    run(&mut |runtime, directory| {
        let (publisher, sending, _) = connected(runtime, connect_packet(b"publisher"));
        let publisher = &mut (publisher, sending);
        // Those that stay hold their end until the broker has ended.
        let mut stay = Vec::new();
        for (index, case) in cases.iter().enumerate() {
            let ends = |runtime: &mut Runtime<'_>, generation| {
                until(runtime, |r| {
                    !r.peers.contains_key(&generation)
                        && !r.owner.session_status().lifecycle_pending
                        && r.closing_facts() == 0
                        && r.lifecycle_inflight.is_empty()
                });
            };
            let name = id(index);
            if case.after_kept {
                let (kept, _client, _) = connected(runtime, connect_packet(name.as_bytes()));
                runtime.close(kept, "test_lost").unwrap();
                ends(runtime, kept);
            }
            let (mut generation, mut client, connack) = connected(runtime, case.connect(&name));
            let resumed = case.after_kept && !case.clean;
            assert_eq!(connack[0] == 1, resumed, "{case:?}");
            runtime
                .packet(generation, 0x82, case.subscribe(&topic(index)))
                .unwrap();
            assert_eq!(served_frame(runtime, &mut client).0, 0x90, "{case:?}");
            assert!(publishes(runtime, publisher, index, 1), "{case:?}");
            assert_eq!(message(runtime, &mut client), (1, false), "{case:?}");
            let in_memory = runtime.owner.runs_exchanges(generation).is_some();
            assert_eq!(in_memory, !case.stored, "{case:?}");
            let row = rows(directory).get(&name).copied();
            assert_eq!(row, case.stored.then_some(1), "{case:?}");
            match case.end {
                End::Lost => runtime.close(generation, "test_lost").unwrap(),
                End::Disconnects(expiry) => {
                    let expiry = expiry.map(u32::to_be_bytes);
                    let body = expiry.map(|bytes| [&[0, 5, 0x11], &bytes[..]].concat());
                    let body = body.unwrap_or_default();
                    runtime.packet(generation, 0xe0, body).unwrap();
                }
                End::TakenOver => {
                    let former = generation;
                    let again = connected(runtime, case.connect(&name));
                    (generation, client) = (again.0, again.1);
                    ends(runtime, former);
                    // MQTT-3.1.2-4 and -6: the session goes on, unless a clean
                    // one is asked for, or it ended with the first connection.
                    let goes_on = !case.clean && case.lasts != Lasts::No;
                    assert_eq!(again.2[0] == 1, goes_on, "{case:?}");
                    if goes_on {
                        assert_eq!(message(runtime, &mut client), (1, true), "{case:?}");
                    }
                    runtime.close(generation, "test_lost").unwrap();
                }
                End::Stays => {
                    let got = publishes(runtime, publisher, index, 2);
                    assert!(got, "{case:?}");
                    assert_eq!(message(runtime, &mut client), (2, false), "{case:?}");
                    stay.push(client);
                    continue;
                }
            }
            ends(runtime, generation);
        }
        for (index, case) in cases.iter().enumerate() {
            if !matches!(case.end, End::Stays) {
                let kept = publishes(runtime, publisher, index, 2);
                assert_eq!(kept, case.still_receives(), "{case:?}");
            }
        }
    });
    // The messages that the store has for those whose sessions last so.
    let held = |lasts: &[Lasts]| {
        let cases = cases.iter().enumerate();
        let kept = cases.filter(|(_, case)| case.still_receives() && lasts.contains(&case.lasts));
        kept.map(|(index, _)| (id(index), 2))
            .collect::<BTreeMap<_, _>>()
    };
    clock.set(reading(START + 5 * SECOND));
    run(&mut |runtime, directory| {
        arm_recovered(runtime);
        assert_eq!(rows(directory), held(&[Lasts::Seconds(10), Lasts::Forever]));
        clock.set(reading(START + 10 * SECOND));
        let until = Instant::now() + PATIENCE;
        while rows(directory) != held(&[Lasts::Forever]) {
            assert!(Instant::now() < until, "{:?}", rows(directory));
            runtime.turn_at(crate::mono::now()).unwrap();
            pump(runtime);
        }
        for (index, case) in cases.iter().enumerate() {
            let connect = connect_packet(id(index).as_bytes());
            let (_, mut client, connack) = connected(runtime, connect);
            let lasts = case.lasts == Lasts::Forever;
            assert_eq!(connack[0] == 1, lasts, "{case:?}");
            if lasts && case.still_receives() {
                assert_eq!(message(runtime, &mut client).0, 1, "{case:?}");
                assert_eq!(message(runtime, &mut client).0, 2, "{case:?}");
            }
        }
    });
}
