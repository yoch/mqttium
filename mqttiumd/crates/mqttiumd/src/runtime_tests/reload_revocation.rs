//! The revocation of a removed user's session by a configuration reload,
//! on the threaded writer stepped on SQLite and the coordinator, on this
//! thread, under the replay's frozen clock (`runtime::replay`): the
//! set-up shared with the reload's trace (`reload_trace.rs`) and the
//! revocation's own checks.
//!
//! The set-up: `alice` (password file) holds a session with a connection;
//! an anonymous subscriber of `#` is offline with four copies queued, on
//! `drop`, `keep/a`, `drop`, `keep/a` in that order. The first file
//! removes `alice` and lets anonymous clients read `keep/#` only.
//!
//! A revocation the drain handed to the core is in flight until the store
//! answers its close: the event's step does not queue it again, and no
//! pass is runnable on its account, while it lasts.
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::io::{Read as _, Write as _};
use std::rc::Rc;

use super::super::replay::{self, Actions, Actor as Stepped, Shared, World};
use super::reconcile_schedules::{ALICE, BOB, configure};
use super::*;
use mqttiumd_contract::session::{SessionAction, SessionEndReason, SessionGuard};

pub(super) const HEADER: &str = "mqttiumd-replay/v1 scenario=policy-reload-trace k=0 store=sqlite";

/// The writer boots, the coordinator recovers, registers its receipts and
/// listens (as replay R1 starts).
const START: &str = "
writer
coord
coord
writer
writer
coord
coord
writer
advance 1
coord
advance 1
coord
coord
coord
";

/// The configuration of the run, its password file and access rules
/// (`None`: no `acl_file`), written to `directory`.
pub(super) fn write_config(directory: &Path, users: &[&str], acl: Option<&str>) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let passwd = directory.join("passwd");
    std::fs::write(&passwd, users.join("\n") + "\n").unwrap();
    std::fs::set_permissions(&passwd, std::fs::Permissions::from_mode(0o600)).unwrap();
    let mut text = format!(
        "listener 1883 127.0.0.1\nallow_anonymous true\npassword_file {}\n",
        passwd.display()
    );
    if let Some(rules) = acl {
        let path = directory.join("acl");
        std::fs::write(&path, rules).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        text.push_str(&format!("acl_file {}\n", path.display()));
    }
    let conf = directory.join("mosquitto.conf");
    std::fs::write(&conf, text).unwrap();
    conf
}

/// An MQTT 5.0 CONNECT of `id`, no clean start, a Session Expiry Interval
/// of an hour, Keep Alive 0, no Will; with `user`'s name and password.
pub(super) fn connect(id: &[u8], user: Option<(&str, &str)>) -> Vec<u8> {
    let flags = if user.is_some() { 0xc0 } else { 0x00 };
    let mut body = vec![0, 4, b'M', b'Q', b'T', b'T', 5, flags, 0, 0];
    body.extend_from_slice(&[5, 0x11]);
    body.extend_from_slice(&3600u32.to_be_bytes());
    let mut string = |bytes: &[u8]| {
        body.extend_from_slice(&u16::try_from(bytes.len()).unwrap().to_be_bytes());
        body.extend_from_slice(bytes);
    };
    string(id);
    if let Some((name, password)) = user {
        string(name.as_bytes());
        string(password.as_bytes());
    }
    framed(0x10, &body)
}

pub(super) fn framed(first: u8, body: &[u8]) -> Vec<u8> {
    let mut packet = vec![first, u8::try_from(body.len()).unwrap()];
    packet.extend_from_slice(body);
    packet
}

/// SUBSCRIBE `#` at QoS 1, packet id 1.
pub(super) fn subscribe_all() -> Vec<u8> {
    framed(0x82, &[0, 1, 0, 0, 1, b'#', 1])
}

/// PUBLISH QoS 1 of one byte on `topic`, packet id `id`.
pub(super) fn publish(topic: &str, id: u16) -> Vec<u8> {
    let mut body = u16::try_from(topic.len()).unwrap().to_be_bytes().to_vec();
    body.extend_from_slice(topic.as_bytes());
    body.extend_from_slice(&id.to_be_bytes());
    body.extend_from_slice(&[0, b'x']);
    framed(0x32, &body)
}

/// The scenario's own lines: `raw <client> <packet>` writes a packet the
/// scenario built; `read <client> <first byte>` reads one complete frame
/// that begins with it.
pub(super) fn actions(packets: BTreeMap<String, Vec<u8>>) -> Actions {
    Rc::new(RefCell::new(move |world: &mut World, words: &[&str]| {
        Some(match words {
            ["raw", client, name] => {
                let packet = packets.get(*name)?;
                let client = world.clients.get_mut(*client)?;
                client
                    .socket
                    .write_all(packet)
                    .map(|()| format!("{name} written"))
                    .map_err(|error| format!("write: {error}"))
            }
            ["read", client, first] => {
                let first = u8::from_str_radix(first.trim_start_matches("0x"), 16).ok()?;
                let client = world.clients.get_mut(*client)?;
                read_frame_of(&mut client.socket).and_then(|frame| {
                    if frame.first() == Some(&first) {
                        Ok(format!("{first:#04x} read"))
                    } else {
                        Err(format!("read {frame:02x?}"))
                    }
                })
            }
            _ => return None,
        })
    }))
}

/// One frame of at most 127 bytes of body.
pub(super) fn read_frame_of(socket: &mut TcpStream) -> Result<Vec<u8>, String> {
    socket.set_read_timeout(Some(PATIENCE)).unwrap();
    let mut header = [0u8; 2];
    socket
        .read_exact(&mut header)
        .map_err(|error| format!("no frame: {error}"))?;
    let mut frame = header.to_vec();
    frame.resize(2 + usize::from(header[1] & 0x7f), 0);
    socket
        .read_exact(&mut frame[2..])
        .map_err(|error| format!("a cut frame: {error}"))?;
    Ok(frame)
}

pub(super) fn line(world: &Shared, actions: &Actions, text: &str) {
    replay::run(world, &format!("{HEADER}\n{text}"), actions);
}

/// Steps the run until nothing is enabled, once every transport rests:
/// the writer whenever it is enabled, otherwise the coordinator; `after`
/// runs after each coordinator step. With `patience`, waits in real time
/// for what other threads (the password checks) owe while `until` does
/// not hold, up to the deadline only: the waits are not counted among the
/// 2,000 steps a run that does not come to rest is allowed.
pub(super) fn steps(
    world: &Shared,
    actions: &Actions,
    until: impl Fn(&World) -> bool,
    mut after: impl FnMut(&mut World),
    patience: Option<Duration>,
) {
    let deadline = Instant::now() + PATIENCE;
    let mut stepped = 0;
    while stepped < 2000 {
        line(world, actions, "settle");
        if until(&world.borrow()) {
            return;
        }
        let (writer, coord) = {
            let world = world.borrow();
            (
                world.enabled(Stepped::Writer),
                world.enabled(Stepped::Coord),
            )
        };
        if writer {
            line(world, actions, "writer");
            stepped += 1;
        } else if coord {
            line(world, actions, "coord");
            after(&mut world.borrow_mut());
            stepped += 1;
        } else if patience.is_some() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(1));
        } else {
            return;
        }
    }
    panic!("the run did not come to rest");
}

/// Nothing after a coordinator step.
pub(super) fn nothing(_: &mut World) {}

/// Steps until the run rests, nothing enabled.
pub(super) fn to_rest(world: &Shared, actions: &Actions, after: impl FnMut(&mut World)) {
    steps(world, actions, |_| false, after, None);
}

/// Whether `client`'s socket holds a byte to read.
pub(super) fn readable(world: &World, client: &str) -> bool {
    let socket = &world.clients[client].socket;
    socket.set_nonblocking(true).unwrap();
    let ready = matches!(socket.peek(&mut [0u8; 1]), Ok(1));
    socket.set_nonblocking(false).unwrap();
    ready
}

/// Whether the core holds a session of `owner` (`None`: anonymous) and
/// whether a connection is bound to it.
pub(super) fn session_of(world: &World, owner: Option<&[u8]>) -> Option<bool> {
    world
        .runtime
        .as_ref()?
        .owner
        .session_owners()
        .find(|(_, o, _)| o.map(|o| o.as_slice()) == owner)
        .map(|(_, _, bound)| bound)
}

/// A client connects with `packet` and reads its CONNACK.
pub(super) fn connected(world: &Shared, actions: &Actions, client: &str, packet: &str) {
    line(
        world,
        actions,
        &format!("connect {client}\nacceptor\ncoord\nraw {client} {packet}"),
    );
    steps(
        world,
        actions,
        |world| readable(world, client),
        nothing,
        Some(PATIENCE),
    );
    line(world, actions, &format!("read {client} 0x20"));
}

/// The set-up of every run, not recorded (see the module's comment).
pub(super) fn set_up(world: &Shared, actions: &Actions, directory: &Path) {
    line(world, actions, START);
    let conf = write_config(directory, &[ALICE, BOB], None);
    {
        let mut world = world.borrow_mut();
        let runtime = world.runtime.as_mut().unwrap();
        configure(runtime, &conf);
        runtime.reload.request.install(&runtime.wake);
    }
    connected(world, actions, "alice", "connect-alice");
    connected(world, actions, "sub", "connect-sub");
    line(world, actions, "raw sub subscribe");
    steps(
        world,
        actions,
        |world| readable(world, "sub"),
        nothing,
        Some(PATIENCE),
    );
    line(world, actions, "read sub 0x90\nraw sub disconnect");
    steps(
        world,
        actions,
        |world| session_of(world, None) == Some(false),
        nothing,
        Some(PATIENCE),
    );
    connected(world, actions, "pub", "connect-pub");
    for (id, _) in TOPICS.iter().enumerate() {
        line(world, actions, &format!("raw pub publish-{id}"));
        steps(
            world,
            actions,
            |world| readable(world, "pub"),
            nothing,
            Some(PATIENCE),
        );
        line(world, actions, "read pub 0x40");
    }
    line(world, actions, "raw pub disconnect");
    to_rest(world, actions, nothing);
    // The start-up's will discovery and message-expiry sweep are due
    // 100 ms after the start: they run here, before the record.
    line(world, actions, "advance 200");
    to_rest(world, actions, nothing);
    let world = world.borrow();
    assert_eq!(
        session_of(&world, Some(b"alice")),
        Some(true),
        "alice's session, bound"
    );
    assert_eq!(
        super::reconcile_schedules::obligations(directory),
        TOPICS.len(),
        "the subscriber's copies queued"
    );
}

pub(super) const TOPICS: [&str; 4] = ["drop", "keep/a", "drop", "keep/a"];

/// A world on `directory` brought through the set-up, with the
/// scenario's packets.
pub(super) fn world_set_up(directory: &Path) -> (Shared, Actions) {
    let mut packets = BTreeMap::new();
    packets.insert(
        "connect-alice".to_owned(),
        connect(b"alice-1", Some(("alice", "alice-pw"))),
    );
    packets.insert("connect-sub".to_owned(), connect(b"sub", None));
    packets.insert("connect-pub".to_owned(), connect(b"pub", None));
    packets.insert("connect-late".to_owned(), connect(b"late", None));
    packets.insert("subscribe".to_owned(), subscribe_all());
    packets.insert("disconnect".to_owned(), vec![0xe0, 0x00]);
    for (id, topic) in TOPICS.iter().enumerate() {
        packets.insert(
            format!("publish-{id}"),
            publish(topic, u16::try_from(id + 1).unwrap()),
        );
    }
    let actions = actions(packets);
    let world = replay::world(directory, HEADER);
    set_up(&world, &actions, directory);
    (world, actions)
}

/// The session whose revocation the core holds in flight: a close of its
/// incarnation for a policy reason, not answered by the store.
fn revocation_in_flight(world: &World) -> Option<SessionGuard> {
    let owner = &world.runtime.as_ref()?.owner;
    let mut operations = Vec::new();
    owner.copy_lifecycle_ops(&mut operations);
    operations
        .into_iter()
        .find_map(|operation| match owner.lifecycle_action_of(operation) {
            Some(SessionAction::Close {
                guard,
                reason: SessionEndReason::PolicyRevoked,
            }) => Some(*guard),
            _ => None,
        })
}

/// The guard of the session `owner` holds.
fn guard_of(world: &World, owner: &[u8]) -> SessionGuard {
    world
        .runtime
        .as_ref()
        .unwrap()
        .owner
        .session_owners()
        .find(|(_, o, _)| o.map(|o| o.as_slice()) == Some(owner))
        .map(|(guard, _, _)| guard)
        .expect("a held session")
}

/// Whether a close of the session `guard` names is owed: waiting in the
/// lifecycle queue, or in flight in the core, its answer not applied.
fn close_owed(world: &World, guard: SessionGuard) -> bool {
    let runtime = world.runtime.as_ref().unwrap();
    let mut operations = Vec::new();
    runtime.owner.copy_lifecycle_ops(&mut operations);
    runtime.lifecycle.all().any(|w| {
        w.session == Some(guard.session)
            && matches!(
                w.input,
                Input::DetachSession { .. }
                    | Input::EndSession { .. }
                    | Input::EndSessionWill { .. }
            )
    }) || operations.into_iter().any(|operation| {
        matches!(
            runtime.owner.lifecycle_action_of(operation),
            Some(SessionAction::Detach { guard: g, .. }) if *g == guard
        )
    })
}

/// The writer held: the coordinator makes its passes until it waits
/// (16 at most). Before each, nothing of the reload's step may be
/// runnable on account of the session `guard` names, and none may leave
/// its revocation queued; returns how many did.
fn passes_with_the_writer_held(world: &Shared, actions: &Actions, guard: SessionGuard) -> usize {
    let mut queued = 0;
    for _ in 0..16 {
        line(world, actions, "settle");
        {
            let world = world.borrow();
            assert!(
                !world.runtime.as_ref().unwrap().reload_immediate_work(),
                "a pass runnable on account of the removed session"
            );
            if !world.enabled(Stepped::Coord) {
                break;
            }
        }
        line(world, actions, "coord");
        let world = world.borrow();
        if world
            .runtime
            .as_ref()
            .unwrap()
            .lifecycle
            .holds(&Input::EndAbsentSession {
                guard,
                reason: SessionEndReason::PolicyRevoked,
            })
        {
            queued += 1;
        }
    }
    queued
}

/// A removed user's session is revoked by one input to the core, queued
/// once nothing of its lifecycle is owed: no pass is runnable on its
/// account, and no revocation queued, while its connection's close (the swap closes it)
/// waits for the store, nor while the revocation itself is in flight;
/// the revocation is queued and handed over in the pass after the
/// close's answer is applied.
#[test]
fn a_revocation_in_flight_is_handed_to_the_core_once() {
    let directory = replay::Directory::new("reload-revocation");
    let (world, actions) = world_set_up(&directory.0);
    let guard = guard_of(&world.borrow(), b"alice");
    write_config(&directory.0, &[BOB], Some("topic readwrite keep/#\n"));
    world
        .borrow()
        .runtime
        .as_ref()
        .unwrap()
        .reload
        .request
        .raise();
    // The pass whose step swaps the rules and closes alice's connection.
    steps(
        &world,
        &actions,
        |world| close_owed(world, guard) && session_of(world, Some(b"alice")) == Some(false),
        nothing,
        None,
    );
    // The store's answer to the close is withheld: the writer is not
    // stepped.
    let queued = passes_with_the_writer_held(&world, &actions, guard);
    assert_eq!(
        queued, 0,
        "a revocation queued while the session's close is owed"
    );
    // The close is answered; the revocation goes in the next pass.
    steps(
        &world,
        &actions,
        |world| !close_owed(world, guard),
        nothing,
        None,
    );
    let mut after = 0;
    steps(
        &world,
        &actions,
        |world| revocation_in_flight(world).is_some(),
        |_| after += 1,
        None,
    );
    assert_eq!(
        revocation_in_flight(&world.borrow()),
        Some(guard),
        "the revocation in flight"
    );
    assert_eq!(
        after, 1,
        "the revocation handed over in the pass after the close's answer"
    );
    // The store's answer to the revocation is withheld.
    let queued = passes_with_the_writer_held(&world, &actions, guard);
    assert_eq!(queued, 0, "a second revocation of the session queued");
    assert_eq!(
        revocation_in_flight(&world.borrow()),
        Some(guard),
        "the close in flight"
    );
    // The store answers: the session ends and the event completes.
    to_rest(&world, &actions, nothing);
    let world = world.borrow();
    assert_eq!(
        session_of(&world, Some(b"alice")),
        None,
        "alice's session revoked"
    );
    assert!(
        world.runtime.as_ref().unwrap().reload.event.is_none(),
        "the event completed"
    );
}
