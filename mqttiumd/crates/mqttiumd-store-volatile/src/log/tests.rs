
use std::fs::OpenOptions;

use crate::Contents;
use mqttiumd_contract::access::AllowAll;
use mqttiumd_contract::capacity::{BoundedVec, ExchangeSlots, PayloadBytes, References};
use mqttiumd_contract::command::UpdateSubscriptions;
use mqttiumd_contract::ids::{Revision, SessionId, StoreIncarnation};
use mqttiumd_contract::pubsub::{GrantedSubscriptionChange, SubscriptionOptions};
use mqttiumd_contract::replay_page::{PAGE_SIZE, ReplayPage};
use mqttiumd_contract::retained::{RetainMask, RetainedPublication};
use mqttiumd_lab::store::conformance::{
    TOPIC, World, altered_recipe, fixture_limits, operation_id, power_cuts, publication_id, wide,
};
use mqttiumd_lab::store::retained_conformance::expiry::at;
use mqttiumd_lab::store::retained_conformance::{hiding_policy, limits, narrowed_replays};
use mqttiumd_lab::store::wide_conformance;
use mqttiumd_store_api::{Budget, ReceiptLimit, Shares};
use mqttiumd_store_sqlite::{Journal, OpenError, StateFile, inspect};

use super::{
    AdminCommand, AdminDone, Applied, Arc, AtomicU64, CHECKPOINT_RETRY_AFTER, Command,
    DurableStore, Duration, ExpiryCursor, FRAME_FOOTER_LEN, FRAME_FOOTER_MAGIC, FRAME_HEADER_LEN,
    FooterKey, FrozenRecipe, Limits, LogPaths, LogRead, LogStore, MessageTime, Ordering, Points,
    Qos, ReadError, Recipe, SharedBytes, StateAt, StoredState, TAG_REPLAY_PAGE, UnknownCause,
    VolatileStore, complete_rotation, crc32c, decode_wal_header, encode_command_record,
    encode_expire_messages_record, encode_wal_header, file_id, is_cut_write, own_temp_dir,
    read_log, replay_frame_body, seal_segment, tags_equal,
};
use super::{Page, Ruling, encode_ruled_record};

/// A frame that wrote nothing is cut from the log. A crash between the two
/// leaves it: the checkpoint cuts it, though no revision moved.
#[test]
fn a_checkpoint_leaves_no_frame_that_wrote_nothing() {
    let directory =
        std::env::temp_dir().join(format!("mqttiumd-idle-frame-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let path = directory.join("store.db");
    let incarnation = StoreIncarnation::new(1);
    let open = || LogStore::open_or_create(&path, incarnation, limits(), None, false).unwrap();
    let mut store = open();
    let expected = store.snapshot().unwrap();
    assert!(!LogStore::holds_more(&path).unwrap());
    store.prepare_frame(1, |buf| {
        encode_expire_messages_record(buf, at(1), None, 1);
    });
    store.flush_prepared_frame().unwrap();
    drop(store);
    assert!(LogStore::holds_more(&path).unwrap());
    assert!(LogStore::take_in(&path, &limits().into(), None).unwrap());
    assert!(!LogStore::holds_more(&path).unwrap());
    assert_eq!(open().snapshot().unwrap(), expected);
    std::fs::remove_dir_all(&directory).unwrap();
}

/// The same, when the cut fails: the checkpoint is not done, and a frame
/// written after it is not followed by those.
#[cfg(feature = "log-write-points")]
#[test]
fn a_frame_written_after_a_failed_cut_is_the_last_of_its_log() {
    let directory =
        std::env::temp_dir().join(format!("mqttiumd-failed-cut-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let path = directory.join("store.db");
    let incarnation = StoreIncarnation::new(1);
    let open = || LogStore::open_or_create(&path, incarnation, limits(), None, false);
    let mut store = open().unwrap();
    for _ in 0..4 {
        store.prepare_frame(1, |buf| {
            encode_expire_messages_record(buf, at(1), None, 1);
        });
        store.flush_prepared_frame().unwrap();
    }
    store.set_store_hook(Some(Box::new(|point| match point {
        super::StorePoint::FrameCut => Err(std::io::ErrorKind::Other.into()),
        _ => Ok(()),
    })));
    assert!(store.compact().is_err());
    store.set_store_hook(None);
    let client_id = b"after".to_vec();
    store
        .admin(AdminCommand::CreateSession { client_id })
        .unwrap();
    let expected = store.snapshot().unwrap();
    drop(store);
    assert_eq!(open().unwrap().snapshot().unwrap(), expected);
    std::fs::remove_dir_all(&directory).unwrap();
}

/// A replay needs the topic and the properties of what it serves. Where the
/// file does not give them nothing is written of it, alone or in a group:
/// a recovery, which reads them, would run it.
#[test]
fn a_replay_that_cannot_be_read_is_not_in_the_log() {
    let directory =
        std::env::temp_dir().join(format!("mqttiumd-unread-replay-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let path = directory.join("store.db");
    let open = |incarnation, limits| {
        LogStore::open_with_contents(&path, incarnation, limits, None, false, Contents::OnFile)
            .unwrap()
    };
    let mut world = World::with_limits(&open, limits());
    let value = altered_recipe(&world.admission(1, 1, b"value", &[]), |recipe| {
        let Recipe::AdmitPublication(mut admission) = recipe else {
            panic!("not an admission");
        };
        admission.retain = true;
        admission.costs.references = References::new(1);
        Recipe::RetainedPublication(RetainedPublication {
            admission,
            retain_targets: RetainMask::EMPTY,
        })
    });
    assert!(world.store.apply(&value).committed_now());
    world.store.compact().unwrap();
    let mut kept = world.store.store.messages.iter();
    assert!(kept.all(|(_, message)| message.rest().is_none()));
    drop(kept);
    let one = Revision::new(1);
    for (seq, session) in [(5, world.b), (6, world.c)] {
        let subscribe = subscribe(&world, seq, (session, one), TOPIC);
        assert!(world.store.apply(&subscribe).committed_now());
    }
    let [replay, of_c] =
        [(100, world.b), (200, world.c)].map(|(seq, session)| page(&world, seq, session));
    world.route_revision = world.store.snapshot().unwrap().route_revision;
    let [before, after] = [(3, 3), (4, 4)]
        .map(|(sequence, packet)| world.admission(sequence, packet, b"other", &[world.c]));
    let file = world.store.store.filed.take();
    let unread = Applied::unknown(UnknownCause::Read(ReadError::Unavailable));
    assert_eq!(world.store.apply(&replay), unread);
    let replies = world.store.apply_group(&[&before, &replay, &after]);
    let replies = replies.unwrap();
    assert_eq!(replies[1], unread);
    assert!(replies[0].committed_now() && replies[2].committed_now());
    world.store.store.filed = file;
    let expected = world.store.snapshot().unwrap();
    drop(world.store);
    let mut again = open(StoreIncarnation::new(1), limits());
    assert_eq!(again.snapshot().unwrap(), expected);
    // Nor does a recovery go on without it.
    let mut frame = 1u16.to_be_bytes().to_vec();
    let served = Page {
        served: vec![publication_id(world.epoch, 1)],
        after: None,
    };
    encode_ruled_record(&mut frame, &replay, &Ruling::Page(Ok(served)));
    let file = again.store.filed.take();
    let unread = replay_frame_body(&frame, &mut again.store);
    assert!(matches!(
        unread,
        Err(OpenError::Read(ReadError::Unavailable))
    ));
    again.store.filed = file;
    assert_eq!(again.snapshot().unwrap(), expected);
    // Read once, it is served to all who ask for it.
    assert!(again.apply(&replay).committed_now());
    again.store.filed = None;
    let reply = again.apply(&of_c);
    assert!(reply.committed_now(), "{reply:?}");
    let topics = [1, 100_000, 200_000].map(|sequence| {
        let message = again
            .store
            .messages
            .get(&publication_id(world.epoch, sequence));
        message.unwrap().rest().unwrap().topic.as_slice().as_ptr()
    });
    assert!(topics.iter().all(|topic| *topic == topics[0]));
    drop(again);
    let mut again = open(StoreIncarnation::new(1), limits());
    for _ in 0..2 {
        for session in [world.b, world.c] {
            let page = again.read_work(session, None, 8).unwrap();
            let mut copies = page.items.as_slice().iter();
            let copy = copies.find(|copy| copy.retain).unwrap();
            assert_eq!(
                (copy.topic.as_slice(), copy.payload.as_slice()),
                (TOPIC, &b"value"[..])
            );
        }
        again.compact().unwrap();
        let mut kept = again.store.messages.iter();
        assert!(kept.all(|(_, message)| message.rest().is_none()));
    }
    std::fs::remove_dir_all(&directory).unwrap();
}

/// A content altered in memory before the file has it is not written there:
/// the checkpoint fails, the log is kept, and a restart takes from it the
/// bytes that were stored.
#[test]
fn a_content_altered_in_memory_goes_in_no_file_and_its_log_is_kept() {
    for (at, contents) in [Contents::InMemory, Contents::OnFile]
        .into_iter()
        .enumerate()
    {
        let name = format!("mqttiumd-altered-content-{at}-{}", std::process::id());
        let directory = std::env::temp_dir().join(name);
        std::fs::create_dir_all(&directory).unwrap();
        let path = directory.join("store.db");
        let open = |incarnation, limits| {
            LogStore::open_with_contents(&path, incarnation, limits, None, false, contents).unwrap()
        };
        let mut world = World::with_limits(&open, limits());
        let targets = [world.b];
        let first = world.admission(1, 1, b"first", &targets);
        assert!(world.store.apply(&first).committed_now());
        world.store.compact().unwrap();
        let second = world.admission(2, 2, b"second", &targets);
        assert!(world.store.apply(&second).committed_now());
        let expected = world.store.snapshot().unwrap();
        let held = std::fs::read(&path).unwrap();

        let id = publication_id(world.epoch, 2);
        let messages = world.store.store.messages.unwritten();
        let message = messages.get_mut(&id).unwrap();
        let altered = SharedBytes::copy_from(b"sfcond", 6).unwrap();
        message.change_rest(|rest| rest.content = Some(altered));
        for _ in 0..2 {
            let refused = world.store.compact();
            assert!(matches!(refused, Err(OpenError::Corrupt)), "{refused:?}");
        }
        let notice = world.store.take_checkpoint_failure_notice();
        assert_eq!(notice, Some("InvalidData"));
        assert!(std::fs::read(&path).unwrap() == held, "the file is changed");
        drop(world.store);

        let mut again = open(StoreIncarnation::new(1), limits());
        assert_eq!(again.snapshot().unwrap(), expected);
        again.compact().unwrap();
        drop(again);
        let again = open(StoreIncarnation::new(1), limits());
        assert_eq!(again.snapshot().unwrap(), expected);
        std::fs::remove_dir_all(&directory).unwrap();
    }
}

/// The SUBSCRIBE `seq` of `session` to `filter`.
fn subscribe<S: DurableStore>(
    world: &World<S>,
    seq: u64,
    (session, revision): (SessionId, Revision),
    filter: &[u8],
) -> Command {
    let change = GrantedSubscriptionChange {
        topic: SharedBytes::copy_from(filter, 16).unwrap(),
        granted: Some(Qos::AtLeastOnce),
        options: SubscriptionOptions::DEFAULT,
        identifier: None,
    };
    of(Recipe::UpdateSubscriptions(UpdateSubscriptions {
        operation: operation_id(world.epoch, seq),
        session,
        session_revision: revision,
        route_revision: world.store.snapshot().unwrap().route_revision,
        changes: BoundedVec::from_slice(&[change], 1).unwrap(),
    }))
}

/// The page `seq` of the replay that `session` has open.
fn page<S: DurableStore>(world: &World<S>, seq: u64, session: SessionId) -> Command {
    let state = world.store.snapshot().unwrap();
    let mut open = state.replay_streams.keys();
    let &(_, cutoff, change) = open.find(|key| key.0 == session).unwrap();
    of(Recipe::ReplayPage(ReplayPage {
        operation: operation_id(world.epoch, seq),
        session,
        session_revision: state.sessions[&session].revision,
        cutoff,
        change,
        first_publication: publication_id(world.epoch, seq * 1_000),
        limit: PAGE_SIZE,
        observed: at(0),
    }))
}

fn of(recipe: Recipe) -> Command {
    Command {
        recipe: FrozenRecipe::freeze(recipe).unwrap(),
        payload: None,
        digest: None,
    }
}

/// Changes left in the middle, by an attempt that could not undo them, are
/// undone before an image takes the place of the file: their journal would
/// be read into it.
#[test]
fn an_image_replaces_no_file_beside_its_journal() {
    let directory =
        std::env::temp_dir().join(format!("mqttiumd-left-journal-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let path = directory.join("store.db");
    let journal = directory.join("store.db-journal");
    let mut store =
        LogStore::open_or_create(&path, StoreIncarnation::new(1), limits(), None, false).unwrap();
    let before = std::fs::read(&path).unwrap();
    let client_id = b"new".to_vec();
    store
        .admin(AdminCommand::CreateSession { client_id })
        .unwrap();
    let state = store.store.share_for_file();
    let left = {
        let mut file = StateFile::open(&path, None, &store.at.lease, Journal::Rollback).unwrap();
        let written = file.write(&state.changed().unwrap()).unwrap();
        written.flush().unwrap();
        [&path, &journal].map(|file| std::fs::read(file).unwrap())
    };
    assert_ne!(left[0], before);
    assert!(!journal.exists(), "undone where nothing fails");
    std::fs::write(&path, &left[0]).unwrap();
    std::fs::write(&journal, &left[1]).unwrap();
    let image = store.at.image(&state).unwrap();
    assert!(!journal.exists());
    assert_eq!(std::fs::read(&path).unwrap(), before);
    store.install_prepared(&image).unwrap();
    let expected = store.snapshot().unwrap();
    assert_eq!(inspect(&path).unwrap(), expected);
    drop(store);
    std::fs::remove_dir_all(&directory).unwrap();
}

/// A frame of `body` at `pos`.
fn frame_at(key: &FooterKey, pos: u64, body: &[u8]) -> Vec<u8> {
    let length = u32::try_from(body.len()).unwrap();
    let mut frame = [&length.to_be_bytes(), body].concat();
    let check = crc32c(&frame);
    frame.extend(check.to_be_bytes());
    frame.extend(length.to_be_bytes());
    frame.extend(key.footer_tag(pos, length));
    frame.extend(FRAME_FOOTER_MAGIC);
    frame
}

/// The end of a log may be the last write, cut by a power loss, or damage,
/// which hides what was answered. With every length on both sides of a
/// sector's end, every image of a cut write is known as one, and none is
/// once a frame follows. A length that changed is damage, unless the image
/// is that of a cut.
#[test]
fn a_cut_write_is_told_from_damage_wherever_the_length_lies() {
    let directory = std::env::temp_dir().join(format!("mqttiumd-cut-write-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(directory.join("log"))
        .unwrap();
    let key = FooterKey::new(&[7; 16]);
    let mut is_cut = |pos: u64, bytes: &[u8]| {
        use std::os::unix::fs::FileExt;
        let file_len = pos + bytes.len() as u64 + 4096;
        file.set_len(0).unwrap();
        file.set_len(file_len).unwrap();
        file.write_all_at(bytes, pos).unwrap();
        let length = u32::from_be_bytes(bytes[..4].try_into().unwrap());
        is_cut_write(&mut file, &key, pos, length, file_len).unwrap()
    };
    let short = [2, 40, 255, 256, 300, 511, 512, 700, 1_100];
    let near = (500..524).flat_map(|at| short.map(|length| (at, length)));
    let long = (508..513).flat_map(|at| [65_535, 65_536, 65_900].map(|length| (at, length)));
    // The longest puts one byte of its length in a sector. It takes long:
    // of its cuts, those of the two sectors of its length alone.
    let longest = 1 << 24;
    for (at, length) in near.chain(long).chain([(511, longest)]) {
        let pos = 1024 + at;
        let frame = frame_at(&key, pos, &vec![0xa5; length]);
        let after = frame_at(&key, pos + frame.len() as u64, &[0x5a; 40]);
        let taken = if length == longest { 4 } else { 32 };
        let images: Vec<_> = power_cuts(pos, &frame).take(taken).collect();
        for (lost, image) in images.iter().enumerate() {
            let what = format!("{length} bytes at {at}, lost {lost:b}");
            assert!(is_cut(pos, image), "{what}");
            assert!(
                !is_cut(pos, &[image, &after[..]].concat()),
                "{what}, and a frame"
            );
        }
        for byte in (0..4).filter(|_| length < longest) {
            for flip in [1, 0x80, 0xff] {
                let mut image = frame.clone();
                image[byte] ^= flip;
                let what = format!("{length} bytes at {at}, {flip:x} in byte {byte}");
                assert_eq!(is_cut(pos, &image), images.contains(&image), "{what}");
                image.extend(&after);
                assert!(!is_cut(pos, &image), "{what}, and a frame");
            }
        }
    }
    std::fs::remove_dir_all(&directory).unwrap();
}

/// The frame of each of `commands` in a log whose store has `policy`.
fn frames(
    commands: &[Command],
    policy: Option<mqttiumd_contract::access::SharedAccess>,
) -> Vec<Vec<u8>> {
    static LOGS: AtomicU64 = AtomicU64::new(0);
    let directory = std::env::temp_dir().join(format!(
        "mqttiumd-frames-{}-{}",
        std::process::id(),
        LOGS.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&directory).unwrap();
    let path = directory.join("store.db");
    let mut world = World::with_limits(
        &|incarnation, limits| {
            LogStore::open_or_create(&path, incarnation, limits, None, false).unwrap()
        },
        limits(),
    );
    if let Some(policy) = policy {
        world.store.set_access_policy(policy);
    }
    let frames = commands
        .iter()
        .map(|command| {
            let start = (world.store.wal_len + FRAME_HEADER_LEN) as usize;
            assert!(world.store.apply(command).wrote());
            let end = (world.store.wal_len - FRAME_FOOTER_LEN) as usize;
            std::fs::read(&world.store.wal_path).unwrap()[start..end].to_vec()
        })
        .collect();
    drop(world);
    std::fs::remove_dir_all(&directory).unwrap();
    frames
}

/// A policy that keeps nothing from a replay changes no byte of the log.
#[test]
fn a_replay_the_policy_leaves_whole_is_logged_as_without_one() {
    let mut world = World::with_limits(&VolatileStore::create, limits());
    let commands = narrowed_replays(&mut world);
    let whole = frames(&commands, Some(Arc::new(AllowAll)));
    assert_eq!(whole, frames(&commands, None));
}

/// Clients that come back together share one frame, hence one sync, for
/// their SUBSCRIBEs, then another for the pages of their replays, even with
/// a policy that rules on what each is served.
#[test]
fn the_replays_of_a_mass_of_sessions_share_one_frame() {
    let mut world = World::with_limits(&VolatileStore::create, limits());
    let retained = narrowed_replays(&mut world);
    let limits = Limits {
        max_targets_per_admission: 64,
        max_route_targets: 64,
        references: Shares::of(256),
        ..limits()
    };
    let directory = std::env::temp_dir().join(format!("mqttiumd-mass-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let path = directory.join("store.db");
    let mut world = World::with_limits(
        &|incarnation, limits| {
            LogStore::open_or_create(&path, incarnation, limits, None, false).unwrap()
        },
        limits,
    );
    world.store.set_access_policy(hiding_policy());
    for command in &retained[..3] {
        assert!(world.store.apply(command).committed_now());
    }
    let sessions: Vec<_> = (0..64)
        .map(|rank| {
            let client_id = format!("mass-{rank}").into_bytes();
            let created = world.store.admin(AdminCommand::CreateSession { client_id });
            let Ok(AdminDone::SessionCreated { session, revision }) = created else {
                panic!("not created: {created:?}");
            };
            (session, revision)
        })
        .collect();
    let one_frame = |world: &mut World<LogStore>, commands: &[Command]| {
        let start = world.store.wal_len;
        let replies = world
            .store
            .apply_group(&commands.iter().collect::<Vec<_>>());
        let replies = replies.unwrap();
        assert!(replies.iter().all(Applied::committed_now), "{replies:?}");
        let log = std::fs::read(&world.store.wal_path).unwrap();
        let frame = &log[start as usize..world.store.wal_len as usize];
        let length = u32::from_be_bytes(frame[..4].try_into().unwrap());
        assert_eq!(
            u64::from(length) + FRAME_HEADER_LEN + FRAME_FOOTER_LEN,
            frame.len() as u64,
            "one frame"
        );
        assert_eq!(frame[4..6], 64u16.to_be_bytes(), "of every command");
    };
    let routes = world.store.snapshot().unwrap().route_revision.get();
    let subscribes: Vec<_> = (0..)
        .zip(&sessions)
        .map(|(rank, session)| {
            altered_recipe(
                &subscribe(&world, 1_000 + rank, *session, b"+/+"),
                |recipe| {
                    let Recipe::UpdateSubscriptions(mut update) = recipe else {
                        panic!("a SUBSCRIBE");
                    };
                    update.route_revision = Revision::new(routes + rank);
                    Recipe::UpdateSubscriptions(update)
                },
            )
        })
        .collect();
    one_frame(&mut world, &subscribes);
    let pages: Vec<_> = (2_000..)
        .zip(&sessions)
        .map(|(seq, (session, _))| page(&world, seq, *session))
        .collect();
    one_frame(&mut world, &pages);
    let state = world.store.snapshot().unwrap();
    assert_eq!(state.obligations.len(), 128, "`r/1` and `r/2` for each");
    drop(world);
    let again =
        LogStore::open_or_create(&path, StoreIncarnation::new(9), limits, None, true).unwrap();
    assert_eq!(again.snapshot().unwrap(), state);
    drop(again);
    std::fs::remove_dir_all(&directory).unwrap();
}

/// Recovery serves the messages that the record of a page names, those that
/// were replaced since the SUBSCRIBE too, and goes on from where it says.
/// It refuses a record that names what is no retained message, one cut
/// short, and one of another command.
#[test]
fn the_record_of_a_page_says_what_it_served() {
    let mut world = World::with_limits(&VolatileStore::create, limits());
    let commands = narrowed_replays(&mut world);
    let before = &commands[..6];
    let bodies = frames(&commands[..7], Some(hiding_policy()));
    let body = &bodies[6];
    assert_eq!(body[2], TAG_REPLAY_PAGE);
    let recovered = |body: &[u8]| {
        let mut store = World::with_limits(&VolatileStore::create, limits()).store;
        for command in before {
            assert!(store.apply(command).committed_now());
        }
        replay_frame_body(body, &mut store).map(|()| store.snapshot().unwrap())
    };
    let state = recovered(body).unwrap();
    let given: Vec<_> = state.publications.values().collect();
    let given = given.iter().filter_map(|row| row.retained_version);
    let first = [3, 4].map(|seq| publication_id(world.epoch, seq));
    assert!(given.eq(first), "r/1 and r/2 as they were");
    // The record ends with the messages, then where the page stops.
    let last = body.len() - 4 - 32;
    let mut unknown = body.clone();
    unknown[last..last + 32].fill(0xff);
    assert!(matches!(recovered(&unknown), Err(OpenError::Corrupt)));
    assert!(matches!(recovered(&body[..last]), Err(OpenError::Corrupt)));
    let mut of_a_claim = 1u16.to_be_bytes().to_vec();
    let page = Page {
        served: Vec::new(),
        after: None,
    };
    let claim = &commands
        .iter()
        .find(|command| matches!(command.recipe.get(), Recipe::ClaimDelivery(_)));
    encode_ruled_record(&mut of_a_claim, claim.unwrap(), &Ruling::Page(Ok(page)));
    assert!(matches!(recovered(&of_a_claim), Err(OpenError::Corrupt)));
    // A retained message shares its content, another has its own.
    world.route_revision = state.route_revision;
    let live = world.admission(20, 20, b"live", &[world.b]);
    let mut store = VolatileStore::reopen(state);
    assert!(store.apply(&live).committed_now());
    let mut names_it = body.clone();
    let id = publication_id(world.epoch, 20);
    names_it[last..last + 32].copy_from_slice(&id.to_be_bytes());
    let refused = replay_frame_body(&names_it, &mut store);
    assert!(matches!(refused, Err(OpenError::Corrupt)));
}

/// Each replay under way holds the text of the row of its filter.
#[test]
fn a_replay_shares_the_text_of_its_filter() {
    let mut world = World::with_limits(&VolatileStore::create, limits());
    let commands = narrowed_replays(&mut world);
    let mut store = World::with_limits(&VolatileStore::create, limits()).store;
    for command in &commands[..4] {
        assert!(store.apply(command).committed_now());
    }
    for store in [&VolatileStore::reopen(store.snapshot().unwrap()), &store] {
        assert_eq!(store.streams.len(), 2);
        for (_, replay) in store.streams.rows().iter() {
            let filter = replay.filter.as_slice();
            let (held, _) = store.routes.get_key_value(filter).unwrap();
            assert!(replay.filter.shares_storage_with(held));
        }
    }
}

/// A wide publication comes back from its record as it was, its targets
/// included; a refused one is refused again.
#[test]
fn a_wide_publication_comes_back_from_its_record() {
    let world = wide_conformance::world();
    let state = world.store.snapshot().unwrap();
    // With one target less at most, each is refused.
    let mut narrow = state.clone();
    narrow.limits.max_targets_per_admission -= 1;
    for command in wide(&world, wide_conformance::SEQUENCE) {
        let mut body = 1u16.to_be_bytes().to_vec();
        encode_command_record(&mut body, &command);
        for (state, admitted) in [(&state, true), (&narrow, false)] {
            let mut store = VolatileStore::reopen(state.clone());
            let applied = store.apply(&command);
            assert_eq!((applied.wrote(), applied.committed_now()), (true, admitted));
            let mut recovered = VolatileStore::reopen(state.clone());
            replay_frame_body(&body, &mut recovered).unwrap();
            assert_eq!(recovered.snapshot(), store.snapshot());
        }
    }
}

/// The pages of a sweep that stops within a message come back from their
/// records.
#[test]
fn the_slices_of_a_wide_message_come_back_from_their_records() {
    let world = wide_conformance::world_with_a_wide_message_that_expires();
    let state = world.store.snapshot().unwrap();
    let mut store = VolatileStore::reopen(state.clone());
    let mut recovered = VolatileStore::reopen(state);
    let (mut after, mut within) = (None, 0);
    loop {
        let mut body = 1u16.to_be_bytes().to_vec();
        encode_expire_messages_record(&mut body, at(2), after, 4);
        replay_frame_body(&body, &mut recovered).unwrap();
        after = store.expire_messages(at(2), after, 4).unwrap().next;
        assert_eq!(recovered.snapshot(), store.snapshot());
        match after {
            None => break,
            Some(ExpiryCursor::WithinPublication(_)) => within += 1,
            Some(ExpiryCursor::AfterPublication(_)) => {}
        }
    }
    assert_eq!(within, 2);
}

/// A sweep whose cursor is of no kind, or whose limit no caller may give,
/// is damage.
#[test]
fn a_sweep_out_of_its_bounds_is_damage() {
    let now = MessageTime { logical: 1 };
    let sweep = |limit| {
        let mut body = 1u16.to_be_bytes().to_vec();
        encode_expire_messages_record(&mut body, now, None, limit);
        body
    };
    let mut of_no_kind = sweep(1);
    let kind = of_no_kind.len() - 5;
    of_no_kind[kind] = 3;
    for body in [of_no_kind, sweep(0), sweep(5)] {
        let mut store = VolatileStore::create(StoreIncarnation::new(9), limits());
        let read = replay_frame_body(&body, &mut store);
        assert!(matches!(read, Err(OpenError::Corrupt)));
    }
}

/// A state that a defect of the store damaged, so that no opening would
/// accept it, never replaces the checkpoint before it. Every attempt is
/// refused as the first, whatever the store does since; writes are
/// refused once `.mlog.next` is at its cap; an opening that finds the
/// same state is refused and keeps every file. Nothing acknowledged is
/// lost: an opening without the defect finds it all.
#[test]
fn a_state_that_fails_its_check_is_never_installed() {
    const DAMAGE: u64 = 1;
    let damage = |store: &mut VolatileStore| {
        let held = store.accounts.payload_bytes.get();
        store.accounts.payload_bytes = PayloadBytes::new(held + DAMAGE);
    };
    let directory =
        std::env::temp_dir().join(format!("mqttiumd-failed-check-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let path = directory.join("store.sqlite");
    let limits = Limits {
        budget: Budget::of(1024 * 1024),
        references: Shares::of(256),
        exchange_slots: ExchangeSlots::new(128),
        receipt_slots: ReceiptLimit::of(256),
        ..fixture_limits()
    };
    let mut world = World::with_limits(
        &|incarnation, limits| {
            LogStore::open_or_create(&path, incarnation, limits, None, false).unwrap()
        },
        limits,
    );
    let start = world.store.wal_len();
    world.store.set_checkpoint_bytes(start + 2048);
    let mut sequence = 0;
    // Each write finds the image of the one before ended.
    let mut writes = |world: &mut World<LogStore>| {
        while world.store.image_in_progress() {
            std::thread::sleep(Duration::from_millis(1));
        }
        sequence += 1;
        let packet = u16::try_from(sequence).unwrap();
        let command = world.admission(sequence, packet, &[0x5a; 200], &[world.b]);
        world.store.apply(&command).committed_now()
    };

    damage(&mut world.store.store);
    let written = (0..64).take_while(|_| writes(&mut world)).count();
    assert!(written < 64, "refused at the cap");
    let failures = world.store.checkpoint_stats().failures;
    assert!(failures >= 1);
    assert_eq!(
        world.store.take_checkpoint_failure_notice(),
        Some(ReadError::InvalidData.code())
    );
    // The store is whole again, and the state of the rotation the same.
    let held = world.store.store.accounts.payload_bytes.get();
    world.store.store.accounts.payload_bytes = PayloadBytes::new(held - DAMAGE);
    std::thread::sleep(CHECKPOINT_RETRY_AFTER);
    // The first starts the attempt, the next finds it failed.
    assert!(!writes(&mut world) && !writes(&mut world));
    assert_eq!(world.store.checkpoint_stats().failures, failures + 1);

    let acknowledged = world.store.snapshot().unwrap();
    let (wal_path, next_path) = (world.store.wal_path.clone(), world.store.next_path.clone());
    drop(world);
    let files = || {
        // A segment is read up to the end of what was written to it.
        [&path, &wal_path, &next_path].map(|path| {
            let mut bytes = std::fs::read(path).unwrap();
            bytes.truncate(bytes.iter().rposition(|byte| *byte != 0).unwrap() + 1);
            bytes
        })
    };
    let kept = files();
    {
        let (mut store, stored) =
            StoredState::read(&path, None, |rows| VolatileStore::of_rows(rows)).unwrap();
        let (revision, incarnation) = (store.revision, store.ledger.incarnation());
        store.follow_file().unwrap();
        damage(&mut store);
        let paths = LogPaths {
            path: &path,
            wal_path: &wal_path,
            next_path: &next_path,
        };
        let read = read_log(&paths, &mut store, revision, incarnation).unwrap();
        let LogRead::Rotation(rotation) = read else {
            panic!("a rotation in progress");
        };
        let lease = stored.into_lease().unwrap();
        let points = &mut Points::default();
        let mut at = StateAt {
            path: path.clone(),
            id: file_id(&std::fs::metadata(&path).unwrap()),
            temp_dir: own_temp_dir(points, &path).unwrap(),
            policy: None,
            lease: Arc::new(lease),
            contents: Contents::InMemory,
        };
        let opened = complete_rotation(&paths, rotation, &mut at, points);
        assert!(matches!(
            opened.err(),
            Some(OpenError::Read(ReadError::InvalidData))
        ));
    }
    assert!(files() == kept, "every file is kept");

    let incarnation = acknowledged.ledger.incarnation();
    let store = LogStore::open_or_create(&path, incarnation, limits, None, true).unwrap();
    assert_eq!(store.snapshot().unwrap(), acknowledged);
    drop(store);
    std::fs::remove_dir_all(&directory).unwrap();
}

/// The comparison of two tags: equal only when every byte is, whichever
/// byte differs, and never for tags of different lengths.
#[test]
fn tags_are_equal_only_when_every_byte_is() {
    let tag = FooterKey::new(&[7; 16]).footer_tag(44, 100);
    assert!(tags_equal(&tag, &tag));
    for at in 0..tag.len() {
        let mut other = tag;
        other[at] ^= 0x80;
        assert!(!tags_equal(&tag, &other), "byte {at}");
    }
    assert!(!tags_equal(&tag, &tag[..11]));
    assert!(tags_equal(&[], &[]));
}

/// RFC 4231, test cases 1 and 2: the HMAC-SHA-256 built on `sha2`.
#[test]
fn footer_mac_is_hmac_sha256() {
    let mac = FooterKey::new(&[0x0b; 20]).mac(b"Hi There");
    assert_eq!(
        mac[..],
        [
            0xb0, 0x34, 0x4c, 0x61, 0xd8, 0xdb, 0x38, 0x53, 0x5c, 0xa8, 0xaf, 0xce, 0xaf, 0x0b,
            0xf1, 0x2b, 0x88, 0x1d, 0xc2, 0x00, 0xc9, 0x83, 0x3d, 0xa7, 0x26, 0xe9, 0x37, 0x6c,
            0x2e, 0x32, 0xcf, 0xf7,
        ]
    );
    let mac = FooterKey::new(b"Jefe").mac(b"what do ya want for nothing?");
    assert_eq!(
        mac[..],
        [
            0x5b, 0xdc, 0xc1, 0x46, 0xbf, 0x60, 0x75, 0x4e, 0x6a, 0x04, 0x24, 0x26, 0x08, 0x95,
            0x75, 0xc7, 0x5a, 0x00, 0x3f, 0x08, 0x9d, 0x27, 0x39, 0x83, 0x9d, 0xec, 0x58, 0xb9,
            0x64, 0xec, 0x38, 0x43,
        ]
    );
}

/// The tag binds the offset and the length of its frame.
#[test]
fn a_footer_tag_binds_offset_length_and_key() {
    let key = FooterKey::new(&[7; 16]);
    let tag = key.footer_tag(44, 100);
    assert_ne!(tag, key.footer_tag(45, 100));
    assert_ne!(tag, key.footer_tag(44, 101));
    assert_ne!(tag, FooterKey::new(&[8; 16]).footer_tag(44, 100));
    assert_eq!(tag, key.footer_tag(44, 100));
}

/// What is read in a header: whether it is sealed.
fn reads(header: &[u8; 44]) -> Result<bool, OpenError> {
    decode_wal_header(header).map(|header| header.sealed)
}

/// Every header a torn write of the seal can leave: the seal changes
/// the low byte of the flags and, written whole, the four bytes of the
/// check; a power loss keeps any subset of the bytes written. A mix is
/// read exactly when its check is the check of the header with either
/// legal flags value, and then as the flags byte says; anything else is
/// refused. No other damage is masked: a single bit flipped anywhere in
/// either header, the flags included, is refused.
#[test]
fn every_torn_mix_of_the_seal_reads_as_a_header_or_is_refused() {
    let unsealed = encode_wal_header(StoreIncarnation::new(7), 41, &[0x5c; 16]);
    let mut whole = unsealed;
    whole[7] = 0x07;
    let check = crc32c(&whole[..40]);
    whole[40..44].copy_from_slice(&check.to_be_bytes());
    let differing: Vec<usize> = (0..44).filter(|&i| unsealed[i] != whole[i]).collect();
    assert!(differing.contains(&7) && differing.iter().all(|&i| i == 7 || i >= 40));
    let mut accepted = 0;
    for mask in 0..(1u32 << differing.len()) {
        let mut mix = unsealed;
        for (bit, &at) in differing.iter().enumerate() {
            if mask & (1 << bit) != 0 {
                mix[at] = whole[at];
            }
        }
        let check_of_either = mix[40..44] == unsealed[40..44] || mix[40..44] == whole[40..44];
        let sealed_flag = mix[7] == 0x07;
        match reads(&mix) {
            Ok(sealed) => {
                assert!(check_of_either, "{mix:02x?}");
                assert_eq!(sealed, sealed_flag, "{mix:02x?}");
                accepted += 1;
            }
            Err(error) => {
                assert!(!check_of_either, "{mix:02x?}");
                assert!(matches!(error, OpenError::Corrupt), "{error:?}");
            }
        }
    }
    assert_eq!(
        accepted, 4,
        "both headers, and both flags with either check"
    );

    let mut one_byte = unsealed;
    one_byte[7] = 0x07;
    for base in [unsealed, whole, one_byte] {
        for at in 0..44 {
            for bit in 0..8 {
                let mut damaged = base;
                damaged[at] ^= 1 << bit;
                assert!(
                    reads(&damaged).is_err(),
                    "byte {at} bit {bit} of {base:02x?}"
                );
            }
        }
    }
}

/// The seal writes one byte of the segment, the low byte of the
/// flags, and nothing else: a write that a medium cannot tear. The
/// segment then reads as sealed.
#[test]
fn the_seal_changes_one_byte_of_the_segment() {
    let dir = std::env::temp_dir().join(format!("mqttiumd-log-seal-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("temp dir");
    let path = dir.join("segment");
    let unsealed = encode_wal_header(StoreIncarnation::new(7), 41, &[0x5c; 16]);
    let mut bytes = unsealed.to_vec();
    bytes.extend_from_slice(&[0xa5; 600]);
    std::fs::write(&path, &bytes).expect("segment");
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .expect("segment");
    seal_segment(&file).expect("seal");
    let sealed = std::fs::read(&path).expect("segment");
    let changed: Vec<usize> = (0..bytes.len())
        .filter(|&i| bytes[i] != sealed[i])
        .collect();
    assert_eq!(changed, vec![7]);
    assert_eq!(sealed.len(), bytes.len());
    let header: [u8; 44] = sealed[..44].try_into().expect("header");
    assert!(reads(&header).expect("sealed header"));
    // Sealing again changes nothing.
    seal_segment(&file).expect("seal again");
    assert_eq!(std::fs::read(&path).expect("segment"), sealed);
    let _ = std::fs::remove_dir_all(&dir);
}

/// On an injected WAL frame failure (a read-only WAL handle), a command
/// or group that needs no write — such as a committed retry paired with a
/// fresh admission at revision `u64::MAX` — is detected before flushing
/// and keeps its real answers instead of being masked by `Commit`.
/// When a member actually needs a write on the same broken WAL, both
/// `apply` and `apply_group` still report `Commit`.
#[test]
fn frame_failure_does_not_mask_no_write_answers_at_max_revision() {
    use std::fs::File;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    use mqttiumd_lab::store::conformance::{World, fixture_limits};
    use mqttiumd_lab::store::durable::MemoryStore;
    use mqttiumd_store_api::{Applied, DurableStore, UnknownCause};

    use super::LogStore;

    static NEXT: AtomicU64 = AtomicU64::new(0);
    struct TempDir(PathBuf);
    impl TempDir {
        fn new(name: &str) -> Self {
            let dir = std::env::temp_dir().join(format!(
                "mqttiumd-log-frame-fail-{name}-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir_all(&dir).expect("temp dir");
            Self(dir)
        }
    }
    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    let log_dir = TempDir::new("log");
    let log_path = log_dir.0.join("store.sqlite");
    let limits = fixture_limits();
    let mut world = World::with_limits(
        &|incarnation, lim| {
            LogStore::open_or_create(&log_path, incarnation, lim, None, false)
                .expect("open log store")
        },
        limits,
    );

    let committed = world.admission(1, 7, b"payload", &[world.b]);
    let first = world.store.apply(&committed);
    assert!(first.committed_now(), "{first:?}");

    // Compare against the reference store, which holds the same at u64::MAX.
    let mut state = world.store.snapshot().expect("snapshot");
    let saved_revision = state.revision;
    state.revision = u64::MAX;
    let mut reference = MemoryStore::reopen(state);

    let fresh = world.admission(2, 8, b"payload", &[world.c]);
    let expected_group = [&committed, &fresh].map(|command| reference.apply(command));
    let expected_single = reference.apply(&fresh);
    assert!(!expected_group[0].wrote() && !expected_group[0].committed_now());
    assert_eq!(
        expected_group[1],
        Applied::unknown(UnknownCause::RevisionExhausted)
    );
    assert_eq!(expected_single, expected_group[1]);

    // Inject a deterministic WAL frame write failure (read-only fd) at u64::MAX.
    world.store.store.revision = u64::MAX;
    world.store.wal = File::open(&world.store.wal_path).expect("read-only wal");
    let wal_len_before = world.store.wal_len;

    let got_group = world
        .store
        .apply_group(&[&committed, &fresh])
        .expect("log group");
    assert_eq!(got_group, expected_group);
    assert_eq!(world.store.wal_len, wal_len_before);

    let got_single = world.store.apply(&fresh);
    assert_eq!(got_single, expected_single);
    assert_eq!(world.store.wal_len, wal_len_before);

    // With revision room restored, the same broken WAL fails writes with Commit.
    world.store.store.revision = saved_revision;
    assert_eq!(
        world.store.apply(&fresh),
        Applied::unknown(UnknownCause::Commit)
    );
    assert_eq!(
        world
            .store
            .apply_group(&[&committed, &fresh])
            .expect("log group"),
        vec![Applied::unknown(UnknownCause::Commit); 2]
    );
}

#[test]
fn replay_frame_body_refuses_truncated_page_and_purge_counts() {
    let mut store = VolatileStore::create(StoreIncarnation::new(1), limits());

    // TAG_END_DELIVERIES declaring max rows with zero entry bytes left.
    let mut purge_body = Vec::new();
    purge_body.extend_from_slice(&1u16.to_be_bytes());
    purge_body.push(super::TAG_END_DELIVERIES);
    purge_body
        .extend_from_slice(&(mqttiumd_store_api::POLICY_PURGE_PAGE_ROWS as u16).to_be_bytes());
    assert!(matches!(
        replay_frame_body(&purge_body, &mut store),
        Err(OpenError::Corrupt)
    ));

    // TAG_REPLAY_PAGE declaring PAGE_SIZE messages with zero bytes left.
    let world = World::with_limits(&VolatileStore::create, limits());
    let recipe = of(Recipe::ReplayPage(ReplayPage {
        operation: operation_id(world.epoch, 1),
        session: world.b,
        session_revision: Revision::new(1),
        cutoff: Revision::new(1),
        change: 0,
        first_publication: publication_id(world.epoch, 1),
        limit: PAGE_SIZE,
        observed: at(0),
    }));
    let bytes = recipe.recipe.to_canonical_bytes();
    let mut served_body = Vec::new();
    served_body.extend_from_slice(&1u16.to_be_bytes());
    served_body.push(TAG_REPLAY_PAGE);
    served_body.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    served_body.extend_from_slice(&bytes);
    served_body.extend_from_slice(&PAGE_SIZE.to_be_bytes());
    assert!(matches!(
        replay_frame_body(&served_body, &mut store),
        Err(OpenError::Corrupt)
    ));
}
