//! A file that is sound for SQLite is not yet the state of a store: each damage
//! of a row is refused by an inspection and by a start, with its cause.

use std::path::Path;

use mqttiumd_store_api::{
    DurableState, DurableStore, Limits, MAX_CLIENT_ID_BYTES, ReadBudget, ReadError,
    RecoveryRefused, STORED_TOPIC_BYTES,
};
use mqttiumd_store_sqlite::inspect;
use mqttiumd_store_volatile::Contents;

use super::{Files, start, states};

/// Who refuses a damage.
#[derive(Clone, Copy, PartialEq, Eq)]
enum By {
    Both,
    /// An inspection alone, which reads the whole state at once.
    Inspection,
    /// A start alone: it also holds the rows of a table against the others.
    Start,
}

/// A start as far as its first page of recovery, before which nothing is served.
fn served(path: &Path, limits: Limits, contents: Contents) -> Result<(), ReadError> {
    let store = start(path, limits, contents).map_err(|error| error.read_error())?;
    match store.recover(None, 64) {
        Ok(_) => Ok(()),
        Err(RecoveryRefused::Read(error)) => Err(error),
        Err(other) => panic!("{other:?}"),
    }
}

/// The file of `state`, once `sound` changed it, is read; with `damage` in it,
/// it is refused for the cause `expected`.
fn refused_by(by: By, state: &DurableState, sound: &str, damage: &str, expected: ReadError) {
    let read = |damage: &str, expected: Result<(), ReadError>| {
        let files = Files::of(state);
        for change in [sound, damage] {
            if !change.is_empty() {
                files.change(change);
            }
        }
        if by != By::Start {
            let read = inspect(&files.path()).map(drop);
            assert_eq!(read, expected, "{sound} {damage}");
        }
        if by != By::Inspection {
            for contents in [Contents::InMemory, Contents::OnFile] {
                let read = served(&files.path(), state.limits, contents);
                assert_eq!(read, expected, "{contents:?}: {sound} {damage}");
            }
        }
    };
    read("", Ok(()));
    read(damage, Err(expected));
}

fn refused(state: &DurableState, damage: &str, expected: ReadError) {
    refused_by(By::Both, state, "", damage, expected);
}

fn invalid(state: &DurableState, damages: &[&str]) {
    for damage in damages {
        refused(state, damage, ReadError::InvalidData);
    }
}

/// What a sound message becomes.
const REPLAYED: &str = "UPDATE publications SET retain=1, retained_version=zeroblob(32); \
                        UPDATE obligations SET cause=2, retain=1;";
const EXPIRING: &str = "INSERT INTO session_clock \
                        VALUES (1, zeroblob(32), zeroblob(8), zeroblob(8), zeroblob(8)); \
                        UPDATE publications SET expiry_from=zeroblob(8), expiry_interval=60;";
const CLAIMED: &str = "INSERT INTO outbound(publication,idx,target,target_revision,packet_id,claim) \
     SELECT publication, idx, target, target_revision, 7, \
     CAST((SELECT incarnation FROM meta) || zeroblob(24) AS BLOB) FROM obligations;";
const RELEASED: &str = "UPDATE obligations SET qos=2; \
     INSERT INTO outbound(publication,idx,target,target_revision,packet_id,claim) \
     SELECT publication, idx, target, target_revision, 7, \
     CAST((SELECT incarnation FROM meta) || zeroblob(24) AS BLOB) FROM obligations; \
     UPDATE obligations SET phase=2;";

#[test]
fn a_damaged_copy_is_refused() {
    invalid(
        &states::message(1),
        &[
            "UPDATE obligations SET qos=99",
            "UPDATE obligations SET qos=0, cause=99",
            "UPDATE obligations SET qos=2, phase=99",
            "UPDATE obligations SET cause=99",
            "UPDATE obligations SET retain=99",
            "UPDATE obligations SET phase=99",
            "UPDATE obligations SET phase=2",
            "UPDATE obligations SET cause=2",
            "UPDATE obligations SET retain=1",
            "UPDATE publications SET qos=99",
            "UPDATE publications SET retained_version=zeroblob(32)",
            "DELETE FROM publications",
        ],
    );
}

#[test]
fn a_copy_for_no_session_of_the_file_is_refused() {
    let state = states::message(1);
    for damage in [
        "UPDATE obligations SET target=x'0000000000000063'",
        "UPDATE obligations SET target_revision=x'0000000000000063'",
    ] {
        refused_by(By::Start, &state, "", damage, ReadError::InvalidData);
    }
}

#[test]
fn contradictory_replay_flags_are_refused() {
    let state = states::message(1);
    for damage in [
        "UPDATE obligations SET cause=1",
        "UPDATE obligations SET retain=0",
        "UPDATE publications SET retain=0",
        "UPDATE publications SET retained_version=NULL",
        "UPDATE publications SET retained_version=id",
    ] {
        refused_by(By::Both, &state, REPLAYED, damage, ReadError::InvalidData);
    }
    invalid(
        &states::replayed(),
        &[
            "UPDATE obligations SET retain=99",
            "UPDATE obligations SET cause=99",
            "UPDATE obligations SET retain=0",
            "UPDATE publications SET retained_version=NULL WHERE retained_version IS NOT NULL",
        ],
    );
}

#[test]
fn a_damaged_lifetime_of_a_message_is_refused() {
    let state = states::message(1);
    invalid(
        &state,
        &[
            "UPDATE publications SET expiry_from=zeroblob(8)",
            "UPDATE publications SET expiry_interval=60",
        ],
    );
    for damage in [
        "UPDATE publications SET expiry_from=zeroblob(7)",
        "UPDATE publications SET expiry_interval=4294967296",
        "UPDATE publications SET expiry_interval=-1",
        "DELETE FROM session_clock",
        "UPDATE obligations SET phase=2",
    ] {
        refused_by(By::Both, &state, EXPIRING, damage, ReadError::InvalidData);
    }
}

#[test]
fn a_claim_that_is_not_that_of_its_copy_is_refused() {
    let state = states::message(1);
    for (sound, damage) in [
        (CLAIMED, "DELETE FROM obligations"),
        (CLAIMED, "UPDATE obligations SET target=zeroblob(8)"),
        (
            CLAIMED,
            "UPDATE obligations SET target_revision=zeroblob(8)",
        ),
        (CLAIMED, "UPDATE obligations SET qos=0"),
        (CLAIMED, "UPDATE obligations SET cause=99"),
        (
            CLAIMED,
            "UPDATE outbound SET target_revision=x'0000000000000063'",
        ),
        (CLAIMED, "UPDATE outbound SET target=x'0000000000000003'"),
        (CLAIMED, "UPDATE outbound SET claim=zeroblob(32)"),
        (RELEASED, "UPDATE obligations SET qos=1"),
    ] {
        refused_by(By::Both, &state, sound, damage, ReadError::InvalidData);
    }
}

/// The name of a topic is that of an outgoing PUBLISH: a corrupt one never
/// reaches the encoder.
#[test]
fn a_corrupt_topic_name_is_refused_where_the_row_is_read() {
    let state = states::message(1);
    for name in ["x''", "'a/+'", "'a/#'", "'#'", "x'62616400'", "x'ff'"] {
        let damage = format!("UPDATE publications SET topic=CAST({name} AS BLOB)");
        refused(&state, &damage, ReadError::InvalidData);
    }
}

#[test]
fn a_receipt_that_does_not_decode_is_refused() {
    invalid(
        &states::subscribed(),
        &["UPDATE operations SET facts=zeroblob(15) WHERE decision=4"],
    );
    invalid(&states::message(1), &["UPDATE operations SET decision=99"]);
}

#[test]
fn duplicate_evidence_and_an_oversized_receipt_are_refused() {
    let state = states::message(1);
    invalid(
        &state,
        &["INSERT INTO fences(id) SELECT id FROM operations"],
    );
    let most = ReadBudget::SNAPSHOT.max_field_bytes;
    let oversized = format!("UPDATE operations SET recipe=zeroblob({})", most + 1);
    refused_by(
        By::Inspection,
        &state,
        "",
        &oversized,
        ReadError::LimitExceeded,
    );

    let files = Files::of(&state);
    let conn = rusqlite::Connection::open(files.path()).expect("the file");
    conn.execute_batch("DROP TABLE receipt_origins")
        .expect("dropped");
    drop(conn);
    assert_eq!(inspect(&files.path()), Err(ReadError::Unavailable));
    let refused = start(&files.path(), state.limits, Contents::InMemory).expect_err("no table");
    assert_eq!(refused.read_error(), ReadError::Unavailable);
}

#[test]
fn an_invalid_route_never_panics_or_claims_an_allocation_failure() {
    let state = states::sessions();
    invalid(&state, &["UPDATE routes SET qos=99"]);
    for options in [-1, 1, 3, 48, 64, 256] {
        let damage = format!("UPDATE routes SET options={options}");
        refused(&state, &damage, ReadError::InvalidData);
    }
    for filter in [
        "'a#'",
        "'a/++'",
        "x''",
        "x'62616400'",
        "x'ff'",
        "'$share/group'",
        "'$share//a'",
    ] {
        let damage = format!("UPDATE routes SET topic=CAST({filter} AS BLOB)");
        refused(&state, &damage, ReadError::InvalidData);
    }
    let oversized = format!(
        "UPDATE routes SET topic=CAST(printf('%.{0}c', 'a') AS BLOB)",
        STORED_TOPIC_BYTES + 1
    );
    refused(&state, &oversized, ReadError::LimitExceeded);
}

/// A replay belongs to a subscription and starts with a commit.
#[test]
fn a_replay_without_its_subscription_or_its_commit_is_damage() {
    let state = states::sessions();
    let replay = |filter: &str, cutoff: &str| {
        format!(
            "INSERT INTO replay_streams(session,cutoff_rev,change,qos,options,filter) \
             SELECT session, {cutoff}, 0, 1, 0, {filter} FROM routes LIMIT 1;"
        )
    };
    let now = "(SELECT revision FROM meta)";
    let sound = replay("topic", now);
    for (sound, damage, by) in [
        ("", replay("x'ff'", now), By::Both),
        ("", replay("CAST('other' AS BLOB)", now), By::Start),
        ("", replay("topic", "x'ffffffffffffffff'"), By::Start),
        (&sound, "DELETE FROM routes".to_owned(), By::Start),
    ] {
        refused_by(by, &state, sound, &damage, ReadError::InvalidData);
    }
}

/// A replay has the QoS and the options of its SUBSCRIBE.
#[test]
fn a_damaged_replay_is_refused() {
    invalid(
        &states::owed(),
        &[
            "UPDATE replay_streams SET qos=3",
            "UPDATE replay_streams SET options=-1",
            "UPDATE replay_streams SET options=48",
        ],
    );
}

/// What a topic had is kept as what it has, from a commit to a later one.
#[test]
fn a_damaged_message_kept_for_a_replay_is_refused() {
    invalid(
        &states::owed(),
        &[
            "DELETE FROM kept",
            "UPDATE kept SET publication=zeroblob(32)",
            "UPDATE kept SET publication=(SELECT publication FROM retained)",
            "UPDATE kept SET topic=CAST('other' AS BLOB)",
            "UPDATE kept SET producer_client_id=x'ff'",
            "UPDATE kept SET stored_rev=ended_rev",
            "UPDATE kept SET ended_rev=stored_rev",
            "UPDATE kept SET ended_rev=x'ffffffffffffffff'",
            "UPDATE meta SET used_kept=zeroblob(8)",
            "UPDATE meta SET used_kept_bytes=zeroblob(8)",
        ],
    );
}

#[test]
fn a_damaged_session_is_refused() {
    let state = states::sessions();
    invalid(
        &state,
        &[
            "DELETE FROM routes; UPDATE sessions SET state=99",
            "UPDATE sessions SET expiry=-1",
        ],
    );
    let oversized = format!(
        "UPDATE sessions SET client_id=zeroblob({})",
        MAX_CLIENT_ID_BYTES + 1
    );
    refused(&state, &oversized, ReadError::LimitExceeded);

    // It ended its connection, and lasts one second more.
    let detached = "INSERT INTO session_clock \
         VALUES (1, zeroblob(32), zeroblob(8), zeroblob(8), zeroblob(8)); \
         UPDATE sessions SET expiry=3, deadline=x'000000003b9aca00', \
         opened_by=CAST((SELECT incarnation || last_opened FROM meta) \
         || zeroblob(15) || x'01' AS BLOB) WHERE client_id=CAST('p1-c' AS BLOB); \
         UPDATE sessions SET detached_by=opened_by WHERE opened_by IS NOT NULL;";
    for damage in [
        "UPDATE sessions SET deadline=NULL",
        "UPDATE sessions SET deadline=zeroblob(8)",
        "DELETE FROM session_clock",
    ] {
        refused_by(By::Both, &state, detached, damage, ReadError::InvalidData);
    }
}

#[test]
fn a_damaged_retained_message_is_refused() {
    invalid(
        &states::copy_and_retained(),
        &[
            "UPDATE publications SET qos=99 WHERE id IN (SELECT publication FROM retained)",
            "UPDATE retained SET producer_client_id=x'ff'",
            // Its bytes are counted before it is read.
            "UPDATE retained SET producer_client_id=zeroblob(65536)",
            "UPDATE retained SET publication=zeroblob(32)",
        ],
    );
}

#[test]
fn a_damaged_will_is_refused() {
    invalid(
        &states::will(),
        &[
            "UPDATE wills SET retain=2",
            "UPDATE wills SET properties=x'ff'",
            // The Will of a connection, and its session has none.
            "UPDATE sessions SET detached_by=opened_by WHERE opened_by IS NOT NULL",
            "UPDATE wills SET id=CAST(substr(id,1,24) || zeroblob(8) AS BLOB)",
            "UPDATE wills SET client_id=CAST('other-client' AS BLOB)",
            "UPDATE sessions SET opened_by=NULL WHERE opened_by IS NOT NULL",
        ],
    );
}

/// What the file counted is what the opening of a store holds against its
/// limits: rows that are not those are a damage, not a size.
#[test]
fn what_the_metadata_does_not_match_is_a_damage() {
    for column in [
        "used_payloads",
        "used_payload_bytes",
        "used_publication_bytes",
        "used_wills",
        "used_will_bytes",
        "used_retained",
        "used_retained_bytes",
    ] {
        let damage = format!("UPDATE meta SET {column}=x'0000000000000001'");
        invalid(&states::sessions(), &[&damage]);
    }
}

/// Neither a name that leads to no content, or to that of another message, nor
/// a content that was not counted passes the start.
#[test]
fn a_start_refuses_a_content_that_is_not_the_one_it_names() {
    invalid(
        &states::copy_and_retained(),
        &[
            "UPDATE publications SET content = 1",
            "UPDATE publications SET content = 2",
            "UPDATE publications SET content = 3 - content",
            "UPDATE publications SET content = 3 WHERE content = 1",
            "UPDATE publications SET content = 3 WHERE content = 2",
            "UPDATE publications SET content = NULL WHERE content = 1",
            "UPDATE publications SET content = NULL WHERE content = 2",
            "UPDATE payloads SET id = zeroblob(32) WHERE number = 1",
            "DELETE FROM payloads WHERE number = 2",
            "INSERT INTO payloads (id, refs, crc, bytes) \
             SELECT zeroblob(32), refs, crc, bytes FROM payloads",
        ],
    );
}

/// The start of a store sees the contents by the messages that name them.
#[test]
fn a_content_that_no_message_names_is_refused() {
    let damage = "INSERT INTO payloads (id, refs, crc, bytes) \
         SELECT zeroblob(32), refs, 0, x'' FROM payloads; \
         UPDATE meta SET used_payloads=x'0000000000000002'";
    refused_by(
        By::Start,
        &states::message(2),
        "",
        damage,
        ReadError::InvalidData,
    );
}

/// The deliveries of a message are made by one commit, which the store has once.
#[test]
fn a_message_with_deliveries_of_two_commits_is_refused() {
    let damage = "UPDATE obligations SET order_rev=x'0000000000000001' WHERE idx=1";
    refused_by(
        By::Start,
        &states::message(2),
        "",
        damage,
        ReadError::InvalidData,
    );
}

/// No key refuses two contents of one identity: the reading of a whole state
/// does, where the second would hide the first.
#[test]
fn two_contents_of_one_identity_are_not_read_as_one() {
    let damage = "UPDATE payloads SET id = (SELECT id FROM payloads WHERE number = 1); \
         UPDATE publications SET payload = (SELECT id FROM payloads WHERE number = 1)";
    refused_by(
        By::Inspection,
        &states::two_messages(),
        "",
        damage,
        ReadError::InvalidData,
    );
}

/// A content is not the one that was stored: whoever reads its bytes finds it.
/// The start of a store that leaves them in the file does not read them, and
/// the reading of that one content does.
#[test]
fn an_altered_content_is_found_where_it_is_read() {
    let state = states::two_messages();
    let altered = "UPDATE payloads SET bytes = zeroblob(length(bytes)) WHERE number = 2";
    let its_check = "UPDATE payloads SET crc = crc + 1 - 2 * (crc & 1) WHERE number = 2";
    for damage in [altered, its_check] {
        refused_by(By::Inspection, &state, "", damage, ReadError::InvalidData);
        let files = Files::of(&state);
        let (path, limits) = (files.path(), state.limits);
        files.change(damage);
        let in_memory = served(&path, limits, Contents::InMemory);
        assert_eq!(in_memory, Err(ReadError::InvalidData), "{damage}");
        let store = start(&path, limits, Contents::OnFile).unwrap();
        assert!(store.recover(None, 64).is_ok());
        assert_eq!(store.snapshot().map(drop), Err(ReadError::InvalidData));
    }
}
