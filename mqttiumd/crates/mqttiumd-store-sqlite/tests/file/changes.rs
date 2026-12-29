//! The changes of a state in the file that holds an earlier one, and the
//! write-ahead log that takes them first.

use mqttiumd_contract::ids::DeliveryId;
use mqttiumd_contract::ids::{
    InboundPacketId, OperationId, PayloadId, PublicationId, Revision, SessionId,
};
use mqttiumd_contract::receipts::ReceiptClosure;
use mqttiumd_contract::subscription_id::SubscriptionIds;
use mqttiumd_contract::will::WillIntent;
use mqttiumd_lab::store::conformance::accounts_match_what_is_held;
use mqttiumd_store_api::{
    DurableState, InboundRecord, KeptRecord, ObligationRecord, OperationRecord, OutboundRecord,
    PayloadRecord, PublicationRecord, ReadError, ReplayStreamRecord, RetainedRecord, RouteTarget,
    SessionRecord,
};
use mqttiumd_store_sqlite::{
    ChangedRows, Journal, StaleRow, StateFile, StateMeta, StateRows, StoredState, Written,
    acquire_writer_lock, inspect,
};

use super::{Files, states};

/// Every row of `before` leaves, and every row of `after` comes.
struct Replaced<'a> {
    before: &'a DurableState,
    after: &'a DurableState,
}

impl ChangedRows for Replaced<'_> {
    fn since(&self) -> u64 {
        self.before.revision
    }

    fn stale(&self, mut delete: impl FnMut(StaleRow<'_>) -> Written) -> Written {
        let state = self.before;
        let mut delete = |row: StaleRow<'_>| delete(row);
        (state.sessions.keys()).try_for_each(|id| delete(StaleRow::Session(*id)))?;
        (state.wills.keys()).try_for_each(|id| delete(StaleRow::Will(*id)))?;
        (state.routes.keys()).try_for_each(|filter| delete(StaleRow::Routes(filter)))?;
        (state.operations.keys()).try_for_each(|id| delete(StaleRow::Operation(*id)))?;
        (state.fences.iter()).try_for_each(|id| delete(StaleRow::Fence(*id)))?;
        (state.publications.keys()).try_for_each(|id| delete(StaleRow::Publication(*id)))?;
        (state.payloads.keys().zip(1..)).try_for_each(|(_, at)| delete(StaleRow::Payload(at)))?;
        (state.retained.keys()).try_for_each(|topic| delete(StaleRow::Retained(topic)))?;
        (state.obligations.keys()).try_for_each(|id| delete(StaleRow::Obligation(*id)))?;
        (state.outbound.keys()).try_for_each(|id| delete(StaleRow::Claim(*id)))?;
        (state.replay_streams.keys())
            .try_for_each(|(id, cutoff, at)| delete(StaleRow::ReplayStream(*id, *cutoff, *at)))?;
        (state.kept.keys()).try_for_each(|end| delete(StaleRow::Kept(*end)))?;
        (state.inbound.keys()).try_for_each(|(id, packet)| delete(StaleRow::Inbound(*id, *packet)))
    }

    fn counted(&self, _: impl FnMut(u64, u64) -> Written) -> Written {
        Ok(())
    }
}

impl StateRows for Replaced<'_> {
    fn meta(&self) -> StateMeta {
        self.after.meta()
    }
    fn sessions(&self, write: impl FnMut(SessionId, &SessionRecord) -> Written) -> Written {
        StateRows::sessions(self.after, write)
    }
    fn wills(&self, write: impl FnMut(OperationId, &WillIntent) -> Written) -> Written {
        StateRows::wills(self.after, write)
    }
    fn routes(&self, write: impl FnMut(&[u8], usize, &RouteTarget) -> Written) -> Written {
        StateRows::routes(self.after, write)
    }
    fn operations(&self, write: impl FnMut(OperationId, &OperationRecord) -> Written) -> Written {
        StateRows::operations(self.after, write)
    }
    fn fences(&self, write: impl FnMut(OperationId) -> Written) -> Written {
        StateRows::fences(self.after, write)
    }
    fn receipt_frontiers(&self, write: impl FnMut(&ReceiptClosure) -> Written) -> Written {
        StateRows::receipt_frontiers(self.after, write)
    }
    fn publications(
        &self,
        write: impl FnMut(PublicationId, &PublicationRecord, Option<u64>) -> Written,
    ) -> Written {
        StateRows::publications(self.after, write)
    }
    fn retained(&self, write: impl FnMut(&[u8], &RetainedRecord) -> Written) -> Written {
        StateRows::retained(self.after, write)
    }
    fn kept(&self, write: impl FnMut(Revision, &KeptRecord) -> Written) -> Written {
        StateRows::kept(self.after, write)
    }
    fn payloads(&self, write: impl FnMut(u64, PayloadId, &PayloadRecord) -> Written) -> Written {
        StateRows::payloads(self.after, write)
    }
    fn obligations(
        &self,
        write: impl FnMut(DeliveryId, &ObligationRecord, Option<&SubscriptionIds>) -> Written,
    ) -> Written {
        StateRows::obligations(self.after, write)
    }
    fn replay_streams(
        &self,
        write: impl FnMut(SessionId, Revision, u8, &ReplayStreamRecord) -> Written,
    ) -> Written {
        StateRows::replay_streams(self.after, write)
    }
    fn outbound(&self, write: impl FnMut(DeliveryId, &OutboundRecord) -> Written) -> Written {
        StateRows::outbound(self.after, write)
    }
    fn inbound(
        &self,
        write: impl FnMut(SessionId, InboundPacketId, &InboundRecord) -> Written,
    ) -> Written {
        StateRows::inbound(self.after, write)
    }
}

/// The WAL header and the header of each frame, in bytes (file format of
/// SQLite, section "WAL file format").
const WAL_HEADER: usize = 32;
const FRAME_HEADER: usize = 24;

/// The write-ahead log of one commit is cut at each frame and inside each, and
/// put beside the file as it was before. Every cut is read as the state before
/// the commit or as the state after it.
#[test]
fn every_cut_of_the_wal_of_a_commit_recovers_before_or_after_it() {
    let (before, after) = (states::sessions(), states::message(2));
    let files = Files::of(&before);
    let lease = acquire_writer_lock(&files.path()).expect("the lease");
    let mut file =
        StateFile::open(&files.path(), None, &lease, Journal::WriteAhead).expect("the file");
    file.empty_log().expect("the log is empty");
    let database = files.bytes();
    let change = Replaced {
        before: &before,
        after: &after,
    };
    file.write(&change)
        .expect("written")
        .commit()
        .expect("committed");
    let log = std::fs::read(files.sidecar("-wal")).expect("the log");
    assert!(files.bytes() == database, "the commit is in the log alone");

    let be32 = |at: usize| u32::from_be_bytes(log[at..at + 4].try_into().expect("four bytes"));
    let page = be32(8) as usize;
    let frame = FRAME_HEADER + page;
    assert_eq!((log.len() - WAL_HEADER) % frame, 0, "whole frames");
    let frames: Vec<usize> = (WAL_HEADER..log.len()).step_by(frame).collect();
    assert!((2..=256).contains(&frames.len()), "{} frames", frames.len());
    let ends = frames.iter().filter(|at| be32(**at + 4) != 0);
    assert_eq!(ends.count(), 1, "one commit");

    let mut cuts = vec![0, WAL_HEADER / 2, log.len()];
    for at in frames {
        cuts.extend([at, at + FRAME_HEADER / 2, at + FRAME_HEADER + page / 2]);
    }
    let mut recovered = Vec::new();
    for cut in cuts {
        let copy = Files::new();
        std::fs::write(copy.path(), &database).expect("the file copied");
        std::fs::write(copy.sidecar("-wal"), &log[..cut]).expect("the log cut");
        let (_, stored) = StoredState::read(&copy.path(), None, |_| Ok(()))
            .unwrap_or_else(|error| panic!("the cut at {cut} is not read: {error:?}"));
        let state = inspect(&copy.path()).expect("decodes");
        assert_eq!(accounts_match_what_is_held(&state), Ok(()), "cut at {cut}");
        if state == after {
            recovered.push(cut);
        } else {
            assert_eq!(state, before, "the cut at {cut} is neither");
        }
        // The hand-over keeps what the log held.
        drop(stored.into_lease().expect("handed over"));
        assert_eq!(inspect(&copy.path()).as_ref(), Ok(&state), "cut at {cut}");
    }
    // The commit is its last frame: only the whole log holds it.
    assert_eq!(recovered, [log.len()]);
}

/// The file is handed over to an engine that replaces it and deletes its
/// write-ahead log. Nothing committed may then be in that log only, also when
/// SQLite did not empty it at the close because a reader was open.
#[test]
fn handing_the_state_over_leaves_no_commit_in_the_write_ahead_log() {
    let (before, after) = (states::sessions(), states::message(1));
    let files = Files::of(&before);
    let lease = acquire_writer_lock(&files.path()).expect("the lease");
    let mut file =
        StateFile::open(&files.path(), None, &lease, Journal::WriteAhead).expect("the file");
    let change = Replaced {
        before: &before,
        after: &after,
    };
    file.write(&change)
        .expect("written")
        .commit()
        .expect("committed");
    let reader = rusqlite::Connection::open(files.path()).expect("a reader");
    let read = || {
        let count = "SELECT count(*) FROM obligations";
        reader.query_row(count, [], |row| row.get::<_, i64>(0))
    };
    assert_eq!(read(), Ok(1));
    drop(file);
    drop(lease);
    let left = || std::fs::metadata(files.sidecar("-wal")).map_or(0, |log| log.len());
    assert_ne!(left(), 0, "the reader keeps the log");

    // A reader that holds the log back makes the hand-over fail.
    reader.execute_batch("BEGIN").expect("a transaction");
    assert_eq!(read(), Ok(1));
    let stored = || {
        StoredState::read(&files.path(), None, |_| Ok(()))
            .expect("read")
            .1
    };
    let refused = stored().into_lease().expect_err("held back");
    assert_eq!(refused.read_error(), ReadError::Unavailable);
    reader.execute_batch("COMMIT").expect("the end of it");

    let lease = stored().into_lease().expect("handed over");
    assert_eq!(left(), 0, "bytes left in the write-ahead log");
    // The file alone holds the state.
    drop(reader);
    drop(lease);
    for end in ["-wal", "-shm"] {
        let _ = std::fs::remove_file(files.sidecar(end));
    }
    assert_eq!(inspect(&files.path()), Ok(after));
}

/// The journal that a writer asks for is the one the file then has.
#[test]
fn the_settings_in_force_are_read_back() {
    let files = Files::of(&states::sessions());
    let lease = acquire_writer_lock(&files.path()).expect("the lease");
    for (journal, mode) in [(Journal::WriteAhead, "wal"), (Journal::Rollback, "delete")] {
        let file = StateFile::open(&files.path(), None, &lease, journal).expect("the file");
        drop(file);
        let conn = rusqlite::Connection::open(files.path()).expect("the file");
        let found: String = conn
            .query_row("PRAGMA journal_mode", [], |row| row.get(0))
            .expect("the journal");
        assert_eq!(found, mode);
    }
}
