//! A page of the queue of a client costs what a page costs, however long the
//! queue, and refuses a damaged row that it gives.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use mqttiumd_contract::pubsub::WORK_PAGE_LIMIT;
use mqttiumd_lab::store::conformance::{World, fixture_limits};

use super::*;

/// The messages of the queues that the tests damage: a page and a half.
const QUEUE: u64 = 12;
const PAGE: usize = WORK_PAGE_LIMIT as usize;

struct Queue {
    store: SqliteStore,
    session: SessionId,
    directory: std::path::PathBuf,
}

impl Drop for Queue {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

impl Queue {
    /// A store whose only copies are those of `messages` for one client.
    fn of(name: &str, messages: u64) -> Self {
        let directory =
            std::env::temp_dir().join(format!("mqttiumd-work-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory).expect("directory");
        let world = World::with_limits(
            &|incarnation, limits| {
                SqliteStore::create(&directory.join("store.sqlite"), incarnation, limits)
                    .expect("store")
            },
            fixture_limits(),
        );
        let queue = Self {
            session: world.b,
            store: world.store,
            directory,
        };
        queue.change(
            "PRAGMA ignore_check_constraints=ON; \
             INSERT OR REPLACE INTO session_clock \
             VALUES(1,zeroblob(32),zeroblob(8),zeroblob(8),zeroblob(8))",
        );
        queue.fill(1, messages);
        queue
    }

    fn change(&self, sql: &str) {
        self.store.conn.execute_batch(sql).expect(sql);
    }

    fn fill(&self, first: u64, last: u64) {
        let session = self.session.get();
        self.change(&format!(
            "BEGIN; CREATE TEMP TABLE n(i INTEGER PRIMARY KEY, id BLOB); \
             WITH RECURSIVE c(i) AS (SELECT {first} UNION ALL SELECT i+1 FROM c WHERE i<{last}) \
             INSERT INTO n SELECT i, unhex(printf('%064x',i)) FROM c; \
             INSERT INTO payloads(id,refs,length,bytes) \
             SELECT id, unhex('0000000000000001'), unhex('0000000000000001'), x'61' FROM n; \
             INSERT INTO publications(id,operation,source,qos,retain,payload,topic) \
             SELECT id, id, zeroblob(8), 1, 0, id, x'61' FROM n; \
             INSERT INTO obligations(publication,idx,target,target_revision,qos,cause,phase,order_rev) \
             SELECT id, 0, unhex(printf('%016x',{session})), \
             (SELECT revision FROM sessions WHERE id=unhex(printf('%016x',{session}))), 1, 1, 1, \
             unhex(printf('%016x',i)) FROM n; \
             DROP TABLE n; COMMIT"
        ));
    }

    /// The page after `after`, as for a client whose queue this run did not
    /// read yet.
    fn page(&self, after: Option<WorkCursor>) -> Result<WorkPage, ReadError> {
        self.store.caches.borrow_mut().work_verified.clear();
        self.store.read_work(self.session, after, PAGE)
    }

    /// Reads the queue page by page: how many messages came, and how it ended.
    fn read(&self) -> (usize, Result<(), ReadError>) {
        let (mut given, mut after) = (0, None);
        loop {
            match self.page(after) {
                Err(error) => return (given, Err(error)),
                Ok(page) => {
                    given += page.items.as_slice().len();
                    after = page.next;
                }
            }
            if after.is_none() {
                return (given, Ok(()));
            }
        }
    }

    /// Whether the statements that a first page ran over the whole queue refuse
    /// it: what they refused, the pages have to.
    fn refused_whole(&self) -> bool {
        let conn = &self.store.conn;
        let target = self.session.to_be_bytes();
        let mut statement = conn
            .prepare(
                "SELECT p.expiry_from,p.expiry_interval FROM publications p WHERE p.id IN \
                 (SELECT o.publication FROM obligations o WHERE o.target=?1) ORDER BY p.id",
            )
            .expect("statement");
        let mut rows = statement.query([target.as_slice()]).expect("rows");
        let mut expiring = false;
        while let Some(row) = rows.next().expect("row") {
            match message_expiry::decode(row, 0) {
                Ok(expiry) => expiring |= expiry.is_some(),
                Err(_) => return true,
            }
        }
        let found = |sql: &str| -> bool {
            conn.query_row(sql, [target.as_slice()], |row| row.get(0))
                .expect("statement")
        };
        (expiring && sessions::clock(conn).ok().flatten().is_none())
            || found(
                "SELECT EXISTS(SELECT 1 FROM outbound c \
                 LEFT JOIN obligations o ON o.publication=c.publication AND o.idx=c.idx \
                 WHERE c.target=?1 AND (o.publication IS NULL OR o.target!=c.target OR \
                 o.target_revision!=c.target_revision OR o.qos NOT IN (1,2) OR \
                 (o.phase=2 AND o.qos!=2) OR o.cause NOT IN (1,2)))",
            )
            || found(
                "SELECT EXISTS(SELECT 1 FROM obligations o \
                 LEFT JOIN publications p ON p.id=o.publication \
                 WHERE o.target=?1 AND (typeof(o.qos)!='integer' OR o.qos NOT IN (0,1,2) OR \
                 typeof(o.cause)!='integer' OR o.cause NOT IN (1,2) OR \
                 typeof(o.retain)!='integer' OR o.retain NOT IN (0,1) OR \
                 typeof(o.phase)!='integer' OR o.phase NOT IN (1,2) OR (o.phase=2 AND o.qos!=2) \
                 OR p.id IS NULL OR typeof(p.qos)!='integer' OR p.qos NOT IN (0,1,2) OR \
                 (o.retain=1 AND p.retain!=1) OR (o.cause=2 AND (o.retain!=1 OR \
                 p.retained_version IS NULL OR p.retained_version=p.id)) OR (o.cause=1 AND \
                 p.retained_version IS NOT NULL)))",
            )
    }
}

/// The steps that SQLite takes for the first page of a queue.
fn steps_of_the_first_page(queue: &mut Queue) -> u64 {
    // Compiling the statements counts too: not this time.
    queue.page(None).expect("a page");
    let steps = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&steps);
    let every_step = move || {
        counted.fetch_add(1, Ordering::Relaxed);
        false
    };
    (queue.store.conn)
        .progress_handler(1, Some(every_step))
        .expect("handler");
    let page = queue.page(None).expect("a page");
    (queue.store.conn)
        .progress_handler(0, None::<fn() -> bool>)
        .expect("handler");
    assert_eq!(page.items.as_slice().len(), PAGE);
    steps.load(Ordering::Relaxed)
}

/// The writer reads a page for one client while all the others wait: the first
/// one, of a run or of a connection, visits no more than its own rows.
#[test]
fn the_first_page_of_a_long_queue_costs_what_that_of_a_short_one_does() {
    let mut queue = Queue::of("steps", 20);
    let short = steps_of_the_first_page(&mut queue);
    queue.fill(21, 10_000);
    let long = steps_of_the_first_page(&mut queue);
    assert!(
        long <= short + short / 10,
        "the first page takes {short} steps when 20 messages wait, and {long} when 10,000 do"
    );
}

/// What the message `n` becomes, from what it was in a queue that is sound.
const PLAIN: &str = "";
const REPLAYED: &str = "UPDATE publications SET retain=1, retained_version=zeroblob(32) WHERE {p}; \
                        UPDATE obligations SET cause=2, retain=1 WHERE {o};";
const EXPIRING: &str =
    "UPDATE publications SET expiry_from=zeroblob(8), expiry_interval=60 WHERE {p};";
const CLAIMED: &str = "INSERT INTO outbound(publication,idx,target,target_revision,packet_id,claim) \
     SELECT publication, idx, target, target_revision, 7, \
     CAST((SELECT incarnation FROM meta) || zeroblob(24) AS BLOB) FROM obligations WHERE {o};";
const RELEASED: &str = "UPDATE obligations SET qos=2 WHERE {o}; \
     INSERT INTO outbound(publication,idx,target,target_revision,packet_id,claim) \
     SELECT publication, idx, target, target_revision, 7, \
     CAST((SELECT incarnation FROM meta) || zeroblob(24) AS BLOB) FROM obligations WHERE {o}; \
     UPDATE obligations SET phase=2 WHERE {o};";

/// The damages that the page of the row refuses.
const IN_THE_PAGE: &[(&str, &str)] = &[
    (PLAIN, "UPDATE obligations SET qos=99 WHERE {o}"),
    (PLAIN, "UPDATE obligations SET cause=99 WHERE {o}"),
    (PLAIN, "UPDATE obligations SET retain=99 WHERE {o}"),
    (PLAIN, "UPDATE obligations SET phase=99 WHERE {o}"),
    (PLAIN, "UPDATE obligations SET phase=2 WHERE {o}"),
    (PLAIN, "UPDATE obligations SET cause=2 WHERE {o}"),
    (PLAIN, "UPDATE obligations SET retain=1 WHERE {o}"),
    (PLAIN, "UPDATE publications SET qos=99 WHERE {p}"),
    (
        PLAIN,
        "UPDATE publications SET retained_version=zeroblob(32) WHERE {p}",
    ),
    (PLAIN, "DELETE FROM publications WHERE {p}"),
    (
        PLAIN,
        "UPDATE publications SET expiry_from=zeroblob(8) WHERE {p}",
    ),
    (
        PLAIN,
        "UPDATE publications SET expiry_interval=60 WHERE {p}",
    ),
    (
        EXPIRING,
        "UPDATE publications SET expiry_from=zeroblob(7) WHERE {p}",
    ),
    (
        EXPIRING,
        "UPDATE publications SET expiry_interval=4294967296 WHERE {p}",
    ),
    (
        EXPIRING,
        "UPDATE publications SET expiry_interval=-1 WHERE {p}",
    ),
    (EXPIRING, "DELETE FROM session_clock"),
    (REPLAYED, "UPDATE obligations SET cause=1 WHERE {o}"),
    (REPLAYED, "UPDATE obligations SET retain=0 WHERE {o}"),
    (REPLAYED, "UPDATE publications SET retain=0 WHERE {p}"),
    (
        REPLAYED,
        "UPDATE publications SET retained_version=NULL WHERE {p}",
    ),
    (
        REPLAYED,
        "UPDATE publications SET retained_version=id WHERE {p}",
    ),
];

/// Those of a claim, which the first page refuses wherever the row is.
const OF_A_CLAIM: &[(&str, &str)] = &[
    (CLAIMED, "DELETE FROM obligations WHERE {o}"),
    (
        CLAIMED,
        "UPDATE obligations SET target=zeroblob(8) WHERE {o}",
    ),
    (
        CLAIMED,
        "UPDATE obligations SET target_revision=zeroblob(8) WHERE {o}",
    ),
    (CLAIMED, "UPDATE obligations SET qos=0 WHERE {o}"),
    (CLAIMED, "UPDATE obligations SET cause=99 WHERE {o}"),
    (RELEASED, "UPDATE obligations SET qos=1 WHERE {o}"),
];

/// The queue with `sql` applied to its message `n`.
fn queue_with(name: &str, n: u64, sound: &str) -> (Queue, impl Fn(&Queue, &str)) {
    let queue = Queue::of(name, QUEUE);
    let apply = move |queue: &Queue, sql: &str| {
        let id = format!("unhex(printf('%064x',{n}))");
        let sql = sql.replace("{p}", &format!("id={id}"));
        queue.change(&sql.replace("{o}", &format!("publication={id}")));
    };
    apply(&queue, sound);
    (queue, apply)
}

/// Each damage that the check of the whole queue refused is refused by a page:
/// that of the row, after the messages before it, or the first for a claim.
#[test]
fn a_damaged_row_is_refused_with_its_page() {
    let cases = [(IN_THE_PAGE, [0, PAGE]), (OF_A_CLAIM, [0, 0])];
    for (damages, given) in cases {
        for (n, given) in [3, 10].into_iter().zip(given) {
            for (sound, damage) in damages {
                let (queue, apply) = queue_with("damage", n, sound);
                assert!(!queue.refused_whole(), "{sound}");
                assert_eq!(queue.read(), (QUEUE as usize, Ok(())), "{sound}");
                apply(&queue, damage);
                assert!(queue.refused_whole(), "message {n}: {damage}");
                assert_eq!(
                    queue.read(),
                    (given, Err(ReadError::InvalidData)),
                    "message {n}: {damage}"
                );
            }
        }
    }
}
