//! What a start does with the journals of the runs before it.
use super::*;
use std::os::unix::fs::PermissionsExt as _;

const MAX: usize = 1000;

/// A journal and the one before it, in a directory of their own.
struct Journal(PathBuf);

impl Journal {
    fn new(name: &str) -> Self {
        let directory =
            std::env::temp_dir().join(format!("mqttiumd-segment-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir(&directory).unwrap();
        Self(directory)
    }
    fn with(name: &str, previous: &[u8], prior: &[u8]) -> Self {
        let journal = Self::new(name);
        journal.put(&journal.previous(), previous);
        journal.put(&journal.path(), prior);
        journal
    }
    fn put(&self, path: &Path, bytes: &[u8]) {
        std::fs::write(path, bytes).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(FILE_MODE)).unwrap();
    }
    fn path(&self) -> PathBuf {
        self.0.join("events.jsonl")
    }
    fn previous(&self) -> PathBuf {
        self.0.join("events.jsonl.previous")
    }
    /// The run that starts has a file of its own, new and empty; what the
    /// previous one holds then.
    fn started(&self) -> Vec<u8> {
        let segment = Segment::open(&self.path(), MAX).unwrap();
        assert_eq!(segment.bytes(), 0);
        let file = std::fs::metadata(self.path()).unwrap();
        assert_eq!((file.len(), file.mode() & 0o777), (0, FILE_MODE));
        std::fs::read(self.previous()).unwrap()
    }
}

impl Drop for Journal {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn a_service_started_again_and_again_keeps_the_run_that_failed_first() {
    let journal = Journal::new("again");
    let mut all = Vec::new();
    for run in 1..=20 {
        let mut segment = Segment::open(&journal.path(), MAX).unwrap();
        let line = format!("{{\"run\":{run}}}\n");
        segment.append(line.as_bytes()).unwrap();
        drop(segment);
        crate::child_spawns::settle();
        assert_eq!(std::fs::read(journal.path()).unwrap(), line.as_bytes());
        if run > 1 {
            assert_eq!(std::fs::read(journal.previous()).unwrap(), all);
        }
        all.extend_from_slice(line.as_bytes());
    }
}

#[test]
fn two_journals_over_the_size_of_one_keep_the_last() {
    let (older, prior) = (
        [b"{", &[b'a'; 600][..], b"\n"].concat(),
        [b"{", &[b'b'; 396][..], b"\n"].concat(),
    );
    let journal = Journal::with("size", &older, &prior);
    assert_eq!(older.len() + prior.len(), MAX);
    assert_eq!(journal.started(), [&older[..], &prior[..]].concat());

    let longer = [b"{", &[b'b'; 397][..], b"\n"].concat();
    let journal = Journal::with("over", &older, &longer);
    assert_eq!(journal.started(), longer);
}

/// Neither is mended: a line cut short says that its run was.
#[test]
fn a_journal_that_ends_within_a_line_stays_alone() {
    let journal = Journal::with("torn-prior", b"{1}\n", b"{2}\n{3");
    assert_eq!(journal.started(), b"{2}\n{3");
    let journal = Journal::with("torn-previous", b"{1}\n{2", b"{3}\n");
    assert_eq!(journal.started(), b"{3}\n");
}

#[test]
fn the_file_of_another_program_is_not_mixed_with_a_journal() {
    let journal = Journal::with("text-prior", b"{1}\n", b"1798672: mosquitto starting\n");
    assert_eq!(journal.started(), b"1798672: mosquitto starting\n");
    let journal = Journal::with("text-previous", b"1798672: mosquitto starting\n", b"{1}\n");
    assert_eq!(journal.started(), b"{1}\n");
}

/// Records of the broker go into no file that others read, or that has
/// another name.
#[test]
fn a_previous_journal_that_is_not_the_brokers_alone_is_replaced() {
    let journal = Journal::with("read-by-all", b"{1}\n", b"{2}\n");
    std::fs::set_permissions(journal.previous(), std::fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(journal.started(), b"{2}\n");

    let journal = Journal::with("two-names", b"{1}\n", b"{2}\n");
    let other = journal.0.join("kept.jsonl");
    std::fs::hard_link(journal.previous(), &other).unwrap();
    assert_eq!(journal.started(), b"{2}\n");
    assert_eq!(std::fs::read(other).unwrap(), b"{1}\n");

    let journal = Journal::with("in-use", b"{1}\n", b"{2}\n");
    let user = File::open(journal.previous()).unwrap();
    user.try_lock().unwrap();
    assert_eq!(journal.started(), b"{2}\n");
}

#[test]
fn an_empty_file_left_at_the_path_costs_no_history() {
    let journal = Journal::with("empty", b"{1}\n", b"");
    assert_eq!(journal.started(), b"{1}\n");
}

#[test]
fn lines_that_cannot_all_be_added_leave_the_previous_journal_as_it_was() {
    struct Breaks(bool);
    impl io::Read for Breaks {
        fn read(&mut self, into: &mut [u8]) -> io::Result<usize> {
            if std::mem::replace(&mut self.0, true) {
                return Err(io::Error::from_raw_os_error(nix::errno::Errno::EIO as i32));
            }
            into[..3].copy_from_slice(b"{2}");
            Ok(3)
        }
    }
    let journal = Journal::with("breaks", b"{1}\n", b"{2}\n");
    let previous = OpenOptions::new()
        .append(true)
        .open(journal.previous())
        .unwrap();
    let kept = || std::fs::read(journal.previous()).unwrap();

    let never = || panic!("the lines are not all there");
    assert!(add_lines(&previous, 4, &mut Breaks(false), 4, never).is_err());
    assert_eq!(kept(), b"{1}\n");
    assert!(add_lines(&previous, 4, &mut &b"{2}"[..], 4, never).is_err());
    assert_eq!(kept(), b"{1}\n");
    // Nor does a journal stay in both files when the former cannot go.
    let refused = || Err(io::ErrorKind::PermissionDenied.into());
    assert!(add_lines(&previous, 4, &mut &b"{2}\n"[..], 4, refused).is_err());
    assert_eq!(kept(), b"{1}\n");
    add_lines(&previous, 4, &mut &b"{2}\n"[..], 4, || Ok(())).unwrap();
    assert_eq!(kept(), b"{1}\n{2}\n");
}
