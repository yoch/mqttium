//! A file that refuses the journal of a run, or that takes no line at all:
//! the run goes on at `ops`, and ends at `audit` when it is refused. The
//! store is durable and its writer has a thread of its own, which records
//! what it does too.
use super::*;
use crate::events::Level;
use nix::errno::Errno;

/// The body of the next packet, which is of type `kind`.
fn receives(client: &mut TcpStream, kind: u8) -> std::io::Result<Vec<u8>> {
    let (first, body) = try_read_frame(client)?;
    assert_eq!(first >> 4, kind, "{body:?}");
    Ok(body)
}

/// Publishes `text` on `t` at QoS 1 and sees it acknowledged and delivered.
fn passes(client: &mut TcpStream, id: u8, text: &[u8]) -> std::io::Result<()> {
    let mut packet = vec![0x32, 5 + text.len() as u8, 0, 1, b't', 0, id];
    packet.extend_from_slice(text);
    client.write_all(&packet)?;
    // Its own subscriber: the message and the acknowledgement, in either
    // order.
    let (mut acknowledged, mut delivered) = (false, false);
    while !(acknowledged && delivered) {
        let (first, body) = try_read_frame(client)?;
        if first == 0x40 {
            assert_eq!(body, [0, id]);
            acknowledged = true;
        } else {
            assert_eq!(first & 0xF6, 0x32, "{body:?}");
            assert_eq!(&body[5..], text);
            client.write_all(&[0x40, 2, body[3], body[4]])?;
            delivered = true;
        }
    }
    Ok(())
}

/// What the clients of a run meet.
struct Served<'a> {
    address: SocketAddr,
    events: &'a Events,
    journal: &'a Path,
}

impl Served<'_> {
    fn connect(&self, id: &[u8]) -> std::io::Result<TcpStream> {
        let mut client = TcpStream::connect(self.address)?;
        client.set_read_timeout(Some(PATIENCE))?;
        client.write_all(&connect_v311(id, false))?;
        receives(&mut client, 2)?;
        Ok(client)
    }

    /// A client subscribed to `t`, once a message passed.
    fn subscribed(&self) -> std::io::Result<TcpStream> {
        let mut client = self.connect(b"stays")?;
        client.write_all(&[0x82, 6, 0, 1, 0, 1, b't', 1])?;
        receives(&mut client, 9)?;
        passes(&mut client, 1, b"before")?;
        Ok(client)
    }

    /// Clients come and go, and messages pass.
    fn during(&self, client: &mut TcpStream) -> std::io::Result<()> {
        for round in 0..5 {
            drop(self.connect(format!("passes-{round}").as_bytes())?);
            passes(client, 2 + round, b"during")?;
        }
        Ok(())
    }
}

/// How a run ended.
struct Ended {
    run: Result<(), Failure>,
    served: std::io::Result<()>,
    /// The records of the file, and those of another destination.
    filed: Vec<serde_json::Value>,
    sunk: Vec<serde_json::Value>,
}

/// A run at `level`, stopped once `clients` returns.
fn a_run(level: Level, clients: impl FnOnce(&Served<'_>) -> std::io::Result<()> + Send) -> Ended {
    let directory = Directory::new();
    let event_path = directory.0.join("events.jsonl");
    let (mut reader, out) = std::io::pipe().unwrap();
    let events = Events::open_with_sink_at_for_test(&event_path, Box::new(out), level).unwrap();
    let reading = thread::spawn(move || {
        let mut text = String::new();
        reader.read_to_string(&mut text).unwrap();
        text
    });
    let cancel = Arc::new(AtomicBool::new(false));
    let mut writer = Writer::spawn_configured_sharded(
        directory.0.join("store.sqlite"),
        events.clone(),
        Hooks::default(),
        cancel.clone(),
        None,
        false,
        crate::writer::StorageMode::Durable,
        0,
    )
    .unwrap();
    let (result, served) = thread::scope(|scope| {
        let clients = scope.spawn(|| {
            let served = clients(&Served {
                address: ready_address(&event_path),
                events: &events,
                journal: &event_path,
            });
            cancel.store(true, Ordering::Relaxed);
            served
        });
        let result = run_inner(
            &"127.0.0.1:0".parse().unwrap(),
            Hooks::default(),
            &events,
            cancel.clone(),
            StoreHandle::Threaded(&mut writer),
            None,
            None,
            Limits::BOUNDED,
            0,
        );
        (result, clients.join().unwrap())
    });
    let run = super::start::finish_threaded(&mut writer, &events, &cancel, result);
    drop(writer);
    drop(events);
    let parse = |text: &str| -> Vec<serde_json::Value> {
        text.lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    };
    let text = std::fs::read_to_string(&event_path).unwrap();
    // The line that a full disk cut stays cut at `audit`, whose file is
    // written no more.
    let whole = text.rfind('\n').map_or(0, |end| end + 1);
    assert!(whole == text.len() || level == Level::Audit, "{text}");
    Ended {
        run,
        served,
        filed: parse(&text[..whole]),
        sunk: parse(&reading.join().unwrap()),
    }
}

/// The run went on, stopped well, and every destination has every record.
fn assert_nothing_is_lost(ended: Ended) {
    ended.served.unwrap();
    assert!(ended.run.is_ok(), "{:?}", ended.run);
    assert_eq!(ended.filed, ended.sunk);
    for (index, row) in ended.filed.iter().enumerate() {
        assert_eq!(row["seq"], (index + 1).to_string(), "{row}");
    }
    let last = ended.filed.last().unwrap();
    assert_eq!(last["kind"], "stopped");
    assert_eq!(last["details"].get("events_lost"), None);
}

/// A write that neither ends nor fails, as on a disk that stalls, holds the
/// journal's own thread alone: clients connect, publish and are answered
/// meanwhile.
#[test]
fn a_run_serves_while_the_write_of_its_journal_is_held() {
    let ended = a_run(Level::Ops, |run| {
        let mut client = run.subscribed()?;
        let held = run.events.hold_file_for_test();
        run.during(&mut client)?;
        held.wait_until_reached();
        Ok(())
    });
    assert_nothing_is_lost(ended);
}

/// The disk is full from one message to the next, and has room again for
/// the last.
fn a_run_whose_disk_fills(level: Level) -> Ended {
    a_run(level, |run| {
        let mut client = run.subscribed()?;
        run.events.fill_disk_for_test(Errno::ENOSPC);
        run.during(&mut client)?;
        run.events.accept_file_for_test();
        let deadline = Instant::now() + PATIENCE;
        while !journal_file_text(run.journal).contains("\"state\":\"resumed\"") {
            assert!(Instant::now() < deadline, "the file was not written again");
            thread::sleep(Duration::from_millis(5));
        }
        drop(run.connect(b"last")?);
        passes(&mut client, 7, b"after")
    })
}

#[test]
fn a_run_serves_while_its_journal_is_refused_at_ops() {
    let ended = a_run_whose_disk_fills(Level::Ops);
    ended.served.unwrap();
    assert!(ended.run.is_ok(), "{:?}", ended.run);
    let (filed, sunk) = (ended.filed, ended.sunk);
    let resumed = filed
        .iter()
        .find(|row| row["details"]["state"] == "resumed")
        .unwrap();
    let last = filed.last().unwrap();
    assert_eq!(last["kind"], "stopped");
    assert_eq!(
        last["details"]["events_lost"],
        resumed["details"]["dropped"]
    );
    // The other destination received every record, those of the writer's
    // thread among them, in order.
    for (index, row) in sunk.iter().enumerate() {
        assert_eq!(row["seq"], (index + 1).to_string(), "{row}");
    }
    let lost: u64 = last["details"]["events_lost"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(sunk.len() as u64, filed.len() as u64 + lost);
}

#[test]
fn a_run_ends_when_its_journal_is_refused_at_audit() {
    let ended = a_run_whose_disk_fills(Level::Audit);
    assert!(ended.served.is_err(), "the clients went on");
    assert_eq!(ended.run.unwrap_err().code, "events_unavailable");
    for rows in [&ended.filed, &ended.sunk] {
        assert!(rows.iter().all(|row| row["kind"] != "stopped"));
    }
}
