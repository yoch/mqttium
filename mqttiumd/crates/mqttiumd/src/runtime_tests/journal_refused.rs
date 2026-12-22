//! A disk that fills under the journal of a run on a durable store, whose
//! writer has a thread of its own and records what it does too: the run
//! goes on at `ops`, and ends at `audit`.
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

/// A run at `level` whose disk is full from one message to the next, and
/// has room again for the last: its result, what its clients met, and the
/// records of the file and of another destination.
fn a_run_whose_disk_fills(
    level: Level,
) -> (
    Result<(), Failure>,
    std::io::Result<()>,
    Vec<serde_json::Value>,
    Vec<serde_json::Value>,
) {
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
            let address = ready_address(&event_path);
            let connect = |id: &[u8]| -> std::io::Result<TcpStream> {
                let mut client = TcpStream::connect(address)?;
                client.set_read_timeout(Some(PATIENCE))?;
                client.write_all(&connect_v311(id, false))?;
                receives(&mut client, 2)?;
                Ok(client)
            };
            let serve = || {
                let mut client = connect(b"stays")?;
                client.write_all(&[0x82, 6, 0, 1, 0, 1, b't', 1])?;
                receives(&mut client, 9)?;
                passes(&mut client, 1, b"before")?;
                events.fill_disk_for_test(Errno::ENOSPC);
                for round in 0..5 {
                    drop(connect(format!("passes-{round}").as_bytes())?);
                    passes(&mut client, 2 + round, b"during")?;
                }
                events.accept_file_for_test();
                let deadline = Instant::now() + PATIENCE;
                while !journal_file_text(&event_path).contains("\"state\":\"resumed\"") {
                    assert!(Instant::now() < deadline, "the file was not written again");
                    thread::sleep(Duration::from_millis(5));
                }
                drop(connect(b"last")?);
                passes(&mut client, 7, b"after")
            };
            let served = serve();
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
    // The line the full disk cut stays cut at `audit`, whose file is written
    // no more.
    let whole = text.rfind('\n').map_or(0, |end| end + 1);
    assert_eq!(whole == text.len(), level == Level::Ops, "{text}");
    let filed = parse(&text[..whole]);
    let sunk = parse(&reading.join().unwrap());
    (run, served, filed, sunk)
}

#[test]
fn a_durable_run_serves_while_its_journal_is_refused_at_ops() {
    let (run, served, filed, sunk) = a_run_whose_disk_fills(Level::Ops);
    served.unwrap();
    assert!(run.is_ok(), "{run:?}");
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
fn a_durable_run_ends_when_its_journal_is_refused_at_audit() {
    let (run, served, filed, sunk) = a_run_whose_disk_fills(Level::Audit);
    assert!(served.is_err(), "the clients went on");
    assert_eq!(run.unwrap_err().code, "events_unavailable");
    for rows in [&filed, &sunk] {
        assert!(rows.iter().all(|row| row["kind"] != "stopped"));
    }
}
