//! The tool against a broker that misbehaves on purpose, at messages the
//! test chooses: what the tool reports must be exactly that.

use serde_json::Value;
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::process::Command;
use std::sync::{Arc, Mutex};

#[derive(Clone, Copy, PartialEq)]
enum Fate {
    /// Acknowledged, and never delivered.
    Lost,
    /// Delivered two times.
    Twice,
    /// Refused with reason 0x97.
    Refused,
}

/// A broker of MQTT 5 clients, enough for the tool; the fate of the n-th
/// PUBLISH it receives, from 0, is in `fates`.
#[derive(Default)]
struct Broker {
    fates: HashMap<usize, Fate>,
    published: usize,
    subscribers: HashMap<Vec<u8>, Vec<Vec<u8>>>,
    /// The packets of the clients that are away.
    stored: HashMap<Vec<u8>, Vec<u8>>,
    online: HashMap<Vec<u8>, TcpStream>,
}

impl Broker {
    fn start(fates: &[(usize, Fate)]) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let broker = Arc::new(Mutex::new(Broker {
            fates: fates.iter().copied().collect(),
            ..Broker::default()
        }));
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let (broker, stream) = (broker.clone(), stream.unwrap());
                std::thread::spawn(move || serve(&broker, stream));
            }
        });
        address
    }

    fn deliver(&mut self, client: &[u8], packet: &[u8]) {
        match self.online.get_mut(client) {
            Some(stream) => drop(stream.write_all(packet)),
            None => self
                .stored
                .entry(client.to_vec())
                .or_default()
                .extend_from_slice(packet),
        }
    }

    /// Takes a PUBLISH and gives its reason code.
    fn publish(&mut self, first: u8, body: &[u8]) -> u8 {
        let fate = self.fates.get(&self.published).copied();
        self.published += 1;
        if fate == Some(Fate::Refused) {
            return 0x97;
        }
        let topic = &body[2..2 + usize::from(body[1])];
        let packet = [&[first, body.len() as u8], body].concat();
        let subscribers = self.subscribers.get(topic).cloned().unwrap_or_default();
        if subscribers.is_empty() {
            return 0x10;
        }
        for client in subscribers {
            let times = match fate {
                Some(Fate::Lost) => 0,
                Some(Fate::Twice) => 2,
                _ => 1,
            };
            self.deliver(&client, &packet.repeat(times));
        }
        0
    }
}

fn serve(broker: &Mutex<Broker>, mut stream: TcpStream) {
    let mut client = Vec::new();
    loop {
        // No packet of these tests is longer than 127 bytes, but SUBSCRIBE.
        let mut byte = [0];
        let mut header = [0; 2];
        if stream.read_exact(&mut header).is_err() {
            break;
        }
        let mut length = usize::from(header[1] & 127);
        if header[1] > 127 {
            stream.read_exact(&mut byte).unwrap();
            length += usize::from(byte[0]) << 7;
        }
        let mut body = vec![0; length];
        stream.read_exact(&mut body).unwrap();
        let mut broker = broker.lock().unwrap();
        match header[0] >> 4 {
            1 => {
                let properties = usize::from(body[10]);
                client = body[13 + properties..].to_vec();
                let stored = broker.stored.remove(&client).unwrap_or_default();
                stream.write_all(&[0x20, 3, 1, 0, 0]).unwrap();
                stream.write_all(&stored).unwrap();
                let online = stream.try_clone().unwrap();
                broker.online.insert(client.clone(), online);
            }
            3 => {
                let qos = header[0] >> 1 & 3;
                let code = broker.publish(header[0], &body);
                let pid = 2 + usize::from(body[1]);
                if qos == 1 {
                    let answer = [0x40, 3, body[pid], body[pid + 1], code];
                    stream.write_all(&answer).unwrap();
                }
            }
            8 => {
                let mut at = 3;
                let mut answer = vec![0x90, 3, body[0], body[1], 0];
                while at < body.len() {
                    let end = at + 2 + usize::from(body[at + 1]);
                    let topic = body[at + 2..end].to_vec();
                    let subscribers = broker.subscribers.entry(topic).or_default();
                    subscribers.push(client.clone());
                    answer.push(1);
                    answer[1] += 1;
                    at = end + 1;
                }
                stream.write_all(&answer).unwrap();
            }
            14 => break,
            _ => {}
        }
    }
    broker.lock().unwrap().online.remove(&client);
}

/// Runs the tool; its exit status and its results.
fn play(broker: SocketAddr, options: &str) -> (i32, Value) {
    let mut words = options.split_whitespace();
    let output = Command::new(env!("CARGO_BIN_EXE_many-clients"))
        .arg(words.next().unwrap())
        .args(["--broker", &broker.to_string()])
        .args(words)
        .output()
        .unwrap();
    let text = String::from_utf8(output.stdout).unwrap();
    let last = text.lines().last().unwrap_or_else(|| {
        panic!("no result: {}", String::from_utf8_lossy(&output.stderr));
    });
    (
        output.status.code().unwrap(),
        serde_json::from_str(last).unwrap(),
    )
}

#[test]
fn a_probe_counts_what_is_lost_and_what_comes_twice() {
    // The probe sends QoS 0 and QoS 1 in turn: even numbers are QoS 0.
    let broker = Broker::start(&[
        (10, Fate::Lost),
        (20, Fate::Lost),
        (31, Fate::Lost),
        (40, Fate::Twice),
        (51, Fate::Refused),
    ]);
    let (status, result) = play(broker, "probe --rate 100 --seconds 1 --grace 0.5");
    assert_eq!(status, 1, "{result}");
    for (qos, name, value) in [
        ("qos0", "due", 100),
        ("qos0", "sent", 100),
        ("qos0", "received", 98),
        ("qos0", "lost", 2),
        ("qos0", "duplicates", 1),
        ("qos1", "due", 100),
        ("qos1", "sent", 100),
        ("qos1", "lost", 2),
        ("qos1", "lost_though_acknowledged", 1),
        ("qos1", "duplicates", 0),
    ] {
        assert_eq!(result[qos][name], value, "{qos} {name}: {result}");
    }
    // What never came is a silence to the end of the run.
    let silence = result["qos0"]["longest_silence_ms"].as_f64().unwrap();
    assert!(silence > 500.0, "{result}");
}

#[test]
fn a_drain_counts_against_what_the_fill_was_told() {
    let ledger = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("ledger");
    let ledger = ledger.to_str().unwrap();
    let broker = Broker::start(&[(3, Fate::Lost), (40, Fate::Twice), (77, Fate::Refused)]);
    let shape = "--clients 20 --recipients 2";
    let (_, result) = play(
        broker,
        &format!("connect {shape} --subs 11 --persistent --hold 0 --leave close"),
    );
    assert_eq!(result["subscriptions"], 220, "{result}");
    assert_eq!(result["faults"].as_array().unwrap().len(), 0, "{result}");

    let (status, result) = play(
        broker,
        &format!("fill {shape} --messages 100 --publishers 5 --size 64 --ledger {ledger}"),
    );
    assert_eq!(status, 1, "{result}");
    assert_eq!(result["acknowledged"], 99, "{result}");
    assert_eq!(result["reasons"]["puback 0x97"], 1, "{result}");

    let (status, result) = play(broker, &format!("drain --stall 1 --ledger {ledger}"));
    std::fs::remove_file(ledger).unwrap();
    assert_eq!(status, 1, "{result}");
    assert_eq!(result["expected"], 198, "{result}");
    assert_eq!(result["delivered"], 196, "{result}");
    assert_eq!(result["missing"], 2, "{result}");
    assert_eq!(result["sessions_short"], 2, "{result}");
    assert_eq!(result["duplicates"], 2, "{result}");
}

#[test]
fn a_fill_whose_sessions_are_not_there_says_so() {
    let ledger = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("nobody");
    let ledger = ledger.to_str().unwrap();
    for (recipients, ok) in [(1, false), (0, true)] {
        let shape = format!("--clients 20 --recipients {recipients} --topics 20");
        let (_, result) = play(
            Broker::start(&[]),
            &format!("fill {shape} --messages 60 --publishers 2 --size 64 --ledger {ledger}"),
        );
        assert_eq!(result["ok"], ok, "{result}");
        assert_eq!(result["acknowledged"], 60, "{result}");
        assert_eq!(result["unmatched"], 60, "{result}");
    }
    std::fs::remove_file(ledger).unwrap();
}

#[test]
fn a_command_line_with_an_unknown_option_is_refused() {
    let output = Command::new(env!("CARGO_BIN_EXE_many-clients"))
        .args(["probe", "--broker", "127.0.0.1:1", "--clients", "3"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains("--clients"));
}
