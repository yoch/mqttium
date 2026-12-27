//! A broker started from a `mosquitto.conf` with an `acl_file` applies it
//! (record 0081): a PUBLISH without the write right is refused with 0x87
//! and not routed, its connection kept; a subscription wider than the rights
//! is granted and receives only what its client may read, judged by that
//! client's own identity.
#![cfg(target_os = "linux")]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use mqttiumd_contract::pubsub::MAX_SUBSCRIPTIONS;

const V5: u8 = 5;

struct Broker {
    child: Child,
    addr: SocketAddr,
    dir: PathBuf,
}

impl Broker {
    fn start(name: &str, acl: &str) -> Self {
        let dir =
            std::env::temp_dir().join(format!("mqttiumd-acl-boot-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("temp dir");
        std::fs::write(dir.join("acl"), acl).unwrap();
        let conf = dir.join("mosquitto.conf");
        std::fs::write(
            &conf,
            "listener 0 127.0.0.1\nallow_anonymous true\nmqttiumd_storage_mode volatile\n\
             log_dest file ./events.jsonl\nacl_file acl\n",
        )
        .unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
            .args(["-c", conf.to_str().unwrap()])
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn mqttiumd -c");
        let mut line = String::new();
        BufReader::new(child.stdout.take().expect("stdout"))
            .read_line(&mut line)
            .expect("read readiness");
        let addr = line
            .strip_prefix("mqttiumd ready ")
            .unwrap_or_else(|| panic!("unexpected ready line: {line:?}"))
            .split_whitespace()
            .next()
            .unwrap()
            .parse()
            .unwrap();
        Self { child, addr, dir }
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        let pid = nix::unistd::Pid::from_raw(self.child.id() as i32);
        let _ = nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGINT);
        let deadline = Instant::now() + Duration::from_secs(5);
        while self.child.try_wait().ok().flatten().is_none() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn varint(mut n: usize, out: &mut Vec<u8>) {
    loop {
        let mut byte = (n % 128) as u8;
        n /= 128;
        if n > 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if n == 0 {
            return;
        }
    }
}

fn read_varint(bytes: &[u8]) -> usize {
    let (mut value, mut shift) = (0usize, 0);
    for byte in bytes {
        value |= usize::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return value;
        }
        shift += 7;
    }
    panic!("a truncated variable byte integer");
}

fn text(value: &str, out: &mut Vec<u8>) {
    out.extend_from_slice(&(value.len() as u16).to_be_bytes());
    out.extend_from_slice(value.as_bytes());
}

fn packet(first: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![first];
    varint(body.len(), &mut out);
    out.extend_from_slice(body);
    out
}

struct Client {
    stream: TcpStream,
    level: u8,
}

impl Client {
    fn connect(addr: SocketAddr, level: u8, id: &str) -> Self {
        let mut stream = TcpStream::connect(addr).expect("connect");
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut body = Vec::new();
        text("MQTT", &mut body);
        body.push(level);
        body.push(0x02);
        body.extend_from_slice(&60u16.to_be_bytes());
        if level == V5 {
            body.push(0);
        }
        text(id, &mut body);
        stream.write_all(&packet(0x10, &body)).unwrap();
        let mut client = Self { stream, level };
        let (first, connack) = client.read();
        assert_eq!(first, 0x20, "a CONNACK");
        assert_eq!(connack[1], 0, "a successful CONNACK");
        client
    }

    fn read(&mut self) -> (u8, Vec<u8>) {
        let mut first = [0u8; 1];
        self.stream
            .read_exact(&mut first)
            .expect("read packet type");
        let mut length = Vec::new();
        loop {
            let mut byte = [0u8; 1];
            self.stream
                .read_exact(&mut byte)
                .expect("read remaining length");
            length.push(byte[0]);
            if byte[0] & 0x80 == 0 {
                break;
            }
        }
        let mut body = vec![0u8; read_varint(&length)];
        self.stream.read_exact(&mut body).expect("read body");
        (first[0], body)
    }

    fn send(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).unwrap();
    }

    fn subscribe(&mut self, packet_id: u16, filter: &str) {
        let mut body = packet_id.to_be_bytes().to_vec();
        if self.level == V5 {
            body.push(0);
        }
        text(filter, &mut body);
        body.push(1);
        self.send(&packet(0x82, &body));
        let (first, suback) = self.read();
        assert_eq!(first, 0x90, "a SUBACK");
        assert_eq!(suback.last(), Some(&1), "granted");
    }

    /// Subscribes to every filter, 512 a packet, each granted QoS 1.
    fn subscribe_all(&mut self, filters: &[String]) {
        for (n, part) in filters.chunks(512).enumerate() {
            let mut body = (n as u16 + 1).to_be_bytes().to_vec();
            if self.level == V5 {
                body.push(0);
            }
            for filter in part {
                text(filter, &mut body);
                body.push(1);
            }
            self.send(&packet(0x82, &body));
            let (first, suback) = self.read();
            assert_eq!(first, 0x90, "a SUBACK");
            assert!(
                suback.ends_with(&vec![1; part.len()]),
                "every filter granted"
            );
        }
    }

    fn publish(&mut self, packet_id: u16, topic: &str, qos: u8) {
        let mut body = Vec::new();
        text(topic, &mut body);
        if qos > 0 {
            body.extend_from_slice(&packet_id.to_be_bytes());
        }
        if self.level == V5 {
            body.push(0);
        }
        body.extend_from_slice(b"payload");
        self.send(&packet(0x30 | (qos << 1), &body));
    }

    /// The next packet, which must be the PINGRESP of a PINGREQ sent now:
    /// the connection is open and answered nothing else in between.
    fn alive(&mut self) {
        self.send(&[0xc0, 0]);
        let (first, _) = self.read();
        assert_eq!(first, 0xd0, "a PINGRESP, the connection still open");
    }
}

#[test]
fn a_broker_booted_with_an_acl_file_applies_it() {
    let broker = Broker::start("applies", "topic readwrite ok/#\ntopic write w/#\n");
    // Granted although wider than the rights: the read right is checked per
    // message.
    let mut observer = Client::connect(broker.addr, V5, "observer");
    observer.subscribe(1, "#");
    let mut client = Client::connect(broker.addr, V5, "publisher");
    // No write right: refused, not routed, the connection kept.
    client.publish(1, "denied/x", 1);
    let (first, puback) = client.read();
    assert_eq!((first, puback.as_slice()), (0x40, &[0, 1, 0x87][..]));
    client.alive();
    // Write without read: accepted, but the observer may not read it.
    client.publish(2, "w/x", 1);
    let (first, puback) = client.read();
    assert_eq!(first, 0x40);
    assert!(
        puback.len() == 2 || puback[2] < 0x80,
        "w/x accepted: {puback:?}"
    );
    // Readable: the first and only PUBLISH the observer gets.
    client.publish(3, "ok/x", 1);
    let (first, _) = client.read();
    assert_eq!(first, 0x40);
    let (first, body) = observer.read();
    assert_eq!(first & 0xf0, 0x30, "a PUBLISH");
    let len = usize::from(u16::from_be_bytes([body[0], body[1]]));
    assert_eq!(
        &body[2..2 + len],
        b"ok/x",
        "only the readable topic is delivered"
    );
    observer.alive();
}

/// The topic of the next packet, which must be a QoS 1 PUBLISH; it is
/// acknowledged.
fn received(client: &mut Client) -> Vec<u8> {
    let (first, body) = client.read();
    assert_eq!(first & 0xf6, 0x32, "a QoS 1 PUBLISH");
    let len = usize::from(u16::from_be_bytes([body[0], body[1]]));
    let id = &body[2 + len..4 + len];
    client.send(&packet(0x40, id));
    body[2..2 + len].to_vec()
}

#[test]
fn each_subscriber_reads_by_its_own_client_id() {
    // The publisher may write under `own/`; each client may read only its
    // own level, by the `%c` pattern.
    let broker = Broker::start("client_id", "topic write own/#\npattern read own/%c/#\n");
    let mut sa = Client::connect(broker.addr, V5, "sa");
    sa.subscribe(1, "own/#");
    let mut sb = Client::connect(broker.addr, V5, "sb");
    sb.subscribe(1, "own/#");
    let mut publisher = Client::connect(broker.addr, V5, "publisher");
    // In this order, a copy for the wrong subscriber would come first.
    for (id, topic) in [(1, "own/sb/1"), (2, "own/sa/2"), (3, "own/sb/3")] {
        publisher.publish(id, topic, 1);
        let (first, puback) = publisher.read();
        assert_eq!(first, 0x40);
        assert!(puback.len() == 2 || puback[2] < 0x80, "{topic}: {puback:?}");
    }
    assert_eq!(received(&mut sa), b"own/sa/2");
    assert_eq!(received(&mut sb), b"own/sb/1");
    assert_eq!(received(&mut sb), b"own/sb/3");
    sa.alive();
    sb.alive();
}

/// One client holds as many filters as the broker accepts, which its rules
/// do not cover: they allow some of the topics of a filter, or none. Every
/// such filter counts in the work of any PUBLISH, which is served.
fn a_publish_among_the_most_filters(name: &str, filters: &[String]) {
    assert_eq!(filters.len(), MAX_SUBSCRIPTIONS);
    let broker = Broker::start(name, "topic readwrite a/+/x\n");
    let mut subscriber = Client::connect(broker.addr, V5, "subscriber");
    subscriber.subscribe_all(filters);
    let mut publisher = Client::connect(broker.addr, V5, "publisher");
    publisher.publish(1, "a/7/x", 1);
    let (first, puback) = publisher.read();
    assert_eq!(first, 0x40, "a PUBACK");
    assert!(puback.len() == 2 || puback[2] < 0x80, "{puback:?}");
    assert_eq!(received(&mut subscriber), b"a/7/x");
    publisher.alive();
    subscriber.alive();
}

#[test]
fn a_publish_is_served_among_the_most_wildcard_filters_the_rules_cover_in_part() {
    let filters: Vec<String> = (0..MAX_SUBSCRIPTIONS).map(|n| format!("a/{n}/#")).collect();
    a_publish_among_the_most_filters("wildcard", &filters);
}

#[test]
fn a_publish_is_served_among_the_most_exact_filters_the_rules_do_not_cover() {
    let mut filters: Vec<String> = (1..MAX_SUBSCRIPTIONS).map(|n| format!("a/{n}/y")).collect();
    filters.push("a/7/x".to_owned());
    a_publish_among_the_most_filters("exact", &filters);
}
