//! Listeners of MQTT over WebSocket (`protocol websockets`), started from a
//! `mosquitto.conf`: `ws://`, `wss://`, and what they ask of a client
//! (MQTT 5.0 and 3.1.1, section 6; RFC 6455).
use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// How long a client waits for the broker: a watchdog only.
const PATIENCE: Duration = Duration::from_secs(10);

/// A broker started from a configuration; stopped and reaped on drop.
struct Broker {
    child: Child,
    dir: PathBuf,
    /// Its listeners in the order of the file, with what the report says.
    listeners: Vec<(SocketAddr, String)>,
}

impl Broker {
    fn start(dir: PathBuf, body: &str, listeners: usize, options: &[&str]) -> Self {
        let conf = dir.join("mosquitto.conf");
        let events = dir.join("events.jsonl");
        let common = format!(
            "persistence false\nallow_anonymous true\nmqttiumd_events {}\n",
            events.display()
        );
        std::fs::write(&conf, common + body).unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
            .arg("-c")
            .arg(&conf)
            .args(options)
            .stdout(Stdio::piped())
            .spawn()
            .expect("spawn mqttiumd");
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let ready = lines.next().unwrap().unwrap();
        assert!(ready.starts_with("mqttiumd ready "), "{ready}");
        let report = |line: String| {
            let said = line.strip_prefix("mqttiumd listener ").unwrap();
            let (address, mode) = said.split_once(": ").unwrap();
            (address.parse().unwrap(), mode.to_owned())
        };
        let listeners = (lines.by_ref().take(listeners))
            .map(|line| report(line.unwrap()))
            .collect();
        // The rest of the output is not read: keep the pipe drained.
        std::thread::spawn(move || lines.for_each(drop));
        Self {
            child,
            dir,
            listeners,
        }
    }

    fn address(&self, listener: usize) -> SocketAddr {
        self.listeners[listener].0
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn temp_dir(name: &str) -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-websocket-{name}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("temp dir");
    dir
}

trait Stream: Read + Write {}
impl<S: Read + Write> Stream for S {}

fn tcp(address: SocketAddr) -> TcpStream {
    let stream = TcpStream::connect_timeout(&address, PATIENCE).unwrap();
    stream.set_read_timeout(Some(PATIENCE)).unwrap();
    stream
}

/// Makes `server.crt` and `server.key` in `dir`, which signs itself.
fn certificate(dir: &Path) {
    let status = Command::new("openssl")
        .args(["req", "-x509", "-newkey", "ec", "-nodes", "-days", "2"])
        .args(["-pkeyopt", "ec_paramgen_curve:P-256", "-subj", "/CN=test"])
        .args(["-addext", "subjectAltName=IP:127.0.0.1"])
        .args(["-addext", "basicConstraints=critical,CA:FALSE"])
        .args(["-keyout", "server.key", "-out", "server.crt"])
        .current_dir(dir)
        .stderr(Stdio::null())
        .status()
        .expect("openssl");
    assert!(status.success());
}

/// A TLS client that trusts the certificate of `dir`, and offers what a
/// browser does.
fn tls(dir: &Path, address: SocketAddr) -> impl Stream + use<> {
    let pem = std::fs::read(dir.join("server.crt")).unwrap();
    let mut roots = rustls::RootCertStore::empty();
    for certificate in rustls_pemfile::certs(&mut pem.as_slice()) {
        roots.add(certificate.unwrap()).unwrap();
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    let name = rustls::pki_types::ServerName::IpAddress(address.ip().into());
    let session = rustls::ClientConnection::new(Arc::new(config), name).unwrap();
    rustls::StreamOwned::new(session, tcp(address))
}

/// The request of a browser: more headers than the broker reads.
fn request(address: SocketAddr, headers: &str) -> String {
    format!(
        "GET /mqtt HTTP/1.1\r\nHost: {address}\r\nConnection: keep-alive, Upgrade\r\n\
         Pragma: no-cache\r\nCache-Control: no-cache\r\nUser-Agent: test\r\nUpgrade: websocket\r\n\
         Sec-WebSocket-Version: 13\r\nAccept-Encoding: gzip, deflate, br\r\nCookie: a=b\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
         Sec-WebSocket-Extensions: permessage-deflate; client_max_window_bits\r\n{headers}\r\n"
    )
}

/// The head of the answer to a request.
fn head(stream: &mut dyn Stream) -> String {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        let mut byte = [0];
        stream.read_exact(&mut byte).expect("the end of the head");
        head.push(byte[0]);
    }
    String::from_utf8(head).unwrap()
}

/// What an HTTP client that asks with `headers` reads before the end.
fn refused(address: SocketAddr, headers: &str) -> String {
    let mut stream = tcp(address);
    let request = request(address, headers);
    stream.write_all(request.as_bytes()).unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).unwrap();
    answer
}

/// A client of MQTT over WebSocket.
struct Client {
    stream: Box<dyn Stream>,
    /// The data of the frames read, and not taken.
    data: Vec<u8>,
}

impl Client {
    /// The broker takes the subprotocol, and no extension.
    fn new(mut stream: Box<dyn Stream>, address: SocketAddr) -> Self {
        let request = request(address, "Sec-WebSocket-Protocol: mqtt\r\n");
        stream.write_all(request.as_bytes()).unwrap();
        let head = head(&mut *stream);
        assert!(head.starts_with("HTTP/1.1 101 "), "{head}");
        for header in [
            "Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n",
            "Sec-WebSocket-Protocol: mqtt\r\n",
        ] {
            assert!(head.contains(header), "{head}");
        }
        assert!(!head.contains("Extensions"), "{head}");
        Self {
            stream,
            data: Vec::new(),
        }
    }

    fn sends(&mut self, first: u8, payload: &[u8]) {
        self.stream.write_all(&frame(first, payload)).unwrap();
    }

    fn say(&mut self, packet: &[u8]) {
        self.sends(BINARY, packet);
    }

    /// The next frame of the broker, a short one; `None` when the connection
    /// has ended.
    fn hears(&mut self) -> Option<(u8, Vec<u8>)> {
        let mut head = [0; 2];
        match self.stream.read_exact(&mut head) {
            Err(error) if error.kind() == ErrorKind::UnexpectedEof => return None,
            read => read.unwrap(),
        }
        assert!(head[1] < 126, "a short frame, not masked: {head:02x?}");
        let mut payload = vec![0; head[1].into()];
        self.stream.read_exact(&mut payload).unwrap();
        Some((head[0], payload))
    }

    /// The next packet, a short one; nothing when the connection has ended.
    fn takes(&mut self) -> Vec<u8> {
        while (self.data.get(1)).is_none_or(|&rest| self.data.len() < 2 + usize::from(rest)) {
            let Some((first, payload)) = self.hears().filter(|(first, _)| *first != CLOSE) else {
                return Vec::new();
            };
            assert_eq!(
                first, BINARY,
                "conformance-assert: websocket-packets-in-binary-frames"
            );
            self.data.extend(payload);
        }
        let packet = 2 + usize::from(self.data[1]);
        self.data.drain(..packet).collect()
    }

    /// Whether the next packet is the CONNACK that accepts its CONNECT. In MQTT
    /// 5, properties follow.
    fn is_accepted(&mut self) -> bool {
        let connack = self.takes();
        connack.first() == Some(&0x20) && connack[2..4] == [0, 0]
    }

    fn connect(&mut self, level: u8, client_id: &[u8; 2]) {
        self.say(&connect(level, client_id));
        assert!(self.is_accepted());
    }

    fn subscribe(&mut self, level: u8, topic: u8) {
        self.say(&subscribe(level, topic));
        assert_eq!(self.takes(), suback(level));
    }

    /// What it reads up to the end of the connection.
    fn ends(&mut self) -> Vec<u8> {
        let mut end = Vec::new();
        self.stream.read_to_end(&mut end).unwrap();
        end
    }
}

/// A short frame of a client, with its first byte as it is.
fn frame(first: u8, payload: &[u8]) -> Vec<u8> {
    const MASK: [u8; 4] = [7, 91, 200, 3];
    assert!(payload.len() < 126);
    let length = u8::try_from(payload.len()).unwrap();
    let masked = payload.iter().zip(MASK.iter().cycle()).map(|(b, m)| b ^ m);
    let header = [first, 0x80 | length].into_iter().chain(MASK);
    header.chain(masked).collect()
}

/// The first byte of a frame that is a whole message.
const BINARY: u8 = 0x82;
const TEXT: u8 = 0x81;
const PING: u8 = 0x89;
const PONG: u8 = 0x8a;
const CLOSE: u8 = 0x88;

/// The levels of MQTT 3.1.1 and of MQTT 5.
const V311: u8 = 4;
const V5: u8 = 5;

/// A broker with one listener, of WebSocket.
fn broker(name: &str) -> Broker {
    let body = "listener 0 127.0.0.1\nprotocol websockets\n";
    Broker::start(temp_dir(name), body, 1, &[])
}

/// A packet: `head`, the empty properties that MQTT 5 has there, and `tail`.
fn packet(level: u8, first: u8, head: &[u8], tail: &[u8]) -> Vec<u8> {
    let properties: &[u8] = if level == V5 { &[0] } else { &[] };
    let body = [head, properties, tail].concat();
    let length = u8::try_from(body.len()).unwrap();
    [vec![first, length], body].concat()
}

fn connect(level: u8, client_id: &[u8; 2]) -> Vec<u8> {
    let [a, b] = *client_id;
    let head = [0, 4, b'M', b'Q', b'T', b'T', level, 2, 0, 30];
    packet(level, 0x10, &head, &[0, 2, a, b])
}

/// The CONNACK of MQTT 3.1.1 that accepts.
const CONNACK: &[u8] = &[0x20, 2, 0, 0];

fn subscribe(level: u8, topic: u8) -> Vec<u8> {
    packet(level, 0x82, &[0, 1], &[0, 1, topic, 0])
}

fn suback(level: u8) -> Vec<u8> {
    packet(level, 0x90, &[0, 1], &[0])
}

fn publish(level: u8, topic: u8, payload: &[u8]) -> Vec<u8> {
    packet(level, 0x30, &[0, 1, topic], payload)
}

/// A client of a listener of WebSocket and one of MQTT alone talk to each
/// other, on `ws://` with and without I/O threads, and on `wss://`.
#[test]
fn a_websocket_client_and_another_one_talk() {
    for (secure, threads, level) in [(false, "0", V311), (false, "2", V5), (true, "2", V5)] {
        let dir = temp_dir("talk");
        let mut listener = "listener 0 127.0.0.1\nprotocol websockets\n".to_owned();
        if secure {
            certificate(&dir);
            let d = dir.display();
            listener += &format!("certfile {d}/server.crt\nkeyfile {d}/server.key\n");
        }
        let body = listener + "listener 0 127.0.0.1\n";
        let broker = Broker::start(dir.clone(), &body, 2, &["--io-threads", threads]);
        let mode = &broker.listeners[0].1;
        let on = if secure { "TLS" } else { "plain TCP" };
        assert!(mode.starts_with(&format!("WebSocket on {on}")), "{mode}");
        let stream: Box<dyn Stream> = if secure {
            Box::new(tls(&dir, broker.address(0)))
        } else {
            Box::new(tcp(broker.address(0)))
        };
        let mut client = Client::new(stream, broker.address(0));
        client.connect(level, b"ws");
        client.subscribe(level, b'a');

        let mut other = tcp(broker.address(1));
        other.write_all(&connect(V311, b"xx")).unwrap();
        other.write_all(&subscribe(V311, b'b')).unwrap();
        let mut answers = [0; 4 + 5];
        other.read_exact(&mut answers).unwrap();
        assert_eq!(answers[..], [CONNACK, &suback(V311)].concat());

        client.say(&publish(level, b'b', b"1"));
        let mut message = [0; 6];
        other.read_exact(&mut message).unwrap();
        assert_eq!(message[..], publish(V311, b'b', b"1"));
        other.write_all(&publish(V311, b'a', b"2")).unwrap();
        assert_eq!(client.takes(), publish(level, b'a', b"2"));

        // The client leaves as a library does. In one write: the broker may
        // end the connection at the DISCONNECT.
        let leaves = [frame(BINARY, b"\xe0\0"), frame(CLOSE, b"\x03\xe8")];
        client.stream.write_all(&leaves.concat()).unwrap();
        assert_eq!(client.ends(), b"\x88\x02\x03\xe8", "a Close, and the end");
    }
}

/// SIGHUP reads the certificate of a `wss://` listener again: who connects then
/// is given the new one, and who was connected goes on.
#[test]
fn a_reload_gives_a_secure_listener_its_new_certificate() {
    let dir = temp_dir("reload");
    certificate(&dir);
    let d = dir.display();
    let body = format!(
        "listener 0 127.0.0.1\nprotocol websockets\ncertfile {d}/server.crt\nkeyfile {d}/server.key\n"
    );
    let broker = Broker::start(dir.clone(), &body, 1, &[]);
    let address = broker.address(0);
    let [mut before, mut after] = [b"be", b"af"].map(|client_id| {
        if client_id == b"af" {
            // It signs itself: whoever trusts it takes no other.
            certificate(&dir);
            let pid = nix::unistd::Pid::from_raw(broker.child.id().try_into().unwrap());
            nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGHUP).unwrap();
            let deadline = Instant::now() + PATIENCE;
            while !std::fs::read_to_string(dir.join("events.jsonl"))
                .unwrap()
                .contains("\"certificate_reloaded\"")
            {
                assert!(Instant::now() < deadline, "the certificate is not read");
                std::thread::sleep(Duration::from_millis(5));
            }
        }
        let mut client = Client::new(Box::new(tls(&dir, address)), address);
        client.connect(V5, client_id);
        client.subscribe(V5, client_id[0]);
        client
    });
    before.say(&publish(V5, b'a', b"1"));
    assert_eq!(after.takes(), publish(V5, b'a', b"1"));
    after.say(&publish(V5, b'b', b"2"));
    assert_eq!(before.takes(), publish(V5, b'b', b"2"));
}

/// The packets stand anywhere in the frames (MQTT-6.0.0-2): several in one, or
/// one in several, of one message or not, with a Ping among them.
#[test]
fn the_packets_stand_anywhere_in_the_frames() {
    packets_across_frames(V5);
}

#[test]
fn legacy_packets_stand_anywhere_in_the_frames() {
    packets_across_frames(V311);
}

fn packets_across_frames(level: u8) {
    let broker = broker("frames");
    let address = broker.address(0);
    let mut client = Client::new(Box::new(tcp(address)), address);
    let first = connect(level, b"ws");
    client.sends(0x02, &first[..1]);
    client.sends(PING, b"there?");
    assert_eq!(client.hears(), Some((PONG, b"there?".to_vec())));
    client.sends(0x00, &first[1..9]);
    client.sends(0x80, &first[9..]);
    assert!(
        client.is_accepted(),
        "conformance-assert: websocket-packets-across-frames (a CONNECT in three)"
    );
    client.subscribe(level, b'a');
    // Three packets in two frames, with the cut at each place.
    let sent = [b"1", b"2", b"3"].map(|payload| publish(level, b'a', payload));
    let stream = sent.concat();
    for cut in 0..=stream.len() {
        let (one, two) = stream.split_at(cut);
        client.say(one);
        client.say(two);
        // The answer to a PINGREQ is last: a packet that is lost has no time.
        client.say(b"\xc0\0");
        let next = || Some(client.takes()).filter(|packet| !matches!(packet[..], [] | [0xd0, 0]));
        let heard: Vec<_> = std::iter::from_fn(next).collect();
        assert_eq!(
            heard, sent,
            "conformance-assert: websocket-packets-across-frames (cut at {cut})"
        );
    }
}

/// MQTT is in binary frames: one of text ends the connection (MQTT-6.0.0-1),
/// whether its payload is UTF-8 or not, and neither the packet that it holds nor
/// the next one is taken.
#[test]
fn a_text_frame_ends_the_connection() {
    let broker = broker("text-alone");
    let address = broker.address(0);
    let mut client = Client::new(Box::new(tcp(address)), address);
    client.connect(V5, b"ws");
    client.subscribe(V5, b'a');
    // UTF-8, and a whole packet; nothing follows it.
    let message = publish(V5, b'a', b"1");
    assert!(std::str::from_utf8(&message).is_ok());
    client.sends(TEXT, &message);
    assert_eq!(
        client.hears(),
        Some((CLOSE, b"\x03\xeb".to_vec())),
        "conformance-assert: websocket-text-frame-closes (valid text)"
    );
    assert_eq!(
        client.hears(),
        None,
        "conformance-assert: websocket-text-frame-closes (it stays open after valid text)"
    );
    text_frame_closes(V5);
}

#[test]
fn a_text_frame_ends_a_legacy_connection() {
    let broker = broker("legacy-text-alone");
    let address = broker.address(0);
    let mut client = Client::new(Box::new(tcp(address)), address);
    client.connect(V311, b"ws");
    client.subscribe(V311, b'a');
    // UTF-8, and a whole packet; nothing follows it.
    let message = publish(V311, b'a', b"1");
    assert!(std::str::from_utf8(&message).is_ok());
    client.sends(TEXT, &message);
    assert_eq!(
        client.hears(),
        Some((CLOSE, b"\x03\xeb".to_vec())),
        "conformance-assert: websocket-text-frame-closes (valid text)"
    );
    assert_eq!(
        client.hears(),
        None,
        "conformance-assert: websocket-text-frame-closes (it stays open after valid text)"
    );
    text_frame_closes(V311);
}

fn text_frame_closes(level: u8) {
    const PINGREQ: &[u8] = b"\xc0\0";
    let broker = broker("text");
    let address = broker.address(0);
    let mut client = Client::new(Box::new(tcp(address)), address);
    client.connect(level, b"ws");
    let said = [frame(TEXT, PINGREQ), frame(BINARY, PINGREQ)].concat();
    client.stream.write_all(&said).unwrap();
    assert_eq!(
        client.hears(),
        Some((CLOSE, b"\x03\xeb".to_vec())),
        "conformance-assert: websocket-text-frame-closes"
    );
    assert_eq!(
        client.hears(),
        None,
        "conformance-assert: websocket-text-frame-closes (it stays open)"
    );
}

/// Whatever the client offers beside it, the subprotocol is `mqtt`
/// (MQTT-6.0.0-4).
#[test]
fn the_subprotocol_is_mqtt() {
    subprotocol(V5);
}

#[test]
fn the_subprotocol_of_a_legacy_client_is_mqtt() {
    subprotocol(V311);
}

fn subprotocol(level: u8) {
    let broker = broker("subprotocol");
    let address = broker.address(0);
    for offer in ["mqtt", "mqttv3.1, mqtt", "mqtt,mqttv3.1", "other, mqtt"] {
        let mut stream = tcp(address);
        let request = request(address, &format!("Sec-WebSocket-Protocol: {offer}\r\n"));
        stream.write_all(request.as_bytes()).unwrap();
        let head = head(&mut stream);
        assert!(head.starts_with("HTTP/1.1 101 "), "{offer}: {head}");
        let given: Vec<_> = (head.lines())
            .filter_map(|line| line.strip_prefix("Sec-WebSocket-Protocol: "))
            .collect();
        assert_eq!(
            given,
            ["mqtt"],
            "conformance-assert: websocket-subprotocol-mqtt ({offer})"
        );
        let mut client = Client {
            stream: Box::new(stream),
            data: Vec::new(),
        };
        client.connect(level, b"ws");
    }
}

/// A listener serves the clients that offer `mqtt`, from the origins that it
/// names, with a request that is not too long. A client of MQTT alone is no
/// client of it, nor the reverse.
#[test]
fn a_listener_refuses_what_it_does_not_serve() {
    let body = "packet_buffer_size 1024\nlistener 0 127.0.0.1\nprotocol websockets\n\
                websockets_origin https://a.example\nwebsockets_origin https://b.example\n\
                listener 0 127.0.0.1\nprotocol websockets\nlistener 0 127.0.0.1\n";
    let broker = Broker::start(temp_dir("refuses"), body, 3, &[]);
    let [named, any, mqtt] = [0, 1, 2].map(|listener| broker.address(listener));
    let offer = "Sec-WebSocket-Protocol: mqtt\r\n";
    let from = |origin: &str| format!("{offer}Origin: {origin}\r\n");
    let mut stream = tcp(named);
    let request = request(named, &from("https://b.example"));
    stream.write_all(request.as_bytes()).unwrap();
    assert!(head(&mut stream).starts_with("HTTP/1.1 101 "));
    let long = format!("{offer}Cookie: {}\r\n", "x".repeat(1_024));
    for (address, headers, status) in [
        (named, from("https://c.example"), "403 "),
        (named, offer.to_owned(), "403 "),
        (
            any,
            "Sec-WebSocket-Protocol: mqttv3.1\r\n".to_owned(),
            "400 ",
        ),
        (any, String::new(), "400 "),
        (any, long, "431 "),
    ] {
        let answer = refused(address, &headers);
        let expected = format!("HTTP/1.1 {status}");
        assert!(answer.starts_with(&expected), "{headers}: {answer}");
    }
    assert_eq!(refused(mqtt, offer), "", "a listener of MQTT alone");
    let mut stream = tcp(any);
    stream.write_all(&connect(V311, b"xx")).unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).unwrap();
    assert!(answer.starts_with("HTTP/1.1 400 "), "{answer}");
}
