//! The certificate and the key of a TLS listener: what a start says of them,
//! on real connections. Certificates are made by `openssl` in the test's own
//! directory.
#[path = "support/certificates.rs"]
mod certificates;
#[path = "support/journal.rs"]
mod journal;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use certificates::Authority;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use serde_json::Value;

static NEXT: AtomicU64 = AtomicU64::new(0);

/// A watchdog only.
const PATIENCE: Duration = Duration::from_secs(10);

/// A directory with an authority; removed at the end of the test.
struct Files(PathBuf, Authority);

impl Files {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-certificates-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let authority = Authority::new(&dir);
        Self(dir, authority)
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }

    /// Writes `body` as the configuration, `@` standing for the directory,
    /// after the lines of a store in memory and of the journal.
    fn configure(&self, body: &str) {
        let text = format!("persistence false\nlog_dest file @/events.jsonl\n{body}");
        std::fs::write(
            self.path("mosquitto.conf"),
            text.replace('@', self.0.to_str().unwrap()),
        )
        .unwrap();
    }

    fn records(&self, kind: &str) -> Vec<Value> {
        journal::journal_file_text(self.path("events.jsonl"))
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|record| record["kind"] == kind)
            .collect()
    }
}

impl Drop for Files {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A broker on the configuration of `files`; killed and reaped on drop.
struct Broker {
    child: Child,
    /// The address of each listener, in the order of the start-up report.
    at: Vec<SocketAddr>,
}

impl Broker {
    fn start(files: &Files, listeners: usize) -> Self {
        let conf = files.path("mosquitto.conf");
        Self::start_with(&["-c", conf.to_str().unwrap()], listeners)
    }

    fn start_with(args: &[&str], listeners: usize) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn mqttiumd");
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let ready = lines.next().expect("readiness").unwrap();
        assert!(ready.starts_with("mqttiumd ready "), "{ready:?}");
        let at = (0..listeners)
            .map(|_| {
                let line = lines.next().expect("a listener").unwrap();
                line.strip_prefix("mqttiumd listener ")
                    .and_then(|rest| rest.split(": ").next())
                    .and_then(|address| address.parse().ok())
                    .unwrap_or_else(|| panic!("start-up report: {line:?}"))
            })
            .collect();
        // The rest of the output is not read: keep the pipe drained.
        std::thread::spawn(move || lines.for_each(drop));
        Self { child, at }
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Takes any certificate, whatever its dates and its authority, if the
/// broker proves that it holds its key.
#[derive(Debug)]
struct AnyWholePair;

impl ServerCertVerifier for AnyWholePair {
    fn verify_server_cert(
        &self,
        _: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signed: &rustls::DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        let provider = rustls::crypto::ring::default_provider();
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            signed,
            &provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signed: &rustls::DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        let provider = rustls::crypto::ring::default_provider();
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            signed,
            &provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        rustls::crypto::ring::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

/// An MQTT 3.1.1 client over TLS.
struct Client(rustls::StreamOwned<rustls::ClientConnection, TcpStream>);

impl Client {
    /// Connects as `name`, with a User Name and a Password if given; the
    /// client and what its CONNACK returned.
    fn open(
        at: SocketAddr,
        name: &str,
        user: Option<(&str, &str)>,
        certificate: Option<(&Path, &Path)>,
    ) -> std::io::Result<(Self, u8)> {
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let config = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(AnyWholePair));
        let config = match certificate {
            None => config.with_no_client_auth(),
            Some((cert, key)) => {
                let cert = std::fs::read(cert).unwrap();
                let key = std::fs::read(key).unwrap();
                let chain = rustls_pemfile::certs(&mut cert.as_slice())
                    .collect::<Result<_, _>>()
                    .unwrap();
                let key = rustls_pemfile::private_key(&mut key.as_slice());
                config
                    .with_client_auth_cert(chain, key.unwrap().unwrap())
                    .unwrap()
            }
        };
        let tls =
            rustls::ClientConnection::new(Arc::new(config), ServerName::IpAddress(at.ip().into()))
                .unwrap();
        let tcp = TcpStream::connect_timeout(&at, PATIENCE)?;
        tcp.set_read_timeout(Some(PATIENCE))?;
        let mut client = Self(rustls::StreamOwned::new(tls, tcp));
        let mut body = b"\0\x04MQTT\x04\x02\0\x3c".to_vec();
        let mut field = |text: &str| {
            body.extend_from_slice(&u16::try_from(text.len()).unwrap().to_be_bytes());
            body.extend_from_slice(text.as_bytes());
        };
        field(name);
        if let Some((user, password)) = user {
            field(user);
            field(password);
            body[7] |= 0xc0;
        }
        let mut packet = vec![0x10, u8::try_from(body.len()).unwrap()];
        packet.extend_from_slice(&body);
        client.0.write_all(&packet)?;
        let mut connack = [0; 4];
        client.0.read_exact(&mut connack)?;
        assert_eq!(connack[..2], [0x20, 2], "a CONNACK");
        Ok((client, connack[3]))
    }

    /// Whether the connection still answers a PINGREQ.
    fn alive(&mut self) -> bool {
        let mut answer = [0; 2];
        self.0.write_all(&[0xc0, 0]).is_ok()
            && self.0.read_exact(&mut answer).is_ok()
            && answer == [0xd0, 0]
    }

    /// The certificate that the broker gave it.
    fn served(&self) -> Vec<u8> {
        self.0.conn.peer_certificates().unwrap()[0].to_vec()
    }
}

/// The certificate that a new connection to `at` is given.
fn served(at: SocketAddr) -> Vec<u8> {
    let (client, returned) = Client::open(at, "looks", None, None).expect("a TLS connection");
    assert_eq!(returned, 0);
    client.served()
}

/// The first certificate of the PEM file at `path`.
fn certificate(path: &Path) -> Vec<u8> {
    let pem = std::fs::read(path).unwrap();
    let first = rustls_pemfile::certs(&mut pem.as_slice()).next();
    first.unwrap().unwrap().to_vec()
}

/// A certificate that is out of its dates is served, as Mosquitto serves it,
/// and the start says so; one within them is served without a word.
#[test]
fn a_start_warns_of_a_certificate_out_of_its_dates() {
    let files = Files::new();
    files.1.pair("good");
    files
        .1
        .dated_pair("ended", "20200101000000Z", "20200301120000Z");
    let mut body = "allow_anonymous true\n".to_owned();
    for name in ["good", "ended"] {
        body += &format!("listener 0 127.0.0.1\ncertfile @/{name}.crt\nkeyfile @/{name}.key\n");
    }
    files.configure(&body);
    let broker = Broker::start(&files, 2);
    assert_eq!(served(broker.at[0]), certificate(&files.path("good.crt")));
    assert_eq!(served(broker.at[1]), certificate(&files.path("ended.crt")));
    let warned: Vec<Value> = files
        .records("startup_warning")
        .into_iter()
        .map(|record| record["details"]["warning"].clone())
        .filter(|warning| warning.as_str().unwrap().contains(".crt"))
        .collect();
    let ended = files.path("ended.crt");
    assert_eq!(
        warned,
        [format!(
            "listener 0 (address 127.0.0.1): `certfile {}` expired on 2020-03-01: the clients that check its dates refuse it",
            ended.display()
        )]
    );
}
