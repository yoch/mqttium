//! Static authentication and topic authorization at the transport boundary.

use crate::capacities::Capacities;
use crate::codec;
use crate::settings::{CERT_BYTES, CHAIN_CERTS, ClientChain};
use mqttiumd_contract::packet::InboundPacket;
use mqttiumd_contract::pubsub::{FilterList, SubscriptionFilter};
use mqttiumd_contract::topic;
use mqttiumd_store_sqlite::StoragePolicy;
use rustls::client::danger::HandshakeSignatureValid;
use rustls::client::verify_server_cert_signed_by_trust_anchor;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, UnixTime};
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::server::{NoServerSessionStorage, ParsedCertificate, WebPkiClientVerifier};
use rustls::sign::{CertifiedKey, SingleCertAndKey};
use rustls::{
    CertificateError, DigitallySignedStruct, DistinguishedName, InconsistentKeys, RootCertStore,
    ServerConfig, SignatureScheme,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::io::{Cursor, Read};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub const HANDSHAKE_BYTES: usize = 64 * 1024;
pub const CHAIN_BYTES: usize = 32 * 1024;
/// The most that the TLS library holds to send. A record of 16 KiB at most is
/// given to it at once, when it has nothing else.
pub const TLS_BUFFER_BYTES: usize = 96 * 1024;
const PEM_BYTES: usize = 48 * 1024;
const KEY_BYTES: usize = 16 * 1024;
const FIELD_BYTES: usize = 1024;

/// What a policy file may hold: as many principals, as many certificates and
/// as many ClientIDs as the run may have sessions, 4,096 at least; four times
/// as many rules, and 1,024 bytes for each.
#[derive(Clone, Copy)]
pub(crate) struct PolicyRoom {
    identities: usize,
}

impl PolicyRoom {
    /// The room of the commands that serve no client: the most a run may ask.
    pub(crate) const MOST: Self = Self::of(Capacities::MOST_SESSIONS);

    /// The room of a run of `sessions` sessions.
    pub(crate) const fn of(sessions: u32) -> Self {
        let sessions = sessions as usize;
        Self {
            identities: if sessions > 4_096 { sessions } else { 4_096 },
        }
    }

    const fn rules(self) -> usize {
        4 * self.identities
    }

    pub(crate) const fn file_bytes(self) -> usize {
        1024 * self.identities
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TlsFiles {
    pub cert: PathBuf,
    pub key: PathBuf,
    pub client_ca: PathBuf,
    pub identities: PathBuf,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Principal(usize);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Configuration {
    version: u32,
    principals: Vec<Identity>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Identity {
    name: String,
    certificates: Vec<String>,
    client_ids: Vec<String>,
    publish: Vec<String>,
    subscribe: Vec<String>,
    #[serde(default)]
    publish_exact: Vec<String>,
    #[serde(default)]
    subscribe_exact: Vec<String>,
}

pub struct Policy {
    by_cert: Arc<BTreeMap<[u8; 32], Principal>>,
    storage: StoragePolicy,
    rules: Vec<Identity>,
}

pub struct Security {
    pub tls: Arc<ServerConfig>,
    pub policy: Arc<Policy>,
    pub(crate) pair: Pair,
    pub(crate) authority: Arc<Authority>,
}

/// What a listener with client certificates reads at the start only: who may
/// enter by one.
pub(crate) struct Authority {
    roots: Arc<RootCertStore>,
    /// `cafile` and `mqttiumd_identities`: the directive, the file, the bound
    /// of its size and the digest of its contents at the start.
    files: [(&'static str, PathBuf, usize, [u8; 32]); 2],
}

impl Authority {
    /// The directives whose file no longer holds what the start read.
    pub(crate) fn changed(&self) -> Vec<&'static str> {
        self.files
            .iter()
            .filter(|(_, path, bound, contents)| {
                bounded_file(path, *bound).map(|bytes| digest(&bytes)) != Ok(*contents)
            })
            .map(|(directive, ..)| *directive)
            .collect()
    }
}

/// Why the TLS of a listener cannot be loaded: the directive that names the
/// file at fault, and the cause.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TlsRefusal {
    pub(crate) directive: &'static str,
    pub(crate) cause: &'static str,
}

impl TlsRefusal {
    /// A refusal for `directive`, whose cause comes last.
    fn of(directive: &'static str) -> impl Fn(&'static str) -> Self + Copy {
        move |cause| Self { directive, cause }
    }

    /// The file it names among those of `transport`.
    pub(crate) fn file(self, transport: &ListenerTransport) -> &Path {
        let (cert, key) = transport.pair().unwrap_or((Path::new(""), Path::new("")));
        match (self.directive, transport) {
            ("cafile", ListenerTransport::Pinned(files)) => &files.client_ca,
            ("mqttiumd_identities", ListenerTransport::Pinned(files)) => &files.identities,
            ("keyfile", _) => key,
            _ => cert,
        }
    }
}

/// A listener's certificate chain and private key, read from its files: the
/// key is that of the certificate.
#[derive(Clone)]
pub(crate) struct Pair {
    certified: Arc<CertifiedKey>,
    /// The digest of the contents of the two files.
    pub(crate) contents: [u8; 32],
}

/// Where the dates of a certificate put an instant, with the seconds since
/// 1970 of the date that it is past or before.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Dates {
    Current,
    Ended(u64),
    Early(u64),
}

impl Pair {
    pub(crate) fn read(cert: &Path, key: &Path) -> Result<Self, TlsRefusal> {
        let (of_cert, of_key) = (TlsRefusal::of("certfile"), TlsRefusal::of("keyfile"));
        let cert = bounded_file(cert, PEM_BYTES).map_err(of_cert)?;
        // Wiped once dropped: the decoded key is the TLS provider's, and neither
        // form of it is ever journalled.
        let key = bounded_file(key, KEY_BYTES)
            .map(zeroize::Zeroizing::new)
            .map_err(of_key)?;
        let contents = digest(&[digest(&cert), digest(&key)].concat());
        let chain = certificates(&cert).map_err(of_cert)?;
        ParsedCertificate::try_from(&chain[0])
            .map_err(|_| of_cert("invalid_server_certificate"))?;
        let key =
            rustls::crypto::ring::sign::any_supported_type(&private_key(&key).map_err(of_key)?)
                .map_err(|_| of_key("invalid_private_key"))?;
        let pair = CertifiedKey::new(chain, key);
        match pair.keys_match() {
            Ok(()) | Err(rustls::Error::InconsistentKeys(InconsistentKeys::Unknown)) => {
                let certified = Arc::new(pair);
                Ok(Self {
                    certified,
                    contents,
                })
            }
            Err(_) => Err(of_key("server_certificate_key_mismatch")),
        }
    }

    /// The pair as every connection of a configuration is given it.
    fn resolver(&self) -> Arc<SingleCertAndKey> {
        Arc::new(SingleCertAndKey::from(self.certified.clone()))
    }

    /// `config` with this pair in the place of its own, and nothing else
    /// changed.
    pub(crate) fn within(&self, config: &ServerConfig) -> Arc<ServerConfig> {
        let mut config = config.clone();
        config.cert_resolver = self.resolver();
        Arc::new(config)
    }

    /// The SHA-256 of the certificate, as `mqttiumd_identities` writes one.
    pub(crate) fn fingerprint(&self) -> [u8; 32] {
        fingerprint(&self.certified.cert[0])
    }

    /// The certificate's last instant, in seconds since 1970.
    pub(crate) fn valid_until(&self) -> Option<u64> {
        // After any date that a certificate can hold.
        let end = UnixTime::since_unix_epoch(Duration::from_secs(1 << 40));
        match self.dates(end) {
            Dates::Ended(last) => Some(last),
            _ => None,
        }
    }

    /// Checks the chain at `now`, dates included, as a client that trusts
    /// `roots` does.
    fn verified(&self, roots: &RootCertStore, now: UnixTime) -> Result<(), rustls::Error> {
        let (leaf, rest) = self
            .certified
            .cert
            .split_first()
            .expect("a chain has a leaf");
        verify_server_cert_signed_by_trust_anchor(
            &ParsedCertificate::try_from(leaf)?,
            roots,
            rest,
            now,
            rustls::crypto::ring::default_provider()
                .signature_verification_algorithms
                .all,
        )
    }

    /// Where the dates of the certificate put `now`. They are checked before
    /// the chain is followed: no authority is needed.
    pub(crate) fn dates(&self, now: UnixTime) -> Dates {
        match self.verified(&RootCertStore::empty(), now) {
            Err(rustls::Error::InvalidCertificate(CertificateError::ExpiredContext {
                not_after,
                ..
            })) => Dates::Ended(not_after.as_secs()),
            Err(rustls::Error::InvalidCertificate(CertificateError::NotValidYetContext {
                not_before,
                ..
            })) => Dates::Early(not_before.as_secs()),
            _ => Dates::Current,
        }
    }
}

/// The certificate and key that a listener serves, and where a reload reads
/// them again.
#[derive(Clone)]
pub(crate) struct Served {
    pub(crate) pair: Pair,
    pub(crate) cert: PathBuf,
    pub(crate) key: PathBuf,
    /// The listener's port, as configured.
    pub(crate) port: u16,
    /// The configuration file names the two files; otherwise the command
    /// line does, and the file never changes them.
    pub(crate) by_file: bool,
    pub(crate) authority: Option<Arc<Authority>>,
}

impl Served {
    /// The files that `transport`, read again, names from now on.
    pub(crate) fn follow(&mut self, transport: &ListenerTransport) {
        if let (true, Some((cert, key))) = (self.by_file, transport.pair()) {
            self.cert = cert.to_owned();
            self.key = key.to_owned();
        }
    }

    /// Reads the pair again, under the rules of the start but for the dates of
    /// the certificate, which are left to the caller: the chain is checked at
    /// the nearest instant within them.
    pub(crate) fn read(&self, now: UnixTime) -> Result<Pair, TlsRefusal> {
        let pair = Pair::read(&self.cert, &self.key)?;
        if let Some(authority) = &self.authority {
            let at = match pair.dates(now) {
                Dates::Current => now,
                Dates::Ended(date) | Dates::Early(date) => {
                    UnixTime::since_unix_epoch(Duration::from_secs(date))
                }
            };
            pair.verified(&authority.roots, at)
                .map_err(|_| TlsRefusal::of("certfile")("server_certificate_chain_or_time"))?;
        }
        Ok(pair)
    }
}

/// The TLS of a listener, loaded from its files.
pub(crate) struct ListenerTls {
    pub(crate) config: Arc<ServerConfig>,
    /// The lowest TLS version a handshake may conclude with.
    pub(crate) min_version: rustls::ProtocolVersion,
    pub(crate) pair: Pair,
    /// Who its clients are, where it takes them by their certificates.
    pub(crate) security: Option<Security>,
}

impl ListenerTls {
    /// The TLS of a listener of `transport`, none on plain TCP: what a start
    /// serves with, and what a check of the configuration tries.
    pub(crate) fn load(
        transport: &ListenerTransport,
        client_chain: ClientChain,
        room: PolicyRoom,
    ) -> Result<Option<Self>, TlsRefusal> {
        Ok(Some(match transport {
            ListenerTransport::Plain => return Ok(None),
            ListenerTransport::ServerOnly { cert, key, floor } => {
                let pair = Pair::read(cert, key)?;
                let tls12 = *floor == TlsFloor::Tls12;
                Self {
                    config: server_only(&pair, tls12).map_err(TlsRefusal::of("tls_version"))?,
                    min_version: if tls12 {
                        rustls::ProtocolVersion::TLSv1_2
                    } else {
                        rustls::ProtocolVersion::TLSv1_3
                    },
                    pair,
                    security: None,
                }
            }
            ListenerTransport::Pinned(files) => {
                let security = Security::load_with(files, client_chain, room)?;
                Self {
                    config: security.tls.clone(),
                    min_version: rustls::ProtocolVersion::TLSv1_3,
                    pair: security.pair.clone(),
                    security: Some(security),
                }
            }
        }))
    }

    /// What to say of the certificate of `listener` while it is out of its
    /// dates: a client that checks them refuses it.
    pub(crate) fn warning(&self, listener: &ParsedListener) -> Option<String> {
        let (is, date) = match self.pair.dates(certificate_time()?) {
            Dates::Current => return None,
            Dates::Ended(date) => ("expired on", date),
            Dates::Early(date) => ("is not valid before", date),
        };
        let (cert, _) = listener.transport.pair()?;
        Some(format!(
            "listener {} ({}): `certfile {}` {is} {}: the clients that check its dates refuse it",
            listener.port,
            listener.bind.describe(),
            cert.display(),
            crate::events::day(date),
        ))
    }
}

/// Loads the TLS of `listeners` as their start does under `settings`, and
/// keeps nothing of it: what the start would refuse, and what it would warn
/// of.
#[must_use]
pub fn try_listeners(
    listeners: &[ParsedListener],
    settings: &crate::settings::Settings,
) -> (Vec<String>, Vec<String>) {
    let capacities = crate::capacities::Written {
        by_memory: crate::stored_memory::sessions_by_memory(),
        ..settings.capacities
    };
    let room = PolicyRoom::of(capacities.capacities().sessions);
    let (mut refusals, mut warnings) = (Vec::new(), Vec::new());
    for listener in listeners {
        match ListenerTls::load(&listener.transport, settings.client_chain, room) {
            Ok(tls) => warnings.extend(tls.and_then(|tls| tls.warning(listener))),
            Err(refusal) => refusals.push(format!(
                "listener {} ({}): the start refuses `{} {}`: {}",
                listener.port,
                listener.bind.describe(),
                refusal.directive,
                refusal.file(&listener.transport).display(),
                refusal.cause
            )),
        }
    }
    (refusals, warnings)
}

/// The listener a transport came through, an index into the listeners the
/// coordinator holds. One listener today: `ListenerId(0)`.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ListenerId(pub u16);

impl ListenerId {
    #[must_use]
    pub const fn index(self) -> usize {
        self.0 as usize
    }
}

/// One listener of a configuration.
#[derive(Clone)]
pub struct ParsedListener {
    pub port: u16,
    pub bind: BindTo,
    pub transport: ListenerTransport,
    /// The security settings in force on this listener: its own with
    /// `per_listener_settings true`, the broker's otherwise, defaults
    /// applied (every field is `Some`).
    pub security: SecurityScope,
    /// `accept_protocol_versions` of this listener.
    pub versions: codec::Versions,
    /// `max_connections` of this listener; `None`: the broker's bound only.
    pub max_connections: Option<usize>,
    /// What it asks of its clients, which speak MQTT over WebSocket
    /// (`protocol websockets`); `None` for MQTT alone.
    pub websocket: Option<WebSocket>,
    /// `max_topic_alias` of this listener; `None`: the default, or fewer
    /// (`topic_aliases::maxima`).
    pub max_topic_alias: Option<u16>,
}

/// What a listener asks of the HTTP request that opens a connection of MQTT
/// over WebSocket.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WebSocket {
    /// The most bytes it may have.
    pub request_bytes: usize,
    /// The origins it may come from; without any, all may.
    pub origins: Vec<String>,
}

/// `socket_domain`: the one family of addresses a listener binds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Family {
    Ipv4,
    Ipv6,
}

impl Family {
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Ipv4 => "IPv4",
            Self::Ipv6 => "IPv6",
        }
    }

    /// Whether `address` is of this family.
    #[must_use]
    pub const fn has(self, address: IpAddr) -> bool {
        address.is_ipv6() == matches!(self, Self::Ipv6)
    }
}

/// Where a listener binds.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BindTo {
    /// No address: every interface, IPv4 and IPv6, as Mosquitto binds
    /// them (two sockets).
    Every,
    /// A literal address.
    Address(IpAddr),
    /// A host name, resolved at start-up: every address it resolves to, or
    /// those of one family (`socket_domain`).
    Host(String, Option<Family>),
    /// Mosquitto's local-only mode (no listener configured): the loopback
    /// addresses 127.0.0.1 and ::1.
    Loopback,
}

impl BindTo {
    /// The bind as the reports name it.
    #[must_use]
    pub fn describe(&self) -> String {
        match self {
            Self::Every => "every interface (IPv4 and IPv6)".to_owned(),
            Self::Address(ip) => format!("address {ip}"),
            Self::Host(host, None) => {
                format!("every address of `{host}` (resolved at start-up)")
            }
            Self::Host(host, Some(family)) => format!(
                "every {} address of `{host}` (resolved at start-up)",
                family.name()
            ),
            Self::Loopback => "the loopback addresses 127.0.0.1 and ::1".to_owned(),
        }
    }

    /// The addresses of one family among these, for a listener that a line
    /// names.
    pub(crate) fn only(self, family: Family) -> Result<Self, String> {
        match (self, family) {
            (Self::Every, Family::Ipv4) => Ok(Self::Address(Ipv4Addr::UNSPECIFIED.into())),
            (Self::Every, Family::Ipv6) => Ok(Self::Address(Ipv6Addr::UNSPECIFIED.into())),
            (Self::Host(host, _), _) => Ok(Self::Host(host, Some(family))),
            (Self::Address(ip), _) if !family.has(ip) => Err(format!(
                "`socket_domain` asks for {} and its address is {ip}",
                family.name()
            )),
            (own, _) => Ok(own),
        }
    }
}

/// The lowest TLS version a listener accepts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TlsFloor {
    Tls12,
    Tls13,
}

impl TlsFloor {
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Tls12 => "TLS 1.2",
            Self::Tls13 => "TLS 1.3",
        }
    }
}

/// The transport of a listener.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ListenerTransport {
    /// Plain TCP.
    Plain,
    /// TLS without client certificate: TLS 1.3, and TLS 1.2 when the floor
    /// allows it.
    ServerOnly {
        cert: PathBuf,
        key: PathBuf,
        floor: TlsFloor,
    },
    /// TLS 1.3 with pinned client certificates (records 0035, 0036).
    Pinned(TlsFiles),
}

impl ListenerTransport {
    /// The files of the server's certificate and key.
    pub(crate) fn pair(&self) -> Option<(&Path, &Path)> {
        match self {
            Self::Plain => None,
            Self::ServerOnly { cert, key, .. } => Some((cert, key)),
            Self::Pinned(files) => Some((&files.cert, &files.key)),
        }
    }
}

/// The prefix of an assigned ClientID when `auto_id_prefix` is not given.
pub const DEFAULT_AUTO_ID_PREFIX: &str = "auto-";

/// The security settings of one scope: the whole broker
/// (`per_listener_settings false`, the default) or one listener
/// (`per_listener_settings true`), as Mosquitto scopes them. `None` is a
/// setting the file does not give; its default is applied where it is
/// used. Each directive family fills only its own fields.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct SecurityScope {
    /// `allow_anonymous`.
    pub allow_anonymous: Option<bool>,
    /// `password_file`.
    pub password_file: Option<PathBuf>,
    /// `acl_file`.
    pub acl_file: Option<PathBuf>,
    /// `allow_zero_length_clientid` (default true).
    pub allow_zero_length_clientid: Option<bool>,
    /// `auto_id_prefix` (default `auto-`).
    pub auto_id_prefix: Option<String>,
}

/// How a listener authenticates its clients. Pinned client certificates
/// and password credentials are never combined in one configuration.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SecurityMode {
    /// No credential is checked: every client is the anonymous principal.
    Open,
    /// User names and passwords are checked against a password file.
    Credential,
    /// TLS with pinned client certificates and their topic policy (records
    /// 0035, 0036). A configuration has at most one such listener, and its
    /// `Security` is the coordinator's.
    PinnedMtls,
}

impl SecurityMode {
    /// The mode of today's single listener.
    #[must_use]
    pub const fn of(security: Option<&Security>) -> Self {
        match security {
            Some(_) => Self::PinnedMtls,
            None => Self::Open,
        }
    }

    #[must_use]
    pub const fn is_pinned(self) -> bool {
        matches!(self, Self::PinnedMtls)
    }
}

/// Who a connection is, once its CONNECT is authenticated: a user name, or
/// the one principal shared by every anonymous client.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum PeerAuth {
    #[default]
    Anonymous,
    User(mqttiumd_contract::packet::SharedBytes),
}

impl PeerAuth {
    /// The principal as the access policy and the session owner name it:
    /// None for the anonymous principal.
    #[must_use]
    pub fn principal(&self) -> Option<&[u8]> {
        match self {
            Self::Anonymous => None,
            Self::User(name) => Some(name.as_slice()),
        }
    }
}

pub(crate) fn bounded_file(path: &Path, maximum: usize) -> Result<Vec<u8>, &'static str> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(nix::libc::O_NONBLOCK)
        .open(path)
        .map_err(|_| "security_file_unavailable")?;
    let metadata = file.metadata().map_err(|_| "security_file_unavailable")?;
    if !metadata.is_file() {
        return Err("security_file_unavailable");
    }
    if metadata.len() > maximum as u64 {
        return Err("security_file_budget");
    }
    let mut bytes = Vec::new();
    file.take(maximum as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| "security_file_unavailable")?;
    if bytes.len() > maximum {
        return Err("security_file_budget");
    }
    Ok(bytes)
}

fn digest(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

fn fingerprint(cert: &CertificateDer<'_>) -> [u8; 32] {
    digest(cert.as_ref())
}

pub(crate) fn parse_fingerprint(value: &str) -> Result<[u8; 32], &'static str> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err("invalid_certificate_fingerprint");
    }
    let mut bytes = [0; 32];
    for (pair, byte) in value.as_bytes().chunks_exact(2).zip(&mut bytes) {
        let hex = std::str::from_utf8(pair).map_err(|_| "invalid_certificate_fingerprint")?;
        *byte = u8::from_str_radix(hex, 16).map_err(|_| "invalid_certificate_fingerprint")?;
    }
    Ok(bytes)
}

fn mqtt_text(value: &str) -> bool {
    !value.is_empty() && value.len() <= FIELD_BYTES && codec::utf8(value.as_bytes()).is_ok()
}

fn literal_prefix(value: &str) -> bool {
    mqtt_text(value) && codec::topic(value.as_bytes()).is_ok() && !value.starts_with("$share/")
}

// A grant includes the root topic and descendants. For a validated filter,
// the same test requires that every level in the granted prefix is literal.
fn within(candidate: &[u8], prefix: &str) -> bool {
    candidate
        .strip_prefix(prefix.as_bytes())
        .is_some_and(|rest| rest.is_empty() || rest.first() == Some(&b'/'))
}

#[derive(Serialize)]
pub(crate) struct PolicyChange<'a> {
    kind: &'static str,
    principal: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    value: Option<&'a str>,
}

#[derive(Default, Serialize)]
pub(crate) struct PolicyChanges<'a> {
    pub additions: Vec<PolicyChange<'a>>,
    pub refusals: Vec<PolicyChange<'a>>,
}

impl<'a> PolicyChanges<'a> {
    fn grants(&mut self, previous: &'a Identity, next: &'a Identity) {
        for (old, new, exact_old, exact_new, removed, added, exact_added) in [
            (
                &previous.publish,
                &next.publish,
                &previous.publish_exact,
                &next.publish_exact,
                "publish_grant_reduced",
                "publish_prefix_added",
                "publish_exact_added",
            ),
            (
                &previous.subscribe,
                &next.subscribe,
                &previous.subscribe_exact,
                &next.subscribe_exact,
                "subscribe_grant_reduced",
                "subscribe_prefix_added",
                "subscribe_exact_added",
            ),
        ] {
            for prefix in old {
                if !new
                    .iter()
                    .any(|candidate| within(prefix.as_bytes(), candidate))
                {
                    self.refusals.push(PolicyChange {
                        kind: removed,
                        principal: &previous.name,
                        value: Some(prefix),
                    });
                }
            }
            for topic in exact_old {
                if exact_new.binary_search(topic).is_err()
                    && !new.iter().any(|prefix| within(topic.as_bytes(), prefix))
                {
                    self.refusals.push(PolicyChange {
                        kind: removed,
                        principal: &previous.name,
                        value: Some(topic),
                    });
                }
            }
            for topic in exact_new {
                if exact_old.binary_search(topic).is_err() {
                    self.additions.push(PolicyChange {
                        kind: exact_added,
                        principal: &next.name,
                        value: Some(topic),
                    });
                }
            }
            for prefix in new {
                if old.binary_search(prefix).is_err() {
                    self.additions.push(PolicyChange {
                        kind: added,
                        principal: &next.name,
                        value: Some(prefix),
                    });
                }
            }
        }
    }
}

impl Policy {
    pub(crate) fn read(path: &Path, room: PolicyRoom) -> Result<Self, &'static str> {
        Self::parse(&Self::file(path, room)?, room)
    }

    fn file(path: &Path, room: PolicyRoom) -> Result<Vec<u8>, &'static str> {
        bounded_file(path, room.file_bytes()).map_err(|cause| match cause {
            "security_file_budget" => "policy_capacity_exceeded",
            other => other,
        })
    }

    fn parse(bytes: &[u8], room: PolicyRoom) -> Result<Self, &'static str> {
        let mut config: Configuration =
            serde_json::from_slice(bytes).map_err(|_| "invalid_identities_json")?;
        if config.principals.len() > room.identities {
            return Err("policy_capacity_exceeded");
        }
        if config.version != 1 || config.principals.is_empty() {
            return Err("invalid_identity_count_or_version");
        }
        config
            .principals
            .sort_unstable_by(|a, b| a.name.cmp(&b.name));
        let mut pins = BTreeMap::new();
        let mut owners = BTreeMap::new();
        let mut hash = Sha256::new();
        let has_exact = config
            .principals
            .iter()
            .any(|p| !p.publish_exact.is_empty() || !p.subscribe_exact.is_empty());
        if has_exact {
            hash.update(b"mqttiumd/static-topic-policy/v2\0");
        } else {
            hash.update(b"mqttiumd/static-segment-prefix-policy/v1\0");
        }
        let mut rules = 0;
        let mut previous: Option<&str> = None;
        for (index, identity) in config.principals.iter_mut().enumerate() {
            if identity.name.is_empty()
                || identity.name.len() > 64
                || !identity
                    .name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
                || previous == Some(identity.name.as_str())
                || identity.certificates.is_empty()
                || identity.client_ids.is_empty()
            {
                return Err("invalid_principal");
            }
            previous = Some(&identity.name);
            for pin in &identity.certificates {
                if pins.len() == room.identities {
                    return Err("policy_capacity_exceeded");
                }
                if pins
                    .insert(parse_fingerprint(pin)?, Principal(index))
                    .is_some()
                {
                    return Err("certificate_allowlist_conflict_or_budget");
                }
            }
            for client in &identity.client_ids {
                if owners.len() == room.identities {
                    return Err("policy_capacity_exceeded");
                }
                if !mqtt_text(client)
                    || owners
                        .insert(client.as_bytes().to_vec(), identity.name.clone())
                        .is_some()
                {
                    return Err("client_id_conflict_or_budget");
                }
            }
            // This canonical fingerprint includes every authorization input.
            // Certificate leaf pins are intentionally excluded for rotation.
            hash.update((identity.name.len() as u32).to_be_bytes());
            hash.update(&identity.name);
            for field in [
                &mut identity.client_ids,
                &mut identity.publish,
                &mut identity.subscribe,
            ]
            .into_iter()
            .chain(
                [&mut identity.publish_exact, &mut identity.subscribe_exact]
                    .into_iter()
                    .filter(|_| has_exact),
            ) {
                field.sort_unstable();
                if field.windows(2).any(|pair| pair[0] == pair[1]) {
                    return Err("duplicate_policy_rule");
                }
                hash.update((field.len() as u32).to_be_bytes());
                for value in field.iter() {
                    hash.update((value.len() as u32).to_be_bytes());
                    hash.update(value);
                }
            }
            rules += identity.publish.len()
                + identity.subscribe.len()
                + identity.publish_exact.len()
                + identity.subscribe_exact.len();
            if rules > room.rules() {
                return Err("policy_capacity_exceeded");
            }
            if !identity
                .publish
                .iter()
                .chain(&identity.subscribe)
                .chain(&identity.publish_exact)
                .chain(&identity.subscribe_exact)
                .all(|p| literal_prefix(p))
            {
                return Err("invalid_topic_prefix_or_rule_budget");
            }
        }
        Ok(Self {
            by_cert: Arc::new(pins),
            storage: StoragePolicy {
                fingerprint: hash.finalize().into(),
                owners,
            },
            rules: config.principals,
        })
    }

    pub fn storage(&self) -> &StoragePolicy {
        &self.storage
    }

    /// The previous pins are operator-supplied. Storage authenticates only
    /// the authorization hash; this digest binds the plan to the stated pins.
    pub(crate) fn credential_fingerprint(&self) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(b"mqttiumd/configured-certificate-pins/v1\0");
        for (pin, principal) in self.by_cert.iter() {
            let name = &self.rules[principal.0].name;
            hash.update(pin);
            hash.update([name.len() as u8]);
            hash.update(name);
        }
        hash.finalize().into()
    }

    pub(crate) fn changes<'a>(&'a self, new: &'a Self) -> PolicyChanges<'a> {
        let mut changes = PolicyChanges::default();
        for previous in &self.rules {
            match new
                .rules
                .binary_search_by(|next| next.name.cmp(&previous.name))
            {
                Ok(index) => changes.grants(previous, &new.rules[index]),
                Err(_) => changes.refusals.push(PolicyChange {
                    kind: "principal_removed",
                    principal: &previous.name,
                    value: None,
                }),
            }
            for client in &previous.client_ids {
                let kind = match new.storage.owners.get(client.as_bytes()) {
                    None => "client_id_removed",
                    Some(name) if name != &previous.name => "client_id_owner_changed",
                    _ => continue,
                };
                changes.refusals.push(PolicyChange {
                    kind,
                    principal: &previous.name,
                    value: Some(client),
                });
            }
        }
        for next in &new.rules {
            if self
                .rules
                .binary_search_by(|previous| previous.name.cmp(&next.name))
                .is_err()
            {
                changes.additions.push(PolicyChange {
                    kind: "principal_added",
                    principal: &next.name,
                    value: None,
                });
                for (kind, prefixes) in [
                    ("publish_prefix_added", &next.publish),
                    ("subscribe_prefix_added", &next.subscribe),
                    ("publish_exact_added", &next.publish_exact),
                    ("subscribe_exact_added", &next.subscribe_exact),
                ] {
                    changes
                        .additions
                        .extend(prefixes.iter().map(|prefix| PolicyChange {
                            kind,
                            principal: &next.name,
                            value: Some(prefix),
                        }));
                }
            }
            for client in &next.client_ids {
                if !self.storage.owners.contains_key(client.as_bytes()) {
                    changes.additions.push(PolicyChange {
                        kind: "client_id_added",
                        principal: &next.name,
                        value: Some(client),
                    });
                }
            }
        }
        for (pin, before) in self.by_cert.iter() {
            let owner = &self.rules[before.0].name;
            if let Some(after) = new.by_cert.get(pin)
                && new.rules[after.0].name != *owner
            {
                changes.refusals.push(PolicyChange {
                    kind: "certificate_pin_owner_changed",
                    principal: owner,
                    value: None,
                });
            }
        }
        changes
    }

    pub fn certificate(&self, leaf: &CertificateDer<'_>) -> Option<Principal> {
        self.by_cert.get(&fingerprint(leaf)).copied()
    }

    pub fn allows_client(&self, principal: Principal, id: &[u8]) -> bool {
        self.storage
            .owners
            .get(id)
            .is_some_and(|owner| owner == &self.rules[principal.0].name)
    }

    pub fn allows_publish(&self, principal: Principal, topic: &[u8]) -> bool {
        let rules = &self.rules[principal.0];
        rules.publish.iter().any(|prefix| within(topic, prefix))
            || rules
                .publish_exact
                .binary_search_by(|rule| rule.as_bytes().cmp(topic))
                .is_ok()
    }

    /// Whether the client may subscribe to `filter`, that of a shared subscription
    /// as an ordinary one to the same topics.
    pub fn allows_filter(&self, principal: Principal, filter: &[u8]) -> bool {
        let filter = topic::matched(filter);
        let rules = &self.rules[principal.0];
        rules.subscribe.iter().any(|prefix| within(filter, prefix))
            || rules
                .subscribe_exact
                .binary_search_by(|rule| rule.as_bytes().cmp(filter))
                .is_ok()
    }

    /// Which `filters` of a SUBSCRIBE the client may not use, a bit for each.
    pub fn denied_filters(
        &self,
        principal: Principal,
        filters: &FilterList<SubscriptionFilter>,
    ) -> u8 {
        (0..)
            .zip(filters.as_slice())
            .fold(0, |denied, (index, item)| {
                denied | (u8::from(!self.allows_filter(principal, item.filter.as_slice())) << index)
            })
    }

    pub fn allows_packet(&self, principal: Principal, packet: &InboundPacket) -> bool {
        match packet {
            InboundPacket::Publish { topic, .. } => {
                self.allows_publish(principal, topic.as_slice())
            }
            InboundPacket::Subscribe { filters, .. } => filters
                .as_slice()
                .iter()
                .all(|item| self.allows_filter(principal, item.filter.as_slice())),
            InboundPacket::Unsubscribe { filters, .. } => filters
                .as_slice()
                .iter()
                .all(|filter| self.allows_filter(principal, filter.as_slice())),
            _ => true,
        }
    }
}

/// Whether the chain of `leaf` and `rest` is within the bounds of `chain`.
fn admits(chain: ClientChain, leaf: &CertificateDer<'_>, rest: &[CertificateDer<'_>]) -> bool {
    rest.len() < chain.certificates
        && !leaf.is_empty()
        && leaf.len() <= chain.certificate_bytes
        && rest
            .iter()
            .all(|cert| !cert.is_empty() && cert.len() <= chain.certificate_bytes)
        && leaf.len() + rest.iter().map(|cert| cert.len()).sum::<usize>() <= CHAIN_BYTES
}

fn chain_bounded(chain: &[CertificateDer<'_>]) -> bool {
    !chain.is_empty()
        && chain.len() <= CHAIN_CERTS
        && chain
            .iter()
            .all(|cert| !cert.is_empty() && cert.len() <= CERT_BYTES)
        && chain.iter().map(|cert| cert.len()).sum::<usize>() <= CHAIN_BYTES
}

fn certificates(bytes: &[u8]) -> Result<Vec<CertificateDer<'static>>, &'static str> {
    let entries = rustls_pemfile::read_all(&mut Cursor::new(bytes))
        .map(|entry| match entry {
            Ok(rustls_pemfile::Item::X509Certificate(cert)) => Ok(cert),
            _ => Err("invalid_certificate_file"),
        })
        .take(CHAIN_CERTS + 1)
        .collect::<Result<Vec<_>, _>>()?;
    if !chain_bounded(&entries) {
        return Err("certificate_chain_budget");
    }
    Ok(entries)
}

fn private_key(bytes: &[u8]) -> Result<PrivateKeyDer<'static>, &'static str> {
    let mut input = Cursor::new(bytes);
    let key = match rustls_pemfile::read_one(&mut input).map_err(|_| "invalid_private_key")? {
        Some(rustls_pemfile::Item::Pkcs8Key(key)) => PrivateKeyDer::Pkcs8(key),
        Some(rustls_pemfile::Item::Pkcs1Key(key)) => PrivateKeyDer::Pkcs1(key),
        Some(rustls_pemfile::Item::Sec1Key(key)) => PrivateKeyDer::Sec1(key),
        _ => return Err("invalid_private_key"),
    };
    if rustls_pemfile::read_one(&mut input)
        .map_err(|_| "invalid_private_key")?
        .is_some()
    {
        return Err("invalid_private_key");
    }
    Ok(key)
}

#[derive(Debug)]
struct AllowedClients {
    standard: Arc<dyn ClientCertVerifier>,
    pins: Arc<BTreeMap<[u8; 32], Principal>>,
    chain: ClientChain,
}

impl ClientCertVerifier for AllowedClients {
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        self.standard.root_hint_subjects()
    }

    fn verify_client_cert(
        &self,
        leaf: &CertificateDer<'_>,
        rest: &[CertificateDer<'_>],
        now: UnixTime,
    ) -> Result<ClientCertVerified, rustls::Error> {
        if !admits(self.chain, leaf, rest) {
            return Err(rustls::Error::InvalidCertificate(
                CertificateError::BadEncoding,
            ));
        }
        let verified = self.standard.verify_client_cert(leaf, rest, now)?;
        if !self.pins.contains_key(&fingerprint(leaf)) {
            return Err(rustls::Error::InvalidCertificate(
                CertificateError::ApplicationVerificationFailure,
            ));
        }
        Ok(verified)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        sig: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.standard.verify_tls12_signature(message, cert, sig)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        sig: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.standard.verify_tls13_signature(message, cert, sig)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.standard.supported_verify_schemes()
    }
}

impl Security {
    /// The listener's configuration and policy from `files`, under the default
    /// client chain bounds and for the most identities a run may ask.
    pub fn load(files: &TlsFiles) -> Result<Self, &'static str> {
        Self::load_with(files, ClientChain::DEFAULT, PolicyRoom::MOST)
            .map_err(|refusal| refusal.cause)
    }

    /// The listener's TLS configuration and policy from `files`, a client's
    /// chain bounded by `chain`, the policy by `room`.
    pub(crate) fn load_with(
        files: &TlsFiles,
        client_chain: ClientChain,
        room: PolicyRoom,
    ) -> Result<Self, TlsRefusal> {
        let of_authority = TlsRefusal::of("cafile");
        let of_identities = TlsRefusal::of("mqttiumd_identities");
        let identities = Policy::file(&files.identities, room).map_err(of_identities)?;
        let policy = Policy::parse(&identities, room)
            .map(Arc::new)
            .map_err(of_identities)?;
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let mut roots = RootCertStore::empty();
        let trusted = bounded_file(&files.client_ca, PEM_BYTES).map_err(of_authority)?;
        for cert in certificates(&trusted).map_err(of_authority)? {
            roots
                .add(cert)
                .map_err(|_| of_authority("invalid_trust_anchor"))?;
        }
        let pair = Pair::read(&files.cert, &files.key)?;
        certificate_time()
            .ok_or("certificate_clock_unavailable")
            .and_then(|now| {
                pair.verified(&roots, now)
                    .map_err(|_| "server_certificate_chain_or_time")
            })
            .map_err(TlsRefusal::of("certfile"))?;
        let roots = Arc::new(roots);
        let standard = WebPkiClientVerifier::builder_with_provider(roots.clone(), provider.clone())
            .build()
            .map_err(|_| of_authority("invalid_client_ca"))?;
        let verifier = Arc::new(AllowedClients {
            standard,
            pins: policy.by_cert.clone(),
            chain: client_chain,
        });
        let mut config = ServerConfig::builder_with_details(provider, Arc::new(CertificateClock))
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(|_| TlsRefusal::of("tls_version")("tls_configuration"))?
            .with_client_cert_verifier(verifier)
            .with_cert_resolver(pair.resolver());
        config.session_storage = Arc::new(NoServerSessionStorage {});
        config.send_tls13_tickets = 0;
        config.max_early_data_size = 0;
        config.send_half_rtt_data = false;
        Ok(Self {
            tls: Arc::new(config),
            policy,
            pair,
            authority: Arc::new(Authority {
                roots,
                files: [
                    (
                        "cafile",
                        files.client_ca.clone(),
                        PEM_BYTES,
                        digest(&trusted),
                    ),
                    (
                        "mqttiumd_identities",
                        files.identities.clone(),
                        room.file_bytes(),
                        digest(&identities),
                    ),
                ],
            }),
        })
    }
}

/// The TLS configuration of a listener without client certificate: the
/// server is authenticated by its certificate, clients authenticate in
/// MQTT. TLS 1.3, and TLS 1.2 when `tls12` (the floor `tls_version
/// tlsv1.2`, or no `tls_version`). The TLS 1.2 suites of the provider are
/// all ECDHE with an AEAD cipher (AES-GCM, ChaCha20-Poly1305): no CBC and
/// no static key exchange. No session is resumed: no server-side session
/// storage, no ticket, no early data.
fn server_only(pair: &Pair, tls12: bool) -> Result<Arc<ServerConfig>, &'static str> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let versions: &[&'static rustls::SupportedProtocolVersion] = if tls12 {
        &[&rustls::version::TLS13, &rustls::version::TLS12]
    } else {
        &[&rustls::version::TLS13]
    };
    let mut config = ServerConfig::builder_with_details(provider, Arc::new(CertificateClock))
        .with_protocol_versions(versions)
        .map_err(|_| "tls_configuration")?
        .with_no_client_auth()
        .with_cert_resolver(pair.resolver());
    config.session_storage = Arc::new(NoServerSessionStorage {});
    config.send_tls13_tickets = 0;
    config.max_early_data_size = 0;
    config.send_half_rtt_data = false;
    Ok(Arc::new(config))
}

pub(crate) fn certificate_time() -> Option<UnixTime> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .map(UnixTime::since_unix_epoch)
}

#[derive(Debug)]
struct CertificateClock;
impl rustls::time_provider::TimeProvider for CertificateClock {
    fn current_time(&self) -> Option<UnixTime> {
        certificate_time()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn configuration() -> serde_json::Value {
        json!({"version":1,"principals":[{
            "name":"reader","certificates":["ab".repeat(32)],"client_ids":["scope-reader"],
            "publish":[],"subscribe":["atelier/capteur-1","$SYS/node","café/"]
        }]})
    }

    /// A verifier that accepts every chain: what remains is the bound.
    #[derive(Debug)]
    struct AcceptAll;

    impl ClientCertVerifier for AcceptAll {
        fn root_hint_subjects(&self) -> &[DistinguishedName] {
            &[]
        }

        fn verify_client_cert(
            &self,
            _: &CertificateDer<'_>,
            _: &[CertificateDer<'_>],
            _: UnixTime,
        ) -> Result<ClientCertVerified, rustls::Error> {
            Ok(ClientCertVerified::assertion())
        }

        fn verify_tls12_signature(
            &self,
            _: &[u8],
            _: &CertificateDer<'_>,
            _: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, rustls::Error> {
            Ok(HandshakeSignatureValid::assertion())
        }

        fn verify_tls13_signature(
            &self,
            _: &[u8],
            _: &CertificateDer<'_>,
            _: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, rustls::Error> {
            Ok(HandshakeSignatureValid::assertion())
        }

        fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
            Vec::new()
        }
    }

    /// `mqttiumd_tls_chain_certificates` and `mqttiumd_tls_certificate_bytes`:
    /// the verifier admits a chain of five certificates, and one of 12 KiB,
    /// only under configured bounds that allow them; the defaults (four,
    /// 8 KiB) refuse both.
    #[test]
    fn a_configured_client_chain_bound_admits_a_longer_chain() {
        let leaf = CertificateDer::from(vec![1u8; 1_024]);
        let intermediate = CertificateDer::from(vec![2u8; 1_024]);
        let large = CertificateDer::from(vec![3u8; 12 * 1_024]);
        let verifier = |chain: ClientChain| AllowedClients {
            standard: Arc::new(AcceptAll),
            pins: Arc::new(BTreeMap::from([(fingerprint(&leaf), Principal(0))])),
            chain,
        };
        let now = UnixTime::since_unix_epoch(std::time::Duration::from_secs(1));
        let deep = vec![intermediate.clone(); 4];
        let wide = [large];
        for (rest, configured) in [
            (
                &deep[..],
                ClientChain {
                    certificates: 5,
                    ..ClientChain::DEFAULT
                },
            ),
            (
                &wide[..],
                ClientChain {
                    certificate_bytes: 16 * 1_024,
                    ..ClientChain::DEFAULT
                },
            ),
        ] {
            assert!(matches!(
                verifier(ClientChain::DEFAULT).verify_client_cert(&leaf, rest, now),
                Err(rustls::Error::InvalidCertificate(
                    CertificateError::BadEncoding
                ))
            ));
            assert!(
                verifier(configured)
                    .verify_client_cert(&leaf, rest, now)
                    .is_ok()
            );
        }
    }

    #[test]
    fn filter_coverage_uses_literal_mqtt_levels() {
        let policy = Policy::parse(
            &serde_json::to_vec(&configuration()).unwrap(),
            PolicyRoom::MOST,
        )
        .unwrap();
        for filter in [
            "atelier/capteur-1",
            "atelier/capteur-1/+/#",
            "atelier/capteur-1//+",
            "$SYS/node/#",
            "café//+",
        ] {
            assert!(
                policy.allows_filter(Principal(0), filter.as_bytes()),
                "{filter}"
            );
        }
        for filter in [
            "#",
            "+/node/#",
            "atelier/+/status",
            "atelier/capteur-10/#",
            "atelier/Capteur-1/#",
            "$SYS/#",
            "café/#",
            "cafe\u{301}//+",
        ] {
            assert!(
                !policy.allows_filter(Principal(0), filter.as_bytes()),
                "{filter}"
            );
        }
        assert!(!policy.allows_publish(Principal(0), b"atelier/capteur-1"));
    }

    /// A run has room for as many identities as sessions, 4,096 at least.
    #[test]
    fn a_policy_file_holds_as_many_identities_as_the_run_has_sessions() {
        let with = |count: usize| {
            let mut value = configuration();
            let one = value["principals"][0].clone();
            value["principals"] = (0..count)
                .map(|index| {
                    let mut identity = one.clone();
                    identity["name"] = json!(format!("p{index}"));
                    identity["certificates"] = json!([format!("{index:064x}")]);
                    identity["client_ids"] = json!([format!("c{index}")]);
                    identity
                })
                .collect();
            serde_json::to_vec(&value).unwrap()
        };
        for (sessions, room) in [(1, 4_096), (4_096, 4_096), (4_100, 4_100)] {
            let room_of = PolicyRoom::of(sessions);
            assert_eq!(room_of.file_bytes(), room * 1024);
            let policy = Policy::parse(&with(room), room_of).unwrap();
            assert_eq!(policy.storage().owners.len(), room);
            assert_eq!(
                Policy::parse(&with(room + 1), room_of).err(),
                Some("policy_capacity_exceeded")
            );
        }
    }

    #[test]
    fn credential_rotation_and_rule_order_preserve_policy_authority() {
        let mut value = configuration();
        let before = Policy::parse(&serde_json::to_vec(&value).unwrap(), PolicyRoom::MOST).unwrap();
        value["principals"][0]["certificates"] = json!(["01".repeat(32), "02".repeat(32)]);
        value["principals"][0]["subscribe"]
            .as_array_mut()
            .unwrap()
            .reverse();
        let after = Policy::parse(&serde_json::to_vec(&value).unwrap(), PolicyRoom::MOST).unwrap();
        assert_eq!(before.storage.fingerprint, after.storage.fingerprint);
        value["principals"][0]["subscribe"] = json!(["atelier"]);
        let changed =
            Policy::parse(&serde_json::to_vec(&value).unwrap(), PolicyRoom::MOST).unwrap();
        assert_ne!(before.storage.fingerprint, changed.storage.fingerprint);
        let mut foreign = value["principals"][0].clone();
        foreign["name"] = json!("another-principal");
        foreign["certificates"] = json!(["cd".repeat(32)]);
        value["principals"].as_array_mut().unwrap().push(foreign);
        assert!(matches!(
            Policy::parse(&serde_json::to_vec(&value).unwrap(), PolicyRoom::MOST),
            Err("client_id_conflict_or_budget")
        ));
    }

    #[test]
    fn exact_rights_survive_rotation_and_cannot_be_widened_implicitly() {
        let parse = |config: &serde_json::Value| {
            Policy::parse(&serde_json::to_vec(config).unwrap(), PolicyRoom::MOST).unwrap()
        };
        let mut config = configuration();
        config["principals"][0]["subscribe"] = json!([]);
        let empty = parse(&config);
        config["principals"][0]["subscribe_exact"] = json!([]);
        assert_eq!(
            parse(&config).storage.fingerprint,
            empty.storage.fingerprint
        );
        for field in ["publish_exact", "subscribe_exact"] {
            config["principals"][0][field] = json!(["atelier/a"]);
        }
        let exact = parse(&config);
        assert!(exact.allows_publish(Principal(0), b"atelier/a"));
        assert!(exact.allows_filter(Principal(0), b"atelier/a"));
        for denied in [
            b"atelier/a/enfant".as_slice(),
            b"atelier/a/",
            b"atelier/a/#",
            b"atelier/+",
        ] {
            assert!(!exact.allows_publish(Principal(0), denied));
            assert!(!exact.allows_filter(Principal(0), denied));
            // In a group, it is the filter of the group that counts.
            let shared = [b"$share/atelier/", denied].concat();
            assert!(!exact.allows_filter(Principal(0), &shared));
        }
        assert!(exact.allows_filter(Principal(0), b"$share/g/atelier/a"));
        config["principals"][0]["certificates"] = json!(["cd".repeat(32)]);
        assert_eq!(
            parse(&config).storage.fingerprint,
            exact.storage.fingerprint
        );
        for (prefix, literal) in [
            ("publish", "publish_exact"),
            ("subscribe", "subscribe_exact"),
        ] {
            config["principals"][0][prefix] = json!(["atelier/a"]);
            config["principals"][0][literal] = json!([]);
        }
        let subtree = parse(&config);
        assert_ne!(exact.storage.fingerprint, subtree.storage.fingerprint);
        assert!(exact.changes(&subtree).refusals.is_empty());
        assert_eq!(subtree.changes(&exact).refusals.len(), 2);
        assert_eq!(exact.changes(&empty).refusals.len(), 2);
    }

    #[test]
    fn policy_inclusion_preserves_the_broker_level_relation() {
        for (previous, candidate, allowed) in [
            ("atelier/capteur-1", "atelier", true),
            ("atelier/capteur-1", "atelier/capteur-10", false),
            ("atelier/capteur-1", "atelier/capteur-1/command", false),
            ("$SYS/node", "$SYS", true),
            ("$SYS/node", "SYS", false),
            ("café//étage", "café/", true),
            ("café/étage", "café/", false),
            ("café//étage", "cafe\u{301}/", false),
        ] {
            let mut config = configuration();
            for field in ["publish", "subscribe"] {
                config["principals"][0][field] = json!([previous]);
            }
            let old =
                Policy::parse(&serde_json::to_vec(&config).unwrap(), PolicyRoom::MOST).unwrap();
            for field in ["publish", "subscribe"] {
                config["principals"][0][field] = json!([candidate]);
            }
            let new =
                Policy::parse(&serde_json::to_vec(&config).unwrap(), PolicyRoom::MOST).unwrap();
            let changes = old.changes(&new);
            assert_eq!(
                changes.refusals.len(),
                if allowed { 0 } else { 2 },
                "{previous}, {candidate}"
            );
        }
    }
}
