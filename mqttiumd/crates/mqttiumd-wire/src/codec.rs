//! Bounded MQTT framing and validation for the documented product profiles.

use std::borrow::Cow;
use std::num::NonZeroU16;
use std::sync::Arc;

use mqttiumd_contract::ids::{InboundPacketId, OutboundPacketId};
use mqttiumd_contract::packet::{
    AckReason, InboundPacket, OutboundFrame, PubackReason, Qos, Qos2Ack, SharedBytes,
};
use mqttiumd_contract::properties::{
    MAX_PROPERTY_BYTES, PublishProperties, UserProperties, varint_len,
};
use mqttiumd_contract::pubsub::{FilterList, MAX_FILTERS, SubscriptionFilter, SubscriptionOptions};
use mqttiumd_contract::session::SessionExpiry;
use mqttiumd_contract::subscription_id::SubscriptionId;
use mqttiumd_contract::topic::{self, MAX_SEPARATORS, MAX_TOPIC_BYTES};
use mqttiumd_contract::will::{
    MAX_WILL_PAYLOAD_BYTES, MAX_WILL_PROPERTY_BYTES, MAX_WILL_TOPIC_BYTES, WillProperties, WillSpec,
};
use mqttiumd_contract::window::Acknowledgement;

use crate::FrameBytes;
use crate::topic_aliases::{Aliases, TopicAliases};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Version {
    V311 = 4,
    #[default]
    V5 = 5,
}

impl Version {
    pub const fn level(self) -> u8 {
        self as u8
    }
}

/// The common protocol name identifies the CONNECT envelope. A level other
/// than 4 or 5 uses the legacy Unsupported Protocol Version return code.
pub fn connect_response_version(body: &[u8]) -> Option<Version> {
    let level = *body.strip_prefix(b"\0\x04MQTT")?.first()?;
    Some(if level == 5 {
        Version::V5
    } else {
        Version::V311
    })
}

/// The protocol level of a Mosquitto bridge (its `try_private`, on by
/// default): MQTT 3.1.1, and a bit that says what it is. Not a level of the
/// specification: a server that does not know it refuses it, and the bridge
/// comes back at level 4.
const BRIDGE_LEVEL: u8 = 0x80 | Version::V311.level();

/// Whether `body`, that of a CONNECT, comes from a Mosquitto bridge that says
/// so. Mosquitto then gives it what an MQTT 3.1.1 client cannot ask for:
/// its own messages do not come back to it, and a live message keeps its
/// RETAIN flag, so that two brokers hold the same retained messages.
#[must_use]
pub fn of_a_bridge(body: &[u8]) -> bool {
    body.strip_prefix(b"\0\x04MQTT")
        .is_some_and(|rest| rest.first() == Some(&BRIDGE_LEVEL))
}

/// The protocol versions that a listener serves
/// (`accept_protocol_versions`), both unless it says otherwise.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Versions {
    pub v311: bool,
    pub v5: bool,
}

impl Versions {
    pub const BOTH: Self = Self {
        v311: true,
        v5: true,
    };
}

impl Default for Versions {
    fn default() -> Self {
        Self::BOTH
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Bounds {
    pub max_packet: usize,
    pub max_client_id: usize,
    /// Of a topic name, and of a filter of a SUBSCRIBE.
    pub max_topic: usize,
    /// The filters of a SUBSCRIBE that the core is given: as many as a client
    /// may subscribe to. The others are refused.
    pub max_filters: usize,
    pub max_payload: usize,
    /// The connection is a bridge's (`of_a_bridge`): each filter of its
    /// SUBSCRIBE takes No Local and Retain As Published.
    pub bridge: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Header {
    pub first: u8,
    pub remaining: usize,
    /// Total fixed-header bytes, including the packet-type byte.
    pub encoded_len: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Connect {
    pub version: Version,
    pub will: Option<WillSpec>,
    pub client_id: SharedBytes,
    pub clean_start: bool,
    pub expiry: SessionExpiry,
    pub keep_alive: u16,
    pub max_packet_size: u32,
    pub receive_maximum: u16,
    pub topic_alias_maximum: u16,
    pub request_problem_information: bool,
    /// The User Name and Password as sent; the runtime decides what they
    /// are worth on the listener (`Runtime::connect_authorize`).
    pub credentials: Credentials,
}

/// The User Name and Password of a CONNECT. An empty field counts as
/// absent, as Mosquitto counts it: an empty User Name is no User Name, an
/// empty Password no Password. The Password is wiped when dropped and never
/// printed. Both are shared with the thread that checks them.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Credentials {
    pub user_name: Option<std::sync::Arc<str>>,
    pub password: Option<std::sync::Arc<zeroize::Zeroizing<Vec<u8>>>>,
    /// The User Name or Password Flag was set, whatever the fields held.
    pub flagged: bool,
}

impl Credentials {
    /// The fields as read from the payload: the User Name is already a
    /// valid UTF-8 string (MQTT-3.1.3-11 / MQTT-3.1.3-12).
    fn read(user_name: Option<&[u8]>, password: Option<&[u8]>) -> Self {
        Self {
            flagged: user_name.is_some() || password.is_some(),
            user_name: user_name
                .filter(|name| !name.is_empty())
                .and_then(|name| std::str::from_utf8(name).ok())
                .map(std::sync::Arc::from),
            password: password
                .filter(|password| !password.is_empty())
                .map(|password| zeroize::Zeroizing::new(password.to_vec()).into()),
        }
    }
}

thread_local! {
    /// Whether the listener of the CONNECT being decoded offers credentials
    /// (`offer_credentials`): the decoder runs on the coordinator, which
    /// sets it before each CONNECT. False by default: today's profile.
    static CREDENTIALS_OFFERED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// The protocol versions that this listener serves (`serve_versions`),
    /// set with it. Both by default.
    static VERSIONS_SERVED: std::cell::Cell<Versions> =
        const { std::cell::Cell::new(Versions::BOTH) };
}

/// Sets whether the next CONNECT decoded on this thread comes through a
/// listener that offers credentials (a listener of a `mosquitto.conf`).
/// Elsewhere (the command line's listener, the pinned-certificate one) a
/// CONNECT that sets the User Name or Password Flag is refused as outside
/// the profile: MQTT 5 0x83, MQTT 3.1.1 return code 4.
pub fn offer_credentials(offered: bool) {
    CREDENTIALS_OFFERED.with(|cell| cell.set(offered));
}

/// Sets the protocol versions that the listener of the next CONNECT decoded
/// on this thread serves. A CONNECT of another one is refused as one of an
/// unknown protocol level is, before the rest of it is read.
pub fn serve_versions(served: Versions) {
    VERSIONS_SERVED.with(|cell| cell.set(served));
}

/// The CONNECT flags the profile checks: the credential flags count only
/// where credentials are not offered.
fn credential_flags_checked(flags: u8) -> u8 {
    if CREDENTIALS_OFFERED.with(std::cell::Cell::get) {
        flags & !0xc0
    } else {
        flags
    }
}

impl std::fmt::Debug for Credentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Credentials")
            .field("user_name", &self.user_name.as_ref().map(|_| "<set>"))
            .field("password", &self.password.as_ref().map(|_| "<set>"))
            .field("flagged", &self.flagged)
            .finish()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Packet {
    Connect(Connect),
    Core(InboundPacket),
    /// A validated interval awaiting its receipt-time observation in the runtime.
    TimedPublish {
        packet: InboundPacket,
        interval: u32,
    },
    Disconnect {
        expiry: Option<SessionExpiry>,
        publish_will: bool,
    },
    /// A valid SUBSCRIBE or UNSUBSCRIBE the core does not take as one
    /// request: more filters than its request holds, or a filter longer
    /// than the profile stores.
    Requests(FilterRequests),
}

/// A SUBSCRIBE or UNSUBSCRIBE served as several unit requests, in order, and
/// acknowledged once. Its body, checked whole, stays as it came: each unit
/// request is read from it when its turn comes, so the size of the packet
/// bounds both the number of filters and what they hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FilterRequests {
    pub packet_id: InboundPacketId,
    pub unsubscribe: bool,
    /// Its filters, and so the codes of its acknowledgement.
    pub filters: usize,
    identifier: Option<SubscriptionId>,
    version: Version,
    bridge: bool,
    longest: usize,
    /// How many more go to the core at most.
    to_core: usize,
    /// Where the next filter begins in the body.
    at: usize,
}

impl FilterRequests {
    /// Whether every filter of `body` was read.
    #[must_use]
    pub fn is_read(&self, body: &[u8]) -> bool {
        self.at == body.len()
    }

    /// The bytes of its acknowledgement (`encode_filter_ack`), known before the
    /// first request is served: they depend on the number of filters alone.
    #[must_use]
    pub fn answer_len(&self) -> usize {
        let codes = match self.version {
            Version::V5 => 1 + self.filters,
            Version::V311 if self.unsubscribe => 0,
            Version::V311 => self.filters,
        };
        wire_size(2 + codes)
    }

    /// The next unit of storable filters, of `MAX_FILTERS` filters at most,
    /// none after the last. Calls `on_item(Ok(filter))` for each filter in the
    /// unit and `on_item(Err(code))` for preceding filters that the core is not
    /// given; returns the number of filters in the unit (`0` when exhausted).
    pub fn next_unit_with<'a>(
        &mut self,
        body: &'a [u8],
        mut on_item: impl FnMut(Result<Filter<'a>, u8>),
    ) -> Result<usize, Error> {
        let mut input = Cursor {
            bytes: body,
            at: self.at,
        };
        let mut count = 0usize;
        while count < MAX_FILTERS && !input.is_empty() {
            let filter = Filter::read(self.version, self.unsubscribe, &mut input)?;
            if self.to_core > 0 && filter.storable(self.longest) {
                self.to_core -= 1;
                on_item(Ok(filter));
                count += 1;
            } else if count == 0 {
                // One behind as many as a client may have is answered as one
                // that no store keeps.
                on_item(Err(unstorable(self.version, self.unsubscribe)));
            } else {
                // Read again after the codes of this request.
                break;
            }
            self.at = input.at;
        }
        Ok(count)
    }

    /// The next unit request, of `MAX_FILTERS` filters at most, none after
    /// the last. The codes of the filters before it that the core is not given
    /// go to `codes`: those of the request before are there already.
    pub fn next_request(
        &mut self,
        body: &[u8],
        codes: &mut Vec<u8>,
    ) -> Result<Option<InboundPacket>, Error> {
        let mut unit = FilterUnit::new();
        let count = self.next_unit_with(body, |item| match item {
            Ok(f) => unit.push(f),
            Err(code) => codes.push(code),
        })?;
        if count == 0 {
            return Ok(None);
        }
        unit_request(
            self.version,
            self.packet_id,
            self.unsubscribe,
            unit.as_slice(),
            self.identifier,
            self.longest,
            self.bridge,
        )
        .map(Some)
    }

    /// The filters left in `body` that go to the core.
    pub fn stored<'a>(&self, body: &'a [u8]) -> impl Iterator<Item = &'a [u8]> + use<'a> {
        let Self {
            version,
            unsubscribe,
            longest,
            to_core,
            at,
            ..
        } = *self;
        let mut input = Cursor { bytes: body, at };
        std::iter::from_fn(move || {
            (!input.is_empty())
                .then(|| Filter::read(version, unsubscribe, &mut input).ok())
                .flatten()
        })
        .filter(move |filter| filter.storable(longest))
        .take(to_core)
        .map(|filter| filter.text)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorKind {
    Malformed,
    Protocol,
    Unsupported,
    Oversized,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Error {
    pub kind: ErrorKind,
    pub code: &'static str,
    pub reason: u8,
    peer_maximum: Option<u32>,
}

impl Error {
    pub const fn kind(self) -> ErrorKind {
        self.kind
    }
    pub const fn code(self) -> &'static str {
        self.code
    }
    pub const fn reason_code(self) -> u8 {
        self.reason
    }
    /// Peer response limit established by a fully validated CONNECT.
    pub const fn peer_maximum(self) -> Option<u32> {
        self.peer_maximum
    }

    /// A planted defect: the client is told of it although its CONNECT is malformed.
    #[cfg(feature = "mutants")]
    pub(crate) const fn answered(mut self) -> Self {
        self.peer_maximum = Some(u32::MAX);
        self
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(out, "{:?}: {}", self.kind, self.code)
    }
}

impl std::error::Error for Error {}

const fn malformed(code: &'static str) -> Error {
    Error {
        kind: ErrorKind::Malformed,
        code,
        reason: 0x81,
        peer_maximum: None,
    }
}

const fn protocol(code: &'static str) -> Error {
    Error {
        kind: ErrorKind::Protocol,
        code,
        reason: 0x82,
        peer_maximum: None,
    }
}

const fn unsupported(code: &'static str) -> Error {
    Error {
        kind: ErrorKind::Unsupported,
        code,
        reason: 0x83,
        peer_maximum: None,
    }
}

const fn oversized(code: &'static str) -> Error {
    Error {
        kind: ErrorKind::Oversized,
        code,
        reason: 0x95,
        peer_maximum: None,
    }
}

fn flags(first: u8) -> Result<(), Error> {
    let low = first & 0x0f;
    match first >> 4 {
        0 => Err(malformed("ReservedPacketType")),
        #[cfg(feature = "mutants")]
        _ if crate::mutant::reserved_flags_accepted(first) => Ok(()),
        3 if (first >> 1) & 3 == 3 => Err(malformed("InvalidQos")),
        3 if (first >> 1) & 3 == 0 && first & 8 != 0 => Err(malformed("DupAtQosZero")),
        3 => Ok(()),
        6 | 8 | 10 if low == 2 => Ok(()),
        6 | 8 | 10 => Err(malformed("InvalidFixedFlags")),
        _ if low == 0 => Ok(()),
        _ => Err(malformed("InvalidFixedFlags")),
    }
}

/// Inspect at most five bytes. A returned size is checked before the
/// transport reserves or reads an application-owned body buffer.
pub fn header(bytes: &[u8], max_packet: usize) -> Result<Option<Header>, Error> {
    let Some(&first) = bytes.first() else {
        return Ok(None);
    };
    flags(first)?;
    let mut remaining = 0usize;
    for digit in 0..4 {
        let Some(&byte) = bytes.get(digit + 1) else {
            return Ok(None);
        };
        remaining = remaining
            .checked_add(usize::from(byte & 0x7f) << (digit * 7))
            .ok_or_else(|| oversized("RemainingLengthOverflow"))?;
        if byte & 0x80 == 0 {
            #[cfg(feature = "mutants")]
            let accepted = crate::mutant::noncanonical_remaining_length_accepted(digit, byte);
            #[cfg(not(feature = "mutants"))]
            let accepted = false;
            if digit > 0 && byte == 0 && !accepted {
                return Err(malformed("NonCanonicalRemainingLength"));
            }
            let encoded_len = digit + 2;
            if remaining
                .checked_add(encoded_len)
                .is_none_or(|n| n > max_packet)
            {
                return Err(oversized("PacketTooLarge"));
            }
            return Ok(Some(Header {
                first,
                remaining,
                encoded_len,
            }));
        }
    }
    Err(malformed("RemainingLengthTooLong"))
}

struct Cursor<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, at: 0 }
    }
    fn take(&mut self, len: usize) -> Result<&'a [u8], Error> {
        let end = self
            .at
            .checked_add(len)
            .ok_or_else(|| malformed("FieldLengthOverflow"))?;
        let result = self
            .bytes
            .get(self.at..end)
            .ok_or_else(|| malformed("TruncatedField"))?;
        self.at = end;
        Ok(result)
    }
    fn byte(&mut self) -> Result<u8, Error> {
        if self.at < self.bytes.len() {
            let byte = self.bytes[self.at];
            self.at += 1;
            Ok(byte)
        } else {
            Err(malformed("TruncatedField"))
        }
    }
    fn u16(&mut self) -> Result<u16, Error> {
        let b = self.take(2)?;
        Ok(u16::from_be_bytes([b[0], b[1]]))
    }
    fn u32(&mut self) -> Result<u32, Error> {
        let b = self.take(4)?;
        Ok(u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }
    fn variable(&mut self) -> Result<u32, Error> {
        let mut value = 0u32;
        for digit in 0..4 {
            let byte = self.byte()?;
            value |= u32::from(byte & 0x7f) << (digit * 7);
            if byte & 0x80 == 0 {
                #[cfg(feature = "mutants")]
                if digit > 0 && byte == 0 && crate::mutant::noncanonical_variable_accepted() {
                    return Ok(value);
                }
                return if digit > 0 && byte == 0 {
                    Err(malformed("NonCanonicalVariableInteger"))
                } else {
                    Ok(value)
                };
            }
        }
        Err(malformed("VariableIntegerTooLong"))
    }
    fn binary(&mut self) -> Result<&'a [u8], Error> {
        let len = usize::from(self.u16()?);
        self.take(len)
    }
    fn string(&mut self) -> Result<&'a [u8], Error> {
        let b = self.binary()?;
        utf8(b)?;
        Ok(b)
    }
    fn end(&self) -> Result<(), Error> {
        if self.at == self.bytes.len() {
            Ok(())
        } else {
            Err(malformed("TrailingFields"))
        }
    }
    fn is_empty(&self) -> bool {
        self.at == self.bytes.len()
    }
}

#[inline]
pub fn utf8(bytes: &[u8]) -> Result<(), Error> {
    if bytes.iter().all(|&b| (0x20..0x7f).contains(&b)) {
        return Ok(());
    }
    #[cfg(feature = "mutants")]
    if crate::mutant::utf8_accepted(bytes) {
        return Ok(());
    }
    let text = std::str::from_utf8(bytes).map_err(|_| malformed("InvalidUtf8"))?;
    // MQTT forbids NUL; the experimental profile also rejects the disallowed
    // controls and noncharacters of MQTT 5 section 1.5.4. BOM is preserved.
    if text.chars().any(|c| {
        let n = u32::from(c);
        n <= 0x1f
            || (0x7f..=0x9f).contains(&n)
            || (0xfdd0..=0xfdef).contains(&n)
            || n & 0xfffe == 0xfffe
    }) {
        return Err(malformed("DisallowedUtf8"));
    }
    Ok(())
}

/// Validates a topic name and counts its `/`.
pub fn topic(bytes: &[u8]) -> Result<usize, Error> {
    let mut separators = 0;
    let mut wildcard = false;
    for b in bytes {
        separators += usize::from(*b == b'/');
        wildcard |= matches!(b, b'+' | b'#');
    }
    if bytes.is_empty() || wildcard {
        return Err(Error {
            reason: 0x90,
            ..protocol("InvalidTopicName")
        });
    }
    Ok(separators)
}

/// A topic name longer than the bound or with more than `MAX_SEPARATORS`
/// (MQTT 5 0x90).
fn topic_refused(code: &'static str) -> Error {
    Error {
        reason: 0x90,
        ..oversized(code)
    }
}

/// Validates a topic filter, says whether it is a shared subscription and
/// counts its `/`.
/// One that begins as a shared subscription and is none is refused here in
/// MQTT 5 only: MQTT 3.1.1 has no rule for it, and the core answers it.
fn filter(version: Version, bytes: &[u8]) -> Result<(bool, usize), Error> {
    #[cfg(feature = "mutants")]
    let empty_accepted = bytes.is_empty() && crate::mutant::empty_filter_accepted(version);
    #[cfg(not(feature = "mutants"))]
    let empty_accepted = false;
    if bytes.is_empty() && !empty_accepted {
        return Err(protocol("EmptyTopicFilter"));
    }
    let shared = topic::shared(bytes);
    #[cfg(feature = "mutants")]
    let shared = shared.or_else(|| crate::mutant::misnamed_share(bytes));
    if shared.is_none() && version == Version::V5 && bytes.starts_with(b"$share/") {
        return Err(protocol("InvalidSharedFilter"));
    }
    let (shared, bytes) = (shared.is_some(), shared.unwrap_or(bytes));
    let mut separators = 0;
    for (index, b) in bytes.iter().enumerate() {
        separators += usize::from(*b == b'/');
        let boundary = index == 0 || bytes[index - 1] == b'/';
        let hash_misplaced = *b == b'#' && (!boundary || index + 1 != bytes.len());
        let plus_misplaced =
            *b == b'+' && (!boundary || (index + 1 != bytes.len() && bytes[index + 1] != b'/'));
        #[cfg(feature = "mutants")]
        let (hash_misplaced, plus_misplaced) =
            crate::mutant::misplaced_wildcards(version, hash_misplaced, plus_misplaced);
        if hash_misplaced || plus_misplaced {
            return Err(protocol("InvalidTopicFilter"));
        }
    }
    Ok((shared, separators))
}

/// The MQTT 5.0 inbound packet role governing which properties are allowed.
#[derive(Clone, Copy)]
pub enum Context {
    Connect,
    Will,
    Publish,
    Acknowledge,
    Disconnect,
    Subscribe,
    Unsubscribe,
    Auth,
}

impl Context {
    /// Whether MQTT 5.0 permits property identifier `id` in this inbound role.
    #[must_use]
    pub fn allows(self, id: u32) -> bool {
        match self {
            Self::Connect => matches!(
                id,
                0x11 | 0x15 | 0x16 | 0x17 | 0x19 | 0x21 | 0x22 | 0x26 | 0x27
            ),
            Self::Will => matches!(id, 0x01 | 0x02 | 0x03 | 0x08 | 0x09 | 0x18 | 0x26),
            Self::Publish => matches!(id, 0x01 | 0x02 | 0x03 | 0x08 | 0x09 | 0x23 | 0x26),
            Self::Acknowledge => matches!(id, 0x1f | 0x26),
            Self::Disconnect => matches!(id, 0x11 | 0x1f | 0x26),
            Self::Subscribe => matches!(id, 0x0b | 0x26),
            Self::Unsubscribe => id == 0x26,
            Self::Auth => matches!(id, 0x15 | 0x16 | 0x1f | 0x26),
        }
    }
}

/// One decoded MQTT 5.0 property value borrowing from its packet body.
pub enum Property<'a> {
    Byte(u8),
    Two(u16),
    Four(u32),
    Text(&'a [u8]),
    Binary(&'a [u8]),
    Other,
}

/// Reads one MQTT 5.0 property value of identifier `id` from the start of
/// `body`, returning the decoded [`Property`] and the number of bytes consumed.
#[inline]
pub fn read_property<'a>(id: u32, body: &'a [u8]) -> Result<(Property<'a>, usize), Error> {
    let mut input = Cursor::new(body);
    let value = property(id, &mut input)?;
    Ok((value, input.at))
}

fn property<'a>(id: u32, input: &mut Cursor<'a>) -> Result<Property<'a>, Error> {
    let value = match id {
        0x01 | 0x17 | 0x19 | 0x24 | 0x25 | 0x28 | 0x29 | 0x2a => {
            let value = input.byte()?;
            if value > 1 {
                return Err(protocol("InvalidBooleanProperty"));
            }
            Property::Byte(value)
        }
        0x13 | 0x21 | 0x22 | 0x23 => {
            let value = input.u16()?;
            if id == 0x21 && value == 0 {
                return Err(protocol("ZeroReceiveMaximum"));
            }
            if id == 0x23 && value == 0 {
                return Err(Error {
                    reason: 0x94,
                    ..protocol("ZeroTopicAlias")
                });
            }
            Property::Two(value)
        }
        0x02 | 0x11 | 0x18 | 0x27 => {
            let value = input.u32()?;
            if id == 0x27 && value == 0 {
                return Err(protocol("ZeroMaximumPacketSize"));
            }
            Property::Four(value)
        }
        0x0b => {
            let value = input.variable()?;
            if value == 0 {
                return Err(protocol("ZeroSubscriptionIdentifier"));
            }
            Property::Four(value)
        }
        0x03 | 0x08 | 0x12 | 0x15 | 0x1a | 0x1c | 0x1f => Property::Text(input.string()?),
        0x09 | 0x16 => Property::Binary(input.binary()?),
        #[cfg(feature = "mutants")]
        0x26 if crate::mutant::active(crate::mutant::Mutant::UserPropertyUtf8Unchecked) => {
            input.binary()?;
            input.binary()?;
            Property::Other
        }
        #[cfg(feature = "mutants")]
        0x26 if crate::mutant::active(crate::mutant::Mutant::UserPropertyNulAccepted) => {
            let (name, value) = (input.binary()?, input.binary()?);
            for text in [name, value] {
                let without: Vec<u8> = text.iter().copied().filter(|b| *b != 0).collect();
                utf8(&without)?;
            }
            Property::Other
        }
        0x26 => {
            input.string()?;
            input.string()?;
            Property::Other
        }
        _ => return Err(malformed("UnknownProperty")),
    };
    if id == 0x08
        && let Property::Text(bytes) = value
    {
        topic(bytes)?;
    }
    Ok(value)
}

/// Decoded MQTT 5.0 property section borrowing slices from its packet body.
#[derive(Default)]
pub struct Properties<'a> {
    expiry: Option<u32>,
    message_expiry: Option<u32>,
    will_delay: Option<u32>,
    max_packet: Option<u32>,
    receive_maximum: Option<u16>,
    pub alias_maximum: Option<u16>,
    topic_alias: Option<NonZeroU16>,
    subscription_id: Option<SubscriptionId>,
    pub problem_information: Option<bool>,
    payload_format_indicator: Option<u8>,
    content_type: Option<&'a [u8]>,
    response_topic: Option<&'a [u8]>,
    correlation_data: Option<&'a [u8]>,
    /// Encoded as in the packet, where they are nearly always side by side:
    /// a part of it.
    pub user_properties: Cow<'a, [u8]>,
    pub unsupported: bool,
    /// An Authentication Method was given: no method is supported.
    pub authentication: bool,
}

/// Reads an MQTT 5.0 property section from the start of `body` in `context`,
/// returning the decoded [`Properties`] and the number of bytes consumed
/// (the Variable Byte Integer length prefix plus the property bytes).
pub fn read_properties<'a>(
    body: &'a [u8],
    context: Context,
) -> Result<(Properties<'a>, usize), Error> {
    let mut input = Cursor::new(body);
    let props = properties(&mut input, context)?;
    Ok((props, input.at))
}

/// The payload is not UTF-8, and its Payload Format Indicator says that it is.
const FORMAT_INVALID: Error = Error {
    kind: ErrorKind::Malformed,
    code: "PayloadFormatInvalid",
    reason: 0x99,
    peer_maximum: None,
};

impl Properties<'_> {
    fn format_is_broken(&self, payload: &[u8]) -> bool {
        self.payload_format_indicator == Some(1) && std::str::from_utf8(payload).is_err()
    }

    /// The bytes in the packet of those that a message keeps.
    fn message_len(&self) -> usize {
        let text = |bytes: Option<&[u8]>| bytes.map_or(0, |bytes| 3 + bytes.len());
        text(self.content_type)
            + text(self.response_topic)
            + text(self.correlation_data)
            + self.user_properties.len()
            + 2 * usize::from(self.payload_format_indicator.is_some())
    }

    /// Those that a message keeps, of a PUBLISH or of a Will: None if it has
    /// none.
    fn of_message(&self) -> Result<Option<Arc<PublishProperties>>, Error> {
        if self.message_len() == 0 {
            return Ok(None);
        }
        let copy = |bytes: Option<&[u8]>| {
            bytes
                .map(|bytes| SharedBytes::copy_from(bytes, MAX_PROPERTY_BYTES))
                .transpose()
                .map_err(|_| oversized("PublishPropertiesTooLarge"))
        };
        Ok(Some(Arc::new(PublishProperties {
            payload_format_indicator: self.payload_format_indicator,
            content_type: copy(self.content_type)?,
            response_topic: copy(self.response_topic)?,
            correlation_data: copy(self.correlation_data)?,
            user_properties: UserProperties::from_block(&self.user_properties)
                .map_err(|_| malformed("InvalidUserProperty"))?,
            subscription_ids: None,
        })))
    }
}

fn properties<'a>(input: &mut Cursor<'a>, context: Context) -> Result<Properties<'a>, Error> {
    let length =
        usize::try_from(input.variable()?).map_err(|_| oversized("PropertyLengthTooLarge"))?;
    let mut cursor = Cursor::new(input.take(length)?);
    let mut seen = 0u64;
    let mut result = Properties {
        user_properties: Cow::Borrowed(&[]),
        ..Properties::default()
    };
    let mut auth_method = false;
    let mut auth_data = false;
    let mut user_end = 0;
    while !cursor.is_empty() {
        let start = cursor.at;
        let id = cursor.variable()?;
        let (value, used) = read_property(id, &cursor.bytes[cursor.at..])?;
        cursor.at += used;
        if !context.allows(id) {
            return Err(protocol("PropertyNotAllowed"));
        }
        // Every known property identifier fits in this fixed bitmap. User
        // Property alone may repeat in the supported inbound packet roles.
        let mask = 1u64
            .checked_shl(id)
            .ok_or_else(|| malformed("UnknownProperty"))?;
        if id != 0x26 && seen & mask != 0 {
            return Err(protocol("DuplicateProperty"));
        }
        seen |= mask;
        match (context, id, value) {
            (Context::Connect, 0x11, Property::Four(n)) => result.expiry = Some(n),
            (Context::Connect, 0x27, Property::Four(n)) => result.max_packet = Some(n),
            #[cfg(feature = "mutants")]
            (Context::Connect, 0x21, Property::Two(_))
                if crate::mutant::active(crate::mutant::Mutant::ReceiveMaximumIgnored) => {}
            #[cfg(feature = "mutants")]
            (Context::Connect, 0x21, Property::Two(n))
                if n < u16::MAX
                    && crate::mutant::active(crate::mutant::Mutant::ReceiveMaximumPlusOne) =>
            {
                result.receive_maximum = Some(n + 1)
            }
            (Context::Connect, 0x21, Property::Two(n)) => result.receive_maximum = Some(n),
            (Context::Connect, 0x22, Property::Two(n)) => result.alias_maximum = Some(n),
            (Context::Connect, 0x17, Property::Byte(n)) => {
                result.problem_information = Some(n != 0)
            }
            // The server may return Response Information when asked; it
            // returns none.
            (Context::Connect, 0x19, Property::Byte(_)) => (),
            // Outside a publication and a Will, which must forward them,
            // the protocol gives a server nothing to do with a User
            // Property; nor with the Reason String of an acknowledgement
            // or of a DISCONNECT. They are validated and left unused.
            (
                Context::Connect
                | Context::Subscribe
                | Context::Unsubscribe
                | Context::Acknowledge
                | Context::Disconnect,
                0x26,
                _,
            )
            | (Context::Acknowledge | Context::Disconnect, 0x1f, _) => (),
            (Context::Disconnect, 0x11, Property::Four(n)) => result.expiry = Some(n),
            (Context::Publish | Context::Will, 0x01, Property::Byte(n)) => {
                result.payload_format_indicator = Some(n)
            }
            #[cfg(feature = "mutants")]
            (Context::Publish, 0x02, Property::Four(_))
                if crate::mutant::active(crate::mutant::Mutant::MessageExpiryIgnored) => {}
            (Context::Publish | Context::Will, 0x02, Property::Four(n)) => {
                result.message_expiry = Some(n);
            }
            (Context::Publish | Context::Will, 0x03, Property::Text(s)) => {
                result.content_type = Some(s);
            }
            (Context::Publish | Context::Will, 0x08, Property::Text(s)) => {
                result.response_topic = Some(s);
            }
            (Context::Publish | Context::Will, 0x09, Property::Binary(b)) => {
                result.correlation_data = Some(b);
            }
            (Context::Publish | Context::Will, 0x26, _) => {
                match &mut result.user_properties {
                    Cow::Borrowed(block) if block.is_empty() || user_end == start => {
                        *block = &cursor.bytes[start - block.len()..cursor.at];
                    }
                    block => block
                        .to_mut()
                        .extend_from_slice(&cursor.bytes[start..cursor.at]),
                }
                user_end = cursor.at;
            }
            (Context::Will, 0x18, Property::Four(n)) => result.will_delay = Some(n),
            (Context::Publish, 0x23, Property::Two(n)) => result.topic_alias = NonZeroU16::new(n),
            (Context::Subscribe, 0x0b, Property::Four(n)) => {
                result.subscription_id = SubscriptionId::new(n);
            }
            (_, 0x15, _) => {
                auth_method = true;
                result.authentication = true;
                result.unsupported = true;
            }
            (_, 0x16, _) => {
                auth_data = true;
                result.unsupported = true;
            }
            _ => result.unsupported = true,
        }
    }
    if auth_data && !auth_method {
        return Err(protocol("AuthenticationDataWithoutMethod"));
    }
    Ok(result)
}

/// The User Name of a CONNECT whose User Name Flag is set: a UTF-8
/// Encoded String (MQTT-3.1.2-17, MQTT-3.1.3-12).
fn connect_user_name<'a>(
    input: &mut Cursor<'a>,
    version: Version,
) -> Result<Option<&'a [u8]>, Error> {
    #[cfg(feature = "mutants")]
    if crate::mutant::active(match version {
        Version::V5 => crate::mutant::Mutant::UserNameFlagIgnored,
        Version::V311 => crate::mutant::Mutant::LegacyUserNameFlagIgnored,
    }) {
        return Ok(None);
    }
    #[cfg(feature = "mutants")]
    if crate::mutant::active(match version {
        Version::V5 => crate::mutant::Mutant::UserNameUtf8Unchecked,
        Version::V311 => crate::mutant::Mutant::LegacyUserNameUtf8Unchecked,
    }) {
        return input.binary().map(Some);
    }
    let _ = version;
    input.string().map(Some)
}

/// The Password of a CONNECT whose Password Flag is set: Binary Data
/// (MQTT-3.1.2-19).
fn connect_password<'a>(
    input: &mut Cursor<'a>,
    version: Version,
) -> Result<Option<&'a [u8]>, Error> {
    #[cfg(feature = "mutants")]
    if crate::mutant::active(match version {
        Version::V5 => crate::mutant::Mutant::PasswordFlagIgnored,
        Version::V311 => crate::mutant::Mutant::LegacyPasswordFlagIgnored,
    }) {
        return Ok(None);
    }
    let _ = version;
    input.binary().map(Some)
}

/// A validated CONNECT whose fields still borrow from its packet body.
/// `valid_connect` checks every MQTT 3.1.1 / 5.0 §3.1 rule and field size
/// bound; `client_connect` then copies the slices into `SharedBytes` (which
/// checks its copy limit on `client_id`, Will topic, and Will payload) and
/// packages `WillProperties` and `Credentials`.
pub struct ValidConnect<'a> {
    pub version: Version,
    pub will: Option<ValidWill<'a>>,
    pub client_id: &'a [u8],
    pub clean_start: bool,
    pub expiry: SessionExpiry,
    pub keep_alive: u16,
    pub max_packet_size: u32,
    pub receive_maximum: u16,
    pub topic_alias_maximum: u16,
    pub request_problem_information: bool,
    pub user_name: Option<&'a [u8]>,
    pub password: Option<&'a [u8]>,
    max_client_id: usize,
    peer_maximum: Option<u32>,
}

/// The validated Will of a [`ValidConnect`], borrowing topic and payload bytes.
pub struct ValidWill<'a> {
    pub retain: bool,
    pub qos: mqttiumd_contract::packet::Qos,
    pub topic: &'a [u8],
    pub payload: &'a [u8],
    pub delay: u32,
    pub expiry: Option<u32>,
    properties: Properties<'a>,
}

pub fn valid_connect<'a>(body: &'a [u8], bounds: Bounds) -> Result<ValidConnect<'a>, Error> {
    let mut input = Cursor::new(body);
    if input.string()? != b"MQTT" {
        #[cfg(feature = "mutants")]
        let accepted = crate::mutant::protocol_name_accepted(input.bytes.get(input.at).copied());
        #[cfg(not(feature = "mutants"))]
        let accepted = false;
        if !accepted {
            return Err(malformed("InvalidProtocolName"));
        }
    }
    let served = VERSIONS_SERVED.with(std::cell::Cell::get);
    let version = match input.byte()? {
        4 | BRIDGE_LEVEL if served.v311 => Version::V311,
        5 if served.v5 => Version::V5,
        _ => {
            return Err(Error {
                reason: 0x84,
                peer_maximum: Some(u32::MAX),
                ..unsupported("UnsupportedProtocolVersion")
            });
        }
    };
    let flags = input.byte()?;
    #[cfg(feature = "mutants")]
    let flags = if flags & 1 != 0 && crate::mutant::reserved_connect_flag_accepted(version) {
        flags & !1
    } else {
        flags
    };
    if flags & 1 != 0 {
        return Err(malformed("ReservedConnectFlag"));
    }
    #[cfg(feature = "mutants")]
    let password_alone_accepted = version == Version::V311
        && flags & 0xc0 == 0x40
        && crate::mutant::active(crate::mutant::Mutant::LegacyPasswordWithoutUserNameAccepted);
    #[cfg(not(feature = "mutants"))]
    let password_alone_accepted = false;
    if version == Version::V311 && flags & 0xc0 == 0x40 && !password_alone_accepted {
        return Err(malformed("PasswordWithoutUsername"));
    }
    let will = flags & 4 != 0;
    // Will QoS 3 is a Malformed Packet (MQTT-3.1.2-12). The other forbidden
    // combinations parse and are Protocol Errors.
    #[cfg(feature = "mutants")]
    let qos3_accepted = version == Version::V311
        && will
        && (flags >> 3) & 3 == 3
        && crate::mutant::active(crate::mutant::Mutant::LegacyWillQos3Accepted);
    #[cfg(not(feature = "mutants"))]
    let qos3_accepted = false;
    if (flags >> 3) & 3 == 3 && !qos3_accepted {
        return Err(malformed("ReservedWillQos"));
    }
    let will_bits = flags & 0x38;
    #[cfg(feature = "mutants")]
    let will_bits = if will {
        will_bits
    } else {
        crate::mutant::will_bits_without_flag(version, will_bits)
    };
    if !will && will_bits != 0 {
        return Err(protocol("InvalidWillFlags"));
    }
    let keep_alive = input.u16()?;
    let props = versioned_properties(version, &mut input, Context::Connect)?;
    let client_id = input.string()?;
    let mut will_separators = 0;
    let will_fields = if will {
        let will_properties = versioned_properties(version, &mut input, Context::Will)?;
        let will_topic = input.string()?;
        will_separators = topic(will_topic)?;
        #[cfg(feature = "mutants")]
        let will_payload = if input.is_empty() && crate::mutant::will_payload_optional(version) {
            &[][..]
        } else {
            input.binary()?
        };
        #[cfg(not(feature = "mutants"))]
        let will_payload = input.binary()?;
        Some((will_topic, will_payload, will_properties))
    } else {
        None
    };
    let user_name = if flags & 0x80 != 0 {
        connect_user_name(&mut input, version)?
    } else {
        None
    };
    #[cfg(feature = "mutants")]
    if flags & 0x80 == 0
        && !input.is_empty()
        && crate::mutant::absent_credential_read(version, true)
    {
        input.string()?;
    }
    let password = if flags & 0x40 != 0 {
        connect_password(&mut input, version)?
    } else {
        None
    };
    #[cfg(feature = "mutants")]
    if flags & 0x40 == 0
        && !input.is_empty()
        && crate::mutant::absent_credential_read(version, false)
    {
        input.binary()?;
    }
    #[cfg(feature = "mutants")]
    let trailing_accepted =
        !input.is_empty() && crate::mutant::connect_trailing_accepted(version, will);
    #[cfg(not(feature = "mutants"))]
    let trailing_accepted = false;
    if !trailing_accepted {
        input.end()?;
    }
    // These response limits are trusted only after every field has been
    // validated. A malformed or truncated CONNECT supplies no such context.
    let peer_maximum = Some(props.max_packet.unwrap_or(u32::MAX));
    // An empty ClientID is decided by the listener's setting, once the
    // CONNECT is read (`check_client_id`).
    let clean_start = flags & 2 != 0;
    let expiry = if version == Version::V311 && !clean_start {
        Some(SessionExpiry::Never)
    } else {
        SessionExpiry::from_wire(props.expiry.unwrap_or(0))
    };
    #[cfg(feature = "mutants")]
    let (clean_start, expiry) = crate::mutant::legacy_clean_session(version, clean_start, expiry);
    let flags = credential_flags_checked(flags);
    if version == Version::V311 && flags & 0xc0 != 0 {
        return Err(Error {
            reason: 0x86,
            peer_maximum,
            ..unsupported("CredentialsOutsideProfile")
        });
    }
    if props.authentication {
        return Err(Error {
            peer_maximum,
            reason: 0x8c,
            ..unsupported("AuthenticationMethodNotSupported")
        });
    }
    if flags & !(2 | 0x1c | 0x20) != 0 || expiry.is_none() || props.unsupported {
        return Err(Error {
            peer_maximum,
            ..unsupported("ConnectOutsideProfile")
        });
    }
    // Validate every owned field against both its negotiated/product budget
    // and the durable Will format before copying any Will bytes.
    if will_fields
        .as_ref()
        .is_some_and(|(topic, _, _)| topic.len() > bounds.max_topic.min(MAX_WILL_TOPIC_BYTES))
    {
        return Err(Error {
            peer_maximum,
            ..topic_refused("WillTopicTooLarge")
        });
    }
    if will_separators > MAX_SEPARATORS {
        return Err(Error {
            peer_maximum,
            ..topic_refused("WillTopicTooDeep")
        });
    }
    if will_fields.as_ref().is_some_and(|(_, payload, _)| {
        payload.len() > bounds.max_payload.min(MAX_WILL_PAYLOAD_BYTES)
    }) {
        return Err(Error {
            peer_maximum,
            ..oversized("WillPayloadTooLarge")
        });
    }
    if will_fields.as_ref().is_some_and(|(_, _, properties)| {
        properties.message_len() > bounds.max_payload.min(MAX_WILL_PROPERTY_BYTES)
    }) {
        return Err(Error {
            peer_maximum,
            ..oversized("WillPropertiesTooLarge")
        });
    }
    if will_fields
        .as_ref()
        .is_some_and(|(_, payload, properties)| properties.format_is_broken(payload))
    {
        return Err(Error {
            peer_maximum,
            code: "WillPayloadFormatInvalid",
            ..FORMAT_INVALID
        });
    }
    #[cfg(feature = "mutants")]
    let client_id = crate::mutant::legacy_client_id(version, client_id);
    #[cfg(feature = "mutants")]
    let max_client_id = crate::mutant::client_id_limit(version, client_id, bounds.max_client_id);
    #[cfg(not(feature = "mutants"))]
    let max_client_id = bounds.max_client_id;
    if client_id.len() > max_client_id {
        #[cfg(feature = "mutants")]
        let reason = crate::mutant::client_id_reason(version, false, 0x85);
        #[cfg(not(feature = "mutants"))]
        let reason = 0x85;
        return Err(Error {
            peer_maximum,
            reason,
            ..oversized("ClientIdTooLarge")
        });
    }
    let will = will_fields.map(|(topic, payload, properties)| {
        #[cfg(feature = "mutants")]
        let retain = crate::mutant::will_retain(version, flags & 0x20 != 0);
        #[cfg(not(feature = "mutants"))]
        let retain = flags & 0x20 != 0;
        let qos = check_will(flags);
        #[cfg(feature = "mutants")]
        let qos = crate::mutant::will_qos(version, qos);
        ValidWill {
            retain,
            qos,
            topic,
            payload,
            delay: properties.will_delay.unwrap_or(0),
            expiry: properties.message_expiry,
            properties,
        }
    });
    #[cfg(feature = "mutants")]
    let will = if will.is_some()
        && version == Version::V5
        && crate::mutant::active(crate::mutant::Mutant::WillDroppedAtConnect)
    {
        None
    } else {
        will
    };
    #[cfg(feature = "mutants")]
    let will = if will.is_some()
        && version == Version::V311
        && crate::mutant::active(crate::mutant::Mutant::LegacyWillDroppedAtConnect)
    {
        None
    } else {
        will
    };
    #[cfg(feature = "mutants")]
    let will = if will.is_none()
        && version == Version::V311
        && crate::mutant::active(crate::mutant::Mutant::LegacyWillWithoutFlag)
    {
        Some(ValidWill {
            retain: false,
            qos: mqttiumd_contract::packet::Qos::AtLeastOnce,
            topic: b"w/t",
            payload: b"gone",
            delay: 0,
            expiry: None,
            properties: Properties::default(),
        })
    } else {
        will
    };
    Ok(ValidConnect {
        version,
        will,
        client_id,
        clean_start,
        expiry: expiry.ok_or_else(|| unsupported("SessionExpiryOutsideProfile"))?,
        keep_alive,
        max_packet_size: props.max_packet.unwrap_or(u32::MAX),
        receive_maximum: props.receive_maximum.unwrap_or(u16::MAX),
        topic_alias_maximum: props.alias_maximum.unwrap_or(0),
        request_problem_information: props.problem_information.unwrap_or(true),
        user_name,
        password,
        max_client_id,
        peer_maximum,
    })
}

pub fn client_connect(body: &[u8], bounds: Bounds) -> Result<Connect, Error> {
    let valid = valid_connect(body, bounds)?;
    let peer_maximum = valid.peer_maximum;
    let client_id =
        SharedBytes::copy_from(valid.client_id, valid.max_client_id).map_err(|_| Error {
            peer_maximum,
            reason: 0x85,
            ..oversized("ClientIdTooLarge")
        })?;
    let will = valid
        .will
        .map(|will| {
            Ok(WillSpec {
                retain: will.retain,
                qos: will.qos,
                topic: SharedBytes::copy_from(
                    will.topic,
                    bounds.max_topic.min(MAX_WILL_TOPIC_BYTES),
                )
                .map_err(|_| Error {
                    peer_maximum,
                    ..topic_refused("WillTopicTooLarge")
                })?,
                payload: SharedBytes::copy_from(
                    will.payload,
                    bounds.max_payload.min(MAX_WILL_PAYLOAD_BYTES),
                )
                .map_err(|_| Error {
                    peer_maximum,
                    ..oversized("WillPayloadTooLarge")
                })?,
                properties: WillProperties {
                    delay: will.delay,
                    expiry: will.expiry,
                    message: will.properties.of_message()?,
                },
            })
        })
        .transpose()?;
    Ok(Connect {
        version: valid.version,
        will,
        client_id,
        clean_start: valid.clean_start,
        expiry: valid.expiry,
        keep_alive: valid.keep_alive,
        max_packet_size: valid.max_packet_size,
        receive_maximum: valid.receive_maximum,
        topic_alias_maximum: valid.topic_alias_maximum,
        request_problem_information: valid.request_problem_information,
        credentials: Credentials::read(valid.user_name, valid.password),
    })
}

/// The QoS of the Will a CONNECT carries, from its flags: 0, 1 and 2 are
/// all accepted and stored (MQTT-3.1.2-12; QoS 3 was refused as a
/// Malformed Packet before).
fn check_will(flags: u8) -> mqttiumd_contract::packet::Qos {
    match (flags >> 3) & 3 {
        0 => mqttiumd_contract::packet::Qos::AtMostOnce,
        1 => mqttiumd_contract::packet::Qos::AtLeastOnce,
        _ => mqttiumd_contract::packet::Qos::ExactlyOnce,
    }
}

fn identifier(input: &mut Cursor<'_>) -> Result<InboundPacketId, Error> {
    let raw = input.u16()?;
    #[cfg(feature = "mutants")]
    let raw = if raw == 0 && crate::mutant::active(crate::mutant::Mutant::PacketIdZeroAccepted) {
        1
    } else {
        raw
    };
    InboundPacketId::new(raw).ok_or_else(|| protocol("ZeroPacketIdentifier"))
}

fn versioned_properties<'a>(
    version: Version,
    input: &mut Cursor<'a>,
    context: Context,
) -> Result<Properties<'a>, Error> {
    if version == Version::V5 {
        properties(input, context)
    } else {
        Ok(Properties::default())
    }
}

/// Small fixed-size direct-mapped cache of recently seen validated PUBLISH
/// topic names, avoiding per-message `Arc<[u8]>` allocations on repeated topics
/// while bounding broker-wide memory to 512 bytes.
pub struct TopicCache {
    slots: [Option<SharedBytes>; 32],
}

impl Default for TopicCache {
    fn default() -> Self {
        Self::new()
    }
}

impl TopicCache {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            slots: [const { None }; 32],
        }
    }

    #[inline]
    pub fn intern(&mut self, bytes: &[u8], max: usize) -> Result<SharedBytes, Error> {
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        for &b in bytes {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
        let idx = (h as usize) & 31;
        if let Some(cached) = &self.slots[idx]
            && cached.as_slice() == bytes
        {
            return Ok(cached.clone());
        }
        let fresh =
            SharedBytes::copy_from(bytes, max).map_err(|_| topic_refused("TopicTooLarge"))?;
        self.slots[idx] = Some(fresh.clone());
        Ok(fresh)
    }
}

/// The Topic Name rules of a received PUBLISH.
fn publish_topic(version: Version, bytes: &[u8]) -> Result<(), Error> {
    #[cfg(feature = "mutants")]
    if crate::mutant::topic_name_accepted(version, bytes) {
        return Ok(());
    }
    let _ = version;
    if topic(bytes)? > MAX_SEPARATORS {
        return Err(topic_refused("TopicTooDeep"));
    }
    Ok(())
}

#[inline]
fn no_properties(version: Version, input: &mut Cursor<'_>) -> bool {
    // Fast path for the common case: MQTT 3.1.1 (no properties) or MQTT 5 with
    // zero-length property section (`0x00`).
    if version == Version::V311 {
        true
    } else if input.bytes.get(input.at) == Some(&0) {
        input.at += 1;
        true
    } else {
        false
    }
}

fn valid_publish(
    version: Version,
    first: u8,
    body: &[u8],
    bounds: Bounds,
    mut topic_cache: Option<&mut TopicCache>,
    aliases: Option<&mut dyn Aliases>,
) -> Result<ValidPublish, Error> {
    let mut input = Cursor::new(body);
    let topic_bytes = input.binary()?;
    #[cfg(feature = "mutants")]
    let utf8_skipped = crate::mutant::topic_name_utf8_skipped(version, topic_bytes);
    #[cfg(not(feature = "mutants"))]
    let utf8_skipped = false;
    if !utf8_skipped {
        utf8(topic_bytes)?;
    }
    #[cfg(feature = "mutants")]
    let rewritten = crate::mutant::rewritten_topic(version, topic_bytes);
    #[cfg(feature = "mutants")]
    let topic_bytes = rewritten.as_deref().unwrap_or(topic_bytes);
    #[cfg(feature = "mutants")]
    let first = crate::mutant::publish_qos3(version, first);
    let qos = Qos::from_wire((first >> 1) & 3).ok_or_else(|| malformed("InvalidQos"))?;
    let packet_id = if qos == Qos::AtMostOnce {
        None
    } else {
        Some(identifier(&mut input)?)
    };
    #[cfg(feature = "mutants")]
    let packet_id = match packet_id {
        Some(id)
            if version == Version::V5
                && qos == Qos::ExactlyOnce
                && first & 8 != 0
                && crate::mutant::active(crate::mutant::Mutant::DuplicateQos2Renumbered) =>
        {
            InboundPacketId::new(id.get().wrapping_add(1000).max(1))
        }
        other => other,
    };
    if no_properties(version, &mut input) {
        if topic_bytes.is_empty() {
            return Err(protocol("EmptyTopicName"));
        }
        publish_topic(version, topic_bytes)?;
        let payload = &body[input.at..];
        if topic_bytes.len() > bounds.max_topic {
            return Err(topic_refused("TopicTooLarge"));
        }
        if payload.len() > bounds.max_payload {
            return Err(oversized("PayloadTooLarge"));
        }
        let topic = match topic_cache.as_deref_mut() {
            Some(cache) => cache.intern(topic_bytes, bounds.max_topic)?,
            None => SharedBytes::copy_from(topic_bytes, bounds.max_topic)
                .map_err(|_| topic_refused("TopicTooLarge"))?,
        };
        let retain = first & 1 != 0;
        #[cfg(feature = "mutants")]
        let retain = crate::mutant::publish_retain(version, topic.as_slice(), payload, retain);
        return Ok(ValidPublish {
            topic,
            qos,
            retain,
            dup: first & 8 != 0,
            packet_id,
            properties: None,
            interval: None,
            payload_start: input.at,
        });
    }
    let props = versioned_properties(version, &mut input, Context::Publish)?;
    let aliases = match props.topic_alias {
        Some(_) => aliases.and_then(|aliases| aliases.table()),
        None => None,
    };
    let maximum = aliases.as_deref().map_or(0, TopicAliases::maximum);
    #[cfg(feature = "mutants")]
    let maximum = crate::mutant::topic_alias_maximum(maximum, props.topic_alias);
    if props.topic_alias.is_some_and(|alias| alias.get() > maximum) {
        return Err(Error {
            reason: 0x94,
            ..protocol("TopicAliasAboveMaximum")
        });
    }
    // An empty name designates the topic of the alias, which was valid. With
    // no such topic it designates nothing, a Protocol Error and not an invalid
    // name (MQTT 5 §3.3.2.1).
    let aliased = if topic_bytes.is_empty() {
        let Some(alias) = props.topic_alias else {
            return Err(protocol("EmptyTopicName"));
        };
        let topic = aliases.as_deref().and_then(|aliases| aliases.topic(alias));
        Some(topic.ok_or(protocol("UnknownTopicAlias"))?.clone())
    } else {
        publish_topic(version, topic_bytes)?;
        None
    };
    let payload = input.take(body.len() - input.at)?;
    if props.unsupported {
        return Err(unsupported("PublishPropertiesOutsideProfile"));
    }
    if props.format_is_broken(payload) {
        return Err(FORMAT_INVALID);
    }
    // Check every field before making any application-owned copy.
    if topic_bytes.len() > bounds.max_topic {
        return Err(topic_refused("TopicTooLarge"));
    }
    if payload.len() > bounds.max_payload {
        return Err(oversized("PayloadTooLarge"));
    }
    let publish_props = props.of_message()?;
    let topic = match (aliased, topic_cache) {
        (Some(topic), _) => topic,
        (None, Some(cache)) => cache.intern(topic_bytes, bounds.max_topic)?,
        (None, None) => SharedBytes::copy_from(topic_bytes, bounds.max_topic)
            .map_err(|_| topic_refused("TopicTooLarge"))?,
    };
    if !topic_bytes.is_empty()
        && let Some((alias, aliases)) = props.topic_alias.zip(aliases)
    {
        aliases.give(alias, topic.clone());
    }
    let retain = first & 1 != 0;
    #[cfg(feature = "mutants")]
    let retain = crate::mutant::publish_retain(version, topic.as_slice(), payload, retain);
    Ok(ValidPublish {
        topic,
        qos,
        retain,
        dup: first & 8 != 0,
        packet_id,
        properties: publish_props,
        interval: props.message_expiry,
        payload_start: body.len() - payload.len(),
    })
}

/// A validated PUBLISH whose payload is still in its frame, from
/// `payload_start` to the end. Every field and bound has been checked.
struct ValidPublish {
    topic: SharedBytes,
    qos: Qos,
    retain: bool,
    dup: bool,
    packet_id: Option<InboundPacketId>,
    properties: Option<Arc<PublishProperties>>,
    interval: Option<u32>,
    payload_start: usize,
}

impl ValidPublish {
    /// The mutants that drop a PUBLISH reusing the previous identifier,
    /// decided on the identifier as received.
    #[cfg(feature = "mutants")]
    fn reused_identifier_dropped(&self, version: Version) -> bool {
        self.packet_id.is_some_and(|id| {
            crate::mutant::reused_identifier_dropped(
                version,
                self.qos == Qos::ExactlyOnce,
                id.get(),
            )
        })
    }

    fn with_payload(self, payload: SharedBytes) -> Packet {
        let packet = InboundPacket::Publish {
            topic: self.topic,
            qos: self.qos,
            retain: self.retain,
            dup: self.dup,
            packet_id: self.packet_id,
            expiry: None,
            properties: self.properties,
            payload,
        };
        match self.interval {
            Some(interval) => Packet::TimedPublish { packet, interval },
            None => Packet::Core(packet),
        }
    }

    /// Whether the payload keeps the frame's allocation instead of a copy.
    /// The bytes before the payload (topic, packet identifier, properties)
    /// then live as long as the payload does, in queues and retained
    /// messages, and no budget counts them there: that of the stored messages
    /// counts the topic and the properties a store keeps. The frame is shared
    /// only when they are at most `SHARED_PREFIX_BYTES` (64) or at most a
    /// quarter of the payload, so the memory no budget counts is at most
    /// max(64 bytes, 25 % of the payload) per message; otherwise the payload
    /// is copied.
    fn shares_frame(&self, frame_len: usize) -> bool {
        let prefix = self.payload_start;
        let payload = frame_len - prefix;
        prefix <= SHARED_PREFIX_BYTES || prefix <= payload / 4
    }
}

/// The bytes before a payload a shared frame may keep alive whatever the
/// payload's length (`ValidPublish::shares_frame`).
const SHARED_PREFIX_BYTES: usize = 64;

fn publish(
    version: Version,
    first: u8,
    body: &[u8],
    bounds: Bounds,
    topic_cache: Option<&mut TopicCache>,
    aliases: Option<&mut dyn Aliases>,
) -> Result<Packet, Error> {
    let valid = valid_publish(version, first, body, bounds, topic_cache, aliases)?;
    #[cfg(feature = "mutants")]
    if valid.reused_identifier_dropped(version) {
        return Ok(Packet::Core(InboundPacket::Pingreq));
    }
    let payload = SharedBytes::copy_from(&body[valid.payload_start..], bounds.max_payload)
        .map_err(|_| oversized("PayloadTooLarge"))?;
    Ok(valid.with_payload(payload))
}

fn pubrel(version: Version, body: &[u8]) -> Result<Packet, Error> {
    let mut input = Cursor::new(body);
    let packet_id = identifier(&mut input)?;
    if version == Version::V311 {
        input.end()?;
        return Ok(Packet::Core(InboundPacket::Pubrel { packet_id }));
    }
    let reason = if input.is_empty() { 0 } else { input.byte()? };
    if !matches!(reason, 0 | 0x92) {
        return Err(protocol("InvalidPubrelReason"));
    }
    if !input.is_empty() {
        properties(&mut input, Context::Acknowledge)?;
    }
    input.end()?;
    // With either reason the client ends the exchange, and a PUBREL is
    // always answered by a PUBCOMP (MQTT-4.3.3-11).
    Ok(Packet::Core(InboundPacket::Pubrel { packet_id }))
}

fn disconnect(body: &[u8]) -> Result<Packet, Error> {
    let mut input = Cursor::new(body);
    let reason = if input.is_empty() { 0 } else { input.byte()? };
    if !matches!(
        reason,
        0 | 4 | 0x80 | 0x81 | 0x82 | 0x83 | 0x90 | 0x93 | 0x94 | 0x95 | 0x96 | 0x97 | 0x98 | 0x99
    ) {
        return Err(protocol("InvalidDisconnectReason"));
    }
    let props = if input.is_empty() {
        Properties::default()
    } else {
        properties(&mut input, Context::Disconnect)?
    };
    input.end()?;
    // Every reason admitted above ends the connection and is served: the
    // Session Expiry Interval applies whatever the reason (§3.14.2.2.2), and
    // only a normal disconnection discards the Will (§3.1.2.5).
    Ok(Packet::Disconnect {
        expiry: props.expiry.and_then(SessionExpiry::from_wire),
        publish_will: reason != 0,
    })
}

/// A refused establishment has no session key and never advertises SP1.
pub fn session_refusal(reason: u8) -> Result<Vec<u8>, Error> {
    session_refusal_for(Version::V5, reason)
}

/// The CONNACK that refuses a session open: 0x88 (Server unavailable) for
/// an open proved fenced, 0x97 (Quota exceeded) for one without room for its
/// session or its Will, 0x89 (Server busy) for one without a receipt, 0x80
/// for any other lifecycle rejection, and the refusals of authentication.
/// MQTT 3.1.1 maps every one of them outside `0x84..=0x87` to return code 3.
pub fn session_refusal_for(version: Version, reason: u8) -> Result<Vec<u8>, Error> {
    if !matches!(reason, 0x80 | 0x82 | 0x83 | 0x86..=0x89 | 0x97) {
        return Err(protocol("InvalidConnackRefusal"));
    }
    Ok(match version {
        Version::V5 => vec![0x20, 3, 0, reason, 0],
        Version::V311 => legacy_connack_refusal(reason),
    })
}

/// What the configuration lets a CONNECT carry. The default is today's
/// profile (no credentials, no empty ClientID).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ConnectProfile {
    /// User Name and Password are read and checked against a password file.
    pub credentials: bool,
    /// An empty ClientID is given an assigned one.
    pub zero_length_client_id: bool,
    /// Will QoS 0 and 2 are accepted besides 1.
    pub any_will_qos: bool,
}

/// What a success CONNACK announces: Session Present, the broker's fixed
/// properties, and the identifier assigned to an empty ClientID.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ConnackInfo<'a> {
    pub session_present: bool,
    /// The Assigned Client Identifier (MQTT 5 property 0x12,
    /// MQTT-3.2.2-16): the ClientID given to a CONNECT that sent none.
    pub assigned_client_id: Option<&'a [u8]>,
    /// The Session Expiry Interval the broker uses, when it is not the
    /// client's (MQTT 5 property 0x11).
    pub session_expiry: Option<u32>,
    /// The Keep Alive the broker uses, when it is not the client's (MQTT 5
    /// Server Keep Alive, property 0x13).
    pub server_keep_alive: Option<u16>,
}

/// Whether a CONNECT with an empty ClientID is served: with `allowed`
/// (`allow_zero_length_clientid`, true unless the listener says
/// otherwise), an MQTT 5 client is assigned an identifier (MQTT-3.1.3-6,
/// MQTT-3.1.3-7) and an MQTT 3.1.1 client needs Clean Session 1 (3.1.1
/// MQTT-3.1.3-8). Otherwise it is refused with Client Identifier not valid
/// (0x85; MQTT 3.1.1 return code 2, Identifier rejected).
pub fn check_client_id(
    version: Version,
    clean_start: bool,
    allowed: bool,
    peer_maximum: u32,
) -> Result<(), Error> {
    if allowed && (version == Version::V5 || clean_start) {
        return Ok(());
    }
    #[cfg(feature = "mutants")]
    let reason = crate::mutant::client_id_reason(version, true, 0x85);
    #[cfg(not(feature = "mutants"))]
    let reason = 0x85;
    Err(Error {
        reason,
        peer_maximum: Some(peer_maximum),
        ..unsupported(if allowed {
            "ZeroLengthClientIdWithoutCleanSession"
        } else {
            "ExplicitClientIdRequired"
        })
    })
}

/// The refusal of a CONNECT whose success CONNACK would exceed the
/// client's Maximum Packet Size (MQTT-3.1.2-24): Packet too large.
#[must_use]
pub fn connack_too_large(peer_maximum: u32) -> Error {
    Error {
        reason: 0x95,
        peer_maximum: Some(peer_maximum),
        ..oversized("ConnackTooLarge")
    }
}

/// The refusal of an MQTT 3.1.1 CONNECT whose Keep Alive is above
/// `max_keepalive`, or 0 while it is set: Identifier rejected (return code
/// 2), as Mosquitto refuses it (MQTT 3.1.1 has no means to tell the client
/// another Keep Alive).
#[must_use]
pub fn keep_alive_rejected(peer_maximum: u32) -> Error {
    Error {
        reason: 0x85,
        peer_maximum: Some(peer_maximum),
        ..unsupported("KeepAliveAboveMaximum")
    }
}

/// The refusal of a CONNECT for which no identifier could be assigned:
/// Server unavailable (MQTT 3.1.1 return code 3).
#[must_use]
pub fn client_id_unassigned(peer_maximum: u32) -> Error {
    Error {
        reason: 0x88,
        peer_maximum: Some(peer_maximum),
        ..unsupported("ClientIdNotAssigned")
    }
}

/// The success CONNACK of `info`. Without an assigned identifier nor a
/// value of the broker's it is the frame of `encode_frame_bytes`; with
/// them, MQTT 5 carries them after the broker's fixed properties (MQTT
/// 3.1.1 has no property).
pub fn encode_connack(version: Version, info: &ConnackInfo<'_>) -> Result<FrameBytes, Error> {
    let frame = OutboundFrame::Connack {
        session_present: info.session_present,
    };
    if version != Version::V5
        || (info.assigned_client_id.is_none()
            && info.session_expiry.is_none()
            && info.server_keep_alive.is_none())
    {
        return encode_frame_bytes(version, frame);
    }
    let fixed = connack_properties(info);
    let assigned = info.assigned_client_id.unwrap_or_default();
    let assigned_len = u16::try_from(assigned.len()).map_err(|_| oversized("ClientIdTooLarge"))?;
    // The fixed properties without their length byte, then 0x11, 0x13 and
    // 0x12.
    let properties = fixed.len() - 1
        + info.session_expiry.map_or(0, |_| 5)
        + info.server_keep_alive.map_or(0, |_| 3)
        + info.assigned_client_id.map_or(0, |id| 3 + id.len());
    // `wire_size` counts one byte before the length: the flags and reason
    // take that byte and one more.
    let remaining = 1 + wire_size(properties);
    let mut bytes = FrameBytes::try_with_capacity(wire_size(remaining))
        .map_err(|_| oversized("ConnackTooLarge"))?;
    bytes.push(0x20);
    push_varint_frame(&mut bytes, remaining);
    bytes.push(connack_flags(info.session_present));
    bytes.push(connack_success_reason());
    push_varint_frame(&mut bytes, properties);
    bytes.extend_from_slice(&fixed[1..]);
    if let Some(expiry) = info.session_expiry {
        bytes.push(0x11);
        bytes.extend_from_slice(&expiry.to_be_bytes());
    }
    if let Some(keep_alive) = info.server_keep_alive {
        bytes.push(0x13);
        bytes.extend_from_slice(&keep_alive.to_be_bytes());
    }
    if info.assigned_client_id.is_some() {
        bytes.push(0x12);
        bytes.extend_from_slice(&assigned_len.to_be_bytes());
        bytes.extend_from_slice(assigned);
    }
    Ok(bytes)
}

/// The wire size of the success CONNACK of `info`.
pub fn connack_wire_size(version: Version, info: &ConnackInfo<'_>) -> Result<usize, Error> {
    encode_connack(version, info).map(|bytes| bytes.as_slice().len())
}

/// The length of the MQTT 5 success CONNACK's properties, their own length
/// byte included.
const CONNACK_PROPERTIES: usize = 20;

/// The properties of an MQTT 5 success CONNACK, preceded by their length:
/// Receive Maximum, Maximum Packet Size, Retain Available, Topic Alias
/// Maximum, Wildcard Subscription Available, Subscription Identifiers
/// Available, Shared Subscription Available.
fn connack_properties(info: &ConnackInfo<'_>) -> [u8; CONNACK_PROPERTIES] {
    let _ = info;
    let [high, low] = crate::DEFAULT_RECEIVE_MAXIMUM.to_be_bytes();
    let [alias_high, alias_low] = crate::topic_aliases::DEFAULT.to_be_bytes();
    [
        19,
        0x21,
        high,
        low,
        0x27,
        ANNOUNCED[0],
        ANNOUNCED[1],
        ANNOUNCED[2],
        ANNOUNCED[3],
        0x25,
        1,
        0x22,
        alias_high,
        alias_low,
        0x28,
        1,
        0x29,
        1,
        0x2a,
        1,
    ]
}

/// The Connect Acknowledge Flags of an MQTT 5 success CONNACK: bit 0 is
/// Session Present, bits 7-1 are reserved (MQTT-3.2.2-1).
fn connack_flags(session_present: bool) -> u8 {
    #[cfg(feature = "mutants")]
    if session_present
        && crate::mutant::active(crate::mutant::Mutant::ConnackSessionPresentReservedBit)
    {
        return 0x03;
    }
    u8::from(session_present)
}

/// The Reason Code of an MQTT 5 success CONNACK (MQTT-3.1.4-5).
fn connack_success_reason() -> u8 {
    #[cfg(feature = "mutants")]
    if crate::mutant::active(crate::mutant::Mutant::ConnackSuccessReasonNonzero) {
        return 0x80;
    }
    0
}

fn legacy_connack_refusal(reason: u8) -> Vec<u8> {
    let code = match reason {
        #[cfg(feature = "mutants")]
        0x84 if crate::mutant::active(crate::mutant::Mutant::LegacyUnacceptableLevelCode) => 3,
        0x84 => 1, // Unacceptable protocol version.
        0x85 => 2, // Identifier rejected.
        0x86 => 4, // Bad username or password.
        0x87 => 5, // Not authorized.
        // Server unavailable: 0x88 itself, and every refusal MQTT 3.1.1
        // has no code of its own for (0x80, 0x97 among them).
        _ => 3,
    };
    #[cfg(feature = "mutants")]
    if crate::mutant::active(crate::mutant::Mutant::LegacyRefusalSessionPresent) {
        return vec![0x20, 2, 1, code];
    }
    vec![0x20, 2, 0, code]
}

/// The lifecycle runtime uses this bounded control frame before physical close.
/// The Maximum Packet Size the CONNACK announces. It is a promise that no
/// packet within it is refused for its size, so it follows the payload
/// limit, not the larger frame the transport reads: the PUBLISH with the
/// least overhead (one-byte topic, QoS 0, no property) spends eight bytes
/// around its payload once the Remaining Length takes three. A client that
/// honours it never sends a payload over the limit. The transport still
/// reads frames up to its own bound, which a CONNECT with a large Will
/// needs before any announcement; the runtime refuses every later MQTT 5
/// packet larger than the announcement.
pub const ANNOUNCED_PACKET_BYTES: u32 = 1_048_576 + 8;
const ANNOUNCED: [u8; 4] = ANNOUNCED_PACKET_BYTES.to_be_bytes();

/// An MQTT 5 success CONNACK as `encode_frame_bytes` or `encode_connack`
/// writes it (the fixed properties first, then any Session Expiry
/// Interval, Server Keep Alive or Assigned Client Identifier, with lengths
/// of any size), announcing `receive_maximum` (`max_inflight_messages`),
/// `max_packet` (`max_packet_size`) and `max_topic_alias` instead of the
/// broker's defaults; `None` for any other frame.
#[must_use]
pub fn announcing(
    bytes: &[u8],
    receive_maximum: u16,
    max_packet: u32,
    max_topic_alias: u16,
) -> Option<crate::FrameBytes> {
    // The fixed header and its Remaining Length, the flags, the reason
    // (success), the properties' length, Receive Maximum (3 bytes), Maximum
    // Packet Size (5), Retain Available (2), then Topic Alias Maximum:
    // identifier and two bytes.
    if bytes.first() != Some(&0x20) {
        return None;
    }
    let flags = 1 + leading_varint_bytes(bytes.get(1..)?)?;
    let properties = flags + 2 + leading_varint_bytes(bytes.get(flags + 2..)?)?;
    let at = properties + 3;
    let alias = at + 7;
    if bytes.get(flags + 1) != Some(&0)
        || bytes.get(properties) != Some(&0x21)
        || bytes.get(at) != Some(&0x27)
        || bytes.get(alias) != Some(&0x22)
        || bytes.len() < alias + 3
    {
        return None;
    }
    let mut copy = crate::FrameBytes::from_slice(bytes);
    copy.as_mut_slice()[properties + 1..at].copy_from_slice(&receive_maximum.to_be_bytes());
    copy.as_mut_slice()[at + 1..at + 5].copy_from_slice(&max_packet.to_be_bytes());
    copy.as_mut_slice()[alias + 1..alias + 3].copy_from_slice(&max_topic_alias.to_be_bytes());
    Some(copy)
}

/// The number of bytes of the Variable Byte Integer at the start of
/// `bytes`.
fn leading_varint_bytes(bytes: &[u8]) -> Option<usize> {
    bytes
        .iter()
        .take(4)
        .position(|byte| byte & 0x80 == 0)
        .map(|last| last + 1)
}

/// The size of a packet on the wire: its first byte, the bytes of its
/// Remaining Length and its body. Saturates at `usize::MAX` above the
/// MQTT 4-byte Variable Byte Integer ceiling rather than overflowing.
#[must_use]
pub const fn wire_size(remaining: usize) -> usize {
    let length = if remaining < 128 {
        1
    } else if remaining < 16_384 {
        2
    } else if remaining < 2_097_152 {
        3
    } else {
        4
    };
    remaining.saturating_add(1 + length)
}

pub fn disconnect_reason(reason: u8) -> Vec<u8> {
    #[cfg(feature = "mutants")]
    {
        let mut bytes = vec![0xe0, 2, reason, 0];
        if crate::mutant::insert_property(&crate::mutant::DISCONNECT_DIAGNOSTICS, &mut bytes, 3) {
            return bytes;
        }
    }
    vec![0xe0, 2, reason, 0]
}

/// A filter of a SUBSCRIBE or UNSUBSCRIBE, as its packet carries it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Filter<'a> {
    pub text: &'a [u8],
    pub separators: usize,
    pub qos: Qos,
    pub options: SubscriptionOptions,
}

impl<'a> Filter<'a> {
    const EMPTY: Self = Self {
        text: &[],
        separators: 0,
        qos: Qos::AtMostOnce,
        options: SubscriptionOptions::DEFAULT,
    };
}

/// Up to [`MAX_FILTERS`] borrowed filters in one core request unit, stored on
/// the stack without allocating.
struct FilterUnit<'a> {
    items: [Filter<'a>; MAX_FILTERS],
    len: usize,
}

impl<'a> FilterUnit<'a> {
    const fn new() -> Self {
        Self {
            items: [Filter::EMPTY; MAX_FILTERS],
            len: 0,
        }
    }

    fn push(&mut self, filter: Filter<'a>) {
        self.items[self.len] = filter;
        self.len += 1;
    }

    fn as_slice(&self) -> &[Filter<'a>] {
        &self.items[..self.len]
    }
}

/// Reads one SUBSCRIBE or UNSUBSCRIBE filter entry from the start of `body`,
/// returning the validated [`Filter`] and the number of bytes consumed.
pub fn read_filter<'a>(
    version: Version,
    unsubscribe: bool,
    body: &'a [u8],
) -> Result<(Filter<'a>, usize), Error> {
    let mut input = Cursor::new(body);
    let filter = Filter::read(version, unsubscribe, &mut input)?;
    Ok((filter, input.at))
}

impl<'a> Filter<'a> {
    fn read(version: Version, unsubscribe: bool, input: &mut Cursor<'a>) -> Result<Self, Error> {
        #[cfg(feature = "mutants")]
        let text = if crate::mutant::filter_utf8_unchecked(version, unsubscribe) {
            input.binary()?
        } else {
            input.string()?
        };
        #[cfg(not(feature = "mutants"))]
        let text = input.string()?;
        let (shared, separators) = filter(version, text)?;
        if unsubscribe {
            return Ok(Self {
                text,
                separators,
                qos: Qos::AtLeastOnce,
                options: SubscriptionOptions::DEFAULT,
            });
        }
        let options = input.byte()?;
        #[cfg(feature = "mutants")]
        let options = if version == Version::V5
            && options & 0xc0 != 0
            && crate::mutant::active(crate::mutant::Mutant::SubscribeReservedOptionBitsAccepted)
        {
            options & !0xc0
        } else {
            options
        };
        let reserved = if version == Version::V311 {
            options & !3
        } else {
            options & 0xc0
        };
        if reserved != 0 {
            return Err(malformed("ReservedSubscriptionOptionBits"));
        }
        #[cfg(feature = "mutants")]
        let options = crate::mutant::retain_handling(version, options);
        #[cfg(feature = "mutants")]
        let options = if version == Version::V5
            && options & 4 != 0
            && crate::mutant::active(crate::mutant::Mutant::NoLocalIgnored)
        {
            options & !4
        } else {
            options
        };
        #[cfg(feature = "mutants")]
        let shared_no_local = shared
            && options & 4 != 0
            && !crate::mutant::active(crate::mutant::Mutant::SharedNoLocalAccepted);
        #[cfg(not(feature = "mutants"))]
        let shared_no_local = shared && options & 4 != 0;
        if options & 3 == 3 || (options >> 4) & 3 == 3 || shared_no_local {
            return Err(protocol("InvalidSubscriptionOptions"));
        }
        Ok(Self {
            text,
            separators,
            qos: Qos::from_wire(options & 3).ok_or_else(|| protocol("InvalidSubscriptionQos"))?,
            options: SubscriptionOptions::from_bits(options & !3)
                .ok_or_else(|| protocol("InvalidSubscriptionOptions"))?,
        })
    }

    fn storable(&self, longest: usize) -> bool {
        self.text.len() <= longest && self.separators <= MAX_SEPARATORS
    }
}

/// What a filter of more levels than a store keeps is answered, which holds
/// no subscription and can hold none, and one longer than a SUBSCRIBE may
/// carry: a limit of the broker for every client (0x97), not a filter that
/// this one may not use (0x8F).
fn unstorable(version: Version, unsubscribe: bool) -> u8 {
    #[cfg(feature = "mutants")]
    if !unsubscribe
        && version == Version::V311
        && crate::mutant::active(crate::mutant::Mutant::SubackV311UnstorableCode)
    {
        return 0x97;
    }
    match (unsubscribe, version) {
        (false, Version::V5) => 0x97,
        (false, Version::V311) => 0x80,
        (true, _) => 0x11,
    }
}

/// No Local and Retain As Published, for the filters of a bridge.
const BRIDGE_OPTIONS: SubscriptionOptions = match SubscriptionOptions::from_bits(4 | 8) {
    Some(options) => options,
    None => SubscriptionOptions::DEFAULT,
};

/// The request of the core for the filters of `unit`, `MAX_FILTERS` at most:
/// each has the identifier of the packet.
#[cfg_attr(not(feature = "mutants"), expect(unused_variables))]
fn unit_request(
    version: Version,
    packet_id: InboundPacketId,
    unsubscribe: bool,
    unit: &[Filter<'_>],
    identifier: Option<SubscriptionId>,
    longest: usize,
    bridge: bool,
) -> Result<InboundPacket, Error> {
    if unsubscribe {
        let mut filters = Vec::with_capacity(unit.len());
        for Filter { text, .. } in unit {
            #[cfg(feature = "mutants")]
            let generalized = crate::mutant::unsubscribe_filter(version, text);
            #[cfg(feature = "mutants")]
            let text = &generalized.as_deref().unwrap_or(text);
            filters.push(
                SharedBytes::copy_from(text, longest).map_err(|_| oversized("FilterTooLarge"))?,
            );
        }
        return Ok(InboundPacket::Unsubscribe {
            packet_id,
            filters: FilterList::copy_from(&filters).map_err(|_| oversized("TooManyFilters"))?,
        });
    }
    let mut filters = Vec::with_capacity(unit.len());
    for filter in unit {
        filters.push(SubscriptionFilter {
            filter: SharedBytes::copy_from(filter.text, longest)
                .map_err(|_| oversized("FilterTooLarge"))?,
            qos: filter.qos,
            options: if bridge {
                BRIDGE_OPTIONS
            } else {
                filter.options
            },
            identifier,
        });
    }
    Ok(InboundPacket::Subscribe {
        packet_id,
        filters: FilterList::copy_from(&filters).map_err(|_| oversized("TooManyFilters"))?,
        denied: 0,
    })
}

/// Validates a SUBSCRIBE or UNSUBSCRIBE body without copying filter bytes into
/// `SharedBytes`, passing up to `MAX_FILTERS` leading storable filters to
/// `on_unit` and returning its [`FilterRequests`] cursor and leading count.
pub fn valid_subscribe_with<'a>(
    version: Version,
    body: &'a [u8],
    unsubscribe: bool,
    bounds: Bounds,
    mut on_unit: impl FnMut(Filter<'a>),
) -> Result<(FilterRequests, usize), Error> {
    let mut input = Cursor::new(body);
    let packet_id = identifier(&mut input)?;
    let props = versioned_properties(
        version,
        &mut input,
        if unsubscribe {
            Context::Unsubscribe
        } else {
            Context::Subscribe
        },
    )?;
    #[cfg(feature = "mutants")]
    let empty_accepted =
        input.is_empty() && crate::mutant::empty_list_accepted(version, unsubscribe);
    #[cfg(not(feature = "mutants"))]
    let empty_accepted = false;
    if input.is_empty() && !empty_accepted {
        return Err(protocol("EmptySubscriptionList"));
    }
    let outside = props.unsupported;
    // An UNSUBSCRIBE may name a filter longer than a SUBSCRIBE may carry,
    // stored under a larger bound, and one of the client behind any number of
    // others.
    let (longest, to_core) = if unsubscribe {
        (MAX_TOPIC_BYTES, usize::MAX)
    } else {
        (bounds.max_topic, bounds.max_filters)
    };
    // Every filter is checked before the first is served; the first ones
    // alone are kept, for the ordinary case.
    let mut requests = FilterRequests {
        packet_id,
        unsubscribe,
        filters: 0,
        identifier: props.subscription_id,
        version,
        bridge: bounds.bridge,
        longest,
        to_core,
        at: input.at,
    };
    let mut unit_len = 0usize;
    while !input.is_empty() {
        let filter = Filter::read(version, unsubscribe, &mut input)?;
        requests.filters += 1;
        if unit_len < MAX_FILTERS.min(to_core) && filter.storable(longest) {
            on_unit(filter);
            unit_len += 1;
        }
    }
    if outside {
        return Err(unsupported("SubscriptionOptionsOutsideProfile"));
    }
    Ok((requests, unit_len))
}

fn subscribe(
    version: Version,
    body: &[u8],
    unsubscribe: bool,
    bounds: Bounds,
) -> Result<Packet, Error> {
    let mut unit = FilterUnit::new();
    let (requests, unit_len) =
        valid_subscribe_with(version, body, unsubscribe, bounds, |f| unit.push(f))?;
    // An empty list, read by a mutant alone, is answered with no code.
    if unit_len == 0 || unit_len < requests.filters {
        return Ok(Packet::Requests(requests));
    }
    // The ordinary case: one request the core takes as it is.
    unit_request(
        requests.version,
        requests.packet_id,
        requests.unsubscribe,
        unit.as_slice(),
        requests.identifier,
        requests.longest,
        requests.bridge,
    )
    .map(Packet::Core)
}

/// What this packet acknowledges, and its reason, if it is a PUBACK, a PUBREC or
/// a PUBCOMP of the protocol.
#[must_use]
pub fn acknowledgement(
    version: Version,
    first: u8,
    body: &[u8],
) -> Option<(Acknowledgement, OutboundPacketId, u8)> {
    let (said, parsed) = match first {
        0x40 => (Acknowledgement::Puback, puback_fields(version, body)),
        0x50 => (
            Acknowledgement::Pubrec,
            qos2_ack_fields(version, Qos2Ack::Pubrec, body),
        ),
        0x70 => (
            Acknowledgement::Pubcomp,
            qos2_ack_fields(version, Qos2Ack::Pubcomp, body),
        ),
        _ => return None,
    };
    let (packet_id, reason) = parsed.ok()?;
    Some((said, packet_id, reason))
}

fn puback_fields(version: Version, body: &[u8]) -> Result<(OutboundPacketId, u8), Error> {
    let mut input = Cursor::new(body);
    let packet_id =
        OutboundPacketId::new(input.u16()?).ok_or_else(|| protocol("ZeroPacketIdentifier"))?;
    if version == Version::V311 {
        input.end()?;
        return Ok((packet_id, 0));
    }
    let reason = if input.is_empty() { 0 } else { input.byte()? };
    if !Acknowledgement::Puback.accepts(reason) {
        return Err(protocol("InvalidPubackReason"));
    }
    if !input.is_empty() {
        properties(&mut input, Context::Acknowledge)?;
    }
    input.end()?;
    Ok((packet_id, reason))
}

fn puback(version: Version, body: &[u8]) -> Result<Packet, Error> {
    let (packet_id, reason) = puback_fields(version, body)?;
    Ok(Packet::Core(InboundPacket::Puback { packet_id, reason }))
}

fn qos2_ack_fields(
    version: Version,
    kind: Qos2Ack,
    body: &[u8],
) -> Result<(OutboundPacketId, u8), Error> {
    let mut input = Cursor::new(body);
    let packet_id =
        OutboundPacketId::new(input.u16()?).ok_or_else(|| protocol("ZeroPacketIdentifier"))?;
    let reason = if version == Version::V311 || input.is_empty() {
        0
    } else {
        input.byte()?
    };
    if !kind.accepts(reason) {
        return Err(protocol("InvalidQos2AckReason"));
    }
    if version == Version::V5 && !input.is_empty() {
        properties(&mut input, Context::Acknowledge)?;
    }
    input.end()?;
    Ok((packet_id, reason))
}

fn qos2_ack(version: Version, kind: Qos2Ack, body: &[u8]) -> Result<Packet, Error> {
    let (packet_id, reason) = qos2_ack_fields(version, kind, body)?;
    Ok(Packet::Core(InboundPacket::Qos2Ack {
        kind,
        packet_id,
        reason,
    }))
}

/// Decode a complete packet body the decoder may keep. A PUBLISH payload
/// shares the frame's allocation where `ValidPublish::shares_frame` allows
/// it, and the frame is taken only on success: after an error `body` is
/// unchanged. Any other packet is decoded as `decode_for_with` does.
pub fn decode_frame(
    version: Version,
    first: u8,
    body: &mut FrameBytes,
    bounds: Bounds,
    topic_cache: Option<&mut TopicCache>,
    aliases: Option<&mut dyn Aliases>,
) -> Result<Packet, Error> {
    let FrameBytes::Heap(frame) = body else {
        return decode_for_with(version, first, body, bounds, topic_cache, aliases);
    };
    if first >> 4 != 3 {
        return decode_for_with(version, first, frame, bounds, topic_cache, aliases);
    }
    frame_admitted(first, frame.len(), bounds)?;
    let valid = valid_publish(version, first, frame, bounds, topic_cache, aliases)?;
    #[cfg(feature = "mutants")]
    if valid.reused_identifier_dropped(version) {
        return Ok(Packet::Core(InboundPacket::Pingreq));
    }
    // Checked before the frame is taken, so that no refusal empties it
    // (`valid_publish` refuses this already; this keeps the promise if it
    // ever stops to).
    if frame.len() - valid.payload_start > bounds.max_payload {
        return Err(oversized("PayloadTooLarge"));
    }
    let payload = if valid.shares_frame(frame.len()) {
        SharedBytes::tail_of(
            std::mem::take(frame),
            valid.payload_start,
            bounds.max_payload,
        )
    } else {
        SharedBytes::copy_from(&frame[valid.payload_start..], bounds.max_payload)
    }
    .map_err(|_| oversized("PayloadTooLarge"))?;
    Ok(valid.with_payload(payload))
}

/// The flags of `first` and a body of `len` bytes fit a packet of the
/// broker's bounds.
fn frame_admitted(first: u8, len: usize, bounds: Bounds) -> Result<(), Error> {
    flags(first)?;
    if len > 268_435_455 {
        return Err(oversized("PacketTooLarge"));
    }
    let variable = if len < 128 {
        1
    } else if len < 16_384 {
        2
    } else if len < 2_097_152 {
        3
    } else {
        4
    };
    if len
        .checked_add(variable + 1)
        .is_none_or(|n| n > bounds.max_packet)
    {
        return Err(oversized("PacketTooLarge"));
    }
    Ok(())
}

/// Whether a complete packet decodes, as `decode_frame` says it, without taking
/// or copying the payload of a PUBLISH.
pub fn well_formed(
    version: Version,
    first: u8,
    body: &[u8],
    bounds: Bounds,
    aliases: &mut TopicAliases,
) -> Result<(), Error> {
    if first >> 4 != 3 {
        return decode_for(version, first, body, bounds).map(drop);
    }
    frame_admitted(first, body.len(), bounds)?;
    let valid = valid_publish(version, first, body, bounds, None, Some(aliases))?;
    if body.len() - valid.payload_start > bounds.max_payload {
        return Err(oversized("PayloadTooLarge"));
    }
    Ok(())
}

/// Decode a complete packet body. No application-owned bytes are copied
/// until field and profile validation have completed.
pub fn decode(first: u8, body: &[u8], bounds: Bounds) -> Result<Packet, Error> {
    decode_for(Version::V5, first, body, bounds)
}

pub fn decode_for(
    version: Version,
    first: u8,
    body: &[u8],
    bounds: Bounds,
) -> Result<Packet, Error> {
    decode_for_with(version, first, body, bounds, None, None)
}

/// `decode_for` with the topics seen of late, and those that the client of the
/// connection has given an alias: without the last, it may give none.
pub fn decode_for_with(
    version: Version,
    first: u8,
    body: &[u8],
    bounds: Bounds,
    topic_cache: Option<&mut TopicCache>,
    aliases: Option<&mut dyn Aliases>,
) -> Result<Packet, Error> {
    frame_admitted(first, body.len(), bounds)?;
    match first >> 4 {
        1 => client_connect(body, bounds).map(Packet::Connect),
        3 => publish(version, first, body, bounds, topic_cache, aliases),
        4 => puback(version, body),
        5 => qos2_ack(version, Qos2Ack::Pubrec, body),
        6 => pubrel(version, body),
        7 => qos2_ack(version, Qos2Ack::Pubcomp, body),
        8 => subscribe(version, body, false, bounds),
        10 => subscribe(version, body, true, bounds),
        12 if body.is_empty() => Ok(Packet::Core(InboundPacket::Pingreq)),
        #[cfg(feature = "mutants")]
        12 if version == Version::V311
            && crate::mutant::active(crate::mutant::Mutant::LegacyPingreqPayloadAccepted) =>
        {
            Ok(Packet::Core(InboundPacket::Pingreq))
        }
        12 => Err(malformed("PingreqPayload")),
        14 if version == Version::V311 && !body.is_empty() => Err(malformed("DisconnectPayload")),
        #[cfg(feature = "mutants")]
        14 if version == Version::V311
            && crate::mutant::active(crate::mutant::Mutant::LegacyDisconnectKeepsWill) =>
        {
            disconnect(body).map(|packet| match packet {
                Packet::Disconnect { expiry, .. } => Packet::Disconnect {
                    expiry,
                    publish_will: true,
                },
                other => other,
            })
        }
        #[cfg(feature = "mutants")]
        14 if version == Version::V5
            && body.first().is_none_or(|reason| *reason == 0)
            && crate::mutant::active(crate::mutant::Mutant::DisconnectKeepsWill) =>
        {
            disconnect(body).map(|packet| match packet {
                Packet::Disconnect { expiry, .. } => Packet::Disconnect {
                    expiry,
                    publish_will: true,
                },
                other => other,
            })
        }
        14 => disconnect(body),
        15 if version == Version::V5 => {
            let mut input = Cursor::new(body);
            let reason = if input.is_empty() { 0 } else { input.byte()? };
            if !matches!(reason, 0 | 0x18 | 0x19) {
                return Err(protocol("InvalidAuthReason"));
            }
            if !input.is_empty() {
                properties(&mut input, Context::Auth)?;
            }
            input.end()?;
            Err(protocol("AuthenticationNotNegotiated"))
        }
        _ => Err(protocol("UnexpectedClientPacketType")),
    }
}

/// Encode only frames the pure core can authorize. The transport must still
/// compare the result with the peer's Maximum Packet Size before writing.
pub fn encode(frame: OutboundFrame) -> Result<Vec<u8>, Error> {
    let ack = |first: u8, packet_id: InboundPacketId, reason: AckReason| {
        let reason = match reason {
            AckReason::Success => 0,
            AckReason::PacketIdentifierNotFound => 0x92,
            AckReason::QuotaExceeded | AckReason::OverSizeLimit => 0x97,
            AckReason::ImplementationSpecificError => 0x83,
            AckReason::NotAuthorized => 0x87,
        };
        if (first == 0x70 && !matches!(reason, 0 | 0x92)) || (first == 0x50 && reason == 0x92) {
            return Err(protocol("InvalidOutboundAckReason"));
        }
        let id = packet_id.get().to_be_bytes();
        Ok(if reason == 0 {
            vec![first, 2, id[0], id[1]]
        } else {
            vec![first, 3, id[0], id[1], reason]
        })
    };
    match frame {
        OutboundFrame::Suback { packet_id, results }
        | OutboundFrame::Unsuback { packet_id, results } => {
            let codes = results
                .as_slice()
                .filter(|v| !v.is_empty())
                .ok_or_else(|| protocol("InvalidFilterResults"))?;
            let sub = matches!(frame, OutboundFrame::Suback { .. });
            if codes.iter().any(|code| {
                if sub {
                    !matches!(
                        code,
                        0 | 1 | 2 | 0x80 | 0x83 | 0x87 | 0x8f | 0x91 | 0x97 | 0x9e | 0xa1 | 0xa2
                    )
                } else {
                    !matches!(code, 0 | 0x11 | 0x80 | 0x83 | 0x87 | 0x8f | 0x91)
                }
            }) {
                return Err(protocol("InvalidFilterReason"));
            }
            #[cfg(feature = "mutants")]
            let [high, low] =
                crate::mutant::ack_identifier(Version::V5, !sub, packet_id.get()).to_be_bytes();
            #[cfg(not(feature = "mutants"))]
            let [high, low] = packet_id.get().to_be_bytes();
            let mut bytes = vec![
                if sub { 0x90 } else { 0xb0 },
                (3 + codes.len()) as u8,
                high,
                low,
                0,
            ];
            bytes.extend_from_slice(codes);
            #[cfg(feature = "mutants")]
            if sub
                && codes.len() > 1
                && crate::mutant::active(crate::mutant::Mutant::SubackCodeDropped)
            {
                bytes.pop();
                bytes[1] -= 1;
            }
            #[cfg(feature = "mutants")]
            if !sub
                && codes.len() > 1
                && crate::mutant::active(crate::mutant::Mutant::UnsubackCodesReversed)
            {
                bytes[5..].reverse();
            }
            #[cfg(feature = "mutants")]
            if !sub
                && codes.contains(&0x11)
                && crate::mutant::active(crate::mutant::Mutant::UnsubackSubscribeCode)
            {
                for code in &mut bytes[5..] {
                    if *code == 0x11 {
                        *code = 0x01;
                    }
                }
            }
            #[cfg(feature = "mutants")]
            if sub
                && codes.len() > 1
                && crate::mutant::active(crate::mutant::Mutant::SubackCodesReversed)
            {
                bytes[5..].reverse();
            }
            #[cfg(feature = "mutants")]
            if sub
                && codes.contains(&1)
                && crate::mutant::active(crate::mutant::Mutant::SubackUnsubackCode)
            {
                for code in &mut bytes[5..] {
                    if *code == 0x01 {
                        *code = 0x11;
                    }
                }
            }
            #[cfg(feature = "mutants")]
            if !sub && crate::mutant::active(crate::mutant::Mutant::UnsubackWrittenAsSuback) {
                bytes[0] = 0x90;
            }
            #[cfg(feature = "mutants")]
            if sub && crate::mutant::active(crate::mutant::Mutant::SubackWrittenAsUnsuback) {
                bytes[0] = 0xb0;
            }
            #[cfg(feature = "mutants")]
            if sub
                && codes.iter().any(|code| matches!(code, 1 | 2))
                && crate::mutant::active(crate::mutant::Mutant::SubackGrantedUnderstated)
            {
                for code in &mut bytes[5..] {
                    if matches!(*code, 1 | 2) {
                        *code -= 1;
                    }
                }
            }
            #[cfg(feature = "mutants")]
            if codes.len() > 1
                && crate::mutant::active(if sub {
                    crate::mutant::Mutant::SubackSplit
                } else {
                    crate::mutant::Mutant::UnsubackSplit
                })
            {
                return Ok(crate::mutant::split_filter_ack(&bytes, 5));
            }
            Ok(bytes)
        }
        OutboundFrame::Puback { packet_id, reason } => {
            let [high, low] = packet_id.get().to_be_bytes();
            if reason.to_wire() == 0 {
                Ok(vec![0x40, 2, high, low])
            } else {
                Ok(vec![0x40, 3, high, low, reason.to_wire()])
            }
        }
        OutboundFrame::Connack { session_present } => {
            let mut bytes = vec![0x20, (2 + CONNACK_PROPERTIES) as u8];
            bytes.extend_from_slice(&[u8::from(session_present), 0]);
            bytes.extend_from_slice(&connack_properties(&ConnackInfo {
                session_present,
                assigned_client_id: None,
                session_expiry: None,
                server_keep_alive: None,
            }));
            Ok(bytes)
        }
        OutboundFrame::Pubrec { packet_id, reason } => ack(0x50, packet_id, reason),
        OutboundFrame::Pubcomp { packet_id, reason } => ack(0x70, packet_id, reason),
        OutboundFrame::Pubrel { packet_id } => {
            let [high, low] = packet_id.get().to_be_bytes();
            Ok(vec![0x62, 2, high, low])
        }
        OutboundFrame::Pingresp => Ok(vec![0xd0, 0]),
    }
}

pub fn encode_for(version: Version, frame: OutboundFrame) -> Result<Vec<u8>, Error> {
    encode_frame_bytes(version, frame).map(|bytes| bytes.as_slice().to_vec())
}

/// Encodes a core-authorized control frame directly into an inline
/// [`crate::FrameBytes`] buffer with zero heap allocation.
pub fn encode_frame_bytes(
    version: Version,
    frame: OutboundFrame,
) -> Result<crate::FrameBytes, Error> {
    let ack = |first: u8, packet_id: InboundPacketId, reason: AckReason| {
        let reason = match reason {
            AckReason::Success => 0,
            AckReason::PacketIdentifierNotFound => 0x92,
            AckReason::QuotaExceeded | AckReason::OverSizeLimit => 0x97,
            AckReason::ImplementationSpecificError => 0x83,
            AckReason::NotAuthorized => 0x87,
        };
        if (first == 0x70 && !matches!(reason, 0 | 0x92)) || (first == 0x50 && reason == 0x92) {
            return Err(protocol("InvalidOutboundAckReason"));
        }
        #[cfg(feature = "mutants")]
        let reason = if first == 0x50
            && reason == 0x97
            && crate::mutant::active(crate::mutant::Mutant::PubrecQuotaCode)
        {
            0x93
        } else if first == 0x70
            && reason == 0x92
            && crate::mutant::active(crate::mutant::Mutant::PubcompNotFoundCode)
        {
            0x80
        } else {
            reason
        };
        #[cfg(feature = "mutants")]
        let id =
            crate::mutant::inbound_ack_identifier(version, first, packet_id.get()).to_be_bytes();
        #[cfg(not(feature = "mutants"))]
        let id = packet_id.get().to_be_bytes();
        #[cfg(feature = "mutants")]
        let first = if first == 0x50
            && version == Version::V5
            && crate::mutant::active(crate::mutant::Mutant::PubrecAsPuback)
        {
            0x40
        } else {
            first
        };
        Ok(if reason == 0 {
            FrameBytes::from_slice(&[first, 2, id[0], id[1]])
        } else {
            FrameBytes::from_slice(&[first, 3, id[0], id[1], reason])
        })
    };
    #[cfg(feature = "mutants")]
    if let Some(bytes) = crate::mutant::control_frame(version, frame) {
        return Ok(FrameBytes::from(bytes));
    }
    if version == Version::V5 {
        return match frame {
            OutboundFrame::Puback { packet_id, reason } => {
                #[cfg(feature = "mutants")]
                let [high, low] =
                    crate::mutant::inbound_ack_identifier(version, 0x40, packet_id.get())
                        .to_be_bytes();
                #[cfg(not(feature = "mutants"))]
                let [high, low] = packet_id.get().to_be_bytes();
                let code = reason.to_wire();
                #[cfg(feature = "mutants")]
                let code = if code == 0x10
                    && crate::mutant::active(crate::mutant::Mutant::PubackReasonNotPuback)
                {
                    0x92
                } else {
                    code
                };
                if code == 0 {
                    Ok(FrameBytes::from_slice(&[0x40, 2, high, low]))
                } else {
                    Ok(FrameBytes::from_slice(&[0x40, 3, high, low, code]))
                }
            }
            OutboundFrame::Pubrec { packet_id, reason } => ack(0x50, packet_id, reason),
            OutboundFrame::Pubcomp { packet_id, reason } => ack(0x70, packet_id, reason),
            OutboundFrame::Pubrel { packet_id } => {
                #[cfg(feature = "mutants")]
                let [high, low] =
                    crate::mutant::inbound_ack_identifier(version, 0x62, packet_id.get())
                        .to_be_bytes();
                #[cfg(not(feature = "mutants"))]
                let [high, low] = packet_id.get().to_be_bytes();
                #[cfg(feature = "mutants")]
                let first = crate::mutant::pubrel_header(version);
                #[cfg(not(feature = "mutants"))]
                let first = 0x62;
                #[cfg(feature = "mutants")]
                if crate::mutant::active(crate::mutant::Mutant::PubrelReasonInvalid) {
                    return Ok(FrameBytes::from_slice(&[first, 3, high, low, 0x80]));
                }
                Ok(FrameBytes::from_slice(&[first, 2, high, low]))
            }
            OutboundFrame::Pingresp => Ok(FrameBytes::from_slice(&[0xd0, 0])),
            OutboundFrame::Connack { session_present } => {
                let properties = connack_properties(&ConnackInfo {
                    session_present,
                    assigned_client_id: None,
                    session_expiry: None,
                    server_keep_alive: None,
                });
                let mut bytes = [0; 4 + CONNACK_PROPERTIES];
                bytes[..4].copy_from_slice(&[
                    0x20,
                    (2 + CONNACK_PROPERTIES) as u8,
                    connack_flags(session_present),
                    connack_success_reason(),
                ]);
                bytes[4..].copy_from_slice(&properties);
                Ok(FrameBytes::from_slice(&bytes))
            }
            OutboundFrame::Suback { .. } | OutboundFrame::Unsuback { .. } => {
                encode(frame).map(FrameBytes::from)
            }
        };
    }
    match frame {
        #[cfg(feature = "mutants")]
        OutboundFrame::Connack { session_present }
            if crate::mutant::active(crate::mutant::Mutant::LegacyConnackSuccessCode) =>
        {
            Ok(FrameBytes::from_slice(&[
                0x20,
                2,
                u8::from(session_present),
                5,
            ]))
        }
        OutboundFrame::Connack { session_present } => Ok(FrameBytes::from_slice(&[
            0x20,
            2,
            u8::from(session_present),
            0,
        ])),
        // MQTT 3.1.1 has no reason code: a PUBLISH refused for want of the
        // write right or for its size, so at every attempt, is answered as a
        // success and routed nowhere.
        OutboundFrame::Puback {
            packet_id,
            reason:
                PubackReason::Success
                | PubackReason::NoMatchingSubscribers
                | PubackReason::NotAuthorized
                | PubackReason::OverSizeLimit,
        } => {
            #[cfg(feature = "mutants")]
            let [high, low] =
                crate::mutant::inbound_ack_identifier(version, 0x40, packet_id.get()).to_be_bytes();
            #[cfg(not(feature = "mutants"))]
            let [high, low] = packet_id.get().to_be_bytes();
            Ok(FrameBytes::from_slice(&[0x40, 2, high, low]))
        }
        OutboundFrame::Pubrec {
            packet_id,
            reason: AckReason::Success | AckReason::NotAuthorized | AckReason::OverSizeLimit,
        } => {
            #[cfg(feature = "mutants")]
            if crate::mutant::active(crate::mutant::Mutant::LegacyPubrecAsPuback) {
                return ack(0x40, packet_id, AckReason::Success);
            }
            ack(0x50, packet_id, AckReason::Success)
        }
        OutboundFrame::Pubcomp {
            packet_id,
            reason: AckReason::Success | AckReason::PacketIdentifierNotFound,
        } => {
            let [high, low] = packet_id.get().to_be_bytes();
            Ok(FrameBytes::from_slice(&[0x70, 2, high, low]))
        }
        OutboundFrame::Pubrel { packet_id } => {
            let [high, low] = packet_id.get().to_be_bytes();
            #[cfg(feature = "mutants")]
            let first = crate::mutant::pubrel_header(version);
            #[cfg(not(feature = "mutants"))]
            let first = 0x62;
            Ok(FrameBytes::from_slice(&[first, 2, high, low]))
        }
        OutboundFrame::Pingresp => Ok(FrameBytes::from_slice(&[0xd0, 0])),
        OutboundFrame::Suback { packet_id, results } => {
            let codes = results
                .as_slice()
                .filter(|codes| !codes.is_empty())
                .ok_or_else(|| protocol("InvalidFilterResults"))?;
            #[cfg(feature = "mutants")]
            let [high, low] =
                crate::mutant::ack_identifier(version, false, packet_id.get()).to_be_bytes();
            #[cfg(not(feature = "mutants"))]
            let [high, low] = packet_id.get().to_be_bytes();
            #[cfg(feature = "mutants")]
            let first =
                if crate::mutant::active(crate::mutant::Mutant::LegacySubackWrittenAsUnsuback) {
                    0xb0
                } else {
                    0x90
                };
            #[cfg(not(feature = "mutants"))]
            let first = 0x90;
            let mut bytes = FrameBytes::from_slice(&[first, (2 + codes.len()) as u8, high, low]);
            #[cfg(feature = "mutants")]
            if codes.iter().any(|&code| code > 2)
                && crate::mutant::active(crate::mutant::Mutant::SubackV311ReasonPassthrough)
            {
                bytes.extend_from_slice(codes);
                return Ok(bytes);
            }
            #[cfg(feature = "mutants")]
            let reversed = codes.len() > 1
                && crate::mutant::active(crate::mutant::Mutant::LegacySubackCodesReversed);
            #[cfg(feature = "mutants")]
            let codes: Vec<u8> = if reversed {
                codes.iter().rev().copied().collect()
            } else {
                codes.to_vec()
            };
            for &code in codes.iter() {
                bytes.push(if code <= 2 { code } else { 0x80 });
            }
            #[cfg(feature = "mutants")]
            if codes.len() > 1
                && crate::mutant::active(crate::mutant::Mutant::LegacySubackCodeDropped)
            {
                let mut cut = bytes.as_slice().to_vec();
                cut.pop();
                cut[1] -= 1;
                return Ok(FrameBytes::from(cut));
            }
            #[cfg(feature = "mutants")]
            if codes.len() > 1 && crate::mutant::active(crate::mutant::Mutant::LegacySubackSplit) {
                return Ok(FrameBytes::from(crate::mutant::split_filter_ack(
                    bytes.as_slice(),
                    4,
                )));
            }
            Ok(bytes)
        }
        OutboundFrame::Unsuback { packet_id, results }
            if results.as_slice().is_some_and(|codes| {
                !codes.is_empty() && codes.iter().all(|code| matches!(code, 0 | 0x11 | 0x8f))
            }) =>
        {
            #[cfg(feature = "mutants")]
            let [high, low] =
                crate::mutant::ack_identifier(version, true, packet_id.get()).to_be_bytes();
            #[cfg(not(feature = "mutants"))]
            let [high, low] = packet_id.get().to_be_bytes();
            #[cfg(feature = "mutants")]
            if results.as_slice().is_some_and(|codes| codes.len() > 1)
                && crate::mutant::active(crate::mutant::Mutant::LegacyUnsubackSplit)
            {
                return Ok(FrameBytes::from(crate::mutant::split_filter_ack(
                    &[0xb0, 2, high, low],
                    4,
                )));
            }
            #[cfg(feature = "mutants")]
            if crate::mutant::active(crate::mutant::Mutant::LegacyUnsubackWrittenAsSuback) {
                return Ok(FrameBytes::from_slice(&[0x90, 2, high, low]));
            }
            Ok(FrameBytes::from_slice(&[0xb0, 2, high, low]))
        }
        _ => Err(unsupported("AckNotEncodableInMqtt311")),
    }
}

/// One SUBACK or UNSUBACK with a code per filter, of any length. An
/// UNSUBACK of MQTT 3.1.1 has no payload: its codes are not written.
pub fn encode_filter_ack(
    version: Version,
    packet_id: InboundPacketId,
    unsubscribe: bool,
    codes: &[u8],
) -> Result<Vec<u8>, Error> {
    let properties = usize::from(version == Version::V5);
    #[cfg(feature = "mutants")]
    let properties = if properties == 1
        && crate::mutant::active(crate::mutant::Mutant::FilterAckWithoutPropertyLength)
    {
        0
    } else {
        properties
    };
    let codes = if unsubscribe && version == Version::V311 {
        &[][..]
    } else {
        codes
    };
    let remaining = 2usize
        .checked_add(properties)
        .and_then(|n| n.checked_add(codes.len()))
        .filter(|n| *n <= 268_435_455)
        .ok_or_else(|| oversized("AckTooLarge"))?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(remaining + 5)
        .map_err(|_| oversized("AckTooLarge"))?;
    bytes.push(if unsubscribe { 0xb0 } else { 0x90 });
    let mut length = remaining;
    loop {
        let mut byte = (length % 128) as u8;
        length /= 128;
        if length > 0 {
            byte |= 0x80;
        }
        bytes.push(byte);
        if length == 0 {
            break;
        }
    }
    bytes.extend_from_slice(&packet_id.get().to_be_bytes());
    if properties == 1 {
        bytes.push(0);
    }
    bytes.extend_from_slice(codes);
    Ok(bytes)
}

/// The codes of a SUBACK or UNSUBACK that [`encode_for`] built for one
/// request of the core (at most [`MAX_FILTERS`] codes, so one length
/// byte): what follows the Packet Identifier and, in MQTT 5, the empty
/// property list. None for an UNSUBACK of MQTT 3.1.1.
#[must_use]
pub fn filter_ack_codes(version: Version, bytes: &[u8]) -> &[u8] {
    let head = 4 + usize::from(version == Version::V5);
    bytes.get(head..).unwrap_or(&[])
}

pub fn refusal_for(version: Version, error: Error, before_connack: bool) -> Option<Vec<u8>> {
    match version {
        Version::V5 => Some(refusal(error, before_connack)),
        Version::V311 if before_connack => Some(legacy_connack_refusal(error.reason)),
        Version::V311 => None,
    }
}

pub fn refusal(error: Error, before_connack: bool) -> Vec<u8> {
    #[cfg(feature = "mutants")]
    let before_connack =
        before_connack && !crate::mutant::active(crate::mutant::Mutant::RefusedConnectDisconnect);
    let reason = if error.reason >= 0x80 {
        error.reason
    } else {
        0x83
    };
    if before_connack {
        // Do not emit a reason reserved to another packet role in CONNACK.
        let connect_reason = matches!(reason,0x80..=0x8a|0x8c|0x90|0x95|0x97|0x99..=0x9d|0x9f);
        #[cfg(feature = "mutants")]
        let connect_reason =
            connect_reason || crate::mutant::active(crate::mutant::Mutant::ConnackReasonUnfiltered);
        let reason = if connect_reason { reason } else { 0x83 };
        #[cfg(feature = "mutants")]
        if crate::mutant::active(crate::mutant::Mutant::RefusalSessionPresent) {
            return vec![0x20, 3, 1, reason, 0];
        }
        vec![0x20, 3, 0, reason, 0]
    } else {
        // Reasons such as Unsupported Protocol Version belong to CONNACK,
        // and cannot be reused in a server DISCONNECT.
        let disconnect_reason = matches!(reason,0x80..=0x83|0x87|0x89|0x8b|0x8d..=0x90|0x93..=0xa2);
        #[cfg(feature = "mutants")]
        let disconnect_reason = disconnect_reason
            || crate::mutant::active(crate::mutant::Mutant::DisconnectReasonUnfiltered);
        let reason = if disconnect_reason { reason } else { 0x83 };
        #[cfg(feature = "mutants")]
        {
            let mut bytes = vec![0xe0, 2, reason, 0];
            if crate::mutant::insert_property(&crate::mutant::DISCONNECT_DIAGNOSTICS, &mut bytes, 3)
            {
                return bytes;
            }
            if crate::mutant::active(crate::mutant::Mutant::DisconnectFollowedByPingresp) {
                bytes.extend_from_slice(&[0xd0, 0]);
                return bytes;
            }
        }
        vec![0xe0, 2, reason, 0]
    }
}

/// Encode the core-authorized outgoing publication, preserving frozen RETAIN.
pub fn encode_qos0(topic: &SharedBytes, payload: &SharedBytes) -> Result<Vec<u8>, Error> {
    encode_qos0_retained(topic, payload, false)
}

pub fn encode_qos0_retained(
    topic: &SharedBytes,
    payload: &SharedBytes,
    retain: bool,
) -> Result<Vec<u8>, Error> {
    encode_qos0_expiring(topic, payload, retain, None).map(|encoded| encoded.bytes)
}

/// Encoded MQTT publication and the exact fixed-width value the writer may
/// update before its first positive write. Updating it never changes the size.
#[derive(Debug, PartialEq, Eq)]
pub struct EncodedPublish {
    pub bytes: Vec<u8>,
    pub expiry_value_offset: Option<usize>,
}

/// Segmented MQTT publication keeping the immutable payload shared across
/// fan-out recipients without copying it into each subscriber's frame buffer:
/// the encoded header, which the payload follows on the wire. The caller
/// owns the payload and moves it into the frame as its own segment (none
/// for an empty payload).
#[derive(Debug, PartialEq, Eq)]
pub struct EncodedSegments {
    pub header: crate::FrameBytes,
    /// Written only by the alias mutant (`mutant::with_alias`), whose code
    /// keeps the form its claims were reviewed in; nothing reads it.
    #[cfg(feature = "mutants")]
    pub payload: Option<SharedBytes>,
    pub total_len: usize,
    pub expiry_value_offset: Option<usize>,
}

pub fn encode_qos0_expiring(
    topic: &SharedBytes,
    payload: &SharedBytes,
    retain: bool,
    remaining: Option<u32>,
) -> Result<EncodedPublish, Error> {
    encode_qos0_for(Version::V5, topic, payload, retain, remaining)
}

pub fn encode_qos0_for(
    version: Version,
    topic: &SharedBytes,
    payload: &SharedBytes,
    retain: bool,
    remaining: Option<u32>,
) -> Result<EncodedPublish, Error> {
    encode_publication(
        version, None, topic, payload, false, retain, remaining, None,
    )
}

pub fn encode_qos0_with_properties(
    version: Version,
    topic: &SharedBytes,
    payload: &SharedBytes,
    retain: bool,
    remaining: Option<u32>,
    properties: Option<&PublishProperties>,
) -> Result<EncodedPublish, Error> {
    encode_publication(
        version, None, topic, payload, false, retain, remaining, properties,
    )
}

/// The frame of a live message. The connection writes the Packet Identifier of
/// one at QoS 1 or 2.
pub fn encode_live_segments(
    version: Version,
    qos: Qos,
    topic: &SharedBytes,
    payload: &SharedBytes,
    retain: bool,
    remaining: Option<u32>,
    properties: Option<&PublishProperties>,
) -> Result<EncodedSegments, Error> {
    let packet = OutboundPacketId::new(1).filter(|_| qos != Qos::AtMostOnce);
    encode_publication_segments(
        version,
        packet.map(|id| (id, qos)),
        topic,
        payload,
        false,
        retain,
        remaining,
        properties,
    )
}

pub fn encode_publish(
    packet_id: OutboundPacketId,
    topic_name: &SharedBytes,
    payload: &SharedBytes,
    dup: bool,
) -> Result<Vec<u8>, Error> {
    encode_publish_retained(packet_id, topic_name, payload, dup, false)
}
pub fn encode_publish_retained(
    packet_id: OutboundPacketId,
    topic_name: &SharedBytes,
    payload: &SharedBytes,
    dup: bool,
    retain: bool,
) -> Result<Vec<u8>, Error> {
    encode_publish_expiring(packet_id, topic_name, payload, dup, retain, None)
        .map(|encoded| encoded.bytes)
}

pub fn encode_publish_expiring(
    packet_id: OutboundPacketId,
    topic_name: &SharedBytes,
    payload: &SharedBytes,
    dup: bool,
    retain: bool,
    remaining: Option<u32>,
) -> Result<EncodedPublish, Error> {
    encode_publish_for(
        Version::V5,
        packet_id,
        topic_name,
        payload,
        dup,
        retain,
        remaining,
    )
}

pub fn encode_publish_for(
    version: Version,
    packet_id: OutboundPacketId,
    topic_name: &SharedBytes,
    payload: &SharedBytes,
    dup: bool,
    retain: bool,
    remaining: Option<u32>,
) -> Result<EncodedPublish, Error> {
    encode_delivery_for(
        version,
        (packet_id, Qos::AtLeastOnce),
        topic_name,
        payload,
        dup,
        retain,
        remaining,
    )
}

pub fn encode_delivery_for(
    version: Version,
    packet: (OutboundPacketId, Qos),
    topic_name: &SharedBytes,
    payload: &SharedBytes,
    dup: bool,
    retain: bool,
    remaining: Option<u32>,
) -> Result<EncodedPublish, Error> {
    encode_publication(
        version,
        Some(packet),
        topic_name,
        payload,
        dup,
        retain,
        remaining,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn encode_delivery_segments(
    version: Version,
    packet: (OutboundPacketId, Qos),
    topic_name: &SharedBytes,
    payload: &SharedBytes,
    dup: bool,
    retain: bool,
    remaining: Option<u32>,
    properties: Option<&PublishProperties>,
) -> Result<EncodedSegments, Error> {
    encode_publication_segments(
        version,
        Some(packet),
        topic_name,
        payload,
        dup,
        retain,
        remaining,
        properties,
    )
}

/// Append an MQTT variable byte integer (value at most 268,435,455) to a frame with room.
pub fn push_varint_frame(bytes: &mut crate::FrameBytes, mut value: usize) {
    for _ in 0..4 {
        let mut part = (value % 128) as u8;
        value /= 128;
        if value > 0 {
            part |= 0x80;
        }
        bytes.push(part);
        if value == 0 {
            break;
        }
    }
}

/// Property bytes, Remaining Length and wire size before the local packet cap.
/// The caller supplies the properties and expiry selected for the destination.
#[inline]
#[must_use]
pub fn publication_lengths(
    v5: bool,
    topic: usize,
    payload: usize,
    identifier: bool,
    expiry: bool,
    properties: usize,
) -> Option<(usize, usize, usize)> {
    let prop_bytes = (if expiry { 5usize } else { 0usize }).checked_add(properties)?;
    let prop_section = if v5 {
        varint_len(prop_bytes).checked_add(prop_bytes)?
    } else {
        0
    };
    let body = topic
        .checked_add(payload)
        .and_then(|n| n.checked_add(2 + if identifier { 2 } else { 0 }))
        .and_then(|n| n.checked_add(prop_section))?;
    let length_bytes = varint_len(body);
    let total = body.checked_add(1 + length_bytes)?;
    Some((prop_bytes, body, total))
}

#[allow(clippy::too_many_arguments)]
fn encode_publication_segments(
    version: Version,
    packet: Option<(OutboundPacketId, Qos)>,
    topic_name: &SharedBytes,
    payload: &SharedBytes,
    dup: bool,
    retain: bool,
    remaining: Option<u32>,
    properties: Option<&PublishProperties>,
) -> Result<EncodedSegments, Error> {
    // The topic name was validated where it was born: decoded from the
    // wire (`publish`, `topic`), or read back from a store, once per row
    // (`mqttiumd_contract::topic::valid_name`). Only the size is checked
    // here: it bounds the packet and guards the `as u16` below
    // (`MAX_TOPIC` < 65,536).
    const _: () = assert!(mqttiumd_contract::topic::MAX_TOPIC_BYTES <= u16::MAX as usize);
    if topic_name.len() > mqttiumd_contract::topic::MAX_TOPIC_BYTES
        || payload.len() > crate::MAX_PAYLOAD
    {
        return Err(oversized("OutgoingFieldTooLarge"));
    }
    let remaining = if version == Version::V5 {
        remaining
    } else {
        None
    };
    let props = if version == Version::V5 {
        properties.filter(|p| !p.is_empty())
    } else {
        None
    };
    #[cfg(feature = "mutants")]
    let changed_ids = props.and_then(crate::mutant::other_identifiers);
    #[cfg(feature = "mutants")]
    let props = changed_ids.as_ref().or(props);
    if let Some(p) = props {
        p.check_copy()
            .map_err(|_| protocol("InvalidOutgoingProperties"))?;
    }
    #[cfg(feature = "mutants")]
    let qos0_identifier = packet.is_none() && crate::mutant::qos0_identifier_written(version);
    #[cfg(not(feature = "mutants"))]
    let qos0_identifier = false;
    let (prop_bytes, body, total) = publication_lengths(
        version == Version::V5,
        topic_name.len(),
        payload.len(),
        packet.is_some() || qos0_identifier,
        remaining.is_some(),
        props.map_or(0, PublishProperties::wire_len),
    )
    .filter(|&(_, _, total)| total <= crate::MAX_PACKET_BYTES)
    .ok_or_else(|| oversized("PacketTooLarge"))?;
    let header_len = total - payload.len();
    let mut header = crate::FrameBytes::try_with_capacity(header_len)
        .map_err(|_| protocol("OutgoingAllocationFailed"))?;
    #[cfg(feature = "mutants")]
    let dup = dup
        && !(matches!(packet, Some((_, Qos::AtLeastOnce)))
            && crate::mutant::active(match version {
                Version::V5 => crate::mutant::Mutant::RedeliveryDupCleared,
                Version::V311 => crate::mutant::Mutant::LegacyRedeliveryDupCleared,
            }));
    #[cfg(feature = "mutants")]
    let dup = dup
        || (matches!(packet, Some((_, Qos::ExactlyOnce)))
            && crate::mutant::active(crate::mutant::Mutant::Qos2FirstDupSet))
        || (matches!(packet, Some((_, Qos::AtLeastOnce)))
            && crate::mutant::active(match version {
                Version::V5 => crate::mutant::Mutant::Qos1DupSet,
                Version::V311 => crate::mutant::Mutant::LegacyQos1DupSet,
            }));
    header.push(
        (if let Some((_, qos)) = packet {
            0x30 | (qos.to_wire() << 1) | if dup { 8 } else { 0 }
        } else {
            #[cfg(feature = "mutants")]
            {
                0x30 | crate::mutant::qos0_first_bits(version)
            }
            #[cfg(not(feature = "mutants"))]
            0x30
        }) | u8::from(retain_bit(version, retain)),
    );
    push_varint_frame(&mut header, body);
    header.extend_from_slice(&(topic_name.len() as u16).to_be_bytes());
    header.extend_from_slice(topic_name.as_slice());
    #[cfg(feature = "mutants")]
    if let Some(last) = topic_name.as_slice().last() {
        let at = header.len() - 1;
        header[at] = crate::mutant::outgoing_last_byte(version, true, *last);
    }
    if let Some((packet_id, _)) = packet {
        #[cfg(feature = "mutants")]
        header.extend_from_slice(
            &crate::mutant::outgoing_identifier(version, packet_id.get()).to_be_bytes(),
        );
        #[cfg(not(feature = "mutants"))]
        header.extend_from_slice(&packet_id.get().to_be_bytes());
        #[cfg(feature = "mutants")]
        if version == Version::V311
            && crate::mutant::active(crate::mutant::Mutant::LegacyIdentifierBeforeTopic)
        {
            let start = header.len() - (4 + topic_name.len());
            header[start..].rotate_right(2);
        }
    }
    if qos0_identifier {
        header.extend_from_slice(&[0, 1]);
    }
    let expiry_value_offset = if version == Version::V5 {
        push_varint_frame(&mut header, prop_bytes);
        let offset = if let Some(remaining) = remaining {
            header.push(0x02);
            let at = header.len();
            header.extend_from_slice(&remaining.to_be_bytes());
            Some(at)
        } else {
            None
        };
        if let Some(p) = props {
            if let Some(pfi) = p.payload_format_indicator {
                header.push(0x01);
                #[cfg(feature = "mutants")]
                let pfi = crate::mutant::outgoing_pfi(pfi);
                header.push(pfi);
            }
            if let Some(ct) = &p.content_type {
                header.push(0x03);
                header.extend_from_slice(&(ct.len() as u16).to_be_bytes());
                header.extend_from_slice(ct.as_slice());
                #[cfg(feature = "mutants")]
                if let Some(last) = ct.as_slice().last() {
                    let at = header.len() - 1;
                    header[at] = crate::mutant::outgoing_last_byte(version, false, *last);
                }
            }
            if let Some(rt) = &p.response_topic {
                header.push(0x08);
                header.extend_from_slice(&(rt.len() as u16).to_be_bytes());
                header.extend_from_slice(rt.as_slice());
                #[cfg(feature = "mutants")]
                crate::mutant::alter_last(&mut header, crate::mutant::Mutant::ResponseTopicAltered);
            }
            if let Some(cd) = &p.correlation_data {
                header.push(0x09);
                header.extend_from_slice(&(cd.len() as u16).to_be_bytes());
                header.extend_from_slice(cd.as_slice());
                #[cfg(feature = "mutants")]
                crate::mutant::alter_last(
                    &mut header,
                    crate::mutant::Mutant::CorrelationDataAltered,
                );
            }
            if let Some(ids) = &p.subscription_ids {
                header.extend_from_slice(ids.as_block());
            }
            #[cfg(feature = "mutants")]
            let changed = crate::mutant::outgoing_user_properties(&p.user_properties);
            #[cfg(feature = "mutants")]
            let p = &PublishProperties {
                user_properties: changed,
                ..PublishProperties::default()
            };
            header.extend_from_slice(p.user_properties.as_block());
        }
        offset
    } else {
        None
    };
    debug_assert_eq!(header.len(), header_len);
    #[cfg(feature = "mutants")]
    if version == Version::V5
        && let Some(alias) = crate::mutant::publish_alias()
    {
        return Ok(crate::mutant::with_alias(
            &header,
            alias,
            topic_name.len(),
            packet.is_some(),
            payload,
            expiry_value_offset,
        ));
    }
    Ok(EncodedSegments {
        header,
        #[cfg(feature = "mutants")]
        payload: None,
        total_len: total,
        expiry_value_offset,
    })
}

/// Whether a live (not replayed) MQTT 3.1.1 delivery keeps its RETAIN
/// flag: never in the product (MQTT 3.1.1 MQTT-3.3.1-9); its run-time
/// mutant keeps it. A level-4 connection can resume a session whose route
/// was made at level 5 with Retain As Published 1: the core's retain mask
/// then keeps RETAIN, and only the writer clears it.
#[inline]
pub fn legacy_live_retain_kept() -> bool {
    #[cfg(feature = "mutants")]
    {
        crate::mutant::active(crate::mutant::Mutant::LegacyLiveRetainKept)
    }
    #[cfg(not(feature = "mutants"))]
    {
        false
    }
}

/// The RETAIN bit an outgoing PUBLISH writes.
fn retain_bit(version: Version, retain: bool) -> bool {
    #[cfg(feature = "mutants")]
    if retain
        && version == Version::V311
        && crate::mutant::active(crate::mutant::Mutant::LegacyReplayRetainCleared)
    {
        return false;
    }
    let _ = version;
    retain
}

#[allow(clippy::too_many_arguments)]
fn encode_publication(
    version: Version,
    packet: Option<(OutboundPacketId, Qos)>,
    topic_name: &SharedBytes,
    payload: &SharedBytes,
    dup: bool,
    retain: bool,
    remaining: Option<u32>,
    properties: Option<&PublishProperties>,
) -> Result<EncodedPublish, Error> {
    let seg = encode_publication_segments(
        version, packet, topic_name, payload, dup, retain, remaining, properties,
    )?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(seg.total_len)
        .map_err(|_| protocol("OutgoingAllocationFailed"))?;
    bytes.extend_from_slice(&seg.header);
    bytes.extend_from_slice(payload.as_slice());
    debug_assert_eq!(bytes.len(), seg.total_len);
    Ok(EncodedPublish {
        bytes,
        expiry_value_offset: seg.expiry_value_offset,
    })
}

#[cfg(test)]
mod tests {
    #[test]
    fn message_expiry_accepts_absent_zero_finite_and_the_maximum_interval() {
        for interval in [0u32, 1, u32::MAX] {
            let mut body = b"\0\x01t\x05\x02".to_vec();
            body.extend_from_slice(&interval.to_be_bytes());
            body.extend_from_slice(b"payload");
            let decoded = decode(0x30, &body, BOUNDS);
            assert!(decoded.is_ok(), "interval {interval}: {decoded:?}");
        }
        assert!(decode(0x30, b"\0\x01t\0payload", BOUNDS).is_ok());
    }

    #[test]
    fn message_expiry_preserves_wire_values_without_fabricating_a_clock_observation() {
        for qos in [Qos::AtMostOnce, Qos::AtLeastOnce, Qos::ExactlyOnce] {
            for interval in [0u32, 1, u32::MAX] {
                let mut body = b"\0\x01t".to_vec();
                if qos != Qos::AtMostOnce {
                    body.extend_from_slice(&7u16.to_be_bytes());
                }
                body.extend_from_slice(&[5, 0x02]);
                body.extend_from_slice(&interval.to_be_bytes());
                body.extend_from_slice(b"payload");
                let Packet::TimedPublish {
                    packet:
                        InboundPacket::Publish {
                            qos: decoded_qos,
                            topic,
                            payload,
                            retain,
                            expiry,
                            ..
                        },
                    interval: decoded_interval,
                } = decode(0x31 | (qos.to_wire() << 1), &body, BOUNDS).unwrap()
                else {
                    panic!("timed PUBLISH");
                };
                assert_eq!(decoded_interval, interval);
                assert_eq!(decoded_qos, qos);
                assert_eq!(expiry, None);
                assert_eq!(topic.as_slice(), b"t");
                assert_eq!(payload.as_slice(), b"payload");
                assert!(retain);
            }
        }
        assert!(matches!(
            decode(0x30, b"\0\x01t\0p", BOUNDS),
            Ok(Packet::Core(InboundPacket::Publish { expiry: None, .. }))
        ));
    }

    #[test]
    fn message_expiry_keeps_duplicate_truncation_and_other_property_refusals() {
        let duplicate = b"\0\x01t\x0a\x02\0\0\0\x01\x02\0\0\0\x02p";
        assert_eq!(
            decode(0x30, duplicate, BOUNDS).unwrap_err().code(),
            "DuplicateProperty"
        );
        for value_bytes in 0..4 {
            let mut truncated = b"\0\x01t\x05\x02".to_vec();
            truncated.resize(truncated.len() + value_bytes, 0);
            kind(decode(0x30, &truncated, BOUNDS), ErrorKind::Malformed);
        }
        assert_eq!(
            decode(0x10, &connect(&[0x02, 0, 0, 0, 1], b"c"), BOUNDS)
                .unwrap_err()
                .code(),
            "PropertyNotAllowed"
        );
        let Packet::TimedPublish {
            packet:
                InboundPacket::Publish {
                    properties: Some(props),
                    ..
                },
            interval,
        } = decode(0x30, b"\0\x01t\x09\x02\0\0\0\x01\x03\0\x01xp", BOUNDS).unwrap()
        else {
            panic!("Message Expiry + Content Type must be accepted");
        };
        assert_eq!(interval, 1);
        assert_eq!(
            props.content_type.as_ref().map(|b| b.as_slice()),
            Some(&b"x"[..])
        );
        assert_eq!(
            decode(0x30, b"\0\x01t\x08\x02\0\0\0\x01\x23\0\x01p", BOUNDS)
                .unwrap_err()
                .reason_code(),
            0x94
        );
    }

    #[test]
    fn publication_expiry_encoding_keeps_zero_present_and_exposes_only_its_value() {
        let topic = SharedBytes::copy_from(b"t", 1).unwrap();
        let payload = SharedBytes::copy_from(b"p", 1).unwrap();
        for qos1 in [false, true] {
            for remaining in [None, Some(0), Some(1), Some(u32::MAX)] {
                let encoded = if qos1 {
                    encode_publish_expiring(
                        OutboundPacketId::new(7).unwrap(),
                        &topic,
                        &payload,
                        true,
                        true,
                        remaining,
                    )
                } else {
                    encode_qos0_expiring(&topic, &payload, true, remaining)
                }
                .unwrap();
                assert_eq!(encoded.bytes[0], if qos1 { 0x3b } else { 0x31 });
                let header = header(&encoded.bytes, encoded.bytes.len())
                    .unwrap()
                    .unwrap();
                kind(
                    header_decode(&encoded.bytes, encoded.bytes.len() - 1),
                    ErrorKind::Oversized,
                );
                let decoded =
                    decode(header.first, &encoded.bytes[header.encoded_len..], BOUNDS).unwrap();
                match (remaining, encoded.expiry_value_offset, decoded) {
                    (Some(value), Some(offset), Packet::TimedPublish { interval, .. }) => {
                        assert_eq!(interval, value, "outgoing_message_expiry_remaining_wrong");
                        assert_eq!(&encoded.bytes[offset - 2..offset], &[5, 0x02]);
                        assert_eq!(&encoded.bytes[offset..offset + 4], &value.to_be_bytes());
                        assert_eq!(&encoded.bytes[offset + 4..], b"p");
                    }
                    (None, None, Packet::Core(InboundPacket::Publish { expiry: None, .. })) => {}
                    other => panic!("lost expiry presence: {other:?}"),
                }
            }
        }
    }

    fn header_decode(bytes: &[u8], maximum: usize) -> Result<Packet, Error> {
        let header = header(bytes, maximum)?.unwrap();
        decode(header.first, &bytes[header.encoded_len..], BOUNDS)
    }

    #[test]
    fn expiry_overhead_counts_remaining_length_boundary_growth() {
        let topic = SharedBytes::copy_from(b"t", 1).unwrap();
        for base_body in [122usize, 123, 127, 128, 16_378, 16_379, 16_383, 16_384] {
            let payload = SharedBytes::copy_from(&vec![b'x'; base_body - 4], 32768).unwrap();
            let plain = encode_qos0_expiring(&topic, &payload, false, None).unwrap();
            let expiring = encode_qos0_expiring(&topic, &payload, false, Some(0)).unwrap();
            let plain_header = header(&plain.bytes, 65536).unwrap().unwrap();
            let timed_header = header(&expiring.bytes, 65536).unwrap().unwrap();
            assert_eq!(plain_header.remaining, base_body);
            assert_eq!(timed_header.remaining, base_body + 5);
            assert_eq!(
                expiring.bytes.len() - plain.bytes.len(),
                5 + timed_header.encoded_len - plain_header.encoded_len
            );
            assert_eq!(
                header(&expiring.bytes, expiring.bytes.len() - 1)
                    .unwrap_err()
                    .kind(),
                ErrorKind::Oversized
            );
            assert!(header(&expiring.bytes, expiring.bytes.len()).is_ok());
        }
    }

    #[test]
    fn qos0_has_no_mqtt_identifier_ack_or_duplicate_flag() {
        use mqttiumd_contract::packet::{InboundPacket, Qos, SharedBytes};
        assert!(matches!(
            super::decode(0x30, b"\0\x01t\0p", BOUNDS),
            Ok(super::Packet::Core(InboundPacket::Publish {
                qos: Qos::AtMostOnce,
                packet_id: None,
                dup: false,
                ..
            }))
        ));
        assert_eq!(
            super::encode_qos0(
                &SharedBytes::copy_from(b"t", 1).unwrap(),
                &SharedBytes::copy_from(b"p", 1).unwrap()
            )
            .unwrap(),
            [0x30, 5, 0, 1, b't', 0, b'p']
        );
        assert!(super::decode(0x38, b"\0\x01t\0p", BOUNDS).is_err());
    }
    /// The length of the one acknowledgement is known before the first request:
    /// on both sides of each length of its header.
    #[test]
    fn the_length_of_the_acknowledgement_follows_from_the_number_of_filters() {
        for version in [Version::V5, Version::V311] {
            for unsubscribe in [false, true] {
                for filters in [9, 124, 125, 126, 16_380, 16_381, 16_382] {
                    let mut body = vec![0, 1];
                    if version == Version::V5 {
                        body.push(0);
                    }
                    for _ in 0..filters {
                        body.extend_from_slice(&[0, 1, b'a']);
                        if !unsubscribe {
                            body.push(0);
                        }
                    }
                    let Ok(Packet::Requests(requests)) =
                        super::subscribe(version, &body, unsubscribe, BOUNDS)
                    else {
                        panic!("{filters} filters are several requests")
                    };
                    let answer = super::encode_filter_ack(
                        version,
                        requests.packet_id,
                        unsubscribe,
                        &vec![0; filters],
                    );
                    assert_eq!(requests.answer_len(), answer.unwrap().len(), "{filters}");
                }
            }
        }
    }

    #[test]
    fn pubsub_reasons_frames_and_filter_counts_have_packet_specific_bounds() {
        use mqttiumd_contract::{ids::OutboundPacketId, pubsub::FilterResults};
        assert_eq!(
            super::encode(OutboundFrame::Suback {
                packet_id: InboundPacketId::new(7).unwrap(),
                results: FilterResults::new(&[1, 0x83, 0xa2]).unwrap()
            })
            .unwrap(),
            [0x90, 6, 0, 7, 0, 1, 0x83, 0xa2]
        );
        assert!(
            super::encode(OutboundFrame::Unsuback {
                packet_id: InboundPacketId::new(7).unwrap(),
                results: FilterResults::new(&[1]).unwrap()
            })
            .is_err()
        );
        for reason in [0, 0x10, 0x80, 0x83, 0x87, 0x90, 0x91, 0x97, 0x99] {
            assert!(super::decode(0x40, &[0, 1, reason, 0], BOUNDS).is_ok());
        }
        assert!(super::decode(0x40, &[0, 1, 0x92], BOUNDS).is_err());
        let mut too_many = vec![0, 1, 0];
        for _ in 0..9 {
            too_many.extend_from_slice(&[0, 1, b't', 1]);
        }
        // A valid request the core does not take as one is served as unit
        // requests, in order, and answered once.
        let id = InboundPacketId::new(1).unwrap();
        // Their sizes, and the codes in the order of the filters: 1 for each
        // that the core is given.
        let split = |packet: Packet, body: &[u8]| -> (bool, Vec<usize>, Vec<u8>) {
            let Packet::Requests(mut requests) = packet else {
                panic!("unit requests expected, got {packet:?}");
            };
            assert_eq!(requests.packet_id, id);
            let stored: Vec<_> = requests.stored(body).collect();
            let (mut sizes, mut codes, mut served) = (vec![], vec![], vec![]);
            while let Some(part) = requests.next_request(body, &mut codes).unwrap() {
                let filters: Vec<_> = match part {
                    InboundPacket::Subscribe {
                        packet_id, filters, ..
                    } if !requests.unsubscribe => {
                        assert_eq!(packet_id, id);
                        let filters = filters.as_slice().iter();
                        filters.map(|item| item.filter.clone()).collect()
                    }
                    InboundPacket::Unsubscribe { packet_id, filters } if requests.unsubscribe => {
                        assert_eq!(packet_id, id);
                        filters.as_slice().to_vec()
                    }
                    other => panic!("a unit request of another kind: {other:?}"),
                };
                sizes.push(filters.len());
                codes.extend(filters.iter().map(|_| 1));
                served.extend(filters);
            }
            assert!(requests.is_read(body));
            assert_eq!(codes.len(), requests.filters);
            assert!(served.iter().map(SharedBytes::as_slice).eq(stored));
            (requests.unsubscribe, sizes, codes)
        };
        assert_eq!(
            split(super::decode(0x82, &too_many, BOUNDS).unwrap(), &too_many),
            (false, vec![8, 1], vec![1; 9])
        );
        let mut unsubscribed = vec![0, 1, 0];
        for _ in 0..9 {
            unsubscribed.extend_from_slice(&[0, 1, b't']);
        }
        assert_eq!(
            split(
                super::decode(0xa2, &unsubscribed, BOUNDS).unwrap(),
                &unsubscribed
            ),
            (true, vec![8, 1], vec![1; 9])
        );
        let legacy = [&[0u8, 1][..], &[0, 1, b't'].repeat(9)].concat();
        assert_eq!(
            split(
                super::decode_for(Version::V311, 0xa2, &legacy, BOUNDS).unwrap(),
                &legacy
            ),
            (true, vec![8, 1], vec![1; 9])
        );
        // As many as a client may have go to the core, whatever they are, and
        // the others are refused. Each version allows a code that says that the
        // subscription failed: MQTT-3.8.4-7, and MQTT-3.8.4-5 in 3.1.1.
        let few = |max_filters| Bounds {
            max_filters,
            ..BOUNDS
        };
        let request = |max_filters| {
            split(
                super::decode(0x82, &too_many, few(max_filters)).unwrap(),
                &too_many,
            )
        };
        assert_eq!(request(9), (false, vec![8, 1], vec![1; 9]));
        assert_eq!(
            request(8),
            (false, vec![8], [&[1; 8][..], &[0x97]].concat())
        );
        assert_eq!(
            request(3),
            (false, vec![3], [&[1; 3][..], &[0x97; 6]].concat())
        );
        let legacy = [&[0u8, 1][..], &[0, 1, b't', 1].repeat(4)].concat();
        assert_eq!(
            split(
                super::decode_for(Version::V311, 0x82, &legacy, few(3)).unwrap(),
                &legacy
            ),
            (false, vec![3], vec![1, 1, 1, 0x80])
        );
        assert!(matches!(
            super::decode_for(Version::V311, 0x82, &legacy, few(4)),
            Ok(Packet::Core(_))
        ));
        assert_eq!(
            split(
                super::decode(0xa2, &unsubscribed, few(3)).unwrap(),
                &unsubscribed
            ),
            (true, vec![8, 1], vec![1; 9])
        );
        // The one acknowledgement, of any length, in both versions.
        let codes = [0, 1, 2, 0x80, 0, 0, 0, 0, 0x97];
        assert_eq!(
            super::encode_filter_ack(Version::V5, id, false, &codes).unwrap(),
            [&[0x90, 12, 0, 1, 0][..], &codes].concat()
        );
        assert_eq!(
            super::encode_filter_ack(Version::V311, id, false, &codes).unwrap(),
            [&[0x90, 11, 0, 1][..], &codes].concat()
        );
        assert_eq!(
            super::encode_filter_ack(Version::V5, id, true, &[0x11; 9]).unwrap(),
            [&[0xb0, 12, 0, 1, 0][..], &[0x11; 9]].concat()
        );
        assert_eq!(
            super::encode_filter_ack(Version::V311, id, true, &[0x11; 9]).unwrap(),
            [0xb0, 2, 0, 1]
        );
        let long = super::encode_filter_ack(Version::V5, id, false, &[0; 200]).unwrap();
        assert_eq!(&long[..6], &[0x90, 0xcb, 1, 0, 1, 0]);
        // The codes of the answer to one unit request.
        for version in [Version::V5, Version::V311] {
            let part = super::encode_filter_ack(version, id, false, &[1, 0x80]).unwrap();
            assert_eq!(super::filter_ack_codes(version, &part), [1, 0x80]);
        }
        assert!(super::filter_ack_codes(Version::V311, &[0xb0, 2, 0, 1]).is_empty());
        // A filter longer than a SUBSCRIBE may carry is answered for itself;
        // its neighbours are served. An UNSUBSCRIBE of it is served: it may be
        // stored since a larger bound.
        let long = [
            &[0u8, 1, 0][..],
            &2_000u16.to_be_bytes(),
            &[b'f'; 2_000],
            &[1],
        ]
        .concat();
        assert_eq!(
            split(super::decode(0x82, &long, BOUNDS).unwrap(), &long),
            (false, vec![], vec![0x97])
        );
        let both = [&long[..], &[0, 1, b't', 1]].concat();
        assert_eq!(
            split(super::decode(0x82, &both, BOUNDS).unwrap(), &both),
            (false, vec![1], vec![0x97, 1])
        );
        // Wherever such a filter stands, its code keeps its place.
        let some = |n: u8| -> Vec<u8> {
            let filters = (0..n).map(|i| [0, 1, b'a' + i, 1]);
            filters.flatten().collect()
        };
        let mixed = [
            &[0u8, 1, 0][..],
            &some(3),
            &long[3..],
            &some(9),
            &long[3..],
            &long[3..],
        ]
        .concat();
        assert_eq!(
            split(super::decode(0x82, &mixed, BOUNDS).unwrap(), &mixed),
            (
                false,
                vec![3, 8, 1],
                [&[1; 3][..], &[0x97], &[1; 9], &[0x97; 2]].concat()
            )
        );
        let gone = [&[0u8, 1, 0][..], &2_000u16.to_be_bytes(), &[b'f'; 2_000]].concat();
        assert!(matches!(
            super::decode(0xa2, &gone, BOUNDS),
            Ok(Packet::Core(InboundPacket::Unsubscribe { filters, .. }))
                if filters.as_slice()[0].as_slice() == [b'f'; 2_000]
        ));
        // One of more levels than the broker serves is answered the same.
        for (first, options, code) in [(0x82, &[1u8][..], 0x97), (0xa2, &[], 0x11)] {
            let request = |separators: usize| {
                let size = u16::try_from(separators).unwrap().to_be_bytes();
                let filter = vec![b'/'; separators];
                let body = [&[0u8, 1, 0][..], &size, &filter, options].concat();
                (super::decode(first, &body, BOUNDS).unwrap(), body)
            };
            let (whole, _) = request(MAX_SEPARATORS);
            assert!(!matches!(whole, Packet::Requests(_)), "{whole:?}");
            let (refused, body) = request(MAX_SEPARATORS + 1);
            assert_eq!(split(refused, &body), (first == 0xa2, vec![], vec![code]));
        }
        // The size of the packet is the only bound: sixty-five filters are
        // nine unit requests.
        let many = [&[0u8, 1, 0][..], &[0, 1, b't', 1].repeat(65)].concat();
        assert_eq!(
            split(super::decode(0x82, &many, BOUNDS).unwrap(), &many),
            (false, vec![8, 8, 8, 8, 8, 8, 8, 8, 1], vec![1; 65])
        );
        let legacy = [&[0u8, 1][..], &[0, 1, b't'].repeat(65)].concat();
        assert_eq!(
            split(
                super::decode_for(Version::V311, 0xa2, &legacy, BOUNDS).unwrap(),
                &legacy
            )
            .1
            .len(),
            9
        );
        let bytes = super::encode_publish(
            OutboundPacketId::new(4).unwrap(),
            &SharedBytes::copy_from(b"t", 1).unwrap(),
            &SharedBytes::copy_from(b"p", 1).unwrap(),
            true,
        )
        .unwrap();
        assert_eq!(bytes, [0x3a, 7, 0, 1, b't', 0, 4, 0, b'p']);
    }
    #[test]
    fn exact_subscriptions_and_recipient_puback_enter_the_pure_core() {
        use mqttiumd_contract::packet::InboundPacket;
        assert!(matches!(
            super::decode(0x82, &[0, 7, 0, 0, 1, b't', 1], BOUNDS),
            Ok(super::Packet::Core(InboundPacket::Subscribe { .. }))
        ));
        assert!(matches!(
            super::decode(0xa2, &[0, 8, 0, 0, 1, b't'], BOUNDS),
            Ok(super::Packet::Core(InboundPacket::Unsubscribe { .. }))
        ));
        assert!(matches!(
            super::decode(0x40, &[0, 1, 0x97], BOUNDS),
            Ok(super::Packet::Core(InboundPacket::Puback {
                reason: 0x97,
                ..
            }))
        ));
    }
    use super::*;
    use mqttiumd_contract::ids::InboundPacketId;
    use mqttiumd_contract::packet::{AckReason, PubackReason, Qos};
    use mqttiumd_contract::subscription_id::SubscriptionIds;

    const BOUNDS: Bounds = Bounds {
        max_packet: 65_536,
        max_client_id: 1024,
        max_topic: 1024,
        max_filters: 16_384,
        max_payload: 32_768,
        bridge: false,
    };

    fn connect(properties: &[u8], client: &[u8]) -> Vec<u8> {
        assert!(properties.len() < 128);
        let mut body = b"\0\x04MQTT\x05\0\0\x1e".to_vec();
        body.push(properties.len() as u8);
        body.extend_from_slice(properties);
        body.extend_from_slice(&(client.len() as u16).to_be_bytes());
        body.extend_from_slice(client);
        body
    }

    const EXPIRY: &[u8] = &[0x11, 0xff, 0xff, 0xff, 0xff];

    /// The same CONNECT with the User Name flag and a user name: valid,
    /// and outside the profile.
    fn with_user_name(mut body: Vec<u8>) -> Vec<u8> {
        body[7] |= 0x80;
        body.extend_from_slice(&[0, 1, b'u']);
        body
    }

    fn will_connect(
        properties: &[u8],
        will_properties: &[u8],
        flags: u8,
        topic: &[u8],
        payload: &[u8],
    ) -> Vec<u8> {
        let mut body = connect(properties, b"will-client");
        body[7] = flags;
        assert!(will_properties.len() < 128);
        body.push(will_properties.len() as u8);
        body.extend_from_slice(will_properties);
        for value in [topic, payload] {
            body.extend_from_slice(&(value.len() as u16).to_be_bytes());
            body.extend_from_slice(value);
        }
        body
    }

    #[test]
    fn qos1_nonretained_zero_delay_will_and_explicit_will_disconnect_are_accepted() {
        for delay in [&[][..], &[0x18, 0, 0, 0, 0][..]] {
            let body = will_connect(EXPIRY, delay, 0x0c, b"atelier/capteur/status", b"offline");
            assert!(
                matches!(decode(0x10, &body, BOUNDS), Ok(Packet::Connect(_))),
                "supported Will CONNECT was refused"
            );
        }
        assert!(
            matches!(decode(0xe0, &[4], BOUNDS), Ok(Packet::Disconnect { .. })),
            "DISCONNECT4 must request the Will"
        );
    }

    #[test]
    fn supported_will_preserves_owned_bytes_and_redacts_debug() {
        let payload = b"sensitive-offline\0\xff";
        let Packet::Connect(value) = decode(
            0x10,
            &will_connect(
                EXPIRY,
                &[0x18, 0, 0, 0, 0],
                0x2e,
                b"atelier/sensor/status",
                payload,
            ),
            BOUNDS,
        )
        .unwrap() else {
            panic!("CONNECT")
        };
        let will = value.will.unwrap();
        assert!(will.retain);
        assert_eq!(will.topic.as_slice(), b"atelier/sensor/status");
        assert_eq!(will.payload.as_slice(), payload);
        let diagnostic = format!("{will:?}");
        assert!(!diagnostic.contains("sensitive"));
        assert!(!diagnostic.contains("atelier"));
        assert!(matches!(
            decode(0x10, &connect(EXPIRY, b"plain"), BOUNDS),
            Ok(Packet::Connect(Connect { will: None, .. }))
        ));
    }

    #[test]
    fn a_will_keeps_its_qos_and_its_properties() {
        for (flags, qos) in [
            (0x04, mqttiumd_contract::packet::Qos::AtMostOnce),
            (0x14, mqttiumd_contract::packet::Qos::ExactlyOnce),
            (0x24, mqttiumd_contract::packet::Qos::AtMostOnce),
            (0x34, mqttiumd_contract::packet::Qos::ExactlyOnce),
            (0x0c, mqttiumd_contract::packet::Qos::AtLeastOnce),
        ] {
            let Ok(Packet::Connect(Connect {
                will: Some(will), ..
            })) = decode(
                0x10,
                &will_connect(EXPIRY, &[], flags, b"a/b", b"offline"),
                BOUNDS,
            )
            else {
                panic!("Will flags {flags:#04x} refused");
            };
            assert_eq!(will.qos, qos);
            assert_eq!(will.retain, flags & 0x20 != 0);
        }
        let of = |properties: &[u8]| {
            let body = will_connect(EXPIRY, properties, 0x0c, b"a/b", b"offline");
            let Ok(Packet::Connect(connect)) = decode(0x10, &body, BOUNDS) else {
                panic!("refused: {properties:02x?}");
            };
            connect.will.unwrap().properties
        };
        assert!(of(&[]) == WillProperties::default());
        assert_eq!(of(&[0x18, 0, 0, 1, 2]).delay, 258);
        assert_eq!(of(&[0x02, 0, 0, 0, 0]).expiry, Some(0));
        // Those of its message are read as in a PUBLISH.
        let message = [
            &[0x01, 1][..],
            &[0x26, 0, 1, b'k', 0, 1, b'v'],
            &[0x03, 0, 1, b'x'],
            &[0x26, 0, 1, b'a', 0, 0],
            &[0x08, 0, 1, b'y'],
            &[0x09, 0, 1, 0xff],
        ]
        .concat();
        let mut publish = vec![0, 1, b't', message.len() as u8];
        publish.extend(&message);
        let Ok(Packet::Core(InboundPacket::Publish { properties, .. })) =
            decode(0x30, &publish, BOUNDS)
        else {
            panic!("PUBLISH");
        };
        assert!(properties.is_some());
        let all = [&[0x18, 0, 0, 0, 9][..], &message, &[0x02, 0, 0, 0, 7]].concat();
        let expected = WillProperties {
            delay: 9,
            expiry: Some(7),
            message: properties,
        };
        assert!(of(&all) == expected);
    }

    #[test]
    fn a_will_that_is_not_the_text_it_says_is_refused() {
        let of = |format, payload: &[u8]| {
            let body = will_connect(EXPIRY, &[0x01, format], 0x0c, b"a/b", payload);
            decode(0x10, &body, BOUNDS).map(|_| ())
        };
        assert_eq!((of(1, b"\xc3\xa9"), of(0, b"\xff")), (Ok(()), Ok(())));
        let error = of(1, b"\xff").unwrap_err();
        assert_eq!(
            (error.code(), error.reason_code()),
            ("WillPayloadFormatInvalid", 0x99)
        );
        assert_eq!(error.peer_maximum(), Some(u32::MAX));
    }

    #[test]
    fn will_malformed_and_duplicate_properties_keep_their_protocol_causes() {
        for properties in [
            &[0x18, 0, 0, 0, 0, 0x18, 0, 0, 0, 0][..],
            &[0x02, 0, 0, 0, 1, 0x02, 0, 0, 0, 2][..],
        ] {
            assert_eq!(
                decode(
                    0x10,
                    &will_connect(EXPIRY, properties, 0x0c, b"a/b", b"offline"),
                    BOUNDS
                )
                .unwrap_err()
                .code(),
                "DuplicateProperty"
            );
        }
        kind(
            decode(
                0x10,
                &will_connect(EXPIRY, &[0x18, 0], 0x0c, b"a/b", b"offline"),
                BOUNDS,
            ),
            ErrorKind::Malformed,
        );
        kind(
            decode(
                0x10,
                &will_connect(EXPIRY, &[0x11, 0, 0, 0, 0], 0x0c, b"a/b", b"offline"),
                BOUNDS,
            ),
            ErrorKind::Protocol,
        );
        for name in [b"".as_slice(), b"a/+", b"a/#"] {
            assert_eq!(
                decode(
                    0x10,
                    &will_connect(EXPIRY, &[], 0x0c, name, b"offline"),
                    BOUNDS
                )
                .unwrap_err()
                .code(),
                "InvalidTopicName"
            );
        }
        for flags in [0x08, 0x10, 0x20] {
            let error = decode(
                0x10,
                &will_connect(EXPIRY, &[], flags, b"a/b", b"offline"),
                BOUNDS,
            )
            .unwrap_err();
            assert_eq!(
                (error.kind(), error.code(), error.reason_code()),
                (ErrorKind::Protocol, "InvalidWillFlags", 0x82),
                "flags {flags:#04x}"
            );
        }
    }

    /// MQTT 5 §3.1.2.6 [MQTT-3.1.2-12]: Will QoS 3 is a Malformed Packet,
    /// with or without the Will Flag. A Will QoS or Will Retain bit without
    /// the Will Flag parses and is forbidden data: a Protocol Error. Neither
    /// supplies a response limit, so both are closed without a CONNACK.
    #[test]
    fn reserved_will_qos_is_a_malformed_packet() {
        for flags in [0x18, 0x1c, 0x38, 0x3c] {
            let error = decode(
                0x10,
                &will_connect(EXPIRY, &[], flags, b"a/b", b"offline"),
                BOUNDS,
            )
            .unwrap_err();
            assert_eq!(
                (error.kind(), error.code(), error.reason_code()),
                (ErrorKind::Malformed, "ReservedWillQos", 0x81),
                "flags {flags:#04x}"
            );
            assert_eq!(error.peer_maximum(), None, "flags {flags:#04x}");
        }
    }

    /// MQTT 5 §3.3.2.1 and §3.3.4: a zero-length Topic Name without a Topic
    /// Alias is a Protocol Error (0x82). Topic Name Invalid (0x90) stays the
    /// reason of a name that is present and not acceptable.
    #[test]
    fn an_empty_publish_topic_without_an_alias_is_a_protocol_error() {
        for (first, body) in [
            (0x30, &b"\0\0\0payload"[..]),
            (0x32, &b"\0\0\0\x07\0payload"[..]),
            (0x34, &b"\0\0\0\x07\0payload"[..]),
        ] {
            let error = decode(first, body, BOUNDS).unwrap_err();
            assert_eq!(
                (error.kind(), error.code(), error.reason_code()),
                (ErrorKind::Protocol, "EmptyTopicName", 0x82),
                "first byte {first:#04x}"
            );
        }
        kind(
            decode_for(Version::V311, 0x30, b"\0\0payload", BOUNDS),
            ErrorKind::Protocol,
        );
        // Without `TopicAliases` none is allowed: it is refused first.
        let alias = decode(0x30, b"\0\0\x03\x23\0\x01payload", BOUNDS).unwrap_err();
        assert_eq!(alias.reason_code(), 0x94);
        let wildcard = decode(0x30, b"\0\x03a/+\0payload", BOUNDS).unwrap_err();
        assert_eq!(
            (wildcard.code(), wildcard.reason_code()),
            ("InvalidTopicName", 0x90)
        );
        let will = decode(
            0x10,
            &will_connect(EXPIRY, &[], 0x0c, b"", b"offline"),
            BOUNDS,
        )
        .unwrap_err();
        assert_eq!(
            (will.code(), will.reason_code()),
            ("InvalidTopicName", 0x90)
        );
        let response = decode(0x30, b"\0\x03a/b\x03\x08\0\0payload", BOUNDS).unwrap_err();
        assert_eq!(
            (response.code(), response.reason_code()),
            ("InvalidTopicName", 0x90)
        );
    }

    #[test]
    fn will_boundaries_are_checked_before_owned_field_copy() {
        let topic = vec![b't'; BOUNDS.max_topic];
        let payload = vec![b'p'; BOUNDS.max_payload];
        assert!(
            decode(
                0x10,
                &will_connect(EXPIRY, &[], 0x0c, &topic, &payload),
                BOUNDS
            )
            .is_ok()
        );
        for (name, reason, body) in [
            (
                "WillTopicTooLarge",
                0x90,
                will_connect(EXPIRY, &[], 0x0c, &vec![b't'; BOUNDS.max_topic + 1], b"p"),
            ),
            (
                "WillPayloadTooLarge",
                0x95,
                will_connect(EXPIRY, &[], 0x0c, b"t", &vec![b'p'; BOUNDS.max_payload + 1]),
            ),
        ] {
            let error = decode(0x10, &body, BOUNDS).unwrap_err();
            assert_eq!((error.code(), error.reason_code()), (name, reason));
            assert_eq!(error.kind(), ErrorKind::Oversized);
        }
    }

    /// A topic has a most of levels, in a PUBLISH with properties or without
    /// and in a Will: one more is answered Topic Name invalid.
    #[test]
    fn a_topic_of_too_many_levels_is_refused() {
        let most = vec![b'/'; MAX_SEPARATORS];
        let more = vec![b'/'; MAX_SEPARATORS + 1];
        let publish = |topic: &[u8], properties: &[u8]| {
            let size = u16::try_from(topic.len()).unwrap().to_be_bytes();
            [&size[..], topic, properties, b"p"].concat()
        };
        for properties in [&b"\0"[..], b"\x02\x01\0"] {
            assert!(decode(0x30, &publish(&most, properties), BOUNDS).is_ok());
            let error = decode(0x30, &publish(&more, properties), BOUNDS).unwrap_err();
            assert_eq!((error.code(), error.reason_code()), ("TopicTooDeep", 0x90));
        }
        let will = |topic: &[u8]| will_connect(EXPIRY, &[], 0x0c, topic, b"p");
        assert!(decode(0x10, &will(&most), BOUNDS).is_ok());
        let error = decode(0x10, &will(&more), BOUNDS).unwrap_err();
        assert_eq!(
            (error.code(), error.reason_code()),
            ("WillTopicTooDeep", 0x90)
        );
    }

    #[test]
    fn disconnect_will_disposition_and_session_policy_are_independent() {
        assert_eq!(
            decode(0xe0, &[4], BOUNDS).unwrap(),
            Packet::Disconnect {
                expiry: None,
                publish_will: true
            }
        );
        assert_eq!(
            decode(0xe0, &[4, 5, 0x11, 0, 0, 0, 0], BOUNDS).unwrap(),
            Packet::Disconnect {
                expiry: Some(SessionExpiry::OnDisconnect),
                publish_will: true
            }
        );
        assert_eq!(
            decode(0xe0, &[0, 5, 0x11, 0, 0, 0, 5], BOUNDS).unwrap(),
            Packet::Disconnect {
                expiry: Some(SessionExpiry::After(5)),
                publish_will: false
            }
        );
    }

    /// MQTT 5 §3.14.2.1: every reason code a client may send is a
    /// disconnection, not a refused packet. §3.14.2.2.2: its Session Expiry
    /// Interval is carried whatever the reason. §3.1.2.5: only 0x00 discards
    /// the Will.
    #[test]
    fn every_legal_client_disconnect_reason_carries_its_expiry_and_publishes_the_will() {
        for reason in [
            4u8, 0x80, 0x81, 0x82, 0x83, 0x90, 0x93, 0x94, 0x95, 0x96, 0x97, 0x98, 0x99,
        ] {
            assert_eq!(
                decode(0xe0, &[reason], BOUNDS),
                Ok(Packet::Disconnect {
                    expiry: None,
                    publish_will: true
                }),
                "reason {reason:#04x}"
            );
            assert_eq!(
                decode(0xe0, &[reason, 5, 0x11, 0, 0, 0, 0], BOUNDS),
                Ok(Packet::Disconnect {
                    expiry: Some(SessionExpiry::OnDisconnect),
                    publish_will: true
                }),
                "reason {reason:#04x} with Session Expiry Interval 0"
            );
        }
    }

    #[test]
    fn session_connect_matrix_keeps_absent_zero_infinite_and_clean_start_explicit() {
        for clean_start in [false, true] {
            for (properties, expected) in [
                (&[][..], SessionExpiry::OnDisconnect),
                (&[0x11, 0, 0, 0, 0][..], SessionExpiry::OnDisconnect),
                (EXPIRY, SessionExpiry::Never),
                (&[0x11, 0, 0, 0, 1][..], SessionExpiry::After(1)),
                (
                    &[0x11, 255, 255, 255, 254][..],
                    SessionExpiry::After(u32::MAX - 1),
                ),
            ] {
                let mut body = connect(properties, b"lifecycle-client");
                body[7] = if clean_start { 2 } else { 0 };
                let Packet::Connect(value) = decode(0x10, &body, BOUNDS).unwrap() else {
                    panic!("CONNECT");
                };
                assert_eq!(value.clean_start, clean_start);
                assert_eq!(value.expiry, expected);
            }
        }
    }

    #[test]
    fn disconnect_retains_override_and_checks_its_domain_before_runtime_policy() {
        assert_eq!(
            decode(0xe0, &[], BOUNDS).unwrap(),
            Packet::Disconnect {
                expiry: None,
                publish_will: false
            }
        );
        assert_eq!(
            decode(0xe0, &[0, 5, 0x11, 0, 0, 0, 0], BOUNDS).unwrap(),
            Packet::Disconnect {
                expiry: Some(SessionExpiry::OnDisconnect),
                publish_will: false
            }
        );
        assert_eq!(
            decode(0xe0, &[0, 5, 0x11, 255, 255, 255, 255], BOUNDS).unwrap(),
            Packet::Disconnect {
                expiry: Some(SessionExpiry::Never),
                publish_will: false
            }
        );
        assert_eq!(
            decode(0xe0, &[0, 5, 0x11, 0, 0, 0, 7], BOUNDS).unwrap(),
            Packet::Disconnect {
                expiry: Some(SessionExpiry::After(7)),
                publish_will: false
            }
        );
        assert_eq!(
            decode(0xe0, &[0, 10, 0x11, 0, 0, 0, 0, 0x11, 0, 0, 0, 0], BOUNDS)
                .unwrap_err()
                .code(),
            "DuplicateProperty"
        );
        assert_eq!(
            decode(0xe0, &[0, 5, 0x11, 0], BOUNDS).unwrap_err().kind(),
            ErrorKind::Malformed
        );
    }

    #[test]
    fn session_refusal_never_invents_a_session_or_a_success_reason() {
        assert_eq!(session_refusal(0x97).unwrap(), [0x20, 3, 0, 0x97, 0]);
        assert!(session_refusal(0).is_err());
        assert!(session_refusal(0x92).is_err());
        assert_eq!(disconnect_reason(0x82), [0xe0, 2, 0x82, 0]);
    }

    /// A session open proved fenced is refused with Server unavailable:
    /// 0x88 in MQTT 5.0, return code 3 in MQTT 3.1.1, Session Present 0 in
    /// both. A capacity refusal keeps 0x97 and any other lifecycle
    /// rejection 0x80; MQTT 3.1.1 has only return code 3 for them all. It has
    /// a code of its own for credentials (0x86, 0x87).
    #[test]
    fn a_fenced_open_is_refused_as_server_unavailable_in_both_versions() {
        for (reason, legacy) in [(0x88, 3), (0x97, 3), (0x80, 3), (0x86, 4), (0x87, 5)] {
            assert_eq!(
                session_refusal_for(Version::V5, reason).unwrap(),
                [0x20, 3, 0, reason, 0],
                "{reason:#04x}"
            );
            assert_eq!(
                session_refusal_for(Version::V311, reason).unwrap(),
                [0x20, 2, 0, legacy],
                "{reason:#04x}"
            );
        }
    }

    #[test]
    fn a_nonzero_disconnect_expiry_is_decoded_for_the_runtime_context_rule() {
        // The CONNECT0→DISCONNECTnonzero rule needs the CONNECT value: the
        // codec hands the override to the runtime whatever the reason.
        assert_eq!(
            decode(0xe0, &[0x80, 5, 0x11, 0, 0, 0, 7], BOUNDS),
            Ok(Packet::Disconnect {
                expiry: Some(SessionExpiry::After(7)),
                publish_will: true
            })
        );
        kind(
            decode(0xe0, &[0x80, 5, 0x11, 0], BOUNDS),
            ErrorKind::Malformed,
        );
    }

    fn kind(result: Result<Packet, Error>, expected: ErrorKind) {
        assert_eq!(result.expect_err("must refuse").kind, expected);
    }

    #[test]
    fn a_header_is_complete_before_its_body_and_keeps_a_bounded_size() {
        assert_eq!(header(&[], 65_536).unwrap(), None);
        assert_eq!(header(&[0x34], 65_536).unwrap(), None);
        assert_eq!(header(&[0x34, 0x80], 65_536).unwrap(), None);
        assert_eq!(
            header(&[0x34, 0x80, 1], 131).unwrap(),
            Some(Header {
                first: 0x34,
                remaining: 128,
                encoded_len: 3
            })
        );
        assert_eq!(
            header(&[0x34, 0x80, 1], 130).unwrap_err().kind,
            ErrorKind::Oversized
        );
    }

    #[test]
    fn remaining_length_is_canonical_and_at_most_four_bytes() {
        for bytes in [vec![0x34, 0x80, 0], vec![0x34, 0xff, 0xff, 0xff, 0x80]] {
            assert_eq!(
                header(&bytes, 65_536).unwrap_err().kind,
                ErrorKind::Malformed
            );
        }
    }

    #[test]
    fn the_profile_connect_accepts_expiry_and_applies_common_limits() {
        let mut props = EXPIRY.to_vec();
        props.extend_from_slice(&[0x21, 0, 7, 0x22, 0, 6, 0x27, 0, 1, 0, 0, 0x17, 0]);
        let Packet::Connect(c) =
            decode(0x10, &connect(&props, b"external-client"), BOUNDS).unwrap()
        else {
            panic!("CONNECT")
        };
        assert_eq!(c.client_id.as_slice(), b"external-client");
        assert_eq!(c.keep_alive, 30);
        assert_eq!(c.receive_maximum, 7);
        assert_eq!(c.topic_alias_maximum, 6);
        assert_eq!(c.max_packet_size, 65_536);
        assert!(!c.request_problem_information);
    }

    #[test]
    fn a_tiny_nonzero_peer_limit_is_retained_for_the_writer() {
        let mut props = EXPIRY.to_vec();
        props.extend_from_slice(&[0x27, 0, 0, 0, 1]);
        let Packet::Connect(c) = decode(0x10, &connect(&props, b"small"), BOUNDS).unwrap() else {
            panic!("CONNECT")
        };
        assert_eq!(c.max_packet_size, 1);
    }

    #[test]
    fn an_unsupported_connect_retains_its_validated_response_limit() {
        let mut props = vec![0x11, 0, 0, 0, 7];
        props.extend_from_slice(&[0x27, 0, 0, 0, 3]);
        // A user name remains outside this profile.
        let mut clean = with_user_name(connect(&props, b"small-refusal"));
        clean[7] |= 2;
        let error = decode(0x10, &clean, BOUNDS).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unsupported);
        assert_eq!(error.peer_maximum(), Some(3));
        assert!(refusal(error, true).len() > error.peer_maximum().unwrap() as usize);

        let finite = decode(
            0x10,
            &with_user_name(connect(&[0x11, 0, 0, 0, 7], b"unsupported-user-name")),
            BOUNDS,
        )
        .unwrap_err();
        assert_eq!(finite.peer_maximum(), Some(u32::MAX));
        clean.pop();
        assert_eq!(
            decode(0x10, &clean, BOUNDS).unwrap_err().peer_maximum(),
            None
        );
        let mut duplicate = props;
        duplicate.extend_from_slice(&[0x27, 0, 0, 0, 2]);
        assert_eq!(
            decode(0x10, &connect(&duplicate, b"bad"), BOUNDS)
                .unwrap_err()
                .peer_maximum(),
            None
        );
    }

    #[test]
    fn profile_refusals_differ_from_malformed_or_contradictory_properties() {
        kind(
            decode(
                0x10,
                &with_user_name(connect(&[0x11, 0, 0, 0, 7], b"client")),
                BOUNDS,
            ),
            ErrorKind::Unsupported,
        );
        let mut duplicate = EXPIRY.to_vec();
        duplicate.extend_from_slice(EXPIRY);
        kind(
            decode(0x10, &connect(&duplicate, b"client"), BOUNDS),
            ErrorKind::Protocol,
        );
        let mut zero = EXPIRY.to_vec();
        zero.extend_from_slice(&[0x21, 0, 0]);
        kind(
            decode(0x10, &connect(&zero, b"client"), BOUNDS),
            ErrorKind::Protocol,
        );
        let mut bad = EXPIRY.to_vec();
        bad.extend_from_slice(&[0x27, 1]);
        kind(
            decode(0x10, &connect(&bad, b"client"), BOUNDS),
            ErrorKind::Malformed,
        );
    }

    #[test]
    fn utf8_and_client_boundaries_are_checked_before_owned_packets() {
        for client in [&b"bad\0id"[..], &b"\xc0\x80"[..], &b"bad\x1fid"[..]] {
            kind(
                decode(0x10, &connect(EXPIRY, client), BOUNDS),
                ErrorKind::Malformed,
            );
        }
        let client = vec![b'x'; 1025];
        kind(
            decode(0x10, &connect(EXPIRY, &client), BOUNDS),
            ErrorKind::Oversized,
        );
    }

    #[test]
    fn retained_flags_are_encoded_without_inventing_qos0_identifiers() {
        let topic = SharedBytes::copy_from(b"a/b", 1024).unwrap();
        let payload = SharedBytes::copy_from(b"state", 32768).unwrap();
        let qos0 = encode_qos0_retained(&topic, &payload, true).unwrap();
        assert_eq!(qos0[0], 0x31);
        let Packet::Core(InboundPacket::Publish {
            qos,
            retain,
            packet_id,
            ..
        }) = decode(qos0[0], &qos0[2..], BOUNDS).unwrap()
        else {
            panic!("publish")
        };
        assert_eq!(qos, Qos::AtMostOnce);
        assert!(retain);
        assert_eq!(packet_id, None);
        let qos1 = encode_publish_retained(
            OutboundPacketId::new(7).unwrap(),
            &topic,
            &payload,
            false,
            true,
        )
        .unwrap();
        assert_eq!(qos1[0], 0x33);
        assert_eq!(
            encode_publish_retained(
                OutboundPacketId::new(7).unwrap(),
                &topic,
                &payload,
                true,
                false
            )
            .unwrap()[0],
            0x3a
        );
    }

    #[test]
    fn qos2_publish_and_pubrel_enter_the_existing_core() {
        let body = b"\0\x03a/b\0\x07\0payload";
        let Packet::Core(InboundPacket::Publish {
            topic,
            qos,
            retain,
            dup,
            packet_id,
            payload,
            expiry: None,
            properties: None,
        }) = decode(0x3c, body, BOUNDS).unwrap()
        else {
            panic!("PUBLISH")
        };
        assert_eq!(topic.as_slice(), b"a/b");
        assert_eq!(qos, Qos::ExactlyOnce);
        assert!(!retain);
        assert!(dup);
        assert_eq!(packet_id.unwrap().get(), 7);
        assert_eq!(payload.as_slice(), b"payload");
        for body in [&[0, 7][..], &[0, 7, 0][..], &[0, 7, 0, 0][..]] {
            assert_eq!(
                decode(0x62, body, BOUNDS).unwrap(),
                Packet::Core(InboundPacket::Pubrel {
                    packet_id: InboundPacketId::new(7).unwrap()
                })
            );
        }
    }

    /// Every Reason Code a client may give, packet by packet (MQTT 5 tables
    /// 3-4 to 3-7, and 3-10 where a client is the sender), is taken; the
    /// others are a Protocol Error. No code of an AUTH is served, since no
    /// authentication method is ever agreed.
    #[test]
    fn every_reason_code_a_client_may_send_is_taken_and_no_other() {
        const PUBLISH_ANSWER: &[u8] = &[0, 0x10, 0x80, 0x83, 0x87, 0x90, 0x91, 0x97, 0x99];
        const RELEASE: &[u8] = &[0, 0x92];
        const DISCONNECT: &[u8] = &[
            0, 4, 0x80, 0x81, 0x82, 0x83, 0x90, 0x93, 0x94, 0x95, 0x96, 0x97, 0x98, 0x99,
        ];
        for (name, first, before, legal) in [
            ("PUBACK", 0x40, &[0, 7][..], PUBLISH_ANSWER),
            ("PUBREC", 0x50, &[0, 7], PUBLISH_ANSWER),
            ("PUBREL", 0x62, &[0, 7], RELEASE),
            ("PUBCOMP", 0x70, &[0, 7], RELEASE),
            ("DISCONNECT", 0xe0, &[], DISCONNECT),
            ("AUTH", 0xf0, &[], &[]),
        ] {
            for reason in 0..=u8::MAX {
                // Without a property length, then with an empty one.
                for after in [&[][..], &[0]] {
                    let decoded = decode(first, &[before, &[reason], after].concat(), BOUNDS);
                    if legal.contains(&reason) {
                        assert!(decoded.is_ok(), "{name} {reason:#04x}: {decoded:?}");
                    } else {
                        assert_eq!(
                            decoded.unwrap_err().kind(),
                            ErrorKind::Protocol,
                            "{name} {reason:#04x}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn qos1_publish_preserves_its_qos_identifier_and_dup_into_the_core() {
        let body = b"\0\x03a/b\0\x07\0payload";
        for (first, duplicate) in [(0x32, false), (0x3a, true)] {
            let decoded = decode(first, body, BOUNDS);
            assert!(
                decoded.is_ok(),
                "QoS 1 is part of the product profile: {decoded:?}"
            );
            let Packet::Core(InboundPacket::Publish {
                topic,
                qos,
                retain,
                dup,
                packet_id,
                payload,
                expiry: None,
                properties: None,
            }) = decoded.unwrap()
            else {
                panic!("PUBLISH")
            };
            assert_eq!(qos, Qos::AtLeastOnce);
            assert_eq!(topic.as_slice(), b"a/b");
            assert_eq!(payload.as_slice(), b"payload");
            assert_eq!(packet_id.unwrap().get(), 7);
            assert_eq!(dup, duplicate);
            assert!(!retain);
        }
    }

    #[test]
    fn puback_encodes_only_reasons_valid_for_its_packet_role() {
        let packet_id = InboundPacketId::new(7).unwrap();
        for (reason, expected) in [
            (PubackReason::Success, vec![0x40, 2, 0, 7]),
            (
                PubackReason::NoMatchingSubscribers,
                vec![0x40, 3, 0, 7, 0x10],
            ),
            (PubackReason::QuotaExceeded, vec![0x40, 3, 0, 7, 0x97]),
            (
                PubackReason::ImplementationSpecificError,
                vec![0x40, 3, 0, 7, 0x83],
            ),
        ] {
            assert_eq!(
                encode(OutboundFrame::Puback { packet_id, reason }).unwrap(),
                expected
            );
        }
        // PacketIdentifierNotFound cannot be represented by PubackReason.
        assert_eq!(
            encode(OutboundFrame::Pubrec {
                packet_id,
                reason: AckReason::PacketIdentifierNotFound,
            })
            .unwrap_err()
            .kind(),
            ErrorKind::Protocol,
        );
        assert_eq!(
            encode(OutboundFrame::Pubcomp {
                packet_id,
                reason: AckReason::QuotaExceeded,
            })
            .unwrap_err()
            .kind(),
            ErrorKind::Protocol,
        );
    }

    #[test]
    fn publish_restrictions_do_not_hide_invalid_fields() {
        assert!(decode(0x30, b"\0\x03a/b\0payload", BOUNDS).is_ok());
        assert!(matches!(
            decode(0x35, b"\0\x03a/b\0\x07\0payload", BOUNDS),
            Ok(Packet::Core(InboundPacket::Publish { retain: true, .. }))
        ));
        kind(
            decode(0x35, b"\0\x03a/b\0\0\0payload", BOUNDS),
            ErrorKind::Protocol,
        );
        kind(
            decode(0x34, b"\0\x03a/+\0\x07\0payload", BOUNDS),
            ErrorKind::Protocol,
        );
        kind(
            decode(0x34, b"\0\x03a/b\0\x07\x02\x0b\x01payload", BOUNDS),
            ErrorKind::Protocol,
        );
    }

    /// MQTT 5 gives no meaning to a User Property outside a publication,
    /// to a Reason String, or to a request for Response Information the
    /// server is free not to answer: a broker that does not use them must
    /// still take the packet. What the packet says is what it says
    /// without them.
    #[test]
    fn information_the_broker_may_leave_unused_does_not_refuse_its_packet() {
        const USER: &[u8] = &[0x26, 0, 1, b'k', 0, 1, b'v'];
        const REASON: &[u8] = &[0x1f, 0, 3, b'w', b'h', b'y'];
        let with = |properties: &[&[u8]]| -> Vec<u8> {
            let joined = properties.concat();
            let mut out = vec![u8::try_from(joined.len()).unwrap()];
            out.extend_from_slice(&joined);
            out
        };
        // CONNECT: a repeated User Property and Request Response Information 1.
        let plain = decode(0x10, &connect(EXPIRY, b"plain"), BOUNDS).unwrap();
        let informed = decode(
            0x10,
            &connect(&[EXPIRY, USER, USER, &[0x19, 1]].concat(), b"plain"),
            BOUNDS,
        )
        .unwrap();
        assert_eq!(format!("{informed:?}"), format!("{plain:?}"));
        // SUBSCRIBE and UNSUBSCRIBE.
        for (first, tail) in [(0x82, &[0, 1, b't', 1][..]), (0xa2, &[0, 1, b't'][..])] {
            let body = |properties: &[&[u8]]| [&[0, 9][..], &with(properties), tail].concat();
            assert_eq!(
                decode(first, &body(&[USER, USER]), BOUNDS).unwrap(),
                decode(first, &body(&[]), BOUNDS).unwrap()
            );
        }
        // The four acknowledgements a client sends, with their Reason Code.
        for first in [0x40, 0x50, 0x62, 0x70] {
            let body = |properties: &[&[u8]]| [&[0, 9, 0][..], &with(properties)].concat();
            assert_eq!(
                decode(first, &body(&[REASON, USER]), BOUNDS).unwrap(),
                decode(first, &[0, 9], BOUNDS).unwrap(),
                "packet {first:#x}"
            );
        }
        // DISCONNECT.
        assert_eq!(
            decode(0xe0, &[&[0][..], &with(&[REASON, USER])].concat(), BOUNDS).unwrap(),
            decode(0xe0, &[], BOUNDS).unwrap()
        );
        // A Reason String stays single, and a PUBLISH carries its User Property
        // into the core for end-to-end forwarding (ADR 0053).
        assert_eq!(
            decode(
                0x40,
                &[&[0, 9, 0][..], &with(&[REASON, REASON])].concat(),
                BOUNDS
            )
            .unwrap_err()
            .code(),
            "DuplicateProperty"
        );
        let Packet::Core(InboundPacket::Publish {
            properties: Some(props),
            ..
        }) = decode(
            0x30,
            &[&[0, 1, b't'][..], &with(&[USER]), b"x"].concat(),
            BOUNDS,
        )
        .unwrap()
        else {
            panic!("PUBLISH with User Property must be accepted");
        };
        assert!(props.user_properties.iter().eq([(&b"k"[..], &b"v"[..])]));
        // Other properties between them neither part them nor move them.
        let pairs: [&[u8]; 5] = [
            b"\x26\0\x01a\0\x011",
            b"\x26\0\x01b\0\x012",
            b"\x26\0\x01a\0\x013",
            b"\x26\0\x01c\0\x014",
            b"\x26\0\x01b\0\x015",
        ];
        let [first, second, third, fourth, fifth] = pairs;
        let Packet::Core(InboundPacket::Publish {
            properties: Some(props),
            ..
        }) = decode(
            0x30,
            &[
                &[0, 1, b't'][..],
                &with(&[
                    first,
                    second,
                    b"\x03\0\x01c",
                    third,
                    b"\x01\x01",
                    fourth,
                    fifth,
                ]),
                b"x",
            ]
            .concat(),
            BOUNDS,
        )
        .unwrap()
        else {
            panic!("PUBLISH with User Properties must be accepted");
        };
        assert_eq!(props.user_properties.as_block(), pairs.concat());
        assert_eq!(props.content_type.as_ref().unwrap().as_slice(), b"c");
    }

    #[test]
    fn duplicate_unsupported_properties_are_still_a_protocol_error() {
        let body = b"\0\x03a/b\0\x07\x08\x03\0\x01x\x03\0\x01ypayload";
        kind(decode(0x34, body, BOUNDS), ErrorKind::Protocol);
    }

    #[test]
    fn ping_and_disconnect_do_not_fabricate_store_packets() {
        assert_eq!(
            decode(0xc0, &[], BOUNDS).unwrap(),
            Packet::Core(InboundPacket::Pingreq)
        );
        assert_eq!(
            decode(0xe0, &[], BOUNDS).unwrap(),
            Packet::Disconnect {
                expiry: None,
                publish_will: false
            }
        );
        kind(decode(0xc0, &[0], BOUNDS), ErrorKind::Malformed);
        kind(decode(0x60, &[0, 7], BOUNDS), ErrorKind::Malformed);
    }

    /// The filter of a shared subscription is read whole, without No Local
    /// (MQTT-3.8.3-4). One that lacks its name or its filter is a Protocol Error
    /// in MQTT 5; MQTT 3.1.1 does not know of them, and the client may be told
    /// that this one is refused.
    #[test]
    fn a_shared_subscription_is_read() {
        let subscribe = |version, filter: &[u8], options| {
            let properties: &[u8] = if version == Version::V5 { &[0] } else { &[] };
            let length = (filter.len() as u16).to_be_bytes();
            let body = [&[0, 1], properties, &length, filter, &[options]].concat();
            decode_for(version, 0x82, &body, BOUNDS)
        };
        for version in [Version::V5, Version::V311] {
            for filter in ["$share/g/t", "$share/g/+/#", "$share/g//", "$shared/g"] {
                let read = subscribe(version, filter.as_bytes(), 1).unwrap();
                let Packet::Core(InboundPacket::Subscribe { filters, .. }) = read else {
                    panic!("{filter}: {read:?}");
                };
                assert_eq!(filters.as_slice()[0].filter.as_slice(), filter.as_bytes());
            }
            for filter in ["$share/g", "$share/g/", "$share//t", "$share/+/t"] {
                let read = subscribe(version, filter.as_bytes(), 0);
                match version {
                    Version::V5 => assert_eq!(read.unwrap_err().reason, 0x82, "{filter}"),
                    Version::V311 => assert!(read.is_ok(), "{filter}"),
                }
            }
            let misplaced = subscribe(version, b"$share/g/a/#/b", 0).unwrap_err();
            assert_eq!(misplaced.code, "InvalidTopicFilter");
        }
        // The name of a group in MQTT 5, and the wrong place of a wildcard in a
        // filter of MQTT 3.1.1.
        let in_the_name = |version| subscribe(version, b"$share/a#/t", 0).unwrap_err();
        assert_eq!(in_the_name(Version::V5).reason, 0x82);
        assert_eq!(in_the_name(Version::V311).code, "InvalidTopicFilter");
        let no_local = subscribe(Version::V5, b"$share/g/t", 4).unwrap_err();
        assert_eq!(
            (no_local.reason, no_local.code),
            (0x82, "InvalidSubscriptionOptions")
        );
    }

    /// What the broker does not support is refused with the reason that the
    /// specification names, not with a generic one: an Authentication Method
    /// (0x8C).
    #[test]
    fn an_authentication_method_is_refused_with_its_own_reason() {
        let authenticated = decode(
            0x10,
            b"\0\x04MQTT\x05\x02\0\x1e\x06\x15\0\x03abc\0\x03cid",
            BOUNDS,
        )
        .unwrap_err();
        assert_eq!(authenticated.reason, 0x8c, "{}", authenticated.code);
    }

    /// The Subscription Identifier of a SUBSCRIBE is that of each of its filters,
    /// however many requests they make, and it is given once, from 1
    /// (3.8.2.1.2). No other packet of a client has one ([MQTT-3.3.4-6]).
    #[test]
    fn a_subscription_identifier_is_that_of_each_filter_of_its_packet() {
        let ids = |packet: InboundPacket| {
            let InboundPacket::Subscribe { filters, .. } = packet else {
                panic!("subscribe");
            };
            let ids = filters.as_slice().iter().map(|filter| filter.identifier);
            ids.map(|id| id.map(SubscriptionId::get))
                .collect::<Vec<_>>()
        };
        let filters = |count: usize| b"\0\x01t\0".repeat(count);
        let body =
            |properties: &[u8], count| [&b"\0\x01"[..], properties, &filters(count)].concat();
        for (properties, id) in [
            (&b"\0"[..], None),
            (b"\x02\x0b\x01", Some(1)),
            (b"\x05\x0b\xff\xff\xff\x7f", Some(268_435_455)),
        ] {
            let Packet::Core(packet) = decode(0x82, &body(properties, 2), BOUNDS).unwrap() else {
                panic!("one request");
            };
            assert_eq!(ids(packet), [id; 2]);
            let body = body(properties, MAX_FILTERS + 1);
            let Packet::Requests(mut requests) = decode(0x82, &body, BOUNDS).unwrap() else {
                panic!("two requests");
            };
            for count in [MAX_FILTERS, 1] {
                let request = requests.next_request(&body, &mut Vec::new()).unwrap();
                assert_eq!(ids(request.unwrap()), vec![id; count]);
            }
        }
        for wrong in [
            &b"\x02\x0b\0"[..],
            b"\x04\x0b\x01\x0b\x01",
            b"\x04\x0b\x01\x0b\x02",
        ] {
            kind(decode(0x82, &body(wrong, 1), BOUNDS), ErrorKind::Protocol);
        }
        let removed = decode(0xa2, b"\0\x01\x02\x0b\x01\0\x01t", BOUNDS);
        kind(removed, ErrorKind::Protocol);
        let published = decode(0x30, b"\0\x01t\x02\x0b\x01", BOUNDS);
        kind(published, ErrorKind::Protocol);
    }

    /// The copy of a receiver carries its identifiers, each in a property of its
    /// own ([MQTT-3.3.4-3]), beside the properties of the message; a client of
    /// MQTT 3.1.1 gets none.
    #[test]
    fn a_copy_carries_the_identifiers_of_its_receiver() {
        let bytes = |text: &[u8]| SharedBytes::copy_from(text, 64).unwrap();
        let message = Arc::new(PublishProperties {
            content_type: Some(bytes(b"c")),
            user_properties: UserProperties::from_block(b"\x26\0\x01k\0\x01v").unwrap(),
            ..Default::default()
        });
        let ids = SubscriptionIds::from_block(&[0x0b, 5, 0x0b, 5, 0x0b, 0xc8, 1]).unwrap();
        let copy = PublishProperties::of_copy(Some(message.clone()), Some(ids)).unwrap();
        let encode = |version, properties| {
            let (topic, payload) = (bytes(b"t"), bytes(b"p"));
            encode_qos0_with_properties(version, &topic, &payload, false, None, Some(properties))
                .map(|encoded| encoded.bytes)
                .unwrap()
        };
        let expected = [
            &b"\x30\x17\0\x01t\x12\x03\0\x01c"[..],
            b"\x0b\x05\x0b\x05\x0b\xc8\x01",
            b"\x26\0\x01k\0\x01vp",
        ];
        assert_eq!(encode(Version::V5, &copy), expected.concat());
        let older = encode(Version::V311, &message);
        assert_eq!(encode(Version::V311, &copy), older);
    }

    #[test]
    fn valid_subscription_options_reach_the_core_without_loss() {
        for bits in [0, 4, 8, 12, 16, 20, 24, 28, 32, 36, 40, 44] {
            let packet =
                decode(0x82, &[0, 1, 0, 0, 3, b'a', b'/', b'#', bits | 2], BOUNDS).unwrap();
            let Packet::Core(InboundPacket::Subscribe { filters, .. }) = packet else {
                panic!("subscribe");
            };
            assert_eq!(filters.as_slice()[0].options.bits(), bits);
            assert_eq!(filters.as_slice()[0].qos, Qos::ExactlyOnce);
        }
        // Retain Handling 3 and QoS 3 are protocol errors of defined fields.
        for bits in [0x30, 3] {
            kind(
                decode(0x82, &[0, 1, 0, 0, 3, b'a', b'/', b'#', bits], BOUNDS),
                ErrorKind::Protocol,
            );
        }
        // Reserved bits make the packet malformed (MQTT-3.8.3-5).
        for bits in [0x40, 0x80, 0xc0] {
            let error = decode(0x82, &[0, 1, 0, 0, 3, b'a', b'/', b'#', bits], BOUNDS).unwrap_err();
            assert_eq!((error.kind, error.reason), (ErrorKind::Malformed, 0x81));
        }
        kind(
            decode(0x82, b"\0\x01\0\0\x03a/#", BOUNDS),
            ErrorKind::Malformed,
        );
    }

    #[test]
    fn outbound_frames_are_mqtt5_and_advertise_only_implemented_features() {
        let packet = encode(OutboundFrame::Connack {
            session_present: false,
        })
        .unwrap();
        assert_eq!(&packet[..5], &[0x20, 22, 0, 0, 19]);
        assert_eq!(
            &packet[5..],
            &[
                0x21,
                0,
                20,
                0x27,
                ANNOUNCED[0],
                ANNOUNCED[1],
                ANNOUNCED[2],
                ANNOUNCED[3],
                0x25,
                1,
                0x22,
                0,
                10,
                0x28,
                1,
                0x29,
                1,
                0x2a,
                1
            ]
        );
        assert_eq!(encode(OutboundFrame::Pingresp).unwrap(), [0xd0, 0]);
        assert_eq!(
            encode(OutboundFrame::Pubrec {
                packet_id: InboundPacketId::new(7).unwrap(),
                reason: AckReason::Success
            })
            .unwrap(),
            [0x50, 2, 0, 7]
        );
    }

    #[test]
    fn server_only_disconnect_reasons_are_protocol_errors_from_a_client() {
        kind(decode(0xe0, &[0x87], BOUNDS), ErrorKind::Protocol);
    }

    #[test]
    fn a_refusal_never_sends_a_reason_from_the_wrong_packet_role() {
        let version = Error {
            kind: ErrorKind::Unsupported,
            code: "UnsupportedProtocolVersion",
            reason: 0x84,
            peer_maximum: None,
        };
        assert_eq!(refusal(version, true), [0x20, 3, 0, 0x84, 0]);
        assert_eq!(refusal(version, false), [0xe0, 2, 0x83, 0]);
        let impossible_success = Error {
            reason: 0,
            ..version
        };
        assert_eq!(refusal(impossible_success, false), [0xe0, 2, 0x83, 0]);
    }

    #[test]
    fn field_bounds_accept_the_boundary_and_refuse_one_byte_more() {
        let client = vec![b'c'; BOUNDS.max_client_id];
        assert!(decode(0x10, &connect(EXPIRY, &client), BOUNDS).is_ok());
        let body = |topic: &[u8], payload: &[u8]| {
            let mut b = (topic.len() as u16).to_be_bytes().to_vec();
            b.extend_from_slice(topic);
            b.extend_from_slice(&[0, 7, 0]);
            b.extend_from_slice(payload);
            b
        };
        let topic = vec![b't'; BOUNDS.max_topic];
        let payload = vec![b'x'; BOUNDS.max_payload];
        assert!(decode(0x34, &body(&topic, &payload), BOUNDS).is_ok());
        kind(
            decode(
                0x34,
                &body(&vec![b't'; BOUNDS.max_topic + 1], &payload),
                BOUNDS,
            ),
            ErrorKind::Oversized,
        );
        kind(
            decode(
                0x34,
                &body(&topic, &vec![b'x'; BOUNDS.max_payload + 1]),
                BOUNDS,
            ),
            ErrorKind::Oversized,
        );
    }

    #[test]
    fn utf8_bom_is_preserved_and_tails_are_validated() {
        let id = b"\xef\xbb\xbfclient";
        let Packet::Connect(c) = decode(0x10, &connect(EXPIRY, id), BOUNDS).unwrap() else {
            panic!("CONNECT")
        };
        assert_eq!(c.client_id.as_slice(), id);
        let mut will = connect(EXPIRY, b"will-client");
        will[7] = 4;
        kind(decode(0x10, &will, BOUNDS), ErrorKind::Malformed);
        will.extend_from_slice(&[5, 0x18, 0, 0, 0, 1, 0, 3, b'a', b'/', b'b', 0]);
        kind(decode(0x10, &will, BOUNDS), ErrorKind::Malformed);
        will.push(0);
        assert!(decode(0x10, &will, BOUNDS).is_ok());
    }

    #[test]
    fn a_finite_header_and_body_mutation_sweep_never_panics_or_owns_over_budget_fields() {
        let cases = [
            (0x10, connect(EXPIRY, b"bounded-client")),
            (0x34, b"\0\x03a/b\0\x07\0payload".to_vec()),
            (0x62, vec![0, 7]),
            (0xc0, vec![]),
            (0xe0, vec![]),
            (0x82, b"\0\x01\0\0\x03a/#\x02".to_vec()),
        ];
        let mut attempts = 0usize;
        let mut check = |first, body: &[u8]| {
            if let Ok(Packet::Core(InboundPacket::Publish { topic, payload, .. })) =
                decode(first, body, BOUNDS)
            {
                assert!(topic.len() <= BOUNDS.max_topic && payload.len() <= BOUNDS.max_payload);
            }
            attempts += 1;
        };
        for first in 0..=u8::MAX {
            let _ = header(&[first, 0], BOUNDS.max_packet);
            check(first, &[]);
        }
        for (first, body) in cases {
            for end in 0..=body.len() {
                check(first, &body[..end]);
            }
            for index in 0..body.len() {
                for byte in [0, 0x80, 0xff] {
                    let mut changed = body.clone();
                    changed[index] = byte;
                    check(first, &changed);
                }
            }
        }
        assert!(attempts < 2048);
        println!("bounded codec exploration: 256 headers and {attempts} bodies");
    }

    #[test]
    fn a_publish_frame_lends_its_allocation_to_a_payload_that_dominates_it() {
        let mut body = b"\0\x01t\0\x01\0".to_vec();
        body.extend_from_slice(&[7; 64]);
        let mut frame = FrameBytes::from(body.clone());
        let kept = decode_frame(Version::V5, 0x32, &mut frame, BOUNDS, None, None).expect("valid");
        assert_eq!(kept, decode(0x32, &body, BOUNDS).expect("valid"));
        assert!(frame.is_empty(), "the frame became the payload");

        // A payload smaller than what precedes it is copied when that
        // prefix is more than 64 bytes: the frame is not kept alive for it.
        let mut body = b"\0\x50".to_vec();
        body.extend_from_slice(&[b'a'; 80]);
        body.extend_from_slice(b"\0\x01\0p");
        let mut frame = FrameBytes::from(body.clone());
        let kept = decode_frame(Version::V5, 0x32, &mut frame, BOUNDS, None, None).expect("valid");
        assert_eq!(kept, decode(0x32, &body, BOUNDS).expect("valid"));
        assert_eq!(frame.as_slice(), body.as_slice());

        // A refused frame is left whole.
        let mut body = b"\0\x01#\0\x01\0".to_vec();
        body.extend_from_slice(&[7; 64]);
        let mut frame = FrameBytes::from(body.clone());
        assert!(decode_frame(Version::V5, 0x32, &mut frame, BOUNDS, None, None).is_err());
        assert_eq!(frame.as_slice(), body.as_slice());
    }
    /// A Topic Alias is given by a valid PUBLISH only, and read by all the
    /// decoders alike; the frame that is kept has its topic elsewhere.
    #[test]
    fn a_topic_alias_names_the_last_topic_it_was_given_with() {
        let mut aliases = TopicAliases::new(2);
        for (body, expected) in [
            (&b"\0\0\x03\x23\0\x01"[..], Err(0x82)),
            (b"\0\x01a\x03\x23\0\x01", Ok(&b"a"[..])),
            (b"\0\0\x03\x23\0\x01", Ok(b"a")),
            (b"\0\0\x03\x23\0\x02", Err(0x82)),
            (b"\0\x01b\x03\x23\0\x02", Ok(b"b")),
            // Refused: the alias keeps its topic.
            (b"\0\x01#\x03\x23\0\x01", Err(0x90)),
            (b"\0\x01c\x06\x23\0\x01\x23\0\x01", Err(0x82)),
            (b"\0\x01c\x03\x23\0\x03", Err(0x94)),
            (b"\0\0\x03\x23\0\x03", Err(0x94)),
            (b"\0\x01c\x03\x23\0\0", Err(0x94)),
            (b"\0\0\x03\x23\0\x01", Ok(b"a")),
            // Given again; a topic without an alias changes none.
            (b"\0\x01c\x03\x23\0\x01", Ok(b"c")),
            (b"\0\x01d\0", Ok(b"d")),
            (b"\0\0\x03\x23\0\x01", Ok(b"c")),
            (b"\0\0\x03\x23\0\x02", Ok(b"b")),
        ] {
            let body = [body, &[7; 64]].concat();
            let mut frame = FrameBytes::from(body.clone());
            let (mut copy, mut other) = (aliases.clone(), aliases.clone());
            let version = Version::V5;
            let kept = decode_frame(version, 0x30, &mut frame, BOUNDS, None, Some(&mut aliases));
            let read = decode_for_with(version, 0x30, &body, BOUNDS, None, Some(&mut copy));
            let judged = well_formed(version, 0x30, &body, BOUNDS, &mut other);
            assert_eq!(read, kept, "{body:02x?}");
            assert_eq!(
                judged,
                kept.as_ref().map(drop).map_err(|e| *e),
                "{body:02x?}"
            );
            let topic = match &kept {
                Ok(Packet::Core(InboundPacket::Publish { topic, .. })) => Ok(topic.as_slice()),
                Ok(other) => panic!("{other:?}"),
                Err(error) => Err(error.reason_code()),
            };
            assert_eq!(topic, expected, "{body:02x?}");
            for alias in [1, 2].map(|alias| NonZeroU16::new(alias).unwrap()) {
                let topics = [&aliases, &copy, &other].map(|table| table.topic(alias).cloned());
                assert!(topics.iter().all(|topic| *topic == topics[0]), "{topics:?}");
            }
        }
    }

    /// A PUBLISH body of `prefix` bytes before a payload of `payload`
    /// bytes: a topic of `prefix - 5` bytes, Packet Identifier 1, no
    /// property (MQTT 5).
    fn publish_body(prefix: usize, payload: usize) -> Vec<u8> {
        let topic = prefix - 5;
        let mut body = u16::try_from(topic).unwrap().to_be_bytes().to_vec();
        body.extend(std::iter::repeat_n(b'a', topic));
        body.extend_from_slice(b"\0\x01\0");
        assert_eq!(body.len(), prefix);
        body.extend(std::iter::repeat_n(7, payload));
        body
    }

    /// Whether `decode_frame` shared the frame with the payload (it took
    /// the frame) or copied the payload (it left the frame whole).
    fn shared(prefix: usize, payload: usize) -> bool {
        let body = publish_body(prefix, payload);
        let mut frame = FrameBytes::from(body.clone());
        let kept = decode_frame(Version::V5, 0x32, &mut frame, BOUNDS, None, None).expect("valid");
        assert_eq!(kept, decode(0x32, &body, BOUNDS).expect("valid"));
        frame.is_empty()
    }

    /// Review Q1: a shared frame keeps its prefix alive with the payload,
    /// and budgets count the payload only. A prefix of at most 64 bytes is
    /// shared whatever the payload, even an empty one.
    #[test]
    fn a_prefix_of_at_most_64_bytes_is_shared_with_any_payload() {
        assert!(shared(64, 1));
        assert!(shared(64, 0));
        assert!(shared(6, 0));
        assert!(!shared(65, 259), "65 bytes is past 64 and past a quarter");
    }

    /// Review Q1: past 64 bytes the prefix is shared only when it is at
    /// most a quarter of the payload; otherwise the payload is copied.
    #[test]
    fn a_longer_prefix_is_shared_only_with_four_times_its_payload() {
        assert!(shared(100, 400));
        assert!(shared(100, 401));
        assert!(!shared(100, 399));
        assert!(!shared(100, 100));
    }
}

/// Native witnesses of the conformance gate (lot 13, slice 4) for the
/// reason codes and flags the writer puts in each packet role: every value
/// a refusal, an acknowledgement or a CONNACK can carry, read as bytes.
#[cfg(test)]
mod reason_witnesses {
    use super::*;
    use mqttiumd_contract::ids::InboundPacketId;
    use mqttiumd_contract::packet::AckReason;

    /// The Connect Reason Codes of MQTT 5 section 3.2.2.2 other than success.
    const CONNECT_REFUSALS: &[u8] = &[
        0x80, 0x81, 0x82, 0x83, 0x84, 0x85, 0x86, 0x87, 0x88, 0x89, 0x8a, 0x8c, 0x90, 0x95, 0x97,
        0x99, 0x9a, 0x9b, 0x9c, 0x9d, 0x9f,
    ];
    /// The Disconnect Reason Codes of MQTT 5 section 3.14.2.1 a server may
    /// send (0x04 is the client's).
    const DISCONNECT_REASONS: &[u8] = &[
        0x00, 0x80, 0x81, 0x82, 0x83, 0x87, 0x89, 0x8b, 0x8d, 0x8e, 0x8f, 0x90, 0x93, 0x94, 0x95,
        0x96, 0x97, 0x98, 0x99, 0x9a, 0x9b, 0x9c, 0x9d, 0x9e, 0x9f, 0xa0, 0xa1, 0xa2,
    ];

    fn error(reason: u8) -> Error {
        Error {
            reason,
            ..protocol("Witness")
        }
    }

    fn bytes(frame: OutboundFrame) -> Vec<u8> {
        encode_frame_bytes(Version::V5, frame)
            .unwrap()
            .as_slice()
            .to_vec()
    }

    #[test]
    fn a_connack_sets_only_the_session_present_flag() {
        for present in [false, true] {
            let frame = bytes(OutboundFrame::Connack {
                session_present: present,
            });
            assert_eq!(
                frame[2],
                u8::from(present),
                "conformance-assert: connack-flags (Session Present {present}: {frame:02x?})"
            );
        }
    }

    #[test]
    fn every_connack_refusal_carries_a_connect_reason_code() {
        for present in [false, true] {
            let frame = bytes(OutboundFrame::Connack {
                session_present: present,
            });
            assert!(
                frame.len() >= 4
                    && frame[0] == 0x20
                    && frame[1] < 0x80
                    && frame[2] == u8::from(present)
                    && frame[3] == 0x00,
                "conformance-assert: connack-reason (success Session Present {present}: {frame:02x?})"
            );
        }
        for reason in 0..=u8::MAX {
            let frame = refusal(error(reason), true);
            assert!(
                frame[..3] == [0x20, 3, 0] && CONNECT_REFUSALS.contains(&frame[3]),
                "conformance-assert: connack-reason (error reason {reason:#04x}: {frame:02x?})"
            );
            if CONNECT_REFUSALS.contains(&reason) {
                assert_eq!(frame[3], reason, "a Connect Reason Code is kept");
            }
        }
        let mut session_refusals = 0usize;
        for reason in 0..=u8::MAX {
            if let Ok(frame) = session_refusal_for(Version::V5, reason) {
                session_refusals += 1;
                assert!(
                    frame.len() >= 4
                        && frame[..3] == [0x20, 3, 0]
                        && CONNECT_REFUSALS.contains(&frame[3]),
                    "conformance-assert: connack-reason (session refusal {reason:#04x}: {frame:02x?})"
                );
            }
        }
        assert!(
            session_refusals > 0,
            "conformance-guard: session-refusal-path-exercised"
        );
    }

    #[test]
    fn every_server_disconnect_carries_a_disconnect_reason_code() {
        for reason in 0..=u8::MAX {
            let frame = refusal(error(reason), false);
            assert!(
                frame[0] == 0xe0 && DISCONNECT_REASONS.contains(&frame[2]),
                "conformance-assert: disconnect-reason (error reason {reason:#04x}: {frame:02x?})"
            );
        }
    }

    #[test]
    fn every_pubrec_reason_is_a_pubrec_reason_code() {
        let packet_id = InboundPacketId::new(7).unwrap();
        let mut written = Vec::new();
        for reason in [
            AckReason::Success,
            AckReason::QuotaExceeded,
            AckReason::ImplementationSpecificError,
        ] {
            written.push(bytes(OutboundFrame::Pubrec { packet_id, reason }));
        }
        assert_eq!(
            written,
            [
                vec![0x50, 2, 0, 7],
                vec![0x50, 3, 0, 7, 0x97],
                vec![0x50, 3, 0, 7, 0x83],
            ],
            "conformance-assert: pubrec-reasons"
        );
        assert!(
            encode_frame_bytes(
                Version::V5,
                OutboundFrame::Pubrec {
                    packet_id,
                    reason: AckReason::PacketIdentifierNotFound,
                }
            )
            .is_err(),
            "0x92 is not a PUBREC reason"
        );
    }

    #[test]
    fn every_pubcomp_reason_is_a_pubcomp_reason_code() {
        let packet_id = InboundPacketId::new(7).unwrap();
        let written: Vec<_> = [AckReason::Success, AckReason::PacketIdentifierNotFound]
            .into_iter()
            .map(|reason| bytes(OutboundFrame::Pubcomp { packet_id, reason }))
            .collect();
        assert_eq!(
            written,
            [vec![0x70, 2, 0, 7], vec![0x70, 3, 0, 7, 0x92]],
            "conformance-assert: pubcomp-reasons"
        );
        for reason in [
            AckReason::QuotaExceeded,
            AckReason::ImplementationSpecificError,
        ] {
            assert!(
                encode_frame_bytes(Version::V5, OutboundFrame::Pubcomp { packet_id, reason })
                    .is_err(),
                "not a PUBCOMP reason"
            );
        }
    }

    #[test]
    fn a_packet_without_properties_writes_a_zero_property_length() {
        let packet_id = InboundPacketId::new(0x1234).unwrap();
        let suback = encode_filter_ack(Version::V5, packet_id, false, &[1, 0x80]).unwrap();
        let unsuback = encode_filter_ack(Version::V5, packet_id, true, &[0, 0x11]).unwrap();
        let qos0 = encode_qos0_for(
            Version::V5,
            &SharedBytes::copy_from(b"p/t", 16).unwrap(),
            &SharedBytes::copy_from(b"x", 16).unwrap(),
            false,
            None,
        )
        .unwrap()
        .bytes;
        assert!(
            suback == [0x90, 5, 0x12, 0x34, 0, 1, 0x80]
                && unsuback == [0xb0, 5, 0x12, 0x34, 0, 0, 0x11]
                && qos0 == [0x30, 7, 0, 3, b'p', b'/', b't', 0, b'x'],
            "conformance-assert: zero-property-length (SUBACK {suback:02x?}, UNSUBACK {unsuback:02x?}, PUBLISH {qos0:02x?})"
        );
    }

    #[test]
    fn wire_size_saturates_without_overflow() {
        assert_eq!(wire_size(0), 2);
        assert_eq!(wire_size(127), 129);
        assert_eq!(wire_size(128), 131);
        assert_eq!(wire_size(16_383), 16_386);
        assert_eq!(wire_size(16_384), 16_388);
        assert_eq!(wire_size(2_097_151), 2_097_155);
        assert_eq!(wire_size(2_097_152), 2_097_157);
        assert_eq!(wire_size(268_435_455), 268_435_460);
        assert_eq!(wire_size(usize::MAX - 5), usize::MAX);
        assert_eq!(wire_size(usize::MAX - 4), usize::MAX);
        assert_eq!(wire_size(usize::MAX), usize::MAX);
    }
}
