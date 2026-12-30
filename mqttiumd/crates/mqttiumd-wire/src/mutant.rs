//! Statement-scoped mutants of the conformance gate (Lot 13), selected at
//! run time inside one test-only build.
//!
//! Each [`Mutant`] is a named deviation at one decision point of the
//! product, written there as a statement under
//! `#[cfg(feature = "mutants")]`: without the feature the module and every
//! mutation point are absent from the build, so the product path carries
//! no branch. With the feature, the deviation is taken only when the
//! process was started with `MQTTIUMD_MUTANT` naming it; the variable is
//! read once, and an unknown name stops the process at its first use
//! rather than letting a mistyped mutant survive. The first time a
//! selected mutant is reached it writes `mqttiumd mutant reached: <name>`
//! on standard error, which the runner (`conformance/run.py`) requires: a
//! mutant that was not reached proves nothing.
//!
//! The feature cannot be built without debug assertions (the guard below),
//! so no optimised release or `dist` executable can carry a mutant.

#[cfg(not(debug_assertions))]
compile_error!(
    "the `mutants` feature is test-only and cannot be built without debug assertions \
     (no release or dist executable may carry a conformance mutant)"
);

use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};

/// The environment variable that selects one mutant for the process.
pub const VARIABLE: &str = "MQTTIUMD_MUTANT";

macro_rules! mutants {
    ($($variant:ident => $name:literal, $does:literal;)*) => {
        /// The deviations the gate can select. The name is the one
        /// `conformance/claims.json` cites.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum Mutant {
            $(#[doc = $does] $variant,)*
        }

        impl Mutant {
            pub const ALL: &[Mutant] = &[$(Mutant::$variant,)*];

            #[must_use]
            pub fn name(self) -> &'static str {
                match self {
                    $(Mutant::$variant => $name,)*
                }
            }

            #[must_use]
            pub fn does(self) -> &'static str {
                match self {
                    $(Mutant::$variant => $does,)*
                }
            }
        }
    };
}

mutants! {
    ConnackResponseInformation => "connack-response-information",
        "Every MQTT 5 success CONNACK carries Response Information \"r\" (MQTT-3.1.2-28).";
    PublishAliasOne => "publish-alias-one",
        "Every outgoing MQTT 5 PUBLISH carries Topic Alias 1 beside its topic name, whatever the client allowed (MQTT-3.1.2-27).";
    PublishAliasZero => "publish-alias-zero",
        "Every outgoing MQTT 5 PUBLISH carries Topic Alias 0 beside its topic name (MQTT-3.3.2-8).";
    PublishAliasTwo => "publish-alias-two",
        "Every outgoing MQTT 5 PUBLISH carries Topic Alias 2 beside its topic name (MQTT-3.3.2-11 under a maximum of 1).";
    SubackV311ReasonPassthrough => "suback-v311-reason-passthrough",
        "The MQTT 3.1.1 SUBACK encoder writes the core's MQTT 5 failure code instead of 0x80 (MQTT 3.1.1 MQTT-3.9.3-2).";
    SubackV311UnstorableCode => "suback-v311-unstorable-code",
        "A 3.1.1 filter longer than the profile is answered 0x97 instead of 0x80 (MQTT 3.1.1 MQTT-3.9.3-2).";
    ConnackReasonString => "connack-reason-string",
        "The success CONNACK carries a Reason String, and the peer's Maximum Packet Size no longer stops it (MQTT-3.2.2-19).";
    ConnackUserProperty => "connack-user-property",
        "The success CONNACK carries a User Property, and the peer's Maximum Packet Size no longer stops it (MQTT-3.2.2-20).";
    SubackReasonString => "suback-reason-string",
        "The assembled MQTT 5 SUBACK carries a Reason String, and the peer's Maximum Packet Size no longer stops it (MQTT-3.9.2-1).";
    SubackUserProperty => "suback-user-property",
        "The assembled MQTT 5 SUBACK carries a User Property, and the peer's Maximum Packet Size no longer stops it (MQTT-3.9.2-2).";
    PubackReasonString => "puback-reason-string",
        "A PUBACK with a reason code carries a Reason String, and the peer's Maximum Packet Size no longer stops it (MQTT-3.4.2-2).";
    PubackUserProperty => "puback-user-property",
        "A PUBACK with a reason code carries a User Property, and the peer's Maximum Packet Size no longer stops it (MQTT-3.4.2-3).";
    PubrecReasonString => "pubrec-reason-string",
        "A PUBREC carries a Reason String, and the peer's Maximum Packet Size no longer stops it (MQTT-3.5.2-2).";
    PubrecUserProperty => "pubrec-user-property",
        "A PUBREC carries a User Property, and the peer's Maximum Packet Size no longer stops it (MQTT-3.5.2-3).";
    DisconnectReasonString => "disconnect-reason-string",
        "A server DISCONNECT carries a Reason String, and the peer's Maximum Packet Size no longer stops it (MQTT-3.14.2-3).";
    DisconnectUserProperty => "disconnect-user-property",
        "A server DISCONNECT carries a User Property, and the peer's Maximum Packet Size no longer stops it (MQTT-3.14.2-4).";
    SinkSizeCheckLifted => "sink-size-check-lifted",
        "The sink writes a control frame larger than the peer's Maximum Packet Size instead of closing the connection (MQTT-3.1.2-24).";
    UnsubackSubscribeCode => "unsuback-subscribe-code",
        "The MQTT 5 UNSUBACK writes 0x01, a SUBACK code, where the core answered 0x11 (MQTT-3.11.3-2).";
    LegacyCleanSessionResumes => "legacy-clean-session-resumes",
        "An MQTT 3.1.1 CONNECT with CleanSession 1 resumes the stored session instead of discarding it (MQTT 3.1.1 MQTT-3.1.2-6).";
    LegacyCleanSessionPersists => "legacy-clean-session-persists",
        "An MQTT 3.1.1 CleanSession 1 session outlives its connection (MQTT 3.1.1 MQTT-3.1.2-6, state reused later).";
    LegacyCleanSessionIgnored => "legacy-clean-session-ignored",
        "The CleanSession flag of an MQTT 3.1.1 CONNECT is ignored: every session is persistent and resumed (MQTT 3.1.1 MQTT-3.1.4-3).";
    LegacyClientIdPrefix => "legacy-client-id-prefix",
        "An MQTT 3.1.1 session is identified by the first seven bytes of its ClientId (MQTT 3.1.1 MQTT-3.1.3-2).";
    LegacySessionNotKept => "legacy-session-not-kept",
        "An MQTT 3.1.1 CleanSession 0 session ends with its connection (MQTT 3.1.1 MQTT-4.1.0-1).";
    UnsupportedLevelKeptOpen => "unsupported-level-kept-open",
        "The refusal of an unsupported protocol level is written but the connection stays open (MQTT-3.1.2-2).";
    LegacyUnacceptableLevelCode => "legacy-unacceptable-level-code",
        "An unsupported protocol level is refused with return code 3 (Server unavailable) instead of 1 (MQTT 3.1.1 MQTT-3.1.2-2).";
    Utf8SurrogateAccepted => "utf8-surrogate-accepted",
        "A received string holding the encoding of a surrogate (U+D800..U+DFFF) is accepted (MQTT-1.5.4-1).";
    Utf8OverlongAccepted => "utf8-overlong-accepted",
        "A received string holding an overlong two-byte encoding (lead byte 0xC0 or 0xC1) is accepted (MQTT 3.1.1 MQTT-1.5.3-1).";
    Utf8NulAccepted => "utf8-nul-accepted",
        "A received string holding U+0000 is accepted (MQTT 3.1.1 MQTT-1.5.3-2).";
    WillQos2Accepted => "will-qos2-accepted",
        "An MQTT 5 CONNECT with Will QoS 2, beyond the profile, is accepted (MQTT-3.2.2-12).";
    WillQosReasonUnspecific => "will-qos-reason-unspecific",
        "A CONNECT with Will QoS 2 is refused with 0x83 (Implementation specific error) instead of 0x9B (MQTT-3.2.2-12).";
    ConnackSessionPresentReservedBit => "connack-session-present-reserved-bit",
        "An MQTT 5 CONNACK with Session Present 1 also sets reserved flag bit 1 (MQTT-3.2.2-1).";
    ConnackReasonUnfiltered => "connack-reason-unfiltered",
        "A CONNACK refusal writes the error's reason even when it is not a Connect Reason Code (MQTT-3.2.2-8).";
    DisconnectReasonUnfiltered => "disconnect-reason-unfiltered",
        "A server DISCONNECT writes the error's reason even when it is not a Disconnect Reason Code (MQTT-3.14.2-1).";
    PubrecQuotaCode => "pubrec-quota-code",
        "A PUBREC refusing for quota writes 0x93, which is not a PUBREC Reason Code, instead of 0x97 (MQTT-3.5.2-1).";
    PubcompNotFoundCode => "pubcomp-not-found-code",
        "A PUBCOMP for an unknown identifier writes 0x80, which is not a PUBCOMP Reason Code, instead of 0x92 (MQTT-3.7.2-1).";
    FilterAckWithoutPropertyLength => "filter-ack-without-property-length",
        "An MQTT 5 SUBACK or UNSUBACK is written without its zero Property Length (MQTT-2.2.2-1).";
    LegacyReplayRetainCleared => "legacy-replay-retain-cleared",
        "Every outgoing MQTT 3.1.1 PUBLISH is written with RETAIN 0, a retained replay included (MQTT 3.1.1 MQTT-3.3.1-8).";
    TopicNfc => "topic-nfc",
        "An MQTT 5 PUBLISH Topic Name has each decomposed e + U+0301 rewritten as the composed U+00E9 before matching (MQTT-4.7.3-4).";
    LegacyTopicNfc => "legacy-topic-nfc",
        "An MQTT 3.1.1 PUBLISH Topic Name has each decomposed e + U+0301 rewritten as the composed U+00E9 before matching (MQTT 3.1.1 MQTT-4.7.3-4).";
    LegacyBomStripped => "legacy-bom-stripped",
        "A leading U+FEFF is stripped from an MQTT 3.1.1 PUBLISH Topic Name (MQTT 3.1.1 MQTT-1.5.3-3).";
    PacketIdZeroAccepted => "packet-id-zero-accepted",
        "A received Packet Identifier 0 is read as 1 (MQTT 3.1.1 MQTT-2.3.1-1).";
    LegacyPingreqPayloadAccepted => "legacy-pingreq-payload-accepted",
        "An MQTT 3.1.1 PINGREQ with a body is accepted (MQTT 3.1.1 MQTT-4.8.0-1).";
    LegacyDisconnectKeepsWill => "legacy-disconnect-keeps-will",
        "An MQTT 3.1.1 DISCONNECT publishes the Will instead of discarding it (MQTT 3.1.1 MQTT-3.14.4-3).";
    WillNotPublishedOnLoss => "will-not-published-on-loss",
        "A connection closed without DISCONNECT does not publish its Will (MQTT-3.1.2-8).";
    ConnectTrailingFieldsAccepted => "connect-trailing-fields-accepted",
        "An MQTT 5 CONNECT with bytes after its last field is accepted (MQTT-3.1.4-1).";
    WillPayloadOptional => "will-payload-optional",
        "An MQTT 5 CONNECT with the Will Flag whose packet ends before the Will Payload is read as an empty Will Payload (MQTT-3.1.2-9).";
    EmptyClientIdNotAuthorized => "empty-client-id-not-authorized",
        "An MQTT 3.1.1 CONNECT with an empty ClientId is refused with return code 5 (Not authorized) instead of 2 (MQTT 3.1.1 MQTT-3.1.3-8).";
    LegacyLongClientIdNotAuthorized => "legacy-long-client-id-not-authorized",
        "An MQTT 3.1.1 ClientId longer than the profile is refused with return code 5 (Not authorized) instead of 2 (MQTT 3.1.1 MQTT-3.1.3-9).";
    ClientIdJudgedAfterCredentials => "client-id-judged-after-credentials",
        "An empty ClientId's own rules (MQTT 3.1.1 CleanSession 0, `allow_zero_length_clientid false`) are judged only once the credentials admit the client: one whose credentials fail is refused with return code 5 (Not authorized) instead of 2 (MQTT 3.1.1 MQTT-3.1.3-8).";
    ClientIdJudgedAfterCheckQueued => "client-id-judged-after-check-queued",
        "The password check of a CONNECT is queued before its empty ClientId's own rules are judged: while the check cannot be queued, a zero-byte ClientId with CleanSession 0 is answered busy, return code 3, instead of 2 (MQTT 3.1.1 MQTT-3.1.3-8).";
    LegacyRefusalKeptOpen => "legacy-refusal-kept-open",
        "An MQTT 3.1.1 CONNACK refusal is written but the connection stays open (MQTT 3.1.1 MQTT-3.2.2-5).";
    LegacyConnackSuccessCode => "legacy-connack-success-code",
        "The success CONNACK of an MQTT 3.1.1 connection carries return code 5 instead of 0 (MQTT 3.1.1 MQTT-3.1.4-4).";
    LegacyClientIdLimit22 => "legacy-client-id-limit-22",
        "An MQTT 3.1.1 ClientId of more than 22 bytes is refused as too long (MQTT 3.1.1 MQTT-3.1.3-5).";
    LegacyWillQosWithoutFlagAccepted => "legacy-will-qos-without-flag-accepted",
        "An MQTT 3.1.1 CONNECT with the Will Flag 0 and a Will QoS bit set is accepted (MQTT 3.1.1 MQTT-3.1.2-13).";
    LegacyWillRetainWithoutFlagAccepted => "legacy-will-retain-without-flag-accepted",
        "An MQTT 3.1.1 CONNECT with the Will Flag 0 and Will Retain 1 is accepted (MQTT 3.1.1 MQTT-3.1.2-15).";
    LegacyWillFieldsWithoutFlagAccepted => "legacy-will-fields-without-flag-accepted",
        "An MQTT 3.1.1 CONNECT with the Will Flag 0 and a Will Topic and Message after its ClientId is accepted (MQTT 3.1.1 MQTT-3.1.2-11).";
    LegacyMalformedConnectAnswered => "legacy-malformed-connect-answered",
        "A malformed MQTT 3.1.1 CONNECT is answered by a CONNACK refusal before the close (MQTT 3.1.1 MQTT-3.1.4-1).";
    TopicNameHashAccepted => "topic-name-hash-accepted",
        "An MQTT 5 PUBLISH Topic Name holding # is accepted (MQTT-3.3.2-2).";
    TopicNamePlusAccepted => "topic-name-plus-accepted",
        "An MQTT 5 PUBLISH Topic Name holding + is accepted (MQTT-4.7.0-1).";
    LegacyTopicNameWildcardAccepted => "legacy-topic-name-wildcard-accepted",
        "An MQTT 3.1.1 PUBLISH Topic Name holding + or # is accepted (MQTT 3.1.1 MQTT-4.7.1-1).";
    TopicNameNulAccepted => "topic-name-nul-accepted",
        "An MQTT 5 PUBLISH Topic Name holding U+0000 is accepted (MQTT-4.7.3-2).";
    TopicNameUtf8Unchecked => "topic-name-utf8-unchecked",
        "An MQTT 5 PUBLISH Topic Name is read as binary data, without its UTF-8 check (MQTT-3.3.2-1).";
    PubrelFlags0000Accepted => "pubrel-flags-0000-accepted",
        "A PUBREL whose fixed-header flags are 0000 is accepted (MQTT-3.6.1-1).";
    PubrelFlags1010Accepted => "pubrel-flags-1010-accepted",
        "A PUBREL whose fixed-header flags are 1010 is accepted (MQTT 3.1.1 MQTT-3.6.1-1).";
    SubscribeFlags0000Accepted => "subscribe-flags-0000-accepted",
        "A SUBSCRIBE whose fixed-header flags are 0000 is accepted (MQTT 3.1.1 MQTT-2.2.2-2).";
    PubrelHeader60 => "pubrel-header-0x60",
        "The MQTT 5 PUBREL is written with fixed-header flags 0000 instead of 0010 (MQTT-2.1.3-1).";
    LegacyPubrelHeader60 => "legacy-pubrel-header-0x60",
        "The MQTT 3.1.1 PUBREL is written with fixed-header flags 0000 instead of 0010 (MQTT 3.1.1 MQTT-2.2.2-1).";
    PublishTopicAltered => "publish-topic-altered",
        "An outgoing MQTT 5 PUBLISH writes its Topic Name with the last byte replaced by '_' (MQTT-3.3.2-3).";
    LegacyPublishTopicAltered => "legacy-publish-topic-altered",
        "An outgoing MQTT 3.1.1 PUBLISH writes its Topic Name with the last byte replaced by '_' (MQTT 3.1.1 MQTT-3.3.2-3).";
    PfiZeroWrittenOne => "pfi-zero-written-one",
        "An outgoing PUBLISH carrying Payload Format Indicator 0 writes it as 1 (MQTT-3.3.2-4).";
    ContentTypeAltered => "content-type-altered",
        "An outgoing PUBLISH writes its Content Type with the last byte replaced by '_' (MQTT-3.3.2-20).";
    LegacyPubrecAsPuback => "legacy-pubrec-as-puback",
        "The MQTT 3.1.1 PUBREC is written as a PUBACK (MQTT 3.1.1 MQTT-3.3.4-1).";
    ProtocolNameUnchecked => "protocol-name-unchecked",
        "A level-5 CONNECT is read whatever its Protocol Name (MQTT-3.1.2-1).";
    LegacyProtocolNameUnchecked => "legacy-protocol-name-unchecked",
        "A level-4 CONNECT is read whatever its Protocol Name (MQTT 3.1.1 MQTT-3.1.2-1).";
    ConnectReservedFlagAccepted => "connect-reserved-flag-accepted",
        "The reserved flag of a level-5 CONNECT is ignored (MQTT-3.1.2-3).";
    LegacyConnectReservedFlagAccepted => "legacy-connect-reserved-flag-accepted",
        "The reserved flag of a level-4 CONNECT is ignored (MQTT 3.1.1 MQTT-3.1.2-3).";
    UserNameWithoutFlagRead => "user-name-without-flag-read",
        "A level-5 CONNECT without the User Name Flag has a string after its last field read as a User Name (MQTT-3.1.2-16).";
    PasswordWithoutFlagRead => "password-without-flag-read",
        "A level-5 CONNECT without the Password Flag has binary data after its last field read as a Password (MQTT-3.1.2-18).";
    LegacyUserNameWithoutFlagRead => "legacy-user-name-without-flag-read",
        "A level-4 CONNECT without the User Name Flag has a string after its last field read as a User Name (MQTT 3.1.1 MQTT-3.1.2-18).";
    LegacyPasswordWithoutFlagRead => "legacy-password-without-flag-read",
        "A level-4 CONNECT without the Password Flag has binary data after its last field read as a Password (MQTT 3.1.1 MQTT-3.1.2-20).";
    LegacyPasswordWithoutUserNameAccepted => "legacy-password-without-user-name-accepted",
        "A level-4 CONNECT with the Password Flag and without the User Name Flag is read (MQTT 3.1.1 MQTT-3.1.2-22).";
    LegacyWillPayloadOptional => "legacy-will-payload-optional",
        "A level-4 CONNECT with the Will Flag that ends after its Will Topic is read with an empty Will Message (MQTT 3.1.1 MQTT-3.1.2-9).";
    SecondConnectIgnored => "second-connect-ignored",
        "A second CONNECT on an MQTT 5 connection is dropped and the connection stays open (MQTT-3.1.0-2).";
    LegacySecondConnectIgnored => "legacy-second-connect-ignored",
        "A second CONNECT on an MQTT 3.1.1 connection is dropped and the connection stays open (MQTT 3.1.1 MQTT-3.1.0-2).";
    SecondConnectAnswered => "second-connect-answered",
        "A second CONNECT on an MQTT 5 connection is answered by a success CONNACK before the close (MQTT-3.2.0-2).";
    RefusedInputRead => "refused-input-read",
        "The input of an MQTT 5 connection whose CONNECT was refused is still read (MQTT-3.1.4-6).";
    LegacyRefusedInputRead => "legacy-refused-input-read",
        "The input of an MQTT 3.1.1 connection whose CONNECT was refused is still read (MQTT 3.1.1 MQTT-3.1.4-5).";
    ClientIdRefusalKeptOpen => "client-id-refusal-kept-open",
        "An MQTT 5 connection whose empty ClientID was refused by CONNACK 0x85 stays open (MQTT-3.1.3-8).";
    PublishQos3ReadAs1 => "publish-qos3-read-as-1",
        "A received MQTT 5 PUBLISH with QoS bits 11 is read as QoS 1 (MQTT-3.3.1-4).";
    LegacyPublishQos3ReadAs1 => "legacy-publish-qos3-read-as-1",
        "A received MQTT 3.1.1 PUBLISH with QoS bits 11 is read as QoS 1 (MQTT 3.1.1 MQTT-3.3.1-4).";
    SubscribeFlags0011Accepted => "subscribe-flags-0011-accepted",
        "A SUBSCRIBE with fixed-header flags 0011 (0x83) is read (MQTT-3.8.1-1).";
    SubscribeFlags1010Accepted => "subscribe-flags-1010-accepted",
        "A SUBSCRIBE with fixed-header flags 1010 (0x8A) is read (MQTT 3.1.1 MQTT-3.8.1-1).";
    UnsubscribeFlags0011Accepted => "unsubscribe-flags-0011-accepted",
        "An UNSUBSCRIBE with fixed-header flags 0011 (0xA3) is read (MQTT-3.10.1-1).";
    UnsubscribeFlags0000Accepted => "unsubscribe-flags-0000-accepted",
        "An UNSUBSCRIBE with fixed-header flags 0000 (0xA0) is read (MQTT 3.1.1 MQTT-3.10.1-1).";
    AuthFlags0001Accepted => "auth-flags-0001-accepted",
        "An AUTH with fixed-header flags 0001 (0xF1) is read (MQTT-3.15.1-1).";
    SubscribeFilterUtf8Unchecked => "subscribe-filter-utf8-unchecked",
        "The Topic Filters of an MQTT 5 SUBSCRIBE are read without the UTF-8 check (MQTT-3.8.3-1).";
    UnsubscribeFilterUtf8Unchecked => "unsubscribe-filter-utf8-unchecked",
        "The Topic Filters of an MQTT 5 UNSUBSCRIBE are read without the UTF-8 check (MQTT-3.10.3-1).";
    LegacySubscribeFilterUtf8Unchecked => "legacy-subscribe-filter-utf8-unchecked",
        "The Topic Filters of an MQTT 3.1.1 SUBSCRIBE are read without the UTF-8 check (MQTT 3.1.1 MQTT-3.8.3-1).";
    LegacyUnsubscribeFilterUtf8Unchecked => "legacy-unsubscribe-filter-utf8-unchecked",
        "The Topic Filters of an MQTT 3.1.1 UNSUBSCRIBE are read without the UTF-8 check (MQTT 3.1.1 MQTT-3.10.3-1).";
    EmptySubscribeAccepted => "empty-subscribe-accepted",
        "An MQTT 5 SUBSCRIBE without any filter is read (MQTT-3.8.3-2).";
    EmptyUnsubscribeAccepted => "empty-unsubscribe-accepted",
        "An MQTT 5 UNSUBSCRIBE without any filter is read (MQTT-3.10.3-2).";
    LegacyEmptySubscribeAccepted => "legacy-empty-subscribe-accepted",
        "An MQTT 3.1.1 SUBSCRIBE without any filter is read (MQTT 3.1.1 MQTT-3.8.3-3).";
    LegacyEmptyUnsubscribeAccepted => "legacy-empty-unsubscribe-accepted",
        "An MQTT 3.1.1 UNSUBSCRIBE without any filter is read (MQTT 3.1.1 MQTT-3.10.3-2).";
    SharedNoLocalAccepted => "shared-no-local-accepted",
        "No Local 1 on a $share/ filter is not a Protocol Error (MQTT-3.8.3-4).";
    FilterHashMisplacedAccepted => "filter-hash-misplaced-accepted",
        "A '#' not last or not after '/' is accepted in an MQTT 5 Topic Filter (MQTT-4.7.1-1).";
    FilterPlusMisplacedAccepted => "filter-plus-misplaced-accepted",
        "A '+' not filling its level is accepted in an MQTT 5 Topic Filter (MQTT-4.7.1-2).";
    LegacyFilterHashMisplacedAccepted => "legacy-filter-hash-misplaced-accepted",
        "A '#' not last or not after '/' is accepted in an MQTT 3.1.1 Topic Filter (MQTT 3.1.1 MQTT-4.7.1-2).";
    LegacyFilterPlusMisplacedAccepted => "legacy-filter-plus-misplaced-accepted",
        "A '+' not filling its level is accepted in an MQTT 3.1.1 Topic Filter (MQTT 3.1.1 MQTT-4.7.1-3).";
    SubackIdentifierShifted => "suback-identifier-shifted",
        "An MQTT 5 SUBACK carries the Packet Identifier of its SUBSCRIBE plus one (MQTT-3.8.4-2).";
    LegacySubackIdentifierShifted => "legacy-suback-identifier-shifted",
        "An MQTT 3.1.1 SUBACK carries the Packet Identifier of its SUBSCRIBE plus one (MQTT 3.1.1 MQTT-3.8.4-2).";
    UnsubackIdentifierShifted => "unsuback-identifier-shifted",
        "An MQTT 5 UNSUBACK carries the Packet Identifier of its UNSUBSCRIBE plus one (MQTT-2.2.1-6).";
    LegacyUnsubackIdentifierShifted => "legacy-unsuback-identifier-shifted",
        "An MQTT 3.1.1 UNSUBACK carries the Packet Identifier of its UNSUBSCRIBE plus one (MQTT 3.1.1 MQTT-2.3.1-7).";
    UnsubackCodesReversed => "unsuback-codes-reversed",
        "An MQTT 5 UNSUBACK writes its Reason Codes in the reverse order of the filters (MQTT-3.11.3-1).";
    PubrelReasonInvalid => "pubrel-reason-invalid",
        "An MQTT 5 PUBREL is written with Reason Code 0x80, which is not a PUBREL code (MQTT-3.6.2-1).";
    PubrelReasonString => "pubrel-reason-string",
        "The MQTT 5 PUBREL carries a Reason String, and the peer's Maximum Packet Size no longer stops it (MQTT-3.6.2-2).";
    PubrelUserProperty => "pubrel-user-property",
        "The MQTT 5 PUBREL carries a User Property, and the peer's Maximum Packet Size no longer stops it (MQTT-3.6.2-3).";
    PubcompReasonString => "pubcomp-reason-string",
        "The MQTT 5 PUBCOMP carries a Reason String, and the peer's Maximum Packet Size no longer stops it (MQTT-3.7.2-2).";
    PubcompUserProperty => "pubcomp-user-property",
        "The MQTT 5 PUBCOMP carries a User Property, and the peer's Maximum Packet Size no longer stops it (MQTT-3.7.2-3).";
    UnsubackReasonString => "unsuback-reason-string",
        "The MQTT 5 UNSUBACK carries a Reason String, and the peer's Maximum Packet Size no longer stops it (MQTT-3.11.2-1).";
    UnsubackUserProperty => "unsuback-user-property",
        "The MQTT 5 UNSUBACK carries a User Property, and the peer's Maximum Packet Size no longer stops it (MQTT-3.11.2-2).";
    WillRetainForced => "will-retain-forced",
        "An MQTT 5 Will with Will Retain 0 is stored with Will Retain 1 (MQTT-3.1.2-14).";
    LegacyWillRetainForced => "legacy-will-retain-forced",
        "An MQTT 3.1.1 Will with Will Retain 0 is stored with Will Retain 1 (MQTT 3.1.1 MQTT-3.1.2-16).";
    Qos2FirstDupSet => "qos2-first-dup-set",
        "Every outgoing QoS 2 PUBLISH, its first emission included, has DUP 1 (MQTT-4.3.3-2).";
    LegacyTakeoverKeptOpen => "legacy-takeover-kept-open",
        "A taken-over MQTT 3.1.1 connection is left open (MQTT 3.1.1 MQTT-3.1.4-2).";
    AuthMethodRefusalKeptOpen => "auth-method-refusal-kept-open",
        "An MQTT 5 connection refused with CONNACK 0x8C for its Authentication Method stays open (MQTT-4.12.0-1).";
    AuthorizationRefusalKeptOpen => "authorization-refusal-kept-open",
        "On the mTLS listener an MQTT 5 CONNECT refused with CONNACK 0x87 is not closed by the refusal (MQTT-3.1.4-2).";
    LegacyUnauthorizedPublishDropped => "legacy-unauthorized-publish-dropped",
        "On the mTLS listener an unauthorized MQTT 3.1.1 PUBLISH is dropped and the connection kept open (MQTT 3.1.1 MQTT-3.3.5-2).";
    KeepAliveFactorDoubled => "keep-alive-factor-doubled",
        "A connection is closed after three Keep Alive of silence instead of one and a half (MQTT-3.2.2-22).";
    Qos1DupSet => "qos1-dup-set",
        "Every outgoing MQTT 5 QoS 1 PUBLISH, a first emission included, has DUP 1 (MQTT-3.3.1-3).";
    LegacyQos1DupSet => "legacy-qos1-dup-set",
        "Every outgoing MQTT 3.1.1 QoS 1 PUBLISH, a first emission included, has DUP 1 (MQTT 3.1.1 MQTT-3.3.1-3).";
    LegacyLiveRetainKept => "legacy-live-retain-kept",
        "A live MQTT 3.1.1 delivery keeps the RETAIN flag the core's retain mask left (MQTT 3.1.1 MQTT-3.3.1-9).";
    Qos0IdentifierWritten => "qos0-identifier-written",
        "An outgoing MQTT 5 QoS 0 PUBLISH carries a Packet Identifier (MQTT-2.2.1-2).";
    LegacyQos0IdentifierWritten => "legacy-qos0-identifier-written",
        "An outgoing MQTT 3.1.1 QoS 0 PUBLISH carries a Packet Identifier (MQTT 3.1.1 MQTT-2.3.1-5).";
    Qos0DupSet => "qos0-dup-set",
        "An outgoing MQTT 5 QoS 0 PUBLISH has DUP 1 (MQTT-3.3.1-2).";
    LegacyQos0DupSet => "legacy-qos0-dup-set",
        "An outgoing MQTT 3.1.1 QoS 0 PUBLISH has DUP 1 (MQTT 3.1.1 MQTT-3.3.1-2).";
    Qos0WrittenQos1 => "qos0-written-qos1",
        "An outgoing MQTT 5 QoS 0 PUBLISH has QoS bits 01 (MQTT-4.3.1-1).";
    LegacyQos0WrittenQos1 => "legacy-qos0-written-qos1",
        "An outgoing MQTT 3.1.1 QoS 0 PUBLISH has QoS bits 01 (MQTT 3.1.1 MQTT-4.3.1-1).";
    ResponseTopicAltered => "response-topic-altered",
        "An outgoing PUBLISH writes its Response Topic with the last byte replaced by '_' (MQTT-3.3.2-15).";
    CorrelationDataAltered => "correlation-data-altered",
        "An outgoing PUBLISH writes its Correlation Data with the last byte replaced by '_' (MQTT-3.3.2-16).";
    UserPropertyValueAltered => "user-property-value-altered",
        "An outgoing PUBLISH writes each User Property value with the last byte replaced by '_' (MQTT-3.3.2-17).";
    UserPropertiesReversed => "user-properties-reversed",
        "An outgoing PUBLISH writes its User Properties in reverse order (MQTT-3.3.2-18).";
    EmptyFilterAccepted => "empty-filter-accepted",
        "An empty MQTT 5 Topic Filter is read (MQTT-4.7.3-1).";
    LegacyEmptyFilterAccepted => "legacy-empty-filter-accepted",
        "An empty MQTT 3.1.1 Topic Filter is read (MQTT 3.1.1 MQTT-4.7.3-1).";
    SubackCodeDropped => "suback-code-dropped",
        "An MQTT 5 SUBACK of several filters omits the code of the last one (MQTT-3.8.4-6).";
    LegacySubackCodesReversed => "legacy-suback-codes-reversed",
        "An MQTT 3.1.1 SUBACK writes its return codes in reverse order (MQTT 3.1.1 MQTT-3.9.3-1).";
    PubackReasonNotPuback => "puback-reason-not-puback",
        "The PUBACK of a publication without subscribers carries 0x92, not a PUBACK reason (MQTT-3.4.2-1).";
    RefusalSessionPresent => "refusal-session-present",
        "An MQTT 5 refusal CONNACK has Session Present 1 (MQTT-3.2.2-6).";
    LegacyRefusalSessionPresent => "legacy-refusal-session-present",
        "An MQTT 3.1.1 refusal CONNACK has Session Present 1 (MQTT 3.1.1 MQTT-3.2.2-4).";
    DisconnectFlags0001Accepted => "disconnect-flags-0001-accepted",
        "An MQTT 5 DISCONNECT with flags 0001 (0xE1) is read as a normal DISCONNECT (MQTT-3.14.1-1).";
    LegacyDisconnectFlags0010Accepted => "legacy-disconnect-flags-0010-accepted",
        "An MQTT 3.1.1 DISCONNECT with flags 0010 (0xE2) is read as a normal DISCONNECT (MQTT 3.1.1 MQTT-3.14.1-1).";
    PubackIdentifierShifted => "puback-identifier-shifted",
        "An MQTT 5 PUBACK carries the identifier of its PUBLISH plus one (MQTT-4.3.2-4).";
    PubrecIdentifierShifted => "pubrec-identifier-shifted",
        "An MQTT 5 PUBREC carries the identifier of its PUBLISH plus one (MQTT-4.3.3-8).";
    LegacyPubrecIdentifierShifted => "legacy-pubrec-identifier-shifted",
        "An MQTT 3.1.1 PUBREC carries the identifier of its PUBLISH plus one (MQTT 3.1.1 MQTT-4.3.3-2).";
    PubcompIdentifierShifted => "pubcomp-identifier-shifted",
        "An MQTT 5 PUBCOMP carries the identifier of its PUBREL plus one (MQTT-4.3.3-11).";
    PubrelIdentifierShifted => "pubrel-identifier-shifted",
        "An MQTT 5 PUBREL carries the identifier of its PUBREC plus one (MQTT-4.3.3-4).";
    PubrecAsPuback => "pubrec-as-puback",
        "An MQTT 5 QoS 2 PUBLISH is answered with a PUBACK in place of its PUBREC (MQTT-3.3.4-1).";
    LegacyWillWithoutFlag => "legacy-will-without-flag",
        "An MQTT 3.1.1 CONNECT without the Will Flag gets a Will on w/t (MQTT 3.1.1 MQTT-3.1.2-12).";
    ShareNameWildcardAccepted => "share-name-wildcard-accepted",
        "The ShareName of a $share/ filter may hold '+' or '#' (MQTT-4.8.2-1).";
    ShareNameEmptyAccepted => "share-name-empty-accepted",
        "The ShareName of a $share/ filter may be empty (MQTT-4.8.2-2).";
    UserPropertyUtf8Unchecked => "user-property-utf8-unchecked",
        "Both strings of a received User Property are read without the UTF-8 check (MQTT-1.5.7-1).";
    SubscribeReservedOptionBitsAccepted => "subscribe-reserved-option-bits-accepted",
        "The reserved bits 7-6 of an MQTT 5 subscription options byte are cleared instead of making the SUBSCRIBE malformed (MQTT-3.8.3-5).";
    SubackCodesReversed => "suback-codes-reversed",
        "An MQTT 5 SUBACK of several filters lists its Reason Codes in reverse order (MQTT-3.9.3-1).";
    SubackUnsubackCode => "suback-unsuback-code",
        "An MQTT 5 SUBACK writes the granted QoS 1 as 0x11, an UNSUBACK code (MQTT-3.9.3-2).";
    UnsubackWrittenAsSuback => "unsuback-written-as-suback",
        "An MQTT 5 UNSUBSCRIBE is answered with packet type 9 (SUBACK) instead of an UNSUBACK (MQTT-3.10.4-4).";
    SubackSplit => "suback-split",
        "An MQTT 5 SUBSCRIBE of several filters is answered with two SUBACKs, the first for its first filter (MQTT-3.8.4-5).";
    UnsubackSplit => "unsuback-split",
        "An MQTT 5 UNSUBSCRIBE of several filters is answered with two UNSUBACKs, the first for its first filter (MQTT-3.10.4-6).";
    LegacySubackSplit => "legacy-suback-split",
        "An MQTT 3.1.1 SUBSCRIBE of several filters is answered with two SUBACKs, the first for its first filter (MQTT 3.1.1 MQTT-3.8.4-4).";
    LegacySubackCodeDropped => "legacy-suback-code-dropped",
        "An MQTT 3.1.1 SUBACK of several filters omits the return code of its last filter (MQTT 3.1.1 MQTT-3.8.4-5).";
    LegacyUnsubackSplit => "legacy-unsuback-split",
        "An MQTT 3.1.1 UNSUBSCRIBE of several filters is answered with two UNSUBACKs (MQTT 3.1.1 MQTT-3.10.4-6).";
    AckIdentifierHighByteCleared => "ack-identifier-high-byte-cleared",
        "Every MQTT 5 PUBACK, PUBREC, PUBREL and PUBCOMP the broker writes keeps only the low byte of its Packet Identifier (MQTT-2.2.1-5).";
    ConnackSuccessReasonNonzero => "connack-success-reason-nonzero",
        "The MQTT 5 CONNACK of an accepted CONNECT carries the Reason Code 0x80 instead of 0x00 (MQTT-3.1.4-5).";
    CleanStartReadAs0 => "clean-start-read-as-0",
        "An MQTT 5 CONNECT with Clean Start 1 is read as Clean Start 0 (MQTT-3.1.2-4).";
    SessionExpiryDropped => "session-expiry-dropped",
        "The Session Expiry Interval of an MQTT 5 CONNECT is read as 0 (MQTT-3.1.2-23).";
    MessageExpiryIgnored => "message-expiry-ignored",
        "The Message Expiry Interval of a received MQTT 5 PUBLISH is not read (MQTT-3.3.2-5).";
    DisconnectBeforeConnack => "disconnect-before-connack",
        "A packet pipelined behind an MQTT 5 CONNECT is read before the CONNACK, and its refusal is a DISCONNECT written first (MQTT-3.14.0-1).";
    RefusedConnectDisconnect => "refused-connect-disconnect",
        "A refusal written before any CONNACK, a refused MQTT 5 CONNECT among them, is a DISCONNECT instead of a CONNACK (MQTT-3.14.0-1).";
    LegacyIdentifierBeforeTopic => "legacy-identifier-before-topic",
        "An outgoing MQTT 3.1.1 QoS 1 or 2 PUBLISH writes its Packet Identifier before the Topic Name (MQTT 3.1.1 MQTT-3.3.2-1).";
    SplitReadByteLost => "split-read-byte-lost",
        "Once, the byte that follows a packet body split across two socket reads is skipped: the stream is no longer lossless (MQTT 3.1.1 MQTT-7.1.1-1).";
    DisconnectKeepsWill => "disconnect-keeps-will",
        "An MQTT 5 DISCONNECT 0x00 is served as a disconnection with the Will published (MQTT-3.14.4-3).";
    TakeoverKeptOpen => "takeover-kept-open",
        "A taken-over MQTT 5 connection is sent DISCONNECT 0x8E and left open (MQTT-3.1.4-3).";
    PingreqBeforeConnack => "pingreq-before-connack",
        "A PINGREQ pipelined behind an MQTT 5 CONNECT is answered before the CONNACK (MQTT-3.2.0-1).";
    SubackWrittenAsUnsuback => "suback-written-as-unsuback",
        "An MQTT 5 SUBSCRIBE is answered with packet type 11 (UNSUBACK) instead of a SUBACK (MQTT-3.8.4-1).";
    RetainHandling0ReadAs2 => "retain-handling-0-read-as-2",
        "An MQTT 5 subscription with Retain Handling 0 is read with Retain Handling 2 (MQTT-3.3.1-9).";
    RetainHandling1ReadAs0 => "retain-handling-1-read-as-0",
        "An MQTT 5 subscription with Retain Handling 1 is read with Retain Handling 0 (MQTT-3.3.1-10).";
    LegacyRetainedReplaySkipped => "legacy-retained-replay-skipped",
        "An MQTT 3.1.1 subscription is read with Retain Handling 2: no retained replay (MQTT 3.1.1 MQTT-3.3.1-6).";
    CleanStart0ReadAs1 => "clean-start-0-read-as-1",
        "An MQTT 5 CONNECT with Clean Start 0 is read as Clean Start 1 (MQTT-3.1.2-5).";
    WillKeptAfterNormalDisconnect => "will-kept-after-normal-disconnect",
        "After an MQTT 5 DISCONNECT 0x00 the Will is not removed: the close is served as if no DISCONNECT had come (MQTT-3.1.2-10).";
    WillDroppedAtConnect => "will-dropped-at-connect",
        "The Will of an MQTT 5 CONNECT with Will Flag 1 is not stored (MQTT-3.1.2-7).";
    WillQosWithoutFlagAccepted => "will-qos-without-flag-accepted",
        "An MQTT 5 CONNECT with Will Flag 0 and Will QoS bits set is accepted, the bits cleared (MQTT-3.1.2-11).";
    WillRetainWithoutFlagAccepted => "will-retain-without-flag-accepted",
        "An MQTT 5 CONNECT with Will Flag 0 and Will Retain 1 is accepted, the bit cleared (MQTT-3.1.2-13).";
    WillRetainCleared => "will-retain-cleared",
        "An MQTT 5 Will with Will Retain 1 is stored with Will Retain 0 (MQTT-3.1.2-15).";
    LegacyWillRetainCleared => "legacy-will-retain-cleared",
        "An MQTT 3.1.1 Will with Will Retain 1 is stored with Will Retain 0 (MQTT 3.1.1 MQTT-3.1.2-17).";
    NoLocalIgnored => "no-local-ignored",
        "The No Local option of an MQTT 5 subscription is read as 0 (MQTT-3.8.3-3).";
    BomStripped => "bom-stripped",
        "A leading U+FEFF of an MQTT 5 Topic Name or Filter is stripped (MQTT-1.5.4-3).";
    MalformedRefusalKeptOpen => "malformed-refusal-kept-open",
        "A connected MQTT 5 client whose packet is malformed is sent DISCONNECT 0x81 and the connection is kept open (MQTT-4.13.1-1).";
    ProtocolErrorDisconnectKeptOpen => "protocol-error-disconnect-kept-open",
        "After the DISCONNECT 0x82 of a Protocol Error the broker keeps the connection open (MQTT-3.14.4-2).";
    ConcatenatedTailDropped => "concatenated-tail-dropped",
        "Once, the bytes read with a whole packet after it, in the same socket read, are discarded (MQTT-4.2-1).";
    ClientIdPrefix => "client-id-prefix",
        "The ClientID of an MQTT 5 CONNECT longer than 7 bytes is cut to its first 7 (MQTT-3.1.3-2).";
    SessionExpiryReadAsNever => "session-expiry-read-as-never",
        "A finite Session Expiry Interval of an MQTT 5 CONNECT is read as never expiring (MQTT-4.1.0-2).";
    ReceiveMaximumIgnored => "receive-maximum-ignored",
        "The Receive Maximum of an MQTT 5 CONNECT is not read (MQTT-3.3.4-9).";
    ReceiveMaximumPlusOne => "receive-maximum-plus-one",
        "The Receive Maximum of an MQTT 5 CONNECT is read one higher (MQTT-4.9.0-1).";
    RedeliveryDupCleared => "redelivery-dup-cleared",
        "An MQTT 5 QoS 1 PUBLISH sent again on a resumed session has DUP 0 (MQTT-3.3.1-1).";
    DisconnectSessionExpiry => "disconnect-session-expiry",
        "A DISCONNECT the broker sends carries a Session Expiry Interval (MQTT-3.14.2-2).";
    WillRefusalKeptOpen => "will-refusal-kept-open",
        "An MQTT 5 CONNECT refused for its Will (CONNACK 0x99) is not closed by the refusal (MQTT-4.13.2-1).";
    DisconnectFollowedByPingresp => "disconnect-followed-by-pingresp",
        "A DISCONNECT the broker sends is followed by a PINGRESP on the same connection (MQTT-3.14.4-1).";
    OutgoingIdentifierZero => "outgoing-identifier-zero",
        "An outgoing MQTT 5 QoS 1 or 2 PUBLISH carries the Packet Identifier 0 (MQTT-2.2.1-4).";
    OutgoingIdentifierConstant => "outgoing-identifier-constant",
        "Every outgoing MQTT 5 QoS 1 or 2 PUBLISH carries the Packet Identifier 1 (MQTT-4.3.2-1).";
    LegacyOutgoingIdentifierZero => "legacy-outgoing-identifier-zero",
        "An outgoing MQTT 3.1.1 QoS 1 or 2 PUBLISH carries the Packet Identifier 0 (MQTT 3.1.1 MQTT-2.3.1-4).";
    LegacyOutgoingIdentifierConstant => "legacy-outgoing-identifier-constant",
        "Every outgoing MQTT 3.1.1 QoS 1 or 2 PUBLISH carries the Packet Identifier 1 (MQTT 3.1.1 MQTT-4.3.2-1).";
    UnsubscribeFilterGeneralized => "unsubscribe-filter-generalized",
        "The last level of an MQTT 5 UNSUBSCRIBE filter is read as + (MQTT-3.10.4-1).";
    LegacyUnsubscribeFilterGeneralized => "legacy-unsubscribe-filter-generalized",
        "The last level of an MQTT 3.1.1 UNSUBSCRIBE filter is read as + (MQTT 3.1.1 MQTT-3.10.4-1).";
    SubackGrantedUnderstated => "suback-granted-understated",
        "An MQTT 5 SUBACK writes a granted QoS 1 or 2 one lower than the QoS granted (MQTT-3.8.4-7).";
    CleanStartInverted => "clean-start-inverted",
        "The Clean Start of an MQTT 5 CONNECT is read inverted (MQTT-3.1.4-4).";
    ReusedQos1IdentifierDropped => "reused-qos1-identifier-dropped",
        "An MQTT 5 QoS 1 PUBLISH that reuses the identifier of the previous one is taken for a duplicate and dropped (MQTT-4.3.2-5).";
    ReusedQos2IdentifierDropped => "reused-qos2-identifier-dropped",
        "An MQTT 5 QoS 2 PUBLISH that reuses the identifier of the previous, completed one is taken for a duplicate and dropped (MQTT-4.3.3-12).";
    DuplicateQos2Renumbered => "duplicate-qos2-renumbered",
        "An MQTT 5 QoS 2 PUBLISH with DUP 1 is read with its identifier plus 1000, a new exchange (MQTT-4.3.3-10).";
    UserPropertyNulAccepted => "user-property-nul-accepted",
        "A U+0000 in either string of a received MQTT 5 User Property is accepted (MQTT-1.5.4-2).";
    LegacyRedeliveryDupCleared => "legacy-redelivery-dup-cleared",
        "An MQTT 3.1.1 QoS 1 PUBLISH sent again on a resumed session has DUP 0 (MQTT 3.1.1 MQTT-3.3.1-1).";
    LegacyReusedQos1IdentifierDropped => "legacy-reused-qos1-identifier-dropped",
        "An MQTT 3.1.1 QoS 1 PUBLISH that reuses the identifier of the previous one is taken for a duplicate and dropped (MQTT 3.1.1 MQTT-4.3.2-2).";
    LegacyWillKeptAfterDisconnect => "legacy-will-kept-after-disconnect",
        "After an MQTT 3.1.1 DISCONNECT the Will is not removed: the close is served as if no DISCONNECT had come (MQTT 3.1.1 MQTT-3.1.2-10).";
    LegacySubackWrittenAsUnsuback => "legacy-suback-written-as-unsuback",
        "An MQTT 3.1.1 SUBSCRIBE is answered with packet type 11 (UNSUBACK) instead of a SUBACK (MQTT 3.1.1 MQTT-3.8.4-1).";
    LegacyUnsubackWrittenAsSuback => "legacy-unsuback-written-as-suback",
        "An MQTT 3.1.1 UNSUBSCRIBE is answered with packet type 9 (SUBACK) instead of an UNSUBACK (MQTT 3.1.1 MQTT-3.10.4-4).";
    LegacyTopicNamePlusAccepted => "legacy-topic-name-plus-accepted",
        "An MQTT 3.1.1 PUBLISH Topic Name with + is accepted (MQTT 3.1.1 MQTT-3.3.2-2).";
    LegacyCleanSession0ReadAs1 => "legacy-clean-session-0-read-as-1",
        "An MQTT 3.1.1 CONNECT with CleanSession 0 is read as CleanSession 1 (MQTT 3.1.1 MQTT-3.1.2-4).";
    LegacyTopicNameNulAccepted => "legacy-topic-name-nul-accepted",
        "An MQTT 3.1.1 PUBLISH Topic Name holding U+0000 is accepted (MQTT 3.1.1 MQTT-4.7.3-2).";
    ClientIdLimit22 => "client-id-limit-22",
        "An MQTT 5 ClientID of more than 22 bytes is refused as too long (MQTT-3.1.3-5).";
    ConnectOutsideProfileKeptOpen => "connect-outside-profile-kept-open",
        "An MQTT 5 CONNECT refused as outside the profile (CONNACK 0x83) leaves the connection open (MQTT-3.2.2-7).";
    VariableIntegerNoncanonicalAccepted => "variable-integer-noncanonical-accepted",
        "A Variable Byte Integer inside a packet (such as a Property Length) may use more bytes than its value needs (MQTT-1.5.5-1).";
    RemainingLengthNoncanonicalAccepted => "remaining-length-noncanonical-accepted",
        "A Remaining Length may use more bytes than its value needs (MQTT-1.5.5-1).";
    MessageExpiryAsReceived => "message-expiry-as-received",
        "The writer gives a held MQTT 5 PUBLISH the Message Expiry Interval as received, not the remaining one (MQTT-3.3.2-6).";
    LegacyPubackIdentifierShifted => "legacy-puback-identifier-shifted",
        "An MQTT 3.1.1 PUBACK carries the identifier of its PUBLISH plus one (MQTT 3.1.1 MQTT-2.3.1-6).";
    LegacyPubrecIdentifierSwapped => "legacy-pubrec-identifier-swapped",
        "An MQTT 3.1.1 PUBREC carries the identifier of its PUBLISH with its two bytes swapped (MQTT 3.1.1 MQTT-2.3.1-6).";
    // Lot 17: one section per slice; each adds its mutants in its own.
    // --- L17 slice A ---
    // --- L17 slice B ---
    // --- L17 slice C ---
    UserNameFlagIgnored => "user-name-flag-ignored",
        "With the User Name Flag set, an MQTT 5 CONNECT is read as if its payload held no User Name (MQTT-3.1.2-17).";
    PasswordFlagIgnored => "password-flag-ignored",
        "With the Password Flag set, an MQTT 5 CONNECT is read as if its payload held no Password (MQTT-3.1.2-19).";
    UserNameUtf8Unchecked => "user-name-utf8-unchecked",
        "An MQTT 5 CONNECT User Name is read as Binary Data, its UTF-8 unchecked (MQTT-3.1.3-12).";
    LegacyUserNameFlagIgnored => "legacy-user-name-flag-ignored",
        "With the User Name Flag set, an MQTT 3.1.1 CONNECT is read as if its payload held no User Name (MQTT 3.1.1 MQTT-3.1.2-19).";
    LegacyPasswordFlagIgnored => "legacy-password-flag-ignored",
        "With the Password Flag set, an MQTT 3.1.1 CONNECT is read as if its payload held no Password (MQTT 3.1.1 MQTT-3.1.2-21).";
    LegacyUserNameUtf8Unchecked => "legacy-user-name-utf8-unchecked",
        "An MQTT 3.1.1 CONNECT User Name is read as Binary Data, its UTF-8 unchecked (MQTT 3.1.1 MQTT-3.1.3-11).";
    // --- L17 slice D ---
    // --- L17 slice E ---
    // --- L17 conformance ---
    ServerKeepAliveNotEnforced => "server-keep-alive-not-enforced",
        "Under `max_keepalive`, a connection whose CONNACK announced a Server Keep Alive is held to the Keep Alive its CONNECT asked (MQTT-3.1.2-22).";
    ServerKeepAliveUnannounced => "server-keep-alive-unannounced",
        "Under `max_keepalive`, the CONNACK omits the Server Keep Alive while the connection is held to it (MQTT-3.2.2-22).";
    WebsocketPacketsInText => "websocket-packets-in-text",
        "The packets leave in WebSocket text frames (MQTT-6.0.0-1).";
    LegacyWebsocketPacketsInReserved => "legacy-websocket-packets-in-reserved",
        "The packets leave in WebSocket frames of the reserved opcode 3 (MQTT 3.1.1 MQTT-6.0.0-1).";
    WebsocketTextRead => "websocket-text-read",
        "A WebSocket text frame is read as a binary one (MQTT-6.0.0-1).";
    LegacyWebsocketTextSkipped => "legacy-websocket-text-skipped",
        "A WebSocket text frame is answered with a Pong, its packet passed over, and the connection goes on (MQTT 3.1.1 MQTT-6.0.0-1).";
    WebsocketFrameTailDropped => "websocket-frame-tail-dropped",
        "What follows a whole packet in its WebSocket frame is dropped (MQTT-6.0.0-2).";
    LegacyWebsocketPacketCutRefused => "legacy-websocket-packet-cut-refused",
        "A packet that goes on in the next WebSocket frame ends the connection (MQTT 3.1.1 MQTT-6.0.0-2).";
    WebsocketSubprotocolUnnamed => "websocket-subprotocol-unnamed",
        "The answer to a WebSocket request names no subprotocol (MQTT-6.0.0-4).";
    LegacyWebsocketSubprotocolOld => "legacy-websocket-subprotocol-old",
        "The answer to a WebSocket request names the subprotocol `mqttv3.1` (MQTT 3.1.1 MQTT-6.0.0-4).";
    TopicAliasesSurvive => "topic-aliases-survive",
        "A connection starts with the Topic Aliases that the last client to give one had given (MQTT-3.3.2-7).";
    TopicAliasMaximumRefused => "topic-alias-maximum-refused",
        "A Topic Alias equal to the announced maximum is refused as if it were above it (MQTT-3.3.2-12).";
    SubscriptionIdentifiersLeftOut => "subscription-identifiers-left-out",
        "An outgoing PUBLISH has none of its Subscription Identifiers (MQTT-3.3.4-3).";
    FirstSubscriptionIdentifierOnly => "first-subscription-identifier-only",
        "An outgoing PUBLISH has the first of its Subscription Identifiers only (MQTT-3.3.4-4).";
    EqualSubscriptionIdentifiersOnce => "equal-subscription-identifiers-once",
        "An outgoing PUBLISH has two equal Subscription Identifiers once (MQTT-3.3.4-4).";
    WillQosAtMostOne => "will-qos-at-most-1",
        "An MQTT 5 Will asked at QoS 2 is stored at QoS 1 (MQTT-3.1.2-12).";
    LegacyWillQosAtMostOne => "legacy-will-qos-at-most-1",
        "An MQTT 3.1.1 Will asked at QoS 2 is stored at QoS 1 (MQTT 3.1.1 MQTT-3.1.2-14).";
    LegacyWillQos3Accepted => "legacy-will-qos-3-accepted",
        "An MQTT 3.1.1 CONNECT with Will QoS 3 is read as Will QoS 2 (MQTT 3.1.1 MQTT-3.1.2-14).";
    LegacyWillDroppedAtConnect => "legacy-will-dropped-at-connect",
        "The Will of an MQTT 3.1.1 CONNECT is not stored (MQTT 3.1.1 MQTT-3.1.2-8).";
    LegacyWillNotPublishedOnClose => "legacy-will-not-published-on-close",
        "An MQTT 3.1.1 connection closed without DISCONNECT does not publish its Will (MQTT 3.1.1 MQTT-3.1.2-8).";
    AssignedClientIdConstant => "assigned-client-id-constant",
        "Every empty MQTT 5 ClientID is assigned the same identifier (MQTT-3.1.3-6).";
    LegacyAssignedClientIdConstant => "legacy-assigned-client-id-constant",
        "Every empty MQTT 3.1.1 ClientId is assigned the same identifier (MQTT 3.1.1 MQTT-3.1.3-6).";
    AssignedClientIdOther => "assigned-client-id-other",
        "The CONNACK names another identifier than the one the session is opened under (MQTT-3.1.3-7).";
    LegacyAssignedClientIdOther => "legacy-assigned-client-id-other",
        "The session of an empty MQTT 3.1.1 ClientId is opened under another identifier than the one assigned (MQTT 3.1.1 MQTT-3.1.3-6).";
    AssignedClientIdUnannounced => "assigned-client-id-unannounced",
        "The CONNACK of an empty ClientID has no Assigned Client Identifier (MQTT-3.2.2-16).";
    AssignedClientIdHeld => "assigned-client-id-held",
        "The identifier assigned to an empty ClientID may be that of another session (MQTT-3.2.2-16).";
    RetainedNotStored => "retained-not-stored",
        "An MQTT 5 PUBLISH with RETAIN 1 is read with RETAIN 0 (MQTT-3.3.1-5).";
    RetainedNotReplaced => "retained-not-replaced",
        "An MQTT 5 PUBLISH with RETAIN 1 on a topic that has a retained message is read with RETAIN 0 (MQTT-3.3.1-5).";
    LegacyCapacityKeptOpen => "legacy-capacity-kept-open",
        "An MQTT 3.1.1 connection whose PUBLISH the store has no room for is left open, unanswered (MQTT 3.1.1 MQTT-4.8.0-2).";
}

impl Mutant {
    /// The mutant called `name`, if there is one.
    #[must_use]
    pub fn named(name: &str) -> Option<Self> {
        Self::ALL
            .iter()
            .copied()
            .find(|mutant| mutant.name() == name)
    }

    /// The property this mutant inserts into a short MQTT 5 frame, when it
    /// inserts one: Response Information "r" (0x1a, four bytes), or a
    /// diagnostic property of about 32 bytes, a Reason String (0x1f) or a
    /// User Property (0x26), longer than any room a 24-byte limit leaves.
    #[must_use]
    pub fn property(self) -> Option<&'static [u8]> {
        use Mutant::*;
        const REASON: &[u8] = b"\x1f\x00\x1ereason string beyond the limit";
        const USER: &[u8] = b"\x26\x00\x0dproperty name\x00\x0dbeyond limits";
        match self {
            ConnackResponseInformation => Some(&[0x1a, 0, 1, b'r']),
            ConnackReasonString
            | SubackReasonString
            | PubackReasonString
            | PubrecReasonString
            | PubrelReasonString
            | PubcompReasonString
            | UnsubackReasonString
            | DisconnectReasonString => Some(REASON),
            ConnackUserProperty
            | SubackUserProperty
            | PubackUserProperty
            | PubrecUserProperty
            | PubrelUserProperty
            | PubcompUserProperty
            | UnsubackUserProperty
            | DisconnectUserProperty => Some(USER),
            DisconnectSessionExpiry => Some(&[0x11, 0, 0, 0, 0]),
            _ => None,
        }
    }
}

/// The diagnostic mutants of each packet the gate reads.
pub const CONNACK_DIAGNOSTICS: [Mutant; 2] =
    [Mutant::ConnackReasonString, Mutant::ConnackUserProperty];
pub const PUBACK_DIAGNOSTICS: [Mutant; 2] =
    [Mutant::PubackReasonString, Mutant::PubackUserProperty];
pub const PUBREC_DIAGNOSTICS: [Mutant; 2] =
    [Mutant::PubrecReasonString, Mutant::PubrecUserProperty];
pub const PUBREL_DIAGNOSTICS: [Mutant; 2] =
    [Mutant::PubrelReasonString, Mutant::PubrelUserProperty];
pub const PUBCOMP_DIAGNOSTICS: [Mutant; 2] =
    [Mutant::PubcompReasonString, Mutant::PubcompUserProperty];
pub const UNSUBACK_DIAGNOSTICS: [Mutant; 2] =
    [Mutant::UnsubackReasonString, Mutant::UnsubackUserProperty];
pub const SUBACK_DIAGNOSTICS: [Mutant; 2] =
    [Mutant::SubackReasonString, Mutant::SubackUserProperty];
pub const DISCONNECT_DIAGNOSTICS: [Mutant; 3] = [
    Mutant::DisconnectReasonString,
    Mutant::DisconnectUserProperty,
    Mutant::DisconnectSessionExpiry,
];

static SELECTED: OnceLock<Option<Mutant>> = OnceLock::new();
static REACHED: AtomicBool = AtomicBool::new(false);

/// The mutant this process runs, read once from [`VARIABLE`].
///
/// # Panics
///
/// When the variable names no mutant or is not Unicode.
pub fn selected() -> Option<Mutant> {
    *SELECTED.get_or_init(|| match std::env::var(VARIABLE) {
        Err(std::env::VarError::NotPresent) => None,
        Ok(name) if name.is_empty() => None,
        Ok(name) => Some(
            Mutant::named(&name)
                .unwrap_or_else(|| panic!("{VARIABLE}={name:?} names no mutant of this build")),
        ),
        Err(error) => panic!("{VARIABLE}: {error}"),
    })
}

/// Whether `mutant` is the selected one; the first time it is, the
/// reaching is written on standard error.
pub fn active(mutant: Mutant) -> bool {
    let on = selected() == Some(mutant);
    if on && !REACHED.swap(true, Ordering::Relaxed) {
        eprintln!("mqttiumd mutant reached: {}", mutant.name());
    }
    on
}

/// Whether the selected mutant is one of `mutants`, without recording a
/// reaching: for the guard a mutant switches off on the way of its own
/// deviation.
#[must_use]
pub fn any_of(mutants: &[Mutant]) -> bool {
    selected().is_some_and(|mutant| mutants.contains(&mutant))
}

/// Inserts the property of the selected mutant, if it is one of
/// `mutants`, at the end of the property section of a short MQTT 5 frame:
/// one whose Remaining Length is its second byte and whose property length
/// is the one byte at `properties`. A frame without a property section
/// (a two-byte PUBACK, say) gets one at `properties`. Returns whether the
/// frame was changed.
pub fn insert_property(mutants: &[Mutant], frame: &mut Vec<u8>, properties: usize) -> bool {
    let Some(mutant) = selected().filter(|mutant| mutants.contains(mutant)) else {
        return false;
    };
    let Some(bytes) = mutant.property() else {
        return false;
    };
    let grown = u8::try_from(bytes.len()).expect("a short property");
    let fits = |byte: u8| byte.checked_add(grown + 1).is_some_and(|n| n < 0x80);
    if frame.len() < 2 || frame.len() < properties || !fits(frame[1]) || !active(mutant) {
        return false;
    }
    if frame.len() == properties {
        // A short form without the property length: add an empty one.
        frame.push(0);
        frame[1] = frame[1].checked_add(1).expect("a short frame");
    }
    let at = properties + 1 + usize::from(frame[properties]);
    frame[1] = frame[1].checked_add(grown).expect("a short frame");
    frame[properties] = frame[properties].checked_add(grown).expect("a short frame");
    frame.splice(at..at, bytes.iter().copied());
    true
}

// -- The product's mutation points that need more than one line ---------

use crate::codec::{EncodedSegments, Version};
use crate::topic_aliases::TopicAliases;
use mqttiumd_contract::packet::{OutboundFrame, Qos, SharedBytes};
use mqttiumd_contract::properties::{PublishProperties, UserProperties};
use mqttiumd_contract::subscription_id::ReceiverIds;
use std::num::NonZeroU16;

/// The CONNACK the selected mutant writes instead of the product's, for
/// [`crate::codec::encode_frame_bytes`]: Response Information, which needs
/// no size limit lifted.
pub fn control_frame(version: Version, frame: OutboundFrame) -> Option<Vec<u8>> {
    if version != Version::V5 || !matches!(frame, OutboundFrame::Connack { .. }) {
        return None;
    }
    let mutants = [Mutant::ConnackResponseInformation];
    if !any_of(&mutants) {
        return None;
    }
    let mut bytes = crate::codec::encode(frame).ok()?;
    insert_property(&mutants, &mut bytes, 4).then_some(bytes)
}

/// The control frame the sink writes after it checked its size against the
/// peer's Maximum Packet Size: a diagnostic mutant of a CONNACK, PUBACK,
/// PUBREC or (whole) SUBACK adds its property there, so the oversized frame
/// reaches the peer.
pub fn after_size_check(
    version: Version,
    frame: OutboundFrame,
    bytes: crate::FrameBytes,
) -> crate::FrameBytes {
    if version != Version::V5 {
        return bytes;
    }
    let (mutants, properties): (&[Mutant], usize) = match frame {
        OutboundFrame::Connack { .. } => (&CONNACK_DIAGNOSTICS, 4),
        OutboundFrame::Puback { .. } => (&PUBACK_DIAGNOSTICS, 5),
        OutboundFrame::Pubrec { .. } => (&PUBREC_DIAGNOSTICS, 5),
        OutboundFrame::Suback { .. } => (&SUBACK_DIAGNOSTICS, 4),
        OutboundFrame::Pubrel { .. } => (&PUBREL_DIAGNOSTICS, 5),
        OutboundFrame::Pubcomp { .. } => (&PUBCOMP_DIAGNOSTICS, 5),
        OutboundFrame::Unsuback { .. } => (&UNSUBACK_DIAGNOSTICS, 4),
        _ => return bytes,
    };
    if !any_of(mutants) {
        return bytes;
    }
    let mut out = bytes.as_slice().to_vec();
    if out.len() == 4 && properties == 5 {
        // The short form of an acknowledgement: write its reason (0)
        // so that a property list can follow.
        out.push(0);
        out[1] += 1;
    }
    if insert_property(mutants, &mut out, properties) {
        crate::FrameBytes::from(out)
    } else {
        bytes
    }
}

/// The assembled MQTT 5 SUBACK of a request of several parts, after its
/// size check.
pub fn assembled_suback(version: Version, unsubscribe: bool, mut bytes: Vec<u8>) -> Vec<u8> {
    if version == Version::V5 && !unsubscribe {
        insert_property(&SUBACK_DIAGNOSTICS, &mut bytes, 4);
    }
    bytes
}

/// Whether the selected mutant lifts the size check of a refusal
/// (a DISCONNECT diagnostic mutant).
#[must_use]
pub fn refusal_unbounded() -> bool {
    any_of(&DISCONNECT_DIAGNOSTICS)
}

/// The ClientId of an MQTT 3.1.1 CONNECT under the selected mutant.
pub fn legacy_client_id(version: Version, client_id: &[u8]) -> &[u8] {
    if version == Version::V5 && client_id.len() > 7 && active(Mutant::ClientIdPrefix) {
        return &client_id[..7];
    }
    if version == Version::V311 && client_id.len() > 7 && active(Mutant::LegacyClientIdPrefix) {
        &client_id[..7]
    } else {
        client_id
    }
}

/// The CleanSession processing of an MQTT 3.1.1 CONNECT under the
/// selected mutant: the decoded Clean Start and Session Expiry.
pub fn legacy_clean_session(
    version: Version,
    clean_start: bool,
    expiry: Option<mqttiumd_contract::session::SessionExpiry>,
) -> (bool, Option<mqttiumd_contract::session::SessionExpiry>) {
    use mqttiumd_contract::session::SessionExpiry;
    if version != Version::V311 {
        if clean_start && active(Mutant::CleanStartReadAs0) {
            return (false, expiry);
        }
        if !clean_start && active(Mutant::CleanStart0ReadAs1) {
            return (true, expiry);
        }
        if active(Mutant::CleanStartInverted) {
            return (!clean_start, expiry);
        }
        if matches!(expiry, Some(SessionExpiry::After(_)))
            && active(Mutant::SessionExpiryReadAsNever)
        {
            return (clean_start, Some(SessionExpiry::Never));
        }
        if expiry != SessionExpiry::from_wire(0) && active(Mutant::SessionExpiryDropped) {
            return (clean_start, SessionExpiry::from_wire(0));
        }
        return (clean_start, expiry);
    }
    if !clean_start && active(Mutant::LegacyCleanSession0ReadAs1) {
        return (true, Some(SessionExpiry::OnDisconnect));
    }
    if clean_start {
        if active(Mutant::LegacyCleanSessionResumes) {
            return (false, expiry);
        }
        if active(Mutant::LegacyCleanSessionPersists) {
            return (true, Some(SessionExpiry::Never));
        }
        if active(Mutant::LegacyCleanSessionIgnored) {
            return (false, Some(SessionExpiry::Never));
        }
    } else if active(Mutant::LegacySessionNotKept) {
        return (false, Some(SessionExpiry::OnDisconnect));
    }
    (clean_start, expiry)
}

/// Whether the selected mutant accepts this received string, which the
/// product's UTF-8 rules refuse.
pub fn utf8_accepted(bytes: &[u8]) -> bool {
    let surrogate = bytes
        .windows(2)
        .any(|pair| pair[0] == 0xed && (0xa0..=0xbf).contains(&pair[1]));
    let overlong = bytes.iter().any(|&byte| matches!(byte, 0xc0 | 0xc1));
    let nul = bytes.contains(&0)
        && std::str::from_utf8(bytes).is_ok_and(|text| {
            !text.chars().any(|c| {
                let n = u32::from(c);
                n != 0 && (n <= 0x1f || (0x7f..=0x9f).contains(&n))
            })
        });
    (surrogate && active(Mutant::Utf8SurrogateAccepted))
        || (overlong && active(Mutant::Utf8OverlongAccepted))
        || (nul && active(Mutant::Utf8NulAccepted))
}

/// The first byte of a received PUBLISH under the selected mutant: QoS
/// bits 11 read as QoS 1 at the mutant's version.
pub fn publish_qos3(version: Version, first: u8) -> u8 {
    let mutant = match version {
        Version::V5 => Mutant::PublishQos3ReadAs1,
        Version::V311 => Mutant::LegacyPublishQos3ReadAs1,
    };
    if (first >> 1) & 3 == 3 && active(mutant) {
        first & !4
    } else {
        first
    }
}

/// Whether the selected mutant reads a SUBSCRIBE or an UNSUBSCRIBE
/// without any filter.
pub fn empty_list_accepted(version: Version, unsubscribe: bool) -> bool {
    active(match (version, unsubscribe) {
        (Version::V5, false) => Mutant::EmptySubscribeAccepted,
        (Version::V5, true) => Mutant::EmptyUnsubscribeAccepted,
        (Version::V311, false) => Mutant::LegacyEmptySubscribeAccepted,
        (Version::V311, true) => Mutant::LegacyEmptyUnsubscribeAccepted,
    })
}

/// Whether the selected mutant reads the Topic Filters of a SUBSCRIBE or
/// an UNSUBSCRIBE without their UTF-8 check.
pub fn filter_utf8_unchecked(version: Version, unsubscribe: bool) -> bool {
    active(match (version, unsubscribe) {
        (Version::V5, false) => Mutant::SubscribeFilterUtf8Unchecked,
        (Version::V5, true) => Mutant::UnsubscribeFilterUtf8Unchecked,
        (Version::V311, false) => Mutant::LegacySubscribeFilterUtf8Unchecked,
        (Version::V311, true) => Mutant::LegacyUnsubscribeFilterUtf8Unchecked,
    })
}

/// The misplaced-wildcard verdicts of one Topic Filter character
/// (`#`, `+`) under the selected mutant.
pub fn misplaced_wildcards(version: Version, hash: bool, plus: bool) -> (bool, bool) {
    let (hash_mutant, plus_mutant) = match version {
        Version::V5 => (
            Mutant::FilterHashMisplacedAccepted,
            Mutant::FilterPlusMisplacedAccepted,
        ),
        Version::V311 => (
            Mutant::LegacyFilterHashMisplacedAccepted,
            Mutant::LegacyFilterPlusMisplacedAccepted,
        ),
    };
    (hash && !active(hash_mutant), plus && !active(plus_mutant))
}

/// The filter within a `$share/` one, if its ShareName is empty or has a
/// wildcard and the selected mutant accepts that.
pub fn misnamed_share(filter: &[u8]) -> Option<&[u8]> {
    let named = filter.strip_prefix(b"$share/")?;
    let (name, filter) = named.split_at(named.iter().position(|b| *b == b'/')?);
    let accepted = active(if name.is_empty() {
        Mutant::ShareNameEmptyAccepted
    } else {
        Mutant::ShareNameWildcardAccepted
    });
    (accepted && filter.len() > 1).then(|| &filter[1..])
}

/// The Packet Identifier an outgoing SUBACK (`!unsubscribe`) or UNSUBACK
/// writes under the selected mutant.
pub fn ack_identifier(version: Version, unsubscribe: bool, id: u16) -> u16 {
    let mutant = match (version, unsubscribe) {
        (Version::V5, false) => Mutant::SubackIdentifierShifted,
        (Version::V311, false) => Mutant::LegacySubackIdentifierShifted,
        (Version::V5, true) => Mutant::UnsubackIdentifierShifted,
        (Version::V311, true) => Mutant::LegacyUnsubackIdentifierShifted,
    };
    if active(mutant) {
        id.wrapping_add(1).max(1)
    } else {
        id
    }
}

/// Whether the selected mutant writes a Packet Identifier in an outgoing
/// QoS 0 PUBLISH.
pub fn qos0_identifier_written(version: Version) -> bool {
    active(match version {
        Version::V5 => Mutant::Qos0IdentifierWritten,
        Version::V311 => Mutant::LegacyQos0IdentifierWritten,
    })
}

/// The DUP and QoS bits the selected mutant gives an outgoing QoS 0
/// PUBLISH.
pub fn qos0_first_bits(version: Version) -> u8 {
    let (dup, qos1) = match version {
        Version::V5 => (Mutant::Qos0DupSet, Mutant::Qos0WrittenQos1),
        Version::V311 => (Mutant::LegacyQos0DupSet, Mutant::LegacyQos0WrittenQos1),
    };
    if active(dup) {
        8
    } else if active(qos1) {
        2
    } else {
        0
    }
}

/// The properties of an outgoing PUBLISH whose Subscription Identifiers a
/// mutant changes, None if none does.
pub fn other_identifiers(given: &PublishProperties) -> Option<PublishProperties> {
    let ids = given.subscription_ids.as_ref()?;
    let mut left: Vec<_> = ids.iter().collect();
    if active(Mutant::SubscriptionIdentifiersLeftOut) {
        left.clear();
    } else if active(Mutant::FirstSubscriptionIdentifierOnly) {
        left.truncate(1);
    } else if active(Mutant::EqualSubscriptionIdentifiersOnce) {
        left.dedup();
    } else {
        return None;
    }
    let left = ReceiverIds::new(left.into_iter().map(|id| ((), id)).collect());
    let left = left.expect("fewer of them");
    Some(PublishProperties {
        subscription_ids: left.and_then(|ids| ids.of(())),
        ..given.clone()
    })
}

/// The User Properties of an outgoing PUBLISH: in the reverse order, or each
/// value with its last byte replaced, under their mutants.
pub fn outgoing_user_properties(given: &UserProperties) -> UserProperties {
    let mut pairs: Vec<(Vec<u8>, Vec<u8>)> = given
        .iter()
        .map(|(name, value)| (name.to_vec(), value.to_vec()))
        .collect();
    if active(Mutant::UserPropertiesReversed) {
        pairs.reverse();
    }
    if active(Mutant::UserPropertyValueAltered) {
        for last in pairs.iter_mut().filter_map(|(_, value)| value.last_mut()) {
            *last = b'_';
        }
    }
    UserProperties::from_pairs(pairs).expect("as long as the given ones")
}

/// Replaces the last byte written with '_' under `mutant`.
pub fn alter_last(header: &mut crate::FrameBytes, mutant: Mutant) {
    if active(mutant) {
        let at = header.len() - 1;
        header[at] = b'_';
    }
}

/// Whether the selected mutant reads an empty Topic Filter.
pub fn empty_filter_accepted(version: Version) -> bool {
    active(match version {
        Version::V5 => Mutant::EmptyFilterAccepted,
        Version::V311 => Mutant::LegacyEmptyFilterAccepted,
    })
}

/// The identifier an acknowledgement of first byte `first` writes under
/// the selected mutant.
pub fn inbound_ack_identifier(version: Version, first: u8, id: u16) -> u16 {
    if version == Version::V5
        && matches!(first, 0x40 | 0x50 | 0x62 | 0x70)
        && id > 0xff
        && active(Mutant::AckIdentifierHighByteCleared)
    {
        return (id & 0xff).max(1);
    }
    if version == Version::V311 && first == 0x50 && active(Mutant::LegacyPubrecIdentifierSwapped) {
        return id.swap_bytes().max(1);
    }
    let mutant = match (version, first) {
        (Version::V5, 0x40) => Mutant::PubackIdentifierShifted,
        (Version::V5, 0x50) => Mutant::PubrecIdentifierShifted,
        (Version::V311, 0x50) => Mutant::LegacyPubrecIdentifierShifted,
        (Version::V311, 0x40) => Mutant::LegacyPubackIdentifierShifted,
        (Version::V5, 0x70) => Mutant::PubcompIdentifierShifted,
        (Version::V5, 0x62) => Mutant::PubrelIdentifierShifted,
        _ => return id,
    };
    if active(mutant) {
        id.wrapping_add(1).max(1)
    } else {
        id
    }
}

/// The Will Retain of a stored Will under the selected mutant.
pub fn will_retain(version: Version, retain: bool) -> bool {
    let (forced, cleared) = match version {
        Version::V5 => (Mutant::WillRetainForced, Mutant::WillRetainCleared),
        Version::V311 => (
            Mutant::LegacyWillRetainForced,
            Mutant::LegacyWillRetainCleared,
        ),
    };
    if retain {
        !active(cleared)
    } else {
        active(forced)
    }
}

/// Whether the selected mutant reads a CONNECT whose Protocol Name is not
/// "MQTT"; `level` is the byte that follows the name.
pub fn protocol_name_accepted(level: Option<u8>) -> bool {
    match level {
        Some(5) => active(Mutant::ProtocolNameUnchecked),
        Some(4) => active(Mutant::LegacyProtocolNameUnchecked),
        _ => false,
    }
}

/// Whether the selected mutant ignores the reserved flag of a CONNECT.
pub fn reserved_connect_flag_accepted(version: Version) -> bool {
    active(match version {
        Version::V5 => Mutant::ConnectReservedFlagAccepted,
        Version::V311 => Mutant::LegacyConnectReservedFlagAccepted,
    })
}

/// Whether the selected mutant reads a User Name (`user`) or a Password
/// whose flag is 0 from the bytes left after the last field of a CONNECT.
pub fn absent_credential_read(version: Version, user: bool) -> bool {
    active(match (version, user) {
        (Version::V5, true) => Mutant::UserNameWithoutFlagRead,
        (Version::V5, false) => Mutant::PasswordWithoutFlagRead,
        (Version::V311, true) => Mutant::LegacyUserNameWithoutFlagRead,
        (Version::V311, false) => Mutant::LegacyPasswordWithoutFlagRead,
    })
}

/// Whether the selected mutant reads a CONNECT with the Will Flag that
/// ends after its Will Topic with an empty Will Payload.
pub fn will_payload_optional(version: Version) -> bool {
    active(match version {
        Version::V5 => Mutant::WillPayloadOptional,
        Version::V311 => Mutant::LegacyWillPayloadOptional,
    })
}

/// Whether the selected mutant drops a second CONNECT and keeps the
/// connection open.
pub fn second_connect_ignored(version: Version) -> bool {
    active(match version {
        Version::V5 => Mutant::SecondConnectIgnored,
        Version::V311 => Mutant::LegacySecondConnectIgnored,
    })
}

/// The connections `takeover-kept-open` sent their DISCONNECT 0x8E and
/// left open.
static TAKEN_OVER_LEFT_OPEN: std::sync::Mutex<Vec<u64>> = std::sync::Mutex::new(Vec::new());

/// Whether the selected mutant leaves the taken-over MQTT 5 `connection`
/// open once its DISCONNECT 0x8E is queued; it records the connection.
pub fn takeover_kept_open(connection: u64) -> bool {
    let kept_open = active(Mutant::TakeoverKeptOpen);
    if kept_open {
        TAKEN_OVER_LEFT_OPEN
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(connection);
    }
    kept_open
}

/// Whether `connection` was already sent its DISCONNECT 0x8E and left open
/// by `takeover-kept-open`: every later take-over of it (the pump of
/// pending CONNECTs, a blocked open, the owner's close) leaves it as it
/// is, with no second notice and no close.
pub fn taken_over_left_open(connection: u64) -> bool {
    TAKEN_OVER_LEFT_OPEN
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .contains(&connection)
}

/// The protocol level of the last CONNECT refused by a CONNACK (0: none),
/// which a never-connected peer does not keep.
static REFUSED_LEVEL: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);

/// Records the level of a CONNECT just refused by a CONNACK.
pub fn note_refused_connect(version: Version) {
    REFUSED_LEVEL.store(version.level(), Ordering::Relaxed);
}

/// Whether the selected mutant reads on from a connection whose CONNECT
/// was refused (it is closing and was never connected).
pub fn refused_input_read() -> bool {
    match REFUSED_LEVEL.load(Ordering::Relaxed) {
        5 => active(Mutant::RefusedInputRead),
        4 => active(Mutant::LegacyRefusedInputRead),
        _ => false,
    }
}

/// Whether a mutant that reads on from a refused connection is selected,
/// without recording a reaching: the consistency checks of the closing
/// connection's waiters let its deviation run to the wire.
#[must_use]
pub fn refused_input_read_selected() -> bool {
    any_of(&[Mutant::RefusedInputRead, Mutant::LegacyRefusedInputRead])
}

/// Whether the selected mutant accepts the bytes left after the last field
/// of a CONNECT.
pub fn connect_trailing_accepted(version: Version, will: bool) -> bool {
    match version {
        Version::V5 => active(Mutant::ConnectTrailingFieldsAccepted),
        Version::V311 => !will && active(Mutant::LegacyWillFieldsWithoutFlagAccepted),
    }
}

/// The Will QoS and Will Retain bits of a CONNECT without the Will Flag, as
/// the selected mutant checks them.
pub fn will_bits_without_flag(version: Version, bits: u8) -> u8 {
    if version != Version::V311 {
        if bits & 0x18 != 0 && active(Mutant::WillQosWithoutFlagAccepted) {
            return bits & !0x18;
        }
        if bits & 0x20 != 0 && active(Mutant::WillRetainWithoutFlagAccepted) {
            return bits & !0x20;
        }
        return bits;
    }
    if bits & 0x18 != 0 && active(Mutant::LegacyWillQosWithoutFlagAccepted) {
        return bits & !0x18;
    }
    if bits & 0x20 != 0 && active(Mutant::LegacyWillRetainWithoutFlagAccepted) {
        return bits & !0x20;
    }
    bits
}

/// The reason of a refused ClientId (empty, or longer than the profile),
/// under the selected mutant.
pub fn client_id_reason(version: Version, empty: bool, reason: u8) -> u8 {
    let mutant = if empty {
        Mutant::EmptyClientIdNotAuthorized
    } else {
        Mutant::LegacyLongClientIdNotAuthorized
    };
    if version == Version::V311 && active(mutant) {
        0x87
    } else {
        reason
    }
}

/// The ClientId bound of the profile, under the selected mutant.
pub fn client_id_limit(version: Version, client_id: &[u8], limit: usize) -> usize {
    let mutant = match version {
        Version::V5 => Mutant::ClientIdLimit22,
        Version::V311 => Mutant::LegacyClientIdLimit22,
    };
    if client_id.len() > 22 && active(mutant) {
        22
    } else {
        limit
    }
}

/// Whether the selected mutant leaves open the connection whose CONNECT was
/// just refused by a written CONNACK.
pub fn refusal_kept_open(version: Version, code: &str) -> bool {
    if code == "UnsupportedProtocolVersion" {
        active(Mutant::UnsupportedLevelKeptOpen)
    } else if code == "ExplicitClientIdRequired" && version == Version::V5 {
        active(Mutant::ClientIdRefusalKeptOpen)
    } else if code == "AuthenticationMethodNotSupported" && version == Version::V5 {
        active(Mutant::AuthMethodRefusalKeptOpen)
    } else if code == "WillPayloadFormatInvalid" && version == Version::V5 {
        active(Mutant::WillRefusalKeptOpen)
    } else if code == "ConnectOutsideProfile" && version == Version::V5 {
        active(Mutant::ConnectOutsideProfileKeptOpen)
    } else {
        version == Version::V311 && active(Mutant::LegacyRefusalKeptOpen)
    }
}

/// Whether the selected mutant leaves open the connection whose CONNECT a
/// check after its decoding refused by a written CONNACK
/// (`Runtime::connect_refused`): the ClientID rules of the listener, the
/// credentials, `max_keepalive`.
pub fn checked_refusal_kept_open(version: Version, code: &str) -> bool {
    if code == "ExplicitClientIdRequired" && version == Version::V5 {
        active(Mutant::ClientIdRefusalKeptOpen)
    } else {
        version == Version::V311 && active(Mutant::LegacyRefusalKeptOpen)
    }
}

/// The response limit the selected mutant gives the refusal of a malformed
/// MQTT 3.1.1 CONNECT, which the product closes without a packet.
pub fn malformed_legacy_connect_cap(first: u8, body: &[u8]) -> Option<u32> {
    (first >> 4 == 1
        && body
            .strip_prefix(b"\0\x04MQTT")
            .and_then(|rest| rest.first())
            == Some(&4)
        && active(Mutant::LegacyMalformedConnectAnswered))
    .then_some(u32::MAX)
}

/// Whether the selected mutant accepts this PUBLISH Topic Name, which the
/// product refuses.
pub fn topic_name_accepted(version: Version, bytes: &[u8]) -> bool {
    let wildcard = |c: u8| bytes.contains(&c);
    match version {
        Version::V5 => {
            (wildcard(b'#') && active(Mutant::TopicNameHashAccepted))
                || (wildcard(b'+') && active(Mutant::TopicNamePlusAccepted))
        }
        Version::V311 => {
            ((wildcard(b'#') || wildcard(b'+')) && active(Mutant::LegacyTopicNameWildcardAccepted))
                || (wildcard(b'+') && active(Mutant::LegacyTopicNamePlusAccepted))
        }
    }
}

/// Whether the selected mutant skips the UTF-8 check of this MQTT 5
/// PUBLISH Topic Name.
pub fn topic_name_utf8_skipped(version: Version, bytes: &[u8]) -> bool {
    match (version, std::str::from_utf8(bytes)) {
        (Version::V5, Err(_)) => active(Mutant::TopicNameUtf8Unchecked),
        (Version::V5, Ok(text)) => text.contains('\0') && active(Mutant::TopicNameNulAccepted),
        (Version::V311, Ok(text)) => {
            text.contains('\0') && active(Mutant::LegacyTopicNameNulAccepted)
        }
        (Version::V311, Err(_)) => false,
    }
}

/// Whether the selected mutant accepts this Variable Byte Integer that uses
/// more bytes than its value needs.
pub fn noncanonical_variable_accepted() -> bool {
    active(Mutant::VariableIntegerNoncanonicalAccepted)
}

/// Whether the selected mutant accepts this last Remaining Length byte of a
/// longer encoding than its value needs.
pub fn noncanonical_remaining_length_accepted(digit: usize, byte: u8) -> bool {
    digit > 0 && byte == 0 && active(Mutant::RemainingLengthNoncanonicalAccepted)
}

/// Whether the selected mutant accepts these reserved fixed-header flags.
pub fn reserved_flags_accepted(first: u8) -> bool {
    match first {
        0x60 => active(Mutant::PubrelFlags0000Accepted),
        0x6a => active(Mutant::PubrelFlags1010Accepted),
        0x80 => active(Mutant::SubscribeFlags0000Accepted),
        0x83 => active(Mutant::SubscribeFlags0011Accepted),
        0x8a => active(Mutant::SubscribeFlags1010Accepted),
        0xa3 => active(Mutant::UnsubscribeFlags0011Accepted),
        0xa0 => active(Mutant::UnsubscribeFlags0000Accepted),
        0xf1 => active(Mutant::AuthFlags0001Accepted),
        0xe1 => active(Mutant::DisconnectFlags0001Accepted),
        0xe2 => active(Mutant::LegacyDisconnectFlags0010Accepted),
        // QoS bits 11: the header lets it through for either version's
        // mutant; `publish_qos3` then reads it at its version.
        0x30..=0x3f if (first >> 1) & 3 == 3 => {
            any_of(&[Mutant::PublishQos3ReadAs1, Mutant::LegacyPublishQos3ReadAs1])
        }
        _ => false,
    }
}

/// The last byte of an outgoing Topic Name (`topic`) or Content Type
/// (`!topic`) under the selected mutant.
pub fn outgoing_last_byte(version: Version, topic: bool, byte: u8) -> u8 {
    let mutant = match (topic, version) {
        (true, Version::V5) => Mutant::PublishTopicAltered,
        (true, Version::V311) => Mutant::LegacyPublishTopicAltered,
        (false, _) => Mutant::ContentTypeAltered,
    };
    if active(mutant) { b'_' } else { byte }
}

/// The Payload Format Indicator an outgoing PUBLISH writes.
pub fn outgoing_pfi(pfi: u8) -> u8 {
    if pfi == 0 && active(Mutant::PfiZeroWrittenOne) {
        1
    } else {
        pfi
    }
}

/// The PUBLISH Topic Name the selected mutant matches instead of the
/// received one: normalized (e + U+0301 composed), or without a leading BOM.
pub fn rewritten_topic(version: Version, bytes: &[u8]) -> Option<Vec<u8>> {
    const DECOMPOSED: &[u8] = b"e\xcc\x81";
    let nfc = match version {
        Version::V5 => Mutant::TopicNfc,
        Version::V311 => Mutant::LegacyTopicNfc,
    };
    if bytes.windows(3).any(|w| w == DECOMPOSED) && active(nfc) {
        let mut out = Vec::with_capacity(bytes.len());
        let mut at = 0;
        while at < bytes.len() {
            if bytes[at..].starts_with(DECOMPOSED) {
                out.extend_from_slice(b"\xc3\xa9");
                at += 3;
            } else {
                out.push(bytes[at]);
                at += 1;
            }
        }
        return Some(out);
    }
    if version == Version::V311
        && bytes.starts_with(b"\xef\xbb\xbf")
        && active(Mutant::LegacyBomStripped)
    {
        return Some(bytes[3..].to_vec());
    }
    if version == Version::V5 && bytes.starts_with(b"\xef\xbb\xbf") && active(Mutant::BomStripped) {
        return Some(bytes[3..].to_vec());
    }
    None
}

/// The first byte of an outgoing PUBREL under the selected mutant.
pub fn pubrel_header(version: Version) -> u8 {
    let mutant = match version {
        Version::V5 => Mutant::PubrelHeader60,
        Version::V311 => Mutant::LegacyPubrelHeader60,
    };
    if active(mutant) { 0x60 } else { 0x62 }
}

/// The table as the last alias given left it, whoever gave it.
static LAST_ALIASES: std::sync::Mutex<Option<TopicAliases>> = std::sync::Mutex::new(None);

/// A client has just given an alias of `aliases`.
pub fn alias_given(aliases: &TopicAliases) {
    *LAST_ALIASES.lock().unwrap() = Some(aliases.clone());
}

/// The table of a connection that starts, empty in the product.
pub fn aliases_at_start(empty: TopicAliases) -> TopicAliases {
    let last = LAST_ALIASES.lock().unwrap().clone();
    last.filter(|_| active(Mutant::TopicAliasesSurvive))
        .unwrap_or(empty)
}

/// The highest `alias` accepted under this `maximum`.
pub fn topic_alias_maximum(maximum: u16, alias: Option<NonZeroU16>) -> u16 {
    if alias.is_some_and(|alias| alias.get() == maximum) && active(Mutant::TopicAliasMaximumRefused)
    {
        return maximum - 1;
    }
    maximum
}

/// The Topic Alias the selected mutant puts on every outgoing MQTT 5
/// PUBLISH.
pub fn publish_alias() -> Option<u16> {
    [
        (Mutant::PublishAliasOne, 1),
        (Mutant::PublishAliasZero, 0),
        (Mutant::PublishAliasTwo, 2),
    ]
    .into_iter()
    .find_map(|(mutant, alias)| active(mutant).then_some(alias))
}

fn push_varint(out: &mut Vec<u8>, mut value: usize) {
    loop {
        let mut byte = (value % 128) as u8;
        value /= 128;
        if value > 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if value == 0 {
            return;
        }
    }
}

fn read_varint(bytes: &[u8]) -> (usize, usize) {
    let (mut value, mut shift) = (0usize, 0);
    for (index, byte) in bytes.iter().enumerate() {
        value |= usize::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return (value, index + 1);
        }
        shift += 7;
    }
    panic!("a truncated variable byte integer");
}

/// The MQTT 5 PUBLISH header `header` with a Topic Alias property first
/// in its property list; the topic name stays.
pub fn with_alias(
    header: &crate::FrameBytes,
    alias: u16,
    topic_len: usize,
    has_packet_id: bool,
    payload: &SharedBytes,
    expiry_value_offset: Option<usize>,
) -> EncodedSegments {
    let old = header.as_slice();
    let (body, body_len) = read_varint(&old[1..]);
    let fixed = 1 + body_len + 2 + topic_len + if has_packet_id { 2 } else { 0 };
    let (props, props_len) = read_varint(&old[fixed..]);
    let added = [0x23, (alias >> 8) as u8, alias as u8];
    let new_props = props + added.len();
    let mut prop_head = Vec::new();
    push_varint(&mut prop_head, new_props);
    let new_body = body + added.len() + prop_head.len() - props_len;
    let mut out = vec![old[0]];
    push_varint(&mut out, new_body);
    out.extend_from_slice(&old[1 + body_len..fixed]);
    out.extend_from_slice(&prop_head);
    out.extend_from_slice(&added);
    out.extend_from_slice(&old[fixed + props_len..]);
    let grown = out.len() - old.len();
    EncodedSegments {
        total_len: out.len() + payload.len(),
        header: crate::FrameBytes::from(out),
        payload: (!payload.is_empty()).then(|| payload.clone()),
        expiry_value_offset: expiry_value_offset.map(|at| at + grown),
    }
}

/// A SUBACK or UNSUBACK of several codes, `bytes`, whose codes start at
/// `codes` (after the identifier and, at level 5, the property length),
/// written as two packets: one for the first code, one for the others. An
/// MQTT 3.1.1 UNSUBACK (no codes) is written twice.
#[must_use]
pub fn split_filter_ack(bytes: &[u8], codes: usize) -> Vec<u8> {
    let header = &bytes[2..codes];
    let list = &bytes[codes..];
    let mut out = Vec::new();
    let parts: [&[u8]; 2] = if list.is_empty() {
        [&[], &[]]
    } else {
        [&list[..1], &list[1..]]
    };
    for part in parts {
        out.push(bytes[0]);
        out.push(u8::try_from(header.len() + part.len()).expect("a short filter ack"));
        out.extend_from_slice(header);
        out.extend_from_slice(part);
    }
    out
}

/// Whether the selected mutant skips the next byte of a packet body split
/// across socket reads: true once.
pub fn lose_split_byte() -> bool {
    static DONE: AtomicBool = AtomicBool::new(false);
    selected() == Some(Mutant::SplitReadByteLost)
        && !DONE.swap(true, Ordering::Relaxed)
        && active(Mutant::SplitReadByteLost)
}

/// The subscription options byte under the selected Retain Handling mutant.
pub fn retain_handling(version: Version, options: u8) -> u8 {
    let handling = (options >> 4) & 3;
    match version {
        Version::V5 if handling == 0 && active(Mutant::RetainHandling0ReadAs2) => options | 0x20,
        Version::V5 if handling == 1 && active(Mutant::RetainHandling1ReadAs0) => options & !0x30,
        Version::V311 if active(Mutant::LegacyRetainedReplaySkipped) => options | 0x20,
        _ => options,
    }
}

/// Whether the selected mutant discards the bytes read after a whole
/// packet in the same socket read: true once.
pub fn drop_concatenated_tail() -> bool {
    static DONE: AtomicBool = AtomicBool::new(false);
    selected() == Some(Mutant::ConcatenatedTailDropped)
        && !DONE.swap(true, Ordering::Relaxed)
        && active(Mutant::ConcatenatedTailDropped)
}

/// Whether a refusal of a connected peer keeps its connection open under
/// the selected mutant, by the refusal's reason.
pub fn connected_refusal_kept_open(version: Version, reason: u8) -> bool {
    version == Version::V5
        && match reason {
            0x81 => active(Mutant::MalformedRefusalKeptOpen),
            0x82 => active(Mutant::ProtocolErrorDisconnectKeptOpen),
            _ => false,
        }
}

/// The Packet Identifier written in an outgoing PUBLISH under the selected
/// mutant.
pub fn outgoing_identifier(version: Version, id: u16) -> u16 {
    let (zero, constant) = match version {
        Version::V5 => (
            Mutant::OutgoingIdentifierZero,
            Mutant::OutgoingIdentifierConstant,
        ),
        Version::V311 => (
            Mutant::LegacyOutgoingIdentifierZero,
            Mutant::LegacyOutgoingIdentifierConstant,
        ),
    };
    if active(zero) {
        0
    } else if active(constant) {
        1
    } else {
        id
    }
}

/// An UNSUBSCRIBE filter whose last level the selected mutant reads as `+`.
pub fn unsubscribe_filter(version: Version, filter: &[u8]) -> Option<Vec<u8>> {
    let mutant = match version {
        Version::V5 => Mutant::UnsubscribeFilterGeneralized,
        Version::V311 => Mutant::LegacyUnsubscribeFilterGeneralized,
    };
    let cut = filter.iter().rposition(|b| *b == b'/')?;
    let last = &filter[cut + 1..];
    if last == b"+" || last == b"#" || !active(mutant) {
        return None;
    }
    let mut out = filter[..=cut].to_vec();
    out.push(b'+');
    Some(out)
}

/// Whether the selected mutant drops this received MQTT 5 PUBLISH as a
/// duplicate because it reuses the identifier of the previous one at its
/// QoS (1 or 2).
pub fn reused_identifier_dropped(version: Version, qos2: bool, id: u16) -> bool {
    use std::sync::atomic::AtomicU32;
    static LAST: [AtomicU32; 2] = [AtomicU32::new(0), AtomicU32::new(0)];
    let mutant = match (version, qos2) {
        (Version::V5, true) => Mutant::ReusedQos2IdentifierDropped,
        (Version::V5, false) => Mutant::ReusedQos1IdentifierDropped,
        (Version::V311, false) => Mutant::LegacyReusedQos1IdentifierDropped,
        (Version::V311, true) => return false,
    };
    if selected() != Some(mutant) {
        return false;
    }
    let previous = LAST[usize::from(qos2)].swap(u32::from(id), Ordering::Relaxed);
    previous == u32::from(id) && active(mutant)
}

/// The first byte of a WebSocket frame of the broker under the selected
/// mutant.
pub fn websocket_frame(first: u8) -> u8 {
    if active(Mutant::WebsocketPacketsInText) {
        0x81
    } else if active(Mutant::LegacyWebsocketPacketsInReserved) {
        0x83
    } else {
        first
    }
}

/// The answer to a WebSocket request under the selected mutant.
pub fn websocket_answer(answer: String) -> String {
    const NAME: &str = "Sec-WebSocket-Protocol: mqtt\r\n";
    if active(Mutant::WebsocketSubprotocolUnnamed) {
        answer.replace(NAME, "")
    } else if active(Mutant::LegacyWebsocketSubprotocolOld) {
        answer.replace(NAME, "Sec-WebSocket-Protocol: mqttv3.1\r\n")
    } else {
        answer
    }
}

/// The QoS of a stored Will under the selected mutant.
pub fn will_qos(version: Version, qos: Qos) -> Qos {
    let mutant = match version {
        Version::V5 => Mutant::WillQosAtMostOne,
        Version::V311 => Mutant::LegacyWillQosAtMostOne,
    };
    if qos == Qos::ExactlyOnce && active(mutant) {
        Qos::AtLeastOnce
    } else {
        qos
    }
}

/// The identifier the selected mutant assigns to an empty ClientID in
/// place of the one drawn.
pub fn assigned_client_id(version: Version, prefix: &str, drawn: String) -> String {
    if active(match version {
        Version::V5 => Mutant::AssignedClientIdConstant,
        Version::V311 => Mutant::LegacyAssignedClientIdConstant,
    }) {
        format!("{prefix}constant")
    } else {
        drawn
    }
}

/// Whether the selected mutant assigns an identifier that another session
/// or CONNECT holds.
pub fn held_client_id_assigned() -> bool {
    any_of(&[
        Mutant::AssignedClientIdConstant,
        Mutant::LegacyAssignedClientIdConstant,
    ]) || active(Mutant::AssignedClientIdHeld)
}

/// The identifiers assigned to empty MQTT 3.1.1 ClientIds.
static LEGACY_ASSIGNED: std::sync::Mutex<Vec<Vec<u8>>> = std::sync::Mutex::new(Vec::new());

/// `id` with its last byte changed.
fn other_client_id(id: &SharedBytes) -> SharedBytes {
    let mut other = id.as_slice().to_vec();
    if let Some(last) = other.last_mut() {
        *last = b'x';
    }
    SharedBytes::copy_from(&other, other.len()).expect("the length of the identifier")
}

/// What the CONNACK names as the identifier assigned, `id`, under the
/// selected mutant.
pub fn announced_client_id(id: SharedBytes) -> Option<SharedBytes> {
    if active(Mutant::AssignedClientIdUnannounced) {
        None
    } else if active(Mutant::AssignedClientIdOther) {
        Some(other_client_id(&id))
    } else {
        Some(id)
    }
}

/// Records the identifier assigned to an empty MQTT 3.1.1 ClientId.
pub fn note_legacy_assigned(id: &SharedBytes) {
    if any_of(&[Mutant::LegacyAssignedClientIdOther]) {
        LEGACY_ASSIGNED
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(id.as_slice().to_vec());
    }
}

/// The identifier the session of an MQTT 3.1.1 CONNECT is opened under:
/// another than `id` if that one was assigned and the mutant is selected.
pub fn legacy_session_client_id(version: Version, id: SharedBytes) -> SharedBytes {
    if version == Version::V311 {
        let mut assigned = LEGACY_ASSIGNED
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Taken out: a later CONNECT that gives this identifier itself
        // keeps it.
        if let Some(at) = assigned.iter().position(|one| one == id.as_slice())
            && active(Mutant::LegacyAssignedClientIdOther)
        {
            assigned.swap_remove(at);
            return other_client_id(&id);
        }
    }
    id
}

/// The payload of the first retained message of each topic
/// (`retained-not-replaced`).
static FIRST_RETAINED: std::sync::Mutex<std::collections::BTreeMap<Vec<u8>, Vec<u8>>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

/// The RETAIN flag of a received PUBLISH under the selected mutant. The
/// payload tells a replacement from the same PUBLISH read once more.
pub fn publish_retain(version: Version, topic: &[u8], payload: &[u8], retain: bool) -> bool {
    if version != Version::V5 || !retain || payload.is_empty() {
        return retain;
    }
    if active(Mutant::RetainedNotStored) {
        return false;
    }
    if !any_of(&[Mutant::RetainedNotReplaced]) {
        return true;
    }
    let mut first = FIRST_RETAINED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let kept = first
        .entry(topic.to_vec())
        .or_insert_with(|| payload.to_vec());
    kept == payload || !active(Mutant::RetainedNotReplaced)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_mutant_has_a_distinct_name_that_finds_it() {
        for mutant in Mutant::ALL {
            assert_eq!(Mutant::named(mutant.name()), Some(*mutant));
        }
        let mut names: Vec<_> = Mutant::ALL.iter().map(|m| m.name()).collect();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), Mutant::ALL.len());
        assert_eq!(Mutant::named("no-such-mutant"), None);
    }

    #[test]
    fn every_property_a_mutant_inserts_is_well_formed() {
        for mutant in Mutant::ALL {
            let Some(bytes) = mutant.property() else {
                continue;
            };
            if bytes[0] == 0x11 {
                // Session Expiry Interval: a Four Byte Integer.
                assert_eq!(bytes.len(), 5, "{}", mutant.name());
                continue;
            }
            let mut at = 1;
            let mut strings = 0;
            while at < bytes.len() {
                let length = usize::from(u16::from_be_bytes([bytes[at], bytes[at + 1]]));
                at += 2 + length;
                strings += 1;
            }
            assert_eq!(at, bytes.len(), "{}", mutant.name());
            assert_eq!(
                strings,
                if bytes[0] == 0x26 { 2 } else { 1 },
                "{}",
                mutant.name()
            );
        }
    }
}
