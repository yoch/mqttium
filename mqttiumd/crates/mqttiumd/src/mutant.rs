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
}

impl Mutant {
    /// The mutant called `name`, if there is one.
    #[must_use]
    pub fn named(name: &str) -> Option<Self> {
        Self::ALL.iter().copied().find(|mutant| mutant.name() == name)
    }

    /// The property this mutant inserts into a short MQTT 5 frame, when it
    /// inserts one: Response Information "r" (0x1a), a Reason String "x"
    /// (0x1f) or a User Property ("k", "v") (0x26), the shortest of each.
    #[must_use]
    pub fn property(self) -> Option<&'static [u8]> {
        use Mutant::*;
        match self {
            ConnackResponseInformation => Some(&[0x1a, 0, 1, b'r']),
            ConnackReasonString | SubackReasonString | PubackReasonString
            | PubrecReasonString | DisconnectReasonString => Some(&[0x1f, 0, 1, b'x']),
            ConnackUserProperty | SubackUserProperty | PubackUserProperty
            | PubrecUserProperty | DisconnectUserProperty => {
                Some(&[0x26, 0, 1, b'k', 0, 1, b'v'])
            }
            _ => None,
        }
    }
}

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
    if !active(mutant) {
        return false;
    }
    let grown = u8::try_from(bytes.len()).expect("a short property");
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
use mqttiumd_contract::packet::{OutboundFrame, SharedBytes};

/// The control frame a selected mutant writes instead of the product's,
/// for the MQTT 5 CONNACK, PUBACK and PUBREC of
/// [`crate::codec::encode_frame_bytes`].
pub fn control_frame(version: Version, frame: OutboundFrame) -> Option<Vec<u8>> {
    use Mutant::*;
    if version != Version::V5 {
        return None;
    }
    let (mutants, properties): (&[Mutant], usize) = match frame {
        OutboundFrame::Connack { .. } => (
            &[ConnackResponseInformation, ConnackReasonString, ConnackUserProperty],
            4,
        ),
        OutboundFrame::Puback { .. } => (&[PubackReasonString, PubackUserProperty], 5),
        OutboundFrame::Pubrec { .. } => (&[PubrecReasonString, PubrecUserProperty], 5),
        _ => return None,
    };
    if !any_of(mutants) {
        return None;
    }
    let mut bytes = crate::codec::encode(frame).ok()?;
    if bytes.len() == 4 && properties == 5 {
        // The short form of an acknowledgement: write its reason (0)
        // so that a property list can follow.
        bytes.push(0);
        bytes[1] += 1;
    }
    insert_property(mutants, &mut bytes, properties).then_some(bytes)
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
    header: &crate::net::FrameBytes,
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
        header: crate::net::FrameBytes::from(out),
        payload: (!payload.is_empty()).then(|| payload.clone()),
        expiry_value_offset: expiry_value_offset.map(|at| at + grown),
    }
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
}
