//! Wire-level framing, codecs, and buffer types for `mqttiumd`.
//!
//! Depends only on `mqttiumd-contract` and `std` so protocol codecs and
//! WebSocket framing can be tested and formally verified in isolation from the
//! runtime, sockets, stores, and clocks.
#![forbid(unsafe_code)]

pub mod codec;
pub mod frame_bytes;
#[cfg(feature = "mutants")]
pub mod mutant;
pub mod topic_aliases;
pub mod ws;

pub use frame_bytes::{FrameBytes, INLINE_FRAME_CAP};

/// Largest payload a PUBLISH may carry on the wire.
pub const MAX_PAYLOAD: usize = 1_048_576;

/// A PUBLISH with the longest payload and the longest topic, and what stands
/// around them.
pub const MAX_PACKET_BYTES: usize = MAX_PAYLOAD + mqttiumd_contract::topic::MAX_TOPIC_BYTES + 1_024;

const _: () = assert!(MAX_PAYLOAD + mqttiumd_contract::topic::MAX_TOPIC_BYTES < MAX_PACKET_BYTES);
// The properties of a PUBLISH have no bound but that of their packet.
const _: () = assert!(MAX_PACKET_BYTES <= mqttiumd_contract::properties::MAX_PROPERTY_BYTES);

/// Default Receive Maximum announced in CONNACK and used as the broker's
/// default inflight message bound.
pub const DEFAULT_RECEIVE_MAXIMUM: u16 = 20;
