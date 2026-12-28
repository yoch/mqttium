//! What a row of a subscription may say.

use mqttiumd_contract::pubsub::SubscriptionOptions;

use crate::error::Fault;

/// Validate discriminants before a route can be selected or copied.
pub(crate) fn route_options(value: i64) -> Result<SubscriptionOptions, Fault> {
    u8::try_from(value)
        .ok()
        .and_then(SubscriptionOptions::from_bits)
        .ok_or(Fault::Corrupt)
}

pub(crate) fn route_filter(bytes: &[u8]) -> Result<(), Fault> {
    if !mqttiumd_contract::topic::valid_filter(bytes) {
        return Err(Fault::Corrupt);
    }
    Ok(())
}
