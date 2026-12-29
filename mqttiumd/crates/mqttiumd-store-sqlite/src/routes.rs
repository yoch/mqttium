//! What a row of a subscription may say.

use mqttiumd_contract::pubsub::SubscriptionOptions;
use mqttiumd_contract::subscription_id::{SubscriptionId, SubscriptionIds};

use crate::error::Fault;

/// Validate discriminants before a route can be selected or copied.
pub(crate) fn route_options(value: i64) -> Result<SubscriptionOptions, Fault> {
    u8::try_from(value)
        .ok()
        .and_then(SubscriptionOptions::from_bits)
        .ok_or(Fault::Corrupt)
}

pub(crate) fn route_identifier(value: Option<i64>) -> Result<Option<SubscriptionId>, Fault> {
    let of = |value: i64| u32::try_from(value).ok().and_then(SubscriptionId::new);
    value
        .map(|value| of(value).ok_or(Fault::Corrupt))
        .transpose()
}

/// The Subscription Identifiers of a copy, from the column `at`.
pub(crate) fn identifiers(
    row: &rusqlite::Row<'_>,
    at: usize,
) -> Result<Option<SubscriptionIds>, Fault> {
    let block = match row.get_ref(at)? {
        rusqlite::types::ValueRef::Null => return Ok(None),
        rusqlite::types::ValueRef::Blob(block) => block,
        _ => return Err(Fault::Corrupt),
    };
    let ids = SubscriptionIds::from_block(block).map_err(|_| Fault::Corrupt)?;
    Ok(Some(ids))
}

pub(crate) fn route_filter(bytes: &[u8]) -> Result<(), Fault> {
    if !mqttiumd_contract::topic::valid_filter(bytes) {
        return Err(Fault::Corrupt);
    }
    Ok(())
}
