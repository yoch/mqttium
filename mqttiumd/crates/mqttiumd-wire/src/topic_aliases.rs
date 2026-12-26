//! The Topic Aliases that a client gives on its connection (MQTT 5
//! §3.3.2.3.4). The core sees none of
//! them: a PUBLISH has its whole topic once it is decoded.

use mqttiumd_contract::packet::SharedBytes;
use std::num::NonZeroU16;
use std::sync::Arc;

/// How many a client may give without `max_topic_alias`, as in Mosquitto.
pub const DEFAULT: u16 = 10;

/// Those of a connection, which end with it (MQTT-3.3.2-7). A copy has its own
/// table from the first alias that changes in one of the two.
#[derive(Clone, Default)]
pub struct TopicAliases {
    maximum: u16,
    topics: Option<Arc<Vec<Option<SharedBytes>>>>,
}

/// Where the aliases of the connection of a packet are. The decoder asks for a
/// PUBLISH that has an alias, and for no other packet.
pub trait Aliases {
    fn table(&mut self) -> Option<&mut TopicAliases>;
}

impl Aliases for TopicAliases {
    fn table(&mut self) -> Option<&mut TopicAliases> {
        Some(self)
    }
}

impl TopicAliases {
    /// None yet, and `maximum` at most: every one up to it is accepted
    /// (MQTT-3.3.2-12).
    #[must_use]
    pub const fn new(maximum: u16) -> Self {
        Self {
            maximum,
            topics: None,
        }
    }

    #[must_use]
    pub const fn maximum(&self) -> u16 {
        self.maximum
    }

    /// The topic that has the `alias`.
    #[must_use]
    pub fn topic(&self, alias: NonZeroU16) -> Option<&SharedBytes> {
        let topics = self.topics.as_ref()?;
        topics.get(usize::from(alias.get()) - 1)?.as_ref()
    }

    /// Gives the `alias`, no more than the maximum, to a valid `topic`.
    pub fn give(&mut self, alias: NonZeroU16, topic: SharedBytes) {
        let topics = Arc::make_mut(self.topics.get_or_insert_default());
        let count = usize::from(alias.get());
        if topics.len() < count {
            topics.resize(count, None);
        }
        topics[count - 1] = Some(topic);
        #[cfg(feature = "mutants")]
        crate::mutant::alias_given(self);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn alias(alias: u16) -> NonZeroU16 {
        NonZeroU16::new(alias).unwrap()
    }

    fn topic(name: &[u8]) -> SharedBytes {
        SharedBytes::copy_from(name, 16).unwrap()
    }

    #[test]
    fn a_copy_and_its_table_change_apart() {
        let mut table = TopicAliases::new(3);
        assert!(table.topic(alias(3)).is_none());
        table.give(alias(2), topic(b"a"));
        let mut copy = table.clone();
        copy.give(alias(2), topic(b"b"));
        copy.give(alias(3), topic(b"c"));
        let of = |table: &TopicAliases| {
            [1, 2, 3].map(|n| table.topic(alias(n)).map(|topic| topic.as_slice().to_vec()))
        };
        assert_eq!(of(&table), [None, Some(b"a".to_vec()), None]);
        assert_eq!(of(&copy), [None, Some(b"b".to_vec()), Some(b"c".to_vec())]);
    }
}
