//! What a run holds at most: one value for each capacity, read by the store,
//! the core, the coordinator and the delivery shards.

/// The capacities of a run. A table that serves two of them is sized from
/// these alone: nothing else in the broker states one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Capacities {
    /// Sessions, connected or stored.
    pub sessions: u32,
    /// Subscriptions of all the clients.
    pub subscriptions: u32,
    /// Subscriptions of one client.
    pub subscriptions_per_client: u32,
    /// Stored messages: a message counts once for each receiver, a retained
    /// one and a Will once.
    pub stored_messages: u32,
    /// Retained messages.
    pub retained_messages: u32,
    /// Wills, those of connected clients included.
    pub wills: u32,
    /// Receivers of one message.
    pub receivers: u32,
}

impl Capacities {
    pub const DEFAULT: Self = Self {
        sessions: 4_096,
        subscriptions: mqttiumd_contract::pubsub::MAX_SUBSCRIPTIONS as u32,
        subscriptions_per_client: mqttiumd_contract::pubsub::MAX_SUBSCRIPTIONS as u32,
        stored_messages: 65_536,
        retained_messages: mqttiumd_contract::retained::MAX_RETAINED_TOPICS as u32,
        wills: mqttiumd_contract::will::MAX_WILL_INTENTS as u32,
        receivers: 1_024,
    };

    /// The most sessions.
    #[inline]
    #[must_use]
    pub const fn sessions(&self) -> usize {
        self.sessions as usize
    }

    /// The exchange slots of an owner: every session's window of exchanges,
    /// which only its client ends (record 0061), whatever the connections.
    #[must_use]
    pub const fn exchange_slots(&self) -> u32 {
        self.sessions * crate::receiving::MAXIMUM as u32
    }

    /// The rows of an owner's delivery table: every message the store admits,
    /// since a recovery hands the owner every stored delivery, those of
    /// absent sessions included. It is also the bound of the outgoing
    /// bindings (`Limits::outgoing_bindings`).
    #[inline]
    #[must_use]
    pub const fn delivery_rows(&self) -> usize {
        self.stored_messages as usize
    }

    /// The work the core may do for one input under these capacities.
    #[must_use]
    pub const fn turn_work(&self) -> mqttiumd_contract::capacity::WorkUnits {
        mqttiumd_core::owner::turn_work(self.sessions, self.subscriptions)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::Limits;
    use crate::settings::Applied;

    /// The tables of the core, of the coordinator and of the store follow the
    /// capacities of the run.
    #[test]
    fn every_table_follows_the_capacities_of_the_run() {
        let small = Capacities {
            sessions: 3,
            subscriptions: 5,
            subscriptions_per_client: 2,
            stored_messages: 16,
            retained_messages: 7,
            wills: 2,
            receivers: 4,
        };
        let limits = Limits::BOUNDED.with_settings(Applied {
            capacities: small,
            ..Applied::DEFAULT
        });
        assert_eq!(limits.outgoing_bindings, 16);
        assert_eq!(limits.turn_work, mqttiumd_core::owner::turn_work(3, 5));
        let store = crate::writer::run_limits(1 << 20, &small);
        assert_eq!(
            (store.max_sessions, store.exchange_slots.get()),
            (3, 3 * crate::receiving::MAXIMUM as u64)
        );
        assert_eq!(
            (store.max_subscriptions, store.max_subscriptions_per_session),
            (5, 2)
        );
        assert_eq!(
            (
                store.references.get(),
                store.max_retained_topics,
                store.max_wills
            ),
            (16, 7, 2)
        );
        assert_eq!(
            (store.max_targets_per_admission, store.max_route_targets),
            (4, 4)
        );
    }
}
