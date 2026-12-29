//! What a run holds at most: one value for each capacity, read by the store
//! and the core.
use mqttiumd_contract::capacity::ExchangeSlots;
use mqttiumd_store_api::{Budget, InventoryRows, Limits, ReceiptLimit, Shares};

/// Mosquitto's default `max_inflight_messages`, and what the usual libraries of
/// MQTT 3.1.1, which announces no maximum, have under way by default.
pub const DEFAULT_INFLIGHT: u16 = mqttiumd_wire::DEFAULT_RECEIVE_MAXIMUM;
/// The longest window of a connection, both ways (a v5 client's Receive Maximum
/// above it is reduced to it).
pub const MAX_WINDOW: u16 = mqttiumd_core::owner::MAX_OUTGOING_WINDOW;
/// The most reads of stored work, and commands, under way at once on a core
/// (`Limits::in_flight`).
pub(crate) const MOST_READS: usize = 512;
/// The most receipts of a store.
pub(crate) const MAX_RECEIPTS: u64 = 65_536;

/// The capacities of a run. A table that serves two of them is sized from
/// these alone: nothing else in the broker states one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Capacities {
    /// Sessions, connected or stored.
    pub sessions: u32,
    /// Exchanges at QoS 1 and 2 that a client has begun and not ended: the
    /// window of its connection, which the CONNACK announces, and at QoS 2
    /// what its session keeps.
    pub exchanges: u16,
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
    /// Receivers of one message: a client is one for its own subscriptions, and
    /// one for each group that chose it.
    pub receivers: u32,
}

impl Capacities {
    /// The most sessions a configuration may ask for: those of the format of
    /// a store, as for the subscriptions, the stored messages and the Wills.
    pub const MOST_SESSIONS: u32 = InventoryRows::FORMAT.sessions as u32;
    /// The most subscriptions.
    pub const MOST_SUBSCRIPTIONS: u32 = InventoryRows::FORMAT.routes as u32;
    /// The most stored messages.
    pub const MOST_STORED_MESSAGES: u32 = InventoryRows::FORMAT.obligations as u32;
    /// The most Wills.
    pub const MOST_WILLS: u32 = InventoryRows::FORMAT.wills as u32;
    /// The most retained messages.
    pub const MOST_RETAINED_MESSAGES: u32 = 1_000_000;
    /// The most receivers of a message: those one command names.
    pub const MOST_RECEIVERS: u32 = mqttiumd_contract::wide::FORMAT_MAX_TARGETS as u32;

    pub const DEFAULT: Self = Self {
        sessions: 4_096,
        exchanges: DEFAULT_INFLIGHT,
        subscriptions: SUBSCRIPTIONS_PER_SESSION * 4_096,
        subscriptions_per_client: mqttiumd_contract::pubsub::MAX_SUBSCRIPTIONS as u32,
        // Room for as many retained messages, for the Wills, and for 57,500
        // messages still to deliver.
        stored_messages: 180_000,
        retained_messages: 100_000,
        wills: 4_096,
        receivers: SUBSCRIPTIONS_PER_SESSION * 4_096,
    };

    /// The most sessions.
    #[inline]
    #[must_use]
    pub const fn sessions(&self) -> usize {
        self.sessions as usize
    }

    /// As many of `connections` as there may be sessions, and a warning when
    /// they were more.
    #[must_use]
    pub fn connections(&self, connections: usize) -> (usize, Option<String>) {
        let sessions = self.sessions();
        if connections <= sessions {
            return (connections, None);
        }
        let warning = format!(
            "each connection needs a session, and the broker holds {sessions} at most (global_max_clients): at most {sessions} connections of the {connections} configured (max_connections or global_max_connections) are served"
        );
        (sessions, Some(warning))
    }

    /// The exchange slots of an owner: every session's window of exchanges,
    /// which only its client ends (record 0061), whatever the connections.
    #[must_use]
    pub const fn exchange_slots(&self) -> u32 {
        self.sessions * self.exchanges as u32
    }

    /// The exchange slots of the store: those of the owner, and one for each
    /// message the store may hold, which it takes from its claim until its
    /// client has acknowledged it. So neither the messages that clients leave
    /// unacknowledged nor the exchanges they leave open take the slots of the
    /// others.
    #[must_use]
    pub const fn stored_exchange_slots(&self) -> u64 {
        self.exchange_slots() as u64 + self.stored_messages as u64
    }

    /// The rows of the owner's delivery table: every message the store admits,
    /// since a recovery reads every stored delivery, those of absent
    /// sessions included.
    #[inline]
    #[must_use]
    pub const fn delivery_rows(&self) -> usize {
        self.stored_messages as usize
    }

    /// The rows of the table itself: `delivery_rows`, and those of a page for
    /// each read under way. A read takes the rows of a page before it is known
    /// that the table holds them already, as it holds them all after a
    /// recovery.
    #[must_use]
    pub const fn delivery_table(&self) -> u32 {
        self.stored_messages + MOST_READS as u32 * mqttiumd_contract::pubsub::WORK_PAGE_LIMIT
    }

    /// The work the core may do for one input under these capacities.
    #[must_use]
    pub const fn turn_work(&self) -> mqttiumd_contract::capacity::WorkUnits {
        mqttiumd_core::owner::turn_work(self.sessions, self.subscriptions, self.receivers)
    }
}

/// The limits of a run of these `capacities`, whose stored messages may take
/// `stored_bytes`.
#[must_use]
pub const fn run_limits(stored_bytes: u64, capacities: &Capacities) -> Limits {
    Limits {
        budget: Budget::of(stored_bytes),
        references: Shares::of(capacities.stored_messages as u64),
        exchange_slots: ExchangeSlots::new(capacities.stored_exchange_slots()),
        receipt_slots: ReceiptLimit::of(MAX_RECEIPTS),
        max_targets_per_admission: capacities.receivers as usize,
        max_topic_bytes: mqttiumd_contract::topic::MAX_TOPIC_BYTES,
        max_payload_bytes: mqttiumd_wire::MAX_PAYLOAD,
        max_sessions: capacities.sessions(),
        max_subscriptions: capacities.subscriptions as usize,
        max_subscriptions_per_session: capacities.subscriptions_per_client as usize,
        // One more subscriber of a filter than a message has receivers
        // would have every message for that filter refused.
        max_route_targets: capacities.receivers as usize,
        max_retained_topics: capacities.retained_messages as usize,
        max_wills: capacities.wills as usize,
    }
}

/// What each session adds to a capacity the configuration leaves out: so many
/// clients are served with `global_max_clients` alone, a Will each, which is
/// less than an eighth of their messages.
const SUBSCRIPTIONS_PER_SESSION: u32 = 5;
const MESSAGES_PER_SESSION: u32 = 10;
const _: () = assert!(
    Capacities::MOST_SESSIONS * SUBSCRIPTIONS_PER_SESSION <= Capacities::MOST_SUBSCRIPTIONS
        && Capacities::MOST_SESSIONS * MESSAGES_PER_SESSION <= Capacities::MOST_STORED_MESSAGES
        && Capacities::MOST_SESSIONS <= Capacities::MOST_WILLS
        && MESSAGES_PER_SESSION >= 8
);

/// The capacities a configuration writes. One it leaves out has its default,
/// more where the sessions ask for more, or less where another leaves it less
/// room.
#[derive(Clone, Copy, Debug, Default)]
pub struct Written {
    /// `global_max_clients`.
    pub sessions: Option<u32>,
    /// `max_inflight_messages`, 0 for no limit.
    pub exchanges: Option<u16>,
    /// `mqttiumd_max_subscriptions`.
    pub subscriptions: Option<u32>,
    /// `mqttiumd_max_subscriptions_per_client`.
    pub subscriptions_per_client: Option<u32>,
    /// `mqttiumd_max_stored_messages`.
    pub stored_messages: Option<u32>,
    /// `mqttiumd_max_retained_messages`.
    pub retained_messages: Option<u32>,
    /// `mqttiumd_max_wills`.
    pub wills: Option<u32>,
    /// `mqttiumd_max_receivers`.
    pub receivers: Option<u32>,
    /// No directive: the stored messages that the memory has room for, where
    /// nothing else bounds what they take of it. The run has no more, and a
    /// value written that asks for more is lowered.
    pub in_memory: Option<u32>,
}

/// Two configurations are equal when their runs are: a default written is no
/// change.
impl PartialEq for Written {
    fn eq(&self, other: &Self) -> bool {
        self.capacities() == other.capacities()
    }
}
impl Eq for Written {}

/// The Wills that `stored` messages leave room for: an eighth of them is
/// theirs, and the other messages have the rest.
const fn of_wills(stored: u32) -> u32 {
    stored / 8
}

impl Written {
    /// The capacities of the run.
    #[must_use]
    pub fn capacities(&self) -> Capacities {
        let default = Capacities::DEFAULT;
        let sessions = self.sessions.unwrap_or(default.sessions);
        let subscriptions = self.subscriptions.unwrap_or_else(|| {
            default
                .subscriptions
                .max(SUBSCRIPTIONS_PER_SESSION * sessions)
        });
        let asked = self.asked_messages(sessions);
        let stored = asked.min(self.in_memory.unwrap_or(asked));
        let wills = of_wills(stored);
        let or = |written: Option<u32>, default: u32, room: u32| match written {
            // Above its room without that, it is refused (`refusals`).
            Some(written) if stored == asked => written,
            asked => asked.unwrap_or(default).min(room),
        };
        let most = MAX_WINDOW;
        Capacities {
            sessions,
            exchanges: match self.exchanges.unwrap_or(default.exchanges) {
                0 => most,
                written => written.min(most),
            },
            subscriptions,
            subscriptions_per_client: or(
                self.subscriptions_per_client,
                default.subscriptions_per_client,
                subscriptions,
            ),
            stored_messages: stored,
            retained_messages: or(
                self.retained_messages,
                default.retained_messages,
                stored - wills,
            ),
            wills: or(self.wills, default.wills.max(sessions), wills),
            // Left out, no message has too many for its command to name: each
            // copy is for a subscription that no other one is for.
            receivers: self
                .receivers
                .unwrap_or(subscriptions.min(Capacities::MOST_RECEIVERS)),
        }
    }

    fn asked_messages(&self, sessions: u32) -> u32 {
        self.stored_messages.unwrap_or_else(|| {
            let default = Capacities::DEFAULT.stored_messages;
            default.max(MESSAGES_PER_SESSION * sessions)
        })
    }

    /// The stored messages that the configuration asks for, when the memory
    /// has room for fewer.
    #[must_use]
    pub fn lowered(&self) -> Option<u32> {
        let run = self.capacities();
        let asked = self.asked_messages(run.sessions);
        (run.stored_messages < asked).then_some(asked)
    }

    /// What the start says of them: each under its directive, whether it is
    /// written, or what each client adds to it.
    #[must_use]
    pub fn line(&self) -> String {
        let run = self.capacities();
        let lowered = self.lowered();
        let of = |directive: &str, written: Option<u32>, value: u32, each: u32| {
            let why = match written {
                _ if directive == "mqttiumd_max_stored_messages" && lowered.is_some() => {
                    " (what the memory has room for)".to_owned()
                }
                Some(_) => " (written)".to_owned(),
                None if each != 0 && value == each * run.sessions => {
                    format!(" ({each} per client)")
                }
                None => String::new(),
            };
            format!("{directive} {value}{why}")
        };
        [
            of("global_max_clients", self.sessions, run.sessions, 0),
            of(
                "max_inflight_messages",
                self.exchanges.map(u32::from),
                run.exchanges.into(),
                0,
            ),
            of(
                "mqttiumd_max_subscriptions",
                self.subscriptions,
                run.subscriptions,
                SUBSCRIPTIONS_PER_SESSION,
            ),
            of(
                "mqttiumd_max_subscriptions_per_client",
                self.subscriptions_per_client,
                run.subscriptions_per_client,
                0,
            ),
            of(
                "mqttiumd_max_stored_messages",
                self.stored_messages,
                run.stored_messages,
                MESSAGES_PER_SESSION,
            ),
            of(
                "mqttiumd_max_retained_messages",
                self.retained_messages,
                run.retained_messages,
                0,
            ),
            of("mqttiumd_max_wills", self.wills, run.wills, 1),
            of(
                "mqttiumd_max_receivers",
                self.receivers,
                run.receivers,
                SUBSCRIPTIONS_PER_SESSION,
            ),
        ]
        .join(", ")
    }

    /// The refusals of the values written that others never let be reached,
    /// both named.
    #[must_use]
    pub fn refusals(&self) -> Vec<String> {
        let run = self.capacities();
        let wills = of_wills(run.stored_messages);
        let mut refusals = Vec::new();
        let mut within = |directive: &str, value: u32, room: u32, of: &str| {
            if value > room {
                refusals.push(format!(
                    "{directive} {value} is above {room}, {of}: lower it or raise the other"
                ));
            }
        };
        within(
            "mqttiumd_max_subscriptions_per_client",
            run.subscriptions_per_client,
            run.subscriptions,
            "the subscriptions of all the clients (mqttiumd_max_subscriptions)",
        );
        within(
            "mqttiumd_max_wills",
            run.wills,
            wills,
            &format!(
                "the eighth of mqttiumd_max_stored_messages {} that is for the Wills",
                run.stored_messages
            ),
        );
        within(
            "mqttiumd_max_retained_messages",
            run.retained_messages,
            run.stored_messages - wills,
            &format!(
                "what the Wills leave of mqttiumd_max_stored_messages {}",
                run.stored_messages
            ),
        );
        refusals
    }
}

/// The directive that sizes `limit`, a limit of a store as its refusal names it
/// (`OverLimit`, `stored_messages_refused`), or a bound of an owner (`OwnerRefusal`); none for those no
/// directive sizes, as the receipts.
#[must_use]
pub fn directive(limit: &str) -> Option<&'static str> {
    Some(match limit {
        "max_sessions" => "global_max_clients",
        // Every session has its window of exchanges. A store holds more of
        // them than its sessions may have only once the window was lowered.
        "exchange_slots" => "max_inflight_messages",
        "max_exchanges" => "global_max_clients or max_inflight_messages",
        "max_subscriptions" | "max_routes" => "mqttiumd_max_subscriptions",
        "max_subscriptions_per_session" => "mqttiumd_max_subscriptions_per_client",
        "max_route_targets" => "mqttiumd_max_receivers",
        "max_retained_topics" => "mqttiumd_max_retained_messages",
        "max_wills" => "mqttiumd_max_wills",
        "references" | "max_deliveries" => "mqttiumd_max_stored_messages",
        "stored_bytes" | "message_bytes" | "retained_bytes" | "will_bytes" => {
            "mqttiumd_stored_messages_limit"
        }
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::settings::Applied;

    /// The tables of the core, of the coordinator and of the store follow the
    /// capacities of the run.
    #[test]
    fn every_table_follows_the_capacities_of_the_run() {
        let small = Capacities {
            sessions: 3,
            exchanges: 6,
            subscriptions: 5,
            subscriptions_per_client: 2,
            stored_messages: 16,
            retained_messages: 7,
            wills: 2,
            receivers: 4,
        };
        let limits = crate::runtime::Limits::BOUNDED.with_settings(Applied {
            capacities: small,
            ..Applied::DEFAULT
        });
        assert_eq!(limits.outgoing_bindings, 16);
        assert_eq!(limits.turn_work, mqttiumd_core::owner::turn_work(3, 5, 4));
        let store = run_limits(1 << 20, &small);
        assert_eq!(
            (store.max_sessions, store.exchange_slots.get()),
            (3, 3 * 6 + 16)
        );
        assert_eq!(
            (store.max_subscriptions, store.max_subscriptions_per_session),
            (5, 2)
        );
        assert_eq!(
            (
                store.references.whole,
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

    /// A value left out gives way to a written one that bounds it; two
    /// written ones that contradict each other are refused, both named.
    #[test]
    fn a_written_capacity_bounds_the_others() {
        assert_eq!(Written::default().capacities(), Capacities::DEFAULT);
        let small = Written {
            subscriptions: Some(5),
            stored_messages: Some(16),
            ..Written::default()
        };
        assert_eq!(small.refusals(), Vec::<String>::new());
        let run = small.capacities();
        assert_eq!(
            (
                run.subscriptions_per_client,
                run.wills,
                run.retained_messages
            ),
            (5, 2, 14)
        );
        for (written, directives) in [
            (
                Written {
                    subscriptions_per_client: Some(6),
                    ..small
                },
                [
                    "mqttiumd_max_subscriptions_per_client",
                    "mqttiumd_max_subscriptions",
                ],
            ),
            (
                Written {
                    wills: Some(3),
                    ..small
                },
                ["mqttiumd_max_wills", "mqttiumd_max_stored_messages"],
            ),
            (
                Written {
                    retained_messages: Some(15),
                    ..small
                },
                [
                    "mqttiumd_max_retained_messages",
                    "mqttiumd_max_stored_messages",
                ],
            ),
        ] {
            let refusals = written.refusals();
            assert_eq!(refusals.len(), 1, "{refusals:?}");
            for directive in directives {
                assert!(refusals[0].contains(directive), "{refusals:?}");
            }
        }
        // The clients alone bring what they need, and a written value wins.
        let many = Written {
            sessions: Some(100_000),
            ..Written::default()
        };
        let run = many.capacities();
        assert_eq!(
            (
                run.subscriptions,
                run.stored_messages,
                run.wills,
                run.receivers
            ),
            (500_000, 1_000_000, 100_000, 500_000)
        );
        assert_eq!(
            many.line(),
            "global_max_clients 100000 (written), \
             max_inflight_messages 20, \
             mqttiumd_max_subscriptions 500000 (5 per client), \
             mqttiumd_max_subscriptions_per_client 16384, \
             mqttiumd_max_stored_messages 1000000 (10 per client), \
             mqttiumd_max_retained_messages 100000, \
             mqttiumd_max_wills 100000 (1 per client), \
             mqttiumd_max_receivers 500000 (5 per client)"
        );
        let few = Written {
            stored_messages: Some(800),
            ..many
        };
        let run = few.capacities();
        assert_eq!((run.stored_messages, run.wills), (800, 100));
        // The memory has room for fewer: what is written gives way too.
        let little = Written {
            in_memory: Some(8_000),
            wills: Some(100_000),
            retained_messages: Some(100_000),
            ..many
        };
        let run = little.capacities();
        assert_eq!(
            (run.stored_messages, run.wills, run.retained_messages),
            (8_000, 1_000, 7_000)
        );
        assert_eq!(little.lowered(), Some(1_000_000));
        let line = little.line();
        assert!(
            line.contains("mqttiumd_max_stored_messages 8000 (what the memory has room for), "),
            "{line}"
        );
        let enough = Written {
            in_memory: Some(1_000_000),
            ..many
        };
        assert_eq!(
            (enough.capacities(), enough.lowered()),
            (many.capacities(), None)
        );
        // Few clients keep the defaults.
        let one = Written {
            sessions: Some(1),
            ..Written::default()
        };
        assert_eq!(
            one.capacities(),
            Capacities {
                sessions: 1,
                ..Capacities::DEFAULT
            }
        );
        assert!(Written::default().line().starts_with(
            "global_max_clients 4096, max_inflight_messages 20, \
             mqttiumd_max_subscriptions 20480 (5 per client), "
        ));
        // The largest number of stored messages has room for the most Wills.
        let largest = Written {
            stored_messages: Some(Capacities::MOST_STORED_MESSAGES),
            wills: Some(Capacities::MOST_WILLS),
            ..Written::default()
        };
        assert_eq!(largest.refusals(), Vec::<String>::new());
    }
}
