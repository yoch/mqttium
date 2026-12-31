//! What the coordinator holds at most: its lanes, its boxes and its counts, all from
//! the limits of the configuration.
use super::*;

#[cfg(test)]
thread_local! {
    /// The reply room a test makes the runtime announce to the core
    /// (`Owner::set_reply_room`) whatever it holds: an undercharge on
    /// purpose, which the reservation check must catch.
    pub(super) static FORCE_REPLY_ROOM: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
    /// The places a test takes off the business share of the writer's
    /// reply storage: the runtime then reserves as for a storage of
    /// `WRITER_INPUTS` less these places, an overcharge everywhere the
    /// share is counted (`reply_room`, `writer_reply_room`, the
    /// `Reserved::Reply` quota).
    pub(super) static REPLY_STORAGE_TAKEN: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The connection cap of the unit tests and of the frozen bounded profile.
#[cfg(test)]
pub(super) const CONNECTIONS: usize = Limits::BOUNDED.connections;

pub(super) const IN_FLIGHT: usize = 16;

pub(super) const TIMERS: usize = 512;

/// Due expiries `expire_sessions` queues per turn: as many as the
/// lifecycle has places (ADR 0069). What is taken from the queue is the
/// lifecycle choice's (`lifecycle_plan`).
pub(super) const SESSION_EXPIRY_PER_TURN: usize =
    mqttiumd_core::owner::MAX_CONCURRENT_SESSION_OPENS;

/// The sizes of the lifecycle for its choice (ADR 0069).
pub(super) const LIFECYCLE_LIMITS: lifecycle_queue::Limits = lifecycle_queue::Limits {
    places: mqttiumd_core::owner::MAX_CONCURRENT_SESSION_OPENS,
    open_reserve: mqttiumd_core::owner::LIFECYCLE_OPEN_RESERVE,
};

// One FIFO with reserved capacity for accepted writer requests and due deadlines.
pub(super) const WRITER_INPUTS: usize = crate::writer::QUEUE;

/// The reads of stored work admitted at once: one
/// page permit each (`permits::Pool::Page`), inside the writer's reply
/// storage, its complement left to the other answers.
pub(super) const fn page_quota(in_flight: usize) -> usize {
    if in_flight < WRITER_INPUTS - 1 {
        in_flight
    } else {
        WRITER_INPUTS - 1
    }
}

/// The retained messages at QoS 0 with the writer at once: as many as one
/// commit takes, since the command of another client is executed behind them,
/// and half of the writer's commands at most, the rest is for the others
/// (`Owner::set_retained_in_flight`).
pub(super) fn retained_in_flight(in_flight: usize) -> usize {
    crate::writer::GROUP.min(in_flight / 2)
}

/// The messages of the clients with the writer at once: as many as four
/// commits take, since every other command is executed behind them, and all
/// but an eighth of the writer's commands at most, the rest is for the others
/// (`Owner::set_messages_in_flight`).
pub(super) fn messages_in_flight(in_flight: usize) -> usize {
    (4 * crate::writer::GROUP).min(in_flight - in_flight / 8)
}

pub(super) const DEADLINE_INPUTS: usize = 4;

/// The core's continuations at a time (`Reserved::Continuation`): its
/// QoS 0 continuation and its release wake.
#[cfg(test)]
pub(super) const CONTINUATIONS: usize = 2;

/// The places of the writer's reply storage a test took
/// (`REPLY_STORAGE_TAKEN`); none in a build that is not a test.
#[cfg(test)]
pub(super) fn reply_storage_taken() -> usize {
    REPLY_STORAGE_TAKEN.with(std::cell::Cell::get)
}

#[cfg(not(test))]
#[inline]
pub(super) const fn reply_storage_taken() -> usize {
    0
}

pub(super) const ORDINARY_INPUTS: usize = 92;

/// The session commands in flight on the reserved control lane: one for each
/// place of the core (record 0069).
pub(super) const LIFECYCLE_IN_FLIGHT: usize = mqttiumd_core::owner::MAX_CONCURRENT_SESSION_OPENS;

/// The effects one lifecycle step may leave in the owner's box (its
/// transition's bound): the room of the box in lifecycle operations.
pub(super) const LIFECYCLE_STEP_EFFECTS: usize = 3;

/// Reserved recovery capacity on the control lane for lifecycle
/// `ResolveAndFence` probes, matching the core's `PROMPT_OPEN_RESOLUTIONS`
/// ceiling: unanswered `Persist` attempts can never starve reconciliation, and
/// at most `LIFECYCLE_RESOLVE_IN_FLIGHT` unanswered lifecycle probes exist at
/// the writer even if a late `Persist` reply settles a flight first (ADR 0071).
pub(super) const LIFECYCLE_RESOLVE_IN_FLIGHT: usize = mqttiumd_core::owner::PROMPT_OPEN_RESOLUTIONS;

// A resolution the core admitted with a free resolution permit (`Owner::
// set_resolution_room`) also finds the writer's recovery credit free: each
// probe at the writer holds a permit until its answer is disposed of.
const _: () = assert!(crate::writer::permits::Pool::Resolve.total() <= LIFECYCLE_RESOLVE_IN_FLIGHT);

/// The observed acknowledgements selected in a row while an ordinary
/// input waits to be selected too (`Runtime::pop_ordinary_input`): the
/// acknowledgements release credits first, and the ordinary inputs, which
/// may hold the result that releases a refused acknowledgement, are served
/// within a bounded number of selections whatever the acknowledgement
/// pressure.
pub(super) const ACK_SHARE: u8 = 8;

/// Closing and terminal facts applied by one pass over the inputs. With
/// the ordinary inputs of the same pass they stay under the effect box.
pub(super) const PASS_FACTS: usize = 16;

#[cfg(test)]
pub(super) const TERMINAL_INPUTS: usize = Limits::BOUNDED.terminal_inputs;

#[cfg(test)]
pub(super) const CLOSING_INPUTS: usize = Limits::BOUNDED.closing_inputs;

/// What the operator may size. Every queue that grows with the number of
/// connections is derived here, once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    /// Transports open at once, the retiring ones included.
    pub connections: usize,
    /// Whether the configuration gives that number. Where it does not, the
    /// start lowers it to what the memory holds (`ConnectionLimit`).
    pub(crate) written: bool,
    /// What bounds that number, as the `ready` event says it: the start
    /// writes it (`ConnectionLimit::bound`).
    pub(crate) connections_bound: &'static str,
    pub(super) closing_inputs: usize,
    /// Per transport: the queued frames, one active and eight terminal
    /// receipts.
    pub(crate) frames: usize,
    /// A close can retire every accepted frame while an outbox-sized set of
    /// synchronously refused volatile effects also awaits its exact owner
    /// fact, and each connection says how far its output has got.
    pub(crate) terminal_inputs: usize,
    /// Packets and facts waiting for the core, the writer's and the
    /// deadlines' reserved shares excluded.
    pub(super) ordinary_inputs: usize,
    /// Effects the core may hold between two dispatches.
    pub(super) effect_box: usize,
    /// Packet identifiers held by the delivery table.
    pub(crate) outgoing_bindings: usize,
    pub(crate) timers: usize,
    /// Concurrent business commands/work reads allowed in flight to the writer.
    pub(crate) in_flight: usize,
    /// Closing and terminal facts applied by one pass over the inputs.
    pub(super) pass_facts: usize,
    /// Maximum step transitions applied by one pass over the inputs.
    pub(crate) drain_steps: usize,
    /// The work the core may do for one input (`Capacities::turn_work`).
    pub(crate) turn_work: WorkUnits,
    /// The operator settings applied on the data path (`settings.rs`).
    pub(crate) settings: crate::settings::Applied,
}

impl Limits {
    /// The most a configuration may ask for. Each connection needs a session:
    /// a run serves no more of them than it may hold sessions
    /// (`Self::within_sessions`).
    pub const MAX_CONNECTIONS: usize = Capacities::MOST_SESSIONS as usize;
    /// The profile every reception before record 0044 ran with.
    pub(super) const BOUNDED_CONNECTIONS: usize = 16;
    pub const BOUNDED: Self = Self::new(Self::BOUNDED_CONNECTIONS);
    pub const DEFAULT: Self = Self::new(Capacities::DEFAULT.sessions());

    /// These limits with no more connections than sessions, and a warning
    /// when there were more; with as many where the configuration gives no
    /// number.
    #[must_use]
    pub fn within_sessions(self, capacities: &Capacities) -> (Self, Option<String>) {
        if !self.written {
            return (Self::unset(capacities).with_settings(self.settings), None);
        }
        match capacities.connections(self.connections) {
            (_, None) => (self, None),
            (sessions, warning) => (Self::new(sessions).with_settings(self.settings), warning),
        }
    }

    /// The limits of a configuration that allows `connections` at most, or that
    /// says nothing of them.
    #[must_use]
    pub fn of(connections: Option<usize>, capacities: &Capacities) -> Self {
        connections.map_or_else(|| Self::unset(capacities), Self::new)
    }

    /// The limits of a configuration that sets no `max_connections`: as many
    /// connections as sessions, if the start has the memory for them.
    #[must_use]
    pub fn unset(capacities: &Capacities) -> Self {
        // The instrumented build keeps the bounded profile its receptions
        // state.
        let most = if cfg!(feature = "test-hooks") {
            Self::BOUNDED.connections
        } else {
            capacities.sessions()
        };
        let mut limits = Self::new(most.min(capacities.sessions()));
        limits.written = false;
        limits
    }

    /// What the run holds at most.
    #[inline]
    pub(crate) const fn capacities(&self) -> &Capacities {
        &self.settings.capacities
    }

    /// The places of the ordinary lane that business packets leave free:
    /// an eighth of it. Acknowledgements, PINGREQ and DISCONNECT are read
    /// down to the last two places.
    pub(super) const fn control_reserve(&self) -> usize {
        self.ordinary_inputs / 8
    }

    /// `connections` is between 1 and [`Limits::MAX_CONNECTIONS`]; the
    /// command line checks it.
    /// A value outside that range is brought to its nearest bound: no
    /// limit builds a runtime without room for one connection.
    #[must_use]
    pub const fn new(connections: usize) -> Self {
        let connections = if connections == 0 {
            1
        } else if connections > Self::MAX_CONNECTIONS {
            Self::MAX_CONNECTIONS
        } else {
            connections
        };
        let frames = connections * (net::OUTPUT_SLOTS + 9);
        let scale = Self::scale(connections);
        let effect_box = if 128 * scale > 4_096 {
            4_096
        } else {
            128 * scale
        };
        let in_flight = if IN_FLIGHT * scale > MOST_READS {
            MOST_READS
        } else {
            IN_FLIGHT * scale
        };
        let pass_facts = if PASS_FACTS * scale > 4_096 {
            4_096
        } else {
            PASS_FACTS * scale
        };
        let drain_steps = if 512 * scale > 32_768 {
            32_768
        } else {
            512 * scale
        };
        Self {
            connections,
            written: true,
            connections_bound: "written",
            closing_inputs: 2 * connections,
            frames,
            terminal_inputs: frames + effect_box + connections,
            ordinary_inputs: Self::lane(connections, &crate::settings::Applied::DEFAULT),
            effect_box,
            outgoing_bindings: Capacities::DEFAULT.delivery_rows(),
            timers: TIMERS * scale,
            in_flight,
            pass_facts,
            drain_steps,
            turn_work: Capacities::DEFAULT.turn_work(),
            settings: crate::settings::Applied::DEFAULT,
        }
    }

    /// The first profile sized the lanes for sixteen connections; they grow
    /// with every further sixteen.
    pub(super) const fn scale(connections: usize) -> usize {
        connections.div_ceil(Self::BOUNDED_CONNECTIONS)
    }

    /// The places of the ordinary lane. Every connection may have its announced
    /// window of publications waiting for a credit at once; the lane holds
    /// them all beside its ordinary share, so its control reserve is never
    /// what keeps a window-respecting client waiting.
    pub(super) const fn lane(connections: usize, settings: &crate::settings::Applied) -> usize {
        ORDINARY_INPUTS * Self::scale(connections) + connections * settings.window() as usize
    }

    /// These limits, applying the operator `settings`.
    #[must_use]
    pub const fn with_settings(mut self, settings: crate::settings::Applied) -> Self {
        self.ordinary_inputs = Self::lane(self.connections, &settings);
        self.outgoing_bindings = settings.capacities.delivery_rows();
        self.turn_work = settings.capacities.turn_work();
        self.settings = settings;
        self
    }

    /// These limits, for a store that holds `messages` at its start: when the
    /// run may have fewer, the owner still has the place to read them.
    #[must_use]
    pub fn holding(mut self, messages: u64) -> Self {
        let held = u32::try_from(messages).unwrap_or(u32::MAX);
        let capacity = &mut self.settings.capacities.stored_messages;
        *capacity = held.max(*capacity);
        self.outgoing_bindings = self.settings.capacities.delivery_rows();
        self
    }
}

pub(super) const BOUNDS: Bounds = Bounds {
    max_packet: net::MAX_PACKET_BYTES,
    max_client_id: crate::writer::MAX_CLIENT,
    max_topic: crate::writer::MAX_TOPIC,
    max_filters: mqttiumd_contract::pubsub::MAX_SUBSCRIPTIONS,
    max_payload: crate::writer::MAX_PAYLOAD,
    bridge: false,
};

// The announced Maximum Packet Size follows the payload limit.
const _: () = assert!(codec::ANNOUNCED_PACKET_BYTES as usize == BOUNDS.max_payload + 8);

impl Runtime<'_> {
    /// Replaces the limits (tests): the messages of the clients in flight
    /// follow the in-flight limit.
    #[cfg(test)]
    pub(super) fn set_limits(&mut self, limits: Limits) {
        self.limits = limits;
        self.owner
            .set_messages_in_flight(limits.in_flight - limits.in_flight / 8);
        self.set_in_flight_limit(limits.in_flight);
    }

    /// Sets the in-flight limit alone (tests): the pages' share of the reply
    /// room follows it (`writer_pending`).
    #[cfg(test)]
    pub(super) fn set_in_flight_limit(&mut self, in_flight: usize) {
        self.limits.in_flight = in_flight;
        self.business_reserve = self.limits.control_reserve();
        self.writer_pending = self.writer_pending_now();
    }
}
