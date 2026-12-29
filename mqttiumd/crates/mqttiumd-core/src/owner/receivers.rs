//! The receivers of a stored message, as its command names them.
use super::routing::Selected;
use super::{IMPOSSIBLE, Owner, Stop};
use crate::contract::capacity::{AllocationFailed, CapacityNeed, Resource, WakeCondition};
use crate::contract::command::{DeliveryCause, Recipe, RecipeError, Target, WithIdentifiers};
use crate::contract::ids::{ConnectionGeneration, DeliveryId, PublicationId, SessionId};
use crate::contract::retained::RetainMask;
use crate::contract::subscription_id::ReceiverIds;
use crate::contract::wide::{MIN_WIDE_TARGETS, WideTarget, WideTargets};
use alloc::boxed::Box;
use alloc::vec::Vec;

/// The copies of `publication` for `selected`, one by one: at most
/// `MIN_WIDE_TARGETS - 1`, see [`packed`].
pub(super) fn listed<'a>(
    publication: PublicationId,
    selected: impl Iterator<Item = &'a Selected>,
) -> impl Iterator<Item = Target> {
    selected.zip(0..).map(move |(target, index)| Target {
        session: target.session,
        session_revision: target.revision,
        delivery: DeliveryId { publication, index },
        effective_qos: target.qos,
        cause: DeliveryCause::LiveExact,
    })
}

/// The RETAIN flags of the copies that [`listed`] names.
pub(super) fn flags<'a>(
    count: usize,
    mut selected: impl Iterator<Item = &'a Selected>,
) -> Result<RetainMask, Stop> {
    RetainMask::from_predicate(count, |_| selected.next().is_some_and(|target| target.rap))
        .map_err(|_| IMPOSSIBLE)
}

/// The same receivers in the packed form of the wide kinds, when they are too
/// many for the others. `retain` says that the message was published with
/// RETAIN, a flag its copies have when the subscription asks for it.
pub(super) fn packed<'a>(
    count: usize,
    selected: impl Iterator<Item = &'a Selected>,
    retain: bool,
) -> Result<Option<WideTargets>, Stop> {
    if count < MIN_WIDE_TARGETS {
        return Ok(None);
    }
    let targets = selected.map(|target| WideTarget {
        session: target.session,
        session_revision: target.revision,
        effective_qos: target.qos,
        retain: retain && target.rap,
    });
    match WideTargets::pack(targets) {
        Ok(targets) => Ok(Some(targets)),
        Err(RecipeError::AllocationFailed) => Err(Stop::from(AllocationFailed)),
        Err(_) => Err(IMPOSSIBLE),
    }
}

/// The identifiers of the copies for `selected`, by session, each under what
/// `name` makes of its place, if it makes anything: those of `ids` for the
/// subscriptions of a session, which may have others too, and for a group its
/// own.
pub(super) fn named<'a, N: Copy + Ord>(
    selected: impl Iterator<Item = &'a Selected> + Clone,
    ids: Option<&ReceiverIds<SessionId>>,
    name: impl Fn(usize) -> Option<N>,
) -> Result<Option<ReceiverIds<N>>, Stop> {
    let mut named = Vec::new();
    if let Some(ids) = ids {
        let own = selected.clone().enumerate();
        let mut own = own.filter(|(_, to)| to.group.is_none()).peekable();
        let place = |session: SessionId| {
            while own.next_if(|(_, to)| to.session < session).is_some() {}
            let (place, _) = own.next_if(|(_, to)| to.session == session)?;
            name(place)
        };
        ids.rename(place, &mut named);
    }
    let of_groups = selected.enumerate().filter_map(|(place, to)| {
        let id = to.group?.identifier()?;
        Some((name(place)?, id))
    });
    named.extend(of_groups);
    ReceiverIds::new(named).map_err(|_| IMPOSSIBLE)
}

/// [`named`] by the places of the copies, for [`with_identifiers`].
pub(super) fn by_place<'a>(
    selected: impl Iterator<Item = &'a Selected> + Clone,
    ids: Option<&ReceiverIds<SessionId>>,
) -> Result<Option<ReceiverIds<u32>>, Stop> {
    named(selected, ids, |place| u32::try_from(place).ok())
}

/// `recipe`, with the identifiers `ids` of its copies, if any of them has one.
pub(super) fn with_identifiers(recipe: Recipe, ids: Option<ReceiverIds<u32>>) -> Recipe {
    match ids {
        Some(identifiers) => Recipe::WithIdentifiers(WithIdentifiers {
            inner: Box::new(recipe),
            identifiers,
        }),
        None => recipe,
    }
}

/// Wide commands of messages in flight at most. Each is a long commit of its
/// own: behind one, what the others have sent meanwhile goes before the next
/// (`Owner::set_wide_place`).
const MAX_WIDE_COMMANDS: usize = 1;

pub(super) const WILLS_TURN: WidePlace = WidePlace::Only(WideSender::Wills);

/// Who sends messages to `MIN_WIDE_TARGETS` receivers or more.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum WideSender {
    Client(ConnectionGeneration),
    /// The Wills that are due, all together.
    Wills,
}

/// Whose message to that many receivers may go while none is in flight. Once it
/// went, the place is nobody's until it is given again.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub enum WidePlace {
    #[default]
    Anyone,
    /// The one that waited the longest.
    Only(WideSender),
    /// Others go before the next one.
    Nobody,
}

impl Owner {
    /// Whether a message to `MIN_WIDE_TARGETS` receivers or more, a Will or
    /// another, waits for the answer to one before it.
    #[must_use]
    pub fn wide_commands_full(&self) -> bool {
        self.wide_admissions + self.pubsub.retained.wide() >= MAX_WIDE_COMMANDS
    }

    /// How many of these messages have gone to the store: when it has changed
    /// and none is in flight, one was answered.
    #[must_use]
    pub fn wide_commands(&self) -> u64 {
        self.wide_commands
    }

    /// A message went to the store, `wide` when it has that many receivers.
    pub(super) fn message_went(&mut self, wide: bool) {
        if wide {
            self.wide_commands += 1;
            self.wide_place = WidePlace::Nobody;
        }
    }

    /// Says whose turn it is for the next wide command. The caller keeps the
    /// messages that wait for it: it alone knows what waits besides. The Wills
    /// wait in the store, and the owner knows them: it reads the first one at
    /// their turn, and ends this once that one went or did not.
    pub fn set_wide_place(&mut self, place: WidePlace) {
        if place == self.wide_place {
            return;
        }
        self.turn_of_a_will_ends();
        self.wide_place = if place == WILLS_TURN && !self.turn_of_a_will() {
            WidePlace::Nobody
        } else {
            place
        };
    }

    /// Whether a message of `sender` to that many receivers may go now.
    pub(super) fn has_wide_place(&self, sender: WideSender) -> bool {
        let its_turn = match self.wide_place {
            WidePlace::Anyone => true,
            WidePlace::Only(one) => one == sender,
            WidePlace::Nobody => false,
        };
        its_turn && !self.wide_commands_full()
    }

    /// Refuses a message of `connection` to `count` receivers that has to wait
    /// for the wide command in flight, or for its turn.
    pub(super) fn room_for_receivers(
        &self,
        connection: ConnectionGeneration,
        count: usize,
    ) -> Result<(), Stop> {
        if count < MIN_WIDE_TARGETS || self.has_wide_place(WideSender::Client(connection)) {
            return Ok(());
        }
        Err(Stop::Need(CapacityNeed {
            resource: Resource::References,
            amount: count as u64,
            wake: WakeCondition::WidePlaceFree,
        }))
    }
}
