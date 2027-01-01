//! A store being served: the store, what is said of it in the operation log,
//! and what it refused.

use super::*;

/// What a writer says in the operation log. One that can say nothing more
/// stops the run.
#[derive(Clone)]
pub(super) struct Teller {
    pub(super) events: Events,
    #[cfg(feature = "test-hooks")]
    pub(super) hooks: Hooks,
    pub(super) cancel: Arc<AtomicBool>,
}

impl Teller {
    pub(super) fn stop(&self) {
        self.cancel.store(true, Ordering::Relaxed);
    }

    pub(super) fn stopped(&self) -> bool {
        self.cancel.load(Ordering::Relaxed)
    }

    /// Writes a record of `kind`, its `fields` built only when it is written.
    #[inline]
    pub(super) fn tell(&self, kind: &str, fields: impl FnOnce() -> serde_json::Value) {
        if self.events.emit_with(kind, fields).is_err() {
            self.stop();
        }
    }
}

/// A store and those it answers to: a writer thread, or the coordinating
/// thread itself.
pub(super) struct Service {
    pub(super) store: StoreBackend,
    pub(super) teller: Teller,
    pub(super) refusals: Refusals,
    #[cfg(feature = "test-hooks")]
    pub(super) held: Held,
}

impl Service {
    #[cfg_attr(
        not(feature = "test-hooks"),
        expect(unused_variables, reason = "a build without test hooks reads none")
    )]
    pub(super) fn new(
        store: StoreBackend,
        events: Events,
        hooks: Hooks,
        cancel: Arc<AtomicBool>,
    ) -> Self {
        Self {
            store,
            teller: Teller {
                events,
                #[cfg(feature = "test-hooks")]
                hooks,
                cancel,
            },
            refusals: Refusals::default(),
            #[cfg(feature = "test-hooks")]
            held: Held::default(),
        }
    }

    /// Counts what the store refused in `applied`, and says why the answer is
    /// undecided if it is.
    #[inline]
    pub(super) fn record_outcome(
        &mut self,
        (operation, kind): (OperationId, CommandKind),
        adds: impl FnOnce() -> Option<Adds>,
        applied: &Applied,
        group: bool,
    ) {
        self.refusals
            .count(adds, applied, &self.store, &self.teller);
        if let Some(cause) = applied.unknown_cause() {
            let cause = UndecidedCause::Store(cause);
            self.teller.undecided(operation, kind, cause, group);
        }
    }

    /// Says what the store answered to one command of a group, and returns
    /// that answer.
    pub(super) fn record_answer(
        &mut self,
        recipe: &Recipe,
        applied: &Applied,
        group: bool,
    ) -> StoreReply {
        self.teller.applied(recipe, applied);
        self.teller.result(recipe, applied);
        let command = (recipe.operation(), CommandKind::of(recipe));
        self.record_outcome(command, || Adds::of(recipe), applied, group);
        applied.reply()
    }

    /// When the store owes something at a time of its own: its image, a look
    /// at a limit that refuses.
    pub(super) fn due(&self) -> Option<Instant> {
        let looks = self.refusals.due(&self.store);
        self.store.snapshot_due().into_iter().chain(looks).min()
    }

    /// Looks at `now` at the limits that refuse messages.
    pub(super) fn look(&mut self, now: Instant) {
        self.refusals.look(&self.store, &self.teller, now);
    }

    /// The image owed at `now` or `asked` for, and when the next is.
    pub(super) fn periodic_image(
        &mut self,
        asked: bool,
        now: Instant,
        image: impl FnOnce(&Arc<AtomicBool>) -> Progress,
    ) -> Option<Instant> {
        let Teller { events, cancel, .. } = &self.teller;
        self.store
            .periodic_image(events, cancel, asked, now, || image(cancel))
    }

    pub(super) fn last_image(&mut self, ending: &Progress) -> Result<(), Failure> {
        self.store.last_image(&self.teller.events, ending)
    }
}
