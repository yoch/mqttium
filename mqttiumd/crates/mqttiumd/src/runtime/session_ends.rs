//! The sessions that end: at their expiry, and what they leave to do.
use super::*;

impl Runtime<'_> {
    pub(super) fn closure_input(
        session: SessionId,
        generation: ConnectionGeneration,
        opened_by: Option<OperationId>,
        intent: CloseIntent,
    ) -> Option<Input> {
        let connection = ConnectionKey {
            session,
            generation,
        };
        if let Some(publish) = intent.will {
            return Some(Input::EndSessionWill {
                connection,
                opened_by,
                expiry: intent.expiry,
                observed_at: intent.observed_at,
                publish,
            });
        }
        match intent.expiry {
            SessionExpiry::OnDisconnect => Some(Input::EndSession {
                connection,
                opened_by,
                reason: if intent.explicit {
                    SessionEndReason::Disconnect
                } else {
                    SessionEndReason::TransportLost
                },
            }),
            SessionExpiry::After(_) => Some(Input::DetachSession {
                connection,
                opened_by,
                expiry: intent.expiry,
                observed_at: intent.observed_at,
            }),
            SessionExpiry::Never if intent.explicit => Some(Input::DetachSession {
                connection,
                opened_by,
                expiry: intent.expiry,
                observed_at: intent.observed_at,
            }),
            SessionExpiry::Never => None,
        }
    }

    /// Whether a stop leaves `end`, of a session whose expiry in the store is
    /// `stored`, to the next start: a stop commits only what the next start
    /// could not find out by itself.
    ///
    /// The next start publishes the Will of every session that still has one,
    /// then erases every session of zero expiry, as after a crash, and keeps
    /// every session that never expires (record 0034 for the Will). It
    /// cannot find the instant a finite interval counts from, an expiry the
    /// DISCONNECT changed, nor a Will the DISCONNECT cancelled. No successor
    /// can meet the session meanwhile: a stop opens none (`close_sessions`).
    pub(super) fn left_to_the_next_start(&self, end: &Input, stored: SessionExpiry) -> bool {
        let expiry = match end {
            Input::EndSession { .. } => SessionExpiry::OnDisconnect,
            Input::DetachSession { expiry, .. }
            | Input::EndSessionWill {
                expiry,
                publish: true,
                ..
            } => *expiry,
            _ => return false,
        };
        self.stopping
            && expiry == stored
            && matches!(stored, SessionExpiry::OnDisconnect | SessionExpiry::Never)
    }

    /// The stop begins: of the ends that wait in the lifecycle queue, those
    /// `left_to_the_next_start` go. One already handed to the owner is
    /// committed. An expiry already due is too: where the next start does
    /// not recognise the clock, it goes on from the last instant committed,
    /// and the session would live again until its deadline comes once more.
    pub(super) fn leave_waiting_ends(&mut self) {
        let mut lifecycle = std::mem::take(&mut self.lifecycle);
        lifecycle.withdraw_closes(|waiting| {
            waiting
                .client
                .as_ref()
                .and_then(|client| self.sessions.get(client.as_slice()))
                .filter(|held| Some(held.id) == waiting.session)
                .is_some_and(|held| self.left_to_the_next_start(&waiting.input, held.expiry))
        });
        self.lifecycle = lifecycle;
    }

    /// Whether a successor of the closing generation's Client Identifier
    /// waits until its close input `input` is taken into the lifecycle
    /// order (`ClosingGeneration::intent_queued`): an end, with or without
    /// a Will, and every detach but one that keeps an expiry of Never
    /// (`stored`). A finite interval, changed or not, gives the session an
    /// absolute deadline only when its detach is applied: before that,
    /// neither the owner nor the store knows that the session may already
    /// have expired, and a successor would resume it. A detach from Never
    /// to Never changes nothing a successor would resume: the successor may
    /// join an open's batch meanwhile.
    pub(super) fn intent_gates_successor(input: &Input, stored: SessionExpiry) -> bool {
        match input {
            Input::EndSession { .. } | Input::EndSessionWill { .. } => true,
            Input::DetachSession { expiry, .. } => {
                !(*expiry == SessionExpiry::Never && stored == SessionExpiry::Never)
            }
            _ => true,
        }
    }

    /// One keyed wakeup per live detached session, at most
    /// `SESSION_EXPIRY_PER_TURN` due expiries queued per turn, earliest
    /// deadline first (`session_deadlines`).
    /// The periodic work scan and socket controls retain their own budgets.
    pub(super) fn expire_sessions(&mut self) -> Result<(), Failure> {
        self.session_scan_left = false;
        if !self.session_deadlines.timers().is_empty() {
            let now = self.session_now()?;
            let mut budget = SESSION_EXPIRY_PER_TURN;
            while self.session_deadlines.due(now).is_some() {
                if budget == 0 {
                    // The next pass queues it: nothing else would.
                    self.session_scan_left = true;
                    break;
                }
                if self.lifecycle.expiries_waiting() >= self.limits.capacities().sessions() {
                    return Err(Failure::plain("expiry_input_budget"));
                }
                let Some(timer) = self.session_deadlines.take_first() else {
                    continue;
                };
                let input = Input::ExpireSession {
                    guard: timer.guard,
                    detached: timer.detached,
                    now,
                };
                self.queue_expiry(input);
                budget -= 1;
            }
        }
        self.keep_anchor()?;
        // A deferred checkpoint is still asked for: its attempts, as many as
        // the store refuses, are not recorded one by one.
        let inventory = (
            self.session_deadlines.timers().len(),
            self.anchor.write != clock_anchor::Write::None,
        );
        if self.last_expiry_inventory != Some(inventory) {
            self.events
                .emit(
                    "expiry_inventory",
                    json!({
                        "details": {
                            "finite_timers": inventory.0,
                            "checkpoint_inflight": inventory.1,
                            "queued": self.lifecycle.expiries_waiting(),
                            "period_ms": 30000,
                        },
                    }),
                )
                .map_err(event_failure)?;
            self.last_expiry_inventory = Some(inventory);
        }
        Ok(())
    }

    /// Drops the expiry timer of `session`, if any, and its deadline.
    /// Its expiry waiting in the lifecycle queue, if any, goes with it:
    /// one left would be stale, and expiries of one session would
    /// accumulate.
    pub(super) fn forget_expiry(&mut self, session: SessionId) {
        self.session_deadlines.release(session);
        self.lifecycle.cancel_expiries(session);
    }

    /// The session `retired` of `client_id` has ended: what the caches and
    /// the queues hold of it goes, at the cost of what it holds.
    pub(super) fn retire_session(
        &mut self,
        retired: SessionId,
        client_id: &SharedBytes,
    ) -> Result<(), Failure> {
        self.forget_expiry(retired);
        self.session_cardinality_dirty = true;
        self.sessions.remove(client_id.as_slice(), retired);
        self.pending_work.remove(&retired);
        self.stored_reads.line.leave(retired);
        self.owner
            .set_page_reads_wait(self.stored_reads.line.waits_for_room());
        // A turn waits in the lane only while its flag is set.
        if self.queued_work_sessions.remove(&retired) {
            note_end_visited(self.inputs.total());
            self.inputs.retain(
                |input| !matches!(input, Input::WorkAvailable { session } if *session == retired),
            );
        }
        #[cfg(test)]
        assert!(
            !self.inputs.all().chain(self.deferred_inputs.iter()).any(
                |input| matches!(input, Input::WorkAvailable { session } if *session == retired)
            ),
            "a work turn outlived its session"
        );
        #[cfg(feature = "test-hooks")]
        self.held_for_hooks
            .work_cache
            .retain(|_, item| item.target != retired);
        // Accepted reads retain their bounded effect correlation until their
        // reply arrives. SessionId is never reused, so that reply can then be
        // disposed without resurrecting work or retaining a tombstone.
        Ok(())
    }
}
