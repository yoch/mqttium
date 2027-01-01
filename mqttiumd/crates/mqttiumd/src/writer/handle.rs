//! The store as the coordinator calls it, whether a thread serves it or not.

use super::*;

/// Abstracts the exclusive store worker between the threaded writer (SQLite
/// durable, `.mlog` log-first, and test-hook runs) and the zero-hop in-thread
/// `DirectWriter` used for `--storage-mode volatile`.
pub(crate) enum StoreHandle<'a> {
    Threaded(&'a mut Writer),
    Direct(&'a mut DirectWriter),
}

#[expect(
    clippy::result_large_err,
    reason = "the refused request is handed back by value"
)]
impl StoreHandle<'_> {
    #[cfg(test)]
    pub(crate) fn threaded_mut(&mut self) -> &mut Writer {
        match self {
            Self::Threaded(writer) => writer,
            Self::Direct(_) => panic!("expected threaded writer"),
        }
    }

    #[cfg(test)]
    pub(crate) fn direct_mut(&mut self) -> &mut DirectWriter {
        match self {
            Self::Direct(direct) => direct,
            Self::Threaded(_) => panic!("expected direct writer"),
        }
    }

    #[inline]
    pub(crate) fn is_direct(&self) -> bool {
        matches!(self, Self::Direct(_))
    }

    #[inline]
    pub(crate) fn skip_empty_message_expiry_sweep(&self) -> bool {
        match self {
            Self::Threaded(writer) => !writer.mirror.expiring.load(Ordering::Acquire),
            Self::Direct(direct) => !direct.service.store.has_expiring_publications(),
        }
    }

    /// The messages the store holds, as its writer left them.
    pub(crate) fn stored(&self) -> StoredMessages {
        match self {
            Self::Threaded(writer) => writer.mirror.messages(),
            Self::Direct(direct) => direct.stored(),
        }
    }

    pub(crate) fn try_send(&mut self, request: Request) -> Result<(), TrySendError<Request>> {
        match self {
            Self::Threaded(writer) => {
                let maybe_expiring = matches!(
                    &request,
                    Request::Effect(effect)
                        if matches!(
                            effect.effect(),
                            Effect::Persist { command }
                                if matches!(
                                    command.recipe.get().inner_publication(),
                                    Recipe::ExpiringPublication(_)
                                )
                        )
                );
                let res = writer.sender.try_send(request);
                if res.is_ok() && maybe_expiring {
                    writer.mirror.expiring.store(true, Ordering::Release);
                }
                res
            }
            Self::Direct(direct) => {
                direct.exec_request(request);
                Ok(())
            }
        }
    }

    /// Drains up to `max` ordinary store replies in a single lock acquisition
    /// on the threaded writer lane (or directly from the in-thread queue).
    pub(crate) fn drain_responses(
        &mut self,
        out: &mut Vec<Response>,
        max: usize,
    ) -> Result<(), TryRecvError> {
        if max == 0 {
            return Ok(());
        }
        match self {
            Self::Threaded(writer) => {
                let (_, disconnected) = writer.receiver.drain_into(out, max);
                if disconnected {
                    Err(TryRecvError::Disconnected)
                } else {
                    Ok(())
                }
            }
            Self::Direct(direct) => {
                let take = direct.responses.len().min(max);
                out.extend(direct.responses.drain(..take));
                Ok(())
            }
        }
    }

    pub(crate) fn lifecycle_resolve_pending(&self) -> usize {
        match self {
            Self::Threaded(writer) => writer.lifecycle_resolve_pending.load(Ordering::Acquire),
            Self::Direct(_) => 0,
        }
    }

    pub(crate) fn try_send_control(
        &mut self,
        request: ControlRequest,
    ) -> Result<(), TrySendError<ControlRequest>> {
        self.try_send_control_quiet(request)?;
        self.wake_control();
        Ok(())
    }

    /// As [`Self::try_send_control`], the writer not awakened: the caller
    /// calls [`Self::wake_control`] once it has sent all it had.
    pub(crate) fn try_send_control_quiet(
        &mut self,
        request: ControlRequest,
    ) -> Result<(), TrySendError<ControlRequest>> {
        match self {
            Self::Threaded(writer) => {
                let is_resolve = matches!(
                    &request,
                    ControlRequest::Lifecycle(e, _) if matches!(e.effect(), Effect::ResolveAndFence { .. })
                );
                if is_resolve {
                    writer
                        .lifecycle_resolve_pending
                        .fetch_add(1, Ordering::AcqRel);
                }
                let res = writer.control_sender.try_send_quiet(request);
                if res.is_err() && is_resolve {
                    writer
                        .lifecycle_resolve_pending
                        .fetch_sub(1, Ordering::AcqRel);
                }
                res
            }
            Self::Direct(direct) => {
                direct.exec_control(request);
                Ok(())
            }
        }
    }

    pub(crate) fn wake_control(&self) {
        if let Self::Threaded(writer) = self {
            writer.control_sender.wake();
        }
    }

    /// Whether a store answer may be waiting that no wake-up announces: the
    /// direct store answers into local queues, without a signal. A
    /// threaded writer is reported as pending: its lanes are drained under
    /// a budget, and only another pass sees what a budget left.
    pub(crate) fn results_pending(&self) -> bool {
        match self {
            Self::Threaded(_) => true,
            Self::Direct(direct) => {
                !direct.responses.is_empty() || !direct.control_responses.is_empty()
            }
        }
    }

    /// Whether a reply of the store is readable now in the writer's lanes
    /// (tests).
    #[cfg(test)]
    pub(crate) fn replies_queued(&self) -> bool {
        match self {
            Self::Threaded(writer) => {
                writer.receiver.has_items() || writer.control_receiver.has_items()
            }
            Self::Direct(direct) => {
                !direct.responses.is_empty() || !direct.control_responses.is_empty()
            }
        }
    }

    pub(crate) fn try_recv_control(&mut self) -> Result<ControlResponse, TryRecvError> {
        match self {
            Self::Threaded(writer) => writer.control_receiver.try_recv(),
            Self::Direct(direct) => direct.try_recv_control(),
        }
    }

    #[inline]
    pub(crate) fn apply_persist_direct(
        &mut self,
        command: mqttiumd_contract::command::Command,
        operation: OperationId,
        out_targets: &mut Vec<SessionId>,
    ) -> StoreReply {
        match self {
            Self::Threaded(_) => unreachable!("apply_persist_direct requires Direct writer"),
            Self::Direct(direct) => direct.apply_persist_inline(command, operation, out_targets),
        }
    }

    #[inline]
    pub(crate) fn on_timer(&mut self, now: Instant) {
        if let Self::Direct(direct) = self {
            direct.on_timer(now);
        }
    }

    /// SIGUSR1: the store writes an image of what it has not written yet, at
    /// the end of this pass or on the writer's own thread.
    pub(crate) fn save_now(&mut self) {
        match self {
            Self::Threaded(writer) => writer.save.raise(),
            Self::Direct(direct) => direct.save_asked = true,
        }
    }

    /// When the coordinator owes a direct store its snapshot or its look at
    /// the limits that refuse (`DirectWriter::timer_due`): a threaded writer
    /// owns its own.
    #[inline]
    pub(crate) fn timer_due(&self) -> Option<Instant> {
        match self {
            Self::Direct(direct) => direct.timer_due(),
            Self::Threaded(_) => None,
        }
    }

    /// When a direct store looks at the limits that refuse (tests).
    #[cfg(test)]
    pub(crate) fn refusals_due(&self) -> Option<Instant> {
        match self {
            Self::Direct(direct) => direct.service.refusals.due(&direct.service.store),
            Self::Threaded(_) => None,
        }
    }

    /// `StoreBackend::snapshot_state` of a direct store (tests).
    #[cfg(test)]
    pub(crate) fn snapshot_state(&self) -> Option<(Instant, Duration, bool)> {
        match self {
            Self::Direct(direct) => direct.service.store.snapshot_state(),
            Self::Threaded(_) => None,
        }
    }

    pub(crate) fn exec_recovery(
        &mut self,
        cursor: Option<RecoveryCursor>,
    ) -> Result<Option<Response>, Failure> {
        match self {
            Self::Threaded(writer) => {
                writer
                    .sender
                    .send(Request::Recovery(cursor))
                    .map_err(|_| Failure::plain("writer_closed"))?;
                Ok(None)
            }
            Self::Direct(direct) => {
                direct.exec_request(Request::Recovery(cursor));
                Ok(direct.responses.pop_front())
            }
        }
    }

    /// Asks the store for the per-session counts of the queue bound.
    pub(crate) fn exec_queued_counts(&mut self) -> Result<Option<Response>, Failure> {
        #[cfg(test)]
        QUEUED_COUNTS_REQUESTS.with(|n| n.set(n.get() + 1));
        match self {
            Self::Threaded(writer) => {
                writer
                    .sender
                    .send(Request::QueuedCounts)
                    .map_err(|_| Failure::plain("writer_closed"))?;
                Ok(None)
            }
            Self::Direct(direct) => {
                direct.exec_request(Request::QueuedCounts);
                Ok(direct.responses.pop_front())
            }
        }
    }

    pub(crate) fn exec_closed_collection(
        &mut self,
        collection: ClosedReceiptCollection,
    ) -> Result<Option<ControlResponse>, Failure> {
        match self {
            Self::Threaded(writer) => {
                writer
                    .control_sender
                    .send(ControlRequest::Closed(collection))
                    .map_err(|_| Failure::plain("writer_control_disconnected"))?;
                Ok(None)
            }
            Self::Direct(direct) => {
                direct.exec_control(ControlRequest::Closed(collection));
                Ok(direct.control_responses.pop_front())
            }
        }
    }
}
