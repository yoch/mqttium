//! How the runtime carries out the effects of the owner: `Sink` hands
//! each one to the writer, a connection, a timer or a queue of inputs,
//! or refuses it with the reason the owner reads.

use super::*;
use mqttiumd_contract::effects::{EffectOffer, SubmitDecision};
use mqttiumd_contract::ids::DeadlineToken;
use mqttiumd_contract::live::{Line, OutputMark};

mod emit;
#[cfg(feature = "test-hooks")]
mod held;
mod store;

pub(super) struct Sink<'a, 'b> {
    pub(super) writer: &'a mut StoreHandle<'b>,
    pub(super) peers: &'a mut PeerTable,
    /// `Runtime::incumbents`.
    pub(super) incumbents: &'a SegmentedMap<SessionId, ConnectionGeneration>,
    pub(super) events: crate::events::Counted<'a>,
    pub(super) inflight: &'a mut ScopedSeqMap<EffectId, OperationId>,
    pub(super) lifecycle_inflight: &'a mut BTreeMap<EffectId, OperationId>,
    pub(super) reply_pools: &'a Arc<crate::writer::permits::ReplyPools>,
    pub(super) lifecycle_ops: &'a [OperationId],
    pub(super) outbox_lifecycle_resolves: &'a mut BTreeSet<EffectId>,
    pub(super) will_reads: &'a mut Option<EffectId>,
    pub(super) work_reads: &'a mut ScopedSeqMap<EffectId, SessionId>,
    /// `Runtime::writer_pending`, kept as the sink submits requests.
    pub(super) writer_pending: &'a mut usize,
    #[cfg(feature = "model-trace")]
    pub(super) sessions: &'a Sessions,
    pub(super) bindings: &'a SegmentedMap<SessionId, ConnectionGeneration>,
    #[cfg(feature = "test-hooks")]
    pub(super) hooks: &'a Hooks,
    #[cfg(feature = "test-hooks")]
    pub(super) emission_barriers: &'a mut VecDeque<HeldEmission>,
    #[cfg(feature = "test-hooks")]
    pub(super) releasing_qos0: bool,
    pub(super) timers: &'a mut timers::Timers,
    pub(super) inputs: &'a mut Ordered,
    pub(super) queued_work_sessions: &'a mut SegmentedSet<SessionId>,
    /// The work notifications that wait for an ordinary place
    /// (`Runtime::queue_work`): a CONNACK's, when the lane has none.
    pub(super) pending_work: &'a mut Turns,
    pub(super) terminal_inputs: &'a mut Results,
    pub(super) terminal_effects: &'a mut ScopedSeqMap<EffectId, u32>,
    pub(super) ordinary_reserved: usize,
    /// The page of a Will waits in the common line, with the room of an answer.
    pub(super) will_page_waits: bool,
    pub(super) frames: &'a mut ScopedSeqMap<EffectId, PendingFrame>,
    /// What the live messages give back.
    pub(super) live: &'a net::LiveTotals,
    /// Read, never copied: the sink is built at every step.
    pub(super) limits: &'a Limits,
    pub(super) close: &'a mut Vec<(ConnectionGeneration, &'static str)>,
    pub(super) output_ended: &'a mut Vec<ConnectionGeneration>,
    pub(super) mark_pending_peers: &'a mut Vec<ConnectionGeneration>,
    /// The session clock: that of a closing reply it queues.
    pub(super) clock: &'a BrokerClock,
    pub(super) pending_work_targets: &'a mut Vec<SessionId>,
    pub(super) wake_control: bool,
    pub(super) session_change: Option<AppliedSessionChange>,
    pub(super) error: Option<Failure>,
    /// Debug builds: the turn's clock, the run's start and the CONNECT
    /// budget, for the assertion that no answer enters the output of a
    /// CONNECT past its budget (`Runtime::assert_within_budget`).
    #[cfg(debug_assertions)]
    pub(super) budget: Option<(Instant, Instant, Duration)>,
}

impl Sink<'_, '_> {
    /// Whether the lane of the frames' ends has room for one more.
    fn terminal_room(&self) -> bool {
        let used = self.terminal_inputs.len().checked_add(self.frames.len());
        used.is_some_and(|used| used < self.limits.terminal_inputs)
    }

    pub(super) fn push_terminal(&mut self, input: Input) {
        if let Some(id) = Runtime::terminal_effect(&input) {
            *self.terminal_effects.get_or_insert_default(id) += 1;
        }
        self.terminal_inputs.push_back(input);
    }

    /// Records `kind`; a run that cannot write its journal ends.
    #[inline]
    pub(super) fn tell(&mut self, kind: &str, fields: impl FnOnce() -> serde_json::Value) {
        let told = self.events.emit_with(kind, fields);
        self.told(told);
    }

    #[inline]
    fn told(&mut self, told: std::io::Result<()>) {
        if told.is_err() {
            self.error = Some(Failure::plain("events_unavailable"));
        }
    }
}

/// `effect` is carried out: nothing of it is left to hand over.
fn done(effect: OwnedEffect) -> SubmitResult {
    let _ = effect.into_parts();
    SubmitResult::Accepted
}

impl EffectSink for Sink<'_, '_> {
    fn offer<'o>(&mut self, offer: EffectOffer<'o>) -> SubmitDecision<'o> {
        if self.error.is_some() {
            return offer.refuse(SubmitBlock::Closed);
        }
        // Applying a cache fact or shutting down a transport belongs between
        // effects: a later Persist/CONNACK must not race this dispatch tail.
        if self.session_change.is_some() || !self.close.is_empty() {
            return offer.refuse(SubmitBlock::QueueFull);
        }
        match offer.effect().effect() {
            Effect::EmitQos0 { .. } => self.emit_qos0(offer),
            Effect::EmitPublish { .. } => self.emit_publish(offer),
            Effect::EmitFrame { .. } => self.emit_frame(offer),
            Effect::Persist { command }
                if !matches!(command.recipe.get(), Recipe::SessionLifecycle(_)) =>
            {
                self.persist(offer)
            }
            Effect::ArmDeadline { token, after } => {
                let (token, after) = (*token, Duration::from_millis(after.get()));
                match self.arm(token, after) {
                    Ok(()) => offer.accept_mut(|_| {}),
                    Err(reason) => offer.refuse(reason),
                }
            }
            _ => offer.submit_with(|effect| self.submit_cold(effect)),
        }
    }
}

impl Sink<'_, '_> {
    #[inline]
    fn arm(&mut self, token: DeadlineToken, after: Duration) -> Result<(), SubmitBlock> {
        if self.timers.len() >= self.limits.timers {
            return Err(SubmitBlock::QueueFull);
        }
        let Some(due) = crate::mono::now().checked_add(after) else {
            self.error = Some(Failure::plain("timer_overflow"));
            return Err(SubmitBlock::Closed);
        };
        self.timers.insert(token, due);
        Ok(())
    }

    /// The effects that no message brings: the commands and the questions of
    /// sessions, closes, collections of receipts, continuations, reads and
    /// effects that are only recorded.
    #[cold]
    #[inline(never)]
    fn submit_cold(&mut self, effect: OwnedEffect) -> SubmitResult {
        let id = effect.id();
        let carried = match effect.effect() {
            // These go whole.
            Effect::Persist { .. } => return self.persist_lifecycle(effect),
            Effect::ResolveAndFence { .. } => return self.resolve(effect),
            Effect::LoadWork { .. } => return self.load_work(effect),
            Effect::GiveLive { .. } if self.terminal_room() => {
                if let (id, Effect::GiveLive { places }) = effect.into_parts() {
                    self.give_live(id, places);
                }
                return SubmitResult::Accepted;
            }
            Effect::GiveLive { .. } => Err(SubmitBlock::QueueFull),
            Effect::SessionChanged {
                operation,
                connection,
                client_id,
                change,
            } => {
                self.session_change = Some(AppliedSessionChange {
                    operation: *operation,
                    connection: *connection,
                    client_id: client_id.clone(),
                    change: *change,
                });
                Ok(())
            }
            Effect::SessionRefused { connection, reason } => {
                self.session_refused(*connection, *reason)
            }
            // The per-session queue bound records it once that bound exists.
            Effect::SessionQueueDropped { .. } => Ok(()),
            Effect::AwaitOutput { connection, point } => self.await_output(*connection, *point),
            Effect::Qos0Dropped {
                origin,
                target,
                receivers,
                reason,
            } => {
                let told = (self.events).qos0_dropped(*origin, *target, *receivers, *reason);
                self.told(told);
                Ok(())
            }
            Effect::DeliveryDiscarded {
                delivery,
                target,
                operation: finished,
                reason,
            } => {
                self.tell("delivery_discarded", || {
                    json!({
                        "operation": operation(*finished),
                        "command_kind": "Finish",
                        "details": {
                            "delivery": delivery_text(*delivery),
                            "target": target.get().to_string(),
                            "reason": reason.code(),
                        },
                    })
                });
                Ok(())
            }
            Effect::CloseConnection { connection, reason } => {
                self.close_connection(*connection, reason);
                Ok(())
            }
            Effect::CollectReceipts { collection } => self.collect(id, *collection),
            // A continuation takes no ordinary place: it keeps its own
            // (`ordinary_room`), one per continuation the core runs, so it
            // never waits for packets that may wait for the box it holds.
            Effect::Continue { continuation } => {
                self.inputs.push_front(Input::Continue {
                    continuation: *continuation,
                    budget: self.limits.turn_work,
                });
                Ok(())
            }
            Effect::LoadWills { after, limit, now } => {
                let request = ControlRequest::Wills {
                    effect: id,
                    after: *after,
                    limit: *limit,
                    now: *now,
                };
                self.load_wills(id, request)
            }
            _ => unreachable!("matched by the offer"),
        };
        match carried {
            Ok(()) => done(effect),
            Err(reason) => SubmitResult::NotSubmitted { effect, reason },
        }
    }

    /// The answer of a CONNECT whose session is refused.
    ///
    /// A connection closing or retiring is answered by nothing more (its close
    /// was decided first, a CONNECT past its budget among them): the refusal
    /// is consumed. `answered` is journaled true only when the refusal entered
    /// the connection's output.
    fn session_refused(
        &mut self,
        generation: ConnectionGeneration,
        reason: u8,
    ) -> Result<(), SubmitBlock> {
        let peer = self
            .peers
            .get_mut(&generation)
            .filter(|peer| peer.closing().is_none());
        let mut answered = false;
        if let Some(peer) = peer {
            #[cfg(debug_assertions)]
            if let Some((now, started, span)) = self.budget {
                debug_assert!(
                    !peer.connect_taken()
                        || peer.connect_at(started, span).is_none_or(|at| now < at),
                    "the refusal of connection {} was answered past its budget",
                    generation.get()
                );
            }
            let Ok(bytes) = codec::session_refusal_for(peer.version.unwrap_or_default(), reason)
            else {
                self.error = Some(Failure::plain("invalid_session_refusal"));
                return Err(SubmitBlock::Closed);
            };
            if peer.tell_last(bytes, peer.max_packet_bytes()) {
                answered = true;
                if let Err(error) = peer.set_closing("session_refused", self.clock) {
                    self.error = Some(error);
                }
                self.mark_pending_peers.push(generation);
            } else {
                self.close.push((generation, "session_refused"));
            }
        }
        self.tell("session_refused", || {
            json!({
                "connection": generation.get().to_string(),
                "details": {
                    "reason_code": reason,
                    "code": "lifecycle_rejected_certain",
                    "answered": answered,
                },
            })
        });
        Ok(())
    }

    fn await_output(
        &mut self,
        connection: ConnectionKey,
        point: OutputMark,
    ) -> Result<(), SubmitBlock> {
        if !self.terminal_room() {
            return Err(SubmitBlock::QueueFull);
        }
        // One that has closed says nothing more.
        let peer = self.peers.get(&connection.generation);
        if let Some(gone) = peer.and_then(|peer| peer.io.await_output(Line::AtMostOnce, point)) {
            self.push_terminal(Input::OutputGone {
                connection,
                gone,
                waited: false,
            });
        }
        Ok(())
    }

    /// An MQTT 5 client is told why a limit of the broker was exceeded (Quota
    /// exceeded). A take-over is closed by the runtime
    /// (`Runtime::takeover_close`): what the transport decoded before comes
    /// first, its notice is written then.
    fn close_connection(&mut self, generation: ConnectionGeneration, reason: &CloseReason) {
        let (code, notice) = match reason {
            CloseReason::ProtocolError => ("protocol_error", None),
            CloseReason::SessionTakenOver => ("session_taken_over", None),
            CloseReason::OutcomeUnknown => ("outcome_unknown", None),
            CloseReason::CapacityExceeded => ("capacity_exceeded", Some(0x97)),
        };
        if let Some(notice) = notice
            && let Some(peer) = self.peers.get_mut(&generation)
        {
            if peer.closing().is_some() {
                return;
            }
            if peer.tell_disconnect(notice) {
                if let Err(error) = peer.set_closing(code, self.clock) {
                    self.error = Some(error);
                }
                self.mark_pending_peers.push(generation);
                return;
            }
        }
        self.close.push((generation, code));
    }
}
