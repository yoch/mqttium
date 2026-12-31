//! The inputs of a connection that ends: which are still taken, and which not.
use super::*;

/// A generation between the loss of its transport (its seal, at
/// `finish_close`) and its logical retirement (its last closing fact
/// applied): what its close and a takeover of its session wait for, read
/// from here and never inferred from the owner's binding, which a protocol
/// close drops early.
pub(super) struct ClosingGeneration {
    /// The session it was opened on, fixed at the seal, or at the open's
    /// commit when it was sealed while its open was outstanding.
    pub(super) session: Option<SessionId>,
    /// What its close ends or detaches, fixed at the seal.
    pub(super) close_intent: Option<CloseIntent>,
    /// Its inputs in `inputs` and `ack_inputs` not yet disposed of: none
    /// of it is ever deferred once sealed.
    pub(super) undisposed_inputs: u32,
    /// The packet identifiers of fresh publications of it that were
    /// discarded, sealed, each with the ingress order of the earliest one:
    /// a PUBREL of one received after it is discarded too, one received
    /// before it is not, whenever either is taken.
    pub(super) suppressed_pubrels: BTreeMap<mqttiumd_contract::ids::InboundPacketId, u64>,
    /// Its session open was outstanding at the seal and is not yet
    /// resolved: its commit queues its closing facts then.
    pub(super) opening: bool,
    /// Its close intent, an end of its session or a detach other than one
    /// from Never to Never (`intent_gates_successor`), is queued and has not
    /// yet been taken into the lifecycle order: until then a
    /// successor of its Client Identifier waits, settled or not
    /// (`takeover_blocked_by`). Its transport's close, applied meanwhile,
    /// unbinds the session in the owner, which then still holds neither
    /// the end nor the deadline of a finite expiry: a successor's open
    /// would resume a session this generation ended or that has expired.
    pub(super) intent_queued: bool,
    /// The close condition was found to hold: it holds from then on
    /// (`is_settled`).
    pub(super) settled: std::cell::Cell<bool>,
}

impl ClosingGeneration {
    /// The close condition: every accepted input of the generation is
    /// disposed of, and no release of its session is unresolved (none
    /// recorded and not submitted, none submitted and unanswered, none
    /// fenced and owed again). The release's `Persist` goes to the
    /// writer's ordinary lane and the close's detach or end to its control
    /// lane, which the writer serves first: only the answer proves the
    /// release committed.
    ///
    /// Once found to hold, it holds until the record retires: nothing of
    /// the generation is left to dispose of or release, and a release of
    /// the session started later belongs to a successor that resumed it,
    /// whose own close waits for it. Read again, it would let that
    /// successor's release hold this generation's last closing fact, and
    /// with it the record's retirement, for as long as the release lasts.
    #[inline]
    pub(super) fn is_settled(&self, owner: &Owner) -> bool {
        if self.settled.get() {
            return true;
        }
        let settled = self.undisposed_inputs == 0
            && self
                .session
                .is_none_or(|session| !owner.releases_unresolved(session));
        // An open outstanding at the seal has not told the session yet.
        self.settled.set(settled && !self.opening);
        settled
    }

    /// A fresh publication of `packet_id`, received at `ingress_order`,
    /// is discarded: a later PUBREL of its identifier goes with it.
    pub(super) fn suppress(
        &mut self,
        packet_id: mqttiumd_contract::ids::InboundPacketId,
        ingress_order: u64,
    ) {
        let earliest = self
            .suppressed_pubrels
            .entry(packet_id)
            .or_insert(ingress_order);
        *earliest = (*earliest).min(ingress_order);
    }

    /// Whether a PUBREL of `packet_id` received at `ingress_order` follows
    /// a discarded fresh publication of its identifier: in ingress order,
    /// whatever the order in which the lanes give them.
    pub(super) fn suppresses(
        &self,
        packet_id: mqttiumd_contract::ids::InboundPacketId,
        ingress_order: u64,
    ) -> bool {
        self.suppressed_pubrels
            .get(&packet_id)
            .is_some_and(|discarded| *discarded < ingress_order)
    }
}

#[derive(Clone, Copy)]
pub(super) struct CloseIntent {
    pub(super) expiry: SessionExpiry,
    pub(super) observed_at: u64,
    pub(super) explicit: bool,
    pub(super) will: Option<bool>,
}

impl Runtime<'_> {
    /// The close condition of `generation` (`ClosingGeneration::is_settled`),
    /// which holds for a generation not sealed or already retired. Tests.
    #[cfg(test)]
    pub(super) fn closing_settled(&self, generation: ConnectionGeneration) -> bool {
        self.closing_generations
            .get(&generation)
            .is_none_or(|closing| closing.is_settled(&self.owner))
    }

    /// Whether a publication of `packet_id` on `session` is fresh: no
    /// exchange of it is owed a PUBREL (`Owner::awaits_release`). A
    /// duplicate of one awaiting its PUBREL is not, nor one whose PUBREC,
    /// sent once, is held again behind earlier answers (a held repeat: the
    /// client may already release it); one whose first PUBREC is not out
    /// is.
    pub(super) fn fresh_publication(
        &self,
        session: Option<SessionId>,
        packet_id: mqttiumd_contract::ids::InboundPacketId,
    ) -> bool {
        !session.is_some_and(|session| self.owner.awaits_release(session, packet_id))
    }

    /// Seals `generation` (I1): its deferred inputs leave `deferred_inputs`
    /// in their order. A fresh publication is discarded and suppresses a
    /// later PUBREL of its identifier; a PUBREL suppressed, or of no
    /// exchange, is discarded; a PUBREL of a known exchange goes to the
    /// front of the ordinary lane, ahead of its connection's later inputs,
    /// where the core consumes it (a release short of capacity is recorded
    /// on its exchange, never deferred). Then its inputs in the lanes are
    /// counted once: its close waits for them. The line has something of it
    /// only when the limit of `EndWait` was reached; `not_taken` counts the
    /// publications discarded.
    #[cold]
    #[inline(never)]
    pub(super) fn seal_inputs(
        &mut self,
        generation: ConnectionGeneration,
        closing: &mut ClosingGeneration,
        not_taken: &mut [u32; 3],
    ) {
        let (sealed, head) = self.deferred_inputs.seal(generation);
        if !sealed.is_empty() {
            self.packet_left_line(generation);
            let mut releases = Vec::new();
            for input in sealed {
                match &input {
                    Input::Packet {
                        packet: InboundPacket::Publish { packet_id, qos, .. },
                        ingress_order,
                        ..
                    } => {
                        let fresh =
                            packet_id.is_none_or(|id| self.fresh_publication(closing.session, id));
                        if fresh {
                            not_taken[*qos as usize] += 1;
                        }
                        if fresh && let Some(id) = packet_id {
                            closing.suppress(*id, *ingress_order);
                        }
                    }
                    Input::Packet {
                        packet: InboundPacket::Pubrel { packet_id },
                        ingress_order,
                        ..
                    } if !closing.suppresses(*packet_id, *ingress_order)
                        && closing.session.is_some_and(|session| {
                            self.owner.exchange(session, *packet_id).is_some()
                        }) =>
                    {
                        releases.push(input);
                    }
                    _ => {}
                }
            }
            if head {
                self.others_went = false;
                self.deferred_inputs.retry();
                self.progress_at.line = crate::mono::now();
            }
            for release in releases.into_iter().rev() {
                self.inputs.push_front(release);
            }
        }
        self.wide_turn_ends(generation);
        let undisposed = self
            .inputs
            .all()
            .chain(self.ack_inputs.iter())
            .filter(|input| input_connection(input) == Some(generation))
            .count();
        closing.undisposed_inputs = u32::try_from(undisposed).unwrap_or(u32::MAX);
    }

    /// An input taken from its lane while a generation is closing (cold):
    /// one of a sealed generation is disposed of (`Some`), and discarded
    /// here (`Some(true)`) when it is a PUBREL its generation suppressed.
    #[cold]
    #[inline(never)]
    pub(super) fn sealed_input_taken(&mut self, input: &Input) -> Option<bool> {
        let generation = input_connection(input)?;
        let closing = self.closing_generations.get_mut(&generation)?;
        closing.undisposed_inputs = closing.undisposed_inputs.saturating_sub(1);
        let discarded = matches!(
            input,
            Input::Packet {
                packet: InboundPacket::Pubrel { packet_id },
                ingress_order,
                ..
            } if closing.suppresses(*packet_id, *ingress_order)
        );
        if closing.undisposed_inputs == 0 || discarded {
            self.closes_may_settle();
        }
        Some(discarded)
    }

    /// The generation whose closing record retires once `input`, a fact of
    /// the closing lane just taken, is applied: its last closing fact, its
    /// open resolved (cold).
    #[cold]
    #[inline(never)]
    pub(super) fn terminal_closing_fact(&self, input: &Input) -> Option<ConnectionGeneration> {
        let generation = closing_generation(input)?;
        let closing = self.closing_generations.get(&generation)?;
        // Its other closing fact, if any, waits in the other queue: the
        // transport's close in the closing lane, the lifecycle close in the
        // lifecycle queue (one per generation, the one being stepped when
        // `input` is it).
        let lifecycle_close = !matches!(input, Input::ConnectionClosed { .. });
        (!closing.opening
            && !self.closing_inputs.holds(generation)
            && (lifecycle_close || !self.lifecycle.has_close_of(generation)))
        .then_some(generation)
    }

    /// Retires the closing record of `generation`: exactly once, at its
    /// last closing fact applied, or when its open resolves after it. Its
    /// session's incumbent is cleared if it is still this generation.
    #[cold]
    #[inline(never)]
    pub(super) fn retire_closing(&mut self, generation: ConnectionGeneration) {
        if let Some(closing) = self.closing_generations.remove(&generation)
            && let Some(session) = closing.session
            && self.incumbents.get(&session) == Some(&generation)
        {
            self.incumbents.remove(&session);
        }
    }

    /// The request of `generation` left with the result of its open: if it
    /// is sealed and its open was outstanding, the open is resolved with
    /// no commit, and it retires once its closing facts are all applied
    /// (cold).
    #[cold]
    #[inline(never)]
    pub(super) fn resolve_sealed_open(&mut self, generation: ConnectionGeneration) {
        if let Some(closing) = self.closing_generations.get_mut(&generation)
            && std::mem::take(&mut closing.opening)
            && !self.closing_inputs.holds(generation)
            && !self.lifecycle.has_close_of(generation)
        {
            self.retire_closing(generation);
        }
    }

    /// Asks the owner for the one wake of its requested releases, unless
    /// one is queued: the receipt maintenance plans it first
    /// (`Owner::plan_release_wake`). With the control lane full, the
    /// maintenance owed asks for it in its turn.
    #[cold]
    pub(super) fn wake_requested_releases(&mut self) {
        if self
            .control_inputs
            .iter()
            .any(|input| matches!(input, Input::MaintainReceipts))
        {
            return;
        }
        if self.control_room() > 0 {
            self.control_inputs.push_back(Input::MaintainReceipts);
        } else {
            self.maintenance_needed = true;
        }
    }

    /// A PUBREL step recorded a release it could not submit, for want of
    /// room for its answer, of effect slots or of receipts: whichever of
    /// them comes back asks for its wake (`retry_deferred`): the disposition
    /// of a business answer (`reply_room_returned`), a dispatch that hands
    /// effects on (`effects_awaited`), a receipt collection applied (an
    /// applied business step), which a full window asks for.
    #[cold]
    pub(super) fn release_requested(&mut self) {
        self.reply_room_waits = true;
        self.effects_awaited = true;
        if self.owner.control_receipts_full() && self.owner.receipt_status().is_some() {
            self.maintenance_needed = true;
        }
    }

    pub(super) fn terminal_input(input: &Input) -> bool {
        matches!(
            input,
            Input::FrameResult { .. }
                | Input::Qos0EmitRefused { .. }
                | Input::LiveRefused { .. }
                | Input::OutputGone { .. }
                | Input::ExchangesGone { .. }
        )
    }

    #[inline]
    pub(super) fn terminal_effect(input: &Input) -> Option<EffectId> {
        match input {
            Input::FrameResult { effect, .. } | Input::Qos0EmitRefused { effect, .. } => {
                Some(*effect)
            }
            _ => None,
        }
    }

    pub(super) fn pop_terminal_input(&mut self) -> Option<Input> {
        if let Some(id) = Self::terminal_effect(self.terminal_inputs.front()?)
            && let Some(count) = self.terminal_effects.get_mut(&id)
        {
            *count = count.saturating_sub(1);
            if *count == 0 {
                self.terminal_effects.remove(&id);
            }
        }
        self.terminal_inputs.pop_front()
    }

    pub(super) fn pop_closing_input(&mut self) -> Option<Input> {
        let input = self.closing_inputs.pop_front()?;
        let generation = closing_generation(&input).expect("closing lane classification");
        if self
            .closing_generations
            .get(&generation)
            .is_none_or(|closing| closing.is_settled(&self.owner))
        {
            Some(input)
        } else {
            // Refused by the older input or the release: a release of that
            // input, its removal or the release's answer lets the close be
            // tried again.
            self.closing_inputs.refuse_back(input);
            None
        }
    }
}
