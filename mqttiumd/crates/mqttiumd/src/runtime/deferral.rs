//! What waits before the core: with its transport, or deferred in the line of its
//! connection. And the lane that an input enters.
use super::*;

/// The answers the writer's business lane owes outside the queues of
/// inputs (`Runtime::writer_pending`): the store requests in flight, the
/// Will read and the whole page quota.
#[cfg(test)]
pub(super) fn writer_pending_of(in_flight_limit: usize, inflight: usize, will_read: bool) -> usize {
    let pages = page_quota(in_flight_limit);
    pages + inflight + usize::from(will_read)
}

/// The generation of a fact of the closing lane.
pub(super) fn closing_generation(input: &Input) -> Option<ConnectionGeneration> {
    match input {
        Input::ConnectionClosed { connection } => Some(*connection),
        Input::EndSessionWill { connection, .. }
        | Input::EndSession { connection, .. }
        | Input::DetachSession { connection, .. } => Some(connection.generation),
        _ => None,
    }
}

pub(super) fn input_connection(input: &Input) -> Option<ConnectionGeneration> {
    match input {
        Input::Packet { connection, .. } => Some(*connection),
        Input::ObservedPuback { connection, .. } | Input::ObservedQos2Ack { connection, .. } => {
            Some(connection.generation)
        }
        _ => None,
    }
}

/// PUBLISH, SUBSCRIBE and UNSUBSCRIBE ask the broker for new work. Every
/// other packet completes or ends work it already holds.
pub(super) fn business_header(first: u8) -> bool {
    matches!(first >> 4, 3 | 8 | 10)
}

pub(super) fn business_connection(input: &Input) -> Option<ConnectionGeneration> {
    match input {
        Input::Packet {
            connection,
            packet:
                InboundPacket::Publish { .. }
                | InboundPacket::Subscribe { .. }
                | InboundPacket::Unsubscribe { .. },
            ..
        } => Some(*connection),
        _ => None,
    }
}

/// The connection whose later packets a deferred input keeps in order
/// (`Runtime::waits_behind_deferred`): a business packet's, or a PUBREL's,
/// which the core hands back only when it answers no exchange (Packet
/// Identifier not found, decided before the identifier's next use) or
/// closes the connection.
pub(super) fn deferral_connection(input: &Input) -> Option<ConnectionGeneration> {
    match input {
        Input::Packet {
            connection,
            packet: InboundPacket::Pubrel { .. },
            ..
        } => Some(*connection),
        _ => business_connection(input),
    }
}

impl Runtime<'_> {
    pub(super) fn queue(&mut self, input: Input) -> Result<(), Failure> {
        #[cfg(feature = "model-trace")]
        match &input {
            Input::ConnectionClosed { connection } => self.trace_finish_close(*connection),
            Input::FrameResult {
                effect,
                connection,
                progress: FrameProgress::Failed,
            } => self.trace_close_failed(*effect, *connection),
            _ => {}
        }
        if matches!(
            input,
            Input::WorkPage { .. }
                | Input::MessagesExpired { .. }
                | Input::Recovery { .. }
                | Input::Packet {
                    packet: InboundPacket::Subscribe { .. },
                    ..
                }
        ) {
            self.message_clock_needed = true;
        }
        if let Input::EndAbsentSession { guard, .. } = &input {
            if !self.lifecycle.holds(&input) {
                // The revocation supersedes a waiting expiry of its
                // session: the waiting expiries stay within their bound,
                // and none is left stale behind it. The expiry timer stays
                // marked queued: the session's end retires it.
                self.lifecycle.cancel_expiries(guard.session);
                if self.lifecycle.expiries_waiting() >= self.limits.capacities().sessions() {
                    return Err(Failure::plain("expiry_input_budget"));
                }
                self.session_deadlines.ends_otherwise(guard.session);
                self.queue_expiry(input);
            }
            return Ok(());
        }
        if matches!(input, Input::ExpireSession { .. }) {
            if !self.lifecycle.holds(&input) {
                if self.lifecycle.expiries_waiting() >= self.limits.capacities().sessions() {
                    return Err(Failure::plain("expiry_input_budget"));
                }
                self.queue_expiry(input);
            }
            return Ok(());
        }
        if Self::terminal_input(&input) {
            let eid = Self::terminal_effect(&input);
            if eid.is_some_and(|id| self.terminal_effects.contains_key(&id))
                && self.terminal_inputs.iter().any(|queued| queued == &input)
            {
                return Ok(());
            }
            if self.terminal_inputs.len() >= self.limits.terminal_inputs {
                return Err(Failure::plain("terminal_input_budget"));
            }
            if let Some(id) = eid {
                *self.terminal_effects.get_or_insert_default(id) += 1;
            }
            self.terminal_inputs.push_back(input);
            self.session_cardinality_dirty = true;
            return Ok(());
        }
        if Self::closing_input(&input) {
            // At most one close and one explicit end per configured
            // transport: the close in the closing lane, the end in the
            // lifecycle queue, under one bound.
            let lifecycle = !matches!(input, Input::ConnectionClosed { .. });
            if (lifecycle && self.lifecycle.holds(&input))
                || (!lifecycle
                    && closing_generation(&input).is_some_and(|g| self.closing_inputs.holds(g)))
            {
                return Ok(());
            }
            if self.closing_inputs.len() + self.lifecycle.closes_waiting()
                >= self.limits.closing_inputs
            {
                return Err(Failure::plain("closing_input_budget"));
            }
            if lifecycle {
                self.queue_lifecycle_close(input);
            } else {
                self.closing_inputs.push_back(input);
            }
            self.session_cardinality_dirty = true;
            return Ok(());
        }
        if lane::is_open(&input) {
            self.queue_open(input);
            return Ok(());
        }
        if self.maintenance_input(&input) {
            if self.control_room() == 0 {
                return Err(Failure::plain("core_control_input_budget"));
            }
            if matches!(input, Input::DiscoverWills) {
                self.ask_for_wills();
            } else {
                self.control_inputs.push_back(input);
            }
            return Ok(());
        }
        if Self::writer_input(&input) {
            if self.inputs.of_writer() >= WRITER_INPUTS {
                return Err(Failure::plain("writer_input_budget"));
            }
        } else if matches!(input, Input::Deadline { .. }) {
            if self.inputs.deadlines() >= DEADLINE_INPUTS {
                return Err(Failure::plain("deadline_input_budget"));
            }
        } else if self.ordinary_room() == 0 {
            return Err(Failure::plain("core_input_budget"));
        }
        // A sealed generation queues nothing more: its inputs were
        // counted once at its seal (`seal_inputs`).
        debug_assert!(
            input_connection(&input)
                .is_none_or(|generation| !self.closing_generations.contains_key(&generation)),
            "an input queued for a sealed generation"
        );
        if matches!(
            input,
            Input::ObservedPuback { .. } | Input::ObservedQos2Ack { .. }
        ) {
            self.ack_inputs.push_back(input);
        } else {
            self.inputs.push_back(input);
        }
        Ok(())
    }

    /// Whether a business packet of this connection must wait with its
    /// transport. The last places of the ordinary lane are kept for the
    /// packets that release capacity, and a connection has at most its
    /// announced window of business packets waiting in the core: beyond
    /// it the backlog stays in its socket, where it slows its peer, and
    /// cannot fill the lane (record 0046). Within the window the
    /// publications of a client that respects Receive Maximum are all
    /// taken, so the PUBREL or PUBACK it sends after them is never held
    /// behind one of them.
    pub(super) fn business_waits(&self, generation: ConnectionGeneration) -> bool {
        self.ordinary_room() < self.business_reserve
            || self.deferred_inputs.packets_of(generation)
                >= usize::from(self.limits.settings.window())
    }

    /// Whether a packet of this connection that its broker answers with a
    /// frame to it (`answered_with_frame`) waits with its transport, as
    /// the `answers`-th such packet of this visit: a client that does not
    /// read is owed at most one frame beyond what its output can take, so
    /// a few of them cannot fill the shared effect box (whose slots every
    /// open, admission, revocation and Will needs). Asked only once the
    /// output refused a frame or a frame of this visit is owed: the first
    /// such packet of a visit waits only when the output refused and a
    /// frame of the connection is still owed (in the effect box, or a
    /// packet of it in a lane of the core); each further one once the
    /// visit owes as many frames as the output can take (`room`, read
    /// once a visit). A client that reads keeps its room and never waits.
    /// Past the limit of its end, a connection is read to its end.
    #[cold]
    #[inline(never)]
    pub(super) fn answer_waits(
        &self,
        generation: ConnectionGeneration,
        answers: usize,
        room: &mut Option<usize>,
    ) -> bool {
        let Some(peer) = self
            .peers
            .get(&generation)
            .filter(|peer| peer.output_awaited())
        else {
            return false;
        };
        if answers == 0 {
            let of = |input: &Input| input_connection(input) == Some(generation);
            return self.inputs.all().any(of)
                || self.ack_inputs.iter().any(of)
                || self.deferred_inputs.all().any(of)
                || self.owner.outbox().pending().any(|pending| {
                    matches!(
                        pending.effect(),
                        Effect::EmitFrame { connection, .. } if connection.generation == generation
                    )
                });
        }
        answers >= *room.get_or_insert_with(|| peer.io.output_room().unwrap_or(usize::MAX))
    }

    /// Whether the broker answers the packet of first byte `first` with a
    /// frame to its sender (`answer_waits`): a PINGREQ, a PUBREL (known or
    /// not), a QoS 1 or 2 PUBLISH (admitted, refused or repeated), a PUBREC
    /// (a PUBREL, again for each copy), a SUBSCRIBE or an UNSUBSCRIBE. A
    /// PUBACK, a PUBCOMP, a QoS 0 PUBLISH and a DISCONNECT are not: what
    /// they free may send a delivery, which its window bounds.
    #[inline]
    pub(super) fn answered_with_frame(first: u8) -> bool {
        match first >> 4 {
            3 => first & 0x06 != 0,
            5 | 6 | 8 | 10 | 12 => true,
            _ => false,
        }
    }

    /// Whether the `answers`-th packet of this visit answered with a frame
    /// waits (`answer_waits`); the first of a visit costs one atomic load
    /// unless the output already refused. A packet answered by no frame
    /// is told apart at the call site, by its first byte.
    #[inline(always)]
    pub(super) fn answer_held(
        &self,
        generation: ConnectionGeneration,
        first: u8,
        answers: usize,
        room: &mut Option<usize>,
    ) -> bool {
        Self::answered_with_frame(first) && self.framed_answer_held(generation, answers, room)
    }

    /// `answer_held` for a packet answered with a frame.
    fn framed_answer_held(
        &self,
        generation: ConnectionGeneration,
        answers: usize,
        room: &mut Option<usize>,
    ) -> bool {
        (answers != 0
            || self
                .peers
                .get(&generation)
                .is_some_and(|peer| peer.io.output_refused()))
            && self.answer_waits(generation, answers, room)
    }

    /// A packet of `conn` left the line: the end that waits for it is looked at.
    pub(super) fn packet_left_line(&mut self, conn: ConnectionGeneration) {
        if self
            .peers
            .get(&conn)
            .and_then(|peer| peer.cold.as_deref())
            .is_some_and(|cold| cold.end_wait.is_some())
        {
            self.pending_peers.insert(conn);
        }
    }

    /// Whether `input` of `connection`, which has deferred inputs, waits
    /// behind them. A business packet does. A PUBREL commutes with every
    /// packet of its connection but the PUBLISH of its own identifier: it
    /// passes a deferred publication of another identifier (whose slot its
    /// release may free), and waits behind one of its own, which the
    /// client sent before it and which must be judged before the release.
    #[cold]
    pub(super) fn waits_behind_deferred(
        &self,
        connection: ConnectionGeneration,
        input: &Input,
    ) -> bool {
        let Input::Packet {
            packet: InboundPacket::Pubrel { packet_id },
            ..
        } = input
        else {
            return true;
        };
        self.deferred_inputs.all().any(|deferred| {
            matches!(deferred, Input::Packet {
                connection: waiting,
                packet: InboundPacket::Publish { packet_id: Some(id), .. },
                ..
            } if *waiting == connection && id == packet_id)
        })
    }

    /// Behind those of its connection, in the line or aside.
    pub(super) fn push_deferred_back(&mut self, input: Input) {
        if self.deferred_inputs.push_back(input) {
            self.offer_wide_place(None);
        }
    }

    /// Back to the head, behind the page of a Will that waits there. The
    /// deadlines of the retained messages kept go in their order.
    pub(super) fn push_deferred_front(&mut self, input: Input) {
        let page = usize::from(self.deferred_inputs.holds_will_page());
        let earlier = if let Input::Deadline { token, .. } = &input {
            (self.deferred_inputs.iter().skip(page))
                .take_while(|other| matches!(other, Input::Deadline { token: t, .. } if t < token))
                .count()
        } else {
            0
        };
        let at = page + earlier;
        self.deferred_inputs.insert(at, input);
        self.offer_wide_place(None);
    }

    pub(super) fn pop_deferred_front(&mut self) -> Option<Input> {
        let head = self.deferred_inputs.pop_front()?;
        if let Some(conn) = deferral_connection(&head) {
            self.packet_left_line(conn);
        }
        Some(head)
    }

    /// A packet the core handed back waits in order. One that was the
    /// retried head goes back to the head, and the retries stop: what is
    /// behind it waits for the same thing or for its turn.
    pub(super) fn defer(
        &mut self,
        packet: Input,
        need: mqttiumd_contract::capacity::CapacityNeed,
        retried: bool,
    ) {
        if retried || self.deferred_inputs.is_empty() {
            let park = self.park(need);
            self.deferred_inputs.refused(Some(park));
        }
        // A change that waits for operations that change the routes has let
        // them go before it.
        if (retried || self.deferred_inputs.is_empty())
            && Self::is_subscription_change(&packet)
            && self.owner.lifecycle_mutates_routes()
        {
            self.others_went = true;
        }
        if retried {
            // The place stays kept for it if it was.
            #[cfg(test)]
            DEFERRED_RETRIES_REFUSED.with(|refused| refused.set(refused.get() + 1));
            self.deferred_inputs.rest();
            self.push_deferred_front(packet);
            if self.deferred_inputs.holds_read_of_wills() && self.head_waits_for_a_client() {
                self.will_read_goes_past();
            }
        } else {
            self.push_deferred_back(packet);
        }
    }

    pub(super) fn ordinary_room(&self) -> usize {
        let reserved = self.ordinary_reserved();
        ordinary_room(&self.inputs, reserved, self.limits.ordinary_inputs)
    }

    /// The places of the ordinary lane that what waits elsewhere will take.
    #[inline]
    pub(super) fn ordinary_reserved(&self) -> usize {
        self.places_of_deferred() + self.will_connects.len() + self.ack_inputs.len()
    }

    pub(super) fn writer_input(input: &Input) -> bool {
        matches!(
            input,
            Input::StoreResult { .. } | Input::WorkPage { .. } | Input::WillPage { .. }
        )
    }

    pub(super) fn closing_input(input: &Input) -> bool {
        matches!(
            input,
            Input::EndSessionWill { .. }
                | Input::EndSession { .. }
                | Input::DetachSession { .. }
                | Input::ConnectionClosed { .. }
        )
    }

    pub(super) fn maintenance_input(&self, input: &Input) -> bool {
        matches!(
            input,
            Input::DiscoverWills | Input::ReceiptsCollected { .. } | Input::MaintainReceipts
        ) || matches!(input, Input::StoreResult { operation, .. } if self.owner.lifecycle_operation_is_live(*operation))
            || matches!(input,Input::Deadline {token,..} if self.owner.collection_deadline_is_live(*token) || self.owner.lifecycle_deadline_is_live(*token) || self.owner.will_deadline_is_live(*token))
    }
}
