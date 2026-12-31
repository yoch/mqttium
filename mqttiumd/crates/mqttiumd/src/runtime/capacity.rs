//! The inputs that lack a room, a receipt or another capacity: where each waits,
//! and what has it tried again.
use super::*;
use mqttiumd_contract::capacity::CapacityNeed;

/// The places left in the ordinary lane, `reservations` counted as taken.
#[inline]
pub(super) fn ordinary_room(inputs: &Ordered, reservations: usize, limit: usize) -> usize {
    limit.saturating_sub(inputs.ordinary() + reservations)
}

/// The most work turns in the ordinary lane, those refused and set aside
/// included; the other sessions wait in `pending_work`. The packet of another
/// client finds so many before it at most, and a release is offered to so many,
/// however many sessions one message made ready. A session that has more to
/// send takes its next turn at the front, for as long as its window lets it.
pub(super) const LANE_TURNS: usize = 64;

/// Whether the ordinary lane, with `room` places free, takes one more of the
/// `turns`.
#[inline]
pub(super) fn turn_room(room: usize, turns: &SegmentedSet<SessionId>) -> bool {
    room != 0 && turns.len() < LANE_TURNS
}

/// Whether what `park` waits for was released since its refusal, as the
/// need's wake names it: an effect handed on by a dispatch (or more free
/// slots in the outbox than at the refusal, a purge included), a receipt
/// collection for the receipt window, any applied step for the results
/// and session predicates, a credit returned or bytes evicted for the
/// other resources. No reservation outlives the step that takes it
/// (`Runtime::drain_inputs` asserts it), so the reservation half of a
/// wake has already come when the input parks: what remains is its
/// effect half or a later resource release. A larger work grant is never
/// waited for (`Runtime::work_grant_exceeded`).
#[inline]
pub(super) fn park_released(releases: &Releases, free: usize, park: &Park) -> bool {
    let seen = &park.seen;
    match park.need.wake {
        WakeCondition::EffectAccepted => free > park.free || releases.effects > seen.effects,
        WakeCondition::EffectAcceptedOrResourceReleased => {
            free > park.free
                || releases.effects > seen.effects
                || releases.resources > seen.resources
        }
        WakeCondition::ResultDelivered if park.need.resource == Resource::ReceiptSlots => {
            releases.receipts > seen.receipts
        }
        WakeCondition::ResultDelivered => releases.results > seen.results,
        // A reservation table entry: the reservation that held it has
        // ended (see above); its effects, handed on, are the release.
        WakeCondition::ResourceReleased if park.need.resource == Resource::Reservations => {
            releases.resources > seen.resources || releases.effects > seen.effects
        }
        WakeCondition::ResourceReleased | WakeCondition::WidePlaceFree => {
            releases.resources > seen.resources
        }
        // The core names the publisher (`Owner::next_woken_publisher`).
        WakeCondition::ReceiversReady | WakeCondition::TurnGranted => false,
    }
}

impl Runtime<'_> {
    /// The inputs of the core's lanes a pass would take: none of them may
    /// be left after a pass that made no progress unless an attempt since
    /// the last productive pass, or since it was queued, refused it (each
    /// lane counts its own refusals, `lane::Lane`). A close behind an older
    /// input of its connection is refused by that input. The deferred
    /// packets wait for a retry their release grants.
    pub(super) fn untried_inputs(&self) -> usize {
        self.selectable(&self.inputs)
            + self.selectable(&self.ack_inputs)
            + self.inputs_released_aside()
            + self.control_inputs.untried()
            + self.closing_inputs.untried()
            + self.terminal_inputs.untried()
            + self.lifecycle_untried()
            + usize::from(self.message_sweep.removed.is_some())
            + self.deferred_inputs.retries()
    }

    /// Every input of the core's lanes, tried or not.
    #[cfg(test)]
    pub(super) fn queued_inputs(&self) -> usize {
        self.inputs.total()
            + self.ack_inputs.len()
            + self.control_inputs.len()
            + self.closing_inputs.len()
            + self.terminal_inputs.len()
            + self.lifecycle.len()
            + usize::from(self.message_sweep.removed.is_some())
    }

    /// Whether a deferred `input` is one that waits for the live operations
    /// that change the routes: a SUBSCRIBE, an UNSUBSCRIBE, a PUBLISH that is given
    /// to the store (not one at QoS 0 without RETAIN), the page of a Will, or
    /// the deadline at which a fenced retained PUBLISH or a fenced session end
    /// goes again (no other is deferred, `requeue_needing_capacity`).
    pub(super) fn is_route_packet(input: &Input) -> bool {
        match input {
            Input::Deadline { .. } | Input::WillPage { .. } => true,
            Input::Packet { packet, .. } => match packet {
                InboundPacket::Publish { qos, retain, .. } => *qos != Qos::AtMostOnce || *retain,
                InboundPacket::Subscribe { .. } | InboundPacket::Unsubscribe { .. } => true,
                _ => false,
            },
            _ => false,
        }
    }

    pub(super) fn is_subscription_change(input: &Input) -> bool {
        matches!(
            input,
            Input::Packet {
                packet: InboundPacket::Subscribe { .. } | InboundPacket::Unsubscribe { .. },
                ..
            }
        )
    }

    /// Whether what is to be tried next lets the lifecycle operations that
    /// may go do so before it.
    ///
    /// A subscription change does so until one of them that changes the routes
    /// has gone. No such operation starts beside the changes in flight, and no
    /// change joins these once it waits (`lifecycle_plan`); but those of the
    /// line would follow at once, and clients that subscribe without pause would
    /// hold it for ever. So the first change of the next group gives way to one
    /// group of these operations, and goes after it, with the changes behind it:
    /// no other operation that changes the routes joins that group.
    ///
    /// The read of the Wills does so each time: the page that it brings
    /// holds the operations that come meanwhile, and would hold these too.
    pub(super) fn head_lets_others_go(&self) -> bool {
        self.deferred_inputs.retries() > 0
            && match self.deferred_inputs.front() {
                Some(Input::DiscoverWills) => true,
                Some(head) => {
                    !self.others_went
                        && Self::is_subscription_change(head)
                        && self.owner.changes_in_flight() == ChangesInFlight::None
                }
                None => false,
            }
    }

    /// Whether the subscription change that is to be tried next still waits for
    /// an operation that changes the routes, which waits itself for the live
    /// ones: their answers bring the retry back. If none is live, something
    /// else holds that operation, and the change does not wait for it.
    pub(super) fn gives_way_to_live(&self) -> bool {
        self.head_lets_others_go()
            && (self.deferred_inputs.front()).is_some_and(Self::is_subscription_change)
            && self.owner.lifecycle_count() != 0
            && !self.owner.lifecycle_mutates_routes()
            && self.lifecycle.route_change_waits(
                &self.owner,
                &self.lifecycle_external(),
                self.session_now().ok(),
                LIFECYCLE_LIMITS,
            )
    }

    /// Whether a packet that waits holds back the operations that change the
    /// routes, once one of them is live: unless what goes next lets them go
    /// first.
    pub(super) fn route_packet_holds_lifecycle(&self) -> bool {
        self.route_admission_deferred() && !self.head_lets_others_go()
    }

    /// Whether a deferred packet may wait for the live operations that change
    /// the routes: a PUBLISH, SUBSCRIBE or UNSUBSCRIBE, or the page of a Will
    /// (ADR 0069, the drain barrier). One deferred for another reason
    /// raises the barrier too: with the store full, one always waits, for a
    /// place, and it waits for these operations as soon as it has one. Read
    /// from the count kept where packets are deferred and taken back.
    fn route_admission_deferred(&self) -> bool {
        self.deferred_inputs.holds_routes()
    }

    /// A productive pass, or a release that no lane sees: every input may
    /// be tried again.
    pub(super) fn forget_refusals(&mut self) {
        self.control_inputs.forget_refusals();
        self.closes_may_settle();
        self.terminal_inputs.forget_refusals();
        self.last_refusal = None;
    }

    /// A release of `resource`, as the step or dispatch that frees it
    /// makes it, published before the coordinator is woken. Tests.
    #[cfg(test)]
    pub(super) fn release_for_test(&mut self, resource: Resource) {
        match resource {
            Resource::ReceiptSlots => self.releases.receipt("test"),
            Resource::ExchangeSlots | Resource::PayloadBytes | Resource::Reservations => {
                self.releases.resource("test")
            }
            Resource::EffectSlots => self.releases.effect("test"),
            _ => self.releases.result("test"),
        }
        .expect("a release counter of a test");
        self.wake.wake();
    }

    /// The inputs parked for a resource, with what they wait for and the
    /// last release, for the reports of tests.
    #[cfg(test)]
    pub(super) fn parked_report(&self) -> String {
        fn describe(input: &Input) -> String {
            match input {
                Input::StoreResult {
                    operation, reply, ..
                } => {
                    let reply = format!("{reply:?}");
                    let kind: String = reply.chars().take(60).collect();
                    format!("StoreResult {operation:?} {kind}")
                }
                other => format!("{other:?}").chars().take(80).collect(),
            }
        }
        let mut report = Vec::new();
        for (lane, ordered) in [("ack", &self.ack_inputs), ("ordinary", &self.inputs)] {
            if let Some((at, park)) = ordered.parked() {
                report.push(format!(
                    "{lane} head at {at}: {} waits for {:?} (released: {}, seen {:?})",
                    describe(&ordered[*at]),
                    park.need,
                    self.released(park),
                    park.seen,
                ));
            }
        }
        for (input, park) in self.inputs.aside() {
            report.push(format!(
                "aside: {} waits for {:?} (released: {}, seen {:?})",
                describe(input),
                park.need,
                self.released(park),
                park.seen,
            ));
        }
        if report.is_empty() {
            return "no input parked".into();
        }
        format!("{}; releases now {:?}", report.join("; "), self.releases)
    }

    /// The inputs of a lane a pass may take now: those ahead of its parked
    /// head while the head waits, all of them otherwise.
    #[inline]
    pub(super) fn selectable(&self, lane: &Ordered) -> usize {
        match lane.parked() {
            Some((at, park)) if !self.released(park) => *at,
            _ => lane.len(),
        }
    }

    /// Whether the next input of a lane may be taken now.
    #[inline]
    pub(super) fn front_selectable(&self, lane: &Ordered) -> bool {
        !lane.is_empty() && lane.parked_front().is_none_or(|park| self.released(park))
    }

    /// The ordinary inputs waiting aside whose release came.
    pub(super) fn inputs_released_aside(&self) -> usize {
        if self.inputs.aside().is_empty() {
            return 0;
        }
        self.inputs
            .aside()
            .iter()
            .filter(|(_, park)| self.released(park))
            .count()
    }

    /// Whether what `park` waits for was released since its refusal.
    #[inline]
    pub(super) fn released(&self, park: &Park) -> bool {
        park_released(&self.releases, self.owner.outbox().free_slots(), park)
    }

    /// The wait of an input refused for `need`, registered now: any
    /// release from here on makes it eligible again.
    /// Every counter moves on the coordinator's thread only (a remote
    /// producer's fact is an input applied here, or a dispatch), and none
    /// moves between the refused attempt and its parking: what is seen
    /// now is what the attempt saw.
    pub(super) fn park(&self, need: CapacityNeed) -> Park {
        debug_assert!(
            !self.owner.outbox().has_live_reservations(),
            "a reservation outlived the step that took it"
        );
        Park {
            need,
            seen: self.releases,
            free: self.owner.outbox().free_slots(),
        }
    }

    /// A refusal for want of a larger work grant: every coordinator input
    /// fits the grant it is given, so none waits for one; the run fails
    /// with the input's class, the grant and the units missing.
    #[cold]
    #[inline(never)]
    pub(super) fn work_grant_exceeded(
        &self,
        input: &Input,
        grant: WorkUnits,
        missing: u64,
    ) -> Failure {
        let described = format!("{input:?}");
        let class = described
            .split(|c: char| !c.is_ascii_alphanumeric())
            .next()
            .unwrap_or_default();
        match self.events.emit(
            "core_work_grant_exceeded",
            json!({"details": {"input": class, "grant": grant.get(), "missing": missing}}),
        ) {
            Ok(()) => Failure::plain("core_work_grant_exceeded"),
            Err(error) => event_failure(error),
        }
    }

    /// What a receipt collection can do, as far as a refusal sees it: the
    /// collections applied (and recoveries), and the window's span and
    /// unconsumed entries. A refusal asks for maintenance only when it
    /// changed since the last refusal that asked.
    pub(super) fn collection_eligibility(&self) -> (u64, Option<(usize, usize)>) {
        (
            self.releases.receipts,
            self.owner
                .receipt_status()
                .map(|(_, span, unconsumed)| (span, unconsumed)),
        )
    }

    /// What deferred packets wait for may be there: they are tried again
    /// from the oldest. So may the room, the receipt or the effect slot a
    /// requested release waits for: its wake is asked for.
    pub(super) fn retry_deferred(&mut self) {
        // A route packet at the head waits for the live operations that change
        // the routes (record 0069, section 3): while there is one, its retry
        // would be refused again and spend a step of the drain, before the
        // answers that may end them. The answer to the last of them grants
        // the walk. A head that waits for a receipt waits for a collection.
        if !(self.owner.lifecycle_mutates_routes()
            && self
                .deferred_inputs
                .front()
                .is_some_and(Self::is_route_packet))
            && self.deferred_inputs.refusal().is_none_or(|park| {
                park.need.resource != Resource::ReceiptSlots || self.released(&park)
            })
        {
            self.deferred_inputs.retry();
        }
        if self.owner.release_wake_owed() {
            self.wake_requested_releases();
        }
    }

    /// A step the owner refused for want of capacity (cold): the input is
    /// handed back where what it waits for releases it. `Ok(false)` when
    /// nothing else of the step remains (a read of stored work that waits).
    #[cold]
    #[inline(never)]
    pub(super) fn step_needs_capacity(
        &mut self,
        input: Input,
        need: CapacityNeed,
        work_limit: WorkUnits,
        page_refused: bool,
        facts: &StepFacts,
        from_retry: bool,
    ) -> Result<bool, Failure> {
        if need.resource == Resource::Work {
            return Err(self.work_grant_exceeded(&input, work_limit, need.amount));
        }
        if page_refused && let Input::WorkAvailable { session } = input {
            self.page_read_refused(session, need)?;
            return Ok(false);
        }
        self.last_refusal = Some(need.resource);
        // No room for the answer of a lifecycle request: the disposition
        // of one takes it back.
        if need.resource == Resource::ResultSlots && need.wake == WakeCondition::ResourceReleased {
            self.lifecycle_room_waits = true;
            self.reply_room_waits = true;
        }
        // A full receipt window asks for the collection that
        // frees it (a store that keeps no receipts has none);
        // a packet asks for it where it is deferred. So does
        // a transition refused for result slots while the
        // control receipts are full (a rejected takeover's
        // follow-up close needs one).
        if ((need.resource == Resource::ReceiptSlots && !matches!(input, Input::Packet { .. }))
            || (need.resource == Resource::ResultSlots
                && need.wake == WakeCondition::ResultDelivered
                && self.owner.control_receipts_full()))
            && self.owner.receipt_status().is_some()
        {
            self.receipt_pressure_blocked = true;
            // Once per change of what a collection can do:
            // while the one outstanding is unanswered, the
            // maintenance is applied as nothing, and asked
            // again by each retry it allows, it would turn
            // the coordinator pass after pass.
            let eligibility = self.collection_eligibility();
            if self.maintenance_asked != Some(eligibility) {
                self.maintenance_asked = Some(eligibility);
                self.maintenance_needed = true;
            }
        }
        self.requeue_needing_capacity(input, need, facts.business, from_retry)?;
        #[cfg(test)]
        if facts.answer_effect.is_some() {
            self.check_reply_permits("refusal");
        }
        Ok(true)
    }

    /// An input the core handed back for want of capacity waits where it
    /// can be taken up again (cold: the pairs and bursts loads never wait).
    #[cold]
    #[inline(never)]
    pub(super) fn requeue_needing_capacity(
        &mut self,
        input: Input,
        need: CapacityNeed,
        business: Option<ConnectionGeneration>,
        from_retry: bool,
    ) -> Result<(), Failure> {
        if self.refused_to_a_sealed_generation(&input, from_retry) {
            return Ok(());
        }
        match input {
            // It needs no room and has all the work it asks for: it is wrong.
            Input::MessagesExpired { .. } => {
                return Err(Failure::plain("message_expiry_refused"));
            }
            packet @ Input::Packet { .. } => {
                return self.packet_needs_capacity(packet, need, business, from_retry);
            }
            other if Self::terminal_input(&other) => {
                if let Some(id) = Self::terminal_effect(&other) {
                    *self.terminal_effects.get_or_insert_default(id) += 1;
                }
                self.terminal_inputs.refuse_back(other);
            }
            // A member of a planned lifecycle set: it goes back to its key
            // with the members behind it, and no plan is made until an
            // answer of the store or a dispatch (ADR 0069).
            other if Self::lifecycle_input(&other) => self.lifecycle_member_refused(other, need)?,
            other if Self::closing_input(&other) => self.closing_inputs.refuse_back(other),
            // It keeps its place in the line.
            read @ Input::DiscoverWills if from_retry => {
                self.effects_awaited |= need.resource == Resource::EffectSlots;
                self.defer(read, need, true);
            }
            // A session end that was fenced goes again at this deadline. It waits
            // at the head: it has its turn before any further change of the
            // routes, and before more operations that change them.
            again @ Input::Deadline { token, .. }
                if need.wake == WakeCondition::ResultDelivered
                    && self.owner.end_kept_until(token) =>
            {
                self.defer(again, need, true);
            }
            other if self.maintenance_input(&other) => {
                self.control_inputs.refuse_back(other);
            }
            // Whatever it waits for: the lifecycle operations that keep
            // coming would take it first.
            page @ Input::WillPage { .. } => {
                self.effects_awaited |= need.resource == Resource::EffectSlots;
                self.defer_will_page(page);
            }
            // The acknowledgement waits at the head of its lane, and those
            // behind it wait for it: PUBRECs keep their reception order.
            other @ (Input::ObservedPuback { .. } | Input::ObservedQos2Ack { .. }) => {
                let park = self.park(need);
                self.ack_inputs.park_front(other, park);
            }
            // A result of the store keeps its place: the results queued
            // behind it are applied after it, as their commands were
            // submitted. Applied later, a publication's claim and its
            // acknowledgement would overtake those of an earlier one.
            result @ Input::StoreResult { .. } => {
                // Its own release takes it up (`park_released`): it grants
                // no retry to the deferred packets.
                let park = self.park(need);
                self.inputs.park_front(result, park);
            }
            // A fenced retained PUBLISH goes again at this deadline, and
            // waits where a PUBLISH waits for the same thing. At the head: it
            // has its turn before any further change of the routes.
            reissue @ Input::Deadline { token, .. }
                if need.wake == WakeCondition::ResultDelivered
                    && self.owner.retained_kept_until(token) =>
            {
                self.defer(reissue, need, true);
            }
            // No order among these: the input waits aside for its release.
            other => {
                if let Input::WorkAvailable { session } = &other {
                    self.queued_work_sessions.insert(*session);
                }
                let park = self.park(need);
                self.inputs.park_aside(other, park);
            }
        }
        Ok(())
    }

    /// The part of an input handed back for a connection whose generation is
    /// sealed. Whether nothing is left of it.
    ///
    /// A packet of a sealed generation is discarded, never deferred: no
    /// peer and no timer would wake it (I1). A fresh publication
    /// suppresses a later PUBREL of its identifier. A refused
    /// acknowledgement goes back to its lane, still undisposed.
    fn refused_to_a_sealed_generation(&mut self, input: &Input, from_retry: bool) -> bool {
        if !self.closing_generations.is_empty()
            && let Some(generation) = input_connection(input)
            && let Some(closing) = self.closing_generations.get(&generation)
        {
            if let Input::Packet {
                packet,
                ingress_order,
                ..
            } = input
            {
                if let InboundPacket::Publish {
                    packet_id: Some(id),
                    ..
                } = packet
                    && self.fresh_publication(closing.session, *id)
                {
                    self.closing_generations
                        .get_mut(&generation)
                        .expect("sealed")
                        .suppress(*id, *ingress_order);
                }
                if from_retry {
                    self.deferred_inputs.retry();
                }
                self.closes_may_settle();
                return true;
            }
            let closing = self
                .closing_generations
                .get_mut(&generation)
                .expect("sealed");
            // Taken and refused in one step: no settlement was read between.
            debug_assert!(!closing.settled.get(), "settled with an input refused");
            closing.undisposed_inputs += 1;
        }
        false
    }

    /// A packet handed back for want of capacity.
    fn packet_needs_capacity(
        &mut self,
        packet: Input,
        need: CapacityNeed,
        business: Option<ConnectionGeneration>,
        from_retry: bool,
    ) -> Result<(), Failure> {
        let Input::Packet { connection, .. } = packet else {
            unreachable!("matched by the caller");
        };
        match (need.wake, need.resource, business) {
            (WakeCondition::ResultDelivered, Resource::ReceiptSlots, _) => {
                self.receipts_are_full(from_retry)?;
                self.defer(packet, need, from_retry);
            }
            (WakeCondition::ResultDelivered, Resource::ResultSlots, _) => {
                self.defer(packet, need, from_retry);
            }
            // The effect box is emptied by the dispatch that
            // follows this pass. The packet waits for it in
            // order, behind nothing of its own connection.
            //
            // A deferred packet keeps its place in the lane, and
            // the lane admits a business packet only above its
            // control reserve: the packets that wait can never
            // take the places of those that release what the
            // box waits for. No count of them closes a
            // connection (record 0046).
            (WakeCondition::EffectAccepted, Resource::EffectSlots, _) => {
                self.effects_awaited = true;
                self.defer(packet, need, from_retry);
            }
            // Only a business packet waits: nothing of its connection passes
            // it, so no order changes.
            (WakeCondition::ResourceReleased | WakeCondition::WidePlaceFree, _, Some(key)) => {
                self.wait_for_credit(key, packet, need, from_retry);
            }
            (WakeCondition::ReceiversReady, _, _) => {
                self.waits_for_receivers(connection, packet);
                if from_retry {
                    self.wide_turn_ends(connection);
                }
            }
            _ => {
                // No transition applied and no effect was submitted for this packet.
                // Close its transport rather than reorder its positive acknowledgements.
                self.events
                    .emit(
                        "input_capacity_refused",
                        json!({
                            "connection": connection.get().to_string(),
                            "details": {
                                "accepted_command_rejected": false,
                                "resource": format!("{:?}",need.resource),
                                "wake": format!("{:?}",need.wake),
                            },
                        }),
                    )
                    .map_err(event_failure)?;
                self.close(connection, "input_capacity")?;
            }
        }
        Ok(())
    }

    /// The window of the receipts has no place for a publication: they are
    /// collected, and it is told once.
    fn receipts_are_full(&mut self, from_retry: bool) -> Result<(), Failure> {
        let was_blocked = self.receipt_pressure_blocked;
        self.receipt_pressure_blocked = true;
        self.maintenance_needed = true;
        if !was_blocked && !from_retry {
            let (span, holes) = self
                .owner
                .receipt_status()
                .map(|(_, s, h)| (s, h))
                .unwrap_or((0, 0));
            self.events
                .emit(
                    "receipt_window_pressure",
                    json!({
                        "details": {
                            "resource": "ReceiptSlots",
                            "code": "receipt_window_business_full",
                            "span": span,
                            "unconsumed_holes": holes,
                        },
                    }),
                )
                .map_err(event_failure)?;
        }
        Ok(())
    }

    /// A packet of the connection `key` waits for a wide place, or for a credit
    /// that an admission or an exchange in flight holds: the result of the
    /// store that ends it returns the credit and takes the deferred packets up
    /// again. The wait is bounded per connection (`CAPACITY_WAIT`).
    fn wait_for_credit(
        &mut self,
        key: ConnectionGeneration,
        packet: Input,
        need: CapacityNeed,
        from_retry: bool,
    ) {
        if let Some(peer) = self.peers.get_mut(&key) {
            let cold = peer.cold_mut();
            if cold.capacity_wait.is_none() {
                cold.capacity_wait = Some(crate::mono::now());
                self.capacity_waiters += 1;
            }
            self.peer_deadlines
                .arm(key, peer, self.started, self.progress_at);
            self.pending_peers.insert(key);
        }
        // An exchange that its client has forgotten has the identifier
        // of the packet: no PUBREL ends it. It ends at the next step,
        // and the packet waits for that like for any other.
        if need.resource == Resource::ExchangeSlots
            && let Some(end) = self.owner.replaced_by(&packet)
        {
            self.inputs.push_front(end);
        }
        if need.wake == WakeCondition::WidePlaceFree {
            self.step_aside(key, Some(packet));
            if from_retry {
                self.wide_turn_ends(key);
            }
        } else {
            self.defer(packet, need, from_retry);
        }
    }

    /// Queues the receipt maintenance owed once it is due
    /// (`maintenance_due`): at once if it is urgent, as when it would start
    /// a collection, else one tick after the last one.
    pub(super) fn schedule_maintenance(&mut self) {
        let now = self.clock_now();
        if self.maintenance_due(now).is_some_and(|due| due <= now) {
            self.control_inputs.push_back(Input::MaintainReceipts);
            self.maintenance_needed = false;
            self.last_maintenance_flush = now;
        }
    }
}
