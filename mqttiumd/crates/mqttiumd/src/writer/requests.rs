//! What the coordinating thread asks of a writer, and what it is answered.

use super::*;

pub fn message_expiry_details(now: MessageTime, after: Option<ExpiryCursor>) -> serde_json::Value {
    let publication = |id: PublicationId| {
        format!(
            "{}/{}/{}/{}",
            id.incarnation().get(),
            id.epoch().get(),
            id.owner().get(),
            id.sequence().get()
        )
    };
    json!({
        "logical": now.logical.to_string(),
        "after": match after {
            None => String::new(),
            Some(ExpiryCursor::AfterPublication(id)) => publication(id),
            Some(ExpiryCursor::WithinPublication(id)) => {
                format!("{}/{}", publication(id.publication), id.index)
            }
        },
    })
}

#[derive(Clone, Debug)]
pub struct Session {
    pub id: SessionId,
    pub revision: Revision,
    pub client: SharedBytes,
    pub present: bool,
    pub expiry: SessionExpiry,
    pub opened_by: Option<OperationId>,
    pub detached: Option<Box<SessionDetachment>>,
}

pub struct Boot {
    pub grant: EpochGrant,
    pub sessions: BTreeMap<SharedBytes, Session>,
    pub collect_closed: bool,
    pub storage_mode: StorageMode,
    pub clock: Arc<BrokerClock>,
    pub civil: CivilClock,
    pub(crate) system_clock: bool,
    pub clock_anchor: SessionClockAnchor,
    /// The shares of its budget the store is over: that of this run is
    /// calculated from the machine, and lower than before, or this version
    /// counts more for each message.
    pub over_budget: Vec<OverLimit>,
    /// The messages that the store holds, one for each receiver, the Wills and
    /// the retained ones: more than the capacity of the run when it is lower
    /// than before, and the owner reads them all.
    pub stored_messages: u64,
}

pub enum Request {
    Recovery(Option<RecoveryCursor>),
    /// Per session, its durable QoS 1/2 obligations: the per-session queue
    /// bound's counts, read once after recovery.
    QueuedCounts,
    Session {
        request: u64,
        client: SharedBytes,
    },
    Effect(OwnedEffect),
    /// The reconcile event of a policy reload or of start-up. It travels
    /// on this ordinary lane, never on the control lane (which overtakes):
    /// every admission sent before it commits first.
    PolicyReconcile(Box<PolicyReconcile>),
    Stop,
}

/// One page of the reconcile event. The writer installs `policy` (its one
/// swap entry point, `swap_access`), then purges.
pub struct PolicyReconcile {
    /// The policy generation the event installs.
    pub generation: u64,
    /// The new snapshot.
    pub policy: mqttiumd_contract::access::SharedAccess,
    /// Whose queued, never-started deliveries are checked against
    /// `policy`: the narrowed principals, or every session at start-up.
    pub scope: PurgeScope,
    /// The cursor of the purge.
    pub after: Option<mqttiumd_contract::ids::DeliveryId>,
    /// Tests: this page answers `ReadError::Unavailable` after the swap and
    /// the purge's begin, before the store runs it (a deferred page).
    #[cfg(test)]
    pub defer: bool,
    /// Tests: the page's size in place of `POLICY_PURGE_PAGE_ROWS`.
    #[cfg(test)]
    pub page_rows: Option<usize>,
}

/// A reserved lane: maintenance never waits for a network/business slot.
pub enum ControlRequest {
    WillBarrier {
        connection: ConnectionGeneration,
        client: SharedBytes,
    },
    MessageExpiry {
        now: MessageTime,
        after: Option<ExpiryCursor>,
        limit: u32,
    },
    ClockCheckpoint {
        expected: SessionClockAnchor,
        reading: SessionClockReading,
    },
    /// A lifecycle command or resolution, with the permit
    /// reserved for its answer, which the answer carries.
    Lifecycle(OwnedEffect, ReplyPermit),
    /// A read of the Wills that are due ([`Effect::LoadWills`]). It keeps its
    /// place among the session commands: an Open sent before it, at an
    /// earlier instant, takes its Will back before the read finds it due.
    Wills {
        effect: EffectId,
        after: Option<OperationId>,
        limit: u32,
        now: u64,
    },
    /// Answered in the order of the control lane and touching no store:
    /// its answer follows every answer to a request queued before it.
    Barrier,
    Collect {
        effect: EffectId,
        collection: ReceiptCollection,
        /// Reserved for the answer, which carries it.
        permit: ReplyPermit,
    },
    Closed(ClosedReceiptCollection),
}

#[derive(Clone)]
pub enum ControlResponse {
    WillBarrier {
        connection: ConnectionGeneration,
        /// The Will that the client still has: of which session, and when it is
        /// to be published.
        result: Result<Option<(SessionId, WillState)>, Failure>,
    },
    MessageExpiryUnknown {
        now: MessageTime,
        after: Option<ExpiryCursor>,
    },
    /// The store refused the page for now (`ReadError::Unavailable`): a
    /// `log` store at the cap of its second segment while its checkpoint
    /// image is written, no room, or a file another connection holds. Nothing
    /// of the page is left; it is sent again later.
    MessageExpiryDeferred {
        now: MessageTime,
        after: Option<ExpiryCursor>,
    },
    /// The same for a clock checkpoint.
    ClockCheckpointDeferred {
        expected: SessionClockAnchor,
        reading: SessionClockReading,
    },
    MessageExpiry {
        now: MessageTime,
        after: Option<ExpiryCursor>,
        result: Result<Arc<mqttiumd_store_api::MessageExpirySweep>, Failure>,
    },
    ClockCheckpoint {
        expected: SessionClockAnchor,
        reading: SessionClockReading,
        result: Result<SessionClockAnchor, Failure>,
    },
    Lifecycle {
        effect: EffectId,
        operation: OperationId,
        reply: StoreReply,
        /// The request's permit: a copy of the answer carries none.
        permit: ReplyPermit,
    },
    Wills {
        effect: EffectId,
        result: Result<Arc<WillPage>, ReadError>,
    },
    Failed(Failure),
    Barrier,
    Collected {
        effect: EffectId,
        collection: ReceiptCollection,
        result: Result<ReceiptCollectionReply, Failure>,
        /// The request's permit: a copy of the answer carries none.
        permit: ReplyPermit,
    },
    Closed {
        collection: ClosedReceiptCollection,
        result: Result<ClosedReceiptReply, Failure>,
    },
}

pub enum Response {
    Recovery(Result<RecoveryPage, RecoveryRefused>),
    QueuedCounts(Result<Vec<mqttiumd_store_api::QueuedCount>, ReadError>),
    Session {
        request: u64,
        result: Result<Session, Failure>,
    },
    Store {
        effect: EffectId,
        operation: OperationId,
        reply: StoreReply,
        targets: Vec<SessionId>,
    },
    Work {
        effect: EffectId,
        session: SessionId,
        result: Result<WorkPage, ReadError>,
    },
    /// The answer to `Request::PolicyReconcile`: the evicted deliveries
    /// (the coordinator evicts them, releases their reservations and
    /// forwards them as expired) and the totals.
    PolicyReconcileDone {
        generation: u64,
        closed_sessions: u32,
        result: Result<PolicyPurgePage, ReadError>,
    },
    Stopped,
}

pub fn collection_details(collection: ReceiptCollection) -> serde_json::Value {
    let closure = collection.closure;
    json!({
        "incarnation": closure.origin.incarnation.get().to_string(),
        "epoch": closure.origin.epoch.get().to_string(),
        "owner": closure.origin.owner.get().to_string(),
        "through": closure.through.get().to_string(),
        "publication_through": closure.publication_through.get().to_string(),
        "payload_through": closure.payload_through.get().to_string(),
        "limit": collection.limit,
    })
}

pub fn returned_closure_details(
    details: &mut serde_json::Value,
    closure: mqttiumd_contract::receipts::ReceiptClosure,
) {
    details["returned_incarnation"] = json!(closure.origin.incarnation.get().to_string());
    details["returned_epoch"] = json!(closure.origin.epoch.get().to_string());
    details["returned_owner"] = json!(closure.origin.owner.get().to_string());
    details["returned_through"] = json!(closure.through.get().to_string());
    details["returned_publication_through"] = json!(closure.publication_through.get().to_string());
    details["returned_payload_through"] = json!(closure.payload_through.get().to_string());
}

/// The details of a `receipt_collection_result` record: built only when the
/// record is written.
pub(super) fn collection_result_details(
    effective: ReceiptCollection,
    collection: ReceiptCollection,
    effect: EffectId,
    result: &Result<ReceiptCollectionReply, Failure>,
) -> serde_json::Value {
    let mut details = collection_details(effective);
    details["requested_limit"] = json!(collection.limit);
    details["effect"] = json!(format!(
        "{}/{}/{}",
        effect.epoch.get(),
        effect.owner.get(),
        effect.sequence.get()
    ));
    match result {
        Ok(ReceiptCollectionReply::Applied {
            closure,
            removed,
            retained,
            more,
        }) => {
            returned_closure_details(&mut details, *closure);
            details["outcome"] = json!("Applied");
            details["removed"] = json!(removed);
            details["retained"] = json!(retained.to_string());
            details["more"] = json!(more);
        }
        Ok(ReceiptCollectionReply::PendingOrUnknown) => {
            details["outcome"] = json!("PendingOrUnknown")
        }
        Ok(ReceiptCollectionReply::Refused(reason)) => {
            details["outcome"] = json!("Refused");
            details["reason"] = json!(format!("{reason:?}"));
        }
        Err(failure) => {
            details["outcome"] = json!("ReadError");
            if let Some((cause, _)) = failure.read {
                details["cause"] = json!(cause.code());
            }
        }
    }
    details
}
