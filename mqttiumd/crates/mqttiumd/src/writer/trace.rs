//! What the trace checks of the models record of the writer (`model-trace`).

use super::*;

/// What the store holds of `operation`, read and nothing written
/// (`DurableStore::established`), for a trace record: `none` (absent, it
/// can still execute), `committed`, `refused`, `fenced`, or what the
/// trace check does not support.
pub(super) fn trace_receipt(store: &StoreBackend, operation: OperationId) -> &'static str {
    use mqttiumd_contract::outcome::{RejectReason, StoreOutcome};
    match store.established(operation) {
        Ok(None) => "none",
        Ok(Some(StoreOutcome::Committed(_))) => "committed",
        Ok(Some(StoreOutcome::RejectedCertain(RejectReason::Fenced))) => "fenced",
        Ok(Some(StoreOutcome::RejectedCertain(_))) => "refused",
        Ok(Some(_)) => "other",
        Err(_) => "unreadable",
    }
}

/// The sessions the store holds, read from its durable state: each its
/// client, its id and the operation that opened it, sorted by client.
pub(crate) fn trace_store_bindings(state: &mqttiumd_store_api::DurableState) -> serde_json::Value {
    let mut bindings: Vec<serde_json::Value> = state
        .sessions
        .iter()
        .map(|(id, session)| {
            crate::model_trace::binding(&session.client_id, *id, session.opened_by)
        })
        .collect();
    bindings.sort_by(|a, b| a[0].as_str().cmp(&b[0].as_str()));
    json!(bindings)
}

fn trace_store_clients(store: &StoreBackend) -> serde_json::Value {
    match store.snapshot() {
        Ok(state) => trace_store_bindings(&state),
        Err(error) => json!(error.code()),
    }
}

/// The session open the recipe is, if it is one.
pub(super) fn trace_is_open(recipe: &Recipe) -> bool {
    matches!(
        recipe,
        Recipe::SessionLifecycle(lifecycle) if matches!(
            lifecycle.action,
            SessionAction::Open { .. }
                | SessionAction::OpenAt { .. }
                | SessionAction::OpenWillAt { .. }
        )
    )
}

/// The record of a lifecycle commit the store answered, for the trace
/// check of `models/session-open-batch` (ADR 0072 §4): its members in lane
/// order, each one's durable receipt read from the store after the commit,
/// and the sessions the store holds. `GroupCommit` when the members are
/// session opens committed in one transaction; otherwise
/// `GroupCommitOther`, which that check does not support.
pub(super) fn trace_lifecycle_commit(
    store: &StoreBackend,
    members_of: impl Iterator<Item = (OperationId, bool)>,
    atomic: bool,
) -> crate::model_trace::Record {
    let mut opens = atomic;
    let mut members = Vec::new();
    let mut receipts = Vec::new();
    for (operation, open) in members_of {
        opens &= open;
        members.push(crate::model_trace::operation(operation));
        receipts.push(trace_receipt(store, operation));
    }
    let obs = json!({
        "members": members,
        "receipts": receipts,
        "store": trace_store_clients(store),
    });
    let label = if opens {
        "GroupCommit"
    } else {
        "GroupCommitOther"
    };
    crate::model_trace::Record::new(crate::model_trace::Actor::Writer, label, obs)
}

/// What the writer was asked on the coordinator's control lane, before the
/// store call, for a trace record: a lifecycle command (its operation and
/// whether it is a session open), or a resolution with the receipt the
/// store held before it.
#[derive(Clone, Copy)]
pub(super) enum TracedLifecycle {
    Persist(OperationId, bool),
    Resolve(OperationId, &'static str),
}

pub(super) fn trace_lifecycle_request(
    store: &StoreBackend,
    effect: &Effect,
) -> Option<TracedLifecycle> {
    match effect {
        Effect::Persist { command } => {
            let recipe = command.recipe.get();
            Some(TracedLifecycle::Persist(
                recipe.operation(),
                trace_is_open(recipe),
            ))
        }
        Effect::ResolveAndFence { operation } => Some(TracedLifecycle::Resolve(
            *operation,
            trace_receipt(store, *operation),
        )),
        _ => None,
    }
}

/// The record of the lifecycle commands the writer took from the
/// coordinator's control lane for one store call (`GroupTaken`), in lane
/// order, before any test fault takes one out: `GroupTakenOther` unless
/// they are session opens.
pub(super) fn trace_group_taken(
    members_of: impl Iterator<Item = (OperationId, bool)>,
) -> crate::model_trace::Record {
    let mut opens = true;
    let mut members = Vec::new();
    for (operation, open) in members_of {
        opens &= open;
        members.push(crate::model_trace::operation(operation));
    }
    let label = if opens {
        "GroupTaken"
    } else {
        "GroupTakenOther"
    };
    crate::model_trace::Record::new(
        crate::model_trace::Actor::Writer,
        label,
        json!({"members": members}),
    )
}

/// The record of an answer the coordinator's control lane took from the
/// writer, when it is one of a lifecycle command: emitted once the lane
/// accepted it, on its first try or a later one.
pub(super) fn trace_transfer(reply: &ControlResponse) -> Option<crate::model_trace::Record> {
    match reply {
        ControlResponse::Lifecycle {
            operation, reply, ..
        } => Some(trace_answer(*operation, reply)),
        _ => None,
    }
}

/// The record of an answer of a lifecycle command the writer hands to the
/// owner's lane (`Answer`), as it hands it: a lost answer reads unknown.
fn trace_answer(operation: OperationId, reply: &StoreReply) -> crate::model_trace::Record {
    use mqttiumd_contract::outcome::StoreOutcome;
    let reply = match reply {
        StoreReply::Outcome(StoreOutcome::Committed(_)) => "committed",
        StoreReply::Outcome(StoreOutcome::RejectedCertain(_)) => "refused",
        StoreReply::Outcome(StoreOutcome::PendingOrUnknown) => "unknown",
        _ => "other",
    };
    let obs = json!({"op": crate::model_trace::operation(operation), "reply": reply});
    crate::model_trace::Record::new(crate::model_trace::Actor::Writer, "Answer", obs)
}

/// The family of the group commit of the business lanes (MGroupCommit): its
/// sites record only in its own recordings, since every replay's writer
/// takes these paths.
const GROUP_COMMIT: &str = "group-commit";

/// The family of the records of a policy reload (MPolicyReload): the
/// coordinator's are in `runtime/reload/trace.rs`.
pub(crate) const POLICY_RELOAD: &str = "policy-reload";

/// A store answer as the group-commit records name it.
pub(super) fn trace_store_reply(reply: &StoreReply) -> &'static str {
    use mqttiumd_contract::outcome::StoreOutcome;
    match reply {
        StoreReply::Outcome(StoreOutcome::Committed(_)) => "committed",
        StoreReply::Outcome(StoreOutcome::RejectedCertain(_)) => "rejected",
        StoreReply::Outcome(StoreOutcome::PendingOrUnknown) => "unknown",
        _ => "other",
    }
}

/// The group the writer formed from its owner lanes (`GroupFormed`): each
/// member's owner lane, effect and operation, in member order.
pub(super) fn trace_group_formed(members: &[Member]) -> Option<crate::model_trace::Record> {
    if !crate::model_trace::recording(GROUP_COMMIT) {
        return None;
    }
    let members: Vec<serde_json::Value> = members
        .iter()
        .map(|member| {
            json!([
                0,
                crate::model_trace::effect(member.effect),
                crate::model_trace::operation(member.command.recipe.get().operation()),
            ])
        })
        .collect();
    Some(crate::model_trace::Record::new(
        crate::model_trace::Actor::Writer,
        "GroupFormed",
        json!({ "members": members }),
    ))
}

/// The store call of a group (`StoreCall`), or its refusal, after which the
/// members are applied one by one (`GroupAppliedApart`).
pub(super) fn trace_group_call(label: &'static str) -> Option<crate::model_trace::Record> {
    crate::model_trace::recording(GROUP_COMMIT).then(|| {
        crate::model_trace::Record::new(crate::model_trace::Actor::Writer, label, json!({}))
    })
}

/// What `apply_group` returned (`StoreReturned`): each member's answer and
/// whether it wrote, and its operation's receipt read back from the store.
pub(super) fn trace_group_returned(
    store: &StoreBackend,
    members: &[Member],
    applied: &[mqttiumd_store_api::Applied],
) -> Option<crate::model_trace::Record> {
    use mqttiumd_contract::outcome::StoreOutcome;
    if !crate::model_trace::recording(GROUP_COMMIT) {
        return None;
    }
    let answers: Vec<&str> = applied
        .iter()
        .map(|applied| trace_store_reply(&applied.reply()))
        .collect();
    let wrote: Vec<bool> = applied
        .iter()
        .map(mqttiumd_store_api::Applied::wrote)
        .collect();
    let receipts: Vec<&str> = members
        .iter()
        .map(
            |member| match store.established(member.command.recipe.get().operation()) {
                Ok(Some(StoreOutcome::Committed(_))) => "committed",
                Ok(Some(StoreOutcome::RejectedCertain(_))) => "rejected",
                Ok(None) => "none",
                Ok(Some(_)) => "other",
                Err(_) => "unreadable",
            },
        )
        .collect();
    Some(crate::model_trace::Record::new(
        crate::model_trace::Actor::Writer,
        "StoreReturned",
        json!({"answers": answers, "wrote": wrote, "receipts": receipts}),
    ))
}

/// The record of a reply the writer hands to owner lane `lane`
/// (`Release`); a reply that is not a store answer is `ReleaseOther`.
pub(super) fn trace_release(
    lane: usize,
    response: &Response,
) -> Option<crate::model_trace::Record> {
    if !crate::model_trace::recording(GROUP_COMMIT) {
        return None;
    }
    let (label, obs) = match response {
        Response::Store {
            effect,
            operation,
            reply,
            ..
        } => (
            "Release",
            json!({
                "lane": lane,
                "effect": crate::model_trace::effect(*effect),
                "op": crate::model_trace::operation(*operation),
                "reply": trace_store_reply(reply),
            }),
        ),
        _ => ("ReleaseOther", json!({ "lane": lane })),
    };
    Some(crate::model_trace::Record::new(
        crate::model_trace::Actor::Writer,
        label,
        obs,
    ))
}

/// The records of the replies waiting for owner lane `lane`, in order:
/// those the lane takes are emitted once it took them. In a recording of
/// a policy reload, the answers to its pages (`Deliver`).
pub(super) fn trace_releases(
    lane: usize,
    pending: &VecDeque<Response>,
) -> Vec<Option<crate::model_trace::Record>> {
    if crate::model_trace::recording(GROUP_COMMIT) {
        return pending
            .iter()
            .map(|response| trace_release(lane, response))
            .collect();
    }
    if !crate::model_trace::recording(POLICY_RELOAD) {
        return Vec::new();
    }
    pending
        .iter()
        .map(|response| match response {
            Response::PolicyReconcileDone { generation, .. } => Some(
                crate::model_trace::Record::new(
                    crate::model_trace::Actor::Writer,
                    "Deliver",
                    json!({ "g": generation }),
                )
                .family(POLICY_RELOAD)
                .send(crate::model_trace::Cause::Counted("answer")),
            ),
            _ => None,
        })
        .collect()
}

/// The writer's run of a page of a policy reconcile (`Exec`): the
/// generation of its request, whether it resumes after a cursor, what the
/// store answered (`deferred`, `more` or `done`), whether the page removed
/// a copy, and the store's claim fence after it.
pub(super) fn trace_page_run(
    store: &StoreBackend,
    reconcile: &PolicyReconcile,
    result: Result<&PolicyPurgePage, &ReadError>,
) -> Option<crate::model_trace::Record> {
    if !crate::model_trace::recording(POLICY_RELOAD) {
        return None;
    }
    let purging = match store {
        StoreBackend::Log(log) => Some(log.store().policy_purging()),
        StoreBackend::Volatile { .. } => None,
    };
    let (outcome, removed) = match result {
        Err(_) => ("deferred", false),
        Ok(page) if page.more => ("more", !page.removed.is_empty()),
        Ok(page) => ("done", !page.removed.is_empty()),
    };
    Some(
        crate::model_trace::Record::new(
            crate::model_trace::Actor::Writer,
            "Exec",
            json!({
                "g": reconcile.generation,
                "resumed": reconcile.after.is_some(),
                "outcome": outcome,
                "removed": removed,
                "purging": purging,
            }),
        )
        .family(POLICY_RELOAD)
        .recv(crate::model_trace::Cause::Counted("page")),
    )
}

/// The record of a lifecycle request the writer served alone: a commit of
/// one, or a resolution (`Resolve`) with the receipt before and after it,
/// the outcome replied and the sessions the store holds.
pub(super) fn trace_lifecycle_served(
    store: &StoreBackend,
    traced: Option<TracedLifecycle>,
    response: &Response,
) -> Option<crate::model_trace::Record> {
    use mqttiumd_contract::outcome::{RejectReason, StoreOutcome};
    match traced? {
        TracedLifecycle::Persist(operation, open) => Some(trace_lifecycle_commit(
            store,
            std::iter::once((operation, open)),
            true,
        )),
        TracedLifecycle::Resolve(operation, before) => {
            let outcome = match response {
                Response::Store { reply, .. } => match reply {
                    StoreReply::Outcome(StoreOutcome::Committed(_)) => "committed",
                    StoreReply::Outcome(StoreOutcome::RejectedCertain(RejectReason::Fenced)) => {
                        "fenced"
                    }
                    StoreReply::Outcome(StoreOutcome::RejectedCertain(_)) => "refused",
                    StoreReply::Outcome(StoreOutcome::PendingOrUnknown) => "unknown",
                    _ => "other",
                },
                _ => "other",
            };
            let obs = json!({
                "op": crate::model_trace::operation(operation),
                "before": before,
                "outcome": outcome,
                "after": trace_receipt(store, operation),
                "store": trace_store_clients(store),
            });
            Some(crate::model_trace::Record::new(
                crate::model_trace::Actor::Writer,
                "Resolve",
                obs,
            ))
        }
    }
}
