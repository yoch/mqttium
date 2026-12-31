//! What a test plants in a writer of its thread: the faults of its store, and where it looks in.

use super::*;

thread_local! {
    /// What a test does in `commit_pass` of its thread at the last
    /// point before the group's store call, given the group's members.
    pub(crate) static BEFORE_GROUP_COMMIT: std::cell::RefCell<Option<GroupCommitSeam>> =
        const { std::cell::RefCell::new(None) };
    /// How long a commit of the writer of its thread takes, for the pages that
    /// follow it, instead of the time it took.
    pub(crate) static COMMIT_TAKES: std::cell::Cell<Option<Duration>> =
        const { std::cell::Cell::new(None) };
    /// A command that the medium of this thread's durable store never takes:
    /// no commit that holds it succeeds.
    pub(crate) static UNWRITABLE: std::cell::Cell<Option<OperationId>> =
        const { std::cell::Cell::new(None) };
    /// A defect a test plants in the writer of its thread.
    pub(crate) static WRITER_MUTANT: std::cell::Cell<Option<WriterMutant>> =
        const { std::cell::Cell::new(None) };
}

/// What a test does before a group commit (`BEFORE_GROUP_COMMIT`).
pub(crate) type GroupCommitSeam = Box<dyn FnMut(&[Member])>;

/// Defects a test plants in its thread's writer (`WRITER_MUTANT`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum WriterMutant {
    /// Publishes an answer for the group's first member before the commit.
    AnswerBeforeCommit,
    /// Runs a page of a policy reconcile the store defers without raising
    /// the claim fence first.
    NoFenceOnDeferral,
}

thread_local! {
    /// What a test does at each step of `WriterStep` of its thread's
    /// writer, all in one sequence.
    pub(crate) static WRITER_STEPS: std::cell::RefCell<Option<WriterStepSeam>> =
        const { std::cell::RefCell::new(None) };
    /// A defect a test plants in its thread's writer: a pass that forms a
    /// group and takes the coordinator's `Stop` handles `Stop` first.
    pub(crate) static STOP_BEFORE_COMMIT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// A test's writer on this thread forms no group: every command is
    /// persisted alone, as with a hooks directory.
    pub(crate) static GROUP_OF_ONE: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

thread_local! {
    /// What a test does each time a pass hands one control answer to its
    /// owner: the owner reads its answers while the pass goes on.
    pub(crate) static CONTROL_ANSWERED: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
        const { std::cell::RefCell::new(None) };
}

/// A request the coordinator's start-up waits for the answer of, within its
/// start-up bound (`BEFORE_STARTUP_ANSWER`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum StartupAnswer {
    /// A page of the recovery.
    Recovery,
    /// The queued messages of each session.
    QueuedCounts,
    /// A page of the access policy's reconciliation.
    PolicyReconcile,
    /// The collection of the receipts of closed epochs.
    ClosedCollection,
    /// A collection of the run's own receipts: the first registers their
    /// empty prefix at start-up.
    ReceiptRegistration,
}

/// What a test does before a start-up answer (`BEFORE_STARTUP_ANSWER`).
pub(crate) type StartupAnswerSeam = Box<dyn FnMut(StartupAnswer)>;

thread_local! {
    /// What a test does on its thread's writer right before the writer
    /// answers a `StartupAnswer` request: it may hold the answer.
    pub(crate) static BEFORE_STARTUP_ANSWER: std::cell::RefCell<Option<StartupAnswerSeam>> =
        const { std::cell::RefCell::new(None) };
}

/// The writer is about to answer `answer` (`BEFORE_STARTUP_ANSWER`).
pub(super) fn before_startup_answer(answer: StartupAnswer) {
    BEFORE_STARTUP_ANSWER.with(|seam| {
        if let Some(seam) = seam.borrow_mut().as_mut() {
            seam(answer);
        }
    });
}

/// What a test does at each writer step (`WRITER_STEPS`).
pub(crate) type WriterStepSeam = Box<dyn FnMut(WriterStep<'_>)>;

/// A fault a test plants in the lifecycle group of its thread's writer.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum LifecycleFault {
    /// The group commits the open and its answer is lost before it is
    /// published: the owner reads `PendingOrUnknown`.
    LoseAnswer,
    /// The open is taken out of the group and not executed: the owner
    /// reads `PendingOrUnknown`.
    Withhold,
}

thread_local! {
    /// The fault of the next lifecycle group of more than one open of this
    /// thread's writer that holds the open of this client id.
    pub(crate) static LIFECYCLE_FAULT: std::cell::RefCell<Option<(LifecycleFault, Vec<u8>)>> =
        const { std::cell::RefCell::new(None) };
}

/// The client ids whose next session open a test has the store answer
/// `PendingOrUnknown` after executing it, whichever writer, thread or
/// path serves it: the answer is lost, a resolution reads it back.
pub(crate) static LOST_OPEN_ANSWERS: std::sync::Mutex<Vec<Vec<u8>>> =
    std::sync::Mutex::new(Vec::new());

/// Whether the answer of `recipe` is one a test has lost
/// (`LOST_OPEN_ANSWERS`), the mark taken.
pub(super) fn lost_open_answer(recipe: &Recipe) -> bool {
    let Some(client) = opened_client(recipe) else {
        return false;
    };
    let mut lost = LOST_OPEN_ANSWERS.lock().unwrap_or_else(|e| e.into_inner());
    match lost.iter().position(|marked| marked.as_slice() == client) {
        Some(index) => {
            lost.swap_remove(index);
            true
        }
        None => false,
    }
}

/// The answers of a lifecycle group's members a test has lost
/// (`LOST_OPEN_ANSWERS`): `PendingOrUnknown`.
pub(super) fn lost_open_answers(
    batch: &[(EffectId, mqttiumd_contract::command::Command)],
    out: &mut VecDeque<ControlResponse>,
) {
    use mqttiumd_contract::outcome::StoreOutcome;
    let Some(first) = out.len().checked_sub(batch.len()) else {
        return;
    };
    for (index, (_, command)) in batch.iter().enumerate() {
        if lost_open_answer(command.recipe.get())
            && let Some(ControlResponse::Lifecycle { reply, .. }) = out.get_mut(first + index)
        {
            *reply = StoreReply::Outcome(StoreOutcome::PendingOrUnknown);
        }
    }
}

/// A fault a test plants on the next store command of one kind of its
/// thread's writer (`STORE_FAULT`): its answer is lost after the commit
/// (`LoseAnswer`) or it is not executed (`Withhold`); either way the owner
/// reads `PendingOrUnknown`, and the next `late` resolutions of its
/// operation are answered `PendingOrUnknown` too, the store's own
/// resolution done.
#[derive(Clone, Debug)]
pub(crate) struct StoreFault {
    /// The kind of the command, as `store_fault_label` names it.
    pub(crate) label: String,
    pub(crate) fault: LifecycleFault,
    pub(crate) late: usize,
}

/// What a planted `StoreFault` did: the label of the command it took, its
/// operation, the fault, and each answer of a resolution of it.
#[derive(Clone, Debug)]
pub(crate) struct StoreFaultFired {
    pub(crate) label: &'static str,
    pub(crate) operation: OperationId,
    pub(crate) fault: LifecycleFault,
    pub(crate) resolutions: Vec<&'static str>,
    /// For a retained QoS 0 command, its topic and payload length: what
    /// ties the fault to its publication.
    pub(crate) retained0: Option<(Vec<u8>, u64)>,
}

thread_local! {
    /// The fault of the next store command of a kind of this thread's
    /// writer, in a business group, a lifecycle group or alone.
    pub(crate) static STORE_FAULT: std::cell::RefCell<Option<StoreFault>> =
        const { std::cell::RefCell::new(None) };
    /// The faults of `STORE_FAULT` that fired, with the resolutions of
    /// their operations, and how many resolutions are still to be lost.
    pub(crate) static STORE_FAULT_FIRED: std::cell::RefCell<Vec<(StoreFaultFired, usize)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// The kind of a store command as a `StoreFault` names it.
pub(crate) fn store_fault_label(recipe: &Recipe) -> &'static str {
    match recipe.inner_publication() {
        Recipe::ExpiringPublication(value) => match value.admission {
            mqttiumd_contract::message_expiry::ExpiringAdmission::Qos12(_)
            | mqttiumd_contract::message_expiry::ExpiringAdmission::WideQos12(_) => "admission",
            mqttiumd_contract::message_expiry::ExpiringAdmission::Qos0(_)
            | mqttiumd_contract::message_expiry::ExpiringAdmission::WideQos0(_) => "retained0",
        },
        other => store_fault_label_plain(other),
    }
}

/// The topic and payload length of a retained QoS 0 command.
fn store_fault_retained0(recipe: &Recipe) -> Option<(Vec<u8>, u64)> {
    let value = match recipe.inner_publication() {
        Recipe::RetainedQos0(value) => value,
        Recipe::ExpiringPublication(expiring) => match &expiring.admission {
            mqttiumd_contract::message_expiry::ExpiringAdmission::Qos0(value) => value,
            _ => return None,
        },
        _ => return None,
    };
    Some((value.topic.as_slice().to_vec(), value.payload.length.get()))
}

fn store_fault_label_plain(recipe: &Recipe) -> &'static str {
    match recipe {
        Recipe::AdmitPublication(_) => "admission",
        Recipe::ClaimedPublication(_) | Recipe::MultiClaimedPublication(_) => "admission-claimed",
        Recipe::RetainedPublication(_) => "retained",
        Recipe::WithClaims(_) => "with-claims",
        Recipe::RetainedQos0(_) => "retained0",
        Recipe::WillPublication(_) => "will",
        Recipe::SessionLifecycle(change) => match change.action {
            SessionAction::Open { .. }
            | SessionAction::OpenAt { .. }
            | SessionAction::OpenWillAt { .. } => "open",
            SessionAction::EndWill { .. } => "will-end",
            SessionAction::Detach { .. } => "detach",
            SessionAction::Expire { .. } => "expire",
            SessionAction::Close { .. } => "close",
        },
        Recipe::ReplayPage(_) => "replay-page",
        Recipe::ChangeSubscriptions(_) | Recipe::UpdateSubscriptions(_) => "subscriptions",
        Recipe::PreparePubrel(_) => "pubrel-ready",
        Recipe::ExpireDelivery(_) => "message-expire",
        Recipe::ReleaseInbound(_) => "release",
        Recipe::ClaimDelivery(_) => "claim",
        Recipe::FinishDelivery(_) => "finish",
        Recipe::ConsumeDelivery(_) => "consume",
        _ => "other",
    }
}

/// The index of the first command of `recipes` the planted `StoreFault`
/// names, the fault taken and recorded as fired.
pub(super) fn store_fault_in<'r>(
    recipes: impl Iterator<Item = &'r Recipe>,
) -> Option<(usize, LifecycleFault)> {
    STORE_FAULT.with(|planted| {
        let mut planted = planted.borrow_mut();
        let wanted = planted.as_ref()?.label.clone();
        let (index, recipe) = recipes
            .enumerate()
            .find(|(_, recipe)| store_fault_label(recipe) == wanted)?;
        let fault = planted.take()?;
        STORE_FAULT_FIRED.with(|fired| {
            fired.borrow_mut().push((
                StoreFaultFired {
                    label: store_fault_label(recipe),
                    operation: recipe.operation(),
                    fault: fault.fault,
                    resolutions: Vec::new(),
                    retained0: store_fault_retained0(recipe),
                },
                fault.late,
            ));
        });
        Some((index, fault.fault))
    })
}

/// The answer of a resolution of `operation`: lost while its planted
/// fault has resolutions left to lose, recorded either way.
pub(super) fn store_fault_resolution(operation: OperationId, reply: StoreReply) -> StoreReply {
    STORE_FAULT_FIRED.with(|fired| {
        let mut fired = fired.borrow_mut();
        let Some((record, late)) = fired.iter_mut().find(|(r, _)| r.operation == operation) else {
            return reply;
        };
        record.resolutions.push(outcome_name(reply));
        if *late > 0 {
            *late -= 1;
            record.resolutions.push("lost");
            return StoreReply::Outcome(mqttiumd_contract::outcome::StoreOutcome::PendingOrUnknown);
        }
        reply
    })
}

/// A lifecycle batch's member a planted `StoreFault` withholds, taken out
/// of the batch, or the index of the one whose answer it loses.
pub(super) fn store_fault_lifecycle(
    batch: &mut Vec<(EffectId, mqttiumd_contract::command::Command)>,
) -> (Option<Withheld>, Option<usize>) {
    match store_fault_in(batch.iter().map(|(_, command)| command.recipe.get())) {
        Some((index, LifecycleFault::Withhold)) => {
            let (effect, command) = batch.remove(index);
            (Some((index, effect, command)), None)
        }
        Some((index, LifecycleFault::LoseAnswer)) => (None, Some(index)),
        None => (None, None),
    }
}

/// After a lifecycle batch's answers: the answer of the member a planted
/// `StoreFault` loses is `PendingOrUnknown`, and a member it withheld is
/// answered so in its place; both are recorded undecided.
pub(super) fn store_fault_answered(
    batch: &[(EffectId, mqttiumd_contract::command::Command)],
    withheld: Option<Withheld>,
    lost: Option<usize>,
    out: &mut VecDeque<ControlResponse>,
    events: &Events,
    cancel: &AtomicBool,
) {
    use mqttiumd_contract::outcome::StoreOutcome;
    let first = out.len() - batch.len();
    if let Some((index, effect, command)) = withheld {
        let recipe = command.recipe.get();
        let kind = Some(CommandKind::of(recipe));
        record_undecided(events, cancel, recipe.operation(), kind, WITHHELD, true);
        out.insert(
            first + index,
            ControlResponse::Lifecycle {
                effect,
                operation: recipe.operation(),
                reply: StoreReply::Outcome(StoreOutcome::PendingOrUnknown),
                permit: ReplyPermit::none(),
            },
        );
    }
    if let Some(index) = lost {
        let recipe = batch[index].1.recipe.get();
        let kind = Some(CommandKind::of(recipe));
        record_undecided(events, cancel, recipe.operation(), kind, WITHHELD, true);
        if let Some(ControlResponse::Lifecycle { reply, .. }) = out.get_mut(first + index) {
            *reply = StoreReply::Outcome(StoreOutcome::PendingOrUnknown);
        }
    }
}

/// The client id of a session open, if `recipe` is one.
fn opened_client(recipe: &Recipe) -> Option<&[u8]> {
    match recipe {
        Recipe::SessionLifecycle(lifecycle) => match &lifecycle.action {
            SessionAction::Open { client_id, .. }
            | SessionAction::OpenAt { client_id, .. }
            | SessionAction::OpenWillAt { client_id, .. } => Some(client_id.as_slice()),
            _ => None,
        },
        _ => None,
    }
}

/// The member of a lifecycle group of more than one that a planted fault
/// names, the fault taken.
fn lifecycle_fault_in(
    batch: &[(EffectId, mqttiumd_contract::command::Command)],
    fault: LifecycleFault,
) -> Option<usize> {
    if batch.len() < 2 {
        return None;
    }
    LIFECYCLE_FAULT.with(|planted| {
        let mut planted = planted.borrow_mut();
        let (planted_fault, client) = planted.as_ref()?;
        if *planted_fault != fault {
            return None;
        }
        let index = batch
            .iter()
            .position(|(_, command)| opened_client(command.recipe.get()) == Some(client))?;
        *planted = None;
        Some(index)
    })
}

/// A member a `Withhold` fault takes out of the group before its store
/// call, with where it stood: it is not executed.
pub(super) type Withheld = (usize, EffectId, mqttiumd_contract::command::Command);

pub(super) fn lifecycle_withheld(
    batch: &mut Vec<(EffectId, mqttiumd_contract::command::Command)>,
) -> Option<Withheld> {
    let index = lifecycle_fault_in(batch, LifecycleFault::Withhold)?;
    let (effect, command) = batch.remove(index);
    Some((index, effect, command))
}

/// Between a lifecycle group's answers and their publication: the answer
/// of the member a `LoseAnswer` fault names is lost, and a withheld member
/// is answered in its place in the group; both read `PendingOrUnknown`
/// and are recorded undecided, as the direct writer's lost answers are.
/// A withheld member's answer is a trace record of its own (`Withheld`),
/// with the receipt the store holds of it: none.
pub(super) fn lifecycle_answered(
    store: &StoreBackend,
    batch: &[(EffectId, mqttiumd_contract::command::Command)],
    withheld: Option<Withheld>,
    out: &mut VecDeque<ControlResponse>,
    events: &Events,
    cancel: &AtomicBool,
) {
    use mqttiumd_contract::outcome::StoreOutcome;
    let first = out.len() - batch.len();
    if let Some((index, effect, command)) = withheld {
        let recipe = command.recipe.get();
        record_undecided(
            events,
            cancel,
            recipe.operation(),
            Some(CommandKind::of(recipe)),
            WITHHELD,
            true,
        );
        #[cfg(feature = "model-trace")]
        crate::model_trace::emit(|| {
            let obs = json!({
                "op": crate::model_trace::operation(recipe.operation()),
                "receipt": trace_receipt(store, recipe.operation()),
            });
            Some(crate::model_trace::Record::new(
                crate::model_trace::Actor::Writer,
                "Withheld",
                obs,
            ))
        });
        #[cfg(not(feature = "model-trace"))]
        let _ = store;
        out.insert(
            first + index,
            ControlResponse::Lifecycle {
                effect,
                operation: recipe.operation(),
                reply: StoreReply::Outcome(StoreOutcome::PendingOrUnknown),
                permit: ReplyPermit::none(),
            },
        );
        return;
    }
    let Some(index) = lifecycle_fault_in(batch, LifecycleFault::LoseAnswer) else {
        return;
    };
    let recipe = batch[index].1.recipe.get();
    record_undecided(
        events,
        cancel,
        recipe.operation(),
        Some(CommandKind::of(recipe)),
        WITHHELD,
        true,
    );
    if let Some(ControlResponse::Lifecycle { reply, .. }) = out.get_mut(first + index) {
        *reply = StoreReply::Outcome(StoreOutcome::PendingOrUnknown);
    }
}

/// Tests: the effect a business reply answers, if it answers one.
pub(super) fn answer_for_test(response: &Response) -> Option<EffectId> {
    match response {
        Response::Store { effect, .. } | Response::Work { effect, .. } => Some(*effect),
        Response::Recovery(_)
        | Response::QueuedCounts(_)
        | Response::Session { .. }
        | Response::PolicyReconcileDone { .. }
        | Response::Stopped => None,
    }
}

/// Tests: the effect a control reply answers, if it answers one.
pub(super) fn control_answer_for_test(reply: &ControlResponse) -> Option<EffectId> {
    match reply {
        ControlResponse::Lifecycle { effect, .. } => Some(*effect),
        _ => None,
    }
}
