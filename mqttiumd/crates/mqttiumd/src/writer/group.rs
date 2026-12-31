//! The commands that a pass commits together.

use super::*;

/// Whether `effect` is committed with those around it. A command that names
/// its receivers in the packed form is long: it is committed alone, once the
/// answers to what came before it have left.
pub(super) fn joins_a_group(effect: &Effect) -> bool {
    matches!(effect, Effect::Persist { command } if !command.recipe.get().is_wide())
}

/// Whether `request` is a command that [`joins_a_group`] keeps alone.
pub(super) fn is_wide_request(request: &Request) -> bool {
    matches!(request, Request::Effect(effect)
        if matches!(effect.effect(), Effect::Persist { command } if command.recipe.get().is_wide()))
}

/// Whether a group takes `request`, or the reads behind it.
pub(super) fn is_grouped(request: &Request) -> bool {
    matches!(request, Request::Effect(effect) if match effect.effect() {
        Effect::Persist { command } => !command.recipe.get().is_wide(),
        effect => matches!(effect, Effect::LoadWork { .. }),
    })
}

/// Runs the planted defect, then the seam of `BEFORE_GROUP_COMMIT`, if a
/// test set them: the seam comes after every chance the defect had to
/// publish.
#[cfg(test)]
fn before_group_commit(members: &[Member], lane: &mut OwnerLane) {
    if WRITER_MUTANT.with(std::cell::Cell::get) == Some(WriterMutant::AnswerBeforeCommit)
        && let Some(member) = members.first()
    {
        let early = Response::Store {
            effect: member.effect,
            operation: member.command.recipe.get().operation(),
            reply: StoreReply::Outcome(mqttiumd_contract::outcome::StoreOutcome::PendingOrUnknown),
            targets: Vec::new(),
        };
        #[cfg(feature = "model-trace")]
        let traced = trace_release(0, &early);
        if lane.rtx.try_send(early).is_ok() {
            #[cfg(feature = "model-trace")]
            crate::model_trace::emit(|| traced);
            lane.wake.wake();
        }
    }
    BEFORE_GROUP_COMMIT.with(|seam| {
        if let Some(seam) = seam.borrow_mut().as_mut() {
            seam(members);
        }
    });
}

#[cfg(not(test))]
#[inline(always)]
fn before_group_commit(_members: &[Member], _lane: &mut OwnerLane) {}

/// What a writer pass did, in the order it did it, for a test's seam
/// (`WRITER_STEPS`).
#[cfg_attr(not(all(test, feature = "test-hooks")), allow(dead_code))]
pub(crate) enum WriterStep<'a> {
    /// The store answered a group: what it committed is done, as the answer to
    /// each member says.
    Answered(&'a [Member]),
    /// The coordinator's `Stop` was taken: `Stopped` is queued.
    StopTaken,
}

/// Whether a test asked this thread's writer for groups of one command.
#[inline(always)]
pub(super) fn group_of_one_for_test() -> bool {
    #[cfg(test)]
    return GROUP_OF_ONE.with(std::cell::Cell::get);
    #[cfg(not(test))]
    false
}

#[cfg(test)]
pub(super) fn writer_step(step: WriterStep<'_>) {
    WRITER_STEPS.with(|seam| {
        if let Some(seam) = seam.borrow_mut().as_mut() {
            seam(step);
        }
    });
}

#[cfg(not(test))]
#[inline(always)]
pub(super) fn writer_step(_step: WriterStep<'_>) {}

/// The session commands of one pass, taken from the coordinator's control
/// lane: they are committed first in the group of the pass.
#[derive(Default)]
pub(super) struct SessionCommands {
    pub(super) commands: Vec<(EffectId, mqttiumd_contract::command::Command)>,
    /// Each command's permit, moved into its own answer.
    pub(super) permits: Vec<(EffectId, ReplyPermit)>,
    /// Whether a client still has a Will, asked by each CONNECT, behind a
    /// command that may install or remove that Will: answered after the
    /// commit. The answer may be newer than the question: a command behind
    /// it may have removed the Will. None can install one, because an open
    /// of the client waits for the answer.
    pub(super) questions: Vec<ControlRequest>,
}

impl SessionCommands {
    /// Takes `effect`, a session command, and what follows it in its lane
    /// until another kind of request, which stays staged there. Whether the
    /// lane was not seen empty.
    pub(super) fn take(
        &mut self,
        effect: OwnedEffect,
        permit: ReplyPermit,
        lane: &mut OwnerLane,
        limit: usize,
    ) -> bool {
        let mut left = false;
        let mut next = Some(ControlRequest::Lifecycle(effect, permit));
        while let Some(request) = next {
            match request {
                question @ ControlRequest::WillBarrier { .. } => self.questions.push(question),
                ControlRequest::Lifecycle(effect, permit) if joins_a_group(effect.effect()) => {
                    if let (effect, Effect::Persist { command }) = effect.into_parts() {
                        self.commands.push((effect, command));
                        self.permits.push((effect, permit));
                    }
                }
                other => {
                    lane.staged_control = Some(other);
                    left = true;
                    break;
                }
            }
            if self.commands.len() == limit || self.questions.len() == CONTROL_QUEUE {
                left = true;
                break;
            }
            next = match lane.crx.try_recv() {
                Ok(request) => Some(request),
                Err(ended) => {
                    left = matches!(ended, TryRecvError::Disconnected);
                    None
                }
            };
        }
        #[cfg(feature = "model-trace")]
        crate::model_trace::emit(|| {
            Some(trace_group_taken(self.commands.iter().map(
                |(_, command)| {
                    let recipe = command.recipe.get();
                    (recipe.operation(), trace_is_open(recipe))
                },
            )))
        });
        left
    }
}

/// One command of a group, the owner lane that submitted it, and the effect
/// carrying it.
pub(crate) struct Member {
    pub(super) effect: EffectId,
    pub(super) command: mqttiumd_contract::command::Command,
}

#[cfg(test)]
impl Member {
    /// Its command's operation.
    pub(crate) fn operation(&self) -> OperationId {
        self.command.recipe.get().operation()
    }

    /// Its command.
    pub(crate) fn command(&self) -> &mqttiumd_contract::command::Command {
        &self.command
    }
}

/// Presents `commands` to the store as one group (record 0045), and whether it
/// took it: the caller bounds a group, and an oversized one is applied one by
/// one. A store may commit a group in several parts; each command has its own
/// answer.
fn apply_together(
    store: &mut StoreBackend,
    commands: &[&mqttiumd_contract::command::Command],
) -> (Vec<mqttiumd_store_api::Applied>, bool) {
    if commands.is_empty() {
        return (Vec::new(), true);
    }
    #[cfg(test)]
    let unwritable = UNWRITABLE.with(std::cell::Cell::get).is_some_and(|wanted| {
        commands
            .iter()
            .any(|command| command.recipe.get().operation() == wanted)
    });
    #[cfg(test)]
    if unwritable {
        store.refuse_writes(true);
    }
    let applied = match store.apply_group(commands) {
        Ok(applied) => (applied, true),
        Err(_) => (
            commands
                .iter()
                .map(|command| store.apply(command))
                .collect(),
            false,
        ),
    };
    #[cfg(test)]
    if unwritable {
        store.refuse_writes(false);
    }
    applied
}

/// Commits the session commands of a pass and its ordinary commands together,
/// the session commands first, and queues each answer for its owner. No
/// answer exists before the commit returned.
///
/// A group that is not committed is presented again at once, the session
/// commands alone and then the others: a message that the store cannot write
/// does not hold the end of a session, which gives room back. A command that
/// was committed all the same is recognised by its identity.
pub(super) fn commit_pass(
    store: &mut StoreBackend,
    refusals: &mut Refusals,
    session: &mut SessionCommands,
    members: &[Member],
    events: &Events,
    cancel: &AtomicBool,
    lane: &mut OwnerLane,
) {
    #[cfg(test)]
    let withheld = lifecycle_withheld(&mut session.commands);
    #[cfg(test)]
    let (fault_withheld, fault_lost) = store_fault_lifecycle(&mut session.commands);
    // A test's planted fault: the member it withholds is not executed, the
    // one whose answer it loses is, both answered `PendingOrUnknown`.
    #[cfg(test)]
    let fault = store_fault_in(members.iter().map(|member| member.command.recipe.get()));
    let of_sessions = session.commands.len();
    #[cfg_attr(not(test), allow(unused_mut))]
    let mut commands: Vec<_> = session
        .commands
        .iter()
        .map(|(_, command)| command)
        .chain(members.iter().map(|member| &member.command))
        .collect();
    #[cfg(test)]
    if let Some((index, LifecycleFault::Withhold)) = fault {
        commands.remove(of_sessions + index);
    }
    let count = commands.len();
    if (count > 1 || !members.is_empty())
        && events
            .emit_with("store_group", || json!({"details":{"commands":count}}))
            .is_err()
    {
        cancel.store(true, Ordering::Relaxed);
    }
    if !members.is_empty() {
        #[cfg(feature = "model-trace")]
        crate::model_trace::emit(|| trace_group_formed(members));
        before_group_commit(members, lane);
        #[cfg(feature = "model-trace")]
        crate::model_trace::emit(|| trace_group_call("StoreCall"));
    }
    let (mut applied, mut together) = apply_together(store, &commands);
    // Whether others were presented with a session command, and with an
    // ordinary one.
    let mut shared = (together && count > 1, together && count > 1);
    if of_sessions > 0
        && count > of_sessions
        && applied
            .iter()
            .all(|applied| applied.unknown_cause().is_some())
    {
        let (alone, others) = commands.split_at(of_sessions);
        let (first, first_together) = apply_together(store, alone);
        let (second, second_together) = apply_together(store, others);
        applied = first;
        applied.extend(second);
        together = first_together && second_together;
        shared = (
            first_together && alone.len() > 1,
            second_together && others.len() > 1,
        );
    }
    let ordinary = applied.split_off(of_sessions);
    if !members.is_empty() {
        if together {
            #[cfg(feature = "model-trace")]
            crate::model_trace::emit(|| trace_group_returned(store, members, &ordinary));
            writer_step(WriterStep::Answered(members));
        } else {
            #[cfg(feature = "model-trace")]
            crate::model_trace::emit(|| trace_group_call("GroupAppliedApart"));
        }
    }

    let out = &mut lane.pending_control;
    let first = out.len();
    for ((effect, command), applied) in session.commands.iter().zip(&applied) {
        let recipe = command.recipe.get();
        out.push_back(ControlResponse::Lifecycle {
            effect: *effect,
            operation: recipe.operation(),
            reply: record_member(store, refusals, recipe, applied, shared.0, events, cancel),
            // `move_permits` moves the command's own permit in.
            permit: ReplyPermit::none(),
        });
    }
    #[cfg(feature = "model-trace")]
    if of_sessions > 0 {
        crate::model_trace::emit(|| {
            Some(trace_lifecycle_commit(
                store,
                session.commands.iter().map(|(_, command)| {
                    let recipe = command.recipe.get();
                    (recipe.operation(), trace_is_open(recipe))
                }),
                together,
            ))
        });
    }
    #[cfg(test)]
    {
        lifecycle_answered(store, &session.commands, withheld, out, events, cancel);
        store_fault_answered(
            &session.commands,
            fault_withheld,
            fault_lost,
            out,
            events,
            cancel,
        );
        lost_open_answers(&session.commands, out);
    }
    move_permits(&mut session.permits, out, first);

    let mut ordinary = ordinary.iter();
    #[cfg(test)]
    let fault = fault.map(|(index, fault)| (members[index].effect, fault));
    for member in members {
        let recipe = member.command.recipe.get();
        #[cfg(test)]
        if let Some((effect, fault)) = fault
            && effect == member.effect
        {
            let operation = recipe.operation();
            let kind = Some(CommandKind::of(recipe));
            if fault == LifecycleFault::LoseAnswer {
                let _ = ordinary.next();
            }
            record_undecided(events, cancel, operation, kind, WITHHELD, shared.1);
            lane.pending.push_back(Response::Store {
                effect: member.effect,
                operation,
                reply: StoreReply::Outcome(
                    mqttiumd_contract::outcome::StoreOutcome::PendingOrUnknown,
                ),
                targets: targets_of(recipe),
            });
            continue;
        }
        let Some(applied) = ordinary.next() else {
            break;
        };
        lane.pending.push_back(Response::Store {
            effect: member.effect,
            operation: recipe.operation(),
            reply: record_member(store, refusals, recipe, applied, shared.1, events, cancel),
            targets: targets_of(recipe),
        });
    }
}

/// Records what the store answered to one command of a group, and returns
/// that answer.
fn record_member(
    store: &StoreBackend,
    refusals: &mut Refusals,
    recipe: &Recipe,
    applied: &mqttiumd_store_api::Applied,
    group: bool,
    events: &Events,
    cancel: &AtomicBool,
) -> StoreReply {
    record_applied(recipe, applied, events, cancel);
    record_result(recipe, applied, events, cancel);
    refusals.count(|| Adds::of(recipe), applied, store, events, cancel);
    if let Some(cause) = applied.unknown_cause() {
        record_undecided(
            events,
            cancel,
            recipe.operation(),
            Some(CommandKind::of(recipe)),
            UndecidedCause::Store(cause),
            group,
        );
    }
    applied.reply()
}
