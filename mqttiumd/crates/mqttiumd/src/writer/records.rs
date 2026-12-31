//! What a writer says of the answers of its store, in the operation log.

use super::*;

pub fn recipe_kind(recipe: &Recipe) -> &'static str {
    CommandKind::of(recipe).name()
}

impl Teller {
    /// The moment a Will's publication is committed. It is written after its
    /// commit returned, for a command applied alone and for a member of a
    /// group.
    pub(super) fn applied(&self, recipe: &Recipe, applied: &Applied) {
        let id = recipe.operation();
        if CommandKind::of(recipe) == CommandKind::WillAdmission
            && applied.committed_now()
            && matches!(
                applied.reply(),
                StoreReply::Outcome(mqttiumd_contract::outcome::StoreOutcome::Committed(
                    mqttiumd_contract::outcome::CommitFacts::WillPublished { .. }
                ))
            )
            && let Some(ns) = crate::events::monotonic_ns()
        {
            self.tell("will_commit_observed", || {
                json!({"operation":operation(id),
            "details":{"monotonic_ns":ns.to_string(),"authority":"sqlite_commit_return"}})
            });
        }
    }

    /// The lifecycle records and the result record of one applied command.
    pub(super) fn result(&self, recipe: &Recipe, applied: &Applied) {
        let id = recipe.operation();
        if applied.committed_now() {
            use mqttiumd_contract::outcome::{CommitFacts, StoreOutcome};
            // Each record is built only when its kind is written.
            match (recipe.inner_publication(), applied.reply()) {
                (
                    Recipe::SessionLifecycle(change),
                    StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(_))),
                ) => match &change.action {
                    SessionAction::OpenWillAt {
                        will: Some(spec), ..
                    } => self.tell("will_installed", || {
                        json!({
                            "operation": operation(id),
                            "will": operation(id),
                            "details": {
                                "topic_bytes": spec.topic.len(),
                                "payload_bytes": spec.payload.len(),
                                "authority": "durable_open_commit",
                            },
                        })
                    }),
                    SessionAction::EndWill { guard, publish, .. } => {
                        self.tell("will_decided", || {
                            json!({
                                "operation": operation(id),
                                "will": guard.opened_by.map(operation),
                                "details": {
                                    "publish": publish,
                                    "session": guard.session.get().to_string(),
                                    "authority": "durable_end_commit",
                                },
                            })
                        })
                    }
                    _ => {}
                },
                (
                    recipe @ (Recipe::WillPublication(_) | Recipe::WideWill(_)),
                    StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::WillPublished {
                        will,
                        publication,
                    })),
                ) => {
                    let (targets, retained) = match recipe {
                        Recipe::WillPublication(value) => {
                            (value.targets.len(), value.live_retain.is_some())
                        }
                        Recipe::WideWill(value) => (value.message.targets.len(), value.retain),
                        _ => (0, false),
                    };
                    self.tell("will_admitted", || {
                    json!({
                        "operation": operation(id),
                        "will": operation(will),
                        "details": {
                            "publication": format!("{}/{}/{}/{}",publication.incarnation().get(),publication.epoch().get(),publication.owner().get(),publication.sequence().get()),
                            "targets": targets,
                            "retained": retained,
                            "authority": "durable_admission_commit",
                        },
                    })
                })
                }
                _ => {}
            }
        }
        self.tell("store_result", || {
            json!({
                "operation": operation(id),
                "command_kind": recipe_kind(recipe),
                "details": {
                    "committed_now": applied.committed_now(),
                    "wrote": applied.wrote(),
                    "outcome": outcome_name(applied.reply()),
                },
            })
        });
    }

    /// The ops-level record of an undecided answer: its operation, the kind of
    /// its command (`Resolve` for a resolution), why it is undecided and whether
    /// that attempt may have committed. The answers of one cause and one kind are
    /// bounded together (`Events::emit_undecided`).
    #[cold]
    #[inline(never)]
    pub(super) fn undecided(
        &self,
        id: OperationId,
        kind: CommandKind,
        cause: UndecidedCause,
        group: bool,
    ) {
        let fields = |suppressed: u64| {
            json!({
                "operation": operation(id),
                "command_kind": kind.name(),
                "details": {
                    "cause": cause.code(),
                    "attempt_may_have_committed": cause.attempt_may_have_committed(),
                    "group": group,
                    "suppressed": suppressed.to_string(),
                },
            })
        };
        let now = crate::mono::now();
        if self
            .events
            .emit_undecided(cause, kind, now, fields)
            .is_err()
        {
            self.stop();
        }
    }
}

/// The answer that says nothing of the command.
pub(super) const UNDECIDED: StoreReply =
    StoreReply::Outcome(mqttiumd_contract::outcome::StoreOutcome::PendingOrUnknown);

/// The cause a test hook gives when it withholds the store's answer and
/// answers `PendingOrUnknown` in its place.
#[cfg(any(test, feature = "test-hooks"))]
pub(super) const WITHHELD: UndecidedCause = UndecidedCause::Withheld;

pub(super) fn outcome_name(reply: StoreReply) -> &'static str {
    use mqttiumd_contract::outcome::StoreOutcome::*;
    match reply {
        StoreReply::Outcome(Committed(_)) => "Committed",
        StoreReply::Outcome(RejectedCertain(_)) => "RejectedCertain",
        StoreReply::Outcome(PendingOrUnknown) => "PendingOrUnknown",
        StoreReply::Outcome(RetiredOutcomeUnavailable) => "RetiredOutcomeUnavailable",
        StoreReply::Violation(_) => "Violation",
    }
}
