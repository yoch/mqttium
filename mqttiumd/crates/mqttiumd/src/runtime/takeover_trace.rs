//! The records of a take-over, for the check of its model.
use super::*;

impl Runtime<'_> {
    fn takeover_role(&self, generation: ConnectionGeneration) -> Option<&'static str> {
        let trace = self.takeover_trace.as_ref()?;
        if generation == trace.old {
            Some("old")
        } else if generation == trace.new {
            Some("new")
        } else {
            None
        }
    }

    fn takeover_record(action: &'static str, obs: serde_json::Value) -> crate::model_trace::Record {
        crate::model_trace::Record::new(crate::model_trace::Actor::Thread, action, obs)
    }

    /// A step of the core on `generation`, if it is one of the run's.
    pub(super) fn trace_takeover(
        &self,
        generation: ConnectionGeneration,
        action: &'static str,
        mut obs: serde_json::Value,
    ) {
        let Some(role) = self.takeover_role(generation) else {
            return;
        };
        obs["conn"] = role.into();
        crate::model_trace::emit_in("takeover-core", || Self::takeover_record(action, obs));
    }

    /// The index of `generation` in the run, the old connection's 0.
    fn takeover_index(&self, generation: ConnectionGeneration) -> Option<usize> {
        match self.takeover_role(generation)? {
            "old" => Some(0),
            _ => Some(1),
        }
    }

    /// A Failed queued for a frame of a connection whose peer
    /// `finish_close` removed and whose close it has not queued yet: one
    /// frame the close fails.
    pub(super) fn trace_close_failed(&mut self, effect: EffectId, connection: ConnectionKey) {
        if let Some(index) = self.takeover_index(connection.generation)
            && let Some(trace) = self.takeover_trace.as_mut()
            && trace.handles[index].removed()
        {
            trace.failed.push(takeover_frame(effect, connection));
        }
    }

    /// `finish_close` queued the close of `generation` after it removed
    /// its peer: the frames it failed, and whether the retiring pass's load
    /// of the task's `finished` returned true before. A ConnectionClosed queued without
    /// that removal is not this step and records nothing.
    pub(super) fn trace_finish_close(&mut self, generation: ConnectionGeneration) {
        let Some(index) = self.takeover_index(generation) else {
            return;
        };
        let Some(trace) = self.takeover_trace.as_mut() else {
            return;
        };
        if !trace.handles[index].take_removed() {
            return;
        }
        let failed = std::mem::take(&mut trace.failed);
        let seen = trace.seen[index];
        self.trace_takeover(
            generation,
            "FinishClose",
            serde_json::json!({ "failed": failed, "seen": seen }),
        );
    }

    /// The retiring pass's load of `generation`'s `finished` returned
    /// true: the first time, a record that receives the task's flag.
    pub(super) fn trace_seen_finished(&mut self, generation: ConnectionGeneration) {
        let Some(index) = self.takeover_index(generation) else {
            return;
        };
        let Some(trace) = self.takeover_trace.as_mut() else {
            return;
        };
        if std::mem::replace(&mut trace.seen[index], true) {
            return;
        }
        let role = if index == 0 { "old" } else { "new" };
        crate::model_trace::emit_in("takeover-core", || {
            Self::takeover_record(
                "Finished",
                serde_json::json!({ "conn": role, "finished": true }),
            )
            .recv(crate::model_trace::Cause::Named(format!("finished:{role}")))
        });
    }

    /// The core applied a receipt of a frame of `connection`.
    pub(super) fn trace_collect(
        &self,
        effect: EffectId,
        connection: ConnectionKey,
        kind: &'static str,
    ) {
        let frame = takeover_frame(effect, connection);
        self.trace_takeover(
            connection.generation,
            "Collect",
            serde_json::json!({ "receipt": [frame, kind] }),
        );
    }

    /// The Will barrier of `connection`'s open was sent: its open began.
    pub(super) fn trace_open_new(&self, connection: ConnectionGeneration) {
        let Some(trace) = self.takeover_trace.as_ref() else {
            return;
        };
        if connection == trace.new {
            self.trace_takeover(
                connection,
                "OpenNew",
                serde_json::json!({ "old_present": self.peers.contains_key(&trace.old) }),
            );
        }
    }

    pub(super) fn takeover_input(&self, input: &Input) -> Option<TakeoverInput> {
        match input {
            Input::FrameResult {
                effect,
                connection,
                progress,
            } => {
                // Expired is not a step of MTakeoverInFlight.
                let kind = match progress {
                    FrameProgress::Written { .. } => "Complete",
                    FrameProgress::Failed => "Failed",
                    FrameProgress::Expired => return None,
                };
                Some(TakeoverInput::Frame(
                    self.takeover_role(connection.generation)?,
                    *effect,
                    *connection,
                    kind,
                ))
            }
            Input::ConnectionClosed { connection } => {
                Some(TakeoverInput::Closed(self.takeover_role(*connection)?))
            }
            _ => None,
        }
    }

    /// The owner applied an input: the record of a result or a close of
    /// the run's generations, and the open, when the session's binding
    /// became the new generation; each with the binding after the step.
    pub(super) fn trace_owner_takeover(&mut self, input: Option<TakeoverInput>) {
        let Some((session, old, new, previous)) = self
            .takeover_trace
            .as_ref()
            .map(|trace| (trace.session, trace.old, trace.new, trace.bound))
        else {
            return;
        };
        let bound = self.owner.connection_of(session);
        let role = |generation: Option<ConnectionGeneration>| match generation {
            Some(g) if g == old => "old",
            Some(g) if g == new => "new",
            Some(_) => "other",
            None => "none",
        };
        match input {
            Some(TakeoverInput::Frame(conn, effect, key, kind)) => {
                crate::model_trace::emit_in("takeover-core", || {
                    Self::takeover_record(
                        "OwnerFrame",
                        serde_json::json!({
                            "conn": conn,
                            "frame": format!(
                                "{}@{}:{}",
                                crate::model_trace::effect(effect),
                                key.session.get(),
                                key.generation.get()
                            ),
                            "kind": kind,
                            "bound": role(bound),
                        }),
                    )
                });
            }
            Some(TakeoverInput::Closed(conn)) => {
                crate::model_trace::emit_in("takeover-core", || {
                    Self::takeover_record(
                        "OwnerClosed",
                        serde_json::json!({ "conn": conn, "bound": role(bound) }),
                    )
                });
            }
            None => {
                if bound == Some(new) && previous != bound {
                    crate::model_trace::emit_in("takeover-core", || {
                        Self::takeover_record("OwnerOpen", serde_json::json!({ "bound": "new" }))
                    });
                }
            }
        }
        if let Some(trace) = self.takeover_trace.as_mut() {
            trace.bound = bound;
        }
    }
}
