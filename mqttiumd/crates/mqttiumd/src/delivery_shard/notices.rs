//! A close is a terminal decision for one live connection generation. Reserving
//! its slot at attachment lets any shard report a close while the coordinator
//! is busy sending to another bounded lane. A fatal error has its own slot. The
//! room of a retained replay is given back at most once for each time it was
//! asked, so there is one at most for each session.
use super::ShardToCoord;
use crate::wake::Wake;
use crate::writer::Failure;
use mqttiumd_contract::ids::ConnectionGeneration;
use mqttiumd_store_api::progress::Progress;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};

#[derive(Default)]
struct State {
    /// True once this generation has requested its close. Keep the first
    /// reason, including while the coordinator flushes the DISCONNECT.
    requested: BTreeMap<ConnectionGeneration, bool>,
    /// Closes, and rooms given back.
    queued: Vec<ShardToCoord>,
    fatal: Option<Failure>,
}

pub(super) struct Notices {
    state: Mutex<State>,
    pending: AtomicBool,
    wake: Wake,
    /// What the shards completed since they stop, all of them together: the
    /// coordinator, which waits for them, looks at it.
    pub(super) ending: Progress,
}

impl Notices {
    pub(super) fn new(wake: Wake) -> Self {
        Self {
            state: Mutex::default(),
            pending: AtomicBool::new(false),
            wake,
            ending: Progress::default(),
        }
    }

    pub(super) fn wake_coordinator(&self) {
        self.wake.wake();
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn attach(&self, generation: ConnectionGeneration) {
        self.lock().requested.entry(generation).or_insert(false);
    }

    pub(super) fn detach(&self, generation: ConnectionGeneration) {
        let mut state = self.lock();
        if state.requested.remove(&generation) == Some(true) {
            state.queued.retain(|notice| {
                !matches!(notice,
                    ShardToCoord::CloseConnection { generation: g, .. } if *g == generation
                )
            });
        }
    }

    pub(super) fn publish(&self, notice: ShardToCoord) {
        let mut state = self.lock();
        match notice {
            ShardToCoord::CloseConnection { generation, .. } => {
                let Some(requested) = state.requested.get_mut(&generation) else {
                    return; // The peer has already closed.
                };
                if *requested {
                    return;
                }
                *requested = true;
                state.queued.push(notice);
            }
            ShardToCoord::ReplayRoom { .. } => state.queued.push(notice),
            ShardToCoord::Fatal(failure) => {
                state.fatal.get_or_insert(failure);
            }
        }
        self.pending.store(true, Ordering::Release);
        drop(state);
        self.wake.wake();
    }

    pub(super) fn drain_into(&self, out: &mut Vec<ShardToCoord>) -> Option<Failure> {
        if !self.pending.load(Ordering::Acquire) {
            return None;
        }
        let mut state = self.lock();
        out.append(&mut state.queued);
        self.pending.store(false, Ordering::Release);
        state.fatal.take()
    }
}
