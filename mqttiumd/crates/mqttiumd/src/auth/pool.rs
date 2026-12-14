//! The workers that check credentials off the coordinator, and the lane
//! their verdicts come back by.

use mqttiumd_contract::ids::ConnectionGeneration;
use std::sync::mpsc::{Receiver, SyncSender, TryRecvError, TrySendError, sync_channel};

use crate::wake::Wake;

/// A worker's verdict on the credentials of one CONNECT.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Verdict {
    pub connection: ConnectionGeneration,
    pub accepted: bool,
}

/// The coordinator's end of the lane: `Runtime::drain_auth_results` reads it.
pub struct ResultLane {
    receiver: Receiver<Verdict>,
}

/// A worker's end of the lane: a verdict sent wakes the coordinator.
#[derive(Clone)]
pub struct ResultSender {
    sender: SyncSender<Verdict>,
    wake: Wake,
}

/// A bounded lane of `capacity` verdicts that wakes `wake` on each one.
#[must_use]
pub fn result_lane(capacity: usize, wake: Wake) -> (ResultSender, ResultLane) {
    let (sender, receiver) = sync_channel(capacity);
    (ResultSender { sender, wake }, ResultLane { receiver })
}

impl ResultSender {
    /// Hands a verdict to the coordinator and wakes it; a full lane hands
    /// the verdict back.
    pub fn send(&self, verdict: Verdict) -> Result<(), TrySendError<Verdict>> {
        self.sender.try_send(verdict)?;
        self.wake.wake();
        Ok(())
    }
}

impl ResultLane {
    /// The next verdict, if one is waiting.
    pub fn try_next(&self) -> Result<Option<Verdict>, TryRecvError> {
        match self.receiver.try_recv() {
            Ok(verdict) => Ok(Some(verdict)),
            Err(TryRecvError::Empty) => Ok(None),
            Err(disconnected) => Err(disconnected),
        }
    }
}
