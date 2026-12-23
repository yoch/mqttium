//! The state of an image, between the writer of the log and the threads it
//! starts: one reads it while the writer goes on, one frees it.
//!
//! The Loom harness of the crate `mqttiumd` compiles this file with Loom's
//! types: it takes them from the module above it.

use super::{Arc, JoinHandle, mpsc, thread};

/// Starts the thread that makes the image of `state`. It drops its share
/// before it sends what `image` gave, or ends without a result if `image`
/// panics: the writer, which keeps a share, then has the last one. `after`
/// ends the thread, with the image if nobody is there to take it.
pub(super) fn start<S, R>(
    state: &Arc<S>,
    image: impl FnOnce(&S) -> R + Send + 'static,
    after: impl FnOnce(Option<R>) + Send + 'static,
) -> std::io::Result<(JoinHandle<()>, mpsc::Receiver<R>)>
where
    S: Send + Sync + 'static,
    R: Send + 'static,
{
    let state = Arc::clone(state);
    let (result, done) = mpsc::channel();
    let worker = thread::Builder::new()
        .name("mqttiumd-log-checkpoint".to_owned())
        .spawn(move || {
            let image = image(&state);
            drop(state);
            let unsent = result.send(image).err();
            drop(result);
            after(unsent.map(|unsent| unsent.0));
        })?;
    Ok((worker, done))
}

/// Frees `state` on a thread of its own: it may hold millions of rows, and
/// the writer has messages to store. Without a thread, it is freed here.
pub(super) fn free<S>(state: Arc<S>) -> std::io::Result<JoinHandle<()>>
where
    S: Send + Sync + 'static,
{
    thread::Builder::new()
        .name("mqttiumd-log-free".to_owned())
        .spawn(move || drop(state))
}
