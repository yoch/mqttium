//! A SIGHUP and a SIGTERM sent to the process while the executable's main
//! thread blocks them, before a run routes the signals, reach that run
//! once it does: the reload is asked for and the run stops. Its own
//! process, without the test harness, so that every thread blocks the
//! signals as the executable's do.

use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use mqttiumd::signals::{ReloadRequest, block, install};
use mqttiumd::wake::StopWaiter;

fn send(signal: &str) {
    let status = Command::new("kill")
        .args([signal, &std::process::id().to_string()])
        .status()
        .expect("kill");
    assert!(status.success(), "kill {signal}");
}

fn main() {
    block().expect("signal mask");
    // Both signals wait, pending, before anything takes them.
    send("-HUP");
    send("-TERM");
    let cancel = Arc::new(AtomicBool::new(false));
    let stop = StopWaiter::default();
    let reload = ReloadRequest::default();
    let _routed = install(&cancel, &stop, &reload).expect("routed");
    let deadline = Instant::now() + Duration::from_secs(5);
    while !(cancel.load(Ordering::SeqCst) && reload.raised()) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        reload.raised(),
        "a SIGHUP pending before the route was lost"
    );
    assert!(
        cancel.load(Ordering::SeqCst),
        "a SIGTERM pending before the route was lost"
    );
    println!("early_signal: ok");
}
