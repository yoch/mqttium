//! SIGHUP, SIGUSR1, SIGUSR2 and SIGTERM sent to the process while the
//! executable's main thread blocks them, before a run routes the signals,
//! reach that run once it does: each asks for what it means and the last
//! stops the run. Its own process, without the test harness, so that every
//! thread blocks the signals as the executable's do.

use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use mqttiumd::signals::{Requests, block, install};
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
    // The signals wait, pending, before anything takes them.
    for signal in ["-HUP", "-USR1", "-USR2", "-TERM"] {
        send(signal);
    }
    let cancel = Arc::new(AtomicBool::new(false));
    let stop = StopWaiter::default();
    let asked = Requests::default();
    let _routed = install(&cancel, &stop, &asked).expect("routed");
    let taken = || {
        [
            ("SIGHUP", asked.reload.raised()),
            ("SIGUSR1", asked.save.raised()),
            ("SIGUSR2", asked.tree.raised()),
            ("SIGTERM", cancel.load(Ordering::SeqCst)),
        ]
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    while !taken().iter().all(|(_, taken)| *taken) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    for (signal, taken) in taken() {
        assert!(taken, "a {signal} pending before the route was lost");
    }
    println!("early_signal: ok");
}
