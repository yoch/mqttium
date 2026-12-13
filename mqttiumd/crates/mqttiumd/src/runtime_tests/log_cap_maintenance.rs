//! Maintenance requests (the session-clock checkpoint, the message-expiry
//! sweep) that a `log` store refuses at the cap of its second segment
//! while the checkpoint image is written: a temporary refusal, never a
//! failure that ends the coordinator; the same broker completes the work
//! once the image is written.
use super::*;

/// A retained publication on `t` that expires one second after it is
/// observed.
const EXPIRING_RETAINED: [u8; 10] = [0, 1, b't', 5, 2, 0, 0, 0, 1, b'v'];

/// How long the work may take to complete once the worker is released.
const RELEASED: Duration = Duration::from_secs(30);

/// Submits a clock checkpoint as the coordinator does, and applies its
/// answer. `true` when it advanced the anchor.
fn clock_checkpoint(runtime: &mut Runtime<'_>) -> bool {
    let reading = runtime.clock.read().unwrap();
    runtime.clock_checkpoint = Some((reading, Instant::now()));
    runtime
        .writer
        .threaded_mut()
        .control_sender
        .send(ControlRequest::ClockCheckpoint {
            expected: runtime.clock_anchor,
            reading,
        })
        .unwrap();
    let reply = next_control_reply(runtime);
    let done = matches!(
        &reply,
        ControlResponse::ClockCheckpoint { result: Ok(_), .. }
    );
    runtime
        .apply_control_response(reply)
        .expect("the coordinator goes on after a clock checkpoint at the cap");
    done
}

/// Submits a message-expiry page as the coordinator does, and applies its
/// answer. `true` when the sweep removed the retained value.
fn sweep(runtime: &mut Runtime<'_>) -> bool {
    runtime.message_expiry_request = None;
    runtime.message_expiry_retry = false;
    runtime.message_expiry_input = None;
    runtime.message_expiry_scan = Instant::now() - Duration::from_millis(101);
    runtime.expire_messages().unwrap();
    if runtime.message_expiry_request.is_none() {
        return false;
    }
    let reply = next_control_reply(runtime);
    let done = matches!(
        &reply,
        ControlResponse::MessageExpiry { result: Ok(sweep), .. } if sweep.retained_removed > 0
    );
    runtime
        .apply_control_response(reply)
        .expect("the coordinator goes on after a sweep at the cap");
    done
}

#[test]
fn maintenance_refused_at_the_log_cap_is_completed_by_the_same_broker() {
    let controls = Directory::new();
    std::fs::write(controls.0.join("log-checkpoint-bytes"), b"0").unwrap();
    let hold = controls.0.join("hold-log-image");
    with_runtime_layout(
        128,
        TestWriter::Log,
        // A hooks directory runs a `log` store only with log pause points:
        // this one acts only on a Will's end, which this test has none of.
        Hooks {
            directory: Some(controls.0.clone()),
            pause: vec!["log.will.end.before_append".to_owned()],
        },
        |runtime, _directory| {
            let (generation, mut socket) = peer(runtime);
            let connect = codec::Connect {
                keep_alive: 0,
                ..connect_packet(b"cap-maintenance")
            };
            runtime.connect(generation, connect).unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            assert_eq!(read_frame(&mut socket).0, 0x20);
            runtime
                .packet(generation, 0x31, EXPIRING_RETAINED.to_vec())
                .unwrap();
            until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
            // From here every image worker that starts is held: the clock
            // checkpoints fill the second segment to its cap, and the next
            // is refused. A worker started before the hold may be the one
            // refused for (slow, not held): after a pause that ends it and
            // lets the retained value expire, the cap is reached again,
            // with a held worker this time.
            std::fs::write(&hold, b"").unwrap();
            let reach_the_cap = |runtime: &mut Runtime<'_>| {
                for _ in 0..8 {
                    if !clock_checkpoint(runtime) {
                        return;
                    }
                }
                panic!("a clock checkpoint reaches the cap");
            };
            reach_the_cap(runtime);
            std::thread::sleep(Duration::from_millis(1200));
            reach_the_cap(runtime);
            // The retained value expired; its sweep needs a frame.
            assert!(!sweep(runtime), "the sweep at the cap is refused");
            std::fs::remove_file(&hold).unwrap();
            let deadline = Instant::now() + RELEASED;
            while !clock_checkpoint(runtime) {
                assert!(Instant::now() < deadline, "the clock checkpoint completes");
                std::thread::sleep(Duration::from_millis(20));
            }
            while !sweep(runtime) {
                assert!(Instant::now() < deadline, "the sweep completes");
                std::thread::sleep(Duration::from_millis(20));
            }
        },
    );
}
