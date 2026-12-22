//! The stop of a run waits for the boot-time timer's descriptor as for the
//! closing transports: a timer still held when the stop's bound passes
//! fails the stop, also when the timer was given up before the stop for a
//! failed arm.
use super::*;
use crate::runtime::session_deadlines::{PLANTED, Planted};

/// A detached session of `client` whose expiry is `seconds` away, its
/// connection closed.
fn detached(runtime: &mut Runtime<'_>, client: &[u8], seconds: u32) -> SessionId {
    let (generation, mut socket) = peer(runtime);
    let connect = codec::Connect {
        keep_alive: 0,
        expiry: SessionExpiry::After(seconds),
        ..connect_packet(client)
    };
    runtime.connect(generation, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut socket).0, 0x20, "CONNACK");
    let session = runtime.peers[&generation].session.unwrap();
    runtime.close(generation, "test_lost").unwrap();
    until(runtime, |r| {
        r.expiry_timers.contains_key(&session)
            && !r.owner.session_status().lifecycle_pending
            && r.closing_facts() == 0
            && r.lifecycle_inflight.is_empty()
    });
    session
}

/// The planted defect of the session deadlines, for this thread until
/// dropped.
struct Plant;

impl Plant {
    fn on(defect: Planted) -> Self {
        PLANTED.with(|planted| planted.set(defect));
        Self
    }
}

impl Drop for Plant {
    fn drop(&mut self) {
        PLANTED.with(|planted| planted.set(Planted::None));
    }
}

/// The failure code of the stop's release of transports and timer.
fn stop_code(runtime: &mut Runtime<'_>, bound: Duration) -> Result<(), &'static str> {
    let mut stop = StopWait::for_test(&runtime.events, bound);
    crate::runtime::start::release_at_stop(runtime, &mut stop).map_err(|failure| failure.code)
}

/// A boot-time timer whose task has not released it when the stop's
/// bound passes fails the stop, as a transport left unfinished does: the
/// caller's thread may still hold the descriptor. Released, the stop
/// succeeds.
#[test]
fn a_boot_timer_still_held_at_the_stop_fails_it() {
    with_runtime(128, |runtime, _| {
        detached(runtime, b"held-at-stop", 3600);
        runtime.turn_at(Instant::now()).unwrap();
        assert!(
            runtime.session_deadlines.boot_timer_left().is_some(),
            "no boot-time timer"
        );
        let held = runtime.session_deadlines.hold_boot_timer();
        let started = Instant::now();
        let stopped = stop_code(runtime, Duration::from_millis(100));
        assert!(started.elapsed() >= Duration::from_millis(100));
        assert_eq!(stopped, Err("boot_timer_shutdown_deadline"));
        drop(held);
        assert_eq!(stop_code(runtime, Duration::from_secs(5)), Ok(()));
        assert!(runtime.session_deadlines.boot_timer_released());
    });
}

/// A failed arm gives up the boot-time timer before the stop: its task
/// still holds the descriptor until it ends, and the stop waits for that
/// as for a timer it retires.
#[test]
fn a_boot_timer_given_up_for_a_failed_arm_is_waited_for_at_the_stop() {
    with_runtime(128, |runtime, _| {
        detached(runtime, b"armed-once", 3600);
        runtime.turn_at(Instant::now()).unwrap();
        let held = runtime.session_deadlines.hold_boot_timer();
        {
            let _plant = Plant::on(Planted::ArmFails);
            detached(runtime, b"arm-fails", 60);
            runtime.turn_at(Instant::now()).unwrap();
        }
        assert_eq!(
            runtime.session_deadlines.boot_timer_left(),
            None,
            "the timer was not given up"
        );
        assert!(
            !runtime.session_deadlines.boot_timer_released(),
            "a timer given up counts as released while its task holds it"
        );
        assert_eq!(
            stop_code(runtime, Duration::from_millis(100)),
            Err("boot_timer_shutdown_deadline")
        );
        drop(held);
        assert_eq!(stop_code(runtime, Duration::from_secs(5)), Ok(()));
    });
}

/// The last holder of the boot-time timer closes its descriptor in its
/// drop, after the count of holders has reached zero; the thread that
/// runs that drop, the reactor's or another, may be descheduled in
/// between. Paused there, the timer is not released and the stop fails at
/// its bound; let go, the descriptor is closed and the stop succeeds.
///
/// The coordinator's own hold may be the last one: the retire sets the
/// closing flag and signals the task before it drops its hold, and the
/// task may end and drop its own in between. That drop would pause the
/// thread that lets it go, so a third hold, dropped on a thread of its own
/// once the coordinator's is gone, keeps the last drop off this thread.
#[test]
fn a_boot_timer_whose_last_drop_is_paused_before_the_close_is_not_released() {
    with_runtime(128, |runtime, _| {
        detached(runtime, b"paused-drop", 3600);
        runtime.turn_at(Instant::now()).unwrap();
        let pause = LetGo(runtime.session_deadlines.pause_boot_timer_drop());
        let held = runtime.session_deadlines.hold_boot_timer();
        runtime.session_deadlines.retire_boot_timer();
        let holder = std::thread::spawn(move || drop(held));
        assert!(
            pause.0.reached(Duration::from_secs(5)),
            "the last hold's drop was not reached"
        );
        assert!(
            !runtime.session_deadlines.boot_timer_released(),
            "released with its descriptor still open"
        );
        assert_eq!(
            stop_code(runtime, Duration::from_millis(100)),
            Err("boot_timer_shutdown_deadline")
        );
        drop(pause);
        assert_eq!(stop_code(runtime, Duration::from_secs(5)), Ok(()));
        assert!(runtime.session_deadlines.boot_timer_released());
        holder.join().unwrap();
    });
}

/// Lets a paused drop go on when dropped, also when the case fails before
/// it does: the reactor thread that runs the drop is not left blocked.
struct LetGo(Arc<crate::runtime::session_deadlines::DropPause>);

impl Drop for LetGo {
    fn drop(&mut self) {
        self.0.release();
    }
}
