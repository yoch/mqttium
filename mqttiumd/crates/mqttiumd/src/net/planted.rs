//! The defects that a test plants in the frames that leave.

use super::*;

thread_local! {
    /// A defect a test plants in the transports its thread hands frames
    /// to: the next QoS 1 PUBLISH is written as a PINGRESP, with its
    /// correlation and its receipt, so the delivery is lost on the wire
    /// while reported written.
    pub(crate) static LOSE_NEXT_QOS1_PUBLISH: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// A defect a test plants in the same transports: every PUBLISH with
    /// RETAIN set, a retained message sent to a new subscription, is
    /// written as a PINGRESP: lost on the wire while reported written.
    pub(crate) static LOSE_RETAINED_PUBLISH: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// A defect a test plants in the same transports: every PUBLISH is
    /// written with its DUP flag cleared, a redelivery included.
    pub(crate) static CLEAR_DUP: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// A defect a test plants in the same transports: the first QoS 1
    /// PUBLISH is held back (a PINGRESP takes its place) and written just
    /// after the next one, once.
    pub(crate) static REORDER_QOS1: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// A defect a test plants in the same transports: a copy of the first
    /// QoS 1 PUBLISH is written after the next CONNACK, on whatever
    /// connection that is, once.
    pub(crate) static MISROUTE_QOS1: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// A defect a test plants in the same transports: the hand-over of a
    /// QoS 1 PUBLISH panics.
    pub(crate) static PANIC_ON_QOS1: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// A defect a test plants in the same transports: the first QoS 1
    /// PUBLISH is written twice in a row, once.
    pub(crate) static DOUBLE_QOS1: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// The PUBLISH `REORDER_QOS1` or `MISROUTE_QOS1` holds.
    pub(crate) static HELD_QOS1: std::cell::RefCell<Option<Vec<u8>>> =
        const { std::cell::RefCell::new(None) };
}

/// The whole bytes of `frame`.
fn whole_frame(frame: &Write) -> Vec<u8> {
    let mut bytes = frame.bytes.to_vec();
    if let Some(payload) = &frame.payload {
        bytes.extend_from_slice(payload.as_slice());
    }
    bytes
}

/// The planted `DOUBLE_QOS1`, `REORDER_QOS1`, `MISROUTE_QOS1` and
/// `PANIC_ON_QOS1`.
pub(super) fn misplace_qos1_publish(mut frame: Write) -> Write {
    let first = frame.bytes.first().copied().unwrap_or_default();
    let qos1_publish = first >> 4 == 3 && (first >> 1) & 3 == 1;
    if qos1_publish && PANIC_ON_QOS1.with(std::cell::Cell::get) {
        panic!("a planted panic at the hand-over of a QoS 1 PUBLISH");
    }
    if qos1_publish && DOUBLE_QOS1.with(|planted| planted.replace(false)) {
        let mut bytes = whole_frame(&frame);
        bytes.extend_from_within(..);
        frame.bytes = FrameBytes::from(bytes);
        frame.payload = None;
    }
    if qos1_publish && REORDER_QOS1.with(std::cell::Cell::get) {
        match HELD_QOS1.with(|held| held.borrow_mut().take()) {
            None => {
                HELD_QOS1.with(|held| *held.borrow_mut() = Some(whole_frame(&frame)));
                frame.bytes = FrameBytes::from(vec![0xd0, 0x00]);
                frame.payload = None;
            }
            Some(held) => {
                REORDER_QOS1.with(|planted| planted.set(false));
                let mut bytes = whole_frame(&frame);
                bytes.extend_from_slice(&held);
                frame.bytes = FrameBytes::from(bytes);
                frame.payload = None;
            }
        }
    }
    if MISROUTE_QOS1.with(std::cell::Cell::get) {
        let held = HELD_QOS1.with(|held| held.borrow().is_some());
        if qos1_publish && !held {
            HELD_QOS1.with(|held| *held.borrow_mut() = Some(whole_frame(&frame)));
        } else if first >> 4 == 2 && held {
            MISROUTE_QOS1.with(|planted| planted.set(false));
            let copy = HELD_QOS1
                .with(|held| held.borrow_mut().take())
                .unwrap_or_default();
            let mut bytes = whole_frame(&frame);
            bytes.extend_from_slice(&copy);
            frame.bytes = FrameBytes::from(bytes);
            frame.payload = None;
        }
    }
    frame
}

/// The planted `LOSE_NEXT_QOS1_PUBLISH`, taken once, `LOSE_RETAINED_PUBLISH`
/// and `CLEAR_DUP`.
pub(super) fn lose_qos1_publish(mut frame: Write) -> Write {
    let qos1_publish = frame
        .bytes
        .first()
        .is_some_and(|first| first >> 4 == 3 && (first >> 1) & 3 == 1);
    if qos1_publish && LOSE_NEXT_QOS1_PUBLISH.with(|planted| planted.replace(false)) {
        frame.bytes = FrameBytes::from(vec![0xd0, 0x00]);
        frame.payload = None;
    }
    let publish = frame.bytes.first().is_some_and(|first| first >> 4 == 3);
    if publish && frame.bytes[0] & 1 == 1 && LOSE_RETAINED_PUBLISH.with(std::cell::Cell::get) {
        frame.bytes = FrameBytes::from(vec![0xd0, 0x00]);
        frame.payload = None;
        return frame;
    }
    if publish && CLEAR_DUP.with(std::cell::Cell::get) {
        frame.bytes[0] &= !0x08;
    }
    frame
}
