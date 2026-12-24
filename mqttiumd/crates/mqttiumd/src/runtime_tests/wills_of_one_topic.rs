//! Two clients die, each with a retained Will on the same topic. The store and
//! the receivers, at any QoS, end on the same value. On the real writer and
//! SQLite store.
use super::fenced_will::pending_will;
use super::open_resolution::withheld_will_answer;
use super::qos0_order::{TOPIC, client, payloads, subscribe};
use super::*;
use mqttiumd_contract::packet::Qos;
use mqttiumd_core::owner::WillDeferredReason;

/// The Wills "a", then "b", come due together.
struct Wills<'a, 'r> {
    runtime: &'a mut Runtime<'r>,
    /// At QoS 0, 1 and 2.
    receivers: Vec<TcpStream>,
}

impl Wills<'_, '_> {
    /// `test` before the first of them is read.
    fn of_one_topic(test: impl FnOnce(&mut Wills<'_, '_>)) {
        with_runtime(128, |runtime, _| {
            let mut receivers = Vec::new();
            for (qos, name) in [b"at-0", b"at-1", b"at-2"].into_iter().enumerate() {
                let (connection, socket) = client(runtime, name, 8);
                subscribe(runtime, connection, TOPIC, qos as u8);
                qos0_order::settle(runtime);
                receivers.push(socket);
            }
            let lost: Vec<_> = [b"a", b"b"]
                .map(|name| {
                    let (connection, mut socket) = peer(runtime);
                    let mut connect = will_connect(name, SessionExpiry::OnDisconnect);
                    connect.keep_alive = 0;
                    let will = connect.will.as_mut().unwrap();
                    will.retain = true;
                    will.qos = Qos::ExactlyOnce;
                    will.topic = SharedBytes::copy_from(&[TOPIC], 1).unwrap();
                    will.payload = SharedBytes::copy_from(name, 1).unwrap();
                    runtime.connect(connection, connect).unwrap();
                    until(runtime, |r| r.session_requests.is_empty());
                    assert_eq!(read_frame(&mut socket).0, 0x20);
                    (connection, socket)
                })
                .into();
            runtime.hold_will_page = true;
            for (connection, _) in &lost {
                runtime.close(*connection, "test_close").unwrap();
            }
            until(runtime, |r| {
                !r.held_results.is_empty() && r.lifecycle_inflight.is_empty()
            });
            test(&mut Wills { runtime, receivers });
        });
    }

    /// The first Will goes to the store.
    fn go(&mut self) {
        let page = self.runtime.held_results.pop().expect("the first Will");
        self.runtime.queue(page).unwrap();
        self.runtime.drain_inputs().unwrap();
    }

    /// The first Will goes, and the store does not execute its command: the
    /// owner is told `outcome`, or the answer of the store without one.
    fn go_for_nothing(&mut self, outcome: Option<StoreOutcome>) {
        self.runtime.hold_effects = true;
        self.go();
        let (effect, operation) = pending_will(self.runtime).expect("the command of the Will");
        let fence = ControlRequest::Lifecycle(
            OwnedEffect::new(effect, Effect::ResolveAndFence { operation }),
            crate::writer::ReplyPermit::none(),
        );
        assert!(self.runtime.writer.try_send_control(fence).is_ok());
        let answer = next_control_reply(self.runtime);
        assert!(matches!(answer, ControlResponse::Lifecycle { .. }));
        self.runtime.hold_effects = false;
        let (effect, operation, reply) = withheld_will_answer(self.runtime, |_| true);
        let reply = outcome.map_or(reply, StoreReply::Outcome);
        let answer = Input::StoreResult {
            effect,
            operation,
            reply,
        };
        self.runtime.queue(answer).unwrap();
        self.runtime.drain_inputs().unwrap();
    }

    fn ends(&mut self, token: DeadlineToken) {
        let now = LogicalTime::new(0);
        self.runtime.queue(Input::Deadline { token, now }).unwrap();
    }

    /// Each receiver gets `wills`, in this order.
    fn given(&mut self, wills: &str) {
        for (qos, socket) in self.receivers.iter_mut().enumerate() {
            let had = payloads(self.runtime, socket, wills.len(), false);
            assert_eq!(had, wills, "at QoS {qos}");
        }
    }

    /// A client that subscribes now gets `value`.
    fn stored(&mut self, value: &str) {
        let (late, mut reading) = client(self.runtime, b"late", 8);
        subscribe(self.runtime, late, TOPIC, 0);
        assert_eq!(payloads(self.runtime, &mut reading, 1, false), value);
    }
}

#[test]
fn everyone_ends_on_the_second_will_of_a_topic() {
    Wills::of_one_topic(|wills| {
        wills.go();
        wills.given("ab");
        wills.stored("b");
    });
}

/// The outcome of the first is unknown, and the store had not executed it. The
/// second waits for that: the first, sent again, does not come over it.
#[test]
fn a_will_of_unknown_outcome_does_not_come_back_over_the_next_one() {
    Wills::of_one_topic(|wills| {
        wills.go_for_nothing(Some(StoreOutcome::PendingOrUnknown));
        until(wills.runtime, |r| {
            matches!(
                r.owner.will_status().deferred,
                Some((_, WillDeferredReason::Topic))
            )
        });
        let (_, token) = wills.runtime.owner.will_dispatch().expect("the first Will");
        wills.ends(token);
        wills.given("ab");
        wills.stored("b");
    });
}

/// The store refuses the first, as for want of room. The second does not wait
/// for that, and the first comes after it. MQTT gives no order to the messages
/// of two clients. What a client publishes itself is never replaced so: its
/// CONNECT waits until the store has its Will no more (`writer::ControlRequest`,
/// `WillBarrier`), and the store opens no session before that.
#[test]
fn a_refused_will_comes_after_the_next_one_of_its_topic() {
    Wills::of_one_topic(|wills| {
        wills.go_for_nothing(None);
        wills.given("b");
        let token = wills.runtime.owner.will_retry().expect("its delay");
        wills.ends(token);
        wills.given("a");
        wills.stored("a");
    });
}
