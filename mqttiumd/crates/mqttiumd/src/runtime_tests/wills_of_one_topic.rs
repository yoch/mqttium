//! Two clients die, each with a retained Will on the same topic. The store and
//! the receivers, at any QoS, end on the same value. On the real writer and
//! durable store.
use super::fenced_will::pending_will;
use super::open_resolution::withheld_will_answer;
use super::qos0_order::{TOPIC, client, payloads, subscribe};
use super::*;
use mqttiumd_contract::packet::Qos;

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
            runtime.test_controls.hold_will_page = true;
            for (connection, _) in &lost {
                runtime.close(*connection, "test_close").unwrap();
            }
            until(runtime, |r| {
                !r.test_controls.held_results.is_empty() && r.lifecycle_inflight.is_empty()
            });
            test(&mut Wills { runtime, receivers });
        });
    }

    /// The first Will goes to the store.
    fn go(&mut self) {
        let page = self
            .runtime
            .test_controls
            .held_results
            .pop()
            .expect("the first Will");
        self.runtime.queue(page).unwrap();
        self.runtime.drain_inputs().unwrap();
    }

    /// The first Will goes, and `answer` comes in place of what the store says
    /// of it. If it is `fenced`, the store does not execute its command.
    fn go_unheard(&mut self, fenced: bool, answer: impl FnOnce(StoreReply) -> StoreReply) {
        self.runtime.test_controls.hold_effects = fenced;
        self.go();
        if fenced {
            let (effect, operation) = pending_will(self.runtime).expect("the command of the Will");
            let fence = ControlRequest::Lifecycle(
                OwnedEffect::new(effect, Effect::ResolveAndFence { operation }),
                crate::writer::ReplyPermit::none(),
            );
            assert!(self.runtime.writer.try_send_control(fence).is_ok());
            let answer = next_control_reply(self.runtime);
            assert!(matches!(answer, ControlResponse::Lifecycle { .. }));
            self.runtime.test_controls.hold_effects = false;
        }
        let (effect, operation, reply) = withheld_will_answer(self.runtime, |_| true);
        let reply = answer(reply);
        let answer = Input::StoreResult {
            effect,
            operation,
            reply,
        };
        self.runtime.queue(answer).unwrap();
        self.runtime.drain_inputs().unwrap();
    }

    /// The outcome of the first Will is unknown, and the second is stored. Then
    /// the receipt of the first is asked for.
    fn unknown_until_the_second_is_stored(&mut self, fenced: bool) {
        self.go_unheard(fenced, |_| {
            StoreReply::Outcome(StoreOutcome::PendingOrUnknown)
        });
        let (_, token) = self.runtime.owner.will_dispatch().expect("the first Will");
        until(self.runtime, |r| {
            !r.owner.will_discovery_owed()
                && !r.owner.will_status().reading
                && r.inflight.is_empty()
        });
        self.stored(b"early", "b");
        self.ends(token);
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

    /// `reader` subscribes now, and gets `value`.
    fn stored(&mut self, reader: &[u8], value: &str) {
        let (connection, mut reading) = client(self.runtime, reader, 8);
        subscribe(self.runtime, connection, TOPIC, 0);
        assert_eq!(payloads(self.runtime, &mut reading, 1, false), value);
    }
}

#[test]
fn everyone_ends_on_the_second_will_of_a_topic() {
    Wills::of_one_topic(|wills| {
        wills.go();
        wills.given("ab");
        wills.stored(b"late", "b");
    });
}

/// The answer to the first is lost, and the store has it. The second does not
/// wait for the receipt; its copies do.
#[test]
fn everyone_ends_on_the_second_will_when_the_answer_to_the_first_is_lost() {
    Wills::of_one_topic(|wills| {
        wills.unknown_until_the_second_is_stored(false);
        wills.given("ab");
        wills.stored(b"late", "b");
    });
}

/// The answer to the first is lost, and the store does not have it. It is sent
/// again after the second, and stays. MQTT gives no order to the messages of two
/// clients. What a client publishes itself is never replaced so: its CONNECT
/// waits until the store has its Will no more (`writer::ControlRequest`,
/// `WillBarrier`), and the store opens no session before that.
#[test]
fn everyone_ends_on_the_first_will_when_it_is_sent_again_after_the_second() {
    Wills::of_one_topic(|wills| {
        wills.unknown_until_the_second_is_stored(true);
        wills.given("b");
        until(wills.runtime, |r| r.owner.will_retry().is_some());
        let token = wills.runtime.owner.will_retry().expect("its delay");
        wills.ends(token);
        wills.given("a");
        wills.stored(b"late", "a");
    });
}

/// The store refuses the first, as for want of room: the same.
#[test]
fn everyone_ends_on_the_first_will_when_it_was_refused_before_the_second() {
    Wills::of_one_topic(|wills| {
        wills.go_unheard(true, |refusal| refusal);
        wills.given("b");
        let token = wills.runtime.owner.will_retry().expect("its delay");
        wills.ends(token);
        wills.given("a");
        wills.stored(b"late", "a");
    });
}
