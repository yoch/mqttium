//! Receive Maximum accounting is scoped to a PUBLISH occurrence and its QoS,
//! not only its reusable packet identifier. A delayed terminal ACK receipt
//! cannot free a later exchange's slot, including a use with another QoS.

use mqttiumd_contract::packet::Qos;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Terminal {
    Puback,
    Pubcomp,
    RejectedPubrec,
}

impl Terminal {
    fn qos(self) -> Qos {
        match self {
            Self::Puback => Qos::AtLeastOnce,
            Self::Pubcomp | Self::RejectedPubrec => Qos::ExactlyOnce,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReceiveStep {
    Puback,
    Pubrec,
    RemotePubrel,
    ReleaseObserved,
}

impl ReceiveStep {
    fn qos(self) -> Qos {
        match self {
            Self::Puback => Qos::AtLeastOnce,
            Self::Pubrec | Self::RemotePubrel | Self::ReleaseObserved => Qos::ExactlyOnce,
        }
    }
}

#[derive(Clone, Copy)]
struct Exchange {
    serial: u64,
    id: u16,
    step: ReceiveStep,
}

/// The receive window of a connection: the exchanges that its client has begun
/// and that are not ended, `maximum` of them at most.
#[derive(Clone)]
pub struct Window {
    open: Vec<Exchange>,
    maximum: u16,
}

impl Window {
    #[inline]
    pub const fn new(maximum: u16) -> Self {
        Self {
            open: Vec::new(),
            maximum,
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.open.is_empty()
    }

    #[inline]
    fn is_full(&self) -> bool {
        self.open.len() >= usize::from(self.maximum)
    }

    #[inline]
    fn find(&self, id: u16) -> Option<usize> {
        self.open.iter().position(|exchange| exchange.id == id)
    }

    #[inline]
    fn find_mut(&mut self, id: u16) -> Option<&mut Exchange> {
        self.open.iter_mut().find(|exchange| exchange.id == id)
    }

    /// Isolated test mutation: deliberately discard the occurrence and QoS
    /// guards. This entry point is absent from a normal product build.
    #[cfg(feature = "test-hooks")]
    pub fn complete_current(&mut self, id: u16) -> bool {
        if let Some(idx) = self.find(id) {
            self.open.swap_remove(idx);
            true
        } else {
            false
        }
    }

    /// Refreshing a reusable identifier does not consume another receive
    /// slot. Older accepted frames retain their own frozen occurrence serial.
    #[inline]
    pub fn publish_qos(&mut self, id: u16, serial: u64, qos: Qos) -> Result<(), ()> {
        let next = match qos {
            Qos::AtMostOnce => return Err(()),
            Qos::AtLeastOnce => ReceiveStep::Puback,
            Qos::ExactlyOnce => ReceiveStep::Pubrec,
        };
        if let Some(exchange) = self.find_mut(id) {
            exchange.serial = serial;
            exchange.step = next;
            return Ok(());
        }
        if self.is_full() {
            return Err(());
        }
        self.open.push(Exchange {
            serial,
            id,
            step: next,
        });
        Ok(())
    }

    /// The positive PUBREC for this occurrence was written. A PUBREL may
    /// already have been read before the transport published its receipt.
    pub fn pubrec_written(&mut self, id: u16, serial: Option<u64>) {
        if let Some(exchange) = self.find_mut(id)
            && Some(exchange.serial) == serial
            && exchange.step == ReceiveStep::Pubrec
        {
            exchange.step = ReceiveStep::RemotePubrel;
        }
    }

    pub fn pubrel_observed(&mut self, id: u16) {
        if let Some(exchange) = self.find_mut(id)
            && exchange.step.qos() == Qos::ExactlyOnce
        {
            exchange.step = ReceiveStep::ReleaseObserved;
        }
    }

    /// Whether a place comes free without the client: that of a publication at
    /// QoS 1, or at QoS 2 once its PUBREL is received. The others wait for a
    /// PUBREL, whether or not their PUBREC has left.
    pub fn frees_a_place(&self) -> bool {
        self.freed_by_the_broker().is_some()
    }

    /// Frees such a place, as the answer that ends its exchange will.
    pub fn free_a_place(&mut self) -> bool {
        let Some(at) = self.freed_by_the_broker() else {
            return false;
        };
        self.open.swap_remove(at);
        true
    }

    fn freed_by_the_broker(&self) -> Option<usize> {
        self.open.iter().position(|exchange| {
            matches!(
                exchange.step,
                ReceiveStep::Puback | ReceiveStep::ReleaseObserved
            )
        })
    }

    pub fn all_wait_for_remote_pubrel(&self) -> bool {
        self.is_full()
            && self
                .open
                .iter()
                .all(|exchange| exchange.step == ReceiveStep::RemotePubrel)
    }

    /// Only a terminal ACK for this QoS and this exact PUBLISH occurrence
    /// releases its credit. The caller supplies a core-frozen serial, never
    /// one inferred later from the current use of the Packet Identifier.
    #[inline]
    pub fn complete_frame(&mut self, id: u16, serial: Option<u64>, terminal: Terminal) -> bool {
        let Some(at) = self.completed_by(id, serial, terminal) else {
            return false;
        };
        self.open.swap_remove(at);
        true
    }

    #[inline]
    pub fn can_complete_frame(&self, id: u16, serial: Option<u64>, terminal: Terminal) -> bool {
        self.completed_by(id, serial, terminal).is_some()
    }

    /// The place of the exchange that this terminal ACK ends.
    #[inline]
    fn completed_by(&self, id: u16, serial: Option<u64>, terminal: Terminal) -> Option<usize> {
        let at = self.find(id)?;
        let exchange = self.open[at];
        (Some(exchange.serial) == serial && exchange.step.qos() == terminal.qos()).then_some(at)
    }

    #[inline]
    pub fn contains(&self, id: u16) -> bool {
        self.find(id).is_some()
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub fn serial(&self, id: u16) -> Option<u64> {
        self.find(id).map(|at| self.open[at].serial)
    }
}

#[cfg(test)]
mod tests {
    use super::{Terminal, Window};
    use mqttiumd_contract::packet::Qos;

    const LAST: u16 = 20;
    const OVER: u16 = LAST + 1;

    #[test]
    fn lookahead_requires_written_pubrec_for_every_live_occurrence() {
        let mut window = Window::new(LAST);
        for id in 1..=LAST {
            window
                .publish_qos(id, u64::from(id), Qos::ExactlyOnce)
                .unwrap();
            if id != 1 {
                window.pubrec_written(id, Some(u64::from(id)));
            }
        }
        assert!(
            !window.all_wait_for_remote_pubrel(),
            "one PUBREC still needs the writer"
        );
        window.pubrec_written(1, Some(1));
        assert!(window.all_wait_for_remote_pubrel());
        window.publish_qos(1, 100, Qos::ExactlyOnce).unwrap();
        window.pubrec_written(1, Some(1));
        assert!(
            !window.all_wait_for_remote_pubrel(),
            "stale write after a repeated PUBLISH"
        );
        window.pubrel_observed(1);
        window.pubrec_written(1, Some(100));
        assert!(
            !window.all_wait_for_remote_pubrel(),
            "PUBREL preceded the delayed write receipt"
        );
        assert!(window.complete_frame(1, Some(100), Terminal::Pubcomp));
        window.publish_qos(OVER, 101, Qos::AtLeastOnce).unwrap();
        assert!(
            !window.all_wait_for_remote_pubrel(),
            "PUBACK can free the QoS 1 slot locally"
        );
    }

    #[test]
    fn a_place_comes_free_without_the_client_at_qos_1_and_after_its_pubrel() {
        let mut window = Window::new(2);
        window.publish_qos(1, 1, Qos::ExactlyOnce).unwrap();
        assert!(!window.frees_a_place(), "its PUBREL is missing");
        window.pubrec_written(1, Some(1));
        assert!(!window.frees_a_place(), "its PUBREL is still missing");
        window.publish_qos(2, 2, Qos::AtLeastOnce).unwrap();
        assert!(window.free_a_place());
        assert!(window.contains(1) && !window.contains(2));
        window.pubrel_observed(1);
        assert!(window.free_a_place());
        assert!(!window.free_a_place(), "the window is empty");
    }

    #[test]
    fn a_terminal_frame_must_match_both_occurrence_and_qos() {
        let mut window = Window::new(LAST);
        assert_eq!(window.publish_qos(1, 10, Qos::AtLeastOnce), Ok(()));
        assert!(
            !window.complete_frame(1, Some(10), Terminal::Pubcomp),
            "PUBCOMP must not release the QoS 1 occurrence"
        );
        assert_eq!(window.serial(1), Some(10));
        assert!(!window.complete_frame(1, Some(10), Terminal::RejectedPubrec));
        assert!(window.complete_frame(1, Some(10), Terminal::Puback));
        assert!(!window.complete_frame(1, Some(10), Terminal::Puback));

        assert_eq!(window.publish_qos(1, 11, Qos::ExactlyOnce), Ok(()));
        assert!(
            !window.complete_frame(1, Some(11), Terminal::Puback),
            "PUBACK must not release the QoS 2 occurrence"
        );
        assert_eq!(window.serial(1), Some(11));
        assert!(window.complete_frame(1, Some(11), Terminal::Pubcomp));
    }

    #[test]
    fn delayed_terminal_receipts_do_not_release_a_new_mixed_qos_occurrence() {
        let mut window = Window::new(LAST);
        assert_eq!(window.publish_qos(1, 1, Qos::AtLeastOnce), Ok(()));
        assert_eq!(window.publish_qos(1, 2, Qos::ExactlyOnce), Ok(()));
        assert!(!window.complete_frame(1, Some(1), Terminal::Puback));
        assert_eq!(window.serial(1), Some(2));
        assert!(window.complete_frame(1, Some(2), Terminal::Pubcomp));
        assert_eq!(window.publish_qos(1, 3, Qos::AtLeastOnce), Ok(()));
        assert!(!window.complete_frame(1, Some(2), Terminal::Pubcomp));
        assert!(!window.complete_frame(1, None, Terminal::Puback));
        assert_eq!(window.serial(1), Some(3));
        assert!(window.complete_frame(1, Some(3), Terminal::Puback));
    }

    #[test]
    fn a_negative_pubrec_and_puback_reclaim_their_exact_receive_credit() {
        let mut window = Window::new(LAST);
        for id in 1..=LAST {
            let qos = if id % 2 == 0 {
                Qos::AtLeastOnce
            } else {
                Qos::ExactlyOnce
            };
            assert_eq!(window.publish_qos(id, u64::from(id), qos), Ok(()));
        }
        assert_eq!(window.publish_qos(OVER, 28, Qos::AtLeastOnce), Err(()));
        assert!(window.complete_frame(1, Some(1), Terminal::RejectedPubrec));
        assert_eq!(window.publish_qos(OVER, 28, Qos::AtLeastOnce), Ok(()));
        assert_eq!(window.publish_qos(OVER + 1, 29, Qos::ExactlyOnce), Err(()));
        assert!(window.complete_frame(2, Some(2), Terminal::Puback));
        assert_eq!(window.publish_qos(OVER + 1, 29, Qos::ExactlyOnce), Ok(()));
        assert!(!window.complete_frame(1, Some(1), Terminal::RejectedPubrec));
        assert_eq!(window.publish_qos(OVER + 2, 30, Qos::AtLeastOnce), Err(()));
        assert!(!window.complete_frame(OVER, Some(28), Terminal::RejectedPubrec));
        assert_eq!(window.serial(OVER), Some(28));
    }

    #[test]
    fn an_old_pubcomp_receipt_cannot_free_a_reused_identifier() {
        let mut window = Window::new(LAST);
        assert_eq!(window.publish_qos(1, 1, Qos::ExactlyOnce), Ok(()));
        let old_completion = window.serial(1);
        assert_eq!(window.publish_qos(1, 2, Qos::ExactlyOnce), Ok(()));
        window.complete_frame(1, old_completion, Terminal::Pubcomp);
        assert_eq!(
            window.serial(1),
            Some(2),
            "the new exchange still holds its slot"
        );
        for id in 2..=LAST {
            assert_eq!(
                window.publish_qos(id, u64::from(id) + 1, Qos::ExactlyOnce),
                Ok(())
            );
        }
        assert_eq!(
            window.publish_qos(OVER, 30, Qos::ExactlyOnce),
            Err(()),
            "one more distinct exchange is refused"
        );
        assert_eq!(window.serial(OVER), None);
        window.complete_frame(1, Some(2), Terminal::Pubcomp);
        assert_eq!(window.serial(1), None);
        assert_eq!(
            window.publish_qos(OVER, 30, Qos::ExactlyOnce),
            Ok(()),
            "a matching receipt frees its slot"
        );
    }

    #[test]
    fn only_a_matching_present_serial_can_complete_an_exchange() {
        let mut window = Window::new(LAST);
        assert_eq!(window.publish_qos(7, 1, Qos::ExactlyOnce), Ok(()));
        window.complete_frame(7, None, Terminal::Pubcomp);
        assert_eq!(window.serial(7), Some(1));
        window.complete_frame(7, Some(2), Terminal::Pubcomp);
        assert_eq!(window.serial(7), Some(1));
        window.complete_frame(8, Some(1), Terminal::Pubcomp);
        assert_eq!(window.serial(7), Some(1));
        window.complete_frame(7, Some(1), Terminal::Pubcomp);
        assert_eq!(window.serial(7), None);
    }

    #[test]
    fn duplicate_refreshes_remain_bounded_and_need_their_latest_serial() {
        let mut window = Window::new(LAST);
        for id in 1..=LAST {
            assert_eq!(
                window.publish_qos(id, u64::from(id), Qos::ExactlyOnce),
                Ok(())
            );
        }
        for serial in u64::from(OVER)..=1024 {
            assert_eq!(window.publish_qos(1, serial, Qos::ExactlyOnce), Ok(()));
        }
        assert_eq!(window.publish_qos(OVER, 1025, Qos::ExactlyOnce), Err(()));
        window.complete_frame(1, Some(1), Terminal::Pubcomp);
        assert_eq!(window.serial(1), Some(1024));
        window.complete_frame(1, Some(1024), Terminal::Pubcomp);
        assert_eq!(window.publish_qos(OVER, 1025, Qos::ExactlyOnce), Ok(()));
    }
}
