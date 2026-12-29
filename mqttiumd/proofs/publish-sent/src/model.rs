// Read one arbitrary byte of an append-only frame. Track the full length
// and capacity even when the observed position lies outside the output.
use mqttiumd_contract::{ids::OutboundPacketId, packet::Qos, properties::varint_len};
use mqttiumd_wire::codec::Version;
type Error = &'static str;
fn protocol(s: Error) -> Error {
    s
}
fn oversized(s: Error) -> Error {
    s
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct FrameBytes {
    at: usize,
    byte: u8,
    n: usize,
    cap: usize,
}
impl FrameBytes {
    fn try_with_capacity(cap: usize) -> Result<Self, ()> {
        Ok(Self {
            at: kani::any(),
            byte: 0,
            n: 0,
            cap,
        })
    }
    fn len(&self) -> usize {
        self.n
    }
    fn push(&mut self, b: u8) {
        assert!(self.n < self.cap);
        if self.n == self.at {
            self.byte = b;
        }
        self.n += 1;
    }
    fn extend_from_slice(&mut self, s: &[u8]) {
        assert!(s.len() <= self.cap - self.n);
        if self.at >= self.n && self.at - self.n < s.len() {
            self.byte = s[self.at - self.n];
        }
        self.n += s.len();
    }
}
#[derive(Debug, PartialEq, Eq)]
struct Vec<T> {
    out: FrameBytes,
    marker: core::marker::PhantomData<T>,
}
trait Source {
    fn append(&self, out: &mut FrameBytes);
}
impl Source for [u8] {
    fn append(&self, out: &mut FrameBytes) {
        out.extend_from_slice(self);
    }
}
impl Source for FrameBytes {
    fn append(&self, out: &mut FrameBytes) {
        assert!(self.n <= out.cap - out.n);
        if out.at >= out.n && out.at - out.n < self.n {
            kani::assume(self.at == out.at - out.n);
            out.byte = self.byte;
        }
        out.n += self.n;
    }
}
impl Vec<u8> {
    fn new() -> Self {
        Self {
            out: FrameBytes::try_with_capacity(0).unwrap(),
            marker: core::marker::PhantomData,
        }
    }
    fn try_reserve_exact(&mut self, n: usize) -> Result<(), ()> {
        self.out.cap = n;
        Ok(())
    }
    fn extend_from_slice(&mut self, s: &(impl Source + ?Sized)) {
        s.append(&mut self.out);
    }
    fn len(&self) -> usize {
        self.out.n
    }
}

#[derive(Default)]
struct SharedBytes {
    data: [u8; 7],
    n: usize,
}
impl SharedBytes {
    fn len(&self) -> usize {
        self.n
    }
    fn as_slice(&self) -> &[u8] {
        &self.data[..self.n]
    }
    fn as_block(&self) -> &[u8] {
        self.as_slice()
    }
    fn is_empty(&self) -> bool {
        self.n == 0
    }
}
#[derive(Default)]
struct PublishProperties {
    payload_format_indicator: Option<u8>,
    content_type: Option<SharedBytes>,
    response_topic: Option<SharedBytes>,
    correlation_data: Option<SharedBytes>,
    user_properties: SharedBytes,
    subscription_ids: Option<SharedBytes>,
}
impl PublishProperties {
    fn check_copy(&self) -> Result<(), ()> {
        Ok(())
    }
}
include!(concat!(env!("OUT_DIR"), "/sent.rs"));
