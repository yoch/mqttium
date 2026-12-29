//! What the harnesses of the stored recipes share: where they write, and
//! arbitrary values of the types that recipes hold.
#![allow(dead_code)]

use mqttiumd_contract::command::{Reader, RecipeError, Sink};
use mqttiumd_contract::ids::{
    LogicalOwnerId, OperationId, OperationSeq, PublicationId, PublicationSeq, RunEpoch,
    StoreIncarnation,
};
use mqttiumd_contract::packet::Qos;

/// The bytes that an encoder has written, in an array: the growth of a `Vec`
/// is not what is proved.
pub struct Written<const ROOM: usize> {
    pub bytes: [u8; ROOM],
    pub len: usize,
}

impl<const ROOM: usize> Written<ROOM> {
    pub fn new() -> Self {
        Self {
            bytes: [0; ROOM],
            len: 0,
        }
    }

    /// They are exactly `expected`. One symbolic place stands for all.
    pub fn is(&self, expected: &[u8]) -> bool {
        let at: usize = kani::any();
        kani::assume(at < expected.len());
        self.len == expected.len() && self.bytes[at] == expected[at]
    }

    /// What reads the first `len` of them.
    pub fn reader(&self) -> Reader<'_> {
        Reader {
            bytes: &self.bytes[..self.len],
        }
    }
}

impl<const ROOM: usize> Sink for Written<ROOM> {
    fn push(&mut self, byte: u8) {
        self.bytes[self.len] = byte;
        self.len += 1;
    }

    fn extend_from_slice(&mut self, bytes: &[u8]) {
        self.put_at(self.len, bytes);
        self.len += bytes.len();
    }

    fn position(&self) -> usize {
        self.len
    }

    fn put_at(&mut self, at: usize, bytes: &[u8]) {
        self.bytes[at..at + bytes.len()].copy_from_slice(bytes);
    }
}

/// Over all the `SIZE` bytes that a part of a fixed size may be: what `read`
/// accepts, `write` writes again to the same bytes; `read` takes them all, and
/// refuses one less.
pub fn every_part<const SIZE: usize, T>(
    read: impl Fn(&mut Reader<'_>) -> Result<T, RecipeError>,
    write: impl Fn(&T, &mut Written<SIZE>),
) -> Option<T> {
    let bytes: [u8; SIZE] = kani::any();
    let mut reader = Reader { bytes: &bytes };
    let got = read(&mut reader).ok();
    if let Some(value) = &got {
        assert!(reader.bytes.is_empty(), "every byte is read");
        let mut out = Written::new();
        write(value, &mut out);
        assert!(
            out.is(&bytes),
            "what is accepted is written again to the same bytes"
        );
    }
    let mut short = Reader {
        bytes: &bytes[..SIZE - 1],
    };
    assert!(read(&mut short).is_err(), "one byte less is refused");
    got
}

/// `value`, written by `write`, is what `read` gives.
pub fn round_trip<const SIZE: usize, T: PartialEq>(
    value: &T,
    write: impl Fn(&T, &mut Written<SIZE>),
    read: impl Fn(&mut Reader<'_>) -> Result<T, RecipeError>,
) {
    let mut out = Written::new();
    write(value, &mut out);
    let mut reader = out.reader();
    let got = read(&mut reader).ok();
    assert!(got.as_ref() == Some(value), "what is written is read back");
    assert!(
        out.len == SIZE && reader.bytes.is_empty(),
        "what is written is read whole"
    );
}

pub fn any_operation() -> OperationId {
    OperationId::new(
        StoreIncarnation::new(kani::any()),
        RunEpoch::new(kani::any()),
        LogicalOwnerId::new(kani::any()),
        OperationSeq::new(kani::any()),
    )
}

pub fn any_publication() -> PublicationId {
    PublicationId::new(
        StoreIncarnation::new(kani::any()),
        RunEpoch::new(kani::any()),
        LogicalOwnerId::new(kani::any()),
        PublicationSeq::new(kani::any()),
    )
}

pub fn any_qos() -> Qos {
    match kani::any::<u8>() {
        0 => Qos::AtMostOnce,
        1 => Qos::AtLeastOnce,
        _ => Qos::ExactlyOnce,
    }
}
