//! Access to private answer state for the order proofs.
use super::{Answers, EffectId, EffectSeq, Resolutions};

pub type Image = (u64, u8, [u64; 6]);
pub struct Probe(Answers);

impl Probe {
    pub fn new(persist: EffectId, image: Option<Image>) -> Self {
        let mut a = Answers::new(persist);
        if let Some((emitted, present, words)) = image {
            let [a0, a1, b0, b1, b2, b3] = words.map(EffectSeq::new);
            a.resolutions = Some(alloc::boxed::Box::new(Resolutions {
                emitted,
                present,
                recent: [a0, a1],
                landmarks: [b0, b1, b2, b3],
            }));
        }
        Self(a)
    }

    pub fn names(&self, effect: EffectId) -> bool {
        self.0.names(effect)
    }

    pub fn record(self, effect: EffectId) -> (EffectId, Option<Image>) {
        let a = self.0.with(effect);
        (
            a.persist,
            a.resolutions.map(|r| {
                let [a0, a1] = r.recent;
                let [b0, b1, b2, b3] = r.landmarks;
                (
                    r.emitted,
                    r.present,
                    [a0, a1, b0, b1, b2, b3].map(EffectSeq::get),
                )
            }),
        )
    }
}

pub use super::exchange::proof as exchange;
pub use super::receipts::{collection, prefix};
