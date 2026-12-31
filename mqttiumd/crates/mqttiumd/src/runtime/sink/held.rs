//! The emissions that a test holds (`hooks`), until it lets them go.

use super::*;
use mqttiumd_contract::effects::{EffectOffer, SubmitDecision};

impl Sink<'_, '_> {
    pub(in crate::runtime) fn release_qos0(&mut self) {
        let Some(front) = self.emission_barriers.front_mut() else {
            return;
        };
        if !front.released {
            let Some(dir) = &self.hooks.directory else {
                self.error = Some(Failure::plain("hook_directory"));
                return;
            };
            let release = dir.join(format!("release-{}", front.point));
            if release.exists() {
                if std::fs::remove_file(release).is_err() {
                    self.error = Some(Failure::plain("hook_release"));
                    return;
                }
                front.released = true;
            } else if crate::mono::since(front.since) > Duration::from_secs(30) {
                self.error = Some(Failure::plain("hook_deadline"));
                return;
            } else {
                return;
            }
        }
        let held = self
            .emission_barriers
            .pop_front()
            .expect("checked bounded queue");
        self.releasing_qos0 = true;
        let result = self.try_submit(held.effect);
        self.releasing_qos0 = false;
        if let SubmitResult::NotSubmitted { effect, .. } = result {
            self.emission_barriers.push_front(HeldEmission {
                point: held.point,
                effect,
                since: held.since,
                released: true,
            });
        }
    }

    /// Whether a test holds the emissions that come to `point`. The one that
    /// it lets go passes.
    pub(super) fn holds(&self, point: &str) -> bool {
        !self.releasing_qos0 && self.hooks.pause.iter().any(|held| held == point)
    }

    /// The emission of `offer` stays at `point`, told with `fields`.
    pub(super) fn hold<'o>(
        &mut self,
        offer: EffectOffer<'o>,
        point: &'static str,
        mut fields: serde_json::Value,
    ) -> SubmitDecision<'o> {
        if self.emission_barriers.len() >= IN_FLIGHT {
            return offer.refuse(SubmitBlock::QueueFull);
        }
        fields["point"] = json!(point);
        self.tell("barrier_hit", || fields);
        if self.error.is_some() {
            return offer.refuse(SubmitBlock::Closed);
        }
        let (effect, accepted) = offer.accept();
        self.emission_barriers.push_back(HeldEmission {
            point,
            effect,
            since: crate::mono::now(),
            released: false,
        });
        accepted.into()
    }
}
