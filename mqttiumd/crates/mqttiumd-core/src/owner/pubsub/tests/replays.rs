//! Retained replays that come in pages (`Owner::replays`).
use super::order::{at, claimable, is_claimed, item, publish, scan, stored};
use super::*;

/// The answer to the read `effect` of the target's stored work: `items`, the
/// last ones it can see behind `frontier`.
fn page(owner: &mut Owner, effect: EffectId, items: &[WorkItem], frontier: Option<u64>) {
    let effects = apply(owner, work_page(effect, items, frontier));
    assert!(effects.is_empty(), "{effects:?}");
}

fn work_page(effect: EffectId, items: &[WorkItem], frontier: Option<u64>) -> Input {
    Input::WorkPage {
        effect,
        session: TARGET,
        items: BoundedVec::from_slice(items, items.len()).unwrap(),
        next: None,
        frontier: frontier.map(Revision::new),
    }
}

/// While a replay lasts, the read of the stored work stops at its frontier:
/// what it has not shown may stand before what it has. It has not reached the
/// end, so a message is not claimed with its admission, and the next read
/// starts from the first row again.
#[test]
fn a_page_under_a_frontier_moves_no_cursor() {
    for frontier in [None, Some(3)] {
        let mut owner = claimable(world());
        owner.mark_session_dirty(TARGET, true);
        let (read, _) = scan(&mut owner);
        page(&mut owner, read, &[], frontier);
        let (_, command) = publish(&mut owner, 2);
        assert_eq!(is_claimed(&command), frontier.is_none());

        let mut owner = claimable(world());
        owner.mark_session_dirty(TARGET, true);
        let (read, _) = scan(&mut owner);
        let last = at(3, stored(1));
        page(&mut owner, read, &[item(last)], frontier);
        let known = owner.pubsub.connections.known_through_of(CONNECTION);
        assert_eq!(known, frontier.is_none().then_some(last));
    }
}

/// A row beyond the frontier of its page breaks the promise of the store.
#[test]
fn a_page_shows_nothing_beyond_its_frontier() {
    let mut owner = claimable(world());
    owner.mark_session_dirty(TARGET, true);
    let (read, _) = scan(&mut owner);
    let beyond = work_page(read, &[item(at(4, stored(1)))], Some(3));
    let result = owner.step_checked(beyond, TURN);
    assert!(
        matches!(result, StepOutcome::Fatal(CoreFault::ImpossibleInput)),
        "{result:?}"
    );
}
