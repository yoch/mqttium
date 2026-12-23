//! A read of a session's stored work (`Effect::LoadWork`) is emitted only
//! once the adapter admitted it (`Owner::set_page_reads_admitted`): the
//! adapter reserves the room of its page before the read exists. A plan
//! that selects a read while none is admitted hands its input back whole;
//! work the same input finds before the read is planned as usual.
use super::*;

/// No read admitted: the notification that selects one comes back intact,
/// no effect published and no read correlated, and the session still
/// reports its work. Admitted, the same notification emits the read, whose
/// effect the owner names.
#[test]
fn a_read_not_admitted_hands_the_notification_back_before_any_effect() {
    let mut owner = world();
    owner.mark_session_dirty(TARGET, true);
    owner.pubsub.rebuild_indices();
    owner.set_page_reads_admitted(false);
    let outcome = owner.step_checked(Input::WorkAvailable { session: TARGET }, TURN);
    let StepOutcome::NeedCapacity {
        input: Input::WorkAvailable { session },
        ..
    } = outcome
    else {
        panic!("a refused read hands the notification back: {outcome:?}");
    };
    assert_eq!(session, TARGET);
    assert!(owner.last_step_page_refused());
    assert_eq!(owner.last_page_read(), None);
    assert!(owner.outbox_is_empty(), "no effect published");
    assert!(owner.has_ready_work(TARGET), "the demand is intact");
    owner.set_page_reads_admitted(true);
    let load = apply(&mut owner, Input::WorkAvailable { session: TARGET });
    let [(read, Effect::LoadWork { after: None, .. })] = load.as_slice() else {
        panic!("the admitted notification reads the work: {load:?}");
    };
    assert_eq!(owner.last_page_read(), Some(*read));
    assert!(!owner.last_step_page_refused());
    assert!(
        apply(&mut owner, Input::WorkAvailable { session: TARGET }).is_empty(),
        "one read at a time"
    );
    assert_eq!(owner.last_page_read(), None);
}

/// A delivery the owner holds is claimed while no read is admitted, though
/// the session also needs a scan: refusing every notification would hold
/// back the work that releases the cache.
#[test]
fn cached_work_is_planned_while_no_read_is_admitted() {
    let mut owner = world();
    queued(&mut owner, 0);
    owner.mark_session_dirty(TARGET, true);
    owner.set_page_reads_admitted(false);
    let claim = apply(&mut owner, Input::WorkAvailable { session: TARGET });
    assert!(
        matches!(&claim[..], [(_, Effect::Persist { command }), ..]
            if matches!(command.recipe.get(), Recipe::ClaimDelivery(_))),
        "the held delivery is claimed: {claim:?}"
    );
    assert!(!owner.last_step_page_refused());
    assert_eq!(owner.last_page_read(), None);
}

/// A claim that finds no room for its answer is not a read refused: its
/// session must not wait behind the reads, with content that they lack.
#[test]
fn a_claim_without_room_for_its_answer_is_not_a_read_refused() {
    let mut owner = world();
    queued(&mut owner, 0);
    owner.mark_session_dirty(TARGET, true);
    owner.set_page_reads_admitted(false);
    owner.set_reply_room(crate::owner::ReplyRoom { free: 0 });
    let work = || Input::WorkAvailable { session: TARGET };
    let outcome = owner.step_checked(work(), TURN);
    let StepOutcome::NeedCapacity { need, .. } = outcome else {
        panic!("a claim without room for its answer: {outcome:?}");
    };
    assert_eq!(
        crate::owner::Stop::Need(need),
        crate::owner::sessions::no_reply_room()
    );
    assert!(!owner.last_step_page_refused());
    owner.set_reply_room(crate::owner::ReplyRoom { free: 1 });
    let claim = apply(&mut owner, work());
    assert!(
        matches!(&claim[..], [(_, Effect::Persist { .. }), ..]),
        "the held delivery is claimed: {claim:?}"
    );
}
