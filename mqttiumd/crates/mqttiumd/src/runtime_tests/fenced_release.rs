//! The durable release of an inbound QoS 2 exchange (the PUBREL) whose
//! store command a resolution fenced (ADR 0071) never executed, and the
//! client will not send PUBREL again on a live connection: the release is
//! still owed. The owner keeps it and issues it again one resolution delay
//! later, under a fresh operation, as often as it is fenced. On the real
//! writer and SQLite store: five fences in a row, then a commit. The
//! exchange is released once and answered by one PUBCOMP
//! (MQTT-4.3.3-11), no release is issued again before its delay, and an
//! unrelated session is served throughout.
use super::*;
use mqttiumd_contract::outcome::RejectReason;
use std::collections::BTreeSet;

const TURN: TurnGrant = TurnGrant {
    work_limit: WorkUnits::new(65536),
};

/// The release command the owner's box holds, not yet dispatched.
pub(super) fn pending_release(runtime: &Runtime<'_>) -> Option<(EffectId, OperationId)> {
    runtime
        .owner
        .outbox()
        .pending()
        .find_map(|pending| match pending.effect() {
            Effect::Persist { command }
                if matches!(command.recipe.get(), Recipe::ReleaseInbound(_)) =>
            {
                Some((pending.id(), command.recipe.operation()))
            }
            _ => None,
        })
}

/// A real resolution reaches the writer before the release's `Persist`:
/// its durable fence proves that the release never executed. Its answer
/// is applied, and nothing stops.
pub(super) fn fence_pending_release(runtime: &mut Runtime<'_>) {
    let (effect, operation) = pending_release(runtime).expect("a release waits in the box");
    runtime
        .writer
        .threaded_mut()
        .control_sender
        .send(ControlRequest::Lifecycle(
            OwnedEffect::new(effect, Effect::ResolveAndFence { operation }),
            crate::writer::ReplyPermit::none(),
        ))
        .unwrap();
    let ControlResponse::Lifecycle { reply, .. } = next_control_reply(runtime) else {
        panic!("actual writer fence result")
    };
    assert_eq!(
        reply,
        StoreReply::Outcome(StoreOutcome::RejectedCertain(RejectReason::Fenced))
    );
    runtime
        .queue(Input::StoreResult {
            effect,
            operation,
            reply,
        })
        .unwrap();
    runtime
        .drain_inputs()
        .expect("a fenced release stops nothing");
}

/// The releases the store committed, and the identities it fenced.
fn releases(directory: &Path) -> (usize, usize) {
    let state =
        mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
    let committed = state
        .operations
        .values()
        .filter(|row| {
            matches!(
                row.decision,
                mqttiumd_store_api::Decision::Committed(CommitFacts::InboundReleased { .. })
            )
        })
        .count();
    (committed, state.fences.len())
}

/// The next frame `client` reads within 300 ms of serving the runtime.
fn next_frame(runtime: &mut Runtime<'_>, client: &mut TcpStream) -> Option<(u8, Vec<u8>)> {
    client
        .set_read_timeout(Some(Duration::from_millis(2)))
        .unwrap();
    let deadline = Instant::now() + Duration::from_millis(300);
    let mut first = [0u8; 1];
    let frame = loop {
        match client.peek(&mut first) {
            Ok(0) => panic!("the connection closed"),
            Ok(_) => {
                client.set_read_timeout(Some(PATIENCE)).unwrap();
                break Some(read_frame(client));
            }
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            Err(err) => panic!("peek failed: {err:?}"),
        }
        if Instant::now() >= deadline {
            break None;
        }
        pump(runtime);
    };
    client.set_read_timeout(Some(PATIENCE)).unwrap();
    frame
}

/// The unrelated session is live and served: a PINGREQ is answered, and a
/// QoS 1 PUBLISH to its own subscription is admitted and delivered.
fn bystander_served(runtime: &mut Runtime<'_>, client: &mut TcpStream, id: u8) {
    client.write_all(&[0xc0, 0]).unwrap();
    assert_eq!(served_frame(runtime, client), (0xd0, Vec::new()));
    client
        .write_all(&[0x32, 7, 0, 1, b'u', 0, id, 0, b'b'])
        .unwrap();
    let mut kinds = BTreeSet::new();
    for _ in 0..2 {
        let (kind, body) = served_frame(runtime, client);
        if kind & 0xf0 == 0x30 {
            // Acknowledge the delivery: topic `u`, then its identifier.
            client.write_all(&[0x40, 2, body[3], body[4]]).unwrap();
        }
        kinds.insert(kind);
    }
    assert_eq!(kinds, BTreeSet::from([0x32, 0x40]), "round {id}");
}

/// Five fences of the release in a row, then a commit: one durable
/// release, one PUBCOMP; each fence is followed by no release until the
/// deadline its delay armed is stepped; the unrelated session is served
/// between every two.
#[test]
fn a_release_fenced_five_times_is_issued_again_after_its_delay_and_completes_once() {
    with_runtime(128, |runtime, directory| {
        let (publisher, mut sender) = peer(runtime);
        runtime
            .connect(publisher, connect_packet(b"fenced-release-publisher"))
            .unwrap();
        assert_eq!(served_frame(runtime, &mut sender).0, 0x20);
        let (bystander, mut other) = peer(runtime);
        runtime
            .connect(bystander, connect_packet(b"fenced-release-bystander"))
            .unwrap();
        assert_eq!(served_frame(runtime, &mut other).0, 0x20);
        // The bystander subscribes to `u` at QoS 1.
        runtime
            .packet(bystander, 0x82, vec![0, 1, 0, 0, 1, b'u', 1])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut other).0, 0x90);
        // QoS 2 PUBLISH on `q`, Packet Identifier 1: PUBREC.
        runtime
            .packet(publisher, 0x34, vec![0, 1, b'q', 0, 1, 0, b'v'])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut sender).0, 0x50);
        // PUBREL, stepped on the owner, so that the release waits in the
        // box for the first fence.
        let source = runtime.peers.get_mut(&publisher).unwrap();
        source.ingress += 1;
        let mut input = Input::Packet {
            connection: publisher,
            ingress_order: source.ingress,
            packet: InboundPacket::Pubrel {
                packet_id: InboundPacketId::new(1).unwrap(),
            },
        };
        let deadline = Instant::now() + PATIENCE;
        loop {
            match runtime.owner.step(input, TURN) {
                StepOutcome::Applied { .. } => break,
                StepOutcome::NeedCapacity { input: back, .. } if Instant::now() < deadline => {
                    input = back;
                    pump(runtime);
                    thread::sleep(Duration::from_millis(1));
                }
                outcome => panic!("{outcome:?}"),
            }
        }
        for round in 1..=5u8 {
            let before: BTreeSet<_> = runtime.timers.keys().copied().collect();
            let fenced_at = Instant::now();
            fence_pending_release(runtime);
            // No release is issued again at the fence.
            assert!(
                pending_release(runtime).is_none(),
                "round {round}: a fenced release is issued again before its delay"
            );
            bystander_served(runtime, &mut other, round);
            let quiet = Instant::now() + Duration::from_millis(100);
            while Instant::now() < quiet {
                pump(runtime);
                thread::sleep(Duration::from_millis(1));
            }
            assert!(pending_release(runtime).is_none(), "round {round}");
            assert_eq!(
                releases(directory),
                (0, usize::from(round)),
                "round {round}: the store saw a release before the delay"
            );
            assert!(
                next_frame(runtime, &mut sender).is_none(),
                "round {round}: the publisher is answered before its release"
            );
            // The fence armed a deadline a resolution delay ahead.
            let armed: Vec<_> = runtime
                .timers
                .iter()
                .filter(|(token, _)| !before.contains(token))
                .map(|(token, due)| (*token, *due))
                .collect();
            assert!(
                armed
                    .iter()
                    .any(|(_, due)| *due >= fenced_at + Duration::from_secs(9)),
                "round {round}: no deadline a resolution delay ahead: {armed:?}"
            );
            // The deadlines brought forward: the release is issued again,
            // and waits in the box for the next fence or its commit.
            for (token, _) in armed {
                let outcome = runtime.owner.step(
                    Input::Deadline {
                        token,
                        now: LogicalTime::new(0),
                    },
                    TURN,
                );
                assert!(
                    matches!(outcome, StepOutcome::Applied { .. }),
                    "round {round}: {outcome:?}"
                );
            }
            assert!(
                pending_release(runtime).is_some(),
                "round {round}: the fenced release is forgotten"
            );
        }
        // The sixth preparation commits: one PUBCOMP.
        assert_eq!(served_frame(runtime, &mut sender), (0x70, vec![0, 1]));
        bystander_served(runtime, &mut other, 6);
        assert!(next_frame(runtime, &mut sender).is_none());
        assert_eq!(releases(directory), (1, 5));
    });
}
