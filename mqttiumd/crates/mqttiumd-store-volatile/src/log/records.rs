//! The records of the frames: what each command writes, and what a replay makes
//! of it.
use super::*;

const TAG_COMMAND: u8 = 1;
const TAG_OPEN_EPOCH: u8 = 2;
const TAG_RESOLVE_AND_FENCE: u8 = 3;
const TAG_COLLECT_RECEIPTS: u8 = 4;
const TAG_COLLECT_CLOSED_RECEIPTS: u8 = 5;
const TAG_CHECKPOINT_CLOCK: u8 = 6;
const TAG_EXPIRE_MESSAGES: u8 = 7;
const TAG_ADMIN: u8 = 8;
/// The deliveries one page of a policy purge ended; replayed exactly.
pub(super) const TAG_END_DELIVERIES: u8 = 9;
/// A page of a replay: its command, the publications it served, in order, and
/// the topic after which the next page starts, or that none is left.
pub(super) const TAG_REPLAY_PAGE: u8 = 10;

const ADMIN_CREATE_SESSION: u8 = 1;
const ADMIN_ADD_ROUTE: u8 = 2;
const ADMIN_DELETE_SESSION: u8 = 3;
const ADMIN_COLLECT_CLOSED_EPOCHS: u8 = 4;

pub(super) fn encode_end_deliveries_record(
    buf: &mut Vec<u8>,
    removed: &[mqttiumd_contract::message_expiry::ExpiredDelivery],
) {
    buf.push(TAG_END_DELIVERIES);
    let count = u16::try_from(removed.len()).expect("a purge page fits in u16");
    buf.extend_from_slice(&count.to_be_bytes());
    for item in removed {
        buf.extend_from_slice(&item.delivery.publication.to_be_bytes());
        buf.extend_from_slice(&item.delivery.index.to_be_bytes());
        buf.extend_from_slice(&item.target.get().to_be_bytes());
        buf.extend_from_slice(&item.payload_len.to_be_bytes());
        buf.push(item.qos as u8);
    }
}

/// The record of `cmd` as it was ruled on: one that recovery, which does not
/// know the policy of this run, executes as it was.
pub(super) fn encode_ruled_record(buf: &mut Vec<u8>, cmd: &Command, ruling: &Ruling) {
    match ruling {
        Ruling::Fenced => encode_resolve_and_fence_record(buf, cmd.recipe.operation()),
        Ruling::Page(Ok(Page { served, after })) => {
            buf.push(TAG_REPLAY_PAGE);
            encode_recipe(buf, cmd);
            let count = u16::try_from(served.len()).expect("PAGE_SIZE fits in u16");
            buf.extend_from_slice(&count.to_be_bytes());
            for publication in served {
                buf.extend_from_slice(&publication.to_be_bytes());
            }
            // 0 says that none is left: no page stops at the only node of the tree
            // whose path is empty, the first one, which has no message.
            let after = after.as_deref().unwrap_or_default();
            let length = u32::try_from(after.len()).expect("a topic fits in u32");
            buf.extend_from_slice(&length.to_be_bytes());
            buf.extend_from_slice(after);
        }
        // A page refused is refused when it is run again without what it served.
        Ruling::AsIs | Ruling::Page(Err(_)) => encode_command_record(buf, cmd),
    }
}

fn encode_recipe(buf: &mut Vec<u8>, cmd: &Command) {
    let len_pos = buf.len();
    buf.extend_from_slice(&0u32.to_be_bytes());
    let recipe_start = buf.len();
    cmd.recipe.encode_canonical_into(buf);
    let rlen = u32::try_from(buf.len() - recipe_start).expect("recipe fits in u32");
    buf[len_pos..len_pos + 4].copy_from_slice(&rlen.to_be_bytes());
}

/// The record of `cmd`. More bytes than a message may have are refused as none
/// are: they are left out of a record that no recovery would read.
pub(super) fn encode_command_record(buf: &mut Vec<u8>, cmd: &Command) {
    buf.push(TAG_COMMAND);
    encode_recipe(buf, cmd);
    match (cmd.payload.as_ref()).filter(|payload| payload.len() <= STORED_PAYLOAD_BYTES) {
        None => buf.push(0),
        Some(payload) => {
            buf.push(1);
            let plen = u32::try_from(payload.len()).expect("payload fits in u32");
            buf.extend_from_slice(&plen.to_be_bytes());
            buf.extend_from_slice(payload.as_slice());
        }
    }
}

pub(super) fn encode_open_epoch_record(buf: &mut Vec<u8>, cmd: &OpenEpoch) {
    buf.push(TAG_OPEN_EPOCH);
    buf.extend_from_slice(&cmd.attempt.to_be_bytes());
    buf.extend_from_slice(&cmd.incarnation.get().to_be_bytes());
    buf.extend_from_slice(&cmd.after.get().to_be_bytes());
}

pub(super) fn encode_resolve_and_fence_record(buf: &mut Vec<u8>, op: OperationId) {
    buf.push(TAG_RESOLVE_AND_FENCE);
    buf.extend_from_slice(&op.to_be_bytes());
}

pub(super) fn encode_collect_receipts_record(buf: &mut Vec<u8>, collection: ReceiptCollection) {
    buf.push(TAG_COLLECT_RECEIPTS);
    let c = collection.closure;
    buf.extend_from_slice(&c.origin.incarnation.get().to_be_bytes());
    buf.extend_from_slice(&c.origin.epoch.get().to_be_bytes());
    buf.extend_from_slice(&c.origin.owner.get().to_be_bytes());
    buf.extend_from_slice(&c.through.get().to_be_bytes());
    buf.extend_from_slice(&c.publication_through.get().to_be_bytes());
    buf.extend_from_slice(&c.payload_through.get().to_be_bytes());
    buf.extend_from_slice(&collection.limit.to_be_bytes());
}

pub(super) fn encode_collect_closed_receipts_record(
    buf: &mut Vec<u8>,
    collection: ClosedReceiptCollection,
) {
    buf.push(TAG_COLLECT_CLOSED_RECEIPTS);
    buf.extend_from_slice(&collection.through.get().to_be_bytes());
    buf.extend_from_slice(&collection.limit.to_be_bytes());
}

pub(super) fn encode_checkpoint_clock_record(
    buf: &mut Vec<u8>,
    expected: Option<SessionClockAnchor>,
    reading: SessionClockReading,
) {
    buf.push(TAG_CHECKPOINT_CLOCK);
    match expected {
        None => buf.push(0),
        Some(anchor) => {
            buf.push(1);
            encode_clock_reading(buf, anchor.reading);
            buf.extend_from_slice(&anchor.logical.to_be_bytes());
        }
    }
    encode_clock_reading(buf, reading);
}

fn encode_clock_reading(buf: &mut Vec<u8>, reading: SessionClockReading) {
    buf.extend_from_slice(&reading.domain);
    buf.extend_from_slice(&reading.tick.to_be_bytes());
    buf.extend_from_slice(&reading.civil.to_be_bytes());
}

pub(super) fn encode_expire_messages_record(
    buf: &mut Vec<u8>,
    now: MessageTime,
    after: Option<ExpiryCursor>,
    limit: u32,
) {
    buf.push(TAG_EXPIRE_MESSAGES);
    buf.extend_from_slice(&now.logical.to_be_bytes());
    match after {
        None => buf.push(0),
        Some(ExpiryCursor::AfterPublication(publication)) => {
            buf.push(1);
            buf.extend_from_slice(&publication.to_be_bytes());
        }
        Some(ExpiryCursor::WithinPublication(delivery)) => {
            buf.push(2);
            buf.extend_from_slice(&delivery.publication.to_be_bytes());
            buf.extend_from_slice(&delivery.index.to_be_bytes());
        }
    }
    buf.extend_from_slice(&limit.to_be_bytes());
}

pub(super) fn encode_admin_record(buf: &mut Vec<u8>, command: &AdminCommand) {
    buf.push(TAG_ADMIN);
    match command {
        AdminCommand::CreateSession { client_id } => {
            buf.push(ADMIN_CREATE_SESSION);
            let len = u32::try_from(client_id.len()).expect("client_id fits in u32");
            buf.extend_from_slice(&len.to_be_bytes());
            buf.extend_from_slice(client_id);
        }
        AdminCommand::AddRoute {
            topic,
            session,
            qos,
        } => {
            buf.push(ADMIN_ADD_ROUTE);
            let len = u32::try_from(topic.len()).expect("topic fits in u32");
            buf.extend_from_slice(&len.to_be_bytes());
            buf.extend_from_slice(topic);
            buf.extend_from_slice(&session.get().to_be_bytes());
            buf.push(qos.to_wire());
        }
        AdminCommand::DeleteSession { session } => {
            buf.push(ADMIN_DELETE_SESSION);
            buf.extend_from_slice(&session.get().to_be_bytes());
        }
        AdminCommand::CollectClosedEpochs { through } => {
            buf.push(ADMIN_COLLECT_CLOSED_EPOCHS);
            buf.extend_from_slice(&through.get().to_be_bytes());
        }
    }
}

struct Cursor<'a> {
    pub(super) bytes: &'a [u8],
    pub(super) pos: usize,
}

impl<'a> Cursor<'a> {
    pub(super) fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    fn remaining(&self) -> usize {
        self.bytes.len().saturating_sub(self.pos)
    }

    pub(super) fn take(&mut self, n: usize) -> Result<&'a [u8], OpenError> {
        let end = self.pos.checked_add(n).ok_or(OpenError::Corrupt)?;
        if end > self.bytes.len() {
            return Err(OpenError::Corrupt);
        }
        let slice = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn take_u8(&mut self) -> Result<u8, OpenError> {
        Ok(self.take(1)?[0])
    }

    fn take_u16(&mut self) -> Result<u16, OpenError> {
        let b = self.take(2)?;
        Ok(u16::from_be_bytes([b[0], b[1]]))
    }

    fn take_u32(&mut self) -> Result<u32, OpenError> {
        let b = self.take(4)?;
        Ok(u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn take_u64(&mut self) -> Result<u64, OpenError> {
        let b = self.take(8)?;
        Ok(u64::from_be_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    fn take_clock_reading(&mut self) -> Result<SessionClockReading, OpenError> {
        let mut domain = [0u8; 32];
        domain.copy_from_slice(self.take(32)?);
        Ok(SessionClockReading {
            domain,
            tick: self.take_u64()?,
            civil: self.take_u64()?,
        })
    }
}

/// The recipe of a record.
fn take_recipe(cur: &mut Cursor<'_>) -> Result<FrozenRecipe, OpenError> {
    let len = cur.take_u32()? as usize;
    let recipe = Recipe::decode_up_to(
        LAST_KIND,
        cur.take(len)?,
        STORED_TARGETS,
        STORED_TOPIC_BYTES,
    )
    .map_err(|_| OpenError::Corrupt)?;
    FrozenRecipe::freeze(recipe).map_err(|_| OpenError::Corrupt)
}

/// Runs a command again as its record says that it ran.
fn replay_command(
    store: &mut VolatileStore,
    command: &Command,
    page: Option<Page>,
) -> Result<(), OpenError> {
    match store.apply_framed(command, page).map_err(OpenError::Read)? {
        Some(applied) if !matches!(applied.reply(), StoreReply::Violation(_)) => Ok(()),
        _ => Err(OpenError::Corrupt),
    }
}

/// Applies the records of one frame again. A frame whose call wrote nothing
/// is cut from the log, but a crash before the cut leaves it: its replay is
/// refused by the state as the call was, which is why a refusal here is not
/// an error. A violation is: the state never accepted that record.
pub(super) fn replay_frame_body(body: &[u8], store: &mut VolatileStore) -> Result<(), OpenError> {
    let mut cur = Cursor::new(body);
    let count = cur.take_u16()?;
    for _ in 0..count {
        let tag = cur.take_u8()?;
        match tag {
            TAG_COMMAND => {
                let recipe = take_recipe(&mut cur)?;
                let has_payload = cur.take_u8()?;
                let payload = match has_payload {
                    0 => None,
                    1 => {
                        let plen = cur.take_u32()? as usize;
                        let pbytes = cur.take(plen)?;
                        Some(
                            SharedBytes::copy_from(pbytes, STORED_PAYLOAD_BYTES)
                                .map_err(|_| OpenError::Corrupt)?,
                        )
                    }
                    _ => return Err(OpenError::Corrupt),
                };
                replay_command(
                    store,
                    &Command {
                        recipe,
                        payload,
                        digest: None,
                    },
                    None,
                )?;
            }
            TAG_REPLAY_PAGE => {
                let cmd = Command {
                    recipe: take_recipe(&mut cur)?,
                    payload: None,
                    digest: None,
                };
                let count = usize::from(cur.take_u16()?);
                if count > usize::from(PAGE_SIZE) || cur.remaining() < count * 32 {
                    return Err(OpenError::Corrupt);
                }
                let mut served = Vec::with_capacity(count);
                for _ in 0..count {
                    let id = PublicationId::from_be_slice(cur.take(32)?);
                    served.push(id.map_err(|_| OpenError::Corrupt)?);
                }
                let length = cur.take_u32()? as usize;
                if length > STORED_TOPIC_BYTES {
                    return Err(OpenError::Corrupt);
                }
                let after = Some(cur.take(length)?.to_vec()).filter(|after| !after.is_empty());
                replay_command(store, &cmd, Some(Page { served, after }))?;
            }
            TAG_OPEN_EPOCH => {
                let attempt =
                    OpeningAttempt::from_be_slice(cur.take(24)?).map_err(|_| OpenError::Corrupt)?;
                let incarnation = StoreIncarnation::new(cur.take_u64()?);
                let after = RunEpoch::new(cur.take_u64()?);
                let cmd = OpenEpoch {
                    attempt,
                    incarnation,
                    after,
                };
                store.open_epoch(&cmd).map_err(OpenError::Read)?;
            }
            TAG_RESOLVE_AND_FENCE => {
                let op =
                    OperationId::from_be_slice(cur.take(32)?).map_err(|_| OpenError::Corrupt)?;
                let _ = store.resolve_and_fence(op);
            }
            TAG_COLLECT_RECEIPTS => {
                let origin = ReceiptOrigin {
                    incarnation: StoreIncarnation::new(cur.take_u64()?),
                    epoch: RunEpoch::new(cur.take_u64()?),
                    owner: LogicalOwnerId::new(cur.take_u64()?),
                };
                let closure = ReceiptClosure {
                    origin,
                    through: OperationSeq::new(cur.take_u64()?),
                    publication_through: PublicationSeq::new(cur.take_u64()?),
                    payload_through: PayloadSeq::new(cur.take_u64()?),
                };
                let limit = cur.take_u16()?;
                store
                    .collect_receipts(ReceiptCollection { closure, limit })
                    .map_err(OpenError::Read)?;
            }
            TAG_COLLECT_CLOSED_RECEIPTS => {
                let through = RunEpoch::new(cur.take_u64()?);
                let limit = cur.take_u16()?;
                store
                    .collect_closed_receipts(ClosedReceiptCollection { through, limit })
                    .map_err(OpenError::Read)?;
            }
            TAG_CHECKPOINT_CLOCK => {
                let expected = match cur.take_u8()? {
                    0 => None,
                    1 => Some(SessionClockAnchor {
                        reading: cur.take_clock_reading()?,
                        logical: cur.take_u64()?,
                    }),
                    _ => return Err(OpenError::Corrupt),
                };
                let reading = cur.take_clock_reading()?;
                store
                    .checkpoint_session_clock(expected, reading)
                    .map_err(OpenError::Read)?;
            }
            TAG_EXPIRE_MESSAGES => {
                let now = MessageTime {
                    logical: cur.take_u64()?,
                };
                let publication = |cur: &mut Cursor<'_>| {
                    PublicationId::from_be_slice(cur.take(32)?).map_err(|_| OpenError::Corrupt)
                };
                let after = match cur.take_u8()? {
                    0 => None,
                    1 => Some(ExpiryCursor::AfterPublication(publication(&mut cur)?)),
                    2 => Some(ExpiryCursor::WithinPublication(DeliveryId {
                        publication: publication(&mut cur)?,
                        index: cur.take_u32()?,
                    })),
                    _ => return Err(OpenError::Corrupt),
                };
                let limit = cur.take_u32()?;
                if limit == 0 || limit > MESSAGE_EXPIRY_SWEEP_PUBLICATIONS {
                    return Err(OpenError::Corrupt);
                }
                store
                    .expire_messages(now, after, limit)
                    .map_err(OpenError::Read)?;
            }
            TAG_END_DELIVERIES => {
                let count = usize::from(cur.take_u16()?);
                if count == 0
                    || count > mqttiumd_store_api::POLICY_PURGE_PAGE_ROWS
                    || cur.remaining() < count.saturating_mul(53)
                {
                    return Err(OpenError::Corrupt);
                }
                let mut removed = Vec::new();
                removed
                    .try_reserve_exact(count)
                    .map_err(|_| OpenError::Read(ReadError::AllocationFailed))?;
                for _ in 0..count {
                    let publication = PublicationId::from_be_slice(cur.take(32)?)
                        .map_err(|_| OpenError::Corrupt)?;
                    let index = cur.take_u32()?;
                    removed.push(mqttiumd_contract::message_expiry::ExpiredDelivery {
                        delivery: DeliveryId { publication, index },
                        target: SessionId::new(cur.take_u64()?),
                        payload_len: cur.take_u64()?,
                        qos: match cur.take_u8()? {
                            0 => Qos::AtMostOnce,
                            1 => Qos::AtLeastOnce,
                            2 => Qos::ExactlyOnce,
                            _ => return Err(OpenError::Corrupt),
                        },
                    });
                }
                store.end_unclaimed(&removed).map_err(OpenError::Read)?;
            }
            TAG_ADMIN => {
                let subtag = cur.take_u8()?;
                let cmd = match subtag {
                    ADMIN_CREATE_SESSION => {
                        let len = cur.take_u32()? as usize;
                        let client_id = cur.take(len)?.to_vec();
                        AdminCommand::CreateSession { client_id }
                    }
                    ADMIN_ADD_ROUTE => {
                        let len = cur.take_u32()? as usize;
                        let topic = cur.take(len)?.to_vec();
                        let session = SessionId::new(cur.take_u64()?);
                        let qos = match cur.take_u8()? {
                            0 => Qos::AtMostOnce,
                            1 => Qos::AtLeastOnce,
                            2 => Qos::ExactlyOnce,
                            _ => return Err(OpenError::Corrupt),
                        };
                        AdminCommand::AddRoute {
                            topic,
                            session,
                            qos,
                        }
                    }
                    ADMIN_DELETE_SESSION => {
                        let session = SessionId::new(cur.take_u64()?);
                        AdminCommand::DeleteSession { session }
                    }
                    ADMIN_COLLECT_CLOSED_EPOCHS => {
                        let through = RunEpoch::new(cur.take_u64()?);
                        AdminCommand::CollectClosedEpochs { through }
                    }
                    _ => return Err(OpenError::Corrupt),
                };
                let _ = store.admin(cmd);
            }
            _ => return Err(OpenError::Corrupt),
        }
    }
    if cur.pos != body.len() {
        return Err(OpenError::Corrupt);
    }
    Ok(())
}
