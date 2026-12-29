//! Explicit bounded session incarnations and receipted lifecycle changes.
//!
//! ClientID is reusable; SessionId and the opening OperationId are not.
//! A policy/binding change never changes the business revision carried by
//! existing routes, inbound markers and recipient obligations (ADR 0029).

use crate::command::{RecipeError, Sink, decode_whole, encode_header};
use crate::ids::{OperationId, Revision, SessionId};
use crate::packet::SharedBytes;

/// Bound of a ClientID: an MQTT string has no more.
pub const MAX_SESSION_CLIENT_BYTES: usize = 65_535;
/// Bound of the user name that owns a session (`OpenWillAt.owner`).
pub const MAX_SESSION_OWNER_BYTES: usize = 1024;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum SessionExpiry {
    OnDisconnect,
    Never,
    /// Finite seconds, strictly between zero and infinity.
    After(u32),
}

impl SessionExpiry {
    #[must_use]
    pub const fn from_wire(value: u32) -> Option<Self> {
        match value {
            0 => Some(Self::OnDisconnect),
            u32::MAX => Some(Self::Never),
            value => Some(Self::After(value)),
        }
    }

    #[must_use]
    pub const fn to_wire(self) -> u32 {
        match self {
            Self::OnDisconnect => 0,
            Self::Never => u32::MAX,
            Self::After(value) => value,
        }
    }
}

/// Immutable durable detachment occurrence. A missing deadline retains forever.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct SessionDetachment {
    pub operation: OperationId,
    pub deadline: Option<u64>,
}

impl SessionDetachment {
    /// Validate the policy-dependent shape before a durable row becomes a
    /// scheduling fact. Logical time starts at zero, so a finite deadline
    /// cannot precede the interval itself, even without the original sample.
    #[must_use]
    pub fn valid_for(self, expiry: SessionExpiry) -> bool {
        match (expiry, self.deadline) {
            (SessionExpiry::Never, None) => true,
            (SessionExpiry::After(_), Some(deadline)) => expiry
                .deadline(0)
                .flatten()
                .is_some_and(|minimum| deadline >= minimum),
            _ => false,
        }
    }
}

impl SessionExpiry {
    /// Logical nanoseconds. Overflow refuses the command, never expires early.
    pub fn deadline(self, observed_at: u64) -> Option<Option<u64>> {
        match self {
            Self::OnDisconnect => Some(Some(observed_at)),
            Self::Never => Some(None),
            Self::After(seconds) if seconds > 0 && seconds < u32::MAX => observed_at
                .checked_add(u64::from(seconds).checked_mul(1_000_000_000)?)
                .map(Some),
            Self::After(_) => None,
        }
    }
}

/// A durable attachment guard, separate from business revision/transport generation.
/// None is reserved for legacy administrative fixture sessions.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct SessionGuard {
    pub session: SessionId,
    pub opened_by: Option<OperationId>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum SessionEndReason {
    Disconnect,
    TransportLost,
    Replaced,
    Startup,
    /// The session's user lost its access at a policy reload: the session
    /// ends whatever its expiry, and its Will is not published.
    PolicyRevoked,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum SessionAction {
    /// Will-aware Open, new kind8/action5. None explicitly replaces an old Will.
    /// `owner` is the user name the session belongs to; None is the one
    /// shared anonymous principal. Action5/7 carry no owner and at most a
    /// QoS 1 Will; action8 carries the rest, and action9 the properties of the
    /// Will besides.
    OpenWillAt {
        client_id: SharedBytes,
        expected: Option<SessionGuard>,
        clean_start: bool,
        expiry: SessionExpiry,
        now: u64,
        will: Option<crate::will::WillSpec>,
        owner: Option<SharedBytes>,
    },
    /// Cancel or publish this exact attachment's Will, then apply retention.
    /// The captured closure observation never moves on retry/Resolve.
    EndWill {
        guard: SessionGuard,
        expiry: SessionExpiry,
        observed_at: u64,
        publish: bool,
    },
    Open {
        client_id: SharedBytes,
        expected: Option<SessionGuard>,
        clean_start: bool,
        expiry: SessionExpiry,
    },
    /// Time-aware Open. Legacy Open has unchanged canonical bytes and cannot
    /// establish a finite policy without an admissible logical observation.
    OpenAt {
        client_id: SharedBytes,
        expected: Option<SessionGuard>,
        clean_start: bool,
        expiry: SessionExpiry,
        now: u64,
    },
    /// Captured transport closure; retries keep this original observation.
    Detach {
        guard: SessionGuard,
        expiry: SessionExpiry,
        observed_at: u64,
    },
    /// Conditional expiry of exactly one durable offline occurrence.
    Expire {
        guard: SessionGuard,
        detached: SessionDetachment,
        now: u64,
    },
    /// Terminate only this exact attachment. Persistent transport detachment
    /// without a policy change does not need a durable lifecycle command.
    Close {
        guard: SessionGuard,
        reason: SessionEndReason,
    },
}

impl SessionAction {
    /// A session open, in any of its forms.
    #[must_use]
    pub const fn opens(&self) -> bool {
        match self {
            Self::Open { .. } | Self::OpenAt { .. } | Self::OpenWillAt { .. } => true,
            Self::Close { .. }
            | Self::Detach { .. }
            | Self::Expire { .. }
            | Self::EndWill { .. } => false,
        }
    }

    /// The bytes of its fields without a fixed length.
    pub(crate) fn varying(&self) -> usize {
        match self {
            Self::OpenWillAt {
                client_id,
                will,
                owner,
                ..
            } => {
                let will = will.as_ref().map_or(0, crate::will::WillSpec::varying);
                client_id.len() + will + owner.as_ref().map_or(0, SharedBytes::len)
            }
            Self::Open { client_id, .. } | Self::OpenAt { client_id, .. } => client_id.len(),
            Self::Close { .. }
            | Self::Detach { .. }
            | Self::Expire { .. }
            | Self::EndWill { .. } => 0,
        }
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct SessionLifecycle {
    pub operation: OperationId,
    pub action: SessionAction,
}

/// Cancelled responsibilities are not successful recipient deliveries.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct SessionCancellations {
    pub inbound: u32,
    pub deliveries: u32,
    pub routes: u32,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum SessionChange {
    Opened {
        session: SessionId,
        revision: Revision,
        session_present: bool,
        expiry: SessionExpiry,
        retired: Option<SessionId>,
        route_revision: Revision,
        cancelled: SessionCancellations,
    },
    Detached {
        session: SessionId,
        expiry: SessionExpiry,
        detached: SessionDetachment,
    },
    Closed {
        session: SessionId,
        route_revision: Revision,
        cancelled: SessionCancellations,
    },
}

impl SessionLifecycle {
    pub(crate) fn check(&self) -> Result<(), RecipeError> {
        if let SessionAction::Open { client_id, .. }
        | SessionAction::OpenAt { client_id, .. }
        | SessionAction::OpenWillAt { client_id, .. } = &self.action
            && (client_id.is_empty()
                || client_id.len() > MAX_SESSION_CLIENT_BYTES
                || client_id.as_slice().contains(&0)
                || core::str::from_utf8(client_id.as_slice()).is_err())
        {
            return Err(RecipeError::InvalidField("session_client_id"));
        }
        if let SessionAction::OpenWillAt {
            will: Some(will), ..
        } = &self.action
        {
            will.check()?;
        }
        if let SessionAction::OpenWillAt {
            owner: Some(owner), ..
        } = &self.action
            && (owner.len() > MAX_SESSION_OWNER_BYTES
                || owner.as_slice().contains(&0)
                || core::str::from_utf8(owner.as_slice()).is_err())
        {
            return Err(RecipeError::InvalidField("session_owner"));
        }
        match &self.action {
            SessionAction::Open {
                expiry: SessionExpiry::After(_),
                ..
            } => return Err(RecipeError::InvalidField("legacy_session_expiry")),
            SessionAction::OpenWillAt {
                expiry: SessionExpiry::After(value),
                ..
            }
            | SessionAction::EndWill {
                expiry: SessionExpiry::After(value),
                ..
            }
            | SessionAction::OpenAt {
                expiry: SessionExpiry::After(value),
                ..
            }
            | SessionAction::Detach {
                expiry: SessionExpiry::After(value),
                ..
            } if *value == 0 || *value == u32::MAX => {
                return Err(RecipeError::InvalidField("session_expiry"));
            }
            SessionAction::Detach {
                expiry,
                observed_at,
                ..
            }
            | SessionAction::EndWill {
                expiry,
                observed_at,
                ..
            } if expiry.deadline(*observed_at).is_none() => {
                return Err(RecipeError::InvalidField("session_deadline"));
            }
            _ => {}
        }
        Ok(())
    }

    /// Appends the canonical kind-8 recipe bytes (including the 7-byte header) to `out`.
    pub fn encode_canonical(&self, out: &mut impl Sink) -> Result<(), RecipeError> {
        self.check()?;
        encode_header(out);
        self.encode(out);
        Ok(())
    }

    /// Decodes a canonical kind-8 body (the bytes after the 7-byte recipe header).
    pub fn decode_canonical_body(bytes: &[u8]) -> Result<Self, RecipeError> {
        decode_whole(bytes, |reader| Self::decode(&mut reader.bytes), Self::check)
    }

    /// Writes the recipe from its kind on.
    pub fn encode(&self, out: &mut impl Sink) {
        out.push(8);
        out.extend_from_slice(&self.operation.to_be_bytes());
        self.action.encode(out);
    }

    /// Reads what follows the kind in what [`Self::encode`] writes; the check is
    /// yet to do.
    pub fn decode(bytes: &mut &[u8]) -> Result<Self, RecipeError> {
        let operation = read_operation(bytes)?;
        let action = SessionAction::decode(bytes)?;
        Ok(Self { operation, action })
    }
}

impl SessionAction {
    /// Writes it from its tag on. Existing tags keep their bytes.
    pub fn encode(&self, out: &mut impl Sink) {
        match self {
            Self::OpenWillAt {
                client_id,
                expected,
                clean_start,
                expiry,
                now,
                will,
                owner,
            } => {
                let tag = armed_tag(will.as_ref(), owner.as_ref());
                out.push(tag);
                encode_opening(out, *clean_start, *expiry, *expected, client_id, *now);
                encode_armed(out, tag, will.as_ref(), owner.as_ref());
            }
            Self::EndWill {
                guard,
                expiry,
                observed_at,
                publish,
            } => {
                out.push(6);
                encode_guard(out, *guard);
                encode_expiry(out, *expiry);
                out.extend_from_slice(&observed_at.to_be_bytes());
                out.push(u8::from(*publish));
            }
            Self::Open {
                client_id,
                expected,
                clean_start,
                expiry,
            } => {
                out.push(0);
                out.push(u8::from(*clean_start));
                out.push(match expiry {
                    SessionExpiry::OnDisconnect => 0,
                    SessionExpiry::Never => 1,
                    SessionExpiry::After(_) => panic!("checked legacy recipe"),
                });
                out.push(u8::from(expected.is_some()));
                if let Some(guard) = expected {
                    encode_guard(out, *guard);
                }
                out.extend_from_slice(&(client_id.len() as u16).to_be_bytes());
                out.extend_from_slice(client_id.as_slice());
            }
            Self::OpenAt {
                client_id,
                expected,
                clean_start,
                expiry,
                now,
            } => {
                out.push(2);
                encode_opening(out, *clean_start, *expiry, *expected, client_id, *now);
            }
            Self::Detach {
                guard,
                expiry,
                observed_at,
            } => {
                out.push(3);
                encode_guard(out, *guard);
                encode_expiry(out, *expiry);
                out.extend_from_slice(&observed_at.to_be_bytes());
            }
            Self::Expire {
                guard,
                detached,
                now,
            } => {
                out.push(4);
                encode_guard(out, *guard);
                out.extend_from_slice(&detached.operation.to_be_bytes());
                out.push(u8::from(detached.deadline.is_some()));
                if let Some(deadline) = detached.deadline {
                    out.extend_from_slice(&deadline.to_be_bytes());
                }
                out.extend_from_slice(&now.to_be_bytes());
            }
            Self::Close { guard, reason } => {
                out.push(1);
                encode_guard(out, *guard);
                out.push(match reason {
                    SessionEndReason::Disconnect => 0,
                    SessionEndReason::TransportLost => 1,
                    SessionEndReason::Replaced => 2,
                    SessionEndReason::Startup => 3,
                    SessionEndReason::PolicyRevoked => 4,
                });
            }
        }
    }

    /// Reads what [`Self::encode`] writes.
    pub fn decode(bytes: &mut &[u8]) -> Result<Self, RecipeError> {
        Ok(match read_byte(bytes)? {
            tag @ (5 | 7 | 8 | 9) => {
                let (clean_start, expiry, expected, client_id, now) = read_opening(bytes)?;
                let (will, owner) = read_armed(bytes, tag)?;
                Self::OpenWillAt {
                    client_id,
                    expected,
                    clean_start,
                    expiry,
                    now,
                    will,
                    owner,
                }
            }
            6 => Self::EndWill {
                guard: read_guard(bytes)?,
                expiry: read_expiry(bytes)?,
                observed_at: read_u64(bytes)?,
                publish: read_bool(bytes)?,
            },
            0 => {
                let clean_start = read_bool(bytes)?;
                let expiry = match read_byte(bytes)? {
                    0 => SessionExpiry::OnDisconnect,
                    1 => SessionExpiry::Never,
                    _ => return Err(RecipeError::InvalidField("session_expiry")),
                };
                let expected = if read_bool(bytes)? {
                    Some(read_guard(bytes)?)
                } else {
                    None
                };
                let raw = take(bytes, 2)?;
                let len = usize::from(u16::from_be_bytes([raw[0], raw[1]]));
                let client_id = SharedBytes::copy_from(take(bytes, len)?, MAX_SESSION_CLIENT_BYTES)
                    .map_err(|_| RecipeError::AllocationFailed)?;
                Self::Open {
                    client_id,
                    expected,
                    clean_start,
                    expiry,
                }
            }
            1 => {
                let guard = read_guard(bytes)?;
                let reason = match read_byte(bytes)? {
                    0 => SessionEndReason::Disconnect,
                    1 => SessionEndReason::TransportLost,
                    2 => SessionEndReason::Replaced,
                    3 => SessionEndReason::Startup,
                    4 => SessionEndReason::PolicyRevoked,
                    _ => return Err(RecipeError::InvalidField("session_end_reason")),
                };
                Self::Close { guard, reason }
            }
            2 => {
                let (clean_start, expiry, expected, client_id, now) = read_opening(bytes)?;
                Self::OpenAt {
                    client_id,
                    expected,
                    clean_start,
                    expiry,
                    now,
                }
            }
            3 => {
                let guard = read_guard(bytes)?;
                let expiry = read_expiry(bytes)?;
                let observed_at = read_u64(bytes)?;
                Self::Detach {
                    guard,
                    expiry,
                    observed_at,
                }
            }
            4 => {
                let guard = read_guard(bytes)?;
                let operation = read_operation(bytes)?;
                let deadline = if read_bool(bytes)? {
                    Some(read_u64(bytes)?)
                } else {
                    None
                };
                let now = read_u64(bytes)?;
                Self::Expire {
                    guard,
                    detached: SessionDetachment {
                        operation,
                        deadline,
                    },
                    now,
                }
            }
            _ => return Err(RecipeError::InvalidField("session_action")),
        })
    }
}

/// What an opening is made of, before its Will: whether it starts clean, its
/// expiry, the session that it expects, its client identifier and its instant.
pub type Opening = (bool, SessionExpiry, Option<SessionGuard>, SharedBytes, u64);

pub fn encode_opening(
    out: &mut impl Sink,
    clean_start: bool,
    expiry: SessionExpiry,
    expected: Option<SessionGuard>,
    client_id: &SharedBytes,
    now: u64,
) {
    out.push(u8::from(clean_start));
    encode_expiry(out, expiry);
    out.push(u8::from(expected.is_some()));
    if let Some(guard) = expected {
        encode_guard(out, guard);
    }
    out.extend_from_slice(&(client_id.len() as u16).to_be_bytes());
    out.extend_from_slice(client_id.as_slice());
    out.extend_from_slice(&now.to_be_bytes());
}

pub fn read_opening(bytes: &mut &[u8]) -> Result<Opening, RecipeError> {
    let clean_start = read_bool(bytes)?;
    let expiry = read_expiry(bytes)?;
    let expected = if read_bool(bytes)? {
        Some(read_guard(bytes)?)
    } else {
        None
    };
    let raw = take(bytes, 2)?;
    let len = usize::from(u16::from_be_bytes([raw[0], raw[1]]));
    let client_id = SharedBytes::copy_from(take(bytes, len)?, MAX_SESSION_CLIENT_BYTES)
        .map_err(|_| RecipeError::AllocationFailed)?;
    let now = read_u64(bytes)?;
    Ok((clean_start, expiry, expected, client_id, now))
}

/// The one tag of an opening with this Will and this owner: 9 for the properties
/// of a Will, 8 for an owner or for a Will at another QoS than 1 without them, 7
/// for a Will with RETAIN, 5 for any other.
#[must_use]
pub fn armed_tag(will: Option<&crate::will::WillSpec>, owner: Option<&SharedBytes>) -> u8 {
    if will.is_some_and(|spec| spec.properties != Default::default()) {
        9
    } else if owner.is_some()
        || will.is_some_and(|spec| spec.qos != crate::packet::Qos::AtLeastOnce)
    {
        8
    } else if will.is_some_and(|spec| spec.retain) {
        7
    } else {
        5
    }
}

/// Writes the owner of a session, or that it has none.
pub fn encode_owner(out: &mut impl Sink, owner: Option<&SharedBytes>) {
    out.push(u8::from(owner.is_some()));
    if let Some(owner) = owner {
        out.extend_from_slice(&(owner.len() as u16).to_be_bytes());
        out.extend_from_slice(owner.as_slice());
    }
}

/// Reads what [`encode_owner`] writes.
pub fn read_owner(bytes: &mut &[u8]) -> Result<Option<SharedBytes>, RecipeError> {
    Ok(if read_bool(bytes)? {
        let raw = take(bytes, 2)?;
        let n = usize::from(u16::from_be_bytes([raw[0], raw[1]]));
        if n > MAX_SESSION_OWNER_BYTES {
            return Err(RecipeError::InvalidField("session_owner"));
        }
        Some(
            SharedBytes::copy_from(take(bytes, n)?, MAX_SESSION_OWNER_BYTES)
                .map_err(|_| RecipeError::AllocationFailed)?,
        )
    } else {
        None
    })
}

/// Writes the owner and the Will of an opening of this tag.
pub fn encode_armed(
    out: &mut impl Sink,
    tag: u8,
    will: Option<&crate::will::WillSpec>,
    owner: Option<&SharedBytes>,
) {
    if tag >= 8 {
        encode_owner(out, owner);
    }
    out.push(u8::from(will.is_some()));
    if let Some(spec) = will {
        if tag >= 8 {
            out.push(u8::from(spec.retain));
            out.push(spec.qos.to_wire());
        }
        spec.encode(out, tag == 9);
    }
}

/// Refuses the owner and the Will, read under this tag, that [`armed_tag`] gives
/// another one.
pub fn check_armed(
    tag: u8,
    will: Option<&crate::will::WillSpec>,
    owner: Option<&SharedBytes>,
) -> Result<(), RecipeError> {
    // Action9 is the only form of the properties of a Will, action8
    // that of an owner or of a Will at another QoS than 1 without
    // them. None is an alias of another.
    if tag == 9 && will.is_none_or(|spec| spec.properties == Default::default()) {
        return Err(RecipeError::InvalidField("noncanonical_open_will"));
    }
    if tag == 8
        && owner.is_none()
        && will.is_none_or(|spec| spec.qos == crate::packet::Qos::AtLeastOnce)
    {
        return Err(RecipeError::InvalidField("noncanonical_open_will"));
    }
    Ok(())
}

/// Reads what [`encode_armed`] writes, and refuses what [`armed_tag`] gives
/// another tag.
pub fn read_armed(
    bytes: &mut &[u8],
    tag: u8,
) -> Result<(Option<crate::will::WillSpec>, Option<SharedBytes>), RecipeError> {
    let owner = if tag >= 8 { read_owner(bytes)? } else { None };
    let will = if read_bool(bytes)? {
        let (retain, qos) = if tag >= 8 {
            let retain = read_bool(bytes)?;
            let qos = crate::packet::Qos::from_wire(read_byte(bytes)?)
                .ok_or(RecipeError::InvalidField("will_qos"))?;
            (retain, qos)
        } else {
            (tag == 7, crate::packet::Qos::AtLeastOnce)
        };
        let mut reader = crate::command::Reader { bytes };
        let mut value = crate::will::WillSpec::decode(&mut reader, retain, tag == 9)?;
        *bytes = reader.bytes;
        value.qos = qos;
        Some(value)
    } else if tag == 7 {
        return Err(RecipeError::InvalidField("retained_will_required"));
    } else {
        None
    };
    check_armed(tag, will.as_ref(), owner.as_ref())?;
    Ok((will, owner))
}

pub fn encode_expiry(out: &mut impl Sink, expiry: SessionExpiry) {
    match expiry {
        SessionExpiry::OnDisconnect => out.push(0),
        SessionExpiry::Never => out.push(1),
        SessionExpiry::After(value) => {
            out.push(2);
            out.extend_from_slice(&value.to_be_bytes());
        }
    }
}
pub fn read_expiry(bytes: &mut &[u8]) -> Result<SessionExpiry, RecipeError> {
    match read_byte(bytes)? {
        0 => Ok(SessionExpiry::OnDisconnect),
        1 => Ok(SessionExpiry::Never),
        2 => {
            let value = u32::from_be_bytes(
                take(bytes, 4)?
                    .try_into()
                    .map_err(|_| RecipeError::Truncated)?,
            );
            if value == 0 || value == u32::MAX {
                return Err(RecipeError::InvalidField("session_expiry"));
            }
            Ok(SessionExpiry::After(value))
        }
        _ => Err(RecipeError::InvalidField("session_expiry")),
    }
}
fn read_u64(bytes: &mut &[u8]) -> Result<u64, RecipeError> {
    Ok(u64::from_be_bytes(
        take(bytes, 8)?
            .try_into()
            .map_err(|_| RecipeError::Truncated)?,
    ))
}

pub fn encode_guard(out: &mut impl Sink, guard: SessionGuard) {
    out.extend_from_slice(&guard.session.to_be_bytes());
    out.push(u8::from(guard.opened_by.is_some()));
    if let Some(operation) = guard.opened_by {
        out.extend_from_slice(&operation.to_be_bytes());
    }
}

fn take<'a>(bytes: &mut &'a [u8], length: usize) -> Result<&'a [u8], RecipeError> {
    if bytes.len() < length {
        return Err(RecipeError::Truncated);
    }
    let (head, tail) = bytes.split_at(length);
    *bytes = tail;
    Ok(head)
}

fn read_byte(bytes: &mut &[u8]) -> Result<u8, RecipeError> {
    Ok(take(bytes, 1)?[0])
}

fn read_bool(bytes: &mut &[u8]) -> Result<bool, RecipeError> {
    match read_byte(bytes)? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(RecipeError::InvalidField("session_flag")),
    }
}

fn read_operation(bytes: &mut &[u8]) -> Result<OperationId, RecipeError> {
    OperationId::from_be_slice(take(bytes, 32)?).map_err(|_| RecipeError::Truncated)
}

pub fn read_guard(bytes: &mut &[u8]) -> Result<SessionGuard, RecipeError> {
    let raw = take(bytes, 8)?;
    let session = SessionId::new(u64::from_be_bytes(
        raw.try_into().map_err(|_| RecipeError::Truncated)?,
    ));
    let opened_by = if read_bool(bytes)? {
        Some(read_operation(bytes)?)
    } else {
        None
    };
    Ok(SessionGuard { session, opened_by })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::command::Recipe;
    use crate::ids::{LogicalOwnerId, OperationSeq, RunEpoch, StoreIncarnation};
    use crate::receipts::{RECEIPT_DATA_WINDOW, RECEIPT_WINDOW, ReceiptClass};

    fn operation(n: u64) -> OperationId {
        OperationId::new(
            StoreIncarnation::new(11),
            RunEpoch::new(2),
            LogicalOwnerId::new(0),
            OperationSeq::new(n),
        )
    }

    fn roundtrip(action: SessionAction) -> Vec<u8> {
        let recipe = Recipe::SessionLifecycle(SessionLifecycle {
            operation: operation(8),
            action,
        });
        let mut bytes = Vec::new();
        recipe.encode_canonical(&mut bytes).unwrap();
        assert_eq!(bytes[6], 8);
        assert_eq!(Recipe::decode_canonical(&bytes, 16, 1024).unwrap(), recipe);
        for length in 0..bytes.len() {
            assert!(Recipe::decode_canonical(&bytes[..length], 16, 1024).is_err());
        }
        let mut trailing = bytes.clone();
        trailing.push(0);
        assert_eq!(
            Recipe::decode_canonical(&trailing, 16, 1024),
            Err(RecipeError::TrailingBytes)
        );
        bytes
    }

    #[test]
    fn the_lifecycle_encoding_keeps_policy_clean_start_and_each_attachment_guard() {
        for expected in [
            None,
            Some(SessionGuard {
                session: SessionId::new(3),
                opened_by: None,
            }),
            Some(SessionGuard {
                session: SessionId::new(3),
                opened_by: Some(operation(7)),
            }),
        ] {
            for clean_start in [false, true] {
                for expiry in [SessionExpiry::OnDisconnect, SessionExpiry::Never] {
                    roundtrip(SessionAction::Open {
                        client_id: SharedBytes::copy_from(b"client", 1024).unwrap(),
                        expected,
                        clean_start,
                        expiry,
                    });
                }
            }
        }
        for reason in [
            SessionEndReason::Disconnect,
            SessionEndReason::TransportLost,
            SessionEndReason::Replaced,
            SessionEndReason::Startup,
            SessionEndReason::PolicyRevoked,
        ] {
            roundtrip(SessionAction::Close {
                guard: SessionGuard {
                    session: SessionId::new(3),
                    opened_by: Some(operation(7)),
                },
                reason,
            });
        }
    }

    fn will(retain: bool, qos: crate::packet::Qos) -> crate::will::WillSpec {
        crate::will::WillSpec {
            retain,
            qos,
            topic: SharedBytes::copy_from(b"will/topic", 1024).unwrap(),
            payload: SharedBytes::copy_from(b"gone", 1024).unwrap(),
            properties: Default::default(),
        }
    }

    fn open_will(will: Option<crate::will::WillSpec>, owner: Option<SharedBytes>) -> SessionAction {
        SessionAction::OpenWillAt {
            client_id: SharedBytes::copy_from(b"client", 1024).unwrap(),
            expected: Some(SessionGuard {
                session: SessionId::new(3),
                opened_by: Some(operation(7)),
            }),
            clean_start: false,
            expiry: SessionExpiry::After(60),
            now: 1_234,
            will,
            owner,
        }
    }

    #[test]
    fn open_will_at_round_trips_its_owner_and_every_will_qos() {
        use crate::packet::Qos;
        let alice = || Some(SharedBytes::copy_from(b"alice", 1024).unwrap());
        let empty = || Some(SharedBytes::copy_from(b"", 1024).unwrap());
        for owner in [None, alice(), empty()] {
            roundtrip(open_will(None, owner.clone()));
            for retain in [false, true] {
                for qos in [Qos::AtMostOnce, Qos::AtLeastOnce, Qos::ExactlyOnce] {
                    roundtrip(open_will(Some(will(retain, qos)), owner.clone()));
                }
            }
        }
        // No owner and a QoS 1 Will keep the bytes of action5/7.
        assert_eq!(roundtrip(open_will(None, None))[39], 5);
        assert_eq!(
            roundtrip(open_will(Some(will(true, Qos::AtLeastOnce)), None))[39],
            7
        );
        assert_eq!(roundtrip(open_will(None, alice()))[39], 8);
        assert_eq!(
            roundtrip(open_will(Some(will(false, Qos::ExactlyOnce)), None))[39],
            8
        );
    }

    #[test]
    fn open_will_at_action8_has_no_alias_of_action5_or_7() {
        use crate::packet::Qos;
        let owned = roundtrip(open_will(
            Some(will(false, Qos::AtLeastOnce)),
            Some(SharedBytes::copy_from(b"a", 1024).unwrap()),
        ));
        // Drop the owner (presence 1, length 2, one byte) and clear the bit.
        let at = owned.len() - (1 + 1 + 1 + 2 + 10 + 4 + 4) - (2 + 1) - 1;
        assert_eq!(owned[at], 1);
        let mut alias = owned[..at].to_vec();
        alias.push(0);
        alias.extend_from_slice(&owned[at + 4..]);
        assert_eq!(
            Recipe::decode_canonical(&alias, 16, 1024),
            Err(RecipeError::InvalidField("noncanonical_open_will"))
        );
        let mut wrong_qos = owned.clone();
        let qos_at = owned.len() - (2 + 10 + 4 + 4) - 1;
        assert_eq!(wrong_qos[qos_at], 1);
        wrong_qos[qos_at] = 3;
        assert_eq!(
            Recipe::decode_canonical(&wrong_qos, 16, 1024),
            Err(RecipeError::InvalidField("will_qos"))
        );
        let bad_owner = Recipe::SessionLifecycle(SessionLifecycle {
            operation: operation(8),
            action: open_will(None, Some(SharedBytes::copy_from(b"a\0", 1024).unwrap())),
        });
        assert!(matches!(
            bad_owner.encode_canonical(&mut Vec::new()),
            Err(RecipeError::InvalidField("session_owner"))
        ));
    }

    #[test]
    fn an_invalid_policy_or_flag_has_no_canonical_alias() {
        let bytes = roundtrip(SessionAction::Open {
            client_id: SharedBytes::copy_from(b"client", 1024).unwrap(),
            expected: None,
            clean_start: false,
            expiry: SessionExpiry::Never,
        });
        for index in [40, 41, 42] {
            let mut wrong = bytes.clone();
            wrong[index] = 2;
            assert!(matches!(
                Recipe::decode_canonical(&wrong, 16, 1024),
                Err(RecipeError::InvalidField(_))
            ));
        }
    }

    #[test]
    fn close_has_reserved_capacity_and_open_cannot_make_a_control_chain() {
        let close = Recipe::SessionLifecycle(SessionLifecycle {
            operation: operation(8),
            action: SessionAction::Close {
                guard: SessionGuard {
                    session: SessionId::new(3),
                    opened_by: None,
                },
                reason: SessionEndReason::Disconnect,
            },
        });
        assert_eq!(ReceiptClass::of(&close), ReceiptClass::Control);
        let open = Recipe::SessionLifecycle(SessionLifecycle {
            operation: operation(8),
            action: SessionAction::Open {
                client_id: SharedBytes::copy_from(b"x", 1024).unwrap(),
                expected: None,
                clean_start: false,
                expiry: SessionExpiry::Never,
            },
        });
        assert_eq!(ReceiptClass::of(&open), ReceiptClass::Open);
        assert_eq!(RECEIPT_WINDOW - RECEIPT_DATA_WINDOW, 128 + 128 + 256);
    }

    #[test]
    fn finite_wire_intervals_are_supported_without_reclassifying_zero_or_infinity() {
        for value in [1, 2, u32::MAX - 1] {
            assert!(
                SessionExpiry::from_wire(value).is_some(),
                "finite_interval_rejected"
            );
            assert_eq!(SessionExpiry::from_wire(value).unwrap().to_wire(), value);
        }
        assert_eq!(
            RECEIPT_WINDOW - RECEIPT_DATA_WINDOW,
            128 + 128 + 256,
            "finite_detach_and_expire_have_insufficient_continuation_reserve"
        );
    }

    #[test]
    fn wire_values_have_exact_retention_policies() {
        assert_eq!(
            SessionExpiry::from_wire(0),
            Some(SessionExpiry::OnDisconnect)
        );
        assert_eq!(
            SessionExpiry::from_wire(u32::MAX),
            Some(SessionExpiry::Never)
        );
        assert_eq!(SessionExpiry::from_wire(1), Some(SessionExpiry::After(1)));
        assert_eq!(
            SessionExpiry::from_wire(u32::MAX - 1),
            Some(SessionExpiry::After(u32::MAX - 1))
        );
    }

    #[test]
    fn timed_actions_preserve_the_original_observation_and_detachment() {
        let guard = SessionGuard {
            session: SessionId::new(3),
            opened_by: Some(operation(2)),
        };
        for expiry in [
            SessionExpiry::OnDisconnect,
            SessionExpiry::Never,
            SessionExpiry::After(1),
            SessionExpiry::After(u32::MAX - 1),
        ] {
            roundtrip(SessionAction::OpenAt {
                client_id: SharedBytes::copy_from(b"timed", 1024).unwrap(),
                expected: Some(guard),
                clean_start: false,
                expiry,
                now: 1_234_567_890,
            });
            roundtrip(SessionAction::Detach {
                guard,
                expiry,
                observed_at: 1_234_567_890,
            });
        }
        for deadline in [None, Some(0), Some(u64::MAX)] {
            roundtrip(SessionAction::Expire {
                guard,
                detached: SessionDetachment {
                    operation: operation(7),
                    deadline,
                },
                now: u64::MAX,
            });
        }
    }

    #[test]
    fn finite_deadline_math_refuses_aliases_and_overflow() {
        assert_eq!(
            SessionExpiry::After(1).deadline(999_999_999),
            Some(Some(1_999_999_999))
        );
        assert_eq!(
            SessionExpiry::After(u32::MAX - 1).deadline(0),
            Some(Some(u64::from(u32::MAX - 1) * 1_000_000_000))
        );
        assert_eq!(SessionExpiry::Never.deadline(u64::MAX), Some(None));
        assert_eq!(SessionExpiry::After(1).deadline(u64::MAX), None);
        for seconds in [0, u32::MAX] {
            let recipe = Recipe::SessionLifecycle(SessionLifecycle {
                operation: operation(8),
                action: SessionAction::OpenAt {
                    client_id: SharedBytes::copy_from(b"invalid", 1024).unwrap(),
                    expected: None,
                    clean_start: false,
                    expiry: SessionExpiry::After(seconds),
                    now: 0,
                },
            });
            assert!(matches!(
                recipe.encode_canonical(&mut Vec::new()),
                Err(RecipeError::InvalidField("session_expiry"))
            ));
        }
        let recipe = Recipe::SessionLifecycle(SessionLifecycle {
            operation: operation(8),
            action: SessionAction::Open {
                client_id: SharedBytes::copy_from(b"legacy", 1024).unwrap(),
                expected: None,
                clean_start: false,
                expiry: SessionExpiry::After(1),
            },
        });
        assert!(matches!(
            recipe.encode_canonical(&mut Vec::new()),
            Err(RecipeError::InvalidField("legacy_session_expiry"))
        ));
    }

    #[test]
    fn a_detachment_deadline_must_have_a_possible_nonnegative_observation() {
        for expiry in [
            SessionExpiry::OnDisconnect,
            SessionExpiry::Never,
            SessionExpiry::After(0),
            SessionExpiry::After(1),
            SessionExpiry::After(u32::MAX - 1),
            SessionExpiry::After(u32::MAX),
        ] {
            let minimum = expiry.deadline(0).flatten();
            for deadline in [
                None,
                Some(0),
                Some(999_999_999),
                Some(1_000_000_000),
                minimum,
                Some(u64::MAX),
            ] {
                let detached = SessionDetachment {
                    operation: operation(7),
                    deadline,
                };
                let expected = match (expiry, deadline) {
                    (SessionExpiry::Never, None) => true,
                    (SessionExpiry::After(seconds), Some(deadline))
                        if seconds > 0 && seconds < u32::MAX =>
                    {
                        deadline >= u64::from(seconds) * 1_000_000_000
                    }
                    _ => false,
                };
                assert_eq!(detached.valid_for(expiry), expected);
            }
        }
    }
}
