//! A stored message: its publication, its payload and what holds each.

use std::sync::Arc;

use mqttiumd_contract::ids::{
    OperationId, OperationSeq, PayloadId, PayloadSeq, PublicationId, SessionId,
};
use mqttiumd_contract::message_expiry::MessageExpiry;
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::properties::PublishProperties;
use mqttiumd_contract::scoped_map::ScopedKey;
use mqttiumd_store_api::{PublicationRecord, publication_bytes};

use crate::VolatileStore;
use crate::content::Content;
use crate::order::Deliveries;

/// The row of a publication. It does not have its own identity, which its
/// methods ask for.
#[derive(Clone, Debug)]
pub(crate) struct VPublication {
    pub expiry: Option<Box<MessageExpiry>>,
    pub properties: Option<Arc<PublishProperties>>,
    pub source: SessionId,
    pub topic: SharedBytes,
    pub qos: Qos,
    pub retain: bool,
    pub names: Names,
    /// Its live deliveries.
    pub deliveries: Deliveries,
}

/// The identities a publication names: the operation that stored it, its
/// payload and, for a copy of a retained message, the message it copies. The
/// first two are of the run and the owner of the publication as a rule, and
/// are kept then by their numbers.
#[derive(Clone, Debug)]
pub(crate) enum Names {
    Near(OperationSeq, PayloadSeq),
    Far(Box<Far>),
}

#[derive(Clone, Debug)]
pub(crate) struct Far {
    operation: OperationId,
    payload: PayloadId,
    retained_version: Option<PublicationId>,
}

impl Names {
    #[inline]
    pub(crate) fn of(
        id: PublicationId,
        operation: OperationId,
        payload: PayloadId,
        retained_version: Option<PublicationId>,
    ) -> Self {
        let near = operation.scope() == id.scope() && payload.scope() == id.scope();
        if near && retained_version.is_none() {
            Self::Near(operation.sequence(), payload.sequence())
        } else {
            Self::Far(Box::new(Far {
                operation,
                payload,
                retained_version,
            }))
        }
    }
}

impl VPublication {
    #[inline]
    pub(crate) fn expiry(&self) -> Option<MessageExpiry> {
        self.expiry.as_deref().copied()
    }

    /// The payload of this publication, which is `id`.
    #[inline]
    pub(crate) fn payload(&self, id: PublicationId) -> PayloadId {
        match &self.names {
            Names::Near(_, payload) => PayloadId::from_parts(id.scope(), *payload),
            Names::Far(names) => names.payload,
        }
    }

    /// The operation that stored this publication, which is `id`.
    fn operation(&self, id: PublicationId) -> OperationId {
        match &self.names {
            Names::Near(operation, _) => OperationId::from_parts(id.scope(), *operation),
            Names::Far(names) => names.operation,
        }
    }

    /// The retained message it is a copy of.
    #[inline]
    pub(crate) fn retained_version(&self) -> Option<PublicationId> {
        match &self.names {
            Names::Near(..) => None,
            Names::Far(names) => names.retained_version,
        }
    }

    #[cfg(test)]
    pub(crate) fn copies(&mut self, id: PublicationId, version: PublicationId) {
        self.names = Names::of(id, self.operation(id), self.payload(id), Some(version));
    }

    pub(crate) fn record(&self, id: PublicationId) -> PublicationRecord {
        PublicationRecord {
            expiry: self.expiry(),
            properties: self.properties.clone(),
            retained_version: self.retained_version(),
            operation: self.operation(id),
            source: self.source,
            topic: self.topic.as_slice().to_vec(),
            qos: self.qos,
            retain: self.retain,
            payload: self.payload(id),
        }
    }

    /// What it holds beside its payload (`publication_bytes`).
    #[inline]
    pub(crate) fn own_bytes(&self) -> u64 {
        publication_bytes(self.topic.as_slice(), self.properties.as_deref())
    }
}

/// The row of a payload.
#[derive(Clone, Debug)]
pub(crate) struct VPayload {
    /// Its number in the file: the revision of the commit that stored it. A
    /// commit stores one content at most.
    pub number: u64,
    pub bytes: Content,
    pub references: u64,
    /// The publications that name it.
    pub publications: u32,
}

impl VolatileStore {
    /// Counts one more publication that names `payload`.
    pub(crate) fn name_payload(&mut self, payload: PayloadId) {
        match self.payloads.unwritten().get_mut(&payload) {
            Some(row) => row.publications += 1,
            None => *self.names_of_none.get_or_insert_default(payload) += 1,
        }
    }

    /// A publication that named `payload` is gone.
    pub(crate) fn unname_payload(&mut self, payload: PayloadId) {
        if let Some(row) = self.payloads.unwritten().get_mut(&payload) {
            row.publications = row.publications.saturating_sub(1);
        } else if let Some(count) = self.names_of_none.get_mut(&payload) {
            *count -= 1;
            if *count == 0 {
                self.names_of_none.remove(&payload);
            }
        }
    }

    /// Nothing holds `payload` any more. An exchange may still keep a
    /// publication that names it.
    pub(crate) fn remove_payload(&mut self, payload: PayloadId) {
        if let Some(row) = self.payloads.unwritten().remove(&payload) {
            self.payloads.touch(&row.number);
            if row.publications != 0 {
                self.names_of_none.insert(payload, row.publications);
            }
        }
    }
}
