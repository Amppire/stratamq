use crate::Subject;
use bytes::Bytes;
use std::collections::BTreeMap;
use strata_types::RecordId;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Record {
    id: RecordId,
    timestamp: u64,
    subject: Option<Subject>,
    revision: Option<u64>,
    key: Option<Bytes>,
    headers: BTreeMap<String, Bytes>,
    payload: Bytes,
}

impl Record {
    #[must_use]
    pub(crate) fn new(
        id: RecordId,
        timestamp: u64,
        subject: Option<Subject>,
        revision: Option<u64>,
        key: Option<Bytes>,
        headers: BTreeMap<String, Bytes>,
        payload: Bytes,
    ) -> Self {
        Self {
            id,
            timestamp,
            subject,
            revision,
            key,
            headers,
            payload,
        }
    }

    #[must_use]
    pub fn id(&self) -> RecordId {
        self.id
    }

    #[must_use]
    pub fn timestamp(&self) -> u64 {
        self.timestamp
    }

    #[must_use]
    pub fn subject(&self) -> Option<&Subject> {
        self.subject.as_ref()
    }

    #[must_use]
    pub fn revision(&self) -> Option<u64> {
        self.revision
    }

    #[must_use]
    pub fn key(&self) -> Option<&Bytes> {
        self.key.as_ref()
    }

    #[must_use]
    pub fn headers(&self) -> &BTreeMap<String, Bytes> {
        &self.headers
    }

    #[must_use]
    pub fn payload(&self) -> &Bytes {
        &self.payload
    }
}
