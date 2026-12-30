use crate::{Record, RecordError, RecordParts, Subject};
use bytes::Bytes;
use std::collections::BTreeMap;
use strata_types::{JournalId, RecordId};

#[derive(Debug, Clone)]
pub struct ProposedRecord {
    subject: Option<Subject>,
    key: Option<Bytes>,
    headers: BTreeMap<String, Bytes>,
    payload: Bytes,
}

impl ProposedRecord {
    #[must_use]
    pub fn new(payload: impl Into<Bytes>) -> Self {
        Self {
            subject: None,
            key: None,
            headers: BTreeMap::new(),
            payload: payload.into(),
        }
    }

    #[must_use]
    pub fn with_subject(mut self, subject: Subject) -> Self {
        self.subject = Some(subject);
        self
    }

    #[must_use]
    pub fn with_key(mut self, key: impl Into<Bytes>) -> Self {
        self.key = Some(key.into());
        self
    }

    #[must_use]
    pub fn with_header(mut self, name: impl Into<String>, value: impl Into<Bytes>) -> Self {
        self.headers.insert(name.into(), value.into());
        self
    }

    #[must_use]
    pub fn subject(&self) -> Option<&Subject> {
        self.subject.as_ref()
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

    /// Turns this proposal into a record and gives it a new ID.
    ///
    /// Returns an error unless the subject and revision are both present or both absent.
    /// To rebuild a record that already has an ID, use [`Record::from_parts`].
    pub fn commit(
        self,
        journal_id: JournalId,
        position: u64,
        timestamp: u64,
        revision: Option<u64>,
    ) -> Result<Record, RecordError> {
        Record::from_parts(RecordParts {
            id: RecordId::new(),
            journal_id,
            position,
            timestamp,
            subject: self.subject,
            revision,
            key: self.key,
            headers: self.headers,
            payload: self.payload,
        })
    }
}
