use crate::{RecordError, Subject};
use bytes::Bytes;
use std::collections::BTreeMap;
use strata_types::{JournalId, RecordId};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Record {
    id: RecordId,
    journal_id: JournalId,
    position: u64,
    timestamp: u64,
    subject: Option<Subject>,
    revision: Option<u64>,
    key: Option<Bytes>,
    headers: BTreeMap<String, Bytes>,
    payload: Bytes,
}

/// Every field of an existing record, used to rebuild it with [`Record::from_parts`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordParts {
    pub id: RecordId,
    pub journal_id: JournalId,
    pub position: u64,
    pub timestamp: u64,
    pub subject: Option<Subject>,
    pub revision: Option<u64>,
    pub key: Option<Bytes>,
    pub headers: BTreeMap<String, Bytes>,
    pub payload: Bytes,
}

impl Record {
    #[must_use]
    pub(crate) fn new(parts: RecordParts) -> Self {
        Self {
            id: parts.id,
            journal_id: parts.journal_id,
            position: parts.position,
            timestamp: parts.timestamp,
            subject: parts.subject,
            revision: parts.revision,
            key: parts.key,
            headers: parts.headers,
            payload: parts.payload,
        }
    }

    /// Rebuilds a record that was already accepted, keeping its original ID.
    ///
    /// Returns an error unless the subject and revision are both present or both absent.
    pub fn from_parts(parts: RecordParts) -> Result<Self, RecordError> {
        match (&parts.subject, parts.revision) {
            (Some(_), None) => Err(RecordError::MissingRevision),
            (None, Some(_)) => Err(RecordError::RevisionWithoutSubject),
            _ => Ok(Self::new(parts)),
        }
    }

    #[must_use]
    pub fn id(&self) -> RecordId {
        self.id
    }

    #[must_use]
    pub fn journal_id(&self) -> JournalId {
        self.journal_id
    }

    #[must_use]
    pub fn position(&self) -> u64 {
        self.position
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
