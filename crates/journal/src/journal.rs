use crate::{AppendError, AppendResult, ExpectedRevision};
use std::{
    collections::HashMap,
    time::{SystemTime, UNIX_EPOCH},
};
use strata_record::{ProposedRecord, Record, Subject};
use strata_types::{JournalId, RecordId};

pub struct Journal {
    id: JournalId,
    /// Ordered by position, which can have gaps.
    records: Vec<Record>,
    next_position: u64,
    revisions: HashMap<Subject, u64>,
}

impl Journal {
    #[must_use]
    pub fn new() -> Self {
        Self {
            id: JournalId::new(),
            records: Vec::new(),
            next_position: 0,
            revisions: HashMap::new(),
        }
    }

    #[must_use]
    pub fn id(&self) -> JournalId {
        self.id
    }

    #[must_use]
    pub fn get(&self, position: u64) -> Option<&Record> {
        self.records
            .binary_search_by_key(&position, Record::position)
            .ok()
            .and_then(|index| self.records.get(index))
    }

    /// Finds a record by its ID. This scans the journal.
    #[must_use]
    pub fn find(&self, id: RecordId) -> Option<&Record> {
        self.records.iter().find(|record| record.id() == id)
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.records.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    #[must_use]
    pub fn current_revision(&self, subject: &Subject) -> Option<u64> {
        self.revisions.get(subject).copied()
    }

    pub fn append(
        &mut self,
        proposed: ProposedRecord,
        expected_revision: ExpectedRevision,
    ) -> Result<AppendResult, AppendError> {
        let subject = proposed.subject().cloned();
        let next_revision = match subject.as_ref() {
            Some(subject) => {
                let current = self.current_revision(subject);
                Self::validate_revision(expected_revision, current)?;
                Some(match current {
                    Some(revision) => revision + 1,
                    None => 0,
                })
            }
            None => {
                if expected_revision != ExpectedRevision::Any {
                    return Err(AppendError::RevisionWithoutSubject);
                }
                None
            }
        };
        let timestamp = current_timestamp()?;
        let position = self.next_position;
        let record = proposed.commit(self.id, position, timestamp, next_revision)?;
        let id = record.id();
        self.records.push(record);
        self.next_position += 1;
        if let (Some(subject), Some(revision)) = (subject, next_revision) {
            self.revisions.insert(subject, revision);
        }
        Ok(AppendResult {
            id,
            position,
            revision: next_revision,
        })
    }

    fn validate_revision(
        expected: ExpectedRevision,
        actual: Option<u64>,
    ) -> Result<(), AppendError> {
        match expected {
            ExpectedRevision::Any => Ok(()),
            ExpectedRevision::Exact(expected) if actual == Some(expected) => Ok(()),
            ExpectedRevision::NoSubject if actual.is_none() => Ok(()),
            _ => Err(AppendError::RevisionMismatch { expected, actual }),
        }
    }

    pub fn records_by_subject<'a>(
        &'a self,
        subject: &'a Subject,
    ) -> impl Iterator<Item = &'a Record> + 'a {
        self.records
            .iter()
            .filter(move |record| record.subject() == Some(subject))
    }

    /// Returns up to `max_records` records, starting with the first one at or after `position`.
    pub fn records_by_range(&self, position: u64, max_records: usize) -> &[Record] {
        let start = self
            .records
            .partition_point(|record| record.position() < position);
        let end = start.saturating_add(max_records).min(self.records.len());
        &self.records[start..end]
    }

    #[cfg(test)]
    pub(crate) fn skip_positions(&mut self, count: u64) {
        self.next_position += count;
    }
}

impl Default for Journal {
    fn default() -> Self {
        Self::new()
    }
}

fn current_timestamp() -> Result<u64, AppendError> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| AppendError::InvalidSystemTime)?;
    Ok(now.as_millis() as u64)
}
