#![forbid(unsafe_code)]

use std::{collections::HashMap, sync::Arc};
use thiserror::Error;

use strata_record::batch::{BatchError, RecordBatchV0};
use strata_record::{ProposedRecord, Record, Subject};
use strata_types::{Clock, JournalId, RecordId, SystemClock};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpectedRevision {
    Any,
    Exact(u64),
    NoSubject,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum AppendError {
    #[error("Expected revision {expected:?} does not match actual revision {actual:?}")]
    RevisionMismatch {
        expected: ExpectedRevision,
        actual: Option<u64>,
    },
    #[error("Revisions cannot be used for records without a subject")]
    RevisionWithoutSubject,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppendResult {
    pub revision: Option<u64>,
    pub position: u64,
}

/// Durability boundary achieved for a committed batch.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Durability {
    InMemory = 0,
    LocalWal = 1,
    Replicated = 2,
}

impl Durability {
    #[must_use]
    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    #[must_use]
    pub const fn from_u8(val: u8) -> Option<Self> {
        match val {
            0 => Some(Self::InMemory),
            1 => Some(Self::LocalWal),
            2 => Some(Self::Replicated),
            _ => None,
        }
    }
}

/// Receipt returned after committing a [`RecordBatchV0`] to the journal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitReceipt {
    pub first_position: u64,
    pub commit_ts: u64,
    pub durability: Durability,
    pub deduplicated: bool,
    pub record_ids: Vec<RecordId>,
    pub committed_subject_revisions: Vec<Option<u64>>,
}

#[derive(Debug, Error)]
pub enum BatchAppendError {
    #[error("batch decode error: {0}")]
    Batch(#[from] BatchError),
    #[error("journal append error: {0}")]
    Append(#[from] AppendError),
}

pub struct Journal {
    id: JournalId,
    records: Vec<Record>,
    revisions: HashMap<Subject, u64>,
    idempotency_cache: HashMap<(u64, u32, u64), CommitReceipt>,
    clock: Arc<dyn Clock>,
    /// Timestamp of the most recent record; record timestamps never go below it.
    last_timestamp: u64,
}

impl Journal {
    /// Creates a journal that timestamps records with the system clock.
    #[must_use]
    pub fn new() -> Self {
        Self::with_clock(Arc::new(SystemClock))
    }

    /// Creates a journal that timestamps records with the given clock.
    ///
    /// Pass a shared `Arc` to let other components read the same clock.
    #[must_use]
    pub fn with_clock(clock: Arc<dyn Clock>) -> Self {
        Self {
            id: JournalId::new(),
            records: Vec::new(),
            revisions: HashMap::new(),
            idempotency_cache: HashMap::new(),
            clock,
            last_timestamp: 0,
        }
    }

    #[must_use]
    pub fn id(&self) -> JournalId {
        self.id
    }

    #[must_use]
    pub fn get(&self, position: usize) -> Option<&Record> {
        self.records.get(position)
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
        // Clamp so record timestamps never go backwards, even if the clock does.
        let timestamp = self.clock.now_millis().max(self.last_timestamp);
        let record = proposed.commit(timestamp, next_revision);
        let position = self.records.len() as u64;
        self.records.push(record);
        self.last_timestamp = timestamp;
        if let (Some(subject), Some(revision)) = (subject, next_revision) {
            self.revisions.insert(subject, revision);
        }
        Ok(AppendResult {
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

    pub fn records_by_range(&self, position: u64, max_records: usize) -> &[Record] {
        let start = position as usize;
        if start >= self.records.len() {
            return &[];
        }
        let end = start.saturating_add(max_records).min(self.records.len());
        &self.records[start..end]
    }

    /// Append a decoded [`RecordBatchV0`] to the journal, enforcing transport-level
    /// producer idempotency on `(producer_id, producer_epoch, first_sequence)` when
    /// `producer_id != 0`.
    ///
    /// Achieved durability for the in-memory P0 journal is always [`Durability::InMemory`].
    pub fn append_batch(
        &mut self,
        batch: &RecordBatchV0,
        _requested_durability: Durability,
    ) -> Result<CommitReceipt, AppendError> {
        let idempotency_key = if batch.producer_id != 0 {
            Some((
                batch.producer_id,
                batch.producer_epoch,
                batch.first_sequence,
            ))
        } else {
            None
        };

        if let Some(key) = idempotency_key
            && let Some(prior) = self.idempotency_cache.get(&key)
        {
            let mut receipt = prior.clone();
            receipt.deduplicated = true;
            return Ok(receipt);
        }

        if batch.records.is_empty() {
            let receipt = CommitReceipt {
                first_position: self.records.len() as u64,
                commit_ts: self.clock.now_millis().max(self.last_timestamp),
                durability: Durability::InMemory,
                deduplicated: false,
                record_ids: Vec::new(),
                committed_subject_revisions: Vec::new(),
            };
            if let Some(key) = idempotency_key {
                self.idempotency_cache.insert(key, receipt.clone());
            }
            return Ok(receipt);
        }

        let mut first_position = None;
        let mut commit_ts = 0u64;
        let mut record_ids = Vec::with_capacity(batch.records.len());
        let mut committed_subject_revisions = Vec::with_capacity(batch.records.len());

        for rec in &batch.records {
            let mut proposed = ProposedRecord::new(rec.payload().clone());
            if let Some(subject) = rec.subject() {
                proposed = proposed.with_subject(subject.clone());
            }
            if let Some(key) = rec.key() {
                proposed = proposed.with_key(key.clone());
            }
            for (name, value) in rec.headers() {
                proposed = proposed.with_header(name.clone(), value.clone());
            }

            let res = self.append(proposed, ExpectedRevision::Any)?;
            if first_position.is_none() {
                first_position = Some(res.position);
            }
            let committed = self
                .records
                .get(res.position as usize)
                .expect("just-appended record exists");
            commit_ts = committed.timestamp();
            record_ids.push(committed.id());
            committed_subject_revisions.push(res.revision);
        }

        let receipt = CommitReceipt {
            first_position: first_position.unwrap_or(0),
            commit_ts,
            durability: Durability::InMemory,
            deduplicated: false,
            record_ids,
            committed_subject_revisions,
        };

        if let Some(key) = idempotency_key {
            self.idempotency_cache.insert(key, receipt.clone());
        }

        Ok(receipt)
    }

    /// Decode raw `RecordBatchV0` wire bytes (validating header bounds and CRC32C)
    /// and append the batch to the journal.
    pub fn append_batch_bytes(
        &mut self,
        raw_bytes: &[u8],
        requested_durability: Durability,
    ) -> Result<CommitReceipt, BatchAppendError> {
        let batch = RecordBatchV0::decode(raw_bytes)?;
        Ok(self.append_batch(&batch, requested_durability)?)
    }
}

impl Default for Journal {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use strata_types::MockClock;

    fn subject(name: &str) -> Subject {
        Subject::new(name)
    }
    fn proposed(subject_name: &str) -> ProposedRecord {
        ProposedRecord::new("payload").with_subject(subject(subject_name))
    }
    fn mock_journal(initial_millis: u64) -> (Journal, MockClock) {
        let clock = MockClock::new(initial_millis);
        let journal = Journal::with_clock(Arc::new(clock.clone()));
        (journal, clock)
    }
    fn timestamp_at(journal: &Journal, position: usize) -> u64 {
        journal.get(position).unwrap().timestamp()
    }

    #[test]
    fn mock_clock_assigns_deterministic_timestamp() {
        let (mut journal, _clock) = mock_journal(1_000);
        journal
            .append(ProposedRecord::new("payload"), ExpectedRevision::Any)
            .unwrap();
        assert_eq!(timestamp_at(&journal, 0), 1_000);
    }

    #[test]
    fn advancing_mock_clock_reflects_on_next_append() {
        let (mut journal, clock) = mock_journal(1_000);
        journal
            .append(ProposedRecord::new("first"), ExpectedRevision::Any)
            .unwrap();
        clock.advance_millis(5_000);
        journal
            .append(ProposedRecord::new("second"), ExpectedRevision::Any)
            .unwrap();
        assert_eq!(timestamp_at(&journal, 0), 1_000);
        assert_eq!(timestamp_at(&journal, 1), 6_000);
    }

    #[test]
    fn timestamps_never_go_backwards() {
        let (mut journal, clock) = mock_journal(10_000);
        journal
            .append(ProposedRecord::new("first"), ExpectedRevision::Any)
            .unwrap();
        clock.set_millis(4_000);
        journal
            .append(ProposedRecord::new("second"), ExpectedRevision::Any)
            .unwrap();
        assert_eq!(timestamp_at(&journal, 1), 10_000);
    }

    #[test]
    fn rejected_append_does_not_move_timestamp() {
        let (mut journal, clock) = mock_journal(1_000);
        journal
            .append(proposed("subject"), ExpectedRevision::NoSubject)
            .unwrap();
        clock.set_millis(9_000);
        let rejected = journal.append(proposed("subject"), ExpectedRevision::NoSubject);
        assert!(rejected.is_err());
        clock.set_millis(2_000);
        journal
            .append(proposed("subject"), ExpectedRevision::Exact(0))
            .unwrap();
        assert_eq!(timestamp_at(&journal, 1), 2_000);
    }

    #[test]
    fn first_subject_gets_revision_zero() {
        let mut journal = Journal::new();
        let result = journal
            .append(proposed("subject"), ExpectedRevision::NoSubject)
            .unwrap();
        assert_eq!(result.revision, Some(0));
        assert_eq!(journal.current_revision(&subject("subject")), Some(0));
    }

    #[test]
    fn second_subject_gets_revision_one() {
        let mut journal = Journal::new();
        journal
            .append(proposed("subject"), ExpectedRevision::NoSubject)
            .unwrap();
        let result = journal
            .append(proposed("subject"), ExpectedRevision::Exact(0))
            .unwrap();
        assert_eq!(result.revision, Some(1));
        assert_eq!(journal.current_revision(&subject("subject")), Some(1));
    }

    #[test]
    fn reject_stale_expected_revision() {
        let mut journal = Journal::new();
        journal
            .append(proposed("subject"), ExpectedRevision::NoSubject)
            .unwrap();
        journal
            .append(proposed("subject"), ExpectedRevision::Exact(0))
            .unwrap();
        let result = journal.append(proposed("subject"), ExpectedRevision::Exact(0));
        assert_eq!(
            result,
            Err(AppendError::RevisionMismatch {
                expected: ExpectedRevision::Exact(0),
                actual: Some(1),
            })
        );
        assert_eq!(journal.len(), 2);
    }

    #[test]
    fn reject_no_subject_revision_when_subject_exists() {
        let mut journal = Journal::new();
        journal
            .append(proposed("subject"), ExpectedRevision::NoSubject)
            .unwrap();
        let result = journal.append(proposed("subject"), ExpectedRevision::NoSubject);
        assert_eq!(
            result,
            Err(AppendError::RevisionMismatch {
                expected: ExpectedRevision::NoSubject,
                actual: Some(0),
            })
        );
    }

    #[test]
    fn append_record_without_subject() {
        let mut journal = Journal::new();
        let result = journal
            .append(ProposedRecord::new("payload"), ExpectedRevision::Any)
            .unwrap();
        assert_eq!(result.position, 0);
        assert_eq!(result.revision, None);
        assert_eq!(journal.len(), 1);
    }

    #[test]
    fn reject_revision_without_subject() {
        let mut journal = Journal::new();
        let result = journal.append(ProposedRecord::new("payload"), ExpectedRevision::NoSubject);
        assert_eq!(result, Err(AppendError::RevisionWithoutSubject));
    }

    #[test]
    fn subject_history() {
        let mut journal = Journal::new();
        journal
            .append(proposed("subject"), ExpectedRevision::NoSubject)
            .unwrap();
        journal
            .append(proposed("subject"), ExpectedRevision::Exact(0))
            .unwrap();
        journal
            .append(proposed("subject"), ExpectedRevision::Exact(1))
            .unwrap();
        let subject = subject("subject");
        let records: Vec<_> = journal.records_by_subject(&subject).collect();
        assert_eq!(records.len(), 3);
    }

    #[test]
    fn append_batch_deduplicates_duplicate_producer_sequence() {
        use strata_record::compression::CompressionCodec;

        let (mut journal, _clock) = mock_journal(5_000);
        let batch = RecordBatchV0 {
            producer_id: 42,
            producer_epoch: 1,
            first_sequence: 100,
            first_timestamp: 5_000,
            is_transactional: false,
            records: vec![
                proposed("orders.1").commit(5_000, None),
                proposed("orders.1").commit(5_001, None),
            ],
        };
        let wire = batch.encode(CompressionCodec::None).unwrap();

        let first = journal
            .append_batch_bytes(&wire, Durability::InMemory)
            .unwrap();
        assert!(!first.deduplicated);
        assert_eq!(first.durability, Durability::InMemory);
        assert_eq!(first.record_ids.len(), 2);
        assert_eq!(first.committed_subject_revisions, vec![Some(0), Some(1)]);
        assert_eq!(journal.len(), 2);

        // Retrying the same (producer_id, epoch, first_sequence) returns prior receipt
        let retry = journal
            .append_batch_bytes(&wire, Durability::InMemory)
            .unwrap();
        assert!(retry.deduplicated);
        assert_eq!(retry.first_position, first.first_position);
        assert_eq!(retry.commit_ts, first.commit_ts);
        assert_eq!(retry.record_ids, first.record_ids);
        assert_eq!(journal.len(), 2);
    }

    #[test]
    fn append_batch_bytes_rejects_corrupted_crc32c() {
        use strata_record::compression::CompressionCodec;

        let mut journal = Journal::new();
        let batch = RecordBatchV0 {
            producer_id: 1,
            producer_epoch: 0,
            first_sequence: 0,
            first_timestamp: 1_000,
            is_transactional: false,
            records: vec![ProposedRecord::new("hello").commit(1_000, None)],
        };
        let mut wire = batch.encode(CompressionCodec::None).unwrap();
        let last = wire.len() - 1;
        wire[last] ^= 0xFF;

        let err = journal
            .append_batch_bytes(&wire, Durability::InMemory)
            .unwrap_err();
        assert!(matches!(
            err,
            BatchAppendError::Batch(BatchError::ChecksumMismatch)
        ));
        assert!(journal.is_empty());
    }
}
