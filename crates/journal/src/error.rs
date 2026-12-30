use crate::ExpectedRevision;
use strata_record::RecordError;
use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum AppendError {
    #[error("Expected revision {expected:?} does not match actual revision {actual:?}")]
    RevisionMismatch {
        expected: ExpectedRevision,
        actual: Option<u64>,
    },
    #[error("Revisions cannot be used for records without a subject")]
    RevisionWithoutSubject,
    #[error("System time is before the UNIX epoch")]
    InvalidSystemTime,
    #[error(transparent)]
    InvalidRecord(#[from] RecordError),
}
