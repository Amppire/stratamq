use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum RecordError {
    #[error("A record with a subject must have a revision")]
    MissingRevision,
    #[error("A record without a subject cannot have a revision")]
    RevisionWithoutSubject,
}
