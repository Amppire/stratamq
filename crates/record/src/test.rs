use crate::{ProposedRecord, Record, RecordError, RecordParts, Subject};
use strata_types::JournalId;

#[test]
fn proposed_record_has_no_metadata() {
    let proposed = ProposedRecord::new("payload").with_subject(Subject::new("subject"));

    assert_eq!(proposed.subject().map(Subject::as_str), Some("subject"));
}

#[test]
fn commit_assigns_metadata() {
    let proposed = ProposedRecord::new("payload").with_subject(Subject::new("subject"));

    let journal_id = JournalId::new();
    let record = proposed.commit(journal_id, 7, 1234567890, Some(1)).unwrap();

    assert_eq!(record.subject().map(Subject::as_str), Some("subject"));
    assert_eq!(record.revision(), Some(1));
    assert_eq!(record.journal_id(), journal_id);
    assert_eq!(record.position(), 7);
    assert_eq!(record.timestamp(), 1234567890);
}

#[test]
fn test_unsubjected_records() {
    let record = ProposedRecord::new("payload")
        .commit(JournalId::new(), 0, 1234567890, None)
        .unwrap();

    assert!(record.subject().is_none());
    assert!(record.revision().is_none());
}

fn parts_of(record: &Record) -> RecordParts {
    RecordParts {
        id: record.id(),
        journal_id: record.journal_id(),
        position: record.position(),
        timestamp: record.timestamp(),
        subject: record.subject().cloned(),
        revision: record.revision(),
        key: record.key().cloned(),
        headers: record.headers().clone(),
        payload: record.payload().clone(),
    }
}

#[test]
fn rebuilt_record_keeps_its_identity() {
    let original = ProposedRecord::new("payload")
        .with_subject(Subject::new("subject"))
        .with_key("key")
        .with_header("name", "value")
        .commit(JournalId::new(), 7, 1234567890, Some(1))
        .unwrap();

    let rebuilt = Record::from_parts(parts_of(&original)).unwrap();

    assert_eq!(rebuilt.id(), original.id());
    assert_eq!(rebuilt, original);
}

#[test]
fn rebuild_rejects_subject_without_revision() {
    let mut parts = parts_of(
        &ProposedRecord::new("payload")
            .commit(JournalId::new(), 0, 1, None)
            .unwrap(),
    );
    parts.subject = Some(Subject::new("subject"));

    assert_eq!(Record::from_parts(parts), Err(RecordError::MissingRevision));
}

#[test]
fn rebuild_rejects_revision_without_subject() {
    let mut parts = parts_of(
        &ProposedRecord::new("payload")
            .commit(JournalId::new(), 0, 1, None)
            .unwrap(),
    );
    parts.revision = Some(0);

    assert_eq!(
        Record::from_parts(parts),
        Err(RecordError::RevisionWithoutSubject)
    );
}

#[test]
fn commit_rejects_subject_without_revision() {
    let proposed = ProposedRecord::new("payload").with_subject(Subject::new("subject"));

    assert_eq!(
        proposed.commit(JournalId::new(), 0, 1, None),
        Err(RecordError::MissingRevision)
    );
}

#[test]
fn commit_rejects_revision_without_subject() {
    let proposed = ProposedRecord::new("payload");

    assert_eq!(
        proposed.commit(JournalId::new(), 0, 1, Some(0)),
        Err(RecordError::RevisionWithoutSubject)
    );
}
