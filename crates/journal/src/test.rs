use crate::{AppendError, ExpectedRevision, Journal};
use strata_record::{ProposedRecord, Subject};

fn subject(name: &str) -> Subject {
    Subject::new(name)
}

fn proposed(subject_name: &str) -> ProposedRecord {
    ProposedRecord::new("payload").with_subject(subject(subject_name))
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
