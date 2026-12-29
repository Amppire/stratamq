use crate::{AppendError, ExpectedRevision, Journal};
use strata_record::{ProposedRecord, Record, Subject};
use strata_types::RecordId;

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

#[test]
fn record_keeps_its_id_from_append_to_every_read() {
    let mut journal = Journal::new();
    let first = journal
        .append(proposed("subject"), ExpectedRevision::Any)
        .unwrap();
    let second = journal
        .append(proposed("subject"), ExpectedRevision::Any)
        .unwrap();
    assert_ne!(first.id, second.id);

    for receipt in [first, second] {
        let record = journal.get(receipt.position).unwrap();
        assert_eq!(record.id(), receipt.id);
        assert_eq!(record.position(), receipt.position);
        assert_eq!(record.revision(), receipt.revision);
        assert_eq!(record.journal_id(), journal.id());
        assert_eq!(journal.find(receipt.id), Some(record));
    }

    let expected = [first.id, second.id];
    let by_range: Vec<_> = journal
        .records_by_range(0, 10)
        .iter()
        .map(Record::id)
        .collect();
    let by_subject: Vec<_> = journal
        .records_by_subject(&subject("subject"))
        .map(Record::id)
        .collect();
    assert_eq!(by_range, expected);
    assert_eq!(by_subject, expected);
}

#[test]
fn find_returns_none_for_unknown_id() {
    let mut journal = Journal::new();
    journal
        .append(ProposedRecord::new("payload"), ExpectedRevision::Any)
        .unwrap();
    assert_eq!(journal.find(RecordId::new()), None);
}

#[test]
fn reads_work_across_position_gaps() {
    let mut journal = Journal::new();
    let first = journal
        .append(ProposedRecord::new("first"), ExpectedRevision::Any)
        .unwrap();
    journal.skip_positions(3);
    let second = journal
        .append(ProposedRecord::new("second"), ExpectedRevision::Any)
        .unwrap();

    assert_eq!((first.position, second.position), (0, 4));
    assert_eq!(journal.get(1), None);
    assert_eq!(journal.get(4).map(Record::id), Some(second.id));
    let from_gap = journal.records_by_range(1, 10);
    assert_eq!(from_gap.len(), 1);
    assert_eq!(from_gap[0].id(), second.id);
    assert!(journal.records_by_range(5, 10).is_empty());
}
