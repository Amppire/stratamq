use crate::{FifoReadyQueue, ReadyQueue, RetryDelay, RetryPolicy, WorkState, WorkStatus};
use strata_types::{ConsumerId, RecordId};

fn policy() -> RetryPolicy {
    RetryPolicy {
        max_attempts: 3,
        delay: RetryDelay::Fixed { delay: 1000 },
    }
}

#[test]
fn fifo_preserves_order() {
    let first = RecordId::new();
    let second = RecordId::new();

    let mut queue = FifoReadyQueue::new();

    queue.push(first);
    queue.push(second);

    assert_eq!(queue.pop(), Some(first));
    assert_eq!(queue.pop(), Some(second));
}

#[test]
fn worker_can_acquire_and_acknowledge() {
    let mut journal = strata_journal::Journal::new();
    journal
        .append(
            strata_record::ProposedRecord::new("payload"),
            strata_journal::ExpectedRevision::Any,
        )
        .unwrap();
    let record_id = journal.get(0).unwrap().id();
    let consumer = ConsumerId::new();
    let mut work = WorkState::new(policy());
    work.register(record_id);
    let leases = work.acquire(consumer, 1000, 5000, 1);
    assert_eq!(leases.len(), 1);
    work.ack(leases[0], 2000).unwrap();
    assert!(matches!(
        work.state(record_id).unwrap().status,
        WorkStatus::Complete
    ));
}

#[test]
fn leased_record_cannot_be_acquired_by_another_consumer() {
    let mut journal = strata_journal::Journal::new();
    journal
        .append(
            strata_record::ProposedRecord::new("payload"),
            strata_journal::ExpectedRevision::Any,
        )
        .unwrap();
    let record_id = journal.get(0).unwrap().id();
    let mut work = WorkState::new(policy());
    work.register(record_id);
    let first = work.acquire(ConsumerId::new(), 1000, 5000, 1);
    assert_eq!(first.len(), 1);
    let second = work.acquire(ConsumerId::new(), 2000, 5000, 1);
    assert!(second.is_empty());
}

#[test]
fn expired_lease_can_be_reacquired() {
    let mut journal = strata_journal::Journal::new();
    journal
        .append(
            strata_record::ProposedRecord::new("payload"),
            strata_journal::ExpectedRevision::Any,
        )
        .unwrap();
    let record_id = journal.get(0).unwrap().id();
    let mut work = WorkState::new(policy());
    work.register(record_id);
    let first = work.acquire(ConsumerId::new(), 1000, 5000, 1);
    assert_eq!(first.len(), 1);
    work.expire_leases(7000);
    let second = work.acquire(ConsumerId::new(), 8000, 5000, 1);
    assert_eq!(second.len(), 1);
    assert!(second[0].generation > first[0].generation);
}

#[test]
fn stale_generation_cannot_ack() {
    let mut journal = strata_journal::Journal::new();
    journal
        .append(
            strata_record::ProposedRecord::new("payload"),
            strata_journal::ExpectedRevision::Any,
        )
        .unwrap();
    let record_id = journal.get(0).unwrap().id();
    let mut work = WorkState::new(policy());
    work.register(record_id);
    let old_lease = work.acquire(ConsumerId::new(), 1000, 5000, 1)[0];
    work.expire_leases(7000);
    let new_lease = work.acquire(ConsumerId::new(), 8000, 5000, 1)[0];
    assert!(new_lease.generation > old_lease.generation);
    let result = work.ack(old_lease, 9000);
    assert!(result.is_err());
}

#[test]
fn active_lease_can_be_extended() {
    let mut journal = strata_journal::Journal::new();
    journal
        .append(
            strata_record::ProposedRecord::new("payload"),
            strata_journal::ExpectedRevision::Any,
        )
        .unwrap();
    let record_id = journal.get(0).unwrap().id();
    let mut work = WorkState::new(policy());
    work.register(record_id);
    let lease = work.acquire(ConsumerId::new(), 1000, 5000, 1)[0];
    let extended = work.extend_lease(lease, 2000, 5000).unwrap();
    assert!(extended.expires_at > lease.expires_at);
}

#[test]
fn registered_record_can_be_acquired() {
    let record_id = RecordId::new();
    let consumer = ConsumerId::new();
    let mut work = WorkState::new(policy());

    work.register(record_id);
    let leases = work.acquire(consumer, 1000, 5000, 1);
    assert_eq!(leases.len(), 1);
    assert_eq!(leases[0].record_id, record_id);
}
