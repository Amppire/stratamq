# strata-record

The record types used across StrataMQ. This README describes what the crate does today. Design history lives in [`docs/record/`](../../docs/record/), starting with [record-v0](../../docs/record/record-v0.md).

## What's in the crate

| Type | File | Purpose |
| --- | --- | --- |
| `ProposedRecord` | `src/proposed.rs` | What a publisher wants to add: a payload, plus an optional subject, key and headers. It has no ID, timestamp or revision. |
| `Record` | `src/record.rs` | A record with its ID, journal ID, position and timestamp. It has no setters, so it can't be changed after it is created. |
| `RecordParts` | `src/record.rs` | Every field of an existing record, used to rebuild it. |
| `Subject` | `src/subject.rs` | The name of what a record is about. It wraps a string and does no validation. |
| `RecordError` | `src/error.rs` | Why a record could not be created or rebuilt. |

`RecordId` and `JournalId` come from `strata-types`.

## How a record is created

```rust
use strata_record::{ProposedRecord, Subject};
use strata_types::JournalId;

let proposed = ProposedRecord::new("paid")
    .with_subject(Subject::new("order-123"))
    .with_key("customer-42")
    .with_header("source", "checkout");

// The journal normally does this step.
let record = proposed
    .commit(JournalId::new(), 0, 1_767_000_000_000, Some(0))
    .unwrap();

assert_eq!(record.subject().map(Subject::as_str), Some("order-123"));
assert_eq!(record.revision(), Some(0));
```

`commit(journal_id, position, timestamp, revision)` uses up the proposed record, generates a new UUIDv7 `RecordId` and returns a `Record`. It returns a `RecordError` if there is a subject without a revision, or a revision without a subject.

The caller supplies the other values. In practice `Journal::append` in `strata-journal` calls it with its own ID, its next position, the system clock in milliseconds since the Unix epoch and the next revision for the subject. Records without a subject get no revision.

## How a saved record is rebuilt

`Record::from_parts(parts)` takes a `RecordParts` with every field, including the original ID, and returns the same record. It never generates an ID, and it applies the same subject and revision check as `commit`.

## `Record` fields

| Field | Type | Present |
| --- | --- | --- |
| `id` | `RecordId` | Always |
| `journal_id` | `JournalId` | Always |
| `position` | `u64` | Always |
| `timestamp` | `u64` | Always |
| `subject` | `Option<Subject>` | Optional |
| `revision` | `Option<u64>` | Optional |
| `key` | `Option<Bytes>` | Optional |
| `headers` | `BTreeMap<String, Bytes>` | Always, may be empty |
| `payload` | `Bytes` | Always |

Each field has a read-only accessor with the same name. Header names are unique: adding the same name twice keeps the last value.

## Not implemented yet

[record-v0](../../docs/record/record-v0.md) is a draft contract that goes further than this code. In this crate, one part is missing:

- There is no network or disk encoding, so nothing saves or loads a record yet. The network codec is tracked in [#10](https://github.com/Amppire/stratamq/issues/10).

## Tests

```sh
cargo test -p strata-record
```
