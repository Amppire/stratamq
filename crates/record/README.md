# strata-record

The record types used across StrataMQ. This README describes what the crate does today. Design history lives in [`docs/record/`](../../docs/record/), starting with [record-v0](../../docs/record/record-v0.md).

## What's in the crate

| Type | File | Purpose |
| --- | --- | --- |
| `ProposedRecord` | `src/proposed.rs` | What a publisher wants to add: a payload, plus an optional subject, key and headers. It has no ID, timestamp or revision. |
| `Record` | `src/record.rs` | A record with its ID and timestamp. It has no setters, so it can't be changed after it is created. |
| `Subject` | `src/subject.rs` | The name of what a record is about. It wraps a string and does no validation. |
| `RecordError` | `src/error.rs` | Placeholder with no variants yet. |

`RecordId` comes from `strata-types`.

## How a record is created

```rust
use strata_record::{ProposedRecord, Subject};

let proposed = ProposedRecord::new("paid")
    .with_subject(Subject::new("order-123"))
    .with_key("customer-42")
    .with_header("source", "checkout");

// The journal normally does this step.
let record = proposed.commit(1_767_000_000_000, Some(0));

assert_eq!(record.subject().map(Subject::as_str), Some("order-123"));
assert_eq!(record.revision(), Some(0));
```

`commit(timestamp, revision)` uses up the proposed record, generates a new UUIDv7 `RecordId` and returns a `Record`. It is the only public way to create a `Record`.

The caller supplies the timestamp and revision, and `commit` does not check them. In practice `Journal::append` in `strata-journal` calls it, with the system clock in milliseconds since the Unix epoch and the next revision for the subject. Records without a subject get no revision.

## `Record` fields

| Field | Type | Present |
| --- | --- | --- |
| `id` | `RecordId` | Always |
| `timestamp` | `u64` | Always |
| `subject` | `Option<Subject>` | Optional |
| `revision` | `Option<u64>` | Optional |
| `key` | `Option<Bytes>` | Optional |
| `headers` | `BTreeMap<String, Bytes>` | Always, may be empty |
| `payload` | `Bytes` | Always |

Each field has a read-only accessor with the same name. Header names are unique: adding the same name twice keeps the last value.

## Not implemented yet

[record-v0](../../docs/record/record-v0.md) is a draft contract that goes further than this code. In this crate, these parts are missing:

- A record does not carry its journal ID or position. Position is currently the record's index inside the journal.
- A saved record cannot be rebuilt with its existing ID, because `commit` always generates a new one.
- There is no network or disk encoding. The network codec is tracked in [#10](https://github.com/Amppire/stratamq/issues/10).

## Tests

```sh
cargo test -p strata-record
```
