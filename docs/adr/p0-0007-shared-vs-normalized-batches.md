# ADR-P0-007: Shared Wire/Storage Batch Format vs. Normalized Translation

## Status
Experimental (Pending Codec Benchmark)

## Context
High-throughput event streaming spends significant CPU time serializing, deserializing, and copying message batches. A shared binary layout allows validated wire batches to be written directly to disk segments without re-encoding, but couples the network protocol to disk storage.

## Candidates Considered
1. **Shared Batch Representation**: Direct zero-copy passthrough from NMP wire frame into WAL and segment files.
2. **Normalized Internal Representation**: Decode incoming frames into Rust domain structs, then encode into a separate storage format.

## Evidence Required & Decision Threshold
- Measure CPU cycles/GB, allocation count per record, and memory copies under 100B, 1KiB, and 10KiB payload sizes.
- **Threshold**: Shared format wins if it delivers $> 30\%$ throughput/CPU improvement without hindering protocol version evolution.

## Frozen Identity Prerequisite (#32)
- Per [NMP Draft 0 §7.1](../architecture/nmp-draft-0.md#71-frozen-committed-record-identity--wirestorage-batch-contract-32), both candidates MUST preserve broker-assigned UUIDv7 `RecordId` stability across commit, WAL recovery, segment reads, compaction, tier movement, and `DELIVER_BATCH` (publication batches omit `RecordId`; committed storage and delivery batches carry `RecordId` via `ENTRY_FLAG_HAS_RECORD_ID = 1`).
- **Acceptance Gate**: This ADR MUST NOT transition to `Accepted` until both candidates are benchmarked under equivalent committed-identity semantics and recovery tests assert `RecordId` equality rather than content-only equality.
