# Native Messaging Protocol (NMP) — Draft 0

**Canonical Binary Protocol for Streaming and Reliable Work Delivery**  
*Engineering Source of Truth — Baseline: November 2026*

---

## Contents
1. [Scope and Goals](#1-scope-and-goals)
2. [Design Principles](#2-design-principles)
3. [Transport Binding](#3-transport-binding)
4. [Connection and Session Lifecycle](#4-connection-and-session-lifecycle)
5. [Frame Model](#5-frame-model)
6. [Capability Negotiation](#6-capability-negotiation)
7. [Record Batch v0](#7-record-batch-v0)
8. [Publishing Operations](#8-publishing-operations)
9. [Subscription Opening and Modes](#9-subscription-opening-and-modes)
10. [Demand Windows and Delivery](#10-demand-windows-and-delivery)
11. [Work Delivery and Leases](#11-work-delivery-and-leases)
12. [Stream Cursor Operations](#12-stream-cursor-operations)
13. [Replay Operations](#13-replay-operations)
14. [Atomic Messaging Operations](#14-atomic-messaging-operations)
15. [Flow Control and Throttling](#15-flow-control-and-throttling)
16. [Errors and Retries](#16-errors-and-retries)
17. [Security and Authentication](#17-security-and-authentication)
18. [Extensibility and Versioning](#18-extensibility-and-versioning)
19. [P0 Open Questions](#19-p0-open-questions)
- [Appendix A. Draft Opcode Registry](#appendix-a-draft-opcode-registry)
- [Appendix B. Limits and Defensive Parsing](#appendix-b-limits-and-defensive-parsing)
- [Appendix C. Subscription Delivery Sequences](#appendix-c-subscription-delivery-sequences)
- [Appendix D. Session Resumption and Reconnection Considerations](#appendix-d-session-resumption-and-reconnection-considerations)
- [Appendix E. Protocol Correctness Requirements](#appendix-e-protocol-correctness-requirements)
- [Appendix F. Error Codes and Receipt Fields](#appendix-f-error-codes-and-receipt-fields)

---

## 1. Scope and Goals

**NMP** is the canonical binary protocol for StrataMQ. It exposes logical journals, subscriptions, record batches, demand windows, cursors, leases, replay, and broker-local atomic operations while completely abstracting physical partition and storage-group concepts from the application layer.

---

## 2. Design Principles

- **Batch-Native**: Record batches are the fundamental unit of publication, delivery, and storage.
- **Multiplexed**: One transport connection hosts multiple independent producers and subscriptions.
- **Receiver-Controlled**: Consumers grant explicit record count and byte budgets via demand windows.
- **Capability-Negotiated**: Optional features are negotiated during handshake rather than requiring lockstep protocol upgrades.
- **Transport-Independent**: TCP and QUIC bindings implement the exact same semantic operations.
- **Defensive Parsing**: All frame lengths, counts, and metadata sizes are validated before memory allocation.

---

## 3. Transport Binding

### 3.1. TCP Binding
Uses a long-lived TLS connection. Multiplexing is handled at the application layer via a 32-bit `stream_id` in the frame header. Flow control is strictly enforced at the application level to bound memory usage.

### 3.2. QUIC Binding
Maps logical streams to native QUIC bidirectional/unidirectional streams while preserving frame-level semantics, request correlation, and flow control.

---

## 4. Connection and Session Lifecycle

```
Client                               Server
  │                                    │
  ├─────────── 0x0001 HELLO ──────────>│  (version, capabilities, auth choices)
  │<────────── 0x0002 WELCOME ─────────┤  (negotiated limits, session ID)
  │                                    │
  │[Optional]  0x0003 AUTH ───────────>│
  │<────────── 0x0003 AUTH (ok) ───────┤
  │                                    │
  ├─────────── OPEN Stream / Op ──────>│
  │<────────── DELIVER_BATCH / Result ─┤
  │                                    │
  ├─────────── 0x7FFF GOAWAY ─────────>│
```

---

## 5. Frame Model

Every NMP Draft 0 frame begins with an explicit **24-byte big-endian header**. Implementations MUST serialize and deserialize each field explicitly in network byte order; no `#[repr(C)]` struct memory layout or ABI padding may be serialized directly.

```
FrameHeader Draft 0 (24 bytes, big-endian)
┌───────────────┬───────────────┬───────────────────────────────┐
│ version (u8)  │  flags (u8)   │         opcode (u16)          │  bytes 0..4
├───────────────┴───────────────┴───────────────────────────────┤
│                         stream_id (u32)                       │  bytes 4..8
├───────────────────────────────────────────────────────────────┤
│                        request_id (u64)                       │  bytes 8..16
├───────────────────────────────────────────────────────────────┤
│                       payload_len (u32)                       │  bytes 16..20
├───────────────────────────────────────────────────────────────┤
│                        reserved (u32)                         │  bytes 20..24
├───────────────────────────────────────────────────────────────┤
│ payload bytes [payload_len]                                   │  bytes 24..24+payload_len
└───────────────────────────────────────────────────────────────┘
```

### 5.1. Field Semantics and Fail-Closed Validation
- `version (u8)`: Protocol version (`0x00` for Draft 0). Non-`0x00` values fail closed with `INVALID_VERSION` (connection-fatal; triggers `GOAWAY`).
- `flags (u8)`: Bitflags defined in Draft 0:
  - `0x01` (`COMPRESSED`): Payload is compressed using a negotiated codec.
  - `0x02` (`ERROR`): Frame carries an error or rejection diagnostic payload.
  - `0x04` (`FIN`): Terminal frame for the logical stream or connection (`GOAWAY`).
  - Bits `3..7` (`0xF8`) are reserved and MUST be `0`. Any unknown flag bit fails closed with `MALFORMED_FRAME` (connection-fatal).
- `opcode (u16)`: NMP operation code (see Appendix A).
  - During the initial handshake, any opcode other than `HELLO (0x0001)` fails closed with `INVALID_OPCODE` + `GOAWAY` and closes the connection.
  - After handshake, frames are self-delimiting via `payload_len`; unmapped opcodes are decoded as `Unknown(u16)` and rejected by the dispatcher with a request-scoped `ERROR (UNSUPPORTED_OPCODE)` on the same `(stream_id, request_id)` without tearing down the connection.
- `stream_id (u32)`: Identifies the logical multiplexed stream (`0` = session control; `> 0` = data/subscription stream).
- `request_id (u64)`: Correlates asynchronous request/response operations.
- `payload_len (u32)`: Validated against `max_recv_frame_bytes` before allocating payload buffers. Exceeding the limit fails closed with `FRAME_TOO_LARGE` (connection-fatal). Total frame length (`24 + payload_len`) MUST use checked arithmetic.
- `reserved (u32)`: Bytes `20..23` MUST encode as `0x0000_0000` in Draft 0. Non-zero values MUST be rejected with `MALFORMED_FRAME` (`"reserved bytes must be zero"`) unless explicitly negotiated by a future protocol version.
- **Truncated EOF**: Closing the transport stream with partial header or payload bytes remaining MUST produce a structured `MALFORMED_FRAME` truncation error rather than a generic I/O error.

---

## 6. Capability Negotiation

| Capability | Bit / Name | Meaning |
|---|---|---|
| `batch_publish` | `0x0001` | Server accepts `PUBLISH_BATCH` |
| `demand_window` | `0x0002` | Client authorizes bounded record/byte windows |
| `work_leases` | `0x0004` | Competing consumer lease management (`ACK`, `NACK`, `EXTEND_LEASE`) |
| `stream_cursor` | `0x0008` | Cursor checkpointing and seek operations |
| `replay_branch` | `0x0010` | Isolated historical replay sessions |
| `atomic_ops` | `0x0020` | Broker-local atomic consume/publish/ACK operations |
| `compression_lz4`| `0x0040` | LZ4 batch compression supported |
| `compression_zstd`| `0x0080`| Zstandard batch compression supported |
| `quic_transport` | `0x0100` | QUIC transport binding supported |
| `session_resumption` | `0x0200` | *Reserved (deferred to Phase P2, #46)*: durable session resumption across reconnect |

---

## 7. Record Batch v0

The binary format for data frames and disk segments:

```
RecordBatchV0 (44-byte big-endian header + stored record bytes)
  u32 total_len          // header (44) + stored payload bytes (<= 16 MiB)
  u8  format_version     // 0x00
  u8  flags              // bit 0: has_subject, bit 1: is_transactional, bit 2: has_committed_ids
  u8  compression        // 0 = None, 1 = LZ4, 2 = Zstd
  u8  reserved           // 0x00
  u32 record_count       // <= 10,000
  u64 producer_id        // wire producer handle (0 = untracked)
  u32 producer_epoch
  u64 first_sequence
  u64 first_timestamp
  u32 crc32c             // Castagnoli CRC32C over stored (compressed) record bytes
  bytes records[]
```

### 7.1. Frozen Committed Record Identity & Wire/Storage Batch Contract (#32)

Every committed record in StrataMQ carries a globally unique, k-sortable UUIDv7 `RecordId` (ADR-015) that MUST remain identical across commit, WAL recovery, segment roll, compaction, object-tier movement, replay, and redelivery. A decoder MUST NOT mint fresh random IDs when reading committed storage or delivery batches.

#### Decision Candidates Evaluated
1. **Explicit `RecordId` in committed record entries via versioned flag (Selected)**:
   - Publication batches (`PUBLISH_BATCH`) omit `RecordId` (`batch.flags` bit 2 `HAS_COMMITTED_IDS = 0`, entry flag bit 3 `ENTRY_FLAG_HAS_RECORD_ID = 0`).
   - Committed batches persisted in the WAL/segments and sent in `DELIVER_BATCH` set `HAS_COMMITTED_IDS = 1` / `ENTRY_FLAG_HAS_RECORD_ID = 1` and encode the broker-assigned 16-byte UUIDv7 `RecordId` inside each record entry.
2. **Derive `RecordId` from `(journal_id, position)`**: Rejected — breaks UUIDv7 timestamp-ordering and global k-sortability properties required by ADR-015 and couples public identity to physical position layout.
3. **Durable side index for `RecordId`s**: Rejected — adds a second write/recovery artifact that must remain atomically synchronized with every WAL append, segment roll, and object upload.
4. **Completely separate publication vs. committed batch formats**: Evaluated alongside Candidate 1 in ADR-P0-007 (shared vs. normalized tournament); Candidate 1 allows both zero-copy committed storage-to-delivery passthrough AND normalized ingress transformation while preserving identical identity semantics.

#### Normative Identity Rules
- **Assignment Point**: The broker mints UUIDv7 `RecordId`s exactly once during commit inside the owning storage group's commit domain, atomically with subject revision advancement.
- **Publish vs. Delivery Layout**: `PUBLISH_BATCH` carries uncommitted entries without `RecordId`; `PUBLISH_RESULT` returns the broker-assigned `RecordId`s and achieved durability; committed WAL/segment batches and `DELIVER_BATCH` carry those exact 16-byte `RecordId`s in each entry (`ENTRY_FLAG_HAS_RECORD_ID = 1`).
- **WAL & Segment Recovery**: Recovery decodes the stored `RecordId` directly from each committed entry — never minting new IDs — so recovery tests MUST assert `RecordId` equality rather than content-only equality.
- **Seek-by-`RecordId`**: Segments maintain sparse `(first_record_id, file_offset)` index entries; because UUIDv7 IDs are monotonic within a journal's commit order, binary search locates the target segment and block, followed by a bounded scan (or tail WAL scan for active entries).
- **Compaction & Object-Tier Movement**: Compaction and cold archival copy committed entries verbatim with their `RecordId`s and logical positions preserved.
- **ADR-P0-007 Gate**: The shared-versus-normalized codec tournament MUST benchmark both candidates with identical committed `RecordId` persistence and delivery semantics; ADR-P0-007 cannot transition to `Accepted` until this invariant is satisfied.

---

## 8. Publishing Operations

### 8.1. `PUBLISH` / `PUBLISH_BATCH`
```
PublishTarget {
  journal_id: JournalId,
  subject: Option<Subject>,
  expected_revision: ExpectedRevision,
}

ExpectedRevision := Any | NoSubject | Exact(u64)
```

- **Receipt**: Returns `PUBLISH_RESULT` with `commit_ts`, assigned record IDs, and `committed_subject_revision`.
- **OCC Rejection**: Returns `REVISION_CONFLICT` when `expected_revision` does not match current subject revision.
- **Transport Idempotency**: Evaluates `(producer_id, producer_epoch, sequence)`. Duplicate retries return the prior commit receipt with `deduplicated = true`.

---

## 9. Subscription Opening and Modes

```
SUBSCRIBE (0x0200) {
  subscription_id: SubscriptionId,
  mode: Stream | Work | Broadcast | Keyed | Ephemeral,
  start_position: Begin | End | RecordId(id) | Timestamp(ts),
  client_limits: ClientLimits
}
```

---

## 10. Demand Windows and Delivery

Flow control unifies push and pull semantics through receiver-authorized demand credits:

```
DEMAND (0x0210) {
  max_records: u32,
  max_bytes: u32,
  wait_ms: u32,
  continuous: bool
}
```

- Server delivers batches (`DELIVER_BATCH`) decrementing available credits.
- Client replenishes credits via `WINDOW_UPDATE (0x0211)`.
- If credits reach zero, delivery halts; memory usage is bounded on both broker and client.
- **Window Expiry (`wait_ms`)**: `wait_ms == 0` sets no deadline; `wait_ms > 0` sets a deadline at `now + wait_ms`. Once `now >= deadline`, delivery halts and both `deduct` and `WINDOW_UPDATE` return `WindowExpired` until a new `DEMAND` opens a fresh window.
- **Continuous vs Pull (`continuous`)**: `continuous == true` keeps the stream subscribed to server-pushed `DELIVER_BATCH` frames as new records arrive while credits remain; `continuous == false` performs pull delivery for the current window without unsolicited pushes once a batch has been delivered.
- **Oversized Record Forward Progress**: To prevent head-of-line stalls when the next record in an ordered stream exceeds `remaining_bytes`, a single record (`records == 1`) is always permitted on a fresh credit grant (`delivered_since_credit == 0`) provided at least 1 record and 1 byte of credit remain; `remaining_bytes` saturates to `0` and delivery halts until replenished. Single-record overshoot is bounded by publish-time admission against `MAX_TOTAL_LEN` (16 MiB).

---

## 11. Work Delivery and Leases

In `Work` mode, `DELIVER_BATCH` includes per-record lease metadata:
- `lease_id`: UUIDv7 identifying the lease instance.
- `generation`: Monotonically increasing counter for this record.
- `expires_at`: Absolute timestamp when the lease expires.

### Operations:
- `ACK_BATCH (0x0230)`: `[{ record_id, lease_id, generation }]`
- `NACK (0x0231)`: `RecordId, lease_id, generation, reason`
- `EXTEND_LEASE (0x0232)`: `RecordId, lease_id, generation, extension_ms`

Stale generation attempts receive `STALE_LEASE` (error `0x0041`) and are deterministically rejected.

---

## 12. Stream Cursor Operations

- `SEEK (0x0240)`: Repositions cursor by logical record ID, timestamp, or offset.
- `COMMIT_CURSOR (0x0241)`: Durably persists the consumer offset for the subscription.

---

## 13. Replay Operations

- `CREATE_REPLAY (0x0300)`: Spawns an isolated replay branch without disturbing active production subscription cursors.

---

## 14. Atomic Messaging Operations

- `BEGIN_OPERATION (0x0310)`: Initializes a broker-local transaction within a single storage ownership domain.
- Groups publishes and ACKs atomically:
  ```
  BEGIN_OPERATION -> op_id
  PUBLISH_BATCH { op_id, ... }
  ACK_BATCH { op_id, ... }
  COMMIT_OPERATION { op_id }
  ```

---

## 15. Flow Control and Throttling

### 15.1. Graceful Shutdown and `GOAWAY (0x7FFF)`
- Either peer may initiate graceful teardown by sending `GOAWAY (0x7FFF)` on `stream_id = 0` with `flags = FIN` (or `ERROR | FIN` on fatal protocol rejection).
- **Drain Sequence**:
  1. The sender transmits `GOAWAY` carrying the last accepted `(stream_id, request_id)` (or `0, 0` during server-wide shutdown) and an optional UTF-8 diagnostic message bounded to the effective outbound `max_send_frame_bytes` (truncated only at a valid UTF-8 character boundary).
  2. The sender drains already-accepted in-flight requests up to a bounded teardown deadline (`shutdown_timeout`), then flushes and closes the transport.
  3. Any new request frames received from a peer after `GOAWAY` has been sent MUST be ignored or rejected without mutating broker state.
  4. Clients receiving `GOAWAY` MUST stop initiating new requests on that connection, reconnect to open a new session, and retry eligible idempotent operations.

### 15.2. Throttling and Backpressure Hints
- When broker resource budgets (CPU, WAL write queue, memory, or connection in-flight cap) are saturated, the broker responds with `SERVER_BUSY (0x0050)` (retryable, request-scoped) and/or emits `HINT (0x03F0)` carrying a `retry_after_ms: u32` backoff guidance.
- Per-connection in-flight dispatch concurrency and outbound write queues are strictly bounded (ADR-006); slow-reading peers experience transport backpressure rather than unbounded broker memory growth.

---

## 16. Errors and Retries

### 16.1. Error Payload and Correlation
- Every `ERROR (0x7FFE)` frame carries `flags = ERROR`, echoes the originating `(stream_id, request_id)` for deterministic client correlation, and encodes:
  - `error_code (u16)`: Canonical Draft 0 code from the table below.
  - `retryable (u8)`: `0 = non-retryable`, `1 = retryable`.
  - `retry_after_ms (u32)`: Optional backoff hint (`0` if none).
  - `message (UTF-8 bytes)`: Optional human-readable diagnostic, strictly bounded to the peer's `max_send_frame_bytes` (truncated only at a UTF-8 character boundary).

### 16.2. Normative Draft 0 Error Classification

| Code | Name | Scope | Retryable | Trigger / Semantics |
|---|---|---|---|---|
| `0x0001` | `INVALID_VERSION` | Connection-fatal (`GOAWAY`) | No | Unsupported frame or `HELLO` version |
| `0x0002` | `MALFORMED_FRAME` | Connection-fatal (`GOAWAY`) | No | Truncated frame/EOF, unknown flags, non-zero reserved bytes, mismatched length |
| `0x0003` | `FRAME_TOO_LARGE` | Connection-fatal (`GOAWAY`) | No | `payload_len > max_recv_frame_bytes` |
| `0x0004` | `INVALID_OPCODE` | Connection-fatal (handshake) / Request-scoped | No | Non-`HELLO` first frame (fatal) or `HELLO` sent twice |
| `0x0005` | `UNSUPPORTED_OPCODE` | Request-scoped (`ERROR`) | No | Unmapped `Opcode::Unknown(u16)` post-handshake; connection stays alive |
| `0x0010` | `MALFORMED_PAYLOAD` | Request-scoped (`ERROR`) | No | Invalid UTF-8, bad `RecordBatchV0` header, non-canonical bool, bad CRC32C |
| `0x0011` | `BATCH_TOO_LARGE` | Request-scoped (`ERROR`) | No | Record count exceeds `max_batch_records` or single record exceeds `MAX_TOTAL_LEN` |
| `0x0020` | `REVISION_CONFLICT` | Request-scoped (`ERROR`) | No (re-read) | `ExpectedRevision` OCC mismatch on subject append |
| `0x0021` | `REVISION_WITHOUT_SUBJECT` | Request-scoped (`ERROR`) | No | Non-`Any` `ExpectedRevision` supplied without a subject |
| `0x0030` | `WINDOW_NOT_OPEN` | Stream-fatal / Request-scoped | No | `WINDOW_UPDATE` received before `DEMAND` opened a window |
| `0x0031` | `WINDOW_EXPIRED` | Request-scoped (`ERROR`) | Yes (new `DEMAND`) | `WINDOW_UPDATE` or delivery attempted after `wait_ms` deadline elapsed |
| `0x0032` | `POSITION_EXPIRED` | Stream-fatal / Request-scoped | No (re-seek) | Requested cursor or replay position has aged out past retention floor (#33) |
| `0x0041` | `STALE_LEASE` | Request-scoped (`ERROR`) | No | `ACK_BATCH`/`NACK`/`EXTEND_LEASE` with stale generation, wrong lease ID, or expired lease |
| `0x0050` | `SERVER_BUSY` | Request-scoped (`ERROR`) | Yes | Broker throttled due to saturation; honor `retry_after_ms` |
| `0x0051` | `INTERNAL_ERROR` | Request-scoped (`ERROR`) | Yes | Unexpected transient broker failure |

### 16.3. Reconnection and Duplicate Request Semantics
- **New Session on Reconnect**: Every reconnect starts a fresh transport session (`HELLO` → `WELCOME` with a new `SessionId`) unless `session_resumption (0x0200)` is negotiated in a future phase.
- **Ephemeral Connection State**: Active logical `stream_id` registrations and in-flight `DemandTracker` credit windows are scoped to the transport session and do **not** silently transfer across reconnects; clients re-open streams and issue fresh `DEMAND` grants.
- **Durable Broker State**: Committed journal records, subject revisions, and durable subscription cursors (`COMMIT_CURSOR`) survive reconnects as broker state.
- **Work Lease Fencing**: In-flight work leases remain fenced by `(lease_id, generation)` across reconnects. A reconnected worker may ACK a still-valid lease if it presents the matching `(record_id, lease_id, generation)` before expiry; once expired and redelivered, stale generations are deterministically rejected with `STALE_LEASE (0x0041)`.
- **Duplicate Publish Retries**: Producers retrying a `PUBLISH_BATCH` after a disconnect or timeout reuse `(producer_id, producer_epoch, first_sequence)`. When the batch was already committed, the broker returns the prior `PUBLISH_RESULT` with `deduplicated = true` and the original broker-assigned `RecordId`s without duplicating records.
- **Session Resumption Deferral**: Durable session resumption is explicitly deferred to **Phase P2 (Issue #46)** behind reserved capability bit `0x0200`.

---

## Appendix A. Draft Opcode Registry

| Opcode | Name | Direction | Category |
|---|---|---|---|
| `0x0001` | `HELLO` | C → S | Session |
| `0x0002` | `WELCOME` | S → C | Session |
| `0x0003` | `AUTH` | Both | Security |
| `0x0004` | `PING` / `PONG` | Both | Heartbeat |
| `0x0010` | `METADATA` | Both | Discovery |
| `0x0100` | `PUBLISH` | C → S | Publishing |
| `0x0101` | `PUBLISH_BATCH` | C → S | Publishing |
| `0x0102` | `PUBLISH_RESULT` | S → C | Publishing |
| `0x0200` | `SUBSCRIBE` | C → S | Subscription |
| `0x0201` | `SUBSCRIBED` | S → C | Subscription |
| `0x0210` | `DEMAND` | C → S | Flow Control |
| `0x0211` | `WINDOW_UPDATE` | C → S | Flow Control |
| `0x0220` | `DELIVER_BATCH` | S → C | Delivery |
| `0x0230` | `ACK_BATCH` | C → S | Work Queue |
| `0x0231` | `NACK` | C → S | Work Queue |
| `0x0232` | `EXTEND_LEASE` | C → S | Work Queue |
| `0x0240` | `SEEK` | C → S | Stream |
| `0x0241` | `COMMIT_CURSOR` | C → S | Stream |
| `0x0300` | `CREATE_REPLAY` | C → S | Replay |
| `0x0310` | `BEGIN_OPERATION` | C → S | Atomic Ops |
| `0x0311` | `COMMIT_OPERATION` | C → S | Atomic Ops |
| `0x03F0` | `HINT` | S → C | Flow Control |
| `0x7FFE` | `ERROR` | Both | System |
| `0x7FFF` | `GOAWAY` | Both | Lifecycle |
