# StrataMQ baseline architecture

This is the active design for the new `dev` branch. The former development branch and its implementations, tests, specifications and PR stack are preserved as historical references only. No experimental implementation is assumed present or approved for migration. Only code already committed to `main` is inherited. The issue backlog and milestones describe the work to do.

## What we are building

A lightweight, standalone Rust broker that supports durable event streaming and reliable work delivery over the same immutable logical records. The first deliverable is a correct single-node alpha that developers can run locally. Optimize only after the functional baseline exists and there is a measured bottleneck.

## Core constructs

- **Journal:** logical ordered collection of immutable records. A record has a stable broker-assigned UUIDv7 ID, payload, optional subject, metadata, timestamp and an ordering-domain position. Logical identity is independent of physical storage location.
- **Subject:** optional entity stream within a journal. Subject revisions and conditional append (OCC) are preserved. A committed append and required revision metadata must recover together.
- **Stream subscription:** independent delivery and committed cursors; broadcasting is independent cursors, ordinary replay is seeking. A durable checkpoint must survive restart.
- **Work subscription:** at-least-once processing, bounded competing-consumer delivery, fenced leases, ACK/NACK, basic retries and terminal/dead-letter state. Keyed ordering remains a work policy, not a separate engine. Successful durable ACKs must survive restart; external effects are not exactly-once.
- **NMP/TCP:** implement minimal Draft 0 framing, handshake and receiver-granted demand afresh in `protocol-core`; TCP only. Keep credits bounded and return an explicit insufficient-credit outcome when a record cannot fit the remaining window. Do not require historical opcode compatibility or advanced window scheduling. Wire batches are separate from physical storage framing; preserve committed record identity. The 24-byte big-endian header is version (1), flags (1), opcode (2), stream ID (4), request ID (8), payload length (4), reserved (4). Reject invalid reserved fields, bounds and malformed frames defensively. Advertise only supported capabilities. Ordinary reconnect uses durable cursor state and fenced work reacquisition; no durable session resumption in the alpha.
- **Retained payloads:** consumers reference shared records; no second authoritative copy. Retention must not silently discard unfinished work, rewind a cursor or change surviving identities. Return explicit expired-position errors.

## Architecture and ownership

```
SDK / CLI
    |
NMP/TCP server (bounded buffers and simple config)
    |
journal + stream/work semantics
    |
StrataMQ storage-core (messaging-specific persistence)
    |
embedded shared storage kernel (separate repository)
```

Keep the domain types, record and in-memory journal/OCC, basic stream/work subscription state and other code actually committed to main. `protocol-core`, `storage-core`, `server`, `cli`, `bench` and `sharding` start as stubs; keyed work is incomplete. Implement missing behavior and tests on dev. The new `storage-core` coordinates product-specific commit domains, journal layout/encoding, metadata schemas, visibility, recovery and retention safety. It is not a universal storage engine.

The separately maintained storage kernel provides generic local append/read, transactional/conditional metadata operations, durable commit and recovery mechanisms, I/O and integrity. It does not know about journals, subjects, NMP records, subscriptions, producer policies or StrataMQ receipts. The exact API will be defined by #42 together with the kernel project; no dependency repository/name is assumed yet. Start with one local commit domain; do not introduce a networked storage service, alternate production WAL, distributed transaction framework, or speculative backend interfaces. An in-memory test double is fine but never reports durable success.

Physical recovery belongs to the kernel; StrataMQ restores product state and only becomes ready after validation. Publish acknowledges only achieved durability; failed sync or corruption cannot produce false success. Preserve stable IDs, subject heads, cursor checkpoints and durable ACK/retry outcomes after restart. In-flight leases are invalidated/recovered with generation fencing and documented eligibility rules; process-local monotonic instants must never be persisted as wall-clock deadlines.

## Single-node alpha scope

Build a new bounded record codec, TCP protocol and server from the main-derived workspace. Extend the main journal, record and stream/work state machines where appropriate; implement durability, timing and credits afresh. Use simple uncompressed batches initially; reject unsupported compression and bound lengths before allocation. Implement local persistent publication, delivery, checkpoints, ACK/NACK, retries, retention, a Rust client and CLI, simple startup/config and restart tests. Default to loopback; do not expose unauthenticated alpha deployments on public interfaces. No experimental code or tests are a dependency or release prerequisite. Basic security, TLS and authentication are required before remote/untrusted exposure (M2).

Deliver a runnable publish → consume → acknowledge → restart → resume example. Unit and integration tests, fmt, clippy and necessary crash tests are correctness gates. No throughput target, competing implementations, performance tournament, synthetic benchmark report or advanced ADR process is required to release M1.

## Explicitly out of scope for M1

Compression (unless a demonstrated baseline need arises); QUIC; alternate object-first/hybrid storage; virtual sharding, consensus, replication and rebalancing; adaptive scheduling; arbitrary distributed transactions; durable session token resumption; isolated replay branches; exhaustive benchmark matrix; broad protocol compatibility or SDK ecosystem. Do not create speculative subprojects for these. Keep product-specific persistence independent of future storage-kernel replication policy.

## Working agreements

- `main` remains the stable lineage; `dev` is the new baseline track, branched from main. `experimental` preserves the former dev history and original PR stack.
- Do not merge, cherry-pick or copy experimental implementations, tests or PR changes onto dev. Historical branches and PRs may be consulted for lessons only. Start each active issue from the main-derived workspace (#63).
- Preserve relevant tests and features already committed to main. Prefer direct implementations and narrow boundaries. Add complexity only for observed requirements, correctness or measured defects.
- Milestones are release outcomes, not detailed speculative subsystem programs. See [roadmap.md](roadmap.md).
