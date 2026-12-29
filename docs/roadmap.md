# Release roadmap

The new development track starts from main, not experimental, and establishes a baseline before measuring or optimizing it. Experimental work is historical reference only. GitHub milestones and issues are the current execution plan. Dates are intentionally unset.

| Milestone | Release outcome |
| --- | --- |
| [M1 - Single-node alpha](https://github.com/Amppire/stratamq/milestone/4) | Local durable broker, stream/work delivery, Rust client, simple CLI, recovery and safe limits. |
| [M2 - Developer preview](https://github.com/Amppire/stratamq/milestone/5) | Secure deployment, retry-safe publishing, useful keyed/DLQ workflows, packaging and practical client examples. |
| [M3 - Distributed beta](https://github.com/Amppire/stratamq/milestone/6) | Minimal replicated topology after evaluating available shared-kernel mechanisms, with verified failover and fencing. |
| [M4 - Measured performance and storage expansion](https://github.com/Amppire/stratamq/milestone/7) | Measure usable product and improve demonstrated bottlenecks, consider alternate storage/transport only if needed. |
| [M5 - Ecosystem and production maturity](https://github.com/Amppire/stratamq/milestone/8) | Adoption-driven integrations, compatibility, backup/restore, operations, advanced messaging. |

## Order of go

The sequence below covers every currently open issue. Numbers indicate recommended order to start/prioritize work, not a promise of strict serial completion. Issues within a workstream may proceed in parallel as soon as their required contract or implementation is available. GitHub issue acceptance criteria remain authoritative; a related-issue link is not automatically a blocking dependency. No issue is satisfied by code on experimental.

### M1 — Single-node alpha (27 issues)

**Immediate start:** #63, followed by the four contract issues (#32–35) and consolidation (#18). Agree the storage-kernel boundary (#42) early; do not wait for the kernel implementation to start the wire path.

| Order | Issue | Workstream | Execution notes / dependencies |
| ---: | --- | --- | --- |
| 1 | [#63 — Establish the Main-Derived Development Baseline](https://github.com/Amppire/stratamq/issues/63) | Workspace baseline | Verify main-derived source, build/test/fmt/clippy and record actionable gaps. |
| 2 | [#32 — Define Committed Record Identity & Wire/Storage Contract](https://github.com/Amppire/stratamq/issues/32) | Contracts | Define stable committed record identity and wire/storage boundary. |
| 3 | [#33 — Define Baseline Retention Safety Invariants](https://github.com/Amppire/stratamq/issues/33) | Contracts | Define retention safety and expired-position semantics. |
| 4 | [#34 — Define NMP Draft 0 Error, Reconnection & Frame Header Contract](https://github.com/Amppire/stratamq/issues/34) | Contracts | Define frame header, error and reconnect contract. |
| 5 | [#35 — Define Durable Messaging State & Recovery Semantics](https://github.com/Amppire/stratamq/issues/35) | Contracts | Define durable-before-response, atomicity and recovery semantics. |
| 6 | [#18 — Review & Consolidate Baseline Technical Contracts](https://github.com/Amppire/stratamq/issues/18) | Contracts | Consolidate #32–35 into the baseline contract; begin review alongside them. |
| 7 | [#42 — Define and integrate the minimum storage-kernel contract](https://github.com/Amppire/stratamq/issues/42) | Storage boundary | Agree minimal kernel API with separate project; integrate real primitives when available. Unblock test-double work once the contract is agreed. |
| 8 | [#38 — Persist publications through the kernel's local commit API](https://github.com/Amppire/stratamq/issues/38) | Storage path | Implement durable append/OCC and truthful receipts against #42; develop against non-durable double pending kernel. |
| 9 | [#10 — Implement the Baseline Record & Batch Codec](https://github.com/Amppire/stratamq/issues/10) | Wire path | Implement the uncompressed record/batch codec against #32. |
| 10 | [#31 — Implement Bounded Record and Batch Decoding](https://github.com/Amppire/stratamq/issues/31) | Wire path | Implement bounded decode and malformed-input tests alongside #10. |
| 11 | [#3 — Implement NMP Draft 0 24-Byte Binary Framing & Defensive Codec](https://github.com/Amppire/stratamq/issues/3) | Wire path | Implement NMP frame codec against #34; may run alongside #10/#31. |
| 12 | [#4 — Implement Session Lifecycle & Capability Negotiation (HELLO / WELCOME)](https://github.com/Amppire/stratamq/issues/4) | Wire path | Implement HELLO/WELCOME and supported capabilities after #3. |
| 13 | [#57 — Define Bounded Demand & Oversized-Record Forward Progress](https://github.com/Amppire/stratamq/issues/57) | Wire path | Specify strict credits, insufficient-credit response and hard admission limit; implement and verify with #5/#17. |
| 14 | [#5 — Implement Receiver-Authorized Demand Window Flow Control](https://github.com/Amppire/stratamq/issues/5) | Wire path | Implement demand/window accounting using #57; complete both together. |
| 15 | [#6 — Implement Tokio TCP Multiplexing Connection Actor & Session Dispatcher](https://github.com/Amppire/stratamq/issues/6) | Wire path | Implement TCP listener, connection actor and session routing after #3–5; use in-memory domain code for initial tests. |
| 16 | [#17 — Integrate NMP Publish Ingress & Commit Receipts](https://github.com/Amppire/stratamq/issues/17) | First vertical slice | Wire publish ingress to #10/#31, #6 and #38; exercise in-memory first, then confirm actual durability and receipt identity. |
| 17 | [#41 — Persist stream subscription checkpoints](https://github.com/Amppire/stratamq/issues/41) | Durable subscription state | Implement stream checkpoint persistence using #35/#42/#38. |
| 18 | [#52 — Make lease and retry timing restart-safe](https://github.com/Amppire/stratamq/issues/52) | Durable subscription state | Implement simple lease timing, generation fencing and restart rules; can run alongside #41. |
| 19 | [#53 — Persist work acknowledgements and retry state](https://github.com/Amppire/stratamq/issues/53) | Durable subscription state | Implement persisted work ACK/NACK/retry/terminal state using #35/#42 and #52; coordinate with #41. |
| 20 | [#37 — Recover messaging state at broker startup](https://github.com/Amppire/stratamq/issues/37) | Recovery | Restore journal, subject heads, cursors and work state; finish after #38/#41/#52/#53. |
| 21 | [#43 — Implement minimal safe journal retention](https://github.com/Amppire/stratamq/issues/43) | Retention | Implement safe reclamation after #33, #41, #53 and recovery behavior #37. |
| 22 | [#40 — Run a standalone broker with safe startup and shutdown](https://github.com/Amppire/stratamq/issues/40) | Broker lifecycle | Integrate config, loopback binding, startup/readiness and shutdown after #6; complete with #37 and #38. |
| 23 | [#39 — Connect durable publish and stream/work delivery to NMP](https://github.com/Amppire/stratamq/issues/39) | Integrated broker | Connect durable publish and stream/work delivery after #17, #38, #41, #53 and #37; respect #5/#57 and #43. |
| 24 | [#62 — Provide a minimal Rust client for publishing and consuming messages](https://github.com/Amppire/stratamq/issues/62) | Developer experience | Implement Rust client against #3/#4/#34 contracts; start early with test server, finish against #39. |
| 25 | [#61 — Provide simple CLI commands and a local quickstart](https://github.com/Amppire/stratamq/issues/61) | Developer experience | Implement CLI and quickstart after #62/#40; verify with #39. |
| 26 | [#16 — Test crash recovery and stale acknowledgements](https://github.com/Amppire/stratamq/issues/16) | Correctness validation | Write failure/restart tests during development; complete against actual durable integrated broker (#37–43, #52/#53). |
| 27 | [#45 — Validate and release the functional single-node alpha](https://github.com/Amppire/stratamq/issues/45) | Alpha release | Verify complete local publish → consume → ACK → restart → resume, actual kernel durability, #16, #61/#62 and all M1 acceptance criteria. |

#### Parallel development and integration checkpoints

- **Storage:** #42 (contract first) → #38 → #41/#52/#53 → #37 → #43. #42's actual kernel integration and all durable acceptance tests require the separate kernel repository's supported local commit/recovery mechanisms. A non-durable test double unblocks semantic and transport tests; it is not a substitute for durable completion.
- **Network:** #34 → #3/#10/#31 → #4/#57/#5 → #6 → #17. #32 is needed for record identity in #10. Implement the first end-to-end publish with the main-derived in-memory journal before adding real durability. The codec and demand requirements are developed together, not as serial research projects.
- **Convergence:** #39 connects the two workstreams, #40 provides lifecycle/readiness, #62 develops against the agreed protocol and #61 makes it usable. #16 is written incrementally as behaviors land. #45 is the only M1 release acceptance issue; no benchmark or competitive throughput gate.

### M2–M5 — After the single-node alpha

Finish the previous milestone's release outcome before moving into the next, except for narrow dependency discovery or planning. Later experimental evaluations are conditional; a documented no-change decision is valid. Do not make speculative later requirements prerequisites for M1.

| Order | Issue | Workstream | Execution notes / dependencies |
| ---: | --- | --- | --- |
| 28 | [#65 — Make retry-safe publishing explicit and durable](https://github.com/Amppire/stratamq/issues/65) | Developer preview | Implement durable producer deduplication; depends on local atomic commit and truthful receipts. |
| 29 | [#64 — Complete developer-facing keyed processing and dead-letter operations](https://github.com/Amppire/stratamq/issues/64) | Developer preview | Complete keyed ordering and DLQ workflows; coordinate authorization with #66. |
| 30 | [#66 — Secure the broker for developer-preview deployments](https://github.com/Amppire/stratamq/issues/66) | Developer preview | Implement TLS, authentication and authorization; can run in parallel with #64/#65. Block untrusted network exposure until complete. |
| 31 | [#51 — Validate reliability for the developer preview](https://github.com/Amppire/stratamq/issues/51) | Preview validation | Validate deduplication, keyed/DLQ and security behavior after #64–66; start tests in parallel. |
| 32 | [#68 — Package the developer preview and publish practical SDK examples](https://github.com/Amppire/stratamq/issues/68) | Preview release | Package and document developer preview; start packaging early, publish only after #51 and secure deployment. |
| 33 | [#67 — Define the minimum replicated deployment after the single-node preview](https://github.com/Amppire/stratamq/issues/67) | Distributed beta | After M2, assess kernel capabilities and define minimum replicated topology; create implementation issues only when necessary, verify failover/fencing before beta. |
| 34 | [#7 — Evaluate delivery performance only after the baseline](https://github.com/Amppire/stratamq/issues/7) | Measured performance | Measure representative delivery throughput/latency and buffers on usable broker; optimize only demonstrated bottlenecks. |
| 35 | [#47 — Optimize recovery time only when needed](https://github.com/Amppire/stratamq/issues/47) | Measured performance | Measure recovery cost and optimize only if unacceptable; parallel with #7. |
| 36 | [#13 — Evaluate alternative storage only against a working local baseline](https://github.com/Amppire/stratamq/issues/13) | Conditional storage expansion | Investigate alternatives only if measurements demonstrate storage cost, capacity or latency issue; #47 may inform decision. |
| 37 | [#8 — Evaluate QUIC only if TCP is a measured bottleneck](https://github.com/Amppire/stratamq/issues/8) | Conditional transport expansion | Evaluate QUIC only if #7 or other representative measurements demonstrate TCP limitation. |
| 38 | [#69 — Prioritize ecosystem and production maturity from real adoption needs](https://github.com/Amppire/stratamq/issues/69) | Ecosystem planning | Prioritize real adoption and operations needs after M3/M4; no speculative implementation. |
| 39 | [#46 — Consider session resumption only if reconnect is inadequate](https://github.com/Amppire/stratamq/issues/46) | Conditional ecosystem feature | Evaluate session resumption only if demonstrated normal reconnect limitation; use #69 priorities and #66 security guarantees. |

## Completion and scope rules

- Develop on branches from dev; do not merge, cherry-pick or copy experimental code or tests. Preserve relevant implementation and tests committed to main.
- Keep issue milestones and acceptance criteria unchanged unless the implementation reveals a concrete need for a separate scope decision.
- Establish correctness and usability before optimizing. Measurements are introduced in M4; M1/M2 tests validate functionality, limits, recovery and security, not competitive performance.
- Later milestones are release outcomes, not exhaustive implementation plans. Add detailed issues only as actual requirements and storage-kernel capabilities become known.
