# Release roadmap

The new development track establishes a baseline before measuring or optimizing it. GitHub milestones and issues are the current execution plan. Dates are intentionally unset.

| Milestone | Release outcome |
| --- | --- |
| [M1 - Single-node alpha](https://github.com/Amppire/stratamq/milestone/4) | Local durable broker, stream/work delivery, Rust client, simple CLI, recovery and safe limits. |
| [M2 - Developer preview](https://github.com/Amppire/stratamq/milestone/5) | Secure deployment, retry-safe publishing, useful keyed/DLQ workflows, packaging and practical client examples. |
| [M3 - Distributed beta](https://github.com/Amppire/stratamq/milestone/6) | Minimal replicated topology via shared-kernel mechanisms with verified failover and fencing. |
| [M4 - Measured performance and storage expansion](https://github.com/Amppire/stratamq/milestone/7) | Measure usable product and improve demonstrated bottlenecks, consider alternate storage/transport only if needed. |
| [M5 - Ecosystem and production maturity](https://github.com/Amppire/stratamq/milestone/8) | Adoption-driven integrations, compatibility, backup/restore, operations, advanced messaging. |

## Immediate work sequence

1. Port relevant existing implementations and tests onto dev (#63); review narrow baseline contracts (#18, #32–35) without changing the existing PR stack. Reuse codec and NMP (#10, #3–6, #17, #57); bound decompression (#31).
2. Define the separate kernel dependency boundary (#42). Build the local persistence integration (#38, #37), independent of advanced kernel features.
3. Persist stream cursors (#41) and work state/timing (#53, #52). Apply safe retention (#43). Wire the broker to durable storage (#39, #40).
4. Provide minimal Rust client and CLI (#62, #61). Validate correctness and recovery (#16), then release the alpha (#45).

No performance optimization or benchmark tournament blocks this sequence. The existing benchmark code is historical/optional reference, not a dependency of the broker. Later milestone issues are conditional when they refer to experiments; close without implementation if there is no user need or measured bottleneck.
