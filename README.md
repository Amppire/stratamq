# StrataMQ

StrataMQ is a Rust-native messaging and event-streaming project. Its core design is a common immutable journal with stream (cursor-based) and work (lease-based) subscriptions, so applications can use durable streaming, replay and task delivery without separate authoritative payload stores.

**Current goal: a working single-node alpha, not a distributed production broker.** Existing experimental work is preserved while the new development track focuses on correctness, a minimal durable storage path, and developer usability.

- [Baseline architecture](docs/architecture.md)
- [Release roadmap](docs/roadmap.md)
- [Active GitHub milestones](https://github.com/Amppire/stratamq/milestones)

## Development

`dev` is the baseline integration branch; branch from it for new work. `experimental` preserves previous work and existing pull requests. `main` is the existing stable lineage. Verified implementations will be ported selectively as part of #63; the initial dev branch does not yet contain all experimental functionality.

Use the Rust toolchain in `rust-toolchain.toml`:
```sh
cargo build --workspace
cargo test --workspace
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
```

The planned local run/publish/consume quickstart will be added with #61 and #62. Do not assume durable or remote production operation before the corresponding acceptance criteria are met.

StrataMQ retains its product-specific persistence logic; generic storage mechanisms will come from a separate embeddable storage kernel. No additional server or Stavi deployment is required.

Developed by Haris and Shaunak. Workspace license declaration: Apache-2.0.
