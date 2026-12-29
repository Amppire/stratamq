# Contributing

Follow the [Code of Conduct](CODE_OF_CONDUCT.md) and [baseline architecture](../docs/architecture.md).

Use `dev` for new feature branches and PRs. The archived `experimental` branch and its PRs retain prior research for reference only. Inherit only implementation and tests committed to `main`; do not merge, cherry-pick or copy experimental changes. Build new functionality independently on `dev`.

Keep changes focused on a milestone outcome, use safe Rust in core code, avoid unbounded work and unchecked untrusted input, and test the observable contract. Use structured errors rather than production panics. Document only material design decisions and public guarantees.

Before submitting a PR run:
```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```
Run relevant integration/restart tests if persistence or delivery changes. No benchmark or ADR is required for ordinary baseline work. Performance claims require an equivalent measured baseline.
