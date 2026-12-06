# Contributing

## Toolchain

PACE is qualified on **Rust 1.100.1** (edition 2024). `rust-toolchain.toml`
pins the stable channel for development; nightly is used only for Miri.
Do not add runtime dependencies: the crate must stay dependency-free
outside `std` (dev-only test infrastructure in `src/` test modules is
existing practice; new dependencies need explicit justification).

## Building and testing

```sh
cargo fmt --all --check
cargo check --locked --offline --all-targets
cargo clippy --locked --offline --all-targets -- -D warnings
cargo test --locked --offline
cargo test --locked --offline --release
cargo test --locked --offline --doc
```

Run targeted regressions first while iterating (`cargo test --test
<suite> <name>`), then the full suites before submitting. Risk-based
verification is expected: concurrency/unsafe-adjacent changes need
deterministic interleaving tests or bounded models in the existing
style, fault-injection sweeps for allocation paths, and Miri runs for
the touched unsafe-adjacent code (`-Zmiri-ignore-leaks` only for the
documented intentional-retention fixtures).

## Conventions

- Locked, offline commands in documentation and CI (`--locked --offline`).
- Public API is safe: no new `unsafe` entry points. Unsafe code stays
  confined to the `backend` module and `object::typed_bridge`; every
  unsafe block needs a concrete safety argument at the site.
- Errors are owned values; failures that take ownership must preserve
  the caller's input. No global last-error, no panics on invalid public
  input, no callbacks while internal locks are held.
- Keep the two profiles (debug/release) and doctests green; examples in
  `examples/` must compile and run (`cargo run --example <name>`).
- Document behavior changes in `CHANGELOG.md` and the relevant guide
  under `docs/`.

## Issues

Include a minimal reproduction (crate version, toolchain, target,
expected vs actual), and whether the failure is deterministic or
schedule-dependent. For concurrency reports, note the thread/worker
configuration (`Config::with_workers`) involved.
