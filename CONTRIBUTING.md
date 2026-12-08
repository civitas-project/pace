# Contributing

## Toolchain

PACE is qualified on **Rust 1.100.1** (edition 2024). `rust-toolchain.toml`
pins the stable channel for development; nightly is used only for Miri.
Do not add runtime dependencies: the crate must stay dependency-free
outside `std` (dev-only test infrastructure in `src/` test modules is
existing practice; new dependencies need explicit justification).
The current test-only exceptions are proptest (dev-dependency) and
shuttle (optional dependency behind the off-by-default `shuttle`
feature, reachable only from `src/sync_adapter.rs`); neither is in
the default build's dependency graph. See "Verification
infrastructure" below.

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

## Verification infrastructure

Three test-only tools sit alongside the existing suites. None of
them changes runtime dependencies, the public API, or lock/memory
ordering in the default build.

| Tool | Role | Entry point |
|---|---|---|
| proptest | Operation-sequence properties checked against small independent reference models | `tests/proptest_model.rs` |
| shuttle | Deterministic scheduling (randomized and PCT) over actual PACE paths | `tests/shuttle_concurrency.rs` |
| cargo-nextest | Native test runner: process isolation, profiles, timeouts, JUnit | `.config/nextest.toml` |

Run the suites with:

```sh
cargo fetch --locked        # once, to cache the new dev dependencies
cargo nextest run --profile ci --locked
cargo test --locked --features shuttle --test shuttle_concurrency
cargo test --locked --offline --doc
cargo test --locked --offline --examples
```

Budgets are environment variables, set by CI per event and
overridable locally. Invalid or zero values are hard errors, not
fallbacks. The shuttle step budget is `PACE_SHUTTLE_MAX_STEPS`
(scheduler steps per execution, default 1,000,000):

| Event | `PACE_PROPTEST_CASES` | `PACE_SHUTTLE_ITERATIONS` | nextest profile |
|---|---|---|---|
| push | 64 (smoke) | 32 (smoke) | `ci` |
| pull_request | 256 | 128 | `ci` (+ release run) |
| schedule / manual | 512 (deep) | 512 (deep) | `deep` |

Shuttle mode swaps the internal primitives through
`src/sync_adapter.rs` (std by default, shuttle with
`--features shuttle`). Run the shuttle suite only as shown above,
with `cargo test` and only that test binary. Never run the whole
suite or the lib unit tests with the feature enabled: those tests
spawn real threads and would mix them with shuttle primitives the
scheduler does not control. Miri stays a separate gate; shuttle
finds schedule-dependent logic bugs at native speed but does not
replace Miri's undefined-behavior checking.

To replay a failure:

- Proptest prints the failing case and persists it under
  `proptest-regressions/`. Re-running the same test reproduces it;
  the shrunk case is the minimal sequence. Keep the regression file
  when you fix the underlying issue.
- Shuttle prints a failing schedule and seed. Replay one scenario
  with `PACE_SHUTTLE_REPLAY=<schedule> cargo test --features shuttle
  --test shuttle_concurrency <name>`; this works for PCT failures
  too because both schedulers share one runner. Or pin the seed
  with `SHUTTLE_RANDOM_SEED=<seed>` for randomized runs. Never set
  the replay variable in CI qualification steps.

When adding coverage:

- Properties: add a test in `tests/proptest_model.rs` with a simple
  independent model (a `Vec`, a small edge table, a byte vector) and
  assert invariants after every operation. Generate operation
  sequences (16 to 64 ops), not single values. Treat budget
  rejection as a legal outcome; assert conservation and rollback
  instead of assuming capacity. Avoid precondition filtering that
  discards cases; compute valid ranges from the model at run time.
  When the charged size matters, use fixed-size inline payloads
  (see the `Payload` classes in that file): a `Vec` heap buffer is
  outside the hard budget and its length does not vary the charged
  extent. Keep `Vec<u8>` for stream models only.
- Shuttle scenarios: add a scenario function plus a `#[test]`
  wrapper using `run_scenario` in `tests/shuttle_concurrency.rs`.
  Keep actor counts small (at most four scenario threads), bound
  every poll loop, and avoid sleeps, wall-clock deadlines, and
  `catch_unwind` panic paths inside tasks (shuttle reports any
  caught panic as a task failure). Opposite-order cross-thread
  nesting is outside the PACE contract and must not be asserted to
  complete.

Known fidelity limits of shuttle mode (RwLock downgrade emulation,
`JoinHandle::is_finished`, recursive-read detection, caught panics)
are listed in `docs/engineering/status.md`. CI wiring (pinned
nextest 0.9.152 with checksum verification, fetched locked
dependencies, JUnit artifacts, per-event budgets) lives in
`.github/workflows/ci.yml`; do not duplicate it in a second
pipeline.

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
