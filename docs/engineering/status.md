# PACE Implementation Status (Rust, Architecture v0.5.0)

**M8 is DONE** on source fingerprint `8881fc0810bfa0b431ab8cbda5346f5d3ac8cfb6cddbf57050403d020b456832`
(`src`, `tests`, `benches`). All B01–B23 corrective rows are ADDRESSED
([corrective ledger](corrective-ledger.md)) and all 49 decision-map rows carry
final dispositions ([decision map](decision-map.md)). Evidence for this exact
fingerprint is indexed in [evidence-index.md](evidence-index.md); the handoff
state is in [checkpoint.md](checkpoint.md).

Post-M8 note (2026-12-06): a first-public-release candidate is prepared on
candidate fingerprint `15ff696d1a6a811bfdab2e887720a78492caa3f79e4db43c559c13401aa68bfa`
(owner-chosen package name `pace`, dry-run simulation passed; docs/examples/CI; no production
logic changes vs the baseline above). Status is `READY_FOR_OWNER` pending the
owner decisions in `OWNER_RELEASE_CHECKLIST.md` (repository root); nothing
was committed, pushed, or published.

- Target crate: `pace` (`0.1.0`, Rust edition `2024`, MSRV `1.100.1`, zero
  third-party runtime dependencies)
- Toolchains: stable rustc/cargo 1.100.1 (`20ddd0171 2026-11-25`), nightly
  rustc 1.102.0-nightly (`5f4effd57 2026-11-13`) for Miri.
- Package `target/package/pace-0.1.0.crate`: 47 entries, no artifacts,
  SHA-256 `07aeefdeb4043269df52e0f2171ac0be3dcd4ea7a8c135741cf61ac8db3bca96`.

## Final gate (this fingerprint)

| Check | Result |
|---|---|
| `cargo fmt --all --check` | PASS |
| `cargo check --locked --offline --all-targets` | PASS |
| `cargo clippy --locked --offline --all-targets -- -D warnings` | PASS |
| `cargo test --locked --offline` | PASS — 337 passed, 0 failed, 12 ignored |
| `cargo test --release --locked --offline` | PASS — 337 passed, 0 failed, 12 ignored |
| Bounded concurrency models (`bounded_` filter) | PASS — 10 passed |
| Targeted Miri (`-Zmiri-ignore-leaks`, 6 tests incl. new stream/tracker regressions) | PASS |
| `cargo doc` with warnings denied | PASS |
| Release benches | PASS (executed; OPT comparisons in [optimization-map.md](optimization-map.md)) |
| `cargo package --allow-dirty` + independent extracted-crate consumer | PASS (`pace_consumer_smoke OK`) |

The 12 ignored tests are the release comparative-timing fixtures, executed
under `--ignored` during the OPT01/03/04/05/06/07/08/09 comparisons. Miri
selection excludes quarantine-retaining cases (intentional charged retention),
the worker-park lifecycle test (threads not emulated to exit), and the
256-writer shared fanout fixture (interpreter exceeded 28 minutes; native
GREEN plus mutation RED and the coordination-level Miri fanout cover it).

## Milestone gates

| Gate | Status |
|---|---|
| M-1 Foundation, M0 Resource & identity, M1 Local memory | DONE |
| M2 Local objects, M3 Serial relocation | DONE |
| M4a Shared baseline, M4b Advanced coordination, M4c Resource & admission | DONE |
| M5 Specialized, M6 Dependency graph, M7 Recovery & shutdown | DONE |
| M8 Release readiness (coordination closure, bounded models A1–A6, GrantCertificate, OPT01–OPT12 dispositions, B01–B23 closure) | DONE |

## Documented limitations (by design, not open defects)

- Cross-thread user-held lock/lease cycles are outside the guarantee
  (blueprint §3); same-thread self-blocking is rejected (I-13, B08).
- Panicking destructors quarantine payload and edges permanently; downstream
  objects stay blocked and edge removal at Blocked/Quarantined endpoints is
  denied until ownership could be proven (B22).
- Optional scope deferred per blueprint §19: non-`'static` stored scopes,
  automatic owning wrapper, relaxed SCC destruction, weaker memory ordering
  and cache padding (`CONDITIONAL_DISABLED` rows in the decision map).
- Package owner metadata (license/repository) remains unset pending owner
  decision (`OPEN-G1` governance, does not block engineering completion);
  no commit or publish was performed.

## Verification infrastructure snapshot (2026-12-08)

Automated verification tooling was added on branch
`feat/verification-infra` from `dev` at `6fd82fc` (merge of the deep-audit
remediation, tree identical to `a721238`). Changes are uncommitted pending
owner approval; nothing was pushed or published for this work. Historical
evidence above is unchanged and does not describe the new tree.

Tools (all test-only; the default build still has zero third-party
runtime dependencies, confirmed by `cargo tree --edges normal` on the
packaged crate):

- proptest 1.12.0 as a dev-dependency: `tests/proptest_model.rs` holds
  six model-based properties (ledger conservation and insert rollback,
  stale-handle rejection across slot reuse, stream bytes against a
  `Vec<u8>` model, object dependency graph against an edge table,
  shared-root transaction atomicity, compaction preservation and
  stability). Operation sequences of 16 to 64 steps; budgets are
  64 cases (push), 256 (pull request), 512 (schedule/manual) via
  `PACE_PROPTEST_CASES`. Shrinking and file persistence
  (`proptest-regressions/`) are on by default.
- shuttle 0.9.11 as an optional dependency behind the off-by-default
  `shuttle` feature: `src/sync_adapter.rs` re-exports std primitives
  normally and the shuttle equivalents when the feature is on, so
  `tests/shuttle_concurrency.rs` runs actual PACE paths (leases,
  deferred requests, reservations, compaction, worker jobs, nested
  acquisition) under randomized scheduling and PCT (depth 2). Budgets
  are 32 iterations (push), 128 (pull request), 512 (schedule/manual)
  via `PACE_SHUTTLE_ITERATIONS`. Failing schedules replay with
  `PACE_SHUTTLE_REPLAY=<schedule>` or `SHUTTLE_RANDOM_SEED`.
- cargo-nextest 0.9.152 (pinned in CI with checksum verification;
  locally the same version): `.config/nextest.toml` profiles
  `default` (fail-fast), `ci` (complete results, JUnit to
  `target/nextest/ci/junit.xml`), and `deep` (300 s slow period).
  Retries are disabled in every profile. Long thread-heavy binaries
  run in a `heavy` test group capped at 2 threads. Doctests and
  examples stay on `cargo test` because nextest does not run them.

Results measured on this machine (warm caches unless noted):

| Check | Result |
|---|---|
| Baseline before changes (`cargo test`, same machine) | 346 passed + 12 ignored, 54.7 s wall including 12.8 s compile |
| `cargo nextest run --profile ci` | 349 passed, 12 skipped (ignored), 16.2 s execution; inventory equals `cargo test` minus the 12 ignored fixtures and 3 doctests (verified by name diff) |
| Warm `cargo test` on the final tree | 23.0 s wall vs 16.7 s nextest wall (process-per-test costs more total CPU; no correctness claim attached to the difference) |
| `cargo nextest run --profile ci --release` (256 cases) | 349 passed; 145.7 s wall including release compile, 11.5 s execution |
| Proptest 512 cases | 6 properties passed in 15.2 s |
| Shuttle 32 iterations x 7 scenarios | passed in 8.4 s |
| Shuttle 512 iterations x 7 scenarios | passed in 80.5 s (3584 executions) |
| `cargo package` + extracted consumer | PASS; normal-dependency graph contains only `pace` |
| fmt / clippy `-D warnings -D dead-code` (all targets, and shuttle target) | PASS |
| Rustdoc with warnings denied, doctests, examples | PASS |
| Targeted Miri subset (2 tests, normal leak check) | PASS |
| Cold build of all test binaries (fresh target dir, incl. proptest tree) | 56.9 s wall; the pre-change zero-dependency tree had no cold measurement on a fresh target, so this is reported as an absolute cost, not a delta |

Findings during integration, classified by reproduction:

- Cross-thread nested write/read cycles (write `a`, then read `b`,
  racing write `b`, then read `a`) deadlock. This was reproduced
  natively (watchdog timeout) as well as under shuttle with a
  replayable schedule. It is the documented contract
  (`docs/concurrency.md`: cross-thread cycles involving locks you
  hold yourself are outside the guarantee), so it is classified as
  a scenario/model mismatch, not a production bug. The shuttle
  scenario asserts completion only for one consistent lock order.
- Shuttle mode fidelity gaps, all contained in the adapter and
  documented at the call sites: `RwLockWriteGuard::downgrade` is
  emulated as drop-then-reacquire (a writer may intervene at the
  conversion point in shuttle schedules only);
  `JoinHandle::is_finished` always reports true (callers take their
  blocking join path); shuttle's `RwLock` rejects same-task
  recursive read acquisition; a panic caught by `catch_unwind`
  inside a task is reported as a task failure, so panic-path
  behavior (for example the B14 overwrite rollback) remains covered
  by native and Miri suites only. Production code paths in the
  default build are byte-identical in behavior: every `std` mode
  result above comes from the adapter re-exporting std.
- Shuttle executions are serialized inside their test binary with a
  host mutex because concurrent executions in one process interfered
  (process-global shuttle state). Under nextest each test is its own
  process, but the shuttle suite intentionally stays on
  `cargo test --features shuttle --test shuttle_concurrency`.

Deferred, unchanged from the audit cycles: bounded-model Miri and
the targeted leak-checked Miri selection still run as before (the
adapter compiles under Miri as a pure std re-export in the default
build; a targeted 2-test subset was re-run for this snapshot
(`prove_waits_detects_accepted_owner_through_dependency` and
`tracker_exhaustion_fails_closed`, both PASS)). Panic-path
and opposite-order nesting coverage stays native-only by contract.
No production bug was found by the new tooling; no production code
changed beyond the adapter conversion, the downgrade and
`is_finished` helper call sites, one `ON_WORKER.with` form that is
valid in both modes, and one clippy allow on the worker phase enum.
