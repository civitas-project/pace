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

## Verification remediation snapshot (2026-12-08, audit of `9a6fe6d`)

Remediation of the verification-infrastructure audit against baseline
`9a6fe6d882e8fb80abad31a909053dbecc44e27d` on `feat/verification-infra`. Changes are uncommitted
pending owner approval. Remote CI run `48045610307` on the baseline
passed docs, fmt-clippy-check, and the targeted Miri job (11m54s) and
failed only at the nextest installer step; that failure is CI01 below.
No statement in this section claims a remote PASS for the remediated
tree: local qualification only, remote CI pending owner push approval.

| ID | Disposition | Evidence (local, this snapshot) | Residual limitation |
|---|---|---|---|
| CI01 | Fixed: single `scripts/install-nextest.sh` (consistent archive name, `curl -f`, checksum verified, installed version asserted) used by both jobs | Script run locally: sha256 OK, `cargo-nextest 0.9.152` installed and listed 352 tests | Remote rerun pending push approval |
| PT01 | Fixed: charged-size-sensitive tests use inline payload classes (ZST, 16 B, 64 B, 256 B, page-size, 2048 B, align-64) in `tests/proptest_model.rs`; Vec retained only as the stream model | Lifecycle, credits, compaction, exactly-once properties pass at 64 and 512 cases; probe-verified charged deltas differ per class | None identified |
| PT02 | Fixed: transaction oracle predicts overflow and range failure exactly, uses non-zero deltas, interleaves valid/invalid ops, checks counter, stream, and ledger after failures | `transaction_is_atomic` passes; E3 mutation (premature counter apply) detected | None identified |
| PT03 | Fixed: internal page-allocator property in `src/page.rs` (disjointness, alignment, bounds, free-byte accounting, generational uniqueness, full coalescing) alongside the existing free-list oracle | `proptest_allocator_model_invariants` passes at 64 and 512 cases | Placement policy itself intentionally not replicated in the model |
| PT04 | Fixed: credit state-machine property with exact preallocate/reclaim transitions and split U-then-C insert funding, destroy refunds to U | `credit_ledger_state_machine` passes; semantics probed before encoding (surplus-U, exhausted-U, partial-U) | Per-shard insert consumption is asserted on totals, not per shard |
| PT05 | Fixed: drop-counted payload property distinguishing pace-owned from caller-returned ownership | `destruction_is_exactly_once` passes (0 drops while owned, 1 after destroy, stale attempts do not re-drop, failed-insert value intact) | None identified |
| PT06 | Fixed: lifecycle selection is modulo the full history; empty-history ops become inserts | `ledger_and_lifecycle_match_model` passes at 64/512 cases | None identified |
| PT07 | Fixed: compaction fixture asserts moved >= 1 for every mask except the empirically verified no-move mask; pinned object preserved; stabilization bounded to 5 passes | `compaction_preserves_values_and_stabilizes` passes; E4 no-op mutation detected | Placement rule is empirical; allocator policy changes will surface as fixture failures |
| PT08 | Fixed: invalid/zero budgets are hard errors in both suites; shrinking bounded (4096); timeout effectiveness and failure persistence demonstrated, then demo artifacts removed | Temporary 500 ms-sleep property with 50 ms timeout failed as timed out; E3 failure persisted a seed file under `tests/` and replayed on rerun | Per-case fork timeout applies to integration properties; the internal page property runs in-process (process bound via nextest slow-timeout) |
| ST01 | Fixed: submitters rendezvous at a barrier, then keep submitting while close runs; outcomes classified (accepted >= pre-barrier 4, runs <= accepted, drops == attempts) | `shuttle_worker_shutdown_jobs_exactly_once` passes at 32 and 512 iterations | None identified |
| ST02 | Fixed: barrier-synchronized accept-vs-cancel race with exactly-one-winner assertion, plus dependency completion via real acceptance | `shuttle_acceptance_vs_cancellation_race`, `shuttle_dependency_completion_via_acceptance` pass | None identified |
| ST03 | Fixed: inline `[u8; 1024]` reservation payloads, mid-flight conservation checker (40 snapshots), relocation asserts moved >= 1 | `shuttle_resource_reservation_*`, `shuttle_concurrent_relocation` pass at 512 | Shuttle scheduler did not schedule the E5 illegal-grant interleaving at 64 iterations; native companion detected it (see Stage E) |
| ST04 | Fixed: close blocked by accepted deferred lease and by active lease until release; close-vs-cancel races with retirement semantics probed natively first | `shuttle_close_with_accepted_work`, `shuttle_close_with_active_lease`, `shuttle_close_races_cancellation` pass | None identified |
| ST05 | Fixed: cancellation fanout, edge-added-while-pending (different-object predecessor), pending-writer barrier ordering, same-thread transitive self-block refusal; nested scenario asserts all four exact outcomes | All pass at 32/512 iterations. Cross-thread opposite-order cycles remain unsupported by contract | True parked-waiter variants of the edge case remain internal unit tests (native) |
| ST06 | Documented: adapter fidelity audit at `src/sync_adapter.rs` header; no production protocol change; packaging isolation via default-off optional feature plus CI graph check | Packaged crate: normal-edges graph is only `pace`; `--all-features` check compiles (test-only configuration) | Feature unification caveat: a downstream build that explicitly enables `pace/shuttle` (or `--all-features`) selects shuttle primitives and must be test-only; this matches the common loom-feature contract |
| ST07 | Fixed: explicit iteration/step budgets via unified runner (`FailAfter`), validated env budgets (invalid/zero is an error), bounded poll loops, 20 min CI step timeout for shuttle | Deep run: 17 scenarios x 512 = 8704 executions in 184 s, no budget exhaustion | None identified |
| ST08 | Fixed: one runner mechanism for Random and PCT (depths 2 and 3), both honor `PACE_SHUTTLE_REPLAY` | PCT failure injected temporarily (counter 999), schedule captured, replay reproduced the identical failure; reverted to green. Random replay demonstrated previously | None identified |
| Stage D | Verified: inventory parity 367 cargo = 352 nextest + 12 ignored + 3 doctests; ignored-only list = 12; watchdog fixtures pass under nextest; JUnit written with failure output storage enabled | nextest ci debug and release both 352 passed | Shuttle suite intentionally stays on cargo test (feature mixing), documented |
| Stage E | Negative verification, each mutation reverted and re-verified green: E1 ledger under-charge (subtract overflow in release path caught), E2 generation bypass in slab `get` (stale read accepted, oracle assertion fired), E3 premature tx counter (atomicity property fired; seed persisted and replayed), E4 compaction no-op (moved>=1 fired), E5 permission gates removed at both layers (native exclusivity counters fired; shuttle scheduler did not schedule the interleaving in 64 iterations), E6 forgotten worker job (shutdown deadlock reported) | RED -> revert -> GREEN recorded per item; no mutation remains in the tree (`grep MUTATION` clean); demo regression file removed | E5 shuttle-side scheduling gap noted under ST03 |
| Stage F | Local qualification on the final tree: fmt, check, clippy (default and shuttle targets), nextest ci debug (352 passed, 13.8 s execution warm), nextest release at 256 cases (352 passed), proptest deep 512 (integration 11.9 s, page 0.9 s), shuttle deep 512 (184 s), targeted Miri subset 2/2, rustdoc -D warnings, doctests, examples, package + consumer + all-features check | All PASS locally | Remote CI pending owner push approval; verdict is LOCAL QUALIFIED, not READY TO MERGE |
| Stage G | Re-measured: warm nextest ci 13.8 s execution vs 16.2 s pre-remediation on fewer tests; cold build of all test binaries 73.9 s (fresh target); proptest deep 512 in 11.9 s; shuttle deep 512 in 184 s for 8704 executions. Verification value per run rose (9 properties, 17 shuttle scenarios with deterministic checkpoints) at roughly 3x the previous deep shuttle cost | Numbers above | Cold-build delta attributed to dependency tree compile; no speedup target was forced |

No confirmed production bug was found during remediation. The one
behavior classified during integration remains contractual: close
retires unaccepted deferred requests (polling afterwards yields
`StaleGeneration`), and opposite-order cross-thread nesting is
outside the guarantee in `docs/concurrency.md`.
