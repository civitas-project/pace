# PACE handoff checkpoint

**M8 is DONE** (2026-12-06) on the fingerprint below. All B01–B23 corrective
rows are ADDRESSED; all 49 decision-map rows have final dispositions. No
commits were made and nothing was published; continue in this working tree if
further work is requested.

## Resume snapshot

- Branch: `pace-m8-coordination`, no commits. Preserve user changes.
- Source fingerprint (`src`, `tests`, `benches`):
  `8881fc0810bfa0b431ab8cbda5346f5d3ac8cfb6cddbf57050403d020b456832`.
  Verify with `find src tests benches -type f -print0 | sort -z | xargs -0 sha256sum | sha256sum`.
- Package (`target/package/pace-0.1.0.crate`) SHA-256
  `07aeefdeb4043269df52e0f2171ac0be3dcd4ea7a8c135741cf61ac8db3bca96`, 47 entries, no artifacts.
- Toolchains: stable 1.100.1, nightly 1.102.0 for Miri.
- Final gate on this fingerprint (`/tmp/opencode/pace-g2-*.log`): fmt check,
  `cargo check --all-targets`, strict clippy `-D warnings`, rustdoc
  `-D warnings`, bounded models 10 passed, release benches, package +
  independent consumer (`pace_consumer_smoke OK`) — all pass. Debug and
  release: **337 passed, 0 failed, 12 ignored** (the 12 are release
  comparative-timing fixtures, run under `--ignored` for the OPT comparisons).
- Targeted Miri (`-Zmiri-ignore-leaks`, 6 tests: stream-finish recording,
  tracker exhaustion, create-stream faults, append/resize/insert faults,
  grant certificate, coordination fanout) passes (`pace-g2-miri3.log`).
  Excluded by documented selection: quarantine-retaining cases, the
  worker-park lifecycle test, and the 256-writer shared fanout fixture
  (interpreter exceeded 28 minutes; native GREEN + mutation RED and the
  coordination fanout Miri pass cover the mechanism).

## Closure of the remaining B rows (this execution)

- **B15/B23** — `same_object_writer_fanout_cancellation_clears_barrier`
  (`src/shared.rs`): same-object fanout 127/128/129/256, 200-deep chain,
  failing-predecessor fanout; barrier/slow-bit zero, fast read succeeds,
  charges baseline. RED by disabling detach reconcile → GREEN.
- **B02** — audit found stream blocking entry points had no tracker-overflow
  gate; added `reentrancy::overflowed()` fail-closed probe to `stream_read`,
  `stream_overwrite`, `run_stream_structural` (Closing cleanup bypass stays
  authorized). `tracker_overflow_rejects_nested_blocking_and_stream_acquisition`
  + extended unit probes. RED (`stream_read` Ok) → GREEN.
- **B08** — same-thread schedules pinned: cross-object multi-effect and tx
  rejection, `with_write`/destructor callback cycles, nested `close_poll`,
  worker nested `compact_parallel`. Batch-held nesting pinned conservative.
  Cross-thread AB–BA ruled outside guarantee (blueprint §3). RED by disabling
  the `borrow_many` pending-writer pre-check (hang) → GREEN.
- **B10** — `failed_stream_structural_ops_record_failure_and_do_not_wedge_stream`,
  `stream_finish_records_failure_outcome_to_required_successor` unit pin
  (RED by forcing `Ok(())` → GREEN), and outcome-recording fix in
  `apply_delta_i64`/`apply_delta_u64`/`batch_isolated_deltas_i64`.
- **B13** — `closing_late_cancellation_and_retained_lease_classification`,
  spawned retained-lease close blocking, dual concurrent `close_poll`.
  RED by disabling close phase-1 cancel/retire → GREEN.
- **B05** — probe-counted `relocate` sweeps (new-page + dedicated oversize)
  with retry; multi-plan prepare test gains retry-after-fault;
  `parallel_move_panic_on_one_plan_quarantines_only_that_object` (native
  uncertain quarantine). RED by removing `rollback_plans` → GREEN.
- **B17** — `create_stream` sweeps at first/9th/65th/reuse,
  append/resize/insert oracle sweeps, Stream-target registration predecessor
  preservation. RED by leaking staged allocations → GREEN.
- **B22** — retry matrix with drop counters (parallel/serial group, read/write,
  edge-removal denial at Blocked/Quarantined endpoints pinned as intended
  conservative retention), close interrupted mid-parallel-group, close-path
  quarantine chain. RED by removing the `Quarantine` gate in `begin_destroy`
  (replay aborts) → GREEN.
- **Test fix** — `release_wakes_scanner_for_ready_request_beyond_inline_budget`
  idle-observer re-arm race fixed (status checked before waiting); full
  release suite green.

## Decision-map completion

O01.13/O01.14/O01.22 flipped on B15/B23 integration; O01.15 flipped on the
bounded multiworker model plus native two-scanner schedule
(`two_scanner_workers_grant_deferred_requests_across_and_within_targets`).
No INCOMPLETE rows remain; `CONDITIONAL_DISABLED` rows are documented
optional omissions.

## Next executable task

None outstanding for M8. Optional follow-ups if requested: zip the repo
clean snapshot, rerun the excluded shared-fanout Miri fixture with a longer
budget, or address owner package metadata (`OPEN-G1`) before any publish.

## Post-M8 release preparation (2026-12-06)

First-public-release preparation is complete up to the remaining owner
decisions (`OWNER_RELEASE_CHECKLIST.md`, repository root). The owner chose
the package name `pace` (2026-12-06) after a `cargo publish --dry-run`
simulation under that name passed (56 files packaged and verified,
upload aborted as dry run — no reservation); the earlier proposed
`pace-engine` rename was reverted. `publish = false` guard remains with
an allowlist `include`, user README/guides, 10 runnable examples, crate
Rustdoc with missing-docs clean and 3 doctests, CI workflow
(`.github/workflows/ci.yml`, manual/scheduled targeted Miri), and
internal evidence moved unchanged to `docs/engineering/`. Candidate
fingerprint `15ff696d1a6a811bfdab2e887720a78492caa3f79e4db43c559c13401aa68bfa`
differs from the M8 baseline only by imports/docs/formatting plus
behavior-preserving guard-clause flattening (full suites rerun green;
340 passed incl. doctests,
both profiles), extracted-crate doctests/examples/consumer verified.
Package candidate SHA-256
`312a8551e3c01fc15c2168fa03dc3d11c6627186c563774fa3d4d6d5a70b37a3`
(`Apache-2.0`, holder Dzulkifli Anwar; canonical repository Codeberg,
GitHub mirror configured; security-reporting channel still undesignated).
No commit, push, token access, or publication was performed.
