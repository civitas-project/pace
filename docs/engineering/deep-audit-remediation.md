# PACE Deep Audit — Remediation Ledger

**Audit brief:** `PACE_DEEP_AUDIT.md` (2026-12-08, snapshot
`35fc96892d6fda7b877384cabca5fcf7a939f87e`, branch `main`)
**Scope of this cycle:** Stages A–D of the audit's implementation order
(baseline + dead-code visibility, RED→GREEN correctness for B01/B02/B05,
proven dead/prototype removal and test-only fault instrumentation,
low-risk optimizations, contract documentation). Stages E–G items that
need new measurements or contract decisions are dispositioned below as
DEFERRED with reasons; none are silently skipped.

Dispositions: **FIXED** (code + regression evidence), **BY DESIGN**
(contract clarified to match implementation), **PARTIAL**,
**DEFERRED** (reason recorded; candidate remains open).

## Redundancy / dead code (R)

| ID | Disposition | Evidence / notes |
|---|---|---|
| R01 | FIXED | Crate-wide `#![allow(dead_code)]` and module-level allow removed from `src/lib.rs`. CI clippy now runs `-D warnings -D dead-code` on all targets (Q01). Compiler inventory at removal: 60 dead-code errors, all dispositioned below. |
| R02 | FIXED (deleted) | `src/request.rs` (539 lines) deleted with its module declaration. Inventory before deletion: its tests covered registration order, staged rollback, batch capacity, stale/foreign IDs, and generation exhaustion for a registry no production code calls. Production equivalents exist and still run: `SlotTable` generation-exhaustion tests (`src/slab.rs`), fault-injection rollback tests (`src/regression.rs`), stale-request-ID tests (`tests/streams_transactions.rs`). |
| R03 | FIXED | `acquire_read_shared` / `acquire_write_shared` deleted (duplicated slow acquisition; production uses fast path + provisional permissions). |
| R04 | FIXED | `object_effect_slots`, `RawOwned::take_and_free`, `GraphEngine::node_count` deleted; also `RawAllocation::layout`, `GraphNode::object_slot`, `GraphEdge::from_object` (written, never read). |
| R05 | FIXED | `StreamDescriptor::mapping_version`, its accessor, and all four `wrapping_add` updates deleted. No consumer existed in any target. |
| R06 | FIXED | `active_ranges`, `has_active_streams`, and both always-false guards deleted. Safety argument: stream accesses run under `directory.read()` with coordinator range effects; structural mutation and conversion take `directory.write()`, so no mapping access can be in flight under either guard (see B07 test). |
| R07 | FIXED | Deleted as production code: `resource::Registry`/`Page`/`PageDescriptor`/`RegistryEntry` + `PageRoot::allocate_page`/`descriptor_size`/`bootstrap_size`/`allocate_metadata`, typestate `Transaction`/`TransactionToken` + their tests, `identity::Generation`/`GenerationIssuer` + test, `backend::Owned`/`allocate_owned`. Kept (real infrastructure, unchanged): `Ledger`, `Reservation`, `Charge`, `CreditBank`, `ExtentIdIssuer`, `RawOwned`/`StagedRawOwned`, `SlotTable`. The `PageAllocator`/`ExtentOwner`/`SharedOwned` wrapper is now `#[cfg(test)]` harness for `RawPage` core tests; production page allocation goes through `RawPage` via `memory.rs` (unchanged). |
| R08 | PARTIAL (gated) | `dirty_scan` and `dep_priority` fields and `ScanCursor` reference-scan fields are `#[cfg(test)]`; production writes to them are `#[cfg(test)]`-gated statements. The fields remain available to the test reference scanner; no production code reads them. |
| R09 | FIXED | `EffectTarget::Page` and `EffectTarget::GraphNode` variants deleted (never constructed in any target, including tests) with their `bucket`/`sort_key` arms. `RootGate` kept (real placeholder/effect use). |
| R10 | FIXED | `FailSchedule`, `schedule`/`calls` fields, `set_schedule`, and the per-allocation fault check in `FallibleBackend::alloc` are `#[cfg(test)]`. Production allocation no longer takes the two fault-injection mutexes. Real `alloc::alloc` failure handling unchanged. |

## Correctness / contracts (B)

| ID | Disposition | Evidence / notes |
|---|---|---|
| B01 | FIXED | `CoordEngine::live_request_count()` counts non-terminal requests exactly; `RootDiagnostics::live_requests` uses it. RED before fix: 3 live requests reported as 1. Regression: `b01_live_requests_counts_pending_granted_and_accepted_exactly`. |
| B02 | FIXED (runtime-confirmed) | Reproduced first: watchdogged child deadlocked 30s on the audit schedule (A holds write X; B registers tx(X,S); A's blocking `stream_read(S)` parks behind B while B waits on A's lease). Fix: `CoordEngine::waits_on_held` breadth-first proof over queue predecessors + unresolved dependency predecessors (bounded 256, fail-closed on exhaustion) against the calling thread's tracked leases (`reentrancy::held_entries`), invoked before parking in all five blocking wait loops (single, batch, stream read, stream overwrite, stream structural, tx). Regressions (each watchdogged subprocess): `b02_transitive_…`, `b02b_batch_predecessor_…`, `b02c_two_hop_…`. Compatible nested reads remain on the fast path (B13 test). **Residual limitation:** a dependency edge created *while* the nested caller is parked does not wake it for re-proof; edges existing at any wakeup are checked. Closing that race needs a subscription-wakeup design decision (deferred, low probability: requires a third thread adding the edge mid-park). |
| B03 | BY DESIGN (documented) | Option A of the audit: `close_poll`/`try_close` docs (rustdoc + `docs/recovery.md`) now state the driving caller runs eligible destructors synchronously and may wait on metadata locks, while concurrent callers fail fast with `IncompleteClose`. Pin test: `b03_close_poll_driving_caller_…`. A step-based close state machine (Option B) is an architecture change, deferred. |
| B04 | BY DESIGN (documented) | `try_read`/`try_write`/`poll_request` docs and `docs/concurrency.md` now scope the guarantee to permission-grant waiting and state the metadata-lock caveat (not wait-free). No lock redesign: switching mid-protocol to `try_lock` was explicitly not attempted. |
| B05 | FIXED | `RawPage::lowest_fit_offset` now returns the lowest aligned fitting start via the offset index (was best-fit-by-size). `RawPage::allocate_at_offset` allocates exactly in the probed extent (shared `allocate_in_extent` core), and the compaction branch of `allocate_relocation_target` uses it, so a same-page compact move can no longer be allocated at/above the source offset by an unconstrained best-fit pick. RED unit fixture: `lowest_fit_offset_prefers_lower_hole_over_tighter_upper_hole`; the fragmented-search oracle test now encodes lowest-offset semantics. General allocation remains best-fit. |
| B06 | DEFERRED | Cross-page churn / evacuation objective not redesigned. B05 removes same-page non-progress in the compact branch (exact lower-offset allocation), but destination-page selection is still first-fit. Needs the O07 evacuation metrics harness before a policy change. |
| B07 | FIXED | Conversion docs corrected in both directions: idle live streams are preserved; in-flight stream work serializes on the directory lock. Dead `has_active_streams` guards removed (R06) — behavior unchanged since they were always false. Regression: `b07_idle_streams_survive_mode_conversion_both_ways`. |
| B08 | DEFERRED | Exceptional stabilization fallback (budget recomputation at saturation/invalidation threshold) retained intentionally for liveness. Needs lock-hold/tail-latency instrumentation before any contract change; removing the fallback without a progress proof was explicitly not done. |
| B09 | DEFERRED | No leak reproduced. A per-exit-path registration matrix audit (with poison/close fault injection) remains open candidate work; no code changed. |
| B10 | DEFERRED | Failed-enqueue captured-destructor panic semantics unchanged. Needs a contract decision (`SubmitError<F>` is an API change) before code moves. Allocation backing is still freed exactly once (`RawJob` guard). |
| B11 | DEFERRED | No budget overshoot was or is claimed. The path-selection/reserve interleaving needs a pause-hook race test and a retry-policy decision before changes. |
| B12 | PARTIAL | The backend `calls` counter (unchecked increment) no longer exists in production (R10). Remaining `saturating_sub` sites and local ZST counter increments unchanged: no invariant violation was demonstrated for them. |
| B13 | FIXED | `try_read`/`try_write` rustdoc corrected (compatible nested read succeeds via fast path; conflicting modes conflict). Pin test: `b13_try_read_nested_compatible_succeeds_conflicting_fails`. |
| B14 | DEFERRED | No safe-API reproducer exists (needs a test-only panic point inside tx execution). Candidate retained; no code changed. |

## Optimizations (O)

| ID | Disposition | Notes |
|---|---|---|
| O01 | FIXED | = R10 (fault injection gated out of production allocation). No speedup number claimed. |
| O02 | FIXED | `thread_slot_hint()` now reuses the cached TLS hash (`resource::current_shard`) instead of hashing `ThreadId` per admission. Mapping is identical by construction (same hasher/input); admission modulo unchanged. |
| O03 | FIXED | Exact live-request count exists (B01). An O(1) counter invariant was not added: diagnostics callers are not the measured hot path, and the scan is the correctness baseline. Revisit only with profile evidence. |
| O04–O19 | DEFERRED | Target buckets, ledger escrow, evacuation compaction, stream prefix index/bulk insert/coalescing, worker wake selection, adaptive parallel crossover, cache-line/memory-ordering studies, request footprint, release-event budgeting, page-class/slab/dependency tuning, and coordination sharding all remain evidence-gated per audit §5.4. No benchmark harness run in this cycle justifies keeping any of them; none were attempted blind. B05/O07 overlap is noted under B06. |

## Assurance hygiene (Q)

| ID | Disposition | Notes |
|---|---|---|
| Q01 | FIXED | Blanket `allow(dead_code)` removed (R01); CI clippy step now `-D warnings -D dead-code` on all targets. |
| Q02 | FIXED | Miri job now runs the targeted smoke set on every event (previously manual/scheduled only, skipped on the snapshot push); scheduled/manual runs additionally run the `bounded_` model suite. |
| Q03 | FIXED | `rust-toolchain.toml` pins channel `1.100.1` with explicit `rustfmt`/`clippy` components; CI fmt/clippy job installs them explicitly instead of relying on runner defaults. |
| Q04 | FIXED | `docs/engineering/status.md` reconciled: manifest version `0.1.0-alpha.1` (not `0.1.0`), package name corrected, and `OWNER_RELEASE_CHECKLIST.md` documented as owner-local (excluded from version control, not in the published tree). |
| Q05 | PARTIAL | The full-registry reference scan remains a `cfg(test)` model (its fields are now `cfg(test)`, R08). Production targeted scanning (`targets_only`) is exercised by the integration suites. The masking risk is reduced in visibility, not eliminated; keep targeted-only assertions in new scanner tests. |
| Q06 | FIXED | `src/admission.rs` module comment corrected (checked per-slot counters; no overflow counter exists). |

## Verification (this cycle, auditor-run)

- `cargo clippy --locked --offline --all-targets -- -D warnings -D dead-code` — clean.
- `cargo test --locked --offline` and `--release` — see final report counts.
  Library tests: 253 passed / 11 ignored at baseline → 229 passed / 11 ignored
  after prototype-test removal (`request` module, resource
  Registry/Transaction tests, identity generation-issuer test). New
  integration regressions live in `tests/deep_audit_remediation.rs`
  (B01, B02 ×3 watchdogged, B03 pin, B07, B13).
- `cargo +1.100.1 fmt --all --check`, `cargo clippy … -D warnings -D dead-code`
  (lib and all-targets), doc build with `RUSTDOCFLAGS=-D warnings`, and
  `cargo package --list` are part of the final gate (see session report).
- Miri: not run in this environment (nightly+miri not installed); CI now
  runs the targeted smoke set on every event (Q02). No Miri pass is claimed.
- RED→GREEN was observed for B01 (live_requests 1≠3), B02 (child deadlock,
  30s watchdog kill → Conflict after fix), and B05 (`Some(256)`≠`Some(0)`).

## Non-goals honored

No public API break, no memory-ordering change, no rewrite of lock
protocols, no sharding/escrow/index redesign, no crate publication, and
no commit/push from this audit cycle. Historical M8 evidence remains a
baseline for fingerprint `8881fc0…`, not a claim about this tree.