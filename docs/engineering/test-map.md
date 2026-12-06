# PACE Test, Regression, and Invariant Verification Map

Corrective qualification is complete for B01–B23 (see `docs/engineering/corrective-ledger.md`); the mappings below identify the tests that evidence each invariant on the final fingerprint in `docs/engineering/checkpoint.md`.

## Mandatory C Audit Regressions (`RUST-R01`–`R03`)

| ID | Description | Rust Verification Test(s) |
|---|---|---|
| RUST-R01 | Stale generational extent ID rejected cleanly without freeing reused range | `page::tests::stale_extent_id_rejects_reused_range_keeps_4080_free`, `page::tests::stale_extent_cannot_release_reused_range` |
| RUST-R02 | Exact metadata & payload layout charging at limit-1 / exact / limit+1 boundaries | `regression::r02_*`, `page::tests::r02_page_allocator_obeys_exact_layout_limit`, `resource::tests::hard_limit_exact_and_one_byte_short` |
| RUST-R03 | Fault injection at every allocation rolls back all new metadata/backing preserving preexisting capacity | `regression::r03_*`, `page::tests::page_new_fault_injection_rolls_back_every_acquisition`, `page::tests::split_failure_at_each_allocation_restores_charge_and_indexes`, `slab::tests::slot_table_promotion_fault_injection_rolls_back_cleanly`, `coordination::tests::registration_fault_injection_rolls_back_cleanly`, `coordination::tests::stream_target_registration_failures_preserve_existing_predecessor`, `object::tests::relocate_fault_injection_rolls_back_and_preserves_object` (probe-counted sweeps incl. dedicated oversize), `stream::tests::stream_oracle_matches_vec_across_append_overwrite_insert_remove_resize_and_faults`, `stream::tests::create_stream_faults_preserve_existing_and_retry_at_leaf_boundaries`, `stream::tests::stream_append_resize_insert_faults_preserve_oracle`, `shared::cancellation_tests::parallel_move_prepare_failures_preserve_locations_and_charges` (with retry) |

## C Test Intent & Suite Correspondence

1. `test_checked.c` -> `layout::tests::*` (checked arithmetic, alignment padding, range bounds, extent overlap)
2. `test_ledger.c` -> `resource::tests::*` (`Reservation`/`Charge`/`CreditBank` conservation `U+C+R+A=L`, concurrent steal/drain)
3. `test_fault.c` -> `regression::r03_*` + per-module deterministic fault schedules (`FailAfter`)
4. `test_backing.c` & `test_backing_integration.c` -> `regression::backing_*`, `page::tests::*`
5. `test_instance.c` -> `identity::tests::*` (monotonic non-unset IDs, shared issuer namespace, exhaustion retirement)
6. `test_context.c` & `test_context_prod.c` -> `local_objects.rs`, `shared_coordination.rs`, `recovery_shutdown.rs`
7. `test_txn.c` -> `resource::tests::prepare_*`, `request::tests::*`, `streams_transactions.rs`
8. `test_interval.c` -> `page::tests::*` (AVL best fit, dual index agreement, coalescing, `ExtentOwner` RAII, interval oracle)

## Invariant Ledger Mapping (`I-01`–`I-29`, `I-R30`–`I-R34`)

- `I-01..I-05`: `local_objects.rs`, `relocation.rs`, compile-fail pin/aliasing/thread guards, `identity::tests`
- `I-06..I-07`: `shared_coordination.rs`, `coordination.rs`, `page::tests::extent_owner_*`, `admission::tests`
- `I-08`: `page::tests::release_allocates_nothing`, `page::tests::release_and_drop_succeed_when_budget_is_exhausted`, `resource_admission.rs::exhausted_budget_cleanup_and_concurrent_admission_close_handshake`
- `I-09`, `I-15`: `dependency::tests`, `dependency_graph.rs`
- `I-10..I-11`: `page::tests::deterministic_interval_oracle_matches_page_allocator`, `local_objects.rs`, `shared_coordination.rs`, Miri across all suites
- `I-12`: `resource::tests::concurrent_credit_refill_steal_spend_and_drain_preserve_conservation`, `resource_admission.rs`
- `I-13..I-22`: `coordination::tests::deterministic_interleaving_schedule_preserves_exclusion_and_conserves_budget`, `shared_coordination.rs`, `coordination.rs`, `recovery_shutdown.rs`
- `I-23`: `page::tests::i23_one_canonical_record_per_extent_both_indexes_agree`
- `I-24..I-25`: `coordination::tests::leadership_*`, `coordination.rs`, `streams_transactions.rs::compile_fail_*`
- `I-26..I-27`: `dependency_graph.rs::panicking_dependent_*`, `recovery_shutdown.rs`, `resource_admission.rs`
- `I-28`: `stream::tests`, `streams_transactions.rs::shared_stream_oracle_and_disjoint_concurrent_overwrites`
- `I-29`: `coordination::tests`, `dependency::tests`, `streams_transactions.rs`
- `I-R30..I-R34`: `page::tests::extent_owner_*` (Drop/unwind/`mem::forget`/wrong-page), `local_objects.rs`, `shared_coordination.rs`, `streams_transactions.rs`, `recovery_shutdown.rs` (plus Miri `-Zmiri-ignore-leaks` verification on intentional retain tests)

## Concurrency qualification gaps

| Boundary | Threaded or injected coverage | Bounded model |
|---|---|---|
| Admission and permanent/reversible close | `admission::tests`, `m4c_resource_admission` | `bounded_seqcst_admission_close_model`: 210 one-entrant schedules plus two-entrant same/distinct-slot scenarios (560 each) and two-contender reversible/epoch-exhaustion scenario (90). |
| Worker lifecycle and ordinary job queue | `worker::tests`: startup rollback, join authority, last-owner shutdown, cancellation and panic | `bounded_worker_lifecycle_model`: two workers, two shutdown callers, startup success/failure, one job, final-owner exception. |
| Object permissions and pending writers | `m4a_shared`, `deep_audit_b22`: fast/slow conflict and partial grant rollback | `bounded_object_permission_model`: fast-reader barrier, queued-writer publication/accept/cancel, and multi-effect provisional rollback scenarios. |
| Scan invalidation and handover | `coordination::tests`: saturation, paused claim, release-before-subscribe, events during cursor ownership, `scanner_rejects_transitive_dependency_added_midwalk`, and `grant_certificate_rejects_stale_revision_dependency_and_fence`; `shared::cancellation_tests::scanner_reevaluates_after_upstream_dependency_changes_between_tenures` | 54 writer handover schedules, `bounded_scan_accept_cancel_close_schedules` (24 orders), and `bounded_multiworker_scanner_model` (two scanners, external arbitration holder, three targets). Explicit `GrantCertificate` validated at publication. |
| Credit transfer and final drain | `resource::tests`, `m4c_resource_admission`, `deep_audit_b22` | `bounded_credit_refill_steal_release_and_drain_schedules` (six whole-call interleavings) plus `bounded_credit_in_transit_close_model` (split checkout/deposit transitions, tokens inside `C`, quiescent final drain) and native `in_transit_credit_token_pauses_close_until_deposit`. |
| Parallel moves and destruction | `parallel_move_*` (incl. `parallel_move_panic_on_one_plan_quarantines_only_that_object`), `parallel_destroy_startup_failure_leaves_group_unmarked`, `m8_parallel`, `deep_audit_b22` B22 retry matrix + close-interrupted group destroy | Extended `bounded_batch_reservation_close_model`: two submitters, one ordinary job, two workers, one close actor, injected uncertain payload (DAG-memoized schedule counts). |
| Reentrancy, callbacks, and shutdown nesting (B02/B08/B13) | `m7_recovery_shutdown`: tracker-overflow across single/batch/tx/stream blocking entry points, cross-object multi-effect cycles, batch-held nesting pin, `with_write`/destructor callback cycles, nested `close_poll`, spawned retained lease, dual concurrent `close_poll`; `m5_specialized::closing_late_cancellation_and_retained_lease_classification`; worker-callback nested `compact_parallel`/`group_destroy_parallel` rejection in `m8_parallel` | Same-thread self-block scope per blueprint §3/I-13; cross-thread user cycles explicitly outside guarantee. |
| Failure-outcome recording (B10) | `m5_specialized`: queued-delta overflow (required vs order-only), panicking accepted read/write, `failed_stream_structural_ops_record_failure_and_do_not_wedge_stream`; `shared::cancellation_tests::stream_finish_records_failure_outcome_to_required_successor`; `coordination::tests::failed_holder_outcome_survives_later_successful_release` | Holder aggregation first-failure-wins; stream finish Err cascade vs Ok grantable pinned by the unit successor test. |
