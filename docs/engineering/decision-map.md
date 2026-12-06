# PACE Architecture Decision Traceability (`O01.01`–`O06.05`)

Blueprint §18 decisions for Rust v0.5.0. See [optimization map](optimization-map.md) for the recovered `OPT01`–`OPT12` definitions and related blueprint decisions.

| ID | Decision | Disposition | Primary Location & Verified Evidence |
|---|---|---|---|
| O01.01 | Executor-delegated Admission | IMPLEMENTED | `src/shared.rs` (`try_fast_single`), `tests/coordination.rs` |
| O01.02 | Dependency-prioritized Delegation | IMPLEMENTED | `src/coordination.rs` (`scan_pending_with_versions`, `dep_priority`) |
| O01.03 | Conflict-based Priority | IMPLEMENTED | `src/coordination.rs` (`Effect::conflicts`, `try_grant`) |
| O01.04 | Hybrid Atomic Validation | IMPLEMENTED | `src/object.rs` (`fast_word` CAS), `src/shared.rs`, `tests/coordination.rs` |
| O01.05 | Conflict-aware Waiting Tag | IMPLEMENTED | `src/object.rs` (`SLOW_QUEUE_BIT`, `PENDING_WRITERS_MASK`) |
| O01.06 | Persistent Write Waiting Tag | IMPLEMENTED | `src/coordination.rs`, `src/object.rs`, `tests/shared_coordination.rs::pending_writer_barrier_blocks_late_readers` |
| O01.07 | Context-aware Dependency Tagging | IMPLEMENTED | `src/coordination.rs` (`DepSpec` + `TargetQueue` conflict separation) |
| O01.08 | Hybrid Registration + Resource-local Sequencing | IMPLEMENTED | `src/coordination.rs` (`register` sorted canonical effects), `tests/shared_coordination.rs` |
| O01.09 | Cycle-aware Selective Serialization | IMPLEMENTED | `src/coordination.rs` (`add_dependency` strict hard-cycle `Error::CycleDetected`), `tests/coordination.rs` |
| O01.10 | Dependency Scanner | IMPLEMENTED | `src/coordination.rs` (`scan_worker_chunk`, target FIFO) |
| O01.11 | Asynchronous Post-registration Scanner | IMPLEMENTED | `src/worker.rs` (`WorkerRole::Scanner` + `cooperative_scan_step`) |
| O01.12 | Conditional Scan | IMPLEMENTED | `CoordEngine::try_grant` uses the registration proof after dependency and object permission checks. The [grant benchmark](evidence-index.md) isolates predecessor bypass. |
| O01.13 | Local Versioning + Event-driven Invalidation | IMPLEMENTED | Target versions and a structural revision protect saved predecessor prefixes, now captured in the explicit `GrantCertificate` validated at publication. Workers and public helpers use target-only discovery. Terminal and lifecycle transitions publish targeted predecessor/blocker/permission lanes (no production broadcast remains). Transitive dependency mutations are rechecked at scanner entry, grant, and publication (`scanner_rejects_transitive_dependency_added_midwalk`). Same-object fanout-scale cancellation integration covered by `same_object_writer_fanout_cancellation_clears_barrier` (B15/B23). |
| O01.14 | Adaptive Double Commit | IMPLEMENTED | Direct queue versions guard dirty-bit clearing; physical permission and transitive dependency state are rechecked before publication under canonical claims via `GrantCertificate` plus the `publish_grant` physical recheck. Same-object fanout integration covered by `same_object_writer_fanout_cancellation_clears_barrier` (B15/B23). |
| O01.15 | Tagged Scanner Ownership & Isolation | IMPLEMENTED | Scoped scheduling claims own per-target cursors, independently of ordered arbitration claims. Events during a claim requeue it on release. Bounded two-scanner qualification model `bounded_multiworker_scanner_model` covers claim/dirty/subscription/generation interleavings, and the native schedule `two_scanner_workers_grant_deferred_requests_across_and_within_targets` (`tests/coordination.rs`) shows two persistent scanner workers granting sixteen disjoint targets plus a same-object queue in order (second writer stays Pending while the first is merely Granted). |
| O01.16 | Hybrid Isolation | IMPLEMENTED | `src/shared.rs` (`directory.read()` parallel fast paths + cross-boundary `CoordEngine` slow path) |
| O01.17 | Adaptive Isolation-aware Work Stealing | IMPLEMENTED | `src/worker.rs` (`pop_job_for` locality-first hint + peer stealing), `tests/coordination.rs` |
| O01.18 | Physical Core-aware Cooperative Work Stealing | IMPLEMENTED | `src/worker.rs` (`available_parallelism` bounded, 50:50 Executor/Scanner idle borrowing) |
| O01.19 | Hybrid Execution | IMPLEMENTED | `src/object.rs` (local caller) vs `src/shared.rs::submit_job` (`Send + 'static`), `src/backend.rs::RawJob` |
| O01.20 | Dependency-prioritized WS + RAII Recovery | REPLACED | Replaced by generation-safe RAII (`ExtentOwner`, leases, `ReentryToken`) without forced revoke |
| O01.21 | Hybrid Queue | IMPLEMENTED | `src/coordination.rs` (`SlotTable<RequestRecord>` + intrusive `QueueNode` lists) |
| O01.22 | Adaptive Resource-local Leadership | IMPLEMENTED | Blocking callers subscribe to physical, queue, and dependency blockers. Scanners subscribe to occupied claims without waiting on them. Combining overflow enters the target FIFO. Terminal and lifecycle producers are targeted (no production broadcast remains). Matched comparisons are recorded in the optimization map with mixed results (local path not faster in disjoint/contended fixtures); bounded multi-worker model `bounded_multiworker_scanner_model` covers leadership interleavings. Fanout-scale same-object cancellation integration covered by `same_object_writer_fanout_cancellation_clears_barrier` (B15/B23). |
| O02.01 | Transactional First Win | IMPLEMENTED | `src/coordination.rs` (`try_grant` all-or-none), `src/object.rs`/`shared.rs` (`borrow_many`) |
| O02.02 | Priority-aware Cooperative Helping | IMPLEMENTED | `src/coordination.rs::help_pending`, `src/shared.rs::help_pending` |
| O02.03 | Dependency-aware Deterministic Arbitration | IMPLEMENTED | `src/coordination.rs` (canonical target order + `unresolved_deps` resolution) |
| O02.04 | Dependency-aware Hybrid Nested Reservation | IMPLEMENTED | `src/reentrancy.rs` + `src/shared.rs` (`submit_*` / immediate self-conflict reject) |
| O02.05 | Blocker-targeted Event-driven Retry | IMPLEMENTED | `src/coordination.rs` (`SubNode` subscriber wakeup on predecessor release) |
| O02.06 | Conflict-aware Direct Handover | IMPLEMENTED | `src/coordination.rs::detach_effects_and_notify` (head handover candidates) |
| O02.07 | Semantic Memory Ordering | CONDITIONAL_DISABLED | Baseline uses `SeqCst` correctness guarantees (`O02.07` weaker-order relaxation omitted cleanly; zero measured bottleneck) |
| O02.08 | Batch-first Cache Optimization | CONDITIONAL_DISABLED | Batch metadata coalescing active (`release_batch`); optional cache-line padding omitted as unmeasured |
| O03.01 | Indexed Best Fit | IMPLEMENTED | `src/page.rs` (AVL size index + lowest-offset best fit + alignment scan) |
| O03.02 | Dual-index Free-space Registry | IMPLEMENTED | `src/page.rs` (`SlotTable<Canonical>` + offset tree + size tree, `I-23`) |
| O03.03 | Adaptive Page-local Combining | IMPLEMENTED | `src/memory.rs::release_batch`, `src/shared.rs::compact_parallel` |
| O03.04 | Adaptive Best Fit | CONDITIONAL_DISABLED | Standard lowest-feasible best-fit active (`src/page.rs`); extra locality/contention scoring heuristic omitted |
| O03.05 | Dependency-aware Parallel Compaction | IMPLEMENTED | `SharedPace::compact_parallel` stages disjoint occupied extents and transfers them on persistent workers. Qualification tracked under B12. |
| O03.06 | Adaptive Locality-aware Reclamation | IMPLEMENTED | `src/memory.rs` (`warm_limit`, pressure trim), `tests/resource_admission.rs` |
| O04.01 | Hybrid Credit Accounting | IMPLEMENTED | `src/resource.rs` (`Ledger` `U+C+R+A=L` + `CreditBank`), `tests/resource_admission.rs` |
| O04.02 | Hybrid Lifecycle Accounting | IMPLEMENTED | `src/admission.rs::AdmissionGate` (`SeqCst` checked epoch + slot array), `tests/resource_admission.rs` |
| O04.03 | Distributed Adaptive Metadata Pooling | IMPLEMENTED | `src/slab.rs` (`SlotTable`), `src/memory.rs` (`MemoryPool`) |
| O04.04 | Demand-driven Credit Stealing | IMPLEMENTED | `src/resource.rs::CreditBank::reserve_via_credits`, unit & integration M4c tests |
| O05.01 | Effect-based Stream Synchronization | IMPLEMENTED | `src/stream.rs` + `src/shared.rs::stream_overwrite` (`ByteRangeWrite` parallel disjoint writes), `tests/streams_transactions.rs` |
| O05.02 | Effect-based Graph Coordination -> Adaptive Node Graph | REPLACED | `src/dependency.rs::GraphEngine` sparse node/canonical edge model (per §10) |
| O05.03 | Adaptive Batch Isolation | IMPLEMENTED | `src/shared.rs::batch_isolated_deltas_i64`, `tests/streams_transactions.rs` |
| O05.04 | Unified Effect Transaction | IMPLEMENTED | `src/shared.rs::tx_delta_and_stream_overwrite`, `tests/streams_transactions.rs` |
| O06.01 | Effect-aware Reentrancy | IMPLEMENTED | `src/reentrancy.rs`, `tests/recovery_shutdown.rs` |
| O06.02 | Adaptive Dependency-aware Destruction | IMPLEMENTED | `SharedPace::group_destroy_parallel` claims under the batch mutex using canonical in-degree. Successful finalization unlocks successors independently of unrelated running nodes. |
| O06.03 | Phase-aware Failure Recovery | IMPLEMENTED | `src/object.rs`/`src/shared.rs` quarantine & `RootDiagnostics`, `tests/recovery_shutdown.rs` |
| O06.04 | Effect-aware Quiescent Shutdown | IMPLEMENTED | `src/object.rs`/`src/shared.rs::close_internal` (`AdmissionGate` + workers + topo destroy + reclaim) |
| O06.05 | Adaptive Effect-aware Isolation | IMPLEMENTED | `src/object.rs`/`src/shared.rs` (`quarantined_objects`/`pages` isolation + explicit checked deltas), `tests/streams_transactions.rs` + `recovery_shutdown.rs` |
