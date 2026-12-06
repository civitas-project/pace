# PACE Safety, Unsafe Inventory, and Ownership Map

Crate enforces `#![deny(unsafe_code)]` and `#![deny(unsafe_op_in_unsafe_fn)]` in `src/lib.rs`.
Only audited kernel and thin bridge submodules explicitly allow `unsafe_code`.

## Complete Unsafe Inventory

| Module | Unsafe Item / Block | Invariants | Justification |
|---|---|---|---|
| `src/backend.rs` | `FallibleBackend::alloc_raw` (`alloc::alloc`) | I-10, I-R31 | Validated nonzero `CheckedLayout` converted to `Layout`; zero-size objects bypass allocator; ledger reservation converted to `Charge` only on non-null pointer. |
| `src/backend.rs` | `FallibleBackend::dealloc_raw` (`alloc::dealloc`) | I-10, I-12, I-R31 | Matches exact `(ptr, layout)` originally produced by `alloc_raw`; invoked at most once from `Allocation::drop` or `deallocate_raw`; charge released strictly after deallocation. |
| `src/backend.rs` | `Owned<T>`, `RawOwned<T>`, `SharedOwned<'a, T>` (`Send`/`Sync`/`Drop`/`get`) | I-07, I-R30, I-R32, I-R34 | Unique ownership of initialized `T` (`Box`-like bounds `T: Send`/`T: Sync`); `SharedOwned` uses `fetch_sub(Release)` + `fence(Acquire)` before `drop_in_place` and backing release. |
| `src/backend.rs` | `RawAllocation` (`Send`/`Sync`), `RawJob<Ctx>` (`Send`) | I-06, I-R32 | `RawAllocation` owns an exclusive global-allocator block; `RawJob<Ctx>` wraps `F: FnOnce(&Ctx) + Send + 'static` and releases backing before invoking `F`. |
| `src/backend.rs` | `slot_ptr_for_extent`, `slot_init`, `slot_read`, `slot_write`, `slot_drop_in_place`, `slot_move` | I-02, I-04, I-05, I-10, I-R34 | Bounds- and alignment-checked pointer provenance inside page backing (`slot_ptr_for_extent`) or aligned `dangling_aligned_ptr::<T>()` for ZSTs; `slot_move` checks disjoint non-overlapping extents and `T: Unpin`. |
| `src/backend.rs` | `raw_read_bytes`, `raw_write_bytes_disjoint`, `raw_fill_bytes`, `raw_shift_within` | I-10, I-28 | Checked `[offset, offset + len) <= buf_cap` within initialized `StreamSegment` backing; concurrent overwrites rely on `CoordEngine` `ByteRangeWrite` disjointness proof. |
| `src/object.rs` (`typed_bridge`) | `drop_erased`, `move_erased`, `invoke_drop_catch_unwind`, `Deref`/`DerefMut`/`Pin` on `ReadLease`/`WriteLease` | I-02, I-04, I-05, I-R32, I-R34 | Leases hold `active_readers >= 1` or `active_writer` and increment page `active_leases` before forming `&T`/`Pin<&mut T>`; `DerefMut` requires `T: Unpin`; destructor panic caught at unwind boundary and quarantined. |
| `src/shared.rs` (`shared_bridge`) | `Send`/`Sync` for `SharedPace`, `Deref`/`Pin` for leases | I-06, I-07, I-R32, O03.05, O06.02 | Shared objects satisfy `T: Send + Sync + 'static`. Internal batches have one claim owner per descriptor and no borrowed stack storage. Both occupied extents stay reserved through move publication; `Destroying` protects the payload through destructor finalization. Lease guards remain thread-bound. |
| `src/stream.rs` (`stream_bridge`) | `read_segment_bytes`, `write_segment_bytes_disjoint`, `fill_segment_bytes`, `shift_segment_bytes` | I-10, I-28, O05.01 | Thin audited wrapper invoking `backend::raw_*` under `StreamEngine` bounds + `CoordEngine` byte-range/structural locks. |
| `src/slab.rs` | None (`#![deny(unsafe_code)]`) | I-01, I-12 | Pure safe Rust over `RawOwned<Chunk<T>>`. |
| `src/coordination.rs`, `dependency.rs`, `memory.rs`, `worker.rs`, `admission.rs`, `reentrancy.rs`, `resource.rs`, `page.rs` | None (`#![deny(unsafe_code)]`) | All safe | Safe wrappers around `backend` primitives and std sync primitives. |

## Strict Lock & Effect Order (`I-13`)

1. `SharedPace` takes the directory before the coordination registry. Local grants take the registry shared, then target locks in canonical order, then request state. Acceptance sets status and holder count under the same request mutex after acquiring physical permissions. Registry writes exclude local grants. Waiters drop the directory, take the wait mutex while holding the registry guard, release that guard, then sleep. They release the wait mutex before reacquiring either lock. Publishers may take a wait-lane mutex while holding the registry guard (including abandoned-request cleanup); wait-lane mutexes are leaf locks, and a waiter releases its lane mutex through the condvar wait before reacquiring the registry or directory.
2. `WorkerPool::queue` serializes worker publication, job claims and shutdown. Release it before joining, running or dropping `RawJob`, or acquiring `coord`/`directory`. `phase_changed` waits with `queue` released.
3. `CreditBank` & `Ledger`: Individual `CreditBank::shards[i]` mutex -> `Ledger::state` mutex (never hold two shard mutexes simultaneously; stealing uses temporary RAII `CreditToken<'a>`).
4. `PageAllocator` & `PageState`: `PageState` mutex -> `Ledger::state` mutex.
5. No user destructor (`Drop::drop`) or user callback is ever executed while holding any PACE lock.

Batch reservation and ordinary job claim share the worker queue mutex. The batch path acquires `batch` before `directory`, `coord`, or worker queue access; workers release the queue mutex before touching the batch. Batch waits release `batch`, and payload execution holds none of these locks. Move finalization releases physical permission before notifying waiters. The scheduling FIFO releases its mutex before arbitration claims are taken. A claim release drops the leader guard before enqueueing subscribed retry work. Provisional rollback borrows the existing registry reference and does not reacquire a registry guard.

Fast object acquisition and slow-queue tag installation use the same atomic word. Registration installs tags before releasing `coord`; a fast acquisition preceding the tag is visible to slow grant authorization. Worker scan handover returns its cursor under the worker queue mutex after releasing `directory` and `coord`. A scan request arriving while the cursor is checked out stays pending for a fresh pass.

## Work Accounting (`WorkBudget`, Task C)

`WorkBudget` (`MAX_WORK_STEPS = 96` for caller-driven tenures; scanner chunks
use their explicit chunk budget) is the single accounting pool for one
metadata tenure. Classes: **S** strict per-tenure charge, **A** amortized
setup credit carried across chunks (`ScanProof`, bound to one request id),
**O** separate indivisible operation outside scanner tenures, **P** protected
stabilization with its own finite bound.

| Traversal / read | Charge site | Class | Units |
|---|---|---|---|
| Caller discovery (`poll_grant`, `grant_registered`, `try_local_grant`) | wrapper `try_consume(1)` | S | 1 per tenure |
| Already-`Granted` physical recheck | `local_grant` early branch | S | `effect_count` |
| Claim loop, subsequent bindings | `local_grant` claim loop | S (A under scanner prepay) | 1 per binding |
| Physical authorization `available(id)` | `local_grant` | S (A under scanner prepay) | `effect_count` |
| Saturation + saved-prefix version reads | `local_grant` pre-walk charges | S (A under scanner prepay) | `effect_count` each |
| Incoming dependency edge lookup | `dependency_blocker` | S | 1 when `incoming_head` present |
| Predecessor queue walk | `grant_with_publication_check` | S | 1 per queue node examined; `PredecessorScan` resumes |
| Combining successor scan | `combine_under_claims` | S | 1/node + `effect_count-1` coverage + `effect_count` physical + `effect_count` saturation + `effect_count` prefix, then predecessor walk per successor |
| Leader-owner precheck | `try_grant_budgeted` | S | `effect_count` |
| Scanner discovery + setup | `scan_worker_chunk` | A | discovery 1 (credit miss); setup `4n-1` total: first claim plus three per-effect reads (physical, saturation, prefix) |
| Stabilization retry | `grant_with_stabilization` | P | fresh budget `effect_count * queue_nodes + 1`, only after exhaustion with saturation or ≥3 invalidations |
| Target hash-bucket chain (`find_target`) | registration / release / destroy / close lookups | O | chain walk of the lookup itself; scanner tenures use `binding.target_slot` directly and never walk buckets |
| Object queue reconciliation (`pending_object_writers`, `has_live_for_target`) | cancel/commit/release/destroy closures | O | one pass over the affected target queue; the operation's own traversal, not a scanner tenure |

Test-only scan paths mirror the same charges (`scan_worker_chunk` fallback
discovery/setup; legacy `scan_pending_with_versions` prepays `effect_count`).
Minimum-budget progress and maximum-footprint credit are pinned by
`worker_resumes_group_larger_than_chunk_budget` (16 effects, budget-1 chunks)
and `scanner_setup_credit_not_reused_by_unrelated_candidate` (fresh control:
4 chunks; foreign credit ignored). Authorization-before-effect-reads is
pinned by `authorization_cannot_read_effects_on_claim_budget_alone`;
saturation finiteness by `saturated_predecessor_walk_does_not_publish_on_tiny_budget`
and `repeated_prefix_invalidation_uses_protected_stabilization`. Dirty
continuation at budget exhaustion is preserved by the scanner loop returning
`queued` whenever the handover FIFO or saved cursor remains.

## Linearization & Retention Guarantees (`I-07`, `I-R30`, `I-R33`, `RUST-04`)

- Fast-path lease acquisition (`SharedPace`) linearizes at the `SeqCst` CAS on `ObjectSlot::fast_word`; release linearizes at the `SeqCst` sub/CAS on `fast_word`, checking `SLOW_QUEUE_BIT | PENDING_WRITERS_MASK` to prevent lost wakeups.
- `AdmissionGate` uses `SeqCst` store-before-load (`slot` active then `state_epoch`) paired with closer `state_epoch = Closing` before scanning slots (`I-14`).
- Workers check for idle under the same mutex used to publish work and `unpark`. The std park token survives a wake between idle check and park. Workers drop their temporary strong root reference before park; last-owner destruction wakes and joins peers, and the current worker exits without touching root storage again. An external shutdown publishes `Stopped` only after joining all workers. The self-drop path cannot join its own thread and has no surviving root caller to observe `Stopped`.
- Public close polling never joins directly. One std join helper per closing pool holds a temporary root reference through worker joins, including TLS teardown. Its OS/std runtime costs are outside `L`. A nonblocking close-progress token prevents recursive destruction without holding a mutex across user code.
- `mem::forget(ExtentOwner | ReadLease | WriteLease | SharedReadLease | SharedWriteLease)` preserves reference counts/active flags fail-closed so incomplete `try_close` / `Drop` keeps leased pages charged and allocated rather than causing use-after-free (`I-R30`, `I-R33`).
