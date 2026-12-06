# PACE — Parallel Allocation & Coordination Engine

**Architecture Blueprint v0.5.0 — Rust clean-slate reimplementation**  
**Date:** 2026-12-03 | **Status:** normative target, not implemented or verified  
**Target:** independent Rust library; hosted Linux first; Rust 2024 edition; Cargo; `std`; no C runtime/FFI dependency beyond the Rust platform runtime. No source, binary, or behavioral compatibility with unapproved legacy APIs is required. Preserve accepted allocator semantics, not legacy implementation shapes.

## 0. Authority, source and mission

The owner authorizes reimplementation from scratch in Rust and completion of the entire supported product, not another prototype. Reference repository: `/home/da578/Documents/Projects/C/pace/` (read only). The design baseline inspected for this blueprint is `pace-source-20261203-191512.zip`, SHA-256 `75f2a7ab759ae3e320350fc5c990436513aad2e6bd9213b852c78dd40d25c773`. The owner's local path was not mounted in the authoring environment; the executor must inspect its actual tree and record differences before implementation. Historical Rust v0.3.0 itself was not supplied here; the C v0.4.0 blueprint preserves its accepted optimization ledger and migration semantics. Do not pretend any historical or C gate passed in Rust.

Precedence: owner-approved decisions → this blueprint → companion Terra execution contract → C v0.4.0 normative semantic reference and test intent → source implementation as evidence (not truth). C-specific rules, Xmake, ABI, POSIX synchronization, C golden standard, C cleanup and C toolchain gates are retired, not ported. Preserve C repository, original documents and history. If actual local source differs, map relevant differences; do not silently adopt C bugs or superseded mechanisms. All code, API docs, error messages and technical records in English.

**MUST** = supported behavior or soundness requirement. **DEFAULT** = conservative choice made for this reimplementation, replace only with an equivalent proven contract. **OPTIONAL** = optimization/API extension that may be disabled or omitted with explicit disposition and no false claim. **OPEN** = genuine unresolved contract, evidence or owner decision. Every applicable blocker must be closed for the corresponding completion claim; optional omissions are not failures of an explicitly bounded supported release. No publication, tagging, pushing, license selection, or destructive change authorized.

| Priority | Goal | Decision rule |
|---|---|---|
| P0 | Data integrity, memory safety, resource control, flexibility | No compromise for speed or convenience |
| P1 | Memory efficiency, concurrency, parallelism, performance | Implement accepted mechanisms; activate optimizations only with evidence |
| P2 | Simplicity, ergonomics, compile/storage cost, agent predictability | Prefer smaller sound implementation and one source of truth |

PACE manages heterogeneous typed values with stable generational handles, pinned and explicitly movable objects, lease-based safe access, bounded allocator-controlled capacity, segmented byte streams, tracked object dependencies and dependency-aware destruction. Disjoint objects on one page can be accessed independently. Local and shared modes use one architecture. PACE is not `GlobalAlloc`, a garbage collector, database, universal transaction engine, arbitrary mutation tracker, or general-purpose asynchronous runtime. No RSS, hard-real-time, lock-free, wait-free, arbitrary user-code rollback, or unconditional shutdown guarantee.

## 1. Architecture and trust boundary

```mermaid
flowchart TD
    API[Safe typed API] --> LIFE[Lifecycle + admission]
    LIFE --> COORD[Unified effects + request / transaction]
    COORD --> OBJ[Object engine]
    COORD --> MEM[Memory engine]
    COORD --> STR[Stream engine]
    COORD --> DEP[Dependency graph]
    OBJ --> K[Small audited storage kernel]
    MEM --> K
    STR --> MEM
    DEP --> RES[Resource accounting + bounded metadata]
    K --> RES
    COORD --> RES
    LIFE --> RES
```

Interaction diagram, not module import DAG. Use one composition root; engines own data, coordination owns permissions/ordering, resource owns spend authority, lifecycle owns admission/closure. Separate pure decision algorithms from synchronization and IO; no duplicate reference product. Reference models are test oracles. No permanent global independent/dependent leaders, global graph rehash/migration, mandatory page-wide payload lock, all-stream payload lock, per-engine scheduler, separate recovery engine or universal undo subsystem. A short reference coordination lock is acceptable at M4a, not the final resource-local mechanism. No speculative custom lock-free reclamation.

### 1.1 Enforce the maximum in safe Rust

| Boundary | Enforce with types | Still requires explicit reasoning/tests |
|---|---|---|
| Identity | Newtypes, private constructors, invariant `Handle<T>` | Instance ID, generation exhaustion, cross-instance and stale validation |
| Ownership | Non-Copy owner tokens, consuming transitions, RAII | Exact accounting, commit ordering, retained capacity, forgotten owner |
| Access | `ReadLease<'a, T>`, `WriteLease<'a, T>`, pin-aware references | Dynamic disjointness, lifetime of backing, aliasing proof |
| Thread compatibility | `Send`/`Sync` bounds and local type confinement | Correct unsafe auto-trait implementation, handoff and progress |
| Recovery | Typestate and prepared commit, `Drop` for known cleanup | Panics, irreversible external effects, quarantine, deadlock |

Default `#![deny(unsafe_code)]` for safe modules; narrowly allow unsafe only in named storage-kernel modules and explicitly audited bridge(s). Crate-wide `#![deny(unsafe_op_in_unsafe_fn)]`. Each unsafe block/impl has a local `SAFETY:` rationale tied to invariant IDs and callers; each unsafe function has a `# Safety` contract. Keep an actual inventory of all unsafe sites and unsafe impls; no blanket `unsafe impl Send/Sync`, blanket lint suppression, `transmute` shortcut, unbounded pointer escape or unreviewed `UnsafeCell`. Do not claim that Rust prevents allocator-internal UB or that Miri proves soundness.

Raw code may implement allocation/deallocation, initialized slot storage, pointer offset, object write/drop/move, lifetime-bound lease construction, and synchronized shared backing access. It must expose small safe private abstractions (or narrow unsafe preconditions) rather than arbitrary pointers. No whole-page `&mut [u8]` or `&mut Page` covering live payload borrows. Use provenance-preserving pointers and field-level metadata access, never reconstruct live pointers from numeric addresses. Keep separate payload and metadata allocations. Every typed reference must be formed only after all type, validity, permission, alignment, initialization, exclusivity and backing-lifetime conditions hold. No references across relocation of their object. Kernel cannot silently drop partially initialized storage or use bytes after move.

### 1.2 Project structure and tooling

```text
pace/
  Cargo.toml
  Cargo.lock
  rust-toolchain.toml
  src/
    lib.rs               # minimal public exports, crate docs
    error.rs
    identity.rs
    engine.rs            # composition root, Local / Shared
    lifecycle.rs
    resource/            # ledger, permits, charged pools
    storage/             # audited kernel, backing, typed slot/lease bridge
    memory/              # extents, pages, placement, relocation
    object/              # type-erased descriptor, handles, guards
    coordination/        # effects, descriptors, grants, events, worker policy
    stream/
    dependency/
  tests/                 # real external API, compile-fail, model/oracle regression
  benches/               # reproducible, bounded; no mandatory large frameworks
  examples/
  docs/                  # blueprint, status, safety map, evidence index
  scripts/               # optional thin wrappers for Cargo, not a second build system
```

Single crate initially; introduce workspace members only for an actual dependency/build boundary, not one crate per module. Rust stable and edition 2024; select and pin the installed/qualified stable version, set `rust-version` to the actually tested minimum (initially same stable is acceptable). Do not assert a future version or MSRV without evidence. Pin Miri nightly separately if available; never make nightly the production toolchain. No third-party runtime dependencies by default; use standard library, exact-layout charged buffers and bounded internal structures. Small justified dev-only deps (e.g. Loom, compile-fail harness) permitted if available/approved and reproducibly locked. Do not install heavy tools automatically or gate local progress on downloads. Cargo.lock tracked for reproducible development. Initial platform hosted Linux; portability is a separate tested claim. Default panic strategy unwind; abort builds cannot promise unwind recovery. `rustfmt`, Clippy, Rustdoc, Cargo test; no Cargo workspace proliferation, duplicate CI layers, or verbose generated doc ledger. Bound build parallelism (start with 2 jobs, adjust to actual memory), reuse target cache, no recurrent `cargo clean`; Miri/Loom output bounded. No default `no_std`, custom allocator API requiring nightly, or global allocator override. Measure release profiles before choosing LTO/codegen-units or stripping.

## 2. Canonical metadata and lifetime

| Entity | One authoritative record | Derived indexes/refs only |
|---|---|---|
| Object | Generational home slot: type, mobility, lifecycle, location, drop ownership | activity, graph node reference |
| Page | Generational descriptor, backing owner, state, block slots | offset/size/occupancy hints |
| Free extent | Canonical slot containing start/length | offset and size indexes reference same slot |
| Allocated extent | Non-Copy owner + generational extent ID, page identity, start/layout | lookup for validation |
| Stream | Length, ordered internal segment handles, mapping version | optional prefix index |
| Graph node/edge | stable generational node, canonical logical edge + multiplicity | paired adjacency references, degree, scratch |
| Request | ID, effects, status, owner generation, result/obligation | queue refs, scan tags, ready refs |
| Transaction | canonical grant state + operation state (may embed in request) | claims, staged data |
| Request dependency | kind, predecessor/successor, resolution state | unresolved count, subscribers |
| Credit | exclusive spend authority, reservation/charge | approximate statistics only |
| Admission | registered slot/epoch + outstanding access/cleanup tokens | observation counters |

Use contiguous segmented slabs and reusable numeric IDs. Private checked generations; exhaustion retires rather than wraps. Namespace IDs and instance IDs distinct. Slot reuse requires all prior-generation consumers, outstanding events, claims, leases and directory references gone. Generation identifies logical object, not lifetime of pointer. Distinguish permanent object state from sparse activity (idle object has no activity entry). Object `Alive -> Destroying -> Vacant/Retired`, page `Active -> Retiring -> Reclaimed`; quarantine orthogonal and charged. Stable home object slot persists across move. Backing retained until no access or new grant possible, including directory readers. Avoid duplicate pin counters unless needed by a proved scheme.

## 3. Effects and transactional ownership

Effect = resource identity + access mode + checked range (if applicable) + structural intent. Read/read compatible; same-object write/move/drop conflicts; ancestor structural operation conflicts with overlapping descendants; unknown footprint is conservative. Effects span engines in one permission protocol. A logical typed object is a whole-object borrow unit; arbitrary field splitting not promised. Byte regions use checked stable mapping and kernel alias proof.

| Operation | Required footprint |
|---|---|
| Object read/write | Shared/exclusive effect, backing and admission token |
| Allocate | Extent, page metadata, home slot, budget, cleanup |
| Move | Object idle/movable, source/destination ranges, indexes, location |
| Reclaim | Page state, directory lifetime, all claims and backing access |
| Stream read/overwrite | Mapping stability + affected byte ranges |
| Stream structural edit | Mapping/length, affected segments/ranges, identity/metadata/credit |
| Edge mutation | Both endpoint lifecycle + canonical edge + adjacency |
| Group destroy | All object eligibility, graph marks, outside incoming check |
| Close/mode change | Admission gate, retained operation/cleanup obligations |

Plan from protected metadata only, no payload refs. Revalidate full effect set, generation, topology, mapping and versions before grant. Resolve physical location after grant. Single descriptor; do not create independent permission/failure authorities.

```text
Discover / Prepare (fallible capacity + semantic validation)
  -> Register (canonical descriptor + all relevant indexes)
  -> Eligible (dependencies, revalidation)
  -> Claim complete effect set -> Grant COMMIT (access reserved)
  -> Accept (unique execution owner)
  -> Execute / Stage
  -> Operation COMMIT (logical outcome published)
  -> Finalize / release -> Notify -> Retire descriptor
```

Grant commit is not operation commit. Provisional claims protect metadata and authorize no payload access. Transactional First Win: eligible grant commits once after complete validation; abort removes all uncommitted claims. All observers use same protocol. Prepared operation commit allocates nothing, calls no user code, has no fallible work, publishes consistently under synchronization; callbacks execute outside locks. For Rust, express unique transitions with owned token structs, not `Copy` state flags. An abandoned prepared/granted token rolls back its known obligations via RAII. `Drop` cannot imply rollback of user mutations or reverse an already committed transaction. Irreversible changes recorded; uncertain execution quarantined. No assertions/panics for invalid public input.

Borrow acquisition linearizes at accepted grant (with exclusion active since grant); release linearizes when guard's permission and backing obligations become unavailable to the caller and successors can acquire. Each operation records its linearization point, protection and cleanup ownership. Nested independent work allowed; conflicting nested request fails or explicit owned deferred request, never waits with a required blocker. A+B expansion may release unaccepted A and replan both, never silently revoke live reference. No blocking while retaining a structural lock needed by waiter. User-held external locks/cycles outside guarantees.

Start `Mutex` + `Condvar` (predicate loop), checked lock order, no callbacks while locked. `SeqCst` for initial standalone atomic states; relax only with explicit happens-before argument, mapped bounded interleaving model and measured gain. Mutex release/acquire covers actual payload handoff through guarded effect transitions, including all-reader releases. Version counters do not permit unsynchronized metadata. Atomics alone do not protect memory lifetime. Handle poison explicitly: no blind `into_inner` to resume potentially corrupt state; recover only if metadata invariants independently validated, otherwise deny/quarantine. Avoid panics while internal locks held. Progress bounded for acquisition/retry, cleanup reserved and not waiting behind its own blockers; no force revoke/timeouts.

## 4. Coordination, scheduling and events

### 4.1 Registration and order

One reusable request registry. Local queues/overlap indexes contain only refs. Thread-local staging is not canonical visibility. Atomic logical registration publishes all effect indexes or none. Later conflicting request cannot bypass earlier logically registered predecessor, including pending writer vs new reader. No mandatory global FIFO or global sequence counter in final design; stable local ordering plus consistent multi-resource arbitration and checked IDs. Prevent contradictory hard conflict order during registration or reject affected request before grant. Mandatory success/value edges differ from conflict-order edges and current dynamic blockers. Read/read compatible unless earlier conflicting writer. Ready dependent work may get priority among eligible compatible requests; never invert mandatory order or starve cleanup. Direct handover prefers oldest eligible conflicting request, with all effects available; no partial grants.

### 4.2 Scanner and work ownership

Asynchronous post-registration scan; bypass only with atomic proof of no older applicable conflict and no unresolved mandatory dependency. Complete version/read set includes transitive dependencies; dirty scan obligation published with graph mutation, result published only after revalidation of versions and owner generation. No missed dirty work at handover. Coalesce events, bounded retries, conservative local stabilization/serial fallback. Scanner claims resource group; disjoint groups parallel, overlapping/cross-boundary scans coordinate. Reject hard cycles; serialize only genuinely reorderable soft cycles preserving all hard edges. Request dependency graph distinct from object lifetime graph.

### 4.3 Adaptive resource-local leadership and workers

Temporary independent (ready arbitration) and dependent (scan) roles per resource/group. Compatible uncontended executor self-admits through same protocol. Under contention, bounded local combining tenure and handover; overlapping leaders share canonical claims. Leadership grants permission, not payload ownership. Helping operates on prepared metadata only and never executes arbitrary user code or untransferable data. Owner generation fences publication after cooperative relinquishment; not proof that paused thread stopped accessing memory. No takeover of paused live owner.

Hybrid execution: caller for local/thread-affine/borrowed operations; workers only for owned `Send + 'static` compatible jobs. Internal worker count bounded by configured capacity/available physical cores where detected, conservative fallback; initial approximate 50:50 scanner/executor allocation with borrowing idle capacity, one-core cooperative time-sharing. No spawn per request. Work stealing locality-first, exactly-once claim of pending job, cooperative safe points only. Implement bounded queues using charged storage. OS/std worker runtime overhead explicitly excluded from allocator-controlled capacity unless measured/owned; no hidden allocator-owned job buffer. Pool not required in local mode. Fallback reference remains correct without adaptive batching; final policy M4b with bounded tests and comparative measurements.

### 4.4 Completion and cancellation

Canonical result and notification obligation published together. Notification is wakeup, never truth. Atomic check-and-subscribe: consume terminal predecessor or register subscriber under same protocol. Resolve each dependency edge once even if duplicate notifications; checked decrement and revalidation; cancel cascade only required-success edges. Target actual blockers and retry on actual release; bounded conflict retries. Cancel pending/unaccepted grant only through unique cleanup owner; accepted work/lease cannot be revoked. Result metadata retained until consumers/events/claims gone. Full queue must not prevent guard release or mandatory event; reserve notification capacity before acceptance. Cleanup obligation idempotent, no replay payload after failed notification. Externally deferred API accepts owned values only, not borrowed stack references or leases.

## 5. Resource engine: hard limit and fallible allocation

For configured limit L, unassigned U, unspent local credits C, unconsumed reservations R, allocated charged capacity A:

```text
U + C + R + A = L; all nonnegative, A + R + C <= L
U -> C -> R -> A -> C/U   (one exclusive owner per unit)
```

Reference direct checked mutex ledger, local confinement may remove atomic overhead. Reserve before allocating; consume only on success; failed allocation releases reservation; actual deallocation before charge returned. Charge physical backing once, not each subextent. Include full requested layouts (padding), page objects, registries, slab/queue/index/event capacity, staging, old+new simultaneous growth, cleanup workspace, retained old directories, owned worker buffers and quarantine. Inline bounded root value owned by caller is a documented outside-L fixed bootstrap (report `size_of` separately); every PACE-controlled heap allocation from first dynamic byte is inside L. Any optional externally provided storage must have explicit separate scope/accounting, never disguise heap metadata as bootstrap. Exclude backend allocator's hidden physical overhead, system RSS, arbitrary user payload allocation, documented OS/std runtime overhead not controlled; disclose exact boundary. No promise about RSS reduction.

**Rust pitfall:** safe `Vec`, `Box`, `Arc`, map growth and formatting can allocate, abort, panic, or overallocate. Safety does not imply hard-budget compliance. Production budget path must not call infallible/untracked heap constructors or rely on `Vec::try_reserve` to guarantee exact physical capacity. Use private fallible exact-layout allocation wrappers around `std::alloc::alloc`/`dealloc` (validated nonzero Layout, null -> `BackendFailure`), with `Reservation` and `Charge` non-Copy tokens; provide typed initialized storage with checked size/alignment and ownership. Handle zero-byte metadata/backing logically without calling alloc with zero layout. Explicitly charge capacity before backend call, commit token only after actual allocation, preserve pairing and full layout. Any use of std collection must have proven precharged upper bound/no growth under operation, or be test-only; no hidden unbounded allocations in release, rollback, notification, graph traversal, or shutdown. Do not use unstable fallible allocation APIs in production. Do not use infallible `Arc::new` for budget-owned backing; use root-borrowed guards and stable slots, or a separately audited fallible charged ownership primitive if needed. `Arc` is permitted in test harness and outside-boundary caller ownership with clear accounting. Retained root backing must not be freed on incomplete close; ownership tokens explicitly retain/leak it fail-closed if root goes away. No allocator-owned strong-reference cycle.

Pre-reserve before acceptance: free slot/index updates, cleanup state, claim/event slots, graph unlink/traversal scratch, staging. Capacity counts even while unused, cannot be stolen from essential cleanup. Prefer bounded stack scratch only where bound justified. Segmented stable metadata pools for identities, free blocks, requests, claims, nodes/edges, activities; direct backend bootstrap never recursively calls public PACE. Growth reserve old+new simultaneous peak, stage-copy-publish or segmented expansion; retire only after all prior readers leave. **Default strong prepare-failure contract:** all newly acquired controlled capacity, including registry/slab growth caused solely by failed transaction, rolled back; preexisting charged retained capacity may remain. If an exceptional operation intentionally retains capacity after failure, it must be explicitly separate from unchanged-on-failure API, documented and tested; do not silently weaken. Zero-budget release and failure rollback allocate nothing.

M4c hybrid credits: local spend authority, global capacity control; refill/reclaim/transfer unspent peer credits atomically against consume/refill/exit; no stealing reserved/allocated/cleanup capacity. Bounded shortage path local → refill → transfer → safe empty-page/pool reclaim → bounded failure. Credit transfer no wait holding blocker. Charge only released after actual deallocation. No stranded cleanup when worker exits. Collect coherent budget snapshot under proper protection; approximate counters clearly separate. Test actual allocation attempts/bytes with deterministic failure injection; no pass based on ledger alone.

## 6. Lifecycle and admission

Local and shared roots share domain algorithms. `Local` is structurally `!Send + !Sync`; `Shared` is only `Send + Sync` if implementation and contents satisfy requirements. Use typed roots/mode marker; no unchecked runtime toggle. Shared insertion requires `T: Send + Sync + 'static` (conservative; no `Send`-only shared object unless distinct proved contract). User callbacks/workers meet compatible bounds. One admission token across operation and cleanup, transfer without zero-accounted gap. Slot register/retire synchronized with close; forgotten guard or abandoned accepted work keeps obligation, never silently decremented.

Reference check-open + register under short gate; close under same gate prevents missed entrant. Distributed fast path M4c with checked epoch/counters, stable slot set and explicit in-flight handshake. A read Active followed by increment is insufficient. `try_into_shared(self)` / `try_into_local(self)` consume exclusive root and return original on failure, require no outstanding guards/scopes/jobs/aliases and quiescent workers; for Local→Shared prove every live descriptor is shared-compatible (e.g. distinct `insert_shareable` stores typed evidence with same bounds; ordinary local insert makes conversion incompatible until removed). Shared→Local preserves identity, addresses, handles and budget, no silent capability widening. Thread-affine values cannot be moved to shared workers. No mode conversion treated as shutdown.

## 7. Memory engine

Heterogeneous aligned native pages, separate movable/pinned placement pools (not mandatory size classes), dedicated contiguous backing for oversized/high-align layout. Use `Layout::from_size_align`, checked arithmetic/range, base aligned to supported max, offsets within actual allocation, no pointer ordering across allocations, no numeric address reconstruction. Logical zero-size type support per §8. Page backing charged once; no whole-page write/realloc while leases may access disjoint extents. Sorted array baseline with charged capacity and generational slots. Always split positive representable residual, immediate coalescing adjacent extents; reserve enough for split and eventual release. No allocation during free. Alignment-aware fit, valid alignment gaps reused. **Allocated extent identity includes generation** independent of offset/size, with non-Copy extent owner. Old capability cannot free reused offset; test stale copy of private ID against current generation even if normal API makes stale owning token impossible.

Dual free-space registry: canonical extent record, offset neighbor index and size ordered index refer same ID; atomic index/extent update; represent tail exactly once. Indexed best fit: lower bound plus alignment validation, score feasible candidates by waste/packing/occupancy/locality/contention; bounded search/retry and valid fallback. Simple bump/tail path when equivalent. No unqualified logarithmic update claim for array indexes. Page-local combining of metadata only, direct uncontended path and bounded compatible batch. Keep correct fallback; measure activated adaptive policy.

Relocation: explicit movable insertion, idle object, full source/dest effects and capacity, reserve destination before move. No arbitrary typed resize. Under stable backing and validated disjoint extents, kernel `ptr::read` + `ptr::write` or equivalent ownership transfer; for non-overlap `copy_nonoverlapping` with explicit initialized ownership proof (not byte serialization); overlapping moves require separate proof or reserved scratch; default reject/replan. No user callback or fallible work between ownership transfer and protected publication. Logical object remains single owner; never drop old copy; no references live while moving. Pinned objects never move, address stable once initialized in registered location. Parallel compaction after shared gate: disjoint full footprints; conflicts replan; cycles reserve staging or safely skip, never overwrite live source. Commit stable home location once, release old extent after, then reclaim empty page. Uncertain move scope includes both source/dest and metadata, charged quarantine.

Reclamation: Active→Retiring atomically closes admission, check no alive/destroying values, claims, leases or directory access that could acquire backing, await/defer retained readers, deallocate only after safe. Same retirement protocol for pool segments. Warm retention bounded by actual credit/pressure, locality-aware reuse; trim safely before shortage error, no guarantee of RSS reduction. NUMA/extra partitions optional measured only.

## 8. Typed object API, leases and Rust-specific lifetime rules

### 8.1 Identity and public API direction

`Handle<T: 'static>` private fields: instance, namespace/home slot and generation, invariant marker (e.g. `PhantomData<fn(T)->T>`); non-owning copyable key only, no reference or ownership. Validate instance, generation, live status, `TypeId`, immutable descriptor/layout before grant. Same layout ≠ same type. Checked process-wide instance issuance on construction, never wrap; slot retirement on generation exhaustion. No public raw ID-to-reference, forged type casts, lifetime transmute, or integer pointer API. Handle auto-traits alone grant nothing: shared access still checks `T: Send + Sync`, root and descriptor. Document non-owning semantics. Use checked enums/`Result`, preserve input ownership on pre-insert failure (`InsertError<T>` returns value). Distinguish capacity exhaustion, backend failure, invalid layout/range, stale/wrong instance/type, overflow/ID exhaustion, conflict/busy, closed, failed dependency, strict cycle, quarantine, incomplete close, incompatible mode. No global last-error.

Illustrative API families (names may be refined; no claim compiled):

```rust
// Public API direction, not a standalone compilable snippet.
impl LocalPace {
    fn new(config: Config) -> Result<Self, Error>;
    fn insert<T: 'static>(&self, value: T) -> Result<Handle<T>, InsertError<T>>;
    fn insert_movable<T: Unpin + 'static>(&self, value: T)
        -> Result<Handle<T>, InsertError<T>>;
    fn insert_shareable<T: Send + Sync + 'static>(&self, value: T)
        -> Result<Handle<T>, InsertError<T>>;
    fn read<T: 'static>(&self, h: Handle<T>) -> Result<ReadLease<'_, T>, Error>;
    fn write<T: 'static>(&self, h: Handle<T>) -> Result<WriteLease<'_, T>, Error>;
    fn destroy<T: 'static>(&self, h: Handle<T>) -> Result<(), Error>;
    fn try_into_shared(self) -> Result<SharedPace, ConvertError<Self>>;
}
// SharedPace analogous methods require Send + Sync + 'static on T.
// Both roots: borrow_many / with_read / with_write, stream API,
// dependency add/remove/group_destroy, compact/reclaim, budget_stats,
// owned deferred request/poll/cancel, try_close/close_poll.
```

Separate local/shareable mobility combinations where needed; avoid four duplicated implementations. Default insert pinned after initial placement. Explicit movable insertion requires `Unpin` and no independently promised stable address; `Unpin` alone does not authorize moving a pinned-default object or one with outstanding references. `!Unpin` can be inserted by value before being pinned; no self-referential in-place initializer without additional soundness proof/API. Pinned mutation exposes `Pin<&mut T>`; for `T: Unpin` safe mutable access may replace the value normally (user mutation not transactional rollback), storage location remains stable. For `!Unpin`, never expose unrestricted `&mut T`, move-out or safe unpin. Read leases expose `&T` or `Pin<&T>` as required, not ownership. Rust `Pin` drop guarantee must hold: destroy in place before reuse; if destructor panics and allocation cannot be safely reused, quarantine. Do not claim pin prevents user logically modifying Unpin value or implies permanent accessibility.

ZST: real Rust ZST type can have alignment, identity, Drop and `!Unpin`. Logical metadata-only storage using aligned valid dangling/non-null pointer as permitted for ZST, no zero-layout backend allocation; preserve unique logical identity and exact-once drop. Address uniqueness not promised for ZST. Avoid producing aliased mutable refs to same logical ZST; validate effects even though length zero. Test high alignment and ZST drop; if pin guarantee cannot be proved for address-sensitive ZST, reject such supported layout conservatively and document before API release.

### 8.2 Guard soundness

Read/write guard non-Copy/non-Clone, lifetime tied to root and references derived from borrow of guard, not allocator lifetime returned independently. Keep effect, admission and backing proof live until guard `Drop`. `Deref` for read/write immutable access when sound, mutable projection pin-aware; do not make all WriteLease implement `DerefMut`. Conservative guards `!Send`/`!Sync` by marker until transfer proven (shared roots can be used from other threads to acquire independent guards). Shared read requires Sync, shared mutation requires Send+Sync; thread-affine local data never moved or dropped on incompatible thread. Runtime grant ensures read/read, no mutable overlap, move/drop blocked. All-or-none borrow-many validates full set incl duplicate mutable or read+write conflict before forming references; duplicate immutable may be supported explicitly. Typed mixed batch use safe validated tuple/closure abstraction, not public arbitrary `Any` downcast unchecked. Closure convenience uses higher-ranked lifetime or borrow-bound return to prevent reference escape. Ordinary Rust reference returned from guard must never survive guard destruction (compile-fail tests). `mem::forget` is safe: leaked guard may block operations/close and retain charges; no forced reclaim, no reliance on Drop for soundness. No backdoor mutable lookup, no public unchecked raw lease constructor.

### 8.3 Lifetime / ownership scope

Baseline owned `'static` typed values, references obtained in lexical leases and non-escaping `with_read/with_write`. External raw pointers inside user values not followed or assumed valid. Public storage of non-`'static` referents requires separate generative scope contract, HRTB/non-escape and forgotten-guard/unwind proof; explicitly defer if not proved (historical OPEN-L1), no fake `transmute` to static. Optional owning/reference-count wrapper, automatic last-handle destruction and implicit dependency discovery deferred (OPEN-O3); non-owning handles + explicit destruction are the supported baseline. `Drop` of the root performs safe best-effort cleanup only if conditions proven; explicit close is authoritative. If incomplete, never deallocate retained/quarantined/live borrowed storage merely because root value drops. Keep necessary metadata and charged storage retained with no further access, document deliberate leak in incomplete root drop. Destructor panic cannot propagate from internal cleanup or cause double panic; catch where unwind permitted, otherwise process abort is outside recovery guarantee. No API may promise that arbitrary panic/abort can be reversed.

## 9. Streams, batches and cross-engine transactions

Stream is logical byte sequence, ordered internal owned segments and checked length/mapping version. No public independent segment ownership. Budget-aware segment growth/shrink, all-or-nothing initial publication. `read` into caller buffer, overwrite same-length range, append, insert, remove, resize, close; checked bounds/length; no one contiguous borrowed slice across segmented storage. Byte-vector oracle in tests; caller buffer output behavior documented on error. Mapping stable while accessing region; disjoint overwrite may proceed concurrently, overlapping read/write conflicts. Insert/remove shifts logical offsets and requires whole mapping structural exclusion initially plus affected segment/extent effects; refine only with proof of stable unaffected coordinates/lifetimes. Reserve staging/index and destination before mutation; failure preserves sequence; prepared commit no allocation. O(S) mapping baseline, optional measured prefix index. No automatic `std::io` trait or raw region lease promise.

Explicit deltas only with well-defined mathematical/result/error semantics, e.g. bounded checked integer delta on registered supported value. Preserve per-request order, overflow, result, read barriers, required-success vs order-only, intermediate observations and no arbitrary user effect replay. Staged is not success. Batch compatible independent requests; each own logical outcome; atomic group uses one all-or-nothing prepared publication and cannot be split. Independent blocked batch does not delay other batch; cap staging/tenure, no wait to fill batch, no holding partial grants across external blockers. Batch-first cache optimization coalesces metadata where equivalent; measured selective padding only. Unified cross-engine effect transaction includes stream mapping, segment allocation, identities and credits, plus graph/other resource effects where appropriate; no separate commit authority or generic arbitrary user mutation rollback.

## 10. Object dependency engine: Adaptive Node-centric Graph

Edge A→B means A depends on B remaining live; A must finish destruction before B. Explicit tracked edges, no reflection/raw pointer discovery. Both endpoints validated, generation/instance correct, neither ineligible lifecycle. Canonical edge ID/multiplicity and paired adjacency updated atomically; incoming degree consistent; edge owner explicit, handle removal checked. Stable segmented node/edge storage, not dynamic graph sharding or full rehash migration. Optional adjacency partition only measured. Coherent traversal via protected snapshot/read-set plus revalidation, retain node/edge lifetime; Kahn/SCC O(V+E) only for suitable coherent representation, excluding synchronization/retries. Scratch precharged/bounded, no recursion stack blowup, no unbounded allocation on destruction.

Individual delete requires no incoming active dependency; group checks no outside incoming edges, all eligible, atomically marks group Destroying and prevents new incoming edges. Outgoing edges retained until destructor safe finalization. Ready independent nodes/SCCs can destroy in parallel when effects and worker compatibility allow; no global level barrier. Strict dependency cycle cannot satisfy all edges, so default safe rejection before mark or blocked retention during close. Relaxed cycle support is optional explicit contract: each intra-SCC edge must allow relaxation, no access to Destroying values via public API, deterministic serial tie-break inside SCC (reverse creation order if defined), external condensation order respected. Do not present LIFO as satisfying strict cycles. If relaxed capability omitted, reject/retain strict cycles, record optional disposition. No replay of failed destructor; hold blockers until safe release proven.

## 11. Failure recovery, reentrancy and shutdown

Exactly one destructor invocation owner. Mark Alive→Destroying with complete effects and cleanup reserved; then invoke `drop_in_place` exactly once outside internal locks/leader authority, track invocation before call, source storage not automatically dropped afterward. Standard Rust `Drop` returns no error; if panic, catch at outer unwind boundary, never call again, do not inspect partially dropped T, conservatively quarantine backing/edges and preserve charge until ownership proof; payload effects not rolled back. Explicit fallible non-destructor operation must declare ownership outcome separately. Do not run arbitrary callback under lock or make `Drop` of internal token allocate/panic. Scope of catch_unwind limited, use `AssertUnwindSafe` only with concrete proof; panic=abort, process crash, arbitrary UB or nonreturning user code outside recovery. No foreign exception unwinding across unsupported boundary.

| Phase | Action |
|---|---|
| Prepare/register | RAII abort reservations/metadata; no partial logical change; preserve input ownership |
| Provisional claims | Drop/release by unique owner; no access authorized |
| Granted/unaccepted | Explicit abandon; release permissions via one owner |
| Executing | Recover only with documented state and no competing actor; uncertain -> quarantine |
| Commit | Protected publish once; no fallible work; proven committed -> finalize only |
| Finalize/event | Idempotent obligation transition; never double-free or repeat callback |
| Destructor panics | No replay; preserve blockers/backing as needed |

Generation-aware RAII handles normal return and unwind of known ownership; `mem::forget` is allowed and not a safety violation. Owner generation prevents stale publication, never authorizes takeover/free while old owner can still access. Helping only safe prepared metadata. Reentrant independent operation allowed if lifecycle and effects compatible; self-blocking operation returns conflict, no wait; optional owned deferred request uses reserved descriptor, no escaping borrowed capture. During close essential cleanup admission restricted; cannot allocate ordinary storage, add edges or restart close. Public reads of eligible live dependencies allowed only through documented restricted capability; no access to Destroying value (except destructor's direct owned access). No forced preemption, timeout free, forced unlock.

Effect-aware isolation: deny smallest safe footprint object/region→page→resource group→allocator, including both regions for uncertain move. Retain active lease/backing; keep charged quarantine, diagnostics distinguish blocked dependency from uncertain ownership. If metadata unreliable, stop admission. Recover only with evidence; never erase uncertain obligations to make stats look good.

```text
Active -> Closing -> Draining -> Destroying -> Reclaiming -> Closed
                           \-> Blocked / retained quarantine
```

Atomic close gate + registration, cancel only safe pending work, finish accepted access, committed results/events, drain tokens, restrict cleanup admission, dependency-ready destruction, join owned workers before directory/page retirement. Concurrent initiators observe same state. `try_close`/`close_poll` nonblocking progress/status; caller with blocking lease cannot wait for itself. If strict cycle, leaked guard, quarantine, nonreturning destructor, report incomplete where control returns; no wall-clock guarantee. Closed only once all applicable obligations gone and safe deallocation completed. No reopen after destructive transition. Root Drop best-effort safe, not substitute for explicit close. Retained capacity never declared freed. No process restart durability.

## 12. Public product and complexity commitments

M0/M1 private executable tests, M2 actual public typed object API, no placeholder exported functions to silence lints. M8 consumer crate smoke includes safe compile-fail restrictions, end-to-end lifecycle, cargo packaging and Rustdoc. Public docs for ownership, pin, thread bounds, lifetime, errors, allocations, blocking, linearization, retained state, complexity; unsafe API if any needs explicit justification, baseline safe-only. Cargo crate not C header/ABI/FFI. No compatibility obligation to C or old Rust unimplemented API. Target crate name `pace` internally; registry name availability, license, canonical repo, security contact and publication remain owner decisions.

Complexity conditional: direct segmented ID lookup O(1) assuming bounded indexing; free size lower bound O(log B) on suitable ordered array but O(B) insertion/rebuild, O(K) alignment scan, additional page search; coalesce neighbor lookup O(log B) plus update; stream O(S) mapping; Kahn/SCC O(V+E) coherent representation; effect conflict costs depend on indexes. Exclude lock wait, retries, backend latency. Do not promise blanket O(1) allocation/lock-free throughput.

## 13. Mandatory regression gates from the C audit

These three cases must fail against a deliberately defective oracle or old C reproduction and pass on the Rust implementation. Do not implement bugs in production to demonstrate red. M0 resource-level and M1 full page closure require explicit evidence (not just sanitizer/Miri):

| ID | Observed C source/reproduction | Required Rust behavior |
|---|---|---|
| RUST-R01 stale extent | `src/pace/interval.c:386–390` matches offset/size; allocate A 16 bytes at 0, free A, allocate B same range, stale A frees B | Generational extent ID + consuming owner; stale private ID rejected, B intact, 4080 free out of 4096 (same fixture) |
| RUST-R02 metadata uncharged | `interval.c:250` raw `malloc(sizeof(*page))`; C limit 4328 B, recorded 4328 B but another 96 B page object | Charge page descriptor and all dynamic metadata before allocation; use actual Rust layout, independently observed backend outstanding/peak equals ledger within declared boundary, never exceed limit; test limit-1/exact/limit+1 |
| RUST-R03 failed prepare retains new metadata | Failed page creation leaves 192 B backing registry capacity charged; pre-state 0 allocated, post-state 192 | Failure injection at every acquisition including new registry/slab growth; logical state and newly acquired capacity rollback; old retained capacity preserved; no fresh allocations in rollback |

Exact Rust metadata byte sizes need not match C. Additional test mapping for actual source functions (`checked`, `ledger`, `fault`, `backing`, `context`, `txn`, `interval`) and all 10 C test target intentions. Port semantic tests, not C syntax/test hooks or pass status. Historical 69 private Rust tests (as reported by C blueprint) map if actual source available; otherwise mark reference unavailable, do not pretend their content was recovered.

## 14. Safety invariant ledger and evidence

I-01–I-29 retained from C blueprint by intent, with Rust-specific evidence rather than C-specific tools. Every row maps to actual code/test evidence at milestone closure.

| ID | Invariant | Evidence required |
|---|---|---|
| I-01 | Valid type/instance/identity/generation; stable through move | stale/cross-instance/wrong type, exhaustion |
| I-02 | Pinned address stable throughout registered lifetime | pin API compile-fail, address stability |
| I-03 | No partial precommit logical mutation; irreversible effects explicit | fail-every-acquisition, transaction oracle |
| I-04 | Exactly-once drop ownership, Destroying immobile | drop counter, competing delete, panic test |
| I-05 | Guard lifetimes and backing protected | compile-fail, Miri and forgotten guard |
| I-06 | Shared compatible data; no internal data race | auto-trait compile-fail, shared model |
| I-07 | Backing retained while any access/claim possible | retire/lease interleaving, Miri |
| I-08 | Internal cleanup no allocation | exhausted-budget backend counters |
| I-09 | Graph integrity and deletion eligibility | topology oracle, edge/mark race |
| I-10 | Checked bounds/alignment/provenance/init/nonoverlap | extent oracle, Miri, unsafe audit |
| I-11 | No conflicting issued leases | overlap batch test, compile-fail, Miri |
| I-12 | Capacity conservation and hard bound | ledger+actual backend oracle, transfer/failure |
| I-13 | Lock/effect order; no waiting on own blocker | lock graph, reentrant test |
| I-14 | No missed entrant or false quiescence | close/register/transfer model |
| I-15 | Coherent graph, one authority, retained lifetime | traversal/retire model |
| I-16 | Full effects, all-or-none grants | overlap/linearization model |
| I-17 | One authority for conflicts; safe handover | competing leaders/help model |
| I-18 | Mandatory order and dependency never bypassed | pending writer, multi-resource hard cycles |
| I-19 | One permission/cleanup owner; no forced revoke | cancel/accept/abandon model |
| I-20 | Completion visibility, edge resolution exactly once | all readers, late subscriber, duplicated event |
| I-21 | Batch results/commit semantics; uncertain isolation | sequential oracle and injection |
| I-22 | Request/result retained for all consumers | late subscribers, slot reuse, thread exit |
| I-23 | Both free indexes equal canonical extents | randomized split/coalesce and rollback |
| I-24 | Complete scan version validation, no lost dirty work | transitive invalidation model |
| I-25 | Compatible caller/worker; no force takeover | affinity tests, safe-point handover |
| I-26 | Conservative charged quarantine | uncertain cross-page move, escalation |
| I-27 | Close cancels only safe work, reclaim after quiescence | close/lease/essential work races |
| I-28 | Stable stream mapping during access | byte oracle, shifted range model |
| I-29 | Accepted operation reserves bounded cleanup/events | fail injection, full queue, SCC scratch |

Replace C-only I-C30–34 by Rust bindings (not five new independent architectures):

- I-R30: linear owner/RAII cleanup exactly once on normal return/unwind; sound even if guard forgotten.
- I-R31: page backing charged once, metadata/transients separately; no hidden allocator-owned heap allocation or OOM-aborting path inside supported fallible API.
- I-R32: `Send`/`Sync`, pin and callback compatibility encoded in types; thread transfer only proven; no panic replay.
- I-R33: root/lease lifetime and storage reclamation; retained ownership on incomplete root Drop; no raw reference escapes.
- I-R34: Rust validity/provenance/aliasing/initialized storage; typed move/drop exactly once, padding never inspected as initialized bytes.

## 15. Milestones — one-way closure, full supported product

All milestones begin NOT_RUN. Do not inherit historical PASS. Progress independent work when genuinely blocked, never skip dependent P0. Implementation starts with a real executable slice, not prolonged toolchain research. Complete M0 through M8 in this task within actual harness execution capacity, not merely a plan. Checkpoint only on actual hard limit/blocker.

| Gate | Deliverable | Closure evidence |
|---|---|---|
| M-1 Foundation | New Cargo crate, minimal working arithmetic/ID function used by test, toolchain pin, small dev workflow | format/check/test executed, exact stable/version, actual smoke; heavy tool availability recorded, not general foundation blocker |
| M0 Resource & identity | checked layout/IDs, instance, exact ledger/reservations/charges, fixed inline bootstrap, fault backend, real backing, typestate transaction | conservation and actual layout/peak, fail injection, resource-level RUST-R02/R03, exhaustion, safe owner tests |
| M1 Local memory | actual pages + generational extent owners, dual indexes, alignment, split/coalesce, zero-budget free, retirement | deterministic interval oracle + RUST-R01/02/03, Miri on kernel and source audit |
| M2 Local objects | actual pinned/movable typed insert/read/write/destroy, ZST policy, typed handles, pin-aware guards, safe batch, non-escape closure | external consumer tests, compile-fail pin/lifetime/alias, Miri, stale/wrong type, exact drop, forgotten guard |
| M3 Serial relocation | reserve-first move, stable home ID, pinned rejection, no repeat destructor | ownership/alignment/bytes oracle, Miri, failure injection, overlapping plan rejection |
| M4a Shared baseline | typed shared root, protected admission, canonical effects, all-or-none grant, accept/cancel/events | deterministic interleavings/Loom-equivalent model, actual implementation integration/stress, Miri applicable cases, linearization/lock map |
| M4b Advanced coordination | resource-local roles, helping, direct handover, post-registration conditional scan/version invalidation, bounded jobs and compatible workers, parallel compaction | race/ordering/scan/handover model, bounded actual implementation stress, compare reference, no pending-writer bypass |
| M4c Resource/admission | local credits, demand transfer, distributed admission, bounded metadata pools and warm retention | transfer/close model, actual allocation accounting and fail injection, exhausted-budget cleanup |
| M5 Specialized | streams, explicit deltas, isolated batches, unified cross-engine transactions, exclusive mode conversion | byte/delta oracle, shared overlap, atomic failure, local/shareable conversion compile-fail and runtime |
| M6 Graph | stable node-centric graph, explicit edges, atomic group mark, Kahn/SCC strict-cycle policy | topology oracle, edge/mark races, scratch budget, ready parallel order |
| M7 Recovery/close | reentrancy, panic ownership, safe isolation, dependency-ready destruction, quiescent shutdown, integrated adaptive policies | fault injection, retained quarantine, close/cancel/forgotten guard/model, comparative benchmarks |
| M8 Release readiness | external consumer crate, docs/examples, locked build/test/release/package, evidence closure, supported scope report | applicable full gates including unsafe/model evidence, package list and consumer smoke, no open applicable P0/P1; owner-only publication separated |

Serial reference implementation first, then required advanced architecture. Accepted optimization intent must have an implementation/evidence disposition; pure optional tuning (NUMA, padding, weaker atomic ordering, prefix index, owning/scoped extension etc.) may be disabled with evidence/contract, never silently mark all implemented. M4a global reference lock may remain in tests or fallback, not final path that serializes unrelated operations. No new hidden global hot-path RMW. Do not duplicate code for independent leaders, modes or reference/optimized engine. All applicable blockers in §16 need closure or explicitly justified unsupported optional scope; owner release metadata cannot block development.

## 16. Blocker closure matrix

Inherited v0.4 OPEN IDs kept by intent. New Rust safety-specific obligations RUST-01–04; C-specific ABI/toolchain items superseded explicitly. P0 blocks affected safety claim, P1 supported API/progress, P2 measured tuning, Governance blocks publication only.

| ID | Gate | Closure condition |
|---|---|---|
| OPEN-R1 | M0/M8 | accounting boundary, exact controlled layout, backend evidence incl hidden allocations |
| OPEN-R2 | M4c | transfer/refill/spend/exit and reserved cleanup, bounded shortage |
| OPEN-R3 | M0/M4c | fixed bootstrap, fallible pools, worst-case workspace and lifetime |
| OPEN-M1 | M1 | dual index/alignment/coalesce and safe placement; tuning measured |
| OPEN-M2 | M5 | explicit byte resize, typed resize not supported |
| OPEN-M3 | M3/M4b | complete move effects, cycles/staging, ownership/publication |
| OPEN-O1 | M0/M2 | identity and stable slot lifetime, exhaustion/backing |
| OPEN-O2 | M2/M3 | pin/mobility/ZST/typed validity and Drop contracts |
| OPEN-O3 | M8 | optional owning wrapper omitted explicitly; root close/retention proved |
| OPEN-C1 | M4a/M8 | actual structural lock/effect graph, no self-blocking |
| OPEN-C2 | M2/M7 | forget/thread teardown/reentrancy/poisoning, no unsafe cleanup |
| OPEN-C3 | M4a/M5 | typed thread compatibility and consuming exclusive conversion |
| OPEN-S1 | M5 | stream mapping/overlap, rollback, safe API |
| OPEN-L1 | M2/M8 | lexical non-escape guards; non-static stored scope deferred unless proven |
| OPEN-L2 | M4a/M4c | close/register/distributed transfer, checked epochs |
| OPEN-L3 | M7 | destructor unwind/close capability/status and essential cleanup |
| OPEN-D1 | M6 | explicit canonical edge ownership and both endpoints |
| OPEN-D2 | M6/M7 | coherent Kahn/SCC, strict cycle rejection/retention; optional relaxed explicit contract |
| OPEN-D3R | M6 | stable segmented graph directory; adjacency tuning optional |
| OPEN-Q1 | M4a | atomic registration and complete effects, arbitration, cycle prevention |
| OPEN-Q2 | M4b | bounded local leadership/helping, cancellation and cleanup progress |
| OPEN-Q3 | M4a | grant/accept/abandon one owner, all-reader visibility |
| OPEN-Q4 | M4a | atomic subscription, exact edge resolution, result retention |
| OPEN-Q5 | M5/M7 | delta and commit/recovery no replay |
| OPEN-Q6 | M1/M2/M3 | raw validity, borrow/alias, page/loc lifetime |
| OPEN-Q7 | M5/M6 | stream/graph share effects; no independent commit authority |
| OPEN-Q8 | M7 | measure adaptive reference vs variant and overhead |
| OPEN-Q9 | M4b | post-register bypass and complete version validation |
| OPEN-W1 | M4b | transferable jobs, cooperative handover, bounded workers |
| OPEN-F1 | M7 | phase-aware conservative isolation/retention and idempotence |
| OPEN-C4 | M2/M7 | replaced by Rust linear owners/RAII, panic and forget safety |
| OPEN-C5 | M1/M2/M3 | replaced by Rust validity/provenance/init/alignment/move contracts |
| OPEN-C6 | M-1/M8 | replaced by qualified Rust stable/Cargo/MSRV profile, consumer package, no C ABI |
| OPEN-G1 | Governance | license, canonical repo, security contact, final version/name, publication owner only |
| RUST-01 | M1/M2 | audited unsafe kernel + Miri, no pointer escapes or whole-page alias |
| RUST-02 | M0/M8 | stable fallible allocation and all controlled metadata charging, failure-atomic growth |
| RUST-03 | M2/M4a/M5 | compile-fail guard/pin/local/Send/Sync/lifetime/conversion contracts, audited unsafe impls |
| RUST-04 | M7 | unwinding/drop ownership, leak/forget safety, incomplete root Drop |

## 17. Risk-based verification policy

The compiler is the first safety mechanism, not a replacement for semantic verification. The previous C workflow repeated full verification and independent review without closure; this blueprint explicitly changes cadence. **No full gate per micro-edit. No mandatory separate model reviewer per ordinary slice. No recurring peak-RSS qualification or benchmark of unchanged source.** One targeted suite per coherent change; one relevant milestone closure gate after completion; one aggregate release gate. If a failure changes source, rerun affected check(s) and necessary dependency scope, not unrelated expensive jobs. Reuse evidence only when exact input/tool/config/dependency fingerprint unchanged. No speculative open-ended audit. A review record by the executor is self-review, never falsely labeled independent; independent human/model review strongly useful for novel unsafe/concurrency but not a permanent pending gate unless owner explicitly requires it. Required soundness evidence stays required.

| Layer | Method | When |
|---|---|---|
| Compile | `cargo check`, compiler type/borrow/trait rules | affected target after coherent edit |
| Local semantics | focused `cargo test`, deterministic oracles/fault injection | changed invariant |
| Static | `cargo fmt --all -- --check`, `cargo clippy --all-targets -- -D warnings` (qualified features) | milestone closure (targeted lint if useful) |
| API | rustdoc compile-fail and/or explicit compile-fail harness; positive external consumer | M2, M4a, M5, M8 affected boundaries |
| Unsafe | Miri on minimal actual kernel+guard+move+drop paths, deterministic seeds; manual safety map | M1/M2/M3 and changed unsafe paths, M7/M8 relevant suite |
| Interleaving | Loom bounded model or equivalent justified deterministic exhaustive state model + actual implementation correspondence and threaded integration | M4a/b/c, M5/6/7 affected primitives |
| Release | `cargo test --release`, docs, package/consumer build, supported-feature matrix | M8 |
| Performance | bounded reproducible reference vs variant, real workload, no sanitizer | first baseline + relevant optimizations + release |

Miri may not support real OS/threads/custom backend APIs; isolate actual storage primitive and test compatible paths, use native tests for real integration; report scope. Missing or broken Miri/model tool = BLOCKED evidence, not PASS or silent omission; continue independent safe work. Do not claim all safety gates closed with a missing mandatory check. Equivalent model must explore meaningful interleavings with actual bounds and code mapping; neither Loom nor Miri proves total correctness. Never invoke UB from ordinary tests; negative fixtures separate. All tests reproducible; bounded operation count/seeds/thread counts, no sleep used as synchronization. No performance number without observed output.

### 17.1 Required cross-cutting test matrix

- Identity overflow, wrong-instance/type, stale generation/reused extent; high alignment, split/coalesce, zero size and exact drop; page retiring with retained reference; two disjoint mutable objects on same page, duplicate mutable batch rejected; borrow vs move/drop, parallel move overlap/cycle, pin address.
- Fault at every controlled fallible allocation, bootstrap/slab growth, exact capacity, zero-budget release, old/new peak, credit transfer racing spend/exit, no hidden controlled metadata allocations; RUST-R01–03.
- Pending writer vs late reader; multi-resource hard cycle, delayed index publication, all-or-none claims, provisional abort/help, concurrent leaders, worker pause and generation handoff, cancellation/grant/accept race, forgotten guard and thread teardown, all-reader release visibility.
- Atomic late subscribe/repeated events, full queue + last release, nested conflict, conditional scan bypass, transitive version changes and dirty scan preservation, required-success vs order-only failure, read barrier, blocked independent batch, cross-engine atomic group.
- Stream byte-vector oracle with disjoint overwrite vs insert/remove; graph topology oracle, edge vs mark, directory reuse vs traversal, strict SCC reject/retain, explicit relaxed SCC only if implemented, parallel ready destructor scratch ownership, no early target drop.
- Panic/reentrant destruction, failed prepare/commit boundaries, no repeat drop, uncertain move retains both footprints, close concurrent registration/slot transfer, essential cleanup during close, leaked lease/quarantine blocks close, exclusive mode change with active work fails. Scope escape compile-fail if non-static stored scope ever implemented.

### 17.2 Benchmarks and resource efficiency

Bounded reference-vs-optimized comparison, same semantics/config/platform/toolchain/seed, checksum correctness, warm/cold distinguished. Local/shared 1..configured cores, same-page disjoint/hot object, read/write mixes, heterogeneous size/alignment/lifetime, stream read/write vs edits, graph chain/star/SCC, budget pressure/cancellation/reentrant cleanup. Measure throughput, p50/p95/p99 where sample supports it, charged peak, metadata/live object/request/edge, fragmentation/largest free extent, bytes moved, credit refill/steal, scan retries, lock wait/leader tenure, event backlog and shutdown latency. Separate user payload and coordination cost. Track build wall time and target size baseline once; RSS optional if tool supported (no invented limit, no lengthy qualification). Do not clean-build each slice. If adaptation not beneficial, retain correct fallback and document conditions/disable policy, not delete required semantic capability. No mandatory empirical threshold without owner evidence. P0 failure defeats any P1 gain.

## 18. Decision traceability — all 49 accepted optimization decisions

Names are preserved verbatim from the inspected C blueprint §19; Rust dispositions below replace language-specific details. Historical labels do not add separate mechanisms. Record each as IMPLEMENTED + evidence, REPLACED + equivalent contract, CONDITIONAL_DISABLED + justification, or BLOCKED + actual cause. The final required mechanism cannot be marked complete merely because its reference implementation exists. All begin NOT_RUN.

| ID | Accepted decision | Rust disposition and gate |
|---|---|---|
| O01.01 | Executor-delegated Admission | M4a/b §3–4: compatible self-admission via common effect protocol |
| O01.02 | Dependency-prioritized Delegation | M4b §4: eligible dependency-priority only |
| O01.03 | Conflict-based Priority | M4a §3–4: effect compatibility + conflict-aware priority |
| O01.04 | Hybrid Atomic Validation | M4a/b §3: common commit; single-effect fast path when equivalent |
| O01.05 | Conflict-aware Waiting Tag | M4a §4: derived pending-conflict tag, not permission |
| O01.06 | Persistent Write Waiting Tag | M4a §4: pending writer cannot be bypassed |
| O01.07 | Context-aware Dependency Tagging | M4a §4: distinguish semantic dependency and active conflict |
| O01.08 | Hybrid Registration + Resource-local Sequencing | M4a/b §4: atomic full publication, local conflict order |
| O01.09 | Cycle-aware Selective Serialization | M4b §4: serialize only soft/reorderable cycles; reject hard cycles |
| O01.10 | Dependency Scanner | M4b §4: scanner, superseded pre-registration placement |
| O01.11 | Asynchronous Post-registration Scanner | M4b §4: asynchronous post-registration scan |
| O01.12 | Conditional Scan | M4b §4: bypass only with atomic proof |
| O01.13 | Local Versioning + Event-driven Invalidation | M4b §4: complete read-set/version validation, targeted invalidation |
| O01.14 | Adaptive Double Commit | M4b §4: graph mutation publishes obligation; validated scan result |
| O01.15 | Tagged Scanner Ownership & Resource Isolation | M4b §4: resource-group scan claim, overlap coordination |
| O01.16 | Hybrid Isolation | M4b §4: disjoint isolation with cross-boundary visibility |
| O01.17 | Adaptive Isolation-aware Work Stealing | M4b §4: locality-first exactly-once pending job claim |
| O01.18 | Physical Core-aware Cooperative Work Stealing | M4b §4: bounded internal pool and cooperative capacity sharing |
| O01.19 | Hybrid Execution | M4b §4: caller vs Send-compatible owned worker jobs |
| O01.20 | Dependency-prioritized Work Stealing + Generation-aware RAII Recovery (historical label) | M4b/M7 §4,11: generation-aware RAII, safe-point handover, no forced revoke |
| O01.21 | Hybrid Queue | M4a/b §2,4: transport plus canonical reusable registry |
| O01.22 | Adaptive Resource-local Leadership | M4b §4: temporary resource-local leaders, not global dual leaders |
| O02.01 | Transactional First Win | M4a §3: complete provisional claims then grant commit |
| O02.02 | Priority-aware Cooperative Helping | M4b §3–4: bounded metadata helping only |
| O02.03 | Dependency-aware Deterministic Arbitration | M4a/b §4: stable eligible order and cycle prevention |
| O02.04 | Dependency-aware Hybrid Nested Reservation | M4a/M7 §3,11: independent nested access, explicit defer/replan or conflict |
| O02.05 | Blocker-targeted Event-driven Retry | M4a/b §4: atomic subscription to actual blocker |
| O02.06 | Conflict-aware Direct Handover | M4b §4: oldest eligible conflict handover, no partial grant |
| O02.07 | Semantic Memory Ordering | M4a/b §3: strong reference order; weaker atomic order optional, proven and measured |
| O02.08 | Batch-first Cache Optimization | M5/M7 §9: batch metadata; optional measured cache padding |
| O03.01 | Indexed Best Fit | M1 §7: lower bound plus alignment-aware candidates |
| O03.02 | Dual-index Free-space Registry | M1 §7: canonical extent + offset and size index |
| O03.03 | Adaptive Page-local Combining | M4b/M7 §7: bounded page-local metadata combining |
| O03.04 | Adaptive Best Fit | M1/M7 §7: feasible packing/alignment/locality score, measured tuning |
| O03.05 | Dependency-aware Parallel Compaction | M3/M4b §7: complete move effects, independent parallel compaction |
| O03.06 | Adaptive Locality-aware Reclamation | M4c/M7 §7: charged warm retention and pressure-aware reclaim |
| O04.01 | Hybrid Credit Accounting | M4c §5: global capacity authority and exclusive local credits |
| O04.02 | Hybrid Lifecycle Accounting | M4c §6: distributed registered admission + coordinated close |
| O04.03 | Distributed Adaptive Metadata Pooling | M0/M4c §5: stable segmented charged pools |
| O04.04 | Demand-driven Credit Stealing | M4c §5: bounded demand transfer of unspent credit |
| O05.01 | Effect-based Stream Synchronization | M5 §9: range/mapping effects replace blanket stream payload lock |
| O05.02 | Effect-based Graph Coordination → Adaptive Node-centric Graph | M6 §10: accepted node-centric replacement, no dynamic graph sharding |
| O05.03 | Adaptive Batch Isolation | M5 §9: independent batch commit boundaries, no blocked global batch |
| O05.04 | Unified Effect Transaction | M5/M6 §3,9,10: one cross-engine permission and transaction protocol |
| O06.01 | Effect-aware Reentrancy | M7 §11: independent reentry or explicit conflict/defer |
| O06.02 | Adaptive Dependency-aware Destruction | M6/M7 §10–11: ready parallel destruction; strict SCC semantics |
| O06.03 | Phase-aware Failure Recovery | M7 §11: ownership/phase-aware recovery and no replay |
| O06.04 | Effect-aware Quiescent Shutdown | M7 §11: close gate, drain, restricted cleanup, safe reclaim |
| O06.05 | Adaptive Effect-aware Isolation | M7 §11: conservative footprint quarantine, retained charge |

The old 94 fundamental and 48 reevaluation decisions were historical counts, not independent modules. Preserve the C blueprint §19.1 reconciliation: legacy global leaders, graph migration/sharding, mandatory pre-scan, page-wide payload locks and packed global lifecycle counters are replaced; no reintroduction under new names. No historical PASS transferred.

## 19. Definition of done and evidence artifacts

Maintain `docs/status.md` (one compact current state, maximum ~100 lines), `docs/decision-map.md` (49 rows with evidence and disposition), `docs/safety.md` (actual unsafe inventory, lock/effect order, linearization and ownership map), `docs/test-map.md` (C test intent and required regression mapping), and a small machine-readable evidence index. Keep raw logs separate, store one result per exact fingerprint and relevant gate, archive obsolete evidence rather than repeatedly reading it. No giant append-only migration diary. Use status PASS/FAIL/BLOCKED/NOT_RUN for checks, DONE only for a milestone with all applicable required checks actually passing. A source hash is sufficient provenance if commits are not authorized; no pending commit prerequisite.

M8 readiness requires functional end-to-end typed allocation, local/shared access, relocation, credits, resource-local coordination, stream, graph, recovery and shutdown; the actual public package is consumed by a separate crate. All supported P0/P1 blockers closed, invariant and decision mappings complete, actual tests pass, no placeholders or unsupported capability claims. Optional scope explicitly documented (non-static stored scopes, owning wrapper, relaxed SCC capability if not proven, optional tuning). Owner metadata and actual publishing remain separate governance and do not block engineering completion. Local package assembly may use an explicitly reported temporary manifest if an undecided owner field prevents normal packaging, but no fabricated license or final identity; report normal package blockers accurately. If a required tool or unresolved P0 prevents a claim, state the exact incomplete milestone and continue unrelated work. No finish claim based only on build success or absence of sanitizer/Miri findings.

## 20. Source reference inventory

- C source snapshot `PACE_Architecture_Blueprint_v0.4.0_C.md` SHA-256 `f6b0463ebd2f486cf59ab8185d50548a3660df45405123fb44b288d76f92d419`, especially §§0–12,15–19.
- `PACE_GPT_6_1_Terra_Implementation_Instructions.md` §§2–9: execution discipline and earlier failed closure pattern, superseded by companion Rust instructions.
- `src/pace/{checked,ledger,fault,backing,context,txn,interval}.c`, `include/pace/{pace,pace_internal}.h`, `tests/test_{checked,ledger,fault,backing,instance,context,txn,backing_integration,context_prod,interval}.c`: inspected source/test inventory, actual C behavior not Rust correctness proof.
- `docs/decision-register.md`, `docs/implementation-plan.md`, `docs/migration-ledger.md`, `docs/security-release-status.md`, `REVIEW_REPORT.md`: status, review and governance; historical evidence only.
- Prior audit of the supplied snapshot: 10 native tests and 10 ASan/UBSan tests passed in alternate Clang environment; 3 semantic regressions reproduced; TSan/full Xmake gate not independently rerun. No Rust source was implemented or tested by this document.
