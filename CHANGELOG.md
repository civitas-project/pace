# Changelog

All notable user-facing changes are recorded here. Versioning follows
Cargo/SemVer for `0.x`: breaking changes may occur in minor releases.

## [Unreleased]

Current preview: **0.1.0-alpha.1** (alpha; not yet published to
crates.io). Initial public-release preparation.

### Added

- Typed storage engine (`LocalPace`, `SharedPace`) with hard charged
  capacity budgets and coherent accounting (`U + C + R + A = L`).
- Generational non-owning handles, scoped read/write leases, and
  all-or-none `borrow_many` acquisition.
- Pinned and explicitly movable objects with relocation and parallel
  compaction over a persistent bounded worker pool.
- Deferred coordination requests with poll/accept/cancel/retire
  lifecycle, dependency-aware granting, and targeted wakeups.
- Segmented byte streams, checked deltas, isolated batches, and
  cross-engine transactions.
- Dependency graphs with ready-frontier group destruction (serial and
  parallel), strict-cycle handling, and panic quarantine retention.
- Explicit multi-object destruction semantics, diagnostics snapshots,
  and non-blocking close reporting (`IncompleteClose`).
- Runnable examples in `examples/` and user guides in `docs/`.

### Known limitations

- Qualified on Linux x86_64, Rust 1.100.1, unwind panic strategy only.
- A panicking destructor quarantines its payload and dependency edges
  permanently; downstream objects stay blocked (see `docs/recovery.md`).
- Cross-thread user-held lock cycles are outside the guarantee; the
  engine rejects same-thread self-blocking instead of waiting.
- Optional scope deferred: non-`'static` stored scopes,
  automatic owning wrapper, relaxed SCC destruction.
