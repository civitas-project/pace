# PACE

**Parallel Allocation & Coordination Engine**, hard-budget typed object
storage and resource-aware concurrent coordination for Rust.

PACE stores typed values in generational, non-owning handles inside a
single charged memory budget, and coordinates local and multi-threaded
access with scoped leases, atomic multi-effect acquisition, explicit
dependency graphs, byte streams, cross-engine transactions, and a
bounded persistent worker pool. Every PACE-controlled dynamic byte,
object backing, metadata, staging, and retained quarantine, is charged
against one hard limit, and accounting conserves `U + C + R + A = L`.

## Status

- Alpha release series (`0.1.0-alpha.1`): API and behavior may change
  before 1.0. The first public release is in preparation; see
  `docs/release-process.md` in the repository for publication steps.
- Qualified toolchain: Rust **1.100.1** (edition 2024). Qualified
  platform: Linux x86_64 with the standard unwind panic strategy.
- **Zero third-party runtime dependencies**, the library builds on
  `std` alone.

## Installation

After publication:

```toml
[dependencies]
pace = "0.1.0-alpha.1"
```

Before publication, use a local path dependency against a checkout of
this repository:

```toml
[dependencies]
pace = { path = "<path-to-pace-checkout>" }
```

## Quick start

```rust
use pace::{Config, LocalPace};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pace = LocalPace::new(Config::new(256 * 1024))?;
    let counter = pace.insert_movable(0i64)?;
    pace.with_write_unpin(counter, |value| *value += 1)?;
    assert_eq!(pace.with_read(counter, |value| *value)?, 1);
    pace.destroy(counter)?;
    pace.try_close()?;
    Ok(())
}
```

The flow is always: `Config` → root (`LocalPace` or `SharedPace`) →
insert → non-owning `Handle` → lease-based access → destroy → explicit
close. A handle by itself grants nothing; every access revalidates
instance, generation, type, and liveness. Objects are pinned by default
and only explicitly movable (`Unpin`) values may relocate, keeping the
same stable handle.

## Core capabilities

- Typed generational handles with stale-ID rejection; no raw
  pointer/integer conversion APIs.
- Local (single-threaded) and shared (multi-threaded) roots with fast
  paths and a canonical coordination slow path.
- Pinned or explicitly movable objects; atomic all-or-none multi-object
  acquisition (`borrow_many`).
- Deferred requests (`submit` → `poll` → `accept` → `retire`, with
  explicit cancellation) that workers and helpers scan without a global
  registry pass.
- Segmented byte streams, checked integer deltas, isolated batches, and
  cross-engine transactions (`tx_delta_and_stream_overwrite`).
- Explicit dependency graphs with ready-frontier destruction and strict
  cycle handling.
- Persistent bounded worker pool: ordinary jobs, parallel compaction
  (one bounded batch per call), and parallel group destruction.
- Recovery by design: owned error values (failed inserts return your
  value), reentrancy rejection instead of self-deadlock, panic-isolated
  quarantine, and explicit close that reports `IncompleteClose` while
  obligations remain.

Runnable programs for each area live in `examples/`, run any with
`cargo run --example <name>`.

## When not to use PACE

- If you do not need a hard charged budget or structured lifecycles,
  `Box`/`Vec`/`Arc`/`Mutex` are simpler.
- PACE is **not** a global allocator, an RSS limiter (allocator overhead,
  RSS, and user-owned nested allocations are outside the charged
  budget), a lock-free guarantee, or a general ACID transaction system.
- Cross-thread lock-order cycles held by user code are outside the
  guarantee; same-thread self-blocking is rejected instead of waiting.

## Documentation

- Guides in `docs/`: getting started, concepts, memory budget,
  concurrency, streams, dependencies, recovery, architecture,
  benchmarks, compatibility, release process.
- API reference on docs.rs (linked automatically from the published
  crate page).
- Benchmark methodology and mixed/negative results:
  [`docs/benchmarks.md`](docs/benchmarks.md).

## License

PACE is free software licensed under the **Apache License, Version 2.0**
(`Apache-2.0`). See [`LICENSE`](LICENSE) for the full text.
Copyright (C) 2026 Dzulkifli Anwar.

The canonical repository is
[codeberg.org/civitas-project/pace](https://codeberg.org/civitas-project/pace),
mirrored on GitHub at
[github.com/civitas-project/pace](https://github.com/civitas-project/pace).

Security reports are accepted privately via GitHub Private
Vulnerability Reporting on the mirror; see `SECURITY.md`.
