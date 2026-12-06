#![deny(unsafe_code)]
#![deny(unsafe_op_in_unsafe_fn)]
#![warn(missing_docs)]
#![allow(dead_code)]

//! PACE: Parallel Allocation & Coordination Engine.
//!
//! PACE is a typed object-storage engine with a hard, charged capacity
//! budget, audited storage primitives confined to a small unsafe kernel
//! behind a fully safe public API, and resource-aware concurrent
//! coordination for shared workloads. It is built for applications that
//! must bound object storage, coordinate multi-threaded access with
//! explicit lifetimes, run bounded worker batches, and shut down without
//! discarding retained obligations.
//!
//! # Quick start
//!
//! ```rust
//! use pace::{Config, LocalPace};
//!
//! fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let pace = LocalPace::new(Config::new(256 * 1024))?;
//!     let counter = pace.insert_movable(0i64)?;
//!     pace.with_write_unpin(counter, |value| *value += 1)?;
//!     assert_eq!(pace.with_read(counter, |value| *value)?, 1);
//!     pace.destroy(counter)?;
//!     pace.try_close()?;
//!     Ok(())
//! }
//! ```
//!
//! # Concepts
//!
//! - A [`Config`] sets a hard capacity limit `L`. Every PACE-controlled
//!   dynamic byte, object backing, metadata, staging, and retained
//!   quarantine, is charged against it, and the ledger conserves
//!   `U + C + R + A = L` (unassigned, credited, reserved, available).
//! - [`LocalPace`] is a single-threaded root. [`SharedPace`] shares one
//!   root across threads with lease-based access, deferred requests, a
//!   persistent worker pool, and explicit close.
//! - Objects are accessed through non-owning generational [`Handle`]s and
//!   scoped leases ([`ReadLease`]/[`WriteLease`] locally,
//!   [`SharedReadLease`]/[`SharedWriteLease`] when shared). A handle alone
//!   grants nothing; every access revalidates instance, generation, type,
//!   and liveness.
//! - Objects are pinned by default. Only explicitly movable values
//!   (`insert_movable` / `insert_shareable_movable`, requiring `Unpin`)
//!   may relocate; the stable handle survives the move.
//! - Deferred [`RequestId`]s move through
//!   [`RequestStatus::Pending`] → [`RequestStatus::Granted`] →
//!   [`RequestStatus::Accepted`] → terminal, and are cancelled or retired
//!   explicitly; a granted request is not yet accepted access.
//!
//! # Boundaries
//!
//! PACE is not a global allocator, an RSS limiter, or a general ACID
//! transaction system. The charged budget covers PACE-controlled dynamic
//! memory only; allocator overhead, RSS, user-owned nested allocations,
//! and documented OS/std runtime overhead are outside it. See the crate
//! guides (`docs/getting-started.md`, `docs/memory-budget.md`,
//! `docs/concurrency.md`, `docs/recovery.md`) for the full contracts.
//!
//! # Compatibility
//!
//! Initial `0.x` release. The qualified toolchain is Rust 1.100.1
//! (edition 2024) on Linux with the standard unwind panic strategy.
//! Breaking changes may occur in minor `0.x` releases; see
//! `docs/compatibility.md`.
//!
//! Leases are confined to the thread that acquired them. Moving a lease
//! to another thread does not compile:
//!
//! ```compile_fail
//! use pace::{Config, LocalPace};
//!
//! let pace = LocalPace::new(Config::new(64 * 1024)).unwrap();
//! let handle = pace.insert(1u64).unwrap();
//! let lease = pace.read(handle).unwrap();
//! std::thread::scope(|scope| {
//!     scope.spawn(move || drop(lease));
//! });
//! ```
//!
//! Movable insertion requires `Unpin`, so pinned types are rejected at
//! compile time:
//!
//! ```compile_fail
//! use pace::{Config, LocalPace};
//! use std::marker::PhantomPinned;
//!
//! struct Pinned(PhantomPinned);
//!
//! let pace = LocalPace::new(Config::new(64 * 1024)).unwrap();
//! let _ = pace.insert_movable(Pinned(PhantomPinned));
//! ```
//!
//! All unsafe storage operations are confined to the audited `backend`
//! module and `object::typed_bridge`; the public API is safe, and unsafe
//! blocks never appear in documentation examples.

mod admission;
mod backend;
mod coordination;
mod dependency;
mod error;
mod identity;
mod layout;
mod memory;
mod object;
mod page;
mod reentrancy;
#[allow(dead_code)]
mod request;
mod resource;
mod shared;
mod slab;
mod stream;
mod worker;

pub use coordination::{RequestId, RequestStatus};
pub use error::Error;
pub use object::{
    AnyHandle, BorrowSet, BudgetStats, CloseError, CompactionReport, Config, ConvertError, Handle,
    InsertError, LifecyclePhase, LocalPace, ReadAccess, ReadLease, RootDiagnostics, WriteAccess,
    WriteLease,
};
pub use shared::{SharedBorrowSet, SharedPace, SharedReadLease, SharedWriteLease};
pub use stream::StreamId;

#[cfg(test)]
use identity::{Instance, InstanceId};
use layout::CheckedLayout;
#[cfg(test)]
use resource::Ledger;
#[cfg(test)]
mod regression;
