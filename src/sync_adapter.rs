//! Internal synchronization adapter.
//!
//! The default build re-exports the `std` primitives unchanged. When the
//! test-only `shuttle` feature is enabled, the same names resolve to the
//! corresponding [Shuttle](https://docs.rs/shuttle) primitives so the
//! actual engine code paths can run under a deterministic concurrency
//! scheduler (see `tests/shuttle_concurrency.rs`).
//!
//! The feature is never enabled by default: production builds keep zero
//! third-party runtime dependencies and the exact `std` primitives.
//! Enabling it changes only which in-crate synchronization types are
//! used; no public API type exposes either spelling.
//!
//! Fidelity audit (Shuttle mode vs production):
//! - RwLock downgrade: emulated drop-then-reacquire (see
//!   `downgrade_write_guard`); production uses the atomic downgrade.
//! - `JoinHandle::is_finished`: always true in Shuttle mode, so
//!   poll-style callers take their blocking join path there.
//! - Recursive read acquisition by the same task: rejected by
//!   Shuttle's RwLock, allowed by std when no writer is queued.
//! - Panic propagation: a panic caught by `catch_unwind` inside a
//!   Shuttle task is still reported as a task failure, so
//!   panic-path behavior is covered by native/Miri suites only.
//! - Thread identity and TLS follow the logical Shuttle thread via
//!   this adapter (`thread::current`, `thread_local!`); the one pure
//!   host query, `available_parallelism`, delegates to std in both
//!   modes because it is sizing input, not a scheduling primitive.
//! - Allocation still uses the host allocator; Shuttle tasks are
//!   cooperatively scheduled, so uninstrumented allocation does not
//!   introduce unscheduled interleavings. Production code uses no
//!   wall-clock deadlines on modeled paths.

// The adapter surface spans both modes and all targets (unit tests in
// std mode use items production paths do not), so an item can be
// unused in one particular build configuration.
#[allow(unused_imports)]
#[cfg(feature = "shuttle")]
pub(crate) use shuttle::sync::{
    Arc, Condvar, LockResult, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard,
    TryLockError, Weak,
};
#[allow(unused_imports)]
#[cfg(not(feature = "shuttle"))]
pub(crate) use std::sync::{
    Arc, Condvar, LockResult, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard,
    TryLockError, Weak,
};

/// Downgrade a write guard to a read guard on the same lock.
///
/// `std` mode uses the atomic [`RwLockWriteGuard::downgrade`]. Shuttle's
/// `RwLockWriteGuard` has no downgrade operation, so Shuttle mode
/// emulates it as drop-then-reacquire: a writer may therefore
/// intervene at the conversion point in Shuttle schedules only. That
/// window is a known fidelity gap of Shuttle mode (documented in
/// `docs/engineering/status.md`); production lock protocol is
/// unchanged.
#[cfg(feature = "shuttle")]
pub(crate) fn downgrade_write_guard<'a, T>(
    guard: RwLockWriteGuard<'a, T>,
    lock: &'a RwLock<T>,
) -> RwLockReadGuard<'a, T> {
    drop(guard);
    lock.read().unwrap_or_else(|e| e.into_inner())
}

/// Downgrade a write guard to a read guard on the same lock.
#[cfg(not(feature = "shuttle"))]
pub(crate) fn downgrade_write_guard<'a, T>(
    guard: RwLockWriteGuard<'a, T>,
    _lock: &'a RwLock<T>,
) -> RwLockReadGuard<'a, T> {
    RwLockWriteGuard::downgrade(guard)
}

#[cfg(feature = "shuttle")]
pub(crate) use shuttle::thread_local;
#[cfg(not(feature = "shuttle"))]
pub(crate) use std::thread_local;

pub(crate) mod atomic {
    #[allow(unused_imports)]
    #[cfg(feature = "shuttle")]
    pub(crate) use shuttle::sync::atomic::{
        AtomicBool, AtomicU16, AtomicU64, AtomicUsize, Ordering, fence,
    };
    #[allow(unused_imports)]
    #[cfg(not(feature = "shuttle"))]
    pub(crate) use std::sync::atomic::{
        AtomicBool, AtomicU16, AtomicU64, AtomicUsize, Ordering, fence,
    };
}

pub(crate) mod mpsc {
    #[allow(unused_imports)]
    #[cfg(feature = "shuttle")]
    pub(crate) use shuttle::sync::mpsc::{Receiver, Sender};
    #[allow(unused_imports)]
    #[cfg(not(feature = "shuttle"))]
    pub(crate) use std::sync::mpsc::{Receiver, Sender};
}

pub(crate) mod thread {
    #[allow(unused_imports)]
    #[cfg(feature = "shuttle")]
    pub(crate) use shuttle::thread::{
        Builder, JoinHandle, Result, ThreadId, current, panicking, park, scope, spawn, yield_now,
    };
    #[allow(unused_imports)]
    #[cfg(not(feature = "shuttle"))]
    pub(crate) use std::thread::{
        Builder, JoinHandle, Result, ThreadId, available_parallelism, current, panicking, park,
        scope, spawn, yield_now,
    };

    /// Pure host query (worker-count sizing), not a scheduling
    /// primitive: Shuttle has no equivalent, so both modes delegate
    /// to `std` here.
    #[cfg(feature = "shuttle")]
    pub(crate) fn available_parallelism() -> std::io::Result<std::num::NonZeroUsize> {
        std::thread::available_parallelism()
    }

    /// Whether a join handle's thread has finished.
    ///
    /// Shuttle's plain `JoinHandle` has no non-blocking finished query
    /// (only the scoped variant does), so Shuttle mode always reports
    /// `true`: callers then take their existing blocking-`join` path,
    /// which is safe wherever the `std` finished path is safe (no
    /// PACE lock is held across it). The observable difference is
    /// that a poll-style caller may block in Shuttle mode where `std`
    /// mode returns "not yet".
    #[cfg(feature = "shuttle")]
    pub(crate) fn join_handle_is_finished<T>(handle: &JoinHandle<T>) -> bool {
        let _ = handle;
        true
    }

    /// Whether a join handle's thread has finished.
    #[cfg(not(feature = "shuttle"))]
    pub(crate) fn join_handle_is_finished<T>(handle: &JoinHandle<T>) -> bool {
        handle.is_finished()
    }
}
