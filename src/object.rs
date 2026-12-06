//! Typed local object engine, generational handles, and pin-aware leases.
//!
//! `LocalPace` is structurally `!Send + !Sync` and serves as the local
//! composition root: inline `PageRoot` bootstrap + `MemoryPool` + O(1)
//! `SlotTable` object directory.

use std::any::TypeId;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::marker::PhantomData;
use std::pin::Pin;
use std::ptr::NonNull;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use crate::Error;
use crate::backend::{RawOwned, StagedRawOwned, dangling_aligned_ptr};
use crate::dependency::{GraphEngine, MAX_GROUP_DESTROY};
use crate::identity::{Instance, InstanceId};
use crate::memory::{ExtentLocation, MemoryPool};
use crate::resource::PageRoot;
use crate::slab::{SlotKey, SlotTable};
use crate::stream::{StreamEngine, StreamId};

pub(crate) type DropFn = unsafe fn(NonNull<u8>);

mod typed_bridge {
    #![allow(unsafe_code)]

    use std::ops::{Deref, DerefMut};
    use std::pin::Pin;
    use std::ptr::NonNull;

    use super::{ReadLease, WriteLease};
    use crate::backend::{slot_drop_in_place, slot_init, slot_move, slot_read, slot_write};

    pub(super) unsafe fn drop_erased<T>(ptr: NonNull<u8>) {
        // SAFETY: caller guarantees `ptr` holds an initialized `T` owned
        // exclusively by this single `Destroying` transition.
        unsafe { slot_drop_in_place::<T>(ptr) };
    }

    pub(super) unsafe fn move_erased<T>(src: NonNull<u8>, dst: NonNull<u8>) {
        // SAFETY: caller guarantees `T: Unpin`, non-overlapping aligned `src`/`dst`,
        // initialized `src`, writable `dst`, and ownership transfer.
        unsafe { slot_move::<T>(src, dst) };
    }

    pub(super) fn invoke_move(
        move_fn: unsafe fn(NonNull<u8>, NonNull<u8>),
        src: NonNull<u8>,
        dst: NonNull<u8>,
    ) {
        // SAFETY: caller validated `T: Unpin`, disjointness (`src` != `dst`,
        // non-overlapping extents), alignment, initialized `src`, and writable `dst`.
        unsafe { move_fn(src, dst) };
    }

    pub(super) fn invoke_drop_catch_unwind(
        drop_fn: unsafe fn(NonNull<u8>),
        ptr: NonNull<u8>,
    ) -> std::thread::Result<()> {
        // SAFETY: caller transitioned slot `Alive -> Destroying` with exclusive
        // ownership and calls `drop_fn` at most once outside internal locks.
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| unsafe {
            drop_fn(ptr);
        }))
    }

    pub(super) fn init_value<T>(ptr: NonNull<u8>, value: T) {
        // SAFETY: caller guarantees `ptr` is uniquely owned, aligned for `T`,
        // and uninitialized (or aligned dangling for ZST `T`).
        unsafe { slot_init::<T>(ptr, value) };
    }

    impl<T: 'static> ReadLease<'_, T> {
        /// Returns a pinned shared reference to the leased value.
        pub fn as_pin(&self) -> Pin<&T> {
            // SAFETY: if `!Unpin`, the object was inserted pinned and cannot move
            // until destroyed; if `Unpin`, `Pin::new` is trivially sound.
            unsafe { Pin::new_unchecked(&**self) }
        }
    }

    impl<T: 'static> Deref for ReadLease<'_, T> {
        type Target = T;

        fn deref(&self) -> &Self::Target {
            // SAFETY: `ReadLease` keeps `active_readers >= 1` and page backing alive
            // for `'a`, preventing any mutable borrow, move, or drop.
            unsafe { slot_read::<T>(self.ptr) }
        }
    }

    impl<T: 'static> WriteLease<'_, T> {
        /// Returns a pinned mutable reference (`Pin<&mut T>`).
        pub fn as_pin_mut(&mut self) -> Pin<&mut T> {
            // SAFETY: `WriteLease` holds exclusive access and `!Unpin` values are
            // permanently pinned at `self.ptr` until `drop_in_place` in `destroy`.
            unsafe { Pin::new_unchecked(slot_write::<T>(self.ptr)) }
        }

        /// Returns a pinned shared reference (`Pin<&T>`).
        pub fn as_pin(&self) -> Pin<&T> {
            // SAFETY: object is pinned until destroyed (or `T: Unpin`).
            unsafe { Pin::new_unchecked(&**self) }
        }
    }

    impl<T: 'static> Deref for WriteLease<'_, T> {
        type Target = T;

        fn deref(&self) -> &Self::Target {
            // SAFETY: `WriteLease` holds exclusive access for `'a` and `&self`
            // prevents overlapping mutable projections while this `&T` lives.
            unsafe { slot_read::<T>(self.ptr) }
        }
    }

    impl<T: Unpin + 'static> DerefMut for WriteLease<'_, T> {
        fn deref_mut(&mut self) -> &mut Self::Target {
            // SAFETY: `T: Unpin` and `WriteLease` holds exclusive access for `'a`.
            unsafe { slot_write::<T>(self.ptr) }
        }
    }
}

/// Configuration for a PACE instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Config {
    limit: usize,
    page_size: usize,
    max_alignment: usize,
    workers: usize,
    warm_pages: usize,
}

impl Config {
    /// Creates a configuration with hard capacity `limit` (in bytes), default
    /// native page size `4096`, default max page alignment `64`, and auto
    /// worker limit (`0` = bounded by hardware parallelism).
    pub const fn new(limit: usize) -> Self {
        Self {
            limit,
            page_size: 4096,
            max_alignment: 64,
            workers: 0,
            warm_pages: 0,
        }
    }

    /// Sets the page size in bytes.
    pub const fn with_page_size(mut self, page_size: usize) -> Self {
        self.page_size = page_size;
        self
    }

    /// Sets the maximum supported object alignment in bytes.
    pub const fn with_max_alignment(mut self, max_alignment: usize) -> Self {
        self.max_alignment = max_alignment;
        self
    }

    /// Sets the worker-count hint (`0` = auto bounded by hardware parallelism; shared roots only).
    pub const fn with_workers(mut self, workers: usize) -> Self {
        self.workers = workers;
        self
    }

    /// Sets how many empty pages are retained warm for reuse after release.
    pub const fn with_warm_pages(mut self, warm_pages: usize) -> Self {
        self.warm_pages = warm_pages;
        self
    }

    /// Returns the configured hard capacity limit `L` in bytes.
    pub const fn limit(&self) -> usize {
        self.limit
    }

    /// Returns the configured page size in bytes.
    pub const fn page_size(&self) -> usize {
        self.page_size
    }

    /// Returns the configured maximum object alignment in bytes.
    pub const fn max_alignment(&self) -> usize {
        self.max_alignment
    }

    /// Returns the configured worker-count hint.
    pub const fn workers(&self) -> usize {
        self.workers
    }

    /// Returns the configured warm-page retention count.
    pub const fn warm_pages(&self) -> usize {
        self.warm_pages
    }
}

/// Summary returned by `LocalPace::compact`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CompactionReport {
    /// Number of objects whose extent was moved and published.
    pub moved_objects: usize,
    /// Number of pages fully released back to unassigned capacity.
    pub reclaimed_pages: usize,
    /// Number of candidate objects skipped because they were busy.
    pub skipped_busy: usize,
}

/// Budget accounting snapshot for a PACE root (`U + C + R + A = L`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BudgetStats {
    /// Configured hard capacity limit `L` in bytes.
    pub limit: usize,
    /// Currently charged bytes (backing, metadata, staging, retained quarantine).
    pub charged: usize,
    /// Unspent local credit across all shards.
    pub credits: usize,
    /// Bytes reserved by accepted but not yet charged work.
    pub reserved: usize,
    /// Bytes available for new allocation (`U` in `U + C + R + A = L`).
    pub available: usize,
    /// Backend diagnostic sampled separately from the coherent ledger fields.
    pub outstanding: usize,
    /// Backend high-water mark sampled separately from the coherent ledger fields.
    pub peak: usize,
    /// Inline bootstrap size of the root value in bytes; outside the charged limit.
    pub bootstrap_bytes: usize,
}

/// Public lifecycle phase of a PACE root.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LifecyclePhase {
    /// Accepting new work.
    Active,
    /// Admission closed; only authorized cleanup and finishing accepted work may proceed.
    Closing,
    /// All obligations drained and storage released.
    Closed,
}

/// Phase-aware failure-isolation and retention diagnostic snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RootDiagnostics {
    /// Current lifecycle phase of the root.
    pub phase: LifecyclePhase,
    /// Number of live (non-retired) objects.
    pub live_objects: usize,
    /// Number of objects in `BlockedByDependency` state.
    pub blocked_objects: usize,
    /// Number of quarantined objects (panicked destructor or uncertain payload).
    pub quarantined_objects: usize,
    /// Number of objects quarantined for uncertain payload ownership.
    pub uncertain_objects: usize,
    /// Number of pages containing quarantined extents.
    pub quarantined_pages: usize,
    /// Number of currently active leases.
    pub active_leases: usize,
    /// Number of live coordination requests (shared roots).
    pub live_requests: usize,
    /// Number of live streams.
    pub live_streams: usize,
    /// Number of dependency edges.
    pub live_dependencies: usize,
    /// Currently charged bytes retained by the root.
    pub retained_charged_bytes: usize,
}

/// Error returned when `insert` fails before publication, preserving the caller's `value`.
pub struct InsertError<T> {
    /// The failure that prevented insertion.
    pub error: Error,
    /// The caller's value, returned intact.
    pub value: T,
}

impl<T> fmt::Debug for InsertError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InsertError")
            .field("error", &self.error)
            .finish_non_exhaustive()
    }
}

impl<T> fmt::Display for InsertError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "insert failed: {}", self.error)
    }
}

impl<T> std::error::Error for InsertError<T> {}

/// Error returned when consuming `try_close` cannot complete due to active
/// leases or quarantined state; returns the root intact.
pub struct CloseError<R> {
    /// Why closing could not complete.
    pub error: Error,
    /// The root, returned intact for retry.
    pub root: R,
}

impl<R> fmt::Debug for CloseError<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CloseError")
            .field("error", &self.error)
            .finish_non_exhaustive()
    }
}

impl<R> fmt::Display for CloseError<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "close incomplete: {}", self.error)
    }
}

impl<R> std::error::Error for CloseError<R> {}

/// Error returned when consuming mode conversion (`try_into_shared` /
/// `try_into_local`) fails, returning the original root intact.
pub struct ConvertError<R> {
    /// Why conversion could not complete.
    pub error: Error,
    /// The original root, returned intact.
    pub root: R,
}

impl<R> fmt::Debug for ConvertError<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConvertError")
            .field("error", &self.error)
            .finish_non_exhaustive()
    }
}

impl<R> fmt::Display for ConvertError<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "mode conversion failed: {}", self.error)
    }
}

impl<R> std::error::Error for ConvertError<R> {}

/// Non-owning, copyable, invariant generational handle to a typed object in PACE.
pub struct Handle<T: 'static> {
    pub(crate) instance: InstanceId,
    pub(crate) slot: SlotKey,
    _marker: PhantomData<fn(T) -> T>,
}

/// Type-erased copyable object handle preserving instance, slot, generation,
/// and expected `TypeId` for heterogeneous operations such as `add_dependency`
/// and `group_destroy`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AnyHandle {
    pub(crate) instance: InstanceId,
    pub(crate) slot: SlotKey,
    pub(crate) type_id: TypeId,
}

impl<T: 'static> From<Handle<T>> for AnyHandle {
    fn from(h: Handle<T>) -> Self {
        Self {
            instance: h.instance,
            slot: h.slot,
            type_id: TypeId::of::<T>(),
        }
    }
}

impl<T: 'static> Handle<T> {
    pub(crate) fn from_parts(instance: InstanceId, slot: SlotKey) -> Self {
        Self {
            instance,
            slot,
            _marker: PhantomData,
        }
    }

    /// Converts this typed handle into a heterogeneous `AnyHandle` carrying its `TypeId`.
    pub fn any(self) -> AnyHandle {
        AnyHandle::from(self)
    }
}

impl<T: 'static> Copy for Handle<T> {}

impl<T: 'static> Clone for Handle<T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T: 'static> PartialEq for Handle<T> {
    fn eq(&self, other: &Self) -> bool {
        self.instance == other.instance && self.slot == other.slot
    }
}

impl<T: 'static> Eq for Handle<T> {}

impl<T: 'static> Hash for Handle<T> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.instance.hash(state);
        self.slot.index.hash(state);
        self.slot.generation.hash(state);
    }
}

impl<T: 'static> fmt::Debug for Handle<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Handle")
            .field("instance", &self.instance.raw())
            .field("index", &self.slot.index)
            .field("generation", &self.slot.generation)
            .finish()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum QuarantineReason {
    DestructorPanicked,
    UncertainPayload,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ObjectState {
    Alive,
    BlockedByDependency,
    Destroying,
    Quarantined(QuarantineReason),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DestroyOutcome {
    Completed,
    Panicked,
    BlockedByDependency,
    UncertainPayload,
}

pub(crate) const READERS_MASK: u64 = 0xF_FFFF;
pub(crate) const WRITER_ACTIVE_BIT: u64 = 1 << 20;
pub(crate) const PENDING_WRITERS_MASK: u64 = 0xFFFF << 21;
pub(crate) const PENDING_WRITER_ONE: u64 = 1 << 21;
pub(crate) const SLOW_QUEUE_BIT: u64 = 1 << 37;
pub(crate) const DESTROYING_BIT: u64 = 1 << 38;
pub(crate) const QUARANTINED_BIT: u64 = 1 << 39;
pub(crate) const BLOCKED_DEP_BIT: u64 = 1 << 40;

pub(crate) struct ObjectSlot {
    pub(crate) type_id: TypeId,
    pub(crate) size: usize,
    pub(crate) align: usize,
    pub(crate) movable: bool,
    pub(crate) shareable: bool,
    pub(crate) state: ObjectState,
    pub(crate) fast_word: AtomicU64,
    pub(crate) extent: Option<ExtentLocation>,
    pub(crate) graph_node: Option<SlotKey>,
    pub(crate) ptr: NonNull<u8>,
    pub(crate) drop_fn: unsafe fn(NonNull<u8>),
    pub(crate) move_fn: Option<unsafe fn(NonNull<u8>, NonNull<u8>)>,
}

impl ObjectSlot {
    pub(crate) fn physical_permission_available(&self, write: bool) -> bool {
        let word = self.fast_word.load(Ordering::SeqCst);
        self.state == ObjectState::Alive
            && word & (WRITER_ACTIVE_BIT | DESTROYING_BIT | BLOCKED_DEP_BIT | QUARANTINED_BIT) == 0
            && if write {
                word & READERS_MASK == 0
            } else {
                word & READERS_MASK < READERS_MASK
            }
    }

    pub(crate) fn active_readers(&self) -> usize {
        (self.fast_word.load(Ordering::SeqCst) & READERS_MASK) as usize
    }

    pub(crate) fn active_writer(&self) -> bool {
        (self.fast_word.load(Ordering::SeqCst) & WRITER_ACTIVE_BIT) != 0
    }

    pub(crate) fn try_fast_acquire_read(&self) -> Result<bool, Error> {
        loop {
            let w = self.fast_word.load(Ordering::SeqCst);
            if w & QUARANTINED_BIT != 0 {
                return Err(Error::Quarantined);
            }
            if w & BLOCKED_DEP_BIT != 0 {
                return Err(Error::DependencyFailed);
            }
            if w & DESTROYING_BIT != 0 {
                return Err(Error::Conflict);
            }
            if w & (WRITER_ACTIVE_BIT | PENDING_WRITERS_MASK | SLOW_QUEUE_BIT) != 0 {
                return Ok(false);
            }
            if (w & READERS_MASK) >= READERS_MASK {
                return Err(Error::Conflict);
            }
            if self
                .fast_word
                .compare_exchange_weak(w, w + 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return Ok(true);
            }
        }
    }

    pub(crate) fn try_fast_acquire_write(&self) -> Result<bool, Error> {
        loop {
            let w = self.fast_word.load(Ordering::SeqCst);
            if w & QUARANTINED_BIT != 0 {
                return Err(Error::Quarantined);
            }
            if w & BLOCKED_DEP_BIT != 0 {
                return Err(Error::DependencyFailed);
            }
            if w & DESTROYING_BIT != 0 {
                return Err(Error::Conflict);
            }
            if w & (READERS_MASK | WRITER_ACTIVE_BIT | PENDING_WRITERS_MASK | SLOW_QUEUE_BIT) != 0 {
                return Ok(false);
            }
            if self
                .fast_word
                .compare_exchange_weak(w, w | WRITER_ACTIVE_BIT, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return Ok(true);
            }
        }
    }

    pub(crate) fn slow_acquire_read(&self) -> Result<(), Error> {
        loop {
            let w = self.fast_word.load(Ordering::SeqCst);
            if (w & QUARANTINED_BIT) != 0 {
                return Err(Error::Quarantined);
            }
            if (w & BLOCKED_DEP_BIT) != 0 {
                return Err(Error::DependencyFailed);
            }
            if (w & DESTROYING_BIT) != 0
                || (w & READERS_MASK) >= READERS_MASK
                || (w & WRITER_ACTIVE_BIT) != 0
            {
                return Err(Error::Conflict);
            }
            if self
                .fast_word
                .compare_exchange_weak(w, w + 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return Ok(());
            }
        }
    }

    pub(crate) fn slow_acquire_write(&self) -> Result<(), Error> {
        loop {
            let w = self.fast_word.load(Ordering::SeqCst);
            if (w & QUARANTINED_BIT) != 0 {
                return Err(Error::Quarantined);
            }
            if (w & BLOCKED_DEP_BIT) != 0 {
                return Err(Error::DependencyFailed);
            }
            if (w & (READERS_MASK | WRITER_ACTIVE_BIT | DESTROYING_BIT)) != 0 {
                return Err(Error::Conflict);
            }
            if self
                .fast_word
                .compare_exchange_weak(w, w | WRITER_ACTIVE_BIT, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return Ok(());
            }
        }
    }

    pub(crate) fn release_read_word(&self) -> bool {
        let prev = self
            .fast_word
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |w| {
                (w & READERS_MASK != 0).then(|| w - 1)
            })
            .expect("read lease underflow");
        (prev & (SLOW_QUEUE_BIT | PENDING_WRITERS_MASK)) != 0
    }

    pub(crate) fn release_write_word(&self) -> bool {
        loop {
            let w = self.fast_word.load(Ordering::SeqCst);
            assert!((w & WRITER_ACTIVE_BIT) != 0, "write lease underflow");
            let next = w & !WRITER_ACTIVE_BIT;
            if self
                .fast_word
                .compare_exchange_weak(w, next, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return (next & (SLOW_QUEUE_BIT | PENDING_WRITERS_MASK)) != 0;
            }
        }
    }

    pub(crate) fn set_slow_queue_and_pending_writer(&self, is_write: bool) -> Result<(), Error> {
        let add = if is_write { PENDING_WRITER_ONE } else { 0 };
        loop {
            let w = self.fast_word.load(Ordering::SeqCst);
            if is_write && w & PENDING_WRITERS_MASK == PENDING_WRITERS_MASK {
                return Err(Error::Conflict);
            }
            let next = (w | SLOW_QUEUE_BIT) + add;
            if self
                .fast_word
                .compare_exchange_weak(w, next, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return Ok(());
            }
        }
    }

    pub(crate) fn clear_pending_writer(&self, is_write: bool) {
        if !is_write {
            return;
        }
        loop {
            let w = self.fast_word.load(Ordering::SeqCst);
            if (w & PENDING_WRITERS_MASK) == 0 {
                return;
            }
            let next = w - PENDING_WRITER_ONE;
            if self
                .fast_word
                .compare_exchange_weak(w, next, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return;
            }
        }
    }

    pub(crate) fn reconcile_pending_writers(&self, count: usize, queue_live: bool) {
        assert!(count <= (PENDING_WRITERS_MASK / PENDING_WRITER_ONE) as usize);
        loop {
            let word = self.fast_word.load(Ordering::SeqCst);
            let mut next = (word & !PENDING_WRITERS_MASK) | (count as u64 * PENDING_WRITER_ONE);
            if queue_live {
                next |= SLOW_QUEUE_BIT;
            } else {
                next &= !SLOW_QUEUE_BIT;
            }
            if self
                .fast_word
                .compare_exchange_weak(word, next, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return;
            }
        }
    }

    pub(crate) fn clear_slow_queue_if_idle(&self) {
        loop {
            let w = self.fast_word.load(Ordering::SeqCst);
            if (w & PENDING_WRITERS_MASK) != 0 || (w & SLOW_QUEUE_BIT) == 0 {
                return;
            }
            if self
                .fast_word
                .compare_exchange_weak(w, w & !SLOW_QUEUE_BIT, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return;
            }
        }
    }

    pub(crate) fn mark_destroying(&self) {
        loop {
            let w = self.fast_word.load(Ordering::SeqCst);
            let next = (w & !BLOCKED_DEP_BIT) | DESTROYING_BIT;
            if self
                .fast_word
                .compare_exchange_weak(w, next, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return;
            }
        }
    }

    pub(crate) fn mark_quarantined(&self) {
        loop {
            let w = self.fast_word.load(Ordering::SeqCst);
            let next = (w & !DESTROYING_BIT) | QUARANTINED_BIT;
            if self
                .fast_word
                .compare_exchange_weak(w, next, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return;
            }
        }
    }

    pub(crate) fn mark_blocked_by_dependency(&self) {
        loop {
            let w = self.fast_word.load(Ordering::SeqCst);
            let next = (w & !DESTROYING_BIT) | BLOCKED_DEP_BIT;
            if self
                .fast_word
                .compare_exchange_weak(w, next, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return;
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RootPhase {
    Active,
    Closing,
    Closed,
}

impl From<RootPhase> for LifecyclePhase {
    fn from(p: RootPhase) -> Self {
        match p {
            RootPhase::Active => LifecyclePhase::Active,
            RootPhase::Closing => LifecyclePhase::Closing,
            RootPhase::Closed => LifecyclePhase::Closed,
        }
    }
}

pub(crate) struct EngineCore {
    pub(crate) phase: RootPhase,
    pub(crate) memory: MemoryPool,
    pub(crate) objects: SlotTable<RawOwned<ObjectSlot>>,
    pub(crate) streams: StreamEngine,
    pub(crate) graph: GraphEngine,
    pub(crate) zst_active_leases: AtomicUsize,
    pub(crate) quarantined_objects: usize,
    pub(crate) blocked_objects: usize,
    pub(crate) uncertain_objects: usize,
}

impl EngineCore {
    pub(crate) fn new(page_size: usize, max_alignment: usize) -> Self {
        Self {
            phase: RootPhase::Active,
            memory: MemoryPool::new(page_size, max_alignment),
            objects: SlotTable::new(),
            streams: StreamEngine::new(),
            graph: GraphEngine::new(),
            zst_active_leases: AtomicUsize::new(0),
            quarantined_objects: 0,
            blocked_objects: 0,
            uncertain_objects: 0,
        }
    }

    pub(crate) fn insert_with_flags<T: 'static>(
        &mut self,
        root: &PageRoot,
        instance: InstanceId,
        value: T,
        movable: bool,
        shareable: bool,
    ) -> Result<Handle<T>, InsertError<T>> {
        if self.phase != RootPhase::Active {
            return Err(InsertError {
                error: Error::Closed,
                value,
            });
        }

        let size = std::mem::size_of::<T>();
        let align = std::mem::align_of::<T>();

        let mut staged_dir = match self.objects.prepare(root, 1) {
            Ok(s) => s,
            Err(error) => return Err(InsertError { error, value }),
        };

        let extent = if size == 0 {
            None
        } else {
            match self.memory.allocate(root, size, align, movable) {
                Ok(loc) => Some(loc),
                Err(error) => return Err(InsertError { error, value }),
            }
        };

        let ptr = match extent {
            Some(loc) => loc.ptr,
            None => dangling_aligned_ptr::<T>(),
        };

        let obj_slot = ObjectSlot {
            type_id: TypeId::of::<T>(),
            size,
            align,
            movable,
            shareable,
            state: ObjectState::Alive,
            fast_word: AtomicU64::new(0),
            extent,
            graph_node: None,
            ptr,
            drop_fn: typed_bridge::drop_erased::<T>,
            move_fn: if movable {
                Some(typed_bridge::move_erased::<T>)
            } else {
                None
            },
        };

        let staged_slot = match StagedRawOwned::allocate(root, obj_slot) {
            Ok(s) => s,
            Err((error, _)) => {
                if let Some(loc) = extent {
                    let _ = self.memory.release(root, loc);
                }
                return Err(InsertError { error, value });
            }
        };

        let slot_key = self
            .objects
            .commit_one(&mut staged_dir, staged_slot.commit());
        typed_bridge::init_value::<T>(ptr, value);

        Ok(Handle::from_parts(instance, slot_key))
    }

    pub(crate) fn validate_handle<T: 'static>(
        &self,
        instance: InstanceId,
        h: Handle<T>,
    ) -> Result<(), Error> {
        if self.phase != RootPhase::Active {
            return Err(Error::Closed);
        }
        if h.instance == InstanceId::unset() {
            return Err(Error::InvalidInstance);
        }
        if h.instance != instance {
            return Err(Error::CrossInstance);
        }
        Ok(())
    }

    pub(crate) fn lookup_alive(
        &self,
        slot: SlotKey,
        expected_type: TypeId,
    ) -> Result<&ObjectSlot, Error> {
        let obj = self.objects.get(slot).ok_or(Error::StaleGeneration)?.get();
        if obj.type_id != expected_type {
            return Err(Error::WrongType);
        }
        match obj.state {
            ObjectState::Alive => Ok(obj),
            ObjectState::BlockedByDependency => Err(Error::DependencyFailed),
            ObjectState::Destroying => Err(Error::Conflict),
            ObjectState::Quarantined(_) => Err(Error::Quarantined),
        }
    }

    pub(crate) fn lookup_alive_mut(
        &mut self,
        slot: SlotKey,
        expected_type: TypeId,
    ) -> Result<&mut ObjectSlot, Error> {
        let obj = self
            .objects
            .get_mut(slot)
            .ok_or(Error::StaleGeneration)?
            .get_mut();
        if obj.type_id != expected_type {
            return Err(Error::WrongType);
        }
        match obj.state {
            ObjectState::Alive => Ok(obj),
            ObjectState::BlockedByDependency => Err(Error::DependencyFailed),
            ObjectState::Destroying => Err(Error::Conflict),
            ObjectState::Quarantined(_) => Err(Error::Quarantined),
        }
    }

    pub(crate) fn acquire_read<T: 'static>(
        &mut self,
        instance: InstanceId,
        h: Handle<T>,
    ) -> Result<NonNull<u8>, Error> {
        self.validate_handle(instance, h)?;
        let (ptr, extent_page) = {
            let obj = self.lookup_alive(h.slot, TypeId::of::<T>())?;
            obj.slow_acquire_read()?;
            (obj.ptr, obj.extent.map(|e| e.page_slot))
        };
        if let Some(page_slot) = extent_page {
            assert!(self.memory.increment_lease(page_slot));
        } else {
            self.zst_active_leases.fetch_add(1, Ordering::SeqCst);
        }
        Ok(ptr)
    }

    pub(crate) fn acquire_write<T: 'static>(
        &mut self,
        instance: InstanceId,
        h: Handle<T>,
    ) -> Result<NonNull<u8>, Error> {
        self.validate_handle(instance, h)?;
        let (ptr, extent_page) = {
            let obj = self.lookup_alive(h.slot, TypeId::of::<T>())?;
            obj.slow_acquire_write()?;
            (obj.ptr, obj.extent.map(|e| e.page_slot))
        };
        if let Some(page_slot) = extent_page {
            assert!(self.memory.increment_lease(page_slot));
        } else {
            self.zst_active_leases.fetch_add(1, Ordering::SeqCst);
        }
        Ok(ptr)
    }

    pub(crate) fn acquire_read_shared<T: 'static>(
        &self,
        instance: InstanceId,
        h: Handle<T>,
    ) -> Result<NonNull<u8>, Error> {
        self.validate_handle(instance, h)?;
        let obj = self.lookup_alive(h.slot, TypeId::of::<T>())?;
        obj.slow_acquire_read()?;
        if let Some(ext) = obj.extent {
            assert!(self.memory.increment_lease(ext.page_slot));
        } else {
            self.zst_active_leases.fetch_add(1, Ordering::SeqCst);
        }
        Ok(obj.ptr)
    }

    pub(crate) fn acquire_write_shared<T: 'static>(
        &self,
        instance: InstanceId,
        h: Handle<T>,
    ) -> Result<NonNull<u8>, Error> {
        self.validate_handle(instance, h)?;
        let obj = self.lookup_alive(h.slot, TypeId::of::<T>())?;
        obj.slow_acquire_write()?;
        if let Some(ext) = obj.extent {
            assert!(self.memory.increment_lease(ext.page_slot));
        } else {
            self.zst_active_leases.fetch_add(1, Ordering::SeqCst);
        }
        Ok(obj.ptr)
    }

    pub(crate) fn release_read(&mut self, root: &PageRoot, slot: SlotKey) {
        let page_slot = if let Some(entry) = self.objects.get_mut(slot) {
            let obj = entry.get_mut();
            let _ = obj.release_read_word();
            obj.extent.map(|e| e.page_slot)
        } else {
            return;
        };
        if let Some(ps) = page_slot {
            self.memory.decrement_lease(root, ps);
        } else {
            self.zst_active_leases.fetch_sub(1, Ordering::SeqCst);
        }
    }

    pub(crate) fn release_write(&mut self, root: &PageRoot, slot: SlotKey) {
        let page_slot = if let Some(entry) = self.objects.get_mut(slot) {
            let obj = entry.get_mut();
            let _ = obj.release_write_word();
            obj.extent.map(|e| e.page_slot)
        } else {
            return;
        };
        if let Some(ps) = page_slot {
            self.memory.decrement_lease(root, ps);
        } else {
            self.zst_active_leases.fetch_sub(1, Ordering::SeqCst);
        }
    }

    pub(crate) fn begin_destroy<T: 'static>(
        &mut self,
        instance: InstanceId,
        h: Handle<T>,
    ) -> Result<(NonNull<u8>, DropFn), Error> {
        self.validate_handle(instance, h)?;
        let (was_blocked, graph_node) = {
            let obj = self
                .objects
                .get(h.slot)
                .ok_or(Error::StaleGeneration)?
                .get();
            if obj.type_id != TypeId::of::<T>() {
                return Err(Error::WrongType);
            }
            match obj.state {
                ObjectState::Alive => {}
                ObjectState::BlockedByDependency => {}
                ObjectState::Destroying => return Err(Error::Conflict),
                ObjectState::Quarantined(_) => return Err(Error::Quarantined),
            }
            if obj.active_readers() > 0 || obj.active_writer() {
                return Err(Error::Conflict);
            }
            (
                obj.state == ObjectState::BlockedByDependency,
                obj.graph_node,
            )
        };
        if self.graph.in_degree(graph_node) > 0 {
            return Err(Error::DependencyFailed);
        }
        if was_blocked {
            self.blocked_objects = self.blocked_objects.saturating_sub(1);
        }
        self.graph.mark_destroying(graph_node);
        let obj = self.objects.get_mut(h.slot).expect("slot exists").get_mut();
        obj.state = ObjectState::Destroying;
        obj.mark_destroying();
        Ok((obj.ptr, obj.drop_fn))
    }

    pub(crate) fn finish_destroy(
        &mut self,
        root: &PageRoot,
        slot: SlotKey,
        outcome: DestroyOutcome,
    ) -> Result<(), Error> {
        self.finish_destroy_with_ready(root, slot, outcome, |_| {})
    }

    pub(crate) fn finish_destroy_with_ready(
        &mut self,
        root: &PageRoot,
        slot: SlotKey,
        outcome: DestroyOutcome,
        ready: impl FnMut(SlotKey),
    ) -> Result<(), Error> {
        match outcome {
            DestroyOutcome::BlockedByDependency => {
                let gn = if let Some(entry) = self.objects.get_mut(slot) {
                    let obj = entry.get_mut();
                    if obj.state != ObjectState::BlockedByDependency {
                        self.blocked_objects += 1;
                    }
                    obj.state = ObjectState::BlockedByDependency;
                    obj.mark_blocked_by_dependency();
                    obj.graph_node
                } else {
                    None
                };
                self.graph.unmark_destroying(gn);
                return Err(Error::DependencyFailed);
            }
            DestroyOutcome::Panicked | DestroyOutcome::UncertainPayload => {
                let reason = if outcome == DestroyOutcome::UncertainPayload {
                    QuarantineReason::UncertainPayload
                } else {
                    QuarantineReason::DestructorPanicked
                };
                let page_slot = if let Some(entry) = self.objects.get_mut(slot) {
                    let obj = entry.get_mut();
                    if !matches!(obj.state, ObjectState::Quarantined(_)) {
                        self.quarantined_objects += 1;
                        if reason == QuarantineReason::UncertainPayload {
                            self.uncertain_objects += 1;
                        }
                    }
                    obj.state = ObjectState::Quarantined(reason);
                    obj.mark_quarantined();
                    obj.extent.map(|e| e.page_slot)
                } else {
                    None
                };
                if let Some(ps) = page_slot {
                    self.memory.mark_quarantined(ps);
                }
                return Err(Error::Quarantined);
            }
            DestroyOutcome::Completed => {}
        }
        let (extent, graph_node) = if let Some(raw_slot) = self.objects.remove(slot) {
            let ext = raw_slot.get().extent;
            let gn = raw_slot.get().graph_node;
            raw_slot.drop_and_free(root.backend(), root.ledger());
            (ext, gn)
        } else {
            (None, None)
        };
        // Remove outgoing dependency edges only after destructor succeeded.
        self.graph.finish_destroy_node(root, graph_node, ready);
        if let Some(loc) = extent {
            self.memory.release(root, loc)?;
        }
        if self.objects.len() == 0 {
            self.objects.teardown(root);
        }
        Ok(())
    }

    pub(crate) fn validate_any_handle(
        &self,
        instance: InstanceId,
        h: AnyHandle,
    ) -> Result<(), Error> {
        if self.phase != RootPhase::Active {
            return Err(Error::Closed);
        }
        if h.instance == InstanceId::unset() {
            return Err(Error::InvalidInstance);
        }
        if h.instance != instance {
            return Err(Error::CrossInstance);
        }
        Ok(())
    }

    pub(crate) fn add_object_dependency(
        &mut self,
        root: &PageRoot,
        instance: InstanceId,
        dependent: AnyHandle,
        dependency: AnyHandle,
    ) -> Result<(), Error> {
        self.validate_any_handle(instance, dependent)?;
        self.validate_any_handle(instance, dependency)?;
        let gn_from = self
            .lookup_alive(dependent.slot, dependent.type_id)?
            .graph_node;
        let gn_to = self
            .lookup_alive(dependency.slot, dependency.type_id)?
            .graph_node;
        let (new_from, new_to) =
            self.graph
                .add_edge(root, dependent.slot, gn_from, dependency.slot, gn_to)?;
        self.objects
            .get_mut(dependent.slot)
            .expect("from slot exists")
            .get_mut()
            .graph_node = Some(new_from);
        self.objects
            .get_mut(dependency.slot)
            .expect("to slot exists")
            .get_mut()
            .graph_node = Some(new_to);
        Ok(())
    }

    pub(crate) fn remove_object_dependency(
        &mut self,
        root: &PageRoot,
        instance: InstanceId,
        dependent: AnyHandle,
        dependency: AnyHandle,
    ) -> Result<(), Error> {
        if self.phase == RootPhase::Closed {
            return Err(Error::Closed);
        }
        if dependent.instance == InstanceId::unset() || dependency.instance == InstanceId::unset() {
            return Err(Error::InvalidInstance);
        }
        if dependent.instance != instance || dependency.instance != instance {
            return Err(Error::CrossInstance);
        }
        let gn_from = self
            .lookup_alive(dependent.slot, dependent.type_id)?
            .graph_node;
        let gn_to = self
            .lookup_alive(dependency.slot, dependency.type_id)?
            .graph_node;
        let (clear_from, clear_to) = self.graph.remove_edge(root, gn_from, gn_to)?;
        if clear_from && let Some(o) = self.objects.get_mut(dependent.slot) {
            o.get_mut().graph_node = None;
        }
        if clear_to && let Some(o) = self.objects.get_mut(dependency.slot) {
            o.get_mut().graph_node = None;
        }
        Ok(())
    }

    /// Validates, plans Kahn topological waves, and atomically marks every object
    /// in `items` `Destroying` before any destructor executes.
    pub(crate) fn prepare_group_destroy(
        &mut self,
        instance: InstanceId,
        items: &[AnyHandle],
    ) -> Result<crate::dependency::GroupDestroyPlan, Error> {
        if self.phase != RootPhase::Active {
            return Err(Error::Closed);
        }
        if items.len() > MAX_GROUP_DESTROY {
            return Err(Error::LayoutInvalid {
                detail: "group_destroy exceeds bounded limit of 64",
            });
        }
        let mut group_nodes: [Option<SlotKey>; MAX_GROUP_DESTROY] = [None; MAX_GROUP_DESTROY];
        for (i, &h) in items.iter().enumerate() {
            self.validate_any_handle(instance, h)?;
            if items[..i].iter().any(|prev| prev.slot == h.slot) {
                return Err(Error::LayoutInvalid {
                    detail: "duplicate handle in group_destroy",
                });
            }
            let obj = self.lookup_alive(h.slot, h.type_id)?;
            if obj.active_readers() > 0 || obj.active_writer() {
                return Err(Error::Conflict);
            }
            group_nodes[i] = obj.graph_node;
        }

        let plan = self
            .graph
            .plan_acyclic_group_waves(&group_nodes, items.len())?;

        // All checks passed: mark every group member Destroying atomically.
        for &h in items {
            let gn = {
                let obj = self
                    .objects
                    .get_mut(h.slot)
                    .expect("validated group slot exists")
                    .get_mut();
                obj.state = ObjectState::Destroying;
                obj.mark_destroying();
                obj.graph_node
            };
            self.graph.mark_destroying(gn);
        }
        Ok(plan)
    }

    pub(crate) fn relocate<T: 'static>(
        &mut self,
        root: &PageRoot,
        instance: InstanceId,
        h: Handle<T>,
    ) -> Result<(), Error> {
        self.validate_handle(instance, h)?;
        let (src_loc, size, align, move_fn) = {
            let obj = self.lookup_alive_mut(h.slot, TypeId::of::<T>())?;
            if !obj.movable {
                return Err(Error::NotMovable);
            }
            if obj.active_readers() > 0 || obj.active_writer() {
                return Err(Error::Conflict);
            }
            let Some(loc) = obj.extent else {
                return Ok(());
            };
            let move_fn = obj.move_fn.expect("movable object has move_fn");
            (loc, obj.size, obj.align, move_fn)
        };

        let dst_loc = self
            .memory
            .allocate_relocation_target(root, src_loc, size, align, true)?;
        typed_bridge::invoke_move(move_fn, src_loc.ptr, dst_loc.ptr);

        {
            let obj = self
                .objects
                .get_mut(h.slot)
                .expect("validated object slot exists")
                .get_mut();
            obj.extent = Some(dst_loc);
            obj.ptr = dst_loc.ptr;
        }
        self.memory.release(root, src_loc)?;
        Ok(())
    }

    pub(crate) fn compact(&mut self, root: &PageRoot) -> Result<CompactionReport, Error> {
        if self.phase != RootPhase::Active {
            return Err(Error::Closed);
        }
        let mut report = CompactionReport::default();
        let mut cursor = 0usize;
        while let Some((idx, slot_key)) = self.objects.find_next_from(cursor, &|s| {
            let o = s.get();
            o.state == ObjectState::Alive && o.movable && o.extent.is_some()
        }) {
            cursor = idx + 1;
            let (src_loc, size, align, move_fn) = {
                let obj = self
                    .objects
                    .get(slot_key)
                    .expect("found object exists")
                    .get();
                if obj.active_readers() > 0 || obj.active_writer() {
                    report.skipped_busy += 1;
                    continue;
                }
                (
                    obj.extent.expect("non-ZST extent"),
                    obj.size,
                    obj.align,
                    obj.move_fn.expect("movable object has move_fn"),
                )
            };

            let dst_loc = match self
                .memory
                .allocate_relocation_target(root, src_loc, size, align, false)
            {
                Ok(dst) => dst,
                Err(Error::NoContiguousExtent) => continue,
                Err(err) => return Err(err),
            };

            typed_bridge::invoke_move(move_fn, src_loc.ptr, dst_loc.ptr);
            {
                let obj = self
                    .objects
                    .get_mut(slot_key)
                    .expect("validated slot exists")
                    .get_mut();
                obj.extent = Some(dst_loc);
                obj.ptr = dst_loc.ptr;
            }
            let pages_before = self.memory.page_count();
            self.memory.release(root, src_loc)?;
            let pages_after = self.memory.page_count();
            report.moved_objects += 1;
            report.reclaimed_pages += pages_before.saturating_sub(pages_after);
        }
        Ok(report)
    }

    pub(crate) fn try_next_close_target(
        &mut self,
        root: &PageRoot,
        cursor: &mut usize,
    ) -> Result<Option<(SlotKey, NonNull<u8>, DropFn)>, Error> {
        if self.phase == RootPhase::Closed {
            return Ok(None);
        }
        self.phase = RootPhase::Closing;
        let found = self
            .objects
            .find_next_from(*cursor, &|slot| {
                let s = slot.get();
                matches!(
                    s.state,
                    ObjectState::Alive | ObjectState::BlockedByDependency
                ) && s.active_readers() == 0
                    && !s.active_writer()
                    && self.graph.in_degree(s.graph_node) == 0
            })
            .or_else(|| {
                if *cursor > 0 {
                    self.objects.find_next_from(0, &|slot| {
                        let s = slot.get();
                        matches!(
                            s.state,
                            ObjectState::Alive | ObjectState::BlockedByDependency
                        ) && s.active_readers() == 0
                            && !s.active_writer()
                            && self.graph.in_degree(s.graph_node) == 0
                    })
                } else {
                    None
                }
            });
        let Some((idx, key)) = found else {
            self.memory.reclaim_empty(root);
            let pre_incomplete = self.quarantined_objects > 0
                || self.zst_active_leases.load(Ordering::SeqCst) > 0
                || self.memory.has_retained_obligations()
                || self.objects.len() > 0
                || self.streams.has_active_streams();
            if pre_incomplete {
                return Err(Error::IncompleteClose);
            }
            self.graph.teardown(root);
            self.streams.teardown(root);
            self.objects.teardown(root);
            self.memory.teardown(root);
            let (avail, credits, reserved, charged) = root.ledger().snapshot();
            if credits > 0
                || reserved > 0
                || charged > 0
                || avail != root.limit()
                || root.outstanding() > 0
            {
                return Err(Error::IncompleteClose);
            }
            self.phase = RootPhase::Closed;
            return Ok(None);
        };
        *cursor = idx + 1;
        let gn = {
            let obj = self
                .objects
                .get_mut(key)
                .expect("found key exists")
                .get_mut();
            if obj.state == ObjectState::BlockedByDependency {
                self.blocked_objects = self.blocked_objects.saturating_sub(1);
            }
            obj.state = ObjectState::Destroying;
            obj.mark_destroying();
            obj.graph_node
        };
        self.graph.mark_destroying(gn);
        let obj = self.objects.get(key).expect("key exists").get();
        Ok(Some((key, obj.ptr, obj.drop_fn)))
    }
}

pub(crate) fn drop_object_outside_lock(drop_fn: unsafe fn(NonNull<u8>), ptr: NonNull<u8>) -> bool {
    match typed_bridge::invoke_drop_catch_unwind(drop_fn, ptr) {
        Ok(()) => true,
        Err(payload) => {
            dispose_panic_payload(payload);
            false
        }
    }
}

pub(crate) fn dispose_panic_payload(payload: Box<dyn std::any::Any + Send>) {
    if let Err(nested) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(payload))) {
        // Retrying disposal of an arbitrary second payload can unwind again.
        std::mem::forget(nested);
    }
}

pub(crate) fn invoke_move_disjoint(
    move_fn: unsafe fn(NonNull<u8>, NonNull<u8>),
    src: NonNull<u8>,
    dst: NonNull<u8>,
) {
    typed_bridge::invoke_move(move_fn, src, dst);
}

struct LocalInner {
    root: PageRoot,
    instance: InstanceId,
    workers: usize,
    warm_pages: usize,
    state: Mutex<EngineCore>,
}

/// Local single-threaded PACE root (`!Send + !Sync`).
pub struct LocalPace {
    inner: Option<LocalInner>,
    _local: PhantomData<*const ()>,
}

impl fmt::Debug for LocalPace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(inner) = self.inner.as_ref() {
            f.debug_struct("LocalPace")
                .field("instance", &inner.instance.raw())
                .field("charged", &inner.root.charged())
                .field("limit", &inner.root.limit())
                .finish()
        } else {
            f.debug_struct("LocalPace").field("moved", &true).finish()
        }
    }
}

/// Shared read borrow guard tied to `&'a LocalPace`. Non-`Copy`, `!Send + !Sync`.
pub struct ReadLease<'a, T: 'static> {
    ptr: NonNull<u8>,
    pace: &'a LocalPace,
    handle: Handle<T>,
    _marker: PhantomData<(&'a T, *const ())>,
}

impl<T: fmt::Debug + 'static> fmt::Debug for ReadLease<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("ReadLease").field(&**self).finish()
    }
}

impl<T: 'static> Drop for ReadLease<'_, T> {
    fn drop(&mut self) {
        self.pace.release_read_lease(self.handle);
    }
}

/// Exclusive mutable borrow guard tied to `&'a LocalPace`.
///
/// Implements `Deref<Target = T>` for all `T`, and `DerefMut` only when
/// `T: Unpin`. For `!Unpin` values, mutate safely via `as_pin_mut()`.
pub struct WriteLease<'a, T: 'static> {
    ptr: NonNull<u8>,
    pace: &'a LocalPace,
    handle: Handle<T>,
    _marker: PhantomData<(&'a mut T, *const ())>,
}

impl<T: fmt::Debug + 'static> fmt::Debug for WriteLease<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("WriteLease").field(&**self).finish()
    }
}

impl<T: 'static> Drop for WriteLease<'_, T> {
    fn drop(&mut self) {
        self.pace.release_write_lease(self.handle);
    }
}

/// Descriptor for a shared read request in `LocalPace::borrow_many`.
#[derive(Debug, Clone, Copy)]
pub struct ReadAccess<T: 'static>(pub Handle<T>);

/// Descriptor for an exclusive write request in `LocalPace::borrow_many`.
#[derive(Debug, Clone, Copy)]
pub struct WriteAccess<T: 'static>(pub Handle<T>);

mod private {
    use std::any::TypeId;
    use std::ptr::NonNull;

    use crate::identity::InstanceId;
    use crate::slab::SlotKey;

    use super::LocalPace;

    #[derive(Clone, Copy)]
    pub struct BorrowRequest {
        pub(super) instance: InstanceId,
        pub(super) slot: SlotKey,
        pub(super) type_id: TypeId,
        pub(super) is_write: bool,
    }

    pub trait Sealed<'a> {
        type Output;
        fn visit_requests(&self, f: &mut dyn FnMut(BorrowRequest));
        fn build_output(
            self,
            pace: &'a LocalPace,
            ptrs: &mut dyn Iterator<Item = NonNull<u8>>,
        ) -> Self::Output;
    }
}

use private::BorrowRequest;

/// Sealed trait for validated heterogeneous all-or-none batch borrows.
pub trait BorrowSet<'a>: private::Sealed<'a, Output = Self::Out> {
    /// Lease tuple type produced by a successful all-or-none borrow.
    type Out;
}

impl<'a, T: 'static> private::Sealed<'a> for ReadAccess<T> {
    type Output = ReadLease<'a, T>;

    fn visit_requests(&self, f: &mut dyn FnMut(BorrowRequest)) {
        f(BorrowRequest {
            instance: self.0.instance,
            slot: self.0.slot,
            type_id: TypeId::of::<T>(),
            is_write: false,
        });
    }

    fn build_output(
        self,
        pace: &'a LocalPace,
        ptrs: &mut dyn Iterator<Item = NonNull<u8>>,
    ) -> Self::Output {
        ReadLease {
            ptr: ptrs.next().expect("validated borrow ptr"),
            pace,
            handle: self.0,
            _marker: PhantomData,
        }
    }
}

impl<'a, T: 'static> BorrowSet<'a> for ReadAccess<T> {
    type Out = ReadLease<'a, T>;
}

impl<'a, T: 'static> private::Sealed<'a> for WriteAccess<T> {
    type Output = WriteLease<'a, T>;

    fn visit_requests(&self, f: &mut dyn FnMut(BorrowRequest)) {
        f(BorrowRequest {
            instance: self.0.instance,
            slot: self.0.slot,
            type_id: TypeId::of::<T>(),
            is_write: true,
        });
    }

    fn build_output(
        self,
        pace: &'a LocalPace,
        ptrs: &mut dyn Iterator<Item = NonNull<u8>>,
    ) -> Self::Output {
        WriteLease {
            ptr: ptrs.next().expect("validated borrow ptr"),
            pace,
            handle: self.0,
            _marker: PhantomData,
        }
    }
}

impl<'a, T: 'static> BorrowSet<'a> for WriteAccess<T> {
    type Out = WriteLease<'a, T>;
}

impl<'a, T: 'static, const N: usize> private::Sealed<'a> for [ReadAccess<T>; N] {
    type Output = [ReadLease<'a, T>; N];

    fn visit_requests(&self, f: &mut dyn FnMut(BorrowRequest)) {
        for req in self {
            req.visit_requests(f);
        }
    }

    fn build_output(
        self,
        pace: &'a LocalPace,
        ptrs: &mut dyn Iterator<Item = NonNull<u8>>,
    ) -> Self::Output {
        self.map(|req| req.build_output(pace, ptrs))
    }
}

impl<'a, T: 'static, const N: usize> BorrowSet<'a> for [ReadAccess<T>; N] {
    type Out = [ReadLease<'a, T>; N];
}

impl<'a, T: 'static, const N: usize> private::Sealed<'a> for [WriteAccess<T>; N] {
    type Output = [WriteLease<'a, T>; N];

    fn visit_requests(&self, f: &mut dyn FnMut(BorrowRequest)) {
        for req in self {
            req.visit_requests(f);
        }
    }

    fn build_output(
        self,
        pace: &'a LocalPace,
        ptrs: &mut dyn Iterator<Item = NonNull<u8>>,
    ) -> Self::Output {
        self.map(|req| req.build_output(pace, ptrs))
    }
}

impl<'a, T: 'static, const N: usize> BorrowSet<'a> for [WriteAccess<T>; N] {
    type Out = [WriteLease<'a, T>; N];
}

impl<'a, A: private::Sealed<'a>, B: private::Sealed<'a>> private::Sealed<'a> for (A, B) {
    type Output = (A::Output, B::Output);

    fn visit_requests(&self, f: &mut dyn FnMut(BorrowRequest)) {
        self.0.visit_requests(f);
        self.1.visit_requests(f);
    }

    fn build_output(
        self,
        pace: &'a LocalPace,
        ptrs: &mut dyn Iterator<Item = NonNull<u8>>,
    ) -> Self::Output {
        (
            self.0.build_output(pace, ptrs),
            self.1.build_output(pace, ptrs),
        )
    }
}

impl<'a, A: BorrowSet<'a>, B: BorrowSet<'a>> BorrowSet<'a> for (A, B) {
    type Out = (A::Out, B::Out);
}

impl<'a, A: private::Sealed<'a>, B: private::Sealed<'a>, C: private::Sealed<'a>> private::Sealed<'a>
    for (A, B, C)
{
    type Output = (A::Output, B::Output, C::Output);

    fn visit_requests(&self, f: &mut dyn FnMut(BorrowRequest)) {
        self.0.visit_requests(f);
        self.1.visit_requests(f);
        self.2.visit_requests(f);
    }

    fn build_output(
        self,
        pace: &'a LocalPace,
        ptrs: &mut dyn Iterator<Item = NonNull<u8>>,
    ) -> Self::Output {
        (
            self.0.build_output(pace, ptrs),
            self.1.build_output(pace, ptrs),
            self.2.build_output(pace, ptrs),
        )
    }
}

impl<'a, A: BorrowSet<'a>, B: BorrowSet<'a>, C: BorrowSet<'a>> BorrowSet<'a> for (A, B, C) {
    type Out = (A::Out, B::Out, C::Out);
}

impl<
    'a,
    A: private::Sealed<'a>,
    B: private::Sealed<'a>,
    C: private::Sealed<'a>,
    D: private::Sealed<'a>,
> private::Sealed<'a> for (A, B, C, D)
{
    type Output = (A::Output, B::Output, C::Output, D::Output);

    fn visit_requests(&self, f: &mut dyn FnMut(BorrowRequest)) {
        self.0.visit_requests(f);
        self.1.visit_requests(f);
        self.2.visit_requests(f);
        self.3.visit_requests(f);
    }

    fn build_output(
        self,
        pace: &'a LocalPace,
        ptrs: &mut dyn Iterator<Item = NonNull<u8>>,
    ) -> Self::Output {
        (
            self.0.build_output(pace, ptrs),
            self.1.build_output(pace, ptrs),
            self.2.build_output(pace, ptrs),
            self.3.build_output(pace, ptrs),
        )
    }
}

impl<'a, A: BorrowSet<'a>, B: BorrowSet<'a>, C: BorrowSet<'a>, D: BorrowSet<'a>> BorrowSet<'a>
    for (A, B, C, D)
{
    type Out = (A::Out, B::Out, C::Out, D::Out);
}

impl LocalPace {
    /// Creates a new local PACE instance with inline fixed bootstrap.
    ///
    /// # Errors
    /// - `LayoutInvalid` if `page_size` is zero or `max_alignment` is not a non-zero power of two.
    /// - `IdExhausted` if no instance ID can be issued.
    pub fn new(config: Config) -> Result<Self, Error> {
        if config.page_size == 0 || !config.max_alignment.is_power_of_two() {
            return Err(Error::LayoutInvalid {
                detail: "invalid page configuration",
            });
        }
        let instance = Instance::new().issue().ok_or(Error::IdExhausted)?;
        let mut core = EngineCore::new(config.page_size, config.max_alignment);
        core.memory.set_warm_limit(config.warm_pages);
        Ok(Self {
            inner: Some(LocalInner {
                root: PageRoot::new(config.limit),
                instance,
                workers: config.workers,
                warm_pages: config.warm_pages,
                state: Mutex::new(core),
            }),
            _local: PhantomData,
        })
    }

    pub(crate) fn from_converted_parts(
        root: PageRoot,
        instance: InstanceId,
        core: EngineCore,
        workers: usize,
        warm_pages: usize,
    ) -> Self {
        Self {
            inner: Some(LocalInner {
                root,
                instance,
                workers,
                warm_pages,
                state: Mutex::new(core),
            }),
            _local: PhantomData,
        }
    }

    fn parts(&self) -> &LocalInner {
        self.inner.as_ref().expect("LocalPace active")
    }

    /// Size of the inline fixed bootstrap root outside the configured limit `L`.
    pub const fn bootstrap_size() -> usize {
        std::mem::size_of::<Self>()
    }

    /// Returns a coherent budget snapshot (`U + C + R + A = L`); `outstanding` and `peak` are backend diagnostics sampled separately.
    pub fn stats(&self) -> BudgetStats {
        let p = self.parts();
        let (available, credits, reserved, charged) = p.root.ledger().snapshot();
        BudgetStats {
            limit: p.root.limit(),
            charged,
            credits,
            reserved,
            available,
            outstanding: p.root.outstanding(),
            peak: p.root.peak(),
            bootstrap_bytes: Self::bootstrap_size(),
        }
    }

    /// Returns a phase-aware recovery/retention diagnostic snapshot.
    pub fn diagnostics(&self) -> RootDiagnostics {
        let p = self.parts();
        let state = p.state.lock().unwrap_or_else(|e| e.into_inner());
        let active_leases =
            state.memory.active_lease_count() + state.zst_active_leases.load(Ordering::SeqCst);
        RootDiagnostics {
            phase: state.phase.into(),
            live_objects: state.objects.len(),
            blocked_objects: state.blocked_objects,
            quarantined_objects: state.quarantined_objects,
            uncertain_objects: state.uncertain_objects,
            quarantined_pages: state.memory.quarantined_page_count(),
            active_leases,
            live_requests: 0,
            live_streams: state.streams.stream_count(),
            live_dependencies: state.graph.edge_count(),
            retained_charged_bytes: p.root.charged(),
        }
    }

    /// Explicitly trims retained warm empty pages back to `U`.
    pub fn trim_warm_pages(&self) -> usize {
        let p = self.parts();
        if let Ok(mut state) = p.state.lock() {
            state.memory.reclaim_empty(&p.root)
        } else {
            0
        }
    }

    /// Returns how many empty pages are currently retained warm.
    pub fn warm_pages_retained(&self) -> usize {
        let p = self.parts();
        if let Ok(state) = p.state.lock() {
            state.memory.warm_count()
        } else {
            0
        }
    }

    /// Returns currently charged bytes (backing, metadata, staging, retained quarantine).
    pub fn charged(&self) -> usize {
        self.parts().root.charged()
    }

    /// Returns bytes available under the hard limit for new allocation.
    pub fn available(&self) -> usize {
        self.parts().root.available()
    }

    /// Returns backend-outstanding bytes (diagnostic sampled separately from the ledger).
    pub fn outstanding(&self) -> usize {
        self.parts().root.outstanding()
    }

    /// Returns the backend high-water mark in bytes.
    pub fn peak(&self) -> usize {
        self.parts().root.peak()
    }

    /// Inserts a pinned typed object. Default placement: permanently pinned at
    /// its initial location until destroyed.
    ///
    /// # Errors
    /// Returns `InsertError` with the caller's value intact, publishing and
    /// charging nothing, when: the root is not `Active` (`Closed`); slot or
    /// extent allocation fails (for example `LimitExceeded` when the extent
    /// and its metadata do not fit the hard limit, or `BackendFailure`); or
    /// instance/slot IDs are exhausted (`IdExhausted`).
    pub fn insert<T: 'static>(&self, value: T) -> Result<Handle<T>, InsertError<T>> {
        self.insert_with_flags(value, false, false)
    }

    /// Inserts a movable typed object (`T: Unpin + 'static`).
    pub fn insert_movable<T: Unpin + 'static>(
        &self,
        value: T,
    ) -> Result<Handle<T>, InsertError<T>> {
        self.insert_with_flags(value, true, false)
    }

    /// Inserts a pinned, shareable typed object (`T: Send + Sync + 'static`).
    pub fn insert_shareable<T: Send + Sync + 'static>(
        &self,
        value: T,
    ) -> Result<Handle<T>, InsertError<T>> {
        self.insert_with_flags(value, false, true)
    }

    /// Inserts a movable, shareable typed object (`T: Send + Sync + Unpin + 'static`).
    pub fn insert_shareable_movable<T: Send + Sync + Unpin + 'static>(
        &self,
        value: T,
    ) -> Result<Handle<T>, InsertError<T>> {
        self.insert_with_flags(value, true, true)
    }

    fn insert_with_flags<T: 'static>(
        &self,
        value: T,
        movable: bool,
        shareable: bool,
    ) -> Result<Handle<T>, InsertError<T>> {
        let p = self.parts();
        let Ok(mut state) = p.state.lock() else {
            return Err(InsertError {
                error: Error::Closed,
                value,
            });
        };
        state.insert_with_flags(&p.root, p.instance, value, movable, shareable)
    }

    /// Acquires a shared read lease on `h`.
    ///
    /// # Errors
    /// - `Closed` if the root is not active.
    /// - `StaleGeneration`, `WrongType`, or `CrossInstance` for stale, mistyped, or foreign-instance handles.
    /// - `Quarantined` for quarantined objects; `DependencyFailed` for dependency-blocked objects.
    /// - `Conflict` if a writer currently holds the object. This call never waits.
    pub fn read<T: 'static>(&self, h: Handle<T>) -> Result<ReadLease<'_, T>, Error> {
        let p = self.parts();
        let mut state = p.state.lock().map_err(|_| Error::Closed)?;
        let ptr = state.acquire_read(p.instance, h)?;
        Ok(ReadLease {
            ptr,
            pace: self,
            handle: h,
            _marker: PhantomData,
        })
    }

    /// Acquires an exclusive write lease on `h`.
    ///
    /// # Errors
    /// - `Closed` if the root is not active.
    /// - `StaleGeneration`, `WrongType`, or `CrossInstance` for stale, mistyped, or foreign-instance handles.
    /// - `Quarantined` for quarantined objects; `DependencyFailed` for dependency-blocked objects.
    /// - `Conflict` if any lease is currently active on the object. This call never waits.
    pub fn write<T: 'static>(&self, h: Handle<T>) -> Result<WriteLease<'_, T>, Error> {
        let p = self.parts();
        let mut state = p.state.lock().map_err(|_| Error::Closed)?;
        let ptr = state.acquire_write(p.instance, h)?;
        Ok(WriteLease {
            ptr,
            pace: self,
            handle: h,
            _marker: PhantomData,
        })
    }

    /// Non-escaping shared closure borrow.
    pub fn with_read<T: 'static, R>(
        &self,
        h: Handle<T>,
        f: impl FnOnce(&T) -> R,
    ) -> Result<R, Error> {
        let lease = self.read(h)?;
        Ok(f(&lease))
    }

    /// Non-escaping pin-aware mutable closure borrow.
    pub fn with_write<T: 'static, R>(
        &self,
        h: Handle<T>,
        f: impl FnOnce(Pin<&mut T>) -> R,
    ) -> Result<R, Error> {
        let mut lease = self.write(h)?;
        Ok(f(lease.as_pin_mut()))
    }

    /// Non-escaping mutable closure borrow for `T: Unpin`.
    pub fn with_write_unpin<T: Unpin + 'static, R>(
        &self,
        h: Handle<T>,
        f: impl FnOnce(&mut T) -> R,
    ) -> Result<R, Error> {
        let mut lease = self.write(h)?;
        Ok(f(&mut lease))
    }

    /// All-or-none typed batch borrow. Validates the entire request set
    /// (including duplicate mutable or read+write conflicts; duplicate shared
    /// reads are allowed) before acquiring any lease.
    ///
    /// # Errors
    /// All-or-none: on error, no lease in the batch is acquired.
    /// - `LayoutInvalid` if the batch exceeds 32 requests.
    /// - `Closed` if the root is not active (including a poisoned internal lock).
    /// - `InvalidInstance` or `CrossInstance` for handles from another root.
    /// - `Conflict` if any requested object is busy, or the batch conflicts
    ///   within itself (the same slot requested with a write).
    /// - Handle/object-state errors as for `read` and `write`.
    pub fn borrow_many<'a, B: BorrowSet<'a>>(&'a self, batch: B) -> Result<B::Out, Error> {
        const MAX_BATCH: usize = 32;
        let mut reqs: [Option<BorrowRequest>; MAX_BATCH] = [None; MAX_BATCH];
        let mut count = 0usize;
        let mut overflow = false;
        batch.visit_requests(&mut |req| {
            if count < MAX_BATCH {
                reqs[count] = Some(req);
                count += 1;
            } else {
                overflow = true;
            }
        });
        if overflow {
            return Err(Error::LayoutInvalid {
                detail: "borrow batch exceeds bounded limit of 32",
            });
        }

        let p = self.parts();
        let mut state = p.state.lock().map_err(|_| Error::Closed)?;
        if state.phase != RootPhase::Active {
            return Err(Error::Closed);
        }

        let mut ptrs: [NonNull<u8>; MAX_BATCH] = [NonNull::dangling(); MAX_BATCH];
        let mut page_slots: [Option<SlotKey>; MAX_BATCH] = [None; MAX_BATCH];

        for i in 0..count {
            let req = reqs[i].expect("request populated");
            if req.instance == InstanceId::unset() {
                return Err(Error::InvalidInstance);
            }
            if req.instance != p.instance {
                return Err(Error::CrossInstance);
            }
            let obj = state.lookup_alive_mut(req.slot, req.type_id)?;
            if req.is_write {
                if obj.active_writer() || obj.active_readers() > 0 {
                    return Err(Error::Conflict);
                }
            } else if obj.active_writer() {
                return Err(Error::Conflict);
            }

            for prev in reqs[..i].iter().flatten() {
                if prev.slot == req.slot && (prev.is_write || req.is_write) {
                    return Err(Error::Conflict);
                }
            }

            ptrs[i] = obj.ptr;
            page_slots[i] = obj.extent.map(|e| e.page_slot);
        }

        struct LocalPermGuard<'a, 'b> {
            state: &'b mut EngineCore,
            items: [(SlotKey, bool, Option<SlotKey>); MAX_BATCH],
            count: usize,
            _phantom: PhantomData<&'a ()>,
        }
        impl Drop for LocalPermGuard<'_, '_> {
            fn drop(&mut self) {
                for &(slot, is_write, page_slot) in &self.items[..self.count] {
                    if let Some(entry) = self.state.objects.get(slot) {
                        let o = entry.get();
                        if is_write {
                            let _ = o.release_write_word();
                        } else {
                            let _ = o.release_read_word();
                        }
                    }
                    if let Some(ps) = page_slot {
                        let _ = self.state.memory.decrement_lease_shared(ps);
                    } else {
                        self.state.zst_active_leases.fetch_sub(1, Ordering::SeqCst);
                    }
                }
            }
        }
        let mut guard = LocalPermGuard {
            state: &mut state,
            items: [(
                SlotKey {
                    index: 0,
                    generation: 1,
                },
                false,
                None,
            ); MAX_BATCH],
            count: 0,
            _phantom: PhantomData,
        };
        for (i, req_opt) in reqs[..count].iter().enumerate() {
            let req = req_opt.expect("request populated");
            let obj = guard
                .state
                .objects
                .get_mut(req.slot)
                .expect("validated slot exists")
                .get_mut();
            if req.is_write {
                obj.slow_acquire_write()?;
            } else {
                obj.slow_acquire_read()?;
            }
            if let Some(page_slot) = page_slots[i] {
                if !guard.state.memory.increment_lease(page_slot) {
                    if req.is_write {
                        let _ = obj.release_write_word();
                    } else {
                        let _ = obj.release_read_word();
                    }
                    return Err(Error::Conflict);
                }
            } else {
                guard.state.zst_active_leases.fetch_add(1, Ordering::SeqCst);
            }
            guard.items[guard.count] = (req.slot, req.is_write, page_slots[i]);
            guard.count += 1;
        }
        guard.count = 0; // Commit transfer into leases cleanly.
        drop(guard);

        let mut iter = ptrs[..count].iter().copied();
        Ok(batch.build_output(self, &mut iter))
    }

    fn release_read_lease<T: 'static>(&self, h: Handle<T>) {
        let p = self.parts();
        if let Ok(mut state) = p.state.lock() {
            state.release_read(&p.root, h.slot);
        }
    }

    fn release_write_lease<T: 'static>(&self, h: Handle<T>) {
        let p = self.parts();
        if let Ok(mut state) = p.state.lock() {
            state.release_write(&p.root, h.slot);
        }
    }

    /// Destroys the object identified by `h`, invoking `T::drop` at most once
    /// outside internal locks. If `T::drop` panics, the panic is caught and the
    /// object/extent are quarantined fail-closed (`Error::Quarantined`).
    ///
    /// # Errors
    /// The destructor runs exactly once, outside internal locks, before
    /// finalization. On error the object is not destroyed.
    /// - `DependencyFailed` if live objects still depend on this one;
    ///   destroy dependents first, or use `group_destroy`.
    /// - `Conflict` if a lease is active on the object, or destruction is
    ///   already in progress.
    /// - `Quarantined` if the destructor panicked: the payload is retained
    ///   quarantined and is never dropped again; every retry returns the
    ///   same error.
    /// - Handle validation errors as for `read`; `Closed` if the root is closed.
    pub fn destroy<T: 'static>(&self, h: Handle<T>) -> Result<(), Error> {
        let p = self.parts();
        let (ptr, drop_fn) = {
            let mut state = p.state.lock().map_err(|_| Error::Closed)?;
            state.begin_destroy(p.instance, h)?
        };
        let drop_outcome = if drop_object_outside_lock(drop_fn, ptr) {
            DestroyOutcome::Completed
        } else {
            DestroyOutcome::Panicked
        };
        let mut state = p.state.lock().map_err(|_| Error::Quarantined)?;
        state.finish_destroy(&p.root, h.slot, drop_outcome)
    }

    /// Relocates an idle movable object (`insert_movable` / `insert_shareable_movable`)
    /// to a freshly reserved disjoint extent, preserving its `Handle<T>`.
    ///
    /// # Errors
    /// On success the handle still names the same object and value; a
    /// zero-sized movable object is a no-op success.
    /// - `NotMovable` for pinned objects (use `insert_movable` to opt in).
    /// - `Conflict` if any lease is live on the object.
    /// - Destination allocation failures (`BackendFailure`, `LimitExceeded`,
    ///   ...): the object stays at its original extent, undropped.
    /// - Handle validation errors and `Closed` as for `read`.
    pub fn relocate<T: 'static>(&self, h: Handle<T>) -> Result<(), Error> {
        let p = self.parts();
        let mut state = p.state.lock().map_err(|_| Error::Closed)?;
        state.relocate(&p.root, p.instance, h)
    }

    /// Compacts idle movable objects into existing earlier movable pages or
    /// lower-offset free extents, reclaiming emptied pages.
    pub fn compact(&self) -> Result<CompactionReport, Error> {
        let p = self.parts();
        let mut state = p.state.lock().map_err(|_| Error::Closed)?;
        state.compact(&p.root)
    }

    /// Applies a checked signed integer delta, failing cleanly on overflow.
    pub fn apply_delta_i64(&self, h: Handle<i64>, delta: i64) -> Result<i64, Error> {
        self.with_write_unpin(h, |v| {
            let next = v.checked_add(delta).ok_or(Error::LayoutInvalid {
                detail: "checked i64 delta overflow",
            })?;
            *v = next;
            Ok(next)
        })?
    }

    /// Applies a checked unsigned integer delta, failing cleanly on overflow.
    pub fn apply_delta_u64(&self, h: Handle<u64>, delta: i64) -> Result<u64, Error> {
        self.with_write_unpin(h, |v| {
            let next = if delta >= 0 {
                v.checked_add(delta as u64)
            } else {
                v.checked_sub(delta.unsigned_abs())
            }
            .ok_or(Error::LayoutInvalid {
                detail: "checked u64 delta overflow",
            })?;
            *v = next;
            Ok(next)
        })?
    }

    /// Creates an empty segmented byte stream and returns its generational ID.
    pub fn create_stream(&self) -> Result<StreamId, Error> {
        let p = self.parts();
        let mut state = p.state.lock().map_err(|_| Error::Closed)?;
        if state.phase != RootPhase::Active {
            return Err(Error::Closed);
        }
        state.streams.create_stream(&p.root, p.instance)
    }

    /// Returns the current length in bytes of the stream.
    pub fn stream_len(&self, id: StreamId) -> Result<usize, Error> {
        let p = self.parts();
        let state = p.state.lock().map_err(|_| Error::Closed)?;
        if state.phase != RootPhase::Active {
            return Err(Error::Closed);
        }
        state.streams.stream_len(p.instance, id)
    }

    /// Copies `dst.len()` bytes starting at `offset` into `dst`; the destination is unchanged on error.
    pub fn stream_read(&self, id: StreamId, offset: usize, dst: &mut [u8]) -> Result<(), Error> {
        let p = self.parts();
        let state = p.state.lock().map_err(|_| Error::Closed)?;
        if state.phase != RootPhase::Active {
            return Err(Error::Closed);
        }
        state.streams.read(p.instance, id, offset, dst)
    }

    /// Overwrites existing bytes starting at `offset` with `src`.
    pub fn stream_overwrite(&self, id: StreamId, offset: usize, src: &[u8]) -> Result<(), Error> {
        let p = self.parts();
        let state = p.state.lock().map_err(|_| Error::Closed)?;
        if state.phase != RootPhase::Active {
            return Err(Error::Closed);
        }
        state.streams.overwrite(p.instance, id, offset, src)
    }

    /// Appends `src` to the end of the stream, staging all segments before publishing.
    pub fn stream_append(&self, id: StreamId, src: &[u8]) -> Result<(), Error> {
        let p = self.parts();
        let mut state = p.state.lock().map_err(|_| Error::Closed)?;
        if state.phase != RootPhase::Active {
            return Err(Error::Closed);
        }
        state.streams.append(&p.root, p.instance, id, src)
    }

    /// Inserts `src` at `offset`, shifting subsequent bytes.
    pub fn stream_insert(&self, id: StreamId, offset: usize, src: &[u8]) -> Result<(), Error> {
        let p = self.parts();
        let mut state = p.state.lock().map_err(|_| Error::Closed)?;
        if state.phase != RootPhase::Active {
            return Err(Error::Closed);
        }
        state.streams.insert(&p.root, p.instance, id, offset, src)
    }

    /// Removes `len` bytes starting at `offset`.
    pub fn stream_remove(&self, id: StreamId, offset: usize, len: usize) -> Result<(), Error> {
        let p = self.parts();
        let mut state = p.state.lock().map_err(|_| Error::Closed)?;
        if state.phase != RootPhase::Active {
            return Err(Error::Closed);
        }
        state.streams.remove(&p.root, p.instance, id, offset, len)
    }

    /// Resizes the stream to `new_len` bytes, filling grown space with `fill`.
    pub fn stream_resize(&self, id: StreamId, new_len: usize, fill: u8) -> Result<(), Error> {
        let p = self.parts();
        let mut state = p.state.lock().map_err(|_| Error::Closed)?;
        if state.phase != RootPhase::Active {
            return Err(Error::Closed);
        }
        state.streams.resize(&p.root, p.instance, id, new_len, fill)
    }

    /// Closes and releases the stream.
    pub fn stream_close(&self, id: StreamId) -> Result<(), Error> {
        let p = self.parts();
        let mut state = p.state.lock().map_err(|_| Error::Closed)?;
        if state.phase == RootPhase::Closed {
            return Err(Error::Closed);
        }
        state.streams.close_stream(&p.root, p.instance, id)
    }

    /// Adds a dependency edge `dependent -> dependency` (`dependent` must finish
    /// destruction BEFORE `dependency` can be destroyed).
    pub fn add_dependency(
        &self,
        dependent: impl Into<AnyHandle>,
        dependency: impl Into<AnyHandle>,
    ) -> Result<(), Error> {
        let p = self.parts();
        let mut state = p.state.lock().map_err(|_| Error::Closed)?;
        state.add_object_dependency(&p.root, p.instance, dependent.into(), dependency.into())
    }

    /// Removes one multiplicity unit of edge `dependent -> dependency`.
    pub fn remove_dependency(
        &self,
        dependent: impl Into<AnyHandle>,
        dependency: impl Into<AnyHandle>,
    ) -> Result<(), Error> {
        let p = self.parts();
        let mut state = p.state.lock().map_err(|_| Error::Closed)?;
        state.remove_object_dependency(&p.root, p.instance, dependent.into(), dependency.into())
    }

    /// Atomically validates acyclicity and lack of outside dependents across
    /// `items`, marks them `Destroying`, and executes destructors in dependency-ready
    /// Kahn wave order. Rejects cycles cleanly BEFORE marking (`Error::CycleDetected`).
    pub fn group_destroy(&self, items: &[AnyHandle]) -> Result<usize, Error> {
        if items.is_empty() {
            return Ok(0);
        }
        let p = self.parts();
        let plan = {
            let mut state = p.state.lock().map_err(|_| Error::Closed)?;
            state.prepare_group_destroy(p.instance, items)?
        };
        let mut destroyed = 0usize;
        let mut first_err: Option<Error> = None;
        for &item_idx in &plan.order[..plan.len] {
            let slot = items[item_idx].slot;
            let (ptr, drop_fn, blocked_by_dep) = {
                let state = p.state.lock().map_err(|_| Error::Quarantined)?;
                let obj = state.objects.get(slot).expect("slot exists").get();
                (
                    obj.ptr,
                    obj.drop_fn,
                    state.graph.in_degree(obj.graph_node) > 0,
                )
            };
            let drop_outcome = if blocked_by_dep {
                DestroyOutcome::BlockedByDependency
            } else if drop_object_outside_lock(drop_fn, ptr) {
                DestroyOutcome::Completed
            } else {
                DestroyOutcome::Panicked
            };
            let mut state = p.state.lock().map_err(|_| Error::Quarantined)?;
            match state.finish_destroy(&p.root, slot, drop_outcome) {
                Ok(()) => destroyed += 1,
                Err(e) => {
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                }
            }
        }
        if let Some(err) = first_err {
            Err(err)
        } else {
            Ok(destroyed)
        }
    }

    /// Consuming mode conversion (`LocalPace -> SharedPace`).
    /// Succeeds only if root is `Active`, zero active/forgotten leases or
    /// quarantined objects exist, and every live object was inserted via
    /// `insert_shareable` / `insert_shareable_movable`. Preserves all handles,
    /// streams, pinned addresses, and charged capacity; returns original
    /// `LocalPace` untouched on failure.
    #[allow(clippy::result_large_err)]
    ///
    /// # Errors
    /// On failure the local root is returned intact inside `ConvertError`.
    /// - `Closed` if the root is not `Active`.
    /// - `Conflict` if any object is busy, any lease (including zero-sized
    ///   object leases) is active, any stream is live, or any object is
    ///   quarantined.
    /// - `IncompatibleMode` if any object was not inserted as shareable
    ///   (`insert_shareable*`).
    /// - `IdExhausted` if no request-instance ID can be issued.
    pub fn try_into_shared(mut self) -> Result<crate::SharedPace, ConvertError<Self>> {
        let check_res = {
            let p = self.parts();
            let Ok(state) = p.state.lock() else {
                return Err(ConvertError {
                    error: Error::Closed,
                    root: self,
                });
            };
            if state.phase != RootPhase::Active {
                Err(Error::Closed)
            } else if state.quarantined_objects > 0
                || state.zst_active_leases.load(Ordering::SeqCst) > 0
                || state.memory.has_active_leases_or_quarantine()
                || state.streams.has_active_streams()
            {
                Err(Error::Conflict)
            } else {
                let mut all_shareable = true;
                let mut any_busy = false;
                state.objects.for_each(&mut |_, obj| {
                    let o = obj.get();
                    if o.active_readers() > 0 || o.active_writer() {
                        any_busy = true;
                    }
                    if !o.shareable {
                        all_shareable = false;
                    }
                });
                if any_busy {
                    Err(Error::Conflict)
                } else if !all_shareable {
                    Err(Error::IncompatibleMode)
                } else {
                    Ok(())
                }
            }
        };
        if let Err(error) = check_res {
            return Err(ConvertError { error, root: self });
        }

        let Some(request_instance) = Instance::new().issue() else {
            return Err(ConvertError {
                error: Error::IdExhausted,
                root: self,
            });
        };
        let inner = self.inner.take().expect("LocalPace active");
        let core = inner.state.into_inner().expect("unpoisoned mutex");
        Ok(crate::SharedPace::from_converted_parts(
            inner.root,
            inner.instance,
            request_instance,
            core,
            inner.workers,
            inner.warm_pages,
        ))
    }

    /// Attempts an orderly close, destroying all eligible objects and reclaiming
    /// storage.
    #[allow(clippy::result_large_err)]
    ///
    /// # Errors
    /// Returns `CloseError` carrying the root intact (retryable once the
    /// blocker clears) with `IncompleteClose` while live leases,
    /// undestroyable objects, dependency cycles, or quarantined storage
    /// remain. A failed close never frees retained storage.
    pub fn try_close(self) -> Result<(), CloseError<Self>> {
        match self.close_internal() {
            Ok(()) => Ok(()),
            Err(error) => Err(CloseError { error, root: self }),
        }
    }

    fn close_internal(&self) -> Result<(), Error> {
        let Some(p) = self.inner.as_ref() else {
            return Ok(());
        };
        let mut cursor = 0usize;
        loop {
            let next_target = {
                let mut state = p.state.lock().map_err(|_| Error::IncompleteClose)?;
                match state.try_next_close_target(&p.root, &mut cursor)? {
                    Some(target) => target,
                    None => return Ok(()),
                }
            };
            let (key, ptr, drop_fn) = next_target;
            let drop_outcome = if drop_object_outside_lock(drop_fn, ptr) {
                DestroyOutcome::Completed
            } else {
                DestroyOutcome::Panicked
            };
            let mut state = p.state.lock().map_err(|_| Error::IncompleteClose)?;
            let _ = state.finish_destroy(&p.root, key, drop_outcome);
        }
    }
}

impl Drop for LocalPace {
    fn drop(&mut self) {
        let _ = self.close_internal();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pending_writer_overflow_does_not_change_other_fields() {
        let slot = ObjectSlot {
            type_id: TypeId::of::<()>(),
            size: 0,
            align: 1,
            movable: false,
            shareable: false,
            state: ObjectState::Alive,
            fast_word: AtomicU64::new(PENDING_WRITERS_MASK | SLOW_QUEUE_BIT),
            extent: None,
            graph_node: None,
            ptr: NonNull::dangling(),
            drop_fn: typed_bridge::drop_erased::<()>,
            move_fn: None,
        };
        assert_eq!(
            slot.set_slow_queue_and_pending_writer(true),
            Err(Error::Conflict)
        );
        let word = slot.fast_word.load(Ordering::SeqCst);
        assert_eq!(word & PENDING_WRITERS_MASK, PENDING_WRITERS_MASK);
        assert_eq!(word & DESTROYING_BIT, 0);
    }

    #[test]
    fn zst_with_high_align_and_drop_runs_once() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static DROPS: AtomicUsize = AtomicUsize::new(0);

        #[repr(align(128))]
        struct AlignedZst(#[allow(dead_code)] [u8; 0]);
        impl Drop for AlignedZst {
            fn drop(&mut self) {
                DROPS.fetch_add(1, Ordering::SeqCst);
            }
        }

        DROPS.store(0, Ordering::SeqCst);
        let pace = LocalPace::new(Config::new(4096)).unwrap();
        let h = pace.insert(AlignedZst([])).unwrap();
        {
            let lease = pace.read(h).unwrap();
            let p: *const AlignedZst = &*lease;
            assert_eq!((p as usize) % 128, 0);
            assert!(matches!(pace.write(h), Err(Error::Conflict)));
        }
        pace.destroy(h).unwrap();
        assert_eq!(DROPS.load(Ordering::SeqCst), 1);
        pace.try_close().unwrap();
    }

    #[test]
    fn relocate_fault_injection_rolls_back_and_preserves_object() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static DROPS: AtomicUsize = AtomicUsize::new(0);
        struct Tracked([u8; 200]);
        impl Drop for Tracked {
            fn drop(&mut self) {
                DROPS.fetch_add(1, Ordering::SeqCst);
            }
        }
        struct TrackedBig([u8; 300]);
        impl Drop for TrackedBig {
            fn drop(&mut self) {
                DROPS.fetch_add(1, Ordering::SeqCst);
            }
        }

        // sweep every backend allocation step of `relocate` for
        // both destination branches, new movable page (200B object on
        // a nearly-full 256B page) and dedicated oversize page (300B
        // object). Both counts are probed from a successful run rather
        // than hardcoded, so tail steps (suffix nodes, staged page)
        // are covered too. Every fault must preserve charges, bytes,
        // and drop count; the retry must then succeed without dropping.
        DROPS.store(0, Ordering::SeqCst);
        let probe_calls = {
            let pace = LocalPace::new(Config::new(65536).with_page_size(256)).unwrap();
            let h = pace.insert_movable(Tracked([0x42u8; 200])).unwrap();
            let before = pace.parts().root.backend_calls();
            pace.relocate(h).unwrap();
            pace.parts().root.backend_calls() - before
        };
        DROPS.store(0, Ordering::SeqCst);
        assert!(probe_calls > 6, "probe must exceed the old hardcoded sweep");
        for fail_step in 1..=probe_calls {
            let pace = LocalPace::new(Config::new(65536).with_page_size(256)).unwrap();
            let h = pace.insert_movable(Tracked([0x42u8; 200])).unwrap();
            let before_charged = pace.charged();
            let before_outstanding = pace.outstanding();

            // Page is nearly full (200/256 used), so `relocate` must allocate a new page.
            pace.parts().root.fail_after(fail_step);
            assert_eq!(
                pace.relocate(h),
                Err(Error::BackendFailure),
                "step {fail_step}"
            );
            assert_eq!(pace.charged(), before_charged, "step {fail_step}");
            assert_eq!(pace.outstanding(), before_outstanding, "step {fail_step}");
            assert_eq!(DROPS.load(Ordering::SeqCst), 0);
            assert!(pace.read(h).unwrap().0.iter().all(|&b| b == 0x42));
            pace.relocate(h).unwrap();
            assert_eq!(DROPS.load(Ordering::SeqCst), 0);
            assert!(pace.read(h).unwrap().0.iter().all(|&b| b == 0x42));
            pace.try_close().unwrap();
            assert_eq!(DROPS.load(Ordering::SeqCst), 1);
            DROPS.store(0, Ordering::SeqCst);
        }

        let big_probe_calls = {
            let pace = LocalPace::new(Config::new(65536).with_page_size(256)).unwrap();
            let h = pace.insert_movable(TrackedBig([0x24u8; 300])).unwrap();
            let before = pace.parts().root.backend_calls();
            pace.relocate(h).unwrap();
            pace.parts().root.backend_calls() - before
        };
        DROPS.store(0, Ordering::SeqCst);
        assert!(big_probe_calls > 1);
        for fail_step in 1..=big_probe_calls {
            let pace = LocalPace::new(Config::new(65536).with_page_size(256)).unwrap();
            let h = pace.insert_movable(TrackedBig([0x24u8; 300])).unwrap();
            let before_charged = pace.charged();
            let before_outstanding = pace.outstanding();

            pace.parts().root.fail_after(fail_step);
            assert_eq!(
                pace.relocate(h),
                Err(Error::BackendFailure),
                "big step {fail_step}"
            );
            assert_eq!(pace.charged(), before_charged, "big step {fail_step}");
            assert_eq!(
                pace.outstanding(),
                before_outstanding,
                "big step {fail_step}"
            );
            assert_eq!(DROPS.load(Ordering::SeqCst), 0);
            assert!(pace.read(h).unwrap().0.iter().all(|&b| b == 0x24));
            pace.relocate(h).unwrap();
            assert_eq!(DROPS.load(Ordering::SeqCst), 0);
            assert!(pace.read(h).unwrap().0.iter().all(|&b| b == 0x24));
            pace.try_close().unwrap();
            assert_eq!(DROPS.load(Ordering::SeqCst), 1);
            DROPS.store(0, Ordering::SeqCst);
        }
    }

    #[test]
    fn overlapping_extent_plan_is_rejected() {
        use crate::CheckedLayout;
        use crate::identity::ExtentId;
        use crate::page::Key;
        use crate::slab::SlotKey;

        assert!(CheckedLayout::extents_overlap((16, 32), (32, 32)));
        assert!(CheckedLayout::extents_overlap((16, 32), (0, 20)));
        assert!(!CheckedLayout::extents_overlap((16, 32), (48, 32)));
        assert!(!CheckedLayout::extents_overlap((0, 0), (0, 32)));

        let page_a = SlotKey {
            index: 0,
            generation: 1,
        };
        let page_b = SlotKey {
            index: 1,
            generation: 1,
        };
        let key = Key(InstanceId::unset(), ExtentId::from_raw(1), page_a);
        let src = ExtentLocation {
            page_slot: page_a,
            key,
            offset: 64,
            len: 64,
            ptr: NonNull::dangling(),
        };
        let overlap_same_page = ExtentLocation {
            offset: 96,
            len: 32,
            ..src
        };
        assert_eq!(
            MemoryPool::validate_disjoint_move(src, overlap_same_page),
            Err(Error::Conflict)
        );
        let adjacent_same_page = ExtentLocation {
            offset: 128,
            len: 64,
            ..src
        };
        assert!(MemoryPool::validate_disjoint_move(src, adjacent_same_page).is_ok());
        let same_offset_other_page = ExtentLocation {
            page_slot: page_b,
            ..src
        };
        assert!(MemoryPool::validate_disjoint_move(src, same_offset_other_page).is_ok());
    }
}
