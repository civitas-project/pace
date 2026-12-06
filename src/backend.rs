#![allow(unsafe_code)]

//! Fallible charged backing storage kernel.
//!
//! Exact-layout allocation on top of `std::alloc::alloc`/`dealloc`, with
//! observed `outstanding`/`peak` counters so the backend can be audited
//! independently of the ledger. Every controlled
//! byte is charged before the backend call and committed only after the
//! allocation succeeds; failure injects through `FailSchedule` and rolls back
//! at the ledger layer (caller drops the `Reservation`).
//!
//! Unsafe sites: `alloc::alloc` and `alloc::dealloc` below. SAFETY: the
//! pointer was produced by this backend's `alloc` for exactly this
//! layout, is still owned by this `Allocation`, is deallocated exactly once in
//! `Drop`, and zero-size layouts never call the backend allocator. No raw
//! pointer escapes the module; `Allocation` is the only handle.

use std::alloc::{self, Layout};
use std::marker::PhantomData;
use std::mem::ManuallyDrop;
use std::ptr::NonNull;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering, fence};

use crate::error::Error;
use crate::layout::CheckedLayout;
use crate::resource::{Charge, Ledger, PageRoot};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BackendStats {
    pub outstanding: usize,
    pub peak: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailSchedule {
    None,
    /// Fail the `N`th `alloc` call (1-based), including the first acquisition.
    FailNth(usize),
}

pub struct FallibleBackend {
    stats: Mutex<BackendStats>,
    schedule: Mutex<FailSchedule>,
    calls: Mutex<usize>,
}

impl Default for FallibleBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl FallibleBackend {
    pub fn new() -> Self {
        Self {
            stats: Mutex::new(BackendStats::default()),
            schedule: Mutex::new(FailSchedule::None),
            calls: Mutex::new(0),
        }
    }

    pub fn set_schedule(&self, schedule: FailSchedule) {
        *self.schedule.lock().unwrap() = schedule;
    }

    pub fn stats(&self) -> BackendStats {
        *self.stats.lock().unwrap()
    }

    #[cfg(test)]
    pub(crate) fn calls(&self) -> usize {
        *self.calls.lock().unwrap()
    }

    pub fn allocate<'a>(
        &'a self,
        ledger: &'a Ledger,
        layout: CheckedLayout,
    ) -> Result<Allocation<'a>, Error> {
        let amount = layout.padded_size();
        let reservation = ledger.reserve(amount).ok_or_else(|| Error::LimitExceeded {
            requested: amount,
            available: ledger.available(),
        })?;
        let mut allocation = self.alloc(layout)?;
        allocation.charge = Some(reservation.commit());
        Ok(allocation)
    }

    pub(crate) fn allocate_from_root<'a>(
        &'a self,
        root: &'a PageRoot,
        shard: usize,
        layout: CheckedLayout,
    ) -> Result<Allocation<'a>, Error> {
        let amount = layout.padded_size();
        let reservation =
            root.reserve_budget(shard, amount)
                .ok_or_else(|| Error::LimitExceeded {
                    requested: amount,
                    available: root.ledger().available(),
                })?;
        let mut allocation = self.alloc(layout)?;
        allocation.charge = Some(reservation.commit());
        Ok(allocation)
    }

    fn alloc(&self, layout: CheckedLayout) -> Result<Allocation<'_>, Error> {
        let padded = layout.padded_size();
        let align = layout.align();

        let mut calls = self.calls.lock().unwrap();
        *calls += 1;
        let attempt = *calls;
        drop(calls);

        if *self.schedule.lock().unwrap() == FailSchedule::FailNth(attempt) {
            return Err(Error::BackendFailure);
        }

        let ptr = if padded == 0 {
            // Zero-byte backing: logical only, no allocator call.
            NonNull::dangling()
        } else {
            let layout = Layout::from_size_align(padded, align)
                .expect("CheckedLayout guarantees a valid layout");
            NonNull::new(unsafe { alloc::alloc(layout) }).ok_or(Error::BackendFailure)?
        };

        let mut stats = self.stats.lock().unwrap();
        stats.outstanding += padded;
        stats.peak = stats.peak.max(stats.outstanding);

        Ok(Allocation {
            ptr,
            layout,
            backend: self,
            charge: None,
        })
    }

    pub(crate) fn dealloc_raw(&self, ptr: NonNull<u8>, layout: CheckedLayout) {
        let padded = layout.padded_size();
        if padded == 0 {
            return;
        }
        let layout = Layout::from_size_align(padded, layout.align())
            .expect("CheckedLayout guarantees a valid layout");
        // SAFETY: see module doc; `ptr`/`layout` match the original `alloc` call.
        unsafe { alloc::dealloc(ptr.as_ptr(), layout) };
        let mut stats = self.stats.lock().unwrap();
        stats.outstanding = stats.outstanding.saturating_sub(padded);
    }
}

/// Owning handle to one backend allocation. `Drop` deallocates exactly once.
pub struct Allocation<'b> {
    ptr: NonNull<u8>,
    layout: CheckedLayout,
    backend: &'b FallibleBackend,
    charge: Option<Charge<'b>>,
}

impl<'b> Drop for Allocation<'b> {
    fn drop(&mut self) {
        self.backend.dealloc_raw(self.ptr, self.layout);
    }
}

pub(crate) struct Owned<'a, T> {
    allocation: Allocation<'a>,
    _marker: std::marker::PhantomData<T>,
}

impl<T> Owned<'_, T> {
    pub(crate) fn get(&self) -> &T {
        // SAFETY: allocate_owned initialized T and this borrow is shared.
        unsafe { self.allocation.ptr.cast::<T>().as_ref() }
    }

    pub(crate) fn get_mut(&mut self) -> &mut T {
        // SAFETY: allocate_owned initialized T and this borrow is exclusive.
        unsafe { self.allocation.ptr.cast::<T>().as_mut() }
    }
}

impl FallibleBackend {
    pub(crate) fn allocate_owned<'a, T>(
        &'a self,
        ledger: &'a Ledger,
        value: T,
    ) -> Result<Owned<'a, T>, Error> {
        assert_ne!(std::mem::size_of::<T>(), 0);
        let layout =
            CheckedLayout::from_size_align(std::mem::size_of::<T>(), std::mem::align_of::<T>())
                .expect("type layout is valid");
        let allocation = self.allocate(ledger, layout)?;
        // SAFETY: allocation has T's layout and is exclusively owned here.
        unsafe { allocation.ptr.cast::<T>().as_ptr().write(value) };
        Ok(Owned {
            allocation,
            _marker: std::marker::PhantomData,
        })
    }
}

impl<T> Drop for Owned<'_, T> {
    fn drop(&mut self) {
        // SAFETY: allocate_owned initialized this T, which is dropped exactly once.
        unsafe { self.allocation.ptr.cast::<T>().as_ptr().drop_in_place() };
    }
}

struct SharedInner<'a, T> {
    refs: AtomicUsize,
    allocation: ManuallyDrop<Allocation<'a>>,
    data: T,
}

/// Fallibly allocated, budget-charged reference-counted handle.
///
/// Cloning increments the atomic refcount without allocating. Dropping the last
/// handle drops `T` in place and then deallocates and releases the ledger charge.
pub(crate) struct SharedOwned<'a, T> {
    ptr: NonNull<SharedInner<'a, T>>,
    _marker: PhantomData<T>,
}

impl<'a, T> SharedOwned<'a, T> {
    fn refs(&self) -> &AtomicUsize {
        // SAFETY: `self.ptr` stays valid until the last handle drops after an
        // Acquire fence; place projection borrows only the `refs` field.
        unsafe { &(*self.ptr.as_ptr()).refs }
    }

    pub(crate) fn get(&self) -> &T {
        // SAFETY: `self.ptr` points to an initialized `SharedInner` for as long
        // as any `SharedOwned` handle exists.
        unsafe { &(*self.ptr.as_ptr()).data }
    }

    pub(crate) fn ptr_eq(a: &Self, b: &Self) -> bool {
        std::ptr::eq(a.ptr.as_ptr(), b.ptr.as_ptr())
    }
}

impl<T> Clone for SharedOwned<'_, T> {
    fn clone(&self) -> Self {
        let prev = self.refs().fetch_add(1, Ordering::Relaxed);
        if prev > isize::MAX as usize {
            std::process::abort();
        }
        Self {
            ptr: self.ptr,
            _marker: PhantomData,
        }
    }
}

impl<T> Drop for SharedOwned<'_, T> {
    fn drop(&mut self) {
        if self.refs().fetch_sub(1, Ordering::Release) != 1 {
            return;
        }
        fence(Ordering::Acquire);
        let ptr = self.ptr.as_ptr();
        struct FreeInner<'a, T>(*mut SharedInner<'a, T>);
        impl<'a, T> Drop for FreeInner<'a, T> {
            fn drop(&mut self) {
                // SAFETY: Acquire fence guarantees this is the sole remaining owner;
                // `data` has already been dropped (or panicked during drop), and
                // `allocation` is taken once here so backing is deallocated and its
                // charge returned after `data` is gone.
                let allocation = ManuallyDrop::into_inner(unsafe {
                    std::ptr::read(&raw const (*self.0).allocation)
                });
                drop(allocation);
            }
        }
        let _free = FreeInner(ptr);
        // SAFETY: sole remaining owner after Acquire fence; `data` was initialized
        // in `allocate_shared` and is dropped in place before `_free` runs.
        unsafe { std::ptr::drop_in_place(&raw mut (*ptr).data) };
    }
}

impl FallibleBackend {
    pub(crate) fn allocate_shared<'a, T>(
        &'a self,
        ledger: &'a Ledger,
        data: T,
    ) -> Result<SharedOwned<'a, T>, (Error, T)> {
        assert_ne!(std::mem::size_of::<SharedInner<'a, T>>(), 0);
        let layout = CheckedLayout::from_size_align(
            std::mem::size_of::<SharedInner<'a, T>>(),
            std::mem::align_of::<SharedInner<'a, T>>(),
        )
        .expect("SharedInner layout is valid");
        let allocation = match self.allocate(ledger, layout) {
            Ok(allocation) => allocation,
            Err(error) => return Err((error, data)),
        };
        let ptr = allocation.ptr.cast::<SharedInner<'a, T>>();
        // SAFETY: `allocation` has exact `SharedInner<'a, T>` layout and is
        // uniquely owned here; `allocation` is moved into `ManuallyDrop` after
        // copying out `ptr`.
        unsafe {
            ptr.as_ptr().write(SharedInner {
                refs: AtomicUsize::new(1),
                allocation: ManuallyDrop::new(allocation),
                data,
            });
        }
        Ok(SharedOwned {
            ptr,
            _marker: PhantomData,
        })
    }

    /// Allocates raw charged backing using `PageRoot` (routing through `CreditBank`
    /// shards when active). Caller must release via `FallibleBackend::deallocate_raw`
    /// (or drop via `StagedRawAllocation` on rollback).
    pub(crate) fn allocate_raw_on(
        &self,
        root: &PageRoot,
        shard: usize,
        layout: CheckedLayout,
    ) -> Result<RawAllocation, Error> {
        let alloc = self.allocate_from_root(root, shard, layout)?;
        Ok(alloc.into_raw())
    }

    /// Deallocates `raw` and returns its padded size charge to `ledger` AFTER
    /// `dealloc_raw`.
    pub(crate) fn deallocate_raw(&self, ledger: &Ledger, raw: RawAllocation) {
        let amount = raw.layout.padded_size();
        self.dealloc_raw(raw.ptr, raw.layout);
        ledger.release_charged(amount);
    }

    pub(crate) fn allocate_raw_owned_on<T>(
        &self,
        root: &PageRoot,
        shard: usize,
        value: T,
    ) -> Result<RawOwned<T>, (Error, T)> {
        assert_ne!(std::mem::size_of::<T>(), 0);
        let layout =
            CheckedLayout::from_size_align(std::mem::size_of::<T>(), std::mem::align_of::<T>())
                .expect("type layout is valid");
        let raw = match self.allocate_raw_on(root, shard, layout) {
            Ok(raw) => raw,
            Err(error) => return Err((error, value)),
        };
        // SAFETY: `raw` has exact `T` layout and is uniquely owned here.
        unsafe { raw.ptr.cast::<T>().as_ptr().write(value) };
        Ok(RawOwned {
            raw,
            _marker: PhantomData,
        })
    }
}

impl<'b> Allocation<'b> {
    fn into_raw(mut self) -> RawAllocation {
        let ptr = self.ptr;
        let layout = self.layout;
        if let Some(charge) = self.charge.take() {
            let _ = charge.into_raw_amount();
        }
        std::mem::forget(self);
        RawAllocation { ptr, layout }
    }
}

/// Lifetime-free charged allocation handle for movable root-owned structures.
/// Must be explicitly released via `FallibleBackend::deallocate_raw` unless
/// deliberately retained on incomplete close.
pub(crate) struct RawAllocation {
    ptr: NonNull<u8>,
    layout: CheckedLayout,
}

// SAFETY: `RawAllocation` uniquely owns its heap block from the
// thread-safe global allocator and exposes no unsynchronized interior mutation.
unsafe impl Send for RawAllocation {}
// SAFETY: `&RawAllocation` only reads immutable `ptr`/`layout`;
// synchronized payload access is governed by higher-level leases/mutexes.
unsafe impl Sync for RawAllocation {}

impl RawAllocation {
    pub(crate) fn ptr(&self) -> NonNull<u8> {
        self.ptr
    }

    pub(crate) fn layout(&self) -> CheckedLayout {
        self.layout
    }
}

/// Lifetime-free charged `T` allocation for movable root-owned structures.
pub(crate) struct RawOwned<T> {
    raw: RawAllocation,
    _marker: PhantomData<T>,
}

// SAFETY: `RawOwned<T>` has unique ownership of one `T` (analogous
// to `Box<T>`), so transferring ownership across threads requires `T: Send`.
unsafe impl<T: Send> Send for RawOwned<T> {}
// SAFETY: sharing `&RawOwned<T>` only exposes `&T`, requiring `T: Sync`.
unsafe impl<T: Sync> Sync for RawOwned<T> {}

impl<T> RawOwned<T> {
    pub(crate) fn get(&self) -> &T {
        // SAFETY: `allocate_raw_owned` initialized `T`; shared borrow follows Rust aliasing.
        unsafe { self.raw.ptr.cast::<T>().as_ref() }
    }

    pub(crate) fn get_mut(&mut self) -> &mut T {
        // SAFETY: `allocate_raw_owned` initialized `T`; exclusive borrow follows Rust aliasing.
        unsafe { self.raw.ptr.cast::<T>().as_mut() }
    }

    pub(crate) fn drop_and_free(self, backend: &FallibleBackend, ledger: &Ledger) {
        // SAFETY: `T` is initialized and owned uniquely here; drop in place
        // before deallocating `self.raw`.
        unsafe { self.raw.ptr.cast::<T>().as_ptr().drop_in_place() };
        backend.deallocate_raw(ledger, self.raw);
    }

    pub(crate) fn take_and_free(self, backend: &FallibleBackend, ledger: &Ledger) -> T {
        // SAFETY: `T` is initialized and owned uniquely here; read moves `T`
        // out once before deallocating `self.raw`.
        let value = unsafe { self.raw.ptr.cast::<T>().as_ptr().read() };
        backend.deallocate_raw(ledger, self.raw);
        value
    }
}

/// RAII staging guard for `RawOwned<T>` during fallible preparation.
/// Automatically drops `T` and frees its charge if dropped uncommitted.
pub(crate) struct StagedRawOwned<'r, T> {
    inner: Option<RawOwned<T>>,
    backend: &'r FallibleBackend,
    ledger: &'r Ledger,
}

impl<'r, T> StagedRawOwned<'r, T> {
    pub(crate) fn allocate(root: &'r PageRoot, value: T) -> Result<Self, (Error, T)> {
        Self::allocate_on(root, crate::resource::current_shard(), value)
    }

    pub(crate) fn allocate_on(
        root: &'r PageRoot,
        shard: usize,
        value: T,
    ) -> Result<Self, (Error, T)> {
        let raw = root.backend().allocate_raw_owned_on(root, shard, value)?;
        Ok(Self {
            inner: Some(raw),
            backend: root.backend(),
            ledger: root.ledger(),
        })
    }

    pub(crate) fn get(&self) -> &T {
        self.inner.as_ref().expect("staged value present").get()
    }

    pub(crate) fn get_mut(&mut self) -> &mut T {
        self.inner.as_mut().expect("staged value present").get_mut()
    }

    pub(crate) fn commit(mut self) -> RawOwned<T> {
        self.inner.take().expect("staged value committed once")
    }
}

impl<T> Drop for StagedRawOwned<'_, T> {
    fn drop(&mut self) {
        if let Some(raw) = self.inner.take() {
            raw.drop_and_free(self.backend, self.ledger);
        }
    }
}

/// RAII staging guard for `RawAllocation` during fallible preparation.
pub(crate) struct StagedRawAllocation<'r> {
    inner: Option<RawAllocation>,
    backend: &'r FallibleBackend,
    ledger: &'r Ledger,
}

impl<'r> StagedRawAllocation<'r> {
    pub(crate) fn allocate(root: &'r PageRoot, layout: CheckedLayout) -> Result<Self, Error> {
        let raw = root
            .backend()
            .allocate_raw_on(root, crate::resource::current_shard(), layout)?;
        Ok(Self {
            inner: Some(raw),
            backend: root.backend(),
            ledger: root.ledger(),
        })
    }

    pub(crate) fn ptr(&self) -> NonNull<u8> {
        self.inner
            .as_ref()
            .expect("staged allocation present")
            .ptr()
    }

    pub(crate) fn commit(mut self) -> RawAllocation {
        self.inner.take().expect("staged allocation committed once")
    }
}

impl Drop for StagedRawAllocation<'_> {
    fn drop(&mut self) {
        if let Some(raw) = self.inner.take() {
            self.backend.deallocate_raw(self.ledger, raw);
        }
    }
}

/// Computes a provenance-preserving slot pointer inside `[base, base + page_size)`
/// after checking offset bounds and alignment.
pub(crate) fn slot_ptr_for_extent(
    base: NonNull<u8>,
    page_size: usize,
    offset: usize,
    size: usize,
    align: usize,
) -> NonNull<u8> {
    if size == 0 {
        panic!("zero-size types must use dangling_aligned_ptr");
    }
    let end = offset.checked_add(size).expect("extent end overflow");
    assert!(end <= page_size, "extent out of page bounds");
    // SAFETY: `offset < page_size` is within the allocated page backing `base`.
    let ptr = unsafe { base.as_ptr().add(offset) };
    assert_eq!((ptr as usize) & (align - 1), 0, "slot pointer unaligned");
    // SAFETY: `base` is non-null and `ptr` is within the same allocation.
    unsafe { NonNull::new_unchecked(ptr) }
}

/// Returns an aligned non-null dangling pointer for a zero-size type `T`.
pub(crate) fn dangling_aligned_ptr<T>() -> NonNull<u8> {
    assert_eq!(std::mem::size_of::<T>(), 0);
    NonNull::<T>::dangling().cast::<u8>()
}

/// Initializes a typed slot with `value`.
///
/// # Safety
/// `slot_ptr` must be valid for writes of `T`, properly aligned for `T`,
/// currently uninitialized/vacant, and exclusively owned by the caller.
pub(crate) unsafe fn slot_init<T>(slot_ptr: NonNull<u8>, value: T) {
    // SAFETY: caller guarantees alignment, size, exclusivity, and writability.
    unsafe { slot_ptr.cast::<T>().as_ptr().write(value) };
}

/// Forms a shared reference `&'a T` to an initialized slot.
///
/// # Safety
/// `slot_ptr` must point to an initialized `T` valid for `'a`, with no
/// concurrent mutable borrow, move, or drop during `'a`.
pub(crate) unsafe fn slot_read<'a, T>(slot_ptr: NonNull<u8>) -> &'a T {
    // SAFETY: caller guarantees initialization, alignment, lifetime `'a`, and no alias.
    unsafe { slot_ptr.cast::<T>().as_ref() }
}

/// Forms an exclusive reference `&'a mut T` to an initialized slot.
///
/// # Safety
/// `slot_ptr` must point to an initialized `T` valid for `'a`, with exclusive
/// access (no other read, write, move, or drop) during `'a`.
pub(crate) unsafe fn slot_write<'a, T>(slot_ptr: NonNull<u8>) -> &'a mut T {
    // SAFETY: caller guarantees initialization, alignment, lifetime `'a`, and exclusivity.
    unsafe { slot_ptr.cast::<T>().as_mut() }
}

/// Drops an initialized `T` in place at `slot_ptr`.
///
/// # Safety
/// `slot_ptr` must point to a currently initialized, aligned `T` owned
/// exclusively by the caller; caller must never drop or read it again.
pub(crate) unsafe fn slot_drop_in_place<T>(slot_ptr: NonNull<u8>) {
    if std::mem::needs_drop::<T>() {
        // SAFETY: caller guarantees initialized `T`, alignment, and unique drop ownership.
        unsafe { slot_ptr.cast::<T>().as_ptr().drop_in_place() };
    }
}

/// Transfers an initialized `T: Unpin` from `src` to disjoint `dst`.
///
/// # Safety
/// Both `src` and `dst` must be aligned for `T`, non-overlapping, `src` initialized,
/// `dst` writable, and `src` must not be read or dropped afterwards.
pub(crate) unsafe fn slot_move<T>(src: NonNull<u8>, dst: NonNull<u8>) {
    if std::mem::size_of::<T>() == 0 {
        return;
    }
    // SAFETY: caller guarantees non-overlapping, alignment, initialized `src`, writable `dst`.
    unsafe {
        std::ptr::copy_nonoverlapping(src.as_ptr(), dst.as_ptr(), std::mem::size_of::<T>());
    }
}

/// Copies `dst.len()` bytes starting at `offset` from initialized `buf_ptr` (`buf_cap`).
///
/// # Safety
/// `buf_ptr` must point to an initialized byte buffer of at least `buf_cap` bytes
/// with no concurrent writer mutating `[offset, offset + dst.len())`.
pub(crate) unsafe fn raw_read_bytes(
    buf_ptr: NonNull<u8>,
    buf_cap: usize,
    offset: usize,
    dst: &mut [u8],
) {
    let end = offset.checked_add(dst.len()).expect("stream read overflow");
    assert!(end <= buf_cap, "stream segment read out of bounds");
    if dst.is_empty() {
        return;
    }
    // SAFETY: validated `[offset, end) <= buf_cap` and `dst` is non-overlapping.
    unsafe {
        std::ptr::copy_nonoverlapping(buf_ptr.as_ptr().add(offset), dst.as_mut_ptr(), dst.len());
    }
}

/// Overwrites `src.len()` bytes starting at `offset` inside `buf_ptr` (`buf_cap`).
///
/// # Safety
/// Caller must guarantee exclusive access to `[offset, offset + src.len())` inside
/// `buf_ptr` (e.g. via `EffectAccess::ByteRangeWrite` exclusion) and `buf_cap` bounds.
pub(crate) unsafe fn raw_write_bytes_disjoint(
    buf_ptr: NonNull<u8>,
    buf_cap: usize,
    offset: usize,
    src: &[u8],
) {
    let end = offset
        .checked_add(src.len())
        .expect("stream write overflow");
    assert!(end <= buf_cap, "stream segment write out of bounds");
    if src.is_empty() {
        return;
    }
    // SAFETY: validated `[offset, end) <= buf_cap` and disjoint exclusion on the byte range.
    unsafe {
        std::ptr::copy_nonoverlapping(src.as_ptr(), buf_ptr.as_ptr().add(offset), src.len());
    }
}

/// Fills `len` bytes starting at `offset` inside uniquely owned `buf_ptr` with `fill`.
///
/// # Safety
/// Caller guarantees exclusive ownership of `buf_ptr` and `[offset, offset + len) <= buf_cap`.
pub(crate) unsafe fn raw_fill_bytes(
    buf_ptr: NonNull<u8>,
    buf_cap: usize,
    offset: usize,
    len: usize,
    fill: u8,
) {
    let end = offset.checked_add(len).expect("stream fill overflow");
    assert!(end <= buf_cap, "stream fill out of bounds");
    if len == 0 {
        return;
    }
    // SAFETY: validated `[offset, end) <= buf_cap` and exclusive ownership.
    unsafe {
        std::ptr::write_bytes(buf_ptr.as_ptr().add(offset), fill, len);
    }
}

/// Shifts `count` bytes from `src_off` to `dst_off` inside uniquely owned `buf_ptr`.
///
/// # Safety
/// Caller guarantees exclusive ownership and `[src_off..src_off+count], [dst_off..dst_off+count] <= buf_cap`.
pub(crate) unsafe fn raw_shift_within(
    buf_ptr: NonNull<u8>,
    buf_cap: usize,
    dst_off: usize,
    src_off: usize,
    count: usize,
) {
    let src_end = src_off.checked_add(count).expect("shift src overflow");
    let dst_end = dst_off.checked_add(count).expect("shift dst overflow");
    assert!(
        src_end <= buf_cap && dst_end <= buf_cap,
        "stream shift out of bounds"
    );
    if count == 0 || src_off == dst_off {
        return;
    }
    // SAFETY: validated both ranges within `buf_cap` and exclusive buffer ownership.
    unsafe {
        std::ptr::copy(
            buf_ptr.as_ptr().add(src_off),
            buf_ptr.as_ptr().add(dst_off),
            count,
        );
    }
}

/// Type-erased, `L`-charged owned `FnOnce(&Ctx) + Send + 'static` task payload.
/// Uses zero-byte allocation cleanly for ZST closures while preserving exact drop/run.
pub(crate) struct RawJob<Ctx> {
    raw: Option<RawAllocation>,
    zst_ptr: NonNull<u8>,
    run_fn: unsafe fn(Option<RawAllocation>, NonNull<u8>, &FallibleBackend, &Ledger, &Ctx),
    drop_fn: unsafe fn(Option<RawAllocation>, NonNull<u8>, &FallibleBackend, &Ledger),
    _ctx: PhantomData<fn(&Ctx)>,
}

// SAFETY: `RawJob<Ctx>` is constructed exclusively from
// `F: FnOnce(&Ctx) + Send + 'static` and `Ctx: Sync` (caller context passed by `&Ctx`).
unsafe impl<Ctx: Sync> Send for RawJob<Ctx> {}

impl<Ctx> RawJob<Ctx> {
    pub(crate) fn allocate<F: FnOnce(&Ctx) + Send + 'static>(
        root: &PageRoot,
        shard: usize,
        func: F,
    ) -> Result<Self, (Error, F)> {
        unsafe fn run_typed<Ctx, F: FnOnce(&Ctx)>(
            raw: Option<RawAllocation>,
            zst_ptr: NonNull<u8>,
            backend: &FallibleBackend,
            ledger: &Ledger,
            ctx: &Ctx,
        ) {
            let ptr = match &raw {
                Some(r) => r.ptr().cast::<F>(),
                None => zst_ptr.cast::<F>(),
            };
            // SAFETY: `ptr` holds an initialized `F` owned exclusively by this `RawJob`.
            // Move `F` out and free `raw` BEFORE running `func(ctx)` so budget
            // accounting is already released when user code runs.
            let func = unsafe { ptr.as_ptr().read() };
            if let Some(r) = raw {
                backend.deallocate_raw(ledger, r);
            }
            func(ctx);
        }

        unsafe fn drop_typed<F>(
            raw: Option<RawAllocation>,
            zst_ptr: NonNull<u8>,
            backend: &FallibleBackend,
            ledger: &Ledger,
        ) {
            struct AllocationGuard<'a> {
                raw: Option<RawAllocation>,
                backend: &'a FallibleBackend,
                ledger: &'a Ledger,
            }
            impl Drop for AllocationGuard<'_> {
                fn drop(&mut self) {
                    if let Some(raw) = self.raw.take() {
                        self.backend.deallocate_raw(self.ledger, raw);
                    }
                }
            }
            let ptr = match &raw {
                Some(r) => r.ptr().cast::<F>(),
                None => zst_ptr.cast::<F>(),
            };
            let _allocation = AllocationGuard {
                raw,
                backend,
                ledger,
            };
            // SAFETY: `ptr` holds an initialized `F` owned exclusively here;
            // drop in place before deallocating `raw`.
            unsafe { ptr.as_ptr().drop_in_place() };
        }

        if std::mem::size_of::<F>() == 0 {
            let zst_ptr = dangling_aligned_ptr::<F>();
            // SAFETY: `F` is a ZST and `zst_ptr` is aligned and non-null.
            unsafe { zst_ptr.cast::<F>().as_ptr().write(func) };
            Ok(Self {
                raw: None,
                zst_ptr,
                run_fn: run_typed::<Ctx, F>,
                drop_fn: drop_typed::<F>,
                _ctx: PhantomData,
            })
        } else {
            let layout =
                CheckedLayout::from_size_align(std::mem::size_of::<F>(), std::mem::align_of::<F>())
                    .expect("job closure layout valid");
            let raw = match root.backend().allocate_raw_on(root, shard, layout) {
                Ok(r) => r,
                Err(e) => return Err((e, func)),
            };
            // SAFETY: `raw` has exact `F` layout and is uniquely owned here.
            unsafe { raw.ptr().cast::<F>().as_ptr().write(func) };
            Ok(Self {
                raw: Some(raw),
                zst_ptr: NonNull::dangling(),
                run_fn: run_typed::<Ctx, F>,
                drop_fn: drop_typed::<F>,
                _ctx: PhantomData,
            })
        }
    }

    pub(crate) fn run_and_free(self, backend: &FallibleBackend, ledger: &Ledger, ctx: &Ctx) {
        // SAFETY: consumes `self` once; `run_fn` reads `F`, frees backing, and invokes `F(ctx)`.
        unsafe { (self.run_fn)(self.raw, self.zst_ptr, backend, ledger, ctx) };
    }

    pub(crate) fn drop_and_free(self, backend: &FallibleBackend, ledger: &Ledger) {
        // SAFETY: consumes `self` once; `drop_fn` drops `F` without invoking it and frees backing.
        unsafe { (self.drop_fn)(self.raw, self.zst_ptr, backend, ledger) };
    }
}

#[cfg(test)]
mod job_tests {
    use super::*;

    #[test]
    fn panicking_job_destructor_releases_allocation_once() {
        struct PanicDrop(std::sync::Arc<std::sync::atomic::AtomicUsize>);
        impl Drop for PanicDrop {
            fn drop(&mut self) {
                self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                panic!("drop panic");
            }
        }
        let root = PageRoot::new(16384);
        let count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let payload = PanicDrop(count.clone());
        let job = RawJob::allocate(&root, 0, move |_: &()| drop(payload))
            .unwrap_or_else(|_| panic!("job allocation failed"));
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            job.drop_and_free(root.backend(), root.ledger());
        }));
        assert!(result.is_err());
        assert_eq!(count.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!((root.charged(), root.outstanding()), (0, 0));
    }
}
