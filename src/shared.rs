//! Shared multi-threaded PACE root, parallel fast-path, coordination engine,
//! and bounded cooperative worker pool.
//!
//! Lock hierarchy (strict total order):
//! `directory: RwLock<EngineCore>` -> `coord: RwLock<CoordEngine>`.
//! `directory` is held shared (`read()`) for single-object fast admission/release,
//! avoiding global serialization across unrelated objects, and exclusively
//! (`write()`) only for structural mutations (`insert`, `destroy`, `relocate`,
//! `compact`, `close`). `directory` is NEVER held across `Condvar::wait`, and
//! is NEVER acquired while holding `coord`.

use crate::sync_adapter::atomic::{AtomicBool, Ordering};
use crate::sync_adapter::thread;
use crate::sync_adapter::{Arc, Condvar, LockResult, Mutex, RwLock, RwLockWriteGuard};
use std::any::TypeId;
use std::fmt;
use std::marker::PhantomData;
use std::pin::Pin;
use std::ptr::NonNull;

use crate::Error;
use crate::admission::AdmissionGate;
use crate::coordination::{
    CoordEngine, DepSpec, DependencyOutcome, Effect, EffectAccess, EffectTarget, GRANT_LANES,
    GrantNotifications, MAX_REQ_EFFECTS, RequestId, RequestStatus,
};
use crate::dependency::MAX_GROUP_DESTROY;
use crate::identity::{Instance, InstanceId};
use crate::memory::{ExtentLocation, MemoryPool};
use crate::object::{
    AnyHandle, BudgetStats, CloseError, CompactionReport, Config, ConvertError, DestroyOutcome,
    DropFn, EngineCore, Handle, InsertError, LocalPace, ObjectState, ReadAccess, RootDiagnostics,
    RootPhase, WriteAccess, drop_object_outside_lock, invoke_move_disjoint,
};
use crate::reentrancy::{ReentryToken, has_self_conflict, held_entries, holds_slot, overflowed};
use crate::resource::{CreditBank, PageRoot};
use crate::slab::SlotKey;
use crate::stream::StreamId;
use crate::worker::WorkerPool;

fn thread_slot_hint() -> usize {
    // Cached per-thread hash (the TLS cell lives in
    // `resource::current_shard`); admission applies its own modulo.
    // Identical mapping to the previous per-call hash.
    crate::resource::current_shard()
}

mod shared_bridge {
    #![allow(unsafe_code)]

    use std::ops::{Deref, DerefMut};
    use std::pin::Pin;
    use std::ptr::NonNull;

    use super::{SharedPace, SharedReadLease, SharedWriteLease};
    use crate::backend::{slot_read, slot_write};

    // SAFETY: `SharedPace` only inserts/stores objects marked
    // `shareable == true` (`T: Send + Sync + 'static`); all internal `EngineCore`
    // and `CoordEngine` structures are synchronized behind `RwLock`/`Mutex`,
    // and `PageRoot` uses lock-free atomics for budget tracking.
    unsafe impl Send for SharedPace {}
    // SAFETY: `&SharedPace` exposes thread-safe synchronized access
    // to `T: Send + Sync` values through lifetime-bound leases only.
    unsafe impl Sync for SharedPace {}

    /// Claimed on the executing thread after checking canonical in-degree.
    pub(super) struct SendDropTask {
        pub(super) slot: crate::slab::SlotKey,
        pub(super) drop_fn: super::DropFn,
        pub(super) ptr: NonNull<u8>,
    }

    impl SendDropTask {
        pub(super) fn run(self) -> bool {
            super::drop_object_outside_lock(self.drop_fn, self.ptr)
        }
    }

    impl<T: Send + Sync + 'static> SharedReadLease<'_, T> {
        /// Returns a pinned shared reference (`Pin<&T>`).
        pub fn as_pin(&self) -> Pin<&T> {
            // SAFETY: if `!Unpin`, object is pinned for life; if `Unpin`, `Pin::new` is sound.
            unsafe { Pin::new_unchecked(&**self) }
        }
    }

    impl<T: Send + Sync + 'static> Deref for SharedReadLease<'_, T> {
        type Target = T;

        fn deref(&self) -> &Self::Target {
            // SAFETY: `SharedReadLease` maintains `active_readers >= 1` for `'a`,
            // preventing any writer, move, or drop.
            unsafe { slot_read::<T>(self.ptr) }
        }
    }

    impl<T: Send + Sync + 'static> SharedWriteLease<'_, T> {
        /// Returns a pinned mutable reference (`Pin<&mut T>`).
        pub fn as_pin_mut(&mut self) -> Pin<&mut T> {
            // SAFETY: `SharedWriteLease` holds exclusive access and `!Unpin` values
            // stay pinned at `self.ptr`.
            unsafe { Pin::new_unchecked(slot_write::<T>(self.ptr)) }
        }

        /// Returns a pinned shared reference (`Pin<&T>`).
        pub fn as_pin(&self) -> Pin<&T> {
            // SAFETY: object is pinned until destroyed (or `T: Unpin`).
            unsafe { Pin::new_unchecked(&**self) }
        }
    }

    impl<T: Send + Sync + 'static> Deref for SharedWriteLease<'_, T> {
        type Target = T;

        fn deref(&self) -> &Self::Target {
            // SAFETY: `SharedWriteLease` holds exclusive access for `'a`.
            unsafe { slot_read::<T>(self.ptr) }
        }
    }

    impl<T: Send + Sync + 'static> DerefMut for SharedWriteLease<'_, T>
    where
        T: Unpin,
    {
        fn deref_mut(&mut self) -> &mut Self::Target {
            // SAFETY: `T: Unpin` and `SharedWriteLease` holds exclusive access for `'a`.
            unsafe { slot_write::<T>(self.ptr) }
        }
    }
}

use shared_bridge::SendDropTask;

struct DestroyBatch {
    pending: [Option<SlotKey>; MAX_GROUP_DESTROY],
    members: [(usize, usize); MAX_GROUP_DESTROY],
    member_count: usize,
    ready: [usize; MAX_GROUP_DESTROY],
    head: usize,
    tail: usize,
    running: usize,
    limit: usize,
    destroyed: usize,
    error: Option<Error>,
    done: bool,
}

impl DestroyBatch {
    fn new(items: &[AnyHandle], limit: usize, dir: &EngineCore) -> Self {
        let mut pending = [None; MAX_GROUP_DESTROY];
        for (entry, handle) in pending.iter_mut().zip(items) {
            *entry = Some(handle.slot);
        }
        let mut batch = Self {
            pending,
            members: std::array::from_fn(|index| {
                (
                    items
                        .get(index)
                        .map_or(usize::MAX, |handle| handle.slot.index),
                    index,
                )
            }),
            member_count: items.len(),
            ready: [0; MAX_GROUP_DESTROY],
            head: 0,
            tail: 0,
            running: 0,
            limit,
            destroyed: 0,
            error: None,
            done: false,
        };
        batch.members[..batch.member_count].sort_unstable();
        for (index, handle) in items.iter().enumerate() {
            let obj = dir
                .objects
                .get(handle.slot)
                .expect("marked group member")
                .get();
            if dir.graph.in_degree(obj.graph_node) == 0 {
                batch.enqueue(index);
            }
        }
        batch
    }

    fn enqueue(&mut self, index: usize) {
        self.ready[self.tail] = index;
        self.tail += 1;
    }

    fn claim_ready(&mut self, dir: &EngineCore) -> Option<SendDropTask> {
        if self.head == self.tail {
            return None;
        }
        let slot = self.pending[self.ready[self.head]]
            .take()
            .expect("ready group member");
        self.head += 1;
        let obj = dir.objects.get(slot).expect("marked group member").get();
        self.running += 1;
        Some(SendDropTask {
            slot,
            ptr: obj.ptr,
            drop_fn: obj.drop_fn,
        })
    }

    fn finish(
        &mut self,
        dir: &mut EngineCore,
        root: &PageRoot,
        slot: SlotKey,
        outcome: DestroyOutcome,
    ) {
        match dir.finish_destroy_with_ready(root, slot, outcome, |ready| {
            if let Ok(member) = self.members[..self.member_count]
                .binary_search_by_key(&ready.index, |&(index, _)| index)
            {
                let index = self.members[member].1;
                if self.pending[index] == Some(ready) {
                    self.enqueue(index);
                }
            }
        }) {
            Ok(()) => self.destroyed += 1,
            Err(error) => {
                self.error.get_or_insert(error);
            }
        }
        self.running -= 1;
    }

    fn pending_slots(&self) -> [Option<SlotKey>; MAX_GROUP_DESTROY] {
        self.pending
    }

    fn finish_blocked(&mut self, dir: &mut EngineCore, root: &PageRoot) {
        for slot in self.pending.iter_mut().filter_map(Option::take) {
            let error = dir
                .finish_destroy(root, slot, DestroyOutcome::BlockedByDependency)
                .unwrap_err();
            self.error.get_or_insert(error);
        }
        self.done = true;
    }

    fn result(self) -> Result<usize, Error> {
        self.error.map_or(Ok(self.destroyed), Err)
    }
}

const MAX_MOVE_BATCH: usize = 16;

struct MovePlan {
    key: SlotKey,
    src: ExtentLocation,
    dst: ExtentLocation,
    move_fn: unsafe fn(NonNull<u8>, NonNull<u8>),
}

enum MoveState {
    Pending(MovePlan),
    Claimed,
    Executed(MovePlan, bool),
}

struct MoveBatch {
    plans: [Option<MoveState>; MAX_MOVE_BATCH],
    running: usize,
    limit: usize,
}

impl MoveBatch {
    fn claim(&mut self) -> Option<(usize, MovePlan)> {
        if self.running == self.limit {
            return None;
        }
        let index = self
            .plans
            .iter()
            .position(|plan| matches!(plan, Some(MoveState::Pending(_))))?;
        let Some(MoveState::Pending(plan)) = self.plans[index].replace(MoveState::Claimed) else {
            unreachable!("pending move selection");
        };
        self.running += 1;
        Some((index, plan))
    }

    fn complete(&self) -> bool {
        self.plans
            .iter()
            .all(|plan| matches!(plan, None | Some(MoveState::Executed(..))))
    }
}

#[allow(clippy::large_enum_variant)] // Inline, allocation-free publication.
enum Batch {
    Destroy(DestroyBatch),
    Move(MoveBatch),
}

struct SharedInner {
    root: PageRoot,
    instance: InstanceId,
    warm_pages: usize,
    admission: AdmissionGate,
    directory: RwLock<EngineCore>,
    coord: CoordRegistry,
    workers: WorkerPool,
    batch: Mutex<Option<Batch>>,
    batch_done: Condvar,
    #[cfg(test)]
    move_observer: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    close_progress: AtomicBool,
}

struct CoordRegistry {
    engine: RwLock<CoordEngine>,
    wait: CoordWait,
}

#[derive(Default)]
struct CoordWait {
    registration: WaitLane,
    requests: [WaitLane; GRANT_LANES],
}

impl CoordWait {
    fn ticket(&self) -> Result<WaitTicket<'_>, Error> {
        self.registration.ticket()
    }

    fn request_ticket(&self, id: RequestId) -> Result<WaitTicket<'_>, Error> {
        self.requests[id.wait_lane()].ticket()
    }

    fn notify_grants(&self, notifications: GrantNotifications) {
        if notifications.lanes != 0 {
            self.publish_lanes(notifications.lanes, None);
        }
    }

    fn publish_lanes(&self, lanes: u16, mut own: Option<&mut WaitTicket<'_>>) {
        let mut publish = |lane: &WaitLane| {
            let epoch = own
                .as_deref_mut()
                .filter(|ticket| std::ptr::eq(ticket.lane, lane))
                .map(|ticket| &mut ticket.epoch);
            lane.publish(epoch);
        };
        publish(&self.registration);
        for (index, lane) in self.requests.iter().enumerate() {
            if lanes & (1 << index) != 0 {
                publish(lane);
            }
        }
    }
}

#[derive(Default)]
struct WaitLane {
    state: Mutex<WaitState>,
    cv: Condvar,
}

#[derive(Default)]
struct WaitState {
    epoch: u64,
    tickets: usize,
}

struct WaitTicket<'a> {
    lane: &'a WaitLane,
    epoch: u64,
}

impl WaitLane {
    fn ticket(&self) -> Result<WaitTicket<'_>, Error> {
        let state = self.state.lock().map_err(|_| Error::Closed)?;
        let mut state = self
            .cv
            .wait_while(state, |state| state.epoch == u64::MAX)
            .map_err(|_| Error::Closed)?;
        state.tickets = state.tickets.checked_add(1).ok_or(Error::Conflict)?;
        Ok(WaitTicket {
            lane: self,
            epoch: state.epoch,
        })
    }

    fn publish(&self, own_epoch: Option<&mut u64>) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        // MAX invalidates all outstanding tickets. Only the last ticket may
        // reset the epoch, so no ticket can compare equal across a reset.
        let prior = state.epoch;
        state.epoch = if state.tickets == 0 {
            0
        } else {
            state.epoch.saturating_add(1)
        };
        if let Some(epoch) = own_epoch
            && *epoch == prior
            && state.epoch != u64::MAX
        {
            *epoch = state.epoch;
        }
        self.cv.notify_all();
    }
}

impl WaitTicket<'_> {
    fn wait(self) -> Result<(), Error> {
        let state = self.lane.state.lock().map_err(|_| Error::Closed)?;
        if state.epoch == self.epoch {
            drop(self.lane.cv.wait(state).map_err(|_| Error::Closed)?);
        }
        Ok(())
    }
}

impl Drop for WaitTicket<'_> {
    fn drop(&mut self) {
        let mut state = self.lane.state.lock().unwrap_or_else(|e| e.into_inner());
        state.tickets -= 1;
        if state.tickets == 0 && state.epoch == u64::MAX {
            state.epoch = 0;
            self.lane.cv.notify_all();
        }
    }
}

impl CoordRegistry {
    fn new(instance: InstanceId) -> Self {
        Self {
            engine: RwLock::new(CoordEngine::new(instance)),
            wait: CoordWait::default(),
        }
    }

    fn lock(&self) -> LockResult<RwLockWriteGuard<'_, CoordEngine>> {
        self.engine.write()
    }
}

/// Multi-threaded synchronized PACE root (`Send + Sync`).
pub struct SharedPace {
    inner: Option<SharedInner>,
}

impl fmt::Debug for SharedPace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(s) = self.inner.as_ref() {
            f.debug_struct("SharedPace")
                .field("instance", &s.instance.raw())
                .field("charged", &s.root.charged())
                .field("limit", &s.root.limit())
                .finish()
        } else {
            f.debug_struct("SharedPace").field("moved", &true).finish()
        }
    }
}

/// Thread-safe shared read borrow guard tied to `&'a SharedPace`.
pub struct SharedReadLease<'a, T: Send + Sync + 'static> {
    ptr: NonNull<u8>,
    pace: &'a SharedPace,
    handle: Handle<T>,
    req_id: Option<RequestId>,
    retire_on_drop: bool,
    _reentry: Option<ReentryToken>,
    _marker: PhantomData<&'a T>,
}

impl<T: Send + Sync + fmt::Debug + 'static> fmt::Debug for SharedReadLease<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("SharedReadLease").field(&**self).finish()
    }
}

impl<T: Send + Sync + 'static> Drop for SharedReadLease<'_, T> {
    fn drop(&mut self) {
        let outcome = if thread::panicking() {
            Err(Error::Quarantined)
        } else {
            Ok(())
        };
        self.pace
            .release_read_lease(self.handle, self.req_id, self.retire_on_drop, outcome);
    }
}

/// Thread-safe exclusive mutable borrow guard tied to `&'a SharedPace`.
pub struct SharedWriteLease<'a, T: Send + Sync + 'static> {
    ptr: NonNull<u8>,
    pace: &'a SharedPace,
    handle: Handle<T>,
    req_id: Option<RequestId>,
    retire_on_drop: bool,
    outcome: Result<(), Error>,
    _reentry: Option<ReentryToken>,
    _marker: PhantomData<&'a mut T>,
}

impl<T: Send + Sync + fmt::Debug + 'static> fmt::Debug for SharedWriteLease<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("SharedWriteLease").field(&**self).finish()
    }
}

impl<T: Send + Sync + 'static> Drop for SharedWriteLease<'_, T> {
    fn drop(&mut self) {
        if thread::panicking() && self.outcome.is_ok() {
            self.outcome = Err(Error::Quarantined);
        }
        self.pace
            .release_write_lease(self.handle, self.req_id, self.retire_on_drop, self.outcome);
    }
}

mod shared_private {
    use std::any::TypeId;
    use std::ptr::NonNull;

    use crate::coordination::RequestId;
    use crate::identity::InstanceId;
    use crate::slab::SlotKey;

    use super::SharedPace;

    #[derive(Clone, Copy)]
    pub struct SharedBorrowRequest {
        pub(super) instance: InstanceId,
        pub(super) slot: SlotKey,
        pub(super) type_id: TypeId,
        pub(super) is_write: bool,
    }

    pub trait Sealed<'a> {
        type Output;
        fn visit_requests(&self, f: &mut dyn FnMut(SharedBorrowRequest));
        fn build_output(
            self,
            pace: &'a SharedPace,
            req_id: RequestId,
            ptrs: &mut dyn Iterator<Item = NonNull<u8>>,
        ) -> Self::Output;
    }
}

/// Non-`Copy` provisional physical-permission batch guard.
/// Releases all acquired `fast_word` reader/writer permissions and page/ZST
/// leases if dropped without committing after `CoordEngine::accept`.
struct ProvisionalPermBatch<'a> {
    dir: &'a EngineCore,
    coord: &'a CoordEngine,
    wait: &'a CoordWait,
    workers: &'a WorkerPool,
    counter_blocked: bool,
    released: bool,
    lanes: u16,
    entries: [(SlotKey, bool, Option<SlotKey>); MAX_REQ_EFFECTS],
    count: usize,
}

impl<'a> ProvisionalPermBatch<'a> {
    fn new(dir: &'a EngineCore, coord: &'a CoordEngine, pace: &'a SharedPace) -> Self {
        Self {
            dir,
            coord,
            wait: &pace.coord().wait,
            workers: pace.workers(),
            counter_blocked: false,
            released: false,
            lanes: 0,
            entries: [(
                SlotKey {
                    index: 0,
                    generation: 1,
                },
                false,
                None,
            ); MAX_REQ_EFFECTS],
            count: 0,
        }
    }

    fn try_acquire(&mut self, slot: SlotKey, is_write: bool) -> Result<NonNull<u8>, Error> {
        let obj = self
            .dir
            .objects
            .get(slot)
            .ok_or(Error::StaleGeneration)?
            .get();
        if obj.state != ObjectState::Alive {
            return Err(match obj.state {
                ObjectState::BlockedByDependency => Error::DependencyFailed,
                ObjectState::Destroying => Error::Conflict,
                ObjectState::Quarantined(_) => Error::Quarantined,
                ObjectState::Alive => unreachable!(),
            });
        }
        if is_write {
            obj.slow_acquire_write()?;
        } else {
            obj.slow_acquire_read()?;
        }
        let page_slot = obj.extent.map(|e| e.page_slot);
        if let Some(ps) = page_slot {
            if !self.dir.memory.increment_lease(ps) {
                if is_write {
                    let _ = obj.release_write_word();
                } else {
                    let _ = obj.release_read_word();
                }
                self.counter_blocked = true;
                self.record_release(slot);
                return Err(Error::Conflict);
            }
        } else if self
            .dir
            .zst_active_leases
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_add(1))
            .is_err()
        {
            if is_write {
                let _ = obj.release_write_word();
            } else {
                let _ = obj.release_read_word();
            }
            self.counter_blocked = true;
            self.record_release(slot);
            return Err(Error::Conflict);
        }
        self.entries[self.count] = (slot, is_write, page_slot);
        self.count += 1;
        Ok(obj.ptr)
    }

    fn commit(mut self) {
        self.count = 0;
    }

    fn record_release(&mut self, slot: SlotKey) {
        self.released = true;
        self.lanes |= self.coord.release_permission(slot);
    }

    fn release_perms(&mut self) {
        while self.count != 0 {
            self.count -= 1;
            let (slot, is_write, page_slot) = self.entries[self.count];
            if let Some(entry) = self.dir.objects.get(slot) {
                let o = entry.get();
                if is_write {
                    let _ = o.release_write_word();
                } else {
                    let _ = o.release_read_word();
                }
            }
            if let Some(ps) = page_slot {
                let _ = self.dir.memory.decrement_lease_shared(ps);
            } else {
                self.dir.zst_active_leases.fetch_sub(1, Ordering::SeqCst);
            }
            self.record_release(slot);
        }
    }

    fn rollback_before_wait(mut self, ticket: &mut WaitTicket<'_>) {
        self.release_perms();
        if std::mem::take(&mut self.released) {
            self.wait.publish_lanes(self.lanes, Some(ticket));
            self.workers.request_scan();
        }
    }
}

impl Drop for ProvisionalPermBatch<'_> {
    fn drop(&mut self) {
        self.release_perms();
        if self.released {
            self.wait.publish_lanes(self.lanes, None);
            self.workers.request_scan();
        }
    }
}

use shared_private::SharedBorrowRequest;

/// Sealed trait for validated heterogeneous multi-resource batch borrows on `SharedPace`.
pub trait SharedBorrowSet<'a>: shared_private::Sealed<'a, Output = Self::Out> {
    /// Lease tuple type produced by a successful all-or-none borrow.
    type Out;
}

impl<'a, T: Send + Sync + 'static> shared_private::Sealed<'a> for ReadAccess<T> {
    type Output = SharedReadLease<'a, T>;

    fn visit_requests(&self, f: &mut dyn FnMut(SharedBorrowRequest)) {
        f(SharedBorrowRequest {
            instance: self.0.instance,
            slot: self.0.slot,
            type_id: TypeId::of::<T>(),
            is_write: false,
        });
    }

    fn build_output(
        self,
        pace: &'a SharedPace,
        req_id: RequestId,
        ptrs: &mut dyn Iterator<Item = NonNull<u8>>,
    ) -> Self::Output {
        SharedReadLease {
            ptr: ptrs.next().expect("validated borrow ptr"),
            pace,
            handle: self.0,
            req_id: Some(req_id),
            retire_on_drop: true,
            _reentry: Some(ReentryToken::record_batch(
                pace.instance(),
                self.0.slot,
                false,
                req_id,
            )),
            _marker: PhantomData,
        }
    }
}

impl<'a, T: Send + Sync + 'static> SharedBorrowSet<'a> for ReadAccess<T> {
    type Out = SharedReadLease<'a, T>;
}

impl<'a, T: Send + Sync + 'static> shared_private::Sealed<'a> for WriteAccess<T> {
    type Output = SharedWriteLease<'a, T>;

    fn visit_requests(&self, f: &mut dyn FnMut(SharedBorrowRequest)) {
        f(SharedBorrowRequest {
            instance: self.0.instance,
            slot: self.0.slot,
            type_id: TypeId::of::<T>(),
            is_write: true,
        });
    }

    fn build_output(
        self,
        pace: &'a SharedPace,
        req_id: RequestId,
        ptrs: &mut dyn Iterator<Item = NonNull<u8>>,
    ) -> Self::Output {
        SharedWriteLease {
            ptr: ptrs.next().expect("validated borrow ptr"),
            pace,
            handle: self.0,
            req_id: Some(req_id),
            retire_on_drop: true,
            outcome: Ok(()),
            _reentry: Some(ReentryToken::record_batch(
                pace.instance(),
                self.0.slot,
                true,
                req_id,
            )),
            _marker: PhantomData,
        }
    }
}

impl<'a, T: Send + Sync + 'static> SharedBorrowSet<'a> for WriteAccess<T> {
    type Out = SharedWriteLease<'a, T>;
}

impl<'a, T: Send + Sync + 'static, const N: usize> shared_private::Sealed<'a>
    for [ReadAccess<T>; N]
{
    type Output = [SharedReadLease<'a, T>; N];

    fn visit_requests(&self, f: &mut dyn FnMut(SharedBorrowRequest)) {
        for req in self {
            req.visit_requests(f);
        }
    }

    fn build_output(
        self,
        pace: &'a SharedPace,
        req_id: RequestId,
        ptrs: &mut dyn Iterator<Item = NonNull<u8>>,
    ) -> Self::Output {
        self.map(|req| req.build_output(pace, req_id, ptrs))
    }
}

impl<'a, T: Send + Sync + 'static, const N: usize> SharedBorrowSet<'a> for [ReadAccess<T>; N] {
    type Out = [SharedReadLease<'a, T>; N];
}

impl<'a, T: Send + Sync + 'static, const N: usize> shared_private::Sealed<'a>
    for [WriteAccess<T>; N]
{
    type Output = [SharedWriteLease<'a, T>; N];

    fn visit_requests(&self, f: &mut dyn FnMut(SharedBorrowRequest)) {
        for req in self {
            req.visit_requests(f);
        }
    }

    fn build_output(
        self,
        pace: &'a SharedPace,
        req_id: RequestId,
        ptrs: &mut dyn Iterator<Item = NonNull<u8>>,
    ) -> Self::Output {
        self.map(|req| req.build_output(pace, req_id, ptrs))
    }
}

impl<'a, T: Send + Sync + 'static, const N: usize> SharedBorrowSet<'a> for [WriteAccess<T>; N] {
    type Out = [SharedWriteLease<'a, T>; N];
}

impl<'a, A: shared_private::Sealed<'a>, B: shared_private::Sealed<'a>> shared_private::Sealed<'a>
    for (A, B)
{
    type Output = (A::Output, B::Output);

    fn visit_requests(&self, f: &mut dyn FnMut(SharedBorrowRequest)) {
        self.0.visit_requests(f);
        self.1.visit_requests(f);
    }

    fn build_output(
        self,
        pace: &'a SharedPace,
        req_id: RequestId,
        ptrs: &mut dyn Iterator<Item = NonNull<u8>>,
    ) -> Self::Output {
        (
            self.0.build_output(pace, req_id, ptrs),
            self.1.build_output(pace, req_id, ptrs),
        )
    }
}

impl<'a, A: SharedBorrowSet<'a>, B: SharedBorrowSet<'a>> SharedBorrowSet<'a> for (A, B) {
    type Out = (A::Out, B::Out);
}

impl<
    'a,
    A: shared_private::Sealed<'a>,
    B: shared_private::Sealed<'a>,
    C: shared_private::Sealed<'a>,
> shared_private::Sealed<'a> for (A, B, C)
{
    type Output = (A::Output, B::Output, C::Output);

    fn visit_requests(&self, f: &mut dyn FnMut(SharedBorrowRequest)) {
        self.0.visit_requests(f);
        self.1.visit_requests(f);
        self.2.visit_requests(f);
    }

    fn build_output(
        self,
        pace: &'a SharedPace,
        req_id: RequestId,
        ptrs: &mut dyn Iterator<Item = NonNull<u8>>,
    ) -> Self::Output {
        (
            self.0.build_output(pace, req_id, ptrs),
            self.1.build_output(pace, req_id, ptrs),
            self.2.build_output(pace, req_id, ptrs),
        )
    }
}

impl<'a, A: SharedBorrowSet<'a>, B: SharedBorrowSet<'a>, C: SharedBorrowSet<'a>> SharedBorrowSet<'a>
    for (A, B, C)
{
    type Out = (A::Out, B::Out, C::Out);
}

impl<
    'a,
    A: shared_private::Sealed<'a>,
    B: shared_private::Sealed<'a>,
    C: shared_private::Sealed<'a>,
    D: shared_private::Sealed<'a>,
> shared_private::Sealed<'a> for (A, B, C, D)
{
    type Output = (A::Output, B::Output, C::Output, D::Output);

    fn visit_requests(&self, f: &mut dyn FnMut(SharedBorrowRequest)) {
        self.0.visit_requests(f);
        self.1.visit_requests(f);
        self.2.visit_requests(f);
        self.3.visit_requests(f);
    }

    fn build_output(
        self,
        pace: &'a SharedPace,
        req_id: RequestId,
        ptrs: &mut dyn Iterator<Item = NonNull<u8>>,
    ) -> Self::Output {
        (
            self.0.build_output(pace, req_id, ptrs),
            self.1.build_output(pace, req_id, ptrs),
            self.2.build_output(pace, req_id, ptrs),
            self.3.build_output(pace, req_id, ptrs),
        )
    }
}

impl<
    'a,
    A: SharedBorrowSet<'a>,
    B: SharedBorrowSet<'a>,
    C: SharedBorrowSet<'a>,
    D: SharedBorrowSet<'a>,
> SharedBorrowSet<'a> for (A, B, C, D)
{
    type Out = (A::Out, B::Out, C::Out, D::Out);
}

impl SharedPace {
    /// Creates a new shared multi-threaded PACE root with inline bootstrap and
    /// zero bytes charged out of `L`.
    ///
    /// # Errors
    /// - `LayoutInvalid` if `page_size` is zero or `max_alignment` is not a non-zero power of two.
    /// - `IdExhausted` if no instance ID can be issued.
    pub fn new(config: Config) -> Result<Self, Error> {
        let page_size = if config.page_size() == 0 {
            return Err(Error::LayoutInvalid {
                detail: "page_size must be non-zero",
            });
        } else {
            config.page_size()
        };
        let max_alignment = config.max_alignment();
        if max_alignment == 0 || !max_alignment.is_power_of_two() {
            return Err(Error::LayoutInvalid {
                detail: "max_alignment must be a non-zero power of two",
            });
        }
        let instance = Instance::new().issue().ok_or(Error::IdExhausted)?;
        let mut core = EngineCore::new(page_size, max_alignment);
        core.memory.set_warm_limit(config.warm_pages());
        Ok(Self {
            inner: Some(SharedInner {
                root: PageRoot::new(config.limit()),
                instance,
                warm_pages: config.warm_pages(),
                admission: AdmissionGate::new(),
                directory: RwLock::new(core),
                coord: CoordRegistry::new(instance),
                workers: WorkerPool::new(config.workers()),
                batch: Mutex::new(None),
                batch_done: Condvar::new(),
                #[cfg(test)]
                move_observer: Mutex::new(None),
                close_progress: AtomicBool::new(false),
            }),
        })
    }

    pub(crate) fn from_converted_parts(
        root: PageRoot,
        instance: InstanceId,
        request_instance: InstanceId,
        core: EngineCore,
        workers: usize,
        warm_pages: usize,
    ) -> Self {
        Self {
            inner: Some(SharedInner {
                root,
                instance,
                warm_pages,
                admission: AdmissionGate::new(),
                directory: RwLock::new(core),
                coord: CoordRegistry::new(request_instance),
                workers: WorkerPool::new(workers),
                batch: Mutex::new(None),
                batch_done: Condvar::new(),
                #[cfg(test)]
                move_observer: Mutex::new(None),
                close_progress: AtomicBool::new(false),
            }),
        }
    }

    fn s(&self) -> &SharedInner {
        self.inner.as_ref().expect("SharedPace active")
    }

    pub(crate) fn root(&self) -> &PageRoot {
        &self.s().root
    }

    pub(crate) fn workers(&self) -> &WorkerPool {
        &self.s().workers
    }

    fn instance(&self) -> InstanceId {
        self.s().instance
    }

    fn admission(&self) -> &AdmissionGate {
        &self.s().admission
    }

    fn credits_bank(&self) -> &CreditBank {
        self.root().credits_bank()
    }

    fn directory(&self) -> &RwLock<EngineCore> {
        &self.s().directory
    }

    fn coord(&self) -> &CoordRegistry {
        &self.s().coord
    }

    fn wait_coord(
        &self,
        coord: impl std::ops::Deref<Target = CoordEngine>,
        ticket: WaitTicket<'_>,
    ) -> Result<(), Error> {
        drop(coord);
        #[cfg(test)]
        cancellation_tests::BEFORE_COORD_WAIT.with(|hook| {
            if let Some(run) = hook.take() {
                run();
            }
        });
        ticket.wait()
    }

    /// B02 guard: true when parking on `req_id` would transitively
    /// self-block — some blocker in its queue/dependency predecessor
    /// closure needs a slot this thread already leases. Fast path when
    /// this thread holds nothing on this root.
    fn request_waits_on_held(&self, coord: &CoordEngine, req_id: RequestId) -> bool {
        let (held, overflow) = held_entries(self.instance());
        if overflow {
            return true;
        }
        if held.iter().all(Option::is_none) {
            return false;
        }
        // Fail closed when the proof budget is exhausted: this thread
        // holds leases, so parking without a completed proof could
        // deadlock. (Accepted-owner and footprint cycles are proven.)
        !matches!(
            coord.prove_waits(req_id, &held),
            crate::coordination::WaitProof::NoCycle
        )
    }

    /// Size in bytes of the inline root bootstrap (`SharedPace`), excluded from `L`.
    pub const fn bootstrap_size() -> usize {
        std::mem::size_of::<Self>()
    }

    /// Returns the effective number of persistent worker threads for this root.
    pub fn worker_count(&self) -> usize {
        self.workers().effective_worker_count()
    }

    /// Returns a coherent budget snapshot (`U + C + R + A = L`); `outstanding` and `peak` are backend diagnostics sampled separately.
    pub fn stats(&self) -> BudgetStats {
        let (available, credits, reserved, charged) = self.root().ledger().snapshot();
        BudgetStats {
            bootstrap_bytes: Self::bootstrap_size(),
            limit: self.root().limit(),
            charged,
            credits,
            reserved,
            available,
            outstanding: self.root().outstanding(),
            peak: self.root().peak(),
        }
    }

    /// Returns a phase-aware recovery/retention diagnostic snapshot.
    ///
    /// The snapshot is exact for a healthy registry. If the
    /// coordination registry lock is poisoned, `live_requests` reports
    /// `0` (unknown is indistinguishable from none in this snapshot);
    /// do not treat a zero count from a panicked/poisoned root as proof
    /// that no requests are live.
    ///
    /// The snapshot is not linearizable across fields: directory
    /// fields are read under the directory guard and `live_requests`
    /// under the registry guard, while counters such as
    /// `retained_charged_bytes` are sampled from atomics afterwards,
    /// so fields may reflect slightly different instants. Treat the
    /// result as a coherent-enough health snapshot, not a transactional
    /// cross-field view.
    pub fn diagnostics(&self) -> RootDiagnostics {
        let dir = self.directory().read().unwrap_or_else(|e| e.into_inner());
        let coord_live = self.coord().lock().map_or(0, |c| c.live_request_count());
        let active_leases =
            dir.memory.active_lease_count() + dir.zst_active_leases.load(Ordering::SeqCst);
        RootDiagnostics {
            phase: dir.phase.into(),
            live_objects: dir.objects.len(),
            blocked_objects: dir.blocked_objects,
            quarantined_objects: dir.quarantined_objects,
            uncertain_objects: dir.uncertain_objects,
            quarantined_pages: dir.memory.quarantined_page_count(),
            active_leases,
            live_requests: coord_live,
            live_streams: dir.streams.stream_count(),
            live_dependencies: dir.graph.edge_count(),
            retained_charged_bytes: self.root().charged(),
        }
    }

    /// Returns currently charged bytes (backing, metadata, staging, retained quarantine).
    pub fn charged(&self) -> usize {
        self.root().charged()
    }

    /// Returns unspent local credit across all shards.
    pub fn credits(&self) -> usize {
        self.root().credits()
    }

    /// Returns bytes available under the hard limit for new allocation.
    pub fn available(&self) -> usize {
        self.root().available()
    }

    /// Returns backend-outstanding bytes (diagnostic sampled separately from the ledger).
    pub fn outstanding(&self) -> usize {
        self.root().outstanding()
    }

    /// Returns the backend high-water mark in bytes.
    pub fn peak(&self) -> usize {
        self.root().peak()
    }

    /// Moves up to `amount` from unassigned `U` into local credit shard `shard`.
    pub fn preallocate_credit(&self, shard: usize, amount: usize) -> usize {
        let Ok(_admit) = self.admission().enter(shard) else {
            return 0;
        };
        self.credits_bank()
            .refill_shard(self.root().ledger(), shard, amount)
    }

    /// Returns the unspent credit balance of one local shard.
    pub fn shard_credit(&self, shard: usize) -> usize {
        self.credits_bank().shard_balance(shard)
    }

    /// Reclaims all unspent local credits (`C -> U`) cleanly.
    pub fn reclaim_credits(&self) -> usize {
        self.credits_bank().drain_all(self.root().ledger())
    }

    /// Explicitly trims warm retained empty pages back to `U`.
    pub fn trim_warm_pages(&self) -> usize {
        if let Ok(mut dir) = self.directory().write() {
            dir.memory.reclaim_empty(self.root())
        } else {
            0
        }
    }

    /// Returns how many empty pages are currently retained warm.
    pub fn warm_pages_retained(&self) -> usize {
        if let Ok(dir) = self.directory().read() {
            dir.memory.warm_count()
        } else {
            0
        }
    }

    fn insert_inner<T: Send + Sync + 'static>(
        &self,
        value: T,
        movable: bool,
    ) -> Result<Handle<T>, InsertError<T>> {
        let _admit = match self.admission().enter(thread_slot_hint()) {
            Ok(g) => g,
            Err(error) => return Err(InsertError { error, value }),
        };
        let mut dir = match self.directory().write() {
            Ok(g) => g,
            Err(_) => {
                return Err(InsertError {
                    error: Error::Closed,
                    value,
                });
            }
        };
        match dir.insert_with_flags(self.root(), self.instance(), value, movable, true) {
            Err(InsertError {
                error: Error::LimitExceeded { .. },
                value,
            }) if self.root().credits() > 0 || dir.memory.warm_count() > 0 => {
                self.credits_bank().drain_all(self.root().ledger());
                dir.memory.reclaim_empty(self.root());
                dir.insert_with_flags(self.root(), self.instance(), value, movable, true)
            }
            other => other,
        }
    }

    /// Inserts an immovable pinned `T: Send + Sync` object into `SharedPace`.
    /// On failure, returns the untouched `T` in `InsertError`.
    pub fn insert<T: Send + Sync + 'static>(&self, value: T) -> Result<Handle<T>, InsertError<T>> {
        self.insert_inner(value, false)
    }

    /// Inserts a movable `T: Send + Sync + Unpin` object eligible for relocation and compaction.
    pub fn insert_movable<T: Send + Sync + Unpin + 'static>(
        &self,
        value: T,
    ) -> Result<Handle<T>, InsertError<T>> {
        self.insert_inner(value, true)
    }

    /// Submits an owned `Send + 'static` background task to the bounded
    /// cooperative worker pool.
    ///
    /// On error the closure is *not* run and is dropped exactly once
    /// (ordinary Rust drop semantics for its captures, outside internal
    /// locks); its pool backing reservation is released. There is no
    /// ownership-returning variant: if the closure must survive a
    /// failed submission, wrap the captures in an `Arc` beforehand.
    pub fn submit_job<F: FnOnce(&SharedPace) + Send + 'static>(
        self: &Arc<Self>,
        affinity_hint: usize,
        f: F,
    ) -> Result<(), Error> {
        let _admit = self.admission().enter(affinity_hint)?;
        {
            let dir = self.directory().read().map_err(|_| Error::Closed)?;
            if dir.phase != RootPhase::Active {
                return Err(Error::Closed);
            }
        }
        self.workers().enqueue(self, self.root(), affinity_hint, f)
    }

    /// Performs bounded metadata-only cooperative helping.
    pub fn help_pending(&self, budget: usize) -> usize {
        if budget == 0 {
            return 0;
        }
        let (granted, remaining) = self.scan_grants(budget);
        if remaining {
            self.workers().request_scan();
        }
        granted
    }

    pub(crate) fn cooperative_scan_step(&self, budget: usize) -> bool {
        self.scan_grants(budget).1
    }

    fn scan_grants(&self, budget: usize) -> (usize, bool) {
        let mut notifications = GrantNotifications::default();
        let progress = if let Ok(dir) = self.directory().read()
            && let Ok(coord) = self.coord().engine.read()
        {
            coord.scan_worker_chunk(
                &mut crate::coordination::ScanCursor::targets_only(),
                budget,
                Self::physical_availability(&dir),
                &mut notifications,
                &|| self.workers().request_scan(),
            )
        } else {
            (0, false)
        };
        self.coord().wait.notify_grants(notifications);
        progress
    }

    /// Acquires a blocking shared read lease, using the lock-free-of-coord fast
    /// path when uncontended and honoring pending-writer barriers.
    ///
    /// # Errors
    /// Blocking: waits until the read is granted. Waiting on a target this
    /// thread already holds incompatibly, or behind a writer queued behind
    /// this thread's own read lease, fails immediately with `Conflict`
    /// instead of self-blocking.
    /// - `Conflict` for same-thread self-conflicts and saturated reader counts.
    /// - `Closed` if the root is closing/closed.
    /// - Handle validation errors as for the local `read`.
    pub fn read<T: Send + Sync + 'static>(
        &self,
        h: Handle<T>,
    ) -> Result<SharedReadLease<'_, T>, Error> {
        let _admit = self.admission().enter(thread_slot_hint())?;
        if let Some(ptr) = self.try_fast_single(h, false)? {
            return Ok(SharedReadLease {
                ptr,
                pace: self,
                handle: h,
                req_id: None,
                retire_on_drop: false,
                _reentry: Some(ReentryToken::record(self.instance(), h.slot, false)),
                _marker: PhantomData,
            });
        }
        let (ptr, req_id) = self.acquire_blocking_single_slow(h, false)?;
        Ok(SharedReadLease {
            ptr,
            pace: self,
            handle: h,
            req_id: Some(req_id),
            retire_on_drop: true,
            _reentry: Some(ReentryToken::record_request(
                self.instance(),
                h.slot,
                false,
                req_id,
            )),
            _marker: PhantomData,
        })
    }

    /// Attempts a non-blocking shared read lease, returning `Error::Conflict`
    /// if a writer holds or precedes the request in the target queue.
    ///
    /// # Errors
    /// Never waits for a permission grant: one fast-path attempt plus one
    /// non-blocking slow-path attempt; the temporary registration is
    /// cleaned up on failure. (Like every entry point it may briefly wait
    /// on internal metadata locks; it is not wait-free.)
    /// - `Conflict` if a writer holds or precedes the request or the reader
    ///   count is saturated. A compatible nested read by a thread already
    ///   holding a read lease on this slot succeeds via the fast path.
    /// - Handle validation errors and `Closed` as for `read`.
    pub fn try_read<T: Send + Sync + 'static>(
        &self,
        h: Handle<T>,
    ) -> Result<SharedReadLease<'_, T>, Error> {
        let _admit = self.admission().enter(thread_slot_hint())?;
        if let Some(ptr) = self.try_fast_single(h, false)? {
            return Ok(SharedReadLease {
                ptr,
                pace: self,
                handle: h,
                req_id: None,
                retire_on_drop: false,
                _reentry: Some(ReentryToken::record(self.instance(), h.slot, false)),
                _marker: PhantomData,
            });
        }
        let (ptr, req_id) = self.acquire_try_single_slow(h, false)?;
        Ok(SharedReadLease {
            ptr,
            pace: self,
            handle: h,
            req_id: Some(req_id),
            retire_on_drop: true,
            _reentry: Some(ReentryToken::record_request(
                self.instance(),
                h.slot,
                false,
                req_id,
            )),
            _marker: PhantomData,
        })
    }

    /// Acquires a blocking exclusive write lease, using the uncontended fast path
    /// when idle and honoring pending-writer barriers.
    ///
    /// # Errors
    /// Blocking exclusive acquisition; see `read` for the waiting and
    /// self-conflict rules, which apply symmetrically (holding any lease on
    /// the slot makes a nested exclusive acquisition a `Conflict`).
    /// - `Conflict` for same-thread self-conflicts.
    /// - `Closed` if the root is closing/closed.
    /// - Handle validation errors as for the local `read`.
    pub fn write<T: Send + Sync + 'static>(
        &self,
        h: Handle<T>,
    ) -> Result<SharedWriteLease<'_, T>, Error> {
        let _admit = self.admission().enter(thread_slot_hint())?;
        if let Some(ptr) = self.try_fast_single(h, true)? {
            return Ok(SharedWriteLease {
                ptr,
                pace: self,
                handle: h,
                req_id: None,
                retire_on_drop: false,
                outcome: Ok(()),
                _reentry: Some(ReentryToken::record(self.instance(), h.slot, true)),
                _marker: PhantomData,
            });
        }
        let (ptr, req_id) = self.acquire_blocking_single_slow(h, true)?;
        Ok(SharedWriteLease {
            ptr,
            pace: self,
            handle: h,
            req_id: Some(req_id),
            retire_on_drop: true,
            outcome: Ok(()),
            _reentry: Some(ReentryToken::record_request(
                self.instance(),
                h.slot,
                true,
                req_id,
            )),
            _marker: PhantomData,
        })
    }

    /// Attempts a non-blocking exclusive write lease.
    ///
    /// # Errors
    /// Never waits for a permission grant; see `try_read` for the cleanup
    /// guarantee and the metadata-lock caveat.
    /// - `Conflict` if any lease is active on the object or this thread
    ///   already holds the slot in conflicting mode.
    /// - Handle validation errors and `Closed` as for `write`.
    pub fn try_write<T: Send + Sync + 'static>(
        &self,
        h: Handle<T>,
    ) -> Result<SharedWriteLease<'_, T>, Error> {
        let _admit = self.admission().enter(thread_slot_hint())?;
        if let Some(ptr) = self.try_fast_single(h, true)? {
            return Ok(SharedWriteLease {
                ptr,
                pace: self,
                handle: h,
                req_id: None,
                retire_on_drop: false,
                outcome: Ok(()),
                _reentry: Some(ReentryToken::record(self.instance(), h.slot, true)),
                _marker: PhantomData,
            });
        }
        let (ptr, req_id) = self.acquire_try_single_slow(h, true)?;
        Ok(SharedWriteLease {
            ptr,
            pace: self,
            handle: h,
            req_id: Some(req_id),
            retire_on_drop: true,
            outcome: Ok(()),
            _reentry: Some(ReentryToken::record_request(
                self.instance(),
                h.slot,
                true,
                req_id,
            )),
            _marker: PhantomData,
        })
    }

    fn try_fast_single<T: Send + Sync + 'static>(
        &self,
        h: Handle<T>,
        is_write: bool,
    ) -> Result<Option<NonNull<u8>>, Error> {
        let dir = self.directory().read().map_err(|_| Error::Closed)?;
        dir.validate_handle(self.instance(), h)?;
        let obj = dir.lookup_alive(h.slot, TypeId::of::<T>())?;
        // Registration publishes object queue tags before unlocking coordination.
        let ok = if is_write {
            obj.try_fast_acquire_write()?
        } else {
            obj.try_fast_acquire_read()?
        };
        if !ok {
            return Ok(None);
        }
        let counted = if let Some(ext) = obj.extent {
            dir.memory.increment_lease(ext.page_slot)
        } else {
            dir.zst_active_leases
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_add(1))
                .is_ok()
        };
        if !counted {
            let need_slow = if is_write {
                obj.release_write_word()
            } else {
                obj.release_read_word()
            };
            if need_slow {
                self.publish_permission_release(h.slot);
                self.workers().request_scan();
            }
            return Err(Error::Conflict);
        }
        Ok(Some(obj.ptr))
    }

    fn cleanup_abandoned_single(
        &self,
        _slot: SlotKey,
        req_id: RequestId,
        _is_write: bool,
        coord: &mut CoordEngine,
        dir: Option<&EngineCore>,
    ) {
        let events = match dir {
            Some(d) => coord
                .cancel_with_events(self.root(), req_id, |coord, slot| {
                    self.reconcile_object_queue(d, coord, slot);
                })
                .unwrap_or_default(),
            None => coord
                .cancel_with_events(self.root(), req_id, |_, _| {})
                .unwrap_or_default(),
        };
        let _ = coord.retire(self.root(), req_id);
        self.coord().wait.notify_grants(events);
    }

    fn acquire_blocking_single_slow<T: Send + Sync + 'static>(
        &self,
        h: Handle<T>,
        is_write: bool,
    ) -> Result<(NonNull<u8>, RequestId), Error> {
        if has_self_conflict(self.instance(), h.slot, is_write)
            || (!is_write && holds_slot(self.instance(), h.slot))
        {
            return Err(Error::Conflict);
        }
        let eff = [Effect {
            target: EffectTarget::Object(h.slot),
            access: if is_write {
                EffectAccess::Write
            } else {
                EffectAccess::Read
            },
        }];

        let mut ticket = self.coord().wait.ticket()?;
        let mut dir = self.directory().read().map_err(|_| Error::Closed)?;
        let mut coord = self.coord().lock().map_err(|_| Error::Closed)?;
        dir.validate_handle(self.instance(), h)?;
        let obj = dir.lookup_alive(h.slot, TypeId::of::<T>())?;
        if coord.current_thread_batch_holds(eff[0].target) {
            return Err(Error::Conflict);
        }
        let req_id = coord.register(self.root(), &eff, &[])?;
        coord.defer_object_grant(req_id);
        if let Err(e) = obj.set_slow_queue_and_pending_writer(is_write) {
            let events = coord
                .cancel_with_events(self.root(), req_id, |_, _| {})
                .unwrap_or_default();
            let _ = coord.retire(self.root(), req_id);
            self.coord().wait.notify_grants(events);
            return Err(e);
        }
        coord.mark_request_handover(req_id);
        self.workers().request_scan();
        let mut coord = crate::sync_adapter::downgrade_write_guard(coord, &self.coord().engine);

        #[cfg(test)]
        cancellation_tests::BEFORE_BLOCKING_GRANT.with(|hook| {
            if let Some(run) = hook.take() {
                run();
            }
        });

        loop {
            if dir.phase != RootPhase::Active {
                drop(coord);
                let mut coord = self.coord().lock().map_err(|_| Error::Closed)?;
                self.cleanup_abandoned_single(h.slot, req_id, is_write, &mut coord, Some(&dir));
                drop(coord);
                drop(dir);
                return Err(Error::Closed);
            }
            if let Err(e) = dir.validate_handle(self.instance(), h) {
                drop(coord);
                let mut coord = self.coord().lock().map_err(|_| Error::Closed)?;
                self.cleanup_abandoned_single(h.slot, req_id, is_write, &mut coord, Some(&dir));
                drop(coord);
                drop(dir);
                return Err(e);
            }
            let obj = match dir.lookup_alive(h.slot, TypeId::of::<T>()) {
                Ok(o) => o,
                Err(e) => {
                    drop(coord);
                    let mut coord = self.coord().lock().map_err(|_| Error::Closed)?;
                    self.cleanup_abandoned_single(h.slot, req_id, is_write, &mut coord, Some(&dir));
                    drop(coord);
                    drop(dir);
                    return Err(e);
                }
            };

            match coord.status(req_id) {
                Ok(RequestStatus::Canceled) => {
                    drop(coord);
                    let mut coord = self.coord().lock().map_err(|_| Error::Closed)?;
                    let _ = coord.retire(self.root(), req_id);
                    self.reconcile_object_queue(&dir, &coord, h.slot);
                    return Err(Error::Conflict);
                }
                Err(e) => {
                    return Err(e);
                }
                _ => {}
            }

            if self.grant_registered(&coord, &dir, req_id, true)? {
                let mut perms = ProvisionalPermBatch::new(&dir, &coord, self);
                if let Ok(p) = perms.try_acquire(h.slot, is_write) {
                    coord.accept(req_id)?;
                    obj.clear_pending_writer(is_write);
                    perms.commit();
                    return Ok((p, req_id));
                }
                let permission_race = !perms.counter_blocked;
                perms.rollback_before_wait(&mut ticket);
                if !permission_race {
                    drop(coord);
                    let mut registry = self.coord().lock().map_err(|_| Error::Closed)?;
                    self.cleanup_abandoned_single(
                        h.slot,
                        req_id,
                        is_write,
                        &mut registry,
                        Some(&dir),
                    );
                    drop(registry);
                    drop(dir);
                    self.service_release_events();
                    return Err(Error::Conflict);
                }
                if self.grant_registered(&coord, &dir, req_id, true)? {
                    continue;
                }
            }

            if self.request_waits_on_held(&coord, req_id) {
                drop(coord);
                let mut registry = self.coord().lock().map_err(|_| Error::Closed)?;
                self.cleanup_abandoned_single(h.slot, req_id, is_write, &mut registry, Some(&dir));
                drop(registry);
                drop(dir);
                self.service_release_events();
                return Err(Error::Conflict);
            }

            // Release `dir` BEFORE waiting on `cv` (so writers never block on waiters),
            // then drop `coord` before reacquiring `dir -> coord` (strict order).
            drop(dir);
            self.wait_coord(coord, ticket)?;
            ticket = self.coord().wait.request_ticket(req_id)?;
            dir = self.directory().read().map_err(|_| Error::Closed)?;
            coord = self.coord().engine.read().map_err(|_| Error::Closed)?;
        }
    }

    fn acquire_try_single_slow<T: Send + Sync + 'static>(
        &self,
        h: Handle<T>,
        is_write: bool,
    ) -> Result<(NonNull<u8>, RequestId), Error> {
        let eff = [Effect {
            target: EffectTarget::Object(h.slot),
            access: if is_write {
                EffectAccess::Write
            } else {
                EffectAccess::Read
            },
        }];
        let dir = self.directory().read().map_err(|_| Error::Closed)?;
        let mut coord = self.coord().lock().map_err(|_| Error::Closed)?;
        dir.validate_handle(self.instance(), h)?;
        let obj = dir.lookup_alive(h.slot, TypeId::of::<T>())?;
        let req_id = coord.register(self.root(), &eff, &[])?;
        coord.defer_object_grant(req_id);
        if let Err(e) = obj.set_slow_queue_and_pending_writer(is_write) {
            let events = coord
                .cancel_with_events(self.root(), req_id, |_, _| {})
                .unwrap_or_default();
            let _ = coord.retire(self.root(), req_id);
            self.coord().wait.notify_grants(events);
            return Err(e);
        }

        let coord = crate::sync_adapter::downgrade_write_guard(coord, &self.coord().engine);
        #[cfg(test)]
        cancellation_tests::BEFORE_TRY_GRANT.with(|hook| {
            if let Some(run) = hook.take() {
                run();
            }
        });
        if self.grant_registered(&coord, &dir, req_id, false)? {
            let mut perms = ProvisionalPermBatch::new(&dir, &coord, self);
            if let Ok(p) = perms.try_acquire(h.slot, is_write) {
                coord.accept(req_id)?;
                obj.clear_pending_writer(is_write);
                perms.commit();
                return Ok((p, req_id));
            }
        }

        drop(coord);
        let mut coord = self.coord().lock().map_err(|_| Error::Closed)?;
        self.cleanup_abandoned_single(h.slot, req_id, is_write, &mut coord, Some(&dir));
        drop(coord);
        drop(dir);
        self.service_release_events();
        Err(Error::Conflict)
    }

    /// Acquires multiple leases atomically all-or-none in canonical effect order
    ///, blocking until all handles are granted cleanly.
    ///
    /// # Errors
    /// Blocking and all-or-none: if any effect cannot be granted, no lease
    /// in the batch is acquired and no live reference is revoked.
    /// - `LayoutInvalid` if the batch exceeds the supported effect limit (16).
    /// - `Conflict` for same-thread self-conflicts, including any nested
    ///   acquisition of a batch-held target, and for intra-batch conflicts.
    /// - `Closed` if the root is not active.
    /// - Handle validation errors as for `read`.
    pub fn borrow_many<'a, S: SharedBorrowSet<'a>>(&'a self, set: S) -> Result<S::Out, Error> {
        let mut ticket = self.coord().wait.ticket()?;
        let _admit = self.admission().enter(thread_slot_hint())?;
        let mut reqs: [Option<SharedBorrowRequest>; MAX_REQ_EFFECTS] = [None; MAX_REQ_EFFECTS];
        let mut count = 0usize;
        let mut overflow = false;
        set.visit_requests(&mut |r| {
            if count < MAX_REQ_EFFECTS {
                reqs[count] = Some(r);
                count += 1;
            } else {
                overflow = true;
            }
        });
        if overflow {
            return Err(Error::LayoutInvalid {
                detail: "borrow_many exceeds MAX_REQ_EFFECTS",
            });
        }
        if count == 0 {
            let mut empty = std::iter::empty();
            return Ok(set.build_output(
                self,
                RequestId {
                    instance: self.instance(),
                    slot: SlotKey {
                        index: 0,
                        generation: 1,
                    },
                },
                &mut empty,
            ));
        }

        let mut effect_buf: [Effect; MAX_REQ_EFFECTS] = [Effect {
            target: EffectTarget::RootGate,
            access: EffectAccess::Read,
        }; MAX_REQ_EFFECTS];
        for i in 0..count {
            let r = reqs[i].expect("request present");
            effect_buf[i] = Effect {
                target: EffectTarget::Object(r.slot),
                access: if r.is_write {
                    EffectAccess::Write
                } else {
                    EffectAccess::Read
                },
            };
        }

        let mut dir = self.directory().read().map_err(|_| Error::Closed)?;
        let mut coord = self.coord().lock().map_err(|_| Error::Closed)?;

        for r in reqs[..count].iter().flatten() {
            if dir.phase != RootPhase::Active {
                return Err(Error::Closed);
            }
            if r.instance == InstanceId::unset() {
                return Err(Error::InvalidInstance);
            }
            if r.instance != self.instance() {
                return Err(Error::CrossInstance);
            }
            if has_self_conflict(self.instance(), r.slot, r.is_write) {
                return Err(Error::Conflict);
            }
            dir.lookup_alive(r.slot, r.type_id)?;
        }

        for r in reqs[..count].iter().flatten() {
            if !r.is_write && holds_slot(self.instance(), r.slot) {
                let obj = dir.lookup_alive(r.slot, r.type_id)?;
                if obj.active_writer()
                    || obj.fast_word.load(Ordering::SeqCst)
                        & (crate::object::PENDING_WRITERS_MASK | crate::object::SLOW_QUEUE_BIT)
                        != 0
                {
                    return Err(Error::Conflict);
                }
            }
        }

        if effect_buf[..count]
            .iter()
            .any(|effect| coord.current_thread_batch_holds(effect.target))
        {
            return Err(Error::Conflict);
        }
        let req_id = coord.register(self.root(), &effect_buf[..count], &[])?;
        coord.defer_object_grant(req_id);
        for (index, r) in reqs[..count].iter().flatten().enumerate() {
            if let Some(entry) = dir.objects.get(r.slot)
                && let Err(e) = entry.get().set_slow_queue_and_pending_writer(r.is_write)
            {
                let events = coord
                    .cancel_with_events(self.root(), req_id, |_, _| {})
                    .unwrap_or_default();
                let _ = coord.retire(self.root(), req_id);
                for prior in reqs[..index].iter().flatten() {
                    if let Some(entry) = dir.objects.get(prior.slot) {
                        entry.get().clear_pending_writer(prior.is_write);
                        if !coord.has_live_for_target(EffectTarget::Object(prior.slot)) {
                            entry.get().clear_slow_queue_if_idle();
                        }
                    }
                }
                self.coord().wait.notify_grants(events);
                return Err(e);
            }
        }
        coord.mark_request_handover(req_id);
        self.workers().request_scan();
        let mut coord = crate::sync_adapter::downgrade_write_guard(coord, &self.coord().engine);
        #[cfg(test)]
        cancellation_tests::BEFORE_BLOCKING_GRANT.with(|hook| {
            if let Some(run) = hook.take() {
                run();
            }
        });
        loop {
            let clear_all = |coord: &mut CoordEngine, dir: &EngineCore| {
                if let Ok(events) = coord.cancel_with_events(self.root(), req_id, |coord, slot| {
                    self.reconcile_object_queue(dir, coord, slot);
                }) {
                    self.coord().wait.notify_grants(events);
                }
                let _ = coord.retire(self.root(), req_id);
            };

            if dir.phase != RootPhase::Active {
                drop(coord);
                let mut coord = self.coord().lock().map_err(|_| Error::Closed)?;
                clear_all(&mut coord, &dir);
                drop(coord);
                drop(dir);
                return Err(Error::Closed);
            }
            for r in reqs[..count].iter().flatten() {
                if let Err(e) = dir.lookup_alive(r.slot, r.type_id) {
                    drop(coord);
                    let mut coord = self.coord().lock().map_err(|_| Error::Closed)?;
                    clear_all(&mut coord, &dir);
                    drop(coord);
                    drop(dir);
                    return Err(e);
                }
            }
            match coord.status(req_id) {
                Ok(RequestStatus::Canceled) => {
                    drop(coord);
                    let mut coord = self.coord().lock().map_err(|_| Error::Closed)?;
                    let _ = coord.retire(self.root(), req_id);
                    return Err(Error::Conflict);
                }
                Err(e) => return Err(e),
                _ => {}
            }

            if self.grant_registered(&coord, &dir, req_id, true)? {
                let mut perms = ProvisionalPermBatch::new(&dir, &coord, self);
                let mut ptrs: [Option<NonNull<u8>>; MAX_REQ_EFFECTS] = [None; MAX_REQ_EFFECTS];
                let mut fatal_err: Option<Error> = None;
                let mut retry_needed = false;
                for (i, r_opt) in reqs[..count].iter().enumerate() {
                    let r = r_opt.expect("request present");
                    match perms.try_acquire(r.slot, r.is_write) {
                        Ok(ptr) => ptrs[i] = Some(ptr),
                        Err(Error::Conflict) => {
                            retry_needed = true;
                            break;
                        }
                        Err(e) => {
                            fatal_err = Some(e);
                            break;
                        }
                    }
                }
                if let Some(e) = fatal_err.or(perms.counter_blocked.then_some(Error::Conflict)) {
                    drop(perms);
                    drop(coord);
                    let mut coord = self.coord().lock().map_err(|_| Error::Closed)?;
                    clear_all(&mut coord, &dir);
                    drop(coord);
                    drop(dir);
                    self.service_release_events();
                    return Err(e);
                }
                if !retry_needed {
                    coord.accept_with_holders(req_id, count)?;
                    for r in reqs[..count].iter().flatten() {
                        if let Some(entry) = dir.objects.get(r.slot) {
                            entry.get().clear_pending_writer(r.is_write);
                        }
                    }
                    perms.commit();
                    drop(coord);
                    drop(dir);
                    let mut iter = ptrs[..count].iter().map(|p| p.expect("ptr acquired"));
                    return Ok(set.build_output(self, req_id, &mut iter));
                }
                perms.rollback_before_wait(&mut ticket);
                if self.grant_registered(&coord, &dir, req_id, true)? {
                    continue;
                }
            }

            if self.request_waits_on_held(&coord, req_id) {
                drop(coord);
                let mut coord = self.coord().lock().map_err(|_| Error::Closed)?;
                clear_all(&mut coord, &dir);
                drop(coord);
                drop(dir);
                self.service_release_events();
                return Err(Error::Conflict);
            }

            drop(dir);
            self.wait_coord(coord, ticket)?;
            ticket = self.coord().wait.request_ticket(req_id)?;
            dir = self.directory().read().map_err(|_| Error::Closed)?;
            coord = self.coord().engine.read().map_err(|_| Error::Closed)?;
        }
    }

    /// Runs `f` with a shared read lease on `h`, releasing it afterwards.
    pub fn with_read<T: Send + Sync + 'static, R>(
        &self,
        h: Handle<T>,
        f: impl FnOnce(&T) -> R,
    ) -> Result<R, Error> {
        let lease = self.read(h)?;
        Ok(f(&*lease))
    }

    /// Runs `f` with pinned mutable access (`Pin<&mut T>`) on `h`, releasing it afterwards.
    pub fn with_write<T: Send + Sync + 'static, R>(
        &self,
        h: Handle<T>,
        f: impl FnOnce(Pin<&mut T>) -> R,
    ) -> Result<R, Error> {
        let mut lease = self.write(h)?;
        Ok(f(lease.as_pin_mut()))
    }

    /// Runs `f` with mutable access on `h` (requires `T: Unpin`), releasing it afterwards.
    pub fn with_write_unpin<T: Send + Sync + Unpin + 'static, R>(
        &self,
        h: Handle<T>,
        f: impl FnOnce(&mut T) -> R,
    ) -> Result<R, Error> {
        let mut lease = self.write(h)?;
        Ok(f(&mut *lease))
    }

    /// Submits a deferred read request without waiting for completion.
    pub fn submit_read<T: Send + Sync + 'static>(&self, h: Handle<T>) -> Result<RequestId, Error> {
        self.submit_single(h, EffectAccess::Read)
    }

    /// Submits a deferred exclusive write request without waiting for completion.
    ///
    /// # Errors
    /// Submission never waits for the target's current holders; the
    /// request remains `Pending`/`Granted` until accepted or canceled.
    /// - `Closed` if the root is not active.
    /// - `Conflict` if the object's pending-writer count is saturated.
    /// - Registration allocation failures (`LimitExceeded`, `BackendFailure`);
    ///   nothing is registered on failure.
    /// - Handle validation errors as for `read`.
    pub fn submit_write<T: Send + Sync + 'static>(&self, h: Handle<T>) -> Result<RequestId, Error> {
        self.submit_single(h, EffectAccess::Write)
    }

    fn submit_single<T: Send + Sync + 'static>(
        &self,
        h: Handle<T>,
        access: EffectAccess,
    ) -> Result<RequestId, Error> {
        let _admit = self.admission().enter(thread_slot_hint())?;
        let dir = self.directory().read().map_err(|_| Error::Closed)?;
        let mut coord = self.coord().lock().map_err(|_| Error::Closed)?;
        dir.validate_handle(self.instance(), h)?;
        let obj = dir.lookup_alive(h.slot, TypeId::of::<T>())?;
        let eff = [Effect {
            target: EffectTarget::Object(h.slot),
            access,
        }];
        let req_id = coord.register(self.root(), &eff, &[])?;
        coord.defer_object_grant(req_id);
        let is_write = !matches!(access, EffectAccess::Read);
        if let Err(e) = obj.set_slow_queue_and_pending_writer(is_write) {
            let events = coord
                .cancel_with_events(self.root(), req_id, |_, _| {})
                .unwrap_or_default();
            let _ = coord.retire(self.root(), req_id);
            self.coord().wait.notify_grants(events);
            return Err(e);
        }
        coord.mark_request_handover(req_id);
        self.workers().request_scan();
        Ok(req_id)
    }

    /// Submits a deferred request depending on `pred`. Returns `Error::DependencyFailed`
    /// if a required predecessor already failed/canceled cleanly without leaking queues.
    pub fn submit_read_after<T: Send + Sync + 'static>(
        &self,
        h: Handle<T>,
        pred: RequestId,
        required_success: bool,
    ) -> Result<RequestId, Error> {
        let _admit = self.admission().enter(thread_slot_hint())?;
        let dir = self.directory().read().map_err(|_| Error::Closed)?;
        let mut coord = self.coord().lock().map_err(|_| Error::Closed)?;
        dir.validate_handle(self.instance(), h)?;
        let obj = dir.lookup_alive(h.slot, TypeId::of::<T>())?;
        let eff = [Effect {
            target: EffectTarget::Object(h.slot),
            access: EffectAccess::Read,
        }];
        let dep = [DepSpec {
            pred,
            required_success,
        }];
        let req_id = coord.register(self.root(), &eff, &dep)?;
        coord.defer_object_grant(req_id);
        obj.set_slow_queue_and_pending_writer(false)?;
        coord.mark_request_handover(req_id);
        self.workers().request_scan();
        Ok(req_id)
    }

    /// Adds an explicit dependency `pred -> succ` between two requests, rejecting
    /// hard dependency cycles with `Error::CycleDetected`.
    pub fn add_request_dependency(
        &self,
        pred: RequestId,
        succ: RequestId,
        required_success: bool,
    ) -> Result<(), Error> {
        let _admit = self.admission().enter(thread_slot_hint())?;
        let dir = self.directory().read().map_err(|_| Error::Closed)?;
        let mut coord = self.coord().lock().map_err(|_| Error::Closed)?;
        let outcome = coord.add_dependency_reconciling(
            self.root(),
            pred,
            succ,
            required_success,
            |coord, slot| {
                self.reconcile_object_queue(&dir, coord, slot);
            },
        )?;
        let (events, inserted) = match outcome {
            DependencyOutcome::Inserted => (None, true),
            DependencyOutcome::NoOp => (None, false),
            DependencyOutcome::Canceled(events) => (Some(events), false),
        };
        // F03: this edge can invalidate a proof a parked waiter already
        // passed. Publish the lanes of succ and its transitive queue /
        // semantic successors so those waiters wake and re-prove under
        // the ticket epoch handshake (no lost wakeup between the proof,
        // the ticket, and the condvar wait).
        // G01: a no-op (predecessor already terminal) or a cancellation
        // linked no edge, so no parked proof can be stale; only an
        // inserted edge publishes successor lanes.
        let lanes = if inserted {
            coord.successor_lanes(succ)
        } else {
            0
        };
        drop(coord);
        drop(dir);
        if lanes != 0 {
            self.coord().wait.publish_lanes(lanes, None);
        }
        if let Some(events) = events {
            self.coord().wait.notify_grants(events);
            self.service_release_events();
            return Err(Error::DependencyFailed);
        }
        self.workers().request_scan();
        Ok(())
    }

    /// Physical permission availability for one request's complete object
    /// footprint. Used by every combining tenure so each candidate is validated
    /// on its own effects instead of inheriting the initiator's availability.
    fn physical_availability(dir: &EngineCore) -> impl Fn(SlotKey, bool) -> bool + '_ {
        move |slot, write| {
            dir.objects
                .get(slot)
                .is_some_and(|entry| entry.get().physical_permission_available(write))
        }
    }

    fn grant_registered(
        &self,
        coord: &CoordEngine,
        dir: &EngineCore,
        id: RequestId,
        wait: bool,
    ) -> Result<bool, Error> {
        let mut notifications = GrantNotifications::default();
        let result = coord.grant_registered(
            id,
            wait,
            |id| coord.physical_blocker(id, Self::physical_availability(dir)),
            &mut notifications,
            &|| self.workers().request_scan(),
        );
        if notifications.scan_needed {
            self.workers().request_scan();
        }
        self.coord().wait.notify_grants(notifications);
        result
    }

    /// Polls a deferred request, opportunistically granting it if eligible.
    /// Raw status read without polling/helping (test synchronization).
    #[cfg(test)]
    pub(crate) fn peek_request_status(&self, id: RequestId) -> Result<crate::RequestStatus, Error> {
        let coord = self.coord().engine.read().map_err(|_| Error::Closed)?;
        coord.status(id)
    }

    /// Returns the current status of a deferred request, opportunistically granting it if it is now eligible.
    ///
    /// # Errors
    /// Never waits for a grant (it may briefly wait on internal metadata
    /// locks). Terminal and accepted statuses are returned as-is; a
    /// `Pending` request gets one opportunistic grant attempt (including
    /// physical-permission checks) and its resulting status is returned.
    /// - `StaleGeneration` for retired or unknown request IDs.
    /// - `CrossInstance` for request IDs from another root.
    /// - `Closed` if the registry locks are unavailable.
    pub fn poll_request(&self, id: RequestId) -> Result<RequestStatus, Error> {
        let dir = self.directory().read().map_err(|_| Error::Closed)?;
        let coord = self.coord().engine.read().map_err(|_| Error::Closed)?;
        let st = coord.status(id)?;
        if st == RequestStatus::Pending {
            let mut notifications = GrantNotifications::default();
            let result = coord.poll_grant(
                id,
                |id| coord.physical_blocker(id, Self::physical_availability(&dir)),
                &mut notifications,
                &|| self.workers().request_scan(),
            );
            if notifications.scan_needed {
                self.workers().request_scan();
            }
            self.coord().wait.notify_grants(notifications);
            result?;
            return coord.status(id);
        }
        Ok(st)
    }

    fn reconcile_object_queue(&self, dir: &EngineCore, coord: &CoordEngine, slot: SlotKey) {
        if let Some(entry) = dir.objects.get(slot) {
            entry.get().reconcile_pending_writers(
                coord.pending_object_writers(slot),
                coord.has_live_for_target(EffectTarget::Object(slot)),
            );
        }
    }

    /// Cancels an unaccepted deferred request (`Pending` or `Granted`) cleanly.
    /// Rejects `Accepted` requests (`Error::Conflict`).
    ///
    /// # Errors
    /// Cancels a `Pending` or `Granted` (unaccepted) request, cascade-
    /// cancels required-success dependents, and reconciles object writer
    /// barriers before returning.
    /// - `Conflict` if the request is `Accepted`: accepted work cannot be
    ///   revoked; finish the lease instead.
    /// - `StaleGeneration` if the request is already terminal or retired.
    /// - `CrossInstance` for request IDs from another root.
    pub fn cancel_request(&self, id: RequestId) -> Result<(), Error> {
        let dir = self.directory().read().map_err(|_| Error::Closed)?;
        let mut coord = self.coord().lock().map_err(|_| Error::Closed)?;
        let notifications = coord.cancel_with_events(self.root(), id, |coord, slot| {
            self.reconcile_object_queue(&dir, coord, slot);
        })?;
        drop(coord);
        drop(dir);
        self.coord().wait.notify_grants(notifications);
        self.service_release_events();
        Ok(())
    }

    /// Retires a terminal request (`Committed` or `Canceled`) and frees its metadata.
    pub fn retire_request(&self, id: RequestId) -> Result<(), Error> {
        let mut coord = self.coord().lock().map_err(|_| Error::Closed)?;
        coord.retire(self.root(), id)
    }

    /// Accepts a granted (or ready pending) deferred read request into a `SharedReadLease`.
    /// Acquires all physical permissions provisionally BEFORE publishing `Accepted`.
    pub fn try_accept_read<T: Send + Sync + 'static>(
        &self,
        id: RequestId,
        h: Handle<T>,
    ) -> Result<SharedReadLease<'_, T>, Error> {
        let _admit = self.admission().enter(thread_slot_hint())?;
        let dir = self.directory().read().map_err(|_| Error::Closed)?;
        let coord = self.coord().engine.read().map_err(|_| Error::Closed)?;
        dir.validate_handle(self.instance(), h)?;
        dir.lookup_alive(h.slot, TypeId::of::<T>())?;
        let expected = Effect {
            target: EffectTarget::Object(h.slot),
            access: EffectAccess::Read,
        };
        coord.validate_single_request(id, expected)?;
        if !self.grant_registered(&coord, &dir, id, false)? {
            return Err(Error::Conflict);
        }
        let mut perms = ProvisionalPermBatch::new(&dir, &coord, self);
        let ptr = perms.try_acquire(h.slot, false)?;
        coord.accept_with_holders(id, 1)?;
        perms.commit();
        Ok(SharedReadLease {
            ptr,
            pace: self,
            handle: h,
            req_id: Some(id),
            retire_on_drop: false,
            _reentry: Some(ReentryToken::record_request(
                self.instance(),
                h.slot,
                false,
                id,
            )),
            _marker: PhantomData,
        })
    }

    /// Accepts a granted (or ready pending) deferred write request into a `SharedWriteLease`.
    /// Acquires all physical permissions provisionally BEFORE publishing `Accepted`.
    ///
    /// # Errors
    /// Acquires the physical permission provisionally before publishing
    /// `Accepted`. On failure the request remains unaccepted and
    /// cancelable.
    /// - `Conflict` if the request is not currently grantable, or the
    ///   physical permission is unavailable.
    /// - Handle/effect validation errors if `h` does not match the
    ///   submitted request; `Closed` if the root is closed.
    pub fn try_accept_write<T: Send + Sync + 'static>(
        &self,
        id: RequestId,
        h: Handle<T>,
    ) -> Result<SharedWriteLease<'_, T>, Error> {
        let _admit = self.admission().enter(thread_slot_hint())?;
        let dir = self.directory().read().map_err(|_| Error::Closed)?;
        // Serialize explicit acceptance of the same deferred write ID, including
        // pending-writer accounting after acquiring its physical permission.
        let coord = self.coord().lock().map_err(|_| Error::Closed)?;
        dir.validate_handle(self.instance(), h)?;
        let obj = dir.lookup_alive(h.slot, TypeId::of::<T>())?;
        let expected = Effect {
            target: EffectTarget::Object(h.slot),
            access: EffectAccess::Write,
        };
        coord.validate_single_request(id, expected)?;
        if !self.grant_registered(&coord, &dir, id, false)? {
            return Err(Error::Conflict);
        }
        let mut perms = ProvisionalPermBatch::new(&dir, &coord, self);
        let ptr = perms.try_acquire(h.slot, true)?;
        coord.accept_with_holders(id, 1)?;
        obj.clear_pending_writer(true);
        perms.commit();
        Ok(SharedWriteLease {
            ptr,
            pace: self,
            handle: h,
            req_id: Some(id),
            retire_on_drop: false,
            outcome: Ok(()),
            _reentry: Some(ReentryToken::record_request(
                self.instance(),
                h.slot,
                true,
                id,
            )),
            _marker: PhantomData,
        })
    }

    fn release_read_lease<T: Send + Sync + 'static>(
        &self,
        h: Handle<T>,
        req_id: Option<RequestId>,
        retire_on_drop: bool,
        outcome: Result<(), Error>,
    ) {
        let Ok(dir) = self.directory().read() else {
            return;
        };
        let Some(entry) = dir.objects.get(h.slot) else {
            return;
        };
        let obj = entry.get();
        if let Some(ext) = obj.extent {
            let _ = dir.memory.decrement_lease_shared(ext.page_slot);
        } else {
            dir.zst_active_leases.fetch_sub(1, Ordering::SeqCst);
        }
        let need_slow = obj.release_read_word();

        if req_id.is_none() && !need_slow {
            return;
        }
        self.publish_permission_release(h.slot);
        if let Ok(mut coord) = self.coord().lock() {
            if let Some(rid) = req_id {
                self.finish_object_holder(&dir, &mut coord, rid, outcome, retire_on_drop);
            }
            if !coord.has_live_for_target(EffectTarget::Object(h.slot)) {
                obj.clear_slow_queue_if_idle();
            }
        }
        drop(dir);
        self.service_release_events();
    }

    fn release_write_lease<T: Send + Sync + 'static>(
        &self,
        h: Handle<T>,
        req_id: Option<RequestId>,
        retire_on_drop: bool,
        outcome: Result<(), Error>,
    ) {
        let Ok(dir) = self.directory().read() else {
            return;
        };
        let Some(entry) = dir.objects.get(h.slot) else {
            return;
        };
        let obj = entry.get();
        if let Some(ext) = obj.extent {
            let _ = dir.memory.decrement_lease_shared(ext.page_slot);
        } else {
            dir.zst_active_leases.fetch_sub(1, Ordering::SeqCst);
        }
        let need_slow = obj.release_write_word();

        if req_id.is_none() && !need_slow {
            return;
        }
        self.publish_permission_release(h.slot);
        if let Ok(mut coord) = self.coord().lock() {
            if let Some(rid) = req_id {
                self.finish_object_holder(&dir, &mut coord, rid, outcome, retire_on_drop);
            }
            if !coord.has_live_for_target(EffectTarget::Object(h.slot)) {
                obj.clear_slow_queue_if_idle();
            }
        }
        drop(dir);
        self.service_release_events();
    }

    fn service_release_events(&self) {
        if !self.workers().request_scan_with_consumer() {
            loop {
                let mut notifications = GrantNotifications::default();
                let remaining = {
                    let Ok(dir) = self.directory().read() else {
                        return;
                    };
                    // Empty must exclude a helper temporarily owning the last target.
                    let Ok(coord) = self.coord().lock() else {
                        return;
                    };
                    coord
                        .scan_worker_chunk(
                            &mut crate::coordination::ScanCursor::targets_only(),
                            64,
                            Self::physical_availability(&dir),
                            &mut notifications,
                            &|| {},
                        )
                        .1
                };
                self.coord().wait.notify_grants(notifications);
                if !remaining || self.workers().request_scan_with_consumer() {
                    break;
                }
            }
        }
    }

    fn publish_permission_release(&self, slot: SlotKey) {
        if let Ok(coord) = self.coord().engine.read() {
            let lanes = coord.release_permission(slot);
            self.coord().wait.notify_grants(GrantNotifications {
                lanes,
                scan_needed: false,
            });
        }
    }

    fn finish_object_holder(
        &self,
        dir: &EngineCore,
        coord: &mut CoordEngine,
        id: RequestId,
        outcome: Result<(), Error>,
        retire: bool,
    ) {
        if let Ok((_, events)) =
            coord.release_holder_reconciling(self.root(), id, outcome, retire, |coord, slot| {
                self.reconcile_object_queue(dir, coord, slot);
            })
        {
            self.coord().wait.notify_grants(events);
        }
    }

    /// Destroys `h` outside internal locks. Rejects active leases or queued
    /// coordination requests (`Error::Conflict`).
    ///
    /// # Errors
    /// The destructor runs exactly once, outside internal locks. On error
    /// the object is not destroyed.
    /// - `DependencyFailed` if live objects still depend on this one.
    /// - `Conflict` if a lease is active, a live request targets the object,
    ///   or destruction is already in progress.
    /// - `Quarantined` if the destructor panicked (retained, never replayed).
    /// - Handle validation errors as for `read`; `Closed` if the root is closed.
    pub fn destroy<T: Send + Sync + 'static>(&self, h: Handle<T>) -> Result<(), Error> {
        let _admit = self.admission().enter(thread_slot_hint())?;
        let (ptr, drop_fn) = {
            let mut dir = self.directory().write().map_err(|_| Error::Closed)?;
            {
                let coord = self.coord().lock().map_err(|_| Error::Closed)?;
                dir.validate_handle(self.instance(), h)?;
                if coord.has_live_for_target(EffectTarget::Object(h.slot)) {
                    return Err(Error::Conflict);
                }
            }
            dir.begin_destroy(self.instance(), h)?
        };
        let drop_outcome = if drop_object_outside_lock(drop_fn, ptr) {
            DestroyOutcome::Completed
        } else {
            DestroyOutcome::Panicked
        };
        let mut dir = self.directory().write().map_err(|_| Error::Quarantined)?;
        let res = dir.finish_destroy(self.root(), h.slot, drop_outcome);
        drop(dir);
        self.publish_permission_release(h.slot);
        res
    }

    /// Relocates an idle movable object (`insert_movable`).
    pub fn relocate<T: Send + Sync + 'static>(&self, h: Handle<T>) -> Result<(), Error> {
        let _admit = self.admission().enter(thread_slot_hint())?;
        let mut dir = self.directory().write().map_err(|_| Error::Closed)?;
        {
            let coord = self.coord().lock().map_err(|_| Error::Closed)?;
            dir.validate_handle(self.instance(), h)?;
            if coord.has_live_for_target(EffectTarget::Object(h.slot)) {
                return Err(Error::Conflict);
            }
        }
        dir.relocate(self.root(), self.instance(), h)
    }

    /// Compacts idle movable objects serially.
    pub fn compact(&self) -> Result<CompactionReport, Error> {
        let _admit = self.admission().enter(thread_slot_hint())?;
        let mut dir = self.directory().write().map_err(|_| Error::Closed)?;
        dir.compact(self.root())
    }

    /// Moves one bounded batch of idle movable objects on persistent workers.
    /// `max_threads` is clamped to `1..=configured capacity`; worker callbacks
    /// and calls overlapping another internal batch return [`Error::Conflict`].
    ///
    /// # Errors
    /// Stages one bounded batch of disjoint moves (currently at most 16
    /// plans) under a batch reservation, executes them on persistent
    /// workers, then publishes destinations before releasing sources.
    /// Objects with live leases or requests are skipped, never moved.
    /// - `Conflict` before staging or marking anything if called from a
    ///   worker job (nested batch), if another batch is reserved, or if
    ///   ordinary jobs are queued (pool saturation).
    /// - `Closed` if the root is not active or workers cannot run.
    /// - Preparation failures (allocation `BackendFailure`, disjointness
    ///   `Conflict`) roll back every staged plan: charges and write
    ///   permissions are restored and no object has moved.
    /// - `Quarantined` if a move panics: exactly that payload (source and
    ///   destination extents) is quarantined as uncertain and never
    ///   dropped, the other planned moves still publish, and the error is
    ///   returned after finalization.
    pub fn compact_parallel(
        self: &Arc<Self>,
        max_threads: usize,
    ) -> Result<CompactionReport, Error> {
        let _admit = self.admission().enter(thread_slot_hint())?;
        let (_reservation, limit) = self.workers().start_batch(self, max_threads)?;
        let mut batch = self.s().batch.lock().map_err(|_| Error::Closed)?;
        if batch.is_some() {
            return Err(Error::Conflict);
        }

        let mut report = CompactionReport::default();
        let mut plans: [Option<MovePlan>; MAX_MOVE_BATCH] = std::array::from_fn(|_| None);
        let mut n_plan = 0usize;

        let rollback_plans = |root: &PageRoot,
                              dir: &mut EngineCore,
                              coord: &CoordEngine,
                              plans: &mut [Option<MovePlan>],
                              n: usize| {
            for p_opt in plans[..n].iter_mut() {
                if let Some(p) = p_opt.take() {
                    if let Some(entry) = dir.objects.get(p.key) {
                        let _ = entry.get().release_write_word();
                        self.coord()
                            .wait
                            .publish_lanes(coord.release_permission(p.key), None);
                    }
                    if dir.memory.release(root, p.dst).is_err() {
                        dir.memory.mark_quarantined(p.dst.page_slot);
                    }
                }
            }
        };

        {
            let mut dir = self.directory().write().map_err(|_| Error::Closed)?;
            let coord = self.coord().lock().map_err(|_| Error::Closed)?;
            if dir.phase != RootPhase::Active {
                return Err(Error::Closed);
            }

            let mut cursor = 0usize;
            while n_plan < MAX_MOVE_BATCH
                && let Some((idx, slot_key)) = dir.objects.find_next_from(cursor, &|s| {
                    let o = s.get();
                    o.state == ObjectState::Alive && o.movable && o.shareable && o.extent.is_some()
                })
            {
                cursor = idx + 1;
                let (src_loc, size, align, move_fn, is_busy) = {
                    let obj = dir.objects.get(slot_key).expect("slot exists").get();
                    let busy = obj.active_readers() > 0
                        || obj.active_writer()
                        || coord.has_live_for_target(EffectTarget::Object(slot_key));
                    (
                        obj.extent.expect("non-ZST"),
                        obj.size,
                        obj.align,
                        obj.move_fn.expect("movable object has move_fn"),
                        busy,
                    )
                };
                if is_busy {
                    report.skipped_busy += 1;
                    continue;
                }
                if !dir.memory.matches_occupied(src_loc, size, align)
                    || dir.objects.get(slot_key).expect("slot exists").get().ptr != src_loc.ptr
                {
                    rollback_plans(self.root(), &mut dir, &coord, &mut plans, n_plan);
                    return Err(Error::Quarantined);
                }
                let dst_loc = match dir.memory.allocate_relocation_target(
                    self.root(),
                    src_loc,
                    size,
                    align,
                    false,
                ) {
                    Ok(dst) => dst,
                    Err(Error::NoContiguousExtent) => continue,
                    Err(err) => {
                        rollback_plans(self.root(), &mut dir, &coord, &mut plans, n_plan);
                        return Err(err);
                    }
                };

                let disjoint = plans[..n_plan].iter().flatten().all(|plan| {
                    [src_loc, dst_loc].into_iter().all(|loc| {
                        [plan.src, plan.dst]
                            .into_iter()
                            .all(|other| MemoryPool::validate_disjoint_move(loc, other).is_ok())
                    })
                });
                if !disjoint || !dir.memory.matches_occupied(dst_loc, size, align) {
                    let released = dir.memory.release(self.root(), dst_loc);
                    rollback_plans(self.root(), &mut dir, &coord, &mut plans, n_plan);
                    return released.and(Err(Error::Conflict));
                }

                let res = dir
                    .objects
                    .get(slot_key)
                    .expect("slot exists")
                    .get()
                    .slow_acquire_write();
                if let Err(err) = res {
                    if dir.memory.release(self.root(), dst_loc).is_err() {
                        dir.memory.mark_quarantined(dst_loc.page_slot);
                    }
                    rollback_plans(self.root(), &mut dir, &coord, &mut plans, n_plan);
                    return Err(err);
                }
                plans[n_plan] = Some(MovePlan {
                    key: slot_key,
                    src: src_loc,
                    dst: dst_loc,
                    move_fn,
                });
                n_plan += 1;
            }
        }

        if n_plan == 0 {
            return Ok(report);
        }

        *batch = Some(Batch::Move(MoveBatch {
            plans: plans.map(|plan| plan.map(MoveState::Pending)),
            running: 0,
            limit,
        }));
        self.workers().wake_batch_workers();
        while matches!(batch.as_ref(), Some(Batch::Move(moves)) if !moves.complete()) {
            batch = self.s().batch_done.wait(batch).unwrap();
        }
        let Some(Batch::Move(moves)) = batch.take() else {
            unreachable!("published move batch");
        };

        let mut src_locs = [None; MAX_MOVE_BATCH];
        let mut uncertain = false;
        let release = {
            let mut dir = self.directory().write().unwrap_or_else(|e| e.into_inner());
            let coord = self
                .coord()
                .engine
                .read()
                .unwrap_or_else(|e| e.into_inner());
            for (i, plan) in moves.plans.into_iter().take(n_plan).enumerate() {
                let Some(MoveState::Executed(p, moved)) = plan else {
                    unreachable!("completed move batch");
                };
                if !moved {
                    uncertain = true;
                    dir.memory.mark_quarantined(p.dst.page_slot);
                    let _ =
                        dir.finish_destroy(self.root(), p.key, DestroyOutcome::UncertainPayload);
                    self.coord()
                        .wait
                        .publish_lanes(coord.release_permission(p.key), None);
                    continue;
                }
                src_locs[i] = Some(p.src);
                let obj = dir.objects.get_mut(p.key).expect("slot exists").get_mut();
                obj.extent = Some(p.dst);
                obj.ptr = p.dst.ptr;
                let _ = obj.release_write_word();
                self.coord()
                    .wait
                    .publish_lanes(coord.release_permission(p.key), None);
                report.moved_objects += 1;
            }
            dir.memory
                .release_batch(self.root(), src_locs.into_iter().flatten())
        };
        drop(batch);
        self.workers().request_scan();
        release
            .map(|reclaimed| {
                report.reclaimed_pages = reclaimed;
                report
            })
            .and_then(|report| {
                if uncertain {
                    Err(Error::Quarantined)
                } else {
                    Ok(report)
                }
            })
    }

    #[cfg(test)]
    fn observe_move(&self) {
        let observer = self.s().move_observer.lock().unwrap().clone();
        if let Some(observer) = observer {
            observer();
        }
    }

    /// Non-consuming quiescent close check (useful under `Arc<SharedPace>`).
    ///
    /// # Errors
    /// Progress report that never waits for retained obligations to
    /// drain. Entering `Closing` cancels unaccepted requests and retires
    /// terminal ones, then destroys eligible objects outside internal
    /// locks. The caller that drives progress runs those destructors
    /// synchronously, so its wall-clock time is bounded by user
    /// destructor code and brief metadata-lock waits, not by close
    /// completion; concurrent callers fail fast instead of duplicating
    /// or blocking on that work.
    /// - `IncompleteClose` while leases, accepted work, worker jobs,
    ///   dependency cycles, quarantined storage, or an in-progress worker
    ///   join remain. Retry after the blocker clears; concurrent callers
    ///   observe `IncompleteClose` while another call is in progress.
    pub fn close_poll(&self) -> Result<(), Error> {
        self.close_internal(false)
    }

    /// Consuming orderly close; returns `Self` intact if live leases,
    /// accepted requests, live worker jobs, or quarantined objects prevent cleanup.
    #[allow(clippy::result_large_err)]
    pub fn try_close(self) -> Result<(), CloseError<Self>> {
        match self.close_internal(true) {
            Ok(()) => Ok(()),
            Err(error) => Err(CloseError { error, root: self }),
        }
    }

    fn close_internal(&self, from_consuming_or_drop: bool) -> Result<(), Error> {
        struct CloseProgress<'a>(&'a AtomicBool);
        impl Drop for CloseProgress<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let progressing = &self.s().close_progress;
        progressing
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .map_err(|_| Error::IncompleteClose)?;
        let _progress = CloseProgress(progressing);
        self.admission().begin_permanent_close();
        let mut close_notifications = GrantNotifications::default();
        {
            let mut dir = self
                .directory()
                .write()
                .map_err(|_| Error::IncompleteClose)?;
            if dir.phase == RootPhase::Closed {
                return Ok(());
            }
            dir.phase = RootPhase::Closing;
            if let Ok(mut coord) = self.coord().lock() {
                let dir_ref: &EngineCore = &dir;
                close_notifications =
                    coord.cancel_all_unaccepted(self.root(), &mut |coord, slot| {
                        self.reconcile_object_queue(dir_ref, coord, slot);
                    });
                coord.retire_all_terminal(self.root());
            }
        }
        self.coord()
            .wait
            .publish_lanes(close_notifications.lanes, None);

        if self.admission().has_in_flight()
            || (self.workers().has_live_jobs() && !from_consuming_or_drop)
        {
            return Err(Error::IncompleteClose);
        }
        if from_consuming_or_drop && !self.workers().shutdown(self.root()) {
            return Err(Error::IncompleteClose);
        }
        if !from_consuming_or_drop && !self.workers().poll_shutdown()? {
            return Err(Error::IncompleteClose);
        }
        self.credits_bank().drain_all(self.root().ledger());

        let mut cursor = 0usize;
        loop {
            let next_target = {
                let mut dir = self
                    .directory()
                    .write()
                    .map_err(|_| Error::IncompleteClose)?;
                let target_res = {
                    let mut coord = self.coord().lock().map_err(|_| Error::IncompleteClose)?;
                    let eligible =
                        |key, slot: &crate::backend::RawOwned<crate::object::ObjectSlot>| {
                            let s = slot.get();
                            matches!(
                                s.state,
                                ObjectState::Alive | ObjectState::BlockedByDependency
                            ) && s.active_readers() == 0
                                && !s.active_writer()
                                && dir.graph.in_degree(s.graph_node) == 0
                                && !coord.has_live_for_target(EffectTarget::Object(key))
                        };
                    let found = dir
                        .objects
                        .find_next_keyed_from(cursor, &eligible)
                        .or_else(|| {
                            if cursor > 0 {
                                dir.objects.find_next_keyed_from(0, &eligible)
                            } else {
                                None
                            }
                        });
                    if let Some((idx, key)) = found {
                        cursor = idx + 1;
                        let (was_blocked, gn) = {
                            let obj = dir.objects.get_mut(key).expect("key exists").get_mut();
                            let was_blocked = obj.state == ObjectState::BlockedByDependency;
                            obj.state = ObjectState::Destroying;
                            obj.mark_destroying();
                            (was_blocked, obj.graph_node)
                        };
                        if was_blocked {
                            dir.blocked_objects = dir.blocked_objects.saturating_sub(1);
                        }
                        dir.graph.mark_destroying(gn);
                        let obj = dir.objects.get(key).expect("key exists").get();
                        Some((key, obj.ptr, obj.drop_fn))
                    } else {
                        coord.retire_all_terminal(self.root());
                        None
                    }
                };

                match target_res {
                    Some(t) => t,
                    None => {
                        let live_reqs = self.coord().lock().is_ok_and(|c| c.has_live_requests());
                        dir.memory.reclaim_empty(self.root());
                        let pre_incomplete = dir.quarantined_objects > 0
                            || dir.zst_active_leases.load(Ordering::SeqCst) > 0
                            || dir.memory.has_retained_obligations()
                            || dir.objects.len() > 0
                            || live_reqs
                            || self.workers().has_live_jobs()
                            || self.admission().has_in_flight();
                        if pre_incomplete {
                            return Err(Error::IncompleteClose);
                        }
                        if let Ok(mut coord) = self.coord().lock() {
                            coord.teardown(self.root());
                        }
                        dir.graph.teardown(self.root());
                        dir.streams.teardown(self.root());
                        dir.objects.teardown(self.root());
                        dir.memory.teardown(self.root());
                        self.credits_bank().drain_all(self.root().ledger());
                        let (avail, credits, reserved, charged) = self.root().ledger().snapshot();
                        if credits > 0
                            || reserved > 0
                            || charged > 0
                            || avail != self.root().limit()
                            || self.root().outstanding() > 0
                        {
                            return Err(Error::IncompleteClose);
                        }
                        if !self.admission().mark_closed_if_quiescent() {
                            return Err(Error::IncompleteClose);
                        }
                        dir.phase = RootPhase::Closed;
                        return Ok(());
                    }
                }
            };

            let (key, ptr, drop_fn) = next_target;
            let drop_outcome = if drop_object_outside_lock(drop_fn, ptr) {
                DestroyOutcome::Completed
            } else {
                DestroyOutcome::Panicked
            };
            let mut dir = self
                .directory()
                .write()
                .map_err(|_| Error::IncompleteClose)?;
            let _ = dir.finish_destroy(self.root(), key, drop_outcome);
        }
    }

    // Checked deltas, isolated batches, segmented streams,
    // cross-engine transactions, and consuming mode conversion.

    /// Applies an explicit checked signed delta, failing cleanly on
    /// arithmetic overflow without mutating the object.
    pub fn apply_delta_i64(&self, h: Handle<i64>, delta: i64) -> Result<i64, Error> {
        let mut lease = self.write(h)?;
        let result = match (*lease).checked_add(delta) {
            Some(next) => {
                *lease = next;
                Ok(next)
            }
            None => Err(Error::LayoutInvalid {
                detail: "checked i64 delta overflow",
            }),
        };
        if let Err(e) = result {
            lease.outcome = Err(e);
        }
        result
    }

    /// Applies an explicit checked unsigned delta.
    pub fn apply_delta_u64(&self, h: Handle<u64>, delta: i64) -> Result<u64, Error> {
        let mut lease = self.write(h)?;
        let result = match if delta >= 0 {
            (*lease).checked_add(delta as u64)
        } else {
            (*lease).checked_sub(delta.unsigned_abs())
        } {
            Some(next) => {
                *lease = next;
                Ok(next)
            }
            None => Err(Error::LayoutInvalid {
                detail: "checked u64 delta overflow",
            }),
        };
        if let Err(e) = result {
            lease.outcome = Err(e);
        }
        result
    }

    /// Submits a deferred checked delta request (preserving FIFO queue
    /// order and read barriers; commit executes non-blocking after grant).
    pub fn execute_queued_delta_i64(
        &self,
        id: RequestId,
        h: Handle<i64>,
        delta: i64,
    ) -> Result<i64, Error> {
        let mut w = self.try_accept_write(id, h)?;
        let next = match (*w).checked_add(delta) {
            Some(next) => next,
            None => {
                let error = Error::LayoutInvalid {
                    detail: "checked i64 delta overflow",
                };
                w.outcome = Err(error);
                return Err(error);
            }
        };
        *w = next;
        Ok(next)
    }

    /// Isolated batch: executes independent checked deltas in isolation
    /// using non-blocking try-acquisition so an active conflict or arithmetic
    /// overflow on one entry yields its own error without aborting or delaying
    /// unrelated entries.
    pub fn batch_isolated_deltas_i64<const N: usize>(
        &self,
        ops: &[(Handle<i64>, i64); N],
    ) -> [Result<i64, Error>; N] {
        std::array::from_fn(|i| {
            let (h, delta) = ops[i];
            let mut w = self.try_write(h)?;
            match (*w).checked_add(delta) {
                Some(next) => {
                    *w = next;
                    Ok(next)
                }
                None => {
                    let error = Error::LayoutInvalid {
                        detail: "checked i64 delta overflow",
                    };
                    w.outcome = Err(error);
                    Err(error)
                }
            }
        })
    }

    /// Creates an empty segmented byte stream and returns its generational ID.
    pub fn create_stream(&self) -> Result<StreamId, Error> {
        let _admit = self.admission().enter(thread_slot_hint())?;
        let mut dir = self.directory().write().map_err(|_| Error::Closed)?;
        if dir.phase != RootPhase::Active {
            return Err(Error::Closed);
        }
        dir.streams.create_stream(self.root(), self.instance())
    }

    /// Returns the current length in bytes of the stream.
    pub fn stream_len(&self, id: StreamId) -> Result<usize, Error> {
        let _admit = self.admission().enter(thread_slot_hint())?;
        let dir = self.directory().read().map_err(|_| Error::Closed)?;
        if dir.phase != RootPhase::Active {
            return Err(Error::Closed);
        }
        dir.streams.stream_len(self.instance(), id)
    }

    /// Reads `dst.len()` bytes starting at `offset` coordinated via `ByteRangeRead`.
    pub fn stream_read(&self, id: StreamId, offset: usize, dst: &mut [u8]) -> Result<(), Error> {
        let _admit = self.admission().enter(thread_slot_hint())?;
        // blocking stream acquisition fails closed while untracked
        // leases exist on this thread (no slot probe can prove safety).
        if overflowed() {
            return Err(Error::Conflict);
        }
        let mut ticket = self.coord().wait.ticket()?;
        let eff = [Effect {
            target: EffectTarget::Stream(id.slot),
            access: EffectAccess::ByteRangeRead {
                start: offset,
                len: dst.len(),
            },
        }];

        let mut dir = self.directory().read().map_err(|_| Error::Closed)?;
        let mut coord = self.coord().lock().map_err(|_| Error::Closed)?;
        if dir.phase != RootPhase::Active {
            return Err(Error::Closed);
        }
        // Validate range bounds upfront before queueing.
        let cur_len = dir.streams.stream_len(self.instance(), id)?;
        let end = offset.checked_add(dst.len()).ok_or(Error::LayoutInvalid {
            detail: "stream read range overflow",
        })?;
        if end > cur_len {
            return Err(Error::LayoutInvalid {
                detail: "stream read out of bounds",
            });
        }
        let req_id = coord.register(self.root(), &eff, &[])?;

        coord.mark_request_handover(req_id);
        self.workers().request_scan();
        let mut coord = crate::sync_adapter::downgrade_write_guard(coord, &self.coord().engine);
        loop {
            if dir.phase != RootPhase::Active {
                drop(coord);
                let mut coord = self.coord().lock().map_err(|_| Error::Closed)?;
                let events = coord
                    .cancel_with_events(self.root(), req_id, |coord, slot| {
                        self.reconcile_object_queue(&dir, coord, slot);
                    })
                    .unwrap_or_default();
                let _ = coord.retire(self.root(), req_id);
                drop(coord);
                drop(dir);
                self.coord().wait.notify_grants(events);
                return Err(Error::Closed);
            }
            if self.grant_registered(&coord, &dir, req_id, true)? {
                coord.accept(req_id)?;
                drop(coord);
                let res = dir.streams.read(self.instance(), id, offset, dst);
                self.finish_stream_request(&dir, req_id, res);
                drop(dir);
                self.service_release_events();
                return res;
            }
            if self.request_waits_on_held(&coord, req_id) {
                drop(coord);
                let mut coord = self.coord().lock().map_err(|_| Error::Closed)?;
                let events = coord
                    .cancel_with_events(self.root(), req_id, |coord, slot| {
                        self.reconcile_object_queue(&dir, coord, slot);
                    })
                    .unwrap_or_default();
                let _ = coord.retire(self.root(), req_id);
                drop(coord);
                drop(dir);
                self.coord().wait.notify_grants(events);
                self.service_release_events();
                return Err(Error::Conflict);
            }
            drop(dir);
            self.wait_coord(coord, ticket)?;
            ticket = self.coord().wait.request_ticket(req_id)?;
            dir = self.directory().read().map_err(|_| Error::Closed)?;
            coord = self.coord().engine.read().map_err(|_| Error::Closed)?;
        }
    }

    /// Overwrites `[offset, offset + src.len())` coordinated via `ByteRangeWrite`
    /// under shared `directory.read()` lock so disjoint byte ranges execute
    /// concurrently.
    pub fn stream_overwrite(&self, id: StreamId, offset: usize, src: &[u8]) -> Result<(), Error> {
        let _admit = self.admission().enter(thread_slot_hint())?;
        if overflowed() {
            return Err(Error::Conflict);
        }
        let mut ticket = self.coord().wait.ticket()?;
        let eff = [Effect {
            target: EffectTarget::Stream(id.slot),
            access: EffectAccess::ByteRangeWrite {
                start: offset,
                len: src.len(),
            },
        }];

        let mut dir = self.directory().read().map_err(|_| Error::Closed)?;
        let mut coord = self.coord().lock().map_err(|_| Error::Closed)?;
        if dir.phase != RootPhase::Active {
            return Err(Error::Closed);
        }
        let cur_len = dir.streams.stream_len(self.instance(), id)?;
        let end = offset.checked_add(src.len()).ok_or(Error::LayoutInvalid {
            detail: "stream overwrite range overflow",
        })?;
        if end > cur_len {
            return Err(Error::LayoutInvalid {
                detail: "stream overwrite out of bounds",
            });
        }
        let req_id = coord.register(self.root(), &eff, &[])?;

        coord.mark_request_handover(req_id);
        self.workers().request_scan();
        let mut coord = crate::sync_adapter::downgrade_write_guard(coord, &self.coord().engine);
        loop {
            if dir.phase != RootPhase::Active {
                drop(coord);
                let mut coord = self.coord().lock().map_err(|_| Error::Closed)?;
                let events = coord
                    .cancel_with_events(self.root(), req_id, |coord, slot| {
                        self.reconcile_object_queue(&dir, coord, slot);
                    })
                    .unwrap_or_default();
                let _ = coord.retire(self.root(), req_id);
                drop(coord);
                drop(dir);
                self.coord().wait.notify_grants(events);
                return Err(Error::Closed);
            }
            if self.grant_registered(&coord, &dir, req_id, true)? {
                coord.accept(req_id)?;
                // Release `coord` while keeping `dir.read()` + `req_id` Accepted:
                // disjoint concurrent overwrites proceed in parallel.
                drop(coord);
                let res = dir
                    .streams
                    .prepare_overwrite(self.instance(), id, offset, src)
                    .map(|overwrite| overwrite.execute());
                self.finish_stream_request(&dir, req_id, res);
                drop(dir);
                self.service_release_events();
                return res;
            }
            if self.request_waits_on_held(&coord, req_id) {
                drop(coord);
                let mut coord = self.coord().lock().map_err(|_| Error::Closed)?;
                let events = coord
                    .cancel_with_events(self.root(), req_id, |coord, slot| {
                        self.reconcile_object_queue(&dir, coord, slot);
                    })
                    .unwrap_or_default();
                let _ = coord.retire(self.root(), req_id);
                drop(coord);
                drop(dir);
                self.coord().wait.notify_grants(events);
                self.service_release_events();
                return Err(Error::Conflict);
            }
            drop(dir);
            self.wait_coord(coord, ticket)?;
            ticket = self.coord().wait.request_ticket(req_id)?;
            dir = self.directory().read().map_err(|_| Error::Closed)?;
            coord = self.coord().engine.read().map_err(|_| Error::Closed)?;
        }
    }

    fn run_stream_structural<F>(&self, id: StreamId, op: F) -> Result<(), Error>
    where
        F: FnOnce(&mut EngineCore, &PageRoot, InstanceId) -> Result<(), Error>,
    {
        let _admit = self.admission().enter(thread_slot_hint())?;
        if overflowed() {
            return Err(Error::Conflict);
        }
        let mut ticket = self.coord().wait.ticket()?;
        let eff = [Effect {
            target: EffectTarget::Stream(id.slot),
            access: EffectAccess::Structural,
        }];
        let mut dir = self.directory().write().map_err(|_| Error::Closed)?;
        let mut coord = self.coord().lock().map_err(|_| Error::Closed)?;
        if dir.phase != RootPhase::Active {
            return Err(Error::Closed);
        }
        let _ = dir.streams.stream_len(self.instance(), id)?;
        let req_id = coord.register(self.root(), &eff, &[])?;
        coord.mark_request_handover(req_id);
        self.workers().request_scan();
        loop {
            if dir.phase != RootPhase::Active {
                let events = coord
                    .cancel_with_events(self.root(), req_id, |coord, slot| {
                        self.reconcile_object_queue(&dir, coord, slot);
                    })
                    .unwrap_or_default();
                let _ = coord.retire(self.root(), req_id);
                drop(coord);
                drop(dir);
                self.coord().wait.notify_grants(events);
                return Err(Error::Closed);
            }
            if self.grant_registered(&coord, &dir, req_id, true)? {
                coord.accept(req_id)?;
                drop(coord);
                let res = op(&mut dir, self.root(), self.instance());
                self.finish_stream_request(&dir, req_id, res);
                drop(dir);
                self.service_release_events();
                return res;
            }
            if self.request_waits_on_held(&coord, req_id) {
                let events = coord
                    .cancel_with_events(self.root(), req_id, |coord, slot| {
                        self.reconcile_object_queue(&dir, coord, slot);
                    })
                    .unwrap_or_default();
                let _ = coord.retire(self.root(), req_id);
                drop(coord);
                drop(dir);
                self.coord().wait.notify_grants(events);
                self.service_release_events();
                return Err(Error::Conflict);
            }
            drop(dir);
            self.wait_coord(coord, ticket)?;
            ticket = self.coord().wait.request_ticket(req_id)?;
            dir = self.directory().write().map_err(|_| Error::Closed)?;
            coord = self.coord().lock().map_err(|_| Error::Closed)?;
        }
    }

    fn finish_stream_request(&self, dir: &EngineCore, id: RequestId, outcome: Result<(), Error>) {
        if let Ok(mut coord) = self.coord().lock()
            && let Ok(events) = coord.commit_reconciling(self.root(), id, outcome, |coord, slot| {
                self.reconcile_object_queue(dir, coord, slot);
            })
        {
            let _ = coord.retire(self.root(), id);
            self.coord().wait.notify_grants(events);
        }
    }

    /// Appends `src` to the end of the stream, staging all segments before publishing.
    pub fn stream_append(&self, id: StreamId, src: &[u8]) -> Result<(), Error> {
        self.run_stream_structural(id, |d, root, inst| d.streams.append(root, inst, id, src))
    }

    /// Inserts `src` at `offset`, shifting subsequent bytes.
    pub fn stream_insert(&self, id: StreamId, offset: usize, src: &[u8]) -> Result<(), Error> {
        self.run_stream_structural(id, |d, root, inst| {
            d.streams.insert(root, inst, id, offset, src)
        })
    }

    /// Removes `len` bytes starting at `offset`.
    pub fn stream_remove(&self, id: StreamId, offset: usize, len: usize) -> Result<(), Error> {
        self.run_stream_structural(id, |d, root, inst| {
            d.streams.remove(root, inst, id, offset, len)
        })
    }

    /// Resizes the stream to `new_len` bytes, filling grown space with `fill`.
    pub fn stream_resize(&self, id: StreamId, new_len: usize, fill: u8) -> Result<(), Error> {
        self.run_stream_structural(id, |d, root, inst| {
            d.streams.resize(root, inst, id, new_len, fill)
        })
    }

    /// Closes and releases the stream.
    pub fn stream_close(&self, id: StreamId) -> Result<(), Error> {
        let mut dir = self.directory().write().map_err(|_| Error::Closed)?;
        if dir.phase == RootPhase::Closing {
            let coord = self.coord().lock().map_err(|_| Error::Closed)?;
            if coord.has_live_for_target(EffectTarget::Stream(id.slot)) {
                return Err(Error::Conflict);
            }
            return dir.streams.close_stream(self.root(), self.instance(), id);
        }
        if dir.phase == RootPhase::Closed {
            return Err(Error::Closed);
        }
        drop(dir);
        self.run_stream_structural(id, |d, root, inst| d.streams.close_stream(root, inst, id))
    }

    /// Unified cross-engine atomic transaction: coordinates
    /// an exclusive typed object write AND a stream byte-range overwrite under ONE
    /// multi-effect `CoordEngine` request, validating integer overflow AND stream
    /// range bounds before mutating either resource.
    ///
    /// # Errors
    /// Atomic across both effects: a checked-overflow or out-of-bounds
    /// failure leaves the counter and the stream bytes unchanged, and the
    /// failure outcome is recorded so required-success successors are
    /// cascade-canceled instead of observing a false success.
    /// - `LayoutInvalid` on checked delta overflow or invalid stream range.
    /// - `Conflict` for same-thread self-conflicts (including batch-held targets).
    /// - `Closed` if the root is not active.
    /// - Handle/stream validation errors (`StaleGeneration`, `WrongType`,
    ///   `CrossInstance`) for invalid counter or stream IDs.
    pub fn tx_delta_and_stream_overwrite(
        &self,
        h: Handle<i64>,
        delta: i64,
        sid: StreamId,
        offset: usize,
        src: &[u8],
    ) -> Result<i64, Error> {
        let _admit = self.admission().enter(thread_slot_hint())?;
        let mut ticket = self.coord().wait.ticket()?;
        if has_self_conflict(self.instance(), h.slot, true) {
            return Err(Error::Conflict);
        }
        let eff = [
            Effect {
                target: EffectTarget::Object(h.slot),
                access: EffectAccess::Write,
            },
            Effect {
                target: EffectTarget::Stream(sid.slot),
                access: EffectAccess::ByteRangeWrite {
                    start: offset,
                    len: src.len(),
                },
            },
        ];

        let mut dir = self.directory().read().map_err(|_| Error::Closed)?;
        let mut coord = self.coord().lock().map_err(|_| Error::Closed)?;
        if dir.phase != RootPhase::Active {
            return Err(Error::Closed);
        }
        dir.validate_handle(self.instance(), h)?;
        let obj = dir.lookup_alive(h.slot, TypeId::of::<i64>())?;
        let _ = dir
            .streams
            .prepare_overwrite(self.instance(), sid, offset, src)?;

        if coord.current_thread_batch_holds(eff[0].target) {
            return Err(Error::Conflict);
        }
        let req_id = coord.register(self.root(), &eff, &[])?;
        coord.defer_object_grant(req_id);
        if let Err(e) = obj.set_slow_queue_and_pending_writer(true) {
            let events = coord
                .cancel_with_events(self.root(), req_id, |_, _| {})
                .unwrap_or_default();
            let _ = coord.retire(self.root(), req_id);
            self.coord().wait.notify_grants(events);
            return Err(e);
        }

        coord.mark_request_handover(req_id);
        self.workers().request_scan();
        let mut coord = crate::sync_adapter::downgrade_write_guard(coord, &self.coord().engine);
        loop {
            if dir.phase != RootPhase::Active {
                drop(coord);
                let mut coord = self.coord().lock().map_err(|_| Error::Closed)?;
                self.cleanup_abandoned_single(h.slot, req_id, true, &mut coord, Some(&dir));
                drop(coord);
                drop(dir);
                return Err(Error::Closed);
            }
            let obj = match dir.lookup_alive(h.slot, TypeId::of::<i64>()) {
                Ok(o) => o,
                Err(e) => {
                    drop(coord);
                    let mut coord = self.coord().lock().map_err(|_| Error::Closed)?;
                    self.cleanup_abandoned_single(h.slot, req_id, true, &mut coord, Some(&dir));
                    drop(coord);
                    drop(dir);
                    return Err(e);
                }
            };
            if self.grant_registered(&coord, &dir, req_id, true)? {
                let overwrite =
                    match dir
                        .streams
                        .prepare_overwrite(self.instance(), sid, offset, src)
                    {
                        Ok(overwrite) => overwrite,
                        Err(e) => {
                            drop(coord);
                            let mut coord = self.coord().lock().map_err(|_| Error::Closed)?;
                            self.cleanup_abandoned_single(
                                h.slot,
                                req_id,
                                true,
                                &mut coord,
                                Some(&dir),
                            );
                            drop(coord);
                            drop(dir);
                            self.service_release_events();
                            return Err(e);
                        }
                    };
                let mut perms = ProvisionalPermBatch::new(&dir, &coord, self);
                let ptr = match perms.try_acquire(h.slot, true) {
                    Ok(ptr) => ptr,
                    Err(e) => {
                        drop(perms);
                        drop(coord);
                        let mut coord = self.coord().lock().map_err(|_| Error::Closed)?;
                        self.cleanup_abandoned_single(h.slot, req_id, true, &mut coord, Some(&dir));
                        drop(coord);
                        drop(dir);
                        self.service_release_events();
                        return Err(e);
                    }
                };
                coord.accept(req_id)?;
                obj.clear_pending_writer(true);
                perms.commit();
                drop(coord);
                // Perform checked arithmetic + overwrite while holding `dir.read()`
                // and BEFORE releasing `lease` (no `RwLock` deadlock on panic).
                let res = {
                    // SAFETY: `perms` acquired exclusive write access to `h` (`i64`)
                    // and `dir.read()` pins the stream mapping.
                    let mut lease = SharedWriteLease {
                        ptr,
                        pace: self,
                        handle: h,
                        req_id: Some(req_id),
                        retire_on_drop: true,
                        outcome: Ok(()),
                        _reentry: Some(ReentryToken::record_request(
                            self.instance(),
                            h.slot,
                            true,
                            req_id,
                        )),
                        _marker: PhantomData,
                    };
                    // B14: a panic from `execute` (internal invariant
                    // expect) previously unwound with the delta already
                    // written, the request outcome still `Ok`, and the
                    // lease dropping before `dir`. Catch it, restore
                    // the old value, record failure, drop in order, and
                    // only then resume the unwind.
                    let old_value = *lease;
                    let mut panic_payload = None;
                    let out = match (*lease).checked_add(delta) {
                        Some(next) => {
                            *lease = next;
                            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                overwrite.execute()
                            })) {
                                Ok(()) => Ok(next),
                                Err(payload) => {
                                    *lease = old_value;
                                    panic_payload = Some(payload);
                                    Err(Error::Quarantined)
                                }
                            }
                        }
                        None => Err(Error::LayoutInvalid {
                            detail: "checked i64 delta overflow",
                        }),
                    };
                    if let Err(e) = out {
                        lease.outcome = Err(e);
                    }
                    // Drop `dir` before `lease` drops (`release_write_lease` takes `dir.read()`).
                    drop(dir);
                    drop(lease);
                    if let Some(payload) = panic_payload {
                        std::panic::resume_unwind(payload);
                    }
                    out
                };
                return res;
            }
            if self.request_waits_on_held(&coord, req_id) {
                drop(coord);
                let mut coord = self.coord().lock().map_err(|_| Error::Closed)?;
                self.cleanup_abandoned_single(h.slot, req_id, true, &mut coord, Some(&dir));
                drop(coord);
                drop(dir);
                self.service_release_events();
                return Err(Error::Conflict);
            }
            drop(dir);
            self.wait_coord(coord, ticket)?;
            ticket = self.coord().wait.request_ticket(req_id)?;
            dir = self.directory().read().map_err(|_| Error::Closed)?;
            coord = self.coord().engine.read().map_err(|_| Error::Closed)?;
        }
    }

    /// Adds a dependency edge `dependent -> dependency` (`dependent` must finish
    /// destruction BEFORE `dependency` can be destroyed).
    pub fn add_dependency(
        &self,
        dependent: impl Into<AnyHandle>,
        dependency: impl Into<AnyHandle>,
    ) -> Result<(), Error> {
        let _admit = self.admission().enter(thread_slot_hint())?;
        let mut dir = self.directory().write().map_err(|_| Error::Closed)?;
        dir.add_object_dependency(
            self.root(),
            self.instance(),
            dependent.into(),
            dependency.into(),
        )
    }

    /// Removes one multiplicity unit of edge `dependent -> dependency`.
    pub fn remove_dependency(
        &self,
        dependent: impl Into<AnyHandle>,
        dependency: impl Into<AnyHandle>,
    ) -> Result<(), Error> {
        let mut dir = self.directory().write().map_err(|_| Error::Closed)?;
        if dir.phase == RootPhase::Closed {
            return Err(Error::Closed);
        }
        dir.remove_object_dependency(
            self.root(),
            self.instance(),
            dependent.into(),
            dependency.into(),
        )
    }

    /// Destroys a closed acyclic group of objects sequentially in dependency-ready order.
    pub fn group_destroy(&self, items: &[AnyHandle]) -> Result<usize, Error> {
        self.group_destroy_serial(items)
    }

    /// Destroys ready nodes on persistent workers and waits for finalization.
    /// `max_threads` is clamped to `1..=configured capacity`; worker callbacks
    /// and calls overlapping another internal batch return [`Error::Conflict`].
    ///
    /// # Errors
    /// Validates and marks the whole group before any destructor runs;
    /// ready members are then claimed by workers in dependency order
    /// without a wave barrier (successors run as soon as their in-degree
    /// reaches zero).
    /// - `Conflict` before marking anything if nested in a worker job,
    ///   another batch is reserved, or the pool is saturated.
    /// - `Closed` if the root is not active or workers cannot run.
    /// - `DependencyFailed` if a member is dependency-blocked or has
    ///   incoming edges from outside the group.
    /// - `Quarantined` if a destructor panics: that payload is retained
    ///   quarantined, dependents become blocked and are not dropped,
    ///   independent members still complete, and retries never replay
    ///   the panicking destructor.
    pub fn group_destroy_parallel(
        self: &Arc<Self>,
        items: &[AnyHandle],
        max_threads: usize,
    ) -> Result<usize, Error> {
        let _admit = self.admission().enter(thread_slot_hint())?;
        if items.is_empty() {
            return Ok(0);
        }
        let (_reservation, limit) = self.workers().start_batch(self, max_threads)?;
        let mut batch = self.s().batch.lock().map_err(|_| Error::Closed)?;
        if batch.is_some() {
            return Err(Error::Conflict);
        }
        *batch = Some(Batch::Destroy(self.prepare_shared_group(items, limit)?));
        self.workers().wake_batch_workers();
        while matches!(batch.as_ref(), Some(Batch::Destroy(destroy)) if !destroy.done) {
            batch = self.s().batch_done.wait(batch).unwrap();
        }
        let Some(Batch::Destroy(finished)) = batch.take() else {
            unreachable!("published destroy batch");
        };
        finished.result()
    }

    pub(crate) fn run_batch_step(&self) -> bool {
        let mut locked = self.s().batch.lock().unwrap();
        let batch = match locked.as_mut() {
            Some(Batch::Move(moves)) => {
                let Some((index, plan)) = moves.claim() else {
                    return false;
                };
                drop(locked);
                let moved = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    #[cfg(test)]
                    self.observe_move();
                    invoke_move_disjoint(plan.move_fn, plan.src.ptr, plan.dst.ptr);
                }))
                .map_err(crate::object::dispose_panic_payload)
                .is_ok();
                let mut locked = self.s().batch.lock().unwrap();
                let Some(Batch::Move(moves)) = locked.as_mut() else {
                    unreachable!("claimed move batch");
                };
                moves.plans[index] = Some(MoveState::Executed(plan, moved));
                moves.running -= 1;
                if moves.complete() {
                    self.s().batch_done.notify_one();
                } else {
                    self.workers().wake_batch_workers();
                }
                return true;
            }
            Some(Batch::Destroy(batch)) => batch,
            None => return false,
        };
        if batch.done || batch.running == batch.limit {
            return false;
        }
        let task = {
            let dir = self.directory().read().unwrap_or_else(|e| e.into_inner());
            batch.claim_ready(&dir)
        };
        let Some(task) = task else {
            if batch.running == 0 {
                let blocked = batch.pending_slots();
                let mut lanes = 0u16;
                {
                    let mut dir = self.directory().write().unwrap_or_else(|e| e.into_inner());
                    batch.finish_blocked(&mut dir, self.root());
                    drop(dir);
                    if let Ok(coord) = self.coord().engine.read() {
                        for slot in blocked.into_iter().flatten() {
                            lanes |= coord.release_permission(slot);
                        }
                    }
                }
                drop(locked);
                self.coord().wait.publish_lanes(lanes, None);
                self.s().batch_done.notify_one();
            }
            return false;
        };
        drop(locked);

        let slot = task.slot;
        let outcome = if task.run() {
            DestroyOutcome::Completed
        } else {
            DestroyOutcome::Panicked
        };

        let mut locked = self.s().batch.lock().unwrap();
        let Some(Batch::Destroy(batch)) = locked.as_mut() else {
            unreachable!("claimed destroy batch");
        };
        {
            let mut dir = self.directory().write().unwrap_or_else(|e| e.into_inner());
            batch.finish(&mut dir, self.root(), slot, outcome);
        }
        drop(locked);
        self.publish_permission_release(slot);
        self.workers().wake_batch_workers();
        true
    }

    fn prepare_shared_group(
        &self,
        items: &[AnyHandle],
        limit: usize,
    ) -> Result<DestroyBatch, Error> {
        let mut dir = self.directory().write().map_err(|_| Error::Closed)?;
        {
            let coord = self.coord().lock().map_err(|_| Error::Closed)?;
            for h in items {
                if coord.has_live_for_target(EffectTarget::Object(h.slot)) {
                    return Err(Error::Conflict);
                }
            }
        }
        dir.prepare_group_destroy(self.instance(), items)?;
        Ok(DestroyBatch::new(items, limit, &dir))
    }

    fn group_destroy_serial(&self, items: &[AnyHandle]) -> Result<usize, Error> {
        let _admit = self.admission().enter(thread_slot_hint())?;
        if items.is_empty() {
            return Ok(0);
        }
        let mut batch = self.prepare_shared_group(items, 1)?;
        loop {
            let task = {
                let dir = self.directory().read().unwrap_or_else(|e| e.into_inner());
                batch.claim_ready(&dir)
            };
            let Some(task) = task else { break };
            let slot = task.slot;
            let outcome = if task.run() {
                DestroyOutcome::Completed
            } else {
                DestroyOutcome::Panicked
            };
            let mut dir = self.directory().write().unwrap_or_else(|e| e.into_inner());
            batch.finish(&mut dir, self.root(), slot, outcome);
            drop(dir);
            self.publish_permission_release(slot);
        }
        let blocked = batch.pending_slots();
        let mut dir = self.directory().write().unwrap_or_else(|e| e.into_inner());
        batch.finish_blocked(&mut dir, self.root());
        drop(dir);
        for slot in blocked.into_iter().flatten() {
            self.publish_permission_release(slot);
        }
        batch.result()
    }

    /// Consuming exclusive mode conversion (`SharedPace -> LocalPace`).
    /// Requires no active leases, live workers, in-flight admission, or live
    /// coordination requests; returns original `SharedPace` intact on
    /// failure. Idle live streams are preserved (an in-flight stream
    /// operation serializes on the directory lock taken here).
    #[allow(clippy::result_large_err)]
    pub fn try_into_local(mut self) -> Result<LocalPace, ConvertError<Self>> {
        let gate_res = match self.admission().try_begin_reversible_close() {
            Err(error) => Err(error),
            Ok(token) => {
                let check_res = (|| {
                    if self.workers().has_live_jobs() || self.admission().has_in_flight() {
                        return Err(Error::Conflict);
                    }
                    let dir = self.directory().write().map_err(|_| Error::Closed)?;
                    let coord = self.coord().lock().map_err(|_| Error::Closed)?;
                    if dir.phase != RootPhase::Active {
                        return Err(Error::Closed);
                    }
                    if dir.quarantined_objects > 0
                        || dir.zst_active_leases.load(Ordering::SeqCst) > 0
                        || dir.memory.has_active_leases_or_quarantine()
                        || coord.has_live_requests()
                    {
                        return Err(Error::Conflict);
                    }
                    let mut any_busy = false;
                    dir.objects.for_each(&mut |_, obj| {
                        let o = obj.get();
                        if o.active_readers() > 0 || o.active_writer() {
                            any_busy = true;
                        }
                    });
                    if any_busy {
                        return Err(Error::Conflict);
                    }
                    Ok(())
                })();

                if let Err(error) = check_res {
                    token.abort();
                    Err(error)
                } else {
                    assert!(
                        self.workers().shutdown(self.root()),
                        "exclusive root conversion"
                    );
                    self.credits_bank().drain_all(self.root().ledger());
                    token.commit();
                    Ok(())
                }
            }
        };

        if let Err(error) = gate_res {
            return Err(ConvertError { error, root: self });
        }
        let mut inner = self.inner.take().expect("SharedPace active");
        let _ = inner
            .coord
            .engine
            .get_mut()
            .map(|c| c.teardown(&inner.root));
        let core = inner.directory.into_inner().expect("unpoisoned rwlock");
        Ok(LocalPace::from_converted_parts(
            inner.root,
            inner.instance,
            core,
            inner.workers.effective_worker_count(),
            inner.warm_pages,
        ))
    }
}

impl Drop for SharedPace {
    fn drop(&mut self) {
        if self.inner.is_some() {
            let _ = self.close_internal(true);
            self.workers().shutdown(self.root());
        }
    }
}

#[cfg(test)]
mod cancellation_tests {
    use super::*;
    use crate::object::Config;

    thread_local! {
        pub(super) static BEFORE_TRY_GRANT: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
            const { std::cell::Cell::new(None) };
        pub(super) static BEFORE_BLOCKING_GRANT: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
            const { std::cell::Cell::new(None) };
        pub(super) static BEFORE_COORD_WAIT: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
            const { std::cell::Cell::new(None) };
    }

    #[test]
    #[ignore = "run in release with --ignored --nocapture for comparative timings"]
    fn compare_targeted_and_broadcast_lane_publication() {
        // Publication-cost comparison: targeted publishing locks and
        // notifies the registration lane plus the named request lanes;
        // the reference broadcast publishes all 16 request lanes (and
        // would wake every lane's waiters via per-lane `notify_all`).
        let pace = SharedPace::new(Config::new(65536)).unwrap();
        let wait = &pace.coord().wait;
        const ROUNDS: usize = 20_000;
        const SAMPLES: usize = 5;
        let mut timings = [[0u128; 2]; SAMPLES];
        for (sample, times) in timings.iter_mut().enumerate() {
            for mode in [sample % 2, 1 - sample % 2] {
                let now = std::time::Instant::now();
                for _ in 0..ROUNDS {
                    if mode == 0 {
                        wait.publish_lanes(1 << 3, None);
                    } else {
                        wait.publish_lanes(u16::MAX, None);
                    }
                }
                times[mode] = now.elapsed().as_nanos();
            }
        }
        for (mode, label, lanes) in [(0, "targeted (1 lane)", 1), (1, "broadcast (16 lanes)", 16)] {
            let mut times = timings.map(|sample| sample[mode]);
            times.sort_unstable();
            println!(
                "{label}: median {} ns/round over {ROUNDS} rounds; request lanes published per round: {lanes}",
                times[SAMPLES / 2] / ROUNDS as u128
            );
        }
    }

    #[test]
    fn saturated_request_lane_restarts_only_after_old_tickets_drain() {
        let lane = WaitLane::default();
        lane.state.lock().unwrap().epoch = u64::MAX - 1;
        let first = lane.ticket().unwrap();
        let second = lane.ticket().unwrap();
        lane.publish(None);
        first.wait().unwrap();
        assert_eq!(lane.state.lock().unwrap().epoch, u64::MAX);
        second.wait().unwrap();

        let fresh = lane.ticket().unwrap();
        assert_eq!(fresh.epoch, 0);
        lane.publish(None);
        fresh.wait().unwrap();
    }

    #[test]
    fn production_scan_does_not_resume_registry_discovery() {
        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let mut coord = pace.coord().lock().unwrap();
        let unrelated = coord
            .register(
                pace.root(),
                &[Effect {
                    target: EffectTarget::RootGate,
                    access: EffectAccess::Read,
                }],
                &[],
            )
            .unwrap();
        drop(coord);
        assert_eq!(pace.help_pending(128), 0);
        let coord = pace.coord().engine.read().unwrap();
        assert_eq!(coord.status(unrelated), Ok(RequestStatus::Pending));
    }

    #[test]
    fn provisional_permission_rollback_wakes_only_subscribed_target_lanes() {
        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let object = pace.insert(42u64).unwrap();
        let other = pace.insert(7u64).unwrap();
        let waiter = pace.submit_read(object).unwrap();
        let unrelated = pace.submit_read(other).unwrap();
        assert_ne!(waiter.wait_lane(), unrelated.wait_lane());
        let dir = pace.directory().read().unwrap();
        let coord = pace.coord().engine.read().unwrap();
        let mut batch = ProvisionalPermBatch::new(&dir, &coord, &pace);
        batch.try_acquire(object.slot, true).unwrap();
        let ticket = pace.coord().wait.request_ticket(waiter).unwrap();
        let unrelated_ticket = pace.coord().wait.request_ticket(unrelated).unwrap();
        assert_eq!(pace.grant_registered(&coord, &dir, waiter, true), Ok(false));
        drop(batch);
        let epoch = |id: RequestId| {
            pace.coord().wait.requests[id.wait_lane()]
                .state
                .lock()
                .unwrap()
                .epoch
        };
        assert_ne!(epoch(waiter), ticket.epoch);
        assert_eq!(epoch(unrelated), unrelated_ticket.epoch);
        assert_eq!(pace.grant_registered(&coord, &dir, waiter, true), Ok(true));
    }

    #[test]
    fn saturated_zst_counter_rejects_slow_acquisition_without_waiting() {
        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let object = pace.insert(()).unwrap();
        pace.directory()
            .read()
            .unwrap()
            .zst_active_leases
            .store(usize::MAX, Ordering::SeqCst);
        BEFORE_COORD_WAIT.set(Some(Box::new(|| {
            panic!("counter exhaustion must not park")
        })));
        let result = pace.acquire_blocking_single_slow(object, true);
        BEFORE_COORD_WAIT.set(None);
        pace.directory()
            .read()
            .unwrap()
            .zst_active_leases
            .store(0, Ordering::SeqCst);
        assert_eq!(result, Err(Error::Conflict));
        assert!(pace.try_write(object).is_ok());
    }

    #[test]
    fn permission_lane_follows_first_unavailable_batch_target() {
        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let a = pace.insert(1u64).unwrap();
        let b = pace.insert(2u64).unwrap();
        let dir = pace.directory().read().unwrap();
        let mut coord = pace.coord().lock().unwrap();
        let effects = [a.slot, b.slot].map(|slot| Effect {
            target: EffectTarget::Object(slot),
            access: EffectAccess::Write,
        });
        let id = coord.register(pace.root(), &effects, &[]).unwrap();
        coord.defer_object_grant(id);
        let coord = RwLockWriteGuard::downgrade(coord);
        let mut first = ProvisionalPermBatch::new(&dir, &coord, &pace);
        let mut second = ProvisionalPermBatch::new(&dir, &coord, &pace);
        first.try_acquire(a.slot, false).unwrap();
        second.try_acquire(b.slot, false).unwrap();

        let ticket = pace.coord().wait.request_ticket(id).unwrap();
        assert_eq!(pace.grant_registered(&coord, &dir, id, true), Ok(false));
        drop(first);
        assert_ne!(ticket.lane.state.lock().unwrap().epoch, ticket.epoch);
        drop(ticket);
        let ticket = pace.coord().wait.request_ticket(id).unwrap();
        assert_eq!(pace.grant_registered(&coord, &dir, id, true), Ok(false));
        assert_eq!(coord.release_permission(a.slot), 0);
        drop(second);
        assert_ne!(ticket.lane.state.lock().unwrap().epoch, ticket.epoch);
        assert_eq!(pace.grant_registered(&coord, &dir, id, true), Ok(true));
    }

    #[test]
    fn lease_completion_notifies_grant_from_target_handover() {
        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let object = pace.insert(1u64).unwrap();
        let pred = pace.submit_write(object).unwrap();
        let lease = pace.try_accept_write(pred, object).unwrap();
        let next = pace.submit_read(object).unwrap();
        assert_ne!(pred.wait_lane(), next.wait_lane());
        let ticket = pace.coord().wait.request_ticket(next).unwrap();
        drop(lease);
        assert_eq!(
            pace.coord().engine.read().unwrap().status(next),
            Ok(RequestStatus::Granted)
        );
        assert_ne!(ticket.lane.state.lock().unwrap().epoch, ticket.epoch);
    }

    #[test]
    fn abandoning_try_acquisition_skips_unrelated_request_lane() {
        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let object = pace.insert(1u64).unwrap();
        let other = pace.insert(2u64).unwrap();
        let held = pace.write(object).unwrap();
        let held_other = pace.write(other).unwrap();
        let unrelated = pace.submit_read(other).unwrap();
        let ticket = pace.coord().wait.request_ticket(unrelated).unwrap();
        assert_eq!(
            pace.acquire_try_single_slow(object, false),
            Err(Error::Conflict)
        );
        assert_eq!(ticket.lane.state.lock().unwrap().epoch, ticket.epoch);
        drop((held, held_other));
    }

    #[test]
    fn stream_completion_skips_unrelated_request_lane() {
        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let stream = pace.create_stream().unwrap();
        let object = pace.insert(1u64).unwrap();
        let held = pace.write(object).unwrap();
        let unrelated = pace.submit_read(object).unwrap();
        let ticket = pace.coord().wait.request_ticket(unrelated).unwrap();
        pace.stream_append(stream, b"a").unwrap();
        assert_eq!(ticket.lane.state.lock().unwrap().epoch, ticket.epoch);
        pace.stream_overwrite(stream, 0, b"b").unwrap();
        assert_eq!(ticket.lane.state.lock().unwrap().epoch, ticket.epoch);
        let mut out = [0];
        pace.stream_read(stream, 0, &mut out).unwrap();
        assert_eq!(out, *b"b");
        assert_eq!(ticket.lane.state.lock().unwrap().epoch, ticket.epoch);
        drop(held);
    }

    #[test]
    fn completing_lease_wakes_predecessor_subscriber_without_broadcast() {
        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let source = pace.insert(1u64).unwrap();
        let destination = pace.insert(2u64).unwrap();
        let other = pace.insert(3u64).unwrap();
        let held = pace.write(destination).unwrap();
        let held_other = pace.write(other).unwrap();
        let pred = pace.submit_write(source).unwrap();
        let lease = pace.try_accept_write(pred, source).unwrap();
        let succ = pace.submit_read_after(destination, pred, true).unwrap();
        let unrelated = pace.submit_read(other).unwrap();
        assert_ne!(unrelated.wait_lane(), pred.wait_lane());
        assert_ne!(unrelated.wait_lane(), succ.wait_lane());
        let successor_ticket = pace.coord().wait.request_ticket(succ).unwrap();
        let unrelated_ticket = pace.coord().wait.request_ticket(unrelated).unwrap();
        {
            let dir = pace.directory().read().unwrap();
            let coord = pace.coord().engine.read().unwrap();
            assert_eq!(pace.grant_registered(&coord, &dir, succ, true), Ok(false));
        }
        drop(lease);
        assert_eq!(
            pace.coord().engine.read().unwrap().status(succ),
            Ok(RequestStatus::Pending)
        );
        assert_ne!(
            successor_ticket.lane.state.lock().unwrap().epoch,
            successor_ticket.epoch
        );
        assert_eq!(
            unrelated_ticket.lane.state.lock().unwrap().epoch,
            unrelated_ticket.epoch
        );
        drop(held);
        assert_eq!(*pace.try_accept_read(succ, destination).unwrap(), 2);
        drop(held_other);
    }

    #[test]
    fn cancelling_queue_predecessor_skips_unrelated_request_lane() {
        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let object = pace.insert(42u64).unwrap();
        let other = pace.insert(7u64).unwrap();
        let held = pace.write(other).unwrap();
        let pred = pace.submit_write(object).unwrap();
        let waiter = pace.submit_read(object).unwrap();
        let unrelated = pace.submit_read(other).unwrap();
        assert_ne!(unrelated.wait_lane(), pred.wait_lane());
        assert_ne!(unrelated.wait_lane(), waiter.wait_lane());
        let ticket = pace.coord().wait.request_ticket(unrelated).unwrap();
        pace.cancel_request(pred).unwrap();
        assert_eq!(
            pace.coord().wait.requests[unrelated.wait_lane()]
                .state
                .lock()
                .unwrap()
                .epoch,
            ticket.epoch
        );
        assert_eq!(
            pace.coord().engine.read().unwrap().status(waiter),
            Ok(RequestStatus::Granted)
        );
        drop(held);
        pace.cancel_request(waiter).unwrap();
        pace.cancel_request(unrelated).unwrap();
        for id in [pred, waiter, unrelated] {
            pace.retire_request(id).unwrap();
        }
    }

    #[test]
    fn destroy_skips_unrelated_request_lane() {
        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let target = pace.insert(1u64).unwrap();
        let other = pace.insert(2u64).unwrap();
        let held = pace.write(other).unwrap();
        let unrelated = pace.submit_read(other).unwrap();
        let ticket = pace.coord().wait.request_ticket(unrelated).unwrap();
        pace.destroy(target).unwrap();
        assert_eq!(ticket.lane.state.lock().unwrap().epoch, ticket.epoch);
        drop(held);
        pace.cancel_request(unrelated).unwrap();
        pace.retire_request(unrelated).unwrap();
    }

    #[test]
    fn compaction_skips_unrelated_request_lane() {
        let pace = Arc::new(
            SharedPace::new(Config::new(256 * 1024).with_workers(2).with_page_size(512)).unwrap(),
        );
        let handles: [_; 8] = std::array::from_fn(|i| pace.insert_movable([i as u8; 128]).unwrap());
        for &handle in &handles[..3] {
            pace.destroy(handle).unwrap();
        }
        let other = pace.insert(9u64).unwrap();
        let held = pace.write(other).unwrap();
        let unrelated = pace.submit_read(other).unwrap();
        let ticket = pace.coord().wait.request_ticket(unrelated).unwrap();
        let report = pace.compact_parallel(2).unwrap();
        assert!(report.moved_objects >= 1);
        assert_eq!(ticket.lane.state.lock().unwrap().epoch, ticket.epoch);
        drop(held);
        pace.cancel_request(unrelated).unwrap();
        pace.retire_request(unrelated).unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "quarantine intentionally retains allocation")]
    fn group_destroy_blocked_skips_unrelated_request_lane() {
        struct Bomb;
        impl Drop for Bomb {
            fn drop(&mut self) {
                panic!("bomb");
            }
        }
        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let dep = pace.insert(Bomb).unwrap();
        let target = pace.insert(1u64).unwrap();
        let other = pace.insert(2u64).unwrap();
        pace.add_dependency(dep, target).unwrap();
        let held = pace.write(other).unwrap();
        let unrelated = pace.submit_read(other).unwrap();
        let ticket = pace.coord().wait.request_ticket(unrelated).unwrap();
        assert_eq!(
            pace.group_destroy(&[dep.any(), target.any()]),
            Err(Error::Quarantined)
        );
        assert_eq!(ticket.lane.state.lock().unwrap().epoch, ticket.epoch);
        drop(held);
        pace.cancel_request(unrelated).unwrap();
        pace.retire_request(unrelated).unwrap();
    }

    #[test]
    fn close_wakes_cancelled_waiter_without_unrelated_committed_lane() {
        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let done_obj = pace.insert(2u64).unwrap();
        let unrelated = pace.submit_read(done_obj).unwrap();
        let lease = pace.try_accept_read(unrelated, done_obj).unwrap();
        drop(lease);
        pace.retire_request(unrelated).unwrap();
        let unrelated_ticket = pace.coord().wait.request_ticket(unrelated).unwrap();
        let object = pace.insert(1u64).unwrap();
        let held = pace.write(object).unwrap();
        {
            let dir = pace.directory().read().unwrap();
            dir.objects
                .get(object.slot)
                .unwrap()
                .get()
                .set_slow_queue_and_pending_writer(true)
                .unwrap();
        }
        let pending = pace.submit_read(object).unwrap();
        let pending_ticket = pace.coord().wait.request_ticket(pending).unwrap();
        assert_eq!(pace.close_poll(), Err(Error::IncompleteClose));
        {
            let dir = pace.directory().read().unwrap();
            let word = dir
                .objects
                .get(object.slot)
                .unwrap()
                .get()
                .fast_word
                .load(Ordering::SeqCst);
            assert_eq!(
                word & (crate::object::PENDING_WRITERS_MASK | crate::object::SLOW_QUEUE_BIT),
                0
            );
        }
        assert_ne!(
            pending_ticket.lane.state.lock().unwrap().epoch,
            pending_ticket.epoch
        );
        assert_eq!(
            unrelated_ticket.lane.state.lock().unwrap().epoch,
            unrelated_ticket.epoch
        );
        drop(held);
    }

    #[test]
    fn notification_between_failed_predicate_and_wait_is_not_lost() {
        use std::{sync::mpsc, time::Duration};

        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let object = pace.insert(42u64).unwrap();
        let blocker = pace.read(object).unwrap();
        let (ready, failed) = mpsc::channel();
        let (resume, paused) = mpsc::channel();
        let (send, acquired) = mpsc::channel();
        let deadline = Duration::from_secs(5);
        thread::scope(|scope| {
            let pace = &pace;
            scope.spawn(move || {
                BEFORE_COORD_WAIT.set(Some(Box::new(move || {
                    ready.send(()).unwrap();
                    paused.recv_timeout(deadline).unwrap();
                })));
                send.send(pace.write(object).map(|lease| *lease)).unwrap();
            });
            failed.recv_timeout(deadline).unwrap();
            drop(blocker);
            resume.send(()).unwrap();
            let result = acquired.recv_timeout(deadline);
            if result.is_err() {
                // Rescue the baseline waiter so the scoped thread can join on failure.
                while acquired.try_recv() == Err(mpsc::TryRecvError::Empty) {
                    pace.coord().wait.publish_lanes(u16::MAX, None);
                    thread::yield_now();
                }
            }
            assert_eq!(result, Ok(Ok(42)));
        });
    }

    #[test]
    fn try_read_accepts_grant_published_by_worker() {
        use std::{sync::mpsc, time::Duration};

        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let object = pace.insert(42u64).unwrap();
        let older = pace.submit_read(object).unwrap();
        let (ready, registered) = mpsc::channel();
        let (resume, paused) = mpsc::channel();
        thread::scope(|scope| {
            let pace = &pace;
            let caller = scope.spawn(move || {
                BEFORE_TRY_GRANT.set(Some(Box::new(move || {
                    ready.send(()).unwrap();
                    paused.recv_timeout(Duration::from_secs(5)).unwrap();
                })));
                pace.try_read(object).map(|lease| *lease)
            });
            registered.recv_timeout(Duration::from_secs(5)).unwrap();
            assert!(!pace.cooperative_scan_step(16));
            resume.send(()).unwrap();
            assert_eq!(caller.join().unwrap(), Ok(42));
        });
        pace.cancel_request(older).unwrap();
        pace.retire_request(older).unwrap();
    }

    #[test]
    fn paused_blocking_grant_leaves_disjoint_poll_available() {
        use std::{sync::mpsc, time::Duration};

        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let a = pace.insert(1u64).unwrap();
        let b = pace.insert(2u64).unwrap();
        let blocker = pace.read(a).unwrap();
        let other = pace.submit_write(b).unwrap();
        let (ready, registered) = mpsc::channel();
        let (resume, paused) = mpsc::channel();
        let (send, result) = mpsc::channel();
        thread::scope(|scope| {
            let pace = &pace;
            scope.spawn(move || {
                BEFORE_BLOCKING_GRANT.set(Some(Box::new(move || {
                    ready.send(()).unwrap();
                    paused.recv().unwrap();
                })));
                assert_eq!(*pace.write(a).unwrap(), 1);
            });
            registered.recv_timeout(Duration::from_secs(5)).unwrap();
            scope.spawn(move || send.send(pace.poll_request(other)).unwrap());
            let observed = result.recv_timeout(Duration::from_secs(2));
            resume.send(()).unwrap();
            drop(blocker);
            assert_eq!(observed, Ok(Ok(RequestStatus::Granted)));
        });
        drop(pace.try_accept_write(other, b).unwrap());
        pace.retire_request(other).unwrap();
    }

    #[test]
    fn paused_batch_grant_leaves_disjoint_poll_available() {
        use std::{sync::mpsc, time::Duration};

        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let a = pace.insert(1u64).unwrap();
        let b = pace.insert(2u64).unwrap();
        let c = pace.insert(3u64).unwrap();
        let other = pace.submit_write(c).unwrap();
        let (ready, registered) = mpsc::channel();
        let (resume, paused) = mpsc::channel();
        let (send, result) = mpsc::channel();
        let deadline = Duration::from_secs(5);
        thread::scope(|scope| {
            let pace = &pace;
            let batch = scope.spawn(move || {
                BEFORE_BLOCKING_GRANT.set(Some(Box::new(move || {
                    ready.send(()).unwrap();
                    paused.recv_timeout(deadline).unwrap();
                })));
                let (x, y) = pace.borrow_many((WriteAccess(a), WriteAccess(b))).unwrap();
                (*x, *y)
            });
            registered.recv_timeout(deadline).unwrap();
            scope.spawn(move || send.send(pace.poll_request(other)).unwrap());
            let observed = result.recv_timeout(Duration::from_secs(2));
            resume.send(()).unwrap();
            assert_eq!(batch.join().unwrap(), (1, 2));
            assert_eq!(observed, Ok(Ok(RequestStatus::Granted)));
        });
        drop(pace.try_accept_write(other, c).unwrap());
        pace.retire_request(other).unwrap();
    }

    #[test]
    fn worker_scan_preserves_late_transitive_dependency_order() {
        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let a = pace.insert(1u64).unwrap();
        let b = pace.insert(2u64).unwrap();
        let c = pace.insert(3u64).unwrap();
        let blocker = pace.write(a).unwrap();
        let first = pace.submit_read(a).unwrap();
        let middle = pace.submit_read(b).unwrap();
        let last = pace.submit_read_after(c, middle, true).unwrap();
        let scan = || {
            assert!(!pace.cooperative_scan_step(16));
        };

        scan();
        assert_eq!(
            pace.coord().engine.read().unwrap().status(middle),
            Ok(RequestStatus::Granted)
        );
        pace.add_request_dependency(first, middle, true).unwrap();
        scan();
        for id in [first, middle, last] {
            assert_eq!(
                pace.coord().engine.read().unwrap().status(id),
                Ok(RequestStatus::Pending)
            );
        }
        drop(blocker);
        assert_eq!(*pace.try_accept_read(first, a).unwrap(), 1);
        scan();
        assert_eq!(
            pace.coord().engine.read().unwrap().status(last),
            Ok(RequestStatus::Pending)
        );
        assert_eq!(*pace.try_accept_read(middle, b).unwrap(), 2);
        scan();
        assert_eq!(
            pace.coord().engine.read().unwrap().status(last),
            Ok(RequestStatus::Granted)
        );
        assert_eq!(*pace.try_accept_read(last, c).unwrap(), 3);
        for id in [first, middle, last] {
            pace.retire_request(id).unwrap();
        }
    }

    #[test]
    fn scanner_reevaluates_after_upstream_dependency_changes_between_tenures() {
        use std::{sync::mpsc, time::Duration};

        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let a = pace.insert(1u64).unwrap();
        let b = pace.insert(2u64).unwrap();
        let c = pace.insert(3u64).unwrap();
        let held = pace.write(a).unwrap();
        let upstream = pace.submit_read(a).unwrap();
        let middle = pace.submit_read(b).unwrap();
        let candidate = pace.submit_read_after(c, middle, true).unwrap();
        let (started, paused) = mpsc::channel();
        let (resume, gate) = mpsc::channel();
        let timeout = Duration::from_secs(5);
        thread::scope(|scope| {
            let pace = &pace;
            scope.spawn(move || {
                while pace.cooperative_scan_step(1) {}
                started.send(()).unwrap();
                gate.recv_timeout(timeout).unwrap();
                while pace.cooperative_scan_step(1) {}
            });
            paused.recv_timeout(timeout).unwrap();
            let result = pace.add_request_dependency(upstream, middle, true);
            resume.send(()).unwrap();
            result.unwrap();
        });
        let status = |id| pace.coord().engine.read().unwrap().status(id);
        assert_eq!(status(middle), Ok(RequestStatus::Pending));
        assert_eq!(status(candidate), Ok(RequestStatus::Pending));
        drop(held);
        drop(pace.try_accept_read(upstream, a).unwrap());
        assert_eq!(status(middle), Ok(RequestStatus::Granted));
        assert_eq!(status(candidate), Ok(RequestStatus::Pending));
        drop(pace.try_accept_read(middle, b).unwrap());
        assert_eq!(status(candidate), Ok(RequestStatus::Granted));
    }

    #[test]
    fn worker_rechecks_dependency_added_between_scan_chunks() {
        use std::{sync::mpsc, time::Duration};

        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let candidate = pace.insert(1u64).unwrap();
        let ancestor = pace.insert(2u64).unwrap();
        let middle = pace.insert(3u64).unwrap();
        let held = pace.write(ancestor).unwrap();
        let ancestor = pace.submit_read(ancestor).unwrap();
        let middle = pace.submit_read_after(middle, ancestor, true).unwrap();
        let request = pace.submit_read(candidate).unwrap();
        let deadline = Duration::from_secs(5);
        let (paused, scan_paused) = mpsc::channel();
        let (resume, scan_resume) = mpsc::channel();
        thread::scope(|scope| {
            let pace = &pace;
            scope.spawn(move || {
                // Stop after FIFO discovery of the candidate, before authorization.
                assert!(pace.cooperative_scan_step(4));
                assert_eq!(
                    pace.coord().engine.read().unwrap().status(request),
                    Ok(RequestStatus::Pending)
                );
                paused.send(()).unwrap();
                scan_resume.recv_timeout(deadline).unwrap();
                while pace.cooperative_scan_step(8) {}
            });
            scan_paused.recv_timeout(deadline).unwrap();
            pace.add_request_dependency(middle, request, true).unwrap();
            resume.send(()).unwrap();
        });
        assert_eq!(
            pace.coord().engine.read().unwrap().status(request),
            Ok(RequestStatus::Pending)
        );
        drop(held);
        pace.cancel_request(ancestor).unwrap();
        for id in [ancestor, middle, request] {
            pace.retire_request(id).unwrap();
        }
    }

    #[test]
    fn scanner_rechecks_physical_permission_before_publication() {
        use crate::coordination::BEFORE_PUBLISH_PAUSE;
        use std::{sync::mpsc, time::Duration};

        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let object = pace.insert(42u64).unwrap();
        let candidate = {
            let mut coord = pace.coord().lock().unwrap();
            let id = coord
                .register(
                    pace.root(),
                    &[Effect {
                        target: EffectTarget::Object(object.slot),
                        access: EffectAccess::Read,
                    }],
                    &[],
                )
                .unwrap();
            coord.defer_object_grant(id);
            coord.mark_request_handover(id);
            id
        };
        let (paused, scan_paused) = mpsc::channel();
        let (resume, scan_resume) = mpsc::channel();
        let deadline = Duration::from_secs(5);
        thread::scope(|scope| {
            let pace = &pace;
            let scanner = scope.spawn(move || {
                BEFORE_PUBLISH_PAUSE.set(Some(Box::new(move || {
                    paused.send(()).unwrap();
                    let _ = scan_resume.recv_timeout(deadline);
                })));
                pace.cooperative_scan_step(64);
            });
            scan_paused.recv_timeout(deadline).unwrap();
            let held = pace.write(object).unwrap();
            resume.send(()).unwrap();
            scanner.join().unwrap();
            assert_eq!(
                pace.coord().engine.read().unwrap().status(candidate),
                Ok(RequestStatus::Pending)
            );
            drop(held);
            assert_eq!(pace.poll_request(candidate), Ok(RequestStatus::Granted));
            let lease = pace.try_accept_read(candidate, object).unwrap();
            assert_eq!(*lease, 42);
            drop(lease);
            pace.retire_request(candidate).unwrap();
        });
    }

    #[test]
    fn bounded_scan_accept_cancel_close_schedules() {
        for scan in 0..4 {
            for accept in (0..4).filter(|&i| i != scan) {
                for cancel in (0..4).filter(|&i| i != scan && i != accept) {
                    let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
                    let object = pace.insert(42u64).unwrap();
                    let request = pace.submit_write(object).unwrap();
                    let mut lease = None;
                    let mut closed = false;
                    for step in 0..4 {
                        if step == scan {
                            pace.cooperative_scan_step(8);
                        } else if step == accept {
                            lease = pace.try_accept_write(request, object).ok();
                            assert_eq!(lease.is_some(), accept < cancel && !closed);
                        } else if step == cancel {
                            let result = pace.cancel_request(request);
                            if lease.is_some() {
                                assert_eq!(result, Err(Error::Conflict));
                            } else if !closed {
                                assert_eq!(result, Ok(()));
                            }
                        } else {
                            let result = pace.close_poll();
                            assert_eq!(
                                result,
                                if lease.is_some() {
                                    Err(Error::IncompleteClose)
                                } else {
                                    Ok(())
                                }
                            );
                            closed = true;
                        }
                    }
                    if let Some(lease) = lease {
                        assert_eq!(*lease, 42);
                        drop(lease);
                    }
                    assert_eq!(pace.close_poll(), Ok(()));
                    assert_eq!((pace.charged(), pace.outstanding()), (0, 0));
                }
            }
        }
    }

    #[test]
    fn partial_batch_rejects_self_wait_and_restores_fast_path() {
        use std::{sync::mpsc, time::Duration};

        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let a = pace.insert(1u64).unwrap();
        let b = pace.insert(2u64).unwrap();
        let (send, receive) = mpsc::channel();
        thread::scope(|scope| {
            scope.spawn(|| {
                let (first, last) = pace.borrow_many((WriteAccess(a), WriteAccess(b))).unwrap();
                drop(first);
                let nested = pace.write(a).err();
                drop(last);
                let before = pace.root().backend_calls();
                drop(pace.write(a));
                send.send((nested, pace.root().backend_calls() - before))
                    .unwrap();
            });
            let observed = receive.recv_timeout(Duration::from_secs(2));
            if observed.is_err() {
                let _ = pace.close_poll();
            }
            assert_eq!(observed, Ok((Some(Error::Conflict), 0)));
        });
    }

    #[test]
    fn close_poll_returns_with_partially_released_batch() {
        use std::sync::mpsc;
        use std::time::Duration;

        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let a = pace.insert(1u64).unwrap();
        let b = pace.insert(2u64).unwrap();
        let (a, b) = pace.borrow_many((WriteAccess(a), WriteAccess(b))).unwrap();
        drop(a);
        let (send, receive) = mpsc::channel();
        thread::scope(|scope| {
            scope.spawn(|| send.send(pace.close_poll()).unwrap());
            let result = receive.recv_timeout(Duration::from_secs(2));
            drop(b);
            assert_eq!(result, Ok(Err(Error::IncompleteClose)));
        });
        assert_eq!(pace.close_poll(), Ok(()));
    }

    #[test]
    fn poll_request_combines_compatible_readers_in_one_tenure() {
        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let object = pace.insert(42u64).unwrap();
        let requests: [_; 4] = std::array::from_fn(|_| pace.submit_read(object).unwrap());
        assert_eq!(pace.poll_request(requests[0]), Ok(RequestStatus::Granted));
        for &id in &requests {
            assert_eq!(
                pace.coord().engine.read().unwrap().status(id),
                Ok(RequestStatus::Granted)
            );
            pace.cancel_request(id).unwrap();
            pace.retire_request(id).unwrap();
        }
    }

    #[test]
    fn accepting_pending_read_combines_compatible_readers() {
        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let object = pace.insert(42u64).unwrap();
        let leader = pace.submit_read(object).unwrap();
        let follower = pace.submit_read(object).unwrap();
        let lease = pace.try_accept_read(leader, object).unwrap();
        let status = pace.coord().engine.read().unwrap().status(follower);
        drop(lease);
        pace.retire_request(leader).unwrap();
        pace.cancel_request(follower).unwrap();
        pace.retire_request(follower).unwrap();
        assert_eq!(status, Ok(RequestStatus::Granted));
    }

    #[test]
    fn poll_grant_notifies_waiter_while_combined_reader_lease_is_held() {
        use std::{sync::mpsc, time::Duration};

        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let object = pace.insert(42u64).unwrap();
        let leader = pace.submit_read(object).unwrap();
        let follower = pace.submit_read(object).unwrap();
        let other = pace.insert(7u64).unwrap();
        let unrelated = pace.submit_read(other).unwrap();
        assert_ne!(unrelated.wait_lane(), leader.wait_lane());
        assert_ne!(unrelated.wait_lane(), follower.wait_lane());
        let unrelated_ticket = pace.coord().wait.request_ticket(unrelated).unwrap();
        let lane = &pace.coord().wait.requests[follower.wait_lane()];
        let (ready, sleeping) = mpsc::channel();
        let (send, received) = mpsc::channel();
        let (release, hold) = mpsc::channel();
        let deadline = Duration::from_secs(2);
        thread::scope(|scope| {
            let pace = &pace;
            scope.spawn(move || {
                let ticket = lane.ticket().unwrap();
                let state = lane.state.lock().unwrap();
                ready.send(()).unwrap();
                let (state, _) = lane
                    .cv
                    .wait_timeout_while(state, deadline, |state| state.epoch == ticket.epoch)
                    .unwrap();
                let notified = state.epoch != ticket.epoch;
                drop(state);
                if notified {
                    let lease = pace.try_accept_read(follower, object);
                    send.send(lease.as_ref().map(|lease| **lease).map_err(|err| *err))
                        .unwrap();
                    let _ = hold.recv_timeout(deadline);
                }
            });
            sleeping.recv_timeout(deadline).unwrap();
            assert_eq!(pace.poll_request(leader), Ok(RequestStatus::Granted));
            assert_eq!(
                unrelated_ticket.lane.state.lock().unwrap().epoch,
                unrelated_ticket.epoch
            );
            let lease = pace.try_accept_read(leader, object).unwrap();
            assert_eq!(received.recv_timeout(deadline), Ok(Ok(42)));
            release.send(()).unwrap();
            drop(lease);
        });
        for id in [leader, follower] {
            pace.retire_request(id).unwrap();
        }
        pace.cancel_request(unrelated).unwrap();
        pace.retire_request(unrelated).unwrap();
    }

    #[test]
    fn poll_request_combines_readers_without_worker_scan() {
        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        assert!(pace.workers().shutdown(pace.root()));
        let object = pace.insert(42u64).unwrap();
        let requests: [_; 4] = std::array::from_fn(|_| pace.submit_read(object).unwrap());
        for &id in &requests {
            assert_eq!(
                pace.coord().engine.read().unwrap().status(id),
                Ok(RequestStatus::Pending)
            );
        }
        assert_eq!(pace.poll_request(requests[0]), Ok(RequestStatus::Granted));
        for &id in &requests {
            assert_eq!(
                pace.coord().engine.read().unwrap().status(id),
                Ok(RequestStatus::Granted)
            );
        }
        for id in requests {
            pace.cancel_request(id).unwrap();
            pace.retire_request(id).unwrap();
        }
    }

    #[test]
    fn help_starts_fresh_after_exact_budget_boundary() {
        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let object = pace.insert(42u64).unwrap();
        let first = pace.submit_read(object).unwrap();
        assert_eq!(pace.help_pending(4), 1);
        let second = pace.submit_read(object).unwrap();
        assert_eq!(pace.help_pending(5), 1);
        for id in [first, second] {
            pace.cancel_request(id).unwrap();
            pace.retire_request(id).unwrap();
        }
    }

    #[test]
    fn lease_release_grants_ready_backlog_with_dormant_pool() {
        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let object = pace.insert(42u64).unwrap();
        let lease = pace.write(object).unwrap();
        let requests: [_; 9] = std::array::from_fn(|_| pace.submit_read(object).unwrap());
        drop(lease);
        for &id in &requests {
            assert_eq!(
                pace.coord().engine.read().unwrap().status(id),
                Ok(RequestStatus::Granted)
            );
        }
        for id in requests {
            pace.cancel_request(id).unwrap();
            pace.retire_request(id).unwrap();
        }
    }

    #[test]
    fn cooperative_help_grants_with_shared_registry_access() {
        use std::{sync::mpsc, time::Duration};

        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let object = pace.insert(42u64).unwrap();
        let request = pace.submit_write(object).unwrap();
        let (done, result) = mpsc::channel();
        thread::scope(|scope| {
            let registry = pace.coord().engine.read().unwrap();
            let pace = &pace;
            scope.spawn(move || done.send(pace.help_pending(16)).unwrap());
            let observed = result.recv_timeout(Duration::from_secs(2));
            drop(registry);
            assert_eq!(observed, Ok(1));
        });
        assert_eq!(*pace.try_accept_write(request, object).unwrap(), 42);
        pace.retire_request(request).unwrap();
    }

    #[test]
    fn worker_scan_publishes_with_shared_registry_access() {
        use std::sync::mpsc;
        use std::time::Duration;

        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let object = pace.insert(42u64).unwrap();
        let request = pace.submit_write(object).unwrap();
        let (send, result) = mpsc::channel();
        thread::scope(|scope| {
            let registry = pace.coord().engine.read().unwrap();
            scope.spawn(|| {
                send.send(pace.cooperative_scan_step(8)).unwrap();
            });
            let observed = result.recv_timeout(Duration::from_secs(2));
            let status = registry.status(request);
            drop(registry);
            assert_eq!(observed, Ok(false));
            assert_eq!(status, Ok(RequestStatus::Granted));
        });
        drop(pace.try_accept_write(request, object).unwrap());
        pace.retire_request(request).unwrap();
    }

    #[test]
    fn deferred_poll_does_not_need_exclusive_registry_access() {
        use std::sync::mpsc;
        use std::time::Duration;

        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let object = pace.insert(42u64).unwrap();
        let request = pace.submit_write(object).unwrap();
        let (send, result) = mpsc::channel();
        thread::scope(|scope| {
            let registry = pace.coord().engine.read().unwrap();
            scope.spawn(|| send.send(pace.poll_request(request)).unwrap());
            let observed = result.recv_timeout(Duration::from_secs(2));
            drop(registry);
            assert_eq!(observed, Ok(Ok(RequestStatus::Granted)));
        });
        assert_eq!(*pace.try_accept_write(request, object).unwrap(), 42);
        pace.retire_request(request).unwrap();
    }

    #[test]
    fn disjoint_uncontended_writer_progresses_while_coordinator_is_held() {
        use std::sync::mpsc;
        use std::time::Duration;

        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let a = pace.insert(0u64).unwrap();
        let b = pace.insert(0u64).unwrap();
        let (written, result) = mpsc::channel();

        thread::scope(|scope| {
            let mut coord = pace.coord().lock().unwrap();
            let pending = coord
                .register(
                    pace.root(),
                    &[Effect {
                        target: EffectTarget::Object(a.slot),
                        access: EffectAccess::Write,
                    }],
                    &[],
                )
                .unwrap();
            let pace_ref = &pace;
            scope.spawn(move || {
                let outcome = pace_ref.with_write_unpin(b, |value| *value = 42);
                written.send(outcome).unwrap();
            });
            let outcome = result.recv_timeout(Duration::from_secs(2));
            drop(coord);
            pace.cancel_request(pending).unwrap();
            pace.retire_request(pending).unwrap();
            assert_eq!(outcome, Ok(Ok(())));
        });
        assert_eq!(*pace.read(b).unwrap(), 42);
    }

    #[test]
    fn parallel_move_claims_overlap_on_distinct_workers() {
        use std::sync::mpsc;
        use std::time::Duration;

        let pace = Arc::new(
            SharedPace::new(Config::new(256 * 1024).with_workers(2).with_page_size(512)).unwrap(),
        );
        let handles: [_; 8] = std::array::from_fn(|i| pace.insert_movable([i as u8; 128]).unwrap());
        for &handle in &handles[..3] {
            pace.destroy(handle).unwrap();
        }
        let (started, events) = mpsc::channel();
        let (release, gate) = mpsc::channel();
        let gate = Mutex::new(gate);
        *pace.s().move_observer.lock().unwrap() = Some(Arc::new(move || {
            let _ = started.send(thread::current().id());
            let _ = gate.lock().unwrap().recv_timeout(Duration::from_secs(10));
        }));
        thread::scope(|scope| {
            let batch = scope.spawn(|| (thread::current().id(), pace.compact_parallel(2)));
            let first = events.recv_timeout(Duration::from_secs(5));
            let second = events.recv_timeout(Duration::from_secs(5));
            let excluded = pace.try_read(handles[4]).err();
            let competing = pace.compact_parallel(2);
            let closing = pace.close_poll();
            for _ in 0..8 {
                let _ = release.send(());
            }
            let (caller, report) = batch.join().unwrap();
            assert!(report.unwrap().moved_objects >= 2);
            let first = first.unwrap();
            let second = second.expect("second worker must claim before first is released");
            assert_ne!(first, second);
            assert_ne!(first, caller);
            assert_ne!(second, caller);
            assert_eq!(excluded, Some(Error::Conflict));
            assert!(matches!(competing, Err(Error::Conflict)));
            assert_eq!(closing, Err(Error::IncompleteClose));
        });
    }

    #[test]
    fn parallel_move_prepare_failures_preserve_locations_and_charges() {
        fn fixture() -> (Arc<SharedPace>, [Handle<[u8; 128]>; 8]) {
            let pace = Arc::new(
                SharedPace::new(Config::new(256 * 1024).with_workers(2).with_page_size(512))
                    .unwrap(),
            );
            let handles = std::array::from_fn(|i| pace.insert_movable([i as u8; 128]).unwrap());
            for &handle in &handles[..3] {
                pace.destroy(handle).unwrap();
            }
            (pace, handles)
        }
        let (baseline, _) = fixture();
        let before = baseline.root().backend_calls();
        assert!(baseline.compact_parallel(2).unwrap().moved_objects >= 2);
        let allocation_count = baseline.root().backend_calls() - before;
        assert!(allocation_count > 1);
        assert!(baseline.workers().shutdown(baseline.root()));
        for step in 1..=allocation_count {
            let (pace, handles) = fixture();
            let before = (pace.charged(), pace.outstanding());
            let locations = handles.map(|h| pace.read(h).ok().map(|p| std::ptr::from_ref(&*p)));
            pace.root().fail_after(step);
            assert!(
                matches!(pace.compact_parallel(2), Err(Error::BackendFailure)),
                "step {step}"
            );
            assert_eq!((pace.charged(), pace.outstanding()), before, "step {step}");
            for (i, &handle) in handles.iter().enumerate().skip(3) {
                let value = pace.read(handle).unwrap();
                assert_eq!(Some(std::ptr::from_ref(&*value)), locations[i]);
                assert_eq!(*value, [i as u8; 128]);
            }
            // rollback released every provisional plan (write words
            // included), so an immediate retry succeeds and moves the
            // same survivors with values intact.
            assert!(
                pace.compact_parallel(2).unwrap().moved_objects >= 2,
                "step {step} retry"
            );
            for (i, &handle) in handles.iter().enumerate().skip(3) {
                assert_eq!(*pace.read(handle).unwrap(), [i as u8; 128]);
            }
            assert!(pace.workers().shutdown(pace.root()));
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "quarantine intentionally retains allocation")]
    fn parallel_move_panic_on_one_plan_quarantines_only_that_object() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        // preparation-level uncertain movement: the move observer
        // panics on the second planned move. Exactly that payload must
        // be quarantined (never dropped, both extents retained), the
        // other planned moves must publish normally, and a retry must
        // skip the uncertain object while moving nothing already moved.
        struct Tracked {
            bytes: [u8; 112],
            drops: Arc<AtomicUsize>,
        }
        impl Drop for Tracked {
            fn drop(&mut self) {
                self.drops.fetch_add(1, Ordering::SeqCst);
            }
        }

        let pace = Arc::new(
            SharedPace::new(Config::new(256 * 1024).with_workers(2).with_page_size(512)).unwrap(),
        );
        let counters: [_; 8] = std::array::from_fn(|_| Arc::new(AtomicUsize::new(0)));
        let handles: [_; 8] = std::array::from_fn(|i| {
            pace.insert_movable(Tracked {
                bytes: [i as u8; 112],
                drops: Arc::clone(&counters[i]),
            })
            .unwrap()
        });
        for &handle in &handles[..3] {
            pace.destroy(handle).unwrap();
        }
        let invocations = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&invocations);
        *pace.s().move_observer.lock().unwrap() = Some(Arc::new(move || {
            if seen.fetch_add(1, Ordering::SeqCst) == 1 {
                panic!("injected move panic");
            }
        }));

        assert_eq!(pace.compact_parallel(2), Err(Error::Quarantined));
        assert!(
            invocations.load(Ordering::SeqCst) >= 2,
            "fixture must stage at least two planned moves"
        );
        let diag = pace.diagnostics();
        assert_eq!(diag.uncertain_objects, 1);
        assert_eq!(diag.quarantined_objects, 1);

        let mut uncertain = None;
        for (i, &handle) in handles.iter().enumerate().skip(3) {
            match pace.read(handle) {
                Ok(value) => assert_eq!(value.bytes, [i as u8; 112], "survivor {i}"),
                Err(Error::Quarantined) => {
                    assert!(uncertain.is_none(), "more than one uncertain object");
                    uncertain = Some(i);
                    assert_eq!(counters[i].load(Ordering::SeqCst), 0);
                }
                Err(e) => panic!("unexpected survivor {i} error: {e:?}"),
            }
        }
        let uncertain = uncertain.expect("exactly one uncertain object");

        // Retry: planner skips the quarantined object; healthy
        // survivors keep their values wherever they now live.
        assert!(pace.compact_parallel(2).is_ok());
        for (i, &handle) in handles.iter().enumerate().skip(3) {
            if i != uncertain {
                assert_eq!(pace.read(handle).unwrap().bytes, [i as u8; 112]);
                pace.destroy(handle).unwrap();
                assert_eq!(counters[i].load(Ordering::SeqCst), 1);
            }
        }
        assert_eq!(counters[uncertain].load(Ordering::SeqCst), 0);
        assert!(pace.workers().shutdown(pace.root()));
        assert_eq!(pace.close_poll(), Err(Error::IncompleteClose));
        assert_eq!(counters[uncertain].load(Ordering::SeqCst), 0);
    }

    #[test]
    #[cfg_attr(miri, ignore = "quarantine intentionally retains allocation")]
    fn close_quarantines_object_with_panicking_panic_payload() {
        struct Payload;
        impl Drop for Payload {
            fn drop(&mut self) {
                std::panic::panic_any(());
            }
        }
        struct Object(Arc<std::sync::atomic::AtomicUsize>);
        impl Drop for Object {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
                std::panic::panic_any(Payload);
            }
        }
        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        pace.insert(Object(Arc::clone(&calls))).unwrap();
        assert_eq!(pace.close_poll(), Err(Error::IncompleteClose));
        assert_eq!(pace.diagnostics().quarantined_objects, 1);
        assert_eq!(pace.close_poll(), Err(Error::IncompleteClose));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn close_destructor_cannot_claim_another_object() {
        use std::sync::atomic::AtomicUsize;

        struct Reenter {
            pace: std::sync::Weak<SharedPace>,
            active: Arc<AtomicUsize>,
            overlap: Arc<AtomicUsize>,
        }
        impl Drop for Reenter {
            fn drop(&mut self) {
                if self.active.fetch_add(1, Ordering::SeqCst) != 0 {
                    self.overlap.fetch_add(1, Ordering::SeqCst);
                }
                let _ = self.pace.upgrade().unwrap().close_poll();
                self.active.fetch_sub(1, Ordering::SeqCst);
            }
        }
        let pace = Arc::new(SharedPace::new(Config::new(256 * 1024)).unwrap());
        let active = Arc::new(AtomicUsize::new(0));
        let overlap = Arc::new(AtomicUsize::new(0));
        for _ in 0..2 {
            pace.insert(Reenter {
                pace: Arc::downgrade(&pace),
                active: Arc::clone(&active),
                overlap: Arc::clone(&overlap),
            })
            .unwrap();
        }
        assert_eq!(pace.close_poll(), Ok(()));
        assert_eq!(overlap.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn cascading_cancellation_clears_writer_barrier() {
        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let a = pace.insert(1u64).unwrap();
        let b = pace.insert(2u64).unwrap();
        let pred = pace.submit_write(a).unwrap();
        let child = pace.submit_write(b).unwrap();
        pace.add_request_dependency(pred, child, true).unwrap();
        pace.cancel_request(pred).unwrap();
        let dir = pace.directory().read().unwrap();
        let word = dir
            .objects
            .get(b.slot)
            .unwrap()
            .get()
            .fast_word
            .load(Ordering::SeqCst);
        assert_eq!(word & crate::object::PENDING_WRITERS_MASK, 0);
    }

    #[test]
    fn failed_predecessor_clears_cascaded_writer_barrier() {
        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let a = pace.insert(i64::MAX).unwrap();
        let b = pace.insert(2u64).unwrap();
        let pred = pace.submit_write(a).unwrap();
        let child = pace.submit_write(b).unwrap();
        pace.add_request_dependency(pred, child, true).unwrap();
        assert!(pace.execute_queued_delta_i64(pred, a, 1).is_err());
        let dir = pace.directory().read().unwrap();
        let word = dir
            .objects
            .get(b.slot)
            .unwrap()
            .get()
            .fast_word
            .load(Ordering::SeqCst);
        assert_eq!(word & crate::object::PENDING_WRITERS_MASK, 0);
    }

    #[test]
    fn late_dependency_failure_grants_disjoint_successor_with_dormant_pool() {
        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let source = pace.insert(0u64).unwrap();
        let destination = pace.insert(7u64).unwrap();
        let failed = pace.submit_read(source).unwrap();
        pace.cancel_request(failed).unwrap();
        let held = pace.write(source).unwrap();
        let blocked = pace.submit_read(source).unwrap();
        let ready = pace.submit_read_after(destination, blocked, false).unwrap();
        let other = pace.insert(8u64).unwrap();
        let held_other = pace.write(other).unwrap();
        let unrelated = pace.submit_read(other).unwrap();
        for id in [failed, blocked, ready] {
            assert_ne!(id.wait_lane(), unrelated.wait_lane());
        }
        let unrelated_ticket = pace.coord().wait.request_ticket(unrelated).unwrap();
        let blocked_ticket = pace.coord().wait.request_ticket(blocked).unwrap();

        assert_eq!(
            pace.add_request_dependency(failed, blocked, true),
            Err(Error::DependencyFailed)
        );
        assert_eq!(
            pace.coord().engine.read().unwrap().status(ready),
            Ok(RequestStatus::Granted)
        );
        assert_ne!(
            blocked_ticket.lane.state.lock().unwrap().epoch,
            blocked_ticket.epoch
        );
        assert_eq!(
            unrelated_ticket.lane.state.lock().unwrap().epoch,
            unrelated_ticket.epoch
        );

        drop(held);
        drop(held_other);
        pace.cancel_request(ready).unwrap();
        for id in [failed, blocked, ready] {
            pace.retire_request(id).unwrap();
        }
    }

    #[test]
    fn adding_failed_predecessor_clears_writer_barrier() {
        let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
        let a = pace.insert(i64::MAX).unwrap();
        let b = pace.insert(2u64).unwrap();
        let pred = pace.submit_write(a).unwrap();
        assert!(pace.execute_queued_delta_i64(pred, a, 1).is_err());
        let child = pace.submit_write(b).unwrap();
        assert_eq!(
            pace.add_request_dependency(pred, child, true),
            Err(Error::DependencyFailed)
        );
        let dir = pace.directory().read().unwrap();
        let word = dir
            .objects
            .get(b.slot)
            .unwrap()
            .get()
            .fast_word
            .load(Ordering::SeqCst);
        assert_eq!(word & crate::object::PENDING_WRITERS_MASK, 0);
    }

    #[test]
    fn stream_finish_records_failure_outcome_to_required_successor() {
        // unit pin: stream request ids never escape the public API,
        // so the Err-vs-Ok recording in `finish_stream_request` is
        // observed here through a required-success successor: Err must
        // cascade-cancel it, Ok must leave it grantable.
        fn accepted_stream_request(
            pace: &SharedPace,
            stream: crate::stream::StreamId,
        ) -> RequestId {
            let dir = pace.directory().read().unwrap();
            let mut coord = pace.coord().lock().unwrap();
            let eff = [Effect {
                target: EffectTarget::Stream(stream.slot),
                access: EffectAccess::Structural,
            }];
            let id = coord.register(pace.root(), &eff, &[]).unwrap();
            drop(coord);
            let coord = pace.coord().engine.read().unwrap();
            assert_eq!(pace.grant_registered(&coord, &dir, id, true), Ok(true));
            coord.accept(id).unwrap();
            id
        }

        // Err outcome: successor cascade-canceled, predecessor retired.
        {
            let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
            let obj = pace.insert(1u64).unwrap();
            let stream = pace.create_stream().unwrap();
            let pred = accepted_stream_request(&pace, stream);
            let succ = pace.submit_read_after(obj, pred, true).unwrap();
            let dir = pace.directory().read().unwrap();
            pace.finish_stream_request(&dir, pred, Err(Error::Quarantined));
            drop(dir);
            assert_eq!(
                pace.peek_request_status(succ).unwrap(),
                RequestStatus::Canceled
            );
            assert_eq!(
                pace.peek_request_status(pred).unwrap_err(),
                Error::StaleGeneration
            );
            pace.retire_request(succ).unwrap();
            pace.destroy(obj).unwrap();
            pace.stream_close(stream).unwrap();
            pace.try_close().unwrap();
        }

        // Ok outcome: successor is not canceled and becomes grantable.
        {
            let pace = SharedPace::new(Config::new(256 * 1024)).unwrap();
            let obj = pace.insert(1u64).unwrap();
            let stream = pace.create_stream().unwrap();
            let pred = accepted_stream_request(&pace, stream);
            let succ = pace.submit_read_after(obj, pred, true).unwrap();
            let dir = pace.directory().read().unwrap();
            pace.finish_stream_request(&dir, pred, Ok(()));
            drop(dir);
            assert_ne!(
                pace.peek_request_status(succ).unwrap(),
                RequestStatus::Canceled
            );
            assert_eq!(pace.poll_request(succ).unwrap(), RequestStatus::Granted);
            pace.cancel_request(succ).unwrap();
            pace.retire_request(succ).unwrap();
            pace.destroy(obj).unwrap();
            pace.stream_close(stream).unwrap();
            pace.try_close().unwrap();
        }
    }

    #[test]
    fn same_object_writer_fanout_cancellation_clears_barrier() {
        // +integration: the coordination-level fanout cancels
        // writers on distinct targets. Here every cascaded writer queues
        // on the SAME object, so each detach reconciles the same fast
        // word; the pending-writer barrier and slow-queue bit must reach
        // exactly zero for every fanout size, and a fast read must succeed
        // immediately afterwards.
        let word_of = |pace: &SharedPace, slot: crate::slab::SlotKey| {
            let dir = pace.directory().read().unwrap();
            dir.objects
                .get(slot)
                .unwrap()
                .get()
                .fast_word
                .load(Ordering::SeqCst)
        };
        let barrier = crate::object::PENDING_WRITERS_MASK | crate::object::SLOW_QUEUE_BIT;

        for count in [127usize, 128, 129, 256] {
            let pace = SharedPace::new(Config::new(8 * 1024 * 1024)).unwrap();
            let a = pace.insert(1u64).unwrap();
            let b = pace.insert(2u64).unwrap();
            let baseline = pace.charged();
            let pred = pace.submit_write(a).unwrap();
            let mut writers = Vec::with_capacity(count);
            for _ in 0..count {
                let writer = pace.submit_write(b).unwrap();
                pace.add_request_dependency(pred, writer, true).unwrap();
                writers.push(writer);
            }
            assert_eq!(
                word_of(&pace, b.slot) & crate::object::PENDING_WRITERS_MASK,
                count as u64 * crate::object::PENDING_WRITER_ONE,
                "fanout setup lost pending writers at count {count}"
            );
            pace.cancel_request(pred).unwrap();
            for writer in &writers {
                assert_eq!(
                    pace.peek_request_status(*writer).unwrap(),
                    RequestStatus::Canceled,
                    "fanout writer not canceled at count {count}"
                );
            }
            assert_eq!(
                word_of(&pace, b.slot) & barrier,
                0,
                "writer barrier survived fanout cancellation at count {count}"
            );
            assert_eq!(word_of(&pace, a.slot) & barrier, 0);
            // Functional proof: the fast path is no longer barred.
            assert!(
                pace.try_read(b).is_ok(),
                "fast read barred at count {count}"
            );
            for writer in writers {
                pace.retire_request(writer).unwrap();
            }
            pace.retire_request(pred).unwrap();
            assert_eq!(pace.charged(), baseline, "charged leak at count {count}");
        }

        // Chain variant: each writer depends on the previous writer, all
        // on the same object; canceling the head must unwind every link
        // and reconcile the shared fast word to zero.
        let pace = SharedPace::new(Config::new(8 * 1024 * 1024)).unwrap();
        let a = pace.insert(1u64).unwrap();
        let b = pace.insert(2u64).unwrap();
        let baseline = pace.charged();
        let pred = pace.submit_write(a).unwrap();
        let mut writers = Vec::new();
        let mut prev = pred;
        for _ in 0..200 {
            let writer = pace.submit_write(b).unwrap();
            pace.add_request_dependency(prev, writer, true).unwrap();
            writers.push(writer);
            prev = writer;
        }
        pace.cancel_request(pred).unwrap();
        for writer in &writers {
            assert_eq!(
                pace.peek_request_status(*writer).unwrap(),
                RequestStatus::Canceled
            );
        }
        assert_eq!(word_of(&pace, b.slot) & barrier, 0);
        assert!(pace.try_read(b).is_ok());
        for writer in writers {
            pace.retire_request(writer).unwrap();
        }
        pace.retire_request(pred).unwrap();
        assert_eq!(pace.charged(), baseline);

        // Failure variant: the predecessor fails (checked overflow)
        // instead of being explicitly canceled; the same-object fanout
        // must still be cascade-canceled and reconciled.
        let pace = SharedPace::new(Config::new(8 * 1024 * 1024)).unwrap();
        let a = pace.insert(i64::MAX).unwrap();
        let b = pace.insert(2u64).unwrap();
        let baseline = pace.charged();
        let pred = pace.submit_write(a).unwrap();
        let mut writers = Vec::new();
        for _ in 0..129 {
            let writer = pace.submit_write(b).unwrap();
            pace.add_request_dependency(pred, writer, true).unwrap();
            writers.push(writer);
        }
        assert!(pace.execute_queued_delta_i64(pred, a, 1).is_err());
        for writer in &writers {
            assert_eq!(
                pace.peek_request_status(*writer).unwrap(),
                RequestStatus::Canceled
            );
        }
        assert_eq!(word_of(&pace, b.slot) & barrier, 0);
        assert!(pace.try_read(b).is_ok());
        for writer in writers {
            pace.retire_request(writer).unwrap();
        }
        pace.retire_request(pred).unwrap();
        assert_eq!(pace.charged(), baseline);
    }

    #[cfg(not(miri))]
    #[test]
    fn b14_panic_in_overwrite_execute_rolls_back_and_releases_directory() {
        // B14: a panic inside Overwrite::execute (after the delta was
        // written through the lease) must not record success, must
        // restore the pre-tx value, must leave the stream untouched,
        // and must release the directory so a queued writer proceeds.
        use std::sync::atomic::Ordering;
        use std::sync::mpsc;
        let pace = std::sync::Arc::new(SharedPace::new(Config::new(256 * 1024)).unwrap());
        let counter = pace.insert(10i64).unwrap();
        let other = pace.insert(1i64).unwrap();
        let sid = pace.create_stream().unwrap();
        pace.stream_append(sid, b"abcd").unwrap();
        crate::stream::OVERWRITE_COMPETITOR_READY.store(false, Ordering::SeqCst);

        let (b_tx, b_rx) = mpsc::channel();
        let pace_b = pace.clone();
        let competitor = std::thread::spawn(move || {
            crate::stream::OVERWRITE_COMPETITOR_READY.store(true, Ordering::SeqCst);
            let r = pace_b.destroy(other);
            b_tx.send(r.is_ok()).unwrap();
        });

        let (a_tx, a_rx) = mpsc::channel();
        let pace_a = pace.clone();
        let tx_thread = std::thread::spawn(move || {
            crate::stream::OVERWRITE_TEST_PANIC.with(|c| c.set(true));
            let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                pace_a.tx_delta_and_stream_overwrite(counter, 5, sid, 0, b"ZZ")
            }));
            a_tx.send(r.is_err()).unwrap();
        });

        let panicked = a_rx
            .recv_timeout(std::time::Duration::from_secs(15))
            .expect("tx thread must finish (no directory deadlock on panic)");
        assert!(panicked, "injected panic must propagate");
        tx_thread.join().unwrap();
        assert_eq!(pace.with_read(counter, |v| *v).unwrap(), 10);
        let mut buf = [0u8; 4];
        pace.stream_read(sid, 0, &mut buf).unwrap();
        assert_eq!(&buf, b"abcd");
        let competitor_ok = b_rx
            .recv_timeout(std::time::Duration::from_secs(15))
            .expect("queued directory writer must proceed after panic");
        assert!(competitor_ok);
        competitor.join().unwrap();

        pace.destroy(counter).unwrap();
        pace.stream_close(sid).unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            match pace.close_poll() {
                Ok(()) => break,
                Err(Error::IncompleteClose) if std::time::Instant::now() < deadline => {
                    std::thread::yield_now();
                }
                other => panic!("close_poll failed: {other:?}"),
            }
        }
    }
}
