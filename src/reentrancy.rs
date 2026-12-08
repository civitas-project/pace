//! Bounded zero-allocation per-thread reentrancy tracker.
//!
//! Prevents self-blocking deadlocks when a thread already holding a PACE lease
//! calls back into the same root/slot (e.g., via `with_write` or destructors).

use std::cell::RefCell;

use crate::coordination::RequestId;
use crate::identity::InstanceId;
use crate::slab::SlotKey;

const MAX_THREAD_LEASES: usize = 32;

/// Owning coordination request of a tracked lease, when it came from
/// one. `Single` and `Batch` are mutually exclusive by construction
/// (G05): a lease is accepted from exactly one request or one batch.
#[derive(Clone, Copy, PartialEq, Eq)]
enum LeaseOwner {
    Fast,
    Single(RequestId),
    Batch(RequestId),
}

#[derive(Clone, Copy)]
struct ActiveEntry {
    instance: u64,
    slot: SlotKey,
    is_write: bool,
    owner_kind: LeaseOwner,
}

/// One tracked lease held by the calling thread, as seen by the
/// shared-root wait proof. `owner` is the exact coordination request
/// whose completion depends on this holder dropping (the lease's own
/// accepted request, or its batch request), when the lease came from a
/// registered request. Fast-path leases have no owner request.
#[derive(Clone, Copy)]
pub(crate) struct HeldLease {
    pub(crate) slot: SlotKey,
    pub(crate) is_write: bool,
    pub(crate) owner: Option<RequestId>,
}

struct Tracker {
    entries: [Option<ActiveEntry>; MAX_THREAD_LEASES],
    overflow: usize,
}

impl Tracker {
    const fn new() -> Self {
        Self {
            entries: [None; MAX_THREAD_LEASES],
            overflow: 0,
        }
    }

    fn push(
        &mut self,
        instance: u64,
        slot: SlotKey,
        is_write: bool,
        owner_kind: LeaseOwner,
    ) -> Option<usize> {
        for (i, slot_opt) in self.entries.iter_mut().enumerate() {
            if slot_opt.is_none() {
                *slot_opt = Some(ActiveEntry {
                    instance,
                    slot,
                    is_write,
                    owner_kind,
                });
                return Some(i);
            }
        }
        self.overflow = self
            .overflow
            .checked_add(1)
            .expect("lease tracker overflow");
        None
    }

    fn remove(&mut self, idx: usize) {
        if idx < MAX_THREAD_LEASES {
            self.entries[idx] = None;
        }
    }

    fn conflicts(&self, instance: u64, slot: SlotKey, want_write: bool) -> bool {
        self.overflow != 0
            || self
                .entries
                .iter()
                .flatten()
                .any(|e| e.instance == instance && e.slot == slot && (e.is_write || want_write))
    }

    fn holds(&self, instance: u64, slot: SlotKey) -> bool {
        self.overflow != 0
            || self
                .entries
                .iter()
                .flatten()
                .any(|e| e.instance == instance && e.slot == slot)
    }
}

crate::sync_adapter::thread_local! {
    static THREAD_LEASES: RefCell<Tracker> = const { RefCell::new(Tracker::new()) };
}

pub(crate) fn has_self_conflict(instance: InstanceId, slot: SlotKey, want_write: bool) -> bool {
    THREAD_LEASES.with(|t| t.borrow().conflicts(instance.raw(), slot, want_write))
}

pub(crate) fn holds_slot(instance: InstanceId, slot: SlotKey) -> bool {
    THREAD_LEASES.with(|t| t.borrow().holds(instance.raw(), slot))
}

/// Snapshot of this thread's tracked object leases for one instance,
/// plus whether untracked (overflow) leases exist. Used to prove that
/// a blocking nested acquisition cannot self-block transitively
/// through another request's effects or accepted-holder ownership.
pub(crate) fn held_entries(instance: InstanceId) -> ([Option<HeldLease>; MAX_THREAD_LEASES], bool) {
    THREAD_LEASES.with(|t| {
        let tracker = t.borrow();
        let mut out = [None; MAX_THREAD_LEASES];
        for (i, entry) in tracker.entries.iter().enumerate() {
            if let Some(e) = entry
                && e.instance == instance.raw()
            {
                out[i] = Some(HeldLease {
                    slot: e.slot,
                    is_write: e.is_write,
                    owner: match e.owner_kind {
                        LeaseOwner::Fast => None,
                        LeaseOwner::Single(id) | LeaseOwner::Batch(id) => Some(id),
                    },
                });
            }
        }
        (out, tracker.overflow != 0)
    })
}

pub(crate) fn holds_batch(id: RequestId) -> bool {
    THREAD_LEASES.with(|t| {
        let tracker = t.borrow();
        tracker.overflow != 0
            || tracker
                .entries
                .iter()
                .flatten()
                .any(|e| e.owner_kind == LeaseOwner::Batch(id))
    })
}

/// True when untracked leases exist on this thread, so no slot-scoped
/// probe can prove a nested acquisition is independent. Blocking entry
/// points whose targets are not tracked object slots (e.g. streams)
/// fail closed on this probe alone.
pub(crate) fn overflowed() -> bool {
    THREAD_LEASES.with(|t| t.borrow().overflow != 0)
}

pub(crate) struct ReentryToken {
    init_thread: crate::sync_adapter::thread::ThreadId,
    slot_idx: Option<usize>,
}

impl ReentryToken {
    pub(crate) fn record(instance: InstanceId, slot: SlotKey, is_write: bool) -> Self {
        Self::record_inner(instance, slot, is_write, LeaseOwner::Fast)
    }

    pub(crate) fn record_batch(
        instance: InstanceId,
        slot: SlotKey,
        is_write: bool,
        request: RequestId,
    ) -> Self {
        Self::record_inner(instance, slot, is_write, LeaseOwner::Batch(request))
    }

    /// Record a lease accepted from the registered request `request`:
    /// its completion (commit/retire) depends on this holder dropping.
    pub(crate) fn record_request(
        instance: InstanceId,
        slot: SlotKey,
        is_write: bool,
        request: RequestId,
    ) -> Self {
        Self::record_inner(instance, slot, is_write, LeaseOwner::Single(request))
    }

    fn record_inner(
        instance: InstanceId,
        slot: SlotKey,
        is_write: bool,
        owner_kind: LeaseOwner,
    ) -> Self {
        let idx = THREAD_LEASES.with(|t| {
            t.borrow_mut()
                .push(instance.raw(), slot, is_write, owner_kind)
        });
        Self {
            init_thread: crate::sync_adapter::thread::current().id(),
            slot_idx: idx,
        }
    }
}

impl Drop for ReentryToken {
    fn drop(&mut self) {
        if crate::sync_adapter::thread::current().id() == self.init_thread {
            THREAD_LEASES.with(|t| {
                let mut tracker = t.borrow_mut();
                if let Some(idx) = self.slot_idx.take() {
                    tracker.remove(idx);
                } else {
                    tracker.overflow -= 1;
                }
            });
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn active_entry_owner_is_single_enum() {
        // G05: one owner enum (64 B) replaces two mutually exclusive
        // Option<RequestId> fields (96 B); pin against regression.
        assert!(std::mem::size_of::<super::ActiveEntry>() <= 64);
        assert_eq!(
            std::mem::size_of::<super::LeaseOwner>(),
            std::mem::size_of::<crate::coordination::RequestId>() + 8
        );
    }

    use super::*;
    use crate::identity::Instance;

    #[test]
    fn tracker_exhaustion_fails_closed_until_overflow_lease_drops() {
        let instance = Instance::new().issue().unwrap();
        let slot = |index| SlotKey {
            index,
            generation: 1,
        };
        let mut tokens = Vec::new();
        for index in 0..=MAX_THREAD_LEASES {
            tokens.push(ReentryToken::record(instance, slot(index), false));
        }
        assert!(has_self_conflict(instance, slot(999), true));
        assert!(holds_slot(instance, slot(999)));
        assert!(overflowed());
        assert!(holds_batch(RequestId {
            instance,
            slot: slot(999),
        }));
        drop(tokens.pop());
        assert!(!has_self_conflict(instance, slot(999), true));
        assert!(!holds_slot(instance, slot(999)));
        assert!(!overflowed());
        assert!(!holds_batch(RequestId {
            instance,
            slot: slot(999),
        }));
    }
}
