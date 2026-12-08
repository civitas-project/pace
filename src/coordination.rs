//! Canonical effect protocol, request registry, and coordination engine.
//!
//! All metadata (`RequestRecord`, `TargetQueue`, `QueueNode`, `SubNode`,
//! `TargetBuckets`) is charged to `PageRoot` and staged before publication so
//! any failure rolls back cleanly. Grant, accept, commit,
//! cancel, and release allocate nothing.

use crate::sync_adapter::atomic::{AtomicBool, AtomicU16, Ordering};
use crate::sync_adapter::{Mutex, MutexGuard, TryLockError};

use crate::Error;
use crate::backend::{RawOwned, StagedRawOwned};
use crate::identity::InstanceId;
use crate::layout::CheckedLayout;
use crate::resource::PageRoot;
use crate::slab::{SlotKey, SlotTable};

pub(crate) const MAX_REQ_EFFECTS: usize = 16;
const MAX_COMBINE_REQUESTS: usize = 8;
const MAX_WORK_STEPS: usize = 96;

/// Shared, allocation-free accounting for one metadata tenure. Candidate
/// discovery, predecessor and dependency traversal, authorization, claim
/// attempts and combining all consume from the same remaining pool.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct WorkBudget {
    remaining: usize,
}

impl WorkBudget {
    pub(crate) const fn new(remaining: usize) -> Self {
        Self { remaining }
    }

    pub(crate) fn try_consume(&mut self, units: usize) -> bool {
        if units > self.remaining {
            return false;
        }
        self.remaining -= units;
        true
    }

    pub(crate) const fn remaining(&self) -> usize {
        self.remaining
    }
}

/// Outcome of `CoordEngine::prove_waits`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WaitProof {
    /// No self-block found within budget.
    NoCycle,
    /// A proven transitive self-block through this thread's leases.
    SelfCycle,
    /// Traversal budget exhausted: independence not proved.
    BudgetExhausted,
}

/// Outcome of `CoordEngine::add_dependency_reconciling`: whether a new
/// edge was actually linked (only then can a parked wait proof be
/// stale and need lane publication), or the predecessor was already
/// terminal and no edge was created.
pub(crate) enum DependencyOutcome {
    Inserted,
    NoOp,
    Canceled(GrantNotifications),
}

/// Why a bounded authorization attempt stopped. Budget exhaustion is not an
/// ordinary semantic blocker: the prefix proof is preserved for continuation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum GrantOutcome {
    /// Eligible and granted; not yet accepted by a lease holder.
    Granted,
    Blocked(GrantBlocker),
    RetryClaims,
    BudgetExhausted,
    InvalidatedProof,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum GrantBlocker {
    Status,
    Claim(SlotKey),
    Dependency(RequestId),
    Permission(SlotKey),
    CachedPermission,
    Predecessor(RequestId),
    BypassUnavailable,
}

/// Separates execution-owner status acceptance from permission to combine
/// metadata grants. Scanner tenures stay explicitly budgeted; caller-driven
/// poll and acceptance tenures may combine compatible successors.
enum CombinePolicy<'a> {
    #[cfg(test)]
    None,
    ScanPrepaid(Option<&'a SchedulingClaim<'a>>),
    Bounded(&'a mut GrantNotifications),
}

#[derive(Clone, Copy)]
enum GrantMode {
    Publish,
    Accept,
    Wait,
}

pub(crate) const GRANT_LANES: usize = 16;

#[derive(Default)]
pub(crate) struct GrantNotifications {
    pub(crate) lanes: u16,
    pub(crate) scan_needed: bool,
}

impl GrantNotifications {
    fn record(&mut self, id: RequestId) {
        self.lanes |= 1 << id.wait_lane();
    }
}

#[cfg(test)]
type ScanPublishHook = Box<dyn FnOnce(&mut CoordEngine)>;

#[cfg(test)]
type ClaimHook = Box<dyn FnOnce(&TargetClaim<'_>)>;

#[cfg(test)]
thread_local! {
    pub(super) static BEFORE_SCAN_PUBLISH: std::cell::Cell<Option<ScanPublishHook>> =
        const { std::cell::Cell::new(None) };
    static BEFORE_CLAIM_WAIT: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
    static BEFORE_CLAIM_SUBSCRIBE: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
    static ON_TARGET_CLAIM: std::cell::Cell<Option<ClaimHook>> =
        const { std::cell::Cell::new(None) };
    pub(crate) static BEFORE_PUBLISH_PAUSE: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
}
pub(crate) const MAX_REQ_DEPS: usize = 8;
const BUCKET_COUNT: usize = 64;

/// Opaque generational handle to a registered coordination request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RequestId {
    pub(crate) instance: InstanceId,
    pub(crate) slot: SlotKey,
}

impl RequestId {
    pub(crate) fn wait_lane(self) -> usize {
        (self.slot.index ^ (self.slot.generation as usize).rotate_left(1)) % GRANT_LANES
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum EffectTarget {
    Object(SlotKey),
    Stream(SlotKey),
    RootGate,
}

impl EffectTarget {
    fn bucket(self) -> usize {
        let (tag, idx, generation) = match self {
            EffectTarget::Object(k) => (1usize, k.index, k.generation as usize),
            EffectTarget::Stream(k) => (3, k.index, k.generation as usize),
            EffectTarget::RootGate => (5, 0, 0),
        };
        tag.wrapping_mul(0x9E37_79B9)
            .wrapping_add(idx.wrapping_mul(0x85EB_CA6B))
            .wrapping_add(generation)
            & (BUCKET_COUNT - 1)
    }

    fn sort_key(self) -> (u8, usize, u64) {
        match self {
            EffectTarget::Object(k) => (0, k.index, k.generation),
            EffectTarget::Stream(k) => (2, k.index, k.generation),
            EffectTarget::RootGate => (4, 0, 0),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EffectAccess {
    Read,
    Write,
    ByteRangeRead { start: usize, len: usize },
    ByteRangeWrite { start: usize, len: usize },
    Structural,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Effect {
    pub(crate) target: EffectTarget,
    pub(crate) access: EffectAccess,
}

impl Effect {
    pub(crate) fn conflicts(&self, other: &Self) -> bool {
        if self.target != other.target {
            return false;
        }
        match (self.access, other.access) {
            (EffectAccess::Read, EffectAccess::Read) => false,
            (EffectAccess::ByteRangeRead { .. }, EffectAccess::ByteRangeRead { .. }) => false,
            (EffectAccess::Read, EffectAccess::ByteRangeRead { .. })
            | (EffectAccess::ByteRangeRead { .. }, EffectAccess::Read) => false,
            (
                EffectAccess::ByteRangeRead { start: s1, len: l1 },
                EffectAccess::ByteRangeWrite { start: s2, len: l2 },
            )
            | (
                EffectAccess::ByteRangeWrite { start: s1, len: l1 },
                EffectAccess::ByteRangeRead { start: s2, len: l2 },
            )
            | (
                EffectAccess::ByteRangeWrite { start: s1, len: l1 },
                EffectAccess::ByteRangeWrite { start: s2, len: l2 },
            ) => CheckedLayout::extents_overlap((s1, l1), (s2, l2)),
            _ => true,
        }
    }
}

/// Lifecycle state of a registered request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestStatus {
    /// Registered and waiting for a grant.
    Pending,
    /// Eligible and granted; not yet accepted by a lease holder.
    Granted,
    /// Accepted by a lease holder; payload access is in progress.
    Accepted,
    /// Finished with the recorded outcome; terminal.
    Committed(Result<(), Error>),
    /// Canceled before acceptance; terminal.
    Canceled,
}

impl RequestStatus {
    /// Returns true for `Committed` and `Canceled` states.
    pub fn is_terminal(self) -> bool {
        matches!(self, RequestStatus::Committed(_) | RequestStatus::Canceled)
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct DepSpec {
    pub(crate) pred: RequestId,
    pub(crate) required_success: bool,
}

#[derive(Clone, Copy)]
struct EffectBinding {
    effect: Effect,
    queue_node: SlotKey,
    target_slot: SlotKey,
}

#[derive(Clone, Copy)]
struct SubNode {
    pred: SlotKey,
    succ: SlotKey,
    required_success: bool,
    resolved: bool,
    next: Option<SlotKey>,
    incoming_prev: Option<SlotKey>,
    incoming_next: Option<SlotKey>,
}

struct QueueNode {
    request: SlotKey,
    effect: Effect,
    prev: Option<SlotKey>,
    next: Option<SlotKey>,
}

struct TargetQueue {
    target: EffectTarget,
    head: Option<SlotKey>,
    tail: Option<SlotKey>,
    next_in_bucket: Option<SlotKey>,
    version: u64,
    pending_writers: usize,
    #[cfg(test)]
    dirty_scan: bool,
    permission_lanes: AtomicU16,
    claim_retry: AtomicBool,
    handover: Mutex<HandoverState>,
    handover_retry: Mutex<Option<HandoverCursor>>,
    leader: Mutex<LeaderState>,
}

struct HandoverLinks {
    prev: Option<SlotKey>,
    next: Option<SlotKey>,
}

#[derive(Default)]
enum HandoverState {
    #[default]
    Clean,
    Queued(HandoverLinks),
    Claimed {
        generation: u64,
        dirty: bool,
    },
}

impl HandoverState {
    fn links_mut(&mut self) -> &mut HandoverLinks {
        match self {
            Self::Queued(links) => links,
            _ => unreachable!("linked handover target must be queued"),
        }
    }
}

struct SchedulingClaim<'a> {
    registry: &'a CoordEngine,
    target: SlotKey,
    generation: u64,
    wake_scanner: &'a dyn Fn(),
    continuation: Option<HandoverCursor>,
}

impl Drop for SchedulingClaim<'_> {
    fn drop(&mut self) {
        let registry = self.registry;
        let mut fifo = registry.handover.lock().unwrap();
        let target = registry.targets.get(self.target).unwrap().get();
        let mut state = target.handover.lock().unwrap();
        let HandoverState::Claimed { generation, dirty } = *state else {
            unreachable!("scheduling claim must own target");
        };
        assert_eq!(generation, self.generation);
        let continuation = if dirty {
            None
        } else {
            self.continuation.take()
        };
        let requeue = dirty || continuation.is_some();
        *target.handover_retry.lock().unwrap() = continuation;
        *state = HandoverState::Clean;
        if requeue {
            registry.link_handover(&mut fifo, self.target, &mut state);
        }
        drop(state);
        drop(fifo);
        if dirty {
            (self.wake_scanner)();
        }
    }
}

impl SchedulingClaim<'_> {
    fn authorizes(&self, footprint: &[Option<SlotKey>]) -> bool {
        footprint.contains(&Some(self.target))
            && matches!(
                *self.registry.targets.get(self.target).unwrap().get().handover.lock().unwrap(),
                HandoverState::Claimed { generation, .. } if generation == self.generation
            )
    }
}

struct HandoverCursor {
    version: u64,
    node: SlotKey,
    proof: Option<ScanProof>,
}

/// Setup credit identifies a candidate, but never authorizes publication.
/// Resumed attempts recheck the candidate's incoming-edge cut, queue prefix,
/// group authority, and physical permission under the current guards.
struct ScanProof {
    request: RequestId,
    setup_credit: usize,
}

/// Explicit scanner publication certificate (Task B). Created under the
/// current canonical guards at the end of a successful predecessor walk
/// (or for the registration-proven fast-bypass path) and validated
/// immediately before `Pending -> Granted` publication. It never carries
/// borrowed pointers and never persists across tenures; `ScanProof` setup
/// credit remains a separate continuation accounting record.
///
/// Compressed dependency argument: predecessors form a directed acyclic
/// graph in which an edge is removed only when its predecessor reaches a
/// terminal state, and terminal requests cannot acquire new predecessors
/// (`add_dependency` rejects terminal successors). Hence every unresolved
/// mandatory dependency path from a candidate ends at an unresolved
/// incoming edge stored in `incoming_head`; an empty cut excludes all
/// unresolved transitive dependencies without duplicating the graph.
/// Structural registration/removal bumps `structural_revision`, target
/// queue mutations bump generational target versions, and target
/// recreation changes the generational `SlotKey`, so equality of the
/// snapshotted revision, versions, and target identities certifies that
/// the validated prefix and dependency cut are unchanged. Saturated
/// versions cannot certify equality and instead require the completed
/// protected walk recorded by `prefix_walk_completed`.
struct GrantCertificate {
    request: RequestId,
    structural_revision: u64,
    dep_cut_clear: bool,
    fast_bypass: bool,
    prefix_walk_completed: bool,
    targets: [(SlotKey, u64); MAX_REQ_EFFECTS],
    target_count: usize,
    claim_tokens: [Option<ClaimToken>; MAX_REQ_EFFECTS],
    scheduling: Option<(SlotKey, u64)>,
}

/// Arbitration/scheduling authority held by the current tenure, when the
/// call path acquired claims. Exclusive registry paths pass `none()`.
struct PublicationAuthority<'a> {
    claims: &'a [Option<TargetClaim<'a>>],
    scheduling: Option<&'a SchedulingClaim<'a>>,
}

impl<'a> PublicationAuthority<'a> {
    #[cfg(test)]
    fn none() -> Self {
        Self {
            claims: &[],
            scheduling: None,
        }
    }
}

#[derive(Default)]
struct HandoverQueue {
    head: Option<SlotKey>,
    tail: Option<SlotKey>,
    len: usize,
    generation: u64,
}

#[derive(Default)]
struct LeaderState {
    generation: u64,
    owner: Option<ClaimToken>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ClaimRole {
    Ready,
    Scan,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct ClaimToken {
    target: SlotKey,
    generation: Option<u64>,
    owner: RequestId,
    role: ClaimRole,
}

struct TargetClaim<'a> {
    token: ClaimToken,
    guard: Option<MutexGuard<'a, LeaderState>>,
    registry: &'a CoordEngine,
    wake_scanner: &'a dyn Fn(),
}

impl TargetClaim<'_> {
    fn matches_fence(&self, token: ClaimToken) -> bool {
        let guard = self.guard.as_ref().unwrap();
        token.generation.is_some()
            && token.generation == Some(guard.generation)
            && guard.owner == Some(token)
    }

    fn authorizes(&self, id: RequestId, targets: &[Option<SlotKey>]) -> bool {
        self.token.owner == id
            && targets.contains(&Some(self.token.target))
            && if self.token.generation.is_some() {
                self.matches_fence(self.token)
            } else {
                self.guard.as_ref().unwrap().owner == Some(self.token)
            }
    }
}

impl Drop for TargetClaim<'_> {
    fn drop(&mut self) {
        let mut guard = self.guard.take().unwrap();
        guard.owner = None;
        drop(guard);
        self.registry
            .publish_claim_retry(self.token.target, self.wake_scanner);
    }
}

struct TargetBuckets {
    buckets: [Option<SlotKey>; BUCKET_COUNT],
}

impl TargetBuckets {
    fn new() -> Self {
        Self {
            buckets: [None; BUCKET_COUNT],
        }
    }
}

struct RequestRecord {
    effects: [Option<EffectBinding>; MAX_REQ_EFFECTS],
    effect_count: usize,
    holder_outcome: Result<(), Error>,
    subscribers_head: Option<SlotKey>,
    blocker_lanes: AtomicU16,
    incoming_head: Option<SlotKey>,
    cascade_next: Option<SlotKey>,
    state: Mutex<(RequestStatus, usize)>,
    predecessor_scan: Mutex<PredecessorScan>,
    fast_bypass: bool,
    #[cfg(test)]
    dep_priority: bool,
    retired: bool,
    object_grant_authorized: bool,
}

#[derive(Default)]
struct PredecessorScan {
    structural_revision: u64,
    versions: [u64; MAX_REQ_EFFECTS],
    binding: usize,
    next: Option<SlotKey>,
    invalidations: u8,
}

impl RequestRecord {
    fn status(&self) -> RequestStatus {
        self.state.lock().unwrap().0
    }

    fn set_status(&mut self, status: RequestStatus) {
        self.state.get_mut().unwrap().0 = status;
    }
}

#[derive(Default)]
pub(crate) struct ScanCursor {
    #[cfg(test)]
    index: usize,
    #[cfg(test)]
    regular: bool,
    #[cfg(test)]
    limit: Option<usize>,
    #[cfg(test)]
    retry: Option<SlotKey>,
    #[cfg(test)]
    setup_credit: usize,
}

impl ScanCursor {
    pub(crate) fn targets_only() -> Self {
        #[allow(unused_mut)]
        let mut cursor = Self::default();
        #[cfg(test)]
        {
            cursor.regular = true;
            cursor.limit = Some(0);
        }
        cursor
    }
}

pub(crate) struct CoordEngine {
    instance: InstanceId,
    structural_revision: u64,
    requests: SlotTable<RawOwned<RequestRecord>>,
    targets: SlotTable<RawOwned<TargetQueue>>,
    queue_nodes: SlotTable<RawOwned<QueueNode>>,
    sub_nodes: SlotTable<RawOwned<SubNode>>,
    buckets: Option<RawOwned<TargetBuckets>>,
    #[cfg(test)]
    inline_scan: ScanCursor,
    handover: Mutex<HandoverQueue>,
}

impl CoordEngine {
    pub(crate) fn new(instance: InstanceId) -> Self {
        Self {
            instance,
            structural_revision: 0,
            requests: SlotTable::new(),
            targets: SlotTable::new(),
            queue_nodes: SlotTable::new(),
            sub_nodes: SlotTable::new(),
            buckets: None,
            #[cfg(test)]
            inline_scan: ScanCursor::default(),
            handover: Mutex::default(),
        }
    }

    // Bucket-chain walks run only in own-operation contexts (registration,
    // permission release, destroy/close checks), never inside a budgeted
    // grant tenure: grant paths use the target slot stored in each binding.
    fn find_target(&self, target: EffectTarget) -> Option<SlotKey> {
        let buckets = self.buckets.as_ref()?.get();
        let mut cur = buckets.buckets[target.bucket()];
        while let Some(slot) = cur {
            let tq = self.targets.get(slot)?.get();
            if tq.target == target {
                return Some(slot);
            }
            cur = tq.next_in_bucket;
        }
        None
    }

    /// Registers a request atomically across all its effects and dependencies.
    /// Any capacity/backend/dependency failure rolls back all newly acquired
    /// metadata without modifying queues or existing requests.
    pub(crate) fn register(
        &mut self,
        root: &PageRoot,
        effects_in: &[Effect],
        deps_in: &[DepSpec],
    ) -> Result<RequestId, Error> {
        if effects_in.is_empty() || effects_in.len() > MAX_REQ_EFFECTS {
            return Err(Error::LayoutInvalid {
                detail: "effect count out of bounds",
            });
        }
        if deps_in.len() > MAX_REQ_DEPS {
            return Err(Error::LayoutInvalid {
                detail: "dependency count out of bounds",
            });
        }

        // Canonicalize effect order by target to ensure consistent queue
        // ordering across concurrent multi-resource registrations.
        let mut effects: [Option<Effect>; MAX_REQ_EFFECTS] = [None; MAX_REQ_EFFECTS];
        for (i, &eff) in effects_in.iter().enumerate() {
            effects[i] = Some(eff);
        }
        let n_eff = effects_in.len();
        effects[..n_eff].sort_by_key(|e| e.expect("effect present").target.sort_key());
        for i in 0..n_eff {
            let ei = effects[i].expect("effect present");
            for item in effects[..n_eff].iter().skip(i + 1) {
                let ej = item.expect("effect present");
                if ej.target != ei.target {
                    break;
                }
                if ei.conflicts(&ej) {
                    return Err(Error::Conflict);
                }
            }
        }

        // Validate dependencies up front (must belong to this instance and exist;
        // detect self-dependency or duplicate dependency).
        let mut unresolved = 0usize;
        let mut sub_needed = 0usize;
        let mut cascade_cancel = false;
        for (i, dep) in deps_in.iter().enumerate() {
            if dep.pred.instance != self.instance {
                return Err(Error::CrossInstance);
            }
            if deps_in[..i].iter().any(|d| d.pred == dep.pred) {
                return Err(Error::LayoutInvalid {
                    detail: "duplicate request dependency",
                });
            }
            let pred_rec = self
                .requests
                .get(dep.pred.slot)
                .ok_or(Error::StaleGeneration)?
                .get();
            if pred_rec.retired {
                return Err(Error::StaleGeneration);
            }
            match pred_rec.status() {
                RequestStatus::Committed(Ok(())) => {}
                RequestStatus::Committed(Err(_)) | RequestStatus::Canceled => {
                    if dep.required_success {
                        cascade_cancel = true;
                    }
                }
                RequestStatus::Pending | RequestStatus::Granted | RequestStatus::Accepted => {
                    unresolved += 1;
                    sub_needed += 1;
                }
            }
        }

        if cascade_cancel {
            // Even when immediate cascade-cancel occurs, validate by returning
            // DependencyFailed cleanly without leaving dangling queues.
            return Err(Error::DependencyFailed);
        }

        // Prepare all metadata slots and allocations before any mutation.
        let mut staged_buckets = if self.buckets.is_none() {
            Some(StagedRawOwned::allocate(root, TargetBuckets::new()).map_err(|(e, _)| e)?)
        } else {
            None
        };

        let mut staged_req_slot = self.requests.prepare(root, 1)?;
        let staged_req = StagedRawOwned::allocate(
            root,
            RequestRecord {
                predecessor_scan: Mutex::new(PredecessorScan::default()),
                effects: [None; MAX_REQ_EFFECTS],
                effect_count: n_eff,
                holder_outcome: Ok(()),
                subscribers_head: None,
                blocker_lanes: AtomicU16::new(0),
                incoming_head: None,
                cascade_next: None,
                state: Mutex::new((RequestStatus::Pending, 0)),
                fast_bypass: false,
                #[cfg(test)]
                dep_priority: false,
                retired: false,
                object_grant_authorized: true,
            },
        )
        .map_err(|(e, _)| e)?;

        // Prepare all queue nodes, new target queues, and subscriber nodes atomically
        // in single coherent transactions (zero overlapping snapshots).
        let mut staged_q_slots = self.queue_nodes.prepare(root, n_eff)?;

        // Count how many distinct new TargetQueues are needed.
        let mut missing_targets: [Option<EffectTarget>; MAX_REQ_EFFECTS] = [None; MAX_REQ_EFFECTS];
        let mut n_missing_targets = 0usize;
        for eff in effects[..n_eff].iter().flatten() {
            let target = eff.target;
            let already_queued = missing_targets[..n_missing_targets]
                .iter()
                .flatten()
                .any(|&t| t == target);
            if !already_queued && self.find_target(target).is_none() {
                missing_targets[n_missing_targets] = Some(target);
                n_missing_targets += 1;
            }
        }
        let mut staged_t_slots = if n_missing_targets > 0 {
            Some(self.targets.prepare(root, n_missing_targets)?)
        } else {
            None
        };

        let mut staged_subs_table = if sub_needed > 0 {
            Some(self.sub_nodes.prepare(root, sub_needed)?)
        } else {
            None
        };

        // Allocate RawOwned wrappers for QueueNodes, TargetQueues, and SubNodes.
        let mut q_allocs: [Option<StagedRawOwned<'_, QueueNode>>; MAX_REQ_EFFECTS] =
            std::array::from_fn(|_| None);
        for (i, eff) in effects[..n_eff].iter().enumerate() {
            q_allocs[i] = Some(
                StagedRawOwned::allocate(
                    root,
                    QueueNode {
                        request: SlotKey {
                            index: 0,
                            generation: 1,
                        },
                        effect: eff.expect("effect present"),
                        prev: None,
                        next: None,
                    },
                )
                .map_err(|(e, _)| e)?,
            );
        }

        let mut t_allocs: [Option<StagedRawOwned<'_, TargetQueue>>; MAX_REQ_EFFECTS] =
            std::array::from_fn(|_| None);
        for (i, t) in missing_targets[..n_missing_targets].iter().enumerate() {
            t_allocs[i] = Some(
                StagedRawOwned::allocate(
                    root,
                    TargetQueue {
                        target: t.expect("missing target"),
                        head: None,
                        tail: None,
                        next_in_bucket: None,
                        version: 1,
                        pending_writers: 0,
                        #[cfg(test)]
                        dirty_scan: false,
                        permission_lanes: AtomicU16::new(0),
                        claim_retry: AtomicBool::new(false),
                        handover: Mutex::default(),
                        handover_retry: Mutex::default(),
                        leader: Mutex::new(LeaderState::default()),
                    },
                )
                .map_err(|(e, _)| e)?,
            );
        }

        let mut sub_allocs: [Option<StagedRawOwned<'_, SubNode>>; MAX_REQ_DEPS] =
            std::array::from_fn(|_| None);
        for item in sub_allocs.iter_mut().take(sub_needed) {
            *item = Some(
                StagedRawOwned::allocate(
                    root,
                    SubNode {
                        pred: SlotKey {
                            index: 0,
                            generation: 1,
                        },
                        succ: SlotKey {
                            index: 0,
                            generation: 1,
                        },
                        required_success: false,
                        resolved: false,
                        next: None,
                        incoming_prev: None,
                        incoming_next: None,
                    },
                )
                .map_err(|(e, _)| e)?,
            );
        }

        // Infallible atomic publication.
        if let Some(b) = staged_buckets.take() {
            self.buckets = Some(b.commit());
        }
        let req_slot = self
            .requests
            .commit_one(&mut staged_req_slot, staged_req.commit());

        for t_opt in &mut t_allocs[..n_missing_targets] {
            let staged_tq = t_opt.take().expect("staged target queue");
            let target = staged_tq.get().target;
            let t_slot = self
                .targets
                .commit_one(staged_t_slots.as_mut().unwrap(), staged_tq.commit());
            let bucket_idx = target.bucket();
            let buckets = self.buckets.as_mut().expect("buckets present").get_mut();
            let old_head = buckets.buckets[bucket_idx];
            self.targets
                .get_mut(t_slot)
                .unwrap()
                .get_mut()
                .next_in_bucket = old_head;
            buckets.buckets[bucket_idx] = Some(t_slot);
        }

        let mut fast_bypass = unresolved == 0;
        let mut bindings: [Option<EffectBinding>; MAX_REQ_EFFECTS] = [None; MAX_REQ_EFFECTS];
        for (i, q_opt) in q_allocs[..n_eff].iter_mut().enumerate() {
            let mut staged_q = q_opt.take().expect("staged queue node");
            let eff = staged_q.get().effect;
            let target_slot = self
                .find_target(eff.target)
                .expect("target queue installed");
            staged_q.get_mut().request = req_slot;
            let (old_tail, had_pending_writers, queue_empty) = {
                let tq = self.targets.get(target_slot).unwrap().get();
                (tq.tail, tq.pending_writers > 0, tq.head.is_none())
            };
            let is_write_like = !matches!(
                eff.access,
                EffectAccess::Read | EffectAccess::ByteRangeRead { .. }
            );
            // atomic conditional scan bypass proof:
            // Only bypass scan if no unresolved deps, no older pending writers,
            // and for writes/structural the target queue was empty.
            if had_pending_writers || (is_write_like && !queue_empty) {
                fast_bypass = false;
            }
            staged_q.get_mut().prev = old_tail;
            let q_slot = self
                .queue_nodes
                .commit_one(&mut staged_q_slots, staged_q.commit());
            if let Some(prev_slot) = old_tail {
                self.queue_nodes.get_mut(prev_slot).unwrap().get_mut().next = Some(q_slot);
            } else {
                self.targets.get_mut(target_slot).unwrap().get_mut().head = Some(q_slot);
            }
            {
                let tq = self.targets.get_mut(target_slot).unwrap().get_mut();
                tq.tail = Some(q_slot);
                tq.version = tq.version.saturating_add(1);
                if is_write_like {
                    tq.pending_writers += 1;
                }
            }
            bindings[i] = Some(EffectBinding {
                effect: eff,
                queue_node: q_slot,
                target_slot,
            });
        }
        #[cfg(test)]
        if !fast_bypass {
            for b in bindings[..n_eff].iter().flatten() {
                if let Some(tq) = self.targets.get_mut(b.target_slot) {
                    tq.get_mut().dirty_scan = true;
                }
            }
        }

        {
            let req_rec = self.requests.get_mut(req_slot).unwrap().get_mut();
            req_rec.effects = bindings;
            req_rec.fast_bypass = fast_bypass;
        }

        // Attach subscriber edges for unresolved predecessors.
        let mut sub_idx = 0usize;
        for dep in deps_in {
            let pred_status = self.requests.get(dep.pred.slot).unwrap().get().status();
            if !pred_status.is_terminal() {
                let mut staged_sub = sub_allocs[sub_idx].take().expect("staged sub node");
                sub_idx += 1;
                let pred_head = self
                    .requests
                    .get(dep.pred.slot)
                    .unwrap()
                    .get()
                    .subscribers_head;
                {
                    let sn = staged_sub.get_mut();
                    sn.pred = dep.pred.slot;
                    sn.succ = req_slot;
                    sn.required_success = dep.required_success;
                    sn.next = pred_head;
                }
                let sub_slot = self
                    .sub_nodes
                    .commit_one(staged_subs_table.as_mut().unwrap(), staged_sub.commit());
                self.link_incoming(req_slot, sub_slot);
                self.requests
                    .get_mut(dep.pred.slot)
                    .unwrap()
                    .get_mut()
                    .subscribers_head = Some(sub_slot);
            }
        }

        Ok(RequestId {
            instance: self.instance,
            slot: req_slot,
        })
    }

    fn link_incoming(&mut self, succ: SlotKey, edge: SlotKey) {
        let head = &mut self.requests.get_mut(succ).unwrap().get_mut().incoming_head;
        let previous = head.replace(edge);
        self.sub_nodes
            .get_mut(edge)
            .unwrap()
            .get_mut()
            .incoming_next = previous;
        if let Some(previous) = previous {
            self.sub_nodes
                .get_mut(previous)
                .unwrap()
                .get_mut()
                .incoming_prev = Some(edge);
        }
    }

    fn unlink_incoming(&mut self, edge: SubNode) {
        if let Some(prev) = edge.incoming_prev {
            self.sub_nodes
                .get_mut(prev)
                .unwrap()
                .get_mut()
                .incoming_next = edge.incoming_next;
        } else {
            self.requests
                .get_mut(edge.succ)
                .unwrap()
                .get_mut()
                .incoming_head = edge.incoming_next;
        }
        if let Some(next) = edge.incoming_next {
            self.sub_nodes
                .get_mut(next)
                .unwrap()
                .get_mut()
                .incoming_prev = edge.incoming_prev;
        }
    }

    fn dependency_blocker(
        &self,
        rec: &RequestRecord,
        budget: &mut WorkBudget,
    ) -> Option<GrantOutcome> {
        let head = rec.incoming_head?;
        if !budget.try_consume(1) {
            return Some(GrantOutcome::BudgetExhausted);
        }
        let pred = self.sub_nodes.get(head).unwrap().get().pred;
        Some(GrantOutcome::Blocked(GrantBlocker::Dependency(RequestId {
            instance: self.instance,
            slot: pred,
        })))
    }

    pub(crate) fn status(&self, id: RequestId) -> Result<RequestStatus, Error> {
        if id.instance != self.instance {
            return Err(Error::CrossInstance);
        }
        let rec = self
            .requests
            .get(id.slot)
            .ok_or(Error::StaleGeneration)?
            .get();
        if rec.retired {
            return Err(Error::StaleGeneration);
        }
        Ok(rec.status())
    }

    pub(crate) fn physical_blocker(
        &self,
        id: RequestId,
        available: impl Fn(SlotKey, bool) -> bool,
    ) -> Option<SlotKey> {
        let record = self.requests.get(id.slot)?.get();
        record.effects[..record.effect_count]
            .iter()
            .flatten()
            .find_map(|binding| {
                let EffectTarget::Object(slot) = binding.effect.target else {
                    return None;
                };
                let write = !matches!(
                    binding.effect.access,
                    EffectAccess::Read | EffectAccess::ByteRangeRead { .. }
                );
                (!available(slot, write)).then_some(binding.target_slot)
            })
    }

    /// Bounded proof that parking on `id` cannot self-block the calling
    /// thread through its transitive waits-for closure.
    ///
    /// Edges followed: same-target queue predecessors whose effect
    /// canonically conflicts with the visited request's effect (the
    /// same predicate grant checking uses), and unresolved semantic
    /// (dependency) predecessors. A visited request is a proven cycle
    /// when (a) its object footprint physically conflicts with a lease
    /// this thread holds, or (b) it is `Accepted` and this thread owns
    /// its holder lease (its completion requires the caller to drop a
    /// lease it cannot drop while parked). Work is charged per queue
    /// node inspected, per dependency edge, and per visited-set scan;
    /// exceeding the unit budget yields `BudgetExhausted` (fail-closed
    /// for callers holding leases), never a proven cycle.
    pub(crate) fn prove_waits(
        &self,
        id: RequestId,
        held: &[Option<crate::reentrancy::HeldLease>],
    ) -> WaitProof {
        const MAX_VISITED: usize = 256;
        const MAX_UNITS: usize = 8192;
        let mut units = 0usize;
        let mut visited: [Option<SlotKey>; MAX_VISITED] = [None; MAX_VISITED];
        let mut tail = 0usize;
        visited[tail] = Some(id.slot);
        tail += 1;
        let mut head = 0usize;
        while head < tail {
            let cur = visited[head].expect("visited slot");
            head += 1;
            let Some(rec) = self.requests.get(cur).map(|r| r.get()) else {
                continue;
            };
            if rec.retired || rec.status().is_terminal() {
                continue;
            }
            // (b) Accepted-holder ownership: completion needs this thread.
            // G02: every held-entry inspection (including empty slots)
            // is charged to the same unit budget as graph traversal.
            // H02: the status is snapshotted once from the already-copied
            // record instead of re-locking it per held entry; the proof
            // runs under the registry guard, and the rest of the proof
            // already reads this same record snapshot.
            let is_accepted = rec.status() == RequestStatus::Accepted;
            for held_entry in held.iter() {
                units += 1;
                if units > MAX_UNITS {
                    return WaitProof::BudgetExhausted;
                }
                let Some(h) = held_entry else { continue };
                if is_accepted
                    && h.owner
                        == Some(RequestId {
                            instance: self.instance,
                            slot: cur,
                        })
                {
                    return WaitProof::SelfCycle;
                }
            }
            // (a) Physical footprint conflict with a held lease.
            let mut conflicts = false;
            'footprint: for binding in rec.effects[..rec.effect_count].iter().flatten() {
                let EffectTarget::Object(slot) = binding.effect.target else {
                    continue;
                };
                let pred_write = !matches!(
                    binding.effect.access,
                    EffectAccess::Read | EffectAccess::ByteRangeRead { .. }
                );
                for held_entry in held.iter() {
                    units += 1;
                    if units > MAX_UNITS {
                        return WaitProof::BudgetExhausted;
                    }
                    if let Some(h) = held_entry
                        && h.slot == slot
                        && (h.is_write || pred_write)
                    {
                        conflicts = true;
                        break 'footprint;
                    }
                }
            }
            if conflicts {
                return WaitProof::SelfCycle;
            }
            // Expand queue predecessors: earlier conflicting nodes only.
            for binding in rec.effects[..rec.effect_count].iter().flatten() {
                let mut cursor = self
                    .targets
                    .get(binding.target_slot)
                    .and_then(|t| t.get().head);
                while let Some(node_slot) = cursor {
                    if node_slot == binding.queue_node {
                        break;
                    }
                    units += 1;
                    if units > MAX_UNITS {
                        return WaitProof::BudgetExhausted;
                    }
                    let Some(node) = self.queue_nodes.get(node_slot).map(|n| n.get()) else {
                        break;
                    };
                    let (pred_req, pred_effect, next) = (node.request, node.effect, node.next);
                    cursor = next;
                    if pred_req == cur || !binding.effect.conflicts(&pred_effect) {
                        continue;
                    }
                    let pred_terminal = self.requests.get(pred_req).is_none_or(|r| {
                        let r = r.get();
                        r.retired || r.status().is_terminal()
                    });
                    if pred_terminal {
                        continue;
                    }
                    units += tail;
                    if units > MAX_UNITS {
                        return WaitProof::BudgetExhausted;
                    }
                    if !visited[..tail].contains(&Some(pred_req)) {
                        if tail == MAX_VISITED {
                            return WaitProof::BudgetExhausted;
                        }
                        visited[tail] = Some(pred_req);
                        tail += 1;
                    }
                }
            }
            // Expand unresolved dependency predecessors.
            let mut sub = rec.incoming_head;
            while let Some(sub_slot) = sub {
                units += 1;
                if units > MAX_UNITS {
                    return WaitProof::BudgetExhausted;
                }
                let Some(sn) = self.sub_nodes.get(sub_slot).map(|n| n.get()) else {
                    break;
                };
                let (pred_req, next) = (sn.pred, sn.incoming_next);
                sub = next;
                if sn.resolved {
                    continue;
                }
                units += tail;
                if units > MAX_UNITS {
                    return WaitProof::BudgetExhausted;
                }
                if !visited[..tail].contains(&Some(pred_req)) {
                    if tail == MAX_VISITED {
                        return WaitProof::BudgetExhausted;
                    }
                    visited[tail] = Some(pred_req);
                    tail += 1;
                }
            }
        }
        WaitProof::NoCycle
    }

    fn request_is_terminal(&self, slot: SlotKey) -> bool {
        self.requests.get(slot).is_none_or(|r| {
            let r = r.get();
            r.retired || r.status().is_terminal()
        })
    }

    /// Wait-lane mask of every non-terminal request queued behind `id`
    /// (transitively, over conflicting queue edges and unresolved
    /// subscriber edges), for proof invalidation when a new dependency
    /// edge makes `id` wait on something new. Work-budget bounded; on
    /// exhaustion returns all lanes (safe broadcast) rather than
    /// risking a lost wakeup.
    pub(crate) fn successor_lanes(&self, id: RequestId) -> u16 {
        // G01/G02: mirror the edges a wait proof can traverse --
        // queue successors only across a canonical `conflicts` edge,
        // semantic successors while unresolved -- skipping terminal
        // requests before enqueue. Every queue-node/edge inspection
        // and visited-set scan length is charged against one work
        // budget; exhaustion (or a full lane mask, which needs no
        // further information) falls back to an all-lane broadcast.
        const MAX_VISITED: usize = 256;
        const MAX_UNITS: usize = 8192;
        let mut units = 0usize;
        let mut visited: [Option<SlotKey>; MAX_VISITED] = [None; MAX_VISITED];
        let mut tail = 0usize;
        visited[tail] = Some(id.slot);
        tail += 1;
        let mut lanes = 1u16 << id.wait_lane();
        let mut head = 0usize;
        while head < tail {
            let cur = visited[head].expect("visited slot");
            head += 1;
            let Some(rec) = self.requests.get(cur).map(|r| r.get()) else {
                continue;
            };
            if rec.retired || rec.status().is_terminal() {
                continue;
            }
            // Queue successors on each of cur's targets.
            for binding in rec.effects[..rec.effect_count].iter().flatten() {
                let mut cursor = self
                    .queue_nodes
                    .get(binding.queue_node)
                    .map(|n| n.get().next)
                    .unwrap_or(None);
                while let Some(node_slot) = cursor {
                    units += 1;
                    if units > MAX_UNITS {
                        return u16::MAX;
                    }
                    let Some(node) = self.queue_nodes.get(node_slot).map(|n| n.get()) else {
                        break;
                    };
                    let succ_req = node.request;
                    cursor = node.next;
                    if succ_req == cur
                        || !binding.effect.conflicts(&node.effect)
                        || self.request_is_terminal(succ_req)
                    {
                        continue;
                    }
                    units += tail;
                    if units > MAX_UNITS {
                        return u16::MAX;
                    }
                    lanes |= 1
                        << (RequestId {
                            instance: self.instance,
                            slot: succ_req,
                        })
                        .wait_lane();
                    if lanes == u16::MAX {
                        return u16::MAX;
                    }
                    if !visited[..tail].contains(&Some(succ_req)) {
                        if tail == MAX_VISITED {
                            return u16::MAX;
                        }
                        visited[tail] = Some(succ_req);
                        tail += 1;
                    }
                }
            }
            // Semantic successors: requests depending on cur.
            let mut sub = rec.subscribers_head;
            while let Some(sub_slot) = sub {
                units += 1;
                if units > MAX_UNITS {
                    return u16::MAX;
                }
                let Some(sn) = self.sub_nodes.get(sub_slot).map(|n| n.get()) else {
                    break;
                };
                let (succ_req, next) = (sn.succ, sn.next);
                sub = next;
                if sn.resolved || self.request_is_terminal(succ_req) {
                    continue;
                }
                units += tail;
                if units > MAX_UNITS {
                    return u16::MAX;
                }
                lanes |= 1
                    << (RequestId {
                        instance: self.instance,
                        slot: succ_req,
                    })
                    .wait_lane();
                if lanes == u16::MAX {
                    return u16::MAX;
                }
                if !visited[..tail].contains(&Some(succ_req)) {
                    if tail == MAX_VISITED {
                        return u16::MAX;
                    }
                    visited[tail] = Some(succ_req);
                    tail += 1;
                }
            }
        }
        lanes
    }

    pub(crate) fn release_permission(&self, object: SlotKey) -> u16 {
        let Some(target) = self.find_target(EffectTarget::Object(object)) else {
            return 0;
        };
        let queue = self.targets.get(target).unwrap().get();
        self.mark_handover(target);
        queue.permission_lanes.swap(0, Ordering::SeqCst)
    }

    fn publish_claim_retry(&self, target: SlotKey, wake_scanner: &dyn Fn()) {
        let queue = self.targets.get(target).unwrap().get();
        if queue.claim_retry.swap(false, Ordering::SeqCst) {
            self.mark_handover(target);
            wake_scanner();
        }
    }

    fn subscribe_claim_retry(&self, target: SlotKey, wake_scanner: &dyn Fn()) {
        let queue = self.targets.get(target).unwrap().get();
        #[cfg(test)]
        BEFORE_CLAIM_SUBSCRIBE.with(|hook| {
            if let Some(run) = hook.take() {
                run();
            }
        });
        queue.claim_retry.store(true, Ordering::SeqCst);
        if let Ok(probe) = queue.leader.try_lock() {
            drop(probe);
            self.publish_claim_retry(target, wake_scanner);
        }
    }

    fn subscribe_permission(&self, target: SlotKey, id: RequestId) {
        self.targets
            .get(target)
            .unwrap()
            .get()
            .permission_lanes
            .fetch_or(1 << id.wait_lane(), Ordering::SeqCst);
    }

    /// Checks whether `id` is eligible for all-or-none grant and transitions
    /// `Pending -> Granted` if so.
    /// Returns `Ok(true)` if granted (or already `Granted`), `Ok(false)` if blocked.
    #[cfg(test)]
    pub(crate) fn try_grant(&mut self, id: RequestId) -> Result<bool, Error> {
        self.try_grant_inner(id, false)
    }

    #[cfg(test)]
    pub(crate) fn try_local_grant(
        &self,
        id: RequestId,
        available: impl Fn(RequestId) -> bool,
    ) -> Result<bool, Error> {
        let mut budget = WorkBudget::new(MAX_WORK_STEPS);
        budget.try_consume(1);
        self.local_grant(
            id,
            |id| {
                (!available(id)).then(|| {
                    self.requests.get(id.slot).unwrap().get().effects[0]
                        .unwrap()
                        .target_slot
                })
            },
            GrantMode::Publish,
            CombinePolicy::None,
            &mut budget,
            &|| {},
        )
        .map(|outcome| outcome == GrantOutcome::Granted)
    }

    /// Caller-driven poll tenure: combines compatible successors under the
    /// claims already held, without accepting an already-published grant as
    /// execution ownership.
    pub(crate) fn poll_grant(
        &self,
        id: RequestId,
        available: impl Fn(RequestId) -> Option<SlotKey>,
        notifications: &mut GrantNotifications,
        wake_scanner: &dyn Fn(),
    ) -> Result<bool, Error> {
        let mut budget = WorkBudget::new(MAX_WORK_STEPS);
        budget.try_consume(1);
        let outcome = self.local_grant(
            id,
            available,
            GrantMode::Publish,
            CombinePolicy::Bounded(notifications),
            &mut budget,
            wake_scanner,
        )?;
        match outcome {
            GrantOutcome::BudgetExhausted => {
                self.mark_request_handover(id);
                notifications.scan_needed = true;
            }
            GrantOutcome::Blocked(GrantBlocker::Claim(target)) => {
                self.subscribe_claim_retry(target, wake_scanner);
            }
            _ => {}
        }
        Ok(outcome == GrantOutcome::Granted)
    }

    pub(crate) fn grant_registered(
        &self,
        id: RequestId,
        wait: bool,
        available: impl Fn(RequestId) -> Option<SlotKey>,
        notifications: &mut GrantNotifications,
        wake_scanner: &dyn Fn(),
    ) -> Result<bool, Error> {
        loop {
            let mut budget = WorkBudget::new(MAX_WORK_STEPS);
            budget.try_consume(1);
            match self.local_grant(
                id,
                &available,
                if wait {
                    GrantMode::Wait
                } else {
                    GrantMode::Accept
                },
                CombinePolicy::Bounded(notifications),
                &mut budget,
                wake_scanner,
            )? {
                GrantOutcome::Granted => return Ok(true),
                GrantOutcome::BudgetExhausted | GrantOutcome::RetryClaims if wait => continue,
                GrantOutcome::Blocked(GrantBlocker::Permission(target)) if wait => {
                    self.subscribe_permission(target, id);
                    if matches!(
                        self.status(id)?,
                        RequestStatus::Pending | RequestStatus::Granted
                    ) && available(id) != Some(target)
                    {
                        continue;
                    }
                    return Ok(false);
                }
                GrantOutcome::Blocked(
                    GrantBlocker::Predecessor(pred) | GrantBlocker::Dependency(pred),
                ) if wait => {
                    // The registry guard excludes terminal transitions until subscription is visible.
                    self.requests
                        .get(pred.slot)
                        .unwrap()
                        .get()
                        .blocker_lanes
                        .fetch_or(1 << id.wait_lane(), Ordering::Relaxed);
                    return Ok(false);
                }
                _ => return Ok(false),
            }
        }
    }

    fn local_grant(
        &self,
        id: RequestId,
        available: impl Fn(RequestId) -> Option<SlotKey>,
        mode: GrantMode,
        combine: CombinePolicy<'_>,
        budget: &mut WorkBudget,
        wake_scanner: &dyn Fn(),
    ) -> Result<GrantOutcome, Error> {
        let wait = matches!(mode, GrantMode::Wait);
        let accept_granted = !matches!(mode, GrantMode::Publish);
        match self.status(id)? {
            RequestStatus::Pending => {}
            RequestStatus::Granted if accept_granted => {}
            _ => return Ok(GrantOutcome::Blocked(GrantBlocker::Status)),
        }
        let record = self
            .requests
            .get(id.slot)
            .ok_or(Error::StaleGeneration)?
            .get();
        if let Some(outcome) = self.dependency_blocker(record, budget) {
            return Ok(outcome);
        }
        let already_ready = self.status(id)? == RequestStatus::Granted && accept_granted;
        if already_ready && !budget.try_consume(record.effect_count) {
            return Ok(GrantOutcome::BudgetExhausted);
        }
        if already_ready {
            return Ok(available(id).map_or(GrantOutcome::Granted, |target| {
                GrantOutcome::Blocked(GrantBlocker::Permission(target))
            }));
        }
        let mut claims: [Option<TargetClaim<'_>>; MAX_REQ_EFFECTS] = Default::default();
        let mut claimed: [Option<SlotKey>; MAX_REQ_EFFECTS] = [None; MAX_REQ_EFFECTS];
        let mut n_claimed = 0usize;
        for (index, binding) in record.effects[..record.effect_count]
            .iter()
            .flatten()
            .enumerate()
        {
            // Discovery pays for the first binding. Further bindings consume
            // work even when they reuse a claim, since authorization reads them.
            if index > 0
                && !matches!(combine, CombinePolicy::ScanPrepaid(_))
                && !budget.try_consume(1)
            {
                return Ok(GrantOutcome::BudgetExhausted);
            }
            if claimed[..n_claimed]
                .iter()
                .flatten()
                .any(|&t| t == binding.target_slot)
            {
                continue;
            }
            let target = self
                .targets
                .get(binding.target_slot)
                .ok_or(Error::StaleGeneration)?
                .get();
            let mut claim = match target.leader.try_lock() {
                Ok(claim) => claim,
                Err(TryLockError::WouldBlock) if wait => {
                    drop(claims);
                    #[cfg(test)]
                    BEFORE_CLAIM_WAIT.with(|hook| {
                        if let Some(run) = hook.take() {
                            run();
                        }
                    });
                    drop(target.leader.lock().map_err(|_| Error::Closed)?);
                    self.publish_claim_retry(binding.target_slot, wake_scanner);
                    return Ok(GrantOutcome::RetryClaims);
                }
                Err(TryLockError::WouldBlock) => {
                    drop(claims);
                    if matches!(combine, CombinePolicy::ScanPrepaid(_)) {
                        self.subscribe_claim_retry(binding.target_slot, wake_scanner);
                    }
                    return Ok(GrantOutcome::Blocked(GrantBlocker::Claim(
                        binding.target_slot,
                    )));
                }
                Err(TryLockError::Poisoned(_)) => return Err(Error::Closed),
            };
            // At exhaustion this tenure has guarded authority only, without a fence.
            let generation = claim.generation.checked_add(1);
            if let Some(generation) = generation {
                claim.generation = generation;
            }
            let token = ClaimToken {
                target: binding.target_slot,
                generation,
                owner: id,
                role: if accept_granted || matches!(combine, CombinePolicy::Bounded(_)) {
                    ClaimRole::Ready
                } else {
                    ClaimRole::Scan
                },
            };
            claim.owner = Some(token);
            let owned = TargetClaim {
                token,
                guard: Some(claim),
                registry: self,
                wake_scanner,
            };
            #[cfg(test)]
            ON_TARGET_CLAIM.with(|hook| {
                if let Some(run) = hook.take() {
                    run(&owned);
                }
            });
            claims[index] = Some(owned);
            claimed[n_claimed] = Some(binding.target_slot);
            n_claimed += 1;
        }
        if !claims
            .iter()
            .flatten()
            .all(|claim| claim.authorizes(id, &claimed[..n_claimed]))
        {
            return Ok(GrantOutcome::InvalidatedProof);
        }
        if let CombinePolicy::ScanPrepaid(Some(scheduling)) = combine
            && !scheduling.authorizes(&claimed[..n_claimed])
        {
            return Ok(GrantOutcome::InvalidatedProof);
        }
        if !matches!(combine, CombinePolicy::ScanPrepaid(_))
            && !budget.try_consume(record.effect_count)
        {
            return Ok(GrantOutcome::BudgetExhausted);
        }
        let already_granted = match self.status(id)? {
            RequestStatus::Pending => false,
            RequestStatus::Granted if accept_granted => true,
            _ => return Ok(GrantOutcome::Blocked(GrantBlocker::Status)),
        };
        if let Some(target) = available(id) {
            return Ok(GrantOutcome::Blocked(GrantBlocker::Permission(target)));
        }
        if already_granted {
            return Ok(GrantOutcome::Granted);
        }
        if !matches!(combine, CombinePolicy::ScanPrepaid(_))
            && !budget.try_consume(record.effect_count)
        {
            return Ok(GrantOutcome::BudgetExhausted);
        }
        // Covers the saturation and saved-prefix validation reads (one
        // version read per effect, plus the examined prefix) performed by
        // `grant_with_publication_check`. Charged before any scan-state
        // mutation, so exhaustion here cannot stall walk progress.
        if !matches!(combine, CombinePolicy::ScanPrepaid(_))
            && !budget.try_consume(record.effect_count)
        {
            return Ok(GrantOutcome::BudgetExhausted);
        }
        let scheduling = match &combine {
            CombinePolicy::ScanPrepaid(scheduling) => *scheduling,
            _ => None,
        };
        let authority = PublicationAuthority {
            claims: &claims,
            scheduling,
        };
        match self.grant_with_stabilization(id, false, true, budget, &available, &authority)? {
            GrantOutcome::Granted => {}
            outcome => return Ok(outcome),
        }
        if let CombinePolicy::Bounded(notifications) = combine {
            notifications.record(id);
            let group = &claimed[..n_claimed];
            self.combine_under_claims(group, id, &available, budget, notifications, &claims);
            if notifications.scan_needed {
                for &target in group.iter().flatten() {
                    self.enqueue_handover(target);
                }
            }
        }
        Ok(GrantOutcome::Granted)
    }

    /// Bounded resource-local combining: grant compatible successors whose complete
    /// effect footprint is already covered by the claims held by this tenure. Each
    /// candidate is checked against its own physical availability and then goes
    /// through the same canonical grant validation as the initiating request.
    fn combine_under_claims(
        &self,
        claimed: &[Option<SlotKey>],
        owner: RequestId,
        available: &impl Fn(RequestId) -> Option<SlotKey>,
        budget: &mut WorkBudget,
        notifications: &mut GrantNotifications,
        claims: &[Option<TargetClaim<'_>>],
    ) {
        let mut granted = 0usize;
        for &target_slot in claimed.iter().flatten() {
            let Some(tq) = self.targets.get(target_slot) else {
                continue;
            };
            let mut cur = tq.get().head;
            while let Some(q_slot) = cur {
                if granted >= MAX_COMBINE_REQUESTS || !budget.try_consume(1) {
                    notifications.scan_needed = true;
                    return;
                }
                let Some(qn) = self.queue_nodes.get(q_slot) else {
                    break;
                };
                cur = qn.get().next;
                if qn.get().request == owner.slot {
                    continue;
                }
                let candidate = RequestId {
                    instance: self.instance,
                    slot: qn.get().request,
                };
                let Some(rec) = self.requests.get(candidate.slot) else {
                    continue;
                };
                let rec = rec.get();
                if rec.retired
                    || rec.status() != RequestStatus::Pending
                    || rec.incoming_head.is_some()
                {
                    continue;
                }
                // Discovery covers the first effect. Charge the remaining
                // footprint before checking coverage and physical availability.
                if !budget.try_consume(rec.effect_count.saturating_sub(1)) {
                    notifications.scan_needed = true;
                    return;
                }
                if rec.effects[..rec.effect_count]
                    .iter()
                    .flatten()
                    .any(|binding| !claimed.iter().flatten().any(|&t| t == binding.target_slot))
                {
                    notifications.scan_needed = true;
                    continue;
                }
                if !budget.try_consume(rec.effect_count) {
                    notifications.scan_needed = true;
                    return;
                }
                if available(candidate).is_some() {
                    continue;
                }
                if !rec.fast_bypass
                    && (self.structural_revision == u64::MAX
                        || rec.effects[..rec.effect_count]
                            .iter()
                            .flatten()
                            .any(|binding| {
                                self.targets.get(binding.target_slot).unwrap().get().version
                                    == u64::MAX
                            }))
                {
                    notifications.scan_needed = true;
                    return;
                }
                if !budget.try_consume(rec.effect_count) {
                    notifications.scan_needed = true;
                    return;
                }
                // Saturation and prefix-validation version reads.
                if !budget.try_consume(rec.effect_count) {
                    notifications.scan_needed = true;
                    return;
                }
                match self.grant_with_publication_check(
                    candidate,
                    false,
                    true,
                    budget,
                    available,
                    &PublicationAuthority {
                        claims,
                        scheduling: None,
                    },
                ) {
                    Ok(GrantOutcome::Granted) => {
                        notifications.record(candidate);
                        granted += 1;
                    }
                    Ok(GrantOutcome::BudgetExhausted) => {
                        notifications.scan_needed = true;
                        return;
                    }
                    _ => {}
                }
            }
        }
    }

    #[cfg(test)]
    fn try_grant_inner(&mut self, id: RequestId, bypass_only: bool) -> Result<bool, Error> {
        loop {
            let mut budget = WorkBudget::new(MAX_WORK_STEPS);
            match self.try_grant_budgeted(id, bypass_only, &mut budget)? {
                GrantOutcome::Granted => return Ok(true),
                GrantOutcome::BudgetExhausted => continue,
                _ => return Ok(false),
            }
        }
    }

    #[cfg(test)]
    fn try_grant_budgeted(
        &mut self,
        id: RequestId,
        bypass_only: bool,
        budget: &mut WorkBudget,
    ) -> Result<GrantOutcome, Error> {
        if self.status(id)? == RequestStatus::Pending {
            let record = self
                .requests
                .get(id.slot)
                .ok_or(Error::StaleGeneration)?
                .get();
            if !budget.try_consume(record.effect_count) {
                return Ok(GrantOutcome::BudgetExhausted);
            }
            for binding in record.effects[..record.effect_count].iter().flatten() {
                let target = self
                    .targets
                    .get_mut(binding.target_slot)
                    .ok_or(Error::StaleGeneration)?
                    .get_mut();
                if target
                    .leader
                    .get_mut()
                    .map_err(|_| Error::Closed)?
                    .owner
                    .is_some()
                {
                    return Ok(GrantOutcome::Blocked(GrantBlocker::Claim(
                        binding.target_slot,
                    )));
                }
            }
        }
        self.grant_with_stabilization(
            id,
            bypass_only,
            false,
            budget,
            &|_| None,
            &PublicationAuthority::none(),
        )
    }

    fn grant_with_stabilization(
        &self,
        id: RequestId,
        bypass_only: bool,
        available: bool,
        budget: &mut WorkBudget,
        recheck: &impl Fn(RequestId) -> Option<SlotKey>,
        authority: &PublicationAuthority<'_>,
    ) -> Result<GrantOutcome, Error> {
        let result = self.grant_with_publication_check(
            id,
            bypass_only,
            available,
            budget,
            recheck,
            authority,
        )?;
        if result != GrantOutcome::BudgetExhausted {
            return Ok(result);
        }
        let rec = self
            .requests
            .get(id.slot)
            .ok_or(Error::StaleGeneration)?
            .get();
        if !self.prefix_versions_saturated(rec)
            && rec
                .predecessor_scan
                .lock()
                .map_err(|_| Error::Closed)?
                .invalidations
                < 3
        {
            return Ok(result);
        }
        // Exceptional stabilization: registry and group guards remain held.
        // Each effect walks at most the number of charged queue nodes.
        // The recomputed limit below is a finite charged-footprint
        // bound (effect_count x queue_nodes + 1), not an unbounded
        // retry: this exceptional path runs only at version saturation
        // or repeated invalidation, and liveness takes precedence over
        // tail latency there (B08, documented contract).
        let limit = rec
            .effect_count
            .saturating_mul(self.queue_nodes.len())
            .saturating_add(1);
        self.grant_with_publication_check(
            id,
            bypass_only,
            available,
            &mut WorkBudget::new(limit),
            recheck,
            authority,
        )
    }

    fn prefix_versions_saturated(&self, rec: &RequestRecord) -> bool {
        self.structural_revision == u64::MAX
            || rec.effects[..rec.effect_count]
                .iter()
                .flatten()
                .any(|binding| {
                    self.targets.get(binding.target_slot).unwrap().get().version == u64::MAX
                })
    }

    #[cfg(test)]
    fn grant_with_authorization(
        &self,
        id: RequestId,
        bypass_only: bool,
        available: bool,
        budget: &mut WorkBudget,
    ) -> Result<GrantOutcome, Error> {
        self.grant_with_publication_check(
            id,
            bypass_only,
            available,
            budget,
            &|_| None,
            &PublicationAuthority::none(),
        )
    }

    fn grant_with_publication_check(
        &self,
        id: RequestId,
        bypass_only: bool,
        available: bool,
        budget: &mut WorkBudget,
        recheck: &impl Fn(RequestId) -> Option<SlotKey>,
        authority: &PublicationAuthority<'_>,
    ) -> Result<GrantOutcome, Error> {
        if id.instance != self.instance {
            return Err(Error::CrossInstance);
        }
        let rec = self
            .requests
            .get(id.slot)
            .ok_or(Error::StaleGeneration)?
            .get();
        if rec.retired {
            return Err(Error::StaleGeneration);
        }
        match rec.status() {
            RequestStatus::Granted => return Ok(GrantOutcome::Granted),
            RequestStatus::Pending => {}
            RequestStatus::Accepted | RequestStatus::Committed(_) | RequestStatus::Canceled => {
                return Err(Error::Conflict);
            }
        }
        // Every unresolved dependency path must end at an unresolved incoming
        // edge here. Only terminal predecessors resolve that edge, and terminal
        // requests cannot acquire new predecessors. An empty cut therefore
        // excludes unresolved transitive dependencies without a graph walk.
        if let Some(outcome) = self.dependency_blocker(rec, budget) {
            return Ok(outcome);
        }
        if !available && !rec.object_grant_authorized {
            return Ok(GrantOutcome::Blocked(GrantBlocker::CachedPermission));
        }

        // Registration proves absence of older conflicts for the immutable
        // footprint. Late dependency changes revoke the proof.
        if rec.fast_bypass {
            let cert = self.grant_certificate(rec, id, authority, true);
            return self.publish_grant(rec, id, recheck, &cert, authority);
        }
        if bypass_only {
            return Ok(GrantOutcome::Blocked(GrantBlocker::BypassUnavailable));
        }

        // Check every effect queue: no earlier non-terminal conflicting request
        // may precede `id`'s QueueNode (enforces pending-writer barrier
        // and all-or-none grant).
        let effects = &rec.effects[..rec.effect_count];
        let mut scan = rec.predecessor_scan.lock().map_err(|_| Error::Closed)?;
        // Saturation cannot certify a saved prefix. Stabilize under the
        // current guards, with work bounded by the charged queue footprint.
        let saturated = self.prefix_versions_saturated(rec);
        if saturated
            || scan.structural_revision != self.structural_revision
            || effects[..scan.binding + usize::from(scan.next.is_some())]
                .iter()
                .flatten()
                .zip(scan.versions)
                .any(|(binding, version)| {
                    version == u64::MAX
                        || self.targets.get(binding.target_slot).unwrap().get().version != version
                })
        {
            let invalidations = scan
                .invalidations
                .saturating_add(u8::from(scan.binding != 0 || scan.next.is_some()));
            *scan = PredecessorScan::default();
            scan.structural_revision = self.structural_revision;
            scan.invalidations = invalidations;
        }
        while let Some(Some(binding)) = effects.get(scan.binding) {
            let tq = self
                .targets
                .get(binding.target_slot)
                .expect("target queue exists")
                .get();
            let index = scan.binding;
            scan.versions[index] = tq.version;
            let mut cur = scan.next.or(tq.head);
            while let Some(q_slot) = cur {
                if q_slot == binding.queue_node {
                    break;
                }
                if !budget.try_consume(1) {
                    scan.next = Some(q_slot);
                    return Ok(GrantOutcome::BudgetExhausted);
                }
                let qn = self
                    .queue_nodes
                    .get(q_slot)
                    .expect("queue node exists")
                    .get();
                if qn.request != id.slot
                    && binding.effect.conflicts(&qn.effect)
                    && !self
                        .requests
                        .get(qn.request)
                        .expect("queued request exists")
                        .get()
                        .status()
                        .is_terminal()
                {
                    *scan = PredecessorScan::default();
                    return Ok(GrantOutcome::Blocked(GrantBlocker::Predecessor(
                        RequestId {
                            instance: self.instance,
                            slot: qn.request,
                        },
                    )));
                }
                cur = qn.next;
            }
            scan.binding += 1;
            scan.next = None;
        }

        let cert = self.grant_certificate(rec, id, authority, true);
        let result = self.publish_grant(rec, id, recheck, &cert, authority);
        *scan = PredecessorScan::default();
        result
    }

    fn grant_certificate(
        &self,
        rec: &RequestRecord,
        id: RequestId,
        authority: &PublicationAuthority<'_>,
        prefix_walk_completed: bool,
    ) -> GrantCertificate {
        let mut targets = [(
            SlotKey {
                index: 0,
                generation: 0,
            },
            0u64,
        ); MAX_REQ_EFFECTS];
        let mut target_count = 0usize;
        for binding in rec.effects[..rec.effect_count].iter().flatten() {
            let version = self
                .targets
                .get(binding.target_slot)
                .map(|target| target.get().version)
                .unwrap_or(u64::MAX);
            targets[target_count] = (binding.target_slot, version);
            target_count += 1;
        }
        let mut claim_tokens = [None; MAX_REQ_EFFECTS];
        for (claim_count, claim) in authority.claims.iter().flatten().enumerate() {
            claim_tokens[claim_count] = Some(claim.token);
        }
        GrantCertificate {
            request: id,
            structural_revision: self.structural_revision,
            dep_cut_clear: rec.incoming_head.is_none(),
            fast_bypass: rec.fast_bypass,
            prefix_walk_completed,
            targets,
            target_count,
            claim_tokens,
            scheduling: authority
                .scheduling
                .map(|claim| (claim.target, claim.generation)),
        }
    }

    /// Validates a certificate against current canonical state. The caller
    /// must already have checked `Pending` state under the state lock.
    /// Physical permission is rechecked separately by `publish_grant`.
    fn validate_grant_certificate(
        &self,
        cert: &GrantCertificate,
        rec: &RequestRecord,
        id: RequestId,
        authority: &PublicationAuthority<'_>,
    ) -> bool {
        if cert.request != id || id.instance != self.instance || rec.retired {
            return false;
        }
        if !cert.dep_cut_clear || rec.incoming_head.is_some() {
            return false;
        }
        if cert.structural_revision != self.structural_revision {
            return false;
        }
        if !cert.fast_bypass && !cert.prefix_walk_completed {
            return false;
        }
        if rec.fast_bypass != cert.fast_bypass {
            return false;
        }
        for (index, &(slot, version)) in cert.targets[..cert.target_count].iter().enumerate() {
            match rec.effects.get(index) {
                Some(Some(binding)) if binding.target_slot == slot => {}
                _ => return false,
            }
            let Some(target) = self.targets.get(slot) else {
                return false;
            };
            // Only a saturated version itself is exempt from equality; it
            // cannot certify unchanged state, so other effects still check.
            if version != u64::MAX && target.get().version != version {
                return false;
            }
        }
        for token in cert.claim_tokens.iter().flatten() {
            let Some(claim) = authority
                .claims
                .iter()
                .flatten()
                .find(|claim| claim.token.target == token.target)
            else {
                return false;
            };
            if claim.token != *token {
                return false;
            }
            if token.generation.is_some() && !claim.matches_fence(*token) {
                return false;
            }
            if token.generation.is_none() && claim.guard.as_ref().unwrap().owner != Some(*token) {
                return false;
            }
        }
        let Some((target, generation)) = cert.scheduling else {
            return true;
        };
        let Some(scheduling) = authority.scheduling else {
            return false;
        };
        if scheduling.target != target || scheduling.generation != generation {
            return false;
        }
        let footprint: [Option<SlotKey>; MAX_REQ_EFFECTS] = std::array::from_fn(|index| {
            (index < cert.target_count).then_some(cert.targets[index].0)
        });
        scheduling.authorizes(&footprint)
    }

    fn publish_grant(
        &self,
        rec: &RequestRecord,
        id: RequestId,
        recheck: &impl Fn(RequestId) -> Option<SlotKey>,
        cert: &GrantCertificate,
        authority: &PublicationAuthority<'_>,
    ) -> Result<GrantOutcome, Error> {
        #[cfg(test)]
        BEFORE_PUBLISH_PAUSE.with(|hook| {
            if let Some(run) = hook.take() {
                run();
            }
        });
        let mut state = rec.state.lock().map_err(|_| Error::Closed)?;
        if state.0 != RequestStatus::Pending {
            return Ok(GrantOutcome::InvalidatedProof);
        }
        if !self.validate_grant_certificate(cert, rec, id, authority) {
            return Ok(GrantOutcome::InvalidatedProof);
        }
        if let Some(target) = recheck(id) {
            return Ok(GrantOutcome::Blocked(GrantBlocker::Permission(target)));
        }
        state.0 = RequestStatus::Granted;
        Ok(GrantOutcome::Granted)
    }

    pub(crate) fn defer_object_grant(&mut self, id: RequestId) {
        if id.instance == self.instance
            && let Some(rec) = self.requests.get_mut(id.slot)
        {
            rec.get_mut().object_grant_authorized = false;
        }
    }

    /// Accepts a `Granted` request for execution (`Granted -> Accepted`).
    pub(crate) fn accept(&self, id: RequestId) -> Result<(), Error> {
        self.accept_with_holders(id, 1)
    }

    pub(crate) fn accept_with_holders(&self, id: RequestId, holders: usize) -> Result<(), Error> {
        if id.instance != self.instance {
            return Err(Error::CrossInstance);
        }
        let rec = self
            .requests
            .get(id.slot)
            .ok_or(Error::StaleGeneration)?
            .get();
        if rec.retired {
            return Err(Error::StaleGeneration);
        }
        let mut state = rec.state.lock().map_err(|_| Error::Closed)?;
        if state.0 != RequestStatus::Granted || rec.incoming_head.is_some() {
            return Err(Error::Conflict);
        }
        *state = (RequestStatus::Accepted, holders);
        Ok(())
    }

    /// Checks the execution footprint before attempting grant or physical acquisition.
    pub(crate) fn validate_single_request(
        &self,
        id: RequestId,
        expected: Effect,
    ) -> Result<(), Error> {
        if id.instance != self.instance {
            return Err(Error::CrossInstance);
        }
        let (status, unresolved) = {
            let rec = self
                .requests
                .get(id.slot)
                .ok_or(Error::StaleGeneration)?
                .get();
            if rec.retired {
                return Err(Error::StaleGeneration);
            }
            if rec.effect_count != 1 || rec.effects[0].map(|b| b.effect) != Some(expected) {
                return Err(Error::Conflict);
            }
            (rec.status(), rec.incoming_head.is_some())
        };
        if unresolved || !matches!(status, RequestStatus::Pending | RequestStatus::Granted) {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    /// Releases one active holder of an `Accepted` request. When the final holder
    /// drops, commits `outcome` (releasing all effects and notifying dependents),
    /// and optionally retires the record immediately.
    #[cfg(test)]
    pub(crate) fn release_one_holder(
        &mut self,
        root: &PageRoot,
        id: RequestId,
        outcome: Result<(), Error>,
        retire_when_done: bool,
    ) -> Result<Option<Result<(), Error>>, Error> {
        self.release_holder_reconciling(root, id, outcome, retire_when_done, |_, _| {})
            .map(|(outcome, _)| outcome)
    }

    pub(crate) fn release_holder_reconciling(
        &mut self,
        root: &PageRoot,
        id: RequestId,
        outcome: Result<(), Error>,
        retire_when_done: bool,
        reconcile: impl FnMut(&Self, SlotKey),
    ) -> Result<(Option<Result<(), Error>>, GrantNotifications), Error> {
        if id.instance != self.instance {
            return Err(Error::CrossInstance);
        }
        let (done, outcome) = {
            let rec = self
                .requests
                .get_mut(id.slot)
                .ok_or(Error::StaleGeneration)?
                .get_mut();
            let (status, active_holders) = rec.state.get_mut().map_err(|_| Error::Closed)?;
            if rec.retired || *status != RequestStatus::Accepted {
                return Err(Error::Conflict);
            }
            if *active_holders == 0 {
                return Err(Error::Conflict);
            }
            if rec.holder_outcome.is_ok() && outcome.is_err() {
                rec.holder_outcome = outcome;
            }
            *active_holders -= 1;
            (*active_holders == 0, rec.holder_outcome)
        };
        let events = if done {
            let events = self.commit_reconciling(root, id, outcome, reconcile)?;
            if retire_when_done {
                self.retire(root, id)?;
            }
            events
        } else {
            GrantNotifications::default()
        };
        Ok((done.then_some(outcome), events))
    }

    /// Commits operation outcome and releases all effect queue claims
    /// (`Accepted -> Committed(outcome)`). Allocates nothing.
    #[cfg(test)]
    pub(crate) fn commit_and_release(
        &mut self,
        root: &PageRoot,
        id: RequestId,
        outcome: Result<(), Error>,
    ) -> Result<(), Error> {
        self.commit_reconciling(root, id, outcome, |_, _| {})
            .map(|_| ())
    }

    pub(crate) fn commit_reconciling(
        &mut self,
        root: &PageRoot,
        id: RequestId,
        outcome: Result<(), Error>,
        mut reconcile: impl FnMut(&Self, SlotKey),
    ) -> Result<GrantNotifications, Error> {
        if id.instance != self.instance {
            return Err(Error::CrossInstance);
        }
        {
            let rec = self
                .requests
                .get_mut(id.slot)
                .ok_or(Error::StaleGeneration)?
                .get_mut();
            if rec.retired {
                return Err(Error::StaleGeneration);
            }
            if rec.status() != RequestStatus::Accepted {
                return Err(Error::Conflict);
            }
            rec.set_status(RequestStatus::Committed(outcome));
        }
        Ok(self.detach_effects_and_notify(root, id.slot, outcome.is_ok(), &mut reconcile))
    }

    /// Cancels a `Pending` or `Granted` (unaccepted) request, releasing its
    /// effect claims and cascade-canceling `required_success` dependents.
    /// Rejects `Accepted` requests (`Error::Conflict`, no forced revoke).
    #[cfg(test)]
    pub(crate) fn cancel(&mut self, root: &PageRoot, id: RequestId) -> Result<(), Error> {
        self.cancel_with_events(root, id, |_, _| {}).map(|_| ())
    }

    pub(crate) fn cancel_with_events(
        &mut self,
        root: &PageRoot,
        id: RequestId,
        mut reconcile: impl FnMut(&Self, SlotKey),
    ) -> Result<GrantNotifications, Error> {
        if id.instance != self.instance {
            return Err(Error::CrossInstance);
        }
        {
            let rec = self
                .requests
                .get_mut(id.slot)
                .ok_or(Error::StaleGeneration)?
                .get_mut();
            if rec.retired {
                return Err(Error::StaleGeneration);
            }
            match rec.status() {
                RequestStatus::Pending | RequestStatus::Granted => {
                    rec.set_status(RequestStatus::Canceled);
                }
                RequestStatus::Accepted => return Err(Error::Conflict),
                RequestStatus::Committed(_) | RequestStatus::Canceled => {
                    return Err(Error::StaleGeneration);
                }
            }
        }
        Ok(self.detach_effects_and_notify(root, id.slot, false, &mut reconcile))
    }

    /// Retires a terminal request whose result is no longer needed, freeing its
    /// `RequestRecord` and `SubNode` metadata.
    pub(crate) fn retire(&mut self, root: &PageRoot, id: RequestId) -> Result<(), Error> {
        if id.instance != self.instance {
            return Err(Error::CrossInstance);
        }
        let status = {
            let rec = self
                .requests
                .get(id.slot)
                .ok_or(Error::StaleGeneration)?
                .get();
            if rec.retired {
                return Err(Error::StaleGeneration);
            }
            rec.status()
        };
        if !status.is_terminal() {
            return Err(Error::Conflict);
        }
        if let Some(mut raw_rec) = self.requests.remove(id.slot) {
            let mut sub = raw_rec.get_mut().subscribers_head.take();
            while let Some(sub_slot) = sub {
                if let Some(raw_sub) = self.sub_nodes.remove(sub_slot) {
                    sub = raw_sub.get().next;
                    raw_sub.drop_and_free(root.backend(), root.ledger());
                } else {
                    break;
                }
            }
            raw_rec.drop_and_free(root.backend(), root.ledger());
        }
        if self.requests.len() == 0 {
            self.teardown_empty_tables(root);
        }
        Ok(())
    }

    fn detach_effects_and_notify(
        &mut self,
        root: &PageRoot,
        req_slot: SlotKey,
        succeeded: bool,
        reconcile: &mut impl FnMut(&Self, SlotKey),
    ) -> GrantNotifications {
        self.bump_structural_revision();
        let mut events = GrantNotifications::default();
        let mut current = Some((req_slot, succeeded));
        let mut worklist: Option<SlotKey> = None;

        while let Some((cur_req, cur_ok)) = current {
            events.record(RequestId {
                instance: self.instance,
                slot: cur_req,
            });
            events.lanes |= *self
                .requests
                .get_mut(cur_req)
                .unwrap()
                .get_mut()
                .blocker_lanes
                .get_mut();
            while let Some(head) = self.requests.get(cur_req).unwrap().get().incoming_head {
                let edge = self.sub_nodes.get_mut(head).unwrap().get_mut();
                edge.resolved = true;
                let edge = *edge;
                self.unlink_incoming(edge);
            }
            let (n_eff, bindings) = {
                let Some(rec_owned) = self.requests.get_mut(cur_req) else {
                    continue;
                };
                let rec = rec_owned.get_mut();
                let n = rec.effect_count;
                let b = rec.effects;
                rec.effect_count = 0;
                rec.effects = [None; MAX_REQ_EFFECTS];
                (n, b)
            };

            for binding in bindings[..n_eff].iter().flatten() {
                let q_slot = binding.queue_node;
                let t_slot = binding.target_slot;
                let is_write_like = !matches!(
                    binding.effect.access,
                    EffectAccess::Read | EffectAccess::ByteRangeRead { .. }
                );
                if let Some(raw_q) = self.queue_nodes.remove(q_slot) {
                    let (prev, next) = (raw_q.get().prev, raw_q.get().next);
                    raw_q.drop_and_free(root.backend(), root.ledger());

                    if let Some(p) = prev
                        && let Some(pq) = self.queue_nodes.get_mut(p)
                    {
                        pq.get_mut().next = next;
                    }
                    if prev.is_none()
                        && let Some(tq) = self.targets.get_mut(t_slot)
                    {
                        tq.get_mut().head = next;
                    }
                    if let Some(n) = next
                        && let Some(nq) = self.queue_nodes.get_mut(n)
                    {
                        nq.get_mut().prev = prev;
                    }
                    if next.is_none()
                        && let Some(tq) = self.targets.get_mut(t_slot)
                    {
                        tq.get_mut().tail = prev;
                    }
                }

                if let Some(tq) = self.targets.get_mut(t_slot) {
                    let tq_mut = tq.get_mut();
                    tq_mut.version = tq_mut.version.saturating_add(1);
                    #[cfg(test)]
                    {
                        tq_mut.dirty_scan = true;
                    }
                    if is_write_like {
                        tq_mut.pending_writers = tq_mut.pending_writers.saturating_sub(1);
                    }
                    if tq_mut.head.is_some() {
                        self.mark_handover(t_slot);
                    } else {
                        self.remove_empty_target(root, t_slot);
                    }
                }
                if let EffectTarget::Object(slot) = binding.effect.target {
                    reconcile(self, slot);
                }
            }

            // Resolve each subscriber edge at most once, pushing cascade
            // cancellations iteratively to avoid stack recursion overflows.
            let mut sub_cursor = self
                .requests
                .get(cur_req)
                .and_then(|r| r.get().subscribers_head);
            while let Some(sub_slot) = sub_cursor {
                let edge = {
                    let Some(sub_owned) = self.sub_nodes.get_mut(sub_slot) else {
                        break;
                    };
                    let sn = sub_owned.get_mut();
                    let edge = *sn;
                    sn.resolved = true;
                    edge
                };
                sub_cursor = edge.next;
                if edge.resolved {
                    continue;
                }
                self.unlink_incoming(edge);
                let succ = self.requests.get_mut(edge.succ).unwrap().get_mut();
                if succ.status().is_terminal() {
                    continue;
                }
                if !cur_ok && edge.required_success {
                    succ.set_status(RequestStatus::Canceled);
                    succ.cascade_next = worklist;
                    worklist = Some(edge.succ);
                    continue;
                }
                if succ.incoming_head.is_none() {
                    #[cfg(test)]
                    {
                        succ.dep_priority = true;
                    }
                    let effects = succ.effects;
                    for binding in effects.iter().flatten() {
                        self.mark_handover(binding.target_slot);
                    }
                }
            }
            current = worklist.and_then(|slot| {
                let rec = self.requests.get_mut(slot)?.get_mut();
                worklist = rec.cascade_next.take();
                Some((slot, false))
            });
        }

        #[cfg(test)]
        self.service_handover(&mut WorkBudget::new(MAX_WORK_STEPS), &mut events);
        events
    }

    fn enqueue_handover(&self, slot: SlotKey) {
        self.schedule_handover(slot, false);
    }

    fn schedule_handover(&self, slot: SlotKey, invalidate: bool) {
        let mut queue = self.handover.lock().unwrap();
        let target = self.targets.get(slot).unwrap().get();
        let mut state = target.handover.lock().unwrap();
        if invalidate && !matches!(*state, HandoverState::Claimed { .. }) {
            *target.handover_retry.lock().unwrap() = None;
        }
        match &mut *state {
            HandoverState::Queued(_) => {}
            HandoverState::Claimed { dirty, .. } => {
                *dirty = true;
            }
            HandoverState::Clean => self.link_handover(&mut queue, slot, &mut state),
        }
    }

    fn link_handover(&self, queue: &mut HandoverQueue, slot: SlotKey, state: &mut HandoverState) {
        *state = HandoverState::Queued(HandoverLinks {
            prev: queue.tail,
            next: None,
        });
        if let Some(tail) = queue.tail {
            self.targets
                .get(tail)
                .unwrap()
                .get()
                .handover
                .lock()
                .unwrap()
                .links_mut()
                .next = Some(slot);
        } else {
            queue.head = Some(slot);
        }
        queue.tail = Some(slot);
        queue.len += 1;
    }

    fn unlink_handover(&self, queue: &mut HandoverQueue, slot: SlotKey) {
        let Some(target) = self.targets.get(slot) else {
            return;
        };
        let mut state = target.get().handover.lock().unwrap();
        if !matches!(*state, HandoverState::Queued(_)) {
            return;
        }
        let HandoverState::Queued(links) = std::mem::take(&mut *state) else {
            unreachable!();
        };
        queue.len -= 1;
        if let Some(prev) = links.prev {
            self.targets
                .get(prev)
                .unwrap()
                .get()
                .handover
                .lock()
                .unwrap()
                .links_mut()
                .next = links.next;
        } else {
            queue.head = links.next;
        }
        if let Some(next) = links.next {
            self.targets
                .get(next)
                .unwrap()
                .get()
                .handover
                .lock()
                .unwrap()
                .links_mut()
                .prev = links.prev;
        } else {
            queue.tail = links.prev;
        }
    }

    #[cfg(test)]
    fn pop_inline_handover(&mut self) -> Option<SlotKey> {
        let mut queue = self.handover.lock().unwrap();
        let target = queue.head?;
        self.unlink_handover(&mut queue, target);
        Some(target)
    }

    fn claim_handover<'a>(&'a self, wake_scanner: &'a dyn Fn()) -> Option<SchedulingClaim<'a>> {
        let mut fifo = self.handover.lock().unwrap();
        let target = fifo.head?;
        self.unlink_handover(&mut fifo, target);
        // Saturation is safe: the scoped, non-copy claim cannot outlive
        // the registry borrow or allow another owner of the same target.
        fifo.generation = fifo.generation.saturating_add(1);
        let generation = fifo.generation;
        let queue = self.targets.get(target).unwrap().get();
        *queue.handover.lock().unwrap() = HandoverState::Claimed {
            generation,
            dirty: false,
        };
        Some(SchedulingClaim {
            registry: self,
            target,
            generation,
            wake_scanner,
            continuation: None,
        })
    }

    fn mark_handover(&self, slot: SlotKey) {
        self.schedule_handover(slot, true);
    }

    pub(crate) fn mark_request_handover(&self, id: RequestId) {
        let effects = self.requests.get(id.slot).unwrap().get().effects;
        for binding in effects.into_iter().flatten() {
            self.mark_handover(binding.target_slot);
        }
    }

    #[cfg(test)]
    fn service_handover(
        &mut self,
        budget: &mut WorkBudget,
        notifications: &mut GrantNotifications,
    ) -> usize {
        let mut granted = 0;
        let initial = self.handover.get_mut().unwrap().len;
        for _ in 0..initial {
            // Keep one unit for predecessor progress after discovery. With a
            // one-unit chunk, the resumable inline cursor handles discovery.
            if budget.remaining() < 2 {
                break;
            }
            let Some(target) = self.pop_inline_handover() else {
                break;
            };
            budget.try_consume(1);
            let queue = self.targets.get(target).unwrap().get();
            if queue.handover_retry.lock().unwrap().is_some() {
                self.enqueue_handover(target);
                continue;
            }
            let Some(node) = queue.head else {
                continue;
            };
            let id = RequestId {
                instance: self.instance,
                slot: self.queue_nodes.get(node).unwrap().get().request,
            };
            if self.status(id) != Ok(RequestStatus::Pending) {
                continue;
            }
            match self.try_grant_budgeted(id, false, budget) {
                Ok(GrantOutcome::Granted) => {
                    notifications.record(id);
                    granted += 1;
                }
                Ok(
                    GrantOutcome::BudgetExhausted
                    | GrantOutcome::Blocked(GrantBlocker::CachedPermission),
                ) => {
                    self.enqueue_handover(target);
                }
                _ => {}
            }
        }
        granted
    }

    fn remove_empty_target(&mut self, root: &PageRoot, t_slot: SlotKey) {
        self.unlink_handover(&mut self.handover.lock().unwrap(), t_slot);
        let Some(raw_tq) = self.targets.remove(t_slot) else {
            return;
        };
        let target = raw_tq.get().target;
        let next_in_bucket = raw_tq.get().next_in_bucket;
        raw_tq.drop_and_free(root.backend(), root.ledger());

        let bucket_idx = target.bucket();
        let Some(buckets_owned) = self.buckets.as_mut() else {
            return;
        };
        let mut cur = &mut buckets_owned.get_mut().buckets[bucket_idx];
        while let Some(slot) = *cur {
            if slot == t_slot {
                *cur = next_in_bucket;
                break;
            }
            if let Some(tq) = self.targets.get_mut(slot) {
                cur = &mut tq.get_mut().next_in_bucket;
            } else {
                break;
            }
        }
    }

    fn teardown_empty_tables(&mut self, root: &PageRoot) {
        if self.requests.len() == 0 {
            self.requests.teardown(root);
        }
        if self.queue_nodes.len() == 0 {
            self.queue_nodes.teardown(root);
        }
        if self.sub_nodes.len() == 0 {
            self.sub_nodes.teardown(root);
        }
        if self.targets.len() == 0 {
            self.targets.teardown(root);
            if let Some(b) = self.buckets.take() {
                b.drop_and_free(root.backend(), root.ledger());
            }
        }
    }

    pub(crate) fn has_live_requests(&self) -> bool {
        // Short-circuit existence (F08); exact counting stays in
        // `live_request_count` for diagnostics.
        self.requests
            .any(&mut |_, rec| !rec.get().status().is_terminal())
    }

    /// Exact number of non-terminal (pending/granted/accepted) requests.
    /// Terminal-but-not-retired requests are not live.
    pub(crate) fn live_request_count(&self) -> usize {
        let mut count = 0usize;
        self.requests.for_each(&mut |_, rec| {
            if !rec.get().status().is_terminal() {
                count += 1;
            }
        });
        count
    }

    pub(crate) fn has_live_for_target(&self, target: EffectTarget) -> bool {
        let Some(t_slot) = self.find_target(target) else {
            return false;
        };
        let mut cur = self.targets.get(t_slot).and_then(|tq| tq.get().head);
        while let Some(q_slot) = cur {
            let Some(qn) = self.queue_nodes.get(q_slot).map(|q| q.get()) else {
                break;
            };
            if let Some(rec) = self.requests.get(qn.request)
                && !rec.get().status().is_terminal()
            {
                return true;
            }
            cur = qn.next;
        }
        false
    }

    pub(crate) fn current_thread_batch_holds(&self, target: EffectTarget) -> bool {
        let mut cursor = self
            .find_target(target)
            .and_then(|key| self.targets.get(key))
            .and_then(|queue| queue.get().head);
        while let Some(key) = cursor {
            let node = self
                .queue_nodes
                .get(key)
                .expect("linked effect exists")
                .get();
            if crate::reentrancy::holds_batch(RequestId {
                instance: self.instance,
                slot: node.request,
            }) {
                return true;
            }
            cursor = node.next;
        }
        false
    }

    pub(crate) fn pending_object_writers(&self, slot: SlotKey) -> usize {
        let mut cursor = self
            .find_target(EffectTarget::Object(slot))
            .and_then(|key| self.targets.get(key))
            .and_then(|target| target.get().head);
        let mut count = 0usize;
        while let Some(key) = cursor {
            let node = self
                .queue_nodes
                .get(key)
                .expect("linked effect exists")
                .get();
            if !matches!(
                node.effect.access,
                EffectAccess::Read | EffectAccess::ByteRangeRead { .. }
            ) && self.requests.get(node.request).is_some_and(|request| {
                matches!(
                    request.get().status(),
                    RequestStatus::Pending | RequestStatus::Granted
                )
            }) {
                count += 1;
            }
            cursor = node.next;
        }
        count
    }

    #[cfg(test)]
    pub(crate) fn authorize_ready_objects(&mut self, available: impl Fn(SlotKey, bool) -> bool) {
        self.requests.for_each_mut(&mut |_, owned| {
            let rec = owned.get_mut();
            if rec.status() != RequestStatus::Pending {
                return;
            }
            rec.object_grant_authorized =
                rec.effects[..rec.effect_count]
                    .iter()
                    .flatten()
                    .all(|binding| match binding.effect.target {
                        EffectTarget::Object(slot) => available(
                            slot,
                            !matches!(
                                binding.effect.access,
                                EffectAccess::Read | EffectAccess::ByteRangeRead { .. }
                            ),
                        ),
                        _ => true,
                    });
        });
    }

    pub(crate) fn scan_worker_chunk(
        &self,
        cursor: &mut ScanCursor,
        budget: usize,
        available: impl Fn(SlotKey, bool) -> bool,
        notifications: &mut GrantNotifications,
        wake_scanner: &dyn Fn(),
    ) -> (usize, bool) {
        if budget == 0 {
            return (0, true);
        }
        #[cfg(not(test))]
        let _ = cursor;
        #[cfg(test)]
        let limit = *cursor
            .limit
            .get_or_insert_with(|| self.requests.scan_limit());
        let mut work = WorkBudget::new(budget);
        let mut granted = 0;
        let authorized = |candidate| self.physical_blocker(candidate, &available);
        loop {
            if work.remaining() == 0 {
                let queued = self.handover.lock().unwrap().head.is_some();
                #[cfg(not(test))]
                return (granted, queued);
                #[cfg(test)]
                return (granted, queued || !cursor.regular || cursor.index < limit);
            }
            if let Some(mut scheduling) = self.claim_handover(wake_scanner) {
                let target = scheduling.target;
                let queue = self.targets.get(target).unwrap().get();
                let saved = queue.handover_retry.lock().unwrap().take().filter(|saved| {
                    saved.version == queue.version && self.queue_nodes.get(saved.node).is_some()
                });
                let Some(node) = saved.as_ref().map(|entry| entry.node).or(queue.head) else {
                    work.try_consume(1);
                    continue;
                };
                let entry = self.queue_nodes.get(node).unwrap().get();
                let id = RequestId {
                    instance: self.instance,
                    slot: entry.request,
                };
                let mut credit = match saved.and_then(|entry| entry.proof) {
                    Some(proof) if proof.request == id => proof.setup_credit,
                    _ => {
                        work.try_consume(1);
                        0
                    }
                };
                let continuation = |node, credit: Option<usize>| {
                    Some(HandoverCursor {
                        version: queue.version,
                        node,
                        proof: credit.map(|setup_credit| ScanProof {
                            request: id,
                            setup_credit,
                        }),
                    })
                };
                let record = self.requests.get(id.slot).unwrap().get();
                if record.status() != RequestStatus::Pending || record.incoming_head.is_some() {
                    if let Some(next) = entry.next {
                        scheduling.continuation = continuation(next, None);
                    }
                    continue;
                }
                // Amortized setup: one discovery unit covers the first claim;
                // the remaining credit covers claims and three per-effect
                // reads (physical authorization, saturation check, and
                // saved-prefix validation). Queue-node walks are charged
                // separately per node inside the grant attempt.
                let setup_cost = 4 * record.effect_count - 1;
                let paid = (setup_cost - credit).min(work.remaining());
                work.try_consume(paid);
                credit += paid;
                if credit < setup_cost || (!record.fast_bypass && work.remaining() == 0) {
                    scheduling.continuation = continuation(node, Some(credit));
                    continue;
                }
                match self.local_grant(
                    id,
                    authorized,
                    GrantMode::Publish,
                    CombinePolicy::ScanPrepaid(Some(&scheduling)),
                    &mut work,
                    wake_scanner,
                ) {
                    Ok(GrantOutcome::Granted) => {
                        notifications.record(id);
                        granted += 1;
                        if let Some(next) = entry.next {
                            scheduling.continuation = continuation(next, None);
                        }
                    }
                    Ok(GrantOutcome::BudgetExhausted | GrantOutcome::RetryClaims) => {
                        scheduling.continuation = continuation(node, Some(0));
                    }
                    _ => {
                        if let Some(next) = entry.next {
                            scheduling.continuation = continuation(next, None);
                        }
                    }
                }
                continue;
            }
            #[cfg(not(test))]
            return (granted, false);
            #[cfg(test)]
            {
                if cursor.index >= limit {
                    if cursor.regular {
                        return (granted, false);
                    }
                    cursor.regular = true;
                    cursor.index = 0;
                }
                if limit == 0 {
                    return (granted, false);
                }
                let slot = self.requests.key_at(cursor.index);
                let retry = cursor.retry.is_some() && cursor.retry == slot;
                if !retry && !work.try_consume(1) {
                    return (granted, true);
                }
                if !retry {
                    cursor.setup_credit = 0;
                }
                cursor.retry = None;
                cursor.index += 1;
                let Some(slot) = slot else { continue };
                let record = self.requests.get(slot).unwrap().get();
                if record.status() != RequestStatus::Pending
                    || record.incoming_head.is_some()
                    || record.dep_priority == cursor.regular
                {
                    continue;
                }
                let id = RequestId {
                    instance: self.instance,
                    slot,
                };
                // Prepay claims and authorization across small chunks.
                // Leave one unit for predecessor progress on a resumed attempt.
                let setup_cost = 4 * record.effect_count - 1;
                let needed = setup_cost.saturating_sub(cursor.setup_credit);
                let paid = needed.min(work.remaining());
                let _ = work.try_consume(paid);
                cursor.setup_credit += paid;
                if cursor.setup_credit < setup_cost
                    || (!record.fast_bypass && work.remaining() == 0)
                {
                    cursor.index -= 1;
                    cursor.retry = Some(slot);
                    return (granted, true);
                }
                let outcome = self.local_grant(
                    id,
                    authorized,
                    GrantMode::Publish,
                    CombinePolicy::ScanPrepaid(None),
                    &mut work,
                    wake_scanner,
                );
                cursor.setup_credit = 0;
                match outcome {
                    Ok(GrantOutcome::Granted) => {
                        notifications.record(id);
                        granted += 1;
                    }
                    Ok(GrantOutcome::BudgetExhausted | GrantOutcome::RetryClaims) => {
                        cursor.index -= 1;
                        cursor.retry = Some(slot);
                        return (granted, true);
                    }
                    _ => {}
                }
            }
        }
    }

    /// Scans all `Pending` requests in priority-then-slot order and transitions
    /// any eligible request whose dependencies resolved and queue predecessors do not
    /// conflict into `Granted`. Returns how many requests transitioned. Zero allocation.
    #[cfg(test)]
    pub(crate) fn advance_grants(&mut self) -> usize {
        self.inline_scan = ScanCursor::default();
        self.scan_pending_with_versions(usize::MAX)
    }

    /// returns whether registration proved immediate scan-bypass eligibility.
    #[cfg(test)]
    pub(crate) fn is_fast_bypass_eligible(&self, id: RequestId) -> bool {
        id.instance == self.instance
            && self
                .requests
                .get(id.slot)
                .is_some_and(|r| !r.get().retired && r.get().fast_bypass)
    }

    #[cfg(test)]
    pub(crate) fn bump_target_version_for_test(&mut self, target: EffectTarget) {
        if let Some(slot) = self.find_target(target)
            && let Some(tq) = self.targets.get_mut(slot)
        {
            let tq = tq.get_mut();
            tq.version = tq.version.saturating_add(1);
            tq.dirty_scan = true;
        }
    }

    ///
    /// Post-registration conditional scanner + bounded cooperative helping with
    /// local version validation and dependency-resolved priority.
    #[cfg(test)]
    pub(crate) fn scan_pending_with_versions(&mut self, budget: usize) -> usize {
        if budget == 0 {
            return 0;
        }
        let mut work = WorkBudget::new(budget);
        let mut granted = self.service_handover(&mut work, &mut GrantNotifications::default());
        let mut cursor = std::mem::take(&mut self.inline_scan);
        let limit = *cursor
            .limit
            .get_or_insert_with(|| self.requests.scan_limit());
        for _ in 0..budget {
            if cursor.index >= limit {
                if cursor.regular || limit == 0 {
                    return granted;
                }
                cursor.regular = true;
                cursor.index = 0;
            }
            let slot = self.requests.key_at(cursor.index);
            let retry = cursor.retry.is_some() && cursor.retry == slot;
            if !retry && !work.try_consume(1) {
                break;
            }
            if !retry {
                cursor.setup_credit = 0;
            }
            cursor.retry = None;
            cursor.index += 1;
            if let Some(slot) = slot
                && self.requests.get(slot).unwrap().get().dep_priority != cursor.regular
            {
                let rec = self.requests.get(slot).unwrap().get();
                if rec.status() != RequestStatus::Pending {
                    continue;
                }
                // Claims cannot carry across turns. Prepay before touching the group.
                let setup = rec.effect_count;
                let paid = (setup - cursor.setup_credit).min(work.remaining());
                work.try_consume(paid);
                cursor.setup_credit += paid;
                if cursor.setup_credit < setup
                    || ((!rec.fast_bypass || rec.incoming_head.is_some()) && work.remaining() == 0)
                {
                    cursor.index -= 1;
                    cursor.retry = Some(slot);
                    break;
                }
                cursor.setup_credit = 0;
                match self.scan_one_budgeted(slot, &mut work) {
                    GrantOutcome::Granted => {
                        granted += 1;
                    }
                    GrantOutcome::BudgetExhausted => {
                        cursor.index -= 1;
                        cursor.retry = Some(slot);
                        break;
                    }
                    _ => {}
                }
            }
        }
        if !cursor.regular || cursor.index < limit {
            self.inline_scan = cursor;
        }
        granted
    }

    #[cfg(test)]
    fn scan_one_with_version_check(&mut self, req_slot: SlotKey) -> bool {
        let mut budget = WorkBudget::new(MAX_WORK_STEPS);
        let count = self.requests.get(req_slot).unwrap().get().effect_count;
        budget.try_consume(count);
        self.scan_one_budgeted(req_slot, &mut budget) == GrantOutcome::Granted
    }

    #[cfg(test)]
    fn scan_one_budgeted(&mut self, req_slot: SlotKey, budget: &mut WorkBudget) -> GrantOutcome {
        // Snapshot target versions (read-set validation).
        let (n_eff, snap) = {
            let Some(r) = self.requests.get(req_slot).map(|x| x.get()) else {
                return GrantOutcome::InvalidatedProof;
            };
            if r.retired || r.status() != RequestStatus::Pending {
                return GrantOutcome::Blocked(GrantBlocker::Status);
            }
            if let Some(outcome) = self.dependency_blocker(r, budget) {
                return outcome;
            }
            let mut arr = [(
                SlotKey {
                    index: 0,
                    generation: 1,
                },
                0u64,
            ); MAX_REQ_EFFECTS];
            for (i, b_opt) in r.effects[..r.effect_count].iter().enumerate() {
                if let Some(b) = b_opt
                    && let Some(tq) = self.targets.get(b.target_slot)
                {
                    arr[i] = (b.target_slot, tq.get().version);
                }
            }
            (r.effect_count, arr)
        };

        #[cfg(test)]
        BEFORE_SCAN_PUBLISH.with(|hook| {
            if let Some(run) = hook.take() {
                run(self);
            }
        });

        // Reject changes to the snapshot. Saturated versions cannot certify a
        // prefix; the exclusive grant below checks the queue from scratch.
        let still_pending = self.requests.get(req_slot).is_some_and(|r| {
            let r = r.get();
            !r.retired && r.status() == RequestStatus::Pending && r.incoming_head.is_none()
        });
        if !still_pending
            || snap[..n_eff].iter().any(|&(t_slot, version)| {
                self.targets
                    .get(t_slot)
                    .is_none_or(|t| t.get().version != version)
            })
        {
            return GrantOutcome::InvalidatedProof;
        }

        let id = RequestId {
            instance: self.instance,
            slot: req_slot,
        };
        // Exclusive registry access already excludes overlapping claim guards.
        match self.grant_with_stabilization(
            id,
            false,
            false,
            budget,
            &|_| None,
            &PublicationAuthority::none(),
        ) {
            Ok(GrantOutcome::Granted) => {}
            Ok(outcome) => return outcome,
            Err(_) => return GrantOutcome::InvalidatedProof,
        }
        // Confirm no version invalidation occurred and clear `dirty_scan` only
        // if queue versions still match snapshot.
        for &(t_slot, v) in &snap[..n_eff] {
            if let Some(tq) = self.targets.get_mut(t_slot) {
                let tq_mut = tq.get_mut();
                // An exhausted version cannot prove the read set unchanged.
                if v != u64::MAX && tq_mut.version == v && tq_mut.head.is_some() {
                    tq_mut.dirty_scan = false;
                }
            }
        }
        if let Some(r) = self.requests.get_mut(req_slot) {
            r.get_mut().dep_priority = false;
        }
        GrantOutcome::Granted
    }

    /// bounded metadata-only cooperative helping.
    #[cfg(test)]
    fn help_pending(&mut self, budget: usize) -> usize {
        self.scan_pending_with_versions(budget)
    }

    #[cfg(test)]
    pub(crate) fn add_dependency(
        &mut self,
        root: &PageRoot,
        pred: RequestId,
        succ: RequestId,
        required_success: bool,
    ) -> Result<(), Error> {
        match self.add_dependency_reconciling(root, pred, succ, required_success, |_, _| {})? {
            DependencyOutcome::Canceled(_) => Err(Error::DependencyFailed),
            DependencyOutcome::Inserted | DependencyOutcome::NoOp => Ok(()),
        }
    }

    /// Adds an explicit dependency edge `pred -> succ` checking for late
    /// accepted/terminal mutations, duplicate edges, and transitive
    /// semantic + queue-ordering cycles via bounded visited DFS (`Error::CycleDetected`).
    /// If `succ` is currently `Granted` (unaccepted), executes the grant
    /// invalidation protocol cleanly (`Granted -> Pending`, bumping target versions).
    /// Returns `DependencyOutcome::Canceled` with cancellation events if
    /// an already failed required predecessor cancels `succ`,
    /// `DependencyOutcome::Inserted` when a new edge was linked, and
    /// `DependencyOutcome::NoOp` when the predecessor was already
    /// terminal and no edge was created (G01: callers must not publish
    /// proof invalidation for a no-op).
    pub(crate) fn add_dependency_reconciling(
        &mut self,
        root: &PageRoot,
        pred: RequestId,
        succ: RequestId,
        required_success: bool,
        reconcile: impl FnMut(&Self, SlotKey),
    ) -> Result<DependencyOutcome, Error> {
        if pred.instance != self.instance || succ.instance != self.instance {
            return Err(Error::CrossInstance);
        }
        if pred.slot == succ.slot {
            return Err(Error::CycleDetected);
        }
        let pred_status = {
            let r = self
                .requests
                .get(pred.slot)
                .ok_or(Error::StaleGeneration)?
                .get();
            if r.retired {
                return Err(Error::StaleGeneration);
            }
            r.status()
        };
        let succ_status = {
            let r = self
                .requests
                .get(succ.slot)
                .ok_or(Error::StaleGeneration)?
                .get();
            if r.retired {
                return Err(Error::StaleGeneration);
            }
            r.status()
        };

        // Accepted, Committed, or Canceled successors may NEVER acquire new dependencies.
        if matches!(
            succ_status,
            RequestStatus::Accepted | RequestStatus::Committed(_) | RequestStatus::Canceled
        ) {
            return Err(Error::Conflict);
        }

        // Reject duplicate edges before publishing either link.
        {
            let mut sub_cur = self.requests.get(pred.slot).unwrap().get().subscribers_head;
            while let Some(sub_slot) = sub_cur {
                let Some(sn) = self.sub_nodes.get(sub_slot).map(|x| x.get()) else {
                    break;
                };
                if sn.succ == succ.slot {
                    return Err(Error::LayoutInvalid {
                        detail: "duplicate request dependency",
                    });
                }
                sub_cur = sn.next;
            }
        }

        // Combined semantic + queue-ordering cycle check:
        // If `pred` is reachable from `succ` via ANY mix of unresolved semantic edges
        // (`succ ->* u`) and conflicting queue-ordering precedence (`u` blocks `v`),
        // adding `pred -> succ` creates a deadlock cycle.
        const MAX_DFS: usize = 128;
        let mut stack: [Option<SlotKey>; MAX_DFS] = [None; MAX_DFS];
        let mut visited: [Option<SlotKey>; MAX_DFS] = [None; MAX_DFS];
        let mut sp = 0usize;
        let mut n_vis = 0usize;
        stack[sp] = Some(succ.slot);
        sp += 1;
        while sp > 0 {
            sp -= 1;
            let cur = stack[sp].expect("stack slot");
            if cur == pred.slot {
                return Err(Error::CycleDetected);
            }
            if visited[..n_vis].contains(&Some(cur)) {
                continue;
            }
            if n_vis >= MAX_DFS {
                return Err(Error::LimitExceeded {
                    requested: n_vis + 1,
                    available: MAX_DFS,
                });
            }
            visited[n_vis] = Some(cur);
            n_vis += 1;

            let Some(rec_ref) = self.requests.get(cur) else {
                continue;
            };
            let rec = rec_ref.get();
            // 1. Outgoing semantic subscriber edges.
            let mut sub = rec.subscribers_head;
            while let Some(sub_slot) = sub {
                if let Some(sn) = self.sub_nodes.get(sub_slot).map(|x| x.get()) {
                    if !sn.resolved && !visited[..n_vis].contains(&Some(sn.succ)) {
                        if sp >= MAX_DFS {
                            return Err(Error::LimitExceeded {
                                requested: sp + 1,
                                available: MAX_DFS,
                            });
                        }
                        stack[sp] = Some(sn.succ);
                        sp += 1;
                    }
                    sub = sn.next;
                } else {
                    break;
                }
            }
            // 2. Outgoing conflicting queue-ordering edges (`cur` precedes `later`).
            if !rec.status().is_terminal() {
                for binding in rec.effects[..rec.effect_count].iter().flatten() {
                    let mut q_cur = self
                        .queue_nodes
                        .get(binding.queue_node)
                        .and_then(|q| q.get().next);
                    while let Some(q_slot) = q_cur {
                        let Some(qn) = self.queue_nodes.get(q_slot).map(|q| q.get()) else {
                            break;
                        };
                        let later_active = self
                            .requests
                            .get(qn.request)
                            .is_some_and(|r| !r.get().retired && !r.get().status().is_terminal());
                        if later_active
                            && qn.request != cur
                            && binding.effect.conflicts(&qn.effect)
                            && !visited[..n_vis].contains(&Some(qn.request))
                        {
                            if sp >= MAX_DFS {
                                return Err(Error::LimitExceeded {
                                    requested: sp + 1,
                                    available: MAX_DFS,
                                });
                            }
                            stack[sp] = Some(qn.request);
                            sp += 1;
                        }
                        q_cur = qn.next;
                    }
                }
            }
        }

        match pred_status {
            RequestStatus::Committed(Ok(())) => Ok(DependencyOutcome::NoOp),
            RequestStatus::Committed(Err(_)) | RequestStatus::Canceled => {
                if required_success {
                    self.cancel_with_events(root, succ, reconcile)
                        .map(DependencyOutcome::Canceled)
                } else {
                    Ok(DependencyOutcome::NoOp)
                }
            }
            RequestStatus::Pending | RequestStatus::Granted | RequestStatus::Accepted => {
                let mut staged_subs = self.sub_nodes.prepare(root, 1)?;
                let staged_sub = StagedRawOwned::allocate(
                    root,
                    SubNode {
                        pred: pred.slot,
                        succ: succ.slot,
                        required_success,
                        resolved: false,
                        incoming_prev: None,
                        incoming_next: None,
                        next: self
                            .requests
                            .get(pred.slot)
                            .expect("pred exists")
                            .get()
                            .subscribers_head,
                    },
                )
                .map_err(|(e, _)| e)?;
                let sub_slot = self
                    .sub_nodes
                    .commit_one(&mut staged_subs, staged_sub.commit());
                self.link_incoming(succ.slot, sub_slot);
                self.bump_structural_revision();
                self.requests
                    .get_mut(pred.slot)
                    .expect("pred exists")
                    .get_mut()
                    .subscribers_head = Some(sub_slot);
                let (n_eff, bindings) = {
                    let succ_mut = self
                        .requests
                        .get_mut(succ.slot)
                        .expect("succ exists")
                        .get_mut();
                    succ_mut.fast_bypass = false;
                    // Grant invalidation protocol: if unaccepted `Granted`,
                    // demote back to `Pending` before any `Accepted` transition.
                    if succ_mut.status() == RequestStatus::Granted {
                        succ_mut.set_status(RequestStatus::Pending);
                    }
                    (succ_mut.effect_count, succ_mut.effects)
                };
                for b in bindings[..n_eff].iter().flatten() {
                    if let Some(tq) = self.targets.get_mut(b.target_slot) {
                        let tq_mut = tq.get_mut();
                        tq_mut.version = tq_mut.version.saturating_add(1);
                        #[cfg(test)]
                        {
                            tq_mut.dirty_scan = true;
                        }
                        self.mark_handover(b.target_slot);
                    }
                }
                Ok(DependencyOutcome::Inserted)
            }
        }
    }

    pub(crate) fn cancel_all_unaccepted(
        &mut self,
        root: &PageRoot,
        reconcile: &mut impl FnMut(&Self, SlotKey),
    ) -> GrantNotifications {
        let mut events = GrantNotifications::default();
        let mut cursor = 0usize;
        while let Some((idx, slot)) = self.requests.find_next_from(cursor, &|rec| {
            !rec.get().retired
                && matches!(
                    rec.get().status(),
                    RequestStatus::Pending | RequestStatus::Granted
                )
        }) {
            cursor = idx + 1;
            if let Ok(ev) = self.cancel_with_events(
                root,
                RequestId {
                    instance: self.instance,
                    slot,
                },
                &mut *reconcile,
            ) {
                events.lanes |= ev.lanes;
                events.scan_needed |= ev.scan_needed;
            }
        }
        events
    }

    fn bump_structural_revision(&mut self) {
        self.structural_revision = self.structural_revision.saturating_add(1);
    }

    pub(crate) fn retire_all_terminal(&mut self, root: &PageRoot) {
        let mut cursor = 0usize;
        while let Some((idx, slot)) = self.requests.find_next_from(cursor, &|rec| {
            !rec.get().retired && rec.get().status().is_terminal()
        }) {
            cursor = idx + 1;
            let _ = self.retire(
                root,
                RequestId {
                    instance: self.instance,
                    slot,
                },
            );
        }
    }

    pub(crate) fn teardown(&mut self, root: &PageRoot) {
        *self.handover.get_mut().unwrap() = HandoverQueue::default();
        self.queue_nodes
            .teardown_with(root, |n| n.drop_and_free(root.backend(), root.ledger()));
        self.sub_nodes
            .teardown_with(root, |n| n.drop_and_free(root.backend(), root.ledger()));
        self.targets
            .teardown_with(root, |n| n.drop_and_free(root.backend(), root.ledger()));
        self.requests
            .teardown_with(root, |n| n.drop_and_free(root.backend(), root.ledger()));
        if let Some(b) = self.buckets.take() {
            b.drop_and_free(root.backend(), root.ledger());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::identity::Instance;

    #[test]
    fn worker_services_dependency_handover_before_resuming_registry_pass() {
        let root = PageRoot::new(256 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let read = |index| Effect {
            target: EffectTarget::Object(SlotKey {
                index,
                generation: 1,
            }),
            access: EffectAccess::Read,
        };
        let unrelated = coord.register(&root, &[read(0)], &[]).unwrap();
        let pred = coord.register(&root, &[read(1)], &[]).unwrap();
        let succ = coord
            .register(
                &root,
                &[read(2)],
                &[DepSpec {
                    pred,
                    required_success: false,
                }],
            )
            .unwrap();
        coord.defer_object_grant(succ);
        coord.cancel(&root, pred).unwrap();
        let mut cursor = ScanCursor {
            regular: true,
            ..ScanCursor::default()
        };
        let mut notifications = GrantNotifications::default();
        assert_eq!(
            coord
                .scan_worker_chunk(&mut cursor, 5, |_, _| true, &mut notifications, &|| {})
                .0,
            1
        );
        assert_eq!(coord.status(succ), Ok(RequestStatus::Granted));
        assert_eq!(coord.status(unrelated), Ok(RequestStatus::Pending));
        for id in [unrelated, succ] {
            coord.cancel(&root, id).unwrap();
        }
        for id in [unrelated, pred, succ] {
            coord.retire(&root, id).unwrap();
        }
    }

    #[test]
    fn deferred_registration_is_visible_after_registry_pass_ends() {
        let root = PageRoot::new(256 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let mut cursor = ScanCursor::default();
        let mut notifications = GrantNotifications::default();
        assert_eq!(
            coord.scan_worker_chunk(&mut cursor, 8, |_, _| true, &mut notifications, &|| {}),
            (0, false)
        );
        let id = coord
            .register(
                &root,
                &[Effect {
                    target: EffectTarget::Object(SlotKey {
                        index: 0,
                        generation: 1,
                    }),
                    access: EffectAccess::Read,
                }],
                &[],
            )
            .unwrap();
        coord.defer_object_grant(id);
        coord.mark_request_handover(id);
        assert_eq!(
            coord.scan_worker_chunk(&mut cursor, 8, |_, _| true, &mut notifications, &|| {}),
            (1, false)
        );
        assert_eq!(coord.status(id), Ok(RequestStatus::Granted));
        coord.cancel(&root, id).unwrap();
        coord.retire(&root, id).unwrap();
    }

    #[test]
    fn worker_handover_reaches_read_behind_blocked_target_head() {
        let root = PageRoot::new(256 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let read = |index| Effect {
            target: EffectTarget::Object(SlotKey {
                index,
                generation: 1,
            }),
            access: EffectAccess::Read,
        };
        let pred = coord.register(&root, &[read(0)], &[]).unwrap();
        let head = coord.register(&root, &[read(1), read(2)], &[]).unwrap();
        let ready = coord.register(&root, &[read(1)], &[]).unwrap();
        coord.defer_object_grant(head);
        coord.defer_object_grant(ready);
        let target = coord.find_target(read(1).target).unwrap();
        coord.enqueue_handover(target);
        let mut cursor = ScanCursor {
            regular: true,
            limit: Some(0),
            ..ScanCursor::default()
        };
        for _ in 0..12 {
            if !coord
                .scan_worker_chunk(
                    &mut cursor,
                    1,
                    |slot, _| slot.index != 2,
                    &mut GrantNotifications::default(),
                    &|| {},
                )
                .1
            {
                break;
            }
        }
        assert_eq!(coord.status(head), Ok(RequestStatus::Pending));
        assert_eq!(coord.status(ready), Ok(RequestStatus::Granted));
        for id in [head, ready, pred] {
            coord.cancel(&root, id).unwrap();
            coord.retire(&root, id).unwrap();
        }
    }

    #[test]
    fn worker_handover_setup_survives_replacing_scan_cursor() {
        let root = PageRoot::new(256 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let effect = Effect {
            target: EffectTarget::Object(SlotKey {
                index: 0,
                generation: 1,
            }),
            access: EffectAccess::Read,
        };
        let id = coord.register(&root, &[effect], &[]).unwrap();
        coord.enqueue_handover(coord.find_target(effect.target).unwrap());
        let mut notifications = GrantNotifications::default();
        for _ in 0..5 {
            coord.scan_worker_chunk(
                &mut ScanCursor::default(),
                1,
                |_, _| true,
                &mut notifications,
                &|| {},
            );
        }
        assert_eq!(coord.status(id), Ok(RequestStatus::Granted));
        assert_eq!(notifications.lanes, 1 << id.wait_lane());
        coord.cancel(&root, id).unwrap();
        coord.retire(&root, id).unwrap();
    }

    #[test]
    fn inline_scan_preserves_worker_handover_continuation() {
        let root = PageRoot::new(256 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let effect = Effect {
            target: EffectTarget::Object(SlotKey {
                index: 0,
                generation: 1,
            }),
            access: EffectAccess::Read,
        };
        let head = coord.register(&root, &[effect], &[]).unwrap();
        let next = coord.register(&root, &[effect], &[]).unwrap();
        coord.defer_object_grant(next);
        coord.mark_request_handover(next);
        let mut cursor = ScanCursor {
            regular: true,
            limit: Some(0),
            ..ScanCursor::default()
        };
        let mut notifications = GrantNotifications::default();
        assert_eq!(
            coord.scan_worker_chunk(&mut cursor, 5, |_, _| true, &mut notifications, &|| {}),
            (1, true)
        );
        assert_eq!(coord.scan_pending_with_versions(8), 0);
        assert_eq!(
            coord.scan_worker_chunk(&mut cursor, 5, |_, _| true, &mut notifications, &|| {}),
            (1, false)
        );
        assert_eq!(coord.status(next), Ok(RequestStatus::Granted));
        for id in [head, next] {
            coord.cancel(&root, id).unwrap();
            coord.retire(&root, id).unwrap();
        }
    }

    #[test]
    fn worker_scan_finishes_original_pass_when_registry_grows() {
        let root = PageRoot::new(256 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let read = Effect {
            target: EffectTarget::RootGate,
            access: EffectAccess::Read,
        };
        let first = coord.register(&root, &[read], &[]).unwrap();
        let mut cursor = ScanCursor::default();
        assert_eq!(
            coord.scan_worker_chunk(
                &mut cursor,
                1,
                |_, _| true,
                &mut GrantNotifications::default(),
                &|| {}
            ),
            (0, true)
        );
        let later = coord.register(&root, &[read], &[]).unwrap();
        assert_eq!(
            coord.scan_worker_chunk(
                &mut cursor,
                8,
                |_, _| true,
                &mut GrantNotifications::default(),
                &|| {}
            ),
            (1, false)
        );
        assert_eq!(coord.status(first), Ok(RequestStatus::Granted));
        assert_eq!(coord.status(later), Ok(RequestStatus::Pending));
        let mut next = ScanCursor::default();
        assert_eq!(
            coord.scan_worker_chunk(
                &mut next,
                8,
                |_, _| true,
                &mut GrantNotifications::default(),
                &|| {}
            ),
            (1, false)
        );
        for id in [first, later] {
            coord.cancel(&root, id).unwrap();
            coord.retire(&root, id).unwrap();
        }
    }

    #[test]
    fn scanner_rejects_stale_proof_when_target_changes_before_publication() {
        let root = PageRoot::new(256 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let read = Effect {
            target: EffectTarget::RootGate,
            access: EffectAccess::Read,
        };
        let candidate = coord.register(&root, &[read], &[]).unwrap();
        BEFORE_SCAN_PUBLISH.set(Some(Box::new(move |c| {
            c.bump_target_version_for_test(EffectTarget::RootGate);
        })));
        assert!(!coord.scan_one_with_version_check(candidate.slot));
        assert_eq!(coord.status(candidate), Ok(RequestStatus::Pending));
        coord.cancel(&root, candidate).unwrap();
        coord.retire(&root, candidate).unwrap();
    }

    // Task B certificate negatives: a certificate created under current
    // guards must stop validating after structural-revision changes,
    // target-version changes, target recreation, a late required-success
    // dependency, or claim-fence advancement. Saturated versions take the
    // protected completed-walk path instead of equality.
    #[test]
    fn grant_certificate_rejects_stale_revision_dependency_and_fence() {
        let root = PageRoot::new(256 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let read = Effect {
            target: EffectTarget::RootGate,
            access: EffectAccess::Read,
        };
        let candidate = coord.register(&root, &[read], &[]).unwrap();
        let cert = {
            let rec = coord.requests.get(candidate.slot).unwrap().get();
            coord.grant_certificate(rec, candidate, &PublicationAuthority::none(), true)
        };
        {
            let rec = coord.requests.get(candidate.slot).unwrap().get();
            assert!(coord.validate_grant_certificate(
                &cert,
                rec,
                candidate,
                &PublicationAuthority::none()
            ));
        }
        coord.structural_revision += 1;
        {
            let rec = coord.requests.get(candidate.slot).unwrap().get();
            assert!(!coord.validate_grant_certificate(
                &cert,
                rec,
                candidate,
                &PublicationAuthority::none()
            ));
        }
        coord.structural_revision -= 1;
        coord.bump_target_version_for_test(EffectTarget::RootGate);
        {
            let rec = coord.requests.get(candidate.slot).unwrap().get();
            assert!(!coord.validate_grant_certificate(
                &cert,
                rec,
                candidate,
                &PublicationAuthority::none()
            ));
        }
        let mut recreated = cert;
        recreated.targets[0].0.generation += 1;
        {
            let rec = coord.requests.get(candidate.slot).unwrap().get();
            assert!(!coord.validate_grant_certificate(
                &recreated,
                rec,
                candidate,
                &PublicationAuthority::none()
            ));
        }

        let late = coord.register(&root, &[read], &[]).unwrap();
        let ancestor = coord.register(&root, &[read], &[]).unwrap();
        let late_cert = {
            let rec = coord.requests.get(late.slot).unwrap().get();
            coord.grant_certificate(rec, late, &PublicationAuthority::none(), true)
        };
        coord.add_dependency(&root, ancestor, late, true).unwrap();
        {
            let rec = coord.requests.get(late.slot).unwrap().get();
            assert!(!coord.validate_grant_certificate(
                &late_cert,
                rec,
                late,
                &PublicationAuthority::none()
            ));
        }
        coord.cancel(&root, ancestor).unwrap();
        assert_eq!(coord.status(late), Ok(RequestStatus::Canceled));

        let fenced = coord.register(&root, &[read], &[]).unwrap();
        let slot = coord.find_target(EffectTarget::RootGate).unwrap();
        let wake = || {};
        let wake_ref: &dyn Fn() = &wake;
        let mut claims = {
            let tq = coord.targets.get(slot).unwrap().get();
            let mut guard = tq.leader.lock().unwrap();
            guard.generation += 1;
            let token = ClaimToken {
                target: slot,
                generation: Some(guard.generation),
                owner: fenced,
                role: ClaimRole::Ready,
            };
            guard.owner = Some(token);
            [Some(TargetClaim {
                token,
                guard: Some(guard),
                registry: &coord,
                wake_scanner: wake_ref,
            })]
        };
        let authority = PublicationAuthority {
            claims: &claims,
            scheduling: None,
        };
        let fence_cert = {
            let rec = coord.requests.get(fenced.slot).unwrap().get();
            coord.grant_certificate(rec, fenced, &authority, true)
        };
        {
            let rec = coord.requests.get(fenced.slot).unwrap().get();
            assert!(coord.validate_grant_certificate(&fence_cert, rec, fenced, &authority));
        }
        claims[0]
            .as_mut()
            .unwrap()
            .guard
            .as_mut()
            .unwrap()
            .generation += 1;
        let authority = PublicationAuthority {
            claims: &claims,
            scheduling: None,
        };
        {
            let rec = coord.requests.get(fenced.slot).unwrap().get();
            assert!(!coord.validate_grant_certificate(&fence_cert, rec, fenced, &authority));
        }
        drop(claims);

        let saturated = coord.register(&root, &[read], &[]).unwrap();
        coord.targets.get_mut(slot).unwrap().get_mut().version = u64::MAX;
        let saturated_cert = {
            let rec = coord.requests.get(saturated.slot).unwrap().get();
            coord.grant_certificate(rec, saturated, &PublicationAuthority::none(), true)
        };
        // Saturated versions cannot certify equality; validation below
        // must still succeed via the completed protected prefix walk.
        {
            let rec = coord.requests.get(saturated.slot).unwrap().get();
            assert!(coord.validate_grant_certificate(
                &saturated_cert,
                rec,
                saturated,
                &PublicationAuthority::none()
            ));
        }
        coord.structural_revision += 1;
        {
            let rec = coord.requests.get(saturated.slot).unwrap().get();
            assert!(!coord.validate_grant_certificate(
                &saturated_cert,
                rec,
                saturated,
                &PublicationAuthority::none()
            ));
        }
        // A saturated effect must not mask another effect's version change:
        // only the saturated version itself is skipped at validation.
        let multi = coord
            .register(
                &root,
                &[
                    read,
                    Effect {
                        target: EffectTarget::Object(SlotKey {
                            index: 0,
                            generation: 1,
                        }),
                        access: EffectAccess::Read,
                    },
                ],
                &[],
            )
            .unwrap();
        let multi_cert = {
            let rec = coord.requests.get(multi.slot).unwrap().get();
            coord.grant_certificate(rec, multi, &PublicationAuthority::none(), true)
        };
        let object_slot = coord
            .find_target(EffectTarget::Object(SlotKey {
                index: 0,
                generation: 1,
            }))
            .unwrap();
        coord
            .targets
            .get_mut(object_slot)
            .unwrap()
            .get_mut()
            .version = u64::MAX;
        coord.bump_target_version_for_test(EffectTarget::RootGate);
        {
            let rec = coord.requests.get(multi.slot).unwrap().get();
            assert!(!coord.validate_grant_certificate(
                &multi_cert,
                rec,
                multi,
                &PublicationAuthority::none()
            ));
        }
        for id in [candidate, fenced, saturated, multi] {
            coord.cancel(&root, id).unwrap();
            coord.retire(&root, id).unwrap();
        }
        coord.retire(&root, late).unwrap();
        coord.retire(&root, ancestor).unwrap();
        coord.teardown(&root);
        assert_eq!((root.charged(), root.outstanding()), (0, 0));
    }

    #[test]
    fn combining_hands_remaining_readers_to_target_scanner() {
        let root = PageRoot::new(256 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let effect = Effect {
            target: EffectTarget::RootGate,
            access: EffectAccess::Read,
        };
        let ids: [_; 11] = std::array::from_fn(|_| coord.register(&root, &[effect], &[]).unwrap());
        let mut notifications = GrantNotifications::default();
        assert_eq!(
            coord.poll_grant(ids[0], |_| None, &mut notifications, &|| {}),
            Ok(true)
        );
        assert!(notifications.scan_needed);
        assert_eq!(coord.status(ids[10]), Ok(RequestStatus::Pending));
        let mut cursor = ScanCursor {
            regular: true,
            limit: Some(0),
            ..ScanCursor::default()
        };
        assert_eq!(
            coord.scan_worker_chunk(&mut cursor, 32, |_, _| true, &mut notifications, &|| {}),
            (2, false)
        );
        assert_eq!(coord.status(ids[10]), Ok(RequestStatus::Granted));
        for id in ids {
            coord.cancel(&root, id).unwrap();
            coord.retire(&root, id).unwrap();
        }
    }

    #[test]
    fn local_grant_combines_compatible_readers_with_one_claim() {
        let root = PageRoot::new(256 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let read = Effect {
            target: EffectTarget::RootGate,
            access: EffectAccess::Read,
        };
        let ids: [_; 4] = std::array::from_fn(|_| coord.register(&root, &[read], &[]).unwrap());
        assert_eq!(
            coord.grant_registered(
                ids[0],
                true,
                |_| None,
                &mut GrantNotifications::default(),
                &|| {}
            ),
            Ok(true)
        );
        for &id in &ids {
            assert_eq!(coord.status(id), Ok(RequestStatus::Granted));
        }
        for id in ids {
            coord.cancel(&root, id).unwrap();
            coord.retire(&root, id).unwrap();
        }
    }

    #[test]
    fn paused_local_grant_excludes_overlap_without_blocking_disjoint_grant() {
        use std::{sync::mpsc, time::Duration};

        let root = PageRoot::new(256 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let read = |index| Effect {
            target: EffectTarget::Stream(SlotKey {
                index,
                generation: 1,
            }),
            access: EffectAccess::Read,
        };
        let first = coord.register(&root, &[read(0)], &[]).unwrap();
        let overlap = coord.register(&root, &[read(0)], &[]).unwrap();
        let disjoint = coord.register(&root, &[read(1)], &[]).unwrap();
        let (entered, paused) = mpsc::channel();
        let (resume, gate) = mpsc::channel();
        let (send, observed) = mpsc::channel();
        let registry = &coord;
        std::thread::scope(|scope| {
            let owner = scope.spawn(move || {
                ON_TARGET_CLAIM.set(Some(Box::new(move |_| {
                    entered.send(()).unwrap();
                    gate.recv_timeout(Duration::from_secs(5)).unwrap();
                })));
                registry.try_local_grant(first, |_| true)
            });
            paused.recv_timeout(Duration::from_secs(5)).unwrap();
            scope.spawn(move || {
                send.send((
                    registry.try_local_grant(overlap, |_| true),
                    registry.try_local_grant(disjoint, |_| true),
                ))
                .unwrap()
            });
            let result = observed.recv_timeout(Duration::from_secs(5));
            resume.send(()).unwrap();
            assert_eq!(result, Ok((Ok(false), Ok(true))));
            assert_eq!(owner.join().unwrap(), Ok(true));
        });
        assert_eq!(coord.try_local_grant(overlap, |_| true), Ok(true));
        for id in [first, overlap, disjoint] {
            coord.cancel(&root, id).unwrap();
            coord.retire(&root, id).unwrap();
        }
        assert_eq!((root.charged(), root.outstanding()), (0, 0));
    }

    #[test]
    fn dirty_event_does_not_queue_a_second_owner() {
        let root = PageRoot::new(256 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let id = coord
            .register(
                &root,
                &[Effect {
                    target: EffectTarget::RootGate,
                    access: EffectAccess::Read,
                }],
                &[],
            )
            .unwrap();
        let target = coord.find_target(EffectTarget::RootGate).unwrap();
        coord.enqueue_handover(target);
        let mut nested = ScanCursor {
            regular: true,
            limit: Some(0),
            ..ScanCursor::default()
        };
        let mut outer = ScanCursor {
            regular: true,
            limit: Some(0),
            ..ScanCursor::default()
        };
        let registry = &coord;
        std::thread::scope(|scope| {
            let (entered, paused) = std::sync::mpsc::channel();
            let (resume, gate) = std::sync::mpsc::channel();
            scope.spawn(move || {
                ON_TARGET_CLAIM.set(Some(Box::new(move |_| {
                    entered.send(()).unwrap();
                    gate.recv_timeout(std::time::Duration::from_secs(5))
                        .unwrap();
                })));
                registry.scan_worker_chunk(
                    &mut outer,
                    5,
                    |_, _| true,
                    &mut GrantNotifications::default(),
                    &|| {},
                );
            });
            paused
                .recv_timeout(std::time::Duration::from_secs(5))
                .unwrap();
            registry.enqueue_handover(target);
            let result = registry.scan_worker_chunk(
                &mut nested,
                1,
                |_, _| true,
                &mut GrantNotifications::default(),
                &|| {},
            );
            resume.send(()).unwrap();
            assert_eq!(result, (0, false));
        });
        assert_eq!(
            coord.scan_worker_chunk(
                &mut nested,
                8,
                |_, _| true,
                &mut GrantNotifications::default(),
                &|| {}
            ),
            (0, false)
        );
        coord.cancel(&root, id).unwrap();
        coord.retire(&root, id).unwrap();
    }

    #[test]
    fn claim_release_before_subscription_enqueues_retry() {
        use std::{sync::mpsc, time::Duration};

        let root = PageRoot::new(256 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let effect = Effect {
            target: EffectTarget::RootGate,
            access: EffectAccess::Read,
        };
        let owner = coord.register(&root, &[effect], &[]).unwrap();
        let waiter = coord.register(&root, &[effect], &[]).unwrap();
        let registry = &coord;
        let (entered, paused) = mpsc::channel();
        let (resume, gate) = mpsc::channel();
        let (released, done) = mpsc::channel();
        let timeout = Duration::from_secs(5);
        std::thread::scope(|scope| {
            scope.spawn(move || {
                ON_TARGET_CLAIM.set(Some(Box::new(move |_| {
                    entered.send(()).unwrap();
                    gate.recv_timeout(timeout).unwrap();
                })));
                assert_eq!(registry.try_local_grant(owner, |_| true), Ok(true));
                released.send(()).unwrap();
            });
            paused.recv_timeout(timeout).unwrap();
            BEFORE_CLAIM_SUBSCRIBE.set(Some(Box::new(move || {
                resume.send(()).unwrap();
                done.recv_timeout(timeout).unwrap();
            })));
            assert_eq!(
                registry.poll_grant(waiter, |_| None, &mut GrantNotifications::default(), &|| {}),
                Ok(false)
            );
        });
        let mut cursor = ScanCursor::targets_only();
        assert_eq!(
            coord.scan_worker_chunk(
                &mut cursor,
                16,
                |_, _| true,
                &mut GrantNotifications::default(),
                &|| {}
            ),
            (1, false)
        );
        assert_eq!(coord.status(waiter), Ok(RequestStatus::Granted));
        for id in [owner, waiter] {
            coord.cancel(&root, id).unwrap();
            coord.retire(&root, id).unwrap();
        }
    }

    #[test]
    fn scanner_passes_paused_claim_and_retries_after_release() {
        use std::{sync::mpsc, time::Duration};

        let root = PageRoot::new(256 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let read = |index| Effect {
            target: EffectTarget::Stream(SlotKey {
                index,
                generation: 1,
            }),
            access: EffectAccess::Read,
        };
        let owner = coord.register(&root, &[read(0)], &[]).unwrap();
        let overlap = coord.register(&root, &[read(0)], &[]).unwrap();
        let disjoint = coord.register(&root, &[read(1)], &[]).unwrap();
        coord.mark_request_handover(overlap);
        coord.mark_request_handover(disjoint);
        let registry = &coord;
        let deadline = Duration::from_secs(2);
        let (entered, paused) = mpsc::channel();
        let (resume, gate) = mpsc::channel();
        let (send, observed) = mpsc::channel();
        std::thread::scope(|scope| {
            scope.spawn(move || {
                ON_TARGET_CLAIM.set(Some(Box::new(move |_| {
                    entered.send(()).unwrap();
                    gate.recv_timeout(Duration::from_secs(10)).unwrap();
                })));
                registry.try_local_grant(owner, |_| true)
            });
            paused.recv_timeout(deadline).unwrap();
            scope.spawn(move || {
                let mut cursor = ScanCursor {
                    regular: true,
                    limit: Some(0),
                    ..ScanCursor::default()
                };
                registry.scan_worker_chunk(
                    &mut cursor,
                    32,
                    |_, _| true,
                    &mut GrantNotifications::default(),
                    &|| {},
                );
                send.send(registry.status(disjoint)).unwrap();
            });
            let result = observed.recv_timeout(deadline);
            resume.send(()).unwrap();
            assert_eq!(result, Ok(Ok(RequestStatus::Granted)));
        });
        let mut cursor = ScanCursor {
            regular: true,
            limit: Some(0),
            ..ScanCursor::default()
        };
        coord.scan_worker_chunk(
            &mut cursor,
            32,
            |_, _| true,
            &mut GrantNotifications::default(),
            &|| {},
        );
        assert_eq!(coord.status(overlap), Ok(RequestStatus::Granted));
        for id in [owner, overlap, disjoint] {
            coord.cancel(&root, id).unwrap();
            coord.retire(&root, id).unwrap();
        }
    }

    #[test]
    fn blocking_group_releases_partial_claim_before_waiting() {
        use std::{sync::mpsc, time::Duration};

        let root = PageRoot::new(256 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let effect = |index| Effect {
            target: EffectTarget::Stream(SlotKey {
                index,
                generation: 1,
            }),
            access: EffectAccess::Read,
        };
        let [a, b, c] = [effect(0), effect(1), effect(2)];
        let owner = coord.register(&root, &[b, c], &[]).unwrap();
        let group = coord.register(&root, &[a, b], &[]).unwrap();
        let ready = coord.register(&root, &[a], &[]).unwrap();
        let (owner_entered, owner_paused) = mpsc::channel();
        let (resume_owner, owner_gate) = mpsc::channel();
        let (group_waiting, group_paused) = mpsc::channel();
        let deadline = Duration::from_secs(5);
        let registry = &coord;
        std::thread::scope(|scope| {
            let owner = scope.spawn(move || {
                ON_TARGET_CLAIM.set(Some(Box::new(move |_| {
                    owner_entered.send(()).unwrap();
                    owner_gate.recv_timeout(deadline).unwrap();
                })));
                registry.try_local_grant(owner, |_| true)
            });
            owner_paused.recv_timeout(deadline).unwrap();
            let group = scope.spawn(move || {
                BEFORE_CLAIM_WAIT.set(Some(Box::new(move || group_waiting.send(()).unwrap())));
                registry.grant_registered(
                    group,
                    true,
                    |_| None,
                    &mut GrantNotifications::default(),
                    &|| {},
                )
            });
            let waiting = group_paused.recv_timeout(deadline);
            let disjoint_progress = registry.try_local_grant(ready, |_| true);
            resume_owner.send(()).unwrap();
            assert_eq!(waiting, Ok(()));
            assert_eq!(disjoint_progress, Ok(true));
            assert_eq!(owner.join().unwrap(), Ok(true));
            assert_eq!(group.join().unwrap(), Ok(true));
        });
        for id in [owner, group, ready] {
            coord.cancel(&root, id).unwrap();
            coord.retire(&root, id).unwrap();
        }
    }

    #[test]
    fn local_grant_rolls_back_while_disjoint_target_can_publish() {
        use std::sync::mpsc;
        use std::time::Duration;

        let root = PageRoot::new(256 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let write = |index| Effect {
            target: EffectTarget::Stream(SlotKey {
                index,
                generation: 1,
            }),
            access: EffectAccess::Write,
        };
        let [a, b, c] = [write(0), write(1), write(2)];
        let pair = coord.register(&root, &[b, a], &[]).unwrap();
        let unrelated = coord.register(&root, &[c], &[]).unwrap();
        let competing = coord.register(&root, &[b], &[]).unwrap();
        let queue = |effect: Effect| {
            coord
                .targets
                .get(coord.find_target(effect.target).unwrap())
                .unwrap()
                .get()
        };
        let held = queue(b).leader.lock().unwrap();
        let (send, receive) = mpsc::channel();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                send.send((
                    coord.try_local_grant(pair, |_| true),
                    coord.try_local_grant(competing, |_| true),
                    coord.try_local_grant(unrelated, |_| true),
                ))
                .unwrap();
            });
            assert_eq!(
                receive.recv_timeout(Duration::from_secs(5)),
                Ok((Ok(false), Ok(false), Ok(true)))
            );
        });
        assert!(queue(a).leader.try_lock().is_ok());
        assert_eq!(coord.status(pair), Ok(RequestStatus::Pending));
        drop(held);
        assert_eq!(coord.try_local_grant(pair, |_| true), Ok(true));
        assert_eq!(coord.try_local_grant(competing, |_| true), Ok(false));
        for request in [pair, unrelated, competing] {
            coord.cancel(&root, request).unwrap();
            coord.retire(&root, request).unwrap();
        }
        assert_eq!((root.charged(), root.outstanding()), (0, 0));
    }

    #[test]
    fn resolved_dependency_enqueues_disjoint_successor_for_handover() {
        let root = PageRoot::new(256 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let effect = |index| Effect {
            target: EffectTarget::Stream(SlotKey {
                index,
                generation: 1,
            }),
            access: EffectAccess::Write,
        };
        let pred = coord.register(&root, &[effect(0)], &[]).unwrap();
        let succ = coord
            .register(
                &root,
                &[effect(1)],
                &[DepSpec {
                    pred,
                    required_success: false,
                }],
            )
            .unwrap();
        coord.cancel(&root, pred).unwrap();
        assert_eq!(coord.status(succ), Ok(RequestStatus::Granted));
        coord.cancel(&root, succ).unwrap();
        for id in [pred, succ] {
            coord.retire(&root, id).unwrap();
        }
    }

    #[test]
    fn cancellation_handover_preserves_more_targets_than_one_service_chunk() {
        let root = PageRoot::new(2 * 1024 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let pred = coord
            .register(
                &root,
                &[Effect {
                    target: EffectTarget::RootGate,
                    access: EffectAccess::Write,
                }],
                &[],
            )
            .unwrap();
        let pairs: [_; 130] = std::array::from_fn(|index| {
            let effect = Effect {
                target: EffectTarget::Stream(SlotKey {
                    index,
                    generation: 1,
                }),
                access: EffectAccess::Write,
            };
            let blocker = coord
                .register(
                    &root,
                    &[effect],
                    &[DepSpec {
                        pred,
                        required_success: true,
                    }],
                )
                .unwrap();
            let waiter = coord.register(&root, &[effect], &[]).unwrap();
            (blocker, waiter)
        });
        coord.cancel(&root, pred).unwrap();
        assert!(coord.handover.get_mut().unwrap().head.is_some());
        for _ in 0..4 {
            coord.scan_pending_with_versions(MAX_WORK_STEPS);
        }
        assert!(coord.handover.get_mut().unwrap().head.is_none());
        for (blocker, waiter) in pairs {
            assert_eq!(coord.status(waiter), Ok(RequestStatus::Granted));
            coord.cancel(&root, waiter).unwrap();
            coord.retire(&root, waiter).unwrap();
            coord.retire(&root, blocker).unwrap();
        }
        coord.retire(&root, pred).unwrap();
        assert_eq!(root.charged(), 0);
    }

    #[test]
    fn production_claim_rejects_previous_tenure_and_recreated_target_fences() {
        use std::cell::Cell;
        use std::rc::Rc;

        let root = PageRoot::new(65536);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let effects = [Effect {
            target: EffectTarget::RootGate,
            access: EffectAccess::Read,
        }];
        let first = coord.register(&root, &effects, &[]).unwrap();
        let saved = Rc::new(Cell::new(None));
        ON_TARGET_CLAIM.set(Some(Box::new({
            let saved = Rc::clone(&saved);
            move |claim| {
                assert!(claim.matches_fence(claim.token));
                saved.set(Some(claim.token));
            }
        })));
        assert_eq!(
            coord.poll_grant(
                first,
                |_| coord.find_target(EffectTarget::RootGate),
                &mut GrantNotifications::default(),
                &|| {}
            ),
            Ok(false)
        );
        let stale = saved.get().unwrap();
        ON_TARGET_CLAIM.set(Some(Box::new(move |claim| {
            assert_eq!(claim.token.target, stale.target);
            assert!(!claim.matches_fence(stale));
        })));
        assert_eq!(
            coord.poll_grant(first, |_| None, &mut GrantNotifications::default(), &|| {}),
            Ok(true)
        );
        coord.cancel(&root, first).unwrap();
        coord.retire(&root, first).unwrap();

        let next = coord.register(&root, &effects, &[]).unwrap();
        ON_TARGET_CLAIM.set(Some(Box::new(move |claim| {
            assert_ne!(claim.token.target, stale.target);
            assert!(!claim.matches_fence(stale));
        })));
        assert_eq!(
            coord.poll_grant(next, |_| None, &mut GrantNotifications::default(), &|| {}),
            Ok(true)
        );
        coord.cancel(&root, next).unwrap();
        coord.retire(&root, next).unwrap();
    }

    #[test]
    fn saturated_claim_generation_uses_guarded_authority() {
        let root = PageRoot::new(65536);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let target = EffectTarget::RootGate;
        let effect = Effect {
            target,
            access: EffectAccess::Write,
        };
        let id = coord.register(&root, &[effect], &[]).unwrap();
        let slot = coord.find_target(target).unwrap();
        coord
            .targets
            .get_mut(slot)
            .unwrap()
            .get_mut()
            .leader
            .get_mut()
            .unwrap()
            .generation = u64::MAX;
        ON_TARGET_CLAIM.set(Some(Box::new(|claim| {
            assert_eq!(claim.token.generation, None);
            assert!(!claim.matches_fence(claim.token));
        })));
        assert_eq!(
            coord.poll_grant(id, |_| None, &mut GrantNotifications::default(), &|| {}),
            Ok(true)
        );
        coord.cancel(&root, id).unwrap();
        coord.retire(&root, id).unwrap();
    }

    #[test]
    #[ignore = "run in release with --ignored --nocapture for comparative timings"]
    fn compare_target_event_and_registry_discovery() {
        const SAMPLES: usize = 17;
        let mut timings = [[0; 2]; SAMPLES];
        for (sample, times) in timings.iter_mut().enumerate() {
            for mode in [sample % 2, 1 - sample % 2] {
                let root = PageRoot::new(1024 * 1024);
                let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
                let ids: [_; 129] = std::array::from_fn(|index| {
                    coord
                        .register(
                            &root,
                            &[Effect {
                                target: EffectTarget::Object(SlotKey {
                                    index,
                                    generation: 1,
                                }),
                                access: EffectAccess::Read,
                            }],
                            &[],
                        )
                        .unwrap()
                });
                let goal = ids[128];
                let mut cursor = if mode == 0 {
                    coord.mark_request_handover(goal);
                    ScanCursor::targets_only()
                } else {
                    ScanCursor::default()
                };
                let mut notifications = GrantNotifications::default();
                let now = std::time::Instant::now();
                let mut total = 0;
                loop {
                    let (granted, more) = coord.scan_worker_chunk(
                        &mut cursor,
                        16,
                        |slot, _| slot.index == 128,
                        &mut notifications,
                        &|| {},
                    );
                    total += granted;
                    if !more {
                        break;
                    }
                }
                times[mode] = now.elapsed().as_nanos();
                assert_eq!(total, 1);
                assert_eq!(coord.status(goal), Ok(RequestStatus::Granted));
                assert_eq!(notifications.lanes, 1 << goal.wait_lane());
                coord.teardown(&root);
                assert_eq!(root.charged(), 0);
            }
        }
        for (mode, label) in ["target event", "registry pass"].into_iter().enumerate() {
            let mut times = timings.map(|sample| sample[mode]);
            times.sort_unstable();
            println!(
                "{label}: median {} ns; one available request, 128 unavailable",
                times[SAMPLES / 2]
            );
        }
    }

    #[test]
    #[ignore = "run in release with --ignored --nocapture for comparative timings"]
    fn compare_exclusive_and_local_disjoint_grants() {
        use std::sync::{Barrier, RwLock};
        use std::time::Instant;

        const ACTORS: usize = 4;
        const PER_ACTOR: usize = 32;
        const SAMPLES: usize = 17;
        let mut timings = [[0; 2]; SAMPLES];
        let mut peak = [0; 2];
        for (sample, times) in timings.iter_mut().enumerate() {
            for mode in [sample % 2, 1 - sample % 2] {
                let root = PageRoot::new(1024 * 1024);
                let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
                let requests: [[_; PER_ACTOR]; ACTORS] = std::array::from_fn(|index| {
                    let read = Effect {
                        target: EffectTarget::Stream(SlotKey {
                            index,
                            generation: 1,
                        }),
                        access: EffectAccess::Read,
                    };
                    std::array::from_fn(|_| coord.register(&root, &[read], &[]).unwrap())
                });
                let registry = RwLock::new(coord);
                let start = Barrier::new(ACTORS + 1);
                let finish = Barrier::new(ACTORS + 1);
                std::thread::scope(|scope| {
                    for ids in requests {
                        let (registry, start, finish) = (&registry, &start, &finish);
                        scope.spawn(move || {
                            start.wait();
                            let successes = ids
                                .into_iter()
                                .filter(|&id| {
                                    if mode == 0 {
                                        registry.write().unwrap().try_grant(id) == Ok(true)
                                    } else {
                                        registry.read().unwrap().try_local_grant(id, |_| true)
                                            == Ok(true)
                                    }
                                })
                                .count();
                            finish.wait();
                            assert_eq!(successes, PER_ACTOR);
                        });
                    }
                    let now = Instant::now();
                    start.wait();
                    finish.wait();
                    times[mode] = now.elapsed().as_nanos();
                });
                let mut coord = registry.into_inner().unwrap();
                for id in requests.into_iter().flatten() {
                    assert_eq!(coord.status(id), Ok(RequestStatus::Granted));
                    coord.accept(id).unwrap();
                    coord.commit_and_release(&root, id, Ok(())).unwrap();
                    coord.retire(&root, id).unwrap();
                }
                peak[mode] = peak[mode].max(root.backend_peak());
                assert_eq!((root.charged(), root.outstanding()), (0, 0));
            }
        }
        assert_eq!(peak[0], peak[1]);
        for (mode, label) in ["exclusive registry", "local grant"]
            .into_iter()
            .enumerate()
        {
            let mut times = timings.map(|sample| sample[mode]);
            times.sort_unstable();
            let throughput =
                (ACTORS * PER_ACTOR * SAMPLES) as f64 * 1e9 / times.iter().sum::<u128>() as f64;
            println!(
                "{label}: {throughput:.0} grants/s, batch p50={} ns, p95={} ns, peak={} B",
                times[SAMPLES / 2],
                times[(SAMPLES - 1) * 95 / 100],
                peak[mode]
            );
        }
    }

    // contended counterpart: every actor grants compatible readers
    // on the same target, so lock/claim contention is exercised rather
    // than disjoint parallelism. Local mode retries claim conflicts.
    #[test]
    #[ignore = "run in release with --ignored --nocapture for comparative timings"]
    fn compare_exclusive_and_local_contended_grants() {
        use std::sync::{Barrier, RwLock};
        use std::time::Instant;

        const ACTORS: usize = 4;
        const PER_ACTOR: usize = 32;
        const SAMPLES: usize = 17;
        let mut timings = [[0; 2]; SAMPLES];
        for (sample, times) in timings.iter_mut().enumerate() {
            for mode in [sample % 2, 1 - sample % 2] {
                let root = PageRoot::new(1024 * 1024);
                let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
                let read = Effect {
                    target: EffectTarget::RootGate,
                    access: EffectAccess::Read,
                };
                let requests: [[_; PER_ACTOR]; ACTORS] = std::array::from_fn(|_| {
                    std::array::from_fn(|_| coord.register(&root, &[read], &[]).unwrap())
                });
                let registry = RwLock::new(coord);
                let start = Barrier::new(ACTORS + 1);
                let finish = Barrier::new(ACTORS + 1);
                std::thread::scope(|scope| {
                    for ids in requests {
                        let (registry, start, finish) = (&registry, &start, &finish);
                        scope.spawn(move || {
                            start.wait();
                            for id in ids {
                                let mut attempts = 0usize;
                                loop {
                                    attempts += 1;
                                    assert!(attempts < 1_000_000, "grant retry did not converge");
                                    let done = if mode == 0 {
                                        registry.write().unwrap().try_grant(id) == Ok(true)
                                    } else {
                                        registry.read().unwrap().try_local_grant(id, |_| true)
                                            == Ok(true)
                                    };
                                    if done {
                                        break;
                                    }
                                    std::thread::yield_now();
                                }
                            }
                            finish.wait();
                        });
                    }
                    let now = Instant::now();
                    start.wait();
                    finish.wait();
                    times[mode] = now.elapsed().as_nanos();
                });
                let mut coord = registry.into_inner().unwrap();
                for id in requests.into_iter().flatten() {
                    assert_eq!(coord.status(id), Ok(RequestStatus::Granted));
                    coord.accept(id).unwrap();
                    coord.commit_and_release(&root, id, Ok(())).unwrap();
                    coord.retire(&root, id).unwrap();
                }
                assert_eq!((root.charged(), root.outstanding()), (0, 0));
            }
        }
        for (mode, label) in ["exclusive registry", "local grant"]
            .into_iter()
            .enumerate()
        {
            let mut times = timings.map(|sample| sample[mode]);
            times.sort_unstable();
            let throughput =
                (ACTORS * PER_ACTOR * SAMPLES) as f64 * 1e9 / times.iter().sum::<u128>() as f64;
            println!(
                "{label}: {throughput:.0} grants/s, batch p50={} ns, p95={} ns",
                times[SAMPLES / 2],
                times[(SAMPLES - 1) * 95 / 100],
            );
        }
    }

    #[test]
    #[ignore = "run in release with --ignored --nocapture for comparative timings"]
    fn compare_conditional_and_reference_queue_scan() {
        const COUNT: usize = 96;
        const SAMPLES: usize = 17;
        let mut timings = [[0; 2]; SAMPLES];
        let mut peak = [0; 2];
        for (sample, times) in timings.iter_mut().enumerate() {
            for mode in [sample % 2, 1 - sample % 2] {
                let root = PageRoot::new(512 * 1024);
                let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
                let read = Effect {
                    target: EffectTarget::RootGate,
                    access: EffectAccess::Read,
                };
                let ids: [_; COUNT] =
                    std::array::from_fn(|_| coord.register(&root, &[read], &[]).unwrap());
                if mode == 0 {
                    for id in ids {
                        coord
                            .requests
                            .get_mut(id.slot)
                            .unwrap()
                            .get_mut()
                            .fast_bypass = false;
                    }
                }
                let start = std::time::Instant::now();
                let granted = coord.advance_grants();
                times[mode] = start.elapsed().as_nanos();
                assert_eq!(granted, COUNT);
                for id in ids {
                    assert_eq!(coord.status(id), Ok(RequestStatus::Granted));
                    coord.accept(id).unwrap();
                    coord.commit_and_release(&root, id, Ok(())).unwrap();
                    coord.retire(&root, id).unwrap();
                }
                peak[mode] = peak[mode].max(root.backend_peak());
                assert_eq!((root.charged(), root.outstanding()), (0, 0));
            }
        }
        assert_eq!(peak[0], peak[1]);
        for (mode, peak) in peak.into_iter().enumerate() {
            let mut times = timings.map(|sample| sample[mode]);
            times.sort_unstable();
            let label = if mode == 0 {
                "reference"
            } else {
                "conditional"
            };
            let throughput = (COUNT * SAMPLES) as f64 * 1e9 / times.iter().sum::<u128>() as f64;
            println!(
                "{label}: {SAMPLES} samples of {COUNT} grants, {throughput:.0}/s, p50={} ns, p95={} ns, peak={} B",
                times[SAMPLES / 2],
                times[(SAMPLES - 1) * 95 / 100],
                peak
            );
        }
    }

    #[test]
    fn bounded_writer_handover_and_cancellation_schedules() {
        // Each base-three digit picks an actor's coordinator-lock acquisition.
        // Actor 0 releases an accepted read, actor 1 grants or cancels the
        // older writer, and actor 2 tries to grant the later reader.
        for (schedule, cancel) in
            (0_u32..27).flat_map(|schedule| [(schedule, false), (schedule, true)])
        {
            let root = PageRoot::new(65536);
            let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
            let read = Effect {
                target: EffectTarget::RootGate,
                access: EffectAccess::Read,
            };
            let write = Effect {
                access: EffectAccess::Write,
                ..read
            };
            let first = coord.register(&root, &[read], &[]).unwrap();
            assert!(coord.try_grant(first).unwrap());
            coord.accept(first).unwrap();
            let writer = coord.register(&root, &[write], &[]).unwrap();
            let later = coord.register(&root, &[read], &[]).unwrap();
            {
                let mut digits = schedule;
                for _ in 0..3 {
                    match digits % 3 {
                        0 if coord.status(first) == Ok(RequestStatus::Accepted) => {
                            coord.commit_and_release(&root, first, Ok(())).unwrap();
                        }
                        1 if cancel && !coord.status(writer).unwrap().is_terminal() => {
                            coord.cancel(&root, writer).unwrap();
                        }
                        1 if !cancel && !coord.status(writer).unwrap().is_terminal() => {
                            let granted = coord.try_grant(writer).unwrap();
                            assert_eq!(granted, coord.status(first).unwrap().is_terminal());
                        }
                        2 => {
                            let granted = coord.try_grant(later).unwrap();
                            assert_eq!(granted, coord.status(writer).unwrap().is_terminal());
                        }
                        _ => {}
                    }
                    digits /= 3;
                }
            }
            if coord.status(first) == Ok(RequestStatus::Accepted) {
                coord.commit_and_release(&root, first, Ok(())).unwrap();
            }
            for id in [writer, later] {
                if !coord.status(id).unwrap().is_terminal() {
                    coord.cancel(&root, id).unwrap();
                }
            }
            for id in [first, writer, later] {
                coord.retire(&root, id).unwrap();
            }
            assert_eq!((root.charged(), root.outstanding()), (0, 0));
        }
    }

    // Bounded object-permission model (Task A2).
    //
    // Scenario 1 represents `try_fast_acquire_read` for two fast readers,
    // deferred writer submission through
    // `set_slow_queue_and_pending_writer`, scanner `publish_grant` with
    // physical recheck, `ProvisionalPermBatch::try_acquire` using
    // `slow_acquire_write`, `accept_with_holders`, cancellation with
    // `reconcile_pending_writers`, and write release/commit. Scenario 2
    // represents partial multi-effect provisional acquisition and rollback.
    // Actors are bounded to two readers, one writer request, one scanner
    // (two publish attempts), and one canceller in scenario 1; scenario 2
    // uses a batch actor, one external holder, and one canceller. Atomic
    // transitions are the fast-word/coordinator steps named above; Granted,
    // Accepted, provisional physical ownership, and committed ownership are
    // distinct states. Assertions detect reader/writer overlap, fast reads
    // crossing the pending-writer barrier, acceptance without physical
    // permission, stale pending-writer obligations after cancel/commit, and
    // partial-batch acceptance. Outside the bounds: multiple objects beyond
    // scenario 2's two effects, destroying/quarantine bits, page-lease
    // counters, and dependency predecessors (covered by other models).
    #[test]
    fn bounded_object_permission_model() {
        #[derive(Clone, Copy, Debug, PartialEq, Default)]
        enum WStatus {
            #[default]
            Absent,
            Pending,
            Granted,
            Accepted,
            Committed,
            Canceled,
        }

        #[derive(Clone, Copy, Default)]
        struct S1 {
            readers: u8,
            leases: [bool; 2],
            writer_active: bool,
            pending: u8,
            slow: bool,
            status: WStatus,
            batch: bool,
            holders: u8,
            bad_accept: bool,
            fast_after_pending: bool,
            ever_granted: bool,
            notified: bool,
        }

        fn invariants1(s: &S1) {
            assert!(s.readers <= 2);
            assert!(!(s.readers > 0 && s.writer_active), "reader/writer overlap");
            assert!(!s.bad_accept, "acceptance attempted without permission");
            assert!(
                !s.fast_after_pending,
                "fast read crossed pending-writer barrier"
            );
            assert_eq!(s.slow, s.pending > 0);
            assert!(s.pending <= 1);
            if s.batch {
                assert!(s.writer_active);
            }
            if s.status == WStatus::Accepted {
                assert!(s.writer_active && s.holders == 1);
            }
            if s.status == WStatus::Committed {
                assert!(!s.writer_active && s.pending == 0 && !s.slow);
            }
            if s.status == WStatus::Canceled {
                assert!(s.pending == 0 && !s.slow);
            }
            if s.pending > 0 {
                assert!(matches!(
                    s.status,
                    WStatus::Pending | WStatus::Granted | WStatus::Accepted
                ));
            }
        }

        fn explore1(s: S1, pc: [u8; 5]) -> usize {
            invariants1(&s);
            let mut leaves = 0;
            for actor in 0..5 {
                let mut next = s;
                let mut next_pc = pc;
                match actor {
                    0 | 1 => {
                        let reader = actor;
                        match pc[actor] {
                            0 => {
                                if s.writer_active || s.pending > 0 || s.slow {
                                    // try_fast_acquire_read returns Ok(false).
                                } else {
                                    if s.pending > 0 {
                                        next.fast_after_pending = true;
                                    }
                                    next.readers += 1;
                                    next.leases[reader] = true;
                                }
                                next_pc[actor] = 1;
                            }
                            1 => {
                                if s.leases[reader] {
                                    next.readers -= 1;
                                    next.leases[reader] = false;
                                }
                                next_pc[actor] = 2;
                            }
                            _ => continue,
                        }
                    }
                    2 => match pc[2] {
                        0 => {
                            next.slow = true;
                            next.pending += 1;
                            next.status = WStatus::Pending;
                            next_pc[2] = 1;
                        }
                        1 => match s.status {
                            WStatus::Granted => next_pc[2] = 2,
                            WStatus::Canceled => next_pc[2] = 9,
                            WStatus::Pending if pc[3] == 2 => next_pc[2] = 9,
                            _ => continue,
                        },
                        2 => {
                            if s.status == WStatus::Canceled {
                                next_pc[2] = 9;
                            } else if s.readers == 0 && !s.writer_active {
                                next.writer_active = true;
                                next.batch = true;
                                next_pc[2] = 3;
                            } else {
                                next.bad_accept = true;
                                next_pc[2] = 9;
                            }
                        }
                        3 => {
                            if s.status == WStatus::Granted && s.batch {
                                next.status = WStatus::Accepted;
                                next.holders = 1;
                                next.batch = false;
                                next_pc[2] = 4;
                            } else if s.status == WStatus::Canceled {
                                if s.batch {
                                    next.writer_active = false;
                                    next.batch = false;
                                    next.notified = true;
                                }
                                next_pc[2] = 9;
                            } else {
                                continue;
                            }
                        }
                        4 => {
                            if s.status != WStatus::Accepted || !s.writer_active {
                                continue;
                            }
                            next.writer_active = false;
                            next.status = WStatus::Committed;
                            next.holders = 0;
                            next.pending = 0;
                            next.slow = false;
                            next.notified = true;
                            next_pc[2] = 9;
                        }
                        _ => continue,
                    },
                    3 => match pc[3] {
                        0 | 1 => {
                            if s.status == WStatus::Pending && s.readers == 0 && !s.writer_active {
                                next.status = WStatus::Granted;
                                next.ever_granted = true;
                            }
                            next_pc[3] = pc[3] + 1;
                        }
                        _ => continue,
                    },
                    4 => match pc[4] {
                        0 => {
                            if matches!(s.status, WStatus::Pending | WStatus::Granted) {
                                next.status = WStatus::Canceled;
                                next.pending = 0;
                                next.slow = false;
                                next.notified = true;
                            }
                            next_pc[4] = 1;
                        }
                        _ => continue,
                    },
                    _ => unreachable!(),
                }
                leaves += explore1(next, next_pc);
            }
            if leaves == 0 {
                assert_eq!(pc[0], 2);
                assert_eq!(pc[1], 2);
                assert_eq!(pc[2], 9);
                assert_eq!(pc[3], 2);
                assert_eq!(pc[4], 1);
                assert_eq!(s.readers, 0);
                assert!(!s.batch);
                assert!(matches!(
                    s.status,
                    WStatus::Pending | WStatus::Granted | WStatus::Committed | WStatus::Canceled
                ));
                if matches!(s.status, WStatus::Pending | WStatus::Granted) {
                    assert_eq!((s.pending, s.slow), (1, true));
                } else {
                    assert_eq!((s.pending, s.slow), (0, false));
                }
                1
            } else {
                leaves
            }
        }

        #[derive(Clone, Copy, Debug, PartialEq, Default)]
        enum BStatus {
            #[default]
            Granted,
            Accepted,
            Committed,
            Canceled,
        }

        #[derive(Clone, Copy, Default)]
        struct S2 {
            ext_b: bool,
            batch_a: bool,
            batch_b: bool,
            count: u8,
            status: BStatus,
            rolled_back: bool,
            aborted: bool,
            bad_accept: bool,
            notified: bool,
        }

        fn invariants2(s: &S2) {
            assert!(
                !s.bad_accept,
                "multi-effect batch accepted without all effects"
            );
            assert_eq!(s.count, s.batch_a as u8 + s.batch_b as u8);
            if s.status == BStatus::Accepted {
                assert!(s.batch_a && s.batch_b && s.count == 2);
            }
            if s.rolled_back && s.status == BStatus::Canceled {
                assert!(!s.batch_a && !s.batch_b && s.count == 0);
            }
            if s.aborted && s.status == BStatus::Granted {
                assert!(!s.batch_a && s.count == 0);
            }
        }

        fn explore2(s: S2, pc: [u8; 3]) -> usize {
            invariants2(&s);
            let mut leaves = 0;
            for actor in 0..3 {
                let mut next = s;
                let mut next_pc = pc;
                match actor {
                    0 => match pc[0] {
                        0 => {
                            if !s.batch_a {
                                next.batch_a = true;
                                next.count = 1;
                                next_pc[0] = 1;
                            } else {
                                next.aborted = true;
                                next_pc[0] = 9;
                            }
                        }
                        1 => {
                            if !s.ext_b && !s.batch_b {
                                next.batch_b = true;
                                next.count = 2;
                                next_pc[0] = 2;
                            } else {
                                next.batch_a = false;
                                next.batch_b = false;
                                next.count = 0;
                                next.rolled_back = true;
                                next.aborted = true;
                                next.notified = true;
                                next_pc[0] = 9;
                            }
                        }
                        2 => {
                            if s.status == BStatus::Granted
                                && s.batch_a
                                && s.batch_b
                                && s.count == 2
                            {
                                next.status = BStatus::Accepted;
                                next_pc[0] = 3;
                            } else if s.status == BStatus::Canceled {
                                next.batch_a = false;
                                next.batch_b = false;
                                next.count = 0;
                                next.rolled_back = true;
                                next.notified = true;
                                next_pc[0] = 9;
                            } else {
                                next.bad_accept = true;
                                next_pc[0] = 9;
                            }
                        }
                        3 => {
                            if s.status != BStatus::Accepted {
                                continue;
                            }
                            next.batch_a = false;
                            next.batch_b = false;
                            next.count = 0;
                            next.status = BStatus::Committed;
                            next_pc[0] = 9;
                        }
                        _ => continue,
                    },
                    1 => match pc[1] {
                        0 => {
                            next.ext_b = false;
                            next_pc[1] = 1;
                        }
                        _ => continue,
                    },
                    2 => match pc[2] {
                        0 => {
                            if s.status == BStatus::Granted {
                                next.status = BStatus::Canceled;
                                next.notified = true;
                            }
                            next_pc[2] = 9;
                        }
                        _ => continue,
                    },
                    _ => unreachable!(),
                }
                leaves += explore2(next, next_pc);
            }
            if leaves == 0 {
                assert_eq!(pc, [9, 1, 9]);
                if s.status == BStatus::Canceled {
                    assert!(!s.batch_a && !s.batch_b && s.count == 0);
                }
                if s.status == BStatus::Granted {
                    assert!(s.aborted && !s.batch_a && s.count == 0);
                }
                1
            } else {
                leaves
            }
        }

        let first = explore1(S1::default(), [0; 5]);
        let second = explore2(
            S2 {
                ext_b: true,
                status: BStatus::Granted,
                ..Default::default()
            },
            [0; 3],
        );
        assert!(first > 100, "too few permission schedules: {first}");
        assert!(second > 10, "too few provisional-batch schedules: {second}");
    }

    // Bounded multi-worker scanner model (Task A3).
    //
    // Production mechanisms represented: `HandoverState` dirty/queued FIFO
    // membership, `SchedulingClaim` (one scheduling owner per target),
    // `TargetClaim`/`ClaimToken` (arbitration owner plus generational token),
    // saved `PredecessorScan` prefix (structural revision snapshot plus
    // cursor), claim-release subscription on arbitration failure, queue
    // insertion and dirty transfer on relinquishment, dependency mutation
    // by structural-revision bump, target-generation recreation, and
    // publication only under current scheduling/arbitration/token/dep
    // validation. Actors: scanner 0 scans targets 0 and 1, scanner 1 scans
    // target 0 (overlap), and a helper/external tenure holds target 0's
    // arbitration claim for part of the run (so scanner arbitration can
    // fail and subscribe), dirties targets, mutates target 0's dependency
    // state, and recreates target 0's generation. Budgets are
    // finite per scanner; exhaustion at publish blocks publication and the
    // release transition requeues the still-pending candidate. Schedule
    // counts are computed over the acyclic program-counter DAG with
    // memoization; invariants run at every distinct state.
    //
    // Assertions: arbitration owner implies the same scheduling owner; no
    // publication through a stale token/revision or unresolved dependency;
    // dirty obligations transfer to the FIFO when ownership ends; pending
    // candidates retain a queued obligation at leaf; subscription retries
    // are not lost; target 2's dirty obligation remains queued. Outside the
    // bounds: real queue-node predecessor walks (covered by native scanner
    // regressions), saturated versions, and more than two scanners.
    #[test]
    fn bounded_multiworker_scanner_model() {
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Default, Hash)]
        enum Cand {
            #[default]
            Absent,
            Pending,
            Granted,
        }

        #[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
        struct S {
            sched_owner: [i8; 3],
            arb_owner: [i8; 3],
            queued: [bool; 3],
            dirty: [bool; 3],
            subscribe: [bool; 3],
            target_gen: [u64; 3],
            token_gen: [u64; 3],
            saved_rev: [u64; 3],
            cursor_saved: [bool; 3],
            candidate: [Cand; 3],
            granted_valid: [bool; 3],
            dep_unresolved: [bool; 3],
            structural_rev: u64,
            budget: [u8; 2],
            bad_publish: bool,
        }

        fn invariants(s: &S) {
            assert!(
                !s.bad_publish,
                "publication through stale claim or dependency"
            );
            for t in 0..3 {
                if s.arb_owner[t] != -1 && s.arb_owner[t] != 2 {
                    assert_eq!(s.arb_owner[t], s.sched_owner[t]);
                }
                if s.subscribe[t] && s.sched_owner[t] == -1 && s.arb_owner[t] == -1 {
                    assert!(s.queued[t], "claim-release subscription lost");
                }
                if s.candidate[t] == Cand::Granted {
                    assert!(s.granted_valid[t]);
                }
                if s.dirty[t] && s.sched_owner[t] == -1 && t < 2 {
                    assert!(s.queued[t], "dirty obligation lost");
                }
            }
        }

        fn claim_sched(s: &S, t: usize, _scanner: u8) -> bool {
            s.sched_owner[t] == -1 && s.queued[t]
        }

        fn explore(
            s: S,
            pc: [u8; 5],
            memo: &mut std::collections::HashMap<(S, [u8; 5]), usize>,
        ) -> usize {
            if let Some(cached) = memo.get(&(s, pc)) {
                return *cached;
            }
            invariants(&s);
            let mut leaves = 0;
            for actor in 0..5 {
                let mut next = s;
                let mut next_pc = pc;
                // Universal per-target operations encoded by scanner pc.
                let scanner_step = |next: &mut S, t: usize, scanner: u8, phase: u8| {
                    let me = scanner as i8;
                    match phase {
                        0 => {
                            // Scheduling claim.
                            if claim_sched(next, t, scanner) {
                                next.sched_owner[t] = me;
                                next.queued[t] = false;
                                1
                            } else {
                                90
                            }
                        }
                        1 => {
                            // Arbitration claim.
                            if next.sched_owner[t] == me {
                                if next.arb_owner[t] == -1 {
                                    next.arb_owner[t] = me;
                                    next.token_gen[t] = next.target_gen[t];
                                } else {
                                    next.subscribe[t] = true;
                                }
                            }
                            2
                        }
                        2 => {
                            // Scan step: save predecessor prefix snapshot.
                            if next.sched_owner[t] == me && next.arb_owner[t] == me {
                                let b = scanner as usize;
                                if next.budget[b] > 0 {
                                    next.budget[b] -= 1;
                                    next.saved_rev[t] = next.structural_rev;
                                    next.cursor_saved[t] = true;
                                }
                            }
                            3
                        }
                        3 => {
                            // Publication step.
                            if next.sched_owner[t] == me && next.arb_owner[t] == me {
                                let b = scanner as usize;
                                if next.budget[b] > 0 {
                                    next.budget[b] -= 1;
                                    let valid = next.token_gen[t] == next.target_gen[t]
                                        && next.cursor_saved[t]
                                        && next.saved_rev[t] == next.structural_rev
                                        && !next.dep_unresolved[t]
                                        && next.candidate[t] == Cand::Pending;
                                    if valid {
                                        if next.token_gen[t] != next.target_gen[t]
                                            || next.saved_rev[t] != next.structural_rev
                                            || next.dep_unresolved[t]
                                        {
                                            next.bad_publish = true;
                                        }
                                        next.candidate[t] = Cand::Granted;
                                        next.granted_valid[t] = true;
                                    }
                                }
                            }
                            4
                        }
                        _ => {
                            // Release scheduling/arbitration; transfer dirty,
                            // subscription, and pending-candidate obligations.
                            if next.sched_owner[t] == me {
                                if next.arb_owner[t] == me {
                                    next.arb_owner[t] = -1;
                                }
                                next.sched_owner[t] = -1;
                                if next.candidate[t] == Cand::Pending {
                                    next.queued[t] = true;
                                }
                                if next.dirty[t] || next.subscribe[t] {
                                    next.queued[t] = true;
                                }
                                next.dirty[t] = false;
                                next.subscribe[t] = false;
                            }
                            5
                        }
                    }
                };
                match actor {
                    0 => {
                        // Scanner 0: target 0 segment (0..4), then target 1.
                        let (t, phase, end_pc) = match pc[0] {
                            0..=4 => (0, pc[0], 5),
                            5..=9 => (1, pc[0] - 5, 10),
                            _ => continue,
                        };
                        let step = scanner_step(&mut next, t, 0, phase);
                        next_pc[0] = if step == 90 || phase == 4 {
                            end_pc
                        } else {
                            pc[0] + 1
                        };
                    }
                    1 => {
                        if pc[1] > 4 {
                            continue;
                        }
                        let step = scanner_step(&mut next, 0, 1, pc[1]);
                        next_pc[1] = if step == 90 || pc[1] == 4 {
                            5
                        } else {
                            pc[1] + 1
                        };
                    }
                    2 => match pc[2] {
                        0 => {
                            // External tenure holds target 0's arbitration
                            // claim, so scanner arbitration can fail and
                            // subscribe for claim-release retry.
                            next.arb_owner[0] = 2;
                            next.token_gen[0] = next.target_gen[0];
                            next_pc[2] = 1;
                        }
                        1 => {
                            next.dirty[0] = true;
                            if next.sched_owner[0] == -1 {
                                next.queued[0] = true;
                            }
                            next_pc[2] = 2;
                        }
                        2 => {
                            next.target_gen[0] += 1;
                            next_pc[2] = 3;
                        }
                        3 => {
                            next.dirty[1] = true;
                            if next.sched_owner[1] == -1 {
                                next.queued[1] = true;
                            }
                            next_pc[2] = 4;
                        }
                        4 => {
                            next.structural_rev += 1;
                            next.dep_unresolved[0] = true;
                            next_pc[2] = 5;
                        }
                        5 => {
                            if next.arb_owner[0] == 2 {
                                next.arb_owner[0] = -1;
                                if next.subscribe[0] {
                                    next.queued[0] = true;
                                    next.subscribe[0] = false;
                                }
                            }
                            next_pc[2] = 6;
                        }
                        6 => {
                            next.dirty[2] = true;
                            next.queued[2] = true;
                            next_pc[2] = 7;
                        }
                        _ => continue,
                    },
                    _ => continue,
                }
                leaves += explore(next, next_pc, memo);
            }
            let result = if leaves == 0 {
                assert_eq!(pc, [10, 5, 7, 0, 0]);
                for t in 0..3 {
                    assert_eq!(s.sched_owner[t], -1);
                    assert_eq!(s.arb_owner[t], -1);
                }
                for t in 0..2 {
                    if s.candidate[t] == Cand::Pending {
                        assert!(s.queued[t], "pending candidate lost its obligation");
                    }
                }
                assert!(s.queued[2], "untouched target dirty obligation lost");
                1
            } else {
                leaves
            };
            memo.insert((s, pc), result);
            result
        }

        let initial = S {
            sched_owner: [-1; 3],
            arb_owner: [-1; 3],
            queued: [true, true, false],
            target_gen: [1; 3],
            token_gen: [0; 3],
            saved_rev: [u64::MAX; 3],
            candidate: [Cand::Pending, Cand::Pending, Cand::Absent],
            structural_rev: 0,
            budget: [3, 2],
            ..Default::default()
        };
        let leaves = explore(initial, [0; 5], &mut std::collections::HashMap::new());
        assert!(leaves > 1000, "too few scanner schedules: {leaves}");
    }

    #[test]
    fn predecessor_resume_survives_removal_of_saved_queue_node() {
        let root = PageRoot::new(256 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let effect = |start| Effect {
            target: EffectTarget::RootGate,
            access: EffectAccess::ByteRangeWrite { start, len: 1 },
        };
        let ids: [_; 4] =
            std::array::from_fn(|i| coord.register(&root, &[effect(i)], &[]).unwrap());
        let candidate = ids[3];
        assert_eq!(
            coord.try_grant_budgeted(candidate, false, &mut WorkBudget::new(2)),
            Ok(GrantOutcome::BudgetExhausted)
        );
        coord.cancel(&root, ids[1]).unwrap();
        coord.retire(&root, ids[1]).unwrap();
        assert_eq!(
            coord.try_grant_budgeted(candidate, false, &mut WorkBudget::new(2)),
            Ok(GrantOutcome::BudgetExhausted)
        );
        assert_eq!(coord.status(candidate), Ok(RequestStatus::Pending));
        assert_eq!(coord.try_grant(candidate), Ok(true));
        for id in [ids[0], ids[2], candidate] {
            coord.cancel(&root, id).unwrap();
            coord.retire(&root, id).unwrap();
        }
    }

    #[test]
    fn worker_resumes_long_predecessor_queue_without_another_event() {
        let root = PageRoot::new(512 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let effect = |index: usize| Effect {
            target: EffectTarget::Stream(SlotKey {
                index: 0,
                generation: 1,
            }),
            access: EffectAccess::ByteRangeWrite {
                start: index * 8,
                len: 8,
            },
        };
        let requests: [_; 25] =
            std::array::from_fn(|i| coord.register(&root, &[effect(i)], &[]).unwrap());
        let mut cursor = ScanCursor::default();
        let mut done = false;
        for _ in 0..400 {
            if !coord
                .scan_worker_chunk(
                    &mut cursor,
                    4,
                    |_, _| true,
                    &mut GrantNotifications::default(),
                    &|| {},
                )
                .1
            {
                done = true;
                break;
            }
        }
        let statuses = requests.map(|id| coord.status(id));
        for id in requests {
            coord.cancel(&root, id).unwrap();
            coord.retire(&root, id).unwrap();
        }
        assert!(done);
        assert_eq!(statuses, [Ok(RequestStatus::Granted); 25]);
    }

    #[test]
    fn combining_defers_saturated_predecessor_walk_to_scanner() {
        let root = PageRoot::new(512 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let effect = |start| Effect {
            target: EffectTarget::RootGate,
            access: EffectAccess::ByteRangeWrite { start, len: 1 },
        };
        let ids: [_; 70] =
            std::array::from_fn(|i| coord.register(&root, &[effect(i)], &[]).unwrap());
        let target = coord.find_target(EffectTarget::RootGate).unwrap();
        coord.targets.get_mut(target).unwrap().get_mut().version = u64::MAX;
        let mut notifications = GrantNotifications::default();
        let seen = std::cell::Cell::new(0);
        coord.combine_under_claims(
            &[Some(target)],
            ids[0],
            &|id| {
                seen.set(seen.get() + 1);
                (id != ids[8]).then_some(target)
            },
            &mut WorkBudget::new(18),
            &mut notifications,
            &[],
        );
        assert_eq!(coord.status(ids[8]), Ok(RequestStatus::Pending));
        assert!(notifications.scan_needed);
        assert_eq!(seen.get(), 8);
        assert_eq!(coord.try_grant(ids[8]), Ok(true));
        for id in ids {
            coord.cancel(&root, id).unwrap();
            coord.retire(&root, id).unwrap();
        }
    }

    #[test]
    fn grant_reports_remaining_dependency_after_other_predecessor_retires() {
        let root = PageRoot::new(256 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let effect = |index| Effect {
            target: EffectTarget::Stream(SlotKey {
                index,
                generation: 1,
            }),
            access: EffectAccess::Read,
        };
        let remaining = coord.register(&root, &[effect(0)], &[]).unwrap();
        let resolved = coord.register(&root, &[effect(1)], &[]).unwrap();
        let candidate = coord
            .register(
                &root,
                &[effect(2)],
                &[DepSpec {
                    pred: remaining,
                    required_success: false,
                }],
            )
            .unwrap();
        coord
            .add_dependency(&root, resolved, candidate, false)
            .unwrap();
        coord.cancel(&root, resolved).unwrap();
        coord.retire(&root, resolved).unwrap();
        assert_eq!(
            coord.local_grant(
                candidate,
                |_| panic!("a known dependency blocker needs no physical authorization"),
                GrantMode::Publish,
                CombinePolicy::None,
                &mut WorkBudget::new(1),
                &|| {},
            ),
            Ok(GrantOutcome::Blocked(GrantBlocker::Dependency(remaining)))
        );
        assert!(matches!(
            coord.grant_with_authorization(candidate, false, true, &mut WorkBudget::new(1)),
            Ok(GrantOutcome::Blocked(GrantBlocker::Dependency(id))) if id == remaining
        ));
        coord.cancel(&root, remaining).unwrap();
        assert_eq!(coord.status(candidate), Ok(RequestStatus::Granted));
        coord.cancel(&root, candidate).unwrap();
        for id in [remaining, candidate] {
            coord.retire(&root, id).unwrap();
        }
    }

    #[test]
    fn cancelling_predecessor_wakes_subscriber_even_if_it_cannot_grant() {
        let root = PageRoot::new(256 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let target = EffectTarget::Stream(SlotKey {
            index: 0,
            generation: 1,
        });
        let pred = coord
            .register(
                &root,
                &[Effect {
                    target,
                    access: EffectAccess::Write,
                }],
                &[],
            )
            .unwrap();
        let waiter = coord
            .register(
                &root,
                &[Effect {
                    target,
                    access: EffectAccess::Read,
                }],
                &[],
            )
            .unwrap();
        assert_ne!(pred.wait_lane(), waiter.wait_lane());
        assert_eq!(
            coord.grant_registered(
                waiter,
                true,
                |_| None,
                &mut GrantNotifications::default(),
                &|| {}
            ),
            Ok(false)
        );
        coord.defer_object_grant(waiter);
        let events = coord.cancel_with_events(&root, pred, |_, _| {}).unwrap();
        assert_eq!(coord.status(waiter), Ok(RequestStatus::Pending));
        assert_ne!(events.lanes & (1 << waiter.wait_lane()), 0);
        coord.cancel(&root, waiter).unwrap();
        for id in [pred, waiter] {
            coord.retire(&root, id).unwrap();
        }
    }

    #[test]
    fn authorization_cannot_read_effects_on_claim_budget_alone() {
        let root = PageRoot::new(256 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let effects = [0, 1].map(|index| Effect {
            target: EffectTarget::Object(SlotKey {
                index,
                generation: 1,
            }),
            access: EffectAccess::Read,
        });
        let id = coord.register(&root, &effects, &[]).unwrap();
        let mut budget = WorkBudget::new(2);
        assert!(budget.try_consume(1));
        let outcome = coord.local_grant(
            id,
            |_| panic!("physical authorization was not budgeted"),
            GrantMode::Publish,
            CombinePolicy::None,
            &mut budget,
            &|| {},
        );
        assert_eq!(outcome, Ok(GrantOutcome::BudgetExhausted));
        assert_eq!(coord.status(id), Ok(RequestStatus::Pending));
        coord.cancel(&root, id).unwrap();
        coord.retire(&root, id).unwrap();
    }

    #[test]
    fn worker_resumes_group_larger_than_chunk_budget() {
        let root = PageRoot::new(256 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let effects: [_; MAX_REQ_EFFECTS] = std::array::from_fn(|index| Effect {
            target: EffectTarget::Stream(SlotKey {
                index,
                generation: 1,
            }),
            access: EffectAccess::Read,
        });
        let id = coord.register(&root, &effects, &[]).unwrap();
        let mut cursor = ScanCursor::default();
        let mut notifications = GrantNotifications::default();
        let mut completed = false;
        for _ in 0..(4 * MAX_REQ_EFFECTS + 4) {
            if !coord
                .scan_worker_chunk(&mut cursor, 1, |_, _| true, &mut notifications, &|| {})
                .1
            {
                completed = true;
                break;
            }
        }
        assert!(completed);
        assert_eq!(coord.status(id), Ok(RequestStatus::Granted));
        assert_eq!(notifications.lanes, 1 << id.wait_lane());
        coord.cancel(&root, id).unwrap();
        coord.retire(&root, id).unwrap();
    }

    #[test]
    fn scanner_setup_credit_not_reused_by_unrelated_candidate() {
        fn chunks_to_grant(coord: &mut CoordEngine, root: &PageRoot, id: RequestId) -> usize {
            let mut cursor = ScanCursor::targets_only();
            let mut notifications = GrantNotifications::default();
            let mut chunks = 0;
            while coord.status(id) != Ok(RequestStatus::Granted) && chunks < 20 {
                coord.scan_worker_chunk(&mut cursor, 1, |_, _| true, &mut notifications, &|| {});
                chunks += 1;
            }
            let _ = root;
            chunks
        }

        let effect = Effect {
            target: EffectTarget::Object(SlotKey {
                index: 0,
                generation: 1,
            }),
            access: EffectAccess::Read,
        };
        // Fresh-candidate control: discovery plus the full `4n - 1` setup
        // credit for one effect takes four budget-1 chunks.
        let fresh_chunks = {
            let root = PageRoot::new(256 * 1024);
            let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
            let id = coord.register(&root, &[effect], &[]).unwrap();
            coord.mark_request_handover(id);
            let chunks = chunks_to_grant(&mut coord, &root, id);
            assert_eq!(coord.status(id), Ok(RequestStatus::Granted));
            coord.cancel(&root, id).unwrap();
            coord.retire(&root, id).unwrap();
            coord.teardown(&root);
            assert_eq!((root.charged(), root.outstanding()), (0, 0));
            chunks
        };
        assert_eq!(fresh_chunks, 4);

        // A saved cursor for this candidate carrying another request's
        // completed setup credit must be ignored (discovery charge, zero
        // credit), never reused.
        let root = PageRoot::new(256 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let other = coord.register(&root, &[effect], &[]).unwrap();
        let candidate = coord.register(&root, &[effect], &[]).unwrap();
        coord.mark_request_handover(candidate);
        let slot = coord.find_target(effect.target).unwrap();
        let queue = coord.targets.get(slot).unwrap().get();
        let head = queue.head.unwrap();
        let node = coord.queue_nodes.get(head).unwrap().get().next.unwrap();
        let version = queue.version;
        *queue.handover_retry.lock().unwrap() = Some(HandoverCursor {
            version,
            node,
            proof: Some(ScanProof {
                request: other,
                setup_credit: 3,
            }),
        });
        let mut cursor = ScanCursor::targets_only();
        let mut notifications = GrantNotifications::default();
        coord.scan_worker_chunk(&mut cursor, 1, |_, _| true, &mut notifications, &|| {});
        assert_eq!(
            coord.status(candidate),
            Ok(RequestStatus::Pending),
            "unrelated setup credit was reused"
        );
        coord.cancel(&root, other).unwrap();
        coord.retire(&root, other).unwrap();
        coord.cancel(&root, candidate).unwrap();
        coord.retire(&root, candidate).unwrap();
        coord.teardown(&root);
        assert_eq!((root.charged(), root.outstanding()), (0, 0));
    }

    #[test]
    fn predecessor_proof_restarts_after_disjoint_dependency_mutation() {
        let root = PageRoot::new(256 * 1024);
        let registry = std::sync::RwLock::new(CoordEngine::new(Instance::new().issue().unwrap()));
        let mut coord = registry.write().unwrap();
        let effect = |target, start| Effect {
            target: EffectTarget::Stream(SlotKey {
                index: target,
                generation: 1,
            }),
            access: EffectAccess::ByteRangeWrite { start, len: 1 },
        };
        let ids: [_; 3] =
            std::array::from_fn(|i| coord.register(&root, &[effect(0, i)], &[]).unwrap());
        let pred = coord.register(&root, &[effect(1, 0)], &[]).unwrap();
        let succ = coord.register(&root, &[effect(2, 0)], &[]).unwrap();
        assert_eq!(
            coord.grant_with_authorization(ids[2], false, true, &mut WorkBudget::new(1)),
            Ok(GrantOutcome::BudgetExhausted)
        );
        drop(coord);
        std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    registry
                        .write()
                        .unwrap()
                        .add_dependency(&root, pred, succ, true)
                        .unwrap()
                })
                .join()
                .unwrap();
        });
        let mut coord = registry.write().unwrap();
        assert_eq!(
            coord.grant_with_authorization(ids[2], false, true, &mut WorkBudget::new(1)),
            Ok(GrantOutcome::BudgetExhausted)
        );
        assert_eq!(coord.status(ids[2]), Ok(RequestStatus::Pending));
        assert_eq!(coord.try_grant(ids[2]), Ok(true));
        for id in ids.into_iter().chain([succ, pred]) {
            coord.cancel(&root, id).unwrap();
            coord.retire(&root, id).unwrap();
        }
    }

    #[test]
    fn permission_release_before_subscription_retries_without_waiting() {
        let root = PageRoot::new(256 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let object = SlotKey {
            index: 0,
            generation: 1,
        };
        let target = EffectTarget::Object(object);
        let id = coord
            .register(
                &root,
                &[Effect {
                    target,
                    access: EffectAccess::Write,
                }],
                &[],
            )
            .unwrap();
        let blocker = coord.find_target(target).unwrap();
        let occupied = std::cell::Cell::new(true);
        let mut notifications = GrantNotifications::default();
        let result = coord.grant_registered(
            id,
            true,
            |_| {
                occupied.replace(false).then(|| {
                    assert_eq!(coord.release_permission(object), 0);
                    blocker
                })
            },
            &mut notifications,
            &|| {},
        );
        assert_eq!(result, Ok(true));
        assert_eq!(coord.status(id), Ok(RequestStatus::Granted));
        coord.cancel(&root, id).unwrap();
        coord.retire(&root, id).unwrap();
    }

    #[test]
    fn publication_rechecks_physical_permission_on_bypass() {
        let root = PageRoot::new(256 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let target = EffectTarget::Object(SlotKey {
            index: 0,
            generation: 1,
        });
        let id = coord
            .register(
                &root,
                &[Effect {
                    target,
                    access: EffectAccess::Write,
                }],
                &[],
            )
            .unwrap();
        let blocked = coord.find_target(target).unwrap();
        let checks = std::cell::Cell::new(0);
        let result = coord.poll_grant(
            id,
            |_| {
                let attempt = checks.get();
                checks.set(attempt + 1);
                (attempt != 0).then_some(blocked)
            },
            &mut GrantNotifications::default(),
            &|| {},
        );
        assert_eq!(result, Ok(false));
        assert_eq!(coord.status(id), Ok(RequestStatus::Pending));
        coord.cancel(&root, id).unwrap();
        coord.retire(&root, id).unwrap();
    }

    #[test]
    fn repeated_prefix_invalidation_uses_protected_stabilization() {
        let root = PageRoot::new(256 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let ids: [_; 8] = std::array::from_fn(|start| {
            coord
                .register(
                    &root,
                    &[Effect {
                        target: EffectTarget::RootGate,
                        access: EffectAccess::ByteRangeWrite { start, len: 1 },
                    }],
                    &[],
                )
                .unwrap()
        });
        for start in 8..11 {
            assert_eq!(
                coord.grant_with_stabilization(
                    ids[7],
                    false,
                    true,
                    &mut WorkBudget::new(1),
                    &|_| None,
                    &PublicationAuthority::none(),
                ),
                Ok(GrantOutcome::BudgetExhausted)
            );
            let later = coord
                .register(
                    &root,
                    &[Effect {
                        target: EffectTarget::RootGate,
                        access: EffectAccess::ByteRangeWrite { start, len: 1 },
                    }],
                    &[],
                )
                .unwrap();
            coord.cancel(&root, later).unwrap();
            coord.retire(&root, later).unwrap();
        }
        assert_eq!(
            coord.grant_with_stabilization(
                ids[7],
                false,
                true,
                &mut WorkBudget::new(1),
                &|_| None,
                &PublicationAuthority::none(),
            ),
            Ok(GrantOutcome::Granted)
        );
        for id in ids {
            coord.cancel(&root, id).unwrap();
            coord.retire(&root, id).unwrap();
        }
    }

    #[test]
    fn saturated_predecessor_walk_does_not_publish_on_tiny_budget() {
        let root = PageRoot::new(256 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let ids: [_; 8] = std::array::from_fn(|start| {
            coord
                .register(
                    &root,
                    &[Effect {
                        target: EffectTarget::RootGate,
                        access: EffectAccess::ByteRangeWrite { start, len: 1 },
                    }],
                    &[],
                )
                .unwrap()
        });
        let target = coord.find_target(EffectTarget::RootGate).unwrap();
        coord.targets.get_mut(target).unwrap().get_mut().version = u64::MAX;
        assert_eq!(
            coord.grant_with_authorization(ids[7], false, true, &mut WorkBudget::new(1)),
            Ok(GrantOutcome::BudgetExhausted)
        );
        assert_eq!(coord.status(ids[7]), Ok(RequestStatus::Pending));
        assert_eq!(coord.try_grant(ids[7]), Ok(true));
        for id in ids {
            coord.cancel(&root, id).unwrap();
            coord.retire(&root, id).unwrap();
        }
    }

    #[test]
    fn long_predecessor_queue_cannot_bypass_work_budget() {
        let root = PageRoot::new(256 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let write = |index: usize| Effect {
            target: EffectTarget::Stream(SlotKey {
                index: 0,
                generation: 1,
            }),
            access: EffectAccess::ByteRangeWrite {
                start: index * 8,
                len: 8,
            },
        };
        let predecessors: [_; 24] =
            std::array::from_fn(|index| coord.register(&root, &[write(index)], &[]).unwrap());
        let candidate = coord.register(&root, &[write(24)], &[]).unwrap();
        let mut small = WorkBudget::new(4);
        assert_eq!(
            coord.grant_with_authorization(candidate, false, true, &mut small),
            Ok(GrantOutcome::BudgetExhausted)
        );
        assert_eq!(small.remaining(), 0);
        assert_eq!(coord.status(candidate), Ok(RequestStatus::Pending));

        let mut enough = WorkBudget::new(64);
        assert_eq!(
            coord.grant_with_authorization(candidate, false, true, &mut enough),
            Ok(GrantOutcome::Granted)
        );
        assert_eq!(coord.status(candidate), Ok(RequestStatus::Granted));
        for id in predecessors.into_iter().chain([candidate]) {
            coord.cancel(&root, id).unwrap();
            coord.retire(&root, id).unwrap();
        }
    }

    #[test]
    fn scanner_rejects_transitive_dependency_added_midwalk() {
        let root = PageRoot::new(256 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let object = |index: usize| Effect {
            target: EffectTarget::Object(SlotKey {
                index,
                generation: 1,
            }),
            access: EffectAccess::Read,
        };
        let available = |slot: SlotKey, _write: bool| slot.index != 42;
        let ancestor = coord.register(&root, &[object(42)], &[]).unwrap();
        let preds: [_; 4] =
            std::array::from_fn(|_| coord.register(&root, &[object(0)], &[]).unwrap());
        let middle = preds[2];
        let candidate = coord
            .register(
                &root,
                &[object(0)],
                &[DepSpec {
                    pred: middle,
                    required_success: false,
                }],
            )
            .unwrap();
        for id in preds.into_iter().chain([ancestor, candidate]) {
            coord.mark_request_handover(id);
        }

        let mut cursor = ScanCursor::targets_only();
        let mut notifications = GrantNotifications::default();
        for _ in 0..200 {
            coord.scan_worker_chunk(&mut cursor, 8, available, &mut notifications, &|| {});
            if coord.status(middle) == Ok(RequestStatus::Granted) {
                break;
            }
        }
        assert_eq!(coord.status(middle), Ok(RequestStatus::Granted));
        assert_eq!(coord.status(candidate), Ok(RequestStatus::Pending));
        // Resolve the direct edge without cancelling the candidate, so its
        // predecessor walk can start and pause with saved scan state.
        coord.cancel(&root, middle).unwrap();
        // Test-only detach service may consume the FIFO obligation; enqueue
        // the candidate target again for the worker-scanner path under test.
        coord.mark_request_handover(candidate);
        let mut started = false;
        for _ in 0..500 {
            coord.scan_worker_chunk(&mut cursor, 1, available, &mut notifications, &|| {});
            let scan = coord
                .requests
                .get(candidate.slot)
                .unwrap()
                .get()
                .predecessor_scan
                .lock()
                .unwrap();
            if scan.next.is_some() || scan.binding > 0 {
                started = true;
                break;
            }
            assert_eq!(coord.status(candidate), Ok(RequestStatus::Pending));
        }
        assert!(started, "candidate walk must pause with saved scan state");
        // Canonical transitive mutation while the candidate is paused
        // between tenures: a new unresolved ancestor for the candidate.
        coord
            .add_dependency(&root, ancestor, candidate, false)
            .unwrap();
        let mut notifications = GrantNotifications::default();
        for _ in 0..500 {
            if !coord
                .scan_worker_chunk(&mut cursor, 8, available, &mut notifications, &|| {})
                .1
            {
                break;
            }
        }
        assert_eq!(coord.status(ancestor), Ok(RequestStatus::Pending));
        assert_eq!(coord.status(candidate), Ok(RequestStatus::Pending));
        coord.cancel(&root, ancestor).unwrap();
        coord.mark_request_handover(candidate);
        for _ in 0..500 {
            if !coord
                .scan_worker_chunk(&mut cursor, 8, available, &mut notifications, &|| {})
                .1
            {
                break;
            }
        }
        assert_eq!(coord.status(candidate), Ok(RequestStatus::Granted));
        for id in preds.into_iter().chain([ancestor, candidate]) {
            if coord.status(id).is_ok() {
                let _ = coord.cancel(&root, id);
                let _ = coord.retire(&root, id);
            }
        }
    }

    #[test]
    fn inline_scan_charges_ineligible_slots_to_budget() {
        let root = PageRoot::new(256 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let effect = |index| Effect {
            target: EffectTarget::Object(SlotKey {
                index,
                generation: 1,
            }),
            access: EffectAccess::Write,
        };
        let blocked = coord.register(&root, &[effect(0)], &[]).unwrap();
        let ready = coord.register(&root, &[effect(1)], &[]).unwrap();
        coord.defer_object_grant(blocked);

        for _ in 0..5 {
            assert_eq!(coord.scan_pending_with_versions(1), 0);
            assert_eq!(coord.status(ready), Ok(RequestStatus::Pending));
        }
        assert_eq!(coord.scan_pending_with_versions(1), 1);
        assert_eq!(coord.status(ready), Ok(RequestStatus::Granted));
        for id in [blocked, ready] {
            coord.cancel(&root, id).unwrap();
            coord.retire(&root, id).unwrap();
        }
    }

    #[test]
    fn bounded_scans_reach_ready_request_behind_blocked_prefix() {
        let root = PageRoot::new(256 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let effect = |index| Effect {
            target: EffectTarget::Object(SlotKey {
                index,
                generation: 1,
            }),
            access: EffectAccess::Write,
        };
        let blocked = coord.register(&root, &[effect(0)], &[]).unwrap();
        let ready = coord.register(&root, &[effect(1)], &[]).unwrap();
        coord.authorize_ready_objects(|slot, _| slot.index == 1);
        for _ in 0..6 {
            coord.scan_pending_with_versions(1);
        }
        assert_eq!(coord.status(ready), Ok(RequestStatus::Granted));
        assert_eq!(coord.status(blocked), Ok(RequestStatus::Pending));
        for req in [ready, blocked] {
            coord.cancel(&root, req).unwrap();
            coord.retire(&root, req).unwrap();
        }
        assert_eq!((root.charged(), root.outstanding()), (0, 0));
    }

    #[test]
    fn registration_allocation_failures_preserve_existing_queue() {
        for fail_at in 1..=64 {
            let root = PageRoot::new(256 * 1024);
            let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
            let effect = |index| Effect {
                target: EffectTarget::Object(SlotKey {
                    index,
                    generation: 1,
                }),
                access: EffectAccess::Write,
            };
            let pred = coord.register(&root, &[effect(0)], &[]).unwrap();
            let effects: [_; MAX_REQ_EFFECTS] = std::array::from_fn(effect);
            let deps = [DepSpec {
                pred,
                required_success: false,
            }];
            let before = (root.charged(), root.outstanding());
            root.fail_after(fail_at);
            match coord.register(&root, &effects, &deps) {
                Err(Error::BackendFailure) => {
                    assert_eq!(
                        (root.charged(), root.outstanding()),
                        before,
                        "fault {fail_at}"
                    );
                    assert_eq!(coord.status(pred), Ok(RequestStatus::Pending));
                    let next = coord.register(&root, &effects, &deps).unwrap();
                    coord.cancel(&root, next).unwrap();
                    coord.retire(&root, next).unwrap();
                }
                Ok(next) => {
                    coord.cancel(&root, next).unwrap();
                    coord.retire(&root, next).unwrap();
                }
                Err(err) => panic!("unexpected error at fault {fail_at}: {err:?}"),
            }
            coord.cancel(&root, pred).unwrap();
            coord.retire(&root, pred).unwrap();
            assert_eq!((root.charged(), root.outstanding()), (0, 0));
        }
    }

    #[test]
    fn stream_target_registration_failures_preserve_existing_predecessor() {
        // coordination level: faulted registration of a second
        // Structural request on a Stream target (with its dependency
        // edge) must preserve the live predecessor and all charges.
        for fail_at in 1..=64 {
            let root = PageRoot::new(256 * 1024);
            let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
            let stream_effect = Effect {
                target: EffectTarget::Stream(SlotKey {
                    index: 0,
                    generation: 1,
                }),
                access: EffectAccess::Structural,
            };
            let pred = coord.register(&root, &[stream_effect], &[]).unwrap();
            let deps = [DepSpec {
                pred,
                required_success: false,
            }];
            let before = (root.charged(), root.outstanding());
            root.fail_after(fail_at);
            match coord.register(&root, &[stream_effect], &deps) {
                Err(Error::BackendFailure) => {
                    assert_eq!(
                        (root.charged(), root.outstanding()),
                        before,
                        "fault {fail_at}"
                    );
                    assert_eq!(coord.status(pred), Ok(RequestStatus::Pending));
                    let next = coord.register(&root, &[stream_effect], &deps).unwrap();
                    coord.cancel(&root, next).unwrap();
                    coord.retire(&root, next).unwrap();
                }
                Ok(next) => {
                    coord.cancel(&root, next).unwrap();
                    coord.retire(&root, next).unwrap();
                }
                Err(err) => panic!("unexpected error at fault {fail_at}: {err:?}"),
            }
            coord.cancel(&root, pred).unwrap();
            coord.retire(&root, pred).unwrap();
            assert_eq!((root.charged(), root.outstanding()), (0, 0));
        }
    }

    #[test]
    fn inline_scan_grants_ready_request_with_saturated_target_version() {
        let root = PageRoot::new(65536);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let id = coord
            .register(
                &root,
                &[Effect {
                    target: EffectTarget::RootGate,
                    access: EffectAccess::Read,
                }],
                &[],
            )
            .unwrap();
        let target = coord.find_target(EffectTarget::RootGate).unwrap();
        let queue = coord.targets.get_mut(target).unwrap().get_mut();
        queue.version = u64::MAX;
        queue.dirty_scan = true;

        assert_eq!(coord.scan_pending_with_versions(8), 1);
        assert_eq!(coord.status(id), Ok(RequestStatus::Granted));
        assert!(coord.targets.get(target).unwrap().get().dirty_scan);
        coord.cancel(&root, id).unwrap();
        coord.retire(&root, id).unwrap();
    }

    #[test]
    fn target_version_exhaustion_does_not_wrap_or_block_queue_progress() {
        let root = PageRoot::new(65536);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let effect = [Effect {
            target: EffectTarget::RootGate,
            access: EffectAccess::Write,
        }];
        let first = coord.register(&root, &effect, &[]).unwrap();
        let target = coord.requests.get(first.slot).unwrap().get().effects[0]
            .unwrap()
            .target_slot;
        coord.targets.get_mut(target).unwrap().get_mut().version = u64::MAX;
        let next = coord.register(&root, &effect, &[]).unwrap();
        assert_eq!(coord.targets.get(target).unwrap().get().version, u64::MAX);
        coord.cancel(&root, first).unwrap();
        assert_eq!(coord.targets.get(target).unwrap().get().version, u64::MAX);
        coord.scan_pending_with_versions(8);
        assert_eq!(coord.status(next), Ok(RequestStatus::Granted));
        assert!(coord.targets.get(target).unwrap().get().dirty_scan);
        coord.cancel(&root, next).unwrap();
        coord.retire(&root, first).unwrap();
        coord.retire(&root, next).unwrap();
        assert_eq!((root.charged(), root.outstanding()), (0, 0));
    }

    #[test]
    fn failed_holder_outcome_survives_later_successful_release() {
        let root = PageRoot::new(65536);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let req = coord
            .register(
                &root,
                &[Effect {
                    target: EffectTarget::RootGate,
                    access: EffectAccess::Write,
                }],
                &[],
            )
            .unwrap();
        assert!(coord.try_grant(req).unwrap());
        coord.accept_with_holders(req, 2).unwrap();
        assert_eq!(
            coord.release_one_holder(&root, req, Err(Error::Quarantined), false),
            Ok(None)
        );
        assert_eq!(
            coord.release_one_holder(&root, req, Ok(()), false),
            Ok(Some(Err(Error::Quarantined)))
        );
        assert_eq!(
            coord.status(req),
            Ok(RequestStatus::Committed(Err(Error::Quarantined)))
        );
        coord.retire(&root, req).unwrap();
        assert_eq!(root.charged(), 0);
    }

    #[test]
    fn cancellation_fanout_releases_all_effects() {
        for count in [127, 128, 129, 256] {
            let root = PageRoot::new(4 * 1024 * 1024);
            let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
            let pred = coord
                .register(
                    &root,
                    &[Effect {
                        target: EffectTarget::RootGate,
                        access: EffectAccess::Read,
                    }],
                    &[],
                )
                .unwrap();
            let mut children = Vec::new();
            for index in 0..count {
                let target = EffectTarget::Object(SlotKey {
                    index,
                    generation: 1,
                });
                let child = coord
                    .register(
                        &root,
                        &[Effect {
                            target,
                            access: EffectAccess::Write,
                        }],
                        &[DepSpec {
                            pred,
                            required_success: true,
                        }],
                    )
                    .unwrap();
                children.push((child, target));
            }
            coord.cancel(&root, pred).unwrap();
            for (child, target) in children {
                assert_eq!(coord.status(child).unwrap(), RequestStatus::Canceled);
                assert_eq!(
                    coord.requests.get(child.slot).unwrap().get().effect_count,
                    0,
                    "unreleased target {target:?} at fanout {count}"
                );
                coord.retire(&root, child).unwrap();
            }
            coord.retire(&root, pred).unwrap();
            assert_eq!(root.charged(), 0);
        }
    }

    #[test]
    fn cancellation_chain_and_diamond_release_every_effect_without_allocation() {
        let root = PageRoot::new(8 * 1024 * 1024);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let mut requests = Vec::new();
        let effect = |index| {
            [Effect {
                target: EffectTarget::Object(SlotKey {
                    index,
                    generation: 1,
                }),
                access: EffectAccess::Write,
            }]
        };
        let first = coord.register(&root, &effect(0), &[]).unwrap();
        requests.push(first);
        let mut prev = first;
        for index in 1..=300 {
            let next = coord
                .register(
                    &root,
                    &effect(index),
                    &[DepSpec {
                        pred: prev,
                        required_success: true,
                    }],
                )
                .unwrap();
            requests.push(next);
            prev = next;
        }
        let left = coord
            .register(
                &root,
                &effect(301),
                &[DepSpec {
                    pred: first,
                    required_success: true,
                }],
            )
            .unwrap();
        let right = coord
            .register(
                &root,
                &effect(302),
                &[DepSpec {
                    pred: first,
                    required_success: true,
                }],
            )
            .unwrap();
        let diamond = coord
            .register(
                &root,
                &effect(303),
                &[
                    DepSpec {
                        pred: left,
                        required_success: true,
                    },
                    DepSpec {
                        pred: right,
                        required_success: true,
                    },
                ],
            )
            .unwrap();
        requests.extend([left, right, diamond]);
        root.fail_after(1);
        coord.cancel(&root, first).unwrap();
        for id in requests.iter().copied() {
            assert_eq!(coord.status(id).unwrap(), RequestStatus::Canceled);
            assert_eq!(coord.requests.get(id.slot).unwrap().get().effect_count, 0);
        }
        for id in requests.into_iter().rev() {
            coord.retire(&root, id).unwrap();
        }
        assert_eq!(root.charged(), 0);
    }

    #[test]
    fn pending_writer_cannot_be_bypassed_by_late_reader() {
        let root = PageRoot::new(65536);
        let inst = Instance::new().issue().unwrap();
        let mut coord = CoordEngine::new(inst);
        let obj = EffectTarget::Object(SlotKey {
            index: 0,
            generation: 1,
        });

        let r1 = coord
            .register(
                &root,
                &[Effect {
                    target: obj,
                    access: EffectAccess::Read,
                }],
                &[],
            )
            .unwrap();
        assert!(coord.try_grant(r1).unwrap());
        coord.accept(r1).unwrap();

        let w = coord
            .register(
                &root,
                &[Effect {
                    target: obj,
                    access: EffectAccess::Write,
                }],
                &[],
            )
            .unwrap();
        assert!(!coord.try_grant(w).unwrap());

        // Late reader registers AFTER pending writer `w`: must NOT bypass `w`!
        let r2 = coord
            .register(
                &root,
                &[Effect {
                    target: obj,
                    access: EffectAccess::Read,
                }],
                &[],
            )
            .unwrap();
        assert!(!coord.try_grant(r2).unwrap());

        // When r1 finishes, w can now be granted, while r2 still waits behind w.
        coord.commit_and_release(&root, r1, Ok(())).unwrap();
        assert!(!coord.try_grant(r2).unwrap());
        assert!(coord.try_grant(w).unwrap());
        coord.accept(w).unwrap();
        assert!(!coord.try_grant(r2).unwrap());

        // When w finishes, r2 is granted!
        coord.commit_and_release(&root, w, Ok(())).unwrap();
        assert!(coord.try_grant(r2).unwrap());
        coord.accept(r2).unwrap();
        coord.commit_and_release(&root, r2, Ok(())).unwrap();

        coord.retire(&root, r1).unwrap();
        coord.retire(&root, w).unwrap();
        coord.retire(&root, r2).unwrap();
        assert_eq!((root.charged(), root.outstanding()), (0, 0));
    }

    #[test]
    fn multi_resource_all_or_none_and_cancel_cascade() {
        let root = PageRoot::new(65536);
        let inst = Instance::new().issue().unwrap();
        let mut coord = CoordEngine::new(inst);
        let a = EffectTarget::Object(SlotKey {
            index: 1,
            generation: 1,
        });
        let b = EffectTarget::Object(SlotKey {
            index: 2,
            generation: 1,
        });

        let hold_b = coord
            .register(
                &root,
                &[Effect {
                    target: b,
                    access: EffectAccess::Write,
                }],
                &[],
            )
            .unwrap();
        assert!(coord.try_grant(hold_b).unwrap());
        coord.accept(hold_b).unwrap();

        // Multi-resource request on (a, b): `b` is busy, so `a` must NOT be
        // partially granted; a separate reader on `a` ahead/or wait: `ab` is
        // registered on `a` and `b`, so `ab` is pending (not granted).
        let ab = coord
            .register(
                &root,
                &[
                    Effect {
                        target: a,
                        access: EffectAccess::Write,
                    },
                    Effect {
                        target: b,
                        access: EffectAccess::Write,
                    },
                ],
                &[],
            )
            .unwrap();
        assert!(!coord.try_grant(ab).unwrap());

        // Dependent request requiring `ab` to succeed.
        let dep_req = coord
            .register(
                &root,
                &[Effect {
                    target: a,
                    access: EffectAccess::Read,
                }],
                &[DepSpec {
                    pred: ab,
                    required_success: true,
                }],
            )
            .unwrap();

        // Accepted `hold_b` cannot be canceled.
        assert_eq!(coord.cancel(&root, hold_b), Err(Error::Conflict));

        // Canceling unaccepted `ab` releases its claim on `a` and cascades to `dep_req`.
        coord.cancel(&root, ab).unwrap();
        assert_eq!(coord.status(ab).unwrap(), RequestStatus::Canceled);
        assert_eq!(coord.status(dep_req).unwrap(), RequestStatus::Canceled);

        coord.commit_and_release(&root, hold_b, Ok(())).unwrap();
        coord.retire(&root, hold_b).unwrap();
        coord.retire(&root, ab).unwrap();
        coord.retire(&root, dep_req).unwrap();
        assert_eq!((root.charged(), root.outstanding()), (0, 0));
    }

    #[test]
    fn registration_fault_injection_rolls_back_cleanly() {
        for fail_step in 1..=7 {
            let root = PageRoot::new(65536);
            let inst = Instance::new().issue().unwrap();
            let mut coord = CoordEngine::new(inst);
            let obj = EffectTarget::Object(SlotKey {
                index: 0,
                generation: 1,
            });
            root.fail_after(fail_step);
            assert_eq!(
                coord.register(
                    &root,
                    &[Effect {
                        target: obj,
                        access: EffectAccess::Write,
                    }],
                    &[],
                ),
                Err(Error::BackendFailure)
            );
            assert!(!coord.has_live_requests());
            coord.teardown(&root);
            assert_eq!((root.charged(), root.outstanding()), (0, 0));
        }
    }

    #[test]
    fn deterministic_interleaving_schedule_preserves_exclusion_and_conserves_budget() {
        // Exhaustively step across distinct action schedules combining
        // register(R/W), try_grant, accept, cancel, commit, and retire over two objects.
        for seed in 0u64..16 {
            let root = PageRoot::new(65536);
            let inst = Instance::new().issue().unwrap();
            let mut coord = CoordEngine::new(inst);
            let o1 = EffectTarget::Object(SlotKey {
                index: 1,
                generation: 1,
            });
            let o2 = EffectTarget::Object(SlotKey {
                index: 2,
                generation: 1,
            });

            // Intra-request conflict rejected without leaking slots.
            assert_eq!(
                coord.register(
                    &root,
                    &[
                        Effect {
                            target: o1,
                            access: EffectAccess::Write,
                        },
                        Effect {
                            target: o1,
                            access: EffectAccess::Read,
                        },
                    ],
                    &[],
                ),
                Err(Error::Conflict)
            );

            let r1 = coord
                .register(
                    &root,
                    &[Effect {
                        target: o1,
                        access: EffectAccess::Read,
                    }],
                    &[],
                )
                .unwrap();
            let r2 = coord
                .register(
                    &root,
                    &[Effect {
                        target: o2,
                        access: EffectAccess::Write,
                    }],
                    &[],
                )
                .unwrap();
            let rw = coord
                .register(
                    &root,
                    &[
                        Effect {
                            target: o2,
                            access: EffectAccess::Read,
                        },
                        Effect {
                            target: o1,
                            access: EffectAccess::Write,
                        },
                    ],
                    &[],
                )
                .unwrap();

            // Schedule order variations determined by bits of `seed`.
            if seed & 1 == 0 {
                assert!(coord.try_grant(r1).unwrap());
                assert!(coord.try_grant(r2).unwrap());
            } else {
                assert!(coord.try_grant(r2).unwrap());
                assert!(coord.try_grant(r1).unwrap());
            }
            // Disjoint r1 and r2 both grant, but overlapping multi-resource rw must wait.
            assert!(!coord.try_grant(rw).unwrap());

            if seed & 2 == 0 {
                coord.accept(r1).unwrap();
                coord.accept(r2).unwrap();
            } else {
                coord.accept(r2).unwrap();
                coord.accept(r1).unwrap();
            }
            // Releasing only r1 keeps rw blocked because r2 still conflicts on o2.
            if seed & 4 == 0 {
                coord.commit_and_release(&root, r1, Ok(())).unwrap();
                assert!(!coord.try_grant(rw).unwrap());
                coord.commit_and_release(&root, r2, Ok(())).unwrap();
            } else {
                coord.commit_and_release(&root, r2, Ok(())).unwrap();
                assert!(!coord.try_grant(rw).unwrap());
                coord.commit_and_release(&root, r1, Ok(())).unwrap();
            }

            if seed & 8 == 0 {
                assert!(coord.try_grant(rw).unwrap());
                coord.accept(rw).unwrap();
                assert_eq!(coord.cancel(&root, rw), Err(Error::Conflict));
                coord.commit_and_release(&root, rw, Ok(())).unwrap();
            } else {
                coord.cancel(&root, rw).unwrap();
                assert_eq!(coord.status(rw).unwrap(), RequestStatus::Canceled);
            }

            coord.retire(&root, r1).unwrap();
            coord.retire(&root, r2).unwrap();
            coord.retire(&root, rw).unwrap();
            assert!(!coord.has_live_requests());
            assert_eq!((root.charged(), root.outstanding()), (0, 0));
        }
    }

    #[test]
    fn helping_cycle_rejection_and_direct_handover() {
        let root = PageRoot::new(65536);
        let inst = Instance::new().issue().unwrap();
        let mut coord = CoordEngine::new(inst);
        let t1 = EffectTarget::Object(SlotKey {
            index: 10,
            generation: 1,
        });

        let r1 = coord
            .register(
                &root,
                &[Effect {
                    target: t1,
                    access: EffectAccess::Write,
                }],
                &[],
            )
            .unwrap();
        assert!(coord.is_fast_bypass_eligible(r1));
        assert!(coord.try_grant(r1).unwrap());
        coord.accept(r1).unwrap();

        // Second request waits behind `r1`; scan bypass must be false because writer ahead.
        let r2 = coord
            .register(
                &root,
                &[Effect {
                    target: t1,
                    access: EffectAccess::Write,
                }],
                &[],
            )
            .unwrap();
        assert!(!coord.is_fast_bypass_eligible(r2));

        // Third request depends on r2; adding r3 -> r2 rejects hard cycle.
        let r3 = coord
            .register(
                &root,
                &[Effect {
                    target: t1,
                    access: EffectAccess::Read,
                }],
                &[DepSpec {
                    pred: r2,
                    required_success: true,
                }],
            )
            .unwrap();
        assert_eq!(
            coord.add_dependency(&root, r3, r2, true),
            Err(Error::CycleDetected)
        );
        assert_eq!(
            coord.add_dependency(&root, r2, r2, true),
            Err(Error::CycleDetected)
        );

        // Releasing r1 performs direct conflict-aware handover to r2 immediately!
        coord.commit_and_release(&root, r1, Ok(())).unwrap();
        assert_eq!(coord.status(r2).unwrap(), RequestStatus::Granted);
        // Meanwhile r3 must wait for r2 AND cannot bypass pending writer r2.
        assert_eq!(coord.status(r3).unwrap(), RequestStatus::Pending);

        coord.accept(r2).unwrap();
        coord.commit_and_release(&root, r2, Ok(())).unwrap();
        // Direct handover / dependency priority unblocks r3!
        let _ = coord.help_pending(4);
        assert_eq!(coord.status(r3).unwrap(), RequestStatus::Granted);
        coord.accept(r3).unwrap();
        coord.commit_and_release(&root, r3, Ok(())).unwrap();

        coord.retire(&root, r1).unwrap();
        coord.retire(&root, r2).unwrap();
        coord.retire(&root, r3).unwrap();
        assert_eq!((root.charged(), root.outstanding()), (0, 0));
    }

    #[test]
    fn coord_empty_9_and_16_effects_with_every_step_fault_injection() {
        for n_eff in [7usize, 8, 9, 15, 16] {
            let effects: Vec<Effect> = (0..n_eff)
                .map(|i| Effect {
                    target: EffectTarget::Object(SlotKey {
                        index: i,
                        generation: 1,
                    }),
                    access: EffectAccess::Write,
                })
                .collect();

            // Probe total allocations for n_eff on empty CoordEngine and fail every single one.
            let probe_root = PageRoot::new(512 * 1024);
            let inst = Instance::new().issue().unwrap();
            let mut probe = CoordEngine::new(inst);
            let id = probe.register(&probe_root, &effects, &[]).unwrap();
            let calls = probe_root.backend_calls();
            probe.cancel(&probe_root, id).unwrap();
            probe.retire(&probe_root, id).unwrap();
            probe.teardown(&probe_root);
            assert_eq!((probe_root.charged(), probe_root.outstanding()), (0, 0));

            for fail_step in 1..=calls {
                let root = PageRoot::new(512 * 1024);
                let mut coord = CoordEngine::new(inst);
                root.fail_after(fail_step);
                let res = coord.register(&root, &effects, &[]);
                assert_eq!(res, Err(Error::BackendFailure));
                assert!(!coord.has_live_requests());
                coord.teardown(&root);
                assert_eq!((root.charged(), root.outstanding()), (0, 0));
            }
        }
    }
    #[test]
    fn proven_bypass_grants_without_reading_queue_predecessors() {
        let root = PageRoot::new(65536);
        let mut coord = CoordEngine::new(Instance::new().issue().unwrap());
        let effect = Effect {
            target: EffectTarget::RootGate,
            access: EffectAccess::Read,
        };
        let earlier = coord.register(&root, &[effect], &[]).unwrap();
        let later = coord.register(&root, &[effect], &[]).unwrap();
        assert!(coord.try_grant_inner(later, true).unwrap());
        assert_eq!(coord.status(earlier), Ok(RequestStatus::Pending));
        let writer = coord
            .register(
                &root,
                &[Effect {
                    access: EffectAccess::Write,
                    ..effect
                }],
                &[],
            )
            .unwrap();
        assert!(!coord.try_grant_inner(writer, true).unwrap());
        for id in [earlier, later, writer] {
            coord.cancel(&root, id).unwrap();
            coord.retire(&root, id).unwrap();
        }
    }

    // F01/F04 unit-level proof checks (Miri-compatible selection).
    #[test]
    fn prove_waits_detects_accepted_owner_through_dependency() {
        let root = PageRoot::new(65536);
        let instance = Instance::new().issue().unwrap();
        let mut coord = CoordEngine::new(instance);
        let slot = |index: usize| SlotKey {
            index,
            generation: 1,
        };
        let read = |index: usize| Effect {
            target: EffectTarget::Object(slot(index)),
            access: EffectAccess::Read,
        };
        let write = |index: usize| Effect {
            target: EffectTarget::Object(slot(index)),
            access: EffectAccess::Write,
        };
        let rx = coord.register(&root, &[read(0)], &[]).unwrap();
        assert!(coord.try_grant(rx).unwrap());
        coord.accept_with_holders(rx, 1).unwrap();
        let token = crate::reentrancy::ReentryToken::record_request(instance, slot(0), false, rx);
        let ry = coord
            .register(
                &root,
                &[read(1)],
                &[DepSpec {
                    pred: rx,
                    required_success: true,
                }],
            )
            .unwrap();
        let w = coord.register(&root, &[write(1)], &[]).unwrap();
        let (held, overflow) = crate::reentrancy::held_entries(instance);
        assert!(!overflow);
        assert_eq!(coord.prove_waits(w, &held), WaitProof::SelfCycle);
        drop(token);
        coord.cancel(&root, w).unwrap();
        coord.cancel(&root, ry).unwrap();
        coord.release_one_holder(&root, rx, Ok(()), false).unwrap();
        for id in [w, ry, rx] {
            coord.retire(&root, id).unwrap();
        }
        assert_eq!((root.charged(), root.outstanding()), (0, 0));
    }

    #[test]
    fn prove_waits_ignores_nonconflicting_predecessor() {
        let root = PageRoot::new(65536);
        let instance = Instance::new().issue().unwrap();
        let mut coord = CoordEngine::new(instance);
        let slot = |index: usize| SlotKey {
            index,
            generation: 1,
        };
        let read = |index: usize| Effect {
            target: EffectTarget::Object(slot(index)),
            access: EffectAccess::Read,
        };
        let write = |index: usize| Effect {
            target: EffectTarget::Object(slot(index)),
            access: EffectAccess::Write,
        };
        // Predecessor batch holds write(0) + read(1); my batch wants
        // read(1) + read(2). The read(1) pair is compatible, so the
        // write(0) effect must not be reached through this edge.
        let t1 = coord.register(&root, &[write(0), read(1)], &[]).unwrap();
        let mine = coord.register(&root, &[read(1), read(2)], &[]).unwrap();
        let token = crate::reentrancy::ReentryToken::record(instance, slot(0), true);
        let (held, overflow) = crate::reentrancy::held_entries(instance);
        assert!(!overflow);
        assert_eq!(coord.prove_waits(mine, &held), WaitProof::NoCycle);
        drop(token);
        coord.cancel(&root, t1).unwrap();
        coord.cancel(&root, mine).unwrap();
        coord.retire(&root, t1).unwrap();
        coord.retire(&root, mine).unwrap();
        assert_eq!((root.charged(), root.outstanding()), (0, 0));
    }

    // G01/G02/G06: successor invalidation precision, work accounting,
    // and the three WaitProof outcomes.
    #[test]
    fn successor_lanes_skips_compatible_queue_successor() {
        let root = PageRoot::new(65536);
        let instance = Instance::new().issue().unwrap();
        let mut coord = CoordEngine::new(instance);
        let slot = |index: usize| SlotKey {
            index,
            generation: 1,
        };
        let read = |index: usize| Effect {
            target: EffectTarget::Object(slot(index)),
            access: EffectAccess::Read,
        };
        let write = |index: usize| Effect {
            target: EffectTarget::Object(slot(index)),
            access: EffectAccess::Write,
        };
        let base = coord.register(&root, &[read(1)], &[]).unwrap();
        let compat = coord.register(&root, &[read(1)], &[]).unwrap();
        let conflict = coord.register(&root, &[write(1)], &[]).unwrap();
        for id in [base, compat, conflict] {
            coord.defer_object_grant(id);
        }
        // read/read never blocks the grant scan, so a proof can never
        // reach `compat` through `base`; its lane must not be published
        // (and traversal must not continue through it).
        let lanes = coord.successor_lanes(base);
        assert_eq!(lanes & (1 << compat.wait_lane()), 0, "lanes={lanes:#06x}");
        assert_ne!(lanes & (1 << base.wait_lane()), 0);
        assert_ne!(lanes & (1 << conflict.wait_lane()), 0);
        for id in [base, compat, conflict] {
            coord.cancel(&root, id).unwrap();
            coord.retire(&root, id).unwrap();
        }
        assert_eq!((root.charged(), root.outstanding()), (0, 0));
    }

    #[test]
    fn successor_lanes_many_compatible_reads_do_not_broadcast() {
        // G01 counterexample shape: hundreds of compatible readers
        // queued behind base must not exhaust the vertex budget and
        // force an all-lane broadcast.
        let root = PageRoot::new(4_000_000);
        let instance = Instance::new().issue().unwrap();
        let mut coord = CoordEngine::new(instance);
        let eff = Effect {
            target: EffectTarget::Object(SlotKey {
                index: 9,
                generation: 1,
            }),
            access: EffectAccess::Read,
        };
        let base = coord.register(&root, &[eff], &[]).unwrap();
        coord.defer_object_grant(base);
        let mut readers = Vec::new();
        for _ in 0..280 {
            let r = coord.register(&root, &[eff], &[]).unwrap();
            coord.defer_object_grant(r);
            readers.push(r);
        }
        let lanes = coord.successor_lanes(base);
        assert_eq!(
            lanes,
            1 << base.wait_lane(),
            "compatible-only queue must not broadcast: lanes={lanes:#06x}"
        );
        coord.cancel(&root, base).unwrap();
        for r in readers {
            coord.cancel(&root, r).unwrap();
            coord.retire(&root, r).unwrap();
        }
        coord.retire(&root, base).unwrap();
        assert_eq!((root.charged(), root.outstanding()), (0, 0));
    }

    #[test]
    fn prove_waits_budget_exhausted_on_long_conflicting_chain() {
        let root = PageRoot::new(4_000_000);
        let instance = Instance::new().issue().unwrap();
        let mut coord = CoordEngine::new(instance);
        let eff = Effect {
            target: EffectTarget::Object(SlotKey {
                index: 0,
                generation: 1,
            }),
            access: EffectAccess::Write,
        };
        let mut writers = Vec::new();
        for _ in 0..200 {
            writers.push(coord.register(&root, &[eff], &[]).unwrap());
        }
        let last = *writers.last().unwrap();
        let (held, overflow) = crate::reentrancy::held_entries(instance);
        assert!(!overflow);
        assert_eq!(coord.prove_waits(last, &held), WaitProof::BudgetExhausted);
        for id in writers {
            coord.cancel(&root, id).unwrap();
            coord.retire(&root, id).unwrap();
        }
        assert_eq!((root.charged(), root.outstanding()), (0, 0));
    }

    #[test]
    fn successor_lanes_follows_semantic_chain_and_skips_resolved() {
        let root = PageRoot::new(65536);
        let instance = Instance::new().issue().unwrap();
        let mut coord = CoordEngine::new(instance);
        let slot = |index: usize| SlotKey {
            index,
            generation: 1,
        };
        let read = |index: usize| Effect {
            target: EffectTarget::Object(slot(index)),
            access: EffectAccess::Read,
        };
        let a = coord.register(&root, &[read(0)], &[]).unwrap();
        let b = coord
            .register(
                &root,
                &[read(1)],
                &[DepSpec {
                    pred: a,
                    required_success: true,
                }],
            )
            .unwrap();
        let c = coord
            .register(
                &root,
                &[read(2)],
                &[DepSpec {
                    pred: b,
                    required_success: true,
                }],
            )
            .unwrap();
        let d = coord
            .register(
                &root,
                &[read(3)],
                &[DepSpec {
                    pred: a,
                    required_success: true,
                }],
            )
            .unwrap();
        for id in [a, b, c, d] {
            coord.defer_object_grant(id);
        }
        coord.cancel(&root, d).unwrap();
        let lanes = coord.successor_lanes(a);
        for id in [a, b, c] {
            assert_ne!(lanes & (1 << id.wait_lane()), 0, "missing lane for {id:?}");
        }
        assert_eq!(
            lanes & (1 << d.wait_lane()),
            0,
            "resolved edge must be skipped"
        );
        // Canceling `a` cascades to required dependents b and c.
        for id in [a, b, c] {
            let _ = coord.cancel(&root, id);
        }
        for id in [a, b, c, d] {
            coord.retire(&root, id).unwrap();
        }
        assert_eq!((root.charged(), root.outstanding()), (0, 0));
    }

    #[test]
    fn add_dependency_distinguishes_inserted_from_noop() {
        let root = PageRoot::new(65536);
        let instance = Instance::new().issue().unwrap();
        let mut coord = CoordEngine::new(instance);
        let eff = |index: usize| Effect {
            target: EffectTarget::Object(SlotKey {
                index,
                generation: 1,
            }),
            access: EffectAccess::Read,
        };
        // Already-terminal optional predecessor: no edge is linked.
        let dead = coord.register(&root, &[eff(0)], &[]).unwrap();
        coord.cancel(&root, dead).unwrap();
        let succ = coord.register(&root, &[eff(1)], &[]).unwrap();
        let noop = coord
            .add_dependency_reconciling(&root, dead, succ, false, |_, _| {})
            .unwrap();
        assert!(matches!(noop, DependencyOutcome::NoOp));
        // Live predecessor: the edge is inserted (callers publish then).
        let live = coord.register(&root, &[eff(2)], &[]).unwrap();
        let inserted = coord
            .add_dependency_reconciling(&root, live, succ, true, |_, _| {})
            .unwrap();
        assert!(matches!(inserted, DependencyOutcome::Inserted));
        // Already-failed required predecessor: succ is canceled and
        // the outcome carries the cancellation events (no edge).
        let succ3 = coord.register(&root, &[eff(3)], &[]).unwrap();
        let canceled = coord
            .add_dependency_reconciling(&root, dead, succ3, true, |_, _| {})
            .unwrap();
        assert!(matches!(canceled, DependencyOutcome::Canceled(_)));
        for id in [dead, live, succ, succ3] {
            let _ = coord.cancel(&root, id);
            coord.retire(&root, id).unwrap();
        }
        assert_eq!((root.charged(), root.outstanding()), (0, 0));
    }

    // H04.1: mixed queue -> semantic -> accepted-owner chain, with
    // disjoint vs overlapping byte-range queue edges.
    #[test]
    fn prove_waits_mixed_chain_and_byte_range_edges() {
        let root = PageRoot::new(65536);
        let instance = Instance::new().issue().unwrap();
        let mut coord = CoordEngine::new(instance);
        let slot = |index: usize| SlotKey {
            index,
            generation: 1,
        };
        let accepted = coord
            .register(
                &root,
                &[Effect {
                    target: EffectTarget::Object(slot(0)),
                    access: EffectAccess::Read,
                }],
                &[],
            )
            .unwrap();
        assert!(coord.try_grant(accepted).unwrap());
        coord.accept_with_holders(accepted, 1).unwrap();
        let token =
            crate::reentrancy::ReentryToken::record_request(instance, slot(0), false, accepted);
        let mid = coord
            .register(
                &root,
                &[Effect {
                    target: EffectTarget::Object(slot(1)),
                    access: EffectAccess::ByteRangeWrite { start: 0, len: 16 },
                }],
                &[DepSpec {
                    pred: accepted,
                    required_success: true,
                }],
            )
            .unwrap();
        let disjoint = coord
            .register(
                &root,
                &[Effect {
                    target: EffectTarget::Object(slot(1)),
                    access: EffectAccess::ByteRangeRead {
                        start: 100,
                        len: 16,
                    },
                }],
                &[],
            )
            .unwrap();
        let overlapping = coord
            .register(
                &root,
                &[Effect {
                    target: EffectTarget::Object(slot(1)),
                    access: EffectAccess::ByteRangeRead { start: 8, len: 8 },
                }],
                &[],
            )
            .unwrap();
        let (held, overflow) = crate::reentrancy::held_entries(instance);
        assert!(!overflow);
        // Disjoint ranges do not conflict: the queue edge to `mid` --
        // and through it the semantic edge to the accepted owner --
        // is not traversed.
        assert_eq!(coord.prove_waits(disjoint, &held), WaitProof::NoCycle);
        // Overlapping ranges conflict: queue edge to `mid`, then its
        // semantic predecessor `accepted` is owned by this thread.
        assert_eq!(coord.prove_waits(overlapping, &held), WaitProof::SelfCycle);
        drop(token);
        coord
            .release_one_holder(&root, accepted, Ok(()), false)
            .unwrap();
        for id in [accepted, mid, disjoint, overlapping] {
            let _ = coord.cancel(&root, id);
            coord.retire(&root, id).unwrap();
        }
        assert_eq!((root.charged(), root.outstanding()), (0, 0));
    }

    // H04.2: successor walk unit-exhaustion returns the all-lane
    // fallback instead of a precise mask that omits the writer
    // queued after thousands of compatible readers.
    #[test]
    fn successor_lanes_unit_exhaustion_falls_back_to_broadcast() {
        let root = PageRoot::new(64_000_000);
        let instance = Instance::new().issue().unwrap();
        let mut coord = CoordEngine::new(instance);
        let target = EffectTarget::Object(SlotKey {
            index: 9,
            generation: 1,
        });
        let read = Effect {
            target,
            access: EffectAccess::Read,
        };
        let base = coord.register(&root, &[read], &[]).unwrap();
        coord.defer_object_grant(base);
        let mut readers = Vec::new();
        for _ in 0..8300 {
            let r = coord.register(&root, &[read], &[]).unwrap();
            coord.defer_object_grant(r);
            readers.push(r);
        }
        let writer = coord
            .register(
                &root,
                &[Effect {
                    target,
                    access: EffectAccess::Write,
                }],
                &[],
            )
            .unwrap();
        coord.defer_object_grant(writer);
        assert_eq!(coord.successor_lanes(base), u16::MAX);
        coord.cancel(&root, base).unwrap();
        coord.retire(&root, base).unwrap();
        coord.cancel(&root, writer).unwrap();
        coord.retire(&root, writer).unwrap();
        for r in readers {
            coord.cancel(&root, r).unwrap();
            coord.retire(&root, r).unwrap();
        }
        assert_eq!((root.charged(), root.outstanding()), (0, 0));
    }

    // H04.3: proof budget exhaustion with an actual lease holder on
    // this thread (not an empty snapshot); charges return to
    // baseline after teardown.
    #[test]
    fn prove_waits_budget_exhausted_with_actual_lease_holder() {
        let root = PageRoot::new(4_000_000);
        let instance = Instance::new().issue().unwrap();
        let mut coord = CoordEngine::new(instance);
        let token = crate::reentrancy::ReentryToken::record(
            instance,
            SlotKey {
                index: 9,
                generation: 1,
            },
            true,
        );
        let eff = Effect {
            target: EffectTarget::Object(SlotKey {
                index: 0,
                generation: 1,
            }),
            access: EffectAccess::Write,
        };
        let mut writers = Vec::new();
        for _ in 0..200 {
            writers.push(coord.register(&root, &[eff], &[]).unwrap());
        }
        let last = *writers.last().unwrap();
        let (held, overflow) = crate::reentrancy::held_entries(instance);
        assert!(!overflow);
        assert!(
            held.iter().flatten().any(|h| h.owner.is_none()),
            "actual fast-path lease must be in the snapshot"
        );
        assert_eq!(coord.prove_waits(last, &held), WaitProof::BudgetExhausted);
        drop(token);
        for id in writers {
            coord.cancel(&root, id).unwrap();
            coord.retire(&root, id).unwrap();
        }
        assert_eq!((root.charged(), root.outstanding()), (0, 0));
    }
}
