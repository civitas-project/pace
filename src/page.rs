#[cfg(test)]
use crate::backend::SharedOwned;
use crate::backend::{
    RawAllocation, RawOwned, StagedRawAllocation, StagedRawOwned, slot_ptr_for_extent,
};
use crate::identity::{ExtentId, ExtentIdIssuer, Instance, InstanceId};
use crate::resource::PageRoot;
use crate::slab::{SlotKey, SlotTable, StagedSlots};
use crate::{CheckedLayout, Error};

#[cfg(test)]
use crate::sync_adapter::Mutex;
use std::cmp::Ordering;
#[cfg(test)]
use std::fmt;
use std::ptr::NonNull;

/// Canonical record key: instance + stable extent ID + canonical slot handle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Key(
    pub(crate) InstanceId,
    pub(crate) ExtentId,
    pub(crate) SlotKey,
);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct AllocatedExtent {
    pub(crate) key: Key,
    pub(crate) offset: usize,
    pub(crate) len: usize,
}

/// Owning handle to an allocated extent. Non-`Copy`: exactly one owner per
/// extent. Explicit `release` or `Drop` consumes the linear key once and frees
/// the extent without allocating.
#[cfg(test)]
struct ExtentOwner<'a> {
    state: SharedOwned<'a, Mutex<PageState<'a>>>,
    key: Option<Key>,
    offset: usize,
}

#[cfg(test)]
impl fmt::Debug for ExtentOwner<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExtentOwner")
            .field("key", &self.key)
            .field("offset", &self.offset)
            .finish()
    }
}

#[cfg(test)]
impl Drop for ExtentOwner<'_> {
    fn drop(&mut self) {
        let Some(key) = self.key.take() else {
            return;
        };
        match self.state.get().lock() {
            Ok(mut state) => {
                let root = state.root;
                let _ = state.core.release_key(root, key);
            }
            Err(poisoned) => {
                // Do not blindly resume potentially corrupt metadata and do not
                // panic in Drop; retain the extent/page fail-closed.
                drop(poisoned);
            }
        }
    }
}

/// Lifecycle state of an extent: free (available) or occupied (allocated).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExtentState {
    Free,
    Occupied,
}

/// Canonical extent record: the single authoritative record for one extent.
/// Every extent, free or occupied, has exactly one canonical record,
/// identified by a stable `ExtentId`. Free indexes refer to it by ID.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ExtentRecord {
    id: ExtentId,
    offset: usize,
    len: usize,
    state: ExtentState,
}

/// Charged O(1) segmented pool of canonical extent records.
///
/// Each canonical record is individually charged as an `Owned<CanonicalNode>`
/// inside a charged segmented `SlotTable` (`O(1)` lookup/insert/remove by
/// `SlotKey`), while `ExtentId`s remain independent monotonic logical identities
/// (retiring at `u64::MAX`).
struct CanonicalPool {
    table: SlotTable<RawOwned<CanonicalNode>>,
}

struct CanonicalNode {
    record: ExtentRecord,
    reserved_offset: Option<RawOwned<OffsetNode>>,
    reserved_size: Option<RawOwned<SizeNode>>,
}

impl CanonicalPool {
    fn new() -> Self {
        Self {
            table: SlotTable::new(),
        }
    }

    fn prepare_slots<'r>(
        &self,
        root: &'r PageRoot,
        count: usize,
    ) -> Result<StagedSlots<'r, RawOwned<CanonicalNode>>, Error> {
        self.table.prepare(root, count)
    }

    fn insert_record<'r>(
        root: &'r PageRoot,
        id: ExtentId,
        offset: usize,
        len: usize,
        state: ExtentState,
    ) -> Result<StagedRawOwned<'r, CanonicalNode>, Error> {
        let record = ExtentRecord {
            id,
            offset,
            len,
            state,
        };
        StagedRawOwned::allocate(
            root,
            CanonicalNode {
                record,
                reserved_offset: None,
                reserved_size: None,
            },
        )
        .map_err(|(e, _)| e)
    }

    fn publish(
        &mut self,
        staged: &mut StagedSlots<'_, RawOwned<CanonicalNode>>,
        record: RawOwned<CanonicalNode>,
    ) -> SlotKey {
        self.table.commit_one(staged, record)
    }

    fn get(&self, slot: SlotKey) -> Option<&ExtentRecord> {
        self.table.get(slot).map(|node| &node.get().record)
    }

    fn get_mut(&mut self, slot: SlotKey) -> Option<&mut ExtentRecord> {
        self.node_mut(slot).map(|node| &mut node.record)
    }

    fn node_mut(&mut self, slot: SlotKey) -> Option<&mut CanonicalNode> {
        self.table.get_mut(slot).map(|node| node.get_mut())
    }

    fn remove(&mut self, root: &PageRoot, slot: SlotKey) -> bool {
        let Some(mut node) = self.table.remove(slot) else {
            return false;
        };
        if let Some(off) = node.get_mut().reserved_offset.take() {
            free_offset_tree(off, root);
        }
        if let Some(sz) = node.get_mut().reserved_size.take() {
            free_size_tree(sz, root);
        }
        node.drop_and_free(root.backend(), root.ledger());
        true
    }

    fn teardown(&mut self, root: &PageRoot) {
        self.table.teardown_with(root, |mut node| {
            let n = node.get_mut();
            if let Some(off) = n.reserved_offset.take() {
                free_offset_tree(off, root);
            }
            if let Some(sz) = n.reserved_size.take() {
                free_size_tree(sz, root);
            }
            node.drop_and_free(root.backend(), root.ledger());
        });
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.table.len()
    }
}

/// Offset-tree node: ordered by `offset`; refers to the canonical record by
/// `slot` (O(1) lookup) and `id`. Only the ordering key is cached here;
/// authoritative data lives in the canonical pool.
struct OffsetNode {
    offset: usize,
    len: usize,
    id: ExtentId,
    slot: SlotKey,
    left: Option<RawOwned<OffsetNode>>,
    right: Option<RawOwned<OffsetNode>>,
    height: usize,
}

/// Size-tree node: ordered by `(len, offset)`; refers to the canonical record
/// by `slot` (O(1) lookup) and `id`. Only the ordering key is cached here.
struct SizeNode {
    len: usize,
    offset: usize,
    id: ExtentId,
    slot: SlotKey,
    left: Option<RawOwned<SizeNode>>,
    right: Option<RawOwned<SizeNode>>,
    height: usize,
}

fn free_offset_tree(mut node: RawOwned<OffsetNode>, root: &PageRoot) {
    if let Some(left) = node.get_mut().left.take() {
        free_offset_tree(left, root);
    }
    if let Some(right) = node.get_mut().right.take() {
        free_offset_tree(right, root);
    }
    node.drop_and_free(root.backend(), root.ledger());
}

fn free_size_tree(mut node: RawOwned<SizeNode>, root: &PageRoot) {
    if let Some(left) = node.get_mut().left.take() {
        free_size_tree(left, root);
    }
    if let Some(right) = node.get_mut().right.take() {
        free_size_tree(right, root);
    }
    node.drop_and_free(root.backend(), root.ledger());
}

/// Lifetime-free single-page extent allocator core shared by `PageAllocator`
/// and `MemoryPool`.
pub(crate) struct RawPage {
    backing: Option<RawAllocation>,
    pool: CanonicalPool,
    ids: ExtentIdIssuer,
    by_offset: Option<RawOwned<OffsetNode>>,
    by_size: Option<RawOwned<SizeNode>>,
    free_bytes: usize,
    occupied_count: usize,
    page_size: usize,
    instance: InstanceId,
    alignment: usize,
}

#[cfg(test)]
struct PageState<'a> {
    root: &'a PageRoot,
    core: RawPage,
}

#[cfg(test)]
struct PageAllocator<'a> {
    state: SharedOwned<'a, Mutex<PageState<'a>>>,
    instance: InstanceId,
}

#[cfg(test)]
impl<'a> PageAllocator<'a> {
    fn new(root: &'a PageRoot, size: usize, alignment: usize) -> Result<Self, Error> {
        let core = RawPage::new(root, size, alignment)?;
        let instance = core.instance;
        let state = PageState { root, core };
        let shared = root
            .allocate_shared(Mutex::new(state))
            .map_err(|(error, _)| error)?;
        Ok(Self {
            state: shared,
            instance,
        })
    }

    fn allocate(&self, size: usize, alignment: usize) -> Result<ExtentOwner<'a>, Error> {
        let mut state = self.state.get().lock().map_err(|_| Error::Closed)?;
        let root = state.root;
        let ext = state.core.allocate(root, size, alignment)?;
        drop(state);
        Ok(ExtentOwner {
            state: self.state.clone(),
            key: Some(ext.key),
            offset: ext.offset,
        })
    }

    fn release(&self, mut owner: ExtentOwner<'a>) -> Result<(), (Error, ExtentOwner<'a>)> {
        let Some(key) = owner.key else {
            return Err((Error::StaleGeneration, owner));
        };
        if key.0 != self.instance || !SharedOwned::ptr_eq(&owner.state, &self.state) {
            return Err((Error::StaleGeneration, owner));
        }
        let Ok(mut state) = self.state.get().lock() else {
            return Err((Error::Closed, owner));
        };
        let root = state.root;
        match state.core.release_key(root, key) {
            Ok(()) => {
                owner.key = None;
                Ok(())
            }
            Err(error) => Err((error, owner)),
        }
    }

    fn release_key(&self, key: Key) -> Result<(), Error> {
        let mut state = self.state.get().lock().map_err(|_| Error::Closed)?;
        let root = state.root;
        state.core.release_key(root, key)
    }

    fn free_bytes(&self) -> usize {
        self.state
            .get()
            .lock()
            .map_or(0, |state| state.core.free_bytes())
    }

    #[cfg(test)]
    fn indexed_free_extents(&self) -> Vec<(usize, usize)> {
        self.state.get().lock().unwrap().core.indexed_free_extents()
    }
}

impl RawPage {
    pub(crate) fn new(root: &PageRoot, size: usize, alignment: usize) -> Result<Self, Error> {
        let layout = CheckedLayout::from_size_align(size, alignment)
            .filter(|_| size > 0)
            .ok_or(Error::LayoutInvalid {
                detail: "page layout",
            })?;
        let instance = Instance::new().issue().ok_or(Error::IdExhausted)?;
        let backing = StagedRawAllocation::allocate(root, layout)?;

        let mut pool = CanonicalPool::new();
        let ids = ExtentIdIssuer::new();

        let first = ids.peek().ok_or(Error::IdExhausted)?;
        let free_id = ExtentId::from_raw(first);
        let mut staged_pool = pool.prepare_slots(root, 1)?;
        let bundle = CanonicalPool::insert_record(root, free_id, 0, size, ExtentState::Free)?;
        let mut off = root_allocate_offset_node(root, 0, size, free_id)?;
        let mut sz = root_allocate_size_node(root, size, 0, free_id)?;
        let slot = pool.publish(&mut staged_pool, bundle.commit());
        off.get_mut().slot = slot;
        sz.get_mut().slot = slot;
        ids.advance();

        Ok(Self {
            backing: Some(backing.commit()),
            pool,
            ids,
            by_offset: Some(off.commit()),
            by_size: Some(sz.commit()),
            free_bytes: size,
            occupied_count: 0,
            page_size: size,
            instance,
            alignment,
        })
    }

    #[cfg(test)]
    pub(crate) fn free_bytes(&self) -> usize {
        self.free_bytes
    }

    pub(crate) fn occupied_count(&self) -> usize {
        self.occupied_count
    }

    /// Existence of any free extent fitting `size`/`align`, via the
    /// size index with pruning (F05). This is the ordinary allocation
    /// page-discovery probe; it must not degrade into an in-order
    /// offset walk. Existence only — no offset is promised.
    pub(crate) fn has_fitting_extent(&self, size: usize, align: usize) -> bool {
        if size == 0 || !align.is_power_of_two() || align > self.alignment {
            return false;
        }
        let mut visits = 0;
        Self::best_fit(&self.by_size, &self.pool, size, align, &mut visits).is_some()
    }

    /// Lowest aligned start at which `size` fits in a free extent
    /// (B05): in-order over the offset index, first fitting free
    /// extent wins. This is intentionally *not* best-fit by size;
    /// general allocation still uses `best_fit`. Compaction-only:
    /// ordinary page discovery uses `has_fitting_extent` (F05).
    pub(crate) fn lowest_fit_offset(&self, size: usize, align: usize) -> Option<usize> {
        if size == 0 || !align.is_power_of_two() || align > self.alignment {
            return None;
        }
        Self::lowest_fit_in_offset(&self.by_offset, &self.pool, size, align)
    }

    fn lowest_fit_in_offset(
        tree: &Option<RawOwned<OffsetNode>>,
        pool: &CanonicalPool,
        size: usize,
        alignment: usize,
    ) -> Option<usize> {
        let node = tree.as_ref()?;
        let n = node.get();
        if let Some(found) = Self::lowest_fit_in_offset(&n.left, pool, size, alignment) {
            return Some(found);
        }
        if pool
            .get(n.slot)
            .is_some_and(|rec| rec.state == ExtentState::Free)
            && let Some((start, _)) = CheckedLayout::extent_fit(n.offset, n.len, size, alignment)
        {
            return Some(start);
        }
        Self::lowest_fit_in_offset(&n.right, pool, size, alignment)
    }

    pub(crate) fn largest_free_extent(&self) -> usize {
        let mut cursor = self.by_size.as_ref();
        let mut largest = 0;
        while let Some(node) = cursor {
            largest = node.get().len;
            cursor = node.get().right.as_ref();
        }
        largest
    }

    pub(crate) fn slot_ptr(&self, offset: usize, size: usize, align: usize) -> NonNull<u8> {
        let base = self.backing.as_ref().expect("page backing present").ptr();
        slot_ptr_for_extent(base, self.page_size, offset, size, align)
    }

    pub(crate) fn matches_occupied(
        &self,
        key: Key,
        offset: usize,
        len: usize,
        align: usize,
        ptr: NonNull<u8>,
    ) -> bool {
        key.0 == self.instance
            && self.pool.get(key.2).is_some_and(|rec| {
                rec.id == key.1
                    && rec.state == ExtentState::Occupied
                    && rec.offset == offset
                    && rec.len == len
            })
            && len != 0
            && align.is_power_of_two()
            && align <= self.alignment
            && offset.is_multiple_of(align)
            && offset
                .checked_add(len)
                .is_some_and(|end| end <= self.page_size)
            && self.slot_ptr(offset, len, align) == ptr
    }

    /// Allocate an aligned extent. Prepares every new canonical record and
    /// index node before touching either index; on failure all newly acquired
    /// charge is rolled back and both indexes are unchanged.
    pub(crate) fn allocate(
        &mut self,
        root: &PageRoot,
        size: usize,
        alignment: usize,
    ) -> Result<AllocatedExtent, Error> {
        if size == 0 || !alignment.is_power_of_two() || alignment > self.alignment {
            return Err(Error::LayoutInvalid {
                detail: "extent layout",
            });
        }

        let mut visits = 0usize;
        let chosen = Self::best_fit(&self.by_size, &self.pool, size, alignment, &mut visits);
        #[cfg(test)]
        tests::SEARCH_VISITS.with(|count| count.set(count.get() + visits));
        let Some((offset, len, chosen_slot)) = chosen else {
            return Err(Error::NoContiguousExtent);
        };

        self.allocate_in_extent(root, size, alignment, offset, len, chosen_slot)
    }

    /// Allocate exactly at `aligned_start`, which must be the aligned
    /// start of a free extent (as returned by `lowest_fit_offset`).
    /// Used by same-page compaction so the chosen lower-offset extent
    /// is the extent actually allocated, never an unconstrained
    /// best-fit pick elsewhere on the page.
    pub(crate) fn allocate_at_offset(
        &mut self,
        root: &PageRoot,
        aligned_start: usize,
        size: usize,
        alignment: usize,
    ) -> Result<AllocatedExtent, Error> {
        if size == 0 || !alignment.is_power_of_two() || alignment > self.alignment {
            return Err(Error::LayoutInvalid {
                detail: "extent layout",
            });
        }
        let Some((offset, len, chosen_slot)) = self.free_extent_containing(aligned_start) else {
            return Err(Error::NoContiguousExtent);
        };
        match CheckedLayout::extent_fit(offset, len, size, alignment) {
            Some((start, _)) if start == aligned_start => {}
            _ => return Err(Error::NoContiguousExtent),
        }
        self.allocate_in_extent(root, size, alignment, offset, len, chosen_slot)
    }

    fn free_extent_containing(&self, offset: usize) -> Option<(usize, usize, SlotKey)> {
        let mut cursor = self.by_offset.as_ref();
        let mut candidate = None;
        while let Some(node) = cursor {
            let n = node.get();
            if offset < n.offset {
                cursor = n.left.as_ref();
            } else {
                candidate = Some((n.offset, n.len, n.slot));
                cursor = n.right.as_ref();
            }
        }
        candidate.filter(|&(off, len, slot)| {
            offset < off + len
                && self
                    .pool
                    .get(slot)
                    .is_some_and(|rec| rec.state == ExtentState::Free)
        })
    }

    fn allocate_in_extent(
        &mut self,
        root: &PageRoot,
        size: usize,
        alignment: usize,
        offset: usize,
        len: usize,
        chosen_slot: SlotKey,
    ) -> Result<AllocatedExtent, Error> {
        let (prefix, allocated, suffix) =
            CheckedLayout::extent_split(offset, len, size, alignment).expect("chosen extent fits");

        let n_prefix = if prefix.1 > 0 { 1 } else { 0 };
        let n_suffix = if suffix.1 > 0 { 1 } else { 0 };
        let n_new = 1 + n_prefix + n_suffix;

        let mut next = self.ids.peek().ok_or(Error::IdExhausted)?;
        let allocated_id = ExtentId::from_raw(next);
        let mut tmp = next;
        for _ in 0..n_prefix + n_suffix {
            tmp = tmp.checked_add(1).ok_or(Error::IdExhausted)?;
        }

        let mut staged_pool = self.pool.prepare_slots(root, n_new)?;
        let mut allocated_rec = CanonicalPool::insert_record(
            root,
            allocated_id,
            allocated.0,
            allocated.1,
            ExtentState::Occupied,
        )?;
        if n_prefix + n_suffix > 0 {
            next += 1;
        }

        let prefix_bundle = if prefix.1 > 0 {
            let id = ExtentId::from_raw(next);
            let rec =
                CanonicalPool::insert_record(root, id, prefix.0, prefix.1, ExtentState::Free)?;
            let off = root_allocate_offset_node(root, prefix.0, prefix.1, id)?;
            let sz = root_allocate_size_node(root, prefix.1, prefix.0, id)?;
            if n_suffix > 0 {
                next += 1;
            }
            Some((rec, off, sz))
        } else {
            None
        };

        let suffix_bundle = if suffix.1 > 0 {
            let id = ExtentId::from_raw(next);
            let rec =
                CanonicalPool::insert_record(root, id, suffix.0, suffix.1, ExtentState::Free)?;
            let off = root_allocate_offset_node(root, suffix.0, suffix.1, id)?;
            let sz = root_allocate_size_node(root, suffix.1, suffix.0, id)?;
            Some((rec, off, sz))
        } else {
            None
        };

        let mut by_size = self.by_size.take();
        let mut by_offset = self.by_offset.take();

        let chosen_sz = Self::extract_size(&mut by_size, (len, offset))
            .expect("chosen extent is in the size index");
        let chosen_off = Self::extract_offset(&mut by_offset, offset)
            .expect("chosen extent is in the offset index");

        assert!(self.pool.remove(root, chosen_slot));
        allocated_rec.get_mut().reserved_offset = Some(chosen_off);
        allocated_rec.get_mut().reserved_size = Some(chosen_sz);
        let allocated_slot = self.pool.publish(&mut staged_pool, allocated_rec.commit());

        if let Some((rec, off, sz)) = prefix_bundle {
            let slot = self.pool.publish(&mut staged_pool, rec.commit());
            let mut off = off.commit();
            let mut sz = sz.commit();
            off.get_mut().slot = slot;
            sz.get_mut().slot = slot;
            Self::insert_offset(&mut by_offset, off);
            Self::insert_size(&mut by_size, sz);
        }
        if let Some((rec, off, sz)) = suffix_bundle {
            let slot = self.pool.publish(&mut staged_pool, rec.commit());
            let mut off = off.commit();
            let mut sz = sz.commit();
            off.get_mut().slot = slot;
            sz.get_mut().slot = slot;
            Self::insert_offset(&mut by_offset, off);
            Self::insert_size(&mut by_size, sz);
        }

        self.by_size = by_size;
        self.by_offset = by_offset;
        self.free_bytes -= size;
        self.occupied_count += 1;

        for _ in 0..n_new {
            self.ids.advance();
        }

        Ok(AllocatedExtent {
            key: Key(self.instance, allocated_id, allocated_slot),
            offset: allocated.0,
            len: allocated.1,
        })
    }

    /// Release an occupied extent, coalescing with free neighbors. Allocates
    /// nothing: the chosen canonical record and index nodes are reused for the
    /// merged free extent; removed neighbors free their charge.
    pub(crate) fn release_key(&mut self, root: &PageRoot, key: Key) -> Result<(), Error> {
        if key.0 != self.instance {
            return Err(Error::StaleGeneration);
        }
        let Some(rec) = self.pool.get(key.2) else {
            return Err(Error::StaleGeneration);
        };
        if rec.id != key.1 || rec.state != ExtentState::Occupied {
            return Err(Error::StaleGeneration);
        }
        let (offset, len) = (rec.offset, rec.len);

        let right = Self::free_at_offset(&self.by_offset, &self.pool, offset + len);
        let left = Self::free_ending_at(&self.by_offset, &self.pool, offset);
        let start = left.map_or(offset, |(_, lo, _)| lo);
        let end = right.map_or(offset + len, |(rlen, ro, _)| ro + rlen);

        let mut by_size = self.by_size.take();
        let mut by_offset = self.by_offset.take();

        let chosen = self.pool.node_mut(key.2).expect("chosen record exists");
        let mut chosen_sz = chosen.reserved_size.take().expect("reserved size node");
        let mut chosen_off = chosen.reserved_offset.take().expect("reserved offset node");

        let left_nodes = left.map(|(llen, loff, lslot)| {
            let sz = Self::extract_size(&mut by_size, (llen, loff))
                .expect("left extent is in the size index");
            let off = Self::extract_offset(&mut by_offset, loff)
                .expect("left extent is in the offset index");
            (sz, off, lslot)
        });
        let right_nodes = right.map(|(rlen, roff, rslot)| {
            let sz = Self::extract_size(&mut by_size, (rlen, roff))
                .expect("right extent is in the size index");
            let off = Self::extract_offset(&mut by_offset, roff)
                .expect("right extent is in the offset index");
            (sz, off, rslot)
        });

        if let Some((sz, off, lslot)) = left_nodes {
            free_size_tree(sz, root);
            free_offset_tree(off, root);
            self.pool.remove(root, lslot);
        }
        if let Some((sz, off, rslot)) = right_nodes {
            free_size_tree(sz, root);
            free_offset_tree(off, root);
            self.pool.remove(root, rslot);
        }

        let rec = self
            .pool
            .get_mut(key.2)
            .expect("chosen canonical record exists");
        rec.offset = start;
        rec.len = end - start;
        rec.state = ExtentState::Free;

        {
            let o = chosen_off.get_mut();
            o.offset = start;
            o.len = end - start;
            o.id = key.1;
            o.slot = key.2;
        }
        {
            let s = chosen_sz.get_mut();
            s.offset = start;
            s.len = end - start;
            s.id = key.1;
            s.slot = key.2;
        }

        Self::insert_offset(&mut by_offset, chosen_off);
        Self::insert_size(&mut by_size, chosen_sz);

        self.by_size = by_size;
        self.by_offset = by_offset;
        self.free_bytes += len;
        self.occupied_count -= 1;
        Ok(())
    }

    pub(crate) fn teardown(&mut self, root: &PageRoot) {
        if let Some(tree) = self.by_size.take() {
            free_size_tree(tree, root);
        }
        if let Some(tree) = self.by_offset.take() {
            free_offset_tree(tree, root);
        }
        self.pool.teardown(root);
        if let Some(backing) = self.backing.take() {
            root.backend().deallocate_raw(root.ledger(), backing);
        }
    }

    #[cfg(test)]
    fn indexed_free_extents(&self) -> Vec<(usize, usize)> {
        let mut result = Vec::new();
        Self::inorder_free(&self.by_size, &self.pool, &mut result);
        result
    }

    /// First free extent in `(len, offset)` order whose aligned allocation
    /// fits: the best fit. Every node entered is counted as a visit.
    fn best_fit(
        tree: &Option<RawOwned<SizeNode>>,
        pool: &CanonicalPool,
        size: usize,
        alignment: usize,
        visits: &mut usize,
    ) -> Option<(usize, usize, SlotKey)> {
        let Some(node) = tree else { return None };
        let n = node.get();
        *visits += 1;
        if n.len < size {
            return Self::best_fit(&n.right, pool, size, alignment, visits);
        }
        if let Some(found) = Self::best_fit(&n.left, pool, size, alignment, visits) {
            return Some(found);
        }
        let Some(rec) = pool.get(n.slot) else {
            return Self::best_fit(&n.right, pool, size, alignment, visits);
        };
        if rec.state == ExtentState::Free
            && CheckedLayout::extent_fit(n.offset, n.len, size, alignment).is_some()
        {
            return Some((n.offset, n.len, n.slot));
        }
        Self::best_fit(&n.right, pool, size, alignment, visits)
    }

    /// Free extent starting at `offset`: `(len, offset, slot)`.
    fn free_at_offset(
        tree: &Option<RawOwned<OffsetNode>>,
        pool: &CanonicalPool,
        offset: usize,
    ) -> Option<(usize, usize, SlotKey)> {
        let mut cursor = tree;
        while let Some(node) = cursor {
            let n = node.get();
            match offset.cmp(&n.offset) {
                Ordering::Equal => {
                    let rec = pool.get(n.slot)?;
                    return (rec.state == ExtentState::Free).then_some((n.len, n.offset, n.slot));
                }
                Ordering::Less => cursor = &n.left,
                Ordering::Greater => cursor = &n.right,
            }
        }
        None
    }

    /// Free extent whose range ends at `offset`: `(len, offset, slot)`.
    fn free_ending_at(
        tree: &Option<RawOwned<OffsetNode>>,
        pool: &CanonicalPool,
        offset: usize,
    ) -> Option<(usize, usize, SlotKey)> {
        let mut best: Option<&OffsetNode> = None;
        let mut cursor = tree;
        while let Some(node) = cursor {
            let n = node.get();
            if n.offset < offset {
                best = Some(n);
                cursor = &n.right;
            } else {
                cursor = &n.left;
            }
        }
        let n = best?;
        let rec = pool.get(n.slot)?;
        if rec.state != ExtentState::Free {
            return None;
        }
        let end = n.offset.checked_add(n.len)?;
        (end == offset).then_some((n.len, n.offset, n.slot))
    }

    /// Insert into the offset index (ordered by `offset`).
    fn insert_offset(cursor: &mut Option<RawOwned<OffsetNode>>, node: RawOwned<OffsetNode>) {
        Self::insert_offset_recursive(cursor, node);
    }

    fn insert_offset_recursive(
        cursor: &mut Option<RawOwned<OffsetNode>>,
        node: RawOwned<OffsetNode>,
    ) {
        let Some(mut current) = cursor.take() else {
            let mut node = node;
            Self::fix_offset_height(&mut node);
            *cursor = Some(node);
            return;
        };
        let rk = current.get().offset;
        let nk = node.get().offset;
        match nk.cmp(&rk) {
            Ordering::Less => Self::insert_offset_recursive(&mut current.get_mut().left, node),
            Ordering::Greater | Ordering::Equal => {
                Self::insert_offset_recursive(&mut current.get_mut().right, node)
            }
        }
        Self::fix_offset_height(&mut current);
        *cursor = Some(Self::rebalance_offset(current));
    }

    /// Insert into the size index (ordered by `(len, offset)`).
    fn insert_size(cursor: &mut Option<RawOwned<SizeNode>>, node: RawOwned<SizeNode>) {
        Self::insert_size_recursive(cursor, node);
    }

    fn insert_size_recursive(cursor: &mut Option<RawOwned<SizeNode>>, node: RawOwned<SizeNode>) {
        let Some(mut current) = cursor.take() else {
            let mut node = node;
            Self::fix_size_height(&mut node);
            *cursor = Some(node);
            return;
        };
        let rk = (current.get().len, current.get().offset);
        let nk = (node.get().len, node.get().offset);
        match nk.cmp(&rk) {
            Ordering::Less => Self::insert_size_recursive(&mut current.get_mut().left, node),
            Ordering::Greater | Ordering::Equal => {
                Self::insert_size_recursive(&mut current.get_mut().right, node)
            }
        }
        Self::fix_size_height(&mut current);
        *cursor = Some(Self::rebalance_size(current));
    }

    /// Removes the node matching `key` from the offset subtree, returning it.
    fn extract_offset(
        cursor: &mut Option<RawOwned<OffsetNode>>,
        offset: usize,
    ) -> Option<RawOwned<OffsetNode>> {
        Self::extract_offset_recursive(cursor, offset)
    }

    fn extract_offset_recursive(
        cursor: &mut Option<RawOwned<OffsetNode>>,
        offset: usize,
    ) -> Option<RawOwned<OffsetNode>> {
        let mut node = cursor.take()?;
        let rk = node.get().offset;
        let removed = match offset.cmp(&rk) {
            Ordering::Less => Self::extract_offset_recursive(&mut node.get_mut().left, offset),
            Ordering::Greater => Self::extract_offset_recursive(&mut node.get_mut().right, offset),
            Ordering::Equal => return Self::remove_offset_here(node, cursor),
        };
        Self::fix_offset_height(&mut node);
        *cursor = Some(Self::rebalance_offset(node));
        removed
    }

    /// Removes the node matching `key` from the size subtree, returning it.
    fn extract_size(
        cursor: &mut Option<RawOwned<SizeNode>>,
        key: (usize, usize),
    ) -> Option<RawOwned<SizeNode>> {
        Self::extract_size_recursive(cursor, key)
    }

    fn extract_size_recursive(
        cursor: &mut Option<RawOwned<SizeNode>>,
        key: (usize, usize),
    ) -> Option<RawOwned<SizeNode>> {
        let mut node = cursor.take()?;
        let rk = (node.get().len, node.get().offset);
        let removed = match key.cmp(&rk) {
            Ordering::Less => Self::extract_size_recursive(&mut node.get_mut().left, key),
            Ordering::Greater => Self::extract_size_recursive(&mut node.get_mut().right, key),
            Ordering::Equal => return Self::remove_size_here(node, cursor),
        };
        Self::fix_size_height(&mut node);
        *cursor = Some(Self::rebalance_size(node));
        removed
    }

    fn remove_offset_here(
        mut node: RawOwned<OffsetNode>,
        cursor: &mut Option<RawOwned<OffsetNode>>,
    ) -> Option<RawOwned<OffsetNode>> {
        match (node.get_mut().left.take(), node.get_mut().right.take()) {
            (None, None) => {
                *cursor = None;
                Some(node)
            }
            (Some(left), None) => {
                *cursor = Some(left);
                Some(node)
            }
            (None, Some(right)) => {
                *cursor = Some(right);
                Some(node)
            }
            (Some(left), Some(right)) => {
                let mut right = Some(right);
                let min = Self::find_offset_min(right.as_ref().unwrap());
                let key = min.offset;
                let mut successor =
                    Self::extract_offset_recursive(&mut right, key).expect("successor exists");
                successor.get_mut().left = Some(left);
                successor.get_mut().right = right;
                *cursor = Some(Self::rebalance_offset(successor));
                Some(node)
            }
        }
    }

    fn remove_size_here(
        mut node: RawOwned<SizeNode>,
        cursor: &mut Option<RawOwned<SizeNode>>,
    ) -> Option<RawOwned<SizeNode>> {
        match (node.get_mut().left.take(), node.get_mut().right.take()) {
            (None, None) => {
                *cursor = None;
                Some(node)
            }
            (Some(left), None) => {
                *cursor = Some(left);
                Some(node)
            }
            (None, Some(right)) => {
                *cursor = Some(right);
                Some(node)
            }
            (Some(left), Some(right)) => {
                let mut right = Some(right);
                let min = Self::find_size_min(right.as_ref().unwrap());
                let key = (min.len, min.offset);
                let mut successor =
                    Self::extract_size_recursive(&mut right, key).expect("successor exists");
                successor.get_mut().left = Some(left);
                successor.get_mut().right = right;
                *cursor = Some(Self::rebalance_size(successor));
                Some(node)
            }
        }
    }

    fn find_offset_min(node: &RawOwned<OffsetNode>) -> &OffsetNode {
        let mut current = node;
        while let Some(left) = current.get().left.as_ref() {
            current = left;
        }
        current.get()
    }

    fn find_size_min(node: &RawOwned<SizeNode>) -> &SizeNode {
        let mut current = node;
        while let Some(left) = current.get().left.as_ref() {
            current = left;
        }
        current.get()
    }

    fn fix_offset_height(node: &mut RawOwned<OffsetNode>) {
        let n = node.get_mut();
        n.height = 1 + usize::max(Self::offset_height(&n.left), Self::offset_height(&n.right));
    }

    fn offset_height(tree: &Option<RawOwned<OffsetNode>>) -> usize {
        tree.as_ref().map_or(0, |n| n.get().height)
    }

    fn fix_size_height(node: &mut RawOwned<SizeNode>) {
        let n = node.get_mut();
        n.height = 1 + usize::max(Self::size_height(&n.left), Self::size_height(&n.right));
    }

    fn size_height(tree: &Option<RawOwned<SizeNode>>) -> usize {
        tree.as_ref().map_or(0, |n| n.get().height)
    }

    fn rotate_offset_right(mut root: RawOwned<OffsetNode>) -> RawOwned<OffsetNode> {
        let mut left = root.get_mut().left.take().unwrap();
        root.get_mut().left = left.get_mut().right.take();
        Self::fix_offset_height(&mut root);
        Self::fix_offset_height(&mut left);
        left.get_mut().right = Some(root);
        Self::fix_offset_height(&mut left);
        left
    }

    fn rotate_offset_left(mut root: RawOwned<OffsetNode>) -> RawOwned<OffsetNode> {
        let mut right = root.get_mut().right.take().unwrap();
        root.get_mut().right = right.get_mut().left.take();
        Self::fix_offset_height(&mut root);
        Self::fix_offset_height(&mut right);
        right.get_mut().left = Some(root);
        Self::fix_offset_height(&mut right);
        right
    }

    fn rebalance_offset(mut node: RawOwned<OffsetNode>) -> RawOwned<OffsetNode> {
        Self::fix_offset_height(&mut node);
        let (lh, rh) = {
            let n = node.get();
            (Self::offset_height(&n.left), Self::offset_height(&n.right))
        };
        if lh > rh + 1 {
            let (ll, lr) = {
                let l = node.get().left.as_ref().unwrap();
                (
                    Self::offset_height(&l.get().left),
                    Self::offset_height(&l.get().right),
                )
            };
            if lr > ll {
                let left = node.get_mut().left.take().unwrap();
                node.get_mut().left = Some(Self::rotate_offset_left(left));
            }
            return Self::rotate_offset_right(node);
        }
        if rh > lh + 1 {
            let (rl, rr) = {
                let r = node.get().right.as_ref().unwrap();
                (
                    Self::offset_height(&r.get().left),
                    Self::offset_height(&r.get().right),
                )
            };
            if rl > rr {
                let right = node.get_mut().right.take().unwrap();
                node.get_mut().right = Some(Self::rotate_offset_right(right));
            }
            return Self::rotate_offset_left(node);
        }
        node
    }

    fn rotate_size_right(mut root: RawOwned<SizeNode>) -> RawOwned<SizeNode> {
        let mut left = root.get_mut().left.take().unwrap();
        root.get_mut().left = left.get_mut().right.take();
        Self::fix_size_height(&mut root);
        Self::fix_size_height(&mut left);
        left.get_mut().right = Some(root);
        Self::fix_size_height(&mut left);
        left
    }

    fn rotate_size_left(mut root: RawOwned<SizeNode>) -> RawOwned<SizeNode> {
        let mut right = root.get_mut().right.take().unwrap();
        root.get_mut().right = right.get_mut().left.take();
        Self::fix_size_height(&mut root);
        Self::fix_size_height(&mut right);
        right.get_mut().left = Some(root);
        Self::fix_size_height(&mut right);
        right
    }

    fn rebalance_size(mut node: RawOwned<SizeNode>) -> RawOwned<SizeNode> {
        Self::fix_size_height(&mut node);
        let (lh, rh) = {
            let n = node.get();
            (Self::size_height(&n.left), Self::size_height(&n.right))
        };
        if lh > rh + 1 {
            let (ll, lr) = {
                let l = node.get().left.as_ref().unwrap();
                (
                    Self::size_height(&l.get().left),
                    Self::size_height(&l.get().right),
                )
            };
            if lr > ll {
                let left = node.get_mut().left.take().unwrap();
                node.get_mut().left = Some(Self::rotate_size_left(left));
            }
            return Self::rotate_size_right(node);
        }
        if rh > lh + 1 {
            let (rl, rr) = {
                let r = node.get().right.as_ref().unwrap();
                (
                    Self::size_height(&r.get().left),
                    Self::size_height(&r.get().right),
                )
            };
            if rl > rr {
                let right = node.get_mut().right.take().unwrap();
                node.get_mut().right = Some(Self::rotate_size_right(right));
            }
            return Self::rotate_size_left(node);
        }
        node
    }

    #[cfg(test)]
    fn inorder_free(
        tree: &Option<RawOwned<SizeNode>>,
        pool: &CanonicalPool,
        out: &mut Vec<(usize, usize)>,
    ) {
        let Some(node) = tree else { return };
        let n = node.get();
        Self::inorder_free(&n.left, pool, out);
        if let Some(rec) = pool.get(n.slot)
            && rec.state == ExtentState::Free
        {
            out.push((rec.len, rec.offset));
        }
        Self::inorder_free(&n.right, pool, out);
    }
}

fn root_allocate_offset_node<'r>(
    root: &'r PageRoot,
    offset: usize,
    len: usize,
    id: ExtentId,
) -> Result<StagedRawOwned<'r, OffsetNode>, Error> {
    StagedRawOwned::allocate(
        root,
        OffsetNode {
            offset,
            len,
            id,
            slot: SlotKey {
                index: 0,
                generation: 1,
            },
            left: None,
            right: None,
            height: 1,
        },
    )
    .map_err(|(e, _)| e)
}

fn root_allocate_size_node<'r>(
    root: &'r PageRoot,
    len: usize,
    offset: usize,
    id: ExtentId,
) -> Result<StagedRawOwned<'r, SizeNode>, Error> {
    StagedRawOwned::allocate(
        root,
        SizeNode {
            len,
            offset,
            id,
            slot: SlotKey {
                index: 0,
                generation: 1,
            },
            left: None,
            right: None,
            height: 1,
        },
    )
    .map_err(|(e, _)| e)
}

#[cfg(test)]
impl Drop for PageState<'_> {
    fn drop(&mut self) {
        self.core.teardown(self.root);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[ignore = "run in release with --ignored --nocapture for comparative timings"]
    fn compare_indexed_and_linear_fragmented_search() {
        use std::hint::black_box;
        use std::time::Instant;

        const SAMPLES: usize = 17;
        const QUERIES: usize = 4096;
        let root = PageRoot::new(2_000_000);
        let page = PageAllocator::new(&root, 1024, 16).unwrap();
        let owners: Vec<_> = (0..256).map(|_| page.allocate(4, 4).unwrap()).collect();
        let mut kept = Vec::new();
        for (i, owner) in owners.into_iter().enumerate() {
            if i % 2 == 0 {
                page.release(owner).unwrap();
            } else {
                kept.push(owner);
            }
        }
        let free: [_; 128] = std::array::from_fn(|i| (8 * i, 4));
        let guard = page.state.get().lock().unwrap();
        let mut durations = [[0; 2]; SAMPLES];
        for (sample, times) in durations.iter_mut().enumerate() {
            let mut checksums = [0; 2];
            for mode in [sample % 2, 1 - sample % 2] {
                let start = Instant::now();
                for query in 0..QUERIES {
                    let size = black_box(1 + query % 8);
                    let align = black_box(1 << ((query / 8) % 5));
                    let fit = if mode == 0 {
                        black_box(&free).iter().find_map(|&(offset, len)| {
                            CheckedLayout::extent_fit(offset, len, size, align).map(|(off, _)| off)
                        })
                    } else {
                        guard.core.lowest_fit_offset(size, align)
                    };
                    checksums[mode] += black_box(fit).map_or(0, |offset| offset + 1);
                }
                times[mode] = start.elapsed().as_nanos();
            }
            assert_eq!(checksums, [QUERIES / 2; 2]);
        }
        for (mode, label) in ["linear", "indexed"].into_iter().enumerate() {
            let mut times = durations.map(|sample| sample[mode]);
            times.sort_unstable();
            let throughput = (SAMPLES * QUERIES) as f64 * 1e9 / times.iter().sum::<u128>() as f64;
            println!(
                "{label}: {SAMPLES} samples of {QUERIES} lookups, {throughput:.0}/s, p50={} ns, p95={} ns",
                times[SAMPLES / 2],
                times[(SAMPLES - 1) * 95 / 100]
            );
        }
        println!(
            "fixture: {} bytes free in 128 extents; indexed backend peak {} B",
            guard.core.free_bytes(),
            root.backend_peak()
        );
    }

    #[test]
    fn indexed_search_matches_linear_fragmented_reference() {
        let root = PageRoot::new(2_000_000);
        let page = PageAllocator::new(&root, 1024, 16).unwrap();
        let live: Vec<_> = (0..256)
            .map(|i| (i, page.allocate(4, 4).unwrap()))
            .collect();
        let mut kept = Vec::new();
        for (i, owner) in live {
            if i % 2 == 0 {
                page.release(owner).unwrap();
            } else {
                kept.push(owner);
            }
        }
        let free: Vec<_> = (0..128).map(|i| (8 * i, 4)).collect();
        let guard = page.state.get().lock().unwrap();
        for size in [1, 4, 5, 8] {
            for align in [1, 4, 8, 16] {
                // `free` is offset-sorted; `lowest_fit_offset` is the
                // first (lowest) fitting start, not the tightest fit (B05).
                let reference = free.iter().copied().find_map(|(off, len)| {
                    CheckedLayout::extent_fit(off, len, size, align).map(|(start, _)| start)
                });
                assert_eq!(guard.core.lowest_fit_offset(size, align), reference);
            }
        }
        assert_eq!(guard.core.free_bytes(), 512);
        drop(guard);
        drop(kept);
    }

    #[test]
    fn lowest_fit_offset_prefers_lower_hole_over_tighter_upper_hole() {
        // B05: hole A (offset 0, len 128) vs tighter hole B (offset 256,
        // len 32). A 32-byte object must fit at offset 0 (lowest), not 256.
        let root = PageRoot::new(2_000_000);
        let page = PageAllocator::new(&root, 512, 16).unwrap();
        let a = page.allocate(128, 8).unwrap();
        let keep = page.allocate(64, 8).unwrap();
        let obj = page.allocate(32, 8).unwrap();
        let keep2 = page.allocate(32, 8).unwrap();
        let x = page.allocate(32, 8).unwrap();
        let fill = page.allocate(224, 8).unwrap();
        drop(a);
        drop(x);
        let guard = page.state.get().lock().unwrap();
        assert_eq!(guard.core.lowest_fit_offset(32, 8), Some(0));
        assert_eq!(guard.core.lowest_fit_offset(32, 1), Some(0));
        drop(guard);
        drop((keep, obj, keep2, fill));
    }

    #[test]
    fn allocate_at_offset_uses_exact_lower_extent() {
        // F10: with holes (0,128) and (256,32), exact allocation at 0
        // must land at offset 0 (not the tighter upper hole), split the
        // hole, and release coalesces it back.
        let root = PageRoot::new(2_000_000);
        let page = PageAllocator::new(&root, 512, 16).unwrap();
        let a = page.allocate(128, 8).unwrap();
        let keep = page.allocate(64, 8).unwrap();
        let obj = page.allocate(32, 8).unwrap();
        let keep2 = page.allocate(32, 8).unwrap();
        let x = page.allocate(32, 8).unwrap();
        let fill = page.allocate(224, 8).unwrap();
        drop(a);
        drop(x);
        let mut guard = page.state.get().lock().unwrap();
        let ext = {
            let gp_root = guard.root;
            guard.core.allocate_at_offset(gp_root, 0, 32, 8)
        }
        .unwrap();
        assert_eq!(ext.offset, 0);
        assert_eq!(guard.core.lowest_fit_offset(32, 8), Some(32));
        {
            let gp_root = guard.root;
            guard.core.release_key(gp_root, ext.key).unwrap();
        }
        assert_eq!(guard.core.lowest_fit_offset(32, 8), Some(0));
        assert_eq!(guard.core.free_bytes(), 160);
        drop(guard);
        drop((keep, obj, keep2, fill));
        drop(page);
        assert_eq!((root.charged(), root.outstanding()), (0, 0));
    }

    #[test]
    fn allocate_at_offset_failure_sweep_rolls_back_every_stage() {
        // F10: failing every staging acquisition of allocate_at_offset
        // leaves the extent indexes and the charge exactly unchanged.
        macro_rules! setup {
            ($root:ident, $page:ident, $owners:ident) => {
                let $root = PageRoot::new(2_000_000);
                let $page = PageAllocator::new(&$root, 512, 16).unwrap();
                let a = $page.allocate(128, 8).unwrap();
                let keep = $page.allocate(64, 8).unwrap();
                let obj = $page.allocate(32, 8).unwrap();
                let keep2 = $page.allocate(32, 8).unwrap();
                let x = $page.allocate(32, 8).unwrap();
                let fill = $page.allocate(224, 8).unwrap();
                drop(a);
                drop(x);
                let $owners = vec![keep, obj, keep2, fill];
            };
        }
        let delta = {
            setup!(probe_root, probe_page, probe_owners);
            let before_calls = probe_root.backend_calls();
            {
                let mut guard = probe_page.state.get().lock().unwrap();
                {
                    let gp_root = guard.root;
                    guard.core.allocate_at_offset(gp_root, 0, 32, 8)
                }
                .unwrap();
            }
            let delta = probe_root.backend_calls() - before_calls;
            drop(probe_owners);
            drop(probe_page);
            assert_eq!((probe_root.charged(), probe_root.outstanding()), (0, 0));
            delta
        };
        assert!(delta >= 1, "exact allocation must stage acquisitions");

        for failure in 1..=delta {
            setup!(root, page, owners);
            let snapshot = {
                let guard = page.state.get().lock().unwrap();
                (
                    root.charged(),
                    root.outstanding(),
                    guard.core.free_bytes(),
                    guard.core.lowest_fit_offset(32, 8),
                    guard.core.largest_free_extent(),
                )
            };
            root.fail_after(failure);
            let result = {
                let mut guard = page.state.get().lock().unwrap();
                {
                    let gp_root = guard.root;
                    guard.core.allocate_at_offset(gp_root, 0, 32, 8)
                }
            };
            assert_eq!(result.unwrap_err(), Error::BackendFailure);
            let after = {
                let guard = page.state.get().lock().unwrap();
                (
                    root.charged(),
                    root.outstanding(),
                    guard.core.free_bytes(),
                    guard.core.lowest_fit_offset(32, 8),
                    guard.core.largest_free_extent(),
                )
            };
            assert_eq!(after, snapshot, "failure {failure} must roll back");
            drop(owners);
            drop(page);
            assert_eq!((root.charged(), root.outstanding()), (0, 0));
        }
    }

    fn check_invariants(page: &PageAllocator<'_>, size: usize) {
        let guard = page.state.get().lock().unwrap();
        let page = &guard.core;
        fn collect_offset(
            tree: &Option<RawOwned<OffsetNode>>,
            out: &mut Vec<(usize, usize, ExtentId, SlotKey)>,
        ) {
            let Some(node) = tree else { return };
            let n = node.get();
            collect_offset(&n.left, out);
            out.push((n.offset, n.len, n.id, n.slot));
            collect_offset(&n.right, out);
        }

        fn collect_size(
            tree: &Option<RawOwned<SizeNode>>,
            out: &mut Vec<(usize, usize, ExtentId, SlotKey)>,
        ) {
            let Some(node) = tree else { return };
            let n = node.get();
            collect_size(&n.left, out);
            out.push((n.offset, n.len, n.id, n.slot));
            collect_size(&n.right, out);
        }

        fn avl_balance_offset(tree: &Option<RawOwned<OffsetNode>>) -> Result<usize, String> {
            let Some(node) = tree else { return Ok(0) };
            let n = node.get();
            let lh = avl_balance_offset(&n.left)?;
            let rh = avl_balance_offset(&n.right)?;
            if lh.abs_diff(rh) > 1 {
                return Err(format!("offset tree unbalanced at offset={}", n.offset));
            }
            Ok(1 + lh.max(rh))
        }
        fn avl_balance_size(tree: &Option<RawOwned<SizeNode>>) -> Result<usize, String> {
            let Some(node) = tree else { return Ok(0) };
            let n = node.get();
            let lh = avl_balance_size(&n.left)?;
            let rh = avl_balance_size(&n.right)?;
            if lh.abs_diff(rh) > 1 {
                return Err(format!(
                    "size tree unbalanced at (len={}, offset={})",
                    n.len, n.offset
                ));
            }
            Ok(1 + lh.max(rh))
        }

        let mut by_offset_nodes: Vec<(usize, usize, ExtentId, SlotKey)> = Vec::new();
        collect_offset(&page.by_offset, &mut by_offset_nodes);
        let mut by_size_nodes: Vec<(usize, usize, ExtentId, SlotKey)> = Vec::new();
        collect_size(&page.by_size, &mut by_size_nodes);

        // AVL balance.
        avl_balance_offset(&page.by_offset).expect("offset tree must be AVL-balanced");
        avl_balance_size(&page.by_size).expect("size tree must be AVL-balanced");

        // Both indexes reference the same canonical records.
        let mut off_ids: Vec<ExtentId> = by_offset_nodes.iter().map(|(_, _, id, _)| *id).collect();
        let mut sz_ids: Vec<ExtentId> = by_size_nodes.iter().map(|(_, _, id, _)| *id).collect();
        off_ids.sort_unstable_by_key(|id| id.raw());
        sz_ids.sort_unstable_by_key(|id| id.raw());
        assert_eq!(
            off_ids, sz_ids,
            "both indexes must reference the same records"
        );
        let mut canonical_ids = Vec::new();
        let mut records = Vec::new();
        page.pool.table.for_each(&mut |_key, node| {
            let n = node.get();
            records.push(n.record);
            if n.record.state == ExtentState::Free {
                canonical_ids.push(n.record.id);
                assert!(n.reserved_offset.is_none() && n.reserved_size.is_none());
            } else {
                assert!(n.reserved_offset.is_some() && n.reserved_size.is_some());
            }
        });
        canonical_ids.sort_unstable_by_key(|id| id.raw());
        assert_eq!(
            off_ids, canonical_ids,
            "canonical records must match indexes"
        );
        for (offset, len, id, slot) in &by_size_nodes {
            let rec = page.pool.get(*slot).expect("canonical record must exist");
            assert_eq!((rec.offset, rec.len, rec.id), (*offset, *len, *id));
        }

        // No duplicate IDs within an index (`off_ids` and `sz_ids` are sorted).
        assert!(
            !off_ids.windows(2).any(|w| w[0] == w[1]),
            "duplicate IDs in offset index"
        );
        assert!(
            !sz_ids.windows(2).any(|w| w[0] == w[1]),
            "duplicate IDs in size index"
        );

        // Offset index ordered by offset, and every node matches its canonical record.
        assert!(
            by_offset_nodes.windows(2).all(|w| w[0].0 < w[1].0),
            "offset index must stay ordered by offset"
        );

        // Size index ordered by (len, offset).
        assert!(
            by_size_nodes
                .windows(2)
                .all(|w| (w[0].1, w[0].0) < (w[1].1, w[1].0)),
            "size index must stay ordered by (len, offset)"
        );

        // Extents tile [0, size) with no gaps, adjacent free extents coalesced,
        // and node keys match canonical records.
        let mut end = 0;
        let mut previous_free = false;
        for (offset, len, id, slot) in &by_offset_nodes {
            let rec = page.pool.get(*slot).expect("canonical record must exist");
            assert_eq!(
                (rec.offset, rec.len, rec.id, rec.state),
                (*offset, *len, *id, ExtentState::Free)
            );
        }
        records.sort_unstable_by_key(|rec| rec.offset);
        for rec in &records {
            assert_eq!(rec.offset, end, "extents must tile the page with no gaps");
            assert!(rec.len > 0);
            let free = rec.state == ExtentState::Free;
            assert!(
                !previous_free || !free,
                "adjacent free extents must be coalesced"
            );
            end += rec.len;
            previous_free = free;
        }
        assert_eq!(end, size, "free extents must cover the whole page");

        // free_bytes equals the sum of free canonical extents.
        let free_sum: usize = by_offset_nodes
            .iter()
            .filter(|(_, _, _, slot)| {
                page.pool
                    .get(*slot)
                    .is_some_and(|r| r.state == ExtentState::Free)
            })
            .map(|(_, len, _, _)| *len)
            .sum();
        assert_eq!(
            page.free_bytes(),
            free_sum,
            "free_bytes must match canonical free extents"
        );
    }

    #[test]
    fn occupied_extents_are_absent_from_both_free_indexes() {
        let root = PageRoot::new(16384);
        let page = PageAllocator::new(&root, 128, 64).unwrap();
        let owner = page.allocate(128, 1).unwrap();
        {
            let state = page.state.get().lock().unwrap();
            assert!(state.core.pool.get(owner.key.unwrap().2).is_some());
            assert!(state.core.by_offset.is_none());
            assert!(state.core.by_size.is_none());
        }
        page.release(owner).unwrap();
    }

    #[test]
    fn split_records_have_unique_ids_and_last_id_is_usable() {
        let root = PageRoot::new(16384);
        let page = PageAllocator::new(&root, 128, 64).unwrap();
        let first = page.allocate(3, 1).unwrap();
        let second = page.allocate(8, 8).unwrap();
        check_invariants(&page, 128);
        page.release(second).unwrap();
        page.release(first).unwrap();
        check_invariants(&page, 128);
        page.state
            .get()
            .lock()
            .unwrap()
            .core
            .ids
            .set_next_for_tests(u64::MAX);
        let last = page.allocate(128, 1).unwrap();
        assert_eq!(last.key.unwrap().1.raw(), u64::MAX);
        check_invariants(&page, 128);
    }

    #[test]
    fn split_failure_at_each_allocation_restores_charge_and_indexes() {
        // Allocations per allocate: allocated_rec + (prefix: rec+off+sz) + (suffix: rec+off+sz).
        // For allocate(8, 8) after allocate(3, 1): prefix=(3,5), allocated=(8,8), suffix=(16,112)
        // => 1 + 3 + 3 = 7 acquisitions.
        for failure in 1..=7 {
            let root = PageRoot::new(16384);
            let page = PageAllocator::new(&root, 128, 64).unwrap();
            let owner = page.allocate(3, 1).unwrap();
            let charge = root.charged();
            let free = page.indexed_free_extents();
            root.fail_after(failure);
            assert!(matches!(page.allocate(8, 8), Err(Error::BackendFailure)));
            assert_eq!(root.charged(), charge);
            assert_eq!(root.outstanding(), charge);
            assert_eq!(page.indexed_free_extents(), free);
            check_invariants(&page, 128);
            page.release(owner).unwrap();
            check_invariants(&page, 128);
        }
    }

    #[test]
    fn canonical_records_are_charged_and_released() {
        let root = PageRoot::new(16384);
        let page = PageAllocator::new(&root, 128, 64).unwrap();
        let charge = root.charged();
        assert!(
            charge > 0,
            "initial canonical record + index nodes must be charged"
        );
        let owner = page.allocate(8, 1).unwrap();
        let after_alloc = root.charged();
        assert!(
            after_alloc > charge,
            "allocation must charge new canonical record and nodes"
        );
        page.release(owner).unwrap();
        assert_eq!(
            root.charged(),
            charge,
            "release must return to pre-allocation charge"
        );
        drop(page);
        assert_eq!(root.charged(), 0);
        assert_eq!(root.outstanding(), 0);
    }

    #[test]
    fn avl_and_partition_survive_interleaved_operations() {
        let root = PageRoot::new(1_000_000);
        let page = PageAllocator::new(&root, 1024, 16).unwrap();
        let mut owners = Vec::new();
        let mut state = 42u32;
        let steps = if cfg!(miri) { 30 } else { 1500 };
        for _ in 0..steps {
            state = state.wrapping_mul(1664525).wrapping_add(1013904223);
            if !owners.is_empty() && state & 3 == 0 {
                let i = (state as usize >> 8) % owners.len();
                page.release(owners.swap_remove(i)).unwrap();
            } else {
                let size = (state as usize >> 8) % 23 + 1;
                let alignment = 1 << ((state >> 16) % 5);
                if let Ok(owner) = page.allocate(size, alignment) {
                    assert_eq!(owner.offset % alignment, 0);
                    owners.push(owner);
                }
            }
            check_invariants(&page, 1024);
        }
        for owner in owners {
            page.release(owner).unwrap();
            check_invariants(&page, 1024);
        }
        assert_eq!(page.free_bytes(), 1024);
    }

    thread_local! {
        pub(super) static SEARCH_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    #[test]
    fn best_fit_skips_allocated_nodes_smaller_than_request() {
        let root = PageRoot::new(1_000_000);
        let page = PageAllocator::new(&root, 512, 1).unwrap();
        let _owners: Vec<_> = (0..256).map(|_| page.allocate(1, 1).unwrap()).collect();
        SEARCH_VISITS.with(|count| count.set(0));
        assert_eq!(page.allocate(128, 1).unwrap().offset, 256);
        let visits = SEARCH_VISITS.with(|count| count.get());
        assert!(visits <= 16, "lower bound visited {visits} nodes");
    }

    #[test]
    fn first_free_extent_search_visits_few_nodes_in_this_layout() {
        let root = PageRoot::new(1_000_000);
        let page = PageAllocator::new(&root, 258, 1).unwrap();
        let owners: Vec<_> = (0..258).map(|_| page.allocate(1, 1).unwrap()).collect();
        let mut _kept = Vec::new();
        for (i, owner) in owners.into_iter().enumerate() {
            if i % 2 == 0 {
                page.release(owner).unwrap();
            } else {
                _kept.push(owner);
            }
        }
        SEARCH_VISITS.with(|count| count.set(0));
        assert_eq!(page.allocate(1, 1).unwrap().offset, 0);
        let visits = SEARCH_VISITS.with(|count| count.get());
        assert!(visits <= 16, "lower bound visited {visits} nodes");
    }

    #[test]
    #[cfg(not(miri))]
    fn first_free_extent_search_with_more_nodes() {
        let root = PageRoot::new(2_000_000);
        let page = PageAllocator::new(&root, 2048, 1).unwrap();
        let owners: Vec<_> = (0..2048).map(|_| page.allocate(1, 1).unwrap()).collect();
        let mut _kept = Vec::new();
        for (i, owner) in owners.into_iter().enumerate() {
            if i % 2 == 0 {
                page.release(owner).unwrap();
            } else {
                _kept.push(owner);
            }
        }
        SEARCH_VISITS.with(|count| count.set(0));
        assert_eq!(page.allocate(1, 1).unwrap().offset, 0);
        let visits = SEARCH_VISITS.with(|count| count.get());
        assert!(visits <= 16, "lower bound visited {visits} nodes");
    }

    #[test]
    fn best_fit_does_not_rescan_offsets_for_each_candidate() {
        let root = PageRoot::new(16384);
        let page = PageAllocator::new(&root, 128, 16).unwrap();
        let first = page.allocate(8, 1).unwrap();
        let guard = page.allocate(8, 1).unwrap();
        page.release(first).unwrap();
        SEARCH_VISITS.with(|count| count.set(0));
        let selected = page.allocate(4, 1).unwrap();
        assert_eq!(selected.offset, 0);
        let visits = SEARCH_VISITS.with(|count| count.get());
        assert!(visits <= 16, "best fit visited {visits} nodes");
        page.release(selected).unwrap();
        page.release(guard).unwrap();
    }

    #[test]
    fn free_index_accepts_129_separate_free_extents() {
        let root = PageRoot::new(1_000_000);
        let page = PageAllocator::new(&root, 258, 1).unwrap();
        let mut owners = Vec::new();
        for _ in 0..258 {
            owners.push(page.allocate(1, 1).unwrap());
        }
        let mut _kept = Vec::new();
        for (i, owner) in owners.into_iter().enumerate() {
            if i % 2 == 0 {
                page.release(owner).unwrap();
            } else {
                _kept.push(owner);
            }
        }
        let expected: Vec<_> = (0..129).map(|i| (1, i * 2)).collect();
        assert_eq!(page.indexed_free_extents(), expected);
    }

    #[test]
    fn free_index_is_exact_and_sorted() {
        let root = PageRoot::new(65536);
        let page = PageAllocator::new(&root, 128, 1).unwrap();
        let owners: Vec<_> = (0..128).map(|_| page.allocate(1, 1).unwrap()).collect();
        let mut _kept = Vec::new();
        for (i, owner) in owners.into_iter().enumerate() {
            if i % 2 == 0 {
                page.release(owner).unwrap();
            } else {
                _kept.push(owner);
            }
        }
        let expected: Vec<_> = (0..64).map(|i| (1, i * 2)).collect();
        let indexed = page.indexed_free_extents();
        assert_eq!(indexed, expected);
        let mut sorted = indexed.clone();
        sorted.sort();
        assert_eq!(
            indexed, sorted,
            "free index must stay ordered by (len, offset)"
        );
        assert_eq!(
            indexed.windows(2).filter(|w| w[0] == w[1]).count(),
            0,
            "free index must not contain duplicates"
        );
    }

    #[test]
    fn free_index_tracks_split_coalesce_and_failed_preparation() {
        let root = PageRoot::new(16384);
        let page = PageAllocator::new(&root, 128, 16).unwrap();
        let a = page.allocate(16, 1).unwrap();
        let b = page.allocate(16, 1).unwrap();
        let c = page.allocate(16, 1).unwrap();
        page.release(a).unwrap();
        assert_eq!(page.indexed_free_extents(), vec![(16, 0), (80, 48)]);
        root.fail_next();
        assert!(matches!(page.allocate(8, 1), Err(Error::BackendFailure)));
        assert_eq!(page.indexed_free_extents(), vec![(16, 0), (80, 48)]);
        page.release(b).unwrap();
        assert_eq!(page.indexed_free_extents(), vec![(32, 0), (80, 48)]);
        page.release(c).unwrap();
        assert_eq!(page.indexed_free_extents(), vec![(128, 0)]);
    }

    #[test]
    fn allocation_prefers_smallest_feasible_free_extent() {
        let root = PageRoot::new(16384);
        let page = PageAllocator::new(&root, 128, 16).unwrap();
        let large = page.allocate(32, 1).unwrap();
        let guard = page.allocate(8, 1).unwrap();
        let small = page.allocate(16, 1).unwrap();
        let guard2 = page.allocate(8, 1).unwrap();
        let tail = page.allocate(64, 1).unwrap();
        page.release(large).unwrap();
        page.release(small).unwrap();
        let selected = page.allocate(12, 1).unwrap();
        assert_eq!(selected.offset, 40);
        page.release(selected).unwrap();
        page.release(guard).unwrap();
        page.release(guard2).unwrap();
        page.release(tail).unwrap();
    }

    #[test]
    fn failed_metadata_does_not_consume_last_id() {
        let root = PageRoot::new(16384);
        let page = PageAllocator::new(&root, 128, 64).unwrap();
        // Exact-fit allocation: no free fragment, so exactly one new ID is
        // needed (for the allocated extent). Set the cursor to u64::MAX.
        page.state
            .get()
            .lock()
            .unwrap()
            .core
            .ids
            .set_next_for_tests(u64::MAX);
        root.fail_next();
        assert!(matches!(page.allocate(128, 1), Err(Error::BackendFailure)));
        // ID u64::MAX was peeked but not consumed by the failed allocation.
        let owner = page.allocate(128, 1).unwrap();
        assert_eq!(owner.key.unwrap().1.raw(), u64::MAX);
        page.release(owner).unwrap();
        // Cursor is now exhausted; no further IDs can be issued.
        assert_eq!(page.state.get().lock().unwrap().core.ids.peek(), None);
    }

    #[test]
    fn fragmented_page_is_not_budget_exhaustion() {
        let root = PageRoot::new(16384);
        let page = PageAllocator::new(&root, 32, 8).unwrap();
        let a = page.allocate(8, 1).unwrap();
        let b = page.allocate(8, 1).unwrap();
        let c = page.allocate(8, 1).unwrap();
        let d = page.allocate(8, 1).unwrap();
        page.release(a).unwrap();
        page.release(c).unwrap();
        assert_eq!(page.free_bytes(), 16);
        assert!(matches!(
            page.allocate(12, 1),
            Err(Error::NoContiguousExtent)
        ));
        page.release(b).unwrap();
        page.release(d).unwrap();
    }

    #[test]
    fn wrong_page_release_returns_owner_and_drop_reclaims_backing() {
        let root = PageRoot::new(16384);
        {
            let a = PageAllocator::new(&root, 128, 64).unwrap();
            let b = PageAllocator::new(&root, 128, 64).unwrap();
            let owner = a.allocate(16, 1).unwrap();
            let (error, owner) = b.release(owner).unwrap_err();
            assert_eq!(error, Error::StaleGeneration);
            assert_eq!(a.free_bytes(), 112);
            a.release(owner).unwrap();
            assert_eq!(a.free_bytes(), 128);
        }
        assert_eq!(root.charged(), 0);
        assert_eq!(root.outstanding(), 0);
    }

    #[test]
    fn stale_extent_cannot_release_reused_range() {
        let root = PageRoot::new(16384);
        let page = PageAllocator::new(&root, 4096, 64).unwrap();
        let a = page.allocate(16, 1).unwrap();
        let stale = a.key.unwrap();
        page.release(a).unwrap();
        let b = page.allocate(16, 1).unwrap();
        assert_eq!(b.offset, 0);
        assert_eq!(page.release_key(stale), Err(Error::StaleGeneration));
        assert_eq!(page.free_bytes(), 4080);
        page.release(b).unwrap();
        assert_eq!(page.free_bytes(), 4096);
    }

    #[test]
    fn split_coalesce_and_release_use_no_allocations() {
        let root = PageRoot::new(16384);
        let page = PageAllocator::new(&root, 128, 64).unwrap();
        let a = page.allocate(3, 1).unwrap();
        let b = page.allocate(8, 8).unwrap();
        assert_eq!(b.offset, 8);
        let calls = root.backend_calls();
        page.release(a).unwrap();
        page.release(b).unwrap();
        assert_eq!(root.backend_calls(), calls);
        assert_eq!(page.free_bytes(), 128);
        assert_eq!(page.allocate(128, 1).unwrap().offset, 0);
    }

    #[test]
    fn failed_split_preserves_page_and_charge() {
        let root = PageRoot::new(16384);
        let page = PageAllocator::new(&root, 128, 64).unwrap();
        let charge = root.charged();
        root.fail_next();
        assert!(matches!(page.allocate(8, 1), Err(Error::BackendFailure)));
        assert_eq!(page.free_bytes(), 128);
        assert_eq!(root.charged(), charge);
        assert_eq!(root.outstanding(), charge);
    }

    #[test]
    fn second_split_metadata_failure_rolls_back_first() {
        let root = PageRoot::new(16384);
        let page = PageAllocator::new(&root, 128, 64).unwrap();
        let a = page.allocate(3, 1).unwrap();
        let charge = root.charged();
        root.fail_after(2);
        assert!(matches!(page.allocate(8, 8), Err(Error::BackendFailure)));
        assert_eq!(page.free_bytes(), 125);
        assert_eq!(root.charged(), charge);
        page.release(a).unwrap();
        assert_eq!(page.free_bytes(), 128);
    }

    #[test]
    fn fragmented_best_fit_failure_preserves_state_and_charge() {
        let root = PageRoot::new(16384);
        let page = PageAllocator::new(&root, 128, 8).unwrap();
        let first = page.allocate(32, 1).unwrap();
        let guard = page.allocate(16, 1).unwrap();
        page.release(first).unwrap();
        let charge = root.charged();
        root.fail_next();
        assert!(matches!(page.allocate(16, 1), Err(Error::BackendFailure)));
        assert_eq!(page.free_bytes(), 112);
        assert_eq!(root.charged(), charge);
        assert_eq!(root.outstanding(), charge);
        let selected = page.allocate(16, 1).unwrap();
        assert_eq!(selected.offset, 0);
        page.release(selected).unwrap();
        page.release(guard).unwrap();
    }

    #[test]
    fn other_page_key_is_rejected() {
        let root = PageRoot::new(16384);
        let a = PageAllocator::new(&root, 128, 64).unwrap();
        let b = PageAllocator::new(&root, 128, 64).unwrap();
        let owner = a.allocate(16, 1).unwrap();
        let other = b.allocate(16, 1).unwrap();
        assert_eq!(
            b.release_key(owner.key.unwrap()),
            Err(Error::StaleGeneration)
        );
        assert_eq!(b.free_bytes(), 112);
        b.release(other).unwrap();
        a.release(owner).unwrap();
    }

    /// stale private extent ID is rejected; reused extent stays
    /// intact; 4080 free out of 4096 after stale release.
    #[test]
    fn stale_extent_id_rejects_reused_range_keeps_4080_free() {
        let root = PageRoot::new(16384);
        let page = PageAllocator::new(&root, 4096, 64).unwrap();
        let a = page.allocate(16, 1).unwrap();
        let stale = a.key.unwrap();
        page.release(a).unwrap();
        let b = page.allocate(16, 1).unwrap();
        assert_eq!(b.offset, 0);
        assert_eq!(page.release_key(stale), Err(Error::StaleGeneration));
        assert_eq!(page.free_bytes(), 4080);
        page.release(b).unwrap();
        assert_eq!(page.free_bytes(), 4096);
    }

    /// Best fit picks the smallest feasible free extent, not the first.
    #[test]
    fn best_fit_picks_smallest_feasible() {
        let root = PageRoot::new(16384);
        let page = PageAllocator::new(&root, 4096, 1).unwrap();
        let first = page.allocate(100, 1).unwrap(); // [0, 100)
        let second = page.allocate(50, 1).unwrap(); // [100, 150)
        page.release(first).unwrap(); // free [0, 100)
        // Free extents: [0,100) len 100 and [150,4096) len 3946.
        // Best fit for 80 is [0,100) (smallest len >= 80).
        let selected = page.allocate(80, 1).unwrap();
        assert_eq!(selected.offset, 0);
        page.release(selected).unwrap();
        page.release(second).unwrap();
    }

    /// Coalescing creates a larger free extent usable by the next allocation.
    #[test]
    fn coalesced_free_extent_is_reused() {
        let root = PageRoot::new(8192);
        let page = PageAllocator::new(&root, 1024, 1).unwrap();
        let o0 = page.allocate(64, 1).unwrap(); // [0, 64)
        let o1 = page.allocate(64, 1).unwrap(); // [64, 128)
        let o2 = page.allocate(64, 1).unwrap(); // [128, 192)
        let o3 = page.allocate(64, 1).unwrap(); // [192, 256)
        page.release(o1).unwrap();
        page.release(o2).unwrap(); // coalesces into [64, 192) len 128
        assert_eq!(page.free_bytes(), 896);
        let big = page.allocate(128, 1).unwrap();
        assert_eq!(big.offset, 64);
        page.release(o0).unwrap();
        page.release(o3).unwrap();
        page.release(big).unwrap();
        assert_eq!(page.free_bytes(), 1024);
    }

    /// Release allocates nothing, and the page is fully reusable afterwards.
    #[test]
    fn release_allocates_nothing() {
        let root = PageRoot::new(16384);
        let page = PageAllocator::new(&root, 128, 64).unwrap();
        let a = page.allocate(3, 1).unwrap();
        let b = page.allocate(8, 8).unwrap();
        assert_eq!(b.offset, 8);
        let calls = root.backend_calls();
        page.release(a).unwrap();
        page.release(b).unwrap();
        assert_eq!(root.backend_calls(), calls);
        assert_eq!(page.free_bytes(), 128);
        assert_eq!(page.allocate(128, 1).unwrap().offset, 0);
    }

    /// Full-page allocation succeeds after interleaved allocations and releases.
    #[test]
    fn interleaved_alloc_release_stays_consistent() {
        let root = PageRoot::new(8192);
        let page = PageAllocator::new(&root, 1024, 1).unwrap();
        let o0 = page.allocate(64, 1).unwrap(); // [0, 64)
        let o1 = page.allocate(64, 1).unwrap(); // [64, 128)
        let o2 = page.allocate(64, 1).unwrap(); // [128, 192)
        let o3 = page.allocate(64, 1).unwrap(); // [192, 256)
        let o4 = page.allocate(64, 1).unwrap(); // [256, 320)
        let o5 = page.allocate(64, 1).unwrap(); // [320, 384)
        let o6 = page.allocate(64, 1).unwrap(); // [384, 448)
        let o7 = page.allocate(64, 1).unwrap(); // [448, 512)
        // Release adjacent middle pair -> coalesces into [64, 192) len 128.
        page.release(o1).unwrap();
        page.release(o2).unwrap();
        assert_eq!(page.free_bytes(), 640);
        let big = page.allocate(128, 1).unwrap();
        assert_eq!(big.offset, 64);
        page.release(o0).unwrap();
        page.release(o3).unwrap();
        page.release(o4).unwrap();
        page.release(o5).unwrap();
        page.release(o6).unwrap();
        page.release(o7).unwrap();
        page.release(big).unwrap();
        assert_eq!(page.free_bytes(), 1024);
        assert_eq!(page.allocate(1024, 1).unwrap().offset, 0);
    }

    /// Both left and right neighbors coalesce into one extent at once via the
    /// offset index, with both indexes staying in sync.
    #[test]
    fn release_coalesces_both_neighbors_at_once() {
        let root = PageRoot::new(16384);
        let page = PageAllocator::new(&root, 256, 1).unwrap();
        let left = page.allocate(32, 1).unwrap(); // [0, 32)
        let mid = page.allocate(32, 1).unwrap(); // [32, 64)
        let right = page.allocate(32, 1).unwrap(); // [64, 96)
        let tail = page.allocate(32, 1).unwrap(); // [96, 128)
        page.release(left).unwrap(); // free [0, 32)
        page.release(right).unwrap(); // free [64, 96)
        assert_eq!(page.free_bytes(), 192);
        check_invariants(&page, 256);
        // Release the middle allocated extent: coalesces left+mid+right into [0, 96).
        page.release(mid).unwrap();
        assert_eq!(page.free_bytes(), 224);
        assert_eq!(page.indexed_free_extents(), vec![(96, 0), (128, 128)]);
        check_invariants(&page, 256);
        page.release(tail).unwrap();
        assert_eq!(page.free_bytes(), 256);
        assert_eq!(page.allocate(256, 1).unwrap().offset, 0);
    }

    /// Offset index finds the right neighbor even when a smaller free extent
    /// exists elsewhere (no full scan required).
    #[test]
    fn offset_index_finds_right_neighbor_directly() {
        let root = PageRoot::new(16384);
        let page = PageAllocator::new(&root, 256, 1).unwrap();
        let a = page.allocate(32, 1).unwrap(); // [0, 32)
        let b = page.allocate(32, 1).unwrap(); // [32, 64)
        let c = page.allocate(32, 1).unwrap(); // [64, 96)
        page.release(a).unwrap(); // free [0, 32); tail [96, 256) stays separate
        page.release(c).unwrap(); // free [64, 96); coalesces with tail -> [64, 256)
        assert_eq!(page.indexed_free_extents(), vec![(32, 0), (192, 64)]);
        // Release b [32, 64): right neighbor [64, 256) found via offset index,
        // left neighbor [0, 32) found via offset index -> all coalesce to [0, 256).
        page.release(b).unwrap();
        assert_eq!(page.indexed_free_extents(), vec![(256, 0)]);
        check_invariants(&page, 256);
    }

    /// both indexes reference exactly one canonical record per extent;
    /// free and occupied extents each have exactly one canonical record.
    #[test]
    fn i23_one_canonical_record_per_extent_both_indexes_agree() {
        let root = PageRoot::new(16384);
        let page = PageAllocator::new(&root, 256, 1).unwrap();
        let o0 = page.allocate(32, 1).unwrap();
        let o1 = page.allocate(32, 1).unwrap();
        let o2 = page.allocate(32, 1).unwrap();
        // 3 allocated + 1 free tail = 4 extents => 4 canonical records.
        assert_eq!(page.state.get().lock().unwrap().core.pool.len(), 4);
        check_invariants(&page, 256);
        page.release(o1).unwrap();
        // Still 4 extents (o0, free [32,64), o2, tail) => 4 canonical records.
        assert_eq!(page.state.get().lock().unwrap().core.pool.len(), 4);
        check_invariants(&page, 256);
        page.release(o0).unwrap();
        // Coalesced [0, 64) + o2 + tail = 3 extents => 3 canonical records.
        assert_eq!(page.state.get().lock().unwrap().core.pool.len(), 3);
        check_invariants(&page, 256);
        page.release(o2).unwrap();
        // All free, coalesced into one [0, 256) => 1 canonical record.
        assert_eq!(page.state.get().lock().unwrap().core.pool.len(), 1);
        check_invariants(&page, 256);
    }

    /// `ExtentOwner` is a linear, non-`Copy` owner. Dropping it on normal
    /// scope exit frees the extent, returns its charge, and allocates nothing,
    /// exactly once, even when `release` was never called.
    #[test]
    fn extent_owner_drop_frees_extent_on_normal_return() {
        let root = PageRoot::new(16384);
        let page = PageAllocator::new(&root, 128, 64).unwrap();
        let before = root.charged();
        let calls_before_drop;
        {
            let _owner = page.allocate(16, 1).unwrap();
            assert_eq!(page.free_bytes(), 112);
            calls_before_drop = root.backend_calls();
        } // `owner` drops here: extent must be returned, charge back, no alloc.
        assert_eq!(page.free_bytes(), 128);
        assert_eq!(root.charged(), before);
        assert_eq!(root.backend_calls(), calls_before_drop); // drop allocates nothing
        check_invariants(&page, 128);
    }

    /// dropping during unwind frees the extent exactly once.
    #[test]
    fn extent_owner_drop_frees_extent_on_unwind() {
        let root = PageRoot::new(16384);
        let page = PageAllocator::new(&root, 128, 64).unwrap();
        let before = root.charged();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _owner = page.allocate(16, 1).unwrap();
            assert_eq!(page.free_bytes(), 112);
            panic!("extent owner unwind");
        }));
        assert!(result.is_err());
        assert_eq!(page.free_bytes(), 128);
        assert_eq!(root.charged(), before);
        check_invariants(&page, 128);
    }

    /// explicit `release` consumes the owner, so `Drop` does not run,
    /// no double free. Charge already returned by `release`.
    #[test]
    fn extent_owner_explicit_release_prevents_drop_free() {
        let root = PageRoot::new(16384);
        let page = PageAllocator::new(&root, 128, 64).unwrap();
        let before = root.charged();
        let owner = page.allocate(16, 1).unwrap();
        page.release(owner).unwrap();
        assert_eq!(root.charged(), before);
        assert_eq!(page.free_bytes(), 128);
        check_invariants(&page, 128);
    }

    /// `mem::forget` is sound, charge is deliberately retained (leaked)
    /// and no double-free / UB occurs. Ignored under default Miri leak check;
    /// verified explicitly with `MIRIFLAGS=-Zmiri-ignore-leaks ... --ignored`.
    #[test]
    #[cfg_attr(miri, ignore)]
    #[allow(clippy::forget_non_drop)]
    fn extent_owner_forgotten_retains_charge_soundly() {
        let root = PageRoot::new(16384);
        let page = PageAllocator::new(&root, 128, 64).unwrap();
        let owner = page.allocate(16, 1).unwrap();
        let charge = root.charged();
        assert_eq!(page.free_bytes(), 112);
        std::mem::forget(owner);
        assert_eq!(root.charged(), charge);
        assert_eq!(page.free_bytes(), 112);
        check_invariants(&page, 128);
        drop(page);
        assert_eq!(root.charged(), charge);
        assert_eq!(root.outstanding(), charge);
    }

    #[test]
    fn extent_owner_multiple_simultaneous_drop_coalesces_without_alloc() {
        let root = PageRoot::new(16384);
        let page = PageAllocator::new(&root, 128, 64).unwrap();
        let initial_charge = root.charged();
        let calls_before;
        {
            let a = page.allocate(32, 1).unwrap();
            let b = page.allocate(32, 1).unwrap();
            let c = page.allocate(32, 1).unwrap();
            calls_before = root.backend_calls();
            assert_eq!(page.free_bytes(), 32);
            drop(b);
            assert_eq!(page.free_bytes(), 64);
            drop(a);
            assert_eq!(page.free_bytes(), 96);
            drop(c);
        }
        assert_eq!(page.free_bytes(), 128);
        assert_eq!(root.charged(), initial_charge);
        assert_eq!(root.backend_calls(), calls_before);
        check_invariants(&page, 128);
    }

    #[test]
    fn extent_owner_survives_page_move_and_outlives_page_handle() {
        let root = PageRoot::new(16384);
        let page = PageAllocator::new(&root, 128, 64).unwrap();
        let owner_a = page.allocate(16, 1).unwrap();
        let moved_page = page;
        assert_eq!(moved_page.free_bytes(), 112);
        let owner_b = moved_page.allocate(16, 1).unwrap();
        assert_eq!(moved_page.free_bytes(), 96);
        drop(moved_page);
        assert!(root.charged() > 0);
        assert!(root.outstanding() > 0);
        drop(owner_a);
        assert!(root.charged() > 0);
        drop(owner_b);
        assert_eq!(root.charged(), 0);
        assert_eq!(root.outstanding(), 0);
    }

    #[test]
    fn wrong_page_release_preserves_owner_and_drop_frees_original_page() {
        let root = PageRoot::new(16384);
        let a = PageAllocator::new(&root, 128, 64).unwrap();
        let b = PageAllocator::new(&root, 128, 64).unwrap();
        let owner = a.allocate(16, 1).unwrap();
        let (error, returned) = b.release(owner).unwrap_err();
        assert_eq!(error, Error::StaleGeneration);
        assert_eq!(a.free_bytes(), 112);
        drop(returned);
        assert_eq!(a.free_bytes(), 128);
        check_invariants(&a, 128);
        check_invariants(&b, 128);
    }

    #[test]
    fn release_and_drop_succeed_when_budget_is_exhausted() {
        let root_probe = PageRoot::new(16384);
        let probe_page = PageAllocator::new(&root_probe, 128, 64).unwrap();
        let _p1 = probe_page.allocate(16, 1).unwrap();
        let _p2 = probe_page.allocate(16, 1).unwrap();
        let peak_limit = root_probe.backend_peak();
        let steady_charge = root_probe.charged();

        let root = PageRoot::new(peak_limit);
        let page = PageAllocator::new(&root, 128, 64).unwrap();
        let o1 = page.allocate(16, 1).unwrap();
        let o2 = page.allocate(16, 1).unwrap();
        assert_eq!(root.charged(), steady_charge);
        assert!(matches!(
            page.allocate(16, 1),
            Err(Error::LimitExceeded { .. })
        ));

        let calls = root.backend_calls();
        drop(o1);
        assert_eq!(page.free_bytes(), 112);
        page.release(o2).unwrap();
        assert_eq!(page.free_bytes(), 128);
        assert_eq!(root.backend_calls(), calls);
        drop(page);
        assert_eq!(root.charged(), 0);
        assert_eq!(root.outstanding(), 0);
    }

    #[test]
    fn page_new_fault_injection_rolls_back_every_acquisition() {
        // Acquisitions in PageAllocator::new:
        // 1: page backing, 2: canonical pool leaf 0,
        // 3: canonical node, 4: offset node, 5: size node, 6: SharedOwned block.
        for failure in 1..=6 {
            let root = PageRoot::new(16384);
            root.fail_after(failure);
            assert!(matches!(
                PageAllocator::new(&root, 128, 64),
                Err(Error::BackendFailure)
            ));
            assert_eq!(root.charged(), 0);
            assert_eq!(root.outstanding(), 0);
            assert_eq!(root.backend_calls(), failure);
        }
    }

    #[test]
    fn poisoned_page_state_fails_closed_without_double_panic() {
        let root = PageRoot::new(16384);
        let page = PageAllocator::new(&root, 128, 64).unwrap();
        let owner = page.allocate(16, 1).unwrap();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = page.state.get().lock().unwrap();
            panic!("poison page state");
        }));
        assert!(result.is_err());
        // Dropping owner must not panic or double-panic even when PageState is poisoned.
        drop(owner);
        // Subsequent operations fail closed rather than blindly resuming corrupt state.
        assert_eq!(page.allocate(16, 1).unwrap_err(), Error::Closed);
        drop(page);
        assert_eq!(root.charged(), 0);
        assert_eq!(root.outstanding(), 0);
    }

    #[test]
    fn r02_page_allocator_obeys_exact_layout_limit() {
        let probe_root = PageRoot::new(65536);
        let probe = PageAllocator::new(&probe_root, 4096, 64).unwrap();
        let new_peak = probe_root.backend_peak();
        let new_steady = probe_root.charged();
        let owner = probe.allocate(128, 16).unwrap();
        let alloc_peak = probe_root.backend_peak();
        let alloc_steady = probe_root.charged();
        drop(owner);
        drop(probe);

        // Limit - 1 fails PageAllocator::new and leaves zero charge/outstanding.
        let short_root = PageRoot::new(new_peak - 1);
        assert!(matches!(
            PageAllocator::new(&short_root, 4096, 64),
            Err(Error::LimitExceeded { .. })
        ));
        assert_eq!((short_root.charged(), short_root.outstanding()), (0, 0));

        // Exact peak limit succeeds for both new and allocate, then returns to 0.
        let exact_root = PageRoot::new(alloc_peak);
        let page = PageAllocator::new(&exact_root, 4096, 64).unwrap();
        assert_eq!(exact_root.charged(), new_steady);
        let ext = page.allocate(128, 16).unwrap();
        assert_eq!(exact_root.charged(), alloc_steady);
        assert_eq!(exact_root.outstanding(), alloc_steady);
        assert!(exact_root.backend_peak() <= alloc_peak);
        drop(ext);
        assert_eq!(exact_root.charged(), new_steady);
        drop(page);
        assert_eq!((exact_root.charged(), exact_root.outstanding()), (0, 0));
    }

    #[test]
    fn deterministic_interval_oracle_matches_page_allocator() {
        // Simple reference oracle: Vec of (offset, len, Option<ExtentOwner>).
        let root = PageRoot::new(1_000_000);
        let page = PageAllocator::new(&root, 512, 32).unwrap();
        let mut oracle: Vec<(usize, usize, bool)> = vec![(0, 512, false)];
        let mut live: Vec<(usize, usize, ExtentOwner<'_>)> = Vec::new();
        let mut rng = 0x9E37_79B9u32;

        let steps = if cfg!(miri) { 30 } else { 300 };
        for _ in 0..steps {
            rng = rng.wrapping_mul(1664525).wrapping_add(1013904223);
            if !live.is_empty() && (rng & 3) == 0 {
                let idx = (rng as usize >> 8) % live.len();
                let (off, len, owner) = live.swap_remove(idx);
                page.release(owner).unwrap();
                let pos = oracle
                    .iter()
                    .position(|e| e.0 == off && e.1 == len && e.2)
                    .unwrap();
                oracle[pos].2 = false;
                // Coalesce adjacent free intervals in oracle.
                let mut i = 0;
                while i + 1 < oracle.len() {
                    if !oracle[i].2 && !oracle[i + 1].2 {
                        oracle[i].1 += oracle[i + 1].1;
                        oracle.remove(i + 1);
                    } else {
                        i += 1;
                    }
                }
            } else {
                let size = (rng as usize >> 8) % 31 + 1;
                let align = 1usize << ((rng >> 16) % 6); // 1..=32
                // Oracle best-fit: smallest (len, offset) free interval where extent_fit succeeds.
                let expected = oracle
                    .iter()
                    .enumerate()
                    .filter(|(_, e)| !e.2)
                    .filter_map(|(i, e)| {
                        CheckedLayout::extent_fit(e.0, e.1, size, align)
                            .map(|fit| (e.1, e.0, i, fit))
                    })
                    .min_by_key(|&(len, off, _, _)| (len, off));

                match (page.allocate(size, align), expected) {
                    (Ok(owner), Some((_, _, idx, (start, end)))) => {
                        assert_eq!(owner.offset, start);
                        let (base, len, _) = oracle.remove(idx);
                        let mut insert_at = idx;
                        if start > base {
                            oracle.insert(insert_at, (base, start - base, false));
                            insert_at += 1;
                        }
                        oracle.insert(insert_at, (start, end - start, true));
                        insert_at += 1;
                        if end < base + len {
                            oracle.insert(insert_at, (end, base + len - end, false));
                        }
                        live.push((start, end - start, owner));
                    }
                    (Err(Error::NoContiguousExtent), None) => {}
                    (res, exp) => panic!("oracle mismatch: actual={res:?}, expected={exp:?}"),
                }
            }
            let oracle_free: Vec<(usize, usize)> = {
                let mut v: Vec<_> = oracle.iter().filter(|e| !e.2).map(|e| (e.1, e.0)).collect();
                v.sort_unstable();
                v
            };
            assert_eq!(page.indexed_free_extents(), oracle_free);
        }
        drop(live);
        assert_eq!(page.free_bytes(), 512);
        drop(page);
        assert_eq!((root.charged(), root.outstanding()), (0, 0));
    }

    /// PT03: owner-visible allocator invariants over random
    /// allocate/release sequences. The model does not replicate the
    /// placement policy; it tracks live extents and checks only
    /// conditions that must always hold: alignment, bounds,
    /// disjointness, exact free-byte accounting, no charge change on
    /// failed allocation, unique generational ids, and full
    /// coalescing back to an empty page. The exact free-list shape
    /// is covered by the oracle test above.
    #[test]
    fn proptest_allocator_model_invariants() {
        use proptest::collection::vec as prop_vec;
        use proptest::prelude::*;

        const PAGE: usize = 1024;
        let cases: u32 = match std::env::var("PACE_PROPTEST_CASES") {
            Ok(raw) => raw
                .parse()
                .unwrap_or_else(|_| panic!("invalid PACE_PROPTEST_CASES={raw:?}")),
            Err(_) => 64,
        };
        assert!(
            (1..=100_000).contains(&cases),
            "PACE_PROPTEST_CASES={cases}"
        );
        // In-process runner (no per-case fork timeout here; the
        // process-level bound comes from the test runner). The
        // fork+timeout path is exercised by the integration suite's
        // proptest! tests.
        let config = ProptestConfig {
            cases,
            max_shrink_iters: 4096,
            ..ProptestConfig::default()
        };

        #[derive(Debug, Clone, Copy)]
        enum Op {
            Alloc(usize, u32),
            Release(usize),
        }
        let sizes = [
            0usize, 1, 3, 8, 16, 63, 64, 65, 128, 256, 512, 1024, 1025, 2048,
        ];
        let strat = prop_vec(
            prop_oneof![
                (0..sizes.len(), 0..=7u32).prop_map(|(si, e)| Op::Alloc(sizes[si], e)),
                any::<usize>().prop_map(Op::Release),
            ],
            16..=64,
        );

        let mut runner = proptest::test_runner::TestRunner::new(config);
        runner
            .run(&strat, |ops| {
                let root = PageRoot::new(4_000_000);
                let page = PageAllocator::new(&root, PAGE, 64).unwrap();
                struct Live<'a> {
                    owner: ExtentOwner<'a>,
                    key: Key,
                    offset: usize,
                    len: usize,
                }
                let mut live: Vec<Live<'_>> = Vec::new();
                let mut history: Vec<u64> = Vec::new();

                for op in ops {
                    let op = if live.is_empty() && matches!(op, Op::Release(_)) {
                        Op::Alloc(8, 3)
                    } else {
                        op
                    };
                    match op {
                        Op::Alloc(size, align_exp) => {
                            let align = 1usize << align_exp;
                            let free_before = page.free_bytes();
                            let charged_before = root.charged();
                            match page.allocate(size, align) {
                                Ok(owner) => {
                                    let key = owner.key.expect("allocated owner has key");
                                    let (offset, len) = {
                                        let guard = page.state.get().lock().unwrap();
                                        let rec = guard.core.pool.get(key.2).expect("record");
                                        (rec.offset, rec.len)
                                    };
                                    assert_eq!(offset, owner.offset);
                                    assert_eq!(offset % align, 0, "alignment violated");
                                    assert!(offset + len <= PAGE, "extent out of bounds");
                                    assert!(len >= size, "extent smaller than request");
                                    for other in &live {
                                        assert!(
                                            offset + len <= other.offset
                                                || other.offset + other.len <= offset,
                                            "overlapping live extents"
                                        );
                                    }
                                    assert!(!history.contains(&key.1.raw()), "extent id reused");
                                    history.push(key.1.raw());
                                    live.push(Live {
                                        owner,
                                        key,
                                        offset,
                                        len,
                                    });
                                    let used: usize = live.iter().map(|l| l.len).sum();
                                    assert_eq!(page.free_bytes(), PAGE - used);
                                }
                                Err(_) => {
                                    assert_eq!(page.free_bytes(), free_before);
                                    assert_eq!(root.charged(), charged_before);
                                }
                            }
                        }
                        Op::Release(raw) => {
                            let idx = raw % live.len();
                            let entry = live.swap_remove(idx);
                            assert_eq!(entry.key, entry.owner.key.unwrap());
                            page.release(entry.owner).unwrap();
                            let used: usize = live.iter().map(|l| l.len).sum();
                            assert_eq!(page.free_bytes(), PAGE - used);
                        }
                    }
                    check_invariants(&page, PAGE);
                }

                for entry in live.drain(..) {
                    page.release(entry.owner).unwrap();
                }
                assert_eq!(page.free_bytes(), PAGE);
                let whole = page.allocate(PAGE, 1).unwrap();
                page.release(whole).unwrap();
                check_invariants(&page, PAGE);
                drop(page);
                assert_eq!((root.charged(), root.outstanding()), (0, 0));
                Ok(())
            })
            .unwrap();
    }
}
