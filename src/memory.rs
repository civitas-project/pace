//! Multi-page local memory engine.
//!
//! Manages separate pinned, movable, and dedicated (oversized/high-alignment)
//! native pages built on top of `RawPage` and `SlotTable`. Supports fallible
//! staged page acquisition with complete rollback, allocation-free
//! extent release, lease/quarantine retirement guards,
//! and optional bounded warm retention with pressure-triggered trimming.

use crate::sync_adapter::atomic::{AtomicUsize, Ordering};
use std::ptr::NonNull;

use crate::Error;
use crate::backend::{RawOwned, StagedRawOwned};
use crate::page::{Key, RawPage};
use crate::resource::PageRoot;
use crate::slab::{SlotKey, SlotTable};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PageKind {
    Pinned,
    Movable,
    Dedicated,
}

#[cfg(test)]
mod lease_tests {
    use super::*;

    #[test]
    fn quarantined_page_is_removed_from_availability_index() {
        let root = PageRoot::new(256 * 1024);
        let mut pool = MemoryPool::new(128, 64);
        let first = pool.allocate(&root, 32, 1, false).unwrap();
        pool.mark_quarantined(first.page_slot);
        let second = pool.allocate(&root, 32, 1, false).unwrap();
        assert_ne!(first.page_slot, second.page_slot);
        pool.pages
            .get_mut(first.page_slot)
            .unwrap()
            .get_mut()
            .quarantined = 0;
        pool.release(&root, first).unwrap();
        pool.release(&root, second).unwrap();
        assert_eq!(root.charged(), 0);
    }

    #[test]
    fn availability_skips_misaligned_page_and_reindexes_coalesced_space() {
        let root = PageRoot::new(256 * 1024);
        let mut pool = MemoryPool::new(128, 64);
        let prefix = pool.allocate(&root, 1, 1, false).unwrap();
        let hole = pool.allocate(&root, 63, 1, false).unwrap();
        let suffix = pool.allocate(&root, 64, 1, false).unwrap();
        assert_eq!(prefix.page_slot, suffix.page_slot);
        pool.release(&root, hole).unwrap();
        let aligned = pool.allocate(&root, 32, 64, false).unwrap();
        assert_ne!(aligned.page_slot, prefix.page_slot);
        pool.release(&root, suffix).unwrap();
        let reused = pool.allocate(&root, 64, 64, false).unwrap();
        assert_eq!(reused.page_slot, prefix.page_slot);
        for location in [aligned, reused, prefix] {
            pool.release(&root, location).unwrap();
        }
        assert_eq!(root.charged(), 0);
    }

    #[test]
    #[ignore = "release comparison"]
    fn compare_page_index_and_linear_lookup() {
        let root = PageRoot::new(1024 * 1024);
        let mut pool = MemoryPool::new(128, 64);
        let eligible = pool.allocate(&root, 64, 1, false).unwrap();
        let fillers: [_; 96] =
            std::array::from_fn(|_| pool.allocate(&root, 128, 1, false).unwrap());
        let mut samples = [[0; 2]; 17];
        for (sample, times) in samples.iter_mut().enumerate() {
            for mode in [sample % 2, 1 - sample % 2] {
                let start = std::time::Instant::now();
                for _ in 0..2048 {
                    let pool = std::hint::black_box(&pool);
                    let found = if mode == 0 {
                        pool.available_page(PageKind::Pinned, 64, 64, None)
                    } else {
                        let mut cursor = pool.pinned_head;
                        loop {
                            let Some(key) = cursor else { break None };
                            let page = pool.pages.get(key).unwrap().get();
                            if page.core.has_fitting_extent(64, 64) {
                                break Some(key);
                            }
                            cursor = page.next;
                        }
                    };
                    assert_eq!(std::hint::black_box(found), Some(eligible.page_slot));
                }
                times[mode] = start.elapsed().as_nanos();
            }
        }
        for (mode, label) in ["indexed", "linear"].into_iter().enumerate() {
            let mut times = samples.map(|sample| sample[mode]);
            times.sort_unstable();
            println!("page lookup {label}: median {} ns / 2048 queries", times[8]);
        }
        for location in fillers.into_iter().chain([eligible]) {
            pool.release(&root, location).unwrap();
        }
        assert_eq!(root.charged(), 0);
    }

    #[test]
    #[ignore = "run in release with --ignored --nocapture for comparative timings"]
    fn compare_individual_and_batch_extent_release() {
        const SAMPLES: usize = 17;
        const EXTENTS: usize = 64;
        let mut timings = [[0; 2]; SAMPLES];
        let mut peaks = [0; 2];
        for (sample, times) in timings.iter_mut().enumerate() {
            for mode in [sample % 2, 1 - sample % 2] {
                let root = PageRoot::new(512 * 1024);
                let mut pool = MemoryPool::new(512, 64);
                let extents: [_; EXTENTS] =
                    std::array::from_fn(|_| pool.allocate(&root, 64, 8, true).unwrap());
                assert_eq!(pool.page_count(), 8);
                let start = std::time::Instant::now();
                if mode == 0 {
                    for extent in extents {
                        pool.release(&root, extent).unwrap();
                    }
                } else {
                    assert_eq!(pool.release_batch(&root, extents), Ok(8));
                }
                times[mode] = start.elapsed().as_nanos();
                assert_eq!(pool.page_count(), 0);
                assert_eq!((root.charged(), root.outstanding()), (0, 0));
                peaks[mode] = peaks[mode].max(root.backend_peak());
            }
        }
        assert_eq!(peaks[0], peaks[1]);
        for (mode, peak) in peaks.into_iter().enumerate() {
            let mut times = timings.map(|sample| sample[mode]);
            times.sort_unstable();
            let label = if mode == 0 { "individual" } else { "combined" };
            let throughput = (EXTENTS * SAMPLES) as f64 * 1e9 / times.iter().sum::<u128>() as f64;
            println!(
                "{label}: {SAMPLES} samples of {EXTENTS} releases, {throughput:.0}/s, p50={} ns, p95={} ns, peak={peak} B",
                times[SAMPLES / 2],
                times[(SAMPLES - 1) * 95 / 100],
            );
        }
    }

    #[test]
    fn saturated_page_lease_count_never_wraps() {
        let root = PageRoot::new(65536);
        let mut pool = MemoryPool::new(1024, 64);
        let location = pool.allocate(&root, 16, 8, false).unwrap();
        let page = pool.pages.get(location.page_slot).unwrap().get();
        page.active_leases.store(usize::MAX, Ordering::SeqCst);
        assert!(!pool.increment_lease(location.page_slot));
        assert_eq!(page.active_leases.load(Ordering::SeqCst), usize::MAX);
        page.active_leases.store(0, Ordering::SeqCst);
        pool.release(&root, location).unwrap();
        pool.teardown(&root);
        assert_eq!(root.charged(), 0);
    }

    #[test]
    fn rejected_overlapping_relocation_releases_destination() {
        let root = PageRoot::new(65536);
        let mut pool = MemoryPool::new(1024, 64);
        let first = pool.allocate(&root, 16, 8, true).unwrap();
        let second = pool.allocate(&root, 16, 8, true).unwrap();
        pool.release(&root, first).unwrap();
        let before = root.charged();
        let forged = ExtentLocation {
            offset: 1,
            len: 1024,
            ..second
        };
        assert_eq!(
            pool.allocate_relocation_target(&root, forged, 8, 8, false),
            Err(Error::Conflict)
        );
        assert_eq!(root.charged(), before);
        let destination = pool
            .allocate_relocation_target(&root, second, 16, 8, false)
            .unwrap();
        assert_eq!(destination.offset, 0);
        pool.release(&root, destination).unwrap();
        pool.release(&root, second).unwrap();
        pool.teardown(&root);
        assert_eq!(root.charged(), 0);
    }

    #[test]
    fn compaction_target_allocates_exact_lower_hole_not_tighter_upper() {
        // F10: one 512-byte page with holes (0,128) and (256,32); the
        // 32-byte object at 192 must relocate to offset 0 exactly, via
        // the same-page compaction branch (allow_new_page = false).
        let root = PageRoot::new(65536);
        let mut pool = MemoryPool::new(512, 64);
        let a = pool.allocate(&root, 128, 8, true).unwrap();
        let keep = pool.allocate(&root, 64, 8, true).unwrap();
        let obj = pool.allocate(&root, 32, 8, true).unwrap();
        let keep2 = pool.allocate(&root, 32, 8, true).unwrap();
        let x = pool.allocate(&root, 32, 8, true).unwrap();
        let fill = pool.allocate(&root, 224, 8, true).unwrap();
        assert_eq!(
            (
                a.offset,
                keep.offset,
                obj.offset,
                keep2.offset,
                x.offset,
                fill.offset
            ),
            (0, 128, 192, 224, 256, 288)
        );
        assert_eq!(pool.page_count(), 1);
        pool.release(&root, a).unwrap();
        pool.release(&root, x).unwrap();

        let dst = pool
            .allocate_relocation_target(&root, obj, 32, 8, false)
            .unwrap();
        assert_eq!(dst.page_slot, obj.page_slot);
        assert_eq!(dst.offset, 0);

        pool.release(&root, dst).unwrap();
        for loc in [keep, obj, keep2, fill] {
            pool.release(&root, loc).unwrap();
        }
        pool.teardown(&root);
        assert_eq!(root.charged(), 0);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ExtentLocation {
    pub(crate) page_slot: SlotKey,
    pub(crate) key: Key,
    pub(crate) offset: usize,
    pub(crate) len: usize,
    pub(crate) ptr: NonNull<u8>,
}

pub(crate) struct ManagedPage {
    core: RawPage,
    kind: PageKind,
    active_leases: AtomicUsize,
    quarantined: usize,
    retiring: bool,
    prev: Option<SlotKey>,
    next: Option<SlotKey>,
    available: Option<(usize, Option<SlotKey>, Option<SlotKey>)>,
}

impl ManagedPage {
    fn can_reclaim(&self) -> bool {
        self.core.occupied_count() == 0
            && self.active_leases.load(Ordering::SeqCst) == 0
            && self.quarantined == 0
    }
}

pub(crate) struct MemoryPool {
    pages: SlotTable<RawOwned<ManagedPage>>,
    pinned_head: Option<SlotKey>,
    movable_head: Option<SlotKey>,
    dedicated_head: Option<SlotKey>,
    page_size: usize,
    max_alignment: usize,
    warm_limit: usize,
    warm_count: usize,
    availability: [[Option<SlotKey>; usize::BITS as usize]; 2],
}

impl MemoryPool {
    pub(crate) fn matches_occupied(&self, loc: ExtentLocation, size: usize, align: usize) -> bool {
        loc.len == size
            && self.pages.get(loc.page_slot).is_some_and(|page| {
                page.get()
                    .core
                    .matches_occupied(loc.key, loc.offset, loc.len, align, loc.ptr)
            })
    }
    pub(crate) fn new(page_size: usize, max_alignment: usize) -> Self {
        Self {
            pages: SlotTable::new(),
            pinned_head: None,
            movable_head: None,
            dedicated_head: None,
            page_size,
            max_alignment,
            warm_limit: 0,
            warm_count: 0,
            availability: [[None; usize::BITS as usize]; 2],
        }
    }

    pub(crate) fn set_warm_limit(&mut self, limit: usize) {
        self.warm_limit = limit;
    }

    pub(crate) fn warm_count(&self) -> usize {
        self.warm_count
    }

    pub(crate) fn page_count(&self) -> usize {
        self.pages.len()
    }

    fn head_mut(&mut self, kind: PageKind) -> &mut Option<SlotKey> {
        match kind {
            PageKind::Pinned => &mut self.pinned_head,
            PageKind::Movable => &mut self.movable_head,
            PageKind::Dedicated => &mut self.dedicated_head,
        }
    }

    fn size_class(size: usize) -> usize {
        size.ilog2() as usize
    }

    fn unlink_available(&mut self, slot: SlotKey) {
        let Some(page) = self.pages.get_mut(slot) else {
            return;
        };
        let page = page.get_mut();
        let Some((class, prev, next)) = page.available.take() else {
            return;
        };
        let kind = usize::from(page.kind == PageKind::Movable);
        if let Some(prev) = prev {
            self.pages
                .get_mut(prev)
                .unwrap()
                .get_mut()
                .available
                .as_mut()
                .unwrap()
                .2 = next;
        } else {
            self.availability[kind][class] = next;
        }
        if let Some(next) = next {
            self.pages
                .get_mut(next)
                .unwrap()
                .get_mut()
                .available
                .as_mut()
                .unwrap()
                .1 = prev;
        }
    }

    fn refresh_available(&mut self, slot: SlotKey) {
        let page = self.pages.get(slot).unwrap().get();
        let largest = page.core.largest_free_extent();
        let class = (largest != 0
            && !page.retiring
            && page.quarantined == 0
            && page.kind != PageKind::Dedicated)
            .then(|| Self::size_class(largest));
        if class == page.available.map(|entry| entry.0) {
            return;
        }
        let kind = usize::from(page.kind == PageKind::Movable);
        self.unlink_available(slot);
        if let Some(class) = class {
            let next = self.availability[kind][class].replace(slot);
            if let Some(next) = next {
                self.pages
                    .get_mut(next)
                    .unwrap()
                    .get_mut()
                    .available
                    .as_mut()
                    .unwrap()
                    .1 = Some(slot);
            }
            self.pages.get_mut(slot).unwrap().get_mut().available = Some((class, None, next));
        }
    }

    fn available_page(
        &self,
        kind: PageKind,
        size: usize,
        align: usize,
        exclude: Option<SlotKey>,
    ) -> Option<SlotKey> {
        for &head in
            &self.availability[usize::from(kind == PageKind::Movable)][Self::size_class(size)..]
        {
            let mut cursor = head;
            while let Some(slot) = cursor {
                let page = self.pages.get(slot).unwrap().get();
                if Some(slot) != exclude && page.core.has_fitting_extent(size, align) {
                    return Some(slot);
                }
                cursor = page.available.unwrap().2;
            }
        }
        None
    }

    /// B06: first fitting movable page (in availability order) that a
    /// compaction move from `src_slot` may target under the monotone
    /// objective: a lower page index, or any page when the move
    /// empties the source page.
    fn relocation_page_candidate(
        &self,
        size: usize,
        align: usize,
        src_slot: SlotKey,
        src_empties: bool,
    ) -> Option<SlotKey> {
        for &head in &self.availability[1] // bucket 1 = Movable, as in available_page
                [Self::size_class(size)..]
        {
            let mut cursor = head;
            while let Some(slot) = cursor {
                let page = self.pages.get(slot).unwrap().get();
                if slot != src_slot
                    && (src_empties || slot.index < src_slot.index)
                    && page.core.has_fitting_extent(size, align)
                {
                    return Some(slot);
                }
                cursor = page.available.unwrap().2;
            }
        }
        None
    }

    fn link_page(&mut self, slot: SlotKey, kind: PageKind) {
        let old_head = *self.head_mut(kind);
        if let Some(old) = old_head
            && let Some(old_page) = self.pages.get_mut(old)
        {
            old_page.get_mut().prev = Some(slot);
        }
        if let Some(new_page) = self.pages.get_mut(slot) {
            let p = new_page.get_mut();
            p.prev = None;
            p.next = old_head;
        }
        *self.head_mut(kind) = Some(slot);
    }

    fn unlink_page(&mut self, slot: SlotKey, kind: PageKind) {
        let (prev, next) = match self.pages.get(slot) {
            Some(p) => (p.get().prev, p.get().next),
            None => return,
        };
        if let Some(prev_slot) = prev {
            if let Some(prev_page) = self.pages.get_mut(prev_slot) {
                prev_page.get_mut().next = next;
            }
        } else {
            *self.head_mut(kind) = next;
        }
        if let Some(next_slot) = next
            && let Some(next_page) = self.pages.get_mut(next_slot)
        {
            next_page.get_mut().prev = prev;
        }
        if let Some(page) = self.pages.get_mut(slot) {
            let p = page.get_mut();
            p.prev = None;
            p.next = None;
        }
    }

    /// Allocates an extent for a non-zero-sized object (`size > 0`).
    /// Prepares all page/extent/directory metadata before publishing; any
    /// failure rolls back newly acquired capacity completely.
    pub(crate) fn allocate(
        &mut self,
        root: &PageRoot,
        size: usize,
        align: usize,
        movable: bool,
    ) -> Result<ExtentLocation, Error> {
        if size == 0 || !align.is_power_of_two() {
            return Err(Error::LayoutInvalid {
                detail: "non-zero object layout required",
            });
        }

        let dedicated = size > self.page_size || align > self.max_alignment;
        let kind = if dedicated {
            PageKind::Dedicated
        } else if movable {
            PageKind::Movable
        } else {
            PageKind::Pinned
        };

        if !dedicated && let Some(page_slot) = self.available_page(kind, size, align, None) {
            match self.allocate_on_page(root, page_slot, size, align) {
                Err(Error::LimitExceeded { .. }) if self.warm_count > 0 => {
                    self.reclaim_empty(root);
                    return self.allocate(root, size, align, movable);
                }
                result => return result,
            }
        }

        // Need a new page. If budget fails, trim warm empty pages and retry once.
        let (page_size, page_align) = if dedicated {
            (size, align)
        } else {
            (self.page_size, self.max_alignment)
        };

        match self.allocate_in_new_page(root, page_size, page_align, kind, size, align) {
            Err(Error::LimitExceeded { .. }) if self.warm_count > 0 => {
                self.reclaim_empty(root);
                self.allocate_in_new_page(root, page_size, page_align, kind, size, align)
            }
            other => other,
        }
    }

    fn allocate_on_page(
        &mut self,
        root: &PageRoot,
        page_slot: SlotKey,
        size: usize,
        align: usize,
    ) -> Result<ExtentLocation, Error> {
        let page = self.pages.get_mut(page_slot).unwrap().get_mut();
        let was_empty = page.core.occupied_count() == 0;
        let ext = page.core.allocate(root, size, align)?;
        let ptr = page.core.slot_ptr(ext.offset, size, align);
        if was_empty {
            self.warm_count = self.warm_count.saturating_sub(1);
        }
        self.refresh_available(page_slot);
        Ok(ExtentLocation {
            page_slot,
            key: ext.key,
            offset: ext.offset,
            len: ext.len,
            ptr,
        })
    }

    fn allocate_on_page_at(
        &mut self,
        root: &PageRoot,
        page_slot: SlotKey,
        aligned_start: usize,
        size: usize,
        align: usize,
    ) -> Result<ExtentLocation, Error> {
        let page = self.pages.get_mut(page_slot).unwrap().get_mut();
        let was_empty = page.core.occupied_count() == 0;
        let ext = page
            .core
            .allocate_at_offset(root, aligned_start, size, align)?;
        let ptr = page.core.slot_ptr(ext.offset, size, align);
        if was_empty {
            self.warm_count = self.warm_count.saturating_sub(1);
        }
        self.refresh_available(page_slot);
        Ok(ExtentLocation {
            page_slot,
            key: ext.key,
            offset: ext.offset,
            len: ext.len,
            ptr,
        })
    }

    fn allocate_in_new_page(
        &mut self,
        root: &PageRoot,
        page_size: usize,
        page_align: usize,
        kind: PageKind,
        obj_size: usize,
        obj_align: usize,
    ) -> Result<ExtentLocation, Error> {
        // Stage page directory growth + ManagedPage + RawPage before publishing.
        let mut staged_pages = self.pages.prepare(root, 1)?;
        let raw_page = RawPage::new(root, page_size, page_align)?;
        struct PageGuard<'r> {
            root: &'r PageRoot,
            page: Option<RawPage>,
        }
        impl Drop for PageGuard<'_> {
            fn drop(&mut self) {
                if let Some(mut page) = self.page.take() {
                    page.teardown(self.root);
                }
            }
        }
        let mut guard = PageGuard {
            root,
            page: Some(raw_page),
        };
        let ext = guard
            .page
            .as_mut()
            .expect("staged page present")
            .allocate(root, obj_size, obj_align)?;
        let ptr = guard
            .page
            .as_ref()
            .expect("staged page present")
            .slot_ptr(ext.offset, obj_size, obj_align);

        let managed = ManagedPage {
            core: guard.page.take().expect("staged page present"),
            kind,
            active_leases: AtomicUsize::new(0),
            quarantined: 0,
            retiring: false,
            prev: None,
            next: None,
            available: None,
        };
        let staged_managed = match StagedRawOwned::allocate(root, managed) {
            Ok(s) => s,
            Err((err, mut m)) => {
                m.core.teardown(root);
                return Err(err);
            }
        };

        // Infallible commit.
        let page_slot = self
            .pages
            .commit_one(&mut staged_pages, staged_managed.commit());
        self.link_page(page_slot, kind);
        self.refresh_available(page_slot);
        Ok(ExtentLocation {
            page_slot,
            key: ext.key,
            offset: ext.offset,
            len: ext.len,
            ptr,
        })
    }

    /// Releases an extent without allocating. Reclaims empty pages immediately
    /// unless retained as warm capacity (`warm_limit`).
    pub(crate) fn release(&mut self, root: &PageRoot, loc: ExtentLocation) -> Result<(), Error> {
        let (kind, should_reclaim) = {
            let page = self
                .pages
                .get_mut(loc.page_slot)
                .ok_or(Error::StaleGeneration)?
                .get_mut();
            page.core.release_key(root, loc.key)?;
            let empty_and_safe = page.can_reclaim();
            let reclaim = empty_and_safe
                && (page.kind == PageKind::Dedicated
                    || page.retiring
                    || self.warm_count >= self.warm_limit);
            if empty_and_safe && !reclaim {
                self.warm_count += 1;
            }
            (page.kind, reclaim)
        };
        if should_reclaim {
            self.reclaim_page(root, loc.page_slot, kind);
        } else {
            self.refresh_available(loc.page_slot);
        }
        Ok(())
    }

    /// Page-local metadata combining: releases a batch of extents
    /// and reclaims emptied pages once after combining coalesces.
    pub(crate) fn release_batch(
        &mut self,
        root: &PageRoot,
        locs: impl IntoIterator<Item = ExtentLocation>,
    ) -> Result<usize, Error> {
        let mut first_error = None;
        for loc in locs {
            let result = self
                .pages
                .get_mut(loc.page_slot)
                .ok_or(Error::StaleGeneration)
                .and_then(|page| page.get_mut().core.release_key(root, loc.key));
            if let Err(error) = result {
                first_error.get_or_insert(error);
                self.mark_quarantined(loc.page_slot);
            } else {
                self.refresh_available(loc.page_slot);
            }
        }
        let reclaimed = self.reclaim_empty(root);
        first_error.map_or(Ok(reclaimed), Err)
    }

    fn reclaim_page(&mut self, root: &PageRoot, page_slot: SlotKey, kind: PageKind) {
        self.unlink_available(page_slot);
        self.unlink_page(page_slot, kind);
        if let Some(mut managed) = self.pages.remove(page_slot) {
            managed.get_mut().core.teardown(root);
            managed.drop_and_free(root.backend(), root.ledger());
        }
        if self.pages.len() == 0 {
            self.pages.teardown(root);
        } else {
            self.pages.reclaim_empty_tail(root);
        }
    }

    pub(crate) fn increment_lease(&self, page_slot: SlotKey) -> bool {
        if let Some(page) = self.pages.get(page_slot) {
            let p = page.get();
            return p
                .active_leases
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_add(1))
                .is_ok();
        }
        false
    }

    /// Decrements a page lease via `&self` (e.g. under `RwLock::read`) and
    /// returns `true` if the page now has zero active leases and zero occupied extents.
    pub(crate) fn decrement_lease_shared(&self, page_slot: SlotKey) -> bool {
        if let Some(page) = self.pages.get(page_slot) {
            let p = page.get();
            let prev = p.active_leases.fetch_sub(1, Ordering::SeqCst);
            debug_assert!(prev > 0);
            return prev == 1 && p.core.occupied_count() == 0 && p.quarantined == 0;
        }
        false
    }

    pub(crate) fn decrement_lease(&mut self, root: &PageRoot, page_slot: SlotKey) {
        let reclaim_info = if let Some(page) = self.pages.get_mut(page_slot) {
            let p = page.get_mut();
            let prev = p.active_leases.fetch_sub(1, Ordering::SeqCst);
            debug_assert!(prev > 0);
            if p.can_reclaim()
                && (p.kind == PageKind::Dedicated
                    || p.retiring
                    || self.warm_count >= self.warm_limit)
            {
                Some(p.kind)
            } else {
                None
            }
        } else {
            None
        };
        if let Some(kind) = reclaim_info {
            self.reclaim_page(root, page_slot, kind);
        }
    }

    /// Checks that moving `src` to `dst` is strictly disjoint (non-overlapping
    /// if on the same page).
    pub(crate) fn validate_disjoint_move(
        src: ExtentLocation,
        dst: ExtentLocation,
    ) -> Result<(), Error> {
        if src.page_slot == dst.page_slot
            && crate::CheckedLayout::extents_overlap((src.offset, src.len), (dst.offset, dst.len))
        {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    /// Allocates a destination extent for relocating an existing movable object,
    /// preferring another existing movable page (to allow evacuating sparse
    /// pages) or a lower offset on the same page, falling back to a new page
    /// only if `allow_new_page` is true.
    pub(crate) fn allocate_relocation_target(
        &mut self,
        root: &PageRoot,
        src: ExtentLocation,
        size: usize,
        align: usize,
        allow_new_page: bool,
    ) -> Result<ExtentLocation, Error> {
        if size == 0 || !align.is_power_of_two() {
            return Err(Error::LayoutInvalid {
                detail: "non-zero object layout required",
            });
        }
        if size > self.page_size || align > self.max_alignment {
            if !allow_new_page {
                return Err(Error::NoContiguousExtent);
            }
            let dst =
                self.allocate_in_new_page(root, size, align, PageKind::Dedicated, size, align)?;
            if let Err(error) = Self::validate_disjoint_move(src, dst) {
                self.release(root, dst)?;
                return Err(error);
            }
            return Ok(dst);
        }

        // First try other existing movable pages (excluding `src.page_slot`).
        // B06 monotone objective for compaction (`!allow_new_page`): a
        // cross-page move must strictly decrease the lexicographic
        // measure (non-empty movable pages, sum of size*page-index,
        // sum of size*offset). It therefore goes only to a lower-index
        // page, or anywhere when it empties the source page. Without
        // this, a shuttle fitting in both pages' remainders ping-pongs
        // forever. Explicit relocation (`allow_new_page`) is exempt:
        // the caller asked for that move.
        let cross_page = if allow_new_page {
            self.available_page(PageKind::Movable, size, align, Some(src.page_slot))
        } else {
            let src_empties = self
                .pages
                .get(src.page_slot)
                .is_some_and(|pg| pg.get().core.occupied_count() <= 1);
            self.relocation_page_candidate(size, align, src.page_slot, src_empties)
        };
        if let Some(page_slot) = cross_page {
            let dst = self.allocate_on_page(root, page_slot, size, align)?;
            if let Err(error) = Self::validate_disjoint_move(src, dst) {
                self.release(root, dst)?;
                return Err(error);
            }
            return Ok(dst);
        }

        // Next check if the source page itself has a strictly lower-offset fit
        // (for `compact`), or any free fit on the source page (for explicit `relocate`).
        let same_page_fit = self
            .pages
            .get(src.page_slot)
            .filter(|p| !p.get().retiring && p.get().quarantined == 0)
            .and_then(|p| p.get().core.lowest_fit_offset(size, align));
        let should_try_same_page = match same_page_fit {
            Some(off) if !allow_new_page => off < src.offset,
            Some(_) => true,
            None => false,
        };
        if should_try_same_page {
            // B05: for compaction (`!allow_new_page`), allocate exactly in
            // the probed lowest-offset extent instead of an unconstrained
            // best-fit pick that could land at or above `src.offset`.
            let allocated = if allow_new_page {
                self.allocate_on_page(root, src.page_slot, size, align)
            } else {
                let off = same_page_fit.expect("probed fit above");
                self.allocate_on_page_at(root, src.page_slot, off, size, align)
            };
            match allocated {
                Ok(dst) => {
                    if let Err(error) = Self::validate_disjoint_move(src, dst) {
                        self.release(root, dst)?;
                        return Err(error);
                    }
                    return Ok(dst);
                }
                Err(Error::NoContiguousExtent) => {}
                Err(err) => return Err(err),
            }
        }

        if !allow_new_page {
            return Err(Error::NoContiguousExtent);
        }

        let dst = self.allocate_in_new_page(
            root,
            self.page_size,
            self.max_alignment,
            PageKind::Movable,
            size,
            align,
        )?;
        if let Err(error) = Self::validate_disjoint_move(src, dst) {
            self.release(root, dst)?;
            return Err(error);
        }
        Ok(dst)
    }

    pub(crate) fn mark_quarantined(&mut self, page_slot: SlotKey) {
        if let Some(page) = self.pages.get_mut(page_slot) {
            page.get_mut().quarantined += 1;
            self.unlink_available(page_slot);
        }
    }

    pub(crate) fn reclaim_empty(&mut self, root: &PageRoot) -> usize {
        let mut reclaimed = 0;
        for kind in [PageKind::Pinned, PageKind::Movable, PageKind::Dedicated] {
            let mut cursor = *self.head_mut(kind);
            while let Some(slot) = cursor {
                let (next, can_reclaim) = match self.pages.get(slot) {
                    Some(page) => {
                        let p = page.get();
                        (p.next, p.can_reclaim())
                    }
                    None => break,
                };
                if can_reclaim {
                    self.reclaim_page(root, slot, kind);
                    reclaimed += 1;
                }
                cursor = next;
            }
        }
        self.warm_count = 0;
        reclaimed
    }

    pub(crate) fn active_lease_count(&self) -> usize {
        let mut count = 0usize;
        self.pages.for_each(&mut |_slot, page| {
            count += page.get().active_leases.load(Ordering::SeqCst);
        });
        count
    }

    pub(crate) fn quarantined_page_count(&self) -> usize {
        let mut count = 0usize;
        self.pages.for_each(&mut |_slot, page| {
            if page.get().quarantined > 0 {
                count += 1;
            }
        });
        count
    }

    pub(crate) fn has_active_leases_or_quarantine(&self) -> bool {
        let mut busy = false;
        self.pages.for_each(&mut |_slot, page| {
            let p = page.get();
            if p.active_leases.load(Ordering::SeqCst) > 0 || p.quarantined > 0 {
                busy = true;
            }
        });
        busy
    }

    pub(crate) fn has_retained_obligations(&self) -> bool {
        let mut retained = false;
        self.pages.for_each(&mut |_slot, page| {
            let p = page.get();
            if p.active_leases.load(Ordering::SeqCst) > 0
                || p.quarantined > 0
                || p.core.occupied_count() > 0
            {
                retained = true;
            }
        });
        retained
    }

    /// Best-effort teardown on root drop: frees only pages with no
    /// active/forgotten leases, no quarantined objects, and no remaining
    /// occupied extents. If any page must be retained, the page directory
    /// metadata is also safely retained fail-closed rather than freed.
    pub(crate) fn teardown(&mut self, root: &PageRoot) {
        self.reclaim_empty(root);
        if !self.has_retained_obligations() {
            self.pages.teardown(root);
            self.pinned_head = None;
            self.movable_head = None;
            self.dedicated_head = None;
        }
    }
}
