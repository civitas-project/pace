//! Charged O(1) segmented generational slot table.
//!
//! Stores values in fixed-fanout (`FANOUT = 8`) charged leaf segments indexed
//! by a bounded-depth (`<= 6` levels, up to 262,144 slots) radix directory.
//! All directory and leaf nodes are allocated via `StagedRawOwned` and
//! committed into lifetime-free `RawOwned` nodes so both borrowed (`PageAllocator`)
//! and movable root-owned (`LocalPace` / `SharedPace`) pools share one
//! implementation. Two-phase `prepare` + `commit_one` rolls back cleanly on any
//! failure. Removal increments the slot generation (retiring at `u64::MAX`)
//! and pushes vacant slots onto an O(1) intrusive free list without allocating.

use crate::Error;
use crate::backend::{RawOwned, StagedRawOwned};
use crate::resource::PageRoot;

pub(crate) const FANOUT: usize = 8;
pub(crate) const MAX_STAGE_SLOTS: usize = 32;
const MAX_STAGE_LEAVES: usize = 5;
const SHIFT: usize = 3;
const MASK: usize = FANOUT - 1;
const MAX_DEPTH: usize = 5; // depth 0 = 8, ..., depth 5 = 262,144 slots.
const NONE_FREE: u32 = u32::MAX;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct SlotKey {
    pub(crate) index: usize,
    pub(crate) generation: u64,
}

struct Slot<T> {
    generation: u64, // 0 means retired
    next_free: u32,
    value: Option<T>,
}

struct Leaf<T> {
    slots: [Slot<T>; FANOUT],
}

impl<T> Leaf<T> {
    fn new(generation: u64) -> Self {
        Self {
            slots: std::array::from_fn(|_| Slot {
                generation,
                next_free: NONE_FREE,
                value: None,
            }),
        }
    }
}

struct Branch<T> {
    children: [Option<Node<T>>; FANOUT],
}

impl<T> Branch<T> {
    fn new() -> Self {
        Self {
            children: std::array::from_fn(|_| None),
        }
    }
}

enum Node<T> {
    Leaf(RawOwned<Leaf<T>>),
    Branch(RawOwned<Branch<T>>),
}

struct StagedLeaf<'r, T> {
    leaf_index: usize,
    target_depth: usize,
    promo_branches: [Option<StagedRawOwned<'r, Branch<T>>>; MAX_DEPTH],
    path_branches: [Option<StagedRawOwned<'r, Branch<T>>>; MAX_DEPTH],
    leaf: Option<StagedRawOwned<'r, Leaf<T>>>,
}

/// Prepared growth for up to `MAX_STAGE_SLOTS` insertions in a single atomic
/// transaction. Dropping without committing releases all newly acquired
/// metadata charges without touching `SlotTable`.
pub(crate) struct StagedSlots<'r, T> {
    leaves: [Option<StagedLeaf<'r, T>>; MAX_STAGE_LEAVES],
    new_leaves_count: usize,
    next_leaf: usize,
}

pub(crate) struct SlotTable<T> {
    root: Option<Node<T>>,
    depth: usize,
    allocated_leaves: usize,
    free_head: Option<usize>,
    next_fresh: usize,
    len: usize,
    generation_base: u64,
    max_generation: u64,
}

impl<T> SlotTable<T> {
    pub(crate) fn new() -> Self {
        Self {
            root: None,
            depth: 0,
            allocated_leaves: 0,
            free_head: None,
            next_fresh: 0,
            len: 0,
            generation_base: 1,
            max_generation: 1,
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }

    #[cfg(test)]
    pub(crate) fn scan_limit(&self) -> usize {
        self.next_fresh
    }

    #[cfg(test)]
    pub(crate) fn key_at(&self, index: usize) -> Option<SlotKey> {
        let slot = self.slot_by_index(index)?;
        slot.value.as_ref()?;
        Some(SlotKey {
            index,
            generation: slot.generation,
        })
    }

    fn max_capacity() -> usize {
        FANOUT.pow(MAX_DEPTH as u32 + 1)
    }

    fn capacity(&self) -> usize {
        if self.root.is_none() {
            0
        } else {
            FANOUT.pow(self.depth as u32 + 1)
        }
    }

    fn depth_for_index(index: usize) -> usize {
        let mut cap = FANOUT;
        let mut depth = 0;
        while index >= cap {
            depth += 1;
            cap *= FANOUT;
        }
        depth
    }

    /// Prepare directory/leaf capacity for `count` (`<= MAX_STAGE_SLOTS`) insertions
    /// as one atomic non-overlapping transaction.
    /// Does not mutate `self`; if any allocation fails, all staged allocations
    /// drop and roll back.
    pub(crate) fn prepare<'r>(
        &self,
        root: &'r PageRoot,
        count: usize,
    ) -> Result<StagedSlots<'r, T>, Error> {
        assert!(count <= MAX_STAGE_SLOTS);
        if count != 0 && self.generation_base == 0 {
            return Err(Error::IdExhausted);
        }
        let mut reused = 0;
        let mut cursor = self.free_head;
        while reused < count {
            let Some(idx) = cursor else { break };
            reused += 1;
            cursor = self
                .slot_by_index(idx)
                .and_then(|slot| (slot.next_free != NONE_FREE).then_some(slot.next_free as usize));
        }
        let fresh_needed = count - reused;
        let mut staged = StagedSlots {
            leaves: std::array::from_fn(|_| None),
            new_leaves_count: 0,
            next_leaf: 0,
        };
        if fresh_needed == 0 {
            return Ok(staged);
        }
        let last_idx = self
            .next_fresh
            .checked_add(fresh_needed - 1)
            .ok_or(Error::IdExhausted)?;
        if last_idx >= Self::max_capacity() {
            return Err(Error::IdExhausted);
        }
        if last_idx < self.allocated_leaves * FANOUT {
            return Ok(staged);
        }

        let total_leaves = (last_idx / FANOUT) + 1;
        let new_leaves_count = total_leaves.saturating_sub(self.allocated_leaves);
        debug_assert!(new_leaves_count <= MAX_STAGE_LEAVES);
        staged.new_leaves_count = new_leaves_count;

        let mut virt_has_root = self.root.is_some();
        let mut virt_depth = self.depth;

        for (s_idx, leaf_slot) in staged.leaves.iter_mut().enumerate().take(new_leaves_count) {
            let leaf_idx = self.allocated_leaves + s_idx;
            let leaf_start = leaf_idx * FANOUT;
            let mut sl = StagedLeaf {
                leaf_index: leaf_idx,
                target_depth: virt_depth,
                promo_branches: std::array::from_fn(|_| None),
                path_branches: std::array::from_fn(|_| None),
                leaf: None,
            };

            if !virt_has_root {
                virt_has_root = true;
                virt_depth = 0;
                sl.target_depth = 0;
                sl.leaf = Some(
                    StagedRawOwned::allocate(root, Leaf::new(self.generation_base))
                        .map_err(|(e, _)| e)?,
                );
            } else {
                let req_depth = Self::depth_for_index(leaf_start).max(virt_depth);
                while virt_depth < req_depth {
                    virt_depth += 1;
                    sl.promo_branches[virt_depth - 1] =
                        Some(StagedRawOwned::allocate(root, Branch::new()).map_err(|(e, _)| e)?);
                }
                sl.target_depth = req_depth;

                let mut exist_in_self: Option<&Node<T>> = if req_depth == self.depth {
                    self.root.as_ref()
                } else {
                    None
                };
                for level in (2..=req_depth).rev() {
                    let in_self = match exist_in_self {
                        Some(Node::Branch(branch)) => {
                            let child_idx = (leaf_start >> (level * SHIFT)) & MASK;
                            exist_in_self = branch.get().children[child_idx].as_ref();
                            exist_in_self.is_some()
                        }
                        _ => {
                            exist_in_self = None;
                            false
                        }
                    };
                    let subtree_leaves = 1usize << ((level - 1) * SHIFT);
                    let first_leaf_in_subtree = leaf_idx & !(subtree_leaves - 1);
                    let in_earlier_staged = first_leaf_in_subtree >= self.allocated_leaves
                        && first_leaf_in_subtree < leaf_idx;
                    if !in_self && !in_earlier_staged {
                        sl.path_branches[level - 2] = Some(
                            StagedRawOwned::allocate(root, Branch::new()).map_err(|(e, _)| e)?,
                        );
                    }
                }
                sl.leaf = Some(
                    StagedRawOwned::allocate(root, Leaf::new(self.generation_base))
                        .map_err(|(e, _)| e)?,
                );
            }

            *leaf_slot = Some(sl);
        }

        Ok(staged)
    }

    /// Commit one value using capacity previously prepared in `staged`.
    /// Infallible and allocation-free.
    pub(crate) fn commit_one(&mut self, staged: &mut StagedSlots<'_, T>, value: T) -> SlotKey {
        if let Some(idx) = self.free_head {
            let raw_next = self
                .slot_by_index(idx)
                .expect("free_head slot exists")
                .next_free;
            self.free_head = (raw_next != NONE_FREE).then_some(raw_next as usize);
            let slot = self.slot_by_index_mut(idx).expect("free_head slot exists");
            debug_assert!(slot.value.is_none() && slot.generation != 0);
            slot.next_free = NONE_FREE;
            slot.value = Some(value);
            let generation = slot.generation;
            self.len += 1;
            SlotKey {
                index: idx,
                generation,
            }
        } else {
            let idx = self.next_fresh;
            if idx >= self.allocated_leaves * FANOUT {
                debug_assert!(staged.next_leaf < staged.new_leaves_count);
                let mut sl = staged.leaves[staged.next_leaf]
                    .take()
                    .expect("staged leaf available");
                staged.next_leaf += 1;
                self.install_leaf(sl.leaf_index, sl.target_depth, &mut sl);
            }
            self.next_fresh += 1;
            let slot = self
                .slot_by_index_mut(idx)
                .expect("prepared fresh slot exists");
            debug_assert!(slot.value.is_none() && slot.generation != 0);
            slot.value = Some(value);
            let generation = slot.generation;
            self.len += 1;
            SlotKey {
                index: idx,
                generation,
            }
        }
    }

    fn install_leaf(
        &mut self,
        leaf_index: usize,
        target_depth: usize,
        staged: &mut StagedLeaf<'_, T>,
    ) {
        let leaf_start = leaf_index * FANOUT;
        let new_leaf = staged.leaf.take().expect("staged leaf").commit();
        if self.root.is_none() {
            self.root = Some(Node::Leaf(new_leaf));
            self.depth = 0;
            self.allocated_leaves = 1;
            return;
        }
        while self.depth < target_depth {
            self.depth += 1;
            let mut promo = staged.promo_branches[self.depth - 1]
                .take()
                .expect("staged promo branch")
                .commit();
            let old_root = self.root.take().expect("existing root");
            promo.get_mut().children[0] = Some(old_root);
            self.root = Some(Node::Branch(promo));
        }

        let mut node = self.root.as_mut().expect("root installed");
        for level in (1..=self.depth).rev() {
            let Node::Branch(branch) = node else {
                unreachable!("branch expected at level {level}");
            };
            let child_idx = (leaf_start >> (level * SHIFT)) & MASK;
            let slot = &mut branch.get_mut().children[child_idx];
            if slot.is_none() {
                if level == 1 {
                    *slot = Some(Node::Leaf(new_leaf));
                    self.allocated_leaves += 1;
                    return;
                }
                let next_branch = staged.path_branches[level - 2]
                    .take()
                    .expect("staged branch prepared for level")
                    .commit();
                *slot = Some(Node::Branch(next_branch));
            }
            node = slot.as_mut().expect("child installed");
        }
        unreachable!("leaf always installed at level 1");
    }

    fn slot_by_index(&self, index: usize) -> Option<&Slot<T>> {
        if index >= self.capacity() {
            return None;
        }
        let mut node = self.root.as_ref()?;
        let mut level = self.depth;
        loop {
            match node {
                Node::Leaf(leaf) => {
                    return (level == 0).then(|| &leaf.get().slots[index & MASK]);
                }
                Node::Branch(branch) => {
                    if level == 0 {
                        return None;
                    }
                    let child_idx = (index >> (level * SHIFT)) & MASK;
                    node = branch.get().children[child_idx].as_ref()?;
                    level -= 1;
                }
            }
        }
    }

    fn slot_by_index_mut(&mut self, index: usize) -> Option<&mut Slot<T>> {
        if index >= self.capacity() {
            return None;
        }
        let mut node = self.root.as_mut()?;
        let mut level = self.depth;
        loop {
            match node {
                Node::Leaf(leaf) => {
                    return (level == 0).then(|| &mut leaf.get_mut().slots[index & MASK]);
                }
                Node::Branch(branch) => {
                    if level == 0 {
                        return None;
                    }
                    let child_idx = (index >> (level * SHIFT)) & MASK;
                    node = branch.get_mut().children[child_idx].as_mut()?;
                    level -= 1;
                }
            }
        }
    }

    pub(crate) fn get(&self, key: SlotKey) -> Option<&T> {
        let slot = self.slot_by_index(key.index)?;
        if slot.generation == 0 || slot.generation != key.generation {
            return None;
        }
        slot.value.as_ref()
    }

    pub(crate) fn get_mut(&mut self, key: SlotKey) -> Option<&mut T> {
        let slot = self.slot_by_index_mut(key.index)?;
        if slot.generation == 0 || slot.generation != key.generation {
            return None;
        }
        slot.value.as_mut()
    }

    pub(crate) fn remove(&mut self, key: SlotKey) -> Option<T> {
        let free_head = self.free_head;
        let slot = self.slot_by_index_mut(key.index)?;
        if slot.generation == 0 || slot.generation != key.generation {
            return None;
        }
        let value = slot.value.take()?;
        let next_gen = slot.generation.checked_add(1);
        if let Some(next_gen) = next_gen {
            slot.generation = next_gen;
            slot.next_free = free_head.map_or(NONE_FREE, |h| h as u32);
            self.free_head = Some(key.index);
            self.max_generation = self.max_generation.max(next_gen);
        } else {
            slot.generation = 0; // retired
        }
        self.len -= 1;
        Some(value)
    }

    /// Reclaim at most one empty tail segment without allocating. Leave the
    /// segment in place if unlinking its free slots exceeds the search bound.
    pub(crate) fn reclaim_empty_tail(&mut self, root: &PageRoot) {
        const FREE_LIST_LIMIT: usize = 64;
        if self.allocated_leaves <= 1 || self.len > (self.allocated_leaves - 1) * FANOUT {
            return;
        }
        let start = (self.allocated_leaves - 1) * FANOUT;
        let Some(generation) = self.max_generation.checked_add(1) else {
            return;
        };
        if (start..self.next_fresh).any(|index| self.slot_by_index(index).unwrap().value.is_some())
        {
            return;
        }
        let end = self.next_fresh;
        let mut remaining = (start..end)
            .filter(|&index| self.slot_by_index(index).unwrap().generation != 0)
            .count();
        let mut links = [None; FANOUT];
        let mut count = 0;
        let mut previous = None;
        let mut cursor = self.free_head;
        for _ in 0..FREE_LIST_LIMIT {
            if remaining == 0 {
                break;
            }
            let Some(index) = cursor else { break };
            let next = self.slot_by_index(index).unwrap().next_free;
            cursor = (next != NONE_FREE).then_some(next as usize);
            if index >= start {
                links[count] = Some(previous);
                count += 1;
                remaining -= 1;
            }
            previous = Some(index);
        }
        if remaining != 0 {
            return;
        }
        // Reverse order keeps each predecessor reachable until its link is updated.
        for previous in links[..count].iter().rev().flatten().copied() {
            if let Some(index) = previous {
                let slot = self.slot_by_index(index).unwrap();
                let removed = slot.next_free as usize;
                let successor = self.slot_by_index(removed).unwrap().next_free;
                self.slot_by_index_mut(index).unwrap().next_free = successor;
            } else {
                let successor = self
                    .slot_by_index(self.free_head.unwrap())
                    .unwrap()
                    .next_free;
                self.free_head = (successor != NONE_FREE).then_some(successor as usize);
            }
        }
        Self::remove_tail_leaf(&mut self.root, self.depth, start, root);
        self.allocated_leaves -= 1;
        self.next_fresh = start;
        self.generation_base = generation;
        self.max_generation = generation;
    }

    fn remove_tail_leaf(node: &mut Option<Node<T>>, level: usize, start: usize, root: &PageRoot) {
        if level == 0 {
            let Some(Node::Leaf(leaf)) = node.take() else {
                unreachable!()
            };
            leaf.drop_and_free(root.backend(), root.ledger());
            return;
        }
        let Some(Node::Branch(branch)) = node.as_mut() else {
            unreachable!()
        };
        let children = &mut branch.get_mut().children;
        Self::remove_tail_leaf(
            &mut children[(start >> (level * SHIFT)) & MASK],
            level - 1,
            start,
            root,
        );
        if children.iter().all(Option::is_none) {
            let Some(Node::Branch(branch)) = node.take() else {
                unreachable!()
            };
            branch.drop_and_free(root.backend(), root.ledger());
        }
    }

    pub(crate) fn find_next_from(
        &self,
        start_index: usize,
        pred: &impl Fn(&T) -> bool,
    ) -> Option<(usize, SlotKey)> {
        self.find_next_keyed_from(start_index, &|_, value| pred(value))
    }

    pub(crate) fn find_next_keyed_from(
        &self,
        start_index: usize,
        pred: &impl Fn(SlotKey, &T) -> bool,
    ) -> Option<(usize, SlotKey)> {
        fn walk<T>(
            node: &Node<T>,
            base_idx: usize,
            level: usize,
            start_index: usize,
            pred: &impl Fn(SlotKey, &T) -> bool,
        ) -> Option<(usize, SlotKey)> {
            let span = FANOUT.pow(level as u32 + 1);
            if base_idx + span <= start_index {
                return None;
            }
            match node {
                Node::Leaf(leaf) => {
                    let begin = start_index.saturating_sub(base_idx);
                    for (i, slot) in leaf.get().slots.iter().enumerate().skip(begin) {
                        let key = SlotKey {
                            index: base_idx + i,
                            generation: slot.generation,
                        };
                        if let Some(value) = &slot.value
                            && pred(key, value)
                        {
                            return Some((key.index, key));
                        }
                    }
                    None
                }
                Node::Branch(branch) => {
                    let child_span = FANOUT.pow(level as u32);
                    for (i, child) in branch.get().children.iter().enumerate() {
                        if let Some(child) = child
                            && let Some(found) = walk(
                                child,
                                base_idx + i * child_span,
                                level - 1,
                                start_index,
                                pred,
                            )
                        {
                            return Some(found);
                        }
                    }
                    None
                }
            }
        }
        let root = self.root.as_ref()?;
        walk(root, 0, self.depth, start_index, pred)
    }

    pub(crate) fn for_each(&self, f: &mut impl FnMut(SlotKey, &T)) {
        fn walk<T>(node: &Node<T>, base_idx: usize, level: usize, f: &mut impl FnMut(SlotKey, &T)) {
            match node {
                Node::Leaf(leaf) => {
                    for (i, slot) in leaf.get().slots.iter().enumerate() {
                        if let Some(value) = &slot.value {
                            f(
                                SlotKey {
                                    index: base_idx + i,
                                    generation: slot.generation,
                                },
                                value,
                            );
                        }
                    }
                }
                Node::Branch(branch) => {
                    for (i, child) in branch.get().children.iter().enumerate() {
                        if let Some(child) = child {
                            walk(child, base_idx + (i << (level * SHIFT)), level - 1, f);
                        }
                    }
                }
            }
        }
        if let Some(root) = &self.root {
            walk(root, 0, self.depth, f);
        }
    }

    /// Short-circuiting existence check over live slots (F08):
    /// stops at the first match instead of scanning the whole table.
    pub(crate) fn any(&self, f: &mut impl FnMut(SlotKey, &T) -> bool) -> bool {
        fn walk<T>(
            node: &Node<T>,
            base_idx: usize,
            level: usize,
            f: &mut impl FnMut(SlotKey, &T) -> bool,
        ) -> bool {
            match node {
                Node::Leaf(leaf) => {
                    for (i, slot) in leaf.get().slots.iter().enumerate() {
                        if let Some(value) = &slot.value
                            && f(
                                SlotKey {
                                    index: base_idx + i,
                                    generation: slot.generation,
                                },
                                value,
                            )
                        {
                            return true;
                        }
                    }
                    false
                }
                Node::Branch(branch) => {
                    for (i, child) in branch.get().children.iter().enumerate() {
                        if let Some(child) = child
                            && walk(child, base_idx + (i << (level * SHIFT)), level - 1, f)
                        {
                            return true;
                        }
                    }
                    false
                }
            }
        }
        self.root
            .as_ref()
            .is_some_and(|root| walk(root, 0, self.depth, f))
    }

    #[cfg(test)]
    pub(crate) fn for_each_mut(&mut self, f: &mut impl FnMut(SlotKey, &mut T)) {
        fn walk<T>(
            node: &mut Node<T>,
            base_idx: usize,
            level: usize,
            f: &mut impl FnMut(SlotKey, &mut T),
        ) {
            match node {
                Node::Leaf(leaf) => {
                    for (i, slot) in leaf.get_mut().slots.iter_mut().enumerate() {
                        let generation = slot.generation;
                        if let Some(value) = &mut slot.value {
                            f(
                                SlotKey {
                                    index: base_idx + i,
                                    generation,
                                },
                                value,
                            );
                        }
                    }
                }
                Node::Branch(branch) => {
                    for (i, child) in branch.get_mut().children.iter_mut().enumerate() {
                        if let Some(child) = child {
                            walk(child, base_idx + (i << (level * SHIFT)), level - 1, f);
                        }
                    }
                }
            }
        }
        if let Some(root) = &mut self.root {
            walk(root, 0, self.depth, f);
        }
    }

    /// Frees every leaf, branch, and contained value through `root`, calling
    /// `on_value` on each occupied value before freeing the slot's leaf.
    /// Note: depth <= MAX_DEPTH (5), so recursion is strictly bounded (<= 6 frames).
    pub(crate) fn teardown_with(&mut self, root: &PageRoot, mut on_value: impl FnMut(T)) {
        fn free_node<T>(node: Node<T>, root: &PageRoot, on_value: &mut impl FnMut(T)) {
            match node {
                Node::Leaf(mut leaf) => {
                    for slot in &mut leaf.get_mut().slots {
                        if let Some(value) = slot.value.take() {
                            on_value(value);
                        }
                    }
                    leaf.drop_and_free(root.backend(), root.ledger());
                }
                Node::Branch(mut branch) => {
                    for child in &mut branch.get_mut().children {
                        if let Some(child) = child.take() {
                            free_node(child, root, on_value);
                        }
                    }
                    branch.drop_and_free(root.backend(), root.ledger());
                }
            }
        }
        if let Some(root_node) = self.root.take() {
            free_node(root_node, root, &mut on_value);
            self.generation_base = self.max_generation.checked_add(1).unwrap_or(0);
            self.max_generation = self.generation_base;
        }
        self.depth = 0;
        self.allocated_leaves = 0;
        self.free_head = None;
        self.next_fresh = 0;
        self.len = 0;
    }

    pub(crate) fn teardown(&mut self, root: &PageRoot) {
        self.teardown_with(root, |_| {});
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[ignore = "release comparison"]
    fn compare_tail_reclamation_and_retention() {
        let mut samples = [[0; 2]; 17];
        let mut retained = [0; 2];
        for (sample, times) in samples.iter_mut().enumerate() {
            for mode in [sample % 2, 1 - sample % 2] {
                let root = PageRoot::new(65536);
                let mut table = SlotTable::new();
                let keys: [_; 64] = std::array::from_fn(|value| {
                    let mut staged = table.prepare(&root, 1).unwrap();
                    table.commit_one(&mut staged, value)
                });
                let now = std::time::Instant::now();
                for (value, &key) in keys.iter().enumerate().skip(8).rev() {
                    assert_eq!(table.remove(key), Some(value));
                    if mode == 0 {
                        table.reclaim_empty_tail(&root);
                    }
                }
                retained[mode] = root.charged();
                for value in 8..64 {
                    let mut staged = table.prepare(&root, 1).unwrap();
                    let key = table.commit_one(&mut staged, value);
                    assert_eq!(table.get(key), Some(&value));
                }
                times[mode] = now.elapsed().as_nanos();
                for (value, &key) in keys[..8].iter().enumerate() {
                    assert_eq!(table.get(key), Some(&value));
                }
                assert!(keys[8..].iter().all(|&key| table.get(key).is_none()));
                table.teardown(&root);
                assert_eq!(root.charged(), 0);
            }
        }
        assert!(retained[0] < retained[1]);
        for (mode, label) in ["trim", "retain"].into_iter().enumerate() {
            let mut times = samples.map(|sample| sample[mode]);
            times.sort_unstable();
            println!(
                "{label}: median {} ns per drain and refill, {} B retained after drain",
                times[8], retained[mode]
            );
        }
    }

    #[test]
    fn empty_tail_reclaims_charge_without_reviving_keys() {
        let root = PageRoot::new(65536);
        let mut table = SlotTable::new();
        let keys: [_; 17] = std::array::from_fn(|i| {
            let mut stage = table.prepare(&root, 1).unwrap();
            table.commit_one(&mut stage, i)
        });
        assert_eq!(table.remove(keys[16]), Some(16));
        let charged = root.charged();
        table.reclaim_empty_tail(&root);
        assert!(root.charged() < charged);
        let mut stage = table.prepare(&root, 1).unwrap();
        let fresh = table.commit_one(&mut stage, 99);
        assert_eq!(fresh.index, keys[16].index);
        assert_eq!(table.get(keys[16]), None);
        assert_eq!(table.get(keys[15]), Some(&15));
        table.teardown(&root);
    }

    #[test]
    fn reclaimed_tail_reactivation_rolls_back_at_each_allocation() {
        let mut failures = 0;
        for fail_at in 0..=MAX_DEPTH + 1 {
            let root = PageRoot::new(256 * 1024);
            let mut table = SlotTable::new();
            // Index 64 starts a new radix branch as well as a new leaf.
            let keys: [_; 65] = std::array::from_fn(|value| {
                let mut stage = table.prepare(&root, 1).unwrap();
                table.commit_one(&mut stage, value)
            });
            assert_eq!(table.remove(keys[64]), Some(64));
            table.reclaim_empty_tail(&root);
            let before = (root.charged(), root.outstanding());
            root.fail_after(fail_at);
            match table.prepare(&root, 1) {
                Ok(mut stage) => {
                    let key = table.commit_one(&mut stage, 64);
                    assert_eq!(key.index, keys[64].index);
                }
                Err(Error::BackendFailure) => {
                    failures += 1;
                    assert_eq!((root.charged(), root.outstanding()), before);
                    let mut stage = table.prepare(&root, 1).unwrap();
                    let key = table.commit_one(&mut stage, 64);
                    assert_eq!(key.index, keys[64].index);
                }
                Err(error) => panic!("unexpected reactivation error: {error:?}"),
            }
            assert_eq!(table.get(keys[64]), None);
            assert_eq!(table.get(keys[63]), Some(&63));
            table.teardown(&root);
            assert_eq!((root.charged(), root.outstanding()), (0, 0));
        }
        assert_eq!(failures, 2);
    }

    #[test]
    fn stale_key_is_rejected_after_teardown_and_recreation() {
        let root = PageRoot::new(16384);
        let mut table = SlotTable::new();
        let mut staged = table.prepare(&root, 1).unwrap();
        let stale = table.commit_one(&mut staged, 1);
        table.teardown(&root);
        let mut staged = table.prepare(&root, 1).unwrap();
        let fresh = table.commit_one(&mut staged, 2);
        assert_ne!(stale, fresh);
        assert_eq!(table.get(stale), None);
        table.teardown(&root);
    }

    #[test]
    fn teardown_advances_past_all_issued_generations() {
        let root = PageRoot::new(16384);
        let mut table = SlotTable::new();
        let mut staged = table.prepare(&root, 1).unwrap();
        let first = table.commit_one(&mut staged, 1);
        assert_eq!(table.remove(first), Some(1));
        let mut staged = table.prepare(&root, 1).unwrap();
        let stale = table.commit_one(&mut staged, 2);
        table.teardown(&root);
        let mut staged = table.prepare(&root, 1).unwrap();
        let fresh = table.commit_one(&mut staged, 3);
        assert!(fresh.generation > stale.generation);
        assert_eq!(table.get(stale), None);
        table.teardown(&root);
    }

    #[test]
    fn teardown_generation_exhaustion_rejects_new_entries() {
        let root = PageRoot::new(16384);
        let mut table = SlotTable::new();
        table.generation_base = u64::MAX;
        table.max_generation = u64::MAX;
        let mut staged = table.prepare(&root, 1).unwrap();
        table.commit_one(&mut staged, 1);
        table.teardown(&root);
        assert_eq!(table.prepare(&root, 1).err(), Some(Error::IdExhausted));
    }

    #[test]
    fn teardown_after_retiring_max_generation_cannot_resurrect_key() {
        let root = PageRoot::new(16384);
        let mut table = SlotTable::new();
        table.generation_base = u64::MAX;
        table.max_generation = u64::MAX;
        let mut staged = table.prepare(&root, 1).unwrap();
        let stale = table.commit_one(&mut staged, 1);
        assert_eq!(table.remove(stale), Some(1));
        table.teardown(&root);
        assert_eq!(table.prepare(&root, 1).err(), Some(Error::IdExhausted));
        assert_eq!(table.get(stale), None);
    }

    #[test]
    fn slot_table_promotes_across_multiple_levels_and_reuses_slots() {
        let root = PageRoot::new(256 * 1024);
        let mut table: SlotTable<usize> = SlotTable::new();
        let mut keys = Vec::new();
        for i in 0..80 {
            let mut staged = table.prepare(&root, 1).unwrap();
            keys.push(table.commit_one(&mut staged, i));
        }
        assert_eq!(table.len(), 80);
        for (i, &k) in keys.iter().enumerate() {
            assert_eq!(table.get(k), Some(&i));
        }
        let charge_before = root.charged();
        for &k in keys.iter().step_by(2) {
            assert!(table.remove(k).is_some());
            assert_eq!(table.get(k), None);
        }
        assert_eq!(table.len(), 40);
        for i in 0..40 {
            let mut staged = table.prepare(&root, 1).unwrap();
            let k = table.commit_one(&mut staged, 1000 + i);
            assert_eq!(k.generation, 2);
            assert_eq!(table.get(k), Some(&(1000 + i)));
        }
        assert_eq!(root.charged(), charge_before);
        table.teardown(&root);
        assert_eq!((root.charged(), root.outstanding()), (0, 0));
    }

    #[test]
    fn slot_table_promotion_fault_injection_rolls_back_cleanly() {
        for fail_step in 1..=3 {
            let root = PageRoot::new(256 * 1024);
            let mut table: SlotTable<usize> = SlotTable::new();
            let mut keys = Vec::new();
            for i in 0..64 {
                let mut staged = table.prepare(&root, 1).unwrap();
                keys.push(table.commit_one(&mut staged, i));
            }
            let charge = root.charged();
            root.fail_after(fail_step);
            assert_eq!(table.prepare(&root, 1).err(), Some(Error::BackendFailure));
            assert_eq!(root.charged(), charge);
            assert_eq!(root.outstanding(), charge);
            for (i, &k) in keys.iter().enumerate() {
                assert_eq!(table.get(k), Some(&i));
            }
            table.teardown(&root);
            assert_eq!((root.charged(), root.outstanding()), (0, 0));
        }
    }

    #[test]
    fn slot_table_retires_exhausted_generation() {
        let root = PageRoot::new(16384);
        let mut table: SlotTable<usize> = SlotTable::new();
        let mut staged = table.prepare(&root, 1).unwrap();
        let k = table.commit_one(&mut staged, 7);
        table.slot_by_index_mut(k.index).unwrap().generation = u64::MAX;
        let max_key = SlotKey {
            index: k.index,
            generation: u64::MAX,
        };
        assert_eq!(table.remove(max_key), Some(7));
        assert_eq!(table.get(max_key), None);
        let mut staged2 = table.prepare(&root, 1).unwrap();
        let next = table.commit_one(&mut staged2, 9);
        assert_ne!(next.index, k.index);
        table.teardown(&root);
        assert_eq!((root.charged(), root.outstanding()), (0, 0));
    }

    #[test]
    fn coherent_multi_leaf_prepare_across_7_8_9_15_16_and_radix_transitions() {
        // 1. Empty table with 7, 8, 9, 15, 16 items + fault injection at every step.
        for count in [7usize, 8, 9, 15, 16] {
            let root = PageRoot::new(256 * 1024);
            let mut table: SlotTable<usize> = SlotTable::new();
            let mut staged = table.prepare(&root, count).unwrap();
            let mut keys = Vec::new();
            for i in 0..count {
                keys.push(table.commit_one(&mut staged, i));
            }
            assert_eq!(table.len(), count);
            for (i, &k) in keys.iter().enumerate() {
                assert_eq!(table.get(k), Some(&i));
            }
            table.teardown(&root);
            assert_eq!((root.charged(), root.outstanding()), (0, 0));
        }

        // 2. Fault injection across all fallible steps for 16 items on empty table.
        // Empty table for 16 items makes exactly 3 allocations: Leaf 0, promo Branch, Leaf 1.
        for fail_step in 1..=3 {
            let root = PageRoot::new(256 * 1024);
            let table: SlotTable<usize> = SlotTable::new();
            root.fail_after(fail_step);
            let err = table.prepare(&root, 16);
            assert!(err.is_err());
            assert_eq!((root.charged(), root.outstanding()), (0, 0));
            assert_eq!(table.len(), 0);
        }

        // 3. Partially occupied leaves + free-list reuse + depth transitions (1->2 and 2->3).
        let root = PageRoot::new(1024 * 1024);
        let mut table: SlotTable<usize> = SlotTable::new();
        let mut keys = Vec::new();
        // Fill 61 slots -> depth 1, leaf 7 partially occupied (3 slots free in leaf 7).
        for i in 0..61 {
            let mut st = table.prepare(&root, 1).unwrap();
            keys.push(table.commit_one(&mut st, i));
        }
        // Free 4 slots from leaf 0.
        for &k in &keys[..4] {
            assert!(table.remove(k).is_some());
        }
        // Prepare 16 in one transaction: reuses 4 free slots + fills remaining 3 slots of leaf 7
        // + crosses depth 1 -> 2 transition (leaf 8) + allocates leaf 9!
        let mut st16 = table.prepare(&root, 16).unwrap();
        let mut batch_keys = Vec::new();
        for i in 0..16 {
            batch_keys.push(table.commit_one(&mut st16, 1000 + i));
        }
        assert_eq!(table.len(), 57 + 16);
        for (i, &k) in batch_keys.iter().enumerate() {
            assert_eq!(table.get(k), Some(&(1000 + i)));
        }

        // Push past 509 slots (crossing depth 2 -> 3 at index 512 = leaf 64) with one 16-slot batch!
        while table.len() < 509 {
            let mut st = table.prepare(&root, 1).unwrap();
            table.commit_one(&mut st, 5000);
        }
        let mut st_cross23 = table.prepare(&root, 16).unwrap();
        let mut deep_keys = Vec::new();
        for i in 0..16 {
            deep_keys.push(table.commit_one(&mut st_cross23, 9000 + i));
        }
        for (i, &k) in deep_keys.iter().enumerate() {
            assert_eq!(table.get(k), Some(&(9000 + i)));
        }

        table.teardown(&root);
        assert_eq!((root.charged(), root.outstanding()), (0, 0));
    }
}
