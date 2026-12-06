//! Adaptive node-centric object dependency graph.
//!
//! Semantics:
//! Edge `A -> B` (`add_dependency(a, b)`) means `A` depends on `B` remaining
//! live: `A` MUST finish destruction BEFORE `B` can begin destruction.
//! Canonical edges track multiplicity and paired incoming/outgoing adjacency
//! inside `PageRoot`-charged `SlotTable` slabs (sparse: idle objects without
//! edges allocate zero graph metadata).
//!
//! Cycle policy: strict cycles are rejected atomically before marking by
//! `group_destroy` (`Error::CycleDetected`) and safely retained blocked during
//! `try_close` (`Error::IncompleteClose`). Optional relaxed-SCC cycle breaking
//! is explicitly omitted; callers break cycles explicitly via `remove_dependency`.

use crate::Error;
use crate::backend::{RawOwned, StagedRawOwned};
use crate::resource::PageRoot;
use crate::slab::{SlotKey, SlotTable};

pub(crate) const MAX_GROUP_DESTROY: usize = 64;

pub(crate) struct GroupDestroyPlan {
    pub(crate) order: [usize; MAX_GROUP_DESTROY],
    pub(crate) len: usize,
}

pub(crate) struct GraphNode {
    pub(crate) object_slot: SlotKey,
    pub(crate) in_degree: usize,
    pub(crate) out_head: Option<SlotKey>,
    pub(crate) in_head: Option<SlotKey>,
    pub(crate) destroying: bool,
}

pub(crate) struct GraphEdge {
    pub(crate) from_node: SlotKey,
    pub(crate) to_node: SlotKey,
    pub(crate) from_object: SlotKey,
    pub(crate) to_object: SlotKey,
    pub(crate) multiplicity: usize,
    pub(crate) next_out: Option<SlotKey>,
    pub(crate) prev_out: Option<SlotKey>,
    pub(crate) next_in: Option<SlotKey>,
    pub(crate) prev_in: Option<SlotKey>,
}

pub(crate) struct GraphEngine {
    nodes: SlotTable<RawOwned<GraphNode>>,
    edges: SlotTable<RawOwned<GraphEdge>>,
}

impl GraphEngine {
    pub(crate) fn new() -> Self {
        Self {
            nodes: SlotTable::new(),
            edges: SlotTable::new(),
        }
    }

    pub(crate) fn in_degree(&self, node_slot: Option<SlotKey>) -> usize {
        let Some(ns) = node_slot else {
            return 0;
        };
        self.nodes.get(ns).map_or(0, |n| n.get().in_degree)
    }

    pub(crate) fn edge_count(&self) -> usize {
        self.edges.len()
    }

    pub(crate) fn node_count(&self) -> usize {
        self.nodes.len()
    }

    /// Finds an existing canonical edge `from_node -> to_node`, if any.
    fn find_edge(&self, from_node: SlotKey, to_node: SlotKey) -> Option<SlotKey> {
        let mut cur = self.nodes.get(from_node)?.get().out_head;
        while let Some(e_slot) = cur {
            let e = self.edges.get(e_slot)?.get();
            if e.to_node == to_node {
                return Some(e_slot);
            }
            cur = e.next_out;
        }
        None
    }

    /// Adds dependency edge `from_obj -> to_obj` (`from_obj` depends on `to_obj`).
    /// Rejects self-dependency (`Error::CycleDetected`), destroying nodes, and
    /// preserves all existing graph state on allocation failure.
    /// Returns updated `(from_graph_node, to_graph_node)` slots to store on `ObjectSlot`.
    pub(crate) fn add_edge(
        &mut self,
        root: &PageRoot,
        from_obj: SlotKey,
        from_node_opt: Option<SlotKey>,
        to_obj: SlotKey,
        to_node_opt: Option<SlotKey>,
    ) -> Result<(SlotKey, SlotKey), Error> {
        if from_obj == to_obj {
            return Err(Error::CycleDetected);
        }

        if let Some(ns) = from_node_opt
            && self.nodes.get(ns).is_some_and(|n| n.get().destroying)
        {
            return Err(Error::Conflict);
        }
        if let Some(ns) = to_node_opt
            && self.nodes.get(ns).is_some_and(|n| n.get().destroying)
        {
            return Err(Error::Conflict);
        }

        // Fast multiplicity increment if canonical edge already exists (zero alloc).
        if let (Some(fn_slot), Some(tn_slot)) = (from_node_opt, to_node_opt)
            && let Some(e_slot) = self.find_edge(fn_slot, tn_slot)
        {
            let e = self.edges.get_mut(e_slot).unwrap().get_mut();
            e.multiplicity = e.multiplicity.checked_add(1).ok_or(Error::Conflict)?;
            return Ok((fn_slot, tn_slot));
        }

        // Stage everything missing before publishing edge.
        let mut staged_node_slots = if from_node_opt.is_none() || to_node_opt.is_none() {
            let need = usize::from(from_node_opt.is_none()) + usize::from(to_node_opt.is_none());
            Some(self.nodes.prepare(root, need)?)
        } else {
            None
        };
        let mut staged_from = if from_node_opt.is_none() {
            Some(
                StagedRawOwned::allocate(
                    root,
                    GraphNode {
                        object_slot: from_obj,
                        in_degree: 0,
                        out_head: None,
                        in_head: None,
                        destroying: false,
                    },
                )
                .map_err(|(e, _)| e)?,
            )
        } else {
            None
        };
        let mut staged_to = if to_node_opt.is_none() {
            Some(
                StagedRawOwned::allocate(
                    root,
                    GraphNode {
                        object_slot: to_obj,
                        in_degree: 0,
                        out_head: None,
                        in_head: None,
                        destroying: false,
                    },
                )
                .map_err(|(e, _)| e)?,
            )
        } else {
            None
        };

        let mut staged_edge_slot = self.edges.prepare(root, 1)?;
        let staged_edge = StagedRawOwned::allocate(
            root,
            GraphEdge {
                from_node: SlotKey {
                    index: 0,
                    generation: 1,
                },
                to_node: SlotKey {
                    index: 0,
                    generation: 1,
                },
                from_object: from_obj,
                to_object: to_obj,
                multiplicity: 1,
                next_out: None,
                prev_out: None,
                next_in: None,
                prev_in: None,
            },
        )
        .map_err(|(e, _)| e)?;

        // Infallible commit phase.
        let from_slot = if let Some(s) = from_node_opt {
            s
        } else {
            self.nodes.commit_one(
                staged_node_slots.as_mut().unwrap(),
                staged_from.take().unwrap().commit(),
            )
        };
        let to_slot = if let Some(s) = to_node_opt {
            s
        } else {
            self.nodes.commit_one(
                staged_node_slots.as_mut().unwrap(),
                staged_to.take().unwrap().commit(),
            )
        };

        let old_out = self.nodes.get(from_slot).unwrap().get().out_head;
        let old_in = self.nodes.get(to_slot).unwrap().get().in_head;
        let mut edge_committed = staged_edge;
        {
            let e = edge_committed.get_mut();
            e.from_node = from_slot;
            e.to_node = to_slot;
            e.next_out = old_out;
            e.next_in = old_in;
        }
        let edge_slot = self
            .edges
            .commit_one(&mut staged_edge_slot, edge_committed.commit());

        if let Some(oo) = old_out {
            self.edges.get_mut(oo).unwrap().get_mut().prev_out = Some(edge_slot);
        }
        if let Some(oi) = old_in {
            self.edges.get_mut(oi).unwrap().get_mut().prev_in = Some(edge_slot);
        }
        self.nodes.get_mut(from_slot).unwrap().get_mut().out_head = Some(edge_slot);
        {
            let tn = self.nodes.get_mut(to_slot).unwrap().get_mut();
            tn.in_head = Some(edge_slot);
            tn.in_degree += 1;
        }
        Ok((from_slot, to_slot))
    }

    /// Removes one multiplicity unit (and canonical edge if multiplicity drops to 0)
    /// without heap allocations. Returns `(clear_from_node, clear_to_node)`
    /// indicating whether either `GraphNode` became empty and was reclaimed.
    pub(crate) fn remove_edge(
        &mut self,
        root: &PageRoot,
        from_node_opt: Option<SlotKey>,
        to_node_opt: Option<SlotKey>,
    ) -> Result<(bool, bool), Error> {
        let (Some(fn_slot), Some(tn_slot)) = (from_node_opt, to_node_opt) else {
            return Err(Error::StaleGeneration);
        };
        let e_slot = self
            .find_edge(fn_slot, tn_slot)
            .ok_or(Error::StaleGeneration)?;
        let rem = {
            let e = self.edges.get_mut(e_slot).unwrap().get_mut();
            e.multiplicity -= 1;
            e.multiplicity
        };
        if rem == 0 {
            self.unlink_and_free_edge(root, e_slot);
            let clear_from = self.try_reclaim_idle_node(root, fn_slot);
            let clear_to = self.try_reclaim_idle_node(root, tn_slot);
            if self.nodes.len() == 0 {
                self.nodes.teardown(root);
            }
            return Ok((clear_from, clear_to));
        }
        Ok((false, false))
    }

    fn try_reclaim_idle_node(&mut self, root: &PageRoot, ns: SlotKey) -> bool {
        let idle = self.nodes.get(ns).is_some_and(|n| {
            let x = n.get();
            !x.destroying && x.out_head.is_none() && x.in_head.is_none()
        });
        if idle && let Some(raw_n) = self.nodes.remove(ns) {
            raw_n.drop_and_free(root.backend(), root.ledger());
            return true;
        }
        false
    }

    fn unlink_and_free_edge(&mut self, root: &PageRoot, e_slot: SlotKey) {
        let Some(raw_edge) = self.edges.remove(e_slot) else {
            return;
        };
        let e = raw_edge.get();
        let (fn_slot, tn_slot, prev_out, next_out, prev_in, next_in) = (
            e.from_node,
            e.to_node,
            e.prev_out,
            e.next_out,
            e.prev_in,
            e.next_in,
        );
        raw_edge.drop_and_free(root.backend(), root.ledger());

        if prev_out.is_none()
            && let Some(fn_owned) = self.nodes.get_mut(fn_slot)
        {
            fn_owned.get_mut().out_head = next_out;
        }
        if let Some(po) = prev_out
            && let Some(pe) = self.edges.get_mut(po)
        {
            pe.get_mut().next_out = next_out;
        }
        if let Some(no) = next_out
            && let Some(ne) = self.edges.get_mut(no)
        {
            ne.get_mut().prev_out = prev_out;
        }

        if prev_in.is_none()
            && let Some(tn_owned) = self.nodes.get_mut(tn_slot)
        {
            tn_owned.get_mut().in_head = next_in;
        }
        if let Some(pi) = prev_in
            && let Some(pe) = self.edges.get_mut(pi)
        {
            pe.get_mut().next_in = next_in;
        }
        if let Some(ni) = next_in
            && let Some(ne) = self.edges.get_mut(ni)
        {
            ne.get_mut().prev_in = prev_in;
        }

        if let Some(tn_owned) = self.nodes.get_mut(tn_slot) {
            tn_owned.get_mut().in_degree = tn_owned.get().in_degree.saturating_sub(1);
        }
        if self.edges.len() == 0 {
            self.edges.teardown(root);
        }
    }

    /// Marks `node_slot` (if present) as destroying so no new incoming edges can attach.
    pub(crate) fn mark_destroying(&mut self, node_slot: Option<SlotKey>) {
        if let Some(ns) = node_slot
            && let Some(n) = self.nodes.get_mut(ns)
        {
            n.get_mut().destroying = true;
        }
    }

    /// Reverts `destroying` flag on a blocked-by-dependency node whose destructor
    /// was never attempted, preserving all edges.
    pub(crate) fn unmark_destroying(&mut self, node_slot: Option<SlotKey>) {
        if let Some(ns) = node_slot
            && let Some(n) = self.nodes.get_mut(ns)
        {
            n.get_mut().destroying = false;
        }
    }

    /// Unlinks all outgoing edges from `node_slot` after its destructor succeeded,
    /// freeing `node_slot` and any empty peer `GraphNode`? Returns peers cleanly to
    /// allow `in_degree == 0` successors/targets to destroy! Zero allocation.
    pub(crate) fn finish_destroy_node(
        &mut self,
        root: &PageRoot,
        node_slot: Option<SlotKey>,
        mut ready: impl FnMut(SlotKey),
    ) {
        let Some(ns) = node_slot else {
            return;
        };
        while let Some(e_slot) = self.nodes.get(ns).and_then(|n| n.get().out_head) {
            let edge = self.edges.get(e_slot).unwrap().get();
            let (target, object) = (edge.to_node, edge.to_object);
            self.unlink_and_free_edge(root, e_slot);
            if self.in_degree(Some(target)) == 0 {
                ready(object);
            }
        }
        // Only remove `ns` when it has neither outgoing nor incoming edges.
        let idle = self
            .nodes
            .get(ns)
            .is_some_and(|n| n.get().out_head.is_none() && n.get().in_head.is_none());
        if idle && let Some(raw_n) = self.nodes.remove(ns) {
            raw_n.drop_and_free(root.backend(), root.ledger());
        }
        if self.nodes.len() == 0 {
            self.nodes.teardown(root);
        }
    }

    /// Validates an entire group of object slots for `group_destroy`:
    /// 1. No external object outside `group_nodes` may depend on any group member
    ///    (`outside incoming check`).
    /// 2. Kahn topological sort on bounded stack scratch proves acyclicity
    ///    (`Error::CycleDetected` if strict cycle exists!).
    ///
    /// Returns a deterministic topological order (zero heap).
    pub(crate) fn plan_acyclic_group_waves(
        &self,
        group_nodes: &[Option<SlotKey>],
        n: usize,
    ) -> Result<GroupDestroyPlan, Error> {
        if n > MAX_GROUP_DESTROY {
            return Err(Error::LayoutInvalid {
                detail: "group_destroy exceeds bounded scratch limit of 64",
            });
        }
        let mut internal_in_deg = [0usize; MAX_GROUP_DESTROY];
        let mut members: [(_, _); MAX_GROUP_DESTROY] =
            std::array::from_fn(|i| (group_nodes.get(i).copied().flatten(), i));
        let members = &mut members[..n];
        members.sort_unstable_by_key(|&(node, _)| node.map(|key| (key.index, key.generation)));
        let member = |key: SlotKey| {
            members
                .binary_search_by_key(&Some((key.index, key.generation)), |&(node, _)| {
                    node.map(|key| (key.index, key.generation))
                })
                .ok()
                .map(|index| members[index].1)
        };

        // Count how many incoming dependents for each node i come from inside the group.
        for (i, ns_opt) in group_nodes[..n].iter().enumerate() {
            let Some(ns) = *ns_opt else {
                continue;
            };
            let Some(node) = self.nodes.get(ns).map(|x| x.get()) else {
                continue;
            };
            if node.destroying {
                return Err(Error::Conflict);
            }
            let mut cur_in = node.in_head;
            while let Some(e_slot) = cur_in {
                let e = self.edges.get(e_slot).expect("edge exists").get();
                if member(e.from_node).is_none() {
                    return Err(Error::DependencyFailed);
                }
                internal_in_deg[i] += 1;
                cur_in = e.next_in;
            }
            if internal_in_deg[i] != node.in_degree {
                return Err(Error::DependencyFailed);
            }
        }

        // Kahn wave decomposition: nodes with remaining `internal_in_deg == 0`
        // have zero undestroyed dependents and can be destroyed concurrently in wave w.
        let mut order = [0usize; MAX_GROUP_DESTROY];
        let mut total_ordered = 0usize;

        let mut ready = 0u64;
        for (i, &degree) in internal_in_deg[..n].iter().enumerate() {
            if degree == 0 {
                ready |= 1 << i;
            }
        }
        while total_ordered < n {
            if ready == 0 {
                return Err(Error::CycleDetected);
            }
            let mut current = std::mem::take(&mut ready);
            while current != 0 {
                let u = current.trailing_zeros() as usize;
                current &= current - 1;
                order[total_ordered] = u;
                total_ordered += 1;
                if let Some(u_ns) = group_nodes[u] {
                    let mut cur_out = self.nodes.get(u_ns).unwrap().get().out_head;
                    while let Some(e_slot) = cur_out {
                        let e = self.edges.get(e_slot).unwrap().get();
                        if let Some(v) = member(e.to_node) {
                            internal_in_deg[v] -= 1;
                            if internal_in_deg[v] == 0 {
                                ready |= 1 << v;
                            }
                        }
                        cur_out = e.next_out;
                    }
                }
            }
        }

        Ok(GroupDestroyPlan {
            order,
            len: total_ordered,
        })
    }

    pub(crate) fn teardown(&mut self, root: &PageRoot) {
        self.edges
            .teardown_with(root, |e| e.drop_and_free(root.backend(), root.ledger()));
        self.nodes
            .teardown_with(root, |n| n.drop_and_free(root.backend(), root.ledger()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::identity::Instance;

    #[test]
    fn graph_multiplicity_kahn_waves_and_cycle_rejection() {
        let _ = Instance::new();
        let root = PageRoot::new(65536);
        let mut g = GraphEngine::new();
        let o0 = SlotKey {
            index: 0,
            generation: 1,
        };
        let o1 = SlotKey {
            index: 1,
            generation: 1,
        };
        let o2 = SlotKey {
            index: 2,
            generation: 1,
        };

        // Self cycle rejected.
        assert_eq!(
            g.add_edge(&root, o0, None, o0, None),
            Err(Error::CycleDetected)
        );
        assert_eq!((root.charged(), root.outstanding()), (0, 0));

        // Add edge o0 -> o1 twice (multiplicity 2), and o1 -> o2.
        let (n0, n1) = g.add_edge(&root, o0, None, o1, None).unwrap();
        let (n0b, n1b) = g.add_edge(&root, o0, Some(n0), o1, Some(n1)).unwrap();
        assert_eq!((n0, n1), (n0b, n1b));
        let (_n1c, n2) = g.add_edge(&root, o1, Some(n1), o2, None).unwrap();
        assert_eq!(g.in_degree(Some(n1)), 1);
        assert_eq!(g.in_degree(Some(n2)), 1);

        // Removing once leaves multiplicity 1; `in_degree(n1)` still 1!
        assert_eq!(
            g.remove_edge(&root, Some(n0), Some(n1)).unwrap(),
            (false, false)
        );
        assert_eq!(g.in_degree(Some(n1)), 1);

        // Group {o1, o2} has outside dependent o0 -> rejected.
        assert_eq!(
            g.plan_acyclic_group_waves(&[Some(n1), Some(n2)], 2).err(),
            Some(Error::DependencyFailed)
        );

        // Full group preserves the chain order.
        let plan = g
            .plan_acyclic_group_waves(&[Some(n0), Some(n1), Some(n2)], 3)
            .unwrap();
        assert_eq!(&plan.order[..plan.len], &[0, 1, 2]);

        // Adding o2 -> o0 forms a cycle -> group_destroy rejects BEFORE marking!
        g.add_edge(&root, o2, Some(n2), o0, Some(n0)).unwrap();
        assert_eq!(
            g.plan_acyclic_group_waves(&[Some(n0), Some(n1), Some(n2)], 3)
                .err(),
            Some(Error::CycleDetected)
        );

        // Fault injection on edge allocation rolls back cleanly.
        let pre = root.charged();
        let o3 = SlotKey {
            index: 3,
            generation: 1,
        };
        root.fail_next();
        assert_eq!(
            g.add_edge(&root, o0, Some(n0), o3, None),
            Err(Error::BackendFailure)
        );
        assert_eq!(root.charged(), pre);

        g.teardown(&root);
        assert_eq!((root.charged(), root.outstanding()), (0, 0));
    }

    #[test]
    #[ignore = "run in release with --ignored --nocapture for comparative timings"]
    fn compare_ready_frontier_and_repeated_pending_traversal() {
        // Production `plan_acyclic_group_waves` (binary-search membership +
        // incremental bitmask frontier) versus a test-only reference that
        // rescans every remaining node's incoming edges each wave.
        const N: usize = 64;
        let root = PageRoot::new(256 * 1024);
        let mut g = GraphEngine::new();
        let keys: [_; N] = std::array::from_fn(|i| SlotKey {
            index: i,
            generation: 1,
        });
        let mut nodes: [Option<SlotKey>; N] = [None; N];
        for i in 0..N - 1 {
            let (from, to) = g
                .add_edge(&root, keys[i], nodes[i], keys[i + 1], nodes[i + 1])
                .unwrap();
            nodes[i] = Some(from);
            nodes[i + 1] = Some(to);
        }
        for i in 0..N - 2 {
            let (from, to) = g
                .add_edge(&root, keys[i], nodes[i], keys[i + 2], nodes[i + 2])
                .unwrap();
            nodes[i] = Some(from);
            nodes[i + 2] = Some(to);
        }
        const SAMPLES: usize = 5;
        const ROUNDS: usize = 200;
        let mut timings = [[0u128; 2]; SAMPLES];
        for (sample, times) in timings.iter_mut().enumerate() {
            for mode in [sample % 2, 1 - sample % 2] {
                let now = std::time::Instant::now();
                for _ in 0..ROUNDS {
                    if mode == 0 {
                        let plan = g.plan_acyclic_group_waves(&nodes, N).unwrap();
                        assert_eq!(plan.len, N);
                    } else {
                        let mut remaining = [true; N];
                        let mut destroyed = 0usize;
                        while destroyed < N {
                            let mut progress = false;
                            for i in 0..N {
                                if !remaining[i] {
                                    continue;
                                }
                                let node = g.nodes.get(nodes[i].unwrap()).unwrap().get();
                                let mut internal = 0usize;
                                let mut cur = node.in_head;
                                while let Some(e_slot) = cur {
                                    let edge = g.edges.get(e_slot).unwrap().get();
                                    if let Some(from) =
                                        nodes.iter().position(|&n| n == Some(edge.from_node))
                                        && remaining[from]
                                    {
                                        internal += 1;
                                    }
                                    cur = edge.next_in;
                                }
                                if internal == 0 {
                                    remaining[i] = false;
                                    destroyed += 1;
                                    progress = true;
                                }
                            }
                            assert!(progress, "reference traversal stalled");
                        }
                        assert_eq!(destroyed, N);
                    }
                }
                times[mode] = now.elapsed().as_nanos();
            }
        }
        for (mode, label) in [
            (0, "incremental frontier (production)"),
            (1, "repeated pending traversal (reference)"),
        ] {
            let mut times = timings.map(|sample| sample[mode]);
            times.sort_unstable();
            println!(
                "{label}: median {} ns/plan over {ROUNDS} rounds, n={N}",
                times[SAMPLES / 2] / ROUNDS as u128
            );
        }
        g.teardown(&root);
        assert_eq!((root.charged(), root.outstanding()), (0, 0));
    }
}
