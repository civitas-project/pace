# Architecture

PACE is layered so that the untrusted-complexity surface stays small
and the public API is entirely safe:

```text
┌────────────────────────────────────────────────────────────┐
│ Public API (src/lib.rs)                                    │
│ LocalPace · SharedPace · Config · Handle · leases · Error  │
├────────────────────────────────────────────────────────────┤
│ Engines (object.rs, shared.rs, stream.rs)                  │
│ typed storage · leases · streams · dependency graph        │
├────────────────────────────────────────────────────────────┤
│ Coordination (coordination.rs)                             │
│ canonical effects · GrantCertificate at publication ·      │
│ target FIFO + scoped claims · targeted wakeup lanes        │
├────────────────────────────────────────────────────────────┤
│ Resource ledger (resource.rs, admission.rs)                │
│ U + C + R + A = L · credits · admission/close handshake    │
├────────────────────────────────────────────────────────────┤
│ Memory (memory.rs, page.rs, slab.rs)                       │
│ page pool · AVL/offset indexes · generational slot tables  │
├────────────────────────────────────────────────────────────┤
│ Audited unsafe kernel (backend.rs, object::typed_bridge)   │
│ raw allocation · typed pointer bridges · panic disposal    │
└────────────────────────────────────────────────────────────┘
         WorkerPool (worker.rs): jobs · scanner role · batches
```

Key invariants, each pinned by tests and bounded models in the
repository's engineering evidence:

- **One permission authority.** Fast-word atomics and the coordinator
  agree on who may access what; a deferred grant is physically
  rechecked (and certificate-validated) at publication, never trusted
  from an earlier scan.
- **Prepared before published.** Registration, relocation destinations,
  stream segments, and batch plans are fully staged under charge
  before any infallible commit step; failures roll back reservations
  and provisional permissions.
- **Targeted work and wakeups.** Scanners claim per-target cursors
  from a FIFO and subscribe to specific blockers; there is no global
  broadcast wakeup in production paths.
- **Destructors outside locks, exactly once.** Invocation is tracked
  before the call; panics quarantine instead of replaying or unlocking
  dependents.
- **Conservation.** Every public operation preserves
  `U + C + R + A = L` at every observable point (see
  `memory-budget.md`).

Internal engineering records are kept in the repository under
`docs/engineering/`; they are not part of the published crate.
