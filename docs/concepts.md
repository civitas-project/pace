# Concepts

## Root, handle, lease

```text
Config ──► LocalPace / SharedPace (root)
              │  insert(value) ──► Handle<T>   (non-owning, generational)
              │  read/write(h) ──► lease        (scoped payload access)
              │  destroy(h)                     (destructor runs once, outside locks)
              └─ try_close / close_poll         (explicit shutdown)
```

- **Root**: owns the directory, page pool, ledger, and (for shared
  roots) the coordination registry and worker pool. A root is created
  from a `Config` with a hard byte limit `L`.
- **Handle**: a copyable, generational key `(instance, slot,
  generation)`. Handles are non-owning: possessing one grants no access
  and keeps nothing alive. Every operation revalidates instance,
  generation, stored `TypeId`, and liveness, so a stale handle fails
  cleanly with `StaleGeneration` instead of aliasing a reused slot.
- **Lease**: the only way to touch a payload. Leases are scoped
  (deref to `T`), are confined to the acquiring thread, and release
  their permission on drop. Dropping a root never revokes a live lease;
  close simply reports `IncompleteClose` until holders finish.

## Pinning and movement

Objects are **pinned** at their initial extent by default; their address
never changes while alive. `insert_movable` (local) and
`insert_shareable_movable` (shared) additionally require `Unpin` and
opt into relocation: `relocate` moves one idle object, `compact`
(local) and `compact_parallel` (shared, one bounded batch per call)
repack pages. The handle stays stable across moves; no lease may be
live during a move.

## Request lifecycle (shared roots)

Deferred work is registered as a request with canonical effects
(objects and/or streams) and optional dependency edges:

```text
submit_* ──► Pending ──► Granted ──► Accepted ──► Committed(outcome)
                │           │            │
                └──── cancel ────────────┴──► Canceled
```

- `Pending`: registered, not yet eligible.
- `Granted`: eligible and published, but **not yet accepted**, no
  payload access has happened and none is reserved beyond the grant.
- `Accepted`: a lease holder claimed it; payload access proceeds.
- `Committed(outcome)` / `Canceled`: terminal. `retire_request` then
  frees the metadata. Cancelling an `Accepted` request is `Conflict`;
  accepted work is never force-revoked.

`submit_read_after` / `add_request_dependency` attach edges: a
*required-success* predecessor that fails or is canceled cascade-cancels
its dependents; an *order-only* predecessor merely sequences them.

## Root lifecycle

```text
Active ──► Closing ──► Closed
```

`Active` accepts new work. Entering `Closing` (via `try_close` /
`close_poll`) permanently closes admission: unaccepted requests are
canceled, while authorized cleanup (dependency-edge removal, closing
idle streams, finishing accepted work) remains available. `Closed` is
reached only when every obligation, leases, requests, cycles,
quarantine, is gone. There is no reopen.
