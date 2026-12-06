# Dependencies

Object dependencies order destruction. An edge

```text
add_dependency(dependent, dependency)     // dependent -> dependency
```

means *dependent depends on dependency*: the dependent must be
destroyed **before** the dependency. Example: if a cache entry depends
on its backing store object, destroy the entry first.

## Rules

- `add_dependency` validates both endpoints (instance, generation,
  type, liveness) and records edge multiplicity: adding the same edge
  twice requires removing it twice.
- `destroy(x)` fails with `Error::DependencyFailed` while any incoming
  edge requires `x` to outlive another live object.
- `group_destroy(&[handles])` (and `group_destroy_parallel`) validates
  the whole group first, no outside incoming edges, all members live
  and idle, then marks the group and destroys it in dependency-ready
  order. A failed validation marks nothing.
- Request-level dependencies (`submit_read_after`,
  `add_request_dependency`) are separate from object edges: a
  *required-success* predecessor that fails or is canceled
  cascade-cancels dependents; an *order-only* predecessor only
  sequences them. Hard cycles among requests are rejected with
  `Error::CycleDetected` at registration time.
- Object cycles: a strict dependency cycle cannot satisfy all edges.
  It may be recorded, but the cycle cannot be destroyed or closed
  until you break it with `remove_dependency`, which stays available
  during `Closing` for live endpoints as authorized cleanup.

## Quarantine interaction

If a destructor panics during group destruction, that object is
quarantined and its outgoing edges are retained: downstream objects
transition to blocked-by-dependency instead of being destroyed against
a partially dropped predecessor. Blocked objects report
`Error::DependencyFailed` on access/destroy and keep their (intact)
payloads and charges. Edge removal at blocked or quarantined endpoints
is denied, blockers are held until safe release is proven, and a
panicked destructor can never prove it (see `recovery.md`).
