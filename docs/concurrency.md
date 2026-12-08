# Concurrency

## Local versus shared

| | `LocalPace` | `SharedPace` |
|---|---|---|
| Threads | the creating thread confines all access | `&self` (or `Arc`) from many threads |
| Stored value bounds | `T: 'static` | `T: Send + Sync + 'static`; movable also `Unpin` |
| Conflicts | immediate `Error::Conflict`, never waits | fast path, otherwise canonical coordination |
| Workers | none | persistent pool (`Config::with_workers`) |

Both share the same storage kernel, handle validation, and budget
accounting. Leases (local and shared) are thread-confined: they are
neither `Send` nor `Sync`, so moving a lease across threads is a
compile error by design.

## Access paths on shared roots

- **Fast path**: an uncontended `SeqCst` CAS on the object's fast word
  grants the lease without touching the registry.
- **Slow path**: registers a canonical request (sorted effects,
  duplicate-free), subscribes to the specific blockers (physical
  permission, queue predecessors, dependencies), and waits on a
  targeted wakeup lane. Other targets stay fully available meanwhile.
- **Pending-writer barrier**: once a writer is queued on an object,
  later fast-path readers are barred behind it (FIFO fairness); they
  take the slow path instead of bypassing the writer.

Same-thread reentrancy is rejected, never waited on: holding a read
lease and blocking on a write to the same slot (directly, through
`borrow_many`, a transaction, or a stream operation that could wait on
your own blocker) returns `Error::Conflict` immediately. Compatible
nested reads on a fast-path lease succeed; nested acquisition of a
batch-held target is conservatively rejected (see `recovery.md`).
Cross-thread cycles involving locks you hold yourself are outside the
guarantee, order your own locks consistently.

`try_read`/`try_write` never wait for a permission grant: they attempt
the fast path and one non-blocking slow attempt, then clean up their
registration and return `Conflict`. Like all entry points they may
briefly wait on internal metadata locks; they are not wait-free.

## Deferred requests

`submit_read`/`submit_write` register without waiting;
`submit_read_after` adds a dependency edge. Drive them with
`poll_request` (status + opportunistic grant), `help_pending(budget)`
(cooperative scanning), or worker scanners. Accept with
`try_accept_read`/`try_accept_write` once `Granted`. Cancel unaccepted
work with `cancel_request`; accepted work cannot be cancelled
(`Conflict`). Retire terminal requests with `retire_request` to free
their metadata. Request state is `Pending → Granted → Accepted →
Committed(outcome) | Canceled` (see `concepts.md`).

## Workers and parallel batches

- `submit_job(priority, closure)` queues a `FnOnce(&SharedPace)` job
  (`Send + 'static`) on the persistent pool. Panicking jobs are caught,
  counted in diagnostics, and never poison the pool.
- `compact_parallel(max_threads)` runs **one bounded batch** of move
  plans per call (currently at most 16 plans staged by the caller;
  treat 16 as an implementation detail, not a guarantee). Plans are
  reserved and disjoint before any worker moves bytes; a panicking move
  quarantines exactly that payload as uncertain.
- `group_destroy_parallel(handles, max_threads)` destroys a validated
  dependency group with ready-frontier scheduling (no wave barrier:
  successors run as soon as their in-degree reaches zero).
- `max_threads` is clamped to `[1, effective worker count]`.
- Only one batch may be reserved at a time, and ordinary jobs are not
  claimed while a batch is reserved; nested batch calls from worker
  jobs fail with `Conflict` before marking anything. Saturation
  likewise fails before marking.

Parallel APIs require `&Arc<SharedPace>` and join their workers before
returning; correctness (values, drop counts, no double-move) is the
contract, speedup depends on workload and is not promised (see
`benchmarks.md`).
