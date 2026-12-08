# Recovery and shutdown

## Errors are values

There is no global last-error. Operations return the failure as a value
and, where they take ownership, hand your input back intact:

- `insert` → `InsertError { error, value }` (your value, unmoved).
- `try_close` → `CloseError { error, root }` (root intact for retry).
- `try_into_shared` / `try_into_local` → `ConvertError { error, root }`.

## Reentrancy

A thread holding a lease may re-enter the same root for independent or
compatible work (nested fast-path reads, sibling objects). Anything
that would *wait on its own blocker*, blocking nested write/read on a
held slot with a queued writer, self-conflicting `borrow_many`,
self-targeting transaction or stream wait, destructive calls on the
held object, returns `Error::Conflict` immediately instead of
deadlocking. The same protection applies inside closures and
destructors running on a lease-holding thread. The per-thread
lease tracker tracks up to 32 leases; the 33rd and further leases on
the thread are untracked and put the tracker into overflow. While
overflow leases are held, every blocking nested acquisition fails
closed with `Conflict` until they drop; non-blocking fast/`try_*`
paths remain available. A blocking nested acquisition may also
return `Conflict` when the bounded wait proof exhausts its traversal
budget without proving independence: that `Conflict` means
"independence not proved", not a proven self-cycle.

## Panics

Recovery assumes the standard unwind strategy; `panic = abort` is
outside the guarantee. User destructors run outside internal locks,
exactly once, tracked before invocation:

- A panicking destructor is caught at the engine boundary; the payload
  (which may be partially dropped and is never inspected again) and its
  page are **quarantined**: charged storage and dependency edges are
  retained, dependents become blocked, and the destructor is never
  replayed. `destroy` reports `Error::Quarantined` on every retry.
- A panicking worker job or parallel move is caught the same way; an
  uncertain move quarantines both extents and the object's metadata.
- Panics inside `with_read`/`with_write*` closures commit the request
  as failed, so required-success dependents observe the failure
  instead of a false success.

Nothing rolls back arbitrary user mutation: once your callback ran, its
effects stand; the engine only guarantees ownership accounting around
them. Do not blindly retry quarantined objects, and never force-release
retained storage with timeouts, there is no timeout-based freeing.

## Close

`try_close` (consuming) and `close_poll` (non-consuming, for
`Arc<SharedPace>`) are progress reports that never wait for retained
obligations to drain: the driving caller runs eligible destructors
synchronously (outside internal locks), so its latency includes user
destructor time, while concurrent `close_poll` callers fail fast with
`IncompleteClose`. While leases,
accepted work, cycles, or quarantine remain they return
`Error::IncompleteClose` (with your root intact, for `try_close`).
Entering `Closing` permanently stops new admissions, cancels
unaccepted requests, and restricts work to finishing accepted access
and authorized cleanup (`remove_dependency` for live endpoints,
`stream_close` for idle streams). Concurrent `close_poll` callers
observe the same progress; a second caller during an in-progress close
returns `IncompleteClose` immediately.

Dropping a root performs only best-effort cleanup where completion is
provable; retained or quarantined storage is never declared freed by a
drop, and its charges remain accounted in diagnostics.

## Diagnostics

`diagnostics()` returns a phase-aware snapshot: lifecycle phase, live /
blocked / quarantined / uncertain object counts, quarantined pages,
active leases, live requests and streams, dependency edges, and
retained charged bytes. Use it to distinguish "blocked by dependency"
(payload intact, retry pointless until the edge legitimately clears)
from "quarantined" (payload unsafe, retained by design).
