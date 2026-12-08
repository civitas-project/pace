# Memory budget

Every root is created with a hard limit `L` (`Config::new(limit)`).
PACE charges **every byte it dynamically allocates** against that limit:
object backing extents, page/slab metadata, coordination records,
staging buffers, and retained quarantine storage. The ledger conserves

```text
U + C + R + A = L
```

| Symbol | Meaning | `BudgetStats` field |
|---|---|---|
| `U` | unassigned available capacity | `available` |
| `C` | local(shared) credits held by shards | `credits` |
| `R` | reserved by in-flight preparation | `reserved` |
| `A` | committed charged allocation | `charged` |

`stats()` returns one coherent ledger snapshot plus two backend
diagnostics sampled separately: `outstanding` (bytes the backend
currently holds) and `peak` (its high-water mark). `charged()` is the
ledger-charged total. The inline root value itself is a fixed bootstrap
outside `L`; query it with `LocalPace::bootstrap_size()` /
`SharedPace::bootstrap_size()` (`BudgetStats::bootstrap_bytes`).

## What the budget does not cover

- The backing allocator's own overhead, process RSS, and OS/std thread
  runtime costs.
- Allocations owned by *your* values (e.g. the heap buffer inside a
  stored `Vec<u8>` or `String`) and external `Arc` allocations: PACE
  charges `size_of::<T>()` plus its own metadata for the stored value,
  not your value's internal heap.
- The fixed inline bootstrap described above.

Consequently PACE never promises that a process stays under `L` bytes
of RSS. It promises an exact accounting of PACE-controlled dynamic
memory: no PACE allocation lands without a reservation, failed
preparation releases its reservation, and deallocation returns charge
only after the storage is actually released.

## Release versus retention

Destroying an object releases its extent to its page; empty pages may
be **retained warm** for reuse (bounded by `Config::with_warm_pages`),
so `charged()` can stay above zero after destroys and later inserts
reuse the retained pages without new allocation. `trim_warm_pages()`
returns warm pages to unassigned capacity explicitly. Only a completed
close (`try_close` / `close_poll` returning `Ok`) guarantees
`charged() == 0` and `outstanding() == 0`.

Quarantined storage (panicked destructor, uncertain move) stays charged
for as long as it is retained, by design, and visible in
`diagnostics()`, rather than being silently freed.

## Credits (shared roots)

Allocation normally reserves directly from `U` (unassigned available capacity; `A` is already-committed charged allocation). Shared roots can
preallocate credits into per-thread shards (`preallocate_credit`),
spend them via stealing/refill paths, and reclaim leftovers
(`reclaim_credits`). Credits are an accounting mechanism inside the
same conservation law, not additional capacity: `C` is part of `L`.
During close, in-transit credit tokens must deposit before the final
drain, so close cannot free capacity that an admitted operation is
about to spend.
