# Getting started

## Local quick start

`LocalPace` is a single-threaded root: no `Send`/`Sync` bounds on stored
values, no waiting, conflicts return immediately.

```rust
use pace::{Config, LocalPace};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pace = LocalPace::new(Config::new(256 * 1024))?;
    let counter = pace.insert_movable(0i64)?;
    pace.with_write_unpin(counter, |value| *value += 1)?;
    assert_eq!(pace.with_read(counter, |value| *value)?, 1);
    pace.destroy(counter)?;
    pace.try_close()?;
    Ok(())
}
```

Run the full version with `cargo run --example quick_start`.

Insert variants:

| Method | Bounds | Placement |
|---|---|---|
| `insert` | `T: 'static` | pinned until destroyed |
| `insert_movable` | `T: Unpin + 'static` | may relocate (`relocate`, `compact`) |
| `insert_shareable` | `T: Send + Sync + 'static` | pinned, convertible to shared |
| `insert_shareable_movable` | `T: Send + Sync + Unpin + 'static` | movable, convertible to shared |

## Shared quick start

`SharedPace` is used through `&self` from many threads; leases are
thread-confined, but the root handle itself is shareable. APIs that run
batches on the worker pool (`compact_parallel`,
`group_destroy_parallel`) require `&Arc<SharedPace>`.

```rust
use std::sync::Arc;
use std::thread;

use pace::{Config, SharedPace};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pace = Arc::new(SharedPace::new(Config::new(256 * 1024))?);
    let counter = pace.insert(0u64)?;

    let worker_pace = Arc::clone(&pace);
    thread::scope(|scope| {
        scope.spawn(move || {
            worker_pace
                .with_write_unpin(counter, |value| *value += 1)
                .unwrap();
        });
    });

    assert_eq!(pace.with_read(counter, |value| *value)?, 1);
    pace.destroy(counter)?;
    while pace.close_poll().is_err() {
        thread::yield_now();
    }
    Ok(())
}
```

See `examples/shared_access.rs` for the two-thread version.

## Choosing access styles

- `with_read` / `with_write` / `with_write_unpin`: scoped closures;
  the lease is released when the closure returns.
- `read` / `write` (and `try_read` / `try_write` on shared roots):
  explicit lease values; drop releases.
- `borrow_many`: atomic all-or-none acquisition of up to 16 effects in
  canonical order (`ReadAccess`/`WriteAccess` tuples up to the
  supported arity); on any conflict nothing is acquired.
- Deferred requests (`submit_*`) for non-blocking registration, see
  `concurrency.md`.

Failures are owned values: `insert` returns `InsertError` carrying your
value back, and consuming `try_close` returns the root intact inside
`CloseError` when obligations remain.
