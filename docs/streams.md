# Streams

A stream is a segmented, growable byte sequence identified by a
generational `StreamId`. There is no contiguous slice view and no
`std::io` trait implementation: all access goes through the operations
below, on both `LocalPace` and `SharedPace`. Allocations for stream
storage and segment metadata are charged to the root budget like
everything else.

| Operation | Semantics |
|---|---|
| `create_stream()` | New empty stream; returns its `StreamId`. |
| `stream_len(id)` | Current length in bytes. |
| `stream_append(id, src)` | Append all of `src`; segments are staged before publishing. |
| `stream_insert(id, offset, src)` | Insert at `offset` (must be `<= len`), shifting later bytes. |
| `stream_overwrite(id, offset, src)` | Overwrite existing bytes in `[offset, offset + src.len())`; the range must already exist. |
| `stream_remove(id, offset, len)` | Remove `len` bytes starting at `offset`. |
| `stream_resize(id, new_len, fill)` | Resize in place; grown bytes are filled with `fill`. |
| `stream_read(id, offset, dst)` | Copy `dst.len()` bytes starting at `offset` into your buffer. |
| `stream_close(id)` | Release the stream's storage and retire its ID. |

Rules and failure behavior:

- Out-of-bounds ranges fail with `Error::LayoutInvalid` before anything
  is registered or mutated; a failed read leaves your buffer untouched.
- Structural edits (`append`/`insert`/`remove`/`resize`/`close` on a
  shared root) are coordinated as exclusive stream effects: they wait
  for range readers/writers on other threads, never the reverse order
  you have to manage yourself.
- `stream_overwrite` and `stream_read` use byte-range effects, so
  disjoint ranges proceed concurrently on shared roots; overlapping
  ranges serialize in registration order.
- A failed structural operation (bounds, checked overflow, or backing
  allocation failure) commits as a failure and retires its request:
  the stream bytes are unchanged and the stream remains fully usable.
- `StreamId`s are generational: using a closed or superseded ID fails
  with `Error::StaleGeneration`, including after the slot is reused by
  a new stream.
- During root `Closing`, `stream_close` stays available as authorized
  cleanup when no live request targets the stream; other stream
  operations report `Error::Closed`.
