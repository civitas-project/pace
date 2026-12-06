# Compatibility

## Versioning policy

PACE is in alpha (`0.x` series, current preview `0.1.0-alpha.1`).
Following Cargo/SemVer conventions for `0.x`, minor releases may
introduce breaking API changes; patch releases are for fixes. There is
no stability promise for internal
modules (they are not exported), serialized formats (none exist), or
bench/example internals.

## Qualified configuration

| Dimension | Qualified |
|---|---|
| Compiler | Rust **1.100.1** (`rust-version` in the manifest; edition 2024) |
| Target | `x86_64-unknown-linux-gnu` |
| Panic strategy | unwind (worker/panic recovery relies on `catch_unwind`) |
| Dependencies | none at runtime (`std` only) |

"Qualified" means the test suite, bounded models, examples, doctests,
and targeted Miri runs pass on that configuration. Other operating
systems, architectures, `panic = abort`, older compilers, and nightly
(as a production compiler) are **not** claimed supported, even where
the code happens to build. Docs.rs is configured for the qualified
Linux target only.

## Unsupported / deferred features

- Non-`'static` stored scopes (generative lifetimes), deferred; all
  stored types are `'static`.
- Automatic owning wrapper / implicit last-handle destruction,
  deferred; handles are explicit and non-owning.
- Relaxed SCC destruction (destroying inside a dependency cycle by
  tie-break), omitted; strict cycles must be broken explicitly.
- Weaker-than-`SeqCst` orderings and cache-padding optimizations,
  omitted (`CONDITIONAL_DISABLED` in the decision map) pending a
  matched ordering model.
- Any `std::io` stream traits, contiguous stream slices, global
  allocator replacement, or cross-process sharing.

## Behavioral guarantees that are part of the contract

- Handle/generation validation and stale-ID rejection.
- Budget conservation `U + C + R + A = L` for PACE-controlled bytes.
- Same-thread self-block rejection with `Error::Conflict` (never a wait).
- Exactly-once destructor invocation outside internal locks; panicked
  destructors quarantine without replay.
- `Granted` never implies accepted access; accepted work is never
  force-revoked.
- Close is irreversible once `Closing` begins; `Closed` implies all
  charges released.
