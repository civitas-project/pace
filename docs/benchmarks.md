# Benchmarks

PACE makes no universal performance claim. This page records the
comparative methodology and the measured results, including fixtures
where PACE is **slower**, so users can judge fitness for their
workloads. Raw logs are engineering evidence and are not shipped in the
crate.

## How to run

```sh
cargo bench --locked --offline
```

The bench binary (`benches/pace_bench.rs`) exercises local access,
shared disjoint/contended access, streams, relocation, dependency
group destruction (serial vs parallel), and accounting under direct
comparison against in-test reference implementations. Measurements
below were taken on Linux x86_64 with Rust 1.100.1 (release profile,
locked/offline), on the qualification host; treat absolute numbers as
host-specific and re-measure for your own work.

## Selected measured results

Integration-layer comparisons (medians over repeated samples):

| Area | Result |
|---|---|
| Local grant path vs exclusive grant (disjoint, 4 actors × 32) | 83,688 vs 80,706 grants/s, mixed; contended same-target is slower locally (415,345 vs 461,100 grants/s, p50 252 µs vs 218 µs). No speed claim. |
| Page-availability index lookup | Indexed median 195 µs vs linear scan 5.73 ms per 2048 queries (~29×). |
| Conditional predecessor bypass | 90 µs vs 306 µs per 96 grants against a reference queue scan. |
| Targeted vs broadcast wakeup publication | 1,717 ns/round (1 lane) vs 14,553 ns/round (16 lanes); this is publication cost with no parked waiters, not end-to-end latency. |
| Intrusive job queue vs slot traversal (512 jobs) | 118 µs vs 130 µs (~9% faster). |
| Parallel group destroy, tiny items | Serial is faster at n=4…64 (14.8–61.9 µs vs 208–439 µs); no crossover in the bounded range. Parallel is retained for overlapping blocking destructors, not throughput on tiny items. |
| Dependency ready-frontier (n=64 layered plan) | Repeated-traversal reference (10.0 µs/plan) beats the production frontier (19.2 µs/plan) on this shape; production retains bounded scratch and deterministic waves. |

Accounting caveats: throughput fixtures charge the same workloads
against the same budgets; `peak`/`outstanding` backend diagnostics and
ledger `charged` are reported separately where they differ. Bench
fixtures use small fixed workloads designed for determinism, not
maximal throughput; expect different rankings at other scales.

## What is not claimed

No "faster than X", "lock-free", or "production-proven at scale"
statements follow from these measurements. Parallel APIs guarantee
correctness (values, single-drop, no double-move), not speedup.
