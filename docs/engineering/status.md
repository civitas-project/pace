# PACE Implementation Status (Rust, Architecture v0.5.0)

**M8 is DONE** on source fingerprint `8881fc0810bfa0b431ab8cbda5346f5d3ac8cfb6cddbf57050403d020b456832`
(`src`, `tests`, `benches`). All B01–B23 corrective rows are ADDRESSED
([corrective ledger](corrective-ledger.md)) and all 49 decision-map rows carry
final dispositions ([decision map](decision-map.md)). Evidence for this exact
fingerprint is indexed in [evidence-index.md](evidence-index.md); the handoff
state is in [checkpoint.md](checkpoint.md).

Post-M8 note (2026-12-06): a first-public-release candidate is prepared on
candidate fingerprint `15ff696d1a6a811bfdab2e887720a78492caa3f79e4db43c559c13401aa68bfa`
(owner-chosen package name `pace`, dry-run simulation passed; docs/examples/CI; no production
logic changes vs the baseline above). Status is `READY_FOR_OWNER` pending the
owner decisions in `OWNER_RELEASE_CHECKLIST.md` (repository root, owner-local:
excluded from version control and not part of the published tree); nothing
was committed, pushed, or published.

Post-audit note (2026-12-08): `PACE_DEEP_AUDIT.md` remediation is tracked
in [deep-audit-remediation.md](deep-audit-remediation.md) against snapshot
`35fc96892d6fda7b877384cabca5fcf7a939f87e`; the M8 evidence above remains a
historical baseline and is not re-claimed for the remediated tree.

- Target crate: `pace` (`0.1.0-alpha.1`, Rust edition `2024`, MSRV `1.100.1`, zero
  third-party runtime dependencies)
- Toolchains: stable rustc/cargo 1.100.1 (`20ddd0171 2026-11-25`), nightly
  rustc 1.102.0-nightly (`5f4effd57 2026-11-13`) for Miri.
- Package `target/package/pace-0.1.0-alpha.1.crate`: 47 entries, no artifacts
  (historical M8 candidate fingerprint; see remediation ledger for current
  package verification).

## Final gate (this fingerprint)

| Check | Result |
|---|---|
| `cargo fmt --all --check` | PASS |
| `cargo check --locked --offline --all-targets` | PASS |
| `cargo clippy --locked --offline --all-targets -- -D warnings` | PASS |
| `cargo test --locked --offline` | PASS — 337 passed, 0 failed, 12 ignored |
| `cargo test --release --locked --offline` | PASS — 337 passed, 0 failed, 12 ignored |
| Bounded concurrency models (`bounded_` filter) | PASS — 10 passed |
| Targeted Miri (`-Zmiri-ignore-leaks`, 6 tests incl. new stream/tracker regressions) | PASS |
| `cargo doc` with warnings denied | PASS |
| Release benches | PASS (executed; OPT comparisons in [optimization-map.md](optimization-map.md)) |
| `cargo package --allow-dirty` + independent extracted-crate consumer | PASS (`pace_consumer_smoke OK`) |

The 12 ignored tests are the release comparative-timing fixtures, executed
under `--ignored` during the OPT01/03/04/05/06/07/08/09 comparisons. Miri
selection excludes quarantine-retaining cases (intentional charged retention),
the worker-park lifecycle test (threads not emulated to exit), and the
256-writer shared fanout fixture (interpreter exceeded 28 minutes; native
GREEN plus mutation RED and the coordination-level Miri fanout cover it).

## Milestone gates

| Gate | Status |
|---|---|
| M-1 Foundation, M0 Resource & identity, M1 Local memory | DONE |
| M2 Local objects, M3 Serial relocation | DONE |
| M4a Shared baseline, M4b Advanced coordination, M4c Resource & admission | DONE |
| M5 Specialized, M6 Dependency graph, M7 Recovery & shutdown | DONE |
| M8 Release readiness (coordination closure, bounded models A1–A6, GrantCertificate, OPT01–OPT12 dispositions, B01–B23 closure) | DONE |

## Documented limitations (by design, not open defects)

- Cross-thread user-held lock/lease cycles are outside the guarantee
  (blueprint §3); same-thread self-blocking is rejected (I-13, B08).
- Panicking destructors quarantine payload and edges permanently; downstream
  objects stay blocked and edge removal at Blocked/Quarantined endpoints is
  denied until ownership could be proven (B22).
- Optional scope deferred per blueprint §19: non-`'static` stored scopes,
  automatic owning wrapper, relaxed SCC destruction, weaker memory ordering
  and cache padding (`CONDITIONAL_DISABLED` rows in the decision map).
- Package owner metadata (license/repository) remains unset pending owner
  decision (`OPEN-G1` governance, does not block engineering completion);
  no commit or publish was performed.
