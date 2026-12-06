# Security policy

## Supported versions

Only the latest published `0.x` release line receives security fixes.
Pre-release preparation snapshots are not supported.

## Reporting a vulnerability

Report vulnerabilities privately through GitHub Private Vulnerability
Reporting (enabled by the maintainers):

**https://github.com/civitas-project/pace/security/advisories/new**

This requires a GitHub account and is visible only to repository
maintainers. Do not open a public issue for a suspected vulnerability.
There is no guaranteed response-time SLA; reports are acknowledged on a
best-effort basis and fixes land in a new compatible patch release where
possible.

The canonical source repository is on Codeberg
(`codeberg.org/civitas-project/pace`); security reports for the project
are nevertheless collected through the GitHub mirror above, where
private advisories are supported.

## Scope notes

PACE's public API is entirely safe `unsafe`-free surface; memory-safety
invariants are enforced by construction in the audited storage kernel
(`backend` module, `object::typed_bridge`). Reports of soundness bugs
reachable through safe APIs are in scope. User-held cross-thread lock
cycles and `panic = abort` configurations are outside the documented
guarantees (see `docs/compatibility.md` and `docs/recovery.md`).
