# Release process

This guide describes the *owner-operated* publication flow. Preparation
agents and CI never publish, hold registry credentials, or access
tokens.

## Preparation (agent/CI-safe)

1. Confirm owner metadata: package name, license + holder(s), public
   repository URL, security-reporting channel, version. Unresolved
   items stay listed in the maintainer's private release checklist
   (never shipped in the crate or the public repository).
2. Set only verified fields in `Cargo.toml`. Keep `publish = false`
   until the final gate.
3. Run the full candidate gate on the exact tree:

   ```sh
   cargo fmt --all --check
   cargo check --locked --offline --all-targets
   cargo clippy --locked --offline --all-targets -- -D warnings
   cargo test --locked --offline
   cargo test --locked --offline --release
   cargo test --locked --offline --doc
   RUSTDOCFLAGS='-D warnings' cargo doc --locked --offline --no-deps
   cargo test --locked --offline --examples
   cargo tree --locked --offline
   cargo package --list --locked
   cargo package --locked --allow-dirty   # preparation only, dirty tree
   ```

4. Extract the generated `.crate` into a fresh directory; build it,
   run its doctests/examples, and run the standalone consumer
   (`tools/consumer-smoke`, path-adjusted to the extracted crate)
   against the extraction, never the worktree.
5. Record fingerprints (source/manifest/package SHA-256), toolchain,
   and command outcomes outside the crate.

## Publication (owner only, irreversible)

1. Owner verifies the clean release commit, repository visibility, and
   source rights; reviews Git history for secrets/private paths.
2. Remove `publish = false` (or set `publish = ["crates-io"]`) with the
   approved name/license/repository, rebuild, and re-verify the package
   **without** `--allow-dirty`.
3. Owner logs in interactively (`cargo login`) with a least-privilege
   token; tokens never enter prompts, repositories, or CI logs.
4. `cargo publish --dry-run --locked`, review output, then
   `cargo publish --locked`. Registry versions cannot be overwritten;
   on timeout, first confirm whether the version exists.
5. Verify the crates.io page and package contents, the docs.rs build,
   and a fresh consumer using the *registry* dependency. Tag the exact
   published commit and write release notes from `CHANGELOG.md`.
6. Revoke temporary credentials. Defective releases are corrected with
   a new patch version; yank only harmful versions (yanking does not
   erase existing downloads or lockfiles).

Trusted publishing (tokenless CI) may be configured later, only after
verifying registry and CI-host support and explicit owner approval.
