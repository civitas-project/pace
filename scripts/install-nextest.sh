#!/usr/bin/env bash
# Install the pinned cargo-nextest release with checksum verification.
# Used by every CI job that runs nextest; keep the version pin here only.
set -euo pipefail

VERSION="0.9.152"
ARCHIVE="cargo-nextest-${VERSION}-x86_64-unknown-linux-gnu.tar.gz"
BASE="https://github.com/nextest-rs/nextest/releases/download/cargo-nextest-${VERSION}"

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

# -f: fail loudly on HTTP errors instead of saving an error page.
SUMFILE="${ARCHIVE%.tar.gz}.sha256"
curl -fsSL -o "$TMP/$ARCHIVE" "$BASE/$ARCHIVE"
curl -fsSL -o "$TMP/$SUMFILE" "$BASE/$SUMFILE"
(cd "$TMP" && sha256sum -c "$SUMFILE")

DEST="${CARGO_HOME:-$HOME/.cargo}/bin"
mkdir -p "$DEST"
tar -xzf "$TMP/$ARCHIVE" -C "$DEST" cargo-nextest

"$DEST/cargo-nextest" --version | head -1
"$DEST/cargo-nextest" --version | grep -q "cargo-nextest ${VERSION} " || {
    echo "installed nextest does not report version ${VERSION}" >&2
    exit 1
}
