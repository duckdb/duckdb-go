#!/usr/bin/env bash
# Real loadable mismatch control, isolated from v1 Go package initialization.
# The fixture is Linux amd64, where LD_BIND_NOW also tests eager symbol binding.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$REPO_ROOT"
[[ $(go env GOOS)-$(go env GOARCH) == linux-amd64 ]]
MATCHING_DIR="$REPO_ROOT/dynamic-dir"
FIXTURE="$MATCHING_DIR/v2.0.0"
mkdir -p "$FIXTURE"
SHA256=993ad89e7dfca66cd6da994c2cad090c2fc160ddf9f550498a098ab4bb13cfb1
ARCHIVE="$FIXTURE/duckdb-2.0.0.tar.gz"
verify() { printf '%s  %s\n' "$SHA256" "$1" | sha256sum -c --strict -; }
if ! verify "$ARCHIVE" >/dev/null 2>&1; then
  curl --retry 3 -fsSL \
    https://github.com/duckdb/duckdb/releases/download/v2.0.0/duckdb-shared-libs-linux-amd64.tar.gz \
    -o "$ARCHIVE"
  verify "$ARCHIVE"
fi
tar -xzf "$ARCHIVE" -C "$FIXTURE"

DEPS=$(go list -tags=duckdb_use_lib -deps -test ./internal/capi2/embedded)
if grep -Exq 'github.com/duckdb/duckdb-go-bindings|github.com/duckdb/duckdb-go/v2/internal/capi2' <<< "$DEPS"; then
  echo 'capi2: mismatch binary must contain only embedded bootstrap, not wrappers or v1' >&2
  exit 1
fi
# Fetch, verify, and link the matching library exactly as the dynamic tests do.
TAGS='' ./scripts/test-dynamic.sh -c -o "$FIXTURE/probe" ./internal/capi2/embedded

# The wrappers must propagate bootstrap failures too. Keep this a separate
# executable so the bootstrap-only control still references no v2 symbols.
DEPS=$(go list -tags=duckdb_use_lib -deps -test ./internal/capi2)
if grep -Exq 'github.com/duckdb/duckdb-go-bindings' <<< "$DEPS"; then
  echo 'capi2: wrapper mismatch binary must not contain v1 Go bindings' >&2
  exit 1
fi
TAGS='' ./scripts/test-dynamic.sh -c -o "$FIXTURE/wrappers-probe" ./internal/capi2

run_test() {
  local binary=$1 name=$2 output
  output=$("$binary" -test.v -test.run="^$name$" 2>&1) || {
    printf '%s\n' "$output" >&2
    return 1
  }
  printf '%s\n' "$output"
  if ! grep -q "^--- PASS: $name " <<< "$output"; then
    echo "capi2: expected $name to pass" >&2
    return 1
  fi
}

# Start the exact same executable against the matching library first, then
# substitute a checksummed incompatible engine. This binary references no v2 API.
LD_LIBRARY_PATH="$MATCHING_DIR" LD_BIND_NOW=1 \
  run_test "$FIXTURE/probe" TestBootstrap
LD_LIBRARY_PATH="$FIXTURE" LD_BIND_NOW=1 CAPI2_MISMATCH_TEST=1 \
  run_test "$FIXTURE/probe" TestBootstrap
LD_LIBRARY_PATH="$MATCHING_DIR" LD_BIND_NOW=1 \
  run_test "$FIXTURE/wrappers-probe" TestBootstrap
LD_LIBRARY_PATH="$FIXTURE" LD_BIND_NOW=1 CAPI2_MISMATCH_TEST=1 \
  run_test "$FIXTURE/wrappers-probe" TestRejectMismatchedLibrary
