#!/usr/bin/env bash
# Run from internal/capi2. Use the same native artifacts as the enclosing test.
set -euo pipefail

sources=(testdata/extension_host/main.c)
defines=(-DDUCKDB_V2_API_ALLOW_UNSTABLE=1)
link_flags=${CAPI2_TEST_HOST_LDFLAGS:-}
case ${CAPI2_TEST_HOST_LINK_MODE:-prebuilt} in
  prebuilt)
    native="go.duckdb.org/libduckdb/$(go env GOOS)-$(go env GOARCH)"
    native_dir=$(go list -f '{{.Dir}}' "$native")
    sources+=("$native_dir/static_extension_loader.c")
    defines+=(-DDUCKDB_STATIC_BUILD)
    link_flags="$(go list -f '{{join .CgoLDFLAGS " "}}' "$native")"
    ;;
  static) defines+=(-DDUCKDB_STATIC_BUILD) ;;
  dynamic) ;;
  *) echo 'unknown extension host linking mode' >&2; exit 1 ;;
esac

# Match cgo's quoted compiler/flag arguments, including Windows CRT paths.
eval "compiler=($(go env CC))"
eval "cflags=($(go env GOGCCFLAGS) $(go env CGO_CPPFLAGS) $(go env CGO_CFLAGS))"
eval "ldflags=($link_flags $(go env CGO_LDFLAGS))"
"${compiler[@]}" "${cflags[@]}" "${defines[@]}" -Iinclude \
  "${sources[@]}" -o "$1" "${ldflags[@]}"
