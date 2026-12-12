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

# Match Go's cmd/internal/quoted.Split: quotes at the start of an argument
# group whitespace; backslashes and everything within quotes stay literal.
split_flags() {
  local text=$1 word= quote= char
  flags=()
  while [[ -n $text ]]; do
    char=${text:0:1}
    text=${text:1}
    if [[ -n $quote ]]; then
      if [[ $char == "$quote" ]]; then
        flags+=("$word")
        word= quote=
      else
        word+=$char
      fi
    elif [[ $char == ' ' || $char == $'\t' || $char == $'\n' || $char == $'\r' ]]; then
      if [[ -n $word ]]; then
        flags+=("$word")
        word=
      fi
    elif [[ -z $word && ( $char == "'" || $char == '"' ) ]]; then
      quote=$char
    else
      word+=$char
    fi
  done
  if [[ -n $quote ]]; then
    echo 'unterminated quote in compiler arguments' >&2
    return 1
  fi
  if [[ -n $word ]]; then flags+=("$word"); fi
}

split_flags "$(go env CC)"
compiler=("${flags[@]}")
split_flags "$(go env GOGCCFLAGS) $(go env CGO_CPPFLAGS) $(go env CGO_CFLAGS)"
cflags=(${flags[@]+"${flags[@]}"})
split_flags "$link_flags $(go env CGO_LDFLAGS)"
ldflags=(${flags[@]+"${flags[@]}"})
# The conditional expansions also support empty arrays under Bash 3.2's nounset.
"${compiler[@]}" ${cflags[@]+"${cflags[@]}"} "${defines[@]}" -Iinclude \
  "${sources[@]}" -o "$1" ${ldflags[@]+"${ldflags[@]}"}
