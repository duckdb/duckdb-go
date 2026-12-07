# Experimental C API v2 wrappers

This is an internal experimental C API v2 surface, not a second driver.
The existing `duckdb` driver, mapping handles, and duckdb-go-bindings remain on v1.

## Pin and initialization

`embedded/manifest.json` records DuckDB v2.0.1, its exact source revision, and the SHA256
of both unmodified upstream headers in `include/`.
The required calls include unstable declarations: engine version 2, C API v2,
and this Go module's `/v2` suffix are independent version choices.
Re-audit signatures and ownership on each engine update.

Importing this package makes no DuckDB calls.
`NewEnvironment` performs the embedded bootstrap before returning an owned handle.
`embedded.Bootstrap` is available for explicit initialization.
It checks the linked engine using the stable `duckdb_library_version` signature
before calling any v2 function or registering static extensions.
Concurrent/repeated calls share one cached result, including failures.
Prebuilt and custom-static builds invoke the loader supplied by the existing
native modules or static-library setup; shared libraries register themselves.
Instances disable extension autoload and autoinstall by default.

The version check is necessary, not sufficient, for arbitrary custom libraries.
Use the exact manifest source revision and headers, retain build/artifact
provenance, and verify their hashes before linking.
A custom engine reporting `v2.0.1` is not automatically source/ABI compatible.
Go module minimum-version selection can also select a newer native artifact.
`scripts/check-capi2-native.sh` checks the selected prebuilt/static provenance,
or both headers from the checksummed shared archive, against this pin.
A library missing referenced symbols may fail to load before the guard runs,
especially with eager symbol binding.

## Ownership and coexistence

Nil, zero, and closed handles reject operations in Go, before native access,
and closing them is a no-op.
Constructors gate native readiness, not a process-global check on every method.
These checks do not make copied handles safe or permit concurrent Close.
Serialize owned-handle operations, except Interrupt while execution is active,
and join interrupters before closing or reusing a connection.
Every native status is checked. Caller-owned error information is copied,
destroyed, and cleared from its slot, since successful calls leave a slot untouched.

V1 and v2 may coexist on separate files or separate in-memory databases.
Concurrent mixed-API access to one live file is unsupported.
There is no handle conversion or shared backend.
One v2 environment detects conflicting file attachments but does not cache
instances. Other environments do not coordinate file access.
Successful environment destruction is not a connection-leak check.
The persistence test requires same-environment attachment to fail while a
connection survives (`RESOURCE_IN_USE` or `IO_GENERAL`), then succeed after
releasing it, in addition to reading the persisted value after full reopen.

## Validation boundary

The existing Go 1.24 platform/linking matrix now includes the internal tests in
prebuilt, static, and dynamic modes, with pointer checking and existing race
coverage. PRs still run only the repository's fast platform subset.
Configured jobs are not completed cross-platform validation.

The Linux amd64 dynamic job runs `scripts/test-capi2-mismatch.sh`: the same
embedded-bootstrap-only executable succeeds against 2.0.1, then rejects a
checksummed real 2.0.0 library with eager symbol binding.
That executable references neither v2 wrapper functions nor v1 Go bindings.
A separate wrapper executable checks that `NewEnvironment` returns the cached
bootstrap error and no environment against the same mismatched library, also
with eager symbol binding.
Static tests also run an isolated identical/conflicting-registration control.
The C shims compile with the upstream host-table macros, but no Go loadable
extension, experimental driver, appender/Arrow port, or native publishing move
is implemented here. Those remain later deliverables.
