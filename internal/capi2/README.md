# Experimental C API v2 wrappers

Two small consumers exercise this internal surface: `experimental/capi2` and the
Go c-shared extension in `testdata/extension`.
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

Embedded handles are owned and must not be copied.
Close chunks, results, statements/iterators, connections, instances, and
environments explicitly; borrowed vectors never escape their chunks.
Nil, zero, and closed handles reject operations in Go, before native access.
Closing a nil or already closed handle is a no-op.
Constructors gate native readiness, not a process-global check on every method.
These checks do not make copied handles safe or permit concurrent Close.
Serialize owned-handle operations, except Interrupt while execution is active.
Join interrupters before closing or reusing a connection.
Every native status is checked and caller-owned error information is copied and
destroyed. Each call uses a fresh error slot, since successful calls do not clear it.
`Result.Close` aborts unfinished work. `Drain` completes side effects and reports
deferred errors; fetching to end-of-stream completes row-producing queries.
Per-cell reads are a correctness bridge, not the intended vectorized hot path.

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
Static tests also run an isolated identical/conflicting-registration control.

## Host-table mode

`duckdb_capi2_extension` excludes embedded bootstrap, direct native-module
imports, static registration, and embedded linking directives.
It does not register a second DuckDB or use a directly linked version function.
The prototype uses the upstream v2 entrypoint macro to acquire and copy the table
before calling Go, even if Go package initialization has already run.
Go package initialization may set up Go state, but cannot call the host API.

The prototype supports one stable DuckDB host per shared object, with serialized
loads and an immutable installed table.
Each load copies a candidate table with the upstream macro, then compares it
with the installed table rather than overwriting live callback state.
Distinct host tables are rejected through the candidate host's error accessors.
Registration still runs per database, independently of table installation.
General extension packaging, static extension builds, distinct hosts, and
unloading/reloading Go shared objects are outside this experiment.

The shared object must contain the process's only Go runtime.
Use a native host, not a Go application (including either Go driver), and do not
load another independently built Go shared object into that process.
Go does not support that runtime composition, even where simple cases happen to
work ([golang/go#65050](https://github.com/golang/go/issues/65050),
[golang/go#71099](https://github.com/golang/go/issues/71099)).

The `Extension` bridge borrows the entrypoint context and extension handle only
for initialization, then invalidates them.
It neither destroys these handles nor keeps them in scalar callback state.
The context already has an active transaction.
Registration uses separate caller-owned error information, copied and destroyed
after each call.
Only a failure intended to abort the load populates the host-owned live error
slot, which is never destroyed by Go.
Callbacks similarly borrow their inputs and error slot for the call only.
Panics are contained at every Go callback boundary.
Native opaque user data owns integer `cgo.Handle` tokens, not Go pointers, so
these callbacks need no `runtime.Pinner`.
Builders and temporary types are destroyed on both success and failure.

At the 2.0.1 pin the extension loader rejects stable-ABI v2 extensions, despite
some declarations having stable lifecycle labels.
The prototype footer therefore declares `C_STRUCT_UNSTABLE`, the exact engine
version, and the host platform.
Allowing unsigned test extensions does not waive the version/platform check.
Tests leave `allow_extensions_metadata_mismatch` disabled and verify rejection
before library/Go initialization, separately from NULL API acquisition.
Custom builds and development source IDs require their own matching provenance.

`go test ./internal/capi2` builds the real extension, checks its dependency and
symbol graphs, probes NULL API acquisition and distinct-host rejection without
an engine in the process, and exercises successful loads, handled and unhandled registration failure,
initialization/callback panics, callbacks after initialization, and repeated and
concurrent loads through a native C host linked to the same pinned artifacts as
the enclosing tests.
The static/dynamic test scripts pass their linking mode and flags to this host.
The test uses Go, Bash, and the configured C compiler, not an installed DuckDB CLI.
Outer race tests do not instrument the nested c-shared build.

Appender/Arrow porting and native publishing remain separate work.
