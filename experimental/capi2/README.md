# Experimental C API v2 driver

This is an opt-in experiment against the pinned DuckDB 2.0.1 C API v2.
It calls `internal/capi2` directly, without a v1/v2 backend or another SQL adapter.
The existing `duckdb` driver and its bindings are unchanged.

```go
connector, err := capi2.NewConnector("example.db")
if err != nil {
    return err
}
db := sql.OpenDB(connector)
defer db.Close()
```

Import `github.com/duckdb/duckdb-go/v2/experimental/capi2` and `database/sql`.
There is no global driver registration.
Paths are literal filesystem paths, not DSNs.
An empty path or `:memory:` creates a private in-memory database.

## Scope and ownership

The experiment supports one unparameterized SQL statement per call, streaming
BIGINT/VARCHAR/NULL results, Exec, and default read-write transactions.
Cast other result types explicitly.
Prepared statements, parameters, DSN configuration, appender, Arrow, and the
existing driver's UDF APIs are not ported.
Native errors retain their code and copied message and are accessible through
`errors.As` with `*capi2.Error`.
Per-cell result conversion is a correctness bridge, not a performance claim.

Every Connector owns an instance shared by its pooled connections.
Connectors use one process-lifetime default v2 environment for file conflict
detection, but that environment does not cache instances.
Closing a Connector prevents new connections and releases its instance handle.
DuckDB keeps the instance alive until its last existing connection closes.
Pass the Connector to `sql.OpenDB`, which closes it with the DB, or close it yourself.

Independent Connectors opening the same live file return a native attachment
error until the first instance and its connections are released.
This deliberately differs from v1's process-wide instance cache.
A v2 cache would need a separate decision about canonical paths, configuration
identity, and cross-Connector lifetimes, not merely a shared environment.
Concurrent mixed v1/v2 access to one live file is unsupported.
Separate files and separate in-memory databases may coexist.

## Streaming and cancellation

Exec drains results to finish writes and report deferred execution errors.
Query results occupy their connection until exhausted or closed.
Closing Rows early drains unread work, including sequence side effects, unless
the query or transaction context is canceled.
Cancellation before or during Close interrupts and abandons unread execution.
Rows.Close/Rows.Err report failures. Native Query, Fetch, or Drain failures make
Commit fail and roll back, including cancellation that interrupts native work.
Destroying an unfinished statement that may write also invalidates the native
transaction. The API does not expose the read-only property, so abandoning any
incomplete result conservatively makes Commit fail and roll back, even for a
read-only stream or a client-side value conversion error. Validation errors
before execution leave the transaction usable. Canceling the transaction itself
still makes Commit fail and roll back.
These Commit guarantees apply to transactions started with `Begin` or `BeginTx`.
SQL-level `BEGIN`/`COMMIT` uses native semantics: committing an invalidated
transaction can silently roll back instead of returning an error.
`database/sql` closes transaction rows before calling the driver's Commit or
Rollback. Consequently, Rollback through `database/sql` also drains unread work,
including sequence side effects, unless the query or transaction context is
canceled first. Raw-driver Rollback abandons an open result immediately.
Closing a connection with an active result abandons it and invalidates the rows.
A completed Exec or drain stays successful even if its context is canceled later.
BEGIN is not interrupted. If its context ends meanwhile, the new transaction is
rolled back, and a failed rollback discards the connection.

This is not general driver parity or a stable public API.
The existing platform/linking jobs include the experiment, but configured CI
coverage is not evidence of completed cross-platform validation.
