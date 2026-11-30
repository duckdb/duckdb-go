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
Rows.Close/Rows.Err report failures, and failed transaction results make Commit
fail and roll back.
Closing a connection with an active result abandons it and invalidates the rows.
The interrupter is joined before connection reuse or native destruction.
Interrupts repeat until stopped, since native transaction startup can clear one.
A completed Exec or drain stays successful even if its context is canceled later.
A failed BEGIN is rolled back before reuse; failed cleanup discards the connection.

This is not general driver parity or a stable public API.
The existing platform/linking jobs include the experiment, but configured CI
coverage is not evidence of completed cross-platform validation.
