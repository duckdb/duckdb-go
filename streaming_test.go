package duckdb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/duckdb/duckdb-go/v2/mapping"
)

func TestStreamingResultsReadsEveryRow(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	rows, err := db.QueryContext(WithStreamingResults(context.Background()), `SELECT i FROM range(1000000) t(i)`)
	require.NoError(t, err)
	defer closeRowsWrapper(t, rows)
	var n, sum, v int64
	for rows.Next() {
		require.NoError(t, rows.Scan(&v))
		n++
		sum += v
	}
	require.NoError(t, rows.Err())
	require.Equal(t, int64(1000000), n)
	require.Equal(t, int64(499999500000), sum)
}

// A streaming query that fails part-way through must report the failure, not end early.
func TestStreamingResultsReportsAFailurePartWay(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	rows, err := db.QueryContext(WithStreamingResults(context.Background()), failPartWayQuery)
	require.NoError(t, err, "the failure is past the first chunk, so it surfaces while fetching")
	defer closeRowsWrapper(t, rows)
	var n int
	var v string
	for rows.Next() {
		require.NoError(t, rows.Scan(&v))
		n++
	}
	require.ErrorContains(t, rows.Err(), "boom")
	require.Positive(t, n)
	require.Less(t, n, 100000)
}

func TestQueryWithoutStreamingReportsAFailureUpFront(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	_, err := db.QueryContext(context.Background(), failPartWayQuery)
	require.ErrorContains(t, err, "boom")
}

const (
	// failPartWayQuery fails after its first chunks. DuckDB buffers a streaming result
	// ahead of the reader by size, so its rows are wide enough to fill that buffer first.
	failPartWayQuery = `SELECT CASE WHEN i = 100000 THEN error('boom') ELSE repeat('x', 1000) END FROM range(200000) t(i)`
	// endlessQuery produces its first row quickly, and does not finish in any test's lifetime.
	endlessQuery = `SELECT i FROM range(1000000000000) t(i)`
	// endlessCountQuery runs for longer than any test's lifetime before producing a row.
	endlessCountQuery = `SELECT count(*) FROM range(1000000000000) t(i)`
)

// streamPath runs a query through one of the driver's query paths, reads at most limit rows
// of its first column (all if limit < 0), calls beforeClose if not nil, and closes the rows.
// nextErr is the error that ended the reading, if any.
type streamPath struct {
	name string
	run  func(t *testing.T, c *sql.Conn, ctx context.Context, query string, limit int, beforeClose func()) (vals []any, nextErr, closeErr error)
}

var streamPaths = []streamPath{
	{name: "QueryContext", run: func(t *testing.T, c *sql.Conn, ctx context.Context, query string, limit int, beforeClose func()) ([]any, error, error) {
		rows, err := c.QueryContext(ctx, query)
		require.NoError(t, err)
		return readSQLRows(t, c, rows, limit, beforeClose)
	}},
	{name: "prepared QueryContext", run: func(t *testing.T, c *sql.Conn, ctx context.Context, query string, limit int, beforeClose func()) ([]any, error, error) {
		stmt, err := c.PrepareContext(context.Background(), query)
		require.NoError(t, err)
		defer closePreparedWrapper(t, stmt)
		rows, err := stmt.QueryContext(ctx)
		require.NoError(t, err)
		return readSQLRows(t, c, rows, limit, beforeClose)
	}},
	{name: "QueryBound", run: func(t *testing.T, c *sql.Conn, ctx context.Context, query string, limit int, beforeClose func()) ([]any, error, error) {
		var vals []any
		var nextErr, closeErr error
		require.NoError(t, c.Raw(func(driverConn any) error {
			s, err := driverConn.(*Conn).PrepareContext(context.Background(), query)
			require.NoError(t, err)
			stmt := s.(*Stmt)
			defer func() { require.NoError(t, stmt.Close()) }()
			require.NoError(t, stmt.Bind(nil))
			rows, err := stmt.QueryBound(ctx)
			require.NoError(t, err)
			requireStream(t, driverConn.(*Conn))
			dst := make([]driver.Value, len(rows.Columns()))
			for limit < 0 || len(vals) < limit {
				if err = rows.Next(dst); err != nil {
					if !errors.Is(err, io.EOF) {
						nextErr = err
					}
					break
				}
				vals = append(vals, dst[0])
			}
			if beforeClose != nil {
				beforeClose()
			}
			closeErr = rows.Close()
			return nil
		}))
		return vals, nextErr, closeErr
	}},
}

func readSQLRows(t *testing.T, c *sql.Conn, rows *sql.Rows, limit int, beforeClose func()) ([]any, error, error) {
	require.NoError(t, c.Raw(func(driverConn any) error {
		requireStream(t, driverConn.(*Conn))
		return nil
	}))
	var vals []any
	for (limit < 0 || len(vals) < limit) && rows.Next() {
		var v any
		require.NoError(t, rows.Scan(&v))
		vals = append(vals, v)
	}
	nextErr := rows.Err()
	if beforeClose != nil {
		beforeClose()
	}
	closeErr := rows.Close()
	if closeErr == nil && nextErr == nil {
		// If beforeClose canceled the query's context, database/sql closes the rows on its own
		// goroutine, which may get there before this Close. That Close then returns nil, and
		// Err reports the cancellation instead.
		closeErr = rows.Err()
	}
	return vals, nextErr, closeErr
}

type streamingCtxKey struct{}

// ctxValueUDF returns the streamingCtxKey value of the context it runs with.
type ctxValueUDF struct {
	calls atomic.Int64
}

func (*ctxValueUDF) Config() ScalarFuncConfig {
	in, _ := NewTypeInfo(TYPE_BIGINT)
	out, _ := NewTypeInfo(TYPE_VARCHAR)
	return ScalarFuncConfig{InputTypeInfos: []TypeInfo{in}, ResultTypeInfo: out, Volatile: true}
}

func (u *ctxValueUDF) Executor() ScalarFuncExecutor {
	return ScalarFuncExecutor{RowContextExecutor: func(ctx context.Context, _ []driver.Value) (any, error) {
		u.calls.Add(1)
		v, _ := ctx.Value(streamingCtxKey{}).(string)
		return v, nil
	}}
}

// A streaming query runs its UDFs while it is fetched, so they must still see its context.
func TestStreamingResultsKeepUDFContext(t *testing.T) {
	c := openOneByteBufferConn(t)
	udf := &ctxValueUDF{}
	require.NoError(t, RegisterScalarUDF(c, "streaming_ctx", udf))
	for _, path := range streamPaths {
		t.Run(path.name, func(t *testing.T) {
			spy := spyOnFetch(t)
			var before, callsDuringFetch int64
			spy.before = func() { before = udf.calls.Load() }
			spy.after = func() { callsDuringFetch += udf.calls.Load() - before }
			ctx := WithStreamingResults(context.WithValue(context.Background(), streamingCtxKey{}, "query"))
			vals, nextErr, closeErr := path.run(t, c, ctx,
				streamQuery("streaming_ctx(i)"), -1, nil)
			require.NoError(t, nextErr)
			require.NoError(t, closeErr)
			require.Len(t, vals, streamRowCount)
			for row, value := range vals {
				if value != "query" {
					t.Fatalf("row %d got context value %q, want query", row, value)
				}
			}
			require.Greater(t, spy.chunks, 1, "the native result must span multiple chunks")
			require.Positive(t, callsDuringFetch, "UDF callbacks must execute after query setup returns")
		})
	}
}

// cancelOnFetch requests cancellation after query setup, once Next or Close reaches
// the native fetch boundary. A timer before that boundary can cancel setup or let
// database/sql close the rows before the operation under test starts.
func cancelOnFetch(t *testing.T, cancel context.CancelFunc) {
	t.Helper()
	spyOnFetch(t).before = cancel
}

// Cancellation must interrupt a streaming query while it is fetched, not only while it starts.
func TestStreamingResultsCancelInterruptsFetch(t *testing.T) {
	for _, path := range streamPaths {
		t.Run(path.name, func(t *testing.T) {
			db := openDbWrapper(t, ``)
			defer closeDbWrapper(t, db)
			c := openConnWrapper(t, db, context.Background())
			defer closeConnWrapper(t, c)

			ctx, cancel := context.WithCancel(WithStreamingResults(context.Background()))
			defer cancel()
			cancelOnFetch(t, cancel)

			start := time.Now()
			_, nextErr, closeErr := path.run(t, c, ctx, endlessCountQuery, -1, nil)
			require.ErrorIs(t, nextErr, context.Canceled)
			require.NoError(t, closeErr)
			require.Less(t, time.Since(start), 10*time.Second)
		})
	}
}

// Closing streaming rows must stop their interrupter, before the connection runs other statements.
func TestStreamingResultsConnectionReuse(t *testing.T) {
	c := openOneByteBufferConn(t)
	probe := newInterruptProbe(t, c)
	for _, path := range streamPaths {
		for _, limit := range []int{-1, 1} {
			t.Run(fmt.Sprintf("%s/limit=%d", path.name, limit), func(t *testing.T) {
				spy := spyOnFetch(t)
				ctx, cancel := context.WithCancel(WithStreamingResults(context.Background()))
				defer cancel()
				vals, nextErr, closeErr := path.run(t, c, ctx,
					streamQuery("i"), limit, nil)
				require.NoError(t, nextErr)
				require.NoError(t, closeErr)
				want := streamRowCount
				if limit > 0 {
					want = limit
				}
				require.Len(t, vals, want)
				for row, value := range vals {
					if value != int64(row) {
						t.Fatalf("row %d got %T(%v), want int64(%d)", row, value, value, row)
					}
				}
				require.Greater(t, spy.chunks, 1, "reading or closing must fetch beyond the first chunk")

				var value int64
				probe.requireNotInterrupted(t, cancel, func() error {
					return c.QueryRowContext(context.Background(), `SELECT probe_block()`).Scan(&value)
				})
				require.Equal(t, int64(42), value)
			})
		}
	}
}

// Closing streaming rows early must run the rest of the query, so that its writes are not lost.
func TestStreamingResultsEarlyCloseRunsTheRest(t *testing.T) {
	ctx := WithStreamingResults(context.Background())

	t.Run("autocommit", func(t *testing.T) {
		db := openDbWrapper(t, ``)
		defer closeDbWrapper(t, db)
		createTable(t, db, `CREATE TABLE t(i BIGINT)`)

		var v int64
		require.NoError(t, db.QueryRowContext(ctx,
			`WITH ins AS (INSERT INTO t SELECT i FROM range(100000) r(i) RETURNING i) SELECT i FROM ins`).Scan(&v))
		require.Equal(t, int64(100000), countTableRows(t, db))
	})

	t.Run("transaction", func(t *testing.T) {
		db := openDbWrapper(t, ``)
		defer closeDbWrapper(t, db)
		createTable(t, db, `CREATE TABLE t(i BIGINT)`)
		createTable(t, db, `CREATE SEQUENCE s`)

		tx, err := db.Begin()
		require.NoError(t, err)
		_, err = tx.Exec(`INSERT INTO t VALUES (1)`)
		require.NoError(t, err)
		var v int64
		require.NoError(t, tx.QueryRowContext(ctx, `SELECT nextval('s')`).Scan(&v))
		require.Equal(t, int64(1), v)
		require.NoError(t, tx.Commit())

		require.Equal(t, int64(1), countTableRows(t, db))
		require.NoError(t, db.QueryRow(`SELECT nextval('s')`).Scan(&v))
		require.Equal(t, int64(2), v)
	})

	for _, path := range streamPaths {
		t.Run(path.name, func(t *testing.T) {
			db := openDbWrapper(t, ``)
			defer closeDbWrapper(t, db)
			createTable(t, db, `CREATE TABLE t(i BIGINT)`)
			c := openConnWrapper(t, db, ctx)
			defer closeConnWrapper(t, c)

			vals, nextErr, closeErr := path.run(t, c, ctx,
				`WITH ins AS (INSERT INTO t SELECT i FROM range(100000) r(i) RETURNING i) SELECT i FROM ins`, 1, nil)
			require.NoError(t, nextErr)
			require.NoError(t, closeErr)
			require.Len(t, vals, 1)
			require.Equal(t, int64(100000), countTableRows(t, db))
		})
	}
}

// A failure in the unread rest of a streaming query must be reported by Close.
func TestStreamingResultsEarlyCloseReportsAFailure(t *testing.T) {
	ctx := WithStreamingResults(context.Background())

	for _, path := range streamPaths {
		t.Run(path.name, func(t *testing.T) {
			db := openDbWrapper(t, ``)
			defer closeDbWrapper(t, db)
			c := openConnWrapper(t, db, ctx)
			defer closeConnWrapper(t, c)

			vals, nextErr, closeErr := path.run(t, c, ctx, failPartWayQuery, 1, nil)
			require.Len(t, vals, 1)
			require.NoError(t, nextErr)
			require.ErrorContains(t, closeErr, "boom")
		})
	}

	t.Run("Rows.Err", func(t *testing.T) {
		db := openDbWrapper(t, ``)
		defer closeDbWrapper(t, db)

		rows, err := db.QueryContext(ctx, failPartWayQuery)
		require.NoError(t, err)
		require.True(t, rows.Next())
		require.ErrorContains(t, rows.Close(), "boom")
		require.ErrorContains(t, rows.Err(), "boom")
	})

	t.Run("QueryRow.Scan", func(t *testing.T) {
		db := openDbWrapper(t, ``)
		defer closeDbWrapper(t, db)

		var v string
		require.ErrorContains(t, db.QueryRowContext(ctx, failPartWayQuery).Scan(&v), "boom")
	})

	t.Run("explicit close in transaction", func(t *testing.T) {
		db := openDbWrapper(t, ``)
		defer closeDbWrapper(t, db)
		createTable(t, db, `CREATE TABLE t(i BIGINT)`)

		tx, err := db.Begin()
		require.NoError(t, err)
		_, err = tx.Exec(`INSERT INTO t VALUES (1)`)
		require.NoError(t, err)
		var v string
		require.ErrorContains(t, tx.QueryRowContext(ctx, failPartWayQuery).Scan(&v), "boom")
		err = tx.Commit()
		require.ErrorIs(t, err, errCommit)
		require.ErrorContains(t, err, "boom")
		require.Zero(t, countTableRows(t, db))
	})

	// Commit closes open rows itself, and database/sql drops the error of that close.
	t.Run("Commit closes the rows", func(t *testing.T) {
		db := openDbWrapper(t, ``)
		defer closeDbWrapper(t, db)
		createTable(t, db, `CREATE TABLE t(i BIGINT)`)

		tx, err := db.Begin()
		require.NoError(t, err)
		_, err = tx.Exec(`INSERT INTO t VALUES (1)`)
		require.NoError(t, err)
		rows, err := tx.QueryContext(ctx, failPartWayQuery)
		require.NoError(t, err)
		require.True(t, rows.Next())

		err = tx.Commit()
		require.ErrorIs(t, err, errCommit)
		require.ErrorContains(t, err, "boom")
		require.Zero(t, countTableRows(t, db))

		// The connection works after the failed commit.
		tx, err = db.Begin()
		require.NoError(t, err)
		_, err = tx.Exec(`INSERT INTO t VALUES (2)`)
		require.NoError(t, err)
		require.NoError(t, tx.Commit())
		require.Equal(t, int64(1), countTableRows(t, db))
	})
}

// Canceling the query or its transaction abandons the unread rest of a streaming query.
func TestStreamingResultsCancelAbandonsTheRest(t *testing.T) {
	t.Run("query context", func(t *testing.T) {
		for _, path := range streamPaths {
			t.Run(path.name, func(t *testing.T) {
				db := openDbWrapper(t, ``)
				defer closeDbWrapper(t, db)
				c := openConnWrapper(t, db, context.Background())
				defer closeConnWrapper(t, c)

				ctx, cancel := context.WithCancel(WithStreamingResults(context.Background()))
				defer cancel()

				start := time.Now()
				// Draining would never end, so a timely Close shows that it abandoned the query.
				// Close reports the cancellation, as the unread work did not run.
				vals, _, closeErr := path.run(t, c, ctx, endlessQuery, 1, cancel)
				require.Len(t, vals, 1)
				require.ErrorIs(t, closeErr, context.Canceled)
				require.Less(t, time.Since(start), 10*time.Second)
			})
		}
	})

	t.Run("transaction context", func(t *testing.T) {
		db := openDbWrapper(t, ``)
		defer closeDbWrapper(t, db)

		txCtx, cancel := context.WithCancel(context.Background())
		defer cancel()
		tx, err := db.BeginTx(txCtx, nil)
		require.NoError(t, err)
		rows, err := tx.QueryContext(WithStreamingResults(context.Background()), endlessQuery)
		require.NoError(t, err)
		require.True(t, rows.Next())

		start := time.Now()
		cancel()
		// database/sql closes the rows before it rolls back, once the transaction context is canceled.
		requireRolledBack(t, db, tx)
		require.NoError(t, rows.Close())
		require.ErrorIs(t, rows.Err(), context.Canceled)
		require.Less(t, time.Since(start), 10*time.Second)
	})
}

// While streaming rows are open, the query occupies its connection.
func TestStreamingResultsOccupyTheConnection(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	tx, err := db.Begin()
	require.NoError(t, err)
	rows, err := tx.QueryContext(WithStreamingResults(context.Background()), `SELECT i FROM range(100000) t(i)`)
	require.NoError(t, err)
	require.True(t, rows.Next())

	_, err = tx.Exec(`SELECT 1`)
	require.Error(t, err)

	var n int
	for rows.Next() {
		n++
	}
	require.NoError(t, rows.Err())
	require.Equal(t, 99999, n)
	require.NoError(t, rows.Close())

	_, err = tx.Exec(`SELECT 1`)
	require.NoError(t, err)
	require.NoError(t, tx.Commit())
}

// nestedQueryUDF runs a query on another connection with the context it is given, once,
// and returns its argument.
type nestedQueryUDF struct {
	db   *sql.DB
	done atomic.Bool
	err  atomic.Value
}

func (*nestedQueryUDF) Config() ScalarFuncConfig {
	in, _ := NewTypeInfo(TYPE_BIGINT)
	return ScalarFuncConfig{InputTypeInfos: []TypeInfo{in}, ResultTypeInfo: in, Volatile: true}
}

func (u *nestedQueryUDF) Executor() ScalarFuncExecutor {
	return ScalarFuncExecutor{RowContextExecutor: func(ctx context.Context, values []driver.Value) (any, error) {
		if u.done.CompareAndSwap(false, true) {
			var v int64
			if err := u.db.QueryRowContext(ctx, `SELECT 42`).Scan(&v); err != nil {
				u.err.Store(err)
			}
		}
		return values[0], nil
	}}
}

// A UDF may pass its context to a query on another connection.
// Closing that query must not end the scope of the outer streaming query.
func TestStreamingResultsNestedQueryInUDF(t *testing.T) {
	setup := func(t *testing.T) (*sql.DB, *sql.Conn, *nestedQueryUDF) {
		db := openDbWrapper(t, ``)
		t.Cleanup(func() { closeDbWrapper(t, db) })
		c := openConnWrapper(t, db, context.Background())
		t.Cleanup(func() { closeConnWrapper(t, c) })
		udf := &nestedQueryUDF{db: db}
		require.NoError(t, RegisterScalarUDF(c, "nested_query", udf))
		return db, c, udf
	}

	t.Run("cancel still interrupts the outer query", func(t *testing.T) {
		_, c, udf := setup(t)
		ctx, cancel := context.WithCancel(WithStreamingResults(context.Background()))
		defer cancel()
		rows, err := c.QueryContext(ctx, `SELECT count(*) FROM range(1000000000000) t(i) WHERE i >= (SELECT nested_query(0))`)
		require.NoError(t, err)

		time.AfterFunc(200*time.Millisecond, cancel)
		start := time.Now()
		require.False(t, rows.Next())
		require.ErrorIs(t, rows.Err(), context.Canceled)
		require.NoError(t, rows.Close())
		require.Less(t, time.Since(start), 10*time.Second)
		require.True(t, udf.done.Load())
		require.Nil(t, udf.err.Load())
	})

	t.Run("transaction outer query is not canceled", func(t *testing.T) {
		db, _, udf := setup(t)
		// A cancelable transaction context, so that the query links to it.
		tx, err := db.BeginTx(t.Context(), nil)
		require.NoError(t, err)

		rows, err := tx.QueryContext(WithStreamingResults(context.Background()), `SELECT nested_query(i) FROM range(100000) t(i)`)
		require.NoError(t, err)
		n := 0
		for rows.Next() {
			n++
		}
		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())
		require.Equal(t, 100000, n)
		require.NoError(t, tx.Commit())
		require.True(t, udf.done.Load())
		require.Nil(t, udf.err.Load())
	})
}

// savedCtxUDF keeps the first context it sees for each query and returns its argument.
type savedCtxUDF struct {
	saved chan context.Context
}

func (*savedCtxUDF) Config() ScalarFuncConfig {
	info, _ := NewTypeInfo(TYPE_BIGINT)
	return ScalarFuncConfig{InputTypeInfos: []TypeInfo{info}, ResultTypeInfo: info, Volatile: true}
}

func (u *savedCtxUDF) Executor() ScalarFuncExecutor {
	return ScalarFuncExecutor{RowContextExecutor: func(ctx context.Context, values []driver.Value) (any, error) {
		select {
		case u.saved <- ctx:
		default:
		}
		return values[0], nil
	}}
}

// A UDF may keep its context and use it after the query is closed, as it could the caller's
// context. Closing the query must not cancel it, also in a transaction, and canceling it must
// still interrupt a later query on the same connection.
func TestStreamingResultsSavedUDFContext(t *testing.T) {
	c := openOneByteBufferConn(t)
	probe := newInterruptProbe(t, c)
	udf := &savedCtxUDF{saved: make(chan context.Context, 1)}
	require.NoError(t, RegisterScalarUDF(c, "saved_identity", udf))

	for _, inTx := range []bool{false, true} {
		for _, path := range streamPaths {
			t.Run(fmt.Sprintf("tx=%v/%s", inTx, path.name), func(t *testing.T) {
				txCtx, cancelTx := context.WithCancel(context.Background())
				defer cancelTx()
				var tx *sql.Tx
				if inTx {
					var err error
					tx, err = c.BeginTx(txCtx, nil)
					require.NoError(t, err)
					defer func() { _ = tx.Rollback() }()
				}
				caller, cancel := context.WithCancel(context.WithValue(context.Background(), streamingCtxKey{}, "query"))
				defer cancel()
				vals, nextErr, closeErr := path.run(t, c, WithStreamingResults(caller),
					`SELECT saved_identity(i) FROM range(10) t(i)`, -1, nil)
				require.NoError(t, nextErr)
				require.NoError(t, closeErr)
				require.Len(t, vals, 10)
				for row, value := range vals {
					require.Equal(t, int64(row), value)
				}
				if tx != nil {
					require.NoError(t, tx.Commit())
				}
				cancelTx()

				var saved context.Context
				select {
				case saved = <-udf.saved:
				default:
					t.Fatal("the UDF did not retain its context")
				}
				require.NotNil(t, saved)
				require.Equal(t, "query", saved.Value(streamingCtxKey{}))
				require.NoError(t, saved.Err())

				err := probe.requireInterrupted(t, cancel, func() error {
					_, err := c.ExecContext(saved, `SELECT probe_block()`) // Exec ignores the streaming flag.
					return err
				})
				require.ErrorIs(t, err, context.Canceled)
			})
		}
	}
}

// Closing a connection before its streaming rows must stop the interrupter, which would
// otherwise interrupt the freed connection once the query's context is canceled.
// The rows then report that the rest of the query did not run.
func TestStreamingResultsConnCloseBeforeRows(t *testing.T) {
	connector := newOneByteBufferConnector(t)
	defer closeConnectorWrapper(t, connector)
	for _, inTx := range []bool{false, true} {
		for _, readRest := range []bool{false, true} {
			t.Run(fmt.Sprintf("tx=%v/read=%v", inTx, readRest), func(t *testing.T) {
				conn := openDriverConnWrapper(t, connector).(*Conn)
				closeConn := sync.OnceValue(conn.Close)
				defer func() { require.NoError(t, closeConn()) }()
				ctx, cancel := context.WithCancel(WithStreamingResults(context.Background()))
				defer cancel()
				if inTx {
					_, err := conn.BeginTx(ctx, driver.TxOptions{})
					require.NoError(t, err)
				}
				// Never forward to a native handle that this test disconnects.
				interrupted := make(chan struct{}, 1)
				patchVar(t, &mapping.Interrupt, func(mapping.Connection) {
					select {
					case interrupted <- struct{}{}:
					default:
					}
				})
				spy := spyOnFetch(t)
				result, err := conn.QueryContext(ctx, streamQuery("i"), nil)
				require.NoError(t, err)
				defer func() { _ = result.Close() }()
				requireStream(t, conn)
				values := make([]driver.Value, 1)
				require.NoError(t, result.Next(values))
				require.Equal(t, int64(0), values[0])
				require.Greater(t, spy.firstSize, 1)
				require.Less(t, spy.firstSize, streamRowCount, "there must be unread work beyond the fetched chunk")

				require.NoError(t, closeConn())
				cancel()
				requireNoRecv(t, interrupted, "the old query interrupted its disconnected native connection")
				if readRest {
					for row := 1; row < spy.firstSize; row++ {
						require.NoError(t, result.Next(values), "the fetched chunk remains readable")
						require.Equal(t, int64(row), values[0])
					}
					require.ErrorIs(t, result.Next(values), errClosedCon, "the next fetch must fail")
					require.NoError(t, result.Close(), "Next already reported the failure")
				} else {
					require.ErrorIs(t, result.Close(), errClosedCon, "unread work was abandoned")
				}
				require.Empty(t, interrupted, "no interrupt may target a disconnected connection")
			})
		}
	}
}

// DuckDB does not stream every result, even under WithStreamingResults. Such a result is
// complete when the query returns, so canceling its context must not interrupt other
// statements on the connection while its rows are open.
func TestStreamingResultsNotStreamedResult(t *testing.T) {
	for _, tc := range []struct {
		name, query string
		checkFirst  func(*testing.T, *sql.Rows)
	}{
		{
			name:  "RETURNING",
			query: `INSERT INTO t SELECT i FROM range(10) r(i) RETURNING i`,
			checkFirst: func(t *testing.T, rows *sql.Rows) {
				var i int64
				require.NoError(t, rows.Scan(&i))
				require.Zero(t, i)
			},
		},
		{
			name:  "EXPLAIN",
			query: `EXPLAIN SELECT 42`,
			checkFirst: func(t *testing.T, rows *sql.Rows) {
				var key, plan string
				require.NoError(t, rows.Scan(&key, &plan))
				require.NotEmpty(t, key)
				require.Contains(t, plan, "42")
			},
		},
	} {
		for _, inTx := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/tx=%v", tc.name, inTx), func(t *testing.T) {
				c := openOneByteBufferConn(t)
				probe := newInterruptProbe(t, c)
				_, err := c.ExecContext(context.Background(), `CREATE TABLE t(i BIGINT)`)
				require.NoError(t, err)

				queryContext, execContext := c.QueryContext, c.ExecContext
				var tx *sql.Tx
				if inTx {
					tx, err = c.BeginTx(t.Context(), nil)
					require.NoError(t, err)
					defer func() { _ = tx.Rollback() }()
					queryContext, execContext = tx.QueryContext, tx.ExecContext
				}

				ctx, cancel := context.WithCancel(WithStreamingResults(context.Background()))
				defer cancel()
				rows, err := queryContext(ctx, tc.query)
				require.NoError(t, err)
				defer closeRowsWrapper(t, rows)
				require.True(t, rows.Next())
				tc.checkFirst(t, rows)

				// Do not exhaust or close the materialized rows before reuse.
				probe.requireNotInterrupted(t, cancel, func() error {
					_, err := execContext(context.Background(), `SELECT probe_block()`)
					return err
				})
				require.NoError(t, rows.Close())
				if tx != nil {
					require.NoError(t, tx.Rollback())
				}
			})
		}
	}
}

type streamEndCase struct {
	conn  *Conn
	query string
	fails bool
	// reuse cancels the query's context while another statement runs on conn,
	// and requires that the statement is not interrupted.
	reuse func()
}

// requireEnded checks how reading n rows ended. At the end of the result, driver
// rows report io.EOF and Arrow readers report no error, which the caller passes as eof.
func (tc streamEndCase) requireEnded(t *testing.T, n int64, terminal, eof error) {
	t.Helper()
	if tc.fails {
		require.ErrorContains(t, terminal, "boom")
		require.Positive(t, n)
		require.Less(t, n, int64(streamRowCount))
	} else {
		require.ErrorIs(t, terminal, eof)
		require.Equal(t, int64(10), n)
	}
}

func testStreamEnd(t *testing.T, read func(*testing.T, context.Context, streamEndCase)) {
	t.Helper()
	c := openOneByteBufferConn(t)
	probe := newInterruptProbe(t, c)
	for _, tc := range []struct {
		name        string
		inTx, fails bool
	}{
		{name: "EOF"},
		{name: "EOF in transaction", inTx: true},
		// A failed statement aborts its transaction, so no other statement can run in it.
		{name: "fetch failure", fails: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, c.Raw(func(driverConn any) error {
				conn := driverConn.(*Conn)
				if tc.inTx {
					tx, err := conn.BeginTx(t.Context(), driver.TxOptions{})
					require.NoError(t, err)
					defer func() { require.NoError(t, tx.Rollback()) }()
				}
				query := `SELECT i FROM range(10) t(i)`
				if tc.fails {
					query = streamQuery(atStreamMiddle("error('boom')", "i"))
				}
				ctx, cancel := context.WithCancel(WithStreamingResults(context.Background()))
				defer cancel()
				reuse := func() {
					probe.requireNotInterrupted(t, cancel, func() error {
						_, err := conn.ExecContext(context.Background(), `SELECT probe_block()`, nil)
						return err
					})
				}
				read(t, ctx, streamEndCase{conn: conn, query: query, fails: tc.fails, reuse: reuse})
				return nil
			}))
		})
	}
}

// Driver rows of a streaming query, used without database/sql, are complete once Next
// reports the end of the result or a failed fetch. Their connection can then run other
// statements before the rows are closed, and canceling the query's context must not
// interrupt them. database/sql closes the rows at that point anyway.
func TestStreamingResultsEndBeforeClose(t *testing.T) {
	testStreamEnd(t, func(t *testing.T, ctx context.Context, tc streamEndCase) {
		rows, err := tc.conn.QueryContext(ctx, tc.query, nil)
		require.NoError(t, err, "failure must surface during fetching, not query setup")
		defer func() { require.NoError(t, rows.Close()) }()
		requireStream(t, tc.conn)
		dst := make([]driver.Value, 1)
		var n int64
		for err = rows.Next(dst); err == nil; err = rows.Next(dst) {
			require.Equal(t, n, dst[0])
			n++
		}
		tc.requireEnded(t, n, err, io.EOF)
		// Driver rows bypass database/sql's automatic Close at EOF.
		tc.reuse()
		nextErr := rows.Next(dst)
		require.EqualError(t, nextErr, err.Error())
		require.NotErrorIs(t, nextErr, context.Canceled)
		require.NoError(t, rows.Close(), "Next already reported any fetch error")
	})
}
