package capi2_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/duckdb/duckdb-go/v2/experimental/capi2"
	internalcapi2 "github.com/duckdb/duckdb-go/v2/internal/capi2"
)

func TestCancellationCause(t *testing.T) {
	for _, operation := range []string{"exec", "rows", "next", "close", "commit", "pre-canceled query", "pre-canceled begin"} {
		t.Run(operation, func(t *testing.T) {
			connector, err := capi2.NewConnector("")
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, connector.Close()) })
			direct, err := connector.Connect(t.Context())
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, direct.Close()) })
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			cause := errors.New("custom cancellation")
			switch operation {
			case "exec":
				timer := time.AfterFunc(20*time.Millisecond, func() { cancel(cause) })
				defer timer.Stop()
				_, err = direct.(driver.ExecerContext).ExecContext(ctx,
					"SELECT sum(i::HUGEINT * j::HUGEINT) FROM range(1000000) t(i), range(1000000) u(j)", nil)
			case "rows":
				db := sql.OpenDB(connector)
				t.Cleanup(func() { require.NoError(t, db.Close()) })
				var rows *sql.Rows
				rows, err = db.QueryContext(ctx, "SELECT i FROM range(2000000) t(i)")
				require.NoError(t, err)
				require.True(t, rows.Next())
				cancel(cause)
				_ = rows.Close()
				err = rows.Err()
			case "next", "close":
				var rows driver.Rows
				rows, err = direct.(driver.QueryerContext).QueryContext(ctx, "SELECT i FROM range(2000000) t(i)", nil)
				require.NoError(t, err)
				cancel(cause)
				if operation == "next" {
					err = rows.Next(make([]driver.Value, 1))
				} else {
					err = rows.Close()
				}
				require.ErrorIs(t, rows.Close(), cause)
			case "commit":
				var tx driver.Tx
				tx, err = direct.(driver.ConnBeginTx).BeginTx(ctx, driver.TxOptions{})
				require.NoError(t, err)
				cancel(cause)
				err = tx.Commit()
			case "pre-canceled query":
				cancel(cause)
				_, err = direct.(driver.QueryerContext).QueryContext(ctx, "SELECT 1::BIGINT", nil)
			case "pre-canceled begin":
				cancel(cause)
				_, err = direct.(driver.ConnBeginTx).BeginTx(ctx, driver.TxOptions{})
			}
			require.ErrorIs(t, err, context.Canceled)
			// database/sql can replace the driver's error with ctx.Err().
			if operation != "rows" {
				require.ErrorIs(t, err, cause)
			}
		})
	}
}

func TestCanceledWritingResult(t *testing.T) {
	for _, test := range []struct {
		query    string
		complete bool
	}{
		{query: "INSERT INTO tx_probe VALUES (5)"},
		{query: "INSERT INTO tx_probe VALUES (5) RETURNING value"},
		{query: "INSERT INTO tx_probe VALUES (5)", complete: true},
		{query: "INSERT INTO tx_probe VALUES (5) RETURNING value", complete: true},
	} {
		t.Run(fmt.Sprintf("%s/complete=%t", test.query, test.complete), func(t *testing.T) {
			db := openDB(t, "")
			db.SetMaxOpenConns(1)
			_, err := db.Exec("CREATE TABLE tx_probe(value BIGINT)")
			require.NoError(t, err)
			tx, err := db.Begin()
			require.NoError(t, err)
			t.Cleanup(func() { _ = tx.Rollback() })
			_, err = tx.Exec("INSERT INTO tx_probe VALUES (73)")
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			rows, err := tx.QueryContext(ctx, test.query)
			require.NoError(t, err)
			if test.complete {
				require.NoError(t, rows.Close())
			}
			cancel()
			_ = rows.Close()
			var want int64
			if test.complete {
				require.NoError(t, tx.Commit(), "completed writes stay successful after cancellation")
				want = 2
			} else {
				require.ErrorIs(t, rows.Err(), context.Canceled)
				require.ErrorIs(t, tx.Commit(), context.Canceled, "abandoning a write must not silently roll back")
			}
			var count int64
			require.NoError(t, db.QueryRow("SELECT count(*) FROM tx_probe").Scan(&count))
			require.Equal(t, want, count)
		})
	}
}

// delayedCancellation models a scheduler-delayed context.AfterFunc callback:
// Done and Err report cancellation before linked child contexts see it.
type delayedCancellation struct{ context.Context } //nolint:containedctx // Tests delayed context propagation.

func (delayedCancellation) Value(any) any { return nil }
func (delayedCancellation) AfterFunc(func()) func() bool {
	return func() bool { return true }
}

func TestCancellationBeforePropagation(t *testing.T) {
	for _, source := range []string{"query", "transaction"} {
		for _, operation := range []string{"next", "close"} {
			t.Run(source+"/"+operation, func(t *testing.T) {
				connector, err := capi2.NewConnector("")
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, connector.Close()) })
				direct, err := connector.Connect(t.Context())
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, direct.Close()) })
				_, err = direct.(driver.ExecerContext).ExecContext(t.Context(), "CREATE SEQUENCE propagation_effect", nil)
				require.NoError(t, err)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				queryCtx, txCtx := t.Context(), t.Context()
				if source == "query" {
					queryCtx = delayedCancellation{ctx}
				} else {
					txCtx = delayedCancellation{ctx}
				}
				tx, err := direct.(driver.ConnBeginTx).BeginTx(txCtx, driver.TxOptions{})
				require.NoError(t, err)
				t.Cleanup(func() { _ = tx.Rollback() })
				rows, err := direct.(driver.QueryerContext).QueryContext(queryCtx,
					"SELECT nextval('propagation_effect') FROM range(2000000)", nil)
				require.NoError(t, err)
				t.Cleanup(func() { _ = rows.Close() })
				require.NoError(t, rows.Next(make([]driver.Value, 1)))
				cancel()
				if operation == "next" {
					err = rows.Next(make([]driver.Value, 1))
				} else {
					err = rows.Close()
				}
				require.ErrorIs(t, err, context.Canceled)
				require.ErrorIs(t, tx.Commit(), context.Canceled)
				result, err := direct.(driver.QueryerContext).QueryContext(t.Context(), "SELECT currval('propagation_effect')", nil)
				require.NoError(t, err)
				defer func() { require.NoError(t, result.Close()) }()
				value := make([]driver.Value, 1)
				require.NoError(t, result.Next(value))
				require.Less(t, value[0].(int64), int64(2000000), "cancellation must prevent draining before its child context is canceled")
			})
		}
	}
}

func TestDeadlineSource(t *testing.T) {
	for _, source := range []string{"query", "transaction"} {
		for _, operation := range []string{"exec", "next", "close"} {
			t.Run(source+"/"+operation, func(t *testing.T) {
				connector, err := capi2.NewConnector("")
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, connector.Close()) })
				direct, err := connector.Connect(t.Context())
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, direct.Close()) })
				// Setup can lose a short deadline under CPU contention. Retry it
				// so Next/Close still run against a successfully prepared result.
				for range 10 {
					cause := errors.New("custom deadline")
					ctx, cancel := context.WithTimeoutCause(t.Context(), 30*time.Millisecond, cause)
					defer cancel()
					checkDeadline := func(err error) {
						t.Helper()
						require.ErrorIs(t, err, context.DeadlineExceeded)
						require.ErrorIs(t, err, cause)
						require.NotErrorIs(t, err, context.Canceled)
					}
					queryCtx, txCtx := t.Context(), t.Context()
					if source == "query" {
						queryCtx = ctx
					} else {
						txCtx = ctx
					}
					tx, err := direct.(driver.ConnBeginTx).BeginTx(txCtx, driver.TxOptions{})
					if errors.Is(err, context.DeadlineExceeded) {
						checkDeadline(err)
						cancel()
						continue
					}
					require.NoError(t, err)
					t.Cleanup(func() { _ = tx.Rollback() })
					if operation == "exec" {
						_, err = direct.(driver.ExecerContext).ExecContext(queryCtx,
							"SELECT sum(i::HUGEINT * j::HUGEINT) FROM range(1000000) t(i), range(1000000) u(j)", nil)
					} else {
						var rows driver.Rows
						rows, err = direct.(driver.QueryerContext).QueryContext(queryCtx, "SELECT i FROM range(2000000) t(i)", nil)
						if errors.Is(err, context.DeadlineExceeded) {
							checkDeadline(err)
							require.NoError(t, tx.Rollback())
							cancel()
							continue
						}
						require.NoError(t, err)
						<-ctx.Done()
						if operation == "next" {
							err = rows.Next(make([]driver.Value, 1))
						} else {
							err = rows.Close()
						}
						require.ErrorIs(t, rows.Close(), cause)
					}
					checkDeadline(err)
					if source == "transaction" {
						checkDeadline(tx.Commit())
					} else {
						require.NoError(t, tx.Rollback())
					}
					return
				}
				t.Fatal("deadline repeatedly expired before setup completed")
			})
		}
	}
}

func openDB(t *testing.T, path string) *sql.DB {
	t.Helper()
	c, err := capi2.NewConnector(path)
	require.NoError(t, err)
	db := sql.OpenDB(c)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	return db
}

func TestConnectorOwnershipAndPersistence(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "persist.db")
	c, err := capi2.NewConnector(path)
	require.NoError(t, err)
	db := sql.OpenDB(c)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	first, err := db.Conn(ctx)
	require.NoError(t, err)
	defer func() { _ = first.Close() }()
	second, err := db.Conn(ctx)
	require.NoError(t, err)
	defer func() { _ = second.Close() }()
	_, err = first.ExecContext(ctx, "CREATE TABLE probe(value BIGINT)")
	require.NoError(t, err)
	result, err := second.ExecContext(ctx, "INSERT INTO probe VALUES (73)")
	require.NoError(t, err)
	changed, err := result.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(1), changed)
	var value int64
	require.NoError(t, first.QueryRowContext(ctx, "SELECT value FROM probe").Scan(&value))
	require.Equal(t, int64(73), value)
	other, err := capi2.NewConnector(path)
	var native *capi2.Error
	require.ErrorAs(t, err, &native)
	require.Contains(t, []internalcapi2.Code{internalcapi2.ResourceInUse, internalcapi2.IOGeneral}, native.Code)
	require.Nil(t, other)
	// Connector.Close releases its handle, but DuckDB keeps the instance alive for
	// both connections. Failed repeated opens must not weaken conflict checks.
	require.NoError(t, c.Close())
	_, err = c.Connect(ctx)
	require.ErrorContains(t, err, "closed handle")
	require.NoError(t, second.QueryRowContext(ctx, "SELECT value + 2 FROM probe").Scan(&value))
	require.Equal(t, int64(75), value)
	other, err = capi2.NewConnector(path)
	require.ErrorAs(t, err, &native)
	require.Contains(t, []internalcapi2.Code{internalcapi2.ResourceInUse, internalcapi2.IOGeneral}, native.Code)
	require.Nil(t, other)
	require.NoError(t, first.Close())
	require.NoError(t, second.Close())
	require.NoError(t, db.Close())
	// Reopen through the SAME default environment after releasing all connections.
	reopened := openDB(t, path)
	require.NoError(t, reopened.QueryRow("SELECT value FROM probe").Scan(&value))
	require.Equal(t, int64(73), value)
}

func TestResultsAndErrors(t *testing.T) {
	db := openDB(t, "")
	db.SetMaxOpenConns(1)
	var text, empty string
	var null any
	require.NoError(t, db.QueryRow("SELECT 'left' || chr(0) || 'right', '', NULL::VARCHAR").Scan(&text, &empty, &null))
	require.Equal(t, "left\x00right", text)
	require.Empty(t, empty)
	require.Nil(t, null)
	rows, err := db.Query("SELECT i * 3 - 7 AS asymmetric FROM range(4099) t(i)")
	require.NoError(t, err)
	columns, err := rows.Columns()
	require.NoError(t, err)
	require.Equal(t, []string{"asymmetric"}, columns)
	var count int64
	for rows.Next() {
		var value int64
		require.NoError(t, rows.Scan(&value))
		require.Equal(t, count*3-7, value)
		count++
	}
	require.NoError(t, rows.Err())
	require.Equal(t, int64(4099), count)
	for _, sql := range []string{"SELECT missing_column", "SELECT FROM", "SELECT 1; SELECT 2", "SELECT 1\x00"} {
		_, err = db.Exec(sql)
		require.Error(t, err)
	}
	_, err = db.Exec("SELECT missing_column")
	var native *capi2.Error
	require.ErrorAs(t, err, &native)
	require.NotZero(t, native.Code)
	require.Contains(t, native.Message, "missing_column")
	// Deferred execution failures are reported both by Exec and by Next/Close.
	_, err = db.Exec("SELECT CAST('not an integer' AS BIGINT)")
	require.ErrorContains(t, err, "Conversion Error")
	require.Equal(t, 1, strings.Count(err.Error(), "Conversion Error"))
	rows, err = db.Query("SELECT CAST('not an integer' AS BIGINT)")
	require.NoError(t, err)
	require.False(t, rows.Next())
	require.ErrorContains(t, rows.Err(), "Conversion Error")
	rows, err = db.Query("SELECT CAST('not an integer' AS BIGINT)")
	require.NoError(t, err)
	require.ErrorContains(t, rows.Close(), "Conversion Error")
	var value int64
	require.NoError(t, db.QueryRow("SELECT 91::BIGINT").Scan(&value))
	require.Equal(t, int64(91), value)
	// PIVOT binds its output schema only after execution starts. Obtaining the
	// schema must preserve the first chunk, including NULLs and an empty result.
	_, err = db.Exec("CREATE TABLE pivot_input(g BIGINT, k VARCHAR, v BIGINT)")
	require.NoError(t, err)
	_, err = db.Exec("INSERT INTO pivot_input VALUES (19, 'a', 3), (19, 'b', 7), (23, 'b', 11)")
	require.NoError(t, err)
	rows, err = db.Query("PIVOT pivot_input ON k USING max(v) ORDER BY g")
	require.NoError(t, err)
	columns, err = rows.Columns()
	require.NoError(t, err)
	require.Equal(t, []string{"g", "a", "b"}, columns)
	for _, want := range [][3]any{{int64(19), int64(3), int64(7)}, {int64(23), nil, int64(11)}} {
		require.True(t, rows.Next())
		var got [3]any
		require.NoError(t, rows.Scan(&got[0], &got[1], &got[2]))
		require.Equal(t, want, got)
	}
	require.False(t, rows.Next())
	require.NoError(t, rows.Err())
	rows, err = db.Query("PIVOT (SELECT * FROM pivot_input WHERE false) ON k IN ('a', 'b') USING max(v)")
	require.NoError(t, err)
	require.NoError(t, rows.Close())
}

func TestCancellationAroundCompletion(t *testing.T) {
	for _, operation := range []string{"BEGIN", "INSERT"} {
		t.Run(operation, func(t *testing.T) {
			connector, err := capi2.NewConnector("")
			require.NoError(t, err)
			db := sql.OpenDB(connector)
			t.Cleanup(func() { require.NoError(t, db.Close()) })
			db.SetMaxOpenConns(1)
			_, err = db.Exec("CREATE TABLE cancellation_probe(id BIGINT)")
			require.NoError(t, err)
			var direct driver.Conn
			if operation != "INSERT" {
				// Keep one native connection: database/sql could discard it and
				// silently hide unnecessary ErrBadConn errors by reconnecting.
				direct, err = connector.Connect(t.Context())
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, direct.Close()) })
			}
			run := func(ctx context.Context, id int) error {
				if direct != nil {
					tx, err := direct.(driver.ConnBeginTx).BeginTx(ctx, driver.TxOptions{})
					if err == nil {
						require.NoError(t, tx.Rollback())
					}
					return err
				}
				_, err := db.ExecContext(ctx, fmt.Sprintf("INSERT INTO cancellation_probe VALUES (%d)", id))
				return err
			}
			// Exercise cancellation on both sides of completion, scaled to this
			// machine rather than assuming a fixed native-call duration.
			start := time.Now()
			for id := range 20 {
				require.NoError(t, run(t.Context(), -id-1))
			}
			latency := time.Since(start) / 20
			for id := range 1024 {
				ctx, cancel := context.WithCancel(t.Context())
				timer := time.AfterFunc(time.Duration(id%16)*latency/8, cancel)
				err := run(ctx, id)
				timer.Stop()
				cancel()
				if err != nil {
					require.ErrorIs(t, err, context.Canceled)
					require.NotErrorIs(t, err, driver.ErrBadConn, "failed BEGIN must preserve a healthy connection")
				}
				if direct != nil {
					// A failed BEGIN must leave neither an open nor an aborted
					// transaction, and must keep this same connection usable.
					_, err = direct.(driver.ExecerContext).ExecContext(t.Context(), "INSERT INTO cancellation_probe VALUES (73)", nil)
					require.NoError(t, err)
					_, err = direct.(driver.ExecerContext).ExecContext(t.Context(), "COMMIT", nil)
					require.ErrorContains(t, err, "no transaction is active")
				} else if err != nil {
					var count int64
					require.NoError(t, db.QueryRow(fmt.Sprintf("SELECT count(*) FROM cancellation_probe WHERE id = %d", id)).Scan(&count))
					require.Zero(t, count, "failed INSERT must not already be committed")
				}
			}
		})
	}
}

func TestEarlyCloseAndCancellation(t *testing.T) {
	db := openDB(t, "")
	db.SetMaxOpenConns(1)
	_, err := db.Exec("CREATE SEQUENCE side_effect")
	require.NoError(t, err)
	rows, err := db.Query("SELECT nextval('side_effect') FROM range(2000000)")
	require.NoError(t, err)
	require.True(t, rows.Next())
	require.NoError(t, rows.Close())
	var value int64
	require.NoError(t, db.QueryRow("SELECT currval('side_effect')").Scan(&value))
	require.Equal(t, int64(2000000), value, "Close must drain, not just destroy")
	ctx, cancel := context.WithCancel(t.Context())
	rows, err = db.QueryContext(ctx, "SELECT nextval('side_effect') FROM range(200000000)")
	require.NoError(t, err)
	require.True(t, rows.Next())
	cancel()
	// Cancellation can surface from Close or from database/sql's watcher.
	require.ErrorIs(t, errors.Join(rows.Close(), rows.Err()), context.Canceled)
	require.NoError(t, db.QueryRow("SELECT currval('side_effect')").Scan(&value))
	require.Less(t, value, int64(202000000), "canceled close must abandon unread work")
	// Cancellation during Close must interrupt draining, not wait for all rows.
	ctx, cancel = context.WithCancel(t.Context())
	defer cancel()
	rows, err = db.QueryContext(ctx, "SELECT nextval('side_effect') FROM range(200000000)")
	require.NoError(t, err)
	require.True(t, rows.Next())
	timer := time.AfterFunc(30*time.Millisecond, cancel)
	defer timer.Stop()
	require.ErrorIs(t, errors.Join(rows.Close(), rows.Err()), context.Canceled)
	// Interrupt a native call in progress, not only a pre-canceled query.
	ctx, cancel = context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	_, err = db.ExecContext(ctx, "SELECT sum(i::HUGEINT * j::HUGEINT) FROM range(1000000) t(i), range(1000000) u(j)")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	// Native autocommit startup can clear an interrupt issued before execution.
	// Use a bounded query as the uncanceled control and vary early cancellation
	// across the startup window, without leaving a lost interrupt running forever.
	const bounded = "SELECT sum(i::HUGEINT * j::HUGEINT) FROM range(5000) t(i), range(5000) u(j)"
	start := time.Now()
	_, err = db.Exec(bounded)
	require.NoError(t, err)
	uncanceled := time.Since(start)
	for attempt := range 120 {
		ctx, cancel := context.WithCancel(t.Context())
		timer := time.AfterFunc(time.Duration(attempt*37%400)*time.Microsecond, cancel)
		start := time.Now()
		_, err = db.ExecContext(ctx, bounded)
		elapsed := time.Since(start)
		timer.Stop()
		cancel()
		require.ErrorIs(t, err, context.Canceled)
		require.Less(t, elapsed, uncanceled/2,
			"early cancellation %d must stop execution, not run the full %s query", attempt, uncanceled)
	}
	require.NoError(t, db.QueryRow("SELECT 19::BIGINT").Scan(&value))
	require.Equal(t, int64(19), value)
}

func TestTransactionEarlyClose(t *testing.T) {
	db := openDB(t, "")
	db.SetMaxOpenConns(1)
	_, err := db.Exec("CREATE SEQUENCE tx_effect")
	require.NoError(t, err)
	tx, err := db.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	rows, err := tx.Query("SELECT nextval('tx_effect') FROM range(2000000)")
	require.NoError(t, err)
	require.True(t, rows.Next())
	require.NoError(t, tx.Commit())
	var value int64
	require.NoError(t, db.QueryRow("SELECT currval('tx_effect')").Scan(&value))
	require.Equal(t, int64(2000000), value)
	tx, err = db.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	_, err = tx.Query("SELECT CAST('bad' AS BIGINT)")
	require.NoError(t, err)
	require.ErrorContains(t, tx.Commit(), "Conversion Error")
	// Use the direct driver interface to keep a transaction context independent
	// of QueryContext. database/sql itself rolls back as soon as that context ends.
	c, err := capi2.NewConnector("")
	require.NoError(t, err)
	defer func() { require.NoError(t, c.Close()) }()
	direct, err := c.Connect(t.Context())
	require.NoError(t, err)
	defer func() { require.NoError(t, direct.Close()) }()
	pending, err := direct.(driver.QueryerContext).QueryContext(t.Context(), "SELECT 53::BIGINT", nil)
	require.NoError(t, err)
	_, err = direct.(driver.ConnBeginTx).BeginTx(t.Context(), driver.TxOptions{})
	require.ErrorContains(t, err, "result still open")
	dest := make([]driver.Value, 1)
	require.NoError(t, pending.Next(dest))
	require.Equal(t, int64(53), dest[0], "rejected BEGIN must preserve the existing result")
	require.NoError(t, pending.Close())
	ctx, cancel := context.WithCancel(t.Context())
	transaction, err := direct.(driver.ConnBeginTx).BeginTx(ctx, driver.TxOptions{})
	require.NoError(t, err)
	result, err := direct.(driver.QueryerContext).QueryContext(t.Context(), "SELECT i FROM range(200000000) t(i)", nil)
	require.NoError(t, err)
	cancel()
	require.ErrorIs(t, result.Close(), context.Canceled)
	err = transaction.Commit()
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, strings.Count(err.Error(), context.Canceled.Error()), "report the cancellation once: %v", err)
}

func TestRollbackWithUnreadRows(t *testing.T) {
	for _, raw := range []bool{false, true} {
		t.Run(fmt.Sprintf("raw=%t", raw), func(t *testing.T) {
			connector, err := capi2.NewConnector("")
			require.NoError(t, err)
			db := sql.OpenDB(connector)
			t.Cleanup(func() { require.NoError(t, db.Close()) })
			_, err = db.Exec("CREATE SEQUENCE rollback_effect")
			require.NoError(t, err)
			const query = "SELECT nextval('rollback_effect') FROM range(2000000)"
			if raw {
				direct, err := connector.Connect(t.Context())
				require.NoError(t, err)
				defer func() { require.NoError(t, direct.Close()) }()
				tx, err := direct.(driver.ConnBeginTx).BeginTx(t.Context(), driver.TxOptions{})
				require.NoError(t, err)
				rows, err := direct.(driver.QueryerContext).QueryContext(t.Context(), query, nil)
				require.NoError(t, err)
				require.NoError(t, rows.Next(make([]driver.Value, 1)))
				require.NoError(t, tx.Rollback())
				require.NoError(t, rows.Close())
			} else {
				tx, err := db.Begin()
				require.NoError(t, err)
				rows, err := tx.Query(query)
				require.NoError(t, err)
				require.True(t, rows.Next())
				require.NoError(t, tx.Rollback())
				require.NoError(t, rows.Close())
			}
			var value int64
			require.NoError(t, db.QueryRow("SELECT currval('rollback_effect')").Scan(&value))
			if raw {
				require.Less(t, value, int64(2000000), "raw Rollback abandons unread work")
			} else {
				require.Equal(t, int64(2000000), value, "database/sql closes and drains rows before driver Rollback")
			}
		})
	}
}

func TestTransactionStatementErrors(t *testing.T) {
	for _, test := range []struct {
		name     string
		sql      string
		read     string
		aborts   bool
		abandons bool
	}{
		{name: "parser", sql: "SELECT FROM", aborts: true},
		{name: "binder", sql: "SELECT missing_column", aborts: true},
		{name: "io", sql: "SELECT * FROM read_csv('missing-directory/missing.csv')", aborts: true},
		{name: "exec", sql: "SELECT CAST('bad' AS BIGINT)", aborts: true},
		{name: "next", sql: "SELECT CAST('bad' AS BIGINT)", read: "next", aborts: true},
		{name: "close", sql: "SELECT CAST('bad' AS BIGINT)", read: "close", aborts: true},
		{name: "multiple statements", sql: "SELECT 1; SELECT 2"},
		{name: "empty statement", sql: ""},
		{name: "invalid string", sql: "SELECT 1\x00"},
		{name: "unsupported type", sql: "SELECT 1::INTEGER", read: "next", abandons: true},
		{name: "canceled stream", sql: "SELECT i FROM range(2000000) t(i)", read: "cancel", abandons: true},
		{name: "cancellation during close", sql: "SELECT sum(i::HUGEINT * j::HUGEINT) FROM range(1000000) t(i), range(1000000) u(j)", read: "interrupt"},
	} {
		t.Run(test.name, func(t *testing.T) {
			db := openDB(t, "")
			db.SetMaxOpenConns(1)
			_, err := db.Exec("CREATE TABLE tx_probe(value BIGINT)")
			require.NoError(t, err)
			tx, err := db.BeginTx(t.Context(), nil)
			require.NoError(t, err)
			t.Cleanup(func() { _ = tx.Rollback() })
			_, err = tx.Exec("INSERT INTO tx_probe VALUES (73)")
			require.NoError(t, err)
			if test.read == "" {
				_, err = tx.Exec(test.sql)
			} else {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var rows *sql.Rows
				rows, err = tx.QueryContext(ctx, test.sql)
				require.NoError(t, err)
				switch test.read {
				case "next":
					require.False(t, rows.Next())
					err = rows.Err()
				case "close":
					err = rows.Close()
				case "cancel":
					require.True(t, rows.Next())
					cancel()
					_ = rows.Close()
					err = rows.Err()
				case "interrupt":
					timer := time.AfterFunc(20*time.Millisecond, cancel)
					defer timer.Stop()
					// Cancellation can precede native draining, and database/sql's
					// watcher may close the rows before this call does.
					err = errors.Join(rows.Close(), rows.Err())
					require.ErrorIs(t, err, context.Canceled)
				}
			}
			require.Error(t, err)
			statementErr := err
			err = tx.Commit()
			var count int64
			switch {
			case test.aborts:
				var native *capi2.Error
				require.ErrorAs(t, statementErr, &native)
				require.ErrorIs(t, err, native, "Commit must report the original native failure")
			case test.read == "interrupt":
				require.ErrorIs(t, err, context.Canceled)
				var native *capi2.Error
				if errors.As(statementErr, &native) {
					require.ErrorIs(t, err, native, "Commit must preserve a native drain failure when present")
				}
			case test.abandons:
				require.ErrorContains(t, err, statementErr.Error(), "Commit must report abandoned incomplete results")
				if test.read == "cancel" {
					var native *capi2.Error
					require.NotErrorAs(t, err, &native, "canceling idle rows must not start native draining")
				}
			default:
				require.NoError(t, err, "client-side errors must preserve the native transaction")
				count = 1
			}
			var got int64
			require.NoError(t, db.QueryRow("SELECT count(*) FROM tx_probe").Scan(&got))
			require.Equal(t, count, got)
		})
	}
}
