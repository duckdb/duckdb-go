package capi2_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/duckdb/duckdb-go/v2/experimental/capi2"
)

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
	require.Error(t, err)
	require.Nil(t, other)
	// Connector.Close rejects new connections but retains its instance for both
	// existing connections. Failed repeated opens must not weaken conflict checks.
	require.NoError(t, c.Close())
	_, err = c.Connect(ctx)
	require.ErrorContains(t, err, "closed Connector")
	require.NoError(t, second.QueryRowContext(ctx, "SELECT value + 2 FROM probe").Scan(&value))
	require.Equal(t, int64(75), value)
	other, err = capi2.NewConnector(path)
	require.Error(t, err)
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
	for _, operation := range []string{"BEGIN", "BEGIN_JSON", "INSERT"} {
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
				if operation == "BEGIN_JSON" {
					_, err = direct.(driver.ExecerContext).ExecContext(t.Context(), "SET errors_as_json = true", nil)
					require.NoError(t, err)
				}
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
	// database/sql may close canceled rows concurrently, so observe Rows.Err.
	_ = rows.Close()
	require.ErrorIs(t, rows.Err(), context.Canceled)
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
	require.ErrorIs(t, rows.Close(), context.Canceled)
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
	require.Error(t, transaction.Commit())
}
