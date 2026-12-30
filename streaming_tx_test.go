package duckdb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Commit and Rollback must end the transaction even if a streaming result is still open that
// database/sql does not close for them, such as rows queried through the sql.Conn of the
// transaction. DuckDB would otherwise reject the statement, and leave the transaction open.
func TestStreamingResultsOpenAtTxEnd(t *testing.T) {
	// setup returns a transaction with a pending insert, and open streaming rows of query
	// on the connection of that transaction.
	setup := func(t *testing.T, query string) (*sql.DB, *sql.Conn, *sql.Tx, *sql.Rows) {
		t.Helper()
		db := openDbWrapper(t, ``)
		t.Cleanup(func() { closeDbWrapper(t, db) })
		createTable(t, db, `CREATE TABLE t(i BIGINT)`)
		createTable(t, db, `CREATE SEQUENCE s`)
		c := openConnWrapper(t, db, context.Background())
		t.Cleanup(func() { closeConnWrapper(t, c) })

		tx, err := c.BeginTx(context.Background(), nil)
		require.NoError(t, err)
		_, err = tx.Exec(`INSERT INTO t VALUES (1)`)
		require.NoError(t, err)
		rows, err := c.QueryContext(WithStreamingResults(context.Background()), query)
		require.NoError(t, err)
		require.True(t, rows.Next())
		return db, c, tx, rows
	}
	// requireEnded checks that the rows report the end of the transaction, not the end of
	// the result, as they are not complete.
	requireEnded := func(t *testing.T, rows *sql.Rows) {
		t.Helper()
		for rows.Next() {
		}
		require.ErrorIs(t, rows.Err(), errStreamTxEnded)
		require.NoError(t, rows.Close())
	}
	// requireNextTx checks that the connection can run another transaction.
	requireNextTx := func(t *testing.T, c *sql.Conn) {
		t.Helper()
		tx, err := c.BeginTx(context.Background(), nil)
		require.NoError(t, err)
		_, err = tx.Exec(`INSERT INTO t VALUES (2)`)
		require.NoError(t, err)
		require.NoError(t, tx.Commit())
	}

	t.Run("Commit runs the rest", func(t *testing.T) {
		db, c, tx, rows := setup(t, `SELECT nextval('s') FROM range(100000) t(i)`)
		require.NoError(t, tx.Commit())
		require.Equal(t, int64(1), countTableRows(t, db))
		var v int64
		require.NoError(t, db.QueryRow(`SELECT nextval('s')`).Scan(&v))
		require.Equal(t, int64(100001), v)

		requireEnded(t, rows)
		requireNextTx(t, c)
		require.Equal(t, int64(2), countTableRows(t, db))
	})

	// Rows that were all fetched are complete, although they were still open at Commit.
	t.Run("Commit with no rows left", func(t *testing.T) {
		db, c, tx, rows := setup(t, `SELECT i FROM range(100) t(i)`)
		require.NoError(t, tx.Commit())

		n := 1
		for rows.Next() {
			n++
		}
		require.NoError(t, rows.Err())
		require.Equal(t, 100, n)
		require.NoError(t, rows.Close())
		requireNextTx(t, c)
		require.Equal(t, int64(2), countTableRows(t, db))
	})

	t.Run("Commit fails if the rest fails", func(t *testing.T) {
		db, c, tx, rows := setup(t, failPartWayQuery)
		err := tx.Commit()
		require.ErrorIs(t, err, errCommit)
		require.ErrorContains(t, err, "boom")
		require.Zero(t, countTableRows(t, db))

		for rows.Next() {
		}
		require.ErrorContains(t, rows.Err(), "boom")
		require.NoError(t, rows.Close())
		requireNextTx(t, c)
		require.Equal(t, int64(1), countTableRows(t, db))
	})

	t.Run("Rollback abandons the rest", func(t *testing.T) {
		db, c, tx, rows := setup(t, endlessQuery)
		require.NoError(t, tx.Rollback())
		require.Zero(t, countTableRows(t, db))

		requireEnded(t, rows)
		requireNextTx(t, c)
		require.Equal(t, int64(1), countTableRows(t, db))
	})
}

// countTableRows returns the number of rows in table t.
func countTableRows(t *testing.T, db *sql.DB) int64 {
	t.Helper()
	var n int64
	require.NoError(t, db.QueryRow(`SELECT count(*) FROM t`).Scan(&n))
	return n
}

// Canceling the transaction context must interrupt a streaming query that runs under a
// separate query context, both while it is fetched and while Close runs the rest of it.
func TestStreamingResultsTxCancelInterrupts(t *testing.T) {
	t.Run("in-flight Next", func(t *testing.T) {
		db := openDbWrapper(t, ``)
		defer closeDbWrapper(t, db)

		txCtx, cancel := context.WithCancel(context.Background())
		defer cancel()
		tx, err := db.BeginTx(txCtx, nil)
		require.NoError(t, err)
		rows, err := tx.QueryContext(WithStreamingResults(context.Background()), endlessCountQuery)
		require.NoError(t, err)

		time.AfterFunc(100*time.Millisecond, cancel)
		start := time.Now()
		require.False(t, rows.Next())
		require.ErrorIs(t, rows.Err(), context.Canceled)
		require.Less(t, time.Since(start), 10*time.Second)
		requireRolledBack(t, db, tx)
	})

	t.Run("close-time drain", func(t *testing.T) {
		db := openDbWrapper(t, ``)
		defer closeDbWrapper(t, db)

		txCtx, cancel := context.WithCancel(context.Background())
		defer cancel()
		tx, err := db.BeginTx(txCtx, nil)
		require.NoError(t, err)
		rows, err := tx.QueryContext(WithStreamingResults(context.Background()), endlessQuery)
		require.NoError(t, err)
		require.True(t, rows.Next())

		time.AfterFunc(100*time.Millisecond, cancel)
		start := time.Now()
		require.ErrorIs(t, rows.Close(), context.Canceled)
		require.Less(t, time.Since(start), 10*time.Second)
		requireRolledBack(t, db, tx)
	})

	t.Run("driver", func(t *testing.T) {
		db := openDbWrapper(t, ``)
		defer closeDbWrapper(t, db)
		c := openConnWrapper(t, db, context.Background())
		defer closeConnWrapper(t, c)

		for _, query := range []string{endlessCountQuery, endlessQuery} {
			require.NoError(t, c.Raw(func(driverConn any) error {
				conn := driverConn.(*Conn)
				txCtx, cancel := context.WithCancel(context.Background())
				defer cancel()
				tx, err := conn.BeginTx(txCtx, driver.TxOptions{})
				require.NoError(t, err)
				defer func() { require.NoError(t, tx.Rollback()) }()

				s, err := conn.PrepareContext(context.Background(), query)
				require.NoError(t, err)
				stmt := s.(*Stmt)
				defer func() { require.NoError(t, stmt.Close()) }()
				rows, err := stmt.QueryContext(WithStreamingResults(context.Background()), nil)
				require.NoError(t, err)

				time.AfterFunc(100*time.Millisecond, cancel)
				start := time.Now()
				dst := make([]driver.Value, 1)
				var closeErr error
				if err = rows.Next(dst); err == nil {
					// endlessQuery: the first row arrives, and Close runs the rest.
					closeErr = rows.Close()
				} else {
					closeErr = rows.Close()
					require.ErrorIs(t, err, context.Canceled)
				}
				require.ErrorIs(t, errors.Join(err, closeErr), context.Canceled)
				require.Less(t, time.Since(start), 10*time.Second)
				return nil
			}))
		}
	})
}

// requireRolledBack waits until database/sql has rolled back tx after its context was
// canceled, then checks that tx is done. tx must hold the only connection of db: a query on
// db can then run only once that rollback has released it.
func requireRolledBack(t *testing.T, db *sql.DB, tx *sql.Tx) {
	t.Helper()
	require.LessOrEqual(t, db.Stats().OpenConnections, 1, "tx must hold the only connection")
	db.SetMaxOpenConns(1)
	require.NoError(t, db.QueryRow(`SELECT 1`).Scan(new(int)))
	require.ErrorIs(t, tx.Commit(), sql.ErrTxDone)
}

// Canceling while Close runs the rest of a streaming query abandons its writes,
// so QueryRow.Scan and Commit must report the cancellation, not succeed.
func TestStreamingResultsCancelDuringDrainIsReported(t *testing.T) {
	const nextvalQuery = `SELECT nextval('s') FROM range(1000000000000) t(i)`

	t.Run("autocommit", func(t *testing.T) {
		db := openDbWrapper(t, ``)
		defer closeDbWrapper(t, db)
		createTable(t, db, `CREATE SEQUENCE s`)

		ctx, cancel := context.WithCancel(WithStreamingResults(context.Background()))
		defer cancel()
		time.AfterFunc(200*time.Millisecond, cancel)
		var v int64
		require.ErrorIs(t, db.QueryRowContext(ctx, nextvalQuery).Scan(&v), context.Canceled)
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

		ctx, cancel := context.WithCancel(WithStreamingResults(context.Background()))
		defer cancel()
		rows, err := tx.QueryContext(ctx, nextvalQuery)
		require.NoError(t, err)
		defer closeRowsWrapper(t, rows)
		require.True(t, rows.Next())
		// Start cancellation after the first row, so it interrupts Close's drain
		// rather than query setup or the first fetch on a slow runner.
		time.AfterFunc(200*time.Millisecond, cancel)
		require.ErrorIs(t, rows.Close(), context.Canceled)

		err = tx.Commit()
		require.ErrorIs(t, err, errCommit)
		require.ErrorIs(t, err, context.Canceled)
		require.Zero(t, countTableRows(t, db))
	})
}

// A failed fetch can abort the native transaction before Rows.Close is called.
// Commit must report that failure, not silently succeed after losing prior writes.
func TestStreamingResultsCanceledFetchMakesCommitFail(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)
	db.SetMaxOpenConns(1)
	createTable(t, db, `CREATE TABLE t(i BIGINT)`)
	createTable(t, db, `CREATE SEQUENCE s`)

	tx, err := db.Begin()
	require.NoError(t, err)
	_, err = tx.Exec(`INSERT INTO t VALUES (1)`)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(WithStreamingResults(context.Background()))
	defer cancel()
	// The aggregate cannot produce its first row before cancellation. nextval
	// gives the interrupted statement side effects, as in the close-time test.
	rows, err := tx.QueryContext(ctx, `SELECT sum(nextval('s')) FROM range(1000000000000)`)
	require.NoError(t, err)
	defer closeRowsWrapper(t, rows)
	time.AfterFunc(100*time.Millisecond, cancel)
	require.False(t, rows.Next())
	require.ErrorIs(t, rows.Err(), context.Canceled)
	require.NoError(t, rows.Close())
	err = tx.Commit()
	require.ErrorIs(t, err, errCommit)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, countTableRows(t, db))

	// The failure must not poison a subsequent transaction on the same connection.
	tx, err = db.Begin()
	require.NoError(t, err)
	_, err = tx.Exec(`INSERT INTO t VALUES (2)`)
	require.NoError(t, err)
	require.NoError(t, tx.Commit())
	require.Equal(t, int64(1), countTableRows(t, db))
}
