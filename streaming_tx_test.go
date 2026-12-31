package duckdb

import (
	"context"
	"database/sql"
	"database/sql/driver"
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
	// The aggregate reaches the UDF before producing a row. The plain query
	// reaches it while Close drains the rows left after the first Next.
	blocked := streamQuery(atStreamMiddle("probe_block()", "i"))
	for _, tc := range []struct {
		name, query string
		readFirst   bool
	}{
		{name: "Next", query: `SELECT sum(v) FROM (` + blocked + `) q(v)`},
		{name: "Close", query: blocked, readFirst: true},
	} {
		check := func(t *testing.T, p *interruptProbe, cancel context.CancelFunc, next func() (any, error), closeRows func() error) {
			t.Helper()
			if tc.readFirst {
				first, err := next()
				require.NoError(t, err)
				require.Equal(t, int64(0), first)
				require.ErrorIs(t, p.requireInterrupted(t, cancel, closeRows), context.Canceled)
			} else {
				var value any
				err := p.requireInterrupted(t, cancel, func() error {
					var err error
					value, err = next()
					return err
				})
				require.Nil(t, value)
				require.ErrorIs(t, err, context.Canceled)
				require.NoError(t, closeRows())
			}
		}

		t.Run("database/sql/"+tc.name, func(t *testing.T) {
			db := openOneByteBufferDB(t)
			db.SetMaxOpenConns(1)
			c := openConnWrapper(t, db, context.Background())
			defer func() { _ = c.Close() }()
			p := newInterruptProbe(t, c)
			require.NoError(t, c.Close())

			txCtx, cancel := context.WithCancel(context.Background())
			defer cancel()
			tx, err := db.BeginTx(txCtx, nil)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback() }()
			queryCtx := WithStreamingResults(context.Background())
			rows, err := tx.QueryContext(queryCtx, tc.query)
			require.NoError(t, err)
			defer closeRowsWrapper(t, rows)
			check(t, p, cancel, func() (any, error) {
				if !rows.Next() {
					return nil, rows.Err()
				}
				var value int64
				err := rows.Scan(&value)
				return value, err
			}, rows.Close)
			require.NoError(t, queryCtx.Err(), "only the transaction context was canceled")
			requireRolledBack(t, db, tx)
		})

		t.Run("driver/"+tc.name, func(t *testing.T) {
			c := openOneByteBufferConn(t)
			p := newInterruptProbe(t, c)
			require.NoError(t, c.Raw(func(driverConn any) error {
				conn := driverConn.(*Conn)
				txCtx, cancel := context.WithCancel(context.Background())
				defer cancel()
				tx, err := conn.BeginTx(txCtx, driver.TxOptions{})
				require.NoError(t, err)
				defer func() { require.NoError(t, tx.Rollback()) }()
				stmt, err := conn.PrepareContext(context.Background(), tc.query)
				require.NoError(t, err)
				defer func() { require.NoError(t, stmt.Close()) }()
				queryCtx := WithStreamingResults(context.Background())
				rows, err := stmt.(*Stmt).QueryContext(queryCtx, nil)
				require.NoError(t, err)
				defer func() { _ = rows.Close() }()
				requireStream(t, conn)
				check(t, p, cancel, func() (any, error) {
					values := make([]driver.Value, 1)
					err := rows.Next(values)
					return values[0], err
				}, rows.Close)
				require.NoError(t, queryCtx.Err(), "only the transaction context was canceled")
				return nil
			}))
		})
	}
}

// requireRolledBack waits until database/sql has rolled back tx after its context was
// canceled, then checks that tx is done. tx must hold the only connection of db: a query on
// db can then run only once that rollback has released it.
func requireRolledBack(t *testing.T, db *sql.DB, tx *sql.Tx) {
	t.Helper()
	require.LessOrEqual(t, db.Stats().OpenConnections, 1, "tx must hold the only connection")
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), syncTimeout)
	defer cancel()
	require.NoError(t, db.QueryRowContext(ctx, `SELECT 1`).Scan(new(int)))
	require.ErrorIs(t, tx.Commit(), sql.ErrTxDone)
}

// Canceling while Close runs the rest of a streaming query abandons its writes,
// so QueryRow.Scan and Commit must report the cancellation, not succeed.
func TestStreamingResultsCancelDuringDrainIsReported(t *testing.T) {
	query := streamQuery("nextval('s') + " + atStreamMiddle("probe_block()", "0"))
	t.Run("autocommit", func(t *testing.T) {
		c := openOneByteBufferConn(t)
		p := newInterruptProbe(t, c)
		_, err := c.ExecContext(context.Background(), `CREATE SEQUENCE s`)
		require.NoError(t, err)
		// QueryRow hides its first Next. Observe a successful native fetch so the
		// blocking callback cannot accidentally test cancellation of that first fetch.
		ctx, cancel := context.WithCancel(WithStreamingResults(context.Background()))
		defer cancel()
		spy := spyOnFetch(t)
		var first int64
		err = p.requireInterrupted(t, func() {
			require.Positive(t, spy.chunks, "Row.Scan must fetch its first row before cancellation during Close")
			cancel()
		}, func() error {
			return c.QueryRowContext(ctx, query).Scan(&first)
		})
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, int64(1), first)
	})

	t.Run("transaction", func(t *testing.T) {
		c := openOneByteBufferConn(t)
		p := newInterruptProbe(t, c)
		_, err := c.ExecContext(context.Background(), `CREATE TABLE t(i BIGINT); CREATE SEQUENCE s`)
		require.NoError(t, err)
		tx, err := c.BeginTx(context.Background(), nil)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback() }()
		_, err = tx.Exec(`INSERT INTO t VALUES (1)`)
		require.NoError(t, err)
		ctx, cancel := context.WithCancel(WithStreamingResults(context.Background()))
		defer cancel()
		rows, err := tx.QueryContext(ctx, query)
		require.NoError(t, err)
		defer closeRowsWrapper(t, rows)
		require.True(t, rows.Next())
		var first int64
		require.NoError(t, rows.Scan(&first))
		require.Equal(t, int64(1), first)
		require.ErrorIs(t, p.requireInterrupted(t, cancel, rows.Close), context.Canceled)
		err = tx.Commit()
		require.ErrorIs(t, err, errCommit)
		require.ErrorIs(t, err, context.Canceled)
		var count int64
		require.NoError(t, c.QueryRowContext(context.Background(), `SELECT count(*) FROM t`).Scan(&count))
		require.Zero(t, count)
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
