package duckdb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/duckdb/duckdb-go/v2/mapping"
)

// errDBClosedMsg is the text of database/sql's unexported errDBClosed.
const errDBClosedMsg = "sql: database is closed"

func TestConnector_Close(t *testing.T) {
	c := newConnectorWrapper(t, ``, nil)
	// Multiple close calls must not cause panics or errors.
	closeConnectorWrapper(t, c)
	closeConnectorWrapper(t, c)

	_, err := c.Connect(context.Background())
	require.ErrorIs(t, err, errClosedConnector)
}

// sql.DB calls Connector.Connect without holding its lock, so Close can run
// while new pool connections are being opened. Patches global hooks, so run serially.
func TestConnectorConcurrentConnectAndClose(t *testing.T) {
	const workers = 8
	db := sql.OpenDB(newConnectorWrapper(t, `?threads=1`, nil))
	t.Cleanup(func() { closeDbWrapper(t, db) })
	db.SetMaxOpenConns(workers)
	db.SetMaxIdleConns(0)
	ctx, cancel := context.WithTimeout(context.Background(), syncTimeout)
	defer cancel()

	g := newGate(t)
	finished := make(chan struct{}, workers)
	connect := mapping.Connect
	patchVar(t, &mapping.Connect, func(db mapping.Database, out *mapping.Connection) mapping.State {
		g.pass()
		state := connect(db, out)
		finished <- struct{}{}
		return state
	})

	// Even if Close races ahead, never free a database still in use by Connect.
	closing := make(chan struct{})
	closeDB := mapping.Close
	patchVar(t, &mapping.Close, func(db *mapping.Database) {
		close(closing)
		assert.Len(t, finished, workers, "Close reached DuckDB before all connects returned")
		for range workers {
			<-finished
		}
		closeDB(db)
	})

	group := g.workers(t)
	type result struct{ discard, close error }
	acquired := make(chan result, workers)
	for range workers {
		group.Go(func() error {
			conn, err := db.Conn(ctx)
			if err != nil {
				if errors.Is(err, errClosedConnector) || err.Error() == errDBClosedMsg {
					return nil
				}
				return err
			}
			discard := conn.Raw(func(any) error { return driver.ErrBadConn })
			acquired <- result{discard, conn.Close()}
			return nil
		})
	}
	g.await(t, workers)
	group.Go(db.Close)

	// All pool slots are occupied. This request can only fail with errDBClosed
	// once DB.Close has shut the pool while the native connects are in flight.
	_, err := db.Conn(ctx)
	require.EqualError(t, err, errDBClosedMsg)
	requireNoRecv(t, closing, "Close reached DuckDB during Connect")
	g.open()
	require.NoError(t, group.Wait())
	requireRecv(t, closing, "Close never reached DuckDB")

	close(acquired)
	require.NotEmpty(t, acquired)
	for r := range acquired {
		require.ErrorIs(t, r.discard, driver.ErrBadConn)
		// Raw has already discarded and closed the bad connection.
		require.ErrorIs(t, r.close, sql.ErrConnDone)
	}
	_, err = db.Conn(context.Background())
	require.EqualError(t, err, errDBClosedMsg)
}

// This test patches package-level mapping hooks and must not run in parallel.
func TestConnectorCloseWaitsForConnect(t *testing.T) {
	c := newConnectorWrapper(t, ``, nil)
	t.Cleanup(func() { closeConnectorWrapper(t, c) })

	// The stub never touches the database, so a broken Close cannot cause a use-after-free.
	g := newGate(t)
	patchVar(t, &mapping.Connect, func(mapping.Database, *mapping.Connection) mapping.State {
		g.pass()
		return mapping.StateError
	})

	group := g.workers(t)
	group.Go(func() error {
		_, err := c.Connect(context.Background())
		assert.ErrorIs(t, err, errConnect)
		return nil
	})
	g.await(t, 1)
	closed := closeConnectorAsync(t, group, c)
	requireNoRecv(t, closed, "Close returned while Connect was using the database")
	g.open()
	require.NoError(t, group.Wait())
}

func TestConnectorCloseDuringConnInit(t *testing.T) {
	g := newGate(t)
	c := newConnectorWrapper(t, ``, func(driver.ExecerContext) error {
		g.pass()
		return nil
	})
	t.Cleanup(func() { closeConnectorWrapper(t, c) })

	var conn driver.Conn
	t.Cleanup(func() {
		if conn != nil {
			closeDriverConnWrapper(t, &conn)
		}
	})
	group := g.workers(t)
	group.Go(func() error {
		var err error
		conn, err = c.Connect(context.Background())
		return err
	})
	g.await(t, 1)

	// Close must not wait for the initializer, which runs user code.
	requireRecv(t, closeConnectorAsync(t, group, c), "Close blocked on the connection initializer")
	g.open()
	require.NoError(t, group.Wait())

	// The connection outlives the closed connector.
	queryer := conn.(driver.QueryerContext)
	rows, err := queryer.QueryContext(context.Background(), `SELECT 42`, nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, rows.Close()) }()
	values := make([]driver.Value, 1)
	require.NoError(t, rows.Next(values))
	require.Equal(t, int32(42), values[0])
}

func closeConnectorAsync(t *testing.T, group *errgroup.Group, c *Connector) <-chan struct{} {
	t.Helper()
	started := make(chan struct{})
	closed := make(chan struct{})
	group.Go(func() error {
		defer close(closed)
		close(started)
		return c.Close()
	})
	// Start the observation window only once the Close worker is running.
	requireRecv(t, started, "Close worker did not start")
	return closed
}
