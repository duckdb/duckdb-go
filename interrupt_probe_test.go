package duckdb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/duckdb/duckdb-go/v2/mapping"
)

// Four standard DuckDB vectors. With a one-byte buffer the first fetch
// finishes before the middle row, which starts the third vector.
const streamRowCount = 8192

func streamQuery(expr string) string {
	return fmt.Sprintf("SELECT %s FROM range(%d) t(i)", expr, streamRowCount)
}

func atStreamMiddle(expr, otherwise string) string {
	return fmt.Sprintf("CASE WHEN i = %d THEN %s ELSE %s END", streamRowCount/2, expr, otherwise)
}

// A single thread and a one-byte read-ahead buffer let small results span
// multiple fetches. The buffer setting is local to each connection.
func newOneByteBufferConnector(t *testing.T) *Connector {
	t.Helper()
	return newConnectorWrapper(t, `?threads=1`, func(c driver.ExecerContext) error {
		_, err := c.ExecContext(context.Background(), `SET streaming_buffer_size = '1B'`, nil)
		return err
	})
}

func openOneByteBufferDB(t *testing.T) *sql.DB {
	t.Helper()
	db := sql.OpenDB(newOneByteBufferConnector(t))
	t.Cleanup(func() { closeDbWrapper(t, db) })
	return db
}

func openOneByteBufferConn(t *testing.T) *sql.Conn {
	t.Helper()
	c := openConnWrapper(t, openOneByteBufferDB(t), context.Background())
	t.Cleanup(func() { closeConnWrapper(t, c) })
	return c
}

// requireStream also stops a leaked interrupter before the test restores
// mapping.Interrupt. Capture it now, while the result still owns the connection.
func requireStream(t *testing.T, conn *Conn) {
	t.Helper()
	// A fatal assertion in Conn.Raw could block on the still-open sql.Rows.
	if conn.stream == nil || conn.stream.stopInterrupt == nil {
		t.Error("the native query must have a streaming interrupter")
		return
	}
	t.Cleanup(conn.stream.stopInterrupt)
}

type fetchSpy struct {
	chunks, firstSize int
	before, after     func()
}

// spyOnFetch counts nonempty native chunks and records the first chunk's
// size before the driver can consume it. The hooks bracket the native call.
func spyOnFetch(t *testing.T) *fetchSpy {
	t.Helper()
	spy := &fetchSpy{}
	fetch := mapping.FetchChunk
	patchVar(t, &mapping.FetchChunk, func(res mapping.Result) mapping.DataChunk {
		if spy.before != nil {
			spy.before()
		}
		chunk := fetch(res)
		if spy.after != nil {
			spy.after()
		}
		if chunk.Ptr != nil {
			if spy.chunks == 0 {
				spy.firstSize = int(mapping.DataChunkGetSize(chunk))
			}
			spy.chunks++
		}
		return chunk
	})
	return spy
}

// interruptProbe blocks a native query inside probe_block() during cancellation.
// It observes interrupts even if DuckDB clears them before the UDF returns.
// The mapping hook is global, so tests using the probe must run serially.
type interruptProbe struct {
	active atomic.Pointer[probeRun]
}

type probeRun struct {
	gate        *gate
	interrupted chan struct{}
}

func newInterruptProbe(t *testing.T, c *sql.Conn) *interruptProbe {
	t.Helper()
	p := &interruptProbe{}
	require.NoError(t, RegisterScalarUDF(c, "probe_block", p))
	interrupt := mapping.Interrupt
	patchVar(t, &mapping.Interrupt, func(conn mapping.Connection) {
		// Attribute the call to the run that saw it start, but only acknowledge
		// it once DuckDB has received the interrupt.
		run := p.active.Load()
		interrupt(conn)
		if run != nil {
			select {
			case run.interrupted <- struct{}{}:
			default:
			}
		}
	})
	return p
}

func (*interruptProbe) Config() ScalarFuncConfig {
	out, _ := NewTypeInfo(TYPE_BIGINT)
	return ScalarFuncConfig{ResultTypeInfo: out, Volatile: true}
}

func (p *interruptProbe) Executor() ScalarFuncExecutor {
	return ScalarFuncExecutor{RowExecutor: func([]driver.Value) (any, error) {
		if run := p.active.Load(); run != nil {
			run.gate.pass()
		}
		return int64(42), nil
	}}
}

// requireInterrupted cancels while exec is in the UDF and returns exec's error.
func (p *interruptProbe) requireInterrupted(t *testing.T, cancel context.CancelFunc, exec func() error) error {
	t.Helper()
	return p.run(t, cancel, exec, func(interrupted <-chan struct{}) {
		t.Helper()
		requireRecv(t, interrupted, "cancellation did not interrupt native execution")
	})
}

// requireNotInterrupted checks that canceling a finished query leaves exec alone.
func (p *interruptProbe) requireNotInterrupted(t *testing.T, cancel context.CancelFunc, exec func() error) {
	t.Helper()
	err := p.run(t, cancel, exec, func(interrupted <-chan struct{}) {
		t.Helper()
		// A stale interrupter calls Interrupt immediately on cancellation.
		requireNoRecv(t, interrupted, "a finished query interrupted the in-flight query")
	})
	require.NoError(t, err)
}

func (p *interruptProbe) run(t *testing.T, cancel context.CancelFunc, exec func() error, check func(<-chan struct{})) error {
	t.Helper()
	g := newGate(t)
	run := &probeRun{gate: g, interrupted: make(chan struct{}, 1)}
	p.active.Store(run)

	done := make(chan struct{})
	var err error
	go func() {
		defer close(done)
		err = exec()
	}()
	// Join here, before the caller's deferred rows.Close or Raw callback
	// can reclaim the connection, even if an assertion fails.
	defer func() {
		g.open()
		<-done
		p.active.Store(nil)
	}()

	select {
	case <-g.entered:
	case <-done:
		t.Fatalf("query ended before reaching its UDF: %v", err)
	case <-time.After(syncTimeout):
		t.Fatal("query did not reach its UDF")
	}
	cancel()
	check(run.interrupted)
	g.open()
	requireRecv(t, done, "query did not return after releasing its UDF")
	return err
}
