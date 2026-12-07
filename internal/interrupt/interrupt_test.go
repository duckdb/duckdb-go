package interrupt_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/duckdb/duckdb-go/v2/internal/interrupt"
)

func TestStartInterruptsOnlyAfterCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var calls atomic.Int32
	stop := interrupt.Start(ctx, time.Millisecond, func() { calls.Add(1) })
	time.Sleep(20 * time.Millisecond)
	require.Zero(t, calls.Load(), "no interrupt before cancellation")
	cancel()
	// A single interrupt can be lost when a statement starts, so it repeats.
	require.Eventually(t, func() bool { return calls.Load() >= 3 }, time.Second, time.Millisecond)
	stop()
	stopped := calls.Load()
	time.Sleep(20 * time.Millisecond)
	require.Equal(t, stopped, calls.Load(), "no interrupt after stop")
	// Stopping before cancellation never starts the loop.
	stop = interrupt.Start(context.Background(), time.Millisecond, func() { t.Error("interrupted") })
	stop()
}

func TestStopWaitsForInterrupt(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	stop := interrupt.Start(ctx, time.Millisecond, func() {
		if calls.Add(1) == 1 {
			close(entered)
			<-release
		}
	})
	<-entered
	stopped := make(chan struct{})
	go func() {
		stop()
		close(stopped)
	}()
	select {
	case <-stopped:
		t.Fatal("stop returned while an interrupt was still running")
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	<-stopped
	// The loop may interrupt again before it sees stop, but never after stop returns.
	final := calls.Load()
	time.Sleep(20 * time.Millisecond)
	require.Equal(t, final, calls.Load(), "no interrupt after stop returned")
}

func TestInterruptBacksOff(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	var calls atomic.Int32
	stop := interrupt.Start(ctx, time.Millisecond, func() { calls.Add(1) })
	defer stop()
	cancel()
	require.Eventually(t, func() bool { return calls.Load() >= 3 }, time.Second, time.Millisecond)
	start := calls.Load()
	time.Sleep(200 * time.Millisecond)
	require.Less(t, calls.Load()-start, int32(30), "an idle canceled result must not interrupt every millisecond")
}
