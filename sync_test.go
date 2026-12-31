package duckdb

import (
	"sync"
	"testing"
	"time"

	"golang.org/x/sync/errgroup"
)

const (
	syncTimeout   = 5 * time.Second
	absenceWindow = 10 * time.Millisecond
)

func requireRecv[T any](t *testing.T, ch <-chan T, msg string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(syncTimeout):
		t.Fatal(msg)
		var zero T
		return zero
	}
}

func requireNoRecv[T any](t *testing.T, ch <-chan T, msg string) {
	t.Helper()
	select {
	case <-ch:
		t.Fatal(msg)
	case <-time.After(absenceWindow):
	}
}

// A gate holds calls to pass until open releases them and all future calls.
type gate struct {
	entered chan struct{}
	release chan struct{}
	open    func()
}

func newGate(t *testing.T) *gate {
	t.Helper()
	release := make(chan struct{})
	g := &gate{
		entered: make(chan struct{}),
		release: release,
		open:    sync.OnceFunc(func() { close(release) }),
	}
	t.Cleanup(g.open)
	return g
}

func (g *gate) pass() {
	select {
	case g.entered <- struct{}{}:
		<-g.release
	case <-g.release:
	}
}

func (g *gate) await(t *testing.T, n int) {
	t.Helper()
	deadline := time.After(syncTimeout)
	for i := range n {
		select {
		case <-g.entered:
		case <-deadline:
			t.Fatalf("only %d of %d calls reached the gate", i, n)
		}
	}
}

// Register after patching hooks so even a failed assertion releases and joins
// the workers before the hooks are restored.
func (g *gate) workers(t *testing.T) *errgroup.Group {
	t.Helper()
	var group errgroup.Group
	t.Cleanup(func() {
		g.open()
		_ = group.Wait()
	})
	return &group
}
