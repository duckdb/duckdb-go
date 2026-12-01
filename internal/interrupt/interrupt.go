// Package interrupt cancels native DuckDB work when a Go context ends.
package interrupt

import (
	"context"
	"time"
)

// Start calls interrupt once ctx is done, then again every interval until the
// returned stop function is called. DuckDB clears a pending interrupt when it
// starts executing a statement, so a single interrupt sent just before is lost.
// Stopping waits for the loop to end, so no interrupt reaches a later statement
// or a closed connection. Call stop exactly once.
func Start(ctx context.Context, interval time.Duration, interrupt func()) func() {
	done := make(chan struct{})
	finished := make(chan struct{})
	stopAfter := context.AfterFunc(ctx, func() {
		defer close(finished)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			default:
				interrupt()
			}
			select {
			case <-done:
				return
			case <-ticker.C:
			}
		}
	})
	return func() {
		close(done)
		if !stopAfter() {
			<-finished
		}
	}
}
