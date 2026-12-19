// Package interrupt cancels native DuckDB work when a Go context ends.
package interrupt

import (
	"context"
	"time"
)

// Start calls interrupt once ctx is done, then repeats until stopped. The first
// four calls use interval; later calls back off exponentially to max(interval,
// 100ms). DuckDB clears a pending interrupt when it starts
// executing a statement, so a single interrupt sent just before is lost.
// Stopping waits for the loop to end, so no interrupt reaches a later statement
// or a closed connection. Call stop exactly once.
func Start(ctx context.Context, interval time.Duration, interrupt func()) func() {
	done := make(chan struct{})
	finished := make(chan struct{})
	stopAfter := context.AfterFunc(ctx, func() {
		defer close(finished)
		delay, maxDelay := interval, max(interval, 100*time.Millisecond)
		timer := time.NewTimer(delay)
		defer timer.Stop()
		for attempt := 0; ; attempt++ {
			select {
			case <-done:
				return
			default:
				interrupt()
			}
			if attempt >= 3 && delay < maxDelay {
				delay = min(2*delay, maxDelay)
			}
			timer.Reset(delay)
			select {
			case <-done:
				return
			case <-timer.C:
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
