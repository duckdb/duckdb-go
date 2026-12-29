package capi2

import (
	"cmp"
	"context"
	"database/sql/driver"
	"errors"
	"io"

	"github.com/duckdb/duckdb-go/v2/internal/capi2"
)

type rows struct {
	conn     *conn
	ctx      context.Context //nolint:containedctx // Original query context, before cancellation is linked.
	txCtx    context.Context //nolint:containedctx // Original transaction context, if any.
	cancel   func()          // Cancels native work without canceling either original context.
	stop     func()
	result   *capi2.Result
	chunk    *capi2.Chunk
	columns  []string
	offset   uint64
	size     uint64
	complete bool
	err      error
}

func (r *rows) Columns() []string { return r.columns }

// contextError checks cancellation at its sources. The context used to interrupt
// native work may still be awaiting propagation, or report Canceled for a linked
// transaction deadline. Neither should affect cancellation checks or errors.
func (r *rows) contextError(err error) error {
	err = joinContextError(r.ctx, err)
	if r.txCtx != nil {
		err = joinContextError(r.txCtx, err)
	}
	return err
}

func (r *rows) Next(dest []driver.Value) error {
	if r.result == nil || r.complete {
		return cmp.Or(r.finish(nil), io.EOF)
	}
	if err := r.contextError(nil); err != nil {
		return r.finish(err)
	}
	for r.chunk == nil || r.offset == r.size {
		if err := r.fetch(); err != nil || r.complete {
			return cmp.Or(r.finish(err), io.EOF)
		}
	}
	for column := range dest {
		value, err := r.chunk.Value(uint64(column), r.offset)
		if err != nil {
			return r.finish(err)
		}
		dest[column] = value
	}
	r.offset++
	return nil
}

// fetch retains the next chunk both for deferred schema discovery and Next.
func (r *rows) fetch() error {
	if err := r.chunk.Close(); err != nil {
		return err
	}
	var err error
	r.chunk, err = r.result.Fetch()
	if err != nil {
		r.conn.recordExecutionError(r.contextError(err))
		return err
	}
	r.offset, r.size = 0, 0
	if r.chunk == nil {
		r.complete = true
		return nil
	}
	r.size, err = r.chunk.Size()
	return err
}

// drain completes the statement, so its side effects and errors are not lost.
func (r *rows) drain() (uint64, error) {
	changed, err := r.result.Drain()
	r.conn.recordExecutionError(r.contextError(err))
	r.complete = err == nil
	return changed, err
}

// Close completes unread work unless canceled. Native Result.Close alone aborts it.
func (r *rows) Close() error {
	var err error
	if r.result != nil && !r.complete {
		if err = r.contextError(nil); err == nil {
			_, err = r.drain()
		}
	}
	return r.finish(err)
}

// finish releases the query and returns its final error: cause, if any, joined
// with a cancellation that explains failed or abandoned work. A completed stream
// or drain is authoritative, so cancellation never fails a completed write.
func (r *rows) finish(cause error) error {
	if r.result == nil {
		return r.err
	}
	if !r.complete || cause != nil {
		cause = r.contextError(cause)
	}
	if !r.complete {
		// Result destruction waits for active workers. Keep interrupting until
		// they exit, including when Rollback or connection Close abandons work
		// whose original contexts are still live.
		r.cancel()
	}
	r.err = errors.Join(cause, r.chunk.Close(), r.result.Close())
	// Join the interrupter after native cleanup, before releasing the connection
	// for reuse or destruction.
	r.stop()
	if t := r.conn.tx; t != nil && !r.complete && t.err == nil {
		// Destroying an unfinished statement that may write invalidates the
		// native transaction without returning an error. The API does not expose
		// the read-only property, so conservatively record every abandonment.
		t.err = cmp.Or(r.err, errors.New("capi2: transaction result abandoned before completion"))
	}
	r.chunk, r.result = nil, nil
	r.conn.active = nil
	return r.err
}
