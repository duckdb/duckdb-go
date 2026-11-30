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
	ctx      context.Context //nolint:containedctx // Query lifetime ends with the native result.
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

func (r *rows) Next(dest []driver.Value) error {
	if r.result == nil || r.complete {
		return cmp.Or(r.finish(nil), io.EOF)
	}
	if err := context.Cause(r.ctx); err != nil {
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
	r.complete = err == nil
	return changed, err
}

// Close completes unread work unless canceled. Native Result.Close alone aborts it.
func (r *rows) Close() error {
	var err error
	if r.result != nil && !r.complete {
		if err = context.Cause(r.ctx); err == nil {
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
		if canceled := context.Cause(r.ctx); canceled != nil && !errors.Is(cause, canceled) {
			cause = errors.Join(canceled, cause)
		}
	}
	// Join the interrupter before releasing its connection or allowing reuse.
	r.stop()
	r.err = errors.Join(cause, r.chunk.Close(), r.result.Close())
	r.chunk, r.result = nil, nil
	r.conn.release(r.err)
	return r.err
}
