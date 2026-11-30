package capi2

import (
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

func (r *rows) canceled() error {
	if err := r.ctx.Err(); err != nil {
		return err
	}
	if r.conn.tx != nil {
		return r.conn.tx.ctx.Err()
	}
	return nil
}

func (r *rows) Next(dest []driver.Value) error {
	if r.result == nil || r.complete {
		if err := r.finish(false); err != nil {
			return err
		}
		return io.EOF
	}
	if err := r.canceled(); err != nil {
		r.err = err
		return r.finish(false)
	}
	for r.chunk == nil || r.offset == r.size {
		r.err = r.fetch()
		if r.err != nil || r.complete {
			if closeErr := r.finish(false); closeErr != nil {
				return closeErr
			}
			return io.EOF
		}
	}
	for column := range dest {
		value, err := r.chunk.Value(uint64(column), r.offset)
		if err != nil {
			r.err = err
			return r.finish(false)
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

// Close finishes unread work, unless canceled. Native Result.Close alone aborts it.
func (r *rows) Close() error { return r.finish(true) }

func (r *rows) finish(drain bool) error {
	if r.result == nil {
		return r.err
	}
	if r.err == nil && drain && !r.complete {
		if r.err = r.canceled(); r.err == nil {
			_, r.err = r.result.Drain()
			r.complete = r.err == nil
		}
	}
	// A successful drain or end-of-stream is authoritative. Only failed or
	// abandoned work becomes a cancellation error, never a completed write.
	if !r.complete || r.err != nil {
		if err := r.canceled(); err != nil && !errors.Is(r.err, err) {
			r.err = errors.Join(err, r.err)
		}
	}
	// Join the interrupter before releasing its connection or allowing reuse.
	r.stop()
	r.err = errors.Join(r.err, r.chunk.Close(), r.result.Close())
	r.chunk = nil
	r.result = nil
	r.conn.active = nil
	if r.conn.tx != nil {
		r.conn.tx.err = errors.Join(r.conn.tx.err, r.err)
	}
	return r.err
}
