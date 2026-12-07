// Package capi2 implements a small, opt-in database/sql driver using C API v2.
// Use sql.OpenDB with NewConnector. There is no global driver registration.
// This experiment supports unparameterized SQL and BIGINT/VARCHAR/NULL results.
package capi2

import (
	"context"
	"database/sql/driver"
	"errors"
	"sync"
	"time"

	"github.com/duckdb/duckdb-go/v2/internal/capi2"
	"github.com/duckdb/duckdb-go/v2/internal/interrupt"
)

var defaultEnvironment = sync.OnceValues(capi2.NewEnvironment)

// Start with rapid interrupts so cancellation survives statement startup. The
// shared interrupter backs off if a canceled result remains open.
const interruptInterval = time.Millisecond

// Error carries a C API v2 error code and a copied native message.
type Error = capi2.Error

// Connector owns one instance shared by all its connections. Independent
// Connectors opening the same live file fail rather than sharing an instance.
// Close the Connector unless ownership is passed to sql.OpenDB.
type Connector struct {
	mu       sync.Mutex
	instance *capi2.Instance
}

// NewConnector opens a file, or a private in-memory database for ""/":memory:".
// Paths are passed literally, not parsed as DSNs. Configuration is not exposed.
// Concurrent v1/v2 access to the same live file is unsupported.
func NewConnector(path string) (*Connector, error) {
	env, err := defaultEnvironment()
	if err != nil {
		return nil, err
	}
	instance, err := env.NewInstance()
	if err != nil {
		return nil, err
	}
	if path == "" {
		path = ":memory:"
	}
	if err = instance.Attach(path); err != nil {
		return nil, errors.Join(err, instance.Close())
	}
	return &Connector{instance: instance}, nil
}

func (c *Connector) Connect(ctx context.Context) (driver.Conn, error) {
	if c == nil {
		return nil, errors.New("capi2: nil Connector")
	}
	if err := joinContextError(ctx, nil); err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	native, err := c.instance.Connect()
	if err != nil {
		return nil, err
	}
	return &conn{native: native}, nil
}

func (c *Connector) Close() error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.instance.Close()
}

func (*Connector) Driver() driver.Driver { return connectorDriver{} }

type connectorDriver struct{}

func (connectorDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("capi2: use NewConnector and sql.OpenDB")
}

type conn struct {
	native *capi2.Connection
	active *rows
	tx     *transaction
}

func (*conn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("capi2: prepared statements are not implemented")
}

func (c *conn) Close() error {
	if c.native == nil {
		return nil
	}
	var err error
	if c.active != nil {
		err = c.active.finish(errors.New("capi2: connection closed before result completed"))
	}
	err = errors.Join(err, c.native.Close())
	c.native = nil
	return err
}

func (c *conn) query(ctx context.Context, sql string, args []driver.NamedValue) (*rows, error) {
	if c.native == nil {
		return nil, errors.New("capi2: closed connection")
	}
	if c.active != nil {
		return nil, errors.New("capi2: result still open")
	}
	if len(args) != 0 {
		return nil, errors.New("capi2: parameters are not implemented")
	}
	if err := joinContextError(ctx, nil); err != nil {
		return nil, err
	}
	if c.tx != nil {
		if err := joinContextError(c.tx.ctx, nil); err != nil { //nolint:contextcheck // The transaction context is an independent cancellation source.
			return nil, err
		}
	}
	interruptCtx, unlinkTx := c.withTx(ctx)
	stopInterrupt := interrupt.Start(interruptCtx, interruptInterval, func() { _ = c.native.Interrupt() })
	r := &rows{conn: c, ctx: ctx, cancel: unlinkTx, stop: func() {
		stopInterrupt()
		unlinkTx()
	}}
	if c.tx != nil {
		r.txCtx = c.tx.ctx
	}
	var err error
	r.result, err = c.native.Query(sql)
	if err != nil {
		err = r.contextError(err)
		c.recordExecutionError(err)
		r.stop()
		return nil, err
	}
	c.active = r
	return r, nil
}

// joinContextError preserves both the standard cancellation error and a custom
// cause without adding either twice as a failure passes through cleanup.
func joinContextError(ctx context.Context, err error) error {
	if canceled := ctx.Err(); canceled != nil {
		if !errors.Is(err, canceled) {
			err = errors.Join(err, canceled)
		}
		if cause := context.Cause(ctx); !errors.Is(err, cause) {
			err = errors.Join(err, cause)
		}
	}
	return err
}

// withTx returns ctx, also canceled with the cause of the transaction's context,
// and the function that ends the link. A streaming result keeps the link until
// it ends, so canceling the transaction interrupts it.
func (c *conn) withTx(ctx context.Context) (context.Context, func()) {
	ctx, cancel := context.WithCancelCause(ctx)
	unlink := func() bool { return true }
	if c.tx != nil {
		txCtx := c.tx.ctx
		unlink = context.AfterFunc(txCtx, func() { cancel(context.Cause(txCtx)) })
	}
	return ctx, func() {
		unlink()
		cancel(nil)
	}
}

// recordExecutionError remembers native Query, Fetch, and Drain failures. At the
// pinned engine version these abort the transaction. Abandoning an incomplete
// result is recorded separately, since destroying it may also abort a write.
func (c *conn) recordExecutionError(err error) {
	var native *capi2.Error
	if c.tx != nil && errors.As(err, &native) {
		c.tx.err = errors.Join(c.tx.err, err)
	}
}

func (c *conn) ExecContext(ctx context.Context, sql string, args []driver.NamedValue) (driver.Result, error) {
	r, err := c.query(ctx, sql, args)
	if err != nil {
		return nil, err
	}
	changed, err := r.drain()
	if err = r.finish(err); err != nil {
		return nil, err
	}
	return driver.RowsAffected(changed), nil
}

func (c *conn) QueryContext(ctx context.Context, sql string, args []driver.NamedValue) (driver.Rows, error) {
	r, err := c.query(ctx, sql, args)
	if err != nil {
		return nil, err
	}
	r.columns, err = r.result.Columns()
	var native *capi2.Error
	if errors.As(err, &native) && native.Code == capi2.MetadataDeferred {
		// Expanding statements bind their output schema during execution. Keep
		// the first chunk for Next rather than discarding it to obtain metadata.
		if err = r.fetch(); err == nil {
			r.columns, err = r.result.Columns()
		}
	}
	if err != nil {
		return nil, r.finish(err)
	}
	return r, nil
}
