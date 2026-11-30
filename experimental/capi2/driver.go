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
)

var defaultEnvironment = sync.OnceValues(capi2.NewEnvironment)

// Error carries a C API v2 error code and a copied native message.
type Error = capi2.Error

// Connector owns one instance shared by all its connections. Independent
// Connectors opening the same live file fail rather than sharing an instance.
// Close the Connector unless ownership is passed to sql.OpenDB.
type Connector struct {
	mu       sync.Mutex
	instance *capi2.Instance
	closed   bool
	refs     int
}

// NewConnector opens a file, or a private in-memory database for ""/":memory:".
// Paths are passed literally, not parsed as DSNs. Configuration is not exposed.
// Concurrent v1/v2 access to the same live file is unsupported.
func NewConnector(path string) (*Connector, error) {
	env, err := defaultEnvironment()
	if err != nil {
		return nil, err
	}
	instance, err := env.NewInstance(nil)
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
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, errors.New("capi2: closed Connector")
	}
	native, err := c.instance.Connect()
	if err != nil {
		return nil, err
	}
	c.refs++
	return &conn{native: native, owner: c}, nil
}

func (c *Connector) Close() error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	if c.refs == 0 {
		return c.instance.Close()
	}
	return nil
}

func (*Connector) Driver() driver.Driver { return connectorDriver{} }

type connectorDriver struct{}

func (connectorDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("capi2: use NewConnector and sql.OpenDB")
}

type conn struct {
	native *capi2.Connection
	owner  *Connector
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
		c.active.err = errors.New("capi2: connection closed before result completed")
		err = c.active.finish(false)
	}
	err = errors.Join(err, c.native.Close())
	c.native = nil
	c.owner.mu.Lock()
	defer c.owner.mu.Unlock()
	c.owner.refs--
	if c.owner.closed && c.owner.refs == 0 {
		err = errors.Join(err, c.owner.instance.Close())
	}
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
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Keep transaction cancellation attached until the streaming result ends.
	if c.tx != nil && c.tx.ctx.Err() != nil {
		return nil, c.tx.ctx.Err()
	}
	ctx, cancel := context.WithCancel(ctx)
	stopTx := func() bool { return true }
	if c.tx != nil {
		stopTx = context.AfterFunc(c.tx.ctx, cancel) //nolint:contextcheck // The transaction independently cancels this query.
		if c.tx.ctx.Err() != nil {
			cancel()
		}
	}
	interrupted := make(chan struct{})
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(interrupted)
		// Starting an autocommit transaction can clear an earlier interrupt.
		// Reassert until stopped, including while a streaming result is fetched.
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			default:
				_ = c.native.Interrupt()
			}
			select {
			case <-done:
				return
			case <-ticker.C:
			}
		}
	})
	r := &rows{conn: c, ctx: ctx, stop: func() {
		close(done)
		if !stop() {
			<-interrupted
		}
		stopTx()
		cancel()
	}}
	var err error
	r.result, err = c.native.Query(sql)
	if err != nil {
		err = errors.Join(r.canceled(), err, r.result.Close())
		r.stop()
		return nil, err
	}
	c.active = r
	return r, nil
}

func (c *conn) ExecContext(ctx context.Context, sql string, args []driver.NamedValue) (driver.Result, error) {
	r, err := c.query(ctx, sql, args)
	if err != nil {
		return nil, err
	}
	changed, err := r.result.Drain()
	r.err, r.complete = err, err == nil
	if err = r.finish(false); err != nil {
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
		r.err = err
		return nil, r.finish(false)
	}
	return r, nil
}
