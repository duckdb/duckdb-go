package capi2

import (
	"context"
	"database/sql/driver"
	"errors"

	"github.com/duckdb/duckdb-go/v2/internal/capi2"
)

type transaction struct {
	conn *conn
	ctx  context.Context //nolint:containedctx // Transaction cancellation must reach streaming queries.
	err  error
}

func (c *conn) Begin() (driver.Tx, error) { return c.BeginTx(context.Background(), driver.TxOptions{}) }

func (c *conn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if opts.Isolation != 0 || opts.ReadOnly {
		return nil, errors.New("capi2: transaction options are not implemented")
	}
	if c.tx != nil {
		return nil, errors.New("capi2: transaction already active")
	}
	if c.active != nil {
		return nil, errors.New("capi2: result still open")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, err := c.ExecContext(ctx, "BEGIN TRANSACTION", nil); err != nil {
		// BEGIN can fail after opening or aborting a native transaction. Its
		// interrupter has stopped; clean the connection using an uncanceled call.
		if _, rollbackErr := c.ExecContext(context.WithoutCancel(ctx), "ROLLBACK", nil); rollbackErr != nil {
			var native *capi2.Error
			if !errors.As(rollbackErr, &native) || native.Code != capi2.DatabaseTransaction ||
				native.Message != "TransactionContext Error: cannot rollback - no transaction is active" {
				return nil, errors.Join(err, rollbackErr, c.Close(), driver.ErrBadConn)
			}
		}
		return nil, err
	}
	c.tx = &transaction{conn: c, ctx: ctx}
	return c.tx, nil
}

func (t *transaction) Commit() error   { return t.end(true) }
func (t *transaction) Rollback() error { return t.end(false) }

func (t *transaction) end(commit bool) error {
	if t.conn.tx != t {
		return errors.New("capi2: transaction already ended")
	}
	if t.conn.active != nil {
		_ = t.conn.active.finish(commit)
	}
	if commit && t.ctx.Err() != nil {
		t.err = errors.Join(t.err, t.ctx.Err())
	}
	sql := "ROLLBACK"
	if commit && t.err == nil {
		sql = "COMMIT"
	}
	t.conn.tx = nil
	_, err := t.conn.ExecContext(context.Background(), sql, nil)
	if commit {
		return errors.Join(t.err, err)
	}
	return err
}
