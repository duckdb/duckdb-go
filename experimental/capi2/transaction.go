package capi2

import (
	"context"
	"database/sql/driver"
	"errors"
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
	if err := joinContextError(ctx, nil); err != nil {
		return nil, err
	}
	// BEGIN does not block, and interrupting it could leave a native transaction
	// open or aborted. Run it to completion, then honor cancellation.
	if _, err := c.ExecContext(context.WithoutCancel(ctx), "BEGIN TRANSACTION", nil); err != nil {
		return nil, err
	}
	if err := joinContextError(ctx, nil); err != nil {
		if _, rollbackErr := c.ExecContext(context.WithoutCancel(ctx), "ROLLBACK", nil); rollbackErr != nil {
			return nil, errors.Join(err, rollbackErr, c.Close(), driver.ErrBadConn)
		}
		return nil, err
	}
	c.tx = &transaction{conn: c, ctx: ctx}
	return c.tx, nil
}

func (t *transaction) Commit() error   { return t.end(true) }
func (t *transaction) Rollback() error { return t.end(false) }

func (t *transaction) end(commit bool) error {
	c := t.conn
	if c.tx != t {
		return errors.New("capi2: transaction already ended")
	}
	// Commit completes unread work and Rollback abandons it. Native execution
	// failures and abandoned incomplete results are recorded in t.err.
	// database/sql closes (and drains) rows before calling either method, so
	// only raw-driver callers can still have an active result here.
	if r := c.active; r != nil {
		if commit {
			_ = r.Close()
		} else {
			_ = r.finish(nil)
		}
	}
	if commit {
		t.err = joinContextError(t.ctx, t.err)
	}
	sql := "ROLLBACK"
	if commit && t.err == nil {
		sql = "COMMIT"
	}
	// Detach the transaction first: COMMIT and ROLLBACK must run even after its
	// context is canceled, and their own failure is returned directly.
	c.tx = nil
	_, err := c.ExecContext(context.Background(), sql, nil)
	if commit {
		return errors.Join(t.err, err)
	}
	return err
}
