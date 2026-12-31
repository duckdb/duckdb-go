package duckdb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"math/big"
	"reflect"
	"strings"
	"sync"

	"github.com/duckdb/duckdb-go/v2/mapping"
)

// Conn holds a connection to a DuckDB database.
// It implements the driver.Conn interface.
type Conn struct {
	// The internal DuckDB connection.
	conn mapping.Connection
	// The internal DuckDB connection id.
	id uint64
	// The context store of the connector of this connection.
	ctxStore *contextStore
	// True, if the connection has been closed, else false.
	closed bool
	// True, if the connection has an open transaction.
	tx bool
	// txCtx is the context passed to BeginTx for the open transaction.
	txCtx context.Context //nolint:containedctx
	// txErr is set if the open transaction can no longer commit,
	// because a streaming query in it failed after its rows were closed.
	txErr error
	// txCancel is the link of a streaming query to txCtx, while the query call runs.
	txCancel *txCancelScope
	// stream is the open streaming result of this connection, if any.
	// A streaming result occupies its connection, so there is at most one.
	stream *stream

	// stmtsMu guards stmts and serializes statement destruction, so that
	// Stmt.Close and Conn.Close never destroy the same statement twice.
	// It does not make Conn or Stmt safe for concurrent use otherwise:
	// all other state relies on database/sql serializing access per connection.
	stmtsMu sync.Mutex
	// The prepared statements of this connection that have not been closed yet.
	// database/sql does not track statements prepared on a single connection
	// (e.g., via sql.Conn.PrepareContext), so Close destroys them before
	// disconnecting. Otherwise, their native handles would leak.
	stmts map[*Stmt]struct{}
}

func newConn(conn mapping.Connection, ctxStore *contextStore) *Conn {
	return &Conn{
		conn:     conn,
		id:       extractConnId(conn),
		ctxStore: ctxStore,
		stmts:    make(map[*Stmt]struct{}),
	}
}

// WithNativeConnection calls fn with the underlying DuckDB connection and returns its error.
// The caller must own driverConn exclusively, for example inside [sql.Conn.Raw].
// The handle is borrowed until fn returns. Do not retain or disconnect it, change transaction state,
// or invalidate objects owned by the driver. Changes to the session persist after fn returns.
func WithNativeConnection(driverConn driver.Conn, fn func(mapping.Connection) error) error {
	conn, ok := driverConn.(*Conn)
	if !ok || conn == nil {
		return errInvalidCon
	}
	if conn.closed {
		return errClosedCon
	}
	if conn.conn.Ptr == nil {
		return errInvalidCon
	}
	if fn == nil {
		return errors.New("nil native connection callback")
	}
	return fn(conn.conn)
}

// CheckNamedValue implements the driver.NamedValueChecker interface.
func (conn *Conn) CheckNamedValue(nv *driver.NamedValue) error {
	switch nv.Value.(type) {
	case TypedValue, *TypedValue, *big.Int, HugeInt, *HugeInt, UHugeInt, *UHugeInt,
		Decimal, *Decimal, Interval, Bit, *Bit, mapping.Time, []any, []bool, []int8, []int16, []int32, []int64, []int, []uint8, []uint16,
		[]uint32, []uint64, []uint, []float32, []float64, []string, map[string]any, OrderedMap:
		return nil
	}

	vo := reflect.ValueOf(nv.Value)
	switch vo.Kind() {
	case reflect.Interface, reflect.Slice, reflect.Map, reflect.Array:
		return nil
	}
	return driver.ErrSkip
}

// Preparing a file scan can bind it twice, e.g. sniffing a CSV both at prepare
// and at execution. Only bypass preparation for an unambiguous single statement.
// A possible separator or parameter, even inside a literal or a comment, falls
// back to the prepared path. DuckDB always receives the original SQL.
func canQueryDirect(query string, args []driver.NamedValue) bool {
	if len(args) != 0 {
		return false
	}
	q := strings.TrimSuffix(strings.TrimSpace(query), ";")
	return q != "" && !strings.ContainsAny(q, ";?$")
}

// queryDirect returns a materialized result owned by the caller.
func (conn *Conn) queryDirect(ctx context.Context, query string) (*mapping.Result, error) {
	if conn.closed {
		return nil, errClosedCon
	}
	var res mapping.Result
	err := runWithCtxInterrupt(ctx, conn.conn, func(ctx context.Context) error {
		if mapping.Query(conn.conn, query, &res) == mapping.StateError {
			dbErr := getDuckDBError(mapping.ResultError(&res))
			mapping.DestroyResult(&res)
			if ctx.Err() != nil {
				return errors.Join(ctx.Err(), dbErr)
			}
			return dbErr
		}
		// DuckDB succeeds without a statement if the query contains only comments.
		if mapping.ResultStatementType(res) == mapping.StatementTypeInvalid {
			mapping.DestroyResult(&res)
			return errEmptyQuery
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &res, nil
}

// ExecContext executes a query that doesn't return rows, such as an INSERT or UPDATE.
// It implements the driver.ExecerContext interface.
func (conn *Conn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	cleanupCtx := conn.setContext(ctx)
	defer cleanupCtx()

	if canQueryDirect(query, args) {
		res, err := conn.queryDirect(ctx, query)
		if err != nil {
			return nil, err
		}
		defer mapping.DestroyResult(res)
		return &result{int64(mapping.RowsChanged(res))}, nil
	}

	prepared, err := conn.prepareStmts(ctx, query)
	if err != nil {
		return nil, err
	}

	res, err := prepared.ExecContext(ctx, args)
	errClose := prepared.Close()
	if err != nil {
		if errClose != nil {
			return nil, errors.Join(err, errClose)
		}
		return nil, err
	}
	if errClose != nil {
		return nil, errClose
	}

	return res, nil
}

// QueryContext executes a query that may return rows, such as a SELECT.
// It implements the driver.QueryerContext interface.
func (conn *Conn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	// Store the caller's context for UDFs before linking the transaction's context to it.
	cleanupCtx := conn.setContext(ctx)
	defer cleanupCtx()

	if !streamingResults(ctx) && canQueryDirect(query, args) {
		res, err := conn.queryDirect(ctx, query)
		if err != nil {
			return nil, err
		}
		return newRowsWithStmt(*res, nil), nil
	}

	// Link the transaction's context before the interrupter starts, so that it watches both.
	ctx, releaseTxCancel := conn.withTxCancel(ctx)
	defer releaseTxCancel()

	var rows driver.Rows
	err := runWithCtxInterrupt(ctx, conn.conn, func(wctx context.Context) error {
		prepared, err := conn.prepareStmts(wctx, query)
		if err != nil {
			return err
		}

		r, err := prepared.QueryContext(wctx, args)
		if err != nil {
			errClose := prepared.Close()
			if errClose != nil {
				return errors.Join(err, errClose)
			}
			return err
		}
		// We must close the prepared statement after closing the rows r.
		prepared.closeOnRowsClose = true
		rows = r
		return nil
	})
	if err != nil {
		return nil, err
	}
	return rows, nil
}

// PrepareContext returns a prepared statement, bound to this connection.
// It implements the driver.ConnPrepareContext interface.
func (conn *Conn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	cleanupCtx := conn.setContext(ctx)
	defer cleanupCtx()

	return conn.prepareStmts(ctx, query)
}

// Prepare returns a prepared statement, bound to this connection.
// It implements the driver.Conn interface.
func (conn *Conn) Prepare(query string) (driver.Stmt, error) {
	if conn.closed {
		return nil, errors.Join(errPrepare, errClosedCon)
	}

	stmts, count, err := conn.extractStmts(context.Background(), query)
	if err != nil {
		return nil, err
	}
	defer mapping.DestroyExtracted(stmts)
	if count != 1 {
		return nil, errors.Join(errPrepare, errMissingPrepareContext)
	}

	return conn.prepareExtractedStmt(context.Background(), *stmts, 0)
}

// Begin is deprecated: Use BeginTx instead.
func (conn *Conn) Begin() (driver.Tx, error) {
	return conn.BeginTx(context.Background(), driver.TxOptions{})
}

// BeginTx starts and returns a new transaction.
// It implements the driver.ConnBeginTx interface.
func (conn *Conn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if conn.tx {
		return nil, errors.Join(errBeginTx, errMultipleTx)
	}
	if opts.ReadOnly {
		return nil, errors.Join(errBeginTx, errReadOnlyTxNotSupported)
	}

	switch sql.IsolationLevel(opts.Isolation) {
	case sql.LevelDefault:
	default:
		return nil, errors.Join(errBeginTx, errIsolationLevelNotSupported)
	}

	if _, err := conn.ExecContext(ctx, `BEGIN TRANSACTION`, nil); err != nil {
		return nil, err
	}
	conn.tx = true
	conn.txCtx = ctx
	conn.txErr = nil

	return &tx{conn}, nil
}

// Close closes the connection to the database.
// It implements the driver.Conn interface.
// As required by driver.Conn, it invalidates all prepared statements of the connection
// that are still open. Using such a statement afterward returns an error,
// and closing it is a no-op.
func (conn *Conn) Close() error {
	if conn.closed {
		return errClosedCon
	}
	conn.closed = true
	if conn.stream != nil {
		// Stop the interrupter before disconnecting, as it would interrupt the freed connection.
		// The rows of the stream remain open, and report errClosedCon.
		conn.stream.end()
	}
	conn.closeStmts()
	mapping.Disconnect(&conn.conn)
	conn.ctxStore.delete(conn.id)

	return nil
}

func (conn *Conn) extractStmts(ctx context.Context, query string) (*mapping.ExtractedStatements, mapping.IdxT, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}

	var stmts mapping.ExtractedStatements
	count := mapping.ExtractStatements(conn.conn, query, &stmts)
	if count == 0 {
		errMsg := mapping.ExtractStatementsError(stmts)
		mapping.DestroyExtracted(&stmts)
		if errMsg != "" {
			return nil, 0, getDuckDBError(errMsg)
		}
		return nil, 0, errEmptyQuery
	}

	return &stmts, count, nil
}

func (conn *Conn) prepareExtractedStmt(ctx context.Context, extractedStmts mapping.ExtractedStatements, i mapping.IdxT) (*Stmt, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var stmt mapping.PreparedStatement
	state := mapping.PrepareExtractedStatement(conn.conn, extractedStmts, i, &stmt)
	if state == mapping.StateError {
		err := getDuckDBError(mapping.PrepareError(stmt))
		mapping.DestroyPrepare(&stmt)
		return nil, err
	}
	s := &Stmt{conn: conn, preparedStmt: &stmt}
	conn.addStmt(s)
	return s, nil
}

// addStmt records a prepared statement of the connection.
func (conn *Conn) addStmt(s *Stmt) {
	conn.stmtsMu.Lock()
	defer conn.stmtsMu.Unlock()

	conn.stmts[s] = struct{}{}
}

// closeStmts destroys all prepared statements of the connection that are still open.
func (conn *Conn) closeStmts() {
	conn.stmtsMu.Lock()
	defer conn.stmtsMu.Unlock()

	for s := range conn.stmts {
		s.closed = true
		s.closedByConn = true
		mapping.DestroyPrepare(s.preparedStmt)
	}
	conn.stmts = nil
}

func (conn *Conn) prepareStmts(ctx context.Context, query string) (*Stmt, error) {
	if conn.closed {
		return nil, errClosedCon
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	stmts, count, errExtract := conn.extractStmts(ctx, query)
	if errExtract != nil {
		return nil, errExtract
	}
	defer mapping.DestroyExtracted(stmts)

	for i := mapping.IdxT(0); i < count-1; i++ {
		preparedStmt, err := conn.prepareExtractedStmt(ctx, *stmts, i)
		if err != nil {
			return nil, err
		}

		// Check for cancellation between prepare and execute
		if err := ctx.Err(); err != nil {
			if closeErr := preparedStmt.Close(); closeErr != nil {
				return nil, errors.Join(err, closeErr)
			}
			return nil, err
		}

		if preparedStmt.NumInput() != 0 {
			return nil, errors.Join(errParametersBeforeLastStmt, preparedStmt.Close())
		}

		// Execute the statement without any arguments and ignore the result.
		_, execErr := preparedStmt.ExecContext(ctx, nil)
		closeErr := preparedStmt.Close()
		if execErr != nil {
			return nil, execErr
		}
		if closeErr != nil {
			return nil, closeErr
		}
	}

	return conn.prepareExtractedStmt(ctx, *stmts, count-1)
}

// GetTableNames returns the tables names of a query.
// It expects a *sql.Conn connection, and a query for which to extract the table names.
// If qualified is true, then it returns the fully qualified table names,
// else it returns only the table names.
func GetTableNames(c *sql.Conn, query string, qualified bool) ([]string, error) {
	var v mapping.Value
	err := c.Raw(func(driverConn any) error {
		conn := driverConn.(*Conn)

		// Validate query syntax first
		stmts, _, errExtract := conn.extractStmts(context.Background(), query)
		if errExtract != nil {
			return errExtract
		}
		defer mapping.DestroyExtracted(stmts)

		v = mapping.GetTableNames(conn.conn, query, qualified)
		return nil
	})
	defer mapping.DestroyValue(&v)

	if err != nil {
		return nil, err
	}

	var tableNames []string
	for i := range mapping.GetListSize(v) {
		func() {
			child := mapping.GetListChild(v, i)
			defer mapping.DestroyValue(&child)
			tableNames = append(tableNames, mapping.GetVarchar(child))
		}()
	}

	return tableNames, nil
}

// ConnId returns the connection id of the internal DuckDB connection.
// It expects a *sql.Conn connection.
func ConnId(c *sql.Conn) (uint64, error) {
	var id uint64

	err := c.Raw(func(driverConn any) error {
		conn := driverConn.(*Conn)
		if conn.closed {
			return errClosedCon
		}
		id = conn.id
		return nil
	})

	return id, err
}

// extractConnId extracts the connection id of a DuckDB connection.
func extractConnId(conn mapping.Connection) uint64 {
	var ctx mapping.ClientContext
	mapping.ConnectionGetClientContext(conn, &ctx)
	defer mapping.DestroyClientContext(&ctx)

	return uint64(mapping.ClientContextGetConnectionId(ctx))
}

// setContext sets the current context for the connection.
func (conn *Conn) setContext(ctx context.Context) func() {
	return conn.ctxStore.store(conn.id, ctx, false)
}

// contextStoreFromConn extracts the context store of a *sql.Conn connection.
func contextStoreFromConn(c *sql.Conn) (*contextStore, error) {
	var ctxStore *contextStore

	err := c.Raw(func(driverConn any) error {
		conn := driverConn.(*Conn)
		if conn.closed {
			return errClosedCon
		}
		ctxStore = conn.ctxStore

		return nil
	})

	return ctxStore, err
}
