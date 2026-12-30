package duckdb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/duckdb/duckdb-go/v2/mapping"
)

func TestNamedArgUnknownName(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)
	var id, tenant int
	err := db.QueryRow(`SELECT $id, $tenant`, sql.Named("tenat", 9), sql.Named("id", 5)).Scan(&id, &tenant)
	require.Error(t, err, "got id=%d tenant=%d", id, tenant)
	require.ErrorIs(t, err, errCouldNotBind)
	require.ErrorContains(t, err, `no argument for parameter "tenant"`)

	conn := openConnWrapper(t, db, context.Background())
	defer closeConnWrapper(t, conn)
	err = conn.Raw(func(driverConn any) error {
		s, innerErr := driverConn.(*Conn).PrepareContext(context.Background(), `SELECT $id, $tenant`)
		require.NoError(t, innerErr)
		defer func() { require.NoError(t, s.Close()) }()
		return s.(*Stmt).Bind([]driver.NamedValue{{Name: "tenat", Value: 9}, {Name: "id", Value: 5}})
	})
	require.ErrorIs(t, err, errCouldNotBind)
	require.ErrorContains(t, err, `no argument for parameter "tenant"`)
}

func TestBindArgumentMatching(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	tests := []struct {
		name  string
		query string
		args  []any
		want  []int
	}{
		{"anonymous", `SELECT ?, ?`, []any{5, 9}, []int{5, 9}},
		{"numbered reused", `SELECT $2, $1, $1`, []any{5, 9}, []int{9, 5, 5}},
		{"named reordered", `SELECT $id, $tenant`, []any{sql.Named("tenant", 9), sql.Named("id", 5)}, []int{5, 9}},
		{"unused named", `SELECT $id`, []any{sql.Named("unused", 9), sql.Named("id", 5)}, []int{5}},
		{"mixed named first", `SELECT $id, $tenant`, []any{sql.Named("id", 5), 9}, []int{5, 9}},
		{"mixed named last", `SELECT $id, $tenant`, []any{5, sql.Named("tenant", 9)}, []int{5, 9}},
		{"unnamed for named", `SELECT $id, $tenant`, []any{5, 9}, []int{5, 9}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := make([]int, len(tt.want))
			dest := make([]any, len(got))
			for i := range got {
				dest[i] = &got[i]
			}
			require.NoError(t, db.QueryRow(tt.query, tt.args...).Scan(dest...))
			require.Equal(t, tt.want, got)
		})
	}
}

func TestFailedRebindInvalidatesBoundStatement(t *testing.T) {
	ctx := context.Background()
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)
	createTable(t, db, `CREATE TABLE pairs (a INTEGER, b INTEGER)`)

	conn := openConnWrapper(t, db, ctx)
	defer closeConnWrapper(t, conn)
	err := conn.Raw(func(driverConn any) error {
		prepared, err := driverConn.(*Conn).PrepareContext(ctx, `INSERT INTO pairs VALUES ($first, $second)`)
		require.NoError(t, err)
		defer func() { require.NoError(t, prepared.Close()) }()
		stmt := prepared.(*Stmt)

		args := []driver.NamedValue{{Name: "first", Value: 1}, {Name: "second", Value: 2}}
		require.NoError(t, stmt.BindWithCtx(ctx, args))

		// The first parameter is replaced before the missing second parameter is detected.
		args[0].Value = 3
		args[1].Name = "missing"
		require.ErrorIs(t, stmt.BindWithCtx(ctx, args), errCouldNotBind)
		_, err = stmt.ExecBound(ctx)
		require.ErrorIs(t, err, errNotBound)
		_, err = stmt.QueryBound(ctx)
		require.ErrorIs(t, err, errNotBound)

		args[1] = driver.NamedValue{Name: "second", Value: 4}
		require.NoError(t, stmt.BindWithCtx(ctx, args))
		_, err = stmt.ExecBound(ctx)
		return err
	})
	require.NoError(t, err)

	var a, b int
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT a, b FROM pairs`).Scan(&a, &b))
	require.Equal(t, 3, a)
	require.Equal(t, 4, b)
}

func TestPrepareQuery(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	createTable(t, db, `CREATE TABLE foo(bar VARCHAR, baz INTEGER)`)

	prepared, err := db.Prepare(`SELECT * FROM foo WHERE baz = ?`)
	require.NoError(t, err)
	res, err := prepared.Query(0)
	require.NoError(t, err)
	closeRowsWrapper(t, res)
	closePreparedWrapper(t, prepared)

	// Prepare on a connection.
	conn := openConnWrapper(t, db, context.Background())
	defer closeConnWrapper(t, conn)

	prepared, err = conn.PrepareContext(context.Background(), `SELECT * FROM foo WHERE baz = ?`)
	require.NoError(t, err)
	res, err = prepared.Query(0)
	require.NoError(t, err)
	closeRowsWrapper(t, res)
	closePreparedWrapper(t, prepared)

	// Access the raw connection and statement.
	err = conn.Raw(func(driverConn any) error {
		innerConn := driverConn.(*Conn)
		s, innerErr := innerConn.PrepareContext(context.Background(), `SELECT * FROM foo WHERE baz = ?`)
		require.NoError(t, innerErr)
		stmt := s.(*Stmt)

		stmtType, innerErr := stmt.StatementType()
		require.NoError(t, innerErr)
		require.Equal(t, STATEMENT_TYPE_SELECT, stmtType)

		paramType, innerErr := stmt.ParamType(0)
		require.ErrorContains(t, innerErr, paramIndexErrMsg)
		require.Equal(t, TYPE_INVALID, paramType)

		paramType, innerErr = stmt.ParamType(1)
		require.NoError(t, innerErr)
		require.Equal(t, TYPE_INTEGER, paramType)

		paramType, innerErr = stmt.ParamType(2)
		require.ErrorContains(t, innerErr, paramIndexErrMsg)
		require.Equal(t, TYPE_INVALID, paramType)

		// Test column methods for SELECT * FROM foo
		columnCount, innerErr := stmt.ColumnCount()
		require.NoError(t, innerErr)
		require.Equal(t, 2, columnCount) // bar and baz columns

		// Test column names
		colName, innerErr := stmt.ColumnName(0)
		require.NoError(t, innerErr)
		require.Equal(t, "bar", colName)

		colName, innerErr = stmt.ColumnName(1)
		require.NoError(t, innerErr)
		require.Equal(t, "baz", colName)

		// Test out of bounds - should return error
		colName, innerErr = stmt.ColumnName(2)
		require.Error(t, innerErr)
		require.ErrorIs(t, innerErr, errAPI)
		require.Empty(t, colName)

		// Test column types
		colType, innerErr := stmt.ColumnType(0)
		require.NoError(t, innerErr)
		require.Equal(t, TYPE_VARCHAR, colType)

		colType, innerErr = stmt.ColumnType(1)
		require.NoError(t, innerErr)
		require.Equal(t, TYPE_INTEGER, colType)

		// Test out of bounds - should return error
		colType, innerErr = stmt.ColumnType(2)
		require.Error(t, innerErr)
		require.ErrorIs(t, innerErr, errAPI)
		require.Equal(t, TYPE_INVALID, colType)

		r, innerErr := stmt.QueryBound(context.Background())
		require.Nil(t, r)
		require.ErrorIs(t, innerErr, errNotBound)

		innerErr = stmt.Bind([]driver.NamedValue{{Ordinal: 1, Value: 0}})
		require.NoError(t, innerErr)

		// Don't immediately close the rows to trigger an active rows error.
		r, innerErr = stmt.QueryBound(context.Background())
		require.NoError(t, innerErr)
		require.NotNil(t, r)

		badRows, innerErr := stmt.QueryBound(context.Background())
		require.ErrorIs(t, innerErr, errActiveRows)
		require.Nil(t, badRows)

		badResults, innerErr := stmt.ExecBound(context.Background())
		require.ErrorIs(t, innerErr, errActiveRows)
		require.Nil(t, badResults)

		require.NoError(t, r.Close())
		require.NoError(t, stmt.Close())

		stmtType, innerErr = stmt.StatementType()
		require.ErrorIs(t, innerErr, errClosedStmt)
		require.Equal(t, STATEMENT_TYPE_INVALID, stmtType)

		paramType, innerErr = stmt.ParamType(1)
		require.ErrorIs(t, innerErr, errClosedStmt)
		require.Equal(t, TYPE_INVALID, paramType)

		// Test column methods on closed statement
		_, innerErr = stmt.ColumnCount()
		require.ErrorIs(t, innerErr, errClosedStmt)

		_, innerErr = stmt.ColumnName(0)
		require.ErrorIs(t, innerErr, errClosedStmt)

		_, innerErr = stmt.ColumnTypeInfo(0)
		require.ErrorIs(t, innerErr, errClosedStmt)

		innerErr = stmt.Bind([]driver.NamedValue{{Ordinal: 1, Value: 0}})
		require.ErrorIs(t, innerErr, errCouldNotBind)
		require.ErrorIs(t, innerErr, errClosedStmt)
		return nil
	})
	require.NoError(t, err)
}

func TestPrepareQueryPositional(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	createTable(t, db, `CREATE TABLE foo(bar VARCHAR, baz INTEGER)`)

	prepared, err := db.Prepare(`SELECT $1, $2 AS foo WHERE foo = $2`)
	require.NoError(t, err)

	var foo, bar int
	row := prepared.QueryRow(1, 2)
	require.NoError(t, err)
	require.NoError(t, row.Scan(&foo, &bar))
	require.Equal(t, 1, foo)
	require.Equal(t, 2, bar)
	closePreparedWrapper(t, prepared)

	// Prepare on a connection.
	conn := openConnWrapper(t, db, context.Background())
	defer closeConnWrapper(t, conn)

	prepared, err = conn.PrepareContext(context.Background(), `SELECT * FROM foo WHERE bar = $2 AND baz = $1`)
	require.NoError(t, err)
	res, err := prepared.Query(0, "hello")
	require.NoError(t, err)
	closeRowsWrapper(t, res)
	closePreparedWrapper(t, prepared)

	// Test column methods for positional SELECT
	err = conn.Raw(func(driverConn any) error {
		innerConn := driverConn.(*Conn)
		s, innerErr := innerConn.PrepareContext(context.Background(), `SELECT $1 AS first_param, $2 AS second_param`)
		require.NoError(t, innerErr)
		stmt := s.(*Stmt)

		// Test column count
		columnCount, innerErr := stmt.ColumnCount()
		require.NoError(t, innerErr)
		require.Equal(t, 1, columnCount)

		// Test column names
		colName, innerErr := stmt.ColumnName(0)
		require.NoError(t, innerErr)
		require.Equal(t, "unknown", colName)

		// Out of range - should return error
		colName, innerErr = stmt.ColumnName(1)
		require.Error(t, innerErr)
		require.ErrorIs(t, innerErr, errAPI)
		require.Empty(t, colName)

		// Test column types - should be TYPE_INVALID for unresolved parameter types
		colType, innerErr := stmt.ColumnType(0)
		require.NoError(t, innerErr)
		require.Equal(t, TYPE_INVALID, colType)

		// Out of range - should return error
		colType, innerErr = stmt.ColumnType(1)
		require.Error(t, innerErr)
		require.ErrorIs(t, innerErr, errAPI)
		require.Equal(t, TYPE_INVALID, colType)

		require.NoError(t, stmt.Close())
		return nil
	})
	require.NoError(t, err)

	// Access the raw connection and statement.
	err = conn.Raw(func(driverConn any) error {
		innerConn := driverConn.(*Conn)
		s, innerErr := innerConn.PrepareContext(context.Background(), `UPDATE foo SET bar = $2 WHERE baz = $1`)
		require.NoError(t, innerErr)
		stmt := s.(*Stmt)

		stmtType, innerErr := stmt.StatementType()
		require.NoError(t, innerErr)
		require.Equal(t, STATEMENT_TYPE_UPDATE, stmtType)

		paramName, innerErr := stmt.ParamName(0)
		require.ErrorContains(t, innerErr, paramIndexErrMsg)
		require.Empty(t, paramName)

		paramName, innerErr = stmt.ParamName(1)
		require.NoError(t, innerErr)
		require.Equal(t, "1", paramName)

		paramName, innerErr = stmt.ParamName(2)
		require.NoError(t, innerErr)
		require.Equal(t, "2", paramName)

		paramName, innerErr = stmt.ParamName(3)
		require.ErrorContains(t, innerErr, paramIndexErrMsg)
		require.Empty(t, paramName)

		paramType, innerErr := stmt.ParamType(0)
		require.ErrorContains(t, innerErr, paramIndexErrMsg)
		require.Equal(t, TYPE_INVALID, paramType)

		paramType, innerErr = stmt.ParamType(1)
		require.NoError(t, innerErr)
		require.Equal(t, TYPE_INTEGER, paramType)

		paramType, innerErr = stmt.ParamType(2)
		require.NoError(t, innerErr)
		require.Equal(t, TYPE_VARCHAR, paramType)

		paramType, innerErr = stmt.ParamType(3)
		require.ErrorContains(t, innerErr, paramIndexErrMsg)
		require.Equal(t, TYPE_INVALID, paramType)

		// Test column methods for UPDATE statement (should have a single Count column)
		columnCount, innerErr := stmt.ColumnCount()
		require.NoError(t, innerErr)
		require.Equal(t, 1, columnCount)

		colName, innerErr := stmt.ColumnName(0)
		require.NoError(t, innerErr)
		require.Equal(t, "Count", colName)

		colType, innerErr := stmt.ColumnType(0)
		require.NoError(t, innerErr)
		require.Equal(t, TYPE_BIGINT, colType)

		colTypeInfo, innerErr := stmt.ColumnTypeInfo(0)
		require.NoError(t, innerErr)
		require.Equal(t, TYPE_BIGINT, colTypeInfo.InternalType())

		r, innerErr := stmt.ExecBound(context.Background())
		require.Nil(t, r)
		require.ErrorIs(t, innerErr, errNotBound)

		innerErr = stmt.Bind([]driver.NamedValue{{Ordinal: 1, Value: 0}, {Ordinal: 2, Value: "hello"}})
		require.NoError(t, innerErr)

		r, innerErr = stmt.ExecBound(context.Background())
		require.NoError(t, innerErr)
		require.NotNil(t, r)

		require.NoError(t, stmt.Close())

		stmtType, innerErr = stmt.StatementType()
		require.ErrorIs(t, innerErr, errClosedStmt)
		require.Equal(t, STATEMENT_TYPE_INVALID, stmtType)

		paramName, innerErr = stmt.ParamName(1)
		require.ErrorIs(t, innerErr, errClosedStmt)
		require.Empty(t, paramName)

		paramType, innerErr = stmt.ParamType(1)
		require.ErrorIs(t, innerErr, errClosedStmt)
		require.Equal(t, TYPE_INVALID, paramType)

		innerErr = stmt.Bind([]driver.NamedValue{{Ordinal: 1, Value: 0}, {Ordinal: 2, Value: "hello"}})
		require.ErrorIs(t, innerErr, errCouldNotBind)
		require.ErrorIs(t, innerErr, errClosedStmt)
		return nil
	})
	require.NoError(t, err)
}

func TestPrepareQueryNamed(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	createTable(t, db, `CREATE TABLE foo(bar VARCHAR, baz INTEGER)`)

	prepared, err := db.PrepareContext(context.Background(), `SELECT $foo, $bar, $baz, $foo`)
	require.NoError(t, err)

	var foo, bar, foo2 int
	var baz string
	row := prepared.QueryRow(sql.Named("baz", "x"), sql.Named("foo", 1), sql.Named("bar", 2))
	require.NoError(t, row.Scan(&foo, &bar, &baz, &foo2))
	require.Equal(t, 1, foo)
	require.Equal(t, 2, bar)
	require.Equal(t, "x", baz)
	require.Equal(t, 1, foo2)

	closePreparedWrapper(t, prepared)

	// Prepare on a connection.
	conn := openConnWrapper(t, db, context.Background())
	defer closeConnWrapper(t, conn)

	prepared, err = conn.PrepareContext(context.Background(), `SELECT * FROM foo WHERE bar = $bar AND baz = $baz`)
	require.NoError(t, err)
	res, err := prepared.Query(sql.Named("bar", "hello"), sql.Named("baz", 0))
	require.NoError(t, err)
	closeRowsWrapper(t, res)
	closePreparedWrapper(t, prepared)

	// Access the raw connection and statement.
	err = conn.Raw(func(driverConn any) error {
		innerConn := driverConn.(*Conn)
		s, innerErr := innerConn.PrepareContext(context.Background(), `INSERT INTO foo VALUES ($bar, $baz)`)
		require.NoError(t, innerErr)
		stmt := s.(*Stmt)

		stmtType, innerErr := stmt.StatementType()
		require.NoError(t, innerErr)
		require.Equal(t, STATEMENT_TYPE_INSERT, stmtType)

		paramName, innerErr := stmt.ParamName(0)
		require.ErrorContains(t, innerErr, paramIndexErrMsg)
		require.Empty(t, paramName)

		paramName, innerErr = stmt.ParamName(1)
		require.NoError(t, innerErr)
		require.Equal(t, "bar", paramName)

		paramName, innerErr = stmt.ParamName(2)
		require.NoError(t, innerErr)
		require.Equal(t, "baz", paramName)

		paramName, innerErr = stmt.ParamName(3)
		require.ErrorContains(t, innerErr, paramIndexErrMsg)
		require.Empty(t, paramName)

		paramType, innerErr := stmt.ParamType(0)
		require.ErrorContains(t, innerErr, paramIndexErrMsg)
		require.Equal(t, TYPE_INVALID, paramType)

		paramType, innerErr = stmt.ParamType(1)
		require.Equal(t, TYPE_VARCHAR, paramType)
		require.NoError(t, innerErr)

		paramType, innerErr = stmt.ParamType(2)
		require.Equal(t, TYPE_INTEGER, paramType)
		require.NoError(t, innerErr)

		paramType, innerErr = stmt.ParamType(3)
		require.ErrorContains(t, innerErr, paramIndexErrMsg)
		require.Equal(t, TYPE_INVALID, paramType)

		r, innerErr := stmt.ExecBound(context.Background())
		require.Nil(t, r)
		require.ErrorIs(t, innerErr, errNotBound)

		innerErr = stmt.Bind([]driver.NamedValue{{Name: "bar", Value: "hello"}, {Name: "baz", Value: 0}})
		require.NoError(t, innerErr)

		r, innerErr = stmt.ExecBound(context.Background())
		require.NoError(t, innerErr)
		require.NotNil(t, r)

		require.NoError(t, stmt.Close())

		stmtType, innerErr = stmt.StatementType()
		require.ErrorIs(t, innerErr, errClosedStmt)
		require.Equal(t, STATEMENT_TYPE_INVALID, stmtType)

		paramName, innerErr = stmt.ParamName(1)
		require.ErrorIs(t, innerErr, errClosedStmt)
		require.Empty(t, paramName)

		paramType, innerErr = stmt.ParamType(1)
		require.ErrorIs(t, innerErr, errClosedStmt)
		require.Equal(t, TYPE_INVALID, paramType)

		innerErr = stmt.Bind([]driver.NamedValue{{Name: "bar", Value: "hello"}, {Name: "baz", Value: 0}})
		require.ErrorIs(t, innerErr, errCouldNotBind)
		require.ErrorIs(t, innerErr, errClosedStmt)
		return nil
	})
	require.NoError(t, err)
}

func TestUninitializedStmt(t *testing.T) {
	stmt := &Stmt{}

	stmtType, err := stmt.StatementType()
	require.ErrorIs(t, err, errUninitializedStmt)
	require.Equal(t, STATEMENT_TYPE_INVALID, stmtType)

	paramType, err := stmt.ParamType(1)
	require.ErrorIs(t, err, errUninitializedStmt)
	require.Equal(t, TYPE_INVALID, paramType)

	paramName, err := stmt.ParamName(1)
	require.ErrorIs(t, err, errUninitializedStmt)
	require.Empty(t, paramName)

	err = stmt.Bind([]driver.NamedValue{{Ordinal: 1, Value: 0}})
	require.ErrorIs(t, err, errCouldNotBind)
	require.ErrorIs(t, err, errUninitializedStmt)

	// Test column methods on uninitialized statement
	_, err = stmt.ColumnCount()
	require.ErrorIs(t, err, errUninitializedStmt)

	_, err = stmt.ColumnName(0)
	require.ErrorIs(t, err, errUninitializedStmt)

	_, err = stmt.ColumnType(0)
	require.ErrorIs(t, err, errUninitializedStmt)

	_, err = stmt.ColumnTypeInfo(0)
	require.ErrorIs(t, err, errUninitializedStmt)

	_, err = stmt.ExecBound(context.Background())
	require.ErrorIs(t, err, errNotBound)
}

func TestPrepareWithError(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	createTable(t, db, `CREATE TABLE foo(bar VARCHAR, baz INTEGER)`)

	testCases := []struct {
		sql string
		err string
	}{
		{
			sql: `SELECT * FROM tbl WHERE baz = ?`,
			err: `Table with name tbl does not exist`,
		},
		{
			sql: `SELECT * FROM foo WHERE col = ?`,
			err: `Referenced column "col" not found in FROM clause`,
		},
		{
			sql: `SELECT * FROM foo col = ?`,
			err: `syntax error at or near "="`,
		},
	}
	for _, tc := range testCases {
		prepared, err := db.Prepare(tc.sql)
		if err != nil {
			var dbErr *Error
			if !errors.As(err, &dbErr) {
				require.Fail(t, "error type is not (*duckdb.Error)")
			}
			require.ErrorContains(t, err, tc.err)
		}
		closePreparedWrapper(t, prepared)
	}
}

func TestPreparePivot(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	ctx := context.Background()
	createTable(t, db, `CREATE OR REPLACE TABLE cities(country VARCHAR, name VARCHAR, year INT, population INT)`)
	_, err := db.ExecContext(ctx, `INSERT INTO cities VALUES ('NL', 'Netherlands', '2020', '42')`)
	require.NoError(t, err)

	prepared, err := db.Prepare(`PIVOT cities ON year USING SUM(population)`)
	require.NoError(t, err)

	var country, name string
	var population int
	row := prepared.QueryRow()
	require.NoError(t, row.Scan(&country, &name, &population))
	require.Equal(t, "NL", country)
	require.Equal(t, "Netherlands", name)
	require.Equal(t, 42, population)
	closePreparedWrapper(t, prepared)

	prepared, err = db.PrepareContext(ctx, `PIVOT cities ON year USING SUM(population)`)
	require.NoError(t, err)

	row = prepared.QueryRow()
	require.NoError(t, row.Scan(&country, &name, &population))
	require.Equal(t, "NL", country)
	require.Equal(t, "Netherlands", name)
	require.Equal(t, 42, population)
	closePreparedWrapper(t, prepared)

	// Prepare on a connection.
	conn := openConnWrapper(t, db, ctx)
	defer closeConnWrapper(t, conn)

	prepared, err = conn.PrepareContext(ctx, `PIVOT cities ON year USING SUM(population)`)
	require.NoError(t, err)

	row = prepared.QueryRow()
	require.NoError(t, row.Scan(&country, &name, &population))
	require.Equal(t, "NL", country)
	require.Equal(t, "Netherlands", name)
	require.Equal(t, 42, population)
	closePreparedWrapper(t, prepared)
}

func TestBindWithoutResolvedParams(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	d := time.Date(2022, 0o2, 0o7, 0, 0, 0, 0, time.UTC)

	r := db.QueryRow(`SELECT a, b FROM (VALUES (?::TIMESTAMPTZ, ?::TIMESTAMPTZ)) t(a, b)`, d, d)
	var ta, tb time.Time
	require.NoError(t, r.Scan(&ta, &tb))
	require.True(t, ta.Equal(d))
	require.True(t, tb.Equal(d))

	s := []int32{1}
	r = db.QueryRow(`SELECT a::VARCHAR, b::VARCHAR FROM (VALUES (?, ?)) t(a, b)`, s, s)
	var sa, sb string
	require.NoError(t, r.Scan(&sa, &sb))
	require.Equal(t, "[1]", sa)
	require.Equal(t, "[1]", sb)

	// Type without a fallback.
	r = db.QueryRow(`SELECT a.strA FROM (VALUES (?),(?)) t(a)`, Union{Tag: "strA", Value: "a"}, Union{Tag: "strB", Value: "b"})
	require.Contains(t, r.Err().Error(), "unsupported type")
}

func TestBindTimestampTypes(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	_, err := db.Exec(`CREATE OR REPLACE TABLE foo(a TIMESTAMP, b TIMESTAMP_S, c TIMESTAMP_MS, d TIMESTAMP_NS)`)
	require.NoError(t, err)

	tm := time.Date(2025, time.May, 7, 11, 45, 10, 123456789, time.UTC)
	_, err = db.Exec(`INSERT INTO foo VALUES(?, ?, ?, ?)`, tm, tm, tm, tm)
	require.NoError(t, err)

	r := db.QueryRow(`SELECT a, b, c, d FROM foo`)
	require.NoError(t, r.Err())

	var a, b, c, d time.Time
	err = r.Scan(&a, &b, &c, &d)
	require.NoError(t, err)

	require.Equal(t, time.Date(2025, time.May, 7, 11, 45, 10, 123456000, time.UTC), a)
	require.Equal(t, time.Date(2025, time.May, 7, 11, 45, 10, 0, time.UTC), b)
	require.Equal(t, time.Date(2025, time.May, 7, 11, 45, 10, 123000000, time.UTC), c)
	require.Equal(t, time.Date(2025, time.May, 7, 11, 45, 10, 123456789, time.UTC), d)
}

func TestPrepareComplex(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	ctx := context.Background()
	createTable(t, db, `CREATE OR REPLACE TABLE arr_test(
		arr_int INTEGER[2],
		list_str VARCHAR[],
		str_col STRUCT(v VARCHAR, i INTEGER)
	)`)

	// Insert parameters.
	_, err := db.ExecContext(ctx, `INSERT INTO arr_test VALUES (?, ?, ?)`,
		[]int32{7, 1}, []string{"foo", "bar"}, map[string]any{"v": "baz", "i": int32(42)})
	require.NoError(t, err)

	prepared, err := db.Prepare(`SELECT * FROM arr_test
		WHERE arr_int = ? AND list_str = ? AND str_col = ?`)
	defer closePreparedWrapper(t, prepared)
	require.NoError(t, err)

	var arr Composite[[]int32]
	var list Composite[[]string]
	var struc Composite[map[string]any]

	// Test with `any` slice types.
	err = prepared.QueryRow(
		[]any{int32(7), int32(1)},
		[]any{"foo", "bar"},
		map[string]any{"v": "baz", "i": int32(42)},
	).Scan(&arr, &list, &struc)
	require.NoError(t, err)

	require.Equal(t, []int32{7, 1}, arr.Get())
	require.Equal(t, []string{"foo", "bar"}, list.Get())
	require.Equal(t, map[string]any{"v": "baz", "i": int32(42)}, struc.Get())

	// Test with specific slice types.
	err = prepared.QueryRow(
		[]int32{7, 1},
		[]string{"foo", "bar"},
		map[string]any{"v": "baz", "i": int32(42)},
	).Scan(&arr, &list, &struc)
	require.NoError(t, err)

	require.Equal(t, []int32{7, 1}, arr.Get())
	require.Equal(t, []string{"foo", "bar"}, list.Get())
	require.Equal(t, map[string]any{"v": "baz", "i": int32(42)}, struc.Get())

	// Test querying without a prepared statement.
	err = db.QueryRow(`SELECT * FROM arr_test
		WHERE arr_int = ? AND list_str = ? AND str_col = ?`,
		[]int32{7, 1}, []string{"foo", "bar"}, map[string]any{"v": "baz", "i": int32(42)},
	).Scan(&arr, &list, &struc)
	require.NoError(t, err)

	require.Equal(t, []int32{7, 1}, arr.Get())
	require.Equal(t, []string{"foo", "bar"}, list.Get())
	require.Equal(t, map[string]any{"v": "baz", "i": int32(42)}, struc.Get())
}

func TestBindJSON(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	_, err := db.Exec(`CREATE TABLE tbl (j JSON)`)
	require.NoError(t, err)

	jsonData := []byte(`{"name": "Jimmy","age": 28}`)
	_, err = db.Exec(`INSERT INTO tbl VALUES (?)`, jsonData)
	require.NoError(t, err)

	_, err = db.Exec(`INSERT INTO tbl VALUES (?)`, nil)
	require.NoError(t, err)

	var str string
	err = db.QueryRow(`SELECT j::VARCHAR FROM tbl WHERE j IS NOT NULL`).Scan(&str)
	require.NoError(t, err)
	require.JSONEq(t, string(jsonData), str)

	var nilStr *string
	err = db.QueryRow(`SELECT j::VARCHAR FROM tbl WHERE j IS NULL`).Scan(&nilStr)
	require.NoError(t, err)
	require.Nil(t, nilStr)

	// A map-kinded driver.Valuer bypasses database/sql's conversion, so the driver must call Value() itself.
	_, err = db.Exec(`DELETE FROM tbl`)
	require.NoError(t, err)
	_, err = db.Exec(`INSERT INTO tbl VALUES (?)`, jsonMapValuer{"a": 1})
	require.NoError(t, err)
	err = db.QueryRow(`SELECT j::VARCHAR FROM tbl`).Scan(&str)
	require.NoError(t, err)
	require.JSONEq(t, `{"a": 1}`, str)

	// Named byte slices are not converted to []byte by database/sql either.
	_, err = db.Exec(`DELETE FROM tbl`)
	require.NoError(t, err)
	_, err = db.Exec(`INSERT INTO tbl VALUES (?)`, json.RawMessage(`{"b": 2}`))
	require.NoError(t, err)
	err = db.QueryRow(`SELECT j::VARCHAR FROM tbl`).Scan(&str)
	require.NoError(t, err)
	require.JSONEq(t, `{"b": 2}`, str)

	// A nil byte slice binds as NULL rather than as an empty, invalid JSON string.
	_, err = db.Exec(`INSERT INTO tbl VALUES (?), (?)`, json.RawMessage(nil), []byte(nil))
	require.NoError(t, err)
	var nulls int
	err = db.QueryRow(`SELECT count(*) FROM tbl WHERE j IS NULL`).Scan(&nulls)
	require.NoError(t, err)
	require.Equal(t, 2, nulls)
}

type jsonMapValuer map[string]int

func (m jsonMapValuer) Value() (driver.Value, error) {
	return json.Marshal(map[string]int(m))
}

func TestPrepareComplexQueryParameter(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	ctx := context.Background()
	createTable(t, db, `CREATE OR REPLACE TABLE arr_test(
		arr_float float[2]
	)`)

	// Insert parameters.
	_, err := db.ExecContext(ctx, `INSERT INTO arr_test VALUES (?)`,
		[]float32{7, 1})
	require.NoError(t, err)

	prepared, err := db.Prepare(`SELECT list_value(?,?), list_cosine_distance(?,?)`)
	defer closePreparedWrapper(t, prepared)
	require.NoError(t, err)

	var arr Composite[[][]int32]
	var dis Composite[float32]
	// Test with specific slice types.
	err = prepared.QueryRow([]int{1, 2}, []int64{1}, []float32{0.1, 0.2, 0.3}, []float32{0.2, 0.3, 0.4}).Scan(&arr, &dis)
	require.NoError(t, err)
	require.Equal(t, [][]int32{{1, 2}, {1}}, arr.Get())
	require.Positive(t, dis.Get())

	dynamicPrepare, err := db.Prepare(`SELECT * from (VALUES (?))`)
	defer closePreparedWrapper(t, dynamicPrepare)
	require.NoError(t, err)

	var res Composite[[]any]
	err = dynamicPrepare.QueryRow([]any{}).Scan(&res)
	require.NoError(t, err)
	require.Empty(t, res.Get())

	// The previous query bound a SQLNULL LIST, which must not become this value's type.
	err = dynamicPrepare.QueryRow([]any{1}).Scan(&res)
	require.NoError(t, err)
	require.Equal(t, []any{int64(1)}, res.Get())

	ptr := &([]int64{1})[0]
	ptrPrepare, err := db.Prepare(`SELECT * from (VALUES (?))`)
	defer closePreparedWrapper(t, ptrPrepare)
	require.NoError(t, err)

	err = ptrPrepare.QueryRow([]any{&([]int64{1})[0]}).Scan(&res)
	require.NoError(t, err)
	require.Equal(t, []any{int64(1)}, res.Get())

	nestedPtr := &ptr
	nestedPtrPrepare, err := db.Prepare(`SELECT * from (VALUES (?))`)
	defer closePreparedWrapper(t, nestedPtrPrepare)
	require.NoError(t, err)

	err = nestedPtrPrepare.QueryRow([]any{nestedPtr}).Scan(&res)
	require.NoError(t, err)
	require.Equal(t, []any{int64(1)}, res.Get())

	arrayPrepare, err := db.Prepare(`SELECT * from (VALUES (?))`)
	defer closePreparedWrapper(t, arrayPrepare)
	require.NoError(t, err)

	err = arrayPrepare.QueryRow([1]any{123}).Scan(&res)
	require.NoError(t, err)
	require.Equal(t, []any{int64(123)}, res.Get())

	var nestedListRes Composite[[][]any]
	nestedListStmt, err := db.Prepare(`SELECT * from (VALUES (?))`)
	defer closePreparedWrapper(t, nestedListStmt)
	require.NoError(t, err)

	err = nestedListStmt.QueryRow([][]float32{{0.1}, {0.2, 0.3}}).Scan(&nestedListRes)
	require.NoError(t, err)
	require.Equal(t, [][]any{{float32(0.1)}, {float32(0.2), float32(0.3)}}, nestedListRes.Get())

	var nestedRes Composite[[][]any]
	nestedArrayPrepare, err := db.Prepare(`SELECT * from (VALUES (?))`)
	defer closePreparedWrapper(t, arrayPrepare)
	require.NoError(t, err)

	err = nestedArrayPrepare.QueryRow([2][2]float32{{0.1, 0.2}, {0.3, 0.4}}).Scan(&nestedRes)
	require.NoError(t, err)
	require.Equal(t, [][]any{{float32(0.1), float32(0.2)}, {float32(0.3), float32(0.4)}}, nestedRes.Get())

	var tripleNestedRes Composite[[][][]string]
	tripleNestedPrepare, err := db.Prepare(`SELECT * from (VALUES (?))`)
	defer closePreparedWrapper(t, tripleNestedPrepare)
	require.NoError(t, err)

	err = tripleNestedPrepare.QueryRow([][][]string{{{"a"}, {"b", "c"}}, {{"1", "2"}, {"3"}}, {{"d", "e", "f"}}}).Scan(&tripleNestedRes)
	require.NoError(t, err)
	require.Equal(t, [][][]string{{{"a"}, {"b", "c"}}, {{"1", "2"}, {"3"}}, {{"d", "e", "f"}}}, tripleNestedRes.Get())

	var emptySliceRes Composite[[]any]
	emptySlicePrepare, err := db.Prepare(`SELECT * from (VALUES (?))`)
	defer closePreparedWrapper(t, emptySlicePrepare)
	require.NoError(t, err)

	err = emptySlicePrepare.QueryRow([]float32{}).Scan(&emptySliceRes)
	require.NoError(t, err)
	require.Equal(t, []any{}, emptySliceRes.Get())

	var nestedEmptySliceRes Composite[[][]any]
	nestedEmptySlicePrepare, err := db.Prepare(`SELECT * from (VALUES (?))`)
	defer closePreparedWrapper(t, nestedEmptySlicePrepare)
	require.NoError(t, err)

	err = nestedEmptySlicePrepare.QueryRow([][]string{}).Scan(&nestedEmptySliceRes)
	require.NoError(t, err)
	require.Equal(t, [][]any{}, nestedEmptySliceRes.Get())
}

// Unlike uuid.UUID and *UUID, this array implements Stringer but not Valuer.
type uuidStringer [16]byte

func (u uuidStringer) String() string {
	return uuid.UUID(u).String()
}

func TestBindUUIDStringer(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)
	for _, text := range []string{"123e4567-e89b-12d3-a456-426614174000", "923e4567-e89b-12d3-a456-426614174000"} {
		t.Run(text, func(t *testing.T) {
			var got string
			err := db.QueryRow(`SELECT (?::UUID)::VARCHAR`, uuidStringer(uuid.MustParse(text))).Scan(&got)
			require.NoError(t, err)
			require.Equal(t, text, got)
		})
	}
	// A non-Stringer array must not silently bind as a UUID.
	_, err := db.Exec(`SELECT ?::UUID`, [16]byte{})
	require.Error(t, err)
}

func TestBindUUID(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	// Create table with nullable UUID column
	_, err := db.Exec(`CREATE TABLE uuid_test (id INTEGER, uuid_col UUID)`)
	require.NoError(t, err)

	// Test 1: Insert a NULL UUID using (*uuid.UUID)(nil)
	_, err = db.Exec(`INSERT INTO uuid_test VALUES (?, ?)`, 1, (*uuid.UUID)(nil))
	require.NoError(t, err)

	// Test 2: Insert a NULL UUID using nil
	_, err = db.Exec(`INSERT INTO uuid_test VALUES (?, ?)`, 2, nil)
	require.NoError(t, err)

	// Test 3: Insert a valid UUID ptr, to test complex value binding
	u3 := uuid.New()
	testUUID := UUID(u3)
	_, err = db.Exec(`INSERT INTO uuid_test VALUES (?, ?)`, 3, &testUUID)
	require.NoError(t, err)

	// Test 4: Insert a uuid.UUID pointer containing a value, to test Stringer interface
	u4 := uuid.New()
	ptrToUUID := &u4
	_, err = db.Exec(`INSERT INTO uuid_test VALUES (?, ?)`, 4, ptrToUUID)
	require.NoError(t, err)

	// Test 5: Insert a NULL UUID using (*UUID)(nil), whose pointer-receiver Value database/sql calls.
	_, err = db.Exec(`INSERT INTO uuid_test VALUES (?, ?)`, 5, (*UUID)(nil))
	require.NoError(t, err)

	// Verify results by scanning back
	r, err := db.Query(`SELECT id, uuid_col FROM uuid_test ORDER BY id`)
	require.NoError(t, err)
	defer closeRowsWrapper(t, r)

	expectedResults := []struct {
		id   int
		uuid *uuid.UUID
	}{
		{1, nil},
		{2, nil},
		{3, &u3},
		{4, &u4},
		{5, nil},
	}

	resultIndex := 0
	for r.Next() {
		var id int
		var retrievedUUID *uuid.UUID
		err = r.Scan(&id, &retrievedUUID)
		require.NoError(t, err)

		expected := expectedResults[resultIndex]
		require.Equal(t, expected.id, id, "incorrect id")

		if expected.uuid == nil {
			require.Nil(t, retrievedUUID)
		} else {
			require.NotNil(t, retrievedUUID)
			require.Equal(t, *expected.uuid, *retrievedUUID)
		}
		resultIndex++
	}
	require.Equal(t, 5, resultIndex, "incorrect count of results")

	// Verify NULL count
	var nullCount int
	err = db.QueryRow(`SELECT COUNT(*) FROM uuid_test WHERE uuid_col IS NULL`).Scan(&nullCount)
	require.NoError(t, err)
	require.Equal(t, 3, nullCount, "incorrect count of NULLs")
}

// Define a custom type that shadows the string type
type String256 string

// Test that a custom type pointer is handled correctly by the DefaultParameterConverter
func TestInsertCustomTypePtr(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	// Create a table with a VARCHAR column
	createTable(t, db, `CREATE TABLE test_custom_type_ptr(id INTEGER, name VARCHAR)`)

	// Create a value of our custom type
	expected := String256("test string")

	// Insert the custom type pointer into the VARCHAR column
	// Ensures that the custom type is handled by the DefaultParameterConverter
	_, err := db.Exec(`INSERT INTO test_custom_type_ptr VALUES (?, ?)`, 1, &expected)
	require.NoError(t, err)

	// Query the inserted value back
	var id int
	var actual String256
	err = db.QueryRow(`SELECT id, name FROM test_custom_type_ptr WHERE id = ?`, 1).Scan(&id, &actual)
	require.NoError(t, err)

	// Verify the values
	require.Equal(t, 1, id, "incorrect id")
	require.Equal(t, expected, actual, "incorrect value")
}

func TestBindNullableValue(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	// Create a table with a nullable BIGINT/VARCHAR column
	createTable(t, db, `CREATE TABLE nullable_int_test(id BIGINT, name VARCHAR)`)

	// Test inserting a NULL value
	var nullID *int64
	var nullName *string
	_, err := db.Exec(`INSERT INTO nullable_int_test (id, name) VALUES (?, ?) RETURNING id, name`, nil, nil)
	require.NoError(t, err)

	// Query the inserted value back
	err = db.QueryRow(`SELECT id, name FROM nullable_int_test WHERE id IS NULL`).Scan(&nullID, &nullName)
	require.NoError(t, err)

	// Verify the values
	require.Nil(t, nullID, "expected id to be nil")
	require.Nil(t, nullName, "expected name to be nil")

	// Test inserting value pointer
	id := int64(42)
	name := "test name"
	var nonNullID *int64
	var nonNullName *string
	_, err = db.Exec(`INSERT INTO nullable_int_test (id, name) VALUES (?, ?) RETURNING id, name`, &id, &name)
	require.NoError(t, err)

	// Query the inserted value back
	err = db.QueryRow(`SELECT id, name FROM nullable_int_test WHERE id = ?`, id).Scan(&nonNullID, &nonNullName)
	require.NoError(t, err)

	// Verify the values
	require.NotNil(t, nonNullID, "expected id to not be nil")
	require.Equal(t, id, *nonNullID, "incorrect id value")
	require.NotNil(t, nonNullName, "expected name to not be nil")
	require.Equal(t, name, *nonNullName, "incorrect name value")
}

type testUUID string

func (u testUUID) String() string {
	return string(u)
}

type testUUIDList []testUUID

// Value implements driver.Valuer interface
func (l testUUIDList) Value() (driver.Value, error) {
	ss := make([]string, 0, len(l))
	for _, v := range l {
		ss = append(ss, v.String())
	}
	return fmt.Sprintf("[%s]", strings.Join(ss, ",")), nil
}

func TestDriverValuer(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	createTable(t, db, `CREATE TABLE valuer_test (ids UUID [])`)

	list := testUUIDList{
		testUUID("123e4567-e89b-12d3-a456-426614174000"),
		testUUID("3a92e387-4b7d-4098-b273-967d48f6925f"),
	}
	_, err := db.Exec(`INSERT INTO valuer_test (ids) VALUES (?)`, list)
	require.NoError(t, err, "driver.Valuer should work for UUID arrays")

	_, err = db.Exec(`INSERT INTO valuer_test (ids) VALUES (?)`, "[123e4567-e89b-12d3-a456-426614174000,3a92e387-4b7d-4098-b273-967d48f6925f]")
	require.NoError(t, err, "string parameter should work for UUID arrays")

	_, err = db.Exec(`INSERT INTO valuer_test (ids) VALUES (?)`, any("[123e4567-e89b-12d3-a456-426614174000,3a92e387-4b7d-4098-b273-967d48f6925f]"))
	require.NoError(t, err, "any parameter should work for UUID arrays")

	// The list has no driver.Valuer implementation, but its uuid.UUID elements do.
	_, err = db.Exec(`INSERT INTO valuer_test (ids) VALUES (?)`, []uuid.UUID{uuid.MustParse("123e4567-e89b-12d3-a456-426614174000"), uuid.MustParse("3a92e387-4b7d-4098-b273-967d48f6925f")})
	require.NoError(t, err, "driver.Valuer elements should work for UUID arrays")

	var lists, rows int
	require.NoError(t, db.QueryRow(`SELECT count(DISTINCT ids), count(*) FROM valuer_test`).Scan(&lists, &rows))
	require.Equal(t, 1, lists)
	require.Equal(t, 4, rows)
}

func TestDriverValuerNilPointer(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	createTable(t, db, `CREATE TABLE valuer_nil (v VARCHAR, j JSON)`)

	conn := openConnWrapper(t, db, context.Background())
	defer closeConnWrapper(t, conn)

	// database/sql binds a nil pointer to a value-receiver Valuer as NULL before the driver sees it.
	// Callers of the driver statement must get the same result instead of a panic.
	err := conn.Raw(func(driverConn any) error {
		s, innerErr := driverConn.(*Conn).PrepareContext(context.Background(), `INSERT INTO valuer_nil VALUES (?, ?)`)
		require.NoError(t, innerErr)

		var list *testUUIDList
		_, innerErr = s.(*Stmt).ExecContext(context.Background(), []driver.NamedValue{
			{Ordinal: 1, Value: list},
			{Ordinal: 2, Value: list},
		})
		require.NoError(t, innerErr)
		return s.Close()
	})
	require.NoError(t, err)

	var count int
	require.NoError(t, db.QueryRow(`SELECT count(*) FROM valuer_nil WHERE v IS NULL AND j IS NULL`).Scan(&count))
	require.Equal(t, 1, count)
}

func TestMixedTypeSliceBinding(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	createTable(t, db, `CREATE TABLE mixed_slice_test (foo TEXT)`)
	_, err := db.Exec(`INSERT INTO mixed_slice_test VALUES ('hello this is text'), ('other')`)
	require.NoError(t, err)

	sameTypeSlice := []any{"hello this is text", "other"}
	rows, err := db.Query("FROM mixed_slice_test WHERE foo IN ?", sameTypeSlice)
	require.NoError(t, err)
	closeRowsWrapper(t, rows)

	mixedSlice := []any{"hello this is text", 2}

	_, err = db.Query("FROM mixed_slice_test WHERE foo IN ?", mixedSlice)
	require.ErrorContains(t, err, "mixed types in slice: cannot bind VARCHAR (index 0) and BIGINT (index 1)")

	// Same test with named parameters
	_, err = db.Query("FROM mixed_slice_test WHERE foo IN $foo", sql.Named("foo", mixedSlice))
	require.ErrorContains(t, err, "mixed types in slice: cannot bind VARCHAR (index 0) and BIGINT (index 1)")

	nestedMixedSlice := [][]any{{"hello this is text"}, {2}}
	_, err = db.Query("FROM mixed_slice_test WHERE foo IN ?", nestedMixedSlice)
	require.ErrorContains(t, err, "mixed types in slice: cannot bind VARCHAR[] (index 0) and BIGINT[] (index 1)")
}

func TestInsertWithReturningClause(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	_, err := db.Exec(`CREATE SEQUENCE location_id_seq START WITH 1 INCREMENT BY 1`)
	require.NoError(t, err)
	createTable(t, db, `CREATE TABLE location (
		id INTEGER PRIMARY KEY DEFAULT nextval('location_id_seq'),
		name TEXT NOT NULL
	)`)

	// INSERT without RETURNING using Exec
	res, err := db.Exec("INSERT INTO location (name) VALUES (?)", "test1")
	require.NoError(t, err)
	changes, err := res.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(1), changes)

	// INSERT with RETURNING using Exec - RowsAffected is 0 (known limitation)
	res, err = db.Exec("INSERT INTO location (name) VALUES (?) RETURNING id", "test2")
	require.NoError(t, err)
	changes, err = res.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(0), changes)

	// Verify both rows were inserted
	var count int64
	err = db.QueryRow("SELECT COUNT(*) FROM location").Scan(&count)
	require.NoError(t, err)
	require.Equal(t, int64(2), count)

	// QueryRow
	var id int64
	err = db.QueryRow("INSERT INTO location (name) VALUES (?) RETURNING id", "test3").Scan(&id)
	require.NoError(t, err)
	require.Equal(t, int64(3), id)

	// Query
	rows, err := db.Query("INSERT INTO location (name) VALUES (?) RETURNING id", "test4")
	require.NoError(t, err)
	defer closeRowsWrapper(t, rows)
	require.True(t, rows.Next())
	err = rows.Scan(&id)
	require.NoError(t, err)
	require.Equal(t, int64(4), id)
	require.False(t, rows.Next())

	// Prepared statement
	stmt, err := db.Prepare("INSERT INTO location (name) VALUES (?) RETURNING id")
	require.NoError(t, err)
	defer closePreparedWrapper(t, stmt)
	err = stmt.QueryRow("test5").Scan(&id)
	require.NoError(t, err)
	require.Equal(t, int64(5), id)

	// Multiple RETURNING columns
	var name string
	err = db.QueryRow(
		"INSERT INTO location (name) VALUES (?) RETURNING id, name",
		"test6",
	).Scan(&id, &name)
	require.NoError(t, err)
	require.Equal(t, int64(6), id)
	require.Equal(t, "test6", name)

	// Verify final count
	err = db.QueryRow("SELECT COUNT(*) FROM location").Scan(&count)
	require.NoError(t, err)
	require.Equal(t, int64(6), count)
}

func TestRowsAffected(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	createTable(t, db, `CREATE TABLE test_rows (id INTEGER, value TEXT)`)

	// Test INSERT - single row
	res, err := db.Exec("INSERT INTO test_rows VALUES (1, 'a')")
	require.NoError(t, err)
	affected, err := res.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(1), affected)

	// Test INSERT - multiple rows
	res, err = db.Exec("INSERT INTO test_rows VALUES (2, 'b'), (3, 'c'), (4, 'd')")
	require.NoError(t, err)
	affected, err = res.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(3), affected)

	// Test UPDATE - single row
	res, err = db.Exec("UPDATE test_rows SET value = 'updated' WHERE id = 1")
	require.NoError(t, err)
	affected, err = res.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(1), affected)

	// Test UPDATE - multiple rows
	res, err = db.Exec("UPDATE test_rows SET value = 'batch' WHERE id IN (2, 3)")
	require.NoError(t, err)
	affected, err = res.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(2), affected)

	// Test UPDATE - no matching rows
	res, err = db.Exec("UPDATE test_rows SET value = 'none' WHERE id = 999")
	require.NoError(t, err)
	affected, err = res.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(0), affected)

	// Test DELETE - single row
	res, err = db.Exec("DELETE FROM test_rows WHERE id = 4")
	require.NoError(t, err)
	affected, err = res.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(1), affected)

	// Test DELETE - multiple rows
	res, err = db.Exec("DELETE FROM test_rows WHERE id IN (2, 3)")
	require.NoError(t, err)
	affected, err = res.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(2), affected)

	// Test DELETE - no matching rows
	res, err = db.Exec("DELETE FROM test_rows WHERE id = 999")
	require.NoError(t, err)
	affected, err = res.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(0), affected)

	// Verify only row with id=1 remains
	var count int64
	err = db.QueryRow("SELECT COUNT(*) FROM test_rows").Scan(&count)
	require.NoError(t, err)
	require.Equal(t, int64(1), count)
}

func TestInterrupt(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)

	// Long-running query.
	go func() {
		_, err := db.ExecContext(ctx, "CREATE TABLE t AS SELECT range::VARCHAR, random() AS k FROM range(1_000_000_000) ORDER BY k")
		done <- err
	}()

	// Interrupt it.
	time.Sleep(1 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		require.Error(t, err)
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return
		}
		require.ErrorContains(t, err, "INTERRUPT Error: Interrupted!")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "TestInterrupt timed out waiting for query to finish after cancel")
	}
}

func TestPreparedStatementColumnMethods(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	createTable(t, db, `CREATE TABLE test_columns (id INTEGER, name VARCHAR, value DOUBLE, created_at TIMESTAMP)`)

	// Prepare a SELECT statement
	conn := openConnWrapper(t, db, context.Background())
	defer closeConnWrapper(t, conn)

	err := conn.Raw(func(driverConn any) error {
		innerConn := driverConn.(*Conn)
		s, innerErr := innerConn.PrepareContext(context.Background(), `SELECT id, name, value, created_at FROM test_columns`)
		require.NoError(t, innerErr)
		stmt := s.(*Stmt)

		// Test ColumnCount
		count, innerErr := stmt.ColumnCount()
		require.NoError(t, innerErr)
		require.Equal(t, 4, count)

		// Test ColumnName
		name, innerErr := stmt.ColumnName(0)
		require.NoError(t, innerErr)
		require.Equal(t, "id", name)

		name, innerErr = stmt.ColumnName(1)
		require.NoError(t, innerErr)
		require.Equal(t, "name", name)

		name, innerErr = stmt.ColumnName(2)
		require.NoError(t, innerErr)
		require.Equal(t, "value", name)

		name, innerErr = stmt.ColumnName(3)
		require.NoError(t, innerErr)
		require.Equal(t, "created_at", name)

		// Test out of bounds - should return error
		name, innerErr = stmt.ColumnName(-1)
		require.Error(t, innerErr)
		require.ErrorIs(t, innerErr, errAPI)
		require.Empty(t, name)

		name, innerErr = stmt.ColumnName(4)
		require.Error(t, innerErr)
		require.ErrorIs(t, innerErr, errAPI)
		require.Empty(t, name)

		// Test ColumnType
		colType, innerErr := stmt.ColumnType(0)
		require.NoError(t, innerErr)
		require.Equal(t, TYPE_INTEGER, colType)

		colType, innerErr = stmt.ColumnType(1)
		require.NoError(t, innerErr)
		require.Equal(t, TYPE_VARCHAR, colType)

		colType, innerErr = stmt.ColumnType(2)
		require.NoError(t, innerErr)
		require.Equal(t, TYPE_DOUBLE, colType)

		colType, innerErr = stmt.ColumnType(3)
		require.NoError(t, innerErr)
		require.Equal(t, TYPE_TIMESTAMP, colType)

		// Test out of bounds - should return error
		colType, innerErr = stmt.ColumnType(-1)
		require.Error(t, innerErr)
		require.ErrorIs(t, innerErr, errAPI)
		require.Equal(t, TYPE_INVALID, colType)

		colType, innerErr = stmt.ColumnType(4)
		require.Error(t, innerErr)
		require.ErrorIs(t, innerErr, errAPI)
		require.Equal(t, TYPE_INVALID, colType)

		// Test ColumnTypeInfo - should return TypeInfo for each column
		typeInfo, innerErr := stmt.ColumnTypeInfo(0)
		require.NoError(t, innerErr)
		require.NotNil(t, typeInfo)
		require.Equal(t, TYPE_INTEGER, typeInfo.InternalType())

		typeInfo, innerErr = stmt.ColumnTypeInfo(1)
		require.NoError(t, innerErr)
		require.NotNil(t, typeInfo)
		require.Equal(t, TYPE_VARCHAR, typeInfo.InternalType())

		typeInfo, innerErr = stmt.ColumnTypeInfo(2)
		require.NoError(t, innerErr)
		require.NotNil(t, typeInfo)
		require.Equal(t, TYPE_DOUBLE, typeInfo.InternalType())

		typeInfo, innerErr = stmt.ColumnTypeInfo(3)
		require.NoError(t, innerErr)
		require.NotNil(t, typeInfo)
		require.Equal(t, TYPE_TIMESTAMP, typeInfo.InternalType())

		// Test out of bounds - should return error
		typeInfo, innerErr = stmt.ColumnTypeInfo(4)
		require.Error(t, innerErr)
		require.ErrorIs(t, innerErr, errAPI)
		require.Nil(t, typeInfo)

		typeInfo, innerErr = stmt.ColumnTypeInfo(-1)
		require.Error(t, innerErr)
		require.ErrorIs(t, innerErr, errAPI)
		require.Nil(t, typeInfo)

		require.NoError(t, stmt.Close())
		return nil
	})
	require.NoError(t, err)
}

func TestPreparedStatementColumnTypeInfo(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	conn := openConnWrapper(t, db, context.Background())
	defer closeConnWrapper(t, conn)

	// Test with complex types
	err := conn.Raw(func(driverConn any) error {
		innerConn := driverConn.(*Conn)

		// Create a query with ARRAY, LIST, and STRUCT types
		s, innerErr := innerConn.PrepareContext(context.Background(),
			`SELECT [1, 2, 3]::INTEGER[3] AS arr_col,
			        [4, 5, 6] AS list_col,
			        {'x': 10, 'y': 20} AS struct_col`)
		require.NoError(t, innerErr)
		stmt := s.(*Stmt)

		// Test ARRAY column
		typeInfo, innerErr := stmt.ColumnTypeInfo(0)
		require.NoError(t, innerErr)
		require.NotNil(t, typeInfo)
		require.Equal(t, TYPE_ARRAY, typeInfo.InternalType())

		// Assert ARRAY details
		details := typeInfo.Details()
		require.NotNil(t, details)
		arrayDetails, ok := details.(*ArrayDetails)
		require.True(t, ok, "Expected ArrayDetails")
		require.Equal(t, TYPE_INTEGER, arrayDetails.Child.InternalType())
		require.Equal(t, uint64(3), arrayDetails.Size)

		// Test LIST column
		typeInfo, innerErr = stmt.ColumnTypeInfo(1)
		require.NoError(t, innerErr)
		require.NotNil(t, typeInfo)
		require.Equal(t, TYPE_LIST, typeInfo.InternalType())

		// Assert LIST details
		details = typeInfo.Details()
		require.NotNil(t, details)
		listDetails, ok := details.(*ListDetails)
		require.True(t, ok, "Expected ListDetails")
		require.Equal(t, TYPE_INTEGER, listDetails.Child.InternalType())

		// Test STRUCT column
		typeInfo, innerErr = stmt.ColumnTypeInfo(2)
		require.NoError(t, innerErr)
		require.NotNil(t, typeInfo)
		require.Equal(t, TYPE_STRUCT, typeInfo.InternalType())

		// Assert STRUCT details
		details = typeInfo.Details()
		require.NotNil(t, details)
		structDetails, ok := details.(*StructDetails)
		require.True(t, ok, "Expected StructDetails")
		require.Len(t, structDetails.Entries, 2)

		// Check first field 'x'
		require.Equal(t, "x", structDetails.Entries[0].Name())
		require.Equal(t, TYPE_INTEGER, structDetails.Entries[0].Info().InternalType())

		// Check second field 'y'
		require.Equal(t, "y", structDetails.Entries[1].Name())
		require.Equal(t, TYPE_INTEGER, structDetails.Entries[1].Info().InternalType())

		require.NoError(t, stmt.Close())
		return nil
	})
	require.NoError(t, err)

	// Test with DECIMAL type
	err = conn.Raw(func(driverConn any) error {
		innerConn := driverConn.(*Conn)

		s, innerErr := innerConn.PrepareContext(context.Background(), `SELECT 123.45::DECIMAL(10,2) AS dec_col`)
		require.NoError(t, innerErr)
		stmt := s.(*Stmt)

		typeInfo, innerErr := stmt.ColumnTypeInfo(0)
		require.NoError(t, innerErr)
		require.NotNil(t, typeInfo)
		require.Equal(t, TYPE_DECIMAL, typeInfo.InternalType())

		// Assert DECIMAL details
		details := typeInfo.Details()
		require.NotNil(t, details)
		decimalDetails, ok := details.(*DecimalDetails)
		require.True(t, ok, "Expected DecimalDetails")
		require.Equal(t, uint8(10), decimalDetails.Width)
		require.Equal(t, uint8(2), decimalDetails.Scale)

		require.NoError(t, stmt.Close())
		return nil
	})
	require.NoError(t, err)

	// Test with ENUM type
	err = conn.Raw(func(driverConn any) error {
		innerConn := driverConn.(*Conn)

		// Create an ENUM type first
		_, innerErr := innerConn.ExecContext(context.Background(),
			`CREATE TYPE mood AS ENUM ('happy', 'sad', 'neutral')`, nil)
		require.NoError(t, innerErr)

		s, innerErr := innerConn.PrepareContext(context.Background(),
			`SELECT 'happy'::mood AS mood_col`)
		require.NoError(t, innerErr)
		stmt := s.(*Stmt)

		typeInfo, innerErr := stmt.ColumnTypeInfo(0)
		require.NoError(t, innerErr)
		require.NotNil(t, typeInfo)
		require.Equal(t, TYPE_ENUM, typeInfo.InternalType())

		// Assert ENUM details
		details := typeInfo.Details()
		require.NotNil(t, details)
		enumDetails, ok := details.(*EnumDetails)
		require.True(t, ok, "Expected EnumDetails")
		require.Equal(t, []string{"happy", "sad", "neutral"}, enumDetails.Values)

		require.NoError(t, stmt.Close())
		return nil
	})
	require.NoError(t, err)

	// Test with MAP type
	err = conn.Raw(func(driverConn any) error {
		innerConn := driverConn.(*Conn)

		s, innerErr := innerConn.PrepareContext(context.Background(),
			`SELECT MAP([1, 2], ['a', 'b']) AS map_col`)
		require.NoError(t, innerErr)
		stmt := s.(*Stmt)

		typeInfo, innerErr := stmt.ColumnTypeInfo(0)
		require.NoError(t, innerErr)
		require.NotNil(t, typeInfo)
		require.Equal(t, TYPE_MAP, typeInfo.InternalType())

		// Assert MAP details
		details := typeInfo.Details()
		require.NotNil(t, details)
		mapDetails, ok := details.(*MapDetails)
		require.True(t, ok, "Expected MapDetails")
		require.Equal(t, TYPE_INTEGER, mapDetails.Key.InternalType())
		require.Equal(t, TYPE_VARCHAR, mapDetails.Value.InternalType())

		require.NoError(t, stmt.Close())
		return nil
	})
	require.NoError(t, err)

	// Test with nested types: LIST of STRUCTs
	err = conn.Raw(func(driverConn any) error {
		innerConn := driverConn.(*Conn)

		s, innerErr := innerConn.PrepareContext(context.Background(),
			`SELECT [{'id': 1, 'name': 'Alice'}, {'id': 2, 'name': 'Bob'}] AS list_struct_col`)
		require.NoError(t, innerErr)
		stmt := s.(*Stmt)

		typeInfo, innerErr := stmt.ColumnTypeInfo(0)
		require.NoError(t, innerErr)
		require.NotNil(t, typeInfo)
		require.Equal(t, TYPE_LIST, typeInfo.InternalType())

		// Assert LIST details
		details := typeInfo.Details()
		require.NotNil(t, details)
		listDetails, ok := details.(*ListDetails)
		require.True(t, ok, "Expected ListDetails")
		require.Equal(t, TYPE_STRUCT, listDetails.Child.InternalType())

		// Assert nested STRUCT details
		structDetails, ok := listDetails.Child.Details().(*StructDetails)
		require.True(t, ok, "Expected StructDetails for nested type")
		require.Len(t, structDetails.Entries, 2)
		require.Equal(t, "id", structDetails.Entries[0].Name())
		require.Equal(t, TYPE_INTEGER, structDetails.Entries[0].Info().InternalType())
		require.Equal(t, "name", structDetails.Entries[1].Name())
		require.Equal(t, TYPE_VARCHAR, structDetails.Entries[1].Info().InternalType())

		require.NoError(t, stmt.Close())
		return nil
	})
	require.NoError(t, err)
}

func TestPreparedStatementColumnTypeInfoAliases(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	tests := []struct {
		name  string
		query string
		want  []string
	}{
		{name: "scalar", query: `SELECT '{"a":1}'::JSON`, want: []string{"VARCHAR:JSON"}},
		{name: "list child", query: `SELECT ['{"a":1}'::JSON]`, want: []string{"LIST:", "VARCHAR:JSON"}},
		{name: "array child", query: `SELECT ['{"a":1}'::JSON]::JSON[1]`, want: []string{"ARRAY:", "VARCHAR:JSON"}},
		{name: "struct child", query: `SELECT {'k': '{"a":1}'::JSON}`, want: []string{"STRUCT:", "VARCHAR:JSON"}},
		{name: "map value", query: `SELECT MAP {'k': '{"a":1}'::JSON}`, want: []string{"MAP:", "VARCHAR:", "VARCHAR:JSON"}},
		{name: "union member", query: `SELECT union_value(a := '{"a":1}'::JSON)`, want: []string{"UNION:", "VARCHAR:JSON"}},
		{name: "empty alias", query: `SELECT 'plain'::VARCHAR`, want: []string{"VARCHAR:"}},
		{name: "unbound parameter result", query: `SELECT ?::JSON`, want: []string{"VARCHAR:JSON"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			info := columnTypeInfo(t, db, tt.query)
			require.Equal(t, tt.want, typeInfoAliasTree(info))

			logicalType := info.logicalType()
			defer mapping.DestroyLogicalType(&logicalType)
			roundTripped, err := newTypeInfoFromLogicalType(logicalType)
			require.NoError(t, err)
			require.Equal(t, tt.want, typeInfoAliasTree(roundTripped))
		})
	}
}

// columnTypeInfo returns the TypeInfo of the first result column of the prepared query.
func columnTypeInfo(t *testing.T, db *sql.DB, query string) TypeInfo {
	t.Helper()

	conn := openConnWrapper(t, db, context.Background())
	defer closeConnWrapper(t, conn)

	var info TypeInfo
	err := conn.Raw(func(driverConn any) (retErr error) {
		stmt, err := driverConn.(*Conn).PrepareContext(context.Background(), query)
		if err != nil {
			return err
		}
		defer func() { retErr = errors.Join(retErr, stmt.Close()) }()

		info, err = stmt.(*Stmt).ColumnTypeInfo(0)
		return err
	})
	require.NoError(t, err)
	return info
}

func typeInfoAliasTree(info TypeInfo) []string {
	aliases := []string{typeToStringMap[info.InternalType()] + ":" + info.Alias()}
	switch details := info.Details().(type) {
	case *ListDetails:
		aliases = append(aliases, typeInfoAliasTree(details.Child)...)
	case *ArrayDetails:
		aliases = append(aliases, typeInfoAliasTree(details.Child)...)
	case *MapDetails:
		aliases = append(aliases, typeInfoAliasTree(details.Key)...)
		aliases = append(aliases, typeInfoAliasTree(details.Value)...)
	case *StructDetails:
		for _, entry := range details.Entries {
			aliases = append(aliases, typeInfoAliasTree(entry.Info())...)
		}
	case *UnionDetails:
		for _, member := range details.Members {
			aliases = append(aliases, typeInfoAliasTree(member.Type)...)
		}
	}
	return aliases
}

func TestVariantColumnType(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	conn := openConnWrapper(t, db, context.Background())
	defer closeConnWrapper(t, conn)

	err := conn.Raw(func(driverConn any) error {
		innerConn := driverConn.(*Conn)

		s, innerErr := innerConn.PrepareContext(context.Background(), `SELECT {'a': 42}::VARIANT AS variant_col`)
		require.NoError(t, innerErr)
		stmt := s.(*Stmt)

		colType, innerErr := stmt.ColumnType(0)
		require.NoError(t, innerErr)
		require.Equal(t, TYPE_VARIANT, colType)

		typeInfo, innerErr := stmt.ColumnTypeInfo(0)
		require.NoError(t, innerErr)
		require.NotNil(t, typeInfo)
		require.Equal(t, TYPE_VARIANT, typeInfo.InternalType())

		require.NoError(t, stmt.Close())
		return nil
	})
	require.NoError(t, err)

	rows, err := db.Query(`SELECT {'a': 42}::VARIANT AS variant_col`)
	require.NoError(t, err)
	defer closeRowsWrapper(t, rows)

	columnTypes, err := rows.ColumnTypes()
	require.NoError(t, err)
	require.Len(t, columnTypes, 1)
	require.Equal(t, "VARIANT", columnTypes[0].DatabaseTypeName())

	require.False(t, rows.Next())
	require.ErrorContains(t, rows.Err(), "unsupported data type: VARIANT")
}

func TestNestedVariantColumnScanUnsupported(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	tests := []struct {
		name  string
		query string
	}{
		{name: "list", query: `SELECT [123::VARIANT] AS variant_list`},
		{name: "struct", query: `SELECT {'v': 123::VARIANT} AS variant_struct`},
		{name: "map", query: `SELECT map(['v'], [123::VARIANT]) AS variant_map`},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rows, err := db.Query(tc.query)
			require.NoError(t, err)
			defer closeRowsWrapper(t, rows)

			require.False(t, rows.Next())
			require.ErrorContains(t, rows.Err(), "unsupported data type: VARIANT")
		})
	}
}

func TestVariantParameterBindUnsupported(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	_, err := db.Exec(`CREATE TABLE test (variant_col VARIANT)`)
	require.NoError(t, err)

	_, err = db.Exec(`INSERT INTO test VALUES (?)`, "hello")
	require.ErrorContains(t, err, "unsupported data type: VARIANT")
	require.ErrorContains(t, err, "index: 1")
}

func TestPreparedStatementAmbiguousColumnTypes(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	conn := openConnWrapper(t, db, context.Background())
	defer closeConnWrapper(t, conn)

	// Test cases where column types cannot be resolved
	err := conn.Raw(func(driverConn any) error {
		innerConn := driverConn.(*Conn)

		// Test 1: VALUES clause without type casting - ambiguous types
		s, innerErr := innerConn.PrepareContext(context.Background(), `SELECT * FROM (VALUES (?, ?)) t(a, b)`)
		require.NoError(t, innerErr)
		stmt := s.(*Stmt)

		// When columns have ambiguous types, count becomes 1
		count, innerErr := stmt.ColumnCount()
		require.NoError(t, innerErr)
		require.Equal(t, 1, count)

		// Column type should be INVALID
		colType, innerErr := stmt.ColumnType(0)
		require.NoError(t, innerErr)
		require.Equal(t, TYPE_INVALID, colType)

		// Out of bounds access - should return error
		colType, innerErr = stmt.ColumnType(1)
		require.Error(t, innerErr)
		require.ErrorIs(t, innerErr, errAPI)
		require.Equal(t, TYPE_INVALID, colType)

		require.NoError(t, stmt.Close())
		return nil
	})
	require.NoError(t, err)

	// Test 2: Direct parameter selection - all ambiguous
	err = conn.Raw(func(driverConn any) error {
		innerConn := driverConn.(*Conn)

		s, innerErr := innerConn.PrepareContext(context.Background(), `SELECT ?, ?, ? + ?`)
		require.NoError(t, innerErr)
		stmt := s.(*Stmt)

		// When columns have ambiguous types, count becomes 1
		count, innerErr := stmt.ColumnCount()
		require.NoError(t, innerErr)
		require.Equal(t, 1, count)

		// Column type should be INVALID
		colType, innerErr := stmt.ColumnType(0)
		require.NoError(t, innerErr)
		require.Equal(t, TYPE_INVALID, colType)

		require.NoError(t, stmt.Close())
		return nil
	})
	require.NoError(t, err)

	// Test 3: Mixed known and unknown types
	createTable(t, db, `CREATE TABLE test_mixed (id INTEGER, value VARCHAR)`)

	err = conn.Raw(func(driverConn any) error {
		innerConn := driverConn.(*Conn)

		s, innerErr := innerConn.PrepareContext(context.Background(), `SELECT id, value, ? AS param_col FROM test_mixed`)
		require.NoError(t, innerErr)
		stmt := s.(*Stmt)

		// When any column has ambiguous type, count becomes 1
		count, innerErr := stmt.ColumnCount()
		require.NoError(t, innerErr)
		require.Equal(t, 1, count)

		// All column types become INVALID
		colType, innerErr := stmt.ColumnType(0)
		require.NoError(t, innerErr)
		require.Equal(t, TYPE_INVALID, colType)

		require.NoError(t, stmt.Close())
		return nil
	})
	require.NoError(t, err)
}

func TestTimestampBinding(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	startTime := time.Date(2026, 1, 8, 12, 0, 0, 0, time.UTC)
	endTime := time.Date(2026, 1, 8, 13, 0, 0, 0, time.UTC)

	loc, err := time.LoadLocation("America/New_York")
	require.NoError(t, err)

	startTimeNY := time.Date(2026, 1, 8, 7, 0, 0, 0, loc)
	endTimeNY := time.Date(2026, 1, 8, 8, 0, 0, 0, loc)

	// Interpolated query returns 13 rows
	interpolatedQuery := fmt.Sprintf(`
		SELECT COUNT(*) FROM generate_series(
			time_bucket(INTERVAL '5 minutes', '%s'::timestamptz),
			'%s'::timestamptz,
			INTERVAL '5 minutes'
		) AS t(epoch_ts)
	`, startTime.Format(time.RFC3339), endTime.Format(time.RFC3339))

	var expectedCount int

	err = db.QueryRow(interpolatedQuery).Scan(&expectedCount)
	require.NoError(t, err)
	require.Equal(t, 13, expectedCount)

	// Bound query returns 73 rows with parameters without the fix.
	boundedQuery := `
		SELECT COUNT(*) FROM generate_series(
			time_bucket(INTERVAL '5 minutes', ?::timestamptz),
			?::timestamptz,
			INTERVAL '5 minutes'
		) AS t(epoch_ts)
	`

	err = db.QueryRow(boundedQuery, startTime, endTime).Scan(&expectedCount)
	require.NoError(t, err)
	require.Equal(t, 13, expectedCount)

	err = db.QueryRow(boundedQuery, startTimeNY, endTimeNY).Scan(&expectedCount)
	require.NoError(t, err)
	require.Equal(t, 13, expectedCount)
}

var nullByteStringTestCases = []struct {
	name  string
	input string
}{
	{"multiple nulls", "a\x00b\x00c\x00"},
	{"null in middle", "Hello\x00World"},
	{"null after first char", "A\x00BCDEFG"},
	{"only null", "\x00"},
	{"null at start", "\x00Hello"},
	{"null at end", "Hello\x00"},
}

type nullByteStringer string

func (s nullByteStringer) String() string {
	return string(s)
}

func TestBindStringWithNullBytes(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	createTable(t, db, `CREATE TABLE null_byte_test (id INTEGER PRIMARY KEY, text_value VARCHAR)`)

	for i, tc := range nullByteStringTestCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := db.Exec("INSERT INTO null_byte_test (id, text_value) VALUES (?, ?)", i, tc.input)
			require.NoError(t, err)

			var got string
			err = db.QueryRow("SELECT text_value FROM null_byte_test WHERE id = ?", i).Scan(&got)
			require.NoError(t, err)
			require.Equal(t, tc.input, got)
			require.Len(t, got, len(tc.input))
		})
	}
}

func TestBindStringListWithNullBytes(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	for _, tc := range nullByteStringTestCases {
		t.Run(tc.name, func(t *testing.T) {
			var got Composite[[]string]
			err := db.QueryRow(`SELECT ?::VARCHAR[]`, []string{tc.input}).Scan(&got)
			require.NoError(t, err)
			require.Equal(t, []string{tc.input}, got.Get())
			require.Len(t, got.Get()[0], len(tc.input))
		})
	}
}

func TestBindStringerWithNullBytes(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	for _, tc := range nullByteStringTestCases {
		t.Run(tc.name, func(t *testing.T) {
			var got string
			err := db.QueryRow(`SELECT ?`, nullByteStringer(tc.input)).Scan(&got)
			require.NoError(t, err)
			require.Equal(t, tc.input, got)
			require.Len(t, got, len(tc.input))
		})
	}
}

func TestBindBlobWithNullBytes(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	createTable(t, db, `CREATE TABLE blob_null_test (id INTEGER, data BLOB)`)

	// []byte binds via BindBlob which handles binary data correctly
	input := []byte("Hello\x00World\x00!")

	_, err := db.Exec("INSERT INTO blob_null_test VALUES (1, ?)", input)
	require.NoError(t, err)

	var got []byte
	err = db.QueryRow("SELECT data FROM blob_null_test WHERE id = 1").Scan(&got)
	require.NoError(t, err)
	require.Equal(t, input, got)
}

func TestBindCompositeNullElements(t *testing.T) {
	tests := []struct {
		name  string
		query string
		arg   any
		want  []any
	}{
		{name: "list interior null", query: "SELECT ?::INTEGER[]", arg: []any{int32(1), nil, int32(2)}, want: []any{int32(1), nil, int32(2)}},
		{name: "list leading null", query: "SELECT ?::INTEGER[]", arg: []any{nil, int32(2)}, want: []any{nil, int32(2)}},
		{name: "list trailing null", query: "SELECT ?::INTEGER[]", arg: []any{int32(1), nil}, want: []any{int32(1), nil}},
		{name: "list all null", query: "SELECT ?::INTEGER[]", arg: []any{nil, nil}, want: []any{nil, nil}},
		{name: "list typed nil", query: "SELECT ?::INTEGER[]", arg: []any{int32(1), (*int32)(nil), int32(2)}, want: []any{int32(1), nil, int32(2)}},
		{name: "list typed nil and empty child", query: "SELECT ?::INTEGER[][]", arg: []any{[]int32(nil), []int32{}}, want: []any{nil, []any{}}},
		{name: "array interior null", query: "SELECT ?::INTEGER[3]", arg: [3]any{int32(1), nil, int32(2)}, want: []any{int32(1), nil, int32(2)}},
		{name: "array typed nil and empty child", query: "SELECT ?::INTEGER[][2]", arg: [2]any{[]int32(nil), []int32{}}, want: []any{nil, []any{}}},
		{name: "non-null control", query: "SELECT ?::INTEGER[]", arg: []any{int32(1), int32(2)}, want: []any{int32(1), int32(2)}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db := openDbWrapper(t, "")
			defer closeDbWrapper(t, db)
			var got Composite[[]any]
			err := db.QueryRow(tt.query, tt.arg).Scan(&got)
			require.NoError(t, err)
			require.Equal(t, tt.want, got.Get())
		})
	}
}

func TestBindPointerElements(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	one, two := int64(1), int64(2)
	onePtr := &one
	key, text := "k", "x"
	list := []int64{1}
	id := UUID(uuid.MustParse("123e4567-e89b-12d3-a456-426614174000"))

	// Pointers bind the values they point to, or NULL if nil.
	tests := []struct {
		name  string
		query string
		arg   any
		want  any
	}{
		{name: "list", query: "SELECT ?::BIGINT[]", arg: []*int64{&one, nil, &two}, want: []any{int64(1), nil, int64(2)}},
		{name: "list in any", query: "SELECT ?::BIGINT[]", arg: []any{&one, (*int64)(nil)}, want: []any{int64(1), nil}},
		{name: "pointer to pointer", query: "SELECT ?::BIGINT[]", arg: []**int64{&onePtr}, want: []any{int64(1)}},
		{name: "nested list", query: "SELECT ?::BIGINT[][]", arg: [][]*int64{{&one, nil}, nil}, want: []any{[]any{int64(1), nil}, nil}},
		{name: "list of list pointers", query: "SELECT ?::BIGINT[][]", arg: []*[]int64{&list, nil}, want: []any{[]any{int64(1)}, nil}},
		{name: "array", query: "SELECT ?::BIGINT[2]", arg: [2]*int64{&one, nil}, want: []any{int64(1), nil}},
		{name: "struct fields", query: "SELECT ?::STRUCT(a BIGINT, b VARCHAR, c VARCHAR)", arg: map[string]any{"a": &one, "b": &text, "c": (*string)(nil)}, want: map[string]any{"a": int64(1), "b": "x", "c": nil}},
		{name: "map key and value", query: "SELECT ?::MAP(VARCHAR, BIGINT)", arg: OrderedMap{[]any{&key, "n"}, []any{&one, (*int64)(nil)}}, want: OrderedMap{[]any{"k", "n"}, []any{int64(1), nil}}},
		{name: "Map value", query: "SELECT ?::MAP(VARCHAR, BIGINT)", arg: Map{"k": &one}, want: OrderedMap{[]any{"k"}, []any{int64(1)}}},
		{name: "big.Int", query: "SELECT ?::HUGEINT[]", arg: []*big.Int{big.NewInt(1), nil}, want: []any{big.NewInt(1), nil}},
		{name: "UUID", query: "SELECT ?::UUID[]", arg: []*UUID{&id, nil}, want: []any{id[:], nil}},
		{name: "inferred nested list", query: "SELECT ?", arg: [][]*int64{{&one, nil}}, want: []any{[]any{int64(1), nil}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got any
			require.NoError(t, db.QueryRow(tt.query, tt.arg).Scan(&got))
			require.Equal(t, tt.want, got)
		})
	}
}

type jsonTextValuer []byte

func (v jsonTextValuer) Value() (driver.Value, error) {
	return string(v), nil
}

type testNullable[T any] struct {
	V     T
	Valid bool
}

func (n testNullable[T]) Value() (driver.Value, error) {
	if !n.Valid {
		return nil, nil
	}
	return n.V, nil
}

type (
	namedInt16 int16
	namedBytes []byte
)

func TestBindValuerElements(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	id := uuid.MustParse("123e4567-e89b-12d3-a456-426614174000")

	// database/sql converts only top-level arguments, so the driver converts nested ones.
	tests := []struct {
		name  string
		query string
		arg   any
		want  any
	}{
		{name: "sql.Null list", query: "SELECT ?::BIGINT[]", arg: []sql.Null[int64]{{V: 1, Valid: true}, {}}, want: []any{int64(1), nil}},
		{name: "int64 Value into INTEGER", query: "SELECT ?::INTEGER[]", arg: []sql.NullInt32{{Int32: 1, Valid: true}, {}}, want: []any{int32(1), nil}},
		{name: "float64 Value into FLOAT", query: "SELECT ?::FLOAT[]", arg: []sql.NullFloat64{{Float64: 0.5, Valid: true}}, want: []any{float32(0.5)}},
		{name: "custom nullable list", query: "SELECT ?::VARCHAR[]", arg: []testNullable[string]{{V: "a", Valid: true}, {}}, want: []any{"a", nil}},
		{name: "pointers to Valuers", query: "SELECT ?::BIGINT[]", arg: []*sql.NullInt64{{Int64: 1, Valid: true}, nil}, want: []any{int64(1), nil}},
		{name: "array", query: "SELECT ?::BIGINT[2]", arg: [2]sql.NullInt64{{Int64: 1, Valid: true}}, want: []any{int64(1), nil}},
		{name: "nested list", query: "SELECT ?::BIGINT[][]", arg: [][]sql.NullInt64{{{Int64: 1, Valid: true}, {}}}, want: []any{[]any{int64(1), nil}}},
		{name: "struct fields", query: "SELECT ?::STRUCT(a BIGINT, b VARCHAR)", arg: map[string]any{"a": sql.NullInt64{Int64: 1, Valid: true}, "b": sql.NullString{}}, want: map[string]any{"a": int64(1), "b": nil}},
		{name: "map key and value", query: "SELECT ?::MAP(VARCHAR, BIGINT)", arg: OrderedMap{[]any{sql.NullString{String: "k", Valid: true}}, []any{sql.NullInt64{}}}, want: OrderedMap{[]any{"k"}, []any{nil}}},
		{name: "Map value", query: "SELECT ?::MAP(VARCHAR, BIGINT)", arg: Map{"k": sql.NullInt64{Int64: 1, Valid: true}}, want: OrderedMap{[]any{"k"}, []any{int64(1)}}},
		{name: "JSON documents", query: "SELECT (?::JSON[])::VARCHAR", arg: []jsonTextValuer{jsonTextValuer(`{"a":1}`), nil}, want: `[{"a":1}, NULL]`},
		{name: "uuid.UUID", query: "SELECT ?::UUID[]", arg: []uuid.UUID{id}, want: []any{id[:]}},
		{name: "named string", query: "SELECT ?::VARCHAR[]", arg: []namedVarchar{"a"}, want: []any{"a"}},
		{name: "named integer", query: "SELECT ?::SMALLINT[]", arg: []namedInt16{1}, want: []any{int16(1)}},
		{name: "named byte slice", query: "SELECT ?::VARCHAR[]", arg: []namedBytes{namedBytes("x")}, want: []any{"x"}},
		{name: "integer size", query: "SELECT ?::INTEGER[]", arg: []int{1}, want: []any{int32(1)}},
		{name: "inferred sql.Null list", query: "SELECT ?", arg: []sql.NullInt64{{Int64: 1, Valid: true}, {}}, want: []any{int64(1), nil}},
		{name: "inferred JSON documents", query: "SELECT ?", arg: []jsonTextValuer{jsonTextValuer(`{"a":1}`)}, want: []any{`{"a":1}`}},
		{name: "inferred named types", query: "SELECT ?", arg: []any{namedInt16(1), namedInt16(2)}, want: []any{int16(1), int16(2)}},
		{name: "inferred named byte slice", query: "SELECT ?", arg: []namedBytes{namedBytes("x")}, want: []any{"x"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got any
			require.NoError(t, db.QueryRow(tt.query, tt.arg).Scan(&got))
			require.Equal(t, tt.want, got)
		})
	}

	t.Run("JSON column", func(t *testing.T) {
		createTable(t, db, `CREATE TABLE json_lists (j JSON[])`)
		docs := []jsonTextValuer{jsonTextValuer(`{"a":1}`), nil}
		_, err := db.Exec(`INSERT INTO json_lists VALUES (?)`, docs)
		require.NoError(t, err)
		_, err = db.Exec(`INSERT INTO json_lists SELECT ?`, docs)
		require.NoError(t, err)

		var got []string
		rows, err := db.Query(`SELECT j::VARCHAR FROM json_lists`)
		require.NoError(t, err)
		defer closeRowsWrapper(t, rows)
		for rows.Next() {
			var s string
			require.NoError(t, rows.Scan(&s))
			got = append(got, s)
		}
		require.NoError(t, rows.Err())
		require.Equal(t, []string{`[{"a":1}, NULL]`, `[{"a":1}, NULL]`}, got)
	})
}

func TestBindElementConversionErrors(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	tests := []struct {
		name  string
		query string
		arg   any
		want  string
	}{
		{name: "Valuer error", query: "SELECT ?::BIGINT[]", arg: []any{typedErrValuer{}}, want: "typed valuer error"},
		{name: "inferred Valuer error", query: "SELECT ?", arg: []any{typedErrValuer{}}, want: "typed valuer error"},
		{name: "struct field Valuer error", query: "SELECT ?::STRUCT(a BIGINT)", arg: map[string]any{"a": typedErrValuer{}}, want: "typed valuer error"},
		{name: "map key Valuer error", query: "SELECT ?::MAP(BIGINT, BIGINT)", arg: OrderedMap{[]any{typedErrValuer{}}, []any{int64(1)}}, want: "typed valuer error"},
		{name: "integer out of range", query: "SELECT ?::TINYINT[]", arg: []int{300}, want: "cannot convert 300 to TINYINT"},
		{name: "invalid UUID text", query: "SELECT ?::UUID[]", arg: []string{"not a UUID"}, want: "invalid UUID"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got any
			err := db.QueryRow(tt.query, tt.arg).Scan(&got)
			require.ErrorContains(t, err, tt.want)
		})
	}
}

func TestBindListElementTypeMismatch(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	tests := []struct {
		name  string
		query string
		arg   any
		want  string
	}{
		{name: "int32 into inferred VARCHAR[]", query: `SELECT list_contains(?, e) FROM (VALUES ('A')) t(e)`, arg: []any{int32(1)}, want: "cannot cast int32 to VARCHAR"},
		{name: "string into INTEGER[]", query: `SELECT ?::INTEGER[]`, arg: []any{"a"}, want: "cannot cast string to INTEGER"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got any
			err := db.QueryRow(tt.query, tt.arg).Scan(&got)
			require.ErrorContains(t, err, tt.want)
		})
	}
}

func TestBindInferredListNullElements(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	tests := []struct {
		name     string
		arg      any
		wantType string
		want     []any
	}{
		{name: "leading null", arg: []any{nil, "a"}, wantType: "VARCHAR[]", want: []any{nil, "a"}},
		{name: "trailing null", arg: []any{"a", nil}, wantType: "VARCHAR[]", want: []any{"a", nil}},
		{name: "null between integers", arg: []any{int64(1), nil, int64(2)}, wantType: "BIGINT[]", want: []any{int64(1), nil, int64(2)}},
		{name: "all null", arg: []any{nil, nil}, wantType: `"NULL"[]`, want: []any{nil, nil}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var typ string
			var got Composite[[]any]
			require.NoError(t, db.QueryRow(`SELECT typeof(?), ?`, tt.arg, tt.arg).Scan(&typ, &got))
			require.Equal(t, tt.wantType, typ)
			require.Equal(t, tt.want, got.Get())
		})
	}

	t.Run("mixed non-null types", func(t *testing.T) {
		var got Composite[[]any]
		err := db.QueryRow(`SELECT ?`, []any{nil, "a", int64(1)}).Scan(&got)
		require.ErrorContains(t, err, "mixed types in slice")
	})
}

func TestBindStructNullFields(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	tests := []struct {
		name  string
		query string
		arg   map[string]any
		want  map[string]any
	}{
		{name: "nil field", query: "SELECT ?::STRUCT(a INTEGER, b VARCHAR)", arg: map[string]any{"a": nil, "b": "x"}, want: map[string]any{"a": nil, "b": "x"}},
		{name: "typed nil field", query: "SELECT ?::STRUCT(a INTEGER, b VARCHAR)", arg: map[string]any{"a": (*int32)(nil), "b": "x"}, want: map[string]any{"a": nil, "b": "x"}},
		{name: "missing field", query: "SELECT ?::STRUCT(a INTEGER, b VARCHAR)", arg: map[string]any{"b": "x"}, want: map[string]any{"a": nil, "b": "x"}},
		{name: "nil nested struct", query: "SELECT ?::STRUCT(s STRUCT(a INTEGER))", arg: map[string]any{"s": nil}, want: map[string]any{"s": nil}},
		{name: "nil nested list", query: "SELECT ?::STRUCT(l INTEGER[])", arg: map[string]any{"l": nil}, want: map[string]any{"l": nil}},
		{name: "typed nil nested list", query: "SELECT ?::STRUCT(l INTEGER[])", arg: map[string]any{"l": []int32(nil)}, want: map[string]any{"l": nil}},
		{name: "empty nested list", query: "SELECT ?::STRUCT(l INTEGER[])", arg: map[string]any{"l": []int32{}}, want: map[string]any{"l": []any{}}},
		{name: "typed nil nested struct", query: "SELECT ?::STRUCT(s STRUCT(a INTEGER))", arg: map[string]any{"s": map[string]any(nil)}, want: map[string]any{"s": nil}},
		{name: "empty nested struct", query: "SELECT ?::STRUCT(s STRUCT(a INTEGER))", arg: map[string]any{"s": map[string]any{}}, want: map[string]any{"s": map[string]any{"a": nil}}},
		{name: "typed nil nested map", query: "SELECT ?::STRUCT(m MAP(VARCHAR, INTEGER))", arg: map[string]any{"m": Map(nil)}, want: map[string]any{"m": nil}},
		{name: "empty nested map", query: "SELECT ?::STRUCT(m MAP(VARCHAR, INTEGER))", arg: map[string]any{"m": Map{}}, want: map[string]any{"m": OrderedMap{}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got Composite[map[string]any]
			require.NoError(t, db.QueryRow(tt.query, tt.arg).Scan(&got))
			require.Equal(t, tt.want, got.Get())
		})
	}
}

func TestBindMapNullValues(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	tests := []struct {
		name  string
		query string
		arg   any
		want  OrderedMap
	}{
		{name: "nil value", query: "SELECT ?::MAP(VARCHAR, INTEGER)", arg: OrderedMap{[]any{"a", "b"}, []any{int32(1), nil}}, want: OrderedMap{[]any{"a", "b"}, []any{int32(1), nil}}},
		{name: "typed nil value", query: "SELECT ?::MAP(VARCHAR, INTEGER)", arg: OrderedMap{[]any{"a"}, []any{(*int32)(nil)}}, want: OrderedMap{[]any{"a"}, []any{nil}}},
		{name: "nil value in Map", query: "SELECT ?::MAP(VARCHAR, INTEGER)", arg: Map{"a": nil}, want: OrderedMap{[]any{"a"}, []any{nil}}},
		{name: "nil nested list value", query: "SELECT ?::MAP(VARCHAR, INTEGER[])", arg: OrderedMap{[]any{"a"}, []any{nil}}, want: OrderedMap{[]any{"a"}, []any{nil}}},
		{name: "typed nil nested list value", query: "SELECT ?::MAP(VARCHAR, INTEGER[])", arg: OrderedMap{[]any{"a"}, []any{[]int32(nil)}}, want: OrderedMap{[]any{"a"}, []any{nil}}},
		{name: "empty nested list value", query: "SELECT ?::MAP(VARCHAR, INTEGER[])", arg: OrderedMap{[]any{"a"}, []any{[]int32{}}}, want: OrderedMap{[]any{"a"}, []any{[]any{}}}},
		{name: "typed nil nested struct value", query: "SELECT ?::MAP(VARCHAR, STRUCT(a INTEGER))", arg: OrderedMap{[]any{"a"}, []any{map[string]any(nil)}}, want: OrderedMap{[]any{"a"}, []any{nil}}},
		{name: "empty nested struct value", query: "SELECT ?::MAP(VARCHAR, STRUCT(a INTEGER))", arg: OrderedMap{[]any{"a"}, []any{map[string]any{}}}, want: OrderedMap{[]any{"a"}, []any{map[string]any{"a": nil}}}},
		{name: "typed nil nested map value", query: "SELECT ?::MAP(VARCHAR, MAP(VARCHAR, INTEGER))", arg: OrderedMap{[]any{"a"}, []any{Map(nil)}}, want: OrderedMap{[]any{"a"}, []any{nil}}},
		{name: "empty nested map value", query: "SELECT ?::MAP(VARCHAR, MAP(VARCHAR, INTEGER))", arg: OrderedMap{[]any{"a"}, []any{Map{}}}, want: OrderedMap{[]any{"a"}, []any{OrderedMap{}}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got OrderedMap
			require.NoError(t, db.QueryRow(tt.query, tt.arg).Scan(&got))
			require.Equal(t, tt.want, got)
		})
	}
}

func TestBindMapNullKeys(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	tests := []struct {
		name  string
		query string
		key   any
	}{
		{name: "nil key", query: "SELECT ?::MAP(VARCHAR, INTEGER)", key: nil},
		{name: "typed nil pointer key", query: "SELECT ?::MAP(VARCHAR, INTEGER)", key: (*string)(nil)},
		{name: "NULL Valuer key", query: "SELECT ?::MAP(VARCHAR, INTEGER)", key: sql.NullString{}},
		{name: "typed nil list key", query: "SELECT ?::MAP(INTEGER[], INTEGER)", key: []int32(nil)},
		{name: "typed nil struct key", query: "SELECT ?::MAP(STRUCT(a INTEGER), INTEGER)", key: map[string]any(nil)},
		{name: "typed nil map key", query: "SELECT ?::MAP(MAP(VARCHAR, INTEGER), INTEGER)", key: Map(nil)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got OrderedMap
			err := db.QueryRow(tt.query, OrderedMap{[]any{tt.key}, []any{int32(1)}}).Scan(&got)
			require.ErrorIs(t, err, errNullMapKey)
		})
	}
}

func TestBindTopLevelNilAndEmptyContainers(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	// Nil containers bind as NULL with either an explicit or inferred SQL type.
	tests := []struct {
		name  string
		query string
		arg   any
		want  any
	}{
		{name: "nil list", query: "SELECT ?::INTEGER[]", arg: nil, want: nil},
		{name: "typed nil list", query: "SELECT ?::INTEGER[]", arg: []int32(nil), want: nil},
		{name: "empty list", query: "SELECT ?::INTEGER[]", arg: []int32{}, want: []any{}},
		{name: "nil array", query: "SELECT ?::INTEGER[2]", arg: nil, want: nil},
		{name: "typed nil array pointer", query: "SELECT ?::INTEGER[2]", arg: (*[2]int32)(nil), want: nil},
		{name: "nil struct", query: "SELECT ?::STRUCT(a INTEGER)", arg: nil, want: nil},
		{name: "typed nil struct", query: "SELECT ?::STRUCT(a INTEGER)", arg: map[string]any(nil), want: nil},
		{name: "empty struct", query: "SELECT ?::STRUCT(a INTEGER)", arg: map[string]any{}, want: map[string]any{"a": nil}},
		{name: "nil map", query: "SELECT ?::MAP(VARCHAR, INTEGER)", arg: nil, want: nil},
		{name: "typed nil map", query: "SELECT ?::MAP(VARCHAR, INTEGER)", arg: Map(nil), want: nil},
		{name: "empty map", query: "SELECT ?::MAP(VARCHAR, INTEGER)", arg: Map{}, want: OrderedMap{}},
		{name: "inferred nil list", query: "SELECT ?", arg: []int32(nil), want: nil},
		{name: "inferred empty list", query: "SELECT ?", arg: []int32{}, want: []any{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got any
			require.NoError(t, db.QueryRow(tt.query, tt.arg).Scan(&got))
			require.Equal(t, tt.want, got)
		})
	}
}

func TestBindRejectedValues(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	// Go allows several NaN map keys, but DuckDB treats NaN keys as equal and rejects the MAP.
	nanKeys := Map{math.NaN(): int32(1), math.NaN(): int32(2)}

	tests := []struct {
		name  string
		query string
		arg   any
	}{
		{name: "duplicate map keys", query: "SELECT ?::MAP(DOUBLE, INTEGER)", arg: nanKeys},
		{name: "nested duplicate map keys", query: "SELECT ?::MAP(DOUBLE, INTEGER)[]", arg: []any{nanKeys}},
		{name: "invalid UTF-8 list element", query: "SELECT ?::VARCHAR[]", arg: []any{"\xff"}},
		{name: "invalid UTF-8 array element", query: "SELECT ?::VARCHAR[2]", arg: [2]string{"\xff", "ok"}},
		{name: "invalid UTF-8 struct field", query: "SELECT ?::STRUCT(a VARCHAR)", arg: map[string]any{"a": "\xff"}},
		{name: "invalid UTF-8 map key", query: "SELECT ?::MAP(VARCHAR, INTEGER)", arg: OrderedMap{[]any{"\xff"}, []any{int32(1)}}},
		{name: "invalid UTF-8 map value", query: "SELECT ?::MAP(VARCHAR, VARCHAR)", arg: OrderedMap{[]any{"a"}, []any{"\xff"}}},
		{name: "inferred invalid UTF-8 list", query: "SELECT ?", arg: []string{"\xff"}},
		{name: "typed invalid UTF-8", query: "SELECT ?", arg: Typed("\xff", TYPE_VARCHAR)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got any
			err := db.QueryRow(tt.query, tt.arg).Scan(&got)
			require.ErrorIs(t, err, errCreateValue)
		})
	}
}

func TestBindNilBigInt(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	for _, tt := range []struct {
		name  string
		query string
	}{
		{"HUGEINT", `SELECT ?::HUGEINT`},
		{"UHUGEINT", `SELECT ?::UHUGEINT`},
		{"BIGNUM", `SELECT ?::BIGNUM`},
		{"inferred", `SELECT ?`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var got any
			require.NoError(t, db.QueryRow(tt.query, (*big.Int)(nil)).Scan(&got))
			require.Nil(t, got)
		})
	}
}

func TestBindDecimal(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	// maxUnscaled returns the largest unscaled value with the given number of digits.
	maxUnscaled := func(width int64) *big.Int {
		return new(big.Int).Sub(new(big.Int).Exp(big.NewInt(10), big.NewInt(width), nil), big.NewInt(1))
	}

	tests := []struct {
		name     string
		val      Decimal
		wantType string
	}{
		{name: "fraction", val: Decimal{Width: 7, Scale: 4, Value: big.NewInt(1234500)}, wantType: "DECIMAL(7,4)"},
		{name: "negative", val: Decimal{Width: 5, Scale: 2, Value: big.NewInt(-12345)}, wantType: "DECIMAL(5,2)"},
		{name: "zero", val: Decimal{Width: 1, Scale: 0, Value: big.NewInt(0)}, wantType: "DECIMAL(1,0)"},
		{name: "scale equals width", val: Decimal{Width: 4, Scale: 4, Value: new(big.Int).Neg(maxUnscaled(4))}, wantType: "DECIMAL(4,4)"},
		// The storage type changes after widths 4, 9 and 18.
		{name: "negative max width 4", val: Decimal{Width: 4, Scale: 1, Value: new(big.Int).Neg(maxUnscaled(4))}, wantType: "DECIMAL(4,1)"},
		{name: "negative max width 9", val: Decimal{Width: 9, Scale: 2, Value: new(big.Int).Neg(maxUnscaled(9))}, wantType: "DECIMAL(9,2)"},
		{name: "negative max width 18", val: Decimal{Width: 18, Scale: 3, Value: new(big.Int).Neg(maxUnscaled(18))}, wantType: "DECIMAL(18,3)"},
		{name: "negative max width 19", val: Decimal{Width: 19, Scale: 4, Value: new(big.Int).Neg(maxUnscaled(19))}, wantType: "DECIMAL(19,4)"},
		{name: "max width", val: Decimal{Width: 38, Scale: 0, Value: maxUnscaled(38)}, wantType: "DECIMAL(38,0)"},
		{name: "negative max width 38", val: Decimal{Width: 38, Scale: 0, Value: new(big.Int).Neg(maxUnscaled(38))}, wantType: "DECIMAL(38,0)"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var typ string
			var got Decimal
			require.NoError(t, db.QueryRow(`SELECT typeof(?), ?`, tt.val, tt.val).Scan(&typ, &got))
			require.Equal(t, tt.wantType, typ)
			compareDecimal(t, tt.val, got)
		})
	}

	t.Run("pointer", func(t *testing.T) {
		val := Decimal{Width: 7, Scale: 4, Value: big.NewInt(-1234500)}
		var typ string
		var got Decimal
		require.NoError(t, db.QueryRow(`SELECT typeof(?), ?`, &val, &val).Scan(&typ, &got))
		require.Equal(t, "DECIMAL(7,4)", typ)
		compareDecimal(t, val, got)
	})

	t.Run("nil pointer", func(t *testing.T) {
		var got *Decimal
		require.NoError(t, db.QueryRow(`SELECT ?::DECIMAL(7,4)`, (*Decimal)(nil)).Scan(&got))
		require.Nil(t, got)
	})
}

func TestBindDecimalErrors(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	tests := []struct {
		name    string
		val     Decimal
		wantErr error
	}{
		{name: "width zero", val: Decimal{Width: 0, Value: big.NewInt(0)}, wantErr: errInvalidDecimalWidth},
		{name: "width too large", val: Decimal{Width: 39, Value: big.NewInt(0)}, wantErr: errInvalidDecimalWidth},
		{name: "scale exceeds width", val: Decimal{Width: 2, Scale: 3, Value: big.NewInt(1)}, wantErr: errInvalidDecimalScale},
		{name: "value exceeds width", val: Decimal{Width: 2, Value: big.NewInt(100)}, wantErr: errDecimalValueExceedsWidth},
		{name: "negative value exceeds width", val: Decimal{Width: 2, Value: big.NewInt(-100)}, wantErr: errDecimalValueExceedsWidth},
		{name: "value exceeds small width", val: Decimal{Width: 4, Value: big.NewInt(100000)}, wantErr: errDecimalValueExceedsWidth},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got Decimal
			err := db.QueryRow(`SELECT ?`, tt.val).Scan(&got)
			require.ErrorIs(t, err, tt.wantErr)
			require.ErrorContains(t, err, "index: 1")
		})
	}

	t.Run("nil value", func(t *testing.T) {
		var got Decimal
		err := db.QueryRow(`SELECT ?`, Decimal{Width: 2}).Scan(&got)
		require.ErrorContains(t, err, "nil Decimal.Value")
	})

	t.Run("second parameter", func(t *testing.T) {
		var a, b Decimal
		ok := Decimal{Width: 2, Value: big.NewInt(99)}
		bad := Decimal{Width: 2, Value: big.NewInt(100)}
		err := db.QueryRow(`SELECT ?, ?`, ok, &bad).Scan(&a, &b)
		require.ErrorIs(t, err, errDecimalValueExceedsWidth)
		require.ErrorContains(t, err, "index: 2")
	})
}

// A parameter DuckDB cannot type when preparing takes the type of its first
// binding. An empty slice binds as LIST(SQLNULL), and later values must not be
// converted to that type: their elements would all become NULL.
func TestReboundParameterAfterEmptySlice(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	cases := []struct {
		name  string
		query string
		args  func(h any) []any
		empty any
		want  map[string]any
	}{
		{
			name:  "list",
			query: `SELECT count(*) FILTER (WHERE list_contains($h, x)) FROM (SELECT unnest($ids) AS x)`,
			args:  func(h any) []any { return []any{sql.Named("ids", []any{"a", "b"}), sql.Named("h", h)} },
			empty: []any{},
		},
		{
			name:  "typed slice",
			query: `SELECT count(*) FILTER (WHERE list_contains($h, x)) FROM (SELECT unnest($ids) AS x)`,
			args:  func(h any) []any { return []any{sql.Named("ids", []string{"a", "b"}), sql.Named("h", h)} },
			empty: []string{},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			prepared, err := db.PrepareContext(context.Background(), c.query)
			require.NoError(t, err)
			defer closePreparedWrapper(t, prepared)

			count := func(h any) int {
				var n int
				require.NoError(t, prepared.QueryRow(c.args(h)...).Scan(&n))
				return n
			}
			require.Equal(t, 0, count(c.empty))
			if _, ok := c.empty.([]string); ok {
				require.Equal(t, 1, count([]string{"a"}))
				require.Equal(t, 2, count([]string{"a", "b"}))
			} else {
				require.Equal(t, 1, count([]any{"a"}))
				require.Equal(t, 2, count([]any{"a", "b"}))
			}
			require.Equal(t, 0, count(c.empty))
		})
	}
}

// The same for a list nested in a list, and for an array: the SQLNULL a nil or
// empty slice binds as can sit at any depth.
func TestReboundNestedParameterAfterEmptySlice(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	cases := []struct {
		name                string
		first, then         any
		wantFirst, wantThen []any
	}{
		{name: "list of empty lists", first: [][]any{{}}, then: [][]any{{"a"}}, wantFirst: []any{[]any{}}, wantThen: []any{[]any{"a"}}},
		{name: "empty list of lists", first: [][]any{}, then: [][]any{{"a"}}, wantFirst: []any{}, wantThen: []any{[]any{"a"}}},
		{name: "array of nil", first: [1]any{nil}, then: [1]any{"a"}, wantFirst: []any{nil}, wantThen: []any{"a"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			prepared, err := db.PrepareContext(context.Background(), `SELECT $h`)
			require.NoError(t, err)
			defer closePreparedWrapper(t, prepared)

			bind := func(h any) []any {
				var res Composite[[]any]
				require.NoError(t, prepared.QueryRow(sql.Named("h", h)).Scan(&res))
				return res.Get()
			}
			require.Equal(t, c.wantFirst, bind(c.first))
			require.Equal(t, c.wantThen, bind(c.then))
		})
	}
}
