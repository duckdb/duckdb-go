package duckdb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/duckdb/duckdb-go/v2/mapping"
)

func TestSingleStatementBindsCSVOnce(t *testing.T) {
	path := filepath.Join(t.TempDir(), "input.csv")
	require.NoError(t, os.WriteFile(path, []byte("n\n10\n20\n"), 0o600))

	// Use a replacement scan to count binds of a CSV without relying on timings.
	c := newConnectorWrapper(t, ``, nil)
	defer closeConnectorWrapper(t, c)
	binds := 0
	RegisterReplacementScan(c, func(string) (string, []any, error) {
		binds++
		return "read_csv", []any{path}, nil
	})
	db := sql.OpenDB(c)
	defer closeDbWrapper(t, db)

	var sum int
	require.NoError(t, db.QueryRow("SELECT sum(n) FROM input;").Scan(&sum))
	require.Equal(t, 30, sum)
	assert.Equal(t, 1, binds)

	binds = 0
	res, err := db.Exec("CREATE TABLE imported AS SELECT * FROM input")
	require.NoError(t, err)
	count, err := res.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(2), count)
	assert.Equal(t, 1, binds)

	for _, comment := range []string{
		"-- line\n",
		"/* block */ ",
		"/* outer /* nested */ */ ",
		"-- first\n  /* second */\n-- third\n",
	} {
		t.Run(comment, func(t *testing.T) {
			binds = 0
			require.NoError(t, db.QueryRow(comment+"SELECT sum(n) FROM input;").Scan(&sum))
			require.Equal(t, 30, sum)
			assert.Equal(t, 1, binds)

			binds = 0
			res, err := db.Exec(comment + "CREATE OR REPLACE TABLE imported AS SELECT * FROM input")
			require.NoError(t, err)
			count, err := res.RowsAffected()
			require.NoError(t, err)
			require.Equal(t, int64(2), count)
			assert.Equal(t, 1, binds)
		})
	}
}

func BenchmarkSingleStatement(b *testing.B) {
	db := openDbWrapper(b, ``)
	defer closeDbWrapper(b, db)
	path := strings.ReplaceAll(filepath.Join(b.TempDir(), "input.csv"), "'", "''")
	_, err := db.Exec(`COPY (SELECT i, 'k' || (i % 100) AS k FROM range(100000) t(i)) TO '` + path + `' (FORMAT CSV, HEADER)`)
	require.NoError(b, err)
	for _, tc := range []struct{ name, query string }{
		{"Select", "SELECT 1"},
		{"CSVSchema", "SELECT * FROM read_csv('" + path + "') LIMIT 0"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			for b.Loop() {
				rows, err := db.Query(tc.query)
				require.NoError(b, err)
				require.NoError(b, rows.Close())
			}
		})
	}
}

func TestDirectQueryFallback(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	for _, query := range []string{
		"", " ; ", "-- SELECT 1", "-- SELECT 1;", "/* empty */", "/* outer /* nested */ */", "-- one\n/* two */;",
		"-- one; two", "/* $name */", "-- really?",
	} {
		_, err := db.Exec(query)
		require.ErrorIs(t, err, errEmptyQuery, query)
		rows, err := db.Query(query)
		if rows != nil {
			closeRowsWrapper(t, rows)
		}
		require.ErrorIs(t, err, errEmptyQuery, query)
	}
	// Malformed SQL keeps the parser error, also after a comment.
	for _, query := range []string{"-- comment\nabc", "/* comment */ abc;"} {
		_, err := db.Exec(query)
		require.ErrorContains(t, err, `syntax error at or near "abc"`)
	}
	for _, query := range []string{"SELECT ?", "SELECT $name;", "-- comment\nSELECT ?"} {
		_, err := db.Exec(query)
		require.ErrorContains(t, err, "incorrect argument count")
	}

	// A batch still returns the last result and runs the earlier statements once.
	var value int
	require.NoError(t, db.QueryRow("CREATE TABLE nums AS SELECT 42 AS n; SELECT n FROM nums;").Scan(&value))
	require.Equal(t, 42, value)
}

func TestTransactions(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)
	ctx := context.Background()
	conn := openConnWrapper(t, db, ctx)
	defer closeConnWrapper(t, conn)
	_, err := conn.ExecContext(ctx, `CREATE TABLE tx_test (value INTEGER)`)
	require.NoError(t, err)

	for _, commit := range []bool{true, false} {
		tx, err := conn.BeginTx(ctx, nil)
		require.NoError(t, err)
		_, err = tx.ExecContext(ctx, `INSERT INTO tx_test VALUES (42)`)
		require.NoError(t, err)
		var count int
		require.NoError(t, tx.QueryRowContext(ctx, `SELECT count(*) FROM tx_test`).Scan(&count))
		if commit {
			require.Equal(t, 1, count)
			require.NoError(t, tx.Commit())
		} else {
			require.Equal(t, 2, count)
			require.NoError(t, tx.Rollback())
		}
		// Both completion paths must leave the same connection usable.
		require.NoError(t, conn.QueryRowContext(ctx, `SELECT count(*) FROM tx_test`).Scan(&count))
		require.Equal(t, 1, count)
	}

	// A second connection observes the committed row, but not the rolled-back row.
	var values []int
	rows, err := db.Query(`SELECT value FROM tx_test`)
	require.NoError(t, err)
	defer closeRowsWrapper(t, rows)
	for rows.Next() {
		var value int
		require.NoError(t, rows.Scan(&value))
		values = append(values, value)
	}
	require.NoError(t, rows.Err())
	require.Equal(t, []int{42}, values)
}

func TestTransactionOptions(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)
	ctx := context.Background()
	conn := openConnWrapper(t, db, ctx)
	defer closeConnWrapper(t, conn)
	for _, tt := range []struct {
		name string
		opts sql.TxOptions
		err  string
	}{
		{"read only", sql.TxOptions{ReadOnly: true}, "read-only transactions are not supported"},
		{"isolation", sql.TxOptions{Isolation: sql.LevelSerializable}, "isolation level not supported"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tx, err := conn.BeginTx(ctx, &tt.opts)
			require.ErrorContains(t, err, tt.err)
			require.Nil(t, tx)
			// Rejected options must not leave an active transaction behind.
			tx, err = conn.BeginTx(ctx, nil)
			require.NoError(t, err)
			require.NoError(t, tx.Rollback())
		})
	}
}

func TestMultiStatementParameters(t *testing.T) {
	intermediateError := errParametersBeforeLastStmt.Error()
	for _, method := range []string{"exec", "query", "prepare"} {
		for _, tt := range []struct {
			name  string
			query string
			args  []any
			err   string
		}{
			{"first", `SET VARIABLE value = ?; SET VARIABLE later = 'reached';`, []any{"duck"}, intermediateError},
			{"middle", `SET VARIABLE earlier = 'camel'; SET VARIABLE value = ?; SET VARIABLE later = 'reached';`, []any{"duck"}, intermediateError},
			{"named", `SET VARIABLE value = $bird; SET VARIABLE later = 'reached';`, []any{sql.Named("bird", "duck")}, intermediateError},
			{"last", `SET VARIABLE earlier = 'camel'; SET VARIABLE value = ?;`, []any{"duck"}, ""},
			{"missing final argument", `SET VARIABLE earlier = 'camel'; SET VARIABLE value = ?;`, nil, "incorrect argument count for command: have 0 want 1"},
		} {
			t.Run(method+"/"+tt.name, func(t *testing.T) {
				db := openDbWrapper(t, ``)
				defer closeDbWrapper(t, db)
				ctx := context.Background()
				conn := openConnWrapper(t, db, ctx)
				defer closeConnWrapper(t, conn)

				var err error
				switch method {
				case "exec":
					_, err = conn.ExecContext(ctx, tt.query, tt.args...)
				case "query":
					var rows *sql.Rows
					rows, err = conn.QueryContext(ctx, tt.query, tt.args...)
					if rows != nil {
						closeRowsWrapper(t, rows)
					}
				case "prepare":
					var stmt *sql.Stmt
					stmt, err = conn.PrepareContext(ctx, tt.query)
					if err == nil {
						defer closePreparedWrapper(t, stmt)
						_, err = stmt.ExecContext(ctx, tt.args...)
						// database/sql checks prepared statement arity before the driver.
						if tt.name == "missing final argument" {
							require.EqualError(t, err, "sql: expected 1 arguments, got 0")
							return
						}
					}
				}
				if tt.err != "" {
					require.EqualError(t, err, tt.err)
					var later sql.NullString
					require.NoError(t, conn.QueryRowContext(ctx, `SELECT getvariable('later')`).Scan(&later))
					require.False(t, later.Valid, "statements after the error must not execute")
					return
				}
				require.NoError(t, err)
				var value string
				require.NoError(t, conn.QueryRowContext(ctx, `SELECT getvariable('value')`).Scan(&value))
				require.Equal(t, "duck", value)
			})
		}
	}
}

func TestWithNativeConnection(t *testing.T) {
	connector, err := NewConnector(":memory:", nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, connector.Close()) })
	owned, err := connector.Connect(context.Background())
	require.NoError(t, err)
	conn := owned.(*Conn)
	t.Cleanup(func() {
		if !conn.closed {
			require.NoError(t, conn.Close())
		}
	})

	want := errors.New("callback error")
	err = WithNativeConnection(conn, func(handle mapping.Connection) error {
		require.Equal(t, conn.id, extractConnId(handle))
		return want
	})
	require.Same(t, want, err)
	require.Error(t, WithNativeConnection(conn, nil))
	require.NoError(t, conn.Close())
	invalid := func(mapping.Connection) error {
		t.Fatal("invalid connection reached callback")
		return nil
	}
	require.ErrorIs(t, WithNativeConnection(conn, invalid), errClosedCon)
	require.ErrorIs(t, WithNativeConnection(nil, invalid), errInvalidCon)
	require.ErrorIs(t, WithNativeConnection((*Conn)(nil), invalid), errInvalidCon)
	require.ErrorIs(t, WithNativeConnection(&Conn{}, invalid), errInvalidCon)
}

func TestWithNativeConnectionPoolReuse(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)
	db.SetMaxOpenConns(1)

	ctx := context.Background()
	conn := openConnWrapper(t, db, ctx)
	err := conn.Raw(func(driverConn any) error {
		return WithNativeConnection(driverConn.(driver.Conn), func(handle mapping.Connection) error {
			var res mapping.Result
			defer mapping.DestroyResult(&res)
			if mapping.Query(handle, `SET VARIABLE pooled_value = 42`, &res) == mapping.StateError {
				return errors.New(mapping.ResultError(&res))
			}
			return nil
		})
	})
	closeConnWrapper(t, conn)
	require.NoError(t, err)

	conn = openConnWrapper(t, db, ctx)
	defer closeConnWrapper(t, conn)
	var value int
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT getvariable('pooled_value')`).Scan(&value))
	require.Equal(t, 42, value)
}

func TestGetTableNames(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	conn := openConnWrapper(t, db, context.Background())
	defer closeConnWrapper(t, conn)

	tests := []struct {
		name           string
		query          string
		qualified      bool
		expectedTables []string
		expectedError  string
	}{
		{
			name:           "valid query with multiple tables, qualified",
			query:          `SELECT * FROM schema1.table1, catalog3."schema.2"."table.2"`,
			qualified:      true,
			expectedTables: []string{"schema1.table1", `catalog3."schema.2"."table.2"`},
		},
		{
			name:           "valid query with multiple tables, unqualified",
			query:          `SELECT * FROM schema1.table1, catalog3."schema.2"."table.2"`,
			qualified:      false,
			expectedTables: []string{"table1", "table.2"},
		},
		{
			name:           "valid query with no tables",
			query:          "SELECT 1 as num",
			expectedTables: nil,
		},
		{
			name:          "invalid query syntax",
			query:         "SELECT * FROM WHERE",
			expectedError: "Parser Error: syntax error at or near \"WHERE\"",
		},
		{
			name:          "empty query",
			query:         "",
			expectedError: "empty query",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tableNames, err := GetTableNames(conn, tt.query, tt.qualified)
			if tt.expectedError != "" {
				require.Contains(t, err.Error(), tt.expectedError)
				assert.Nil(t, tableNames)
			} else {
				require.NoError(t, err)
				assert.ElementsMatch(t, tt.expectedTables, tableNames)
			}
		})
	}
}

// TestConnCloseInvalidatesStmts checks the driver.Conn contract:
// Close invalidates the prepared statements of the connection.
func TestConnCloseInvalidatesStmts(t *testing.T) {
	c := newConnectorWrapper(t, ``, nil)
	defer closeConnectorWrapper(t, c)

	tests := []struct {
		name    string
		use     func(s *Stmt) error
		wantErr error
	}{
		{
			name: "ExecContext",
			use: func(s *Stmt) error {
				_, err := s.ExecContext(context.Background(), nil)
				return err
			},
			wantErr: errClosedStmt,
		},
		{
			name: "QueryContext",
			use: func(s *Stmt) error {
				_, err := s.QueryContext(context.Background(), nil)
				return err
			},
			wantErr: errClosedStmt,
		},
		{
			name: "ExecBound",
			use: func(s *Stmt) error {
				_, err := s.ExecBound(context.Background())
				return err
			},
			wantErr: errClosedCon,
		},
		{
			name: "QueryBound",
			use: func(s *Stmt) error {
				_, err := s.QueryBound(context.Background())
				return err
			},
			wantErr: errClosedCon,
		},
		{
			name:    "Bind",
			use:     func(s *Stmt) error { return s.Bind(nil) },
			wantErr: errClosedStmt,
		},
		{
			name: "ColumnCount",
			use: func(s *Stmt) error {
				_, err := s.ColumnCount()
				return err
			},
			wantErr: errClosedStmt,
		},
		{
			name: "StatementType",
			use: func(s *Stmt) error {
				_, err := s.StatementType()
				return err
			},
			wantErr: errClosedStmt,
		},
		{
			name: "Close twice",
			use: func(s *Stmt) error {
				return errors.Join(s.Close(), s.Close())
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			driverConn := openDriverConnWrapper(t, c)
			conn := driverConn.(*Conn)
			s, err := conn.PrepareContext(context.Background(), `SELECT 42`)
			require.NoError(t, err)
			stmt := s.(*Stmt)

			require.NoError(t, conn.Close())
			require.True(t, stmt.closed)
			require.Empty(t, conn.stmts)
			require.Equal(t, -1, stmt.NumInput())

			err = tt.use(stmt)
			if tt.wantErr == nil {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, tt.wantErr)
		})
	}
}

// TestConnCloseStmtBookkeeping checks that the connection only keeps the statements that are still open.
func TestConnCloseStmtBookkeeping(t *testing.T) {
	c := newConnectorWrapper(t, ``, nil)
	defer closeConnectorWrapper(t, c)

	driverConn := openDriverConnWrapper(t, c)
	conn := driverConn.(*Conn)

	closed, err := conn.PrepareContext(context.Background(), `SELECT 1`)
	require.NoError(t, err)
	open, err := conn.PrepareContext(context.Background(), `SELECT 2`)
	require.NoError(t, err)
	require.Len(t, conn.stmts, 2)

	// Statements used internally by ExecContext and QueryContext do not stay behind.
	_, err = conn.ExecContext(context.Background(), `SELECT 3; SELECT 4`, nil)
	require.NoError(t, err)
	rows, err := conn.QueryContext(context.Background(), `SELECT 5`, nil)
	require.NoError(t, err)
	require.Len(t, conn.stmts, 2)
	require.NoError(t, rows.Close())
	rows, err = conn.QueryContext(context.Background(), `SELECT ?`, []driver.NamedValue{{Ordinal: 1, Value: int64(5)}})
	require.NoError(t, err)
	require.Len(t, conn.stmts, 3)
	require.NoError(t, rows.Close())
	require.Len(t, conn.stmts, 2)

	// A statement closed by the caller is not destroyed again by Conn.Close.
	require.NoError(t, closed.Close())
	require.Len(t, conn.stmts, 1)
	require.Contains(t, conn.stmts, open.(*Stmt))
	require.Panics(t, func() { _ = closed.Close() })

	require.NoError(t, conn.Close())
	require.False(t, closed.(*Stmt).closedByConn)
	require.True(t, open.(*Stmt).closedByConn)
}

// Materialized results remain readable after their connection closes.
func TestConnCloseWithActiveRows(t *testing.T) {
	c := newConnectorWrapper(t, ``, nil)
	defer closeConnectorWrapper(t, c)

	driverConn := openDriverConnWrapper(t, c)
	conn := driverConn.(*Conn)

	direct, err := conn.QueryContext(t.Context(), `SELECT range AS i FROM range(3)`, nil)
	require.NoError(t, err)
	args := []driver.NamedValue{{Ordinal: 1, Value: int64(3)}}
	prepared, err := conn.QueryContext(t.Context(), `SELECT range AS i FROM range(?)`, args)
	require.NoError(t, err)
	require.NoError(t, conn.Close())

	for _, rows := range []driver.Rows{direct, prepared} {
		dest := make([]driver.Value, 1)
		require.NoError(t, rows.Next(dest))
		require.Equal(t, int64(0), dest[0])
		require.NoError(t, rows.Close())
	}
}

// TestConnCloseConcurrentStmtClose closes statements and their connection concurrently.
// Each statement must be destroyed exactly once. Run with -race.
func TestConnCloseConcurrentStmtClose(t *testing.T) {
	const (
		rounds   = 20
		numStmts = 16
	)

	c := newConnectorWrapper(t, ``, nil)
	defer closeConnectorWrapper(t, c)

	for range rounds {
		driverConn := openDriverConnWrapper(t, c)
		conn := driverConn.(*Conn)

		stmts := make([]driver.Stmt, numStmts)
		for i := range stmts {
			s, err := conn.PrepareContext(context.Background(), `SELECT 42`)
			require.NoError(t, err)
			stmts[i] = s
		}

		var wg sync.WaitGroup
		errs := make([]error, numStmts)
		for i, s := range stmts {
			wg.Add(1)
			go func() {
				defer wg.Done()
				errs[i] = s.Close()
			}()
		}
		require.NoError(t, conn.Close())
		wg.Wait()

		for _, err := range errs {
			require.NoError(t, err)
		}
		require.Empty(t, conn.stmts)
	}
}
