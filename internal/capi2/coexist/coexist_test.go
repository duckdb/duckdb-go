// Coexistence has its own test binary so driver tests stay v1-only and
// standalone capi2 tests stay v1-free.
package coexist_test

import (
	"context"
	"database/sql"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/duckdb/duckdb-go/v2"
	experimental "github.com/duckdb/duckdb-go/v2/experimental/capi2"
	"github.com/duckdb/duckdb-go/v2/internal/capi2"
	"github.com/duckdb/duckdb-go/v2/internal/capi2/embedded"
)

func TestCAPI2CoexistsWithV1(t *testing.T) {
	// V1's package initializer has already registered the same static extension
	// describe functions. A second identical registration must remain harmless.
	db, err := sql.Open("duckdb", "")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	var value int
	require.NoError(t, db.QueryRow("SELECT 19").Scan(&value))
	require.Equal(t, 19, value)
	require.NoError(t, embedded.Bootstrap())
	require.NoError(t, embedded.Bootstrap())
	env, err := capi2.NewEnvironment()
	require.NoError(t, err)
	defer func() { require.NoError(t, env.Close()) }()
	instance, err := env.NewInstance(nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, instance.Close()) }()
	require.NoError(t, instance.Attach(":memory:"))
	conn, err := instance.Connect()
	require.NoError(t, err)
	defer func() { require.NoError(t, conn.Close()) }()
	statements, err := conn.Parse("SELECT json_valid('{}')::BIGINT + 72")
	require.NoError(t, err)
	defer func() { require.NoError(t, statements.Close()) }()
	statement, err := statements.Next()
	require.NoError(t, err)
	require.NotNil(t, statement)
	defer func() { require.NoError(t, statement.Close()) }()
	result, err := conn.Execute(statement)
	require.NoError(t, err)
	defer func() { require.NoError(t, result.Close()) }()
	chunk, err := result.Fetch()
	require.NoError(t, err)
	require.NotNil(t, chunk)
	defer func() { require.NoError(t, chunk.Close()) }()
	native, err := chunk.Int64(0, 0)
	require.NoError(t, err)
	require.Equal(t, int64(73), native)
	_, err = result.Drain()
	require.NoError(t, err)
	require.NoError(t, db.QueryRow("SELECT 31").Scan(&value))
	require.Equal(t, 31, value)
}

// Test both SQL surfaces without importing v1 into the standalone v2 consumers.
func TestStreamingSQLContracts(t *testing.T) {
	for _, version := range []string{"v1", "v2"} {
		t.Run(version, func(t *testing.T) {
			var db *sql.DB
			if version == "v1" {
				var err error
				db, err = sql.Open("duckdb", "")
				require.NoError(t, err)
			} else {
				connector, err := experimental.NewConnector("")
				require.NoError(t, err)
				db = sql.OpenDB(connector)
			}
			t.Cleanup(func() { require.NoError(t, db.Close()) })
			db.SetMaxOpenConns(1)
			ctx := duckdb.WithStreamingResults(t.Context())
			_, err := db.ExecContext(ctx, "CREATE SEQUENCE side_effect")
			require.NoError(t, err)
			rows, err := db.QueryContext(ctx, "SELECT nextval('side_effect') FROM range(2000000)")
			require.NoError(t, err)
			require.True(t, rows.Next())
			require.NoError(t, rows.Close())
			var value int64
			require.NoError(t, db.QueryRow("SELECT currval('side_effect')").Scan(&value))
			require.Equal(t, int64(2000000), value)

			canceled, cancel := context.WithCancel(ctx)
			rows, err = db.QueryContext(canceled, "SELECT nextval('side_effect') FROM range(200000000)")
			require.NoError(t, err)
			require.True(t, rows.Next())
			cancel()
			_ = rows.Close()
			require.ErrorIs(t, rows.Err(), context.Canceled)
			require.NoError(t, db.QueryRow("SELECT currval('side_effect')").Scan(&value))
			require.Less(t, value, int64(202000000))

			rows, err = db.QueryContext(ctx, `SELECT CAST(CASE WHEN i=4098 THEN 'bad' ELSE '19' END AS BIGINT)
				FROM range(4099) t(i)`)
			require.NoError(t, err)
			require.ErrorContains(t, rows.Close(), "Conversion Error")
			require.NoError(t, db.QueryRow("SELECT 91::BIGINT").Scan(&value))
			require.Equal(t, int64(91), value)
		})
	}
}
