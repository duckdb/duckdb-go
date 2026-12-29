package capi2_test

import (
	"context"
	"database/sql/driver"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/duckdb/duckdb-go/v2/experimental/capi2"
)

func TestAbandonExecutingResult(t *testing.T) {
	if action := os.Getenv("CAPI2_ABANDON_CHILD"); action != "" {
		testAbandonExecutingResult(t, action)
		return
	}
	binary, err := os.Executable()
	require.NoError(t, err)
	for _, action := range []string{"cancel", "rollback", "connection close"} {
		t.Run(action, func(t *testing.T) {
			// A native teardown deadlock cannot be unwound by a Go context.
			// Isolate it so the watchdog also terminates all native workers.
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, binary, "-test.run=^TestAbandonExecutingResult$", "-test.timeout=15s")
			cmd.Env = append(os.Environ(), "CAPI2_ABANDON_CHILD="+action)
			output, err := cmd.CombinedOutput()
			require.NoError(t, err, "%s", output)
		})
	}
}

func testAbandonExecutingResult(t *testing.T, action string) {
	connector, err := capi2.NewConnector("")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, connector.Close()) })
	direct, err := connector.Connect(t.Context())
	require.NoError(t, err)
	tx, err := direct.(driver.ConnBeginTx).BeginTx(t.Context(), driver.TxOptions{})
	require.NoError(t, err)
	queryCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	rows, err := direct.(driver.QueryerContext).QueryContext(queryCtx,
		"SELECT sum(i::HUGEINT * j::HUGEINT) FROM range(1000000) t(i), range(1000000) u(j)", nil)
	require.NoError(t, err)
	// Let the aggregate's workers run without consuming a result. Fetching a row
	// first can leave no active workers, so destruction would miss the deadlock.
	time.Sleep(100 * time.Millisecond)
	switch action {
	case "cancel":
		cancel()
		require.ErrorIs(t, rows.Close(), context.Canceled)
		require.NoError(t, tx.Rollback())
	case "rollback":
		require.NoError(t, tx.Rollback())
		require.NoError(t, rows.Close())
		require.NoError(t, queryCtx.Err())
	case "connection close":
		require.ErrorContains(t, direct.Close(), "connection closed before result completed")
		require.ErrorContains(t, rows.Close(), "connection closed before result completed")
		require.NoError(t, queryCtx.Err())
		return
	}
	// Joining the interrupter must also prevent it reaching a reused connection.
	_, err = direct.(driver.ExecerContext).ExecContext(t.Context(), "SELECT 73::BIGINT", nil)
	require.NoError(t, err)
	require.NoError(t, direct.Close())
}
