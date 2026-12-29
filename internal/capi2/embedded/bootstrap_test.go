package embedded_test

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/duckdb/duckdb-go/v2/internal/capi2/embedded"
)

func TestBootstrap(t *testing.T) {
	for range 2 {
		err := embedded.Bootstrap()
		if os.Getenv("CAPI2_MISMATCH_TEST") != "" {
			require.EqualError(t, err, "capi2: linked DuckDB v2.0.0, require v2.0.1")
			t.Log(err)
		} else {
			require.NoError(t, err)
		}
	}
}
