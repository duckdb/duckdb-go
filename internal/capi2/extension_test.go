//go:build !duckdb_capi2_extension

package capi2_test

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/duckdb/duckdb-go/v2/internal/capi2"
)

// The footer layout mirrors DuckDB 2.0.1 scripts/append_metadata.cmake:
// a WASM custom section, eight reversed 32-byte fields, and an unsigned signature.
func extensionFooter(platform, version, abi string) []byte {
	footer := append([]byte{0, 147, 4, 16}, []byte("duckdb_signature")...)
	footer = append(footer, 128, 4)
	fields := []string{"4", platform, version, "0.0.1", abi, "", "", ""}
	for _, field := range slices.Backward(fields) {
		var encoded [32]byte
		copy(encoded[:], field)
		footer = append(footer, encoded[:]...)
	}
	return append(footer, make([]byte, 256)...)
}

func TestGoExtension(t *testing.T) {
	if library := os.Getenv("CAPI2_EXTENSION_PATH"); library != "" {
		testExtensionHost(t, library, os.Getenv("CAPI2_EXTENSION_CASE"))
		return
	}
	dir := t.TempDir()
	library := filepath.Join(dir, "capi2demo.duckdb_extension")
	// Build mode is explicit, independent of the embedded host's linking mode.
	cmd := exec.Command("go", "build", "-tags=duckdb_capi2_extension", "-buildmode=c-shared", "-o", library, "./testdata/extension")
	cmd.Env = append(os.Environ(), "CGO_LDFLAGS=", "GOFLAGS=")
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", output)
	symbols, err := exec.Command("go", "tool", "nm", library).CombinedOutput()
	require.NoError(t, err, "%s", symbols)
	require.NotRegexp(t, `(?m)\s[UTt] _?duckdb_(v2_|library_version|register_static)`, string(symbols))
	deps, err := exec.Command("go", "list", "-tags=duckdb_capi2_extension", "-deps", "./testdata/extension").CombinedOutput()
	require.NoError(t, err, "%s", deps)
	for _, forbidden := range []string{"go.duckdb.org/libduckdb/", "duckdb-go-bindings", "internal/capi2/embedded"} {
		require.NotContains(t, string(deps), forbidden)
	}
	// Exercise entrypoint acquisition without any DuckDB engine in the process.
	compiler, err := exec.Command("go", "env", "CC").Output()
	require.NoError(t, err)
	args := append(strings.Fields(strings.TrimSpace(string(compiler))), "-DDUCKDB_V2_API_ALLOW_UNSTABLE=1", "-Iinclude", "testdata/extension_null/main.c", "-o", filepath.Join(dir, "null-probe"))
	if runtime.GOOS == "linux" {
		args = append(args, "-ldl")
	}
	output, err = exec.Command(args[0], args[1:]...).CombinedOutput()
	require.NoError(t, err, "%s", output)
	probe := exec.Command(filepath.Join(dir, "null-probe"), library)
	probe.Env = append(os.Environ(), "CAPI2_EXTENSION_TEST=host-table-probe")
	output, err = probe.CombinedOutput()
	require.NoError(t, err, "%s", output)
	require.Contains(t, string(output), "NULL get_api returned")
	require.Contains(t, string(output), "distinct host rejected through candidate accessors")
	image, err := os.ReadFile(library)
	require.NoError(t, err)
	platform := extensionPlatform(t)
	for _, mode := range []string{"success", "handled-error", "wrong-version", "stable-abi", "init-panic", "stateful-error", "registration-failure", "callback-panic", "callback-error"} {
		t.Run(mode, func(t *testing.T) {
			version, abi := "v2.0.1", "C_STRUCT_UNSTABLE"
			if mode == "wrong-version" {
				version = "v2.0.0"
			}
			if mode == "stable-abi" {
				version, abi = "v2.0.0", "C_STRUCT"
			}
			path := filepath.Join(t.TempDir(), "capi2demo.duckdb_extension")
			require.NoError(t, os.WriteFile(path, bytes.Join([][]byte{image, extensionFooter(platform, version, abi)}, nil), 0o600))
			binary, binaryErr := os.Executable()
			require.NoError(t, binaryErr)
			cmd := exec.Command(binary, "-test.run=^TestGoExtension$", "-test.v")
			cmd.Env = append(os.Environ(), "CAPI2_EXTENSION_PATH="+path, "CAPI2_EXTENSION_CASE="+mode,
				"CAPI2_EXTENSION_TEST="+mode, "CAPI2_EXTENSION_MARKER="+filepath.Join(t.TempDir(), "initialized"))
			output, err := cmd.CombinedOutput()
			require.NoError(t, err, "%s", output)
			require.NotContains(t, string(output), "capi2: cleanup panic")
		})
	}
}

func extensionPlatform(t *testing.T) string {
	t.Helper()
	conn := connect(t, newInstance(t, newEnvironment(t), ":memory:"))
	result := query(t, conn, "PRAGMA platform")
	chunk, err := result.Fetch()
	require.NoError(t, err)
	defer func() { require.NoError(t, chunk.Close()) }()
	value, err := chunk.Value(0, 0)
	require.NoError(t, err)
	_, err = result.Drain()
	require.NoError(t, err)
	return value.(string)
}

func extensionConnection(t *testing.T) *capi2.Connection {
	t.Helper()
	env := newEnvironment(t)
	instance, err := env.NewInstance(map[string]string{"allow_unsigned_extensions": "true"})
	require.NoError(t, err)
	closeOnCleanup(t, instance)
	require.NoError(t, instance.Attach(":memory:"))
	return connect(t, instance)
}

func testExtensionHost(t *testing.T, library, mode string) {
	conn := extensionConnection(t)
	load := func(conn *capi2.Connection) error {
		result, err := conn.Query("LOAD '" + strings.ReplaceAll(library, "'", "''") + "'")
		if err != nil {
			return err
		}
		defer func() { require.NoError(t, result.Close()) }()
		_, err = result.Drain()
		return err
	}
	err := load(conn)
	switch mode {
	case "wrong-version", "stable-abi":
		require.Error(t, err)
		require.NoFileExists(t, os.Getenv("CAPI2_EXTENSION_MARKER"), "rejection must precede dlopen and Go init")
		return
	case "init-panic":
		require.ErrorContains(t, err, "prototype init panic")
	case "stateful-error":
		require.ErrorContains(t, err, "prototype stateful error")
	case "registration-failure":
		require.Error(t, err)
	default:
		require.NoError(t, err)
	}
	require.FileExists(t, os.Getenv("CAPI2_EXTENSION_MARKER"))
	if mode == "init-panic" || mode == "stateful-error" || mode == "registration-failure" {
		// Failure must leave the host usable and its borrowed error slot intact.
		require.Equal(t, int64(19), readInt64(t, conn, "SELECT 19::BIGINT"))
		return
	}
	result := query(t, conn, "SELECT capi2_answer()")
	if mode == "callback-panic" || mode == "callback-error" {
		_, err := result.Drain()
		require.ErrorContains(t, err, "prototype callback")
		require.NoError(t, result.Close())
		require.Equal(t, int64(31), readInt64(t, conn, "SELECT 31::BIGINT"))
		return
	}
	chunk, err := result.Fetch()
	require.NoError(t, err)
	value, err := chunk.Int64(0, 0)
	require.NoError(t, err)
	require.Equal(t, int64(73), value)
	require.NoError(t, chunk.Close())
	_, err = result.Drain()
	require.NoError(t, err)
	require.NoError(t, result.Close())
	require.NoError(t, load(conn)) // Repeated LOAD on one instance is harmless.
	// Fresh instances run per-load registration again. Concurrent loads never
	// replace the immutable table read by callbacks on an existing instance.
	others := []*capi2.Connection{extensionConnection(t), extensionConnection(t)}
	active := query(t, conn, "SELECT capi2_answer() FROM range(200000)")
	errs := make(chan error, len(others)+1)
	go func() {
		_, err := active.Drain()
		errs <- err
	}()
	for _, other := range others {
		go func() { errs <- load(other) }()
	}
	for range len(others) + 1 {
		require.NoError(t, <-errs)
	}
	require.NoError(t, active.Close())
	for _, other := range append(others, conn) {
		require.Equal(t, int64(73*4099), readInt64(t, other, "SELECT sum(capi2_answer())::BIGINT FROM range(4099)"))
	}
}
