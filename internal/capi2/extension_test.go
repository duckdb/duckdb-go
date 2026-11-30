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
	// A c-shared library must own the process's only Go runtime. In particular,
	// do not load it into this Go test binary (golang/go#65050, golang/go#71099).
	host := filepath.Join(dir, "extension-host")
	output, err = exec.Command("bash", "testdata/extension_host/build.sh", host).CombinedOutput()
	require.NoError(t, err, "%s", output)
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
			marker := filepath.Join(t.TempDir(), "initialized")
			cmd := exec.Command(host, "LOAD '"+strings.ReplaceAll(path, "'", "''")+"'", mode)
			cmd.Env = append(os.Environ(), "CAPI2_EXTENSION_TEST="+mode, "CAPI2_EXTENSION_MARKER="+marker)
			output, err := cmd.CombinedOutput()
			require.NoError(t, err, "%s", output)
			require.NotContains(t, string(output), "capi2: cleanup panic")
			if mode == "wrong-version" || mode == "stable-abi" {
				require.NoFileExists(t, marker, "rejection must precede dlopen and Go init")
			} else {
				require.FileExists(t, marker)
			}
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
